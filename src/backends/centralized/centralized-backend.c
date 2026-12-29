/*
 * (C) 2024 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <string.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <json-c/json.h>
#include <margo-timer.h>
#include "flock/flock-backend.h"
#include "flock/flock-group-view.h"
#include "../../provider.h"
#include "centralized-backend.h"

#define RAND_BETWEEN(x, y) ((x) + (((double)rand()) / RAND_MAX)*(y-x))

/**
 * @brief The "centralized" backend uses one member as a centralized authority
 * that is supposed to hold the most up to date group view. The flock_group_view_t
 * in all the other processes is a read-only, cached version. The primary member
 * will ping the secondary members periodically to check that they are alive.
 */
typedef struct centralized_context {
    margo_instance_id    mid;
    uint16_t             provider_id; /* of this provider */
    struct json_object*  config;
    ABT_mutex_memory     config_mtx;
    bool                 is_primary;
    bool                 join_failed; /* we never became a member */
    struct {
        hg_addr_t        address;
        char*            address_str;
        uint16_t         provider_id;
    } primary;
    flock_group_view_t   view;
    // RPCs sent by primary to secondary members
    hg_id_t              ping_rpc_id;
    hg_id_t              membership_update_rpc_id;
    // RPCs sent by secondary to primary member
    hg_id_t              get_view_rpc_id;
    hg_id_t              leave_rpc_id;
    hg_id_t              join_rpc_id;
    /* extracted from configuration */
    double ping_timeout_ms;
    double ping_interval_ms_min;
    double ping_interval_ms_max;
    unsigned ping_max_num_timeouts;
    /* update callbacks */
    flock_membership_update_fn member_update_callback;
    flock_metadata_update_fn   metadata_update_callback;
    void*                      callback_context;
    /* teardown coordination */
    _Atomic bool               shutting_down;
    _Atomic int                inflight;   /* # of RPC handlers / timer callbacks currently using ctx */
    ABT_mutex_memory           inflight_mtx;  /* guards the inflight-reached-zero notification */
    ABT_cond_memory            inflight_cond; /* signalled when inflight drops to zero */
} centralized_context;

/**
 * @brief Extra data attached to each member in the view in the primary member.
 */
typedef struct member_state {
    char*                address_str;
    uint16_t             provider_id;
    centralized_context* context;
    hg_addr_t            address;
    margo_timer_t        ping_timer;
    _Atomic bool         in_timer_callback;
    _Atomic bool         removed; /* removed from the view while in_timer_callback */
    double               last_ping_timestamp;
    hg_handle_t          last_ping_handle;
    uint8_t              num_ping_timeouts;
    ABT_mutex_memory     mtx;
} member_state;

static inline void member_state_release(member_state* state)
{
    if(state->ping_timer) {
        if(!state->in_timer_callback)
            margo_timer_cancel(state->ping_timer);
        margo_timer_destroy(state->ping_timer);
        state->ping_timer = MARGO_TIMER_NULL;
    }
    margo_addr_free(state->context->mid, state->address);
    free(state->address_str);
    free(state);
}

static inline void member_state_free(void* args)
{
    member_state* state = (member_state*)args;
    if(!state) return;
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    if(state->in_timer_callback) {
        /* the ping timer callback is still using the state, it will release it */
        if(state->last_ping_handle) HG_Cancel(state->last_ping_handle);
        state->removed = true;
        ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
        return;
    }
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    member_state_release(state);
}

/* Concurrency guard for teardown.
 *
 * Any code path that dereferences ctx from a Margo ULT (RPC handlers, ping timer
 * callback) must bracket itself with centralized_handler_enter/exit so that
 * centralized_destroy_group() can drain every such ULT before it frees the
 * member states and ctx.
 *
 * The reference is held for the WHOLE handler -- including its margo_respond()
 * and margo_destroy() calls -- not just the part that touches ctx. This is
 * essential: margo_deregister() frees the underlying mercury RPC record
 * immediately, with no regard for handles that are still in flight (a mercury
 * limitation open since 2021), so a margo_respond() that runs after the RPC is
 * deregistered dereferences freed memory. centralized_destroy_group() therefore
 * drains all handlers BEFORE it deregisters, and a handler that starts while the
 * backend is tearing down must NOT respond at all (see below).
 *
 * centralized_handler_enter() always takes a reference (increments inflight) as
 * long as ctx is valid; the reference MUST be released with
 * centralized_handler_exit(). It returns true if the backend is not shutting
 * down, in which case the caller may do its work and send its response. It
 * returns false if the backend is tearing down: the caller must skip its work
 * and must NOT call margo_respond(), but must still release the reference.
 * Because a responder is always counted before it observes shutting_down as
 * false, the drain below is guaranteed to block deregistration until that
 * response has completed.
 *
 * The drain in centralized_destroy_group() cannot busy-sleep with
 * margo_thread_sleep(): when a provider is torn down from a Margo finalization
 * callback the progress loop is already stopped, so margo timers never fire and
 * the sleep would hang. Instead the last reference to be released signals a
 * condition variable that the drain waits on. */
static inline void centralized_inflight_decr(centralized_context* ctx)
{
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&ctx->inflight_mtx));
    if(atomic_fetch_sub(&ctx->inflight, 1) == 1)
        ABT_cond_broadcast(ABT_COND_MEMORY_GET_HANDLE(&ctx->inflight_cond));
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&ctx->inflight_mtx));
}

static inline bool centralized_handler_enter(centralized_context* ctx)
{
    atomic_fetch_add(&ctx->inflight, 1);
    return !atomic_load(&ctx->shutting_down);
}

static inline void centralized_handler_exit(centralized_context* ctx)
{
    centralized_inflight_decr(ctx);
}

/* Protects the context attached to the RPCs. Getting it and counting the handler
 * must be one step with respect to centralized_destroy_group, otherwise the context
 * could be freed in between. The mutex cannot live in the context. */
static ABT_mutex_memory g_centralized_attach_mtx = ABT_MUTEX_INITIALIZER;

/* Returns the context of the RPC, or NULL if destroy_group has detached it. A
 * non-NULL context is counted and must be released with centralized_handler_exit().
 * *active is set to true if the backend is not shutting down. */
static inline centralized_context* centralized_handler_acquire(
        margo_instance_id mid, hg_id_t id, bool* active) {
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&g_centralized_attach_mtx));
    centralized_context* ctx = (centralized_context*)margo_registered_data(mid, id);
    *active = ctx && centralized_handler_enter(ctx);
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&g_centralized_attach_mtx));
    return ctx;
}

/* Block until no RPC handler / timer callback is in flight. Waits on a condition
 * variable (not margo_thread_sleep) so it also works when called from a Margo
 * finalization callback, where the progress loop is already stopped. */
static inline void centralized_drain_inflight(centralized_context* ctx)
{
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&ctx->inflight_mtx));
    while(atomic_load(&ctx->inflight) > 0)
        ABT_cond_wait(ABT_COND_MEMORY_GET_HANDLE(&ctx->inflight_cond),
                      ABT_MUTEX_MEMORY_GET_HANDLE(&ctx->inflight_mtx));
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&ctx->inflight_mtx));
}

/**
 * Ping RPC declaration.
 */
static DECLARE_MARGO_RPC_HANDLER(ping_rpc_ult)
static void ping_rpc_ult(hg_handle_t h);

/**
 * Callback periodically called by the timer setup
 * by the primary member to ping other members.
 */
static void ping_timer_callback(void* args);

/**
 * Membership update RPC.
 */
static flock_return_t get_view(centralized_context* ctx);
static DECLARE_MARGO_RPC_HANDLER(get_view_rpc_ult)
static void get_view_rpc_ult(hg_handle_t h);

/**
 * Membership update RPC declaration and types.
 */
MERCURY_GEN_PROC(membership_update_in_t,
    ((uint8_t)(update))\
    ((hg_const_string_t)(address))\
    ((uint16_t)(provider_id)))

MERCURY_GEN_PROC(membership_update_out_t,
    ((uint32_t)(ret)))

static flock_return_t broadcast_membership_update(
    centralized_context* ctx, flock_update_t update,
    const char* address, uint16_t provider_id);
static DECLARE_MARGO_RPC_HANDLER(membership_update_rpc_ult)
static void membership_update_rpc_ult(hg_handle_t h);

/**
 * Member leaving RPC declaration.
 */
static flock_return_t leave(centralized_context* ctx);
static DECLARE_MARGO_RPC_HANDLER(leave_rpc_ult)
static void leave_rpc_ult(hg_handle_t h);

/**
 * Member joining types and RPC declaration.
 */
MERCURY_GEN_PROC(join_in_t,
    ((uint16_t)(provider_id)))

/**
 * Member leaving types and RPC declaration.
 */
MERCURY_GEN_PROC(leave_in_t,
    ((uint16_t)(provider_id)))

typedef struct join_out_t {
    uint32_t            ret;
    flock_group_view_t* view;
} join_out_t;

static inline hg_return_t hg_proc_join_out_t(hg_proc_t proc, void* args) {
    join_out_t* out = (join_out_t*)args;
    hg_return_t hret = HG_SUCCESS;
    hret = hg_proc_uint32_t(proc, &out->ret);
    if(hret != HG_SUCCESS) return hret;
    if(out->view && out->ret == FLOCK_SUCCESS)
        hret = hg_proc_flock_protected_group_view_t(proc, out->view);
    return hret;
}

static flock_return_t join(centralized_context* ctx, uint16_t provider_id);
static DECLARE_MARGO_RPC_HANDLER(join_rpc_ult)
static void join_rpc_ult(hg_handle_t h);

/**
 * Forward-declaration of the function that destroys the group.
 */
static flock_return_t centralized_destroy_group(void* ctx);

/**
 * The configuration for a centralized group may look like the following:
 *
 * ```
 * {
 *    "ping_timeout_ms": X,
 *    "ping_interval_ms": Y or [Ymin, Ymax],
 *    "ping_max_num_timeouts": Z,
 *    "primary_address": "<some-mercury-address>",
 *    "primary_provider_id": I
 * }
 * ```
 *
 * - ping_timeout_ms is the timeout value when sending a ping RPC to a member.
 * - ping_interval_ms is the time to wait between two ping RPCs to the same follower.
 * - ping_max_num_timeouts is the number of RPC timeouts before the member is considered dead.
 * ping_interval_ms may be a list of two values [Ymin,Ymax] instead of a single value Y. If a list
 * is provided, the interval will be drawn randomly from a uniform distribution in the [Ymin,Ymax]
 * range each time.
 * - primary_address and primary_provider_id are the address and provider ID of the process
 *   used as primary. If not provided, the provider used will be the first provider in the initial view.
 */
static flock_return_t centralized_create_group(
        flock_backend_init_args_t* args,
        void** context)
{
    hg_return_t          hret = HG_SUCCESS;
    flock_return_t       ret = FLOCK_SUCCESS;
    centralized_context* ctx = NULL;
    flock_member_t* primary_member = NULL;

    // check that the initial view has at least one member
    if(args->initial_view.members.size == 0) {
        margo_error(args->mid, "[flock] Centralized backend requires at least one member");
        return FLOCK_ERR_INVALID_ARGS;
    }

    // the config if made of the content of the __config__ field in the metadata
    // (which would have been produced if for instance the view comes from a file),
    // completed by args->config. __config__ has precedence over args->config.
    struct json_object* md_config = NULL;
    const char* md_config_str = flock_group_view_find_metadata(&args->initial_view, "__config__");
    if(md_config_str) {
        md_config = json_tokener_parse(md_config_str);
        if(!md_config) {
            margo_error(args->mid,
                "[flock] Could not parse __config__ value from initial_view");
            return FLOCK_ERR_INVALID_ARGS;
        }
    } else {
        md_config = json_object_new_object();
    }
    // add key/values from args->config
    if(args->config) {
        if(!json_object_is_type(args->config, json_type_object)) {
            margo_error(args->mid,
                "[flock] Invalid configuration type for centralized backend (expected object)");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        json_object_object_foreach(args->config, key, val) {
            if(!json_object_object_get(md_config, key)) {
                json_object_get(val);
                json_object_object_add(md_config, key, val);
            }
        }
    }

    double      ping_timeout_ms_val   = 1000.0;
    double      ping_interval_ms_min  = 1000.0;
    double      ping_interval_ms_max  = 1000.0;
    unsigned    ping_max_num_timeouts = 3;
    const char* primary_address       = NULL;
    uint16_t    primary_provider_id   = 0;

    // process "primary_address"
    struct json_object* primary_address_js = json_object_object_get(md_config, "primary_address");
    if(primary_address_js) {
        if(!json_object_is_type(primary_address_js, json_type_string)) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"primary_address\" should be a string");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        primary_address = json_object_get_string(primary_address_js);
    }
    // process "primary_provider_id"
    struct json_object* primary_provider_id_js = json_object_object_get(md_config, "primary_provider_id");
    if(primary_provider_id_js) {
        if(!json_object_is_type(primary_provider_id_js, json_type_int)) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"primary_provider_id\" should be an integer");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        int64_t id = json_object_get_int64(primary_provider_id_js);
        if(id < 0 || id >= UINT16_MAX) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "invalid value (%ld) for \"primary_provider_id\"", id);
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        primary_provider_id = (uint16_t)id;
    }
    // process "ping_timeout_ms"
    struct json_object* ping_timeout_ms = json_object_object_get(md_config, "ping_timeout_ms");
    if(ping_timeout_ms) {
        if(json_object_is_type(ping_timeout_ms, json_type_double)) {
            ping_timeout_ms_val = json_object_get_double(ping_timeout_ms);
        } else {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"ping_timeout_ms\" should be a number");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        if(ping_timeout_ms_val < 0) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"ping_timeout_ms\" should be positive");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
    }
    // process "ping_interval_ms"
    struct json_object* ping_interval_ms_pair = json_object_object_get(md_config, "ping_interval_ms");
    if(ping_interval_ms_pair) {
        if(json_object_is_type(ping_interval_ms_pair, json_type_double)) {
            // ping_interval_ms is a single number
            ping_interval_ms_min = ping_interval_ms_max = json_object_get_double(ping_interval_ms_pair);
        } else if(json_object_is_type(ping_interval_ms_pair, json_type_array)
                && json_object_array_length(ping_interval_ms_pair) == 2) {
            // ping_timeout_ms is an array of two numbers (min and max)
            struct json_object* a = json_object_array_get_idx(ping_interval_ms_pair, 0);
            struct json_object* b = json_object_array_get_idx(ping_interval_ms_pair, 1);
            if(!(json_object_is_type(a, json_type_double) && json_object_is_type(b, json_type_double))) {
                margo_error(args->mid,
                        "[flock] In centralized backend configuration: "
                        "\"ping_interval_ms\" should be an array of two numbers");
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto error;
            }
            ping_interval_ms_min = json_object_get_double(a);
            ping_interval_ms_max = json_object_get_double(b);
            if(ping_interval_ms_min > ping_interval_ms_max
                    || ping_interval_ms_min < 0 || ping_interval_ms_max < 0) {
                margo_error(args->mid,
                        "[flock] In centralized backend configuration: "
                        "invalid values or order in \"ping_interval_ms\" array");
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto error;
            }
        }
    }
    // process ping_max_num_timeouts
    struct json_object* ping_max_num_timeouts_json = json_object_object_get(md_config, "ping_max_num_timeouts");
    if(ping_max_num_timeouts_json) {
        if(!json_object_is_type(ping_max_num_timeouts_json, json_type_int)) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"ping_max_num_timeouts\" should be an integer");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        int x = json_object_get_int(ping_max_num_timeouts_json);
        if(x < 1) {
            margo_error(args->mid,
                    "[flock] In centralized backend configuration: "
                    "\"ping_max_num_timeouts\" should be > 1");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
        ping_max_num_timeouts = (unsigned)x;
    }

    margo_instance_id mid = args->mid;

    /* check who is the primary member */
    if(primary_address) {
        primary_member = flock_group_view_find_member(
                &args->initial_view, primary_address, primary_provider_id);
        if(!primary_member) {
            margo_error(mid, "[flock] In centralized backend configuration: "
                        "could not find primary member (%s, %d) in initial view",
                        primary_address, primary_provider_id);
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto error;
        }
    } else if(!args->join) {
        primary_member = &args->initial_view.members.data[0];
    } else {
        margo_error(mid, "[flock] In centralized backend configuration: "
                    "\"primary_address\" and \"primary_provider_id\" are "
                    "required to join the group");
        ret = FLOCK_ERR_INVALID_CONFIG;
        goto error;
    }

    /* fill a json_object structure with the final configuration */
    struct json_object* config = json_object_new_object();
    json_object_object_add(config, "ping_timeout_ms",
        json_object_new_double(ping_timeout_ms_val));
    if(ping_interval_ms_min != ping_interval_ms_max) {
        struct json_object* ping_interval_ms_pair = json_object_new_array();
        json_object_array_add(ping_interval_ms_pair, json_object_new_double(ping_interval_ms_min));
        json_object_array_add(ping_interval_ms_pair, json_object_new_double(ping_interval_ms_max));
        json_object_object_add(config, "ping_interval_ms", ping_interval_ms_pair);
    } else {
        json_object_object_add(config, "ping_interval_ms",
                json_object_new_double(ping_interval_ms_min));
    }
    json_object_object_add(config, "ping_max_num_timeouts",
        json_object_new_int64((int64_t)ping_max_num_timeouts));
    json_object_object_add(config, "primary_address", json_object_new_string(primary_member->address));
    json_object_object_add(config, "primary_provider_id", json_object_new_int64(primary_member->provider_id));

    /* allocate context */
    ctx = (centralized_context*)calloc(1, sizeof(*ctx));
    if(!ctx) {
       ret = FLOCK_ERR_ALLOCATION;
       goto error;
    }
    ctx->mid = mid;
    ctx->provider_id = args->provider_id;

    ctx->is_primary = (primary_member->provider_id == args->provider_id)
                   && (strcmp(primary_member->address, args->self_addr_str) == 0);

    /* lookup primary member's address and provider ID */
    hret = margo_addr_lookup(mid, primary_member->address, &ctx->primary.address);
    if(hret != HG_SUCCESS) {
        ret = FLOCK_ERR_FROM_MERCURY;
        goto error;
    }
    ctx->primary.provider_id = primary_member->provider_id;

    /* copy the configuration */
    ctx->config                = config;
    ctx->ping_timeout_ms       = ping_timeout_ms_val;
    ctx->ping_interval_ms_min  = ping_interval_ms_min;
    ctx->ping_interval_ms_max  = ping_interval_ms_max;
    ctx->ping_max_num_timeouts = ping_max_num_timeouts;

    /* copy the membership and metadata update callbask */
    ctx->member_update_callback   = args->member_update_callback;
    ctx->metadata_update_callback = args->metadata_update_callback;
    ctx->callback_context         = args->callback_context;

    /* move the initial view in the context */
    FLOCK_GROUP_VIEW_MOVE(&args->initial_view, &ctx->view);

    /* make the configuration a metadata value */
    flock_group_view_add_metadata(&ctx->view,
        "__config__", json_object_to_json_string_ext(ctx->config, JSON_C_TO_STRING_NOSLASHESCAPE));
    flock_group_view_add_metadata(&ctx->view, "__type__", "centralized");

    /* register the RPCs */
    ctx->ping_rpc_id = MARGO_REGISTER_PROVIDER(
        mid, "flock_centralized_ping",
        uint64_t, void, ping_rpc_ult,
        args->provider_id, args->pool);
    margo_register_data(mid, ctx->ping_rpc_id, ctx, NULL);

    ctx->membership_update_rpc_id = MARGO_REGISTER_PROVIDER(
        mid, "flock_centralized_membership_update",
        membership_update_in_t, membership_update_out_t,
        membership_update_rpc_ult, args->provider_id, args->pool);
    margo_register_data(mid, ctx->membership_update_rpc_id, ctx, NULL);

    ctx->get_view_rpc_id = MARGO_REGISTER_PROVIDER(
        mid, "flock_centralized_get_view",
        void, flock_protected_group_view_t, get_view_rpc_ult,
        args->provider_id, args->pool);
    margo_register_data(mid, ctx->get_view_rpc_id, ctx, NULL);

    ctx->leave_rpc_id = MARGO_REGISTER_PROVIDER(
        mid, "flock_centralized_leave",
        leave_in_t, void, leave_rpc_ult,
        args->provider_id, args->pool);
    margo_register_data(mid, ctx->leave_rpc_id, ctx, NULL);

    ctx->join_rpc_id = MARGO_REGISTER_PROVIDER(
        mid, "flock_centralized_join",
        join_in_t, join_out_t, join_rpc_ult,
        args->provider_id, args->pool);
    margo_register_data(mid, ctx->join_rpc_id, ctx, NULL);

    if(ctx->is_primary) {
        for(size_t i = 0; i < ctx->view.members.size; ++i) {
            flock_member_t* member = &ctx->view.members.data[i];
            member->extra.data  = calloc(1, sizeof(struct member_state));
            member->extra.free  = member_state_free;
            member_state* state = (member_state*)(member->extra.data);
            state->context      = ctx;
            state->address_str  = strdup(member->address);
            state->provider_id  = member->provider_id;
            if(HG_SUCCESS != margo_addr_lookup(mid, member->address, &state->address)) {
                ret = FLOCK_ERR_FROM_MERCURY;
                goto error;
            }
            if(i == 0) continue;
            // create timer only for non-primary members
            margo_timer_create(mid, ping_timer_callback, state, &state->ping_timer);
            state->last_ping_timestamp = ABT_get_wtime();
            double interval = RAND_BETWEEN(
                state->context->ping_interval_ms_min,
                state->context->ping_interval_ms_max);
            margo_timer_start(state->ping_timer, interval);
        }
    } else if(args->join) {
        ret = join(ctx, args->provider_id);
        if(ret != FLOCK_SUCCESS) {
            // LCOV_EXCL_START
            margo_error(mid, "[flock] Could not join existing group");
            ctx->join_failed = true;
            goto error;
            // LCOV_EXCL_STOP
        }
    }

    *context = ctx;

finish:
    json_object_put(md_config);
    return ret;

error:
    centralized_destroy_group(ctx);
    goto finish;
}

// -------------------------------------------------------------------------------
// PING MECHANISM
// -------------------------------------------------------------------------------

static void ping_timer_callback(void* args)
{
    double now, next_ping_ms;
    member_state* state = (member_state*)args;
    centralized_context* ctx = state->context;

    /* Keep ctx (and this member_state) alive for the duration of the callback;
     * bail out immediately if the backend is tearing down. destroy_group cancels
     * the timers and then waits for any running callback to drain here. */
    if(!centralized_handler_enter(ctx)) { centralized_handler_exit(ctx); return; }
    state->in_timer_callback = true;
    hg_return_t hret = HG_SUCCESS;

    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    hret = margo_create(
            state->context->mid,
            state->address,
            state->context->ping_rpc_id,
            &state->last_ping_handle);
    if(hret != HG_SUCCESS) {
        margo_warning(state->context->mid, "[flock] Failed to create ping RPC handle");
        ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
        goto restart_timer;
    }
    margo_request req = MARGO_REQUEST_NULL;
    double timeout = state->context->ping_timeout_ms;
    hret = margo_provider_iforward_timed(
            state->provider_id,
            state->last_ping_handle,
            &state->context->view.digest,
            timeout, &req);
    if(hret != HG_SUCCESS) {
        margo_warning(state->context->mid, "[flock] Failed to forward ping RPC handle");
        ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
        goto restart_timer;
    }
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));

    // wait for request outside of lock, since the handle can be cancelled
    hret = margo_wait(req);

    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    margo_destroy(state->last_ping_handle);
    state->last_ping_handle = HG_HANDLE_NULL;
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));

    // the member left while we were pinging it
    if(state->removed) goto release_state;

    // request was canceled, we need to terminate
    if(hret == HG_CANCELED) {
        state->in_timer_callback = false;
        centralized_handler_exit(ctx);
        return;
    }

    if(hret == HG_SUCCESS) state->num_ping_timeouts = 0;
    else state->num_ping_timeouts += 1;

    centralized_context* context = state->context;
    if(state->num_ping_timeouts == context->ping_max_num_timeouts) {
        char* address        = strdup(state->address_str);
        uint16_t provider_id = state->provider_id;
        margo_trace(context->mid,
            "[flock] Ping to member (%s, %d) timed out %d times, "
            "considering the member dead.", address, provider_id, context->ping_max_num_timeouts);
        FLOCK_GROUP_VIEW_LOCK(&context->view);
        if(state->removed) { // the member left while we were waiting for the lock
            FLOCK_GROUP_VIEW_UNLOCK(&context->view);
            free(address);
            goto release_state;
        }
        flock_member_t* member_to_remove = flock_group_view_find_member(&context->view, address, provider_id);
        if(member_to_remove)
            flock_group_view_remove_member(&context->view, member_to_remove);
        FLOCK_GROUP_VIEW_UNLOCK(&context->view);
        if(state->removed) member_state_release(state);

        if(context->member_update_callback) {
            (context->member_update_callback)(
                context->callback_context, FLOCK_MEMBER_DIED, address, provider_id);
        }

        broadcast_membership_update(context, FLOCK_MEMBER_DIED, address, provider_id);
        free(address);
        centralized_handler_exit(ctx);
        return;
    }

restart_timer:
    now = ABT_get_wtime();
    next_ping_ms = RAND_BETWEEN(
        state->context->ping_interval_ms_min,
        state->context->ping_interval_ms_max);
    next_ping_ms -= (now - state->last_ping_timestamp)*1000.0;
    state->last_ping_timestamp = now;
    if(next_ping_ms <= 0) next_ping_ms = 1.0;
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    if(state->removed) {
        ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
        goto release_state;
    }
    state->in_timer_callback = false;
    /* Do not re-arm once teardown has started: destroy_group has (or will) cancel
     * the timers and will free this member_state after we drain. */
    if(state->ping_timer && !ctx->shutting_down) {
        margo_timer_start(state->ping_timer, next_ping_ms);
    }
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&state->mtx));
    centralized_handler_exit(ctx);
    return;

release_state:
    member_state_release(state);
    centralized_handler_exit(ctx);
}

static DEFINE_MARGO_RPC_HANDLER(ping_rpc_ult)
static void ping_rpc_ult(hg_handle_t h)
{
    margo_instance_id mid = margo_hg_handle_get_instance(h);
    const struct hg_info* info = margo_get_info(h);
    bool active = false;
    centralized_context* ctx = centralized_handler_acquire(mid, info->id, &active);

    /* Count this handler while it runs (ctx == NULL means destroy_group already
     * detached ctx). This is the primary's liveness probe of a secondary: a
     * secondary that is gone or tearing down must NOT answer, so the primary's
     * ping times out and, after ping_max_num_timeouts, removes it. We therefore
     * respond ONLY when the backend is active. Staying silent is safe: destroy_group
     * never deregisters the RPC (it only nulls the data), so no freed state is
     * touched -- the primary's ping timeout simply fires. */
    bool counted = ctx != NULL;
    if(active) {
        uint64_t digest = 0;
        margo_get_input(h, &digest);
        margo_request req = MARGO_REQUEST_NULL;
        margo_irespond(h, NULL, &req);
        if(digest != ctx->view.digest)
            get_view(ctx);
        margo_wait(req);
        margo_free_input(h, &digest);
    }
    margo_destroy(h);
    if(counted) centralized_handler_exit(ctx);
}

// -------------------------------------------------------------------------------
// GET_VIEW (RPC send by secondary members to primary)
// -------------------------------------------------------------------------------

static DEFINE_MARGO_RPC_HANDLER(get_view_rpc_ult)
static void get_view_rpc_ult(hg_handle_t h)
{
    /* find the margo instance */
    margo_instance_id mid = margo_hg_handle_get_instance(h);

    /* find the context */
    const struct hg_info* info = margo_get_info(h);
    bool active = false; // unused: this RPC responds even when shutting down
    centralized_context* ctx = centralized_handler_acquire(mid, info->id, &active);

    /* Always respond: the caller's get_view forward has no timeout, so a missing
     * response would hang it. The RPC is never deregistered (destroy_group only
     * nulls the data), so margo_respond stays valid. While ctx is attached,
     * respond with the current view (the handler is counted, so destroy_group
     * drains it before it frees the view). Once ctx is detached, respond with an
     * empty view. */
    bool counted = ctx != NULL;
    if(counted) {
        margo_respond(h, &ctx->view);
        centralized_handler_exit(ctx);
    } else {
        flock_group_view_t empty = FLOCK_GROUP_VIEW_INITIALIZER;
        margo_respond(h, &empty);
    }
    margo_destroy(h);
}

static flock_return_t get_view(centralized_context* ctx)
{
    hg_return_t hret   = HG_SUCCESS;
    hg_handle_t handle = HG_HANDLE_NULL;
    hret = margo_create(ctx->mid, ctx->primary.address, ctx->get_view_rpc_id, &handle);
    if(hret != HG_SUCCESS) goto finish;

    hret = margo_provider_forward(ctx->primary.provider_id, handle, NULL);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid,
            "[flock] Could not get view from primary member, "
            "margo_provider_forward failed: %s", HG_Error_to_string(hret));
        goto finish;
        // LCOV_EXCL_STOP
    }

    hret = margo_get_output(handle, &ctx->view);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid,
            "[flock] Could not get view from primary member, "
            "margo_get_output failed: %s", HG_Error_to_string(hret));
        goto finish;
        // LCOV_EXCL_STOP
    }

    margo_free_output(handle, NULL);

finish:
    if(handle) margo_destroy(handle);
    return FLOCK_SUCCESS;
}

// -------------------------------------------------------------------------------
// LEAVE (RPC send a secondary member to the primary member when it wants to leave)
// -------------------------------------------------------------------------------

static DEFINE_MARGO_RPC_HANDLER(leave_rpc_ult)
static void leave_rpc_ult(hg_handle_t h)
{
    leave_in_t in = {0};

    /* find the margo instance */
    margo_instance_id mid = margo_hg_handle_get_instance(h);

    /* find the context */
    const struct hg_info* info = margo_get_info(h);
    bool active = false;
    centralized_context* ctx = centralized_handler_acquire(mid, info->id, &active);

    /* Count this handler while it runs (ctx == NULL means destroy_group already
     * detached ctx). Do the work only when not tearing down, but ALWAYS respond:
     * the RPC is never deregistered, so margo_respond stays valid and a prompt
     * response avoids blocking the leaving peer during teardown. */
    bool counted = ctx != NULL;
    if(!active) goto finish;

    /* the leaving provider sent its provider id */
    hg_return_t hret = margo_get_input(h, &in);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid, "[flock] Could not deserialize input from leaving provider");
        goto finish;
        // LCOV_EXCL_STOP
    }
    margo_free_input(h, &in);

    /* get the address of the sender */
    char address[256];
    hg_size_t address_size = 256;
    margo_addr_to_string(mid, address, &address_size, info->addr);

    FLOCK_GROUP_VIEW_LOCK(&ctx->view);
    flock_member_t* member = flock_group_view_find_member(&ctx->view, address, in.provider_id);
    if(!member) {
        FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);
        margo_error(ctx->mid,
            "[flock] Provider (%s, %u) requested to leave but is not part of the group",
            address, in.provider_id);
        goto finish;
    }
    flock_group_view_remove_member(&ctx->view, member);
    FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);

    if(ctx->member_update_callback) {
        (ctx->member_update_callback)(
            ctx->callback_context, FLOCK_MEMBER_LEFT, address, in.provider_id);
    }

    broadcast_membership_update(ctx, FLOCK_MEMBER_LEFT, address, in.provider_id);

finish:
    margo_respond(h, NULL);
    margo_destroy(h);
    if(counted) centralized_handler_exit(ctx);
}

static flock_return_t leave(centralized_context* ctx)
{
    hg_return_t hret   = HG_SUCCESS;
    hg_handle_t handle = HG_HANDLE_NULL;
    hret = margo_create(ctx->mid, ctx->primary.address, ctx->leave_rpc_id, &handle);
    if(hret != HG_SUCCESS) goto finish;

    leave_in_t in = { .provider_id = ctx->provider_id };
    margo_provider_forward_timed(ctx->primary.provider_id, handle, &in, 1000.0);

finish:
    if(handle) margo_destroy(handle);
    return FLOCK_SUCCESS;
}

// -------------------------------------------------------------------------------
// JOIN (RPC send by a non-zero rank to primary when it wants to join)
// -------------------------------------------------------------------------------

static DEFINE_MARGO_RPC_HANDLER(join_rpc_ult)
static void join_rpc_ult(hg_handle_t h)
{
    uint16_t provider_id;

    join_in_t in = {0};
    join_out_t out = {
        .ret = FLOCK_SUCCESS,
        .view = NULL
    };

    /* find the margo instance */
    margo_instance_id mid = margo_hg_handle_get_instance(h);

    /* find the context */
    const struct hg_info* info = margo_get_info(h);
    bool active = false;
    centralized_context* ctx = centralized_handler_acquire(mid, info->id, &active);

    /* Count this handler while it runs (ctx == NULL means destroy_group already
     * detached ctx). If the backend is tearing down, refuse the join but ALWAYS
     * respond: the RPC is never deregistered, so margo_respond stays valid and a
     * prompt response avoids blocking the joining peer during teardown. */
    bool counted = ctx != NULL;
    if(!active) { out.ret = FLOCK_ERR_OP_FORBIDDEN; goto finish; }

    /* convert incoming address into a string */
    char address[256];
    hg_size_t address_size = 256;
    margo_addr_to_string(mid, address, &address_size, info->addr);

    /* the join provider sent its information */
    hg_return_t hret = margo_get_input(h, &in);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid,
            "[flock] Could not deserialize information from joining process");
        out.ret = FLOCK_ERR_FROM_MERCURY;
        goto finish;
        // LCOV_EXCL_STOP
    }

    provider_id = in.provider_id;

    margo_free_input(h, &in);

    FLOCK_GROUP_VIEW_LOCK(&ctx->view);
    if(flock_group_view_find_member(&ctx->view, address, in.provider_id) != NULL) {
        FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);
        margo_error(ctx->mid, "[flock] Provider (%s, %u) already part of the group",
                    address, in.provider_id);
        out.ret = FLOCK_ERR_OP_FORBIDDEN;
        goto finish;
    }
    flock_member_t* member = flock_group_view_add_member(&ctx->view, address, provider_id);

    member->extra.data  = calloc(1, sizeof(struct member_state));
    member->extra.free  = member_state_free;
    member_state* state = (member_state*)(member->extra.data);
    state->context      = ctx;
    state->address_str  = strdup(address);
    state->provider_id  = provider_id;
    margo_addr_dup(mid, info->addr, &state->address);

    // create timer for the joining member
    margo_timer_create(mid, ping_timer_callback, state, &state->ping_timer);
    state->last_ping_timestamp = ABT_get_wtime();
    double interval = RAND_BETWEEN(
            state->context->ping_interval_ms_min,
            state->context->ping_interval_ms_max);
    margo_timer_start(state->ping_timer, interval);

    FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);

    // notify everyone that the new member joined
    if(ctx->member_update_callback) {
        (ctx->member_update_callback)(
            ctx->callback_context, FLOCK_MEMBER_JOINED, address, provider_id);
    }

    broadcast_membership_update(ctx, FLOCK_MEMBER_JOINED, address, provider_id);

    // set out.view
    out.view = &ctx->view;

finish:
    margo_respond(h, &out);
    margo_destroy(h);
    if(counted) centralized_handler_exit(ctx);
}

static flock_return_t join(centralized_context* ctx, uint16_t provider_id)
{
    flock_return_t ret = FLOCK_SUCCESS;
    hg_return_t hret   = HG_SUCCESS;
    hg_handle_t handle = HG_HANDLE_NULL;
    join_in_t in = {
        .provider_id = provider_id
    };
    join_out_t out = {
        .ret = 0,
        .view = &ctx->view
    };

    hret = margo_create(ctx->mid, ctx->primary.address, ctx->join_rpc_id, &handle);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid, "[flock] Could not create hg_handle for join RPC: %s",
                    HG_Error_to_string(hret));
        ret = FLOCK_ERR_FROM_MERCURY;
        goto finish;
        // LCOV_EXCL_STOP
    }

    hret = margo_provider_forward(ctx->primary.provider_id, handle, &in);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid, "[flock] Could not create hg_handle for join RPC: %s",
                    HG_Error_to_string(hret));
        ret = FLOCK_ERR_FROM_MERCURY;
        goto finish;
        // LCOV_EXCL_STOP
    }

    hret = margo_get_output(handle, &out);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(ctx->mid, "[flock] Could not get output from join RPC: %s",
                    HG_Error_to_string(hret));
        ret = FLOCK_ERR_FROM_MERCURY;
        goto finish;
        // LCOV_EXCL_STOP
    }
    ret = (flock_return_t)out.ret;
    if(ret != FLOCK_SUCCESS)
        margo_error(ctx->mid, "[flock] Primary member refused the join request");
    out.view = NULL;
    margo_free_output(handle, &out);

finish:
    if(handle) margo_destroy(handle);
    return ret;
}

// -------------------------------------------------------------------------------
// MEMBERSHIP UPDATE
// (RPC send by primary to other members to notify them of a membership change)
// -------------------------------------------------------------------------------

static flock_return_t broadcast_membership_update(
    centralized_context* ctx,
    flock_update_t update,
    const char* address,
    uint16_t provider_id)
{
    hg_return_t  hret       = HG_SUCCESS;
    flock_return_t ret      = FLOCK_SUCCESS;
    size_t       rpc_count  = 0;
    hg_handle_t* handles    = NULL;
    margo_request* requests = NULL;
    membership_update_out_t* out;
    membership_update_in_t in = {
        .update      = (uint8_t)update,
        .address     = address,
        .provider_id = provider_id
    };

    FLOCK_GROUP_VIEW_LOCK(&ctx->view);
    rpc_count = ctx->view.members.size - 1;
    handles   = (hg_handle_t*)calloc(rpc_count, sizeof(*handles));
    requests  = (margo_request*)calloc(rpc_count, sizeof(*requests));
    out       = (membership_update_out_t*)calloc(rpc_count, sizeof(*out));

    margo_trace(ctx->mid,
        "[flock] Issuing membership update to %lu members...", rpc_count);

    for(size_t i = 0; i < rpc_count; ++i) {
        member_state* state = (member_state*)ctx->view.members.data[i+1].extra.data;
        if(state->provider_id == provider_id && strcmp(state->address_str, address) == 0) continue; // don't sent to the process concerned with the update
        hret = margo_create(ctx->mid, state->address, ctx->membership_update_rpc_id, &handles[i]);
        if(hret != HG_SUCCESS) {
            margo_error(ctx->mid,
                "[flock] Could not create handle to issue membership update to member (%s, %u)",
                state->address_str, state->provider_id);
        }
    }

    for(size_t i = 0; i < rpc_count; ++i) {
        member_state* state = (member_state*)ctx->view.members.data[i+1].extra.data;
        if(!handles[i]) continue;
        hret = margo_provider_iforward_timed(
            state->provider_id, handles[i], &in, 1000.0, &requests[i]);
        if(hret != HG_SUCCESS) {
            margo_error(ctx->mid,
                "[flock] Could not forward membership update to member (%s, %u)",
                state->address_str, state->provider_id);
        }
    }
    FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);

    for(size_t i = 0; i < rpc_count; ++i) {
        if(requests[i]) {
            margo_wait(requests[i]);
            margo_get_output(handles[i], &out[i]);
            margo_free_output(handles[i], &out[i]);
        }
        if(handles[i]) margo_destroy(handles[i]);
    }
    free(requests);
    free(handles);
    free(out);

    return ret;
}

static DEFINE_MARGO_RPC_HANDLER(membership_update_rpc_ult)
static void membership_update_rpc_ult(hg_handle_t h)
{
    hg_return_t hret = HG_SUCCESS;
    membership_update_in_t in = {0};
    membership_update_out_t out = {0};

    /* find the margo instance */
    margo_instance_id mid = margo_hg_handle_get_instance(h);

    /* find the context */
    const struct hg_info* info = margo_get_info(h);
    bool active = false;
    centralized_context* ctx = centralized_handler_acquire(mid, info->id, &active);

    /* Count this handler while it runs (ctx == NULL means destroy_group already
     * detached ctx). Do the work only when not tearing down, but ALWAYS respond:
     * the RPC is never deregistered, so margo_respond stays valid and a prompt
     * response avoids blocking the primary's broadcast during teardown. */
    bool counted = ctx != NULL;
    if(!active) goto finish;

    hret = margo_get_input(h, &in);
    if(hret != HG_SUCCESS) {
        // LCOV_EXCL_START
        out.ret = (uint32_t)FLOCK_ERR_FROM_MERCURY;
        goto finish;
        // LCOV_EXCL_STOP
    }

    FLOCK_GROUP_VIEW_LOCK(&ctx->view);
    flock_member_t* member = flock_group_view_find_member(&ctx->view, in.address, in.provider_id);
    if(member && ((in.update == FLOCK_MEMBER_DIED) || (in.update == FLOCK_MEMBER_LEFT)))
        flock_group_view_remove_member(&ctx->view, member);
    else if(in.update == FLOCK_MEMBER_JOINED)
        flock_group_view_add_member(&ctx->view, in.address, in.provider_id);
    FLOCK_GROUP_VIEW_UNLOCK(&ctx->view);

    if(ctx->member_update_callback) {
        (ctx->member_update_callback)(
            ctx->callback_context, in.update, in.address, in.provider_id);
    }

    margo_free_input(h, &in);

finish:
    margo_respond(h, &out);
    margo_destroy(h);
    if(counted) centralized_handler_exit(ctx);
}

static flock_return_t centralized_destroy_group(void* ctx)
{
    if(!ctx) return FLOCK_SUCCESS;
    centralized_context* context = (centralized_context*)ctx;

    /* Signal teardown first: this stops ping timer callbacks from re-arming and
     * makes any RPC handler / timer callback that starts from now on skip its
     * work and, for RPC handlers, skip its response (see centralized_handler_enter). */
    context->shutting_down = true;

    if(context->is_primary) {
        // Terminate the ULTs that ping the other members
        // We do this before deregistering the RPCs to avoid ULTs
        // failing because they are still using the RPC ids. The member states
        // (and their timers) are freed further down, after the drain, so that a
        // running timer callback is never pulled out from under itself.
        FLOCK_GROUP_VIEW_LOCK(&context->view);
        margo_timer_t* timers = (margo_timer_t*)calloc(context->view.members.size, sizeof(*timers));
        size_t num_timers = 0;
        for(size_t i = 0; i < context->view.members.size; ++i) {
            member_state* state = (member_state*)context->view.members.data[i].extra.data;
            if(!state) continue;
            if(state->ping_timer == MARGO_TIMER_NULL) continue;
            timers[num_timers] = state->ping_timer;
            num_timers += 1;
        }
        margo_timer_cancel_many(num_timers, timers);
        free(timers);
        FLOCK_GROUP_VIEW_UNLOCK(&context->view);
    } else if(!context->join_failed) {
        leave(ctx);
    }

    // Detach ctx from the RPCs instead of deregistering them. margo_deregister()
    // frees the underlying mercury RPC record immediately, with no regard for a
    // request that mercury has already received and is about to dispatch (a
    // mercury limitation open since 2021, see hg-issue.md). That request would
    // then dereference the freed record inside margo's own handler wrapper, well
    // before any flock code runs, and crash. Instead we call margo_register_data
    // with a NULL data pointer: the RPC stays registered (nothing is freed), but
    // margo_registered_data() now returns NULL, so the next handler bails out at
    // its ctx == NULL guard without touching ctx. flock registered its data with
    // a NULL free-callback, so this does not free ctx; we free it below. The
    // RPCs are torn down for real when the margo instance is finalized.
    //
    // The detach is done under the mutex that handlers hold to get ctx and count
    // themselves (see centralized_handler_acquire): every handler either is
    // counted before the detach, and waited for below, or reads a NULL ctx.
    //
    // The drain waits on a condition variable rather than margo_thread_sleep():
    // this function can run from a Margo finalization callback, at which point the
    // progress loop is already stopped and margo timers would never fire.
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&g_centralized_attach_mtx));
    if(context->ping_rpc_id) margo_register_data(context->mid, context->ping_rpc_id, NULL, NULL);
    if(context->get_view_rpc_id) margo_register_data(context->mid, context->get_view_rpc_id, NULL, NULL);
    if(context->membership_update_rpc_id) margo_register_data(context->mid, context->membership_update_rpc_id, NULL, NULL);
    if(context->leave_rpc_id) margo_register_data(context->mid, context->leave_rpc_id, NULL, NULL);
    if(context->join_rpc_id) margo_register_data(context->mid, context->join_rpc_id, NULL, NULL);
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&g_centralized_attach_mtx));
    centralized_drain_inflight(context);

    // Now that no timer callback is running, free the member states (which
    // cancels and destroys their timers) on the primary.
    if(context->is_primary) {
        FLOCK_GROUP_VIEW_LOCK(&context->view);
        flock_group_view_clear_extra(&context->view);
        FLOCK_GROUP_VIEW_UNLOCK(&context->view);
    }

    if(context->primary.address) margo_addr_free(context->mid, context->primary.address);
    if(context->config) json_object_put(context->config);
    flock_group_view_clear(&context->view);
    free(context);
    return FLOCK_SUCCESS;
}

static flock_return_t centralized_get_config(
    void* ctx, void (*fn)(void*, const struct json_object*), void* uargs)
{
    centralized_context* context = (centralized_context*)ctx;
    ABT_mutex_lock(ABT_MUTEX_MEMORY_GET_HANDLE(&context->config_mtx));
    fn(uargs, context->config);
    ABT_mutex_unlock(ABT_MUTEX_MEMORY_GET_HANDLE(&context->config_mtx));
    return FLOCK_SUCCESS;
}

static flock_return_t centralized_get_view(
    void* ctx, void (*fn)(void*, const flock_group_view_t* view), void* uargs)
{
    centralized_context* context = (centralized_context*)ctx;
    fn(uargs, &context->view);
    return FLOCK_SUCCESS;
}

static flock_return_t centralized_add_metadata(
        void* ctx, const char* key, const char* value)
{
    // LCOV_EXCL_START
    (void)ctx;
    (void)key;
    (void)value;
    return FLOCK_ERR_OP_UNSUPPORTED;
    // LCOV_EXCL_STOP
}

static flock_return_t centralized_remove_metadata(
        void* ctx, const char* key)
{
    // LCOV_EXCL_START
    (void)ctx;
    (void)key;
    return FLOCK_ERR_OP_UNSUPPORTED;
    // LCOV_EXCL_STOP
}

static flock_backend_impl centralized_backend = {
    .name            = "centralized",
    .init_group      = centralized_create_group,
    .destroy_group   = centralized_destroy_group,
    .get_config      = centralized_get_config,
    .get_view        = centralized_get_view,
    .add_metadata    = centralized_add_metadata,
    .remove_metadata = centralized_remove_metadata
};

flock_return_t flock_register_centralized_backend(void)
{
    return flock_register_backend(&centralized_backend);
}
