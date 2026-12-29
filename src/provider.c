/*
 * (C) 2024 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include "flock/flock-server.h"
#include "provider.h"
#include "types.h"

/* backends that we want to add at compile time */
#include "backends/static/static-backend.h"
#include "backends/centralized/centralized-backend.h"
#include "backends/swim/swim-backend.h"
/* Note: other backends can be added dynamically using
 * flock_register_backend */
#include "gateways/default/default-gateway.h"
#ifdef ENABLE_PINGGY
#include "gateways/pinggy/pinggy-gateway.h"
#endif
/* Note: other gateways can be added dynamically using
 * flock_register_backend */

static void flock_finalize_provider(void* p);

/* Protects the data attached to the client RPCs and the providers' inflight
 * counts. A handler must get the provider and count itself in one step, so the
 * mutex cannot live in the provider. */
static ABT_mutex_memory g_inflight_mtx = ABT_MUTEX_INITIALIZER;

/* global array of up to 64 registered backends */
#define FLOCK_MAX_NUM_BACKENDS 64
static flock_backend_impl* g_flock_backend_types[FLOCK_MAX_NUM_BACKENDS] = {0};

/* global array of up to 64 registered gateways */
#define FLOCK_MAX_NUM_GATEWAYS 64
static flock_gateway_impl* g_flock_gateway_types[FLOCK_MAX_NUM_GATEWAYS] = {0};

/* Functions to manipulate the list of backend types */
static inline flock_backend_impl* find_backend_impl(const char* name);
static inline flock_return_t add_backend_impl(flock_backend_impl* backend);

/* Functions to manipulate the list of gateway types */
static inline flock_gateway_impl* find_gateway_impl(const char* name);
static inline flock_return_t add_gateway_impl(flock_gateway_impl* backend);

/* Functions to dispatch updates to user-supplied callback functions */
static void dispatch_member_update(
    void* p, flock_update_t u, const char* address, uint16_t provider_id);
static void dispatch_metadata_update(
    void* p, const char* key, const char* value);

/* Client RPCs */
static DECLARE_MARGO_RPC_HANDLER(flock_get_view_ult)
static void flock_get_view_ult(hg_handle_t h);

static inline void serialize_view_to_file(void* uargs, const flock_group_view_t* view)
{
    flock_provider_t provider = (flock_provider_t)uargs;
    const char* self_addr_str = provider->gateway->fn->get_public_address(provider->gateway->ctx);

    if(!provider->filename) return;

    /* only the first process of the view is allowed to serialize to the group file */
    FLOCK_GROUP_VIEW_LOCK((flock_group_view_t*)view);
    flock_member_t* first_member = flock_group_view_member_at((flock_group_view_t*)view, 0);
    if(!first_member || first_member->provider_id != provider->provider_id
    || strcmp(first_member->address, self_addr_str) != 0) {
        FLOCK_GROUP_VIEW_UNLOCK((flock_group_view_t*)view);
        return;
    }
    FLOCK_GROUP_VIEW_UNLOCK((flock_group_view_t*)view);

    flock_return_t ret = flock_group_view_serialize_to_file(view, provider->filename);
    if(ret != FLOCK_SUCCESS) {
        // LCOV_EXCL_START
        margo_warning(provider->mid,
                      "[flock] Could not write group file \"%s\"", provider->filename);
        // LCOV_EXCL_STOP
    }
}

flock_return_t flock_provider_register(
        margo_instance_id mid,
        uint16_t provider_id,
        const char* config_str,
        const struct flock_provider_args* args,
        flock_provider_t* provider)
{
    struct flock_provider_args a = FLOCK_PROVIDER_ARGS_INIT;
    if(args) a = *args;
    flock_provider_t p = NULL;
    hg_id_t id;
    hg_bool_t flag;
    flock_return_t ret = FLOCK_SUCCESS;
    struct json_object* config = NULL;
    struct json_object* group_config = NULL;
    struct json_object* gateway_config = NULL;

    flock_gateway_init_args_t gateway_init_args = {
        .mid = mid,
        .pool = a.pool,
        .provider_id = provider_id,
        .config = NULL
    };

    flock_backend_init_args_t backend_init_args = {
        .mid = mid,
        .pool = a.pool,
        .provider_id = provider_id,
        .config = NULL,
        .initial_view = FLOCK_GROUP_VIEW_INITIALIZER,
        .callback_context = NULL,
        .member_update_callback = dispatch_member_update,
        .metadata_update_callback = dispatch_metadata_update,
        .join = false
    };

    FLOCK_GROUP_VIEW_MOVE(a.initial_view, &backend_init_args.initial_view);

    margo_trace(mid, "[flock] Registering provider with provider id %u", provider_id);

    /* add backends available at compiler time */
    flock_register_static_backend(); // function from "backends/static/static-backend.h"
    flock_register_centralized_backend(); // function from "backends/centralized/centralized-backend.h"
    flock_register_swim_backend(); // function from "backends/swim/swim-backend.h"

    /* register gateways */
    flock_register_default_gateway(); // function from gateways/default/default-gateway.h
#ifdef ENABLE_PINGGY
    flock_register_pinggy_gateway(); // function from gateways/pinggy/pinggy-gateway.h
#endif

    /* check if the margo instance is listening */
    flag = margo_is_listening(mid);
    if(flag == HG_FALSE) {
        margo_error(mid, "[flock] Margo instance is not a server");
        ret = FLOCK_ERR_INVALID_ARGS;
        goto finish;
    }

    /* check if another provider with the same ID is already registered */
    if(margo_provider_registered_identity(mid, provider_id)) {
        margo_error(mid, "[flock] A provider with the same ID is already registered");
        ret = FLOCK_ERR_INVALID_PROVIDER;
        goto finish;
    }

    /* parse json configuration */
    if (config_str) {
        struct json_tokener* tokener = json_tokener_new();
        enum json_tokener_error jerr;
        config = json_tokener_parse_ex(
                tokener, config_str,
                strlen(config_str));
        if (!config) {
            jerr = json_tokener_get_error(tokener);
            margo_error(mid, "[flock] JSON parse error: %s",
                    json_tokener_error_desc(jerr));
            json_tokener_free(tokener);
            return FLOCK_ERR_INVALID_CONFIG;
        }
        json_tokener_free(tokener);
        if (!(json_object_is_type(config, json_type_object))) {
            margo_error(mid, "[flock] JSON configuration should be an object");
            json_object_put(config);
            return FLOCK_ERR_INVALID_CONFIG;
        }
    } else {
        /* create default JSON config */
        config = json_object_new_object();
    }

    /* process the configuration */

    /* "file" field */
    const char* filename = NULL;
    struct json_object* file = json_object_object_get(config, "file");
    if(file) filename = json_object_get_string(file);

    /* "gateway" field */
    struct json_object* gateway = json_object_object_get(config, "gateway");
    if(gateway) {
        if(!json_object_is_type(gateway, json_type_object)) {
            margo_error(mid, "[flock] \"gateway\" field should be an object in provider configuration");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto finish;
        }
        if(!a.gateway) {
            struct json_object* gateway_type = json_object_object_get(gateway, "type");
            if (!json_object_is_type(gateway_type, json_type_string)) {
                margo_error(mid, "[flock] \"type\" field in gateway configuration should be a string");
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto finish;
            }
            const char* type = json_object_get_string(gateway_type);
            a.gateway = find_gateway_impl(type);
            if (!a.gateway) {
                margo_error(mid, "[flock] Could not find gateway of type \"%s\"", type);
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto finish;
            }
        } else if(json_object_object_get(gateway, "type")) {
            margo_warning(mid, "[flock] \"type\" field ignored because a "
                          "gateway implementation was provided");
        }
        gateway_config = json_object_object_get(gateway, "config");
        if(group_config) json_object_get(group_config);
    } else if(!a.gateway) {
        a.gateway = find_gateway_impl("default");
    }

    /* "group" field */
    struct json_object* group = json_object_object_get(config, "group");
    if (group) {
        if (!json_object_is_type(group, json_type_object)) {
            margo_error(mid, "[flock] \"group\" field should be an object in provider configuration");
            ret = FLOCK_ERR_INVALID_CONFIG;
            goto finish;
        }
        if(!a.backend) {
            struct json_object* group_type = json_object_object_get(group, "type");
            if (!json_object_is_type(group_type, json_type_string)) {
                margo_error(mid, "[flock] \"type\" field in group configuration should be a string");
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto finish;
            }
            const char* type = json_object_get_string(group_type);
            a.backend = find_backend_impl(type);
            if (!a.backend) {
                margo_error(mid, "[flock] Could not find backend of type \"%s\"", type);
                ret = FLOCK_ERR_INVALID_CONFIG;
                goto finish;
            }
        } else if(json_object_object_get(group, "type")) {
            margo_warning(mid, "[flock] \"type\" field ignored because a "
                          "backend implementation was provided");
        }
        group_config = json_object_object_get(group, "config");
        if(group_config) json_object_get(group_config);
    }

    if(!a.backend) {
        margo_error(mid, "[flock] No backend type provided for the group");
        ret = FLOCK_ERR_INVALID_CONFIG;
        goto finish;
    }

    if(!a.gateway) {
        margo_error(mid, "[flock] No gateway type provided for the group");
        ret = FLOCK_ERR_INVALID_CONFIG;
        goto finish;
    }

    if(!group_config) group_config = json_object_new_object();
    if(!gateway_config) gateway_config = json_object_new_object();

    backend_init_args.config = group_config;
    gateway_init_args.config = gateway_config;

    /* allocate provider */
    p = (flock_provider_t)calloc(1, sizeof(*p));
    if(p == NULL) {
        // LCOV_EXCL_START
        margo_error(mid, "[flock] Could not allocate memory for provider");
        json_object_put(config);
        return FLOCK_ERR_ALLOCATION;
        // LCOV_EXCL_STOP
    }

    p->mid         = mid;
    p->provider_id = provider_id;
    p->pool        = a.pool;
    p->filename    = filename ? strdup(filename) : NULL;
    /* released by flock_finalize_provider, including if registration fails */
    margo_instance_ref_incr(mid);

    ABT_rwlock_create(&p->update_callbacks_lock);
    p->update_callbacks = NULL;
    backend_init_args.callback_context = p;

    /* create the gateway context */
    void* gateway_context = NULL;
    ret = a.gateway->init_gateway(&gateway_init_args, &gateway_context);
    if (ret != FLOCK_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(mid, "[flock] Could not create gateway, implementation returned %d", ret);
        goto finish;
        // LCOV_EXCL_STOP
    }

    /* set the provider's gateway */
    p->gateway      = calloc(1, sizeof(*(p->gateway)));
    p->gateway->ctx = gateway_context;
    p->gateway->fn  = a.gateway;

    const char* self_local_addr =  p->gateway->fn->get_local_address(p->gateway->ctx);
    const char* self_public_addr =  p->gateway->fn->get_public_address(p->gateway->ctx);

    backend_init_args.self_addr_str = self_public_addr;

    flock_member_t* self_member_local = flock_group_view_find_member(
        &backend_init_args.initial_view, p->gateway->fn->get_local_address(p->gateway->ctx), provider_id);
    flock_member_t* self_member_public = flock_group_view_find_member(
        &backend_init_args.initial_view, p->gateway->fn->get_public_address(p->gateway->ctx), provider_id);

    backend_init_args.join = !(self_member_local || self_member_public);
    if(self_member_local && strcmp(self_local_addr, self_public_addr) != 0) {
        // self address must be changed to the public one in the view
        free(self_member_local->address);
        self_member_local->address = strdup(self_public_addr);
    }

    /* register RPCs */
    /* A previous provider with this ID may have left the RPC registered, bound
     * to another pool: registering again does not change the pool, hence the
     * call to margo_rpc_set_pool below. */
    ABT_pool  wanted_pool = p->pool, current_pool = ABT_POOL_NULL;
    hg_bool_t registered  = HG_FALSE;
    if(wanted_pool == ABT_POOL_NULL)
        margo_get_handler_pool(mid, &wanted_pool);
    margo_provider_registered_name(
        mid, "flock_get_view", provider_id, &id, &registered);
    if(registered != HG_TRUE || margo_rpc_get_pool(mid, id, &current_pool) != HG_SUCCESS)
        current_pool = wanted_pool;
    id = MARGO_REGISTER_PROVIDER(mid, "flock_get_view",
            get_view_in_t, get_view_out_t,
            flock_get_view_ult, provider_id, current_pool);
    if(current_pool != wanted_pool)
        margo_rpc_set_pool(mid, id, wanted_pool);
    margo_register_data(mid, id, (void*)p, NULL);
    p->get_view_id = id;
    /* FIXME: add other RPC registration here */
    /* ... */

    /* create the new group's context */
    void* context = NULL;
    ret = a.backend->init_group(&backend_init_args, &context);
    if (ret != FLOCK_SUCCESS) {
        // LCOV_EXCL_START
        margo_error(mid, "[flock] Could not create group, backend returned %d", ret);
        goto finish;
        // LCOV_EXCL_STOP
    }

    /* set the provider's group, fully built before it is published */
    flock_group* new_group = calloc(1, sizeof(*new_group));
    new_group->ctx = context;
    new_group->fn  = a.backend;
    __atomic_store_n(&p->group, new_group, __ATOMIC_RELEASE);

    /* Set the teardown callback. We use a PRE-finalize callback rather than a
     * finalize callback: pre-finalize callbacks run while the Margo progress
     * loop is still alive, so backend teardown can still issue/receive RPCs
     * (e.g. the SWIM/centralized LEAVE announce), let margo timers fire, and
     * drain in-flight RPC handlers. A finalize callback runs after the progress
     * thread has been joined, where all of that would hang. */
    margo_provider_push_prefinalize_callback(mid, p, &flock_finalize_provider, p);

    /* set the provider's identity */
    margo_provider_register_identity(mid, provider_id, "flock");

    /* write the current view of the group */
    p->group->fn->get_view(context, serialize_view_to_file, p);

    if(provider)
        *provider = p;

    margo_trace(mid, "[flock] Provider registered with ID %d", (int)provider_id);

finish:
    flock_group_view_clear(&backend_init_args.initial_view);
    if(ret != FLOCK_SUCCESS)
        flock_finalize_provider(p);
    if(group_config) json_object_put(group_config);
    if(config) json_object_put(config);
    return ret;
}

static void flock_finalize_provider(void* p)
{
    if(!p) return;
    flock_provider_t provider = (flock_provider_t)p;
    margo_trace(provider->mid, "[flock] Finalizing provider");

    /* Detach the provider from its own RPCs, then wait for the handlers that are
     * using it (they call into the backend, so this must happen before the
     * backend is destroyed). get_view is currently the only flock-owned RPC;
     * handle any other one the same way.
     * The RPC is not deregistered: margo_deregister() frees the mercury RPC
     * record even if requests for it have been received and not yet handled.
     * It is moved to the handler pool so that it does not hold on to the
     * provider's pool. */
    /* get_view_id is 0 if registration failed before the RPC was registered */
    if(provider->get_view_id) {
        ABT_mutex mtx  = ABT_MUTEX_MEMORY_GET_HANDLE(&g_inflight_mtx);
        ABT_cond  cond = ABT_COND_MEMORY_GET_HANDLE(&provider->inflight_cond);
        ABT_mutex_lock(mtx);
        margo_register_data(provider->mid, provider->get_view_id, NULL, NULL);
        while(provider->inflight > 0)
            ABT_cond_wait(cond, mtx);
        ABT_mutex_unlock(mtx);
        margo_rpc_set_pool(provider->mid, provider->get_view_id, ABT_POOL_NULL);
    }

    /* Stop the backend next. destroy_group cancels the backend's timers,
     * deregisters its RPCs, and drains any in-flight handlers, so that after
     * this call nothing can invoke dispatch_member_update/dispatch_metadata_update
     * anymore. This must happen before the update-callbacks lock and list (which
     * those dispatch functions use) are freed below. */
    if(provider->group)
        provider->group->fn->destroy_group(provider->group->ctx);
    free(provider->group);

    margo_provider_deregister_identity(provider->mid, provider->provider_id);

    /* destroy the gateway's context */
    if(provider->gateway)
        provider->gateway->fn->destroy_gateway(provider->gateway->ctx);
    free(provider->gateway);

    /* The backend is stopped and the RPCs are detached: no dispatch can run anymore,
     * so it is now safe to free the update-callbacks lock and list. */
    ABT_rwlock_free(&provider->update_callbacks_lock);
    update_callback_t u = provider->update_callbacks;
    update_callback_t tmp;
    while(u) {
        tmp = u;
        u = u->next;
        free(tmp);
    }

    free(provider->filename);
    margo_instance_id mid = provider->mid;
    free(provider);
    margo_instance_release(mid);
    margo_trace(mid, "[flock] Provider successfuly finalized");
}

flock_return_t flock_provider_destroy(
        flock_provider_t provider)
{
    margo_instance_id mid = provider->mid;
    margo_trace(mid, "[flock] Destroying provider");
    /* pop the pre-finalize callback so it does not run again at margo_finalize */
    margo_provider_pop_prefinalize_callback(provider->mid, provider);
    /* call the callback */
    flock_finalize_provider(provider);
    margo_trace(mid, "[flock] Provider successfuly destroyed");
    return FLOCK_SUCCESS;
}

static inline void retrieve_config(void* uargs, const struct json_object* config) {
    struct json_object* root = (struct json_object*)uargs;
    struct json_object* config_cpy = NULL;
    json_object_deep_copy((struct json_object*)config, &config_cpy,  NULL);
    json_object_object_add(root, "config", config_cpy);
}

char* flock_provider_get_config(flock_provider_t provider)
{
    if (!provider) return NULL;
    struct json_object* root = json_object_new_object();
    if(provider->gateway) {
        struct json_object* gateway = json_object_new_object();
        json_object_object_add(root, "gateway", gateway);
        struct json_object* gateway_type = json_object_new_string(provider->gateway->fn->name);
        json_object_object_add(gateway, "type", gateway_type);
        (provider->gateway->fn->get_config)(provider->gateway->ctx, retrieve_config, (void*)gateway);
    }
    if(provider->group) {
        struct json_object* group = json_object_new_object();
        json_object_object_add(root, "group", group);
        struct json_object* group_type = json_object_new_string(provider->group->fn->name);
        json_object_object_add(group, "type", group_type);
        (provider->group->fn->get_config)(provider->group->ctx, retrieve_config, (void*)group);
    }
    if(provider->filename) {
        json_object_object_add(root, "file",
            json_object_new_string(provider->filename));
    }
    char* result = strdup(json_object_to_json_string_ext(root, JSON_C_TO_STRING_NOSLASHESCAPE));
    json_object_put(root);
    return result;
}

flock_return_t flock_provider_register_backend(
        flock_backend_impl* backend_impl)
{
    margo_trace(MARGO_INSTANCE_NULL, "Adding backend implementation \"%s\" to FLOCK",
               backend_impl->name);
    return add_backend_impl(backend_impl);
}

flock_return_t flock_provider_register_gateway(
        flock_gateway_impl* gateway_impl)
{
    margo_trace(MARGO_INSTANCE_NULL, "Adding gatewat implementation \"%s\" to FLOCK",
                gateway_impl->name);
    return add_gateway_impl(gateway_impl);
}

static void get_view_callback(void* uargs, const flock_group_view_t* view)
{
    hg_handle_t handle = (hg_handle_t)uargs;
    get_view_in_t in = {0};
    margo_get_input(handle, &in);
    get_view_out_t out = {0};
    if(in.digest == view->digest) {
        out.no_change = 1;
    } else {
        out.view = *view;
    }
    margo_respond(handle, &out);
    margo_free_input(handle, &in);
}

static void flock_get_view_ult(hg_handle_t h)
{
    get_view_out_t err = {0};

    /* find the margo instance */
    margo_instance_id mid = margo_hg_handle_get_instance(h);

    /* find the provider */
    const struct hg_info* info = margo_get_info(h);
    ABT_mutex mtx = ABT_MUTEX_MEMORY_GET_HANDLE(&g_inflight_mtx);
    ABT_mutex_lock(mtx);
    flock_provider_t provider = (flock_provider_t)margo_registered_data(mid, info->id);
    if(provider) provider->inflight += 1;
    ABT_mutex_unlock(mtx);

    /* the provider was destroyed after this request was received */
    if(!provider) {
        err.ret = FLOCK_ERR_INVALID_PROVIDER;
        goto error;
    }

    /* Read provider->group with acquire semantics: this handler is live before
     * flock_provider_register() publishes the group (that store is a matching
     * release), and it can run on an RPC-handler ULT concurrently with it. The
     * acquire load pairs with the release store so a non-NULL group is seen with
     * its ctx/fn fully initialized. */
    flock_group* group = __atomic_load_n(&provider->group, __ATOMIC_ACQUIRE);
    if(!group) {
        err.ret = FLOCK_ERR_INVALID_GROUP;
        goto error;
    }

    /* call update on the group's context */
    flock_return_t ret = (group->fn->get_view)(group->ctx, get_view_callback, h);

    if(ret != FLOCK_SUCCESS) {
        err.ret = FLOCK_ERR_OTHER;
        goto error;
    }

finish:
    margo_destroy(h);
    if(provider) {
        ABT_mutex_lock(mtx);
        if(--provider->inflight == 0)
            ABT_cond_broadcast(ABT_COND_MEMORY_GET_HANDLE(&provider->inflight_cond));
        ABT_mutex_unlock(mtx);
    }
    return;

error:
    margo_respond(h, &err);
    goto finish;
}
static DEFINE_MARGO_RPC_HANDLER(flock_get_view_ult)

static inline flock_backend_impl* find_backend_impl(const char* name)
{
    for(size_t i = 0; i < FLOCK_MAX_NUM_BACKENDS; i++) {
        flock_backend_impl* impl = g_flock_backend_types[i];
        if(impl == NULL) return NULL;
        if(strcmp(name, impl->name) == 0)
            return impl;
    }
    return NULL;
}

static inline flock_return_t add_backend_impl(
        flock_backend_impl* backend)
{
    if(find_backend_impl(backend->name)) return FLOCK_SUCCESS;
    for(size_t i = 0; i < FLOCK_MAX_NUM_BACKENDS; i++) {
        if(g_flock_backend_types[i]) continue;
        g_flock_backend_types[i] = backend;
        return FLOCK_SUCCESS;
    }
    return FLOCK_ERR_ALLOCATION;
}

flock_return_t flock_register_backend(flock_backend_impl* backend_impl)
{
    return add_backend_impl(backend_impl);
}

static inline flock_gateway_impl* find_gateway_impl(const char* name)
{
    for(size_t i = 0; i < FLOCK_MAX_NUM_GATEWAYS; i++) {
        flock_gateway_impl* impl = g_flock_gateway_types[i];
        if(impl == NULL) return NULL;
        if(strcmp(name, impl->name) == 0)
            return impl;
    }
    return NULL;
}

static inline flock_return_t add_gateway_impl(
        flock_gateway_impl* gateway)
{
    if(find_gateway_impl(gateway->name)) return FLOCK_SUCCESS;
    for(size_t i = 0; i < FLOCK_MAX_NUM_BACKENDS; i++) {
        if(g_flock_gateway_types[i]) continue;
        g_flock_gateway_types[i] = gateway;
        return FLOCK_SUCCESS;
    }
    return FLOCK_ERR_ALLOCATION;
}

flock_return_t flock_register_gateway(flock_gateway_impl* gateway_impl)
{
    return add_gateway_impl(gateway_impl);
}

flock_return_t flock_provider_add_update_callbacks(
        flock_provider_t provider,
        flock_membership_update_fn member_update_fn,
        flock_metadata_update_fn metadata_update_fn,
        void* context)
{
    ABT_rwlock_wrlock(provider->update_callbacks_lock);
    // Look for an existing registration with the same context and replace it
    // (this will replace any membership/metadata callback already registered
    // with the same context). Otherwise append a new node at the end of the
    // list. The list may be empty (head is NULL), so it is walked with a
    // proper NULL check instead of dereferencing the head unconditionally.
    update_callback_t current = provider->update_callbacks;
    update_callback_t last    = NULL;
    while(current) {
        if(current->args == context) {
            current->member_cb   = member_update_fn;
            current->metadata_cb = metadata_update_fn;
            ABT_rwlock_unlock(provider->update_callbacks_lock);
            return FLOCK_SUCCESS;
        }
        last    = current;
        current = current->next;
    }
    update_callback_t node = (update_callback_t)calloc(1, sizeof(*node));
    if(!node) {
        ABT_rwlock_unlock(provider->update_callbacks_lock);
        return FLOCK_ERR_ALLOCATION;
    }
    node->member_cb   = member_update_fn;
    node->metadata_cb = metadata_update_fn;
    node->args        = context;
    node->next        = NULL;
    if(last) last->next = node;
    else     provider->update_callbacks = node;
    ABT_rwlock_unlock(provider->update_callbacks_lock);
    return FLOCK_SUCCESS;
}

flock_return_t flock_provider_remove_update_callbacks(
        flock_provider_t provider,
        void* context)
{
    ABT_rwlock_wrlock(provider->update_callbacks_lock);
    // The list may be empty, or the context may never have been registered,
    // so it is walked with a proper NULL check instead of a while(true) loop
    // that would dereference NULL or run past the tail.
    update_callback_t current = provider->update_callbacks;
    update_callback_t previous = NULL;
    while(current) {
        if(current->args == context) {
            if(!previous) {
                provider->update_callbacks = current->next;
            } else {
                previous->next = current->next;
            }
            free(current);
            ABT_rwlock_unlock(provider->update_callbacks_lock);
            return FLOCK_SUCCESS;
        }
        previous = current;
        current  = current->next;
    }
    ABT_rwlock_unlock(provider->update_callbacks_lock);
    return FLOCK_ERR_INVALID_ARGS;
}

static void dispatch_member_update(
    void* p, flock_update_t u, const char* address, uint16_t provider_id)
{
    flock_provider_t provider = (flock_provider_t)p;
    ABT_rwlock_rdlock(provider->update_callbacks_lock);
    update_callback_t c = provider->update_callbacks;
    while(c) {
        if(c->member_cb)
            (c->member_cb)(c->args, u, address, provider_id);
        c = c->next;
    }
    /* write the current view of the group -- unless the backend is still
     * inside init_group(): its RPC handlers are live by then, so a concurrent
     * joiner's gossip can land here before provider->group is set.
     * flock_provider_register() writes the file itself once it is. */
    flock_group* group = __atomic_load_n(&provider->group, __ATOMIC_ACQUIRE);
    if(group)
        group->fn->get_view(group->ctx, serialize_view_to_file, provider);
    ABT_rwlock_unlock(provider->update_callbacks_lock);
}

static void dispatch_metadata_update(
    void* p, const char* key, const char* value)
{
    flock_provider_t provider = (flock_provider_t)p;
    ABT_rwlock_rdlock(provider->update_callbacks_lock);
    update_callback_t c = provider->update_callbacks;
    while(c) {
        if(c->metadata_cb)
            (c->metadata_cb)(c->args, key, value);
        c = c->next;
    }
    /* write the current view of the group -- unless the backend is still
     * inside init_group(): its RPC handlers are live by then, so a concurrent
     * joiner's gossip can land here before provider->group is set.
     * flock_provider_register() writes the file itself once it is. */
    flock_group* group = __atomic_load_n(&provider->group, __ATOMIC_ACQUIRE);
    if(group)
        group->fn->get_view(group->ctx, serialize_view_to_file, provider);
    ABT_rwlock_unlock(provider->update_callbacks_lock);
}
