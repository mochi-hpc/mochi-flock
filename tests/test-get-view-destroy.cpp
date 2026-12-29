/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 *
 * Destroying a provider while get_view requests for it are pending or running.
 */
#include <margo.h>
#include <abt.h>
#include <catch2/catch_test_macros.hpp>
#include <flock/flock-server.h>
#include <flock/flock-backend.h>
#include "../src/types.h"

/* A backend whose get_view can be made to take some time */
static bool g_slow_get_view       = false;
static bool g_in_get_view         = false;
static bool g_destroyed_too_early = false;

static flock_return_t slow_init_group(flock_backend_init_args_t* args, void** ctx) {
    auto view = new flock_group_view_t(FLOCK_GROUP_VIEW_INITIALIZER);
    FLOCK_GROUP_VIEW_MOVE(&args->initial_view, view);
    *ctx = view;
    return FLOCK_SUCCESS;
}

static flock_return_t slow_destroy_group(void* ctx) {
    if(g_in_get_view) g_destroyed_too_early = true;
    auto view = static_cast<flock_group_view_t*>(ctx);
    flock_group_view_clear(view);
    delete view;
    return FLOCK_SUCCESS;
}

static flock_return_t slow_get_config(
        void*, void (*fn)(void*, const struct json_object*), void* uargs) {
    fn(uargs, nullptr);
    return FLOCK_SUCCESS;
}

static margo_instance_id g_mid = MARGO_INSTANCE_NULL;

static flock_return_t slow_get_view(
        void* ctx, void (*fn)(void*, const flock_group_view_t*), void* uargs) {
    if(g_slow_get_view) {
        g_in_get_view = true;
        margo_thread_sleep(g_mid, 200);
        // don't touch the context if it has been destroyed in the meantime
        if(!g_destroyed_too_early) fn(uargs, static_cast<flock_group_view_t*>(ctx));
        g_in_get_view = false;
    } else {
        fn(uargs, static_cast<flock_group_view_t*>(ctx));
    }
    return FLOCK_SUCCESS;
}

static flock_return_t slow_add_metadata(void*, const char*, const char*) {
    return FLOCK_ERR_OP_UNSUPPORTED;
}

static flock_return_t slow_remove_metadata(void*, const char*) {
    return FLOCK_ERR_OP_UNSUPPORTED;
}

static flock_backend_impl slow_backend = {
    "slow", slow_init_group, slow_destroy_group, slow_get_config,
    slow_get_view, slow_add_metadata, slow_remove_metadata
};

struct TestContext {

    margo_instance_id mid  = MARGO_INSTANCE_NULL;
    hg_addr_t         addr = HG_ADDR_NULL;
    hg_id_t           get_view_id = 0;
    hg_handle_t       handle = HG_HANDLE_NULL;
    margo_request     req    = MARGO_REQUEST_NULL;

    TestContext() {
        mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 0);
        g_mid = mid;
        margo_addr_self(mid, &addr);
    }

    ~TestContext() {
        margo_addr_free(mid, addr);
        margo_finalize(mid);
    }

    flock_provider_t register_provider(ABT_pool pool) {
        char self_addr[256];
        hg_size_t size = sizeof(self_addr);
        margo_addr_to_string(mid, self_addr, &size, addr);
        flock_group_view_t view = FLOCK_GROUP_VIEW_INITIALIZER;
        flock_group_view_add_member(&view, self_addr, 1);
        struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
        args.initial_view = &view;
        args.backend      = &slow_backend;
        args.pool         = pool;
        flock_provider_t provider = nullptr;
        REQUIRE(flock_provider_register(
            mid, 1, R"({"group":{}})", &args, &provider) == FLOCK_SUCCESS);
        return provider;
    }

    void send_get_view() {
        get_view_id = MARGO_REGISTER(mid, "flock_get_view",
            get_view_in_t, get_view_out_t, NULL);
        REQUIRE(margo_create(mid, addr, get_view_id, &handle) == HG_SUCCESS);
        get_view_in_t in = {0};
        REQUIRE(margo_provider_iforward_timed(1, handle, &in, 5000.0, &req) == HG_SUCCESS);
    }

    flock_return_t receive_response() {
        REQUIRE(margo_wait(req) == HG_SUCCESS);
        get_view_out_t out = {};
        REQUIRE(margo_get_output(handle, &out) == HG_SUCCESS);
        auto ret = static_cast<flock_return_t>(out.ret);
        margo_free_output(handle, &out);
        margo_destroy(handle);
        return ret;
    }
};

TEST_CASE("Destroying a provider with get_view requests", "[get-view-destroy]") {

    TestContext context;
    g_slow_get_view = g_in_get_view = g_destroyed_too_early = false;

    SECTION("Request received but not yet handled") {
        // no execution stream runs this pool until the provider is destroyed
        ABT_pool pool = ABT_POOL_NULL;
        REQUIRE(ABT_pool_create_basic(ABT_POOL_FIFO_WAIT, ABT_POOL_ACCESS_MPMC,
                                      ABT_FALSE, &pool) == ABT_SUCCESS);
        auto provider = context.register_provider(pool);
        context.send_get_view();
        size_t pending = 0;
        while(pending == 0) {
            margo_thread_sleep(context.mid, 10);
            ABT_pool_get_size(pool, &pending);
        }
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);

        ABT_xstream es = ABT_XSTREAM_NULL;
        REQUIRE(ABT_xstream_create_basic(ABT_SCHED_BASIC_WAIT, 1, &pool,
                    ABT_SCHED_CONFIG_NULL, &es) == ABT_SUCCESS);
        REQUIRE(context.receive_response() == FLOCK_ERR_INVALID_PROVIDER);
        ABT_xstream_join(es);
        ABT_xstream_free(&es);

        // a new provider with the same ID uses its own pool
        ABT_pool handler_pool = ABT_POOL_NULL;
        margo_get_handler_pool(context.mid, &handler_pool);
        provider = context.register_provider(ABT_POOL_NULL);
        context.send_get_view();
        REQUIRE(context.receive_response() == FLOCK_SUCCESS);
        ABT_pool rpc_pool = ABT_POOL_NULL;
        hg_id_t id = 0;
        hg_bool_t flag = HG_FALSE;
        margo_provider_registered_name(context.mid, "flock_get_view", 1, &id, &flag);
        REQUIRE(margo_rpc_get_pool(context.mid, id, &rpc_pool) == HG_SUCCESS);
        REQUIRE(rpc_pool == handler_pool);
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);
        ABT_pool_free(&pool);
    }

    SECTION("Request being handled") {
        auto provider = context.register_provider(ABT_POOL_NULL);
        g_slow_get_view = true;
        context.send_get_view();
        while(!g_in_get_view) margo_thread_sleep(context.mid, 10);
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);
        REQUIRE_FALSE(g_destroyed_too_early);
        REQUIRE(context.receive_response() == FLOCK_SUCCESS);
    }
}
