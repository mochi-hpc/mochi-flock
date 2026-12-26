/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <margo.h>
#include <catch2/catch_test_macros.hpp>
#include <flock/flock-server.h>
#include <flock/flock-client.h>
#include <flock/flock-group.h>
#include <sstream>
#include <memory>
#include "helper.hpp"

// stand-in for a secondary member that never answers its pings
static hg_handle_t       g_ping_handle = HG_HANDLE_NULL;

DECLARE_MARGO_RPC_HANDLER(unanswered_ping_ult)
static void unanswered_ping_ult(hg_handle_t h) {
    g_ping_handle = h;
}
DEFINE_MARGO_RPC_HANDLER(unanswered_ping_ult)

MERCURY_GEN_PROC(test_leave_in_t, ((uint16_t)(provider_id)))

struct TestContext {

    margo_instance_id mid = MARGO_INSTANCE_NULL;
    hg_addr_t         addr = HG_ADDR_NULL;

    TestContext() {
        mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 0);
        margo_set_log_level(mid, MARGO_LOG_TRACE);
        margo_addr_self(mid, &addr);
    }

    ~TestContext() {
        margo_addr_free(mid, addr);
        margo_finalize(mid);
    }
};

// Returns the number of members in the view held by the given provider
static size_t member_count(margo_instance_id mid, hg_addr_t addr, uint16_t provider_id) {
    flock_client_t client;
    REQUIRE(flock_client_init(mid, ABT_POOL_NULL, &client) == FLOCK_SUCCESS);
    flock_group_handle_t rh;
    REQUIRE(flock_group_handle_create(client,
            addr, provider_id, FLOCK_MODE_INIT_UPDATE, &rh) == FLOCK_SUCCESS);
    flock_group_view_t view = FLOCK_GROUP_VIEW_INITIALIZER;
    REQUIRE(flock_group_get_view(rh, &view) == FLOCK_SUCCESS);
    size_t count = flock_group_view_member_count(&view);
    flock_group_view_clear(&view);
    REQUIRE(flock_group_handle_release(rh) == FLOCK_SUCCESS);
    REQUIRE(flock_client_finalize(client) == FLOCK_SUCCESS);
    return count;
}

TEST_CASE("Leaving members of a centralized group", "[centralize]") {

    auto context = std::make_unique<TestContext>();

    char self_addr[256];
    hg_size_t self_addr_size = 256;
    margo_addr_to_string(context->mid, self_addr, &self_addr_size, context->addr);

    auto make_config = [&](double ping_interval_ms) {
        std::stringstream ss;
        ss << R"({"group":{"type":"centralized","config":{
                    "ping_timeout_ms": 30000.0,
                    "ping_interval_ms": )" << std::fixed << ping_interval_ms << R"(,
                    "primary_address": ")" << self_addr << R"(",
                    "primary_provider_id": 1}}})";
        return ss.str();
    };

    SECTION("A leaving member is removed without waiting for ping timeouts") {
        // long ping interval so that pings cannot remove the member
        auto config = make_config(60000.0);
        auto group = std::make_unique<TestGroup>(context->mid, 3, config.c_str());

        REQUIRE(flock_provider_destroy(group->providers.back()) == FLOCK_SUCCESS);
        group->providers.pop_back();
        margo_thread_sleep(context->mid, 500);

        REQUIRE(member_count(context->mid, context->addr, 1) == 2);
        REQUIRE(member_count(context->mid, context->addr, 2) == 2);
    }

    SECTION("A member that does not answer pings is removed") {
        // provider 2 is in the view but does not exist
        auto config = make_config(100.0);
        flock_group_view_t initial_view = FLOCK_GROUP_VIEW_INITIALIZER;
        flock_group_view_add_member(&initial_view, self_addr, 1);
        flock_group_view_add_member(&initial_view, self_addr, 2);
        struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
        args.initial_view = &initial_view;
        flock_provider_t primary = nullptr;
        REQUIRE(flock_provider_register(
            context->mid, 1, config.c_str(), &args, &primary) == FLOCK_SUCCESS);

        // the default is 3 failed pings before a member is considered dead
        margo_thread_sleep(context->mid, 2000);
        REQUIRE(member_count(context->mid, context->addr, 1) == 1);
        REQUIRE(flock_provider_destroy(primary) == FLOCK_SUCCESS);
    }

    SECTION("A member leaves while the primary is pinging it") {
        hg_id_t ping_id = MARGO_REGISTER_PROVIDER(context->mid,
            "flock_centralized_ping", uint64_t, void,
            unanswered_ping_ult, 2, ABT_POOL_NULL);
        REQUIRE(ping_id != 0);

        auto config = make_config(100.0);
        flock_group_view_t initial_view = FLOCK_GROUP_VIEW_INITIALIZER;
        flock_group_view_add_member(&initial_view, self_addr, 1);
        flock_group_view_add_member(&initial_view, self_addr, 2);
        struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
        args.initial_view = &initial_view;
        flock_provider_t primary = nullptr;
        REQUIRE(flock_provider_register(
            context->mid, 1, config.c_str(), &args, &primary) == FLOCK_SUCCESS);

        for(int i = 0; i < 100 && g_ping_handle == HG_HANDLE_NULL; ++i)
            margo_thread_sleep(context->mid, 100);
        REQUIRE(g_ping_handle != HG_HANDLE_NULL);

        // send the LEAVE that provider 2 would send while the ping is pending
        hg_id_t leave_id = MARGO_REGISTER(context->mid,
            "flock_centralized_leave", test_leave_in_t, void, NULL);
        hg_handle_t handle = HG_HANDLE_NULL;
        REQUIRE(margo_create(context->mid, context->addr, leave_id, &handle) == HG_SUCCESS);
        test_leave_in_t in = { 2 };
        REQUIRE(margo_provider_forward(1, handle, &in) == HG_SUCCESS);
        margo_destroy(handle);
        // let the primary's ping callback run to completion
        margo_thread_sleep(context->mid, 500);

        REQUIRE(member_count(context->mid, context->addr, 1) == 1);

        margo_respond(g_ping_handle, NULL);
        margo_destroy(g_ping_handle);
        g_ping_handle = HG_HANDLE_NULL;
        REQUIRE(flock_provider_destroy(primary) == FLOCK_SUCCESS);
    }
}
