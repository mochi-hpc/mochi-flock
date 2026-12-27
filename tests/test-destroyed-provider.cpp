/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 *
 * The dynamic backends keep their RPCs registered after the provider is
 * destroyed, with no data attached to them. These tests check that the data is
 * detached from all of them and that a late RPC is handled properly.
 */
#include <margo.h>
#include <catch2/catch_test_macros.hpp>
#include <flock/flock-server.h>
#include <string>
#include <vector>

MERCURY_GEN_PROC(test_join_in_t, ((uint16_t)(provider_id)))

// The client shares its margo instance with the providers, so the response is
// decoded with the backend's own serializer: this struct must have the layout of
// its join_out_t. The view is only decoded on success, and is left NULL here.
typedef struct test_join_out_t {
    uint32_t ret;
    void*    view;
} test_join_out_t;

static inline hg_return_t hg_proc_test_join_out_t(hg_proc_t proc, void* args) {
    return hg_proc_uint32_t(proc, &static_cast<test_join_out_t*>(args)->ret);
}
MERCURY_GEN_PROC(test_update_in_t,
    ((uint8_t)(update))((hg_const_string_t)(address))((uint16_t)(provider_id)))
MERCURY_GEN_PROC(test_update_out_t, ((uint32_t)(ret)))

struct TestContext {

    margo_instance_id mid  = MARGO_INSTANCE_NULL;
    hg_addr_t         addr = HG_ADDR_NULL;
    char              self_addr[256];

    TestContext() {
        mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 0);
        margo_addr_self(mid, &addr);
        hg_size_t size = sizeof(self_addr);
        margo_addr_to_string(mid, self_addr, &size, addr);
    }

    ~TestContext() {
        margo_addr_free(mid, addr);
        margo_finalize(mid);
    }

    // register a provider of a group whose only initial member is provider 1
    flock_return_t register_provider(
            uint16_t provider_id, const std::string& type, flock_provider_t* provider) {
        std::string config = R"({"group":{"type":")" + type + R"(","config":{)";
        if(type == "centralized")
            config += R"("primary_address":")" + std::string{self_addr}
                    + R"(","primary_provider_id":1)";
        config += "}}}";
        flock_group_view_t view = FLOCK_GROUP_VIEW_INITIALIZER;
        flock_group_view_add_member(&view, self_addr, 1);
        struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
        args.initial_view = &view;
        return flock_provider_register(mid, provider_id, config.c_str(), &args, provider);
    }

    // check that none of the backend's RPCs still points to the freed context
    void require_detached(const std::vector<const char*>& rpcs, uint16_t provider_id) {
        for(auto rpc : rpcs) {
            hg_id_t   id   = 0;
            hg_bool_t flag = HG_FALSE;
            REQUIRE(margo_provider_registered_name(
                mid, rpc, provider_id, &id, &flag) == HG_SUCCESS);
            REQUIRE(flag == HG_TRUE);
            INFO(rpc);
            REQUIRE(margo_registered_data(mid, id) == nullptr);
        }
    }

    // send a join request and return the code the provider responded with
    flock_return_t send_join(uint16_t provider_id) {
        hg_id_t id = MARGO_REGISTER(mid, "flock_centralized_join",
            test_join_in_t, test_join_out_t, NULL);
        hg_handle_t handle = HG_HANDLE_NULL;
        REQUIRE(margo_create(mid, addr, id, &handle) == HG_SUCCESS);
        test_join_in_t in = { 123 };
        REQUIRE(margo_provider_forward_timed(provider_id, handle, &in, 2000.0) == HG_SUCCESS);
        test_join_out_t out = {};
        REQUIRE(margo_get_output(handle, &out) == HG_SUCCESS);
        auto ret = static_cast<flock_return_t>(out.ret);
        margo_free_output(handle, &out);
        margo_destroy(handle);
        return ret;
    }
};

static const std::vector<const char*> centralized_rpcs = {
    "flock_centralized_ping",
    "flock_centralized_membership_update",
    "flock_centralized_get_view",
    "flock_centralized_leave",
    "flock_centralized_join"
};

static const std::vector<const char*> swim_rpcs = {
    "flock_swim_ping",
    "flock_swim_ping_req",
    "flock_swim_announce"
};

TEST_CASE("RPCs received after a provider is destroyed", "[destroyed-provider]") {

    TestContext context;
    flock_provider_t provider = nullptr;

    SECTION("Join after destroying a centralized provider") {
        REQUIRE(context.register_provider(1, "centralized", &provider) == FLOCK_SUCCESS);
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);
        REQUIRE(context.send_join(1) == FLOCK_ERR_OP_FORBIDDEN);
        context.require_detached(centralized_rpcs, 1);
    }

    SECTION("Join after a centralized provider failed to join") {
        // there is no provider 1, so provider 2 cannot join
        REQUIRE(context.register_provider(2, "centralized", &provider) != FLOCK_SUCCESS);
        REQUIRE(context.send_join(2) == FLOCK_ERR_OP_FORBIDDEN);
        context.require_detached(centralized_rpcs, 2);
    }

    SECTION("Membership update after destroying a centralized provider") {
        REQUIRE(context.register_provider(1, "centralized", &provider) == FLOCK_SUCCESS);
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);

        hg_id_t id = MARGO_REGISTER(context.mid, "flock_centralized_membership_update",
            test_update_in_t, test_update_out_t, NULL);
        // several times, so that a corrupted handle would get reused
        for(int i = 0; i < 16; ++i) {
            hg_handle_t handle = HG_HANDLE_NULL;
            REQUIRE(margo_create(context.mid, context.addr, id, &handle) == HG_SUCCESS);
            test_update_in_t in = { FLOCK_MEMBER_JOINED, context.self_addr, 123 };
            REQUIRE(margo_provider_forward_timed(1, handle, &in, 2000.0) == HG_SUCCESS);
            test_update_out_t out = {};
            REQUIRE(margo_get_output(handle, &out) == HG_SUCCESS);
            margo_free_output(handle, &out);
            REQUIRE(margo_destroy(handle) == HG_SUCCESS);
        }
    }

    SECTION("RPCs of a destroyed swim provider are detached") {
        REQUIRE(context.register_provider(1, "swim", &provider) == FLOCK_SUCCESS);
        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);
        context.require_detached(swim_rpcs, 1);
    }
}
