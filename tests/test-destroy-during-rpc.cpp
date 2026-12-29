/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 *
 * Destroying a centralized or SWIM provider while another execution stream is
 * handling RPCs for it. Run with AddressSanitizer to detect accesses to a freed
 * backend context; a normal build only detects the ones that crash.
 */
#include <margo.h>
#include <catch2/catch_test_macros.hpp>
#include <flock/flock-server.h>
#include <string>
#include <vector>

// same layouts as the backends' inputs, whose serializers are used
MERCURY_GEN_PROC(test_update_in_t,
    ((uint8_t)(update))((hg_const_string_t)(address))((uint16_t)(provider_id)))
MERCURY_GEN_PROC(test_update_out_t, ((uint32_t)(ret)))
MERCURY_GEN_PROC(test_announce_in_t,
    ((uint8_t)(type))((hg_const_string_t)(address))((uint16_t)(provider_id))
    ((uint64_t)(incarnation))((hg_size_t)(num_gossip_entries)))

TEST_CASE("Destroying a provider while its RPCs are handled", "[destroy-during-rpc]") {

    // the RPC handlers run on their own execution stream
    margo_instance_id mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 1);
    REQUIRE(mid != MARGO_INSTANCE_NULL);
    hg_addr_t addr = HG_ADDR_NULL;
    REQUIRE(margo_addr_self(mid, &addr) == HG_SUCCESS);
    char self_addr[256];
    hg_size_t self_addr_size = sizeof(self_addr);
    REQUIRE(margo_addr_to_string(mid, self_addr, &self_addr_size, addr) == HG_SUCCESS);

    std::string type;
    SECTION("centralized") { type = "centralized"; }
    SECTION("swim") { type = "swim"; }

    std::string config = R"({"group":{"type":")" + type + R"(","config":{}}})";

    for(int round = 0; round < 50; ++round) {
        flock_group_view_t view = FLOCK_GROUP_VIEW_INITIALIZER;
        flock_group_view_add_member(&view, self_addr, 1);
        struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
        args.initial_view = &view;
        flock_provider_t provider = nullptr;
        REQUIRE(flock_provider_register(
            mid, 1, config.c_str(), &args, &provider) == FLOCK_SUCCESS);

        hg_id_t id = 0;
        test_update_in_t   update   = { FLOCK_MEMBER_DIED, self_addr, 123 };
        test_announce_in_t announce = { 0, self_addr, 1, 0, 0 };
        void* input = nullptr;
        if(type == "centralized") {
            id = MARGO_REGISTER(mid, "flock_centralized_membership_update",
                test_update_in_t, test_update_out_t, NULL);
            input = &update;
        } else {
            id = MARGO_REGISTER(mid, "flock_swim_announce",
                test_announce_in_t, void, NULL);
            input = &announce;
        }

        std::vector<hg_handle_t>   handles(8, HG_HANDLE_NULL);
        std::vector<margo_request> requests(8, MARGO_REQUEST_NULL);
        for(size_t i = 0; i < handles.size(); ++i) {
            REQUIRE(margo_create(mid, addr, id, &handles[i]) == HG_SUCCESS);
            REQUIRE(margo_provider_iforward_timed(
                1, handles[i], input, 5000.0, &requests[i]) == HG_SUCCESS);
        }
        // let some of the requests reach their handler
        margo_thread_sleep(mid, round % 5);

        REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);

        for(size_t i = 0; i < handles.size(); ++i) {
            REQUIRE(margo_wait(requests[i]) == HG_SUCCESS);
            margo_destroy(handles[i]);
        }
    }

    margo_addr_free(mid, addr);
    margo_finalize(mid);
}
