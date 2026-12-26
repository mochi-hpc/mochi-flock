/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <margo.h>
#include <catch2/catch_test_macros.hpp>
#include <flock/flock-server.h>

static void on_finalize(void* uargs)
{
    *static_cast<bool*>(uargs) = true;
}

static flock_return_t failing_init_gateway(flock_gateway_init_args_t*, void**)
{
    return FLOCK_ERR_OTHER;
}

static flock_return_t register_provider(
        margo_instance_id mid, const char* config,
        flock_gateway_impl* gateway, flock_provider_t* provider)
{
    hg_addr_t addr = HG_ADDR_NULL;
    REQUIRE(margo_addr_self(mid, &addr) == HG_SUCCESS);
    char address[256];
    hg_size_t address_size = sizeof(address);
    REQUIRE(margo_addr_to_string(mid, address, &address_size, addr) == HG_SUCCESS);
    margo_addr_free(mid, addr);

    flock_group_view_t initial_view = FLOCK_GROUP_VIEW_INITIALIZER;
    flock_group_view_add_member(&initial_view, address, 42);

    struct flock_provider_args args = FLOCK_PROVIDER_ARGS_INIT;
    args.initial_view = &initial_view;
    args.gateway      = gateway;

    return flock_provider_register(mid, 42, config, &args, provider);
}

TEST_CASE("A failed provider registration does not finalize margo", "[register-failure]") {

    margo_instance_id mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 0);
    REQUIRE(mid != MARGO_INSTANCE_NULL);
    bool finalized = false;
    margo_push_prefinalize_callback(mid, on_finalize, &finalized);

    const char* valid_config = R"({"group":{"type":"static","config":{}}})";
    flock_provider_t provider = nullptr;

    SECTION("Backend fails to initialize") {
        const char* config = R"({
            "group":{"type":"centralized","config":{"ping_timeout_ms":"abc"}}
        })";
        REQUIRE(register_provider(mid, config, nullptr, &provider)
                == FLOCK_ERR_INVALID_CONFIG);
    }

    SECTION("Gateway fails to initialize") {
        flock_gateway_impl gateway = {};
        gateway.name         = "failing";
        gateway.init_gateway = failing_init_gateway;
        REQUIRE(register_provider(mid, valid_config, &gateway, &provider)
                == FLOCK_ERR_OTHER);
    }

    // margo must not have been finalized (if it was, mid is no longer usable)
    REQUIRE(!finalized);
    REQUIRE(provider == nullptr);

    // the same provider ID can still be used, and destroying that provider
    // must leave margo running as well
    REQUIRE(register_provider(mid, valid_config, nullptr, &provider) == FLOCK_SUCCESS);
    REQUIRE(flock_provider_destroy(provider) == FLOCK_SUCCESS);
    REQUIRE(!finalized);

    margo_finalize(mid);
    REQUIRE(finalized);
}
