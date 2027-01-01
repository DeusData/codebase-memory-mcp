/*
 * test_daemon_application.c — RED contract for daemon-owned frontend state.
 */
#include "test_framework.h"
#include "test_helpers.h"

#include "cli/cli.h"
#include "daemon/application.h"
#include "daemon/application_internal.h"
#include "daemon/ipc.h"
#include "daemon/project_lock.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/log.h"
#include "foundation/platform.h"
#include "foundation/sha256.h"
#include "foundation/subprocess.h"
#include "foundation/workspace.h"
#include "mcp/mcp.h"
#include "mcp/mcp_internal.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "store/graph_mem.h"
#include "store/store.h"
#include "ui/config.h"
#include "watcher/watcher.h"
#include "sqlite3.h"

#include <stdint.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Observation-wait budget. This is a HANG DETECTOR, not a latency
 * assertion: every waiter returns the moment its condition holds, so green
 * runs never pay it. It must absorb ThreadSanitizer's 5-20x slowdown on a
 * loaded 3-core CI runner — at 2000 ms the cancel-delivery wait lost the
 * tail of that distribution once in seven otherwise-green TSan rounds. */
enum { APP_TEST_TIMEOUT_MS = 10000, APP_TEST_PATH_CAP = 1024 };

typedef struct {
    char runtime_parent[APP_TEST_PATH_CAP];
    cbm_daemon_ipc_endpoint_t *endpoint;
    cbm_project_lock_manager_t *external_locks;
    cbm_project_lock_manager_t *daemon_locks;
    cbm_project_lock_manager_t *worker_locks;
    cbm_project_lock_manager_t *probe_locks;
} app_project_lock_fixture_t;

static bool app_project_lock_fixture_cleanup(app_project_lock_fixture_t *fixture) {
    if (!fixture) {
        return false;
    }
    bool clean = true;
    if (fixture->daemon_locks &&
        cbm_project_lock_manager_free(&fixture->daemon_locks) != CBM_PRIVATE_FILE_LOCK_OK) {
        clean = false;
    }
    if (fixture->external_locks &&
        cbm_project_lock_manager_free(&fixture->external_locks) != CBM_PRIVATE_FILE_LOCK_OK) {
        clean = false;
    }
    if (fixture->worker_locks &&
        cbm_project_lock_manager_free(&fixture->worker_locks) != CBM_PRIVATE_FILE_LOCK_OK) {
        clean = false;
    }
    if (fixture->probe_locks &&
        cbm_project_lock_manager_free(&fixture->probe_locks) != CBM_PRIVATE_FILE_LOCK_OK) {
        clean = false;
    }
    if (!fixture->daemon_locks && !fixture->external_locks && !fixture->worker_locks &&
        !fixture->probe_locks) {
        cbm_daemon_ipc_endpoint_free(fixture->endpoint);
        fixture->endpoint = NULL;
        if (fixture->runtime_parent[0] && th_rmtree(fixture->runtime_parent) != 0) {
            clean = false;
        }
    } else {
        clean = false;
    }
    return clean;
}

static bool app_project_lock_fixture_init(app_project_lock_fixture_t *fixture) {
    if (!fixture) {
        return false;
    }
    memset(fixture, 0, sizeof(*fixture));
    if (!th_secure_runtime_parent_new(fixture->runtime_parent, sizeof(fixture->runtime_parent),
                                      "app-project-lock")) {
        return false;
    }
    fixture->endpoint = cbm_daemon_ipc_endpoint_new("fedcba9876543210", fixture->runtime_parent);
    if (fixture->endpoint) {
        fixture->external_locks = cbm_project_lock_manager_new(fixture->endpoint);
        fixture->daemon_locks = cbm_project_lock_manager_new(fixture->endpoint);
        fixture->worker_locks = cbm_project_lock_manager_new(fixture->endpoint);
        fixture->probe_locks = cbm_project_lock_manager_new(fixture->endpoint);
    }
    if (fixture->endpoint && fixture->external_locks && fixture->daemon_locks &&
        fixture->worker_locks && fixture->probe_locks) {
        return true;
    }
    (void)app_project_lock_fixture_cleanup(fixture);
    return false;
}

static bool app_project_lock_release(cbm_project_lock_lease_t **lease) {
    if (!lease) {
        return false;
    }
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (*lease && cbm_now_ms() < deadline) {
        (void)cbm_project_lock_lease_release(lease);
        if (*lease) {
            cbm_usleep(1000);
        }
    }
    return *lease == NULL;
}

/* Windows may briefly report an overlapping byte-range lock as BUSY while the
 * just-completed worker's handle close becomes visible to another manager.
 * Accept only that bounded handoff; IO/UNSAFE failures remain immediate. */
static cbm_private_file_lock_status_t app_project_lock_try_acquire_until_released(
    cbm_project_lock_manager_t *manager, const char *project,
    cbm_project_lock_lease_t **lease_out) {
    if (!lease_out) {
        return CBM_PRIVATE_FILE_LOCK_UNSAFE;
    }
    *lease_out = NULL;
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    cbm_private_file_lock_status_t status = CBM_PRIVATE_FILE_LOCK_BUSY;
    do {
        status = cbm_project_lock_try_acquire(manager, project, lease_out);
        if (status != CBM_PRIVATE_FILE_LOCK_BUSY) {
            return status;
        }
        cbm_usleep(1000);
    } while (cbm_now_ms() < deadline);
    return status;
}

static cbm_daemon_runtime_application_session_t *app_test_open(
    const cbm_daemon_runtime_application_callbacks_t *callbacks, cbm_daemon_client_id_t client_id) {
    return callbacks->session_open(callbacks->context, client_id, 1234);
}

static atomic_uint_fast64_t g_app_test_request_token = ATOMIC_VAR_INIT(1);

static cbm_daemon_runtime_application_status_t app_test_request_tagged(
    const cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session,
    cbm_daemon_runtime_application_token_t request_token, const uint8_t *request,
    uint32_t request_length, uint8_t **response_out, uint32_t *response_length_out) {
    return callbacks->request(callbacks->context, session, request_token, request, request_length,
                              response_out, response_length_out);
}

static cbm_daemon_runtime_application_status_t app_test_request(
    const cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session, const uint8_t *request,
    uint32_t request_length, uint8_t **response_out, uint32_t *response_length_out) {
    cbm_daemon_runtime_application_token_t request_token =
        atomic_fetch_add_explicit(&g_app_test_request_token, 1, memory_order_relaxed);
    return app_test_request_tagged(callbacks, session, request_token, request, request_length,
                                   response_out, response_length_out);
}

static bool app_test_context_request_options(const char *root, const char *allowed,
                                             cbm_mcp_tool_profile_t tool_profile,
                                             const char *hook_event, const char *hook_dialect,
                                             uint8_t **request_out, uint32_t *length_out) {
    size_t root_length = strlen(root);
    size_t allowed_length = allowed ? strlen(allowed) : 0;
    size_t event_length = hook_event ? strlen(hook_event) : 0;
    size_t dialect_length = hook_dialect ? strlen(hook_dialect) : 0;
    size_t total = 19U + root_length + allowed_length + event_length + dialect_length;
    if (root_length == 0 || root_length > UINT32_MAX || allowed_length > UINT32_MAX ||
        event_length > UINT32_MAX || dialect_length > UINT32_MAX || total > UINT32_MAX) {
        return false;
    }
    uint8_t *request = calloc(1, total);
    if (!request) {
        return false;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_SET_CONTEXT;
    request[1] = (uint8_t)(root_length >> 24);
    request[2] = (uint8_t)(root_length >> 16);
    request[3] = (uint8_t)(root_length >> 8);
    request[4] = (uint8_t)root_length;
    request[5] = allowed ? 1U : 0U;
    request[6] = (uint8_t)(allowed_length >> 24);
    request[7] = (uint8_t)(allowed_length >> 16);
    request[8] = (uint8_t)(allowed_length >> 8);
    request[9] = (uint8_t)allowed_length;
    request[10] = (uint8_t)tool_profile;
    request[11] = (uint8_t)(event_length >> 24);
    request[12] = (uint8_t)(event_length >> 16);
    request[13] = (uint8_t)(event_length >> 8);
    request[14] = (uint8_t)event_length;
    request[15] = (uint8_t)(dialect_length >> 24);
    request[16] = (uint8_t)(dialect_length >> 16);
    request[17] = (uint8_t)(dialect_length >> 8);
    request[18] = (uint8_t)dialect_length;
    memcpy(request + 19, root, root_length);
    if (allowed_length > 0) {
        memcpy(request + 19 + root_length, allowed, allowed_length);
    }
    if (event_length > 0) {
        memcpy(request + 19 + root_length + allowed_length, hook_event, event_length);
    }
    if (dialect_length > 0) {
        memcpy(request + 19 + root_length + allowed_length + event_length, hook_dialect,
               dialect_length);
    }
    *request_out = request;
    *length_out = (uint32_t)total;
    return true;
}

static bool app_test_context_request(const char *root, const char *allowed, uint8_t **request_out,
                                     uint32_t *length_out) {
    return app_test_context_request_options(root, allowed, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL,
                                            request_out, length_out);
}

static bool app_test_text_request(cbm_daemon_application_request_kind_t kind, const char *text,
                                  uint8_t **request_out, uint32_t *length_out) {
    size_t text_length = strlen(text);
    if (text_length == 0 || text_length >= UINT32_MAX) {
        return false;
    }
    uint8_t *request = malloc(text_length + 1U);
    if (!request) {
        return false;
    }
    request[0] = (uint8_t)kind;
    memcpy(request + 1, text, text_length);
    *request_out = request;
    *length_out = (uint32_t)text_length + 1U;
    return true;
}

static bool app_test_tool_request(const char *tool, const char *args, uint8_t **request_out,
                                  uint32_t *length_out) {
    size_t tool_length = strlen(tool);
    size_t args_length = strlen(args);
    size_t total = 5U + tool_length + args_length;
    if (tool_length == 0 || args_length == 0 || total > UINT32_MAX) {
        return false;
    }
    uint8_t *request = malloc(total);
    if (!request) {
        return false;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_TOOL;
    request[1] = (uint8_t)(tool_length >> 24);
    request[2] = (uint8_t)(tool_length >> 16);
    request[3] = (uint8_t)(tool_length >> 8);
    request[4] = (uint8_t)tool_length;
    memcpy(request + 5, tool, tool_length);
    memcpy(request + 5 + tool_length, args, args_length);
    *request_out = request;
    *length_out = (uint32_t)total;
    return true;
}

static cbm_daemon_runtime_application_status_t app_test_ui_config_request(
    const cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session, uint8_t mask, uint8_t enabled, uint32_t port,
    uint32_t request_length) {
    uint8_t request[7] = {
        CBM_DAEMON_APPLICATION_REQUEST_SET_UI_CONFIG,
        mask,
        enabled,
        (uint8_t)(port >> 24),
        (uint8_t)(port >> 16),
        (uint8_t)(port >> 8),
        (uint8_t)port,
    };
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t status =
        app_test_request(callbacks, session, request, request_length, &response, &response_length);
    if (response || response_length != 0) {
        free(response);
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    return status;
}

TEST(daemon_application_new_session_does_not_retain_initial_store) {
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 300);

    bool retains_store = session && cbm_daemon_application_session_retains_store_for_test(session);

    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_NOT_NULL(application);
    ASSERT_NOT_NULL(session);
    ASSERT_FALSE(retains_store);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_request_cancel_is_scoped_to_exact_token) {
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-request-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 301);
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    bool request_created =
        root_ok && app_test_context_request(root, root, &request, &request_length);
    cbm_daemon_runtime_application_token_t cancelled_token = UINT64_C(7001);
    cbm_daemon_runtime_application_token_t next_token = UINT64_C(7002);
    uint8_t *cancelled_response = NULL;
    uint32_t cancelled_response_length = 0;
    cbm_daemon_runtime_application_status_t cancelled_status =
        CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    uint8_t *next_response = NULL;
    uint32_t next_response_length = 0;
    cbm_daemon_runtime_application_status_t next_status =
        CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;

    if (session && request_created) {
        callbacks.request_cancel(callbacks.context, session, cancelled_token);
        cancelled_status =
            app_test_request_tagged(&callbacks, session, cancelled_token, request, request_length,
                                    &cancelled_response, &cancelled_response_length);
        /* A late duplicate for the completed token must not poison the next
         * unique request on this still-live session. */
        callbacks.request_cancel(callbacks.context, session, cancelled_token);
        next_status =
            app_test_request_tagged(&callbacks, session, next_token, request, request_length,
                                    &next_response, &next_response_length);
    }

    free(request);
    free(cancelled_response);
    free(next_response);
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (root_ok) {
        (void)cbm_rmdir(root);
    }

    ASSERT_TRUE(root_ok);
    ASSERT_NOT_NULL(application);
    ASSERT_NOT_NULL(session);
    ASSERT_TRUE(request_created);
    ASSERT_EQ(cancelled_status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_EQ(cancelled_response_length, 0);
    ASSERT_EQ(next_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(next_response_length, 0);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_ui_config_updates_are_masked_and_serialized) {
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-ui-config-XXXXXX", cbm_tmpdir());
    bool cache_ok = cbm_mkdtemp(cache) != NULL;
    char *old_cache = getenv("CBM_CACHE_DIR") ? strdup(getenv("CBM_CACHE_DIR")) : NULL;
    bool env_ok = cache_ok && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_ui_config_t initial = {.ui_enabled = false, .ui_port = 9749};
    bool initial_saved = env_ok && cbm_ui_config_save(&initial);

    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *enabled_session = app_test_open(&callbacks, 301);
    cbm_daemon_runtime_application_session_t *port_session = app_test_open(&callbacks, 302);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *context_response = NULL;
    uint32_t context_response_length = 0;
    bool context_encoded =
        cache_ok && app_test_context_request(cache, cache, &context, &context_length);
    bool contexts_set =
        context_encoded && enabled_session && port_session &&
        app_test_request(&callbacks, enabled_session, context, context_length, &context_response,
                         &context_response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(context_response);
    context_response = NULL;
    context_response_length = 0;
    contexts_set =
        contexts_set &&
        app_test_request(&callbacks, port_session, context, context_length, &context_response,
                         &context_response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(context_response);

    /* Each request deliberately carries a stale value for the unmasked field.
     * Whole-struct replacement would lose one update; masked daemon-side
     * read-modify-write must preserve both regardless of request order. */
    cbm_daemon_runtime_application_status_t enabled_status = app_test_ui_config_request(
        &callbacks, enabled_session, CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED, 1, 0, 7);
    cbm_daemon_runtime_application_status_t port_status = app_test_ui_config_request(
        &callbacks, port_session, CBM_DAEMON_APPLICATION_UI_CONFIG_PORT, 0, 18432, 7);

    cbm_ui_config_t updated = {0};
    cbm_ui_config_load(&updated);

    if (enabled_session) {
        callbacks.session_close(callbacks.context, enabled_session);
    }
    if (port_session) {
        callbacks.session_close(callbacks.context, port_session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(context);
    if (old_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", old_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(old_cache);
    (void)th_rmtree(cache);

    ASSERT_TRUE(cache_ok);
    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(initial_saved);
    ASSERT_NOT_NULL(application);
    ASSERT_NOT_NULL(enabled_session);
    ASSERT_NOT_NULL(port_session);
    ASSERT_TRUE(contexts_set);
    ASSERT_EQ(enabled_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(port_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(updated.ui_enabled);
    ASSERT_EQ(updated.ui_port, 18432);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_ui_config_rejects_noncanonical_frames) {
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-ui-frame-XXXXXX", cbm_tmpdir());
    bool cache_ok = cbm_mkdtemp(cache) != NULL;
    char *old_cache = getenv("CBM_CACHE_DIR") ? strdup(getenv("CBM_CACHE_DIR")) : NULL;
    bool env_ok = cache_ok && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_ui_config_t initial = {.ui_enabled = false, .ui_port = 9749};
    bool initial_saved = env_ok && cbm_ui_config_save(&initial);

    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 303);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *context_response = NULL;
    uint32_t context_response_length = 0;
    bool context_encoded =
        cache_ok && app_test_context_request(cache, cache, &context, &context_length);
    bool context_set =
        context_encoded && session &&
        app_test_request(&callbacks, session, context, context_length, &context_response,
                         &context_response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(context_response);

    cbm_daemon_runtime_application_status_t short_frame = app_test_ui_config_request(
        &callbacks, session, CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED, 1, 0, 6);
    cbm_daemon_runtime_application_status_t empty_mask =
        app_test_ui_config_request(&callbacks, session, 0, 0, 0, 7);
    cbm_daemon_runtime_application_status_t unknown_mask =
        app_test_ui_config_request(&callbacks, session, 0x80, 0, 0, 7);
    cbm_daemon_runtime_application_status_t invalid_boolean = app_test_ui_config_request(
        &callbacks, session, CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED, 2, 0, 7);
    cbm_daemon_runtime_application_status_t invalid_port = app_test_ui_config_request(
        &callbacks, session, CBM_DAEMON_APPLICATION_UI_CONFIG_PORT, 0, 65536, 7);
    cbm_daemon_runtime_application_status_t nonzero_unused = app_test_ui_config_request(
        &callbacks, session, CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED, 1, 9749, 7);

    cbm_ui_config_t unchanged = {0};
    cbm_ui_config_load(&unchanged);
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(context);
    if (old_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", old_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(old_cache);
    (void)th_rmtree(cache);

    ASSERT_TRUE(cache_ok);
    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(initial_saved);
    ASSERT_NOT_NULL(application);
    ASSERT_NOT_NULL(session);
    ASSERT_TRUE(context_set);
    ASSERT_EQ(short_frame, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(empty_mask, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(unknown_mask, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(invalid_boolean, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(invalid_port, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(nonzero_unused, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_FALSE(unchanged.ui_enabled);
    ASSERT_EQ(unchanged.ui_port, 9749);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_ui_readiness_proof_is_generation_bound_before_context) {
    uint8_t first_secret[CBM_SHA256_DIGEST_LEN];
    uint8_t second_secret[CBM_SHA256_DIGEST_LEN];
    uint8_t request[1U + CBM_SHA256_DIGEST_LEN];
    for (size_t index = 0; index < CBM_SHA256_DIGEST_LEN; index++) {
        first_secret[index] = (uint8_t)index;
        second_secret[index] = (uint8_t)(index + 1U);
        request[index + 1U] = (uint8_t)(index + 32U);
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_UI_READINESS_PROOF;
    static const uint8_t expected_first[CBM_SHA256_DIGEST_LEN] = {
        0x62, 0x21, 0x5d, 0xe7, 0xbd, 0xdc, 0xea, 0x7e, 0x2c, 0x40, 0x47,
        0xff, 0x6b, 0xb9, 0x4f, 0x8d, 0x18, 0x26, 0x2f, 0xc8, 0xb3, 0xf3,
        0x64, 0x81, 0x34, 0xbb, 0x7d, 0x44, 0x15, 0x8f, 0xf8, 0x4d,
    };
    static const uint8_t expected_second[CBM_SHA256_DIGEST_LEN] = {
        0xe3, 0xb0, 0x69, 0x53, 0x9c, 0x19, 0xc2, 0x2d, 0x3f, 0x6d, 0x34,
        0x60, 0x67, 0x86, 0x15, 0x78, 0xbe, 0xa9, 0xc4, 0xb9, 0xe4, 0x61,
        0xcb, 0xf9, 0xb8, 0x06, 0xad, 0x1b, 0xcd, 0x64, 0xa4, 0x81,
    };

    cbm_daemon_application_config_t first_config = {
        .ui_readiness_secret = first_secret,
        .ui_readiness_secret_length = sizeof(first_secret),
    };
    cbm_daemon_application_config_t second_config = {
        .ui_readiness_secret = second_secret,
        .ui_readiness_secret_length = sizeof(second_secret),
    };
    cbm_daemon_application_t *first = cbm_daemon_application_new(&first_config);
    cbm_daemon_application_t *second = cbm_daemon_application_new(&second_config);
    cbm_daemon_application_t *without_secret = cbm_daemon_application_new(NULL);
    cbm_daemon_application_config_t malformed_config = {
        .ui_readiness_secret = first_secret,
        .ui_readiness_secret_length = sizeof(first_secret) - 1U,
    };
    cbm_daemon_application_t *malformed = cbm_daemon_application_new(&malformed_config);

    cbm_daemon_runtime_application_callbacks_t first_callbacks =
        cbm_daemon_application_runtime_callbacks(first);
    cbm_daemon_runtime_application_callbacks_t second_callbacks =
        cbm_daemon_application_runtime_callbacks(second);
    cbm_daemon_runtime_application_callbacks_t no_secret_callbacks =
        cbm_daemon_application_runtime_callbacks(without_secret);
    cbm_daemon_runtime_application_session_t *first_session =
        first ? app_test_open(&first_callbacks, 304) : NULL;
    cbm_daemon_runtime_application_session_t *second_session =
        second ? app_test_open(&second_callbacks, 305) : NULL;
    cbm_daemon_runtime_application_session_t *no_secret_session =
        without_secret ? app_test_open(&no_secret_callbacks, 306) : NULL;

    uint8_t *first_response = NULL;
    uint32_t first_length = 0;
    cbm_daemon_runtime_application_status_t first_status =
        first_session ? app_test_request(&first_callbacks, first_session, request, sizeof(request),
                                         &first_response, &first_length)
                      : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    uint8_t *second_response = NULL;
    uint32_t second_length = 0;
    cbm_daemon_runtime_application_status_t second_status =
        second_session ? app_test_request(&second_callbacks, second_session, request,
                                          sizeof(request), &second_response, &second_length)
                       : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    uint8_t *malformed_response = NULL;
    uint32_t malformed_length = 0;
    cbm_daemon_runtime_application_status_t short_status =
        first_session
            ? app_test_request(&first_callbacks, first_session, request, sizeof(request) - 1U,
                               &malformed_response, &malformed_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(malformed_response);
    malformed_response = NULL;
    malformed_length = 0;
    uint8_t long_request[2U + CBM_SHA256_DIGEST_LEN];
    memcpy(long_request, request, sizeof(request));
    long_request[sizeof(long_request) - 1U] = 0;
    cbm_daemon_runtime_application_status_t long_status =
        first_session
            ? app_test_request(&first_callbacks, first_session, long_request, sizeof(long_request),
                               &malformed_response, &malformed_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(malformed_response);
    malformed_response = NULL;
    malformed_length = 0;
    cbm_daemon_runtime_application_status_t no_secret_status =
        no_secret_session
            ? app_test_request(&no_secret_callbacks, no_secret_session, request, sizeof(request),
                               &malformed_response, &malformed_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(malformed_response);

    if (first_session) {
        first_callbacks.session_close(first_callbacks.context, first_session);
    }
    if (second_session) {
        second_callbacks.session_close(second_callbacks.context, second_session);
    }
    if (no_secret_session) {
        no_secret_callbacks.session_close(no_secret_callbacks.context, no_secret_session);
    }
    bool first_stopped = first && cbm_daemon_application_shutdown(first, APP_TEST_TIMEOUT_MS);
    bool second_stopped = second && cbm_daemon_application_shutdown(second, APP_TEST_TIMEOUT_MS);
    bool no_secret_stopped =
        without_secret && cbm_daemon_application_shutdown(without_secret, APP_TEST_TIMEOUT_MS);
    bool malformed_rejected = malformed == NULL;
    bool first_exact = first_response && first_length == sizeof(expected_first) &&
                       memcmp(first_response, expected_first, sizeof(expected_first)) == 0;
    bool second_exact = second_response && second_length == sizeof(expected_second) &&
                        memcmp(second_response, expected_second, sizeof(expected_second)) == 0;
    bool generations_differ = first_response && second_response &&
                              memcmp(first_response, second_response, CBM_SHA256_DIGEST_LEN) != 0;
    cbm_daemon_application_free(first);
    cbm_daemon_application_free(second);
    cbm_daemon_application_free(without_secret);
    cbm_daemon_application_free(malformed);
    free(first_response);
    free(second_response);

    ASSERT_NOT_NULL(first);
    ASSERT_NOT_NULL(second);
    ASSERT_NOT_NULL(without_secret);
    ASSERT_TRUE(malformed_rejected);
    ASSERT_NOT_NULL(first_session);
    ASSERT_NOT_NULL(second_session);
    ASSERT_NOT_NULL(no_secret_session);
    ASSERT_EQ(first_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(first_exact);
    ASSERT_EQ(second_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(second_exact);
    ASSERT_TRUE(generations_differ);
    ASSERT_EQ(short_status, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(long_status, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(no_secret_status, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_TRUE(first_stopped);
    ASSERT_TRUE(second_stopped);
    ASSERT_TRUE(no_secret_stopped);
    PASS();
}

TEST(daemon_application_requires_immutable_explicit_context) {
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 1);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-context-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *mcp = NULL;
    uint32_t mcp_length = 0;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool mcp_ok = app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}", &mcp,
                                        &mcp_length);
    cbm_daemon_runtime_application_status_t before =
        app_test_request(&callbacks, session, mcp, mcp_length, &response, &response_length);
    free(response);
    response = NULL;
    bool context_ok = root_ok && app_test_context_request(root, root, &context, &context_length);
    cbm_daemon_runtime_application_status_t first =
        context_ok ? app_test_request(&callbacks, session, context, context_length, &response,
                                      &response_length)
                   : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t repeated =
        context_ok ? app_test_request(&callbacks, session, context, context_length, &response,
                                      &response_length)
                   : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t after =
        app_test_request(&callbacks, session, mcp, mcp_length, &response, &response_length);
    bool ping_response =
        response && response_length > 0 && strstr((const char *)response, "\"result\":{}") != NULL;

    callbacks.session_close(callbacks.context, session);
    (void)cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(mcp);
    free(context);
    free(response);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(application != NULL);
    ASSERT_TRUE(session != NULL);
    ASSERT_TRUE(mcp_ok);
    ASSERT_EQ(before, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(first, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(repeated, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(after, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(ping_response);
    PASS();
}

TEST(daemon_application_accepts_utf8_session_context_root) {
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-context-caf\xC3\xA9-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 311);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool context_ok = root_ok && app_test_context_request(root, root, &context, &context_length);
    cbm_daemon_runtime_application_status_t status =
        context_ok ? app_test_request(&callbacks, session, context, context_length, &response,
                                      &response_length)
                   : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;

    free(context);
    free(response);
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (root_ok) {
        (void)cbm_rmdir(root);
    }

    ASSERT_TRUE(root_ok);
    ASSERT_NOT_NULL(application);
    ASSERT_NOT_NULL(session);
    ASSERT_TRUE(context_ok);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(response_length, 0);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_mcp_notification_has_no_response) {
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 2);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-notify-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *notification = NULL;
    uint32_t notification_length = 0;
    uint8_t *response = (uint8_t *)(uintptr_t)1;
    uint32_t response_length = UINT32_MAX;
    bool encoded =
        root_ok && app_test_context_request(root, NULL, &context, &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}",
                              &notification, &notification_length);
    cbm_daemon_runtime_application_status_t context_status =
        encoded ? app_test_request(&callbacks, session, context, context_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = (uint8_t *)(uintptr_t)1;
    response_length = UINT32_MAX;
    cbm_daemon_runtime_application_status_t notification_status =
        encoded ? app_test_request(&callbacks, session, notification, notification_length,
                                   &response, &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;

    callbacks.session_close(callbacks.context, session);
    cbm_daemon_application_free(application);
    free(context);
    free(notification);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(encoded);
    ASSERT_EQ(context_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(notification_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(response == NULL);
    ASSERT_EQ(response_length, 0);
    PASS();
}

static int app_test_index_noop(const char *project_name, const char *root_path, void *context) {
    (void)project_name;
    (void)root_path;
    (void)context;
    return 0;
}

static bool app_test_create_empty_file(const char *path) {
    FILE *file = path ? cbm_fopen(path, "wb") : NULL;
    return file && fclose(file) == 0;
}

static int app_test_git(const char *root, const char *operation, const char *argument_one,
                        const char *argument_two) {
    const char *git = "git";
#ifdef _WIN32
    char git_executable[APP_TEST_PATH_CAP];
    const char *resolved = cbm_find_cli("git", cbm_get_home_dir());
    int resolved_length =
        resolved ? snprintf(git_executable, sizeof(git_executable), "%s", resolved) : -1;
    if (resolved_length <= 0 || (size_t)resolved_length >= sizeof(git_executable)) {
        return -1;
    }
    git = git_executable;
#endif
    const char *argv[] = {git, "-C", root, operation, argument_one, argument_two, NULL};
    cbm_proc_opts_t options = {0};
    cbm_proc_result_t result = {0};
    options.bin = git;
    options.argv = argv;
    options.quiet_timeout_ms = 10000;
    return cbm_subprocess_run(&options, &result) == 0 && result.outcome == CBM_PROC_CLEAN ? 0 : -1;
}

/* Rebase guard: restricted MCP profiles are a property of one authenticated
 * daemon session. Before profile propagation, the daemon silently created a
 * full-surface MCP server, subscribed that session to the shared watcher, and
 * still accepted raw UI mutations. */
TEST(daemon_application_restricted_profile_owns_no_background_surfaces) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-profile-root-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-profile-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok =
        dirs_ok && (!had_cache || saved_cache) && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_ui_config_t initial_ui = {.ui_enabled = false, .ui_port = 9749};
    bool ui_ready = env_ok && cbm_ui_config_save(&initial_ui);
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    if (project) {
        (void)snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    }
    bool db_ok = project && app_test_create_empty_file(db_path);
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {.watcher = watcher};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 304);

    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *initialize = NULL;
    uint32_t initialize_length = 0;
    uint8_t *index_call = NULL;
    uint32_t index_call_length = 0;
    bool encoded =
        db_ok && session &&
        app_test_context_request_options(root, root, CBM_MCP_TOOL_PROFILE_SCOUT, NULL, NULL,
                                         &context, &context_length) &&
        app_test_text_request(
            CBM_DAEMON_APPLICATION_REQUEST_MCP,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}", &initialize,
            &initialize_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\","
                              "\"params\":{\"name\":\"index_repository\",\"arguments\":{}}}",
                              &index_call, &index_call_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t context_status =
        encoded ? app_test_request(&callbacks, session, context, context_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t initialize_status =
        context_status == CBM_DAEMON_RUNTIME_APPLICATION_OK
            ? app_test_request(&callbacks, session, initialize, initialize_length, &response,
                               &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool scout_surface = response && strstr((const char *)response, "scout tool profile") &&
                         !strstr((const char *)response, "index_repository");
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t index_status =
        initialize_status == CBM_DAEMON_RUNTIME_APPLICATION_OK
            ? app_test_request(&callbacks, session, index_call, index_call_length, &response,
                               &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool index_refused =
        response && strstr((const char *)response, "not available in the scout tool profile");
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t ui_status = app_test_ui_config_request(
        &callbacks, session, CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED, 1, 0, 7);
    int watch_count = watcher ? cbm_watcher_watch_count(watcher) : -1;
    size_t active_jobs = application ? cbm_daemon_application_active_jobs(application) : SIZE_MAX;
    cbm_ui_config_t final_ui = {0};
    cbm_ui_config_load(&final_ui);

    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (watcher) {
        cbm_watcher_stop(watcher);
        cbm_watcher_free(watcher);
    }
    cbm_store_close(store);
    free(context);
    free(initialize);
    free(index_call);
    free(project);
    (void)cbm_unlink(db_path);
    (void)cbm_rmdir(root);
    if (had_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);
    (void)th_rmtree(cache);

    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(ui_ready);
    ASSERT_TRUE(db_ok);
    ASSERT_TRUE(encoded);
    ASSERT_EQ(context_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(initialize_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(scout_surface);
    ASSERT_EQ(index_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(index_refused);
    ASSERT_EQ(ui_status, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_EQ(watch_count, 0);
    ASSERT_EQ(active_jobs, 0);
    ASSERT_FALSE(final_ui.ui_enabled);
    ASSERT_TRUE(stopped);
    PASS();
}

/* The thin hook process parses CLI metadata, but the daemon owns the MCP
 * session and therefore must retain that metadata with the session context.
 * Copilot deliberately omits the event from stdin, making this non-vacuous. */
TEST(daemon_application_hook_context_preserves_event_and_dialect) {
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-hook-context-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 305);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char input[APP_TEST_PATH_CAP + 32];
    (void)snprintf(input, sizeof(input), "{\"cwd\":\"%s\"}", root);
    uint8_t *hook = NULL;
    uint32_t hook_length = 0;
    bool encoded =
        root_ok && session &&
        app_test_context_request_options(root, root, CBM_MCP_TOOL_PROFILE_ALL, "SessionStart",
                                         "copilot", &context, &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_HOOK_AUGMENT, input, &hook,
                              &hook_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t context_status =
        encoded ? app_test_request(&callbacks, session, context, context_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = NULL;
    cbm_daemon_runtime_application_status_t hook_status =
        context_status == CBM_DAEMON_RUNTIME_APPLICATION_OK
            ? app_test_request(&callbacks, session, hook, hook_length, &response, &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool copilot_shape = response && strstr((const char *)response, "additionalContext") &&
                         strstr((const char *)response, "Session context") &&
                         !strstr((const char *)response, "hookSpecificOutput");

    free(response);
    free(context);
    free(hook);
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (root_ok) {
        (void)cbm_rmdir(root);
    }

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(encoded);
    ASSERT_EQ(context_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(hook_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(copilot_shape);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_reference_counts_one_shared_watch) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    bool saved_cache_ok = !had_cache || saved_cache;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-watch-root-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-watch-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = saved_cache_ok && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    FILE *db = NULL;
    if (project) {
        snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
        db = cbm_fopen(db_path, "wb");
    }
    bool db_ok = db && fclose(db) == 0;
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {.watcher = watcher, .config = NULL};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *first_session = app_test_open(&callbacks, 10);
    cbm_daemon_runtime_application_session_t *second_session = app_test_open(&callbacks, 11);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded = dirs_ok && db_ok &&
                   app_test_context_request(root, root, &context, &context_length) &&
                   app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                         "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}",
                                         &ping, &ping_length);
    bool requests_ok = encoded;
    cbm_daemon_runtime_application_session_t *sessions[2] = {first_session, second_session};
    for (size_t i = 0; requests_ok && i < 2; i++) {
        requests_ok = app_test_request(&callbacks, sessions[i], context, context_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                      app_test_request(&callbacks, sessions[i], ping, ping_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
    }
    int shared_count = cbm_watcher_watch_count(watcher);
    callbacks.session_cancel(callbacks.context, first_session);
    int after_first_cancel = cbm_watcher_watch_count(watcher);
    callbacks.session_cancel(callbacks.context, second_session);
    int after_final_cancel = cbm_watcher_watch_count(watcher);
    callbacks.session_close(callbacks.context, first_session);
    int after_first_close = cbm_watcher_watch_count(watcher);
    callbacks.session_close(callbacks.context, second_session);
    int after_final_close = cbm_watcher_watch_count(watcher);

    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(context);
    free(ping);
    free(response);
    free(project);
    (void)cbm_unlink(db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(requests_ok);
    ASSERT_EQ(shared_count, 1);
    ASSERT_EQ(after_first_cancel, 1);
    ASSERT_EQ(after_final_cancel, 0);
    ASSERT_EQ(after_first_close, 0);
    ASSERT_EQ(after_final_close, 0);
    PASS();
}

/* #2167: index_status must say whether a project is kept fresh by the
 * watcher. Only the MCP session's own project is watched; any other indexed
 * project reports watched=false with the reason, instead of silently going
 * stale (the reporter indexed via the CLI and waited for auto-sync). */
static bool app_test_seed_project_db(const char *cache, const char *project, const char *root,
                                     char *db_path, size_t db_path_size) {
    snprintf(db_path, db_path_size, "%s/%s.db", cache, project);
    cbm_store_t *seed = cbm_store_open_path(db_path);
    bool seeded = seed && cbm_store_upsert_project(seed, project, root) == CBM_STORE_OK;
    if (seed) {
        cbm_store_close(seed);
    }
    return seeded;
}

static void app_test_unlink_project_db(const char *db_path) {
    char sidecar[APP_TEST_PATH_CAP];
    if (!db_path[0]) {
        return;
    }
    (void)cbm_unlink(db_path);
    snprintf(sidecar, sizeof(sidecar), "%s-wal", db_path);
    (void)cbm_unlink(sidecar);
    snprintf(sidecar, sizeof(sidecar), "%s-shm", db_path);
    (void)cbm_unlink(sidecar);
}

/* The tool result embeds the JSON document as escaped text: match
 * \"key\":value inside it. */
static bool app_test_response_has(const char *response, const char *key, const char *value) {
    char needle[APP_TEST_PATH_CAP];
    snprintf(needle, sizeof(needle), "\\\"%s\\\":%s", key, value);
    return response && strstr(response, needle) != NULL;
}

static char *app_test_index_status(const cbm_daemon_runtime_application_callbacks_t *callbacks,
                                   cbm_daemon_runtime_application_session_t *session,
                                   const char *project) {
    char args[APP_TEST_PATH_CAP];
    snprintf(args, sizeof(args), "{\"project\":\"%s\",\"format\":\"json\"}", project);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    if (!app_test_tool_request("index_status", args, &tool, &tool_length) ||
        app_test_request(callbacks, session, tool, tool_length, &response, &response_length) !=
            CBM_DAEMON_RUNTIME_APPLICATION_OK) {
        free(response);
        response = NULL;
    }
    free(tool);
    return (char *)response;
}

TEST(daemon_application_index_status_reports_watch_issue2167) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    char root[APP_TEST_PATH_CAP];
    char other_root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-status-root-XXXXXX", cbm_tmpdir());
    snprintf(other_root, sizeof(other_root), "%s/cbm-app-status-other-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-status-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok =
        cbm_mkdtemp(root) != NULL && cbm_mkdtemp(other_root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = (!had_cache || saved_cache) && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char *other_project = dirs_ok ? cbm_project_name_from_path(other_root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    char other_db_path[APP_TEST_PATH_CAP] = {0};
    bool seeded = project && other_project &&
                  app_test_seed_project_db(cache, project, root, db_path, sizeof(db_path)) &&
                  app_test_seed_project_db(cache, other_project, other_root, other_db_path,
                                           sizeof(other_db_path));
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {.watcher = watcher, .config = NULL};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 21);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    /* Context + one MCP request registers the session root's watch. */
    bool registered = seeded && app_test_context_request(root, root, &context, &context_length) &&
                      app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                            "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}",
                                            &ping, &ping_length) &&
                      app_test_request(&callbacks, session, context, context_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    registered =
        registered && app_test_request(&callbacks, session, ping, ping_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    registered = registered && cbm_watcher_watch_count(watcher) == 1;

    char *own = registered ? app_test_index_status(&callbacks, session, project) : NULL;
    char *other = registered ? app_test_index_status(&callbacks, session, other_project) : NULL;
    bool own_watched = app_test_response_has(own, "watched", "true") &&
                       app_test_response_has(own, "strategy", "\\\"pending\\\"") &&
                       app_test_response_has(own, "poll_interval_ms", "5000");
    bool other_unwatched = app_test_response_has(other, "watched", "false") &&
                           app_test_response_has(other, "reason", "\\\"not_session_project\\\"");

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(own);
    free(other);
    free(context);
    free(ping);
    free(project);
    free(other_project);
    app_test_unlink_project_db(db_path);
    app_test_unlink_project_db(other_db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(other_root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(seeded);
    ASSERT_TRUE(registered);
    ASSERT_TRUE(own_watched);
    ASSERT_TRUE(other_unwatched);
    PASS();
}

/* #2167: watcher_enabled=false leaves the daemon without a watcher; the
 * session's own project must then say so rather than look watched. */
TEST(daemon_application_index_status_watcher_disabled_issue2167) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-nowatch-root-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-nowatch-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = (!had_cache || saved_cache) && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    bool seeded =
        project && app_test_seed_project_db(cache, project, root, db_path, sizeof(db_path));
    cbm_daemon_application_config_t config = {.watcher = NULL, .config = NULL};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 22);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool context_ok = seeded && app_test_context_request(root, root, &context, &context_length) &&
                      app_test_request(&callbacks, session, context, context_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    char *status = context_ok ? app_test_index_status(&callbacks, session, project) : NULL;
    bool disabled = app_test_response_has(status, "watched", "false") &&
                    app_test_response_has(status, "reason", "\\\"watcher_disabled\\\"");

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    cbm_daemon_application_free(application);
    free(status);
    free(context);
    free(project);
    app_test_unlink_project_db(db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(context_ok);
    ASSERT_TRUE(disabled);
    PASS();
}

/* #2167 with #1948: a non-git root that watch_non_git polls by file-tree scan
 * reports strategy "tree". "none" stays reserved for a registered root that is
 * never polled (a plain directory without the opt-in). */
TEST(daemon_application_index_status_reports_tree_strategy_issue2167) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-tree-root-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-tree-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = (!had_cache || saved_cache) && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    bool seeded =
        project && app_test_seed_project_db(cache, project, root, db_path, sizeof(db_path));
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    /* What the daemon host does at startup when watch_non_git is true. */
    cbm_watcher_set_poll_non_git(watcher, true);
    cbm_daemon_application_config_t config = {.watcher = watcher, .config = NULL};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 23);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    /* Context + one MCP request registers the session root's watch. */
    bool registered = seeded && app_test_context_request(root, root, &context, &context_length) &&
                      app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                            "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}",
                                            &ping, &ping_length) &&
                      app_test_request(&callbacks, session, context, context_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    registered =
        registered && app_test_request(&callbacks, session, ping, ping_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    registered = registered && cbm_watcher_watch_count(watcher) == 1;
    /* The first poll completes the baseline: the plain directory gets tree
     * polling and its strategy is published. */
    if (registered) {
        (void)cbm_watcher_poll_once(watcher);
    }

    char *status = registered ? app_test_index_status(&callbacks, session, project) : NULL;
    bool tree = app_test_response_has(status, "watched", "true") &&
                app_test_response_has(status, "strategy", "\\\"tree\\\"");

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(status);
    free(context);
    free(ping);
    free(project);
    app_test_unlink_project_db(db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(seeded);
    ASSERT_TRUE(registered);
    ASSERT_TRUE(tree);
    PASS();
}

TEST(daemon_application_free_releases_live_watch_once) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    const char *old_grace = getenv("CBM_WATCHER_PRUNE_GRACE_S");
    bool had_grace = old_grace != NULL;
    char *saved_grace = old_grace ? cbm_strdup(old_grace) : NULL;
    char root[APP_TEST_PATH_CAP];
    char survivor_root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-free-watch-root-XXXXXX", cbm_tmpdir());
    snprintf(survivor_root, sizeof(survivor_root), "%s/cbm-app-free-survivor-root-XXXXXX",
             cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-free-watch-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(survivor_root) != NULL &&
                   cbm_mkdtemp(cache) != NULL;
    bool env_ok = (!had_cache || saved_cache) && (!had_grace || saved_grace) &&
                  cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0 &&
                  cbm_setenv("CBM_WATCHER_PRUNE_GRACE_S", "0", 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char *survivor_project = dirs_ok ? cbm_project_name_from_path(survivor_root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    char survivor_db_path[APP_TEST_PATH_CAP] = {0};
    if (project) {
        snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    }
    if (survivor_project) {
        snprintf(survivor_db_path, sizeof(survivor_db_path), "%s/%s.db", cache, survivor_project);
    }
    bool db_ok =
        app_test_create_empty_file(db_path) && app_test_create_empty_file(survivor_db_path);
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {.watcher = watcher};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 12);
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded = dirs_ok && env_ok && db_ok && session &&
                   app_test_context_request(root, root, &context, &context_length) &&
                   app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                         "{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"ping\"}",
                                         &ping, &ping_length);
    bool requested =
        encoded && app_test_request(&callbacks, session, context, context_length, &response,
                                    &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    requested =
        requested && app_test_request(&callbacks, session, ping, ping_length, &response,
                                      &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    bool watch_live = requested && cbm_watcher_watch_count(watcher) == 1;

    /* Keep one watcher entry outside the application's subscription table.
     * It survives application teardown and then enters the destructive prune
     * path. If application_free leaves its borrowed callbacks installed, the
     * third poll calls through the freed application context (caught by ASan). */
    if (watch_live) {
        cbm_watcher_watch(watcher, survivor_project, survivor_root);
    }
    bool survivor_live = watch_live && cbm_watcher_watch_count(watcher) == 2;
    bool survivor_removed = survivor_live && cbm_rmdir(survivor_root) == 0;

    /* Deliberately leave the session open: application teardown owns both
     * the logical session and its one physical watch. ASan catches a second
     * release of the detached watch node. */
    cbm_daemon_application_free(application);
    bool survivor_still_watched = cbm_watcher_watch_count(watcher) == 1;
    for (int miss = 0; survivor_removed && miss < 3; miss++) {
        cbm_watcher_touch(watcher, survivor_project);
        (void)cbm_watcher_poll_once(watcher);
    }
    bool post_free_poll_safe = survivor_removed && cbm_watcher_watch_count(watcher) == 0 &&
                               !cbm_file_exists(survivor_db_path);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(context);
    free(ping);
    free(response);
    free(project);
    free(survivor_project);
    (void)cbm_unlink(db_path);
    (void)cbm_unlink(survivor_db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(survivor_root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    if (saved_grace) {
        (void)cbm_setenv("CBM_WATCHER_PRUNE_GRACE_S", saved_grace, 1);
    } else if (!had_grace) {
        (void)cbm_unsetenv("CBM_WATCHER_PRUNE_GRACE_S");
    }
    free(saved_cache);
    free(saved_grace);

    ASSERT_TRUE(encoded);
    ASSERT_TRUE(requested);
    ASSERT_TRUE(watch_live);
    ASSERT_TRUE(survivor_live);
    ASSERT_TRUE(survivor_still_watched);
    ASSERT_TRUE(post_free_poll_safe);
    PASS();
}

TEST(daemon_application_prune_clears_logical_watch_for_reregistration) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    const char *old_grace = getenv("CBM_WATCHER_PRUNE_GRACE_S");
    bool had_grace = old_grace != NULL;
    char *saved_grace = old_grace ? cbm_strdup(old_grace) : NULL;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-prune-watch-root-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-prune-watch-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = (!had_cache || saved_cache) && (!had_grace || saved_grace) &&
                  cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0 &&
                  cbm_setenv("CBM_WATCHER_PRUNE_GRACE_S", "0", 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    char wal_path[APP_TEST_PATH_CAP] = {0};
    char shm_path[APP_TEST_PATH_CAP] = {0};
    if (project) {
        snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
        snprintf(wal_path, sizeof(wal_path), "%s/%s.db-wal", cache, project);
        snprintf(shm_path, sizeof(shm_path), "%s/%s.db-shm", cache, project);
    }
    bool files_ok = app_test_create_empty_file(db_path) && app_test_create_empty_file(wal_path) &&
                    app_test_create_empty_file(shm_path);
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {.watcher = watcher};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *first = app_test_open(&callbacks, 13);
    cbm_daemon_runtime_application_session_t *second = NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded = dirs_ok && env_ok && files_ok && store && watcher && application && first &&
                   app_test_context_request(root, root, &context, &context_length) &&
                   app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                         "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}",
                                         &ping, &ping_length);
    bool first_registered =
        encoded && app_test_request(&callbacks, first, context, context_length, &response,
                                    &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    first_registered = first_registered &&
                       app_test_request(&callbacks, first, ping, ping_length, &response,
                                        &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                       cbm_watcher_watch_count(watcher) == 1;
    free(response);
    response = NULL;

    bool root_removed = first_registered && cbm_rmdir(root) == 0;
    for (int miss = 0; root_removed && miss < 3; miss++) {
        cbm_watcher_touch(watcher, project);
        (void)cbm_watcher_poll_once(watcher);
    }
    bool pruned = root_removed && cbm_watcher_watch_count(watcher) == 0 &&
                  !cbm_file_exists(db_path) && !cbm_file_exists(wal_path) &&
                  !cbm_file_exists(shm_path);

    bool restored = pruned && cbm_mkdir_p(root, 0755) && app_test_create_empty_file(db_path);
    if (restored) {
        second = app_test_open(&callbacks, 14);
    }
    bool second_registered =
        second && app_test_request(&callbacks, second, context, context_length, &response,
                                   &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    second_registered = second_registered &&
                        app_test_request(&callbacks, second, ping, ping_length, &response,
                                         &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                        cbm_watcher_watch_count(watcher) == 1;
    free(response);
    response = NULL;

    if (first) {
        callbacks.session_close(callbacks.context, first);
        first = NULL;
    }
    bool first_close_kept_reregistered_watch =
        second_registered && cbm_watcher_watch_count(watcher) == 1;
    if (second) {
        callbacks.session_close(callbacks.context, second);
        second = NULL;
    }
    bool final_close_released_watch = cbm_watcher_watch_count(watcher) == 0;

    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(context);
    free(ping);
    free(response);
    free(project);
    (void)cbm_unlink(db_path);
    (void)cbm_unlink(wal_path);
    (void)cbm_unlink(shm_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    if (saved_grace) {
        (void)cbm_setenv("CBM_WATCHER_PRUNE_GRACE_S", saved_grace, 1);
    } else if (!had_grace) {
        (void)cbm_unsetenv("CBM_WATCHER_PRUNE_GRACE_S");
    }
    free(saved_cache);
    free(saved_grace);

    ASSERT_TRUE(encoded);
    ASSERT_TRUE(first_registered);
    ASSERT_TRUE(pruned);
    ASSERT_TRUE(restored);
    ASSERT_TRUE(second_registered);
    ASSERT_TRUE(first_close_kept_reregistered_watch);
    ASSERT_TRUE(final_close_released_watch);
    PASS();
}

enum { APP_FAKE_MAX_ATTEMPTS = 16 };
enum { APP_FAKE_ARGS_CAP = 2048 };
/* Scripted response slot: a CLEAN exit that wrote no response (#1300). */
static const char APP_FAKE_NO_RESPONSE[] = "<no response>";

typedef struct {
    atomic_int starts;
    atomic_int cancels;
    atomic_int destroys;
    atomic_bool allow_completion;
    atomic_bool unsafe_clean;
    atomic_bool scripted;
    atomic_int hold_destroy_attempt;
    atomic_bool release_destroy;
    atomic_int project_lock_attempts;
    atomic_int project_lock_acquisitions;
    cbm_project_lock_manager_t *project_locks;
    bool project_lock_busy_is_error;
    cbm_proc_outcome_t outcomes[APP_FAKE_MAX_ATTEMPTS];
    cbm_index_resource_violation_t resource_violations[APP_FAKE_MAX_ATTEMPTS];
    bool resource_probe_failures[APP_FAKE_MAX_ATTEMPTS];
    const char *responses[APP_FAKE_MAX_ATTEMPTS];
    const char *marker_payloads[APP_FAKE_MAX_ATTEMPTS];
    char marker_paths[APP_FAKE_MAX_ATTEMPTS][APP_TEST_PATH_CAP];
    char quarantine_paths[APP_FAKE_MAX_ATTEMPTS][APP_TEST_PATH_CAP];
    char quarantine_seen[APP_FAKE_MAX_ATTEMPTS][APP_TEST_PATH_CAP];
    char args_json[APP_FAKE_MAX_ATTEMPTS][APP_FAKE_ARGS_CAP];
    /* `starts` is incremented before the slot is filled, so waiting on it says
     * a worker began, not that its arguments are readable. Each slot publishes
     * itself instead, which is the edge a reader on another thread needs. */
    atomic_bool args_captured[APP_FAKE_MAX_ATTEMPTS];
    size_t memory_budgets[APP_FAKE_MAX_ATTEMPTS];
    bool background_requests[APP_FAKE_MAX_ATTEMPTS];
} app_fake_worker_context_t;

typedef struct {
    app_fake_worker_context_t *context;
    int attempt;
    atomic_bool cancelled;
    char *project_key;
    cbm_project_lock_lease_t *project_lock_lease;
    cbm_index_worker_result_t result;
} app_fake_worker_t;

static void app_fake_worker_context_init(app_fake_worker_context_t *context) {
    memset(context, 0, sizeof(*context));
    atomic_init(&context->starts, 0);
    atomic_init(&context->cancels, 0);
    atomic_init(&context->destroys, 0);
    atomic_init(&context->allow_completion, false);
    atomic_init(&context->unsafe_clean, false);
    atomic_init(&context->scripted, false);
    atomic_init(&context->hold_destroy_attempt, -1);
    atomic_init(&context->release_destroy, false);
    atomic_init(&context->project_lock_attempts, 0);
    atomic_init(&context->project_lock_acquisitions, 0);
}

static void app_fake_worker_read_file(const char *path, char *out, size_t out_size) {
    if (!path || !path[0] || !out || out_size == 0) {
        return;
    }
    FILE *file = cbm_fopen(path, "rb");
    if (!file) {
        return;
    }
    size_t read = fread(out, 1, out_size - 1U, file);
    out[read] = '\0';
    (void)fclose(file);
}

static int app_fake_worker_start(void *opaque, const char *args_json, size_t memory_budget_bytes,
                                 const char *marker_file, const char *quarantine_file,
                                 uint64_t duration_origin_ms,
                                 cbm_daemon_application_worker_t *worker_out) {
    (void)duration_origin_ms;
    app_fake_worker_context_t *context = opaque;
    app_fake_worker_t *worker = calloc(1, sizeof(*worker));
    if (!worker) {
        return -1;
    }
    if (context->project_locks) {
        char *repo_path = cbm_mcp_get_string_arg(args_json, "repo_path");
        char *name_override = cbm_mcp_get_string_arg(args_json, "name");
        worker->project_key = cbm_project_name_from_path(
            name_override && name_override[0] ? name_override : repo_path);
        free(name_override);
        free(repo_path);
        if (!worker->project_key) {
            free(worker);
            return -1;
        }
    }
    worker->context = context;
    worker->attempt = atomic_fetch_add(&context->starts, 1);
    atomic_init(&worker->cancelled, false);
    worker->result.exit_code = -1;
    if (worker->attempt < APP_FAKE_MAX_ATTEMPTS) {
        worker->result.resource_violation = context->resource_violations[worker->attempt];
        (void)snprintf(context->args_json[worker->attempt], APP_FAKE_ARGS_CAP, "%s",
                       args_json ? args_json : "");
        atomic_store(&context->args_captured[worker->attempt], true);
        context->memory_budgets[worker->attempt] = memory_budget_bytes;
        context->background_requests[worker->attempt] =
            cbm_mcp_get_bool_arg(args_json, "_cbm_background");
        if (marker_file) {
            (void)snprintf(context->marker_paths[worker->attempt], APP_TEST_PATH_CAP, "%s",
                           marker_file);
        }
        if (quarantine_file) {
            (void)snprintf(context->quarantine_paths[worker->attempt], APP_TEST_PATH_CAP, "%s",
                           quarantine_file);
            app_fake_worker_read_file(quarantine_file, context->quarantine_seen[worker->attempt],
                                      sizeof(context->quarantine_seen[worker->attempt]));
        }
        const char *payload = context->marker_payloads[worker->attempt];
        if (marker_file && payload) {
            FILE *marker = cbm_fopen(marker_file, "ab");
            if (marker) {
                (void)fputs(payload, marker);
                (void)fclose(marker);
            }
        }
    }
    *worker_out = worker;
    return 0;
}

static bool app_wait_for_atomic_bool(atomic_bool *value, bool expected);

static bool app_fake_worker_policy_equals(app_fake_worker_context_t *context, int attempt,
                                          const char *max_files, const char *max_source_mb,
                                          const char *max_rss_mb, const char *max_duration_seconds,
                                          const char *cache_max_mb, const char *min_free_disk_mb) {
    if (!context || attempt < 0 || attempt >= APP_FAKE_MAX_ATTEMPTS) {
        return false;
    }
    if (!app_wait_for_atomic_bool(&context->args_captured[attempt], true)) {
        return false;
    }
    const char *args = context->args_json[attempt];
    yyjson_doc *document = yyjson_read(args, strlen(args), 0);
    yyjson_val *root = document ? yyjson_doc_get_root(document) : NULL;
    yyjson_val *policy =
        root && yyjson_is_obj(root) ? yyjson_obj_get(root, "_cbm_index_policy") : NULL;
    yyjson_val *files =
        policy && yyjson_is_obj(policy) ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_MAX_FILES) : NULL;
    yyjson_val *bytes = policy && yyjson_is_obj(policy)
                            ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_MAX_SOURCE_MB)
                            : NULL;
    yyjson_val *rss = policy && yyjson_is_obj(policy)
                          ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_MAX_RSS_MB)
                          : NULL;
    yyjson_val *duration = policy && yyjson_is_obj(policy)
                               ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_MAX_DURATION_SECONDS)
                               : NULL;
    yyjson_val *cache = policy && yyjson_is_obj(policy)
                            ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_CACHE_MAX_MB)
                            : NULL;
    yyjson_val *free_disk = policy && yyjson_is_obj(policy)
                                ? yyjson_obj_get(policy, CBM_INDEX_CONFIG_MIN_FREE_DISK_MB)
                                : NULL;
    bool equal = files && bytes && rss && duration && cache && free_disk && yyjson_is_str(files) &&
                 yyjson_is_str(bytes) && yyjson_is_str(rss) && yyjson_is_str(duration) &&
                 yyjson_is_str(cache) && yyjson_is_str(free_disk) &&
                 strcmp(yyjson_get_str(files), max_files) == 0 &&
                 strcmp(yyjson_get_str(bytes), max_source_mb) == 0 &&
                 strcmp(yyjson_get_str(rss), max_rss_mb) == 0 &&
                 strcmp(yyjson_get_str(duration), max_duration_seconds) == 0 &&
                 strcmp(yyjson_get_str(cache), cache_max_mb) == 0 &&
                 strcmp(yyjson_get_str(free_disk), min_free_disk_mb) == 0;
    yyjson_doc_free(document);
    return equal;
}

static cbm_index_worker_poll_t app_fake_worker_poll(void *opaque,
                                                    cbm_daemon_application_worker_t handle,
                                                    const cbm_index_worker_result_t **result_out) {
    (void)opaque;
    app_fake_worker_t *worker = handle;
    *result_out = NULL;
    if (atomic_load(&worker->cancelled)) {
        worker->result.outcome = CBM_PROC_KILLED;
        worker->result.cancellation_requested = true;
        worker->result.tree_quiesced = true;
        *result_out = &worker->result;
        return CBM_INDEX_WORKER_POLL_TERMINAL;
    }
    if (worker->context->project_locks && !worker->project_lock_lease) {
        cbm_project_lock_lease_t *lease = NULL;
        atomic_fetch_add(&worker->context->project_lock_attempts, 1);
        cbm_private_file_lock_status_t status = cbm_project_lock_try_acquire(
            worker->context->project_locks, worker->project_key, &lease);
        if (status == CBM_PRIVATE_FILE_LOCK_OK && lease) {
            worker->project_lock_lease = lease;
            atomic_fetch_add(&worker->context->project_lock_acquisitions, 1);
        } else {
            (void)app_project_lock_release(&lease);
            if (status == CBM_PRIVATE_FILE_LOCK_BUSY &&
                !worker->context->project_lock_busy_is_error) {
                return CBM_INDEX_WORKER_POLL_RUNNING;
            }
            return CBM_INDEX_WORKER_POLL_ERROR;
        }
    }
    if (atomic_load(&worker->context->scripted)) {
        cbm_proc_outcome_t outcome = worker->attempt < APP_FAKE_MAX_ATTEMPTS
                                         ? worker->context->outcomes[worker->attempt]
                                         : CBM_PROC_SPAWN_FAILED;
        worker->result.outcome = outcome;
        worker->result.exit_code = outcome == CBM_PROC_CLEAN ? 0 : -1;
        worker->result.tree_quiesced = true;
        if (worker->attempt < APP_FAKE_MAX_ATTEMPTS) {
            worker->result.resource_violation =
                worker->context->resource_violations[worker->attempt];
            worker->result.resource_probe_failed =
                worker->context->resource_probe_failures[worker->attempt];
        }
        const char *response =
            worker->attempt < APP_FAKE_MAX_ATTEMPTS && worker->context->responses[worker->attempt]
                ? worker->context->responses[worker->attempt]
                : "{\"content\":[{\"type\":\"text\",\"text\":\"{"
                  "\\\"status\\\":\\\"indexed\\\"}\"}]}";
        bool silent = response == APP_FAKE_NO_RESPONSE;
        worker->result.response =
            outcome == CBM_PROC_CLEAN && !silent ? cbm_strdup(response) : NULL;
        if (silent) {
            /* What the supervisor reports for a clean exit without a
             * response (#1300). */
            worker->result.response_missing = true;
            (void)snprintf(worker->result.last_phase, sizeof(worker->result.last_phase), "%s",
                           "incremental.purge.progress");
        }
        *result_out = &worker->result;
        return CBM_INDEX_WORKER_POLL_TERMINAL;
    }
    if (atomic_load(&worker->context->allow_completion)) {
        worker->result.outcome = CBM_PROC_CLEAN;
        worker->result.exit_code = 0;
        worker->result.tree_quiesced = !atomic_load(&worker->context->unsafe_clean);
        worker->result.supervision_failed = atomic_load(&worker->context->unsafe_clean);
        worker->result.response = cbm_strdup(
            "{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"status\\\":\\\"indexed\\\"}\"}]}");
        *result_out = &worker->result;
        return CBM_INDEX_WORKER_POLL_TERMINAL;
    }
    return CBM_INDEX_WORKER_POLL_RUNNING;
}

static bool app_fake_worker_cancel(void *opaque, cbm_daemon_application_worker_t handle) {
    app_fake_worker_context_t *context = opaque;
    app_fake_worker_t *worker = handle;
    bool first = !atomic_exchange(&worker->cancelled, true);
    if (first) {
        atomic_fetch_add(&context->cancels, 1);
    }
    return true;
}

static const char *app_fake_worker_log_path(void *opaque, cbm_daemon_application_worker_t handle) {
    (void)opaque;
    (void)handle;
    return "/tmp/cbm-fake-worker.log";
}

static void app_fake_worker_destroy(void *opaque, cbm_daemon_application_worker_t handle) {
    app_fake_worker_context_t *context = opaque;
    app_fake_worker_t *worker = handle;
    atomic_fetch_add(&context->destroys, 1);
    while (worker->attempt == atomic_load(&context->hold_destroy_attempt) &&
           !atomic_load(&context->release_destroy)) {
        cbm_usleep(1000);
    }
    (void)app_project_lock_release(&worker->project_lock_lease);
    cbm_index_worker_result_free(&worker->result);
    free(worker->project_key);
    free(handle);
}

typedef struct {
    cbm_daemon_runtime_application_callbacks_t callbacks;
    cbm_daemon_runtime_application_session_t *session;
    cbm_daemon_runtime_application_token_t request_token;
    const uint8_t *request;
    uint32_t request_length;
    cbm_daemon_runtime_application_status_t status;
    uint8_t *response;
    uint32_t response_length;
    atomic_bool done;
} app_request_thread_t;

static void *app_request_thread(void *opaque) {
    app_request_thread_t *request = opaque;
    request->status =
        request->request_token == CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID
            ? app_test_request(&request->callbacks, request->session, request->request,
                               request->request_length, &request->response,
                               &request->response_length)
            : app_test_request_tagged(&request->callbacks, request->session, request->request_token,
                                      request->request, request->request_length, &request->response,
                                      &request->response_length);
    atomic_store(&request->done, true);
    return NULL;
}

static bool app_wait_for_subscribers(cbm_daemon_application_t *application, const char *project,
                                     size_t expected) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (cbm_daemon_application_job_subscribers(application, project) == expected) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

static bool app_wait_for_atomic_int(atomic_int *value, int expected) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (atomic_load(value) == expected) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

static bool app_wait_for_atomic_int_at_least(atomic_int *value, int minimum) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (atomic_load(value) >= minimum) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

static bool app_wait_for_background_initializes(int minimum) {
    /* Positive completion signal for the request-handler's background tail:
     * negatives about auto-index admission ("nothing was started") are only
     * meaningful once the admission pass has RUN — a fixed sleep loses that
     * race in both directions. */
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (cbm_daemon_application_background_initializes_for_test() >= minimum) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

static bool app_wait_for_atomic_bool(atomic_bool *value, bool expected) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (atomic_load(value) == expected) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

static bool app_wait_for_active_jobs(cbm_daemon_application_t *application, size_t expected) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (cbm_daemon_application_active_jobs(application) == expected) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

typedef struct {
    cbm_daemon_application_t *application;
    const char *project;
    const char *root;
    int result;
} app_index_thread_t;

static void *app_index_thread(void *opaque) {
    app_index_thread_t *request = opaque;
    request->result =
        cbm_daemon_application_index(request->application, request->project, request->root);
    return NULL;
}

typedef struct {
    bool had_cache;
    char *saved_cache;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    char db_path[APP_TEST_PATH_CAP];
    char *project;
    app_fake_worker_context_t fake;
    cbm_store_t *store;
    cbm_watcher_t *watcher;
    cbm_config_t *config;
    cbm_daemon_application_t *application;
    cbm_daemon_runtime_application_callbacks_t callbacks;
    cbm_daemon_runtime_application_session_t *session;
} app_watch_race_fixture_t;

static bool app_watch_race_fixture_init_with_auto_watch(app_watch_race_fixture_t *fixture,
                                                        cbm_daemon_client_id_t client_id,
                                                        bool auto_watch) {
    memset(fixture, 0, sizeof(*fixture));
    app_fake_worker_context_init(&fixture->fake);
    const char *old_cache = getenv("CBM_CACHE_DIR");
    fixture->had_cache = old_cache != NULL;
    fixture->saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    bool saved_cache_ok = !fixture->had_cache || fixture->saved_cache;
    (void)snprintf(fixture->root, sizeof(fixture->root), "%s/cbm-app-watch-race-root-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(fixture->cache, sizeof(fixture->cache), "%s/cbm-app-watch-race-cache-XXXXXX",
                   cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(fixture->root) != NULL && cbm_mkdtemp(fixture->cache) != NULL;
    bool env_ok = saved_cache_ok && cbm_setenv("CBM_CACHE_DIR", fixture->cache, 1) == 0;
    fixture->project = dirs_ok ? cbm_project_name_from_path(fixture->root) : NULL;
    if (fixture->project) {
        (void)snprintf(fixture->db_path, sizeof(fixture->db_path), "%s/%s.db", fixture->cache,
                       fixture->project);
    }
    bool db_ok = fixture->project && app_test_create_empty_file(fixture->db_path);
    fixture->config = cbm_config_open(fixture->cache);
    bool config_ok = fixture->config && cbm_config_set(fixture->config, CBM_CONFIG_AUTO_WATCH,
                                                       auto_watch ? "true" : "false") == 0;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fixture->fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    fixture->store = cbm_store_open_memory();
    fixture->watcher = cbm_watcher_new(fixture->store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {
        .watcher = fixture->watcher,
        .config = fixture->config,
        .worker_ops = &worker_ops,
    };
    fixture->application = cbm_daemon_application_new(&config);
    fixture->callbacks = cbm_daemon_application_runtime_callbacks(fixture->application);
    if (fixture->application) {
        fixture->session = app_test_open(&fixture->callbacks, client_id);
    }

    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded =
        env_ok && dirs_ok && db_ok && config_ok && fixture->store && fixture->watcher &&
        fixture->application && fixture->session &&
        app_test_context_request(fixture->root, fixture->root, &context, &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"id\":19,\"method\":\"ping\"}", &ping,
                              &ping_length);
    bool initialized = encoded && app_test_request(&fixture->callbacks, fixture->session, context,
                                                   context_length, &response, &response_length) ==
                                      CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    response_length = 0;
    initialized = initialized && app_test_request(&fixture->callbacks, fixture->session, ping,
                                                  ping_length, &response, &response_length) ==
                                     CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    free(context);
    free(ping);
    return initialized && cbm_watcher_watch_count(fixture->watcher) == (auto_watch ? 1 : 0);
}

static bool app_watch_race_fixture_init(app_watch_race_fixture_t *fixture,
                                        cbm_daemon_client_id_t client_id) {
    return app_watch_race_fixture_init_with_auto_watch(fixture, client_id, true);
}

static bool app_test_initialize_profile(const cbm_daemon_runtime_application_callbacks_t *callbacks,
                                        cbm_daemon_runtime_application_session_t *session,
                                        const char *root, cbm_mcp_tool_profile_t profile,
                                        const char *hook_event, const char *hook_dialect);

static bool app_test_initialize_existing_context(
    const cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session) {
    uint8_t *initialize = NULL;
    uint32_t initialize_length = 0;
    bool encoded = session && app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                                    "{\"jsonrpc\":\"2.0\",\"id\":4100,"
                                                    "\"method\":\"initialize\",\"params\":{}}",
                                                    &initialize, &initialize_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t status =
        encoded ? app_test_request(callbacks, session, initialize, initialize_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool initialized = status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
                       strstr((char *)response, "\"result\"");
    free(initialize);
    free(response);
    return initialized;
}

static bool app_watch_race_fixture_init_mcp(app_watch_race_fixture_t *fixture,
                                            cbm_daemon_client_id_t client_id, bool auto_watch) {
    bool ready = app_watch_race_fixture_init_with_auto_watch(fixture, client_id, auto_watch);
    return ready && app_test_initialize_existing_context(&fixture->callbacks, fixture->session);
}

static bool app_watch_race_fixture_finish(app_watch_race_fixture_t *fixture) {
    if (fixture->session) {
        fixture->callbacks.session_close(fixture->callbacks.context, fixture->session);
        fixture->session = NULL;
    }
    bool stopped = !fixture->application ||
                   cbm_daemon_application_shutdown(fixture->application, APP_TEST_TIMEOUT_MS);
    if (stopped) {
        cbm_daemon_application_free(fixture->application);
        fixture->application = NULL;
        cbm_watcher_stop(fixture->watcher);
        cbm_watcher_free(fixture->watcher);
        fixture->watcher = NULL;
        cbm_store_close(fixture->store);
        fixture->store = NULL;
    }
    if (stopped && fixture->config) {
        cbm_config_close(fixture->config);
        fixture->config = NULL;
    }
    free(fixture->project);
    fixture->project = NULL;
    (void)th_rmtree(fixture->root);
    (void)th_rmtree(fixture->cache);
    bool restored = fixture->saved_cache
                        ? cbm_setenv("CBM_CACHE_DIR", fixture->saved_cache, 1) == 0
                        : (!fixture->had_cache && cbm_unsetenv("CBM_CACHE_DIR") == 0);
    free(fixture->saved_cache);
    fixture->saved_cache = NULL;
    return stopped && restored;
}

typedef struct {
    cbm_daemon_application_t *application;
    const char *project;
    const char *root;
    bool pause_before_subscribe;
    atomic_bool ready;
    atomic_bool proceed;
    atomic_bool done;
    int result;
} app_watcher_index_thread_t;

static void *app_watcher_index_thread(void *opaque) {
    app_watcher_index_thread_t *request = opaque;
    if (request->pause_before_subscribe) {
        atomic_store(&request->ready, true);
        while (!atomic_load(&request->proceed)) {
            cbm_usleep(1000);
        }
    }
    request->result =
        cbm_daemon_application_watcher_index(request->project, request->root, request->application);
    atomic_store(&request->done, true);
    return NULL;
}

typedef struct {
    const char *name;
    bool had_value;
    char *value;
} app_env_backup_t;

static bool app_env_backup_capture(app_env_backup_t *backup, const char *name) {
    memset(backup, 0, sizeof(*backup));
    backup->name = name;
    const char *value = getenv(name);
    backup->had_value = value != NULL;
    backup->value = value ? cbm_strdup(value) : NULL;
    return !backup->had_value || backup->value != NULL;
}

static bool app_env_backup_restore(app_env_backup_t *backup) {
    if (!backup || !backup->name) {
        return true;
    }
    if (backup->had_value && !backup->value) {
        backup->name = NULL;
        return false;
    }
    int status =
        backup->had_value ? cbm_setenv(backup->name, backup->value, 1) : cbm_unsetenv(backup->name);
    free(backup->value);
    backup->value = NULL;
    backup->name = NULL;
    return status == 0;
}

/* The Graph UI enters through the daemon's background coordinator rather than
 * the MCP tool path. Keep that path UTF-8-safe as well. */
TEST(daemon_application_ui_index_accepts_non_ascii_directory) {
    app_env_backup_t cache_environment;
    bool cache_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR");
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root),
                   "%s/cbm-app-ui-index-\xE6\x97\xA5\xE6\x9C\xAC\xE8\xAA\x9E-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-ui-index-cache-XXXXXX", cbm_tmpdir());
    bool dirs_created = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool cache_set = cache_saved && dirs_created && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cache_set ? cbm_daemon_application_new(&config) : NULL;
    int result = application ? cbm_daemon_application_index(application, "", root) : -1;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool root_cleaned = th_rmtree(root) == 0;
    bool cache_cleaned = th_rmtree(cache) == 0;
    bool cache_restored = app_env_backup_restore(&cache_environment);

    ASSERT_TRUE(cache_saved);
    ASSERT_TRUE(dirs_created);
    ASSERT_TRUE(cache_set);
    ASSERT_NOT_NULL(application);
    ASSERT_EQ(result, 0);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(root_cleaned);
    ASSERT_TRUE(cache_cleaned);
    ASSERT_TRUE(cache_restored);
    PASS();
}

typedef struct {
    atomic_int starts;
    atomic_int start_failures_remaining;
    atomic_int cancels;
    atomic_int destroys;
    atomic_bool allow_completion;
    const char *latest_version;
} app_fake_update_context_t;

typedef struct {
    app_fake_update_context_t *context;
    atomic_bool cancelled;
} app_fake_update_worker_t;

static void app_fake_update_context_init(app_fake_update_context_t *context,
                                         bool allow_completion) {
    memset(context, 0, sizeof(*context));
    atomic_init(&context->starts, 0);
    atomic_init(&context->start_failures_remaining, 0);
    atomic_init(&context->cancels, 0);
    atomic_init(&context->destroys, 0);
    atomic_init(&context->allow_completion, allow_completion);
    context->latest_version = "v999.0.0";
}

static int app_fake_update_start(void *opaque, cbm_daemon_application_update_worker_t *worker_out) {
    app_fake_update_context_t *context = opaque;
    if (!context || !worker_out) {
        return -1;
    }
    atomic_fetch_add(&context->starts, 1);
    int failures = atomic_load(&context->start_failures_remaining);
    while (failures > 0 && !atomic_compare_exchange_weak(&context->start_failures_remaining,
                                                         &failures, failures - 1)) {}
    if (failures > 0) {
        *worker_out = NULL;
        return -1;
    }
    app_fake_update_worker_t *worker = calloc(1, sizeof(*worker));
    if (!worker) {
        return -1;
    }
    worker->context = context;
    atomic_init(&worker->cancelled, false);
    *worker_out = worker;
    return 0;
}

static cbm_daemon_application_update_poll_t app_fake_update_poll(
    void *opaque, cbm_daemon_application_update_worker_t handle, const char **latest_version_out) {
    (void)opaque;
    app_fake_update_worker_t *worker = handle;
    *latest_version_out = NULL;
    if (atomic_load(&worker->cancelled)) {
        return CBM_DAEMON_APPLICATION_UPDATE_POLL_TERMINAL;
    }
    if (!atomic_load(&worker->context->allow_completion)) {
        return CBM_DAEMON_APPLICATION_UPDATE_POLL_RUNNING;
    }
    *latest_version_out = worker->context->latest_version;
    return CBM_DAEMON_APPLICATION_UPDATE_POLL_TERMINAL;
}

static bool app_fake_update_cancel(void *opaque, cbm_daemon_application_update_worker_t handle) {
    app_fake_update_context_t *context = opaque;
    app_fake_update_worker_t *worker = handle;
    if (!atomic_exchange(&worker->cancelled, true)) {
        atomic_fetch_add(&context->cancels, 1);
    }
    return true;
}

static void app_fake_update_destroy(void *opaque, cbm_daemon_application_update_worker_t handle) {
    app_fake_update_context_t *context = opaque;
    atomic_fetch_add(&context->destroys, 1);
    free(handle);
}

static cbm_daemon_application_update_ops_t app_fake_update_ops(app_fake_update_context_t *context) {
    return (cbm_daemon_application_update_ops_t){
        .context = context,
        .start = app_fake_update_start,
        .poll = app_fake_update_poll,
        .cancel = app_fake_update_cancel,
        .destroy = app_fake_update_destroy,
    };
}

static bool app_test_initialize_profile(const cbm_daemon_runtime_application_callbacks_t *callbacks,
                                        cbm_daemon_runtime_application_session_t *session,
                                        const char *root, cbm_mcp_tool_profile_t profile,
                                        const char *hook_event, const char *hook_dialect) {
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *initialize = NULL;
    uint32_t initialize_length = 0;
    bool encoded =
        session &&
        app_test_context_request_options(root, root, profile, hook_event, hook_dialect, &context,
                                         &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"id\":4100,\"method\":\"initialize\","
                              "\"params\":{}}",
                              &initialize, &initialize_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t context_status =
        encoded ? app_test_request(callbacks, session, context, context_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    response = NULL;
    response_length = 0;
    cbm_daemon_runtime_application_status_t initialize_status =
        context_status == CBM_DAEMON_RUNTIME_APPLICATION_OK
            ? app_test_request(callbacks, session, initialize, initialize_length, &response,
                               &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool initialized = initialize_status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
                       strstr((char *)response, "\"result\"");
    free(response);
    free(context);
    free(initialize);
    return initialized;
}

static cbm_daemon_runtime_application_status_t app_test_list_projects(
    const cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session, uint64_t id, uint8_t **response_out,
    uint32_t *response_length_out) {
    char message[256];
    (void)snprintf(message, sizeof(message),
                   "{\"jsonrpc\":\"2.0\",\"id\":%llu,\"method\":\"tools/call\","
                   "\"params\":{\"name\":\"list_projects\",\"arguments\":{}}}",
                   (unsigned long long)id);
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    if (!app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP, message, &request,
                               &request_length)) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    cbm_daemon_runtime_application_status_t status = app_test_request(
        callbacks, session, request, request_length, response_out, response_length_out);
    free(request);
    return status;
}

static bool app_wait_for_update_notice(const cbm_daemon_runtime_application_callbacks_t *callbacks,
                                       cbm_daemon_runtime_application_session_t *session,
                                       uint64_t *id, uint8_t **notice_out) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        uint8_t *response = NULL;
        uint32_t response_length = 0;
        cbm_daemon_runtime_application_status_t status =
            app_test_list_projects(callbacks, session, (*id)++, &response, &response_length);
        if (status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
            strstr((char *)response, "Update available:")) {
            *notice_out = response;
            return true;
        }
        free(response);
        cbm_usleep(1000);
    }
    *notice_out = NULL;
    return false;
}

/* Regression contract: initialize is the ownership boundary for daemon background
 * indexing. Only normal full MCP sessions participate; identical roots share
 * one physical worker but retain one subscription per live session. */
TEST(daemon_application_initialize_coalesces_auto_index_for_full_sessions) {
    app_env_backup_t cache_environment;
    bool cache_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR");
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, false);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-auto-index-root-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-auto-index-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool cache_set = dirs_ok && cache_saved && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache_set ? cbm_config_open(cache) : NULL;
    bool config_ready =
        stored_config && cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "true") == 0 &&
        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "false") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_RESOURCE_PROFILE, "strict") == 0;
    char canonical_root[APP_TEST_PATH_CAP] = {0};
    bool canonical = dirs_ok && cbm_canonical_path(root, canonical_root, sizeof(canonical_root));
    char *project = canonical ? cbm_project_name_from_path(canonical_root) : NULL;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
        .update_ops = &update_ops,
        .aggregate_memory_budget_bytes = UINT64_C(64) * CBM_INDEX_MIB_BYTES,
    };
    cbm_daemon_application_t *application =
        config_ready ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sessions[4] = {NULL, NULL, NULL, NULL};
    for (size_t i = 0; application && i < 4; i++) {
        sessions[i] = app_test_open(&callbacks, (cbm_daemon_client_id_t)(4110U + i));
    }

    int bg_baseline = cbm_daemon_application_background_initializes_for_test();
    bool scout_initialized = app_test_initialize_profile(&callbacks, sessions[2], root,
                                                         CBM_MCP_TOOL_PROFILE_SCOUT, NULL, NULL);
    bool hook_initialized = app_test_initialize_profile(
        &callbacks, sessions[3], root, CBM_MCP_TOOL_PROFILE_ALL, "SessionStart", "copilot");
    bool admissions_evaluated = app_wait_for_background_initializes(bg_baseline + 2);
    bool restricted_started_nothing =
        admissions_evaluated && atomic_load(&fake.starts) == 0 && application && project &&
        cbm_daemon_application_job_subscribers(application, project) == 0 &&
        atomic_load(&update.starts) == 0;

    bool first_initialized = app_test_initialize_profile(&callbacks, sessions[0], root,
                                                         CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool first_owned = first_initialized && project &&
                       app_wait_for_subscribers(application, project, 1) &&
                       app_wait_for_atomic_int(&fake.starts, 1);
    bool auto_policy_propagated =
        first_owned &&
        app_fake_worker_policy_equals(&fake, 0, "100000", "4096", "64", "3600", "32768", "4096");
    char explicit_args[APP_TEST_PATH_CAP + 64];
    (void)snprintf(explicit_args, sizeof(explicit_args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *explicit_tool = NULL;
    uint32_t explicit_tool_length = 0;
    bool explicit_encoded = app_test_tool_request("index_repository", explicit_args, &explicit_tool,
                                                  &explicit_tool_length);
    app_request_thread_t explicit_request = {
        .callbacks = callbacks,
        .session = sessions[3],
        .request = explicit_tool,
        .request_length = explicit_tool_length,
    };
    cbm_thread_t explicit_thread;
    bool explicit_started =
        explicit_encoded &&
        cbm_thread_create(&explicit_thread, 0, app_request_thread, &explicit_request) == 0;
    bool explicit_coalesced = explicit_started && project &&
                              app_wait_for_subscribers(application, project, 2) &&
                              atomic_load(&fake.starts) == 1;
    if (sessions[3]) {
        callbacks.session_cancel(callbacks.context, sessions[3]);
    }
    if (explicit_started) {
        (void)cbm_thread_join(&explicit_thread);
    }
    free(explicit_request.response);
    free(explicit_tool);
    if (sessions[3]) {
        callbacks.session_close(callbacks.context, sessions[3]);
        sessions[3] = NULL;
    }
    bool explicit_detached =
        explicit_coalesced && project && app_wait_for_subscribers(application, project, 1);
    bool second_initialized = app_test_initialize_profile(&callbacks, sessions[1], root,
                                                          CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool coalesced = first_owned && second_initialized && project &&
                     app_wait_for_subscribers(application, project, 2) &&
                     cbm_daemon_application_active_jobs(application) == 1 &&
                     atomic_load(&fake.starts) == 1;

    for (size_t i = 2; i < 4; i++) {
        if (sessions[i]) {
            callbacks.session_cancel(callbacks.context, sessions[i]);
            callbacks.session_close(callbacks.context, sessions[i]);
            sessions[i] = NULL;
        }
    }
    bool restricted_disconnect_kept_job =
        coalesced && project && cbm_daemon_application_job_subscribers(application, project) == 2 &&
        atomic_load(&fake.cancels) == 0;
    if (sessions[0]) {
        callbacks.session_cancel(callbacks.context, sessions[0]);
        callbacks.session_close(callbacks.context, sessions[0]);
        sessions[0] = NULL;
    }
    bool one_owner_left = coalesced && project &&
                          app_wait_for_subscribers(application, project, 1) &&
                          atomic_load(&fake.cancels) == 0;
    if (sessions[1]) {
        callbacks.session_cancel(callbacks.context, sessions[1]);
        callbacks.session_close(callbacks.context, sessions[1]);
        sessions[1] = NULL;
    }
    bool final_cancelled = coalesced && app_wait_for_atomic_int(&fake.cancels, 1);
    bool final_reaped = final_cancelled && app_wait_for_atomic_int(&fake.destroys, 1) &&
                        app_wait_for_active_jobs(application, 0);

    for (size_t i = 0; i < 4; i++) {
        if (sessions[i]) {
            callbacks.session_cancel(callbacks.context, sessions[i]);
            callbacks.session_close(callbacks.context, sessions[i]);
        }
    }
    if (!final_reaped) {
        atomic_store(&fake.allow_completion, true);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    free(project);
    (void)th_rmtree(root);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);

    ASSERT_TRUE(cache_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(cache_set);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(canonical);
    ASSERT_TRUE(scout_initialized);
    ASSERT_TRUE(hook_initialized);
    ASSERT_TRUE(restricted_started_nothing);
    ASSERT_TRUE(first_initialized);
    ASSERT_TRUE(first_owned);
    ASSERT_TRUE(auto_policy_propagated);
    ASSERT_TRUE(fake.background_requests[0]);
    ASSERT_TRUE(explicit_coalesced);
    ASSERT_TRUE(explicit_detached);
    ASSERT_TRUE(second_initialized);
    ASSERT_TRUE(coalesced);
    ASSERT_TRUE(restricted_disconnect_kept_job);
    ASSERT_TRUE(one_owner_left);
    ASSERT_TRUE(final_cancelled);
    ASSERT_TRUE(final_reaped);
    ASSERT_EQ(atomic_load(&update.starts), 1);
    ASSERT_EQ(atomic_load(&update.cancels), 1);
    ASSERT_EQ(atomic_load(&update.destroys), 1);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    PASS();
}

TEST(daemon_application_sensitive_root_blocks_auto_index_but_preserves_controls) {
    app_env_backup_t cache_environment;
    app_env_backup_t home_environment;
    bool environments_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR") &&
                              app_env_backup_capture(&home_environment, "HOME");
    char sensitive_raw[APP_TEST_PATH_CAP];
    char ordinary_raw[APP_TEST_PATH_CAP];
    char cache_raw[APP_TEST_PATH_CAP];
    (void)snprintf(sensitive_raw, sizeof(sensitive_raw), "%s/cbm-app-sensitive-auto-home-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(ordinary_raw, sizeof(ordinary_raw), "%s/cbm-app-sensitive-auto-project-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(cache_raw, sizeof(cache_raw), "%s/cbm-app-sensitive-auto-cache-XXXXXX",
                   cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(sensitive_raw) != NULL && cbm_mkdtemp(ordinary_raw) != NULL &&
                   cbm_mkdtemp(cache_raw) != NULL;
    char sensitive[APP_TEST_PATH_CAP] = {0};
    char ordinary[APP_TEST_PATH_CAP] = {0};
    char cache[APP_TEST_PATH_CAP] = {0};
    bool canonical = dirs_ok && cbm_canonical_path(sensitive_raw, sensitive, sizeof(sensitive)) &&
                     cbm_canonical_path(ordinary_raw, ordinary, sizeof(ordinary)) &&
                     cbm_canonical_path(cache_raw, cache, sizeof(cache));
    char sensitive_source[APP_TEST_PATH_CAP];
    char ordinary_source[APP_TEST_PATH_CAP];
    (void)snprintf(sensitive_source, sizeof(sensitive_source), "%s/tracked.c", sensitive);
    (void)snprintf(ordinary_source, sizeof(ordinary_source), "%s/tracked.c", ordinary);
    bool files_ok = canonical && app_test_create_empty_file(sensitive_source) &&
                    app_test_create_empty_file(ordinary_source);
    bool environments_set = environments_saved && files_ok &&
                            cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0 &&
                            cbm_setenv("HOME", sensitive, 1) == 0;
    cbm_config_t *stored_config = environments_set ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "true") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "false") == 0;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application =
        config_ready ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sensitive_session =
        application ? app_test_open(&callbacks, 4030) : NULL;
    cbm_daemon_runtime_application_session_t *ordinary_session =
        application ? app_test_open(&callbacks, 4031) : NULL;
    cbm_daemon_runtime_application_session_t *approved_session =
        application ? app_test_open(&callbacks, 4032) : NULL;

    int background_baseline = cbm_daemon_application_background_initializes_for_test();
    bool sensitive_initialized = app_test_initialize_profile(
        &callbacks, sensitive_session, sensitive, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool sensitive_evaluated = app_wait_for_background_initializes(background_baseline + 1);
    bool sensitive_blocked = sensitive_initialized && sensitive_evaluated &&
                             atomic_load(&fake.starts) == 0 &&
                             cbm_daemon_application_active_jobs(application) == 0;

    bool ordinary_initialized = app_test_initialize_profile(&callbacks, ordinary_session, ordinary,
                                                            CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool ordinary_admitted = ordinary_initialized && app_wait_for_atomic_int(&fake.starts, 1) &&
                             cbm_daemon_application_active_jobs(application) == 1;
    if (ordinary_session) {
        callbacks.session_cancel(callbacks.context, ordinary_session);
        callbacks.session_close(callbacks.context, ordinary_session);
        ordinary_session = NULL;
    }
    bool ordinary_reaped = ordinary_admitted && app_wait_for_atomic_int(&fake.cancels, 1) &&
                           app_wait_for_atomic_int(&fake.destroys, 1) &&
                           app_wait_for_active_jobs(application, 0);

    char grant_error[APP_TEST_PATH_CAP];
    bool approved =
        ordinary_reaped && cbm_workspace_grant_add(cache, sensitive, sensitive, true, false,
                                                   grant_error, sizeof(grant_error));
    bool approved_initialized =
        approved && app_test_initialize_profile(&callbacks, approved_session, sensitive,
                                                CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool approved_admitted = approved_initialized && app_wait_for_atomic_int(&fake.starts, 2) &&
                             cbm_daemon_application_active_jobs(application) == 1;

    if (sensitive_session) {
        callbacks.session_cancel(callbacks.context, sensitive_session);
        callbacks.session_close(callbacks.context, sensitive_session);
    }
    if (approved_session) {
        callbacks.session_cancel(callbacks.context, approved_session);
        callbacks.session_close(callbacks.context, approved_session);
    }
    if (ordinary_session) {
        callbacks.session_cancel(callbacks.context, ordinary_session);
        callbacks.session_close(callbacks.context, ordinary_session);
    }
    bool approved_reaped = approved_admitted && app_wait_for_atomic_int(&fake.cancels, 2) &&
                           app_wait_for_atomic_int(&fake.destroys, 2) &&
                           app_wait_for_active_jobs(application, 0);
    if (!approved_reaped) {
        atomic_store(&fake.allow_completion, true);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    (void)th_rmtree(sensitive);
    (void)th_rmtree(ordinary);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);
    bool home_restored = app_env_backup_restore(&home_environment);

    ASSERT_TRUE(environments_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(canonical);
    ASSERT_TRUE(files_ok);
    ASSERT_TRUE(environments_set);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(sensitive_blocked);
    ASSERT_TRUE(ordinary_admitted);
    ASSERT_TRUE(ordinary_reaped);
    ASSERT_TRUE(approved);
    ASSERT_TRUE(approved_admitted);
    ASSERT_TRUE(approved_reaped);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    ASSERT_TRUE(home_restored);
    PASS();
}

/* Captures log lines emitted at WARN or above, so a test can prove an expected
 * state does not read as a warning. */
static char g_app_warn_capture[CBM_SZ_4K];

static void app_warn_capture_sink(const char *line) {
    size_t used = strlen(g_app_warn_capture);
    if (used + 1 < sizeof(g_app_warn_capture)) {
        (void)snprintf(g_app_warn_capture + used, sizeof(g_app_warn_capture) - used, "%s\n", line);
    }
}

TEST(daemon_application_sensitive_root_blocks_watch_but_preserves_controls) {
    app_env_backup_t cache_environment;
    app_env_backup_t home_environment;
    bool environments_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR") &&
                              app_env_backup_capture(&home_environment, "HOME");
    char sensitive_raw[APP_TEST_PATH_CAP];
    char ordinary_raw[APP_TEST_PATH_CAP];
    char cache_raw[APP_TEST_PATH_CAP];
    (void)snprintf(sensitive_raw, sizeof(sensitive_raw), "%s/cbm-app-sensitive-watch-home-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(ordinary_raw, sizeof(ordinary_raw), "%s/cbm-app-sensitive-watch-project-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(cache_raw, sizeof(cache_raw), "%s/cbm-app-sensitive-watch-cache-XXXXXX",
                   cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(sensitive_raw) != NULL && cbm_mkdtemp(ordinary_raw) != NULL &&
                   cbm_mkdtemp(cache_raw) != NULL;
    char sensitive[APP_TEST_PATH_CAP] = {0};
    char ordinary[APP_TEST_PATH_CAP] = {0};
    char cache[APP_TEST_PATH_CAP] = {0};
    bool canonical = dirs_ok && cbm_canonical_path(sensitive_raw, sensitive, sizeof(sensitive)) &&
                     cbm_canonical_path(ordinary_raw, ordinary, sizeof(ordinary)) &&
                     cbm_canonical_path(cache_raw, cache, sizeof(cache));
    bool environments_set = environments_saved && canonical &&
                            cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0 &&
                            cbm_setenv("HOME", sensitive, 1) == 0;
    cbm_config_t *stored_config = environments_set ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "false") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "true") == 0;
    char *sensitive_project = canonical ? cbm_project_name_from_path(sensitive) : NULL;
    char *ordinary_project = canonical ? cbm_project_name_from_path(ordinary) : NULL;
    char sensitive_db[APP_TEST_PATH_CAP] = {0};
    char ordinary_db[APP_TEST_PATH_CAP] = {0};
    if (sensitive_project) {
        (void)snprintf(sensitive_db, sizeof(sensitive_db), "%s/%s.db", cache, sensitive_project);
    }
    if (ordinary_project) {
        (void)snprintf(ordinary_db, sizeof(ordinary_db), "%s/%s.db", cache, ordinary_project);
    }
    bool db_ready = config_ready && sensitive_project && ordinary_project &&
                    app_test_create_empty_file(sensitive_db) &&
                    app_test_create_empty_file(ordinary_db);

    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {
        .watcher = watcher,
        .config = stored_config,
    };
    cbm_daemon_application_t *application =
        db_ready && watcher ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sensitive_session =
        application ? app_test_open(&callbacks, 4033) : NULL;
    cbm_daemon_runtime_application_session_t *ordinary_session =
        application ? app_test_open(&callbacks, 4034) : NULL;
    cbm_daemon_runtime_application_session_t *approved_session =
        application ? app_test_open(&callbacks, 4035) : NULL;
    cbm_daemon_runtime_application_session_t *repeat_session =
        application ? app_test_open(&callbacks, 4036) : NULL;

    g_app_warn_capture[0] = '\0';
    CBMLogLevel saved_level = cbm_log_get_level();
    cbm_log_set_level(CBM_LOG_WARN);
    cbm_log_set_sink(app_warn_capture_sink);
    bool sensitive_initialized = app_test_initialize_profile(
        &callbacks, sensitive_session, sensitive, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    cbm_log_set_sink(NULL);
    cbm_log_set_level(saved_level);
    bool sensitive_blocked = sensitive_initialized && cbm_watcher_watch_count(watcher) == 0;
    /* A session in a protected folder is an expected state, not a warning. */
    bool skip_not_warning = strstr(g_app_warn_capture, "daemon.workspace.skipped") == NULL;
    /* #2534: a refused root is logged once per session, not on every refresh. */
    g_app_warn_capture[0] = '\0';
    cbm_log_set_level(CBM_LOG_INFO);
    cbm_log_set_sink(app_warn_capture_sink);
    bool repeat_initialized = app_test_initialize_profile(&callbacks, repeat_session, sensitive,
                                                          CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    for (int i = 0; i < 2; i++) {
        repeat_initialized =
            repeat_initialized && app_test_initialize_existing_context(&callbacks, repeat_session);
    }
    cbm_log_set_sink(NULL);
    cbm_log_set_level(saved_level);
    const char *first_skip = strstr(g_app_warn_capture, "daemon.workspace.skipped");
    bool skip_logged_once = repeat_initialized && first_skip &&
                            strstr(first_skip + 1, "daemon.workspace.skipped") == NULL;
    bool ordinary_initialized = app_test_initialize_profile(&callbacks, ordinary_session, ordinary,
                                                            CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool ordinary_watched = ordinary_initialized && cbm_watcher_watch_count(watcher) == 1;
    if (ordinary_session) {
        callbacks.session_close(callbacks.context, ordinary_session);
        ordinary_session = NULL;
    }
    bool ordinary_released = ordinary_watched && cbm_watcher_watch_count(watcher) == 0;

    char grant_error[APP_TEST_PATH_CAP];
    bool approved =
        ordinary_released && cbm_workspace_grant_add(cache, sensitive, sensitive, true, false,
                                                     grant_error, sizeof(grant_error));
    bool approved_initialized =
        approved && app_test_initialize_profile(&callbacks, approved_session, sensitive,
                                                CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool approved_watched = approved_initialized && cbm_watcher_watch_count(watcher) == 1;

    if (sensitive_session) {
        callbacks.session_close(callbacks.context, sensitive_session);
    }
    if (repeat_session) {
        callbacks.session_close(callbacks.context, repeat_session);
    }
    if (approved_session) {
        callbacks.session_close(callbacks.context, approved_session);
    }
    if (ordinary_session) {
        callbacks.session_close(callbacks.context, ordinary_session);
    }
    bool watches_released = watcher && cbm_watcher_watch_count(watcher) == 0;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (watcher) {
        cbm_watcher_stop(watcher);
        cbm_watcher_free(watcher);
    }
    cbm_store_close(store);
    cbm_config_close(stored_config);
    free(sensitive_project);
    free(ordinary_project);
    (void)th_rmtree(sensitive);
    (void)th_rmtree(ordinary);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);
    bool home_restored = app_env_backup_restore(&home_environment);

    ASSERT_TRUE(environments_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(canonical);
    ASSERT_TRUE(environments_set);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(sensitive_blocked);
    ASSERT_TRUE(skip_not_warning);
    ASSERT_TRUE(skip_logged_once);
    ASSERT_TRUE(ordinary_watched);
    ASSERT_TRUE(ordinary_released);
    ASSERT_TRUE(approved);
    ASSERT_TRUE(approved_watched);
    ASSERT_TRUE(watches_released);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    ASSERT_TRUE(home_restored);
    PASS();
}

/* Under `daemon start` a session that ENDS leaves its watch to the daemon, but
 * a workspace-policy release is not a disconnect: once the session's root is
 * no longer allowed (here its approval is revoked), the next request's
 * refresh must still end the watch in a permanent generation too. */
TEST(daemon_application_permanent_workspace_release_still_ends_watch) {
    app_env_backup_t cache_environment;
    app_env_backup_t home_environment;
    bool environments_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR") &&
                              app_env_backup_capture(&home_environment, "HOME");
    char sensitive_raw[APP_TEST_PATH_CAP];
    char cache_raw[APP_TEST_PATH_CAP];
    (void)snprintf(sensitive_raw, sizeof(sensitive_raw),
                   "%s/cbm-app-permanent-release-home-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache_raw, sizeof(cache_raw), "%s/cbm-app-permanent-release-cache-XXXXXX",
                   cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(sensitive_raw) != NULL && cbm_mkdtemp(cache_raw) != NULL;
    char sensitive[APP_TEST_PATH_CAP] = {0};
    char cache[APP_TEST_PATH_CAP] = {0};
    bool canonical = dirs_ok && cbm_canonical_path(sensitive_raw, sensitive, sizeof(sensitive)) &&
                     cbm_canonical_path(cache_raw, cache, sizeof(cache));
    bool environments_set = environments_saved && canonical &&
                            cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0 &&
                            cbm_setenv("HOME", sensitive, 1) == 0;
    cbm_config_t *stored_config = environments_set ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "false") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "true") == 0;
    char *project = canonical ? cbm_project_name_from_path(sensitive) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    if (project) {
        (void)snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    }
    bool db_ready = config_ready && project && app_test_create_empty_file(db_path);
    /* The root is $HOME, so only an explicit sensitive approval allows it. */
    char grant_error[APP_TEST_PATH_CAP];
    bool approved = db_ready && cbm_workspace_grant_add(cache, sensitive, sensitive, true, false,
                                                        grant_error, sizeof(grant_error));
    char grant_path[APP_TEST_PATH_CAP] = {0};
    bool grant_path_ok =
        approved && cbm_workspace_grant_path(cache, grant_path, sizeof(grant_path));

    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {
        .watcher = watcher,
        .config = stored_config,
    };
    cbm_daemon_application_t *application =
        grant_path_ok && watcher ? cbm_daemon_application_new(&config) : NULL;
    if (application) {
        cbm_daemon_application_set_permanent(application, true);
    }
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 4036) : NULL;

    bool initialized = app_test_initialize_profile(&callbacks, session, sensitive,
                                                   CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    int watch_while_approved = watcher ? cbm_watcher_watch_count(watcher) : -1;

    /* Revoke the approval. Every request ends with a synchronous watch
     * refresh, so one ping is the point where the policy is re-read. */
    bool revoked = initialized && cbm_unlink(grant_path) == 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool pinged = revoked &&
                  app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                        "{\"jsonrpc\":\"2.0\",\"id\":4136,\"method\":\"ping\"}",
                                        &ping, &ping_length) &&
                  app_test_request(&callbacks, session, ping, ping_length, &response,
                                   &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    free(ping);
    int watch_after_revoke = watcher ? cbm_watcher_watch_count(watcher) : -1;

    if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (watcher) {
        cbm_watcher_stop(watcher);
        cbm_watcher_free(watcher);
    }
    cbm_store_close(store);
    cbm_config_close(stored_config);
    free(project);
    (void)th_rmtree(sensitive);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);
    bool home_restored = app_env_backup_restore(&home_environment);

    ASSERT_TRUE(environments_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(canonical);
    ASSERT_TRUE(environments_set);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(approved);
    ASSERT_TRUE(grant_path_ok);
    ASSERT_TRUE(initialized);
    ASSERT_EQ(watch_while_approved, 1);
    ASSERT_TRUE(revoked);
    ASSERT_TRUE(pinged);
    /* A policy release, not a disconnect: the permanent watch ends as well. */
    ASSERT_EQ(watch_after_revoke, 0);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    ASSERT_TRUE(home_restored);
    PASS();
}

TEST(daemon_application_programmatic_index_injects_resource_policy) {
    char *root = th_mktempdir("cbm_app_policy_root");
    char *cache = th_mktempdir("cbm_app_policy_cache");
    ASSERT_NOT_NULL(root);
    ASSERT_NOT_NULL(cache);
    cbm_config_t *stored_config = cbm_config_open(cache);
    bool configured =
        stored_config && cbm_config_set(stored_config, CBM_INDEX_CONFIG_MAX_FILES, "5") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_MAX_SOURCE_MB, "6") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_MAX_RSS_MB, "64") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_MAX_DURATION_SECONDS, "7") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_CACHE_MAX_MB, "8") == 0 &&
        cbm_config_set(stored_config, CBM_INDEX_CONFIG_MIN_FREE_DISK_MB, "9") == 0;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application = configured ? cbm_daemon_application_new(&config) : NULL;
    int index_rc =
        application ? cbm_daemon_application_index(application, "policy-programmatic", root) : -1;
    bool policy_propagated =
        index_rc == 0 && app_fake_worker_policy_equals(&fake, 0, "5", "6", "64", "7", "8", "9");
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);

    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    th_cleanup(root);
    th_cleanup(cache);
    ASSERT_TRUE(configured);
    ASSERT_TRUE(policy_propagated);
    ASSERT_TRUE(stopped);
    PASS();
}

/* The doc_candidates key a programmatic (UI / watcher) index hands its worker
 * with the setting stored as value (NULL: unset): 1 true, 0 false, -1 absent,
 * -2 on a failure. */
static int app_programmatic_index_doc_candidates(const char *value) {
    /* th_mktempdir returns one static buffer: copy each path. */
    char *made = th_mktempdir("cbm_app_doccand_root");
    char *root = made ? strdup(made) : NULL;
    made = th_mktempdir("cbm_app_doccand_cache");
    char *cache = made ? strdup(made) : NULL;
    cbm_config_t *stored_config = cache ? cbm_config_open(cache) : NULL;
    bool configured =
        root && stored_config &&
        (!value || cbm_config_set(stored_config, CBM_CONFIG_DOC_CANDIDATES, value) == 0);

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application = configured ? cbm_daemon_application_new(&config) : NULL;
    int index_rc =
        application ? cbm_daemon_application_index(application, "doccand-programmatic", root) : -1;
    int forwarded = -2;
    if (index_rc == 0 && app_wait_for_atomic_bool(&fake.args_captured[0], true)) {
        const char *args = fake.args_json[0];
        yyjson_doc *document = args ? yyjson_read(args, strlen(args), 0) : NULL;
        yyjson_val *args_root = document ? yyjson_doc_get_root(document) : NULL;
        yyjson_val *doc_candidates = args_root && yyjson_is_obj(args_root)
                                         ? yyjson_obj_get(args_root, "doc_candidates")
                                         : NULL;
        forwarded = !args_root                        ? -2
                    : !doc_candidates                 ? -1
                    : !yyjson_is_bool(doc_candidates) ? -2
                    : yyjson_get_bool(doc_candidates) ? 1
                                                      : 0;
        yyjson_doc_free(document);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);

    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    th_cleanup(root);
    th_cleanup(cache);
    free(root);
    free(cache);
    return stopped ? forwarded : -2;
}

/* A doc_candidates setting the user set reaches a programmatic index's
 * worker, which has no config of its own; unset (or unparseable) it is not
 * forwarded, so the worker's index mode decides. */
TEST(daemon_application_programmatic_index_forwards_set_doc_candidates) {
    int unset = app_programmatic_index_doc_candidates(NULL);
    int off = app_programmatic_index_doc_candidates("false");
    int on = app_programmatic_index_doc_candidates("on");
    int garbage = app_programmatic_index_doc_candidates("maybe");
    ASSERT_EQ(unset, -1);
    ASSERT_EQ(off, 0);
    ASSERT_EQ(on, 1);
    ASSERT_EQ(garbage, -1);
    PASS();
}

TEST(daemon_application_controlled_tool_error_completes_background_observation) {
    char *root_created = th_mktempdir("cbm_app_controlled_error_root");
    char *root = root_created ? strdup(root_created) : NULL;
    char *cache_created = th_mktempdir("cbm_app_controlled_error_cache");
    char *cache = cache_created ? strdup(cache_created) : NULL;
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    bool cache_env = cache && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache ? cbm_config_open(cache) : NULL;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    fake.responses[0] = "{\"content\":[{\"type\":\"text\",\"text\":\"{"
                        "\\\"status\\\":\\\"error\\\","
                        "\\\"code\\\":\\\"resource_limit_exceeded\\\","
                        "\\\"stage\\\":\\\"discovery\\\","
                        "\\\"resource\\\":\\\"entries\\\","
                        "\\\"observed\\\":11,"
                        "\\\"limit\\\":10,"
                        "\\\"unit\\\":\\\"entries\\\"}\"}],\"isError\":true}";
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application =
        cache_env && stored_config ? cbm_daemon_application_new(&config) : NULL;
    int index_rc = application && root
                       ? cbm_daemon_application_index(application, "ControlledFailureFixture", root)
                       : -1;
    char attempt_path[APP_TEST_PATH_CAP];
    char attempt_record[APP_TEST_PATH_CAP] = {0};
    (void)snprintf(attempt_path, sizeof(attempt_path), "%s/status/ControlledFailureFixture.json",
                   cache ? cache : "");
    app_fake_worker_read_file(attempt_path, attempt_record, sizeof(attempt_record));
    bool attempt_failed = strstr(attempt_record, "\"state\":\"failed\"") &&
                          strstr(attempt_record, "\"failure_code\":\"resource_limit_exceeded\"") &&
                          strstr(attempt_record, "\"resource\":\"entries\"");
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    int starts = atomic_load(&fake.starts);

    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache_copy);
    th_cleanup(root);
    th_cleanup(cache);
    free(root);
    free(cache);

    ASSERT_EQ(index_rc, -1);
    ASSERT_TRUE(attempt_failed);
    ASSERT_EQ(starts, 1);
    ASSERT_TRUE(stopped);
    PASS();
}

typedef struct {
    const char *project;
    atomic_int waits;
} app_attempt_lock_waits_t;

static void app_attempt_lock_wait_seen(const char *project, void *context) {
    app_attempt_lock_waits_t *waits = context;
    if (project && strcmp(project, waits->project) == 0) {
        atomic_fetch_add(&waits->waits, 1);
    }
}

/* One project's attempt record lock must never hold up the daemon. Record
 * I/O waits for a per-project file lock, so it runs on the job thread and
 * never under application->mutex. The test holds the record lock of one
 * project itself, so nothing here depends on timing: that project's job
 * thread waits for the lock, a second request for the same project joins the
 * job, a watcher change is noted on it, and another project indexes to
 * completion while the lock is still held. With record I/O under the mutex,
 * admitting the first request would wait for the lock inside the mutex, and
 * every later request -- the other project's included -- would wait with it.
 * Once the lock is released the held project's attempt runs, and its failed
 * record keeps the watcher mark that arrived while it waited. */
TEST(daemon_application_held_attempt_record_lock_never_blocks_other_projects) {
    char *cache_created = th_mktempdir("cbm_app_attempt_lock_cache");
    char *cache = cache_created ? strdup(cache_created) : NULL;
    char *held_root_created = th_mktempdir("cbm_app_attempt_lock_held");
    char *held_root = held_root_created ? strdup(held_root_created) : NULL;
    char *other_root_created = th_mktempdir("cbm_app_attempt_lock_other");
    char *other_root = other_root_created ? strdup(other_root_created) : NULL;
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    bool cache_env = cache && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache_env ? cbm_config_open(cache) : NULL;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    /* Attempt 0 is the other project's worker, which runs while the held
     * project still waits for its record lock. Attempt 1 is the held
     * project's, after the release; it ends in a controlled failure, so its
     * record keeps the watcher mark (a completion would clear it). */
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    fake.outcomes[1] = CBM_PROC_CLEAN;
    fake.responses[1] = "{\"content\":[{\"type\":\"text\",\"text\":\"{"
                        "\\\"status\\\":\\\"error\\\","
                        "\\\"code\\\":\\\"resource_limit_exceeded\\\","
                        "\\\"stage\\\":\\\"discovery\\\","
                        "\\\"resource\\\":\\\"entries\\\","
                        "\\\"observed\\\":11,"
                        "\\\"limit\\\":10,"
                        "\\\"unit\\\":\\\"entries\\\"}\"}],\"isError\":true}";
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application =
        stored_config ? cbm_daemon_application_new(&config) : NULL;
    bool application_ready = application != NULL;

    app_attempt_lock_waits_t waits = {.project = "AttemptLockHeld"};
    atomic_init(&waits.waits, 0);
    cbm_mcp_index_attempt_set_lock_wait_hook_for_testing(app_attempt_lock_wait_seen, &waits);
    void *held =
        application_ready ? cbm_mcp_index_attempt_lock_hold_for_testing("AttemptLockHeld") : NULL;
    app_index_thread_t first = {
        .application = application,
        .project = "AttemptLockHeld",
        .root = held_root,
        .result = 1,
    };
    app_index_thread_t second = first;
    cbm_thread_t first_thread;
    cbm_thread_t second_thread;
    bool first_started = held && held_root && other_root &&
                         cbm_thread_create(&first_thread, 0, app_index_thread, &first) == 0;
    /* The held project's job thread is waiting for its record lock now. */
    bool first_waiting = first_started && app_wait_for_atomic_int_at_least(&waits.waits, 1);
    bool second_started =
        first_waiting && cbm_thread_create(&second_thread, 0, app_index_thread, &second) == 0;
    bool second_joined =
        second_started && app_wait_for_subscribers(application, "AttemptLockHeld", 2);
    bool watcher_noted = second_joined && cbm_daemon_application_note_watcher_change_for_test(
                                              application, "AttemptLockHeld");
    int other_rc = watcher_noted
                       ? cbm_daemon_application_index(application, "AttemptLockOther", other_root)
                       : -2;
    char held_path[APP_TEST_PATH_CAP];
    char other_path[APP_TEST_PATH_CAP];
    (void)snprintf(held_path, sizeof(held_path), "%s/status/AttemptLockHeld.json",
                   cache ? cache : "");
    (void)snprintf(other_path, sizeof(other_path), "%s/status/AttemptLockOther.json",
                   cache ? cache : "");
    char held_while_locked[APP_TEST_PATH_CAP] = {0};
    char other_record[APP_TEST_PATH_CAP] = {0};
    app_fake_worker_read_file(held_path, held_while_locked, sizeof(held_while_locked));
    app_fake_worker_read_file(other_path, other_record, sizeof(other_record));
    int starts_while_locked = atomic_load(&fake.starts);

    cbm_mcp_index_attempt_lock_release_for_testing(held);
    if (first_started) {
        (void)cbm_thread_join(&first_thread);
    }
    if (second_started) {
        (void)cbm_thread_join(&second_thread);
    }
    cbm_mcp_index_attempt_set_lock_wait_hook_for_testing(NULL, NULL);
    char held_record[APP_TEST_PATH_CAP] = {0};
    app_fake_worker_read_file(held_path, held_record, sizeof(held_record));
    bool held_failed_with_mark =
        strstr(held_record, "\"state\":\"failed\"") &&
        strstr(held_record, "\"failure_code\":\"resource_limit_exceeded\"") &&
        strstr(held_record, "\"watcher_observed_change\":true");
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    int starts = atomic_load(&fake.starts);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache_copy);
    th_cleanup(held_root);
    th_cleanup(other_root);
    th_cleanup(cache);
    free(held_root);
    free(other_root);
    free(cache);

    ASSERT_TRUE(cache_env);
    ASSERT_TRUE(application_ready);
    ASSERT_NOT_NULL(held);
    ASSERT_TRUE(first_waiting);
    ASSERT_TRUE(second_joined);
    ASSERT_TRUE(watcher_noted);
    ASSERT_EQ(other_rc, 0);
    ASSERT_NOT_NULL(strstr(other_record, "\"state\":\"completed\""));
    ASSERT_EQ(held_while_locked[0], '\0'); /* nothing written while the lock was held */
    ASSERT_EQ(starts_while_locked, 1);
    ASSERT_EQ(first.result, -1);
    ASSERT_EQ(second.result, -1);
    ASSERT_TRUE(held_failed_with_mark);
    ASSERT_EQ(starts, 2);
    ASSERT_TRUE(stopped);
    PASS();
}

typedef struct {
    const char *project;
    atomic_int marks;
} app_late_watcher_mark_t;

static void app_note_late_watcher_mark(cbm_daemon_application_t *application,
                                       const char *project_key, void *context) {
    app_late_watcher_mark_t *late = context;
    if (project_key && strcmp(project_key, late->project) == 0 &&
        cbm_daemon_application_note_watcher_change_for_test(application, project_key)) {
        atomic_fetch_add(&late->marks, 1);
    }
}

/* A watcher request can still join a job between its terminal record write
 * and the moment the job turns terminal under application->mutex. That is the
 * last request that can join it, and its mark is not lost: it is written onto
 * the finished record as the flag alone. The record is not reopened -- it
 * stays completed with its finish time -- and the next attempt's begin
 * carries the flag forward. */
TEST(daemon_application_watcher_mark_after_terminal_record_keeps_record_finished) {
    char *cache_created = th_mktempdir("cbm_app_late_mark_cache");
    char *cache = cache_created ? strdup(cache_created) : NULL;
    char *root_created = th_mktempdir("cbm_app_late_mark_root");
    char *root = root_created ? strdup(root_created) : NULL;
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    bool cache_env = cache && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache_env ? cbm_config_open(cache) : NULL;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application =
        stored_config ? cbm_daemon_application_new(&config) : NULL;
    bool application_ready = application != NULL;
    app_late_watcher_mark_t late = {.project = "LateMarkFixture"};
    atomic_init(&late.marks, 0);
    cbm_daemon_application_after_attempt_terminal_for_test(app_note_late_watcher_mark, &late);
    int index_rc = application && root
                       ? cbm_daemon_application_index(application, "LateMarkFixture", root)
                       : -2;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    /* Freeing joins the job thread, which writes the late mark after the
     * job turned terminal; the record is final from here on. */
    cbm_daemon_application_free(application);
    cbm_daemon_application_after_attempt_terminal_for_test(NULL, NULL);
    char record_path[APP_TEST_PATH_CAP];
    char record[APP_TEST_PATH_CAP] = {0};
    (void)snprintf(record_path, sizeof(record_path), "%s/status/LateMarkFixture.json",
                   cache ? cache : "");
    app_fake_worker_read_file(record_path, record, sizeof(record));
    cbm_config_close(stored_config);
    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache_copy);
    th_cleanup(root);
    th_cleanup(cache);
    free(root);
    free(cache);

    ASSERT_TRUE(cache_env);
    ASSERT_TRUE(application_ready);
    ASSERT_EQ(index_rc, 0);
    ASSERT_EQ(atomic_load(&late.marks), 1);
    ASSERT_NOT_NULL(strstr(record, "\"state\":\"completed\""));
    ASSERT_NOT_NULL(strstr(record, "\"finished_at\":"));
    ASSERT_NOT_NULL(strstr(record, "\"watcher_observed_change\":true"));
    ASSERT_NULL(strstr(record, "\"failure_code\""));
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_worker_resource_failure_is_structured_and_not_retried) {
    char *cache_created = th_mktempdir("cbm_app_worker_resource_cache");
    char *cache = cache_created ? strdup(cache_created) : NULL;
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    bool cache_env = cache && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache ? cbm_config_open(cache) : NULL;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_KILLED;
    fake.resource_violations[0] = (cbm_index_resource_violation_t){
        .resource = CBM_INDEX_RESOURCE_DURATION_MS, .observed = 7001, .limit = 7000};
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application =
        stored_config ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 4188);
    char *root = th_mktempdir("cbm_app_worker_resource");
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    char args[APP_TEST_PATH_CAP + 96];
    (void)snprintf(args, sizeof(args),
                   "{\"repo_path\":\"%s\",\"name\":\"DaemonWorkerResourceFixture\"}",
                   root ? root : "");
    bool setup = cache_env && stored_config && application && session && root &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    if (setup) {
        uint8_t *context_response = NULL;
        uint32_t context_response_length = 0;
        setup = app_test_request(&callbacks, session, context, context_length, &context_response,
                                 &context_response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(context_response);
    }
    cbm_daemon_runtime_application_status_t status =
        setup
            ? app_test_request(&callbacks, session, tool, tool_length, &response, &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool structured = response && strstr((char *)response, "resource_limit_exceeded") &&
                      strstr((char *)response, "\\\"stage\\\":\\\"worker\\\"") &&
                      strstr((char *)response, "\\\"resource\\\":\\\"duration_ms\\\"") &&
                      strstr((char *)response, "\\\"observed\\\":7001") &&
                      strstr((char *)response, "\\\"limit\\\":7000") &&
                      strstr((char *)response, "\\\"unit\\\":\\\"milliseconds\\\"");
    char attempt_path[APP_TEST_PATH_CAP];
    char attempt_record[APP_TEST_PATH_CAP] = {0};
    (void)snprintf(attempt_path, sizeof(attempt_path), "%s/status/DaemonWorkerResourceFixture.json",
                   cache ? cache : "");
    app_fake_worker_read_file(attempt_path, attempt_record, sizeof(attempt_record));
    bool attempt_visible = strstr(attempt_record, "\"origin\":\"explicit\"") &&
                           strstr(attempt_record, "\"state\":\"failed\"") &&
                           strstr(attempt_record, "\"failure_code\":\"resource_limit_exceeded\"") &&
                           strstr(attempt_record, "\"resource\":\"duration_ms\"") &&
                           strstr(attempt_record, "\"observed\":7001") &&
                           strstr(attempt_record, "\"limit\":7000");
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    int starts = atomic_load(&fake.starts);
    int destroys = atomic_load(&fake.destroys);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    free(response);
    free(context);
    free(tool);
    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache_copy);
    th_cleanup(root);
    th_cleanup(cache);
    free(cache);

    ASSERT_TRUE(setup);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(structured);
    ASSERT_TRUE(attempt_visible);
    ASSERT_EQ(starts, 1);
    ASSERT_EQ(destroys, 1);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_worker_storage_resource_failure_is_structured_and_not_retried) {
    app_watch_race_fixture_t fixture;
    bool ready = app_watch_race_fixture_init(&fixture, 77);
    atomic_store(&fixture.fake.scripted, true);
    fixture.fake.outcomes[0] = CBM_PROC_KILLED;
    fixture.fake.resource_violations[0] = (cbm_index_resource_violation_t){
        .resource = CBM_INDEX_RESOURCE_TASK_TEMP_BYTES, .observed = 2048, .limit = 1024};

    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", fixture.root);
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded =
        ready && app_test_tool_request("index_repository", args, &request, &request_length);
    bool completed = encoded && app_test_request(&fixture.callbacks, fixture.session, request,
                                                 request_length, &response, &response_length) ==
                                    CBM_DAEMON_RUNTIME_APPLICATION_OK;
    bool structured =
        completed && response && strstr((char *)response, "resource_limit_exceeded") &&
        strstr((char *)response, "task_temp_bytes") && strstr((char *)response, "storage");
    int starts = atomic_load(&fixture.fake.starts);
    free(request);
    free(response);
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(ready);
    ASSERT_TRUE(completed);
    ASSERT_TRUE(structured);
    ASSERT_EQ(starts, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

/* #1818: the daemon.autoindex.skipped warning must name the effective limit,
 * like the MCP autoindex.skip event does (#1466). The warning is emitted on the
 * background-initialize thread, before the release increment of the
 * background-initialize counter that the test waits for, so the captured line
 * is complete once that wait returns. */
static char app_autoindex_skipped_line[1024];
static atomic_bool app_autoindex_skipped_seen = ATOMIC_VAR_INIT(false);

static void app_autoindex_skipped_sink(const char *line) {
    if (!line || !strstr(line, "msg=daemon.autoindex.skipped") ||
        atomic_load_explicit(&app_autoindex_skipped_seen, memory_order_acquire)) {
        return;
    }
    (void)snprintf(app_autoindex_skipped_line, sizeof(app_autoindex_skipped_line), "%s", line);
    atomic_store_explicit(&app_autoindex_skipped_seen, true, memory_order_release);
}

/* True when `line` carries the whole key=value field `field` (not a prefix of
 * a longer value such as limit=00). */
static bool app_log_line_has_field(const char *line, const char *field) {
    size_t length = strlen(field);
    for (const char *at = strstr(line, field); at; at = strstr(at + 1, field)) {
        bool starts = at == line || at[-1] == ' ';
        char next = at[length];
        if (starts && (next == '\0' || next == ' ' || next == '\n' || next == '\r')) {
            return true;
        }
    }
    return false;
}

TEST(daemon_application_auto_index_honors_tracked_file_limit) {
    app_env_backup_t cache_environment;
    bool cache_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR");
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    char tracked[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-auto-limit-root-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-auto-limit-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool cache_set = dirs_ok && cache_saved && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    (void)snprintf(tracked, sizeof(tracked), "%s/tracked.c", root);
    bool git_ready = dirs_ok && app_test_create_empty_file(tracked) &&
                     app_test_git(root, "init", "-q", NULL) == 0 &&
                     app_test_git(root, "add", "--", "tracked.c") == 0;
    cbm_config_t *stored_config = cache_set ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "true") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX_LIMIT, "0") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "false") == 0;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, true);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
        .update_ops = &update_ops,
    };
    cbm_daemon_application_t *application =
        config_ready && git_ready ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 4190) : NULL;
    app_autoindex_skipped_line[0] = '\0';
    atomic_store_explicit(&app_autoindex_skipped_seen, false, memory_order_release);
    CBMLogLevel previous_log_level = cbm_log_get_level();
    CBMLogFormat previous_log_format = cbm_log_get_format();
    cbm_log_set_level(CBM_LOG_INFO);
    cbm_log_set_format(CBM_LOG_FORMAT_TEXT);
    cbm_log_set_sink_ex(app_autoindex_skipped_sink, CBM_LOG_SINK_REPLACE);
    int bg_baseline = cbm_daemon_application_background_initializes_for_test();
    bool initialized = app_test_initialize_profile(&callbacks, session, root,
                                                   CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool admission_evaluated = app_wait_for_background_initializes(bg_baseline + 1);
    bool limit_prevented_admission = initialized && admission_evaluated &&
                                     atomic_load(&fake.starts) == 0 &&
                                     cbm_daemon_application_active_jobs(application) == 0;
    cbm_log_set_sink(NULL);
    cbm_log_set_format(previous_log_format);
    cbm_log_set_level(previous_log_level);
    bool skip_logged = admission_evaluated &&
                       atomic_load_explicit(&app_autoindex_skipped_seen, memory_order_acquire);

    if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    (void)th_rmtree(root);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);

    ASSERT_TRUE(cache_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(cache_set);
    ASSERT_TRUE(git_ready);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(initialized);
    ASSERT_TRUE(limit_prevented_admission);
    ASSERT_TRUE(skip_logged);
    ASSERT_TRUE(app_log_line_has_field(app_autoindex_skipped_line, "reason=too_many_files"));
    ASSERT_TRUE(app_log_line_has_field(app_autoindex_skipped_line, "files=1"));
    ASSERT_TRUE(app_log_line_has_field(app_autoindex_skipped_line, "limit=0"));
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    PASS();
}

/* Native discovery never interprets a repository path as command text. Valid
 * non-Git paths containing shell metacharacters remain countable literally. */

/* Native discovery never interprets a repository path as command text. Valid
 * non-Git paths containing shell metacharacters remain countable literally. */
TEST(daemon_application_auto_index_file_count_handles_literal_metacharacter_path) {
    char original[APP_TEST_PATH_CAP];
    char literal[APP_TEST_PATH_CAP];
    char tracked[APP_TEST_PATH_CAP];
    (void)snprintf(original, sizeof(original), "%s/cbm-app-auto-count-XXXXXX", cbm_tmpdir());
    bool root_ready = cbm_mkdtemp(original) != NULL;
    (void)snprintf(tracked, sizeof(tracked), "%s/tracked.c", original);
    bool source_ready = root_ready && app_test_create_empty_file(tracked);
    int literal_written = snprintf(literal, sizeof(literal), "%s&literal", original);
    bool renamed = source_ready && literal_written > 0 &&
                   (size_t)literal_written < sizeof(literal) && rename(original, literal) == 0;
    int file_count = -1;
    bool within_limit = renamed && cbm_mcp_auto_index_within_file_limit(literal, 1, &file_count);

    (void)th_rmtree(renamed ? literal : original);

    ASSERT_TRUE(root_ready);
    ASSERT_TRUE(source_ready);
    ASSERT_TRUE(renamed);
    ASSERT_TRUE(within_limit);
    ASSERT_EQ(file_count, 1);
    PASS();
}

/* Auto-index is documented for every project, not only Git worktrees. The
 * native count must preserve that behavior while enforcing the same limit. */
TEST(daemon_application_auto_index_file_count_supports_non_git_roots) {
    char root[APP_TEST_PATH_CAP];
    char source[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-auto-count-non-git-XXXXXX", cbm_tmpdir());
    bool root_ready = cbm_mkdtemp(root) != NULL;
    (void)snprintf(source, sizeof(source), "%s/source.c", root);
    bool source_ready = root_ready && app_test_create_empty_file(source);
    int rejected_count = -1;
    bool rejected = source_ready && cbm_mcp_auto_index_within_file_limit(root, 0, &rejected_count);
    int admitted_count = -1;
    bool admitted = source_ready && cbm_mcp_auto_index_within_file_limit(root, 1, &admitted_count);

    (void)th_rmtree(root);

    ASSERT_TRUE(root_ready);
    ASSERT_TRUE(source_ready);
    ASSERT_FALSE(rejected);
    ASSERT_EQ(rejected_count, 1);
    ASSERT_TRUE(admitted);
    ASSERT_EQ(admitted_count, 1);
    PASS();
}

TEST(daemon_application_auto_index_retries_transient_busy_admission) {
    app_env_backup_t cache_environment;
    bool cache_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR");
    char occupied_root[APP_TEST_PATH_CAP];
    char auto_root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(occupied_root, sizeof(occupied_root), "%s/cbm-app-auto-busy-first-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(auto_root, sizeof(auto_root), "%s/cbm-app-auto-busy-second-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-auto-busy-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(occupied_root) != NULL && cbm_mkdtemp(auto_root) != NULL &&
                   cbm_mkdtemp(cache) != NULL;
    bool cache_set = dirs_ok && cache_saved && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache_set ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "true") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "false") == 0;

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, true);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {
        .config = stored_config,
        .worker_ops = &worker_ops,
        .update_ops = &update_ops,
        .physical_job_limit = 1,
    };
    cbm_daemon_application_t *application =
        config_ready ? cbm_daemon_application_new(&config) : NULL;
    app_index_thread_t occupied = {
        .application = application,
        .project = "auto-busy-first",
        .root = occupied_root,
        .result = -1,
    };
    cbm_thread_t occupied_thread;
    bool occupied_started =
        application && dirs_ok &&
        cbm_thread_create(&occupied_thread, 0, app_index_thread, &occupied) == 0;
    bool occupied_admitted = occupied_started && app_wait_for_atomic_int(&fake.starts, 1);

    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 4191) : NULL;
    int bg_baseline = cbm_daemon_application_background_initializes_for_test();
    bool initialized =
        occupied_admitted && app_test_initialize_profile(&callbacks, session, auto_root,
                                                         CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool admission_evaluated = app_wait_for_background_initializes(bg_baseline + 1);
    bool initially_deferred = initialized && admission_evaluated && atomic_load(&fake.starts) == 1;

    atomic_store(&fake.allow_completion, true);
    if (occupied_started) {
        (void)cbm_thread_join(&occupied_thread);
    }
    bool retried_without_request =
        occupied.result == 0 && app_wait_for_atomic_int(&fake.starts, 2) &&
        app_wait_for_atomic_int(&fake.destroys, 2) && app_wait_for_active_jobs(application, 0);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t retry_request =
        initialized
            ? app_test_list_projects(&callbacks, session, 41910, &response, &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    free(response);
    bool retry_admitted =
        retried_without_request && retry_request == CBM_DAEMON_RUNTIME_APPLICATION_OK;

    if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    cbm_config_close(stored_config);
    (void)th_rmtree(occupied_root);
    (void)th_rmtree(auto_root);
    (void)th_rmtree(cache);
    bool cache_restored = app_env_backup_restore(&cache_environment);

    ASSERT_TRUE(cache_saved);
    ASSERT_TRUE(dirs_ok);
    ASSERT_TRUE(cache_set);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(occupied_started);
    ASSERT_TRUE(occupied_admitted);
    ASSERT_TRUE(initialized);
    ASSERT_TRUE(initially_deferred);
    ASSERT_EQ(occupied.result, 0);
    ASSERT_TRUE(retried_without_request);
    ASSERT_TRUE(retry_admitted);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cache_restored);
    PASS();
}

/* Regression contract: the daemon owns one update generation, not one update thread
 * per MCP server. Its completed result is replayed exactly once to every
 * eligible full session, including a session initialized after completion. */
TEST(daemon_application_update_generation_notifies_initial_and_late_sessions_once) {
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, true);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {.update_ops = &update_ops};
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-update-root-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = root_ok ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *initial =
        application ? app_test_open(&callbacks, 4211) : NULL;
    bool initial_initialized = app_test_initialize_profile(&callbacks, initial, root,
                                                           CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);

    uint64_t request_id = 42000;
    uint8_t *initial_notice = NULL;
    bool initial_notified =
        initial_initialized &&
        app_wait_for_update_notice(&callbacks, initial, &request_id, &initial_notice);
    uint8_t *initial_second = NULL;
    uint32_t initial_second_length = 0;
    cbm_daemon_runtime_application_status_t initial_second_status =
        initial_notified ? app_test_list_projects(&callbacks, initial, request_id++,
                                                  &initial_second, &initial_second_length)
                         : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool initial_once = initial_second_status == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                        initial_second && !strstr((char *)initial_second, "Update available:");

    cbm_daemon_runtime_application_session_t *late =
        application ? app_test_open(&callbacks, 4212) : NULL;
    bool late_initialized =
        initial_notified &&
        app_test_initialize_profile(&callbacks, late, root, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    uint8_t *late_notice = NULL;
    bool late_notified =
        late_initialized && app_wait_for_update_notice(&callbacks, late, &request_id, &late_notice);
    uint8_t *late_second = NULL;
    uint32_t late_second_length = 0;
    cbm_daemon_runtime_application_status_t late_second_status =
        late_notified ? app_test_list_projects(&callbacks, late, request_id++, &late_second,
                                               &late_second_length)
                      : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool late_once = late_second_status == CBM_DAEMON_RUNTIME_APPLICATION_OK && late_second &&
                     !strstr((char *)late_second, "Update available:");
    int generation_starts = atomic_load(&update.starts);
    bool generation_completed = initial_notified && app_wait_for_atomic_int(&update.destroys, 1);

    if (initial) {
        callbacks.session_cancel(callbacks.context, initial);
        callbacks.session_close(callbacks.context, initial);
    }
    if (late) {
        callbacks.session_cancel(callbacks.context, late);
        callbacks.session_close(callbacks.context, late);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(initial_notice);
    free(initial_second);
    free(late_notice);
    free(late_second);
    (void)th_rmtree(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(initial_initialized);
    ASSERT_TRUE(initial_notified);
    ASSERT_TRUE(initial_once);
    ASSERT_TRUE(late_initialized);
    ASSERT_TRUE(late_notified);
    ASSERT_TRUE(late_once);
    ASSERT_EQ(generation_starts, 1);
    ASSERT_TRUE(generation_completed);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&update.cancels), 0);
    ASSERT_EQ(atomic_load(&update.destroys), 1);
    PASS();
}

TEST(daemon_application_update_generation_retries_worker_start_failure) {
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, true);
    atomic_store(&update.start_failures_remaining, 1);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {.update_ops = &update_ops};
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-update-retry-start-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = root_ok ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 4261) : NULL;
    bool initialized = app_test_initialize_profile(&callbacks, session, root,
                                                   CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool failed_generation_started = initialized && app_wait_for_atomic_int(&update.starts, 1);
    uint64_t request_id = 42610;
    uint8_t *notice = NULL;
    bool retry_notified = failed_generation_started &&
                          app_wait_for_update_notice(&callbacks, session, &request_id, &notice);

    if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(notice);
    (void)th_rmtree(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(initialized);
    ASSERT_TRUE(failed_generation_started);
    ASSERT_TRUE(retry_notified);
    ASSERT_EQ(atomic_load(&update.starts), 2);
    ASSERT_EQ(atomic_load(&update.cancels), 0);
    ASSERT_EQ(atomic_load(&update.destroys), 1);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_update_generation_retries_cancelled_check) {
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, false);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {.update_ops = &update_ops};
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-update-retry-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = root_ok ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *first =
        application ? app_test_open(&callbacks, 4271) : NULL;
    cbm_daemon_runtime_application_session_t *scout =
        application ? app_test_open(&callbacks, 4272) : NULL;
    bool scout_initialized = app_test_initialize_profile(&callbacks, scout, root,
                                                         CBM_MCP_TOOL_PROFILE_SCOUT, NULL, NULL);
    bool first_initialized =
        scout_initialized &&
        app_test_initialize_profile(&callbacks, first, root, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool first_started = first_initialized && app_wait_for_atomic_int(&update.starts, 1);
    if (first) {
        callbacks.session_cancel(callbacks.context, first);
        callbacks.session_close(callbacks.context, first);
        first = NULL;
    }
    bool first_cancelled =
        first_started && atomic_load(&update.cancels) == 1 && atomic_load(&update.destroys) == 1;

    atomic_store(&update.allow_completion, true);
    cbm_daemon_runtime_application_session_t *retry =
        application ? app_test_open(&callbacks, 4273) : NULL;
    bool retry_initialized =
        first_cancelled &&
        app_test_initialize_profile(&callbacks, retry, root, CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    uint64_t request_id = 42710;
    uint8_t *notice = NULL;
    bool retry_notified =
        retry_initialized && app_wait_for_update_notice(&callbacks, retry, &request_id, &notice);

    if (retry) {
        callbacks.session_cancel(callbacks.context, retry);
        callbacks.session_close(callbacks.context, retry);
    }
    if (scout) {
        callbacks.session_cancel(callbacks.context, scout);
        callbacks.session_close(callbacks.context, scout);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    free(notice);
    (void)th_rmtree(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(scout_initialized);
    ASSERT_TRUE(first_initialized);
    ASSERT_TRUE(first_started);
    ASSERT_TRUE(first_cancelled);
    ASSERT_TRUE(retry_initialized);
    ASSERT_TRUE(retry_notified);
    ASSERT_EQ(atomic_load(&update.starts), 2);
    ASSERT_EQ(atomic_load(&update.cancels), 1);
    ASSERT_EQ(atomic_load(&update.destroys), 2);
    ASSERT_TRUE(stopped);
    PASS();
}

typedef struct {
    cbm_daemon_runtime_application_callbacks_t callbacks;
    cbm_daemon_runtime_application_session_t *session;
    cbm_daemon_application_t *application;
    bool shutdown_ok;
    atomic_bool done;
} app_final_disconnect_thread_t;

static void *app_final_disconnect_thread(void *opaque) {
    app_final_disconnect_thread_t *disconnect = opaque;
    disconnect->callbacks.session_cancel(disconnect->callbacks.context, disconnect->session);
    disconnect->callbacks.session_close(disconnect->callbacks.context, disconnect->session);
    disconnect->shutdown_ok =
        cbm_daemon_application_shutdown(disconnect->application, APP_TEST_TIMEOUT_MS);
    atomic_store(&disconnect->done, true);
    return NULL;
}

/* Regression contract: the last eligible disconnect is also the update-generation
 * cancellation and join boundary. */
TEST(daemon_application_final_disconnect_cancels_and_joins_update_generation) {
    app_fake_update_context_t update;
    app_fake_update_context_init(&update, false);
    cbm_daemon_application_update_ops_t update_ops = app_fake_update_ops(&update);
    cbm_daemon_application_config_t config = {.update_ops = &update_ops};
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-update-cancel-root-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    cbm_daemon_application_t *application = root_ok ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 4311) : NULL;
    bool initialized = app_test_initialize_profile(&callbacks, session, root,
                                                   CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    bool generation_started = initialized && app_wait_for_atomic_int(&update.starts, 1);

    app_final_disconnect_thread_t disconnect = {
        .callbacks = callbacks,
        .session = session,
        .application = application,
        .shutdown_ok = false,
    };
    atomic_init(&disconnect.done, false);
    cbm_thread_t disconnect_thread;
    bool disconnect_started =
        generation_started &&
        cbm_thread_create(&disconnect_thread, 0, app_final_disconnect_thread, &disconnect) == 0;
    bool joined_before_return =
        disconnect_started && app_wait_for_atomic_bool(&disconnect.done, true);
    if (disconnect_started) {
        (void)cbm_thread_join(&disconnect_thread);
        session = NULL;
    } else if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
        session = NULL;
        disconnect.shutdown_ok = cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    }
    cbm_daemon_application_free(application);
    (void)th_rmtree(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(initialized);
    ASSERT_TRUE(generation_started);
    ASSERT_TRUE(disconnect_started);
    ASSERT_TRUE(joined_before_return);
    ASSERT_EQ(atomic_load(&update.cancels), 1);
    ASSERT_EQ(atomic_load(&update.destroys), 1);
    ASSERT_TRUE(disconnect.shutdown_ok);
    PASS();
}

TEST(daemon_application_coalesces_semantically_identical_index_requests) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .physical_job_limit = 1,
    };
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sessions[2] = {app_test_open(&callbacks, 21),
                                                             app_test_open(&callbacks, 22)};
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-coalesce-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char first_args[APP_TEST_PATH_CAP + 96];
    char second_args[APP_TEST_PATH_CAP + 96];
    snprintf(first_args, sizeof(first_args),
             "{\"repo_path\":\"%s\",\"mode\":\"full\","
             "\"persistence\":false}",
             root);
    snprintf(second_args, sizeof(second_args),
             "{ \"persistence\" : false, \"repo_path\" : \"%s\" }", root);
    uint8_t *tools[2] = {NULL, NULL};
    uint32_t tool_lengths[2] = {0, 0};
    bool encoded =
        root_ok && project && app_test_context_request(root, root, &context, &context_length) &&
        app_test_tool_request("index_repository", first_args, &tools[0], &tool_lengths[0]) &&
        app_test_tool_request("index_repository", second_args, &tools[1], &tool_lengths[1]);
    bool contexts_ok = encoded;
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    for (size_t i = 0; contexts_ok && i < 2; i++) {
        contexts_ok = app_test_request(&callbacks, sessions[i], context, context_length, &empty,
                                       &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(empty);
        empty = NULL;
    }
    app_request_thread_t requests[2] = {
        {.callbacks = callbacks,
         .session = sessions[0],
         .request = tools[0],
         .request_length = tool_lengths[0]},
        {.callbacks = callbacks,
         .session = sessions[1],
         .request = tools[1],
         .request_length = tool_lengths[1]},
    };
    cbm_thread_t threads[2];
    bool thread_started[2] = {false, false};
    if (contexts_ok) {
        thread_started[0] =
            cbm_thread_create(&threads[0], 0, app_request_thread, &requests[0]) == 0;
    }
    bool first_joined = thread_started[0] && app_wait_for_subscribers(application, project, 1);
    if (first_joined) {
        thread_started[1] =
            cbm_thread_create(&threads[1], 0, app_request_thread, &requests[1]) == 0;
    }
    bool both_joined = thread_started[1] && app_wait_for_subscribers(application, project, 2);
    atomic_store(&fake.allow_completion, true);
    for (size_t i = 0; i < 2; i++) {
        if (thread_started[i]) {
            (void)cbm_thread_join(&threads[i]);
        }
    }
    for (size_t i = 0; i < 2; i++) {
        callbacks.session_close(callbacks.context, sessions[i]);
    }
    (void)cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_TRUE(contexts_ok);
    ASSERT_TRUE(first_joined);
    ASSERT_TRUE(both_joined);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.cancels), 0);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_EQ(requests[0].status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(requests[1].status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(requests[0].response && strstr((char *)requests[0].response, "indexed"));
    ASSERT_TRUE(requests[1].response && strstr((char *)requests[1].response, "indexed"));

    free(requests[0].response);
    free(requests[1].response);
    free(context);
    free(tools[0]);
    free(tools[1]);
    free(project);
    (void)cbm_rmdir(root);
    PASS();
}

TEST(daemon_application_fresh_request_does_not_reuse_terminal_subscribed_job) {
    enum { PRIOR_SUBSCRIBERS = 16 };
    static const char stale_response[] =
        "{\"content\":[{\"type\":\"text\",\"text\":\"stale-generation\"}]}";
    static const char fresh_response[] =
        "{\"content\":[{\"type\":\"text\",\"text\":\"fresh-generation\"}]}";

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    atomic_store(&fake.hold_destroy_attempt, 0);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    fake.outcomes[1] = CBM_PROC_CLEAN;
    fake.responses[0] = stale_response;
    fake.responses[1] = fresh_response;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sessions[PRIOR_SUBSCRIBERS + 1] = {0};
    bool sessions_ok = application != NULL;
    for (size_t i = 0; sessions_ok && i < PRIOR_SUBSCRIBERS + 1U; i++) {
        sessions[i] = app_test_open(&callbacks, (cbm_daemon_client_id_t)(51U + i));
        sessions_ok = sessions[i] != NULL;
    }

    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-terminal-fresh-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = sessions_ok && root_ok && project &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    for (size_t i = 0; setup && i < PRIOR_SUBSCRIBERS + 1U; i++) {
        uint8_t *empty = NULL;
        uint32_t empty_length = 0;
        setup = app_test_request(&callbacks, sessions[i], context, context_length, &empty,
                                 &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(empty);
    }

    app_request_thread_t prior[PRIOR_SUBSCRIBERS];
    cbm_thread_t threads[PRIOR_SUBSCRIBERS];
    bool started[PRIOR_SUBSCRIBERS] = {0};
    memset(prior, 0, sizeof(prior));
    bool all_subscribed = setup;
    for (size_t i = 0; all_subscribed && i < PRIOR_SUBSCRIBERS; i++) {
        prior[i] = (app_request_thread_t){
            .callbacks = callbacks,
            .session = sessions[i],
            .request = tool,
            .request_length = tool_length,
        };
        atomic_init(&prior[i].done, false);
        started[i] = cbm_thread_create(&threads[i], 0, app_request_thread, &prior[i]) == 0;
        all_subscribed = started[i] && app_wait_for_subscribers(application, project, i + 1U);
        if (all_subscribed) {
            cbm_usleep(1000);
        }
    }
    bool first_worker_ready_to_publish =
        all_subscribed && app_wait_for_atomic_int(&fake.destroys, 1);
    atomic_store(&fake.release_destroy, true);
    /* Wait only for the stable end-state. Publish flips terminal and lets the
     * blocked prior requests drain in the same breath, so "terminal AND still
     * subscribed" is a transient window no poll cadence can pin (release runs
     * 30305464193 and 30309182389 missed it from both directions). The
     * production guard ignores subscriber counts — find_active_job skips any
     * terminal job — and the stale/fresh assertions below catch a reuse in
     * every interleaving. */
    bool job_terminal = first_worker_ready_to_publish && app_wait_for_active_jobs(application, 0);

    uint8_t *fresh = NULL;
    uint32_t fresh_length = 0;
    cbm_daemon_runtime_application_status_t fresh_status =
        job_terminal ? app_test_request(&callbacks, sessions[PRIOR_SUBSCRIBERS], tool, tool_length,
                                        &fresh, &fresh_length)
                     : CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    for (size_t i = 0; i < PRIOR_SUBSCRIBERS; i++) {
        if (started[i]) {
            (void)cbm_thread_join(&threads[i]);
        }
    }
    for (size_t i = 0; i < PRIOR_SUBSCRIBERS + 1U; i++) {
        if (sessions[i]) {
            callbacks.session_close(callbacks.context, sessions[i]);
        }
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(all_subscribed);
    ASSERT_TRUE(first_worker_ready_to_publish);
    ASSERT_TRUE(job_terminal);
    ASSERT_EQ(fresh_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(atomic_load(&fake.starts), 2);
    ASSERT_EQ(atomic_load(&fake.destroys), 2);
    ASSERT_TRUE(fresh && strstr((char *)fresh, "fresh-generation"));
    ASSERT_TRUE(!fresh || !strstr((char *)fresh, "stale-generation"));
    ASSERT_TRUE(!fresh || !strstr((char *)fresh, "different options"));
    ASSERT_TRUE(stopped);
    for (size_t i = 0; i < PRIOR_SUBSCRIBERS; i++) {
        ASSERT_EQ(prior[i].status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
        ASSERT_TRUE(prior[i].response && strstr((char *)prior[i].response, "stale-generation"));
        free(prior[i].response);
    }

    free(fresh);
    free(context);
    free(tool);
    free(project);
    (void)cbm_rmdir(root);
    PASS();
}

TEST(daemon_application_request_cancel_detaches_only_one_coalesced_subscriber) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sessions[2] = {app_test_open(&callbacks, 3011),
                                                             app_test_open(&callbacks, 3012)};
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-request-cancel-coalesce-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = application && sessions[0] && sessions[1] && root_ok && project &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    for (size_t i = 0; setup && i < 2; i++) {
        setup = app_test_request(&callbacks, sessions[i], context, context_length, &empty,
                                 &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(empty);
        empty = NULL;
        empty_length = 0;
    }

    app_request_thread_t requests[2] = {
        {.callbacks = callbacks,
         .session = sessions[0],
         .request_token = UINT64_C(8101),
         .request = tool,
         .request_length = tool_length},
        {.callbacks = callbacks,
         .session = sessions[1],
         .request_token = UINT64_C(8102),
         .request = tool,
         .request_length = tool_length},
    };
    atomic_init(&requests[0].done, false);
    atomic_init(&requests[1].done, false);
    cbm_thread_t threads[2];
    bool started[2] = {false, false};
    if (setup) {
        started[0] = cbm_thread_create(&threads[0], 0, app_request_thread, &requests[0]) == 0;
    }
    bool first_joined = started[0] && app_wait_for_subscribers(application, project, 1);
    if (first_joined) {
        started[1] = cbm_thread_create(&threads[1], 0, app_request_thread, &requests[1]) == 0;
    }
    bool both_joined = started[1] && app_wait_for_subscribers(application, project, 2);
    if (both_joined) {
        callbacks.request_cancel(callbacks.context, sessions[0], requests[0].request_token);
    }
    bool one_left = both_joined && app_wait_for_subscribers(application, project, 1);
    bool cancelled_returned = one_left && app_wait_for_atomic_bool(&requests[0].done, true);
    int cancels_after_first = atomic_load(&fake.cancels);

    /* Always release the fake worker so a failed RED assertion cannot strand
     * either joinable request thread. */
    atomic_store(&fake.allow_completion, true);
    bool thread_joined[2] = {false, false};
    for (size_t i = 0; i < 2; i++) {
        if (started[i]) {
            thread_joined[i] = cbm_thread_join(&threads[i]) == 0;
        }
    }
    for (size_t i = 0; i < 2; i++) {
        if (sessions[i]) {
            callbacks.session_close(callbacks.context, sessions[i]);
        }
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool second_indexed =
        requests[1].response && strstr((char *)requests[1].response, "indexed") != NULL;
    int final_cancels = atomic_load(&fake.cancels);
    int final_starts = atomic_load(&fake.starts);
    int final_destroys = atomic_load(&fake.destroys);
    free(requests[0].response);
    free(requests[1].response);
    free(context);
    free(tool);
    free(project);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(first_joined);
    ASSERT_TRUE(both_joined);
    ASSERT_TRUE(one_left);
    ASSERT_TRUE(cancelled_returned);
    ASSERT_EQ(cancels_after_first, 0);
    ASSERT_TRUE(thread_joined[0]);
    ASSERT_TRUE(thread_joined[1]);
    ASSERT_EQ(requests[0].status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(requests[0].response);
    ASSERT_EQ(requests[0].response_length, 0);
    ASSERT_EQ(requests[1].status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(second_indexed);
    ASSERT_EQ(final_cancels, 0);
    ASSERT_EQ(final_starts, 1);
    ASSERT_EQ(final_destroys, 1);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_cancels_physical_job_only_after_final_session) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *sessions[2] = {app_test_open(&callbacks, 31),
                                                             app_test_open(&callbacks, 32)};
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = root_ok && project &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    for (size_t i = 0; setup && i < 2; i++) {
        setup = app_test_request(&callbacks, sessions[i], context, context_length, &empty,
                                 &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(empty);
        empty = NULL;
    }
    app_request_thread_t requests[2] = {
        {.callbacks = callbacks,
         .session = sessions[0],
         .request = tool,
         .request_length = tool_length},
        {.callbacks = callbacks,
         .session = sessions[1],
         .request = tool,
         .request_length = tool_length},
    };
    cbm_thread_t threads[2];
    bool started[2] = {false, false};
    for (size_t i = 0; setup && i < 2; i++) {
        started[i] = cbm_thread_create(&threads[i], 0, app_request_thread, &requests[i]) == 0;
    }
    bool subscribed = started[0] && started[1] && app_wait_for_subscribers(application, project, 2);
    /* The physical job starts asynchronously once a session subscribes, so a
     * subscriber count of 2 does NOT imply it has started. Cancelling both
     * sessions before that point leaves starts == 0 -- arguably the correct
     * outcome, and the reason this test failed intermittently on Windows while
     * passing everywhere else. Wait for the state the assertions below actually
     * require; `starts` only increments, so this cannot miss the transition. */
    bool job_started = subscribed && app_wait_for_atomic_int(&fake.starts, 1);
    if (job_started) {
        callbacks.session_cancel(callbacks.context, sessions[0]);
    }
    bool one_left = job_started && app_wait_for_subscribers(application, project, 1);
    int cancels_after_first = atomic_load(&fake.cancels);
    if (one_left) {
        callbacks.session_cancel(callbacks.context, sessions[1]);
    }
    for (size_t i = 0; i < 2; i++) {
        if (started[i]) {
            (void)cbm_thread_join(&threads[i]);
        }
        callbacks.session_close(callbacks.context, sessions[i]);
    }
    (void)cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(subscribed);
    ASSERT_TRUE(job_started);
    ASSERT_TRUE(one_left);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(cancels_after_first, 0);
    ASSERT_EQ(atomic_load(&fake.cancels), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_EQ(requests[0].status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(requests[0].response);
    ASSERT_EQ(requests[1].status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(requests[1].response);

    free(requests[0].response);
    free(requests[1].response);
    free(context);
    free(tool);
    free(project);
    (void)cbm_rmdir(root);
    PASS();
}

TEST(daemon_application_disconnect_before_request_callback_is_sticky) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *cancelled_session = app_test_open(&callbacks, 37);
    cbm_daemon_runtime_application_session_t *healthy_session = app_test_open(&callbacks, 38);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-pre-callback-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = application && cancelled_session && healthy_session && root_ok &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    for (size_t i = 0; setup && i < 2; i++) {
        cbm_daemon_runtime_application_session_t *session =
            i == 0 ? cancelled_session : healthy_session;
        setup = app_test_request(&callbacks, session, context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
        response_length = 0;
    }

    if (setup) {
        /* Runtime disconnect may win immediately after it creates the request
         * thread but before that thread enters the application callback. */
        callbacks.session_cancel(callbacks.context, cancelled_session);
    }
    cbm_daemon_runtime_application_status_t cancelled_status =
        setup ? app_test_request(&callbacks, cancelled_session, tool, tool_length, &response,
                                 &response_length)
              : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    uint8_t *cancelled_response = response;
    uint32_t cancelled_response_length = response_length;
    response = NULL;
    response_length = 0;
    int starts_after_cancelled_callback = atomic_load(&fake.starts);

    cbm_daemon_runtime_application_status_t healthy_status =
        setup ? app_test_request(&callbacks, healthy_session, tool, tool_length, &response,
                                 &response_length)
              : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;

    if (cancelled_session) {
        callbacks.session_close(callbacks.context, cancelled_session);
    }
    if (healthy_session) {
        callbacks.session_close(callbacks.context, healthy_session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_TRUE(setup);
    ASSERT_EQ(cancelled_status, CBM_DAEMON_RUNTIME_APPLICATION_REJECTED);
    ASSERT_NULL(cancelled_response);
    ASSERT_EQ(cancelled_response_length, 0);
    ASSERT_EQ(starts_after_cancelled_callback, 0);
    ASSERT_EQ(healthy_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(response && strstr((char *)response, "indexed"));
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.cancels), 0);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(stopped);

    free(cancelled_response);
    free(response);
    free(context);
    free(tool);
    (void)cbm_rmdir(root);
    PASS();
}

/* #1300: a worker that exits cleanly without a response must reach the
 * client as a named failure: said to be a clean exit with no response, with
 * the last phase it reached and the worker log to inspect — not the generic
 * "ended with clean" line. No recovery re-run for a worker that did not
 * crash. */
TEST(daemon_application_clean_exit_without_response_is_named_failure_issue1300) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    fake.responses[0] = APP_FAKE_NO_RESPONSE;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 1300);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-no-response-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = application && session && root_ok &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    setup = setup && app_test_request(&callbacks, session, context, context_length, &response,
                                      &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    response_length = 0;
    cbm_daemon_runtime_application_status_t status =
        setup
            ? app_test_request(&callbacks, session, tool, tool_length, &response, &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    const char *text = response ? (const char *)response : "";
    ASSERT_TRUE(setup);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(strstr(text, "without writing a response") != NULL);
    ASSERT_TRUE(strstr(text, "incremental.purge.progress") != NULL);
    ASSERT_TRUE(strstr(text, "/tmp/cbm-fake-worker.log") != NULL);
    ASSERT_TRUE(strstr(text, "indexed") == NULL);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_TRUE(stopped);

    free(response);
    free(context);
    free(tool);
    (void)cbm_rmdir(root);
    PASS();
}

TEST(daemon_application_request_cancel_preserves_persistent_watch_and_session) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 3021);
    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", fixture.root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    bool encoded = fixture_ready &&
                   app_test_tool_request("index_repository", args, &tool, &tool_length) &&
                   app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                         "{\"jsonrpc\":\"2.0\",\"id\":3021,\"method\":\"ping\"}",
                                         &ping, &ping_length);
    app_request_thread_t request = {
        .callbacks = fixture.callbacks,
        .session = fixture.session,
        .request_token = UINT64_C(8201),
        .request = tool,
        .request_length = tool_length,
        .status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR,
    };
    atomic_init(&request.done, false);
    cbm_thread_t request_thread;
    bool thread_started =
        encoded && cbm_thread_create(&request_thread, 0, app_request_thread, &request) == 0;
    bool subscribed =
        thread_started && app_wait_for_subscribers(fixture.application, fixture.project, 1);
    /* Cancel only after the WORKER exists: subscription precedes worker
     * start, and a cancel that wins that window legally aborts the job with
     * no worker (and no worker-cancel op) ever invoked — that interleaving
     * has its own deterministic test below. From worker start onward, cancel
     * delivery to the worker is guaranteed. */
    bool worker_started = subscribed && app_wait_for_atomic_int_at_least(&fixture.fake.starts, 1);
    if (worker_started) {
        fixture.callbacks.request_cancel(fixture.callbacks.context, fixture.session,
                                         request.request_token);
    }
    bool request_returned = worker_started && app_wait_for_atomic_bool(&request.done, true);
    if (!request_returned) {
        /* Keep cleanup bounded if the RED path fails to detach the request. */
        atomic_store(&fixture.fake.allow_completion, true);
    }
    bool thread_joined = thread_started && cbm_thread_join(&request_thread) == 0;
    int watch_count_after_cancel = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;

    uint8_t *ping_response = NULL;
    uint32_t ping_response_length = 0;
    cbm_daemon_runtime_application_status_t ping_status =
        CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    if (thread_joined && encoded) {
        ping_status =
            app_test_request_tagged(&fixture.callbacks, fixture.session, UINT64_C(8202), ping,
                                    ping_length, &ping_response, &ping_response_length);
    }
    int watch_count_after_ping = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool worker_cancelled = app_wait_for_atomic_int(&fixture.fake.cancels, 1);
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    bool ping_matches = ping_response && strstr((char *)ping_response, "\"id\":3021") != NULL;
    int worker_starts = atomic_load(&fixture.fake.starts);
    int worker_destroys = atomic_load(&fixture.fake.destroys);
    free(request.response);
    free(ping_response);
    free(tool);
    free(ping);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(encoded);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(subscribed);
    ASSERT_TRUE(worker_started);
    ASSERT_FALSE(fixture.fake.background_requests[0]);
    ASSERT_TRUE(request_returned);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(request.response);
    ASSERT_EQ(request.response_length, 0);
    ASSERT_EQ(watch_count_after_cancel, 1);
    ASSERT_EQ(ping_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(ping_matches);
    ASSERT_GT(ping_response_length, 0);
    ASSERT_EQ(watch_count_after_ping, 1);
    ASSERT_TRUE(worker_cancelled);
    ASSERT_EQ(worker_starts, 1);
    ASSERT_EQ(worker_destroys, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

/* Deterministic sibling of the test above: with every job thread parked
 * before its first pre-start cancel check, the cancel WINS the pre-start
 * window by construction — the request must still report CANCELLED with the
 * watch preserved, while the worker is never started and none of its ops
 * are ever invoked. A loaded CI runner produced this interleaving by
 * chance; here it is forced (CI is never a lottery). */
TEST(daemon_application_cancel_before_worker_start_skips_worker) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 3022);
    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", fixture.root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool encoded =
        fixture_ready && app_test_tool_request("index_repository", args, &tool, &tool_length);
    cbm_daemon_application_hold_job_before_start_for_test(true);
    app_request_thread_t request = {
        .callbacks = fixture.callbacks,
        .session = fixture.session,
        .request_token = UINT64_C(8301),
        .request = tool,
        .request_length = tool_length,
        .status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR,
    };
    atomic_init(&request.done, false);
    cbm_thread_t request_thread;
    bool thread_started =
        encoded && cbm_thread_create(&request_thread, 0, app_request_thread, &request) == 0;
    bool subscribed =
        thread_started && app_wait_for_subscribers(fixture.application, fixture.project, 1);
    if (subscribed) {
        fixture.callbacks.request_cancel(fixture.callbacks.context, fixture.session,
                                         request.request_token);
    }
    bool request_returned = subscribed && app_wait_for_atomic_bool(&request.done, true);
    cbm_daemon_application_hold_job_before_start_for_test(false);
    bool thread_joined = thread_started && cbm_thread_join(&request_thread) == 0;
    int watch_count_after_cancel = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    int worker_starts = atomic_load(&fixture.fake.starts);
    int worker_cancels = atomic_load(&fixture.fake.cancels);
    int worker_destroys = atomic_load(&fixture.fake.destroys);
    free(request.response);
    free(tool);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(encoded);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(subscribed);
    ASSERT_TRUE(request_returned);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(request.response);
    ASSERT_EQ(watch_count_after_cancel, 1);
    ASSERT_EQ(worker_starts, 0);
    ASSERT_EQ(worker_cancels, 0);
    ASSERT_EQ(worker_destroys, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_cancel_drops_watch_before_inflight_request_returns) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    bool saved_cache_ok = !had_cache || saved_cache;
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-cancel-watch-root-XXXXXX", cbm_tmpdir());
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-cancel-watch-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok = saved_cache_ok && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = dirs_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    if (project) {
        (void)snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    }
    bool db_ok = project && app_test_create_empty_file(db_path);

    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_test_index_noop, NULL);
    cbm_daemon_application_config_t config = {
        .watcher = watcher,
        .worker_ops = &worker_ops,
    };
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 39);

    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool setup = env_ok && db_ok && store && watcher && application && session &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                                       "{\"jsonrpc\":\"2.0\",\"id\":17,\"method\":\"ping\"}", &ping,
                                       &ping_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    if (setup) {
        setup = app_test_request(&callbacks, session, context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
        response_length = 0;
    }
    if (setup) {
        setup = app_test_request(&callbacks, session, ping, ping_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
        response_length = 0;
    }
    bool watch_registered = setup && cbm_watcher_watch_count(watcher) == 1;

    app_request_thread_t request = {
        .callbacks = callbacks,
        .session = session,
        .request = tool,
        .request_length = tool_length,
        .status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR,
    };
    atomic_init(&request.done, false);
    cbm_thread_t request_thread;
    bool thread_started = watch_registered &&
                          cbm_thread_create(&request_thread, 0, app_request_thread, &request) == 0;
    bool worker_started = thread_started && app_wait_for_atomic_int(&fake.starts, 1);
    if (thread_started) {
        /* Runtime close is intentionally delayed until the in-flight request
         * returns; cancel is the disconnect ownership boundary. */
        callbacks.session_cancel(callbacks.context, session);
    }
    int watch_count_at_cancel = cbm_watcher_watch_count(watcher);
    bool thread_joined = thread_started && cbm_thread_join(&request_thread) == 0;
    int watch_count_after_request = cbm_watcher_watch_count(watcher);
    bool response_cancelled = request.status == CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED &&
                              request.response == NULL && request.response_length == 0;

    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    free(request.response);
    free(context);
    free(ping);
    free(tool);
    free(project);
    (void)cbm_unlink(db_path);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(watch_registered);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(watch_count_at_cancel, 0);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(watch_count_after_request, 0);
    ASSERT_TRUE(response_cancelled);
    ASSERT_EQ(atomic_load(&fake.cancels), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_stale_watcher_callback_is_rejected_at_job_admission) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 40);
    app_watcher_index_thread_t request = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = true,
        .result = -1,
    };
    atomic_init(&request.ready, false);
    atomic_init(&request.proceed, false);
    atomic_init(&request.done, false);
    cbm_thread_t thread;
    bool thread_started =
        fixture_ready && cbm_thread_create(&thread, 0, app_watcher_index_thread, &request) == 0;
    bool paused_before_subscribe = thread_started && app_wait_for_atomic_bool(&request.ready, true);

    if (thread_started) {
        /* Models a watcher callback selected before unwatch but scheduled
         * after the last owning session crosses its cancel boundary. */
        fixture.callbacks.session_cancel(fixture.callbacks.context, fixture.session);
    }
    int watches_after_cancel = cbm_watcher_watch_count(fixture.watcher);
    atomic_store(&request.proceed, true);
    /* On unfixed code the stale callback starts a worker. Let that RED path
     * finish instead of hanging the suite; the zero-start assertion remains
     * the reproduction oracle. */
    atomic_store(&fixture.fake.allow_completion, true);
    bool request_done = thread_started && app_wait_for_atomic_bool(&request.done, true);
    bool thread_joined = request_done && cbm_thread_join(&thread) == 0;
    int worker_starts = atomic_load(&fixture.fake.starts);
    size_t active_jobs = cbm_daemon_application_active_jobs(fixture.application);
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(paused_before_subscribe);
    ASSERT_EQ(watches_after_cancel, 0);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.result, 1);
    ASSERT_EQ(worker_starts, 0);
    ASSERT_EQ(active_jobs, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_final_cancel_drains_admitted_watcher_job) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 41);
    app_watcher_index_thread_t request = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&request.ready, false);
    atomic_init(&request.proceed, true);
    atomic_init(&request.done, false);
    cbm_thread_t thread;
    bool thread_started =
        fixture_ready && cbm_thread_create(&thread, 0, app_watcher_index_thread, &request) == 0;
    bool worker_started = thread_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    bool job_active =
        worker_started && cbm_daemon_application_active_jobs(fixture.application) == 1;

    if (thread_started) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, fixture.session);
    }
    int watches_after_cancel = cbm_watcher_watch_count(fixture.watcher);
    bool cancelled_by_final_session =
        thread_started && app_wait_for_atomic_int(&fixture.fake.cancels, 1);
    if (!cancelled_by_final_session) {
        /* RED cleanup: prior behavior leaves this watcher-owned worker alive
         * while another daemon client could keep the process running. */
        atomic_store(&fixture.fake.allow_completion, true);
    }
    bool request_done = thread_started && app_wait_for_atomic_bool(&request.done, true);
    bool thread_joined = request_done && cbm_thread_join(&thread) == 0;
    size_t active_jobs_after_join = cbm_daemon_application_active_jobs(fixture.application);
    int worker_cancels = atomic_load(&fixture.fake.cancels);
    int worker_destroys = atomic_load(&fixture.fake.destroys);
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_TRUE(fixture.fake.background_requests[0]);
    ASSERT_TRUE(job_active);
    ASSERT_EQ(watches_after_cancel, 0);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.result, 1);
    ASSERT_EQ(active_jobs_after_join, 0);
    ASSERT_TRUE(cancelled_by_final_session);
    ASSERT_EQ(worker_cancels, 1);
    ASSERT_EQ(worker_destroys, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_watcher_job_follows_exact_live_watch_owners) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 42);
    cbm_daemon_runtime_application_session_t *second =
        fixture_ready ? app_test_open(&fixture.callbacks, 43) : NULL;
    /* This unrelated live session keeps the daemon generation alive after
     * both matching watch owners disconnect. The watcher job must still be
     * cancelled when its own final owner disappears. */
    cbm_daemon_runtime_application_session_t *unrelated =
        fixture_ready ? app_test_open(&fixture.callbacks, 44) : NULL;

    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded =
        fixture_ready && second && unrelated &&
        app_test_context_request(fixture.root, fixture.root, &context, &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"id\":20,\"method\":\"ping\"}", &ping,
                              &ping_length);
    bool second_watching =
        encoded && app_test_request(&fixture.callbacks, second, context, context_length, &response,
                                    &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    response_length = 0;
    second_watching = second_watching &&
                      app_test_request(&fixture.callbacks, second, ping, ping_length, &response,
                                       &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                      cbm_watcher_watch_count(fixture.watcher) == 1;
    free(response);
    response = NULL;

    app_watcher_index_thread_t request = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&request.ready, false);
    atomic_init(&request.proceed, true);
    atomic_init(&request.done, false);
    cbm_thread_t thread;
    bool thread_started =
        second_watching && cbm_thread_create(&thread, 0, app_watcher_index_thread, &request) == 0;
    bool worker_started = thread_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    size_t initial_subscribers =
        worker_started
            ? cbm_daemon_application_job_subscribers(fixture.application, fixture.project)
            : 0;

    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watches_after_first = cbm_watcher_watch_count(fixture.watcher);
    size_t subscribers_after_first =
        cbm_daemon_application_job_subscribers(fixture.application, fixture.project);
    int cancels_after_first = atomic_load(&fixture.fake.cancels);

    if (second) {
        fixture.callbacks.session_close(fixture.callbacks.context, second);
        second = NULL;
    }
    int watches_after_second = cbm_watcher_watch_count(fixture.watcher);
    size_t subscribers_after_second =
        cbm_daemon_application_job_subscribers(fixture.application, fixture.project);
    bool cancelled_without_final_session =
        thread_started && app_wait_for_atomic_int(&fixture.fake.cancels, 1);
    if (!cancelled_without_final_session) {
        /* RED cleanup: the old anonymous watcher subscription keeps the job
         * alive here, so let it finish without leaking the test thread. */
        atomic_store(&fixture.fake.allow_completion, true);
    }
    bool request_done = thread_started && app_wait_for_atomic_bool(&request.done, true);
    bool thread_joined = request_done && cbm_thread_join(&thread) == 0;

    if (unrelated) {
        fixture.callbacks.session_close(fixture.callbacks.context, unrelated);
        unrelated = NULL;
    }
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    free(context);
    free(ping);
    free(response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(second_watching);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(initial_subscribers, 2);
    ASSERT_EQ(watches_after_first, 1);
    ASSERT_EQ(subscribers_after_first, 1);
    ASSERT_EQ(cancels_after_first, 0);
    ASSERT_EQ(watches_after_second, 0);
    ASSERT_EQ(subscribers_after_second, 0);
    ASSERT_TRUE(cancelled_without_final_session);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.result, 1);
    ASSERT_EQ(atomic_load(&fixture.fake.destroys), 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

typedef struct {
    const char *db_path;
    int attempts;
    bool busy;
} app_reconnect_index_t;

static int app_reconnect_index(const char *project, const char *root, void *opaque) {
    app_reconnect_index_t *index = opaque;
    index->attempts++;
    if (index->busy) {
        index->busy = false;
        return 1;
    }
    cbm_pipeline_t *pipeline = cbm_pipeline_new(root, index->db_path, CBM_MODE_FAST);
    int result = pipeline && cbm_pipeline_set_project_name(pipeline, project)
                     ? cbm_pipeline_run(pipeline)
                     : -1;
    cbm_pipeline_free(pipeline);
    return result;
}

static bool app_reconnect_has_symbol(const cbm_daemon_runtime_application_callbacks_t *callbacks,
                                     cbm_daemon_runtime_application_session_t *session,
                                     const char *expected, const char *absent) {
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool found = app_test_tool_request(
                     "search_graph",
                     "{\"name_pattern\":\"^(before_edit|after_edit|local_edit|recovered_edit)$\","
                     "\"format\":\"json\"}",
                     &request, &request_length) &&
                 app_test_request(callbacks, session, request, request_length, &response,
                                  &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                 response && strstr((char *)response, expected) &&
                 !strstr((char *)response, absent);
    free(request);
    free(response);
    return found;
}

TEST(daemon_application_reconnect_catches_missed_git_commit) {
    char *cache = cbm_strdup(th_mktempdir("cbm_reconnect_cache"));
    char *root = cbm_strdup(th_mktempdir("cbm_reconnect_root"));
    char *other = cbm_strdup(th_mktempdir("cbm_reconnect_other"));
    ASSERT_NOT_NULL(cache);
    ASSERT_NOT_NULL(root);
    ASSERT_NOT_NULL(other);
    const char *old_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    ASSERT_EQ(cbm_setenv("CBM_CACHE_DIR", cache, 1), 0);

    char file[APP_TEST_PATH_CAP];
    snprintf(file, sizeof(file), "%s/example.py", root);
    ASSERT_EQ(app_test_git(root, "init", "-q", NULL), 0);
    ASSERT_EQ(app_test_git(root, "config", "user.name", "Test"), 0);
    ASSERT_EQ(app_test_git(root, "config", "user.email", "test@example.com"), 0);
    ASSERT_EQ(app_test_git(root, "config", "commit.gpgsign", "false"), 0);
    ASSERT_EQ(th_write_file(file, "def before_edit(): return 1\n"), 0);
    ASSERT_EQ(app_test_git(root, "add", "--", "example.py"), 0);
    ASSERT_EQ(app_test_git(root, "commit", "-qm", "initial"), 0);

    char canonical_root[CBM_SZ_4K];
    ASSERT_TRUE(cbm_canonical_path(root, canonical_root, sizeof(canonical_root)));
    char *project = cbm_project_name_from_path(canonical_root);
    ASSERT_NOT_NULL(project);
    char db_path[APP_TEST_PATH_CAP];
    snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    app_reconnect_index_t index = {.db_path = db_path};
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_reconnect_index, &index);
    cbm_daemon_application_config_t config = {.watcher = watcher};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    const int64_t poll_ns = INT64_C(5000000000);
    cbm_watcher_test_set_clock_ns(poll_ns);

    cbm_daemon_runtime_application_session_t *keeper = app_test_open(&callbacks, 1);
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, keeper, other, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 2);
    ASSERT_EQ(app_reconnect_index(project, canonical_root, &index), 0);
    index.attempts = 0;
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, session, root, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));
    int matching_baseline = cbm_watcher_poll_once(watcher);
    cbm_watcher_test_set_clock_ns(2 * poll_ns);
    int matching_poll = cbm_watcher_poll_once(watcher);
    int matching_attempts = index.attempts;

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    char *status = app_test_index_status(&callbacks, keeper, project);
    bool unwatched =
        app_test_response_has(status, "watched", "false") && cbm_watcher_watch_count(watcher) == 0;
    free(status);
    ASSERT_EQ(th_write_file(file, "def after_edit(): return 1\n"), 0);
    ASSERT_EQ(app_test_git(root, "commit", "-qam", "rename"), 0);

    session = app_test_open(&callbacks, 3);
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, session, root, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));
    index.busy = true;
    int catchup[3];
    bool symbols[3];
    for (int i = 0; i < 3; i++) {
        cbm_watcher_test_set_clock_ns((3 + i) * poll_ns);
        catchup[i] = cbm_watcher_poll_once(watcher);
        symbols[i] =
            app_reconnect_has_symbol(&callbacks, session, i == 0 ? "before_edit" : "after_edit",
                                     i == 0 ? "after_edit" : "before_edit");
    }
    int catchup_attempts = index.attempts;

    /* Re-register with a matching commit and an already-dirty worktree. */
    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    ASSERT_EQ(th_write_file(file, "def local_edit(): return 1\n"), 0);
    session = app_test_open(&callbacks, 4);
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, session, root, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));
    cbm_watcher_test_set_clock_ns(6 * poll_ns);
    int dirty_baseline = cbm_watcher_poll_once(watcher);
    cbm_watcher_test_set_clock_ns(7 * poll_ns);
    int dirty_poll = cbm_watcher_poll_once(watcher);
    bool dirty_visible = app_reconnect_has_symbol(&callbacks, session, "local_edit", "after_edit");

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    ASSERT_EQ(th_write_file(file, "def recovered_edit(): return 1\n"), 0);
    ASSERT_EQ(app_test_git(root, "commit", "-qam", "rename again"), 0);
    session = app_test_open(&callbacks, 5);
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, session, root, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));

    /* A failed initial metadata read must not adopt HEAD permanently. */
    sqlite3 *writer = NULL;
    ASSERT_EQ(sqlite3_open(db_path, &writer), SQLITE_OK);
    ASSERT_EQ(
        sqlite3_exec(writer, "PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE;", NULL, NULL, NULL),
        SQLITE_OK);
    cbm_watcher_test_set_clock_ns(8 * poll_ns);
    int locked_poll = cbm_watcher_poll_once(watcher);
    ASSERT_EQ(sqlite3_exec(writer, "COMMIT;", NULL, NULL, NULL), SQLITE_OK);
    ASSERT_EQ(sqlite3_close(writer), SQLITE_OK);
    cbm_watcher_test_set_clock_ns(9 * poll_ns);
    int recovered_poll = cbm_watcher_poll_once(watcher);
    bool recovered_visible =
        app_reconnect_has_symbol(&callbacks, session, "recovered_edit", "local_edit");

    callbacks.session_cancel(callbacks.context, session);
    callbacks.session_close(callbacks.context, session);
    callbacks.session_cancel(callbacks.context, keeper);
    callbacks.session_close(callbacks.context, keeper);
    cbm_watcher_test_set_clock_ns(0);
    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);
    free(project);
    th_cleanup(cache);
    th_cleanup(root);
    th_cleanup(other);
    free(cache);
    free(root);
    free(other);

    ASSERT_EQ(matching_baseline, 0);
    ASSERT_EQ(matching_poll, 0);
    ASSERT_EQ(matching_attempts, 0);
    ASSERT_TRUE(unwatched);
    ASSERT_EQ(catchup[0], 0);
    ASSERT_EQ(catchup[1], 1);
    ASSERT_EQ(catchup[2], 0);
    ASSERT_EQ(catchup_attempts, 2);
    ASSERT_TRUE(symbols[0] && symbols[1] && symbols[2]);
    ASSERT_EQ(dirty_baseline, 0);
    ASSERT_EQ(dirty_poll, 1);
    ASSERT_TRUE(dirty_visible);
    ASSERT_EQ(locked_poll, 0);
    ASSERT_EQ(recovered_poll, 1);
    ASSERT_TRUE(recovered_visible);
    PASS();
}

/* A commit that changes no file, made while no session watched the project: the
 * next session finds the index at the old commit and refreshes it without a
 * rebuild; the session after it finds nothing to do. */
TEST(daemon_application_reconnect_refreshes_an_empty_commit_once) {
    char *cache = cbm_strdup(th_mktempdir("cbm_empty_commit_cache"));
    char *root = cbm_strdup(th_mktempdir("cbm_empty_commit_root"));
    char *other = cbm_strdup(th_mktempdir("cbm_empty_commit_other"));
    ASSERT_NOT_NULL(cache);
    ASSERT_NOT_NULL(root);
    ASSERT_NOT_NULL(other);
    const char *old_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    ASSERT_EQ(cbm_setenv("CBM_CACHE_DIR", cache, 1), 0);
    char file[APP_TEST_PATH_CAP];
    snprintf(file, sizeof(file), "%s/example.py", root);
    ASSERT_EQ(app_test_git(root, "init", "-q", NULL), 0);
    ASSERT_EQ(app_test_git(root, "config", "user.name", "Test"), 0);
    ASSERT_EQ(app_test_git(root, "config", "user.email", "test@example.com"), 0);
    ASSERT_EQ(app_test_git(root, "config", "commit.gpgsign", "false"), 0);
    ASSERT_EQ(th_write_file(file, "def before_edit(): return 1\n"), 0);
    ASSERT_EQ(app_test_git(root, "add", "--", "example.py"), 0);
    ASSERT_EQ(app_test_git(root, "commit", "-qm", "initial"), 0);
    char canonical_root[CBM_SZ_4K];
    ASSERT_TRUE(cbm_canonical_path(root, canonical_root, sizeof(canonical_root)));
    char *project = cbm_project_name_from_path(canonical_root);
    ASSERT_NOT_NULL(project);
    char db_path[APP_TEST_PATH_CAP];
    snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
    app_reconnect_index_t index = {.db_path = db_path};
    cbm_store_t *store = cbm_store_open_memory();
    cbm_watcher_t *watcher = cbm_watcher_new(store, app_reconnect_index, &index);
    cbm_daemon_application_config_t config = {.watcher = watcher};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *keeper = app_test_open(&callbacks, 1);
    ASSERT_TRUE(app_test_initialize_profile(&callbacks, keeper, other, CBM_MCP_TOOL_PROFILE_ALL,
                                            NULL, NULL));
    ASSERT_EQ(app_reconnect_index(project, canonical_root, &index), 0);
    ASSERT_EQ(app_test_git(root, "commit", "--allow-empty", "-qmempty"), 0);
    index.attempts = 0;

    const int64_t poll_ns = INT64_C(5000000000);
    int attempts[2];
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    for (int i = 0; i < 2; i++) {
        cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 2 + i);
        ASSERT_TRUE(app_test_initialize_profile(&callbacks, session, root, CBM_MCP_TOOL_PROFILE_ALL,
                                                NULL, NULL));
        for (int poll = 0; poll < 3; poll++) {
            cbm_watcher_test_set_clock_ns((1 + 3 * i + poll) * poll_ns);
            (void)cbm_watcher_poll_once(watcher);
        }
        attempts[i] = index.attempts;
        if (i == 0) {
            route = cbm_pipeline_incremental_test_last_route();
        }
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }

    callbacks.session_cancel(callbacks.context, keeper);
    callbacks.session_close(callbacks.context, keeper);
    cbm_watcher_test_set_clock_ns(0);
    cbm_daemon_application_free(application);
    cbm_watcher_stop(watcher);
    cbm_watcher_free(watcher);
    cbm_store_close(store);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);
    free(project);
    th_cleanup(cache);
    th_cleanup(root);
    th_cleanup(other);
    free(cache);
    free(root);
    free(other);
    ASSERT_EQ(attempts[0], 1);
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_NOOP);
    ASSERT_EQ(attempts[1], 1);
    PASS();
}

TEST(daemon_application_permanent_watch_survives_disconnect_and_indexes_without_session) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 47);

    if (fixture_ready) {
        cbm_daemon_application_set_permanent(fixture.application, true);
    }

    int watch_before_disconnect =
        fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    if (fixture.session) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, fixture.session);
    }

    int watch_after_cancel =
        fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }

    int watch_after_close =
        fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    /*
     * No client session remains at this point. A permanent daemon-owned
     * physical watch must nevertheless be allowed to launch its background
     * indexing job.
     */
    app_watcher_index_thread_t request = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&request.ready, false);
    atomic_init(&request.proceed, true);
    atomic_init(&request.done, false);

    cbm_thread_t thread;
    bool thread_started =
        fixture_ready &&
        watch_after_close == 1 &&
        cbm_thread_create(&thread, 0, app_watcher_index_thread, &request) == 0;

    bool worker_started =
        thread_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);

    int watch_during_job =
        fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    /*
     * The fake worker deliberately waits until the test releases it.
     * Let the daemon-owned watcher job finish normally.
     */
    if (worker_started) {
        atomic_store(&fixture.fake.allow_completion, true);
    }

    bool request_done =
        thread_started && app_wait_for_atomic_bool(&request.done, true);

    bool thread_joined =
        request_done && cbm_thread_join(&thread) == 0;

    int watch_after_job =
        fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    int destroys_before_cleanup =
        fixture_ready ? atomic_load(&fixture.fake.destroys) : -1;

    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_EQ(watch_before_disconnect, 1);

    /* Permanent mode: disconnect must not unwatch the project. */
    ASSERT_EQ(watch_after_cancel, 1);
    ASSERT_EQ(watch_after_close, 1);

    /* No session exists, yet the watcher still owns background indexing. */
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(watch_during_job, 1);

    ASSERT_TRUE(request_done);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.result, 0);
    ASSERT_EQ(destroys_before_cleanup, 1);

    /* Completing the background job must not consume the persistent watch. */
    ASSERT_EQ(watch_after_job, 1);

    ASSERT_TRUE(cleaned);
    PASS();
}

/* A permanent daemon keeps a project watched after its last session closes.
 * delete_project from another session or the CLI removes the project's DB but
 * owns no watch, so the watch itself must notice: a later change must end the
 * orphaned watch, never re-create the deleted index. */
TEST(daemon_application_permanent_watch_ends_when_project_db_is_deleted) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 48);
    if (fixture_ready) {
        cbm_daemon_application_set_permanent(fixture.application, true);
        /* Should a job be admitted, it completes at once: the verdict is
         * read from the start counter, never from a timeout. */
        atomic_store(&fixture.fake.allow_completion, true);
    }
    if (fixture.session) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, fixture.session);
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watch_after_close = fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool db_removed = fixture_ready && cbm_unlink(fixture.db_path) == 0;
    int result = db_removed ? cbm_daemon_application_watcher_index(fixture.project, fixture.root,
                                                                   fixture.application)
                            : -2;
    int starts = fixture_ready ? atomic_load(&fixture.fake.starts) : -1;
    int watch_after_index = fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_EQ(watch_after_close, 1);
    ASSERT_TRUE(db_removed);
    /* A harmless skip: nothing admitted, the deleted index stays deleted. */
    ASSERT_EQ(result, 1);
    ASSERT_EQ(starts, 0);
    /* The orphaned physical watch is torn down. */
    ASSERT_EQ(watch_after_index, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

/* The second watcher callback either joins the running job (its retained
 * ownership is the job's second subscriber) or returns. Both states latch, so
 * whichever happens decides the wait; the deadline only catches "neither". */
static bool app_wait_for_watcher_join_or_return(cbm_daemon_application_t *application,
                                                const char *project, atomic_bool *returned) {
    uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (cbm_now_ms() < deadline) {
        if (cbm_daemon_application_job_subscribers(application, project) == 2 ||
            atomic_load(returned)) {
            return true;
        }
        cbm_usleep(1000);
    }
    return false;
}

/* A full reindex unlinks the project's DB while it rebuilds it, so a missing
 * DB alone does not mean the project was deleted. While the permanent watch's
 * own job runs, a second change in its root must join that job and keep the
 * watch; once the job ends, both callbacks hand their ownership back. */
TEST(daemon_application_permanent_watch_kept_while_its_reindex_runs) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 49);
    if (fixture_ready) {
        cbm_daemon_application_set_permanent(fixture.application, true);
    }
    if (fixture.session) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, fixture.session);
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watch_after_close = fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    app_watcher_index_thread_t first = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&first.ready, false);
    atomic_init(&first.proceed, true);
    atomic_init(&first.done, false);
    app_watcher_index_thread_t second = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&second.ready, false);
    atomic_init(&second.proceed, true);
    atomic_init(&second.done, false);

    /* The fake worker keeps the first job running until allow_completion. */
    cbm_thread_t first_thread;
    bool first_started = fixture_ready && watch_after_close == 1 &&
                         cbm_thread_create(&first_thread, 0, app_watcher_index_thread, &first) == 0;
    bool job_running = first_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    bool db_removed = job_running && cbm_unlink(fixture.db_path) == 0;
    cbm_thread_t second_thread;
    bool second_started =
        db_removed && cbm_thread_create(&second_thread, 0, app_watcher_index_thread, &second) == 0;
    bool settled = second_started && app_wait_for_watcher_join_or_return(
                                         fixture.application, fixture.project, &second.done);
    size_t subscribers_while_running =
        fixture_ready ? cbm_daemon_application_job_subscribers(fixture.application, fixture.project)
                      : 0;
    bool second_returned_while_running = atomic_load(&second.done);
    int watch_while_running = fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;

    if (fixture_ready) {
        atomic_store(&fixture.fake.allow_completion, true);
    }
    bool first_joined = first_started && app_wait_for_atomic_bool(&first.done, true) &&
                        cbm_thread_join(&first_thread) == 0;
    bool second_joined = second_started && app_wait_for_atomic_bool(&second.done, true) &&
                         cbm_thread_join(&second_thread) == 0;
    int starts = fixture_ready ? atomic_load(&fixture.fake.starts) : -1;
    size_t subscribers_after =
        fixture_ready ? cbm_daemon_application_job_subscribers(fixture.application, fixture.project)
                      : SIZE_MAX;
    int watch_after = fixture_ready ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_EQ(watch_after_close, 1);
    ASSERT_TRUE(job_running);
    ASSERT_TRUE(db_removed);
    ASSERT_TRUE(settled);
    /* The second change joined the running job instead of ending the watch. */
    ASSERT_EQ(subscribers_while_running, 2);
    ASSERT_FALSE(second_returned_while_running);
    ASSERT_EQ(watch_while_running, 1);
    ASSERT_TRUE(first_joined);
    ASSERT_TRUE(second_joined);
    ASSERT_EQ(first.result, 0);
    ASSERT_EQ(second.result, 0);
    ASSERT_EQ(starts, 1);
    /* Each callback released the ownership it retained at admission. */
    ASSERT_EQ(subscribers_after, 0);
    ASSERT_EQ(watch_after, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_late_watcher_session_owns_active_watcher_job) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init(&fixture, 45);
    cbm_daemon_runtime_application_session_t *unrelated =
        fixture_ready ? app_test_open(&fixture.callbacks, 46) : NULL;
    app_watcher_index_thread_t request = {
        .application = fixture.application,
        .project = fixture.project,
        .root = fixture.root,
        .pause_before_subscribe = false,
        .result = -1,
    };
    atomic_init(&request.ready, false);
    atomic_init(&request.proceed, true);
    atomic_init(&request.done, false);
    cbm_thread_t thread;
    bool thread_started = fixture_ready && unrelated &&
                          cbm_thread_create(&thread, 0, app_watcher_index_thread, &request) == 0;
    bool worker_started = thread_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    size_t initial_subscribers =
        worker_started
            ? cbm_daemon_application_job_subscribers(fixture.application, fixture.project)
            : 0;

    cbm_daemon_runtime_application_session_t *late =
        worker_started ? app_test_open(&fixture.callbacks, 47) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded =
        late && app_test_context_request(fixture.root, fixture.root, &context, &context_length) &&
        app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP,
                              "{\"jsonrpc\":\"2.0\",\"id\":47,\"method\":\"ping\"}", &ping,
                              &ping_length);
    bool late_watching =
        encoded && app_test_request(&fixture.callbacks, late, context, context_length, &response,
                                    &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(response);
    response = NULL;
    response_length = 0;
    late_watching = late_watching &&
                    app_test_request(&fixture.callbacks, late, ping, ping_length, &response,
                                     &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                    cbm_watcher_watch_count(fixture.watcher) == 1;
    free(response);
    response = NULL;
    size_t subscribers_with_late =
        late_watching ? cbm_daemon_application_job_subscribers(fixture.application, fixture.project)
                      : 0;

    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    size_t subscribers_after_initial =
        cbm_daemon_application_job_subscribers(fixture.application, fixture.project);
    int cancels_after_initial = atomic_load(&fixture.fake.cancels);
    if (late) {
        fixture.callbacks.session_close(fixture.callbacks.context, late);
        late = NULL;
    }
    bool cancelled_after_late = app_wait_for_atomic_int(&fixture.fake.cancels, 1);
    if (!cancelled_after_late) {
        atomic_store(&fixture.fake.allow_completion, true);
    }
    bool request_done = app_wait_for_atomic_bool(&request.done, true);
    bool thread_joined = request_done && cbm_thread_join(&thread) == 0;
    if (unrelated) {
        fixture.callbacks.session_close(fixture.callbacks.context, unrelated);
        unrelated = NULL;
    }
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    free(context);
    free(ping);
    free(response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(initial_subscribers, 1);
    ASSERT_TRUE(late_watching);
    ASSERT_EQ(subscribers_with_late, 2);
    ASSERT_EQ(subscribers_after_initial, 1);
    ASSERT_EQ(cancels_after_initial, 0);
    ASSERT_TRUE(cancelled_after_late);
    ASSERT_TRUE(thread_joined);
    ASSERT_EQ(request.result, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

/* A staged index snapshots the current DB before it publishes a replacement.
 * Any ADR write accepted during that lifetime can therefore be silently lost
 * (and can make replacement fail on Windows). The daemon job must keep the
 * project reserved against mutations until the physical worker is terminal. */
static bool app_test_mcp_index_request(const char *root, const char *name, const char *extra_args,
                                       uint8_t **request_out, uint32_t *request_length_out) {
    char message[APP_TEST_PATH_CAP + 256];
    (void)snprintf(message, sizeof(message),
                   "{\"jsonrpc\":\"2.0\",\"id\":9300,\"method\":\"tools/call\","
                   "\"params\":{\"name\":\"index_repository\",\"arguments\":{"
                   "\"repo_path\":\"%s\",\"name\":\"%s\"%s}}}",
                   root, name, extra_args ? extra_args : "");
    return app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP, message, request_out,
                                 request_length_out);
}

static bool app_test_explicit_index_with_options(
    cbm_daemon_runtime_application_callbacks_t *callbacks,
    cbm_daemon_runtime_application_session_t *session, const char *root, const char *name,
    const char *extra_args) {
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded = app_test_mcp_index_request(root, name, extra_args, &request, &request_length);
    cbm_daemon_runtime_application_status_t status =
        encoded ? app_test_request(callbacks, session, request, request_length, &response,
                                   &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool indexed = status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
                   strstr((char *)response, "indexed") != NULL;
    free(request);
    free(response);
    return indexed;
}

static bool app_test_explicit_index(cbm_daemon_runtime_application_callbacks_t *callbacks,
                                    cbm_daemon_runtime_application_session_t *session,
                                    const char *root, const char *name) {
    return app_test_explicit_index_with_options(callbacks, session, root, name, NULL);
}

TEST(daemon_application_watch_roots_match_windows_separators_only) {
    ASSERT_TRUE(
        cbm_daemon_application_watch_roots_equal_for_test("C:\\repos\\cbm", "C:/repos/cbm", true));
    ASSERT_TRUE(cbm_daemon_application_watch_roots_equal_for_test("\\\\server\\share\\cbm",
                                                                  "//server/share/cbm", true));
    ASSERT_FALSE(
        cbm_daemon_application_watch_roots_equal_for_test("C:\\repos\\cbm", "C:/repos/cbm2", true));
    ASSERT_FALSE(cbm_daemon_application_watch_roots_equal_for_test("C:\\repos\\cbm",
                                                                   "C:/repos/cbm/sub", true));
    ASSERT_FALSE(
        cbm_daemon_application_watch_roots_equal_for_test("/repos/a\\b", "/repos/a/b", false));
    ASSERT_TRUE(
        cbm_daemon_application_watch_roots_equal_for_test("/repos/a\\b", "/repos/a\\b", false));
    PASS();
}

/* A held async worker completes after the global switch changes. No subsequent
 * request may hide target-only cleanup by refreshing the session root. */
TEST(daemon_application_async_completion_disables_all_watches) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9320, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-disable-async-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/disable-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    atomic_store(&fixture.fake.allow_completion, true);
    bool indexed = db_ready && app_test_explicit_index(&fixture.callbacks, fixture.session, target,
                                                       "disable-target");
    int watches_before = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    atomic_store(&fixture.fake.allow_completion, false);
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded =
        indexed && app_test_mcp_index_request(target, "disable-target", ",\"async\":true", &request,
                                              &request_length);
    cbm_daemon_runtime_application_status_t status =
        encoded ? app_test_request(&fixture.callbacks, fixture.session, request, request_length,
                                   &response, &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool started = status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
                   strstr((char *)response, "\"async\":true") &&
                   app_wait_for_atomic_int(&fixture.fake.starts, 2);
    bool disabled = started && cbm_config_set(fixture.config, CBM_CONFIG_AUTO_WATCH, "false") == 0;
    atomic_store(&fixture.fake.allow_completion, true);
    bool drained = started && app_wait_for_active_jobs(fixture.application, 0);
    int watches_after = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    free(request);
    free(response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(indexed);
    ASSERT_EQ(watches_before, 2);
    ASSERT_TRUE(started);
    ASSERT_TRUE(disabled);
    ASSERT_TRUE(drained);
    ASSERT_EQ(watches_after, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

/* The callback can be the first observer of a config change, without a
 * client request. It must drain every target before admitting refresh work. */
TEST(daemon_application_watcher_callback_disables_all_watches) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9322, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-disable-callback-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/callback-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    atomic_store(&fixture.fake.allow_completion, true);
    bool indexed = db_ready && app_test_explicit_index(&fixture.callbacks, fixture.session, target,
                                                       "callback-target");
    int watches_before = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool disabled = indexed && cbm_config_set(fixture.config, CBM_CONFIG_AUTO_WATCH, "false") == 0;
    int refreshed = disabled ? cbm_daemon_application_watcher_index("callback-target", target,
                                                                    fixture.application)
                             : -1;
    int watches_after = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    int starts = atomic_load(&fixture.fake.starts);
    bool cleaned = app_watch_race_fixture_finish(&fixture);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(indexed);
    ASSERT_EQ(watches_before, 2);
    ASSERT_TRUE(disabled);
    ASSERT_EQ(refreshed, 1);
    ASSERT_EQ(watches_after, 0);
    ASSERT_EQ(starts, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

static int app_watch_preserves_doc_candidates(int explicit_value) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9321, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-watch-options-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/options-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    /* The opposite global setting must be replaced, not duplicated in JSON. */
    bool configured = db_ready && cbm_config_set(fixture.config, CBM_CONFIG_DOC_CANDIDATES,
                                                 explicit_value < 0 ? "auto"
                                                 : explicit_value   ? "false"
                                                                    : "true") == 0;
    atomic_store(&fixture.fake.allow_completion, true);
    bool indexed =
        configured &&
        app_test_explicit_index_with_options(
            &fixture.callbacks, fixture.session, target, "options-target",
            explicit_value < 0 ? ",\"mode\":\"fast\",\"persistence\":true"
            : explicit_value   ? ",\"mode\":\"fast\",\"persistence\":true,\"doc_candidates\":true"
                             : ",\"mode\":\"fast\",\"persistence\":true,\"doc_candidates\":false");
    bool default_updated =
        explicit_value >= 0 ||
        (indexed && cbm_config_set(fixture.config, CBM_CONFIG_DOC_CANDIDATES, "true") == 0);
    int refreshed =
        indexed && default_updated
            ? cbm_daemon_application_watcher_index("options-target", target, fixture.application)
            : -1;
    const char *args = fixture.fake.args_json[1];
    yyjson_doc *doc = refreshed == 0 ? yyjson_read(args, strlen(args), 0) : NULL;
    yyjson_val *root = doc ? yyjson_doc_get_root(doc) : NULL;
    yyjson_val *choice = yyjson_obj_get(root, "doc_candidates");
    int forwarded = !choice ? -1 : !yyjson_is_bool(choice) ? -2 : yyjson_get_bool(choice) ? 1 : 0;
    bool mode_preserved = yyjson_equals_str(yyjson_obj_get(root, "mode"), "fast");
    bool persistence_preserved = yyjson_get_bool(yyjson_obj_get(root, "persistence"));
    size_t choices = 0;
    size_t idx, max;
    yyjson_val *key, *value;
    yyjson_obj_foreach(root, idx, max, key, value) {
        if (yyjson_equals_str(key, "doc_candidates")) {
            choices++;
        }
    }
    yyjson_doc_free(doc);
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(configured);
    ASSERT_TRUE(indexed);
    ASSERT_TRUE(default_updated);
    ASSERT_EQ(refreshed, 0);
    ASSERT_TRUE(cleaned);
    ASSERT_TRUE(mode_preserved);
    ASSERT_TRUE(persistence_preserved);
    ASSERT_EQ(choices, 1);
    ASSERT_EQ(forwarded, explicit_value != 0);
    PASS();
}

TEST(daemon_application_watch_refresh_uses_current_doc_candidates_default) {
    return app_watch_preserves_doc_candidates(-1);
}

TEST(daemon_application_watch_refresh_preserves_doc_candidates_true) {
    return app_watch_preserves_doc_candidates(true);
}

TEST(daemon_application_watch_refresh_preserves_doc_candidates_false) {
    return app_watch_preserves_doc_candidates(false);
}

TEST(daemon_application_explicit_index_registers_target_watch_for_live_session) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9301, true);
    char targets[2][APP_TEST_PATH_CAP];
    (void)snprintf(targets[0], sizeof(targets[0]), "%s/cbm-app-explicit-target-a-XXXXXX",
                   fixture.root);
    (void)snprintf(targets[1], sizeof(targets[1]), "%s/cbm-app-explicit-target-b-XXXXXX",
                   fixture.root);
    bool targets_ready = fixture_ready && cbm_mkdtemp(targets[0]) && cbm_mkdtemp(targets[1]);
    char target_dbs[2][APP_TEST_PATH_CAP];
    (void)snprintf(target_dbs[0], sizeof(target_dbs[0]), "%s/custom-target.db", fixture.cache);
    (void)snprintf(target_dbs[1], sizeof(target_dbs[1]), "%s/second-target.db", fixture.cache);
    bool target_dbs_ready = targets_ready && app_test_create_empty_file(target_dbs[0]) &&
                            app_test_create_empty_file(target_dbs[1]);
    cbm_daemon_runtime_application_session_t *second =
        target_dbs_ready ? app_test_open(&fixture.callbacks, 9302) : NULL;
    bool second_ready =
        second && app_test_initialize_profile(&fixture.callbacks, second, fixture.root,
                                              CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    atomic_store(&fixture.fake.allow_completion, true);
    bool first_indexed =
        second_ready && app_test_explicit_index_with_options(
                            &fixture.callbacks, fixture.session, targets[0], "custom-target",
                            ",\"mode\":\"fast\",\"persistence\":true");
    int after_first = cbm_watcher_watch_count(fixture.watcher);
    bool second_indexed =
        first_indexed &&
        app_test_explicit_index(&fixture.callbacks, fixture.session, targets[1], "second-target");
    int after_second = cbm_watcher_watch_count(fixture.watcher);
    bool shared_indexed =
        second_indexed && app_test_explicit_index_with_options(
                              &fixture.callbacks, second, targets[0], "custom-target",
                              ",\"mode\":\"fast\",\"persistence\":true");
    int after_shared = cbm_watcher_watch_count(fixture.watcher);
    app_watcher_index_thread_t watcher_request = {
        .application = fixture.application,
        .project = "custom-target",
        .root = targets[0],
        .result = -1,
    };
    atomic_init(&watcher_request.ready, false);
    atomic_init(&watcher_request.proceed, true);
    atomic_init(&watcher_request.done, false);
    cbm_thread_t watcher_thread;
    bool watcher_thread_started =
        shared_indexed &&
        cbm_thread_create(&watcher_thread, 0, app_watcher_index_thread, &watcher_request) == 0;
    bool watcher_worker_started =
        watcher_thread_started && app_wait_for_atomic_int_at_least(&fixture.fake.starts, 4);
    bool watcher_done =
        watcher_worker_started && app_wait_for_atomic_bool(&watcher_request.done, true);
    bool watcher_thread_joined = watcher_thread_started && cbm_thread_join(&watcher_thread) == 0;
    bool saved_options = watcher_worker_started &&
                         strstr(fixture.fake.args_json[3], "\"mode\":\"fast\"") &&
                         strstr(fixture.fake.args_json[3], "\"persistence\":true");
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int after_first_close = cbm_watcher_watch_count(fixture.watcher);
    if (second) {
        fixture.callbacks.session_close(fixture.callbacks.context, second);
        second = NULL;
    }
    int after_last_close = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (targets_ready) {
        (void)th_rmtree(targets[0]);
        (void)th_rmtree(targets[1]);
    }
    if (targets_ready) {
        (void)cbm_unlink(target_dbs[0]);
        (void)cbm_unlink(target_dbs[1]);
    }

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(targets_ready);
    ASSERT_TRUE(target_dbs_ready);
    ASSERT_TRUE(second_ready);
    ASSERT_TRUE(first_indexed);
    ASSERT_TRUE(second_indexed);
    ASSERT_TRUE(shared_indexed);
    ASSERT_TRUE(watcher_worker_started);
    ASSERT_TRUE(watcher_done);
    ASSERT_TRUE(watcher_thread_joined);
    ASSERT_EQ(watcher_request.result, 0);
    ASSERT_TRUE(saved_options);
    ASSERT_TRUE(strstr(fixture.fake.args_json[0], "custom-target") != NULL);
    ASSERT_EQ(after_first, 2);
    ASSERT_EQ(after_second, 3);
    ASSERT_EQ(after_shared, 3);
    ASSERT_EQ(after_first_close, 2);
    ASSERT_EQ(after_last_close, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_failed_explicit_index_does_not_register_target_watch) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9303, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-explicit-failed-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/failed-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    atomic_store(&fixture.fake.scripted, true);
    for (size_t i = 0; i < APP_FAKE_MAX_ATTEMPTS; i++) {
        fixture.fake.outcomes[i] = CBM_PROC_CRASH;
    }
    bool request_failed = db_ready && !app_test_explicit_index(&fixture.callbacks, fixture.session,
                                                               target, "failed-target");
    int watches_after_failure = cbm_watcher_watch_count(fixture.watcher);
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(request_failed);
    ASSERT_EQ(watches_after_failure, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_auto_watch_false_suppresses_explicit_target_watch) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9304, false);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-explicit-no-watch-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/no-watch-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    atomic_store(&fixture.fake.allow_completion, true);
    bool indexed = db_ready && app_test_explicit_index(&fixture.callbacks, fixture.session, target,
                                                       "no-watch-target");
    int watches_after_index = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watches_after_close = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(indexed);
    ASSERT_EQ(watches_after_index, 0);
    ASSERT_EQ(watches_after_close, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_one_shot_cli_index_does_not_register_target_watch) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9305, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-one-shot-target-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/one-shot-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    char args[APP_TEST_PATH_CAP + 96];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\",\"name\":\"one-shot-target\"}",
                   target);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool encoded = db_ready && app_test_tool_request("index_repository", args, &tool, &tool_length);
    atomic_store(&fixture.fake.allow_completion, true);
    cbm_daemon_runtime_application_status_t status =
        encoded ? app_test_request(&fixture.callbacks, fixture.session, tool, tool_length,
                                   &response, &response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool indexed = status == CBM_DAEMON_RUNTIME_APPLICATION_OK && response &&
                   strstr((char *)response, "indexed") != NULL;
    int watches_after_one_shot = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watches_after_close = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }
    free(tool);
    free(response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(encoded);
    ASSERT_TRUE(indexed);
    ASSERT_EQ(watches_after_one_shot, 1);
    ASSERT_EQ(watches_after_close, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_async_index_interest_survives_cancelled_sync_join) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9306, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-async-interest-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/async-interest.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    uint8_t *async_request = NULL;
    uint32_t async_request_length = 0;
    bool async_encoded =
        db_ready && app_test_mcp_index_request(target, "async-interest", ",\"async\":true",
                                               &async_request, &async_request_length);
    uint8_t *async_response = NULL;
    uint32_t async_response_length = 0;
    cbm_daemon_runtime_application_status_t async_status =
        async_encoded
            ? app_test_request(&fixture.callbacks, fixture.session, async_request,
                               async_request_length, &async_response, &async_response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool worker_started = async_status == CBM_DAEMON_RUNTIME_APPLICATION_OK && async_response &&
                          strstr((char *)async_response, "\"async\":true") != NULL &&
                          app_wait_for_atomic_int(&fixture.fake.starts, 1);

    uint8_t *sync_request = NULL;
    uint32_t sync_request_length = 0;
    bool sync_encoded =
        worker_started && app_test_mcp_index_request(target, "async-interest", NULL, &sync_request,
                                                     &sync_request_length);
    app_request_thread_t sync_call = {
        .callbacks = fixture.callbacks,
        .session = fixture.session,
        .request_token = UINT64_C(9307),
        .request = sync_request,
        .request_length = sync_request_length,
        .status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR,
    };
    atomic_init(&sync_call.done, false);
    cbm_thread_t sync_thread;
    bool sync_thread_started =
        sync_encoded && cbm_thread_create(&sync_thread, 0, app_request_thread, &sync_call) == 0;
    bool sync_joined_job =
        sync_thread_started && app_wait_for_subscribers(fixture.application, "async-interest", 2);
    if (sync_joined_job) {
        fixture.callbacks.request_cancel(fixture.callbacks.context, fixture.session,
                                         sync_call.request_token);
    }
    bool sync_cancelled = sync_joined_job && app_wait_for_atomic_bool(&sync_call.done, true);
    atomic_store(&fixture.fake.allow_completion, true);
    bool sync_thread_joined = sync_thread_started && cbm_thread_join(&sync_thread) == 0;
    bool drained = worker_started && app_wait_for_active_jobs(fixture.application, 0);
    int watches_after_success = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watches_after_close = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }
    free(async_request);
    free(async_response);
    free(sync_request);
    free(sync_call.response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(async_encoded);
    ASSERT_TRUE(worker_started);
    ASSERT_TRUE(sync_encoded);
    ASSERT_TRUE(sync_thread_started);
    ASSERT_TRUE(sync_joined_job);
    ASSERT_TRUE(sync_cancelled);
    ASSERT_EQ(sync_call.status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_TRUE(sync_thread_joined);
    ASSERT_TRUE(drained);
    ASSERT_EQ(watches_after_success, 2);
    ASSERT_EQ(watches_after_close, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_auto_watch_false_removes_existing_secondary_watches) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9308, true);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-toggle-watch-XXXXXX", fixture.root);
    bool target_ready = fixture_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/toggle-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    atomic_store(&fixture.fake.allow_completion, true);
    bool indexed = db_ready && app_test_explicit_index(&fixture.callbacks, fixture.session, target,
                                                       "toggle-target");
    int watches_before_toggle = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    bool disabled =
        fixture.config && cbm_config_set(fixture.config, CBM_CONFIG_AUTO_WATCH, "false") == 0;
    uint8_t *ping = NULL;
    uint32_t ping_length = 0;
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    bool ping_encoded = app_test_text_request(
        CBM_DAEMON_APPLICATION_REQUEST_MCP, "{\"jsonrpc\":\"2.0\",\"id\":9309,\"method\":\"ping\"}",
        &ping, &ping_length);
    cbm_daemon_runtime_application_status_t ping_status =
        disabled && ping_encoded ? app_test_request(&fixture.callbacks, fixture.session, ping,
                                                    ping_length, &response, &response_length)
                                 : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    int watches_after_ping = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }
    free(ping);
    free(response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(indexed);
    ASSERT_EQ(watches_before_toggle, 2);
    ASSERT_TRUE(disabled);
    ASSERT_EQ(ping_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(watches_after_ping, 0);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_async_index_drops_watch_interest_on_requester_disconnect) {
    app_watch_race_fixture_t fixture;
    bool fixture_ready = app_watch_race_fixture_init_mcp(&fixture, 9310, true);
    cbm_daemon_runtime_application_session_t *observer =
        fixture_ready ? app_test_open(&fixture.callbacks, 9311) : NULL;
    bool observer_ready =
        observer && app_test_initialize_profile(&fixture.callbacks, observer, fixture.root,
                                                CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL);
    char target[APP_TEST_PATH_CAP];
    (void)snprintf(target, sizeof(target), "%s/cbm-app-disconnect-async-XXXXXX", fixture.root);
    bool target_ready = observer_ready && cbm_mkdtemp(target) != NULL;
    char db_path[APP_TEST_PATH_CAP];
    (void)snprintf(db_path, sizeof(db_path), "%s/disconnect-target.db", fixture.cache);
    bool db_ready = target_ready && app_test_create_empty_file(db_path);
    uint8_t *request = NULL;
    uint32_t request_length = 0;
    bool encoded =
        db_ready && app_test_mcp_index_request(target, "disconnect-target", ",\"async\":true",
                                               &request, &request_length);
    uint8_t *async_response = NULL;
    uint32_t async_response_length = 0;
    cbm_daemon_runtime_application_status_t async_status =
        encoded ? app_test_request(&fixture.callbacks, fixture.session, request, request_length,
                                   &async_response, &async_response_length)
                : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool worker_started = async_status == CBM_DAEMON_RUNTIME_APPLICATION_OK && async_response &&
                          app_wait_for_atomic_int(&fixture.fake.starts, 1);
    if (fixture.session) {
        fixture.callbacks.session_close(fixture.callbacks.context, fixture.session);
        fixture.session = NULL;
    }
    int watches_after_disconnect = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    atomic_store(&fixture.fake.allow_completion, true);
    bool drained = worker_started && app_wait_for_active_jobs(fixture.application, 0);
    int watches_after_completion = fixture.watcher ? cbm_watcher_watch_count(fixture.watcher) : -1;
    if (observer) {
        fixture.callbacks.session_close(fixture.callbacks.context, observer);
        observer = NULL;
    }
    bool cleaned = app_watch_race_fixture_finish(&fixture);
    if (target_ready) {
        (void)th_rmtree(target);
        (void)cbm_unlink(db_path);
    }
    free(request);
    free(async_response);

    ASSERT_TRUE(fixture_ready);
    ASSERT_TRUE(observer_ready);
    ASSERT_TRUE(target_ready);
    ASSERT_TRUE(db_ready);
    ASSERT_TRUE(encoded);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(watches_after_disconnect, 1);
    ASSERT_TRUE(drained);
    ASSERT_EQ(watches_after_completion, 1);
    ASSERT_TRUE(cleaned);
    PASS();
}

TEST(daemon_application_serializes_adr_mutation_with_index_job) {
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};

    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-mutation-root-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-mutation-cache-XXXXXX", cbm_tmpdir());
    bool dirs_ok = cbm_mkdtemp(root) != NULL && cbm_mkdtemp(cache) != NULL;
    bool env_ok =
        dirs_ok && (!had_cache || saved_cache) && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    char *project = env_ok ? cbm_project_name_from_path(root) : NULL;
    char db_path[APP_TEST_PATH_CAP] = {0};
    cbm_store_t *seed = NULL;
    bool seeded = false;
    if (project) {
        snprintf(db_path, sizeof(db_path), "%s/%s.db", cache, project);
        seed = cbm_store_open_path(db_path);
        seeded = seed && cbm_store_upsert_project(seed, project, root) == CBM_STORE_OK;
        cbm_store_close(seed);
    }

    cbm_daemon_application_t *application = seeded ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *index_session =
        application ? app_test_open(&callbacks, 33) : NULL;
    cbm_daemon_runtime_application_session_t *adr_session =
        application ? app_test_open(&callbacks, 34) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char index_args[APP_TEST_PATH_CAP + 32];
    snprintf(index_args, sizeof(index_args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *index_tool = NULL;
    uint32_t index_tool_length = 0;
    char adr_args[APP_TEST_PATH_CAP + 128];
    snprintf(adr_args, sizeof(adr_args),
             "{\"project\":\"%s\",\"mode\":\"update\","
             "\"content\":\"serialized ADR\"}",
             project ? project : "");
    uint8_t *adr_tool = NULL;
    uint32_t adr_tool_length = 0;
    bool setup =
        application && index_session && adr_session &&
        app_test_context_request(root, root, &context, &context_length) &&
        app_test_tool_request("index_repository", index_args, &index_tool, &index_tool_length) &&
        app_test_tool_request("manage_adr", adr_args, &adr_tool, &adr_tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    if (setup) {
        setup = app_test_request(&callbacks, index_session, context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
    }
    if (setup) {
        setup = app_test_request(&callbacks, adr_session, context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
    }

    app_request_thread_t index_request = {
        .callbacks = callbacks,
        .session = index_session,
        .request = index_tool,
        .request_length = index_tool_length,
    };
    app_request_thread_t adr_request = {
        .callbacks = callbacks,
        .session = adr_session,
        .request = adr_tool,
        .request_length = adr_tool_length,
    };
    cbm_thread_t index_thread;
    cbm_thread_t adr_thread;
    bool index_started =
        setup && cbm_thread_create(&index_thread, 0, app_request_thread, &index_request) == 0;
    bool index_active = index_started && project &&
                        app_wait_for_subscribers(application, project, 1) &&
                        app_wait_for_atomic_int(&fake.starts, 1);
    bool adr_started =
        index_active && cbm_thread_create(&adr_thread, 0, app_request_thread, &adr_request) == 0;
    uint64_t early_deadline = cbm_now_ms() + 100;
    while (adr_started && !atomic_load(&adr_request.done) && cbm_now_ms() < early_deadline) {
        cbm_usleep(1000);
    }
    bool adr_completed_while_index_active = adr_started && atomic_load(&adr_request.done);

    atomic_store(&fake.allow_completion, true);
    if (index_started) {
        (void)cbm_thread_join(&index_thread);
    }
    if (adr_started) {
        (void)cbm_thread_join(&adr_thread);
    }

    cbm_store_t *check = cbm_store_open_path_query(db_path);
    cbm_adr_t adr = {0};
    bool adr_persisted = check && cbm_store_adr_get(check, project, &adr) == CBM_STORE_OK &&
                         adr.content && strcmp(adr.content, "serialized ADR") == 0;
    if (adr.content) {
        cbm_store_adr_free(&adr);
    }
    cbm_store_close(check);
    if (index_session) {
        callbacks.session_close(callbacks.context, index_session);
    }
    if (adr_session) {
        callbacks.session_close(callbacks.context, adr_session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool adr_response_updated =
        adr_request.response && strstr((char *)adr_request.response, "updated") != NULL;

    free(index_request.response);
    free(adr_request.response);
    free(context);
    free(index_tool);
    free(adr_tool);
    (void)cbm_unlink(db_path);
    char sidecar[APP_TEST_PATH_CAP];
    snprintf(sidecar, sizeof(sidecar), "%s-wal", db_path);
    (void)cbm_unlink(sidecar);
    snprintf(sidecar, sizeof(sidecar), "%s-shm", db_path);
    (void)cbm_unlink(sidecar);
    free(project);
    (void)cbm_rmdir(root);
    (void)cbm_rmdir(cache);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(seeded);
    ASSERT_TRUE(setup);
    ASSERT_TRUE(index_active);
    ASSERT_TRUE(adr_started);
    ASSERT_FALSE(adr_completed_while_index_active);
    ASSERT_EQ(index_request.status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_EQ(adr_request.status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(adr_response_updated);
    ASSERT_TRUE(adr_persisted);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_reserved_mutation_delays_worker_start) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-mutation-first-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    const char *project = "mutation-first";
    bool lease_held =
        application && cbm_daemon_application_project_mutation_try_begin(application, project);
    app_index_thread_t request = {
        .application = application,
        .project = project,
        .root = root,
        .result = -1,
    };
    cbm_thread_t thread;
    bool thread_started =
        root_ok && lease_held && cbm_thread_create(&thread, 0, app_index_thread, &request) == 0;
    bool reserved = thread_started && app_wait_for_subscribers(application, project, 1);
    uint64_t early_deadline = cbm_now_ms() + 100;
    while (atomic_load(&fake.starts) == 0 && cbm_now_ms() < early_deadline) {
        cbm_usleep(1000);
    }
    bool worker_started_while_mutating = atomic_load(&fake.starts) != 0;
    if (lease_held) {
        cbm_daemon_application_project_mutation_end(application, project);
    }
    bool worker_started = thread_started && app_wait_for_atomic_int(&fake.starts, 1);
    atomic_store(&fake.allow_completion, true);
    if (thread_started) {
        (void)cbm_thread_join(&thread);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(lease_held);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(reserved);
    ASSERT_FALSE(worker_started_while_mutating);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(request.result, 0);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_mutation_does_not_block_other_project) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-mutation-other-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    bool lease_held =
        application && cbm_daemon_application_project_mutation_try_begin(application, "project-a");
    app_index_thread_t request = {
        .application = application,
        .project = "project-b",
        .root = root,
        .result = -1,
    };
    cbm_thread_t thread;
    bool thread_started =
        root_ok && lease_held && cbm_thread_create(&thread, 0, app_index_thread, &request) == 0;
    bool worker_started = thread_started && app_wait_for_atomic_int(&fake.starts, 1);
    atomic_store(&fake.allow_completion, true);
    if (thread_started) {
        (void)cbm_thread_join(&thread);
    }
    if (lease_held) {
        cbm_daemon_application_project_mutation_end(application, "project-a");
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(lease_held);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(request.result, 0);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_mutation_still_owns_os_project_lock) {
    app_project_lock_fixture_t locks;
    bool locks_ready = app_project_lock_fixture_init(&locks);
    cbm_daemon_application_config_t config = {
        .project_locks = locks_ready ? locks.daemon_locks : NULL,
    };
    cbm_daemon_application_t *application =
        locks_ready ? cbm_daemon_application_new(&config) : NULL;
    const char *project = "daemon-mutation-native-lock";
    bool mutation_started =
        application && cbm_daemon_application_project_mutation_try_begin(application, project);

    cbm_project_lock_lease_t *active_probe = NULL;
    cbm_private_file_lock_status_t active_status =
        mutation_started ? cbm_project_lock_try_acquire(locks.probe_locks, project, &active_probe)
                         : CBM_PRIVATE_FILE_LOCK_IO;
    bool mutation_holds_lock = active_status == CBM_PRIVATE_FILE_LOCK_BUSY && !active_probe;
    bool active_probe_released = app_project_lock_release(&active_probe);
    if (mutation_started) {
        cbm_daemon_application_project_mutation_end(application, project);
    }

    cbm_project_lock_lease_t *terminal_probe = NULL;
    cbm_private_file_lock_status_t terminal_status =
        mutation_started ? cbm_project_lock_try_acquire(locks.probe_locks, project, &terminal_probe)
                         : CBM_PRIVATE_FILE_LOCK_IO;
    bool mutation_released_lock = terminal_status == CBM_PRIVATE_FILE_LOCK_OK && terminal_probe;
    bool terminal_probe_released = app_project_lock_release(&terminal_probe);
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool locks_clean = app_project_lock_fixture_cleanup(&locks);

    ASSERT_TRUE(locks_ready);
    ASSERT_NOT_NULL(application);
    ASSERT_TRUE(mutation_started);
    ASSERT_TRUE(mutation_holds_lock);
    ASSERT_TRUE(active_probe_released);
    ASSERT_TRUE(mutation_released_lock);
    ASSERT_TRUE(terminal_probe_released);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(locks_clean);
    PASS();
}

/* RED on daemon-held project leases: the injected physical-worker boundary
 * attempts the exact same native lock. A parent lease makes that attempt fail;
 * the correct ownership has the worker acquire it and hold it until destroy. */
TEST(daemon_application_worker_boundary_is_sole_os_project_lock_owner) {
    app_project_lock_fixture_t locks;
    bool locks_ready = app_project_lock_fixture_init(&locks);
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    fake.project_locks = locks_ready ? locks.worker_locks : NULL;
    fake.project_lock_busy_is_error = true;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .project_locks = locks_ready ? locks.daemon_locks : NULL,
    };
    cbm_daemon_application_t *application =
        locks_ready ? cbm_daemon_application_new(&config) : NULL;

    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-worker-lock-owner-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    const char *project = "worker-lock-owner";
    app_index_thread_t request = {
        .application = application,
        .project = project,
        .root = root,
        .result = -1,
    };
    cbm_thread_t thread;
    bool thread_started =
        root_ok && application && cbm_thread_create(&thread, 0, app_index_thread, &request) == 0;
    bool boundary_started = thread_started && app_wait_for_atomic_int(&fake.starts, 1);
    bool worker_acquired =
        boundary_started && app_wait_for_atomic_int(&fake.project_lock_acquisitions, 1);
    cbm_project_lock_lease_t *active_probe = NULL;
    cbm_private_file_lock_status_t active_probe_status =
        worker_acquired ? cbm_project_lock_try_acquire(locks.probe_locks, project, &active_probe)
                        : CBM_PRIVATE_FILE_LOCK_IO;
    bool worker_holds_lock = active_probe_status == CBM_PRIVATE_FILE_LOCK_BUSY && !active_probe;
    bool active_probe_released = app_project_lock_release(&active_probe);
    atomic_store(&fake.allow_completion, true);
    if (thread_started) {
        (void)cbm_thread_join(&thread);
    }
    cbm_project_lock_lease_t *terminal_probe = NULL;
    cbm_private_file_lock_status_t terminal_probe_status =
        thread_started ? cbm_project_lock_try_acquire(locks.probe_locks, project, &terminal_probe)
                       : CBM_PRIVATE_FILE_LOCK_IO;
    bool worker_released_lock = terminal_probe_status == CBM_PRIVATE_FILE_LOCK_OK && terminal_probe;
    bool terminal_probe_released = app_project_lock_release(&terminal_probe);

    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool locks_clean = app_project_lock_fixture_cleanup(&locks);
    (void)th_rmtree(root);

    ASSERT_TRUE(locks_ready);
    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(thread_started);
    ASSERT_TRUE(boundary_started);
    ASSERT_TRUE(worker_acquired);
    ASSERT_EQ(atomic_load(&fake.project_lock_attempts), 1);
    ASSERT_TRUE(worker_holds_lock);
    ASSERT_TRUE(active_probe_released);
    ASSERT_EQ(request.result, 0);
    ASSERT_TRUE(worker_released_lock);
    ASSERT_TRUE(terminal_probe_released);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(locks_clean);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    PASS();
}

TEST(daemon_application_worker_lock_serializes_external_mutation) {
    app_project_lock_fixture_t locks;
    bool locks_ready = app_project_lock_fixture_init(&locks);
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    fake.project_locks = locks_ready ? locks.worker_locks : NULL;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .project_locks = locks_ready ? locks.daemon_locks : NULL,
    };
    cbm_daemon_application_t *application =
        locks_ready ? cbm_daemon_application_new(&config) : NULL;

    char blocked_root[APP_TEST_PATH_CAP];
    char other_root[APP_TEST_PATH_CAP];
    (void)snprintf(blocked_root, sizeof(blocked_root), "%s/cbm-app-external-blocked-XXXXXX",
                   cbm_tmpdir());
    (void)snprintf(other_root, sizeof(other_root), "%s/cbm-app-external-other-XXXXXX",
                   cbm_tmpdir());
    bool blocked_root_ok = cbm_mkdtemp(blocked_root) != NULL;
    bool other_root_ok = cbm_mkdtemp(other_root) != NULL;
    const char *blocked_project = "external-blocked";
    const char *other_project = "external-other";

    cbm_project_lock_lease_t *external_lease = NULL;
    bool external_lease_held =
        application && blocked_root_ok && other_root_ok &&
        cbm_project_lock_acquire(locks.external_locks, blocked_project, UINT64_MAX, NULL,
                                 &external_lease) == CBM_PRIVATE_FILE_LOCK_OK &&
        external_lease;
    app_index_thread_t blocked_request = {
        .application = application,
        .project = blocked_project,
        .root = blocked_root,
        .result = -1,
    };
    cbm_thread_t blocked_thread;
    bool blocked_thread_started =
        external_lease_held &&
        cbm_thread_create(&blocked_thread, 0, app_index_thread, &blocked_request) == 0;
    bool blocked_boundary_started =
        blocked_thread_started && app_wait_for_atomic_int(&fake.starts, 1);
    bool blocked_boundary_attempted =
        blocked_boundary_started &&
        app_wait_for_atomic_int_at_least(&fake.project_lock_attempts, 1);
    bool blocked_waiting =
        blocked_boundary_attempted && atomic_load(&fake.project_lock_acquisitions) == 0;

    app_index_thread_t other_request = {
        .application = application,
        .project = other_project,
        .root = other_root,
        .result = -1,
    };
    cbm_thread_t other_thread;
    bool other_thread_started =
        blocked_waiting &&
        cbm_thread_create(&other_thread, 0, app_index_thread, &other_request) == 0;
    bool both_boundaries_started = other_thread_started && app_wait_for_atomic_int(&fake.starts, 2);
    bool other_worker_acquired =
        both_boundaries_started && app_wait_for_atomic_int(&fake.project_lock_acquisitions, 1);

    cbm_project_lock_lease_t *other_probe = NULL;
    cbm_private_file_lock_status_t active_other_status =
        other_worker_acquired
            ? cbm_project_lock_try_acquire(locks.probe_locks, other_project, &other_probe)
            : CBM_PRIVATE_FILE_LOCK_IO;
    bool other_lock_held_while_worker_active =
        active_other_status == CBM_PRIVATE_FILE_LOCK_BUSY && !other_probe;
    bool active_other_probe_released = app_project_lock_release(&other_probe);

    atomic_store(&fake.allow_completion, true);
    if (other_thread_started && !other_worker_acquired && application) {
        (void)cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    }
    if (other_thread_started) {
        (void)cbm_thread_join(&other_thread);
    }
    cbm_project_lock_lease_t *terminal_other_probe = NULL;
    cbm_private_file_lock_status_t terminal_other_status =
        other_worker_acquired ? app_project_lock_try_acquire_until_released(
                                    locks.probe_locks, other_project, &terminal_other_probe)
                              : CBM_PRIVATE_FILE_LOCK_IO;
    bool other_lock_released_at_terminal =
        terminal_other_status == CBM_PRIVATE_FILE_LOCK_OK && terminal_other_probe;
    bool terminal_other_probe_released = app_project_lock_release(&terminal_other_probe);
    bool blocked_still_waiting = atomic_load(&fake.project_lock_acquisitions) == 1;

    bool external_lease_released = app_project_lock_release(&external_lease);
    bool blocked_worker_acquired =
        blocked_thread_started && app_wait_for_atomic_int(&fake.project_lock_acquisitions, 2);
    if (blocked_thread_started && !blocked_worker_acquired && application) {
        (void)cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    }
    if (blocked_thread_started) {
        (void)cbm_thread_join(&blocked_thread);
    }
    cbm_project_lock_lease_t *blocked_probe = NULL;
    cbm_private_file_lock_status_t terminal_blocked_status =
        blocked_worker_acquired ? app_project_lock_try_acquire_until_released(
                                      locks.probe_locks, blocked_project, &blocked_probe)
                                : CBM_PRIVATE_FILE_LOCK_IO;
    bool blocked_lock_released_at_terminal =
        terminal_blocked_status == CBM_PRIVATE_FILE_LOCK_OK && blocked_probe;
    bool blocked_probe_released = app_project_lock_release(&blocked_probe);

    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool locks_clean = app_project_lock_fixture_cleanup(&locks);
    (void)th_rmtree(blocked_root);
    (void)th_rmtree(other_root);

    ASSERT_TRUE(locks_ready);
    ASSERT_TRUE(blocked_root_ok);
    ASSERT_TRUE(other_root_ok);
    ASSERT_TRUE(external_lease_held);
    ASSERT_TRUE(blocked_thread_started);
    ASSERT_TRUE(blocked_boundary_started);
    ASSERT_TRUE(blocked_boundary_attempted);
    ASSERT_TRUE(blocked_waiting);
    ASSERT_TRUE(other_thread_started);
    ASSERT_TRUE(both_boundaries_started);
    ASSERT_TRUE(other_worker_acquired);
    ASSERT_TRUE(other_lock_held_while_worker_active);
    ASSERT_TRUE(active_other_probe_released);
    ASSERT_EQ(other_request.result, 0);
    ASSERT_TRUE(other_lock_released_at_terminal);
    ASSERT_TRUE(terminal_other_probe_released);
    ASSERT_TRUE(blocked_still_waiting);
    ASSERT_TRUE(external_lease_released);
    ASSERT_TRUE(blocked_worker_acquired);
    ASSERT_EQ(blocked_request.result, 0);
    ASSERT_TRUE(blocked_lock_released_at_terminal);
    ASSERT_TRUE(blocked_probe_released);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(locks_clean);
    ASSERT_EQ(atomic_load(&fake.starts), 2);
    ASSERT_EQ(atomic_load(&fake.project_lock_acquisitions), 2);
    ASSERT_EQ(atomic_load(&fake.destroys), 2);
    PASS();
}

TEST(daemon_application_final_unsubscribe_cancels_external_lock_wait) {
    app_project_lock_fixture_t locks;
    bool locks_ready = app_project_lock_fixture_init(&locks);
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    fake.project_locks = locks_ready ? locks.worker_locks : NULL;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .project_locks = locks_ready ? locks.daemon_locks : NULL,
    };
    cbm_daemon_application_t *application =
        locks_ready ? cbm_daemon_application_new(&config) : NULL;
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 37) : NULL;

    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-external-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    cbm_project_lock_lease_t *external_lease = NULL;
    bool external_lease_held =
        session && project &&
        cbm_project_lock_acquire(locks.external_locks, project, UINT64_MAX, NULL,
                                 &external_lease) == CBM_PRIVATE_FILE_LOCK_OK &&
        external_lease;

    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = external_lease_held &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    if (setup) {
        setup = app_test_request(&callbacks, session, context, context_length, &empty,
                                 &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    }
    free(empty);

    app_request_thread_t request = {
        .callbacks = callbacks,
        .session = session,
        .request = tool,
        .request_length = tool_length,
    };
    atomic_init(&request.done, false);
    cbm_thread_t request_thread;
    bool request_started =
        setup && cbm_thread_create(&request_thread, 0, app_request_thread, &request) == 0;
    bool subscribed = request_started && app_wait_for_subscribers(application, project, 1);
    bool worker_boundary_started = subscribed && app_wait_for_atomic_int(&fake.starts, 1);
    bool worker_lock_attempted =
        worker_boundary_started && app_wait_for_atomic_int_at_least(&fake.project_lock_attempts, 1);
    bool worker_waiting =
        worker_lock_attempted && atomic_load(&fake.project_lock_acquisitions) == 0;
    if (subscribed) {
        callbacks.session_cancel(callbacks.context, session);
    }
    bool final_unsubscribed = subscribed && app_wait_for_subscribers(application, project, 0);
    uint64_t request_deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (request_started && !atomic_load(&request.done) && cbm_now_ms() < request_deadline) {
        cbm_usleep(1000);
    }
    bool request_finished = request_started && atomic_load(&request.done);
    bool job_terminal = final_unsubscribed && app_wait_for_active_jobs(application, 0);
    if (request_started) {
        (void)cbm_thread_join(&request_thread);
    }
    bool cancellation_reported = request.status == CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED &&
                                 request.response == NULL && request.response_length == 0;
    bool worker_never_acquired = atomic_load(&fake.project_lock_acquisitions) == 0;

    bool external_lease_released = app_project_lock_release(&external_lease);
    cbm_project_lock_lease_t *leak_probe = NULL;
    bool can_probe_for_leak = job_terminal && external_lease_held && external_lease_released &&
                              locks.probe_locks && project;
    cbm_private_file_lock_status_t leak_probe_status =
        can_probe_for_leak ? cbm_project_lock_try_acquire(locks.probe_locks, project, &leak_probe)
                           : CBM_PRIVATE_FILE_LOCK_IO;
    bool no_daemon_lease_leaked = leak_probe_status == CBM_PRIVATE_FILE_LOCK_OK && leak_probe;
    bool leak_probe_released = app_project_lock_release(&leak_probe);

    if (session) {
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    bool locks_clean = app_project_lock_fixture_cleanup(&locks);

    free(request.response);
    free(context);
    free(tool);
    free(project);
    (void)th_rmtree(root);

    ASSERT_TRUE(locks_ready);
    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(external_lease_held);
    ASSERT_TRUE(setup);
    ASSERT_TRUE(request_started);
    ASSERT_TRUE(subscribed);
    ASSERT_TRUE(worker_boundary_started);
    ASSERT_TRUE(worker_lock_attempted);
    ASSERT_TRUE(worker_waiting);
    ASSERT_TRUE(final_unsubscribed);
    ASSERT_TRUE(request_finished);
    ASSERT_TRUE(job_terminal);
    ASSERT_EQ(request.status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_TRUE(cancellation_reported);
    ASSERT_TRUE(worker_never_acquired);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.cancels), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(external_lease_released);
    ASSERT_TRUE(no_daemon_lease_leaked);
    ASSERT_TRUE(leak_probe_released);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(locks_clean);
    PASS();
}

TEST(daemon_application_cancels_mutation_wait_without_cancelling_shared_job) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *index_session = app_test_open(&callbacks, 35);
    cbm_daemon_runtime_application_session_t *mutation_session = app_test_open(&callbacks, 36);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-mutation-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    char *project = root_ok ? cbm_project_name_from_path(root) : NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char index_args[APP_TEST_PATH_CAP + 32];
    snprintf(index_args, sizeof(index_args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *index_tool = NULL;
    uint32_t index_tool_length = 0;
    char mutation_args[APP_TEST_PATH_CAP + 96];
    snprintf(mutation_args, sizeof(mutation_args),
             "{\"project\":\"%s\",\"mode\":\"update\",\"content\":\"x\"}", project ? project : "");
    uint8_t *mutation_tool = NULL;
    uint32_t mutation_tool_length = 0;
    bool setup =
        application && index_session && mutation_session && project &&
        app_test_context_request(root, root, &context, &context_length) &&
        app_test_tool_request("index_repository", index_args, &index_tool, &index_tool_length) &&
        app_test_tool_request("manage_adr", mutation_args, &mutation_tool, &mutation_tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_session_t *sessions[2] = {index_session, mutation_session};
    for (size_t i = 0; setup && i < 2; i++) {
        setup = app_test_request(&callbacks, sessions[i], context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
    }

    app_request_thread_t index_request = {
        .callbacks = callbacks,
        .session = index_session,
        .request = index_tool,
        .request_length = index_tool_length,
    };
    app_request_thread_t mutation_request = {
        .callbacks = callbacks,
        .session = mutation_session,
        .request = mutation_tool,
        .request_length = mutation_tool_length,
    };
    cbm_thread_t index_thread;
    cbm_thread_t mutation_thread;
    bool index_started =
        setup && cbm_thread_create(&index_thread, 0, app_request_thread, &index_request) == 0;
    bool index_active = index_started && app_wait_for_subscribers(application, project, 1) &&
                        app_wait_for_atomic_int(&fake.starts, 1);
    bool mutation_started =
        index_active &&
        cbm_thread_create(&mutation_thread, 0, app_request_thread, &mutation_request) == 0;
    uint64_t blocked_deadline = cbm_now_ms() + 100;
    while (mutation_started && !atomic_load(&mutation_request.done) &&
           cbm_now_ms() < blocked_deadline) {
        cbm_usleep(1000);
    }
    bool initially_blocked = mutation_started && !atomic_load(&mutation_request.done);
    if (initially_blocked) {
        callbacks.session_cancel(callbacks.context, mutation_session);
    }
    uint64_t cancel_deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
    while (mutation_started && !atomic_load(&mutation_request.done) &&
           cbm_now_ms() < cancel_deadline) {
        cbm_usleep(1000);
    }
    bool cancelled_wait_finished = mutation_started && atomic_load(&mutation_request.done);
    int physical_cancels_before_release = atomic_load(&fake.cancels);
    atomic_store(&fake.allow_completion, true);
    if (mutation_started) {
        (void)cbm_thread_join(&mutation_thread);
    }
    if (index_started) {
        (void)cbm_thread_join(&index_thread);
    }
    bool cancellation_reported =
        mutation_request.status == CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED &&
        mutation_request.response == NULL && mutation_request.response_length == 0;
    callbacks.session_close(callbacks.context, index_session);
    callbacks.session_close(callbacks.context, mutation_session);
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    free(index_request.response);
    free(mutation_request.response);
    free(context);
    free(index_tool);
    free(mutation_tool);
    free(project);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(index_active);
    ASSERT_TRUE(mutation_started);
    ASSERT_TRUE(initially_blocked);
    ASSERT_TRUE(cancelled_wait_finished);
    ASSERT_TRUE(cancellation_reported);
    ASSERT_EQ(physical_cancels_before_release, 0);
    ASSERT_EQ(index_request.status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_recovers_with_unique_per_job_quarantine_files) {
    const char *old_restarts = getenv("CBM_INDEX_MAX_RESTARTS");
    char *saved_restarts = old_restarts ? cbm_strdup(old_restarts) : NULL;
    bool saved_ok = !old_restarts || saved_restarts;
    const char *old_cache = getenv("CBM_CACHE_DIR");
    bool had_cache = old_cache != NULL;
    char *saved_cache = old_cache ? cbm_strdup(old_cache) : NULL;
    bool saved_cache_ok = !had_cache || saved_cache;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    for (int base = 0; base <= 4; base += 4) {
        fake.outcomes[base] = CBM_PROC_CRASH;
        fake.outcomes[base + 1] = CBM_PROC_CRASH;
        fake.outcomes[base + 2] = CBM_PROC_CRASH;
        fake.outcomes[base + 3] = CBM_PROC_CLEAN;
        fake.marker_payloads[base + 1] = "S crashing.c\n";
        fake.marker_payloads[base + 2] = "S crashing.c\n";
    }
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char root[APP_TEST_PATH_CAP];
    char cache[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-recovery-XXXXXX", cbm_tmpdir());
    snprintf(cache, sizeof(cache), "%s/cbm-app-recovery-cache-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    bool cache_ok = cbm_mkdtemp(cache) != NULL;
    bool env_ok = saved_ok && saved_cache_ok && cache_ok &&
                  cbm_setenv("CBM_INDEX_MAX_RESTARTS", "3", 1) == 0 &&
                  cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;

    int first = application && root_ok && env_ok
                    ? cbm_daemon_application_index(application, "recovery-one", root)
                    : -1;
    int second = application && root_ok && env_ok
                     ? cbm_daemon_application_index(application, "recovery-two", root)
                     : -1;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    bool first_marker_removed = !cbm_file_exists(fake.marker_paths[1]);
    bool first_quarantine_removed = !cbm_file_exists(fake.quarantine_paths[1]);
    bool second_marker_removed = !cbm_file_exists(fake.marker_paths[5]);
    bool second_quarantine_removed = !cbm_file_exists(fake.quarantine_paths[5]);
    cbm_daemon_application_free(application);
    if (saved_restarts) {
        (void)cbm_setenv("CBM_INDEX_MAX_RESTARTS", saved_restarts, 1);
    } else if (!old_restarts) {
        (void)cbm_unsetenv("CBM_INDEX_MAX_RESTARTS");
    }
    free(saved_restarts);
    if (saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache, 1);
    } else if (!had_cache) {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache);

    ASSERT_TRUE(env_ok);
    ASSERT_TRUE(root_ok);
    ASSERT_TRUE(cache_ok);
    ASSERT_EQ(first, 0);
    ASSERT_EQ(second, 0);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&fake.starts), 8);
    ASSERT_EQ(atomic_load(&fake.destroys), 8);
    ASSERT_STR_EQ(fake.marker_paths[0], "");
    ASSERT_STR_EQ(fake.quarantine_paths[0], "");
    ASSERT_TRUE(fake.marker_paths[1][0] != '\0');
    ASSERT_TRUE(fake.quarantine_paths[1][0] != '\0');
    ASSERT_STR_EQ(fake.marker_paths[1], fake.marker_paths[2]);
    ASSERT_STR_EQ(fake.marker_paths[2], fake.marker_paths[3]);
    ASSERT_STR_EQ(fake.quarantine_paths[1], fake.quarantine_paths[3]);
    ASSERT_STR_NEQ(fake.marker_paths[1], fake.quarantine_paths[1]);
    ASSERT_STR_NEQ(fake.marker_paths[1], fake.marker_paths[5]);
    ASSERT_STR_NEQ(fake.quarantine_paths[1], fake.quarantine_paths[5]);
    ASSERT_TRUE(strstr(fake.quarantine_seen[3], "crashing.c\tcrash\n") != NULL);
    ASSERT_TRUE(strstr(fake.quarantine_seen[7], "crashing.c\tcrash\n") != NULL);
    ASSERT_TRUE(first_marker_removed);
    ASSERT_TRUE(first_quarantine_removed);
    ASSERT_TRUE(second_marker_removed);
    ASSERT_TRUE(second_quarantine_removed);

    (void)cbm_rmdir(root);
    char logs[APP_TEST_PATH_CAP];
    snprintf(logs, sizeof(logs), "%s/logs", cache);
    (void)cbm_rmdir(logs);
    (void)cbm_rmdir(cache);
    PASS();
}

TEST(daemon_application_cancellation_between_recovery_attempts_stops_retry) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    atomic_store(&fake.hold_destroy_attempt, 0);
    fake.outcomes[0] = CBM_PROC_CRASH;
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 41);
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-retry-cancel-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = application && session && root_ok &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    if (setup) {
        setup = app_test_request(&callbacks, session, context, context_length, &empty,
                                 &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    }
    free(empty);
    app_request_thread_t request = {
        .callbacks = callbacks,
        .session = session,
        .request = tool,
        .request_length = tool_length,
    };
    cbm_thread_t thread;
    bool started = setup && cbm_thread_create(&thread, 0, app_request_thread, &request) == 0;
    bool between_attempts = started && app_wait_for_atomic_int(&fake.destroys, 1);
    if (between_attempts) {
        callbacks.session_cancel(callbacks.context, session);
    }
    atomic_store(&fake.release_destroy, true);
    if (started) {
        (void)cbm_thread_join(&thread);
    }
    callbacks.session_close(callbacks.context, session);
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(started);
    ASSERT_TRUE(between_attempts);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_EQ(request.status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_NULL(request.response);
    ASSERT_EQ(request.response_length, 0);

    free(request.response);
    free(context);
    free(tool);
    (void)cbm_rmdir(root);
    PASS();
}

TEST(daemon_application_thread_start_failure_rolls_back_job_reservation) {
    char *cache_created = th_mktempdir("cbm_app_thread_start_cache");
    char *cache = cache_created ? strdup(cache_created) : NULL;
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    bool cache_ready = cache && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application =
        cache_ready ? cbm_daemon_application_new(&config) : NULL;
    char root[APP_TEST_PATH_CAP];
    (void)snprintf(root, sizeof(root), "%s/cbm-app-thread-start-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;

    int failed = 0;
    if (application && root_ok) {
        cbm_daemon_application_fail_next_job_thread_start_for_test();
        failed = cbm_daemon_application_index(application, "thread-start", root);
    }
    size_t active_after_failure = application ? cbm_daemon_application_active_jobs(application) : 1;
    size_t subscribers_after_failure =
        application ? cbm_daemon_application_job_subscribers(application, "thread-start") : 1;
    char attempt_path[APP_TEST_PATH_CAP];
    char attempt_record[APP_TEST_PATH_CAP] = {0};
    (void)snprintf(attempt_path, sizeof(attempt_path), "%s/status/thread-start.json",
                   cache ? cache : "");
    /* The attempt record is begun by the job thread, never under the
     * application mutex; a job whose thread never started recorded nothing,
     * and its caller was told to retry. */
    app_fake_worker_read_file(attempt_path, attempt_record, sizeof(attempt_record));
    bool nothing_recorded = attempt_record[0] == '\0';
    int retried = application && root_ok
                      ? cbm_daemon_application_index(application, "thread-start", root)
                      : -1;
    char retried_record[APP_TEST_PATH_CAP] = {0};
    app_fake_worker_read_file(attempt_path, retried_record, sizeof(retried_record));
    bool retry_recorded = strstr(retried_record, "\"state\":\"completed\"") &&
                          strstr(retried_record, "\"origin\":\"explicit\"");
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved_cache_copy);
    (void)cbm_rmdir(root);
    th_cleanup(cache);
    free(cache);

    ASSERT_TRUE(cache_ready);
    ASSERT_TRUE(root_ok);
    ASSERT_LT(failed, 0);
    ASSERT_EQ(active_after_failure, 0);
    ASSERT_EQ(subscribers_after_failure, 0);
    ASSERT_TRUE(nothing_recorded);
    ASSERT_EQ(retried, 0);
    ASSERT_TRUE(retry_recorded);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(stopped);
    PASS();
}

/* Session-request worker: issues one runtime request and records the raw
 * response, so a request that legitimately BLOCKS (queued behind the
 * physical job limit) can run off the test thread. */
typedef struct {
    cbm_daemon_runtime_application_callbacks_t *callbacks;
    cbm_daemon_runtime_application_session_t *session;
    uint8_t *payload;
    uint32_t payload_length;
    uint8_t *response;
    uint32_t response_length;
    int status;
} app_session_request_thread_t;

static void *app_session_request_thread(void *opaque) {
    app_session_request_thread_t *request = opaque;
    request->status =
        app_test_request(request->callbacks, request->session, request->payload,
                         request->payload_length, &request->response, &request->response_length);
    return NULL;
}

/* An explicit index request that hits the physical job limit QUEUES (parked,
 * observable via the busy-queue-wait counter) instead of erroring, and runs
 * to completion once the occupying job finishes. The non-session coordinator
 * API keeps its non-blocking busy answer. */
TEST(daemon_application_queues_explicit_index_behind_physical_job_limit) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .physical_job_limit = 1,
    };
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char first_root[APP_TEST_PATH_CAP];
    char second_root[APP_TEST_PATH_CAP];
    snprintf(first_root, sizeof(first_root), "%s/cbm-app-cap-first-XXXXXX", cbm_tmpdir());
    snprintf(second_root, sizeof(second_root), "%s/cbm-app-cap-second-XXXXXX", cbm_tmpdir());
    bool roots_ok = cbm_mkdtemp(first_root) != NULL && cbm_mkdtemp(second_root) != NULL;
    app_index_thread_t first = {
        .application = application,
        .project = "cap-first",
        .root = first_root,
        .result = -1,
    };
    cbm_thread_t thread;
    bool started =
        application && roots_ok && cbm_thread_create(&thread, 0, app_index_thread, &first) == 0;
    bool admitted = started && app_wait_for_subscribers(application, "cap-first", 1) &&
                    app_wait_for_atomic_int(&fake.starts, 1);
    /* The programmatic coordinator API stays non-blocking: callers with their
     * own retry policy (watcher, auto-index) still get the busy answer. */
    int busy = admitted ? cbm_daemon_application_index(application, "cap-second", second_root) : -1;

    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session = app_test_open(&callbacks, 51);
    uint8_t *session_context = NULL;
    uint32_t session_context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", second_root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool session_encoded = admitted && session &&
                           app_test_context_request(second_root, second_root, &session_context,
                                                    &session_context_length) &&
                           app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *context_response = NULL;
    uint32_t context_response_length = 0;
    bool context_ok = session_encoded &&
                      app_test_request(&callbacks, session, session_context, session_context_length,
                                       &context_response, &context_response_length) ==
                          CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(context_response);

    int queue_waits_baseline = cbm_daemon_application_busy_queue_waits_for_test();
    app_session_request_thread_t queued = {
        .callbacks = &callbacks,
        .session = session,
        .payload = tool,
        .payload_length = tool_length,
        .status = -1,
    };
    cbm_thread_t request_thread;
    bool request_started =
        context_ok &&
        cbm_thread_create(&request_thread, 0, app_session_request_thread, &queued) == 0;
    /* Positive queue signal: the request entered the busy-wait loop instead
     * of erroring — and no second worker was started while parked. */
    bool queued_parked = false;
    if (request_started) {
        uint64_t deadline = cbm_now_ms() + APP_TEST_TIMEOUT_MS;
        while (cbm_now_ms() < deadline) {
            if (cbm_daemon_application_busy_queue_waits_for_test() > queue_waits_baseline) {
                queued_parked = true;
                break;
            }
            cbm_usleep(1000);
        }
    }
    bool no_second_start_while_parked = queued_parked && atomic_load(&fake.starts) == 1;

    /* Release the slot: the first job completes, the queued request must be
     * admitted and complete on its own. */
    atomic_store(&fake.allow_completion, true);
    bool request_joined = request_started && cbm_thread_join(&request_thread) == 0;
    bool queued_succeeded = request_joined && queued.status == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                            queued.response && strstr((char *)queued.response, "indexed") != NULL &&
                            strstr((char *)queued.response, "physical index job limit") == NULL;

    callbacks.session_close(callbacks.context, session);
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    if (started) {
        (void)cbm_thread_join(&thread);
    }
    cbm_daemon_application_free(application);
    free(session_context);
    free(tool);
    free(queued.response);

    ASSERT_TRUE(roots_ok);
    ASSERT_TRUE(started);
    ASSERT_TRUE(admitted);
    ASSERT_EQ(busy, 1);
    ASSERT_TRUE(context_ok);
    ASSERT_TRUE(request_started);
    ASSERT_TRUE(queued_parked);
    ASSERT_TRUE(no_second_start_while_parked);
    ASSERT_TRUE(queued_succeeded);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&fake.starts), 2);
    ASSERT_EQ(atomic_load(&fake.destroys), 2);

    (void)cbm_rmdir(first_root);
    (void)cbm_rmdir(second_root);
    PASS();
}

TEST(daemon_application_default_limit_admits_four_and_rejects_fifth) {
    enum { DEFAULT_CAP_RUNNING = 4, DEFAULT_CAP_TOTAL = 5 };
    const size_t aggregate_budget = 4099;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .aggregate_memory_budget_bytes = aggregate_budget,
    };
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char roots[DEFAULT_CAP_TOTAL][APP_TEST_PATH_CAP];
    char projects[DEFAULT_CAP_TOTAL][32];
    bool roots_ok = true;
    for (int i = 0; i < DEFAULT_CAP_TOTAL; i++) {
        (void)snprintf(roots[i], sizeof(roots[i]), "%s/cbm-app-default-cap-%d-XXXXXX", cbm_tmpdir(),
                       i);
        (void)snprintf(projects[i], sizeof(projects[i]), "default-cap-%d", i);
        roots_ok = roots_ok && cbm_mkdtemp(roots[i]) != NULL;
    }

    app_index_thread_t requests[DEFAULT_CAP_RUNNING];
    cbm_thread_t threads[DEFAULT_CAP_RUNNING];
    bool started[DEFAULT_CAP_RUNNING] = {false};
    for (int i = 0; application && roots_ok && i < DEFAULT_CAP_RUNNING; i++) {
        requests[i] = (app_index_thread_t){
            .application = application,
            .project = projects[i],
            .root = roots[i],
            .result = -1,
        };
        started[i] = cbm_thread_create(&threads[i], 0, app_index_thread, &requests[i]) == 0;
    }
    bool all_started = true;
    for (int i = 0; i < DEFAULT_CAP_RUNNING; i++) {
        all_started = all_started && started[i];
    }
    bool four_admitted = all_started &&
                         app_wait_for_active_jobs(application, DEFAULT_CAP_RUNNING) &&
                         app_wait_for_atomic_int(&fake.starts, DEFAULT_CAP_RUNNING);
    int fifth =
        four_admitted ? cbm_daemon_application_index(application, projects[4], roots[4]) : -1;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    for (int i = 0; i < DEFAULT_CAP_RUNNING; i++) {
        if (started[i]) {
            (void)cbm_thread_join(&threads[i]);
        }
    }
    cbm_daemon_application_free(application);
    for (int i = 0; i < DEFAULT_CAP_TOTAL; i++) {
        (void)cbm_rmdir(roots[i]);
    }

    ASSERT_TRUE(roots_ok);
    ASSERT_TRUE(all_started);
    ASSERT_TRUE(four_admitted);
    ASSERT_EQ(fifth, 1);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&fake.starts), DEFAULT_CAP_RUNNING);
    ASSERT_EQ(atomic_load(&fake.cancels), DEFAULT_CAP_RUNNING);
    ASSERT_EQ(atomic_load(&fake.destroys), DEFAULT_CAP_RUNNING);
    /* Decision 2 (#1997 #832): each worker's slice is the aggregate divided by
     * the jobs active when IT was spawned. Four requests race through
     * admission, so which divisor each saw is scheduling-dependent — but every
     * slice is one of aggregate/1..4 and never exceeds the aggregate. */
    for (int i = 0; i < DEFAULT_CAP_RUNNING; i++) {
        bool valid_slice = false;
        for (size_t divisor = 1; divisor <= DEFAULT_CAP_RUNNING; divisor++) {
            valid_slice = valid_slice || fake.memory_budgets[i] == aggregate_budget / divisor;
        }
        ASSERT_TRUE(valid_slice);
        ASSERT_TRUE(fake.memory_budgets[i] <= aggregate_budget);
    }
    PASS();
}

/* Decision 2 (#1997 #832): the worker slice is aggregate / jobs ACTIVE at
 * spawn time. Sequenced admission makes the divisor deterministic: the first
 * job spawns alone and receives the whole aggregate; the second spawns while
 * the first still runs and receives half. */
TEST(daemon_application_worker_slice_is_aggregate_over_active_jobs) {
    const size_t aggregate_budget = 4099;
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {
        .worker_ops = &worker_ops,
        .aggregate_memory_budget_bytes = aggregate_budget,
    };
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    char roots[2][APP_TEST_PATH_CAP];
    bool roots_ok = true;
    for (int i = 0; i < 2; i++) {
        (void)snprintf(roots[i], sizeof(roots[i]), "%s/cbm-app-slice-%d-XXXXXX", cbm_tmpdir(), i);
        roots_ok = roots_ok && cbm_mkdtemp(roots[i]) != NULL;
    }
    app_index_thread_t requests[2] = {
        {.application = application, .project = "slice-first", .root = roots[0], .result = -1},
        {.application = application, .project = "slice-second", .root = roots[1], .result = -1},
    };
    cbm_thread_t threads[2];
    bool first_started = application && roots_ok &&
                         cbm_thread_create(&threads[0], 0, app_index_thread, &requests[0]) == 0;
    bool first_spawned = first_started && app_wait_for_atomic_int(&fake.starts, 1);
    bool second_started =
        first_spawned && cbm_thread_create(&threads[1], 0, app_index_thread, &requests[1]) == 0;
    bool second_spawned = second_started && app_wait_for_atomic_int(&fake.starts, 2);
    atomic_store(&fake.allow_completion, true);
    if (first_started) {
        (void)cbm_thread_join(&threads[0]);
    }
    if (second_started) {
        (void)cbm_thread_join(&threads[1]);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    for (int i = 0; i < 2; i++) {
        (void)cbm_rmdir(roots[i]);
    }

    ASSERT_TRUE(roots_ok);
    ASSERT_TRUE(first_spawned);
    ASSERT_TRUE(second_spawned);
    ASSERT_EQ(requests[0].result, 0);
    ASSERT_EQ(requests[1].result, 0);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(fake.memory_budgets[0], aggregate_budget);
    ASSERT_EQ(fake.memory_budgets[1], aggregate_budget / 2);
    PASS();
}

/* The daemon's resident adjacency layers are its own memory: a worker's slice
 * is the aggregate minus them, and never "no cap" (0) when they exceed it. The
 * held bytes come through the graph_mem seam, so no layer has to be built. */
TEST(daemon_application_worker_slice_leaves_room_for_graph_cache) {
    const size_t mib = (size_t)1024U * 1024U;
    const size_t aggregate = 1000U * mib;
    cbm_daemon_application_config_t config = {.aggregate_memory_budget_bytes = aggregate};
    cbm_graph_mem_drop_idle();
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    size_t without_layers = cbm_daemon_application_worker_memory_budget_bytes(application);
    cbm_graph_mem_set_cached_bytes_for_testing(200U * mib);
    size_t with_layers = cbm_daemon_application_worker_memory_budget_bytes(application);
    cbm_graph_mem_set_cached_bytes_for_testing(aggregate + 5U);
    size_t layers_over_aggregate = cbm_daemon_application_worker_memory_budget_bytes(application);
    cbm_graph_mem_set_cached_bytes_for_testing(0);
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_NOT_NULL(application);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(without_layers, aggregate);
    ASSERT_EQ(with_layers, aggregate - 200U * mib);
    ASSERT_EQ(layers_over_aggregate, 1);
    PASS();
}

/* Decision A (#1997 #832): the over-budget verdict travels as a CLEAN worker
 * exit carrying an error response. The daemon passes that response through
 * verbatim on the first attempt — no crash/hang recovery loop, no quarantine
 * of innocent files — because a healthy process reported an honest failure. */
TEST(daemon_application_over_budget_response_passes_through_without_recovery) {
    static const char over_budget_response[] =
        "{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"project\\\":\\\"budget\\\","
        "\\\"status\\\":\\\"error\\\",\\\"reason\\\":\\\"over_memory_budget\\\","
        "\\\"previous_index\\\":\\\"preserved\\\"}\"}],\"isError\":true}";
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.scripted, true);
    fake.outcomes[0] = CBM_PROC_CLEAN;
    fake.responses[0] = over_budget_response;
    fake.outcomes[1] = CBM_PROC_CLEAN; /* a second start would be the recovery loop */
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
    cbm_daemon_runtime_application_callbacks_t callbacks =
        cbm_daemon_application_runtime_callbacks(application);
    cbm_daemon_runtime_application_session_t *session =
        application ? app_test_open(&callbacks, 71) : NULL;
    char root[APP_TEST_PATH_CAP];
    snprintf(root, sizeof(root), "%s/cbm-app-over-budget-XXXXXX", cbm_tmpdir());
    bool root_ok = cbm_mkdtemp(root) != NULL;
    uint8_t *context = NULL;
    uint32_t context_length = 0;
    char args[APP_TEST_PATH_CAP + 32];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", root);
    uint8_t *tool = NULL;
    uint32_t tool_length = 0;
    bool setup = application && session && root_ok &&
                 app_test_context_request(root, root, &context, &context_length) &&
                 app_test_tool_request("index_repository", args, &tool, &tool_length);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    if (setup) {
        setup = app_test_request(&callbacks, session, context, context_length, &response,
                                 &response_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
        free(response);
        response = NULL;
        response_length = 0;
    }
    cbm_daemon_runtime_application_status_t status =
        setup
            ? app_test_request(&callbacks, session, tool, tool_length, &response, &response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    bool passed_through = response && response_length > 0 &&
                          strstr((char *)response, "over_memory_budget") != NULL &&
                          strstr((char *)response, "\"isError\":true") != NULL;
    free(response);
    free(context);
    free(tool);
    if (session) {
        callbacks.session_cancel(callbacks.context, session);
        callbacks.session_close(callbacks.context, session);
    }
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);
    (void)cbm_rmdir(root);

    ASSERT_TRUE(setup);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(passed_through);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    ASSERT_TRUE(stopped);
    PASS();
}

/* RED on the former void destruction contract: free could retain an
 * application with live owners, but the daemon host had no way to observe that
 * refusal and freed the application's borrowed dependencies anyway. */
TEST(daemon_application_free_reports_retained_live_ownership) {
    cbm_daemon_application_t *application = cbm_daemon_application_new(NULL);
    bool created = application != NULL;
    bool mutation_held = application && cbm_daemon_application_project_mutation_try_begin(
                                            application, "free-contract");
    bool freed_while_busy =
        application && mutation_held && cbm_daemon_application_free_with_timeout(application, 0);
    bool retained_usable = application && mutation_held && !freed_while_busy &&
                           cbm_daemon_application_active_jobs(application) == 0;
    if (retained_usable) {
        cbm_daemon_application_project_mutation_end(application, "free-contract");
    }
    bool freed_after_release = retained_usable && cbm_daemon_application_free_with_timeout(
                                                      application, APP_TEST_TIMEOUT_MS);

    ASSERT_TRUE(created);
    ASSERT_TRUE(mutation_held);
    ASSERT_FALSE(freed_while_busy);
    ASSERT_TRUE(retained_usable);
    ASSERT_TRUE(freed_after_release);
    PASS();
}

TEST(daemon_application_tool_error_is_failed_job_even_after_clean_worker_exit) {
    const char *responses[] = {
        "{\"content\":[{\"type\":\"text\",\"text\":\"indexed\"}],\"isError\":false}",
        ("{\"content\":[{\"type\":\"text\",\"text\":\"aborted_previous_preserved\"}],\"isError\":"
         "true}"),
        "{\"content\":[{\"type\":\"text\",\"text\":\"persist_failed\"}],\"isError\":true}",
        "{\"error\":\"malformed worker response\"}",
    };
    for (size_t i = 0; i < sizeof(responses) / sizeof(responses[0]); i++) {
        app_fake_worker_context_t fake;
        app_fake_worker_context_init(&fake);
        atomic_store(&fake.scripted, true);
        fake.outcomes[0] = CBM_PROC_CLEAN;
        fake.responses[0] = responses[i];
        cbm_daemon_application_worker_ops_t worker_ops = {
            .context = &fake,
            .start = app_fake_worker_start,
            .poll = app_fake_worker_poll,
            .cancel = app_fake_worker_cancel,
            .log_path = app_fake_worker_log_path,
            .destroy = app_fake_worker_destroy,
        };
        cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
        cbm_daemon_application_t *application = cbm_daemon_application_new(&config);
        int result = application ? cbm_daemon_application_index(application, "tool-error-fixture",
                                                                cbm_tmpdir())
                                 : -1;
        bool stopped =
            application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
        cbm_daemon_application_free(application);
        ASSERT_NOT_NULL(application);
        ASSERT_TRUE(stopped);
        if (i == 0) {
            ASSERT_EQ(result, 0);
        } else {
            ASSERT_LT(result, 0);
        }
        /* An honestly reported tool error must not cause crash recovery loops. */
        ASSERT_EQ(atomic_load(&fake.starts), 1);
        ASSERT_EQ(atomic_load(&fake.destroys), 1);
    }
    PASS();
}

TEST(daemon_application_rejects_clean_exit_when_process_tree_is_not_contained) {
    app_fake_worker_context_t fake;
    app_fake_worker_context_init(&fake);
    atomic_store(&fake.allow_completion, true);
    atomic_store(&fake.unsafe_clean, true);
    cbm_daemon_application_worker_ops_t worker_ops = {
        .context = &fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.worker_ops = &worker_ops};
    cbm_daemon_application_t *application = cbm_daemon_application_new(&config);

    int result = application ? cbm_daemon_application_index(application, "unsafe-clean-project",
                                                            cbm_tmpdir())
                             : -1;
    bool stopped = application && cbm_daemon_application_shutdown(application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(application);

    ASSERT_NOT_NULL(application);
    ASSERT_LT(result, 0);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(atomic_load(&fake.starts), 1);
    ASSERT_EQ(atomic_load(&fake.destroys), 1);
    PASS();
}

/* #1375: a reply too large to frame must become a JSON-RPC ERROR, not a
 * transport failure.
 *
 * Why this matters more than it looks: the frontend worker cannot tell a
 * rejected oversized frame from a dead socket, and for a dead socket it
 * deliberately _Exit()s the process (closing the kernel IPC handle is the only
 * portable way to cancel daemon session ownership from a thread blocked in
 * stdio). So passing an oversized reply DOWN to the transport killed the whole
 * server — every tool gone for the rest of the session, exit=1, empty stderr.
 * The substitution therefore has to happen here, at the layer that still holds
 * the request id.
 *
 * Reproduced end-to-end before fixing, on a 20k-node fixture: LIMIT 10000 ->
 * 8,529,990 bytes ok; LIMIT 20000 -> SERVER DIED exit=1. After: the same query
 * returns this error and a follow-up query on the SAME session succeeds. */
TEST(daemon_application_oversized_reply_is_a_jsonrpc_error_not_a_death) {
    cbm_jsonrpc_request_t request = {0};
    request.has_id = true;
    request.id = 42;

    /* A reply that FITS must pass through byte-identical — the guard must not
     * touch the overwhelming majority of replies. */
    char *small = strdup("{\"jsonrpc\":\"2.0\",\"id\":42,\"result\":{}}");
    ASSERT_NOT_NULL(small);
    char *kept = cbm_daemon_application_framable_response_for_test(small, &request);
    ASSERT_TRUE(kept == small); /* same pointer: untouched */
    ASSERT_STR_EQ(kept, "{\"jsonrpc\":\"2.0\",\"id\":42,\"result\":{}}");
    free(kept);

    /* A reply that CANNOT be framed must come back as a JSON-RPC error instead.
     * Passing it on is what killed the server: the frontend worker cannot tell a
     * rejected oversized frame from a dead socket, and for a dead socket it
     * deliberately _Exit()s the process — so every tool on that server was gone
     * for the rest of the session, with exit=1 and an empty stderr (#1375).
     * Reproduced end-to-end on a 20k-node fixture before fixing: LIMIT 10000 ->
     * 8,529,990 bytes ok, LIMIT 20000 -> SERVER DIED. After: the same query
     * returns this error and a follow-up query on the SAME session succeeds. */
    size_t oversized = (size_t)CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX + 1U;
    char *big = malloc(oversized + 1U);
    ASSERT_NOT_NULL(big);
    memset(big, 'x', oversized);
    big[oversized] = '\0';

    char *replaced = cbm_daemon_application_framable_response_for_test(big, &request);
    ASSERT_NOT_NULL(replaced);
    ASSERT_TRUE(replaced != big); /* substituted, not passed through */

    /* The replacement must itself fit, or it reproduces the bug it replaces. */
    ASSERT_TRUE(strlen(replaced) <= (size_t)CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX);
    /* ...and carry the caller's id, or the client cannot match reply to request. */
    ASSERT_NOT_NULL(strstr(replaced, "\"error\""));
    ASSERT_NOT_NULL(strstr(replaced, "\"id\":42"));
    ASSERT_NOT_NULL(strstr(replaced, "-32603"));
    /* ...and say what happened and what to do: the failure it replaces was a
     * SILENT exit, so an opaque "internal error" would be no improvement. */
    ASSERT_NOT_NULL(strstr(replaced, "response too large"));
    ASSERT_NOT_NULL(strstr(replaced, "LIMIT"));
    free(replaced);

    /* An unparseable message has no id to echo, but must still yield an error
     * rather than NULL — NULL is turned back into a hard failure by the caller. */
    char *big2 = malloc(oversized + 1U);
    ASSERT_NOT_NULL(big2);
    memset(big2, 'y', oversized);
    big2[oversized] = '\0';
    char *anonymous = cbm_daemon_application_framable_response_for_test(big2, NULL);
    ASSERT_NOT_NULL(anonymous);
    ASSERT_NOT_NULL(strstr(anonymous, "\"error\""));
    free(anonymous);
    PASS();
}

/* One directory is one root for the job registry. The auto-index job spells
 * repo_path the way the session policy holds it - the platform's native form,
 * backslashes on Windows - while an explicit index_repository request arrives
 * in the handler's forward-slash spelling. Compared byte-exact the two never
 * matched on Windows, and the request was refused as an options conflict
 * instead of joining the job already running for its root. The fold runs on
 * every platform, so this binds wherever the suite runs; every other option
 * stays exact. */
TEST(daemon_application_index_args_compare_repo_path_separator_equivalently) {
    ASSERT_TRUE(cbm_daemon_application_index_args_equal_for_test(
        "{\"repo_path\":\"C:\\\\repos\\\\cbm\"}", "{\"repo_path\":\"C:/repos/cbm\"}"));
    ASSERT_TRUE(cbm_daemon_application_index_args_equal_for_test(
        "{\"repo_path\":\"C:\\\\repos\\\\cbm\",\"mode\":\"full\"}",
        "{\"mode\":\"full\",\"repo_path\":\"C:/repos/cbm\"}"));
    ASSERT_FALSE(cbm_daemon_application_index_args_equal_for_test(
        "{\"repo_path\":\"C:\\\\repos\\\\cbm\"}", "{\"repo_path\":\"C:/repos/cbm2\"}"));
    ASSERT_FALSE(cbm_daemon_application_index_args_equal_for_test(
        "{\"repo_path\":\"C:\\\\repos\\\\cbm\"}", "{\"repo_path\":\"C:/repos/cbm/sub\"}"));
    ASSERT_FALSE(cbm_daemon_application_index_args_equal_for_test(
        "{\"repo_path\":\"C:\\\\repos\\\\cbm\",\"mode\":\"incremental\"}",
        "{\"repo_path\":\"C:/repos/cbm\"}"));
    PASS();
}

/* ── #2144: async index_repository + status polling ─────────────────────────
 *
 * A client with a per-call deadline (Copilot for IntelliJ) gives up on a long
 * synchronous index; its cancel makes the daemon drop the job's last
 * subscriber and cancel the worker, so every retry starts over and a large
 * repository never finishes. async:true starts the job detached from the
 * request and session; status:true polls it. Every wait below is a bounded
 * observation of a held fake worker (never a timing assertion). */

typedef struct {
    app_fake_worker_context_t fake;
    cbm_daemon_application_worker_ops_t ops;
    cbm_daemon_application_t *application;
    cbm_daemon_runtime_application_callbacks_t callbacks;
    char root[APP_TEST_PATH_CAP];
    char *project;
    uint8_t *context;
    uint32_t context_length;
} app_async_fixture_t;

/* stored_config is optional; a test that needs auto_index passes its own. */
static bool app_async_fixture_init_with_config(app_async_fixture_t *fixture, const char *label,
                                               bool permanent, cbm_config_t *stored_config) {
    memset(fixture, 0, sizeof(*fixture));
    app_fake_worker_context_init(&fixture->fake);
    fixture->ops = (cbm_daemon_application_worker_ops_t){
        .context = &fixture->fake,
        .start = app_fake_worker_start,
        .poll = app_fake_worker_poll,
        .cancel = app_fake_worker_cancel,
        .log_path = app_fake_worker_log_path,
        .destroy = app_fake_worker_destroy,
    };
    cbm_daemon_application_config_t config = {.config = stored_config,
                                              .worker_ops = &fixture->ops};
    fixture->application = cbm_daemon_application_new(&config);
    if (!fixture->application) {
        return false;
    }
    /* permanent mirrors `daemon start`; false is the temporary generation an
     * MCP client or one-shot command spawns. */
    cbm_daemon_application_set_permanent(fixture->application, permanent);
    fixture->callbacks = cbm_daemon_application_runtime_callbacks(fixture->application);
    (void)snprintf(fixture->root, sizeof(fixture->root), "%s/cbm-app-%s-XXXXXX", cbm_tmpdir(),
                   label);
    if (!cbm_mkdtemp(fixture->root)) {
        fixture->root[0] = '\0';
        return false;
    }
    fixture->project = cbm_project_name_from_path(fixture->root);
    return fixture->project &&
           app_test_context_request(fixture->root, fixture->root, &fixture->context,
                                    &fixture->context_length);
}

static bool app_async_fixture_init(app_async_fixture_t *fixture, const char *label,
                                   bool permanent) {
    return app_async_fixture_init_with_config(fixture, label, permanent, NULL);
}

static cbm_daemon_runtime_application_session_t *app_async_session(app_async_fixture_t *fixture,
                                                                   cbm_daemon_client_id_t id) {
    cbm_daemon_runtime_application_session_t *session = app_test_open(&fixture->callbacks, id);
    uint8_t *empty = NULL;
    uint32_t empty_length = 0;
    bool ok = session && app_test_request(&fixture->callbacks, session, fixture->context,
                                          fixture->context_length, &empty,
                                          &empty_length) == CBM_DAEMON_RUNTIME_APPLICATION_OK;
    free(empty);
    if (!ok && session) {
        fixture->callbacks.session_close(fixture->callbacks.context, session);
        session = NULL;
    }
    return session;
}

/* One index_repository request on its own thread, so a call that (wrongly)
 * blocks for the whole index cannot hang the suite: the caller observes
 * `done` within the hang-detector budget, then always releases the worker
 * before joining. */
typedef struct {
    app_request_thread_t request;
    uint8_t *tool;
    cbm_thread_t thread;
    bool started;
} app_async_call_t;

static bool app_async_call_start(app_async_fixture_t *fixture, app_async_call_t *call,
                                 cbm_daemon_runtime_application_session_t *session,
                                 cbm_daemon_runtime_application_token_t token,
                                 const char *extra_args) {
    memset(call, 0, sizeof(*call));
    char args[APP_TEST_PATH_CAP + 128];
    (void)snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"%s}", fixture->root,
                   extra_args ? extra_args : "");
    uint32_t tool_length = 0;
    if (!app_test_tool_request("index_repository", args, &call->tool, &tool_length)) {
        return false;
    }
    call->request.callbacks = fixture->callbacks;
    call->request.session = session;
    call->request.request_token = token;
    call->request.request = call->tool;
    call->request.request_length = tool_length;
    atomic_init(&call->request.done, false);
    call->started = cbm_thread_create(&call->thread, 0, app_request_thread, &call->request) == 0;
    return call->started;
}

static const char *app_async_call_response(app_async_call_t *call) {
    return call->request.response ? (const char *)call->request.response : "";
}

static void app_async_call_join(app_async_call_t *call) {
    if (call->started) {
        (void)cbm_thread_join(&call->thread);
        call->started = false;
    }
}

static void app_async_call_free(app_async_call_t *call) {
    app_async_call_join(call);
    free(call->request.response);
    free(call->tool);
    memset(call, 0, sizeof(*call));
}

/* A request that must return promptly (status, validation, async start). */
static char *app_async_call_now(app_async_fixture_t *fixture,
                                cbm_daemon_runtime_application_session_t *session,
                                const char *extra_args) {
    app_async_call_t call;
    memset(&call, 0, sizeof(call));
    char *response = NULL;
    if (app_async_call_start(fixture, &call, session, CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID,
                             extra_args) &&
        app_wait_for_atomic_bool(&call.request.done, true)) {
        response = strdup(app_async_call_response(&call));
    }
    /* Never strand a request thread that blocked on the held worker. */
    if (call.started && !atomic_load(&call.request.done)) {
        atomic_store(&fixture->fake.allow_completion, true);
    }
    app_async_call_free(&call);
    return response;
}

static bool app_async_fixture_finish(app_async_fixture_t *fixture) {
    atomic_store(&fixture->fake.allow_completion, true);
    bool stopped = fixture->application &&
                   cbm_daemon_application_shutdown(fixture->application, APP_TEST_TIMEOUT_MS);
    cbm_daemon_application_free(fixture->application);
    free(fixture->context);
    free(fixture->project);
    if (fixture->root[0]) {
        (void)cbm_rmdir(fixture->root);
    }
    return stopped;
}

static bool app_async_contains(const char *text, const char *needle) {
    return text && strstr(text, needle) != NULL;
}

TEST(daemon_application_async_index_returns_before_completion_and_status_polls) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "async-poll", true);
    cbm_daemon_runtime_application_session_t *session =
        setup ? app_async_session(&fixture, 7101) : NULL;

    /* The worker is held: a blocking call cannot return until it is released. */
    char *started = session ? app_async_call_now(&fixture, session, ",\"async\":true") : NULL;
    bool worker_running = started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    char *running =
        worker_running ? app_async_call_now(&fixture, session, ",\"status\":true") : NULL;
    atomic_store(&fixture.fake.allow_completion, true);
    bool drained = running && app_wait_for_active_jobs(fixture.application, 0);
    char *finished = drained ? app_async_call_now(&fixture, session, ",\"status\":true") : NULL;
    int cancels = atomic_load(&fixture.fake.cancels);
    if (session) {
        fixture.callbacks.session_close(fixture.callbacks.context, session);
    }
    bool stopped = app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_NOT_NULL(session);
    ASSERT_NOT_NULL(started);
    ASSERT_TRUE(app_async_contains(started, "\"async\":true"));
    ASSERT_FALSE(app_async_contains(started, "\"isError\":true"));
    ASSERT_TRUE(worker_running);
    ASSERT_NOT_NULL(running);
    ASSERT_TRUE(app_async_contains(running, "\"state\":\"running\""));
    ASSERT_TRUE(drained);
    ASSERT_NOT_NULL(finished);
    ASSERT_TRUE(app_async_contains(finished, "\"state\":\"succeeded\""));
    ASSERT_TRUE(app_async_contains(finished, "\"finished_at\""));
    ASSERT_EQ(cancels, 0);
    ASSERT_EQ(atomic_load(&fixture.fake.starts), 1);
    ASSERT_TRUE(stopped);
    free(started);
    free(running);
    free(finished);
    PASS();
}

/* The async job belongs to the daemon, not to the session that started it:
 * closing that session (the client gave up and went away) leaves the worker
 * running while another session still keeps this daemon generation alive. */
TEST(daemon_application_async_index_survives_requesting_session_close) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "async-survive", false);
    cbm_daemon_runtime_application_session_t *starter =
        setup ? app_async_session(&fixture, 7201) : NULL;
    cbm_daemon_runtime_application_session_t *observer =
        starter ? app_async_session(&fixture, 7202) : NULL;
    char *started = observer ? app_async_call_now(&fixture, starter, ",\"async\":true") : NULL;
    bool worker_running = started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    if (worker_running) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, starter);
        fixture.callbacks.session_close(fixture.callbacks.context, starter);
        starter = NULL;
    }
    int cancels_after_close = atomic_load(&fixture.fake.cancels);
    size_t jobs_after_close = cbm_daemon_application_active_jobs(fixture.application);
    atomic_store(&fixture.fake.allow_completion, true);
    bool drained = worker_running && app_wait_for_active_jobs(fixture.application, 0);
    char *finished = drained ? app_async_call_now(&fixture, observer, ",\"status\":true") : NULL;
    if (starter) {
        fixture.callbacks.session_close(fixture.callbacks.context, starter);
    }
    if (observer) {
        fixture.callbacks.session_close(fixture.callbacks.context, observer);
    }
    bool stopped = app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_NOT_NULL(observer);
    ASSERT_TRUE(app_async_contains(started, "\"async\":true"));
    ASSERT_TRUE(worker_running);
    ASSERT_EQ(cancels_after_close, 0);
    ASSERT_EQ(jobs_after_close, 1);
    ASSERT_TRUE(drained);
    ASSERT_TRUE(app_async_contains(finished, "\"state\":\"succeeded\""));
    ASSERT_EQ(atomic_load(&fixture.fake.cancels), 0);
    ASSERT_TRUE(stopped);
    free(started);
    free(finished);
    PASS();
}

/* Regression guard for the unchanged synchronous contract, in the exact
 * shape of the test above: the same close with a SYNC caller still cancels
 * the worker once its last subscriber is gone, even though another session
 * keeps the daemon generation alive. */
TEST(daemon_application_sync_index_still_cancels_on_last_subscriber_close) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "sync-cancel", false);
    cbm_daemon_runtime_application_session_t *starter =
        setup ? app_async_session(&fixture, 7301) : NULL;
    cbm_daemon_runtime_application_session_t *observer =
        starter ? app_async_session(&fixture, 7302) : NULL;
    app_async_call_t call;
    memset(&call, 0, sizeof(call));
    bool call_started =
        observer && app_async_call_start(&fixture, &call, starter, UINT64_C(7303), NULL);
    bool worker_running = call_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    if (worker_running) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, starter);
    }
    bool cancelled = worker_running && app_wait_for_atomic_int(&fixture.fake.cancels, 1);
    if (call_started) {
        if (!atomic_load(&call.request.done)) {
            atomic_store(&fixture.fake.allow_completion, true);
        }
        app_async_call_join(&call);
    }
    cbm_daemon_runtime_application_status_t status = call.request.status;
    if (call_started) {
        app_async_call_free(&call);
    }
    if (starter) {
        fixture.callbacks.session_close(fixture.callbacks.context, starter);
    }
    if (observer) {
        fixture.callbacks.session_close(fixture.callbacks.context, observer);
    }
    bool stopped = app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(call_started);
    ASSERT_TRUE(worker_running);
    ASSERT_TRUE(cancelled);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED);
    ASSERT_TRUE(stopped);
    PASS();
}

TEST(daemon_application_async_and_status_validation_errors) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "async-validate", false);
    cbm_daemon_runtime_application_session_t *session =
        setup ? app_async_session(&fixture, 7401) : NULL;
    char *both =
        session ? app_async_call_now(&fixture, session, ",\"async\":true,\"status\":true") : NULL;
    char *not_bool = session ? app_async_call_now(&fixture, session, ",\"async\":\"yes\"") : NULL;
    char *cross = session
                      ? app_async_call_now(&fixture, session,
                                           ",\"async\":true,\"mode\":\"cross-repo-intelligence\"")
                      : NULL;
    /* Nothing was ever indexed here and no job ran: status must say so, not
     * report an empty success. */
    char *unknown = session ? app_async_call_now(&fixture, session, ",\"status\":true") : NULL;
    int starts = atomic_load(&fixture.fake.starts);
    if (session) {
        fixture.callbacks.session_close(fixture.callbacks.context, session);
    }
    bool stopped = app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(app_async_contains(both, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(both, "exclusive"));
    ASSERT_TRUE(app_async_contains(not_bool, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(not_bool, "must be booleans"));
    ASSERT_TRUE(app_async_contains(cross, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(cross, "cross-repo-intelligence"));
    ASSERT_TRUE(app_async_contains(unknown, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(unknown, "no index job or index is known"));
    ASSERT_EQ(starts, 0);
    ASSERT_TRUE(stopped);
    free(both);
    free(not_bool);
    free(cross);
    free(unknown);
    PASS();
}

/* Cut-short advice (a): a synchronous caller whose job is cancelled out from
 * under it (here: the daemon stops) receives the async alternative in the
 * cancellation text it is actually delivered. */
TEST(daemon_application_cancelled_sync_index_reply_offers_async) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "sync-hint", false);
    cbm_daemon_runtime_application_session_t *session =
        setup ? app_async_session(&fixture, 7501) : NULL;
    app_async_call_t call;
    memset(&call, 0, sizeof(call));
    bool call_started =
        session && app_async_call_start(&fixture, &call, session, UINT64_C(7502), NULL);
    bool worker_running = call_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    /* Shutdown cancels the job but not the waiting request, so the waiter is
     * handed the job's cancellation reply. */
    bool stopped =
        worker_running && cbm_daemon_application_shutdown(fixture.application, APP_TEST_TIMEOUT_MS);
    if (call_started && !atomic_load(&call.request.done)) {
        atomic_store(&fixture.fake.allow_completion, true);
    }
    if (call_started) {
        app_async_call_join(&call);
    }
    cbm_daemon_runtime_application_status_t status = call.request.status;
    char *reply = call_started ? strdup(app_async_call_response(&call)) : NULL;
    if (call_started) {
        app_async_call_free(&call);
    }
    if (session) {
        fixture.callbacks.session_close(fixture.callbacks.context, session);
    }
    (void)app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(worker_running);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(app_async_contains(reply, "cancelled"));
    ASSERT_TRUE(app_async_contains(reply, "async: true"));
    ASSERT_TRUE(app_async_contains(reply, "status: true"));
    free(reply);
    PASS();
}

/* Cut-short advice (b): the Copilot-deadline case. The client cancels its
 * synchronous call, which never sees a reply; the NEXT status call and the
 * NEXT index_repository call for that project carry the advice, once. */
TEST(daemon_application_cut_short_sync_index_advice_reaches_next_call) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "sync-next", false);
    cbm_daemon_runtime_application_session_t *session =
        setup ? app_async_session(&fixture, 7601) : NULL;
    app_async_call_t call;
    memset(&call, 0, sizeof(call));
    cbm_daemon_runtime_application_token_t token = UINT64_C(7602);
    bool call_started = session && app_async_call_start(&fixture, &call, session, token, NULL);
    bool worker_running = call_started && app_wait_for_atomic_int(&fixture.fake.starts, 1);
    if (worker_running) {
        fixture.callbacks.request_cancel(fixture.callbacks.context, session, token);
    }
    bool cancelled_returned = worker_running && app_wait_for_atomic_bool(&call.request.done, true);
    if (call_started && !atomic_load(&call.request.done)) {
        atomic_store(&fixture.fake.allow_completion, true);
    }
    if (call_started) {
        app_async_call_free(&call);
    }
    bool drained = cancelled_returned && app_wait_for_active_jobs(fixture.application, 0);
    char *status = drained ? app_async_call_now(&fixture, session, ",\"status\":true") : NULL;
    /* Every later worker completes at once. */
    atomic_store(&fixture.fake.allow_completion, true);
    char *next = status ? app_async_call_now(&fixture, session, NULL) : NULL;
    char *after = next ? app_async_call_now(&fixture, session, NULL) : NULL;
    if (session) {
        fixture.callbacks.session_close(fixture.callbacks.context, session);
    }
    bool stopped = app_async_fixture_finish(&fixture);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(worker_running);
    ASSERT_TRUE(cancelled_returned);
    ASSERT_TRUE(drained);
    ASSERT_TRUE(app_async_contains(status, "\"state\":\"cancelled\""));
    ASSERT_TRUE(app_async_contains(status, "\"notice\""));
    ASSERT_TRUE(app_async_contains(status, "async: true"));
    ASSERT_TRUE(app_async_contains(next, "indexed"));
    ASSERT_TRUE(app_async_contains(next, "\"notice\""));
    ASSERT_TRUE(app_async_contains(next, "cut short"));
    ASSERT_TRUE(app_async_contains(after, "indexed"));
    ASSERT_FALSE(app_async_contains(after, "\"notice\""));
    ASSERT_TRUE(stopped);
    free(status);
    free(next);
    free(after);
    PASS();
}

/* #2144 user decision: on a temporary daemon, a one-shot `cli` request that is
 * the daemon's only live session is refused async (the daemon would stop and
 * cancel the job as soon as the command exits), while status stays allowed and
 * a long-lived MCP session on the same temporary daemon remains a valid host. */
/* Automatic indexing (session auto-index, watcher re-index) marks its job
 * _cbm_background so the worker leaves CPU headroom. The marker picks the
 * worker count, never what is indexed, so an explicit index_repository for the
 * same root still JOINS the automatic job already running for it, the contract
 * the repo_path fold above restored, instead of being refused as an options
 * conflict. The worker is held, so the join is observed while the job runs. */
TEST(daemon_application_explicit_index_joins_running_auto_index_job) {
    app_env_backup_t cache_environment;
    bool cache_saved = app_env_backup_capture(&cache_environment, "CBM_CACHE_DIR");
    char cache[APP_TEST_PATH_CAP];
    (void)snprintf(cache, sizeof(cache), "%s/cbm-app-auto-join-cache-XXXXXX", cbm_tmpdir());
    bool cache_ready =
        cache_saved && cbm_mkdtemp(cache) != NULL && cbm_setenv("CBM_CACHE_DIR", cache, 1) == 0;
    cbm_config_t *stored_config = cache_ready ? cbm_config_open(cache) : NULL;
    bool config_ready = stored_config &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_INDEX, "true") == 0 &&
                        cbm_config_set(stored_config, CBM_CONFIG_AUTO_WATCH, "false") == 0;
    app_async_fixture_t fixture;
    bool setup = config_ready &&
                 app_async_fixture_init_with_config(&fixture, "auto-join", true, stored_config);

    cbm_daemon_runtime_application_session_t *automatic =
        setup ? app_test_open(&fixture.callbacks, 7801) : NULL;
    bool auto_started = automatic &&
                        app_test_initialize_profile(&fixture.callbacks, automatic, fixture.root,
                                                    CBM_MCP_TOOL_PROFILE_ALL, NULL, NULL) &&
                        app_wait_for_atomic_int(&fixture.fake.starts, 1);
    /* args_json is published by the args_captured release store; the
     * background_requests slot is written after it, so read the args. */
    bool auto_marked = auto_started &&
                       app_wait_for_atomic_bool(&fixture.fake.args_captured[0], true) &&
                       cbm_mcp_get_bool_arg(fixture.fake.args_json[0], "_cbm_background");

    cbm_daemon_runtime_application_session_t *explicit_session =
        auto_marked ? app_async_session(&fixture, 7802) : NULL;
    char *joined =
        explicit_session ? app_async_call_now(&fixture, explicit_session, ",\"async\":true") : NULL;
    int starts_while_running = atomic_load(&fixture.fake.starts);
    size_t active_while_running =
        setup ? cbm_daemon_application_active_jobs(fixture.application) : 0;

    if (explicit_session) {
        fixture.callbacks.session_close(fixture.callbacks.context, explicit_session);
    }
    if (automatic) {
        fixture.callbacks.session_cancel(fixture.callbacks.context, automatic);
        fixture.callbacks.session_close(fixture.callbacks.context, automatic);
    }
    bool stopped = !setup || app_async_fixture_finish(&fixture);
    cbm_config_close(stored_config);
    bool cleaned = !cache_ready || th_rmtree(cache) == 0;
    bool cache_restored = app_env_backup_restore(&cache_environment);

    ASSERT_TRUE(cache_ready);
    ASSERT_TRUE(config_ready);
    ASSERT_TRUE(setup);
    ASSERT_TRUE(auto_started);
    ASSERT_TRUE(auto_marked);
    ASSERT_NOT_NULL(explicit_session);
    ASSERT_NOT_NULL(joined);
    ASSERT_FALSE(app_async_contains(joined, "different options"));
    ASSERT_FALSE(app_async_contains(joined, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(joined, "\"joined\":true"));
    ASSERT_EQ(starts_while_running, 1);
    ASSERT_EQ(active_while_running, 1);
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(cleaned);
    ASSERT_TRUE(cache_restored);
    free(joined);
    PASS();
}

TEST(daemon_application_async_refused_for_lone_one_shot_client_of_temporary_daemon) {
    app_async_fixture_t fixture;
    bool setup = app_async_fixture_init(&fixture, "async-refuse", false);
    cbm_daemon_runtime_application_session_t *session =
        setup ? app_async_session(&fixture, 7701) : NULL;
    char *refused = session ? app_async_call_now(&fixture, session, ",\"async\":true") : NULL;
    int starts_after_refusal = atomic_load(&fixture.fake.starts);
    char *status = refused ? app_async_call_now(&fixture, session, ",\"status\":true") : NULL;

    /* Same temporary daemon, same lone session, but the MCP channel. */
    char message[APP_TEST_PATH_CAP + 256];
    (void)snprintf(message, sizeof(message),
                   "{\"jsonrpc\":\"2.0\",\"id\":7702,\"method\":\"tools/call\",\"params\":{"
                   "\"name\":\"index_repository\",\"arguments\":{\"repo_path\":\"%s\","
                   "\"async\":true}}}",
                   fixture.root);
    uint8_t *mcp_request = NULL;
    uint32_t mcp_request_length = 0;
    uint8_t *mcp_response = NULL;
    uint32_t mcp_response_length = 0;
    cbm_daemon_runtime_application_status_t mcp_status =
        status && app_test_text_request(CBM_DAEMON_APPLICATION_REQUEST_MCP, message, &mcp_request,
                                        &mcp_request_length)
            ? app_test_request(&fixture.callbacks, session, mcp_request, mcp_request_length,
                               &mcp_response, &mcp_response_length)
            : CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    bool worker_started = mcp_status == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
                          app_wait_for_atomic_int(&fixture.fake.starts, 1);
    int cancels_while_hosted = atomic_load(&fixture.fake.cancels);
    atomic_store(&fixture.fake.allow_completion, true);
    bool drained = worker_started && app_wait_for_active_jobs(fixture.application, 0);
    if (session) {
        fixture.callbacks.session_close(fixture.callbacks.context, session);
    }
    bool stopped = app_async_fixture_finish(&fixture);
    char *mcp_text = mcp_response ? strdup((const char *)mcp_response) : NULL;
    free(mcp_response);
    free(mcp_request);

    ASSERT_TRUE(setup);
    ASSERT_NOT_NULL(session);
    ASSERT_TRUE(app_async_contains(refused, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(refused, "daemon start"));
    ASSERT_EQ(starts_after_refusal, 0);
    ASSERT_NOT_NULL(status);
    ASSERT_FALSE(app_async_contains(status, "daemon start"));
    ASSERT_EQ(mcp_status, CBM_DAEMON_RUNTIME_APPLICATION_OK);
    ASSERT_TRUE(app_async_contains(mcp_text, "\\\"async\\\":true"));
    ASSERT_FALSE(app_async_contains(mcp_text, "daemon start"));
    ASSERT_TRUE(worker_started);
    ASSERT_EQ(cancels_while_hosted, 0);
    ASSERT_TRUE(drained);
    ASSERT_TRUE(stopped);
    free(refused);
    free(status);
    free(mcp_text);
    PASS();
}

/* ── #2134 x #2144: the unnamed status poll resolves the start's key ────────
 *
 * An unnamed index_repository of a root that another indexed project already
 * owns adopts that owner's name (#2134), so the daemon keys the async job by
 * it. The async reply tells the client to poll "with the same repo_path and
 * status: true"; that unnamed poll must resolve the same key (owner first,
 * then path-derived; several owners fail loudly), or it never finds the job
 * it just started. Owners are real project databases in a private cache; the
 * held fake worker never writes one, so the seeded state is all there is. */

enum { APP_OWNER_CANONICAL_CAP = 4096 }; /* cbm_canonical_path needs >= 4096 */

typedef struct {
    char cache[APP_TEST_PATH_CAP];
    char canonical_root[APP_OWNER_CANONICAL_CAP];
    char *saved_cache;
    bool had_cache;
    bool cache_set;
    app_async_fixture_t fixture;
    cbm_daemon_runtime_application_session_t *session;
} app_owner_fixture_t;

typedef struct {
    char *started;
    char *running;
    char *finished;
    bool worker_running;
    bool drained;
} app_owner_run_t;

static bool app_owner_fixture_init(app_owner_fixture_t *owner, const char *label) {
    memset(owner, 0, sizeof(*owner));
    const char *old_cache = getenv("CBM_CACHE_DIR");
    owner->had_cache = old_cache != NULL;
    owner->saved_cache = old_cache ? strdup(old_cache) : NULL;
    (void)snprintf(owner->cache, sizeof(owner->cache), "%s/cbm-app-owner-cache-XXXXXX",
                   cbm_tmpdir());
    if ((owner->had_cache && !owner->saved_cache) || !cbm_mkdtemp(owner->cache)) {
        owner->cache[0] = '\0';
        return false;
    }
    owner->cache_set = cbm_setenv("CBM_CACHE_DIR", owner->cache, 1) == 0;
    if (!owner->cache_set || !app_async_fixture_init(&owner->fixture, label, true) ||
        !cbm_canonical_path(owner->fixture.root, owner->canonical_root,
                            sizeof(owner->canonical_root))) {
        return false;
    }
    /* Stored root_path values use forward slashes on every platform. */
    cbm_normalize_path_sep(owner->canonical_root);
    return true;
}

/* One indexed project whose stored root is this fixture's root. */
static bool app_owner_seed(const app_owner_fixture_t *owner, const char *project) {
    char path[APP_TEST_PATH_CAP];
    int written = snprintf(path, sizeof(path), "%s/%s.db", owner->cache, project);
    if (written <= 0 || (size_t)written >= sizeof(path)) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path(path);
    bool seeded =
        store && cbm_store_upsert_project(store, project, owner->canonical_root) == CBM_STORE_OK;
    cbm_store_close(store);
    return seeded;
}

/* An unnamed async start, then unnamed status polls naming the same
 * repo_path: one while the held worker runs, one after it drained. */
static void app_owner_run(app_owner_fixture_t *owner, app_owner_run_t *run) {
    memset(run, 0, sizeof(*run));
    app_async_fixture_t *fixture = &owner->fixture;
    run->started = app_async_call_now(fixture, owner->session, ",\"async\":true");
    run->worker_running = run->started && !app_async_contains(run->started, "\"isError\":true") &&
                          app_wait_for_atomic_int(&fixture->fake.starts, 1);
    run->running = app_async_call_now(fixture, owner->session, ",\"status\":true");
    atomic_store(&fixture->fake.allow_completion, true);
    run->drained = run->worker_running && app_wait_for_active_jobs(fixture->application, 0);
    run->finished =
        run->drained ? app_async_call_now(fixture, owner->session, ",\"status\":true") : NULL;
}

static void app_owner_run_free(app_owner_run_t *run) {
    free(run->started);
    free(run->running);
    free(run->finished);
    memset(run, 0, sizeof(*run));
}

static bool app_owner_fixture_finish(app_owner_fixture_t *owner) {
    if (owner->session) {
        owner->fixture.callbacks.session_close(owner->fixture.callbacks.context, owner->session);
        owner->session = NULL;
    }
    bool stopped = app_async_fixture_finish(&owner->fixture);
    if (owner->cache_set) {
        if (owner->had_cache) {
            (void)cbm_setenv("CBM_CACHE_DIR", owner->saved_cache, 1);
        } else {
            (void)cbm_unsetenv("CBM_CACHE_DIR");
        }
    }
    free(owner->saved_cache);
    owner->saved_cache = NULL;
    if (owner->cache[0]) {
        (void)th_rmtree(owner->cache);
    }
    return stopped;
}

static bool app_owner_names_project(const char *response, const char *project) {
    char needle[APP_TEST_PATH_CAP];
    int written = snprintf(needle, sizeof(needle), "\"project\":\"%s\"", project);
    return written > 0 && (size_t)written < sizeof(needle) && app_async_contains(response, needle);
}

TEST(daemon_application_unnamed_status_finds_async_job_of_root_owner_issue2134) {
    app_owner_fixture_t owner;
    bool setup =
        app_owner_fixture_init(&owner, "owner-poll") && app_owner_seed(&owner, "owned-2134s");
    owner.session = setup ? app_async_session(&owner.fixture, 7801) : NULL;
    bool session_opened = owner.session != NULL;
    app_owner_run_t run;
    memset(&run, 0, sizeof(run));
    if (session_opened) {
        app_owner_run(&owner, &run);
    }
    int cancels = atomic_load(&owner.fixture.fake.cancels);
    bool stopped = app_owner_fixture_finish(&owner);
    if (!app_async_contains(run.running, "\"state\":\"running\"")) {
        fprintf(stderr, "  [2134x2144] unnamed status missed the owner's job: %.400s\n",
                run.running ? run.running : "(null)");
    }

    ASSERT_TRUE(setup);
    ASSERT_TRUE(session_opened);
    /* #2134: the unnamed start adopted the owner; the daemon keyed its job so. */
    ASSERT_TRUE(app_owner_names_project(run.started, "owned-2134s"));
    ASSERT_TRUE(run.worker_running);
    /* The unnamed poll with the same repo_path reports that live job ... */
    ASSERT_FALSE(app_async_contains(run.running, "\"isError\":true"));
    ASSERT_TRUE(app_owner_names_project(run.running, "owned-2134s"));
    ASSERT_TRUE(app_async_contains(run.running, "\"state\":\"running\""));
    /* ... and, once drained, the outcome recorded under the same key. */
    ASSERT_TRUE(run.drained);
    ASSERT_TRUE(app_owner_names_project(run.finished, "owned-2134s"));
    ASSERT_TRUE(app_async_contains(run.finished, "\"state\":\"succeeded\""));
    ASSERT_EQ(cancels, 0);
    ASSERT_TRUE(stopped);
    app_owner_run_free(&run);
    PASS();
}

/* Control: the path-derived key is untouched where #2134 keeps it - a root no
 * other project owns, and a root whose path-derived project exists even though
 * a named twin shares it. Start and poll name the same project either way. */
TEST(daemon_application_unnamed_status_keeps_path_derived_key_issue2134) {
    app_owner_fixture_t fresh;
    bool fresh_setup = app_owner_fixture_init(&fresh, "owner-fresh");
    fresh.session = fresh_setup ? app_async_session(&fresh.fixture, 7811) : NULL;
    char *fresh_project = fresh.fixture.project ? strdup(fresh.fixture.project) : NULL;
    app_owner_run_t fresh_run;
    memset(&fresh_run, 0, sizeof(fresh_run));
    if (fresh.session) {
        app_owner_run(&fresh, &fresh_run);
    }
    bool fresh_stopped = app_owner_fixture_finish(&fresh);

    app_owner_fixture_t twin;
    bool twin_setup = app_owner_fixture_init(&twin, "owner-twin") && twin.fixture.project &&
                      app_owner_seed(&twin, twin.fixture.project) &&
                      app_owner_seed(&twin, "twin-2134s");
    twin.session = twin_setup ? app_async_session(&twin.fixture, 7812) : NULL;
    char *twin_project = twin.fixture.project ? strdup(twin.fixture.project) : NULL;
    app_owner_run_t twin_run;
    memset(&twin_run, 0, sizeof(twin_run));
    if (twin.session) {
        app_owner_run(&twin, &twin_run);
    }
    bool twin_stopped = app_owner_fixture_finish(&twin);

    ASSERT_TRUE(fresh_setup);
    ASSERT_NOT_NULL(fresh_project);
    ASSERT_TRUE(app_owner_names_project(fresh_run.started, fresh_project));
    ASSERT_TRUE(fresh_run.worker_running);
    ASSERT_TRUE(app_owner_names_project(fresh_run.running, fresh_project));
    ASSERT_TRUE(app_async_contains(fresh_run.running, "\"state\":\"running\""));
    ASSERT_TRUE(app_async_contains(fresh_run.finished, "\"state\":\"succeeded\""));
    ASSERT_TRUE(fresh_stopped);

    ASSERT_TRUE(twin_setup);
    ASSERT_NOT_NULL(twin_project);
    ASSERT_TRUE(app_owner_names_project(twin_run.started, twin_project));
    ASSERT_FALSE(app_owner_names_project(twin_run.started, "twin-2134s"));
    ASSERT_TRUE(twin_run.worker_running);
    ASSERT_TRUE(app_owner_names_project(twin_run.running, twin_project));
    ASSERT_TRUE(app_async_contains(twin_run.running, "\"state\":\"running\""));
    ASSERT_TRUE(app_async_contains(twin_run.finished, "\"state\":\"succeeded\""));
    ASSERT_TRUE(twin_stopped);
    free(fresh_project);
    free(twin_project);
    app_owner_run_free(&fresh_run);
    app_owner_run_free(&twin_run);
    PASS();
}

/* Control: several owners and no path-derived project is ambiguous. The start
 * still refuses and names them without spawning a worker, and the poll gives
 * the same loud error instead of guessing (or pointing at a path-derived
 * project nobody indexes). */
TEST(daemon_application_unnamed_async_and_status_refuse_ambiguous_root_issue2134) {
    app_owner_fixture_t owner;
    bool setup = app_owner_fixture_init(&owner, "owner-ambiguous") &&
                 app_owner_seed(&owner, "first-2134s") && app_owner_seed(&owner, "second-2134s");
    owner.session = setup ? app_async_session(&owner.fixture, 7821) : NULL;
    bool session_opened = owner.session != NULL;
    app_owner_run_t run;
    memset(&run, 0, sizeof(run));
    if (session_opened) {
        app_owner_run(&owner, &run);
    }
    int starts = atomic_load(&owner.fixture.fake.starts);
    bool stopped = app_owner_fixture_finish(&owner);

    ASSERT_TRUE(setup);
    ASSERT_TRUE(session_opened);
    ASSERT_TRUE(app_async_contains(run.started, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(run.started, "several indexed projects share root_path"));
    ASSERT_TRUE(app_async_contains(run.started, "first-2134s"));
    ASSERT_TRUE(app_async_contains(run.started, "second-2134s"));
    ASSERT_FALSE(run.worker_running);
    ASSERT_EQ(starts, 0);
    ASSERT_TRUE(app_async_contains(run.running, "\"isError\":true"));
    ASSERT_TRUE(app_async_contains(run.running, "several indexed projects share root_path"));
    ASSERT_TRUE(app_async_contains(run.running, "first-2134s"));
    ASSERT_TRUE(app_async_contains(run.running, "second-2134s"));
    ASSERT_TRUE(stopped);
    app_owner_run_free(&run);
    PASS();
}

SUITE(daemon_application) {
    RUN_TEST(daemon_application_oversized_reply_is_a_jsonrpc_error_not_a_death);
    RUN_TEST(daemon_application_new_session_does_not_retain_initial_store);
    RUN_TEST(daemon_application_request_cancel_is_scoped_to_exact_token);
    RUN_TEST(daemon_application_requires_immutable_explicit_context);
    RUN_TEST(daemon_application_accepts_utf8_session_context_root);
    RUN_TEST(daemon_application_ui_config_updates_are_masked_and_serialized);
    RUN_TEST(daemon_application_ui_config_rejects_noncanonical_frames);
    RUN_TEST(daemon_application_ui_readiness_proof_is_generation_bound_before_context);
    RUN_TEST(daemon_application_restricted_profile_owns_no_background_surfaces);
    RUN_TEST(daemon_application_hook_context_preserves_event_and_dialect);
    RUN_TEST(daemon_application_mcp_notification_has_no_response);
    RUN_TEST(daemon_application_reference_counts_one_shared_watch);
    RUN_TEST(daemon_application_index_status_reports_watch_issue2167);
    RUN_TEST(daemon_application_index_status_watcher_disabled_issue2167);
    RUN_TEST(daemon_application_index_status_reports_tree_strategy_issue2167);
    RUN_TEST(daemon_application_free_releases_live_watch_once);
    RUN_TEST(daemon_application_prune_clears_logical_watch_for_reregistration);
    RUN_TEST(daemon_application_initialize_coalesces_auto_index_for_full_sessions);
    RUN_TEST(daemon_application_sensitive_root_blocks_auto_index_but_preserves_controls);
    RUN_TEST(daemon_application_sensitive_root_blocks_watch_but_preserves_controls);
    RUN_TEST(daemon_application_permanent_workspace_release_still_ends_watch);
    RUN_TEST(daemon_application_ui_index_accepts_non_ascii_directory);
    RUN_TEST(daemon_application_index_args_compare_repo_path_separator_equivalently);
    RUN_TEST(daemon_application_async_index_returns_before_completion_and_status_polls);
    RUN_TEST(daemon_application_async_index_survives_requesting_session_close);
    RUN_TEST(daemon_application_sync_index_still_cancels_on_last_subscriber_close);
    RUN_TEST(daemon_application_async_and_status_validation_errors);
    RUN_TEST(daemon_application_cancelled_sync_index_reply_offers_async);
    RUN_TEST(daemon_application_cut_short_sync_index_advice_reaches_next_call);
    RUN_TEST(daemon_application_explicit_index_joins_running_auto_index_job);
    RUN_TEST(daemon_application_async_refused_for_lone_one_shot_client_of_temporary_daemon);
    RUN_TEST(daemon_application_unnamed_status_finds_async_job_of_root_owner_issue2134);
    RUN_TEST(daemon_application_unnamed_status_keeps_path_derived_key_issue2134);
    RUN_TEST(daemon_application_unnamed_async_and_status_refuse_ambiguous_root_issue2134);
    RUN_TEST(daemon_application_programmatic_index_injects_resource_policy);
    RUN_TEST(daemon_application_programmatic_index_forwards_set_doc_candidates);
    RUN_TEST(daemon_application_controlled_tool_error_completes_background_observation);
    RUN_TEST(daemon_application_held_attempt_record_lock_never_blocks_other_projects);
    RUN_TEST(daemon_application_watcher_mark_after_terminal_record_keeps_record_finished);
    RUN_TEST(daemon_application_worker_resource_failure_is_structured_and_not_retried);
    RUN_TEST(daemon_application_worker_storage_resource_failure_is_structured_and_not_retried);
    RUN_TEST(daemon_application_auto_index_honors_tracked_file_limit);
    RUN_TEST(daemon_application_auto_index_file_count_handles_literal_metacharacter_path);
    RUN_TEST(daemon_application_auto_index_file_count_supports_non_git_roots);
    RUN_TEST(daemon_application_auto_index_retries_transient_busy_admission);
    RUN_TEST(daemon_application_update_generation_notifies_initial_and_late_sessions_once);
    RUN_TEST(daemon_application_update_generation_retries_worker_start_failure);
    RUN_TEST(daemon_application_update_generation_retries_cancelled_check);
    RUN_TEST(daemon_application_final_disconnect_cancels_and_joins_update_generation);
    RUN_TEST(daemon_application_coalesces_semantically_identical_index_requests);
    RUN_TEST(daemon_application_fresh_request_does_not_reuse_terminal_subscribed_job);
    RUN_TEST(daemon_application_request_cancel_detaches_only_one_coalesced_subscriber);
    RUN_TEST(daemon_application_cancels_physical_job_only_after_final_session);
    RUN_TEST(daemon_application_disconnect_before_request_callback_is_sticky);
    RUN_TEST(daemon_application_request_cancel_preserves_persistent_watch_and_session);
    RUN_TEST(daemon_application_cancel_before_worker_start_skips_worker);
    RUN_TEST(daemon_application_cancel_drops_watch_before_inflight_request_returns);
    RUN_TEST(daemon_application_stale_watcher_callback_is_rejected_at_job_admission);
    RUN_TEST(daemon_application_final_cancel_drains_admitted_watcher_job);
    RUN_TEST(daemon_application_watcher_job_follows_exact_live_watch_owners);
    RUN_TEST(daemon_application_reconnect_catches_missed_git_commit);
    RUN_TEST(daemon_application_reconnect_refreshes_an_empty_commit_once);
    RUN_TEST(daemon_application_permanent_watch_survives_disconnect_and_indexes_without_session);
    RUN_TEST(daemon_application_permanent_watch_ends_when_project_db_is_deleted);
    RUN_TEST(daemon_application_permanent_watch_kept_while_its_reindex_runs);
    RUN_TEST(daemon_application_late_watcher_session_owns_active_watcher_job);
    RUN_TEST(daemon_application_watch_roots_match_windows_separators_only);
    RUN_TEST(daemon_application_async_completion_disables_all_watches);
    RUN_TEST(daemon_application_watcher_callback_disables_all_watches);
    RUN_TEST(daemon_application_watch_refresh_uses_current_doc_candidates_default);
    RUN_TEST(daemon_application_watch_refresh_preserves_doc_candidates_true);
    RUN_TEST(daemon_application_watch_refresh_preserves_doc_candidates_false);
    RUN_TEST(daemon_application_explicit_index_registers_target_watch_for_live_session);
    RUN_TEST(daemon_application_failed_explicit_index_does_not_register_target_watch);
    RUN_TEST(daemon_application_auto_watch_false_suppresses_explicit_target_watch);
    RUN_TEST(daemon_application_one_shot_cli_index_does_not_register_target_watch);
    RUN_TEST(daemon_application_async_index_interest_survives_cancelled_sync_join);
    RUN_TEST(daemon_application_auto_watch_false_removes_existing_secondary_watches);
    RUN_TEST(daemon_application_async_index_drops_watch_interest_on_requester_disconnect);
    RUN_TEST(daemon_application_serializes_adr_mutation_with_index_job);
    RUN_TEST(daemon_application_reserved_mutation_delays_worker_start);
    RUN_TEST(daemon_application_mutation_does_not_block_other_project);
    RUN_TEST(daemon_application_mutation_still_owns_os_project_lock);
    RUN_TEST(daemon_application_worker_boundary_is_sole_os_project_lock_owner);
    RUN_TEST(daemon_application_worker_lock_serializes_external_mutation);
    RUN_TEST(daemon_application_final_unsubscribe_cancels_external_lock_wait);
    RUN_TEST(daemon_application_cancels_mutation_wait_without_cancelling_shared_job);
    RUN_TEST(daemon_application_recovers_with_unique_per_job_quarantine_files);
    RUN_TEST(daemon_application_cancellation_between_recovery_attempts_stops_retry);
    RUN_TEST(daemon_application_thread_start_failure_rolls_back_job_reservation);
    RUN_TEST(daemon_application_queues_explicit_index_behind_physical_job_limit);
    RUN_TEST(daemon_application_default_limit_admits_four_and_rejects_fifth);
    RUN_TEST(daemon_application_worker_slice_is_aggregate_over_active_jobs);
    RUN_TEST(daemon_application_worker_slice_leaves_room_for_graph_cache);
    RUN_TEST(daemon_application_over_budget_response_passes_through_without_recovery);
    RUN_TEST(daemon_application_free_reports_retained_live_ownership);
    RUN_TEST(daemon_application_tool_error_is_failed_job_even_after_clean_worker_exit);
    RUN_TEST(daemon_application_rejects_clean_exit_when_process_tree_is_not_contained);
    RUN_TEST(daemon_application_clean_exit_without_response_is_named_failure_issue1300);
}
