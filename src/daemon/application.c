/*
 * application.c — Daemon-owned CBM application sessions and thin-client wire.
 */
#include "daemon/application.h"
#include "daemon/application_internal.h"

#include "cli/cli.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/log.h"
#include "foundation/mem.h"
#include "foundation/mem_core.h"
#include "foundation/json_writer.h"
#include "foundation/platform.h"
#include "foundation/secure_random.h"
#include "foundation/sha256.h"
#include "foundation/subprocess.h"
#include "foundation/workspace.h"
#include "git/git_context.h"
#include "mcp/index_supervisor.h"
#include "mcp/mcp.h"
#include "mcp/mcp_internal.h"
#include "pipeline/pipeline.h"
#include "store/graph_mem.h"
#include "ui/config.h"
#include "watcher/watcher.h"

#include <yyjson/yyjson.h>

#include <ctype.h>
#include <limits.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <io.h>
#include <windows.h>
#define application_close _close
#else
#include <unistd.h>
#define application_close close
#endif

enum {
    APPLICATION_CONTEXT_HEADER_SIZE = 19,
    APPLICATION_TOOL_HEADER_SIZE = 5,
    APPLICATION_UI_CONFIG_REQUEST_SIZE = 7,
    APPLICATION_UI_READINESS_REQUEST_SIZE = 1 + CBM_SHA256_DIGEST_LEN,
    APPLICATION_PATH_CAP = 4096,
    APPLICATION_JOB_THREAD_STACK = 256 * 1024,
    APPLICATION_JOB_POLL_US = 10000,
    APPLICATION_COORDINATION_CLEANUP_MS = 500,
    APPLICATION_DEFAULT_PHYSICAL_JOB_LIMIT = 4,
    APPLICATION_DEFAULT_MAX_RESTARTS = 100,
    APPLICATION_MARKER_MAX_BYTES = 64 * 1024 * 1024,
    APPLICATION_MAX_SUSPECTS = 65536,
    APPLICATION_UPDATE_POLL_US = 10000,
    APPLICATION_BACKGROUND_REAP_MS = 10000,
    APPLICATION_UPDATE_VERSION_CAP = 128,
    APPLICATION_UPDATE_NOTICE_CAP = 1024,
};

/* There is deliberately NO production update-check provider. The daemon used to
 * spawn `curl` against the GitHub releases API on the first eligible session of
 * every run, purely to print "a newer version exists". That put a release URL
 * and an outbound request into every shipped binary, and made a developer tool
 * phone home from every agent session, to deliver something the install scripts
 * and package managers already report.
 *
 * The SEAM below survives: `update_ops` remains injectable, and the notice,
 * ownership, cancellation and generation-replay logic is still exercised by the
 * fakes in tests/test_daemon_application.c. With no provider installed the whole
 * machinery simply never starts a generation (see
 * application_update_subscribe_locked), so a build that ships no provider makes
 * no network request by default -- the property, not just the absence of a call.
 */

typedef struct cbm_daemon_application_watch cbm_daemon_application_watch_t;
typedef struct cbm_daemon_application_session cbm_daemon_application_session_t;
typedef struct cbm_daemon_application_job cbm_daemon_application_job_t;
typedef struct cbm_daemon_application_mutation cbm_daemon_application_mutation_t;
typedef struct cbm_daemon_application_watch_job_subscription
    cbm_daemon_application_watch_job_subscription_t;

typedef enum {
    APPLICATION_JOB_SUBSCRIBE_OK = 0,
    APPLICATION_JOB_SUBSCRIBE_OPTIONS_CONFLICT,
    APPLICATION_JOB_SUBSCRIBE_BUSY,
    APPLICATION_JOB_SUBSCRIBE_CANCELLING,
    APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE,
    APPLICATION_JOB_SUBSCRIBE_ALLOCATION_FAILED,
} application_job_subscribe_status_t;

struct cbm_daemon_application_watch {
    char *project;
    char *root;
    char *index_mode;
    bool persistence;
    bool has_doc_candidates;
    bool doc_candidates;
    size_t subscribers;
    cbm_daemon_application_watch_t *next;
};

typedef struct application_watch_membership {
    cbm_daemon_application_watch_t *watch;
    struct application_watch_membership *next;
} application_watch_membership_t;

typedef struct application_index_watch_owner {
    cbm_daemon_application_session_t *session;
    bool async;
    struct application_index_watch_owner *next;
} application_index_watch_owner_t;

struct cbm_daemon_application_session {
    cbm_daemon_application_t *application;
    cbm_mcp_server_t *mcp;
    cbm_daemon_client_id_t client_id;
    uint64_t authenticated_process_id;
    bool context_set;
    cbm_mcp_tool_profile_t tool_profile;
    char *hook_event;
    char *hook_dialect;
    /* #2534: FNV-1a hash of the refused root already logged (0 = none), so
     * repeated watch refreshes, retries, and background discovery on the same
     * root do not repeat the skip line without needing a lock or allocation. */
    _Atomic uint64_t refused_root_hash;
    bool session_cancelled;
    bool request_active;
    cbm_daemon_runtime_application_token_t active_request_token;
    cbm_daemon_runtime_application_token_t request_cancel_token;
    application_watch_membership_t *watches;
    cbm_daemon_application_job_t *active_job;
    bool active_job_subscribed;
    cbm_daemon_application_job_t *auto_index_job;
    bool auto_index_subscribed;
    bool auto_index_evaluated;
    bool auto_index_retry_pending;
    bool background_eligible;
    bool update_owner;
    bool update_notice_delivered;
    bool pending_background_initialize;
    bool pending_update_notice;
    /* #2144: the current request arrived on the one-shot tool channel (the
     * `cli` command path), whose client closes right after the reply. */
    bool one_shot_request;
    cbm_daemon_application_session_t *next;
};

struct cbm_daemon_application_job {
    cbm_daemon_application_t *application;
    char *project_key;
    char *root_path;
    char *args_json;
    char *response;
    cbm_daemon_application_worker_t worker;
    cbm_thread_t thread;
    size_t subscribers;
    size_t watcher_waiters;
    bool thread_started;
    bool thread_done;
    bool terminal;
    bool successful;
    bool cancelled;
    bool cancel_requested;
    bool supervision_failed;
    /* #2144: an async index_repository holds one subscriber reference on
     * the application's behalf, released only at terminal publish, so the
     * job outlives the request and session that started it. */
    bool async_owned;
    bool worker_started;
    application_index_watch_owner_t *watch_owners;
    uint64_t request_started_ms;
    /* What a worker resource failure of this job is reported against; set
     * before the first attempt, folded over every attempt (mcp_internal.h). */
    bool request_facts_begun;
    cbm_mcp_index_request_facts_t request_facts;
    /* The attempt record (mcp_internal.h). Written and read by the job thread
     * only: record I/O waits for a per-project file lock, so it never happens
     * under application->mutex. */
    bool attempt_recorded;
    char attempt_id[33];
    /* A watcher request joined this job and its mark is not written yet.
     * Guarded by application->mutex; the job thread writes the mark. */
    bool watcher_mark_pending;
    cbm_daemon_application_job_t *next;
};

/* #2144: the last known index outcome per project, kept after the terminal
 * job itself is reaped so index_repository(status: true) can answer after
 * completion. sync_cut_short records that a synchronous caller gave up (client
 * cancel, deadline, disconnect) before its index finished; the next
 * index_repository or status call for that project carries the async advice.
 * This is job bookkeeping, not graph freshness (index_status owns that). */
typedef struct cbm_daemon_application_index_record cbm_daemon_application_index_record_t;
struct cbm_daemon_application_index_record {
    char *project_key;
    const char *state; /* static string: queued/succeeded/failed/cancelled */
    bool async;
    bool sync_cut_short;
    char started_at[32];
    char finished_at[32];
    char *error;
    cbm_daemon_application_index_record_t *next;
};

/* A watcher-triggered physical job is normally owned by the exact live
 * sessions subscribed to its project/root watch. In permanent daemon mode the
 * watcher itself additionally owns the physical job so background indexing can
 * continue while no client session is connected. The callback remains a
 * storage waiter in both modes and releases daemon ownership on completion. */
struct cbm_daemon_application_watch_job_subscription {
    cbm_daemon_application_session_t *session;
    cbm_daemon_application_job_t *job;
    cbm_daemon_application_watch_job_subscription_t *next;
};

struct cbm_daemon_application_mutation {
    char *project_key;
    cbm_project_lock_lease_t *project_lock_lease;
    bool releasing;
    cbm_daemon_application_mutation_t *next;
};

struct cbm_daemon_application {
    cbm_mutex_t mutex;
    struct cbm_watcher *watcher;
    struct cbm_config *config;
    cbm_daemon_application_session_t *sessions;
    cbm_daemon_application_watch_t *watches;
    cbm_daemon_application_job_t *jobs;
    cbm_daemon_application_watch_job_subscription_t *watch_job_subscriptions;
    cbm_daemon_application_mutation_t *mutations;
    cbm_daemon_application_index_record_t *index_records;
    cbm_daemon_application_worker_ops_t worker_ops;
    cbm_daemon_application_update_ops_t update_ops;
    cbm_project_lock_manager_t *project_locks;
    size_t physical_job_limit;
    size_t aggregate_memory_budget_bytes;
    size_t active_mutations;
    size_t update_owners;
    cbm_daemon_application_update_worker_t update_worker;
    cbm_thread_t update_thread;
    char update_notice[APPLICATION_UPDATE_NOTICE_CAP];
    bool update_generation_started;
    bool update_cancel_requested;
    bool update_thread_started;
    bool update_thread_done;
    bool update_thread_joining;
    bool stopping;
    /* See cbm_daemon_application_set_permanent. */
    bool permanent;
    uint8_t ui_readiness_secret[CBM_SHA256_DIGEST_LEN];
    bool ui_readiness_secret_set;
};

static void application_job_unsubscribe_locked(cbm_daemon_application_job_t *job);
static void application_watch_job_unsubscribe_session_locked(
    cbm_daemon_application_session_t *session, const cbm_daemon_application_watch_t *watch);
static bool application_watch_job_subscribe_late_session_locked(
    cbm_daemon_application_session_t *session, cbm_daemon_application_watch_t *watch);
static bool application_unique_recovery_file(char out[APPLICATION_PATH_CAP], const char *kind);
static bool application_update_reap(cbm_daemon_application_t *application, bool wait,
                                    uint32_t timeout_ms);
static void *application_job_thread(void *opaque);
static char *application_auto_index_args(cbm_daemon_application_t *application, bool mutex_held,
                                         const char *root_path);
static cbm_daemon_application_job_t *application_job_subscribe_locked(
    cbm_daemon_application_t *application, const char *project_key, const char *root_path,
    const char *args_json, application_job_subscribe_status_t *status_out);
static const char *application_index_origin(const char *args_json);

static atomic_bool g_application_fail_next_job_thread_start_for_test = ATOMIC_VAR_INIT(false);

void cbm_daemon_application_fail_next_job_thread_start_for_test(void) {
    atomic_store_explicit(&g_application_fail_next_job_thread_start_for_test, true,
                          memory_order_release);
}

static atomic_bool g_application_hold_job_before_start_for_test = ATOMIC_VAR_INIT(false);

/* Counts completed background-initialize passes (the request-handler tail
 * that evaluates auto-index admission). The client can observe its
 * initialize RESPONSE before this tail finishes, so a test asserting the
 * tail's NEGATIVE outcome ("no job was admitted") needs this positive
 * completion signal — a fixed sleep is a lottery in both directions. */
static atomic_int g_application_background_initializes_for_test = ATOMIC_VAR_INIT(0);

int cbm_daemon_application_background_initializes_for_test(void) {
    return atomic_load_explicit(&g_application_background_initializes_for_test,
                                memory_order_acquire);
}

/* Counts iterations of the explicit-index busy-queue wait loop. A test that
 * needs "the request is parked behind the physical job limit" waits for a
 * DELTA here — the positive signal that queueing (not an error return)
 * happened — before releasing the slot. */
static atomic_int g_application_busy_queue_waits_for_test = ATOMIC_VAR_INIT(0);

int cbm_daemon_application_busy_queue_waits_for_test(void) {
    return atomic_load_explicit(&g_application_busy_queue_waits_for_test, memory_order_acquire);
}

void cbm_daemon_application_hold_job_before_start_for_test(bool hold) {
    atomic_store_explicit(&g_application_hold_job_before_start_for_test, hold,
                          memory_order_release);
}

/* Runs on the job thread right after the terminal attempt record is written,
 * before the job turns terminal under application->mutex: the one window in
 * which a watcher request can still join a job whose record is finished. */
static cbm_daemon_application_attempt_hook_fn g_application_after_attempt_terminal_for_test;
static void *g_application_after_attempt_terminal_context_for_test;

void cbm_daemon_application_after_attempt_terminal_for_test(
    cbm_daemon_application_attempt_hook_fn hook, void *context) {
    g_application_after_attempt_terminal_for_test = hook;
    g_application_after_attempt_terminal_context_for_test = context;
}

static int application_job_thread_create(cbm_thread_t *thread, void *context) {
    if (atomic_exchange_explicit(&g_application_fail_next_job_thread_start_for_test, false,
                                 memory_order_acq_rel)) {
        return -1;
    }
    return cbm_thread_create(thread, APPLICATION_JOB_THREAD_STACK, application_job_thread, context);
}

static bool application_request_cancelled_locked(const cbm_daemon_application_session_t *session) {
    return session &&
           (session->session_cancelled ||
            (session->request_active &&
             session->active_request_token != CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID &&
             session->request_cancel_token == session->active_request_token));
}

static uint64_t application_deadline_after(uint32_t timeout_ms) {
    uint64_t now = cbm_now_ms();
    return now > UINT64_MAX - timeout_ms ? UINT64_MAX : now + timeout_ms;
}

static _Noreturn void application_cleanup_force_terminate(const char *component) {
    /* In production this module is daemon-owned and the host log sink flushes
     * every record synchronously. Continuing would either lose the only retry
     * handle or falsely make a project mutation appear released. */
    cbm_log_error("daemon.forced_shutdown", "component", component);
    (void)fflush(stdout);
    (void)fflush(stderr);
#ifdef _WIN32
    (void)TerminateProcess(GetCurrentProcess(), EXIT_FAILURE);
    abort();
#else
    _exit(EXIT_FAILURE);
#endif
}

static void application_project_lock_release_fully(cbm_project_lock_lease_t **lease) {
    uint64_t deadline = application_deadline_after(APPLICATION_COORDINATION_CLEANUP_MS);
    while (lease && *lease) {
        (void)cbm_project_lock_lease_release(lease);
        if (!*lease) {
            return;
        }
        if (cbm_now_ms() >= deadline) {
            application_cleanup_force_terminate("project_lock_cleanup");
        }
        cbm_usleep(1000);
    }
}

typedef struct {
    cbm_index_worker_handle_t *handle;
    char *project;
} application_default_worker_t;

static char *application_index_project_key(const char *root_path, const char *args_json);
static void application_worker_destroy_default(void *context,
                                               cbm_daemon_application_worker_t opaque);

/* Reuse the supervisor's bounded completed-line relay. Only actionable worker
 * diagnostics enter the daemon journal; ordinary progress stays in worker logs. */
static void application_worker_diagnostic(const char *line, void *context) {
    const application_default_worker_t *worker = context;
    if (!line || !worker) {
        return;
    }
    if (!strncmp(line, "level=error ", strlen("level=error ")) ||
        strstr(line, "\"level\":\"error\"")) {
        cbm_log_error("index.worker", "project", worker->project ? worker->project : "", "record",
                      line);
    } else if (!strncmp(line, "level=warn ", strlen("level=warn ")) ||
               strstr(line, "\"level\":\"warn\"")) {
        cbm_log_warn("index.worker", "project", worker->project ? worker->project : "", "record",
                     line);
    }
}

static int application_worker_start_default(void *context, const char *args_json,
                                            size_t memory_budget_bytes, const char *marker_file,
                                            const char *quarantine_file,
                                            uint64_t duration_origin_ms,
                                            cbm_daemon_application_worker_t *worker_out) {
    (void)context;
    cbm_index_resource_policy_t resource_policy;
    char error[CBM_SZ_256] = {0};
    char task_db_path[CBM_SZ_1K];
    if (!cbm_mcp_index_policy_from_internal_args(args_json, &resource_policy, error,
                                                 sizeof(error)) ||
        !cbm_mcp_index_task_db_path(args_json, task_db_path, sizeof(task_db_path))) {
        cbm_log_error("daemon.index.worker_policy", "error",
                      error[0] ? error : "could not resolve worker index path");
        *worker_out = NULL;
        return -1;
    }
    application_default_worker_t *worker = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*worker));
    if (!worker) {
        return -1;
    }
    yyjson_doc *args_doc = yyjson_read_opts((char *)args_json, strlen(args_json), 0,
                                            cbm_json_writer_allocator(), NULL);
    const char *root = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(args_doc), "repo_path"));
    worker->project = application_index_project_key(root, args_json);
    yyjson_doc_free(args_doc);
    int result = cbm_index_worker_start_with_storage_policy(
        args_json, memory_budget_bytes, &resource_policy, task_db_path, false, marker_file,
        quarantine_file, application_worker_diagnostic, worker, duration_origin_ms,
        &worker->handle);
    if (result != 0) {
        application_worker_destroy_default(NULL, worker);
        *worker_out = NULL;
        return result;
    }
    *worker_out = worker;
    return 0;
}

static cbm_index_worker_poll_t application_worker_poll_default(
    void *context, cbm_daemon_application_worker_t opaque,
    const cbm_index_worker_result_t **result_out) {
    (void)context;
    application_default_worker_t *worker = opaque;
    return cbm_index_worker_poll(worker->handle, result_out);
}

static bool application_worker_cancel_default(void *context,
                                              cbm_daemon_application_worker_t opaque) {
    (void)context;
    application_default_worker_t *worker = opaque;
    return cbm_index_worker_request_cancel(worker->handle);
}

static const char *application_worker_log_path_default(void *context,
                                                       cbm_daemon_application_worker_t opaque) {
    (void)context;
    application_default_worker_t *worker = opaque;
    return cbm_index_worker_log_path(worker->handle);
}

static void application_worker_destroy_default(void *context,
                                               cbm_daemon_application_worker_t opaque) {
    (void)context;
    application_default_worker_t *worker = opaque;
    cbm_index_worker_destroy(worker->handle);
    free(worker->project);
    cbm_free(CBM_MEM_CLASS_OTHER, worker);
}

static uint32_t application_get_u32(const uint8_t *bytes) {
    return ((uint32_t)bytes[0] << 24) | ((uint32_t)bytes[1] << 16) | ((uint32_t)bytes[2] << 8) |
           (uint32_t)bytes[3];
}

static void application_put_u32(uint8_t *bytes, uint32_t value) {
    bytes[0] = (uint8_t)(value >> 24);
    bytes[1] = (uint8_t)(value >> 16);
    bytes[2] = (uint8_t)(value >> 8);
    bytes[3] = (uint8_t)value;
}

static char *application_text_copy(const uint8_t *bytes, uint32_t length) {
    if (!bytes || length == 0 || memchr(bytes, '\0', length) != NULL) {
        return NULL;
    }
    char *copy = malloc((size_t)length + 1U);
    if (copy) {
        memcpy(copy, bytes, length);
        copy[length] = '\0';
    }
    return copy;
}

static bool application_regular_db_exists(const char *project) {
    const char *cache = cbm_resolve_cache_dir();
    if (!cache || !project || !project[0]) {
        return false;
    }
    char path[APPLICATION_PATH_CAP];
    int written = snprintf(path, sizeof(path), "%s/%s.db", cache, project);
    if (written <= 0 || (size_t)written >= sizeof(path)) {
        return false;
    }
    cbm_path_info_t status;
    return cbm_path_info_utf8(path, &status) == CBM_PATH_INFO_OK && status.is_regular;
}

static bool application_canonical_directory_exists(const char *path) {
    cbm_path_info_t info = {0};
    return cbm_path_info_utf8(path, &info) == 0 && info.is_directory;
}

/* Compare canonical roots without changing the native spelling used by workspace policy. */
static bool application_watch_roots_equal(const char *left, const char *right, bool windows_paths) {
    while (*left && *right) {
        char left_char = *left++;
        char right_char = *right++;
        if (windows_paths) {
            left_char = left_char == '\\' ? '/' : left_char;
            right_char = right_char == '\\' ? '/' : right_char;
        }
        if (left_char != right_char) {
            return false;
        }
    }
    return *left == *right;
}

static bool application_watch_root_matches(const char *left, const char *right) {
#ifdef _WIN32
    return application_watch_roots_equal(left, right, true);
#else
    return application_watch_roots_equal(left, right, false);
#endif
}

bool cbm_daemon_application_watch_roots_equal_for_test(const char *left, const char *right,
                                                       bool windows_paths) {
    return application_watch_roots_equal(left, right, windows_paths);
}

static cbm_daemon_application_watch_t *application_find_watch_locked(
    cbm_daemon_application_t *application, const char *project) {
    for (cbm_daemon_application_watch_t *watch = application->watches; watch; watch = watch->next) {
        if (strcmp(watch->project, project) == 0) {
            return watch;
        }
    }
    return NULL;
}

static void application_remove_watch_entry_locked(cbm_daemon_application_t *application,
                                                  cbm_daemon_application_watch_t *watch,
                                                  bool unregister_physical_watch) {
    cbm_daemon_application_watch_t **cursor = &application->watches;
    while (*cursor && *cursor != watch) {
        cursor = &(*cursor)->next;
    }
    if (!watch || *cursor != watch) {
        return;
    }
    *cursor = watch->next;
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        application_watch_membership_t **membership = &session->watches;
        while (*membership && (*membership)->watch != watch) {
            membership = &(*membership)->next;
        }
        if (*membership) {
            application_watch_job_unsubscribe_session_locked(session, watch);
            application_watch_membership_t *removed = *membership;
            *membership = removed->next;
            cbm_free(CBM_MEM_CLASS_OTHER, removed);
        }
    }
    if (unregister_physical_watch && application->watcher) {
        cbm_watcher_unwatch(application->watcher, watch->project);
    }
    free(watch->project);
    free(watch->root);
    cbm_free(CBM_MEM_CLASS_OTHER, watch->index_mode);
    cbm_free(CBM_MEM_CLASS_OTHER, watch);
}

static void application_remove_watch_locked(cbm_daemon_application_t *application,
                                            cbm_daemon_application_watch_t *watch) {
    application_remove_watch_entry_locked(application, watch, true);
}

/* Registration and refresh can each be the first observer of the global
 * switch. Drain memberships and physical watches together under the mutex. */
static bool application_watches_disabled_locked(cbm_daemon_application_t *application) {
    if (!application->config ||
        cbm_config_get_bool(application->config, CBM_CONFIG_AUTO_WATCH, true)) {
        return false;
    }
    while (application->watches) {
        application_remove_watch_locked(application, application->watches);
    }
    return true;
}

static void application_release_session_watch_locked(cbm_daemon_application_session_t *session,
                                                     bool session_ending) {
    application_watch_job_unsubscribe_session_locked(session, NULL);

    /*
     * A permanent daemon owns the physical project watch independently of
     * individual client sessions. Session disconnect releases only that
     * session's logical subscription; the watcher remains available for
     * background change detection while the daemon generation is alive.
     *
     * Non-permanent applications retain the historical session-scoped
     * lifecycle and remove the physical watch after the final subscriber.
     * A release decided by workspace policy (session_ending false: the
     * session's root is no longer allowed) is not a disconnect and removes
     * the watch in both modes. Daemon shutdown and auto_watch=false remove
     * persistent watches through their own paths; a deleted project's watch
     * ends at its next watcher callback
     * (application_permanent_watch_orphaned_locked).
     */
    bool daemon_keeps_watch = session_ending && session->application->permanent;
    while (session->watches) {
        application_watch_membership_t *membership = session->watches;
        cbm_daemon_application_watch_t *watch = membership->watch;
        session->watches = membership->next;
        cbm_free(CBM_MEM_CLASS_OTHER, membership);
        if (watch->subscribers > 0) {
            watch->subscribers--;
            if (!daemon_keeps_watch && watch->subscribers == 0) {
                application_remove_watch_locked(session->application, watch);
            }
        }
    }
}

static uint64_t application_refused_root_hash(const char *root) {
    uint64_t hash = 14695981039346656037ULL;
    if (root) {
        for (const unsigned char *p = (const unsigned char *)root; *p; p++) {
            hash ^= *p;
            hash *= 1099511628211ULL;
        }
    }
    return hash ? hash : 1ULL;
}

static bool application_session_workspace_allowed(cbm_daemon_application_session_t *session,
                                                  const char *operation) {
    const char *root = session ? cbm_mcp_server_session_root(session->mcp) : NULL;
    char boundary_error[CBM_SZ_1K];
    bool allowed =
        root && root[0] &&
        cbm_workspace_root_allowed(root, cbm_workspace_home_dir(), cbm_workspace_cache_dir(),
                                   cbm_mcp_server_allowed_root(session->mcp), boundary_error,
                                   sizeof(boundary_error));
    if (allowed) {
        if (session) {
            atomic_store_explicit(&session->refused_root_hash, 0, memory_order_relaxed);
        }
        return true;
    }
    uint64_t hash = application_refused_root_hash(root && root[0] ? root : "");
    if (!session ||
        atomic_exchange_explicit(&session->refused_root_hash, hash, memory_order_relaxed) != hash) {
        cbm_log_info("daemon.workspace.skipped", "operation", operation, "detail",
                     root && root[0] ? boundary_error : "session root is unavailable");
    }
    return false;
}

/* Caller holds application->mutex. */
static bool application_session_has_watch_locked(const cbm_daemon_application_session_t *session,
                                                 const cbm_daemon_application_watch_t *watch) {
    for (application_watch_membership_t *membership = session->watches; membership;
         membership = membership->next) {
        if (membership->watch == watch) {
            return true;
        }
    }
    return false;
}

static bool application_watch_set_options(cbm_daemon_application_watch_t *watch,
                                          const char *args_json) {
    if (!args_json) {
        return true;
    }
    yyjson_doc *doc = yyjson_read(args_json, strlen(args_json), 0);
    yyjson_val *args = doc ? yyjson_doc_get_root(doc) : NULL;
    const char *mode = yyjson_get_str(yyjson_obj_get(args, "mode"));
    char *mode_copy = mode ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, mode) : NULL;
    if (!yyjson_is_obj(args) || (mode && !mode_copy)) {
        cbm_free(CBM_MEM_CLASS_OTHER, mode_copy);
        yyjson_doc_free(doc);
        return false;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, watch->index_mode);
    watch->index_mode = mode_copy;
    watch->persistence = yyjson_get_bool(yyjson_obj_get(args, "persistence"));
    yyjson_val *doc_candidates = yyjson_obj_get(args, "doc_candidates");
    watch->has_doc_candidates = yyjson_is_bool(doc_candidates);
    watch->doc_candidates = yyjson_get_bool(doc_candidates);
    yyjson_doc_free(doc);
    return true;
}

static bool application_watch_registration_allowed(const cbm_daemon_application_session_t *session,
                                                   const char *project, const char *root) {
    const cbm_daemon_application_t *application = session->application;
    if (!application->watcher || !session->context_set ||
        session->tool_profile != CBM_MCP_TOOL_PROFILE_ALL || session->hook_event ||
        session->hook_dialect || session->session_cancelled || application->stopping || !project ||
        !project[0] || !root || !root[0]) {
        return false;
    }
    char boundary_error[CBM_SZ_1K];
    return cbm_workspace_root_allowed(root, cbm_workspace_home_dir(), cbm_workspace_cache_dir(),
                                      cbm_mcp_server_allowed_root(session->mcp), boundary_error,
                                      sizeof(boundary_error));
}

static void application_register_watch_locked(cbm_daemon_application_session_t *session,
                                              const char *project, const char *root,
                                              const char *args_json) {
    cbm_daemon_application_t *application = session->application;
    if (application_watches_disabled_locked(application) ||
        !application_watch_registration_allowed(session, project, root)) {
        return;
    }
    cbm_daemon_application_watch_t *watch = application_find_watch_locked(application, project);
    if (!application_regular_db_exists(project)) {
        if (watch) {
            application_remove_watch_locked(application, watch);
        }
        return;
    }
    if (watch && !application_watch_root_matches(watch->root, root)) {
        cbm_log_warn("daemon.watch.project_collision", "project", project, "existing_root",
                     watch->root, "requested_root", root);
        return;
    }
    if (watch && application_session_has_watch_locked(session, watch)) {
        (void)application_watch_set_options(watch, args_json);
        return;
    }
    application_watch_membership_t *membership =
        cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*membership));
    if (!membership) {
        return;
    }
    if (watch) {
        if (!application_watch_set_options(watch, args_json) ||
            !application_watch_job_subscribe_late_session_locked(session, watch)) {
            cbm_free(CBM_MEM_CLASS_OTHER, membership);
            cbm_log_warn("daemon.watch.late_owner_allocation_failed", "project", project, "action",
                         "retry");
            return;
        }
    } else {
        watch = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*watch));
        if (watch) {
            watch->project = strdup(project);
            watch->root = strdup(root);
        }
        if (!watch || !watch->project || !watch->root ||
            !application_watch_set_options(watch, args_json) ||
            !cbm_watcher_watch(application->watcher, project, root)) {
            if (watch) {
                free(watch->project);
                free(watch->root);
                cbm_free(CBM_MEM_CLASS_OTHER, watch->index_mode);
                cbm_free(CBM_MEM_CLASS_OTHER, watch);
            }
            cbm_free(CBM_MEM_CLASS_OTHER, membership);
            cbm_log_warn("daemon.watch.registration_failed", "project", project, "action", "retry");
            return;
        }
        watch->next = application->watches;
        application->watches = watch;
    }
    watch->subscribers++;
    membership->watch = watch;
    membership->next = session->watches;
    session->watches = membership;
}

static void application_refresh_watch_locked(cbm_daemon_application_session_t *session) {
    cbm_daemon_application_t *application = session->application;
    if (application_watches_disabled_locked(application)) {
        return;
    }
    if (session->auto_index_subscribed || application_request_cancelled_locked(session)) {
        return;
    }
    if (!application_session_workspace_allowed(session, "watch")) {
        application_release_session_watch_locked(session, false);
        return;
    }
    application_register_watch_locked(session, cbm_mcp_server_session_project(session->mcp),
                                      cbm_mcp_server_session_root(session->mcp), NULL);
}

/* Pending registrations do not own an async job: the index may outlive its
 * caller, but only a still-connected MCP session can acquire its watch. */
static void application_index_watch_subscribe_locked(cbm_daemon_application_session_t *session,
                                                     cbm_daemon_application_job_t *job,
                                                     bool async) {
    if (session->one_shot_request || !session->background_eligible || session->session_cancelled ||
        (session->application->config &&
         !cbm_config_get_bool(session->application->config, CBM_CONFIG_AUTO_WATCH, true))) {
        return;
    }
    if (job->terminal) {
        if (job->successful) {
            application_register_watch_locked(session, job->project_key, job->root_path,
                                              job->args_json);
        }
        return;
    }
    for (application_index_watch_owner_t *owner = job->watch_owners; owner; owner = owner->next) {
        if (owner->session == session) {
            owner->async = owner->async || async;
            return;
        }
    }
    application_index_watch_owner_t *owner = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*owner));
    if (owner) {
        owner->session = session;
        owner->async = async;
        owner->next = job->watch_owners;
        job->watch_owners = owner;
    }
}

static void application_index_watch_unsubscribe_locked(cbm_daemon_application_session_t *session,
                                                       cbm_daemon_application_job_t *target) {
    for (cbm_daemon_application_job_t *job = session->application->jobs; job; job = job->next) {
        if (target && job != target) {
            continue;
        }
        application_index_watch_owner_t **cursor = &job->watch_owners;
        while (*cursor) {
            application_index_watch_owner_t *owner = *cursor;
            if (owner->session == session && (!target || !owner->async)) {
                *cursor = owner->next;
                cbm_free(CBM_MEM_CLASS_OTHER, owner);
            } else {
                cursor = &owner->next;
            }
        }
    }
}

static void application_index_watch_publish_locked(cbm_daemon_application_job_t *job) {
    while (job->watch_owners) {
        application_index_watch_owner_t *owner = job->watch_owners;
        job->watch_owners = owner->next;
        if (job->successful) {
            application_register_watch_locked(owner->session, job->project_key, job->root_path,
                                              job->args_json);
        }
        cbm_free(CBM_MEM_CLASS_OTHER, owner);
    }
}

static const char *application_watch_strategy_name(cbm_watcher_strategy_t strategy) {
    switch (strategy) {
    case CBM_WATCHER_STRATEGY_GIT:
        return "git";
    case CBM_WATCHER_STRATEGY_TREE:
        return "tree";
    case CBM_WATCHER_STRATEGY_NONE:
        return "none";
    default:
        return "pending";
    }
}

/* index_status watch visibility (#2167). The physical watcher is the truth for
 * "watched"; session roots and successful explicit targets stay watched while
 * at least one owning MCP session remains open (under `daemon start`, also
 * after the last one closes, until the daemon stops, the project is deleted,
 * its root disappears, or auto_watch is switched off). Takes the
 * application mutex and the watcher lock one after the other, never nested. */
static void application_watch_status(void *context, const char *project,
                                     cbm_mcp_watch_status_t *out) {
    cbm_daemon_application_session_t *session = context;
    cbm_daemon_application_t *application = session ? session->application : NULL;
    if (!application || !application->watcher) {
        out->reason = "watcher_disabled";
        return;
    }
    cbm_watcher_project_info_t info;
    if (cbm_watcher_project_info(application->watcher, project, &info)) {
        out->watched = true;
        out->strategy = application_watch_strategy_name(info.strategy);
        out->poll_interval_ms = info.poll_interval_ms;
        out->last_scan_unix_s = info.last_scan_unix_s;
        return;
    }
    const char *session_project = cbm_mcp_server_session_project(session->mcp);
    if (!session_project || strcmp(session_project, project) != 0) {
        out->reason = "not_session_project";
        return;
    }
    if (application->config &&
        !cbm_config_get_bool(application->config, CBM_CONFIG_AUTO_WATCH, true)) {
        out->reason = "auto_watch_off";
        return;
    }
    /* Only MCP sessions run background initialization; a one-shot CLI command
     * never holds a watch across calls. */
    cbm_mutex_lock(&application->mutex);
    bool mcp_session = session->background_eligible;
    cbm_mutex_unlock(&application->mutex);
    out->reason = mcp_session ? "not_registered" : "cli_session";
}

static void application_refresh_watch(cbm_daemon_application_session_t *session) {
    if (!session || !session->application) {
        return;
    }
    cbm_mutex_lock(&session->application->mutex);
    application_refresh_watch_locked(session);
    cbm_mutex_unlock(&session->application->mutex);
}

static void application_job_free(cbm_daemon_application_job_t *job) {
    if (!job) {
        return;
    }
    while (job->watch_owners) {
        application_index_watch_owner_t *owner = job->watch_owners;
        job->watch_owners = owner->next;
        cbm_free(CBM_MEM_CLASS_OTHER, owner);
    }
    free(job->project_key);
    free(job->root_path);
    free(job->args_json);
    free(job->response);
    free(job);
}

enum { APPLICATION_RECORD_ERROR_CAP = 512 };

static void application_utc_now(char out[32]) {
    time_t now = time(NULL);
    struct tm parts;
    out[0] = '\0';
    if (cbm_gmtime_r(&now, &parts)) {
        (void)strftime(out, 32, "%Y-%m-%dT%H:%M:%SZ", &parts);
    }
}

static cbm_daemon_application_index_record_t *application_index_record_find_locked(
    cbm_daemon_application_t *application, const char *project_key) {
    for (cbm_daemon_application_index_record_t *record = application->index_records; record;
         record = record->next) {
        if (strcmp(record->project_key, project_key) == 0) {
            return record;
        }
    }
    return NULL;
}

/* Find or create; NULL only on allocation failure (bookkeeping is then
 * skipped, never the index itself). */
static cbm_daemon_application_index_record_t *application_index_record_get_locked(
    cbm_daemon_application_t *application, const char *project_key) {
    cbm_daemon_application_index_record_t *record =
        application_index_record_find_locked(application, project_key);
    if (record) {
        return record;
    }
    record = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*record));
    if (!record || !(record->project_key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, project_key))) {
        cbm_free(CBM_MEM_CLASS_OTHER, record);
        return NULL;
    }
    record->state = "queued";
    record->next = application->index_records;
    application->index_records = record;
    return record;
}

static void application_index_records_free(cbm_daemon_application_index_record_t *record) {
    while (record) {
        cbm_daemon_application_index_record_t *next = record->next;
        cbm_free(CBM_MEM_CLASS_OTHER, record->project_key);
        cbm_free(CBM_MEM_CLASS_OTHER, record->error);
        cbm_free(CBM_MEM_CLASS_OTHER, record);
        record = next;
    }
}

/* A new physical job for the project begins a fresh attempt record. The
 * cut-short marker deliberately survives: it describes the caller, and the
 * advice stays pending until a later call has carried it. */
static void application_index_record_begin_locked(cbm_daemon_application_job_t *job) {
    cbm_daemon_application_index_record_t *record =
        application_index_record_get_locked(job->application, job->project_key);
    if (!record) {
        return;
    }
    record->state = "queued";
    record->async = false;
    application_utc_now(record->started_at);
    record->finished_at[0] = '\0';
    cbm_free(CBM_MEM_CLASS_OTHER, record->error);
    record->error = NULL;
}

/* The first content text of a tool result, bounded for a status summary. */
static char *application_tool_result_summary(const char *response) {
    yyjson_doc *doc = response ? yyjson_read(response, strlen(response), 0) : NULL;
    yyjson_val *root = doc ? yyjson_doc_get_root(doc) : NULL;
    yyjson_val *content = root && yyjson_is_obj(root) ? yyjson_obj_get(root, "content") : NULL;
    yyjson_val *first = content && yyjson_is_arr(content) ? yyjson_arr_get_first(content) : NULL;
    yyjson_val *text = first && yyjson_is_obj(first) ? yyjson_obj_get(first, "text") : NULL;
    char *summary = NULL;
    if (text && yyjson_is_str(text)) {
        const char *value = yyjson_get_str(text);
        size_t length = strlen(value);
        if (length >= APPLICATION_RECORD_ERROR_CAP) {
            length = APPLICATION_RECORD_ERROR_CAP - 1U;
            /* Never split a UTF-8 sequence. */
            while (length > 0 && ((unsigned char)value[length] & 0xC0U) == 0x80U) {
                length--;
            }
        }
        summary = cbm_alloc(CBM_MEM_CLASS_OTHER, length + 1U);
        if (summary) {
            memcpy(summary, value, length);
            summary[length] = '\0';
        }
    }
    yyjson_doc_free(doc);
    return summary;
}

static void application_index_record_finish_locked(cbm_daemon_application_job_t *job) {
    cbm_daemon_application_index_record_t *record =
        application_index_record_get_locked(job->application, job->project_key);
    if (!record) {
        return;
    }
    record->state = job->successful ? "succeeded" : job->cancelled ? "cancelled" : "failed";
    application_utc_now(record->finished_at);
    cbm_free(CBM_MEM_CLASS_OTHER, record->error);
    record->error = job->successful ? NULL : application_tool_result_summary(job->response);
}

/* A synchronous caller stopped waiting before its index finished. */
static void application_index_record_mark_cut_short_locked(cbm_daemon_application_t *application,
                                                           const char *project_key) {
    cbm_daemon_application_index_record_t *record =
        application_index_record_get_locked(application, project_key);
    if (record) {
        record->sync_cut_short = true;
    }
}

static void application_index_record_cut_short_locked(cbm_daemon_application_job_t *job) {
    if (job && !job->terminal) {
        application_index_record_mark_cut_short_locked(job->application, job->project_key);
    }
}

/* Reap completed job threads only after every logical demand subscription and
 * watcher callback storage waiter has released the job. Exactly one caller
 * removes a job under the mutex. */
static void application_jobs_reap_completed(cbm_daemon_application_t *application) {
    for (;;) {
        cbm_daemon_application_job_t *reap = NULL;
        cbm_mutex_lock(&application->mutex);
        cbm_daemon_application_job_t **cursor = &application->jobs;
        while (*cursor) {
            if ((*cursor)->thread_done && (*cursor)->subscribers == 0 &&
                (*cursor)->watcher_waiters == 0) {
                reap = *cursor;
                *cursor = reap->next;
                reap->next = NULL;
                break;
            }
            cursor = &(*cursor)->next;
        }
        cbm_mutex_unlock(&application->mutex);
        if (!reap) {
            return;
        }
        if (reap->thread_started) {
            (void)cbm_thread_join(&reap->thread);
        }
        application_job_free(reap);
    }
}

typedef enum {
    APPLICATION_ATTEMPT_TERMINAL = 0,
    APPLICATION_ATTEMPT_START_FAILED,
    APPLICATION_ATTEMPT_CANCELLED,
} application_attempt_status_t;

typedef struct {
    cbm_index_worker_result_t result;
    bool has_result;
    char log_path[APPLICATION_PATH_CAP];
} application_attempt_t;

static atomic_flag g_application_tmp_lock = ATOMIC_FLAG_INIT;

static void application_tmp_lock(void) {
    while (atomic_flag_test_and_set_explicit(&g_application_tmp_lock, memory_order_acquire)) {
        cbm_usleep(1000);
    }
}

static void application_tmp_unlock(void) {
    atomic_flag_clear_explicit(&g_application_tmp_lock, memory_order_release);
}

static bool application_cache_dir(char out[APPLICATION_PATH_CAP]) {
    char configured[APPLICATION_PATH_CAP] = {0};
    if (cbm_safe_getenv("CBM_CACHE_DIR", configured, sizeof(configured), NULL) && configured[0]) {
        int written = snprintf(out, APPLICATION_PATH_CAP, "%s", configured);
        if (written <= 0 || written >= APPLICATION_PATH_CAP) {
            return false;
        }
        cbm_normalize_path_sep(out);
        return true;
    }
    char home[APPLICATION_PATH_CAP] = {0};
    if (!cbm_safe_getenv("HOME", home, sizeof(home), NULL) || !home[0]) {
        (void)cbm_safe_getenv("USERPROFILE", home, sizeof(home), NULL);
    }
    if (!home[0]) {
        return false;
    }
    int written = snprintf(out, APPLICATION_PATH_CAP, "%s/.cache/codebase-memory-mcp", home);
    if (written <= 0 || written >= APPLICATION_PATH_CAP) {
        return false;
    }
    cbm_normalize_path_sep(out);
    return true;
}

static bool application_unique_recovery_file(char out[APPLICATION_PATH_CAP], const char *kind) {
    char cache[APPLICATION_PATH_CAP] = {0};
    char directory[APPLICATION_PATH_CAP] = {0};
    int written;
    if (application_cache_dir(cache)) {
        written = snprintf(directory, sizeof(directory), "%s/logs", cache);
        if (written <= 0 || written >= (int)sizeof(directory) ||
            !cbm_mkdir_p_ex(directory, 0700, CBM_MKDIR_FOLLOW_OWNED)) {
            return false;
        }
    } else {
        written = snprintf(directory, sizeof(directory), "%s", cbm_tmpdir());
        if (written <= 0 || written >= (int)sizeof(directory)) {
            return false;
        }
    }
    written = snprintf(out, APPLICATION_PATH_CAP, "%s/.daemon-index-%s-XXXXXX", directory, kind);
    if (written <= 0 || written >= APPLICATION_PATH_CAP) {
        out[0] = '\0';
        return false;
    }
    application_tmp_lock();
    int descriptor = cbm_mkstemp(out);
    application_tmp_unlock();
    if (descriptor < 0) {
        out[0] = '\0';
        return false;
    }
    (void)application_close(descriptor);
    return true;
}

static bool application_recovery_files_create(char marker_path[APPLICATION_PATH_CAP],
                                              char quarantine_path[APPLICATION_PATH_CAP]) {
    if (!application_unique_recovery_file(marker_path, "marker")) {
        return false;
    }
    if (!application_unique_recovery_file(quarantine_path, "quarantine")) {
        (void)cbm_unlink(marker_path);
        marker_path[0] = '\0';
        return false;
    }
    return true;
}

static void application_recovery_files_remove(const char *marker_path,
                                              const char *quarantine_path) {
    if (marker_path && marker_path[0]) {
        (void)cbm_unlink(marker_path);
    }
    if (quarantine_path && quarantine_path[0]) {
        (void)cbm_unlink(quarantine_path);
    }
}

static bool application_truncate_file(const char *path) {
    FILE *file = cbm_fopen(path, "wb");
    return file && fclose(file) == 0;
}

static bool application_job_cancel_requested(cbm_daemon_application_job_t *job);
static size_t application_worker_memory_slice_locked(cbm_daemon_application_t *application,
                                                     size_t *active_jobs_out);

static char **application_read_suspects(cbm_daemon_application_job_t *job, const char *path,
                                        int *count_out, bool *cancelled_out) {
    *count_out = 0;
    *cancelled_out = false;
    int64_t marker_size = cbm_file_size(path);
    if (marker_size < 0 || marker_size > APPLICATION_MARKER_MAX_BYTES) {
        return NULL;
    }
    FILE *file = cbm_fopen(path, "rb");
    if (!file) {
        return NULL;
    }
    char **open_paths = NULL;
    int open_count = 0;
    int open_capacity = 0;
    bool allocation_failed = false;
    size_t lines_read = 0;
    char line[APPLICATION_PATH_CAP];
    while (fgets(line, sizeof(line), file)) {
        if ((lines_read++ & 255U) == 0U && application_job_cancel_requested(job)) {
            *cancelled_out = true;
            allocation_failed = true;
            break;
        }
        size_t length = strlen(line);
        if (length == 0 || line[length - 1] != '\n') {
            break;
        }
        line[--length] = '\0';
        if (length > 0 && line[length - 1] == '\r') {
            line[--length] = '\0';
        }
        if (length < 3 || (line[0] != 'S' && line[0] != 'D') || line[1] != ' ') {
            continue;
        }
        const char *relative = line + 2;
        if (line[0] == 'S') {
            if (open_count >= APPLICATION_MAX_SUSPECTS) {
                allocation_failed = true;
                break;
            }
            bool already_open = false;
            for (int i = 0; i < open_count && !already_open; i++) {
                already_open = strcmp(open_paths[i], relative) == 0;
            }
            if (already_open) {
                continue;
            }
            if (open_count == open_capacity) {
                int next_capacity = open_capacity ? open_capacity * 2 : 16;
                char **next = realloc(open_paths, (size_t)next_capacity * sizeof(*next));
                if (!next) {
                    allocation_failed = true;
                    break;
                }
                open_paths = next;
                open_capacity = next_capacity;
            }
            char *copy = cbm_strdup(relative);
            if (!copy) {
                allocation_failed = true;
                break;
            }
            open_paths[open_count++] = copy;
        } else {
            for (int i = 0; i < open_count; i++) {
                if (strcmp(open_paths[i], relative) == 0) {
                    free(open_paths[i]);
                    memmove(&open_paths[i], &open_paths[i + 1],
                            (size_t)(open_count - i - 1) * sizeof(*open_paths));
                    open_count--;
                    break;
                }
            }
        }
    }
    (void)fclose(file);
    if (allocation_failed) {
        for (int i = 0; i < open_count; i++) {
            free(open_paths[i]);
        }
        free(open_paths);
        return NULL;
    }
    if (open_count == 0) {
        free(open_paths);
        return NULL;
    }
    *count_out = open_count;
    return open_paths;
}

static void application_free_suspects(char **suspects, int count) {
    if (!suspects) {
        return;
    }
    for (int i = 0; i < count; i++) {
        free(suspects[i]);
    }
    free(suspects);
}

static bool application_suspect_contains(char **suspects, int count, const char *relative) {
    for (int i = 0; i < count; i++) {
        if (strcmp(suspects[i], relative) == 0) {
            return true;
        }
    }
    return false;
}

static bool application_append_quarantine(const char *path, const char *relative,
                                          const char *phase) {
    if (!relative || !relative[0] || strpbrk(relative, "\r\n\t")) {
        return false;
    }
    FILE *file = cbm_fopen(path, "ab");
    if (!file) {
        return false;
    }
    bool written = fprintf(file, "%s\t%s\n", relative, phase) >= 0;
    return fclose(file) == 0 && written;
}

static int application_max_restarts(void) {
    char value[32] = {0};
    if (!cbm_safe_getenv("CBM_INDEX_MAX_RESTARTS", value, sizeof(value), NULL) || !value[0]) {
        return APPLICATION_DEFAULT_MAX_RESTARTS;
    }
    char *end = NULL;
    long parsed = strtol(value, &end, 10);
    return end && *end == '\0' && parsed > 0 && parsed <= INT_MAX
               ? (int)parsed
               : APPLICATION_DEFAULT_MAX_RESTARTS;
}

static void application_attempt_init(application_attempt_t *attempt) {
    memset(attempt, 0, sizeof(*attempt));
    attempt->result.outcome = CBM_PROC_SPAWN_FAILED;
    attempt->result.exit_code = -1;
}

static void application_attempt_free(application_attempt_t *attempt) {
    free(attempt->result.response);
    attempt->result.response = NULL;
}

static bool application_job_cancel_requested(cbm_daemon_application_job_t *job) {
    cbm_daemon_application_t *application = job->application;
    cbm_mutex_lock(&application->mutex);
    bool cancelled = job->cancel_requested || application->stopping;
    cbm_mutex_unlock(&application->mutex);
    return cancelled;
}

static bool application_project_keys_conflict(const char *left, const char *right) {
    return left && right &&
           (strcmp(left, right) == 0 || strcmp(left, "*") == 0 || strcmp(right, "*") == 0);
}

static bool application_mutation_conflicts_locked(cbm_daemon_application_t *application,
                                                  const char *project_key) {
    for (cbm_daemon_application_mutation_t *mutation = application->mutations; mutation;
         mutation = mutation->next) {
        if (application_project_keys_conflict(mutation->project_key, project_key)) {
            return true;
        }
    }
    return false;
}

static bool application_job_reserves_project_locked(cbm_daemon_application_t *application,
                                                    const char *project_key) {
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (!job->terminal && application_project_keys_conflict(job->project_key, project_key)) {
            return true;
        }
    }
    return false;
}

static bool application_mutation_begin_internal(cbm_daemon_application_t *application,
                                                cbm_daemon_application_session_t *session,
                                                const char *project_key, bool wait) {
    if (!application || !project_key || !project_key[0]) {
        return false;
    }
    cbm_daemon_application_mutation_t *reserved = NULL;
    for (;;) {
        cbm_mutex_lock(&application->mutex);
        bool cancelled =
            application->stopping || (session && application_request_cancelled_locked(session));
        bool busy = application_mutation_conflicts_locked(application, project_key) ||
                    application_job_reserves_project_locked(application, project_key);
        if (!cancelled && !busy) {
            cbm_daemon_application_mutation_t *mutation = calloc(1, sizeof(*mutation));
            if (mutation) {
                mutation->project_key = cbm_strdup(project_key);
            }
            if (!mutation || !mutation->project_key) {
                if (mutation) {
                    free(mutation->project_key);
                    free(mutation);
                }
                cbm_mutex_unlock(&application->mutex);
                return false;
            }
            mutation->next = application->mutations;
            application->mutations = mutation;
            application->active_mutations++;
            cbm_mutex_unlock(&application->mutex);
            reserved = mutation;
            break;
        }
        cbm_mutex_unlock(&application->mutex);
        if (cancelled || !wait) {
            return false;
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }

    if (!application->project_locks) {
        return true;
    }
    for (;;) {
        uint64_t now = cbm_now_ms();
        uint64_t deadline = now > UINT64_MAX - 100U ? UINT64_MAX : now + 100U;
        cbm_project_lock_lease_t *lease = NULL;
        cbm_private_file_lock_status_t status =
            wait ? cbm_project_lock_acquire(application->project_locks, project_key, deadline, NULL,
                                            &lease)
                 : cbm_project_lock_try_acquire(application->project_locks, project_key, &lease);
        if (status == CBM_PRIVATE_FILE_LOCK_OK && lease) {
            cbm_mutex_lock(&application->mutex);
            bool cancelled =
                application->stopping || (session && application_request_cancelled_locked(session));
            cbm_mutex_unlock(&application->mutex);
            if (cancelled) {
                application_project_lock_release_fully(&lease);
                status = CBM_PRIVATE_FILE_LOCK_BUSY;
            } else {
                reserved->project_lock_lease = lease;
                return true;
            }
        }
        application_project_lock_release_fully(&lease);

        cbm_mutex_lock(&application->mutex);
        bool cancelled =
            application->stopping || (session && application_request_cancelled_locked(session));
        if (status != CBM_PRIVATE_FILE_LOCK_BUSY || cancelled || !wait) {
            cbm_daemon_application_mutation_t **cursor = &application->mutations;
            while (*cursor && *cursor != reserved) {
                cursor = &(*cursor)->next;
            }
            if (*cursor == reserved) {
                *cursor = reserved->next;
                if (application->active_mutations > 0) {
                    application->active_mutations--;
                }
            }
            cbm_mutex_unlock(&application->mutex);
            free(reserved->project_key);
            free(reserved);
            if (status != CBM_PRIVATE_FILE_LOCK_BUSY) {
                cbm_log_error("daemon.project_lock_failed", "project", project_key, "action",
                              "refuse_mutation");
            }
            return false;
        }
        cbm_mutex_unlock(&application->mutex);
    }
}

bool cbm_daemon_application_project_mutation_try_begin(cbm_daemon_application_t *application,
                                                       const char *project) {
    return application_mutation_begin_internal(application, NULL, project, false);
}

void cbm_daemon_application_project_mutation_end(cbm_daemon_application_t *application,
                                                 const char *project) {
    if (!application || !project || !project[0]) {
        return;
    }
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_mutation_t *mutation = application->mutations;
    while (mutation && strcmp(mutation->project_key, project) != 0) {
        mutation = mutation->next;
    }
    if (!mutation || mutation->releasing) {
        cbm_mutex_unlock(&application->mutex);
        return;
    }
    mutation->releasing = true;
    cbm_mutex_unlock(&application->mutex);

    /* Keep the logical reservation visible until the native lease is gone.
     * Otherwise another in-daemon operation can observe an apparently free
     * project and enter the OS-lock wait during the release handoff. */
    application_project_lock_release_fully(&mutation->project_lock_lease);

    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_mutation_t **cursor = &application->mutations;
    while (*cursor && *cursor != mutation) {
        cursor = &(*cursor)->next;
    }
    if (*cursor == mutation) {
        *cursor = mutation->next;
        if (application->active_mutations > 0) {
            application->active_mutations--;
        }
    }
    cbm_mutex_unlock(&application->mutex);
    free(mutation->project_key);
    free(mutation);
}

static bool application_watcher_mutation_begin(void *context, const char *project) {
    return cbm_daemon_application_project_mutation_try_begin(context, project);
}

static void application_watcher_mutation_end(void *context, const char *project) {
    cbm_daemon_application_project_mutation_end(context, project);
}

static void application_watcher_project_pruned(void *context, const char *project) {
    cbm_daemon_application_t *application = context;
    if (!application || !project) {
        return;
    }
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_watch_t *watch = application_find_watch_locked(application, project);
    if (watch) {
        /* The watcher already removed its physical entry. Invalidate every
         * logical subscriber so a later successful index can re-register it. */
        application_remove_watch_entry_locked(application, watch, false);
    }
    cbm_mutex_unlock(&application->mutex);
}

static bool application_session_mutation_begin(void *context, const char *project) {
    cbm_daemon_application_session_t *session = context;
    return session &&
           application_mutation_begin_internal(session->application, session, project, true);
}

static bool application_session_mutation_try_begin(void *context, const char *project) {
    cbm_daemon_application_session_t *session = context;
    return session &&
           application_mutation_begin_internal(session->application, session, project, false);
}

static void application_session_mutation_end(void *context, const char *project) {
    cbm_daemon_application_session_t *session = context;
    if (session) {
        cbm_daemon_application_project_mutation_end(session->application, project);
    }
}

static bool application_job_wait_for_mutations(cbm_daemon_application_job_t *job) {
    cbm_daemon_application_t *application = job->application;
    for (;;) {
        cbm_mutex_lock(&application->mutex);
        bool cancelled = job->cancel_requested || application->stopping;
        bool busy = application_mutation_conflicts_locked(application, job->project_key);
        cbm_mutex_unlock(&application->mutex);
        if (cancelled) {
            return false;
        }
        if (!busy) {
            return true;
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
}

static void application_cancelled_result(cbm_index_worker_result_t *result) {
    memset(result, 0, sizeof(*result));
    result->outcome = CBM_PROC_KILLED;
    result->exit_code = -1;
    result->cancellation_requested = true;
    result->tree_quiesced = true;
}

/* Only an enabled worker limit can end a job in a worker resource failure, the
 * one response the request facts feed; without one nothing is read. */
static void application_job_request_facts_begin(cbm_daemon_application_job_t *job) {
    cbm_index_resource_policy_t policy;
    char error[CBM_SZ_256] = {0};
    if (cbm_mcp_index_policy_from_internal_args(job->args_json, &policy, error, sizeof(error)) &&
        (cbm_index_policy_worker_enabled(&policy) || policy.max_task_temp_bytes.enabled)) {
        cbm_mcp_index_request_facts_begin(job->args_json, &job->request_facts);
    }
}

static application_attempt_status_t application_job_run_attempt(cbm_daemon_application_job_t *job,
                                                                const char *marker_path,
                                                                const char *quarantine_path,
                                                                application_attempt_t *attempt) {
    application_attempt_init(attempt);
    cbm_daemon_application_t *application = job->application;
    if (application_job_cancel_requested(job)) {
        return APPLICATION_ATTEMPT_CANCELLED;
    }

    /* Decision 2 (#1997 #832): the slice is decided at spawn time from the jobs
     * active right now (this job included), so a lone worker may use the whole
     * aggregate and concurrent jobs split it. The divisor is logged so a
     * fail-whole verdict can be read against the budget the worker really had. */
    size_t active_jobs = 0;
    cbm_mutex_lock(&application->mutex);
    size_t memory_budget_bytes = application_worker_memory_slice_locked(application, &active_jobs);
    size_t aggregate_memory_budget_bytes = application->aggregate_memory_budget_bytes;
    cbm_mutex_unlock(&application->mutex);
    if (memory_budget_bytes > 0) {
        char active_text[32];
        char aggregate_text[32];
        char slice_text[32];
        (void)snprintf(active_text, sizeof(active_text), "%zu", active_jobs);
        (void)snprintf(aggregate_text, sizeof(aggregate_text), "%zu",
                       aggregate_memory_budget_bytes / (1024U * 1024U));
        (void)snprintf(slice_text, sizeof(slice_text), "%zu",
                       memory_budget_bytes / (1024U * 1024U));
        cbm_log_info("daemon.index.worker_budget", "project", job->project_key, "active_jobs",
                     active_text, "aggregate_mb", aggregate_text, "slice_mb", slice_text);
    }

    cbm_daemon_application_worker_t worker = NULL;
    if (job->request_started_ms == 0) {
        job->request_started_ms = cbm_index_worker_now_ms();
    }
    if (!job->request_facts_begun) {
        job->request_facts_begun = true;
        application_job_request_facts_begin(job);
    }
    application_tmp_lock();
    int start_result = application->worker_ops.start(
        application->worker_ops.context, job->args_json, memory_budget_bytes, marker_path,
        quarantine_path, job->request_started_ms, &worker);
    application_tmp_unlock();
    if (start_result != 0 || !worker) {
        return application_job_cancel_requested(job) ? APPLICATION_ATTEMPT_CANCELLED
                                                     : APPLICATION_ATTEMPT_START_FAILED;
    }

    cbm_mutex_lock(&application->mutex);
    job->worker = worker;
    job->worker_started = true;
    bool cancel_now = job->cancel_requested || application->stopping;
    cbm_mutex_unlock(&application->mutex);
    if (cancel_now) {
        /* The worker thread owns this handle until destroy below. Invoke the
         * external supervisor without the application mutex held. */
        (void)application->worker_ops.cancel(application->worker_ops.context, worker);
    }

    const cbm_index_worker_result_t *borrowed = NULL;
    for (;;) {
        cbm_index_worker_poll_t state =
            application->worker_ops.poll(application->worker_ops.context, worker, &borrowed);
        if (state == CBM_INDEX_WORKER_POLL_TERMINAL) {
            break;
        }
        cbm_mutex_lock(&application->mutex);
        bool cancel_pending =
            (job->cancel_requested || application->stopping) && job->worker == worker;
        cbm_mutex_unlock(&application->mutex);
        if (cancel_pending || state == CBM_INDEX_WORKER_POLL_ERROR) {
            (void)application->worker_ops.cancel(application->worker_ops.context, worker);
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }

    if (borrowed) {
        attempt->result = *borrowed;
        attempt->result.response = borrowed->response ? cbm_strdup(borrowed->response) : NULL;
        attempt->has_result = true;
    }
    const char *worker_log =
        application->worker_ops.log_path(application->worker_ops.context, worker);
    if (worker_log) {
        (void)snprintf(attempt->log_path, sizeof(attempt->log_path), "%s", worker_log);
    }

    cbm_mutex_lock(&application->mutex);
    if (job->worker == worker) {
        job->worker = NULL;
    }
    bool cancelled = job->cancel_requested || application->stopping;
    cbm_mutex_unlock(&application->mutex);
    application->worker_ops.destroy(application->worker_ops.context, worker);

    if (cancelled) {
        if (!attempt->has_result) {
            application_cancelled_result(&attempt->result);
            attempt->has_result = true;
        } else {
            attempt->result.cancellation_requested = true;
        }
    }
    return APPLICATION_ATTEMPT_TERMINAL;
}

static char *application_job_failure_response(const cbm_index_worker_result_t *result,
                                              const char *log_path) {
    char message[1024];
    if (result && result->cancellation_requested) {
        (void)snprintf(message, sizeof(message),
                       "index operation cancelled before completion (its last waiting "
                       "client disconnected or the daemon stopped). %s",
                       CBM_MCP_INDEX_ASYNC_HINT);
    } else if (result && (result->supervision_failed || !result->tree_quiesced)) {
        (void)snprintf(message, sizeof(message),
                       "index worker containment failed (%s); inspect log: %s",
                       cbm_proc_outcome_str(result->outcome), log_path ? log_path : "unavailable");
    } else if (result && result->response_missing) {
        /* #1300: name the silent clean exit, where it stopped, and the log. */
        const char *log = log_path                ? log_path
                          : result->worker_log[0] ? result->worker_log
                                                  : "unavailable";
        (void)snprintf(message, sizeof(message),
                       "index worker exited cleanly (exit 0) without writing a response; the "
                       "index was not published; last phase reached: %s; inspect log: %s",
                       result->last_phase[0] ? result->last_phase : "unknown", log);
    } else if (result) {
        (void)snprintf(message, sizeof(message),
                       "index worker ended with %s (exit=%d, signal=%d); inspect log: %s",
                       cbm_proc_outcome_str(result->outcome), result->exit_code,
                       result->term_signal, log_path ? log_path : "unavailable");
    } else {
        (void)snprintf(message, sizeof(message), "index worker could not be started");
    }
    return cbm_mcp_text_result(message, true);
}

static cbm_mcp_supervised_result_disposition_t application_attempt_disposition(
    cbm_daemon_application_job_t *job, application_attempt_t *attempt) {
    if (application_job_cancel_requested(job)) {
        if (!attempt->has_result) {
            application_cancelled_result(&attempt->result);
            attempt->has_result = true;
        } else {
            attempt->result.cancellation_requested = true;
        }
    }
    return cbm_mcp_supervised_result_disposition(0, attempt->has_result ? &attempt->result : NULL);
}

static void application_record_attempt(const application_attempt_t *attempt,
                                       cbm_index_worker_result_t *last_result,
                                       bool *have_last_result,
                                       char last_log[APPLICATION_PATH_CAP]) {
    *last_result = attempt->result;
    last_result->response = NULL;
    *have_last_result = attempt->has_result;
    last_log[0] = '\0';
    if (attempt->log_path[0]) {
        (void)snprintf(last_log, APPLICATION_PATH_CAP, "%s", attempt->log_path);
    }
}

static void application_record_cancelled(cbm_index_worker_result_t *last_result,
                                         bool *have_last_result,
                                         char last_log[APPLICATION_PATH_CAP]) {
    application_cancelled_result(last_result);
    *have_last_result = true;
    last_log[0] = '\0';
}

static cbm_index_resource_t application_resource_from_name(const char *name) {
    for (int resource = CBM_INDEX_RESOURCE_FILES;
         resource <= CBM_INDEX_RESOURCE_DISCOVERY_DURATION_MS; resource++) {
        if (name && strcmp(name, cbm_index_resource_name((cbm_index_resource_t)resource)) == 0) {
            return (cbm_index_resource_t)resource;
        }
    }
    return CBM_INDEX_RESOURCE_NONE;
}

static bool application_response_error_metadata(const char *response, char *code, size_t code_size,
                                                cbm_index_resource_violation_t *violation) {
    if (code && code_size > 0) {
        code[0] = '\0';
    }
    if (violation) {
        *violation = (cbm_index_resource_violation_t){0};
    }
    yyjson_doc *outer = response ? yyjson_read(response, strlen(response), 0) : NULL;
    yyjson_val *outer_root = outer ? yyjson_doc_get_root(outer) : NULL;
    yyjson_val *is_error =
        outer_root && yyjson_is_obj(outer_root) ? yyjson_obj_get(outer_root, "isError") : NULL;
    yyjson_val *content =
        outer_root && yyjson_is_obj(outer_root) ? yyjson_obj_get(outer_root, "content") : NULL;
    yyjson_val *first = content && yyjson_is_arr(content) ? yyjson_arr_get_first(content) : NULL;
    yyjson_val *text = first && yyjson_is_obj(first) ? yyjson_obj_get(first, "text") : NULL;
    yyjson_doc *inner = text && yyjson_is_str(text)
                            ? yyjson_read(yyjson_get_str(text), yyjson_get_len(text), 0)
                            : NULL;
    yyjson_val *inner_root = inner ? yyjson_doc_get_root(inner) : NULL;
    yyjson_val *inner_status =
        inner_root && yyjson_is_obj(inner_root) ? yyjson_obj_get(inner_root, "status") : NULL;
    bool failed = (is_error && yyjson_is_bool(is_error) && yyjson_get_bool(is_error)) ||
                  (inner_status && yyjson_is_str(inner_status) &&
                   strcmp(yyjson_get_str(inner_status), "error") == 0);
    if (failed && inner_root && yyjson_is_obj(inner_root)) {
        yyjson_val *failure_code = yyjson_obj_get(inner_root, "code");
        if (code && code_size > 0 && failure_code && yyjson_is_str(failure_code)) {
            (void)snprintf(code, code_size, "%s", yyjson_get_str(failure_code));
        }
        yyjson_val *resource = yyjson_obj_get(inner_root, "resource");
        yyjson_val *observed = yyjson_obj_get(inner_root, "observed");
        yyjson_val *limit = yyjson_obj_get(inner_root, "limit");
        if (violation && resource && yyjson_is_str(resource)) {
            violation->resource = application_resource_from_name(yyjson_get_str(resource));
            violation->probe_failed = code && strcmp(code, "resource_probe_failed") == 0;
            if (observed && yyjson_is_uint(observed) && limit && yyjson_is_uint(limit)) {
                violation->observed = yyjson_get_uint(observed);
                violation->limit = yyjson_get_uint(limit);
            }
        }
    }
    yyjson_doc_free(inner);
    yyjson_doc_free(outer);
    return failed;
}

static bool application_result_is_attributable_failure(
    const application_attempt_t *attempt, cbm_mcp_supervised_result_disposition_t disposition) {
    return disposition == CBM_MCP_SUPERVISED_RESULT_CONTAINED_FAILURE && attempt->has_result &&
           (attempt->result.outcome == CBM_PROC_CRASH || attempt->result.outcome == CBM_PROC_HANG);
}

typedef enum {
    APPLICATION_ATTEMPT_DECISION_STOP = 0,
    APPLICATION_ATTEMPT_DECISION_SUCCESS,
    APPLICATION_ATTEMPT_DECISION_RECOVERABLE,
} application_attempt_decision_t;

typedef struct {
    char *response;
    bool successful;
    bool response_is_error;
    bool unsafe_terminal;
    bool supervision_failed;
    cbm_index_worker_result_t last_result;
    bool have_last_result;
    char last_log[APPLICATION_PATH_CAP];
} application_job_execution_t;

static void application_job_execution_init(application_job_execution_t *execution) {
    memset(execution, 0, sizeof(*execution));
    application_cancelled_result(&execution->last_result);
}

static void application_job_execution_cancel(application_job_execution_t *execution) {
    application_record_cancelled(&execution->last_result, &execution->have_last_result,
                                 execution->last_log);
    execution->unsafe_terminal = true;
}

/* A clean process exit means the response was delivered, not that indexing
 * succeeded. The pipeline reports preserved-index aborts and publication errors
 * as ordinary MCP tool results with isError=true. Keep that response for MCP
 * callers, but do not publish a successful UI/background job or retry it as a
 * crashed worker. Older successful responses may omit isError. */
static bool application_index_response_succeeded(const char *response) {
    yyjson_doc *document = response ? yyjson_read_opts((char *)response, strlen(response), 0,
                                                       cbm_json_writer_allocator(), NULL)
                                    : NULL;
    yyjson_val *root = document ? yyjson_doc_get_root(document) : NULL;
    yyjson_val *error = yyjson_obj_get(root, "isError");
    bool succeeded = yyjson_is_obj(root) && yyjson_is_arr(yyjson_obj_get(root, "content")) &&
                     (!error || yyjson_is_false(error));
    yyjson_doc_free(document);
    return succeeded;
}

static application_attempt_decision_t application_consume_attempt(
    cbm_daemon_application_job_t *job, application_attempt_t *attempt,
    application_job_execution_t *execution, cbm_proc_outcome_t *failure_outcome) {
    cbm_mcp_supervised_result_disposition_t disposition =
        application_attempt_disposition(job, attempt);
    application_record_attempt(attempt, &execution->last_result, &execution->have_last_result,
                               execution->last_log);
    cbm_mcp_index_request_facts_record(&job->request_facts, &attempt->result);
    if (disposition == CBM_MCP_SUPERVISED_RESULT_SUCCESS) {
        execution->response = attempt->result.response;
        attempt->result.response = NULL;
        execution->successful = application_index_response_succeeded(execution->response);
        execution->response_is_error =
            execution->response &&
            application_response_error_metadata(execution->response, NULL, 0, NULL);
        application_attempt_free(attempt);
        return APPLICATION_ATTEMPT_DECISION_SUCCESS;
    }
    if (disposition == CBM_MCP_SUPERVISED_RESULT_RESOURCE_FAILURE) {
        execution->response = cbm_mcp_index_worker_resource_response(
            job->args_json, &attempt->result, &job->request_facts);
        execution->response_is_error = execution->response != NULL;
        application_attempt_free(attempt);
        return APPLICATION_ATTEMPT_DECISION_STOP;
    }
    if (disposition == CBM_MCP_SUPERVISED_RESULT_UNSAFE_TERMINAL) {
        execution->unsafe_terminal = true;
        execution->supervision_failed =
            attempt->has_result && !attempt->result.cancellation_requested &&
            (attempt->result.supervision_failed || !attempt->result.tree_quiesced);
        application_attempt_free(attempt);
        return APPLICATION_ATTEMPT_DECISION_STOP;
    }
    if (application_result_is_attributable_failure(attempt, disposition)) {
        *failure_outcome = attempt->result.outcome;
        application_attempt_free(attempt);
        return APPLICATION_ATTEMPT_DECISION_RECOVERABLE;
    }
    application_attempt_free(attempt);
    return APPLICATION_ATTEMPT_DECISION_STOP;
}

static bool application_recovery_record_suspects(
    cbm_daemon_application_job_t *job, const char *marker_path, const char *quarantine_path,
    cbm_proc_outcome_t outcome, int recovery_index, char ***previous_suspects, int *previous_count,
    int *quarantined, application_job_execution_t *execution) {
    int suspect_count = 0;
    bool cancelled = false;
    char **suspects = application_read_suspects(job, marker_path, &suspect_count, &cancelled);
    if (cancelled || application_job_cancel_requested(job)) {
        application_free_suspects(suspects, suspect_count);
        application_job_execution_cancel(execution);
        return false;
    }
    if (!suspects || suspect_count == 0) {
        application_free_suspects(suspects, suspect_count);
        cbm_log_warn("daemon.index.recovery_unattributable", "action", "stop");
        return false;
    }
    if (*previous_suspects) {
        const char *pick = NULL;
        for (int i = 0; i < suspect_count && !pick; i++) {
            if (application_suspect_contains(*previous_suspects, *previous_count, suspects[i])) {
                pick = suspects[i];
            }
        }
        if (!pick) {
            application_free_suspects(suspects, suspect_count);
            cbm_log_warn("daemon.index.recovery_unattributable", "action", "stop");
            return false;
        }
        const char *phase = outcome == CBM_PROC_HANG ? "hang" : "crash";
        if (!application_append_quarantine(quarantine_path, pick, phase)) {
            cbm_log_warn("daemon.index.quarantine_write_fail", "path", pick);
            application_free_suspects(suspects, suspect_count);
            return false;
        }
        (*quarantined)++;
        char attempt_text[32];
        (void)snprintf(attempt_text, sizeof(attempt_text), "%d", recovery_index + 1);
        cbm_log_warn("daemon.index.file_quarantined", "path", pick, "outcome", phase, "attempt",
                     attempt_text);
    }
    application_free_suspects(*previous_suspects, *previous_count);
    *previous_suspects = suspects;
    *previous_count = suspect_count;
    return true;
}

static void application_job_try_partial(cbm_daemon_application_job_t *job,
                                        const char *quarantine_path, int quarantined,
                                        application_job_execution_t *execution) {
    if (application_job_cancel_requested(job)) {
        application_job_execution_cancel(execution);
        return;
    }
    application_attempt_t attempt;
    application_attempt_status_t status =
        application_job_run_attempt(job, NULL, quarantine_path, &attempt);
    if (status == APPLICATION_ATTEMPT_CANCELLED) {
        application_job_execution_cancel(execution);
        return;
    }
    if (status != APPLICATION_ATTEMPT_TERMINAL) {
        return;
    }
    cbm_proc_outcome_t failure_outcome = CBM_PROC_SPAWN_FAILED;
    application_attempt_decision_t decision =
        application_consume_attempt(job, &attempt, execution, &failure_outcome);
    if (decision == APPLICATION_ATTEMPT_DECISION_SUCCESS) {
        char quarantined_text[32];
        (void)snprintf(quarantined_text, sizeof(quarantined_text), "%d", quarantined);
        cbm_log_warn("daemon.index.recovery_partial", "quarantined", quarantined_text);
    }
}

static void application_job_recover(cbm_daemon_application_job_t *job,
                                    application_job_execution_t *execution) {
    if (application_job_cancel_requested(job)) {
        application_job_execution_cancel(execution);
        return;
    }
    char marker_path[APPLICATION_PATH_CAP] = {0};
    char quarantine_path[APPLICATION_PATH_CAP] = {0};
    if (!application_recovery_files_create(marker_path, quarantine_path)) {
        return;
    }

    int quarantined = 0;
    char **previous_suspects = NULL;
    int previous_count = 0;
    int recovery_cap = application_max_restarts();
    for (int recovery_index = 0; recovery_index < recovery_cap; recovery_index++) {
        if (application_job_cancel_requested(job)) {
            application_job_execution_cancel(execution);
            break;
        }
        if (!application_truncate_file(marker_path)) {
            break;
        }
        application_attempt_t attempt;
        application_attempt_status_t status =
            application_job_run_attempt(job, marker_path, quarantine_path, &attempt);
        if (status == APPLICATION_ATTEMPT_CANCELLED) {
            application_job_execution_cancel(execution);
            break;
        }
        if (status != APPLICATION_ATTEMPT_TERMINAL) {
            break;
        }
        cbm_proc_outcome_t failure_outcome = CBM_PROC_SPAWN_FAILED;
        application_attempt_decision_t decision =
            application_consume_attempt(job, &attempt, execution, &failure_outcome);
        if (decision != APPLICATION_ATTEMPT_DECISION_RECOVERABLE ||
            !application_recovery_record_suspects(
                job, marker_path, quarantine_path, failure_outcome, recovery_index,
                &previous_suspects, &previous_count, &quarantined, execution)) {
            break;
        }
    }
    application_free_suspects(previous_suspects, previous_count);
    if (!execution->response && !execution->unsafe_terminal && quarantined > 0) {
        application_job_try_partial(job, quarantine_path, quarantined, execution);
    }
    application_recovery_files_remove(marker_path, quarantine_path);
}

/* A capacity/cancellation conflict is resolved by the terminal publication
 * that freed the project or global slot. Admit waiting session auto-index work
 * at that same boundary so an otherwise-idle MCP session does not need to send
 * another request merely to make background progress. Caller holds mutex. */
static void application_auto_index_retry_pending_locked(cbm_daemon_application_t *application) {
    if (application->stopping) {
        return;
    }
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        if (!session->auto_index_retry_pending || session->auto_index_subscribed ||
            session->session_cancelled || !session->context_set) {
            continue;
        }
        const char *project = cbm_mcp_server_session_project(session->mcp);
        const char *root_path = cbm_mcp_server_session_root(session->mcp);
        if (!project || !project[0] || !root_path || !root_path[0]) {
            session->auto_index_retry_pending = false;
            continue;
        }
        if (!application_session_workspace_allowed(session, "auto_index_retry")) {
            session->auto_index_retry_pending = false;
            application_refresh_watch_locked(session);
            continue;
        }
        if (application_regular_db_exists(project)) {
            session->auto_index_retry_pending = false;
            application_refresh_watch_locked(session);
            continue;
        }
        /* ignore_worktrees can be turned on after this session was queued for
         * a capacity slot. Initial admission already skips linked worktrees;
         * retry must apply the same gate or the pending checkout is indexed
         * once a slot opens. */
        if (cbm_mcp_ignore_worktrees_enabled(session->mcp) &&
            cbm_git_is_linked_worktree(root_path)) {
            session->auto_index_retry_pending = false;
            cbm_log_info("daemon.autoindex.skipped", "project", project, "reason",
                         "linked_worktree");
            application_refresh_watch_locked(session);
            continue;
        }
        char *args = application_auto_index_args(application, true, root_path);
        if (!args) {
            continue;
        }
        application_job_subscribe_status_t subscribe_status = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
        cbm_daemon_application_job_t *retry = application_job_subscribe_locked(
            application, project, root_path, args, &subscribe_status);
        free(args);
        if (retry) {
            session->auto_index_job = retry;
            session->auto_index_subscribed = true;
            session->auto_index_retry_pending = false;
            cbm_log_info("daemon.autoindex.admission_retried", "project", project);
            continue;
        }
        if (subscribe_status == APPLICATION_JOB_SUBSCRIBE_BUSY) {
            /* No further distinct job can fit until another terminal publish. */
            break;
        }
    }
}

/* Begin the attempt record. On the job thread, never under application->mutex:
 * begin waits for the project's record lock and writes the record, and a
 * request for any other project must not wait behind that. A job whose
 * thread never starts therefore records no attempt: its request was refused
 * before anything ran, and the caller retries. */
static void application_job_attempt_begin(cbm_daemon_application_job_t *job) {
    const char *origin = application_index_origin(job->args_json);
    cbm_index_resource_policy_t policy;
    char policy_error[CBM_SZ_256] = {0};
    if (cbm_mcp_index_policy_from_internal_args(job->args_json, &policy, policy_error,
                                                sizeof(policy_error))) {
        job->attempt_recorded =
            cbm_mcp_index_attempt_begin(job->project_key, job->root_path, origin, &policy,
                                        strcmp(origin, "watcher") == 0, job->attempt_id);
    }
    if (!job->attempt_recorded) {
        cbm_log_warn("daemon.index.attempt_record", "project", job->project_key, "state",
                     "unavailable");
    }
}

/* Take the pending watcher mark under the mutex, write it outside. */
static void application_job_flush_watcher_mark(cbm_daemon_application_job_t *job) {
    cbm_daemon_application_t *application = job->application;
    cbm_mutex_lock(&application->mutex);
    bool pending = job->watcher_mark_pending;
    job->watcher_mark_pending = false;
    cbm_mutex_unlock(&application->mutex);
    if (pending && job->attempt_recorded &&
        !cbm_mcp_index_attempt_mark_watcher_change(job->project_key, job->attempt_id)) {
        cbm_log_warn("daemon.index.attempt_record", "project", job->project_key, "state",
                     "watcher_mark_write_failed");
    }
}

static void application_job_publish(cbm_daemon_application_job_t *job,
                                    application_job_execution_t *execution) {
    if (!execution->response) {
        execution->response = application_job_failure_response(
            execution->have_last_result ? &execution->last_result : NULL,
            execution->last_log[0] ? execution->last_log : NULL);
    }
    bool cancelled = execution->have_last_result && execution->last_result.cancellation_requested;
    cbm_log(execution->successful ? CBM_LOG_INFO
            : cancelled           ? CBM_LOG_WARN
                                  : CBM_LOG_ERROR,
            "daemon.index.result", "project", job->project_key, "path", job->root_path, "status",
            execution->successful ? "indexed"
            : cancelled           ? "cancelled"
                                  : "failed",
            NULL);
    /* Marks that arrived while the attempt ran go in before its terminal
     * state, so a failed or cancelled record keeps them (a completed attempt
     * clears the flag, as it already did). */
    application_job_flush_watcher_mark(job);
    if (job->attempt_recorded) {
        bool attempt_completed = execution->successful && !execution->response_is_error;
        const char *state = attempt_completed ? "completed" : cancelled ? "cancelled" : "failed";
        const char *failure_code = NULL;
        const cbm_index_resource_violation_t *violation = NULL;
        char response_failure_code[CBM_SZ_128] = {0};
        cbm_index_resource_violation_t response_violation = {0};
        if (!attempt_completed && !cancelled) {
            if (application_response_error_metadata(execution->response, response_failure_code,
                                                    sizeof(response_failure_code),
                                                    &response_violation)) {
                failure_code = response_failure_code[0] ? response_failure_code : "index_failed";
                if (response_violation.resource != CBM_INDEX_RESOURCE_NONE) {
                    violation = &response_violation;
                }
            } else if (execution->have_last_result &&
                       execution->last_result.resource_violation.resource !=
                           CBM_INDEX_RESOURCE_NONE) {
                violation = &execution->last_result.resource_violation;
                failure_code =
                    violation->probe_failed ? "resource_probe_failed" : "resource_limit_exceeded";
            } else if (execution->supervision_failed || execution->unsafe_terminal) {
                failure_code = "supervision_failed";
            } else if (!execution->have_last_result ||
                       execution->last_result.outcome == CBM_PROC_SPAWN_FAILED) {
                failure_code = "worker_start_failed";
            } else {
                failure_code = "index_failed";
            }
        } else if (cancelled) {
            failure_code = "cancelled";
        }
        if (!cbm_mcp_index_attempt_transition(job->project_key, job->root_path, job->attempt_id,
                                              state, failure_code, violation, attempt_completed)) {
            cbm_log_warn("daemon.index.attempt_record", "project", job->project_key, "state",
                         "terminal_write_failed");
        }
    }
    cbm_daemon_application_t *application = job->application;
    if (g_application_after_attempt_terminal_for_test) {
        g_application_after_attempt_terminal_for_test(
            application, job->project_key, g_application_after_attempt_terminal_context_for_test);
    }
    cbm_mutex_lock(&application->mutex);
    /* A watcher request that joined after the terminal record was written.
     * Once job->terminal is set below no later request can join this job (a
     * new one starts its own attempt), so this is the last mark it can get. */
    bool late_watcher_mark = job->watcher_mark_pending;
    job->watcher_mark_pending = false;
    job->response = execution->response;
    job->successful = execution->successful;
    job->cancelled = execution->have_last_result && execution->last_result.cancellation_requested;
    job->supervision_failed = execution->supervision_failed ||
                              (execution->unsafe_terminal && execution->have_last_result &&
                               !execution->last_result.cancellation_requested);
    job->terminal = true;
    job->thread_done = true;
    application_index_watch_publish_locked(job);
    application_index_record_finish_locked(job);
    if (job->async_owned) {
        /* The async reference ends with the job; terminal, so no cancel. */
        job->async_owned = false;
        application_job_unsubscribe_locked(job);
    }
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        if (session->auto_index_job != job || !session->auto_index_subscribed) {
            continue;
        }
        session->auto_index_job = NULL;
        session->auto_index_subscribed = false;
        application_job_unsubscribe_locked(job);
        if (job->successful) {
            application_refresh_watch_locked(session);
        }
    }
    application_auto_index_retry_pending_locked(application);
    cbm_mem_class_flush_thread();
    cbm_mutex_unlock(&application->mutex);
    /* Written onto the finished record: the flag only, the state stays
     * terminal, and the next attempt's begin carries it. Safe after the
     * unlock: a terminal job is freed only after this thread is joined. */
    if (late_watcher_mark && job->attempt_recorded &&
        !cbm_mcp_index_attempt_mark_watcher_change(job->project_key, job->attempt_id)) {
        cbm_log_warn("daemon.index.attempt_record", "project", job->project_key, "state",
                     "watcher_mark_write_failed");
    }
}

static void *application_job_thread(void *opaque) {
    cbm_daemon_application_job_t *job = opaque;
    application_job_execution_t execution;
    application_job_execution_init(&execution);
    /* Deterministic-interleaving seam: a held gate parks this thread before
     * its first pre-start cancel check, so tests can force the
     * cancel-wins-before-worker-start ordering that otherwise needs a
     * descheduled thread on a loaded runner (CI is never a lottery: the
     * interleaving must be reproducible by construction). */
    while (
        atomic_load_explicit(&g_application_hold_job_before_start_for_test, memory_order_acquire)) {
        cbm_usleep(1000);
    }
    application_job_attempt_begin(job);
    application_job_flush_watcher_mark(job);

    /* The linked non-terminal job is the daemon-internal reservation: it
     * coalesces identical requests and blocks same-project daemon mutations.
     * The physical worker is the sole owner of the cross-process project lock,
     * so the daemon must not pre-acquire that same native lease here. */
    if (!application_job_wait_for_mutations(job)) {
        application_job_execution_cancel(&execution);
    } else {
        if (job->attempt_recorded &&
            !cbm_mcp_index_attempt_transition(job->project_key, job->root_path, job->attempt_id,
                                              "running", NULL, NULL, false)) {
            cbm_log_warn("daemon.index.attempt_record", "project", job->project_key, "state",
                         "running_write_failed");
        }
        application_attempt_t attempt;
        application_attempt_status_t status =
            application_job_run_attempt(job, NULL, NULL, &attempt);
        if (status == APPLICATION_ATTEMPT_CANCELLED) {
            application_job_execution_cancel(&execution);
        } else if (status == APPLICATION_ATTEMPT_TERMINAL) {
            cbm_proc_outcome_t failure_outcome = CBM_PROC_SPAWN_FAILED;
            application_attempt_decision_t decision =
                application_consume_attempt(job, &attempt, &execution, &failure_outcome);
            if (decision == APPLICATION_ATTEMPT_DECISION_RECOVERABLE) {
                application_job_recover(job, &execution);
            }
        }
    }
    application_job_publish(job, &execution);
    return NULL;
}

static cbm_daemon_application_job_t *application_find_job_locked(
    cbm_daemon_application_t *application, const char *project_key) {
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (strcmp(job->project_key, project_key) == 0) {
            return job;
        }
    }
    return NULL;
}

/* Terminal jobs may remain linked while their original waiters copy the
 * published response. They are immutable history, not coalescing targets for
 * a later request of the same project. */
static cbm_daemon_application_job_t *application_find_active_job_locked(
    cbm_daemon_application_t *application, const char *project_key) {
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (!job->terminal && strcmp(job->project_key, project_key) == 0) {
            return job;
        }
    }
    return NULL;
}

/* A watcher request joined this non-terminal job. Memory only: the job thread
 * writes the mark (application_job_flush_watcher_mark, or after the terminal
 * record in application_job_publish), so no record I/O happens here under
 * application->mutex. */
static void application_job_note_watcher_locked(cbm_daemon_application_job_t *job) {
    job->watcher_mark_pending = true;
}

bool cbm_daemon_application_note_watcher_change_for_test(cbm_daemon_application_t *application,
                                                         const char *project_key) {
    if (!application || !project_key) {
        return false;
    }
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_job_t *job =
        application_find_active_job_locked(application, project_key);
    if (job) {
        application_job_note_watcher_locked(job);
    }
    cbm_mutex_unlock(&application->mutex);
    return job != NULL;
}

static char *application_index_project_key(const char *root_path, const char *args_json) {
    yyjson_doc *doc = yyjson_read_opts((char *)args_json, strlen(args_json), 0,
                                       cbm_json_writer_allocator(), NULL);
    const char *override = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "name"));
    char *key = cbm_project_name_from_path(override && override[0] ? override : root_path);
    yyjson_doc_free(doc);
    return key;
}

static const char *application_index_origin(const char *args_json) {
    yyjson_doc *doc = args_json ? yyjson_read_opts((char *)args_json, strlen(args_json), 0,
                                                   cbm_json_writer_allocator(), NULL)
                                : NULL;
    const char *raw = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "_cbm_index_origin"));
    const char *origin = "explicit";
    if (raw && strcmp(raw, "auto") == 0) {
        origin = "auto";
    } else if (raw && strcmp(raw, "watcher") == 0) {
        origin = "watcher";
    }
    yyjson_doc_free(doc);
    return origin;
}

static size_t application_active_job_count_locked(cbm_daemon_application_t *application) {
    size_t count = 0;
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (!job->terminal) {
            count++;
        }
    }
    return count;
}

/* Decision 2 (#1997 #832): a worker's memory slice is the aggregate budget
 * divided by the jobs active at spawn time. The job being spawned is already
 * in the table, so the divisor never drops below one; a zero aggregate means
 * "no cap" and the worker falls back to its own RAM-fraction budget.
 *
 * The daemon's resident adjacency layers (store/graph_mem.h) are part of the
 * same aggregate, so workers split what is left after them. They are capped at
 * a quarter of the daemon budget, which the aggregate defaults to; only a
 * smaller configured aggregate can be exceeded, and then every job still gets
 * at least one byte, as above — a zero slice would read as "no cap". */
static size_t application_worker_memory_slice_locked(cbm_daemon_application_t *application,
                                                     size_t *active_jobs_out) {
    size_t active = application_active_job_count_locked(application);
    if (active == 0) {
        active = 1;
    }
    if (active_jobs_out) {
        *active_jobs_out = active;
    }
    size_t aggregate = application->aggregate_memory_budget_bytes;
    if (aggregate == 0) {
        return 0;
    }
    size_t held = cbm_graph_mem_cached_bytes();
    size_t available = held < aggregate ? aggregate - held : 0;
    if (available < active) {
        available = active;
    }
    return available / active;
}

/* Compare the effective index request, not its JSON spelling. yyjson's deep
 * equality treats object member order as insignificant, while the small
 * normalization below removes values that the index handler interprets as
 * its defaults. Arrays remain order-sensitive and all non-default options are
 * preserved. */
static bool application_index_args_normalize_defaults(yyjson_mut_val *root) {
    if (!root || !yyjson_mut_is_obj(root)) {
        return false;
    }
    yyjson_mut_val *mode = yyjson_mut_obj_get(root, "mode");
    if (mode && (!yyjson_mut_is_str(mode) || yyjson_mut_equals_str(mode, "full"))) {
        (void)yyjson_mut_obj_remove_key(root, "mode");
    }
    yyjson_mut_val *persistence = yyjson_mut_obj_get(root, "persistence");
    if (persistence && (!yyjson_mut_is_bool(persistence) || !yyjson_mut_get_bool(persistence))) {
        (void)yyjson_mut_obj_remove_key(root, "persistence");
    }
    yyjson_mut_val *name = yyjson_mut_obj_get(root, "name");
    if (name && (!yyjson_mut_is_str(name) || yyjson_mut_get_len(name) == 0)) {
        (void)yyjson_mut_obj_remove_key(root, "name");
    }
    /* Automatic jobs carry _cbm_background, which picks the worker count and
     * never what is indexed, so an explicit request joins them. */
    (void)yyjson_mut_obj_remove_key(root, "_cbm_background");
    (void)yyjson_mut_obj_remove_key(root, "_cbm_index_origin");
    return true;
}

/* One directory is one root. The auto-index job spells repo_path the way the
 * session policy holds it - the platform's native form, backslashes on
 * Windows - while an explicit index_repository request arrives in the
 * handler's forward-slash spelling. Compared byte-exact the two never matched
 * on Windows, and the request was refused as an options conflict instead of
 * joining the job already running for its root. The policy keeps its
 * spelling: the sensitive-root and allowed-root containment checks match it
 * byte-exact against HOME and the granted roots, and respelling it there
 * admitted $HOME. So the fold happens here, on this comparison's private copy,
 * and nothing the daemon stores changes. */
static bool application_index_args_fold_repo_path(yyjson_mut_doc *document) {
    yyjson_mut_val *root = yyjson_mut_doc_get_root(document);
    yyjson_mut_val *repo_path = yyjson_mut_obj_get(root, "repo_path");
    if (!repo_path || !yyjson_mut_is_str(repo_path)) {
        return true;
    }
    char *folded = strdup(yyjson_mut_get_str(repo_path));
    if (!folded) {
        return false;
    }
    cbm_normalize_path_sep(folded);
    yyjson_mut_val *key = yyjson_mut_str(document, "repo_path");
    yyjson_mut_val *value = yyjson_mut_strcpy(document, folded);
    free(folded);
    return key && value && yyjson_mut_obj_replace(root, key, value);
}

static bool application_index_args_equal(const char *left, const char *right) {
    if (!left || !right) {
        return false;
    }
    yyjson_doc *left_source = yyjson_read(left, strlen(left), 0);
    yyjson_doc *right_source = yyjson_read(right, strlen(right), 0);
    yyjson_mut_doc *left_copy = left_source ? yyjson_doc_mut_copy(left_source, NULL) : NULL;
    yyjson_mut_doc *right_copy = right_source ? yyjson_doc_mut_copy(right_source, NULL) : NULL;
    yyjson_mut_val *left_root = left_copy ? yyjson_mut_doc_get_root(left_copy) : NULL;
    yyjson_mut_val *right_root = right_copy ? yyjson_mut_doc_get_root(right_copy) : NULL;
    bool equal = application_index_args_normalize_defaults(left_root) &&
                 application_index_args_normalize_defaults(right_root) &&
                 application_index_args_fold_repo_path(left_copy) &&
                 application_index_args_fold_repo_path(right_copy) &&
                 yyjson_mut_equals(left_root, right_root);
    yyjson_mut_doc_free(left_copy);
    yyjson_mut_doc_free(right_copy);
    yyjson_doc_free(left_source);
    yyjson_doc_free(right_source);
    return equal;
}

bool cbm_daemon_application_index_args_equal_for_test(const char *left, const char *right) {
    return application_index_args_equal(left, right);
}

/* Caller holds application->mutex. Keeping watcher ownership validation and
 * this admission in the same critical section closes the unwatch race. */
static cbm_daemon_application_job_t *application_job_subscribe_locked(
    cbm_daemon_application_t *application, const char *project_key, const char *root_path,
    const char *args_json, application_job_subscribe_status_t *status_out) {
    *status_out = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
    if (application->stopping) {
        return NULL;
    }
    const char *origin = application_index_origin(args_json);
    bool watcher_request = strcmp(origin, "watcher") == 0;
    cbm_daemon_application_job_t *job =
        application_find_active_job_locked(application, project_key);
    if (job) {
        if (job->cancel_requested) {
            *status_out = APPLICATION_JOB_SUBSCRIBE_CANCELLING;
            return NULL;
        }
        if (!application_index_args_equal(job->args_json, args_json)) {
            *status_out = APPLICATION_JOB_SUBSCRIBE_OPTIONS_CONFLICT;
            return NULL;
        }
        job->subscribers++;
        if (watcher_request) {
            application_job_note_watcher_locked(job);
        }
        *status_out = APPLICATION_JOB_SUBSCRIBE_OK;
        return job;
    }

    if (application_active_job_count_locked(application) >= application->physical_job_limit) {
        char limit[32];
        (void)snprintf(limit, sizeof(limit), "%zu", application->physical_job_limit);
        cbm_log_warn("daemon.index.admission_busy", "limit", limit, "project", project_key);
        *status_out = APPLICATION_JOB_SUBSCRIBE_BUSY;
        return NULL;
    }

    job = calloc(1, sizeof(*job));
    if (job) {
        job->project_key = strdup(project_key);
        job->root_path = strdup(root_path);
        job->args_json = strdup(args_json);
    }
    if (!job || !job->project_key || !job->root_path || !job->args_json) {
        application_job_free(job);
        *status_out = APPLICATION_JOB_SUBSCRIBE_ALLOCATION_FAILED;
        return NULL;
    }
    job->application = application;
    job->subscribers = 1;
    /* The attempt record is begun by the job thread (application_job_attempt_begin). */
    job->next = application->jobs;
    application->jobs = job;
    if (application_job_thread_create(&job->thread, job) == 0) {
        job->thread_started = true;
        /* Still under the mutex, so this precedes the thread's publish. */
        application_index_record_begin_locked(job);
    } else {
        /* The job was linked only so a concurrently started thread could
         * observe its reservation. No thread exists on this path, so roll the
         * reservation back synchronously and let background callers retry. */
        application->jobs = job->next;
        job->next = NULL;
        application_job_free(job);
        *status_out = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
        cbm_log_warn("daemon.index.thread_start_failed", "action", "retry");
        return NULL;
    }
    *status_out = APPLICATION_JOB_SUBSCRIBE_OK;
    return job;
}

static cbm_daemon_application_job_t *application_job_subscribe(
    cbm_daemon_application_t *application, const char *project_key, const char *root_path,
    const char *args_json, application_job_subscribe_status_t *status_out) {
    application_jobs_reap_completed(application);
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_job_t *job = application_job_subscribe_locked(
        application, project_key, root_path, args_json, status_out);
    cbm_mutex_unlock(&application->mutex);
    return job;
}

static void application_job_unsubscribe_locked(cbm_daemon_application_job_t *job) {
    if (!job || job->subscribers == 0) {
        return;
    }
    job->subscribers--;
    if (job->subscribers == 0 && !job->terminal) {
        job->cancel_requested = true;
    }
}

/* Transfer a final session's subscription to the disconnect cleanup path so
 * the job cannot be reaped before that path has observed terminal containment.
 * Non-final subscriptions detach immediately and leave the shared worker live. */
static cbm_daemon_application_job_t *application_auto_index_release_locked(
    cbm_daemon_application_session_t *session) {
    if (!session || !session->auto_index_job || !session->auto_index_subscribed) {
        return NULL;
    }
    cbm_daemon_application_job_t *job = session->auto_index_job;
    session->auto_index_job = NULL;
    session->auto_index_subscribed = false;
    if (!job->terminal && job->subscribers == 1) {
        job->cancel_requested = true;
        return job;
    }
    application_job_unsubscribe_locked(job);
    return NULL;
}

static void application_auto_index_cancel_join(cbm_daemon_application_t *application,
                                               cbm_daemon_application_job_t *job) {
    if (!application || !job) {
        return;
    }
    uint64_t deadline = application_deadline_after(APPLICATION_BACKGROUND_REAP_MS);
    for (;;) {
        cbm_mutex_lock(&application->mutex);
        bool terminal = job->terminal && job->thread_done;
        if (terminal) {
            application_job_unsubscribe_locked(job);
        }
        cbm_mutex_unlock(&application->mutex);
        if (terminal) {
            application_jobs_reap_completed(application);
            return;
        }
        if (cbm_now_ms() >= deadline) {
            application_cleanup_force_terminate("auto_index_cleanup");
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
}

static void application_update_cancel_locked(cbm_daemon_application_t *application) {
    if (!application->update_generation_started || application->update_thread_done) {
        return;
    }
    application->update_cancel_requested = true;
    if (application->update_worker) {
        (void)application->update_ops.cancel(application->update_ops.context,
                                             application->update_worker);
    }
}

static bool application_update_owner_release_locked(cbm_daemon_application_session_t *session) {
    if (!session || !session->update_owner) {
        return false;
    }
    cbm_daemon_application_t *application = session->application;
    session->update_owner = false;
    if (application->update_owners > 0) {
        application->update_owners--;
    }
    if (application->update_owners == 0) {
        application_update_cancel_locked(application);
        return application->update_thread_started;
    }
    return false;
}

static bool application_update_version_valid(const char *version) {
    if (!version || !version[0] || strlen(version) >= APPLICATION_UPDATE_VERSION_CAP) {
        return false;
    }
    for (const unsigned char *cursor = (const unsigned char *)version; *cursor; cursor++) {
        if (!(isalnum(*cursor) || *cursor == '.' || *cursor == '-' || *cursor == '_' ||
              *cursor == '+')) {
            return false;
        }
    }
    return true;
}

static void application_update_publish_terminal_locked(cbm_daemon_application_t *application,
                                                       const char *latest_version,
                                                       bool completed_generation) {
    if (!application->update_cancel_requested && application_update_version_valid(latest_version) &&
        cbm_compare_versions(latest_version, cbm_cli_get_version()) > 0) {
        (void)snprintf(application->update_notice, sizeof(application->update_notice),
                       "Update available: %s -> %s -- run: codebase-memory-mcp update  |  "
                       "Enjoying codebase-memory-mcp? Please leave a star: "
                       "https://github.com/DeusData/codebase-memory-mcp",
                       cbm_cli_get_version(), latest_version);
        cbm_log_info("update.available", "current", cbm_cli_get_version(), "latest",
                     latest_version);
    }
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        session->update_owner = false;
    }
    application->update_owners = 0;
    application->update_worker = NULL;
    /* A clean/poll-terminal generation is immutable daemon history and is
     * replayed to late sessions. Cancellation and worker-start failure did
     * not perform a check, so they release the generation slot for retry once
     * this thread has been joined. */
    application->update_generation_started = completed_generation;
    application->update_thread_done = true;
    application_auto_index_retry_pending_locked(application);
}

static void *application_update_thread(void *opaque) {
    cbm_daemon_application_t *application = opaque;
    cbm_daemon_application_update_worker_t worker = NULL;
    if (application->update_ops.start(application->update_ops.context, &worker) != 0 || !worker) {
        cbm_mutex_lock(&application->mutex);
        application_update_publish_terminal_locked(application, NULL, false);
        cbm_mutex_unlock(&application->mutex);
        return NULL;
    }

    cbm_mutex_lock(&application->mutex);
    application->update_worker = worker;
    if (application->update_cancel_requested || application->stopping ||
        application->update_owners == 0) {
        application_update_cancel_locked(application);
    }
    cbm_mutex_unlock(&application->mutex);

    const char *latest_version = NULL;
    for (;;) {
        cbm_daemon_application_update_poll_t status =
            application->update_ops.poll(application->update_ops.context, worker, &latest_version);
        if (status != CBM_DAEMON_APPLICATION_UPDATE_POLL_RUNNING) {
            if (status == CBM_DAEMON_APPLICATION_UPDATE_POLL_ERROR) {
                latest_version = NULL;
            }
            break;
        }
        cbm_mutex_lock(&application->mutex);
        if (application->update_cancel_requested || application->stopping ||
            application->update_owners == 0) {
            application_update_cancel_locked(application);
        }
        cbm_mutex_unlock(&application->mutex);
        cbm_usleep(APPLICATION_UPDATE_POLL_US);
    }

    char version[APPLICATION_UPDATE_VERSION_CAP] = {0};
    if (latest_version && strlen(latest_version) < sizeof(version)) {
        (void)snprintf(version, sizeof(version), "%s", latest_version);
    }
    cbm_mutex_lock(&application->mutex);
    bool completed_generation = !application->update_cancel_requested && !application->stopping &&
                                application->update_owners > 0;
    application_update_publish_terminal_locked(application, version[0] ? version : NULL,
                                               completed_generation);
    cbm_mutex_unlock(&application->mutex);
    application->update_ops.destroy(application->update_ops.context, worker);
    return NULL;
}

static void application_update_subscribe_locked(cbm_daemon_application_session_t *session) {
    cbm_daemon_application_t *application = session->application;
    /* No provider, no generation. This is what makes "the daemon performs no
     * network request by default" a structural property rather than a promise:
     * with update_ops empty nothing is ever started, so no session can observe
     * a generation, become its owner, or wait on it. */
    if (!application->update_ops.start) {
        return;
    }
    if (application->update_generation_started) {
        if (application->update_thread_started && !application->update_thread_done &&
            !application->update_cancel_requested && !session->update_owner) {
            session->update_owner = true;
            application->update_owners++;
        }
        return;
    }
    /* A retryable generation may already be terminal but not yet joined. The
     * owning thread handle cannot be overwritten; the next request retries
     * after application_update_reap() clears it. */
    if (application->update_thread_started) {
        return;
    }
    application->update_generation_started = true;
    application->update_thread_done = false;
    application->update_cancel_requested = false;
    session->update_owner = true;
    application->update_owners = 1;
    if (cbm_thread_create(&application->update_thread, APPLICATION_JOB_THREAD_STACK,
                          application_update_thread, application) == 0) {
        application->update_thread_started = true;
        return;
    }
    session->update_owner = false;
    application->update_owners = 0;
    application->update_generation_started = false;
    application->update_thread_done = false;
    cbm_log_warn("daemon.update.thread_start_failed", "action", "retry");
}

static bool application_update_reap(cbm_daemon_application_t *application, bool wait,
                                    uint32_t timeout_ms) {
    if (!application) {
        return false;
    }
    uint64_t deadline = application_deadline_after(timeout_ms);
    for (;;) {
        bool join = false;
        cbm_mutex_lock(&application->mutex);
        if (!application->update_thread_started) {
            cbm_mutex_unlock(&application->mutex);
            return true;
        }
        if (application->update_thread_done && !application->update_thread_joining) {
            application->update_thread_joining = true;
            join = true;
        }
        cbm_mutex_unlock(&application->mutex);
        if (join) {
            bool joined = cbm_thread_join(&application->update_thread) == 0;
            cbm_mutex_lock(&application->mutex);
            if (joined) {
                application->update_thread_started = false;
            }
            application->update_thread_joining = false;
            cbm_mutex_unlock(&application->mutex);
            return joined;
        }
        if (!wait || cbm_now_ms() >= deadline) {
            return false;
        }
        cbm_usleep(APPLICATION_UPDATE_POLL_US);
    }
}

static bool application_index_args_add_policy(cbm_daemon_application_t *application,
                                              bool mutex_held, yyjson_mut_doc *document,
                                              yyjson_mut_val *root) {
    cbm_config_t *owned_config = NULL;
    cbm_config_t *config = application ? application->config : NULL;
    if (!config) {
        owned_config = cbm_config_open(cbm_resolve_cache_dir());
        config = owned_config;
    }
    cbm_index_resource_policy_t policy;
    char error[CBM_SZ_256] = {0};
    bool loaded = cbm_config_load_index_policy(config, &policy, error, sizeof(error));
    /* The worker reads no config: a doc_candidates setting the user set
     * travels with the request; unset, the worker's index mode decides. */
    bool doc_candidates_encoded =
        !loaded || cbm_mcp_index_doc_candidates_add_to_args(document, root, config);
    cbm_config_close(owned_config);
    if (!loaded) {
        cbm_log_error("daemon.index.policy", "error", error);
        return false;
    }
    cbm_system_info_t system = cbm_system_info();
    /* Strict measures itself against the per-worker slice, which is what the
     * daemon budgets for one index today. */
    uint64_t soft_budget = 0;
    if (application) {
        soft_budget =
            (uint64_t)(mutex_held ? application_worker_memory_slice_locked(application, NULL)
                                  : cbm_daemon_application_worker_memory_budget_bytes(application));
    }
    cbm_index_policy_finalize(&policy, (uint64_t)system.total_ram, soft_budget);
    return doc_candidates_encoded && cbm_mcp_index_policy_add_to_args(document, root, &policy);
}

static char *application_index_args_replace_policy(cbm_daemon_application_t *application,
                                                   const char *args_json) {
    yyjson_doc *source = args_json ? yyjson_read(args_json, strlen(args_json), 0) : NULL;
    yyjson_mut_doc *document = source ? yyjson_doc_mut_copy(source, NULL) : NULL;
    yyjson_doc_free(source);
    yyjson_mut_val *root = document ? yyjson_mut_doc_get_root(document) : NULL;
    if (!root || !yyjson_mut_is_obj(root)) {
        yyjson_mut_doc_free(document);
        return NULL;
    }
    while (yyjson_mut_obj_get(root, "_cbm_index_policy")) {
        (void)yyjson_mut_obj_remove_key(root, "_cbm_index_policy");
    }
    char *rewritten =
        application_index_args_add_policy(application, false, document, root)
            ? yyjson_mut_write_opts(document, 0, cbm_json_writer_allocator(), NULL, NULL)
            : NULL;
    yyjson_mut_doc_free(document);
    return rewritten;
}

static char *application_auto_index_args(cbm_daemon_application_t *application, bool mutex_held,
                                         const char *root_path) {
    yyjson_mut_doc *document = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = document ? yyjson_mut_obj(document) : NULL;
    if (!document || !root) {
        yyjson_mut_doc_free(document);
        return NULL;
    }
    yyjson_mut_doc_set_root(document, root);
    bool encoded = yyjson_mut_obj_add_strcpy(document, root, "repo_path", root_path) &&
                   yyjson_mut_obj_add_str(document, root, "_cbm_index_origin", "auto") &&
                   application_index_args_add_policy(application, mutex_held, document, root) &&
                   yyjson_mut_obj_add_bool(document, root, "_cbm_background", true);
    char *args = encoded ? yyjson_mut_write(document, 0, NULL) : NULL;
    yyjson_mut_doc_free(document);
    return args;
}

static void application_background_initialize_impl(cbm_daemon_application_session_t *session) {
    if (!session || !session->application || !session->context_set ||
        session->tool_profile != CBM_MCP_TOOL_PROFILE_ALL || session->hook_event ||
        session->hook_dialect) {
        return;
    }
    cbm_daemon_application_t *application = session->application;
    const char *project = cbm_mcp_server_session_project(session->mcp);
    const char *root_path = cbm_mcp_server_session_root(session->mcp);
    if (!project || !project[0] || !root_path || !root_path[0]) {
        return;
    }
    /* Join a terminal retryable update generation before reusing its single
     * thread slot. This is non-blocking unless the thread already published
     * terminal state. */
    (void)application_update_reap(application, false, 0);
    bool db_exists = application_regular_db_exists(project);
    bool auto_index = application->config &&
                      cbm_config_get_bool(application->config, CBM_CONFIG_AUTO_INDEX, false);
    int auto_index_limit =
        application->config ? cbm_config_get_int(application->config, CBM_CONFIG_AUTO_INDEX_LIMIT,
                                                 CBM_MCP_DEFAULT_AUTO_INDEX_LIMIT)
                            : CBM_MCP_DEFAULT_AUTO_INDEX_LIMIT;
    int tracked_files = -1;
    bool auto_index_candidate = auto_index && !db_exists;
    if (auto_index_candidate &&
        !application_session_workspace_allowed(session, "auto_index_discovery")) {
        auto_index_candidate = false;
    }
    if (auto_index_candidate && cbm_mcp_ignore_worktrees_enabled(session->mcp) &&
        cbm_git_is_linked_worktree(root_path)) {
        cbm_log_info("daemon.autoindex.skipped", "project", project, "reason", "linked_worktree");
        auto_index_candidate = false;
    }
    bool within_auto_index_limit =
        !auto_index_candidate ||
        cbm_mcp_auto_index_within_file_limit(root_path, auto_index_limit, &tracked_files);
    if (auto_index_candidate && !within_auto_index_limit) {
        char files[32];
        char limit[32];
        (void)snprintf(files, sizeof(files), "%d", tracked_files);
        (void)snprintf(limit, sizeof(limit), "%d", auto_index_limit);
        cbm_log_warn("daemon.autoindex.skipped", "project", project, "reason",
                     tracked_files >= 0 ? "too_many_files" : "unsafe_or_unavailable_path", "files",
                     files, "limit", limit);
    }
    bool args_required = auto_index_candidate && within_auto_index_limit;
    char *args = args_required ? application_auto_index_args(application, false, root_path) : NULL;
    application_jobs_reap_completed(application);
    cbm_mutex_lock(&application->mutex);
    if (application->stopping || application_request_cancelled_locked(session)) {
        cbm_mutex_unlock(&application->mutex);
        free(args);
        return;
    }
    session->background_eligible = true;
    application_update_subscribe_locked(session);
    bool attempt_auto_index = !session->auto_index_subscribed &&
                              (!session->auto_index_evaluated || session->auto_index_retry_pending);
    if (attempt_auto_index) {
        session->auto_index_evaluated = true;
        session->auto_index_retry_pending = false;
    }
    if (attempt_auto_index && args) {
        application_job_subscribe_status_t subscribe_status = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
        cbm_daemon_application_job_t *job = application_job_subscribe_locked(
            application, project, root_path, args, &subscribe_status);
        if (job) {
            session->auto_index_job = job;
            session->auto_index_subscribed = true;
        } else {
            session->auto_index_retry_pending =
                subscribe_status == APPLICATION_JOB_SUBSCRIBE_BUSY ||
                subscribe_status == APPLICATION_JOB_SUBSCRIBE_CANCELLING ||
                subscribe_status == APPLICATION_JOB_SUBSCRIBE_OPTIONS_CONFLICT ||
                subscribe_status == APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE ||
                subscribe_status == APPLICATION_JOB_SUBSCRIBE_ALLOCATION_FAILED;
            cbm_log_warn("daemon.autoindex.admission_failed", "project", project, "action",
                         session->auto_index_retry_pending ? "retry" : "skip");
        }
    } else if (attempt_auto_index && args_required && !args) {
        /* JSON allocation is a transient resource failure, not a permanent
         * policy decision. Retry at the next coordinator opportunity. */
        session->auto_index_retry_pending = true;
    }
    cbm_mutex_unlock(&application->mutex);
    free(args);
    application_refresh_watch(session);
}

static void application_background_initialize(cbm_daemon_application_session_t *session) {
    application_background_initialize_impl(session);
    atomic_fetch_add_explicit(&g_application_background_initializes_for_test, 1,
                              memory_order_release);
}

static bool application_jsonrpc_success(const char *response) {
    yyjson_doc *document = response ? yyjson_read(response, strlen(response), 0) : NULL;
    yyjson_val *root = document ? yyjson_doc_get_root(document) : NULL;
    bool success = yyjson_is_obj(root) && yyjson_obj_get(root, "result") != NULL &&
                   yyjson_obj_get(root, "error") == NULL;
    yyjson_doc_free(document);
    return success;
}

static void application_update_notice_inject(cbm_daemon_application_session_t *session,
                                             char **response_io) {
    cbm_daemon_application_t *application = session->application;
    cbm_mutex_lock(&application->mutex);
    if (session->background_eligible && !session->update_notice_delivered &&
        !session->pending_update_notice && application->update_thread_done &&
        application->update_notice[0] &&
        cbm_mcp_jsonrpc_response_prepend_notice(response_io, application->update_notice)) {
        session->pending_update_notice = true;
    }
    cbm_mutex_unlock(&application->mutex);
}

static bool application_watch_job_subscription_exists_locked(
    cbm_daemon_application_t *application, cbm_daemon_application_session_t *session,
    cbm_daemon_application_job_t *job) {
    for (cbm_daemon_application_watch_job_subscription_t *subscription =
             application->watch_job_subscriptions;
         subscription; subscription = subscription->next) {
        if (subscription->session == session && subscription->job == job) {
            return true;
        }
    }
    return false;
}

/* Attach a newly registered logical watch to a watcher callback that was
 * already admitted for the same project/root. Without this step, closing the
 * pre-existing owners can cancel the physical worker while this late session
 * still expects the shared watch to remain live. Caller holds the mutex. */
static bool application_watch_job_subscribe_late_session_locked(
    cbm_daemon_application_session_t *session, cbm_daemon_application_watch_t *watch) {
    if (!session || !watch || !session->application) {
        return false;
    }
    cbm_daemon_application_t *application = session->application;
    cbm_daemon_application_job_t *job =
        application_find_active_job_locked(application, watch->project);
    if (!job || job->watcher_waiters == 0 ||
        !application_watch_root_matches(job->root_path, watch->root) ||
        application_watch_job_subscription_exists_locked(application, session, job)) {
        return true;
    }
    cbm_daemon_application_watch_job_subscription_t *subscription =
        calloc(1, sizeof(*subscription));
    if (!subscription) {
        return false;
    }
    subscription->session = session;
    subscription->job = job;
    subscription->next = application->watch_job_subscriptions;
    application->watch_job_subscriptions = subscription;
    job->subscribers++;
    return true;
}

/* Caller holds application->mutex. Allocate the complete change before
 * publishing any node so an allocation failure never leaves only a subset of
 * the exact live watch owners subscribed. */
static bool application_watch_job_subscribe_sessions_locked(cbm_daemon_application_t *application,
                                                            cbm_daemon_application_watch_t *watch,
                                                            cbm_daemon_application_job_t *job,
                                                            size_t *matched_out) {
    *matched_out = 0;
    if (!watch || !job || strcmp(watch->project, job->project_key) != 0 ||
        !application_watch_root_matches(watch->root, job->root_path)) {
        return true;
    }

    cbm_daemon_application_watch_job_subscription_t *pending = NULL;
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        if (session->session_cancelled || !session->context_set ||
            !application_session_has_watch_locked(session, watch)) {
            continue;
        }
        (*matched_out)++;
        if (application_watch_job_subscription_exists_locked(application, session, job)) {
            continue;
        }
        cbm_daemon_application_watch_job_subscription_t *subscription =
            calloc(1, sizeof(*subscription));
        if (!subscription) {
            while (pending) {
                cbm_daemon_application_watch_job_subscription_t *next = pending->next;
                free(pending);
                pending = next;
            }
            return false;
        }
        subscription->session = session;
        subscription->job = job;
        subscription->next = pending;
        pending = subscription;
    }

    while (pending) {
        cbm_daemon_application_watch_job_subscription_t *subscription = pending;
        pending = pending->next;
        subscription->next = application->watch_job_subscriptions;
        application->watch_job_subscriptions = subscription;
        job->subscribers++;
    }
    return true;
}

static void application_watch_job_unsubscribe_session_locked(
    cbm_daemon_application_session_t *session, const cbm_daemon_application_watch_t *watch) {
    if (!session || !session->application) {
        return;
    }
    cbm_daemon_application_watch_job_subscription_t **cursor =
        &session->application->watch_job_subscriptions;
    while (*cursor) {
        cbm_daemon_application_watch_job_subscription_t *subscription = *cursor;
        if (subscription->session != session ||
            (watch &&
             (strcmp(subscription->job->project_key, watch->project) != 0 ||
              !application_watch_root_matches(subscription->job->root_path, watch->root)))) {
            cursor = &subscription->next;
            continue;
        }
        *cursor = subscription->next;
        application_job_unsubscribe_locked(subscription->job);
        free(subscription);
    }
}

static void application_watch_job_unsubscribe_job_locked(cbm_daemon_application_t *application,
                                                         cbm_daemon_application_job_t *job) {
    cbm_daemon_application_watch_job_subscription_t **cursor =
        &application->watch_job_subscriptions;
    while (*cursor) {
        cbm_daemon_application_watch_job_subscription_t *subscription = *cursor;
        if (subscription->job != job) {
            cursor = &subscription->next;
            continue;
        }
        *cursor = subscription->next;
        application_job_unsubscribe_locked(job);
        free(subscription);
    }
}

static char *application_job_wait_for_session(cbm_daemon_application_session_t *session,
                                              cbm_daemon_application_job_t *job) {
    cbm_daemon_application_t *application = session->application;
    for (;;) {
        cbm_mutex_lock(&application->mutex);
        if (session->active_job != job || !session->active_job_subscribed) {
            cbm_mutex_unlock(&application->mutex);
            return cbm_mcp_text_result(
                "index operation cancelled for this session. " CBM_MCP_INDEX_ASYNC_HINT, true);
        }
        if (job->terminal) {
            char *response = job->response ? strdup(job->response) : NULL;
            session->active_job = NULL;
            session->active_job_subscribed = false;
            application_job_unsubscribe_locked(job);
            cbm_mutex_unlock(&application->mutex);
            application_jobs_reap_completed(application);
            return response ? response
                            : cbm_mcp_text_result("index coordinator lost its result", true);
        }
        cbm_mutex_unlock(&application->mutex);
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
}

static const char *application_index_admission_error(application_job_subscribe_status_t status) {
    if (status == APPLICATION_JOB_SUBSCRIBE_OPTIONS_CONFLICT) {
        return "another index operation for this project is active with different options";
    }
    if (status == APPLICATION_JOB_SUBSCRIBE_ALLOCATION_FAILED) {
        return "daemon index coordinator could not allocate an index job";
    }
    return "daemon index coordinator is stopping or unavailable";
}

/* The synchronous contract: wait for the whole index (queueing behind the
 * physical job limit); a cancelled request drops only its own reference. */
static char *application_index_execute_sync(cbm_daemon_application_session_t *session,
                                            const char *root_path, const char *args_json) {
    char *project_key = application_index_project_key(root_path, args_json);
    if (!project_key) {
        return cbm_mcp_text_result("failed to derive index project identity", true);
    }
    application_job_subscribe_status_t subscribe_status = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
    cbm_daemon_application_job_t *job = NULL;
    for (;;) {
        job = application_job_subscribe(session->application, project_key, root_path, args_json,
                                        &subscribe_status);
        if (job || (subscribe_status != APPLICATION_JOB_SUBSCRIBE_BUSY &&
                    subscribe_status != APPLICATION_JOB_SUBSCRIBE_CANCELLING)) {
            break;
        }
        /* Physical job limit reached (or a same-project cancel still
         * draining): QUEUE instead of surfacing a raw busy error. The
         * request thread blocks for the whole index anyway, so waiting for
         * a slot is the same contract — and the wait stays cancellable and
         * shutdown-aware (a stopping coordinator answers UNAVAILABLE, which
         * exits this loop with the error below). */
        atomic_fetch_add_explicit(&g_application_busy_queue_waits_for_test, 1,
                                  memory_order_release);
        cbm_mutex_lock(&session->application->mutex);
        bool queued_cancelled = application_request_cancelled_locked(session);
        if (queued_cancelled) {
            application_index_record_mark_cut_short_locked(session->application, project_key);
        }
        cbm_mutex_unlock(&session->application->mutex);
        if (queued_cancelled) {
            free(project_key);
            return cbm_mcp_text_result(
                "index operation cancelled for this session. " CBM_MCP_INDEX_ASYNC_HINT, true);
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
    free(project_key);
    if (!job) {
        return cbm_mcp_text_result(application_index_admission_error(subscribe_status), true);
    }
    cbm_mutex_lock(&session->application->mutex);
    if (application_request_cancelled_locked(session)) {
        application_index_record_cut_short_locked(job);
        application_job_unsubscribe_locked(job);
        cbm_mutex_unlock(&session->application->mutex);
        return cbm_mcp_text_result(
            "index operation cancelled for this session. " CBM_MCP_INDEX_ASYNC_HINT, true);
    }
    if (session->active_job) {
        application_job_unsubscribe_locked(job);
        cbm_mutex_unlock(&session->application->mutex);
        return cbm_mcp_text_result("this session already has an active index operation", true);
    }
    session->active_job = job;
    session->active_job_subscribed = true;
    application_index_watch_subscribe_locked(session, job, false);
    cbm_mutex_unlock(&session->application->mutex);
    return application_job_wait_for_session(session, job);
}

/* Take (and clear) the project's pending cut-short advice. Taken at the START
 * of a synchronous call: if this call is cut short too, its own cancel path
 * sets the marker again, so the advice is never consumed by a reply nobody
 * reads. */
static bool application_index_take_cut_short(cbm_daemon_application_t *application,
                                             const char *project_key) {
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_index_record_t *record =
        application_index_record_find_locked(application, project_key);
    bool pending = record && record->sync_cut_short;
    if (pending) {
        record->sync_cut_short = false;
    }
    cbm_mutex_unlock(&application->mutex);
    return pending;
}

#define APPLICATION_CUT_SHORT_NOTICE                                                            \
    "The previous synchronous index_repository call for this project was cut short before the " \
    "index finished (client cancel, call deadline or disconnect). " CBM_MCP_INDEX_ASYNC_HINT

static char *application_index_run_sync(cbm_daemon_application_session_t *session,
                                        const char *root_path, const char *args_json) {
    char *project_key = application_index_project_key(root_path, args_json);
    bool notice =
        project_key && application_index_take_cut_short(session->application, project_key);
    safe_free(project_key);
    char *response = application_index_execute_sync(session, root_path, args_json);
    return notice ? cbm_mcp_tool_result_add_notice(response, APPLICATION_CUT_SHORT_NOTICE)
                  : response;
}

static char *application_index_async_response(const char *project_key, const char *state,
                                              bool joined) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    char *json = NULL;
    if (root) {
        yyjson_mut_doc_set_root(doc, root);
        yyjson_mut_obj_add_strcpy(doc, root, "project", project_key);
        yyjson_mut_obj_add_str(doc, root, "state", state);
        yyjson_mut_obj_add_bool(doc, root, "async", true);
        yyjson_mut_obj_add_bool(doc, root, "joined", joined);
        yyjson_mut_obj_add_str(doc, root, "poll",
                               "call index_repository with the same repo_path and status: true "
                               "until state is succeeded, failed or cancelled");
        json = yyjson_mut_write(doc, 0, NULL);
    }
    yyjson_mut_doc_free(doc);
    char *result = cbm_mcp_text_result(json ? json : "{}", false);
    safe_free(json);
    return result;
}

/* #2144 user decision: refuse async where the job would certainly die with its
 * requester. A temporary (non-permanent) daemon stops and cancels every job
 * when its final live session ends. The one-shot tool channel (`cli ...`)
 * closes its session right after the reply, so if it is the only live session
 * the job is doomed. A long-lived MCP session - the IDE case this exists for -
 * stays connected and is a valid host even when it is the only one, as is any
 * other live session and every permanent (`daemon start`) generation. */
static bool application_async_host_missing(cbm_daemon_application_session_t *session) {
    cbm_daemon_application_t *application = session->application;
    cbm_mutex_lock(&application->mutex);
    bool other_live_session = false;
    for (cbm_daemon_application_session_t *other = application->sessions;
         other && !other_live_session; other = other->next) {
        other_live_session = other != session && !other->session_cancelled;
    }
    bool missing = !application->permanent && session->one_shot_request && !other_live_session;
    cbm_mutex_unlock(&application->mutex);
    return missing;
}

/* index_repository(async: true) (#2144): start or join the project's job and
 * return at once. The application keeps one subscriber reference until the
 * terminal publish, so neither this request returning, nor its client
 * cancelling, nor this session closing cancels the job: only daemon shutdown
 * (or the final live session of a non-permanent generation) does. Never
 * queues behind the physical job limit: a full daemon answers busy. */
#define APPLICATION_ASYNC_NEEDS_HOST                                                              \
    "async indexing needs a daemon that outlives this command: this one-shot call is the only "   \
    "client of a temporary daemon, which stops (cancelling the job) when the command exits. Run " \
    "`codebase-memory-mcp daemon start` (or keep an MCP session open), then retry; or call "      \
    "without async"

static char *application_index_start_async(cbm_daemon_application_session_t *session,
                                           const char *root_path, const char *args_json) {
    cbm_daemon_application_t *application = session->application;
    if (application_async_host_missing(session)) {
        return cbm_mcp_text_result(APPLICATION_ASYNC_NEEDS_HOST, true);
    }
    char *project_key = application_index_project_key(root_path, args_json);
    if (!project_key) {
        return cbm_mcp_text_result("failed to derive index project identity", true);
    }
    application_jobs_reap_completed(application);
    application_job_subscribe_status_t status = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
    cbm_mutex_lock(&application->mutex);
    /* Subscribe and claim in one critical section: the job cannot publish in
     * between, so the async reference is always released by its publish. */
    cbm_daemon_application_job_t *job =
        application_job_subscribe_locked(application, project_key, root_path, args_json, &status);
    bool joined = false;
    const char *state = "queued";
    if (job) {
        application_index_watch_subscribe_locked(session, job, true);
        joined = job->async_owned || job->subscribers > 1;
        if (job->async_owned) {
            application_job_unsubscribe_locked(job); /* one async reference per job */
        } else {
            job->async_owned = true;
        }
        state = job->worker_started ? "running" : "queued";
        cbm_daemon_application_index_record_t *record =
            application_index_record_get_locked(application, project_key);
        if (record) {
            record->async = true;
            record->sync_cut_short = false; /* the advice was taken */
        }
    }
    cbm_mutex_unlock(&application->mutex);
    char *result = NULL;
    if (job) {
        cbm_log_info("daemon.index.async", "project", project_key, "joined",
                     joined ? "true" : "false");
        result = application_index_async_response(project_key, state, joined);
    } else if (status == APPLICATION_JOB_SUBSCRIBE_BUSY) {
        result = cbm_mcp_text_result(
            "daemon index job limit reached; async requests do not queue. Retry async later, or "
            "call without async to wait for a slot",
            true);
    } else if (status == APPLICATION_JOB_SUBSCRIBE_CANCELLING) {
        result = cbm_mcp_text_result(
            "the previous index of this project is still being cancelled; retry async shortly",
            true);
    } else {
        result = cbm_mcp_text_result(application_index_admission_error(status), true);
    }
    safe_free(project_key);
    return result;
}

static char *application_index_execute(void *context, const char *root_path, const char *args_json,
                                       bool async) {
    cbm_daemon_application_session_t *session = context;
    if (!session || !root_path || !args_json) {
        return NULL;
    }
    char *trusted_args = application_index_args_replace_policy(session->application, args_json);
    if (!trusted_args) {
        return cbm_mcp_text_result("failed to resolve daemon index resource policy", true);
    }
    char *result = async ? application_index_start_async(session, root_path, trusted_args)
                         : application_index_run_sync(session, root_path, trusted_args);
    cbm_free(CBM_MEM_CLASS_OTHER, trusted_args);
    return result;
}

static void application_status_add_record(yyjson_mut_doc *doc, yyjson_mut_val *root,
                                          const cbm_daemon_application_index_record_t *record) {
    yyjson_mut_obj_add_bool(doc, root, "async", record->async);
    if (record->started_at[0]) {
        yyjson_mut_obj_add_strcpy(doc, root, "started_at", record->started_at);
    }
    if (record->finished_at[0]) {
        yyjson_mut_obj_add_strcpy(doc, root, "finished_at", record->finished_at);
    }
    if (record->error) {
        yyjson_mut_obj_add_strcpy(doc, root, "error", record->error);
    }
    if (record->sync_cut_short) {
        yyjson_mut_obj_add_str(doc, root, "notice", APPLICATION_CUT_SHORT_NOTICE);
    }
}

/* index_repository(status: true) (#2144). A live job reports queued, running
 * or cancelling; otherwise the last recorded outcome. A project with neither a
 * job record nor a database is an error; one indexed before this daemon
 * generation reports idle and points at index_status for graph freshness. */
static char *application_index_status(void *context, const char *project) {
    cbm_daemon_application_session_t *session = context;
    if (!session || !project) {
        return NULL;
    }
    cbm_daemon_application_t *application = session->application;
    bool db_exists = application_regular_db_exists(project);
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    if (!root) {
        yyjson_mut_doc_free(doc);
        return NULL;
    }
    yyjson_mut_doc_set_root(doc, root);
    yyjson_mut_obj_add_strcpy(doc, root, "project", project);
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_job_t *job = application_find_active_job_locked(application, project);
    cbm_daemon_application_index_record_t *record =
        application_index_record_find_locked(application, project);
    bool known = job || record || db_exists;
    if (job) {
        yyjson_mut_obj_add_str(doc, root, "state",
                               job->cancel_requested ? "cancelling"
                               : job->worker_started ? "running"
                                                     : "queued");
    } else if (record) {
        yyjson_mut_obj_add_str(doc, root, "state", record->state);
    } else {
        yyjson_mut_obj_add_str(doc, root, "state", "idle");
        yyjson_mut_obj_add_str(doc, root, "detail",
                               "no index job has run for this project in this daemon generation; "
                               "index_status describes the published graph");
    }
    if (record) {
        application_status_add_record(doc, root, record);
    }
    if (job && !job->cancel_requested) {
        yyjson_mut_obj_add_str(doc, root, "poll",
                               "call again with status: true until state is succeeded, failed or "
                               "cancelled");
    }
    cbm_mutex_unlock(&application->mutex);
    char *json = known ? yyjson_mut_write(doc, 0, NULL) : NULL;
    yyjson_mut_doc_free(doc);
    if (!known) {
        char message[APPLICATION_PATH_CAP];
        (void)snprintf(message, sizeof(message),
                       "no index job or index is known for project '%s'; start one with "
                       "index_repository(repo_path=..., async: true)",
                       project);
        return cbm_mcp_text_result(message, true);
    }
    char *result = cbm_mcp_text_result(json ? json : "{}", false);
    safe_free(json);
    return result;
}

static cbm_daemon_runtime_application_session_t *application_session_open(
    void *context, cbm_daemon_client_id_t client_id, uint64_t authenticated_process_id) {
    cbm_daemon_application_t *application = context;
    if (!application || client_id == CBM_DAEMON_CLIENT_ID_INVALID ||
        authenticated_process_id == 0) {
        return NULL;
    }
    cbm_daemon_application_session_t *session = calloc(1, sizeof(*session));
    if (!session) {
        return NULL;
    }
    atomic_init(&session->refused_root_hash, 0);
    session->mcp = cbm_mcp_server_new(NULL);
    if (!session->mcp || !cbm_mcp_server_release_pristine_memory_store(session->mcp)) {
        cbm_mcp_server_free(session->mcp);
        free(session);
        return NULL;
    }
    cbm_mcp_server_set_background_tasks(session->mcp, false);
    cbm_mcp_server_set_config(session->mcp, application->config);
    cbm_mcp_server_set_watch_status_provider(session->mcp, application_watch_status, session);
    cbm_mcp_server_set_index_executor(session->mcp, application_index_execute, session);
    cbm_mcp_server_set_index_status_provider(session->mcp, application_index_status, session);
    cbm_mcp_server_set_project_mutation_guard(session->mcp, application_session_mutation_begin,
                                              application_session_mutation_end, session);
    cbm_mcp_server_set_project_mutation_try_guard(session->mcp,
                                                  application_session_mutation_try_begin);
    session->tool_profile = CBM_MCP_TOOL_PROFILE_ALL;
    session->application = application;
    session->client_id = client_id;
    session->authenticated_process_id = authenticated_process_id;

    cbm_mutex_lock(&application->mutex);
    if (application->stopping) {
        cbm_mutex_unlock(&application->mutex);
        cbm_mcp_server_free(session->mcp);
        free(session);
        return NULL;
    }
    session->next = application->sessions;
    application->sessions = session;
    cbm_mutex_unlock(&application->mutex);
    return (cbm_daemon_runtime_application_session_t *)session;
}

static cbm_daemon_runtime_application_status_t application_set_context(
    cbm_daemon_application_session_t *session, const uint8_t *request, uint32_t request_length) {
    if (session->context_set || request_length < APPLICATION_CONTEXT_HEADER_SIZE) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint32_t root_length = application_get_u32(request + 1);
    bool allowed_present = request[5] == 1;
    uint32_t allowed_length = application_get_u32(request + 6);
    uint8_t profile_value = request[10];
    uint32_t event_length = application_get_u32(request + 11);
    uint32_t dialect_length = application_get_u32(request + 15);
    uint64_t expected = (uint64_t)APPLICATION_CONTEXT_HEADER_SIZE + root_length + allowed_length +
                        event_length + dialect_length;
    if (request[5] > 1 || root_length == 0 || expected != request_length ||
        (!allowed_present && allowed_length != 0) ||
        profile_value > (uint8_t)CBM_MCP_TOOL_PROFILE_SCOUT ||
        (profile_value != (uint8_t)CBM_MCP_TOOL_PROFILE_ALL &&
         (event_length != 0 || dialect_length != 0))) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    cbm_mcp_tool_profile_t tool_profile = (cbm_mcp_tool_profile_t)profile_value;
    const uint8_t *payload = request + APPLICATION_CONTEXT_HEADER_SIZE;
    char *root = application_text_copy(request + APPLICATION_CONTEXT_HEADER_SIZE, root_length);
    char *allowed =
        allowed_present ? application_text_copy(payload + root_length, allowed_length) : NULL;
    char *hook_event =
        event_length ? application_text_copy(payload + root_length + allowed_length, event_length)
                     : NULL;
    char *hook_dialect =
        dialect_length ? application_text_copy(
                             payload + root_length + allowed_length + event_length, dialect_length)
                       : NULL;
    if (!root || (allowed_present && !allowed) || (event_length && !hook_event) ||
        (dialect_length && !hook_dialect) ||
        !cbm_hook_augment_invocation_supported(hook_event, hook_dialect)) {
        free(root);
        free(allowed);
        free(hook_event);
        free(hook_dialect);
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    char canonical_root[APPLICATION_PATH_CAP] = {0};
    char canonical_allowed[APPLICATION_PATH_CAP] = {0};
    bool canonical = cbm_canonical_path(root, canonical_root, sizeof(canonical_root));
    if (canonical && allowed_present) {
        canonical = cbm_canonical_path(allowed, canonical_allowed, sizeof(canonical_allowed));
    }
    canonical = canonical && application_canonical_directory_exists(canonical_root);
    bool set =
        canonical && cbm_mcp_server_set_session_context(session->mcp, canonical_root,
                                                        allowed_present ? canonical_allowed : NULL);
    free(root);
    free(allowed);
    if (!set) {
        free(hook_event);
        free(hook_dialect);
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    cbm_mcp_server_set_tool_profile(session->mcp, tool_profile);
    session->tool_profile = tool_profile;
    session->hook_event = hook_event;
    session->hook_dialect = hook_dialect;
    session->context_set = true;
    return CBM_DAEMON_RUNTIME_APPLICATION_OK;
}

/* Build the JSON-RPC error that replaces a reply too large to frame.
 *
 * Says the two numbers a caller needs to act — what the reply measured and what
 * fits — because the alternative the reporter lived through was a silent exit
 * with nothing to go on. The advice is concrete for the same reason: "narrow the
 * projection or add LIMIT" is actionable, "internal error" is not.
 *
 * `request` may be NULL when the message did not parse; the response then omits
 * the id, which is what JSON-RPC requires for an unidentifiable request. */
static char *application_oversized_response_error(const cbm_jsonrpc_request_t *request,
                                                  size_t response_length) {
    char message[CBM_SZ_256];
    (void)snprintf(message, sizeof(message),
                   "response too large: %zu bytes exceeds the %u byte transport limit; "
                   "narrow the projection, add LIMIT, or paginate",
                   response_length, (unsigned)CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX);

    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    if (!doc) {
        return NULL;
    }
    yyjson_mut_val *err = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, err);
    /* -32603 (internal error) is the closest standard code: the request was
     * well-formed and the failure is server-side. */
    yyjson_mut_obj_add_int(doc, err, "code", -32603);
    yyjson_mut_obj_add_str(doc, err, "message", message);
    char *error_json = yyjson_mut_write(doc, 0, NULL);
    yyjson_mut_doc_free(doc);
    if (!error_json) {
        return NULL;
    }

    cbm_jsonrpc_response_t response = {
        .id = request && request->has_id ? request->id : 0,
        .id_str = request ? request->id_str : NULL,
        .error_json = error_json,
        .error_code = -32603,
    };
    char *encoded = cbm_jsonrpc_format_response(&response);
    free(error_json);
    return encoded;
}

/* Decide whether `response` can be framed, substituting the error when it
 * cannot. Owns `response` either way and returns the reply to send, or NULL
 * only on allocation failure. This is ONE function on purpose: the bug was the
 * DECISION (an oversized reply travelling on as if it were fine), so the
 * decision and the substitution have to be testable together — a test that
 * only builds the error passes even with the size check removed. */
static char *application_framable_response(char *response, const cbm_jsonrpc_request_t *request) {
    if (!response || strlen(response) <= CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX) {
        return response;
    }
    char *replacement = application_oversized_response_error(request, strlen(response));
    free(response);
    return replacement;
}

char *cbm_daemon_application_framable_response_for_test(char *response,
                                                        const cbm_jsonrpc_request_t *request) {
    return application_framable_response(response, request);
}

static cbm_daemon_runtime_application_status_t application_mcp_request(
    cbm_daemon_application_session_t *session, const uint8_t *request, uint32_t request_length,
    uint8_t **response_out, uint32_t *response_length_out) {
    if (!session->context_set || request_length <= 1) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    char *message = application_text_copy(request + 1, request_length - 1);
    if (!message) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    cbm_jsonrpc_request_t parsed = {0};
    bool parsed_ok = cbm_jsonrpc_parse(message, &parsed) == 0;
    bool initialize_request =
        parsed_ok && parsed.has_id && parsed.method && strcmp(parsed.method, "initialize") == 0;
    bool tool_request =
        parsed_ok && parsed.has_id && parsed.method && strcmp(parsed.method, "tools/call") == 0;
    char *response = cbm_mcp_server_handle(session->mcp, message);
    free(message);
    if (initialize_request && application_jsonrpc_success(response)) {
        cbm_mutex_lock(&session->application->mutex);
        session->pending_background_initialize = true;
        cbm_mutex_unlock(&session->application->mutex);
    } else if (tool_request && response) {
        application_update_notice_inject(session, &response);
    }
    if (response) {
        size_t response_length = strlen(response);
        if (response_length > UINT32_MAX) {
            if (parsed_ok) {
                cbm_jsonrpc_request_free(&parsed);
            }
            free(response);
            return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
        }
        /* A reply larger than one frame has to become a JSON-RPC error HERE,
         * while the request id is still in hand. Handing it to the transport
         * instead is indistinguishable from a dead socket at the frontend
         * worker, which responds by _Exit()ing the process — right for a broken
         * transport, a fatal over-reaction to a large answer. Under an MCP host
         * that does not respawn the server, that took every tool on it out for
         * the rest of the session, leaving exit=1 and an empty stderr to debug
         * from (#1375). */
        response = application_framable_response(response, parsed_ok ? &parsed : NULL);
        if (!response) {
            if (parsed_ok) {
                cbm_jsonrpc_request_free(&parsed);
            }
            return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
        }
        response_length = strlen(response);
        *response_out = (uint8_t *)response;
        *response_length_out = (uint32_t)response_length;
    }
    if (parsed_ok) {
        cbm_jsonrpc_request_free(&parsed);
    }
    application_refresh_watch(session);
    return CBM_DAEMON_RUNTIME_APPLICATION_OK;
}

static cbm_daemon_runtime_application_status_t application_tool_request(
    cbm_daemon_application_session_t *session, const uint8_t *request, uint32_t request_length,
    uint8_t **response_out, uint32_t *response_length_out) {
    if (!session->context_set || request_length <= APPLICATION_TOOL_HEADER_SIZE) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint32_t tool_length = application_get_u32(request + 1);
    if (tool_length == 0 || tool_length >= request_length - APPLICATION_TOOL_HEADER_SIZE) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    char *tool = application_text_copy(request + APPLICATION_TOOL_HEADER_SIZE, tool_length);
    uint32_t args_length = request_length - APPLICATION_TOOL_HEADER_SIZE - tool_length;
    char *args =
        application_text_copy(request + APPLICATION_TOOL_HEADER_SIZE + tool_length, args_length);
    if (!tool || !args) {
        free(tool);
        free(args);
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    session->one_shot_request = true; /* only this request thread reads it */
    char *response = cbm_mcp_handle_tool(session->mcp, tool, args);
    session->one_shot_request = false;
    free(tool);
    free(args);
    if (!response) {
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    size_t response_length = strlen(response);
    if (response_length > UINT32_MAX) {
        free(response);
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    *response_out = (uint8_t *)response;
    *response_length_out = (uint32_t)response_length;
    application_refresh_watch(session);
    return CBM_DAEMON_RUNTIME_APPLICATION_OK;
}

static cbm_daemon_runtime_application_status_t application_set_ui_config(
    cbm_daemon_application_t *application, cbm_daemon_application_session_t *session,
    const uint8_t *request, uint32_t request_length) {
    const uint8_t valid_mask =
        CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED | CBM_DAEMON_APPLICATION_UI_CONFIG_PORT;
    if (!session || !session->context_set || session->tool_profile != CBM_MCP_TOOL_PROFILE_ALL ||
        request_length != APPLICATION_UI_CONFIG_REQUEST_SIZE) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t update_mask = request[1];
    uint8_t enabled = request[2];
    uint32_t port = application_get_u32(request + 3);
    bool enabled_present = (update_mask & CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED) != 0;
    bool port_present = (update_mask & CBM_DAEMON_APPLICATION_UI_CONFIG_PORT) != 0;
    if (update_mask == 0 || (update_mask & (uint8_t)~valid_mask) != 0 ||
        (enabled_present ? enabled > 1U : enabled != 0U) ||
        (port_present ? port == 0 || request[3] != 0 || request[4] != 0 : port != 0U)) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }

    cbm_mutex_lock(&application->mutex);
    if (application->stopping) {
        cbm_mutex_unlock(&application->mutex);
        return CBM_DAEMON_RUNTIME_APPLICATION_UNAVAILABLE;
    }
    cbm_ui_config_t config;
    cbm_ui_config_load(&config);
    if (enabled_present) {
        config.ui_enabled = enabled != 0;
    }
    if (port_present) {
        config.ui_port = (int)port;
    }
    bool saved = cbm_ui_config_save(&config);
    cbm_mutex_unlock(&application->mutex);
    return saved ? CBM_DAEMON_RUNTIME_APPLICATION_OK : CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
}

static cbm_daemon_runtime_application_status_t application_ui_readiness_proof(
    cbm_daemon_application_t *application, const uint8_t *request, uint32_t request_length,
    uint8_t **response_out, uint32_t *response_length_out) {
    if (!application->ui_readiness_secret_set ||
        request_length != APPLICATION_UI_READINESS_REQUEST_SIZE) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t *proof = malloc(CBM_SHA256_DIGEST_LEN);
    if (!proof) {
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    cbm_hmac_sha256(application->ui_readiness_secret, sizeof(application->ui_readiness_secret),
                    request + 1, CBM_SHA256_DIGEST_LEN, proof);
    *response_out = proof;
    *response_length_out = CBM_SHA256_DIGEST_LEN;
    return CBM_DAEMON_RUNTIME_APPLICATION_OK;
}

static cbm_daemon_runtime_application_status_t application_request_dispatch(
    cbm_daemon_application_t *application, cbm_daemon_application_session_t *session,
    const uint8_t *request, uint32_t request_length, uint8_t **response_out,
    uint32_t *response_length_out) {
    switch ((cbm_daemon_application_request_kind_t)request[0]) {
    case CBM_DAEMON_APPLICATION_REQUEST_SET_CONTEXT:
        return application_set_context(session, request, request_length);
    case CBM_DAEMON_APPLICATION_REQUEST_MCP:
        return application_mcp_request(session, request, request_length, response_out,
                                       response_length_out);
    case CBM_DAEMON_APPLICATION_REQUEST_TOOL:
        return application_tool_request(session, request, request_length, response_out,
                                        response_length_out);
    case CBM_DAEMON_APPLICATION_REQUEST_SET_UI_CONFIG:
        return application_set_ui_config(application, session, request, request_length);
    case CBM_DAEMON_APPLICATION_REQUEST_UI_READINESS_PROOF:
        return application_ui_readiness_proof(application, request, request_length, response_out,
                                              response_length_out);
    case CBM_DAEMON_APPLICATION_REQUEST_HOOK_AUGMENT: {
        if (!session->context_set || request_length <= 1) {
            return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
        }
        char *input = application_text_copy(request + 1, request_length - 1);
        if (!input) {
            return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
        }
        char *response = cbm_hook_augment_process_for(session->mcp, input, session->hook_event,
                                                      session->hook_dialect);
        free(input);
        if (response) {
            size_t response_length = strlen(response);
            if (response_length > UINT32_MAX) {
                free(response);
                return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
            }
            *response_out = (uint8_t *)response;
            *response_length_out = (uint32_t)response_length;
        }
        return CBM_DAEMON_RUNTIME_APPLICATION_OK;
    }
    default:
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
}

static cbm_daemon_runtime_application_status_t application_request(
    void *context, cbm_daemon_runtime_application_session_t *opaque_session,
    cbm_daemon_runtime_application_token_t request_token, const uint8_t *request,
    uint32_t request_length, uint8_t **response_out, uint32_t *response_length_out) {
    cbm_daemon_application_t *application = context;
    cbm_daemon_application_session_t *session = (cbm_daemon_application_session_t *)opaque_session;
    if (response_out) {
        *response_out = NULL;
    }
    if (response_length_out) {
        *response_length_out = 0;
    }
    if (!application || !session || session->application != application ||
        request_token == CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID || !request ||
        request_length == 0 || !response_out || !response_length_out) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }

    cbm_mutex_lock(&application->mutex);
    if (application->stopping) {
        cbm_mutex_unlock(&application->mutex);
        return CBM_DAEMON_RUNTIME_APPLICATION_UNAVAILABLE;
    }
    if (session->session_cancelled) {
        cbm_mutex_unlock(&application->mutex);
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    if (session->request_active) {
        cbm_mutex_unlock(&application->mutex);
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    if (session->request_cancel_token != request_token) {
        session->request_cancel_token = CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID;
    }
    session->request_active = true;
    session->active_request_token = request_token;
    bool mcp_scope_started = cbm_mcp_server_request_scope_begin(session->mcp);
    if (!mcp_scope_started) {
        session->request_active = false;
        session->active_request_token = CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID;
        cbm_mutex_unlock(&application->mutex);
        return CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    bool cancelled_before_entry = session->request_cancel_token == request_token;
    cbm_mutex_unlock(&application->mutex);

    cbm_daemon_runtime_application_status_t status =
        cancelled_before_entry
            ? CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED
            : application_request_dispatch(application, session, request, request_length,
                                           response_out, response_length_out);

    /* This mutex boundary is the cancellation/completion linearization point.
     * A matching cancel published before it wins; a later cancel is stale and
     * cannot affect the next unique request token. */
    cbm_mutex_lock(&application->mutex);
    bool cancelled = session->session_cancelled || session->request_cancel_token == request_token;
    cbm_mcp_server_request_scope_end(session->mcp);
    session->request_active = false;
    session->active_request_token = CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID;
    if (session->request_cancel_token == request_token) {
        session->request_cancel_token = CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID;
    }
    bool activate_background =
        !cancelled && status == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
        (session->pending_background_initialize ||
         (session->background_eligible &&
          (session->auto_index_retry_pending ||
           (!application->update_generation_started && !session->update_owner))));
    if (!cancelled && status == CBM_DAEMON_RUNTIME_APPLICATION_OK &&
        session->pending_update_notice) {
        session->update_notice_delivered = true;
    }
    session->pending_background_initialize = false;
    session->pending_update_notice = false;
    cbm_mutex_unlock(&application->mutex);
    if (cancelled) {
        free(*response_out);
        *response_out = NULL;
        *response_length_out = 0;
        return CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED;
    }
    if (activate_background) {
        application_background_initialize(session);
    }
    return status;
}

static void application_cancel_jobs_locked(cbm_daemon_application_t *application) {
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (!job->terminal) {
            job->cancel_requested = true;
        }
    }
}

static void application_request_cancel(void *context,
                                       cbm_daemon_runtime_application_session_t *opaque_session,
                                       cbm_daemon_runtime_application_token_t request_token) {
    cbm_daemon_application_t *application = context;
    cbm_daemon_application_session_t *session = (cbm_daemon_application_session_t *)opaque_session;
    if (!application || !session || session->application != application ||
        request_token == CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID) {
        return;
    }
    cbm_mutex_lock(&application->mutex);
    if (!session->session_cancelled &&
        (!session->request_active || session->active_request_token == request_token)) {
        session->request_cancel_token = request_token;
        bool active_match = session->request_active;
        if (active_match && session->active_job && session->active_job_subscribed) {
            cbm_daemon_application_job_t *job = session->active_job;
            session->active_job = NULL;
            session->active_job_subscribed = false;
            application_index_watch_unsubscribe_locked(session, job);
            application_index_record_cut_short_locked(job);
            application_job_unsubscribe_locked(job);
        }
        if (active_match) {
            /* Keep the MCP atomic cancel inside the same completion mutex.
             * Otherwise this callback could pause after unlocking and set the
             * flag on a later request that already reused this session. */
            (void)cbm_mcp_server_cancel_active(session->mcp);
        }
    }
    cbm_mutex_unlock(&application->mutex);
}

static void application_session_cancel(void *context,
                                       cbm_daemon_runtime_application_session_t *opaque_session) {
    cbm_daemon_application_t *application = context;
    cbm_daemon_application_session_t *session = (cbm_daemon_application_session_t *)opaque_session;
    if (application && session && session->application == application) {
        bool reap_update = false;
        cbm_daemon_application_job_t *join_auto_index = NULL;
        cbm_mutex_lock(&application->mutex);
        /* Runtime may need to keep the session allocation alive until its
         * request callback joins. Cancellation, not the later close, is the
         * ownership boundary for watches and session-scoped index work. */
        bool newly_cancelled = !session->session_cancelled;
        session->session_cancelled = true;
        if (session->request_active) {
            session->request_cancel_token = session->active_request_token;
        }
        if (session->active_job && session->active_job_subscribed) {
            cbm_daemon_application_job_t *job = session->active_job;
            session->active_job = NULL;
            session->active_job_subscribed = false;
            application_index_record_cut_short_locked(job);
            application_job_unsubscribe_locked(job);
        }
        join_auto_index = application_auto_index_release_locked(session);
        reap_update = application_update_owner_release_locked(session);
        reap_update =
            reap_update || (session->background_eligible && application->update_thread_started &&
                            application->update_owners == 0);
        application_index_watch_unsubscribe_locked(session, NULL);
        application_release_session_watch_locked(session, true);
        bool final_live_session = newly_cancelled;
        for (cbm_daemon_application_session_t *other = application->sessions;
             final_live_session && other; other = other->next) {
            if (other != session && !other->session_cancelled) {
                final_live_session = false;
            }
        }
        if (final_live_session && !application->permanent) {
            /* The daemon runtime cannot close this allocation until an
             * in-flight callback joins. Stop new admission now and cancel
             * watcher/UI jobs that are not owned by session->active_job.
             * A PERMANENT generation deliberately outlives its sessions and
             * keeps admitting new ones; only the stop/drain paths latch it. */
            application->stopping = true;
            application_cancel_jobs_locked(application);
            application_update_cancel_locked(application);
            reap_update = reap_update || application->update_thread_started;
        }
        cbm_mutex_unlock(&application->mutex);
        (void)cbm_mcp_server_cancel_active(session->mcp);
        application_auto_index_cancel_join(application, join_auto_index);
        application_jobs_reap_completed(application);
        if (reap_update) {
            if (!application_update_reap(application, true, APPLICATION_BACKGROUND_REAP_MS)) {
                application_cleanup_force_terminate("update_cleanup");
            }
        }
    }
}

static void application_session_close(void *context,
                                      cbm_daemon_runtime_application_session_t *opaque_session) {
    cbm_daemon_application_t *application = context;
    cbm_daemon_application_session_t *session = (cbm_daemon_application_session_t *)opaque_session;
    if (!application || !session || session->application != application) {
        return;
    }
    bool reap_update = false;
    cbm_daemon_application_job_t *join_auto_index = NULL;
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_session_t **cursor = &application->sessions;
    while (*cursor && *cursor != session) {
        cursor = &(*cursor)->next;
    }
    if (*cursor == session) {
        *cursor = session->next;
    }
    if (session->active_job && session->active_job_subscribed) {
        application_index_record_cut_short_locked(session->active_job);
        application_job_unsubscribe_locked(session->active_job);
        session->active_job = NULL;
        session->active_job_subscribed = false;
    }
    join_auto_index = application_auto_index_release_locked(session);
    reap_update = application_update_owner_release_locked(session);
    reap_update =
        reap_update || (session->background_eligible && application->update_thread_started &&
                        application->update_owners == 0);
    application_index_watch_unsubscribe_locked(session, NULL);
    application_release_session_watch_locked(session, true);
    cbm_mutex_unlock(&application->mutex);
    application_auto_index_cancel_join(application, join_auto_index);
    application_jobs_reap_completed(application);
    if (reap_update) {
        if (!application_update_reap(application, true, APPLICATION_BACKGROUND_REAP_MS)) {
            application_cleanup_force_terminate("update_cleanup");
        }
    }
    cbm_mcp_server_free(session->mcp);
    free(session->hook_event);
    free(session->hook_dialect);
    free(session);
}

void cbm_daemon_application_set_permanent(cbm_daemon_application_t *application, bool permanent) {
    if (!application) {
        return;
    }
    cbm_mutex_lock(&application->mutex);
    application->permanent = permanent;
    cbm_mutex_unlock(&application->mutex);
}

cbm_daemon_application_t *cbm_daemon_application_new(
    const cbm_daemon_application_config_t *config) {
    cbm_daemon_application_t *application = calloc(1, sizeof(*application));
    if (!application) {
        return NULL;
    }
    cbm_mutex_init(&application->mutex);
    application->physical_job_limit = APPLICATION_DEFAULT_PHYSICAL_JOB_LIMIT;
    size_t aggregate_memory_budget_bytes = cbm_mem_budget();
    if (config) {
        if ((config->ui_readiness_secret != NULL || config->ui_readiness_secret_length != 0) &&
            (!config->ui_readiness_secret ||
             config->ui_readiness_secret_length != sizeof(application->ui_readiness_secret))) {
            cbm_mutex_destroy(&application->mutex);
            cbm_secure_zero(application->ui_readiness_secret,
                            sizeof(application->ui_readiness_secret));
            free(application);
            return NULL;
        }
        application->watcher = config->watcher;
        application->config = config->config;
        application->project_locks = config->project_locks;
        if (config->physical_job_limit > 0) {
            application->physical_job_limit = config->physical_job_limit;
        }
        if (config->aggregate_memory_budget_bytes > 0) {
            aggregate_memory_budget_bytes = config->aggregate_memory_budget_bytes;
        }
        if (config->worker_ops) {
            application->worker_ops = *config->worker_ops;
        }
        if (config->update_ops) {
            application->update_ops = *config->update_ops;
        }
        if (config->ui_readiness_secret &&
            config->ui_readiness_secret_length == sizeof(application->ui_readiness_secret)) {
            memcpy(application->ui_readiness_secret, config->ui_readiness_secret,
                   sizeof(application->ui_readiness_secret));
            application->ui_readiness_secret_set = true;
        }
    }
    /* The per-worker slice is decided at spawn time (see
     * application_worker_memory_slice_locked): the aggregate divided by the
     * jobs active then, so a lone worker may use the whole aggregate and
     * concurrent jobs split it (decision 2, #1997 #832) — the former fixed
     * aggregate/limit slice starved a lone job on hosts like #1864. The absurd
     * sub-byte-per-slot case is still made safe by reducing effective capacity
     * so every admitted job can receive at least one byte; normal daemon
     * budgets are many orders larger. */
    if (aggregate_memory_budget_bytes > 0 &&
        application->physical_job_limit > aggregate_memory_budget_bytes) {
        application->physical_job_limit = aggregate_memory_budget_bytes;
    }
    application->aggregate_memory_budget_bytes = aggregate_memory_budget_bytes;
    if (!application->worker_ops.start) {
        application->worker_ops = (cbm_daemon_application_worker_ops_t){
            .context = NULL,
            .start = application_worker_start_default,
            .poll = application_worker_poll_default,
            .cancel = application_worker_cancel_default,
            .log_path = application_worker_log_path_default,
            .destroy = application_worker_destroy_default,
        };
    }
    if (!application->worker_ops.poll || !application->worker_ops.cancel ||
        !application->worker_ops.log_path || !application->worker_ops.destroy) {
        cbm_mutex_destroy(&application->mutex);
        cbm_secure_zero(application->ui_readiness_secret, sizeof(application->ui_readiness_secret));
        free(application);
        return NULL;
    }
    /* No provider means no update checking, which is the production default now
     * that the curl-based GitHub check is gone. An INCOMPLETE provider is still
     * a programming error: a caller that supplies `start` must supply the whole
     * quartet, or the thread would start work it cannot poll, cancel or free. */
    if (application->update_ops.start &&
        (!application->update_ops.poll || !application->update_ops.cancel ||
         !application->update_ops.destroy)) {
        cbm_mutex_destroy(&application->mutex);
        cbm_secure_zero(application->ui_readiness_secret, sizeof(application->ui_readiness_secret));
        free(application);
        return NULL;
    }
    if (application->watcher) {
        cbm_watcher_set_project_mutation_guard(
            application->watcher, application_watcher_mutation_begin,
            application_watcher_mutation_end, application_watcher_project_pruned, application);
    }
    cbm_mcp_index_attempt_recover_abandoned();
    return application;
}

bool cbm_daemon_application_shutdown(cbm_daemon_application_t *application, uint32_t timeout_ms) {
    if (!application) {
        return false;
    }
    uint64_t deadline = application_deadline_after(timeout_ms);
    cbm_mutex_lock(&application->mutex);
    application->stopping = true;
    for (cbm_daemon_application_session_t *session = application->sessions; session;
         session = session->next) {
        (void)cbm_mcp_server_cancel_active(session->mcp);
        if (session->auto_index_job && session->auto_index_subscribed) {
            application_job_unsubscribe_locked(session->auto_index_job);
            session->auto_index_job = NULL;
            session->auto_index_subscribed = false;
        }
        (void)application_update_owner_release_locked(session);
    }
    application_cancel_jobs_locked(application);
    application_update_cancel_locked(application);
    cbm_mutex_unlock(&application->mutex);
    for (;;) {
        bool all_done = true;
        cbm_mutex_lock(&application->mutex);
        if (application->active_mutations != 0) {
            all_done = false;
        }
        if (application->update_thread_started && !application->update_thread_done) {
            all_done = false;
        }
        for (cbm_daemon_application_session_t *session = application->sessions; all_done && session;
             session = session->next) {
            if (session->request_active) {
                all_done = false;
            }
        }
        for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
            if (!job->thread_done || job->subscribers != 0 || job->watcher_waiters != 0) {
                all_done = false;
                break;
            }
        }
        cbm_mutex_unlock(&application->mutex);
        if (all_done) {
            application_jobs_reap_completed(application);
            uint64_t now = cbm_now_ms();
            uint32_t remaining =
                now >= deadline
                    ? 0
                    : (uint32_t)((deadline - now) > UINT32_MAX ? UINT32_MAX : deadline - now);
            return application_update_reap(application, true, remaining);
        }
        if (cbm_now_ms() >= deadline) {
            return false;
        }
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
}

bool cbm_daemon_application_free_with_timeout(cbm_daemon_application_t *application,
                                              uint32_t timeout_ms) {
    if (!application) {
        return true;
    }
    if (!cbm_daemon_application_shutdown(application, timeout_ms)) {
        /* Never detach/free live job threads. The caller must retain the
         * application and retry shutdown after the containment failure is
         * resolved. */
        cbm_log_error("daemon.application.free_busy", "action", "retain");
        return false;
    }
    if (application->watcher) {
        /* Waits for any in-flight prune callback before application storage is
         * detached, preventing a borrowed callback context from becoming UAF. */
        cbm_watcher_set_project_mutation_guard(application->watcher, NULL, NULL, NULL, NULL);
    }
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_session_t *sessions = application->sessions;
    application->sessions = NULL;
    cbm_daemon_application_watch_t *watches = application->watches;
    application->watches = NULL;
    cbm_daemon_application_job_t *jobs = application->jobs;
    application->jobs = NULL;
    cbm_daemon_application_watch_job_subscription_t *watch_job_subscriptions =
        application->watch_job_subscriptions;
    application->watch_job_subscriptions = NULL;
    cbm_daemon_application_mutation_t *mutations = application->mutations;
    application->mutations = NULL;
    cbm_daemon_application_index_record_t *index_records = application->index_records;
    application->index_records = NULL;
    cbm_mutex_unlock(&application->mutex);
    application_index_records_free(index_records);
    while (sessions) {
        cbm_daemon_application_session_t *next = sessions->next;
        while (sessions->watches) {
            application_watch_membership_t *membership = sessions->watches;
            sessions->watches = membership->next;
            cbm_free(CBM_MEM_CLASS_OTHER, membership);
        }
        cbm_mcp_server_free(sessions->mcp);
        free(sessions);
        sessions = next;
    }
    while (watches) {
        cbm_daemon_application_watch_t *next = watches->next;
        if (application->watcher) {
            cbm_watcher_unwatch(application->watcher, watches->project);
        }
        free(watches->project);
        free(watches->root);
        cbm_free(CBM_MEM_CLASS_OTHER, watches->index_mode);
        cbm_free(CBM_MEM_CLASS_OTHER, watches);
        watches = next;
    }
    while (watch_job_subscriptions) {
        cbm_daemon_application_watch_job_subscription_t *next = watch_job_subscriptions->next;
        free(watch_job_subscriptions);
        watch_job_subscriptions = next;
    }
    while (jobs) {
        cbm_daemon_application_job_t *next = jobs->next;
        if (jobs->thread_started) {
            (void)cbm_thread_join(&jobs->thread);
        }
        application_job_free(jobs);
        jobs = next;
    }
    while (mutations) {
        cbm_daemon_application_mutation_t *next = mutations->next;
        free(mutations->project_key);
        free(mutations);
        mutations = next;
    }
    cbm_mutex_destroy(&application->mutex);
    cbm_secure_zero(application->ui_readiness_secret, sizeof(application->ui_readiness_secret));
    free(application);
    return true;
}

bool cbm_daemon_application_free(cbm_daemon_application_t *application) {
    return cbm_daemon_application_free_with_timeout(application, 3000);
}

cbm_daemon_runtime_application_callbacks_t cbm_daemon_application_runtime_callbacks(
    cbm_daemon_application_t *application) {
    cbm_daemon_runtime_application_callbacks_t callbacks = {
        .context = application,
        .session_open = application_session_open,
        .request = application_request,
        .request_cancel = application_request_cancel,
        .session_cancel = application_session_cancel,
        .session_close = application_session_close,
    };
    if (!application) {
        memset(&callbacks, 0, sizeof(callbacks));
    }
    return callbacks;
}

static cbm_daemon_runtime_application_status_t application_client_exchange_tagged(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t request_token,
    uint8_t *request, uint32_t request_length, uint8_t **response_out,
    uint32_t *response_length_out, bool *request_sent_out, uint32_t timeout_ms) {
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    if (response_out) {
        *response_out = NULL;
    }
    if (response_length_out) {
        *response_length_out = 0;
    }
    if (request_sent_out) {
        *request_sent_out = false;
    }
    cbm_daemon_runtime_application_status_t status =
        request_token == CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID
            ? cbm_daemon_runtime_client_application_request(client, request, request_length,
                                                            &response, &response_length, timeout_ms)
            : cbm_daemon_runtime_client_application_request_tagged(
                  client, request_token, request, request_length, &response, &response_length,
                  request_sent_out, timeout_ms);
    free(request);
    if (status != CBM_DAEMON_RUNTIME_APPLICATION_OK) {
        free(response);
        return status;
    }
    if (response) {
        uint8_t *terminated = realloc(response, (size_t)response_length + 1U);
        if (!terminated) {
            free(response);
            return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
        }
        terminated[response_length] = '\0';
        response = terminated;
    }
    if (response_out) {
        *response_out = response;
    } else {
        free(response);
    }
    if (response_length_out) {
        *response_length_out = response_length;
    }
    return status;
}

static cbm_daemon_runtime_application_status_t application_client_exchange(
    cbm_daemon_runtime_client_t *client, uint8_t *request, uint32_t request_length,
    uint8_t **response_out, uint32_t *response_length_out, uint32_t timeout_ms) {
    return application_client_exchange_tagged(client, CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID,
                                              request, request_length, response_out,
                                              response_length_out, NULL, timeout_ms);
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_set_context(
    cbm_daemon_runtime_client_t *client, const char *session_root, const char *allowed_root,
    cbm_mcp_tool_profile_t tool_profile, const char *hook_event, const char *hook_dialect,
    uint32_t timeout_ms) {
    if (!client || !session_root || !session_root[0]) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    size_t root_length = strlen(session_root);
    size_t allowed_length = allowed_root ? strlen(allowed_root) : 0;
    size_t event_length = hook_event ? strlen(hook_event) : 0;
    size_t dialect_length = hook_dialect ? strlen(hook_dialect) : 0;
    uint64_t total = (uint64_t)APPLICATION_CONTEXT_HEADER_SIZE + root_length + allowed_length +
                     event_length + dialect_length;
    if (tool_profile < CBM_MCP_TOOL_PROFILE_ALL || tool_profile > CBM_MCP_TOOL_PROFILE_SCOUT ||
        (tool_profile != CBM_MCP_TOOL_PROFILE_ALL && (event_length != 0 || dialect_length != 0)) ||
        !cbm_hook_augment_invocation_supported(hook_event, hook_dialect) ||
        root_length > UINT32_MAX || allowed_length > UINT32_MAX || event_length > UINT32_MAX ||
        dialect_length > UINT32_MAX || total > CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t *request = calloc(1, (size_t)total);
    if (!request) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_SET_CONTEXT;
    application_put_u32(request + 1, (uint32_t)root_length);
    request[5] = allowed_root ? 1U : 0U;
    application_put_u32(request + 6, (uint32_t)allowed_length);
    request[10] = (uint8_t)tool_profile;
    application_put_u32(request + 11, (uint32_t)event_length);
    application_put_u32(request + 15, (uint32_t)dialect_length);
    memcpy(request + APPLICATION_CONTEXT_HEADER_SIZE, session_root, root_length);
    if (allowed_root) {
        memcpy(request + APPLICATION_CONTEXT_HEADER_SIZE + root_length, allowed_root,
               allowed_length);
    }
    if (hook_event) {
        memcpy(request + APPLICATION_CONTEXT_HEADER_SIZE + root_length + allowed_length, hook_event,
               event_length);
    }
    if (hook_dialect) {
        memcpy(request + APPLICATION_CONTEXT_HEADER_SIZE + root_length + allowed_length +
                   event_length,
               hook_dialect, dialect_length);
    }
    uint8_t *unexpected = NULL;
    uint32_t unexpected_length = 0;
    cbm_daemon_runtime_application_status_t status = application_client_exchange(
        client, request, (uint32_t)total, &unexpected, &unexpected_length, timeout_ms);
    if (status == CBM_DAEMON_RUNTIME_APPLICATION_OK && (unexpected || unexpected_length != 0)) {
        status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    free(unexpected);
    return status;
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_set_ui_config(
    cbm_daemon_runtime_client_t *client, uint8_t update_mask, bool ui_enabled, int ui_port,
    uint32_t timeout_ms) {
    const uint8_t valid_mask =
        CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED | CBM_DAEMON_APPLICATION_UI_CONFIG_PORT;
    bool enabled_present = (update_mask & CBM_DAEMON_APPLICATION_UI_CONFIG_ENABLED) != 0;
    bool port_present = (update_mask & CBM_DAEMON_APPLICATION_UI_CONFIG_PORT) != 0;
    if (!client || update_mask == 0 || (update_mask & (uint8_t)~valid_mask) != 0 ||
        (!enabled_present && ui_enabled) || (!port_present && ui_port != 0) ||
        (port_present && (ui_port <= 0 || ui_port > 65535))) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t *request = calloc(1, APPLICATION_UI_CONFIG_REQUEST_SIZE);
    if (!request) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_SET_UI_CONFIG;
    request[1] = update_mask;
    request[2] = enabled_present && ui_enabled ? 1U : 0U;
    if (port_present) {
        application_put_u32(request + 3, (uint32_t)ui_port);
    }
    uint8_t *unexpected = NULL;
    uint32_t unexpected_length = 0;
    cbm_daemon_runtime_application_status_t status =
        application_client_exchange(client, request, APPLICATION_UI_CONFIG_REQUEST_SIZE,
                                    &unexpected, &unexpected_length, timeout_ms);
    if (status == CBM_DAEMON_RUNTIME_APPLICATION_OK && (unexpected || unexpected_length != 0)) {
        status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
    }
    free(unexpected);
    return status;
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_ui_readiness_proof(
    cbm_daemon_runtime_client_t *client, const uint8_t challenge[CBM_SHA256_DIGEST_LEN],
    uint8_t proof_out[CBM_SHA256_DIGEST_LEN], uint32_t timeout_ms) {
    if (!client || !challenge || !proof_out) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    cbm_secure_zero(proof_out, CBM_SHA256_DIGEST_LEN);
    uint8_t *request = malloc(APPLICATION_UI_READINESS_REQUEST_SIZE);
    if (!request) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_UI_READINESS_PROOF;
    memcpy(request + 1, challenge, CBM_SHA256_DIGEST_LEN);
    uint8_t *response = NULL;
    uint32_t response_length = 0;
    cbm_daemon_runtime_application_status_t status =
        application_client_exchange(client, request, APPLICATION_UI_READINESS_REQUEST_SIZE,
                                    &response, &response_length, timeout_ms);
    if (status == CBM_DAEMON_RUNTIME_APPLICATION_OK) {
        if (!response || response_length != CBM_SHA256_DIGEST_LEN) {
            status = CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR;
        } else {
            memcpy(proof_out, response, CBM_SHA256_DIGEST_LEN);
        }
    }
    if (response) {
        cbm_secure_zero(response, response_length);
    }
    free(response);
    return status;
}

static cbm_daemon_runtime_application_status_t application_client_text_request_tagged(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t request_token,
    cbm_daemon_application_request_kind_t kind, const char *text, uint8_t **response_out,
    uint32_t *response_length_out, bool *request_sent_out, uint32_t timeout_ms) {
    if (!client || !text || !text[0]) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    size_t text_length = strlen(text);
    if (text_length + 1U > CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t *request = malloc(text_length + 1U);
    if (!request) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    request[0] = (uint8_t)kind;
    memcpy(request + 1, text, text_length);
    return application_client_exchange_tagged(client, request_token, request,
                                              (uint32_t)text_length + 1U, response_out,
                                              response_length_out, request_sent_out, timeout_ms);
}

static cbm_daemon_runtime_application_status_t application_client_text_request(
    cbm_daemon_runtime_client_t *client, cbm_daemon_application_request_kind_t kind,
    const char *text, uint8_t **response_out, uint32_t *response_length_out, uint32_t timeout_ms) {
    return application_client_text_request_tagged(
        client, CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID, kind, text, response_out,
        response_length_out, NULL, timeout_ms);
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_mcp(
    cbm_daemon_runtime_client_t *client, const char *message, uint8_t **response_out,
    uint32_t *response_length_out, uint32_t timeout_ms) {
    return application_client_text_request(client, CBM_DAEMON_APPLICATION_REQUEST_MCP, message,
                                           response_out, response_length_out, timeout_ms);
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_mcp_tagged(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t request_token,
    const char *message, uint8_t **response_out, uint32_t *response_length_out,
    bool *request_sent_out, uint32_t timeout_ms) {
    return application_client_text_request_tagged(
        client, request_token, CBM_DAEMON_APPLICATION_REQUEST_MCP, message, response_out,
        response_length_out, request_sent_out, timeout_ms);
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_tool(
    cbm_daemon_runtime_client_t *client, const char *tool_name, const char *args_json,
    uint8_t **response_out, uint32_t *response_length_out, uint32_t timeout_ms) {
    if (!client || !tool_name || !tool_name[0] || !args_json || !args_json[0]) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    size_t tool_length = strlen(tool_name);
    size_t args_length = strlen(args_json);
    uint64_t total = (uint64_t)APPLICATION_TOOL_HEADER_SIZE + tool_length + args_length;
    if (tool_length > UINT32_MAX || total > CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX) {
        return CBM_DAEMON_RUNTIME_APPLICATION_REJECTED;
    }
    uint8_t *request = malloc((size_t)total);
    if (!request) {
        return CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR;
    }
    request[0] = CBM_DAEMON_APPLICATION_REQUEST_TOOL;
    application_put_u32(request + 1, (uint32_t)tool_length);
    memcpy(request + APPLICATION_TOOL_HEADER_SIZE, tool_name, tool_length);
    memcpy(request + APPLICATION_TOOL_HEADER_SIZE + tool_length, args_json, args_length);
    return application_client_exchange(client, request, (uint32_t)total, response_out,
                                       response_length_out, timeout_ms);
}

cbm_daemon_runtime_application_status_t cbm_daemon_application_client_hook_augment(
    cbm_daemon_runtime_client_t *client, const char *input_json, uint8_t **response_out,
    uint32_t *response_length_out, uint32_t timeout_ms) {
    return application_client_text_request(client, CBM_DAEMON_APPLICATION_REQUEST_HOOK_AUGMENT,
                                           input_json, response_out, response_length_out,
                                           timeout_ms);
}

enum {
    APPLICATION_BACKGROUND_INDEX_FAILED = -1,
    APPLICATION_BACKGROUND_INDEX_SUCCESS = 0,
    APPLICATION_BACKGROUND_INDEX_SKIPPED = 1,
};

/* Caller holds application->mutex through option encoding and job admission. */
static void application_watch_encode_index_args_locked(const cbm_daemon_application_watch_t *watch,
                                                       yyjson_mut_doc *document,
                                                       yyjson_mut_val *root, char **args) {
    bool encoded =
        !watch->index_mode || yyjson_mut_obj_add_strcpy(document, root, "mode", watch->index_mode);
    encoded = encoded && yyjson_mut_obj_add_bool(document, root, "persistence", watch->persistence);
    if (watch->has_doc_candidates) {
        (void)yyjson_mut_obj_remove_key(root, "doc_candidates");
        encoded = encoded &&
                  yyjson_mut_obj_add_bool(document, root, "doc_candidates", watch->doc_candidates);
    }
    free(*args);
    *args = encoded ? yyjson_mut_write(document, 0, NULL) : NULL;
}

/* Under `daemon start` a watch outlives its last session, so delete_project
 * from another session or the CLI can remove the project's DB while nothing
 * owns the watch any more: daemon MCP sessions carry no watcher pointer and
 * never unwatch it. Re-indexing such an orphan would resurrect the deleted
 * project. A full reindex also unlinks the DB while it rebuilds it, so a
 * missing DB means "deleted" only while no job for the project is running.
 * Caller holds application->mutex. */
static bool application_permanent_watch_orphaned_locked(cbm_daemon_application_t *application,
                                                        const cbm_daemon_application_watch_t *watch,
                                                        const char *project_key) {
    return application->permanent && watch->subscribers == 0 &&
           !application_find_active_job_locked(application, project_key) &&
           !application_regular_db_exists(watch->project);
}

static cbm_daemon_application_job_t *application_background_index_admit(
    cbm_daemon_application_t *application, const char *project_name, const char *canonical_root,
    const char *project_key, yyjson_mut_doc *document, yyjson_mut_val *root, char **args,
    bool require_live_watch, bool *watcher_owns_job, int *no_job_result) {
    application_job_subscribe_status_t subscribe_status = APPLICATION_JOB_SUBSCRIBE_UNAVAILABLE;
    *watcher_owns_job = false;
    application_jobs_reap_completed(application);
    cbm_mutex_lock(&application->mutex);
    if (require_live_watch) {
        (void)application_watches_disabled_locked(application);
    }
    cbm_daemon_application_watch_t *watch =
        require_live_watch ? application_find_watch_locked(application, project_name) : NULL;
    if (watch && application_permanent_watch_orphaned_locked(application, watch, project_key)) {
        /* End the orphan the way a session refresh ends a deleted project's
         * watch; the callback below becomes a harmless skip. */
        application_remove_watch_locked(application, watch);
        watch = NULL;
    }
    bool watch_live = !require_live_watch ||
                      (watch && application_watch_root_matches(watch->root, canonical_root) &&
                       (watch->subscribers > 0 || application->permanent));
    if (require_live_watch && watch_live) {
        application_watch_encode_index_args_locked(watch, document, root, args);
    }
    size_t watch_owner_count = 0;
    bool watch_subscriptions_ok = true;
    cbm_daemon_application_job_t *job =
        watch_live && *args
            ? application_job_subscribe_locked(application, project_key, canonical_root, *args,
                                               &subscribe_status)
            : NULL;
    if (job && require_live_watch) {
        watch_subscriptions_ok = application_watch_job_subscribe_sessions_locked(
            application, watch, job, &watch_owner_count);

        if (!watch_subscriptions_ok) {
            subscribe_status = APPLICATION_JOB_SUBSCRIBE_ALLOCATION_FAILED;
            application_job_unsubscribe_locked(job);
            job = NULL;
        } else if (application->permanent) {
            /*
             * The ordinary subscription acquired above is retained as daemon
             * ownership. This allows the physical watcher to run indexing even
             * while no client session currently owns the project watch.
             */
            *watcher_owns_job = true;
            job->watcher_waiters++;
        } else if (watch_owner_count > 0) {
            /*
             * Historical non-permanent behavior: exact live sessions own the
             * physical work; the watcher callback itself is only a waiter.
             */
            job->watcher_waiters++;
            application_job_unsubscribe_locked(job);
        } else {
            application_job_unsubscribe_locked(job);
            job = NULL;
        }
    }
    cbm_mutex_unlock(&application->mutex);
    if (!job) {
        if (require_live_watch &&
            (!watch_live || (watch_subscriptions_ok && watch_owner_count == 0))) {
            /* The physical watcher can retain a poll snapshot after the last
             * owning session unwatches it. Treat that stale callback as a
             * harmless skip; no job was admitted. */
            *no_job_result = APPLICATION_BACKGROUND_INDEX_SKIPPED;
            return NULL;
        }
        *no_job_result = subscribe_status == APPLICATION_JOB_SUBSCRIBE_OPTIONS_CONFLICT ||
                                 subscribe_status == APPLICATION_JOB_SUBSCRIBE_BUSY ||
                                 subscribe_status == APPLICATION_JOB_SUBSCRIBE_CANCELLING
                             ? APPLICATION_BACKGROUND_INDEX_SKIPPED
                             : APPLICATION_BACKGROUND_INDEX_FAILED;
    }
    return job;
}

static int application_background_index_wait(cbm_daemon_application_t *application,
                                             cbm_daemon_application_job_t *job,
                                             bool require_live_watch, bool watcher_owns_job) {
    bool successful = false;
    bool cancelled = false;
    for (;;) {
        cbm_mutex_lock(&application->mutex);
        if (job->terminal) {
            successful = job->successful;
            cancelled = job->cancelled;
            if (require_live_watch) {
                application_watch_job_unsubscribe_job_locked(application, job);
                if (job->watcher_waiters > 0) {
                    job->watcher_waiters--;
                }
                if (watcher_owns_job) {
                    application_job_unsubscribe_locked(job);
                }
            } else {
                application_job_unsubscribe_locked(job);
            }
            cbm_mutex_unlock(&application->mutex);
            break;
        }
        cbm_mutex_unlock(&application->mutex);
        cbm_usleep(APPLICATION_JOB_POLL_US);
    }
    application_jobs_reap_completed(application);
    if (successful) {
        return APPLICATION_BACKGROUND_INDEX_SUCCESS;
    }
    return cancelled ? APPLICATION_BACKGROUND_INDEX_SKIPPED : APPLICATION_BACKGROUND_INDEX_FAILED;
}

static int application_background_index(cbm_daemon_application_t *application,
                                        const char *project_name, const char *root_path,
                                        bool require_live_watch) {
    if (!application || !project_name || !root_path) {
        return APPLICATION_BACKGROUND_INDEX_FAILED;
    }
    char canonical_root[APPLICATION_PATH_CAP];
    if (!cbm_canonical_path(root_path, canonical_root, sizeof(canonical_root)) ||
        !application_canonical_directory_exists(canonical_root)) {
        return APPLICATION_BACKGROUND_INDEX_FAILED;
    }
    yyjson_mut_doc *document = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = document ? yyjson_mut_obj(document) : NULL;
    if (!document || !root) {
        yyjson_mut_doc_free(document);
        return APPLICATION_BACKGROUND_INDEX_FAILED;
    }
    yyjson_mut_doc_set_root(document, root);
    bool encoded = yyjson_mut_obj_add_strcpy(document, root, "repo_path", canonical_root) &&
                   yyjson_mut_obj_add_str(document, root, "_cbm_index_origin",
                                          require_live_watch ? "watcher" : "explicit") &&
                   application_index_args_add_policy(application, false, document, root) &&
                   yyjson_mut_obj_add_bool(document, root, "_cbm_background", true);
    char *default_project = cbm_project_name_from_path(canonical_root);
    bool custom_project =
        project_name[0] && (!default_project || strcmp(default_project, project_name) != 0);
    if (encoded && custom_project) {
        encoded = yyjson_mut_obj_add_strcpy(document, root, "name", project_name);
    }
    free(default_project);
    char *args = encoded ? yyjson_mut_write(document, 0, NULL) : NULL;
    if (!args) {
        yyjson_mut_doc_free(document);
        return APPLICATION_BACKGROUND_INDEX_FAILED;
    }
    char *project_key = application_index_project_key(canonical_root, args);
    if (!project_key) {
        free(args);
        yyjson_mut_doc_free(document);
        return APPLICATION_BACKGROUND_INDEX_FAILED;
    }

    int no_job_result = APPLICATION_BACKGROUND_INDEX_FAILED;
    bool watcher_owns_job = false;
    cbm_daemon_application_job_t *job = application_background_index_admit(
        application, project_name, canonical_root, project_key, document, root, &args,
        require_live_watch, &watcher_owns_job, &no_job_result);
    free(project_key);
    free(args);
    yyjson_mut_doc_free(document);
    return job ? application_background_index_wait(application, job, require_live_watch,
                                                   watcher_owns_job)
               : no_job_result;
}

int cbm_daemon_application_index(cbm_daemon_application_t *application, const char *project_name,
                                 const char *root_path) {
    return application_background_index(application, project_name, root_path, false);
}

int cbm_daemon_application_watcher_index(const char *project_name, const char *root_path,
                                         void *context) {
    return application_background_index(context, project_name, root_path, true);
}

size_t cbm_daemon_application_active_jobs(cbm_daemon_application_t *application) {
    if (!application) {
        return 0;
    }
    size_t count = 0;
    cbm_mutex_lock(&application->mutex);
    for (cbm_daemon_application_job_t *job = application->jobs; job; job = job->next) {
        if (!job->terminal) {
            count++;
        }
    }
    cbm_mutex_unlock(&application->mutex);
    return count;
}

size_t cbm_daemon_application_job_subscribers(cbm_daemon_application_t *application,
                                              const char *project_key) {
    if (!application || !project_key) {
        return 0;
    }
    cbm_mutex_lock(&application->mutex);
    cbm_daemon_application_job_t *job = application_find_job_locked(application, project_key);
    size_t subscribers = job ? job->subscribers : 0;
    cbm_mutex_unlock(&application->mutex);
    return subscribers;
}

size_t cbm_daemon_application_physical_job_limit(cbm_daemon_application_t *application) {
    if (!application) {
        return 0;
    }
    cbm_mutex_lock(&application->mutex);
    size_t limit = application->physical_job_limit;
    cbm_mutex_unlock(&application->mutex);
    return limit;
}

size_t cbm_daemon_application_worker_memory_budget_bytes(cbm_daemon_application_t *application) {
    if (!application) {
        return 0;
    }
    cbm_mutex_lock(&application->mutex);
    size_t budget = application_worker_memory_slice_locked(application, NULL);
    cbm_mutex_unlock(&application->mutex);
    return budget;
}

bool cbm_daemon_application_session_retains_store_for_test(
    const cbm_daemon_runtime_application_session_t *opaque_session) {
    const cbm_daemon_application_session_t *session =
        (const cbm_daemon_application_session_t *)opaque_session;
    return session && session->mcp && cbm_mcp_server_store(session->mcp) != NULL;
}
