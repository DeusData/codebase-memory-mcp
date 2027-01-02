/*
 * pipeline.c — Indexing pipeline orchestrator.
 *
 * Coordinates multi-pass indexing:
 *   1. Discover files
 *   2. Build structure (Project/Folder/Package/File nodes)
 *   3. Bulk load sources (read + LZ4 HC compress)
 *   4. Extract definitions (fused: extract + write nodes + build registry)
 *   5. Resolve imports, calls, usages, semantic edges
 *   6. Post-passes: tests, communities, HTTP links, git history
 *   7. Dump graph buffer to SQLite
 */
#include "foundation/arena.h" // FIRST: internal/cbm/arena.h shares the CBM_ARENA_H guard and lacks cbm_arena_total

#include "foundation/constants.h"

enum { CBM_DIR_PERMS = 0755, PL_RING = 4, PL_RING_MASK = 3, PL_SEQ_PASSES = 7 };
#define PL_NSEC_PER_SEC 1000000000LL
#include "pipeline/pipeline.h"
#include "pipeline/artifact.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/doc_links.h"
#include "pipeline/include_path.h"
#include "pipeline/lsp_surface.h"
#include "pipeline/lsp_resolve.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pass_ensemble_routing.h"
#include "pipeline/site_bind.h"
#include "pipeline/rust_scope.h"
#include "pipeline/worker_pool.h"
#include "graph_buffer/graph_buffer.h"
#include "git/git_context.h"
#include "store/store.h"
#include "store/coverage_detail.h"
#include "macro_table.h"
#include "arena.h"
#include "helpers.h" /* cbm_fqn_module_source_lang */
#include "discover/discover.h"
#include "discover/userconfig.h"
#include "foundation/platform.h"
#include "foundation/compat_fs.h"
#include "foundation/log.h"
#include "foundation/str_util.h"
#include "foundation/hash_table.h"
#include "foundation/compat.h"
#include "foundation/compat_thread.h"
#include "foundation/profile.h"
#include "foundation/mem.h"
#include "foundation/mem_core.h"
#include "result_spill.h"
#include "cbm.h"
#include "foundation/secure_random.h"
/* C11 guarantees stdbool.h; keep yyjson's Boolean types aligned with ours. */
#ifndef YYJSON_HAS_STDBOOL_H
#define YYJSON_HAS_STDBOOL_H 1
#endif
#include "yyjson/yyjson.h"
#include "foundation/json_writer.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <sys/stat.h>
#include <time.h>
#ifdef _WIN32
#include <process.h>
#define cbm_pipeline_getpid _getpid
#else
#include <unistd.h>
#define cbm_pipeline_getpid getpid
#endif

static inline void *intptr_to_ptr(intptr_t v) {
    void *p;
    memcpy(&p, &v, sizeof(p));
    return p;
}

/* ── Global index lock ─────────────────────────────────────────── */
/* Prevents concurrent pipeline runs on the same DB file.
 * Atomic spinlock: 0 = free, 1 = locked. */
static atomic_int g_pipeline_busy = 0;

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
static atomic_int g_last_worker_count = 0;

void cbm_pipeline_worker_count_test_reset(void) {
    atomic_store(&g_last_worker_count, 0);
}

int cbm_pipeline_worker_count_test_last(void) {
    return atomic_load(&g_last_worker_count);
}
#endif

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
static atomic_bool g_persist_test_fail_after_stage_dump = false;
static atomic_bool g_persist_test_cancel_after_predump = false;
static atomic_bool g_persist_test_cancel_after_destination_prepare = false;
static cbm_pipeline_test_hook_fn g_persist_test_before_final_manifest = NULL;
static void *g_persist_test_before_final_manifest_userdata = NULL;
static cbm_pipeline_test_hook_fn g_persist_test_after_stage_created = NULL;
static void *g_persist_test_after_stage_created_userdata = NULL;

void cbm_pipeline_incremental_test_fail_after_stage_dump_once(void) {
    atomic_store(&g_persist_test_fail_after_stage_dump, true);
}

void cbm_pipeline_incremental_test_cancel_after_predump_once(void) {
    atomic_store(&g_persist_test_cancel_after_predump, true);
}

void cbm_pipeline_incremental_test_cancel_after_destination_prepare_once(void) {
    atomic_store(&g_persist_test_cancel_after_destination_prepare, true);
}

void cbm_pipeline_incremental_test_before_final_manifest_once(cbm_pipeline_test_hook_fn hook,
                                                              void *userdata) {
    g_persist_test_before_final_manifest = hook;
    g_persist_test_before_final_manifest_userdata = userdata;
}

void cbm_pipeline_persist_test_run_before_final_manifest(void) {
    cbm_pipeline_test_hook_fn hook = g_persist_test_before_final_manifest;
    void *userdata = g_persist_test_before_final_manifest_userdata;
    g_persist_test_before_final_manifest = NULL;
    g_persist_test_before_final_manifest_userdata = NULL;
    if (hook) {
        hook(userdata);
    }
}

void cbm_pipeline_incremental_test_after_stage_created_once(cbm_pipeline_test_hook_fn hook,
                                                            void *userdata) {
    g_persist_test_after_stage_created = hook;
    g_persist_test_after_stage_created_userdata = userdata;
}

/* Fired by create_staging_path() right after the stage's main file is created
 * with O_EXCL -- and, in the current lock-before-visible ordering, after its
 * sidecar lock is already held. A test hook installed here can run a
 * concurrent sweep (another cbm_pipeline_run() against the same final_path) at
 * this instant to prove the just-created stage survives it. Under the OLD
 * create-then-lock ordering this was the unlocked TOCTOU window, so the same
 * hook binds RED if that ordering ever regresses. */
void cbm_pipeline_persist_test_run_after_stage_created(void) {
    cbm_pipeline_test_hook_fn hook = g_persist_test_after_stage_created;
    void *userdata = g_persist_test_after_stage_created_userdata;
    g_persist_test_after_stage_created = NULL;
    g_persist_test_after_stage_created_userdata = NULL;
    if (hook) {
        hook(userdata);
    }
}

bool cbm_pipeline_persist_test_take_failure_after_stage_dump(void) {
    return atomic_exchange(&g_persist_test_fail_after_stage_dump, false);
}

bool cbm_pipeline_persist_test_take_cancel_after_predump(void) {
    return atomic_exchange(&g_persist_test_cancel_after_predump, false);
}

bool cbm_pipeline_persist_test_take_cancel_after_destination_prepare(void) {
    return atomic_exchange(&g_persist_test_cancel_after_destination_prepare, false);
}

void cbm_pipeline_persist_test_reset_faults(void) {
    atomic_store(&g_persist_test_fail_after_stage_dump, false);
    atomic_store(&g_persist_test_cancel_after_predump, false);
    atomic_store(&g_persist_test_cancel_after_destination_prepare, false);
    g_persist_test_before_final_manifest = NULL;
    g_persist_test_before_final_manifest_userdata = NULL;
    g_persist_test_after_stage_created = NULL;
    g_persist_test_after_stage_created_userdata = NULL;
}
#endif

bool cbm_pipeline_try_lock(void) {
    return atomic_exchange(&g_pipeline_busy, 1) == 0;
}

#define LOCK_SPIN_NS 100000000 /* 100ms between lock retries */

void cbm_pipeline_lock(void) {
    while (atomic_exchange(&g_pipeline_busy, 1) != 0) {
        struct timespec ts = {0, LOCK_SPIN_NS};
        cbm_nanosleep(&ts, NULL);
    }
}

void cbm_pipeline_unlock(void) {
    atomic_store(&g_pipeline_busy, 0);
}

/* ── Internal state ──────────────────────────────────────────────── */

/* doc_candidates: unset (the mode decides), or explicitly on / off. */
typedef enum {
    PIPELINE_DOC_CANDIDATES_BY_MODE = 0,
    PIPELINE_DOC_CANDIDATES_ON,
    PIPELINE_DOC_CANDIDATES_OFF,
} pipeline_doc_candidates_t;

struct cbm_pipeline {
    cbm_pipeline_frozen_t *frozen; /* NULL for every ordinary caller */
    char *repo_path;
    char *db_path;
    char *project_name;
    cbm_git_context_t git_ctx;
    char *branch_qn;
    cbm_index_mode_t requested_mode;
    cbm_index_mode_t mode;
    atomic_int cancelled_storage;
    atomic_int *cancelled;
    bool persistence; /* write .codebase-memory/graph.db.zst after indexing */
    cbm_index_resource_policy_t resource_policy;
    cbm_index_resource_violation_t resource_violation;
    bool background; /* reserve CPU headroom when no user is waiting */
#ifdef CBM_ENABLE_TEST_SEAMS
    cbm_pipeline_storage_probe_fn storage_probe;
    void *storage_probe_context;
#endif

    /* Snapshot of the artifact export failure of THIS run (set only by
     * export_after_publish failure, zeroed at run start, cleared on success).
     * The MCP layer reads it to attribute a failed run to artifact export
     * without consulting cbm_artifact_export_last_error() directly — that
     * global can still hold a PREVIOUS run's error. */
    char export_error[CBM_SZ_1K];

    /* Indexing state (set during run) */
    cbm_gbuf_t *gbuf;
    cbm_registry_t *registry;

    /* Directory subtrees skipped during discovery (rel paths). Captured from
     * cbm_discover_ex so the MCP layer can report excluded subtrees (#411).
     * Owned by the pipeline; freed in cbm_pipeline_free. */
    char **excluded_dirs;
    int excluded_count;

    /* Individual files dropped by ignore rules during discovery (#963
     * "purposely not indexed" — by design, not failures). Stored entries are
     * capped in discovery; ignored_total keeps the uncapped count so
     * truncation stays explicit. Owned by the pipeline. */
    cbm_ignored_file_t *ignored_files;
    int ignored_count;
    int ignored_total;

    /* Per-file indexing failures (skipped files) surfaced via MCP/CLI/logfile
     * (Stage 2 / Track B). A skip is the expected handled outcome of a bad or
     * oversized file — the run still succeeds ("indexed"). Owned by the
     * pipeline; freed in cbm_pipeline_free. */
    cbm_file_error_t *file_errors;
    int file_errors_count;
    int file_errors_cap;

    /* User-defined extension overrides (loaded once per run) */
    cbm_userconfig_t *userconfig;
    cbm_test_declarations_t *test_declarations; /* same project bytes, run-owned */
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    unsigned test_fault_mask;
#endif

    /* Committed graph size at dump time (-1 = dump did not run). #334 gate axis. */
    int committed_nodes;
    int committed_edges;

    /* #769: set when a stale-format index was routed through the one-time
     * full rebuild, so the MCP response can surface the migration. */
    bool format_migration;

    /* Recorded by cbm_pipeline_run for the staged run beneath it: whether
     * the destination existed, and whether it was copied into the stage so
     * that an incremental route has a real previous generation to work
     * from. Without a copy the stage is the run's empty placeholder, and
     * probing THAT for integrity is what reported every first index as
     * "invalid_existing_db" (#1864). */
    bool final_existed;
    bool existing_generation;
    /* The copy into the stage is deferred until routing needs it: an
     * unchanged repository is proven current on the live generation
     * (live_db_path, read-only) and never copies, seals or renames a
     * database. backup_succeeded records the copy once it ran; live_noop
     * marks a run that ended on the live proof with nothing staged. */
    bool stage_backup_pending;
    bool backup_succeeded;
    bool live_noop;
    /* This run updated the previous generation instead of rebuilding it. */
    bool updated_in_place;
    int64_t started;          /* when the run began, seconds since 1970 */
    const char *live_db_path; /* borrowed from cbm_pipeline_run */

    /* Per-file LSP surfaces serialized at the collect_all_defs seam (the only
     * moment the result cache is alive), persisted by dump_and_persist_hashes
     * so the closure-repair incremental route can early-cutoff on surface
     * hashes and rehydrate cross registries without re-parsing. Heap rows,
     * released with cbm_store_free_lsp_surfaces in cbm_pipeline_free. NULL
     * when cross-LSP was disabled for the run — the incremental route then
     * finds no rows and correctly falls back to a full rebuild. */
    cbm_lsp_surface_row_t *surface_rows;
    int surface_row_count;

    /* Per-file unresolved invocation diagnostics, published as coverage rows. */
    cbm_coverage_row_t *unresolved_rows;
    int unresolved_count;
    int unresolved_capacity;
    atomic_bool unresolved_capture_failed;
    cbm_mutex_t unresolved_mutex; /* one append per file, after parallel resolution */

    /* This run's doc_link_unresolved rows (doc_links.h), handed over by the
     * resolve phase; doc_links_ran stays false until a doc-link phase did. */
    cbm_doc_link_row_t *doc_link_rows;
    int doc_link_row_count;
    bool doc_links_failed;
    bool doc_links_ran;
    /* Doc -> code candidates from pass_semantic_edges, published with the
     * generation (heap rows, cbm_store_doc_candidates_free in
     * cbm_pipeline_free). NULL when the pass found none or did not run. */
    cbm_doc_candidate_t *doc_candidates;
    int doc_candidate_count;
    /* The doc_candidates choice. Unset (calloc'd) lets the index mode
     * decide: on for full, off for moderate and fast. */
    pipeline_doc_candidates_t doc_candidates_choice;

    /* Deterministic test-only seam at the final publication boundary. Kept
     * per pipeline so concurrent test/process activity cannot cross-trigger. */
    void (*before_publish_hook)(cbm_pipeline_t *, const char *, void *);
    void *before_publish_hook_ctx;
    /* Production publication gate (cbm_pipeline_set_publish_gate). */
    cbm_pipeline_publish_gate_fn publish_gate;
    void *publish_gate_ctx;
    /* Test-only: sees the complete graph buffer before the dump releases its indexes. */
    void (*before_dump_hook)(const cbm_gbuf_t *, void *);
    void *before_dump_hook_ctx;
    int (*rename_hook)(const char *, const char *, void *);
    void *rename_hook_ctx;
};

/* Private, single-use candidate owner; never a provenance certificate. */
enum { FROZEN_READY, FROZEN_BUILDING, FROZEN_CANDIDATE, FROZEN_FAILED };
struct cbm_pipeline_frozen {
    CBMArena arena;
    cbm_pipeline_t *pipeline;
    const char *git_props; /* owned, complete JSON for frozen Branch/HAS_BRANCH */
    atomic_int *external_cancelled;
    int state;
    unsigned diagnostic_flags; /* monotone; independent of record storage */
    cbm_pipeline_frozen_status_t failure;
    cbm_file_hash_t *baseline;
    int baseline_count;
    /* The classified file list, owned by the arena, sorted by path; has_list
     * false: discover the source root. */
    bool has_list;
    cbm_pipeline_frozen_file_t *listed;
    size_t listed_count;
    /* Arena copy of inputs->base_db_path; NULL builds from scratch. */
    const char *base_db_path;
    cbm_pipeline_frozen_route_t route;
    char canonical_root[CBM_SZ_4K];
    char canonical_parent[CBM_SZ_4K];
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    cbm_pipeline_frozen_route_observer_t observer;
    void *observer_context;
    cbm_pipeline_frozen_diag_fault_t diagnostic_fault;
#endif
};

bool cbm_pipeline_is_frozen(const cbm_pipeline_t *p) {
    return p && p->frozen;
}

int cbm_pipeline_frozen_checkpoint(cbm_pipeline_t *p) {
    if (!p || !p->frozen)
        return 0;
    atomic_int *external = p->frozen->external_cancelled;
    if (external && atomic_load(external))
        atomic_store(p->cancelled, 1);
    return atomic_load(p->cancelled) ? CBM_NOT_FOUND : 0;
}

const cbm_git_context_t *cbm_pipeline_frozen_git(const cbm_pipeline_t *p) {
    return cbm_pipeline_is_frozen(p) ? &p->git_ctx : NULL;
}

const cbm_userconfig_t *cbm_pipeline_frozen_config(const cbm_pipeline_t *p) {
    return cbm_pipeline_is_frozen(p) ? p->userconfig : NULL;
}

static void frozen_observe(cbm_pipeline_t *p, unsigned kind, unsigned workers) {
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    if (p->frozen && p->frozen->observer) {
        cbm_pipeline_frozen_route_event_t event = {.kind = (cbm_pipeline_frozen_route_kind_t)kind,
                                                   .worker_count = workers};
        p->frozen->observer(&event, p->frozen->observer_context);
    }
#else
    (void)p;
    (void)kind;
    (void)workers;
#endif
}

void cbm_pipeline_frozen_manifest_dispatch(cbm_pipeline_t *p) {
    if (cbm_pipeline_is_frozen(p))
        frozen_observe(p, 1, 1);
}

static bool frozen_string(const char *s, bool nonempty) {
    if (!s || (nonempty && !s[0]))
        return false;
    for (size_t i = 0; i < CBM_SZ_4K; i++) {
        if (s[i] == '\0')
            return true;
    }
    return false;
}

static bool frozen_absolute(const char *s) {
    if (!frozen_string(s, true))
        return false;
#ifdef _WIN32
    if ((s[0] == '\\' && s[1] == '\\') || (s[0] == '/' && s[1] == '/'))
        return true;
    bool drive_letter = (s[0] >= 'A' && s[0] <= 'Z') || (s[0] >= 'a' && s[0] <= 'z');
    return drive_letter && s[1] == ':' && (s[2] == '/' || s[2] == '\\');
#else
    return s[0] == '/';
#endif
}

static bool frozen_oid(const char *oid) {
    if (!frozen_string(oid, true))
        return false;
    size_t len = strlen(oid);
    if (len != 40 && len != 64)
        return false;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)oid[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
            return false;
    }
    return true;
}

static bool frozen_git_valid(const cbm_git_context_t *git) {
    if (!git || !git->is_git || !git->root_exists)
        return false;
    const char *strings[] = {git->input_path,     git->worktree_root,  git->git_dir,
                             git->git_common_dir, git->canonical_root, git->branch,
                             git->branch_slug};
    for (size_t i = 0; i < sizeof(strings) / sizeof(strings[0]); i++) {
        if (!frozen_string(strings[i], i >= 4))
            return false;
    }
    return frozen_oid(git->head_sha) && frozen_oid(git->base_sha) &&
           strlen(git->head_sha) == strlen(git->base_sha);
}

static bool frozen_policy_valid(const cbm_index_resource_policy_t *policy) {
    if (policy->max_files.enabled &&
        (policy->max_files.value == 0 || policy->max_files.value > CBM_INDEX_MAX_FILES_VALUE))
        return false;
    if (policy->max_source_bytes.enabled &&
        (policy->max_source_bytes.value == 0 ||
         policy->max_source_bytes.value > CBM_INDEX_MAX_SOURCE_MB_VALUE * CBM_INDEX_MIB_BYTES))
        return false;
    return true;
}

static bool frozen_config_span_valid(const cbm_pipeline_frozen_inputs_t *in) {
    if (in->config_state == CBM_USERCONFIG_SOURCE_ABSENT)
        return !in->config_bytes && in->config_len == 0;
    return in->config_state == CBM_USERCONFIG_SOURCE_PRESENT && in->config_bytes;
}

/* A relative path made of non-empty segments other than "." and "..", with
 * '/' as the only separator. */
static bool frozen_rel_path_valid(const char *rel) {
    if (!rel || !rel[0] || strlen(rel) >= CBM_SZ_4K || strchr(rel, '\\')) {
        return false;
    }
    const char *segment = rel;
    for (;;) {
        const char *slash = strchr(segment, '/');
        size_t len = slash ? (size_t)(slash - segment) : strlen(segment);
        if (len == 0 || (len == 1 && segment[0] == '.') ||
            (len == 2 && segment[0] == '.' && segment[1] == '.')) {
            return false;
        }
        if (!slash) {
            return true;
        }
        segment = slash + 1;
    }
}

static bool frozen_files_valid(const cbm_pipeline_frozen_inputs_t *in) {
    if (!in->files) {
        return in->file_count == 0;
    }
    if (in->file_count > (size_t)INT_MAX) {
        return false;
    }
    for (size_t i = 0; i < in->file_count; i++) {
        if (!frozen_rel_path_valid(in->files[i].rel_path) || in->files[i].language < 0 ||
            in->files[i].language > CBM_LANG_COUNT) {
            return false;
        }
    }
    return true;
}

static bool frozen_inputs_valid(const cbm_pipeline_frozen_inputs_t *in) {
    return in && frozen_absolute(in->source_root) && frozen_absolute(in->candidate_db_path) &&
           frozen_string(in->project, true) && cbm_validate_project_name(in->project) &&
           frozen_git_valid(in->pinned_git) && frozen_policy_valid(&in->resource_policy) &&
           frozen_config_span_valid(in) && frozen_files_valid(in) &&
           (!in->base_db_path || frozen_absolute(in->base_db_path));
}

static int frozen_listed_cmp(const void *left, const void *right) {
    const cbm_pipeline_frozen_file_t *a = left;
    const cbm_pipeline_frozen_file_t *b = right;
    return strcmp(a->rel_path, b->rel_path);
}

/* Copy the list into the owner's arena, sorted; a path listed twice is
 * INVALID (two languages for one file have no single meaning). */
static cbm_pipeline_frozen_status_t frozen_copy_list(cbm_pipeline_frozen_t *owner,
                                                     const cbm_pipeline_frozen_inputs_t *in) {
    owner->has_list = in->files != NULL;
    if (!owner->has_list || in->file_count == 0) {
        return CBM_PIPELINE_FROZEN_OK;
    }
    owner->listed = cbm_arena_calloc(&owner->arena, in->file_count * sizeof(*owner->listed));
    if (!owner->listed) {
        return CBM_PIPELINE_FROZEN_OOM;
    }
    for (size_t i = 0; i < in->file_count; i++) {
        owner->listed[i].language = in->files[i].language;
        owner->listed[i].rel_path = cbm_arena_strdup(&owner->arena, in->files[i].rel_path);
        if (!owner->listed[i].rel_path) {
            return CBM_PIPELINE_FROZEN_OOM;
        }
    }
    owner->listed_count = in->file_count;
    qsort(owner->listed, owner->listed_count, sizeof(*owner->listed), frozen_listed_cmp);
    for (size_t i = 1; i < owner->listed_count; i++) {
        if (strcmp(owner->listed[i - 1].rel_path, owner->listed[i].rel_path) == 0) {
            return CBM_PIPELINE_FROZEN_INVALID;
        }
    }
    return CBM_PIPELINE_FROZEN_OK;
}

bool cbm_pipeline_frozen_has_file_list(const cbm_pipeline_t *p) {
    return cbm_pipeline_is_frozen(p) && p->frozen->has_list;
}

int cbm_pipeline_frozen_listed_files(cbm_pipeline_t *p, cbm_file_info_t **out, int *count) {
    *out = NULL;
    *count = 0;
    if (!cbm_pipeline_frozen_has_file_list(p)) {
        return CBM_NOT_FOUND;
    }
    cbm_pipeline_frozen_t *owner = p->frozen;
    cbm_file_info_t *files =
        owner->listed_count ? calloc(owner->listed_count, sizeof(*files)) : NULL;
    if (owner->listed_count && !files) {
        owner->failure = CBM_PIPELINE_FROZEN_OOM;
        return CBM_NOT_FOUND;
    }
    int n = 0;
    for (size_t i = 0; i < owner->listed_count; i++) {
        const cbm_pipeline_frozen_file_t *listed = &owner->listed[i];
        if (listed->language == CBM_LANG_COUNT) {
            continue; /* no supported language: discovery does not index it either */
        }
        char path[CBM_SZ_4K];
        int len = snprintf(path, sizeof(path), "%s/%s", p->repo_path, listed->rel_path);
        /* The UTF-8-safe size probe; a directory is not a listed file. */
        int64_t size =
            len > 0 && (size_t)len < sizeof(path) && !cbm_is_dir(path) ? cbm_file_size(path) : -1;
        bool regular = size >= 0;
        if (!regular || cbm_pipeline_frozen_checkpoint(p)) {
            if (!regular && owner->failure == CBM_PIPELINE_FROZEN_OK) {
                owner->failure = CBM_PIPELINE_FROZEN_INPUT_CHANGED;
            }
            cbm_discover_free(files, n);
            return CBM_NOT_FOUND;
        }
        files[n].path = strdup(path);
        files[n].rel_path = strdup(listed->rel_path);
        files[n].language = listed->language;
        files[n].size = size;
        if (!files[n].path || !files[n].rel_path) {
            n++;
            cbm_discover_free(files, n);
            owner->failure = CBM_PIPELINE_FROZEN_OOM;
            return CBM_NOT_FOUND;
        }
        n++;
    }
    *out = files;
    *count = n;
    return 0;
}

static bool frozen_copy_git(cbm_git_context_t *to, const cbm_git_context_t *from) {
    to->is_git = from->is_git;
    to->is_worktree = from->is_worktree;
    to->is_detached = from->is_detached;
    to->root_exists = from->root_exists;
    char **targets[] = {&to->input_path,     &to->worktree_root,  &to->git_dir,
                        &to->git_common_dir, &to->canonical_root, &to->branch,
                        &to->branch_slug,    &to->head_sha,       &to->base_sha};
    const char *sources[] = {from->input_path,     from->worktree_root,  from->git_dir,
                             from->git_common_dir, from->canonical_root, from->branch,
                             from->branch_slug,    from->head_sha,       from->base_sha};
    for (size_t i = 0; i < sizeof(targets) / sizeof(targets[0]); i++) {
        *targets[i] = strdup(sources[i]);
        if (!*targets[i])
            return false;
    }
    for (size_t i = 0; to->head_sha[i]; i++) {
        to->head_sha[i] = (char)tolower((unsigned char)to->head_sha[i]);
        to->base_sha[i] = (char)tolower((unsigned char)to->base_sha[i]);
    }
    return true;
}

static cbm_pipeline_frozen_status_t frozen_config(cbm_pipeline_t *p,
                                                  const cbm_pipeline_frozen_inputs_t *in) {
    cbm_userconfig_snapshot_status_t status = cbm_userconfig_from_project_bytes(
        in->config_state, in->config_bytes, in->config_len, &p->userconfig);
    switch (status) {
    case CBM_USERCONFIG_SNAPSHOT_OOM:
        return CBM_PIPELINE_FROZEN_OOM;
    case CBM_USERCONFIG_SNAPSHOT_LIMIT:
        return CBM_PIPELINE_FROZEN_LIMIT;
    case CBM_USERCONFIG_SNAPSHOT_UNSUPPORTED:
        return CBM_PIPELINE_FROZEN_UNSUPPORTED;
    case CBM_USERCONFIG_SNAPSHOT_INVALID:
        return CBM_PIPELINE_FROZEN_CONFIG;
    case CBM_USERCONFIG_SNAPSHOT_OK:
        break;
    default:
        return CBM_PIPELINE_FROZEN_CONFIG;
    }
    const char *bytes = NULL;
    size_t len = 0;
    cbm_userconfig_source_state_t state =
        cbm_userconfig_project_source(p->userconfig, &bytes, &len);
    p->test_declarations =
        cbm_test_declarations_parse(bytes, len, state == CBM_USERCONFIG_SOURCE_ABSENT);
    if (!p->test_declarations)
        return CBM_PIPELINE_FROZEN_CONFIG;
    CBMFileResult validation = {0};
    cbm_arena_init_lazy(&validation.arena, CBM_SZ_4K);
    bool valid = cbm_test_declarations_validate(&validation, p->test_declarations);
    CBMTestExtractStatus validation_status = validation.test_declarations_status;
    cbm_arena_destroy(&validation.arena);
    if (validation_status == CBM_TEST_EXTRACT_OOM)
        return CBM_PIPELINE_FROZEN_OOM;
    return valid ? CBM_PIPELINE_FROZEN_OK : CBM_PIPELINE_FROZEN_UNSUPPORTED;
}

static cbm_pipeline_frozen_status_t frozen_git_props(cbm_pipeline_frozen_t *owner) {
    /* Six serialized string values, worst-case six-byte JSON escaping, plus
     * fixed keys/booleans. Input validation caps each string below 4096 bytes. */
    enum { FROZEN_GIT_PROPS_CAP = 6 * CBM_SZ_4K * 6 + CBM_SZ_4K };
    char *json = cbm_arena_alloc(&owner->arena, FROZEN_GIT_PROPS_CAP);
    if (!json)
        return CBM_PIPELINE_FROZEN_OOM;
    if (cbm_git_context_props_json(&owner->pipeline->git_ctx, json, FROZEN_GIT_PROPS_CAP) <= 0)
        return CBM_PIPELINE_FROZEN_PIPELINE_ERROR;
    owner->git_props = json;
    return CBM_PIPELINE_FROZEN_OK;
}

static cbm_pipeline_frozen_status_t frozen_allocate_pipeline(
    cbm_pipeline_frozen_t *owner, const cbm_pipeline_frozen_inputs_t *in) {
    cbm_pipeline_t *p = calloc(1, sizeof(*p));
    if (!p)
        return CBM_PIPELINE_FROZEN_OOM;
    atomic_init(&p->unresolved_capture_failed, false);
    cbm_mutex_init(&p->unresolved_mutex);
    owner->pipeline = p;
    p->frozen = owner;
    p->repo_path = strdup(in->source_root);
    p->db_path = strdup(in->candidate_db_path);
    p->project_name = strdup(in->project);
    p->requested_mode = CBM_MODE_FULL;
    p->mode = CBM_MODE_FULL;
    p->committed_nodes = -1;
    p->committed_edges = -1;
    p->resource_policy = in->resource_policy;
    atomic_init(&p->cancelled_storage, 0);
    p->cancelled = &p->cancelled_storage;
    if (!p->repo_path || !p->db_path || !p->project_name ||
        !frozen_copy_git(&p->git_ctx, in->pinned_git))
        return CBM_PIPELINE_FROZEN_OOM;
    p->branch_qn = cbm_git_context_branch_qn(p->project_name, &p->git_ctx);
    if (!p->branch_qn)
        return CBM_PIPELINE_FROZEN_OOM;
    cbm_pipeline_frozen_status_t status = frozen_git_props(owner);
    return status == CBM_PIPELINE_FROZEN_OK ? frozen_config(p, in) : status;
}

cbm_pipeline_frozen_status_t cbm_pipeline_frozen_create(const cbm_pipeline_frozen_inputs_t *inputs,
                                                        cbm_pipeline_frozen_t **out) {
    if (!out)
        return CBM_PIPELINE_FROZEN_INVALID;
    *out = NULL;
    if (!frozen_inputs_valid(inputs))
        return CBM_PIPELINE_FROZEN_INVALID;
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_ARENA_DEFAULT_BLOCK_SIZE);
    cbm_pipeline_frozen_t *owner = cbm_arena_calloc(&arena, sizeof(*owner));
    if (!owner) {
        cbm_arena_destroy(&arena);
        return CBM_PIPELINE_FROZEN_OOM;
    }
    owner->arena = arena;
    owner->external_cancelled = inputs->cancelled;
    cbm_pipeline_frozen_status_t status = frozen_copy_list(owner, inputs);
    if (status == CBM_PIPELINE_FROZEN_OK && inputs->base_db_path) {
        owner->base_db_path = cbm_arena_strdup(&owner->arena, inputs->base_db_path);
        if (!owner->base_db_path) {
            status = CBM_PIPELINE_FROZEN_OOM;
        }
    }
    if (status == CBM_PIPELINE_FROZEN_OK) {
        status = frozen_allocate_pipeline(owner, inputs);
    }
    if (status != CBM_PIPELINE_FROZEN_OK) {
        cbm_pipeline_frozen_free(owner);
        return status;
    }
    *out = owner;
    return CBM_PIPELINE_FROZEN_OK;
}

void cbm_pipeline_frozen_cancel(cbm_pipeline_frozen_t *owner) {
    if (owner)
        cbm_pipeline_cancel(owner->pipeline);
}

const cbm_pipeline_t *cbm_pipeline_frozen_diagnostics(const cbm_pipeline_frozen_t *owner) {
    return owner ? owner->pipeline : NULL;
}

cbm_pipeline_frozen_route_t cbm_pipeline_frozen_route(const cbm_pipeline_frozen_t *owner) {
    return owner && owner->state == FROZEN_CANDIDATE ? owner->route
                                                     : CBM_PIPELINE_FROZEN_ROUTE_FULL;
}

bool cbm_pipeline_frozen_negative_evidence(const cbm_pipeline_frozen_t *owner,
                                           unsigned *out_flags) {
    if (out_flags)
        *out_flags = 0;
    if (!owner || !out_flags || owner->state == FROZEN_BUILDING)
        return false;
    *out_flags = owner->diagnostic_flags;
    return true;
}

const char *cbm_pipeline_frozen_candidate_path(const cbm_pipeline_frozen_t *owner) {
    return owner && owner->state == FROZEN_CANDIDATE ? owner->pipeline->db_path : NULL;
}

void cbm_pipeline_frozen_free(cbm_pipeline_frozen_t *owner) {
    if (!owner)
        return;
    cbm_pipeline_free_semantic_manifest(owner->baseline, owner->baseline_count);
    cbm_pipeline_free(owner->pipeline);
    CBMArena arena = owner->arena;
    cbm_arena_destroy(&arena);
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_diagnostic_fault_for_tests(
    cbm_pipeline_frozen_t *owner, cbm_pipeline_frozen_diag_fault_t fault) {
    if (!owner || owner->state != FROZEN_READY ||
        (unsigned)fault > CBM_PIPELINE_FROZEN_DIAG_FAULT_PHASE)
        return CBM_PIPELINE_FROZEN_INVALID;
    owner->diagnostic_fault = fault;
    return CBM_PIPELINE_FROZEN_OK;
}

cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_route_observer_for_tests(
    cbm_pipeline_frozen_t *owner, cbm_pipeline_frozen_route_observer_t observer, void *context) {
    if (!owner || owner->state != FROZEN_READY)
        return CBM_PIPELINE_FROZEN_INVALID;
    owner->observer = observer;
    owner->observer_context = observer ? context : NULL;
    return CBM_PIPELINE_FROZEN_OK;
}

cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_publish_hooks_for_tests(
    cbm_pipeline_frozen_t *owner, void (*before_publish)(cbm_pipeline_t *, const char *, void *),
    int (*rename_stage)(const char *, const char *, void *), void *context) {
    if (!owner || owner->state != FROZEN_READY)
        return CBM_PIPELINE_FROZEN_INVALID;
    cbm_pipeline_set_before_publish_hook_for_tests(owner->pipeline, before_publish, context);
    cbm_pipeline_set_rename_hook_for_tests(owner->pipeline, rename_stage, context);
    return CBM_PIPELINE_FROZEN_OK;
}
#endif

/* ── Global pkgmap (one active pipeline at a time) ─────────────── */

static CBMHashTable *g_pkgmap = NULL;

CBMHashTable *cbm_pipeline_get_pkgmap(void) {
    return g_pkgmap;
}

void cbm_pipeline_set_pkgmap(CBMHashTable *map) {
    g_pkgmap = map;
}

/* ── Global declared-package map (one active pipeline at a time) ── */

static CBMHashTable *g_nsmap = NULL;

CBMHashTable *cbm_pipeline_get_nsmap(void) {
    return g_nsmap;
}

void cbm_pipeline_set_nsmap(CBMHashTable *map) {
    g_nsmap = map;
}

bool cbm_pipeline_had_format_migration(const cbm_pipeline_t *p) {
    return p && p->format_migration;
}

/* ── Timing helper ──────────────────────────────────────────────── */

static double elapsed_ms(struct timespec start) {
    struct timespec now;
    cbm_clock_gettime(CLOCK_MONOTONIC, &now);
    return ((double)(now.tv_sec - start.tv_sec) * CBM_MS_PER_SEC) +
           ((double)(now.tv_nsec - start.tv_nsec) / CBM_US_PER_SEC_F);
}

/* Format int to string for logging. Thread-safe via TLS rotating buffers. */
static const char *itoa_buf(int val) {
    static CBM_TLS char bufs[PL_RING][CBM_SZ_32];
    static CBM_TLS int idx = 0;
    int i = idx;
    idx = (idx + SKIP_ONE) & PL_RING_MASK;
    snprintf(bufs[i], sizeof(bufs[i]), "%d", val);
    return bufs[i];
}

/* Log current + peak RSS at a pipeline phase boundary (memory profiling). */
static void log_phase_mem(const char *phase) {
    enum { PL_BYTES_PER_MB = 1024 * 1024 };
    /* tracked_mb is what the memory core can account for; rss_mb - tracked_mb
     * is the part of the process no class explains yet. */
    /* itoa_buf is a 4-slot ring: two calls per line, never more. */
    char rss_mb[CBM_SZ_32];
    char footprint_mb[CBM_SZ_32];
    char commit_mb[CBM_SZ_32];
    char tracked_mb[CBM_SZ_32];
    char peak_mb[CBM_SZ_32];
    char peak_charged_mb[CBM_SZ_32];
    snprintf(rss_mb, sizeof(rss_mb), "%zu", cbm_mem_rss() / PL_BYTES_PER_MB);
    snprintf(footprint_mb, sizeof(footprint_mb), "%zu", cbm_mem_footprint() / PL_BYTES_PER_MB);
    snprintf(commit_mb, sizeof(commit_mb), "%zu", cbm_mem_allocator_committed() / PL_BYTES_PER_MB);
    snprintf(tracked_mb, sizeof(tracked_mb), "%zu", cbm_mem_tracked_live_bytes() / PL_BYTES_PER_MB);
    snprintf(peak_mb, sizeof(peak_mb), "%zu", cbm_mem_peak_rss() / PL_BYTES_PER_MB);
    (void)cbm_mem_charged(); /* fold this mark into the high-water mark */
    snprintf(peak_charged_mb, sizeof(peak_charged_mb), "%zu",
             cbm_mem_peak_charged() / PL_BYTES_PER_MB);
    cbm_log_info("mem.phase", "phase", phase, "rss_mb", rss_mb, "footprint_mb", footprint_mb,
                 "commit_mb", commit_mb, "tracked_mb", tracked_mb, "peak_mb", peak_mb,
                 "peak_charged_mb", peak_charged_mb);
    cbm_mem_allocator_stats_log(phase);
}

/* ── Lifecycle ──────────────────────────────────────────────────── */

cbm_pipeline_t *cbm_pipeline_new(const char *repo_path, const char *db_path,
                                 cbm_index_mode_t mode) {
    if (!repo_path) {
        return NULL;
    }

    cbm_pipeline_t *p = calloc(CBM_ALLOC_ONE, sizeof(cbm_pipeline_t));
    if (!p) {
        return NULL;
    }

    p->repo_path = strdup(repo_path);
    p->db_path = db_path ? strdup(db_path) : NULL;
    p->project_name = cbm_project_name_from_path(repo_path);
    /* The Git context is resolved once, when the run starts
     * (pipeline_refresh_git_context): a context resolved here was always
     * replaced before any use, at the cost of seven git subprocesses per
     * index call. Until then the branch QN names the working tree. */
    p->branch_qn = cbm_git_context_branch_qn(p->project_name, &p->git_ctx);
    p->requested_mode = mode;
    p->mode = mode;
    p->persistence = false;
    p->committed_nodes = -1;
    p->committed_edges = -1;
    atomic_init(&p->cancelled_storage, 0);
    atomic_init(&p->unresolved_capture_failed, false);
    cbm_mutex_init(&p->unresolved_mutex);
    p->cancelled = &p->cancelled_storage;

    return p;
}

static int pipeline_refresh_git_context(cbm_pipeline_t *p) {
    cbm_git_context_t fresh = {0};
    if (!p || cbm_git_context_resolve(p->repo_path, &fresh) != 0) {
        cbm_git_context_free(&fresh);
        return CBM_NOT_FOUND;
    }
    char *fresh_branch_qn = cbm_git_context_branch_qn(p->project_name, &fresh);
    if (!fresh_branch_qn) {
        cbm_git_context_free(&fresh);
        return CBM_NOT_FOUND;
    }
    cbm_git_context_free(&p->git_ctx);
    free(p->branch_qn);
    p->git_ctx = fresh;
    p->branch_qn = fresh_branch_qn;
    return 0;
}

void cbm_pipeline_set_persistence(cbm_pipeline_t *p, bool enabled) {
    if (p) {
        p->persistence = enabled;
    }
}

void cbm_pipeline_set_publish_gate(cbm_pipeline_t *p, cbm_pipeline_publish_gate_fn gate,
                                   void *context) {
    if (p) {
        p->publish_gate = gate;
        p->publish_gate_ctx = gate ? context : NULL;
    }
}

void cbm_pipeline_set_doc_candidates_enabled(cbm_pipeline_t *p, bool enabled) {
    if (p) {
        p->doc_candidates_choice =
            enabled ? PIPELINE_DOC_CANDIDATES_ON : PIPELINE_DOC_CANDIDATES_OFF;
    }
}

/* Unset: the mode decides. p->mode is the effective mode -- a run promoted to
 * an existing index's fuller coverage scores candidates like that index. No
 * pipeline (a pass driven directly) keeps the pass's historic on. */
bool cbm_pipeline_doc_candidates_enabled(const cbm_pipeline_t *p) {
    if (!p) {
        return true;
    }
    if (p->doc_candidates_choice != PIPELINE_DOC_CANDIDATES_BY_MODE) {
        return p->doc_candidates_choice == PIPELINE_DOC_CANDIDATES_ON;
    }
    return p->mode == CBM_MODE_FULL;
}

void cbm_pipeline_set_resource_policy(cbm_pipeline_t *p,
                                      const cbm_index_resource_policy_t *policy) {
    if (p && policy) {
        p->resource_policy = *policy;
    }
}

void cbm_pipeline_get_resource_violation(const cbm_pipeline_t *p,
                                         cbm_index_resource_violation_t *violation) {
    if (violation) {
        *violation = p ? p->resource_violation : (cbm_index_resource_violation_t){0};
    }
}

const char *cbm_pipeline_export_error(const cbm_pipeline_t *p) {
    return p ? p->export_error : "";
}

void cbm_pipeline_set_background(cbm_pipeline_t *p, bool background) {
    if (p) {
        p->background = background;
    }
}

#ifdef CBM_ENABLE_TEST_SEAMS
void cbm_pipeline_set_storage_probe_for_testing(cbm_pipeline_t *p,
                                                cbm_pipeline_storage_probe_fn probe,
                                                void *context) {
    if (p) {
        p->storage_probe = probe;
        p->storage_probe_context = context;
    }
}
#endif

bool cbm_pipeline_set_project_name(cbm_pipeline_t *p, const char *name) {
    if (!p || !name || !name[0]) {
        return false;
    }

    char *normalized = cbm_project_name_from_path(name);
    if (!normalized) {
        return false;
    }
    if (!cbm_validate_project_name(normalized)) {
        free(normalized);
        return false;
    }

    free(p->project_name);
    p->project_name = normalized;
    free(p->branch_qn);
    p->branch_qn = cbm_git_context_branch_qn(p->project_name, &p->git_ctx);
    return true;
}

CBMHashTable *cbm_pipeline_indexed_files_new(const cbm_file_info_t *files, int file_count) {
    CBMHashTable *set = cbm_ht_create((uint32_t)((size_t)file_count * PAIR_LEN + CBM_SZ_64));
    for (int i = 0; set && i < file_count; i++) {
        cbm_ht_set(set, files[i].rel_path, (void *)&files[i]);
    }
    return set;
}

static bool pipeline_file_is_indexed(const void *userdata, const char *rel_path) {
    return userdata && cbm_ht_get((const CBMHashTable *)userdata, rel_path) != NULL;
}

CBMIncludeScope cbm_pipeline_include_scope(const cbm_pipeline_ctx_t *ctx) {
    CBMIncludeScope scope = {
        .root = ctx ? ctx->repo_path : NULL,
        .is_indexed = pipeline_file_is_indexed,
        .userdata = ctx ? ctx->indexed_files : NULL,
    };
    return scope;
}

void cbm_pipeline_set_lsp_surfaces(cbm_pipeline_t *p, cbm_lsp_surface_row_t *rows, int count) {
    if (!p) {
        cbm_store_free_lsp_surfaces(rows, count);
        return;
    }
    cbm_store_free_lsp_surfaces(p->surface_rows, p->surface_row_count);
    p->surface_rows = rows;
    p->surface_row_count = count;
}

enum {
    UNRESOLVED_KEY_OVERHEAD = 128,
    UNRESOLVED_INITIAL_ROWS = 64,
    UNRESOLVED_ROW_GROWTH = 2,
    UNRESOLVED_MAX_SITES = 1000,
    UNRESOLVED_MAX_JSON_BYTES = 128 * 1024,
    /* The header's names of the sites past a row's limit: a budget of their own. */
    UNRESOLVED_MAX_UNLISTED_NAME_BYTES = UNRESOLVED_MAX_JSON_BYTES,
    UNRESOLVED_SITE_OVERHEAD = 256,
    UNRESOLVED_TRUNCATION_RESERVE = 32,
    UNRESOLVED_JSON_ARRAY_BYTES = 2,
    UNRESOLVED_JSON_RAW_CHAR_BYTES = 1,
    UNRESOLVED_JSON_ESCAPE_BYTES = 2,
    UNRESOLVED_JSON_CONTROL_ESCAPE_BYTES = 6,
    UNRESOLVED_JSON_CONTROL_BOUNDARY = 0x20,
    UNRESOLVED_JSON_OVERSIZE = UNRESOLVED_MAX_JSON_BYTES + 1,
    UNRESOLVED_NO_CARRIER = -1,
    UNRESOLVED_AMBIGUOUS_CARRIER = -2
};

static char *unresolved_site_key(const char *caller, const char *leaf, uint32_t start, uint32_t end,
                                 CBMSourceOrigin origin) {
    size_t cn = strlen(caller);
    size_t ln = strlen(leaf);
    size_t cap = cn + ln + UNRESOLVED_KEY_OVERHEAD;
    char *key = cbm_alloc(CBM_MEM_CLASS_RESOLVE, cap);
    if (key) {
        (void)snprintf(key, cap, "%zu:%s|%zu:%s|%u:%u:%u", cn, caller, ln, leaf, start, end,
                       (unsigned)origin);
    }
    return key;
}

/* A site key formatted once into the caller's buffer when it fits, else
 * allocated (*heap, which the caller releases). The capture looks one up per
 * call of a file with a diagnostic; allocating and releasing each of those
 * keys was most of its cost. A key that is stored is copied from the buffer
 * (unresolved_keep_key), never formatted twice. */
enum { UNRESOLVED_PROBE_KEY = 512 };

static const char *unresolved_probe_key(char *buf, const char *caller, const char *leaf,
                                        uint32_t start, uint32_t end, CBMSourceOrigin origin,
                                        char **heap) {
    *heap = NULL;
    int n = snprintf(buf, UNRESOLVED_PROBE_KEY, "%zu:%s|%zu:%s|%u:%u:%u", strlen(caller), caller,
                     strlen(leaf), leaf, start, end, (unsigned)origin);
    if (n >= 0 && n < UNRESOLVED_PROBE_KEY) {
        return buf;
    }
    *heap = unresolved_site_key(caller, leaf, start, end, origin);
    return *heap;
}

/* A stored copy of a probed key: the heap one itself, or a copy of the buffer. */
static char *unresolved_keep_key(const char *probed, char **heap) {
    if (*heap) {
        char *kept = *heap;
        *heap = NULL;
        return kept;
    }
    return cbm_mem_strdup(CBM_MEM_CLASS_RESOLVE, probed);
}

/* The carrier of one unresolved site: the call of the file at that site
 * (span, origin, callee leaf). An open-addressing table compared field by
 * field, sized once per file from its unresolved sites: joining the file's
 * calls to it formats no key (it did, one snprintf per call of every file with
 * an unresolved site). `leaf` borrows the record's callee text. */
typedef struct {
    const char *leaf; /* NULL: an empty slot */
    uint32_t start;
    uint32_t end;
    uint32_t origin;
    int call_index;
} unresolved_carrier_t;

typedef struct {
    unresolved_carrier_t *slots;
    uint32_t cap; /* a power of two, at least twice the sites */
} unresolved_carriers_t;

/* The leaf is part of the hash: the sites of one macro expansion share a span. */
static uint32_t unresolved_site_hash(const char *leaf, uint32_t start, uint32_t end,
                                     uint32_t origin) {
    uint64_t h = 0xCBF29CE484222325ULL;
    for (const unsigned char *c = (const unsigned char *)leaf; *c; c++) {
        h = (h ^ *c) * 0x100000001B3ULL;
    }
    h ^= (uint64_t)start * 0x9E3779B97F4A7C15ULL;
    h ^= (uint64_t)end * 0xC2B2AE3D27D4EB4FULL;
    h ^= (uint64_t)origin * 0x165667B19E3779F9ULL;
    h ^= h >> 31;
    return (uint32_t)h;
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Thread_local uint64_t g_unresolved_carrier_probes;
uint64_t cbm_pipeline_test_unresolved_carrier_probes(void) {
    return g_unresolved_carrier_probes;
}
#define UNRESOLVED_CARRIER_PROBE() (g_unresolved_carrier_probes++)
#else
#define UNRESOLVED_CARRIER_PROBE() ((void)0)
#endif

/* The slot of (leaf, span, origin): its entry, or the empty slot it would take.
 * NULL for a site without a span (C and C++ sites, for example): only a call's
 * span can join it, so it has no carrier and takes no slot. */
static unresolved_carrier_t *unresolved_carrier_slot(const unresolved_carriers_t *t,
                                                     const char *leaf, uint32_t start, uint32_t end,
                                                     uint32_t origin) {
    if (!t->cap || end <= start) {
        return NULL;
    }
    uint32_t mask = t->cap - SKIP_ONE;
    for (uint32_t i = unresolved_site_hash(leaf, start, end, origin) & mask;;
         i = (i + SKIP_ONE) & mask) {
        UNRESOLVED_CARRIER_PROBE();
        unresolved_carrier_t *s = &t->slots[i];
        if (!s->leaf || (s->start == start && s->end == end && s->origin == origin &&
                         strcmp(s->leaf, leaf) == 0)) {
            return s;
        }
    }
}

/* The carrier of a site, or NULL when the site has none. */
static unresolved_carrier_t *unresolved_carrier_find(const unresolved_carriers_t *t,
                                                     const char *leaf, uint32_t start, uint32_t end,
                                                     uint32_t origin) {
    unresolved_carrier_t *s = unresolved_carrier_slot(t, leaf, start, end, origin);
    return s && s->leaf ? s : NULL;
}

typedef struct {
    cbm_unresolved_detail_t *detail; /* the row, in its stored form (store/coverage_detail.h) */
    unresolved_carriers_t carriers;
    CBMHashTable *seen;
    const CBMFileResult *result;
    const CBMCallEvidence *evidence;
    const CBMResolvedCall *selected[UNRESOLVED_MAX_SITES];
    int selected_count;
    /* The sites past the row's limit: not listed, but their callee leaves and
     * candidates still join the row's header (cbm_unresolved_detail_add_unlisted),
     * so a truncated row still names every function its file may call. */
    const CBMResolvedCall **unlisted;
    int unlisted_count;
    int unlisted_cap;
    size_t json_bytes;
    bool truncated;
    /* One of those sites has no name the header can hold. */
    bool names_unusable;
    /* That, or the names outgrew their budget: the row is collected again
     * without them (unresolved_collect_capped). */
    bool names_capped;
} unresolved_capture_t;

static void unresolved_key_free(const char *key, void *value, void *ctx) {
    (void)value;
    (void)ctx;
    cbm_free(CBM_MEM_CLASS_RESOLVE, (void *)key);
}

static void unresolved_seen_free(CBMHashTable *seen) {
    if (seen) {
        cbm_ht_foreach(seen, unresolved_key_free, NULL);
        cbm_ht_free(seen);
    }
}

static void unresolved_capture_free(unresolved_capture_t *capture) {
    cbm_free(CBM_MEM_CLASS_RESOLVE, capture->carriers.slots);
    unresolved_seen_free(capture->seen);
    cbm_free(CBM_MEM_CLASS_RESOLVE, capture->unlisted);
    cbm_unresolved_detail_free(capture->detail);
}

/* The leaf and candidate of a site the row does not list join its header,
 * unless the row is being collected without them. */
static bool unresolved_add_unlisted(unresolved_capture_t *capture, const char *leaf,
                                    const char *candidate) {
    if (!capture->names_capped && !cbm_unresolved_detail_can_name(leaf, candidate)) {
        capture->names_unusable = true;
    }
    return capture->names_capped || capture->names_unusable ||
           cbm_unresolved_detail_add_unlisted(capture->detail, leaf, candidate);
}

static bool unresolved_names_over_budget(const unresolved_capture_t *capture) {
    return cbm_unresolved_detail_unlisted_bytes(capture->detail) >
           UNRESOLVED_MAX_UNLISTED_NAME_BYTES;
}

static bool unresolved_note_unlisted(unresolved_capture_t *capture, const CBMResolvedCall *rc) {
    if (capture->unlisted_count == capture->unlisted_cap) {
        int cap = capture->unlisted_cap ? capture->unlisted_cap * UNRESOLVED_ROW_GROWTH
                                        : UNRESOLVED_INITIAL_ROWS;
        const CBMResolvedCall **grown =
            cbm_realloc(CBM_MEM_CLASS_RESOLVE, capture->unlisted, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        capture->unlisted = grown;
        capture->unlisted_cap = cap;
    }
    capture->unlisted[capture->unlisted_count++] = rc;
    return true;
}

/* A carrier entry for the site of `rc` (leaf, span, origin), so the call that
 * carries it, and its evidence, can be found. The table has room for every
 * site of the file (unresolved_carriers_init). */
static void unresolved_add_carrier(unresolved_capture_t *capture, const CBMResolvedCall *rc,
                                   const char *leaf) {
    unresolved_carrier_t *s =
        unresolved_carrier_slot(&capture->carriers, leaf, rc->site_start_byte, rc->site_end_byte,
                                (uint32_t)rc->source_origin);
    if (s && !s->leaf) {
        *s = (unresolved_carrier_t){leaf, rc->site_start_byte, rc->site_end_byte,
                                    (uint32_t)rc->source_origin, UNRESOLVED_NO_CARRIER};
    }
}

/* Room for `sites` carriers at no more than half load. */
static bool unresolved_carriers_init(unresolved_carriers_t *t, int sites) {
    uint32_t cap = CBM_SZ_16;
    while (cap < (uint32_t)sites * PAIR_LEN) {
        cap *= PAIR_LEN;
    }
    t->slots =
        (unresolved_carrier_t *)cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)cap * sizeof(*t->slots));
    t->cap = t->slots ? cap : 0;
    return t->slots != NULL;
}

static bool unresolved_call_is_missing(const CBMResolvedCall *rc) {
    return rc->kind == CBM_RESOLVED_INVOCATION && rc->strategy &&
           strcmp(rc->strategy, "lsp_unresolved") == 0 && rc->caller_qn && rc->callee_qn;
}

static int unresolved_missing_count(const CBMFileResult *result) {
    int n = 0;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        n += unresolved_call_is_missing(&result->resolved_calls.items[i]);
    }
    return n;
}

static size_t unresolved_json_char_bytes(unsigned char ch) {
    if (ch < UNRESOLVED_JSON_CONTROL_BOUNDARY) {
        return UNRESOLVED_JSON_CONTROL_ESCAPE_BYTES;
    }
    if (ch == '"' || ch == '\\') {
        return UNRESOLVED_JSON_ESCAPE_BYTES;
    }
    return UNRESOLVED_JSON_RAW_CHAR_BYTES;
}

/* Stop at the budget even for one enormous string. Reserve six bytes for each
 * escaped control character; quotes and backslashes use two bytes in JSON. */
static size_t unresolved_string_json_bytes(const char *text) {
    size_t bytes = 0;
    for (const unsigned char *p = (const unsigned char *)text; p && *p; p++) {
        size_t width = unresolved_json_char_bytes(*p);
        if (bytes > UNRESOLVED_MAX_JSON_BYTES - width) {
            return UNRESOLVED_JSON_OVERSIZE;
        }
        bytes += width;
    }
    return bytes;
}

static size_t unresolved_site_json_bytes(const CBMResolvedCall *rc, const char *caller,
                                         const char *leaf, const char *candidate) {
    const char *fields[] = {caller, leaf, rc->reason ? rc->reason : "unresolved", candidate};
    size_t bytes = UNRESOLVED_SITE_OVERHEAD;
    for (size_t i = 0; i < sizeof(fields) / sizeof(fields[0]); i++) {
        size_t field_bytes = unresolved_string_json_bytes(fields[i]);
        if (field_bytes > UNRESOLVED_MAX_JSON_BYTES - bytes) {
            return UNRESOLVED_JSON_OVERSIZE;
        }
        bytes += field_bytes;
    }
    return bytes;
}

/* The sites the row lists: the first ones that fit its bounds. Every later one
 * is noted as unlisted, and all of them get a carrier entry: the row cannot
 * hold every site of a file, but it names every leaf and candidate within a
 * budget of their own (a truncated row with only a marker made every inbound
 * trace of the project "unknown"; a test file walked whole is such a file). */
static bool unresolved_select_diagnostics(unresolved_capture_t *capture) {
    size_t selected_bytes = UNRESOLVED_JSON_ARRAY_BYTES + UNRESOLVED_TRUNCATION_RESERVE;
    const CBMFileResult *result = capture->result;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &result->resolved_calls.items[i];
        if (!unresolved_call_is_missing(rc)) {
            continue;
        }
        const char *leaf = cbm_lsp_bare_segment(rc->callee_qn);
        if (!capture->truncated) {
            size_t site_bytes = unresolved_site_json_bytes(rc, rc->caller_qn, leaf, NULL);
            if (capture->selected_count == UNRESOLVED_MAX_SITES ||
                site_bytes > UNRESOLVED_MAX_JSON_BYTES - selected_bytes) {
                capture->truncated = true;
            } else {
                selected_bytes += site_bytes;
                capture->selected[capture->selected_count++] = rc;
            }
        }
        if (capture->truncated && !unresolved_note_unlisted(capture, rc)) {
            return false;
        }
        unresolved_add_carrier(capture, rc, leaf);
    }
    return true;
}

static bool unresolved_build_carriers(unresolved_capture_t *capture) {
    if (!unresolved_select_diagnostics(capture)) {
        return false;
    }
    const CBMFileResult *result = capture->result;
    /* Caller names in the TS LSP walk can denote an outer factory. Join on
     * span, leaf and origin; the extractor owns the enclosing function name. */
    bool any = capture->selected_count > 0 || capture->unlisted_count > 0;
    for (int i = 0; i < result->calls.count && any; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!call->callee_name || call->site_end_byte <= call->site_start_byte) {
            continue;
        }
        const char *leaf = cbm_lsp_bare_segment(call->callee_name);
        if (unresolved_string_json_bytes(leaf) > UNRESOLVED_MAX_JSON_BYTES) {
            continue; /* No bounded diagnostic key can match this leaf. */
        }
        unresolved_carrier_t *carrier =
            unresolved_carrier_find(&capture->carriers, leaf, call->site_start_byte,
                                    call->site_end_byte, (uint32_t)call->source_origin);
        if (carrier) {
            /* An ambiguous occurrence must never erase a diagnostic. */
            carrier->call_index =
                carrier->call_index == UNRESOLVED_NO_CARRIER ? i : UNRESOLVED_AMBIGUOUS_CARRIER;
        }
    }
    return true;
}

static bool unresolved_append_site(unresolved_capture_t *capture, const CBMResolvedCall *rc,
                                   const CBMCall *call, const CBMCallEvidence *evidence,
                                   const char *caller, const char *leaf) {
    const char *candidate = evidence ? evidence->candidate_qn : NULL;
    size_t site_bytes = unresolved_site_json_bytes(rc, caller, leaf, candidate);
    if (site_bytes > UNRESOLVED_MAX_JSON_BYTES - capture->json_bytes) {
        capture->truncated = true;
        return unresolved_add_unlisted(capture, leaf, candidate);
    }
    capture->json_bytes += site_bytes;
    return cbm_unresolved_detail_add_site(
        capture->detail, caller, leaf, rc->site_start_byte, rc->site_end_byte,
        (uint32_t)rc->source_origin, rc->reason ? rc->reason : "unresolved",
        call && call->start_line > 0 ? call->start_line : 0, candidate);
}

static bool unresolved_collect_site(unresolved_capture_t *capture, const CBMResolvedCall *rc) {
    const char *leaf = cbm_lsp_bare_segment(rc->callee_qn);
    char probe[UNRESOLVED_PROBE_KEY];
    char *probe_heap = NULL;
    const unresolved_carrier_t *carrier =
        unresolved_carrier_find(&capture->carriers, leaf, rc->site_start_byte, rc->site_end_byte,
                                (uint32_t)rc->source_origin);
    int call_index = carrier ? carrier->call_index : UNRESOLVED_NO_CARRIER;
    const CBMCall *call = call_index >= 0 ? &capture->result->calls.items[call_index] : NULL;
    const CBMCallEvidence *evidence =
        call_index >= 0 && capture->evidence ? &capture->evidence[call_index] : NULL;
    /* Suppress only this exact occurrence's real CALLS edge, including dedup.
     * HTTP/ASYNC/CONFIGURES/SPAWNS and a candidate alone never suppress it. */
    if (evidence && evidence->calls_emitted) {
        return true;
    }
    const char *caller = call && call->enclosing_func_qn ? call->enclosing_func_qn : rc->caller_qn;
    /* Bound both the retained dedup key and copied JSON strings. */
    const char *candidate = evidence ? evidence->candidate_qn : NULL;
    size_t site_bytes = unresolved_site_json_bytes(rc, caller, leaf, candidate);
    if (site_bytes > UNRESOLVED_MAX_JSON_BYTES - capture->json_bytes) {
        capture->truncated = true;
        return unresolved_add_unlisted(capture, leaf, candidate);
    }
    const char *probed = unresolved_probe_key(probe, caller, leaf, rc->site_start_byte,
                                              rc->site_end_byte, rc->source_origin, &probe_heap);
    if (!probed) {
        return false;
    }
    if (cbm_ht_has(capture->seen, probed)) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, probe_heap);
        return true;
    }
    char *key = unresolved_keep_key(probed, &probe_heap);
    if (!key) {
        return false;
    }
    cbm_ht_set(capture->seen, key, key);
    if (!cbm_ht_has(capture->seen, key)) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, key);
        return false;
    }
    return unresolved_append_site(capture, rc, call, evidence, caller, leaf);
}

/* An unlisted site's leaf and candidate, unless its call has a CALLS edge (a
 * listed site would be dropped for that too). */
static bool unresolved_collect_unlisted(unresolved_capture_t *capture, const CBMResolvedCall *rc) {
    const char *leaf = cbm_lsp_bare_segment(rc->callee_qn);
    const unresolved_carrier_t *carrier =
        unresolved_carrier_find(&capture->carriers, leaf, rc->site_start_byte, rc->site_end_byte,
                                (uint32_t)rc->source_origin);
    int call_index = carrier ? carrier->call_index : UNRESOLVED_NO_CARRIER;
    const CBMCallEvidence *evidence =
        call_index >= 0 && capture->evidence ? &capture->evidence[call_index] : NULL;
    if (evidence && evidence->calls_emitted) {
        return true;
    }
    return unresolved_add_unlisted(capture, leaf, evidence ? evidence->candidate_qn : NULL);
}

static bool unresolved_collect_sites(unresolved_capture_t *capture);

/* The names of a file's dropped sites cannot stand for them: they outgrew their
 * budget (a generated file calling thousands of distinct unresolved functions,
 * say), or a site has none the header can hold. The row is collected again as
 * an older build wrote it, the listed sites and the marker without those names
 * and without "all", so the candidate side table keeps the empty "may be any"
 * candidate for this file. */
static bool unresolved_collect_capped(unresolved_capture_t *capture) {
    cbm_unresolved_detail_free(capture->detail);
    unresolved_seen_free(capture->seen);
    capture->detail = cbm_unresolved_detail_new(CBM_MEM_CLASS_RESOLVE);
    capture->seen = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0);
    capture->json_bytes = UNRESOLVED_JSON_ARRAY_BYTES + UNRESOLVED_TRUNCATION_RESERVE;
    capture->names_capped = true;
    return capture->detail && capture->seen && unresolved_collect_sites(capture);
}

static bool unresolved_collect_sites(unresolved_capture_t *capture) {
    for (int i = 0; i < capture->selected_count; i++) {
        if (!unresolved_collect_site(capture, capture->selected[i])) {
            return false;
        }
    }
    if (!capture->truncated) {
        return true;
    }
    for (int i = 0; !capture->names_capped && !capture->names_unusable &&
                    i < capture->unlisted_count && !unresolved_names_over_budget(capture);
         i++) {
        if (!unresolved_collect_unlisted(capture, capture->unlisted[i])) {
            return false;
        }
    }
    if (!capture->names_capped &&
        (capture->names_unusable || unresolved_names_over_budget(capture))) {
        return unresolved_collect_capped(capture);
    }
    return cbm_unresolved_detail_add_truncated(capture->detail) &&
           (capture->names_capped || cbm_unresolved_detail_mark_complete(capture->detail));
}

/* Caller holds unresolved_mutex. Ownership transfers only on success. */
static bool unresolved_append_row(cbm_pipeline_t *p, const char *path, const char *detail) {
    if (!detail || !path || p->unresolved_capture_failed) {
        return false;
    }
    if (p->unresolved_count == p->unresolved_capacity) {
        int capacity = p->unresolved_capacity ? p->unresolved_capacity * UNRESOLVED_ROW_GROWTH
                                              : UNRESOLVED_INITIAL_ROWS;
        cbm_coverage_row_t *rows = cbm_realloc(CBM_MEM_CLASS_RESOLVE, p->unresolved_rows,
                                               (size_t)capacity * sizeof(*rows));
        if (!rows) {
            return false;
        }
        p->unresolved_rows = rows;
        p->unresolved_capacity = capacity;
    }
    p->unresolved_rows[p->unresolved_count++] =
        (cbm_coverage_row_t){.rel_path = path, .kind = "unresolved_calls", .detail = detail};
    return true;
}

void cbm_pipeline_note_shared_member_calls(CBMFileResult *result, const CBMCallEvidence *evidence) {
    for (int i = 0; result && evidence && i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!evidence[i].shared_member || evidence[i].calls_emitted || !call->enclosing_func_qn) {
            continue;
        }
        CBMResolvedCall row = {.caller_qn = call->enclosing_func_qn,
                               .callee_qn = call->callee_name,
                               .strategy = "lsp_unresolved",
                               .reason = "shared_object_member",
                               .kind = CBM_RESOLVED_INVOCATION,
                               .site_start_byte = call->site_start_byte,
                               .site_end_byte = call->site_end_byte};
        cbm_resolvedcall_push(&result->resolved_calls, &result->arena, row);
    }
}

void cbm_pipeline_record_unresolved_calls(cbm_pipeline_t *p, const char *rel_path,
                                          const CBMFileResult *result,
                                          const CBMCallEvidence *evidence) {
    if (!p || !rel_path || !result || p->unresolved_capture_failed) {
        return;
    }
    int missing = unresolved_missing_count(result);
    if (missing == 0) {
        return;
    }
    unresolved_capture_t capture = {.detail = cbm_unresolved_detail_new(CBM_MEM_CLASS_RESOLVE),
                                    .seen = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0),
                                    .result = result,
                                    .evidence = evidence,
                                    .json_bytes = UNRESOLVED_JSON_ARRAY_BYTES +
                                                  UNRESOLVED_TRUNCATION_RESERVE};
    bool ok =
        capture.detail && capture.seen && unresolved_carriers_init(&capture.carriers, missing);
    ok = ok && unresolved_build_carriers(&capture) && unresolved_collect_sites(&capture);
    if (ok && cbm_unresolved_detail_count(capture.detail) > 0) {
        bool escaped = false;
        char *detail = cbm_unresolved_detail_write(capture.detail, NULL, &escaped);
        char *path = cbm_mem_strdup(CBM_MEM_CLASS_RESOLVE, rel_path);
        /* The limit is on the documented text, the one readers are shown. The
         * estimate bounds it (keys and numbers fit the per-site overhead,
         * strings are counted with their escapes) unless a string that is not
         * valid UTF-8 made the writer escape every non-ASCII character: only
         * then is the text rebuilt to measure it. */
        ok = detail != NULL;
        if (ok && escaped) {
            size_t documented_len = 0;
            char *documented =
                cbm_unresolved_detail_text(detail, CBM_MEM_CLASS_RESOLVE, &documented_len);
            ok = documented && documented_len <= UNRESOLVED_MAX_JSON_BYTES;
            cbm_free(CBM_MEM_CLASS_RESOLVE, documented);
        }
        if (ok) {
            cbm_mutex_lock(&p->unresolved_mutex);
            ok = unresolved_append_row(p, path, detail);
            cbm_mutex_unlock(&p->unresolved_mutex);
        }
        if (!ok) {
            cbm_free(CBM_MEM_CLASS_RESOLVE, detail);
            cbm_free(CBM_MEM_CLASS_RESOLVE, path);
        }
    }
    if (!ok) {
        p->unresolved_capture_failed = true;
    }
    unresolved_capture_free(&capture);
}

void cbm_pipeline_mark_unresolved_capture_failed(cbm_pipeline_t *p) {
    if (p)
        p->unresolved_capture_failed = true;
}

void cbm_pipeline_get_unresolved_calls(cbm_pipeline_t *p, cbm_coverage_row_t **rows, int *count,
                                       bool *complete) {
    if (rows)
        *rows = p ? p->unresolved_rows : NULL;
    if (count)
        *count = p ? p->unresolved_count : 0;
    if (complete)
        *complete = p && !p->unresolved_capture_failed;
}

void cbm_pipeline_set_doc_candidates(cbm_pipeline_t *p, cbm_doc_candidate_t *rows, int count) {
    if (!p) {
        cbm_store_doc_candidates_free(rows, count);
        return;
    }
    cbm_store_doc_candidates_free(p->doc_candidates, p->doc_candidate_count);
    p->doc_candidates = rows;
    p->doc_candidate_count = rows ? count : 0;
}

const cbm_doc_candidate_t *cbm_pipeline_doc_candidates(const cbm_pipeline_t *p, int *count) {
    if (count) {
        *count = p ? p->doc_candidate_count : 0;
    }
    return p ? p->doc_candidates : NULL;
}

static void pipeline_release_test_config(cbm_pipeline_t *p) {
    if (!p) {
        return;
    }
    if (p->userconfig && cbm_get_user_lang_config() == p->userconfig) {
        cbm_set_user_lang_config(NULL);
    }
    cbm_test_declarations_free(p->test_declarations);
    p->test_declarations = NULL;
    cbm_userconfig_free(p->userconfig);
    p->userconfig = NULL;
}

void cbm_pipeline_set_doc_link_rows(cbm_pipeline_t *p, cbm_doc_link_row_t *rows, int count,
                                    bool failed) {
    if (!p) {
        cbm_doclinks_free_rows(rows, count);
        return;
    }
    cbm_doclinks_free_rows(p->doc_link_rows, p->doc_link_row_count);
    p->doc_link_rows = rows;
    p->doc_link_row_count = count;
    p->doc_links_failed = failed;
    p->doc_links_ran = true;
}

void cbm_pipeline_take_doc_link_rows(cbm_pipeline_t *p, cbm_doc_link_row_t **rows, int *count,
                                     bool *failed, bool *ran) {
    *rows = p ? p->doc_link_rows : NULL;
    *count = p ? p->doc_link_row_count : 0;
    *failed = p ? p->doc_links_failed : true;
    *ran = p ? p->doc_links_ran : false;
    if (p) {
        p->doc_link_rows = NULL;
        p->doc_link_row_count = 0;
        p->doc_links_failed = false;
        p->doc_links_ran = false;
    }
}

/* Forget a previous run's doc-link rows (a pipeline object can run twice). */
static void pipeline_reset_doc_links(cbm_pipeline_t *p) {
    cbm_doclinks_free_rows(p->doc_link_rows, p->doc_link_row_count);
    p->doc_link_rows = NULL;
    p->doc_link_row_count = 0;
    p->doc_links_failed = false;
    p->doc_links_ran = false;
}

void cbm_pipeline_free(cbm_pipeline_t *p) {
    if (!p) {
        return;
    }
    free(p->repo_path);
    free(p->db_path);
    free(p->project_name);
    cbm_discover_free_excluded(p->excluded_dirs, p->excluded_count);
    p->excluded_dirs = NULL;
    p->excluded_count = 0;
    cbm_discover_free_ignored(p->ignored_files, p->ignored_count);
    p->ignored_files = NULL;
    p->ignored_count = 0;
    p->ignored_total = 0;
    for (int i = 0; i < p->file_errors_count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, p->file_errors[i].path);
        cbm_free(CBM_MEM_CLASS_OTHER, p->file_errors[i].reason);
        cbm_free(CBM_MEM_CLASS_OTHER, p->file_errors[i].phase);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, p->file_errors);
    p->file_errors = NULL;
    p->file_errors_count = 0;
    p->file_errors_cap = 0;
    free(p->branch_qn);
    cbm_store_free_lsp_surfaces(p->surface_rows, p->surface_row_count);
    p->surface_rows = NULL;
    p->surface_row_count = 0;
    for (int i = 0; i < p->unresolved_count; i++) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, (char *)p->unresolved_rows[i].rel_path);
        cbm_free(CBM_MEM_CLASS_RESOLVE, (char *)p->unresolved_rows[i].detail);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, p->unresolved_rows);
    cbm_mutex_destroy(&p->unresolved_mutex);

    pipeline_reset_doc_links(p);
    cbm_store_doc_candidates_free(p->doc_candidates, p->doc_candidate_count);
    p->doc_candidates = NULL;
    p->doc_candidate_count = 0;
    cbm_git_context_free(&p->git_ctx);
    /* gbuf, store, registry freed during/after run */
    /* Defensive owner cleanup; normal runs release after publication. */
    pipeline_release_test_config(p);
    free(p);
}

void cbm_pipeline_cancel(cbm_pipeline_t *p) {
    if (p && p->cancelled) {
        atomic_store(p->cancelled, 1);
    }
}

void cbm_pipeline_bind_cancel_flag(cbm_pipeline_t *p, atomic_int *cancelled) {
    if (p && cancelled) {
        p->cancelled = cancelled;
    }
}

void cbm_pipeline_set_before_publish_hook_for_tests(
    cbm_pipeline_t *p, void (*hook)(cbm_pipeline_t *, const char *, void *), void *ctx) {
    if (p) {
        p->before_publish_hook = hook;
        p->before_publish_hook_ctx = ctx;
    }
}

void cbm_pipeline_set_before_dump_hook_for_tests(cbm_pipeline_t *p,
                                                 void (*hook)(const cbm_gbuf_t *, void *),
                                                 void *ctx) {
    if (p) {
        p->before_dump_hook = hook;
        p->before_dump_hook_ctx = ctx;
    }
}

static CBM_TLS void (*g_id_sync_hook)(cbm_gbuf_t *, void *);
static CBM_TLS void *g_id_sync_hook_ctx;

void cbm_pipeline_set_id_sync_hook_for_tests(void (*hook)(cbm_gbuf_t *, void *), void *ctx) {
    g_id_sync_hook = hook;
    g_id_sync_hook_ctx = ctx;
}

void cbm_pipeline_sync_next_id(cbm_gbuf_t *gb, _Atomic int64_t *shared_ids) {
    if (g_id_sync_hook) {
        g_id_sync_hook(gb, g_id_sync_hook_ctx);
    }
    /* Raise only: lowering it to the shared value handed the merged edges'
     * ids out a second time. */
    cbm_gbuf_raise_next_id(gb, atomic_load(shared_ids));
}

void cbm_pipeline_set_rename_hook_for_tests(cbm_pipeline_t *p,
                                            int (*hook)(const char *, const char *, void *),
                                            void *ctx) {
    if (p) {
        p->rename_hook = hook;
        p->rename_hook_ctx = ctx;
    }
}

const char *cbm_pipeline_project_name(const cbm_pipeline_t *p) {
    return p ? p->project_name : NULL;
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
void cbm_pipeline_test_set_fault_mask(cbm_pipeline_t *p, unsigned mask) {
    if (p) {
        p->test_fault_mask = mask;
    }
}
unsigned cbm_pipeline_test_fault_mask(const cbm_pipeline_t *p) {
    return p ? p->test_fault_mask : 0;
}
#endif

const cbm_test_declarations_t *cbm_pipeline_test_declarations(const cbm_pipeline_t *p) {
    return p ? p->test_declarations : NULL;
}

bool cbm_pipeline_project_source_matches(const cbm_pipeline_t *p, const cbm_userconfig_t *fresh) {
    const char *current = NULL;
    size_t current_len = 0;
    cbm_userconfig_source_state_t current_state =
        cbm_userconfig_project_source(fresh, &current, &current_len);
    if (!p || current_state == CBM_USERCONFIG_SOURCE_ERROR) {
        return false;
    }
    if (!p->userconfig) {
        return true; /* standalone manifest inspection, no active run */
    }
    const char *original = NULL;
    size_t original_len = 0;
    cbm_userconfig_source_state_t original_state =
        cbm_userconfig_project_source(p->userconfig, &original, &original_len);
    return original_state != CBM_USERCONFIG_SOURCE_ERROR && original_state == current_state &&
           original_len == current_len &&
           (original_len == 0 || memcmp(original, current, original_len) == 0);
}

static bool pipeline_load_test_config(cbm_pipeline_t *p) {
    p->userconfig = cbm_userconfig_load_with_source(p->repo_path);
    const char *bytes = NULL;
    size_t len = 0;
    cbm_userconfig_source_state_t state =
        cbm_userconfig_project_source(p->userconfig, &bytes, &len);
    if (state == CBM_USERCONFIG_SOURCE_ERROR) {
        return false;
    }
    p->test_declarations =
        cbm_test_declarations_parse(bytes, len, state == CBM_USERCONFIG_SOURCE_ABSENT);
    if (!p->test_declarations) {
        return false;
    }
    /* Validate even for an empty repository: unsupported consumed requests
     * cannot disappear merely because discovery finds no source files. */
    CBMFileResult validation = {0};
    cbm_arena_init(&validation.arena);
    bool valid = cbm_test_declarations_validate(&validation, p->test_declarations);
    cbm_arena_destroy(&validation.arena);
    return valid;
}

const char *cbm_pipeline_repo_path(const cbm_pipeline_t *p) {
    return p ? p->repo_path : NULL;
}

const cbm_index_resource_policy_t *cbm_pipeline_resource_policy(const cbm_pipeline_t *p) {
    return p && cbm_index_policy_discovery_enabled(&p->resource_policy) ? &p->resource_policy
                                                                        : NULL;
}

cbm_index_resource_violation_t *cbm_pipeline_resource_violation(cbm_pipeline_t *p) {
    return p ? &p->resource_violation : NULL;
}

const char *cbm_pipeline_indexed_checkout_sha(const cbm_pipeline_t *p) {
    return p ? p->git_ctx.head_sha : NULL;
}

const char *cbm_pipeline_branch_git_qn(const cbm_pipeline_t *p) {
    return p ? p->branch_qn : NULL;
}

const char *cbm_pipeline_branch_git_name(const cbm_pipeline_t *p) {
    return p && p->git_ctx.branch ? p->git_ctx.branch : "working-tree";
}

int cbm_pipeline_branch_git_props_json(const cbm_pipeline_t *p, char *buf, int buf_size) {
    return (p && buf) ? cbm_git_context_props_json(&p->git_ctx, buf, buf_size) : 0;
}

int cbm_pipeline_upsert_branch_git_node(cbm_pipeline_t *p, cbm_gbuf_t *gbuf) {
    if (!p || !gbuf || !p->branch_qn) {
        return 0;
    }
    char branch_props[CBM_SZ_2K];
    if (cbm_git_context_props_json(&p->git_ctx, branch_props, sizeof(branch_props)) <= 0) {
        return 0;
    }
    return cbm_gbuf_upsert_node(gbuf, "Branch", cbm_pipeline_branch_git_name(p), p->branch_qn, NULL,
                                0, 0, branch_props) > 0
               ? 1
               : 0;
}

atomic_int *cbm_pipeline_cancelled_ptr(cbm_pipeline_t *p) {
    return p ? p->cancelled : NULL;
}

int cbm_pipeline_get_mode(const cbm_pipeline_t *p) {
    return p ? (int)p->mode : 0;
}

void cbm_pipeline_get_excluded(const cbm_pipeline_t *p, char ***out, int *count) {
    if (out) {
        *out = p ? p->excluded_dirs : NULL;
    }
    if (count) {
        *count = p ? p->excluded_count : 0;
    }
}

/* NULL-safe heap strdup (avoids a strdup dependency + guards NULL inputs). */
static char *fe_strdup(const char *s) {
    if (!s) {
        return NULL;
    }
    size_t n = strlen(s) + 1;
    char *d = (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, n);
    if (d) {
        memcpy(d, s, n);
    }
    return d;
}

/* Private indices select only the frozen recorder's allocation boundaries. */
enum { FROZEN_DIAG_GROW, FROZEN_DIAG_PATH, FROZEN_DIAG_REASON, FROZEN_DIAG_PHASE };

static bool frozen_diag_fail_allocation(cbm_pipeline_t *p, unsigned allocation) {
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    static const cbm_pipeline_frozen_diag_fault_t faults[] = {
        CBM_PIPELINE_FROZEN_DIAG_FAULT_GROW, CBM_PIPELINE_FROZEN_DIAG_FAULT_PATH,
        CBM_PIPELINE_FROZEN_DIAG_FAULT_REASON, CBM_PIPELINE_FROZEN_DIAG_FAULT_PHASE};
    if (p->frozen->diagnostic_fault == faults[allocation]) {
        p->frozen->diagnostic_fault = CBM_PIPELINE_FROZEN_DIAG_FAULT_NONE;
        return true;
    }
#else
    (void)p;
    (void)allocation;
#endif
    return false;
}

static void frozen_diag_incomplete(cbm_pipeline_t *p, bool oom) {
    p->frozen->diagnostic_flags |= CBM_PIPELINE_FROZEN_DIAGNOSTIC_INCOMPLETE;
    if (oom)
        p->frozen->diagnostic_flags |= CBM_PIPELINE_FROZEN_DIAGNOSTIC_OOM;
}

static bool frozen_diag_reserve(cbm_pipeline_t *p) {
    if (p->file_errors_count < 0 || p->file_errors_cap < 0 ||
        p->file_errors_count > p->file_errors_cap) {
        frozen_diag_incomplete(p, false);
        return false;
    }
    if (p->file_errors_count < p->file_errors_cap)
        return true;
    if (p->file_errors_cap > INT_MAX / 2) {
        frozen_diag_incomplete(p, false);
        return false;
    }
    int capacity = p->file_errors_cap ? p->file_errors_cap * 2 : 16;
    if ((size_t)capacity > SIZE_MAX / sizeof(*p->file_errors)) {
        frozen_diag_incomplete(p, false);
        return false;
    }
    cbm_file_error_t *grown = frozen_diag_fail_allocation(p, FROZEN_DIAG_GROW)
                                  ? NULL
                                  : cbm_realloc(CBM_MEM_CLASS_OTHER, p->file_errors,
                                                (size_t)capacity * sizeof(*p->file_errors));
    if (!grown) {
        frozen_diag_incomplete(p, true);
        return false;
    }
    p->file_errors = grown;
    p->file_errors_cap = capacity;
    return true;
}

static char *frozen_diag_copy(cbm_pipeline_t *p, const char *source, unsigned allocation) {
    size_t length = strlen(source);
    if (length == SIZE_MAX) {
        frozen_diag_incomplete(p, false);
        return NULL;
    }
    char *copy = frozen_diag_fail_allocation(p, allocation)
                     ? NULL
                     : cbm_alloc(CBM_MEM_CLASS_OTHER, length + 1);
    if (!copy) {
        frozen_diag_incomplete(p, true);
        return NULL;
    }
    memcpy(copy, source, length + 1);
    return copy;
}

static void frozen_add_file_error(cbm_pipeline_t *p, const char *path, const char *reason,
                                  const char *phase) {
    /* A partial parse is a parse gap the selection handles per file (user
     * decision 2026-10-04); every other file diagnostic refuses the candidate. */
    bool parse_gap = phase && strcmp(phase, "parse_partial") == 0;
    /* A file indexed without configured test roles is not refused either
     * (user decision 2026-10-04): the selection reads tests by its own model. */
    bool test_gap = phase && strcmp(phase, "test_declarations") == 0;
    p->frozen->diagnostic_flags |= parse_gap  ? CBM_PIPELINE_FROZEN_PARSE_GAP
                                   : test_gap ? CBM_PIPELINE_FROZEN_TEST_DECLARATION_GAP
                                              : CBM_PIPELINE_FROZEN_FILE_DIAGNOSTIC;
    if (!path || !reason || !phase) {
        frozen_diag_incomplete(p, false);
        return;
    }
    if (!frozen_diag_reserve(p))
        return;
    cbm_file_error_t row = {0};
    char **copies[] = {&row.path, &row.reason, &row.phase};
    const char *sources[] = {path, reason, phase};
    for (unsigned i = 0; i < 3; i++) {
        *copies[i] = frozen_diag_copy(p, sources[i], FROZEN_DIAG_PATH + i);
        if (!*copies[i]) {
            cbm_free(CBM_MEM_CLASS_OTHER, row.path);
            cbm_free(CBM_MEM_CLASS_OTHER, row.reason);
            cbm_free(CBM_MEM_CLASS_OTHER, row.phase);
            return;
        }
    }
    p->file_errors[p->file_errors_count++] = row;
}

void cbm_pipeline_add_file_error(cbm_pipeline_t *p, const char *path, const char *reason,
                                 const char *phase) {
    if (!p) {
        return;
    }
    if (p->frozen) {
        frozen_add_file_error(p, path, reason, phase);
        return;
    }
    if (p->file_errors_count >= p->file_errors_cap) {
        int ncap = p->file_errors_cap ? p->file_errors_cap * 2 : 16;
        cbm_file_error_t *grown = (cbm_file_error_t *)cbm_realloc(
            CBM_MEM_CLASS_OTHER, p->file_errors, (size_t)ncap * sizeof(*grown));
        if (!grown) {
            /* Never abort indexing just to record a skip — drop this record. */
            return;
        }
        p->file_errors = grown;
        p->file_errors_cap = ncap;
    }
    cbm_file_error_t *e = &p->file_errors[p->file_errors_count];
    e->path = fe_strdup(path);
    e->reason = fe_strdup(reason);
    e->phase = fe_strdup(phase);
    p->file_errors_count++;
    bool failed = phase && (!strcmp(phase, "read") || !strcmp(phase, "extract"));
    cbm_log(failed ? CBM_LOG_ERROR : CBM_LOG_WARN,
            failed ? "index.file.failed" : "index.file.diagnostic", "project", p->project_name,
            "path", path ? path : "", "phase", phase ? phase : "", "reason", reason ? reason : "",
            NULL);
}

void cbm_pipeline_get_file_errors(const cbm_pipeline_t *p, cbm_file_error_t **out, int *count) {
    if (out) {
        *out = p ? p->file_errors : NULL;
    }
    if (count) {
        *count = p ? p->file_errors_count : 0;
    }
}

void cbm_pipeline_get_ignored(const cbm_pipeline_t *p, cbm_ignored_file_t **out, int *count,
                              int *total) {
    if (out) {
        *out = p ? p->ignored_files : NULL;
    }
    if (count) {
        *count = p ? p->ignored_count : 0;
    }
    if (total) {
        *total = p ? p->ignored_total : 0;
    }
}

void cbm_pipeline_get_committed_counts(const cbm_pipeline_t *p, int *nodes, int *edges) {
    if (nodes) {
        *nodes = p ? p->committed_nodes : -1;
    }
    if (edges) {
        *edges = p ? p->committed_edges : -1;
    }
}

void cbm_pipeline_set_committed_counts(cbm_pipeline_t *p, int nodes, int edges) {
    if (p) {
        p->committed_nodes = nodes;
        p->committed_edges = edges;
    }
}

/* Two workers is the smallest width that takes the parallel route. */
enum { PL_PARALLEL_MIN_WORKERS = 2 };

/* Background refreshes leave CPU headroom, but never drop below two workers
 * while the foreground width is two or more. WHY: one worker sends the indexer
 * down the sequential route, which still builds a different graph than the
 * parallel route (fewer Route and HANDLES edges, churned CALLS). Until the two
 * routes agree, an automatic refresh must not change the graph only because
 * the host has two or fewer performance cores. */
int cbm_pipeline_background_worker_width(int foreground, int headroom) {
    if (foreground >= PL_PARALLEL_MIN_WORKERS && headroom < PL_PARALLEL_MIN_WORKERS) {
        return PL_PARALLEL_MIN_WORKERS;
    }
    return headroom;
}

/* Effective worker count. The crash supervisor re-runs its worker single-
 * threaded (CBM_INDEX_SINGLE_THREAD=1) so a per-file marker can pin the EXACT
 * crasher; a parallel re-run would race the marker. Honour that override
 * everywhere the worker count drives the parallel/sequential decision, so the
 * whole extraction phase collapses to the deterministic sequential path. */
int cbm_pipeline_worker_count(const cbm_pipeline_t *p) {
    const char *st = getenv("CBM_INDEX_SINGLE_THREAD");
    int workers;
    if (st && st[0] == '1') {
        workers = 1;
    } else if (p && p->background) {
        workers = cbm_pipeline_background_worker_width(cbm_default_worker_count(true),
                                                       cbm_default_worker_count(false));
    } else {
        workers = cbm_default_worker_count(true);
    }
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    atomic_store(&g_last_worker_count, workers);
#endif
    return workers;
}

/* Resolve the DB path for this pipeline. Caller must free(). */
static char *resolve_db_path(const cbm_pipeline_t *p) {
    if (!p) {
        return NULL;
    }
    if (p->db_path) {
        return strdup(p->db_path);
    }

    const char *cache_dir = cbm_resolve_cache_dir();
    cache_dir = cache_dir ? cache_dir : cbm_shared_tmpdir();
    if (!cache_dir || !p->project_name) {
        return NULL;
    }
    size_t cache_len = strlen(cache_dir);
    size_t project_len = strlen(p->project_name);
    if (project_len > SIZE_MAX - cache_len) {
        return NULL;
    }
    size_t stem_len = cache_len + project_len;
    if (stem_len > SIZE_MAX - sizeof("/.db")) {
        return NULL;
    }
    size_t path_size = stem_len + sizeof("/.db");
    char *path = malloc(path_size);
    if (!path) {
        return NULL;
    }
    int n = snprintf(path, path_size, "%s/%s.db", cache_dir, p->project_name);
    if (n < 0 || (size_t)n >= path_size) {
        free(path);
        return NULL;
    }
    return path;
}

static int check_cancel(const cbm_pipeline_t *p) {
    if (p->frozen && p->frozen->external_cancelled && atomic_load(p->frozen->external_cancelled))
        atomic_store(p->cancelled, 1);
    return atomic_load(p->cancelled) ? CBM_NOT_FOUND : 0;
}

/* ── Hash table cleanup callback ─────────────────────────────────── */

static void free_seen_dir_key(const char *key, void *val, void *ud) {
    (void)val;
    (void)ud;
    free((void *)key);
}

/* ── Pass 1: Structure ──────────────────────────────────────────── */

/* True for languages whose module QN is the CONTAINING DIRECTORY (Java/Go
 * package). MUST match cbm_lang_module_is_dir() (internal/cbm/helpers.c). */
static bool stem_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

/* Each file's Module QN, computed as extraction computes it. */
void cbm_stem_marks_init(cbm_stem_marks_t *m, const char *project, const cbm_file_info_t *files,
                         int file_count) {
    cbm_arena_init(&m->arena);
    m->module_qns = cbm_ht_create(CBM_SZ_256);
    m->dir_module_qns = cbm_ht_create(CBM_SZ_64);
    m->script_qns = cbm_ht_create(CBM_SZ_64);
    for (int i = 0; i < file_count; i++) {
        if (!files[i].rel_path) {
            continue;
        }
        char *qn =
            cbm_fqn_module_source_lang(&m->arena, project, files[i].rel_path, files[i].language);
        if (qn) {
            cbm_ht_set(stem_module_is_dir(files[i].language) ? m->dir_module_qns : m->module_qns,
                       qn, qn);
            if (cbm_stem_is_script(files[i].language)) {
                cbm_ht_set(m->script_qns, qn, qn);
            }
        }
    }
}

void cbm_stem_marks_free(cbm_stem_marks_t *m) {
    cbm_ht_free(m->module_qns);
    cbm_ht_free(m->dir_module_qns);
    cbm_ht_free(m->script_qns);
    cbm_arena_destroy(&m->arena);
}

/* The extension names the yielding Module's file ("sh" for genproto.sh);
 * "file" when there is none. */
static const char *stem_mark_suffix(const char *rel_path) {
    const char *base = strrchr(rel_path, '/');
    base = base ? base + SKIP_ONE : rel_path;
    const char *dot = strrchr(base, '.');
    return dot && dot != base && dot[SKIP_ONE] ? dot + SKIP_ONE : "file";
}

const char *cbm_stem_marks_module_qn(const cbm_stem_marks_t *m, const char *qn,
                                     const char *rel_path, CBMLanguage lang, char *buf,
                                     size_t buf_size) {
    if (!m || !qn || !rel_path || stem_module_is_dir(lang)) {
        return qn;
    }
    if (!cbm_ht_has(m->dir_module_qns, qn) &&
        !(cbm_stem_is_style(lang) && cbm_ht_has(m->script_qns, qn))) {
        return qn;
    }
    int n = snprintf(buf, buf_size, "%s#%s", qn, stem_mark_suffix(rel_path));
    return n > 0 && (size_t)n < buf_size ? buf : qn;
}

const char *cbm_stem_marks_folder_qn(const cbm_stem_marks_t *m, const char *project,
                                     const char *rel_dir, char *buf, size_t buf_size) {
    char *qn = cbm_pipeline_fqn_folder(project, rel_dir);
    bool mark = qn && m && cbm_ht_get(m->module_qns, qn) && !cbm_ht_get(m->dir_module_qns, qn);
    int n = qn ? snprintf(buf, buf_size, "%s%s", qn, mark ? "/" : "") : -1;
    free(qn);
    return n >= 0 && (size_t)n < buf_size ? buf : NULL;
}

/* Create the Folder nodes of `dir` and of the directories above it, each with
 * the CONTAINS_FOLDER edge from its parent: from the top down, because the
 * edge needs the parent's node. A directory in `seen_dirs` is done, and so is
 * everything above it. */
static void create_folder_chain(cbm_pipeline_t *p, const cbm_stem_marks_t *marks, const char *dir,
                                CBMHashTable *seen_dirs) {
    if (dir[0] == '\0' || cbm_ht_get(seen_dirs, dir)) {
        return;
    }
    const cbm_gbuf_node_t *parent =
        cbm_gbuf_find_by_qn(p->gbuf, p->branch_qn ? p->branch_qn : p->project_name);
    char *walk = strdup(dir);
    char *base = walk;
    while (base) {
        char *slash = strchr(base, '/');
        if (slash) {
            *slash = '\0'; /* `walk` is now the directory at this depth */
        }
        char qn_buf[CBM_SZ_8K];
        const char *qn =
            cbm_stem_marks_folder_qn(marks, p->project_name, walk, qn_buf, sizeof(qn_buf));
        bool is_new = !cbm_ht_get(seen_dirs, walk);
        if (is_new) {
            cbm_ht_set(seen_dirs, strdup(walk), intptr_to_ptr(SKIP_ONE));
            cbm_gbuf_upsert_node(p->gbuf, "Folder", base, qn, walk, 0, 0, "{}");
        }
        const cbm_gbuf_node_t *folder = qn ? cbm_gbuf_find_by_qn(p->gbuf, qn) : NULL;
        if (is_new && folder && parent) {
            cbm_gbuf_insert_edge(p->gbuf, parent->id, folder->id, "CONTAINS_FOLDER", "{}");
        }
        parent = folder;
        base = NULL;
        if (slash) {
            *slash = '/';
            base = slash + SKIP_ONE;
        }
    }
    free(walk);
}

/* Create Project, Folder/Package, and File nodes in the graph buffer. */
static int pass_structure(cbm_pipeline_t *p, const cbm_stem_marks_t *marks,
                          const cbm_file_info_t *files, int file_count) {
    cbm_log_info("pass.start", "pass", "structure", "files", itoa_buf(file_count));

    /* Project node */
    cbm_gbuf_upsert_node(p->gbuf, "Project", p->project_name, p->project_name, NULL, 0, 0, "{}");
    const char *branch_qn = p->branch_qn ? p->branch_qn : p->project_name;
    const char *branch_name = p->git_ctx.branch ? p->git_ctx.branch : "working-tree";
    char branch_props[CBM_SZ_2K];
    const char *branch_props_json = p->frozen ? p->frozen->git_props : "{}";
    if (!p->frozen &&
        cbm_git_context_props_json(&p->git_ctx, branch_props, sizeof(branch_props)) > 0) {
        branch_props_json = branch_props;
    }
    if (p->branch_qn) {
        int64_t branch_id = cbm_gbuf_upsert_node(p->gbuf, "Branch", branch_name, branch_qn, NULL, 0,
                                                 0, branch_props_json);
        const cbm_gbuf_node_t *project_node = cbm_gbuf_find_by_qn(p->gbuf, p->project_name);
        if (project_node && branch_id > 0) {
            cbm_gbuf_insert_edge(p->gbuf, project_node->id, branch_id, "HAS_BRANCH",
                                 branch_props_json);
        }
    }

    /* Collect unique directories and create Folder/Package nodes */
    CBMHashTable *seen_dirs = cbm_ht_create(CBM_SZ_256);

    for (int i = 0; i < file_count; i++) {
        const char *rel = files[i].rel_path;
        if (!rel) {
            continue;
        }

        /* Create File node */
        char *file_qn = cbm_pipeline_fqn_compute(p->project_name, rel, "__file__");
        /* Extract basename */
        const char *slash = strrchr(rel, '/');
        const char *basename = slash ? slash + SKIP_ONE : rel;

        /* The extension is repository text: a POSIX file name may hold `"` or
         * `\` after its last dot, so escape it before it goes into JSON. */
        char ext_esc[CBM_SZ_128];
        const char *ext = strrchr(basename, '.');
        cbm_json_escape(ext_esc, (int)sizeof(ext_esc), ext ? ext : "");
        char props[CBM_SZ_256];
        snprintf(props, sizeof(props), "{\"extension\":\"%s\"}", ext_esc);

        const char *qualified_name = file_qn;
        const char *file_path = rel;
        cbm_gbuf_upsert_node(p->gbuf, "File", basename, qualified_name, file_path, 0, 0, props);

        /* CONTAINS_FILE edge: parent dir -> file */
        char *dir = strdup(rel);
        char *last_slash = strrchr(dir, '/');
        if (last_slash) {
            {
                *last_slash = '\0';
            }
        } else {
            free(dir);
            dir = strdup("");
        }

        const char *parent_qn;
        char parent_buf[CBM_SZ_8K];
        if (dir[0] == '\0') {
            parent_qn = branch_qn;
        } else {
            parent_qn = cbm_stem_marks_folder_qn(marks, p->project_name, dir, parent_buf,
                                                 sizeof(parent_buf));
        }

        /* Walk up directory chain, creating Folder nodes */
        create_folder_chain(p, marks, dir, seen_dirs);

        /* Now create the CONTAINS_FILE edge */
        const cbm_gbuf_node_t *fnode = cbm_gbuf_find_by_qn(p->gbuf, file_qn);
        const cbm_gbuf_node_t *pnode = parent_qn ? cbm_gbuf_find_by_qn(p->gbuf, parent_qn) : NULL;
        if (fnode && pnode) {
            cbm_gbuf_insert_edge(p->gbuf, pnode->id, fnode->id, "CONTAINS_FILE", "{}");
        }

        free(file_qn);
        free(dir);
    }

    /* Free seen_dirs keys */
    cbm_ht_foreach(seen_dirs, free_seen_dir_key, NULL);
    cbm_ht_free(seen_dirs);

    cbm_log_info("pass.done", "pass", "structure", "nodes", itoa_buf(cbm_gbuf_node_count(p->gbuf)),
                 "edges", itoa_buf(cbm_gbuf_edge_count(p->gbuf)));
    return 0;
}

/* ── Pass 2: Definitions ─────────────────────────────────────────── */

/* Implemented in pass_definitions.c via cbm_pipeline_pass_definitions() */

/* ── Githistory compute thread (for fused post-pass parallelism) ─── */

typedef struct {
    const char *repo_path;
    cbm_githistory_result_t *result;
} gh_compute_arg_t;

static void *gh_compute_thread_fn(void *arg) {
    gh_compute_arg_t *a = arg;
    cbm_pipeline_githistory_compute(a->repo_path, a->result);
    return NULL;
}

/* ── Secret hygiene: config values that are secret material stay out ─── */

#define INFRA_SLEN(lit) (sizeof(lit) - SKIP_ONE)

/* A file of values, not declarations: .tfvars assigns Terraform variables,
 * .env the process environment -- where deployments keep their secrets. */
static bool infra_values_file(const char *fp) {
    const char *slash = strrchr(fp, '/');
    const char *base = slash ? slash + SKIP_ONE : fp;
    size_t n = strlen(base);
    static const char *const suffixes[] = {".tfvars", ".tfvars.json", ".env"};
    for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
        size_t s = strlen(suffixes[i]);
        if (n >= s && strcmp(base + n - s, suffixes[i]) == 0) {
            return true;
        }
    }
    return strcmp(base, ".env") == 0 || strncmp(base, ".env.", INFRA_SLEN(".env.")) == 0;
}

/* A manifest's data / stringData / binaryData hold configuration payload
 * (a Secret keeps its values there); a value under them never declares an
 * endpoint the service exposes. */
static bool infra_payload_key(const char *key_path) {
    if (!key_path) {
        return false;
    }
    size_t first = strcspn(key_path, ".");
    return (first == INFRA_SLEN("data") && strncmp(key_path, "data", first) == 0) ||
           (first == INFRA_SLEN("stringData") && strncmp(key_path, "stringData", first) == 0) ||
           (first == INFRA_SLEN("binaryData") && strncmp(key_path, "binaryData", first) == 0);
}

/* `url` as a route: scheme, host and path. Userinfo (`user:pass@`), the query
 * and the fragment are where credentials and tokens ride; none is part of
 * the endpoint. */
static void infra_url_route_form(const char *url, char *out, size_t out_sz) {
    const char *scheme_end = strstr(url, "://");
    const char *host = scheme_end ? scheme_end + INFRA_SLEN("://") : url;
    const char *path = host + strcspn(host, "/?#");
    const char *at = memchr(host, '@', (size_t)(path - host));
    const char *host_start = at ? at + SKIP_ONE : host;
    size_t path_len = strcspn(path, "?#");
    snprintf(out, out_sz, "%.*s%.*s%.*s", (int)(host - url), url, (int)(path - host_start),
             host_start, (int)path_len, path);
}

/* Extract Route nodes from URL strings found in config files (YAML, HCL, TOML).
 * These are infrastructure-defined endpoints (Cloud Scheduler, Terraform). */
/* Process infra bindings: topic→URL pairs from IaC configs.
 * Creates Route nodes for endpoints and HANDLES edges linking
 * topic Routes to endpoint Routes (bridging the gap). */
/* Process one infra binding: create Route node + INFRA_MAPS edge. */
static int process_one_infra_binding(cbm_gbuf_t *gbuf, const CBMInfraBinding *ib,
                                     const char *rel_path) {
    /* Secret hygiene, as for config routes: a values file or a token-shaped
     * URL mints nothing; a kept URL loses its credentials and query. */
    if (infra_values_file(rel_path) || cbm_is_secret_value(ib->target_url)) {
        return 0;
    }
    char url[CBM_ROUTE_QN_SIZE];
    infra_url_route_form(ib->target_url, url, sizeof(url));
    char url_route_qn[CBM_ROUTE_QN_SIZE];
    snprintf(url_route_qn, sizeof(url_route_qn), "__route__infra__%s", url);
    int64_t url_route_id = cbm_gbuf_upsert_node(gbuf, "Route", url, url_route_qn, rel_path, 0, 0,
                                                "{\"source\":\"infra\"}");
    char topic_route_qn[CBM_ROUTE_QN_SIZE];
    snprintf(topic_route_qn, sizeof(topic_route_qn), "__route__%s__%s",
             ib->broker ? ib->broker : "async", ib->source_name);
    const cbm_gbuf_node_t *topic_route = cbm_gbuf_find_by_qn(gbuf, topic_route_qn);
    int64_t topic_route_id;
    if (topic_route) {
        topic_route_id = topic_route->id;
    } else {
        /* The config file IS the declaration that the topic/queue/schedule exists;
         * upsert its Route node so the binding maps even when no code-side dispatch
         * call created the node first (e.g. a standalone scheduler/subscription
         * manifest). */
        topic_route_id = cbm_gbuf_upsert_node(gbuf, "Route", ib->source_name, topic_route_qn,
                                              rel_path, 0, 0, ib->broker ? ib->broker : "async");
        if (topic_route_id <= 0) {
            return 0;
        }
    }
    char props[CBM_SZ_512];
    snprintf(props, sizeof(props), "{\"broker\":\"%s\",\"topic\":\"%s\",\"endpoint\":\"%s\"}",
             ib->broker ? ib->broker : "async", ib->source_name, url);
    cbm_gbuf_insert_edge(gbuf, topic_route_id, url_route_id, "INFRA_MAPS", props);
    return SKIP_ONE;
}

static bool want_infra_bindings(const CBMFileResult *header) {
    return header->infra_bindings.count > 0;
}

static bool want_string_refs(const CBMFileResult *header) {
    return header->string_refs.count > 0;
}

static void cbm_pipeline_process_infra_bindings(const cbm_pipeline_ctx_t *ctx, cbm_gbuf_t *gbuf,
                                                const cbm_file_info_t *files,
                                                CBMFileResult **result_cache, int file_count) {
    int bindings = 0;
    for (int i = 0; i < file_count; i++) {
        bool loaded = false;
        const CBMFileResult *r =
            cbm_pipeline_result_acquire(ctx, result_cache, i, want_infra_bindings, &loaded);
        if (!r) {
            continue;
        }
        for (int bi = 0; bi < r->infra_bindings.count; bi++) {
            const CBMInfraBinding *ib = &r->infra_bindings.items[bi];
            if (ib->source_name && ib->target_url) {
                bindings += process_one_infra_binding(gbuf, ib, files[i].rel_path);
            }
        }
        cbm_pipeline_result_release((CBMFileResult *)r, loaded);
    }
    if (bindings > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", bindings);
        cbm_log_info("pass.infra_bindings", "linked", buf);
    }
}

static bool is_infra_file(const char *fp) {
    return fp != NULL &&
           (strstr(fp, ".yaml") != NULL || strstr(fp, ".yml") != NULL ||
            strstr(fp, ".tf") != NULL || strstr(fp, ".hcl") != NULL || strstr(fp, ".toml") != NULL);
}

/* CI/tooling configs describe the development TOOLCHAIN — their URLs are
 * repository/action/registry references, never endpoints this service
 * exposes. Minting infra Route nodes from them lets the route matcher's
 * root-service heuristic attach every handler of an ambiguous "/" route to
 * each tooling URL (junk HANDLES churn on plain pallets/flask, #999).
 * Deny by file identity, not URL shape: deployment configs (Cloud
 * Scheduler, compose) keep minting their genuine endpoints. */
static bool is_ci_tooling_config(const char *fp) {
    if (!fp) {
        return false;
    }
    if (strstr(fp, ".github/") != NULL || strstr(fp, ".gitlab/") != NULL ||
        strstr(fp, ".circleci/") != NULL) {
        return true;
    }
    const char *slash = strrchr(fp, '/');
    const char *base = slash ? slash + 1 : fp;
    static const char *const tooling[] = {".pre-commit-config.yaml",
                                          ".pre-commit-hooks.yaml",
                                          ".gitlab-ci.yml",
                                          ".travis.yml",
                                          "azure-pipelines.yml",
                                          "appveyor.yml",
                                          "bitbucket-pipelines.yml",
                                          ".readthedocs.yaml",
                                          ".readthedocs.yml",
                                          "codecov.yml",
                                          ".codecov.yml",
                                          ".goreleaser.yaml",
                                          ".goreleaser.yml",
                                          ".golangci.yml",
                                          ".golangci.yaml",
                                          NULL};
    for (int i = 0; tooling[i]; i++) {
        if (strcmp(base, tooling[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* True when a config key names an endpoint THIS service exposes -- a URL other
 * systems call on it: a push subscription's endpoint, a post/callback/webhook
 * URL. Only such keys mint infra Route nodes. Every other config URL is a
 * reference: an upstream dependency, a registry or repository, a docs or
 * runbook link, a changelog's pull-request link, a kubeconfig server. A deny
 * list of those (#521) could not keep up: in 17 infra repositories almost
 * every infra Route came from such a key (deckhouse: 6,240 `pull_request`
 * links). The leaf key decides, compared ignoring case, `_` and `-`. */
static bool is_exposed_endpoint_key(const char *key_path) {
    if (!key_path) {
        return false;
    }
    const char *leaf = strrchr(key_path, '.');
    leaf = leaf ? leaf + SKIP_ONE : key_path;
    char norm[CBM_SZ_64];
    size_t n = 0;
    for (const char *p = leaf; *p && n + 1 < sizeof(norm); p++) {
        if (*p != '_' && *p != '-') {
            norm[n++] = (char)tolower((unsigned char)*p);
        }
    }
    norm[n] = '\0';
    static const char *const endpoints[] = {"pushendpoint", "posturl",    "callback", "callbackurl",
                                            "webhook",      "webhookurl", NULL};
    for (int i = 0; endpoints[i]; i++) {
        if (strcmp(norm, endpoints[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* An infra Route's properties. The key path is repository text and keeps a
 * quoted YAML key's quotes as written (`"notify".webhook`), so it is escaped
 * before it goes into JSON. */
void cbm_pipeline_infra_route_props(char *props, int n, const char *key_path) {
    if (!key_path) {
        snprintf(props, (size_t)n, "{\"source\":\"infra\"}");
        return;
    }
    char key_esc[CBM_SZ_256];
    cbm_json_escape(key_esc, (int)sizeof(key_esc), key_path);
    snprintf(props, (size_t)n, "{\"source\":\"infra\",\"key_path\":\"%s\"}", key_esc);
}

/* Try to create an infra Route node from one string_ref. */
static void try_upsert_infra_route(cbm_gbuf_t *gbuf, const CBMStringRef *sr, const char *fp) {
    if (sr->kind != CBM_STRREF_URL || !sr->value || !strstr(sr->value, "://")) {
        return;
    }
    /* Only an endpoint this service exposes is a route it serves (#521). */
    if (!is_exposed_endpoint_key(sr->key_path)) {
        return;
    }
    char url[CBM_ROUTE_QN_SIZE];
    infra_url_route_form(sr->value, url, sizeof(url));
    char route_qn[CBM_ROUTE_QN_SIZE];
    snprintf(route_qn, sizeof(route_qn), "__route__infra__%s", url);
    char route_props[CBM_SZ_512];
    cbm_pipeline_infra_route_props(route_props, (int)sizeof(route_props), sr->key_path);
    cbm_gbuf_upsert_node(gbuf, "Route", url, route_qn, fp, 0, 0, route_props);
}

/* A URL string_ref that does NOT denote a route the service serves: a value
 * containing whitespace is a command/sentence with an embedded URL (e.g. a
 * Docker healthcheck `curl --fail http://... || exit 1`); a NULL key_path is a
 * context-less/duplicate ref; any key but an exposed-endpoint key is a
 * reference, not an exposed route. (#521) */
static bool route_sr_denied(const CBMStringRef *sr) {
    if (!sr->value || strchr(sr->value, ' ')) {
        return true;
    }
    if (!sr->key_path) {
        return true;
    }
    /* Secret hygiene: payload values and token-shaped values are denied by
     * value, so no sibling ref of the same URL mints it either. */
    if (infra_payload_key(sr->key_path) || cbm_is_secret_value(sr->value)) {
        return true;
    }
    return !is_exposed_endpoint_key(sr->key_path);
}

static void cbm_pipeline_extract_infra_routes(const cbm_pipeline_ctx_t *ctx, cbm_gbuf_t *gbuf,
                                              const cbm_file_info_t *files,
                                              CBMFileResult **result_cache, int file_count) {
    /* DENY-WINS-BY-VALUE: the same URL is often extracted as several string_refs
     * at different key_path granularities (full path, leaf key, flat). The Route
     * node is keyed by VALUE, so it would be minted if ANY granularity passed the
     * per-ref guard — e.g. a denied full path `registries.terraform-registry.url`
     * is defeated by a sibling leaf `url`. So pass 1 collects every URL value
     * denied under ANY of its refs; pass 2 mints only values never denied. (#521) */
    /* The table borrows nothing: a key is copied into `denied_keys`, because
     * the result that holds sr->value is released after its file (spill
     * mode loads it only for that moment) while the table spans both
     * passes. A borrowed key hashed freed memory and the insert spun. */
    CBMArena denied_keys;
    cbm_arena_init(&denied_keys);
    CBMHashTable *denied = cbm_ht_create(16);
    for (int pass = 0; pass < 2; pass++) {
        for (int i = 0; i < file_count; i++) {
            if (!is_infra_file(files[i].rel_path) || is_ci_tooling_config(files[i].rel_path) ||
                infra_values_file(files[i].rel_path)) {
                continue;
            }
            bool loaded = false;
            const CBMFileResult *r =
                cbm_pipeline_result_acquire(ctx, result_cache, i, want_string_refs, &loaded);
            if (!r) {
                continue;
            }
            for (int si = 0; si < r->string_refs.count; si++) {
                const CBMStringRef *sr = &r->string_refs.items[si];
                if (sr->kind != CBM_STRREF_URL || !sr->value || !strstr(sr->value, "://")) {
                    continue;
                }
                if (pass == 0) {
                    if (denied && route_sr_denied(sr)) {
                        const char *key = cbm_arena_strdup(&denied_keys, sr->value);
                        if (key && !cbm_ht_has(denied, key)) {
                            cbm_ht_set(denied, key, (void *)1);
                        }
                    }
                } else if (!denied || !cbm_ht_has(denied, sr->value)) {
                    try_upsert_infra_route(gbuf, sr, files[i].rel_path);
                }
            }
            cbm_pipeline_result_release((CBMFileResult *)r, loaded);
        }
    }
    cbm_ht_free(denied);
    cbm_arena_destroy(&denied_keys);
}

/* Run decorator_tags, configlink, and route matching passes. */
typedef void (*predump_pass_fn)(cbm_pipeline_ctx_t *);
static void predump_deco(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_decorator_tags(ctx->gbuf, ctx->project_name);
}
static void predump_route(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_create_route_nodes(ctx->gbuf);
}
static void predump_sim(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_similarity(ctx);
}
static void predump_sem(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_semantic_edges(ctx);
}
static void predump_cfg(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_configlink(ctx);
}
static void predump_operator(cbm_pipeline_ctx_t *ctx) {
    (void)cbm_pipeline_pass_operator(ctx);
}
static void predump_doclinks(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_doclinks(ctx);
}
static void predump_complexity(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_complexity(ctx);
}
static void predump_ensemble(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_ensemble_routing(ctx);
}
static void predump_route_tests(cbm_pipeline_ctx_t *ctx) {
    (void)cbm_pipeline_tests_over_routes(ctx->gbuf);
}
static void predump_importance(cbm_pipeline_ctx_t *ctx) {
    cbm_pipeline_pass_importance(ctx);
}

/* Phase boundary for memory attribution. Two instruments, both already in
 * foundation/, both previously wired ONLY into MCP request handling and never
 * into the index pipeline -- which is where the memory is (a kernel index
 * peaks at 35 GB in extraction, measured 2026-09-13 with an external sampler
 * because nothing in-process could say which phase it was in):
 *   - cbm_mem_phase_mark attributes the committed-bytes delta since the last
 *     mark to the phase just ended. Off unless CBM_MEM_PHASES=1.
 *   - cbm_mem_class_log prints the mem_core class table, so the log answers
 *     WHICH class grew in WHICH pass. Logs nothing until a class has activity,
 *     so it is silent on a tree that has not migrated yet.
 * Marks must bracket the whole path with no unlabelled gaps (mem.h), hence a
 * mark at every pass.timing site plus pipeline.begin at the top. */
static void pipeline_phase_mark(const char *pass) {
    cbm_mem_phase_mark(pass);
    /* A phase boundary is where memory is genuinely idle (the results after
     * resolve, the semantic transient): hand it back before reading the
     * numbers. Measured 2026-09-13 with the mimalloc-backed core: the Go worker
     * floor went 15.8 -> 1.0 GB RSS. Milliseconds per phase. */
    cbm_mem_release_to_os();
    log_phase_mem(pass);
    cbm_mem_class_log(pass);
}

/* Research census (2026-09-13): what the retained per-file results are made
 * of. Records: count x sizeof per kind, plus the capacity the growable arrays
 * reserved (each growth leaves the previous generation dead in the arena).
 * Strings: bytes per field family, counted once per record (a pointer that
 * is shared between records is charged every time it appears, so a family
 * that is really shared shows up LARGER than its arena bytes -- that is the
 * signal that interning would win). Measurement only. */
static size_t census_len(const char *sv) {
    return sv ? strlen(sv) + SKIP_ONE : 0;
}
static size_t census_list(const char **list) {
    size_t n = 0;
    if (!list) {
        return 0;
    }
    for (int i = 0; list[i]; i++) {
        n += census_len(list[i]) + sizeof(char *);
    }
    return n + sizeof(char *);
}
static void log_result_census(const char *tag, CBMFileResult **cache, int file_count) {
    enum { PL_BYTES_PER_MB = 1024 * 1024 };
    size_t rec_defs = 0, rec_calls = 0, rec_usages = 0, rec_rw = 0, rec_typerefs = 0;
    size_t rec_imports = 0, rec_resolved = 0, rec_other = 0;
    size_t cap_defs = 0, cap_calls = 0, cap_usages = 0, cap_rw = 0, cap_typerefs = 0;
    size_t cap_other = 0;
    size_t n_defs = 0, n_calls = 0, n_usages = 0, n_rw = 0, n_typerefs = 0, n_resolved = 0;
    size_t str_def_names = 0, str_def_sig = 0, str_def_doc = 0, str_def_tokens = 0;
    size_t str_def_profile = 0, str_def_lists = 0, str_def_fp = 0, str_def_misc = 0;
    size_t str_call_names = 0, str_call_enclosing = 0, str_call_args = 0;
    size_t str_usage_names = 0, str_usage_enclosing = 0, str_rw = 0, str_typeref = 0;
    size_t str_resolved = 0, str_source = 0, str_module = 0, str_imports = 0;
    for (int i = 0; i < file_count; i++) {
        const CBMFileResult *r = cache ? cache[i] : NULL;
        if (!r) {
            continue;
        }
        rec_defs += (size_t)r->defs.count * sizeof(CBMDefinition);
        cap_defs += (size_t)r->defs.cap * sizeof(CBMDefinition);
        rec_calls += (size_t)r->calls.count * sizeof(CBMCall);
        cap_calls += (size_t)r->calls.cap * sizeof(CBMCall);
        rec_usages += (size_t)r->usages.count * sizeof(CBMUsage);
        cap_usages += (size_t)r->usages.cap * sizeof(CBMUsage);
        rec_rw += (size_t)r->rw.count * sizeof(CBMReadWrite);
        cap_rw += (size_t)r->rw.cap * sizeof(CBMReadWrite);
        rec_typerefs += (size_t)r->type_refs.count * sizeof(CBMTypeRef);
        cap_typerefs += (size_t)r->type_refs.cap * sizeof(CBMTypeRef);
        rec_imports += (size_t)r->imports.count * sizeof(CBMImport);
        rec_resolved += (size_t)r->resolved_calls.count * sizeof(CBMResolvedCall);
        rec_other += (size_t)r->throws.count * sizeof(CBMThrow) +
                     (size_t)r->env_accesses.count * sizeof(CBMEnvAccess) +
                     (size_t)r->type_assigns.count * sizeof(CBMTypeAssign) +
                     (size_t)r->string_refs.count * sizeof(CBMStringRef) +
                     (size_t)r->impl_traits.count * sizeof(CBMImplTrait) +
                     (size_t)r->infra_bindings.count * sizeof(CBMInfraBinding) +
                     (size_t)r->channels.count * sizeof(CBMChannel) +
                     (size_t)r->diagram_arrows.count * sizeof(CBMDiagramArrow) +
                     (size_t)r->field_types.count * sizeof(CBMFieldType);
        cap_other += (size_t)r->imports.cap * sizeof(CBMImport) +
                     (size_t)r->resolved_calls.cap * sizeof(CBMResolvedCall) +
                     (size_t)r->throws.cap * sizeof(CBMThrow) +
                     (size_t)r->env_accesses.cap * sizeof(CBMEnvAccess) +
                     (size_t)r->type_assigns.cap * sizeof(CBMTypeAssign) +
                     (size_t)r->string_refs.cap * sizeof(CBMStringRef) +
                     (size_t)r->impl_traits.cap * sizeof(CBMImplTrait) +
                     (size_t)r->infra_bindings.cap * sizeof(CBMInfraBinding) +
                     (size_t)r->channels.cap * sizeof(CBMChannel) +
                     (size_t)r->diagram_arrows.cap * sizeof(CBMDiagramArrow) +
                     (size_t)r->field_types.cap * sizeof(CBMFieldType);
        n_defs += (size_t)r->defs.count;
        n_calls += (size_t)r->calls.count;
        n_usages += (size_t)r->usages.count;
        n_rw += (size_t)r->rw.count;
        n_typerefs += (size_t)r->type_refs.count;
        n_resolved += (size_t)r->resolved_calls.count;
        str_source += (size_t)(r->source ? r->source_len + 1 : 0);
        str_module += census_len(r->module_qn) + census_len(r->namespace_name) +
                      census_list(r->exports) + census_list(r->constants) +
                      census_list(r->global_vars) + census_list(r->macros);
        for (int d = 0; d < r->defs.count; d++) {
            const CBMDefinition *def = &r->defs.items[d];
            str_def_names += census_len(def->name) + census_len(def->qualified_name) +
                             census_len(def->label) + census_len(def->file_path) +
                             census_len(def->parent_class);
            str_def_sig += census_len(def->signature) + census_len(def->return_type) +
                           census_len(def->receiver) + census_len(def->call_selector);
            str_def_doc += census_len(def->docstring);
            str_def_tokens += census_len(def->body_tokens);
            str_def_profile += census_len(def->structural_profile);
            str_def_lists += census_list(def->decorators) + census_list(def->base_classes) +
                             census_list(def->param_names) + census_list(def->param_types) +
                             census_list(def->return_types);
            for (int k = 0; k < def->signature_param_count; k++) {
                str_def_lists += census_len(def->signature_param_types[k]) + sizeof(char *);
            }
            str_def_lists += census_len(def->signature_param_marks);
            str_def_fp += def->fingerprint ? (size_t)def->fingerprint_k * sizeof(uint32_t) : 0;
            str_def_misc += census_len(def->route_path) + census_len(def->route_method) +
                            census_len(def->client_route_path) + census_len(def->impl_trait) +
                            census_len(def->http_base_url) + census_list(def->extra_props) +
                            census_len(def->decl_namespace) + census_len(def->decl_owner) +
                            census_len(def->variant_key) + census_len(def->alias_target) +
                            census_len(def->mixin_refs);
            if (def->type_facts) {
                str_def_misc +=
                    sizeof(*def->type_facts) + census_len(def->type_facts->type_params) +
                    census_len(def->type_facts->value_type) +
                    census_len(def->type_facts->go_embedded) +
                    census_len(def->type_facts->class_bindings) +
                    census_len(def->type_facts->global_names) +
                    census_len(def->type_facts->base_kinds) +
                    census_list(def->type_facts->base_fqns) + census_list(def->type_facts->mixins) +
                    census_len(def->type_facts->mixin_kinds) +
                    census_len(def->type_facts->member_rules) +
                    census_len(def->type_facts->php_fields) +
                    census_len(def->type_facts->ruby_body);
            }
        }
        for (int c = 0; c < r->calls.count; c++) {
            const CBMCall *call = &r->calls.items[c];
            str_call_names += census_len(call->callee_name) + census_len(call->first_string_arg) +
                              census_len(call->http_method) + census_len(call->second_arg_name);
            str_call_enclosing += census_len(call->enclosing_func_qn);
            for (int a = 0; a < call->arg_count && a < CBM_MAX_CALL_ARGS; a++) {
                str_call_args += census_len(call->args[a].expr) + census_len(call->args[a].value) +
                                 census_len(call->args[a].url_value) +
                                 census_len(call->args[a].keyword);
            }
        }
        for (int u = 0; u < r->usages.count; u++) {
            str_usage_names += census_len(r->usages.items[u].ref_name);
            str_usage_enclosing += census_len(r->usages.items[u].enclosing_func_qn);
        }
        for (int w = 0; w < r->rw.count; w++) {
            str_rw +=
                census_len(r->rw.items[w].var_name) + census_len(r->rw.items[w].enclosing_func_qn);
        }
        for (int t = 0; t < r->type_refs.count; t++) {
            str_typeref += census_len(r->type_refs.items[t].type_name) +
                           census_len(r->type_refs.items[t].enclosing_func_qn);
        }
        for (int m = 0; m < r->imports.count; m++) {
            const CBMImport *imp = &r->imports.items[m];
            /* A non-aliased named import's member IS its local name string. */
            str_imports += census_len(imp->local_name) + census_len(imp->module_path) +
                           (imp->member != imp->local_name ? census_len(imp->member) : 0);
        }
        for (int q = 0; q < r->resolved_calls.count; q++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[q];
            str_resolved += census_len(rc->caller_qn) + census_len(rc->callee_qn) +
                            census_len(rc->strategy) + census_len(rc->reason);
        }
    }
    /* One snprintf per line: itoa_buf is a small TLS ring and a line with a
     * dozen values would overwrite its own earlier fields. */
    char line[CBM_SZ_1K];
#define MB(x) ((unsigned long)((x) / PL_BYTES_PER_MB))
    snprintf(line, sizeof(line), "defs=%lu calls=%lu usages=%lu rw=%lu type_refs=%lu resolved=%lu",
             (unsigned long)n_defs, (unsigned long)n_calls, (unsigned long)n_usages,
             (unsigned long)n_rw, (unsigned long)n_typerefs, (unsigned long)n_resolved);
    cbm_log_info("extract.census.records", "tag", tag, "v", line);
    snprintf(
        line, sizeof(line),
        "defs=%lu calls=%lu usages=%lu rw=%lu type_refs=%lu imports=%lu resolved=%lu other=%lu",
        MB(rec_defs), MB(rec_calls), MB(rec_usages), MB(rec_rw), MB(rec_typerefs), MB(rec_imports),
        MB(rec_resolved), MB(rec_other));
    cbm_log_info("extract.census.record_mb", "tag", tag, "v", line);
    snprintf(line, sizeof(line), "defs=%lu calls=%lu usages=%lu rw=%lu type_refs=%lu other=%lu",
             MB(cap_defs), MB(cap_calls), MB(cap_usages), MB(cap_rw), MB(cap_typerefs),
             MB(cap_other));
    cbm_log_info("extract.census.array_cap_mb", "tag", tag, "v", line);
    snprintf(line, sizeof(line),
             "names=%lu signature=%lu docstring=%lu body_tokens=%lu structural_profile=%lu "
             "lists=%lu fingerprint=%lu misc=%lu",
             MB(str_def_names), MB(str_def_sig), MB(str_def_doc), MB(str_def_tokens),
             MB(str_def_profile), MB(str_def_lists), MB(str_def_fp), MB(str_def_misc));
    cbm_log_info("extract.census.def_strings_mb", "tag", tag, "v", line);
    snprintf(line, sizeof(line),
             "call_names=%lu call_enclosing=%lu call_args=%lu usage_names=%lu "
             "usage_enclosing=%lu rw=%lu type_refs=%lu resolved=%lu source=%lu module=%lu "
             "imports=%lu",
             MB(str_call_names), MB(str_call_enclosing), MB(str_call_args), MB(str_usage_names),
             MB(str_usage_enclosing), MB(str_rw), MB(str_typeref), MB(str_resolved), MB(str_source),
             MB(str_module), MB(str_imports));
    cbm_log_info("extract.census.ref_strings_mb", "tag", tag, "v", line);
#undef MB
}

/* The per-file result arenas are the largest retained structure of an index
 * (Go corpus, 2026-09-13: 28.8 GB of arena capacity live at the end of
 * extraction against 15 GB resident). Capacity is what the core charges
 * (block sizes); used is what extraction wrote; trees counts results still
 * holding a tree-sitter tree. The three numbers together say whether the cost
 * is the data, the block-doubling headroom, or retained trees. */
static void log_result_arenas(const char *tag, CBMFileResult **cache, int file_count) {
    enum { PL_BYTES_PER_MB = 1024 * 1024 };
    if (!cbm_mem_phases_enabled()) {
        return; /* a walk over every result: diagnostics only (CBM_MEM_PHASES=1) */
    }
    size_t used = 0;
    size_t capacity = 0;
    int results = 0;
    int trees = 0;
    for (int i = 0; i < file_count; i++) {
        const CBMFileResult *r = cache ? cache[i] : NULL;
        if (!r) {
            continue;
        }
        results++;
        used += cbm_arena_total(&r->arena);
        for (int b = 0; b < r->arena.nblocks; b++) {
            capacity += r->arena.block_sizes[b];
        }
        if (r->cached_tree) {
            trees++;
        }
    }
    cbm_log_info("extract.arenas", "tag", tag, "results", itoa_buf(results), "used_mb",
                 itoa_buf((int)(used / PL_BYTES_PER_MB)), "capacity_mb",
                 itoa_buf((int)(capacity / PL_BYTES_PER_MB)), "trees", itoa_buf(trees));
    log_result_census(tag, cache, file_count);
}

/* Which modes run a predump pass. */
typedef enum {
    PREDUMP_EVERY_MODE,
    PREDUMP_SKIP_FAST,
    /* Fast mode runs it only for doc -> code candidates (doc_candidates
     * explicitly on); the semantic pass then emits no edges (doc-only). */
    PREDUMP_FAST_DOC_CANDIDATES,
} predump_gate_t;

static bool predump_pass_runs(const cbm_pipeline_t *p, predump_gate_t gate) {
    /* Compare explicitly against FAST rather than `> MODERATE` so a heavier
     * mode with a larger value is never mistaken for a lighter one. */
    if (p->mode != CBM_MODE_FAST || gate == PREDUMP_EVERY_MODE) {
        return true;
    }
    return gate == PREDUMP_FAST_DOC_CANDIDATES && cbm_pipeline_doc_candidates_enabled(p);
}

/* Results are gone after resolve; so is the store. Logs what spill did. */
static void run_predump_passes(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx) {
    static const struct {
        predump_pass_fn fn;
        const char *name;
        predump_gate_t gate;
    } passes[] = {
        {predump_deco, "decorator_tags", PREDUMP_EVERY_MODE},
        {predump_cfg, "configlink", PREDUMP_EVERY_MODE},
        {predump_operator, "operator", PREDUMP_EVERY_MODE},
        {predump_doclinks, "doclinks", PREDUMP_EVERY_MODE},
        {predump_route, "route_match", PREDUMP_EVERY_MODE},
        {predump_ensemble, "ensemble_routing", PREDUMP_EVERY_MODE},
        {predump_route_tests, "route_tests", PREDUMP_EVERY_MODE},
        {predump_sim, "similarity", PREDUMP_SKIP_FAST},
        {predump_sem, "semantic_edges", PREDUMP_FAST_DOC_CANDIDATES},
        {predump_complexity, "complexity", PREDUMP_EVERY_MODE},
        /* Importance runs LAST: it reads CALLS/USAGE (extraction) and TESTS
         * (pass_tests, which run_post_extraction runs before this loop), so
         * every edge type its score depends on already exists here. */
        {predump_importance, "importance", PREDUMP_EVERY_MODE},
    };
    /* Derived from the table, never hand-written. A hand-written count that
     * lags a newly appended entry silently skips the LAST pass while every
     * test stays green — exactly the failure this expression makes
     * impossible. */
    enum { PREDUMP_PASS_COUNT = (int)(sizeof(passes) / sizeof(passes[0])) };
    struct timespec t;
    for (int i = 0; i < PREDUMP_PASS_COUNT && !check_cancel(p); i++) {
        if (!predump_pass_runs(p, passes[i].gate)) {
            continue;
        }
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        passes[i].fn(ctx);
        cbm_log_info("pass.timing", "pass", passes[i].name, "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        pipeline_phase_mark(passes[i].name);
    }
}

/* Adapter that lets cbm_pipeline_pass_lsp_cross slot into the seq_passes
 * dispatch table. The cross-file LSP needs the per-file CBMFileResult cache
 * to read defs/imports without re-extracting; in the sequential path that
 * cache is ctx->result_cache (set up by run_sequential_pipeline before
 * launching the dispatch loop). When the cache is unavailable (e.g. if the
 * pipeline opted out of caching), the pass becomes a no-op since there are
 * no extracted results to feed cross-file resolution. */
static int seq_pass_lsp_cross_dispatch(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                       int file_count) {
    if (!ctx) {
        return 0;
    }
    if (!ctx->result_cache) {
        if (atomic_load(&ctx->test_definition_owners_seen)) {
            atomic_store(&ctx->test_declarations_failed, 1);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        return 0;
    }
    /* Cross-file LSP runs in every mode. */
    return cbm_pipeline_pass_lsp_cross(ctx, files, file_count, ctx->result_cache);
}

/* Run the sequential pipeline path: definitions, k8s, lsp_cross, calls, usages, semantic. */
/* Build the ObjectScript $$$macro table from .inc include files in the repo.
 * Returns NULL (and does no work) when no ObjectScript include files exist.
 * Caller owns the returned heap table (free via cbm_macro_table_free). */
CBMMacroTable *cbm_build_macro_table_from_files(const cbm_file_info_t *files, int count,
                                                const char *repo_path) {
    (void)repo_path;
    bool has_inc = false;
    for (int i = 0; i < count; i++) {
        if (files[i].language == CBM_LANG_OBJECTSCRIPT_ROUTINE && files[i].path &&
            (strrchr(files[i].path, '.') != NULL &&
             strcmp(strrchr(files[i].path, '.'), ".inc") == 0)) {
            has_inc = true;
            break;
        }
    }
    if (!has_inc) {
        return NULL;
    }

    CBMMacroTable *mt = (CBMMacroTable *)calloc(1, sizeof(CBMMacroTable));
    if (!mt) {
        return NULL;
    }

    cbm_arena_init(&mt->arena);
    cbm_macro_table_init_system(mt);

    for (int i = 0; i < count; i++) {
        if (files[i].language != CBM_LANG_OBJECTSCRIPT_ROUTINE) {
            continue;
        }
        if (!files[i].path || !(strrchr(files[i].path, '.') != NULL &&
                                strcmp(strrchr(files[i].path, '.'), ".inc") == 0)) {
            continue;
        }
        FILE *f = cbm_fopen(files[i].path, "rb");
        if (!f) {
            continue;
        }
        fseek(f, 0, SEEK_END);
        long fsize = ftell(f);
        rewind(f);
        if (fsize > 0) {
            char *src = (char *)malloc((size_t)fsize + 1);
            if (src) {
                size_t nread = fread(src, 1, (size_t)fsize, f);
                src[nread] = '\0';
                cbm_parse_inc_file(mt, &mt->arena, src);
                free(src);
            }
        }
        (void)fclose(f);
    }
    return mt;
}

static int run_sequential_pipeline(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                                   const cbm_file_info_t *files, int file_count,
                                   struct timespec *t) {
    cbm_log_info("pipeline.mode", "mode", "sequential", "files", itoa_buf(file_count));

    /* Build package map from manifest files (sequential: read manifests directly).
     * Use the repo-walking variant so manifests filtered out by the main
     * discoverer (package.json, composer.json) still feed pkgmap and let
     * workspace imports like `@my/pkg` resolve to their target Module. */
    cbm_pipeline_set_pkgmap(cbm_pkgmap_build_from_repo(ctx->repo_path, files, file_count,
                                                       ctx->project_name, ctx->excluded_dirs,
                                                       ctx->excluded_count));

    CBMFileResult **seq_cache = (CBMFileResult **)calloc(file_count, sizeof(CBMFileResult *));
    if (seq_cache) {
        ctx->result_cache = seq_cache;
    }

    /* ObjectScript: build the $$$macro table from .inc include files so that
     * pass_calls can resolve macro-mediated dispatch. NULL when not present. */
    CBMMacroTable *mt = cbm_build_macro_table_from_files(files, file_count, ctx->repo_path);
    if (mt) {
        ctx->macro_table = mt;
    }
    typedef int (*seq_pass_fn)(cbm_pipeline_ctx_t *, const cbm_file_info_t *, int);
    static const struct {
        seq_pass_fn fn;
        const char *name;
        bool ignore_err;
    } seq_passes[] = {
        {cbm_pipeline_pass_definitions, "definitions", false},
        {cbm_pipeline_pass_k8s, "k8s", true},
        {seq_pass_lsp_cross_dispatch, "lsp_cross", true},
        {cbm_pipeline_pass_calls, "calls", false},
        {cbm_pipeline_pass_usages, "usages", false},
        {cbm_pipeline_pass_semantic, "semantic", false},
        /* doc-comment references: a failure is recorded for publication
         * (doc_links.status), never a failed index */
        {cbm_pipeline_pass_doc_links, "doc_links", true},
    };
    int rc = 0;
    for (int si = 0; si < PL_SEQ_PASSES && rc == 0; si++) {
        cbm_clock_gettime(CLOCK_MONOTONIC, t);
        int pr = seq_passes[si].fn(ctx, files, file_count);
        if (pr == CBM_PIPELINE_ABORT_OVER_BUDGET) {
            rc = pr;
        } else if (pr == CBM_PIPELINE_ABORT_PRESERVE_DB ||
                   atomic_load(&ctx->test_declarations_failed)) {
            rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
        } else if (pr != 0 && !seq_passes[si].ignore_err) {
            rc = pr;
        }
        cbm_log_info("pass.timing", "pass", seq_passes[si].name, "elapsed_ms",
                     itoa_buf((int)elapsed_ms(*t)));
        pipeline_phase_mark(seq_passes[si].name);
        if (rc != CBM_PIPELINE_ABORT_PRESERVE_DB && check_cancel(p)) {
            rc = CBM_NOT_FOUND;
        }
    }
    /* The definitions pass built the shared layer's scope; the resolvers
     * are done with it. */
    cbm_pipeline_site_scope_free(ctx->site_scope);
    ctx->site_scope = NULL;
    cbm_rust_scope_end(ctx);
    /* Consume infra bindings (YAML/HCL topic/queue/scheduler → endpoint) so
     * INFRA_MAPS edges also form on the sequential path, not just the parallel
     * one. process_one_infra_binding self-creates the topic Route node when no
     * code-side dispatch created it (e.g. a standalone scheduler manifest). */
    if (seq_cache && rc == 0) {
        cbm_pipeline_extract_infra_routes(ctx, p->gbuf, files, seq_cache, file_count);
        cbm_pipeline_process_infra_bindings(ctx, p->gbuf, files, seq_cache, file_count);
    }
    if (seq_cache) {
        for (int i = 0; i < file_count; i++) {
            if (seq_cache[i]) {
                cbm_free_result(seq_cache[i]);
            }
        }
        free(seq_cache);
        ctx->result_cache = NULL;
    }
    /* Release the lsp_cross pass's shared registries only now: resolved_calls
     * borrowed registry-owned strings that the calls pass read above. The
     * module-QN strings the registries borrow (parked on the ctx by the pass
     * for exactly this lifetime) go with them. */
    if (ctx->seq_cross_arena_live) {
        cbm_arena_destroy(&ctx->seq_cross_arena);
        ctx->seq_cross_arena_live = false;
    }
    if (ctx->seq_cross_def_modules) {
        for (int i = 0; i < ctx->seq_cross_def_module_count; i++) {
            free(ctx->seq_cross_def_modules[i]);
        }
        free(ctx->seq_cross_def_modules);
        ctx->seq_cross_def_modules = NULL;
        ctx->seq_cross_def_module_count = 0;
    }
    /* Destroy this thread's TLS parser: the sequential path parses on the
     * CALLING thread (usually main), and a parser left alive here was
     * allocated in the current tree-sitter allocator epoch. A later
     * parallel run switches the global ts allocator to the slab
     * (cbm_slab_install); destroying the stale parser then frees
     * mimalloc-epoch memory through slab_free -> plain free() and libmalloc
     * aborts — the #773 second-index SIGABRT. */
    cbm_destroy_thread_parser();
    /* ObjectScript: free the macro / return-type tables built for this run. */
    if (ctx->macro_table) {
        cbm_macro_table_free((CBMMacroTable *)ctx->macro_table);
        ctx->macro_table = NULL;
    }
    if (ctx->return_type_table) {
        for (int i = 0; i < ctx->return_type_table->count; i++) {
            free((void *)ctx->return_type_table->entries[i].return_type);
        }
        free((void *)ctx->return_type_table);
        ctx->return_type_table = NULL;
    }
    return rc;
}

/* Run the parallel pipeline path: extract, registry, resolve, infra, k8s. */
static int run_parallel_pipeline(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                                 const cbm_file_info_t *files, int file_count, int worker_count,
                                 struct timespec *t) {
    cbm_log_info("pipeline.mode", "mode", "parallel", "workers", itoa_buf(worker_count), "files",
                 itoa_buf(file_count));
    _Atomic int64_t shared_ids;
    atomic_init(&shared_ids, cbm_gbuf_next_id(p->gbuf));
    CBMFileResult **cache = (CBMFileResult **)calloc(file_count, sizeof(CBMFileResult *));
    if (!cache) {
        cbm_log_error("pipeline.err", "phase", "cache_alloc");
        return CBM_NOT_FOUND;
    }
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    /* This driver is the spill owner: every consumer below reads the cache
     * through cbm_pipeline_result_acquire() and the store is closed here. */
    ctx->spill_allowed = true;
    int rc = cbm_parallel_extract(ctx, files, file_count, cache, &shared_ids, worker_count);
    cbm_log_info("pass.timing", "pass", "parallel_extract", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)));
    pipeline_phase_mark("parallel_extract");
    log_result_arenas("post_extract", cache, file_count);
    if (rc != 0 || check_cancel(p)) {
        for (int i = 0; i < file_count; i++) {
            cbm_free_result(cache[i]);
        }
        free(cache);
        cbm_pipeline_spill_close(ctx);
        return rc != 0 ? rc : CBM_NOT_FOUND;
    }
    cbm_pipeline_sync_next_id(p->gbuf, &shared_ids);
    /* extract -> registry handoff: return the extract phase's freed-but-retained
     * allocator pages to the OS before registry_build allocates. On a 2x Linux
     * index the extract peak holds ~13 GB of reclaimable pages (peak_mb 20.7 vs
     * live rss_mb 7); not returning them pushed the process over the system
     * memory-pressure threshold and got it SIGKILLed at registry entry. */
    cbm_mem_collect();
    cbm_log_info("mem.collect", "phase", "post_extract", "rss_mb",
                 itoa_buf((int)(cbm_mem_rss() / (1024 * 1024))));
    cbm_rust_scope_begin(ctx, files, file_count, cache);
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    rc = cbm_build_registry_from_cache(ctx, files, file_count, cache);
    cbm_log_info("pass.timing", "pass", "registry_build", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)));
    pipeline_phase_mark("registry_build");
    if (rc != 0 || check_cancel(p)) {
        cbm_rust_scope_end(ctx);
        for (int i = 0; i < file_count; i++) {
            if (cache[i]) {
                cbm_free_result(cache[i]);
            }
        }
        free(cache);
        cbm_pipeline_spill_close(ctx);
        return rc != 0 ? rc : CBM_NOT_FOUND;
    }
    /* Registry consumers may materialize serial nodes (Channel, EnvVar, and
     * future carrier-derived resources) after parallel extraction established
     * the shared allocator watermark. Advance the atomic allocator before
     * resolve workers resume; otherwise their IDs and the later next-id reset
     * can collide with those nodes and orphan freshly inserted edges. */
    int64_t registry_next_id = cbm_gbuf_next_id(p->gbuf);
    if (registry_next_id > atomic_load(&shared_ids)) {
        atomic_store(&shared_ids, registry_next_id);
    }
    /* The shared layer's scope (site_bind.h): every file is extracted and
     * its IMPORTS made; built once, sealed before the resolve workers start,
     * freed after them. Mirrors pass_definitions.c on the sequential route. */
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    ctx->site_scope =
        cbm_pipeline_site_scope_build(ctx, files, file_count, cache, NULL, 0, NULL, 0);
    if (ctx->site_scope) {
        cbm_log_info("pass.timing", "pass", "site_scope", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(*t)));
    }
    /* Cross-file LSP precondition: build a project-wide CBMLSPDef[]
     * once. The fused resolve_worker invokes cbm_pxc_run_one(_ts) per
     * file using these defs + the file's IMPORTS map, so cross-file
     * type-resolved CALLS land in result->resolved_calls before the
     * CALLS-edge emission. This replaces the old sequential
     * cbm_pipeline_pass_lsp_cross pass which re-read every source from
     * disk and re-parsed every tree on a single thread (~520s on
     * kubernetes). Soft-failure: NULL all_defs / NULL def_modules just
     * mean cross-file LSP no-ops; per-file LSP already ran during
     * extract. */
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    /* Cross-file LSP (type-aware call/usage resolution across files) — the
     * most expensive phase. CBM_DISABLE_LSP_CROSS=1 opts out (it can SIGSEGV
     * on large TS projects — see #340/#344); with cross-LSP off, all_defs
     * stays NULL and the fused resolver simply no-ops cross-file resolution
     * (per-file LSP already ran during extract). */
    char cbm_lsp_cross_env[CBM_SZ_16];
    const bool run_cross_lsp = cbm_safe_getenv("CBM_DISABLE_LSP_CROSS", cbm_lsp_cross_env,
                                               sizeof(cbm_lsp_cross_env), NULL) == NULL;
    if (!run_cross_lsp) {
        cbm_log_info("lsp_cross.skipped", "reason", "CBM_DISABLE_LSP_CROSS env set");
    }
    char **def_modules = NULL;
    int def_count = 0;
    CBMLSPDef *all_defs = NULL;
    int *def_starts = NULL;
    CBMModuleDefIndex *module_def_index = NULL;
    /* The collected defs own their strings in this arena (results may be on
     * disk by now); the per-language cross registries share it. */
    CBMArena cross_lsp_arena;
    cbm_arena_init(&cross_lsp_arena);
    const cbm_pxc_packages_t *packages = NULL; /* the run's package table, in the same arena */
    CBM_PROF_START(t_collect_defs);
    if (run_cross_lsp) {
        def_modules = (char **)calloc((size_t)file_count, sizeof(char *));
        def_starts = (int *)calloc((size_t)file_count + 1, sizeof(int));
        all_defs = def_modules
                       ? cbm_pxc_collect_all_defs_ex(ctx, &cross_lsp_arena, cache, files,
                                                     file_count, ctx->project_name, def_modules,
                                                     &def_count, def_starts, &packages)
                       : NULL;
    }
    if (def_count == CBM_PXC_DEFS_OVER_BUDGET) {
        rc = CBM_PIPELINE_ABORT_OVER_BUDGET;
        goto cross_lsp_cleanup;
    }
    if (def_count < 0) {
        atomic_store(&ctx->test_declarations_failed, 1);
        def_count = 0; /* keep metric counts valid; the fatal latch survives */
    }
    CBM_PROF_END_N("lsp_cross_prepare", "1_collect_all_defs", t_collect_defs, def_count);
    /* Serialize per-file LSP surfaces NOW — the result cache dies with this
     * pass, and the rows are what lets an incremental run detect body-only
     * edits and rehydrate cross registries without re-parsing the world.
     * Failure only degrades: no rows → the incremental route full-rebuilds. */
    CBM_PROF_START(t_surfaces);
    if (ctx->pipeline && all_defs && def_starts) {
        cbm_lsp_surface_row_t *surface_rows = NULL;
        int surface_count = 0;
        if (cbm_lsp_surface_build_rows(ctx, ctx->project_name, cache, files, file_count, all_defs,
                                       def_starts, &surface_rows, &surface_count) == 0) {
            cbm_pipeline_set_lsp_surfaces(ctx->pipeline, surface_rows, surface_count);
        } else {
            cbm_log_warn("lsp_surface.serialize_failed", "files", itoa_buf(file_count));
        }
    }
    CBM_PROF_END_N("lsp_cross_prepare", "2_surface_rows", t_surfaces, file_count);
    cbm_pxc_reconcile_cpp_namespace_defs(ctx->gbuf, all_defs, def_count);
    /* Tier 2 full: pre-build each engine's shared cross-LSP registry (the
     * engine table, pass_lsp_cross.c). Built ONCE here; shared READ-ONLY
     * across all files of that engine's languages during resolve. Per-file
     * work is then: parse + AST walk + O(1) lookups — no registry build, no
     * Phase 1b mutations. An engine without one (Kotlin in a run without
     * Kotlin definitions, whose builder returns none) takes the per-file
     * path. Rust's is lazy: built on the first NULL-filter rust file (the
     * amplifier files) inside cbm_parallel_resolve — repos whose rust files
     * all filter to subsets never pay the build/RSS. */
    CBMCrossLspRegistries cross_registries;
    memset(&cross_registries, 0, sizeof(cross_registries));
    cross_registries.ctx = ctx;
    cross_registries.packages = packages;
    if (all_defs) {
        /* Per-builder split of lsp_cross_prepare — attributes a slow prepare to
         * ONE engine instead of re-diagnosing the whole pass (the cs builder
         * hid ~140 s behind the pass total, #1669 follow-up). */
        for (int engine = 0; engine < cbm_pxc_engine_count(); engine++) {
            struct timespec t_b;
            cbm_clock_gettime(CLOCK_MONOTONIC, &t_b);
            if (cbm_pxc_build_engine_registry(engine, &cross_lsp_arena, all_defs, def_count,
                                              &cross_registries)) {
                cbm_log_info("lsp_cross_prepare.builder", "engine", cbm_pxc_engine_name(engine),
                             "elapsed_ms", itoa_buf((int)elapsed_ms(t_b)));
            }
        }
    }
    /* Build inverted index: module_qn → defs after shared registries finish so
     * project-wide annotations set during registry build (such as C++ out-of-line
     * cpp_decl_owner_qn from cbm_c_resolve_out_of_line_methods, #3476) are
     * visible to the filter, matching pipeline_incremental.c. */
    CBM_PROF_START(t_module_index);
    module_def_index = all_defs ? cbm_pxc_build_module_def_index(all_defs, def_count) : NULL;
    CBM_PROF_END_N("lsp_cross_prepare", "3_module_def_index", t_module_index, def_count);
    cbm_log_info("pass.timing", "pass", "lsp_cross_prepare", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)));
    pipeline_phase_mark("lsp_cross_prepare");
    /* Doc-comment references resolve beside CALLS in the resolve workers;
     * their indexes need every file's scope and the complete node set. */
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    cbm_doclinks_begin(ctx, files, file_count, cache);
    cbm_log_info("pass.timing", "pass", "doc_links_prepare", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)));
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    rc = cbm_parallel_resolve(ctx, files, file_count, cache, &shared_ids, worker_count, all_defs,
                              def_count, def_modules, module_def_index, &cross_registries);
    cbm_doclinks_end(ctx);
    cbm_log_info("pass.timing", "pass", "parallel_resolve", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)));
    pipeline_phase_mark("parallel_resolve");
    log_result_arenas("post_resolve", cache, file_count);
cross_lsp_cleanup:
    /* Freed here, not after the resolve: the over-budget jump above skips the
     * resolve, and the scope is built before that jump. */
    cbm_pipeline_site_scope_free(ctx->site_scope);
    ctx->site_scope = NULL;
    cbm_rust_scope_end(ctx);
    if (rc == CBM_PIPELINE_ABORT_OVER_BUDGET) {
        cbm_log_error("mem.budget.exceeded", "phase", "lsp_cross_prepare", "action", "fail_whole");
    }
    free(def_starts);
    cbm_pxc_free_module_def_index(module_def_index);
    cbm_arena_destroy(&cross_lsp_arena); /* releases all per-lang registries */
    free(all_defs);
    if (def_modules) {
        for (int i = 0; i < file_count; i++) {
            free(def_modules[i]);
        }
        free(def_modules);
    }
    cbm_pipeline_sync_next_id(p->gbuf, &shared_ids);
    if (rc == 0) {
        /* The post-resolve step's calls slot, as the sequential path and the
         * incremental repair run it (#2945: Depends() on this path too). */
        ctx->result_cache = cache;
        cbm_pipeline_post_resolve_calls(ctx, files, file_count);
        ctx->result_cache = NULL;
        cbm_pipeline_extract_infra_routes(ctx, p->gbuf, files, cache, file_count);
        cbm_pipeline_process_infra_bindings(ctx, p->gbuf, files, cache, file_count);
    }
    for (int i = 0; i < file_count; i++) {
        if (cache[i]) {
            cbm_free_result(cache[i]);
        }
    }
    free(cache);
    cbm_pipeline_spill_close(ctx);
    if (rc != 0) {
        return rc;
    }
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    cbm_pipeline_pass_k8s(ctx, files, file_count);
    cbm_log_info("pass.timing", "pass", "k8s", "elapsed_ms", itoa_buf((int)elapsed_ms(*t)));
    pipeline_phase_mark("k8s");
    return check_cancel(p) ? CBM_NOT_FOUND : 0;
}

static size_t stage_root_length(const char *path);

/* Move a legacy ADR row (pre-sidecar, still in the graph DB's project_summaries)
 * into the "<db>.adr.db" sidecar BEFORE a reindex unlinks the old generation —
 * otherwise the row is lost on an upgrade whose first action is a full/format
 * reindex. Read-only on the graph DB (migration writes only the sidecar, on its
 * own connection). One-time via the sidecar's marker; a no-op when there is no
 * legacy row. Returns true on success (safe to delete), false to preserve. */
static bool adr_migrate_before_delete(const char *db_path) {
    /* `db_path` in routing is a staging copy; the live generation (and the
     * sidecar the reader looks for) is keyed to the FINAL path — the staging
     * suffix stripped. Migrate against that, so the ADR lands in
     * "<final>.adr.db", not a discarded stage's sidecar. */
    size_t root_len = stage_root_length(db_path);
    char final_path[4096];
    if (root_len >= sizeof(final_path)) {
        return false;
    }
    memcpy(final_path, db_path, root_len);
    final_path[root_len] = '\0';
    /* The live final DB must exist to carry a legacy ADR forward; if it does
     * not (a first index), there is nothing to migrate — succeed. But
     * cbm_store_open_path_query returns NULL on an open *failure* too, not only
     * a missing file, so only proceed when the file genuinely does not exist;
     * a real open failure must preserve-and-abort rather than publish over a
     * legacy ADR it never moved. */
    cbm_store_t *mig = cbm_store_open_path_query(final_path);
    if (!mig) {
        return !cbm_file_exists(final_path);
    }
    int rc = cbm_store_adr_migrate_once(mig);
    cbm_store_close(mig);
    return rc == CBM_STORE_OK;
}

static int remove_stage_files(const char *stage_path);

/* Copy the live generation into this run's stage: every route except the
 * live no-op works on that copy. A failed copy behaves as the eager copy it
 * replaces did: the stage files go (the name and its lock stay this run's,
 * the rebuilt generation is renamed over it later) and the run has no
 * previous generation, so it rebuilds in full. */
static void materialize_stage_backup(cbm_pipeline_t *p) {
    p->stage_backup_pending = false;
    p->backup_succeeded = cbm_store_backup_path(p->live_db_path, p->db_path) == CBM_STORE_OK;
    if (!p->backup_succeeded) {
        cbm_log_warn("pipeline.stage", "action", "backup_failed_full_rebuild", "path",
                     p->live_db_path);
        (void)remove_stage_files(p->db_path);
    }
    p->existing_generation = p->backup_succeeded;
}

/* The live generation is provably current: read-only, it passes the shallow
 * integrity and format checks the staged route applies to its copy, and the
 * exact semantic-manifest test the staged route would answer no-op with. A
 * copy of it would route to that no-op and publish the same database again,
 * so the run ends here with nothing copied, sealed or renamed. Any doubt
 * answers false and the run copies and routes exactly as before. */
static bool live_generation_current(cbm_pipeline_t *p, const cbm_file_hash_t *baseline_manifest,
                                    int baseline_count) {
    struct stat db_st;
    if (!p->live_db_path || stat(p->live_db_path, &db_st) != 0) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_query(p->live_db_path);
    if (!store) {
        return false;
    }
    int fmt = 0;
    bool current = cbm_store_check_integrity(store);
    if (current) {
        cbm_store_get_format_version(store, &fmt);
        current =
            fmt == CBM_INDEX_FORMAT_VERSION &&
            cbm_pipeline_incremental_generation_exact(p, store, baseline_manifest, baseline_count);
    }
    cbm_store_close(store);
    return current;
}

/* Route an existing generation. Full rebuilds never delete the live DB here:
 * publication owns the eventual atomic replacement after every pass and
 * metadata write has succeeded. */
static int try_incremental_or_delete_db(cbm_pipeline_t *p, cbm_file_info_t *files, int file_count,
                                        const cbm_file_hash_t *baseline_manifest,
                                        int baseline_count, bool force_full_on_mismatch) {
    if (p->stage_backup_pending) {
        if (live_generation_current(p, baseline_manifest, baseline_count)) {
            p->stage_backup_pending = false;
            p->live_noop = true;
            p->updated_in_place = true;
            cbm_log_info("pipeline.route", "path", "incremental_manifest", "generation", "live");
            cbm_log_info("incremental.noop", "reason", "semantic_manifest_equal", "generation",
                         "live");
            return 0;
        }
        materialize_stage_backup(p);
    }
    if (!p->existing_generation) {
        /* Nothing to be incremental against: a first index, or a
         * destination that could not be copied (already reported as
         * backup_failed_full_rebuild). The stage is an empty placeholder,
         * not a database, so it is not probed -- "invalid_existing_db"
         * stays reserved for a real copy that fails its integrity check. */
        cbm_log_info("pipeline.route", "path", "full", "reason",
                     p->final_existed ? "existing_db_backup_failed" : "no_existing_db");
        return CBM_PIPELINE_FORCE_FULL_REINDEX;
    }
    char *db_path = resolve_db_path(p);
    if (!db_path) {
        return CBM_PIPELINE_FORCE_FULL_REINDEX;
    }
    struct stat db_st;
    if (stat(db_path, &db_st) != 0) {
        free(db_path);
        return CBM_PIPELINE_FORCE_FULL_REINDEX;
    }
    cbm_store_t *check_store = cbm_store_open_path_query(db_path);
    bool valid = check_store && cbm_store_check_integrity(check_store);
    if (check_store) {
        cbm_store_close(check_store);
    }
    if (!valid) {
        cbm_log_warn("pipeline.route", "path", "full", "reason", "invalid_existing_db");
        free(db_path);
        return CBM_PIPELINE_FORCE_FULL_REINDEX;
    }

    cbm_store_t *fmt_store = cbm_store_open_path_query(db_path);
    int fmt = 0;
    if (fmt_store) {
        cbm_store_get_format_version(fmt_store, &fmt);
        cbm_store_close(fmt_store);
    }
    if (fmt != CBM_INDEX_FORMAT_VERSION) {
        cbm_log_info("pipeline.route", "path", "format_change_reindex", "stored_format",
                     itoa_buf(fmt));
        p->format_migration = true;
        /* Carry a legacy ADR into the sidecar before deleting the old graph DB;
         * preserve and abort if that fails, so the decision record is never lost
         * to a rebuild. The sidecar itself is untouched by cbm_remove_db_sidecars
         * (it strips only -wal/-shm/-journal). */
        if (!adr_migrate_before_delete(db_path)) {
            cbm_log_warn("pipeline.route", "reason", "adr_migrate_failed");
            free(db_path);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        (void)cbm_unlink(db_path);
        (void)cbm_remove_db_sidecars(db_path);
        free(db_path);
        return CBM_PIPELINE_FORCE_FULL_REINDEX;
    }

    cbm_log_info("pipeline.route", "path", "incremental_manifest");
    int rc = cbm_pipeline_run_incremental(p, db_path, files, file_count, baseline_manifest,
                                          baseline_count, force_full_on_mismatch);
    p->updated_in_place = rc == 0;
    /* Delete the existing generation ONLY when we are about to rebuild it.
     * On main this was guarded by an early `return rc` for the incremental
     * path; this function has no such early return, so the delete must be
     * conditional. Unconditionally removing it destroys the database on the
     * no-op and successful-incremental routes -- the pipeline reports success
     * while every later reader finds no store. */
    if (rc == CBM_PIPELINE_FORCE_FULL_REINDEX) {
        /* Carry a legacy ADR into the sidecar before deleting the old graph DB;
         * preserve and abort if that fails. The sidecar survives the delete
         * (cbm_remove_db_sidecars strips only -wal/-shm/-journal). */
        if (!adr_migrate_before_delete(db_path)) {
            cbm_log_warn("pipeline.route", "reason", "adr_migrate_failed");
            free(db_path);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        (void)cbm_unlink(db_path);
        (void)cbm_remove_db_sidecars(db_path);
    }
    free(db_path);
    return rc;
}

static const char *pipeline_mode_name(cbm_index_mode_t mode) {
    switch (mode) {
    case CBM_MODE_FULL:
        return "full";
    case CBM_MODE_MODERATE:
        return "moderate";
    case CBM_MODE_FAST:
        return "fast";
    default:
        return "unknown";
    }
}

static int pipeline_mode_coverage_rank(cbm_index_mode_t mode) {
    switch (mode) {
    case CBM_MODE_FULL:
        return 3;
    case CBM_MODE_MODERATE:
        return 2;
    case CBM_MODE_FAST:
        return 1;
    default:
        return 0;
    }
}

/* Index modes are additive: a cheaper run may refresh a fuller graph, but it
 * must never erase files that the cheaper discovery intentionally skips. The
 * exact-manifest pipeline therefore keeps the most comprehensive successfully
 * published mode and performs any changed rebuild at that coverage level. */
static bool promote_mode_to_existing_coverage(cbm_pipeline_t *p) {
    if (!p || !p->project_name) {
        return false;
    }
    /* Until routing copies it, the stage is an empty placeholder: the
     * coverage the copy would carry is read from the live generation. */
    char *resolved = p->stage_backup_pending ? NULL : resolve_db_path(p);
    const char *db_path = p->stage_backup_pending ? p->live_db_path : resolved;
    if (!db_path) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_query(db_path);
    free(resolved);
    if (!store) {
        return false;
    }
    bool promoted = false;
    cbm_coverage_meta_t meta = {0};
    if (cbm_store_coverage_meta_get(store, p->project_name, &meta) == CBM_STORE_OK &&
        meta.index_mode) {
        cbm_index_mode_t stored_mode = p->mode;
        if (strcmp(meta.index_mode, "full") == 0) {
            stored_mode = CBM_MODE_FULL;
        } else if (strcmp(meta.index_mode, "moderate") == 0) {
            stored_mode = CBM_MODE_MODERATE;
        } else if (strcmp(meta.index_mode, "fast") == 0) {
            stored_mode = CBM_MODE_FAST;
        }
        if (pipeline_mode_coverage_rank(stored_mode) > pipeline_mode_coverage_rank(p->mode)) {
            cbm_log_info("pipeline.mode", "requested", pipeline_mode_name(p->mode), "effective",
                         pipeline_mode_name(stored_mode), "reason", "preserve_existing_coverage");
            p->mode = stored_mode;
            promoted = true;
        }
    }
    cbm_store_coverage_meta_clear(&meta);
    cbm_store_close(store);
    return promoted;
}

/* Defined below, next to the other publication helpers. */
static char *create_staging_path(const char *final_path);
static char *create_staging_path_impl(const char *final_path, cbm_pipeline_t *frozen);
static int publish_staged_impl(char *path, const cbm_pipeline_generation_t *generation,
                               bool fts_wholesale, bool healthy, cbm_pipeline_t *frozen);
static int finalize_staged_impl(char *path, const char *destination, atomic_int *cancelled,
                                bool healthy, cbm_pipeline_t *frozen);

static void frozen_cleanup_note(cbm_pipeline_t *p, int status) {
    if (p && p->frozen && status != 0)
        p->frozen->failure = CBM_PIPELINE_FROZEN_IO;
}

/* ── Stage ownership (#1839) ─────────────────────────────────────
 *
 * A stage used to be recognisable only by its name: the mkstemp descriptor
 * was closed at once and nothing marked who was writing it. A worker killed
 * mid-run (the daemon cancels with SIGTERM then SIGKILL after one second of
 * grace, which a gigabyte backup or clone never finishes inside) left its
 * full-size stage behind forever, and no later run could tell a dead stage
 * from a live one -- so none tried.
 *
 * Ownership is now an exclusive kernel lock on the sidecar "<stage>.lock",
 * held from minting until the stage is discarded or renamed into place. The
 * kernel releases it on any death, so "can I take this lock?" is exactly
 * "is this stage dead?" -- no pid, no mtime, no grace period. The lock lives
 * on a sidecar rather than the stage itself because on macOS an flock on a
 * file conflicts with SQLite's fcntl byte locks on that same file.
 *
 * The stage path is passed around as a plain string through publish and
 * finalize, so the descriptor is kept in this per-process registry keyed by
 * path, and released by the same helpers that remove the file. */
typedef struct stage_owner {
    char *stage_path;
    int lock_fd;
    struct stage_owner *next;
} stage_owner_t;

static stage_owner_t *g_stage_owners = NULL;
static atomic_flag g_stage_owners_spin = ATOMIC_FLAG_INIT;

static void stage_owners_lock(void) {
    while (atomic_flag_test_and_set_explicit(&g_stage_owners_spin, memory_order_acquire)) {}
}

static void stage_owners_unlock(void) {
    atomic_flag_clear_explicit(&g_stage_owners_spin, memory_order_release);
}

static char *stage_lock_sidecar_path(const char *stage_path) {
    static const char suffix[] = ".lock";
    size_t len = strlen(stage_path);
    if (len > SIZE_MAX - sizeof(suffix)) {
        return NULL;
    }
    char *sidecar = (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, len + sizeof(suffix));
    if (!sidecar) {
        return NULL;
    }
    memcpy(sidecar, stage_path, len);
    memcpy(sidecar + len, suffix, sizeof(suffix));
    return sidecar;
}

int cbm_pipeline_stage_lock_hold(const char *stage_path) {
    if (!stage_path) {
        return -1;
    }
    char *sidecar = stage_lock_sidecar_path(stage_path);
    if (!sidecar) {
        return -1;
    }
    int fd = cbm_lockfile_open(sidecar, true);
    cbm_free(CBM_MEM_CLASS_OTHER, sidecar);
    return fd;
}

void cbm_pipeline_stage_lock_drop(const char *stage_path, int lock_fd) {
    if (!stage_path || lock_fd < 0) {
        return;
    }
    char *sidecar = stage_lock_sidecar_path(stage_path);
    /* Close before unlinking: Windows refuses to delete an open file. The
     * sidecar exists unlocked for that instant, but by every drop the stage
     * itself is already gone (discarded or renamed), so there is nothing a
     * sweeper could take from us. */
    cbm_lockfile_close(lock_fd);
    if (sidecar) {
        (void)cbm_unlink(sidecar);
        cbm_free(CBM_MEM_CLASS_OTHER, sidecar);
    }
}

static int stage_lock_drop_checked(const char *path, int fd) {
    char *sidecar = stage_lock_sidecar_path(path);
    cbm_pipeline_stage_lock_drop(path, fd);
    if (!sidecar)
        return CBM_NOT_FOUND;
    cbm_path_info_t info;
    bool absent = cbm_path_info_utf8(sidecar, &info) == CBM_PATH_INFO_ABSENT;
    cbm_free(CBM_MEM_CLASS_OTHER, sidecar);
    return absent ? 0 : CBM_NOT_FOUND;
}

/* Record an already-held stage lock in the per-process owner table, keyed by
 * path so publish/finalize/discard can release it later. On success the table
 * owns lock_fd; on failure the caller still does and must drop it.
 *
 * The lock must ALREADY be held: create_staging_path() takes it before the
 * stage's main file is created (so the file is never visible on disk without
 * its lock), then hands the descriptor here. Re-taking the lock in this helper
 * would self-conflict -- both flock() and Windows _SH_DENYRW deny a second
 * acquire of the same sidecar even from this same process. */
static bool stage_owner_adopt(const char *stage_path, int lock_fd) {
    stage_owner_t *owner = (stage_owner_t *)malloc(sizeof(*owner));
    char *path_copy = strdup(stage_path);
    if (!owner || !path_copy) {
        free(owner);
        free(path_copy);
        return false;
    }
    owner->stage_path = path_copy;
    owner->lock_fd = lock_fd;
    stage_owners_lock();
    owner->next = g_stage_owners;
    g_stage_owners = owner;
    stage_owners_unlock();
    return true;
}

/* Release ownership of a stage that no longer exists under this name. A path
 * this process never registered is a no-op. */
static int stage_owner_release(const char *stage_path) {
    if (!stage_path)
        return 0;
    stage_owner_t *found = NULL;
    stage_owners_lock();
    for (stage_owner_t **link = &g_stage_owners; *link; link = &(*link)->next) {
        if (strcmp((*link)->stage_path, stage_path) == 0) {
            found = *link;
            *link = found->next;
            break;
        }
    }
    stage_owners_unlock();
    if (!found)
        return 0;
    int rc = stage_lock_drop_checked(found->stage_path, found->lock_fd);
    free(found->stage_path);
    free(found);
    return rc;
}

/* Remove only owned stage files; status is consumed by the frozen path. */
static int remove_stage_files(const char *stage_path) {
    int rc = cbm_unlink(stage_path);
    if (rc != 0) {
        cbm_path_info_t info;
        rc = cbm_path_info_utf8(stage_path, &info) == CBM_PATH_INFO_ABSENT ? 0 : CBM_NOT_FOUND;
    }
    int sidecars = cbm_remove_db_sidecars(stage_path);
    return rc == 0 && sidecars == 0 ? 0 : CBM_NOT_FOUND;
}

static int discard_generation_stage(const char *stage_path) {
    if (!stage_path)
        return 0;
    int rc = remove_stage_files(stage_path);
    int release = stage_owner_release(stage_path);
    return rc == 0 && release == 0 ? 0 : CBM_NOT_FOUND;
}

static void discard_generation_frozen(const char *path, cbm_pipeline_t *frozen) {
    frozen_cleanup_note(frozen, discard_generation_stage(path));
}

typedef struct {
    bool quarantined;
    char backup_path[CBM_SZ_4K];
} cbm_replacement_prepare_t;

static int replacement_sidecar_path(char *out, size_t out_size, const char *base,
                                    const char *suffix) {
    int n = snprintf(out, out_size, "%s%s", base, suffix);
    return n > 0 && (size_t)n < out_size ? 0 : CBM_PIPELINE_PERSIST_FAILED;
}

static bool replacement_path_exists(const char *path) {
    cbm_path_info_t info;
    return cbm_path_info_utf8(path, &info) == 0;
}

static int rollback_quarantined_generation(const char *db_path,
                                           cbm_replacement_prepare_t *prepared) {
    if (!prepared || !prepared->quarantined) {
        return 0;
    }
    static const char *const suffixes[] = {"-wal", "-shm"};
    if (cbm_rename_noreplace(prepared->backup_path, db_path) != 0) {
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
        char source[CBM_SZ_4K];
        char destination[CBM_SZ_4K];
        if (replacement_sidecar_path(source, sizeof(source), prepared->backup_path, suffixes[i]) !=
                0 ||
            replacement_sidecar_path(destination, sizeof(destination), db_path, suffixes[i]) != 0) {
            return CBM_PIPELINE_PERSIST_FAILED;
        }
        if (replacement_path_exists(source) && cbm_rename_noreplace(source, destination) != 0) {
            return CBM_PIPELINE_PERSIST_FAILED;
        }
    }
    prepared->quarantined = false;
    prepared->backup_path[0] = '\0';
    return 0;
}

static int quarantine_existing_generation(const char *db_path,
                                          cbm_replacement_prepare_t *prepared) {
    if (!db_path || !prepared) {
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    static const char *const suffixes[] = {"-wal", "-shm"};
    char candidate[CBM_SZ_4K];
    for (int attempt = 0; attempt < 10000; attempt++) {
        int n = attempt == 0
                    ? snprintf(candidate, sizeof(candidate), "%s.corrupt", db_path)
                    : snprintf(candidate, sizeof(candidate), "%s.corrupt.%d", db_path, attempt);
        if (n <= 0 || (size_t)n >= sizeof(candidate)) {
            return CBM_PIPELINE_PERSIST_FAILED;
        }
        bool available = !replacement_path_exists(candidate);
        for (size_t i = 0; available && i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
            char candidate_sidecar[CBM_SZ_4K];
            if (replacement_sidecar_path(candidate_sidecar, sizeof(candidate_sidecar), candidate,
                                         suffixes[i]) != 0) {
                return CBM_PIPELINE_PERSIST_FAILED;
            }
            available = !replacement_path_exists(candidate_sidecar);
        }
        if (!available) {
            continue;
        }
        if (cbm_rename_noreplace(db_path, candidate) != 0) {
            if (replacement_path_exists(candidate)) {
                continue;
            }
            return CBM_PIPELINE_PERSIST_FAILED;
        }

        snprintf(prepared->backup_path, sizeof(prepared->backup_path), "%s", candidate);
        prepared->quarantined = true;
        for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
            char source[CBM_SZ_4K];
            char destination[CBM_SZ_4K];
            if (replacement_sidecar_path(source, sizeof(source), db_path, suffixes[i]) != 0 ||
                replacement_sidecar_path(destination, sizeof(destination), candidate,
                                         suffixes[i]) != 0) {
                (void)rollback_quarantined_generation(db_path, prepared);
                return CBM_PIPELINE_PERSIST_FAILED;
            }
            if (replacement_path_exists(source) && cbm_rename_noreplace(source, destination) != 0) {
                (void)rollback_quarantined_generation(db_path, prepared);
                return CBM_PIPELINE_PERSIST_FAILED;
            }
        }
        return 0;
    }
    return CBM_PIPELINE_PERSIST_FAILED;
}

/* `quarantine_invalid` separates the two callers, which own very different
 * destinations. The publishing wrapper passes true: its destination is the
 * user's live database, and bytes that are not a readable database are the only
 * evidence of what went wrong, so they are moved aside rather than overwritten.
 * publish_generation passes false: its destination is a private staging file
 * this process created moments ago, so an unreadable one is our own debris --
 * parking that under a .corrupt name leaves a file in the database directory
 * that nothing ever collects and that no one can interpret. */
static int prepare_existing_generation_for_replace(const char *db_path,
                                                   cbm_replacement_prepare_t *prepared,
                                                   bool quarantine_invalid) {
    if (!prepared) {
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    memset(prepared, 0, sizeof(*prepared));
    /* Every failure edge below logs before returning: a silent PERSIST_FAILED
     * surfaces to the user as "Pipeline failed. Check repo_path ..." -- blaming
     * a repo that indexed perfectly for a destination-side replacement fault. */
    cbm_path_info_t info;
    if (cbm_path_info_utf8(db_path, &info) == 0) {
        if (!info.is_regular || info.is_symlink) {
            cbm_log_error("finalize.prepare_failed", "reason", "destination_not_regular", "path",
                          db_path);
            return CBM_PIPELINE_PERSIST_FAILED;
        }
        int seal_rc = cbm_store_seal_existing_path_for_replace(db_path);
        if (seal_rc == CBM_STORE_NOT_FOUND) {
            if (!quarantine_invalid) {
                (void)cbm_unlink(db_path);
                if (cbm_remove_db_sidecars(db_path) != 0) {
                    cbm_log_error("finalize.prepare_failed", "reason",
                                  "invalid_destination_sidecar_cleanup", "path", db_path);
                    return CBM_PIPELINE_PERSIST_FAILED;
                }
                return 0;
            }
            return quarantine_existing_generation(db_path, prepared);
        }
        if (seal_rc != CBM_STORE_OK) {
            char seal_text[16];
            (void)snprintf(seal_text, sizeof(seal_text), "%d", seal_rc);
            cbm_log_error("finalize.prepare_failed", "reason", "seal_existing", "rc", seal_text,
                          "path", db_path);
            return CBM_PIPELINE_PERSIST_FAILED;
        }
    }
    if (cbm_remove_db_sidecars(db_path) != 0) {
        char errno_text[16];
        (void)snprintf(errno_text, sizeof(errno_text), "%d", errno);
        cbm_log_error("finalize.prepare_failed", "reason", "sidecar_cleanup", "errno", errno_text,
                      "path", db_path);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    return 0;
}

static int publish_generation_impl(const cbm_pipeline_generation_t *generation,
                                   cbm_pipeline_t *frozen) {
    if (!generation || !generation->gbuf || !generation->final_db_path || !generation->project ||
        generation->manifest_count < 0 ||
        (generation->manifest_count > 0 && !generation->manifest) ||
        generation->coverage_count < 0 ||
        (generation->coverage_count > 0 && !generation->coverage)) {
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    if (generation->cancelled && atomic_load(generation->cancelled)) {
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    /* The staging name must be unpredictable and created exclusively. It used
     * to be "<db>.stage.<pid>.<counter>", which any other process can compute
     * in advance; this path is then unlinked and written, so in a
     * world-writable database directory an attacker could land a symlink in
     * the window between the two and have us clobber the target. Sharing the
     * mkstemp-based helper the other staging site already uses closes that:
     * O_EXCL creation means we only ever write a file we made ourselves.
     *
     * The old unlink-first step goes with it. It existed to clear a leftover
     * file at a name we might reuse; a freshly minted name cannot collide,
     * and its sidecars cannot pre-exist either. */
    char *stage_path = create_staging_path_impl(generation->final_db_path, frozen);
    if (!stage_path) {
        return CBM_PIPELINE_PERSIST_FAILED;
    }

    int dump_rc = cbm_gbuf_dump_to_sqlite(generation->gbuf, stage_path);
    if (dump_rc != 0) {
        discard_generation_frozen(stage_path, frozen);
        free(stage_path);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (cbm_pipeline_persist_test_take_failure_after_stage_dump()) {
        discard_generation_frozen(stage_path, frozen);
        free(stage_path);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
#endif
    if (generation->cancelled && atomic_load(generation->cancelled)) {
        discard_generation_frozen(stage_path, frozen);
        free(stage_path);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    return publish_staged_impl(stage_path, generation, true, false, frozen);
}

/* Write the generation's doc_link_unresolved rows (plus the error marker when
 * the doc-link layer failed). */
static int publish_doc_links(cbm_store_t *store, const cbm_pipeline_generation_t *generation) {
    if (!generation->doc_links_failed) {
        return cbm_store_doc_links_replace(store, generation->project, generation->doc_link_rows,
                                           generation->doc_link_row_count);
    }
    cbm_log_error("doc_links.error", "phase", "publish", "reason", "layer_failed", "project",
                  generation->project);
    int n = generation->doc_link_row_count;
    cbm_doc_link_row_t *rows = (cbm_doc_link_row_t *)cbm_alloc(
        CBM_MEM_CLASS_STORE, (size_t)(n + SKIP_ONE) * sizeof(*rows));
    if (!rows) {
        return CBM_STORE_ERR;
    }
    if (n > 0) {
        memcpy(rows, generation->doc_link_rows, (size_t)n * sizeof(*rows));
    }
    rows[n] = (cbm_doc_link_row_t){
        .rel_path = "", .line = 0, .syntax = "", .raw = "doc-link layer failed", .reason = "error"};
    int rc = cbm_store_doc_links_replace(store, generation->project, rows, n + SKIP_ONE);
    cbm_free(CBM_MEM_CLASS_STORE, rows); /* the array only: the strings are borrowed */
    return rc;
}

/* Complete and publish an already-materialized staging database: metadata
 * writes, FTS policy, integrity, seal, then the shared finalize leg. Takes
 * ownership of stage_path (frees it on every path). fts_wholesale selects
 * the dump path's delete-all-and-rebuild; the delta path passes false
 * because its patch step already wrote row-level FTS inserts for exactly
 * the nodes it created. */
static int publish_staged_impl(char *stage_path, const cbm_pipeline_generation_t *generation,
                               bool fts_wholesale, bool destination_known_healthy,
                               cbm_pipeline_t *frozen) {
    struct timespec t_pub;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    cbm_store_t *store = cbm_store_open_path(stage_path);
    if (!store) {
        discard_generation_frozen(stage_path, frozen);
        free(stage_path);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    /* No synchronous=FULL for these writes (#1419): the stage is private until
     * the atomic rename and a crash discards it, so an fsync per WAL commit
     * protects nothing here. The store's NORMAL level is SQLite's
     * corruption-safe setting under WAL, and cbm_store_seal_for_atomic_publish()
     * raises this connection to FULL for the checkpoint that makes the
     * published file durable. */
    bool ok = cbm_store_delete_file_hashes(store, generation->project) == CBM_STORE_OK &&
              cbm_store_upsert_file_hash_batch(store, generation->manifest,
                                               generation->manifest_count) == CBM_STORE_OK;
    /* LSP surfaces belong to the generation: written inside the same staging
     * store, before the atomic rename, so graph and surface data can never
     * publish separately. The delete guards the incremental path, whose
     * staging DB starts as a copy of the previous generation. */
    /* surfaces_in_place: the delta patch already upserted exactly the
     * repaired files' rows and deleted the purged ones inside its own
     * transaction; rewriting every row here would be the single largest
     * block of a delta publish at scale. */
    if (ok && !generation->surfaces_in_place) {
        ok = cbm_store_delete_lsp_surfaces(store, generation->project) == CBM_STORE_OK &&
             cbm_store_upsert_lsp_surface_batch(store, generation->surface_rows,
                                                generation->surface_row_count) == CBM_STORE_OK;
    }
    /* ADRs are NOT written here: they live in the "<db>.adr.db" sidecar, which
     * this rebuild never touches, so there is nothing to re-apply. */
    /* Doc -> code candidates belong to the generation too: replaced inside
     * the staging store (the table is created here), so a reader never sees
     * candidates of another graph. */
    if (ok && !generation->doc_candidates_in_place) {
        ok =
            cbm_store_doc_candidates_replace(store, generation->project, generation->doc_candidates,
                                             generation->doc_candidate_count) == CBM_STORE_OK;
    }

    if (ok) {
        ok = cbm_store_set_format_version(store, CBM_INDEX_FORMAT_VERSION) == CBM_STORE_OK;
    }

    cbm_log_info("publish.timing", "block", "writes", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);

    cbm_project_t project_info = {0};
    bool have_project_info =
        cbm_store_get_project(store, generation->project, &project_info) == CBM_STORE_OK;
    cbm_log_info("publish.timing", "block", "get_project", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    cbm_coverage_meta_t meta = generation->coverage_meta;
    meta.generation = have_project_info ? project_info.indexed_at : NULL;
    meta.coverage_version = CBM_SEMANTIC_INDEX_VERSION;
    meta.hash_records_complete = true;
    if (!have_project_info ||
        cbm_store_coverage_replace_ex(store, generation->project, generation->coverage,
                                      generation->coverage_count, &meta) != CBM_STORE_OK) {
        ok = false;
    }
    if (have_project_info) {
        cbm_project_free_fields(&project_info);
    }
    cbm_log_info("publish.timing", "block", "coverage_replace", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    /* Unresolved doc-comment references belong to the generation, like its
     * coverage rows. A failed doc-link layer is recorded as an error marker
     * row (rel_path "", reason "error") so index_status can say so. */
    if (ok && publish_doc_links(store, generation) != CBM_STORE_OK) {
        ok = false;
    }
    cbm_log_info("publish.timing", "block", "doc_links", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    /* The column list lives in cbm_store_fts_rebuild() alone — see the delta
     * merge, which must index the SAME columns or prose goes missing on the
     * warm path while a full reindex looks perfect. */
    if (fts_wholesale && cbm_store_fts_rebuild(store, NULL, 0) != CBM_STORE_OK) {
        ok = false;
    }
    cbm_log_info("publish.timing", "block", "fts", "elapsed_ms", itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    /* This is the shared commit tail for complete rebuilds and isolated
     * deltas. Stamp only after every graph/metadata/FTS mutation: a fresh
     * staging file receives a new uid, while a cloned delta keeps its uid and
     * advances the mutation counter. A failure discards the private stage. */
    if (ok && cbm_store_generation_advance(store) != CBM_STORE_OK) {
        ok = false;
    }
    cbm_log_info("publish.timing", "block", "generation", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    if (ok && !cbm_store_check_integrity(store)) {
        ok = false;
    }
    cbm_log_info("publish.timing", "block", "integrity", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_pub)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_pub);
    if (ok && cbm_store_seal_for_atomic_publish(store) != CBM_STORE_OK) {
        ok = false;
    }
    cbm_log_info("publish.timing", "block", "seal", "elapsed_ms", itoa_buf((int)elapsed_ms(t_pub)));
    cbm_store_close(store);
    if (!ok) {
        discard_generation_frozen(stage_path, frozen);
        free(stage_path);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    int fin_rc = finalize_staged_impl(stage_path, generation->final_db_path, generation->cancelled,
                                      destination_known_healthy, frozen);
    free(stage_path);
    return fin_rc;
}

int cbm_pipeline_publish_generation(const cbm_pipeline_generation_t *generation) {
    return publish_generation_impl(generation, NULL);
}

int cbm_pipeline_publish_staged(char *path, const cbm_pipeline_generation_t *generation,
                                bool fts_wholesale, bool healthy) {
    return publish_staged_impl(path, generation, fts_wholesale, healthy, NULL);
}

char *cbm_pipeline_create_staging_path(const char *final_path) {
    return create_staging_path(final_path);
}

void cbm_pipeline_discard_stage(const char *stage_path) {
    discard_generation_stage(stage_path);
}

/* Shared final leg of every publication, dump-built or delta-patched: the
 * staging file is complete and sealed; remove its sidecars, quarantine the
 * previous generation, and atomically rename. Owns discarding the stage on
 * every failure path. The store handle must already be CLOSED — sidecar
 * removal and rename act on the bare file. */
static int finalize_staged_impl(char *stage_path, const char *final_db_path, atomic_int *cancelled,
                                bool destination_known_healthy, cbm_pipeline_t *frozen) {
    struct timespec t_fin;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_fin);
    if (cbm_remove_db_sidecars(stage_path) != 0) {
        /* This returned PERSIST_FAILED with no log at all, which is how #1620
         * presented: every pass succeeded, the worker exited 0, no error-level
         * line was emitted anywhere, and the user was told "Pipeline failed.
         * Check repo_path exists and contains source files" — pointed at their
         * repository for a filesystem permission problem. A publish that fails
         * must say so. */
        char errno_text[16];
        (void)snprintf(errno_text, sizeof(errno_text), "%d", errno);
        cbm_log_error("finalize.sidecar_removal_failed", "errno", errno_text, "stage", stage_path);
        discard_generation_frozen(stage_path, frozen);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    if (cancelled && atomic_load(cancelled)) {
        discard_generation_frozen(stage_path, frozen);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    cbm_log_info("finalize.timing", "block", "stage_sidecars", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_fin)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_fin);
    cbm_replacement_prepare_t prepared = {0};
    /* destination_known_healthy: the delta route CLONED this same file and
     * ran complete transactions against the clone minutes ago -- reaching
     * this point is structural-health evidence, and the quick_check the
     * prepare would run is a full-database page scan (measured 35.5s on a
     * kernel-scale generation). A corrupt live DB can never take the delta
     * route: every earlier step fails it into the dump path, whose
     * finalize keeps the check and the quarantine semantics. Sidecars are
     * still removed either way: a replaced DB must never inherit the old
     * generation's WAL. */
    if (destination_known_healthy) {
        if (cbm_remove_db_sidecars(final_db_path) != 0) {
            char errno_text[16];
            (void)snprintf(errno_text, sizeof(errno_text), "%d", errno);
            cbm_log_error("finalize.prepare_failed", "reason", "healthy_sidecar_cleanup", "errno",
                          errno_text, "path", final_db_path);
            discard_generation_frozen(stage_path, frozen);
            return CBM_PIPELINE_PERSIST_FAILED;
        }
    } else if (prepare_existing_generation_for_replace(final_db_path, &prepared, false) != 0) {
        discard_generation_frozen(stage_path, frozen);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (cbm_pipeline_persist_test_take_cancel_after_destination_prepare() && cancelled) {
        atomic_store(cancelled, true);
    }
#endif
    if (cancelled && atomic_load(cancelled)) {
        int rollback_rc = rollback_quarantined_generation(final_db_path, &prepared);
        discard_generation_frozen(stage_path, frozen);
        return rollback_rc == 0 ? CBM_PIPELINE_ABORT_PRESERVE_DB : CBM_PIPELINE_PERSIST_FAILED;
    }
    cbm_log_info("finalize.timing", "block", "prepare_live", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_fin)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_fin);
    if (cbm_rename_replace(stage_path, final_db_path) != 0) {
        char errno_text[16];
        (void)snprintf(errno_text, sizeof(errno_text), "%d", errno);
        cbm_log_error("finalize.rename_failed", "errno", errno_text, "stage", stage_path, "dest",
                      final_db_path);
        (void)rollback_quarantined_generation(final_db_path, &prepared);
        discard_generation_frozen(stage_path, frozen);
        return CBM_PIPELINE_PERSIST_FAILED;
    }
    frozen_cleanup_note(frozen, stage_owner_release(stage_path));
    cbm_log_info("finalize.timing", "block", "rename", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_fin)));
    return 0;
}

int cbm_pipeline_finalize_staged_generation(char *path, const char *destination,
                                            atomic_int *cancelled, bool healthy) {
    return finalize_staged_impl(path, destination, cancelled, healthy, NULL);
}

static bool pipeline_unresolved_capture_complete(const cbm_pipeline_t *p,
                                                 bool coverage_rows_available) {
    return coverage_rows_available && !p->unresolved_capture_failed;
}

/* Dump graph to SQLite and persist file hashes for incremental indexing. */
static int dump_and_persist_hashes(cbm_pipeline_t *p, const cbm_file_hash_t *baseline_manifest,
                                   int baseline_count, struct timespec *t) {
    cbm_clock_gettime(CLOCK_MONOTONIC, t);
    char *db_path = resolve_db_path(p);
    if (!db_path) {
        return CBM_NOT_FOUND;
    }
    char *db_dir = strdup(db_path);
    if (!db_dir) {
        free(db_path);
        return CBM_NOT_FOUND;
    }
    char *last_slash = strrchr(db_dir, '/');
#ifdef _WIN32
    char *last_backslash = strrchr(db_dir, '\\');
    if (last_backslash && (!last_slash || last_backslash > last_slash)) {
        last_slash = last_backslash;
    }
#endif
    if (last_slash) {
        *last_slash = '\0';
        cbm_mkdir_p_ex(db_dir, CBM_DIR_PERMS, CBM_MKDIR_FOLLOW_OWNED);
    }

    cbm_file_hash_t *manifest = NULL;
    int manifest_count = 0;
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    cbm_pipeline_persist_test_run_before_final_manifest();
#endif
    int manifest_rc =
        cbm_pipeline_build_fresh_semantic_manifest(p, p->project_name, &manifest, &manifest_count);
    if (manifest_rc != 0) {
        cbm_log_error("pipeline.err", "phase", "semantic_manifest");
        /* db_path and db_dir are this function's strdups; the success tail and
         * the publish-failure return release them, and these two aborts must
         * too -- LSan caught exactly these paths leaking both strings. */
        free(db_dir);
        free(db_path);
        return manifest_rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT
                                                          : CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    bool manifests_equal =
        p->frozen ? cbm_pipeline_frozen_manifests_equal(p, baseline_manifest, baseline_count,
                                                        manifest, manifest_count)
                  : cbm_pipeline_semantic_manifests_equal(baseline_manifest, baseline_count,
                                                          manifest, manifest_count);
    if (!manifests_equal && !p->frozen &&
        cbm_pipeline_manifests_equal_ignoring_git_context(baseline_manifest, baseline_count,
                                                          manifest, manifest_count) &&
        cbm_pipeline_align_manifest_git_context(manifest, manifest_count, baseline_manifest,
                                                baseline_count) == 0) {
        /* Only HEAD/git metadata moved mid-build while every file/config byte
         * stayed identical: publish the consistent run-start git snapshot
         * (#1213) instead of discarding the completed graph build. */
        cbm_log_info("pipeline.git_context_drift_accepted", "detail", "publishing_run_start_git");
        manifests_equal = true;
    }
    if (!manifests_equal) {
        if (!p->frozen) {
            cbm_pipeline_log_manifest_diff("semantic_inputs_changed", baseline_manifest,
                                           baseline_count, manifest, manifest_count);
        }
        if (p->frozen)
            p->frozen->failure = CBM_PIPELINE_FROZEN_INPUT_CHANGED;
        cbm_log_warn("pipeline.abort", "reason", "semantic_inputs_changed");
        cbm_pipeline_free_semantic_manifest(manifest, manifest_count);
        free(db_dir);
        free(db_path);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    int cov_total =
        p->file_errors_count + p->excluded_count + p->ignored_count + p->unresolved_count;
    cbm_coverage_row_t *cov = NULL;
    int cov_count = 0;
    bool coverage_rows_available = cov_total == 0;
    if (cov_total > 0) {
        cov = malloc((size_t)cov_total * sizeof(*cov));
        if (cov) {
            coverage_rows_available = true;
            for (int i = 0; i < p->unresolved_count; i++) {
                cov[cov_count++] = p->unresolved_rows[i];
            }
            for (int i = 0; i < p->file_errors_count; i++) {
                cov[cov_count++] = (cbm_coverage_row_t){.rel_path = p->file_errors[i].path,
                                                        .kind = p->file_errors[i].phase,
                                                        .detail = p->file_errors[i].reason};
            }
            for (int i = 0; i < p->excluded_count; i++) {
                cov[cov_count++] = (cbm_coverage_row_t){.rel_path = p->excluded_dirs[i],
                                                        .kind = "not_indexed_dir",
                                                        .detail = "excluded subtree"};
            }
            for (int i = 0; i < p->ignored_count; i++) {
                cov[cov_count++] = (cbm_coverage_row_t){.rel_path = p->ignored_files[i].rel_path,
                                                        .kind = "not_indexed_file",
                                                        .detail = p->ignored_files[i].reason};
            }
        }
    }
    cbm_pipeline_generation_t generation = {
        .gbuf = p->gbuf,
        .final_db_path = db_path,
        .project = p->project_name,
        .cancelled = p->cancelled,
        .manifest = manifest,
        .manifest_count = manifest_count,
        .coverage = cov,
        .coverage_count = cov_count,
        .coverage_meta =
            {
                .index_mode = pipeline_mode_name(p->mode),
                .recording_status =
                    !coverage_rows_available
                        ? "unavailable"
                        : (p->ignored_total > p->ignored_count ? "truncated" : "complete"),
                .ignored_files_stored = p->ignored_count,
                .ignored_files_total = p->ignored_total,
                .coverage_version = CBM_SEMANTIC_INDEX_VERSION,
                .hash_records_complete = true,
                .unresolved_calls_complete =
                    pipeline_unresolved_capture_complete(p, coverage_rows_available),
                .indexed_checkout_sha = p->git_ctx.head_sha,
            },
        .surface_rows = p->surface_rows,
        .surface_row_count = p->surface_row_count,
        .doc_link_rows = p->doc_link_rows,
        .doc_link_row_count = p->doc_link_row_count,
        /* every full route runs a doc-link phase; none having run is a fault */
        .doc_links_failed = p->doc_links_failed || !p->doc_links_ran,
        .doc_candidates = p->doc_candidates,
        .doc_candidate_count = p->doc_candidate_count,
    };

    free(db_dir);
    /* Capture committed counts BEFORE the dump. cbm_gbuf_dump_to_sqlite calls
     * release_gbuf_indexes(), which frees node_by_qn (graph_buffer.c), after
     * which cbm_gbuf_node_count() returns 0. Reading these post-dump left
     * committed_nodes at 0, so the #334 plausibility gate never fired. */
    if (p->before_dump_hook) {
        p->before_dump_hook(p->gbuf, p->before_dump_hook_ctx);
    }
    p->committed_nodes = cbm_gbuf_node_count(p->gbuf);
    p->committed_edges = cbm_gbuf_edge_count(p->gbuf);
    int rc = publish_generation_impl(&generation, p->frozen ? p : NULL);
    free(cov);
    cbm_pipeline_free_semantic_manifest(manifest, manifest_count);
    if (rc != 0) {
        /* db_path is this function's strdup (resolve_db_path); every return
         * must release it. LSan on the Linux leg caught exactly this pair of
         * exits leaking. */
        free(db_path);
        return rc;
    }
    cbm_log_info("pass.timing", "pass", "dump_and_persist", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(*t)), "files", itoa_buf(manifest_count));
    pipeline_phase_mark("dump_and_persist");
    if (p->ignored_total > p->ignored_count) {
        cbm_log_warn("index.ignored_capped", "stored", itoa_buf(p->ignored_count), "total",
                     itoa_buf(p->ignored_total));
    }

    free(db_path);
    return 0;
}

/* Run githistory pass. */
static int run_githistory(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx) {
    if (p->frozen) {
        if (check_cancel(p))
            return CBM_NOT_FOUND;
        frozen_observe(p, 2, 0);
        return 0;
    }
    struct timespec t_gh;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_gh);

    cbm_githistory_result_t gh_result = {0};
    cbm_thread_t gh_thread;
    bool gh_threaded = false;
    gh_compute_arg_t gh_arg = {.repo_path = ctx->repo_path, .result = &gh_result};

    if (p->mode != CBM_MODE_FAST) {
        if (cbm_pipeline_worker_count(p) > SKIP_ONE) {
            if (cbm_thread_create(&gh_thread, 0, gh_compute_thread_fn, &gh_arg) == 0) {
                gh_threaded = true;
            }
        }
        if (!gh_threaded) {
            cbm_pipeline_githistory_compute(ctx->repo_path, &gh_result);
            cbm_log_info("pass.timing", "pass", "githistory_compute", "elapsed_ms",
                         itoa_buf((int)elapsed_ms(t_gh)));
        }
    } else {
        cbm_log_info("pass.skip", "pass", "githistory", "reason", "fast_mode");
    }

    if (gh_threaded) {
        cbm_thread_join(&gh_thread);
        cbm_log_info("pass.timing", "pass", "githistory_compute", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t_gh)));
    }

    int gh_edges = 0;
    if (gh_result.count > 0 || gh_result.file_temporal_count > 0) {
        gh_edges = cbm_pipeline_githistory_apply(ctx, &gh_result);
    }
    cbm_log_info("pass.done", "pass", "githistory", "commits", itoa_buf(gh_result.commit_count),
                 "edges", itoa_buf(gh_edges));
    free(gh_result.couplings);
    free(gh_result.file_temporal);
    return 0;
}

/* ── Pipeline run ────────────────────────────────────────────────── */

/* Run tests + git history. Returns 0 on success. */
static int run_tests_and_history(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                                 const cbm_file_info_t *files, int file_count) {
    struct timespec t;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    CBM_PROF_START(t_tests);
    int rc = cbm_pipeline_pass_tests(ctx, files, file_count);
    CBM_PROF_END_N("pipeline", "pass_tests", t_tests, file_count);
    cbm_log_info("pass.timing", "pass", "tests", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    pipeline_phase_mark("tests");
    if (rc == 0 && !check_cancel(p)) {
        CBM_PROF_START(t_gh);
        rc = run_githistory(p, ctx);
        CBM_PROF_END("pipeline", "pass_githistory", t_gh);
    }
    if (check_cancel(p)) {
        return CBM_NOT_FOUND;
    }
    return rc;
}

/* Run tests, git history, predump passes, and dump+persist. */
static int run_post_extraction(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                               const cbm_file_info_t *files, int file_count,
                               const cbm_file_hash_t *baseline_manifest, int baseline_count) {
    int rc = run_tests_and_history(p, ctx, files, file_count);
    if (rc != 0) {
        return rc;
    }

    CBM_PROF_START(t_predump);
    run_predump_passes(p, ctx);
    CBM_PROF_END("pipeline", "3_predump_passes_total", t_predump);

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (cbm_pipeline_persist_test_take_cancel_after_predump()) {
        atomic_store(p->cancelled, 1);
    }
#endif

    if (check_cancel(p)) {
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    struct timespec t;
    CBM_PROF_START(t_dump);
    rc = dump_and_persist_hashes(p, baseline_manifest, baseline_count, &t);
    CBM_PROF_END("pipeline", "4_dump_and_persist", t_dump);
    return rc;
}

#define MIN_FILES_FOR_PARALLEL 50

/* Run structure + extraction passes (parallel or sequential). */
static int run_structure_and_extraction(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                                        const cbm_file_info_t *files, int file_count) {
    struct timespec t;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    CBM_PROF_START(t_struct);
    pass_structure(p, ctx->stem_marks, files, file_count);
    CBM_PROF_END_N("pipeline", "pass_structure", t_struct, file_count);
    cbm_log_info("pass.timing", "pass", "structure", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    pipeline_phase_mark("structure");
    if (check_cancel(p)) {
        return CBM_NOT_FOUND;
    }

    int worker_count = p->frozen ? 1 : cbm_pipeline_worker_count(p);
    if (p->frozen)
        frozen_observe(p, 0, 1);
    CBM_PROF_START(t_extract_total);
    int rc = (worker_count > SKIP_ONE && file_count > MIN_FILES_FOR_PARALLEL)
                 ? run_parallel_pipeline(p, ctx, files, file_count, worker_count, &t)
                 : run_sequential_pipeline(p, ctx, files, file_count, &t);
    CBM_PROF_END_N("pipeline", "2_extraction_total", t_extract_total, file_count);
    if (rc == CBM_PIPELINE_ABORT_PRESERVE_DB) {
        return rc;
    }
    if (check_cancel(p)) {
        return CBM_NOT_FOUND;
    }
    /* A repository Image whose edges all went to its components (pass_docker.c
     * P4.2b) is left without any: it goes, as on the incremental routes. */
    (void)cbm_gbuf_delete_unreferenced(p->gbuf, "Image", DK_IMAGE_EDGES);
    return rc;
}

/* The stem collisions decide Folder QNs (structure) and Module QNs
 * (extraction); both phases read the one set. */
static int run_extraction_phase(cbm_pipeline_t *p, cbm_pipeline_ctx_t *ctx,
                                const cbm_file_info_t *files, int file_count) {
    cbm_stem_marks_t marks;
    cbm_stem_marks_init(&marks, p->project_name, files, file_count);
    ctx->stem_marks = &marks;
    int rc = run_structure_and_extraction(p, ctx, files, file_count);
    ctx->stem_marks = NULL;
    cbm_stem_marks_free(&marks);
    return rc;
}

static int cbm_pipeline_run_staged(cbm_pipeline_t *p) {
    if (!p) {
        return CBM_NOT_FOUND;
    }

    CBM_PROF_START(t_pipeline_total);
    struct timespec t0;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t0);
    cbm_path_alias_collection_t *path_aliases = NULL;
    cbm_include_universe_t *include_universe = NULL;
    cbm_python_packages_t *python_packages = NULL;
    CBMHashTable *indexed_files = NULL;
    cbm_file_hash_t *baseline_manifest = NULL;
    int baseline_count = 0;
    char **requested_excluded_dirs = NULL;
    int requested_excluded_count = 0;
    cbm_ignored_file_t *requested_ignored_files = NULL;
    int requested_ignored_count = 0;
    int requested_ignored_total = 0;
    bool restore_requested_discovery = false;

    p->mode = p->requested_mode;
    pipeline_reset_doc_links(p);
    cbm_log_debug("pipeline.setup", "step", "coverage");
    bool mode_promoted = p->frozen ? false : promote_mode_to_existing_coverage(p);

    /* cbm_pipeline_new() may precede the actual run by an arbitrary interval.
     * Refresh once here, then use this exact snapshot for both Branch graph
     * construction and the baseline semantic manifest. */
    cbm_log_debug("pipeline.setup", "step", "git_context");
    if (!p->frozen && pipeline_refresh_git_context(p) != 0) {
        return CBM_NOT_FOUND;
    }

    /* C/C++ #define Macro nodes (#375) dominate extraction on macro-dense repos
     * (≈49% of nodes on the Linux kernel), so gate them to full mode — moderate
     * and fast skip them entirely. Set before any extraction dispatch. */
    cbm_set_macro_extraction(p->mode == CBM_MODE_FULL);

    /* One project read supplies extensions, declarations and manifest digest.
     * Snapshot ownership extends through the outer publication guard. */
    cbm_log_debug("pipeline.setup", "step", "test_config");
    CBM_PROF_START(t_userconfig);
    if (!p->frozen && !pipeline_load_test_config(p)) {
        cbm_log_error("pipeline.err", "phase", "test_declarations_config");
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    cbm_set_user_lang_config(p->userconfig);
    CBM_PROF_END("pipeline", "0_userconfig_load", t_userconfig);

    /* Phase 1: Discover files */
    cbm_log_debug("pipeline.setup", "step", "discover");
    CBM_PROF_START(t_discover);
    p->resource_violation = (cbm_index_resource_violation_t){0};
    cbm_discover_opts_t opts = {
        .mode = p->requested_mode,
        .ignore_file = NULL,
        .max_file_size = 0,
        .resource_policy =
            cbm_index_policy_discovery_enabled(&p->resource_policy) ? &p->resource_policy : NULL,
        .resource_violation = &p->resource_violation,
    };
    cbm_file_info_t *files = NULL;
    int file_count = 0;
    /* Capture skipped subtrees on the pipeline so the MCP layer can report
     * which directories were excluded (#411), plus the individually-ignored
     * files (#963 "purposely not indexed"). Replace any prior lists (e.g. a
     * re-run on the same pipeline) to avoid leaking the previous ones. */
    cbm_discover_free_excluded(p->excluded_dirs, p->excluded_count);
    p->excluded_dirs = NULL;
    p->excluded_count = 0;
    cbm_discover_free_ignored(p->ignored_files, p->ignored_count);
    p->ignored_files = NULL;
    p->ignored_count = 0;
    p->ignored_total = 0;
    /* A frozen build with a classified file list walks no directory. */
    int rc = cbm_pipeline_frozen_has_file_list(p)
                 ? cbm_pipeline_frozen_listed_files(p, &files, &file_count)
                 : cbm_discover_ex2(p->repo_path, &opts, &files, &file_count, &p->excluded_dirs,
                                    &p->excluded_count, &p->ignored_files, &p->ignored_count,
                                    &p->ignored_total);
    if (rc != 0) {
        cbm_log_error("pipeline.err", "phase", "discover", "rc", itoa_buf(rc));
    }
    CBM_PROF_END_N("pipeline", "1_discover", t_discover, file_count);
    cbm_log_info("pipeline.discover", "files", itoa_buf(file_count), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t0)));
    if (rc != 0 || check_cancel(p)) {
        rc = rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT : CBM_NOT_FOUND;
        goto cleanup;
    }

    /* Snapshot every semantic input once before routing/extraction. The same
     * bytes drive exact no-op comparison and are checked against a fresh
     * rediscovery immediately before any replacement is published. */
    rc = p->frozen ? cbm_pipeline_build_frozen_manifest(p, files, file_count, p->excluded_dirs,
                                                        p->excluded_count, &baseline_manifest,
                                                        &baseline_count)
         : mode_promoted
             ? cbm_pipeline_build_fresh_semantic_manifest(p, p->project_name, &baseline_manifest,
                                                          &baseline_count)
             : cbm_pipeline_build_semantic_manifest(p, p->project_name, p->repo_path, files,
                                                    file_count, p->excluded_dirs, p->excluded_count,
                                                    &p->git_ctx, p->userconfig, &baseline_manifest,
                                                    &baseline_count);
    if (rc != 0) {
        rc = rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT
                                               : CBM_PIPELINE_ABORT_PRESERVE_DB;
        goto cleanup;
    }

    /* Check for existing DB → try incremental or delete for reindex */
    rc = p->frozen && !p->frozen->base_db_path
             ? CBM_PIPELINE_FORCE_FULL_REINDEX
             : try_incremental_or_delete_db(p, files, file_count, baseline_manifest, baseline_count,
                                            mode_promoted);
    if (p->frozen && rc >= 0) {
        p->frozen->route = CBM_PIPELINE_FROZEN_ROUTE_INCREMENTAL;
    }
    if (rc == CBM_PIPELINE_ABORT_PRESERVE_DB || rc == CBM_PIPELINE_PERSIST_FAILED) {
        goto cleanup;
    }
    if (rc >= 0) {
        goto cleanup;
    }
    if (rc != CBM_PIPELINE_FORCE_FULL_REINDEX) {
        goto cleanup;
    }

    /* A changed downgrade rebuilds the complete graph at the stored effective
     * mode. Keep the requested discovery lists to report the caller's scope. */
    if (mode_promoted) {
        cbm_discover_free(files, file_count);
        files = NULL;
        file_count = 0;

        requested_excluded_dirs = p->excluded_dirs;
        requested_excluded_count = p->excluded_count;
        requested_ignored_files = p->ignored_files;
        requested_ignored_count = p->ignored_count;
        requested_ignored_total = p->ignored_total;
        restore_requested_discovery = true;

        p->excluded_dirs = NULL;
        p->excluded_count = 0;
        p->ignored_files = NULL;
        p->ignored_count = 0;
        p->ignored_total = 0;

        opts.mode = p->mode;
        rc = cbm_pipeline_frozen_has_file_list(p)
                 ? cbm_pipeline_frozen_listed_files(p, &files, &file_count)
                 : cbm_discover_ex2(p->repo_path, &opts, &files, &file_count, &p->excluded_dirs,
                                    &p->excluded_count, &p->ignored_files, &p->ignored_count,
                                    &p->ignored_total);
        cbm_log_info("pipeline.rediscover", "requested_mode", pipeline_mode_name(p->requested_mode),
                     "effective_mode", pipeline_mode_name(p->mode), "files", itoa_buf(file_count));
        if (rc != 0 || check_cancel(p)) {
            rc = rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT : CBM_NOT_FOUND;
            goto cleanup;
        }
    }
    cbm_log_info("pipeline.route", "path", "full");

    /* Phase 2: Create graph buffer and registry */
    p->gbuf = cbm_gbuf_new(p->project_name, p->repo_path);
    p->registry = cbm_registry_new();
    if (p->frozen && (!p->gbuf || !p->registry)) {
        p->frozen->failure = CBM_PIPELINE_FROZEN_OOM;
        rc = CBM_NOT_FOUND;
        goto cleanup;
    }

    /* Phase 2b: Load build-tool path aliases (tsconfig/jsconfig today). NULL
     * when no usable configs are found — non-TS projects pay nothing. */
    path_aliases =
        cbm_load_path_aliases_excluded(p->repo_path, p->excluded_dirs, p->excluded_count);
    /* The path rule's universe (include_path.h): the run's indexed files. */
    include_universe = cbm_include_universe_new(files, file_count);
    python_packages = cbm_python_packages_new(files, file_count);
    indexed_files = cbm_pipeline_indexed_files_new(files, file_count);
    if (!indexed_files) {
        rc = CBM_NOT_FOUND;
        goto cleanup;
    }

    /* Build shared context for pass functions */
    cbm_pipeline_ctx_t ctx = {
        .project_name = p->project_name,
        .repo_path = p->repo_path,
        .indexed_files = indexed_files,
        .gbuf = p->gbuf,
        .registry = p->registry,
        .cancelled = p->cancelled,
        .pipeline = p, /* so passes can record per-file skips (Track B) */
        .test_declarations = p->test_declarations,
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
        .test_fault_mask = p->test_fault_mask,
#endif
        .mode = (int)p->mode,
        .path_aliases = path_aliases,
        .excluded_dirs = p->excluded_dirs,
        .excluded_count = p->excluded_count,
        .include_universe = include_universe,
        .python_packages = python_packages,
    };

    rc = run_extraction_phase(p, &ctx, files, file_count);
    if (rc != 0) {
        goto cleanup;
    }

    rc = run_post_extraction(p, &ctx, files, file_count, baseline_manifest, baseline_count);
    if (rc != 0) {
        goto cleanup;
    }

    cbm_log_info("pipeline.done", "nodes", itoa_buf(p->committed_nodes), "edges",
                 itoa_buf(p->committed_edges), "elapsed_ms", itoa_buf((int)elapsed_ms(t0)));
    CBM_PROF_END("pipeline", "TOTAL", t_pipeline_total);

cleanup:
    cbm_pkgmap_free(cbm_pipeline_get_pkgmap());
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_namespace_map_free(cbm_pipeline_get_nsmap());
    cbm_pipeline_set_nsmap(NULL);
    cbm_pxc_ts_barrels_publish(NULL);
    cbm_discover_free(files, file_count);
    if (p->frozen) {
        p->frozen->baseline = baseline_manifest;
        p->frozen->baseline_count = baseline_count;
    } else {
        cbm_pipeline_free_semantic_manifest(baseline_manifest, baseline_count);
    }
    cbm_gbuf_free(p->gbuf);
    p->gbuf = NULL;
    cbm_registry_free(p->registry);
    p->registry = NULL;
    cbm_path_alias_collection_free(path_aliases);
    cbm_include_universe_free(include_universe);
    cbm_python_packages_free(python_packages);
    cbm_ht_free(indexed_files); /* keys borrowed from files */
    if (restore_requested_discovery) {
        cbm_discover_free_excluded(p->excluded_dirs, p->excluded_count);
        cbm_discover_free_ignored(p->ignored_files, p->ignored_count);
        p->excluded_dirs = requested_excluded_dirs;
        p->excluded_count = requested_excluded_count;
        p->ignored_files = requested_ignored_files;
        p->ignored_count = requested_ignored_count;
        p->ignored_total = requested_ignored_total;
    }
    /* Workers have joined. Stop publishing the extension override, but keep
     * both immutable owners for the outer final source comparison. */
    cbm_set_user_lang_config(NULL);
    return rc;
}

static const cbm_index_limit_u64_t *storage_limit_for_resource(
    const cbm_index_resource_policy_t *policy, cbm_index_resource_t resource) {
    if (!policy) {
        return NULL;
    }
    switch (resource) {
    case CBM_INDEX_RESOURCE_CACHE_BYTES:
        return &policy->max_cache_bytes;
    case CBM_INDEX_RESOURCE_FREE_DISK_BYTES:
        return &policy->min_free_disk_bytes;
    case CBM_INDEX_RESOURCE_FINAL_DB_BYTES:
        return &policy->max_final_db_bytes;
    case CBM_INDEX_RESOURCE_STAGING_BYTES:
        return &policy->max_staging_bytes;
    case CBM_INDEX_RESOURCE_TASK_TEMP_BYTES:
        return &policy->max_task_temp_bytes;
    default:
        return NULL;
    }
}

static cbm_index_resource_t storage_enabled_probe_resource(
    const cbm_index_resource_policy_t *policy) {
    if (policy->max_cache_bytes.enabled) {
        return CBM_INDEX_RESOURCE_CACHE_BYTES;
    }
    if (policy->min_free_disk_bytes.enabled) {
        return CBM_INDEX_RESOURCE_FREE_DISK_BYTES;
    }
    if (policy->max_staging_bytes.enabled) {
        return CBM_INDEX_RESOURCE_STAGING_BYTES;
    }
    if (policy->max_task_temp_bytes.enabled) {
        return CBM_INDEX_RESOURCE_TASK_TEMP_BYTES;
    }
    return policy->max_final_db_bytes.enabled ? CBM_INDEX_RESOURCE_FINAL_DB_BYTES
                                              : CBM_INDEX_RESOURCE_NONE;
}

static char *storage_root_from_final_path(const char *final_path) {
    if (!final_path) {
        return NULL;
    }
    char *root = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, final_path);
    if (!root) {
        return NULL;
    }
    char *slash = strrchr(root, '/');
#ifdef _WIN32
    char *backslash = strrchr(root, '\\');
    if (backslash && (!slash || backslash > slash)) {
        slash = backslash;
    }
#endif
    if (!slash) {
        cbm_free(CBM_MEM_CLASS_OTHER, root);
        return cbm_mem_strdup(CBM_MEM_CLASS_OTHER, ".");
    }
    if (slash == root) {
        slash[1] = '\0';
    } else {
        *slash = '\0';
    }
    return root;
}

static bool storage_regular_file_bytes(const char *path, uint64_t *bytes_out) {
    if (!path || !bytes_out) {
        return false;
    }
    cbm_path_info_t info;
    int status = cbm_path_info_utf8(path, &info);
    if (status == CBM_PATH_INFO_ABSENT) {
        *bytes_out = 0;
        return true;
    }
    if (status != CBM_PATH_INFO_OK || !info.is_regular || info.is_symlink || info.size < 0) {
        return false;
    }
    *bytes_out = (uint64_t)info.size;
    return true;
}

static bool storage_replaceable_old_bytes(const char *final_path, uint64_t *bytes_out) {
    if (!final_path || !bytes_out) {
        return false;
    }
    *bytes_out = 0;
    cbm_path_info_t info;
    int status = cbm_path_info_utf8(final_path, &info);
    if (status == CBM_PATH_INFO_ABSENT) {
        return true;
    }
    if (status != CBM_PATH_INFO_OK || !info.is_regular || info.is_symlink) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_query(final_path);
    if (!store) {
        /* A file that cannot be opened is not proven replaceable. Keep its
         * bytes in the projection rather than blocking repair of a confirmed
         * corrupt/non-database destination. */
        return true;
    }
    cbm_integrity_verdict_t verdict = cbm_store_check_integrity_verdict(store);
    cbm_store_close(store);
    if (verdict == CBM_INTEGRITY_TRANSIENT) {
        return false;
    }
    /* A generation that cannot be proven healthy remains in current_cache but is
     * not deducted: publication may quarantine it instead of replacing it. */
    return verdict != CBM_INTEGRITY_OK || cbm_db_artifact_bytes(final_path, bytes_out);
}

static bool storage_probe_default(const cbm_index_resource_policy_t *policy,
                                  cbm_pipeline_storage_checkpoint_t checkpoint,
                                  const char *final_path, const char *staging_path,
                                  cbm_index_storage_sample_t *sample,
                                  cbm_index_resource_t *failed_resource) {
    *sample = (cbm_index_storage_sample_t){0};
    *failed_resource = CBM_INDEX_RESOURCE_NONE;
    char *storage_root = NULL;
    if (policy->max_cache_bytes.enabled || policy->min_free_disk_bytes.enabled) {
        storage_root = storage_root_from_final_path(final_path);
        if (!storage_root) {
            *failed_resource = storage_enabled_probe_resource(policy);
            return false;
        }
    }
    uint64_t operation_bytes = 0;
    bool need_operation =
        staging_path &&
        (policy->max_cache_bytes.enabled || policy->max_staging_bytes.enabled ||
         policy->max_task_temp_bytes.enabled ||
         (checkpoint == CBM_PIPELINE_STORAGE_PREPUBLISH && policy->max_final_db_bytes.enabled));
    if (need_operation && !cbm_db_artifact_bytes(staging_path, &operation_bytes)) {
        *failed_resource =
            policy->max_staging_bytes.enabled
                ? CBM_INDEX_RESOURCE_STAGING_BYTES
                : (policy->max_task_temp_bytes.enabled
                       ? CBM_INDEX_RESOURCE_TASK_TEMP_BYTES
                       : (policy->max_final_db_bytes.enabled ? CBM_INDEX_RESOURCE_FINAL_DB_BYTES
                                                             : CBM_INDEX_RESOURCE_CACHE_BYTES));
        cbm_free(CBM_MEM_CLASS_OTHER, storage_root);
        return false;
    }
    if (policy->max_cache_bytes.enabled) {
        uint64_t cache_with_operation = 0;
        if (!cbm_directory_size_bytes(storage_root, &cache_with_operation) ||
            !storage_replaceable_old_bytes(final_path, &sample->replaceable_old_bytes)) {
            *failed_resource = CBM_INDEX_RESOURCE_CACHE_BYTES;
            cbm_free(CBM_MEM_CLASS_OTHER, storage_root);
            return false;
        }
        sample->current_cache_bytes =
            cache_with_operation > operation_bytes ? cache_with_operation - operation_bytes : 0;
        sample->operation_bytes = operation_bytes;
    }
    if (policy->min_free_disk_bytes.enabled &&
        !cbm_filesystem_free_bytes(storage_root, &sample->free_disk_bytes)) {
        *failed_resource = CBM_INDEX_RESOURCE_FREE_DISK_BYTES;
        cbm_free(CBM_MEM_CLASS_OTHER, storage_root);
        return false;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, storage_root);
    if (checkpoint != CBM_PIPELINE_STORAGE_PREFLIGHT) {
        sample->staging_bytes = operation_bytes;
        sample->task_temp_bytes = operation_bytes;
    }
    if (checkpoint == CBM_PIPELINE_STORAGE_PREPUBLISH && policy->max_final_db_bytes.enabled &&
        !storage_regular_file_bytes(staging_path, &sample->final_db_bytes)) {
        *failed_resource = CBM_INDEX_RESOURCE_FINAL_DB_BYTES;
        return false;
    }
    return true;
}

int cbm_pipeline_storage_admit(cbm_pipeline_t *p, cbm_pipeline_storage_checkpoint_t checkpoint,
                               const char *final_path, const char *staging_path) {
    if (!p || !cbm_index_policy_storage_enabled(&p->resource_policy)) {
        return 0;
    }
    cbm_index_storage_sample_t sample;
    cbm_index_resource_t failed_resource = CBM_INDEX_RESOURCE_NONE;
    bool measured;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (p->storage_probe) {
        measured = p->storage_probe(checkpoint, final_path, staging_path, &sample, &failed_resource,
                                    p->storage_probe_context);
    } else
#endif
    {
        measured = storage_probe_default(&p->resource_policy, checkpoint, final_path, staging_path,
                                         &sample, &failed_resource);
    }
    if (!measured) {
        const cbm_index_limit_u64_t *limit =
            storage_limit_for_resource(&p->resource_policy, failed_resource);
        p->resource_violation = (cbm_index_resource_violation_t){
            .resource = failed_resource,
            .limit = limit && limit->enabled ? limit->value : 0,
            .probe_failed = true,
        };
        return CBM_PIPELINE_RESOURCE_LIMIT;
    }
    if (!cbm_index_policy_check_storage(&p->resource_policy, &sample, &p->resource_violation)) {
        return CBM_PIPELINE_RESOURCE_LIMIT;
    }
    return 0;
}

static void cleanup_staging_db(const char *path) {
    if (!path) {
        return;
    }
    remove_stage_files(path);
    stage_owner_release(path);
}

static bool ensure_db_parent(const char *path) {
    if (!path) {
        return false;
    }
    char *dir = strdup(path);
    if (!dir) {
        return false;
    }
    char *slash = strrchr(dir, '/');
#ifdef _WIN32
    char *backslash = strrchr(dir, '\\');
    if (backslash && (!slash || backslash > slash)) {
        slash = backslash;
    }
#endif
    if (!slash) {
        free(dir);
        return true;
    }
    *slash = '\0';
    bool ok = dir[0] == '\0' || cbm_mkdir_p_ex(dir, CBM_DIR_PERMS, CBM_MKDIR_FOLLOW_OWNED);
    free(dir);
    return ok;
}

/* Length of the path a stage was minted for: the input itself unless its
 * basename has exactly the minted shape "<name>.stage.<6 alphanumerics>" or
 * "<name>.stage.<token>.<6 alphanumerics>", in which case the root is <name>.
 * The outer run rewrites the pipeline's db_path to its stage, so the inner
 * publication (dump and delta clone) used to mint ITS stage from that stage:
 * <db>.stage.A.stage.B, with -wal/-shm beside it (#1839). Minting from the
 * root keeps every generation's stage a sibling of the live database. Only
 * the exact minted shape is recognised: a database named "x.stage.y.db" is
 * not a stage and keeps its full name. A worker stage token, when present,
 * sits between the marker and the random suffix so the supervisor can find
 * this attempt's temporary files. */
enum { CBM_STAGE_SUFFIX_RANDOM_CHARS = 6 };
static const char cbm_stage_marker[] = ".stage.";

static bool stage_token_char(unsigned char ch) {
    return (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
           ch == '-' || ch == '_';
}

static bool stage_token_span_valid(const char *text, size_t length) {
    if (length < 6U || length >= CBM_SZ_64) {
        return false;
    }
    for (size_t index = 0; index < length; index++) {
        if (!stage_token_char((unsigned char)text[index])) {
            return false;
        }
    }
    return true;
}

static bool stage_random_at(const char *text) {
    for (int i = 0; i < CBM_STAGE_SUFFIX_RANDOM_CHARS; i++) {
        if (!isalnum((unsigned char)text[i])) {
            return false;
        }
    }
    return true;
}

/* The minted body after ".stage.": "<token>.<6 alphanumerics>" for a worker's
 * stage, "<6 alphanumerics>" for an in-process one. Returns where the body
 * ends (the start of a sidecar tail, or the NUL), or NULL for any other shape.
 * The token form is tried FIRST: a worker token is "<supervisor pid>-<6
 * chars>", so with a pid of 100000 or more it starts with six alphanumerics.
 * Read as the short form, the rest matched no sidecar tail and the sweep never
 * reclaimed a killed worker's stage. A short-form name never parses as a
 * token, because none of its tails is a dot followed by six alphanumerics. */
static const char *stage_body_end(const char *after_marker) {
    const char *dot = strchr(after_marker, '.');
    if (dot && stage_token_span_valid(after_marker, (size_t)(dot - after_marker)) &&
        stage_random_at(dot + 1)) {
        return dot + 1 + CBM_STAGE_SUFFIX_RANDOM_CHARS;
    }
    return stage_random_at(after_marker) ? after_marker + CBM_STAGE_SUFFIX_RANDOM_CHARS : NULL;
}

/* after ".stage.": a minted body, through the end of the name. */
static bool stage_body_at(const char *after_marker) {
    const char *end = stage_body_end(after_marker);
    return end && *end == '\0';
}

static size_t stage_root_length(const char *path) {
    size_t len = strlen(path);
    const char *marker = NULL;
    for (const char *next = strstr(path, cbm_stage_marker); next;
         next = strstr(next + 1, cbm_stage_marker)) {
        marker = next;
    }
    if (!marker) {
        return len;
    }
    for (const char *scan = marker; *scan; scan++) {
        if (*scan == '/'
#ifdef _WIN32
            || *scan == '\\'
#endif
        ) {
            return len;
        }
    }
    if (!stage_body_at(marker + sizeof(cbm_stage_marker) - 1)) {
        return len;
    }
    return (size_t)(marker - path);
}

static bool staging_token_valid(const char *token) {
    return token && stage_token_span_valid(token, strlen(token));
}

static char *stage_allocate_template(const char *final_path) {
    if (!final_path) {
        return NULL;
    }
    char suffix[CBM_SZ_128];
    const char *stage_token = getenv("CBM_INDEX_STAGE_TOKEN");
    if (!staging_token_valid(stage_token)) {
        stage_token = NULL;
    }
    int suffix_length = stage_token && stage_token[0]
                            ? snprintf(suffix, sizeof(suffix), ".stage.%s.XXXXXX", stage_token)
                            : snprintf(suffix, sizeof(suffix), ".stage.XXXXXX");
    if (suffix_length <= 0 || (size_t)suffix_length >= sizeof(suffix)) {
        return NULL;
    }
    size_t final_len = stage_root_length(final_path);
    if (final_len > SIZE_MAX - (size_t)suffix_length - 1U) {
        return NULL;
    }
    size_t path_size = final_len + (size_t)suffix_length + 1U;
#ifdef _WIN32
    if (path_size > CBM_SZ_4K) {
        return NULL;
    }
    path_size = CBM_SZ_4K;
#endif
    char *path = malloc(path_size);
    if (path) {
        memcpy(path, final_path, final_len);
        memcpy(path + final_len, suffix, (size_t)suffix_length + 1U);
    }
    return path;
}

static int stage_abandon_creation(const char *path, int fd, cbm_pipeline_t *frozen) {
    if (frozen) {
        frozen_cleanup_note(frozen, remove_stage_files(path));
        frozen_cleanup_note(frozen, stage_lock_drop_checked(path, fd));
    } else {
        cbm_pipeline_stage_lock_drop(path, fd);
        (void)cbm_unlink(path);
    }
    return -1;
}

/* 1: adopted; 0: collision/retry; -1: stop. Lock precedes O_EXCL visibility. */
static int stage_create_attempt(char *path, char *random_at, cbm_pipeline_t *frozen) {
    unsigned char random[CBM_STAGE_SUFFIX_RANDOM_CHARS];
    if (!cbm_secure_random(random, sizeof(random))) {
        errno = EIO;
        return -1;
    }
    static const char alphabet[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    for (size_t i = 0; i < sizeof(random); i++)
        random_at[i] = alphabet[random[i] % (sizeof(alphabet) - 1)];
    errno = 0;
    int fd = cbm_pipeline_stage_lock_hold(path);
    if (fd < 0) {
        if (frozen)
            frozen->frozen->failure = CBM_PIPELINE_FROZEN_IO;
        return frozen ? -1 : 0;
    }
    FILE *file = cbm_fopen(path, "wbx");
    if (!file) {
        int rc = stage_lock_drop_checked(path, fd);
        frozen_cleanup_note(frozen, rc);
        return frozen && rc != 0 ? -1 : 0;
    }
    int close_rc = fclose(file);
    if (frozen && close_rc != 0)
        return stage_abandon_creation(path, fd, frozen);
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    cbm_pipeline_persist_test_run_after_stage_created();
#endif
    if (!stage_owner_adopt(path, fd))
        return stage_abandon_creation(path, fd, frozen);
    return 1;
}

static char *create_staging_path_impl(const char *final_path, cbm_pipeline_t *frozen) {
    char *path = stage_allocate_template(final_path);
    if (!path)
        return NULL;
    char *random_at = path + strlen(path) - CBM_STAGE_SUFFIX_RANDOM_CHARS;
    for (int attempt = 0; attempt < 128; attempt++) {
        int rc = stage_create_attempt(path, random_at, frozen);
        if (rc > 0)
            return path;
        if (rc < 0) {
            free(path);
            return NULL;
        }
    }
    char errno_text[16];
    (void)snprintf(errno_text, sizeof(errno_text), "%d", errno);
    cbm_log_warn("pipeline.stage", "action", "lock_failed", "errno", errno_text, "path", path);
    free(path);
    errno = EEXIST;
    return NULL;
}

static char *create_staging_path(const char *final_path) {
    return create_staging_path_impl(final_path, NULL);
}

/* A backup-failed destination may still have the only recoverable WAL or
 * rollback journal. Publication may replace its main file only when no
 * sidecar exists; otherwise fail without mutating the old generation. */
static bool db_sidecars_absent(const char *db_path) {
    if (!db_path || !db_path[0]) {
        return false;
    }
    enum { SIDECAR_PATH_MAX = 4096 };
    char side[SIDECAR_PATH_MAX];
    if (strlen(db_path) > sizeof(side) - sizeof("-journal")) {
        return false;
    }
    static const char *const suffixes[] = {"-wal", "-shm", "-journal"};
    for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
        int n = snprintf(side, sizeof(side), "%s%s", db_path, suffixes[i]);
        if (n <= 0 || (size_t)n >= sizeof(side)) {
            return false;
        }
        struct stat side_st;
        if (stat(side, &side_st) == 0 || errno != ENOENT) {
            return false;
        }
    }
    return true;
}

/* Ready the real destination to receive the staged generation. Returns 0, or a
 * CBM_PIPELINE_* code the caller propagates.
 *
 * `prepared` records whether the previous destination was moved aside, so a
 * failed rename can put it back. It is zeroed here and is only meaningful on a
 * 0 return. */
static int prepare_publish_destination(const char *final_path, bool final_existed,
                                       bool backup_succeeded, cbm_replacement_prepare_t *prepared) {
    memset(prepared, 0, sizeof(*prepared));
    struct stat current_st;
    bool final_exists_now = stat(final_path, &current_st) == 0;
    if (final_exists_now != final_existed) {
        /* The destination appeared or vanished while we were indexing. Someone
         * else owns it now; leave whatever is there alone. */
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    if (!final_exists_now) {
        /* A crashed generation can leave sidecars without a main file. */
        return cbm_remove_db_sidecars(final_path) == 0 ? 0 : CBM_PIPELINE_PERSIST_FAILED;
    }
    if (!backup_succeeded) {
        /* Sidecars alongside an un-copyable destination may hold the only
         * committed pages; refuse rather than drop them. */
        if (!db_sidecars_absent(final_path)) {
            cbm_log_error("pipeline.err", "phase", "publish", "reason",
                          "backup_failed_sidecars_preserved", "path", final_path);
            return CBM_PIPELINE_PERSIST_FAILED;
        }
        /* The destination could not be copied. If it is not a readable SQLite
         * database it is corrupt, and the publishing rename would destroy the
         * only copy of those bytes -- so move it aside under a fresh .corrupt
         * name first, never overwriting an earlier quarantine. A destination
         * that IS valid (the backup failed for some other reason) is sealed and
         * replaced as usual, never renamed away. */
        return prepare_existing_generation_for_replace(final_path, prepared, true);
    }
    return cbm_store_prepare_path_for_replace(final_path) == CBM_STORE_OK &&
                   cbm_remove_db_sidecars(final_path) == 0
               ? 0
               : CBM_PIPELINE_PERSIST_FAILED;
}

static int seal_staging_db(const char *staging_path) {
    cbm_store_t *store = cbm_store_open_path(staging_path);
    if (!store) {
        return CBM_NOT_FOUND;
    }
    int rc =
        cbm_store_check_integrity(store) && cbm_store_prepare_for_publish(store) == CBM_STORE_OK
            ? 0
            : CBM_NOT_FOUND;
    cbm_store_close(store);
    if (rc == 0 && cbm_remove_db_sidecars(staging_path) != 0) {
        rc = CBM_NOT_FOUND;
    }
    return rc;
}

static int export_after_publish(cbm_pipeline_t *p, const char *final_path) {
    if (p->persistence) {
        CBM_PROF_START(t_art);
        int rc = cbm_artifact_export_since(final_path, p->repo_path, p->project_name,
                                           CBM_ARTIFACT_BEST, p->started);
        CBM_PROF_END("persist", "6_artifact_export", t_art);
        if (rc != 0) {
            const char *err = cbm_artifact_export_last_error();
            cbm_log_error("pipeline.err", "phase", "artifact_export", "err", err ? err : "unknown");
            /* #1665: snapshot the error of THIS run so the MCP layer can
             * attribute the failure truthfully, instead of re-reading the
             * process-global export error (which may describe a previous run)
             * and instead of the generic "Pipeline failed" hint that blames
             * repo_path for a write-permission failure. */
            (void)snprintf(p->export_error, sizeof(p->export_error), "%s", err ? err : "unknown");
        }
        return rc;
    }
    /* An update that changed little leaves a fresh artifact alone (#1884); a full
     * rebuild always refreshes it. */
    if (p->repo_path && cbm_artifact_exists(p->repo_path) &&
        (!p->updated_in_place ||
         cbm_artifact_refresh_due(final_path, p->repo_path, p->project_name))) {
        (void)cbm_artifact_export_since(final_path, p->repo_path, p->project_name,
                                        CBM_ARTIFACT_FAST, p->started);
    }
    return 0;
}

/* ── Orphan sweep (#1839) ────────────────────────────────────────
 *
 * Nothing on the worker-death path ever cleaned a stage up, so the sweep
 * runs at the start of every run, before this run mints its own stage. It
 * considers ONLY names of the exact minted shape for THIS database --
 * "<basename>.stage.<6 alphanumerics>" plus that stage's -wal/-shm/-journal
 * and .lock sidecars -- never the live database, a quarantined .corrupt, or
 * another project's files. A stage is removed when its ownership lock can be
 * taken (its writer is dead, or the stage predates ownership) and kept when
 * a live writer holds the lock. The pre-ownership case is the one honest
 * gap: a stage an OLDER binary is still writing against this database has
 * no lock and is swept; that writer's final rename then fails and it
 * discards. The live database is never named here on either path. */

static const char *const cbm_stage_sidecar_tails[] = {"", "-wal", "-shm", "-journal", ".lock"};

/* If `name` is "<base>.stage.<6 alphanumerics><known tail>" or, for a worker's
 * stage, "<base>.stage.<token>.<6 alphanumerics><known tail>", return the
 * length of the stage name proper (without the tail); 0 otherwise. */
static size_t stage_entry_stage_length(const char *name, const char *base, size_t base_len);

/* The same test with the base taken from the name itself, so a sweep reclaims
 * stages belonging to ANY project in this cache directory.
 *
 * Why it must not be per-project: a run killed outright (OOM killer, SIGKILL)
 * cleans nothing up, and until 2026-09-18 its staging database was only removed
 * when THAT project was indexed again — a kernel index killed once left 15 GB
 * parked until someone re-indexed the kernel, and forever if nobody did. The
 * per-stage lock probe still decides safety, so a live writer's stage is kept
 * whichever project it belongs to. */
static size_t stage_entry_stage_length_any_base(const char *name) {
    const char *marker = strstr(name, cbm_stage_marker);
    if (!marker) {
        return 0;
    }
    return stage_entry_stage_length(name, name, (size_t)(marker - name));
}

static size_t stage_entry_stage_length(const char *name, const char *base, size_t base_len) {
    if (strncmp(name, base, base_len) != 0) {
        return 0;
    }
    const char *at = name + base_len;
    if (strncmp(at, cbm_stage_marker, sizeof(cbm_stage_marker) - 1) != 0) {
        return 0;
    }
    at = stage_body_end(at + sizeof(cbm_stage_marker) - 1);
    if (!at) {
        return 0;
    }
    for (size_t i = 0; i < sizeof(cbm_stage_sidecar_tails) / sizeof(cbm_stage_sidecar_tails[0]);
         i++) {
        if (strcmp(at, cbm_stage_sidecar_tails[i]) == 0) {
            return (size_t)(at - name);
        }
    }
    return 0;
}

typedef struct {
    char **names;
    int count;
    int cap;
} stage_name_list_t;

/* Add a stage name once, however many of its files were listed. */
static void stage_name_list_add(stage_name_list_t *list, const char *name, size_t len) {
    for (int i = 0; i < list->count; i++) {
        if (strlen(list->names[i]) == len && strncmp(list->names[i], name, len) == 0) {
            return;
        }
    }
    if (list->count == list->cap) {
        int cap = list->cap ? list->cap * 2 : 8;
        char **grown = (char **)realloc(list->names, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return;
        }
        list->names = grown;
        list->cap = cap;
    }
    char *copy = (char *)malloc(len + 1);
    if (!copy) {
        return;
    }
    memcpy(copy, name, len);
    copy[len] = '\0';
    list->names[list->count++] = copy;
}

static int64_t stage_bytes_on_disk(const char *stage_path) {
    static const char *const files[] = {"", "-wal", "-shm", "-journal"};
    int64_t total = 0;
    char side[CBM_SZ_4K];
    for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
        int n = snprintf(side, sizeof(side), "%s%s", stage_path, files[i]);
        if (n <= 0 || (size_t)n >= sizeof(side)) {
            continue;
        }
        cbm_path_info_t info;
        if (cbm_path_info_utf8(side, &info) == CBM_PATH_INFO_OK && info.is_regular) {
            total += info.size;
        }
    }
    return total;
}

static void sweep_one_stage(const char *stage_path) {
    char *sidecar = stage_lock_sidecar_path(stage_path);
    if (!sidecar) {
        return;
    }
    errno = 0;
    int lock_fd = cbm_lockfile_open(sidecar, false);
    int probe_errno = errno;
    cbm_free(CBM_MEM_CLASS_OTHER, sidecar);
    if (lock_fd < 0 && probe_errno != ENOENT) {
        bool live = probe_errno == EAGAIN || probe_errno == EACCES;
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
        live = live || probe_errno == EWOULDBLOCK;
#endif
        if (live) {
            cbm_log_info("pipeline.stage", "action", "orphan_kept", "reason", "live_writer", "path",
                         stage_path);
            return;
        }
        char errno_text[16];
        (void)snprintf(errno_text, sizeof(errno_text), "%d", probe_errno);
        cbm_log_warn("pipeline.stage", "action", "orphan_kept", "reason", "lock_probe_failed",
                     "errno", errno_text, "path", stage_path);
        return;
    }
    /* No owner: absent sidecar (an ENOENT probe) or a lock the kernel released
     * with its writer. Ours now, from the lock down.
     *
     * The absent-sidecar (ENOENT) case is exactly a pre-lock-era orphan: a
     * stage an OLDER binary minted with no sidecar at all (#1839 pins that
     * these ARE swept). It is NOT an in-flight stage of a current run: since
     * create_staging_path() now takes the sidecar lock BEFORE the stage's main
     * file becomes visible on disk, a live stage always has its sidecar, so a
     * concurrent sweep landing here for one would instead find the lock held
     * above and keep it. Removing on ENOENT therefore reclaims genuine orphans
     * without ever deleting a live stage (the create->register race behind
     * #2111's windows-guards red is closed at the source). */
    int64_t bytes = stage_bytes_on_disk(stage_path);
    remove_stage_files(stage_path);
    if (lock_fd >= 0) {
        cbm_pipeline_stage_lock_drop(stage_path, lock_fd);
    }
    char bytes_text[32];
    (void)snprintf(bytes_text, sizeof(bytes_text), "%lld", (long long)bytes);
    cbm_log_info("pipeline.stage", "action", "orphan_removed", "bytes", bytes_text, "path",
                 stage_path);
}

static void sweep_orphan_stages(const char *final_path) {
    /* Directory part INCLUDING its trailing separator, so the stage paths
     * are joined exactly as the final path was spelled. */
    size_t prefix_len = 0;
    for (const char *c = final_path; *c; c++) {
        if (*c == '/'
#ifdef _WIN32
            || *c == '\\'
#endif
        ) {
            prefix_len = (size_t)(c - final_path) + 1;
        }
    }
    const char *base = final_path + prefix_len;
    size_t base_len = strlen(base);
    if (base_len == 0) {
        return;
    }
    char *dir_path = prefix_len ? (char *)malloc(prefix_len + 1) : strdup(".");
    if (!dir_path) {
        return;
    }
    if (prefix_len) {
        memcpy(dir_path, final_path, prefix_len);
        dir_path[prefix_len] = '\0';
    }
    cbm_dir_t *dir = cbm_opendir(dir_path);
    if (!dir) {
        free(dir_path);
        return;
    }
    stage_name_list_t list = {0};
    cbm_dirent_t *entry;
    while ((entry = cbm_readdir(dir)) != NULL) {
        /* Any project's orphan, not just this one's: see
         * stage_entry_stage_length_any_base. `base` still anchors the log line
         * and the path rebuild below. */
        size_t stage_len = stage_entry_stage_length_any_base(entry->name);
        if (stage_len) {
            stage_name_list_add(&list, entry->name, stage_len);
        }
    }
    cbm_closedir(dir);
    for (int i = 0; i < list.count; i++) {
        size_t name_len = strlen(list.names[i]);
        char *stage_path = (char *)malloc(prefix_len + name_len + 1);
        if (stage_path) {
            memcpy(stage_path, final_path, prefix_len);
            memcpy(stage_path + prefix_len, list.names[i], name_len + 1);
            sweep_one_stage(stage_path);
            free(stage_path);
        }
        free(list.names[i]);
    }
    free(list.names);
    free(dir_path);
}

/* End a run whose exact no-op was proven on the live generation. Nothing was
 * staged, so nothing is sealed or renamed and the live database stays the
 * current generation. The checks publication makes on the run's sources and
 * destination still decide success, and the artifact is refreshed from the
 * live database exactly as it would be from a republished one. */
static int finish_live_noop(cbm_pipeline_t *p, const char *final_path) {
    cbm_userconfig_t *fresh_config = cbm_userconfig_load_with_source(p->repo_path);
    bool source_matches = cbm_pipeline_project_source_matches(p, fresh_config);
    cbm_userconfig_free(fresh_config);
    struct stat final_st;
    int rc = 0;
    if (!source_matches) {
        cbm_log_error("pipeline.err", "phase", "test_declarations_source_changed");
        rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
    } else if (stat(final_path, &final_st) != 0) {
        /* The destination vanished during the run: someone else owns it. */
        rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
    } else {
        rc = export_after_publish(p, final_path);
    }
    return rc;
}

int cbm_pipeline_run(cbm_pipeline_t *p) {
    /* Per-index attribution: peaks and phase totals are about THIS index, not
     * the process history, so they start clean here. The first mark opens
     * the labelled path; every pass.timing site below closes a phase. */
    cbm_mem_class_reset_peaks();
    cbm_mem_phase_reset();
    cbm_mem_phase_mark("pipeline.begin");
    if (!p) {
        return CBM_NOT_FOUND;
    }
    /* Debug-level setup markers up to discovery, the first info line: a run
     * that stops before it is named by the last step printed. */
    cbm_log_debug("pipeline.setup", "step", "stage");
    pipeline_release_test_config(p);
    p->started = (int64_t)time(NULL);
    p->export_error[0] = '\0';
    p->resource_violation = (cbm_index_resource_violation_t){0};
    char *final_path = resolve_db_path(p);
    int storage_rc =
        final_path && ensure_db_parent(final_path)
            ? cbm_pipeline_storage_admit(p, CBM_PIPELINE_STORAGE_PREFLIGHT, final_path, NULL)
            : CBM_NOT_FOUND;
    if (storage_rc != 0) {
        free(final_path);
        return storage_rc;
    }
    struct stat final_st;
    bool final_existed = stat(final_path, &final_st) == 0;
    sweep_orphan_stages(final_path);
    char *staging_path = create_staging_path(final_path);
    if (!staging_path) {
        free(final_path);
        return CBM_NOT_FOUND;
    }

    /* The existing generation is copied into the stage only when routing
     * needs a copy (materialize_stage_backup): an exact no-op is proven on
     * the live generation and copies nothing -- on a kernel-scale index the
     * copy alone was a 19 GB write per unchanged re-index. */
    p->final_existed = final_existed;
    p->existing_generation = final_existed;
    char *configured_db_path = p->db_path;
    p->db_path = strdup(staging_path);
    if (!p->db_path) {
        p->db_path = configured_db_path;
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        return CBM_NOT_FOUND;
    }
    p->stage_backup_pending = final_existed;
    p->backup_succeeded = false;
    p->live_noop = false;
    p->live_db_path = final_path;
    cbm_log_debug("pipeline.setup", "step", "staged");
    int rc = cbm_pipeline_run_staged(p);
    free(p->db_path);
    p->db_path = configured_db_path;
    bool backup_succeeded = p->backup_succeeded;
    bool live_noop = p->live_noop;
    p->stage_backup_pending = false;
    p->live_noop = false;
    p->live_db_path = NULL;

    /* Report WHY the run stopped. Everything below happens before the final
     * rename, so the live database is still the previous generation and an
     * abort is genuinely non-destructive -- a caller that cannot tell an
     * aborted run from a failed persist cannot tell whether its data survived.
     * The staging file is discarded on every one of these paths. */
    if (rc == 0) {
        rc = cbm_pipeline_storage_admit(p, CBM_PIPELINE_STORAGE_GROWTH, final_path, staging_path);
    }
    if (rc != 0) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return rc;
    }
    /* A cancelled run and a live no-op both end here without publishing:
     * the stage placeholder is discarded, and only the no-op goes on to
     * finish on the live generation. */
    bool cancelled = check_cancel(p);
    if (cancelled || live_noop) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        rc = cancelled ? CBM_PIPELINE_ABORT_PRESERVE_DB : finish_live_noop(p, final_path);
        free(final_path);
        pipeline_release_test_config(p);
        return rc;
    }
    if (seal_staging_db(staging_path) != 0) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return CBM_PIPELINE_PERSIST_FAILED;
    }

    if (p->before_publish_hook) {
        p->before_publish_hook(p, staging_path, p->before_publish_hook_ctx);
    }
    if (check_cancel(p)) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* A test hook may inspect the DB through SQLite and re-enable WAL mode;
     * seal once more before installing the standalone main file. */
    int post_hook_rc = seal_staging_db(staging_path) == 0
                           ? cbm_pipeline_storage_admit(p, CBM_PIPELINE_STORAGE_PREPUBLISH,
                                                        final_path, staging_path)
                           : CBM_PIPELINE_PERSIST_FAILED;
    if (post_hook_rc != 0) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return post_hook_rc;
    }

    /* Check after the before-publish hook and the final seal, while the
     * original bytes are still owned. ERROR and absent/present changes abort. */
    cbm_userconfig_t *fresh_config = cbm_userconfig_load_with_source(p->repo_path);
    bool source_matches = cbm_pipeline_project_source_matches(p, fresh_config);
    cbm_userconfig_free(fresh_config);
    bool publish_allowed = source_matches;
    if (!source_matches) {
        cbm_log_error("pipeline.err", "phase", "test_declarations_source_changed");
    } else if (p->publish_gate && !p->publish_gate(p->publish_gate_ctx)) {
        /* Last point at which the serving database is still untouched: the
         * destination preparation below may already move it aside. */
        cbm_log_warn("pipeline.publish_refused", "path", final_path);
        publish_allowed = false;
    }
    if (!publish_allowed) {
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    cbm_replacement_prepare_t prepared = {0};
    int prepare_rc =
        prepare_publish_destination(final_path, final_existed, backup_succeeded, &prepared);
    if (prepare_rc != 0) {
        cbm_log_error("pipeline.err", "phase", "publish", "path", final_path);
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return prepare_rc;
    }
    if ((p->rename_hook ? p->rename_hook(staging_path, final_path, p->rename_hook_ctx)
                        : cbm_rename_replace(staging_path, final_path)) != 0) {
        cbm_log_error("pipeline.err", "phase", "publish", "path", final_path);
        /* Put a quarantined destination back: the publish did not happen, so
         * leaving the previous generation parked under .corrupt would present
         * the caller with no database at all. */
        (void)rollback_quarantined_generation(final_path, &prepared);
        cleanup_staging_db(staging_path);
        free(staging_path);
        free(final_path);
        pipeline_release_test_config(p);
        return CBM_PIPELINE_PERSIST_FAILED;
    }

    stage_owner_release(staging_path);
    rc = export_after_publish(p, final_path);
    free(staging_path);
    free(final_path);
    pipeline_release_test_config(p);
    return rc;
}

/* Frozen candidate publication: a private destination, never artifact export. */
static bool frozen_separator(char c) {
#ifdef _WIN32
    return c == '/' || c == '\\';
#else
    return c == '/';
#endif
}

static unsigned char frozen_path_char(unsigned char c) {
#ifdef _WIN32
    if (c == '\\')
        return '/';
    if (c >= 'A' && c <= 'Z')
        return (unsigned char)(c + ('a' - 'A'));
#endif
    return c;
}

static bool frozen_same_path(const char *a, const char *b) {
    while (*a && *b && frozen_path_char((unsigned char)*a) == frozen_path_char((unsigned char)*b)) {
        a++;
        b++;
    }
    return *a == '\0' && *b == '\0';
}

static bool frozen_under_root(const char *root, const char *path) {
    size_t i = 0;
    while (root[i] && path[i] &&
           frozen_path_char((unsigned char)root[i]) == frozen_path_char((unsigned char)path[i]))
        i++;
    return root[i] == '\0' && (path[i] == '\0' || frozen_separator(path[i]) ||
                               (i > 0 && frozen_separator(root[i - 1])));
}

static bool frozen_parent_path(const char *path, char out[CBM_SZ_4K]) {
    const char *last = NULL;
    for (const char *at = path; *at; at++) {
        if (frozen_separator(*at))
            last = at;
    }
    if (!last || !last[1] || strcmp(last + 1, ".") == 0 || strcmp(last + 1, "..") == 0)
        return false;
    size_t len = (size_t)(last - path);
    if (len == 0)
        len = 1;
#ifdef _WIN32
    if (len == 2 && path[1] == ':')
        len = 3;
#endif
    memcpy(out, path, len);
    out[len] = '\0';
    return true;
}

static cbm_pipeline_frozen_status_t frozen_absent_destination(const char *path) {
    static const char *const suffixes[] = {"", "-wal", "-shm", "-journal"};
    for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
        char buffer[CBM_SZ_4K + 16];
        int n = snprintf(buffer, sizeof(buffer), "%s%s", path, suffixes[i]);
        if (n < 0 || (size_t)n >= sizeof(buffer))
            return CBM_PIPELINE_FROZEN_INVALID;
        cbm_path_info_t info;
        int rc = cbm_path_info_utf8(buffer, &info);
        if (rc == CBM_PATH_INFO_OK)
            return CBM_PIPELINE_FROZEN_DEST_EXISTS;
        if (rc != CBM_PATH_INFO_ABSENT)
            return CBM_PIPELINE_FROZEN_IO;
    }
    return CBM_PIPELINE_FROZEN_OK;
}

static cbm_pipeline_frozen_status_t frozen_check_directories(cbm_pipeline_frozen_t *owner,
                                                             bool initial) {
    cbm_pipeline_t *p = owner->pipeline;
    char parent[CBM_SZ_4K];
    if (!frozen_parent_path(p->db_path, parent))
        return CBM_PIPELINE_FROZEN_INVALID;
    cbm_path_info_t root_info, parent_info;
    if (cbm_path_info_utf8(p->repo_path, &root_info) != CBM_PATH_INFO_OK ||
        cbm_path_info_utf8(parent, &parent_info) != CBM_PATH_INFO_OK)
        return CBM_PIPELINE_FROZEN_IO;
    if (!root_info.is_directory || root_info.is_symlink || !parent_info.is_directory ||
        parent_info.is_symlink)
        return CBM_PIPELINE_FROZEN_INVALID;
    char canonical_root[CBM_SZ_4K], canonical_parent[CBM_SZ_4K];
    if (!cbm_canonical_path(p->repo_path, canonical_root, sizeof(canonical_root)) ||
        !cbm_canonical_path(parent, canonical_parent, sizeof(canonical_parent)))
        return CBM_PIPELINE_FROZEN_IO;
    if (frozen_under_root(canonical_root, canonical_parent))
        return CBM_PIPELINE_FROZEN_INVALID;
    if (!initial && (!frozen_same_path(canonical_root, owner->canonical_root) ||
                     !frozen_same_path(canonical_parent, owner->canonical_parent)))
        return CBM_PIPELINE_FROZEN_INPUT_CHANGED;
    if (initial) {
        memcpy(owner->canonical_root, canonical_root, strlen(canonical_root) + 1);
        memcpy(owner->canonical_parent, canonical_parent, strlen(canonical_parent) + 1);
    }
    return frozen_absent_destination(p->db_path);
}

static cbm_pipeline_frozen_status_t frozen_diagnostic_status(const cbm_pipeline_t *p) {
    unsigned flags = p->frozen->diagnostic_flags;
    if (flags & CBM_PIPELINE_FROZEN_DIAGNOSTIC_OOM)
        return CBM_PIPELINE_FROZEN_OOM;
    unsigned recorded = (unsigned)CBM_PIPELINE_FROZEN_PARSE_GAP |
                        (unsigned)CBM_PIPELINE_FROZEN_TEST_DECLARATION_GAP;
    return (flags & ~recorded) ? CBM_PIPELINE_FROZEN_PIPELINE_ERROR : CBM_PIPELINE_FROZEN_OK;
}

static cbm_pipeline_frozen_status_t frozen_run_status(cbm_pipeline_t *p, int rc) {
    if (p->frozen->failure == CBM_PIPELINE_FROZEN_IO)
        return CBM_PIPELINE_FROZEN_IO;
    if (check_cancel(p))
        return CBM_PIPELINE_FROZEN_CANCELLED;
    if (p->frozen->failure != CBM_PIPELINE_FROZEN_OK)
        return p->frozen->failure;
    if (rc == CBM_PIPELINE_RESOURCE_LIMIT || rc == CBM_PIPELINE_ABORT_OVER_BUDGET)
        return CBM_PIPELINE_FROZEN_LIMIT;
    if (rc == CBM_PIPELINE_PERSIST_FAILED)
        return CBM_PIPELINE_FROZEN_IO;
    return rc == 0 ? frozen_diagnostic_status(p) : CBM_PIPELINE_FROZEN_PIPELINE_ERROR;
}

static cbm_pipeline_frozen_status_t frozen_run_stage(cbm_pipeline_t *p, const char *stage) {
    char *destination = p->db_path;
    char *stage_copy = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, stage);
    if (!stage_copy)
        return CBM_PIPELINE_FROZEN_OOM;
    p->db_path = stage_copy;
    /* A base candidate becomes the stage's existing generation, so the route
     * below may repair it instead of rebuilding. */
    bool based = p->frozen->base_db_path != NULL;
    if (based && cbm_store_backup_path(p->frozen->base_db_path, stage_copy) != CBM_STORE_OK) {
        p->db_path = destination;
        cbm_free(CBM_MEM_CLASS_OTHER, stage_copy);
        return CBM_PIPELINE_FROZEN_IO;
    }
    p->existing_generation = based;
    p->final_existed = based;
    int rc = cbm_pipeline_run_staged(p);
    p->db_path = destination;
    cbm_free(CBM_MEM_CLASS_OTHER, stage_copy);
    return frozen_run_status(p, rc);
}

static cbm_pipeline_frozen_status_t frozen_reconcile(cbm_pipeline_t *p) {
    cbm_file_hash_t *fresh = NULL;
    int count = 0;
    int rc = cbm_pipeline_build_fresh_semantic_manifest(p, p->project_name, &fresh, &count);
    bool equal = rc == 0 && cbm_pipeline_frozen_manifests_equal(
                                p, p->frozen->baseline, p->frozen->baseline_count, fresh, count);
    cbm_pipeline_free_semantic_manifest(fresh, count);
    if (check_cancel(p))
        return CBM_PIPELINE_FROZEN_CANCELLED;
    if (rc == CBM_DISCOVER_LIMIT_EXCEEDED)
        return CBM_PIPELINE_FROZEN_LIMIT;
    if (rc != 0)
        return CBM_PIPELINE_FROZEN_IO;
    return equal ? CBM_PIPELINE_FROZEN_OK : CBM_PIPELINE_FROZEN_INPUT_CHANGED;
}

static cbm_pipeline_frozen_status_t frozen_before_commit(cbm_pipeline_t *p, const char *stage) {
    if (check_cancel(p))
        return CBM_PIPELINE_FROZEN_CANCELLED;
    if (seal_staging_db(stage) != 0)
        return CBM_PIPELINE_FROZEN_IO;
    if (p->before_publish_hook)
        p->before_publish_hook(p, stage, p->before_publish_hook_ctx);
    if (check_cancel(p))
        return CBM_PIPELINE_FROZEN_CANCELLED;
    if (seal_staging_db(stage) != 0)
        return CBM_PIPELINE_FROZEN_IO;
    cbm_pipeline_frozen_status_t status = frozen_reconcile(p);
    if (status != CBM_PIPELINE_FROZEN_OK)
        return status;
    status = frozen_check_directories(p->frozen, false);
    if (status != CBM_PIPELINE_FROZEN_OK)
        return status;
    return check_cancel(p) ? CBM_PIPELINE_FROZEN_CANCELLED : frozen_diagnostic_status(p);
}

static cbm_pipeline_frozen_status_t frozen_commit(cbm_pipeline_t *p, const char *stage) {
    int rc = p->rename_hook ? p->rename_hook(stage, p->db_path, p->rename_hook_ctx)
                            : cbm_rename_noreplace(stage, p->db_path);
    if (rc != 0) {
        cbm_pipeline_frozen_status_t absence = frozen_absent_destination(p->db_path);
        return absence == CBM_PIPELINE_FROZEN_DEST_EXISTS ? absence : CBM_PIPELINE_FROZEN_IO;
    }
    cbm_path_info_t info;
    if (cbm_path_info_utf8(p->db_path, &info) != CBM_PATH_INFO_OK || !info.is_regular ||
        info.is_symlink || cbm_path_info_utf8(stage, &info) != CBM_PATH_INFO_ABSENT)
        return CBM_PIPELINE_FROZEN_IO;
    return stage_owner_release(stage) == 0 ? CBM_PIPELINE_FROZEN_OK : CBM_PIPELINE_FROZEN_IO;
}

static cbm_pipeline_frozen_status_t frozen_build_locked(cbm_pipeline_frozen_t *owner) {
    cbm_pipeline_t *p = owner->pipeline;
    if (check_cancel(p))
        return CBM_PIPELINE_FROZEN_CANCELLED;
    cbm_pipeline_frozen_status_t status = frozen_check_directories(owner, true);
    if (status != CBM_PIPELINE_FROZEN_OK)
        return status;
    char *stage = create_staging_path_impl(p->db_path, p);
    if (!stage)
        return CBM_PIPELINE_FROZEN_IO;
    if (owner->failure == CBM_PIPELINE_FROZEN_IO)
        status = CBM_PIPELINE_FROZEN_IO;
    if (status == CBM_PIPELINE_FROZEN_OK)
        status = frozen_run_stage(p, stage);
    if (status == CBM_PIPELINE_FROZEN_OK)
        status = frozen_before_commit(p, stage);
    if (status == CBM_PIPELINE_FROZEN_OK)
        status = frozen_commit(p, stage);
    if (status != CBM_PIPELINE_FROZEN_OK && discard_generation_stage(stage) != 0)
        status = CBM_PIPELINE_FROZEN_IO;
    free(stage);
    return status;
}

cbm_pipeline_frozen_status_t cbm_pipeline_frozen_build(cbm_pipeline_frozen_t *owner) {
    if (!owner || owner->state != FROZEN_READY)
        return CBM_PIPELINE_FROZEN_INVALID;
    if (!cbm_pipeline_try_lock())
        return CBM_PIPELINE_FROZEN_BUSY;
    owner->state = FROZEN_BUILDING;
    const cbm_userconfig_t *previous = cbm_get_user_lang_config();
    cbm_pipeline_frozen_status_t status = frozen_build_locked(owner);
    cbm_set_user_lang_config(previous);
    cbm_pipeline_unlock();
    owner->state = status == CBM_PIPELINE_FROZEN_OK ? FROZEN_CANDIDATE : FROZEN_FAILED;
    return status;
}
