/*
 * pipeline_incremental.c — Disk-based incremental re-indexing.
 *
 * Operates on the existing SQLite DB directly (not RAM-first graph buffer).
 * Compares file mtime+size against stored hashes to classify changed/unchanged.
 * Deletes changed files' nodes (edges cascade via ON DELETE CASCADE),
 * re-parses only changed files through passes into a temp graph buffer,
 * then merges new nodes/edges into the disk DB. Persists updated hashes.
 *
 * Called from pipeline.c when a DB with stored hashes already exists.
 */
#include "foundation/constants.h"

enum { INCR_RING_BUF = 4, INCR_RING_MASK = 3, INCR_TS_BUF = 24 };
#include "pipeline/pipeline.h"
#include <stdio.h>
#include <time.h>
#include "pipeline/include_path.h"
#include "pipeline/lsp_surface.h"
#include "foundation/mem_core.h"
#include "pipeline/pass_lsp_cross.h"
#include "sqlite3.h"
#include "yyjson/yyjson.h"
#include "pipeline/pipeline_internal.h"
#include "cbm.h"
#include "helpers.h" /* cbm_fqn_module */
#include "pipeline/doc_links.h"
#include "pipeline/rust_scope.h"
#include "pipeline/scope_closure.h"
#include "pipeline/site_bind.h"
#include "store/store.h"
#include "graph_buffer/graph_buffer.h"
#include "discover/discover.h"
#include "foundation/log.h"
#include "foundation/dyn_array.h"
#include "foundation/hash_table.h"
#include "foundation/mem_core.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/limits.h" /* cbm_max_file_bytes */
#include "foundation/platform.h"
#include "foundation/sha256.h"
#include "result_spill.h"

#include <ctype.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <stdatomic.h>
#include <stdint.h>
#include <limits.h>

/* ── Constants ───────────────────────────────────────────────────── */

#define CBM_MS_PER_SEC 1000.0
#define CBM_NS_PER_MS 1000000.0
#define CBM_NS_PER_SEC 1000000000LL

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
/* One-shot fault injection for the parallel incremental result cache. The
 * production build has no hook or branch at this allocation site. */
static atomic_bool g_incr_test_fail_result_cache_alloc = false;
static atomic_bool g_incr_test_force_legacy_partial = false;
static atomic_int g_incr_test_last_route = CBM_INCREMENTAL_ROUTE_NONE;

void cbm_pipeline_incremental_test_fail_result_cache_alloc_once(void) {
    atomic_store(&g_incr_test_fail_result_cache_alloc, true);
}

void cbm_pipeline_incremental_test_force_legacy_partial_once(void) {
    atomic_store(&g_incr_test_force_legacy_partial, true);
}

cbm_incremental_route_t cbm_pipeline_incremental_test_last_route(void) {
    return (cbm_incremental_route_t)atomic_load(&g_incr_test_last_route);
}

/* The last closure plan's counters (an accepted plan) or decline reason. */
static atomic_int g_incr_test_plan_files = -1;
static atomic_int g_incr_test_plan_surface_changed = -1;
static atomic_int g_incr_test_plan_dependents = -1;
static _Atomic(const char *) g_incr_test_plan_decline = NULL;

cbm_incremental_closure_plan_t cbm_pipeline_incremental_test_last_closure_plan(void) {
    return (cbm_incremental_closure_plan_t){.files = atomic_load(&g_incr_test_plan_files),
                                            .surface_changed =
                                                atomic_load(&g_incr_test_plan_surface_changed),
                                            .dependents = atomic_load(&g_incr_test_plan_dependents),
                                            .decline = atomic_load(&g_incr_test_plan_decline)};
}

static void incr_test_note_plan(int files, int surface_changed, int dependents,
                                const char *decline) {
    atomic_store(&g_incr_test_plan_files, files);
    atomic_store(&g_incr_test_plan_surface_changed, surface_changed);
    atomic_store(&g_incr_test_plan_dependents, dependents);
    atomic_store(&g_incr_test_plan_decline, decline);
}

void cbm_pipeline_incremental_test_reset_faults(void) {
    atomic_store(&g_incr_test_fail_result_cache_alloc, false);
    atomic_store(&g_incr_test_force_legacy_partial, false);
    atomic_store(&g_incr_test_last_route, CBM_INCREMENTAL_ROUTE_NONE);
    incr_test_note_plan(-1, -1, -1, NULL);
    cbm_pipeline_persist_test_reset_faults();
}

static bool incr_test_take_result_cache_alloc_failure(void) {
    return atomic_exchange(&g_incr_test_fail_result_cache_alloc, false);
}

static bool incr_test_take_force_legacy_partial(void) {
    return atomic_exchange(&g_incr_test_force_legacy_partial, false);
}

static void incr_test_set_last_route(cbm_incremental_route_t route) {
    atomic_store(&g_incr_test_last_route, route);
}
#endif

/* ── Timing helper (same as pipeline.c) ──────────────────────────── */

static double elapsed_ms(struct timespec start) {
    struct timespec now;
    cbm_clock_gettime(CLOCK_MONOTONIC, &now);
    double s = (double)(now.tv_sec - start.tv_sec);
    double ns = (double)(now.tv_nsec - start.tv_nsec);
    return (s * CBM_MS_PER_SEC) + (ns / CBM_NS_PER_MS);
}

/* itoa into static buffer — matches pipeline.c helper */
static const char *itoa_buf(int v) {
    static _Thread_local char buf[INCR_RING_BUF][INCR_TS_BUF];
    static _Thread_local int idx = 0;
    idx = (idx + SKIP_ONE) & INCR_RING_MASK;
    snprintf(buf[idx], sizeof(buf[idx]), "%d", v);
    return buf[idx];
}

/* #1300: the purge of stale per-file nodes can run for a long time on a large
 * persisted graph (reported: hundreds of files against ~268k stored hashes),
 * and it logged nothing between incremental.edge_snapshot and
 * incremental.purge — a stall there and a clean exit left no trace of where
 * the run was. Progress is counts only: a ceiling stride keeps it to at most
 * INCR_PURGE_PROGRESS_STEPS lines plus the final one, never one per file. */
enum { INCR_PURGE_PROGRESS_STEPS = 20 };

static void incr_purge_progress(int done, int total, struct timespec start) {
    int stride = (total + INCR_PURGE_PROGRESS_STEPS - SKIP_ONE) / INCR_PURGE_PROGRESS_STEPS;
    if (stride < SKIP_ONE) {
        stride = SKIP_ONE;
    }
    if (done % stride == 0 || done == total) {
        cbm_log_info("incremental.purge.progress", "files_done", itoa_buf(done), "files_total",
                     itoa_buf(total), "elapsed_ms", itoa_buf((int)elapsed_ms(start)));
    }
}

static const char *incr_mode_name(int mode) {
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

/* ── Exact semantic manifest ───────────────────────────────────── */

typedef struct {
    cbm_file_hash_t *items;
    int count;
    int cap;
    CBMHashTable *seen_paths;
    cbm_pipeline_t *frozen; /* optional cooperative frozen checkpoint */
} semantic_manifest_builder_t;

static int semantic_manifest_cmp(const void *a, const void *b) {
    const cbm_file_hash_t *ma = a;
    const cbm_file_hash_t *mb = b;
    return strcmp(ma->rel_path, mb->rel_path);
}

static bool semantic_manifest_is_virtual_path(const char *rel_path) {
    return rel_path &&
           strncmp(rel_path, CBM_SEMANTIC_INPUT_PREFIX, strlen(CBM_SEMANTIC_INPUT_PREFIX)) == 0;
}

void cbm_pipeline_free_semantic_manifest(cbm_file_hash_t *manifest, int count) {
    if (!manifest) {
        return;
    }
    for (int i = 0; i < count; i++) {
        free((void *)manifest[i].project);
        free((void *)manifest[i].rel_path);
        free((void *)manifest[i].sha256);
    }
    free(manifest);
}

/* Hash a stable file generation. A concurrent edit is retried once; a second
 * race fails closed so a mixed-generation manifest can never be published. */
static bool semantic_manifest_read_digest(const char *path, cbm_sha256_ctx *sha,
                                          cbm_pipeline_t *frozen) {
    FILE *file = cbm_fopen(path, "rb");
    if (!file)
        return false;
    (void)setvbuf(file, NULL, _IONBF, 0);
    unsigned char buf[CBM_SZ_64K];
    size_t len;
    bool valid = true;
    while ((len = fread(buf, 1, sizeof(buf), file)) > 0) {
        if (cbm_pipeline_frozen_checkpoint(frozen)) {
            valid = false;
            break;
        }
        cbm_sha256_update(sha, buf, len);
    }
    valid = valid && !ferror(file);
    if (fclose(file) != 0)
        valid = false;
    return valid;
}

static bool semantic_manifest_regular(const char *path, cbm_path_info_t *info) {
    return cbm_path_info_utf8(path, info) == 0 && info->is_regular && !info->is_symlink;
}

static void semantic_manifest_finish_digest(cbm_sha256_ctx *sha, char out[CBM_SHA256_HEX_LEN + 1]) {
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(sha, digest);
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        out[i * 2] = hex[digest[i] >> 4];
        out[i * 2 + 1] = hex[digest[i] & 0x0f];
    }
    out[CBM_SHA256_HEX_LEN] = '\0';
}

static int semantic_manifest_hash_file_ex(const char *abs_path, char out[CBM_SHA256_HEX_LEN + 1],
                                          int64_t *mtime_ns, int64_t *size,
                                          cbm_pipeline_t *frozen) {
    for (int attempt = 0; attempt < 2; attempt++) {
        cbm_path_info_t before, after;
        if (!semantic_manifest_regular(abs_path, &before))
            return CBM_NOT_FOUND;
        cbm_sha256_ctx sha;
        cbm_sha256_init(&sha);
        if (!semantic_manifest_read_digest(abs_path, &sha, frozen) ||
            !semantic_manifest_regular(abs_path, &after))
            return CBM_NOT_FOUND;
        if (before.size != after.size || before.mtime_ns != after.mtime_ns)
            continue;
        semantic_manifest_finish_digest(&sha, out);
        *mtime_ns = after.mtime_ns;
        *size = after.size;
        return 0;
    }
    cbm_log_warn("semantic_manifest.raced", "path", abs_path);
    return CBM_NOT_FOUND;
}

static int semantic_manifest_hash_file(const char *path, char out[CBM_SHA256_HEX_LEN + 1],
                                       int64_t *mtime, int64_t *size) {
    return semantic_manifest_hash_file_ex(path, out, mtime, size, NULL);
}

static bool semantic_manifest_reserve(semantic_manifest_builder_t *builder) {
    if (builder->count != builder->cap)
        return true;
    if (builder->cap > INT_MAX / 2)
        return false;
    int capacity = builder->cap > 0 ? builder->cap * 2 : CBM_SZ_64;
    if ((size_t)capacity > SIZE_MAX / sizeof(*builder->items))
        return false;
    cbm_file_hash_t *items = realloc(builder->items, (size_t)capacity * sizeof(*items));
    if (!items)
        return false;
    builder->items = items;
    builder->cap = capacity;
    return true;
}

static int semantic_manifest_add_digest(semantic_manifest_builder_t *builder, const char *project,
                                        const char *rel_path, const char *sha, int64_t mtime_ns,
                                        int64_t size) {
    if (!builder || !project || !rel_path || !rel_path[0] || !sha ||
        strlen(sha) != CBM_SHA256_HEX_LEN || cbm_ht_has(builder->seen_paths, rel_path)) {
        return CBM_NOT_FOUND;
    }
    for (int i = 0; i < CBM_SHA256_HEX_LEN; i++) {
        if (!((sha[i] >= '0' && sha[i] <= '9') || (sha[i] >= 'a' && sha[i] <= 'f'))) {
            return CBM_NOT_FOUND;
        }
    }
    if (!semantic_manifest_reserve(builder))
        return CBM_NOT_FOUND;
    char *project_copy = strdup(project);
    char *path_copy = strdup(rel_path);
    char *sha_copy = strdup(sha);
    if (!project_copy || !path_copy || !sha_copy) {
        free(project_copy);
        free(path_copy);
        free(sha_copy);
        return CBM_NOT_FOUND;
    }
    uint32_t before_count = cbm_ht_count(builder->seen_paths);
    cbm_ht_set(builder->seen_paths, path_copy, path_copy);
    if (cbm_ht_count(builder->seen_paths) != before_count + 1U) {
        free(project_copy);
        free(path_copy);
        free(sha_copy);
        return CBM_NOT_FOUND;
    }
    builder->items[builder->count++] = (cbm_file_hash_t){
        .project = project_copy,
        .rel_path = path_copy,
        .sha256 = sha_copy,
        .mtime_ns = mtime_ns,
        .size = size,
    };
    return 0;
}

/* A changed set of indexed include targets can affect unchanged importers.
 * Both manifest routes use the discovered list for this dependency. */
static int semantic_manifest_add_include_listing(semantic_manifest_builder_t *builder,
                                                 const char *project, const cbm_file_info_t *files,
                                                 int file_count) {
    for (int i = 0; i < file_count; i++) {
        if (cbm_pipeline_frozen_checkpoint(builder->frozen)) {
            return CBM_NOT_FOUND;
        }
        if (cbm_include_path_row(files[i].language)) {
            char digest[CBM_SHA256_HEX_LEN + 1];
            int rc = cbm_include_path_inventory_digest(files, file_count, digest);
            if (rc != 0 || cbm_pipeline_frozen_checkpoint(builder->frozen)) {
                return CBM_NOT_FOUND;
            }
            return semantic_manifest_add_digest(builder, project,
                                                CBM_SEMANTIC_INPUT_INCLUDE_LISTING, digest, 0, 0);
        }
    }
    return 0;
}

static int semantic_manifest_add(semantic_manifest_builder_t *builder, const char *project,
                                 const char *rel_path, const char *abs_path) {
    if (cbm_pipeline_frozen_checkpoint(builder->frozen))
        return CBM_NOT_FOUND;
    if (!rel_path || !rel_path[0]) {
        return 0;
    }
    /* Reserved rows are synthetic and can never be supplied by discovery. */
    if (semantic_manifest_is_virtual_path(rel_path)) {
        return CBM_NOT_FOUND;
    }
    if (cbm_ht_has(builder->seen_paths, rel_path)) {
        return 0;
    }
    char sha[CBM_SHA256_HEX_LEN + 1];
    int64_t mtime_ns = 0;
    int64_t size = 0;
    if (semantic_manifest_hash_file_ex(abs_path, sha, &mtime_ns, &size, builder->frozen) != 0) {
        cbm_log_error("semantic_manifest.err", "path", abs_path);
        return CBM_NOT_FOUND;
    }
    return semantic_manifest_add_digest(builder, project, rel_path, sha, mtime_ns, size);
}

static void semantic_manifest_git_digest(const cbm_git_context_t *git_ctx,
                                         char out[CBM_SHA256_HEX_LEN + 1]) {
    static const char domain[] = "cbm-semantic-git-context-v1";
    cbm_sha256_ctx sha;
    cbm_sha256_init(&sha);
    cbm_sha256_update(&sha, domain, sizeof(domain));
#define HASH_GIT_BOOL(field)                                      \
    do {                                                          \
        const char value = git_ctx && git_ctx->field ? '1' : '0'; \
        cbm_sha256_update(&sha, #field, sizeof(#field));          \
        cbm_sha256_update(&sha, &value, sizeof(value));           \
    } while (0)
#define HASH_GIT_STRING(field)                                               \
    do {                                                                     \
        const char *value = git_ctx && git_ctx->field ? git_ctx->field : ""; \
        cbm_sha256_update(&sha, #field, sizeof(#field));                     \
        cbm_sha256_update(&sha, value, strlen(value) + 1);                   \
    } while (0)
    HASH_GIT_BOOL(is_git);
    HASH_GIT_BOOL(is_worktree);
    HASH_GIT_BOOL(is_detached);
    HASH_GIT_BOOL(root_exists);
    HASH_GIT_STRING(branch);
    HASH_GIT_STRING(branch_slug);
    HASH_GIT_STRING(head_sha);
    HASH_GIT_STRING(base_sha);
#undef HASH_GIT_BOOL
#undef HASH_GIT_STRING
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&sha, digest);
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        out[i * 2] = hex[digest[i] >> 4];
        out[i * 2 + 1] = hex[digest[i] & 0x0f];
    }
    out[CBM_SHA256_HEX_LEN] = '\0';
}

static bool semantic_manifest_package_control(const char *name) {
    if (!name) {
        return false;
    }
    size_t len = strlen(name);
    return strcmp(name, "package.json") == 0 || strcmp(name, "go.mod") == 0 ||
           strcmp(name, "Cargo.toml") == 0 || strcmp(name, "pyproject.toml") == 0 ||
           strcmp(name, "composer.json") == 0 || strcmp(name, "pubspec.yaml") == 0 ||
           strcmp(name, "pom.xml") == 0 || strcmp(name, "build.gradle") == 0 ||
           strcmp(name, "build.gradle.kts") == 0 || strcmp(name, "mix.exs") == 0 ||
           strcmp(name, "Package.swift") == 0 ||
           (len >= 8 && strcmp(name + len - 8, ".gemspec") == 0);
}

static int semantic_manifest_walk_controls(semantic_manifest_builder_t *builder,
                                           const char *project, const char *abs_dir,
                                           const char *rel_dir, int depth, char **excluded_dirs,
                                           int excluded_count);

/* Control files are the only regular files the walk records. */
static bool semantic_manifest_control_name(const char *rel_dir, const char *name) {
    bool root_control = (!rel_dir || !rel_dir[0]) && (strcmp(name, ".cbmignore") == 0 ||
                                                      strcmp(name, ".codebase-memory.json") == 0);
    /* A build context's ignore file (or BuildKit's <Dockerfile>.dockerignore)
     * shapes which files an image holds (pass_docker.c image_ignore), and
     * discovery indexes neither. */
    static const char DOCKERIGNORE[] = ".dockerignore";
    size_t nl = strlen(name);
    bool dockerignore = nl >= sizeof(DOCKERIGNORE) - SKIP_ONE &&
                        strcmp(name + nl - (sizeof(DOCKERIGNORE) - SKIP_ONE), DOCKERIGNORE) == 0;
    return strcmp(name, ".gitignore") == 0 || root_control ||
           semantic_manifest_package_control(name) || dockerignore;
}

/* True when the directory listing alone shows that the entry is not a
 * directory. A Windows listing always carries the attributes; on POSIX a
 * d_type of DT_UNKNOWN (0), which readdir could not resolve, proves nothing. */
static bool semantic_manifest_listed_non_directory(const cbm_dirent_t *entry) {
#ifdef _WIN32
    return !entry->is_dir;
#else
    return entry->d_type != 0 && !entry->is_dir;
#endif
}

static int semantic_manifest_control_entry(semantic_manifest_builder_t *builder,
                                           const char *project, const char *abs_dir,
                                           const char *rel_dir, int depth, char **excluded_dirs,
                                           int excluded_count, const cbm_dirent_t *entry) {
    const char *name = entry->name;
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0)
        return 0;
    char abs_path[CBM_SZ_4K], rel_path[CBM_SZ_4K];
    int abs_n = snprintf(abs_path, sizeof(abs_path), "%s/%s", abs_dir, name);
    int rel_n = rel_dir && rel_dir[0] ? snprintf(rel_path, sizeof(rel_path), "%s/%s", rel_dir, name)
                                      : snprintf(rel_path, sizeof(rel_path), "%s", name);
    if (abs_n < 0 || (size_t)abs_n >= sizeof(abs_path) || rel_n < 0 ||
        (size_t)rel_n >= sizeof(rel_path))
        return CBM_NOT_FOUND;
    /* Only directories and control files contribute, so an entry the listing
     * already shows to be neither is skipped without reading its metadata.
     * That read can fail on such an entry: on Windows the plain path of a file
     * named nul names the NUL device (#2646), and the plain path of a name
     * ending in a dot or a space does not reach the file. */
    bool control = semantic_manifest_control_name(rel_dir, name);
    if (!control && semantic_manifest_listed_non_directory(entry)) {
        return 0;
    }
    cbm_path_info_t info;
    if (cbm_path_info_utf8(abs_path, &info) != 0)
        return CBM_NOT_FOUND;
    if (info.is_symlink)
        return 0;
    if (info.is_directory) {
        if (cbm_pipeline_walk_skips_dir(name, rel_path, excluded_dirs, excluded_count))
            return 0;
        return semantic_manifest_walk_controls(builder, project, abs_path, rel_path, depth + 1,
                                               excluded_dirs, excluded_count);
    }
    return info.is_regular && control ? semantic_manifest_add(builder, project, rel_path, abs_path)
                                      : 0;
}

static int semantic_manifest_walk_controls(semantic_manifest_builder_t *builder,
                                           const char *project, const char *abs_dir,
                                           const char *rel_dir, int depth, char **excluded_dirs,
                                           int excluded_count) {
    enum { MANIFEST_WALK_MAX_DEPTH = 64 };
    if (depth >= MANIFEST_WALK_MAX_DEPTH)
        return 0;
    cbm_dir_t *dir = cbm_opendir(abs_dir);
    if (!dir) {
        /* A nested directory we can't open has no control files to
         * contribute; skip it like discover.c's walk_dir already does.
         * The root call (depth 0) still fails closed. */
        return depth == 0 ? CBM_NOT_FOUND : 0;
    }
    int rc = 0;
    cbm_dirent_t *entry;
    while (rc == 0 && (entry = cbm_readdir(dir)) != NULL) {
        rc = cbm_pipeline_frozen_checkpoint(builder->frozen);
        if (rc == 0)
            rc = semantic_manifest_control_entry(builder, project, abs_dir, rel_dir, depth,
                                                 excluded_dirs, excluded_count, entry);
    }
    cbm_closedir(dir);
    return rc;
}

/* Parallel pre-hash of the discovery list. Hashing dominates manifest cost
 * (tens of thousands of file reads; single-threaded it was the second-
 * largest block of a kernel-scale incremental run after publication), and
 * semantic_manifest_hash_file is pure per-file work, so the files fan out
 * across workers while ASSEMBLY stays serial and in discovery order — the
 * manifest bytes are identical to the serial build's, only sooner. */
typedef struct {
    const cbm_file_info_t *files;
    int file_count;
    int worker_id;
    int worker_count;
    char (*shas)[CBM_SHA256_HEX_LEN + 1];
    int64_t *mtimes;
    int64_t *sizes;
    int8_t *rcs;
} manifest_hash_worker_t;

static void *manifest_hash_worker(void *arg) {
    manifest_hash_worker_t *w = (manifest_hash_worker_t *)arg;
    for (int i = w->worker_id; i < w->file_count; i += w->worker_count) {
        if (!w->files[i].rel_path || !w->files[i].rel_path[0]) {
            w->rcs[i] = 1; /* assembly skips exactly as the serial path did */
            continue;
        }
        w->rcs[i] = semantic_manifest_hash_file(w->files[i].path, w->shas[i], &w->mtimes[i],
                                                &w->sizes[i]) == 0
                        ? 0
                        : -1;
    }
    return NULL;
}

enum { MANIFEST_PARALLEL_MIN_FILES = 64 };

int cbm_pipeline_build_semantic_manifest(const cbm_pipeline_t *p, const char *project,
                                         const char *repo_path, const cbm_file_info_t *files,
                                         int file_count, char **excluded_dirs, int excluded_count,
                                         const cbm_git_context_t *git_ctx,
                                         const cbm_userconfig_t *userconfig, cbm_file_hash_t **out,
                                         int *out_count) {
    if (!project || !repo_path || !out || !out_count || file_count < 0 ||
        (file_count > 0 && !files)) {
        return CBM_NOT_FOUND;
    }
    *out = NULL;
    *out_count = 0;
    semantic_manifest_builder_t builder = {0};
    uint64_t reserve = (uint64_t)(file_count > 0 ? file_count : 0) * 2U + CBM_SZ_64;
    if (reserve > UINT32_MAX) {
        reserve = UINT32_MAX;
    }
    builder.seen_paths = cbm_ht_create((uint32_t)reserve);
    if (!builder.seen_paths) {
        return CBM_NOT_FOUND;
    }
    int rc = 0;
    char git_digest[CBM_SHA256_HEX_LEN + 1];
    char absent_config_digest[CBM_SHA256_HEX_LEN + 1];
    semantic_manifest_git_digest(git_ctx, git_digest);
    cbm_sha256_hex("cbm-userconfig-unavailable-v1", strlen("cbm-userconfig-unavailable-v1"),
                   absent_config_digest);
    const char *global_config_digest =
        userconfig ? userconfig->global_source_sha256 : absent_config_digest;
    const char *project_config_digest =
        userconfig ? userconfig->project_source_sha256 : absent_config_digest;
    rc = semantic_manifest_add_digest(&builder, project, CBM_SEMANTIC_INPUT_GIT_CONTEXT, git_digest,
                                      0, 0);
    if (rc == 0) {
        rc = semantic_manifest_add_digest(&builder, project, CBM_SEMANTIC_INPUT_GLOBAL_CONFIG,
                                          global_config_digest, 0, 0);
    }
    if (rc == 0) {
        rc = semantic_manifest_add_digest(&builder, project, CBM_SEMANTIC_INPUT_PROJECT_CONFIG,
                                          project_config_digest, 0, 0);
    }
    if (rc == 0) {
        rc = semantic_manifest_add_include_listing(&builder, project, files, file_count);
    }
    struct timespec t_hash;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t_hash);
    int hash_workers = cbm_pipeline_worker_count(p);
    if (rc == 0 && file_count >= MANIFEST_PARALLEL_MIN_FILES && hash_workers > SKIP_ONE) {
        char (*shas)[CBM_SHA256_HEX_LEN + 1] = malloc((size_t)file_count * sizeof(*shas));
        int64_t *mtimes = calloc((size_t)file_count, sizeof(int64_t));
        int64_t *sizes = calloc((size_t)file_count, sizeof(int64_t));
        int8_t *rcs = calloc((size_t)file_count, sizeof(int8_t));
        cbm_thread_t *threads = calloc((size_t)hash_workers, sizeof(cbm_thread_t));
        manifest_hash_worker_t *workers = calloc((size_t)hash_workers, sizeof(*workers));
        if (shas && mtimes && sizes && rcs && threads && workers) {
            int spawned = 0;
            for (int w = 0; w < hash_workers; w++) {
                workers[w] = (manifest_hash_worker_t){.files = files,
                                                      .file_count = file_count,
                                                      .worker_id = w,
                                                      .worker_count = hash_workers,
                                                      .shas = shas,
                                                      .mtimes = mtimes,
                                                      .sizes = sizes,
                                                      .rcs = rcs};
                if (cbm_thread_create(&threads[w], 0, manifest_hash_worker, &workers[w]) != 0) {
                    break;
                }
                spawned++;
            }
            /* Workers that failed to spawn leave their stride to this
             * thread: run the remaining strides inline so every index is
             * covered exactly once. */
            for (int w = spawned; w < hash_workers; w++) {
                workers[w] = (manifest_hash_worker_t){.files = files,
                                                      .file_count = file_count,
                                                      .worker_id = w,
                                                      .worker_count = hash_workers,
                                                      .shas = shas,
                                                      .mtimes = mtimes,
                                                      .sizes = sizes,
                                                      .rcs = rcs};
                (void)manifest_hash_worker(&workers[w]);
            }
            for (int w = 0; w < spawned; w++) {
                cbm_thread_join(&threads[w]);
            }
            for (int i = 0; rc == 0 && i < file_count; i++) {
                if (rcs[i] == 1) {
                    continue;
                }
                if (rcs[i] != 0) {
                    cbm_log_error("semantic_manifest.err", "path", files[i].path);
                    rc = CBM_NOT_FOUND;
                    break;
                }
                if (cbm_ht_has(builder.seen_paths, files[i].rel_path)) {
                    continue;
                }
                rc = semantic_manifest_add_digest(&builder, project, files[i].rel_path, shas[i],
                                                  mtimes[i], sizes[i]);
            }
        } else {
            for (int i = 0; rc == 0 && i < file_count; i++) {
                rc = semantic_manifest_add(&builder, project, files[i].rel_path, files[i].path);
            }
        }
        free(shas);
        free(mtimes);
        free(sizes);
        free(rcs);
        free(threads);
        free(workers);
    } else {
        for (int i = 0; rc == 0 && i < file_count; i++) {
            rc = semantic_manifest_add(&builder, project, files[i].rel_path, files[i].path);
        }
    }
    cbm_log_info("pass.timing", "pass", "semantic_manifest_hash", "files", itoa_buf(file_count),
                 "workers", itoa_buf(hash_workers), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t_hash)));
    if (rc == 0) {
        rc = semantic_manifest_walk_controls(&builder, project, repo_path, "", 0, excluded_dirs,
                                             excluded_count);
    }
    if (rc == 0) {
        cbm_path_alias_collection_t *aliases =
            cbm_load_path_aliases_excluded(repo_path, excluded_dirs, excluded_count);
        if (aliases) {
            for (int i = 0; rc == 0 && i < aliases->count; i++) {
                const char *rel = aliases->scopes[i].source_rel_path;
                if (!rel) {
                    continue;
                }
                char abs_path[CBM_SZ_4K];
                int n = snprintf(abs_path, sizeof(abs_path), "%s/%s", repo_path, rel);
                rc = (n < 0 || n >= (int)sizeof(abs_path))
                         ? CBM_NOT_FOUND
                         : semantic_manifest_add(&builder, project, rel, abs_path);
            }
            cbm_path_alias_collection_free(aliases);
        }
    }
    if (rc != 0) {
        cbm_ht_free(builder.seen_paths);
        cbm_pipeline_free_semantic_manifest(builder.items, builder.count);
        return rc;
    }
    cbm_ht_free(builder.seen_paths);
    qsort(builder.items, (size_t)builder.count, sizeof(*builder.items), semantic_manifest_cmp);
    *out = builder.items;
    *out_count = builder.count;
    return 0;
}

bool cbm_pipeline_semantic_manifests_equal(const cbm_file_hash_t *left, int left_count,
                                           const cbm_file_hash_t *right, int right_count) {
    if (left_count < 0 || right_count < 0 || left_count != right_count ||
        (left_count > 0 && (!left || !right))) {
        return false;
    }
    uint64_t reserve = (uint64_t)(right_count > 0 ? right_count : 0) * 2U + CBM_SZ_64;
    if (reserve > UINT32_MAX) {
        reserve = UINT32_MAX;
    }
    CBMHashTable *by_path = cbm_ht_create((uint32_t)reserve);
    if (!by_path) {
        return false;
    }
    bool equal = true;
    for (int i = 0; equal && i < right_count; i++) {
        if (!right[i].rel_path || !right[i].sha256 || cbm_ht_has(by_path, right[i].rel_path)) {
            equal = false;
            break;
        }
        uint32_t before = cbm_ht_count(by_path);
        cbm_ht_set(by_path, right[i].rel_path, (void *)right[i].sha256);
        equal = cbm_ht_count(by_path) == before + 1U;
    }
    for (int i = 0; equal && i < left_count; i++) {
        if (!left[i].rel_path || !left[i].sha256) {
            equal = false;
            break;
        }
        const char *sha = cbm_ht_get(by_path, left[i].rel_path);
        equal = sha && strcmp(sha, left[i].sha256) == 0;
    }
    cbm_ht_free(by_path);
    return equal;
}

static bool manifest_is_git_context_row(const cbm_file_hash_t *row) {
    return row->rel_path && strcmp(row->rel_path, CBM_SEMANTIC_INPUT_GIT_CONTEXT) == 0;
}

static const char *manifest_git_context_sha(const cbm_file_hash_t *manifest, int count) {
    for (int i = 0; manifest && i < count; i++) {
        if (manifest_is_git_context_row(&manifest[i])) {
            return manifest[i].sha256;
        }
    }
    return NULL;
}

bool cbm_pipeline_manifests_equal_ignoring_git_context(const cbm_file_hash_t *left, int left_count,
                                                       const cbm_file_hash_t *right,
                                                       int right_count) {
    if (left_count < 0 || right_count < 0 || (left_count > 0 && !left) ||
        (right_count > 0 && !right)) {
        return false;
    }
    cbm_file_hash_t *lf =
        left_count ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)left_count * sizeof(*lf)) : NULL;
    cbm_file_hash_t *rf =
        right_count ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)right_count * sizeof(*rf)) : NULL;
    if ((left_count && !lf) || (right_count && !rf)) {
        cbm_free(CBM_MEM_CLASS_OTHER, lf);
        cbm_free(CBM_MEM_CLASS_OTHER, rf);
        return false;
    }
    int ln = 0;
    int rn = 0;
    bool valid = true;
    for (int i = 0; i < left_count && valid; i++) {
        valid = left[i].rel_path && left[i].sha256;
        if (valid && !manifest_is_git_context_row(&left[i])) {
            lf[ln++] = left[i];
        }
    }
    for (int i = 0; i < right_count && valid; i++) {
        valid = right[i].rel_path && right[i].sha256;
        if (valid && !manifest_is_git_context_row(&right[i])) {
            rf[rn++] = right[i];
        }
    }
    bool equal = valid && cbm_pipeline_semantic_manifests_equal(lf, ln, rf, rn);
    cbm_free(CBM_MEM_CLASS_OTHER, lf);
    cbm_free(CBM_MEM_CLASS_OTHER, rf);
    return equal;
}

int cbm_pipeline_align_manifest_git_context(cbm_file_hash_t *manifest, int manifest_count,
                                            const cbm_file_hash_t *baseline, int baseline_count) {
    if (!manifest || !baseline) {
        return -1;
    }
    const char *baseline_sha = manifest_git_context_sha(baseline, baseline_count);
    if (!baseline_sha) {
        return 0;
    }
    for (int i = 0; i < manifest_count; i++) {
        if (manifest_is_git_context_row(&manifest[i])) {
            char *copy = cbm_strdup(baseline_sha);
            if (!copy) {
                return -1;
            }
            safe_str_free(&manifest[i].sha256);
            manifest[i].sha256 = copy;
            manifest[i].mtime_ns = 0;
            manifest[i].size = 0;
            return 0;
        }
    }
    return 0;
}

static void manifest_diff_note(const char *rel, CBMHashTable *seen, char *sample, size_t sample_cap,
                               int *count, bool *git_changed) {
    if (cbm_ht_has(seen, rel)) {
        return;
    }
    cbm_ht_set(seen, rel, (void *)rel);
    (*count)++;
    if (strcmp(rel, CBM_SEMANTIC_INPUT_GIT_CONTEXT) == 0) {
        *git_changed = true;
    }
    size_t cur = strlen(sample);
    if (*count <= 8 && cur + 1 < sample_cap) {
        (void)snprintf(sample + cur, sample_cap - cur, "%s%s", cur ? "," : "", rel);
    }
}

int cbm_pipeline_log_manifest_diff(const char *reason, const cbm_file_hash_t *left, int left_count,
                                   const cbm_file_hash_t *right, int right_count) {
    int lc = left_count > 0 ? left_count : 0;
    int rc = right_count > 0 ? right_count : 0;
    uint64_t lcap = (uint64_t)lc * 2U + CBM_SZ_64;
    uint64_t rcap = (uint64_t)rc * 2U + CBM_SZ_64;
    uint64_t scap = (uint64_t)(lc + rc) * 2U + CBM_SZ_64;
    if (lcap > UINT32_MAX || rcap > UINT32_MAX || scap > UINT32_MAX) {
        return -1;
    }
    CBMHashTable *left_map = cbm_ht_create((uint32_t)lcap);
    CBMHashTable *right_map = cbm_ht_create((uint32_t)rcap);
    CBMHashTable *seen = cbm_ht_create((uint32_t)scap);
    if (!left_map || !right_map || !seen) {
        if (left_map) {
            cbm_ht_free(left_map);
        }
        if (right_map) {
            cbm_ht_free(right_map);
        }
        if (seen) {
            cbm_ht_free(seen);
        }
        return -1;
    }
    for (int i = 0; left && i < left_count; i++) {
        if (left[i].rel_path && left[i].sha256) {
            cbm_ht_set(left_map, left[i].rel_path, (void *)left[i].sha256);
        }
    }
    for (int i = 0; right && i < right_count; i++) {
        if (right[i].rel_path && right[i].sha256) {
            cbm_ht_set(right_map, right[i].rel_path, (void *)right[i].sha256);
        }
    }

    char sample[1024];
    sample[0] = '\0';
    int diff_count = 0;
    bool git_changed = false;
    for (int i = 0; right && i < right_count; i++) {
        if (!right[i].rel_path || !right[i].sha256) {
            continue;
        }
        const char *lsha = cbm_ht_get(left_map, right[i].rel_path);
        if (!lsha || strcmp(lsha, right[i].sha256) != 0) {
            manifest_diff_note(right[i].rel_path, seen, sample, sizeof(sample), &diff_count,
                               &git_changed);
        }
    }
    for (int i = 0; left && i < left_count; i++) {
        if (!left[i].rel_path || !left[i].sha256) {
            continue;
        }
        if (!cbm_ht_has(right_map, left[i].rel_path)) {
            manifest_diff_note(left[i].rel_path, seen, sample, sizeof(sample), &diff_count,
                               &git_changed);
        }
    }

    cbm_log_warn("pipeline.manifest_diff", "reason", reason ? reason : "unknown", "diff_count",
                 itoa_buf(diff_count), "git_context_changed", git_changed ? "true" : "false",
                 "sample_paths", sample);
    cbm_ht_free(left_map);
    cbm_ht_free(right_map);
    cbm_ht_free(seen);
    return diff_count;
}

/* Frozen manifests use the same rows and source controls, but never ambient
 * config/Git refresh, parallel hashing, or non-cancellable qsort. */
static int frozen_manifest_seed(semantic_manifest_builder_t *builder, cbm_pipeline_t *p) {
    const char *project = cbm_pipeline_project_name(p);
    const cbm_userconfig_t *config = cbm_pipeline_frozen_config(p);
    char git_digest[CBM_SHA256_HEX_LEN + 1];
    semantic_manifest_git_digest(cbm_pipeline_frozen_git(p), git_digest);
    int rc = semantic_manifest_add_digest(builder, project, CBM_SEMANTIC_INPUT_GIT_CONTEXT,
                                          git_digest, 0, 0);
    if (rc == 0)
        rc = semantic_manifest_add_digest(builder, project, CBM_SEMANTIC_INPUT_GLOBAL_CONFIG,
                                          config->global_source_sha256, 0, 0);
    if (rc == 0)
        rc = semantic_manifest_add_digest(builder, project, CBM_SEMANTIC_INPUT_PROJECT_CONFIG,
                                          config->project_source_sha256, 0, 0);
    return rc;
}

static int frozen_manifest_aliases(semantic_manifest_builder_t *builder, cbm_pipeline_t *p,
                                   char **excluded, int excluded_count) {
    const char *root = cbm_pipeline_repo_path(p);
    cbm_path_alias_collection_t *aliases =
        cbm_load_path_aliases_excluded(root, excluded, excluded_count);
    int rc = cbm_pipeline_frozen_checkpoint(p);
    if (!aliases)
        return rc; /* Existing API conflates no aliases with unavailable aliases. */
    for (int i = 0; rc == 0 && i < aliases->count; i++) {
        rc = cbm_pipeline_frozen_checkpoint(p);
        const char *rel = aliases->scopes[i].source_rel_path;
        if (rc != 0 || !rel)
            continue;
        char abs_path[CBM_SZ_4K];
        int n = snprintf(abs_path, sizeof(abs_path), "%s/%s", root, rel);
        rc = n < 0 || (size_t)n >= sizeof(abs_path)
                 ? CBM_NOT_FOUND
                 : semantic_manifest_add(builder, cbm_pipeline_project_name(p), rel, abs_path);
    }
    cbm_path_alias_collection_free(aliases);
    return rc;
}

static int frozen_manifest_sift(cbm_pipeline_t *p, cbm_file_hash_t *items, size_t root,
                                size_t count) {
    while (root < count / 2) {
        if (cbm_pipeline_frozen_checkpoint(p))
            return CBM_NOT_FOUND;
        size_t child = root * 2 + 1;
        if (child + 1 < count && semantic_manifest_cmp(&items[child], &items[child + 1]) < 0)
            child++;
        if (semantic_manifest_cmp(&items[root], &items[child]) >= 0)
            break;
        cbm_file_hash_t saved = items[root];
        items[root] = items[child];
        items[child] = saved;
        root = child;
    }
    return 0;
}

static int frozen_manifest_sort(cbm_pipeline_t *p, cbm_file_hash_t *items, int count) {
    for (size_t i = (size_t)count / 2; i > 0; i--) {
        if (frozen_manifest_sift(p, items, i - 1, (size_t)count))
            return CBM_NOT_FOUND;
    }
    for (size_t end = (size_t)count; end > 1; end--) {
        if (cbm_pipeline_frozen_checkpoint(p))
            return CBM_NOT_FOUND;
        cbm_file_hash_t saved = items[0];
        items[0] = items[end - 1];
        items[end - 1] = saved;
        if (frozen_manifest_sift(p, items, 0, end - 1))
            return CBM_NOT_FOUND;
    }
    return cbm_pipeline_frozen_checkpoint(p);
}

int cbm_pipeline_build_frozen_manifest(cbm_pipeline_t *p, const cbm_file_info_t *files,
                                       int file_count, char **excluded, int excluded_count,
                                       cbm_file_hash_t **out, int *out_count) {
    if (!out || !out_count)
        return CBM_NOT_FOUND;
    *out = NULL;
    *out_count = 0;
    if (!cbm_pipeline_is_frozen(p) || file_count < 0 || (file_count && !files))
        return CBM_NOT_FOUND;
    semantic_manifest_builder_t builder = {.frozen = p};
    builder.seen_paths = cbm_ht_create(CBM_SZ_64);
    if (!builder.seen_paths)
        return CBM_NOT_FOUND;
    int rc = cbm_pipeline_frozen_checkpoint(p);
    if (rc == 0)
        rc = frozen_manifest_seed(&builder, p);
    if (rc == 0)
        rc = semantic_manifest_add_include_listing(&builder, cbm_pipeline_project_name(p), files,
                                                   file_count);
    if (rc == 0 && file_count > 0)
        cbm_pipeline_frozen_manifest_dispatch(p);
    for (int i = 0; rc == 0 && i < file_count; i++) {
        rc = cbm_pipeline_frozen_checkpoint(p);
        if (rc == 0)
            rc = semantic_manifest_add(&builder, cbm_pipeline_project_name(p), files[i].rel_path,
                                       files[i].path);
    }
    if (rc == 0)
        rc = semantic_manifest_walk_controls(&builder, cbm_pipeline_project_name(p),
                                             cbm_pipeline_repo_path(p), "", 0, excluded,
                                             excluded_count);
    if (rc == 0)
        rc = frozen_manifest_aliases(&builder, p, excluded, excluded_count);
    if (rc == 0)
        rc = frozen_manifest_sort(p, builder.items, builder.count);
    cbm_ht_free(builder.seen_paths);
    if (rc != 0) {
        cbm_pipeline_free_semantic_manifest(builder.items, builder.count);
        return rc;
    }
    *out = builder.items;
    *out_count = builder.count;
    return 0;
}

bool cbm_pipeline_frozen_manifests_equal(cbm_pipeline_t *p, const cbm_file_hash_t *left,
                                         int left_count, const cbm_file_hash_t *right,
                                         int right_count) {
    if (left_count < 0 || left_count != right_count || (left_count && (!left || !right)))
        return false;
    for (int i = 0; i < left_count; i++) {
        if (cbm_pipeline_frozen_checkpoint(p) || strcmp(left[i].rel_path, right[i].rel_path) != 0 ||
            strcmp(left[i].sha256, right[i].sha256) != 0)
            return false;
    }
    return cbm_pipeline_frozen_checkpoint(p) == 0;
}

static int frozen_fresh_manifest(cbm_pipeline_t *p, cbm_file_hash_t **out, int *out_count) {
    *out = NULL;
    *out_count = 0;
    if (cbm_pipeline_frozen_checkpoint(p))
        return CBM_NOT_FOUND;
    cbm_discover_opts_t opts = {.mode = CBM_MODE_FULL,
                                .resource_policy = cbm_pipeline_resource_policy(p),
                                .resource_violation = cbm_pipeline_resource_violation(p)};
    cbm_file_info_t *files = NULL;
    int count = 0;
    char **excluded = NULL;
    int excluded_count = 0;
    cbm_ignored_file_t *ignored = NULL;
    int ignored_count = 0;
    int ignored_total = 0;
    const cbm_userconfig_t *previous = cbm_get_user_lang_config();
    cbm_set_user_lang_config(cbm_pipeline_frozen_config(p));
    /* With a classified file list the reconciliation re-hashes exactly the
     * listed files: a file added to the source root since is not compared,
     * because it is not indexed either. */
    int rc = cbm_pipeline_frozen_has_file_list(p)
                 ? cbm_pipeline_frozen_listed_files(p, &files, &count)
                 : cbm_discover_ex2(cbm_pipeline_repo_path(p), &opts, &files, &count, &excluded,
                                    &excluded_count, &ignored, &ignored_count, &ignored_total);
    if (rc == 0)
        rc = cbm_pipeline_build_frozen_manifest(p, files, count, excluded, excluded_count, out,
                                                out_count);
    cbm_set_user_lang_config(previous);
    cbm_discover_free(files, count);
    cbm_discover_free_excluded(excluded, excluded_count);
    cbm_discover_free_ignored(ignored, ignored_count);
    return rc;
}

int cbm_pipeline_build_fresh_semantic_manifest(cbm_pipeline_t *p, const char *project,
                                               cbm_file_hash_t **out, int *out_count) {
    const char *repo_path = cbm_pipeline_repo_path(p);
    if (!p || !project || !repo_path || !out || !out_count) {
        return CBM_NOT_FOUND;
    }
    *out = NULL;
    *out_count = 0;
    if (cbm_pipeline_is_frozen(p))
        return frozen_fresh_manifest(p, out, out_count);
    cbm_discover_opts_t opts = {
        .mode = (cbm_index_mode_t)cbm_pipeline_get_mode(p),
        .ignore_file = NULL,
        .max_file_size = 0,
        .resource_policy = cbm_pipeline_resource_policy(p),
        .resource_violation = cbm_pipeline_resource_violation(p),
    };
    cbm_file_info_t *fresh_files = NULL;
    int fresh_file_count = 0;
    char **fresh_excluded = NULL;
    int fresh_excluded_count = 0;
    cbm_ignored_file_t *fresh_ignored = NULL;
    int fresh_ignored_count = 0;
    int fresh_ignored_total = 0;
    cbm_userconfig_t *fresh_userconfig = cbm_userconfig_load_with_source(repo_path);
    cbm_git_context_t fresh_git_ctx = {0};
    const cbm_userconfig_t *previous_userconfig = cbm_get_user_lang_config();
    int rc = cbm_pipeline_project_source_matches(p, fresh_userconfig)
                 ? cbm_git_context_resolve(repo_path, &fresh_git_ctx)
                 : CBM_PIPELINE_ABORT_PRESERVE_DB;
    if (rc == 0) {
        cbm_set_user_lang_config(fresh_userconfig);
        rc = cbm_discover_ex2(repo_path, &opts, &fresh_files, &fresh_file_count, &fresh_excluded,
                              &fresh_excluded_count, &fresh_ignored, &fresh_ignored_count,
                              &fresh_ignored_total);
    }
    if (rc == 0) {
        rc = cbm_pipeline_build_semantic_manifest(
            p, project, repo_path, fresh_files, fresh_file_count, fresh_excluded,
            fresh_excluded_count, &fresh_git_ctx, fresh_userconfig, out, out_count);
    }
    cbm_set_user_lang_config(previous_userconfig);
    cbm_git_context_free(&fresh_git_ctx);
    cbm_userconfig_free(fresh_userconfig);
    cbm_discover_free(fresh_files, fresh_file_count);
    cbm_discover_free_excluded(fresh_excluded, fresh_excluded_count);
    cbm_discover_free_ignored(fresh_ignored, fresh_ignored_count);
    return rc;
}

/* ── File classification ─────────────────────────────────────────── */

/* Classify discovered files against stored hashes using mtime+size.
 * Returns a boolean array: changed[i] = true if files[i] needs re-parsing.
 * Caller must free the returned array. */
static bool *classify_files(cbm_file_info_t *files, int file_count, cbm_file_hash_t *stored,
                            int stored_count, int *out_changed, int *out_unchanged) {
    bool *changed = calloc((size_t)file_count, sizeof(bool));
    if (!changed) {
        return NULL;
    }

    int n_changed = 0;
    int n_unchanged = 0;

    /* Build lookup: rel_path -> stored hash */
    CBMHashTable *ht =
        cbm_ht_create(stored_count > 0 ? (size_t)stored_count * PAIR_LEN : CBM_SZ_64);
    for (int i = 0; i < stored_count; i++) {
        cbm_ht_set(ht, stored[i].rel_path, &stored[i]);
    }

    for (int i = 0; i < file_count; i++) {
        cbm_file_hash_t *h = cbm_ht_get(ht, files[i].rel_path);
        if (!h) {
            /* New file */
            changed[i] = true;
            n_changed++;
            continue;
        }

        /* #1714: compare against the SAME source the hash writer used. The
         * manifest hash is written from cbm_path_info_utf8 (see
         * semantic_manifest_hash_file), so a stat()-based comparison is
         * internally inconsistent: on Windows stat() truncates mtime to
         * seconds while the recorded value carries FILETIME nanoseconds, which
         * made every file look changed on each incremental pass. */
        cbm_path_info_t info;
        if (cbm_path_info_utf8(files[i].path, &info) != 0) {
            changed[i] = true;
            n_changed++;
            continue;
        }

        if (info.mtime_ns != h->mtime_ns || info.size != h->size) {
            changed[i] = true;
            n_changed++;
        } else {
            n_unchanged++;
        }
    }

    cbm_ht_free(ht);
    *out_changed = n_changed;
    *out_unchanged = n_unchanged;
    return changed;
}

/* Classify stored files that are absent from current discovery. Returns the
 * count of truly-deleted files (output via out_deleted) and ALSO collects
 * mode-skipped files into out_mode_skipped (caller frees both).
 *
 * A stored file is classified as:
 *   - "deleted"      — `stat()` returns ENOENT or ENOTDIR. Its nodes will
 *                       be purged and its hash row dropped.
 *   - "mode-skipped" — `stat()` succeeds. The file exists on disk but the
 *                       current discovery pass didn't visit it (e.g. excluded
 *                       by FAST_SKIP_DIRS in fast/moderate mode). Its nodes
 *                       must be preserved AND its hash row must be carried
 *                       forward into the new DB so subsequent reindexes can
 *                       still see it as "known" rather than treating it as
 *                       new-or-deleted.
 *
 * Without this distinction, a fast-mode reindex after a full-mode index
 * would silently purge every file under `tools/`, `scripts/`, `bin/`,
 * `build/`, `docs/`, `__tests__/`, etc. — see task
 * claude-connectors/codebase-memory-index-repository-is-destructive-...
 * and the 2026-04-13 Skyline incident (packages/mcp/src/tools/ vanished
 * from a live graph mid-session).
 *
 * Mode-skipped hash preservation is the second half of the additive-merge
 * contract: dump_and_persist re-upserts these hash rows so the next reindex
 * can correctly detect a real on-disk deletion of a mode-skipped file (as
 * opposed to seeing it as "never existed" → noop → orphaned graph nodes).
 *
 * Fail-safe rules (preserve nodes on uncertainty):
 *   - repo_path NULL → log error and preserve everything (return 0
 *     deletions, empty mode_skipped). The caller contract is that
 *     repo_path is required; a NULL means a misconfigured pipeline,
 *     not a deletion signal.
 *   - snprintf truncation (combined path ≥ CBM_SZ_4K) → preserve. We can't
 *     reliably stat a truncated path. Treat as mode-skipped.
 *   - stat() errno != ENOENT/ENOTDIR (EACCES, EIO, ELOOP, transient NFS,
 *     etc.) → preserve. The file may exist; we just can't see it right now.
 *     Treat as mode-skipped.
 *
 * Note: we use stat() (not lstat()) on purpose. A symlink whose target was
 * deleted should be classified as deleted from the indexer's perspective
 * because the indexer follows symlinks during discovery — a stale symlink
 * has no source to parse. */
static int find_deleted_files(const char *repo_path, cbm_file_info_t *files, int file_count,
                              cbm_file_hash_t *stored, int stored_count, char ***out_deleted,
                              cbm_file_hash_t **out_mode_skipped, int *out_mode_skipped_count) {
    *out_deleted = NULL;
    *out_mode_skipped = NULL;
    *out_mode_skipped_count = 0;

    if (!repo_path) {
        /* Misconfigured pipeline. Preserve everything rather than risk
         * silently re-introducing the destructive overwrite this function
         * was rewritten to prevent. */
        cbm_log_error("incremental.err", "msg", "find_deleted_files_null_repo_path");
        return 0;
    }

    CBMHashTable *current = cbm_ht_create((size_t)file_count * PAIR_LEN);
    for (int i = 0; i < file_count; i++) {
        cbm_ht_set(current, files[i].rel_path, &files[i]);
    }

    int del_count = 0;
    int del_cap = CBM_SZ_64;
    char **deleted = malloc((size_t)del_cap * sizeof(char *));
    if (!deleted) {
        cbm_log_error("incremental.err", "msg", "find_deleted_files_oom");
        cbm_ht_free(current);
        return 0;
    }

    int ms_count = 0;
    int ms_cap = CBM_SZ_64;
    cbm_file_hash_t *mode_skipped = malloc((size_t)ms_cap * sizeof(cbm_file_hash_t));
    if (!mode_skipped) {
        cbm_log_error("incremental.err", "msg", "find_deleted_files_oom_ms");
        free(deleted);
        cbm_ht_free(current);
        return 0;
    }

    for (int i = 0; i < stored_count; i++) {
        if (semantic_manifest_is_virtual_path(stored[i].rel_path)) {
            continue; /* synthetic semantic inputs are not repository files */
        }
        if (cbm_ht_get(current, stored[i].rel_path)) {
            continue; /* still visited by current pass */
        }
        /* Not in current discovery — check if it's truly deleted or just
         * mode-skipped (excluded by FAST_SKIP_DIRS etc.). */
        bool preserve = false;
        char abs_path[CBM_SZ_4K];
        int n = snprintf(abs_path, sizeof(abs_path), "%s/%s", repo_path, stored[i].rel_path);
        if (n < 0 || n >= (int)sizeof(abs_path)) {
            /* Truncation or encoding error — can't reliably stat. Preserve. */
            cbm_log_warn("incremental.path_truncated", "rel_path", stored[i].rel_path);
            preserve = true;
        } else {
            struct stat st;
            if (stat(abs_path, &st) == 0) {
                /* File exists on disk — mode-skipped, not deleted. */
                preserve = true;
            } else if (errno != ENOENT && errno != ENOTDIR) {
                /* Transient or permission error — fail safe by preserving.
                 * EACCES, EIO, ELOOP, ENAMETOOLONG, etc. */
                cbm_log_warn("incremental.stat_uncertain", "rel_path", stored[i].rel_path, "errno",
                             itoa_buf(errno));
                preserve = true;
            }
        }

        if (preserve) {
            /* Carry forward the existing hash row so subsequent reindexes
             * can correctly classify this file. */
            if (ms_count >= ms_cap) {
                ms_cap *= PAIR_LEN;
                cbm_file_hash_t *tmp = realloc(mode_skipped, (size_t)ms_cap * sizeof(*tmp));
                if (!tmp) {
                    cbm_log_error("incremental.err", "msg", "find_deleted_files_realloc_oom_ms");
                    break;
                }
                mode_skipped = tmp;
            }
            char *rp = strdup(stored[i].rel_path);
            char *sh = stored[i].sha256 ? strdup(stored[i].sha256) : NULL;
            if (!rp || (stored[i].sha256 && !sh)) {
                /* OOM mid-record. Drop this entry rather than persist a
                 * row with a NULL rel_path that would silently fail the
                 * NOT NULL constraint in upsert and reintroduce the
                 * orphaned-node bug. */
                cbm_log_error("incremental.err", "msg", "find_deleted_files_strdup_oom", "rel_path",
                              stored[i].rel_path);
                free(rp);
                free(sh);
                break;
            }
            mode_skipped[ms_count].project = NULL; /* unused by upsert API */
            mode_skipped[ms_count].rel_path = rp;
            mode_skipped[ms_count].sha256 = sh;
            mode_skipped[ms_count].mtime_ns = stored[i].mtime_ns;
            mode_skipped[ms_count].size = stored[i].size;
            ms_count++;
            continue;
        }

        /* File is truly gone — record for purge. */
        if (del_count >= del_cap) {
            del_cap *= PAIR_LEN;
            char **tmp = realloc(deleted, (size_t)del_cap * sizeof(char *));
            if (!tmp) {
                cbm_log_error("incremental.err", "msg", "find_deleted_files_realloc_oom");
                break;
            }
            deleted = tmp;
        }
        deleted[del_count++] = strdup(stored[i].rel_path);
    }

    cbm_ht_free(current);
    *out_deleted = deleted;
    *out_mode_skipped = mode_skipped;
    *out_mode_skipped_count = ms_count;
    return del_count;
}

/* Free a mode_skipped array allocated by find_deleted_files. */
static void free_mode_skipped(cbm_file_hash_t *ms, int count) {
    if (!ms) {
        return;
    }
    for (int i = 0; i < count; i++) {
        free((void *)ms[i].rel_path);
        free((void *)ms[i].sha256);
    }
    free(ms);
}

/* ── Inbound cross-file edge preservation (incremental correctness) ──
 *
 * The purge step (cbm_gbuf_delete_by_file) removes a changed file's nodes,
 * and the cascade then drops every edge referencing them — INCLUDING inbound
 * edges whose source lives in an UNCHANGED file (e.g. StudyService.grade ->
 * SM2.review, or a Folder -> File containment edge). Because incremental only
 * re-parses the changed files, the resolution passes never regenerate those
 * inbound edges, so the graph silently loses cross-file CALLS / CALL_REFERENCE / USAGE /
 * CONTAINS_FILE / INHERITS / ... edges on every edit and diverges from a
 * clean full reindex (which resolves every file).
 *
 * Fix: snapshot the inbound cross-file edges into changed files BEFORE the
 * purge, keyed by endpoint qualified_name (stable across re-parse), then
 * re-link them AFTER re-resolution + post-passes. Notes:
 *   - Only edges whose target is in a changed file and whose source is NOT
 *     are snapshotted; edges out of a changed file are regenerated when that
 *     file is re-resolved.
 *   - SIMILAR_TO and SEMANTICALLY_RELATED are skipped — re-linking a stale
 *     snapshot could add edges a full reindex would not produce.
 *   - cbm_gbuf_insert_edge dedups, so re-linking an edge the resolver already
 *     recreated is a harmless no-op.
 *   - A target whose qualified_name no longer exists (symbol deleted or
 *     renamed by the edit) is dropped — matching full-reindex semantics. */

typedef cbm_delta_saved_edge_t cbm_saved_edge_t; /* read by the barrel walk too */

typedef struct {
    cbm_gbuf_t *gbuf;
    CBMHashTable *changed_paths; /* rel_path -> non-NULL sentinel (membership set) */
    cbm_saved_edge_t *items;
    int count;
    int cap;
} cbm_edge_capture_t;

/* Edge types that must NOT be re-linked from the pre-purge snapshot, because a
 * full reindex (re)computes them via a pass whose result can differ from the
 * snapshot — restoring a stale copy could leave wrong properties or even an
 * edge a full reindex would not produce:
 *   - SIMILAR_TO: made again for the whole project, here by the post-pass, after
 *     a closure repair from the stored fingerprints.
 *   - SEMANTICALLY_RELATED: made again by the post-pass; a closure repair keeps
 *     those of unchanged functions (cbm_delta_related_relink).
 *   - FILE_CHANGES_WITH (git-history coupling): produced only by the
 *     full-pipeline githistory pass, which does NOT run during incremental;
 *     it remains a known incremental limitation rather than something to
 *     restore stale.
 *   - DATA_FLOWS (route data flow): made again after the repair for every
 *     pair with an end in a re-parsed file (cbm_delta_data_flows,
 *     cbm_pipeline_route_data_flows_scoped), from the Routes as they are
 *     now; a restored copy could contradict that.
 * Every other edge type IS safe to re-link, by one of two routes that both
 * match a full reindex: edges re-emitted by the per-file resolution passes that
 * run incrementally (CALLS, CALL_REFERENCE, USAGE, DEFINES, DEFINES_METHOD, INHERITS,
 * IMPLEMENTS) are deduped on re-link, while structural containment edges
 * (CONTAINS_FILE, CONTAINS_FOLDER) — which the full-only structure pass does
 * NOT regenerate incrementally — are preserved precisely by this snapshot. */
static bool incr_edge_type_is_recomputed(const char *type) {
    return type && (strcmp(type, "SIMILAR_TO") == 0 || strcmp(type, "SEMANTICALLY_RELATED") == 0 ||
                    strcmp(type, "FILE_CHANGES_WITH") == 0 || strcmp(type, "DATA_FLOWS") == 0);
}

static int incr_strcmp(const void *x, const void *y) {
    return strcmp(*(const char *const *)x, *(const char *const *)y);
}

/* Are the component Images this run built (pass_docker.c P4.2b: an Image
 * with a `component` property and a build edge in `gb`) exactly `before`
 * (sorted QNs)? */
static bool incr_image_components_equal(const cbm_gbuf_t *gb, const char *const *before, int nb,
                                        CBMArena *a) {
    const cbm_gbuf_node_t **nodes = NULL;
    int n = 0;
    if (cbm_gbuf_find_by_label(gb, "Image", &nodes, &n) != 0 || n == 0) {
        return nb == 0;
    }
    const char **now = cbm_arena_alloc(a, (size_t)n * sizeof(*now));
    if (!now) {
        return false;
    }
    int k = 0;
    for (int i = 0; i < n; i++) {
        const cbm_gbuf_edge_t **out = NULL;
        int ne = 0;
        if (nodes[i]->properties_json && strstr(nodes[i]->properties_json, "\"component\":") &&
            cbm_gbuf_find_edges_by_source_type(gb, nodes[i]->id, "DEPENDS_ON", &out, &ne) == 0 &&
            ne > 0) {
            now[k++] = nodes[i]->qualified_name;
        }
    }
    if (k != nb) {
        return false;
    }
    qsort((void *)now, (size_t)k, sizeof(*now), incr_strcmp);
    for (int i = 0; i < k; i++) {
        if (strcmp(now[i], before[i]) != 0) {
            return false;
        }
    }
    return true;
}

/* The files whose File node the shell pass marked as running a container
 * build (pass_shell.c), from the full-load buffer, into arena `a`; returns
 * how many. */
static int incr_build_decl_files(const cbm_gbuf_t *gb, CBMArena *a, const char ***out) {
    const cbm_gbuf_node_t **nodes = NULL;
    int n = 0;
    *out = NULL;
    if (cbm_gbuf_find_by_label(gb, "File", &nodes, &n) != 0 || n == 0) {
        return 0;
    }
    const char **items = cbm_arena_alloc(a, (size_t)n * sizeof(*items));
    int k = 0;
    for (int i = 0; items && i < n; i++) {
        const char *p = nodes[i]->properties_json;
        if (nodes[i]->file_path && p && strstr(p, "\"declares_build\":true")) {
            items[k++] = cbm_arena_strdup(a, nodes[i]->file_path);
        }
    }
    *out = items;
    return k;
}

/* cbm_gbuf_foreach_edge visitor: snapshot inbound cross-file edges into
 * changed files so they survive the purge and can be re-linked afterward. */
static void incr_capture_inbound_edge(const cbm_gbuf_edge_t *edge, void *userdata) {
    cbm_edge_capture_t *cap = (cbm_edge_capture_t *)userdata;
    if (incr_edge_type_is_recomputed(edge->type)) {
        return;
    }
    const cbm_gbuf_node_t *src = cbm_gbuf_find_by_id(cap->gbuf, edge->source_id);
    const cbm_gbuf_node_t *tgt = cbm_gbuf_find_by_id(cap->gbuf, edge->target_id);
    if (!src || !tgt || !src->qualified_name || !tgt->qualified_name || !src->file_path ||
        !tgt->file_path) {
        return;
    }
    /* Keep only edges that the purge would orphan permanently: target is in a
     * changed file (its node is deleted + re-created), source is NOT (its file
     * is never re-parsed, so the resolver won't regenerate the edge). */
    if (!cbm_ht_get(cap->changed_paths, tgt->file_path) ||
        cbm_ht_get(cap->changed_paths, src->file_path)) {
        return;
    }
    if (cap->count >= cap->cap) {
        int ncap = (cap->cap > 0) ? cap->cap * PAIR_LEN : CBM_SZ_64;
        cbm_saved_edge_t *tmp = realloc(cap->items, (size_t)ncap * sizeof(*tmp));
        if (!tmp) {
            cbm_log_warn("incremental.edge_snapshot_oom", "captured", itoa_buf(cap->count));
            return; /* best-effort: stop capturing, keep what we have */
        }
        cap->items = tmp;
        cap->cap = ncap;
    }
    cbm_saved_edge_t *s = &cap->items[cap->count];
    s->source_qn = strdup(src->qualified_name);
    s->target_qn = strdup(tgt->qualified_name);
    s->type = strdup(edge->type);
    s->props = strdup(edge->properties_json ? edge->properties_json : "{}");
    if (!s->source_qn || !s->target_qn || !s->type || !s->props) {
        free(s->source_qn);
        free(s->target_qn);
        free(s->type);
        free(s->props);
        return;
    }
    cap->count++;
}

/* Re-link snapshotted inbound edges to the freshly re-created target nodes.
 * Returns the number of edges re-linked. */
static int incr_restore_inbound_edges(cbm_gbuf_t *gbuf, cbm_edge_capture_t *cap) {
    int restored = 0;
    for (int i = 0; i < cap->count; i++) {
        cbm_saved_edge_t *s = &cap->items[i];
        const cbm_gbuf_node_t *src = cbm_gbuf_find_by_qn(gbuf, s->source_qn);
        const cbm_gbuf_node_t *tgt = cbm_gbuf_find_by_qn(gbuf, s->target_qn);
        if (src && tgt) {
            cbm_gbuf_insert_edge(gbuf, src->id, tgt->id, s->type, s->props);
            restored++;
        }
    }
    return restored;
}

static void incr_free_edge_capture(cbm_edge_capture_t *cap) {
    for (int i = 0; i < cap->count; i++) {
        free(cap->items[i].source_qn);
        free(cap->items[i].target_qn);
        free(cap->items[i].type);
        free(cap->items[i].props);
    }
    free(cap->items);
    cap->items = NULL;
    cap->count = 0;
    cap->cap = 0;
}

/* ── Persist file hashes ─────────────────────────────────────────── */

/* ── Registry seed visitor ────────────────────────────────────────── */

/* Labels the full-index definition pass seeds into the registry. Incremental
 * re-resolution must see the SAME symbol set, or it diverges from a clean full
 * reindex: seeding extra container nodes (File / Module / Folder / ...) lets a
 * type usage like `Word` resolve to the same-named Module node instead of the
 * Class node. Membership is defined once by cbm_label_is_registry_symbol
 * (helpers.c) — the same predicate pass_definitions.c / pass_parallel.c seed
 * through, so divergence is impossible by construction. */
static bool incr_label_is_registry_symbol(const char *label) {
    return cbm_label_is_registry_symbol(label);
}

/* Callback for cbm_gbuf_foreach_node: seed the registry with the existing
 * project's definition symbols so the resolver can match cross-file symbols
 * during incremental. Mirrors the full-index registry contents exactly so an
 * incremental re-resolve picks the same nodes a full reindex would -- including
 * a Python function's locals, which cbm_registry_add_lang keeps out of the
 * short-name index there too (nodes load ORDER BY id and a file's defs are
 * inserted parent first, so the enclosing function is seeded before its locals).
 * One exception: no index-owner record (cbm_registry_note_stem_owner). Only
 * the calling file's own definitions can stand under an index scope, and the
 * incremental run re-parses every file it resolves. */
/* Each symbol is seeded with its file's DETECTED language, exactly what the
 * full index recorded (pass_definitions.c / pass_parallel.c), so the cross-
 * language veto judges an incremental re-resolve the same way. Stored nodes carry no
 * language, so it comes from the current discovery (rel_path -> language);
 * synthetic LSP sources (<python-builtins>) map by their fixed path, which is
 * also why a builtin stub that outlives the last .py file stays Python. */
typedef struct {
    cbm_registry_t *registry;
    CBMHashTable *lang_by_path; /* rel_path -> (CBMLanguage + 1); keys borrowed */
    const char *project;        /* bounds Python function-local detection per file */
} registry_seed_t;

/* The graph's registry symbols, file by file in discovery order. */
typedef struct {
    CBMHashTable *file_by_path; /* rel_path -> (index in the file list + 1) */
    int file_count;
    const cbm_gbuf_node_t **nodes;
    int *files; /* per node its file's index; file_count for a path of no file */
    int count;
    int cap;
    bool failed;
} seed_order_t;

static void registry_visitor(const cbm_gbuf_node_t *node, void *userdata) {
    registry_seed_t *seed = (registry_seed_t *)userdata;
    if (!incr_label_is_registry_symbol(node->label)) {
        return;
    }
    /* A generated member stays out of the short-name index here as in the
     * full index (pass_definitions.c); its node carries the mark. */
    if (cbm_node_props_typed_only(node->properties_json)) {
        cbm_registry_add_typed_only(seed->registry, node->qualified_name, node->label,
                                    cbm_node_props_signature(node->properties_json));
        return;
    }
    if (cbm_node_props_generated(node->properties_json)) {
        cbm_registry_add_qn_only(seed->registry, node->qualified_name, node->label);
        return;
    }
    CBMLanguage lang = cbm_registry_synthetic_path_language(node->file_path);
    if (lang == CBM_LANG_COUNT && seed->lang_by_path && node->file_path) {
        void *v = cbm_ht_get(seed->lang_by_path, node->file_path);
        if (v) {
            lang = (CBMLanguage)((uintptr_t)v - SKIP_ONE);
        }
    }
    /* Same per-file bound as the full index (pass_definitions.c). */
    size_t prefix_len = cbm_pipeline_fqn_symbol_prefix_len(seed->project, node->file_path);
    /* The full index's verdict (pass_definitions.c): the extractor's (stored
     * as is_test) OR its file rule on the node's file and the language the
     * full index extracted it with OR the test-double path rule. */
    bool is_test = cbm_node_is_test(node) || cbm_is_test_file(node->file_path, lang) ||
                   cbm_registry_test_double_path(node->file_path);
    cbm_registry_add_lang_in_module(seed->registry, node->name, node->qualified_name, node->label,
                                    lang, prefix_len, is_test);
    if (cbm_node_props_shared_member(node->properties_json)) {
        cbm_registry_note_shared_member(seed->registry, node->qualified_name);
    }
    if (node->properties_json) {
        const char *mask = strstr(node->properties_json, "\"param_default_mask\":\"");
        const char *count = strstr(node->properties_json, "\"selector_param_count\":");
        if (mask && count) {
            mask += strlen("\"param_default_mask\":\"");
            count += strlen("\"selector_param_count\":");
            char *mask_end = NULL;
            char *count_end = NULL;
            unsigned long long defaults = strtoull(mask, &mask_end, CBM_HEX_BASE);
            unsigned long params = strtoul(count, &count_end, CBM_DECIMAL_BASE);
            if (mask_end == mask + CBM_SZ_16 && *mask_end == '"' && count_end != count &&
                params <= UINT8_MAX) {
                yyjson_doc *doc =
                    yyjson_read(node->properties_json, strlen(node->properties_json), 0);
                if (doc) {
                    const char *selector =
                        yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "call_selector"));
                    cbm_registry_set_swift_signature(seed->registry, node->qualified_name,
                                                     (uint64_t)defaults, (uint8_t)params, selector);
                    yyjson_doc_free(doc);
                }
            }
        }
    }
}

static void seed_order_visitor(const cbm_gbuf_node_t *node, void *userdata) {
    seed_order_t *order = userdata;
    if (order->failed || !incr_label_is_registry_symbol(node->label)) {
        return;
    }
    if (order->count == order->cap) {
        int cap = order->cap ? order->cap * PAIR_LEN : CBM_SZ_1K;
        const cbm_gbuf_node_t **nodes =
            cbm_realloc(CBM_MEM_CLASS_OTHER, order->nodes, (size_t)cap * sizeof(*order->nodes));
        order->nodes = nodes ? nodes : order->nodes;
        int *files =
            cbm_realloc(CBM_MEM_CLASS_OTHER, order->files, (size_t)cap * sizeof(*order->files));
        order->files = files ? files : order->files;
        if (!nodes || !files) {
            order->failed = true;
            return;
        }
        order->cap = cap;
    }
    uintptr_t at =
        node->file_path ? (uintptr_t)cbm_ht_get(order->file_by_path, node->file_path) : 0;
    order->nodes[order->count] = node;
    order->files[order->count++] = at ? (int)(at - SKIP_ONE) : order->file_count;
}

/* Register the graph's symbols as a full index does: file by file in the order
 * of the discovered list, and within a file as they were defined, which is the
 * order of their ids. The stored order will not do: a full index numbers its
 * nodes from several workers at once, so it differs from run to run. false when
 * memory ran out; nothing is registered then. */
static bool registry_seed_by_file(registry_seed_t *seed, const cbm_gbuf_t *gbuf,
                                  const cbm_file_info_t *files, int file_count) {
    seed_order_t order = {.file_by_path = cbm_ht_create((size_t)file_count * PAIR_LEN),
                          .file_count = file_count};
    for (int i = 0; order.file_by_path && i < file_count; i++) {
        if (files[i].rel_path) {
            cbm_ht_set(order.file_by_path, files[i].rel_path, (void *)((uintptr_t)i + SKIP_ONE));
        }
    }
    order.failed = !order.file_by_path;
    cbm_gbuf_foreach_node(gbuf, seed_order_visitor, &order);
    /* start[f] is where the symbols of file f begin once sorted. */
    int *start = cbm_calloc(CBM_MEM_CLASS_OTHER, ((size_t)file_count + PAIR_LEN) * sizeof(*start));
    const cbm_gbuf_node_t **sorted =
        cbm_alloc(CBM_MEM_CLASS_OTHER, ((size_t)order.count + SKIP_ONE) * sizeof(*sorted));
    bool ok = !order.failed && start && sorted;
    if (ok) {
        for (int i = 0; i < order.count; i++) {
            start[order.files[i] + SKIP_ONE]++;
        }
        for (int f = 0; f < file_count; f++) {
            start[f + SKIP_ONE] += start[f];
        }
        for (int i = 0; i < order.count; i++) {
            sorted[start[order.files[i]]++] = order.nodes[i];
        }
        for (int i = 0; i < order.count; i++) {
            registry_visitor(sorted[i], seed);
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, sorted);
    cbm_free(CBM_MEM_CLASS_OTHER, start);
    cbm_free(CBM_MEM_CLASS_OTHER, order.files);
    cbm_free(CBM_MEM_CLASS_OTHER, order.nodes);
    cbm_ht_free(order.file_by_path);
    return ok;
}

/* Seed the registry from every registry symbol in the graph buffer, with
 * languages taken from the discovered files (see registry_visitor). The
 * definitions of the re-parsed files join in the same order later. */
static void registry_seed_from_gbuf(cbm_registry_t *registry, const cbm_gbuf_t *gbuf,
                                    const char *project, const cbm_file_info_t *files,
                                    int file_count) {
    registry_seed_t seed = {.registry = registry, .lang_by_path = NULL, .project = project};
    if (files && file_count > 0) {
        seed.lang_by_path = cbm_ht_create((size_t)file_count * PAIR_LEN);
    }
    if (seed.lang_by_path) {
        for (int i = 0; i < file_count; i++) {
            if (files[i].rel_path) {
                cbm_ht_set(seed.lang_by_path, files[i].rel_path,
                           (void *)((uintptr_t)files[i].language + SKIP_ONE));
            }
        }
    }
    if (registry_seed_by_file(&seed, gbuf, files, file_count)) {
        cbm_registry_keep_path_order(registry, gbuf);
    } else {
        cbm_gbuf_foreach_node(gbuf, registry_visitor, &seed);
    }
    if (seed.lang_by_path) {
        cbm_ht_free(seed.lang_by_path);
    }
}

static void free_incremental_result_cache(CBMFileResult **cache, int count) {
    if (!cache) {
        return;
    }
    for (int i = 0; i < count; i++) {
        cbm_free_result(cache[i]);
    }
    free(cache);
}

/* ── Closure repair (reverse-dependency incremental) ─────────────
 *
 * Routing model: the semantic manifest names WHAT changed; the previous
 * generation's graph names WHO consumed it. A body edit leaves a file's
 * persisted LSP surface byte-identical, so only the file itself is
 * recomputed; a surface change pulls in exactly the files with edges into
 * it. Per-file extraction is a pure function of file content, so an
 * unchanged dependent can never be surface-changed in turn — the closure is
 * structurally depth-1 and needs no fixpoint. The exception is the C++
 * include graph, which is followed to its end (closure_add_cpp_includers).
 * The one part of a stored row
 * that is not file content, its declared-type identities (type_scope.h), is
 * kept out of the hash and stays valid because the plan declines whenever the
 * type definitions they depend on change (cbm_lsp_surface_identity_decline).
 * Every uncertain case declines
 * to a FULL rebuild: new files, added definition names (yesterday's graph
 * cannot know tomorrow's referencers), virtual/config manifest entries,
 * missing or unreadable surface rows, dependents outside discovery, or a
 * closure above the budget. Declining is never wrong — it is exactly
 * today's behaviour. */

enum {
    CLOSURE_BUDGET_PERCENT = 30,
    /* A percentage-only budget starves small repositories (1 changed file in
     * a 3-file project is 33%). Closures at or under this absolute size are
     * always worth attempting; the percentage governs at scale, where it is
     * the honest signal that a rebuild costs less than a repair. */
    CLOSURE_BUDGET_FLOOR_FILES = 8,
    /* The share of the files the C++ include graph may pull in, above the same
     * floor: repairing the includers of a header, 14.5% of a 12,918-file
     * project, took longer than its full build (#3474). */
    CLOSURE_CPP_INCLUDERS_PERCENT = 10,
    /* Variant partners of partners: real chains are one step (a header and
     * its source, a set of Go build-tagged files); a longer one declines. */
    CLOSURE_VARIANT_ROUNDS_MAX = 8,
};

typedef struct {
    /* Deserialized surfaces of the files NOT being re-parsed, registered
     * into the cross registries exactly as a full build would register
     * their fresh parses. Strings live in `arena`. */
    CBMLSPDef *base_defs;
    int base_def_count;
    CBMArena arena;
    /* Filled by run_extract_resolve: the re-parsed files' new surface rows
     * (heap; ownership passes to the publish merge) and the module strings
     * resolve borrowed (freed after publish). */
    cbm_lsp_surface_row_t *fresh_rows;
    int fresh_count;
    char **def_modules;
    int def_module_count;
    /* Parallel rehydration: per-worker arenas owning the deserialized
     * def strings. The resolvers and the patch borrow those strings, so
     * the arenas live exactly as long as cr.arena itself. */
    CBMArena *rehydrate_arenas;
    int rehydrate_arena_count;
    /* The shared layer's scope reads every discovered file: the re-parsed
     * ones fresh, the others from their stored facts (borrowed). */
    const cbm_file_info_t *all_files;
    int all_count;
    const cbm_lsp_surface_row_t *stored_rows;
    int stored_count;
} closure_resolve_t;

typedef struct {
    cbm_file_info_t *files; /* heap array; entries borrow strings from the
                             * caller's discovery array */
    int count;
    int n_changed;
    int n_dependents;
    int fatal_rc; /* configured probe failures cannot decline to a full retry */
    cbm_lsp_surface_row_t *stored_rows; /* whole previous generation */
    int stored_count;
    /* The previous generation's doc_link_unresolved rows: carried forward for
     * the files the repair does not re-extract. */
    cbm_doc_link_row_t *doc_rows;
    int doc_row_count;
    /* The previous generation's C++ include edges; none when no file opens a
     * C++ namespace. */
    CBMArena include_arena;
    const cbm_cpp_include_t *includes;
    int include_count;
} closure_plan_t;

static void closure_plan_free(closure_plan_t *plan) {
    free(plan->files);
    cbm_store_free_lsp_surfaces(plan->stored_rows, plan->stored_count);
    cbm_store_free_doc_links(plan->doc_rows, plan->doc_row_count);
    cbm_arena_destroy(&plan->include_arena);
    memset(plan, 0, sizeof(*plan));
}

/* Add a heap copy of `name` to a heap-keyed name set (value = key; released
 * by surface_name_set_free). No-op when present; false when the copy could
 * not be made. */
static bool surface_name_set_put(CBMHashTable *set, const char *name) {
    if (!name[0] || cbm_ht_get(set, name)) {
        return true;
    }
    char *copy = strdup(name);
    if (!copy) {
        return false;
    }
    cbm_ht_set(set, copy, copy);
    return true;
}

static bool surface_is_ts(yyjson_val *item) {
    int lang = yyjson_get_int(yyjson_obj_get(item, "lg"));
    return lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX;
}

/* What a surface entry adds to its file's name set: its short name, or, for a
 * TypeScript member declared without a body, its qualified name. No lookup by
 * name reaches such a member, so its short name is not defined by it; what it
 * adds is a declaration that classes in files with no edge into this one may
 * implement (`Impl extends Mid`, `Mid implements Port`). */
static const char *surface_entry_name(yyjson_val *item, const char *short_key) {
    bool signature = yyjson_get_bool(yyjson_obj_get(item, "ab")) && surface_is_ts(item);
    return yyjson_get_str(yyjson_obj_get(item, signature ? "qn" : short_key));
}

/* Add an interface with the names of its bases as one entry (`<qn><Stopper|`), so
 * that another base list is an added name: a class may implement a base's member
 * through a class of a third file. A base counts by its last name, which the
 * written and the resolved form share. False when out of memory. */
static bool surface_put_interface_bases(CBMHashTable *set, yyjson_val *item) {
    const char *qn = yyjson_get_str(yyjson_obj_get(item, "qn"));
    const char *bases = yyjson_get_str(yyjson_obj_get(item, "emb"));
    if (!qn || !yyjson_get_bool(yyjson_obj_get(item, "ii")) || !surface_is_ts(item)) {
        return true;
    }
    size_t cap = strlen(qn) + (bases ? strlen(bases) : 0) + CBM_SZ_4;
    char *entry = cbm_alloc(CBM_MEM_CLASS_OTHER, cap);
    if (!entry) {
        return false;
    }
    size_t k = strlen(qn);
    memcpy(entry, qn, k);
    entry[k++] = '<';
    for (const char *b = bases; b && *b; b += strcspn(b, "|") + (b[strcspn(b, "|")] == '|')) {
        size_t end = strcspn(b, "<|");
        size_t from = end;
        while (from > 0 && b[from - SKIP_ONE] != '.' && b[from - SKIP_ONE] != ' ') {
            from--;
        }
        memcpy(entry + k, b + from, end - from);
        k += end - from;
        entry[k++] = '|';
    }
    entry[k] = '\0';
    bool ok = surface_name_set_put(set, entry);
    cbm_free(CBM_MEM_CLASS_OTHER, entry);
    return ok;
}

/* The names a surface JSON defines ("lsp"[].sn plus "reg"[].n;
 * surface_entry_name), as a heap-keyed set. Returns NULL on parse failure —
 * callers decline to FULL. */
static CBMHashTable *surface_name_set(const char *defs_json) {
    yyjson_doc *doc = yyjson_read(defs_json, strlen(defs_json), 0);
    if (!doc) {
        return NULL;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *lsp = root ? yyjson_obj_get(root, "lsp") : NULL;
    yyjson_val *reg = root ? yyjson_obj_get(root, "reg") : NULL;
    CBMHashTable *set = cbm_ht_create(CBM_SZ_64);
    if (!set) {
        yyjson_doc_free(doc);
        return NULL;
    }
    const char *arr_keys[] = {"sn", "n"};
    yyjson_val *arrs[] = {lsp, reg};
    for (int a = 0; a < 2; a++) {
        if (!arrs[a] || !yyjson_is_arr(arrs[a])) {
            continue;
        }
        size_t idx, max;
        yyjson_val *item;
        yyjson_arr_foreach(arrs[a], idx, max, item) {
            const char *name = surface_entry_name(item, arr_keys[a]);
            if (name) {
                (void)surface_name_set_put(set, name);
            }
            (void)surface_put_interface_bases(set, item);
        }
    }
    yyjson_doc_free(doc);
    return set;
}

static void surface_name_free_visitor(const char *key, void *value, void *userdata) {
    (void)key;
    (void)userdata;
    free(value); /* value IS the heap key copy */
}

static void surface_name_set_free(CBMHashTable *set) {
    if (!set) {
        return;
    }
    cbm_ht_foreach(set, surface_name_free_visitor, NULL);
    cbm_ht_free(set);
}

typedef struct {
    CBMHashTable *stored_set;
    bool added;
} surface_added_check_t;

static void surface_added_visitor(const char *key, void *value, void *userdata) {
    (void)value;
    surface_added_check_t *check = (surface_added_check_t *)userdata;
    if (!check->added && !cbm_ht_get(check->stored_set, key)) {
        check->added = true;
    }
}

/* Does `fresh_json` define any name (surface_entry_name: short names, the
 * qualified ones of TypeScript signatures, interfaces with their bases) absent
 * from `stored_json`? An
 * added name can re-route references in files that have NO edge into this
 * file yet (call-the-helper-you-just-wrote, shadowing), which the
 * edge-derived dependent set cannot see — those cases go to FULL. */
static int surface_added_names(const char *stored_json, const char *fresh_json, bool *out_added) {
    *out_added = true; /* fail closed */
    CBMHashTable *stored_set = surface_name_set(stored_json);
    CBMHashTable *fresh_set = surface_name_set(fresh_json);
    int rc = (stored_set && fresh_set) ? 0 : -1;
    if (rc == 0) {
        surface_added_check_t check = {.stored_set = stored_set, .added = false};
        cbm_ht_foreach(fresh_set, surface_added_visitor, &check);
        *out_added = check.added;
    }
    surface_name_set_free(stored_set);
    surface_name_set_free(fresh_set);
    return rc;
}

/* ── Doc-link closure rules ───────────────────────────────────────
 *
 * MENTIONS edges are owned by their source file like CALLS: a re-extracted
 * file rewrites its own edges and doc_link_unresolved rows, and the files
 * with edges INTO a changed file are dependents. What the edge set cannot
 * see is decided by the language's resolver hooks (doc_links.h), never here:
 *   - a scope input (a file without a scope of its own that sets the scope of
 *     a language's files; no language has one today): a change declines to
 *     FULL;
 *   - a scope delta ("dl" surface key) the language calls GLOBAL can re-route
 *     or re-classify references in files with no edge into the changed file:
 *     FULL, exactly like an added name. A deleted file with a scope is GLOBAL.
 *     C#'s MSBuild project files come in here: each has a scope blob, and any
 *     change to it is GLOBAL (it sets the global usings of a whole project);
 *   - a REMOVED name can make another file's unresolved reference resolve (an
 *     overload group shrinks) or change its reason: the files whose rows
 *     mention it re-resolve with the closure;
 *   - an unresolved `path::member` row (missing, ambiguous) depends on the
 *     member's file as a whole, its text included (a member the file writes
 *     without a definition is no missing member, doc_links_md.c) and the size
 *     of a same-named group: the files whose such rows name a changed or
 *     deleted file, by its base name, re-resolve with the closure. */

/* Add s[0..n) to a heap-keyed name set. false when it cannot be recorded (too
 * long for a key, or out of memory): callers fail closed. */
static bool name_set_add_n(CBMHashTable *set, const char *s, size_t n) {
    char key[CBM_SZ_1K];
    if (n >= sizeof(key)) {
        return false;
    }
    memcpy(key, s, n);
    key[n] = '\0';
    return surface_name_set_put(set, key);
}

/* The "dl" scope of a surface JSON (a CBM_MEM_CLASS_OTHER block; NULL when it
 * has none). false when the row's scope cannot be read: the caller declines. */
static bool surface_dl_scope(const char *defs_json, char **out) {
    return cbm_doclinks_scope_from_surface_json(defs_json, out) == 0;
}

/* cbm_doclink_name_fn over a heap-keyed name set. */
static bool removed_name_put(void *ud, const char *name, size_t len) {
    return name_set_add_n((CBMHashTable *)ud, name, len);
}

typedef struct {
    CBMHashTable *fresh;
    CBMHashTable *removed;
    bool failed;
} removed_walk_t;

static void removed_name_visitor(const char *key, void *value, void *userdata) {
    (void)value;
    removed_walk_t *walk = (removed_walk_t *)userdata;
    if ((!walk->fresh || !cbm_ht_get(walk->fresh, key)) &&
        !name_set_add_n(walk->removed, key, strlen(key))) {
        walk->failed = true;
    }
}

/* Names of `stored_json` absent from `fresh_json` (all of them when
 * fresh_json is NULL: a deleted file). */
static int surface_removed_names(const char *stored_json, const char *fresh_json,
                                 CBMHashTable *removed) {
    CBMHashTable *stored_set = surface_name_set(stored_json);
    CBMHashTable *fresh_set = fresh_json ? surface_name_set(fresh_json) : NULL;
    if (!stored_set || (fresh_json && !fresh_set)) {
        surface_name_set_free(stored_set);
        surface_name_set_free(fresh_set);
        return CBM_NOT_FOUND;
    }
    removed_walk_t walk = {.fresh = fresh_set, .removed = removed, .failed = false};
    cbm_ht_foreach(stored_set, removed_name_visitor, &walk);
    surface_name_set_free(stored_set);
    surface_name_set_free(fresh_set);
    return walk.failed ? CBM_NOT_FOUND : 0;
}

/* The doc-link view of one changed (fresh_json set) or deleted (fresh_json
 * NULL) file: the names it no longer declares go to `removed`. false when the
 * change cannot be repaired file by file (the rules above) or the stored data
 * cannot be read -- either way the caller declines. */
static bool doc_scope_repairable(const char *stored_json, const char *fresh_json,
                                 CBMHashTable *removed) {
    char *stored_dl = NULL;
    char *fresh_dl = NULL;
    bool ok = surface_dl_scope(stored_json, &stored_dl) &&
              (!fresh_json || surface_dl_scope(fresh_json, &fresh_dl)) &&
              cbm_doclinks_scope_delta(stored_dl, fresh_dl, removed_name_put, removed) ==
                  CBM_DOCLINK_DELTA_LOCAL &&
              surface_removed_names(stored_json, fresh_json, removed) == 0;
    cbm_free(CBM_MEM_CLASS_OTHER, stored_dl);
    cbm_free(CBM_MEM_CLASS_OTHER, fresh_dl);
    return ok;
}

typedef struct {
    CBMHashTable *closure;
    CBMHashTable *files;
    int added;
} row_dep_walk_t;

/* Add a row-named dependent to the closure when discovery still has it (a
 * deleted file's rows are dropped by the carry-forward anyway). */
static void row_dep_visitor(const char *key, void *value, void *userdata) {
    (void)value;
    row_dep_walk_t *walk = (row_dep_walk_t *)userdata;
    if (!cbm_ht_get(walk->files, key) || cbm_ht_get(walk->closure, key)) {
        return;
    }
    cbm_ht_set(walk->closure, key, (void *)key);
    walk->added++;
}

/* Files whose unresolved doc-link rows mention a removed name as an
 * identifier token. Keys are borrowed from `rows`. */
/* A byte of an identifier as the resolvers read one: a letter, a digit, '_',
 * and every byte of a multi-byte character (doc_links_cs.c ident_ok). */
static bool doc_row_ident_byte(unsigned char c) {
    return isalnum(c) || c == '_' || c >= CBM_SZ_128;
}

/* True when the identifier raw[0, n) is one of the removed names -- of any
 * length. When memory runs out the answer is yes: re-resolving a file that
 * did not need it costs time, keeping a stale row costs correctness. */
static bool doc_row_token_removed(const CBMHashTable *removed, const char *s, size_t n) {
    char small[CBM_SZ_512];
    char *tok = n < sizeof(small) ? small : (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, n + SKIP_ONE);
    if (!tok) {
        return true;
    }
    memcpy(tok, s, n);
    tok[n] = '\0';
    bool hit = cbm_ht_get(removed, tok) != NULL;
    if (tok != small) {
        cbm_free(CBM_MEM_CLASS_OTHER, tok);
    }
    return hit;
}

static void doc_row_name_dependents(const cbm_doc_link_row_t *rows, int n,
                                    const CBMHashTable *removed, CBMHashTable *out_paths) {
    if (!removed || cbm_ht_count(removed) == 0) {
        return;
    }
    for (int i = 0; i < n; i++) {
        const char *raw = rows[i].raw;
        const char *rel = rows[i].rel_path;
        if (!raw || !rel || !rel[0] || cbm_ht_get(out_paths, rel)) {
            continue;
        }
        for (const char *p = raw; *p;) {
            while (*p && !doc_row_ident_byte((unsigned char)*p)) {
                p++;
            }
            const char *s = p;
            while (*p && doc_row_ident_byte((unsigned char)*p)) {
                p++;
            }
            size_t tl = (size_t)(p - s);
            if (tl > 0 && doc_row_token_removed(removed, s, tl)) {
                cbm_ht_set(out_paths, rel, (void *)rel);
                break;
            }
        }
    }
}

/* Is an unresolved row's reason one a member lookup gives (doc_links_md.c)? */
static bool doc_row_member_reason(const char *reason) {
    return reason && (strcmp(reason, "missing") == 0 || strcmp(reason, "ambiguous") == 0);
}

/* Files whose unresolved `path::member` rows name a member of one of `paths`
 * (the changed and deleted files), and no edge leads from such a row to the
 * file: a body edit can write or drop a missing member's name without
 * changing a definition, and a same-named group can shrink to one without
 * removing its name. Matched by the base name before "::", since a
 * reference may be written relative to the document or to the root. When
 * memory runs out every such row's file is added: re-resolving a file that did
 * not need it costs time, keeping a stale row costs correctness. Keys are
 * borrowed from `rows`. */
static void doc_row_member_dependents(const cbm_doc_link_row_t *rows, int n, char *const *paths,
                                      int npaths, CBMHashTable *out_paths) {
    if (npaths <= 0) {
        return;
    }
    CBMHashTable *bases = cbm_ht_create(CBM_SZ_64); /* NULL: fail closed, every member row */
    for (int i = 0; bases && i < npaths; i++) {
        const char *slash = strrchr(paths[i], '/');
        const char *base = slash ? slash + SKIP_ONE : paths[i];
        cbm_ht_set(bases, base, (void *)base); /* borrowed from `paths` */
    }
    for (int i = 0; i < n; i++) {
        const char *raw = rows[i].raw;
        const char *rel = rows[i].rel_path;
        const char *sep = raw ? strstr(raw, "::") : NULL;
        if (!sep || !rel || !rel[0] || !doc_row_member_reason(rows[i].reason) ||
            cbm_ht_get(out_paths, rel)) {
            continue;
        }
        const char *base = sep;
        while (base > raw && base[-1] != '/') {
            base--;
        }
        char key[CBM_SZ_512];
        size_t bl = (size_t)(sep - base);
        bool hit = !bases || bl >= sizeof(key);
        if (!hit && bl > 0) {
            memcpy(key, base, bl);
            key[bl] = '\0';
            hit = cbm_ht_get(bases, key) != NULL;
        }
        if (hit) {
            cbm_ht_set(out_paths, rel, (void *)rel);
        }
    }
    cbm_ht_free(bases);
}

/* Doc-link carry-forward state of the legacy partial route: the previous
 * rows, the stored scopes of the files it does not re-extract, and the set
 * of re-extracted or deleted paths whose old rows it replaces. */
typedef struct {
    cbm_doc_link_row_t *old_rows;
    int old_count;
    cbm_doclink_scope_t *scopes;
    int scope_count;
    CBMHashTable *replaced; /* heap keys (value = key) */
    bool ok;
} legacy_doc_t;

static void legacy_doc_load(legacy_doc_t *d, cbm_store_t *store, const char *project,
                            const cbm_file_info_t *changed, int ci, char *const *deleted,
                            int deleted_count) {
    memset(d, 0, sizeof(*d));
    d->replaced = cbm_ht_create(CBM_SZ_64);
    d->ok = d->replaced != NULL;
    for (int i = 0; d->ok && i < ci; i++) {
        d->ok = name_set_add_n(d->replaced, changed[i].rel_path, strlen(changed[i].rel_path));
    }
    for (int i = 0; d->ok && i < deleted_count; i++) {
        d->ok = name_set_add_n(d->replaced, deleted[i], strlen(deleted[i]));
    }
    if (d->ok && cbm_store_doc_links_get(store, project, &d->old_rows, &d->old_count, NULL) !=
                     CBM_STORE_OK) {
        d->ok = false;
    }
    cbm_lsp_surface_row_t *surf = NULL;
    int surf_count = 0;
    if (d->ok && cbm_store_get_lsp_surfaces(store, project, &surf, &surf_count) == CBM_STORE_OK &&
        cbm_doclinks_scopes_from_surfaces(surf, surf_count, d->replaced, &d->scopes,
                                          &d->scope_count) != 0) {
        d->ok = false;
    }
    cbm_store_free_lsp_surfaces(surf, surf_count);
    if (!d->ok) {
        cbm_log_error("doc_links.error", "phase", "legacy_carry_forward", "reason", "read");
    }
}

static void legacy_doc_free(legacy_doc_t *d) {
    cbm_store_free_doc_links(d->old_rows, d->old_count);
    cbm_doclinks_free_scopes(d->scopes, d->scope_count);
    surface_name_set_free(d->replaced);
    memset(d, 0, sizeof(*d));
}

/* The shared cross-LSP registries of the engines whose languages the closure
 * re-resolves, built over every definition (the kept files' surfaces and the
 * closure's fresh ones), as the full pipeline builds them. */
static void closure_build_registries(CBMArena *arena, const cbm_file_info_t *files, int count,
                                     CBMLSPDef *defs, int def_count, CBMCrossLspRegistries *out) {
    int engines = cbm_pxc_engine_count();
    for (int engine = 0; engine < engines; engine++) {
        bool wanted = false;
        for (int i = 0; i < count && !wanted; i++) {
            wanted = cbm_pxc_engine_of_lang(files[i].language) == engine;
        }
        if (wanted) {
            (void)cbm_pxc_build_engine_registry(engine, arena, defs, def_count, out);
        }
    }
}

/* Run parallel or sequential extract+resolve for changed files. Any failure
 * aborts before persistence: the caller discards this in-memory graph and
 * preserves the old on-disk database and its retryable hashes. */
static int run_extract_resolve(cbm_pipeline_ctx_t *ctx, cbm_file_info_t *changed_files, int ci,
                               closure_resolve_t *closure) {
    struct timespec t;

    /* Per-file LSP always runs (every mode). Cross-file LSP: the legacy
     * partial route still skips it (NULL cross_registries below); the
     * closure-repair route rebuilds the registries from persisted surfaces +
     * this run's fresh parses and resolves with them — the same Tier-2 path
     * a full build takes, which is what makes its output converge. */

#define MIN_FILES_FOR_PARALLEL_INCR 50
    int worker_count =
        cbm_pipeline_is_frozen(ctx->pipeline) ? 1 : cbm_pipeline_worker_count(ctx->pipeline);
    bool use_parallel =
        closure != NULL || (worker_count > SKIP_ONE && ci > MIN_FILES_FOR_PARALLEL_INCR);

    if (use_parallel) {
        cbm_log_info("incremental.mode", "mode", "parallel", "workers", itoa_buf(worker_count),
                     "changed", itoa_buf(ci));

        _Atomic int64_t shared_ids;
        atomic_init(&shared_ids, cbm_gbuf_next_id(ctx->gbuf));

        CBMFileResult **cache;
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
        if (incr_test_take_result_cache_alloc_failure()) {
            cache = NULL;
        } else
#endif
        {
            cache = (CBMFileResult **)calloc((size_t)ci, sizeof(CBMFileResult *));
        }
        if (!cache) {
            cbm_log_error("incremental.err", "phase", "result_cache_alloc");
            return CBM_NOT_FOUND;
        }

        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        int rc = cbm_parallel_extract(ctx, changed_files, ci, cache, &shared_ids, worker_count);
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        cbm_log_info("pass.timing", "pass", "incr_extract", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        if (rc != 0) {
            free_incremental_result_cache(cache, ci);
            return rc;
        }
        cbm_pipeline_sync_next_id(ctx->gbuf, &shared_ids);

        cbm_rust_scope_begin(ctx, changed_files, ci, cache);
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        rc = cbm_build_registry_from_cache(ctx, changed_files, ci, cache);
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        cbm_log_info("pass.timing", "pass", "incr_registry", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        if (rc != 0) {
            cbm_rust_scope_end(ctx);
            free_incremental_result_cache(cache, ci);
            return rc;
        }

        /* Registry construction can materialize serial resource nodes after
         * extraction established the workers' shared allocator. Hand the main
         * buffer's monotonic watermark back to the workers before resolve-time
         * synthetic nodes are created. */
        int64_t registry_next_id = cbm_gbuf_next_id(ctx->gbuf);
        if (registry_next_id > atomic_load(&shared_ids)) {
            atomic_store(&shared_ids, registry_next_id);
        }

        /* The shared layer's scope (site_bind.h), sealed before the resolve
         * workers start: the re-parsed files fresh, every other discovered
         * file of a row language from its stored facts (closure repair). */
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        ctx->site_scope = cbm_pipeline_site_scope_build(
            ctx, changed_files, ci, cache, closure ? closure->all_files : NULL,
            closure ? closure->all_count : 0, closure ? closure->stored_rows : NULL,
            closure ? closure->stored_count : 0);
        if (ctx->site_scope) {
            cbm_log_info("pass.timing", "pass", "incr_site_scope", "elapsed_ms",
                         itoa_buf((int)elapsed_ms(t)));
        }

        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        CBMLSPDef *all_defs = NULL;
        int all_def_count = 0;
        char **def_modules = NULL;
        CBMModuleDefIndex *module_def_index = NULL;
        /* Every route hands the walks the context; only a closure above the
         * floor builds shared registries into it. */
        CBMCrossLspRegistries cross_registries;
        memset(&cross_registries, 0, sizeof(cross_registries));
        cross_registries.ctx = ctx;
        CBMArena legacy_cross_arena;
        bool legacy_cross_arena_live = false;
        bool owner_walk_required = atomic_load(&ctx->test_definition_owners_seen) != 0;
        char cross_disabled[CBM_SZ_16];
        if (owner_walk_required && cbm_safe_getenv("CBM_DISABLE_LSP_CROSS", cross_disabled,
                                                   sizeof(cross_disabled), NULL) != NULL) {
            atomic_store(&ctx->test_declarations_failed, 1);
            rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
            goto cross_resolve_cleanup;
        }
        if (closure) {
            /* Fresh surfaces for the re-parsed files, from the same collect
             * path a full build uses; then registries over stored + fresh. */
            def_modules = cbm_pipeline_test_force_def_modules_null(ctx)
                              ? NULL
                              : (char **)calloc((size_t)ci, sizeof(char *));
            int *def_starts =
                (int *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, ((size_t)ci + 1) * sizeof(int));
            int fresh_count = 0;
            CBMLSPDef *fresh_defs =
                def_modules && def_starts
                    ? cbm_pxc_collect_all_defs_ex(ctx, &closure->arena, cache, changed_files, ci,
                                                  ctx->project_name, def_modules, &fresh_count,
                                                  def_starts, &cross_registries.packages)
                    : NULL;
            if (fresh_count < 0 || (owner_walk_required && (!fresh_defs || fresh_count <= 0))) {
                /* Do not substitute the previous generation's definitions for
                 * configured owners that failed fresh preparation. */
                cbm_free(CBM_MEM_CLASS_EXTRACT, def_starts);
                free(fresh_defs);
                closure->def_modules = def_modules;
                closure->def_module_count = def_modules ? ci : 0;
                def_modules = NULL;
                if (fresh_count == CBM_PXC_DEFS_OVER_BUDGET) {
                    rc = CBM_PIPELINE_ABORT_OVER_BUDGET;
                } else {
                    atomic_store(&ctx->test_declarations_failed, 1);
                    rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
                }
                goto cross_resolve_cleanup;
            }
            if ((fresh_defs || fresh_count == 0) && def_starts &&
                cbm_lsp_surface_build_rows(ctx, ctx->project_name, cache, changed_files, ci,
                                           fresh_defs, def_starts, &closure->fresh_rows,
                                           &closure->fresh_count) != 0) {
                closure->fresh_rows = NULL;
                closure->fresh_count = 0;
            }
            cbm_free(CBM_MEM_CLASS_EXTRACT, def_starts);
            all_def_count = closure->base_def_count + fresh_count;
            if (all_def_count > 0) {
                all_defs = (CBMLSPDef *)cbm_arena_alloc(&closure->arena,
                                                        (size_t)all_def_count * sizeof(CBMLSPDef));
            }
            if (all_defs) {
                if (closure->base_def_count > 0) {
                    memcpy(all_defs, closure->base_defs,
                           (size_t)closure->base_def_count * sizeof(CBMLSPDef));
                }
                if (fresh_count > 0) {
                    memcpy(all_defs + closure->base_def_count, fresh_defs,
                           (size_t)fresh_count * sizeof(CBMLSPDef));
                }
                cbm_pxc_reconcile_cpp_namespace_defs(ctx->gbuf, all_defs, all_def_count);
                /* Every closure resolves against the shared registries a full
                 * build uses: a per-file view holds only the file's own
                 * module and imports, so a member typed through a sibling
                 * file's import (etcd: s.read.X in v3_server.go, the field
                 * and its import in server.go) found no type. Only the
                 * engines of the closure's languages are built. */
                closure_build_registries(&closure->arena, changed_files, ci, all_defs,
                                         all_def_count, &cross_registries);
                module_def_index = cbm_pxc_build_module_def_index(all_defs, all_def_count);
            } else {
                all_def_count = 0;
            }
            free(fresh_defs);
            /* The resolve workers borrow def_modules strings; ownership moves
             * to the closure ctx so they outlive resolve + calls. */
            closure->def_modules = def_modules;
            closure->def_module_count = def_modules ? ci : 0;
            def_modules = NULL;
            cbm_log_info("incremental.closure_registries", "base",
                         itoa_buf(closure->base_def_count), "fresh", itoa_buf(fresh_count),
                         "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
        } else if (owner_walk_required) {
            /* The legacy route formerly passed no cross inputs. Prepare its
             * changed-file definitions with the same helper as the full path;
             * CALLS resolution still uses the loaded project-wide registry.
             * Only configured owners require this additional cross walk. */
            cbm_arena_init(&legacy_cross_arena);
            legacy_cross_arena_live = true;
            def_modules = cbm_arena_alloc(&legacy_cross_arena, (size_t)ci * sizeof(*def_modules));
            if (def_modules) {
                memset(def_modules, 0, (size_t)ci * sizeof(*def_modules));
                all_defs = cbm_pxc_collect_all_defs_ex(
                    ctx, &legacy_cross_arena, cache, changed_files, ci, ctx->project_name,
                    def_modules, &all_def_count, NULL, &cross_registries.packages);
            }
            if (!all_defs || all_def_count <= 0) {
                if (all_def_count == CBM_PXC_DEFS_OVER_BUDGET) {
                    rc = CBM_PIPELINE_ABORT_OVER_BUDGET;
                } else {
                    atomic_store(&ctx->test_declarations_failed, 1);
                    rc = CBM_PIPELINE_ABORT_PRESERVE_DB;
                }
                goto cross_resolve_cleanup;
            }
            cbm_pxc_reconcile_cpp_namespace_defs(ctx->gbuf, all_defs, all_def_count);
            module_def_index = cbm_pxc_build_module_def_index(all_defs, all_def_count);
        }
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        cbm_doclinks_begin(ctx, changed_files, ci, cache);
        rc = cbm_parallel_resolve(
            ctx, changed_files, ci, cache, &shared_ids, worker_count, all_defs, all_def_count,
            closure ? closure->def_modules : def_modules, module_def_index, &cross_registries);
        cbm_doclinks_end(ctx);

    cross_resolve_cleanup:
        cbm_pipeline_site_scope_free(ctx->site_scope);
        ctx->site_scope = NULL;
        cbm_rust_scope_end(ctx);
        if (module_def_index) {
            cbm_pxc_free_module_def_index(module_def_index);
        }
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        cbm_log_info("pass.timing", "pass", "incr_resolve", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        cbm_pipeline_sync_next_id(ctx->gbuf, &shared_ids);
        /* The post-resolve step's calls slot for the re-parsed files, as both
         * full builds run it after resolve (pass_calls.c, pipeline.c): FastAPI
         * Depends() edges. The repair purged every edge out of these files, so
         * without this step an edit dropped them until the next full build.
         * Edges out of the other files are not touched, and those into the
         * re-parsed files come back with the inbound snapshot (sources outside
         * the repaired set only), so no edge is doubled; an edge the edit
         * removed is simply not emitted again. */
        if (rc == 0) {
            CBMFileResult **prior_cache = ctx->result_cache;
            ctx->result_cache = cache;
            cbm_pipeline_post_resolve_calls(ctx, changed_files, ci);
            ctx->result_cache = prior_cache;
        }
        free_incremental_result_cache(cache, ci);
        if (legacy_cross_arena_live) {
            free(all_defs); /* array returned by the existing collect helper */
            if (def_modules) {
                for (int i = 0; i < ci; i++) {
                    free(def_modules[i]); /* existing module-QN helper ownership */
                }
            }
            cbm_arena_destroy(&legacy_cross_arena);
        }
        return rc;
    } else {
        cbm_log_info("incremental.mode", "mode", "sequential", "changed", itoa_buf(ci));

        /* Keep the definition pass's transformed/extracted result alive for
         * the following resolution passes. This mirrors the full sequential
         * pipeline and is required for transform-only inputs such as
         * ObjectScript Studio Export XML, whose original source cannot be
         * re-extracted directly by the call/usage/semantic passes. */
        CBMFileResult **prior_cache = ctx->result_cache;
        CBMFileResult **cache = prior_cache;
        bool owns_cache = false;
        if (!cache && ci > 0) {
            cache = (CBMFileResult **)calloc((size_t)ci, sizeof(CBMFileResult *));
            if (!cache) {
                cbm_log_error("incremental.err", "phase", "result_cache_alloc");
                return CBM_NOT_FOUND;
            }
            ctx->result_cache = cache;
            owns_cache = true;
        }
        int rc = cbm_pipeline_pass_definitions(ctx, changed_files, ci);
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        /* Keep ordinary legacy routing unchanged; configured owners require
         * the same origin-aware cross pass as a full sequential run. */
        if (rc == 0 && atomic_load(&ctx->test_definition_owners_seen)) {
            rc = cbm_pipeline_pass_lsp_cross(ctx, changed_files, ci, cache);
        }
        if (rc == 0) {
            rc = cbm_pipeline_pass_calls(ctx, changed_files, ci);
        }
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        if (rc == 0) {
            rc = cbm_pipeline_pass_usages(ctx, changed_files, ci);
        }
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        if (rc == 0) {
            rc = cbm_pipeline_pass_semantic(ctx, changed_files, ci);
        }
        if (rc == 0) {
            rc = cbm_pipeline_check_cancel(ctx);
        }
        if (rc == 0) {
            (void)cbm_pipeline_pass_doc_links(ctx, changed_files, ci);
        }
        /* the definitions pass built the shared layer's scope */
        cbm_pipeline_site_scope_free(ctx->site_scope);
        ctx->site_scope = NULL;
        cbm_rust_scope_end(ctx);
        if (owns_cache) {
            free_incremental_result_cache(cache, ci);
            ctx->result_cache = prior_cache;
        }
        /* Cross results borrow these registries/module strings through the
         * last consumer above, exactly as in the full sequential driver. */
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
        return rc;
    }
}

/* Run post-extraction passes (tests, decorator tags, configlink).
 *
 * score_importance: false on the closure-delta route, whose ctx->gbuf is a
 * PROXY buffer — cbm_delta_preseed fills it with id/label/name/qn/file_path
 * and no project-wide edges, so an in-memory score there would read a
 * near-zero in-degree and cbm_delta_patch would persist it. That route scores
 * in SQL instead, after the patch; see cbm_pipeline_importance_recompute_store.
 * The same buffer knows neither the fingerprints nor the words of the unchanged
 * functions, so it makes no SIMILAR_TO and no SEMANTICALLY_RELATED edge either:
 * the first are made again from the stored fingerprints, the others kept
 * (cbm_pipeline_similarity_recompute_store, cbm_delta_related_relink). */
static int run_postpasses(cbm_pipeline_ctx_t *ctx, cbm_file_info_t *changed_files, int ci,
                          const char *project, bool score_importance) {
    struct timespec t;

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    int rc = cbm_pipeline_pass_tests(ctx, changed_files, ci);
    cbm_log_info("pass.timing", "pass", "incr_tests", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    if (rc != 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc != 0 ? rc : CBM_NOT_FOUND;
    }

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    rc = cbm_pipeline_pass_decorator_tags(ctx->gbuf, project);
    cbm_log_info("pass.timing", "pass", "incr_decorator_tags", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc < 0 ? rc : CBM_NOT_FOUND;
    }

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    rc = cbm_pipeline_pass_configlink(ctx);
    cbm_log_info("pass.timing", "pass", "incr_configlink", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc < 0 ? rc : CBM_NOT_FOUND;
    }

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    rc = cbm_pipeline_pass_operator(ctx);
    cbm_log_info("pass.timing", "pass", "incr_operator", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc < 0 ? rc : CBM_NOT_FOUND;
    }

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    rc = cbm_pipeline_pass_doclinks(ctx);
    cbm_log_info("pass.timing", "pass", "incr_doclinks", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc < 0 ? rc : CBM_NOT_FOUND;
    }

    /* The post-resolve step's routes slot for the re-parsed files, where the
     * full build's route pass runs it: the gRPC and SvelteKit Routes and
     * HANDLES those files decide. The repair purged their old rows (a gRPC
     * Route lives in its .proto file; a file-less SvelteKit Route loses its
     * HANDLES and is dropped after the patch if nothing re-attaches), so
     * without this an edit lost them until the next full build. A re-created
     * Route whose QN is still on disk maps onto that row (cbm_delta_patch).
     * An update that only deletes files has no list (NULL, 0): nothing to
     * make. Out of memory fails the repair over to a full rebuild, as the
     * passes above do. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    rc = cbm_pipeline_post_resolve_routes(ctx->gbuf, changed_files, ci);
    cbm_log_info("pass.timing", "pass", "incr_post_resolve_routes", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
        return rc < 0 ? rc : CBM_NOT_FOUND;
    }

    /* SIMILAR_TO + SEMANTICALLY_RELATED edges only in moderate/full modes.
     * Fast mode runs the semantic pass only for doc -> code candidates
     * (doc_candidates explicitly on), doc-only: no edges. */
    bool whole_graph = score_importance;
    if (ctx->mode <= CBM_MODE_MODERATE && whole_graph) {
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        rc = cbm_pipeline_pass_similarity(ctx);
        cbm_log_info("pass.timing", "pass", "incr_similarity", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
            return rc < 0 ? rc : CBM_NOT_FOUND;
        }
    }
    if (ctx->mode <= CBM_MODE_MODERATE || cbm_pipeline_doc_candidates_enabled(ctx->pipeline)) {
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        ctx->keep_related_edges = !whole_graph;
        rc = cbm_pipeline_pass_semantic_edges(ctx);
        cbm_log_info("pass.timing", "pass", "incr_semantic_edges", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
        if (rc < 0 || cbm_pipeline_check_cancel(ctx)) {
            return rc < 0 ? rc : CBM_NOT_FOUND;
        }
    }

    /* Importance last, in EVERY mode — same ordering rule as the full path: it
     * reads CALLS/USAGE (re-extraction, above) and TESTS (pass_tests, first in
     * this function).
     *
     * ONLY on the legacy-partial route, where ctx->gbuf really is the whole
     * project rehydrated by cbm_gbuf_load_from_db — those nodes already carry
     * an "importance" key from the previous run, and the write-back overwrites
     * it in place rather than appending a duplicate. The closure-delta route
     * passes score_importance = false and rescores in SQL after its patch,
     * because its buffer holds proxies without project-wide edges. */
    if (score_importance) {
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        cbm_pipeline_pass_importance(ctx);
        cbm_log_info("pass.timing", "pass", "incr_importance", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
    }
    if (cbm_pipeline_check_cancel(ctx)) {
        return CBM_NOT_FOUND;
    }
    return 0;
}
/* Publish the test-only legacy partial result through the same atomic
 * generation boundary as full indexing. */
typedef struct {
    const cbm_doc_link_row_t *rows;
    int count;
    bool failed;
} legacy_doc_rows_t;

static int dump_and_persist(cbm_gbuf_t *gbuf, const char *db_path, const char *project,
                            atomic_int *cancelled, const cbm_file_hash_t *manifest,
                            int manifest_count, const cbm_coverage_row_t *cov, int cov_count,
                            const cbm_coverage_meta_t *meta_template,
                            const cbm_lsp_surface_row_t *surface_rows, int surface_row_count,
                            legacy_doc_rows_t doc, const cbm_doc_candidate_t *doc_candidates,
                            int doc_candidate_count) {
    struct timespec t;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    cbm_pipeline_generation_t generation = {
        .gbuf = gbuf,
        .final_db_path = db_path,
        .project = project,
        .cancelled = cancelled,
        .manifest = manifest,
        .manifest_count = manifest_count,
        .coverage = cov,
        .coverage_count = cov_count,
        .coverage_meta = meta_template ? *meta_template : (cbm_coverage_meta_t){0},
        .surface_rows = surface_rows,
        .surface_row_count = surface_row_count,
        .doc_link_rows = doc.rows,
        .doc_link_row_count = doc.count,
        .doc_links_failed = doc.failed,
        .doc_candidates = doc_candidates,
        .doc_candidate_count = doc_candidate_count,
    };
    int rc = cbm_pipeline_publish_generation(&generation);
    cbm_log_info("incremental.dump", "rc", itoa_buf(rc), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
    if (rc != 0) {
        return rc;
    }
    return 0;
}

/* Parallel base-def rehydration: rows are independent, so the JSON decode
 * fans out across workers on a stride; assembly back into one array stays
 * in ROW ORDER, so the registration input is byte-for-byte the sequence
 * the serial loop produced. Measured 35s serial at kernel scale (2.37M
 * defs) -- the single largest delta block after the query-plan fixes. */
typedef struct {
    const cbm_lsp_surface_row_t *const *rows;
    int row_count;
    int worker_id;
    int worker_count;
    CBMArena *arena;      /* this worker's arena (owned by cr) */
    CBMLSPDef **row_defs; /* per-row result pointers */
    int *row_counts;      /* per-row def counts; -1 = decode failure */
} rehydrate_worker_t;

static void *rehydrate_worker(void *arg) {
    rehydrate_worker_t *w = (rehydrate_worker_t *)arg;
    for (int i = w->worker_id; i < w->row_count; i += w->worker_count) {
        CBMLSPDef *defs = NULL;
        int count = cbm_lsp_surface_defs_from_json(w->arena, w->rows[i]->defs_json, &defs);
        const bool in_source_file = cbm_pxc_is_c_source_file(w->rows[i]->rel_path);
        for (int d = 0; d < count; d++) {
            defs[d].in_source_file = in_source_file;
        }
        w->row_defs[i] = defs;
        w->row_counts[i] = count;
    }
    return NULL;
}

/* Probe-extract a set of files into a throwaway graph to compute their
 * FRESH surfaces without touching the real state. Parses the changed files
 * once more than strictly necessary (the executor re-extracts them into the
 * real graph after the purge); the changed set is small by construction and
 * correctness stays trivially reasoned. Returns heap rows via out. */
static int closure_probe_surfaces(cbm_pipeline_t *p, const char *project,
                                  cbm_file_info_t *probe_files, int probe_count,
                                  const CBMHashTable *indexed_files,
                                  cbm_lsp_surface_row_t **out_rows, int *out_count) {
    *out_rows = NULL;
    *out_count = 0;
    cbm_gbuf_t *probe_gbuf = cbm_gbuf_new(project, cbm_pipeline_repo_path(p));
    if (!probe_gbuf) {
        return -1;
    }
    char **excluded_dirs = NULL;
    int excluded_count = 0;
    cbm_pipeline_get_excluded(p, &excluded_dirs, &excluded_count);
    cbm_path_alias_collection_t *aliases =
        cbm_load_path_aliases_excluded(cbm_pipeline_repo_path(p), excluded_dirs, excluded_count);
    cbm_pipeline_ctx_t probe_ctx = {
        .project_name = project,
        .repo_path = cbm_pipeline_repo_path(p),
        .indexed_files = indexed_files,
        .gbuf = probe_gbuf,
        .registry = NULL,
        .cancelled = cbm_pipeline_cancelled_ptr(p),
        .test_declarations = cbm_pipeline_test_declarations(p),
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
        .test_fault_mask = cbm_pipeline_test_fault_mask(p),
#endif
        .pipeline = NULL, /* probe must not record file errors twice */
        .mode = cbm_pipeline_get_mode(p),
        .path_aliases = aliases,
        .excluded_dirs = excluded_dirs,
        .excluded_count = excluded_count,
    };
    CBMFileResult **cache = (CBMFileResult **)calloc((size_t)probe_count, sizeof(CBMFileResult *));
    int rc = cache ? 0 : -1;
    if (rc == 0) {
        _Atomic int64_t probe_ids;
        atomic_init(&probe_ids, cbm_gbuf_next_id(probe_gbuf));
        rc = cbm_parallel_extract(&probe_ctx, probe_files, probe_count, cache, &probe_ids,
                                  cbm_pipeline_worker_count(p));
    }
    if (rc == 0) {
        char **def_modules =
            (char **)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)probe_count * sizeof(char *));
        int *def_starts =
            (int *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, ((size_t)probe_count + 1) * sizeof(int));
        int def_count = 0;
        CBMLSPDef *defs = NULL;
        CBMArena probe_arena;
        cbm_arena_init(&probe_arena);
        if (def_modules && def_starts) {
            defs = cbm_pxc_collect_all_defs(NULL, &probe_arena, cache, probe_files, probe_count,
                                            project, def_modules, &def_count, def_starts);
            /* Extract left pipeline NULL so file errors are not recorded twice.
             * Surface rows only borrow it for the background worker policy. */
            probe_ctx.pipeline = p;
            rc = def_count < 0
                     ? (def_count == CBM_PXC_DEFS_OVER_BUDGET ? CBM_PIPELINE_ABORT_OVER_BUDGET
                                                              : CBM_PIPELINE_ABORT_PRESERVE_DB)
                     : cbm_lsp_surface_build_rows(&probe_ctx, project, cache, probe_files,
                                                  probe_count, defs, def_starts, out_rows,
                                                  out_count);
            probe_ctx.pipeline = NULL;
        } else {
            rc = -1;
        }
        free(defs);
        cbm_arena_destroy(&probe_arena);
        cbm_free(CBM_MEM_CLASS_EXTRACT, def_starts);
        if (def_modules) {
            for (int i = 0; i < probe_count; i++) {
                free(def_modules[i]);
            }
            cbm_free(CBM_MEM_CLASS_EXTRACT, def_modules);
        }
    }
    if (cache) {
        free_incremental_result_cache(cache, probe_count);
    }
    /* Parallel extraction builds the process-global package map; the probe
     * owns it exactly as the real extraction paths do. Leaving it behind
     * leaked one map per probed run (LSan, macOS CI). */
    cbm_pkgmap_free(cbm_pipeline_get_pkgmap());
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_namespace_map_free(cbm_pipeline_get_nsmap());
    cbm_pipeline_set_nsmap(NULL);
    cbm_pxc_ts_barrels_publish(NULL);
    cbm_path_alias_collection_free(aliases);
    cbm_gbuf_free(probe_gbuf);
    return rc;
}

/* Is this manifest row a path-alias config (tsconfig/jsconfig class)? Exact
 * match against the loaded alias collection's config paths and the sibling
 * configs a solution tsconfig explicitly references (kept even when that
 * sibling is gone or yields no map), plus a basename fallback so a REMOVED
 * tsconfig.json/jsconfig.json still classifies. Alias configs are the one
 * config class whose effect is per-scope rather than global, which is what
 * makes governed-closure repair sound for them and for nothing else. */
static bool closure_is_alias_config(const cbm_path_alias_collection_t *aliases,
                                    const char *rel_path) {
    if (!rel_path) {
        return false;
    }
    if (aliases) {
        for (int i = 0; i < aliases->count; i++) {
            if (aliases->scopes[i].source_rel_path &&
                strcmp(aliases->scopes[i].source_rel_path, rel_path) == 0) {
                return true;
            }
        }
        for (int i = 0; i < aliases->solution_ref_count; i++) {
            if (strcmp(aliases->solution_refs[i], rel_path) == 0) {
                return true;
            }
        }
    }
    const char *slash = strrchr(rel_path, '/');
    const char *base = slash ? slash + 1 : rel_path;
    return strcmp(base, "tsconfig.json") == 0 || strcmp(base, "jsconfig.json") == 0;
}

/* Every discovered file under the config's directory joins the closure:
 * their RESOLUTION consumed the config even though their bytes (and thus
 * surfaces) are unchanged, so they re-extract and re-resolve but never
 * propagate further. Over-inclusion (nested scopes) is safe; the budget
 * still bounds the total. */
static void closure_seed_governed(CBMHashTable *closure_set, const cbm_file_info_t *files,
                                  int file_count, const char *config_rel_path) {
    const char *slash = strrchr(config_rel_path, '/');
    size_t dir_len = slash ? (size_t)(slash - config_rel_path + 1) : 0;
    for (int i = 0; i < file_count; i++) {
        if (dir_len > 0 && strncmp(files[i].rel_path, config_rel_path, dir_len) != 0) {
            continue;
        }
        if (!cbm_ht_get(closure_set, files[i].rel_path)) {
            cbm_ht_set(closure_set, files[i].rel_path, (void *)files[i].rel_path);
        }
    }
}

/* If rel_path is an alias config, seed the files it governs and note that a
 * config delta alone is a real delta. Independent of whether the config is
 * also a discovered source, which the caller handles as an ordinary delta. */
static void closure_seed_alias_config(const cbm_path_alias_collection_t *aliases,
                                      CBMHashTable *closure_set, const cbm_file_info_t *files,
                                      int file_count, const char *rel_path, bool *governed_seeded) {
    if (closure_is_alias_config(aliases, rel_path)) {
        closure_seed_governed(closure_set, files, file_count, rel_path);
        *governed_seeded = true;
    }
}

static bool closure_path_listed(char **paths, int count, const char *path) {
    for (int i = 0; i < count; i++) {
        if (strcmp(paths[i], path) == 0) {
            return true;
        }
    }
    return false;
}

/* Variant partners (graph_buffer.c "Definition variants"): a definition
 * written in several files (a struct's header declaration and its source
 * definition, Go build-tagged files) is ONE node whose file_path names one of
 * them, with a DEFINES edge from every file that writes a variant.
 * Re-parsing one of those files alone rebuilds the node without the others'
 * spans and outbound edges, or leaves a changed partner's stale span behind;
 * so every file of such a node joins the closure, to a fixpoint. So do the
 * other files that write edges onto a node this repair re-creates: the
 * header of a source sharing its Module node (its file-scope references hang
 * on it), the files holding methods of a re-created type (the method's file
 * makes the DEFINES_METHOD edge), and the files with a trait implementation
 * of it (a Rust `impl` makes the type's IMPLEMENTS edge). `paths` is the
 * delta (changed, then deleted from index n_changed on); `dependents` already
 * joined. A deleted partner is in the delta already; any other partner
 * outside the discovery declines, as a dependent would. Returns the decline
 * reason, or NULL.
 * C-family platform files (foo_win.c / foo_posix.c) are no partners: each
 * definition is its own node with its own path QN, and the `variant_key` that
 * relates them is a function of the definition's own path, name and linkage,
 * so re-parsing the changed file alone writes what a full index writes; the
 * group is formed where it is read (store_impact.c), never stored. */
static const char *closure_add_variant_partners(cbm_store_t *store, const char *project,
                                                CBMHashTable *closure_set,
                                                CBMHashTable *files_by_path, char **paths,
                                                int path_count, int n_changed, char **dependents,
                                                int dependent_count) {
    int cap = path_count + dependent_count + CBM_SZ_64;
    const char **pending = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)cap * sizeof(char *));
    if (!pending) {
        return "alloc";
    }
    int n = 0;
    for (int i = 0; i < path_count; i++) {
        pending[n++] = paths[i];
    }
    for (int i = 0; i < dependent_count; i++) {
        pending[n++] = dependents[i];
    }
    const char *decline = NULL;
    for (int round = 0; n > 0 && !decline; round++) {
        char **partners = NULL;
        int pc = 0;
        if (round == CLOSURE_VARIANT_ROUNDS_MAX) {
            decline = "variant_partner_rounds";
        } else if (cbm_store_get_variant_partner_files(store, project, pending, n, &partners,
                                                       &pc) != CBM_STORE_OK) {
            decline = "variant_partner_query_failed";
        }
        n = 0;
        for (int i = 0; i < pc && !decline; i++) {
            const cbm_file_info_t *fi = cbm_ht_get(files_by_path, partners[i]);
            if (!fi) {
                if (!closure_path_listed(paths + n_changed, path_count - n_changed, partners[i])) {
                    decline = "variant_partner_not_discovered";
                }
                continue;
            }
            if (cbm_ht_get(closure_set, fi->rel_path)) {
                continue;
            }
            cbm_ht_set(closure_set, fi->rel_path, (void *)fi->rel_path);
            if (n == cap) {
                cap *= PAIR_LEN;
                const char **grown =
                    cbm_realloc(CBM_MEM_CLASS_OTHER, pending, (size_t)cap * sizeof(char *));
                if (!grown) {
                    decline = "alloc";
                    break;
                }
                pending = grown;
            }
            pending[n++] = fi->rel_path;
        }
        cbm_store_free_dependent_files(partners, pc);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, pending);
    return decline;
}

/* Whether the directory of `rel` (whose basename is at `base`) holds a
 * compose file: compose interpolates that directory's .env into it, so the
 * .env changes what its services build and run (pass_ci.c). */
static bool closure_dir_has_compose(const char *repo_path, const char *rel, const char *base) {
    char dir[CBM_SZ_4K];
    int n = snprintf(dir, sizeof(dir), "%s/%.*s", repo_path, (int)(base - rel), rel);
    if (n < 0 || (size_t)n >= sizeof(dir)) {
        return true; /* unknown: decline */
    }
    cbm_dir_t *d = cbm_opendir(dir);
    if (!d) {
        return false;
    }
    bool found = false;
    cbm_dirent_t *e;
    while (!found && (e = cbm_readdir(d)) != NULL) {
        found = !e->is_dir && cbm_build_path(e->name) &&
                strncmp(e->name, "skaffold", strlen("skaffold")) != 0;
    }
    cbm_closedir(d);
    return found;
}

/* The nearest directory at or above `rel`'s that holds a Chart.yaml, or is a
 * werf `.helm` chart, into out ("" for the repository root); false when none
 * is. */
static bool closure_chart_dir_of(const char *repo_path, const char *rel, char *out, size_t sz) {
    snprintf(out, sz, "%s", rel);
    char *cut = strrchr(out, '/');
    for (;;) {
        if (cut) {
            *cut = '\0';
        } else {
            out[0] = '\0';
        }
        static const char *const names[] = {"Chart.yaml", "Chart.yml"};
        for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
            char path[CBM_SZ_4K];
            snprintf(path, sizeof(path), "%s/%s%s%s", repo_path, out, out[0] ? "/" : "", names[i]);
            if (cbm_file_exists(path)) {
                return true;
            }
        }
        if (out[0] && cbm_werf_helm_dir(repo_path, out)) {
            return true;
        }
        if (!out[0]) {
            return false;
        }
        cut = strrchr(out, '/');
    }
}

/* Is `rel` a file a release reads as values (an IMPORTS {local_name:
 * valuesFile | values} edge reaches its node)? */
static bool closure_release_values(cbm_store_t *store, const char *project, const char *rel) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_file(store, project, rel, &nodes, &count) != CBM_STORE_OK) {
        return false;
    }
    bool hit = false;
    for (int i = 0; i < count && !hit; i++) {
        cbm_edge_t *edges = NULL;
        int ne = 0;
        if (cbm_store_find_edges_by_target_type(store, nodes[i].id, "IMPORTS", &edges, &ne) !=
            CBM_STORE_OK) {
            continue;
        }
        for (int j = 0; j < ne && !hit; j++) {
            const char *p = edges[j].properties_json;
            hit = p && (strstr(p, "\"local_name\":\"valuesFile\"") ||
                        strstr(p, "\"local_name\":\"values\""));
        }
        cbm_store_free_edges(edges, ne);
    }
    cbm_store_free_nodes(nodes, count);
    return hit;
}

/* Is p[0, n) a key of `table`? */
static bool closure_docker_has(CBMHashTable *table, const char *p, size_t n) {
    char key[CBM_SZ_4K];
    if (n == 0 || n >= sizeof(key)) {
        return false;
    }
    memcpy(key, p, n);
    key[n] = '\0';
    return cbm_ht_get(table, key) != NULL;
}

/* A Dockerfile below the repository root reads a COPY / ADD source under its
 * own directory or under the root, the one of the two that holds the file; a
 * source both hold is no edge (pass_docker.c dk_repo: REFERENCES_FILE, and
 * the path mapping behind SPAWNS). Deleting one file of such a pair leaves the
 * other as the single candidate: an edge the full index draws from a
 * Dockerfile that did not change, and a repair of the deleted file alone does
 * not read that Dockerfile again. So a deleted file whose partner path is
 * still indexed declines. Every Dockerfile's directory counts, whether or not
 * the Dockerfile names the file: it is not parsed here.
 *
 * The two directions, each one lookup per directory level of a path:
 *  - deleted <dir>/<source>, <source> still a file at the root: the deleted
 *    path's own prefixes are tried as Dockerfile directories;
 *  - deleted <source>, <dir>/<source> still a file: every indexed file under
 *    a Dockerfile directory enters `under` by its path below that directory,
 *    and the deleted path is looked up there.
 * A source that is a file under one context and a directory under the other
 * is no edge either (dk_dir_under_other_context), and the directory goes
 * with its last file. So the same holds one level up: a deleted file whose
 * directory, below a Dockerfile directory, is a file at the root, or whose
 * directory is <source> of a file <dir>/<source>, declines too -- also when
 * the directory still holds other files, which costs a full run and no edge.
 * Work is the path depths of the indexed and the deleted files (the deleted
 * ones squared, a path being short), and only when a file was deleted and a
 * Dockerfile lies below the root. Returns the reason, or NULL. */
static const char *closure_docker_context_decline(const cbm_file_info_t *files, int file_count,
                                                  CBMHashTable *files_by_path, char **deleted,
                                                  int n_deleted) {
    CBMHashTable *dirs = NULL; /* directories holding a Dockerfile (keys in `keys`) */
    CBMArena keys;
    cbm_arena_init_lazy(&keys, CBM_SZ_4K);
    const char *decline = NULL;
    for (int f = 0; n_deleted > 0 && f < file_count && !decline; f++) {
        const char *rel = files[f].rel_path;
        const char *slash = files[f].language == CBM_LANG_DOCKERFILE ? strrchr(rel, '/') : NULL;
        if (!slash) {
            continue;
        }
        dirs = dirs ? dirs : cbm_ht_create(0);
        char *dir = dirs ? cbm_arena_strndup(&keys, rel, (size_t)(slash - rel)) : NULL;
        if (!dir) {
            decline = "alloc";
        } else {
            cbm_ht_set(dirs, dir, dir);
        }
    }
    /* <source> of each indexed <dir>/<source> */
    CBMHashTable *under = dirs && !decline ? cbm_ht_create(0) : NULL;
    if (dirs && !decline && !under) {
        decline = "alloc";
    }
    for (int f = 0; under && f < file_count; f++) {
        const char *rel = files[f].rel_path;
        for (const char *s = strchr(rel, '/'); s; s = strchr(s + SKIP_ONE, '/')) {
            if (s[SKIP_ONE] && closure_docker_has(dirs, rel, (size_t)(s - rel))) {
                cbm_ht_set(under, s + SKIP_ONE, (void *)rel);
            }
        }
    }
    for (int i = 0; under && i < n_deleted && !decline; i++) {
        const char *gone = deleted[i];
        if (cbm_ht_get(under, gone)) {
            decline = "docker_context_pair_deleted"; /* <dir>/<gone> is still a file */
        }
        for (const char *s = strchr(gone, '/'); s && !decline; s = strchr(s + SKIP_ONE, '/')) {
            /* a directory of the deleted file that is <source> of a file
             * <dir>/<source>: under the root it may be no directory now */
            if (closure_docker_has(under, gone, (size_t)(s - gone))) {
                decline = "docker_context_pair_deleted";
            }
            if (decline || !closure_docker_has(dirs, gone, (size_t)(s - gone))) {
                continue;
            }
            const char *src = s + SKIP_ONE;
            if (cbm_ht_get(files_by_path, src)) {
                decline = "docker_context_pair_deleted"; /* <source> is still a file at the root */
            }
            /* a directory below <dir> that is a file at the root */
            for (const char *t = strchr(src, '/'); t && !decline; t = strchr(t + SKIP_ONE, '/')) {
                if (closure_docker_has(files_by_path, src, (size_t)(t - src))) {
                    decline = "docker_context_pair_deleted";
                }
            }
        }
    }
    if (under) {
        cbm_ht_free(under);
    }
    if (dirs) {
        cbm_ht_free(dirs);
    }
    cbm_arena_destroy(&keys);
    return decline;
}

/* A workflow names a local action by its directory, and its edge goes to the
 * one action file that directory holds (pass_shell.c sh_ci_use); with both
 * spellings, action.yml and action.yaml, there is none. Deleting one of the
 * two makes the other the action: an edge the full index draws from a
 * workflow that did not change, and the repair reads no workflow again. So
 * a deleted action file whose other spelling is still indexed declines.
 * One lookup per deleted file. Returns the reason, or NULL. */
static const char *closure_local_action_decline(CBMHashTable *files_by_path, char **deleted,
                                                int n_deleted) {
    static const char *const names[PAIR_LEN] = {"action.yml", "action.yaml"};
    for (int i = 0; i < n_deleted; i++) {
        const char *p = deleted[i];
        const char *slash = p ? strrchr(p, '/') : NULL;
        const char *base = slash ? slash + SKIP_ONE : p;
        for (int k = 0; base && k < PAIR_LEN; k++) {
            if (strcmp(base, names[k]) != 0) {
                continue;
            }
            char other[CBM_SZ_4K];
            int n = snprintf(other, sizeof(other), "%.*s%s", (int)(base - p), p,
                             names[PAIR_LEN - SKIP_ONE - k]);
            if (n > 0 && (size_t)n < sizeof(other) && cbm_ht_get(files_by_path, other)) {
                return "local_action_pair_deleted";
            }
        }
    }
    return NULL;
}

/* Kubernetes inputs reach past their own file (pass_k8s.c): a kustomization
 * decides which manifests deploy together and in which namespace, a
 * Chart.yaml links other charts, and a manifest's Services select workloads
 * in other files of its bundle. The repair re-runs the K8s pass over its plan
 * only, so a delta touching any of them -- a file that held objects, or holds
 * them now -- declines to the full rebuild. Returns the reason, or NULL. */
static const char *closure_k8s_decline(cbm_store_t *store, const char *project,
                                       const char *repo_path, char **paths, int n_changed,
                                       int n_deleted) {
    for (int i = 0; i < n_changed + n_deleted; i++) {
        const char *rel = paths[i];
        const char *slash = strrchr(rel, '/');
        const char *base = slash ? slash + SKIP_ONE : rel;
        if (cbm_is_kustomize_file(base) || strcmp(base, "Kustomization") == 0) {
            return "k8s_bundle_input_changed";
        }
        /* A werf.yaml names the chart of the `.helm` dir beside it. */
        if (strcmp(base, "Chart.yaml") == 0 || strcmp(base, "Chart.yml") == 0 ||
            strcmp(base, "werf.yaml") == 0 || strcmp(base, "werf.yml") == 0) {
            return "helm_chart_changed";
        }
        /* A chart's values file CONFIGURES it and its templates/ are what it
         * DEPLOYS: edges the K8s pass draws from the chart directory, which a
         * repair of this file alone does not hold. */
        char chart[CBM_SZ_4K];
        if (closure_chart_dir_of(repo_path, rel, chart, sizeof(chart))) {
            size_t cl = strlen(chart);
            const char *in_chart = rel + (cl ? cl + SKIP_ONE : 0);
            if (cbm_helm_values_name(in_chart)) {
                return "helm_values_changed";
            }
            if (strncmp(in_chart, "templates/", strlen("templates/")) == 0) {
                return "helm_template_changed";
            }
        }
        if (strcmp(base, ".env") == 0 && closure_dir_has_compose(repo_path, rel, base)) {
            return "compose_env_changed";
        }
        /* A release's values file -- a kustomization's valuesFile, a Terraform
         * helm_release's file(...) -- feeds the images the release renders,
         * which a repair of the values file alone does not redraw. */
        if (closure_release_values(store, project, rel)) {
            return "helm_release_values_changed";
        }
        cbm_node_t *nodes = NULL;
        int count = 0;
        if (cbm_store_find_nodes_by_file(store, project, rel, &nodes, &count) != CBM_STORE_OK) {
            return "k8s_lookup_failed";
        }
        /* A compose service (pass_docker.c) is a Resource too, but it links
         * only inside its file and to the Images / Dockerfiles every run
         * recomputes: no bundle reaches past it. */
        bool held = false;
        for (int j = 0; j < count && !held; j++) {
            held = nodes[j].label && strcmp(nodes[j].label, "Resource") == 0 &&
                   !(nodes[j].properties_json &&
                     strstr(nodes[j].properties_json, "\"ecosystem\":\"compose\""));
        }
        cbm_store_free_nodes(nodes, count);
        if (held) {
            return "k8s_manifest_changed";
        }
        const char *ext = strrchr(base, '.');
        if (i < n_changed && ext && (strcmp(ext, ".yaml") == 0 || strcmp(ext, ".yml") == 0)) {
            enum { K8S_PEEK = 4096 };
            char path[CBM_SZ_4K];
            snprintf(path, sizeof(path), "%s/%s", repo_path, rel);
            char head[K8S_PEEK + SKIP_ONE];
            size_t n = 0;
            FILE *f = cbm_fopen(path, "rb");
            if (f) {
                n = fread(head, SKIP_ONE, K8S_PEEK, f);
                (void)fclose(f);
            }
            head[n] = '\0';
            if (cbm_is_k8s_manifest(base, head)) {
                return "k8s_manifest_changed";
            }
        }
    }
    return NULL;
}

/* Terraform / OpenTofu / Terragrunt inputs reach past their own file
 * (pass_terraform.c): the files of a module directory resolve each other's
 * references, a module call's source decides which outputs another file of
 * the directory reads, a .tfvars file sets the variables beside it, and a
 * Terragrunt unit includes and reads other .hcl files. The repair recomputes
 * the changed files' edges only, so a delta touching any of them -- an edge
 * held by two unchanged files may hang on it -- declines to the full
 * rebuild. Returns the reason, or NULL. */
static const char *closure_terraform_decline(char **paths, int n) {
    static const char *const exts[] = {".tf", ".tofu", ".tfvars", ".hcl"};
    for (int i = 0; i < n; i++) {
        const char *slash = strrchr(paths[i], '/');
        const char *dot = strrchr(slash ? slash + SKIP_ONE : paths[i], '.');
        for (size_t k = 0; dot && k < sizeof(exts) / sizeof(exts[0]); k++) {
            if (strcmp(dot, exts[k]) == 0) {
                return "terraform_input_changed";
            }
        }
    }
    return NULL;
}

/* A role's defaults/ or vars/ main.yml (.yaml): the lists a kube task's loop
 * reads (pass_ansible.c, an_role_list) -- a roles/<name> component before. */
static bool closure_ansible_role_vars(const char *rel) {
    static const char *const TAILS[] = {"/defaults/main.yml", "/defaults/main.yaml",
                                        "/vars/main.yml", "/vars/main.yaml"};
    static const char ROLES[] = "roles/";
    size_t n = strlen(rel);
    for (size_t k = 0; k < sizeof(TAILS) / sizeof(TAILS[0]); k++) {
        size_t tl = strlen(TAILS[k]);
        if (n <= tl || strcmp(rel + n - tl, TAILS[k]) != 0) {
            continue;
        }
        const char *end = rel + n - tl; /* the role directory: rel up to end */
        for (const char *p = rel; (p = strstr(p, ROLES)) != NULL && p < end; p++) {
            if ((p == rel || p[-SKIP_ONE] == '/') && p + sizeof(ROLES) - SKIP_ONE < end) {
                return true;
            }
        }
    }
    return false;
}

/* Does `rel` hold Ansible tasks (a Function {source: ansible})? -1 on a
 * lookup error. */
static int closure_holds_ansible_tasks(cbm_store_t *store, const char *project, const char *rel) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_file(store, project, rel, &nodes, &count) != CBM_STORE_OK) {
        return -SKIP_ONE;
    }
    int held = 0;
    for (int j = 0; j < count && !held; j++) {
        held = nodes[j].label && strcmp(nodes[j].label, "Function") == 0 &&
               nodes[j].properties_json &&
               strstr(nodes[j].properties_json, "\"source\":\"ansible\"") != NULL;
    }
    cbm_store_free_nodes(nodes, count);
    return held;
}

/* Ansible (pass_ansible.c): a task's notify CALLS the handlers of its role
 * in another file, whether a file is Ansible at all can hang on another
 * file's include, and what a kube task DEPLOYS on the lists of its role's
 * defaults / vars. The repair recomputes the changed files only, so a
 * changed or deleted file that held Ansible tasks, a changed YAML file whose
 * top level is a sequence (it may be Ansible now), or a changed or deleted
 * role defaults / vars main file declines to the full rebuild. Returns the
 * reason, or NULL. */
static const char *closure_ansible_decline(cbm_store_t *store, const char *project,
                                           const char *repo_path, char **paths, int n_changed,
                                           int n_deleted) {
    for (int i = 0; i < n_changed + n_deleted; i++) {
        const char *rel = paths[i];
        if (closure_ansible_role_vars(rel)) {
            return "ansible_role_vars_changed";
        }
        int held = closure_holds_ansible_tasks(store, project, rel);
        if (held != 0) {
            return held < 0 ? "ansible_lookup_failed" : "ansible_tasks_changed";
        }
        const char *dot = strrchr(rel, '.');
        if (i >= n_changed || !dot || (strcmp(dot, ".yaml") != 0 && strcmp(dot, ".yml") != 0)) {
            continue;
        }
        char path[CBM_SZ_4K];
        snprintf(path, sizeof(path), "%s/%s", repo_path, rel);
        FILE *f = cbm_fopen(path, "rb");
        if (!f) {
            continue;
        }
        (void)fseek(f, 0, SEEK_END);
        long size = ftell(f);
        (void)fseek(f, 0, SEEK_SET);
        char *text = size > 0 && size <= cbm_max_file_bytes()
                         ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)size + SKIP_ONE)
                         : NULL;
        size_t got = text ? fread(text, SKIP_ONE, (size_t)size, f) : 0;
        (void)fclose(f);
        if (text) {
            text[got] = '\0';
        }
        bool sequence = text && cbm_ansible_is_sequence(text);
        cbm_free(CBM_MEM_CLASS_OTHER, text);
        if (sequence) {
            return "ansible_content_changed";
        }
    }
    return NULL;
}

/* A file holding Ansible tasks that the repair would re-walk as a dependent
 * (an edge of it reaches a changed or deleted file: a deleted template its
 * task DEPLOYS) is walked without the files its edges are drawn from --
 * its role's defaults / vars, handlers, included task files -- which are
 * outside the closure: it would lose those edges, or keep a dropped one's
 * fallback undrawn. Declines to the full rebuild. Returns the reason, or
 * NULL. */
static const char *closure_ansible_dependent_decline(cbm_store_t *store, const char *project,
                                                     char **dependents, int count) {
    for (int i = 0; i < count; i++) {
        int held = closure_holds_ansible_tasks(store, project, dependents[i]);
        if (held != 0) {
            return held < 0 ? "ansible_lookup_failed" : "ansible_dependent";
        }
    }
    return NULL;
}

/* ── Importers through an index file ──
 *
 * A file that imports a definition directly has its IMPORTS edge into the
 * defining file, so it is read again whenever that file's declarations change. A
 * file that imports it through an index (`export * from './a'`) has the edge into
 * the index. A call may still lead from it into the changed file, but need not:
 * a call on a parameter whose class is declared there ends at the class's base,
 * a value that was no function got no call, and a name that two files behind the
 * index export got none either. So these files are found by the names they
 * import, and read again as if they had imported the file directly. */
typedef struct {
    CBMHashTable *rows;    /* rel_path -> cbm_lsp_surface_row_t, the stored generation */
    CBMHashTable *names;   /* the names under which the file's definitions are passed on */
    CBMHashTable *reached; /* the files that pass one on, and the file itself */
    CBM_DYN_ARRAY(const char *) files; /* the same, in the order they were reached */
    CBMHashTable *importers;
    const cbm_lsp_surface_row_t *row; /* the importing file of the last edge, */
    char *scope;                      /* and its scope */
    int edges;
    bool failed;
} index_walk_t;

/* The edges read for one changed file. A walk that needs more ends in the full
 * rebuild, which is quicker by then. */
enum { INDEX_WALK_EDGES = 1000000 };

static bool index_walk_has(const index_walk_t *w, const char *name, size_t n) {
    char key[CBM_SZ_1K]; /* as name_set_add_n: the set has no longer one */
    if (n >= sizeof(key)) {
        return false;
    }
    memcpy(key, name, n);
    key[n] = '\0';
    return cbm_ht_get(w->names, key) != NULL;
}

/* The present row's file passes one of the names on. */
static void index_walk_reach(index_walk_t *w) {
    if (!cbm_ht_get(w->reached, w->row->rel_path)) {
        cbm_ht_set(w->reached, w->row->rel_path, (void *)w->row->rel_path);
        int had = w->files.count;
        cbm_da_push(&w->files, w->row->rel_path);
        w->failed = w->failed || w->files.count != had + 1;
    }
}

/* cbm_doclink_name_fn: the present row's file exports one of them as `name`. */
static bool index_walk_pass_on(void *ud, const char *name, size_t n) {
    index_walk_t *w = (index_walk_t *)ud;
    index_walk_reach(w);
    w->failed = w->failed || !name_set_add_n(w->names, name, n);
    return !w->failed;
}

/* The string property `key` ("\"x\":\"") of an edge, a string name (`x as "y"`)
 * without its quotes. *whole is false when it has an escape, which is not
 * decoded here. */
static const char *index_walk_prop(const char *props, const char *key, size_t *n, bool *whole) {
    const char *text = strstr(props, key);
    if (!text) {
        return NULL;
    }
    text += strlen(key);
    const char *quote = strncmp(text, "\\\"", PAIR_LEN) == 0 ? "\\\"" : text[0] == '\'' ? "'" : "";
    text += strlen(quote);
    *n = strcspn(text, "'\"\\");
    const char *end = text + *n;
    *whole = *whole && strncmp(end, quote, strlen(quote)) == 0 && end[strlen(quote)] == '"';
    return text;
}

static void index_walk_edge(void *ud, const char *path, const char *props) {
    index_walk_t *w = (index_walk_t *)ud;
    const cbm_lsp_surface_row_t *row = cbm_ht_get(w->rows, path);
    if (w->failed || !row || strstr(props, CBM_IMPORT_PROP_STAND_IN)) {
        return;
    }
    w->failed = ++w->edges > INDEX_WALK_EDGES;
    if (row != w->row) {
        cbm_free(CBM_MEM_CLASS_OTHER, w->scope);
        w->scope = NULL;
        w->row = row;
    }
    size_t kind_len = 0;
    size_t local_len = 0;
    size_t len = 0;
    bool whole = true;
    const char *kind = index_walk_prop(props, "\"reexport\":\"", &kind_len, &whole);
    const char *local = index_walk_prop(props, "\"local_name\":\"", &local_len, &whole);
    const char *imported = index_walk_prop(props, "\"imported\":\"", &len, &whole);
    if (!local || (kind && kind[0] == 'n' && !imported)) {
        return; /* `export * as x`: a module, whose names nobody looks up */
    }
    if (kind && !imported) {
        index_walk_reach(w); /* export *: all names, as they are */
        return;
    }
    if (kind) {
        if (!whole || index_walk_has(w, imported, len)) {
            (void)index_walk_pass_on(w, local, local_len);
        }
        return;
    }
    if (!w->scope && !surface_dl_scope(row->defs_json, &w->scope)) {
        w->failed = true;
        return;
    }
    bool found = whole && cbm_doclink_ts_imported_name(w->scope, local, local_len, &imported, &len);
    bool space = found && !imported; /* `import * as Ns`: `Ns.x` can be any of them */
    if (!whole || space || (found && index_walk_has(w, imported, len))) {
        cbm_ht_set(w->importers, row->rel_path, (void *)row->rel_path);
        if (!space) {
            (void)cbm_doclink_ts_public_names(w->scope, local, local_len, index_walk_pass_on, w);
        }
    }
}

/* Add the files that import something of the changed file through others to
 * `importers`. Returns the reason to decline, or NULL. */
static const char *closure_index_importers(cbm_store_t *store, const char *project,
                                           const cbm_lsp_surface_row_t *changed,
                                           CBMHashTable *rows_by_path, CBMHashTable *importers) {
    index_walk_t w = {.rows = rows_by_path,
                      .names = cbm_ht_create(CBM_SZ_64),
                      .reached = cbm_ht_create(CBM_SZ_64),
                      .importers = importers,
                      .row = changed};
    w.failed = !w.names || !w.reached || !importers ||
               !surface_dl_scope(changed->defs_json, &w.scope) ||
               !cbm_doclink_ts_exported_names(w.scope, index_walk_pass_on, &w);
    /* A name found on the way counts for the files read before it as well. */
    for (uint32_t known = 0; !w.failed && known != cbm_ht_count(w.names);) {
        known = cbm_ht_count(w.names);
        for (int i = 0; i < w.files.count && !w.failed; i++) {
            w.failed =
                cbm_delta_importers(store, project, w.files.items[i], index_walk_edge, &w) != 0 ||
                w.failed;
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, w.scope);
    cbm_da_free(&w.files);
    cbm_ht_free(w.reached);
    surface_name_set_free(w.names);
    return w.failed ? "index_importers_failed" : NULL;
}

/* The env join (pass_envjoin.c) reads each image's files from its
 * Dockerfile's Module, stored with the ignore patterns of its context: an
 * ignore file changing, or a deletion of a file an image copies (which
 * context a Dockerfile's sources resolve in can follow it), declines to the
 * full rebuild. Adding a file declines already. Returns the reason, or NULL. */
static const char *closure_envjoin_decline(cbm_store_t *store, const char *project, char **paths,
                                           int n_changed, int n_deleted) {
    for (int i = 0; i < n_changed + n_deleted; i++) {
        const char *slash = strrchr(paths[i], '/');
        const char *base = slash ? slash + SKIP_ONE : paths[i];
        size_t bl = strlen(base);
        size_t sl = strlen(".dockerignore");
        if (bl >= sl && strcmp(base + bl - sl, ".dockerignore") == 0) {
            return "dockerignore_changed";
        }
    }
    int held = cbm_delta_image_holds_any(store, project, (const char *const *)paths + n_changed,
                                         n_deleted);
    return held > 0 ? "image_file_deleted" : held < 0 ? "image_lookup_failed" : NULL;
}

/* rel's directory prefix of len bytes as the plain Folder QN, in the arena. */
static char *closure_prefix_folder_qn(CBMArena *a, const char *project, const char *rel,
                                      size_t len) {
    char *dir = cbm_arena_strndup(a, rel, len);
    return dir ? cbm_fqn_folder(a, project, dir) : NULL;
}

typedef struct {
    CBMArena arena;
    CBMHashTable *folders; /* plain Folder QNs */
    CBMHashTable *stems;   /* Module QNs outside Java/Go */
    CBMHashTable *styles;  /* surviving stylesheet Module QNs */
} closure_stem_qns_t;

static void closure_collect_stem_qns(closure_stem_qns_t *qns, const char *project, const char *rel,
                                     CBMLanguage lang) {
    if (lang != CBM_LANG_JAVA && lang != CBM_LANG_GO) {
        char *qn = cbm_fqn_module(&qns->arena, project, rel);
        if (qn) {
            cbm_ht_set(qns->stems, qn, qn);
            if (cbm_stem_is_style(lang)) {
                cbm_ht_set(qns->styles, qn, qn);
            }
        }
    }
    for (const char *s = strchr(rel, '/'); s; s = strchr(s + SKIP_ONE, '/')) {
        char *fqn = closure_prefix_folder_qn(&qns->arena, project, rel, (size_t)(s - rel));
        if (fqn) {
            cbm_ht_set(qns->folders, fqn, fqn);
        }
    }
}

static bool closure_deleted_changes_stem_mark(closure_stem_qns_t *qns, const char *project,
                                              const char *rel) {
    char *own = cbm_fqn_module(&qns->arena, project, rel);
    if (own && cbm_ht_has(qns->folders, own)) {
        return true;
    }
    if (own && cbm_ht_has(qns->styles, own)) {
        const char *slash = strrchr(rel, '/');
        const char *base = slash ? slash + SKIP_ONE : rel;
        if (cbm_stem_is_script(cbm_language_for_filename(base))) {
            return true;
        }
    }
    for (const char *s = strchr(rel, '/'); s; s = strchr(s + SKIP_ONE, '/')) {
        char *fqn = closure_prefix_folder_qn(&qns->arena, project, rel, (size_t)(s - rel));
        if (fqn && cbm_ht_has(qns->stems, fqn)) {
            return true;
        }
    }
    return false;
}

/* A deleted file that took part in a stem collision (cbm_stem_marks_t)
 * changes which side carries the mark: its own Module QN was a Folder's, or
 * a directory above it -- which it may empty, or leave without its last
 * Java/Go file -- holds another file's Module QN. Only a full rebuild
 * re-spells the survivors. Both sides are read from the files before the
 * deletion (discovered plus deleted); a deleted file's language is unknown,
 * so it counts as a stem file either way. Deleting a script also frees the
 * plain QN for its surviving stylesheet. */
static const char *closure_stem_mark_decline(const char *project, const cbm_file_info_t *files,
                                             int file_count, char *const *deleted, int n_deleted) {
    if (n_deleted <= 0) {
        return NULL;
    }
    closure_stem_qns_t qns = {
        .folders = cbm_ht_create(CBM_SZ_256),
        .stems = cbm_ht_create(CBM_SZ_256),
        .styles = cbm_ht_create(CBM_SZ_64),
    };
    cbm_arena_init(&qns.arena);
    for (int i = 0; i < file_count; i++) {
        if (files[i].rel_path) {
            closure_collect_stem_qns(&qns, project, files[i].rel_path, files[i].language);
        }
    }
    /* The planner appends deleted paths from validated manifest rows. */
    for (int i = 0; i < n_deleted; i++) {
        closure_collect_stem_qns(&qns, project, deleted[i], CBM_LANG_COUNT);
    }
    const char *decline = NULL;
    for (int i = 0; i < n_deleted; i++) {
        if (closure_deleted_changes_stem_mark(&qns, project, deleted[i])) {
            decline = "stem_mark_changed";
            break;
        }
    }
    cbm_ht_free(qns.folders);
    cbm_ht_free(qns.stems);
    cbm_ht_free(qns.styles);
    cbm_arena_destroy(&qns.arena);
    return decline;
}

/* A Python file whose namespace metadata changed, or is unreadable, declines
 * the closure: its importers' bindings follow the namespace order. Unreadable
 * metadata declines before any hash cutoff; a change does not when the file
 * keeps its declarations, since read alone its row lacks what the project
 * resolved. A deleted file passes NULL for fresh_json. */
static const char *closure_python_namespace_decline(const char *stored_json, const char *fresh_json,
                                                    bool same_declarations) {
    int change = cbm_lsp_surface_python_change(stored_json, fresh_json);
    if (change < 0) {
        return "python_namespace_metadata_invalid";
    }
    return change > 0 && !same_declarations ? "python_namespace_changed" : NULL;
}

/* A changed VB.NET file whose declared-type payload changed (a Field's or
 * Property's declared type, an <Extension()> method's receiver type —
 * review #3402): callers in other files bound through those types are not
 * the file's dependents in the edge sense, so the repair cannot re-resolve
 * them. Decline to a full rebuild; the honest signal beats a stale graph. */
static bool closure_vb_types_decline(const char *rel_path, const char *stored_json,
                                     const char *fresh_json) {
    size_t n = strlen(rel_path);
    if (n < 3 || strcasecmp(rel_path + n - 3, ".vb") != 0) {
        return false;
    }
    return cbm_lsp_surface_key_changed(stored_json, fresh_json, "vb") != 0;
}

/* The next definition from `at` on with fields or properties, or with a
 * parameter a call may leave out. */
static const CBMLSPDef *closure_next_csharp_type(const CBMLSPDef *defs, int count, int *at) {
    while (*at < count && !defs[*at].field_defs && !defs[*at].signature_param_marks) {
        (*at)++;
    }
    return *at < count ? &defs[(*at)++] : NULL;
}

static bool closure_same_text(const char *a, const char *b) {
    return strcmp(a ? a : "", b ? b : "") == 0;
}

/* Is the extension method `d` among the definitions from `*at` on, as it is? */
static bool closure_has_csharp_extension(const CBMLSPDef *defs, int count, int *at,
                                         const CBMLSPDef *d) {
    while (*at < count) {
        const CBMLSPDef *o = &defs[(*at)++];
        bool same = o->is_extension && o->is_conditional == d->is_conditional &&
                    closure_same_text(o->qualified_name, d->qualified_name) &&
                    closure_same_text(o->extension_bound, d->extension_bound) &&
                    closure_same_text(o->type_params, d->type_params) &&
                    closure_same_text(o->usings, d->usings) &&
                    o->signature_param_count == d->signature_param_count;
        for (int i = 0; same && i < d->signature_param_count; i++) {
            same = closure_same_text(o->signature_param_types ? o->signature_param_types[i] : NULL,
                                     d->signature_param_types ? d->signature_param_types[i] : NULL);
        }
        if (same) {
            return true;
        }
    }
    return false;
}

/* Does the file lack an extension method that it had? Where two fit a call alike it has
 * no link into either file, so no dependent tells that the other one is right now. */
static bool closure_csharp_extension_gone(const CBMLSPDef *stored, int stored_count,
                                          const CBMLSPDef *fresh, int fresh_count) {
    int at = 0;
    for (int i = 0; i < stored_count; i++) {
        if (stored[i].is_extension &&
            !closure_has_csharp_extension(fresh, fresh_count, &at, &stored[i])) {
            return true;
        }
    }
    return false;
}

/* The same for C#: a call can go through a member without an edge into the file
 * that writes its type: `Maker.Make().Prop.Go()` names neither the class of
 * Prop nor its type, and which class that type is depends on the usings of
 * that file. And `Maker.Make().Go(1)` goes to the base's Go until the
 * class's own one can take a single argument. */
static bool closure_csharp_types_decline(const char *rel_path, const char *stored_json,
                                         const char *fresh_json) {
    size_t n = strlen(rel_path);
    if (n < 3 || strcasecmp(rel_path + n - 3, ".cs") != 0) {
        return false;
    }
    CBMArena a;
    cbm_arena_init_lazy(&a, CBM_SZ_4K);
    CBMLSPDef *stored = NULL;
    CBMLSPDef *fresh = NULL;
    int stored_count = cbm_lsp_surface_defs_from_json(&a, stored_json, &stored);
    int fresh_count = cbm_lsp_surface_defs_from_json(&a, fresh_json, &fresh);
    bool same = stored_count >= 0 && fresh_count >= 0;
    int i = 0;
    int j = 0;
    while (same) {
        const CBMLSPDef *was = closure_next_csharp_type(stored, stored_count, &i);
        const CBMLSPDef *is = closure_next_csharp_type(fresh, fresh_count, &j);
        if (!was || !is) {
            same = !was && !is;
            break;
        }
        same = closure_same_text(was->qualified_name, is->qualified_name) &&
               closure_same_text(was->field_defs, is->field_defs) &&
               (!is->field_defs || closure_same_text(was->usings, is->usings)) &&
               closure_same_text(was->signature_param_marks, is->signature_param_marks);
    }
    same = same && !closure_csharp_extension_gone(stored, stored_count, fresh, fresh_count);
    cbm_arena_destroy(&a);
    return !same;
}

static bool closure_is_swift_manifest(const char *path) {
    const char *slash = strrchr(path, '/');
    return strcmp(slash ? slash + SKIP_ONE : path, "Package.swift") == 0;
}

static const cbm_file_hash_t *closure_next_swift_manifest(const cbm_file_hash_t *rows, int count,
                                                          int *cursor) {
    while (*cursor < count) {
        const cbm_file_hash_t *row = &rows[(*cursor)++];
        if (closure_is_swift_manifest(row->rel_path)) {
            return row;
        }
    }
    return NULL;
}

static bool closure_manifest_rows_valid(const cbm_file_hash_t *rows, int count) {
    if (count < 0 || (count > 0 && !rows)) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (!rows[i].rel_path || !rows[i].sha256) {
            return false;
        }
    }
    return true;
}

static bool closure_metadata_current(bool metadata_current, const cbm_file_hash_t *stored,
                                     int stored_count, const cbm_file_hash_t *fresh,
                                     int fresh_count) {
    if (!metadata_current || !closure_manifest_rows_valid(stored, stored_count) ||
        !closure_manifest_rows_valid(fresh, fresh_count)) {
        return false;
    }
    CBMHashTable *by_path = cbm_ht_create(CBM_SZ_64);
    if (!by_path) {
        return false;
    }
    int new_cursor = 0;
    int new_count = 0;
    const cbm_file_hash_t *row = closure_next_swift_manifest(fresh, fresh_count, &new_cursor);
    while (row) {
        cbm_ht_set(by_path, row->rel_path, (void *)row->sha256);
        new_count++;
        row = closure_next_swift_manifest(fresh, fresh_count, &new_cursor);
    }
    bool current = cbm_ht_count(by_path) == (uint32_t)new_count;
    int old_cursor = 0;
    int old_count = 0;
    row = closure_next_swift_manifest(stored, stored_count, &old_cursor);
    while (current && row) {
        const char *sha = cbm_ht_get(by_path, row->rel_path);
        current = sha && strcmp(sha, row->sha256) == 0;
        old_count++;
        row = closure_next_swift_manifest(stored, stored_count, &old_cursor);
    }
    cbm_ht_free(by_path);
    return current && old_count == new_count;
}

/* Does `list` (one repository path per line, as lsp_surface.included_files
 * stores it) name a file of `delta`? Every listed file must have been tracked
 * by the previous generation: a file it did not hash cannot be proven
 * unchanged, which *untracked reports. */
static bool closure_list_names_delta(const char *list, const CBMHashTable *delta,
                                     const CBMHashTable *stored_by_path, bool *untracked) {
    bool hit = false;
    char name[CBM_SZ_4K];
    for (const char *at = list; at && *at;) {
        const char *end = strchr(at, '\n');
        size_t n = end ? (size_t)(end - at) : strlen(at);
        if (n > 0) {
            if (n >= sizeof(name)) {
                *untracked = true;
                return hit;
            }
            memcpy(name, at, n);
            name[n] = '\0';
            if (!cbm_ht_get(stored_by_path, name)) {
                *untracked = true;
            }
            if (cbm_ht_get(delta, name)) {
                hit = true;
            }
        }
        at = end ? end + 1 : at + n;
    }
    return hit;
}

/* The includers of a changed or deleted file (#2993). A C-family file's
 * preprocessed pass reads the repository files its #include lines name, so
 * its graph changes with their bytes even when its own bytes do not. Every
 * stored surface row lists the files its file's lookup read, transitively
 * (the headers a header includes are on the includer's own list), so one pass
 * over the rows finds every includer. Each joins the delta as a changed file
 * and goes through the same surface comparison as the others. `paths` holds
 * the changed files, then the deleted ones; the includers are inserted after
 * the changed files. Linear in the total length of the lists. Returns a
 * decline reason, or NULL. */
static const char *closure_add_includers(const cbm_lsp_surface_row_t *rows, int row_count,
                                         const CBMHashTable *stored_by_path,
                                         const CBMHashTable *files_by_path, char **paths,
                                         int *n_changed, int n_deleted) {
    int changed = *n_changed;
    CBMHashTable *delta =
        cbm_ht_create((uint32_t)((size_t)(changed + n_deleted) * PAIR_LEN + CBM_SZ_64));
    char **found = (char **)cbm_alloc(CBM_MEM_CLASS_OTHER,
                                      (size_t)(row_count > 0 ? row_count : 1) * sizeof(char *));
    const char *why = !delta || !found ? "alloc" : NULL;
    for (int i = 0; !why && i < changed + n_deleted; i++) {
        cbm_ht_set(delta, paths[i], paths[i]);
    }
    int found_count = 0;
    for (int i = 0; !why && i < row_count; i++) {
        bool untracked = false;
        bool hit =
            closure_list_names_delta(rows[i].included_files, delta, stored_by_path, &untracked);
        if (untracked) {
            why = "include_untracked";
        } else if (hit && !cbm_ht_get(delta, rows[i].rel_path)) {
            if (!cbm_ht_get(files_by_path, rows[i].rel_path)) {
                why = "includer_not_discovered";
            } else {
                found[found_count++] = (char *)rows[i].rel_path;
            }
        }
    }
    if (!why && found_count > 0) {
        memmove(paths + changed + found_count, paths + changed, (size_t)n_deleted * sizeof(char *));
        memcpy(paths + changed, found, (size_t)found_count * sizeof(char *));
        *n_changed = changed + found_count;
        cbm_log_info("incremental.closure_includers", "includers", itoa_buf(found_count));
    }
    cbm_free(CBM_MEM_CLASS_OTHER, found);
    cbm_ht_free(delta); /* keys borrowed */
    return why;
}

/* Decide whether this manifest delta is closure-repairable, and if so build
 * the plan. Returns 1 with *plan filled, or 0 (decline → FULL) with the
 * reason logged. Every early exit declines; nothing here mutates state. */
/* The file names (last path component) a row's stored facts re-export
 * (`import public`), into `names`; 0, -1 when the row has no facts ("is"),
 * -2 when they cannot be read. */
static int closure_scope_row(CBMArena *a, const cbm_lsp_surface_row_t *row, CBMHashTable *names) {
    cbm_lsp_scope_facts_t facts;
    int rc = cbm_lsp_surface_scope_from_json(a, row ? row->defs_json : NULL, &facts);
    if (rc == 0) {
        return CBM_NOT_FOUND;
    }
    if (rc != SKIP_ONE) {
        return -PAIR_LEN;
    }
    for (int i = 0; i < facts.event_count; i++) {
        const CBMScopeEvent *e = &facts.events[i];
        if (names && e->kind == CBM_SCOPE_INCLUDE && (e->flags & CBM_SCOPE_REEXPORT) &&
            e->index >= 0 && e->index < facts.module_count) {
            const char *slash = strrchr(facts.modules[e->index], '/');
            cbm_ht_set(names, slash ? slash + SKIP_ONE : facts.modules[e->index], (void *)1);
        }
    }
    return 0;
}

/* A row's symbol facts as one text (DEF, ASSIGN, PACKAGE, PARENT, MEMBER and
 * ACCESS events, and INCLUDE events with their module path when the row has a
 * parent: name, full name, flags, in stored order), or NULL when the row has
 * none. A changed member, parent or import changes what an inheriting
 * template in another file may prove. */
static char *closure_symbol_facts(CBMArena *a, const cbm_lsp_surface_row_t *row) {
    cbm_lsp_scope_facts_t facts;
    if (!row || cbm_lsp_surface_scope_from_json(a, row->defs_json, &facts) != SKIP_ONE) {
        return NULL;
    }
    size_t cap = CBM_SZ_256;
    size_t len = 0;
    char *buf = cbm_arena_alloc(a, cap);
    /* the imports decide the names of the file's parents: they count when it
     * has one an import may bind (not a root path such as a case class's
     * implicit `_root_.scala.Product`, not an unknown one); otherwise an import
     * changes the file alone, which re-resolves */
    static const char root[] = "_root_.";
    bool parents = false;
    for (int i = 0; i < facts.event_count && !parents; i++) {
        const CBMScopeEvent *e = &facts.events[i];
        parents = e->kind == CBM_SCOPE_PARENT && e->name &&
                  strncmp(e->name, root, sizeof(root) - SKIP_ONE) != 0;
    }
    for (int i = 0; buf && i < facts.event_count; i++) {
        const CBMScopeEvent *e = &facts.events[i];
        if (e->kind != CBM_SCOPE_DEF && e->kind != CBM_SCOPE_ASSIGN &&
            e->kind != CBM_SCOPE_PACKAGE && e->kind != CBM_SCOPE_PARENT &&
            e->kind != CBM_SCOPE_MEMBER && e->kind != CBM_SCOPE_ACCESS &&
            (e->kind != CBM_SCOPE_INCLUDE || !parents)) {
            continue;
        }
        const char *qual = e->qual;
        if (e->kind == CBM_SCOPE_INCLUDE) {
            qual = e->index >= 0 && e->index < facts.module_count ? facts.modules[e->index] : "";
        }
        size_t need = len + strlen(e->name ? e->name : "") + strlen(qual ? qual : "") + CBM_SZ_32;
        if (need > cap) {
            size_t ncap = need * PAIR_LEN;
            char *nb = cbm_arena_alloc(a, ncap);
            if (!nb) {
                return NULL;
            }
            memcpy(nb, buf, len);
            buf = nb;
            cap = ncap;
        }
        int w = snprintf(buf + len, cap - len, "%d|%d|%s|%s\n", e->kind, e->flags,
                         e->name ? e->name : "", qual ? qual : "");
        /* snprintf returns what it would have written: advance by what it
         * did write, so len stays inside the buffer */
        if (w > 0) {
            len += (size_t)w < cap - len ? (size_t)w : cap - len - SKIP_ONE;
        }
    }
    if (buf) {
        buf[len] = '\0';
    }
    return buf;
}

/* Whether a file may be what some re-export names (by its last path
 * component: never fewer than the path rule would resolve). */
static bool closure_scope_reexported(CBMHashTable *names, const char *rel) {
    const char *slash = strrchr(rel, '/');
    return cbm_ht_get(names, slash ? slash + SKIP_ONE : rel) != NULL;
}

/* The shared layer's scope (site_bind.h) on a repair reads every file of a
 * row language the repair leaves alone from its stored facts: a row without
 * them (an older binary wrote it) or with unreadable ones declines. A file's
 * changed facts reach the files with an edge into it (its includers re-resolve
 * as dependents); when it is re-exported (`import public`) they also reach
 * the re-exporter's includers, which have no edge into it: a surface change
 * (or deletion) of a file some re-export may name declines too. NULL: the
 * repair may go on. */
static const char *closure_scope_decline(const cbm_lsp_surface_row_t *stored, int stored_count,
                                         CBMHashTable *rows_by_path,
                                         const cbm_lsp_surface_row_t *fresh, int fresh_count,
                                         CBMHashTable *files_by_path, char **changed, int n_changed,
                                         int n_deleted) {
    CBMArena a;
    cbm_arena_init(&a);
    const char *why = NULL;
    CBMHashTable *reexported = cbm_ht_create(CBM_SZ_16);
    if (!reexported) {
        cbm_arena_destroy(&a);
        return "alloc";
    }
    for (int i = 0; i < stored_count && !why; i++) {
        const cbm_file_info_t *info = cbm_ht_get(files_by_path, stored[i].rel_path);
        if (!info || !cbm_closure_lang(info->language)) {
            continue;
        }
        int rc = closure_scope_row(&a, &stored[i], reexported);
        why = rc == CBM_NOT_FOUND ? "scope_facts_missing"
              : rc < 0            ? "scope_facts_unreadable"
                                  : NULL;
    }
    for (int i = 0; i < fresh_count && !why; i++) {
        const cbm_file_info_t *info = cbm_ht_get(files_by_path, fresh[i].rel_path);
        if (!info || !cbm_closure_lang(info->language)) {
            continue;
        }
        int rc = closure_scope_row(&a, &fresh[i], reexported);
        why = rc < 0 ? "scope_facts_unreadable" : NULL;
    }
    /* A symbol-import row's (Scala's) definitions reach its package mates and
     * the importers of its objects with no edge between the files: a change of
     * them, or a deleted file of such a row, declines (an import added or
     * removed changes the file alone, which re-resolves). The fresh rows by
     * path: one lookup per changed file. */
    CBMHashTable *fresh_rows = cbm_ht_create((uint32_t)fresh_count * PAIR_LEN + CBM_SZ_16);
    if (!fresh_rows) {
        why = why ? why : "alloc";
    }
    for (int j = 0; fresh_rows && j < fresh_count; j++) {
        cbm_ht_set(fresh_rows, fresh[j].rel_path, (void *)&fresh[j]);
    }
    for (int i = 0; i < n_changed + n_deleted && !why; i++) {
        const cbm_lsp_surface_row_t *old_row = cbm_ht_get(rows_by_path, changed[i]);
        if (i >= n_changed) {
            /* deleted: no longer discovered, its language the one its name is
             * configured to (built-in extensions and the user's mappings) */
            const char *slash = strrchr(changed[i], '/');
            const cbm_closure_lang_t *gone =
                cbm_closure_lang(cbm_language_for_filename(slash ? slash + SKIP_ONE : changed[i]));
            if (gone && gone->symbol_imports && old_row) {
                /* what it defined goes; facts that cannot be read are no
                 * fewer names: unknown declines as a row without them does */
                int rc = closure_scope_row(&a, old_row, NULL);
                why = rc == CBM_NOT_FOUND ? "scope_facts_missing"
                      : rc < 0            ? "scope_facts_unreadable"
                                          : "scope_symbols_changed";
            }
            continue;
        }
        const cbm_file_info_t *info = cbm_ht_get(files_by_path, changed[i]);
        const cbm_closure_lang_t *row = info ? cbm_closure_lang(info->language) : NULL;
        if (!row || !row->symbol_imports) {
            continue;
        }
        const cbm_lsp_surface_row_t *new_row = cbm_ht_get(fresh_rows, changed[i]);
        char *old_facts = closure_symbol_facts(&a, old_row);
        char *new_facts = closure_symbol_facts(&a, new_row);
        if (!old_facts || !new_facts || strcmp(old_facts, new_facts) != 0) {
            why = "scope_symbols_changed";
        }
    }
    bool changed_scope = false;
    bool any = cbm_ht_count(reexported) > 0;
    for (int i = 0; i < n_changed + n_deleted && !why && any && !changed_scope; i++) {
        if (!closure_scope_reexported(reexported, changed[i])) {
            continue;
        }
        const cbm_lsp_surface_row_t *old_row = cbm_ht_get(rows_by_path, changed[i]);
        if (i >= n_changed) {
            /* a deleted file whose row holds facts is of a row language */
            changed_scope = old_row && closure_scope_row(&a, old_row, NULL) != CBM_NOT_FOUND;
            continue;
        }
        const cbm_file_info_t *info = cbm_ht_get(files_by_path, changed[i]);
        if (!info || !cbm_closure_lang(info->language)) {
            continue;
        }
        const cbm_lsp_surface_row_t *new_row = NULL;
        for (int j = 0; j < fresh_count; j++) {
            if (strcmp(fresh[j].rel_path, changed[i]) == 0) {
                new_row = &fresh[j];
                break;
            }
        }
        changed_scope = old_row && (!new_row || !old_row->surface_sha || !new_row->surface_sha ||
                                    strcmp(old_row->surface_sha, new_row->surface_sha) != 0);
    }
    if (!why && changed_scope) {
        why = "scope_reexport_changed";
    }
    if (fresh_rows) {
        cbm_ht_free(fresh_rows); /* keys borrowed from the rows */
    }
    cbm_ht_free(reexported); /* keys borrowed from the arena */
    cbm_arena_destroy(&a);
    return why;
}

/* Whether the C++ file of `row` defines an `ns::g` that reads as a method of a
 * class `ns` while some file opens a namespace of that path (`opened`): what it
 * includes decides its label. */
static bool closure_defines_cpp_candidate(CBMArena *a, const char *project,
                                          const cbm_lsp_surface_row_t *row,
                                          const CBMHashTable *opened) {
    CBMLSPDef *defs = NULL;
    int count = cbm_lsp_surface_defs_from_json(a, row->defs_json, &defs);
    const char *scope = cbm_fqn_symbol_scope(a, project, row->rel_path);
    char path[CBM_SZ_1K];
    for (int i = 0; i < count; i++) {
        if (defs[i].label && strcmp(defs[i].label, "Method") == 0 &&
            cbm_pipeline_cpp_owner_path(scope, defs[i].qualified_name, defs[i].short_name, path,
                                        sizeof(path)) &&
            cbm_ht_has(opened, path)) {
            return true;
        }
    }
    return false;
}

/* Add the namespaces a row's file opens to `opened`. */
static bool closure_add_opened(CBMArena *a, CBMHashTable *opened, const char *defs_json) {
    for (const char *at = cbm_lsp_surface_cpp_namespaces(defs_json); at && *at && *at != '"';) {
        size_t len = strcspn(at, " \"");
        char *path = cbm_arena_strndup(a, at, len);
        if (!path) {
            return false;
        }
        cbm_ht_set(opened, path, path);
        at += len + (at[len] == ' ' ? SKIP_ONE : 0);
    }
    return true;
}

/* Add `path` to the closure. False when it is not in the current discovery. */
static bool closure_add_discovered(CBMHashTable *closure_set, const CBMHashTable *files_by_path,
                                   const char *path) {
    const cbm_file_info_t *info = cbm_ht_get(files_by_path, path);
    if (info && !cbm_ht_get(closure_set, info->rel_path)) {
        cbm_ht_set(closure_set, info->rel_path, (void *)info->rel_path);
    }
    return info != NULL;
}

/* C++: whether `void ns::g() {}` is a Function or a Method depends on the
 * namespaces the files it includes open, directly or through others
 * (cbm_pipeline_label_cpp_namespace_functions, #3474). So when a changed file
 * opens other namespaces or includes other files, or is deleted, every file
 * that includes it by the stored IMPORTS edges joins `closure_set`. Those edges
 * follow the include path; closure_add_includers sees only the includes the
 * preprocessor resolved. A file whose definitions may change their label brings
 * the files with edges into it along, as a changed surface does.
 * shortcut: a function that becomes a Method again may gain a call by name
 * (`ns.g()` on an object named like the namespace) from a file that includes
 * neither; no stored fact names that file, so the edge waits for its next
 * update. Needs the called names of every file in the store. `changed`
 * holds the changed files, then the deleted ones; `fresh` the changed files' new
 * rows. Leaves the include edges in `plan` for the repair. Returns a decline
 * reason, also when the includers are more than CLOSURE_CPP_INCLUDERS_PERCENT
 * of the files, or NULL. */
static const char *closure_add_cpp_includers(cbm_store_t *store, const char *project,
                                             closure_plan_t *plan, const CBMHashTable *rows_by_path,
                                             const cbm_lsp_surface_row_t *fresh, int fresh_count,
                                             const CBMHashTable *files_by_path,
                                             char *const *changed, int n_changed, int n_deleted,
                                             CBMHashTable *closure_set) {
    CBMArena a;
    cbm_arena_init_lazy(&a, CBM_SZ_4K);
    CBMHashTable *opened = cbm_ht_create(CBM_SZ_64);
    CBMHashTable *fresh_rows = cbm_ht_create((uint32_t)fresh_count * PAIR_LEN + CBM_SZ_16);
    CBMHashTable *includers = NULL; /* file -> 1 + the index of the last edge into it */
    CBMHashTable *seen = NULL;
    char **callers = NULL;
    int caller_count = 0;
    const char *why = NULL;
    bool ok = opened && fresh_rows;
    for (int i = 0; ok && i < plan->stored_count; i++) {
        ok = closure_add_opened(&a, opened, plan->stored_rows[i].defs_json);
    }
    for (int i = 0; ok && i < fresh_count; i++) {
        cbm_ht_set(fresh_rows, fresh[i].rel_path, (void *)&fresh[i]);
        ok = closure_add_opened(&a, opened, fresh[i].defs_json);
    }
    if (!ok || cbm_ht_count(opened) == 0) {
        why = ok ? NULL : "alloc";
        goto done;
    }
    cbm_arena_init_lazy(&plan->include_arena, CBM_SZ_4K);
    if (cbm_delta_cpp_includes(store, project, &plan->include_arena, &plan->includes,
                               &plan->include_count) != 0) {
        why = "cpp_includes_read_failed";
        goto done;
    }

    size_t edges = (size_t)plan->include_count;
    size_t files = edges + (size_t)(n_changed + n_deleted); /* at most: edge sources, changed */
    includers = cbm_ht_create((uint32_t)edges * PAIR_LEN + CBM_SZ_64);
    seen = cbm_ht_create(CBM_SZ_64);
    int *next = cbm_arena_alloc(&a, (edges + SKIP_ONE) * sizeof(*next));
    const char **queue = cbm_arena_alloc(&a, (files + SKIP_ONE) * sizeof(*queue));
    if (!includers || !seen || !next || !queue) {
        why = "alloc";
        goto done;
    }
    for (int i = 0; i < plan->include_count; i++) {
        next[i] = (int)(intptr_t)cbm_ht_get(includers, plan->includes[i].to);
        cbm_ht_set(includers, plan->includes[i].to, (void *)(intptr_t)(i + SKIP_ONE));
    }
    int count = 0;
    for (int i = 0; i < n_changed + n_deleted; i++) {
        const cbm_lsp_surface_row_t *old_row = cbm_ht_get(rows_by_path, changed[i]);
        const cbm_lsp_surface_row_t *new_row = cbm_ht_get(fresh_rows, changed[i]);
        CBMLanguage lang = cbm_language_for_filename(changed[i]);
        if ((lang != CBM_LANG_CPP && lang != CBM_LANG_CUDA) || cbm_ht_has(seen, changed[i])) {
            continue;
        }
        if (!old_row || !new_row || /* new_row: none for a deleted file */
            cbm_lsp_surface_key_changed(old_row->defs_json, new_row->defs_json, "cns") != 0 ||
            cbm_lsp_surface_key_changed(old_row->defs_json, new_row->defs_json, "inc") != 0) {
            cbm_ht_set(seen, changed[i], changed[i]);
            queue[count++] = changed[i];
        }
    }
    int seeds = count;
    for (int head = 0; head < count; head++) {
        for (int e = (int)(intptr_t)cbm_ht_get(includers, queue[head]); e; e = next[e - SKIP_ONE]) {
            const char *from = plan->includes[e - SKIP_ONE].from;
            if (!cbm_ht_has(seen, from)) {
                cbm_ht_set(seen, from, (void *)from);
                queue[count++] = from;
            }
        }
    }
    int pulled = count - seeds;
    if (pulled > CLOSURE_BUDGET_FLOOR_FILES &&
        pulled * 100 > plan->stored_count * CLOSURE_CPP_INCLUDERS_PERCENT) {
        why = "cpp_includers_over_budget";
    }
    for (int i = seeds; i < count && !why; i++) {
        why = closure_add_discovered(closure_set, files_by_path, queue[i])
                  ? NULL
                  : "dependent_not_discovered";
    }
    int relabelled = 0; /* kept at the front of `queue` */
    for (int i = 0; i < count && !why; i++) {
        const cbm_lsp_surface_row_t *row = cbm_ht_get(rows_by_path, queue[i]);
        if (row && closure_defines_cpp_candidate(&a, project, row, opened)) {
            queue[relabelled++] = queue[i];
        }
    }
    if (!why && relabelled > 0 &&
        cbm_store_get_dependent_files(store, project, queue, relabelled, true, &callers,
                                      &caller_count) != CBM_STORE_OK) {
        why = "dependent_query_failed";
    }
    for (int i = 0; i < caller_count && !why; i++) {
        why = closure_add_discovered(closure_set, files_by_path, callers[i])
                  ? NULL
                  : "dependent_not_discovered";
    }
    if (!why && count > 0) {
        cbm_log_info("incremental.closure_cpp_includers", "includers", itoa_buf(pulled),
                     "relabelled", itoa_buf(relabelled), "callers", itoa_buf(caller_count));
    }

done:
    cbm_store_free_dependent_files(callers, caller_count);
    cbm_ht_free(opened);
    cbm_ht_free(fresh_rows);
    cbm_ht_free(includers);
    cbm_ht_free(seen);
    cbm_arena_destroy(&a);
    return why;
}

static int closure_try_plan(cbm_pipeline_t *p, cbm_store_t *store, const char *project,
                            cbm_file_info_t *files, int file_count, const cbm_file_hash_t *stored,
                            int stored_count, const cbm_file_hash_t *fresh, int fresh_count,
                            closure_plan_t *plan) {
    memset(plan, 0, sizeof(*plan));
    struct timespec t;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    const char *decline = NULL;

    /* Index the fresh manifest and discovery list by rel_path. */
    CBMHashTable *fresh_by_path = cbm_ht_create((size_t)fresh_count * PAIR_LEN + CBM_SZ_64);
    CBMHashTable *files_by_path = cbm_ht_create((size_t)file_count * PAIR_LEN + CBM_SZ_64);
    CBMHashTable *stored_by_path = cbm_ht_create((size_t)stored_count * PAIR_LEN + CBM_SZ_64);
    CBMHashTable *closure_set = cbm_ht_create(CBM_SZ_64);
    char **changed_paths = NULL;
    char **dependents = NULL;
    int dependent_count = 0;
    /* body-edited files (surface unchanged) and the documents bound to their
     * lines, which re-resolve with them */
    const char **body_targets = NULL;
    int body_target_count = 0;
    char **line_docs = NULL;
    int line_doc_count = 0;
    cbm_lsp_surface_row_t *probe_rows = NULL;
    int probe_count = 0;
    cbm_file_info_t *probe_files = NULL;
    cbm_path_alias_collection_t *plan_aliases = NULL;
    int n_changed = 0;
    int n_deleted = 0;
    int n_row_dependents = 0;
    /* names a changed or deleted file no longer declares (doc-link rows) */
    CBMHashTable *removed_names = cbm_ht_create(CBM_SZ_64);
    CBMHashTable *index_importers = cbm_ht_create(CBM_SZ_64); /* keys: stored rows' paths */
    CBMHashTable *row_deps = cbm_ht_create(CBM_SZ_64);
    if (!fresh_by_path || !files_by_path || !stored_by_path || !closure_set || !removed_names ||
        !row_deps) {
        decline = "alloc";
        goto done;
    }
    for (int i = 0; i < file_count; i++) {
        cbm_ht_set(files_by_path, files[i].rel_path, &files[i]);
    }
    for (int i = 0; i < fresh_count; i++) {
        cbm_ht_set(fresh_by_path, fresh[i].rel_path, (void *)&fresh[i]);
    }
    for (int i = 0; i < stored_count; i++) {
        cbm_ht_set(stored_by_path, stored[i].rel_path, (void *)&stored[i]);
    }

    /* Delta classification straight from the semantic manifests (content
     * hashes, not mtimes). Virtual entries are config/lockfile digests —
     * their effect on resolution is not file-local, so any delta there
     * declines. New files decline: yesterday's graph cannot know who would
     * reference a file that did not exist. */
    changed_paths = (char **)calloc((size_t)fresh_count + (size_t)stored_count, sizeof(char *));
    if (!changed_paths) {
        decline = "alloc";
        goto done;
    }
    char **excluded_dirs = NULL;
    int excluded_count = 0;
    cbm_pipeline_get_excluded(p, &excluded_dirs, &excluded_count);
    plan_aliases =
        cbm_load_path_aliases_excluded(cbm_pipeline_repo_path(p), excluded_dirs, excluded_count);
    bool governed_seeded = false;
    for (int i = 0; i < fresh_count; i++) {
        const cbm_file_hash_t *old_row = cbm_ht_get(stored_by_path, fresh[i].rel_path);
        bool synthetic = semantic_manifest_is_virtual_path(fresh[i].rel_path);
        bool discovered = cbm_ht_get(files_by_path, fresh[i].rel_path) != NULL;
        bool delta = !old_row || strcmp(old_row->sha256, fresh[i].sha256) != 0;
        if (!delta) {
            continue;
        }
        if (synthetic) {
            decline = "semantic_input_changed";
            goto done;
        }
        if (discovered) {
            if (!old_row) {
                decline = "new_file";
                goto done;
            }
            if (cbm_include_path_root_file(fresh[i].rel_path)) {
                /* a pubspec.yaml or pubspec_overrides.yaml: what it declares
                 * decides which file a `package:` import of an unchanged Dart
                 * file names (include_path.h) */
                decline = "include_root_changed";
                goto done;
            }
            changed_paths[n_changed++] = (char *)fresh[i].rel_path;
            /* A sibling tsconfig a solution config references is also a
             * discovered file; the sources it governs still re-resolve. */
            closure_seed_alias_config(plan_aliases, closure_set, files, file_count,
                                      fresh[i].rel_path, &governed_seeded);
            continue;
        }
        if (closure_is_alias_config(plan_aliases, fresh[i].rel_path)) {
            /* Config content (or a new config) re-routes resolution for the
             * files it governs; their surfaces are untouched, so they join
             * the closure directly and propagate nowhere. */
            closure_seed_governed(closure_set, files, file_count, fresh[i].rel_path);
            governed_seeded = true;
            continue;
        }
        decline = "control_file_changed";
        goto done;
    }
    for (int i = 0; i < stored_count; i++) {
        if (!cbm_ht_get(fresh_by_path, stored[i].rel_path)) {
            if (!cbm_ht_get(files_by_path, stored[i].rel_path) &&
                closure_is_alias_config(plan_aliases, stored[i].rel_path)) {
                /* Removed alias config: its governed files resolve without
                 * it now; the config's own manifest row simply disappears. */
                closure_seed_governed(closure_set, files, file_count, stored[i].rel_path);
                governed_seeded = true;
                continue;
            }
            /* Gone from the manifest: deleted or newly ignored. Its nodes
             * will be purged; files with edges into it must re-resolve. */
            changed_paths[n_changed + n_deleted] = (char *)stored[i].rel_path;
            n_deleted++;
        }
    }
    if (n_changed == 0 && n_deleted == 0 && !governed_seeded) {
        decline = "no_file_delta";
        goto done;
    }
    /* A doc-link scope input scopes files other than itself and has no scope
     * blob the surface comparison below could judge. */
    for (int i = 0; i < n_changed + n_deleted; i++) {
        if (cbm_doclinks_is_scope_input(changed_paths[i])) {
            decline = "doc_scope_input_changed";
            goto done;
        }
    }
    decline = closure_k8s_decline(store, project, cbm_pipeline_repo_path(p), changed_paths,
                                  n_changed, n_deleted);
    if (decline) {
        goto done;
    }
    decline = closure_docker_context_decline(files, file_count, files_by_path,
                                             changed_paths + n_changed, n_deleted);
    if (decline) {
        goto done;
    }
    decline = closure_local_action_decline(files_by_path, changed_paths + n_changed, n_deleted);
    if (decline) {
        goto done;
    }
    decline = closure_terraform_decline(changed_paths, n_changed + n_deleted);
    if (decline) {
        goto done;
    }
    decline = closure_ansible_decline(store, project, cbm_pipeline_repo_path(p), changed_paths,
                                      n_changed, n_deleted);
    if (decline) {
        goto done;
    }
    decline =
        closure_stem_mark_decline(project, files, file_count, changed_paths + n_changed, n_deleted);
    if (decline) {
        goto done;
    }
    decline = closure_envjoin_decline(store, project, changed_paths, n_changed, n_deleted);
    if (decline) {
        goto done;
    }

    /* Load the previous generation's surfaces and probe the changed files'
     * fresh ones. Missing rows fail closed. */
    if (cbm_store_get_lsp_surfaces(store, project, &plan->stored_rows, &plan->stored_count) !=
            CBM_STORE_OK ||
        plan->stored_count == 0) {
        decline = "no_surface_rows";
        goto done;
    }
    /* The previous doc_link_unresolved rows: carried forward by the repair.
     * A generation without them, or one whose doc-link layer failed, cannot
     * be repaired file by file. */
    {
        bool doc_present = false;
        if (cbm_store_doc_links_get(store, project, &plan->doc_rows, &plan->doc_row_count,
                                    &doc_present) != CBM_STORE_OK) {
            decline = "doc_links_read_failed";
            goto done;
        }
        if (!doc_present) {
            decline = "doc_links_missing";
            goto done;
        }
        for (int i = 0; i < plan->doc_row_count; i++) {
            if (!plan->doc_rows[i].rel_path || !plan->doc_rows[i].rel_path[0]) {
                decline = "doc_links_error";
                goto done;
            }
        }
    }
    CBMHashTable *rows_by_path = cbm_ht_create((size_t)plan->stored_count * PAIR_LEN);
    if (!rows_by_path) {
        decline = "alloc";
        goto done;
    }
    for (int i = 0; i < plan->stored_count; i++) {
        cbm_ht_set(rows_by_path, plan->stored_rows[i].rel_path, &plan->stored_rows[i]);
    }
    decline = closure_add_includers(plan->stored_rows, plan->stored_count, stored_by_path,
                                    files_by_path, changed_paths, &n_changed, n_deleted);
    if (decline) {
        cbm_ht_free(rows_by_path);
        goto done;
    }

    probe_files =
        (cbm_file_info_t *)calloc((size_t)(n_changed ? n_changed : 1), sizeof(cbm_file_info_t));
    if (!probe_files) {
        cbm_ht_free(rows_by_path);
        decline = "alloc";
        goto done;
    }
    for (int i = 0; i < n_changed; i++) {
        cbm_file_info_t *info = cbm_ht_get(files_by_path, changed_paths[i]);
        if (!info) {
            cbm_ht_free(rows_by_path);
            decline = "changed_not_discovered";
            goto done;
        }
        probe_files[i] = *info;
    }
    int probe_rc = n_changed > 0 ? closure_probe_surfaces(p, project, probe_files, n_changed,
                                                          files_by_path, &probe_rows, &probe_count)
                                 : 0;
    if (probe_rc != 0) {
        cbm_ht_free(rows_by_path);
        if (probe_rc == CBM_PIPELINE_ABORT_PRESERVE_DB) {
            plan->fatal_rc = probe_rc;
        }
        decline = "probe_failed";
        goto done;
    }
    decline =
        closure_scope_decline(plan->stored_rows, plan->stored_count, rows_by_path, probe_rows,
                              probe_count, files_by_path, changed_paths, n_changed, n_deleted);
    if (!decline) {
        decline = closure_add_cpp_includers(store, project, plan, rows_by_path, probe_rows,
                                            probe_count, files_by_path, changed_paths, n_changed,
                                            n_deleted, closure_set);
    }
    if (decline) {
        cbm_ht_free(rows_by_path);
        goto done;
    }

    /* Validate Python namespace metadata before any hash cutoff or dependent
     * query. Python changes require a full rebuild; other surface changes and
     * deletions seed the dependent query. */
    int n_surface_changed = 0;
    /* dep_targets, then the body-edited files (body_targets), then the stored
     * and fresh rows of every surface-changed or deleted file for the
     * declared-type identity gate (identity_old / identity_new; fresh NULL
     * for a deleted file), in the same block */
    int identity_cap = n_changed + n_deleted + 1;
    const char **dep_targets = (const char **)calloc(
        (size_t)(n_changed + n_deleted + n_changed + 2 * identity_cap), sizeof(char *));
    if (!dep_targets) {
        cbm_ht_free(rows_by_path);
        decline = "alloc";
        goto done;
    }
    body_targets = dep_targets + n_changed + n_deleted;
    int dep_target_count = 0;
    const char **identity_old = body_targets + n_changed;
    const char **identity_new = identity_old + identity_cap;
    int identity_count = 0;
    /* The first file that declines the closure stops both loops; the one exit
     * below releases dep_targets and the row index for every reason. */
    const char *why = NULL;
    for (int i = 0; i < n_changed && !why; i++) {
        const cbm_lsp_surface_row_t *stored_row = cbm_ht_get(rows_by_path, changed_paths[i]);
        const cbm_lsp_surface_row_t *fresh_row = NULL;
        for (int j = 0; j < probe_count; j++) {
            if (strcmp(probe_rows[j].rel_path, changed_paths[i]) == 0) {
                fresh_row = &probe_rows[j];
                break;
            }
        }
        if (!stored_row || !fresh_row) {
            why = "missing_surface_row";
            break;
        }
        /* Same declarations: a body or a comment. A Python file's namespace
         * facts are part of the row the comparison holds equal, its bases and
         * field types resolved by the project are not: read alone, its row
         * differs from the stored one, and only an edit that changes what it
         * declares counts as a namespace change. */
        bool same_declarations =
            strcmp(stored_row->surface_sha, fresh_row->surface_sha) == 0 ||
            cbm_lsp_surface_same_declarations(stored_row->defs_json, fresh_row->defs_json);
        why = closure_python_namespace_decline(stored_row->defs_json, fresh_row->defs_json,
                                               same_declarations);
        if (why) {
            break;
        }
        if (same_declarations) {
            /* body edit: the file re-resolves, and of the others only the
             * documents bound to its lines (below) */
            body_targets[body_target_count++] = changed_paths[i];
            continue;
        }
        bool added = false;
        if (surface_added_names(stored_row->defs_json, fresh_row->defs_json, &added) != 0 ||
            added) {
            why = "added_definition_names";
        } else if (cbm_lsp_surface_key_changed(stored_row->defs_json, fresh_row->defs_json,
                                               "shared") != 0) {
            /* A call that was refused has no edge that leads to its file. */
            why = "shared_members_changed";
        } else if (!doc_scope_repairable(stored_row->defs_json, fresh_row->defs_json,
                                         removed_names)) {
            why = "doc_scope_changed";
        } else if (cbm_lsp_surface_key_changed(stored_row->defs_json, fresh_row->defs_json,
                                               "pkg") != 0) {
            why = "package_changed";
        } else if ((why = closure_index_importers(store, project, stored_row, rows_by_path,
                                                  index_importers)) != NULL) {
            break;
        } else if (closure_vb_types_decline(changed_paths[i], stored_row->defs_json,
                                            fresh_row->defs_json)) {
            why = "vb_declared_type_changed";
        } else if (closure_csharp_types_decline(changed_paths[i], stored_row->defs_json,
                                                fresh_row->defs_json)) {
            why = "csharp_types_changed";
        } else if (cbm_lsp_surface_key_changed(stored_row->defs_json, fresh_row->defs_json,
                                               "grpc") != 0) {
            /* A gRPC call's edge ends at a Route, not in the client's file, so
             * the callers whose Route key follows it are not its dependents. Nor
             * are the methods of a server, in another file than its struct. */
            why = "grpc_service_changed";
        } else if ((why = cbm_lsp_surface_go_interface_decline(
                        stored_row->defs_json, fresh_row->defs_json, plan->stored_rows,
                        plan->stored_count)) == NULL &&
                   (why = cbm_lsp_surface_go_handler_field_decline(
                        stored_row->defs_json, fresh_row->defs_json, plan->stored_rows,
                        plan->stored_count)) == NULL) {
            n_surface_changed++;
            dep_targets[dep_target_count++] = changed_paths[i];
            identity_old[identity_count] = stored_row->defs_json;
            identity_new[identity_count++] = fresh_row->defs_json;
        }
    }
    bool gone_scope_changed = false; /* a deleted file takes its declarations along */
    for (int i = 0; i < n_deleted && !why; i++) {
        const cbm_lsp_surface_row_t *gone = cbm_ht_get(rows_by_path, changed_paths[n_changed + i]);
        why = closure_python_namespace_decline(gone ? gone->defs_json : NULL, NULL, false);
        if (why) {
            break;
        }
        if (gone && cbm_lsp_surface_key_changed(gone->defs_json, "{}", "shared") != 0) {
            why = "shared_members_changed";
            break;
        }
        dep_targets[dep_target_count++] = changed_paths[n_changed + i];
        if (gone && !doc_scope_repairable(gone->defs_json, NULL, removed_names)) {
            gone_scope_changed = true;
        }
        if (gone) {
            identity_old[identity_count] = gone->defs_json;
            identity_new[identity_count++] = NULL;
        }
    }
    cbm_ht_free(rows_by_path);
    /* Declared-type identities (type_scope.h) are not file content: a repair
     * keeps them only while the project's type definitions they depend on
     * stay as they were. */
    if (!why && identity_count > 0) {
        why = cbm_lsp_surface_identity_decline(identity_old, identity_new, identity_count,
                                               plan->stored_rows, plan->stored_count, NULL);
    }
    if (!why && identity_count > 0) {
        why = cbm_lsp_surface_php_property_decline(identity_old, identity_new, identity_count);
    }

    /* A body edit keeps a file's names but moves its lines: a document that
     * bound a reference by lines (`file#L3-L9`, :lines:) would keep a stale
     * target, so the documents with edges into a body-edited file re-resolve
     * too (added to the closure below). No document registers a route. */
    bool dep_failed =
        !why &&
        ((dep_target_count > 0 &&
          cbm_store_get_dependent_files(store, project, dep_targets, dep_target_count, true,
                                        &dependents, &dependent_count) != CBM_STORE_OK) ||
         (body_target_count > 0 &&
          cbm_store_get_dependent_files(store, project, body_targets, body_target_count, false,
                                        &line_docs, &line_doc_count) != CBM_STORE_OK));
    free(dep_targets); /* body_targets and the identity rows with it */
    body_targets = NULL;
    if (why) {
        decline = why;
        goto done;
    }
    if (dep_failed) {
        decline = "dependent_query_failed";
        goto done;
    }
    if (gone_scope_changed) {
        decline = "doc_scope_changed";
        goto done;
    }
    decline = closure_ansible_dependent_decline(store, project, dependents, dependent_count);
    if (decline) {
        goto done;
    }

    /* Closure = changed ∪ dependents. Every member must be in the current
     * discovery (a dependent outside it cannot be re-resolved). */
    for (int i = 0; i < n_changed; i++) {
        if (!cbm_ht_get(closure_set, changed_paths[i])) {
            cbm_ht_set(closure_set, changed_paths[i], changed_paths[i]);
        }
    }
    for (int i = 0; i < dependent_count; i++) {
        if (!cbm_ht_get(files_by_path, dependents[i])) {
            decline = "dependent_not_discovered";
            goto done;
        }
        if (!cbm_ht_get(closure_set, dependents[i])) {
            cbm_ht_set(closure_set, dependents[i], dependents[i]);
        }
    }
    decline =
        closure_add_variant_partners(store, project, closure_set, files_by_path, changed_paths,
                                     n_changed + n_deleted, n_changed, dependents, dependent_count);
    if (decline) {
        goto done;
    }
    {
        row_dep_walk_t walk = {.closure = closure_set, .files = files_by_path, .added = 0};
        cbm_ht_foreach(index_importers, row_dep_visitor, &walk);
        if (walk.added > 0) {
            cbm_log_info("incremental.index_importers", "files", itoa_buf(walk.added));
        }
    }
    /* the documents bound to a body-edited file's lines; code files stay out:
     * their references bind names, which a body edit keeps */
    for (int i = 0; i < line_doc_count; i++) {
        const cbm_file_info_t *info = cbm_ht_get(files_by_path, line_docs[i]);
        if (info && cbm_doclinks_binds_lines(info->language) &&
            !cbm_ht_get(closure_set, line_docs[i])) {
            cbm_ht_set(closure_set, line_docs[i], line_docs[i]);
            n_row_dependents++;
        }
    }
    /* Files whose unresolved doc-link references name something a changed or
     * deleted file no longer declares re-resolve too, and so do the files
     * whose unresolved `path::member` rows name a changed or deleted file. */
    doc_row_name_dependents(plan->doc_rows, plan->doc_row_count, removed_names, row_deps);
    doc_row_member_dependents(plan->doc_rows, plan->doc_row_count, changed_paths,
                              n_changed + n_deleted, row_deps);
    {
        row_dep_walk_t walk = {.closure = closure_set, .files = files_by_path, .added = 0};
        cbm_ht_foreach(row_deps, row_dep_visitor, &walk);
        n_row_dependents = walk.added;
    }
    /* closure_count == 0 is legitimate: a deleted-only delta with no
     * dependents has nothing to re-parse, but the purge itself still needs
     * the executor. */
    int closure_count = (int)cbm_ht_count(closure_set);
    if (closure_count > CLOSURE_BUDGET_FLOOR_FILES &&
        closure_count * 100 > file_count * CLOSURE_BUDGET_PERCENT) {
        decline = "budget_exceeded";
        goto done;
    }

    plan->files = (cbm_file_info_t *)calloc((size_t)(closure_count ? closure_count : 1),
                                            sizeof(cbm_file_info_t));
    if (!plan->files) {
        decline = "alloc";
        goto done;
    }
    plan->count = 0;
    for (int i = 0; i < file_count; i++) {
        if (cbm_ht_get(closure_set, files[i].rel_path)) {
            plan->files[plan->count++] = files[i];
        }
    }
    plan->n_changed = n_changed;
    plan->n_dependents = dependent_count;
    /* Two calls, not one: itoa_buf recycles a four-slot ring, so six
     * conversions in a single call print two corrupted fields (observed:
     * surface_changed reporting the elapsed-ms value at kernel scale). */
    cbm_log_info("incremental.closure_plan", "changed", itoa_buf(n_changed), "surface_changed",
                 itoa_buf(n_surface_changed), "deleted", itoa_buf(n_deleted), "dependents",
                 itoa_buf(dependent_count));
    cbm_log_info("incremental.closure_plan_done", "closure", itoa_buf(plan->count),
                 "doc_link_dependents", itoa_buf(n_row_dependents), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    incr_test_note_plan(plan->count, n_surface_changed, dependent_count, NULL);
#endif

done:
    cbm_path_alias_collection_free(plan_aliases);
    free(probe_files);
    cbm_store_free_lsp_surfaces(probe_rows, probe_count);
    cbm_store_free_dependent_files(dependents, dependent_count);
    cbm_store_free_dependent_files(line_docs, line_doc_count);
    free(changed_paths);
    cbm_ht_free(fresh_by_path);
    cbm_ht_free(files_by_path);
    cbm_ht_free(stored_by_path);
    cbm_ht_free(closure_set);
    cbm_ht_free(row_deps); /* keys borrowed from plan->doc_rows */
    cbm_ht_free(index_importers);
    surface_name_set_free(removed_names);
    if (decline) {
        cbm_log_info("incremental.closure_decline", "reason", decline, "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
        incr_test_note_plan(-1, -1, -1, decline);
#endif
        cbm_store_free_lsp_surfaces(plan->stored_rows, plan->stored_count);
        int fatal_rc = plan->fatal_rc;
        cbm_store_free_doc_links(plan->doc_rows, plan->doc_row_count);
        cbm_arena_destroy(&plan->include_arena);
        memset(plan, 0, sizeof(*plan));
        plan->fatal_rc = fatal_rc;
        return 0;
    }
    return 1;
}

/* ── Stored package clauses ──────────────────────────────────────
 *
 * Both incremental routes hand the passes only the changed files, and the
 * passes build the import maps (namespace map, Scala top-level index) from
 * the files they are handed. The maps therefore knew only the changed files'
 * packages: an import into an unchanged package resolved through the looser
 * symbol fallback, or with the fail-closed Scala resolver not at all, until
 * the next full index. The definitions/registry pass persists each file's
 * clause on its File node (`package` property); read those back for every
 * file that stays, so the passes see the whole project as a full build does.
 * `skip` holds the rel paths whose rows are still present but about to be
 * replaced or removed (legacy route); NULL once the purge already ran. */
static void incr_free_stored_namespaces(cbm_file_namespace_t *ns, int count) {
    for (int i = 0; i < count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, ns[i].rel_path);
        cbm_free(CBM_MEM_CLASS_OTHER, ns[i].namespace_name);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, ns);
}

static int incr_load_stored_namespaces(cbm_store_t *store, const char *project,
                                       const CBMHashTable *skip, cbm_file_namespace_t **out,
                                       int *out_count) {
    *out = NULL;
    *out_count = 0;
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return -1;
    }
    /* LIKE keeps the JSON parse off the File nodes without a clause;
     * json_valid() guards it because json_extract() raises on malformed
     * properties (same shape as the store's FTS body expression). */
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db,
                           "SELECT file_path, json_extract(properties, '$.package') FROM nodes"
                           " WHERE project = ?1 AND label = 'File'"
                           " AND properties LIKE '%\"package\"%' AND json_valid(properties)",
                           CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return -1;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    cbm_file_namespace_t *rows = NULL;
    int count = 0;
    int cap = 0;
    int step_rc;
    while ((step_rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char *rel = (const char *)sqlite3_column_text(stmt, 0);
        const char *ns = (const char *)sqlite3_column_text(stmt, 1);
        if (!rel || !rel[0] || !ns || !ns[0] || (skip && cbm_ht_has(skip, rel))) {
            continue;
        }
        if (count == cap) {
            int new_cap = cap ? cap * 2 : CBM_SZ_64;
            cbm_file_namespace_t *grown = cbm_realloc(
                CBM_MEM_CLASS_OTHER, rows, (size_t)new_cap * sizeof(cbm_file_namespace_t));
            if (!grown) {
                step_rc = SQLITE_NOMEM;
                break;
            }
            rows = grown;
            cap = new_cap;
        }
        rows[count].rel_path = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rel);
        rows[count].namespace_name = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, ns);
        if (!rows[count].rel_path || !rows[count].namespace_name) {
            cbm_free(CBM_MEM_CLASS_OTHER, rows[count].rel_path);
            cbm_free(CBM_MEM_CLASS_OTHER, rows[count].namespace_name);
            step_rc = SQLITE_NOMEM;
            break;
        }
        count++;
    }
    sqlite3_finalize(stmt);
    if (step_rc != SQLITE_DONE) {
        incr_free_stored_namespaces(rows, count);
        return -1;
    }
    *out = rows;
    *out_count = count;
    return 0;
}

static bool incremental_metadata_current(int meta_rc, const cbm_coverage_meta_t *meta,
                                         const char *mode_name) {
    return meta_rc == CBM_STORE_OK && meta->coverage_version == CBM_SEMANTIC_INDEX_VERSION &&
           meta->unresolved_calls_complete && meta->hash_records_complete && meta->index_mode &&
           strcmp(meta->index_mode, mode_name) == 0;
}

static bool incremental_retained_capture_complete(cbm_store_t *store, const char *project) {
    cbm_coverage_meta_t meta = {0};
    bool complete = cbm_store_coverage_meta_get(store, project, &meta) == CBM_STORE_OK &&
                    meta.coverage_version >= CBM_UNRESOLVED_CALL_COVERAGE_VERSION &&
                    meta.unresolved_calls_complete;
    cbm_store_coverage_meta_clear(&meta);
    return complete;
}

static bool incremental_coverage_rows_available(int count, const cbm_coverage_row_t *rows) {
    return count == 0 || rows != NULL;
}

static bool incremental_capture_complete(bool rows_available, bool run_complete,
                                         bool retained_complete) {
    return rows_available && run_complete && retained_complete;
}

/* ── Delta-repair orchestration (closure route) ──────────────────
 *
 * The closure route's executor: clone the live generation, repair the
 * closure against proxy nodes carrying real database ids, patch the clone
 * transactionally, publish through the shared staged tail. No full graph
 * load, no full dump. EVERY failure discards the stage and returns
 * CBM_PIPELINE_FORCE_FULL_REINDEX: the live database is never touched, so
 * a full rebuild always self-heals whatever the delta could not do.
 *
 * Takes ownership of changed_files/deleted/mode_skipped/old_cov/plan and
 * closes `store` (the routing read connection). */
static int run_closure_delta(cbm_pipeline_t *p, const char *db_path, const char *project,
                             const cbm_file_hash_t *baseline_manifest, int baseline_count,
                             closure_plan_t *plan, cbm_file_info_t *changed_files, int ci,
                             char **deleted, int deleted_count, cbm_file_hash_t *mode_skipped,
                             int mode_skipped_count, cbm_coverage_row_t *old_cov, int old_cov_count,
                             bool retained_unresolved_complete, cbm_store_t *route_store,
                             const cbm_file_info_t *files, int file_count, struct timespec t0) {
    struct timespec t;
    cbm_store_close(route_store);

    int result = CBM_PIPELINE_FORCE_FULL_REINDEX;
    char *stage = NULL;
    cbm_store_t *staging = NULL;
    cbm_delta_saved_edge_t *snapshot = NULL;
    int snapshot_count = 0;
    cbm_delta_related_t *related = NULL;
    int related_count = 0;
    cbm_delta_handlers_t handlers = {0};
    cbm_gbuf_t *gbuf = NULL;
    cbm_registry_t *registry = NULL;
    cbm_path_alias_collection_t *path_aliases = NULL;
    cbm_include_universe_t *include_universe = NULL;
    cbm_python_packages_t *python_packages = NULL;
    CBMHashTable *indexed_files = NULL;
    CBMHashTable *stale_surface_set = NULL;
    closure_resolve_t cr = {0};
    bool cr_arena_live = false;
    const char **purge_paths = NULL;
    cbm_file_hash_t *manifest = NULL;
    int manifest_count = 0;
    cbm_coverage_row_t *cov = NULL;
    int cov_n = 0;
    /* The repair re-extracts files: their Module QNs follow the stem
     * collisions of the whole discovered set, as in a full run. */
    cbm_stem_marks_t stem_marks;
    cbm_stem_marks_init(&stem_marks, project, files, file_count);
    /* The env join's inputs in the files the repair leaves alone. */
    cbm_envjoin_base_t envjoin_base = {0};
    cbm_arena_init_lazy(&envjoin_base.arena, CBM_SZ_4K);
    cbm_doclink_scope_t *doc_base = NULL;
    int doc_base_count = 0;
    cbm_doc_link_row_t *doc_fresh = NULL;
    int doc_fresh_count = 0;
    cbm_doc_link_row_t *doc_rows = NULL;
    int doc_row_count = 0;
    bool doc_failed = false;
    CBMArena decl_arena; /* the files that declared image builds before */
    cbm_arena_init_lazy(&decl_arena, CBM_SZ_4K);
    const char **decl_files = NULL;
    int decl_count = 0;
    cbm_delta_standin_src_t standin_src = {0};

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_delta_stage_clone(db_path, &stage) != 0) {
        goto out;
    }
    cbm_log_info("delta.clone", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    staging = cbm_store_open_path(stage);
    if (!staging) {
        goto out;
    }
    cbm_log_info("delta.staging_open", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    /* before the purge drops any of their edges */
    decl_count = cbm_delta_build_decl_files(staging, project, &decl_arena, &decl_files);
    decl_count = decl_count > 0 ? decl_count : 0;
    const char **hub_images = NULL;
    int hub_count = cbm_delta_image_components(staging, project, &decl_arena, &hub_images);
    if (hub_count < 0) {
        goto out;
    }

    /* Purge set = closure files + deleted files. */
    int purge_count = ci + deleted_count;
    purge_paths = (const char **)calloc((size_t)(purge_count ? purge_count : 1), sizeof(char *));
    if (!purge_paths) {
        goto out;
    }
    for (int i = 0; i < ci; i++) {
        purge_paths[i] = changed_files[i].rel_path;
    }
    for (int i = 0; i < deleted_count; i++) {
        purge_paths[ci + i] = deleted[i];
    }
    cbm_log_info("delta.purge.start", "files", itoa_buf(ci), "deleted", itoa_buf(deleted_count));
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_delta_unlink_handlers(staging, project, purge_paths, purge_count, &handlers) != 0 ||
        cbm_delta_release_routes(staging, project, purge_paths, purge_count) != 0 ||
        cbm_delta_snapshot_inbound(staging, project, purge_paths, purge_count, &snapshot,
                                   &snapshot_count) != 0) {
        goto out;
    }
    related_count = cbm_delta_related_snapshot(staging, project, purge_paths, purge_count,
                                               &decl_arena, &related);
    if (related_count < 0) {
        goto out;
    }
    if (cbm_delta_purge(staging, project, purge_paths, purge_count) != 0) {
        goto out;
    }
    cbm_log_info("delta.snapshot_purge", "captured", itoa_buf(snapshot_count), "purged_files",
                 itoa_buf(purge_count), "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* Small graph: proxies with real ids, then the name registry from them. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    gbuf = cbm_gbuf_new(project, cbm_pipeline_repo_path(p));
    if (!gbuf) {
        goto out;
    }
    int64_t max_db_id = cbm_delta_preseed(staging, project, gbuf);
    if (max_db_id < 0 || cbm_delta_envjoin_base(staging, project, &envjoin_base) != 0) {
        goto out;
    }
    registry = cbm_registry_new();
    if (!registry) {
        goto out;
    }
    registry_seed_from_gbuf(registry, gbuf, project, files, file_count);
    cbm_log_info("delta.preseed_done", "registry", itoa_buf(cbm_registry_size(registry)),
                 "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* Stale-surface set + rehydrated base defs, exactly as the plan computed
     * them. Owned keys: deleted[] strings die with this function's frees. */
    stale_surface_set = cbm_ht_create((size_t)(purge_count)*PAIR_LEN + CBM_SZ_64);
    if (!stale_surface_set) {
        goto out;
    }
    for (int i = 0; i < purge_count; i++) {
        char *key = strdup(purge_paths[i]);
        if (!key) {
            goto out;
        }
        cbm_ht_set(stale_surface_set, key, key);
    }
    cbm_arena_init(&cr.arena);
    cr_arena_live = true;
    cr.all_files = files;
    cr.all_count = file_count;
    cr.stored_rows = plan->stored_rows;
    cr.stored_count = plan->stored_count;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    {
        /* Eligible rows first (skip everything being re-parsed or deleted),
         * then fan the JSON decode out across workers. */
        const cbm_lsp_surface_row_t **elig = (const cbm_lsp_surface_row_t **)calloc(
            (size_t)(plan->stored_count ? plan->stored_count : 1), sizeof(*elig));
        if (!elig) {
            goto out;
        }
        int elig_count = 0;
        for (int i = 0; i < plan->stored_count; i++) {
            const cbm_lsp_surface_row_t *row = &plan->stored_rows[i];
            if (!cbm_ht_get(stale_surface_set, row->rel_path)) {
                elig[elig_count++] = row;
            }
        }
        int workers = cbm_pipeline_worker_count(p);
        if (workers < 1) {
            workers = 1;
        }
        if (workers > elig_count) {
            workers = elig_count ? elig_count : 1;
        }
        CBMLSPDef **row_defs =
            (CBMLSPDef **)calloc((size_t)(elig_count ? elig_count : 1), sizeof(*row_defs));
        int *row_counts = (int *)calloc((size_t)(elig_count ? elig_count : 1), sizeof(int));
        cr.rehydrate_arenas = (CBMArena *)calloc((size_t)workers, sizeof(CBMArena));
        cbm_thread_t *threads = (cbm_thread_t *)calloc((size_t)workers, sizeof(cbm_thread_t));
        rehydrate_worker_t *wargs = (rehydrate_worker_t *)calloc((size_t)workers, sizeof(*wargs));
        if (!row_defs || !row_counts || !cr.rehydrate_arenas || !threads || !wargs) {
            free(elig);
            free(row_defs);
            free(row_counts);
            free(threads);
            free(wargs);
            goto out;
        }
        cr.rehydrate_arena_count = workers;
        for (int w = 0; w < workers; w++) {
            cbm_arena_init(&cr.rehydrate_arenas[w]);
        }
        int spawned = 0;
        for (int w = 0; w < workers; w++) {
            wargs[w] = (rehydrate_worker_t){.rows = elig,
                                            .row_count = elig_count,
                                            .worker_id = w,
                                            .worker_count = workers,
                                            .arena = &cr.rehydrate_arenas[w],
                                            .row_defs = row_defs,
                                            .row_counts = row_counts};
            if (cbm_thread_create(&threads[w], 0, rehydrate_worker, &wargs[w]) != 0) {
                break;
            }
            spawned++;
        }
        for (int w = spawned; w < workers; w++) {
            (void)rehydrate_worker(&wargs[w]);
        }
        for (int w = 0; w < spawned; w++) {
            cbm_thread_join(&threads[w]);
        }
        free(threads);
        free(wargs);
        bool decode_ok = true;
        int64_t total = 0;
        for (int i = 0; i < elig_count; i++) {
            if (row_counts[i] < 0) {
                cbm_log_error("delta.rehydrate_failed", "path", elig[i]->rel_path);
                decode_ok = false;
                break;
            }
            total += row_counts[i];
        }
        if (decode_ok && total > 0) {
            cr.base_defs =
                (CBMLSPDef *)cbm_arena_alloc(&cr.arena, (size_t)total * sizeof(CBMLSPDef));
            if (!cr.base_defs) {
                decode_ok = false;
            } else {
                for (int i = 0; i < elig_count; i++) {
                    if (row_counts[i] > 0) {
                        memcpy(cr.base_defs + cr.base_def_count, row_defs[i],
                               (size_t)row_counts[i] * sizeof(CBMLSPDef));
                        cr.base_def_count += row_counts[i];
                    }
                }
            }
        }
        free(elig);
        free(row_defs);
        free(row_counts);
        if (!decode_ok) {
            goto out;
        }
    }
    cbm_log_info("delta.rehydrate", "defs", itoa_buf(cr.base_def_count), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    char **excluded_dirs = NULL;
    int excluded_count = 0;
    cbm_pipeline_get_excluded(p, &excluded_dirs, &excluded_count);
    path_aliases =
        cbm_load_path_aliases_excluded(cbm_pipeline_repo_path(p), excluded_dirs, excluded_count);
    /* Doc-link scopes of every file this repair does not re-extract. */
    if (cbm_doclinks_scopes_from_surfaces(plan->stored_rows, plan->stored_count, stale_surface_set,
                                          &doc_base, &doc_base_count) != 0) {
        cbm_log_error("delta.err", "phase", "doc_link_scopes");
        goto out;
    }
    indexed_files = cbm_pipeline_indexed_files_new(files, file_count);
    if (!indexed_files) {
        cbm_log_error("delta.err", "phase", "indexed_files");
        goto out;
    }
    /* The purge already removed the closure and deleted files, so every File
     * row left in the stage is a file the passes will not see. A failed read
     * is a delta-route failure: the maps would silently diverge from a full
     * build. */
    cbm_file_namespace_t *stored_ns = NULL;
    int stored_ns_count = 0;
    if (incr_load_stored_namespaces(staging, project, NULL, &stored_ns, &stored_ns_count) != 0) {
        cbm_log_error("delta.err", "phase", "stored_namespaces");
        goto out;
    }
    include_universe = cbm_include_universe_new(files, file_count);
    python_packages = cbm_python_packages_new(files, file_count);
    if (!cbm_delta_standin_src_init(&standin_src, staging, project, snapshot, snapshot_count)) {
        goto out;
    }
    cbm_pipeline_ctx_t ctx = {
        .include_universe = include_universe,
        .python_packages = python_packages,
        .project_name = project,
        .repo_path = cbm_pipeline_repo_path(p),
        .indexed_files = indexed_files,
        .gbuf = gbuf,
        .registry = registry,
        .cancelled = cbm_pipeline_cancelled_ptr(p),
        .test_declarations = cbm_pipeline_test_declarations(p),
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
        .test_fault_mask = cbm_pipeline_test_fault_mask(p),
#endif
        .pipeline = p,
        .mode = cbm_pipeline_get_mode(p),
        .path_aliases = path_aliases,
        .excluded_dirs = excluded_dirs,
        .excluded_count = excluded_count,
        .stored_namespaces = stored_ns,
        .stored_namespace_count = stored_ns_count,
        .stored_surfaces = plan->stored_rows,
        .stored_surface_count = plan->stored_count,
        .stored_includes = plan->includes,
        .stored_include_count = plan->include_count,
        .doc_link_base = doc_base,
        .doc_link_base_count = doc_base_count,
        .build_decl_files = decl_files,
        .build_decl_count = decl_count,
        .stem_marks = &stem_marks,
        .envjoin_base = &envjoin_base,
        .load_standin_edges = cbm_delta_load_standin_edges,
        .standin_ud = &standin_src,
        .standin_max_id = max_db_id,
    };
    for (int i = 0; i < ci; i++) {
        char *file_qn = cbm_pipeline_fqn_compute(project, changed_files[i].rel_path, "__file__");
        if (file_qn) {
            const char *rel = changed_files[i].rel_path;
            const char *slash = strrchr(rel, '/');
            const char *basename = slash ? slash + SKIP_ONE : rel;
            char props[CBM_SZ_256];
            const char *ext = strrchr(basename, '.');
            snprintf(props, sizeof(props), "{\"extension\":\"%s\"}", ext ? ext : "");
            cbm_gbuf_upsert_node(gbuf, "File", basename, file_qn, rel, 0, 0, props);
            free(file_qn);
        }
    }

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    int phase_rc = run_extract_resolve(&ctx, changed_files, ci, &cr);
    if (phase_rc == 0) {
        phase_rc = cbm_pipeline_pass_k8s(&ctx, changed_files, ci);
    }
    if (phase_rc == 0) {
        phase_rc = cbm_pipeline_check_cancel(&ctx);
    }
    if (phase_rc == 0) {
        phase_rc = run_postpasses(&ctx, changed_files, ci, project, false);
    }
    if (ctx.return_type_table) {
        for (int i = 0; i < ctx.return_type_table->count; i++) {
            free((void *)ctx.return_type_table->entries[i].return_type);
        }
        free((void *)ctx.return_type_table);
    }
    if (ctx.macro_table) {
        free((void *)ctx.macro_table);
    }
    incr_free_stored_namespaces(stored_ns, stored_ns_count);
    cbm_pkgmap_free(cbm_pipeline_get_pkgmap());
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_namespace_map_free(cbm_pipeline_get_nsmap());
    cbm_pipeline_set_nsmap(NULL);
    cbm_pxc_ts_barrels_publish(NULL);
    if (phase_rc != 0) {
        cbm_log_error("delta.err", "phase", "extract_resolve", "rc", itoa_buf(phase_rc));
        if (phase_rc == CBM_PIPELINE_ABORT_PRESERVE_DB) {
            result = phase_rc;
        }
        goto out;
    }
    /* A repository split differently (pass_docker.c P4.2b) leaves the
     * references of files not repaired here on the old component Images:
     * only a full rebuild re-points them. */
    /* A pass that could not read its stand-in edges made fewer edges than a
     * full build: rebuild instead. */
    if (ctx.standin_failed) {
        cbm_log_info("delta.fallback", "reason", "standin_edges_failed");
        goto out;
    }
    if (!incr_image_components_equal(gbuf, hub_images, hub_count, &decl_arena)) {
        cbm_log_info("delta.fallback", "reason", "image_components_changed");
        goto out;
    }
    cbm_log_info("delta.repair", "files", itoa_buf(ci), "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* Doc-link rows: the previous rows of every file not re-extracted (or
     * deleted), then this repair's. */
    {
        bool doc_ran = false;
        cbm_pipeline_take_doc_link_rows(p, &doc_fresh, &doc_fresh_count, &doc_failed, &doc_ran);
        doc_failed = doc_failed || !doc_ran;
        if (cbm_doclinks_merge_rows(plan->doc_rows, plan->doc_row_count, stale_surface_set,
                                    doc_fresh, doc_fresh_count, &doc_rows, &doc_row_count) != 0) {
            cbm_log_error("delta.err", "phase", "doc_link_rows");
            goto out;
        }
    }

    /* An Image's build edges (Image -> Dockerfile, pass_docker.c) belong to
     * the skaffold / compose file declaring them, not to either end: the K8s
     * pass just recomputed them from every build file, so they replace the
     * staging set wholesale. So do the env join's edges (pass_envjoin.c),
     * recomputed from this repair's files and the stored rest. */
    if (cbm_delta_drop_edges_from_label(staging, project, CBM_BUILD_EDGE_TYPE,
                                        CBM_BUILD_EDGE_SOURCE) < 0 ||
        cbm_delta_drop_edges_from_label(staging, project, CBM_ENVJOIN_EDGE_TYPE,
                                        CBM_ENVJOIN_EDGE_SOURCE) < 0) {
        goto out;
    }
    /* The files of the Routes this run made, before the patch writes them and
     * their full-text rows; the patched graph has the last word below. */
    cbm_pipeline_attribute_routes(gbuf);
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_delta_patch(staging, project, gbuf, max_db_id, snapshot, snapshot_count) != 0) {
        goto out;
    }
    cbm_log_info("delta.patch_done", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    cbm_file_info_t *flow_files = NULL;
    int flow_file_count = cbm_delta_relink_handlers(staging, project, purge_paths, purge_count,
                                                    &handlers, &decl_arena, &flow_files);
    if (flow_file_count < 0) {
        goto out;
    }
    /* The proxy buffer holds no edges, so only the patched staging graph can
     * tell a Process node no SPAWNS reaches any more (its last spawner was
     * purged), an Image nothing builds on, builds or runs, or a file-less
     * Route no caller or handler is left on. */
    if (cbm_delta_drop_unreferenced(staging, project, "Process", SH_PROCESS_EDGES) < 0 ||
        cbm_delta_drop_unreferenced(staging, project, "Image", DK_IMAGE_EDGES) < 0 ||
        cbm_delta_unlink_grpc_short_routes(staging, project) < 0 ||
        cbm_delta_drop_edgeless(staging, project, "Route") < 0 ||
        cbm_delta_link_grpc_short_routes(staging, project) < 0 ||
        cbm_delta_attribute_routes(staging, project) < 0) {
        goto out;
    }

    /* DATA_FLOWS of the Routes this update touched: only the patched graph
     * holds the unchanged callers and handlers they pair with. The purge
     * dropped every flow with an end in a re-parsed file and the snapshot
     * does not restore them; the relink dropped those into a handler whose
     * Routes may have changed. This makes exactly those again, as the route
     * pass's phase 3 makes them in a full build. A failure is a delta-route
     * failure, like the steps below. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_delta_data_flows(staging, project, cbm_pipeline_repo_path(p), flow_files,
                             flow_file_count) < 0) {
        cbm_log_error("delta.err", "phase", "data_flows");
        goto out;
    }
    cbm_log_info("pass.timing", "pass", "delta_data_flows", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    /* The edges between similar functions: only the patched graph holds the
     * fingerprints of all of them. A fast index has none. */
    if (ctx.mode <= CBM_MODE_MODERATE) {
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        if (cbm_pipeline_similarity_recompute_store(staging, project) < 0 ||
            cbm_delta_related_relink(staging, project, related, related_count) < 0) {
            cbm_log_error("delta.err", "phase", "similarity");
            goto out;
        }
        cbm_log_info("pass.timing", "pass", "delta_similarity", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
    }

    /* Importance, in SQL, over the now-complete staging graph. This is the
     * FIRST point on this route where the whole project is queryable: the
     * patch has just inserted the repaired files' nodes AND re-linked the
     * snapshotted inbound edges, so in-degree is finally correct. Scoring
     * earlier — in run_postpasses, off the proxy buffer — would persist a
     * near-zero score for any heavily-referenced symbol in a changed file.
     * A failure here is a delta-route failure: `result` still holds
     * FORCE_FULL_REINDEX, so the run degrades to a correct full rebuild
     * rather than publishing wrong scores. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_pipeline_complexity_recompute_store(staging, project) != 0) {
        cbm_log_error("delta.err", "phase", "complexity_recompute");
        goto out;
    }
    cbm_log_info("pass.timing", "pass", "delta_complexity_store", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    if (cbm_pipeline_importance_recompute_store(staging, project) != 0) {
        cbm_log_error("delta.err", "phase", "importance_recompute");
        goto out;
    }
    cbm_log_info("pass.timing", "pass", "delta_importance_store", "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    /* Coverage: previous failure rows for files not re-extracted + this
     * run's fresh entries — same merge the legacy tail performs. */
    cbm_file_error_t *run_errs = NULL;
    int run_err_count = 0;
    cbm_pipeline_get_file_errors(p, &run_errs, &run_err_count);
    char **run_excluded = NULL;
    int run_excluded_count = 0;
    cbm_pipeline_get_excluded(p, &run_excluded, &run_excluded_count);
    cbm_ignored_file_t *run_ignored = NULL;
    int run_ignored_count = 0;
    int run_ignored_total = 0;
    cbm_pipeline_get_ignored(p, &run_ignored, &run_ignored_count, &run_ignored_total);
    cbm_coverage_row_t *run_unresolved = NULL;
    int run_unresolved_count = 0;
    bool unresolved_complete = false;
    cbm_pipeline_get_unresolved_calls(p, &run_unresolved, &run_unresolved_count,
                                      &unresolved_complete);
    int cov_cap = old_cov_count + run_err_count + run_excluded_count + run_ignored_count +
                  run_unresolved_count;
    bool coverage_rows_available = cov_cap == 0;
    if (cov_cap > 0) {
        cov = (cbm_coverage_row_t *)malloc((size_t)cov_cap * sizeof(*cov));
        coverage_rows_available = cov != NULL;
    }
    if (cov) {
        for (int i = 0; i < old_cov_count; i++) {
            bool by_design = old_cov[i].kind && strncmp(old_cov[i].kind, "not_indexed", 11) == 0;
            if (!by_design && old_cov[i].rel_path &&
                !cbm_ht_get(stale_surface_set, old_cov[i].rel_path)) {
                cov[cov_n++] = old_cov[i];
            }
        }
        for (int i = 0; i < run_err_count; i++) {
            cov[cov_n].rel_path = run_errs[i].path;
            cov[cov_n].kind = run_errs[i].phase;
            cov[cov_n].detail = run_errs[i].reason;
            cov_n++;
        }
        for (int i = 0; i < run_unresolved_count; i++) {
            cov[cov_n++] = run_unresolved[i];
        }
        for (int i = 0; i < run_excluded_count; i++) {
            cov[cov_n].rel_path = run_excluded[i];
            cov[cov_n].kind = "not_indexed_dir";
            cov[cov_n].detail = "excluded subtree";
            cov_n++;
        }
        for (int i = 0; i < run_ignored_count; i++) {
            cov[cov_n].rel_path = run_ignored[i].rel_path;
            cov[cov_n].kind = "not_indexed_file";
            cov[cov_n].detail = run_ignored[i].reason;
            cov_n++;
        }
    }

    /* Publication race gate: identical to every other route. */
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    cbm_pipeline_persist_test_run_before_final_manifest();
#endif
    bool git_drift_refreshed = false;
    int manifest_rc =
        cbm_pipeline_build_fresh_semantic_manifest(p, project, &manifest, &manifest_count);
    bool delta_manifest_equal =
        manifest_rc == 0 && cbm_pipeline_semantic_manifests_equal(baseline_manifest, baseline_count,
                                                                  manifest, manifest_count);
    if (!delta_manifest_equal && manifest_rc == 0 &&
        cbm_pipeline_manifests_equal_ignoring_git_context(baseline_manifest, baseline_count,
                                                          manifest, manifest_count) &&
        cbm_pipeline_align_manifest_git_context(manifest, manifest_count, baseline_manifest,
                                                baseline_count) == 0) {
        delta_manifest_equal = true;
        git_drift_refreshed = true;
    }
    if (manifest_rc != 0 || !delta_manifest_equal) {
        if (manifest_rc == 0) {
            cbm_pipeline_log_manifest_diff("delta_semantic_inputs_changed", baseline_manifest,
                                           baseline_count, manifest, manifest_count);
        }
        cbm_log_warn("delta.abort", "reason", "semantic_inputs_changed");
        result = manifest_rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT
                                                            : CBM_PIPELINE_ABORT_PRESERVE_DB;
        goto out;
    }

    /* Surfaces in place: delete the purged files' rows and upsert only
     * the repaired files' fresh ones inside the staging store. The other
     * ~all rows are already correct in the clone; rewriting them was the
     * largest single block of a kernel-scale delta publish. */
    {
        sqlite3 *sdb = cbm_store_get_db(staging);
        sqlite3_stmt *del = NULL;
        bool surf_ok = sdb != NULL;
        if (surf_ok && sqlite3_prepare_v2(sdb,
                                          "DELETE FROM lsp_surface WHERE project = ?1"
                                          " AND rel_path = ?2",
                                          CBM_NOT_FOUND, &del, NULL) == SQLITE_OK) {
            for (int i = 0; surf_ok && i < ci + deleted_count; i++) {
                sqlite3_reset(del);
                sqlite3_bind_text(del, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
                sqlite3_bind_text(del, 2, purge_paths[i], CBM_NOT_FOUND, SQLITE_TRANSIENT);
                surf_ok = sqlite3_step(del) == SQLITE_DONE;
            }
            sqlite3_finalize(del);
        } else {
            surf_ok = false;
        }
        if (!surf_ok || cbm_store_upsert_lsp_surface_batch(staging, cr.fresh_rows,
                                                           cr.fresh_count) != CBM_STORE_OK) {
            goto out;
        }
    }

    /* Committed counts for the #334 plausibility gate. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    cbm_pipeline_set_committed_counts(p, cbm_store_count_nodes(staging, project),
                                      cbm_store_count_edges(staging, project));
    cbm_log_info("delta.committed_counts", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* The staging file started as a byte-for-byte clone of the previous
     * generation (cbm_delta_stage_clone above), so its `projects` row still
     * carries whichever root_path/indexed_at the LAST full rebuild wrote.
     * Every other write in this function patches nodes/edges/hashes/surfaces
     * for the CURRENT run's repo_path, so the project row must be refreshed
     * to match, or a later root_path-keyed read (get_code_snippet and
     * friends) resolves files against a directory this run never touched. */
    if (cbm_store_upsert_project(staging, project, cbm_pipeline_repo_path(p)) != CBM_STORE_OK) {
        goto out;
    }

    {
        int index_mode = cbm_pipeline_get_mode(p);
        cbm_pipeline_generation_t generation = {
            .gbuf = NULL,
            .final_db_path = db_path,
            .project = project,
            .cancelled = cbm_pipeline_cancelled_ptr(p),
            .manifest = manifest,
            .manifest_count = manifest_count,
            .coverage = cov,
            .coverage_count = cov_n,
            .coverage_meta =
                {
                    .index_mode = incr_mode_name(index_mode),
                    .recording_status =
                        !coverage_rows_available
                            ? "unavailable"
                            : (run_ignored_total > run_ignored_count ? "truncated" : "complete"),
                    .ignored_files_stored = run_ignored_count,
                    .ignored_files_total = run_ignored_total,
                    .coverage_version = CBM_SEMANTIC_INDEX_VERSION,
                    .hash_records_complete = true,
                    .unresolved_calls_complete = incremental_capture_complete(
                        coverage_rows_available, unresolved_complete, retained_unresolved_complete),
                    .indexed_checkout_sha = cbm_pipeline_indexed_checkout_sha(p),
                },
            .surface_rows = NULL,
            .surface_row_count = 0,
            .surfaces_in_place = true,
            .doc_link_rows = doc_rows,
            .doc_link_row_count = doc_row_count,
            .doc_links_failed = doc_failed,
            /* The clone keeps the previous rows; with doc_candidates off they
             * are replaced by none, so turning it off leaves no stale rows. */
            .doc_candidates_in_place = cbm_pipeline_doc_candidates_enabled(p),
        };
        if (git_drift_refreshed) {
            const char *git_sha = manifest_git_context_sha(manifest, manifest_count);
            const char *branch_qn = cbm_pipeline_branch_git_qn(p);
            char branch_props[CBM_SZ_2K];
            if (!git_sha || !branch_qn ||
                cbm_pipeline_branch_git_props_json(p, branch_props, sizeof(branch_props)) <= 0 ||
                cbm_store_update_git_context_metadata(
                    staging, project, branch_qn, cbm_pipeline_branch_git_name(p), branch_props,
                    cbm_pipeline_indexed_checkout_sha(p), CBM_SEMANTIC_INPUT_GIT_CONTEXT,
                    git_sha) != CBM_STORE_OK) {
                goto out;
            }
        }
        cbm_store_close(staging);
        staging = NULL;
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        result = cbm_pipeline_publish_staged(stage, &generation, false, true);
        cbm_log_info("delta.publish_total", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
        stage = NULL; /* publish_staged owns and frees it on every path */
    }
    cbm_log_info("incremental.done_delta", "elapsed_ms", itoa_buf((int)elapsed_ms(t0)));

out:
    cbm_delta_standin_src_free(&standin_src);
    if (staging) {
        cbm_store_close(staging);
    }
    if (stage) {
        cbm_pipeline_discard_stage(stage);
        free(stage);
    }
    if (result == CBM_PIPELINE_FORCE_FULL_REINDEX) {
        cbm_log_warn("delta.fallback", "reason", "delta_failed_full_rebuild");
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
        incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_FORCED_FULL);
#endif
    }
    cbm_delta_free_snapshot(snapshot, snapshot_count);
    cbm_delta_free_handlers(&handlers);
    cbm_arena_destroy(&decl_arena);
    cbm_stem_marks_free(&stem_marks);
    cbm_envjoin_base_free(&envjoin_base);
    surface_name_set_free(stale_surface_set);
    cbm_doclinks_free_scopes(doc_base, doc_base_count);
    cbm_doclinks_free_rows(doc_fresh, doc_fresh_count);
    cbm_doclinks_free_rows(doc_rows, doc_row_count);
    if (cr_arena_live) {
        cbm_store_free_lsp_surfaces(cr.fresh_rows, cr.fresh_count);
        if (cr.def_modules) {
            for (int i = 0; i < cr.def_module_count; i++) {
                free(cr.def_modules[i]);
            }
        }
        free(cr.def_modules);
        for (int i = 0; i < cr.rehydrate_arena_count; i++) {
            cbm_arena_destroy(&cr.rehydrate_arenas[i]);
        }
        free(cr.rehydrate_arenas);
        cbm_arena_destroy(&cr.arena);
    }
    cbm_pipeline_free_semantic_manifest(manifest, manifest_count);
    free(cov);
    free(purge_paths);
    if (registry) {
        cbm_registry_free(registry);
    }
    cbm_path_alias_collection_free(path_aliases);
    cbm_include_universe_free(include_universe);
    cbm_python_packages_free(python_packages);
    cbm_ht_free(indexed_files); /* keys borrowed from files */
    if (gbuf) {
        cbm_gbuf_free(gbuf);
    }
    closure_plan_free(plan);
    free(changed_files);
    for (int i = 0; i < deleted_count; i++) {
        free(deleted[i]);
    }
    free(deleted);
    free_mode_skipped(mode_skipped, mode_skipped_count);
    cbm_store_free_coverage(old_cov, old_cov_count);
    return result;
}

/* ── Incremental pipeline entry point ────────────────────────────── */

/* The stored generation's doc-link layer is usable: its doc_link_unresolved
 * table exists and records no failure of the layer. */
static bool incr_doc_links_current(cbm_store_t *store, const char *project) {
    cbm_doc_link_reason_count_t *reasons = NULL;
    int reason_count = 0;
    cbm_doc_link_row_t *samples = NULL;
    int sample_count = 0;
    bool present = false;
    bool current = cbm_store_doc_links_summary(store, project, &reasons, &reason_count, &samples,
                                               &sample_count, 0, &present) == CBM_STORE_OK &&
                   present;
    for (int i = 0; current && i < reason_count; i++) {
        current = strcmp(reasons[i].reason, "error") != 0;
    }
    cbm_store_free_doc_link_reasons(reasons, reason_count);
    cbm_store_free_doc_links(samples, sample_count);
    return current;
}

/* The exact no-op test: the stored generation's metadata is current for this
 * mode, its doc-link layer is usable, and its recorded semantic manifest
 * equals the baseline byte for byte. Read-only. The two out flags report the
 * halves the staged route also needs for its own routing. */
static bool incr_generation_exact(cbm_pipeline_t *p, cbm_store_t *store, const char *project,
                                  const cbm_file_hash_t *stored, int stored_count,
                                  const cbm_file_hash_t *baseline_manifest, int baseline_count,
                                  bool *metadata_current_out, bool *doc_links_current_out) {
    cbm_coverage_meta_t meta = {0};
    int meta_rc = cbm_store_coverage_meta_get(store, project, &meta);
    const char *mode_name = incr_mode_name(cbm_pipeline_get_mode(p));
    bool metadata_current = incremental_metadata_current(meta_rc, &meta, mode_name);
    /* A generation whose doc-link layer is missing or failed is not
     * current even with identical inputs: index_status tells the user to
     * re-run, and the re-run has to rebuild. */
    bool doc_links_current = metadata_current && incr_doc_links_current(store, project);
    bool exact = doc_links_current && cbm_pipeline_semantic_manifests_equal(
                                          stored, stored_count, baseline_manifest, baseline_count);
    cbm_store_coverage_meta_clear(&meta);
    *metadata_current_out = metadata_current;
    *doc_links_current_out = doc_links_current;
    return exact;
}

bool cbm_pipeline_incremental_generation_exact(cbm_pipeline_t *p, cbm_store_t *store,
                                               const cbm_file_hash_t *baseline_manifest,
                                               int baseline_count) {
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    /* A forced legacy-partial run must reach the staged route that takes
     * the one-shot flag; answering here would consume the run without it. */
    if (atomic_load(&g_incr_test_force_legacy_partial)) {
        return false;
    }
#endif
    const char *project = cbm_pipeline_project_name(p);
    cbm_file_hash_t *stored = NULL;
    int stored_count = 0;
    if (!store ||
        cbm_store_get_file_hashes(store, project, &stored, &stored_count) != CBM_STORE_OK) {
        return false;
    }
    bool metadata_current = false;
    bool doc_links_current = false;
    bool exact = incr_generation_exact(p, store, project, stored, stored_count, baseline_manifest,
                                       baseline_count, &metadata_current, &doc_links_current);
    cbm_store_free_file_hashes(stored, stored_count);
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (exact) {
        incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_NOOP);
    }
#endif
    return exact;
}

int cbm_pipeline_run_incremental(cbm_pipeline_t *p, const char *db_path, cbm_file_info_t *files,
                                 int file_count, const cbm_file_hash_t *baseline_manifest,
                                 int baseline_count, bool force_full_on_mismatch) {
    struct timespec t0;
    cbm_clock_gettime(CLOCK_MONOTONIC, &t0);
    closure_plan_t closure_plan = {0};
    bool closure_active = false;

    const char *project = cbm_pipeline_project_name(p);

    bool force_legacy_partial = false;
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    force_legacy_partial = incr_test_take_force_legacy_partial();
    incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_NONE);
#endif

    /* Exact semantic-manifest routing is read-only. Do not reopen a sealed
     * generation in WAL mode merely to prove that it is already current.
     * Only the legacy partial TEST route needs a writable connection, so the
     * writable branch exists only in test-API builds. */
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    cbm_store_t *store =
        force_legacy_partial ? cbm_store_open_path(db_path) : cbm_store_open_path_query(db_path);
#else
    cbm_store_t *store = cbm_store_open_path_query(db_path);
#endif
    if (!store) {
        cbm_log_error("incremental.err", "msg", "open_db_failed", "path", db_path);
        return CBM_NOT_FOUND;
    }

    /* Load stored file hashes */
    cbm_file_hash_t *stored = NULL;
    int stored_count = 0;
    if (cbm_store_get_file_hashes(store, project, &stored, &stored_count) != CBM_STORE_OK) {
        cbm_log_error("incremental.err", "msg", "manifest_read_failed", "project", project);
        cbm_store_close(store);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* Production incremental routing is deliberately binary: an exact
     * semantic-manifest match is a no-op; any byte/set/mode/migration delta
     * rebuilds the complete graph. This avoids partial LSP/package/config
     * convergence gaps while retaining the common unchanged-repo fast path. */
    if (!force_legacy_partial) {
        bool metadata_current = false;
        bool doc_links_current = false;
        bool exact =
            incr_generation_exact(p, store, project, stored, stored_count, baseline_manifest,
                                  baseline_count, &metadata_current, &doc_links_current);
        if (exact) {
            cbm_store_free_file_hashes(stored, stored_count);
            cbm_store_close(store);
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
            incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_NOOP);
#endif
            cbm_log_info("incremental.noop", "reason", "semantic_manifest_equal");
            return 0;
        }
        if (force_full_on_mismatch) {
            cbm_store_free_file_hashes(stored, stored_count);
            cbm_store_close(store);
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
            incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_FORCED_FULL);
#endif
            cbm_log_info("incremental.force_full", "reason", "mode_downgrade_changed");
            return CBM_PIPELINE_FORCE_FULL_REINDEX;
        }
        if (metadata_current && doc_links_current &&
            cbm_pipeline_manifests_equal_ignoring_git_context(stored, stored_count,
                                                              baseline_manifest, baseline_count)) {
            /* Only git-context moved (empty commit, or commit of an already-
             * indexed dirty file): refresh Branch/checkout/manifest git
             * metadata on the private stage copy and let the outer run publish
             * it atomically, instead of forcing a full graph rebuild. */
            const char *git_sha = manifest_git_context_sha(baseline_manifest, baseline_count);
            const char *branch_qn = cbm_pipeline_branch_git_qn(p);
            char branch_props[CBM_SZ_2K];
            bool props_ok =
                branch_qn && git_sha &&
                cbm_pipeline_branch_git_props_json(p, branch_props, sizeof(branch_props)) > 0;
            cbm_store_free_file_hashes(stored, stored_count);
            stored = NULL;
            cbm_store_close(store);
            store = NULL;

            int meta_rc = CBM_STORE_ERR;
            if (props_ok) {
                cbm_store_t *wstore = cbm_store_open_path(db_path);
                if (wstore && cbm_store_begin(wstore) == CBM_STORE_OK) {
                    /* fast mode takes nothing from the commit history */
                    meta_rc = cbm_pipeline_get_mode(p) == CBM_MODE_FAST
                                  ? CBM_STORE_OK
                                  : cbm_pipeline_githistory_refresh(wstore, project,
                                                                    cbm_pipeline_repo_path(p));
                    if (meta_rc == CBM_STORE_OK) {
                        meta_rc = cbm_store_update_git_context_metadata(
                            wstore, project, branch_qn, cbm_pipeline_branch_git_name(p),
                            branch_props, cbm_pipeline_indexed_checkout_sha(p),
                            CBM_SEMANTIC_INPUT_GIT_CONTEXT, git_sha);
                    }
                    if (meta_rc != CBM_STORE_OK) {
                        (void)cbm_store_rollback(wstore);
                    } else if (cbm_store_commit(wstore) != CBM_STORE_OK) {
                        meta_rc = CBM_STORE_ERR;
                    }
                }
                if (wstore) {
                    cbm_store_close(wstore);
                }
            }
            if (meta_rc == CBM_STORE_OK) {
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
                incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_NOOP);
#endif
                cbm_log_info("incremental.noop", "reason", "git_context_only_refreshed");
                cbm_log_info("incremental.done", "elapsed_ms", itoa_buf((int)elapsed_ms(t0)));
                return 0;
            }
            cbm_log_warn("incremental.git_context_refresh_declined", "reason",
                         meta_rc == CBM_STORE_NOT_FOUND ? "branch_moved" : "store_update_failed");
            return CBM_PIPELINE_FORCE_FULL_REINDEX;
        }
        /* Manifest delta. Closure repair recomputes exactly the changed
         * files plus the recorded consumers of any changed SURFACE; every
         * uncertain case declines inside the planner, making the pre-plan
         * behaviour (full rebuild) the unconditional fallback. */
        /* Package.swift is also discovered source, but its target paths are
         * global resolution inputs, not a file-local declaration surface.
         * Compare their SwiftPM subsets before allowing any source-only
         * closure repair, independently of database row order. */
        metadata_current = closure_metadata_current(metadata_current, stored, stored_count,
                                                    baseline_manifest, baseline_count);
        if (metadata_current &&
            closure_try_plan(p, store, project, files, file_count, stored, stored_count,
                             baseline_manifest, baseline_count, &closure_plan)) {
            closure_active = true;
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
            incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
#endif
            cbm_log_info("incremental.route", "route", "closure_repair", "files",
                         itoa_buf(closure_plan.count));
            /* Fall through into the shared repair tail below. */
        } else {
            cbm_store_free_file_hashes(stored, stored_count);
            cbm_store_close(store);
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
            incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_FORCED_FULL);
#endif
            if (closure_plan.fatal_rc) {
                return closure_plan.fatal_rc;
            }
            cbm_log_info("incremental.force_full", "reason",
                         metadata_current && !doc_links_current ? "doc_links_not_current"
                                                                : "semantic_manifest_changed");
            return CBM_PIPELINE_FORCE_FULL_REINDEX;
        }
    }

    /* Classify files. The closure route already knows its re-parse set (the
     * plan); the legacy test route keeps its historical mtime+size classify. */
    int n_changed = 0;
    int n_unchanged = 0;
    bool *is_changed = NULL;
    if (closure_active) {
        n_changed = closure_plan.count;
    } else {
        is_changed =
            classify_files(files, file_count, stored, stored_count, &n_changed, &n_unchanged);
    }

    /* Classify stored files absent from current discovery: truly-deleted
     * (purge) vs mode-skipped (preserve nodes AND hash rows). */
    char **deleted = NULL;
    cbm_file_hash_t *mode_skipped = NULL;
    int mode_skipped_count = 0;
    int deleted_count =
        find_deleted_files(cbm_pipeline_repo_path(p), files, file_count, stored, stored_count,
                           &deleted, &mode_skipped, &mode_skipped_count);

    cbm_log_info("incremental.classify", "changed", itoa_buf(n_changed), "unchanged",
                 itoa_buf(n_unchanged), "deleted", itoa_buf(deleted_count), "mode_skipped",
                 itoa_buf(mode_skipped_count));

    /* Fast path: nothing changed → skip. The on-disk DB is left untouched,
     * which means existing hash rows (including for any mode-skipped files
     * that were already preserved by an earlier run) remain intact. */
    if (!closure_active && n_changed == 0 && deleted_count == 0) {
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
        incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_NOOP);
#endif
        cbm_log_info("incremental.noop", "reason", "no_changes");
        free(is_changed);
        free(deleted);
        free_mode_skipped(mode_skipped, mode_skipped_count);
        cbm_store_free_file_hashes(stored, stored_count);
        cbm_store_close(store);
        return 0;
    }

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (!closure_active) {
        incr_test_set_last_route(CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL);
    }
#endif

    cbm_store_free_file_hashes(stored, stored_count);

    /* A subset repair cannot recover unresolved evidence omitted by an older
     * attempt. Normal routing rebuilds such baselines; the legacy test route
     * also preserves their incomplete signal when it retains unchanged files. */
    bool retained_unresolved_complete = incremental_retained_capture_complete(store, project);

    /* Coverage rows (#963): the dump below rebuilds the DB file, wiping the
     * separate index_coverage table — capture the previous rows now (store
     * still open) so entries for files NOT re-extracted this run survive. */
    cbm_coverage_row_t *old_cov = NULL;
    int old_cov_count = 0;
    if (cbm_store_coverage_get(store, project, &old_cov, &old_cov_count) != CBM_STORE_OK) {
        cbm_log_error("incremental.err", "msg", "coverage_read_failed", "project", project);
        cbm_store_free_coverage(old_cov, old_cov_count);
        free(is_changed);
        for (int i = 0; i < deleted_count; i++) {
            free(deleted[i]);
        }
        free(deleted);
        free_mode_skipped(mode_skipped, mode_skipped_count);
        cbm_store_close(store);
        closure_plan_free(&closure_plan);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* Build list of changed files */
    cbm_file_info_t *changed_files =
        (n_changed > 0) ? malloc((size_t)n_changed * sizeof(cbm_file_info_t)) : NULL;
    int ci = 0;
    if (closure_active) {
        for (int i = 0; i < closure_plan.count; i++) {
            changed_files[ci++] = closure_plan.files[i];
        }
    } else {
        for (int i = 0; i < file_count; i++) {
            if (is_changed[i]) {
                changed_files[ci++] = files[i];
            }
        }
    }
    free(is_changed);

    cbm_log_info("incremental.reparse", "files", itoa_buf(ci));

    if (closure_active) {
        /* The delta executor owns everything passed and never touches the
         * live database; its every failure falls back to a full rebuild. */
        return run_closure_delta(p, db_path, project, baseline_manifest, baseline_count,
                                 &closure_plan, changed_files, ci, deleted, deleted_count,
                                 mode_skipped, mode_skipped_count, old_cov, old_cov_count,
                                 retained_unresolved_complete, store, files, file_count, t0);
    }

    struct timespec t;

    /* Step 1: Load existing graph into RAM */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    cbm_gbuf_t *existing = cbm_gbuf_new(project, cbm_pipeline_repo_path(p));
    int load_rc = cbm_gbuf_load_from_db(existing, db_path, project);
    cbm_log_info("incremental.load_db", "rc", itoa_buf(load_rc), "nodes",
                 itoa_buf(cbm_gbuf_node_count(existing)), "edges",
                 itoa_buf(cbm_gbuf_edge_count(existing)), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    /* Package clauses of the files that stay: the changed and deleted files
     * are still in the database here, so they are skipped explicitly. A
     * failed read aborts the route and shares the failed load's cleanup. */
    cbm_file_namespace_t *stored_ns = NULL;
    int stored_ns_count = 0;
    int ns_rc = 0;
    if (load_rc == 0) {
        CBMHashTable *skip = cbm_ht_create((size_t)(ci + deleted_count) * PAIR_LEN + CBM_SZ_64);
        for (int i = 0; skip && i < ci; i++) {
            cbm_ht_set(skip, changed_files[i].rel_path, &changed_files[i]);
        }
        for (int i = 0; skip && i < deleted_count; i++) {
            cbm_ht_set(skip, deleted[i], deleted[i]);
        }
        ns_rc =
            skip ? incr_load_stored_namespaces(store, project, skip, &stored_ns, &stored_ns_count)
                 : -1;
        cbm_ht_free(skip); /* keys borrowed */
    }

    if (load_rc != 0 || ns_rc != 0) {
        cbm_log_error("incremental.err", "msg",
                      load_rc != 0 ? "load_db_failed" : "stored_namespaces_failed");
        cbm_gbuf_free(existing);
        free(changed_files);
        for (int i = 0; i < deleted_count; i++) {
            free(deleted[i]);
        }
        free(deleted);
        free_mode_skipped(mode_skipped, mode_skipped_count);
        cbm_store_free_coverage(old_cov, old_cov_count);
        cbm_store_close(store);
        closure_plan_free(&closure_plan);
        return load_rc != 0 ? CBM_NOT_FOUND : CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* ADRs live in the "<db>.adr.db" sidecar, which the delta clone/patch/rename
     * never touches, so there is nothing to capture or re-apply here. */
    legacy_doc_t legacy_doc;
    legacy_doc_load(&legacy_doc, store, project, changed_files, ci, deleted, deleted_count);
    cbm_store_close(store);

    /* An Image's build edges (Image -> Dockerfile, pass_docker.c) belong to
     * the skaffold / compose file declaring them, not to either end: the K8s
     * pass recomputes them all from every build file, so none is kept (nor
     * captured below). Neither is an env join edge (pass_envjoin.c): the
     * join recomputes them all over the whole loaded graph. */
    CBMArena decl_arena; /* the files that declared image builds before */
    cbm_arena_init_lazy(&decl_arena, CBM_SZ_4K);
    const char **decl_files = NULL;
    int decl_count = incr_build_decl_files(existing, &decl_arena, &decl_files);
    (void)cbm_gbuf_delete_edges_from_label(existing, CBM_BUILD_EDGE_TYPE, CBM_BUILD_EDGE_SOURCE);
    (void)cbm_gbuf_delete_edges_from_label(existing, CBM_ENVJOIN_EDGE_TYPE,
                                           CBM_ENVJOIN_EDGE_SOURCE);

    /* Snapshot inbound cross-file edges into changed files BEFORE purging, so
     * the cascade delete doesn't permanently drop edges whose source lives in
     * an unchanged (never-re-parsed) file. Re-linked after re-resolution. */
    cbm_edge_capture_t edge_cap = {0};
    edge_cap.gbuf = existing;
    {
        CBMHashTable *changed_paths = cbm_ht_create(ci > 0 ? (size_t)ci * PAIR_LEN : CBM_SZ_64);
        for (int i = 0; i < ci; i++) {
            cbm_ht_set(changed_paths, changed_files[i].rel_path, &changed_files[i]);
        }
        edge_cap.changed_paths = changed_paths;
        cbm_clock_gettime(CLOCK_MONOTONIC, &t);
        cbm_gbuf_foreach_edge(existing, incr_capture_inbound_edge, &edge_cap);
        edge_cap.changed_paths = NULL;
        cbm_ht_free(changed_paths); /* keys borrowed from changed_files; not freed here */
    }
    cbm_log_info("incremental.edge_snapshot", "captured", itoa_buf(edge_cap.count), "elapsed_ms",
                 itoa_buf((int)elapsed_ms(t)));

    /* Step 2: Purge stale nodes in a single linear pass over the loaded graph. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    int purge_total = ci + deleted_count;
    cbm_log_info("incremental.purge.start", "changed", itoa_buf(ci), "deleted",
                 itoa_buf(deleted_count));
    if (purge_total > 0) {
        bool purged = false;
        const char **purge_paths =
            (const char **)cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)purge_total * sizeof(char *));
        if (purge_paths) {
            for (int i = 0; i < ci; i++) {
                purge_paths[i] = changed_files[i].rel_path;
            }
            for (int i = 0; i < deleted_count; i++) {
                purge_paths[ci + i] = deleted[i];
            }
            cbm_pipeline_release_routes(existing, purge_paths, purge_total);
            purged = cbm_gbuf_delete_by_files(existing, purge_paths, purge_total) >= 0;
            cbm_free(CBM_MEM_CLASS_OTHER, purge_paths);
            if (purged) {
                incr_purge_progress(purge_total, purge_total, t);
            }
        }
        if (!purged) {
            for (int i = 0; i < ci; i++) {
                (void)cbm_gbuf_delete_by_file(existing, changed_files[i].rel_path);
                incr_purge_progress(i + SKIP_ONE, purge_total, t);
            }
            for (int i = 0; i < deleted_count; i++) {
                (void)cbm_gbuf_delete_by_file(existing, deleted[i]);
                incr_purge_progress(ci + i + SKIP_ONE, purge_total, t);
            }
        }
    }
    for (int i = 0; i < deleted_count; i++) {
        free(deleted[i]);
    }
    free(deleted);
    cbm_log_info("incremental.purge", "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* Step 3-5: Registry + extract + resolve */
    cbm_registry_t *registry = cbm_registry_new();
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    registry_seed_from_gbuf(registry, existing, project, files, file_count);
    cbm_log_info("incremental.registry_seed", "symbols", itoa_buf(cbm_registry_size(registry)),
                 "elapsed_ms", itoa_buf((int)elapsed_ms(t)));

    /* Discovery exclusions (gitignore + skip dirs) captured by the run that
     * routed here. Borrowed from the pipeline so the auxiliary repo walks
     * (pkgmap via merge_pkg_entries, path aliases) skip excluded subtrees on
     * incremental runs too — same borrow as the full path (#792/#804). */
    char **excluded_dirs = NULL;
    int excluded_count = 0;
    cbm_pipeline_get_excluded(p, &excluded_dirs, &excluded_count);

    cbm_path_alias_collection_t *path_aliases =
        cbm_load_path_aliases_excluded(cbm_pipeline_repo_path(p), excluded_dirs, excluded_count);
    cbm_include_universe_t *include_universe = cbm_include_universe_new(files, file_count);
    cbm_python_packages_t *python_packages = cbm_python_packages_new(files, file_count);
    CBMHashTable *indexed_files = cbm_pipeline_indexed_files_new(files, file_count);

    cbm_pipeline_ctx_t ctx = {
        .include_universe = include_universe,
        .python_packages = python_packages,
        .project_name = project,
        .repo_path = cbm_pipeline_repo_path(p),
        .indexed_files = indexed_files,
        .gbuf = existing,
        .registry = registry,
        .cancelled = cbm_pipeline_cancelled_ptr(p),
        .test_declarations = cbm_pipeline_test_declarations(p),
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
        .test_fault_mask = cbm_pipeline_test_fault_mask(p),
#endif
        .pipeline = p, /* so passes can record per-file skips (Track B) */
        .mode = cbm_pipeline_get_mode(p),
        .path_aliases = path_aliases,
        .excluded_dirs = excluded_dirs,
        .excluded_count = excluded_count,
        .stored_namespaces = stored_ns,
        .stored_namespace_count = stored_ns_count,
        .doc_link_base = legacy_doc.scopes,
        .doc_link_base_count = legacy_doc.scope_count,
    };

    for (int i = 0; i < ci; i++) {
        char *file_qn = cbm_pipeline_fqn_compute(project, changed_files[i].rel_path, "__file__");
        if (file_qn) {
            /* #994: the name must be the BASENAME with extension props,
             * mirroring the full build's File node (pipeline.c) — upserts
             * match by QN, so any other name here renames the node in place
             * and the incremental graph diverges from a full build. */
            const char *rel = changed_files[i].rel_path;
            const char *slash = strrchr(rel, '/');
            const char *basename = slash ? slash + SKIP_ONE : rel;
            char props[CBM_SZ_256];
            const char *ext = strrchr(basename, '.');
            snprintf(props, sizeof(props), "{\"extension\":\"%s\"}", ext ? ext : "");
            cbm_gbuf_upsert_node(existing, "File", basename, file_qn, rel, 0, 0, props);
            free(file_qn);
        }
    }

    ctx.build_decl_files = decl_files;
    ctx.build_decl_count = decl_count;
    /* The purge took the re-exports of unchanged barrels into re-parsed files
     * out of this graph, and they are re-linked only after the resolve: the
     * barrel walk reads them from the snapshot. No node stands in for another
     * here (standin_max_id 0). */
    cbm_delta_standin_src_t standin_src;
    int phase_rc = CBM_NOT_FOUND;
    if (cbm_delta_standin_src_init(&standin_src, NULL, project, edge_cap.items, edge_cap.count)) {
        ctx.load_standin_edges = cbm_delta_load_standin_edges;
        ctx.standin_ud = &standin_src;
        phase_rc = run_extract_resolve(&ctx, changed_files, ci, NULL);
        ctx.load_standin_edges = NULL;
    }
    cbm_delta_standin_src_free(&standin_src);
    if (phase_rc == 0) {
        phase_rc = cbm_pipeline_pass_k8s(&ctx, changed_files, ci);
    }
    if (phase_rc == 0) {
        phase_rc = cbm_pipeline_check_cancel(&ctx);
    }
    if (phase_rc == 0) {
        /* A Process node exists only as a SPAWNS target (pass_spawns.c,
         * pass_shell.c), an Image only through its DEPENDS_ON / USAGE edges
         * (pass_docker.c); neither carries a file: when the last file naming
         * one is gone, nothing else removes it -- a full index never makes
         * it. Nor a file-less Route (a call site's, pass_calls.c,
         * pass_shell.c) without its last caller and handler. This buffer
         * holds the whole graph. */
        (void)cbm_gbuf_delete_unreferenced(existing, "Process", SH_PROCESS_EDGES);
        (void)cbm_gbuf_delete_unreferenced(existing, "Image", DK_IMAGE_EDGES);
        cbm_pipeline_unlink_grpc_short_routes(existing);
        (void)cbm_gbuf_delete_edgeless(existing, "Route");
        phase_rc = run_postpasses(&ctx, changed_files, ci, project, true);
        cbm_pipeline_link_grpc_short_routes(existing);
    }

    /* Free ObjectScript tables built by pass_calls during run_extract_resolve. */
    if (ctx.return_type_table) {
        for (int i = 0; i < ctx.return_type_table->count; i++) {
            free((void *)ctx.return_type_table->entries[i].return_type);
        }
        free((void *)ctx.return_type_table);
        ctx.return_type_table = NULL;
    }
    if (ctx.macro_table) {
        free((void *)ctx.macro_table);
        ctx.macro_table = NULL;
    }
    incr_free_stored_namespaces(stored_ns, stored_ns_count);
    ctx.stored_namespaces = NULL;
    ctx.stored_namespace_count = 0;

    /* Parallel extraction builds the process-global package map. Match the
     * full pipeline's ownership boundary on both success and failure. */
    cbm_pkgmap_free(cbm_pipeline_get_pkgmap());
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_namespace_map_free(cbm_pipeline_get_nsmap());
    cbm_pipeline_set_nsmap(NULL);
    cbm_pxc_ts_barrels_publish(NULL);

    if (phase_rc != 0) {
        cbm_log_error("incremental.err", "phase", "extract_resolve", "rc", itoa_buf(phase_rc));
        free(changed_files);
        cbm_registry_free(registry);
        cbm_path_alias_collection_free(path_aliases);
        cbm_include_universe_free(include_universe);
        cbm_python_packages_free(python_packages);
        cbm_ht_free(indexed_files); /* keys borrowed from files */
        incr_free_edge_capture(&edge_cap);
        cbm_store_free_coverage(old_cov, old_cov_count);
        free_mode_skipped(mode_skipped, mode_skipped_count);
        cbm_gbuf_free(existing);
        cbm_arena_destroy(&decl_arena);
        legacy_doc_free(&legacy_doc);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* Doc-link rows: previous rows of the files not re-extracted, then this
     * run's. A failed carry-forward read is a failed doc-link layer. */
    cbm_doc_link_row_t *doc_rows = NULL;
    int doc_row_count = 0;
    bool doc_failed = false;
    {
        cbm_doc_link_row_t *fresh = NULL;
        int fresh_count = 0;
        bool ran = false;
        cbm_pipeline_take_doc_link_rows(p, &fresh, &fresh_count, &doc_failed, &ran);
        doc_failed = doc_failed || !ran || !legacy_doc.ok;
        if (cbm_doclinks_merge_rows(legacy_doc.old_rows, legacy_doc.old_count, legacy_doc.replaced,
                                    fresh, fresh_count, &doc_rows, &doc_row_count) != 0) {
            doc_failed = true;
        }
        cbm_doclinks_free_rows(fresh, fresh_count);
    }
    legacy_doc_free(&legacy_doc);

    /* Coverage rows (#963): merge = previous FAILURE rows for files NOT
     * re-extracted this run + this run's fresh entries (changed files replace
     * their old rows — a file that parses cleanly now simply contributes
     * nothing, so its stale flag dies here). By-design not_indexed_* rows are
     * NOT carried over: discovery runs completely on every route, so this
     * run's excluded dirs + ignored files are the fresh, authoritative set.
     * Rows for deleted files are pruned against file_hashes inside the
     * replace. Borrowed strings: old_cov and the pipeline own them past the
     * dump_and_persist call below. */
    cbm_file_error_t *run_errs = NULL;
    int run_err_count = 0;
    cbm_pipeline_get_file_errors(p, &run_errs, &run_err_count);
    char **run_excluded = NULL;
    int run_excluded_count = 0;
    cbm_pipeline_get_excluded(p, &run_excluded, &run_excluded_count);
    cbm_ignored_file_t *run_ignored = NULL;
    int run_ignored_count = 0;
    int run_ignored_total = 0;
    cbm_pipeline_get_ignored(p, &run_ignored, &run_ignored_count, &run_ignored_total);
    cbm_coverage_row_t *cov = NULL;
    int cov_n = 0;
    cbm_coverage_row_t *run_unresolved = NULL;
    int run_unresolved_count = 0;
    bool unresolved_complete = false;
    cbm_pipeline_get_unresolved_calls(p, &run_unresolved, &run_unresolved_count,
                                      &unresolved_complete);
    int cov_cap = old_cov_count + run_err_count + run_excluded_count + run_ignored_count +
                  run_unresolved_count;
    if (cov_cap > 0) {
        cov = (cbm_coverage_row_t *)malloc((size_t)cov_cap * sizeof(*cov));
    }
    bool coverage_rows_available = incremental_coverage_rows_available(cov_cap, cov);
    if (cov) {
        CBMHashTable *changed_set = cbm_ht_create(ci > 0 ? (size_t)ci * PAIR_LEN : CBM_SZ_64);
        for (int i = 0; i < ci; i++) {
            cbm_ht_set(changed_set, changed_files[i].rel_path, &changed_files[i]);
        }
        for (int i = 0; i < old_cov_count; i++) {
            bool by_design = old_cov[i].kind && strncmp(old_cov[i].kind, "not_indexed", 11) == 0;
            if (!by_design && old_cov[i].rel_path &&
                !cbm_ht_get(changed_set, old_cov[i].rel_path)) {
                cov[cov_n++] = old_cov[i];
            }
        }
        cbm_ht_free(changed_set);
        for (int i = 0; i < run_err_count; i++) {
            cov[cov_n].rel_path = run_errs[i].path;
            cov[cov_n].kind = run_errs[i].phase;
            cov[cov_n].detail = run_errs[i].reason;
            cov_n++;
        }
        for (int i = 0; i < run_unresolved_count; i++) {
            cov[cov_n++] = run_unresolved[i];
        }
        for (int i = 0; i < run_excluded_count; i++) {
            cov[cov_n].rel_path = run_excluded[i];
            cov[cov_n].kind = "not_indexed_dir";
            cov[cov_n].detail = "excluded subtree";
            cov_n++;
        }
        for (int i = 0; i < run_ignored_count; i++) {
            cov[cov_n].rel_path = run_ignored[i].rel_path;
            cov[cov_n].kind = "not_indexed_file";
            cov[cov_n].detail = run_ignored[i].reason;
            cov_n++;
        }
    }

    cbm_registry_free(registry);
    cbm_path_alias_collection_free(path_aliases);
    cbm_include_universe_free(include_universe);
    cbm_python_packages_free(python_packages);
    cbm_ht_free(indexed_files); /* keys borrowed from files */

    /* Re-link inbound cross-file edges that the purge orphaned. Runs after
     * re-resolution AND post-passes so the freshly re-created target nodes
     * exist and nothing downstream clobbers the restored edges; insert_edge
     * dedups, so any edge the resolver already recreated is a no-op. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    int relinked = incr_restore_inbound_edges(existing, &edge_cap);
    cbm_log_info("incremental.edge_relink", "relinked", itoa_buf(relinked), "captured",
                 itoa_buf(edge_cap.count), "elapsed_ms", itoa_buf((int)elapsed_ms(t)));
    incr_free_edge_capture(&edge_cap);
    cbm_pipeline_attribute_routes(existing);

    /* DATA_FLOWS with an end in a re-parsed file, which the purge dropped
     * (cbm_delta_data_flows on the closure route); this buffer holds the
     * whole graph, so the scoped phase 3 runs on it directly. Only after the
     * re-link: phase 3 makes no flow for a caller that also CALLS the
     * handler, and an unchanged caller's CALLS into a re-parsed handler is
     * back only now. The snapshot holds no DATA_FLOWS (incr_capture_inbound_edge),
     * so nothing restored above competes with these. A failure aborts the
     * update through the manifest check below. */
    cbm_clock_gettime(CLOCK_MONOTONIC, &t);
    bool flows_ok = cbm_pipeline_route_data_flows_scoped(existing, changed_files, ci) >= 0;
    (void)cbm_pipeline_tests_over_routes(existing);
    if (flows_ok) {
        cbm_log_info("pass.timing", "pass", "incr_data_flows", "elapsed_ms",
                     itoa_buf((int)elapsed_ms(t)));
    } else {
        cbm_log_error("incremental.err", "phase", "data_flows");
    }
    free(changed_files);

    cbm_file_hash_t *manifest = NULL;
    int manifest_count = 0;
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    cbm_pipeline_persist_test_run_before_final_manifest();
#endif
    int manifest_rc = flows_ok ? cbm_pipeline_build_fresh_semantic_manifest(p, project, &manifest,
                                                                            &manifest_count)
                               : 0;
    bool incr_manifest_equal = flows_ok && manifest_rc == 0 &&
                               cbm_pipeline_semantic_manifests_equal(
                                   baseline_manifest, baseline_count, manifest, manifest_count);
    if (!incr_manifest_equal && flows_ok && manifest_rc == 0 &&
        cbm_pipeline_manifests_equal_ignoring_git_context(baseline_manifest, baseline_count,
                                                          manifest, manifest_count) &&
        cbm_pipeline_align_manifest_git_context(manifest, manifest_count, baseline_manifest,
                                                baseline_count) == 0) {
        if (cbm_pipeline_upsert_branch_git_node(p, existing) > 0) {
            incr_manifest_equal = true;
        }
    }
    if (!flows_ok || !incr_manifest_equal) {
        if (flows_ok && manifest_rc == 0) {
            cbm_pipeline_log_manifest_diff("incremental_semantic_inputs_changed", baseline_manifest,
                                           baseline_count, manifest, manifest_count);
        }
        cbm_log_warn("incremental.abort", "reason",
                     flows_ok ? "semantic_inputs_changed" : "data_flows");
        cbm_pipeline_free_semantic_manifest(manifest, manifest_count);
        free(cov);
        cbm_store_free_coverage(old_cov, old_cov_count);
        free_mode_skipped(mode_skipped, mode_skipped_count);
        cbm_gbuf_free(existing);
        cbm_arena_destroy(&decl_arena);
        cbm_doclinks_free_rows(doc_rows, doc_row_count);
        return manifest_rc == CBM_DISCOVER_LIMIT_EXCEEDED ? CBM_PIPELINE_RESOURCE_LIMIT
                                                          : CBM_PIPELINE_ABORT_PRESERVE_DB;
    }

    /* Step 7: atomically publish the complete staged generation. */
    /* Record committed counts before dump_and_persist (whose dump frees the
     * gbuf node index, zeroing the count) so the #334 plausibility gate also
     * covers incremental reindexes, not just full ones. */
    cbm_pipeline_set_committed_counts(p, cbm_gbuf_node_count(existing),
                                      cbm_gbuf_edge_count(existing));
    int index_mode = cbm_pipeline_get_mode(p);
    cbm_coverage_meta_t coverage_meta = {
        .index_mode = incr_mode_name(index_mode),
        .recording_status =
            !coverage_rows_available
                ? "unavailable"
                : (run_ignored_total > run_ignored_count ? "truncated" : "complete"),
        .ignored_files_stored = run_ignored_count,
        .ignored_files_total = run_ignored_total,
        .coverage_version = CBM_SEMANTIC_INDEX_VERSION,
        .hash_records_complete = true,
        .unresolved_calls_complete = incremental_capture_complete(
            coverage_rows_available, unresolved_complete, retained_unresolved_complete),
        .indexed_checkout_sha = cbm_pipeline_indexed_checkout_sha(p),
    };
    /* Publish surfaces: the surviving previous rows plus this run's fresh
     * ones (closure route). The legacy test route publishes none — its
     * re-parsed files have no codec output, and publishing a stale row
     * would satisfy a future closure plan with yesterday's surface; an
     * empty table just routes the next incremental to a full rebuild. */
    legacy_doc_rows_t doc_out = {.rows = doc_rows, .count = doc_row_count, .failed = doc_failed};
    /* Doc candidates: the post-passes ran the semantic pass over the whole
     * rehydrated project, so this run's rows are complete. */
    int doc_cand_n = 0;
    const cbm_doc_candidate_t *doc_cands = cbm_pipeline_doc_candidates(p, &doc_cand_n);
    /* ADRs are not captured/re-applied here (sidecar store), so no adr argument. */
    int persist_rc = dump_and_persist(existing, db_path, project, cbm_pipeline_cancelled_ptr(p),
                                      manifest, manifest_count, cov, cov_n, &coverage_meta, NULL, 0,
                                      doc_out, doc_cands, doc_cand_n);
    cbm_doclinks_free_rows(doc_rows, doc_row_count);
    cbm_pipeline_free_semantic_manifest(manifest, manifest_count);
    free(cov);
    cbm_store_free_coverage(old_cov, old_cov_count);
    free_mode_skipped(mode_skipped, mode_skipped_count);
    cbm_gbuf_free(existing);
    cbm_arena_destroy(&decl_arena);

    cbm_log_info("incremental.done", "elapsed_ms", itoa_buf((int)elapsed_ms(t0)));
    return persist_rc;
}
