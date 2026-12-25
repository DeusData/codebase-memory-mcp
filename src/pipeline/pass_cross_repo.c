/*
 * pass_cross_repo.c — Cross-repo intelligence: match Routes, Channels, and
 * async topics across indexed projects to create CROSS_* edges.
 *
 * For each HTTP_CALLS/ASYNC_CALLS edge in the source project, looks up the
 * target Route QN in other project DBs. For each Channel node with EMITS
 * edges, looks for matching LISTENS_ON in other projects (and vice versa).
 * For each Go import, looks for the one project that declares its module.
 *
 * Edges are written bidirectionally: both source and target project DBs
 * get a CROSS_* edge so the link is visible from either side.
 */
#include "pipeline/pass_cross_repo.h"
#include "pipeline/pipeline_internal.h" // cbm_route_canon_path
#include "pipeline/doc_links.h"
#include "pipeline/go_modules.h"
#include "foundation/constants.h"
#include "foundation/dyn_array.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/json_writer.h"
#include "foundation/str_util.h"

#include <sqlite3/sqlite3.h>
#include <yyjson/yyjson.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ── Constants ───────────────────────────────────────────────────── */

enum {
    CR_PATH_BUF = 4096,
    CR_QN_BUF = 768,
    CR_PROPS_BUF = 2048,
    CR_DB_EXT_LEN = 3, /* strlen(".db") */
    CR_INIT_CAP = 32,
    CR_MAX_PROJECTS = 4096,
    CR_MAX_CACHE_ENTRIES = 16384,
    CR_COL_3 = 3,
    CR_COL_4 = 4,
    CR_COL_5 = 5,
    CR_SCHEME_SKIP = 3,      /* strlen("://") */
    CR_ROUTE_PREFIX_LEN = 9, /* strlen("__route__") */
    CR_ANY_LEN = 3,          /* strlen("ANY") */
};

#define CR_MS_PER_SEC 1000.0
#define CR_NS_PER_MS 1000000.0

typedef enum {
    CR_RUN_OK = 0,
    CR_RUN_FAILED,
    CR_RUN_CANCELLED,
} cr_run_status_t;

/* A CROSS_* edge to write, with the far ends found for it so far, each as the
 * properties build_cross_props writes. */
typedef struct {
    cbm_store_t *store;
    const char *project; /* borrowed: outlives the matcher, as `type` does */
    const char *type;
    int64_t from_id;
    int64_t to_id;
    char *key; /* of cr_pending_t.by_key */
    CBM_DYN_ARRAY(char *) far_ends;
} cr_pending_edge_t;

/* The edges of one matcher, in the order they were found. They are written when
 * it ends (cr_match_finish), each once: a handler has one edge for all its
 * callers, and adding them one by one read and wrote the whole list each time. */
typedef struct {
    CBM_DYN_ARRAY(cr_pending_edge_t) edges;
    CBMHashTable *by_key; /* key -> index in `edges`, plus one */
} cr_pending_t;

typedef struct {
    const atomic_int *cancelled;
    bool cancellation_observed;
    bool mutated;
    cr_pending_t pending;
} cr_run_context_t;

static CBM_TLS cbm_cross_repo_after_insert_test_hook_t cr_after_insert_test_hook = NULL;
static CBM_TLS void *cr_after_insert_test_context = NULL;

void cbm_cross_repo_set_after_insert_hook_for_tests(cbm_cross_repo_after_insert_test_hook_t hook,
                                                    void *context) {
    cr_after_insert_test_hook = hook;
    cr_after_insert_test_context = context;
}

typedef struct {
    int count;
    cr_run_status_t status;
} cr_match_result_t;

static bool cr_cancel_requested(cr_run_context_t *ctx) {
    if (!ctx) {
        return false;
    }
    if (!ctx->cancellation_observed && ctx->cancelled &&
        atomic_load_explicit(ctx->cancelled, memory_order_acquire) != 0) {
        ctx->cancellation_observed = true;
    }
    return ctx->cancellation_observed;
}

static bool cr_pending_write(cr_run_context_t *ctx);
static void cr_pending_clear(cr_pending_t *pending);

/* End a matcher that found `count` links: write its edges, or none of them when
 * it failed or was cancelled. */
static cr_match_result_t cr_match_finish(cr_run_context_t *ctx, int count, bool failed) {
    bool written = !failed && !cr_cancel_requested(ctx) && cr_pending_write(ctx);
    cr_pending_clear(&ctx->pending);
    failed = failed || (!written && !cr_cancel_requested(ctx));
    cr_match_result_t result = {
        .count = written ? count : 0,
        .status =
            failed ? CR_RUN_FAILED : (cr_cancel_requested(ctx) ? CR_RUN_CANCELLED : CR_RUN_OK),
    };
    return result;
}

/* TLS buffer for integer-to-string in log calls. */
static CBM_TLS char cr_ibuf[CBM_SZ_32];
static const char *cr_itoa(int v) {
    snprintf(cr_ibuf, sizeof(cr_ibuf), "%d", v);
    return cr_ibuf;
}

/* ── Helpers ─────────────────────────────────────────────────────── */

static const char *cr_cache_dir(void) {
    const char *dir = cbm_resolve_cache_dir();
    return dir ? dir : cbm_shared_tmpdir();
}

static bool cr_db_path(const char *project, char *buf, size_t bufsz) {
    if (!project || !cbm_validate_project_name(project)) {
        return false;
    }
    int written = snprintf(buf, bufsz, "%s/%s.db", cr_cache_dir(), project);
    return written > 0 && (size_t)written < bufsz;
}

static int cr_project_compare(const void *left, const void *right) {
    const char *const *left_project = left;
    const char *const *right_project = right;
    return strcmp(*left_project, *right_project);
}

static bool cr_store_has_exact_project(cbm_store_t *store, const char *project) {
    cbm_project_t *projects = NULL;
    int count = 0;
    if (!store || !cbm_store_check_integrity(store) ||
        cbm_store_list_projects(store, &projects, &count) != CBM_STORE_OK) {
        cbm_store_free_projects(projects, count);
        return false;
    }
    /* Ignore internal shadow projects ("<name>::missed" miss-graph rows): they
     * live in the SAME db as the primary project, so any project that has ever
     * recorded a parse miss carries two rows. Requiring count == 1 over ALL rows
     * therefore made such a project unresolvable as source AND as target, and
     * cross-repo reported it as not indexed when it plainly was (#1609). This is
     * the same defect mcp.c fixed for list_projects in #1044; this site never
     * learned it.
     *
     * The single-primary requirement itself is kept: it is what proves this db
     * belongs to the project we were asked about, rather than being a shared or
     * mislabelled store. Only the shadow rows stop counting toward it. */
    int primary_count = 0;
    bool primary_matches = false;
    for (int i = 0; i < count; i++) {
        const char *name = projects[i].name;
        if (name && name[0] && !strstr(name, "::")) {
            primary_count++;
            primary_matches = strcmp(name, project) == 0;
        }
    }
    bool matches = primary_count == 1 && primary_matches;
    cbm_store_free_projects(projects, count);
    return matches;
}

typedef enum {
    CR_PROJECT_USABLE = 0,
    CR_PROJECT_MISSING, /* no store, or the store is not exactly this project */
    CR_PROJECT_LEGACY,  /* exact project, but a pre-#768 schema (reindex required) */
} cr_project_state_t;

/* Classify `project` as a cross-repo input: usable when its store holds
 * exactly that project AND carries the schema the read-write open in
 * cr_open_existing_project requires. Checking only the first let a pre-#768
 * store (still readable, so list_projects shows it) pass validation and the
 * ["*"] enumeration, then abort the whole run at its write open — after the
 * source's previous CROSS_* generation had already been deleted. The probe is
 * read-only, so the legacy store is left untouched for its reindex. (#2133) */
static cr_project_state_t cr_project_state(const char *project) {
    char path[CR_PATH_BUF];
    if (!cr_db_path(project, path, sizeof(path))) {
        return CR_PROJECT_MISSING;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    cr_project_state_t state =
        cr_store_has_exact_project(store, project) ? CR_PROJECT_USABLE : CR_PROJECT_MISSING;
    if (state == CR_PROJECT_USABLE && !cbm_store_edges_schema_current(store)) {
        cbm_log_warn("cross_repo.project_unusable", "project", project, "reason",
                     "pre_768_schema_reindex_required");
        state = CR_PROJECT_LEGACY;
    }
    cbm_store_close(store);
    return state;
}

static bool cr_project_exists(const char *project) {
    return cr_project_state(project) == CR_PROJECT_USABLE;
}

static cbm_store_t *cr_open_existing_project(const char *project) {
    char path[CR_PATH_BUF];
    if (!cr_db_path(project, path, sizeof(path))) {
        return NULL;
    }
    cbm_store_t *store = cbm_store_open_path_existing(path);
    if (!cr_store_has_exact_project(store, project)) {
        cbm_store_close(store);
        return NULL;
    }
    return store;
}

/* Parse a stored properties_json blob. Properties hold source text as its
 * bytes, which need not be UTF-8. NULL (treated as "no properties") when the
 * blob is absent or unparseable; release with yyjson_doc_free. */
static yyjson_doc *cr_props_parse(const char *props) {
    return props ? yyjson_read(props, strlen(props), YYJSON_READ_ALLOW_INVALID_UNICODE) : NULL;
}

/* Copy the string property `key` of a parsed properties document into buf,
 * with its escapes decoded. Returns true if found: a non-empty string with no
 * NUL that fits buf. buf is emptied otherwise, so an over-long value is a
 * miss rather than a truncated value that could match the wrong route. A raw
 * strstr/strchr scan stopped at an escaped quote and left a dangling
 * backslash behind (#3266). */
static bool cr_props_str(yyjson_doc *doc, const char *key, char *buf, size_t bufsz) {
    yyjson_val *val = yyjson_obj_get(yyjson_doc_get_root(doc), key);
    const char *str = yyjson_get_str(val);
    size_t len = yyjson_get_len(val);
    if (!str || len == 0 || len >= bufsz || memchr(str, '\0', len)) {
        buf[0] = '\0';
        return false;
    }
    memcpy(buf, str, len + SKIP_ONE);
    return true;
}

/* Build CROSS_* edge properties JSON. Every value is escaped by the writer:
 * names, paths and URLs come from indexed source and may hold quotes or
 * backslashes, and a malformed blob fails the insert (the edges table derives
 * generated columns via json_extract). The result is heap-allocated with no
 * size limit; release it with cbm_free(CBM_MEM_CLASS_OTHER, ...). NULL on
 * allocation failure. (#3266) */
static char *build_cross_props(const char *target_project, const char *target_function,
                               const char *target_file, const char *url_or_channel,
                               const char *extra_key, const char *extra_val) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    char *json = NULL;
    if (root) {
        yyjson_mut_doc_set_root(doc, root);
        bool ok = yyjson_mut_obj_add_str(doc, root, "target_project",
                                         target_project ? target_project : "") &&
                  yyjson_mut_obj_add_str(doc, root, "target_function",
                                         target_function ? target_function : "") &&
                  yyjson_mut_obj_add_str(doc, root, "target_file", target_file ? target_file : "");
        if (ok && url_or_channel && url_or_channel[0]) {
            ok = yyjson_mut_obj_add_str(doc, root, extra_key ? extra_key : "url_path",
                                        url_or_channel);
        }
        if (ok && extra_val && extra_val[0]) {
            ok = yyjson_mut_obj_add_str(doc, root, extra_key ? "transport" : "method", extra_val);
        }
        json = ok ? cbm_json_write_text(doc, cbm_json_writer_allocator(), NULL) : NULL;
    }
    yyjson_mut_doc_free(doc);
    return json;
}

static const char *const cr_edge_types[] = {
    "CROSS_HTTP_CALLS",    "CROSS_ASYNC_CALLS", "CROSS_CHANNEL", "CROSS_GRPC_CALLS",
    "CROSS_GRAPHQL_CALLS", "CROSS_TRPC_CALLS",  "CROSS_IMPORTS",
};

/* Properties of the nodes this pass adds to a graph, always with an edge: what
 * stands there for something of another project. */
#define CR_STAND_IN_PROPS "{\"source\":\"cross_repo\",\"external\":true}"

/* Delete the stand-ins no edge reaches any more. */
static bool delete_unused_stand_ins(cbm_store_t *store, const char *project,
                                    cr_run_context_t *ctx) {
    struct sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db,
                           "DELETE FROM nodes WHERE project = ?1 AND label = 'Package' "
                           "AND properties = '" CR_STAND_IN_PROPS "' "
                           "AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.source_id = nodes.id) "
                           "AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target_id = nodes.id)",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return false;
    }
    bool ok = sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK &&
              sqlite3_step(s) == SQLITE_DONE;
    ctx->mutated = ctx->mutated || (ok && sqlite3_changes(db) > 0);
    return sqlite3_finalize(s) == SQLITE_OK && ok;
}

/* Delete all CROSS_* edges for a project from a store. Cancellation is checked
 * before every destructive statement so a pre-cancelled request never erases
 * the previous generation. */
static cr_run_status_t delete_cross_edges(cbm_store_t *store, const char *project,
                                          cr_run_context_t *ctx) {
    struct sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CR_RUN_FAILED;
    }
    for (size_t i = 0; i < sizeof(cr_edge_types) / sizeof(cr_edge_types[0]); i++) {
        if (cr_cancel_requested(ctx)) {
            return CR_RUN_CANCELLED;
        }
        int changes_before = sqlite3_total_changes(db);
        if (cbm_store_delete_edges_by_type(store, project, cr_edge_types[i]) != CBM_STORE_OK) {
            return CR_RUN_FAILED;
        }
        if (sqlite3_total_changes(db) > changes_before) {
            ctx->mutated = true;
        }
    }
    if (cr_cancel_requested(ctx)) {
        return CR_RUN_CANCELLED;
    }
    return delete_unused_stand_ins(store, project, ctx) ? CR_RUN_OK : CR_RUN_FAILED;
}

/* One far end of a CROSS_* edge: the properties build_cross_props writes for it. */
typedef struct {
    char *text;
    int rank; /* cr_target_rank */
} cr_target_t;

typedef struct {
    cr_target_t *items;
    int count;
    bool failed; /* out of memory, or unreadable properties */
} cr_targets_t;

static void cr_targets_free(cr_targets_t *t) {
    for (int i = 0; i < t->count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, t->items[i].text);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, t->items);
}

/* 1 for a far end in a .proto file: the declaration of an rpc, which goes
 * after the code that serves it. */
static int cr_target_rank(yyjson_val *one) {
    const char *file = yyjson_get_str(yyjson_obj_get(one, "target_file"));
    size_t len = file ? strlen(file) : 0;
    return len > strlen(".proto") && strcmp(file + len - strlen(".proto"), ".proto") == 0;
}

/* The code before a .proto (cr_target_rank), else in text order. */
static int cr_target_cmp(const void *left, const void *right) {
    const cr_target_t *a = left;
    const cr_target_t *b = right;
    return a->rank != b->rank ? a->rank - b->rank : strcmp(a->text, b->text);
}

/* Put the far ends in their fixed order, each once. */
static void cr_targets_sort(cr_targets_t *t) {
    if (t->count > SKIP_ONE) {
        qsort(t->items, (size_t)t->count, sizeof(*t->items), cr_target_cmp);
    }
    int kept = 0;
    for (int i = 0; i < t->count; i++) {
        if (kept > 0 && strcmp(t->items[kept - SKIP_ONE].text, t->items[i].text) == 0) {
            cbm_free(CBM_MEM_CLASS_OTHER, t->items[i].text);
        } else {
            t->items[kept++] = t->items[i];
        }
    }
    t->count = kept;
}

/* Add the far ends in the edge properties `props`, except those in project
 * `without` (NULL: all). cr_targets_sort gives the list its order. */
static void cr_targets_read(cr_targets_t *t, const char *props, const char *without) {
    yyjson_doc *doc = cr_props_parse(props);
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *list = yyjson_obj_get(root, "targets");
    size_t count = list ? yyjson_arr_size(list) : (root ? 1U : 0U);
    cr_target_t *grown = count > 0 && !t->failed
                             ? cbm_realloc(CBM_MEM_CLASS_OTHER, t->items,
                                           ((size_t)t->count + count) * sizeof(*t->items))
                             : NULL;
    t->items = grown ? grown : t->items;
    t->failed = t->failed || !grown;
    yyjson_val *one = list ? yyjson_arr_get_first(list) : root;
    for (size_t i = 0; i < count && !t->failed; i++, one = unsafe_yyjson_get_next(one)) {
        const char *project = yyjson_get_str(yyjson_obj_get(one, "target_project"));
        if (without && project && strcmp(project, without) == 0) {
            continue;
        }
        char *text = yyjson_val_write_opts(one, YYJSON_WRITE_ALLOW_INVALID_UNICODE,
                                           cbm_json_writer_allocator(), NULL, NULL);
        if (text) {
            t->items[t->count++] = (cr_target_t){.text = text, .rank = cr_target_rank(one)};
        } else {
            t->failed = true;
        }
    }
    yyjson_doc_free(doc);
}

/* Copy `text` without its terminator to `at`; returns the end of the copy. */
static char *cr_text_append(char *at, const char *text) {
    size_t len = strlen(text);
    memcpy(at, text, len);
    return at + len;
}

/* The properties of an edge with these far ends: those of the first one, and
 * `targets` with all of them when there are several. */
static char *cr_targets_props(const cr_targets_t *t) {
    static const char open[] = ",\"targets\":[";
    if (t->failed || t->count == 0) {
        return NULL;
    }
    size_t size = strlen(t->items[0].text) + sizeof(open) + PAIR_LEN;
    for (int i = 0; i < t->count; i++) {
        size += strlen(t->items[i].text) + SKIP_ONE;
    }
    char *out = cbm_alloc(CBM_MEM_CLASS_OTHER, size);
    if (!out) {
        return NULL;
    }
    char *end = cr_text_append(out, t->items[0].text);
    if (t->count > SKIP_ONE) {
        end--; /* reopen the object */
        for (int i = 0; i < t->count; i++) {
            end = cr_text_append(end, i ? "," : open);
            end = cr_text_append(end, t->items[i].text);
        }
        end = cr_text_append(end, "]}");
    }
    *end = '\0';
    return out;
}

/* Replace the properties of edge `id`, or delete it when `props` is NULL. */
static bool cr_edge_rewrite(struct sqlite3 *db, int64_t id, const char *props) {
    sqlite3_stmt *s = NULL;
    bool ok = sqlite3_prepare_v2(db,
                                 props ? "UPDATE edges SET properties = ?2 WHERE id = ?1"
                                       : "DELETE FROM edges WHERE id = ?1",
                                 CBM_NOT_FOUND, &s, NULL) == SQLITE_OK &&
              sqlite3_bind_int64(s, SKIP_ONE, id) == SQLITE_OK &&
              (!props ||
               sqlite3_bind_text(s, PAIR_LEN, props, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK) &&
              sqlite3_step(s) == SQLITE_DONE;
    return sqlite3_finalize(s) == SQLITE_OK && ok;
}

/* Remove what the CROSS_* edges of `project` say about the project `other`, and
 * the stand-ins left without an edge, so that matching the pair again leaves
 * nothing of an earlier run. In one transaction: a project can have thousands of
 * links to the other one, and a cancelled run keeps them all. */
static cr_run_status_t cr_forget_project(cbm_store_t *store, const char *project, const char *other,
                                         cr_run_context_t *ctx) {
    struct sqlite3 *db = cbm_store_get_db(store);
    if (!db || cbm_store_begin(store) != CBM_STORE_OK) {
        return CR_RUN_FAILED;
    }
    bool ok = true;
    bool changed = false;
    for (size_t i = 0; ok && i < sizeof(cr_edge_types) / sizeof(cr_edge_types[0]); i++) {
        sqlite3_stmt *s = NULL;
        ok = sqlite3_prepare_v2(db,
                                "SELECT id, properties FROM edges WHERE project = ?1 AND type = ?2 "
                                "AND instr(properties, ?3) > 0 ORDER BY id",
                                CBM_NOT_FOUND, &s, NULL) == SQLITE_OK &&
             sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK &&
             sqlite3_bind_text(s, PAIR_LEN, cr_edge_types[i], CBM_NOT_FOUND, SQLITE_STATIC) ==
                 SQLITE_OK &&
             sqlite3_bind_text(s, CR_COL_3, other, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK;
        int step_rc = SQLITE_DONE;
        while (ok && !cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
            const char *props = (const char *)sqlite3_column_text(s, SKIP_ONE);
            cr_targets_t kept = {0};
            cr_targets_read(&kept, props, other);
            cr_targets_sort(&kept);
            char *left = cr_targets_props(&kept);
            if (kept.failed || (kept.count > 0 && !left)) {
                ok = false;
            } else if (!left || strcmp(left, props) != 0) {
                ok = cr_edge_rewrite(db, sqlite3_column_int64(s, 0), left);
                changed = true;
            }
            cbm_free(CBM_MEM_CLASS_OTHER, left);
            cr_targets_free(&kept);
        }
        ok = sqlite3_finalize(s) == SQLITE_OK && ok &&
             (step_rc == SQLITE_DONE || cr_cancel_requested(ctx));
    }
    const bool cancelled = cr_cancel_requested(ctx);
    ok = ok && (cancelled || (delete_unused_stand_ins(store, project, ctx) &&
                              cbm_store_commit(store) == CBM_STORE_OK));
    if (!ok || cancelled) {
        (void)cbm_store_rollback(store);
        return ok ? CR_RUN_CANCELLED : CR_RUN_FAILED;
    }
    ctx->mutated = ctx->mutated || changed;
    return CR_RUN_OK;
}

/* The key of an edge in cr_pending_t.by_key. A matcher writes edges of one type,
 * into the caller's store and the server's. */
static void cr_pending_key(char *key, size_t size, const cbm_store_t *store, int64_t from_id,
                           int64_t to_id) {
    snprintf(key, size, "%p %lld %lld", (const void *)store, (long long)from_id, (long long)to_id);
}

/* Whether the matcher has noted this edge already. */
static bool cr_pending_has(const cr_pending_t *pending, const cbm_store_t *store, int64_t from_id,
                           int64_t to_id) {
    char key[CBM_SZ_128];
    cr_pending_key(key, sizeof(key), store, from_id, to_id);
    return pending->by_key && cbm_ht_get(pending->by_key, key) != NULL;
}

/* Note a far end of a CROSS_* edge for cr_match_finish to write. False when the
 * run is cancelled or out of memory. */
static bool cr_pending_add(cbm_store_t *store, const char *project, int64_t from_id, int64_t to_id,
                           const char *type, const char *props, cr_run_context_t *ctx) {
    cr_pending_t *pending = &ctx->pending;
    if (cr_cancel_requested(ctx)) {
        return false;
    }
    if (!pending->by_key) {
        pending->by_key = cbm_ht_create(0);
    }
    char key[CBM_SZ_128];
    cr_pending_key(key, sizeof(key), store, from_id, to_id);
    uintptr_t at = pending->by_key ? (uintptr_t)cbm_ht_get(pending->by_key, key) : 0;
    if (at == 0) {
        cr_pending_edge_t edge = {
            .store = store,
            .project = project,
            .type = type,
            .from_id = from_id,
            .to_id = to_id,
            .key = pending->by_key ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, key) : NULL,
        };
        int before = pending->edges.count;
        if (edge.key) {
            cbm_da_push(&pending->edges, edge);
        }
        if (pending->edges.count == before) {
            cbm_free(CBM_MEM_CLASS_OTHER, edge.key);
            return false;
        }
        at = (uintptr_t)pending->edges.count;
        (void)cbm_ht_set(pending->by_key, edge.key, (void *)at);
    }
    cr_pending_edge_t *edge = &pending->edges.items[at - SKIP_ONE];
    int before = edge->far_ends.count;
    char *copy = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, props);
    if (copy) {
        cbm_da_push_min(&edge->far_ends, copy, SKIP_ONE);
    }
    if (edge->far_ends.count == before) {
        cbm_free(CBM_MEM_CLASS_OTHER, copy);
        return false;
    }
    return true;
}

static void cr_pending_clear(cr_pending_t *pending) {
    for (int i = 0; i < pending->edges.count; i++) {
        cr_pending_edge_t *edge = &pending->edges.items[i];
        for (int k = 0; k < edge->far_ends.count; k++) {
            cbm_free(CBM_MEM_CLASS_OTHER, edge->far_ends.items[k]);
        }
        cbm_da_free(&edge->far_ends);
        cbm_free(CBM_MEM_CLASS_OTHER, edge->key);
    }
    cbm_da_free(&pending->edges);
    cbm_ht_free(pending->by_key);
    pending->by_key = NULL;
}

/* Write one CROSS_* edge. The edges table is UNIQUE(source_id, target_id,
 * type), and a handler has one edge to its Route whoever calls it, so the far
 * ends join those of the edge that is there. A pair reached again, from the
 * other direction or on a repeat run, changes nothing. (#523) */
static bool cr_write_edge(const cr_pending_edge_t *edge) {
    struct sqlite3 *db = cbm_store_get_db(edge->store);
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db,
                           "SELECT id, properties FROM edges WHERE source_id = ?1 "
                           "AND target_id = ?2 AND type = ?3",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_int64(s, SKIP_ONE, edge->from_id);
    sqlite3_bind_int64(s, PAIR_LEN, edge->to_id);
    sqlite3_bind_text(s, CR_COL_3, edge->type, CBM_NOT_FOUND, SQLITE_STATIC);
    int64_t id = 0;
    cr_targets_t targets = {0};
    if (sqlite3_step(s) == SQLITE_ROW) {
        id = sqlite3_column_int64(s, 0);
        cr_targets_read(&targets, (const char *)sqlite3_column_text(s, SKIP_ONE), NULL);
    }
    bool ok = sqlite3_finalize(s) == SQLITE_OK;
    char *merged = NULL;
    if (ok && (id > 0 || edge->far_ends.count > SKIP_ONE)) {
        for (int i = 0; i < edge->far_ends.count; i++) {
            cr_targets_read(&targets, edge->far_ends.items[i], NULL);
        }
        cr_targets_sort(&targets);
        merged = cr_targets_props(&targets);
        ok = merged != NULL;
    }
    cr_targets_free(&targets);
    if (ok && id > 0) {
        ok = cr_edge_rewrite(db, id, merged);
    } else if (ok) {
        cbm_edge_t added = {
            .project = edge->project,
            .source_id = edge->from_id,
            .target_id = edge->to_id,
            .type = edge->type,
            .properties_json = merged ? merged : edge->far_ends.items[0],
        };
        ok = cbm_store_insert_edge(edge->store, &added) > 0;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, merged);
    return ok;
}

/* Write the edges of a matcher into the caller's store and the server's, in one
 * transaction each. Both commit once every edge is written, so an edge that
 * fails in one store leaves no link on the other side alone. */
static bool cr_pending_write(cr_run_context_t *ctx) {
    const cr_pending_t *pending = &ctx->pending;
    cbm_store_t *begun[PAIR_LEN] = {NULL, NULL};
    int begun_count = 0;
    bool ok = true;
    for (int i = 0; ok && i < pending->edges.count; i++) {
        const cr_pending_edge_t *edge = &pending->edges.items[i];
        if (edge->store != begun[0] && edge->store != begun[SKIP_ONE]) {
            ok = begun_count < PAIR_LEN && cbm_store_begin(edge->store) == CBM_STORE_OK;
            if (ok) {
                begun[begun_count++] = edge->store;
            }
        }
        ok = ok && cr_write_edge(edge);
    }
    for (int i = 0; i < begun_count; i++) {
        ok = ok && cbm_store_commit(begun[i]) == CBM_STORE_OK;
        if (ok) {
            ctx->mutated = true;
        } else {
            (void)cbm_store_rollback(begun[i]);
        }
    }
    for (int i = 0; ok && cr_after_insert_test_hook && i < pending->edges.count; i++) {
        const cr_pending_edge_t *edge = &pending->edges.items[i];
        cr_after_insert_test_hook(edge->project, edge->type, cr_after_insert_test_context);
    }
    return ok;
}

/* Strip "scheme://host[:port]" from a stored HTTP_CALLS url, returning the
 * path. url_path property values are stored raw from the call's first string
 * argument, so they can be full URLs ("scheme://host:port/v2/x") — and
 * cbm_route_canon_path only canonicalizes placeholder syntax, never strips
 * authorities. Returns "/" for a URL with no path after the host (a request
 * against the bare base URL targets the root route). (#523) */
static const char *cr_url_path(const char *url) {
    if (!url) {
        return url;
    }
    const char *scheme_end = strstr(url, "://");
    if (!scheme_end) {
        return url; /* already a bare path */
    }
    const char *path_start = strchr(scheme_end + CR_SCHEME_SKIP, '/');
    return path_start ? path_start : "/";
}

/* Look up a node's name and file_path by id. */
static bool lookup_node_info(struct sqlite3 *db, int64_t node_id, char *name_out, size_t name_sz,
                             char *file_out, size_t file_sz) {
    name_out[0] = '\0';
    file_out[0] = '\0';
    if (!db) {
        return false;
    }
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, "SELECT name, file_path FROM nodes WHERE id = ?1", CBM_NOT_FOUND,
                           &st, NULL) != SQLITE_OK) {
        return false;
    }
    if (sqlite3_bind_int64(st, SKIP_ONE, node_id) != SQLITE_OK) {
        sqlite3_finalize(st);
        return false;
    }
    int step_rc = sqlite3_step(st);
    if (step_rc == SQLITE_ROW) {
        const char *nm = (const char *)sqlite3_column_text(st, 0);
        const char *fp = (const char *)sqlite3_column_text(st, SKIP_ONE);
        if (nm) {
            snprintf(name_out, name_sz, "%s", nm);
        }
        if (fp) {
            snprintf(file_out, file_sz, "%s", fp);
        }
    }
    int finalize_rc = sqlite3_finalize(st);
    return (step_rc == SQLITE_ROW || step_rc == SQLITE_DONE) && finalize_rc == SQLITE_OK;
}

/* ── Phase A: HTTP Route matching ────────────────────────────────── */

/* Find a Route node in target_store by QN and return the handler function's
 * node id, name, and file_path via HANDLES edges. Returns 0 if not found. The
 * code that serves a gRPC rpc goes before its .proto declaration; `declared`,
 * when given, is set when there is only the declaration. */
static int64_t find_route_handler(cbm_store_t *target_store, const char *route_qn,
                                  char *handler_name, size_t name_sz, char *handler_file,
                                  size_t file_sz, bool *declared, bool *failed) {
    *failed = false;
    handler_name[0] = '\0';
    handler_file[0] = '\0';
    struct sqlite3 *db = cbm_store_get_db(target_store);
    if (!db) {
        *failed = true;
        return 0;
    }

    /* Find Route node by QN */
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(
            db, "SELECT id FROM nodes WHERE qualified_name = ?1 AND label = 'Route' LIMIT 1",
            CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        *failed = true;
        return 0;
    }
    if (sqlite3_bind_text(s, SKIP_ONE, route_qn, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(s);
        *failed = true;
        return 0;
    }
    int64_t route_id = 0;
    int step_rc = sqlite3_step(s);
    if (step_rc == SQLITE_ROW) {
        route_id = sqlite3_column_int64(s, 0);
    } else if (step_rc != SQLITE_DONE) {
        *failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        *failed = true;
    }
    if (*failed || route_id == 0) {
        return 0;
    }

    /* Follow HANDLES edge to find the handler function */
    if (sqlite3_prepare_v2(db,
                           "SELECT n.id, n.name, n.file_path,"
                           " instr(e.properties, '\"via\":\"proto_') > 0 AS declared FROM edges e "
                           "JOIN nodes n ON n.id = e.source_id "
                           "WHERE e.target_id = ?1 AND e.type = 'HANDLES' "
                           "ORDER BY declared, e.id LIMIT 1",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        *failed = true;
        return 0;
    }
    if (sqlite3_bind_int64(s, SKIP_ONE, route_id) != SQLITE_OK) {
        sqlite3_finalize(s);
        *failed = true;
        return 0;
    }
    int64_t handler_id = 0;
    step_rc = sqlite3_step(s);
    if (step_rc == SQLITE_ROW) {
        handler_id = sqlite3_column_int64(s, 0);
        const char *n = (const char *)sqlite3_column_text(s, SKIP_ONE);
        const char *f = (const char *)sqlite3_column_text(s, PAIR_LEN);
        if (n) {
            snprintf(handler_name, name_sz, "%s", n);
        }
        if (f) {
            snprintf(handler_file, file_sz, "%s", f);
        }
        if (declared) {
            *declared = sqlite3_column_int(s, PAIR_LEN + SKIP_ONE) != 0;
        }
    } else if (step_rc != SQLITE_DONE) {
        *failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        *failed = true;
    }
    return handler_id;
}

/* Segment-wise match of a concrete path against a route template path, where a
 * "{...}" segment in the template matches any single non-empty concrete
 * segment. Both inputs are bare paths (no method prefix, no authority).
 * Leading/trailing slashes are insignificant. Returns true on a full match. */
static bool cr_path_matches_template(const char *concrete, const char *templ) {
    const char *c = concrete;
    const char *t = templ;
    while (*c && *t) {
        if (*c == '/') {
            c++;
        }
        if (*t == '/') {
            t++;
        }
        const char *cseg = c;
        while (*c && *c != '/') {
            c++;
        }
        const char *tseg = t;
        while (*t && *t != '/') {
            t++;
        }
        size_t clen = (size_t)(c - cseg);
        size_t tlen = (size_t)(t - tseg);
        bool t_is_param = (tlen >= PAIR_LEN && tseg[0] == '{' && tseg[tlen - 1] == '}');
        if (!t_is_param) {
            if (clen != tlen || strncmp(cseg, tseg, clen) != 0) {
                return false;
            }
        } else if (clen == 0) {
            return false; /* a parameter never matches an empty segment */
        }
    }
    while (*c == '/') {
        c++;
    }
    while (*t == '/') {
        t++;
    }
    return *c == '\0' && *t == '\0';
}

/* Fallback for when the exact route-QN lookup misses: a concrete client path
 * ("/v2/orders/123") never exact-matches a templated route QN
 * ("__route__GET__/v2/orders/{}"). Enumerate the target store's Route nodes
 * and segment-match the concrete path against each template. On a match, copy
 * the route QN into out_qn and return the handler id; returns 0 on no match.
 *
 * COST: this scans every Route node of the target project once per unmatched
 * HTTP_CALLS edge — O(calls × routes) per project pair. It only runs for edges
 * the exact lookup missed; no row count stops a scan (a cap decided which
 * calls were matched at all); revisit with a prepared template index if
 * cross-repo matching ever shows up in profiles. (#523) */
static int64_t find_route_handler_fuzzy(cbm_store_t *target_store, const char *concrete_path,
                                        const char *method, char *out_qn, size_t out_qn_sz,
                                        char *handler_name, size_t name_sz, char *handler_file,
                                        size_t file_sz, bool *failed, cr_run_context_t *ctx) {
    *failed = false;
    struct sqlite3 *db = cbm_store_get_db(target_store);
    if (!db || !concrete_path || !concrete_path[0]) {
        if (!db) {
            *failed = true;
        }
        return 0;
    }
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db, "SELECT qualified_name FROM nodes WHERE label = 'Route' ORDER BY id",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        *failed = true;
        return 0;
    }
    int64_t found = 0;
    int step_rc = SQLITE_DONE;
    while (!cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *qn = (const char *)sqlite3_column_text(s, 0);
        if (!qn || strncmp(qn, "__route__", CR_ROUTE_PREFIX_LEN) != 0) {
            continue;
        }
        /* Split "__route__<METHOD>__<path>" */
        const char *rest = qn + CR_ROUTE_PREFIX_LEN;
        const char *sep = strstr(rest, "__");
        if (!sep) {
            continue;
        }
        size_t mlen = (size_t)(sep - rest);
        const char *rpath = sep + PAIR_LEN;
        /* Method gate: the route's method must equal the caller's, or be ANY.
         * A missing caller method matches any route method. */
        if (method && method[0]) {
            bool same_method = (strncmp(rest, method, mlen) == 0 && method[mlen] == '\0');
            bool route_any = (mlen == CR_ANY_LEN && strncmp(rest, "ANY", CR_ANY_LEN) == 0);
            if (!same_method && !route_any) {
                continue;
            }
        }
        if (!cr_path_matches_template(concrete_path, rpath)) {
            continue;
        }
        /* A concrete path can match more than one stored template (e.g. a raw
         * "{id}" variant and its canonical "{}" form). Only accept a Route that
         * actually has a HANDLES edge — the handler is attached to the
         * canonical node. Keep scanning otherwise. */
        int64_t hid = find_route_handler(target_store, qn, handler_name, name_sz, handler_file,
                                         file_sz, NULL, failed);
        if (*failed) {
            step_rc = SQLITE_DONE;
            break;
        }
        if (hid != 0) {
            snprintf(out_qn, out_qn_sz, "%s", qn);
            found = hid;
            step_rc = SQLITE_DONE;
            break;
        }
    }
    if (!cr_cancel_requested(ctx) && step_rc != SQLITE_DONE) {
        *failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        *failed = true;
    }
    return found;
}

/* Emit CROSS_* edge for a route match: forward into source, reverse into target.
 * A pair is successful only when both writes complete. */
static bool emit_cross_route_bidirectional(
    cbm_store_t *src_store, const char *src_project, struct sqlite3 *src_db, int64_t caller_id,
    int64_t local_route_id, cbm_store_t *tgt_store, const char *tgt_project, int64_t handler_id,
    const char *route_qn, const char *handler_name, const char *handler_file, const char *url_path,
    const char *method, const char *edge_type, cr_run_context_t *ctx) {
    /* Forward: caller → local Route in source DB. The edge keeps every far end
     * (cr_write_edge). */
    char *fwd =
        build_cross_props(tgt_project, handler_name, handler_file, url_path, "url_path", method);
    bool fwd_inserted = fwd && cr_pending_add(src_store, src_project, caller_id, local_route_id,
                                              edge_type, fwd, ctx);
    cbm_free(CBM_MEM_CLASS_OTHER, fwd);
    if (!fwd_inserted) {
        return false;
    }

    if (cr_cancel_requested(ctx)) {
        return false;
    }

    /* Reverse: handler → Route in target DB */
    struct sqlite3 *tgt_db = cbm_store_get_db(tgt_store);
    if (!tgt_db) {
        return false;
    }
    sqlite3_stmt *rq = NULL;
    if (sqlite3_prepare_v2(tgt_db, "SELECT id FROM nodes WHERE qualified_name = ?1 LIMIT 1",
                           CBM_NOT_FOUND, &rq, NULL) != SQLITE_OK) {
        return false;
    }
    if (sqlite3_bind_text(rq, SKIP_ONE, route_qn, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(rq);
        return false;
    }
    int64_t tgt_route_id = 0;
    int step_rc = sqlite3_step(rq);
    if (step_rc == SQLITE_ROW) {
        tgt_route_id = sqlite3_column_int64(rq, 0);
    }
    int finalize_rc = sqlite3_finalize(rq);
    if ((step_rc != SQLITE_ROW && step_rc != SQLITE_DONE) || finalize_rc != SQLITE_OK ||
        tgt_route_id == 0) {
        return false;
    }

    char caller_name[CBM_SZ_256] = {0};
    char caller_file[CBM_SZ_512] = {0};
    if (!lookup_node_info(src_db, caller_id, caller_name, sizeof(caller_name), caller_file,
                          sizeof(caller_file))) {
        return false;
    }

    char *rev =
        build_cross_props(src_project, caller_name, caller_file, url_path, "url_path", method);
    bool rev_inserted = rev && cr_pending_add(tgt_store, tgt_project, handler_id, tgt_route_id,
                                              edge_type, rev, ctx);
    cbm_free(CBM_MEM_CLASS_OTHER, rev);
    return rev_inserted;
}

/* A resolved route: the matched Route QN plus its handler's name and file. */
typedef struct {
    char qn[CR_QN_BUF];
    char name[CBM_SZ_256];
    char file[CBM_SZ_512];
} cr_route_hit_t;

/* Resolve a client call (method + canonical path) to a handled Route in
 * store: exact method QN, then ANY, then segment-wise template matching,
 * since a concrete client path ("/v2/orders/123") never exact-matches a
 * templated route ("/v2/orders/{}") (#523). Returns the handler id, or 0. */
static int64_t resolve_route_handler(cbm_store_t *store, const char *method, const char *curl,
                                     cr_route_hit_t *hit, bool *failed, cr_run_context_t *ctx) {
    snprintf(hit->qn, sizeof(hit->qn), "__route__%s__%s", method[0] ? method : "ANY", curl);
    int64_t handler_id = find_route_handler(store, hit->qn, hit->name, sizeof(hit->name), hit->file,
                                            sizeof(hit->file), NULL, failed);
    if (!*failed && handler_id == 0) {
        snprintf(hit->qn, sizeof(hit->qn), "__route__ANY__%s", curl);
        handler_id = find_route_handler(store, hit->qn, hit->name, sizeof(hit->name), hit->file,
                                        sizeof(hit->file), NULL, failed);
    }
    if (!*failed && handler_id == 0) {
        handler_id = find_route_handler_fuzzy(store, curl, method[0] ? method : NULL, hit->qn,
                                              sizeof(hit->qn), hit->name, sizeof(hit->name),
                                              hit->file, sizeof(hit->file), failed, ctx);
    }
    return *failed ? 0 : handler_id;
}

/* True when the caller's own project has a HANDLES edge into the local Route
 * node its HTTP_CALLS points at. Sets *failed on a query error. (#1459) */
static bool route_node_handled(struct sqlite3 *src_db, const char *src_project, int64_t route_id,
                               bool *failed) {
    *failed = false;
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(src_db,
                           "SELECT 1 FROM edges WHERE project = ?1 AND target_id = ?2 "
                           "AND type = 'HANDLES' LIMIT 1",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        *failed = true;
        return false;
    }
    if (sqlite3_bind_text(s, SKIP_ONE, src_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK ||
        sqlite3_bind_int64(s, PAIR_LEN, route_id) != SQLITE_OK) {
        sqlite3_finalize(s);
        *failed = true;
        return false;
    }
    int step_rc = sqlite3_step(s);
    if (step_rc != SQLITE_ROW && step_rc != SQLITE_DONE) {
        *failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        *failed = true;
    }
    return !*failed && step_rc == SQLITE_ROW;
}

/* Caller-local floor (#1459): a call the caller's own project serves is an
 * in-project call — another project exposing the same path is no evidence of
 * a cross-service call. "Served" is the HANDLES edge on the Route node the
 * HTTP_CALLS points at, or the same method/ANY/template resolution the target
 * lookup uses, applied to the caller's own store: a method-less fetch() points
 * at the ANY node while the local handler sits on the GET node. */
static bool call_served_locally(cbm_store_t *src_store, struct sqlite3 *src_db,
                                const char *src_project, int64_t route_id, const char *method,
                                const char *curl, bool *failed, cr_run_context_t *ctx) {
    if (route_node_handled(src_db, src_project, route_id, failed) || *failed) {
        return !*failed;
    }
    cr_route_hit_t local;
    return resolve_route_handler(src_store, method, curl, &local, failed, ctx) != 0;
}

static cr_match_result_t match_http_routes(cbm_store_t *src_store, const char *src_project,
                                           cbm_store_t *tgt_store, const char *tgt_project,
                                           cr_run_context_t *ctx) {
    struct sqlite3 *src_db = cbm_store_get_db(src_store);
    if (!src_db) {
        return cr_match_finish(ctx, 0, true);
    }

    /* Find all HTTP_CALLS edges in source project */
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(src_db,
                           "SELECT e.source_id, e.target_id, e.properties FROM edges e "
                           "WHERE e.project = ?1 AND e.type = 'HTTP_CALLS' ORDER BY e.id",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return cr_match_finish(ctx, 0, true);
    }
    if (sqlite3_bind_text(s, SKIP_ONE, src_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(s);
        return cr_match_finish(ctx, 0, true);
    }

    int count = 0;
    int step_rc = SQLITE_DONE;
    bool failed = false;
    while (!cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        int64_t caller_id = sqlite3_column_int64(s, 0);
        int64_t route_id = sqlite3_column_int64(s, SKIP_ONE);
        const char *props = (const char *)sqlite3_column_text(s, PAIR_LEN);

        char url_path[CBM_SZ_256] = {0};
        char method[CBM_SZ_32] = {0};
        yyjson_doc *props_doc = cr_props_parse(props);
        cr_props_str(props_doc, "url_path", url_path, sizeof(url_path));
        cr_props_str(props_doc, "method", method, sizeof(method));
        if (!method[0]) {
            char callee[CBM_SZ_256] = {0};
            cr_props_str(props_doc, "callee", callee, sizeof(callee));
            const char *m = callee[0] ? cbm_service_pattern_http_method(callee) : NULL;
            if (m) {
                snprintf(method, sizeof(method), "%s", m);
            }
        }
        yyjson_doc_free(props_doc);
        if (!url_path[0]) {
            continue;
        }

        /* Canonical client path: authority-stripped and param-canonicalized so
         * it matches a server handler regardless of base URL and framework
         * placeholder syntax. */
        char cpath[CBM_SZ_256];
        const char *curl = cbm_route_canon_path(cr_url_path(url_path), cpath, sizeof(cpath));

        bool query_failed = false;
        bool served_locally = call_served_locally(src_store, src_db, src_project, route_id, method,
                                                  curl, &query_failed, ctx);
        if (query_failed) {
            failed = true;
            break;
        }
        if (served_locally) {
            continue;
        }

        cr_route_hit_t hit;
        int64_t handler_id =
            resolve_route_handler(tgt_store, method, curl, &hit, &query_failed, ctx);
        if (query_failed) {
            failed = true;
            break;
        }
        if (handler_id == 0) {
            continue;
        }

        if (cr_cancel_requested(ctx)) {
            break;
        }

        if (!emit_cross_route_bidirectional(src_store, src_project, src_db, caller_id, route_id,
                                            tgt_store, tgt_project, handler_id, hit.qn, hit.name,
                                            hit.file, url_path, method, "CROSS_HTTP_CALLS", ctx)) {
            failed = !cr_cancel_requested(ctx);
            break;
        }

        count++;
    }
    if (!failed && !cr_cancel_requested(ctx) && step_rc != SQLITE_DONE) {
        failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        failed = true;
    }
    return cr_match_finish(ctx, count, failed);
}

/* ── Phase B: Async matching ─────────────────────────────────────── */

static cr_match_result_t match_async_routes(cbm_store_t *src_store, const char *src_project,
                                            cbm_store_t *tgt_store, const char *tgt_project,
                                            cr_run_context_t *ctx) {
    struct sqlite3 *src_db = cbm_store_get_db(src_store);
    if (!src_db) {
        return cr_match_finish(ctx, 0, true);
    }

    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(src_db,
                           "SELECT e.source_id, e.target_id, e.properties FROM edges e "
                           "WHERE e.project = ?1 AND e.type = 'ASYNC_CALLS' ORDER BY e.id",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return cr_match_finish(ctx, 0, true);
    }
    if (sqlite3_bind_text(s, SKIP_ONE, src_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(s);
        return cr_match_finish(ctx, 0, true);
    }

    int count = 0;
    int step_rc = SQLITE_DONE;
    bool failed = false;
    while (!cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        int64_t caller_id = sqlite3_column_int64(s, 0);
        int64_t route_id = sqlite3_column_int64(s, SKIP_ONE);
        const char *props = (const char *)sqlite3_column_text(s, PAIR_LEN);

        char url_path[CBM_SZ_256] = {0};
        char broker[CBM_SZ_128] = {0};
        yyjson_doc *props_doc = cr_props_parse(props);
        cr_props_str(props_doc, "url_path", url_path, sizeof(url_path));
        cr_props_str(props_doc, "broker", broker, sizeof(broker));
        yyjson_doc_free(props_doc);
        if (!url_path[0]) {
            continue;
        }

        char route_qn[CR_QN_BUF];
        snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", broker[0] ? broker : "async",
                 url_path);

        char handler_name[CBM_SZ_256] = {0};
        char handler_file[CBM_SZ_512] = {0};
        bool query_failed = false;
        int64_t handler_id =
            find_route_handler(tgt_store, route_qn, handler_name, sizeof(handler_name),
                               handler_file, sizeof(handler_file), NULL, &query_failed);
        if (query_failed) {
            failed = true;
            break;
        }
        if (handler_id == 0) {
            continue;
        }

        if (cr_cancel_requested(ctx)) {
            break;
        }

        char *edge_props = build_cross_props(tgt_project, handler_name, handler_file, url_path,
                                             "url_path", broker);
        bool inserted = edge_props && cr_pending_add(src_store, src_project, caller_id, route_id,
                                                     "CROSS_ASYNC_CALLS", edge_props, ctx);
        cbm_free(CBM_MEM_CLASS_OTHER, edge_props);
        if (!inserted) {
            failed = !cr_cancel_requested(ctx);
            break;
        }
        count++;
    }
    if (!failed && !cr_cancel_requested(ctx) && step_rc != SQLITE_DONE) {
        failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        failed = true;
    }
    return cr_match_finish(ctx, count, failed);
}

/* ── Phase C: Channel matching ───────────────────────────────────── */

/* Try to find a matching listener in target DB for a channel name. Returns 1
 * for a complete bidirectional pair, 0 for no match, and CBM_STORE_ERR when a
 * query or write fails. */
static int try_match_channel_listener(cbm_store_t *src_store, const char *src_project,
                                      cbm_store_t *tgt_store, const char *tgt_project,
                                      const char *channel_name, const char *transport,
                                      int64_t emitter_id, int64_t channel_id,
                                      cr_run_context_t *ctx) {
    if (cr_cancel_requested(ctx)) {
        return CBM_STORE_NOT_FOUND;
    }
    struct sqlite3 *tgt_db = cbm_store_get_db(tgt_store);
    if (!tgt_db) {
        return CBM_STORE_ERR;
    }
    sqlite3_stmt *tq = NULL;
    if (sqlite3_prepare_v2(tgt_db,
                           "SELECT n.id, e.source_id, fn.name, fn.file_path FROM nodes n "
                           "JOIN edges e ON e.target_id = n.id AND e.type = 'LISTENS_ON' "
                           "JOIN nodes fn ON fn.id = e.source_id "
                           "WHERE n.project = ?1 AND n.name = ?2 AND n.label = 'Channel' LIMIT 1",
                           CBM_NOT_FOUND, &tq, NULL) != SQLITE_OK) {
        return CBM_STORE_ERR;
    }
    if (sqlite3_bind_text(tq, SKIP_ONE, tgt_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK ||
        sqlite3_bind_text(tq, PAIR_LEN, channel_name, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(tq);
        return CBM_STORE_ERR;
    }

    int64_t tgt_channel_id = 0;
    int64_t listener_id = 0;
    char listener_name[CBM_SZ_256] = {0};
    char listener_file[CBM_SZ_512] = {0};
    int step_rc = sqlite3_step(tq);
    if (step_rc == SQLITE_ROW) {
        tgt_channel_id = sqlite3_column_int64(tq, 0);
        listener_id = sqlite3_column_int64(tq, SKIP_ONE);
        const char *name = (const char *)sqlite3_column_text(tq, PAIR_LEN);
        const char *file = (const char *)sqlite3_column_text(tq, CR_COL_3);
        snprintf(listener_name, sizeof(listener_name), "%s", name ? name : "");
        snprintf(listener_file, sizeof(listener_file), "%s", file ? file : "");
    }
    int finalize_rc = sqlite3_finalize(tq);
    if ((step_rc != SQLITE_ROW && step_rc != SQLITE_DONE) || finalize_rc != SQLITE_OK) {
        return CBM_STORE_ERR;
    }
    if (step_rc == SQLITE_DONE) {
        return 0;
    }

    char caller_name[CBM_SZ_256] = {0};
    char caller_file[CBM_SZ_512] = {0};
    if (!lookup_node_info(cbm_store_get_db(src_store), emitter_id, caller_name, sizeof(caller_name),
                          caller_file, sizeof(caller_file))) {
        return CBM_STORE_ERR;
    }

    /* Forward edge: emitter → local Channel */
    char *fwd = build_cross_props(tgt_project, listener_name, listener_file, channel_name,
                                  "channel_name", transport);
    bool fwd_inserted = fwd && cr_pending_add(src_store, src_project, emitter_id, channel_id,
                                              "CROSS_CHANNEL", fwd, ctx);
    cbm_free(CBM_MEM_CLASS_OTHER, fwd);
    if (!fwd_inserted) {
        return cr_cancel_requested(ctx) ? CBM_STORE_NOT_FOUND : CBM_STORE_ERR;
    }
    if (cr_cancel_requested(ctx)) {
        return CBM_STORE_NOT_FOUND;
    }

    /* Reverse edge: listener → target Channel */
    char *rev = build_cross_props(src_project, caller_name, caller_file, channel_name,
                                  "channel_name", transport);
    bool rev_inserted = rev && cr_pending_add(tgt_store, tgt_project, listener_id, tgt_channel_id,
                                              "CROSS_CHANNEL", rev, ctx);
    cbm_free(CBM_MEM_CLASS_OTHER, rev);
    return rev_inserted ? 1 : (cr_cancel_requested(ctx) ? CBM_STORE_NOT_FOUND : CBM_STORE_ERR);
}

static cr_match_result_t match_channels(cbm_store_t *src_store, const char *src_project,
                                        cbm_store_t *tgt_store, const char *tgt_project,
                                        cr_run_context_t *ctx) {
    struct sqlite3 *src_db = cbm_store_get_db(src_store);
    if (!src_db) {
        return cr_match_finish(ctx, 0, true);
    }

    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(src_db,
                           "SELECT DISTINCT n.id, n.name, n.qualified_name, n.properties, "
                           "e.source_id FROM nodes n "
                           "JOIN edges e ON e.target_id = n.id AND e.type = 'EMITS' "
                           "WHERE n.project = ?1 AND n.label = 'Channel' "
                           "ORDER BY n.id, e.source_id",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return cr_match_finish(ctx, 0, true);
    }
    if (sqlite3_bind_text(s, SKIP_ONE, src_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(s);
        return cr_match_finish(ctx, 0, true);
    }

    int count = 0;
    int step_rc = SQLITE_DONE;
    bool failed = false;
    while (!cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *channel_name = (const char *)sqlite3_column_text(s, SKIP_ONE);
        const char *channel_qn = (const char *)sqlite3_column_text(s, PAIR_LEN);
        if (!channel_name || !channel_qn) {
            continue;
        }
        int64_t channel_id = sqlite3_column_int64(s, 0);
        const char *channel_props = (const char *)sqlite3_column_text(s, CR_COL_3);
        int64_t emitter_id = sqlite3_column_int64(s, CR_COL_4);

        char *channel_name_copy = cbm_strdup(channel_name);
        if (!channel_name_copy) {
            failed = true;
            break;
        }
        char transport[CBM_SZ_64] = {0};
        yyjson_doc *props_doc = cr_props_parse(channel_props);
        cr_props_str(props_doc, "transport", transport, sizeof(transport));
        yyjson_doc_free(props_doc);

        int matched =
            try_match_channel_listener(src_store, src_project, tgt_store, tgt_project,
                                       channel_name_copy, transport, emitter_id, channel_id, ctx);
        free(channel_name_copy);
        if (matched == CBM_STORE_ERR) {
            failed = true;
            break;
        }
        if (matched == CBM_STORE_NOT_FOUND && cr_cancel_requested(ctx)) {
            break;
        }
        if (matched > 0) {
            count++;
        }
    }
    if (!failed && !cr_cancel_requested(ctx) && step_rc != SQLITE_DONE) {
        failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        failed = true;
    }
    return cr_match_finish(ctx, count, failed);
}

/* ── Phase D: Generic route-type matcher (gRPC, GraphQL, tRPC) ──── */

/* Look up a node's qualified_name by id. Returns true if found and reports SQL
 * failures separately from an ordinary miss. */
static bool lookup_node_qn(struct sqlite3 *db, int64_t node_id, char *out, size_t out_sz,
                           bool *failed) {
    *failed = false;
    out[0] = '\0';
    if (!db) {
        *failed = true;
        return false;
    }
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, "SELECT qualified_name FROM nodes WHERE id = ?1", CBM_NOT_FOUND, &st,
                           NULL) != SQLITE_OK) {
        *failed = true;
        return false;
    }
    if (sqlite3_bind_int64(st, SKIP_ONE, node_id) != SQLITE_OK) {
        sqlite3_finalize(st);
        *failed = true;
        return false;
    }
    bool found = false;
    int step_rc = sqlite3_step(st);
    if (step_rc == SQLITE_ROW) {
        const char *qn = (const char *)sqlite3_column_text(st, 0);
        if (qn) {
            snprintf(out, out_sz, "%s", qn);
            found = true;
        }
    } else if (step_rc != SQLITE_DONE) {
        *failed = true;
    }
    if (sqlite3_finalize(st) != SQLITE_OK) {
        *failed = true;
    }
    return found;
}

/* The gRPC services of one project, by short Route key
 * (__grpc__<Service>/<Method>): the one full key behind it, or "" when several
 * services share the name, as its .proto files declare them (full_by_short) and
 * as its Go servers tell them (by_code); and how many servers code has for a key,
 * short or, when the server's package is known, full.
 * `foreign` are the servers whose generated code is in another module, by its
 * import path, and `by_path` those of them whose service the run knows, by full
 * key; `generated` is the generated code the project holds:
 * "<import path> <Service>" -> full proto name. `protos` tells which service a
 * module key belongs to. */
typedef struct cr_grpc_foreign {
    const char *key;
    const char *path;
    int64_t method; /* the node that serves the rpc */
    struct cr_grpc_foreign *next;
} cr_grpc_foreign_t;

typedef struct {
    CBMArena arena;
    CBMHashTable *full_by_short;
    CBMHashTable *by_code;
    CBMHashTable *servers;
    cbm_grpc_protos_t protos;
    CBMHashTable *generated;
    CBMHashTable *by_path;
    cr_grpc_foreign_t *foreign;
    const char *project;
} cr_grpc_names_t;

static void cr_grpc_names_free(cr_grpc_names_t *names) {
    cbm_grpc_protos_free(&names->protos);
    if (names->full_by_short) {
        cbm_ht_free(names->full_by_short);
        cbm_ht_free(names->by_code);
        cbm_ht_free(names->servers);
        cbm_ht_free(names->generated);
        cbm_ht_free(names->by_path);
        cbm_arena_destroy(&names->arena);
    }
    memset(names, 0, sizeof(*names));
}

/* Note in `table` that `key` means `full`: "" once two services share it. */
static bool cr_grpc_names_put(cr_grpc_names_t *names, CBMHashTable *table, const char *key,
                              const char *full) {
    const char *known = cbm_ht_get(table, key);
    if (known) {
        if (strcmp(known, full) != 0) {
            cbm_ht_set(table, cbm_ht_get_key(table, key), (void *)"");
        }
        return true;
    }
    char *own_key = cbm_arena_strdup(&names->arena, key);
    char *own_full = cbm_arena_strdup(&names->arena, full);
    if (own_key && own_full) {
        cbm_ht_set(table, own_key, own_full);
    }
    return own_key && own_full;
}

/* Count one more server for `key`. */
static bool cr_grpc_names_count(cr_grpc_names_t *names, const char *key) {
    const char *own_key = cbm_ht_get_key(names->servers, key);
    uintptr_t count = (uintptr_t)cbm_ht_get(names->servers, key);
    own_key = own_key ? own_key : cbm_arena_strdup(&names->arena, key);
    if (own_key) {
        cbm_ht_set(names->servers, own_key, (void *)(count + SKIP_ONE));
    }
    return own_key != NULL;
}

/* The full key a short `key` means in `names`: by its .proto files, and with
 * `by_code` by its servers too; "" when they differ, NULL when neither knows. */
static const char *cr_grpc_names_full(const cr_grpc_names_t *names, const char *key, bool by_code) {
    const char *declared = names->full_by_short ? cbm_ht_get(names->full_by_short, key) : NULL;
    const char *served = by_code && names->by_code ? cbm_ht_get(names->by_code, key) : NULL;
    return declared && served && strcmp(declared, served) != 0 ? ""
                                                               : (declared ? declared : served);
}

static uintptr_t cr_grpc_names_servers(const cr_grpc_names_t *names, const char *key) {
    return names->servers ? (uintptr_t)cbm_ht_get(names->servers, key) : 0;
}

/* The module path of a go.mod in its stored scope (doclink_go.c: tab-separated
 * records, one per line), "G\t<path>". */
static bool cr_go_module_path(const char *defs_json, char *out, size_t size) {
    char *scope = NULL;
    out[0] = '\0';
    if (cbm_doclinks_scope_from_surface_json(defs_json, &scope) == 0 && scope) {
        const char *line = scope;
        while (line && strncmp(line, "G\t", PAIR_LEN) != 0) {
            line = strchr(line, '\n');
            line = line ? line + SKIP_ONE : NULL;
        }
        size_t len = line ? strcspn(line + PAIR_LEN, "\t\n") : 0;
        if (len > 0 && len < size) {
            memcpy(out, line + PAIR_LEN, len);
            out[len] = '\0';
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, scope);
    return out[0] != '\0';
}

/* The import path of the package in directory `dir` ("" is the root) of a
 * project: the module of the nearest go.mod at or above it, and the rest. */
static bool cr_go_import_path(struct sqlite3 *db, const char *project, const char *dir, char *out,
                              size_t size, bool *failed) {
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db,
                           "SELECT defs_json FROM lsp_surface WHERE project = ?1 AND rel_path = ?2",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        *failed = true;
        return false;
    }
    bool found = false;
    size_t len = strlen(dir);
    while (!found && !*failed) {
        char rel[CBM_SZ_1K];
        snprintf(rel, sizeof(rel), "%.*s%sgo.mod", (int)len, dir, len ? "/" : "");
        sqlite3_reset(s);
        *failed =
            sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_TRANSIENT) != SQLITE_OK ||
            sqlite3_bind_text(s, PAIR_LEN, rel, CBM_NOT_FOUND, SQLITE_TRANSIENT) != SQLITE_OK;
        int rc = *failed ? SQLITE_ERROR : sqlite3_step(s);
        *failed = rc != SQLITE_ROW && rc != SQLITE_DONE;
        if (rc == SQLITE_ROW) {
            char module[CBM_SZ_1K];
            /* A go.mod that does not tell its module still ends the one above. */
            found =
                cr_go_module_path((const char *)sqlite3_column_text(s, 0), module, sizeof(module));
            const char *rest = dir + len + (len && dir[len] ? SKIP_ONE : 0);
            snprintf(out, size, "%s%s%s", module, rest[0] ? "/" : "", rest);
            break;
        }
        if (len == 0) {
            break;
        }
        while (len > 0 && dir[len - SKIP_ONE] != '/') {
            len--;
        }
        len -= len > 0;
    }
    sqlite3_finalize(s);
    return found && !*failed;
}

/* Add the generated gRPC servers of `db` to `names->generated`: which proto
 * service an import path means is a fact of the code behind it. */
static bool cr_grpc_generated_add(cr_grpc_names_t *names, struct sqlite3 *db) {
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(
            db,
            "SELECT file_path, name, json_extract(properties, '$." CBM_PROP_GRPC_SERVICE
            "'), project FROM nodes WHERE label = 'Struct' AND name GLOB "
            "'Unimplemented?*Server' AND instr(properties, '\"" CBM_PROP_GRPC_SERVICE
            "\"') > 0 ORDER BY id",
            CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return false;
    }
    enum { BASE_HEAD = sizeof("Unimplemented") - 1, BASE_TAIL = sizeof("Server") - 1 };
    int step_rc;
    bool ok = true;
    while (ok && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *file = (const char *)sqlite3_column_text(s, 0);
        const char *type = (const char *)sqlite3_column_text(s, SKIP_ONE);
        const char *full = (const char *)sqlite3_column_text(s, PAIR_LEN);
        const char *slash = file ? strrchr(file, '/') : NULL;
        char dir[CBM_SZ_1K];
        char path[CBM_SZ_2K];
        const char *project = (const char *)sqlite3_column_text(s, CR_COL_3);
        if (!file || !type || !full || !project || strlen(file) >= sizeof(dir)) {
            continue;
        }
        snprintf(dir, sizeof(dir), "%.*s", slash ? (int)(slash - file) : 0, file);
        bool failed = false;
        if (cr_go_import_path(db, project, dir, path, sizeof(path), &failed)) {
            char key[CBM_SZ_4K];
            snprintf(key, sizeof(key), "%s %.*s", path, (int)(strlen(type) - BASE_HEAD - BASE_TAIL),
                     type + BASE_HEAD);
            ok = cr_grpc_names_put(names, names->generated, key, full);
        }
        ok = ok && !failed;
    }
    ok = ok && step_rc == SQLITE_DONE;
    return sqlite3_finalize(s) == SQLITE_OK && ok;
}

/* Add the services of `store`: those its .proto files declare, and apart from
 * them those whose package only its Go server tells. False on a query or memory
 * failure. */
static bool cr_grpc_names_add(cr_grpc_names_t *names, cbm_store_t *store) {
    if (!names->full_by_short) {
        cbm_arena_init(&names->arena);
        names->full_by_short = cbm_ht_create(CBM_SZ_64);
        names->by_code = cbm_ht_create(CBM_SZ_64);
        names->servers = cbm_ht_create(CBM_SZ_64);
        names->generated = cbm_ht_create(CBM_SZ_64);
        names->by_path = cbm_ht_create(CBM_SZ_64);
        if (!names->full_by_short || !names->by_code || !names->servers || !names->generated ||
            !names->by_path) {
            cbm_ht_free(names->full_by_short);
            cbm_ht_free(names->by_code);
            cbm_ht_free(names->servers);
            cbm_ht_free(names->generated);
            cbm_ht_free(names->by_path);
            cbm_arena_destroy(&names->arena);
            memset(names, 0, sizeof(*names));
            return false;
        }
    }
    struct sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *s = NULL;
    /* An index from before version 51 has no 'short' on a service without a
     * package: the key itself was the short one. */
    if (!db || sqlite3_prepare_v2(db,
                                  "SELECT r.qualified_name, COALESCE(json_extract("
                                  "e.properties, '$.short'), r.qualified_name), "
                                  "json_extract(e.properties, '$.via') = '" CBM_GRPC_VIA_SERVER
                                  "', json_extract(e.properties, '$." CBM_GRPC_GO_PACKAGE
                                  "'), MIN(e.id), e.source_id FROM edges e "
                                  "JOIN nodes r ON r.id = e.target_id WHERE e.type = 'HANDLES' "
                                  "AND (instr(e.properties, '\"via\":\"proto_rpc\"') > 0 OR "
                                  "instr(e.properties, '\"via\":\"" CBM_GRPC_VIA_SERVER "\"') > 0) "
                                  "GROUP BY 1, 2, 3, 4",
                                  CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return false;
    }
    int step_rc;
    bool ok = true;
    while (ok && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *full = (const char *)sqlite3_column_text(s, 0);
        const char *key = (const char *)sqlite3_column_text(s, SKIP_ONE);
        if (!full || !key) {
            continue;
        }
        if (sqlite3_column_int(s, PAIR_LEN) != 0) {
            ok = cr_grpc_names_count(names, key);
            /* a short key: the server's package is not known here */
            const char *path = (const char *)sqlite3_column_text(s, CR_COL_3);
            if (ok && strcmp(full, key) != 0) {
                ok = cr_grpc_names_put(names, names->by_code, key, full) &&
                     cr_grpc_names_count(names, full);
            } else if (ok && path) {
                cr_grpc_foreign_t *server = cbm_arena_alloc(&names->arena, sizeof(*server));
                char *own_path = cbm_arena_strdup(&names->arena, path);
                const char *own_key = cbm_ht_get_key(names->servers, key);
                ok = server && own_path && own_key;
                if (ok) {
                    *server = (cr_grpc_foreign_t){
                        own_key, own_path, sqlite3_column_int64(s, CR_COL_5), names->foreign};
                    names->foreign = server;
                }
            }
            continue;
        }
        ok = cr_grpc_names_put(names, names->full_by_short, key, full);
    }
    ok = ok && step_rc == SQLITE_DONE;
    return sqlite3_finalize(s) == SQLITE_OK && ok && cr_grpc_generated_add(names, db);
}

/* The services a call without a proto package may mean: the .proto files of the
 * caller's own project answer first, then every other project of the run
 * together, so the answer does not depend on which pair is matched. */
typedef struct {
    cr_grpc_names_t *names; /* one per project of the run */
    int count;
} cr_grpc_scope_t;

static void cr_grpc_scope_free(cr_grpc_scope_t *scope) {
    for (int i = 0; i < scope->count; i++) {
        cr_grpc_names_free(&scope->names[i]);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, scope->names);
}

/* The full key of the rpc a short `key` means for a server that takes its
 * generated code from Go package `path`. The projects of the run that hold the
 * package tell; false when none does, or two disagree. */
static bool cr_grpc_full_by_path(const cr_grpc_scope_t *scope, const char *key, const char *path,
                                 char *out, size_t size) {
    const char *service = key + strlen(CBM_GRPC_ROUTE_PREFIX);
    const char *slash = strchr(service, '/');
    char generated[CBM_SZ_4K];
    if (!slash) {
        return false;
    }
    snprintf(generated, sizeof(generated), "%s %.*s", path, (int)(slash - service), service);
    const char *full = NULL;
    for (int i = 0; i < scope->count; i++) {
        const CBMHashTable *table = scope->names[i].generated;
        const char *one = table ? cbm_ht_get(table, generated) : NULL;
        if (one && (!one[0] || (full && strcmp(full, one) != 0))) {
            return false;
        }
        full = one ? one : full;
    }
    if (full) {
        cbm_pipeline_grpc_route_qn(out, size, full, slash + SKIP_ONE);
    }
    return full != NULL;
}

/* Once every project is loaded: a server whose generated code one of them holds
 * knows its package, like one that has the code itself. */
static bool cr_grpc_scope_resolve(cr_grpc_scope_t *scope) {
    bool ok = true;
    for (int i = 0; i < scope->count; i++) {
        cr_grpc_names_t *names = &scope->names[i];
        for (const cr_grpc_foreign_t *f = names->foreign; ok && f; f = f->next) {
            char full[CR_QN_BUF];
            if (!cr_grpc_full_by_path(scope, f->key, f->path, full, sizeof(full))) {
                continue;
            }
            ok = cr_grpc_names_put(names, names->by_code, f->key, full) &&
                 cr_grpc_names_count(names, full);
            if (ok) {
                cbm_ht_set(names->by_path, cbm_ht_get_key(names->servers, full), (void *)f);
            }
        }
    }
    return ok;
}

/* Load the names of `project`, last in the scope, and of its targets, in their
 * order. */
static bool cr_grpc_scope_load(cr_grpc_scope_t *scope, cbm_store_t *src_store, const char *project,
                               char *const *targets, int target_count, cr_run_context_t *ctx) {
    scope->names =
        cbm_calloc(CBM_MEM_CLASS_OTHER, ((size_t)target_count + 1U) * sizeof(*scope->names));
    if (!scope->names) {
        return false;
    }
    scope->count = target_count + 1;
    scope->names[target_count].project = project;
    bool ok = cr_grpc_names_add(&scope->names[target_count], src_store) &&
              cbm_grpc_protos_load(&scope->names[target_count].protos, src_store, project);
    for (int i = 0; ok && i < target_count && !cr_cancel_requested(ctx); i++) {
        if (strcmp(targets[i], project) == 0) {
            continue;
        }
        cbm_store_t *store = cr_open_existing_project(targets[i]);
        scope->names[i].project = targets[i];
        ok = store && cr_grpc_names_add(&scope->names[i], store) &&
             cbm_grpc_protos_load(&scope->names[i].protos, store, targets[i]);
        cbm_store_close(store);
    }
    return ok && cr_grpc_scope_resolve(scope);
}

/* The full key of the service that the module key `route_qn` of project `caller`
 * belongs to: the caller's own .proto files answer first, then those of every
 * other project together. NULL when none or several fit. */
static const char *cr_grpc_module_service(const cr_grpc_scope_t *scope, int caller,
                                          const char *route_qn) {
    const char *service = cbm_grpc_protos_find(&scope->names[caller].protos, route_qn);
    for (int i = 0, own = service != NULL; !own && i < scope->count; i++) {
        const char *one = cbm_grpc_protos_find(&scope->names[i].protos, route_qn);
        service = !one ? service : (!service || strcmp(service, one) == 0 ? one : "");
    }
    return service && service[0] ? service : NULL;
}

/* The server in `store`, the project `target`, that by the import path of its
 * generated code serves the rpc of the full key `full`; none when the run has
 * another server of the same rpc: nothing tells which of them a call reaches. */
static int64_t cr_grpc_server_by_path(const cr_grpc_scope_t *scope, cbm_store_t *store,
                                      const char *target, const char *full, char *name,
                                      size_t name_sz, char *file, size_t file_sz, bool *failed) {
    *failed = false;
    uintptr_t same = 0;
    const cr_grpc_foreign_t *server = NULL;
    for (int i = 0; i < scope->count; i++) {
        const cr_grpc_names_t *names = &scope->names[i];
        same += cr_grpc_names_servers(names, full);
        if (names->by_path && strcmp(names->project, target) == 0) {
            server = cbm_ht_get(names->by_path, full);
        }
    }
    if (same != SKIP_ONE || !server) {
        return 0;
    }
    cbm_node_t node = {0};
    int rc = cbm_store_find_node_by_id(store, server->method, &node);
    *failed = rc != CBM_STORE_OK;
    if (rc == CBM_STORE_OK) {
        snprintf(name, name_sz, "%s", node.name ? node.name : "");
        snprintf(file, file_sz, "%s", node.file_path ? node.file_path : "");
    }
    cbm_node_free_fields(&node);
    return *failed ? 0 : server->method;
}

/* The handler in `store`, the project `target`, of the gRPC call of project
 * `caller` of the scope whose Route is `route_qn`, and the Route it is found at.
 * A key without a package means the one service of the run that has the name: the
 * .proto files of the caller's own project tell it, and every other project of
 * the run with its .proto files and the packages its servers know. A server whose
 * generated code is in another module has the name's short key. It answers when
 * that code is in a project of the run and is of the called service; else its
 * package is not known, and it answers when no other server and no second
 * service has the name. A module key means the service its .proto files
 * tell, or none. */
static int64_t cr_grpc_handler(const cr_grpc_scope_t *scope, int caller, cbm_store_t *store,
                               const char *target, char *route_qn, size_t size, char *name,
                               size_t name_sz, char *file, size_t file_sz, bool *declared,
                               bool *failed) {
    *failed = false;
    *declared = false;
    if (cbm_grpc_module_key(route_qn)) {
        const char *service = cr_grpc_module_service(scope, caller, route_qn);
        if (!service) {
            return 0;
        }
        snprintf(route_qn, size, "%s", service);
    }
    const char *slash = strchr(route_qn, '/');
    const char *dot = NULL;
    for (const char *p = route_qn; slash && p < slash; p++) {
        dot = *p == '.' ? p : dot;
    }
    char full[CR_QN_BUF] = "";
    char key[CR_QN_BUF];
    snprintf(key, sizeof(key), "%s", route_qn);
    if (dot) {
        snprintf(full, sizeof(full), "%s", route_qn);
        snprintf(key, sizeof(key), CBM_GRPC_ROUTE_PREFIX "%s", dot + SKIP_ONE);
    }
    /* The caller's own project, then every other one together. */
    uintptr_t servers = cr_grpc_names_servers(&scope->names[caller], key);
    const char *others = NULL;
    for (int i = 0; i < scope->count; i++) {
        const char *one = i == caller ? NULL : cr_grpc_names_full(&scope->names[i], key, true);
        servers += i == caller ? 0 : cr_grpc_names_servers(&scope->names[i], key);
        others = !one ? others : (!others || strcmp(others, one) == 0 ? one : "");
    }
    const char *sets[] = {cr_grpc_names_full(&scope->names[caller], key, false), others};
    bool sole = true;
    for (int i = 0; i < PAIR_LEN; i++) {
        const char *one = sets[i];
        if (one && !full[0] && sole) {
            snprintf(full, sizeof(full), "%s", one);
            sole = one[0] != '\0';
        } else if (one && strcmp(one, full) != 0) {
            sole = false;
        }
    }
    int64_t handler = 0;
    if (full[0]) {
        handler = find_route_handler(store, full, name, name_sz, file, file_sz, declared, failed);
        snprintf(route_qn, size, "%s", full);
    }
    /* A call whose own project does not tell the package may as well mean a server
     * nothing is known of. */
    bool told = dot || (sets[0] && sets[0][0]);
    if (full[0] && (told || servers == SKIP_ONE) && !*failed && (!handler || *declared)) {
        char by_path_name[CBM_SZ_256];
        char by_path_file[CBM_SZ_512];
        int64_t server =
            cr_grpc_server_by_path(scope, store, target, full, by_path_name, sizeof(by_path_name),
                                   by_path_file, sizeof(by_path_file), failed);
        if (server) {
            snprintf(name, name_sz, "%s", by_path_name);
            snprintf(file, file_sz, "%s", by_path_file);
            snprintf(route_qn, size, "%s", key);
            *declared = false;
            return server;
        }
    }
    if (*failed || (handler && !*declared) || !sole || servers != SKIP_ONE) {
        return handler;
    }
    char code_name[CBM_SZ_256];
    char code_file[CBM_SZ_512];
    bool code_declared = false;
    int64_t code = find_route_handler(store, key, code_name, sizeof(code_name), code_file,
                                      sizeof(code_file), &code_declared, failed);
    if (*failed || !code || code_declared) {
        return *failed ? 0 : handler;
    }
    snprintf(name, name_sz, "%s", code_name);
    snprintf(file, file_sz, "%s", code_file);
    snprintf(route_qn, size, "%s", key);
    *declared = false;
    return code;
}

/* Match edges of a given type against Route nodes with a given QN prefix.
 * Reuses the same infrastructure as HTTP/async matching. `grpc` is the scope
 * of a gRPC run, NULL for the other types; `caller` is src's index in it. */
static cr_match_result_t match_typed_routes(cbm_store_t *src_store, const char *src_project,
                                            cbm_store_t *tgt_store, const char *tgt_project,
                                            const char *edge_type, const char *svc_key,
                                            const char *method_key, const char *cross_edge_type,
                                            const cr_grpc_scope_t *grpc, int caller,
                                            cr_run_context_t *ctx) {
    struct sqlite3 *src_db = cbm_store_get_db(src_store);
    if (!src_db) {
        return cr_match_finish(ctx, 0, true);
    }

    char sql[CBM_SZ_256];
    snprintf(sql, sizeof(sql),
             "SELECT e.source_id, e.target_id, e.properties FROM edges e "
             "WHERE e.project = ?1 AND e.type = '%s' ORDER BY e.id",
             edge_type);

    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(src_db, sql, CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return cr_match_finish(ctx, 0, true);
    }
    if (sqlite3_bind_text(s, SKIP_ONE, src_project, CBM_NOT_FOUND, SQLITE_STATIC) != SQLITE_OK) {
        sqlite3_finalize(s);
        return cr_match_finish(ctx, 0, true);
    }

    int count = 0;
    int step_rc = SQLITE_DONE;
    bool failed = false;
    while (!cr_cancel_requested(ctx) && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        int64_t caller_id = sqlite3_column_int64(s, 0);
        int64_t route_id = sqlite3_column_int64(s, SKIP_ONE);
        const char *props = (const char *)sqlite3_column_text(s, PAIR_LEN);

        char svc_val[CBM_SZ_256] = {0};
        char meth_val[CBM_SZ_256] = {0};
        yyjson_doc *props_doc = cr_props_parse(props);
        cr_props_str(props_doc, svc_key, svc_val, sizeof(svc_val));
        cr_props_str(props_doc, method_key, meth_val, sizeof(meth_val));
        yyjson_doc_free(props_doc);
        if (!svc_val[0] && !meth_val[0]) {
            continue;
        }

        /* Look up the Route QN from the target node (already points to the Route). */
        char route_qn[CR_QN_BUF] = {0};
        bool query_failed = false;
        if (!lookup_node_qn(src_db, route_id, route_qn, sizeof(route_qn), &query_failed)) {
            if (query_failed) {
                failed = true;
                break;
            }
            continue;
        }

        char handler_name[CBM_SZ_256] = {0};
        char handler_file[CBM_SZ_512] = {0};
        bool declared = false;
        int64_t handler_id =
            grpc ? cr_grpc_handler(grpc, caller, tgt_store, tgt_project, route_qn, sizeof(route_qn),
                                   handler_name, sizeof(handler_name), handler_file,
                                   sizeof(handler_file), &declared, &query_failed)
                 : find_route_handler(tgt_store, route_qn, handler_name, sizeof(handler_name),
                                      handler_file, sizeof(handler_file), NULL, &query_failed);
        if (query_failed) {
            failed = true;
            break;
        }
        if (handler_id == 0) {
            continue;
        }

        if (cr_cancel_requested(ctx)) {
            break;
        }

        if (!emit_cross_route_bidirectional(src_store, src_project, src_db, caller_id, route_id,
                                            tgt_store, tgt_project, handler_id, route_qn,
                                            handler_name, handler_file, svc_val, svc_key,
                                            cross_edge_type, ctx)) {
            failed = !cr_cancel_requested(ctx);
            break;
        }
        count++;
    }
    if (!failed && !cr_cancel_requested(ctx) && step_rc != SQLITE_DONE) {
        failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        failed = true;
    }
    return cr_match_finish(ctx, count, failed);
}

/* ── Collect target projects ─────────────────────────────────────── */

static void free_project_list(char **projects, int count);

/* Remember a project left out of the run, or of a part of it, so the caller can
 * name it instead of the run silently covering fewer projects than exist. */
static bool cr_record_skip(cbm_cross_repo_skip_t **skips, int *count, const char *project,
                           const char *reason) {
    cbm_cross_repo_skip_t *grown =
        cbm_realloc(CBM_MEM_CLASS_OTHER, *skips, ((size_t)*count + 1U) * sizeof(**skips));
    if (!grown) {
        return false;
    }
    *skips = grown;
    char *name = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, project);
    if (!name) {
        return false;
    }
    grown[(*count)++] = (cbm_cross_repo_skip_t){.project = name, .reason = reason};
    return true;
}

static void cr_free_skips(cbm_cross_repo_skip_t **skips, int *count) {
    for (int i = 0; i < *count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, (*skips)[i].project);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, *skips);
    *skips = NULL;
    *count = 0;
}

/* When target_projects = ["*"], scan the cache directory for all .db files. */
static int collect_all_projects(char ***out, cr_run_context_t *ctx,
                                cbm_cross_repo_result_t *result) {
    *out = NULL;
    const char *dir = cr_cache_dir();
    cbm_dir_t *d = cbm_opendir(dir);
    if (!d) {
        return -1;
    }

    int cap = CR_INIT_CAP;
    int count = 0;
    char **projects = malloc((size_t)cap * sizeof(char *));
    if (!projects) {
        cbm_closedir(d);
        return -1;
    }

    bool failed = false;
    int entries_scanned = 0;

    cbm_dirent_t *ent;
    while ((ent = cbm_readdir(d)) != NULL) {
        if (cr_cancel_requested(ctx)) {
            failed = true;
            break;
        }
        entries_scanned++;
        if (entries_scanned > CR_MAX_CACHE_ENTRIES) {
            failed = true;
            break;
        }
        /* Internal stores are exact filenames (cbm_is_internal_cache_db).
         * Substring filtering would hide legitimate projects such as
         * orders_config_service or api-wal. */
        if (!cbm_is_project_index_db(ent->name)) {
            continue;
        }
        size_t len = strlen(ent->name);
        if (count >= CR_MAX_PROJECTS) {
            failed = true;
            break;
        }
        char project[CBM_DIRENT_NAME_MAX];
        size_t project_length = len - CR_DB_EXT_LEN;
        if (project_length == 0 || project_length >= sizeof(project)) {
            continue;
        }
        memcpy(project, ent->name, project_length);
        project[project_length] = '\0';
        if (!cbm_validate_project_name(project)) {
            continue;
        }
        cr_project_state_t state = cr_project_state(project);
        if (state == CR_PROJECT_LEGACY &&
            !cr_record_skip(&result->skipped_projects, &result->skipped_count, project,
                            "pre_768_schema")) {
            failed = true;
            break;
        }
        if (state != CR_PROJECT_USABLE) {
            continue;
        }
        if (count >= cap) {
            cap *= PAIR_LEN;
            char **tmp = realloc(projects, (size_t)cap * sizeof(char *));
            if (!tmp) {
                failed = true;
                break;
            }
            projects = tmp;
        }
        projects[count] = cbm_strdup(project);
        if (!projects[count]) {
            failed = true;
            break;
        }
        count++;
    }
    cbm_closedir(d);

    if (failed) {
        free_project_list(projects, count);
        return cr_cancel_requested(ctx) ? CBM_STORE_NOT_FOUND : CBM_STORE_ERR;
    }
    qsort(projects, (size_t)count, sizeof(*projects), cr_project_compare);
    int unique_count = 0;
    for (int i = 0; i < count; i++) {
        if (unique_count == 0 || strcmp(projects[i], projects[unique_count - 1]) != 0) {
            projects[unique_count++] = projects[i];
        } else {
            free(projects[i]);
        }
    }
    *out = projects;
    return unique_count;
}

static void free_project_list(char **projects, int count) {
    for (int i = 0; i < count; i++) {
        free(projects[i]);
    }
    free(projects);
}

static int collect_named_projects(const char **targets, int target_count, char ***out,
                                  cr_run_context_t *ctx) {
    *out = NULL;
    if (!targets || target_count <= 0 || target_count > CR_MAX_PROJECTS) {
        return -1;
    }
    char **projects = calloc((size_t)target_count, sizeof(*projects));
    if (!projects) {
        return -1;
    }
    int count = 0;
    for (int i = 0; i < target_count; i++) {
        if (cr_cancel_requested(ctx)) {
            free_project_list(projects, count);
            return CBM_STORE_NOT_FOUND;
        }
        if (!targets[i] || strcmp(targets[i], "*") == 0 || !cbm_validate_project_name(targets[i])) {
            free_project_list(projects, count);
            return -1;
        }
        projects[count] = cbm_strdup(targets[i]);
        if (!projects[count]) {
            free_project_list(projects, count);
            return -1;
        }
        count++;
    }
    qsort(projects, (size_t)count, sizeof(*projects), cr_project_compare);
    int unique_count = 0;
    for (int i = 0; i < count; i++) {
        if (unique_count == 0 || strcmp(projects[i], projects[unique_count - 1]) != 0) {
            projects[unique_count++] = projects[i];
        } else {
            free(projects[i]);
        }
    }
    *out = projects;
    return unique_count;
}

/* ── Phase E: Go module imports (#969) ───────────────────────────── */

/* Which packages the names in a result or on an edge are, as the `source` of a
 * Package node says it (pass_k8s.c). */
static const char CR_GO_ECOSYSTEM[] = "gomod";

/* The Go scope stored for one file (lsp_surface key "dl", doclink_go.c):
 * tab-separated records, one per line. */
typedef struct {
    const char *next;
} cr_go_records_t;

/* The next record of `kind`: its last field, copied to out. */
static bool cr_go_next(cr_go_records_t *it, char kind, char *out, size_t out_sz) {
    while (it->next && *it->next) {
        const char *line = it->next;
        size_t len = strcspn(line, "\n");
        it->next = line + len + (line[len] ? SKIP_ONE : 0);
        if (len < CR_COL_3 || line[0] != kind || line[SKIP_ONE] != '\t') {
            continue;
        }
        const char *field = line + len;
        while (field[-SKIP_ONE] != '\t') {
            field--;
        }
        size_t field_len = (size_t)(line + len - field);
        if (field_len > 0 && field_len < out_sz) {
            memcpy(out, field, field_len);
            out[field_len] = '\0';
            return true;
        }
    }
    return false;
}

/* Whether the graph of `project` has a go.mod the go command would read. */
static bool cr_go_has_gomod(cbm_store_t *store, const char *project) {
    sqlite3_stmt *s = NULL;
    bool found = false;
    if (sqlite3_prepare_v2(cbm_store_get_db(store),
                           "SELECT file_path FROM nodes WHERE project = ?1 AND label = 'File' "
                           "AND name = 'go.mod'",
                           CBM_NOT_FOUND, &s, NULL) == SQLITE_OK &&
        sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK) {
        while (!found && sqlite3_step(s) == SQLITE_ROW) {
            const char *rel = (const char *)sqlite3_column_text(s, 0);
            found = rel && cbm_go_path_is_built(rel);
        }
    }
    sqlite3_finalize(s);
    return found;
}

/* Add the modules `project` declares to `mods`. *unread is set when it has a
 * go.mod but its index names no module: one written by an older version, or
 * one that cannot be read. False when memory ran out. */
static bool cr_go_load_declared(const char *project, cbm_go_modules_t *mods, bool *unread) {
    *unread = false;
    char path[CR_PATH_BUF];
    cbm_store_t *store =
        cr_db_path(project, path, sizeof(path)) ? cbm_store_open_path_query(path) : NULL;
    cbm_project_t info = {0};
    if (!store || cbm_store_get_project(store, project, &info) != CBM_STORE_OK) {
        cbm_store_close(store);
        *unread = true;
        return true;
    }
    const int before = mods->count;
    bool ok = true;
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(cbm_store_get_db(store),
                           "SELECT rel_path, defs_json FROM lsp_surface WHERE project = ?1 "
                           "AND (rel_path = 'go.mod' OR rel_path LIKE '%/go.mod') "
                           "ORDER BY rel_path",
                           CBM_NOT_FOUND, &s, NULL) == SQLITE_OK &&
        sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK) {
        while (ok && sqlite3_step(s) == SQLITE_ROW) {
            const char *rel = (const char *)sqlite3_column_text(s, 0);
            const char *json = (const char *)sqlite3_column_text(s, SKIP_ONE);
            char module[CBM_SZ_1K];
            if (rel && cbm_go_path_is_built(rel) &&
                cr_go_module_path(json, module, sizeof(module))) {
                ok = cbm_go_modules_add_declared(mods, module, project, info.root_path, rel);
            }
        }
    }
    sqlite3_finalize(s);
    *unread = ok && mods->count == before && cr_go_has_gomod(store, project);
    cbm_project_free_fields(&info);
    cbm_store_close(store);
    return ok;
}

/* The modules of every indexed project, not only of the run's targets: a
 * module is linked only while exactly one indexed project declares it. An
 * incomplete list cannot prove that, so it yields no modules and no links, and
 * the result says so. A project whose modules cannot be read may be the second
 * one to declare a module; when `source` has Go modules, the result names it. */
static cr_run_status_t cr_go_load_all(const char *source, cbm_go_modules_t *mods,
                                      cbm_cross_repo_result_t *result, cr_run_context_t *ctx) {
    char **projects = NULL;
    cbm_cross_repo_result_t legacy = {0}; /* the stores the list leaves out */
    int count = collect_all_projects(&projects, ctx, &legacy);
    if (count < 0) {
        cbm_cross_repo_result_free(&legacy);
        result->imports_unavailable = true;
        cbm_log_warn("cross_repo.go_modules_unavailable", "reason", "project_list");
        return cr_cancel_requested(ctx) ? CR_RUN_CANCELLED : CR_RUN_OK;
    }
    bool ok = true;
    bool source_has_go = false;
    for (int i = 0; ok && i < count + legacy.skipped_count && !cr_cancel_requested(ctx); i++) {
        const char *project = i < count ? projects[i] : legacy.skipped_projects[i - count].project;
        const int before = mods->count;
        bool unread;
        ok = cr_go_load_declared(project, mods, &unread) &&
             (!unread || cr_record_skip(&result->unchecked_projects, &result->unchecked_count,
                                        project, "packages_unreadable"));
        source_has_go =
            source_has_go || (strcmp(project, source) == 0 && (unread || mods->count > before));
    }
    if (!source_has_go) { /* no import to check */
        cr_free_skips(&result->unchecked_projects, &result->unchecked_count);
    }
    free_project_list(projects, count);
    cbm_cross_repo_result_free(&legacy);
    return !ok ? CR_RUN_FAILED : (cr_cancel_requested(ctx) ? CR_RUN_CANCELLED : CR_RUN_OK);
}

/* The module paths the go.mod files of `project` require (pass_k8s.c). */
static bool cr_go_load_required(cbm_store_t *store, const char *project, cbm_go_modules_t *out) {
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(cbm_store_get_db(store),
                           "SELECT name FROM nodes WHERE project = ?1 AND label = 'Package' "
                           "AND json_extract(properties, '$.source') = 'gomod'",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return false;
    }
    bool ok = sqlite3_bind_text(s, SKIP_ONE, project, CBM_NOT_FOUND, SQLITE_STATIC) == SQLITE_OK;
    int step_rc = SQLITE_DONE;
    while (ok && (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *name = (const char *)sqlite3_column_text(s, 0);
        ok = !name || cbm_go_modules_add_required(out, name);
    }
    return sqlite3_finalize(s) == SQLITE_OK && ok && step_rc == SQLITE_DONE;
}

/* The node standing for module `path` in `project`'s graph, one for the module
 * it imports and the module that imports it: the Package its go.mod requires
 * (pass_k8s.c emit_dep_edge), else a Package made here. */
static int64_t cr_go_module_node(cbm_store_t *store, const char *project, const char *path,
                                 cr_run_context_t *ctx) {
    char qn[CR_PATH_BUF];
    int n = snprintf(qn, sizeof(qn), "%s.__gomod_dep__.%s", project, path);
    if (n <= 0 || n >= (int)sizeof(qn) || cr_cancel_requested(ctx)) {
        return 0;
    }
    cbm_node_t found = {0};
    if (cbm_store_find_node_by_qn(store, project, qn, &found) == CBM_STORE_OK) {
        int64_t id = found.id;
        cbm_node_free_fields(&found);
        return id;
    }
    cbm_node_t node = {.project = project,
                       .label = "Package",
                       .name = path,
                       .qualified_name = qn,
                       .file_path = "",
                       .properties_json = CR_STAND_IN_PROPS};
    int64_t id = cbm_store_upsert_node(store, &node);
    ctx->mutated = ctx->mutated || id > 0;
    return id;
}

/* One project of a pair. */
typedef struct {
    cbm_store_t *store;
    const char *project;
    bool loaded; /* `importer` is read, on the first use as the importing side */
    cbm_go_importer_t importer;
} cr_go_side_t;

/* A module of the exporting project. */
typedef struct {
    const cbm_go_module_t *module;
    yyjson_mut_val *imports; /* the current file's imports of it, or NULL */
} cr_go_export_t;

/* One importing project against one exporting project. */
typedef struct {
    const cr_go_side_t *src;
    const cr_go_side_t *tgt;
    const cbm_go_modules_t *declared;
    cr_go_export_t *exports; /* the modules tgt declares */
    int export_count;
    cbm_cross_repo_result_t *result;
    cr_run_context_t *run;
} cr_go_pair_t;

static bool cr_go_load_importer(cr_go_side_t *side, const cbm_go_modules_t *declared) {
    if (!side->loaded) {
        side->loaded = cbm_go_importer_load(side->project, declared, &side->importer) &&
                       cr_go_load_required(side->store, side->project, &side->importer.required);
    }
    return side->loaded;
}

/* Remember a module several indexed projects declare, once per run. */
static bool cr_go_note_ambiguous(cbm_cross_repo_result_t *result, const cbm_go_module_t *hit,
                                 const cbm_go_module_t *other) {
    for (int i = 0; i < result->ambiguous_count; i++) {
        if (strcmp(result->ambiguous_packages[i].package, hit->path) == 0) {
            return true;
        }
    }
    cbm_cross_repo_ambiguous_t *grown =
        cbm_realloc(CBM_MEM_CLASS_OTHER, result->ambiguous_packages,
                    ((size_t)result->ambiguous_count + 1U) * sizeof(*result->ambiguous_packages));
    if (!grown) {
        return false;
    }
    result->ambiguous_packages = grown;
    cbm_cross_repo_ambiguous_t *row = &grown[result->ambiguous_count++];
    row->ecosystem = CR_GO_ECOSYSTEM;
    row->package = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, hit->path);
    row->projects[0] = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, hit->project);
    row->projects[1] = other ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, other->project) : NULL;
    return row->package && row->projects[0] && (row->projects[1] || !other);
}

/* Properties of a CROSS_IMPORTS edge. `imports` is the import paths of the
 * file that reach the module; NULL on the exporting project's side. */
static char *cr_go_props(const char *target_project, const char *target_file, const char *module,
                         bool by_workspace, yyjson_mut_doc *doc, yyjson_mut_val *imports) {
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, root);
    bool ok = root && yyjson_mut_obj_add_str(doc, root, "target_project", target_project) &&
              yyjson_mut_obj_add_str(doc, root, "target_function", "") &&
              yyjson_mut_obj_add_str(doc, root, "target_file", target_file) &&
              yyjson_mut_obj_add_str(doc, root, "ecosystem", CR_GO_ECOSYSTEM) &&
              yyjson_mut_obj_add_str(doc, root, "package", module) &&
              yyjson_mut_obj_add_str(doc, root, "resolved_by",
                                     by_workspace ? "workspace" : "unique_package") &&
              (!imports || yyjson_mut_obj_add_val(doc, root, "imports", imports));
    return ok ? cbm_json_write_text(doc, cbm_json_writer_allocator(), NULL) : NULL;
}

/* The File node of `rel_path`; *id is 0 when the graph has none. */
static bool cr_go_file_node(const cr_go_side_t *side, const char *rel_path, int64_t *id) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    *id = 0;
    if (cbm_store_find_nodes_by_file(side->store, side->project, rel_path, &nodes, &count) !=
        CBM_STORE_OK) {
        return false;
    }
    for (int i = 0; i < count && *id == 0; i++) {
        *id = nodes[i].label && strcmp(nodes[i].label, "File") == 0 ? nodes[i].id : 0;
    }
    cbm_store_free_nodes(nodes, count);
    return true;
}

/* Link the file `rel_path` of module `from` to the module it imports: file ->
 * module in the importing project, importing module -> go.mod in the exporting
 * one, with every project that holds the importing module in its `targets`.
 * Returns 1, 0 when a graph lacks one of the two files (the surface rows and
 * the nodes are stored apart), CBM_STORE_ERR on failure or cancellation. */
static int cr_go_link(const cr_go_pair_t *pair, const cbm_go_module_t *from, const char *rel_path,
                      cr_go_export_t *to, yyjson_mut_doc *doc) {
    const cr_go_side_t *src = pair->src;
    const cr_go_side_t *tgt = pair->tgt;
    const cbm_go_module_t *module = to->module;
    char gomod[CR_PATH_BUF];
    snprintf(gomod, sizeof(gomod), "%s%sgo.mod", module->rel_dir, module->rel_dir[0] ? "/" : "");
    int64_t file_id;
    int64_t gomod_id;
    if (!cr_go_file_node(src, rel_path, &file_id) || !cr_go_file_node(tgt, gomod, &gomod_id)) {
        return CBM_STORE_ERR;
    }
    if (file_id == 0 || gomod_id == 0) {
        cbm_log_warn("cross_repo.go_file_without_node", "project",
                     file_id == 0 ? src->project : tgt->project, "file",
                     file_id == 0 ? rel_path : gomod);
        return 0;
    }
    const bool by_workspace =
        cbm_go_workspace_has(cbm_go_workspace_of(&src->importer, from), module);
    char *props = cr_go_props(tgt->project, gomod, module->path, by_workspace, doc, to->imports);
    int64_t node = props ? cr_go_module_node(src->store, src->project, module->path, pair->run) : 0;
    bool ok = node > 0 && cr_pending_add(src->store, src->project, file_id, node, "CROSS_IMPORTS",
                                         props, pair->run);
    cbm_free(CBM_MEM_CLASS_OTHER, props);
    if (!ok) {
        return CBM_STORE_ERR;
    }
    node = cr_go_module_node(tgt->store, tgt->project, from->path, pair->run);
    if (node > 0 && cr_pending_has(&pair->run->pending, tgt->store, node, gomod_id)) {
        return 1; /* another file of the module: its edge names one of them */
    }
    props = node > 0 ? cr_go_props(src->project, rel_path, module->path, by_workspace, doc, NULL)
                     : NULL;
    ok = props && cr_pending_add(tgt->store, tgt->project, node, gomod_id, "CROSS_IMPORTS", props,
                                 pair->run);
    cbm_free(CBM_MEM_CLASS_OTHER, props);
    return ok ? 1 : CBM_STORE_ERR;
}

/* Collect `import`, written in a file of module `from`, with the exported
 * module it resolves to. False when memory ran out. */
static bool cr_go_collect_import(const cr_go_pair_t *pair, const cbm_go_module_t *from,
                                 const char *import, yyjson_mut_doc *doc) {
    bool in_export = false;
    for (int i = 0; i < pair->export_count && !in_export; i++) {
        in_export = cbm_go_import_in_module(import, pair->exports[i].module->path);
    }
    if (!in_export) {
        return true;
    }
    const cbm_go_module_t *hit;
    const cbm_go_module_t *other;
    cbm_go_import_result_t found =
        cbm_go_import_resolve(import, from, pair->declared, &pair->src->importer, &hit, &other);
    if (found == CBM_GO_IMPORT_AMBIGUOUS) {
        return cr_go_note_ambiguous(pair->result, hit, other);
    }
    for (int i = 0; found == CBM_GO_IMPORT_MATCH && i < pair->export_count; i++) {
        cr_go_export_t *to = &pair->exports[i];
        if (to->module == hit) {
            to->imports = to->imports ? to->imports : yyjson_mut_arr(doc);
            return yyjson_mut_arr_add_strcpy(doc, to->imports, import);
        }
    }
    return true;
}

/* Link the file `rel_path` to every exported module it imports. Returns the
 * number of links, CBM_STORE_ERR on failure or cancellation. */
static int cr_go_link_file(const cr_go_pair_t *pair, const char *rel_path, const char *scope) {
    const cbm_go_module_t *from =
        cbm_go_modules_owner(pair->declared, pair->src->project, rel_path);
    char flags[CBM_SZ_32];
    if (!from || (cr_go_next(&(cr_go_records_t){scope}, 'P', flags, sizeof(flags)) &&
                  strchr(flags, 'i'))) { /* `//go:build ignore`: in no package */
        return 0;
    }
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    bool ok = doc != NULL;
    char import[CBM_SZ_1K];
    cr_go_records_t it = {scope};
    while (ok && cr_go_next(&it, 'I', import, sizeof(import))) {
        ok = cr_go_collect_import(pair, from, import, doc);
    }
    int links = 0;
    for (int i = 0; i < pair->export_count; i++) {
        cr_go_export_t *to = &pair->exports[i];
        if (ok && to->imports) {
            int linked = cr_go_link(pair, from, rel_path, to, doc);
            ok = linked != CBM_STORE_ERR;
            links += ok ? linked : 0;
        }
        to->imports = NULL; /* it lives in this file's doc */
    }
    yyjson_mut_doc_free(doc);
    return ok ? links : CBM_STORE_ERR;
}

/* Link every file of the importing project, in one scan of its surface rows. */
static cr_match_result_t cr_go_link_files(const cr_go_pair_t *pair) {
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(cbm_store_get_db(pair->src->store),
                           "SELECT rel_path, defs_json FROM lsp_surface WHERE project = ?1 "
                           "AND rel_path LIKE '%.go' ORDER BY rel_path",
                           CBM_NOT_FOUND, &s, NULL) != SQLITE_OK) {
        return cr_match_finish(pair->run, 0, true);
    }
    int count = 0;
    bool failed = sqlite3_bind_text(s, SKIP_ONE, pair->src->project, CBM_NOT_FOUND,
                                    SQLITE_STATIC) != SQLITE_OK;
    int step_rc = SQLITE_DONE;
    while (!failed && !cr_cancel_requested(pair->run) &&
           (step_rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *rel = (const char *)sqlite3_column_text(s, 0);
        char *scope = NULL;
        if (!rel || !cbm_go_path_is_built(rel)) {
            continue;
        }
        int linked = CBM_STORE_ERR;
        if (cbm_doclinks_scope_from_surface_json((const char *)sqlite3_column_text(s, SKIP_ONE),
                                                 &scope) == 0) {
            linked = scope ? cr_go_link_file(pair, rel, scope) : 0;
        }
        cbm_free(CBM_MEM_CLASS_OTHER, scope);
        failed = linked == CBM_STORE_ERR && !cr_cancel_requested(pair->run);
        count += linked > 0 ? linked : 0;
    }
    if (!failed && !cr_cancel_requested(pair->run) && step_rc != SQLITE_DONE) {
        failed = true;
    }
    if (sqlite3_finalize(s) != SQLITE_OK) {
        failed = true;
    }
    return cr_match_finish(pair->run, count, failed);
}

/* Go files of src that import a module tgt declares. */
static cr_match_result_t match_go_imports(cr_go_side_t *src, const cr_go_side_t *tgt,
                                          const cbm_go_modules_t *declared,
                                          cbm_cross_repo_result_t *result, cr_run_context_t *ctx) {
    int src_modules = 0;
    int tgt_modules = 0;
    for (int i = 0; i < declared->count; i++) {
        src_modules += strcmp(declared->items[i].project, src->project) == 0;
        tgt_modules += strcmp(declared->items[i].project, tgt->project) == 0;
    }
    if (src_modules == 0 || tgt_modules == 0) {
        return cr_match_finish(ctx, 0, false);
    }
    cr_go_export_t *exports =
        cbm_calloc(CBM_MEM_CLASS_OTHER, (size_t)tgt_modules * sizeof(*exports));
    if (!exports || !cr_go_load_importer(src, declared)) {
        cbm_free(CBM_MEM_CLASS_OTHER, exports);
        return cr_match_finish(ctx, 0, true);
    }
    cr_go_pair_t pair = {.src = src,
                         .tgt = tgt,
                         .declared = declared,
                         .exports = exports,
                         .result = result,
                         .run = ctx};
    for (int i = 0; i < declared->count; i++) {
        if (strcmp(declared->items[i].project, tgt->project) == 0) {
            exports[pair.export_count++].module = &declared->items[i];
        }
    }
    cr_match_result_t matched = cr_go_link_files(&pair);
    cbm_free(CBM_MEM_CLASS_OTHER, exports);
    return matched;
}

/* ── Last-run marker ─────────────────────────────────────────────── */

static bool cr_status_key(const char *project, char *buf, size_t bufsz) {
    int written = snprintf(buf, bufsz, "cross_repo_last_run:%s", project);
    return written > 0 && (size_t)written < bufsz;
}

/* Record this run in the SOURCE store's store_meta, next to the CROSS_*
 * edges it just rewrote: a reindex that rebuilds the store drops both
 * together, so the marker can never outlive the links it describes. Written
 * once the source's previous CROSS_* generation was cleaned, whatever the
 * outcome, because from then on the old summary no longer matches the graph.
 * Project names are validated ([A-Za-z0-9._-]) or "*", so no JSON escaping is
 * needed. Best-effort: a marker failure is logged, never fails the run. */
static void cr_record_last_run(cbm_store_t *src_store, const char *project, const char **targets,
                               int target_count, const cbm_cross_repo_result_t *result) {
    char key[CR_QN_BUF];
    if (!cr_status_key(project, key, sizeof(key))) {
        return;
    }
    size_t cap = CR_PROPS_BUF;
    for (int i = 0; i < target_count; i++) {
        cap += (targets[i] ? strlen(targets[i]) : 0) + CR_COL_4;
    }
    char *json = cbm_alloc(CBM_MEM_CLASS_OTHER, cap);
    if (!json) {
        return;
    }
    char when[CBM_SZ_32];
    time_t now = time(NULL);
    struct tm tm_now;
    if (!cbm_gmtime_r(&now, &tm_now) ||
        strftime(when, sizeof(when), "%Y-%m-%dT%H:%M:%SZ", &tm_now) == 0) {
        when[0] = '\0';
    }
    const char *outcome = result->failed ? "failed" : result->cancelled ? "cancelled" : "complete";
    size_t len = (size_t)snprintf(
        json, cap, "{\"last_run_at\":\"%s\",\"outcome\":\"%s\",\"targets\":[", when, outcome);
    for (int i = 0; i < target_count && len < cap; i++) {
        len += (size_t)snprintf(json + len, cap - len, "%s\"%s\"", i ? "," : "",
                                targets[i] ? targets[i] : "");
    }
    if (len < cap) {
        int total = result->http_edges + result->async_edges + result->channel_edges +
                    result->grpc_edges + result->graphql_edges + result->trpc_edges +
                    result->import_edges;
        len += (size_t)snprintf(json + len, cap - len,
                                "],\"projects_scanned\":%d,\"total_cross_edges\":%d,"
                                "\"skipped_projects\":%d}",
                                result->projects_scanned, total, result->skipped_count);
    }
    if (len >= cap || cbm_store_meta_put(src_store, key, json) != CBM_STORE_OK) {
        cbm_log_warn("cross_repo.status_unrecorded", "project", project);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, json);
}

bool cbm_cross_repo_add_status_json(struct yyjson_mut_doc *doc, struct yyjson_mut_val *parent,
                                    cbm_store_t *store, const char *project) {
    char key[CR_QN_BUF];
    if (!doc || !parent || !store || !project || !cr_status_key(project, key, sizeof(key))) {
        return false;
    }
    char *raw = NULL;
    int rc = cbm_store_meta_get(store, key, &raw);
    yyjson_doc *recorded = rc == CBM_STORE_OK ? yyjson_read(raw, strlen(raw), 0) : NULL;
    cbm_free(CBM_MEM_CLASS_STORE, raw);
    yyjson_val *recorded_root = recorded ? yyjson_doc_get_root(recorded) : NULL;
    yyjson_mut_val *status = NULL;
    if (yyjson_is_obj(recorded_root)) {
        status = yyjson_val_mut_copy(doc, recorded_root);
    }
    if (!status) {
        status = yyjson_mut_obj(doc);
    }
    yyjson_doc_free(recorded);
    if (!status) {
        return false;
    }
    /* "never_run" is the honest reading of an absent marker: no run with this
     * project as the source has completed its cleanup since the store was
     * (re)built. A target-side run still leaves its CROSS_* edges here. */
    const char *state = rc == CBM_STORE_NOT_FOUND         ? "never_run"
                        : yyjson_mut_obj_size(status) > 0 ? "ran"
                                                          : "unavailable";
    yyjson_mut_obj_add_str(doc, status, "status", state);
    return yyjson_mut_obj_add_val(doc, parent, "cross_repo", status);
}

void cbm_cross_repo_result_free(cbm_cross_repo_result_t *result) {
    if (!result) {
        return;
    }
    cr_free_skips(&result->skipped_projects, &result->skipped_count);
    cr_free_skips(&result->unchecked_projects, &result->unchecked_count);
    for (int i = 0; i < result->ambiguous_count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, result->ambiguous_packages[i].package);
        cbm_free(CBM_MEM_CLASS_OTHER, result->ambiguous_packages[i].projects[0]);
        cbm_free(CBM_MEM_CLASS_OTHER, result->ambiguous_packages[i].projects[1]);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, result->ambiguous_packages);
    result->ambiguous_packages = NULL;
    result->ambiguous_count = 0;
}

static cr_run_status_t add_match_count(int *total, cr_match_result_t matched) {
    *total += matched.count;
    return matched.status;
}

/* Link the calls of `src` to the project `tgt`. `caller` is src's index in the
 * gRPC scope. */
static cr_run_status_t cr_match_calls(cbm_store_t *src_store, const char *src,
                                      cbm_store_t *tgt_store, const char *tgt,
                                      const cr_grpc_scope_t *grpc, int caller,
                                      cbm_cross_repo_result_t *result, cr_run_context_t *ctx) {
    cr_run_status_t status = add_match_count(
        &result->http_edges, match_http_routes(src_store, src, tgt_store, tgt, ctx));
    if (status == CR_RUN_OK) {
        status = add_match_count(&result->async_edges,
                                 match_async_routes(src_store, src, tgt_store, tgt, ctx));
    }
    if (status == CR_RUN_OK) {
        status = add_match_count(&result->channel_edges,
                                 match_channels(src_store, src, tgt_store, tgt, ctx));
    }
    if (status == CR_RUN_OK) {
        status = add_match_count(&result->grpc_edges,
                                 match_typed_routes(src_store, src, tgt_store, tgt, "GRPC_CALLS",
                                                    "service", "method", "CROSS_GRPC_CALLS", grpc,
                                                    caller, ctx));
    }
    if (status == CR_RUN_OK) {
        status = add_match_count(&result->graphql_edges,
                                 match_typed_routes(src_store, src, tgt_store, tgt, "GRAPHQL_CALLS",
                                                    "operation", "operation", "CROSS_GRAPHQL_CALLS",
                                                    NULL, 0, ctx));
    }
    if (status == CR_RUN_OK) {
        status = add_match_count(&result->trpc_edges,
                                 match_typed_routes(src_store, src, tgt_store, tgt, "TRPC_CALLS",
                                                    "procedure", "procedure", "CROSS_TRPC_CALLS",
                                                    NULL, 0, ctx));
    }
    return status;
}

/* ── Entry point ─────────────────────────────────────────────────── */

cbm_cross_repo_result_t cbm_cross_repo_match_cancellable(const char *project,
                                                         const char **target_projects,
                                                         int target_count,
                                                         const atomic_int *cancelled) {
    cbm_cross_repo_result_t result = {0};
    cr_run_context_t run = {.cancelled = cancelled};
    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    if (!project || !cbm_validate_project_name(project) || !target_projects || target_count <= 0 ||
        (target_count == SKIP_ONE && !target_projects[0]) || !cr_project_exists(project)) {
        result.failed = true;
        return result;
    }
    if (cr_cancel_requested(&run)) {
        result.cancelled = true;
        return result;
    }

    /* Resolve target projects */
    char **resolved = NULL;
    int resolved_count = 0;

    if (target_count == SKIP_ONE && target_projects[0] && strcmp(target_projects[0], "*") == 0) {
        resolved_count = collect_all_projects(&resolved, &run, &result);
    } else {
        resolved_count = collect_named_projects(target_projects, target_count, &resolved, &run);
    }
    if (resolved_count < 0) {
        result.cancelled = cr_cancel_requested(&run);
        result.failed = !result.cancelled;
        return result;
    }
    int other_targets = 0;
    for (int i = 0; i < resolved_count; i++) {
        if (cr_cancel_requested(&run)) {
            result.cancelled = true;
            free_project_list(resolved, resolved_count);
            return result;
        }
        if (strcmp(resolved[i], project) == 0) {
            continue;
        }
        if (!cr_project_exists(resolved[i])) {
            result.failed = true;
            free_project_list(resolved, resolved_count);
            return result;
        }
        other_targets++;
    }
    /* Nothing but the source itself to match against (a self-only list, or
     * ["*"] in a store holding only the source). Reporting that as success
     * with projects_scanned:0 is indistinguishable from "these services share
     * no routes", and the source's existing CROSS_* edges would be wiped below
     * with nothing to rebuild them. Fail before any write. (#1133) */
    if (other_targets == 0) {
        result.failed = true;
        result.no_targets = true;
        free_project_list(resolved, resolved_count);
        return result;
    }

    /* Every input is known to exist before destructive source cleanup. The
     * read-write open itself also omits CREATE so a race cannot create ghosts. */
    cbm_store_t *src_store = cr_open_existing_project(project);
    if (!src_store) {
        result.failed = true;
        free_project_list(resolved, resolved_count);
        return result;
    }

    if (cr_cancel_requested(&run)) {
        result.cancelled = true;
        cbm_store_close(src_store);
        free_project_list(resolved, resolved_count);
        return result;
    }

    cbm_go_modules_t go_modules = {0};
    cr_run_status_t go_status = cr_go_load_all(project, &go_modules, &result, &run);
    if (go_status != CR_RUN_OK) {
        result.cancelled = go_status == CR_RUN_CANCELLED;
        result.failed = go_status == CR_RUN_FAILED;
        cbm_go_modules_free(&go_modules);
        cbm_store_close(src_store);
        free_project_list(resolved, resolved_count);
        return result;
    }

    /* Clean existing CROSS_* edges for this project */
    cr_run_status_t cleanup_status = delete_cross_edges(src_store, project, &run);
    if (cleanup_status != CR_RUN_OK) {
        result.cancelled = cleanup_status == CR_RUN_CANCELLED;
        result.partial_results = result.cancelled && run.mutated;
        result.failed = cleanup_status == CR_RUN_FAILED;
        cbm_go_modules_free(&go_modules);
        cbm_store_close(src_store);
        free_project_list(resolved, resolved_count);
        return result;
    }

    cr_grpc_scope_t grpc = {0};
    if (!cr_grpc_scope_load(&grpc, src_store, project, resolved, resolved_count, &run)) {
        result.failed = true;
    }

    cr_go_side_t go_source = {.store = src_store, .project = project};

    /* Match against each target */
    for (int i = 0; !result.failed && i < resolved_count; i++) {
        if (cr_cancel_requested(&run)) {
            result.cancelled = true;
            result.partial_results = run.mutated;
            break;
        }
        const char *tgt = resolved[i];
        if (strcmp(tgt, project) == 0) {
            continue; /* skip self */
        }

        /* Open target store read-write (for bidirectional edge writes) */
        cbm_store_t *tgt_store = cr_open_existing_project(tgt);
        if (!tgt_store) {
            result.failed = true;
            break;
        }

        /* Both directions: when this pass runs from the provider side, the
         * consumer's calls live in tgt, not src, and the provider's edges about
         * them were just wiped with src's. A caller edge lives in exactly one
         * DB, so the two directions scan disjoint edge sets and never
         * double-count a pair. (#523) */
        cr_run_status_t match_status = cr_forget_project(tgt_store, tgt, project, &run);
        if (match_status == CR_RUN_OK) {
            match_status = cr_match_calls(src_store, project, tgt_store, tgt, &grpc, resolved_count,
                                          &result, &run);
        }
        if (match_status == CR_RUN_OK) {
            match_status =
                cr_match_calls(tgt_store, tgt, src_store, project, &grpc, i, &result, &run);
        }
        /* Both directions, as for HTTP: the importing side may be either. */
        cr_go_side_t go_target = {.store = tgt_store, .project = tgt};
        if (match_status == CR_RUN_OK) {
            match_status =
                add_match_count(&result.import_edges, match_go_imports(&go_source, &go_target,
                                                                       &go_modules, &result, &run));
        }
        if (match_status == CR_RUN_OK) {
            match_status =
                add_match_count(&result.import_edges, match_go_imports(&go_target, &go_source,
                                                                       &go_modules, &result, &run));
        }
        cbm_go_importer_free(&go_target.importer);

        cbm_store_close(tgt_store);
        if (match_status == CR_RUN_FAILED) {
            result.failed = true;
            break;
        }
        if (match_status == CR_RUN_CANCELLED || cr_cancel_requested(&run)) {
            result.cancelled = true;
            result.partial_results = run.mutated;
            break;
        }
        result.projects_scanned++;
    }

    cr_grpc_scope_free(&grpc);
    cr_record_last_run(src_store, project, target_projects, target_count, &result);
    cbm_store_close(src_store);

    cbm_go_importer_free(&go_source.importer);
    cbm_go_modules_free(&go_modules);
    free_project_list(resolved, resolved_count);

    struct timespec t1;
    clock_gettime(CLOCK_MONOTONIC, &t1);
    result.elapsed_ms = ((double)(t1.tv_sec - t0.tv_sec) * CR_MS_PER_SEC) +
                        ((double)(t1.tv_nsec - t0.tv_nsec) / CR_NS_PER_MS);

    if (result.cancelled) {
        cbm_log_info("cross_repo.cancelled", "project", project, "partial_results",
                     result.partial_results ? "true" : "false");
    } else {
        int total = result.http_edges + result.async_edges + result.channel_edges +
                    result.grpc_edges + result.graphql_edges + result.trpc_edges +
                    result.import_edges;
        cbm_log_info("cross_repo.done", "project", project, "total", cr_itoa(total));
    }

    return result;
}

cbm_cross_repo_result_t cbm_cross_repo_match(const char *project, const char **target_projects,
                                             int target_count) {
    return cbm_cross_repo_match_cancellable(project, target_projects, target_count, NULL);
}
