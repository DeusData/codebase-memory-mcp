/*
 * pipeline_delta.c — delta-repair staging primitives (closure route only).
 *
 * The dedicated incremental subsystem: instead of loading the whole previous
 * graph into RAM and dumping a complete new generation, the closure route
 * CLONES the live database (copy-on-write where the filesystem offers it),
 * PATCHES exactly the repaired node/edge set into the clone inside one
 * transaction, and publishes through the same sealed-staging finalize leg as
 * the dump path. The general indexing pipeline is untouched; these
 * primitives exist only for the closure orchestration in
 * pipeline_incremental.c.
 *
 * Id discipline carries the design: node ids are AUTOINCREMENT and never
 * reused, the small in-RAM gbuf is pre-seeded with PROXY nodes carrying
 * their real database ids, and fresh nodes are numbered above the previous
 * generation's MAX(id) — so "id > max_db_id" is the complete, marker-free
 * definition of what the patch inserts, and every edge endpoint id is
 * database-valid by construction.
 *
 * FTS policy: the nodes_fts table is contentless, so purged rows cannot be
 * deleted individually on existing databases; their rowids can never alias
 * a live node again (AUTOINCREMENT), so dead entries simply drop out of the
 * rowid join at query time. The patch inserts rows for exactly the new
 * nodes through cbm_store_fts_rebuild() — the SAME writer the wholesale
 * rebuild uses, so the two paths cannot index different column sets. This
 * path is the one most users actually hit: a hand-written INSERT here that
 * named only the identifier columns would leave nodes_fts.body NULL for
 * every node arriving by delta merge, invisibly, while a full reindex
 * looked perfect (#518/#519).
 */
#include "foundation/constants.h"
#include "pipeline/pipeline_internal.h"

#include <stdint.h> /* intptr_t — SQLITE_TRANSIENT wrapper */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "foundation/compat_fs.h"
#include "foundation/hash_table.h"
#include "foundation/mem_core.h"
#include "foundation/log.h"
#include "foundation/platform.h" /* cbm_now_ms */
#include "sqlite3.h"
#include "store/store.h"
#include "yyjson/yyjson.h"

enum { DELTA_IN_CHUNK = 200 };

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
/* A smaller chunk lets a test cross chunk boundaries with a few files. */
static int g_delta_test_in_chunk = 0;

void cbm_delta_test_set_in_chunk(int paths_per_chunk) {
    g_delta_test_in_chunk =
        paths_per_chunk > 0 && paths_per_chunk <= DELTA_IN_CHUNK ? paths_per_chunk : 0;
}

/* The next stand-in edge load fails (cbm_delta_load_standin_edges). */
static bool g_delta_test_fail_standin_load = false;

void cbm_delta_test_fail_standin_load_once(void) {
    g_delta_test_fail_standin_load = true;
}
#endif

/* Paths bound per statement: DELTA_IN_CHUNK, or the test seam's smaller value. */
static int delta_in_chunk(void) {
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (g_delta_test_in_chunk > 0) {
        return g_delta_test_in_chunk;
    }
#endif
    return DELTA_IN_CHUNK;
}

/* Positional bind indices for the snapshot re-link statement. */
enum {
    DELTA_BIND_1 = 1,
    DELTA_BIND_2 = 2,
    DELTA_BIND_3 = 3,
    DELTA_BIND_4 = 4,
    DELTA_BIND_5 = 5,
};

/* Module-local SQLITE_TRANSIENT wrapper to dodge performance-no-int-to-ptr.
 * Same pattern as store.c's BIND_TRANSIENT and mcp.c's MCP_SQLITE_TRANSIENT. */
static sqlite3_destructor_type delta_sqlite_transient(void) {
    static const volatile intptr_t raw = -1;
    sqlite3_destructor_type dtor = NULL;
    memcpy(&dtor, (const void *)&raw, sizeof(dtor));
    return dtor;
}
#define DELTA_SQLITE_TRANSIENT (delta_sqlite_transient())

/* Assemble "?,?,...,?" for a chunked IN list. buf must hold 2*count. */
static void delta_placeholders(char *buf, int count) {
    int pos = 0;
    for (int i = 0; i < count; i++) {
        buf[pos++] = '?';
        if (i + 1 < count) {
            buf[pos++] = ',';
        }
    }
    buf[pos] = '\0';
}

int cbm_delta_stage_clone(const char *final_db_path, char **out_stage_path) {
    *out_stage_path = NULL;
    char *stage = cbm_pipeline_create_staging_path(final_db_path);
    if (!stage) {
        return CBM_NOT_FOUND;
    }
    if (cbm_clone_or_copy_file(final_db_path, stage) != 0) {
        cbm_pipeline_discard_stage(stage);
        free(stage);
        return CBM_NOT_FOUND;
    }
    *out_stage_path = stage;
    return 0;
}

/* Snapshot inbound cross-file edges into the given files from OUTSIDE them,
 * keyed by endpoint qualified names — the same semantics as the gbuf-based
 * capture, expressed as one indexed query per chunk. Edge types a full
 * reindex recomputes wholesale are excluded for the same reasons recorded
 * there (restoring a stale copy could produce edges a full build would not). */
static bool delta_edge_type_is_recomputed(const char *type) {
    return type && (strcmp(type, "SIMILAR_TO") == 0 || strcmp(type, "SEMANTICALLY_RELATED") == 0 ||
                    strcmp(type, "FILE_CHANGES_WITH") == 0 || strcmp(type, "DATA_FLOWS") == 0);
}

typedef struct {
    cbm_delta_saved_edge_t *items;
    int count;
    int cap;
} delta_snapshot_t;

/* Append the current row (source QN, target QN, type, properties); 0 or -1. */
static int delta_snapshot_add(delta_snapshot_t *snap, sqlite3_stmt *stmt) {
    if (snap->count >= snap->cap) {
        int ncap = snap->cap ? snap->cap * 2 : 64;
        cbm_delta_saved_edge_t *grown = realloc(snap->items, (size_t)ncap * sizeof(*snap->items));
        if (!grown) {
            return CBM_NOT_FOUND;
        }
        snap->items = grown;
        snap->cap = ncap;
    }
    const char *sq = (const char *)sqlite3_column_text(stmt, 0);
    const char *tq = (const char *)sqlite3_column_text(stmt, 1);
    const char *type = (const char *)sqlite3_column_text(stmt, 2);
    const char *props = (const char *)sqlite3_column_text(stmt, 3);
    cbm_delta_saved_edge_t *e = &snap->items[snap->count];
    e->source_qn = strdup(sq ? sq : "");
    e->target_qn = strdup(tq ? tq : "");
    e->type = strdup(type ? type : "");
    e->props = strdup(props ? props : "{}");
    if (!e->source_qn || !e->target_qn || !e->type || !e->props) {
        free(e->source_qn);
        free(e->target_qn);
        free(e->type);
        free(e->props);
        return CBM_NOT_FOUND;
    }
    snap->count++;
    return 0;
}

/* One chunk of targets: the edges into them whose source file is not in
 * `repaired` (the WHOLE repaired set, not this chunk); 0 or -1. */
static int delta_snapshot_chunk(sqlite3 *db, const char *project, const char *const *paths,
                                int chunk, const CBMHashTable *repaired, delta_snapshot_t *snap) {
    char ph[2 * DELTA_IN_CHUNK + 1];
    delta_placeholders(ph, chunk);
    char sql[CBM_SZ_4K];
    int n = snprintf(sql, sizeof(sql),
                     /* CROSS JOIN pins nodes-first: the planner otherwise walks
                      * EVERY project edge through the url_path index prefix
                      * (measured 14.6s vs 4ms at kernel scale). */
                     "SELECT src.qualified_name, tgt.qualified_name, e.type, e.properties,"
                     " src.file_path"
                     " FROM nodes tgt"
                     " CROSS JOIN edges e ON e.target_id = tgt.id"
                     " CROSS JOIN nodes src ON e.source_id = src.id"
                     " WHERE tgt.project = ?1 AND tgt.file_path IN (%s)"
                     " AND src.file_path <> '' AND src.file_path IS NOT NULL",
                     ph);
    if (n < 0 || (size_t)n >= sizeof(sql)) {
        return CBM_NOT_FOUND;
    }
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    for (int i = 0; i < chunk; i++) {
        sqlite3_bind_text(stmt, 2 + i, paths[i], CBM_NOT_FOUND, SQLITE_TRANSIENT);
    }
    int step_rc;
    while ((step_rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char *type = (const char *)sqlite3_column_text(stmt, 2);
        const char *eprops = (const char *)sqlite3_column_text(stmt, 3);
        const char *src_file = (const char *)sqlite3_column_text(stmt, 4);
        /* the env join's edges come from file-owned EnvVars, but every
         * run recomputes them whole (pass_envjoin.c) */
        bool joined = type && strcmp(type, CBM_ENVJOIN_EDGE_TYPE) == 0 && eprops &&
                      strstr(eprops, "\"strategy\":\"env_read\"");
        if (delta_edge_type_is_recomputed(type) || joined || !src_file ||
            cbm_ht_get(repaired, src_file)) {
            continue;
        }
        if (delta_snapshot_add(snap, stmt) != 0) {
            sqlite3_finalize(stmt);
            return CBM_NOT_FOUND;
        }
    }
    sqlite3_finalize(stmt);
    return step_rc == SQLITE_DONE ? 0 : CBM_NOT_FOUND;
}

/* `paths` as a set, or NULL. */
static CBMHashTable *delta_path_set(const char *const *paths, int path_count) {
    CBMHashTable *set = cbm_ht_create((uint32_t)path_count * 2);
    for (int i = 0; set && i < path_count; i++) {
        cbm_ht_set(set, paths[i], (void *)paths[i]);
    }
    return set;
}

int cbm_delta_snapshot_inbound(cbm_store_t *store, const char *project, const char *const *paths,
                               int path_count, cbm_delta_saved_edge_t **out, int *out_count) {
    *out = NULL;
    *out_count = 0;
    if (path_count <= 0) {
        return 0;
    }
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    /* "From outside" means outside the whole repaired set. The targets are
     * bound one chunk at a time, and a NOT IN over that chunk alone let an
     * edge from a repaired file of another chunk through: the re-link then
     * restored an edge the edit had removed (a repair of more than one chunk
     * of files, e.g. after a large pull). Each row's source file is looked
     * up in a set of every repaired path instead. */
    CBMHashTable *repaired = delta_path_set(paths, path_count);
    if (!repaired) {
        return CBM_NOT_FOUND;
    }
    delta_snapshot_t snap = {0};
    int rc = 0;
    int step = delta_in_chunk();
    for (int off = 0; off < path_count && rc == 0; off += step) {
        int chunk = path_count - off < step ? path_count - off : step;
        rc = delta_snapshot_chunk(db, project, paths + off, chunk, repaired, &snap);
    }
    cbm_ht_free(repaired);
    if (rc != 0) {
        cbm_delta_free_snapshot(snap.items, snap.count);
        return CBM_NOT_FOUND;
    }
    *out = snap.items;
    *out_count = snap.count;
    return 0;
}

void cbm_delta_free_snapshot(cbm_delta_saved_edge_t *items, int count) {
    if (!items) {
        return;
    }
    for (int i = 0; i < count; i++) {
        free(items[i].source_qn);
        free(items[i].target_qn);
        free(items[i].type);
        free(items[i].props);
    }
    free(items);
}

/* #1300: a purge of many files can run long; its end was all it logged. Counts
 * only, after a chunk of `step` paths: at most DELTA_PURGE_PROGRESS_STEPS lines
 * plus the last one, however many chunks there are. */
enum { DELTA_PURGE_PROGRESS_STEPS = 20 };

static void delta_purge_progress(int done, int total, int step, uint64_t start_ms) {
    int chunks_done = (done + step - SKIP_ONE) / step;
    int chunks = (total + step - SKIP_ONE) / step;
    int stride = (chunks + DELTA_PURGE_PROGRESS_STEPS - SKIP_ONE) / DELTA_PURGE_PROGRESS_STEPS;
    if (chunks_done % stride != 0 && done != total) {
        return;
    }
    char done_buf[CBM_SZ_32];
    char total_buf[CBM_SZ_32];
    char ms_buf[CBM_SZ_32];
    snprintf(done_buf, sizeof(done_buf), "%d", done);
    snprintf(total_buf, sizeof(total_buf), "%d", total);
    snprintf(ms_buf, sizeof(ms_buf), "%llu", (unsigned long long)(cbm_now_ms() - start_ms));
    cbm_log_info("delta.purge.progress", "files_done", done_buf, "files_total", total_buf,
                 "elapsed_ms", ms_buf);
}

int cbm_delta_purge(cbm_store_t *store, const char *project, const char *const *paths,
                    int path_count) {
    if (path_count <= 0) {
        return 0;
    }
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    /* Each chunk deletes its own paths: the chunks together delete the whole
     * set, so this loop needs no set-wide view. */
    int step = delta_in_chunk();
    uint64_t start_ms = cbm_now_ms();
    for (int off = 0; off < path_count; off += step) {
        int chunk = path_count - off < step ? path_count - off : step;
        char ph[2 * DELTA_IN_CHUNK + 1];
        delta_placeholders(ph, chunk);
        char sql[CBM_SZ_1K];
        int n = snprintf(sql, sizeof(sql),
                         "DELETE FROM nodes WHERE project = ?1 AND file_path IN (%s)", ph);
        if (n < 0 || (size_t)n >= sizeof(sql)) {
            return CBM_NOT_FOUND;
        }
        sqlite3_stmt *stmt = NULL;
        if (sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
            return CBM_NOT_FOUND;
        }
        sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
        for (int i = 0; i < chunk; i++) {
            sqlite3_bind_text(stmt, 2 + i, paths[off + i], CBM_NOT_FOUND, SQLITE_TRANSIENT);
        }
        int rc = sqlite3_step(stmt);
        sqlite3_finalize(stmt);
        if (rc != SQLITE_DONE) {
            return CBM_NOT_FOUND;
        }
        delta_purge_progress(off + chunk, path_count, step, start_ms);
    }
    return 0;
}

/* Run a node DELETE binding ?1 = project, ?2 = label, ?3.. = the first
 * `type_count` of `types`; the number of nodes deleted, or -1. */
static int delta_delete_nodes(sqlite3 *db, const char *sql, const char *project, const char *label,
                              const char *const *types, int type_count) {
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, label, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    for (int i = 0; i < type_count; i++) {
        sqlite3_bind_text(stmt, i + 3, types[i], CBM_NOT_FOUND, SQLITE_TRANSIENT);
    }
    int rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    return rc == SQLITE_DONE ? sqlite3_changes(db) : CBM_NOT_FOUND;
}

int cbm_delta_drop_edgeless(cbm_store_t *store, const char *project, const char *label) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    /* Each NOT EXISTS is served by an (id, type) index's id prefix. */
    static const char SQL[] =
        "DELETE FROM nodes WHERE project = ?1 AND label = ?2"
        " AND (file_path IS NULL OR file_path = '')"
        " AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target_id = nodes.id)"
        " AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.source_id = nodes.id)";
    return delta_delete_nodes(db, SQL, project, label, NULL, 0);
}

/* Run `sql` binding ?1 = project; 0, or CBM_NOT_FOUND. */
static int delta_exec_project(cbm_store_t *store, const char *project, const char *sql) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *stmt = NULL;
    if (!db || sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    int rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    return rc == SQLITE_DONE ? 0 : CBM_NOT_FOUND;
}

int cbm_delta_unlink_grpc_short_routes(cbm_store_t *store, const char *project) {
    return delta_exec_project(store, project,
                              "DELETE FROM edges WHERE project = ?1 AND type = 'HANDLES'"
                              " AND (instr(properties, '\"via\":\"" CBM_GRPC_VIA_NAME "\"') > 0"
                              " OR instr(properties, '\"via\":\"" CBM_GRPC_VIA_PATH "\"') > 0)");
}

bool cbm_grpc_protos_load(cbm_grpc_protos_t *protos, cbm_store_t *store, const char *project) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *stmt = NULL;
    if (!db ||
        sqlite3_prepare_v2(db,
                           "SELECT json_extract(e.properties, '$.short'), r.qualified_name,"
                           " rpc.file_path FROM edges e JOIN nodes r ON r.id = e.target_id"
                           " JOIN nodes rpc ON rpc.id = e.source_id WHERE e.project = ?1"
                           " AND e.type = 'HANDLES'"
                           " AND instr(e.properties, '\"via\":\"proto_rpc\",\"short\":') > 0",
                           CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    bool ok = true;
    int rc;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW && ok) {
        const char *key = (const char *)sqlite3_column_text(stmt, 0);
        const char *route = (const char *)sqlite3_column_text(stmt, 1);
        const char *path = (const char *)sqlite3_column_text(stmt, 2);
        ok = !key || !route || !path || cbm_grpc_protos_add(protos, key, route, path);
    }
    sqlite3_finalize(stmt);
    return ok && rc == SQLITE_DONE;
}

/* The twin of link_grpc_module_routes. */
static int delta_link_grpc_module_routes(cbm_store_t *store, const char *project) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *routes = NULL;
    sqlite3_stmt *link = NULL;
    cbm_grpc_protos_t protos = {0};
    bool loaded = false;
    bool ok = sqlite3_prepare_v2(db,
                                 "SELECT id, qualified_name FROM nodes WHERE project = ?1"
                                 " AND label = 'Route' AND instr(qualified_name, '_pb2_grpc.') > 0",
                                 CBM_NOT_FOUND, &routes, NULL) == SQLITE_OK &&
              sqlite3_prepare_v2(
                  db,
                  "INSERT OR IGNORE INTO edges (project, source_id, target_id, type, properties)"
                  " SELECT ?1, e.source_id, ?2, 'HANDLES', '{\"via\":\"" CBM_GRPC_VIA_PATH "\"}'"
                  " FROM nodes r JOIN edges e ON e.target_id = r.id AND e.type = 'HANDLES'"
                  " WHERE r.project = ?1 AND r.qualified_name = ?3",
                  CBM_NOT_FOUND, &link, NULL) == SQLITE_OK;
    int rc = SQLITE_DONE;
    if (ok) {
        sqlite3_bind_text(routes, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
        sqlite3_bind_text(link, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    }
    while (ok && (rc = sqlite3_step(routes)) == SQLITE_ROW) {
        if (!loaded) {
            loaded = ok = cbm_grpc_protos_load(&protos, store, project);
        }
        const char *full =
            ok ? cbm_grpc_protos_find(&protos, (const char *)sqlite3_column_text(routes, 1)) : NULL;
        if (full && full[0]) {
            sqlite3_bind_int64(link, 2, sqlite3_column_int64(routes, 0));
            sqlite3_bind_text(link, 3, full, CBM_NOT_FOUND, SQLITE_TRANSIENT);
            ok = sqlite3_step(link) == SQLITE_DONE;
            sqlite3_reset(link);
        }
    }
    sqlite3_finalize(routes);
    sqlite3_finalize(link);
    cbm_grpc_protos_free(&protos);
    return ok && rc == SQLITE_DONE ? 0 : CBM_NOT_FOUND;
}

int cbm_delta_link_grpc_short_routes(cbm_store_t *store, const char *project) {
    /* The SQL twin of cbm_pipeline_link_grpc_short_routes. `one` holds the
     * short names exactly one full Route has. */
    int rc = delta_exec_project(
        store, project,
        "WITH rpc AS MATERIALIZED (SELECT source_id, target_id,"
        " json_extract(properties, '$.short') AS short FROM edges"
        " WHERE project = ?1 AND type = 'HANDLES'"
        " AND (instr(properties, '\"via\":\"proto_rpc\",\"short\":') > 0"
        " OR instr(properties, '\"via\":\"" CBM_GRPC_VIA_SERVER "\",\"short\":') > 0)),"
        " one AS MATERIALIZED (SELECT short FROM rpc GROUP BY short"
        " HAVING COUNT(DISTINCT target_id) = 1)"
        " INSERT OR IGNORE INTO edges (project, source_id, target_id, type, properties)"
        " SELECT ?1, rpc.source_id, r.id, 'HANDLES', '{\"via\":\"" CBM_GRPC_VIA_NAME "\"}'"
        " FROM one JOIN rpc ON rpc.short = one.short"
        " JOIN nodes r ON r.project = ?1 AND r.qualified_name = one.short");
    return rc < 0 ? rc : delta_link_grpc_module_routes(store, project);
}

int cbm_delta_drop_unreferenced(cbm_store_t *store, const char *project, const char *label,
                                const char *const *edge_types) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db || !edge_types) {
        return CBM_NOT_FOUND;
    }
    /* One statement: a pair of NOT EXISTS per listed type (target, source),
     * each served by an (id, type) index. */
    char sql[CBM_SZ_2K];
    int len = snprintf(sql, sizeof(sql), "DELETE FROM nodes WHERE project = ?1 AND label = ?2");
    int t = 0;
    for (; edge_types[t] && len > 0 && (size_t)len < sizeof(sql); t++) {
        len += snprintf(sql + len, sizeof(sql) - (size_t)len,
                        " AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.project = ?1"
                        " AND e.target_id = nodes.id AND e.type = ?%d)"
                        " AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.project = ?1"
                        " AND e.source_id = nodes.id AND e.type = ?%d)",
                        t + 3, t + 3);
    }
    if (t == 0 || len <= 0 || (size_t)len >= sizeof(sql)) {
        return CBM_NOT_FOUND;
    }
    return delta_delete_nodes(db, sql, project, label, edge_types, t);
}

static bool delta_room(CBMArena *a, void **items, int n, int *cap, size_t size);
static const char *delta_col(CBMArena *a, sqlite3_stmt *st, int i);

/* -- SEMANTICALLY_RELATED edges of the re-parsed files ------------------------
 *
 * The score weighs words by how often the project has them and reads the calls
 * of both functions, so only a full index can make these edges. An edge whose two
 * functions are still there and read the same rests on the same things as before:
 * it is written again after the patch. One of a changed function goes. */

/* What the pass reads of a function's own properties (pass_semantic_edges.c). */
static const char *const delta_related_keys[] = {"signature",   "return_type", "docstring",
                                                 "param_names", "param_types", "decorators",
                                                 "bt",          "sp",          "fp"};

static bool delta_reads_the_same(const char *was, const char *now) {
    yyjson_doc *a = was ? yyjson_read(was, strlen(was), 0) : NULL;
    yyjson_doc *b = now ? yyjson_read(now, strlen(now), 0) : NULL;
    bool same = a && b;
    for (size_t k = 0; same && k < sizeof(delta_related_keys) / sizeof(delta_related_keys[0]);
         k++) {
        yyjson_val *x = yyjson_obj_get(yyjson_doc_get_root(a), delta_related_keys[k]);
        yyjson_val *y = yyjson_obj_get(yyjson_doc_get_root(b), delta_related_keys[k]);
        same = x == y || (x && y && yyjson_equals(x, y));
    }
    yyjson_doc_free(a);
    yyjson_doc_free(b);
    return same;
}

int cbm_delta_related_snapshot(cbm_store_t *store, const char *project, const char *const *paths,
                               int path_count, CBMArena *a, cbm_delta_related_t **out) {
    sqlite3 *db = cbm_store_get_db(store);
    CBMHashTable *repaired = delta_path_set(paths, path_count);
    sqlite3_stmt *stmt = NULL;
    int count = 0;
    int cap = 0;
    bool ok = db && repaired &&
              sqlite3_prepare_v2(db,
                                 "SELECT s.qualified_name, t.qualified_name, e.properties,"
                                 " s.file_path, t.file_path, s.properties, t.properties"
                                 " FROM edges e JOIN nodes s ON s.id = e.source_id"
                                 " JOIN nodes t ON t.id = e.target_id"
                                 " WHERE e.project = ?1 AND e.type = 'SEMANTICALLY_RELATED'",
                                 CBM_NOT_FOUND, &stmt, NULL) == SQLITE_OK &&
              sqlite3_bind_text(stmt, DELTA_BIND_1, project, CBM_NOT_FOUND,
                                DELTA_SQLITE_TRANSIENT) == SQLITE_OK;
    int rc = SQLITE_DONE;
    while (ok && (rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char *source_file = (const char *)sqlite3_column_text(stmt, 3);
        const char *target_file = (const char *)sqlite3_column_text(stmt, 4);
        bool source_read = source_file && cbm_ht_get(repaired, source_file);
        bool target_read = target_file && cbm_ht_get(repaired, target_file);
        if (!source_read && !target_read) {
            continue; /* not purged */
        }
        ok = delta_room(a, (void **)out, count, &cap, sizeof(**out));
        if (ok) {
            cbm_delta_related_t *row = &(*out)[count++];
            row->source_qn = delta_col(a, stmt, 0);
            row->target_qn = delta_col(a, stmt, 1);
            row->props = delta_col(a, stmt, 2);
            row->source_was = source_read ? delta_col(a, stmt, 5) : NULL;
            row->target_was = target_read ? delta_col(a, stmt, 6) : NULL;
            ok = row->source_qn && row->target_qn && row->props &&
                 (!source_read || row->source_was) && (!target_read || row->target_was);
        }
    }
    sqlite3_finalize(stmt);
    cbm_ht_free(repaired);
    return ok && rc == SQLITE_DONE ? count : CBM_NOT_FOUND;
}

/* The id of the node `qn`, 0 when it is gone or no longer reads as `was` (NULL:
 * its file was not re-parsed). */
static int64_t delta_related_end(sqlite3_stmt *node, const char *project, const char *qn,
                                 const char *was) {
    sqlite3_reset(node);
    sqlite3_bind_text(node, DELTA_BIND_1, project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_text(node, DELTA_BIND_2, qn, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    if (sqlite3_step(node) != SQLITE_ROW ||
        (was && !delta_reads_the_same(was, (const char *)sqlite3_column_text(node, 1)))) {
        return 0;
    }
    return sqlite3_column_int64(node, 0);
}

int cbm_delta_related_relink(cbm_store_t *store, const char *project,
                             const cbm_delta_related_t *rows, int count) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *node = NULL;
    sqlite3_stmt *add = NULL;
    int kept = 0;
    if (count <= 0) {
        return 0;
    }
    if (!db || cbm_store_begin(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    bool ok = sqlite3_prepare_v2(db,
                                 "SELECT id, properties FROM nodes WHERE project = ?1"
                                 " AND qualified_name = ?2 AND label IN ('Function','Method')",
                                 CBM_NOT_FOUND, &node, NULL) == SQLITE_OK &&
              sqlite3_prepare_v2(db,
                                 "INSERT OR IGNORE INTO edges (project, source_id, target_id,"
                                 " type, properties) VALUES (?1, ?2, ?3, 'SEMANTICALLY_RELATED',"
                                 " ?4)",
                                 CBM_NOT_FOUND, &add, NULL) == SQLITE_OK;
    for (int i = 0; ok && i < count; i++) {
        int64_t source = delta_related_end(node, project, rows[i].source_qn, rows[i].source_was);
        int64_t target =
            source ? delta_related_end(node, project, rows[i].target_qn, rows[i].target_was) : 0;
        if (!source || !target) {
            continue;
        }
        sqlite3_reset(add);
        sqlite3_bind_text(add, DELTA_BIND_1, project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_int64(add, DELTA_BIND_2, source);
        sqlite3_bind_int64(add, DELTA_BIND_3, target);
        sqlite3_bind_text(add, DELTA_BIND_4, rows[i].props, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
        ok = sqlite3_step(add) == SQLITE_DONE;
        kept += ok;
    }
    sqlite3_finalize(node);
    sqlite3_finalize(add);
    if (!ok) {
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    return cbm_store_commit(store) == CBM_STORE_OK ? kept : CBM_NOT_FOUND;
}

/* -- DATA_FLOWS of the Routes an update touched ---------------------------
 *
 * The route pass's phase 3 pairs every caller of a Route (HTTP_CALLS,
 * ASYNC_CALLS) with every handler (HANDLES, also behind an INFRA_MAPS hop).
 * The purge dropped the flows of the re-parsed files' nodes and the snapshot
 * does not restore them (incr_edge_type_is_recomputed), so they are made
 * again here, on the patched graph, where the unchanged ends are. Only the
 * Routes a re-parsed node calls or handles take part, with those mapping onto
 * them, and only pairs with an end in a re-parsed file: every other pair's
 * flow is on disk. The work is proportional to those Routes' callers and
 * handlers, each read through an (id, type) index, not to the project. */

/* A growable id list; sorted and without repeats after delta_ids_unique. */
typedef struct {
    int64_t *items;
    int count;
    int cap;
    bool failed;
} delta_ids_t;

static void delta_ids_add(delta_ids_t *v, int64_t id) {
    if (v->failed) {
        return;
    }
    if (v->count >= v->cap) {
        int ncap = v->cap ? v->cap * 2 : 64;
        int64_t *grown =
            cbm_realloc(CBM_MEM_CLASS_OTHER, v->items, (size_t)ncap * sizeof(*v->items));
        if (!grown) {
            v->failed = true;
            return;
        }
        v->items = grown;
        v->cap = ncap;
    }
    v->items[v->count++] = id;
}

static int delta_cmp_id(const void *a, const void *b) {
    int64_t x = *(const int64_t *)a;
    int64_t y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

static void delta_ids_unique(delta_ids_t *v) {
    if (v->count == 0) {
        return;
    }
    qsort(v->items, (size_t)v->count, sizeof(*v->items), delta_cmp_id);
    int kept = 1;
    for (int i = 1; i < v->count; i++) {
        if (v->items[i] != v->items[kept - 1]) {
            v->items[kept++] = v->items[i];
        }
    }
    v->count = kept;
}

/* `v` sorted (delta_ids_unique). */
static bool delta_ids_has(const delta_ids_t *v, int64_t id) {
    return v->count > 0 &&
           bsearch(&id, v->items, (size_t)v->count, sizeof(*v->items), delta_cmp_id) != NULL;
}

/* One stored edge for the scratch buffer; `type` is a literal, `props` owned. */
typedef struct {
    int64_t source_id;
    int64_t target_id;
    const char *type;
    char *props;
} delta_flow_edge_t;

typedef struct {
    sqlite3 *db;
    const char *project;
    delta_ids_t routes;   /* the touched Routes */
    delta_ids_t callers;  /* sources of their HTTP_CALLS / ASYNC_CALLS */
    delta_ids_t handlers; /* sources of HANDLES onto them and onto their hops */
    delta_ids_t nodes;    /* every node the scratch buffer needs */
    delta_flow_edge_t *edges;
    int edge_count;
    int edge_cap;
    bool failed;
} delta_flows_t;

/* The literal for a stored edge type this step reads (NULL for any other). */
static const char *delta_flow_type(const unsigned char *type) {
    static const char *const types[] = {"HTTP_CALLS", "ASYNC_CALLS", "HANDLES", "INFRA_MAPS",
                                        "CALLS"};
    for (size_t i = 0; type && i < sizeof(types) / sizeof(types[0]); i++) {
        if (strcmp((const char *)type, types[i]) == 0) {
            return types[i];
        }
    }
    return NULL;
}

static void delta_flows_edge(delta_flows_t *df, int64_t source_id, int64_t target_id,
                             const char *type, const unsigned char *props) {
    if (df->failed || !type) {
        return;
    }
    if (df->edge_count >= df->edge_cap) {
        int ncap = df->edge_cap ? df->edge_cap * 2 : 64;
        delta_flow_edge_t *grown =
            cbm_realloc(CBM_MEM_CLASS_OTHER, df->edges, (size_t)ncap * sizeof(*df->edges));
        if (!grown) {
            df->failed = true;
            return;
        }
        df->edges = grown;
        df->edge_cap = ncap;
    }
    char *copy = props ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, (const char *)props) : NULL;
    if (props && !copy) {
        df->failed = true;
        return;
    }
    df->edges[df->edge_count++] = (delta_flow_edge_t){
        .source_id = source_id, .target_id = target_id, .type = type, .props = copy};
}

static void delta_flows_free(delta_flows_t *df) {
    for (int i = 0; i < df->edge_count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, df->edges[i].props);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, df->edges);
    cbm_free(CBM_MEM_CLASS_OTHER, df->routes.items);
    cbm_free(CBM_MEM_CLASS_OTHER, df->callers.items);
    cbm_free(CBM_MEM_CLASS_OTHER, df->handlers.items);
    cbm_free(CBM_MEM_CLASS_OTHER, df->nodes.items);
}

static bool delta_flows_prepare(delta_flows_t *df, const char *sql, sqlite3_stmt **out) {
    *out = NULL;
    return sqlite3_prepare_v2(df->db, sql, CBM_NOT_FOUND, out, NULL) == SQLITE_OK;
}

/* Bind ?1 = the project, ?2 = an id. */
static void delta_flows_bind_id(delta_flows_t *df, sqlite3_stmt *stmt, int64_t id) {
    sqlite3_reset(stmt);
    sqlite3_bind_text(stmt, DELTA_BIND_1, df->project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, DELTA_BIND_2, id);
}

/* The Routes a node of one of `files` calls or handles, then those mapping
 * onto one of them through INFRA_MAPS (their callers pair with its handlers). */
static bool delta_flows_touched(delta_flows_t *df, const cbm_file_info_t *files, int file_count) {
    sqlite3_stmt *direct = NULL;
    if (!delta_flows_prepare(df,
                             "SELECT DISTINCT e.target_id FROM nodes n"
                             " JOIN edges e ON e.source_id = n.id"
                             " AND e.type IN ('HTTP_CALLS','ASYNC_CALLS','HANDLES')"
                             " JOIN nodes r ON r.id = e.target_id AND r.label = 'Route'"
                             " WHERE n.project = ?1 AND n.file_path = ?2",
                             &direct)) {
        return false;
    }
    bool ok = true;
    for (int i = 0; i < file_count && ok; i++) {
        if (!files[i].rel_path) {
            continue;
        }
        sqlite3_reset(direct);
        sqlite3_bind_text(direct, DELTA_BIND_1, df->project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_text(direct, DELTA_BIND_2, files[i].rel_path, CBM_NOT_FOUND,
                          DELTA_SQLITE_TRANSIENT);
        int rc;
        while ((rc = sqlite3_step(direct)) == SQLITE_ROW) {
            delta_ids_add(&df->routes, sqlite3_column_int64(direct, 0));
        }
        ok = rc == SQLITE_DONE;
    }
    sqlite3_finalize(direct);
    delta_ids_unique(&df->routes);
    sqlite3_stmt *hop = NULL;
    if (!ok || df->routes.failed ||
        !delta_flows_prepare(df,
                             "SELECT source_id FROM edges WHERE project = ?1"
                             " AND target_id = ?2 AND type = 'INFRA_MAPS'",
                             &hop)) {
        return false;
    }
    int direct_count = df->routes.count;
    for (int i = 0; i < direct_count && ok; i++) {
        delta_flows_bind_id(df, hop, df->routes.items[i]);
        int rc;
        while ((rc = sqlite3_step(hop)) == SQLITE_ROW) {
            delta_ids_add(&df->routes, sqlite3_column_int64(hop, 0));
        }
        ok = rc == SQLITE_DONE;
    }
    sqlite3_finalize(hop);
    delta_ids_unique(&df->routes);
    return ok && !df->routes.failed;
}

/* Each touched Route's callers and handlers, its INFRA_MAPS hops and their
 * handlers, then the CALLS from a caller to a handler (phase 3 makes no flow
 * where the caller already calls the handler). */
static bool delta_flows_read_edges(delta_flows_t *df) {
    sqlite3_stmt *in = NULL;
    sqlite3_stmt *hops = NULL;
    sqlite3_stmt *ep = NULL;
    sqlite3_stmt *calls = NULL;
    bool ok = delta_flows_prepare(
                  df,
                  "SELECT source_id, type, properties FROM edges WHERE project = ?1"
                  " AND target_id = ?2 AND type IN ('HTTP_CALLS','ASYNC_CALLS','HANDLES')",
                  &in) &&
              delta_flows_prepare(df,
                                  "SELECT target_id, properties FROM edges WHERE project = ?1"
                                  " AND source_id = ?2 AND type = 'INFRA_MAPS'",
                                  &hops) &&
              delta_flows_prepare(df,
                                  "SELECT source_id, properties FROM edges WHERE project = ?1"
                                  " AND target_id = ?2 AND type = 'HANDLES'",
                                  &ep) &&
              delta_flows_prepare(df,
                                  "SELECT target_id FROM edges WHERE project = ?1"
                                  " AND source_id = ?2 AND type = 'CALLS'",
                                  &calls);
    for (int i = 0; ok && i < df->routes.count; i++) {
        int64_t route = df->routes.items[i];
        delta_ids_add(&df->nodes, route);
        delta_flows_bind_id(df, in, route);
        int rc;
        while ((rc = sqlite3_step(in)) == SQLITE_ROW) {
            int64_t src = sqlite3_column_int64(in, 0);
            const char *type = delta_flow_type(sqlite3_column_text(in, 1));
            delta_flows_edge(df, src, route, type, sqlite3_column_text(in, 2));
            delta_ids_add(&df->nodes, src);
            delta_ids_add(type && strcmp(type, "HANDLES") == 0 ? &df->handlers : &df->callers, src);
        }
        ok = rc == SQLITE_DONE;
        delta_flows_bind_id(df, hops, route);
        while (ok && (rc = sqlite3_step(hops)) == SQLITE_ROW) {
            int64_t endpoint = sqlite3_column_int64(hops, 0);
            delta_flows_edge(df, route, endpoint, "INFRA_MAPS", sqlite3_column_text(hops, 1));
            delta_ids_add(&df->nodes, endpoint);
            delta_flows_bind_id(df, ep, endpoint);
            int erc;
            while ((erc = sqlite3_step(ep)) == SQLITE_ROW) {
                int64_t handler = sqlite3_column_int64(ep, 0);
                delta_flows_edge(df, handler, endpoint, "HANDLES", sqlite3_column_text(ep, 1));
                delta_ids_add(&df->nodes, handler);
                delta_ids_add(&df->handlers, handler);
            }
            ok = erc == SQLITE_DONE;
        }
        ok = ok && rc == SQLITE_DONE;
    }
    delta_ids_unique(&df->callers);
    delta_ids_unique(&df->handlers);
    for (int i = 0; ok && i < df->callers.count; i++) {
        int64_t caller = df->callers.items[i];
        delta_flows_bind_id(df, calls, caller);
        int rc;
        while ((rc = sqlite3_step(calls)) == SQLITE_ROW) {
            int64_t target = sqlite3_column_int64(calls, 0);
            if (delta_ids_has(&df->handlers, target)) {
                delta_flows_edge(df, caller, target, "CALLS", NULL);
            }
        }
        ok = rc == SQLITE_DONE;
    }
    sqlite3_finalize(in);
    sqlite3_finalize(hops);
    sqlite3_finalize(ep);
    sqlite3_finalize(calls);
    delta_ids_unique(&df->nodes);
    return ok && !df->failed && !df->routes.failed && !df->callers.failed && !df->handlers.failed &&
           !df->nodes.failed;
}

/* The scratch buffer: every needed node under its database id (ascending, as
 * cbm_delta_preseed pins them), then the edges read. */
static bool delta_flows_load(delta_flows_t *df, cbm_gbuf_t *gb) {
    sqlite3_stmt *node = NULL;
    if (!delta_flows_prepare(df,
                             "SELECT label, name, qualified_name, file_path, start_line,"
                             " end_line, properties FROM nodes WHERE id = ?1",
                             &node)) {
        return false;
    }
    bool ok = true;
    for (int i = 0; ok && i < df->nodes.count; i++) {
        int64_t id = df->nodes.items[i];
        sqlite3_reset(node);
        sqlite3_bind_int64(node, DELTA_BIND_1, id);
        ok = sqlite3_step(node) == SQLITE_ROW;
        if (ok) {
            const char *fp = (const char *)sqlite3_column_text(node, 3);
            const char *props = (const char *)sqlite3_column_text(node, 6);
            cbm_gbuf_set_next_id(gb, id);
            int64_t got = cbm_gbuf_upsert_node(gb, (const char *)sqlite3_column_text(node, 0),
                                               (const char *)sqlite3_column_text(node, 1),
                                               (const char *)sqlite3_column_text(node, 2),
                                               fp ? fp : "", sqlite3_column_int(node, 4),
                                               sqlite3_column_int(node, 5), props ? props : "{}");
            ok = got == id; /* a split identity would pair the wrong rows */
        }
    }
    sqlite3_finalize(node);
    if (!ok) {
        return false;
    }
    if (df->nodes.count > 0) {
        cbm_gbuf_set_next_id(gb, df->nodes.items[df->nodes.count - 1] + 1);
    }
    for (int i = 0; ok && i < df->edge_count; i++) {
        const delta_flow_edge_t *e = &df->edges[i];
        ok = cbm_gbuf_insert_edge(gb, e->source_id, e->target_id, e->type, e->props) != 0;
    }
    return ok;
}

typedef struct {
    sqlite3_stmt *stmt;
    const char *project;
    int written;
    bool failed;
} delta_flow_write_t;

static void delta_write_flow(const cbm_gbuf_edge_t *edge, void *userdata) {
    delta_flow_write_t *w = (delta_flow_write_t *)userdata;
    if (w->failed || !edge->type ||
        (strcmp(edge->type, "DATA_FLOWS") != 0 && strcmp(edge->type, "TESTS") != 0)) {
        return;
    }
    sqlite3_reset(w->stmt);
    sqlite3_bind_text(w->stmt, DELTA_BIND_1, w->project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_int64(w->stmt, DELTA_BIND_2, edge->source_id);
    sqlite3_bind_int64(w->stmt, DELTA_BIND_3, edge->target_id);
    sqlite3_bind_text(w->stmt, DELTA_BIND_4, edge->properties_json ? edge->properties_json : "{}",
                      CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_text(w->stmt, DELTA_BIND_5, edge->type, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    if (sqlite3_step(w->stmt) != SQLITE_DONE) {
        w->failed = true;
        return;
    }
    w->written++;
}

/* The scratch buffer's flows and TESTS into the store, in one transaction. */
static int delta_flows_write(cbm_store_t *store, const char *project, const cbm_gbuf_t *gb) {
    sqlite3 *db = cbm_store_get_db(store);
    if (cbm_store_begin(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    delta_flow_write_t w = {.project = project};
    if (sqlite3_prepare_v2(db,
                           "INSERT OR IGNORE INTO edges (project, source_id, target_id, type,"
                           " properties) VALUES (?1, ?2, ?3, ?5, ?4)",
                           CBM_NOT_FOUND, &w.stmt, NULL) != SQLITE_OK) {
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    cbm_gbuf_foreach_edge(gb, delta_write_flow, &w);
    sqlite3_finalize(w.stmt);
    if (w.failed) {
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    return cbm_store_commit(store) == CBM_STORE_OK ? w.written : CBM_NOT_FOUND;
}

/* Drop the TESTS made over HTTP whose Route no production code handles any
 * more: the test itself was not re-parsed, so the purge kept them. */
static bool delta_drop_unhandled_route_tests(sqlite3 *db, const char *project) {
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db,
                           "DELETE FROM edges WHERE project = ?1 AND type = 'TESTS'"
                           " AND properties = ?2 AND NOT EXISTS (SELECT 1 FROM edges h"
                           " JOIN nodes n ON n.id = h.source_id WHERE h.target_id ="
                           " edges.target_id AND h.type = 'HANDLES' AND n.label <> 'Variable'"
                           " AND instr(n.properties, '\"is_test\":true') = 0)",
                           CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(stmt, DELTA_BIND_1, project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, DELTA_BIND_2, CBM_TESTS_OVER_HTTP_PROPS, CBM_NOT_FOUND,
                      DELTA_SQLITE_TRANSIENT);
    bool ok = sqlite3_step(stmt) == SQLITE_DONE;
    sqlite3_finalize(stmt);
    return ok;
}

int cbm_delta_data_flows(cbm_store_t *store, const char *project, const char *repo_path,
                         const cbm_file_info_t *files, int file_count) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db || !project || !delta_drop_unhandled_route_tests(db, project)) {
        return CBM_NOT_FOUND;
    }
    if (!files || file_count <= 0) {
        return 0; /* an update that only deletes: no end of a new pair */
    }
    delta_flows_t df = {.db = db, .project = project};
    int rc = CBM_NOT_FOUND;
    cbm_gbuf_t *gb = NULL;
    if (!delta_flows_touched(&df, files, file_count)) {
        goto done;
    }
    if (df.routes.count == 0) {
        rc = 0; /* no re-parsed node calls or handles a Route */
        goto done;
    }
    if (!delta_flows_read_edges(&df)) {
        goto done;
    }
    gb = cbm_gbuf_new(project, repo_path ? repo_path : "");
    if (!gb || !delta_flows_load(&df, gb)) {
        goto done;
    }
    if (cbm_pipeline_route_data_flows_scoped(gb, files, file_count) < 0) {
        goto done;
    }
    (void)cbm_pipeline_tests_over_routes(gb);
    rc = delta_flows_write(store, project, gb);
    {
        char routes_buf[CBM_SZ_32];
        char flows_buf[CBM_SZ_32];
        snprintf(routes_buf, sizeof(routes_buf), "%d", df.routes.count);
        snprintf(flows_buf, sizeof(flows_buf), "%d", rc);
        cbm_log_info("delta.data_flows", "routes", routes_buf, "flows", flows_buf);
    }
done:
    cbm_gbuf_free(gb);
    delta_flows_free(&df);
    return rc;
}

/* The first column of `sql` (?1 = the project) as arena strings in *out. */
static int delta_query_strings(cbm_store_t *store, const char *project, const char *sql,
                               CBMArena *a, const char ***out) {
    *out = NULL;
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    int n = 0;
    int cap = 0;
    const char **items = NULL;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const char *f = (const char *)sqlite3_column_text(stmt, 0);
        if (!f) {
            continue;
        }
        if (n == cap) {
            int ncap = cap ? cap * PAIR_LEN : CBM_SZ_16;
            const char **grown = cbm_arena_alloc(a, (size_t)ncap * sizeof(*grown));
            if (!grown) {
                break;
            }
            if (n) {
                memcpy((void *)grown, items, (size_t)n * sizeof(*grown));
            }
            items = grown;
            cap = ncap;
        }
        items[n++] = cbm_arena_strdup(a, f);
    }
    sqlite3_finalize(stmt);
    *out = items;
    return n;
}

int cbm_delta_build_decl_files(cbm_store_t *store, const char *project, CBMArena *a,
                               const char ***out) {
    return delta_query_strings(store, project,
                               "SELECT file_path FROM nodes WHERE project = ?1 AND label = 'File'"
                               " AND json_extract(properties, '$.declares_build') = 1",
                               a, out);
}

int cbm_delta_image_components(cbm_store_t *store, const char *project, CBMArena *a,
                               const char ***out) {
    return delta_query_strings(store, project,
                               "SELECT qualified_name FROM nodes WHERE project = ?1 AND"
                               " label = 'Image' AND json_extract(properties, '$.component')"
                               " IS NOT NULL ORDER BY qualified_name",
                               a, out);
}

/* Calls fn for each row of `sql` (?1 = project); the row count, or -1. */
static int delta_each_row(cbm_store_t *store, const char *project, const char *sql,
                          void (*fn)(sqlite3_stmt *, void *), void *ud) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *stmt = NULL;
    if (!db || sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    int n = 0;
    int rc;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        fn(stmt, ud);
        n++;
    }
    sqlite3_finalize(stmt);
    return rc == SQLITE_DONE ? n : CBM_NOT_FOUND;
}

int cbm_delta_importers(cbm_store_t *store, const char *project, const char *rel,
                        void (*fn)(void *ud, const char *path, const char *props), void *ud) {
    /* CROSS JOIN: from the target's few nodes (see cbm_store_get_dependent_files) */
    static const char sql[] =
        "SELECT s.file_path, e.properties FROM nodes t CROSS JOIN edges e ON e.target_id = t.id"
        " CROSS JOIN nodes s ON s.id = e.source_id WHERE t.project = ?1 AND e.type = 'IMPORTS'"
        " AND t.file_path IN (?2, ?3) AND (t.label = 'Folder') = (t.file_path = ?3)"
        " AND t.label IN ('File', 'Module', 'Folder') ORDER BY s.file_path";
    const char *slash = strrchr(rel, '/');
    bool index = slash && strncmp(slash + SKIP_ONE, "index.", strlen("index.")) == 0;
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *stmt = NULL;
    if (!db || sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, rel, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    /* no node has a path that ends in a slash: a file that is no index */
    sqlite3_bind_text(stmt, CBM_SZ_3, index ? rel : "/", index ? (int)(slash - rel) : 1,
                      SQLITE_TRANSIENT);
    int rc;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char *path = (const char *)sqlite3_column_text(stmt, 0);
        const char *props = (const char *)sqlite3_column_text(stmt, 1);
        if (path && props) {
            fn(ud, path, props);
        }
    }
    sqlite3_finalize(stmt);
    return rc == SQLITE_DONE ? 0 : CBM_NOT_FOUND;
}

/* Room for one more of `size` bytes in arena array *items (count n). */
static bool delta_room(CBMArena *a, void **items, int n, int *cap, size_t size) {
    if (n < *cap) {
        return true;
    }
    int ncap = *cap ? *cap * PAIR_LEN : CBM_SZ_64;
    void *grown = cbm_arena_alloc(a, (size_t)ncap * size);
    if (!grown) {
        return false;
    }
    if (n) {
        memcpy(grown, *items, (size_t)n * size);
    }
    *items = grown;
    *cap = ncap;
    return true;
}

typedef struct {
    cbm_envjoin_base_t *b;
    int cap;
    bool failed;
} delta_ej_t;

static const char *delta_col(CBMArena *a, sqlite3_stmt *st, int i) {
    const char *s = (const char *)sqlite3_column_text(st, i);
    return cbm_arena_strdup(a, s ? s : "");
}

static void delta_ej_set(sqlite3_stmt *st, void *ud) {
    delta_ej_t *e = ud;
    cbm_envjoin_base_t *b = e->b;
    if (!delta_room(&b->arena, (void **)&b->sets, b->set_count, &e->cap, sizeof(*b->sets))) {
        e->failed = true;
        return;
    }
    b->sets[b->set_count++] =
        (cbm_envjoin_set_row_t){sqlite3_column_int64(st, 0), delta_col(&b->arena, st, SKIP_ONE),
                                delta_col(&b->arena, st, PAIR_LEN)};
}

static void delta_ej_img(sqlite3_stmt *st, void *ud) {
    delta_ej_t *e = ud;
    cbm_envjoin_base_t *b = e->b;
    if (!delta_room(&b->arena, (void **)&b->imgs, b->img_count, &e->cap, sizeof(*b->imgs))) {
        e->failed = true;
        return;
    }
    b->imgs[b->img_count++] =
        (cbm_envjoin_img_row_t){sqlite3_column_int64(st, 0), sqlite3_column_int64(st, SKIP_ONE),
                                delta_col(&b->arena, st, PAIR_LEN)};
}

static void delta_ej_reader(sqlite3_stmt *st, void *ud) {
    delta_ej_t *e = ud;
    cbm_envjoin_base_t *b = e->b;
    if (!delta_room(&b->arena, (void **)&b->readers, b->reader_count, &e->cap,
                    sizeof(*b->readers))) {
        e->failed = true;
        return;
    }
    b->readers[b->reader_count++] =
        (cbm_envjoin_reader_row_t){sqlite3_column_int64(st, 0), delta_col(&b->arena, st, SKIP_ONE),
                                   delta_col(&b->arena, st, PAIR_LEN)};
}

int cbm_delta_envjoin_base(cbm_store_t *store, const char *project, cbm_envjoin_base_t *out) {
    *out = (cbm_envjoin_base_t){0};
    cbm_arena_init_lazy(&out->arena, CBM_SZ_4K);
    delta_ej_t sets = {.b = out};
    delta_ej_t imgs = {.b = out};
    delta_ej_t readers = {.b = out};
    if (delta_each_row(store, project,
                       "SELECT id, file_path, properties FROM nodes WHERE project = ?1"
                       " AND label = 'Module' AND instr(properties, '\"image_files\"') > 0"
                       " ORDER BY id",
                       delta_ej_set, &sets) < 0 ||
        delta_each_row(store, project,
                       "SELECT source_id, target_id, properties FROM edges WHERE project = ?1"
                       " AND type = 'USAGE' AND instr(properties, '\"ref\":\"image\"') > 0"
                       " ORDER BY id",
                       delta_ej_img, &imgs) < 0 ||
        delta_each_row(store, project,
                       "SELECT e.source_id, s.file_path, t.name FROM edges e"
                       " JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"
                       " WHERE e.project = ?1 AND e.type = 'CONFIGURES'"
                       " AND instr(e.properties, '\"strategy\":\"env_access\"') > 0"
                       " ORDER BY e.id",
                       delta_ej_reader, &readers) < 0 ||
        sets.failed || imgs.failed || readers.failed) {
        cbm_envjoin_base_free(out);
        return CBM_NOT_FOUND;
    }
    return 0;
}

typedef struct {
    CBMArena *arena;
    cbm_cpp_include_t *items;
    int count;
    int cap;
    bool failed;
} delta_includes_t;

static void delta_include_row(sqlite3_stmt *st, void *ud) {
    delta_includes_t *v = ud;
    const char *from = (const char *)sqlite3_column_text(st, 0);
    CBMLanguage lang = from ? cbm_language_for_filename(from) : CBM_LANG_COUNT;
    if (lang != CBM_LANG_CPP && lang != CBM_LANG_CUDA && lang != CBM_LANG_C) {
        return;
    }
    if (!delta_room(v->arena, (void **)&v->items, v->count, &v->cap, sizeof(*v->items))) {
        v->failed = true;
        return;
    }
    cbm_cpp_include_t inc = {delta_col(v->arena, st, 0), delta_col(v->arena, st, SKIP_ONE)};
    v->failed = v->failed || !inc.from || !inc.to;
    v->items[v->count++] = inc;
}

int cbm_delta_cpp_includes(cbm_store_t *store, const char *project, CBMArena *a,
                           const cbm_cpp_include_t **out, int *out_count) {
    delta_includes_t v = {.arena = a};
    int rc = delta_each_row(store, project,
                            "SELECT s.file_path, t.file_path FROM edges e"
                            " JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"
                            " WHERE e.project = ?1 AND e.type = 'IMPORTS' AND s.label = 'File'",
                            delta_include_row, &v);
    *out = v.items;
    *out_count = v.count;
    return rc < 0 || v.failed ? CBM_NOT_FOUND : 0;
}

typedef struct {
    const char *const *paths;
    int path_count;
    bool hit;
} delta_holds_t;

static void delta_holds_row(sqlite3_stmt *st, void *ud) {
    delta_holds_t *h = ud;
    const char *props = (const char *)sqlite3_column_text(st, 0);
    for (int i = 0; props && !h->hit && i < h->path_count; i++) {
        h->hit = cbm_envjoin_props_hold(props, h->paths[i]);
    }
}

int cbm_delta_image_holds_any(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count) {
    delta_holds_t h = {paths, path_count, false};
    if (path_count <= 0) {
        return 0;
    }
    if (delta_each_row(store, project,
                       "SELECT properties FROM nodes WHERE project = ?1 AND label = 'Module'"
                       " AND instr(properties, '\"image_files\"') > 0",
                       delta_holds_row, &h) < 0) {
        return CBM_NOT_FOUND;
    }
    return h.hit ? SKIP_ONE : 0;
}

void cbm_envjoin_base_free(cbm_envjoin_base_t *b) {
    if (b) {
        cbm_arena_destroy(&b->arena);
        *b = (cbm_envjoin_base_t){0};
    }
}

int cbm_delta_drop_edges_from_label(cbm_store_t *store, const char *project, const char *type,
                                    const char *label) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(db,
                           "DELETE FROM edges WHERE project = ?1 AND type = ?2 AND source_id IN"
                           " (SELECT id FROM nodes WHERE project = ?1 AND label = ?3)",
                           CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, type, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 3, label, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    int rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    return rc == SQLITE_DONE ? sqlite3_changes(db) : CBM_NOT_FOUND;
}

/* Every project node becomes a proxy. The first cut filtered by label and
 * the fail-closed patch immediately found the counterexamples (synthetic
 * Decorator nodes on django; Macro is six of the kernel's 8.5M nodes) — any
 * node the resolvers or restricted post-passes can target as an edge
 * endpoint must carry its real id in RAM, and curating that set by label is
 * guessing. The proxy load stays edge-free and property-free, which is
 * where the old full load actually spent its time. */

/* `qn` and `parent` without the project prefix. */
static const char *delta_rel(const char *project, const char *qn) {
    size_t pl = project ? strlen(project) : 0;
    if (qn && pl && strncmp(qn, project, pl) == 0 && qn[pl] == '.') {
        return qn + pl + 1;
    }
    return qn ? qn : "";
}

/* A proxy's properties carrying `parent` when owner + "." + name is not the
 * node's own (relative) QN, merged with the http client keys if any; NULL
 * when the owner adds nothing (CBM_MEM_CLASS_OTHER; the caller frees). */
static char *delta_owner_props(const char *project, const char *name, const char *qn,
                               const char *parent, const char *client_props) {
    const char *rel = delta_rel(project, qn);
    const char *prel = delta_rel(project, parent);
    size_t pl = strlen(prel);
    size_t nl = name ? strlen(name) : 0;
    if (strlen(rel) == pl + 1 + nl && strncmp(rel, prel, pl) == 0 && rel[pl] == '.' &&
        (nl == 0 || memcmp(rel + pl + 1, name, nl) == 0)) {
        return NULL;
    }
    size_t cap = 2 * strlen(parent) + (client_props ? strlen(client_props) : 0) + 32;
    char *out = (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, cap);
    if (!out) {
        return NULL;
    }
    size_t k = 0;
    k += (size_t)snprintf(out + k, cap - k, "{\"parent_class\":\"");
    for (const char *p = parent; *p && k + 3 < cap; p++) {
        if (*p == '"' || *p == '\\') {
            out[k++] = '\\';
        }
        out[k++] = *p;
    }
    out[k++] = '"';
    if (client_props && client_props[0] == '{' && client_props[1] && client_props[1] != '}') {
        snprintf(out + k, cap - k, ",%s", client_props + 1);
    } else {
        snprintf(out + k, cap - k, "}");
    }
    return out;
}

/* `props` (a JSON object) with a generated member's mark (cbm.h
 * CBM_PROP_GENERATED) added, or NULL when `generated` is NULL/empty
 * (CBM_MEM_CLASS_OTHER; the caller frees). */
static char *delta_generated_props(const char *props, const char *generated) {
    if (!generated || !generated[0]) {
        return NULL;
    }
    size_t pl = props ? strlen(props) : 0;
    bool has_members = pl > PAIR_LEN && props[0] == '{' && props[pl - SKIP_ONE] == '}';
    size_t cap = pl + PAIR_LEN * strlen(generated) + CBM_SZ_32;
    char *out = (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, cap);
    if (!out) {
        return NULL;
    }
    size_t k = 0;
    if (has_members) {
        memcpy(out, props, pl - SKIP_ONE);
        k = pl - SKIP_ONE;
        out[k++] = ',';
    } else {
        out[k++] = '{';
    }
    k += (size_t)snprintf(out + k, cap - k, "\"%s\":\"", CBM_PROP_GENERATED);
    for (const char *p = generated; *p && k + CBM_SZ_3 < cap; p++) {
        if (*p == '"' || *p == '\\') {
            out[k++] = '\\';
        }
        out[k++] = *p;
    }
    snprintf(out + k, cap - k, "\"}");
    return out;
}

/* `props` (a JSON object) with the extractor's test verdict added as
 * `"is_test":true` (CBM_MEM_CLASS_OTHER; the caller frees), NULL on allocation
 * failure. The incremental registry seed reads the verdict back
 * (cbm_node_is_test) so a re-resolved caller ranks a test definition below
 * real code exactly as the full build does; an absent key reads as false. */
static char *delta_props_with(const char *props, const char *member) {
    size_t pl = props ? strlen(props) : 0;
    bool has_members = pl > PAIR_LEN && props[0] == '{' && props[pl - SKIP_ONE] == '}';
    size_t cap = pl + strlen(member) + CBM_SZ_4;
    char *out = (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, cap);
    if (!out) {
        return NULL;
    }
    if (has_members) {
        snprintf(out, cap, "%.*s,%s}", (int)(pl - SKIP_ONE), props, member);
    } else {
        snprintf(out, cap, "{%s}", member);
    }
    return out;
}

static char *delta_test_props(const char *props) {
    return delta_props_with(props, "\"is_test\":true");
}

/* `props` with the name-strategy exclusion (cbm.h CBM_PROP_TYPED_ONLY), which
 * the registry seed reads back (cbm_node_props_typed_only) so the proxy stays
 * out of the name strategies as its definition does in a full build. Same
 * ownership as delta_test_props. */
static char *delta_typed_only_props(const char *props) {
    return delta_props_with(props, "\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE "\"");
}

/* Whether `kind` is one of the VB6 member kinds (cbm.h CBM_PROP_VB6_MEMBER). */
static bool delta_vb6_member_kind(const char *kind) {
    return kind && (strcmp(kind, CBM_VB6_MEMBER_PROPERTY) == 0 ||
                    strcmp(kind, CBM_VB6_MEMBER_PROPERTY_ARGS) == 0 ||
                    strcmp(kind, CBM_VB6_MEMBER_SCALAR) == 0);
}

/* `props` with a VB6 member's kind, which the VB6 call check reads back
 * (vb6_call_fits): a re-resolved `Left$(s, 3)` must not bind an unchanged
 * file's `Property Get Left()` that a full build refuses. Same ownership as
 * delta_test_props; the caller passes a known kind only. */
static char *delta_vb6_member_props(const char *props, const char *kind) {
    char member[CBM_SZ_64];
    snprintf(member, sizeof(member), "\"%s\":\"%s\"", CBM_PROP_VB6_MEMBER, kind);
    return delta_props_with(props, member);
}

int64_t cbm_delta_preseed(cbm_store_t *store, const char *project, cbm_gbuf_t *gbuf) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return -1;
    }
    int64_t max_id = 0;
    {
        sqlite3_stmt *stmt = NULL;
        /* Global MAX, not project-scoped: node ids are one keyspace for the
         * whole database, and the watermark must clear every row in it. */
        if (sqlite3_prepare_v2(db, "SELECT COALESCE(MAX(id), 0) FROM nodes", CBM_NOT_FOUND, &stmt,
                               NULL) != SQLITE_OK) {
            return -1;
        }
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            max_id = sqlite3_column_int64(stmt, 0);
        }
        sqlite3_finalize(stmt);
    }

    /* Proxy only what resolution can reach by NAME or QN: the registry
     * symbols (cbm_label_is_type_like + Function/Method/Variable/Field, the
     * exact set incr_label_is_registry_symbol admits) plus the structural
     * nodes edges attach to. Everything else -- overwhelmingly Macro, six of
     * the kernel's 8.5M nodes -- is never a lookup target, and a proxy for it
     * would be pure load cost.
     *
     * Safety net for the labels this list does not anticipate: a resolver
     * that upserts an unproxied QN now produces a fresh node that the patch
     * maps back onto its existing row by qualified name, rather than the
     * UNIQUE violation the pre-remap patch would have raised. A resolver that
     * only LOOKS UP still needs its target resident, which is why the list
     * mirrors the registry's own membership rule instead of guessing. */
    /* Preserve the resolver-visible HTTP and Swift signature properties on
     * proxies: an axios instance binding's client + baseURL (#1916).
     * A caller re-resolved alone must
     * compose `api.get('/p')` against its unchanged wrapper exactly as a full
     * build does. Only the two keys, only on the rare Module/Variable rows
     * that carry them; Swift callables retain defaults and parameter counts.
     * Proxies are never written back (cbm_delta_patch skips id <= max_db_id).
     *
     * The other: a node's parent_class where it changes the name the node
     * goes by -- a Go method's QN has no receiver, a class-body variable's QN
     * no class. A document naming `Order.Reset` binds such a node through
     * its owner (doc_links_pdf.c), so a re-resolved document needs it too.
     * Only where owner + name differs from the QN (delta_owner_props).
     *
     * And a generated member's mark (a Java record's implicit accessor, a
     * Method node): the registry seed reads it to register the member by
     * qualified name only, as the full build does (cbm_node_props_generated);
     * without it the proxy came back into the short-name index.
     *
     * And the extractor's test verdict: the registry seed reads it back
     * (cbm_node_is_test) to rank a test definition below real code, as the
     * full build does with CBMDefinition.is_test; without it every proxy
     * scored as production and a re-resolved caller could bind a test helper
     * the full build ranks last.
     *
     * And the VB.NET receiver evidence (review #3402): a Field/Variable's
     * return_type and vb_module mark and an <Extension()> method's
     * extension + extension_recv — the one-time vb_member_types /
     * vb_extensions / vb_module_globals indexes
     * (cbm_registry_build_vb_base_closures) read exactly these from the
     * seeded proxies, so a re-resolved VB chain, module-global or extension
     * call binds on the delta route as in a full build. The extension
     * branch keys on
     * extension_recv: the bare "extension" key is also every File node's
     * file extension. return_type is scoped to .vb rows, so the proxies of
     * other languages stay byte-identical to before.
     *
     * And a VB6 member's kind (CBM_PROP_VB6_MEMBER, #2564): the VB6 call
     * check (vb6_call_fits) reads it to refuse `Left$(s, 3)` an unchanged
     * file's `Property Get Left()`, as a full build does; only VB6 rows carry
     * the key, so no other proxy changes.
     *
     * And the proto service of a generated Go client (CBM_PROP_GRPC_SERVICE):
     * a re-resolved call keys its Route by it (emit_grpc_edge). And the ones a
     * Go struct or a Python class serves (CBM_PROP_GRPC_SERVES): a re-parsed
     * file's methods get their HANDLES by it (create_grpc_handles).
     *
     * And the URLs of a JS/TS constant (CBM_PROP_URL_CONSTANTS, #1147): a
     * re-resolved caller that imports it takes its URL from them.
     *
     * And the type of a Go field that may hold an HTTP handler: a re-resolved
     * route finds its handler by it (go_handler_field).
     *
     * And the mark of an object member that no lookup by name finds
     * (CBM_PROP_SHARED_MEMBER), which the registry seed reads back.
     *
     * And the type of a C++ field: `grid(i)` in a re-resolved file reads an array
     * member and calls a function pointer (cbm_cpp_field_node_callable). */
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(
            db,
            "SELECT id, label, name, qualified_name, file_path,"
            " CASE WHEN label IN ('Module','Variable')"
            " AND instr(properties, '\"http_client\"') > 0"
            " THEN json_object('http_client', json_extract(properties, '$.http_client'),"
            " 'http_base_url', json_extract(properties, '$.http_base_url'))"
            " WHEN label = 'Variable'"
            " AND instr(properties, '\"" CBM_PROP_URL_CONSTANTS "\"') > 0"
            " THEN json_object('" CBM_PROP_URL_CONSTANTS "',"
            " json_extract(properties, '$." CBM_PROP_URL_CONSTANTS "'))"
            " WHEN instr(properties, '\"param_default_mask\"') > 0"
            " THEN json_object('param_default_mask', json_extract(properties, "
            "'$.param_default_mask'),"
            " 'selector_param_count', json_extract(properties, '$.selector_param_count'),"
            " 'call_selector', json_extract(properties, '$.call_selector'),"
            " 'return_type', json_extract(properties, '$.return_type'))"
            " WHEN instr(properties, '\"swift_type_path\"') > 0"
            " OR instr(properties, '\"swift_extension\"') > 0"
            " THEN json_object('base_classes', json_extract(properties, '$.base_classes'),"
            " 'swift_type_path', json_extract(properties, '$.swift_type_path'),"
            " 'swift_extension', json_extract(properties, '$.swift_extension'),"
            " 'swift_imports', json_extract(properties, '$.swift_imports'))"
            " WHEN instr(properties, '\"extension_recv\"') > 0"
            " THEN json_object('extension', json_extract(properties, '$.extension'),"
            " 'extension_recv', json_extract(properties, '$.extension_recv'))"
            " WHEN instr(properties, '\"" CBM_PROP_GRPC_SERVICE "\"') > 0"
            " THEN json_object('" CBM_PROP_GRPC_SERVICE "',"
            " json_extract(properties, '$." CBM_PROP_GRPC_SERVICE "'),"
            " 'base_classes', json_extract(properties, '$.base_classes'))"
            " WHEN instr(properties, '\"" CBM_PROP_GRPC_SERVES "\"') > 0"
            " THEN json_object('" CBM_PROP_GRPC_SERVES "',"
            " json_extract(properties, '$." CBM_PROP_GRPC_SERVES "'))"
            " WHEN instr(properties, '\"base_classes\"') > 0"
            " THEN json_object('base_classes', json_extract(properties, '$.base_classes'))"
            " WHEN label IN ('Field','Variable','Property') AND file_path LIKE '%.vb'"
            " AND instr(properties, '\"return_type\"') > 0"
            " THEN json_object('return_type', json_extract(properties, '$.return_type'),"
            " 'vb_module', json_extract(properties, '$.vb_module'))"
            " WHEN label = 'Field' AND file_path LIKE '%.go'"
            " AND (instr(properties, '\"return_type\":\"http.Handler') > 0"
            " OR instr(properties, 'http.ResponseWriter') > 0)"
            " THEN json_object('return_type', json_extract(properties, '$.return_type'))"
            " WHEN label = 'Field' AND (file_path LIKE '%.h' OR file_path LIKE '%.hh'"
            " OR file_path LIKE '%.h__' OR file_path LIKE '%.cc' OR file_path LIKE '%.c__'"
            " OR file_path LIKE '%.cppm' OR file_path LIKE '%.ccm' OR file_path LIKE '%.i__'"
            " OR file_path LIKE '%.cu' OR file_path LIKE '%.cuh')"
            " AND instr(properties, '\"return_type\"') > 0"
            " THEN json_object('return_type', json_extract(properties, '$.return_type')) END,"
            " start_line, end_line,"
            " CASE WHEN label IN ('Method','Variable')"
            " AND instr(properties, '\"parent_class\"') > 0"
            " THEN json_extract(properties, '$.parent_class') END,"
            " CASE WHEN label = 'Method'"
            " AND instr(properties, '\"" CBM_PROP_GENERATED "\"') > 0"
            " THEN json_extract(properties, '$." CBM_PROP_GENERATED "') END,"
            " instr(properties, '\"is_test\":true') > 0,"
            " instr(properties, '\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE "\"') > 0,"
            " CASE WHEN instr(properties, '\"" CBM_PROP_VB6_MEMBER "\"') > 0"
            " THEN json_extract(properties, '$." CBM_PROP_VB6_MEMBER "') END,"
            " CASE WHEN instr(properties, '\"" CBM_PROP_PARSE_UNCERTAIN "\"') > 0"
            " THEN CASE WHEN instr(properties, '\"" CBM_PROP_BASES_UNREAD "\"') > 0"
            " THEN '\"" CBM_PROP_PARSE_UNCERTAIN "\":\"true\",\"" CBM_PROP_BASES_UNREAD
            "\":\"true\"'"
            " ELSE '\"" CBM_PROP_PARSE_UNCERTAIN "\":\"true\"' END"
            " WHEN instr(properties, '\"" CBM_PROP_BASES_UNREAD "\"') > 0"
            " THEN '\"" CBM_PROP_BASES_UNREAD "\":\"true\"'"
            " WHEN label = 'Function'"
            " AND instr(properties, '\"" CBM_PROP_SHARED_MEMBER "\":') > 0"
            " THEN '\"" CBM_PROP_SHARED_MEMBER "\":\"true\"' END"
            " FROM nodes"
            " WHERE project = ?1 AND label NOT IN"
            " ('Macro','Comment','Section','Branch','Commit','Tag')"
            " ORDER BY id",
            CBM_NOT_FOUND, &stmt, NULL) != SQLITE_OK) {
        return -1;
    }
    sqlite3_bind_text(stmt, 1, project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    int step_rc;
    int64_t seeded = 0;
    while ((step_rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        int64_t id = sqlite3_column_int64(stmt, 0);
        const char *label = (const char *)sqlite3_column_text(stmt, 1);
        const char *name = (const char *)sqlite3_column_text(stmt, 2);
        const char *qn = (const char *)sqlite3_column_text(stmt, 3);
        const char *fp = (const char *)sqlite3_column_text(stmt, 4);
        const char *client_props = (const char *)sqlite3_column_text(stmt, 5);
        /* Lines too: a document reference that names a line range binds the
         * definition holding it (doc_links_md.c), in a re-resolved document as
         * in a full build. */
        int start_line = sqlite3_column_int(stmt, 6);
        int end_line = sqlite3_column_int(stmt, 7);
        const char *parent = (const char *)sqlite3_column_text(stmt, 8);
        const char *generated = (const char *)sqlite3_column_text(stmt, 9);
        bool is_test = sqlite3_column_int(stmt, 10) != 0;
        bool typed_only = sqlite3_column_int(stmt, 11) != 0;
        const char *vb6_kind = (const char *)sqlite3_column_text(stmt, 12);
        bool vb6_member = delta_vb6_member_kind(vb6_kind);
        /* What the bare-call rule for C++ takes for unclear: a definition the
         * parser may have misread, a class whose bases it could not read. Or a
         * JS/TS object member's mark. */
        const char *more_marks = (const char *)sqlite3_column_text(stmt, 13);
        char *owner_props =
            parent ? delta_owner_props(project, name, qn, parent, client_props) : NULL;
        const char *props = owner_props ? owner_props : (client_props ? client_props : "{}");
        char *generated_props = delta_generated_props(props, generated);
        const char *marked_props = generated_props ? generated_props : props;
        char *typed_props = typed_only ? delta_typed_only_props(marked_props) : NULL;
        const char *seed_props = typed_props ? typed_props : marked_props;
        char *test_props = is_test ? delta_test_props(seed_props) : NULL;
        const char *verdict_props = test_props ? test_props : seed_props;
        char *vb6_props = vb6_member ? delta_vb6_member_props(verdict_props, vb6_kind) : NULL;
        char *marked =
            more_marks ? delta_props_with(vb6_props ? vb6_props : verdict_props, more_marks) : NULL;
        if ((is_test && !test_props) || (typed_only && !typed_props) ||
            (vb6_member && !vb6_props) || (more_marks && !marked)) {
            /* A proxy without its verdict would rank as production code, one
             * without its exclusion would join the name strategies, a VB6
             * member without its kind would take any call; the run cannot be
             * trusted, as with an id mismatch below. */
            cbm_free(CBM_MEM_CLASS_OTHER, marked);
            cbm_free(CBM_MEM_CLASS_OTHER, vb6_props);
            cbm_free(CBM_MEM_CLASS_OTHER, test_props);
            cbm_free(CBM_MEM_CLASS_OTHER, typed_props);
            cbm_free(CBM_MEM_CLASS_OTHER, generated_props);
            cbm_free(CBM_MEM_CLASS_OTHER, owner_props);
            sqlite3_finalize(stmt);
            cbm_log_error("delta.preseed_verdict_alloc_failed", "qn", qn ? qn : "");
            return -1;
        }
        /* Pin the gbuf id to the database id: proxies ARE their rows. */
        cbm_gbuf_set_next_id(gbuf, id);
        int64_t got =
            cbm_gbuf_upsert_node(gbuf, label, name, qn, fp ? fp : "", start_line, end_line,
                                 marked ? marked : (vb6_props ? vb6_props : verdict_props));
        cbm_free(CBM_MEM_CLASS_OTHER, marked);
        cbm_free(CBM_MEM_CLASS_OTHER, vb6_props);
        cbm_free(CBM_MEM_CLASS_OTHER, test_props);
        cbm_free(CBM_MEM_CLASS_OTHER, typed_props);
        cbm_free(CBM_MEM_CLASS_OTHER, generated_props);
        cbm_free(CBM_MEM_CLASS_OTHER, owner_props);
        if (got != id) {
            /* A QN collision inside the preseed set would silently split
             * identity between RAM and disk; the run cannot be trusted. */
            sqlite3_finalize(stmt);
            cbm_log_error("delta.preseed_id_mismatch", "qn", qn ? qn : "");
            return -1;
        }
        seeded++;
    }
    sqlite3_finalize(stmt);
    if (step_rc != SQLITE_DONE) {
        return -1;
    }
    cbm_gbuf_set_next_id(gbuf, max_id + 1);
    char seeded_buf[32];
    snprintf(seeded_buf, sizeof(seeded_buf), "%lld", (long long)seeded);
    cbm_log_info("delta.preseed", "proxies", seeded_buf);
    return max_id;
}

void cbm_delta_standin_src_free(cbm_delta_standin_src_t *src) {
    cbm_ht_free(src->snap_first);
    cbm_free(CBM_MEM_CLASS_OTHER, src->snap_next);
    *src = (cbm_delta_standin_src_t){0};
}

bool cbm_delta_standin_src_init(cbm_delta_standin_src_t *src, cbm_store_t *store,
                                const char *project, const cbm_delta_saved_edge_t *snapshot,
                                int snapshot_count) {
    *src = (cbm_delta_standin_src_t){.store = store, .project = project, .snapshot = snapshot};
    if (snapshot_count <= 0) {
        return true;
    }
    src->snap_first = cbm_ht_create(CBM_SZ_64);
    src->snap_next = cbm_calloc(CBM_MEM_CLASS_OTHER, (size_t)snapshot_count * sizeof(int));
    if (!src->snap_first || !src->snap_next) {
        return false;
    }
    for (int i = snapshot_count - 1; i >= 0; i--) { /* each source's rows in their order */
        const cbm_delta_saved_edge_t *e = &snapshot[i];
        if (e->source_qn && e->target_qn && e->type) {
            src->snap_next[i] = (int)(intptr_t)cbm_ht_set(src->snap_first, e->source_qn,
                                                          (void *)(intptr_t)(i + SKIP_ONE));
        }
    }
    return true;
}

/* The stored edges of `types` out of n nodes, n within one statement's binds. */
static int standins_from_store(const cbm_delta_standin_src_t *src, cbm_gbuf_t *gbuf,
                               const char *const *types, const int64_t *node_ids, int n) {
    int kinds = 0;
    while (types[kinds]) {
        kinds++;
    }
    char type_ph[2 * DELTA_IN_CHUNK + 1];
    char id_ph[2 * DELTA_IN_CHUNK + 1];
    if (kinds == 0 || kinds > DELTA_IN_CHUNK || n > DELTA_IN_CHUNK) {
        return CBM_NOT_FOUND;
    }
    delta_placeholders(type_ph, kinds);
    delta_placeholders(id_ph, n);
    char sql[CBM_SZ_1K];
    snprintf(sql, sizeof(sql),
             "SELECT source_id, target_id, type, properties FROM edges"
             " WHERE project = ? AND type IN (%s) AND source_id IN (%s)",
             type_ph, id_ph);
    sqlite3_stmt *stmt = NULL;
    if (sqlite3_prepare_v2(cbm_store_get_db(src->store), sql, CBM_NOT_FOUND, &stmt, NULL) !=
        SQLITE_OK) {
        return CBM_NOT_FOUND;
    }
    int bind = DELTA_BIND_1;
    sqlite3_bind_text(stmt, bind++, src->project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    for (int t = 0; t < kinds; t++) {
        sqlite3_bind_text(stmt, bind++, types[t], CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    }
    for (int i = 0; i < n; i++) {
        sqlite3_bind_int64(stmt, bind++, node_ids[i]);
    }
    int loaded = 0;
    int step_rc;
    while ((step_rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        int64_t from = sqlite3_column_int64(stmt, 0);
        int64_t to = sqlite3_column_int64(stmt, 1);
        const char *type = (const char *)sqlite3_column_text(stmt, 2);
        const char *props = (const char *)sqlite3_column_text(stmt, 3);
        /* Both ends must stand in: the purge took every edge of the files
         * this repair re-creates, so what is left joins kept nodes. */
        if (type && cbm_gbuf_find_by_id(gbuf, from) && cbm_gbuf_find_by_id(gbuf, to) &&
            cbm_gbuf_insert_standin_edge(gbuf, from, to, type, props) > 0) {
            loaded++;
        }
    }
    sqlite3_finalize(stmt);
    return step_rc == SQLITE_DONE ? loaded : CBM_NOT_FOUND;
}

/* The snapshot's edges of `types` out of node `id`. */
static int standins_from_snapshot(const cbm_delta_standin_src_t *src, cbm_gbuf_t *gbuf,
                                  const char *const *types, int64_t id) {
    const cbm_gbuf_node_t *from = src->snap_first ? cbm_gbuf_find_by_id(gbuf, id) : NULL;
    int row = from && from->qualified_name
                  ? (int)(intptr_t)cbm_ht_get(src->snap_first, from->qualified_name)
                  : 0;
    int loaded = 0;
    for (; row > 0; row = src->snap_next[row - SKIP_ONE]) {
        const cbm_delta_saved_edge_t *e = &src->snapshot[row - SKIP_ONE];
        int t = 0;
        while (types[t] && strcmp(types[t], e->type) != 0) {
            t++;
        }
        const cbm_gbuf_node_t *to = types[t] ? cbm_gbuf_find_by_qn(gbuf, e->target_qn) : NULL;
        if (to && cbm_gbuf_insert_standin_edge(gbuf, from->id, to->id, e->type, e->props) > 0) {
            loaded++;
        }
    }
    return loaded;
}

int cbm_delta_load_standin_edges(const void *ud, cbm_gbuf_t *gbuf, const char *const *types,
                                 const int64_t *node_ids, int count) {
    const cbm_delta_standin_src_t *src = ud;
    if (!src || !gbuf || !types || (count > 0 && !node_ids)) {
        return CBM_NOT_FOUND;
    }
#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
    if (g_delta_test_fail_standin_load) {
        g_delta_test_fail_standin_load = false;
        return CBM_NOT_FOUND;
    }
#endif
    int loaded = 0;
    int chunk = delta_in_chunk();
    for (int off = 0; src->store && off < count; off += chunk) {
        int n = standins_from_store(src, gbuf, types, node_ids + off,
                                    count - off < chunk ? count - off : chunk);
        if (n < 0) {
            return CBM_NOT_FOUND;
        }
        loaded += n;
    }
    for (int i = 0; i < count; i++) {
        loaded += standins_from_snapshot(src, gbuf, types, node_ids[i]);
    }
    return loaded;
}

/* Patch visitor state: inserts everything above the id watermark. */
typedef struct {
    sqlite3 *db;
    const char *project;
    int64_t max_db_id;
    const cbm_gbuf_t *gbuf;
    sqlite3_stmt *node_stmt;
    sqlite3_stmt *edge_stmt;
    sqlite3_stmt *qn_lookup;
    /* gbuf id -> real database id for any fresh node whose qualified
     * name turns out to already exist on disk: a resolver referenced
     * a symbol the narrowed proxy set did not pre-load, so it upserted
     * a stand-in. Mapping it back keeps the existing row authoritative
     * and every edge endpoint database-valid. Appended in ascending
     * gbuf-id order (nodes are visited that way), so lookups binary
     * search -- CBMHashTable stores key POINTERS without copying,
     * which a stack-formatted integer key cannot satisfy. */
    struct {
        int64_t from;
        int64_t to;
    } *remap;
    int remap_count;
    int remap_cap;
    bool failed;
    int64_t nodes;
    int64_t edges;
    int64_t remapped;
} delta_patch_ctx_t;

static void delta_remap_put(delta_patch_ctx_t *ctx, int64_t from, int64_t to) {
    if (ctx->remap_count >= ctx->remap_cap) {
        int ncap = ctx->remap_cap ? ctx->remap_cap * 2 : 256;
        void *grown = realloc(ctx->remap, (size_t)ncap * sizeof(*ctx->remap));
        if (!grown) {
            ctx->failed = true;
            return;
        }
        ctx->remap = grown;
        ctx->remap_cap = ncap;
    }
    ctx->remap[ctx->remap_count].from = from;
    ctx->remap[ctx->remap_count].to = to;
    ctx->remap_count++;
}

static int64_t delta_remap_get(const delta_patch_ctx_t *ctx, int64_t id) {
    if (id <= ctx->max_db_id || ctx->remap_count == 0) {
        return id;
    }
    int lo = 0;
    int hi = ctx->remap_count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        if (ctx->remap[mid].from == id) {
            return ctx->remap[mid].to;
        }
        if (ctx->remap[mid].from < id) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return id;
}

static void delta_patch_node(const cbm_gbuf_node_t *node, void *userdata) {
    delta_patch_ctx_t *ctx = (delta_patch_ctx_t *)userdata;
    if (ctx->failed || node->id <= ctx->max_db_id) {
        return;
    }
    if (node->qualified_name) {
        sqlite3_reset(ctx->qn_lookup);
        sqlite3_bind_text(ctx->qn_lookup, 1, ctx->project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
        sqlite3_bind_text(ctx->qn_lookup, 2, node->qualified_name, CBM_NOT_FOUND, SQLITE_TRANSIENT);
        if (sqlite3_step(ctx->qn_lookup) == SQLITE_ROW) {
            /* Already on disk: an unchanged file's symbol. A node from a
             * CHANGED file cannot appear here -- the purge removed it --
             * so repaired files still receive fresh rows. */
            delta_remap_put(ctx, node->id, sqlite3_column_int64(ctx->qn_lookup, 0));
            ctx->remapped++;
            return;
        }
    }
    sqlite3_reset(ctx->node_stmt);
    sqlite3_bind_int64(ctx->node_stmt, 1, node->id);
    sqlite3_bind_text(ctx->node_stmt, 2, ctx->project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(ctx->node_stmt, 3, node->label, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(ctx->node_stmt, 4, node->name, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(ctx->node_stmt, 5, node->qualified_name, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(ctx->node_stmt, 6, node->file_path ? node->file_path : "", CBM_NOT_FOUND,
                      SQLITE_TRANSIENT);
    sqlite3_bind_int(ctx->node_stmt, 7, node->start_line);
    sqlite3_bind_int(ctx->node_stmt, 8, node->end_line);
    sqlite3_bind_text(ctx->node_stmt, 9, node->properties_json ? node->properties_json : "{}",
                      CBM_NOT_FOUND, SQLITE_TRANSIENT);
    if (sqlite3_step(ctx->node_stmt) != SQLITE_DONE) {
        ctx->failed = true;
        char id_buf[32];
        snprintf(id_buf, sizeof(id_buf), "%lld", (long long)node->id);
        cbm_log_error("delta.patch_node_failed", "qn",
                      node->qualified_name ? node->qualified_name : "", "err",
                      sqlite3_errmsg(ctx->db));
        cbm_log_error("delta.patch_node_id", "id", id_buf);
        sqlite3_stmt *who = NULL;
        if (sqlite3_prepare_v2(ctx->db, "SELECT label, qualified_name FROM nodes WHERE id = ?1",
                               CBM_NOT_FOUND, &who, NULL) == SQLITE_OK) {
            sqlite3_bind_int64(who, 1, node->id);
            if (sqlite3_step(who) == SQLITE_ROW) {
                cbm_log_error("delta.patch_id_owner", "label",
                              (const char *)sqlite3_column_text(who, 0), "qn",
                              (const char *)sqlite3_column_text(who, 1));
            }
            sqlite3_finalize(who);
        }
        return;
    }
    ctx->nodes++;
}

/* An edge of a class recomputed wholesale on every run (an Image's build
 * edges, the env join's edges), or the HANDLES of a registration: the staging
 * graph dropped its old set, so it is written even between pre-existing nodes. */
static bool delta_edge_recomputed(const delta_patch_ctx_t *ctx, const cbm_gbuf_edge_t *edge) {
    static const char registered[] = "{\"handler\":";
    if (strcmp(edge->type, "HANDLES") == 0) {
        return edge->properties_json &&
               strncmp(edge->properties_json, registered, sizeof(registered) - SKIP_ONE) == 0;
    }
    const char *want = strcmp(edge->type, CBM_BUILD_EDGE_TYPE) == 0     ? CBM_BUILD_EDGE_SOURCE
                       : strcmp(edge->type, CBM_ENVJOIN_EDGE_TYPE) == 0 ? CBM_ENVJOIN_EDGE_SOURCE
                                                                        : NULL;
    if (!ctx->gbuf || !want) {
        return false;
    }
    const cbm_gbuf_node_t *src = cbm_gbuf_find_by_id(ctx->gbuf, edge->source_id);
    return src && src->label && strcmp(src->label, want) == 0;
}

static void delta_patch_edge(const cbm_gbuf_edge_t *edge, void *userdata) {
    delta_patch_ctx_t *ctx = (delta_patch_ctx_t *)userdata;
    if (ctx->failed || cbm_gbuf_edge_is_standin(ctx->gbuf, edge)) {
        return; /* a stand-in is a stored edge read back, never a new one */
    }
    int64_t src = delta_remap_get(ctx, edge->source_id);
    int64_t tgt = delta_remap_get(ctx, edge->target_id);
    if (src <= ctx->max_db_id && tgt <= ctx->max_db_id && src == edge->source_id &&
        tgt == edge->target_id && !delta_edge_recomputed(ctx, edge)) {
        return; /* both endpoints pre-existed unremapped: already recorded */
    }
    sqlite3_reset(ctx->edge_stmt);
    sqlite3_bind_text(ctx->edge_stmt, 1, ctx->project, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_int64(ctx->edge_stmt, 2, src);
    sqlite3_bind_int64(ctx->edge_stmt, 3, tgt);
    sqlite3_bind_text(ctx->edge_stmt, 4, edge->type, CBM_NOT_FOUND, SQLITE_TRANSIENT);
    sqlite3_bind_text(ctx->edge_stmt, 5, edge->properties_json ? edge->properties_json : "{}",
                      CBM_NOT_FOUND, SQLITE_TRANSIENT);
    if (sqlite3_step(ctx->edge_stmt) != SQLITE_DONE) {
        ctx->failed = true;
        cbm_log_error("delta.patch_edge_failed", "type", edge->type ? edge->type : "");
        return;
    }
    ctx->edges++;
}

/* Re-link the snapshotted inbound edges by qualified name. A target whose QN
 * no longer exists simply matches no row — full-reindex semantics for deleted
 * symbols, dedup by the UNIQUE edge constraint. Returns false on failure.
 *
 * Extracted from cbm_delta_patch to keep that function inside the
 * cognitive-complexity budget; behaviour is unchanged. */
#define DELTA_JOINED(source, target)                                                         \
    "EXISTS (SELECT 1 FROM edges j WHERE j.source_id = " source " AND j.target_id = " target \
    " AND j.type NOT GLOB 'CROSS_*')"
#define DELTA_RELINK_SQL                                                            \
    "INSERT OR IGNORE INTO edges (project, source_id, target_id, type, properties)" \
    " SELECT ?1, s.id, t.id, ?2, ?3 FROM nodes s, nodes t"                          \
    " WHERE s.project = ?1 AND s.qualified_name = ?4"                               \
    " AND t.project = ?1 AND t.qualified_name = ?5"
static bool delta_relink_saved(sqlite3 *db, const char *sql, const char *project,
                               const cbm_delta_saved_edge_t *snapshot, int snapshot_count) {
    sqlite3_stmt *relink = NULL;
    bool ok = sqlite3_prepare_v2(db, sql, CBM_NOT_FOUND, &relink, NULL) == SQLITE_OK;
    for (int i = 0; i < snapshot_count && ok; i++) {
        sqlite3_reset(relink);
        sqlite3_bind_text(relink, DELTA_BIND_1, project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_text(relink, DELTA_BIND_2, snapshot[i].type, CBM_NOT_FOUND,
                          DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_text(relink, DELTA_BIND_3, snapshot[i].props, CBM_NOT_FOUND,
                          DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_text(relink, DELTA_BIND_4, snapshot[i].source_qn, CBM_NOT_FOUND,
                          DELTA_SQLITE_TRANSIENT);
        sqlite3_bind_text(relink, DELTA_BIND_5, snapshot[i].target_qn, CBM_NOT_FOUND,
                          DELTA_SQLITE_TRANSIENT);
        ok = sqlite3_step(relink) == SQLITE_DONE;
    }
    sqlite3_finalize(relink);
    return ok;
}

/* ── The handlers of registered Routes ───────────────────────────
 * The HANDLES edge of a route registration belongs to the file that registers
 * the Route, often the file of neither end: purging that file leaves the edge,
 * and purging the handler's file drops it though the registration stands. The
 * registration's CALLS edge onto the Route names its handlers
 * (cbm_pipeline_emit_route_registration), so it tells whose the edge is.
 *
 * A CROSS_* edge out of a parsed file's node goes with the node too, and only
 * a cross-repo run makes it. It adds to another edge between the same two (the
 * HANDLES of a Route that another project calls, the HTTP_CALLS of a caller),
 * so it holds as long as that one is there. */

#define DELTA_IS_REGISTRATION \
    "(e.type = 'CALLS' AND instr(e.properties, '" CBM_ROUTE_REGISTRATION_PROP "') > 0)"
#define DELTA_OUT_OF_PATH                                                                       \
    " FROM nodes n CROSS JOIN edges e ON e.source_id = n.id JOIN nodes t ON t.id = e.target_id" \
    " WHERE n.project = ?1 AND n.file_path = ?2 AND "

typedef struct {
    delta_flows_t q;      /* the store; `routes` are the Routes to look at */
    CBMHashTable *parsed; /* the files parsed again or deleted */
    CBMArena names;
    sqlite3_stmt *registrars;
    sqlite3_stmt *handlers;
    delta_ids_t dropped; /* edges */
    delta_snapshot_t gone;
    delta_snapshot_t again;
    delta_snapshot_t cross;
} delta_handlers_t;

/* Bind ?1 = the project, ?2 and ?3 = the texts. */
static void delta_bind_texts(delta_flows_t *q, sqlite3_stmt *stmt, const char *a, const char *b) {
    sqlite3_reset(stmt);
    sqlite3_bind_text(stmt, DELTA_BIND_1, q->project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, DELTA_BIND_2, a, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, DELTA_BIND_3, b, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
}

/* Run `sql` for every path (?2): each row's first column is a Route for
 * q->routes, or the row is an edge for `edges`. */
static bool delta_each_path(delta_flows_t *q, const char *sql, const char *const *paths,
                            int path_count, delta_snapshot_t *edges) {
    sqlite3_stmt *stmt = NULL;
    bool ok = delta_flows_prepare(q, sql, &stmt);
    for (int i = 0; i < path_count && ok; i++) {
        delta_bind_texts(q, stmt, paths[i], NULL);
        int rc;
        while (ok && (rc = sqlite3_step(stmt)) != SQLITE_DONE) {
            ok = rc == SQLITE_ROW && (!edges || delta_snapshot_add(edges, stmt) == 0);
            if (ok && !edges) {
                delta_ids_add(&q->routes, sqlite3_column_int64(stmt, 0));
            }
        }
    }
    sqlite3_finalize(stmt);
    delta_ids_unique(&q->routes);
    return ok && !q->routes.failed;
}

static const char *delta_text(sqlite3_stmt *stmt, int col) {
    return (const char *)sqlite3_column_text(stmt, col);
}

/* The handlers that the registrations of one Route name, each with a value when
 * a kept file does. */
static bool delta_route_registrars(delta_handlers_t *h, int64_t route, CBMHashTable *named) {
    int rc;
    delta_flows_bind_id(&h->q, h->registrars, route);
    while ((rc = sqlite3_step(h->registrars)) == SQLITE_ROW) {
        const char *file = delta_col(&h->names, h->registrars, 0);
        const char *handler = delta_col(&h->names, h->registrars, SKIP_ONE);
        if (!file || !handler) {
            return false;
        }
        if (!cbm_ht_get(named, handler)) {
            cbm_ht_set(named, handler, cbm_ht_has(h->parsed, file) ? NULL : h);
        }
    }
    return rc == SQLITE_DONE;
}

/* The HANDLES edges of one Route: a kept handler loses the one that only
 * parsed files register, for the run makes it again if it stands; a parsed
 * handler gets back the one that a kept file registers. An edge that no
 * registration names, or a decorator of the handler makes too, belongs to the
 * handler's file. */
static bool delta_route_handlers(delta_handlers_t *h, int64_t route) {
    enum { COL_HANDLER = 0, COL_ROUTE = 1, COL_FILE = 4, COL_EDGE = 5, COL_PROPS = 6 };
    CBMHashTable *named = cbm_ht_create(0);
    bool ok = named && delta_route_registrars(h, route, named);
    int rc = SQLITE_DONE;
    delta_flows_bind_id(&h->q, h->handlers, route);
    while (ok && (rc = sqlite3_step(h->handlers)) == SQLITE_ROW) {
        const char *handler = delta_col(&h->names, h->handlers, COL_HANDLER);
        const char *file = delta_col(&h->names, h->handlers, COL_FILE);
        ok = handler && file;
        bool registered = ok && cbm_ht_has(named, handler);
        bool parsed = ok && cbm_ht_has(h->parsed, file);
        bool stands =
            registered &&
            (cbm_ht_get(named, handler) ||
             (!parsed && cbm_pipeline_decorates_route(delta_text(h->handlers, COL_PROPS),
                                                      delta_text(h->handlers, COL_ROUTE))));
        if (!registered || parsed != stands) {
            continue; /* of a kept handler and stands, or the purge takes it for good */
        }
        if (!stands) {
            delta_ids_add(&h->dropped, sqlite3_column_int64(h->handlers, COL_EDGE));
        }
        ok = delta_snapshot_add(stands ? &h->again : &h->gone, h->handlers) == 0;
    }
    cbm_ht_free(named);
    return ok && rc == SQLITE_DONE;
}

/* Run `sql` once for every id, binding ?1 = the project, ?2 = the id. */
static bool delta_each_id(delta_flows_t *q, const char *sql, const delta_ids_t *ids) {
    sqlite3_stmt *stmt = NULL;
    bool ok = !ids->failed && delta_flows_prepare(q, sql, &stmt);
    for (int i = 0; i < ids->count && ok; i++) {
        delta_flows_bind_id(q, stmt, ids->items[i]);
        ok = sqlite3_step(stmt) == SQLITE_DONE;
    }
    sqlite3_finalize(stmt);
    return ok;
}

int cbm_delta_unlink_handlers(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count, cbm_delta_handlers_t *out) {
    memset(out, 0, sizeof(*out));
    delta_handlers_t h = {.q = {.db = cbm_store_get_db(store), .project = project}};
    if (!h.q.db || cbm_store_begin(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    cbm_arena_init_lazy(&h.names, CBM_SZ_4K);
    h.parsed = delta_path_set(paths, path_count);
    bool ok =
        h.parsed &&
        delta_each_path(&h.q,
                        "SELECT n.qualified_name, t.qualified_name, e.type,"
                        " e.properties" DELTA_OUT_OF_PATH "e.type GLOB 'CROSS_*'",
                        paths, path_count, &h.cross) &&
        delta_each_path(&h.q,
                        "SELECT t.id" DELTA_OUT_OF_PATH
                        "(e.type = 'HANDLES' OR " DELTA_IS_REGISTRATION ")",
                        paths, path_count, NULL) &&
        delta_flows_prepare(
            &h.q,
            "SELECT n.file_path, h.value FROM edges e JOIN nodes n ON n.id = e.source_id"
            " JOIN " CBM_SQL_REGISTERED_HANDLERS " h"
            " WHERE e.project = ?1 AND e.target_id = ?2 AND " DELTA_IS_REGISTRATION,
            &h.registrars) &&
        delta_flows_prepare(&h.q,
                            "SELECT n.qualified_name, r.qualified_name, e.type, e.properties,"
                            " n.file_path, e.id, n.properties"
                            " FROM edges e JOIN nodes n ON n.id = e.source_id"
                            " JOIN nodes r ON r.id = e.target_id"
                            " WHERE e.project = ?1 AND e.target_id = ?2 AND e.type = 'HANDLES'",
                            &h.handlers);
    for (int i = 0; i < h.q.routes.count && ok; i++) {
        ok = delta_route_handlers(&h, h.q.routes.items[i]);
    }
    sqlite3_finalize(h.registrars);
    sqlite3_finalize(h.handlers);
    ok = ok && delta_each_id(&h.q, "DELETE FROM edges WHERE project = ?1 AND id = ?2", &h.dropped);
    if (ok) {
        ok = cbm_store_commit(store) == CBM_STORE_OK;
    } else {
        cbm_store_rollback(store);
    }
    cbm_ht_free(h.parsed);
    cbm_arena_destroy(&h.names);
    cbm_free(CBM_MEM_CLASS_OTHER, h.dropped.items);
    delta_flows_free(&h.q);
    *out = (cbm_delta_handlers_t){.gone = h.gone.items,
                                  .gone_count = h.gone.count,
                                  .again = h.again.items,
                                  .again_count = h.again.count,
                                  .cross = h.cross.items,
                                  .cross_count = h.cross.count};
    return ok ? 0 : CBM_NOT_FOUND;
}

/* Whether a file outside `purged` declares or calls the Route `in` is bound to:
 * route_outlives (pass_route_nodes.c). -1 on failure. */
static int delta_route_outlives(sqlite3_stmt *in, const CBMHashTable *purged) {
    enum { COL_FILE = 0, COL_TYPE = 1, COL_EDGE = 2, COL_SOURCE = 3, COL_ROUTE = 4 };
    int rc;
    while ((rc = sqlite3_step(in)) == SQLITE_ROW) {
        const char *file = delta_text(in, COL_FILE);
        const char *type = delta_text(in, COL_TYPE);
        if (file && cbm_ht_has(purged, file)) {
            continue;
        }
        if (strcmp(type, "HTTP_CALLS") == 0 || strcmp(type, "ASYNC_CALLS") == 0 ||
            cbm_pipeline_declares_route(type, delta_text(in, COL_EDGE), delta_text(in, COL_SOURCE),
                                        delta_text(in, COL_ROUTE))) {
            return SKIP_ONE;
        }
    }
    return rc == SQLITE_DONE ? 0 : CBM_NOT_FOUND;
}

int cbm_delta_release_routes(cbm_store_t *store, const char *project, const char *const *paths,
                             int path_count) {
    delta_flows_t q = {.db = cbm_store_get_db(store), .project = project};
    delta_ids_t kept = {0};
    sqlite3_stmt *in = NULL;
    CBMHashTable *purged = delta_path_set(paths, path_count);
    bool ok = q.db && purged &&
              delta_each_path(&q,
                              "SELECT id FROM nodes WHERE project = ?1 AND file_path = ?2"
                              " AND label = 'Route'",
                              paths, path_count, NULL) &&
              delta_flows_prepare(&q,
                                  "SELECT s.file_path, e.type, e.properties, s.properties,"
                                  " r.qualified_name FROM edges e"
                                  " JOIN nodes s ON s.id = e.source_id"
                                  " JOIN nodes r ON r.id = e.target_id"
                                  " WHERE e.project = ?1 AND e.target_id = ?2 AND e.type IN"
                                  " ('CALLS', 'HANDLES', 'HTTP_CALLS', 'ASYNC_CALLS')",
                                  &in);
    for (int i = 0; i < q.routes.count && ok; i++) {
        delta_flows_bind_id(&q, in, q.routes.items[i]);
        int outlives = delta_route_outlives(in, purged);
        ok = outlives >= 0;
        if (outlives > 0) {
            delta_ids_add(&kept, q.routes.items[i]);
        }
    }
    sqlite3_finalize(in);
    ok = ok &&
         delta_each_id(&q, "UPDATE nodes SET file_path = '' WHERE project = ?1 AND id = ?2", &kept);
    cbm_ht_free(purged);
    cbm_free(CBM_MEM_CLASS_OTHER, kept.items);
    delta_flows_free(&q);
    return ok ? 0 : CBM_NOT_FOUND;
}

typedef struct {
    int64_t id;
    const char *was;
    const char *file;
} delta_route_file_t;

int cbm_delta_attribute_routes(cbm_store_t *store, const char *project) {
    enum { COL_ID = 0, COL_QN = 1, COL_WAS = 2, COL_FILE = 3, COL_TYPE = 4, COL_EDGE = 5 };
    enum { COL_SOURCE = 6 };
    delta_flows_t q = {.db = cbm_store_get_db(store), .project = project};
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    delta_route_file_t *items = NULL;
    int count = 0;
    int cap = 0;
    sqlite3_stmt *stmt = NULL;
    bool ok = q.db &&
              delta_flows_prepare(&q,
                                  "SELECT r.id, r.qualified_name, r.file_path, s.file_path, e.type,"
                                  " e.properties, s.properties FROM nodes r"
                                  " CROSS JOIN edges e ON e.target_id = r.id"
                                  " JOIN nodes s ON s.id = e.source_id"
                                  " WHERE r.project = ?1 AND r.label = 'Route'"
                                  " AND e.type IN ('CALLS', 'HANDLES') ORDER BY r.id",
                                  &stmt);
    int rc = SQLITE_DONE;
    if (ok) {
        sqlite3_bind_text(stmt, DELTA_BIND_1, project, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
    }
    while (ok && (rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        if (!cbm_pipeline_declares_route(delta_text(stmt, COL_TYPE), delta_text(stmt, COL_EDGE),
                                         delta_text(stmt, COL_SOURCE), delta_text(stmt, COL_QN))) {
            continue;
        }
        int64_t id = sqlite3_column_int64(stmt, COL_ID);
        if (count == 0 || items[count - SKIP_ONE].id != id) {
            ok = delta_room(&arena, (void **)&items, count, &cap, sizeof(*items));
            if (!ok) {
                break;
            }
            items[count++] =
                (delta_route_file_t){.id = id, .was = delta_col(&arena, stmt, COL_WAS)};
        }
        delta_route_file_t *item = &items[count - SKIP_ONE];
        const char *file = delta_text(stmt, COL_FILE);
        if (file && cbm_pipeline_pick_route_file(item->file, file) == file) {
            item->file = delta_col(&arena, stmt, COL_FILE);
            ok = item->file != NULL;
        }
    }
    ok = ok && rc == SQLITE_DONE;
    sqlite3_finalize(stmt);
    stmt = NULL;
    ok = ok && delta_flows_prepare(
                   &q, "UPDATE nodes SET file_path = ?3 WHERE project = ?1 AND id = ?2", &stmt);
    for (int i = 0; i < count && ok; i++) {
        if (!items[i].file || !items[i].file[0] || !items[i].was ||
            strcmp(items[i].file, items[i].was) == 0) {
            continue;
        }
        delta_flows_bind_id(&q, stmt, items[i].id);
        sqlite3_bind_text(stmt, DELTA_BIND_3, items[i].file, CBM_NOT_FOUND, DELTA_SQLITE_TRANSIENT);
        ok = sqlite3_step(stmt) == SQLITE_DONE;
    }
    sqlite3_finalize(stmt);
    cbm_arena_destroy(&arena);
    return ok ? 0 : CBM_NOT_FOUND;
}

void cbm_delta_free_handlers(cbm_delta_handlers_t *handlers) {
    cbm_delta_free_snapshot(handlers->gone, handlers->gone_count);
    cbm_delta_free_snapshot(handlers->again, handlers->again_count);
    cbm_delta_free_snapshot(handlers->cross, handlers->cross_count);
}

/* The handlers of the `gone` edges, into q->handlers. An edge the run did not
 * make again takes the handler's CROSS_* edges onto that Route with it. */
static bool delta_gone_handlers(delta_flows_t *q, const cbm_delta_handlers_t *handlers) {
    static const char cross_sql[] =
        "DELETE FROM edges WHERE type GLOB 'CROSS_*'"
        " AND source_id = (SELECT id FROM nodes WHERE project = ?1 AND qualified_name = ?2)"
        " AND target_id = (SELECT id FROM nodes WHERE project = ?1 AND qualified_name = ?3)"
        " AND NOT " DELTA_JOINED("edges.source_id", "edges.target_id");
    sqlite3_stmt *cross = NULL;
    sqlite3_stmt *node = NULL;
    bool ok = delta_flows_prepare(q, cross_sql, &cross) &&
              delta_flows_prepare(
                  q, "SELECT id FROM nodes WHERE project = ?1 AND qualified_name = ?2", &node);
    for (int i = 0; i < handlers->gone_count && ok; i++) {
        const cbm_delta_saved_edge_t *e = &handlers->gone[i];
        delta_bind_texts(q, cross, e->source_qn, e->target_qn);
        delta_bind_texts(q, node, e->source_qn, NULL);
        ok = sqlite3_step(cross) == SQLITE_DONE && sqlite3_step(node) == SQLITE_ROW;
        delta_ids_add(&q->handlers, ok ? sqlite3_column_int64(node, 0) : 0);
    }
    sqlite3_finalize(cross);
    sqlite3_finalize(node);
    return ok;
}

/* The handlers of q->routes, into q->handlers. */
static bool delta_handlers_of_routes(delta_flows_t *q) {
    sqlite3_stmt *stmt = NULL;
    bool ok = delta_flows_prepare(q,
                                  "SELECT source_id FROM edges WHERE project = ?1"
                                  " AND target_id = ?2 AND type = 'HANDLES'",
                                  &stmt);
    for (int i = 0; i < q->routes.count && ok; i++) {
        delta_flows_bind_id(q, stmt, q->routes.items[i]);
        int rc;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            delta_ids_add(&q->handlers, sqlite3_column_int64(stmt, 0));
        }
        ok = rc == SQLITE_DONE;
    }
    sqlite3_finalize(stmt);
    return ok;
}

int cbm_delta_relink_handlers(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count, const cbm_delta_handlers_t *handlers, CBMArena *a,
                              cbm_file_info_t **files) {
    *files = NULL;
    delta_flows_t q = {.db = cbm_store_get_db(store), .project = project};
    if (!q.db || cbm_store_begin(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    int count = 0;
    sqlite3_stmt *file = NULL;
    CBMHashTable *parsed = delta_path_set(paths, path_count);
    static const char cross_sql[] = DELTA_RELINK_SQL " AND " DELTA_JOINED("s.id", "t.id");
    bool ok =
        parsed &&
        delta_relink_saved(q.db, DELTA_RELINK_SQL, project, handlers->again,
                           handlers->again_count) &&
        delta_relink_saved(q.db, cross_sql, project, handlers->cross, handlers->cross_count) &&
        delta_gone_handlers(&q, handlers) &&
        delta_each_path(&q, "SELECT t.id" DELTA_OUT_OF_PATH DELTA_IS_REGISTRATION, paths,
                        path_count, NULL) &&
        delta_handlers_of_routes(&q) &&
        delta_flows_prepare(&q, "SELECT file_path FROM nodes WHERE project = ?1 AND id = ?2",
                            &file);
    delta_ids_unique(&q.handlers);
    ok = ok && delta_each_id(&q,
                             "DELETE FROM edges WHERE project = ?1 AND target_id = ?2"
                             " AND type = 'DATA_FLOWS'",
                             &q.handlers);
    if (ok) {
        *files = cbm_arena_alloc(a, (size_t)(path_count + q.handlers.count + SKIP_ONE) *
                                        sizeof(**files));
        ok = *files != NULL;
    }
    for (int i = 0; i < path_count && ok; i++) {
        (*files)[count++] = (cbm_file_info_t){.rel_path = (char *)paths[i]};
    }
    for (int i = 0; i < q.handlers.count && ok; i++) {
        delta_flows_bind_id(&q, file, q.handlers.items[i]);
        ok = sqlite3_step(file) == SQLITE_ROW;
        const char *path = ok ? delta_col(a, file, 0) : NULL;
        if (path && !cbm_ht_has(parsed, path)) {
            cbm_ht_set(parsed, path, (void *)path);
            (*files)[count++] = (cbm_file_info_t){.rel_path = (char *)path};
        }
    }
    sqlite3_finalize(file);
    cbm_ht_free(parsed);
    delta_flows_free(&q);
    if (!ok) {
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    return cbm_store_commit(store) == CBM_STORE_OK ? count : CBM_NOT_FOUND;
}

int cbm_delta_patch(cbm_store_t *store, const char *project, cbm_gbuf_t *gbuf, int64_t max_db_id,
                    const cbm_delta_saved_edge_t *snapshot, int snapshot_count) {
    sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return CBM_NOT_FOUND;
    }
    if (cbm_store_begin(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    /* This writes the buffer's nodes itself: settle the collision spans first,
     * as the buffer's own dump and flush do. */
    cbm_gbuf_settle_variants(gbuf);
    delta_patch_ctx_t ctx = {.db = db, .project = project, .max_db_id = max_db_id, .gbuf = gbuf};
    if (sqlite3_prepare_v2(db,
                           "SELECT id FROM nodes WHERE project = ?1"
                           " AND qualified_name = ?2",
                           CBM_NOT_FOUND, &ctx.qn_lookup, NULL) != SQLITE_OK) {
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    if (sqlite3_prepare_v2(db,
                           "INSERT INTO nodes (id, project, label, name, qualified_name,"
                           " file_path, start_line, end_line, properties)"
                           " VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                           CBM_NOT_FOUND, &ctx.node_stmt, NULL) != SQLITE_OK ||
        sqlite3_prepare_v2(db,
                           "INSERT OR IGNORE INTO edges (project, source_id, target_id, type,"
                           " properties) VALUES (?1,?2,?3,?4,?5)",
                           CBM_NOT_FOUND, &ctx.edge_stmt, NULL) != SQLITE_OK) {
        sqlite3_finalize(ctx.node_stmt);
        sqlite3_finalize(ctx.edge_stmt);
        sqlite3_finalize(ctx.qn_lookup);
        free(ctx.remap);
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    cbm_gbuf_foreach_node(gbuf, delta_patch_node, &ctx);
    if (!ctx.failed) {
        cbm_gbuf_foreach_edge(gbuf, delta_patch_edge, &ctx);
    }
    sqlite3_finalize(ctx.node_stmt);
    sqlite3_finalize(ctx.edge_stmt);
    sqlite3_finalize(ctx.qn_lookup);

    if (!ctx.failed && snapshot_count > 0 &&
        !delta_relink_saved(db, DELTA_RELINK_SQL, project, snapshot, snapshot_count)) {
        ctx.failed = true;
    }

    /* Row-level FTS for exactly the new nodes, through the shared writer —
     * same columns, same tokenizer, same prose backfill as the wholesale
     * rebuild. NOT_FOUND means the index could not be written at all (FTS5
     * compiled out); search then runs without it, matching the dump path. */
    if (!ctx.failed) {
        int fts_rc = cbm_store_fts_rebuild(store, project, max_db_id);
        if (fts_rc == CBM_STORE_NOT_FOUND) {
            cbm_log_warn("delta.fts_insert_unavailable", "project", project);
        } else if (fts_rc != CBM_STORE_OK) {
            ctx.failed = true;
        }
    }

    if (ctx.failed) {
        free(ctx.remap);
        cbm_store_rollback(store);
        return CBM_NOT_FOUND;
    }
    free(ctx.remap);
    if (cbm_store_commit(store) != CBM_STORE_OK) {
        return CBM_NOT_FOUND;
    }
    char nodes_buf[32];
    char edges_buf[32];
    snprintf(nodes_buf, sizeof(nodes_buf), "%lld", (long long)ctx.nodes);
    snprintf(edges_buf, sizeof(edges_buf), "%lld", (long long)ctx.edges);
    char remap_buf[32];
    snprintf(remap_buf, sizeof(remap_buf), "%lld", (long long)ctx.remapped);
    cbm_log_info("delta.patch", "nodes", nodes_buf, "edges", edges_buf, "remapped", remap_buf);
    return 0;
}
