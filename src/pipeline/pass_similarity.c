/*
 * pass_similarity.c — Generate SIMILAR_TO edges from MinHash fingerprints.
 *
 * Reads "fp" hex strings from Function/Method node properties,
 * builds an LSH index, and emits SIMILAR_TO edges for pairs with
 * Jaccard similarity ≥ threshold.
 *
 * Runs as a post-pass after enrichment in a full index. An update of some files
 * makes the edges of the whole project again from the stored fingerprints
 * (cbm_pipeline_similarity_recompute_store): which ten edges a function gets, and
 * which buckets are too full to read, depends on every function of the project.
 */
#include "foundation/constants.h"
#include "foundation/mem_core.h"
#include "pipeline/pipeline.h"
#include <stdint.h>
#include "pipeline/pipeline_internal.h"
#include "graph_buffer/graph_buffer.h"
#include "simhash/minhash.h"
#include "foundation/arena.h"
#include "foundation/log.h"
#include "foundation/compat.h"

#include "foundation/profile.h"
#include "foundation/platform.h"

enum {
    SIM_EDGE_INIT_CAP = 256,
    SIM_EDGE_GROW = 2,
};
#include "pipeline/worker_pool.h"
#include "store/store.h"

#include <sqlite3.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { FP_KEY_PREFIX_LEN = 6, MIN_FP_ENTRIES = 2 }; /* strlen("\"fp\":\"") */

/* ── Helpers ─────────────────────────────────────────────────────── */

/* Extract file extension from a path (including the dot). */
static const char *file_ext(const char *path) {
    if (!path) {
        return "";
    }
    const char *dot = strrchr(path, '.');
    return dot ? dot : "";
}

/* Parse "fp" hex string from a node's properties_json.
 * Returns true if found and decoded successfully. */
static bool parse_fp_from_props(const char *props_json, cbm_minhash_t *out) {
    if (!props_json) {
        return false;
    }
    const char *fp_key = strstr(props_json, "\"fp\":\"");
    if (!fp_key) {
        return false;
    }
    const char *hex_start = fp_key + FP_KEY_PREFIX_LEN;
    /* Find closing quote */
    const char *hex_end = strchr(hex_start, '"');
    if (!hex_end) {
        return false;
    }
    int hex_len = (int)(hex_end - hex_start);
    if (hex_len != CBM_MINHASH_HEX_LEN) {
        return false;
    }
    char hex_buf[CBM_MINHASH_HEX_BUF];
    memcpy(hex_buf, hex_start, (size_t)hex_len);
    hex_buf[hex_len] = '\0';
    return cbm_minhash_from_hex(hex_buf, out);
}

/* Log helper for integer-to-string in log calls. */
static const char *itoa_log(int val) {
    enum { RING_BUF_COUNT = 4, RING_BUF_MASK = 3 };
    static CBM_TLS char bufs[RING_BUF_COUNT][CBM_SZ_32];
    static CBM_TLS int idx = 0;
    int i = idx;
    idx = (idx + SKIP_ONE) & RING_BUF_MASK;
    snprintf(bufs[i], sizeof(bufs[i]), "%d", val);
    return bufs[i];
}

/* ── Internal types ──────────────────────────────────────────────── */

enum { FP_ENTRY_INIT_CAP = 256, FP_ENTRY_GROW = 2, SIM_PROPS_LEN = 64 };

typedef struct {
    int64_t node_id;
    cbm_minhash_t fp;
    const char *file_path;
    const char *ext;
    const char *qn; /* canonical ordering + pair-ownership (determinism) */
} fp_entry_t;

/* Canonical entry order: by qualified name (unique). The label-index order
 * from collect_fp_entries is gbuf insertion order = parallel-extraction merge
 * order, which varies run to run; LSH bucket chains and the per-node edge-cap
 * truncation both inherit it, flickering WHICH SIMILAR_TO edges are emitted. */
static int cmp_fp_entry_by_qn(const void *pa, const void *pb) {
    const fp_entry_t *a = pa;
    const fp_entry_t *b = pb;
    const char *qa = a->qn ? a->qn : "";
    const char *qb = b->qn ? b->qn : "";
    int r = strcmp(qa, qb);
    if (r != 0) {
        return r;
    }
    if (a->node_id != b->node_id) {
        return a->node_id < b->node_id ? -1 : 1;
    }
    return 0;
}

/* Collect all Function/Method nodes with fingerprints from graph buffer. */
static int collect_fp_entries(cbm_gbuf_t *gbuf, fp_entry_t **out_entries) {
    fp_entry_t *entries = NULL;
    int count = 0;
    int cap = 0;

    const char *labels[] = {"Function", "Method", NULL};
    for (int li = 0; labels[li]; li++) {
        const cbm_gbuf_node_t **nodes = NULL;
        int node_count = 0;
        if (cbm_gbuf_find_by_label(gbuf, labels[li], &nodes, &node_count) != 0) {
            continue;
        }
        for (int i = 0; i < node_count; i++) {
            const cbm_gbuf_node_t *n = nodes[i];
            cbm_minhash_t fp;
            /* Pairs and per-node neighbour sets: a node only typed rules reach
             * takes no part (cbm.h CBM_PROP_TYPED_ONLY). */
            if (!cbm_gbuf_node_name_lookup(n) || !parse_fp_from_props(n->properties_json, &fp)) {
                continue;
            }
            if (count >= cap) {
                int new_cap = cap < FP_ENTRY_INIT_CAP ? FP_ENTRY_INIT_CAP : cap * FP_ENTRY_GROW;
                fp_entry_t *grown = cbm_realloc(CBM_MEM_CLASS_SEMANTIC, entries,
                                                (size_t)new_cap * sizeof(fp_entry_t));
                if (!grown) {
                    break;
                }
                entries = grown;
                cap = new_cap;
            }
            entries[count++] = (fp_entry_t){
                .node_id = n->id,
                .fp = fp,
                .file_path = n->file_path,
                .ext = file_ext(n->file_path),
                .qn = n->qualified_name,
            };
        }
    }
    /* Canonicalize (determinism) — see cmp_fp_entry_by_qn. Avoid passing the
     * NULL empty-set buffer to qsort: libc treats zero elements as a no-op,
     * but the standard function contract still requires a valid base pointer. */
    if (count > 1) {
        qsort(entries, (size_t)count, sizeof(fp_entry_t), cmp_fp_entry_by_qn);
    }
    *out_entries = entries;
    return count;
}

/* ── Parallel query + emit ────────────────────────────────────────── */

/* Deferred edge record; collected per-worker, merged into gbuf sequentially. */
typedef struct {
    int64_t source_id;
    int64_t target_id;
    double jaccard;
    bool same_file;
} sim_deferred_edge_t;

typedef struct {
    sim_deferred_edge_t *edges;
    int count;
    int cap;
} sim_edge_buf_t;

static void sim_edge_buf_push(sim_edge_buf_t *buf, int64_t src, int64_t tgt, double jaccard,
                              bool same_file) {
    if (buf->count >= buf->cap) {
        int nc = buf->cap < SIM_EDGE_INIT_CAP ? SIM_EDGE_INIT_CAP : buf->cap * SIM_EDGE_GROW;
        sim_deferred_edge_t *grown = cbm_realloc(CBM_MEM_CLASS_SEMANTIC, buf->edges,
                                                 (size_t)nc * sizeof(sim_deferred_edge_t));
        if (!grown) {
            return;
        }
        buf->edges = grown;
        buf->cap = nc;
    }
    buf->edges[buf->count++] = (sim_deferred_edge_t){
        .source_id = src, .target_id = tgt, .jaccard = jaccard, .same_file = same_file};
}

typedef struct {
    const fp_entry_t *entries;
    int entry_count;
    const cbm_lsh_index_t *lsh;
    sim_edge_buf_t *worker_bufs;
    _Atomic int next_idx;
    _Atomic int *edge_counts; /* shared atomic array, one per entry */
} sim_query_ctx_t;

enum { SIM_CAND_CAP = 4096 };

static void sim_query_worker(int worker_id, void *ctx_ptr) {
    sim_query_ctx_t *sc = ctx_ptr;
    sim_edge_buf_t *my_buf = &sc->worker_bufs[worker_id];

    /* Thread-local candidate buffer (stack-allocated) and one dedup set for
     * all of this worker's queries. */
    const cbm_lsh_entry_t *cands[SIM_CAND_CAP];
    cbm_lsh_seen_t *seen = cbm_lsh_seen_new();
    if (!seen) {
        return; /* the other workers claim the entries this one leaves */
    }

    while (true) {
        int i = atomic_fetch_add_explicit(&sc->next_idx, SKIP_ONE, memory_order_relaxed);
        if (i >= sc->entry_count) {
            break;
        }

        int ec = atomic_load_explicit(&sc->edge_counts[i], memory_order_relaxed);
        if (ec >= CBM_MINHASH_MAX_EDGES_PER_NODE) {
            continue;
        }

        const fp_entry_t *src = &sc->entries[i];
        int cand_count = cbm_lsh_query_into_seen(sc->lsh, &src->fp, cands, SIM_CAND_CAP, seen);

        int emitted = 0;
        for (int c = 0; c < cand_count; c++) {
            const cbm_lsh_entry_t *cand = cands[c];
            if (cand->node_id == src->node_id) {
                continue;
            }
            if (strcmp(src->ext, cand->file_ext) != 0) {
                continue;
            }
            /* Pair ownership by canonical QN order, not node id: ids are
             * assigned in parallel-merge order and vary run to run, which
             * flipped which side owned a pair and (with the per-source edge
             * cap) flickered the emitted set (determinism). */
            if (!src->qn || !cand->qualified_name || strcmp(src->qn, cand->qualified_name) >= 0) {
                continue;
            }

            int cur = atomic_load_explicit(&sc->edge_counts[i], memory_order_relaxed);
            if (cur + emitted >= CBM_MINHASH_MAX_EDGES_PER_NODE) {
                break;
            }

            double jaccard = cbm_minhash_jaccard(&src->fp, cand->fingerprint);
            if (jaccard < CBM_MINHASH_JACCARD_THRESHOLD) {
                continue;
            }

            bool same_file =
                src->file_path && cand->file_path && strcmp(src->file_path, cand->file_path) == 0;
            sim_edge_buf_push(my_buf, src->node_id, cand->node_id, jaccard, same_file);
            emitted++;
        }
        if (emitted > 0) {
            atomic_fetch_add_explicit(&sc->edge_counts[i], emitted, memory_order_relaxed);
        }
    }
    cbm_lsh_seen_free(seen);
}

static void sim_edge_props(const sim_deferred_edge_t *edge, char out[SIM_PROPS_LEN]) {
    snprintf(out, SIM_PROPS_LEN, "{\"jaccard\":%.3f,\"same_file\":%s}", edge->jaccard,
             edge->same_file ? "true" : "false");
}

/* Merge worker edge buffers into gbuf. Returns total edge count. Frees worker buffers. */
static int merge_sim_edges(cbm_gbuf_t *gbuf, sim_edge_buf_t *worker_bufs, int worker_count) {
    int total = 0;
    for (int w = 0; w < worker_count; w++) {
        for (int e = 0; e < worker_bufs[w].count; e++) {
            sim_deferred_edge_t *de = &worker_bufs[w].edges[e];
            char props[SIM_PROPS_LEN];
            sim_edge_props(de, props);
            cbm_gbuf_insert_edge(gbuf, de->source_id, de->target_id, "SIMILAR_TO", props);
            total++;
        }
        cbm_free(CBM_MEM_CLASS_SEMANTIC, worker_bufs[w].edges);
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, worker_bufs);
    return total;
}

/* ── Pairs of one entry list ─────────────────────────────────────── */

/* The pairs of `entries` (in canonical order), in one buffer per worker. NULL
 * when memory ran out. */
static sim_edge_buf_t *sim_find_pairs(const fp_entry_t *entries, int entry_count,
                                      int *out_workers) {
    /* Build the LSH index (sequential — cbm_lsh_insert mutates shared state) */
    CBM_PROF_START(t_lsh_build);
    cbm_lsh_index_t *lsh = cbm_lsh_new();
    cbm_lsh_entry_t *lsh_entries =
        cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)entry_count * sizeof(cbm_lsh_entry_t));
    _Atomic int *edge_counts =
        cbm_calloc(CBM_MEM_CLASS_SEMANTIC, (size_t)entry_count * sizeof(_Atomic int));
    int worker_count = cbm_default_worker_count(false);
    sim_edge_buf_t *worker_bufs =
        cbm_calloc(CBM_MEM_CLASS_SEMANTIC, (size_t)worker_count * sizeof(sim_edge_buf_t));
    if (lsh && lsh_entries && edge_counts && worker_bufs) {
        for (int i = 0; i < entry_count; i++) {
            lsh_entries[i] = (cbm_lsh_entry_t){
                .node_id = entries[i].node_id,
                .fingerprint = &entries[i].fp,
                .file_path = entries[i].file_path,
                .file_ext = entries[i].ext,
                .qualified_name = entries[i].qn,
            };
            cbm_lsh_insert(lsh, &lsh_entries[i]);
        }
        CBM_PROF_END_N("similarity", "2_lsh_build_seq", t_lsh_build, entry_count);

        /* Query + score (PARALLEL via cbm_lsh_query_into). Each worker claims
         * entries, queries, scores candidates and stashes edges in its own
         * buffer. Shared edge_counts is atomic. */
        CBM_PROF_START(t_query_emit);
        sim_query_ctx_t sc = {
            .entries = entries,
            .entry_count = entry_count,
            .lsh = lsh,
            .worker_bufs = worker_bufs,
            .edge_counts = edge_counts,
        };
        atomic_init(&sc.next_idx, 0);
        cbm_parallel_for_opts_t opts = {.max_workers = worker_count, .force_pthreads = false};
        cbm_parallel_for(worker_count, sim_query_worker, &sc, opts);
        CBM_PROF_END_N("similarity", "3_query_parallel", t_query_emit, entry_count);
    } else {
        cbm_free(CBM_MEM_CLASS_SEMANTIC, worker_bufs);
        worker_bufs = NULL;
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, edge_counts);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, lsh_entries);
    cbm_lsh_free(lsh);
    *out_workers = worker_count;
    return worker_bufs;
}

/* ── Pass entry point ────────────────────────────────────────────── */

int cbm_pipeline_pass_similarity(cbm_pipeline_ctx_t *ctx) {
    cbm_log_info("pass.start", "pass", "similarity");

    cbm_gbuf_t *gbuf = ctx->gbuf;

    /* Collect fingerprints from Function/Method nodes */
    CBM_PROF_START(t_collect);
    fp_entry_t *entries = NULL;
    int entry_count = collect_fp_entries(gbuf, &entries);
    CBM_PROF_END_N("similarity", "1_collect_fp", t_collect, entry_count);

    cbm_log_info("pass.similarity.collected", "nodes_with_fp", itoa_log(entry_count));

    if (entry_count < MIN_FP_ENTRIES) {
        cbm_free(CBM_MEM_CLASS_SEMANTIC, entries);
        cbm_log_info("pass.done", "pass", "similarity", "edges", "0");
        return 0;
    }

    int worker_count = 0;
    sim_edge_buf_t *worker_bufs = sim_find_pairs(entries, entry_count, &worker_count);
    if (!worker_bufs) {
        cbm_free(CBM_MEM_CLASS_SEMANTIC, entries);
        return CBM_NOT_FOUND;
    }

    /* Final merge into gbuf is sequential (gbuf not thread-safe). */
    CBM_PROF_START(t_merge);
    int total_edges = merge_sim_edges(gbuf, worker_bufs, worker_count);
    CBM_PROF_END_N("similarity", "4_edge_merge_seq", t_merge, total_edges);

    cbm_log_info("pass.done", "pass", "similarity", "edges", itoa_log(total_edges));

    cbm_free(CBM_MEM_CLASS_SEMANTIC, entries);
    return 0;
}

/* ── The same over a stored index ────────────────────────────────── */

/* One SIMILAR_TO edge: a stored row (id) or a pair just found (id 0). */
typedef struct {
    int64_t source_id;
    int64_t target_id;
    int64_t id;
    char props[SIM_PROPS_LEN];
} sim_row_t;

typedef struct {
    sim_row_t *rows;
    int count;
    int cap;
} sim_rows_t;

static sim_row_t *sim_rows_add(sim_rows_t *list) {
    if (list->count == list->cap) {
        int cap = list->cap ? list->cap * SIM_EDGE_GROW : SIM_EDGE_INIT_CAP;
        sim_row_t *grown =
            cbm_realloc(CBM_MEM_CLASS_SEMANTIC, list->rows, (size_t)cap * sizeof(sim_row_t));
        if (!grown) {
            return NULL;
        }
        list->rows = grown;
        list->cap = cap;
    }
    return &list->rows[list->count++];
}

static int cmp_sim_row(const void *pa, const void *pb) {
    const sim_row_t *a = pa;
    const sim_row_t *b = pb;
    if (a->source_id != b->source_id) {
        return a->source_id < b->source_id ? -1 : 1;
    }
    return a->target_id < b->target_id ? -1 : a->target_id > b->target_id;
}

/* The fingerprints of all functions of the project, as collect_fp_entries has
 * them from the graph; the texts are in `arena`. The count, or -1. */
static int sim_load_entries(sqlite3 *db, const char *project, CBMArena *arena, fp_entry_t **out) {
    sqlite3_stmt *stmt = NULL;
    int count = 0;
    int cap = 0;
    bool ok = sqlite3_prepare_v2(db,
                                 "SELECT id, qualified_name, file_path, properties FROM nodes"
                                 " WHERE project = ?1 AND label IN ('Function','Method')"
                                 " AND instr(properties, '\"fp\":\"') > 0",
                                 -1, &stmt, NULL) == SQLITE_OK &&
              sqlite3_bind_text(stmt, 1, project, -1, SQLITE_STATIC) == SQLITE_OK;
    int rc = SQLITE_DONE;
    while (ok && (rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char *props = (const char *)sqlite3_column_text(stmt, 3);
        cbm_minhash_t fp;
        if (cbm_node_props_typed_only(props) || !parse_fp_from_props(props, &fp)) {
            continue;
        }
        if (count == cap) {
            cap = cap ? cap * FP_ENTRY_GROW : FP_ENTRY_INIT_CAP;
            fp_entry_t *grown =
                cbm_realloc(CBM_MEM_CLASS_SEMANTIC, *out, (size_t)cap * sizeof(fp_entry_t));
            ok = grown != NULL;
            if (!ok) {
                break;
            }
            *out = grown;
        }
        const char *qn = (const char *)sqlite3_column_text(stmt, 1);
        const char *path = (const char *)sqlite3_column_text(stmt, 2);
        fp_entry_t *e = &(*out)[count++];
        *e = (fp_entry_t){.node_id = sqlite3_column_int64(stmt, 0),
                          .fp = fp,
                          .qn = cbm_arena_strdup(arena, qn ? qn : ""),
                          .file_path = cbm_arena_strdup(arena, path ? path : "")};
        ok = e->qn && e->file_path;
        e->ext = file_ext(e->file_path);
    }
    sqlite3_finalize(stmt);
    if (!ok || rc != SQLITE_DONE) {
        return CBM_NOT_FOUND;
    }
    if (count > 1) {
        qsort(*out, (size_t)count, sizeof(fp_entry_t), cmp_fp_entry_by_qn);
    }
    return count;
}

static bool sim_load_stored(sqlite3 *db, const char *project, sim_rows_t *out) {
    sqlite3_stmt *stmt = NULL;
    bool ok = sqlite3_prepare_v2(db,
                                 "SELECT id, source_id, target_id, properties FROM edges"
                                 " WHERE project = ?1 AND type = 'SIMILAR_TO'",
                                 -1, &stmt, NULL) == SQLITE_OK &&
              sqlite3_bind_text(stmt, 1, project, -1, SQLITE_STATIC) == SQLITE_OK;
    int rc = SQLITE_DONE;
    while (ok && (rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        sim_row_t *row = sim_rows_add(out);
        ok = row != NULL;
        if (ok) {
            const char *props = (const char *)sqlite3_column_text(stmt, 3);
            row->id = sqlite3_column_int64(stmt, 0);
            row->source_id = sqlite3_column_int64(stmt, 1);
            row->target_id = sqlite3_column_int64(stmt, 2);
            snprintf(row->props, sizeof(row->props), "%s", props ? props : "");
        }
    }
    sqlite3_finalize(stmt);
    return ok && rc == SQLITE_DONE;
}

/* The pairs of the workers' buffers as rows; frees the buffers. */
static bool sim_take_pairs(sim_edge_buf_t *bufs, int worker_count, sim_rows_t *out) {
    bool ok = true;
    for (int w = 0; w < worker_count; w++) {
        for (int e = 0; e < bufs[w].count && ok; e++) {
            sim_row_t *row = sim_rows_add(out);
            ok = row != NULL;
            if (ok) {
                row->id = 0;
                row->source_id = bufs[w].edges[e].source_id;
                row->target_id = bufs[w].edges[e].target_id;
                sim_edge_props(&bufs[w].edges[e], row->props);
            }
        }
        cbm_free(CBM_MEM_CLASS_SEMANTIC, bufs[w].edges);
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, bufs);
    return ok;
}

static bool sim_exec_row(sqlite3_stmt *stmt, const char *project, const sim_row_t *row) {
    sqlite3_reset(stmt);
    if (project) {
        sqlite3_bind_text(stmt, 1, project, -1, SQLITE_STATIC);
        sqlite3_bind_int64(stmt, 2, row->source_id);
        sqlite3_bind_int64(stmt, 3, row->target_id);
        sqlite3_bind_text(stmt, 4, row->props, -1, SQLITE_STATIC);
    } else {
        sqlite3_bind_int64(stmt, 1, row->id);
    }
    return sqlite3_step(stmt) == SQLITE_DONE;
}

/* Both lists sorted: what only `was` has is deleted, what only `now` has is
 * written. *changed counts the rows touched. */
static bool sim_write_difference(cbm_store_t *store, const char *project, const sim_rows_t *was,
                                 const sim_rows_t *now, int *changed) {
    sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *drop = NULL;
    sqlite3_stmt *add = NULL;
    if (cbm_store_begin(store) != CBM_STORE_OK) {
        return false;
    }
    bool ok =
        sqlite3_prepare_v2(db, "DELETE FROM edges WHERE id = ?1", -1, &drop, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(db,
                           "INSERT INTO edges (project, source_id, target_id, type,"
                           " properties) VALUES (?1, ?2, ?3, 'SIMILAR_TO', ?4)",
                           -1, &add, NULL) == SQLITE_OK;
    int w = 0;
    int n = 0;
    while (ok && (w < was->count || n < now->count)) {
        int cmp = w == was->count   ? 1
                  : n == now->count ? -1
                                    : cmp_sim_row(&was->rows[w], &now->rows[n]);
        bool same = cmp == 0 && strcmp(was->rows[w].props, now->rows[n].props) == 0;
        if (cmp <= 0 && !same) {
            ok = sim_exec_row(drop, NULL, &was->rows[w]);
            (*changed)++;
        }
        if (cmp >= 0 && !same && ok) {
            ok = sim_exec_row(add, project, &now->rows[n]);
            (*changed)++;
        }
        w += cmp <= 0;
        n += cmp >= 0;
    }
    sqlite3_finalize(drop);
    sqlite3_finalize(add);
    if (!ok) {
        cbm_store_rollback(store);
        return false;
    }
    return cbm_store_commit(store) == CBM_STORE_OK;
}

int cbm_pipeline_similarity_recompute_store(cbm_store_t *store, const char *project) {
    sqlite3 *db = store ? cbm_store_get_db(store) : NULL;
    if (!db || !project) {
        return CBM_NOT_FOUND;
    }
    CBMArena arena;
    cbm_arena_init(&arena);
    fp_entry_t *entries = NULL;
    sim_rows_t was = {0};
    sim_rows_t now = {0};
    int changed = 0;
    int count = sim_load_entries(db, project, &arena, &entries);
    bool ok = count >= 0 && sim_load_stored(db, project, &was);
    if (ok && count >= MIN_FP_ENTRIES) {
        int worker_count = 0;
        sim_edge_buf_t *bufs = sim_find_pairs(entries, count, &worker_count);
        ok = bufs && sim_take_pairs(bufs, worker_count, &now);
    }
    if (ok) {
        if (was.count > 1) {
            qsort(was.rows, (size_t)was.count, sizeof(sim_row_t), cmp_sim_row);
        }
        if (now.count > 1) {
            qsort(now.rows, (size_t)now.count, sizeof(sim_row_t), cmp_sim_row);
        }
        ok = sim_write_difference(store, project, &was, &now, &changed);
    }
    cbm_log_info("delta.similarity", "nodes_with_fp", itoa_log(count), "edges", itoa_log(now.count),
                 "changed", itoa_log(changed));
    cbm_free(CBM_MEM_CLASS_SEMANTIC, was.rows);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, now.rows);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, entries);
    cbm_arena_destroy(&arena);
    return ok ? changed : CBM_NOT_FOUND;
}
