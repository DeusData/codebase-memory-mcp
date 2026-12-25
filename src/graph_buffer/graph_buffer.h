/*
 * graph_buffer.h — In-memory graph buffer for pipeline indexing.
 *
 * Holds all nodes and edges in RAM during indexing, then dumps to SQLite.
 * Provides O(1) node lookup by qualified name and edge dedup by key.
 *
 * Depends on: foundation (hash_table, dyn_array), store (data structs)
 */
#ifndef CBM_GRAPH_BUFFER_H
#define CBM_GRAPH_BUFFER_H

#include <stdbool.h>
#include <stdint.h>
#include <stdatomic.h>

/* ── Opaque handle ──────────────────────────────────────────────── */

typedef struct cbm_gbuf cbm_gbuf_t;

/* Forward declare store for dump path */
typedef struct cbm_store cbm_store_t;

/* ── Node / Edge structs (owned by the buffer) ───────────────────── */

typedef struct {
    int64_t id;           /* temp ID (sequential from 1) */
    char *label;          /* heap-owned */
    char *name;           /* heap-owned */
    char *qualified_name; /* heap-owned */
    char *file_path;      /* heap-owned */
    int start_line;
    /* A line number is never negative, so 31 bits hold end_line, and the spare
     * bit beside it is the typed-only flag: the node does not grow
     * (graph_buffer.c asserts the size). The flag says whether
     * properties_json carries the mark (cbm.h CBM_PROP_TYPED_ONLY); the buffer
     * sets the two together and nothing else writes either. */
    int end_line : 31;
    unsigned int typed_only : 1;
    char *properties_json; /* heap-owned JSON string, "{}" default */
} cbm_gbuf_node_t;

typedef struct {
    int64_t id;            /* temp ID */
    int64_t source_id;     /* temp node ID */
    int64_t target_id;     /* temp node ID */
    char *type;            /* heap-owned */
    char *properties_json; /* heap-owned JSON string, "{}" default */
} cbm_gbuf_edge_t;

/* ── Lifecycle ──────────────────────────────────────────────────── */

/* Create a new graph buffer for a project. */
cbm_gbuf_t *cbm_gbuf_new(const char *project, const char *root_path);

/* Create a graph buffer with a shared atomic ID source.
 * IDs are allocated via atomic_fetch_add on *id_source.
 * Used for parallel extraction where multiple gbufs need unique IDs.
 * If id_source is NULL, behaves like cbm_gbuf_new(). */
/* A worker buffer: shared ids, no secondary indexes (by label / name / edge
 * type). It is filled by one worker and merged into the main buffer; the
 * finders that need those indexes return nothing on it. */
cbm_gbuf_t *cbm_gbuf_new_worker(const char *project, const char *root_path,
                                _Atomic int64_t *id_source);

cbm_gbuf_t *cbm_gbuf_new_shared_ids(const char *project, const char *root_path,
                                    _Atomic int64_t *id_source);

/* Free the graph buffer and all owned data. NULL-safe. */
void cbm_gbuf_free(cbm_gbuf_t *gb);

/* Merge all nodes and edges from src into dst.
 * Nodes are merged by QN: on collision, src wins (updates dst node fields).
 * New nodes are inserted with their original IDs (from shared ID source).
 * Edges are remapped for any QN-colliding nodes, then inserted with dedup.
 * After merge, src can be safely freed (all data is copied).
 * Returns 0 on success, -1 on error. */
int cbm_gbuf_merge(cbm_gbuf_t *dst, cbm_gbuf_t *src);

/* ── Node operations ─────────────────────────────────────────────── */

/* Upsert a node by qualified name. Returns the temp ID.
 * All string fields are copied (buffer owns the copies).
 * Returns 0 on error. */
int64_t cbm_gbuf_upsert_node(cbm_gbuf_t *gb, const char *label, const char *name,
                             const char *qualified_name, const char *file_path, int start_line,
                             int end_line, const char *properties_json);

/* Find a node by qualified name. Returns NULL if not found. */
const cbm_gbuf_node_t *cbm_gbuf_find_by_qn(const cbm_gbuf_t *gb, const char *qn);

/* Find a node by temp ID. Returns NULL if not found. */
const cbm_gbuf_node_t *cbm_gbuf_find_by_id(const cbm_gbuf_t *gb, int64_t id);

/* Find nodes by label. Sets *out and *count. Caller does NOT free.
 * Returns 0 on success, -1 on error. */
int cbm_gbuf_find_by_label(const cbm_gbuf_t *gb, const char *label, const cbm_gbuf_node_t ***out,
                           int *count);

/* Find nodes by name (exact). Sets *out and *count. Caller does NOT free.
 * A node only typed rules reach (cbm.h CBM_PROP_TYPED_ONLY) is never listed. */
int cbm_gbuf_find_by_name(const cbm_gbuf_t *gb, const char *name, const cbm_gbuf_node_t ***out,
                          int *count);

/* Whether a name lookup may answer with this node: false for a node only
 * typed rules reach (cbm.h CBM_PROP_TYPED_ONLY). A resolver that collects
 * definitions by label to look names or line ranges up in them asks this.
 * A flag test (cbm_gbuf_node_t.typed_only): the text is not searched. */
bool cbm_gbuf_node_name_lookup(const cbm_gbuf_node_t *node);

/* The node at `qn` as a name lookup sees it: NULL for a node only typed rules
 * reach, as if it were absent. For a resolver that turns a spelled name into a
 * qualified name (a documentation link), whose fallback then runs as on a
 * graph without the node. */
const cbm_gbuf_node_t *cbm_gbuf_find_named_by_qn(const cbm_gbuf_t *gb, const char *qn);

/* Count total nodes in buffer. */
int cbm_gbuf_node_count(const cbm_gbuf_t *gb);

/* Get the next ID that would be assigned. Used to initialize shared atomic counters. */
int64_t cbm_gbuf_next_id(const cbm_gbuf_t *gb);

/* Set the next ID counter. Pins it: the delta preseed sets it to the DB's next id. */
void cbm_gbuf_set_next_id(cbm_gbuf_t *gb, int64_t next_id);

/* Raise the next ID counter to at least next_id; never lowers it, so no id
 * already handed out comes back. Used to sync after merging worker gbufs. */
void cbm_gbuf_raise_next_id(cbm_gbuf_t *gb, int64_t next_id);

/* Number of edges whose id an earlier edge already carries (0 = ids unique). */
int cbm_gbuf_duplicate_edge_ids(const cbm_gbuf_t *gb);

/* Delete all nodes with a label. Cascade-deletes referencing edges. */
int cbm_gbuf_delete_by_label(cbm_gbuf_t *gb, const char *label);

/* Delete all nodes for a given file path. Cascade-deletes referencing edges.
 * Used by incremental indexing to remove stale nodes before re-extraction. */
int cbm_gbuf_delete_by_file(cbm_gbuf_t *gb, const char *file_path);

/* Delete all nodes whose file_path is in file_paths[0..file_count-1].
 * Scans nodes and cascades referencing edges in a single linear pass for the
 * whole batch. Returns the number of deleted nodes, or -1 on invalid input. */
int cbm_gbuf_delete_by_files(cbm_gbuf_t *gb, const char *const *file_paths, int file_count);

/* Work counters for complexity/regression tests (snapshot deltas; never reset). */
extern _Atomic uint64_t g_gbuf_delete_node_scans;
extern _Atomic uint64_t g_gbuf_delete_edge_scans;

/* Delete every `label` node that no edge of `edge_types` (NULL-terminated)
 * touches, as source or target (with any edges it still has); returns how
 * many. For nodes that exist only through such edges and carry no file
 * (Process, Image): incremental indexing drops them when their last referrer
 * is gone, as a full index never makes them. */
int cbm_gbuf_delete_unreferenced(cbm_gbuf_t *gb, const char *label, const char *const *edge_types);

/* Delete every `label` node that carries no file and that no edge of any
 * type touches; returns how many. For a label made by edges of many kinds
 * (Route: HTTP_CALLS, ASYNC_CALLS, HANDLES, ...): incremental indexing drops
 * the file-less one whose last edge went with its files, as a full index
 * never makes it. */
int cbm_gbuf_delete_edgeless(cbm_gbuf_t *gb, const char *label);

/* Bulk-load all nodes and edges for a project from an existing SQLite DB
 * into this graph buffer. Returns 0 on success. */
int cbm_gbuf_load_from_db(cbm_gbuf_t *gb, const char *db_path, const char *project);

/* Iterate all live nodes (not deleted from QN index). */
typedef void (*cbm_gbuf_node_visitor_fn)(const cbm_gbuf_node_t *node, void *userdata);
void cbm_gbuf_foreach_node(const cbm_gbuf_t *gb, cbm_gbuf_node_visitor_fn fn, void *userdata);

/* Give label `to` to every node labelled `from` that `match` accepts, and keep
 * the label index in step; linear in the nodes labelled `from`. `match` may
 * rewrite the node's properties, but must add and remove no node. */
typedef bool (*cbm_gbuf_node_match_fn)(const cbm_gbuf_node_t *node, void *userdata);
void cbm_gbuf_relabel_nodes(cbm_gbuf_t *gb, const char *from, const char *to,
                            cbm_gbuf_node_match_fn match, void *userdata);

/* Iterate all edges. */
typedef void (*cbm_gbuf_edge_visitor_fn)(const cbm_gbuf_edge_t *edge, void *userdata);
void cbm_gbuf_foreach_edge(const cbm_gbuf_t *gb, cbm_gbuf_edge_visitor_fn fn, void *userdata);

/* ── Edge operations ─────────────────────────────────────────────── */

/* Insert an edge. Deduplicates by (source_id, target_id, type).
 * On duplicate, merges properties (later wins). Returns edge temp ID.
 * Returns 0 on error. */
int64_t cbm_gbuf_insert_edge(cbm_gbuf_t *gb, int64_t source_id, int64_t target_id, const char *type,
                             const char *properties_json);

/* Note an item, JSON text, of the list property `list` of the edge source_id ->
 * target_id of `type`; with `type` NULL, of the node source_id. The items are
 * gathered, also over a merge, and written once, on export: sorted, each once,
 * in the place of the list that is there. A NULL item only says that this list
 * is made anew: with no other item it goes. */
void cbm_gbuf_note_item(cbm_gbuf_t *gb, int64_t source_id, int64_t target_id, const char *type,
                        const char *list, const char *item);

/* Write the lists of the items noted so far now, for a pass that reads them. */
void cbm_gbuf_settle_items(cbm_gbuf_t *gb);

/* Note that `source_id`, a function, registers the function `handler` (a QN)
 * for the Route `route_id`. The names are gathered, also over a merge, and
 * written once, on export, into the `handlers` of the CALLS edge between the
 * two: each name once, in their order. */
void cbm_gbuf_note_handler(cbm_gbuf_t *gb, int64_t source_id, int64_t route_id,
                           const char *handler);

/* Insert a read-only stand-in edge: an edge an unchanged file made, which an
 * update loads so that a pass reads what a full build sees (pipeline_delta.c
 * cbm_delta_load_standin_edges). Readers see it like any edge; no writer may
 * persist it (cbm_gbuf_edge_is_standin). An identical edge already in the
 * buffer stays as it is, unmarked; an identical edge a pass inserts later
 * (cbm_gbuf_insert_edge) unmarks the stand-in, which is then written. Returns
 * the edge's temp ID, 0 on error. */
int64_t cbm_gbuf_insert_standin_edge(cbm_gbuf_t *gb, int64_t source_id, int64_t target_id,
                                     const char *type);

/* True when `edge` was inserted as a stand-in. */
bool cbm_gbuf_edge_is_standin(const cbm_gbuf_t *gb, const cbm_gbuf_edge_t *edge);

/* Number of stand-in edges inserted (tests). */
int cbm_gbuf_standin_edge_count(const cbm_gbuf_t *gb);

/* Find edges from source_id with given type.
 * Sets *out and *count. Caller does NOT free. */
int cbm_gbuf_find_edges_by_source_type(const cbm_gbuf_t *gb, int64_t source_id, const char *type,
                                       const cbm_gbuf_edge_t ***out, int *count);

/* Find edges to target_id with given type. */
int cbm_gbuf_find_edges_by_target_type(const cbm_gbuf_t *gb, int64_t target_id, const char *type,
                                       const cbm_gbuf_edge_t ***out, int *count);

/* Find all edges of a given type. */
int cbm_gbuf_find_edges_by_type(const cbm_gbuf_t *gb, const char *type,
                                const cbm_gbuf_edge_t ***out, int *count);

/* Count total edges. */
int cbm_gbuf_edge_count(const cbm_gbuf_t *gb);

/* Count edges of a given type. */
int cbm_gbuf_edge_count_by_type(const cbm_gbuf_t *gb, const char *type);

/* Delete all edges of a type. */
int cbm_gbuf_delete_edges_by_type(cbm_gbuf_t *gb, const char *type);

/* Delete the edges of `type` whose source node has label `label`. */
int cbm_gbuf_delete_edges_from_label(cbm_gbuf_t *gb, const char *type, const char *label);

/* Delete edges[0..n) (pointers found in this buffer; the array is sorted in
 * place). */
int cbm_gbuf_delete_edges(cbm_gbuf_t *gb, const cbm_gbuf_edge_t **edges, int n);

/* ── Vector storage (for semantic embeddings) ───────────────────── */

/* Store an int8-quantized vector for a node. The vector data is copied.
 * Called by pass_semantic_edges after computing RI vectors.
 * Vectors are carried through to cbm_write_db during the dump phase. */
int cbm_gbuf_store_vector(cbm_gbuf_t *gb, int64_t node_id, const uint8_t *vector, int vector_len);

/* Store an enriched token vector for query-time lookup.
 * Called by pass_semantic_edges after corpus finalization.
 * Token string and vector data are copied. */
int cbm_gbuf_store_token_vector(cbm_gbuf_t *gb, const char *token, const uint8_t *vector,
                                int vector_len, float idf);

/* ── Dump to SQLite ──────────────────────────────────────────────── */

/* Dump the entire buffer to a SQLite file using the direct page writer.
 * Assigns sequential final IDs and remaps edge references.
 * Returns 0 on success, -1 on error. */
int cbm_gbuf_dump_to_sqlite(cbm_gbuf_t *gb, const char *path);

/* Flush the buffer to an existing store via the store API.
 * Deletes existing project data first. Returns 0 on success. */
int cbm_gbuf_flush_to_store(cbm_gbuf_t *gb, cbm_store_t *store);

/* Merge the buffer into an existing store WITHOUT deleting existing data.
 * Upserts nodes, inserts edges. Used for incremental indexing.
 * Returns 0 on success. */
int cbm_gbuf_merge_into_store(cbm_gbuf_t *gb, cbm_store_t *store);

/* Replace a node's properties_json with a buffer-owned copy of json (NULL
 * maps to "{}"). The buffer allocates and frees every string it owns through
 * the memory core; passes that rewrite properties MUST go through here rather
 * than freeing node->properties_json themselves. The node's typed-only flag
 * follows the new text, and gb's name index follows the flag (the node
 * leaves it when the mark appears and returns when it goes); gb is the
 * buffer that holds the node. Returns 0, or -1 on OOM (the old value is
 * kept). */
int cbm_gbuf_node_set_properties_json(cbm_gbuf_t *gb, cbm_gbuf_node_t *node, const char *json);

/* The same replacement for a caller whose new text cannot add or remove the
 * typed-only mark (cbm.h CBM_PROP_TYPED_ONLY), such as one that appends or
 * rewrites a number key: by calling this the caller states that the mark is
 * unchanged. The node keeps its flag, the new text is not searched and no
 * name index is touched, so no buffer is needed. Test builds
 * (CBM_ENABLE_TEST_SEAMS) check the statement against the new text and abort
 * when it is false. Returns 0, or -1 on OOM (the old value is kept). */
int cbm_gbuf_node_set_properties_json_mark_unchanged(cbm_gbuf_node_t *node, const char *json);

/* Write the definition spans gathered from same-QN collisions into each
 * surviving node's `variants` property, and the items of cbm_gbuf_note_item
 * into their lists. The dump, flush and merge entry
 * points do it themselves; call it directly only to read a node's
 * properties_json from the buffer after collisions. */
void cbm_gbuf_settle_variants(cbm_gbuf_t *gb);

/* Visit every definition span node `n` stands for: the spans gathered from
 * same-QN collisions (not yet written, or already in its `variants`), else
 * its own. For passes that place a source line inside a definition. */
typedef void (*cbm_gbuf_span_fn)(const char *file, int start, int end, void *ud);
void cbm_gbuf_foreach_span(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *n, cbm_gbuf_span_fn fn,
                           void *ud);

#endif /* CBM_GRAPH_BUFFER_H */
