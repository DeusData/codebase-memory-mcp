#ifndef CBM_PIPELINE_RUST_SCOPE_H
#define CBM_PIPELINE_RUST_SCOPE_H

/*
 * rust_scope.h: what the `use` items of a Rust project make of a function's
 * path (#3497).
 *
 * `pub use gzip::pack as pack_gzip;` gives a function a second path, which no
 * definition carries: the graph holds `codec/gzip.rs::pack`, the caller writes
 * `crate::codec::pack_gzip`. The scope records of every Rust file and Cargo
 * manifest (doclink_rs.c, `U` and the records around it) say what that path
 * names, and doc_links_rs.c already resolves them for doc comments. This is
 * the same index built for code: an import counts only for a module that can
 * see it, and an answer says that a re-export led to it.
 *
 * Answers are about re-exports only. A path that reaches its function without
 * one is CBM_RUST_USE_NONE and stays with the resolvers that had it before.
 *
 * Built once per run, on one thread, before the first import is resolved: from
 * the files extracted in the run and, on an incremental run, the stored scopes
 * of the others (ctx->doc_link_base). Read only afterwards, by any thread.
 */

#include "graph_buffer/graph_buffer.h"
#include "lsp/rust_lsp.h" /* CBMRustUseAnswer */
#include "pipeline/doc_links.h"
#include "pipeline/pipeline_internal.h"

#include <stdint.h>

typedef struct cbm_rust_scope {
    CBMArena arena; /* the scope records the index points into */
    void *index;    /* doc_links_rs.c */
} cbm_rust_scope_t;

/* Build ctx->rust_scope over files[0..file_count) / cache and
 * ctx->doc_link_base. It stays NULL when no Rust file is among `files`, and
 * when memory ran out (logged): every answer is then CBM_RUST_USE_NONE. */
void cbm_rust_scope_begin(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                          CBMFileResult **cache);
void cbm_rust_scope_end(cbm_pipeline_ctx_t *ctx);

/* What the item `use path as local` among the file's top-level items names.
 * *target is set with CBM_RUST_USE_FUNCTION. A name that is also a module or a
 * type is CBM_RUST_USE_NONE: the import is of that one too. */
CBMRustUseAnswer cbm_rust_scope_import(const cbm_rust_scope_t *scope, const cbm_gbuf_t *graph,
                                       const char *rel_path, const char *local, const char *path,
                                       const cbm_gbuf_node_t **target);

/* Has the project a `use` item that is not private? Without one nothing is
 * re-exported: an import counts for its own module and the ones inside it. */
bool cbm_rust_scope_has_reexports(const cbm_rust_scope_t *scope);

/* What `path`, written in a function that starts at `line` (1-based), names in
 * the value namespace. Local bindings are the caller's business. `imported`: a
 * `use` inside the function names the path. No scope record has that `use` and
 * no other resolver reads it, so in a project with re-exports its function is
 * an answer without one too. */
CBMRustUseAnswer cbm_rust_scope_path(const cbm_rust_scope_t *scope, const cbm_gbuf_t *graph,
                                     const char *rel_path, uint32_t line, const char *path,
                                     bool imported, const cbm_gbuf_node_t **target);

/* cbm_rust_scope_path for a name used as a value in the function or file node
 * `source`; NONE where a local binding hides it. */
CBMRustUseAnswer cbm_rust_scope_usage(const cbm_rust_scope_t *scope, const cbm_gbuf_t *graph,
                                      const cbm_gbuf_node_t *source, const CBMUsage *usage,
                                      const cbm_gbuf_node_t **target);

/* doc_links_rs.c: the index for code over the files of cbm_doclink_rs_resolver. */
void *cbm_rust_scope_index_build(const cbm_doclink_build_in_t *in);

#endif /* CBM_PIPELINE_RUST_SCOPE_H */
