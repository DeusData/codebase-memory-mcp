/*
 * pass_usages.c — Resolve usages, throws, and read/write edges.
 *
 * For each file, re-extracts and resolves:
 *   - USAGE edges: ordinary identifier references to registered symbols
 *   - CALL_REFERENCE edges: explicit callable-reference syntax (not invocations)
 *   - THROWS/RAISES edges: exception types
 *   - READS/WRITES edges: variable read/write access patterns
 *
 * All three use the same registry lookup strategy. Combined into one pass
 * to avoid triple re-extraction.
 *
 * Depends on: pass_definitions having populated the registry and graph buffer
 */
#include "foundation/constants.h"
#include "foundation/str_util.h" // cbm_json_escape
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_resolve.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/rust_scope.h"
#include "pipeline/site_bind.h"
#include "graph_buffer/graph_buffer.h"
#include "foundation/log.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/limits.h"
#include "cbm.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(CBM_CALL_REFERENCE_LOOKUP_TEST_API) && CBM_CALL_REFERENCE_LOOKUP_TEST_API
#include <stdatomic.h>

static _Atomic uint64_t g_lsp_reference_lookup_rows_examined = 0;

void cbm_pipeline_lsp_reference_lookup_test_note_row(void) {
    atomic_fetch_add_explicit(&g_lsp_reference_lookup_rows_examined, 1, memory_order_relaxed);
}

void cbm_pipeline_lsp_reference_lookup_test_reset(void) {
    atomic_store_explicit(&g_lsp_reference_lookup_rows_examined, 0, memory_order_relaxed);
}

uint64_t cbm_pipeline_lsp_reference_lookup_test_rows_examined(void) {
    return atomic_load_explicit(&g_lsp_reference_lookup_rows_examined, memory_order_relaxed);
}
#endif

/* True for languages whose module QN derives from the CONTAINING DIRECTORY
 * (Java/Go package). MUST match cbm_lang_module_is_dir() (internal/cbm/helpers.c)
 * so same-module resolution keys against the directory-based def-node QNs. */
static bool pu_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

/* Read file into heap buffer. Caller must free(). */
static char *read_file(const char *path, int *out_len) {
    *out_len = -1; /* unknown/read failure; zero is a proven empty file */
    FILE *f = cbm_fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    (void)fseek(f, 0, SEEK_END);
    long size = ftell(f);
    (void)fseek(f, 0, SEEK_SET);
    if (size <= 0 || size > cbm_max_file_bytes()) { /* generous, env-configurable cap (B4) */
        if (size == 0) {
            *out_len = 0;
        }
        (void)fclose(f);
        return NULL;
    }
    /* +pad: tree-sitter lexer lookahead reads past EOF; keep it in-bounds */
    enum { CBM_TS_LOOKAHEAD_PAD = 16 };
    char *buf = malloc((size_t)size + CBM_TS_LOOKAHEAD_PAD);
    if (!buf) {
        (void)fclose(f);
        return NULL;
    }
    size_t nread = fread(buf, SKIP_ONE, size, f);
    (void)fclose(f);
    if (nread > (size_t)size) {
        nread = (size_t)size;
    }
    memset(buf + nread, 0, CBM_TS_LOOKAHEAD_PAD);
    *out_len = (int)nread;
    return buf;
}

static const char *itoa_log(int val) {
    enum { RING_BUF_COUNT = 4, RING_BUF_MASK = 3 };
    static CBM_TLS char bufs[RING_BUF_COUNT][CBM_SZ_32];
    static CBM_TLS int idx = 0;
    int i = idx;
    idx = (idx + SKIP_ONE) & RING_BUF_MASK;
    snprintf(bufs[i], sizeof(bufs[i]), "%d", val);
    return bufs[i];
}

/* Check if an exception name is a "checked" exception (Java-style).
 * Checked: Exception, IOException, etc. (extends Exception, not RuntimeException).
 * Simple heuristic: if name contains "Error" or "Panic", it's a runtime exception. */
static bool is_checked_exception(const char *name) {
    if (!name) {
        return false;
    }
    if (strstr(name, "Error") || strstr(name, "Panic") || strstr(name, "error") ||
        strstr(name, "panic")) {
        return false;
    }
    return true; /* Default: treat as checked */
}

/* Build the same semantic import map used by cross-LSP and parallel resolution.
 * The old sequential-only shortcut treated raw paths such as `./types` as QNs,
 * so duplicate symbol names fell through to an ambiguous unique-name lookup. */
static int build_import_map(cbm_pipeline_ctx_t *ctx, const char *rel_path,
                            const CBMFileResult *result, const char ***out_keys,
                            const char ***out_vals, int *out_count, CBMLanguage lang) {
    return cbm_pxc_build_import_map(ctx->gbuf, ctx->python_packages, ctx->project_name, rel_path,
                                    lang, result, out_keys, out_vals, out_count);
}

static void free_import_map(const char **keys, const char **vals, int count) {
    cbm_pxc_free_import_map(keys, vals, count);
}

/* Find the graph buffer node for an enclosing function QN, falling back to file node. */
static const cbm_gbuf_node_t *find_enclosing_node(cbm_pipeline_ctx_t *ctx, const char *func_qn,
                                                  const char *rel_path) {
    const cbm_gbuf_node_t *node = NULL;
    if (func_qn && func_qn[0]) {
        node = cbm_gbuf_find_by_qn(ctx->gbuf, func_qn);
        /* A class-level reference in a directory-module language carries the
         * DIRECTORY module QN, which hits the shared Folder/Project node —
         * attribute to this file's File node instead (#787). An index
         * file's definition can carry a sibling's module QN: not its source. */
        if (cbm_pipeline_node_is_dir_container(node) ||
            cbm_pipeline_node_is_foreign_module(node, rel_path)) {
            node = NULL;
        }
    }
    if (!node) {
        char *file_qn = cbm_pipeline_fqn_compute(ctx->project_name, rel_path, "__file__");
        node = cbm_gbuf_find_by_qn(ctx->gbuf, file_qn);
        free(file_qn);
    }
    return node;
}

/* Resolve USAGE edges for one file's extracted usages. */
static int resolve_usage_edges(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                               const char *rel, const char *module_qn, const char **imp_keys,
                               const char **imp_vals, int imp_count, CBMLanguage lang,
                               cbm_site_memo_t **site_memo) {
    int resolved = 0;
    cbm_pipeline_lsp_reference_index_t reference_index = {0};
    bool reference_index_ready =
        cbm_pipeline_lsp_reference_index_build(&result->resolved_calls, &reference_index);
    cbm_pipeline_lsp_field_index_t field_index = {0};
    bool field_index_ready =
        cbm_pipeline_lsp_field_index_build(&result->resolved_calls, &field_index);
    /* imp_keys is the IMPORTS-edge map (cbm_pxc_build_import_map). */
    cbm_php_vendor_names_t php_vendor;
    cbm_pipeline_php_vendor_names_build(ctx->gbuf, ctx->project_name, rel, result, &php_vendor);
    cbm_site_file_t site;
    cbm_pipeline_site_bind_begin(&site, ctx, ctx->gbuf, rel, lang, result, site_memo, NULL);
    for (int u = 0; u < result->usages.count; u++) {
        CBMUsage *usage = &result->usages.items[u];
        const CBMVbUsageMember *vb = cbm_vb_usage_member(result, u);
        const char *vb_receiver = vb ? vb->ref.receiver : NULL;
        const char *vb_receiver_type = vb ? vb->ref.receiver_type : NULL;
        if (!usage->ref_name) {
            continue;
        }
        const cbm_gbuf_node_t *src = find_enclosing_node(ctx, usage->enclosing_func_qn, rel);
        if (!src) {
            continue;
        }

        /* A C member name binds through the type of its object, published by
         * the C LSP as field-owner rows, and through nothing else: the bare
         * member name must never reach the short-name registry below. */
        bool by_owner =
            cbm_c_member_binds_by_owner(cbm_c_member_rule_file(lang, rel), usage->is_member_access);
        if (usage->kind == CBM_USAGE_VALUE &&
            (by_owner || lang == CBM_LANG_CPP || lang == CBM_LANG_RUST)) {
            cbm_pipeline_lsp_field_cursor_t owners = cbm_pipeline_lsp_usage_owners(
                &result->resolved_calls, field_index_ready ? &field_index : NULL, usage);
            char member_esc[CBM_SZ_256];
            cbm_json_escape(member_esc, sizeof(member_esc), usage->ref_name);
            char member_props[CBM_SZ_512];
            snprintf(member_props, sizeof(member_props), "{\"callee\":\"%s\"}", member_esc);
            const CBMResolvedCall *owner = cbm_pipeline_lsp_field_next(&owners);
            if (!owner && by_owner) {
                owner = cbm_pipeline_lsp_only_owner(&result->resolved_calls,
                                                    field_index_ready ? &field_index : NULL,
                                                    usage->enclosing_func_qn, usage->ref_name);
            }
            bool typed = false;
            for (; owner; owner = cbm_pipeline_lsp_field_next(&owners)) {
                const cbm_gbuf_node_t *field =
                    cbm_pipeline_lsp_field_node(ctx->gbuf, ctx->project_name, owner);
                typed = typed || by_owner || field ||
                        !cbm_str_starts_with(owner->callee_qn, ctx->project_name);
                if (!field || field->id == src->id) {
                    continue;
                }
                cbm_gbuf_insert_edge(ctx->gbuf, src->id, field->id, "USAGE", member_props);
                resolved++;
            }
            if (!typed && by_owner) {
                /* The LSP could not type the object: only a member name the
                 * project holds exactly once may still bind. */
                const char *only = cbm_registry_unique_field_qn(ctx->registry, usage->ref_name);
                const cbm_gbuf_node_t *field = only ? cbm_gbuf_find_by_qn(ctx->gbuf, only) : NULL;
                if (field && field->id != src->id &&
                    (!cbm_suppress_cross_language_ref(lang, field->file_path) ||
                     cbm_vb6_same_file_ref(lang, rel, field->file_path))) {
                    cbm_gbuf_insert_edge(ctx->gbuf, src->id, field->id, "USAGE", member_props);
                    resolved++;
                }
            }
            if (typed || by_owner) {
                continue;
            }
        }

        const cbm_gbuf_node_t *tgt = NULL;
        bool precise_call_reference = false;
        const CBMResolvedCall *semantic_reference = NULL;
        bool property_read = false;
        if (cbm_pipeline_usage_semantic_reference_candidate(usage)) {
            bool allow_tail = cbm_pipeline_lsp_allow_tail_match(lang);
            semantic_reference = cbm_pipeline_find_lsp_reference_indexed_in_graph(
                &result->resolved_calls, reference_index_ready ? &reference_index : NULL, usage,
                allow_tail, ctx->gbuf, ctx->project_name);
            if (semantic_reference &&
                !cbm_pipeline_usage_allows_semantic_reference(usage, semantic_reference)) {
                semantic_reference = NULL;
            }
            if (cbm_pipeline_reference_is_an_element_called(semantic_reference)) {
                continue;
            }
            if (cbm_pipeline_emit_grpc_stub(ctx->gbuf, src, semantic_reference, usage->ref_name,
                                            cbm_pipeline_caller_is_test(src, rel, lang), ctx->gbuf,
                                            ctx->project_name)) {
                resolved++;
                continue;
            }
            if (semantic_reference) {
                tgt = cbm_pipeline_lsp_target_node(ctx->gbuf, ctx->project_name,
                                                   semantic_reference->callee_qn, allow_tail);
                if (!cbm_pipeline_reference_target_admissible(semantic_reference, tgt)) {
                    /* a property read: the name fallback below may still bind the
                     * property's own node, never a callable */
                    tgt = NULL;
                    semantic_reference = NULL;
                    property_read = true;
                }
                precise_call_reference = cbm_pipeline_node_is_callable_target(tgt);
            }
        }

        /* The shared cross-file layer (site_bind.h) is asked at every usage no
         * engine row was found for; a proven answer is the target and main's
         * name chain does not run for this site. MUST match pass_parallel.c. */
        cbm_site_answer_t scoped = {.verdict = CBM_SITE_NO_ANSWER};
        if (!tgt && !semantic_reference && !property_read) {
            scoped = cbm_pipeline_site_bind_usage(&site, usage, src);
        }
        /* #3497: a function's path through another module's `use` item names what
         * that item leads to, and nothing by name (rust_scope.h). MUST match
         * pass_parallel.c. */
        if (lang == CBM_LANG_RUST && !tgt && !semantic_reference &&
            cbm_rust_scope_usage(ctx->rust_scope, ctx->gbuf, src, usage, &tgt) ==
                CBM_RUST_USE_REFUSED) {
            continue;
        }

        /* A syntactically explicit reference remains useful when exact semantic
         * resolution is unavailable, but the textual registry fallback proves
         * only value use—not an occurrence-exact callable target. Emit USAGE in
         * that case; CALL_REFERENCE is reserved for the exact LSP join. */
        if (scoped.verdict == CBM_SITE_PROVEN) {
            tgt = scoped.target;
        } else if (!tgt) {
            /* An occurrence-exact semantic record owns this reference even when
             * its target is not materialized in the graph (for example, a
             * Kotlin local function). Falling back by raw name here would bind
             * an unrelated same-named declaration. */
            if (semantic_reference) {
                continue;
            }
            /* #1186: a PHP name imported from a vendor namespace is not the
             * same-named project symbol. Mirrors pass_parallel.c. */
            if (cbm_pipeline_php_vendor_usage(&php_vendor, result, usage)) {
                continue;
            }
            /* SQL usages are FROM/JOIN lineage refs and may bind Table/View
             * targets (cbm_registry_resolve_lineage); every other language
             * resolves through the default variant, whose central relation
             * veto keeps same-named code identifiers out of the lineage layer. */
            cbm_resolution_t res =
                (lang == CBM_LANG_SQL)
                    ? cbm_registry_resolve_lineage(ctx->registry, usage->ref_name, module_qn,
                                                   imp_keys, imp_vals, imp_count)
                    : cbm_registry_resolve_ref_scoped(
                          ctx->registry, ctx->gbuf, usage->ref_name, cbm_usage_own_first(usage),
                          usage->java_owner, usage->enclosing_func_qn, module_qn, imp_keys,
                          imp_vals, imp_count, lang, cbm_pipeline_caller_is_test(src, rel, lang));
            if (!res.qualified_name || res.qualified_name[0] == '\0') {
                continue;
            }
            if (!cbm_pipeline_reference_candidate_fallback_allowed(lang, usage, res.strategy,
                                                                   imp_keys, imp_count)) {
                continue;
            }
            /* a plain value reference names the field twin of a same-named
             * method; a callable-reference candidate keeps the method */
            bool value_ref = usage->kind == CBM_USAGE_VALUE && !usage->may_be_call_reference;
            tgt = cbm_gbuf_find_by_qn(
                ctx->gbuf, value_ref ? cbm_registry_value_target(ctx->registry, res.qualified_name)
                                     : res.qualified_name);
            /* #1928: the registry fallback is a bare-name guess — never let it
             * bind a reference across a language boundary (the LSP-backed
             * semantic branch above is not affected). */
            if (tgt && cbm_suppress_cross_language_ref(lang, tgt->file_path) &&
                !cbm_vb6_same_file_ref(lang, rel, tgt->file_path)) {
                continue;
            }
            /* #1942/#1962/#2666: a bare Go or C reference can never denote
             * a struct field; the member half of a selector may. */
            if (tgt && cbm_suppress_bare_field_ref(lang, usage->is_member_access, tgt->label)) {
                continue;
            }
            /* VB member-access ref (`x.Count`): a weak name-only pick onto a
             * Field is a phantom — the member is the receiver type's business
             * (TZ member-access-resolution R1). The candidate the receiver
             * owns is the binding instead (A2); a receiver naming no owner
             * keeps the suppression. MUST match pass_parallel.c. */
            if (lang == CBM_LANG_VISUALBASIC && usage->is_member_access && vb_receiver) {
                char caller_class[CBM_SZ_256];
                cbm_vb_caller_class(usage->enclosing_func_qn, caller_class, sizeof(caller_class));
                cbm_resolution_t owned = cbm_registry_resolve_vb_member_ref(
                    ctx->registry, ctx->gbuf, usage->ref_name, vb_receiver, vb_receiver_type,
                    caller_class[0] ? caller_class : NULL, module_qn, imp_vals, imp_count,
                    cbm_pipeline_caller_is_test(src, rel, lang));
                if (owned.qualified_name && owned.qualified_name[0]) {
                    const cbm_gbuf_node_t *otgt =
                        cbm_gbuf_find_by_qn(ctx->gbuf, owned.qualified_name);
                    if (otgt && otgt->id != src->id) {
                        res = owned;
                        tgt = otgt;
                    }
                }
                if (tgt && cbm_vb_suppress_member_field_ref(
                               true, tgt->label, res.strategy,
                               cbm_vb_receiver_owns_candidate(
                                   ctx->registry, ctx->gbuf, vb_receiver, vb_receiver_type,
                                   tgt->qualified_name, caller_class[0] ? caller_class : NULL))) {
                    continue;
                }
            }
            /* A bare Go `init` names a local, never a package init or an init
             * method (cbm_go_suppress_bare_init_bind). Mirrors pass_parallel.c. */
            if (tgt && cbm_go_suppress_bare_init_bind(lang == CBM_LANG_GO, usage->is_member_access,
                                                      usage->ref_name, res.strategy, tgt->label)) {
                continue;
            }
            if (usage->semantic_reference_blocked && (usage->semantic_reference_local_shadow ||
                                                      cbm_pipeline_node_is_callable_target(tgt))) {
                continue;
            }
            if (property_read && cbm_pipeline_node_is_callable_target(tgt)) {
                continue;
            }
        }
        if (!tgt || cbm_pipeline_is_own_target(src, tgt)) {
            continue;
        }

        /* ref_name is sliced source text and can contain quotes/newlines —
         * escape it or the edge properties JSON is malformed. A proven answer
         * of the shared layer names its strategy (site_bind.h). MUST match
         * pass_parallel.c. */
        char uprops[CBM_SZ_512];
        if (scoped.verdict == CBM_SITE_PROVEN) {
            cbm_pipeline_site_usage_props(uprops, sizeof(uprops), usage, CBM_SITE_PROVEN);
        } else if (usage->is_member_access && vb_receiver) {
            /* Evidence for member-access references (TZ member-access-
             * resolution 3.3): the receiver text next to the name. MUST match
             * pass_parallel.c. */
            char esc_ref[CBM_SZ_256];
            char esc_recv[CBM_SZ_256];
            cbm_json_escape(esc_ref, sizeof(esc_ref), usage->ref_name);
            cbm_json_escape(esc_recv, sizeof(esc_recv), vb_receiver);
            snprintf(uprops, sizeof(uprops),
                     "{\"callee\":\"%s\",\"member_access\":true,\"receiver\":\"%s\"}", esc_ref,
                     esc_recv);
        } else {
            char esc_ref[CBM_SZ_256];
            cbm_json_escape(esc_ref, sizeof(esc_ref), usage->ref_name);
            snprintf(uprops, sizeof(uprops), "{\"callee\":\"%s\"}", esc_ref);
        }
        const char *edge_type = precise_call_reference ? "CALL_REFERENCE" : "USAGE";
        cbm_gbuf_insert_edge(ctx->gbuf, src->id, tgt->id, edge_type, uprops);
        if (scoped.verdict == CBM_SITE_POSSIBLE) {
            cbm_pipeline_site_bind_usage_drawn(&site, usage, tgt);
        }
        resolved++;
    }
    cbm_pipeline_site_bind_end(&site, ctx->gbuf);
    cbm_pipeline_lsp_reference_index_free(&reference_index);
    cbm_pipeline_lsp_field_index_free(&field_index);
    cbm_pipeline_php_vendor_names_free(&php_vendor);
    return resolved;
}

/* Resolve THROWS/RAISES edges for one file's extracted throws. */
static int resolve_throw_edges(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                               const char *rel, const char *module_qn, const char **imp_keys,
                               const char **imp_vals, int imp_count, CBMLanguage lang) {
    int resolved = 0;
    for (int t = 0; t < result->throws.count; t++) {
        CBMThrow *thr = &result->throws.items[t];
        if (!thr->exception_name || !thr->enclosing_func_qn) {
            continue;
        }

        const cbm_gbuf_node_t *src = find_enclosing_node(ctx, thr->enclosing_func_qn, rel);
        if (!src) {
            continue;
        }

        const char *edge_type = is_checked_exception(thr->exception_name) ? "THROWS" : "RAISES";
        cbm_resolution_t res = cbm_registry_resolve_lang(
            ctx->registry, thr->exception_name, module_qn, imp_keys, imp_vals, imp_count, lang);

        const cbm_gbuf_node_t *tgt = NULL;
        if (res.qualified_name && res.qualified_name[0]) {
            tgt = cbm_gbuf_find_by_qn(ctx->gbuf, res.qualified_name);
        }
        if (!tgt || cbm_pipeline_is_own_target(src, tgt)) {
            continue;
        }

        cbm_gbuf_insert_edge(ctx->gbuf, src->id, tgt->id, edge_type, "{}");
        resolved++;
    }
    return resolved;
}

/* Resolve READS/WRITES edges for one file's extracted read/write accesses. */
static int resolve_rw_edges(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result, const char *rel,
                            const char *module_qn, const char **imp_keys, const char **imp_vals,
                            int imp_count, CBMLanguage lang) {
    int resolved = 0;
    cbm_pipeline_lsp_field_index_t field_index = {0};
    bool field_index_ready =
        cbm_pipeline_lsp_field_index_build(&result->resolved_calls, &field_index);
    for (int r = 0; r < result->rw.count; r++) {
        CBMReadWrite *rw = &result->rw.items[r];
        /* a VB6 local or parameter holds the name: no module member is meant */
        if (!rw->var_name || rw->local_shadow) {
            continue;
        }

        const cbm_gbuf_node_t *src = find_enclosing_node(ctx, rw->enclosing_func_qn, rel);
        if (!src) {
            continue;
        }

        /* C member read/write: same owner join as resolve_usage_edges. */
        bool by_owner =
            cbm_c_member_binds_by_owner(cbm_c_member_rule_file(lang, rel), rw->is_member_access);
        if (by_owner || lang == CBM_LANG_CPP || (lang == CBM_LANG_RUST && rw->is_member_access)) {
            cbm_pipeline_lsp_field_cursor_t owners = cbm_pipeline_lsp_rw_owners(
                &result->resolved_calls, field_index_ready ? &field_index : NULL, rw);
            const char *member_edge = rw->is_write ? "WRITES" : "READS";
            const CBMResolvedCall *owner = cbm_pipeline_lsp_field_next(&owners);
            if (!owner && by_owner) {
                owner = cbm_pipeline_lsp_only_owner(&result->resolved_calls,
                                                    field_index_ready ? &field_index : NULL,
                                                    rw->enclosing_func_qn, rw->var_name);
            }
            bool typed = false;
            for (; owner; owner = cbm_pipeline_lsp_field_next(&owners)) {
                const cbm_gbuf_node_t *field =
                    cbm_pipeline_lsp_field_node(ctx->gbuf, ctx->project_name, owner);
                typed = typed || by_owner || field ||
                        !cbm_str_starts_with(owner->callee_qn, ctx->project_name);
                if (!field || field->id == src->id) {
                    continue;
                }
                cbm_gbuf_insert_edge(ctx->gbuf, src->id, field->id, member_edge, "{}");
                resolved++;
            }
            if (!typed && by_owner) {
                const char *only = cbm_registry_unique_field_qn(ctx->registry, rw->var_name);
                const cbm_gbuf_node_t *field = only ? cbm_gbuf_find_by_qn(ctx->gbuf, only) : NULL;
                if (field && field->id != src->id &&
                    (!cbm_suppress_cross_language_ref(lang, field->file_path) ||
                     cbm_vb6_same_file_ref(lang, rel, field->file_path))) {
                    cbm_gbuf_insert_edge(ctx->gbuf, src->id, field->id, member_edge, "{}");
                    resolved++;
                }
            }
            if (typed || by_owner) {
                continue;
            }
        }

        cbm_resolution_t res = cbm_registry_resolve_ref_scoped(
            ctx->registry, ctx->gbuf, rw->var_name, !rw->of_other_type, rw->java_owner,
            rw->enclosing_func_qn, module_qn, imp_keys, imp_vals, imp_count, lang,
            cbm_pipeline_caller_is_test(src, rel, lang));
        if (!res.qualified_name || res.qualified_name[0] == '\0') {
            continue;
        }

        const cbm_gbuf_node_t *tgt = cbm_gbuf_find_by_qn(
            ctx->gbuf, cbm_registry_value_target(ctx->registry, res.qualified_name));
        if (!tgt || cbm_pipeline_is_own_target(src, tgt)) {
            continue;
        }
        /* #1928: every resolution here is a bare-name registry guess — never
         * let it bind a read/write across a language boundary. */
        if (cbm_suppress_cross_language_ref(lang, tgt->file_path) &&
            !cbm_vb6_same_file_ref(lang, rel, tgt->file_path)) {
            continue;
        }
        /* #1942/#1962/#2666: a bare Go or C reference can never denote a
         * struct field; a selector-LHS write (`t.err = x`) may bind it. */
        if (cbm_suppress_bare_field_ref(lang, rw->is_member_access, tgt->label)) {
            continue;
        }
        /* VB member-access write/read (`x.Count = …`): as for the USAGE path
         * above (TZ member-access-resolution R1/A2). MUST match
         * pass_parallel.c. */
        const CBMVbRwMember *vb_rw = cbm_vb_rw_member(result, r);
        const char *rw_receiver = vb_rw ? vb_rw->ref.receiver : NULL;
        const char *rw_receiver_type = vb_rw ? vb_rw->ref.receiver_type : NULL;
        if (lang == CBM_LANG_VISUALBASIC && rw->is_member_access && rw_receiver) {
            char caller_class[CBM_SZ_256];
            cbm_vb_caller_class(rw->enclosing_func_qn, caller_class, sizeof(caller_class));
            cbm_resolution_t owned = cbm_registry_resolve_vb_member_ref(
                ctx->registry, ctx->gbuf, rw->var_name, rw_receiver, rw_receiver_type,
                caller_class[0] ? caller_class : NULL, module_qn, imp_vals, imp_count,
                cbm_pipeline_caller_is_test(src, rel, lang));
            if (owned.qualified_name && owned.qualified_name[0]) {
                const cbm_gbuf_node_t *otgt = cbm_gbuf_find_by_qn(ctx->gbuf, owned.qualified_name);
                if (otgt && otgt->id != src->id) {
                    res = owned;
                    tgt = otgt;
                }
            }
            if (cbm_vb_suppress_member_field_ref(
                    true, tgt->label, res.strategy,
                    cbm_vb_receiver_owns_candidate(ctx->registry, ctx->gbuf, rw_receiver,
                                                   rw_receiver_type, tgt->qualified_name,
                                                   caller_class[0] ? caller_class : NULL))) {
                continue;
            }
        }
        /* `init := func(...)`: a bare Go `init` names a local, never a package
         * init or an init method (cbm_go_suppress_bare_init_bind). Mirrors
         * pass_parallel.c. */
        if (cbm_go_suppress_bare_init_bind(lang == CBM_LANG_GO, rw->is_member_access, rw->var_name,
                                           res.strategy, tgt->label)) {
            continue;
        }

        const char *edge_type = rw->is_write ? "WRITES" : "READS";
        cbm_gbuf_insert_edge(ctx->gbuf, src->id, tgt->id, edge_type, "{}");
        resolved++;
    }
    cbm_pipeline_lsp_field_index_free(&field_index);
    return resolved;
}

static int pass_usages_files(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                             cbm_site_memo_t **site_memo);

int cbm_pipeline_pass_usages(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                             int file_count) {
    /* the shared layer's memo for this pass (site_bind.h) */
    cbm_site_memo_t *site_memo = NULL;
    int rc = pass_usages_files(ctx, files, file_count, &site_memo);
    cbm_pipeline_site_memo_free(site_memo);
    return rc;
}

static int pass_usages_files(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                             cbm_site_memo_t **site_memo) {
    cbm_log_info("pass.start", "pass", "usages", "files", itoa_log(file_count));

    int usage_resolved = 0;
    int throw_resolved = 0;
    int rw_resolved = 0;
    int errors = 0;

    for (int i = 0; i < file_count; i++) {
        if (cbm_pipeline_check_cancel(ctx)) {
            return CBM_NOT_FOUND;
        }

        const char *path = files[i].path;
        const char *rel = files[i].rel_path;

        CBMFileResult *result = NULL;
        bool result_owned = false;
        if (ctx->result_cache) {
            result = ctx->result_cache[i];
        }
        if (!result) {
            int source_len = 0;
            char *source = read_file(path, &source_len);
            if (!source) {
                if (source_len != 0 &&
                    !cbm_pipeline_test_extraction_ok(ctx, files[i].language, NULL)) {
                    return CBM_PIPELINE_ABORT_PRESERVE_DB;
                }
                errors++;
                continue;
            }
            CBMIncludeScope include_scope = cbm_pipeline_include_scope(ctx);
            result = cbm_pipeline_test_force_extract_null(ctx, files[i].language)
                         ? NULL
                         : cbm_extract_file_ex_with_tests(
                               source, source_len, files[i].language, ctx->project_name, rel,
                               CBM_EXTRACT_BUDGET, NULL, NULL, NULL, NULL, ctx->test_declarations,
                               &include_scope);
            free(source);
            if (!cbm_pipeline_test_extraction_ok(ctx, files[i].language, result)) {
                cbm_free_result(result);
                return CBM_PIPELINE_ABORT_PRESERVE_DB;
            }
            if (!result) {
                errors++;
                continue;
            }
            result_owned = true;
        }

        if (!cbm_pipeline_test_result_ok(ctx, result)) {
            if (result_owned) {
                cbm_free_result(result);
            }
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }

        if (result->usages.count == 0 && result->throws.count == 0 && result->rw.count == 0) {
            if (result_owned) {
                cbm_free_result(result);
            }
            continue;
        }

        const char **imp_keys = NULL;
        const char **imp_vals = NULL;
        int imp_count = 0;
        build_import_map(ctx, rel, result, &imp_keys, &imp_vals, &imp_count, files[i].language);

        char *module_qn = cbm_pipeline_fqn_module_dir(ctx->project_name, rel,
                                                      pu_module_is_dir(files[i].language));

        cbm_registry_caller_file_begin(ctx->gbuf, rel);
        usage_resolved += resolve_usage_edges(ctx, result, rel, module_qn, imp_keys, imp_vals,
                                              imp_count, files[i].language, site_memo);
        throw_resolved += resolve_throw_edges(ctx, result, rel, module_qn, imp_keys, imp_vals,
                                              imp_count, files[i].language);
        rw_resolved += resolve_rw_edges(ctx, result, rel, module_qn, imp_keys, imp_vals, imp_count,
                                        files[i].language);
        cbm_registry_caller_file_end();

        free(module_qn);
        free_import_map(imp_keys, imp_vals, imp_count);
        if (result_owned) {
            cbm_free_result(result);
        }
    }

    cbm_log_info("pass.done", "pass", "usages", "usage", itoa_log(usage_resolved), "throws",
                 itoa_log(throw_resolved), "rw", itoa_log(rw_resolved), "errors", itoa_log(errors));
    return 0;
}
