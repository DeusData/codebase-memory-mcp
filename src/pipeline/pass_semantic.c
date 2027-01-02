/*
 * pass_semantic.c — Semantic edge passes: INHERITS, DECORATES, IMPLEMENTS.
 *
 * Operates on already-extracted nodes in the graph buffer:
 *   - INHERITS: Class/Interface → base class (from base_classes in extraction)
 *   - DECORATES: Function/Method → decorator function (from decorators in extraction)
 *   - IMPLEMENTS: Struct/Class → Interface (Go implicit + explicit base_classes + Rust impl)
 *
 * These passes re-extract files to access base_classes, decorators, and impl_traits data
 * since that information is in CBMDefinition fields, not stored in node properties JSON.
 *
 * Depends on: pass_definitions having populated the registry and graph buffer
 */
#include "foundation/constants.h"
#include "foundation/mem_core.h"
#include "foundation/str_util.h" // cbm_json_escape
#include "pipeline/pipeline.h"
#include <stdint.h>
#include "pipeline/pipeline_internal.h"
#include "pipeline/pass_lsp_cross.h" // cbm_pxc_build_import_map
#include "graph_buffer/graph_buffer.h"
#include "foundation/log.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/limits.h"
#include "cbm.h"
#include "callable_sig.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* True for languages whose module QN derives from the CONTAINING DIRECTORY
 * (Java/Go package). MUST match cbm_lang_module_is_dir() (internal/cbm/helpers.c)
 * so base-class / same-module resolution keys against the directory-based
 * def-node QNs. */
static bool ps_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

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
    char *buf = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)size + CBM_TS_LOOKAHEAD_PAD);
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

/* Build per-file import map from cached extraction result or graph buffer edges. */
static int build_import_map(cbm_pipeline_ctx_t *ctx, const char *rel_path,
                            const CBMFileResult *result, const char ***out_keys,
                            const char ***out_vals, int *out_count) {
    *out_keys = NULL;
    *out_vals = NULL;
    *out_count = 0;

    /* Fast path: build from cached extraction result (no JSON parsing) */
    if (result && result->imports.count > 0) {
        const char **keys =
            cbm_calloc(CBM_MEM_CLASS_SEMANTIC,
                       (size_t)((size_t)result->imports.count) * (sizeof(const char *)));
        const char **vals =
            cbm_calloc(CBM_MEM_CLASS_SEMANTIC,
                       (size_t)((size_t)result->imports.count) * (sizeof(const char *)));
        int count = 0;

        for (int i = 0; i < result->imports.count; i++) {
            const CBMImport *imp = &result->imports.items[i];
            /* A def's own import (#2285) binds no file-wide name: the parallel
             * driver's map (cbm_import_binds_runtime_name) skips it as well.
             * Nor does a re-export (`export { x } from './m'`). */
            if (!imp->local_name || !imp->local_name[0] || !imp->module_path ||
                imp->function_scope || !cbm_import_binds_local(imp)) {
                continue;
            }
            char *target_qn = cbm_pipeline_fqn_module(ctx->project_name, imp->module_path);
            /* An import names its target: never a node only typed rules
             * reach (cbm.h CBM_PROP_TYPED_ONLY), as in pass_pkgmap.c. */
            const cbm_gbuf_node_t *target = cbm_gbuf_find_named_by_qn(ctx->gbuf, target_qn);
            free(target_qn);
            if (!target) {
                continue;
            }
            keys[count] = cbm_mem_strdup(CBM_MEM_CLASS_SEMANTIC, imp->local_name);
            vals[count] = target->qualified_name;
            count++;
        }

        *out_keys = keys;
        *out_vals = vals;
        *out_count = count;
        return 0;
    }

    /* Slow path: scan graph buffer IMPORTS edges + parse JSON properties. Only a
     * file with no extracted import reaches it, so no def's own import does. */
    char *file_qn = cbm_pipeline_fqn_compute(ctx->project_name, rel_path, "__file__");
    const cbm_gbuf_node_t *file_node = cbm_gbuf_find_by_qn(ctx->gbuf, file_qn);
    free(file_qn);
    if (!file_node) {
        return 0;
    }

    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    int rc = cbm_gbuf_find_edges_by_source_type(ctx->gbuf, file_node->id, "IMPORTS", &edges,
                                                &edge_count);
    if (rc != 0 || edge_count == 0) {
        return 0;
    }

    const char **keys =
        cbm_calloc(CBM_MEM_CLASS_SEMANTIC, (size_t)(edge_count) * (sizeof(const char *)));
    const char **vals =
        cbm_calloc(CBM_MEM_CLASS_SEMANTIC, (size_t)(edge_count) * (sizeof(const char *)));
    int count = 0;

    for (int i = 0; i < edge_count; i++) {
        const cbm_gbuf_edge_t *e = edges[i];
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(ctx->gbuf, e->target_id);
        if (!target || !e->properties_json || strstr(e->properties_json, "\"reexport\":\"")) {
            continue;
        }

        const char *start = strstr(e->properties_json, "\"local_name\":\"");
        if (start) {
            start += strlen("\"local_name\":\"");
            const char *end = strchr(start, '"');
            if (end && end > start) {
                /* free_import_map releases every key through the memory core,
                 * so this key comes from it too, like the fast path's. */
                size_t len = (size_t)(end - start);
                char *key = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, len + SKIP_ONE);
                if (key) {
                    memcpy(key, start, len);
                    key[len] = '\0';
                    keys[count] = key;
                    vals[count] = target->qualified_name;
                    count++;
                }
            }
        }
    }

    *out_keys = keys;
    *out_vals = vals;
    *out_count = count;
    return 0;
}

static void free_import_map(const char **keys, const char **vals, int count) {
    if (keys) {
        for (int i = 0; i < count; i++) {
            cbm_free(CBM_MEM_CLASS_SEMANTIC, (void *)keys[i]);
        }
        cbm_free(CBM_MEM_CLASS_SEMANTIC, (void *)keys);
    }
    if (vals) {
        cbm_free(CBM_MEM_CLASS_SEMANTIC, (void *)vals);
    }
}

/* Resolve a class/type name through the registry. Returns borrowed QN or NULL. */
static const char *resolve_as_class(const cbm_registry_t *reg, const char *name,
                                    const char *module_qn, const char **imp_keys,
                                    const char **imp_vals, int imp_count, CBMLanguage lang) {
    cbm_resolution_t res =
        cbm_registry_resolve_base(reg, name, module_qn, imp_keys, imp_vals, imp_count, lang);
    if (!res.qualified_name || res.qualified_name[0] == '\0') {
        return NULL;
    }

    /* Verify it's a type-like container (Class/Struct/Interface/Enum/Type/Trait):
     * a base/embedded type, impl receiver, or inheritance target must resolve to
     * one of these. Struct included so Rust/Go/Swift/D `impl Trait for S` and Go
     * struct embedding resolve. */
    const char *label = cbm_registry_label_of(reg, res.qualified_name);
    if (!cbm_label_is_type_like(label)) {
        return NULL;
    }
    return res.qualified_name;
}

/* Extract decorator function name from the raw attribute/annotation text.
 * Handles the per-language surface syntaxes:
 *   Python/TS:  "@app.route('/api')"   → "app.route"
 *   Java/Kotlin:"@Override"             → "Override"
 *   C#:         "[Log]" / "[Log(...)]"  → "Log"
 *   Rust:       "#[derive(Debug)]"      → "derive"
 *               "#[allow(dead_code)]"   → "allow"
 *   PHP 8:      "#[Route('/users')]"    → "Route"
 *   Swift:      "@discardableResult"    → "discardableResult"
 *   Scala:      "@deprecated(...)"      → "deprecated"
 * Returns the leading identifier path, stopping at the first '(' or '['
 * argument list and trimming any wrapping bracket/`@`/`#` punctuation. */
static void extract_decorator_func(const char *dec, char *out, size_t outsz) {
    out[0] = '\0';
    if (!dec) {
        return;
    }
    const char *start = dec;
    /* Strip leading sigils: '@' (Py/TS/JVM/Swift/Scala), '#' + '[' (Rust/PHP8),
     * or a bare '[' (C# attribute). */
    while (*start == '@' || *start == '#' || *start == '[' || *start == ' ') {
        start++;
    }
    /* The name ends at the first argument list ('(' or '[') or wrapper ']'. */
    size_t len = 0;
    while (start[len] && start[len] != '(' && start[len] != '[' && start[len] != ']' &&
           start[len] != ' ' && start[len] != ',') {
        len++;
    }
    if (len == 0 || len >= outsz) {
        return;
    }
    memcpy(out, start, len);
    out[len] = '\0';
}

/* ── Go-style implicit interface satisfaction ─────────────────── */

/* Check if file_path ends with a suffix. */
static bool fp_ends_with(const char *fp, const char *suffix) {
    if (!fp || !suffix) {
        return false;
    }
    size_t fplen = strlen(fp);
    size_t sflen = strlen(suffix);
    return fplen >= sflen && strcmp(fp + fplen - sflen, suffix) == 0;
}

/* Info about one interface method (name + node ID). */
typedef struct {
    const char *name;
    int64_t id;
} go_imethod_t;

/* Check if class has all interface methods and create IMPLEMENTS + OVERRIDE edges. */
static int check_go_class_implements(cbm_pipeline_ctx_t *ctx, const cbm_gbuf_node_t *cls,
                                     const cbm_gbuf_node_t *iface, const go_imethod_t *imethods,
                                     int im_count) {
    if (!cls->file_path || !cls->qualified_name) {
        return 0;
    }
    if (!fp_ends_with(cls->file_path, ".go")) {
        return 0;
    }
    /* Resolve the struct's methods two ways and use whichever finds them:
     *   (a) the struct's DEFINES_METHOD edges, matched by method NAME — the real
     *       pipeline path. Go method QNs are receiver-qualified since #1913
     *       ("pkg.Circle.Area"), so (b) matches them as well, but the edges
     *       stay the primary join; and
     *   (b) the reconstructed QN "<ClassQN>.<methodName>" — used by tests and any
     *       extractor that does emit class-qualified method QNs without
     *       DEFINES_METHOD edges from the class. */
    const cbm_gbuf_edge_t **cls_dm = NULL;
    int cls_dm_count = 0;
    cbm_gbuf_find_edges_by_source_type(ctx->gbuf, cls->id, "DEFINES_METHOD", &cls_dm,
                                       &cls_dm_count);

    char prefix[CBM_SZ_512];
    snprintf(prefix, sizeof(prefix), "%s.", cls->qualified_name);

    /* For each interface method, find the matching struct method node. */
    const cbm_gbuf_node_t *matched[CBM_SZ_128];
    for (int m = 0; m < im_count; m++) {
        const cbm_gbuf_node_t *found = NULL;
        /* (a) DEFINES_METHOD edge by name */
        for (int d = 0; d < cls_dm_count; d++) {
            const cbm_gbuf_node_t *cm = cbm_gbuf_find_by_id(ctx->gbuf, cls_dm[d]->target_id);
            if (cm && cm->name && strcmp(cm->name, imethods[m].name) == 0 &&
                cbm_gbuf_node_name_lookup(cm)) {
                found = cm;
                break;
            }
        }
        /* (b) reconstructed "<ClassQN>.<methodName>" */
        if (!found) {
            char method_qn[CBM_SZ_512];
            snprintf(method_qn, sizeof(method_qn), "%s%s", prefix, imethods[m].name);
            found = cbm_gbuf_find_by_qn(ctx->gbuf, method_qn);
            if (found && !cbm_gbuf_node_name_lookup(found)) {
                found = NULL; /* by name: as if a node only typed rules reach were absent */
            }
        }
        if (!found) {
            return 0; /* struct does not satisfy the interface */
        }
        matched[m] = found;
    }
    /* Satisfaction is decided by method names: a type only typed rules reach
     * (cbm.h CBM_PROP_TYPED_ONLY) is as if absent, on either side. Asked once
     * the names matched: the loop above has no effect, so the answer is the
     * same, and the scan of the properties runs only for a match. */
    if (!cbm_gbuf_node_name_lookup(cls) || !cbm_gbuf_node_name_lookup(iface)) {
        return 0;
    }
    cbm_gbuf_insert_edge(ctx->gbuf, cls->id, iface->id, "IMPLEMENTS", "{}");
    int edges = SKIP_ONE;
    for (int m = 0; m < im_count; m++) {
        cbm_gbuf_insert_edge(ctx->gbuf, matched[m]->id, imethods[m].id, "OVERRIDE", "{}");
        edges++;
    }
    return edges;
}

/* ── Method-name index over the concrete types ────────────────────
 *
 * Checking every interface against every struct and named type is
 * interfaces x types work: the scaling lane measured it at 4.00x per 2x corpus
 * (2026-09-17). A type can only satisfy an interface if it supplies EVERY
 * method name, so it is in the candidate list of each of those names: checking
 * just the shortest such list, in the original order, runs exactly the checks
 * that can succeed, in exactly the order they ran before -- the edges and their
 * insertion order are unchanged. A type supplies a name by either lookup
 * check_go_class_implements uses: a DEFINES_METHOD edge to a node of that name,
 * or a node whose QN is "<TypeQN>.<name>". */
typedef struct {
    int *items; /* ascending type indices, no duplicates once sealed */
    int count;
    int cap;
} go_type_list_t;

typedef struct {
    CBMHashTable *by_name;    /* method name (borrowed) -> go_type_list_t* */
    CBMHashTable *type_by_qn; /* type QN (borrowed) -> (void *)(index + 1) */
} go_method_index_t;

static void go_index_add(go_method_index_t *ix, const char *name, int type_index) {
    go_type_list_t *list = cbm_ht_get(ix->by_name, name);
    if (!list) {
        list = cbm_calloc(CBM_MEM_CLASS_SEMANTIC, sizeof(*list));
        if (!list) {
            return;
        }
        cbm_ht_set(ix->by_name, name, list);
    }
    if (list->count > 0 && list->items[list->count - 1] == type_index) {
        return;
    }
    if (list->count == list->cap) {
        int cap = list->cap ? list->cap * PAIR_LEN : CBM_SZ_4;
        int *grown = cbm_realloc(CBM_MEM_CLASS_SEMANTIC, list->items, (size_t)cap * sizeof(int));
        if (!grown) {
            return;
        }
        list->items = grown;
        list->cap = cap;
    }
    list->items[list->count++] = type_index;
}

static void go_index_visit_node(const cbm_gbuf_node_t *node, void *userdata) {
    go_method_index_t *ix = userdata;
    if (!cbm_gbuf_node_name_lookup(node)) {
        return; /* method names are matched here: never a node only typed rules reach */
    }
    const char *qn = node->qualified_name;
    /* Last '.' of the base QN (a callable identity suffix never holds one). */
    const char *dot = NULL;
    size_t base_len = cbm_qn_callable_base_len_named(qn, node->name);
    for (size_t i = 0; qn && i < base_len; i++) {
        if (qn[i] == '.') {
            dot = qn + i;
        }
    }
    if (!dot || dot == qn || !dot[SKIP_ONE]) {
        return;
    }
    char parent[CBM_SZ_512];
    size_t len = (size_t)(dot - qn);
    if (len >= sizeof(parent)) {
        return; /* longer than the lookup buffer check_go_class_implements builds */
    }
    memcpy(parent, qn, len);
    parent[len] = '\0';
    void *slot = cbm_ht_get(ix->type_by_qn, parent);
    if (slot) {
        go_index_add(ix, dot + SKIP_ONE, (int)((intptr_t)slot - SKIP_ONE));
    }
}

static int cmp_int_asc(const void *a, const void *b) {
    int x = *(const int *)a;
    int y = *(const int *)b;
    return (x > y) - (x < y);
}

static void go_index_seal_list(const char *key, void *val, void *userdata) {
    (void)key;
    (void)userdata;
    go_type_list_t *list = val;
    if (list->count < PAIR_LEN) {
        return;
    }
    qsort(list->items, (size_t)list->count, sizeof(int), cmp_int_asc);
    int out = SKIP_ONE;
    for (int i = SKIP_ONE; i < list->count; i++) {
        if (list->items[i] != list->items[out - SKIP_ONE]) {
            list->items[out++] = list->items[i];
        }
    }
    list->count = out;
}

static void go_index_free_list(const char *key, void *val, void *userdata) {
    (void)key;
    (void)userdata;
    go_type_list_t *list = val;
    cbm_free(CBM_MEM_CLASS_SEMANTIC, list->items);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, list);
}

/* An update holds the unchanged files' nodes as stand-ins without their edges
 * (pipeline_incremental.c): a kept interface has no methods there, so no
 * re-created type could satisfy it. Load the DEFINES_METHOD edges of every
 * kept Go interface as read-only stand-in edges first. Kept types need
 * nothing: their methods are found by QN (go_index_visit_node). A no-op in a
 * full build. Returns false on failure. */
static bool go_load_kept_interfaces(cbm_pipeline_ctx_t *ctx, const cbm_gbuf_node_t **ifaces,
                                    int iface_count) {
    if (!ctx->load_standin_edges || iface_count == 0) {
        return true;
    }
    int64_t *kept = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)iface_count * sizeof(*kept));
    if (!kept) {
        return false;
    }
    int n = 0;
    for (int i = 0; i < iface_count; i++) {
        const cbm_gbuf_node_t *iface = ifaces[i];
        if (iface->id > ctx->standin_max_id || !iface->file_path ||
            !fp_ends_with(iface->file_path, ".go")) {
            continue;
        }
        const cbm_gbuf_edge_t **dm = NULL;
        int dm_count = 0;
        cbm_gbuf_find_edges_by_source_type(ctx->gbuf, iface->id, "DEFINES_METHOD", &dm, &dm_count);
        if (dm_count == 0) {
            kept[n++] = iface->id;
        }
    }
    static const char *const types[] = {"DEFINES_METHOD", NULL};
    bool ok = n == 0 || ctx->load_standin_edges(ctx->standin_ud, ctx->gbuf, types, kept, n) >= 0;
    cbm_free(CBM_MEM_CLASS_SEMANTIC, kept);
    return ok;
}

int cbm_pipeline_implements_go(cbm_pipeline_ctx_t *ctx) {
    int edge_count = 0;

    /* Find all Interface nodes */
    const cbm_gbuf_node_t **ifaces = NULL;
    int iface_count = 0;
    if (cbm_gbuf_find_by_label(ctx->gbuf, "Interface", &ifaces, &iface_count) != 0) {
        return 0;
    }
    if (!go_load_kept_interfaces(ctx, ifaces, iface_count)) {
        /* Implementations of kept interfaces would go missing: the repair declines. */
        ctx->standin_failed = true;
        cbm_log_warn("pass.implements_go.standin_failed", "interfaces", itoa_log(iface_count));
    }

    /* Find candidate concrete types. In Go the type that satisfies an interface
     * is a struct (now labelled "Struct") or a named type (labelled "Class"); both
     * sets are checked. Each call returns a borrowed internal array (no free). */
    const cbm_gbuf_node_t **classes = NULL;
    int class_count = 0;
    cbm_gbuf_find_by_label(ctx->gbuf, "Class", &classes, &class_count);
    const cbm_gbuf_node_t **structs = NULL;
    int struct_count = 0;
    cbm_gbuf_find_by_label(ctx->gbuf, "Struct", &structs, &struct_count);
    if (class_count == 0 && struct_count == 0) {
        return 0;
    }

    /* Candidate index (see go_method_index_t). Type index t is the position in
     * the original iteration order: structs first, then classes. */
    int type_count = struct_count + class_count;
    const cbm_gbuf_node_t **types =
        cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)type_count * sizeof(*types));
    go_method_index_t ix = {
        .by_name = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)CBM_SZ_1K),
        .type_by_qn = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)type_count),
    };
    bool indexed = types && ix.by_name && ix.type_by_qn;
    if (indexed) {
        for (int c = 0; c < struct_count; c++) {
            types[c] = structs[c];
        }
        for (int c = 0; c < class_count; c++) {
            types[struct_count + c] = classes[c];
        }
        for (int t = 0; t < type_count; t++) {
            if (types[t]->qualified_name) {
                cbm_ht_set(ix.type_by_qn, types[t]->qualified_name,
                           (void *)(intptr_t)(t + SKIP_ONE));
            }
            const cbm_gbuf_edge_t **tdm = NULL;
            int tdm_count = 0;
            cbm_gbuf_find_edges_by_source_type(ctx->gbuf, types[t]->id, "DEFINES_METHOD", &tdm,
                                               &tdm_count);
            for (int d = 0; d < tdm_count; d++) {
                const cbm_gbuf_node_t *cm = cbm_gbuf_find_by_id(ctx->gbuf, tdm[d]->target_id);
                if (cm && cm->name && cbm_gbuf_node_name_lookup(cm)) {
                    go_index_add(&ix, cm->name, t);
                }
            }
        }
        cbm_gbuf_foreach_node(ctx->gbuf, go_index_visit_node, &ix);
        cbm_ht_foreach(ix.by_name, go_index_seal_list, NULL);
    }

    for (int i = 0; i < iface_count; i++) {
        const cbm_gbuf_node_t *iface = ifaces[i];
        if (!iface->file_path || !fp_ends_with(iface->file_path, ".go")) {
            continue;
        }

        /* Get interface methods via DEFINES_METHOD edges */
        const cbm_gbuf_edge_t **dm_edges = NULL;
        int dm_count = 0;
        if (cbm_gbuf_find_edges_by_source_type(ctx->gbuf, iface->id, "DEFINES_METHOD", &dm_edges,
                                               &dm_count) != 0 ||
            dm_count == 0) {
            continue;
        }

        /* Collect interface method info */
        go_imethod_t imethods[CBM_SZ_128];
        int im_count = 0;
        for (int j = 0; j < dm_count && im_count < CBM_SZ_128; j++) {
            const cbm_gbuf_node_t *m = cbm_gbuf_find_by_id(ctx->gbuf, dm_edges[j]->target_id);
            if (m && m->name && cbm_gbuf_node_name_lookup(m)) { /* matched by name */
                imethods[im_count++] = (go_imethod_t){m->name, m->id};
            }
        }
        if (im_count == 0) {
            continue;
        }

        if (!indexed) {
            /* Index unavailable (allocation failure): the full scan. */
            for (int c = 0; c < struct_count; c++) {
                edge_count += check_go_class_implements(ctx, structs[c], iface, imethods, im_count);
            }
            for (int c = 0; c < class_count; c++) {
                edge_count += check_go_class_implements(ctx, classes[c], iface, imethods, im_count);
            }
            continue;
        }
        /* Only the types that supply the interface's rarest method name. */
        const go_type_list_t *shortest = NULL;
        bool missing = false;
        for (int m = 0; m < im_count; m++) {
            const go_type_list_t *list = cbm_ht_get(ix.by_name, imethods[m].name);
            if (!list || list->count == 0) {
                missing = true; /* no type supplies this name: none can satisfy */
                break;
            }
            if (!shortest || list->count < shortest->count) {
                shortest = list;
            }
        }
        if (missing || !shortest) {
            continue;
        }
        for (int k = 0; k < shortest->count; k++) {
            edge_count += check_go_class_implements(ctx, types[shortest->items[k]], iface, imethods,
                                                    im_count);
        }
    }
    if (ix.by_name) {
        cbm_ht_foreach(ix.by_name, go_index_free_list, NULL);
        cbm_ht_free(ix.by_name);
    }
    cbm_ht_free(ix.type_by_qn);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, types);
    return edge_count;
}

/* Build the QN of the synthetic node that stands in for an external/stdlib
 * decorator whose target is not a local symbol (Rust `#[derive(Debug)]`, Swift
 * `@discardableResult`, Scala `@deprecated`, Python `@cache`, Java `@Override`,
 * ...).  Namespaced with `<decorator:` so it can never collide with a real
 * symbol and so all uses of the same decorator name across a project dedupe to
 * one node by QN. */
static void synth_decorator_qn(const char *func_name, char *out, size_t outsz) {
    snprintf(out, outsz, "<decorator:%s>", func_name);
}

/* Process INHERITS + DECORATES edges for one definition. */
/* Resolve one decorator and create DECORATES edge. */
static void resolve_decorator(cbm_pipeline_ctx_t *ctx, const cbm_gbuf_node_t *node,
                              const char *decorator, const char *module_qn, const char **imp_keys,
                              const char **imp_vals, int imp_count, int *count, CBMLanguage lang) {
    char func_name[CBM_SZ_256];
    extract_decorator_func(decorator, func_name, sizeof(func_name));
    if (func_name[0] == '\0') {
        return;
    }
    cbm_resolution_t res = cbm_registry_resolve_lang(ctx->registry, func_name, module_qn, imp_keys,
                                                     imp_vals, imp_count, lang);
    if ((!res.qualified_name || res.qualified_name[0] == '\0') && !strchr(func_name, '.')) {
        /* C# attributes are referenced by their short name (`[Log]`) but declared
         * with the conventional `Attribute` suffix (`class LogAttribute`).  Retry
         * with the suffix appended so the declaration resolves. */
        char with_suffix[CBM_SZ_256];
        int wn = snprintf(with_suffix, sizeof(with_suffix), "%sAttribute", func_name);
        if (wn > 0 && (size_t)wn < sizeof(with_suffix)) {
            res = cbm_registry_resolve_lang(ctx->registry, with_suffix, module_qn, imp_keys,
                                            imp_vals, imp_count, lang);
        }
    }
    const cbm_gbuf_node_t *dec = NULL;
    if (res.qualified_name && res.qualified_name[0] != '\0') {
        dec = cbm_gbuf_find_by_qn(ctx->gbuf, res.qualified_name);
    }
    /* A qualified Rust proc-macro path can collide with the decorated
     * function's own name: resolving `#[tokio::main]` from module `main`
     * may fall back from `tokio::main` to same-module `main`.  That is not a
     * local decorator target (and the self-edge is discarded below), so keep
     * the full external spelling by materialising the synthetic decorator. */
    if (dec && dec->id == node->id && decorator[0] == '#' && decorator[1] == '[' &&
        strstr(func_name, "::")) {
        dec = NULL;
    }
    if (!dec) {
        /* The decorator target is not a local symbol (external attribute /
         * stdlib annotation / proc-macro derive).  Materialise a synthetic
         * "Decorator" node so the DECORATES relation is still recorded.
         * Upsert dedupes by QN, so every use of the same decorator name shares
         * one node (one extra node per distinct external decorator, project-
         * wide).  Created in the single-threaded semantic pass, so direct
         * ctx->gbuf mutation is safe here (mirrors pass_route_nodes). */
        char syn_qn[CBM_SZ_512];
        synth_decorator_qn(func_name, syn_qn, sizeof(syn_qn));
        int64_t syn_id =
            cbm_gbuf_upsert_node(ctx->gbuf, "Decorator", func_name, syn_qn, "", 0, 0, "{}");
        if (syn_id != 0) {
            dec = cbm_gbuf_find_by_qn(ctx->gbuf, syn_qn);
        }
    }
    if (dec && node->id != dec->id) {
        /* Decorator source text can contain quotes and raw newlines — escape
         * it or the edge properties JSON is malformed (twin of the parallel
         * path in pass_parallel.c). */
        char esc_dec[CBM_SZ_256];
        cbm_json_escape(esc_dec, sizeof(esc_dec), decorator);
        char props[CBM_SZ_512];
        snprintf(props, sizeof(props), "{\"decorator\":\"%s\"}", esc_dec);
        cbm_gbuf_insert_edge(ctx->gbuf, node->id, dec->id, "DECORATES", props);
        /* Ensure a reference edge exists so the decorator appears in usage queries
         * without being misclassified as a real call by downstream passes. */
        cbm_gbuf_insert_edge(ctx->gbuf, node->id, dec->id, "USAGE", "{}");
        (*count)++;
    }
}

static const cbm_gbuf_node_t *sem_resolve_base(const cbm_pipeline_ctx_t *ctx,
                                               const CBMDefinition *def, int b,
                                               const cbm_base_scope_t *scope) {
    const char *name = def->base_classes[b];
    if (cbm_pipeline_php_vendor_bound(scope->php_vendor, name)) {
        return NULL;
    }
    /* `class Item extends Base` beside a class Base, both inside Outer. */
    if (scope->lang == CBM_LANG_JAVA || scope->lang == CBM_LANG_KOTLIN) {
        const char *nested =
            cbm_registry_nested_type(ctx->registry, name, def->qualified_name, scope->module_qn);
        if (nested) {
            return cbm_gbuf_find_by_qn(ctx->gbuf, nested);
        }
    }
    /* A fully named PHP base (#3124) or Java import (#1233) may have no
     * project target. Never replace it with a short-name guess. */
    const cbm_gbuf_node_t *bound = NULL;
    if (cbm_pipeline_php_base_type(ctx->gbuf, def, b, &bound) ||
        (scope->lang == CBM_LANG_JAVA &&
         cbm_pipeline_java_imported_base(ctx->gbuf, ctx->project_name, scope->imports, name,
                                         &bound))) {
        return bound;
    }
    /* An earlier sibling in a Python class body shadows imported names. */
    const char *qn = cbm_registry_resolve_python_class_body_base(
        ctx->registry, ctx->gbuf, def->qualified_name, name, scope->lang);
    if (!qn) {
        qn = resolve_as_class(ctx->registry, name, scope->module_qn, scope->imp_keys,
                              scope->imp_vals, scope->imp_count, scope->lang);
        if (!qn || cbm_python_external_base_contradicts(scope->lang, scope->imports, name, qn,
                                                        ctx->gbuf, ctx->project_name, scope->rel)) {
            return NULL;
        }
    }
    return cbm_gbuf_find_by_qn(ctx->gbuf, qn);
}

int cbm_semantic_base_edges(const cbm_pipeline_ctx_t *ctx, cbm_gbuf_t *edges,
                            const CBMDefinition *def, const cbm_gbuf_node_t *node,
                            const cbm_base_scope_t *scope) {
    int count = 0;
    for (int b = 0; def->base_classes && def->base_classes[b]; b++) {
        const cbm_gbuf_node_t *base = sem_resolve_base(ctx, def, b, scope);
        if (base && node->id != base->id) {
            cbm_gbuf_insert_edge(edges, node->id, base->id, cbm_semantic_base_edge_type(base),
                                 "{}");
            count++;
        }
    }
    return count;
}

static void sem_process_def_edges(cbm_pipeline_ctx_t *ctx, const CBMDefinition *def,
                                  const cbm_base_scope_t *scope, int *inherits_count,
                                  int *decorates_count) {
    if (!def->qualified_name) {
        return;
    }
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(ctx->gbuf, def->qualified_name);
    if (!node) {
        return;
    }
    *inherits_count += cbm_semantic_base_edges(ctx, ctx->gbuf, def, node, scope);
    if (def->decorators) {
        for (int dc = 0; def->decorators[dc]; dc++) {
            resolve_decorator(ctx, node, def->decorators[dc], scope->module_qn, scope->imp_keys,
                              scope->imp_vals, scope->imp_count, decorates_count, scope->lang);
        }
    }
}

/* Get extraction result from cache or re-extract. Sets *owned=true if caller must free. */
static CBMFileResult *sem_get_or_extract(cbm_pipeline_ctx_t *ctx, int file_idx,
                                         const cbm_file_info_t *fi, bool *owned) {
    *owned = false;
    if (ctx->result_cache && ctx->result_cache[file_idx]) {
        return ctx->result_cache[file_idx];
    }
    int source_len = 0;
    char *source = read_file(fi->path, &source_len);
    if (!source) {
        if (source_len != 0) {
            (void)cbm_pipeline_test_extraction_ok(ctx, fi->language, NULL);
        }
        return NULL;
    }
    CBMIncludeScope include_scope = cbm_pipeline_include_scope(ctx);
    CBMFileResult *r =
        cbm_pipeline_test_force_extract_null(ctx, fi->language)
            ? NULL
            : cbm_extract_file_ex_with_tests(source, source_len, fi->language, ctx->project_name,
                                             fi->rel_path, CBM_EXTRACT_BUDGET, NULL, NULL, NULL,
                                             NULL, ctx->test_declarations, &include_scope);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, source);
    (void)cbm_pipeline_test_extraction_ok(ctx, fi->language, r);
    if (r) {
        *owned = true;
    }
    return r;
}

void cbm_semantic_impl_trait_edge(cbm_gbuf_t *edges, const cbm_gbuf_node_t *type,
                                  const cbm_gbuf_node_t *trait, const char *rel) {
    if (!rel || !type->file_path || strcmp(type->file_path, rel) == 0) {
        cbm_gbuf_insert_edge(edges, type->id, trait->id, "IMPLEMENTS", "{}");
        return;
    }
    /* An escape writes up to six bytes for one; a path cut short would name
     * another file, so the buffer holds the whole of it. */
    static const char head[] = "{\"impl_file\":\"";
    static const char tail[] = "\"}";
    size_t cap = sizeof(head) + (strlen(rel) * strlen("\\u0000")) + sizeof(tail);
    char *props = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, cap);
    if (!props) {
        cbm_gbuf_insert_edge(edges, type->id, trait->id, "IMPLEMENTS", "{}");
        return;
    }
    memcpy(props, head, sizeof(head));
    size_t at = sizeof(head) - SKIP_ONE;
    at += (size_t)cbm_json_escape(props + at, (int)(cap - at), rel);
    memcpy(props + at, tail, sizeof(tail));
    cbm_gbuf_insert_edge(edges, type->id, trait->id, "IMPLEMENTS", props);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, props);
}

/* Resolve Rust impl traits for the extraction results of one file, `rel`. */
static int resolve_impl_traits(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                               const char *rel, const char *module_qn, const char **imp_keys,
                               const char **imp_vals, int imp_count) {
    int count = 0;
    for (int t = 0; t < result->impl_traits.count; t++) {
        CBMImplTrait *it = &result->impl_traits.items[t];
        if (!it->trait_name || !it->struct_name) {
            continue;
        }
        const char *trait_qn = resolve_as_class(ctx->registry, it->trait_name, module_qn, imp_keys,
                                                imp_vals, imp_count, CBM_LANG_RUST);
        if (!trait_qn) {
            continue;
        }
        const char *struct_qn = resolve_as_class(ctx->registry, it->struct_name, module_qn,
                                                 imp_keys, imp_vals, imp_count, CBM_LANG_RUST);
        if (!struct_qn) {
            continue;
        }
        const cbm_gbuf_node_t *tn = cbm_gbuf_find_by_qn(ctx->gbuf, trait_qn);
        const cbm_gbuf_node_t *sn = cbm_gbuf_find_by_qn(ctx->gbuf, struct_qn);
        if (tn && sn && tn->id != sn->id) {
            cbm_semantic_impl_trait_edge(ctx->gbuf, sn, tn, rel);
            count++;
        }
    }
    return count;
}

int cbm_pipeline_pass_semantic(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                               int file_count) {
    cbm_log_info("pass.start", "pass", "semantic", "files", itoa_log(file_count));

    int inherits_count = 0;
    int decorates_count = 0;
    int implements_count = 0;
    int errors = 0;

    for (int i = 0; i < file_count; i++) {
        if (cbm_pipeline_check_cancel(ctx)) {
            return CBM_NOT_FOUND;
        }

        const char *rel = files[i].rel_path;

        bool result_owned = false;
        CBMFileResult *result = sem_get_or_extract(ctx, i, &files[i], &result_owned);
        if (!result) {
            if (atomic_load(&ctx->test_declarations_failed)) {
                return CBM_PIPELINE_ABORT_PRESERVE_DB;
            }
            errors++;
            continue;
        }

        if (!cbm_pipeline_test_result_ok(ctx, result)) {
            if (result_owned) {
                cbm_free_result(result);
            }
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }

        /* Build import map for resolution */
        const char **imp_keys = NULL;
        const char **imp_vals = NULL;
        int imp_count = 0;
        /* JS/TS: the map that the parallel route takes. The one built here reads a path
         * (`./types`) as a name, so a renamed base class was looked for by its new name. */
        const CBMLanguage lang = files[i].language;
        const bool script =
            lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX;
        if (script) {
            cbm_pxc_build_import_map(ctx->gbuf, ctx->python_packages, ctx->project_name, rel, lang,
                                     result, &imp_keys, &imp_vals, &imp_count);
        } else {
            build_import_map(ctx, rel, result, &imp_keys, &imp_vals, &imp_count);
        }
        cbm_php_vendor_names_t php_vendor;
        cbm_pipeline_php_vendor_names_build(ctx->gbuf, ctx->project_name, rel, result, &php_vendor);

        char *module_qn = cbm_pipeline_fqn_module_dir(ctx->project_name, rel,
                                                      ps_module_is_dir(files[i].language));

        /* ── INHERITS + DECORATES from definitions ──────────────── */
        cbm_registry_caller_file_begin(ctx->gbuf, rel);
        const cbm_base_scope_t scope = {
            &result->imports, rel,      files[i].language, module_qn,
            imp_keys,         imp_vals, imp_count,         &php_vendor,
        };
        for (int d = 0; d < result->defs.count; d++) {
            sem_process_def_edges(ctx, &result->defs.items[d], &scope, &inherits_count,
                                  &decorates_count);
        }

        /* ── IMPLEMENTS from impl_traits (Rust) ─────────────────── */
        implements_count +=
            resolve_impl_traits(ctx, result, rel, module_qn, imp_keys, imp_vals, imp_count);
        cbm_registry_caller_file_end();

        free(module_qn);
        cbm_pipeline_php_vendor_names_free(&php_vendor);
        if (script) {
            cbm_pxc_free_import_map(imp_keys, imp_vals, imp_count);
        } else {
            free_import_map(imp_keys, imp_vals, imp_count);
        }
        if (result_owned) {
            cbm_free_result(result);
        }
    }

    /* ── Go-style implicit interface satisfaction ──────────────── */
    int go_impl = cbm_pipeline_implements_go(ctx);
    implements_count += go_impl;

    /* ── Explicit-language override detection (full graph, serial) ── */
    int overrides = cbm_pipeline_override_explicit(ctx);

    cbm_log_info("pass.done", "pass", "semantic", "inherits", itoa_log(inherits_count), "decorates",
                 itoa_log(decorates_count), "implements", itoa_log(implements_count), "overrides",
                 itoa_log(overrides), "errors", itoa_log(errors));
    return 0;
}

const char *cbm_semantic_base_edge_type(const cbm_gbuf_node_t *base_node) {
    return (base_node && base_node->label && strcmp(base_node->label, "Interface") == 0)
               ? "IMPLEMENTS"
               : "INHERITS";
}

/* ── Explicit OVERRIDE: nearest declaring ancestor (#1278) ──────────
 *
 * A method overrides the same-named method of its NEAREST ancestor that
 * declares one, not only of its direct base: `Leaf(Intermediate(Processor))`
 * with an Intermediate that redeclares nothing still binds
 * Leaf.process -> Processor.process.
 *
 * The walk is level-synchronous over explicit IMPLEMENTS/INHERITS edges:
 * level 1 is every direct base, level k+1 every not-yet-visited base of
 * level k. A method is bound to every declaring ancestor on the FIRST level
 * that has one and is not looked up further, so the edge set does not depend
 * on edge or node order (a diamond's two equally near declarations both
 * bind; its shared root binds once, via insert-edge dedup). Direct bases are
 * level 1, so every edge the direct-base-only matcher made is still made.
 * A visited set makes every ancestor enter the walk at most once: cycles and
 * self-loops in a malformed hierarchy terminate, and the level count can
 * never exceed the node count (the check below is only that invariant). */

typedef struct {
    int64_t *ids;
    int count;
    int cap;
} ovr_id_list_t;

static bool ovr_ids_push(ovr_id_list_t *list, int64_t id) {
    if (list->count == list->cap) {
        int cap = list->cap ? list->cap * 2 : 16;
        int64_t *grown =
            cbm_realloc(CBM_MEM_CLASS_SEMANTIC, list->ids, (size_t)cap * sizeof(int64_t));
        if (!grown) {
            return false;
        }
        list->ids = grown;
        list->cap = cap;
    }
    list->ids[list->count++] = id;
    return true;
}

static int ovr_cmp_id(const void *a, const void *b) {
    int64_t x = *(const int64_t *)a;
    int64_t y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

/* Sort + unique in place. */
static void ovr_ids_normalize(ovr_id_list_t *list) {
    if (list->count < 2) {
        return;
    }
    qsort(list->ids, (size_t)list->count, sizeof(int64_t), ovr_cmp_id);
    int w = 1;
    for (int r = 1; r < list->count; r++) {
        if (list->ids[r] != list->ids[w - 1]) {
            list->ids[w++] = list->ids[r];
        }
    }
    list->count = w;
}

static bool ovr_ids_has(const ovr_id_list_t *sorted, int64_t id) {
    return sorted->count > 0 &&
           bsearch(&id, sorted->ids, (size_t)sorted->count, sizeof(int64_t), ovr_cmp_id) != NULL;
}

static const char *const ovr_base_edge_types[] = {"IMPLEMENTS", "INHERITS"};
enum { OVR_BASE_EDGE_TYPE_COUNT = 2 };

/* Append every explicit base of `node` to `out`. */
static bool ovr_push_bases(const cbm_gbuf_t *gb, int64_t node, ovr_id_list_t *out) {
    for (int t = 0; t < OVR_BASE_EDGE_TYPE_COUNT; t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int n = 0;
        cbm_gbuf_find_edges_by_source_type(gb, node, ovr_base_edge_types[t], &edges, &n);
        for (int e = 0; e < n; e++) {
            if (!ovr_ids_push(out, edges[e]->target_id)) {
                return false;
            }
        }
    }
    return true;
}

/* -- Typed OVERRIDE to a member signature (TypeScript/JavaScript) --
 *
 * A member declared without a body -- an interface's, an abstract one -- is a
 * node only typed rules reach (extract_defs.c: `generated: signature` with
 * CBM_PROP_TYPED_ONLY), so the matcher (ovr_match_ancestor) treats it as absent
 * and an implementation binds past it. This rule ADDS the edge to the
 * signature, inside the matcher's own walk (ovr_class_overrides): at each
 * ancestor the walk visits, after the matcher, a class member gets an edge to
 * the same-named marked member signature of that ancestor when the member is
 * not a signature itself, the matcher had not bound it at a NEARER level, and
 * no nearer level gave it a signature edge. The nearest declaration wins:
 *  - an ordinary method nearer and a signature farther: the matcher's edge
 *    only;
 *  - a signature nearer and an ordinary method farther: both edges (the
 *    matcher is blind to the signature);
 *  - both on one level: both edges.
 * It only ever adds edges; its target is always a marked member signature (an
 * unmarked target is the matcher's; a mark without `generated: signature` is
 * never one). Its language bound: it runs only for a class in a TypeScript or
 * JavaScript file, decided once per class, and binds only a signature in such a
 * file: a class of any other language pays nothing and gets nothing.
 * Names decide, as in the matcher: of several same-named signatures of one
 * ancestor the first DEFINES_METHOD edge's binds, and one node per qualified
 * name carries a member's overloads. Static against instance: static-ness is
 * an extraction fact no graph node carries, so a static member and a same-named
 * instance signature bind each other here as the matcher binds them -- a known
 * wrong shape (test_ts_typed_calls.c ts_typed_calls_signature_override_static_known_wrong). */

/* A marked member signature: the flag first (a bit), the text only then. */
static bool ovr_is_marked_signature(const cbm_gbuf_node_t *node) {
    return node && !cbm_gbuf_node_name_lookup(node) &&
           cbm_node_props_signature(node->properties_json);
}

/* A TypeScript or JavaScript source file, by its extension. */
static bool ovr_is_ts_js_file(const char *path) {
    static const char *const exts[] = {".ts", ".tsx", ".mts", ".cts",
                                       ".js", ".jsx", ".mjs", ".cjs"};
    if (!path) {
        return false;
    }
    for (size_t i = 0; i < sizeof(exts) / sizeof(exts[0]); i++) {
        if (fp_ends_with(path, exts[i])) {
            return true;
        }
    }
    return false;
}

/* One method of the class whose overrides are looked up. */
typedef struct {
    const cbm_gbuf_node_t *node; /* NULL: nothing to match by name */
    int same_name;               /* the next method of its name, CBM_NOT_FOUND: none */
    bool signature;              /* a marked member signature */
    bool bound;                  /* the matcher bound it at a nearer level */
    bool sig_bound;              /* the signature rule did */
    bool bound_now;              /* ... at this level */
    bool sig_bound_now;
    const cbm_gbuf_node_t *found;     /* at one ancestor: the first method of its name */
    const cbm_gbuf_node_t *sig_found; /* ... and the first marked signature */
} ovr_member_t;

typedef struct {
    ovr_id_list_t visited; /* sorted */
    ovr_id_list_t level;
    ovr_id_list_t next;
    ovr_member_t *members;
    int members_cap;
    CBMHashTable *names; /* name -> 1 + index of the first member of it */
} ovr_walk_t;

#ifdef CBM_ENABLE_TEST_SEAMS
static _Thread_local uint64_t g_ovr_match_work;
#define OVR_MATCH_WORK() (g_ovr_match_work++)
uint64_t cbm_test_override_match_work(void) {
    return g_ovr_match_work;
}
#else
#define OVR_MATCH_WORK() ((void)0)
#endif

/* Bind each still-unbound method of the class to the same-named methods of one
 * ancestor; of several the first DEFINES_METHOD edge's counts. Marks only this
 * level: its bindings are committed by the caller after the whole level ran, so
 * equally near declarations all bind. Matched by name: a node only typed rules
 * reach (cbm.h CBM_PROP_TYPED_ONLY) is on neither side, as if absent -- the
 * method goes on to the next level and binds there. With `signatures` the rule
 * above follows, on the same lookup. One lookup per method of the ancestor. */
static int ovr_match_ancestor(cbm_gbuf_t *gb, ovr_walk_t *w, int count, bool signatures,
                              int64_t ancestor) {
    const cbm_gbuf_edge_t **base_dm = NULL;
    int base_dm_count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, ancestor, "DEFINES_METHOD", &base_dm, &base_dm_count);
    for (int c = 0; c < count; c++) {
        OVR_MATCH_WORK();
        w->members[c].found = NULL;
        w->members[c].sig_found = NULL;
    }
    for (int b = 0; b < base_dm_count; b++) {
        OVR_MATCH_WORK();
        const cbm_gbuf_node_t *bm = cbm_gbuf_find_by_id(gb, base_dm[b]->target_id);
        int c = bm && bm->name ? (int)(intptr_t)cbm_ht_get(w->names, bm->name) - SKIP_ONE
                               : CBM_NOT_FOUND;
        bool named = c >= 0 && cbm_gbuf_node_name_lookup(bm);
        if (c < 0 || (!named && !(signatures && ovr_is_marked_signature(bm) &&
                                  ovr_is_ts_js_file(bm->file_path)))) {
            continue;
        }
        for (; c >= 0; c = w->members[c].same_name) {
            OVR_MATCH_WORK();
            ovr_member_t *m = &w->members[c];
            const cbm_gbuf_node_t **found = named ? &m->found : &m->sig_found;
            if (!*found && m->node->id != bm->id) {
                *found = bm;
            }
        }
    }
    int created = 0;
    for (int c = 0; c < count; c++) {
        ovr_member_t *m = &w->members[c];
        if (m->found && !m->bound && cbm_gbuf_node_name_lookup(m->node)) {
            cbm_gbuf_insert_edge(gb, m->node->id, m->found->id, "OVERRIDE", "{}");
            m->bound_now = true;
            created++;
        }
    }
    for (int c = 0; signatures && c < count; c++) {
        ovr_member_t *m = &w->members[c];
        if (m->sig_found && !m->bound && !m->sig_bound && !m->signature) {
            cbm_gbuf_insert_edge(gb, m->node->id, m->sig_found->id, "OVERRIDE", "{}");
            m->sig_bound_now = true;
            created++;
        }
    }
    return created;
}

static void ovr_walk_free(ovr_walk_t *w) {
    cbm_free(CBM_MEM_CLASS_SEMANTIC, w->visited.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, w->level.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, w->next.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, w->members);
    cbm_ht_free(w->names);
}

/* The class's methods, with their names indexed; methods of one name are chained
 * in order. False when out of memory. */
static bool ovr_walk_set_members(cbm_gbuf_t *gb, ovr_walk_t *w, const cbm_gbuf_edge_t **cls_dm,
                                 int n) {
    if (n > w->members_cap) {
        ovr_member_t *grown =
            cbm_realloc(CBM_MEM_CLASS_SEMANTIC, w->members, (size_t)n * sizeof(*grown));
        if (!grown) {
            return false;
        }
        w->members = grown;
        w->members_cap = n;
    }
    cbm_ht_free(w->names);
    w->names = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)n);
    if (!w->names) {
        return false;
    }
    for (int c = n - SKIP_ONE; c >= 0; c--) {
        const cbm_gbuf_node_t *cm = cbm_gbuf_find_by_id(gb, cls_dm[c]->target_id);
        cm = cm && cm->name ? cm : NULL;
        w->members[c] = (ovr_member_t){.node = cm, .same_name = CBM_NOT_FOUND};
        if (cm) {
            w->members[c].signature = ovr_is_marked_signature(cm);
            w->members[c].same_name = (int)(intptr_t)cbm_ht_get(w->names, cm->name) - SKIP_ONE;
            cbm_ht_set(w->names, cm->name, (void *)(intptr_t)(c + SKIP_ONE));
        }
    }
    return true;
}

/* Drop from `next` every id already visited, then add the rest to visited. */
static bool ovr_walk_advance(ovr_walk_t *w) {
    ovr_ids_normalize(&w->next);
    w->level.count = 0;
    for (int i = 0; i < w->next.count; i++) {
        int64_t id = w->next.ids[i];
        if (!ovr_ids_has(&w->visited, id) && !ovr_ids_push(&w->level, id)) {
            return false;
        }
    }
    for (int i = 0; i < w->level.count; i++) {
        if (!ovr_ids_push(&w->visited, w->level.ids[i])) {
            return false;
        }
    }
    ovr_ids_normalize(&w->visited);
    w->next.count = 0;
    return true;
}

/* All OVERRIDE edges of one class: walk its ancestors level by level until
 * every method is bound or the ancestors run out. With `signatures` (a class
 * in a TypeScript/JavaScript file) the signature rule above runs at each
 * ancestor the walk visits, after the matcher; the walk's extent and the
 * matcher's answers are the same either way. */
static int ovr_class_overrides(cbm_gbuf_t *gb, int64_t cls_id, ovr_walk_t *w, bool signatures) {
    const cbm_gbuf_edge_t **cls_dm = NULL;
    int cls_dm_count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, cls_id, "DEFINES_METHOD", &cls_dm, &cls_dm_count);
    if (cls_dm_count == 0 || !ovr_walk_set_members(gb, w, cls_dm, cls_dm_count)) {
        return 0;
    }
    w->visited.count = 0;
    w->next.count = 0;
    if (!ovr_ids_push(&w->visited, cls_id) || !ovr_push_bases(gb, cls_id, &w->next) ||
        !ovr_walk_advance(w)) {
        return 0;
    }
    int created = 0;
    int unbound = cls_dm_count;
    const int max_levels = cbm_gbuf_node_count(gb); /* invariant, never reached */
    for (int depth = 0; w->level.count > 0 && unbound > 0 && depth < max_levels; depth++) {
        for (int i = 0; i < w->level.count; i++) {
            created += ovr_match_ancestor(gb, w, cls_dm_count, signatures, w->level.ids[i]);
            if (!ovr_push_bases(gb, w->level.ids[i], &w->next)) {
                return created;
            }
        }
        for (int c = 0; c < cls_dm_count; c++) {
            ovr_member_t *m = &w->members[c];
            if (m->bound_now && !m->bound) {
                m->bound = true;
                unbound--;
            }
            m->sig_bound = m->sig_bound || m->sig_bound_now;
        }
        if (!ovr_walk_advance(w)) {
            return created;
        }
    }
    return created;
}

/* An update holds the unchanged files' nodes as stand-ins without their edges
 * (pipeline_incremental.c), so a re-created class would find no methods on a
 * kept ancestor. Load the kept part of every chain before the walk, breadth
 * first and each stand-in once: its own bases and its methods, as read-only
 * stand-in edges. A no-op in a full build. Returns false on failure. */
static bool ovr_load_kept_ancestors(cbm_pipeline_ctx_t *ctx, const ovr_id_list_t *classes) {
    if (!ctx->load_standin_edges || classes->count == 0) {
        return true;
    }
    cbm_gbuf_t *gb = ctx->gbuf;
    ovr_id_list_t seen = {0};
    ovr_id_list_t level = {0};
    ovr_id_list_t fresh = {0};
    ovr_id_list_t kept = {0};
    bool ok = true;
    for (int i = 0; i < classes->count && ok; i++) {
        ok = ovr_push_bases(gb, classes->ids[i], &level);
    }
    while (ok && level.count > 0) {
        ovr_ids_normalize(&level);
        fresh.count = 0;
        kept.count = 0;
        for (int i = 0; i < level.count && ok; i++) {
            int64_t id = level.ids[i];
            if (ovr_ids_has(&seen, id)) {
                continue;
            }
            ok = ovr_ids_push(&fresh, id) && (id > ctx->standin_max_id || ovr_ids_push(&kept, id));
        }
        for (int i = 0; i < fresh.count && ok; i++) {
            ok = ovr_ids_push(&seen, fresh.ids[i]);
        }
        ovr_ids_normalize(&seen);
        if (ok && kept.count > 0) {
            static const char *const types[] = {"INHERITS", "IMPLEMENTS", "DEFINES_METHOD", NULL};
            ok = ctx->load_standin_edges(ctx->standin_ud, gb, types, kept.ids, kept.count) >= 0;
        }
        level.count = 0;
        for (int i = 0; i < fresh.count && ok; i++) {
            ok = ovr_push_bases(gb, fresh.ids[i], &level);
        }
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, seen.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, level.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, fresh.ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, kept.ids);
    return ok;
}

int cbm_pipeline_override_explicit(cbm_pipeline_ctx_t *ctx) {
    if (!ctx || !ctx->gbuf) {
        return 0;
    }
    /* Every class with at least one explicit base, once, in id order. A
     * stand-in edge is a kept class's own, whose overrides stand already. */
    ovr_id_list_t classes = {0};
    for (int t = 0; t < OVR_BASE_EDGE_TYPE_COUNT; t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int edge_count = 0;
        cbm_gbuf_find_edges_by_type(ctx->gbuf, ovr_base_edge_types[t], &edges, &edge_count);
        for (int e = 0; e < edge_count; e++) {
            if (cbm_gbuf_edge_is_standin(ctx->gbuf, edges[e])) {
                continue;
            }
            if (!ovr_ids_push(&classes, edges[e]->source_id)) {
                cbm_free(CBM_MEM_CLASS_SEMANTIC, classes.ids);
                return 0;
            }
        }
    }
    ovr_ids_normalize(&classes);
    if (!ovr_load_kept_ancestors(ctx, &classes)) {
        /* Overrides of kept bases would go missing: the repair declines. */
        ctx->standin_failed = true;
        cbm_log_warn("pass.overrides.standin_failed", "classes", itoa_log(classes.count));
    }

    int created = 0;
    ovr_walk_t walk = {0};
    for (int i = 0; i < classes.count; i++) {
        const cbm_gbuf_node_t *cls = cbm_gbuf_find_by_id(ctx->gbuf, classes.ids[i]);
        /* Go's implicit satisfaction already emits OVERRIDE with interface
         * semantics; running both would double-cover .go sources. */
        if (!cls || (cls->file_path && fp_ends_with(cls->file_path, ".go"))) {
            continue;
        }
        /* The signature rule's language bound, once per class (above). */
        created +=
            ovr_class_overrides(ctx->gbuf, cls->id, &walk, ovr_is_ts_js_file(cls->file_path));
    }
    ovr_walk_free(&walk);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, classes.ids);
    return created;
}
