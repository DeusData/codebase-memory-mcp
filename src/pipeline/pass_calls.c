/*
 * pass_calls.c — Resolve function/method calls into CALLS edges.
 *
 * For each discovered file:
 *   1. Re-extract calls (cbm_extract_file)
 *   2. Build per-file import map from IMPORTS edges in graph buffer
 *   3. Resolve each call via registry (import_map → same_module → unique → suffix)
 *   4. Create CALLS edges in graph buffer with confidence/strategy properties
 *
 * Depends on: pass_definitions having populated the registry and graph buffer
 */
#include "foundation/constants.h"

enum {
    PC_RING = 4,
    PC_RING_MASK = 3,
    PC_SIG_SCAN = 15,
    PC_REGEX_GRP = 2,
    PC_SINGLE_CANDIDATE_COUNT = 1
};
static const double PC_SWIFT_SINGLE_CONF = 0.90;
static const double PC_SWIFT_AMBIGUOUS_CONF = 0.55;
/* Confidence for a service-pattern HTTP/ASYNC edge emitted when registry
 * resolution is empty (external, unindexed client library) — see #523. */
#define PC_SVC_PATTERN_CONF 0.5
#define PC_FIELD_HINT_CONF 0.85
enum { PC_CSHARP_M_PREFIX_LEN = 2 };
#include "pipeline/pipeline.h"
#include <stdint.h>
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_resolve.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/laravel_routing.h"
#include "pipeline/site_bind.h"
#include "graph_buffer/graph_buffer.h"
#include "foundation/log.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/limits.h"
#include "foundation/str_util.h"
#include "cbm.h"
#include "service_patterns.h"
#include "extract_url_fold.h"

#include "foundation/compat_regex.h"
#include "foundation/arena.h"
#include "foundation/mem_core.h"
#include "lsp/lsp_name_rows.h" /* CBMNameRows: rows found by name */

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* True for languages whose module QN derives from the CONTAINING DIRECTORY
 * (Java/Go package). MUST match cbm_lang_module_is_dir() (internal/cbm/helpers.c)
 * so same-module callee resolution keys against the directory-based def-node
 * QNs in the registry. */
static bool pc_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

/* Read entire file into heap-allocated buffer. Caller must free(). */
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

/* Format int for logging. Thread-safe via TLS. */
static const char *itoa_log(int val) {
    static CBM_TLS char bufs[PC_RING][CBM_SZ_32];
    static CBM_TLS int idx = 0;
    int i = idx;
    idx = (idx + SKIP_ONE) & PC_RING_MASK;
    snprintf(bufs[i], sizeof(bufs[i]), "%d", val);
    return bufs[i];
}

/* Build per-file import map from cached extraction result or graph buffer edges.
 * Returns parallel arrays of (local_name, module_qn) pairs. Caller frees. */
/* The "local_name":"value" of a JSON properties string, as a span of it;
 * false when absent or empty. */
static bool local_name_span_from_json(const char *props_json, const char **out, size_t *len) {
    if (!props_json) {
        return false;
    }
    const char *start = strstr(props_json, "\"local_name\":\"");
    if (!start) {
        return false;
    }
    start += strlen("\"local_name\":\"");
    const char *end = strchr(start, '"');
    if (!end || end <= start) {
        return false;
    }
    *out = start;
    *len = (size_t)(end - start);
    return true;
}

/* The graph node whose QN is cbm_pipeline_fqn_compute(project, rel_path, name),
 * or NULL. The one place this pass computes a transient QN for a lookup. */
static const cbm_gbuf_node_t *pc_find_by_computed_qn(const cbm_gbuf_t *gbuf, const char *project,
                                                     const char *rel_path, const char *name) {
    char *qn = cbm_pipeline_fqn_compute(project, rel_path, name);
    const cbm_gbuf_node_t *n = qn ? cbm_gbuf_find_by_qn(gbuf, qn) : NULL;
    free(qn);
    return n;
}

/* The import map of rel_path. *out_vals_owned says who owns the value strings:
 * the maps of JS/TS, Java and Kotlin come from pass_lsp_cross.c with values of
 * their own, every other path borrows its values from the graph buffer.
 * free_import_map takes the same flag. */
static int build_import_map(cbm_pipeline_ctx_t *ctx, const char *rel_path, CBMLanguage language,
                            const CBMFileResult *result, const char ***out_keys,
                            const char ***out_vals, int *out_count, bool *out_vals_owned) {
    *out_keys = NULL;
    *out_vals = NULL;
    *out_count = 0;
    *out_vals_owned = false;

    /* JS/TS: the cross-file map follows re-export chains to the defining
     * file, and every value it holds is the QN of a graph node. It is the
     * map the parallel driver builds for every language. */
    if (language == CBM_LANG_JAVASCRIPT || language == CBM_LANG_TYPESCRIPT ||
        language == CBM_LANG_TSX) {
        const char **keys = NULL;
        const char **vals = NULL;
        int count = 0;
        cbm_pxc_build_import_map(ctx->gbuf, ctx->python_packages, ctx->project_name, rel_path,
                                 language, result, &keys, &vals, &count);
        if (count > 0) {
            *out_keys = keys;
            *out_vals = vals;
            *out_count = count;
            *out_vals_owned = true;
            return 0;
        }
        cbm_pxc_free_import_map(keys, vals, count);
    }

    /* The declaration a Java or Kotlin import names was found when the IMPORTS
     * edges were made; resolving it again without the package map would guess
     * by name. */
    if (cbm_import_names_declaration(language)) {
        *out_vals_owned = true;
        return cbm_pxc_build_calls_import_map(ctx->gbuf, ctx->python_packages, ctx->project_name,
                                              rel_path, language, result, out_keys, out_vals,
                                              out_count);
    }

    /* Fast path: build from cached extraction via the same resolver used for
     * IMPORTS edges. Do NOT use cbm_pipeline_fqn_module(module_path) — Python
     * from-imports store "pkg.symbol" (and aliases) in module_path, which is
     * not a filesystem rel-path and misses the def node. */
    if (result && result->imports.count > 0) {
        const char **keys = calloc((size_t)result->imports.count, sizeof(const char *));
        const char **vals = calloc((size_t)result->imports.count, sizeof(const char *));
        int count = 0;
        char *file_qn = cbm_pipeline_fqn_compute(ctx->project_name, rel_path, "__file__");

        for (int i = 0; i < result->imports.count; i++) {
            const CBMImport *imp = &result->imports.items[i];
            if (!imp->local_name || !imp->local_name[0] || !imp->module_path ||
                !cbm_import_binds_runtime_name(imp)) {
                continue;
            }
            const cbm_gbuf_node_t *target =
                cbm_pipeline_resolve_import_node(ctx, rel_path, file_qn, language, imp, NULL, NULL);
            if (!target) {
                continue;
            }
            /* In Python a later import of the same name rebinds it
             * (`from fast import E` then `from slow import E`): the last one
             * is the name's value, as cbm_pxc_build_calls_import_map keeps it
             * on the parallel route. */
            int rebound = -1;
            for (int k = 0; language == CBM_LANG_PYTHON && k < count && rebound < 0; k++) {
                rebound = strcmp(keys[k], imp->local_name) == 0 ? k : -1;
            }
            if (rebound >= 0) {
                vals[rebound] = target->qualified_name;
                continue;
            }
            keys[count] = strdup(imp->local_name);
            vals[count] = target->qualified_name; /* borrowed from gbuf */
            count++;
        }
        free(file_qn);

        if (count > 0) {
            *out_keys = keys;
            *out_vals = vals;
            *out_count = count;
            return 0;
        }
        free((void *)keys);
        free((void *)vals);
        /* Fall through to IMPORTS-edge scan when extraction paths did not
         * resolve (should be rare once resolve_import_node is used). */
    }

    /* Slow path: scan graph buffer IMPORTS edges + parse JSON properties */
    const cbm_gbuf_node_t *file_node =
        pc_find_by_computed_qn(ctx->gbuf, ctx->project_name, rel_path, "__file__");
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

    const char **keys = calloc(edge_count, sizeof(const char *));
    const char **vals = calloc(edge_count, sizeof(const char *));
    int count = 0;

    for (int i = 0; i < edge_count; i++) {
        const cbm_gbuf_edge_t *e = edges[i];
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(ctx->gbuf, e->target_id);
        if (!target) {
            continue;
        }
        const char *name = NULL;
        size_t name_len = 0;
        /* An annotation-only import (#1277) and a re-export bind no CALLS
         * name: skipped before the key is copied. */
        if ((e->properties_json && strstr(e->properties_json, "\"reexport\":\"")) ||
            !local_name_span_from_json(e->properties_json, &name, &name_len) ||
            !cbm_imports_local_span_binds_runtime_name(result ? &result->imports : NULL, name,
                                                       name_len)) {
            continue;
        }
        char *key = cbm_strndup(name, name_len);
        if (key) {
            keys[count] = key;
            vals[count] = target->qualified_name;
            count++;
        }
    }

    *out_keys = keys;
    *out_vals = vals;
    *out_count = count;
    return 0;
}

static void free_import_map(const char **keys, const char **vals, int count, bool vals_owned) {
    if (vals_owned) {
        cbm_pxc_free_import_map(keys, vals, count);
        return;
    }
    if (keys) {
        for (int i = 0; i < count; i++) {
            free((void *)keys[i]);
        }
        free((void *)keys);
    }
    if (vals) {
        free((void *)vals);
    }
}

/* ── #1916: axios client-instance calls ─────────────────────────── */

/* Copy the plain (unescaped) JSON string value of "key" in props into out.
 * False when absent, escaped, or too long — an unreadable base is unknown. */
static bool pc_json_str_prop(const char *props, const char *key, char *out, size_t out_sz) {
    if (!props) {
        return false;
    }
    char pat[CBM_SZ_64];
    snprintf(pat, sizeof(pat), "\"%s\":\"", key);
    const char *p = strstr(props, pat);
    if (!p) {
        return false;
    }
    p += strlen(pat);
    const char *e = strchr(p, '"');
    if (!e) {
        return false;
    }
    size_t len = (size_t)(e - p);
    if (len >= out_sz || memchr(p, '\\', len) != NULL) {
        return false;
    }
    memcpy(out, p, len);
    out[len] = '\0';
    return true;
}

/* A node the extractor marked as an axios instance. `base` receives the
 * literal baseURL ("" when unknown). */
static bool pc_node_is_http_client(const cbm_gbuf_node_t *n, char *base, size_t base_sz) {
    char client[CBM_SZ_32];
    if (!n || !pc_json_str_prop(n->properties_json, "http_client", client, sizeof(client))) {
        return false;
    }
    if (!pc_json_str_prop(n->properties_json, "http_base_url", base, base_sz)) {
        base[0] = '\0';
    }
    return true;
}

/* The module-level Variable `name` declared in file `file_rel`. */
static const cbm_gbuf_node_t *pc_module_var(const cbm_gbuf_t *gbuf, const char *project,
                                            const char *file_rel, const char *name) {
    if (!file_rel) {
        return NULL;
    }
    const cbm_gbuf_node_t *n = pc_find_by_computed_qn(gbuf, project, file_rel, name);
    /* The receiver's name names the Variable: never a node only typed rules
     * reach (cbm.h CBM_PROP_TYPED_ONLY). */
    return (n && n->label && strcmp(n->label, "Variable") == 0 && cbm_gbuf_node_name_lookup(n))
               ? n
               : NULL;
}

/* Resolve the binding `recv` names in the calling file to a client node:
 * a same-file declaration first, then its ES import (default import → the
 * module's default export; named import → that module's Variable). */
static bool pc_receiver_client_base(const cbm_gbuf_t *gbuf, const char *project, const char *rel,
                                    const CBMFileResult *result, const char **imp_keys,
                                    const char **imp_vals, int imp_count, const char *recv,
                                    char *base, size_t base_sz) {
    if (pc_node_is_http_client(pc_module_var(gbuf, project, rel, recv), base, base_sz)) {
        return true;
    }
    const CBMImport *imp = NULL;
    for (int i = 0; result && i < result->imports.count; i++) {
        const CBMImport *it = &result->imports.items[i];
        if (cbm_import_binds_local(it) && it->local_name && strcmp(it->local_name, recv) == 0) {
            imp = it;
            break;
        }
    }
    if (!imp) {
        return false;
    }
    for (int i = 0; i < imp_count; i++) {
        if (!imp_keys[i] || strcmp(imp_keys[i], recv) != 0 || !imp_vals[i]) {
            continue;
        }
        /* The import value is a spelled name: a node only typed rules reach is
         * absent here (cbm.h CBM_PROP_TYPED_ONLY). */
        const cbm_gbuf_node_t *t = cbm_gbuf_find_named_by_qn(gbuf, imp_vals[i]);
        if (!t || !t->label) {
            return false;
        }
        if (strcmp(t->label, "Variable") == 0) {
            return pc_node_is_http_client(t, base, base_sz);
        }
        if (strcmp(t->label, "Module") != 0) {
            return false;
        }
        if (imp->is_default) {
            /* Behind an index, `export { client as default }` is no default export of the
             * module. When its own is another client, nothing here says which one is meant. */
            char named[CBM_SZ_256];
            return pc_node_is_http_client(t, base, base_sz) &&
                   (!pc_node_is_http_client(pc_module_var(gbuf, project, t->file_path, recv), named,
                                            sizeof(named)) ||
                    strcmp(named, base) == 0 ||
                    cbm_js_imports_straight_from(project, imp->local_name, t->file_path));
        }
        return pc_node_is_http_client(pc_module_var(gbuf, project, t->file_path, recv), base,
                                      base_sz);
    }
    return false;
}

/* axios instance request methods (the verb after the receiver). */
static bool pc_is_axios_verb(const char *verb) {
    static const char *const verbs[] = {"get",   "post", "put",     "delete",
                                        "patch", "head", "options", NULL};
    for (int i = 0; verbs[i]; i++) {
        if (strcmp(verb, verbs[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* Copy the plain-identifier receiver of `callee` (text before `dot`) into
 * recv. False for `this.api.get`, `a().get` and other non-binding receivers. */
static bool pc_plain_receiver(const char *callee, const char *dot, char *recv, size_t recv_sz) {
    size_t rlen = (size_t)(dot - callee);
    if (rlen == 0 || rlen >= recv_sz) {
        return false;
    }
    for (size_t i = 0; i < rlen; i++) {
        char c = callee[i];
        bool ident = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                     c == '_' || c == '$';
        if (!ident) {
            return false;
        }
    }
    memcpy(recv, callee, rlen);
    recv[rlen] = '\0';
    return true;
}

/* #2668. Extraction knows the request shape and its URL. Only the Java
 * resolver knows which type the receiver denotes here, including a shadowed
 * field or a local declared with var. Keep the call's spelling on the edge. */
cbm_svc_kind_t cbm_pipeline_java_http_kind(CBMLanguage lang, const CBMCall *call,
                                           const CBMResolvedCall *lsp,
                                           const cbm_gbuf_node_t *target,
                                           const cbm_pipeline_lsp_index_t *idx,
                                           const CBMResolvedCallArray *arr, const cbm_gbuf_t *gbuf,
                                           const char *project, cbm_svc_kind_t fallback) {
    if (lang != CBM_LANG_JAVA || !call->http_method || !call->first_string_arg ||
        !call->callee_name || target) {
        return fallback;
    }
    if (cbm_pipeline_java_external_target(lang, lsp)) {
        const char *qn = lsp->callee_qn;
        if (strcmp(qn, "okhttp3.OkHttpClient.newCall") == 0 ||
            cbm_str_starts_with(qn, "org.springframework.web.client.RestTemplate.") ||
            cbm_str_starts_with(qn, "org.springframework.web.client.RestOperations.")) {
            return CBM_SVC_HTTP;
        }
        /* A variable named httpClient may be a Lookup. Its type wins, and the
         * end of the type's own name may say that it is a client. */
        const char *method = strrchr(qn, '.');
        const char *type = method ? method : qn;
        while (type > qn && type[-SKIP_ONE] != '.') {
            type--;
        }
        return method && cbm_service_pattern_is_http_client_type(type, (size_t)(method - type))
                   ? CBM_SVC_HTTP
                   : CBM_SVC_NONE;
    }

    /* A jar gives us no return signature for builder.build(). Match the
     * inner call at its exact span: Java's callee is the verbatim receiver
     * followed by '.' and the method name (extract_callee_from_fields).
     * Never infer an HTTP client from an arbitrary build() or a namesake. */
    const char *dot = strrchr(call->callee_name, '.');
    size_t len = dot ? (size_t)(dot - call->callee_name) : 0;
    if (lsp || len == 0 || dot[-SKIP_ONE] != ')' || strcmp(dot, ".newCall") == 0 ||
        call->site_end_byte <= call->site_start_byte ||
        len >= call->site_end_byte - call->site_start_byte) {
        return fallback;
    }
    CBMCall build = {
        .callee_name = "build",
        .enclosing_func_qn = call->enclosing_func_qn,
        .site_start_byte = call->site_start_byte,
        .site_end_byte = call->site_start_byte + (uint32_t)len,
        .source_origin = call->source_origin,
        .requires_lsp_resolution = true,
    };
    const CBMResolvedCall *owner =
        cbm_pipeline_lsp_index_find(idx, arr, &build, true, gbuf, project);
    if (cbm_pipeline_java_external_target(lang, owner) &&
        (cbm_str_ends_with(owner->callee_qn, "HttpClientBuilder.build") ||
         cbm_str_ends_with(owner->callee_qn, "RestTemplateBuilder.build"))) {
        return CBM_SVC_HTTP;
    }
    return fallback;
}

bool cbm_pipeline_http_client_call_url(const cbm_gbuf_t *gbuf, const char *project, const char *rel,
                                       const CBMFileResult *result, const char **imp_keys,
                                       const char **imp_vals, int imp_count, const CBMCall *call,
                                       char *out, size_t out_sz) {
    const char *callee = call ? call->callee_name : NULL;
    const char *url = call ? call->first_string_arg : NULL;
    if (!gbuf || !project || !callee || !url || (url[0] != '/' && !strstr(url, "://"))) {
        return false;
    }
    const char *dot = strrchr(callee, '.');
    char recv[CBM_SZ_128];
    if (!dot || !pc_is_axios_verb(dot + SKIP_ONE) ||
        !pc_plain_receiver(callee, dot, recv, sizeof(recv))) {
        return false;
    }
    char base[CBM_SZ_256];
    if (!pc_receiver_client_base(gbuf, project, rel, result, imp_keys, imp_vals, imp_count, recv,
                                 base, sizeof(base))) {
        return false;
    }
    /* axios combineURLs: an absolute request URL ignores baseURL; otherwise
     * the base (trailing '/' trimmed) is joined with the '/'-leading path. */
    if (strstr(url, "://") || base[0] == '\0') {
        int n = snprintf(out, out_sz, "%s", url);
        return n > 0 && (size_t)n < out_sz;
    }
    size_t blen = strlen(base);
    while (blen > 0 && base[blen - SKIP_ONE] == '/') {
        base[--blen] = '\0';
    }
    int n = snprintf(out, out_sz, "%s%s", base, url);
    return n > 0 && (size_t)n < out_sz;
}

/* ── #1147: URLs over constants of another module ─────────────────── */

/* The constants a file names in its URLs. A node's list is read once, when the
 * first URL names one of its members, and the imports are found by name. */
typedef struct pc_url_constants {
    CBMArena arena;
    CBMNameRows members; /* (node, member) -> a row of `values` */
    const char **values;
    int count;
    int cap;
    CBMNameRows keys;         /* the file's IMPORTS edges by local name */
    const char **local_names; /* the local name of each import, NULL for none */
    CBMNameRows locals;       /* ... found by name */
} pc_url_constants_t;

static pc_url_constants_t *pc_url_constants(cbm_external_import_index_t *known,
                                            const CBMImportArray *imports) {
    enum { FIRST_BLOCK = 4096 };
    pc_url_constants_t *c = known->constants;
    if (c) {
        return c;
    }
    c = cbm_calloc(CBM_MEM_CLASS_RESOLVE, sizeof(*c));
    if (!c) {
        return NULL;
    }
    cbm_arena_init_lazy(&c->arena, FIRST_BLOCK);
    c->local_names =
        cbm_arena_calloc(&c->arena, ((size_t)imports->count + SKIP_ONE) * sizeof(*c->local_names));
    for (int i = 0; c->local_names && i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        c->local_names[i] = cbm_import_binds_local(imp) ? imp->local_name : NULL;
    }
    known->constants = c;
    return c;
}

/* One more member of the node `n`; `value` NULL marks the node as read. */
static bool pc_add_member(pc_url_constants_t *c, const void *n, const char *member,
                          const char *value) {
    enum { FIRST_CAP = 32 };
    if (c->count == c->cap) {
        int cap = c->cap ? c->cap * PAIR_LEN : FIRST_CAP;
        const char **values = cbm_arena_alloc(&c->arena, (size_t)cap * sizeof(*values));
        if (!values) {
            return false;
        }
        if (c->count > 0) {
            memcpy(values, c->values, (size_t)c->count * sizeof(*values));
        }
        c->values = values;
        c->cap = cap;
    }
    if (!member || !cbm_name_rows_add(&c->arena, &c->members, n, member, c->count)) {
        return false;
    }
    c->values[c->count++] = value;
    return true;
}

/* The URL that the constant's node `n` keeps for `member` ("" for the constant
 * itself): one entry of CBM_PROP_URL_CONSTANTS, "member=url" with a space
 * between two. */
static const char *pc_url_constant(pc_url_constants_t *c, const cbm_gbuf_node_t *n,
                                   const char *member) {
    static const char key[] = "\"" CBM_PROP_URL_CONSTANTS "\":\"";
    static const char is_read[] = " "; /* no member has this name */
    if (!n) {
        return NULL;
    }
    if (cbm_name_rows_lookup(&c->members, n, is_read) < 0) {
        const char *p = n->properties_json ? strstr(n->properties_json, key) : NULL;
        p = p && pc_add_member(c, n, is_read, NULL) ? p + sizeof(key) - SKIP_ONE : "";
        while (*p && *p != '"') {
            size_t len = strcspn(p, " \"");
            const char *equals = memchr(p, '=', len);
            CBM_LSP_WORK(1);
            if (!equals ||
                !pc_add_member(c, n, cbm_arena_strndup(&c->arena, p, equals - p),
                               cbm_arena_strndup(&c->arena, equals + SKIP_ONE,
                                                 len - (size_t)(equals - p) - SKIP_ONE))) {
                break;
            }
            p += len + (p[len] == ' ' ? SKIP_ONE : 0);
        }
        if (cbm_name_rows_lookup(&c->members, n, is_read) < 0) {
            (void)pc_add_member(c, n, is_read, NULL); /* a node without a list */
        }
    }
    CBM_LSP_WORK(1);
    int row = cbm_name_rows_lookup(&c->members, n, member);
    return row >= 0 ? c->values[row] : NULL;
}

typedef struct {
    const cbm_gbuf_t *gbuf;
    const char *project;
    const CBMFileResult *result;
    const char **imp_keys;
    const char **imp_vals;
    int imp_count;
    pc_url_constants_t *known;
} pc_url_imports_t;

/* What an importing file writes as `name`. A named import is the constant, a
 * namespace import the module that holds it; what a default import brings is
 * not recorded. */
static const char *pc_imported_constant(const pc_url_imports_t *in, const char *name) {
    pc_url_constants_t *c = in->known;
    char local[CBM_SZ_256];
    size_t len = strcspn(name, ".");
    if (len >= sizeof(local)) {
        return NULL;
    }
    memcpy(local, name, len);
    local[len] = '\0';
    const char *member = name + len + (name[len] ? SKIP_ONE : 0);
    const char *const *keys = (const char *const *)in->imp_keys;
    const cbm_gbuf_node_t *t = NULL;
    for (int i = cbm_name_rows_first(&c->keys, &c->arena, keys, in->imp_count, local); i >= 0 && !t;
         i = cbm_name_rows_next(&c->keys, keys, in->imp_count, local, i)) {
        t = in->imp_vals[i] ? cbm_gbuf_find_named_by_qn(in->gbuf, in->imp_vals[i]) : NULL;
    }
    bool folder = t && t->label && strcmp(t->label, "Folder") == 0;
    if (!folder && (!t || !t->label || strcmp(t->label, "Module") != 0)) {
        return pc_url_constant(c, t, member);
    }
    /* A folder stands for its index file, whose extension is no part of a QN. */
    char file[CBM_SZ_1K];
    int flen = snprintf(file, sizeof(file), "%s%s", t->file_path ? t->file_path : "",
                        folder ? "/index.ts" : "");
    if (flen <= 0 || (size_t)flen >= sizeof(file) || !c->local_names) {
        return NULL;
    }
    int at = cbm_name_rows_first(&c->locals, &c->arena, c->local_names, in->result->imports.count,
                                 local);
    const CBMImport *imp = at >= 0 ? &in->result->imports.items[at] : NULL;
    if (!imp || imp->is_default) {
        return NULL;
    }
    const char *constant = imp->member;
    if (!constant || !constant[0]) {
        len = strcspn(member, ".");
        if (len >= sizeof(local)) {
            return NULL;
        }
        memcpy(local, member, len);
        local[len] = '\0';
        member += len + (member[len] ? SKIP_ONE : 0);
        constant = local;
    }
    return pc_url_constant(c, pc_module_var(in->gbuf, in->project, file, constant), member);
}

/* cbm_url_constant_fn over pc_imported_constant. */
static bool pc_constant_value(const void *ud, const char *name, char *out, size_t out_sz) {
    const char *value = pc_imported_constant(ud, name);
    int n = value ? snprintf(out, out_sz, "%s", value) : 0;
    return n > 0 && (size_t)n < out_sz;
}

bool cbm_pipeline_imported_call_url(const cbm_gbuf_t *gbuf, const char *project, const char *rel,
                                    const CBMFileResult *result, int call_index,
                                    const char **imp_keys, const char **imp_vals, int imp_count,
                                    cbm_external_import_index_t *known, char *out, size_t out_sz) {
    const char *url = cbm_call_url_ref(result, call_index);
    if (!url) {
        return false;
    }
    const char *callee = result->calls.items[call_index].callee_name;
    if (cbm_service_pattern_match(callee) != CBM_SVC_HTTP &&
        !cbm_service_pattern_is_global_fetch(callee)) {
        const char *dot = strrchr(callee, '.');
        char recv[CBM_SZ_128];
        char base[CBM_SZ_256];
        if (!dot || !pc_is_axios_verb(dot + SKIP_ONE) ||
            !pc_plain_receiver(callee, dot, recv, sizeof(recv)) ||
            !pc_receiver_client_base(gbuf, project, rel, result, imp_keys, imp_vals, imp_count,
                                     recv, base, sizeof(base))) {
            return false;
        }
    }
    pc_url_imports_t in = {gbuf,
                           project,
                           result,
                           imp_keys,
                           imp_vals,
                           imp_count,
                           pc_url_constants(known, &result->imports)};
    return in.known && cbm_url_fold_resolve_refs(url, pc_constant_value, &in, out, out_sz);
}

/* ── Calls through an import of an external library ─────────────────
 * See cbm_pipeline_external_import_service in pipeline_internal.h. */

/* Index value for a name no external binding may answer for: a project or
 * relative import, or a name two imports bind differently. */
static const char pc_import_blocked[] = "";

static bool pc_external_import_lang(CBMLanguage lang) {
    return lang == CBM_LANG_PYTHON || lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT ||
           lang == CBM_LANG_TSX || lang == CBM_LANG_GO;
}

/* Whether an import can name an external module at all: a relative path
 * never does, nor (JS/TS) an absolute path or a project-root alias. */
static bool pc_import_may_be_external(CBMLanguage lang, const CBMImport *imp) {
    const char *m = imp->module_path;
    if (!m || !m[0] || m[0] == '.' || strstr(m, " as ")) {
        return false;
    }
    if (lang == CBM_LANG_PYTHON) {
        return true;
    }
    /* Go: the standard library's client only (#2538); `http.Get` names it by
     * nothing but the import. */
    if (lang == CBM_LANG_GO) {
        return strcmp(m, "net/http") == 0;
    }
    return m[0] != '/' && m[0] != '~' && m[0] != '#' && strncmp(m, "@/", PAIR_LEN) != 0;
}

/* Two imports bind the same name to the same thing. */
static bool pc_same_binding(const CBMImport *a, const CBMImport *b) {
    return a->is_default == b->is_default && strcmp(a->module_path, b->module_path) == 0 &&
           (a->member == b->member ||
            (a->member && b->member && strcmp(a->member, b->member) == 0));
}

/* The callee as its import makes it; false when the import adds nothing to
 * the callee's own spelling.
 *   Python binds `local` to module_path: `from m import x as y` and
 *   `import m.x as y` both store y -> m.x, so `y.f` is m.x.f. A plain
 *   `import a.b` binds the root `a` and the callee already spells its path.
 *   JS/TS: a named import binds the module's member, alias or not
 *   (`navigate` under `import { get as navigate } from 'axios'` is
 *   axios.get); a default or namespace import binds the module itself, so
 *   `ax.get` is axios.get. */
static bool pc_spell_through_import(CBMLanguage lang, const CBMImport *imp, const char *callee,
                                    size_t root_len, char *out, size_t out_sz) {
    static const char node_scheme[] = "node:";
    const char *module = imp->module_path;
    const char *rest = callee + root_len;
    int n;
    if (lang == CBM_LANG_PYTHON) {
        size_t local_len = strlen(imp->local_name);
        if (strncmp(module, imp->local_name, local_len) == 0 &&
            (module[local_len] == '\0' || module[local_len] == '.')) {
            return false;
        }
        n = snprintf(out, out_sz, "%s%s", module, rest);
    } else {
        if (strncmp(module, node_scheme, sizeof(node_scheme) - SKIP_ONE) == 0) {
            module += sizeof(node_scheme) - SKIP_ONE;
        }
        n = imp->member ? snprintf(out, out_sz, "%s.%s%s", module, imp->member, rest)
                        : snprintf(out, out_sz, "%s%s", module, rest);
    }
    return n > 0 && (size_t)n < out_sz;
}

/* Index every name the file's imports bind; then block each one an IMPORTS
 * edge materialized (a project module, whatever its spelling) and each one
 * bound twice to different things. */
static void pc_external_import_index_build(cbm_external_import_index_t *index,
                                           const cbm_gbuf_t *gbuf, const char *project,
                                           const char *rel, CBMLanguage lang,
                                           const CBMImportArray *imports) {
    index->built = true;
    if (!imports || imports->count <= 0) {
        return;
    }
    index->by_local = cbm_ht_create((uint32_t)imports->count * PAIR_LEN + CBM_SZ_8);
    if (!index->by_local) {
        return;
    }
    void *blocked = (void *)pc_import_blocked;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        /* a re-export and `import './x'` bind no name the file could call */
        if (imp->local_name_synthesized || !imp->local_name || !imp->local_name[0]) {
            continue;
        }
        const CBMImport *prev = cbm_ht_get(index->by_local, imp->local_name);
        bool external = pc_import_may_be_external(lang, imp);
        if (!prev) {
            cbm_ht_set(index->by_local, imp->local_name, external ? (void *)imp : blocked);
        } else if ((const void *)prev != blocked && (!external || !pc_same_binding(prev, imp))) {
            cbm_ht_set(index->by_local, imp->local_name, blocked);
        }
    }
    const cbm_gbuf_node_t *file_node = pc_find_by_computed_qn(gbuf, project, rel, "__file__");
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    if (!file_node || cbm_gbuf_find_edges_by_source_type(gbuf, file_node->id, "IMPORTS", &edges,
                                                         &edge_count) != 0) {
        return;
    }
    static const char key_open[] = "\"local_name\":\"";
    for (int i = 0; i < edge_count; i++) {
        const char *props = edges[i]->properties_json;
        bool binds =
            props && !strstr(props, "\"reexport\":\"") && !strstr(props, CBM_IMPORT_PROP_STAND_IN);
        const char *start = binds ? strstr(props, key_open) : NULL;
        const char *end = start ? strchr(start + sizeof(key_open) - SKIP_ONE, '"') : NULL;
        if (!end) {
            continue;
        }
        start += sizeof(key_open) - SKIP_ONE;
        char local[CBM_SZ_256];
        size_t len = (size_t)(end - start);
        if (len == 0 || len >= sizeof(local)) {
            continue;
        }
        memcpy(local, start, len);
        local[len] = '\0';
        const char *key = cbm_ht_get_key(index->by_local, local);
        if (key) {
            cbm_ht_set(index->by_local, key, blocked);
        }
    }
}

void cbm_pipeline_external_import_index_free(cbm_external_import_index_t *index) {
    if (index && index->constants) {
        cbm_arena_destroy(&index->constants->arena);
        cbm_free(CBM_MEM_CLASS_RESOLVE, index->constants);
        index->constants = NULL;
    }
    if (!index) {
        return;
    }
    if (index->by_local) {
        cbm_ht_free(index->by_local);
    }
    index->by_local = NULL;
    index->built = false;
}

cbm_svc_kind_t cbm_pipeline_external_import_service(cbm_external_import_index_t *index,
                                                    const cbm_gbuf_t *gbuf, const char *project,
                                                    const char *rel, CBMLanguage lang,
                                                    const CBMImportArray *imports,
                                                    const CBMCall *call, char *spelled,
                                                    size_t spelled_sz) {
    const char *callee = call ? call->callee_name : NULL;
    const char *u = call ? call->first_string_arg : NULL;
    if (!index || !gbuf || !spelled || spelled_sz == 0 || !callee || !callee[0] || !u || !u[0] ||
        !pc_external_import_lang(lang) || call->requires_lsp_resolution ||
        (lang == CBM_LANG_PYTHON && call->callee_is_locally_bound) ||
        /* Go's `.Get` / `.Post` are route verbs too, but a call bound to
         * net/http is a request, with an absolute URL or with the path left of
         * `base + "/x"`: net/http registers routes with Handle / HandleFunc. */
        (lang == CBM_LANG_GO ? u[0] != '/' && strstr(u, "://") == NULL
                             : cbm_service_pattern_route_method(callee) != NULL) ||
        cbm_service_pattern_is_global_fetch(callee)) {
        return CBM_SVC_NONE;
    }
    const char *dot = strchr(callee, '.');
    size_t root_len = dot ? (size_t)(dot - callee) : strlen(callee);
    char root[CBM_SZ_256];
    if (root_len == 0 || root_len >= sizeof(root)) {
        return CBM_SVC_NONE;
    }
    memcpy(root, callee, root_len);
    root[root_len] = '\0';
    if (!index->built) {
        pc_external_import_index_build(index, gbuf, project, rel, lang, imports);
    }
    const CBMImport *imp = index->by_local ? cbm_ht_get(index->by_local, root) : NULL;
    if (!imp || (const void *)imp == (const void *)pc_import_blocked ||
        !pc_spell_through_import(lang, imp, callee, root_len, spelled, spelled_sz)) {
        spelled[0] = '\0';
        return CBM_SVC_NONE;
    }
    cbm_svc_kind_t svc = cbm_service_pattern_match(spelled);
    bool is_url = u[0] == '/' || strstr(u, "://") != NULL;
    bool is_topic = svc == CBM_SVC_ASYNC && strlen(u) > PAIR_LEN;
    /* An HTTP library also exports helpers that take a URL without sending
     * one (urllib.parse.urljoin): only a request verb is a request. */
    bool is_request = svc == CBM_SVC_HTTP && cbm_service_pattern_http_method(spelled) != NULL;
    if ((is_request && is_url) || (svc == CBM_SVC_ASYNC && (is_url || is_topic))) {
        return svc;
    }
    spelled[0] = '\0';
    return CBM_SVC_NONE;
}

/* The path a route registration names, read as the parallel pass reads it
 * (`prefix="/api"` too, #2848). NULL when it names no path. */
static const char *route_reg_path(const CBMCall *call, CBMLanguage lang) {
    const char *handler = NULL;
    return cbm_pipeline_route_path_in_args(call, &handler, lang);
}

/* Handle a route registration call: create Route node + HANDLES edge.
 * route_mount is the framework mount of the registering file ("/api" for a
 * Laravel 11+ `withRouting(api: ...)` file, #1146) or "". */
static bool handle_route_registration(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                      const cbm_gbuf_node_t *source_node, const char *module_qn,
                                      const CBMFileResult *result, const char **imp_keys,
                                      const char **imp_vals, int imp_count, const char *route_mount,
                                      CBMLanguage lang) {
    char mux_method[CBM_SZ_16];
    const char *method = cbm_pipeline_route_reg_method(call, lang, mux_method, sizeof(mux_method));
    char mounted[CBM_SZ_256];
    const char *handler_ref = NULL;
    const char *path = cbm_laravel_mount_route(
        route_mount, cbm_pipeline_route_path_in_args(call, &handler_ref, lang), mounted,
        sizeof(mounted));
    char route_qn[CBM_ROUTE_QN_SIZE];
    char cpath[CBM_SZ_256];
    snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", method ? method : "ANY",
             cbm_route_canon_path(path, cpath, sizeof(cpath)));
    char route_props[CBM_SZ_256];
    snprintf(route_props, sizeof(route_props), "{\"method\":\"%s\"}", method ? method : "ANY");
    int64_t route_id =
        cbm_gbuf_upsert_node(ctx->gbuf, "Route", path, route_qn, "", 0, 0, route_props);
    const cbm_gbuf_node_t *handler = cbm_pipeline_resolve_route_handler(
        ctx->registry, ctx->gbuf, ctx->project_name, source_node, call, handler_ref, module_qn,
        result, imp_keys, imp_vals, imp_count, lang);
    return cbm_pipeline_emit_route_registration(ctx->gbuf, source_node->id, route_id,
                                                call->callee_name, path, handler);
}

/* Emit an HTTP/async route edge for a service call. */
/* Build route QN and upsert Route node for HTTP/async edge. */
static int64_t create_svc_route_node(cbm_pipeline_ctx_t *ctx, const char *url, cbm_svc_kind_t svc,
                                     const char *method, const char *broker) {
    char route_qn[CBM_ROUTE_QN_SIZE];
    const char *prefix;
    char cpath[CBM_SZ_256];
    const char *qpath = url;
    if (svc == CBM_SVC_HTTP) {
        prefix = method ? method : "ANY";
        qpath = cbm_route_canon_path(url, cpath, sizeof(cpath));
    } else {
        prefix = broker ? broker : "async";
    }
    snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", prefix, qpath);
    /* Valid-JSON route properties, byte-identical to the parallel path's
     * build_service_route. The old code stored the RAW method/broker string
     * (literally `bullmq`), which broke json_extract, the edges generated
     * columns, and PRAGMA quick_check on every such cache (#898). */
    char route_props[CBM_SZ_256];
    if (method) {
        snprintf(route_props, sizeof(route_props), "{\"method\":\"%s\"}", method);
    } else if (broker) {
        snprintf(route_props, sizeof(route_props), "{\"broker\":\"%s\"}", broker);
    } else {
        snprintf(route_props, sizeof(route_props), "{}");
    }
    return cbm_gbuf_upsert_node(ctx->gbuf, "Route", url, route_qn, "", 0, 0, route_props);
}

/* Insert an edge, splicing the call-site line (,"line":N) in before the closing
 * brace when one was captured. Mirrors finalize_and_emit() on the parallel path
 * so CALLS edges carry their source line regardless of resolution path. Line and
 * args here are restricted to CALLS; HTTP_CALLS / ASYNC_CALLS props are finished
 * by the parallel formatter itself (emit_http_async_edge), because route/service
 * edge props feed full-only predump passes (create_route_nodes /
 * create_data_flows) and must not differ between the two passes. */
/* Append a ,"args":[{"i":0,"k":"<keyword>","e":"<expr>","v":"<value>"},...] field onto a CALLS
 * edge's JSON props (the props buffer ends in '}'). The sequential pass omitted
 * this, so data_flow mode had no argument expressions to surface for small
 * (< 50 file) repos that take the sequential path (#514). Mirrors the parallel
 * path's append_args_json shape so both pipelines agree. */
static int calls_format_arg(char *one, size_t cap, const CBMCallArg *arg, const char *prefix) {
    char expr[CBM_SZ_256];
    cbm_json_escape(expr, sizeof(expr), arg->expr ? arg->expr : "");
    char keyword[CBM_SZ_256] = "";
    if (arg->keyword) {
        char escaped[CBM_SZ_128];
        cbm_json_escape(escaped, sizeof(escaped), arg->keyword);
        int length = snprintf(keyword, sizeof(keyword), ",\"k\":\"%s\"", escaped);
        if (length <= 0 || (size_t)length >= sizeof(keyword)) {
            return 0;
        }
    }
    if (arg->value) {
        char value[CBM_SZ_256];
        cbm_json_escape(value, sizeof(value), arg->value);
        return snprintf(one, cap, "%s{\"i\":%d%s,\"e\":\"%s\",\"v\":\"%s\"}", prefix, arg->index,
                        keyword, expr, value);
    }
    return snprintf(one, cap, "%s{\"i\":%d%s,\"e\":\"%s\"}", prefix, arg->index, keyword, expr);
}

static void calls_append_args(char *props, size_t cap, const CBMCall *call) {
    if (!call || call->arg_count <= 0) {
        return;
    }
    size_t len = strlen(props);
    if (len < SKIP_ONE || props[len - SKIP_ONE] != '}') {
        return;
    }
    /* Overwrite the trailing '}' and rebuild it after the args array. */
    size_t pos = len - SKIP_ONE;
    int n = snprintf(props + pos, cap - pos, ",\"args\":[");
    if (n <= 0 || (size_t)n >= cap - pos) {
        return;
    }
    pos += (size_t)n;
    for (int i = 0; i < call->arg_count; i++) {
        char one[CBM_SZ_512];
        n = calls_format_arg(one, sizeof(one), &call->args[i], i > 0 ? "," : "");
        /* Add rather than subtract: pos is unsigned, so `cap - pos - PAIR_LEN`
         * wraps once pos reaches cap - PAIR_LEN and stops bounding the memcpy
         * below. The closing write at the end of this function already guards
         * additively; match it.
         *
         * snprintf reports the untruncated length, so an argument `one` could
         * not hold whole is never copied out of it: copying n bytes would read
         * past the local and plant its terminator inside the props text. It
         * ends the array exactly like an argument the props buffer cannot
         * take. */
        if (n <= 0 || (size_t)n >= sizeof(one) || pos + (size_t)n + PAIR_LEN >= cap) {
            break; /* not enough room — close the array with what fits */
        }
        memcpy(props + pos, one, (size_t)n);
        pos += (size_t)n;
    }
    if (pos + PAIR_LEN < cap) {
        props[pos++] = ']';
        props[pos++] = '}';
        props[pos] = '\0';
    }
}

/* Test seam for the formatter above. Not part of the public API. */
void cbm_pipeline_calls_append_args_for_tests(char *props, size_t cap, const CBMCall *call) {
    calls_append_args(props, cap, call);
}

static bool calls_emit_edge(cbm_gbuf_t *gbuf, int64_t src, int64_t tgt, const char *type,
                            char *props, size_t cap, const CBMCall *call) {
    if (call && call->start_line > 0 && strcmp(type, "CALLS") == 0) {
        size_t len = strlen(props);
        if (len >= SKIP_ONE && props[len - SKIP_ONE] == '}' && len + CBM_SZ_32 < cap) {
            snprintf(props + len - SKIP_ONE, cap - (len - SKIP_ONE), ",\"line\":%d}",
                     call->start_line);
        }
    }
    if (call && strcmp(type, "CALLS") == 0) {
        calls_append_args(props, cap, call);
    }
    return cbm_gbuf_insert_edge(gbuf, src, tgt, type, props) > 0 && call &&
           strcmp(type, "CALLS") == 0;
}

static bool emit_http_async_edge(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                 const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                                 const cbm_resolution_t *res, cbm_svc_kind_t svc,
                                 bool suppress_plain_calls) {
    const char *url_or_topic = call->first_string_arg;
    bool is_url = (url_or_topic && url_or_topic[0] != '\0' &&
                   (url_or_topic[0] == '/' || strstr(url_or_topic, "://") != NULL));
    bool is_topic = (url_or_topic && url_or_topic[0] != '\0' && svc == CBM_SVC_ASYNC &&
                     strlen(url_or_topic) > PAIR_LEN);
    if (!is_url && !is_topic) {
        /* No URL/topic → this is not a real service call; the svc kind was a
         * substring coincidence in the resolved QN (e.g. "SalesforceRestClient"
         * matches the "RestClient" HTTP lib). Emit a plain CALLS edge — unless a
         * weak TS/JS member-call match should be suppressed (#592/#606). */
        /* !target: the service-pattern call sites pass NULL (the route node is
         * synthesized below) behind a hand-duplicated copy of the is_url/
         * is_topic predicate above. While the copies agree this branch is
         * unreachable for them -- but a drift between the two would turn
         * target->id into a null dereference (clang-analyzer traced exactly
         * that), and with no callee node there is nothing to emit anyway. */
        if (suppress_plain_calls || !target) {
            return false;
        }
        char esc_callee[CBM_SZ_256];
        cbm_json_escape(esc_callee, sizeof(esc_callee), call->callee_name);
        char props[CBM_SZ_512];
        snprintf(props, sizeof(props),
                 "{\"callee\":\"%s\",\"confidence\":%.2f,\"strategy\":\"%s\",\"candidates\":%d}",
                 esc_callee, res->confidence, res->strategy ? res->strategy : "unknown",
                 res->candidate_count);
        return calls_emit_edge(ctx->gbuf, source->id, target->id, "CALLS", props, sizeof(props),
                               call);
    }
    const char *edge_type = (svc == CBM_SVC_HTTP) ? "HTTP_CALLS" : "ASYNC_CALLS";
    const char *method = NULL;
    if (svc == CBM_SVC_HTTP) {
        method = cbm_service_pattern_http_method(call->callee_name);
        if (!method && res && res->qualified_name) {
            method = cbm_service_pattern_http_method(res->qualified_name);
        }
        if (!method) {
            method = call->http_method;
        }
    }
    const char *broker =
        (svc == CBM_SVC_ASYNC) ? cbm_service_pattern_broker(res->qualified_name) : NULL;
    int64_t route_id = create_svc_route_node(ctx, url_or_topic, svc, method, broker);
    char esc_callee[CBM_SZ_256];
    char esc_url[CBM_SZ_256];
    cbm_json_escape(esc_callee, sizeof(esc_callee), call->callee_name);
    cbm_json_escape(esc_url, sizeof(esc_url), url_or_topic);
    /* Incremental build mirroring the parallel path's
     * emit_http_async_service_edge: the old single format string closed the
     * method value's quote but not the broker's, emitting
     * "broker":"bullmq} on EVERY brokered ASYNC_CALLS edge — and its fixup
     * only handled truncation, which never fires in the normal case (#898).
     * The call's args and the closing brace come from the parallel path's own
     * formatter, so a service edge is byte-identical whichever pass emits it. */
    char props[CBM_SZ_2K];
    int n = snprintf(props, sizeof(props), "{\"callee\":\"%s\",\"url_path\":\"%s\"", esc_callee,
                     esc_url);
    if (method && n > 0 && (size_t)n < sizeof(props)) {
        n += snprintf(props + n, sizeof(props) - (size_t)n, ",\"method\":\"%s\"", method);
    }
    if (broker && n > 0 && (size_t)n < sizeof(props)) {
        n += snprintf(props + n, sizeof(props) - (size_t)n, ",\"broker\":\"%s\"", broker);
    }
    cbm_pipeline_close_call_props(props, n, call, false);
    cbm_gbuf_insert_edge(ctx->gbuf, source->id, route_id, edge_type, props);
    return false;
}

static bool emit_plain_calls_edge(cbm_gbuf_t *gbuf, const CBMCall *call,
                                  const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                                  const cbm_resolution_t *res) {
    char esc_c[CBM_SZ_256];
    cbm_json_escape(esc_c, sizeof(esc_c), call->callee_name);
    char props[CBM_SZ_512];
    snprintf(props, sizeof(props),
             "{\"callee\":\"%s\",\"confidence\":%.2f,\"strategy\":\"%s\",\"candidates\":%d}", esc_c,
             res->confidence, res->strategy ? res->strategy : "unknown", res->candidate_count);
    return calls_emit_edge(gbuf, source->id, target->id, "CALLS", props, sizeof(props), call);
}

/* Classify a resolved call and emit the appropriate edge. */
/* When suppress_plain_calls is true (a TS/JS/TSX weak short-name member-call
 * match, #592/#606), the route/HTTP/ASYNC/CONFIG/gRPC/GraphQL/tRPC service
 * classifications below still run — only the plain CALLS fall-through is
 * skipped, so a fabricated project edge is dropped while every service edge
 * stays main-identical. */
static bool emit_classified_edge(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                 const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                                 const cbm_resolution_t *res, const char *module_qn,
                                 const CBMFileResult *result, const char **imp_keys,
                                 const char **imp_vals, int imp_count, bool suppress_plain_calls,
                                 const char *route_mount, CBMLanguage lang) {
    /* MUST match pass_parallel.c emit_service_edge. */
    if (cbm_pipeline_call_is_an_element(call, lang)) {
        return !suppress_plain_calls && emit_plain_calls_edge(ctx->gbuf, call, source, target, res);
    }
    cbm_svc_kind_t svc = cbm_service_pattern_match_in_project(
        res->qualified_name, target ? target->name : NULL,
        target && res->qualified_name && strcmp(target->qualified_name, res->qualified_name) == 0
            ? ctx->project_name
            : NULL);
    /* A log or analytics helper of a package named like an HTTP library sends
     * nothing (#1248). MUST match pass_parallel.c. */
    svc = cbm_service_pattern_request_kind(svc, call->callee_name);
    /* Match pass_parallel.c emit_service_edge: a route-verb call whose receiver
     * could not be typed and weak-matched a project method (`r.Get(...)` when
     * the repo defines a `Get` method) is still a route registration. */
    if (svc == CBM_SVC_NONE && cbm_service_pattern_route_method(call->callee_name) != NULL) {
        svc = CBM_SVC_ROUTE_REG;
    }
    if (svc == CBM_SVC_ROUTE_REG && route_reg_path(call, lang) != NULL) {
        return handle_route_registration(ctx, call, source, module_qn, result, imp_keys, imp_vals,
                                         imp_count, route_mount, lang);
    }
    /* A URL in the arguments of a call that gets no typed HTTP_CALLS edge below
     * (a project fetch wrapper) is an HTTP call too (#2848). MUST match
     * pass_parallel.c emit_service_edge. */
    const char *arg = call->first_string_arg;
    bool has_url = arg && arg[0] != '\0' && (arg[0] == '/' || strstr(arg, "://") != NULL);
    if (svc != CBM_SVC_HTTP || !has_url) {
        cbm_pipeline_detect_url_in_args(ctx->gbuf, source, call, svc, lang);
    }
    if (svc == CBM_SVC_HTTP || svc == CBM_SVC_ASYNC) {
        return emit_http_async_edge(ctx, call, source, target, res, svc, suppress_plain_calls);
    }
    if (svc == CBM_SVC_CONFIG) {
        char esc_c[CBM_SZ_256];
        char esc_k[CBM_SZ_256];
        cbm_json_escape(esc_c, sizeof(esc_c), call->callee_name);
        cbm_json_escape(esc_k, sizeof(esc_k), call->first_string_arg ? call->first_string_arg : "");
        char props[CBM_SZ_512];
        snprintf(props, sizeof(props), "{\"callee\":\"%s\",\"key\":\"%s\",\"confidence\":%.2f}",
                 esc_c, esc_k, res->confidence);
        calls_emit_edge(ctx->gbuf, source->id, target->id, "CONFIGURES", props, sizeof(props),
                        call);
        return false;
    }
    if (cbm_pipeline_emit_rpc_edge(ctx->gbuf, source, call, res, ctx->gbuf, svc)) {
        return false;
    }
    if (suppress_plain_calls) {
        return false; /* weak TS/JS member-call match with an unresolved receiver (#606) */
    }
    return emit_plain_calls_edge(ctx->gbuf, call, source, target, res);
}

/* Find source node for a call: enclosing function or file node. */
static const cbm_gbuf_node_t *calls_find_source(cbm_pipeline_ctx_t *ctx, const char *rel,
                                                const char *enclosing_qn) {
    const cbm_gbuf_node_t *src = NULL;
    if (enclosing_qn) {
        src = cbm_gbuf_find_by_qn(ctx->gbuf, enclosing_qn);
        /* A class-level call in a directory-module language carries the
         * DIRECTORY module QN, which hits the shared Folder/Project node —
         * attribute to this file's File node instead (#787). An index
         * file's definition can carry a sibling's module QN: not its source. */
        if (cbm_pipeline_node_is_dir_container(src) ||
            cbm_pipeline_node_is_foreign_module(src, rel)) {
            src = NULL;
        }
    }
    if (!src) {
        src = pc_find_by_computed_qn(ctx->gbuf, ctx->project_name, rel, "__file__");
    }
    return src;
}

static CBMCallEvidence *calls_evidence_at(CBMCallEvidence *evidence, int index,
                                          CBMCallEvidence *fallback) {
    if (evidence) {
        return &evidence[index];
    }
    return fallback;
}

static CBMCallEvidence *calls_evidence_new(cbm_pipeline_t *pipeline, const CBMFileResult *result) {
    CBMCallEvidence *evidence =
        cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)result->calls.count * sizeof(*evidence));
    if (!evidence) {
        cbm_pipeline_mark_unresolved_capture_failed(pipeline);
    }
    return evidence;
}

/* Report whether a service spelling handled this call, independently of
 * whether its classified edge is CALLS and therefore covers the occurrence. */
static bool calls_emit_service_call(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                    const cbm_gbuf_node_t *source_node, cbm_svc_kind_t svc,
                                    const cbm_resolution_t *resolved, CBMCallEvidence *evidence) {
    svc = cbm_service_pattern_request_kind(svc, call->callee_name);
    if (svc != CBM_SVC_HTTP && svc != CBM_SVC_ASYNC) {
        return false;
    }
    const char *url = call->first_string_arg;
    if (!url || !url[0]) {
        return false;
    }
    bool has_url_or_topic = url[0] == '/' || strstr(url, "://") != NULL ||
                            (svc == CBM_SVC_ASYNC && strlen(url) > PAIR_LEN);
    if (!has_url_or_topic) {
        return false;
    }
    cbm_resolution_t fallback = {.qualified_name = call->callee_name,
                                 .confidence = PC_SVC_PATTERN_CONF,
                                 .strategy = "service_pattern",
                                 .candidate_count = 0};
    const cbm_resolution_t *res = resolved ? resolved : &fallback;
    evidence->calls_emitted |= emit_http_async_edge(ctx, call, source_node, NULL, res, svc, false);
    return true;
}

/* Route registration counts as handled even when its edge is not CALLS. */
static bool calls_emit_route_call(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                  const cbm_gbuf_node_t *source_node, const char *module_qn,
                                  const CBMFileResult *result, const char **imp_keys,
                                  const char **imp_vals, int imp_count, const char *route_mount,
                                  CBMLanguage lang, CBMCallEvidence *evidence) {
    if (cbm_service_pattern_route_method(call->callee_name) == NULL ||
        route_reg_path(call, lang) == NULL) {
        return false;
    }
    evidence->calls_emitted |=
        handle_route_registration(ctx, call, source_node, module_qn, result, imp_keys, imp_vals,
                                  imp_count, route_mount, lang);
    return true;
}

/* An external callee can still register a route or address an HTTP/async service. */
static int calls_emit_unresolved_service(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                         const cbm_gbuf_node_t *source_node, const char *module_qn,
                                         const CBMFileResult *result, const char **imp_keys,
                                         const char **imp_vals, int imp_count,
                                         const char *route_mount, CBMLanguage lang,
                                         bool rust_external, cbm_svc_kind_t svc,
                                         CBMCallEvidence *evidence) {
    /* Proven non-HTTP Rust external targets (std/seeded crates like HashMap::get)
     * are not route registrations; this assumes no router crate is seeded in
     * rust_crates_seed.c. MUST match pass_parallel.c. */
    if (!rust_external && calls_emit_route_call(ctx, call, source_node, module_qn, result, imp_keys,
                                                imp_vals, imp_count, route_mount, lang, evidence)) {
        return SKIP_ONE;
    }
    /* Reuse the receiver-aware verdict. The spelling alone can contradict
     * the external type the resolver proved at this call (#2668). */
    if (svc == CBM_SVC_NONE && cbm_service_pattern_is_global_fetch(call->callee_name)) {
        svc = CBM_SVC_HTTP;
    }
    return calls_emit_service_call(ctx, call, source_node, svc, NULL, evidence);
}

void cbm_pipeline_emit_field_call_usage(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                        const cbm_gbuf_node_t *field, const CBMCall *call,
                                        const char *vb_receiver_type) {
    char esc_ref[CBM_SZ_256];
    cbm_json_escape(esc_ref, sizeof(esc_ref), call->callee_name);
    char props[CBM_SZ_512];
    /* Evidence for the Field read (TZ member-access-resolution 3.3): the
     * occurrence's shape (member-access or bare) and its line. */
    /* member_access: a dotted or arrow receiver, or a Me.X() self-call reduced to the
     * bare member name (its empty marker in the VB side array). */
    bool member_access = (call->callee_name &&
                          (strchr(call->callee_name, '.') || strstr(call->callee_name, "->"))) ||
                         (vb_receiver_type && vb_receiver_type[0] == '\0');
    snprintf(props, sizeof(props), "{\"callee\":\"%s\",\"member_access\":%s,\"line\":%d}", esc_ref,
             member_access ? "true" : "false", call->start_line);
    cbm_gbuf_insert_edge(gbuf, source->id, field->id, "USAGE", props);
}

/* Apply the field-call policy after a registry target has been found. */
static const cbm_gbuf_node_t *calls_field_target(
    cbm_pipeline_ctx_t *ctx, const CBMCall *call, const CBMResolvedCallArray *lsp_calls,
    const cbm_pipeline_lsp_field_index_t *field_index, CBMLanguage lang, const char *rel,
    const cbm_gbuf_node_t *source_node, const cbm_gbuf_node_t *target_node, bool arrow_bound,
    cbm_resolution_t *res, const char *vb_receiver_type) {
    switch (cbm_call_onto_field_policy_from(lang, rel, call->callee_name, target_node->label,
                                            target_node->file_path, source_node->qualified_name,
                                            target_node->qualified_name, res->strategy)) {
    case CBM_FIELD_CALL_DROP:
        return NULL;
    case CBM_FIELD_CALL_AS_USAGE:
        cbm_pipeline_emit_field_call_usage(ctx->gbuf, source_node, target_node, call,
                                           vb_receiver_type);
        return NULL;
    case CBM_FIELD_CALL_BY_OWNER:
        /* An arrow call was already bound this way by registry resolution. */
        if (!arrow_bound) {
            target_node = cbm_pipeline_c_member_call_resolve(
                lsp_calls, field_index, ctx->gbuf, ctx->registry, ctx->project_name, call,
                cbm_c_member_rule_file(lang, rel), res);
        }
        if (!target_node || source_node->id == target_node->id) {
            return NULL;
        }
        break;
    case CBM_FIELD_CALL_KEEP:
        break;
    }
    /* `grid(i)` on a C++ array member reads the array; it calls nothing. MUST
     * match pass_parallel.c. */
    if (lang == CBM_LANG_CPP && target_node->label && strcmp(target_node->label, "Field") == 0 &&
        !cbm_cpp_field_node_callable(target_node)) {
        cbm_pipeline_emit_field_call_usage(ctx->gbuf, source_node, target_node, call,
                                           vb_receiver_type);
        return NULL;
    }
    return target_node;
}

/* *self_target: set when the LSP answer named the caller itself, which is set
 * aside for the name chain (see cbm_registry_self_target_fallback_explained). */
static bool calls_emit_lsp_target(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                  const CBMResolvedCall *lsp, bool allow_tail, bool java_external,
                                  CBMLanguage lang, const CBMFileResult *result,
                                  const CBMImportArray *imports, const cbm_gbuf_node_t *source_node,
                                  const char *module_qn, const char **imp_keys,
                                  const char **imp_vals, int imp_count, const char *route_mount,
                                  CBMCallEvidence *evidence, bool *self_target) {
    *self_target = false;
    if (!lsp) {
        return false;
    }
    bool exact_external_target =
        call->requires_lsp_resolution && cbm_pipeline_kotlin_external_target(lang, lsp->callee_qn);
    /* A Java call on a JDK/library type binds its exact QN only: no tail
     * match onto a same-named project method. MUST match pass_parallel.c. */
    const cbm_gbuf_node_t *target_node =
        java_external           ? cbm_pipeline_lsp_target_node_strict(ctx->gbuf, ctx->project_name,
                                                                      lsp->callee_qn, false)
        : exact_external_target ? cbm_pipeline_lsp_target_node_strict(ctx->gbuf, ctx->project_name,
                                                                      lsp->callee_qn, allow_tail)
                                : cbm_pipeline_lsp_target_node(ctx->gbuf, ctx->project_name,
                                                               lsp->callee_qn, allow_tail);
    if (target_node && cbm_pipeline_is_own_target(source_node, target_node)) {
        *self_target = true;
        return false;
    }
    if (!target_node) {
        return false;
    }
    /* LSP textual fallbacks can also name data, as with static imports. The
     * call is handled: no edge, and no registry fallback after it. */
    if (cbm_java_suppress_call_to_data_member(cbm_call_never_names_data(lang),
                                              target_node->label)) {
        return true;
    }
    cbm_resolution_t res = {0};
    /* Keep the canonical graph QN, including project prefixes added by fallback. */
    res.qualified_name = target_node->qualified_name;
    res.confidence = lsp->confidence;
    res.strategy = lsp->strategy;
    res.candidate_count = PC_SINGLE_CANDIDATE_COUNT;
    evidence->candidate_qn = target_node->qualified_name;
    /* Synthetic builtins can still denote a spawn; keep the parallel pass policy. */
    cbm_pipeline_spawn_t spawn;
    if (cbm_pipeline_spawn_site(ctx->gbuf, lang, call, imports, &res, &spawn)) {
        cbm_pipeline_emit_spawn(ctx->gbuf, source_node, call, &spawn);
        return true;
    }
    evidence->calls_emitted |=
        emit_classified_edge(ctx, call, source_node, target_node, &res, module_qn, result, imp_keys,
                             imp_vals, imp_count, false, route_mount, lang);
    return true;
}

/* Whether the type resolver, asked for `call`, names a member of another class
 * than `own_qn`. Its rows for one place can disagree, and then none is taken:
 * inside `x.apply { run() }` Kotlin means x's `run` before the class's own. */
static bool resolver_names_another(const CBMFileResult *result, const CBMCall *call,
                                   const char *own_qn) {
    const char *own = cbm_pipeline_qn_class_method_tail(own_qn);
    enum { EXACT_SITE = 2 };
    for (int i = 0; result && own && i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &result->resolved_calls.items[i];
        if (cbm_pipeline_invocation_row(rc) &&
            cbm_pipeline_invocation_site_rank(rc, call) == EXACT_SITE &&
            cbm_pipeline_invocation_leaf_matches(rc, call, EXACT_SITE) &&
            !cbm_pipeline_qn_class_method_tail_eq(rc->callee_qn, own)) {
            return true;
        }
    }
    return false;
}

/* Whether the method `qn` that `typed` (`Type.method`) resolved to belongs to
 * Type: the segment before its own name is Type itself, not a name that ends
 * in it. The registry has matched the method (an Objective-C selector may be
 * stored by its first keyword). */
static bool typed_target_owned(const char *qn, const char *typed) {
    const char *dot = strchr(typed, '.');
    const char *last = qn ? strrchr(qn, '.') : NULL;
    if (!dot || !last) {
        return false;
    }
    size_t type_len = (size_t)(dot - typed);
    size_t owner_len = (size_t)(last - qn);
    const char *owner = last - (owner_len >= type_len ? type_len : 0);
    return owner_len >= type_len && strncmp(owner, typed, type_len) == 0 &&
           (owner == qn || owner[-1] == '.');
}

/* The one binding-precedence choice of both call resolvers (MUST match
 * pass_parallel.c): a `Type.method` of a declared receiver type (typed_receiver),
 * then a flat `require` member binding (#3406), then a whole-module
 * binding of an anonymous `module.exports` function (#3446), before generic
 * name resolution, then the VB6 step (cbm_registry_resolve_vb6_call), then
 * OCaml's enclosing modules' binding written before the call, then a member of
 * the caller's own class (Java and Kotlin, cbm_registry_resolve_own_member),
 * else cbm_registry_resolve_call_scoped. */
cbm_resolution_t cbm_pipeline_resolve_bound_call(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 const CBMCall *call, const char *module_qn,
                                                 const char **import_map_keys,
                                                 const char **import_map_vals, int import_map_count,
                                                 CBMLanguage lang, const CBMFileResult *result,
                                                 bool caller_test) {
    /* `Type.method` from a receiver of a declared type: taken only where Type
     * owns the method. An inherited method, an interface, a generic bound or a
     * type outside the project leave it: Objective-C then resolves the
     * selector as it did without the type, Dart, which had no callee there,
     * binds nothing. Never a pick by the method's name alone. */
    const char *typed_dot = call->typed_receiver ? strchr(call->callee_name, '.') : NULL;
    if (typed_dot) {
        cbm_resolution_t typed = cbm_registry_resolve_call_scoped(
            r, call->callee_name, module_qn, import_map_keys, import_map_vals, import_map_count,
            lang, call->enclosing_func_qn, caller_test);
        if (typed_target_owned(typed.qualified_name, call->callee_name)) {
            return typed;
        }
        if (lang != CBM_LANG_OBJC) {
            return (cbm_resolution_t){0};
        }
        CBMCall bare = *call;
        bare.callee_name = typed_dot + SKIP_ONE;
        bare.typed_receiver = false;
        return cbm_pipeline_resolve_bound_call(r, gb, &bare, module_qn, import_map_keys,
                                               import_map_vals, import_map_count, lang, result,
                                               caller_test);
    }
    const CBMImportArray *imports = result ? &result->imports : NULL;
    cbm_resolution_t member = {0};
    if (cbm_registry_resolve_require_member(r, call, lang, imports, import_map_keys,
                                            import_map_vals, import_map_count, &member) ||
        cbm_registry_resolve_require_exports(r, call, lang, imports, import_map_keys,
                                             import_map_vals, import_map_count, &member)) {
        return member;
    }
    if (lang == CBM_LANG_VB6) {
        return cbm_registry_resolve_vb6_call(r, gb, call, module_qn, import_map_keys,
                                             import_map_vals, import_map_count, caller_test);
    }
    if (lang == CBM_LANG_OCAML) {
        cbm_resolution_t enclosing = cbm_registry_resolve_ocaml_enclosing(
            r, gb, call->callee_name, call->enclosing_func_qn, module_qn, call->start_line);
        if (enclosing.qualified_name && enclosing.qualified_name[0]) {
            return enclosing;
        }
    }
    if (lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN) {
        cbm_resolution_t own = cbm_registry_resolve_own_member(
            r, gb, call->callee_name, true, call->enclosing_func_qn, module_qn, import_map_keys,
            import_map_vals, import_map_count, lang);
        if (own.qualified_name && !resolver_names_another(result, call, own.qualified_name)) {
            return own;
        }
    }
    cbm_resolution_t res = cbm_registry_resolve_call_scoped(
        r, call->callee_name, module_qn, import_map_keys, import_map_vals, import_map_count, lang,
        call->enclosing_func_qn, caller_test);
    /* #1260: iris.cls("Pkg.Name").Method() names its class. With an import map,
     * the name-only fallback the imports do not reach bound such a call to some
     * project Method whose class the literal does not name (callee
     * Pkg.DoesNotExist.Run took a Run), and only the parallel route gave the
     * file a map. Every other Python guess keeps its answer. */
    if (call->python_iris_class_call && res.qualified_name && res.qualified_name[0] &&
        !cbm_registry_named_class_admits(r, call->callee_name, res.qualified_name, import_map_vals,
                                         import_map_count, lang)) {
        return (cbm_resolution_t){0};
    }
    return res;
}

/* Field type hint resolution for obj.Method() with multiple candidates.
 * Strips C# field prefixes (_ / m_), capitalizes to get type name, and
 * checks if TypeName.Method or ITypeName.Method exists among candidates. */
/* #1927: the hint may only bind a candidate whose OWNING dot-segment - the
 * segment immediately before the method name - EQUALS the hinted type. The
 * previous raw strstr() accepted the hinted name anywhere in the QN, so a
 * single-letter receiver (`f.Close()` -> hint "F") matched nearly every
 * candidate ("F" in "...FileStore.Close", the method name included) and rebound
 * a call whose resolution had already failed to an arbitrary project symbol
 * at PC_FIELD_HINT_CONF. Segment equality keeps the intended
 * variable-named-after-its-type case (`repo.Find()` -> `Repo.Find`,
 * lrp_go_s8_field_type_hint) and picks the candidate whose owner actually
 * carries the name instead of whichever QN contains the letters. */
static bool fth_owner_segment_is(const char *candidate_qn, const char *type_name) {
    const char *last_dot = strrchr(candidate_qn, '.');
    if (!last_dot || last_dot == candidate_qn) {
        return false;
    }
    const char *seg_start = last_dot;
    while (seg_start > candidate_qn && seg_start[-1] != '.') {
        seg_start--;
    }
    size_t seg_len = (size_t)(last_dot - seg_start);
    return seg_len > 0 && strncmp(seg_start, type_name, seg_len) == 0 && type_name[seg_len] == '\0';
}

void cbm_pipeline_field_type_hint(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                  cbm_resolution_t *res, const char *callee_name,
                                  int64_t source_id) {
    if (!res->qualified_name || res->candidate_count <= SKIP_ONE) {
        return;
    }
    const char *dot = strchr(callee_name, '.');
    if (!dot) {
        return;
    }
    size_t plen = (size_t)(dot - callee_name);
    char obj_name[CBM_SZ_256];
    if (plen >= sizeof(obj_name)) {
        return;
    }
    memcpy(obj_name, callee_name, plen);
    obj_name[plen] = '\0';

    const char *type_hint = obj_name;
    if (type_hint[0] == '_') {
        type_hint++;
    }
    if (type_hint[0] == 'm' && type_hint[SKIP_ONE] == '_') {
        type_hint += PC_CSHARP_M_PREFIX_LEN;
    }

    char type_name[CBM_SZ_256];
    snprintf(type_name, sizeof(type_name), "%s", type_hint);
    if (type_name[0] >= 'a' && type_name[0] <= 'z') {
        type_name[0] -= ('a' - 'A');
    }

    char iface_name[CBM_SZ_256];
    snprintf(iface_name, sizeof(iface_name), "I%s", type_name);

    const char *method = dot + SKIP_ONE;
    const char **cands = NULL;
    int cand_count = 0;
    cbm_registry_find_by_name(r, method, &cands, &cand_count);
    for (int ci = 0; ci < cand_count; ci++) {
        /* A field beside the method of its name is never what a call names
         * (cbm_registry_resolve's name strategies skip it too). */
        if ((fth_owner_segment_is(cands[ci], type_name) ||
             fth_owner_segment_is(cands[ci], iface_name)) &&
            !cbm_registry_field_beside_method(r, cands[ci], method)) {
            const cbm_gbuf_node_t *better = cbm_gbuf_find_by_qn(gb, cands[ci]);
            if (better && better->id != source_id) {
                res->qualified_name = cands[ci];
                res->confidence = PC_FIELD_HINT_CONF;
                res->strategy = "field_type_hint";
                return;
            }
        }
    }
}

/* Vendor receivers, Java library receivers and cross-language name guesses
 * cannot bind project calls. Keep the registry policy shared with the
 * parallel resolver. `caller_test`: cbm_pipeline_caller_is_test of the
 * calling definition. `scoped`: the shared layer's answer at this site
 * (site_bind.h); a proven one takes the place of the name chain. */
static cbm_resolution_t calls_registry_resolution(
    cbm_pipeline_ctx_t *ctx, const CBMCall *call, const char *module_qn, const char **imp_keys,
    const char **imp_vals, int imp_count, CBMLanguage lang, bool rust_external,
    bool php_vendor_call, bool java_external, bool caller_test, const cbm_site_answer_t *scoped,
    const CBMFileResult *result, const char *vb_receiver_type, int64_t call_source_id) {
    cbm_resolution_t res = {0};
    if (!rust_external && !php_vendor_call && !java_external) {
        /* MUST match pass_parallel.c. */
        if (scoped->verdict == CBM_SITE_PROVEN) {
            return scoped->res;
        }
        /* Python LEGB fallback first (MUST match pass_parallel.c). */
        res = cbm_pipeline_resolve_bound_call(ctx->registry, ctx->gbuf, call, module_qn, imp_keys,
                                              imp_vals, imp_count, lang, result, caller_test);
        /* #3006: the parallel resolver re-picks a multi-candidate member call by
         * its receiver's name before the veto. Rust runs the same step here so
         * both routes pick the same owner. MUST match pass_parallel.c. */
        if (lang == CBM_LANG_RUST) {
            cbm_pipeline_field_type_hint(ctx->registry, ctx->gbuf, &res, call->callee_name,
                                         call_source_id);
        }
        /* Cross-language veto: a name-only guess never binds another
         * language's symbol (a JS app.get must not become Python's
         * builtins.dict.get). The vetoed answer becomes EMPTY here, before
         * the fallbacks below, so the route/HTTP classification still runs.
         * MUST match pass_parallel.c. */
        if (cbm_registry_name_guess_vetoed(ctx->registry, lang, &res)) {
            res = (cbm_resolution_t){0};
        }
        /* VB.NET member call with receiver-type evidence (the file
         * result's vb_call_receivers side array, extract_calls.c): bind the
         * declared owner, or refuse the weak name-only pick — a same-named
         * method of an unrelated class or test double must not answer.
         * MUST match pass_parallel.c. */
        if (lang == CBM_LANG_VISUALBASIC && vb_receiver_type) {
            if (vb_receiver_type[0]) {
                cbm_resolution_t typed = cbm_registry_resolve_vb_receiver(
                    ctx->registry, call->callee_name, vb_receiver_type, module_qn, imp_vals,
                    imp_count, caller_test);
                if (typed.qualified_name) {
                    res = typed;
                } else if (cbm_suppress_weak_member_match(true, true, res.strategy)) {
                    res = (cbm_resolution_t){0};
                }
            } else {
                /* "" marks a self-rooted call (Me.X() / MyClass.X() reduced
                 * to the bare member, or a Me.F.M chain whose F the class
                 * does not declare): the member belongs to the caller's own
                 * class when it declares one (R2); a weak short-name pick
                 * onto anything else (an unrelated Field/Const) is refused. */
                bool self_bound = false;
                const cbm_gbuf_node_t *self_node = cbm_vb_self_member(
                    ctx->gbuf, module_qn, call->enclosing_func_qn, call->callee_name);
                if (self_node) {
                    res = (cbm_resolution_t){self_node->qualified_name, "vb_self_member", 0.90, 1};
                    self_bound = true;
                }
                if (!self_bound && cbm_suppress_weak_member_match(true, true, res.strategy)) {
                    res = (cbm_resolution_t){0};
                }
            }
        }
    }
    return res;
}

static int calls_emit_import_service(cbm_pipeline_ctx_t *ctx, const CBMCall *call,
                                     const cbm_gbuf_node_t *source_node, const char *rel,
                                     CBMLanguage lang, const CBMImportArray *imports,
                                     cbm_external_import_index_t *ext_imports,
                                     CBMCallEvidence *evidence) {
    /* A callee an import binds to an external client library
     * (`send` under `from paho.mqtt import publish as send`): spelled
     * through its import, then classified. MUST match pass_parallel.c. */
    char spelled[CBM_SZ_512];
    cbm_svc_kind_t isvc =
        cbm_pipeline_external_import_service(ext_imports, ctx->gbuf, ctx->project_name, rel, lang,
                                             imports, call, spelled, sizeof(spelled));
    if (isvc != CBM_SVC_NONE) {
        CBMCall through = *call;
        through.callee_name = spelled;
        cbm_resolution_t imp_res = {.qualified_name = spelled,
                                    .confidence = PC_SVC_PATTERN_CONF,
                                    .strategy = "import_binding",
                                    .candidate_count = 0};
        evidence->calls_emitted |=
            emit_http_async_edge(ctx, &through, source_node, NULL, &imp_res, isvc, false);
        return SKIP_ONE;
    }
    return 0;
}

/* Resolve one call and emit the appropriate edge. Returns 1 if resolved, 0 if not. */
static int resolve_single_call(cbm_pipeline_ctx_t *ctx, CBMCall *call, const CBMFileResult *result,
                               const char *rel, const char *module_qn, const char **imp_keys,
                               const char **imp_vals, int imp_count, CBMLanguage lang,
                               const CBMImportArray *imports, const char *route_mount,
                               const cbm_php_vendor_names_t *php_vendor,
                               cbm_external_import_index_t *ext_imports,
                               const cbm_pipeline_lsp_index_t *lsp_index,
                               const cbm_pipeline_lsp_field_index_t *field_index,
                               CBMCallEvidence *evidence, cbm_site_file_t *site) {
    const CBMResolvedCallArray *lsp_calls = &result->resolved_calls;
    /* VB.NET receiver-type evidence lives in the file result's side array,
     * keyed by the call's index (review #3402: CBMCall keeps main's size). */
    const char *vb_receiver_type =
        lang == CBM_LANG_VISUALBASIC
            ? cbm_vb_call_receiver_type(result, (int)(call - result->calls.items))
            : NULL;
    const cbm_gbuf_node_t *source_node = calls_find_source(ctx, rel, call->enclosing_func_qn);
    if (!source_node) {
        return 0;
    }
    cbm_pipeline_emit_go_kit_grpc(ctx->gbuf, ctx->gbuf, source_node, call, module_qn, imp_keys,
                                  imp_vals, imp_count);
    /* The extractor read this route from its gorilla/mux chain; what its callee
     * resolves to adds nothing. MUST match pass_parallel.c. */
    if (call->mux_route) {
        CBMCall one = *call;
        const char *rest = call->http_method;
        char method[CBM_SZ_16];
        do {
            cbm_pipeline_mux_route_next(&one, &rest, method, sizeof(method));
            evidence->calls_emitted |=
                handle_route_registration(ctx, &one, source_node, module_qn, result, imp_keys,
                                          imp_vals, imp_count, route_mount, lang);
        } while (rest);
        return SKIP_ONE;
    }

    /* LSP-resolved calls take precedence over registry-textual matching.
     * Unique-tail fallbacks are JVM-only (see cbm_pipeline_lsp_allow_tail_match). */
    bool allow_tail = cbm_pipeline_lsp_allow_tail_match(lang);
    const CBMResolvedCall *lsp = cbm_pipeline_lsp_index_find(lsp_index, lsp_calls, call, allow_tail,
                                                             ctx->gbuf, ctx->project_name);
    /* Before the service patterns, which read a method named Get as a route
     * verb. MUST match pass_parallel.c. */
    if (cbm_pipeline_emit_grpc_stub(ctx->gbuf, source_node, lsp, call->callee_name, false,
                                    ctx->gbuf, ctx->project_name)) {
        return SKIP_ONE;
    }
    /* #1186: a PHP call on a vendor type (`new Request`, or a receiver the LSP
     * typed as an imported vendor class) takes the LSP result or no target: a
     * same-named project symbol found by name alone is never the vendor's.
     * Service/route classification below still runs. Mirrors pass_parallel.c. */
    bool php_vendor_call = cbm_pipeline_php_vendor_call(php_vendor, result, call) ||
                           cbm_pipeline_lsp_external_receiver(lsp);
    /* A Java call on a JDK/library type is never bound to a project method
     * found by name (no tail match, no registry guess). MUST match
     * pass_parallel.c. */
    bool java_external = cbm_pipeline_java_external_target(lang, lsp);
    bool lsp_self_target = false;
    if (calls_emit_lsp_target(ctx, call, lsp, allow_tail, java_external, lang, result, imports,
                              source_node, module_qn, imp_keys, imp_vals, imp_count, route_mount,
                              evidence, &lsp_self_target)) {
        return SKIP_ONE;
    }

    /* Synthetic semantic candidates (currently implicit C++ operators) are
     * valid calls only when the language resolver identifies a concrete
     * invocation target. Textual registry/service fallbacks would bind an
     * unresolved primitive expression such as `int + int` to an unrelated
     * project `operator+`, fabricating a CALLS edge. */
    if (call->requires_lsp_resolution) {
        return 0;
    }

    /* The shared cross-file layer (site_bind.h) is asked at every call no
     * engine row matched, here before the service classification so both
     * routes ask the same sites; a proven answer replaces the name chain
     * below. MUST match pass_parallel.c. */
    cbm_site_answer_t scoped = {.verdict = CBM_SITE_NO_ANSWER};
    if (!lsp) {
        scoped = cbm_pipeline_site_bind_call(site, call, source_node);
    }

    /* Before the service patterns: a method named Get or Delete reads as a
     * route verb below. MUST match pass_parallel.c. */
    if (lang == CBM_LANG_GO &&
        cbm_pipeline_emit_go_grpc_client(ctx->gbuf, source_node, call, lsp_index, lsp_calls,
                                         imports, imp_keys, imp_count, ctx->registry, ctx->gbuf,
                                         ctx->project_name)) {
        return SKIP_ONE;
    }

    /* A URL over imported constants (#1147): from here on the call has the URL
     * the constants make. Behind the steps that find the call by its place in
     * the file's array. MUST match pass_parallel.c. */
    CBMCall with_url;
    char imported_url[CBM_SZ_512];
    if (cbm_pipeline_imported_call_url(
            ctx->gbuf, ctx->project_name, rel, result, (int)(call - result->calls.items), imp_keys,
            imp_vals, imp_count, ext_imports, imported_url, sizeof(imported_url))) {
        with_url = *call;
        with_url.first_string_arg = imported_url;
        call = &with_url;
    }

    /* Service-pattern HTTP/ASYNC client call (`requests.get(url)`): the service
     * signal lives in the callee_name. The registry can mis-resolve such a call
     * to a spurious builtin short-name match (e.g. `requests.get` ->
     * `builtins.dict.get` via "get", strategy unique_name), which is non-empty
     * and not an HTTP pattern, so BOTH the empty-resolution and resolved-QN
     * service checks below miss it and the call is dropped. Detect it on the
     * callee_name FIRST so the HTTP_CALLS/ASYNC_CALLS edge is emitted regardless
     * (target is a synthesized route node, not the unindexed library). (#523)
     *
     * First, though: `api.get('/orders')` on an axios.create() instance (#1916).
     * The receiver's binding decides, not its spelling — without this the
     * verb suffix made it an Express route REGISTRATION below (a CALLS edge
     * to a phantom server route), and a receiver spelled `axiosInstance`
     * substring-matches the #523 check and loses its baseURL. */
    char client_url[CBM_SZ_512];
    if (cbm_pipeline_http_client_call_url(ctx->gbuf, ctx->project_name, rel, result, imp_keys,
                                          imp_vals, imp_count, call, client_url,
                                          sizeof(client_url))) {
        CBMCall routed = *call;
        routed.first_string_arg = client_url;
        cbm_resolution_t svc_res = {.qualified_name = call->callee_name,
                                    .confidence = PC_SVC_PATTERN_CONF,
                                    .strategy = "http_client_instance",
                                    .candidate_count = 0};
        evidence->calls_emitted |=
            emit_http_async_edge(ctx, &routed, source_node, NULL, &svc_res, CBM_SVC_HTTP, false);
        return SKIP_ONE;
    }
    /* A PHP call on a proven vendor class (#1186) or a Rust call on a proven
     * external crate client (#3114) is classified by that external QN: it skips
     * the registry below, so the route-verb fallback would otherwise mint a
     * route registration for `GuzzleClient::get('/x')` or `client.get("/x")`.
     * An LSP row with a graph target returned above. MUST match pass_parallel.c. */
    bool rust_external = cbm_pipeline_rust_call_external(lang, lsp, ctx->project_name,
                                                         call->callee_name, imp_keys, imp_count);
    cbm_svc_kind_t csvc;
    const char *svc_name = cbm_pipeline_service_name(call, lsp, rust_external, &csvc);
    csvc = cbm_pipeline_java_http_kind(lang, call, lsp, NULL, lsp_index, lsp_calls, ctx->gbuf,
                                       ctx->project_name, csvc);
    cbm_resolution_t svc_res = {.qualified_name = svc_name,
                                .confidence = PC_SVC_PATTERN_CONF,
                                .strategy = "service_pattern",
                                .candidate_count = 0};
    if (calls_emit_service_call(ctx, call, source_node, csvc, &svc_res, evidence)) {
        return SKIP_ONE;
    }

    /* Swift label-compatible overload selection (#2061). count > 0: emit an
     * edge to every compatible candidate and stop. count < 0: project symbols
     * share this name but none matches the call's labels — a bare-name
     * registry match would bind a WRONG overload, so resolution is skipped
     * and the call falls through as unresolved; the empty-resolution service
     * fallbacks below still run, mirroring the Swift block in pass_parallel.c
     * (service edges survive overload suppression, per #523/#606/#856).
     * count == 0: no overload metadata for this name — resolve normally. */
    /* Not after an LSP answer that named the caller: the file's other types
     * with that labelled name are a pick by name, like the registry's below
     * (cbm_registry_self_target_fallback_explained). MUST match
     * pass_parallel.c. */
    int swift_candidates = 0;
    if (lang == CBM_LANG_SWIFT && !lsp_self_target) {
        const char *candidates[CBM_SZ_256];
        swift_candidates =
            cbm_registry_swift_candidates_in_file(ctx->registry, call, result, ctx->gbuf, module_qn,
                                                  imp_vals, imp_count, candidates, CBM_SZ_256);
        if (swift_candidates > 0) {
            int emitted = 0;
            for (int i = 0; i < swift_candidates; i++) {
                const cbm_gbuf_node_t *target = cbm_gbuf_find_by_qn(ctx->gbuf, candidates[i]);
                if (target && target->id != source_node->id) {
                    cbm_resolution_t selected = {.qualified_name = candidates[i],
                                                 .strategy = "swift_labels",
                                                 .confidence = swift_candidates == SKIP_ONE
                                                                   ? PC_SWIFT_SINGLE_CONF
                                                                   : PC_SWIFT_AMBIGUOUS_CONF,
                                                 .candidate_count = swift_candidates};
                    evidence->candidate_qn =
                        swift_candidates == SKIP_ONE ? target->qualified_name : NULL;
                    evidence->calls_emitted |= emit_classified_edge(
                        ctx, call, source_node, target, &selected, module_qn, result, imp_keys,
                        imp_vals, imp_count, false, route_mount, lang);
                    emitted++;
                }
            }
            return emitted > 0 ? SKIP_ONE : 0;
        }
    }

    /* A Rust call the LSP placed on an EXTERNAL symbol has no graph node. The
     * textual registry must not bind it to a same-named project method. */
    cbm_resolution_t res = {0};
    if (swift_candidates >= 0) {
        res = calls_registry_resolution(ctx, call, module_qn, imp_keys, imp_vals, imp_count, lang,
                                        rust_external, php_vendor_call, java_external,
                                        cbm_pipeline_caller_is_test(source_node, rel, lang),
                                        &scoped, result, vb_receiver_type, source_node->id);
    }
    /* `p->open(fd)`: the registry does not split a callee on the arrow, and a
     * member is not a name it could resolve anyway. The object's type decides,
     * exactly as for the dot call handled further down. MUST match
     * pass_parallel.c. */
    bool arrow_bound = false;
    if ((!res.qualified_name || res.qualified_name[0] == '\0') &&
        cbm_c_arrow_member_call(lang, call->callee_name)) {
        arrow_bound = cbm_pipeline_c_member_call_resolve(
                          lsp_calls, field_index, ctx->gbuf, ctx->registry, ctx->project_name, call,
                          cbm_c_member_rule_file(lang, rel), &res) != NULL;
    }
    /* The LSP answer named the caller itself and was set aside for the name
     * chain (#3484). A recursive call or an overload's call to another
     * overload names the caller for real, so a pick by name alone does not
     * replace it: the LSP answer stands and is dropped below as a self-call,
     * instead of binding some other class's method with that name. No answer
     * at all stays empty, so the unresolved-call fallbacks still run. MUST
     * match pass_parallel.c. */
    if (lsp_self_target && res.qualified_name && res.qualified_name[0] &&
        !cbm_registry_self_target_fallback_explained(res.strategy, call->callee_name)) {
        res = (cbm_resolution_t){source_node->qualified_name,
                                 lsp->strategy ? lsp->strategy : "lsp_override",
                                 (double)lsp->confidence, 1};
    }
    /* A call that starts another program (subprocess.run, exec.Command,
     * posix_spawn): a SPAWNS edge to its Process node instead of a CALLS
     * edge. MUST match pass_parallel.c. */
    cbm_pipeline_spawn_t spawn;
    if (cbm_pipeline_spawn_site(ctx->gbuf, lang, call, imports, &res, &spawn)) {
        cbm_pipeline_emit_spawn(ctx->gbuf, source_node, call, &spawn);
        return SKIP_ONE;
    }
    /* Go: `http.Get` under `import "net/http"` names that package, whatever
     * project `Get` the registry matched by name (#2538). MUST match
     * pass_parallel.c. */
    if (lang == CBM_LANG_GO && calls_emit_import_service(ctx, call, source_node, rel, lang, imports,
                                                         ext_imports, evidence)) {
        return SKIP_ONE;
    }
    if (!res.qualified_name || res.qualified_name[0] == '\0') {
        /* Resolution is empty when the callee belongs to an EXTERNAL client
         * library whose source is not in the indexed tree (e.g. `requests.get`,
         * `httpx.post`) — the import map skips it (no node) and no project symbol
         * matches. The service-pattern signal lives in the RAW callee_name
         * ("requests.get" contains "requests"), so classify on that and emit the
         * HTTP_CALLS/ASYNC_CALLS edge directly (target is a synthesized route
         * node, not the absent library). Without this the call is dropped and
         * cross-repo matching finds no edge to match (#523). The parallel path
         * has the equivalent empty-resolution fallback in resolve_file_calls.
         *
         * Native `fetch()` (#856) belongs here too, not in the substring
         * tables above: it only counts as the global API once resolution has
         * already failed to find a local/imported `fetch` definition. */
        /* Route registration on an unresolvable callee (#952): facade-style
         * Laravel (`Route::get('/x', ...)`) — the facade class lives in
         * vendor/ and is never indexed, so resolution is ALWAYS empty in real
         * apps. Classify by callee suffix + path-shaped first arg, exactly
         * like the parallel path's callee_suffix fallback; without this the
         * sequential path minted zero Route nodes for such files. */
        if (calls_emit_unresolved_service(ctx, call, source_node, module_qn, result, imp_keys,
                                          imp_vals, imp_count, route_mount, lang, rust_external,
                                          csvc, evidence)) {
            return SKIP_ONE;
        }
        /* An unresolved route verb that registers nothing may still name a URL
         * in an argument (`self.client.post(self.make_url("v2/users")?)` on an
         * external Rust client, #2848). MUST match the unresolved route-verb
         * branch of pass_parallel.c. */
        if (cbm_service_pattern_route_method(call->callee_name) != NULL) {
            cbm_pipeline_detect_url_in_args(ctx->gbuf, source_node, call, CBM_SVC_NONE, lang);
        }
        return calls_emit_import_service(ctx, call, source_node, rel, lang, imports, ext_imports,
                                         evidence);
    }

    /* Perl call-graph noise guard (#476). Perl has no LSP resolver, so the
     * generic registry chain is the only resolver; for builtins (push/shift/
     * keys/...) and method calls ($obj->m with an unresolved receiver), a *weak*
     * cross-file short-name match to a project sub sharing the name is almost
     * always a false positive. Suppress only those weak matches; KEEP the
     * high-confidence same_module / import_map strategies so a genuine
     * same-file or imported call to a builtin-named sub still resolves. Gated
     * to Perl — other languages are unaffected. */
    if (cbm_perl_suppress_generic_match(lang == CBM_LANG_PERL, call->is_method, call->callee_name,
                                        res.strategy)) {
        return 0;
    }

    /* Dynamic-language weak-member suppression (#592/#606/#1276). A member call
     * x.foo() only reaches the registry when the language's LSP could not
     * resolve the receiver type (the LSP block above already returned for
     * type-resolved calls, including the "resolved but target out of gbuf"
     * fall-through). Binding such a call by a weak short-name strategy
     * fabricates an edge (`re.test()` -> a project `test`,
     * `accelerator.print()` -> MockAccelerator.print). Rather than drop it here
     * — which would also skip the service bypasses below and
     * emit_classified_edge's route/HTTP/CONFIG branches — defer to
     * emit_classified_edge and suppress ONLY the plain-CALLS fall-through, so
     * every service edge stays main-identical. res.strategy may be lsp_* here;
     * the helper's explicit drop-list leaves lsp_* untouched.
     *
     * This language set MUST match the one in pass_parallel.c exactly — a
     * language gated on only one resolver produces an edge on the sequential
     * path and not the parallel one (or vice versa), breaking MT determinism.
     * ArkTS belongs to the JS/TS family here (#1842); dropping it would
     * reintroduce the #592/#606 false-edge class for .ets files.
     *
     * Go (#1906) rides the same deferred-drop plumbing through its OWN
     * predicate: its drop-list differs (field_type_hint is receiver-aware for
     * Go, and unique_name drops only when import-unreachability-penalized), so
     * it composes via cbm_go_suppress_weak_method_match instead of widening
     * the shared gate. Same lockstep rule: mirror pass_parallel.c. */
    bool suppress_weak_member = lang == CBM_LANG_PYTHON || lang == CBM_LANG_JAVASCRIPT ||
                                lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX ||
                                lang == CBM_LANG_ARKTS ||
                                /* Files whose calls are embedded JS/TS (<script>
                                 * bodies): the calls carry the JS receiver flag
                                 * but the FILE language gated them out, so
                                 * generated Dokka pages bound localStorage.getItem
                                 * to a docs bundle (2026-09-16 probe: 4,207 junk
                                 * edges on JetBrains/Exposed). */
                                lang == CBM_LANG_HTML || lang == CBM_LANG_VUE ||
                                lang == CBM_LANG_SVELTE || lang == CBM_LANG_ASTRO ||
                                /* Swift flags only initializer calls `T.init(...)`
                                 * (#2379, extract_calls.c); every other Swift call
                                 * keeps is_method=false and is unaffected. */
                                lang == CBM_LANG_SWIFT;
    /* Bare-call local-binding suppression. A member call has a receiver the
     * guard above can reason about; a bare `run()` has none, so that guard
     * cannot see this class at all. The language set is the one the extractor
     * sets the flag for, and lives in the helper so that this gate and
     * pass_parallel.c's cannot diverge. */
    bool suppress_weak_local_binding = cbm_weak_local_binding_guard_lang(lang);
    /* The member guard's one exemption (Python, self/cls-rooted receiver,
     * unique_name, not a builtin type's method) — see
     * cbm_weak_member_unique_name_exempt. MUST match pass_parallel.c exactly. */
    /* #1355: `import { eq } from "drizzle-orm"` binds `eq` to a package that is
     * not in the indexed tree, so a project-wide same-name guess must not turn
     * `eq(...)` into a CALLS edge to an unrelated project `eq`. Joined to
     * drop_plain_call for the reason spelled out above: dropping the call here
     * would also skip route/HTTP/CONFIG classification, and a route
     * registration reached through a static import (`import static
     * spark.Spark.get` + `get("/x", handler)`) is exactly a bare call bound by
     * a package specifier. Suppressing only the plain-CALLS fall-through keeps
     * every Route node and service edge main-identical. */
    bool drop_plain_call =
        (cbm_suppress_weak_member_match(suppress_weak_member, call->is_method, res.strategy) &&
         !cbm_weak_member_unique_name_exempt(lang == CBM_LANG_PYTHON,
                                             call->receiver_is_self_attribute, call->callee_name,
                                             res.strategy)) ||
        /* F# value receivers and the standard .NET members: MUST match the
         * other resolver exactly. */
        cbm_fsharp_suppress_dotnet_member(lang == CBM_LANG_FSHARP, call->callee_name,
                                          res.strategy) ||
        cbm_suppress_paren_index_call(lang, call->callee_is_locally_bound) ||
        cbm_suppress_weak_local_binding_call(suppress_weak_local_binding,
                                             call->callee_is_locally_bound, res.strategy) ||
        cbm_js_binding_contradicts(ctx->registry, lang, call, result, ctx->gbuf, rel, &res,
                                   imp_keys, imp_vals, imp_count) ||
        cbm_go_suppress_weak_method_match(lang == CBM_LANG_GO, call->is_method, res.strategy,
                                          res.confidence) ||
        /* A Go call on a type or package the engine places outside the project
         * is no namesake of this project's. MUST match pass_parallel.c. */
        (lang == CBM_LANG_GO && cbm_pipeline_go_name_guess_foreign(
                                    lsp_index, lsp_calls, call, res.strategy, imports, imp_keys,
                                    imp_count, ctx->registry, ctx->gbuf, ctx->project_name)) ||
        /* Import-binding suppression (#2127): an external `from m import f`
         * binds `f` for the whole module, so a weak short-name match onto a
         * project `X.f` outside m is fabricated. Python-only (the import
         * paths are module chains) — MUST match pass_parallel.c exactly. */
        (lang == CBM_LANG_PYTHON && cbm_suppress_weak_import_bound_call(true, true, res.strategy) &&
         cbm_python_import_binding_contradicts(imports, call->callee_name, res.qualified_name,
                                               ctx->gbuf, ctx->project_name, rel)) ||
        /* `click.command()` is no method of a class (Group.command): a module
         * has none. MUST match pass_parallel.c exactly. */
        (lang == CBM_LANG_PYTHON && cbm_pipeline_python_module_has_no_method(
                                        lsp_index, lsp_calls, call, &res, ctx->registry)) ||
        cbm_suppress_external_import_shadow(call->callee_name, res.strategy, imports, imp_keys,
                                            imp_count, cbm_pipeline_get_pkgmap(),
                                            cbm_pipeline_get_nsmap()) ||
        /* MUST match pass_parallel.c exactly. */
        cbm_call_names_other_kind(ctx->registry, call, res.qualified_name) ||
        /* MUST match pass_parallel.c exactly. */
        (lang == CBM_LANG_PHP && cbm_suppress_weak_member_match(true, true, res.strategy) &&
         cbm_pipeline_lsp_index_php_receiver_unindexed(lsp_index, lsp_calls, call, ctx->registry,
                                                       ctx->gbuf)) ||
        /* Same-module bound-receiver suppression (#1128): `axios.get()` with
         * axios imported must not bind the `get` this file happens to define.
         * The language list is inside the helper - MUST match pass_parallel.c. */
        cbm_suppress_same_module_bound_receiver(lang, call->is_method, call->callee_name,
                                                res.qualified_name, res.strategy, imports,
                                                call->receiver_is_amd_dependency);

    /* Service-pattern HTTP/ASYNC calls to an EXTERNAL client library (e.g.
     * `requests.get("/api/orders/{id}")`) resolve to a QN containing the library
     * name ("requests"), but that library is not in the indexed tree so
     * cbm_gbuf_find_by_qn returns NULL. The edge target for such calls is a
     * SYNTHESIZED route node (create_svc_route_node), not the library node, so
     * the missing target must NOT drop the call — otherwise no HTTP_CALLS edge
     * is written and cross-repo matching finds nothing (#523). Emit directly
     * when the call carries a URL/topic first argument. */
    const cbm_gbuf_node_t *target_node = cbm_gbuf_find_by_qn(ctx->gbuf, res.qualified_name);
    if (calls_emit_service_call(
            ctx, call, source_node,
            cbm_service_pattern_match_in_project(res.qualified_name, NULL,
                                                 target_node ? ctx->project_name : NULL),
            &res, evidence)) {
        return SKIP_ONE;
    }

    if (!target_node || cbm_pipeline_is_own_target(source_node, target_node)) {
        return 0;
    }
    /* A call that resolved onto a struct Field: refused across languages and
     * for a bare C call; a C/C++ member call takes the Field its object's type
     * names instead of the one the member name happened to find. */
    target_node = calls_field_target(ctx, call, lsp_calls, field_index, lang, rel, source_node,
                                     target_node, arrow_bound, &res, vb_receiver_type);
    if (!target_node) {
        return 0;
    }
    /* C++ bare call resolved by name alone onto an unrelated class Method
     * (#3475). MUST match pass_parallel.c exactly. */
    if (cbm_cpp_suppress_bare_method_call(ctx->gbuf, lang, module_qn, call->callee_name,
                                          target_node->label, source_node->qualified_name,
                                          target_node->qualified_name, res.strategy)) {
        return 0;
    }
    /* #725: suffix_match is language-agnostic and will attach a Python
     * Store.commit() call to a JS function named commit (or a Bash main
     * to a Python main). Drop that weak cross-language edge. */
    if (cbm_suppress_cross_language_suffix_match(lang, target_node->file_path, res.strategy)) {
        /* Refusing the binding leaves the callee unresolved, and an
         * unresolved route-registration callee is still a registration:
         * `Route::get('/x', ...)` beside a JS `get`, `app.get('/x', h)`
         * beside a Python `get`. Give it the same Route the #952
         * unresolved-callee fallback above mints, and nothing else. Dropping
         * the whole call lost every GET registration in a mixed-language repo
         * while POST (no `post` to collide with) survived. */
        return calls_emit_route_call(ctx, call, source_node, module_qn, result, imp_keys, imp_vals,
                                     imp_count, route_mount, lang, evidence);
    }
    /* A Java or VB.NET call never targets data — see
     * cbm_java_suppress_call_to_data_member. The language gate is
     * cbm_call_never_names_data, shared with pass_parallel.c so the two
     * resolvers cannot diverge. */
    if (cbm_java_suppress_call_to_data_member(cbm_call_never_names_data(lang),
                                              target_node->label)) {
        return 0;
    }
    /* A bare Go `init(...)` calls a local closure or parameter: never a
     * package init (unreferable in Go) and never a same-named method found
     * by name alone — see cbm_go_suppress_bare_init_bind. MUST match
     * pass_parallel.c exactly. */
    if (cbm_go_suppress_bare_init_bind(lang == CBM_LANG_GO, call->is_method, call->callee_name,
                                       res.strategy, target_node->label)) {
        return 0;
    }
    /* Go's go/build model forbids non-_test.go files from calling definitions
     * declared in _test.go files (#2037). A route registration whose verb
     * collided with a _test.go helper still gets its Route node. MUST match
     * pass_parallel.c exactly. */
    if (cbm_go_suppress_non_test_to_test(lang, rel, target_node->file_path, res.strategy)) {
        return calls_emit_route_call(ctx, call, source_node, module_qn, result, imp_keys, imp_vals,
                                     imp_count, route_mount, lang, evidence);
    }
    /* Python production code is not bound to a test by name alone. Only the
     * plain CALLS edge goes: an HTTP call keeps its Route. MUST match
     * pass_parallel.c exactly. */
    drop_plain_call =
        drop_plain_call || cbm_python_suppress_guess_into_tests(
                               lang, cbm_pipeline_caller_is_test(source_node, rel, lang),
                               target_node->file_path, res.strategy);
    /* Last: the record of a refused call is for one that no other rule drops. MUST match
     * pass_parallel.c exactly. */
    evidence->shared_member =
        !drop_plain_call && cbm_registry_shared_member_by_name(ctx->registry, ctx->gbuf, &res);
    drop_plain_call = drop_plain_call || evidence->shared_member;
    evidence->candidate_qn = target_node->qualified_name;
    evidence->calls_emitted |=
        emit_classified_edge(ctx, call, source_node, target_node, &res, module_qn, result, imp_keys,
                             imp_vals, imp_count, drop_plain_call, route_mount, lang);
    return SKIP_ONE;
}

/* ObjectScript: build a method-QN -> return-type table from the Method nodes
 * already in the graph buffer (definitions pass ran first). Scalar return types
 * (%String, %Integer, ...) are skipped since they cannot host method dispatch.
 * Returns NULL when no usable entries exist. Caller owns the heap table. */
static CBMReturnTypeTable *build_return_type_table(const cbm_gbuf_t *gbuf) {
    if (!gbuf) {
        return NULL;
    }
    const cbm_gbuf_node_t **method_nodes = NULL;
    int method_count = 0;
    if (cbm_gbuf_find_by_label(gbuf, "Method", &method_nodes, &method_count) != 0 ||
        method_count <= 0 || !method_nodes) {
        return NULL;
    }

    CBMReturnTypeTable *rtt = (CBMReturnTypeTable *)calloc(1, sizeof(CBMReturnTypeTable));
    if (!rtt) {
        return NULL;
    }

    static const char *scalar_types[] = {"%String",    "%Integer", "%Float", "%Boolean",
                                         "%Status",    "%Numeric", "%Date",  "%Time",
                                         "%TimeStamp", "%Binary",  NULL};

    for (int i = 0; i < method_count && rtt->count < CBM_RETURN_TYPE_TABLE_CAP; i++) {
        const cbm_gbuf_node_t *n = method_nodes[i];
        /* A bounded table for methods found by name: never a node only typed rules reach. */
        if (!n->qualified_name || !n->properties_json || !cbm_gbuf_node_name_lookup(n)) {
            continue;
        }

        const char *p = strstr(n->properties_json, "\"return_type\":");
        if (!p) {
            continue;
        }
        p += 14; /* strlen("\"return_type\":") */
        while (*p == ' ') {
            p++;
        }
        if (*p != '"') {
            continue;
        }
        p++;
        const char *end = strchr(p, '"');
        if (!end) {
            continue;
        }
        int rtlen = (int)(end - p);
        if (rtlen <= 0 || rtlen > 255) {
            continue;
        }

        char rt_buf[256];
        memcpy(rt_buf, p, (size_t)rtlen);
        rt_buf[rtlen] = '\0';

        bool is_scalar = false;
        for (int si = 0; scalar_types[si]; si++) {
            if (strcmp(rt_buf, scalar_types[si]) == 0) {
                is_scalar = true;
                break;
            }
        }
        if (is_scalar) {
            continue;
        }

        rtt->entries[rtt->count].method_qn = n->qualified_name;
        rtt->entries[rtt->count].return_type = strdup(rt_buf);
        rtt->count++;
    }
    if (rtt->count == 0) {
        free(rtt);
        return NULL;
    }
    return rtt;
}

static CBMFileResult *calls_get_or_extract(cbm_pipeline_ctx_t *ctx, int idx,
                                           const cbm_file_info_t *fi, bool *owned) {
    *owned = false;
    if (ctx->result_cache && ctx->result_cache[idx]) {
        return ctx->result_cache[idx];
    }
    int slen = 0;
    char *src = read_file(fi->path, &slen);
    if (!src) {
        if (slen != 0) {
            (void)cbm_pipeline_test_extraction_ok(ctx, fi->language, NULL);
        }
        return NULL;
    }
    CBMIncludeScope include_scope = cbm_pipeline_include_scope(ctx);
    CBMFileResult *r = cbm_pipeline_test_force_extract_null(ctx, fi->language)
                           ? NULL
                           : cbm_extract_file_ex_with_tests(
                                 src, slen, fi->language, ctx->project_name, fi->rel_path,
                                 CBM_EXTRACT_BUDGET, NULL, NULL, ctx->macro_table,
                                 ctx->return_type_table, ctx->test_declarations, &include_scope);
    free(src);
    (void)cbm_pipeline_test_extraction_ok(ctx, fi->language, r);
    if (r) {
        *owned = true;
    }
    return r;
}

int cbm_pipeline_pass_calls(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count) {
    cbm_log_info("pass.start", "pass", "calls", "files", itoa_log(file_count));

    /* ObjectScript: build the method-return-type table from the definitions
     * already in the graph buffer so `Set x = obj.Method()` can resolve x's
     * class for subsequent x.Method() dispatch. NULL if no Method nodes. */
    if (!ctx->return_type_table) {
        CBMReturnTypeTable *rtt = build_return_type_table(ctx->gbuf);
        if (rtt) {
            ctx->return_type_table = rtt;
        }
    }

    int total_calls = 0;
    int resolved = 0;
    int unresolved = 0;
    int errors = 0;
    /* the shared layer's memo for this pass (site_bind.h) */
    cbm_site_memo_t *site_memo = NULL;

    for (int i = 0; i < file_count; i++) {
        if (cbm_pipeline_check_cancel(ctx)) {
            cbm_pipeline_site_memo_free(site_memo);
            return CBM_NOT_FOUND;
        }

        const char *rel = files[i].rel_path;
        bool result_owned = false;
        CBMFileResult *result = calls_get_or_extract(ctx, i, &files[i], &result_owned);
        if (!result) {
            if (atomic_load(&ctx->test_declarations_failed)) {
                cbm_pipeline_site_memo_free(site_memo);
                return CBM_PIPELINE_ABORT_PRESERVE_DB;
            }
            errors++;
            continue;
        }

        if (!cbm_pipeline_test_result_ok(ctx, result)) {
            if (result_owned) {
                cbm_free_result(result);
            }
            cbm_pipeline_site_memo_free(site_memo);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }

        if (result->calls.count == 0) {
            cbm_pipeline_record_unresolved_calls(ctx->pipeline, rel, result, NULL);
            if (result_owned) {
                cbm_free_result(result);
            }
            continue;
        }

        CBMCallEvidence *evidence = calls_evidence_new(ctx->pipeline, result);

        /* Build import map for this file */
        const char **imp_keys = NULL;
        const char **imp_vals = NULL;
        int imp_count = 0;
        bool imp_vals_owned = false;
        build_import_map(ctx, rel, files[i].language, result, &imp_keys, &imp_vals, &imp_count,
                         &imp_vals_owned);
        cbm_php_vendor_names_t php_vendor;
        cbm_pipeline_php_vendor_names_build(ctx->gbuf, ctx->project_name, rel, result, &php_vendor);

        /* Compute module QN for same-module resolution (directory-based for
         * Java/Go so it matches their def-node QNs in the registry). */
        char *module_qn = cbm_pipeline_fqn_module_dir(ctx->project_name, rel,
                                                      pc_module_is_dir(files[i].language));

        /* Framework mount of this file's routes (Laravel 11+ withRouting, #1146). */
        char route_mount[CBM_SZ_128];
        cbm_laravel_file_route_mount(ctx->repo_path, rel, files[i].language, result, route_mount,
                                     sizeof(route_mount));

        /* The file's engine rows by caller, leaf and span: one lookup per call
         * instead of a scan of every row (shared with pass_parallel.c). */
        cbm_pipeline_lsp_index_t lsp_index;
        cbm_pipeline_lsp_index_build(&lsp_index, &result->resolved_calls, ctx->gbuf,
                                     ctx->project_name,
                                     cbm_pipeline_lsp_allow_tail_match(files[i].language));
        /* The owners of member calls (`cb->close(ctx)`), a C-family rule. */
        cbm_pipeline_lsp_field_index_t field_index = {0};
        const bool field_index_ready =
            (files[i].language == CBM_LANG_C || files[i].language == CBM_LANG_CPP ||
             files[i].language == CBM_LANG_CUDA) &&
            cbm_pipeline_lsp_field_index_build(&result->resolved_calls, &field_index);

        /* Resolve each call.
         * WHY: the registry borrows project_names from _begin until
         * cbm_registry_project_names_end() after the call loop, so the array
         * must live in the loop body, not inside the Rust branch. */
        // cppcheck-suppress variableScope
        const char *project_names[CBM_SZ_256];
        if (files[i].language == CBM_LANG_RUST) {
            /* Fill first, then publish: one argument list must not both fill
             * and pass the array (evaluation order is unspecified). */
            int project_name_count = cbm_pipeline_rust_project_import_names(
                ctx, rel, &result->imports, project_names, CBM_SZ_256);
            cbm_registry_project_names_begin(project_names, project_name_count);
        }
        cbm_external_import_index_t ext_imports = {0};
        cbm_registry_caller_file_begin(ctx->gbuf, rel);
        cbm_spawn_file_begin(result->imports.items, result->imports.count);
        cbm_site_file_t site;
        cbm_pipeline_site_bind_begin(&site, ctx, ctx->gbuf, rel, files[i].language, result,
                                     &site_memo, evidence);
        for (int c = 0; c < result->calls.count; c++) {
            CBMCall *call = &result->calls.items[c];
            if (!call->callee_name) {
                continue;
            }
            CBMCallEvidence fallback = {0};
            total_calls++;
            if (resolve_single_call(ctx, call, result, rel, module_qn, imp_keys, imp_vals,
                                    imp_count, files[i].language, &result->imports, route_mount,
                                    &php_vendor, &ext_imports, &lsp_index,
                                    field_index_ready ? &field_index : NULL,
                                    calls_evidence_at(evidence, c, &fallback), &site)) {
                resolved++;
            } else {
                unresolved++;
            }
        }
        cbm_pipeline_site_bind_end(&site, ctx->gbuf);
        cbm_spawn_file_end();
        cbm_registry_caller_file_end();
        cbm_registry_project_names_end();
        cbm_pipeline_external_import_index_free(&ext_imports);
        cbm_pipeline_lsp_index_free(&lsp_index);
        cbm_pipeline_lsp_field_index_free(&field_index);

        cbm_pipeline_note_shared_member_calls(result, evidence);
        cbm_pipeline_record_unresolved_calls(ctx->pipeline, rel, result, evidence);
        cbm_free(CBM_MEM_CLASS_RESOLVE, evidence);
        free(module_qn);
        cbm_pipeline_php_vendor_names_free(&php_vendor);
        free_import_map(imp_keys, imp_vals, imp_count, imp_vals_owned);
        if (result_owned) {
            cbm_free_result(result);
        }
    }

    cbm_pipeline_site_memo_free(site_memo);
    cbm_log_info("pass.done", "pass", "calls", "total", itoa_log(total_calls), "resolved",
                 itoa_log(resolved), "unresolved", itoa_log(unresolved), "errors",
                 itoa_log(errors));

    /* The post-resolve step's calls slot, as every other path runs it. */
    cbm_pipeline_post_resolve_calls(ctx, files, file_count);

    return 0;
}

/* The post-resolve step's calls slot (pipeline_internal.h): the CALLS edges a
 * file's own content decides after resolve, before the TESTS pass reads every
 * CALLS edge. Needs ctx->result_cache to hold these files' results. */
void cbm_pipeline_post_resolve_calls(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                     int file_count) {
    cbm_pipeline_pass_fastapi_depends(ctx, files, file_count);
}

/* ── FastAPI Depends() tracking ──────────────────────────────────── */
/* Scans Python function signatures for Depends(func_ref) patterns and
 * creates CALLS edges from the endpoint to the dependency function.
 * Without this, FastAPI auth/DI functions appear as dead code (in_degree=0). */

/* Extract Python function signature text from source starting at given line. Caller frees. */
static char *extract_py_signature(const char *source, int start_line, int end_line) {
    int sig_end = start_line + PC_SIG_SCAN;
    if (end_line > 0 && sig_end > end_line) {
        sig_end = end_line;
    }
    const char *p = source;
    int line = SKIP_ONE;
    while (*p && line < start_line) {
        if (*p == '\n') {
            line++;
        }
        p++;
    }
    const char *sig_start = p;
    while (*p && line < sig_end) {
        if (*p == '\n') {
            line++;
        }
        p++;
        if (p > sig_start + SKIP_ONE && p[-SKIP_ONE] == ':' && p[-PAIR_LEN] == ')') {
            break;
        }
    }
    size_t sig_len = (size_t)(p - sig_start);
    char *sig = malloc(sig_len + SKIP_ONE);
    if (!sig) {
        return NULL;
    }
    memcpy(sig, sig_start, sig_len);
    sig[sig_len] = '\0';
    return sig;
}

/* Scan one function's signature for Depends(func_ref) and create CALLS edges. */
static int scan_depends_in_sig(cbm_pipeline_ctx_t *ctx, const cbm_regex_t *re, const char *sig,
                               const CBMDefinition *def, const char *module_qn, const char **ik,
                               const char **iv, int ic) {
    int count = 0;
    cbm_regmatch_t match[PC_REGEX_GRP];
    const char *scan = sig;
    while (cbm_regexec(re, scan, PC_REGEX_GRP, match, 0) == 0) {
        int ref_len = match[SKIP_ONE].rm_eo - match[SKIP_ONE].rm_so;
        char func_ref[CBM_SZ_256];
        if (ref_len >= (int)sizeof(func_ref)) {
            ref_len = (int)sizeof(func_ref) - SKIP_ONE;
        }
        memcpy(func_ref, scan + match[SKIP_ONE].rm_so, (size_t)ref_len);
        func_ref[ref_len] = '\0';
        cbm_resolution_t res = cbm_registry_resolve_lang(ctx->registry, func_ref, module_qn, ik, iv,
                                                         ic, CBM_LANG_PYTHON);
        if (res.qualified_name && res.qualified_name[0] != '\0') {
            const cbm_gbuf_node_t *sn = cbm_gbuf_find_by_qn(ctx->gbuf, def->qualified_name);
            const cbm_gbuf_node_t *tn = cbm_gbuf_find_by_qn(ctx->gbuf, res.qualified_name);
            if (sn && tn && sn->id != tn->id) {
                cbm_gbuf_insert_edge(ctx->gbuf, sn->id, tn->id, "CALLS",
                                     "{\"confidence\":0.95,\"strategy\":\"fastapi_depends\"}");
                count++;
            }
        }
        scan += match[0].rm_eo;
    }
    return count;
}

static bool is_callable_def(const CBMDefinition *def) {
    return def->qualified_name && def->start_line > 0 && def->label &&
           (strcmp(def->label, "Function") == 0 || strcmp(def->label, "Method") == 0);
}

static bool file_has_depends_call(const CBMFileResult *result) {
    for (int c = 0; c < result->calls.count; c++) {
        if (result->calls.items[c].callee_name &&
            strcmp(result->calls.items[c].callee_name, "Depends") == 0) {
            return true;
        }
    }
    return false;
}

void cbm_pipeline_pass_fastapi_depends(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                       int file_count) {
    cbm_regex_t depends_re;
    if (cbm_regcomp(&depends_re, "Depends\\(([A-Za-z_][A-Za-z0-9_.]*)", CBM_REG_EXTENDED) != 0) {
        return;
    }

    int edge_count = 0;
    for (int i = 0; i < file_count; i++) {
        if (files[i].language != CBM_LANG_PYTHON) {
            continue;
        }
        if (cbm_pipeline_check_cancel(ctx)) {
            break;
        }

        bool loaded_spill = false;
        CBMFileResult *result =
            ctx->result_cache
                ? cbm_pipeline_result_acquire(ctx, ctx->result_cache, i, NULL, &loaded_spill)
                : NULL;
        if (!result || !file_has_depends_call(result)) {
            if (loaded_spill && result) {
                cbm_free_result(result);
            }
            continue;
        }

        /* Read source and scan for Depends(func_ref) in function signatures */
        int source_len = 0;
        char *source = read_file(files[i].path, &source_len);
        if (!source) {
            if (loaded_spill) {
                cbm_free_result(result);
            }
            continue;
        }

        char *module_qn = cbm_pipeline_fqn_module_dir(ctx->project_name, files[i].rel_path,
                                                      pc_module_is_dir(files[i].language));

        /* Build import map for alias resolution */
        const char **imp_keys = NULL;
        const char **imp_vals = NULL;
        int imp_count = 0;
        bool imp_vals_owned = false;
        build_import_map(ctx, files[i].rel_path, files[i].language, result, &imp_keys, &imp_vals,
                         &imp_count, &imp_vals_owned);

        cbm_registry_caller_file_begin(ctx->gbuf, files[i].rel_path);
        for (int d = 0; d < result->defs.count; d++) {
            CBMDefinition *def = &result->defs.items[d];
            if (!is_callable_def(def)) {
                continue;
            }

            char *sig = extract_py_signature(source, (int)def->start_line, (int)def->end_line);
            if (!sig) {
                continue;
            }

            edge_count += scan_depends_in_sig(ctx, &depends_re, sig, def, module_qn, imp_keys,
                                              imp_vals, imp_count);
            free(sig);
        }
        cbm_registry_caller_file_end();

        free(module_qn);
        free_import_map(imp_keys, imp_vals, imp_count, imp_vals_owned);
        free(source);
        if (loaded_spill) {
            cbm_free_result(result);
        }
    }

    cbm_regfree(&depends_re);
    if (edge_count > 0) {
        cbm_log_info("pass.fastapi_depends", "edges", itoa_log(edge_count));
    }
}

/* DLL resolve tracking remains removed after associated builds received a
 * Windows Defender verdict. The verdict did not provide feature attribution;
 * see issue #89 for the historical observation. */
