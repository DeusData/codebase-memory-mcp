/*
 * pass_lsp_cross.c — Cross-file LSP type-aware call resolution pass.
 *
 * See pass_lsp_cross.h for the high-level contract. This file is the
 * pipeline glue that converts the existing per-file extraction state
 * (CBMDefinition / CBMImport / IMPORTS-edge gbuf state) into the input
 * shape each language LSP's cbm_run_X_lsp_cross expects, then merges
 * the resulting CBMResolvedCall entries back into per-file results.
 *
 * The pass is a no-op for any file whose CBMFileResult is missing or
 * whose language has no engine row (the engine table below). Per-LSP emit
 * functions dedup against entries already in
 * resolved_calls, so this pass is also idempotent — safe to invoke
 * multiple times if the pipeline gains a re-run path later.
 */
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/py_env.h"

#include "pipeline/lsp_surface.h"
#include "foundation/mem_core.h"
#include "foundation/mem.h"
#include "result_spill.h"
#include "resolve_stats.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_resolve.h"
#include "pipeline/rust_scope.h"
#include "pipeline/type_scope.h"
#include "callable_sig.h"
#include "lsp/go_lsp.h"
#include "lsp/c_lsp.h"
#include "lsp/py_lsp.h"
#include "lsp/ts_lsp.h"
#include "lsp/php_lsp.h"
#include "lsp/java_lsp.h"
#include "lsp/kotlin_lsp.h"
#include "lsp/ruby_lsp.h"
#include "lsp/rust_lsp.h"
#include "lsp/rust_cargo.h"
#include "lsp/lsp_work.h"
#include "doclink.h"            /* CBM_DOCLINK_TS_SCOPE_TAG */
#include "pipeline/doc_links.h" /* cbm_doclink_scope_t */
#include "graph_buffer/graph_buffer.h"
#include "discover/discover.h" /* cbm_language_for_filename (stored namespaces) */
#include "helpers.h"           /* cbm_fqn_module_source_lang */
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/dyn_array.h"
#include "foundation/log.h"
#include "foundation/platform.h"
#include "foundation/profile.h"
#include "foundation/compat_fs.h"
#include "foundation/compat.h"        /* CBM_TLS */
#include "foundation/compat_thread.h" /* cbm_mutex_t (the Kotlin reach memo) */

#include <yyjson/yyjson.h>

#include <ctype.h>
#include <stdio.h>
#include <stdint.h>
#include <limits.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <string.h>

/* ── Constants ─────────────────────────────────────────────────── */

enum {
    PXC_MAX_FILE_BYTES_FACTOR = 100, /* same cap pass_calls.c uses for source size */
    PXC_ITOA_BUF = 16,
};

/* The engine table (one row per type-aware engine) is defined below, after
 * the walk wrappers it points to. */
typedef struct pxc_engine pxc_engine_t;

/* Format an int into a thread-local rotating buffer for log key=value emission.
 * Mirrors the itoa_log helper in pass_calls.c — kept local so passes don't
 * grow a foundation-wide formatting API just for log output. */
static const char *itoa_buf(int val) {
    static _Thread_local char bufs[PXC_ITOA_BUF][PXC_ITOA_BUF];
    static _Thread_local int slot = 0;
    char *out = bufs[slot];
    slot = (slot + 1) & (PXC_ITOA_BUF - 1);
    snprintf(out, PXC_ITOA_BUF, "%d", val);
    return out;
}

/* ── Local helpers ─────────────────────────────────────────────── */

/* True for languages whose module QN is derived from the CONTAINING DIRECTORY
 * (Java package, Go package) rather than the filename stem. MUST match the
 * extraction-side cbm_lang_module_is_dir() in internal/cbm/helpers.c so the
 * cross-file LSP caller_qn agrees with the def-node QN (the lsp_resolve join
 * keys on exact equality). */
static bool pxc_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

/* Slurp a file into a malloc'd, NUL-terminated buffer. Mirrors the
 * read_file helper in pass_calls.c / pass_parallel.c (kept local so the
 * pipeline doesn't grow a public read-file API just for this pass). */
static char *pxc_read_file(const char *path, int *out_len) {
    FILE *f = cbm_fopen(path, "rb");
    if (!f)
        return NULL;
    (void)fseek(f, 0, SEEK_END);
    long size = ftell(f);
    (void)fseek(f, 0, SEEK_SET);
    if (size <= 0 || size > (long)PXC_MAX_FILE_BYTES_FACTOR * (long)CBM_SZ_1K * (long)CBM_SZ_1K) {
        (void)fclose(f);
        return NULL;
    }
    /* +pad: tree-sitter lexer lookahead reads past EOF; keep it in-bounds */
    enum { CBM_TS_LOOKAHEAD_PAD = 16 };
    char *buf = (char *)malloc((size_t)size + CBM_TS_LOOKAHEAD_PAD);
    if (!buf) {
        (void)fclose(f);
        return NULL;
    }
    size_t nread = fread(buf, 1, (size_t)size, f);
    (void)fclose(f);
    if (nread > (size_t)size)
        nread = (size_t)size;
    memset(buf + nread, 0, CBM_TS_LOOKAHEAD_PAD);
    *out_len = (int)nread;
    return buf;
}

/* Map a CBMDefinition.label to a CBMLSPDef.label. Per-language LSP registrars
 * only care about type-like containers (Class/Struct/Interface/Trait/Enum/Type)
 * plus Protocol/Function/Method — variables, modules, decorators, etc. are
 * skipped. Struct passes through so Rust/Go struct type-registration via the
 * cross-file LSP path is not dropped. */
/* The label a cross def keeps is a static spelling, never the result's own
 * pointer: in spill mode the CBMFileResult is freed (parked on disk) the
 * moment the collector is done with it, and the defs outlive it. A kept
 * spelling outside the table falls back to an arena copy. */
static const char *pxc_map_label(CBMArena *arena, const char *label) {
    if (!label)
        return NULL;
    if (cbm_label_is_type_like(label) || strcmp(label, "Protocol") == 0 ||
        strcmp(label, "Function") == 0 || strcmp(label, "Method") == 0 ||
        /* Properties reach the cross defs so the Kotlin registrar can attach
         * them as fields of their receiver type (kotlin_lookup_property_type
         * was blind across files, leaving property references to the
         * name-only fallback). Every registrar filters by explicit label, so
         * the other languages ignore Variable defs untouched. */
        strcmp(label, "Variable") == 0) {
        static const char *const canon[] = {"Class", "Struct",   "Interface", "Enum",   "Type",
                                            "Trait", "Protocol", "Function",  "Method", "Variable"};
        for (size_t i = 0; i < sizeof(canon) / sizeof(canon[0]); i++) {
            if (strcmp(label, canon[i]) == 0) {
                return canon[i];
            }
        }
        return arena ? cbm_arena_strdup(arena, label) : NULL;
    }
    return NULL;
}

/* Build the embedded_types "|"-separated string from base_classes[].
 * Returns NULL when there are no bases. Allocated in the supplied arena. */
static const char *pxc_join_pipe(CBMArena *arena, const char *const *items) {
    if (!items || !items[0])
        return NULL;
    int count = 0;
    size_t total = 0;
    for (int i = 0; items[i]; i++) {
        count++;
        total += strlen(items[i]);
    }
    if (count == 0)
        return NULL;
    /* count - 1 separators + NUL. */
    size_t bufsz = total + (size_t)(count - 1) + 1;
    char *buf = (char *)cbm_arena_alloc(arena, bufsz);
    if (!buf)
        return NULL;
    char *p = buf;
    for (int i = 0; i < count; i++) {
        size_t n = strlen(items[i]);
        memcpy(p, items[i], n);
        p += n;
        if (i + 1 < count)
            *p++ = '|';
    }
    *p = '\0';
    return buf;
}

/* ── Go result lists for the cross-file registrar ─────────────────
 *
 * The Go registrar reads a def's return_types as '|'-separated type texts and
 * parses each piece on its own (go_lsp.c split_pipe_types ->
 * cbm_parse_return_type_text: `*T`, `[]T`, builtins, named types). A single
 * result already is one such text. A result LIST arrives as its raw source,
 * `(*T, error)` or the named `(t *T, err error)`, which parses as nothing, so
 * pxc_go_result_list splits it into its element types. The extractor's
 * return_types are no substitute: clean_type_name strips `[]` and `*` for
 * type-reference edges, and `[]T` read as `T` mistypes `xs[0].M()`. */

enum { PXC_GO_MAX_RESULTS = 16 };

typedef struct {
    const char *text;
    size_t len;
} pxc_span_t;

static bool pxc_is_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

static bool pxc_is_ident_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
}

static int pxc_go_depth(char c, int depth) {
    if (c == '(' || c == '[' || c == '{') {
        return depth + 1;
    }
    if ((c == ')' || c == ']' || c == '}') && depth > 0) {
        return depth - 1;
    }
    return depth;
}

static pxc_span_t pxc_trim(const char *s, size_t n) {
    while (n > 0 && pxc_is_space(*s)) {
        s++;
        n--;
    }
    while (n > 0 && pxc_is_space(s[n - 1])) {
        n--;
    }
    return (pxc_span_t){s, n};
}

/* Split `(a, b)` at its top-level commas into trimmed elements. A trailing
 * comma (a multi-line list) leaves no element. Returns the element count, or
 * -1 for text that is no result list or holds an empty element. */
static int pxc_go_split_results(const char *raw, pxc_span_t *out) {
    size_t n = strlen(raw);
    if (n < 2 || raw[0] != '(' || raw[n - 1] != ')') {
        return -1;
    }
    const char *s = raw + 1;
    size_t len = n - 2;
    int count = 0;
    int depth = 0;
    size_t start = 0;
    for (size_t i = 0; i <= len; i++) {
        bool end = i == len;
        if (!end && (s[i] != ',' || depth != 0)) {
            depth = pxc_go_depth(s[i], depth);
            continue;
        }
        pxc_span_t e = pxc_trim(s + start, i - start);
        if (e.len == 0 && !(end && count > 0)) {
            return -1;
        }
        if (e.len > 0) {
            if (count == PXC_GO_MAX_RESULTS) {
                return -1;
            }
            out[count++] = e;
        }
        start = i + 1;
    }
    return count;
}

/* Length of the result NAME that starts an element (`err` in `err error`),
 * 0 when the element is a bare type. A type keyword is never a name: `chan T`
 * and `func() T` are types. *lone is set when the whole element is one
 * identifier: a type in `(T, error)`, a grouped name in `(a, b int)`. */
static size_t pxc_go_result_name(pxc_span_t e, bool *lone) {
    size_t k = 0;
    while (k < e.len && pxc_is_ident_char(e.text[k])) {
        k++;
    }
    *lone = k > 0 && k == e.len;
    if (k == 0 || k == e.len || !pxc_is_space(e.text[k])) {
        return 0;
    }
    static const char *const type_keywords[] = {"chan", "func", "map", "struct", "interface", NULL};
    for (int i = 0; type_keywords[i]; i++) {
        if (strlen(type_keywords[i]) == k && memcmp(e.text, type_keywords[i], k) == 0) {
            return 0;
        }
    }
    return k;
}

/* Named results: each lone name takes the type of the next `name type`
 * element, as Go groups them. Returns count, or -1 when the list is not a
 * well-formed named list. */
static int pxc_go_named_types(CBMArena *arena, const pxc_span_t *el, int count,
                              const char **types) {
    int pending = 0;
    for (int i = 0; i < count; i++) {
        bool lone = false;
        size_t k = pxc_go_result_name(el[i], &lone);
        if (k == 0) {
            if (!lone) {
                return -1;
            }
            pending++;
            continue;
        }
        pxc_span_t t = pxc_trim(el[i].text + k, el[i].len - k);
        const char *type = cbm_arena_sprintf(arena, "%.*s", (int)t.len, t.text);
        for (int j = i - pending; j <= i; j++) {
            types[j] = type;
        }
        pending = 0;
    }
    return pending == 0 ? count : -1;
}

/* `(*T, error)` -> `*T|error`; `(t *T, err error)` -> `*T|error`;
 * `(a, b int)` -> `int|int`. NULL when raw is no result list (a single
 * result) or does not split cleanly: the caller keeps the raw text then. */
static const char *pxc_go_result_list(CBMArena *arena, const char *raw) {
    pxc_span_t el[PXC_GO_MAX_RESULTS];
    int count = pxc_go_split_results(raw, el);
    if (count <= 0) {
        return NULL;
    }
    bool named = false;
    for (int i = 0; i < count && !named; i++) {
        bool lone = false;
        named = pxc_go_result_name(el[i], &lone) > 0;
    }
    const char *types[PXC_GO_MAX_RESULTS + 1];
    if (named) {
        if (pxc_go_named_types(arena, el, count, types) < 0) {
            return NULL;
        }
    } else {
        for (int i = 0; i < count; i++) {
            types[i] = cbm_arena_sprintf(arena, "%.*s", (int)el[i].len, el[i].text);
        }
    }
    types[count] = NULL;
    return pxc_join_pipe(arena, types);
}

/* ── Cross-file base-class QN resolution ──────────────────────────
 *
 * CBMDefinition.base_classes carries the SOURCE SPELLING of each base
 * ("Base", "django.db.Model", "React.Component"): extraction strips
 * keywords and generic arguments, but it cannot know WHERE the name is
 * declared. The Python and TS cross-file registrars, however, consume
 * CBMLSPDef.embedded_types as fully-qualified names — py_lookup_attribute
 * and ts_lookup_member feed each entry straight into
 * cbm_registry_lookup_type. An unqualified spelling therefore matched
 * nothing declared in ANOTHER file: `class Child(Base)` in child.py never
 * saw Base in base.py, so a call to an inherited method through a typed
 * receiver had no member to find and fell through to the weak textual
 * cascade (where the #592/#606 guard correctly kills it).
 *
 * Resolve each base name ONCE per definition here, from exactly the
 * inputs pass_semantic uses to draw its INHERITS edge: the project
 * registry, the declaring module, and the file's import map. Two
 * properties follow. The LSP's inheritance view is the same relation the
 * graph records, so the two cannot diverge. And the binding is
 * import- or same-module-backed, not a short-name guess, so the CALLS
 * edge it enables is a supported fact that the weak-member guard keeps.
 *
 * Cost: O(defs) hash lookups + ONE import map per file. No per-call-site
 * hierarchy walk, no registry scan, no per-file registry rebuild.
 */
static bool pxc_lang_resolves_base_qns(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_PYTHON:
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
        return true;
    default:
        /* Go / JVM / C# / C++ / Rust registrars qualify their own embedded
         * types already (struct embedding, parent_class chains, impl-trait
         * provenance). Re-resolving here would fight those paths, so they
         * keep the raw join. */
        return false;
    }
}

/* True for the registry strategies that are pure short-name guesses.
 * EXPLICIT drop-list, mirroring cbm_tsjs_suppress_weak_method_match: a
 * base class bound by "some project type happens to share this name" is
 * exactly the fabricated relation #606 removed, and inheritance
 * multiplies it — every inherited member of the wrong base would become
 * a callable target. Import-, module- and suffix-aware strategies are
 * kept; anything unresolved simply retains its source spelling and the
 * behaviour that predates this resolution. */
static bool pxc_base_strategy_is_weak(const char *strategy) {
    if (!strategy || !strategy[0]) {
        return true;
    }
    return strcmp(strategy, "suffix_match") == 0 || strcmp(strategy, "unique_name") == 0 ||
           strcmp(strategy, "field_type_hint") == 0 || strcmp(strategy, "fuzzy") == 0;
}

/* One file's base-resolution scope: the registry + import map pass_semantic
 * uses, plus the facts the external-base gate reads. NULL (the surface-probe
 * path) keeps every base at its raw spelling. */
typedef struct {
    const cbm_registry_t *reg;
    const cbm_pipeline_ctx_t *pipeline;
    const char **imp_keys;
    const char **imp_vals;
    int imp_count;
    const CBMImportArray *imports;
    const cbm_gbuf_t *gbuf;
    const char *project_name;
    const char *rel;
    CBMLanguage lang;
    const CBMFileResult *fr; /* the file's result: its Python namespace facts */
    struct pxc_py_ix *py_ix; /* Python: the file's base-binding index, built on first use */
} pxc_base_scope_t;

/* Python: a file's base-binding index (cbm_py_base_index_new), built on the
 * first question about one of its bases or fields; a file that asks none
 * builds none. */
typedef struct pxc_py_ix {
    const CBMFileResult *fr;
    const char *module_qn;
    CBMPyBaseIndex *ix;
    bool tried;
} pxc_py_ix_t;

static const CBMPyBaseIndex *pxc_py_index(const pxc_base_scope_t *bs, const char *module_qn) {
    pxc_py_ix_t *h = bs->py_ix;
    if (!h || !module_qn || strcmp(h->module_qn, module_qn) != 0) {
        return NULL;
    }
    if (!h->tried) {
        h->tried = true;
        h->ix = cbm_py_base_index_new(h->fr, h->module_qn, bs->rel);
    }
    return h->ix;
}

/* A type-like graph node, or NULL. */
static const cbm_gbuf_node_t *pxc_type_node(const cbm_gbuf_node_t *node) {
    return node && node->qualified_name && cbm_label_is_type_like(node->label) ? node : NULL;
}

/* Python `import a.b.c` binds the ROOT name `a`, so a base spelled through it
 * (`class X(a.b.c.Base)`) is module a.b.c's Base. The import map holds the
 * imported MODULE under that root local (the IMPORTS edge target), and the
 * registry's import_map step appends the whole remaining spelling to it
 * (a.b.c + .b.c.Base), so a dotted base never resolved and every member
 * inherited through it was invisible to the LSP. Resolve the spelling against
 * the module the import names: the import map's module when that local is
 * unique there, else the dotted module path under the project's QN rule.
 * Import-backed and exact -- no short-name step -- and only a type-like
 * project node is accepted. `import a.b as m` and `from a import b` bind the
 * module itself and keep resolving through the import map. */
static const char *pxc_python_dotted_base_qn(const pxc_base_scope_t *bs, const char *raw) {
    if (bs->lang != CBM_LANG_PYTHON || !bs->imports || !bs->gbuf || !strchr(raw, '.')) {
        return NULL;
    }
    size_t root_len = strcspn(raw, ".");
    for (int i = 0; i < bs->imports->count; i++) {
        const CBMImport *imp = &bs->imports->items[i];
        const char *local = imp->local_name;
        const char *path = imp->module_path;
        if (!local || !path || strlen(local) != root_len || strncmp(raw, local, root_len) != 0 ||
            strncmp(path, local, root_len) != 0 ||
            (path[root_len] != '\0' && path[root_len] != '.')) {
            continue; /* not a root binding of this base's first segment */
        }
        size_t path_len = strlen(path);
        if (strncmp(raw, path, path_len) != 0 || raw[path_len] != '.') {
            continue; /* the base does not extend this import's module path */
        }
        const char *module_qn = NULL;
        int hits = 0;
        for (int k = 0; k < bs->imp_count; k++) {
            if (bs->imp_keys[k] && bs->imp_vals[k] && strcmp(bs->imp_keys[k], local) == 0) {
                module_qn = bs->imp_vals[k];
                hits++;
            }
        }
        const cbm_gbuf_node_t *node = NULL;
        if (hits == 1) {
            char candidate[CBM_SZ_512];
            int n = snprintf(candidate, sizeof(candidate), "%s%s", module_qn, raw + path_len);
            /* A spelled base names its type: never a node only typed rules
             * reach (cbm.h CBM_PROP_TYPED_ONLY). */
            if (n > 0 && (size_t)n < sizeof(candidate)) {
                node = pxc_type_node(cbm_gbuf_find_named_by_qn(bs->gbuf, candidate));
            }
        }
        if (!node) {
            const cbm_gbuf_node_t *spelled =
                cbm_pipeline_lsp_target_node(bs->gbuf, bs->project_name, raw, false);
            node = pxc_type_node(cbm_gbuf_node_name_lookup(spelled) ? spelled : NULL);
        }
        if (node) {
            return node->qualified_name;
        }
    }
    return NULL;
}

/* Python: the binding a bare base `raw` of the class `d` reads, by
 * the one base-binding rule the per-file registration reads too
 * (cbm_py_base_binding, py_lsp.h). It decides only names the module also
 * binds to a class of its own: `class IsEmpty(GeoFuncMixin, Transform)`
 * above the module's own `class Transform` reads the imported Transform, not
 * the later class. *own: for CBM_PY_BASE_OWN_CLASS, the module's own class
 * (its def's QN, when the registry holds it as a type), else NULL. `d` is
 * the class's own definition (pxc_build_lsp_def), which tells apart two
 * same-named classes of one module. */
static CBMPyBaseBinding pxc_python_base_binding(const pxc_base_scope_t *bs, const char *raw,
                                                const char *module_qn, const CBMDefinition *d,
                                                const char **own) {
    *own = NULL;
    if (bs->lang != CBM_LANG_PYTHON || !bs->fr || !d || !d->qualified_name || !module_qn) {
        return CBM_PY_BASE_AS_BEFORE;
    }
    const CBMPyBaseIndex *ix = pxc_py_index(bs, module_qn);
    if (!ix) {
        return CBM_PY_BASE_AS_BEFORE;
    }
    const CBMPyNamespaceFact *import = NULL;
    CBMPyBaseBinding b = cbm_py_base_binding_ix(ix, d, raw, &import);
    if (b == CBM_PY_BASE_OWN_CLASS) {
        /* The module's class of that name: the first in file order that the
         * registry holds as a type. The base is spelled by its name: never a
         * class only typed rules reach (cbm.h CBM_PROP_TYPED_ONLY), as in
         * registry.c's sibling class-body base. */
        const CBMDefinition *const *mods = NULL;
        int n = cbm_py_base_index_module_defs(ix, raw, &mods);
        const CBMDefinition *pick = NULL;
        for (int i = 0; i < n; i++) {
            CBM_PY_BASE_VISIT(1);
            const CBMDefinition *c = mods[i];
            if ((!pick || c < pick) && c->label && strcmp(c->label, "Class") == 0 &&
                !cbm_def_props_typed_only(c->extra_props) &&
                cbm_label_is_type_like(cbm_registry_label_of(bs->reg, c->qualified_name))) {
                pick = c;
            }
        }
        *own = pick ? pick->qualified_name : NULL;
    }
    return b;
}

/* Resolve one base-class spelling to a project QN. Mirrors
 * pass_semantic.c::resolve_as_class — same registry, same type-like veto —
 * then additionally rejects weak short-name strategies (see above).
 * Returns NULL when the base is not a confidently-known project type;
 * stdlib and third-party bases land here and keep their raw spelling. */
static const char *pxc_resolve_base_qn(const pxc_base_scope_t *bs, const char *raw,
                                       const char *module_qn, const CBMDefinition *class_def) {
    if (!bs || !bs->reg || !raw || !raw[0]) {
        return NULL;
    }
    /* A base of a class nested in a class body: an earlier sibling first. */
    const char *sibling = cbm_registry_resolve_python_class_body_base(
        bs->reg, bs->gbuf, class_def ? class_def->qualified_name : NULL, raw, bs->lang);
    if (sibling) {
        return sibling;
    }
    const char *dotted = pxc_python_dotted_base_qn(bs, raw);
    if (dotted) {
        return dotted;
    }
    /* Python: typing's Generic / Protocol by the file's binding take the one
     * spelling the walk's base filter counts (cbm_py_typing_spelling). */
    if (bs->lang == CBM_LANG_PYTHON && bs->fr) {
        const CBMPyBaseIndex *ix = pxc_py_index(bs, module_qn);
        const char *typing_base = ix ? cbm_py_typing_spelling_ix(ix, raw)
                                     : cbm_py_typing_spelling(bs->fr, module_qn, raw);
        if (typing_base) {
            return typing_base;
        }
    }
    /* Python: the module's own class, or no identity (the raw spelling then
     * stays an unknown base); an import answers only through the import map. */
    const char *own = NULL;
    CBMPyBaseBinding bound = pxc_python_base_binding(bs, raw, module_qn, class_def, &own);
    if (bound == CBM_PY_BASE_OWN_CLASS || bound == CBM_PY_BASE_NONE) {
        return own;
    }
    cbm_resolution_t res = cbm_registry_resolve_base(bs->reg, raw, module_qn, bs->imp_keys,
                                                     bs->imp_vals, bs->imp_count, bs->lang);
    if (!res.qualified_name || !res.qualified_name[0]) {
        return NULL;
    }
    if (pxc_base_strategy_is_weak(res.strategy)) {
        return NULL;
    }
    if (bound == CBM_PY_BASE_IMPORT &&
        (!res.strategy || strncmp(res.strategy, "import_map", strlen("import_map")) != 0)) {
        return NULL; /* not the import the statement reads (the module's own class) */
    }
    if (!cbm_label_is_type_like(cbm_registry_label_of(bs->reg, res.qualified_name))) {
        return NULL;
    }
    /* `unittest.TestCase` under an external `import unittest` survives the
     * weak-strategy veto through the same-module suffix fallback; the shared
     * external-base gate keeps it at its source spelling. */
    if (cbm_python_external_base_contradicts(bs->lang, bs->imports, raw, res.qualified_name,
                                             bs->gbuf, bs->project_name, bs->rel)) {
        return NULL;
    }
    return res.qualified_name;
}

/* pxc_join_pipe over base_classes, substituting each resolved QN for its
 * source spelling. Unresolved entries pass through verbatim so a base the
 * registry does not know keeps working exactly as before. */
static const char *pxc_join_base_qns(CBMArena *arena, const char *const *bases,
                                     const pxc_base_scope_t *bs, const char *module_qn,
                                     const CBMDefinition *class_def) {
    if (!bases || !bases[0]) {
        return NULL;
    }
    int count = 0;
    while (bases[count]) {
        count++;
    }
    const char **resolved =
        (const char **)cbm_arena_alloc(arena, (size_t)(count + 1) * sizeof(const char *));
    if (!resolved) {
        return pxc_join_pipe(arena, bases);
    }
    for (int i = 0; i < count; i++) {
        const char *qn = pxc_resolve_base_qn(bs, bases[i], module_qn, class_def);
        resolved[i] = qn ? qn : bases[i];
    }
    resolved[count] = NULL;
    return pxc_join_pipe(arena, resolved);
}

/* Whether `local` of the file is `name` of typing or typing_extensions, and
 * nothing else of the module has the name. A local with a dot, `t.TypeVar`, is
 * asked through its module. */
static bool pxc_py_is_typing(const CBMFileResult *fr, const char *local, const char *name) {
    const char *dot = strrchr(local, '.');
    size_t head = dot ? (size_t)(dot - local) : strlen(local);
    if (dot && strcmp(dot + 1, name) != 0) {
        return false;
    }
    bool typing = false;
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        if (!imp->local_name || !imp->module_path || strlen(imp->local_name) != head ||
            strncmp(imp->local_name, local, head) != 0) {
            continue;
        }
        const char *rest = imp->module_path;
        size_t n = strcspn(rest, ".");
        if (!(n == strlen("typing") && strncmp(rest, "typing", n) == 0) &&
            !(n == strlen("typing_extensions") && strncmp(rest, "typing_extensions", n) == 0)) {
            return false;
        }
        rest += n;
        if (dot ? rest[0] != '\0' : rest[0] != '.' || strcmp(rest + 1, name) != 0) {
            return false;
        }
        typing = true;
    }
    for (int i = 0; typing && i < fr->defs.count; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        typing = !d->name || strncmp(d->name, local, head) != 0 || d->name[head] || d->parent_class;
    }
    return typing;
}

/* Whether `name` is a type variable that the file makes, `T = TypeVar("T")`, and
 * binds once. An imported one is not known. */
static bool pxc_py_is_typevar(const CBMFileResult *fr, const char *name, size_t len) {
    const char *made = NULL;
    for (int i = 0; i < fr->defs.count && !made; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        made = d->type_facts && d->type_facts->value_type && !d->parent_class && d->name &&
                       strncmp(d->name, name, len) == 0 && !d->name[len]
                   ? d->type_facts->value_type
                   : NULL;
    }
    const char *call = made ? strchr(made, '(') : NULL;
    char callee[CBM_SZ_128];
    if (!call || (size_t)(call - made) >= sizeof(callee)) {
        return false;
    }
    snprintf(callee, sizeof(callee), "%.*s", (int)(call - made), made);
    return pxc_py_is_typing(fr, callee, "TypeVar");
}

/* The type parameters of a Python class in order, '|'-joined: its own list, else
 * those of `Generic[T, U]` or `Protocol[T]`, else the type variables its bases'
 * brackets name, each at its first place. NULL: none, or not all of them are
 * plain type variables of the file. Reads the file alone: an update compares the
 * answer with the stored one before it knows the project. is_typevar (with ud), when
 * given, knows the imported ones too. */
const char *cbm_pxc_py_class_params(CBMArena *arena, const CBMFileResult *fr,
                                    const CBMDefinition *cls, cbm_pxc_py_typevar_fn is_typevar,
                                    const void *ud) {
    const CBMDefTypeFacts *f = cls->type_facts;
    if (!f || f->type_params) {
        return f && !f->variadic_params ? cbm_arena_strdup(arena, f->type_params) : NULL;
    }
    const char *listed = NULL; /* the line of Generic or Protocol */
    const char *line = f->base_args;
    for (int i = 0; line && cls->base_classes && cls->base_classes[i]; i++) {
        size_t args = strcspn(line, "\n");
        if (args > 0 && (pxc_py_is_typing(fr, cls->base_classes[i], "Generic") ||
                         (!listed && pxc_py_is_typing(fr, cls->base_classes[i], "Protocol")))) {
            listed = line;
        }
        line = line[args] ? line + args + 1 : NULL;
    }
    const char *out = NULL;
    for (const char *p = listed ? listed : f->base_args; p && *p && !(listed && *p == '\n');) {
        if (*p == '"' || *p == '\'') {
            const char *close = strchr(p + 1, *p);
            p = close ? close + 1 : p + strlen(p);
            continue;
        }
        size_t n = 0;
        while (isalnum((unsigned char)p[n]) || p[n] == '_' || p[n] == '.') {
            n++;
        }
        bool variable = n > 0 && (is_typevar ? is_typevar(ud, p, n) : pxc_py_is_typevar(fr, p, n));
        if (listed && !variable && *p != ',' && *p != ' ') {
            return NULL;
        }
        char name[CBM_SZ_128];
        if (variable && n < sizeof(name)) {
            snprintf(name, sizeof(name), "%.*s", (int)n, p);
            if (!out) {
                out = cbm_arena_strdup(arena, name);
            } else if (!cbm_type_param_listed(out, name)) {
                out = cbm_arena_sprintf(arena, "%s|%s", out, name);
            }
        }
        p += n > 0 ? n : 1;
    }
    return out;
}

/* Whether an overload of `__get__` is for instances: 0 no, 1 maybe, 2 yes. */
static int pxc_py_get_takes_instance(const CBMDefinition *d) {
    const char *sig = d->signature ? d->signature : "";
    size_t self = strcspn(sig, ",)[");
    const char *of = memchr(sig, ':', self);
    const char *dot = d->parent_class ? strrchr(d->parent_class, '.') : NULL;
    if (of && dot) { /* `self: Other[T]`: only for that class */
        for (of++; *of == ' ';) {
            of++;
        }
        size_t n = (size_t)(sig + self - of);
        if (strlen(dot + 1) != n || strncmp(dot + 1, of, n) != 0) {
            return 0;
        }
    }
    const char *type = d->signature_param_count > 0 ? d->signature_param_types[0] : "?";
    static const char *const any[] = {
        "?", "object", "Any", "typing.Any", "Optional[object]", "object | None", NULL};
    if (strcmp(type, "None") == 0 || strstr(type, "Literal[None]")) {
        return 0;
    }
    for (int i = 0; any[i]; i++) {
        if (strcmp(type, any[i]) == 0) {
            return 2;
        }
    }
    return 1;
}

/* Python: of an overloaded `__get__` the overload that reads the attribute of an
 * instance says what all of them return: the first that takes any instance, or the
 * only one that may. None: nothing is known. */
static void pxc_py_choose_get(CBMArena *arena, const CBMFileResult *fr, CBMLSPDef *defs, int from,
                              int to) {
    for (int i = from; i < to; i++) {
        if (!defs[i].short_name || strcmp(defs[i].short_name, "__get__") != 0 || !defs[i].label ||
            strcmp(defs[i].label, "Method") != 0) {
            continue;
        }
        const char *qn = defs[i].qualified_name;
        const CBMDefinition *chosen = NULL;
        int overloads = 0;
        int maybe = 0;
        for (int k = 0; k < fr->defs.count; k++) {
            const CBMDefinition *d = &fr->defs.items[k];
            bool overload = false;
            for (int t = 0; d->qualified_name && strcmp(d->qualified_name, qn) == 0 &&
                            d->decorators && d->decorators[t];
                 t++) {
                overload = overload || strstr(d->decorators[t], "overload") != NULL;
            }
            int takes = overload ? pxc_py_get_takes_instance(d) : 0;
            overloads += overload;
            if (takes == 2 && maybe == 0) {
                chosen = d;
                break;
            }
            maybe += takes > 0;
            chosen = takes == 0 ? chosen : maybe == 1 ? d : NULL;
        }
        if (overloads > 0) {
            defs[i].return_types =
                chosen && chosen->return_type ? cbm_arena_strdup(arena, chosen->return_type) : "";
        }
    }
}

static bool pxc_is_jvm_lang(CBMLanguage lang);

/* Leaf of the BASE QN: a callable identity suffix (#2061) never contains
 * '.', so this equals the historical strrchr split for every QN. */
static const char *pxc_last_component(const char *qn) {
    if (!qn) {
        return NULL;
    }
    const char *leaf = qn;
    size_t base_len = cbm_qn_callable_base_len(qn);
    for (size_t i = 0; i < base_len; i++) {
        if (qn[i] == '.') {
            leaf = qn + i + 1;
        }
    }
    return leaf;
}

/* Every return is arena-owned: the fallback spelling is a copy, never the
 * result's pointer (the result may be parked on disk before the def is read). */
static const char *pxc_jvm_type_qn(CBMArena *arena, const char *namespace_name,
                                   const char *type_qn_or_name) {
    if (!arena || !type_qn_or_name) {
        return NULL;
    }
    const char *short_name =
        (namespace_name && namespace_name[0]) ? pxc_last_component(type_qn_or_name) : NULL;
    if (!short_name || !short_name[0]) {
        return cbm_arena_strdup(arena, type_qn_or_name);
    }
    return cbm_arena_sprintf(arena, "%s.%s", namespace_name, short_name);
}

static const char *pxc_jvm_def_qn(CBMArena *arena, const CBMDefinition *src,
                                  const char *namespace_name, const char *label) {
    if (!arena || !src) {
        return NULL;
    }
    if (!namespace_name || !namespace_name[0]) {
        return cbm_arena_strdup(arena, src->qualified_name); /* a copy, see above */
    }
    if (strcmp(label, "Method") == 0 || strcmp(label, "Function") == 0 ||
        strcmp(label, "Constructor") == 0) {
        if (src->parent_class && src->parent_class[0]) {
            return cbm_arena_sprintf(arena, "%s.%s.%s", namespace_name,
                                     pxc_last_component(src->parent_class), src->name);
        }
        return cbm_arena_sprintf(arena, "%s.%s", namespace_name, src->name);
    }
    return cbm_arena_sprintf(arena, "%s.%s", namespace_name, src->name);
}

static const char *pxc_infer_jvm_namespace(CBMArena *arena, const char *rel_path,
                                           CBMLanguage lang) {
    if (!arena || !rel_path || !pxc_is_jvm_lang(lang)) {
        return NULL;
    }
    const char *root = NULL;
    const char *lang_root = lang == CBM_LANG_KOTLIN ? "kotlin/" : "java/";
    if (strncmp(rel_path, "src/main/", 9) == 0 &&
        strncmp(rel_path + 9, lang_root, strlen(lang_root)) == 0) {
        root = rel_path + 9 + strlen(lang_root);
    } else if (strncmp(rel_path, "src/test/", 9) == 0 &&
               strncmp(rel_path + 9, lang_root, strlen(lang_root)) == 0) {
        root = rel_path + 9 + strlen(lang_root);
    } else {
        const char *needle = lang == CBM_LANG_KOTLIN ? "/kotlin/" : "/java/";
        root = strstr(rel_path, needle);
        if (root) {
            root += strlen(needle);
        } else if (strncmp(rel_path, "src/", 4) == 0) {
            root = rel_path + 4;
        } else {
            root = strstr(rel_path, "/src/");
            if (root) {
                root += strlen("/src/");
            }
        }
    }
    if (!root || !root[0]) {
        return NULL;
    }
    if (strncmp(root, "main/", 5) == 0 || strncmp(root, "test/", 5) == 0) {
        root += 5;
    }
    if (strncmp(root, "java/", 5) == 0) {
        root += 5;
    } else if (strncmp(root, "kotlin/", 7) == 0) {
        root += 7;
    }
    const char *slash = strrchr(root, '/');
    if (!slash || slash <= root) {
        return NULL;
    }
    size_t len = (size_t)(slash - root);
    char *ns = (char *)cbm_arena_alloc(arena, len + 1);
    if (!ns) {
        return NULL;
    }
    memcpy(ns, root, len);
    ns[len] = '\0';
    for (size_t i = 0; i < len; i++) {
        if (ns[i] == '/') {
            ns[i] = '.';
        }
    }
    return ns;
}

/* ── The run's package table (cbm_pxc_packages_t) ─────────────────────
 *
 * One (package, module) pair per file of the run that declares a namespace:
 * the re-extracted files and, on an incremental route, the stored namespaces
 * of the others (ctx->stored_namespaces), so every route sees every package.
 * The module is the one the collector gives the file's defs (def_modules).
 * Two sorted copies: by package (a package's modules) and by module (a
 * module's packages). With them, the type index: one (package, name, module)
 * triple per project type in a module of the table (`name` the type's QN
 * after its module: `T`, `Outer.Inner`), sorted, so the modules of a package
 * that define a name are one binary search, however many directories declare
 * the package. Built once, in the collector's arena, before any def is
 * collected; never written afterwards. */

typedef struct {
    const char *package;
    const char *module;
} pxc_pkg_pair_t;

typedef struct {
    const char *package;
    const char *name;
    const char *module;
} pxc_pkg_type_t;

typedef struct {
    uint32_t hash;
    int first; /* the run's first index into types */
    int count; /* its length (the modules); 0 = an empty slot */
} pxc_type_slot_t;

struct cbm_pxc_packages {
    pxc_pkg_pair_t *by_package; /* sorted by (package, module), distinct */
    const char **modules;       /* by_package's modules, parallel (the lookup's array) */
    pxc_pkg_pair_t *by_module;  /* the same pairs sorted by (module, package) */
    int count;
    pxc_pkg_type_t *types; /* sorted by (package, name, module), distinct */
    int type_count;
    pxc_type_slot_t *slots; /* (package, name) -> its run of `types`, open addressing */
    unsigned slot_mask;
    /* The packages Scala files declare, sorted and distinct: project packages
     * whose types the Java registry does not hold. Read only by the library
     * check of a Java receiver (pxc_package_jvm_declared), never for an
     * identity. */
    const char **scala_packages;
    int scala_package_count;
};

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_pxc_pkg_work;
uint64_t cbm_pxc_packages_test_work(void) {
    return atomic_load_explicit(&g_pxc_pkg_work, memory_order_relaxed);
}
#define PXC_PKG_WORK(n) \
    atomic_fetch_add_explicit(&g_pxc_pkg_work, (uint64_t)(n), memory_order_relaxed)
#else
#define PXC_PKG_WORK(n) ((void)0)
#endif

/* strcmp of `s` against the first `len` bytes of `key` as a string. */
static int pxc_cmp_n(const char *s, const char *key, size_t len) {
    int c = strncmp(s, key, len);
    return c ? c : (s[len] ? 1 : 0);
}

static int pxc_pair_by_package(const void *a, const void *b) {
    const pxc_pkg_pair_t *x = (const pxc_pkg_pair_t *)a;
    const pxc_pkg_pair_t *y = (const pxc_pkg_pair_t *)b;
    PXC_PKG_WORK(1);
    int c = strcmp(x->package, y->package);
    return c ? c : strcmp(x->module, y->module);
}

static int pxc_pair_by_module(const void *a, const void *b) {
    const pxc_pkg_pair_t *x = (const pxc_pkg_pair_t *)a;
    const pxc_pkg_pair_t *y = (const pxc_pkg_pair_t *)b;
    PXC_PKG_WORK(1);
    int c = strcmp(x->module, y->module);
    return c ? c : strcmp(x->package, y->package);
}

/* Sort and dedupe `n` pairs (arena-owned) into a table. */
static const cbm_pxc_packages_t *pxc_packages_seal(CBMArena *arena, pxc_pkg_pair_t *pairs, int n) {
    cbm_pxc_packages_t *t = (cbm_pxc_packages_t *)cbm_arena_alloc(arena, sizeof(*t));
    if (!t) {
        return NULL;
    }
    memset(t, 0, sizeof(*t));
    if (n <= 0 || !pairs) {
        return t;
    }
    qsort(pairs, (size_t)n, sizeof(*pairs), pxc_pair_by_package);
    int kept = 0;
    for (int i = 0; i < n; i++) {
        if (kept == 0 || pxc_pair_by_package(&pairs[kept - 1], &pairs[i]) != 0) {
            pairs[kept++] = pairs[i];
        }
    }
    t->by_package = pairs;
    t->count = kept;
    t->modules = (const char **)cbm_arena_alloc(arena, (size_t)kept * sizeof(*t->modules));
    t->by_module = (pxc_pkg_pair_t *)cbm_arena_alloc(arena, (size_t)kept * sizeof(*t->by_module));
    if (!t->modules || !t->by_module) {
        memset(t, 0, sizeof(*t));
        return t;
    }
    for (int i = 0; i < kept; i++) {
        t->modules[i] = pairs[i].module;
    }
    memcpy(t->by_module, pairs, (size_t)kept * sizeof(*pairs));
    qsort(t->by_module, (size_t)kept, sizeof(*pairs), pxc_pair_by_module);
    return t;
}

/* The type index (see above). */

static int pxc_type_cmp(const void *a, const void *b) {
    const pxc_pkg_type_t *x = (const pxc_pkg_type_t *)a;
    const pxc_pkg_type_t *y = (const pxc_pkg_type_t *)b;
    PXC_PKG_WORK(1);
    int c = strcmp(x->package, y->package);
    c = c ? c : strcmp(x->name, y->name);
    return c ? c : strcmp(x->module, y->module);
}

typedef struct {
    const cbm_pxc_packages_t *t;
    const cbm_registry_t *reg; /* NULL: every QN given is a type */
    const char *const *labels; /* the row's type labels */
    CBMArena *arena;
    pxc_pkg_type_t *items;
    int count;
    int cap;
} pxc_type_index_build_t;

static bool pxc_type_index_grow(pxc_type_index_build_t *b, int need) {
    if (b->count + need <= b->cap) {
        return true;
    }
    int cap = b->cap ? b->cap * 2 : CBM_SZ_256;
    while (cap < b->count + need) {
        cap *= 2;
    }
    pxc_pkg_type_t *items =
        (pxc_pkg_type_t *)cbm_arena_alloc(b->arena, (size_t)cap * sizeof(*items));
    if (!items) {
        return false;
    }
    if (b->count) {
        memcpy(items, b->items, (size_t)b->count * sizeof(*items));
    }
    b->items = items;
    b->cap = cap;
    return true;
}

/* One project type: its longest QN prefix that is a table module, and one
 * triple per package that module declares. */
static void pxc_type_index_add(pxc_type_index_build_t *b, const char *qn, const char *label) {
    if (!qn || !label) {
        return;
    }
    bool type = false;
    for (const char *const *l = b->labels; l && *l && !type; l++) {
        type = strcmp(*l, label) == 0;
    }
    if (!type) {
        return;
    }
    const cbm_pxc_packages_t *t = b->t;
    for (size_t cut = strlen(qn); cut > 0; cut--) {
        if (qn[cut] != '.') {
            continue;
        }
        int lo = 0;
        int hi = t->count;
        while (lo < hi) {
            int mid = lo + (hi - lo) / 2;
            PXC_PKG_WORK(1);
            if (pxc_cmp_n(t->by_module[mid].module, qn, cut) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo >= t->count || pxc_cmp_n(t->by_module[lo].module, qn, cut) != 0) {
            continue; /* not a module: a shorter prefix may be */
        }
        const char *name = cbm_arena_strdup(b->arena, qn + cut + 1);
        for (int i = lo; name && i < t->count && pxc_cmp_n(t->by_module[i].module, qn, cut) == 0;
             i++) {
            PXC_PKG_WORK(1);
            if (pxc_type_index_grow(b, 1)) {
                b->items[b->count++] =
                    (pxc_pkg_type_t){t->by_module[i].package, name, t->by_module[i].module};
            }
        }
        return;
    }
}

static void pxc_type_index_node(const cbm_gbuf_node_t *node, void *ud) {
    pxc_type_index_build_t *b = (pxc_type_index_build_t *)ud;
    const char *qn = node ? node->qualified_name : NULL;
    bool type = false;
    for (const char *const *l = b->labels; qn && node->label && l && *l && !type; l++) {
        type = strcmp(*l, node->label) == 0;
    }
    /* Then the registry's label, as the step's targets read it (type_scope.c). */
    pxc_type_index_add(b, qn, type && b->reg ? cbm_registry_label_of(b->reg, qn) : NULL);
}

/* FNV-1a over `package` (pkg_len bytes), a separator and `name`. */
static uint32_t pxc_type_hash(const char *package, size_t pkg_len, const char *name) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < pkg_len; i++) {
        h = (h ^ (unsigned char)package[i]) * 16777619u;
    }
    h = (h ^ 0x1fu) * 16777619u;
    for (const char *p = name; *p; p++) {
        h = (h ^ (unsigned char)*p) * 16777619u;
    }
    return h;
}

/* Sort and dedupe the built triples into the table, then hash each run of
 * one (package, name), at most half the slots filled. */
static void pxc_type_index_seal(cbm_pxc_packages_t *t, pxc_type_index_build_t *b) {
    if (b->count == 0) {
        return;
    }
    qsort(b->items, (size_t)b->count, sizeof(*b->items), pxc_type_cmp);
    int kept = 0;
    int runs = 0;
    for (int i = 0; i < b->count; i++) {
        if (kept == 0 || pxc_type_cmp(&b->items[kept - 1], &b->items[i]) != 0) {
            runs += kept == 0 || strcmp(b->items[kept - 1].package, b->items[i].package) != 0 ||
                    strcmp(b->items[kept - 1].name, b->items[i].name) != 0;
            b->items[kept++] = b->items[i];
        }
    }
    unsigned slots = CBM_SZ_16;
    while (slots < (unsigned)runs * 2) {
        slots *= 2;
    }
    pxc_type_slot_t *table =
        (pxc_type_slot_t *)cbm_arena_alloc(b->arena, (size_t)slots * sizeof(*table));
    if (!table) {
        return; /* no index: no type answers through it */
    }
    memset(table, 0, (size_t)slots * sizeof(*table));
    for (int i = 0; i < kept;) {
        int end = i + 1;
        while (end < kept && strcmp(b->items[end].package, b->items[i].package) == 0 &&
               strcmp(b->items[end].name, b->items[i].name) == 0) {
            end++;
        }
        uint32_t h =
            pxc_type_hash(b->items[i].package, strlen(b->items[i].package), b->items[i].name);
        unsigned at = h & (slots - 1);
        while (table[at].count) {
            PXC_PKG_WORK(1);
            at = (at + 1) & (slots - 1);
        }
        table[at] = (pxc_type_slot_t){h, i, end - i};
        i = end;
    }
    t->types = b->items;
    t->type_count = kept;
    t->slots = table;
    t->slot_mask = slots - 1;
}

/* The modules of `package` (pkg_len bytes) that define the type `name`: their
 * count, *first the index of the first triple. One hash probe sequence. */
static int pxc_package_type_modules(const cbm_pxc_packages_t *t, const char *package,
                                    size_t pkg_len, const char *name, int *first) {
    *first = 0;
    if (!t || !t->slots || !package || !name) {
        return 0;
    }
    uint32_t h = pxc_type_hash(package, pkg_len, name);
    for (unsigned at = h & t->slot_mask;; at = (at + 1) & t->slot_mask) {
        const pxc_type_slot_t *slot = &t->slots[at];
        PXC_PKG_WORK(1);
        if (!slot->count) {
            return 0;
        }
        const pxc_pkg_type_t *e = &t->types[slot->first];
        if (slot->hash == h && pxc_cmp_n(e->package, package, pkg_len) == 0 &&
            strcmp(e->name, name) == 0) {
            *first = slot->first;
            return slot->count;
        }
    }
}

/* The one QN `<module>.<name>` a module of `package` defines (in `scratch`),
 * else NULL; *two when several do. */
static const char *pxc_package_type(const cbm_pxc_packages_t *t, CBMArena *scratch,
                                    const char *package, size_t pkg_len, const char *name,
                                    bool *two) {
    int first = 0;
    int n = pxc_package_type_modules(t, package, pkg_len, name, &first);
    *two = n > 1;
    return n == 1 ? cbm_arena_sprintf(scratch, "%s.%s", t->types[first].module, name) : NULL;
}

/* A namespace as a dotted key ('\', ':' and '/' become '.'; the namespace
 * map's normalisation), in `arena`. */
static const char *pxc_package_key(CBMArena *arena, const char *ns) {
    char *key = cbm_arena_strdup(arena, ns);
    for (char *p = key; p && *p; p++) {
        if (*p == '\\' || *p == ':' || *p == '/') {
            *p = '.';
        }
    }
    return key;
}

/* The module QN of a file, in `arena`: the extraction side's spelling
 * (helpers.h), the one its definitions' QNs carry and def_modules agrees with. */
static const char *pxc_file_module(CBMArena *arena, const char *project_name, const char *rel,
                                   CBMLanguage lang) {
    return cbm_fqn_module_source_lang(arena, project_name, rel, lang);
}

static const char *pxc_rel_basename(const char *rel) {
    const char *base = rel;
    for (const char *p = rel; p && *p; p++) {
        if (*p == '/' || *p == '\\') {
            base = p + 1;
        }
    }
    return base;
}

static int pxc_str_cmp(const void *a, const void *b) {
    PXC_PKG_WORK(1);
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

/* t's Scala packages from `keys` (n of them, NULL ones dropped), sorted and
 * distinct, in place. */
static void pxc_scala_packages_seal(cbm_pxc_packages_t *t, const char **keys, int n) {
    if (!t || !keys || n <= 0) {
        return;
    }
    int kept = 0;
    for (int i = 0; i < n; i++) {
        if (keys[i]) {
            keys[kept++] = keys[i];
        }
    }
    qsort(keys, (size_t)kept, sizeof(*keys), pxc_str_cmp);
    int distinct = 0;
    for (int i = 0; i < kept; i++) {
        if (distinct == 0 || strcmp(keys[distinct - 1], keys[i]) != 0) {
            keys[distinct++] = keys[i];
        }
    }
    t->scala_packages = keys;
    t->scala_package_count = distinct;
}

/* Every Java or Kotlin file of the run that declares a package, re-extracted
 * (cache or spill) or stored. Only their namespace fact is a JVM package as
 * written and names the types an identity may take: a C#, VB.NET or PHP
 * namespace of the same name has no member in it, and a Scala file's fact is
 * its first package clause, without the nesting of package blocks. The
 * packages Scala files declare are kept apart (scala_packages), for the
 * library check of a Java receiver only. */
static const cbm_pxc_packages_t *pxc_packages_build(const cbm_pipeline_ctx_t *ctx, CBMArena *arena,
                                                    CBMFileResult **cache,
                                                    const cbm_file_info_t *files, int file_count,
                                                    const char *project_name,
                                                    const char *const *labels) {
    int stored = ctx->stored_namespaces ? ctx->stored_namespace_count : 0;
    int cap = file_count + stored;
    pxc_pkg_pair_t *pairs =
        cap > 0 ? (pxc_pkg_pair_t *)cbm_arena_alloc(arena, (size_t)cap * sizeof(*pairs)) : NULL;
    const char **scala =
        cap > 0 ? (const char **)cbm_arena_alloc(arena, (size_t)cap * sizeof(*scala)) : NULL;
    int n = 0;
    int scala_n = 0;
    for (int i = 0; pairs && i < file_count; i++) {
        const char *ns = cache[i] ? cache[i]->namespace_name
                         : ctx->spill && cbm_result_spill_has(ctx->spill, i)
                             ? cbm_result_spill_namespace(ctx->spill, i)
                             : NULL;
        if (scala && ns && ns[0] && files[i].language == CBM_LANG_SCALA) {
            scala[scala_n++] = pxc_package_key(arena, ns);
        }
        const char *mod =
            ns && ns[0] && files[i].rel_path && pxc_is_jvm_lang(files[i].language)
                ? pxc_file_module(arena, project_name, files[i].rel_path, files[i].language)
                : NULL;
        if (mod) {
            pairs[n++] = (pxc_pkg_pair_t){pxc_package_key(arena, ns), mod};
        }
    }
    for (int i = 0; pairs && i < stored; i++) {
        const cbm_file_namespace_t *s = &ctx->stored_namespaces[i];
        CBMLanguage lang =
            s->rel_path ? cbm_language_for_filename(pxc_rel_basename(s->rel_path)) : CBM_LANG_COUNT;
        if (scala && s->namespace_name && s->namespace_name[0] && lang == CBM_LANG_SCALA) {
            scala[scala_n++] = pxc_package_key(arena, s->namespace_name);
        }
        const char *mod =
            s->namespace_name && s->namespace_name[0] && s->rel_path && pxc_is_jvm_lang(lang)
                ? pxc_file_module(arena, project_name, s->rel_path, lang)
                : NULL;
        if (mod) {
            pairs[n++] = (pxc_pkg_pair_t){pxc_package_key(arena, s->namespace_name), mod};
        }
    }
    for (int i = 0; i < n; i++) {
        if (!pairs[i].package) {
            pairs[i] = pairs[--n]; /* allocation failure: drop the pair */
            i--;
        }
    }
    cbm_pxc_packages_t *t = (cbm_pxc_packages_t *)pxc_packages_seal(arena, pairs, n);
    pxc_scala_packages_seal(t, scala, scala_n);
    if (t && t->count > 0 && ctx->gbuf && ctx->registry && labels) {
        /* The graph holds a node for every registry symbol on every route
         * (the incremental ones seed the registry from it). */
        pxc_type_index_build_t b = {.t = t, .reg = ctx->registry, .labels = labels, .arena = arena};
        /* The nodes of the type labels only (the index sorts what it
         * gathers, so the order is not read), each live as
         * cbm_gbuf_foreach_node counts a node live. */
        for (const char *const *l = labels; *l; l++) {
            const cbm_gbuf_node_t **nodes = NULL;
            int count = 0;
            if (cbm_gbuf_find_by_label(ctx->gbuf, *l, &nodes, &count) != 0) {
                continue;
            }
            for (int i = 0; nodes && i < count; i++) {
                if (nodes[i] && nodes[i]->qualified_name &&
                    cbm_gbuf_find_by_qn(ctx->gbuf, nodes[i]->qualified_name)) {
                    pxc_type_index_node(nodes[i], &b);
                }
            }
        }
        pxc_type_index_seal(t, &b);
    }
    return t;
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
const cbm_pxc_packages_t *cbm_pxc_packages_from_pairs(CBMArena *arena, const char *const *packages,
                                                      const char *const *modules, int count) {
    pxc_pkg_pair_t *pairs =
        count > 0 ? (pxc_pkg_pair_t *)cbm_arena_alloc(arena, (size_t)count * sizeof(*pairs)) : NULL;
    for (int i = 0; pairs && i < count; i++) {
        pairs[i] = (pxc_pkg_pair_t){packages[i], modules[i]};
    }
    return pxc_packages_seal(arena, pairs, pairs ? count : 0);
}

const cbm_pxc_packages_t *cbm_pxc_packages_from_pairs_types(CBMArena *arena,
                                                            const char *const *packages,
                                                            const char *const *modules, int count,
                                                            const char *const *types,
                                                            int type_count) {
    cbm_pxc_packages_t *t =
        (cbm_pxc_packages_t *)cbm_pxc_packages_from_pairs(arena, packages, modules, count);
    static const char *const any[] = {"Class", NULL};
    pxc_type_index_build_t b = {.t = t, .reg = NULL, .labels = any, .arena = arena};
    for (int i = 0; t && i < type_count; i++) {
        pxc_type_index_add(&b, types[i], "Class");
    }
    if (t) {
        pxc_type_index_seal(t, &b);
    }
    return t;
}
#endif

int cbm_pxc_package_modules(const cbm_pxc_packages_t *t, const char *package, size_t len,
                            const char *const **out_first) {
    if (out_first) {
        *out_first = NULL;
    }
    if (!t || !package || t->count == 0) {
        return 0;
    }
    int lo = 0;
    int hi = t->count; /* first pair whose package is >= the key */
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        PXC_PKG_WORK(1);
        if (pxc_cmp_n(t->by_package[mid].package, package, len) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    int end = t->count; /* first pair whose package is > the key: a second search, so
                         * counting a package's modules never walks them */
    for (int l2 = lo; l2 < end;) {
        int mid = l2 + (end - l2) / 2;
        PXC_PKG_WORK(1);
        if (pxc_cmp_n(t->by_package[mid].package, package, len) <= 0) {
            l2 = mid + 1;
        } else {
            end = mid;
        }
    }
    if (out_first && end > lo) {
        *out_first = &t->modules[lo];
    }
    return end - lo;
}

/* The one package module `module` (len bytes) declares: *found tells whether
 * the module is in the table; NULL when it is not or declares two. */
static const char *pxc_module_package(const cbm_pxc_packages_t *t, const char *module, size_t len,
                                      bool *found) {
    *found = false;
    if (!t || t->count == 0) {
        return NULL;
    }
    int lo = 0;
    int hi = t->count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        PXC_PKG_WORK(1);
        if (pxc_cmp_n(t->by_module[mid].module, module, len) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if (lo >= t->count || pxc_cmp_n(t->by_module[lo].module, module, len) != 0) {
        return NULL;
    }
    *found = true;
    PXC_PKG_WORK(1);
    bool two = lo + 1 < t->count && pxc_cmp_n(t->by_module[lo + 1].module, module, len) == 0;
    return two ? NULL : t->by_module[lo].package;
}

/* ── The declared-type step's import map from a file's own import rows ──
 *
 * For an engine row with scope_imports_from_rows (pxc_engine_t). Every row
 * binds its local name. A row whose path is `<package>.<rest>` for a project
 * package (the longest such prefix) binds the one QN `<module>.<rest>` a
 * module of that package defines (no QN when two modules or none do: then
 * the path itself, which names nothing in the registry). An open row (local
 * CBM_TYPE_SCOPE_OPEN_KEY) over a package binds every module of it; over a
 * type (`<package>.<rest>`), the one QN as above. With the row's
 * scope_own_package, each other module of the file's own package is open as
 * well (CBM_TYPE_SCOPE_OWN_PACKAGE). Keys and values live in `scratch`. */
typedef struct {
    const char **keys;
    const char **vals;
    int count;
    int cap;
    CBMArena *scratch;
} pxc_rows_map_t;

static void pxc_rows_map_add(pxc_rows_map_t *m, const char *key, const char *val) {
    if (m->count == m->cap) {
        int cap = m->cap ? m->cap * 2 : 16;
        const char **keys =
            (const char **)cbm_arena_alloc(m->scratch, (size_t)cap * sizeof(char *));
        const char **vals =
            (const char **)cbm_arena_alloc(m->scratch, (size_t)cap * sizeof(char *));
        if (!keys || !vals) {
            return;
        }
        if (m->count) {
            memcpy(keys, m->keys, (size_t)m->count * sizeof(char *));
            memcpy(vals, m->vals, (size_t)m->count * sizeof(char *));
        }
        m->keys = keys;
        m->vals = vals;
        m->cap = cap;
    }
    m->keys[m->count] = key;
    m->vals[m->count] = val;
    m->count++;
}

/* An open import of a whole package: one value (`marker`,
 * CBM_TYPE_SCOPE_OPEN_PACKAGE or for the own package CBM_TYPE_SCOPE_OWN_PACKAGE,
 * and the package), answered through the type index (pxc_open_package). */
static void pxc_rows_map_open_package(pxc_rows_map_t *m, char marker, const char *package,
                                      size_t len) {
    const char *val = cbm_arena_sprintf(m->scratch, "%c%.*s", marker, (int)len, package);
    if (val) {
        pxc_rows_map_add(m, CBM_TYPE_SCOPE_OPEN_KEY, val);
    }
}

typedef struct {
    const cbm_pxc_packages_t *t;
    CBMArena *scratch;
} pxc_open_package_ud_t;

/* cbm_type_scope_t.open_package over the type index. */
static const char *pxc_open_package(const void *ud, const char *package, const char *dotted,
                                    bool *two) {
    const pxc_open_package_ud_t *u = (const pxc_open_package_ud_t *)ud;
    return pxc_package_type(u->t, u->scratch, package, strlen(package), dotted, two);
}

static void pxc_rows_map_row(const cbm_pipeline_ctx_t *ctx, const cbm_pxc_packages_t *t,
                             pxc_rows_map_t *m, const char *local, const char *path) {
    (void)ctx;
    bool open = strcmp(local, CBM_TYPE_SCOPE_OPEN_KEY) == 0;
    const char *const *mods = NULL;
    int mod_count = 0;
    size_t pkg_len = strlen(path);
    /* The longest prefix of the path that is a project package. */
    for (;;) {
        mod_count = cbm_pxc_package_modules(t, path, pkg_len, &mods);
        if (mod_count > 0) {
            break;
        }
        while (pkg_len > 0 && path[pkg_len - 1] != '.') {
            pkg_len--;
        }
        if (pkg_len == 0) {
            break;
        }
        pkg_len--; /* drop the '.' */
    }
    if (mod_count > 0 && open && path[pkg_len] == '\0') {
        pxc_rows_map_open_package(m, CBM_TYPE_SCOPE_OPEN_PACKAGE, path, pkg_len);
        return;
    }
    /* The one `<module>.<rest>` a module of the package defines: two modules
     * defining it are no answer, never a pick. */
    bool two = false;
    const char *member =
        mod_count > 0 && path[pkg_len] == '.'
            ? pxc_package_type(t, m->scratch, path, pkg_len, path + pkg_len + 1, &two)
            : NULL;
    pxc_rows_map_add(m, local, member ? member : path);
}

static int pxc_scope_imports_from_rows(const cbm_pipeline_ctx_t *ctx, const cbm_pxc_packages_t *t,
                                       const CBMFileResult *fr, const char *module_qn,
                                       bool own_package, CBMArena *scratch, const char ***out_keys,
                                       const char ***out_vals) {
    pxc_rows_map_t m = {.scratch = scratch};
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        if (imp->local_name && imp->local_name[0] && imp->module_path && imp->module_path[0]) {
            const char *local = imp->local_name;
            const char *path = imp->module_path;
            /* `import a.b.*` is the path "a.b.*" under "*" in a Kotlin row: the
             * map reads the package. `import a.B as C` is a.B under C. */
            size_t len = strlen(path);
            if (len > 2 && strcmp(path + len - 2, ".*") == 0) {
                len -= 2;
            }
            if (len < strlen(path)) {
                path = cbm_arena_strndup(scratch, path, len);
            }
            if (path && path[0] && local[0]) {
                pxc_rows_map_row(ctx, t, &m, local, path);
            }
        }
    }
    if (own_package && fr->namespace_name && fr->namespace_name[0]) {
        /* The other modules of the own package, as one open package (the own
         * module answers before any open import does). */
        const char *key = pxc_package_key(scratch, fr->namespace_name);
        const char *const *mods = NULL;
        int mod_count = key ? cbm_pxc_package_modules(t, key, strlen(key), &mods) : 0;
        bool other =
            mod_count > 1 || (mod_count == 1 && (!module_qn || strcmp(mods[0], module_qn) != 0));
        if (other) {
            pxc_rows_map_open_package(&m, CBM_TYPE_SCOPE_OWN_PACKAGE, key, strlen(key));
        }
    }
    *out_keys = m.keys;
    *out_vals = m.vals;
    return m.count;
}

/* ── Identities in the namespace form of the JVM registries ────────────
 *
 * The collector names a JVM def `<package>.<name>` (pxc_jvm_def_qn) after the
 * fold and the attach, which read graph QNs. An identity is a graph QN of a
 * type the step found either in the def's own module or in a module of the
 * package table (its import map is built from those, scope_imports_from_rows),
 * so its registry form is the package of that module, then its name: the own
 * module with the file's own package (`own_ns`), else the longest prefix of
 * the QN that is a table module, which must declare one package. An identity
 * in a module without a package keeps its QN (its type was not renamed); one
 * whose module is unknown or declares two packages is dropped. */
static const char *pxc_jvm_identity(CBMArena *arena, const char *qn, size_t len,
                                    const char *module_qn, const char *own_ns,
                                    const cbm_pxc_packages_t *t) {
    const char *leaf = qn;
    for (size_t i = 0; i < len; i++) {
        if (qn[i] == '.') {
            leaf = qn + i + 1;
        }
    }
    size_t leaf_len = len - (size_t)(leaf - qn);
    const char *ns = NULL;
    bool found = false;
    size_t mod_len = module_qn ? strlen(module_qn) : 0;
    /* The longest prefix that is a module: the own module, or a table one. */
    for (size_t cut = leaf > qn ? (size_t)(leaf - qn) - 1 : 0; !found && cut > 0; cut--) {
        if (qn[cut] != '.') {
            continue;
        }
        if (cut == mod_len && strncmp(qn, module_qn, mod_len) == 0) {
            found = true;
            ns = own_ns;
            break;
        }
        ns = pxc_module_package(t, qn, cut, &found);
        if (found && !ns) {
            return NULL; /* the module declares two packages */
        }
    }
    if (!found) {
        return NULL;
    }
    if (!ns || !ns[0]) {
        return cbm_arena_strndup(arena, qn, len);
    }
    return cbm_arena_sprintf(arena, "%s.%.*s", ns, (int)leaf_len, leaf);
}

/* A def's "spelling=QN|..." identities in the registry form, in `arena`;
 * NULL when none is left. */
static const char *pxc_jvm_identities(CBMArena *arena, const char *type_scope,
                                      const char *module_qn, const char *own_ns,
                                      const cbm_pxc_packages_t *t) {
    int pieces = 1;
    for (const char *p = type_scope; p && *p; p++) {
        pieces += *p == '|';
    }
    /* Each identity's "spelling=" and its registry form, then one copy. */
    const char **spell = (const char **)cbm_arena_alloc(arena, (size_t)pieces * sizeof(char *));
    size_t *spell_len = (size_t *)cbm_arena_alloc(arena, (size_t)pieces * sizeof(size_t));
    const char **form = (const char **)cbm_arena_alloc(arena, (size_t)pieces * sizeof(char *));
    int kept = 0;
    size_t total = 0;
    for (const char *p = type_scope; spell && spell_len && form && p && *p;) {
        const char *eq = strchr(p, '=');
        if (!eq) {
            break;
        }
        const char *bar = strchr(eq, '|');
        size_t qlen = bar ? (size_t)(bar - eq - 1) : strlen(eq + 1);
        const char *j = pxc_jvm_identity(arena, eq + 1, qlen, module_qn, own_ns, t);
        if (j && kept < pieces) {
            spell[kept] = p;
            spell_len[kept] = (size_t)(eq - p) + 1;
            form[kept] = j;
            total += spell_len[kept] + strlen(j) + 1;
            kept++;
        }
        p = bar ? bar + 1 : eq + 1 + qlen;
    }
    char *out = kept ? (char *)cbm_arena_alloc(arena, total) : NULL;
    size_t at = 0;
    for (int i = 0; out && i < kept; i++) {
        if (i) {
            out[at++] = '|';
        }
        memcpy(out + at, spell[i], spell_len[i]);
        at += spell_len[i];
        memcpy(out + at, form[i], strlen(form[i]));
        at += strlen(form[i]);
    }
    if (out) {
        out[at] = '\0';
    }
    return out;
}

/* A JVM def renamed into the namespace form (pxc_jvm_def_qn), from the graph
 * QN, parent class and name it was collected with. */
/* A Java nested type's owner, the type it is declared in (its graph QN, which
 * the rename below turns into the namespace form): the member-type index of
 * the Java registries reads it (cbm_jvm_register_member_links). A top-level
 * type, or any other def, keeps what it has. A Kotlin nested type's graph QN
 * does not nest; its owner comes from the extractor (decl_owner, in
 * pxc_build_lsp_def). */
static void pxc_jvm_type_owner(CBMArena *arena, CBMLSPDef *d, const char *module_qn) {
    /* The labels the Java registrar registers as types (java_type_label). */
    static const char *const type_labels[] = {"Class", "Interface", "Enum", "Type", NULL};
    bool type = false;
    for (int i = 0; d->label && type_labels[i] && !type; i++) {
        type = strcmp(d->label, type_labels[i]) == 0;
    }
    size_t mod_len = module_qn ? strlen(module_qn) : 0;
    const char *qn = d->qualified_name;
    if (!type || d->receiver_type || !qn || !mod_len || strncmp(qn, module_qn, mod_len) != 0 ||
        qn[mod_len] != '.') {
        return;
    }
    const char *last = strrchr(qn + mod_len + 1, '.');
    if (last) {
        d->receiver_type = cbm_arena_strndup(arena, qn, (size_t)(last - qn));
    }
}

static void pxc_jvm_rename(CBMArena *arena, CBMLSPDef *d, const char *namespace_name) {
    CBMDefinition src;
    memset(&src, 0, sizeof(src));
    src.name = d->short_name;
    src.qualified_name = d->qualified_name;
    src.parent_class = d->receiver_type;
    d->qualified_name = pxc_jvm_def_qn(arena, &src, namespace_name, d->label);
    d->receiver_type = pxc_jvm_type_qn(arena, namespace_name, src.parent_class);
}

static const char *pxc_qn_leaf(const char *name) {
    if (!name) {
        return NULL;
    }
    const char *leaf = name;
    /* Base only: a callable identity suffix (#2061) may carry ':' labels. */
    const char *end = name + cbm_qn_callable_base_len(name);
    for (const char *p = name; p < end; p++) {
        if (*p == '.' || *p == ':' || *p == '/' || *p == '\\') {
            leaf = p + 1;
        }
    }
    return leaf;
}

static bool pxc_go_ident_byte(unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
           c >= 0x80;
}

/* Whether the '|'-joined name list holds exactly `name[0..len)`. */
static bool pxc_pipe_list_has(const char *list, const char *name, size_t len) {
    for (const char *p = list; p && *p;) {
        const char *bar = strchr(p, '|');
        size_t n = bar ? (size_t)(bar - p) : strlen(p);
        if (n == len && memcmp(p, name, len) == 0) {
            return true;
        }
        p = bar ? bar + 1 : p + n;
    }
    return false;
}

/* A Go type text with every bare identifier that names one of the
 * definition's type parameters (`T` in `[]T`, `map[K]V`, `func(T) T`, not the
 * `T` of `pkg.T`) spelled `any`: the registrars then type it as nothing of the
 * project instead of the package's own type of that name. The text itself,
 * unchanged, when it names none. */
static const char *pxc_go_mask_type_params(CBMArena *arena, const char *text, const char *params) {
    if (!text || !text[0] || !params || !params[0]) {
        return text;
    }
    size_t n = strlen(text);
    char *out = NULL;
    size_t at = 0;
    for (size_t i = 0; i < n;) {
        if (!pxc_go_ident_byte((unsigned char)text[i])) {
            if (out) {
                out[at++] = text[i];
            }
            i++;
            continue;
        }
        size_t start = i; /* a whole identifier, qualified (`pkg.T`) or bare */
        while (i < n && pxc_go_ident_byte((unsigned char)text[i])) {
            i++;
        }
        bool param = (start == 0 || text[start - 1] != '.') &&
                     pxc_pipe_list_has(params, text + start, i - start);
        if (param && !out) {
            /* Worst case: every byte a one-byte parameter, 3 bytes each. */
            out = (char *)cbm_arena_alloc(arena, n * 3 + 1);
            if (!out) {
                return text;
            }
            memcpy(out, text, start);
            at = start;
        }
        if (param) {
            memcpy(out + at, "any", 3);
            at += 3;
        } else if (out) {
            memcpy(out + at, text + start, i - start);
            at += i - start;
        }
    }
    if (!out) {
        return text;
    }
    out[at] = '\0';
    return out;
}

/* Whether lines [start, end] meet a region of the file the parser did not
 * read (CBMFileResult.error_ranges, "s-e,s-e[,+N]"). Ranges the cap dropped
 * ("+N"), or an incomplete parse without a list, meet every span. */
static bool pxc_meets_parse_gap(const CBMFileResult *fr, uint32_t start, uint32_t end) {
    if (!fr || !fr->parse_incomplete) {
        return false;
    }
    const char *p = fr->error_ranges;
    if (!p) {
        return true;
    }
    while (*p) {
        char *q = NULL;
        unsigned long s = strtoul(p, &q, 10);
        if (*p == '+' || !q || q == p || *q != '-') {
            return true;
        }
        p = q + 1;
        unsigned long e = strtoul(p, &q, 10);
        if (!q || q == p || s > e) {
            return true;
        }
        if (s <= end && e >= start) {
            return true;
        }
        p = *q == ',' ? q + 1 : q;
        if (*q && *q != ',') {
            return true;
        }
    }
    return false;
}

/* Convert one CBMDefinition into a CBMLSPDef. Returns 0 on success, -1
 * to skip (unsupported label or missing required field). dst gets borrowed
 * pointers into src and into `arena` for synthesised composites. */
static int pxc_build_lsp_def(CBMArena *arena, const CBMDefinition *src, const char *module_qn,
                             const char *namespace_name, CBMLanguage lang, CBMLSPDef *dst,
                             const pxc_base_scope_t *bs) {
    const char *label = pxc_map_label(arena, src->label);
    if (!label || !src->qualified_name || !src->name)
        return -1;
    memset(dst, 0, sizeof(*dst));
    /* A JVM def is renamed into its namespace form by the collector, after
     * the field fold and the identity attach have read its graph QN. */
    dst->qualified_name = cbm_arena_strdup(arena, src->qualified_name);
    dst->receiver_type = src->parent_class ? cbm_arena_strdup(arena, src->parent_class) : NULL;
    /* A Kotlin member type's owner, as the extractor read it from the syntax
     * tree (CBMDefinition.decl_owner): the member-type index reads it as it
     * reads a Java nested type's (pxc_jvm_type_owner); the rename gives it the
     * namespace form. */
    if (lang == CBM_LANG_KOTLIN && !dst->receiver_type && src->decl_owner &&
        cbm_label_is_type_like(src->label)) {
        dst->receiver_type = cbm_arena_strdup(arena, src->decl_owner);
    }
    /* Copies, not borrows: a result may be parked on disk (spill mode) the
     * moment the collector is done with it; the def list outlives it. */
    dst->short_name = cbm_arena_strdup(arena, src->name);
    dst->label = label;
    dst->def_module_qn = module_qn;
    dst->namespace_name = namespace_name ? cbm_arena_strdup(arena, namespace_name) : NULL;
    /* C# types carry their OWN declared namespace: the file-level one is only
     * the file's first namespace, wrong for every later namespace (#2120). */
    if (lang == CBM_LANG_CSHARP && cbm_label_is_type_like(src->label)) {
        dst->namespace_name =
            src->decl_namespace ? cbm_arena_strdup(arena, src->decl_namespace) : NULL;
    }
    /* PHP types too, where the extractor recorded it (a file may hold several
     * namespaces): the member lookup finds a trait by namespace and name. */
    if (lang == CBM_LANG_PHP && src->decl_namespace && cbm_label_is_type_like(src->label)) {
        dst->namespace_name = cbm_arena_strdup(arena, src->decl_namespace);
    }
    dst->is_interface = (strcmp(label, "Interface") == 0 || strcmp(label, "Protocol") == 0);
    /* The return-type string. The Go registrar splits it on '|' (go_lsp.c
     * split_pipe_types), so a Go result LIST arrives split into its element
     * types: `(*T, error)` as `*T|error`, a named `(t *T)` as `*T`. The raw
     * list text did not parse, so every variable bound by a cross-file
     * multi-value or named-result call (`t, err := pkg.New()`) stayed untyped
     * (F-G8 D1). A single result, and every other language, keeps the raw
     * text the registrar already parses (`[]T` stays a slice). */
    const char *go_list = (lang == CBM_LANG_GO && src->return_type)
                              ? pxc_go_result_list(arena, src->return_type)
                              : NULL;
    if (go_list) {
        dst->return_types = go_list;
    } else {
        dst->return_types = src->return_type ? cbm_arena_strdup(arena, src->return_type) : NULL;
    }
    const CBMDefTypeFacts *facts = src->type_facts;
    if ((lang == CBM_LANG_GO || lang == CBM_LANG_PYTHON) && !dst->return_types && facts &&
        facts->value_type) {
        /* The type of a Go package-level value or of a Python module's variable:
         * the registrars register the Variable as a value of it (go_lsp.c,
         * py_lsp.c); the graph never sees it. */
        dst->return_types = cbm_arena_strdup(arena, facts->value_type);
    }
    /* Languages whose cross registrars read embedded_types as QNs get their
     * bases resolved against the project registry; everyone else keeps the
     * raw source spelling their own registrar already knows how to handle. */
    bool raw_bases = !(bs && bs->reg && pxc_lang_resolves_base_qns(lang));
    dst->embedded_types = (bs && bs->reg && pxc_lang_resolves_base_qns(lang))
                              ? pxc_join_base_qns(arena, src->base_classes, bs, module_qn, src)
                              : pxc_join_pipe(arena, src->base_classes);
    if (lang == CBM_LANG_GO && facts && facts->go_embedded && facts->go_embedded[0]) {
        /* A Go struct's embedded types, as written; the Go registrar promotes
         * their members (the embedded-member hook, go_lsp.c). */
        dst->embedded_types =
            dst->embedded_types && dst->embedded_types[0]
                ? cbm_arena_sprintf(arena, "%s|%s", dst->embedded_types, facts->go_embedded)
                : cbm_arena_strdup(arena, facts->go_embedded);
    }
    /* Member lookup (member_walk.h): the kind of each supertype, with the
     * mixins (PHP trait uses) listed after the bases, and the rules of those
     * uses. Kinds that do not describe exactly the listed entries are left
     * out: the registrar then knows the ancestry only as unknown. */
    if (lang != CBM_LANG_GO && raw_bases && facts && (facts->base_kinds || facts->mixins)) {
        int nb = 0;
        while (src->base_classes && src->base_classes[nb]) {
            nb++;
        }
        int nm = 0;
        while (facts->mixins && facts->mixins[nm]) {
            nm++;
        }
        size_t bk = facts->base_kinds ? strlen(facts->base_kinds) : 0;
        bool more = bk > 0 && facts->base_kinds[bk - 1] == '+';
        bool kinds_ok = (int)bk - (more ? 1 : 0) == nb &&
                        (nm == 0 || (facts->mixin_kinds && (int)strlen(facts->mixin_kinds) == nm));
        const char **all =
            kinds_ok ? (const char **)cbm_arena_alloc(arena, (size_t)(nb + nm + 1) * sizeof(*all))
                     : NULL;
        char *kinds = kinds_ok ? (char *)cbm_arena_alloc(arena, (size_t)(nb + nm + 2)) : NULL;
        if (all && kinds) {
            for (int i = 0; i < nb; i++) {
                all[i] = src->base_classes[i];
                kinds[i] = facts->base_kinds[i];
            }
            for (int i = 0; i < nm; i++) {
                all[nb + i] = facts->mixins[i];
                kinds[nb + i] = facts->mixin_kinds[i];
            }
            all[nb + nm] = NULL;
            int nk = nb + nm;
            if (more) {
                kinds[nk++] = '+';
            }
            kinds[nk] = '\0';
            dst->embedded_types = pxc_join_pipe(arena, all);
            dst->supertype_kinds = kinds;
        }
        dst->member_rules =
            facts->member_rules ? cbm_arena_strdup(arena, facts->member_rules) : NULL;
    }
    dst->signature_param_types = NULL;
    dst->signature_param_count = 0;
    if (src->signature_param_types && src->signature_param_count > 0) {
        const char **types = (const char **)cbm_arena_alloc(
            arena, (size_t)src->signature_param_count * sizeof(const char *));
        if (types) {
            for (int i = 0; i < src->signature_param_count; i++) {
                types[i] = src->signature_param_types[i]
                               ? cbm_arena_strdup(arena, src->signature_param_types[i])
                               : NULL;
            }
            dst->signature_param_types = types;
            dst->signature_param_count = src->signature_param_count;
        }
    }
    dst->signature_param_marks = dst->signature_param_types && src->signature_param_marks
                                     ? cbm_arena_strdup(arena, src->signature_param_marks)
                                     : NULL;
    if (lang == CBM_LANG_GO && facts && facts->type_params) {
        /* A type parameter is never the package's type of its name: the
         * registrars see `any` for it (pxc_go_mask_type_params). */
        dst->return_types = pxc_go_mask_type_params(arena, dst->return_types, facts->type_params);
        for (int i = 0; i < dst->signature_param_count; i++) {
            dst->signature_param_types[i] =
                pxc_go_mask_type_params(arena, dst->signature_param_types[i], facts->type_params);
        }
    }
    dst->lang = lang;
    dst->alias_target = (lang == CBM_LANG_GO && src->alias_target)
                            ? cbm_arena_strdup(arena, src->alias_target)
                            : NULL;
    bool cpp_family = lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA;
    bool keeps_tparams =
        cpp_family || lang == CBM_LANG_RUST || lang == CBM_LANG_CSHARP || lang == CBM_LANG_PYTHON;
    const char *tparams = keeps_tparams && facts ? facts->type_params : NULL;
    dst->type_params = tparams ? cbm_arena_strdup(arena, tparams) : NULL;
    dst->base_args = NULL;
    if (lang == CBM_LANG_PYTHON && facts && cbm_label_is_type_like(src->label)) {
        dst->base_args = facts->base_args ? cbm_arena_strdup(arena, facts->base_args) : NULL;
        dst->type_params = NULL; /* pxc_py_class_params */
    }
    dst->decorators = NULL;
    if (src->decorators) {
        int n = 0;
        while (src->decorators[n]) {
            n++;
        }
        const char **decos =
            (const char **)cbm_arena_alloc(arena, (size_t)(n + 1) * sizeof(const char *));
        if (decos) {
            for (int i = 0; i < n; i++) {
                decos[i] = cbm_arena_strdup(arena, src->decorators[i]);
            }
            decos[n] = NULL;
            dst->decorators = decos;
        }
    }
    if (lang == CBM_LANG_RUST) {
        /* Exact impl-block provenance is captured while the Rust impl node is
         * still on hand.  Do not reconstruct it later from leaf names. */
        dst->trait_qn = src->impl_trait ? cbm_arena_strdup(arena, src->impl_trait) : NULL;
        dst->is_abstract = src->is_abstract;
    }
    if (lang == CBM_LANG_PHP) {
        /* A method without a body: a trait's is a requirement to the member
         * lookup (member_walk.h). */
        dst->is_abstract = src->is_abstract;
    }
    if (lang == CBM_LANG_RUBY) {
        dst->is_singleton = src->is_singleton;
        dst->mixin_refs = src->mixin_refs ? cbm_arena_strdup(arena, src->mixin_refs) : NULL;
    }
    if (lang == CBM_LANG_KOTLIN) {
        dst->is_override = src->is_override;
    }
    if (lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX) {
        dst->is_getter = src->is_getter;
        dst->is_setter = src->is_setter;
        /* A member declared without a body: the TS resolver reaches it through
         * a receiver of its owner's type only (CBM_FUNC_FLAG_SIGNATURE). */
        dst->is_abstract = src->is_abstract;
    }
    return 0;
}

/* The file's fields onto their owner types (field_defs "name:type|...", the
 * text the registrars read), as the language's engine row describes them
 * (pxc_engine_t field_*); defined with the engine table below. Runs inside
 * cbm_pxc_collect_all_defs — one site covers both the prebuilt-registry path
 * and the per-file fallback, since both consume all_defs. */
static void pxc_fold_fields(CBMArena *arena, const CBMFileResult *fr, CBMLSPDef *defs, int start,
                            int end, CBMLanguage lang, const pxc_base_scope_t *bs,
                            const char *module_qn);

/* Whether the engine row of `lang` builds the step's import map from the
 * file's own import rows (pxc_engine_t), and with its own package open. */
static bool pxc_scope_rows(CBMLanguage lang, bool *own_package);

/* One file's declared-type scope (type_scope.h): the project registry, the
 * file's module and LSP import map (from its own import rows over the run's
 * package table for a row with scope_imports_from_rows, in `scratch`), and
 * for a lexical row the file's definitions and module facts. The collector
 * attaches the file's identities with it, and a walk reads the calling
 * file's own identities from the same scope (cbm_pxc_file_scope). */
static cbm_type_scope_file_t *pxc_file_scope_begin(
    const cbm_pipeline_ctx_t *ctx, const cbm_type_scope_lang_t *row, const CBMFileResult *fr,
    const char *module_qn, const char **imp_keys, const char **imp_vals, int imp_count,
    const cbm_pxc_packages_t *packages, CBMArena *scratch) {
    if (!ctx || !ctx->registry || !row || !fr) {
        return NULL;
    }
    bool own_package = false;
    if (pxc_scope_rows(row->lang, &own_package)) {
        if (!scratch) {
            return NULL;
        }
        imp_count = pxc_scope_imports_from_rows(ctx, packages, fr, module_qn, own_package, scratch,
                                                &imp_keys, &imp_vals);
    }
    pxc_open_package_ud_t *open_ud =
        packages && scratch ? (pxc_open_package_ud_t *)cbm_arena_alloc(scratch, sizeof(*open_ud))
                            : NULL;
    if (open_ud) {
        *open_ud = (pxc_open_package_ud_t){.t = packages, .scratch = scratch};
    }
    cbm_type_scope_t scope = {.reg = ctx->registry,
                              .module_qn = module_qn,
                              .imp_keys = imp_keys,
                              .imp_vals = imp_vals,
                              .imp_count = imp_count,
                              .open_package = open_ud ? pxc_open_package : NULL,
                              .open_package_ud = open_ud};
    if (row->lang == CBM_LANG_GO) {
        scope.file_imports = &fr->imports;
        scope.indexed_packages = cbm_pipeline_get_pkgmap();
    }
    if (row->lexical_scopes) {
        /* The file's own scopes: its definitions and the module's ordered
         * namespace facts. */
        scope.file_defs = fr->defs.items;
        scope.file_def_count = fr->defs.count;
        scope.module_facts = &fr->py_namespace;
        scope.graph = ctx->gbuf; /* the graph the import map read */
    } else if (row->type_params_shadow) {
        scope.file_defs = fr->defs.items; /* type parameters, own member types */
        scope.file_def_count = fr->defs.count;
    }
    return cbm_type_scope_file_begin(row, &scope);
}

/* A Python annotation without the quotes of a forward reference and without its
 * `Optional[X]`, `X | None` or `None | X`. */
static void pxc_py_strip_optional(const char **annotation, size_t *length) {
    const char *text = *annotation;
    size_t n = *length;
    while (*text == ' ') {
        text++;
    }
    while (n > 0 && text[n - 1] == ' ') {
        n--;
    }
    if (n >= 2 && (text[0] == '"' || text[0] == '\'') && text[n - 1] == text[0]) {
        text++;
        n -= 2;
    }
    static const char *const optional_prefixes[] = {"Optional[", "typing.Optional["};
    for (size_t i = 0; i < sizeof(optional_prefixes) / sizeof(optional_prefixes[0]); i++) {
        size_t plen = strlen(optional_prefixes[i]);
        if (n > plen + 1 && strncmp(text, optional_prefixes[i], plen) == 0 && text[n - 1] == ']') {
            text += plen;
            n -= plen + 1;
            break;
        }
    }
    static const char none_tail[] = " | None";
    static const char none_head[] = "None | ";
    const size_t none_len = sizeof(none_tail) - 1;
    if (n > none_len && strncmp(text + n - none_len, none_tail, none_len) == 0) {
        n -= none_len;
    } else if (n > none_len && strncmp(text, none_head, none_len) == 0) {
        text += none_len;
        n -= none_len;
    }
    *annotation = text;
    *length = n;
}

/* Python annotation text -> the one type name it declares, or NULL. Strips a
 * string-literal forward reference and unwraps `Optional[X]`, `X | None` and
 * `None | X`. `Box[int]` gives Box, which the caller keeps if it is a class of
 * the project (`list[int]` and `Union[A, B]` give no such class). Anything else
 * with brackets, commas or a real union is dropped. */
const char *cbm_pxc_py_annotation_type_name(CBMArena *arena, const char *text) {
    if (!text) {
        return NULL;
    }
    size_t n = strlen(text);
    pxc_py_strip_optional(&text, &n);
    const char *args = n > 0 && text[n - 1] == ']' ? memchr(text, '[', n) : NULL;
    if (args) {
        int depth = 0;
        for (const char *p = args; p < text + n - 1; p++) {
            depth += (*p == '[') - (*p == ']');
            if (depth == 0) {
                return NULL; /* `Box[int] | list[int]` */
            }
        }
        n = (size_t)(args - text);
    }
    if (n == 0) {
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        char c = text[i];
        bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                  c == '_' || c == '.';
        if (!ok) {
            return NULL;
        }
    }
    return cbm_arena_strndup(arena, text, n);
}

const char *cbm_pxc_ts_annotation_type_name(CBMArena *arena, const char *text) {
    if (!text) {
        return NULL;
    }
    while (*text == ' ' || *text == '\n' || *text == '\t') {
        text++;
    }
    size_t n = 0;
    while ((text[n] >= 'a' && text[n] <= 'z') || (text[n] >= 'A' && text[n] <= 'Z') ||
           (text[n] >= '0' && text[n] <= '9') || text[n] == '_' || text[n] == '$' ||
           text[n] == '.') {
        n++;
    }
    if (n == 0 || text[0] == '.' || text[n - 1] == '.') {
        return NULL;
    }
    const char *rest = text + n;
    if (*rest == '<') { /* skip the balanced type arguments */
        int depth = 0;
        for (; *rest; rest++) {
            if (*rest == '<') {
                depth++;
            } else if (*rest == '>' && --depth == 0) {
                rest++;
                break;
            }
        }
        if (depth != 0) {
            return NULL;
        }
    }
    for (;;) {
        while (*rest == ' ' || *rest == '\n' || *rest == '\t') {
            rest++;
        }
        if (!*rest) {
            break;
        }
        if (strncmp(rest, "| null", 6) == 0) {
            rest += 6;
        } else if (strncmp(rest, "| undefined", 11) == 0) {
            rest += 11;
        } else {
            return NULL;
        }
    }
    return cbm_ts_type_keyword(text, n) ? NULL : cbm_arena_strndup(arena, text, n);
}

/* Go: a generic type's field_defs ("name:type|...") with its type parameters
 * masked in the type parts (pxc_go_mask_type_params), never in the names. */
static const char *pxc_go_mask_field_types(CBMArena *arena, const char *field_defs,
                                           const char *params) {
    if (!field_defs || !field_defs[0]) {
        return field_defs;
    }
    char *copy = cbm_arena_strdup(arena, field_defs);
    size_t cap = strlen(field_defs) * 3 + 1;
    char *out = copy ? (char *)cbm_arena_alloc(arena, cap) : NULL;
    if (!out) {
        return field_defs;
    }
    size_t at = 0;
    for (char *p = copy; p && *p;) {
        char *bar = strchr(p, '|');
        if (bar) {
            *bar = '\0';
        }
        char *colon = strchr(p, ':');
        const char *type = colon ? pxc_go_mask_type_params(arena, colon + 1, params) : NULL;
        size_t name_len = colon ? (size_t)(colon - p) + 1 : strlen(p);
        if (at) {
            out[at++] = '|';
        }
        memcpy(out + at, p, name_len);
        at += name_len;
        if (type) {
            size_t tl = strlen(type);
            memcpy(out + at, type, tl);
            at += tl;
        }
        p = bar ? bar + 1 : NULL;
    }
    out[at] = '\0';
    return out;
}

/* Python: a class's field_defs with each name its body binds (other than its
 * nested definitions) added as `name:` -- an attribute of unknown type, which
 * the registrar keeps as such (py_split_field_defs). The names
 * decide this file's identities (type_scope.h), so they must be part of its
 * stored row, which the incremental planner compares. */
static const char *pxc_py_add_class_bindings(CBMArena *arena, const char *field_defs,
                                             const char *bindings) {
    size_t total = (field_defs ? strlen(field_defs) : 0) + 2 * strlen(bindings) + 2;
    char *out = (char *)cbm_arena_alloc(arena, total);
    CBMHashTable *have = cbm_ht_create(16);
    if (!out || !have) {
        cbm_ht_free(have);
        return field_defs;
    }
    size_t at = 0;
    for (const char *p = field_defs; p && *p;) {
        const char *bar = strchr(p, '|');
        size_t n = bar ? (size_t)(bar - p) : strlen(p);
        const char *colon = memchr(p, ':', n);
        const char *name = cbm_arena_strndup(arena, p, colon ? (size_t)(colon - p) : n);
        if (name) {
            cbm_ht_set(have, name, (void *)name);
        }
        memcpy(out + at, p, n);
        at += n;
        out[at++] = '|';
        p = bar ? bar + 1 : p + n;
    }
    for (const char *p = bindings; *p;) {
        const char *bar = strchr(p, '|');
        size_t n = bar ? (size_t)(bar - p) : strlen(p);
        const char *name = n ? cbm_arena_strndup(arena, p, n) : NULL;
        if (name && !cbm_ht_get(have, name)) {
            cbm_ht_set(have, name, (void *)name);
            memcpy(out + at, p, n);
            at += n;
            out[at++] = ':';
            out[at++] = '|';
        }
        p = bar ? bar + 1 : p + n;
    }
    cbm_ht_free(have);
    if (at > 0) {
        at--; /* the last separator */
    }
    out[at] = '\0';
    return at ? out : field_defs;
}

/* The facts only the cross-file step reads (CBMDefTypeFacts), on the file's
 * LSP defs after the field folds: a Go generic type's field types name its
 * type parameters as `any`; a Python class body's bindings and a Python
 * body's `global` names join its field_defs (as `name:`, no type), so they are
 * part of the stored row the planner compares. One hash of the file's defs,
 * built only when one applies. */
static void pxc_apply_type_facts(CBMArena *arena, const CBMFileResult *fr, CBMLSPDef *defs,
                                 int start, int end, CBMLanguage lang) {
    if (!fr || (lang != CBM_LANG_GO && lang != CBM_LANG_PYTHON) || start >= end) {
        return;
    }
    CBMHashTable *by_qn = NULL;
    for (int di = 0; di < fr->defs.count; di++) {
        const CBMDefinition *d = &fr->defs.items[di];
        const CBMDefTypeFacts *f = d->type_facts;
        if (!f || !d->qualified_name || !d->label) {
            continue;
        }
        bool type_like = cbm_label_is_type_like(d->label);
        bool go_generic = lang == CBM_LANG_GO && type_like && f->type_params;
        bool py_bound = lang == CBM_LANG_PYTHON && type_like && f->class_bindings;
        bool py_global = lang == CBM_LANG_PYTHON && f->global_names;
        if (!go_generic && !py_bound && !py_global) {
            continue;
        }
        if (!by_qn) {
            by_qn = cbm_ht_create((uint32_t)(end - start + 1));
            for (int si = start; by_qn && si < end; si++) {
                if (defs[si].qualified_name && !cbm_ht_get(by_qn, defs[si].qualified_name)) {
                    cbm_ht_set(by_qn, defs[si].qualified_name, &defs[si]);
                }
            }
        }
        CBMLSPDef *dst = by_qn ? (CBMLSPDef *)cbm_ht_get(by_qn, d->qualified_name) : NULL;
        if (!dst) {
            continue;
        }
        if (go_generic) {
            dst->field_defs = pxc_go_mask_field_types(arena, dst->field_defs, f->type_params);
        }
        if (py_bound) {
            dst->field_defs = pxc_py_add_class_bindings(arena, dst->field_defs, f->class_bindings);
        }
        if (py_global) {
            dst->field_defs = pxc_py_add_class_bindings(arena, dst->field_defs, f->global_names);
        }
    }
    cbm_ht_free(by_qn);
}

/* Carry one Rust type-level impl independently of any method definition.
 * `impl Trait for Type {}` is semantically meaningful even when the block is
 * empty (the trait may provide defaults), so attaching the relation only to
 * concrete method records is lossy. */
static int pxc_build_rust_impl_relation(CBMArena *arena, const CBMImplTrait *impl,
                                        const char *project_name, const char *rel_path,
                                        const char *module_qn, CBMLSPDef *dst) {
    if (!arena || !impl || !impl->trait_name || !impl->struct_name || !impl->struct_qn) {
        return -1;
    }
    const char *receiver_qn = cbm_arena_strdup(arena, impl->struct_qn);
    memset(dst, 0, sizeof(*dst));
    dst->qualified_name = receiver_qn;
    dst->short_name = pxc_qn_leaf(receiver_qn);
    dst->label = "RustImpl";
    dst->receiver_type = receiver_qn;
    dst->def_module_qn = module_qn;
    dst->trait_qn = cbm_arena_strdup(arena, impl->trait_name); /* raw; canonicalized later */
    dst->lang = CBM_LANG_RUST;
    dst->is_rust_impl_relation = true;
    return 0;
}

/* ── Python namespace records (package re-exports) ────────────────────────
 *
 * A package's namespace holds what its __init__ imports, not only what it
 * defines: `models.CharField` exists because django/db/models/__init__.py
 * star-imports its fields module. This turns a module's ordered namespace
 * facts (cbm_extract_python_namespace_facts) into records next to its
 * definitions:
 *   PyReexport    a name the module's imports bind at the end of its top
 *                 level: short_name = the bound local, receiver_type = the
 *                 import's RAW module spec (one '.' per relative level, then
 *                 the dotted module), method_names_str = the imported member
 *   PyStarImport  `from X import *`: receiver_type = X's raw module spec,
 *                 method_names_str = "a|b", names it does not bring;
 *                 CBM_PY_STAR_SAME_NAMES: those of the module's star before
 *   PyAll         a literal `__all__`: method_names_str = "a|b|c"
 * Records are content-only -- built from the facts alone, with no import map
 * and no graph -- so every driver, the incremental surface probe and the
 * stored surface rows produce the same bytes for the same source, and the
 * records of an unchanged file travel through its surface row. The Python
 * cross registry resolves the specs to project modules and folds the records
 * into its export table (py_build_module_namespaces). The replay is
 * conservative: a later own definition, module import, shadow or delete drops
 * a name; a whole-namespace UNKNOWN fact (an effect, a compound statement)
 * drops what was recorded before it unless the fact is settled
 * (CBM_PY_NS_SETTLED), and later exact facts record again; a star import that
 * outlives one leaves out the names its module binds otherwise;
 * `__all__` is published only as a literal. Facts that are not COMPLETE
 * publish nothing. */
typedef struct {
    bool star;
    bool live;
    bool outlived;      /* an UNKNOWN came after it */
    const char *name;   /* bound local (PyReexport) */
    const char *spec;   /* raw module spec */
    const char *member; /* imported member (PyReexport) */
    const CBMPyNamespaceFact *fact;
} PxcPyNsOp;

/* `level` dots followed by `module` ("..pkg.mod", ".", "app.db"). */
static const char *pxc_py_module_spec(CBMArena *arena, uint32_t level, const char *module) {
    const char *mod = module ? module : "";
    if (level == 0)
        return mod[0] ? cbm_arena_strdup(arena, mod) : NULL;
    if (level > 64)
        return NULL;
    char dots[65];
    memset(dots, '.', level);
    dots[level] = '\0';
    return cbm_arena_sprintf(arena, "%s%s", dots, mod);
}

/* "a|b|c", or NULL for no name or without memory. */
static const char *pxc_py_join_names(CBMArena *arena, const char *const *items, int count) {
    size_t len = 1;
    for (int k = 0; k < count; k++)
        len += strlen(items[k]) + 1;
    char *names = count > 0 ? (char *)cbm_arena_alloc(arena, len) : NULL;
    if (!names)
        return NULL;
    size_t pos = 0;
    for (int k = 0; k < count; k++) {
        if (pos > 0)
            names[pos++] = '|';
        size_t l = strlen(items[k]);
        memcpy(names + pos, items[k], l);
        pos += l;
    }
    names[pos] = '\0';
    return names;
}

/* Number of records pxc_build_py_namespace_records can write for `fr` (one
 * per fact plus the __all__ record). */
static int pxc_py_namespace_record_bound(const CBMFileResult *fr) {
    if (!fr || fr->py_namespace.status != CBM_PY_NS_COMPLETE ||
        fr->py_namespace.language != CBM_LANG_PYTHON)
        return 0;
    return fr->py_namespace.count + 1;
}

/* Replay fr's namespace facts and write the surviving records to out[]
 * (capacity pxc_py_namespace_record_bound(fr)). Every string is copied into
 * `arena`: fr may be a reloaded spill freed right after. Returns the count. */
static int pxc_build_py_namespace_records(CBMArena *arena, const CBMFileResult *fr,
                                          const char *module_qn, CBMLSPDef *out) {
    int bound = pxc_py_namespace_record_bound(fr);
    if (!arena || !module_qn || bound <= 1)
        return 0;
    const CBMPyNamespaceFacts *facts = &fr->py_namespace;
    PxcPyNsOp *ops = (PxcPyNsOp *)cbm_arena_alloc(arena, (size_t)facts->count * sizeof(PxcPyNsOp));
    CBMHashTable *by_name = cbm_ht_create((uint32_t)facts->count);
    const char *scope = cbm_arena_strndup(arena, module_qn, cbm_fqn_symbol_scope_len(module_qn));
    if (!ops || !by_name || !scope) {
        cbm_ht_free(by_name);
        return 0;
    }
    int n = 0;
    enum { PXC_ALL_ABSENT, PXC_ALL_LITERAL, PXC_ALL_UNKNOWN } all_state = PXC_ALL_ABSENT;
    const char **all_names = NULL;
    int all_count = 0;
    int all_cap = 0;
    bool all_settled = true;
    int asked = 0; /* the records an UNKNOWN has judged already */
    for (int i = 0; i < facts->count; i++) {
        const CBMPyNamespaceFact *f = &facts->items[i];
        bool barrier = false;
        const char *bind_name = NULL; /* a name this fact (re)binds */
        const char *bind_spec = NULL; /* set when the binding is a re-export */
        switch (f->kind) {
        case CBM_PY_NS_IMPORT_NAME:
            bind_name = f->local_name;
            bind_spec = f->member_name
                            ? pxc_py_module_spec(arena, f->relative_level, f->module_name)
                            : NULL;
            break;
        case CBM_PY_NS_OWN_DEF:
        case CBM_PY_NS_IMPORT_MODULE:
        case CBM_PY_NS_SHADOW:
        case CBM_PY_NS_DELETE:
            bind_name = f->local_name;
            break;
        case CBM_PY_NS_IMPORT_STAR: {
            const char *spec = pxc_py_module_spec(arena, f->relative_level, f->module_name);
            if (!spec) {
                barrier = true;
            } else {
                ops[n++] = (PxcPyNsOp){.star = true, .live = true, .spec = spec, .fact = f};
            }
            break;
        }
        case CBM_PY_NS_ALL_SET:
        case CBM_PY_NS_ALL_APPEND:
            all_settled = (f->flags & CBM_PY_NS_SETTLED) != 0; /* one answer for the module */
            if (f->kind == CBM_PY_NS_ALL_SET) {
                all_state = PXC_ALL_LITERAL;
                all_count = 0;
            } else if (all_state != PXC_ALL_LITERAL) {
                all_state = PXC_ALL_UNKNOWN;
                break;
            }
            for (int k = 0; k < f->name_count && all_state == PXC_ALL_LITERAL; k++) {
                if (all_count == all_cap) {
                    int cap = all_cap ? all_cap * 2 : 16;
                    const char **grown =
                        (const char **)cbm_arena_alloc(arena, (size_t)cap * sizeof(char *));
                    if (!grown) {
                        all_state = PXC_ALL_UNKNOWN;
                        break;
                    }
                    if (all_count)
                        memcpy(grown, all_names, (size_t)all_count * sizeof(char *));
                    all_names = grown;
                    all_cap = cap;
                }
                all_names[all_count++] = f->names[k];
            }
            break;
        case CBM_PY_NS_ALL_UNKNOWN:
            all_state = PXC_ALL_UNKNOWN;
            break;
        case CBM_PY_NS_ALL_DELETE:
            all_state = PXC_ALL_ABSENT;
            all_count = 0;
            break;
        case CBM_PY_NS_UNKNOWN:
        default:
            barrier = true;
            break;
        }
        if (barrier) {
            for (; asked < n; asked++) {
                ops[asked].live =
                    ops[asked].live && (ops[asked].fact->flags & CBM_PY_NS_SETTLED) != 0;
                ops[asked].outlived = true;
            }
            if (all_state != PXC_ALL_LITERAL || !all_settled)
                all_state = PXC_ALL_UNKNOWN;
            continue;
        }
        if (!bind_name)
            continue;
        void *prev = cbm_ht_get(by_name, bind_name);
        if (prev)
            ops[(uintptr_t)prev - 1].live = false;
        if (bind_spec) {
            ops[n] = (PxcPyNsOp){.name = bind_name,
                                 .live = true,
                                 .spec = bind_spec,
                                 .member = f->member_name,
                                 .fact = f};
            cbm_ht_set(by_name, bind_name, (void *)(uintptr_t)(n + 1));
            n++;
        } else if (prev) {
            cbm_ht_delete(by_name, bind_name);
        }
    }
    cbm_ht_free(by_name);

    int written = 0;
    const char *star_names = NULL; /* what the module's stars do not bring */
    for (int k = 0; k < n; k++) {
        if (ops[k].star && ops[k].fact->name_count > 0)
            star_names = pxc_py_join_names(arena, ops[k].fact->names, ops[k].fact->name_count);
        if (!ops[k].live)
            continue;
        CBMLSPDef *d = &out[written];
        memset(d, 0, sizeof(*d));
        d->def_module_qn = module_qn;
        d->receiver_type = ops[k].spec;
        d->lang = CBM_LANG_PYTHON;
        if (ops[k].star) {
            d->label = "PyStarImport";
            d->qualified_name = scope;
            d->short_name = "*";
            if (ops[k].outlived && star_names) {
                d->method_names_str = star_names;
                star_names = CBM_PY_STAR_SAME_NAMES;
            }
        } else {
            d->label = "PyReexport";
            d->short_name = cbm_arena_strdup(arena, ops[k].name);
            d->method_names_str = cbm_arena_strdup(arena, ops[k].member);
            d->qualified_name = cbm_arena_sprintf(arena, "%s.%s", scope, ops[k].name);
            if (!d->short_name || !d->method_names_str)
                continue;
        }
        if (d->qualified_name)
            written++;
    }
    if (all_state == PXC_ALL_LITERAL) {
        const char *names = all_count ? pxc_py_join_names(arena, all_names, all_count) : "";
        if (names) {
            CBMLSPDef *d = &out[written++];
            memset(d, 0, sizeof(*d));
            d->qualified_name = scope;
            d->short_name = "__all__";
            d->label = "PyAll";
            d->def_module_qn = module_qn;
            d->method_names_str = names;
            d->lang = CBM_LANG_PYTHON;
        }
    }
    return written;
}

/* Whether `name` (len bytes) is one of a Rust function's type parameters
 * (CBMLSPDef.type_params; "?" names none). */
static bool pxc_rust_type_param(const char *params, const char *name, size_t len) {
    for (const char *p = params; p && *p;) {
        const char *bar = strchr(p, '|');
        size_t n = bar ? (size_t)(bar - p) : strlen(p);
        if (n == len && strncmp(p, name, len) == 0) {
            return true;
        }
        p = bar ? bar + 1 : p + n;
    }
    return false;
}

/* The path the file's imports give the name `head` (len bytes): NULL when
 * none binds it, "_" when two bind it differently. */
static const char *pxc_rust_import_head(const CBMImportArray *imports, const char *head,
                                        size_t len) {
    const char *path = NULL;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (!imp->local_name || !imp->module_path || strlen(imp->local_name) != len ||
            strncmp(imp->local_name, head, len) != 0) {
            continue;
        }
        if (path && strcmp(path, imp->module_path) != 0) {
            return "_";
        }
        path = imp->module_path;
    }
    return path;
}

static bool pxc_rust_ident_char(char c) {
    return isalnum((unsigned char)c) || c == '_';
}

static void pxc_rust_resolve_signature(CBMArena *arena, CBMLSPDef *d, const pxc_base_scope_t *scope,
                                       const char *module_qn, CBMHashTable *memo);

/* Collect a project-wide CBMLSPDef[] from all cached results. Returns a
 * malloc'd array (caller frees) of length *out_count. String fields are
 * borrowed from cache[i]->arena and from def_modules[i] (also borrowed).
 * Required configured-owner spill load failure: NULL, *out_count = -1, and
 * cleared out_def_starts. No partial aggregate is usable in that case. */
CBMLSPDef *cbm_pxc_collect_all_defs(const cbm_pipeline_ctx_t *ctx, CBMArena *arena,
                                    CBMFileResult **cache, const cbm_file_info_t *files,
                                    int file_count, const char *project_name, char **def_modules,
                                    int *out_count, int *out_def_starts) {
    return cbm_pxc_collect_all_defs_ex(ctx, arena, cache, files, file_count, project_name,
                                       def_modules, out_count, out_def_starts, NULL);
}

CBMLSPDef *cbm_pxc_collect_all_defs_ex(const cbm_pipeline_ctx_t *ctx, CBMArena *arena,
                                       CBMFileResult **cache, const cbm_file_info_t *files,
                                       int file_count, const char *project_name, char **def_modules,
                                       int *out_count, int *out_def_starts,
                                       const cbm_pxc_packages_t **out_packages) {
    if (out_packages) {
        *out_packages = NULL;
    }
    const cbm_result_spill_t *spill = ctx ? ctx->spill : NULL;
    bool owner_walk_required = ctx && atomic_load(&ctx->test_definition_owners_seen);
    CBMLSPDef *defs = NULL;
    size_t total = 0;
    for (int i = 0; i < file_count; i++) {
        int file_defs = 0;
        int impls = 0;
        int records = 0; /* a Python module's namespace records (re-exports) */
        if (cache[i]) {
            owner_walk_required = owner_walk_required || cache[i]->has_test_definition_owners;
            file_defs = cache[i]->defs.count;
            impls = cache[i]->impl_traits.count;
            records = pxc_py_namespace_record_bound(cache[i]);
        } else if (spill && cbm_result_spill_has(spill, i)) {
            /* The header carries the counts (and the fact stream's status and
             * size), so the bound needs no full load. */
            CBMFileResult hdr;
            if (cbm_result_spill_peek_header(spill, i, &hdr)) {
                file_defs = hdr.defs.count;
                impls = hdr.impl_traits.count;
                records = pxc_py_namespace_record_bound(&hdr);
            }
        }
        total += file_defs;
        if (files[i].language == CBM_LANG_RUST) {
            total += impls;
        }
        if (files[i].language == CBM_LANG_PYTHON) {
            total += records;
        }
    }
    if (total == 0) {
        *out_count = 0;
        if (out_def_starts) {
            memset(out_def_starts, 0, (size_t)(file_count + 1) * sizeof(int));
        }
        return NULL;
    }
    /* Spilling extraction results does not bound this project-wide array or
     * its owned strings. Refuse the lower bound before calloc can turn a
     * data archive into several more gigabytes of anonymous memory. */
    if (total > INT_MAX || total > SIZE_MAX / sizeof(CBMLSPDef) ||
        cbm_mem_would_exceed_budget(total * sizeof(CBMLSPDef))) {
        goto over_budget;
    }
    defs = (CBMLSPDef *)calloc(total, sizeof(CBMLSPDef));
    if (!defs) {
        *out_count = 0;
        if (out_def_starts) {
            memset(out_def_starts, 0, (size_t)(file_count + 1) * sizeof(int));
        }
        return NULL;
    }
    int capacity = total;
    int idx = 0;
    /* The run's package table, once, before any def: a row that reads the
     * step's import map from import rows needs every file's package. */
    const cbm_pxc_packages_t *packages = NULL;
    for (int fi = 0; ctx && ctx->registry && !packages && fi < file_count; fi++) {
        if (cbm_pxc_wants_identities(files[fi].language) &&
            pxc_scope_rows(files[fi].language, NULL)) {
            packages = pxc_packages_build(ctx, arena, cache, files, file_count, project_name,
                                          cbm_type_scope_lang(files[fi].language)->labels);
        }
    }
    if (out_packages) {
        *out_packages = packages;
    }
    for (int fi = 0; fi < file_count; fi++) {
        if (out_def_starts) {
            out_def_starts[fi] = idx;
        }
        const int file_start = idx;
        CBMFileResult *fr = cache[fi];
        bool fr_loaded = false;
        if (!fr && spill && cbm_result_spill_has(spill, fi)) {
            /* The test bit applies only here: registry and subsequent direct
             * loads remain real. Returning immediately forces exactly the
             * first actual collector spilled-load boundary, without timing. */
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
            bool force_null = owner_walk_required && ctx &&
                              (ctx->test_fault_mask & CBM_PIPELINE_TEST_FAULT_COLLECT_SPILL_NULL);
            fr = force_null ? NULL : cbm_result_spill_load(spill, fi);
#else
            fr = cbm_result_spill_load(spill, fi);
#endif
            fr_loaded = fr != NULL;
            if (!fr && owner_walk_required) {
                *out_count = -1;
                goto collect_failure;
            }
        }
        if (!fr)
            continue;
        if (!def_modules[fi]) {
            def_modules[fi] = cbm_pipeline_fqn_module_dir(project_name, files[fi].rel_path,
                                                          pxc_module_is_dir(files[fi].language));
        }
        const char *namespace_name = fr->namespace_name;
        if ((!namespace_name || !namespace_name[0]) && files[fi].rel_path) {
            namespace_name = pxc_infer_jvm_namespace(arena, files[fi].rel_path, files[fi].language);
        }
        /* One import map per FILE (not per def, and not per base name): the
         * cross-file base-class resolution below needs the same local-name →
         * import-QN view pass_semantic uses. Built only for the languages
         * that consume resolved base QNs, and only when a caller supplied the
         * pipeline context (the surface-probe path passes NULL and keeps the
         * raw spelling). */
        pxc_base_scope_t bs = {.imports = &fr->imports,
                               .pipeline = ctx,
                               .project_name = project_name,
                               .rel = files[fi].rel_path,
                               .lang = files[fi].language,
                               .fr = fr};
        /* The declared-type scope step (type_scope.h) reads the same map, for
         * the languages whose engine reads identities. */
        const cbm_type_scope_lang_t *scope_lang =
            ctx && ctx->registry && cbm_pxc_wants_identities(files[fi].language)
                ? cbm_type_scope_lang(files[fi].language)
                : NULL;
        bool resolve_bases = ctx && ctx->registry && pxc_lang_resolves_base_qns(files[fi].language);
        bool scope_rows = scope_lang && pxc_scope_rows(files[fi].language, NULL);
        if (resolve_bases || (scope_lang && !scope_rows)) {
            /* Bases and field annotations resolve through annotation-only
             * imports too: `if TYPE_CHECKING:` exists for them (#1277). */
            cbm_pxc_build_import_map_ex(ctx->gbuf, ctx->python_packages, project_name,
                                        files[fi].rel_path, files[fi].language, fr, true,
                                        &bs.imp_keys, &bs.imp_vals, &bs.imp_count);
        }
        if (resolve_bases) {
            bs.reg = ctx->registry;
            bs.gbuf = ctx->gbuf;
        }
        /* Python: one base-binding index for the file's bases and fields,
         * built on the first question. */
        pxc_py_ix_t py_ix = {.fr = fr, .module_qn = def_modules[fi], .ix = NULL, .tried = false};
        if ((resolve_bases || scope_lang) && files[fi].language == CBM_LANG_PYTHON &&
            def_modules[fi]) {
            bs.py_ix = &py_ix;
        }
        /* Bases, fields and declared types below resolve names of this file
         * (cbm_registry_caller_file_begin); the probe path has no context. */
        if (ctx) {
            cbm_registry_caller_file_begin(ctx->gbuf, files[fi].rel_path);
        }
        /* Rust: one answer per distinct path of the file's signatures. */
        CBMHashTable *rust_paths =
            files[fi].language == CBM_LANG_RUST ? cbm_ht_create(CBM_SZ_16) : NULL;
        for (int di = 0; di < fr->defs.count; di++) {
            const CBMDefinition *src = &fr->defs.items[di];
            if (pxc_build_lsp_def(arena, src, def_modules[fi], namespace_name, files[fi].language,
                                  &defs[idx], bs.reg ? &bs : NULL) == 0) {
                if (files[fi].language == CBM_LANG_RUST) {
                    pxc_rust_resolve_signature(arena, &defs[idx], &bs, def_modules[fi], rust_paths);
                }
                if (files[fi].language == CBM_LANG_PYTHON && cbm_label_is_type_like(src->label)) {
                    defs[idx].type_params = cbm_pxc_py_class_params(arena, fr, src, NULL, NULL);
                }
                /* A Kotlin type whose declaration the parser broke (a class
                 * recovered from an ERROR region, or one around it) lists
                 * no reliable member types: the walk meets it as unseen. */
                defs[idx].members_unread = files[fi].language == CBM_LANG_KOTLIN &&
                                           cbm_label_is_type_like(src->label) &&
                                           pxc_meets_parse_gap(fr, src->start_line, src->end_line);
                idx++;
            }
        }
        cbm_ht_free(rust_paths);
        /* The file's fields onto their owner types, as the engine row says. */
        pxc_fold_fields(arena, fr, defs, file_start, idx, files[fi].language, &bs, def_modules[fi]);
        const char *cs_usings = fr->cs_usings ? cbm_arena_strdup(arena, fr->cs_usings) : NULL;
        for (int k = file_start; cs_usings && k < idx; k++) {
            if (defs[k].embedded_types || defs[k].field_defs) {
                defs[k].usings = cs_usings;
            }
        }
        cbm_py_base_index_free(py_ix.ix);
        if (files[fi].language == CBM_LANG_PYTHON) {
            /* Package namespace records (re-exports), reserved in the bound
             * above; written only while they fit it (a result whose loaded
             * stream outgrew its header would otherwise overflow). */
            int need = pxc_py_namespace_record_bound(fr);
            if (need > 0 && idx + need <= capacity) {
                idx += pxc_build_py_namespace_records(arena, fr, def_modules[fi], &defs[idx]);
            }
            pxc_py_choose_get(arena, fr, defs, file_start, idx);
        }
        /* Go generic types and Python class bodies (CBMDefTypeFacts). */
        pxc_apply_type_facts(arena, fr, defs, file_start, idx, files[fi].language);
        if (files[fi].language == CBM_LANG_RUST) {
            for (int ii = 0; ii < fr->impl_traits.count; ii++) {
                if (pxc_build_rust_impl_relation(arena, &fr->impl_traits.items[ii], project_name,
                                                 files[fi].rel_path, def_modules[fi],
                                                 &defs[idx]) == 0) {
                    idx++;
                }
            }
        }
        /* Every declared type this file wrote, resolved once in this file's
         * scope; the identities travel with the defs (and their surface). */
        if (scope_lang) {
            CBMArena scope_scratch; /* an import map from rows, for this file */
            cbm_arena_init_lazy(&scope_scratch, CBM_SZ_4K);
            cbm_type_scope_file_t *ts_file =
                pxc_file_scope_begin(ctx, scope_lang, fr, def_modules[fi], bs.imp_keys, bs.imp_vals,
                                     bs.imp_count, packages, &scope_scratch);
            for (int di = file_start; ts_file && di < idx; di++) {
                cbm_type_scope_attach(ts_file, arena, &defs[di]);
            }
            cbm_type_scope_file_end(ts_file);
            cbm_arena_destroy(&scope_scratch);
        }
        cbm_registry_caller_file_end();
        /* JVM defs take the namespace form their registries key (the fold
         * and the attach above read their graph QNs), and their identities
         * with them. */
        for (int di = file_start; pxc_is_jvm_lang(files[fi].language) && di < idx; di++) {
            if (files[fi].language == CBM_LANG_JAVA) {
                pxc_jvm_type_owner(arena, &defs[di], def_modules[fi]);
            }
            if (defs[di].type_scope) {
                defs[di].type_scope = pxc_jvm_identities(arena, defs[di].type_scope,
                                                         def_modules[fi], namespace_name, packages);
            }
            if (namespace_name && namespace_name[0]) {
                pxc_jvm_rename(arena, &defs[di], namespace_name);
            }
        }
        cbm_pxc_free_import_map(bs.imp_keys, bs.imp_vals, bs.imp_count); /* NULL-safe */
        if (fr_loaded) {
            cbm_free_result(fr);
        }
    }
    if (out_def_starts) {
        out_def_starts[file_count] = idx;
    }
    *out_count = idx;
    return defs;

over_budget:
    cbm_log_error("mem.budget.exceeded", "phase", "lsp_cross_collect", "action", "fail_whole");
    *out_count = CBM_PXC_DEFS_OVER_BUDGET;
collect_failure:
    safe_free(defs);
    if (out_def_starts) {
        memset(out_def_starts, 0, ((size_t)file_count + 1) * sizeof(int));
    }
    return NULL;
}

bool cbm_pxc_append_defs(CBMLSPDef **defs, int *count, const CBMLSPDef *more, int more_count) {
    if (more_count <= 0) {
        return true;
    }
    CBMLSPDef *all = realloc(*defs, ((size_t)*count + (size_t)more_count) * sizeof(CBMLSPDef));
    if (!all) {
        return false;
    }
    memcpy(all + *count, more, (size_t)more_count * sizeof(CBMLSPDef));
    *defs = all;
    *count += more_count;
    return true;
}

/* Return the one source import path bound to `local_name`, or NULL when the
 * extraction metadata is absent or two distinct imports bind the same local.
 * The latter is deliberately fail-closed: choosing either path would turn an
 * ambiguous Python value into a fabricated CALL_REFERENCE. */
static const char *pxc_unique_import_path(const CBMFileResult *result, const char *local_name,
                                          bool *out_ambiguous) {
    if (out_ambiguous)
        *out_ambiguous = false;
    if (!result || !local_name)
        return NULL;
    const char *path = NULL;
    for (int i = 0; i < result->imports.count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        if (!imp->local_name || !imp->module_path || strcmp(imp->local_name, local_name) != 0) {
            continue;
        }
        if (path && strcmp(path, imp->module_path) != 0) {
            if (out_ambiguous)
                *out_ambiguous = true;
            return NULL;
        }
        path = imp->module_path;
    }
    return path;
}

static const char *pxc_import_leaf(const char *path) {
    if (!path)
        return NULL;
    const char *leaf = path;
    for (const char *p = path; *p; p++) {
        if (*p == '.' || *p == '/' || *p == '\\' || *p == ':')
            leaf = p + 1;
    }
    return leaf;
}

static char *pxc_kotlin_import_from_metadata(const CBMFileResult *result, const char *local_name) {
    bool ambiguous = false;
    const char *path = pxc_unique_import_path(result, local_name, &ambiguous);
    const char *leaf = pxc_import_leaf(path);
    if (ambiguous || !path || !path[0] || path[0] == '.' || !leaf ||
        strcmp(leaf, local_name) != 0) {
        return NULL;
    }
    /* Keep the source package/member spelling. Kotlin cross registries are
     * package-qualified (target.actual), not path/project-qualified. The
     * resolver still requires a registered function/type before emitting an
     * exact semantic relationship. */
    return strdup(path);
}

/* `import a.b` binds a, the package itself. */
static bool pxc_python_binds_root(const char *path, const char *local) {
    size_t len = strlen(local);
    return strncmp(path, local, len) == 0 && (path[len] == '.' || path[len] == '\0');
}

/* Whether every import that binds `local` is a plain `import local.x`: they all
 * bind one package. */
static bool pxc_python_one_root(const CBMFileResult *result, const char *local) {
    CBM_LSP_WORK(result->imports.count);
    for (int i = 0; i < result->imports.count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        if (imp->local_name && imp->module_path && strcmp(imp->local_name, local) == 0 &&
            !pxc_python_binds_root(imp->module_path, local))
            return false;
    }
    return true;
}

/* The IMPORTS edge of `import a.b.c as m` may end at a package on the way, P.a:
 * what the written path has beyond it, ".b.c". NULL when the target is the whole
 * path or no part of it. */
static const char *pxc_python_path_rest(const char *path, const char *qn, size_t qn_len) {
    size_t len = strlen(path);
    for (size_t held = len; held > 0; held--) {
        if (held < len && path[held] != '.')
            continue;
        if (held < qn_len && memcmp(qn + qn_len - held, path, held) == 0 &&
            qn[qn_len - held - 1] == '.')
            return held < len ? path + held : NULL;
    }
    return NULL;
}

/* A Java or Kotlin import names a declaration, and its edge the file that holds
 * it. The map's value is the declaration itself, which the QNs of its members
 * extend (`Type.member`); a File node's QN is extended by none. Its last names
 * are the import's: one for a type or a top-level function, more for a nested
 * type or a member, so the longest tail that names a node of the file. They
 * follow the file's module, or its directory for the Java class the file is
 * named after. NULL when no node has them (`pkg.*`). */
static const char *pxc_jvm_import_declaration(const cbm_gbuf_t *gbuf, const CBMFileResult *result,
                                              const char *local_name,
                                              const cbm_gbuf_node_t *target) {
    const char *path = pxc_unique_import_path(result, local_name, NULL);
    const char *ext = target->name ? strrchr(target->name, '.') : NULL;
    size_t cut = ext ? strlen(ext) + strlen(".__file__") : 0; /* ".java.__file__" */
    size_t stem = ext ? (size_t)(ext - target->name) : 0;
    size_t qn_len = strlen(target->qualified_name);
    if (!path || !ext || !target->file_path || strcmp(target->label, "File") != 0 ||
        qn_len <= cut + stem + SKIP_ONE) {
        return NULL;
    }
    for (const char *tail = path; tail; tail = strchr(tail, '.')) {
        tail += *tail == '.';
        for (int under_module = 0; under_module < PAIR_LEN; under_module++) {
            size_t scope = under_module ? qn_len - cut : qn_len - cut - stem - SKIP_ONE;
            char qn[CBM_SZ_1K];
            int n = snprintf(qn, sizeof(qn), "%.*s.%s", (int)scope, target->qualified_name, tail);
            const cbm_gbuf_node_t *node =
                n > 0 && (size_t)n < sizeof(qn) ? cbm_gbuf_find_named_by_qn(gbuf, qn) : NULL;
            if (node && node->file_path && strcmp(node->file_path, target->file_path) == 0) {
                return node->qualified_name;
            }
        }
    }
    return NULL;
}

/* IMPORTS edges correctly target dependency modules, but Python from-imports
 * also carry a source-level member: `from target import handler` is extracted
 * as module_path=`target.handler` while its edge targets Module `P.target`.
 * Reattach that member only when the raw metadata proves one unique,
 * non-aliased path. The shared Python registry must still materialize the
 * resulting exact QN before it earns CALL_REFERENCE. calls_reach (the CALLS
 * map, cbm_pxc_build_calls_import_map). Python: the target's own QN, no member
 * reattached, as the sequential route's CALLS map holds it. Kotlin: the QN of
 * the declaration, where the other map keeps the source path its cross
 * registry is keyed by. lsp_map: the engine's map (cbm_pxc_build_import_map_ex);
 * in Python it has all of the path of `import a.b.c as m`, and the search by name
 * does without: its reach is the edge's target. */
static char *pxc_import_value_qn(const cbm_gbuf_t *gbuf, CBMLanguage lang,
                                 const CBMFileResult *result, const char *local_name,
                                 const cbm_gbuf_node_t *target, bool calls_reach, bool lsp_map) {
    if (!target || !target->qualified_name)
        return NULL;
    if (lang == CBM_LANG_KOTLIN && !calls_reach) {
        /* The search by name knows `E` of `import a.b.D as E` by the declaration
         * alone: no node ends in E. */
        const char *leaf = pxc_import_leaf(pxc_unique_import_path(result, local_name, NULL));
        if (lsp_map || !leaf || strcmp(leaf, local_name) == 0)
            return pxc_kotlin_import_from_metadata(result, local_name);
    }
    const char *declaration = NULL;
    if (lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN)
        declaration = pxc_jvm_import_declaration(gbuf, result, local_name, target);
    if (lang != CBM_LANG_PYTHON || calls_reach)
        return strdup(declaration ? declaration : target->qualified_name);

    bool ambiguous = false;
    const char *path = pxc_unique_import_path(result, local_name, &ambiguous);
    if (ambiguous)
        return NULL;
    /* A package a manifest declares is imported through its own file: the node
     * P.src.click.__init__ is the module P.src.click. */
    const char *target_qn = target->qualified_name;
    size_t target_len = strlen(target_qn);
    const size_t init_len = strlen(".__init__");
    if (target_len > init_len && strcmp(target_qn + target_len - init_len, ".__init__") == 0)
        target_len -= init_len;
    bool package = target->label && strcmp(target->label, "Folder") == 0;
    const char *rest = lsp_map && package && path && !pxc_python_binds_root(path, local_name)
                           ? pxc_python_path_rest(path, target_qn, target_len)
                           : NULL;
    const char *source_leaf = pxc_import_leaf(path);
    size_t leaf_len = source_leaf ? strlen(source_leaf) : 0;
    bool names_target = target_len > leaf_len && target_qn[target_len - leaf_len - 1] == '.' &&
                        strncmp(target_qn + target_len - leaf_len, source_leaf, leaf_len) == 0;
    if (!rest && (!path || !source_leaf || strcmp(source_leaf, local_name) != 0 || names_target ||
                  !target->label ||
                  (strcmp(target->label, "Module") != 0 && strcmp(target->label, "Folder") != 0))) {
        return cbm_strndup(target_qn, target_len);
    }

    const char *beyond = rest ? rest + 1 : source_leaf;
    size_t need = target_len + 1 + strlen(beyond) + 1;
    char *qualified = (char *)malloc(need);
    if (!qualified)
        return NULL;
    snprintf(qualified, need, "%.*s.%s", (int)target_len, target_qn, beyond);
    return qualified;
}

/* ── JS/TS barrels ─────────────────────────────────────────────────
 * An import that lands on a Folder (`./svc` -> svc/index.ts) or on a module
 * that only re-exports the name never reaches the declaring module, so
 * `module.Name` is not in the registry and calls through the imported name
 * stay unresolved. The barrel registry answers what a file exports under a
 * name: one definition of the graph, or nothing. What it exports is read from
 * its stored scope (doclink_ts.c): a definition that a file keeps to itself is
 * no answer, and a name it exports by name never comes from its `export *` (the
 * ES rules). Two different definitions have no answer.
 *
 * Shape (the one the shared cross-file registries use): while the IMPORTS
 * passes create the edges, they record each JS/TS import's (target,
 * member) request and each file's scope. Once every IMPORTS edge exists, each
 * distinct request is answered once and the registry is published; the
 * import-map builders of both drivers only read it.
 *
 * The answers: every file a request can lead to is read once, for the names it
 * exports and its star lines. Then one name is taken after the other. What the
 * files export under it moves up the star lines, to every file that does not
 * export the name itself, in one value per file that the next name uses again.
 * A name taken from another file (`export { a as b } from`) is a question to
 * that file; when its answer changes, the names that asked have another turn.
 * An answer changes twice at most (nothing, a definition, no single one), so
 * the turns are bounded by the names and the export lines. The memory is the
 * files, their export lines and the questions, never names times files. There
 * is no recursion, and no depth or count cap decides what lands in the graph. */

static bool pxc_is_js_family(CBMLanguage lang) {
    return lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX;
}

static bool pxc_label_is_container(const char *label) {
    return label && (strcmp(label, "Module") == 0 || strcmp(label, "Folder") == 0 ||
                     strcmp(label, "File") == 0);
}

/* The definition of `name` in the file at rel_path, else NULL. The symbol QN
 * cbm_pipeline_fqn_compute would give is the file's symbol prefix (a byte
 * prefix of its File node QN: extension and a trailing index segment are
 * only ever cut from the end) plus `.name`, so it is built on the stack and
 * the lookup allocates nothing. */
static const cbm_gbuf_node_t *pxc_defined_symbol(const cbm_gbuf_t *gbuf, const char *project_name,
                                                 const char *rel_path, const char *name) {
    const cbm_gbuf_node_t *file_node = cbm_pipeline_file_node(gbuf, project_name, rel_path);
    if (!file_node || !file_node->qualified_name) {
        return NULL;
    }
    size_t prefix_len = cbm_pipeline_fqn_symbol_prefix_len(project_name, rel_path);
    if (prefix_len == 0 || prefix_len >= strlen(file_node->qualified_name) ||
        file_node->qualified_name[prefix_len] != '.') {
        return NULL;
    }
    char qn[CBM_SZ_1K];
    int wrote =
        snprintf(qn, sizeof(qn), "%.*s.%s", (int)prefix_len, file_node->qualified_name, name);
    if (wrote <= 0 || (size_t)wrote >= sizeof(qn)) {
        return NULL;
    }
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gbuf, qn);
    if (node && node->qualified_name && node->label && !pxc_label_is_container(node->label)) {
        return node;
    }
    return NULL;
}

/* The name a source text stands for: a string name (`export { "a" as b }`)
 * without its quotes. NULL for one with an escape, which is not decoded. */
static const char *pxc_ts_name(CBMArena *a, const char *text) {
    if (!text || strchr(text, '\\')) {
        return NULL;
    }
    size_t len = strlen(text);
    bool quoted = len >= PAIR_LEN && (text[0] == '"' || text[0] == '\'');
    return quoted ? cbm_arena_strndup(a, text + SKIP_ONE, len - PAIR_LEN) : text;
}

static bool pxc_edge_string_prop(const char *json, const char *key, char *out, size_t out_sz) {
    if (!json || !key || !out || out_sz == 0) {
        return false;
    }
    char needle[CBM_SZ_64];
    int wrote = snprintf(needle, sizeof(needle), "\"%s\":\"", key);
    if (wrote <= 0 || (size_t)wrote >= sizeof(needle)) {
        return false;
    }
    const char *start = strstr(json, needle);
    if (!start) {
        return false;
    }
    start += (size_t)wrote;
    const char *end = strchr(start, '"');
    size_t len = end ? (size_t)(end - start) : 0;
    if (!end || len == 0 || len >= out_sz || memchr(start, '\\', len)) {
        return false;
    }
    memcpy(out, start, len);
    out[len] = '\0';
    return true;
}

/* The string property `key` of an IMPORTS edge, of any length, in `a`; NULL when
 * it has none. */
static const char *pxc_edge_name(CBMArena *a, const char *json, const char *key) {
    char needle[CBM_SZ_64];
    snprintf(needle, sizeof(needle), "\"%s\":\"", key);
    const char *start = json ? strstr(json, needle) : NULL;
    if (!start) {
        return NULL;
    }
    start += strlen(needle);
    size_t len = strcspn(start, "\"\\");
    if (start[len] == '"') {
        return cbm_arena_strndup(a, start, len);
    }
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0); /* it holds an escape */
    const char *text = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), key));
    const char *copy = text ? cbm_arena_strdup(a, text) : NULL;
    yyjson_doc_free(doc);
    return copy;
}

/* An IMPORTS edge drawn for `export ... from` (pass_definitions.c,
 * pass_parallel.c write the property). */
static bool pxc_edge_is_reexport(const char *json) {
    return json && strstr(json, "\"reexport\":\"") != NULL;
}

/* "<node id>\x1f<name>" into buf; false when it does not fit. */
static bool pxc_rx_key(char *buf, size_t cap, int64_t id, const char *name) {
    int n = snprintf(buf, cap, "%lld\x1f%s", (long long)id, name ? name : "");
    return n > 0 && (size_t)n < cap;
}

/* The File node an IMPORTS target stands for: a Module's file, a Folder's
 * index file, a File itself. NULL for a definition or an unknown target. */
static const cbm_gbuf_node_t *pxc_barrel_file_of(const cbm_gbuf_t *gbuf, const char *project_name,
                                                 const cbm_gbuf_node_t *target) {
    if (!target || !target->label || !target->file_path) {
        return NULL;
    }
    if (strcmp(target->label, "File") == 0) {
        return target;
    }
    if (strcmp(target->label, "Module") == 0) {
        return cbm_pipeline_file_node(gbuf, project_name, target->file_path);
    }
    if (strcmp(target->label, "Folder") != 0) {
        return NULL;
    }
    static const char *const index_names[] = {"index.ts", "index.tsx", "index.mts",
                                              "index.js", "index.jsx", "index.mjs"};
    char rel[CBM_SZ_1K];
    for (size_t i = 0; i < sizeof(index_names) / sizeof(index_names[0]); i++) {
        int n = snprintf(rel, sizeof(rel), "%s/%s", target->file_path, index_names[i]);
        if (n <= 0 || (size_t)n >= sizeof(rel)) {
            return NULL;
        }
        const cbm_gbuf_node_t *file_node = cbm_pipeline_file_node(gbuf, project_name, rel);
        if (file_node) {
            return file_node;
        }
    }
    return NULL;
}

/* Work counters for the complexity guard: requests answered, and search steps
 * (import edges and exported names read, files a name moves up to). */
static _Atomic uint64_t g_pxc_barrel_requests = 0;
static _Atomic uint64_t g_pxc_barrel_steps = 0;

static void pxc_barrel_step(void) {
    atomic_fetch_add_explicit(&g_pxc_barrel_steps, 1, memory_order_relaxed);
}

void cbm_pxc_ts_barrel_stats(uint64_t *requests, uint64_t *steps) {
    if (requests) {
        *requests = atomic_load_explicit(&g_pxc_barrel_requests, memory_order_relaxed);
    }
    if (steps) {
        *steps = atomic_load_explicit(&g_pxc_barrel_steps, memory_order_relaxed);
    }
}

typedef struct {
    int64_t target_id;
    const char *member;
    int64_t def_id; /* 0: no single definition; the import keeps its target */
    bool own;       /* the target file's own definition, under its own name */
} pxc_barrel_req_t;

struct CBMTsBarrels {
    CBMArena arena;         /* requests and their keys */
    CBMHashTable *requests; /* "target id\x1fmember" -> pxc_barrel_req_t */
    CBMHashTable *reached;  /* "import value\x1fmember" -> the definition's QN */
    CBM_DYN_ARRAY(pxc_barrel_req_t *) order;
    CBMHashTable *namespaces; /* the present file's: local name -> the target's node */
    CBMArena scope_arena;     /* lives until the requests are answered */
    CBMHashTable *scopes;     /* rel_path -> the export and import lines of the file's scope */
};

/* What a name stands for: the node id of a definition (> 0), or one of these.
 * A value only ever goes up: nothing, a definition, PXC_RX_UNKNOWN. */
#define PXC_RX_NOTHING ((int64_t)0)
/* It is exported, but not as one definition that the graph has. */
#define PXC_RX_UNKNOWN ((int64_t)-1)

static int64_t pxc_rx_join(int64_t a, int64_t b) {
    if (a == b || b == PXC_RX_NOTHING) {
        return a;
    }
    return a == PXC_RX_NOTHING ? b : PXC_RX_UNKNOWN;
}

/* One name that one file exports. */
typedef struct {
    int next; /* the name's next export, -1 */
    int file;
    int name;
    const char *own; /* a definition of the file, by its name there, not looked up yet */
    int question;    /* it is what another file exports, -1 */
    int next_asker;  /* the next export with the same question, -1 */
    int64_t value;   /* without a question */
    bool type_only;  /* `export type { x }`: no value, so `export *` may still bring one */
} pxc_rx_export_t;

/* What does `file` export as `name`? */
typedef struct {
    int next; /* the name's next question, -1 */
    int file;
    int name;
    int askers; /* the first export that asks it, -1 */
    int64_t value;
} pxc_rx_question_t;

typedef struct {
    const char *text;
    int exports;   /* the first, -1 */
    int questions; /* the first, -1 */
    bool due;      /* it waits for a turn */
} pxc_rx_name_t;

typedef struct {
    const cbm_gbuf_node_t *node;
    bool loose; /* no module syntax: every definition counts as exported */
    /* It, or a file it star-exports, exports a name that nobody can read: what
     * its star lines bring may be exported twice. */
    bool unread;
    int above; /* its first entry in `above`: the files that star-export it */
    int above_count;
    /* The turn of one name (pxc_rx_turn): valid when `turn` is the present one. */
    int turn;
    int64_t value;
    int exports_it; /* the turn in which it exports the name itself */
    int asked;      /* the turn in which `question` asks it for the name */
    int question;
} pxc_rx_file_t;

/* `export * from` a file, by index. */
typedef struct {
    int from;
    int to;
} pxc_rx_star_t;

/* One resolve. Everything grows with the files read, their export lines and the
 * questions; nothing is kept per name and file. */
typedef struct {
    const cbm_gbuf_t *gbuf;
    cbm_pipeline_ctx_t *ctx;
    const char *project;
    CBMHashTable *scopes;        /* this run's (CBMTsBarrels) */
    CBMHashTable *stored_scopes; /* an update's, of the files it does not re-parse */
    CBMArena arena;
    CBMHashTable *file_ix;     /* rel_path -> index + 1 */
    CBMHashTable *name_ix;     /* text -> index + 1 */
    CBMHashTable *question_ix; /* "file name" -> index + 1 */
    CBM_DYN_ARRAY(pxc_rx_file_t) files;
    CBM_DYN_ARRAY(pxc_rx_name_t) names;
    CBM_DYN_ARRAY(pxc_rx_export_t) exports;
    CBM_DYN_ARRAY(pxc_rx_question_t) questions;
    CBM_DYN_ARRAY(pxc_rx_star_t) stars;
    CBM_DYN_ARRAY(int) work; /* the turn's files whose value went up */
    CBM_DYN_ARRAY(int) due;  /* the names that have a turn, in order */
    int *above;
    int loose_count;
    int turn;
    bool failed; /* memory ran out: no request gets an answer */
} pxc_rx_ctx_t;

#define PXC_RX_PUSH(c, array, item)                             \
    do {                                                        \
        int had = (array)->count;                               \
        cbm_da_push(array, item);                               \
        (c)->failed = (c)->failed || (array)->count != had + 1; \
    } while (0)

/* The index of a file, given its File node; -1 when memory ran out. */
static int pxc_rx_file(pxc_rx_ctx_t *c, const cbm_gbuf_node_t *node) {
    intptr_t known = (intptr_t)cbm_ht_get(c->file_ix, node->file_path);
    if (known > 0) {
        return (int)(known - 1);
    }
    pxc_rx_file_t file = {.node = node};
    PXC_RX_PUSH(c, &c->files, file);
    if (c->failed) {
        return CBM_NOT_FOUND;
    }
    cbm_ht_set(c->file_ix, node->file_path, (void *)(intptr_t)c->files.count);
    return c->files.count - 1;
}

static int pxc_rx_name(pxc_rx_ctx_t *c, const char *text) {
    intptr_t known = (intptr_t)cbm_ht_get(c->name_ix, text);
    if (known > 0) {
        return (int)(known - 1);
    }
    pxc_rx_name_t name = {
        .text = cbm_arena_strdup(&c->arena, text), .exports = -1, .questions = -1};
    c->failed = c->failed || !name.text;
    PXC_RX_PUSH(c, &c->names, name);
    if (c->failed) {
        return CBM_NOT_FOUND;
    }
    cbm_ht_set(c->name_ix, name.text, (void *)(intptr_t)c->names.count);
    return c->names.count - 1;
}

/* The question what `file` exports as `text`, asked once; -1 when memory ran
 * out. */
static int pxc_rx_ask(pxc_rx_ctx_t *c, int file, const char *text) {
    int name = file < 0 ? CBM_NOT_FOUND : pxc_rx_name(c, text);
    if (name < 0) {
        return CBM_NOT_FOUND;
    }
    char key[CBM_SZ_32];
    snprintf(key, sizeof(key), "%d %d", file, name);
    intptr_t known = (intptr_t)cbm_ht_get(c->question_ix, key);
    if (known > 0) {
        return (int)(known - 1);
    }
    const char *stored = cbm_arena_strdup(&c->arena, key);
    c->failed = c->failed || !stored;
    pxc_rx_question_t question = {
        .next = c->names.items[name].questions, .file = file, .name = name, .askers = -1};
    PXC_RX_PUSH(c, &c->questions, question);
    if (c->failed) {
        return CBM_NOT_FOUND;
    }
    c->names.items[name].questions = c->questions.count - 1;
    cbm_ht_set(c->question_ix, stored, (void *)(intptr_t)c->questions.count);
    return c->questions.count - 1;
}

/* What `name` is at an IMPORTS target that is a definition, else NULL. A file
 * and a definition in the index file of its folder can share one QN
 * (`server/render.ts` beside `function render` in server/index.ts); an import
 * of the file then lands on that definition, and the file's own definitions
 * still stand under the QN. Any other definition was found by the path's last
 * segment, so it is meant only when it bears the name. */
static const cbm_gbuf_node_t *pxc_rx_direct(const pxc_rx_ctx_t *c, const cbm_gbuf_node_t *target,
                                            const char *name) {
    if (!target->qualified_name || !target->name || !target->file_path) {
        return NULL;
    }
    char qn[CBM_SZ_1K];
    int n = snprintf(qn, sizeof(qn), "%s.%s", target->qualified_name, name);
    const cbm_gbuf_node_t *own =
        n > 0 && (size_t)n < sizeof(qn) ? cbm_gbuf_find_by_qn(c->gbuf, qn) : NULL;
    if (own && own->file_path && strcmp(own->file_path, target->file_path) != 0 &&
        pxc_defined_symbol(c->gbuf, c->project, own->file_path, name) == own) {
        return own;
    }
    return strcmp(target->name, name) == 0 ? target : NULL;
}

/* Make `e` what an import of `name` from an IMPORTS target stands for; it stays
 * PXC_RX_UNKNOWN when that is nothing the graph has. */
static void pxc_rx_from(pxc_rx_ctx_t *c, pxc_rx_export_t *e, const cbm_gbuf_node_t *target,
                        const char *name) {
    if (!target || !target->label || !name) {
        return;
    }
    if (!pxc_label_is_container(target->label)) {
        const cbm_gbuf_node_t *def = pxc_rx_direct(c, target, name);
        e->value = def ? def->id : PXC_RX_UNKNOWN;
        return;
    }
    const cbm_gbuf_node_t *file = pxc_barrel_file_of(c->gbuf, c->project, target);
    if (file && file->file_path) {
        e->question = pxc_rx_ask(c, pxc_rx_file(c, file), name);
    }
}

/* ── Reading a file ── */

/* A line of a file's scope (doclink_ts.c) that the search reads: its imports (I,
 * with `imports`), its `export *` lines (A), the names it exports (F S L E, D
 * when exported), an export that could not be read (U)
 * and whether it is a module (M). */
static bool pxc_ts_line_counts(const char *line, size_t len, bool imports) {
    if (len == 0 || !strchr(imports ? "IAFSLEDUM" : "AFSLEDUM", line[0])) {
        return false;
    }
    if (line[0] != 'D') {
        return true;
    }
    const char *flags = line + len;
    while (flags > line && flags[-1] != '\t') {
        flags--;
    }
    size_t n = (size_t)(line + len - flags);
    return memchr(flags, 'e', n) != NULL;
}

/* A record of a file's scope, its fields as doclink_ts.c lists them, "" for a
 * missing one. */
enum { PXC_TS_FIELDS = 4 };
typedef struct {
    char kind;
    const char *field[PXC_TS_FIELDS];
} pxc_ts_rec_t;

/* An import or a re-export of the file, from its edge: the local or the public
 * name, for a re-export the name at the target. */
typedef struct {
    const char *name;
    const char *imported; /* NULL: an import */
    const cbm_gbuf_node_t *target;
} pxc_rx_bind_t;

/* A file while it is read. */
typedef struct {
    int file;
    pxc_ts_rec_t *recs; /* sorted (pxc_ts_cmp_rec) */
    int rec_count;
    pxc_rx_bind_t *binds; /* sorted (pxc_rx_cmp_bind) */
    int bind_count;
} pxc_rx_reading_t;

/* The scope of a file, for the caller to cut up; NULL when it has none. */
static char *pxc_rx_scope(pxc_rx_ctx_t *c, const char *rel_path) {
    static const char tag[] = CBM_DOCLINK_TS_SCOPE_TAG "\n";
    char *text = (char *)cbm_ht_get(c->scopes, rel_path);
    if (text || c->ctx->doc_link_base_count == 0) {
        return text;
    }
    if (!c->stored_scopes) {
        c->stored_scopes = cbm_ht_create(CBM_SZ_1K);
        for (int i = 0; c->stored_scopes && i < c->ctx->doc_link_base_count; i++) {
            const cbm_doclink_scope_t *base = &c->ctx->doc_link_base[i];
            if (base->rel_path && base->scope &&
                strncmp(base->scope, tag, sizeof(tag) - SKIP_ONE) == 0) {
                cbm_ht_set(c->stored_scopes, base->rel_path, (void *)base->scope);
            }
        }
    }
    const char *stored =
        c->stored_scopes ? (const char *)cbm_ht_get(c->stored_scopes, rel_path) : NULL;
    text = stored ? cbm_arena_strdup(&c->arena, stored) : NULL;
    c->failed = c->failed || !c->stored_scopes || (stored && !text);
    return text;
}

static int pxc_ts_cmp_rec(const void *a, const void *b) {
    const pxc_ts_rec_t *ra = (const pxc_ts_rec_t *)a;
    const pxc_ts_rec_t *rb = (const pxc_ts_rec_t *)b;
    int order = (int)ra->kind - (int)rb->kind;
    for (int i = 0; order == 0 && i < PXC_TS_FIELDS; i++) {
        order = strcmp(ra->field[i], rb->field[i]);
    }
    return order;
}

/* Read the records of a scope, cutting `text` at its tabs and line ends. */
static void pxc_rx_read_scope(pxc_rx_ctx_t *c, char *text, pxc_rx_reading_t *r) {
    size_t lines = 0;
    for (const char *p = text; *p; p++) {
        lines += *p == '\n';
    }
    r->recs = (pxc_ts_rec_t *)cbm_arena_alloc(&c->arena, (lines + SKIP_ONE) * sizeof(*r->recs));
    if (!r->recs) {
        c->failed = true;
        return;
    }
    char *line = strchr(text, '\n'); /* the tag line has no record */
    while (line) {
        char *field = line + SKIP_ONE;
        line = strchr(field, '\n');
        if (line) {
            *line = '\0';
        }
        if (!pxc_ts_line_counts(field, strlen(field), true)) {
            continue;
        }
        pxc_ts_rec_t rec = {.kind = field[0]};
        for (int i = 0; i < PXC_TS_FIELDS; i++) {
            field = field ? strchr(field, '\t') : NULL;
            if (field) {
                *field++ = '\0';
            }
            rec.field[i] = field ? field : "";
        }
        r->recs[r->rec_count++] = rec;
    }
    qsort(r->recs, (size_t)r->rec_count, sizeof(*r->recs), pxc_ts_cmp_rec);
}

/* The first record of `kind` whose first field is `text`, else NULL. */
static const pxc_ts_rec_t *pxc_rx_record(const pxc_rx_reading_t *r, char kind, const char *text) {
    const pxc_ts_rec_t first = {.kind = kind, .field = {text, "", "", ""}};
    int lo = 0;
    int hi = r->rec_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (pxc_ts_cmp_rec(&r->recs[mid], &first) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    const pxc_ts_rec_t *rec = lo < r->rec_count ? &r->recs[lo] : NULL;
    return rec && rec->kind == kind && strcmp(rec->field[0], text) == 0 ? rec : NULL;
}

/* The IMPORTS edges out of a file. An update's graph lacks those of the files that
 * it does not re-parse, so they are loaded first, as stand-ins that the search
 * takes out again. 0 on a failure too (c->failed is set). */
static int pxc_rx_edges(pxc_rx_ctx_t *c, int64_t file_id, const cbm_gbuf_edge_t ***out) {
    static const char *const types[] = {"IMPORTS", NULL};
    cbm_pipeline_ctx_t *ctx = c->ctx;
    if (ctx->load_standin_edges &&
        ctx->load_standin_edges(ctx->standin_ud, ctx->gbuf, types, &file_id, SKIP_ONE) < 0) {
        ctx->standin_failed = true;
        c->failed = true;
        return 0;
    }
    int count = 0;
    return cbm_gbuf_find_edges_by_source_type(c->gbuf, file_id, types[0], out, &count) == 0 ? count
                                                                                            : 0;
}

static int pxc_rx_cmp_bind(const void *a, const void *b) {
    const pxc_rx_bind_t *ba = (const pxc_rx_bind_t *)a;
    const pxc_rx_bind_t *bb = (const pxc_rx_bind_t *)b;
    int order = strcmp(ba->name, bb->name);
    return order ? order
                 : strcmp(ba->imported ? ba->imported : "", bb->imported ? bb->imported : "");
}

/* The target of the file's import of `name` (`imported` NULL), or of its
 * re-export of `imported` as `name`. NULL when there is none (a package of no
 * indexed file has no edge), and when there are two: which one is meant, the
 * edges do not tell. */
static const cbm_gbuf_node_t *pxc_rx_bound(const pxc_rx_reading_t *r, const char *name,
                                           const char *imported) {
    const pxc_rx_bind_t first = {.name = name, .imported = imported};
    int lo = 0;
    int hi = r->bind_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (pxc_rx_cmp_bind(&r->binds[mid], &first) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    const cbm_gbuf_node_t *target = NULL;
    for (; lo < r->bind_count && pxc_rx_cmp_bind(&r->binds[lo], &first) == 0; lo++) {
        if (target && target != r->binds[lo].target) {
            return NULL;
        }
        target = r->binds[lo].target;
    }
    return target;
}

/* Read the file's import edges: its star targets, and what its names are bound
 * to. An import that binds no name (`import './x'`) carries the path's last
 * segment for one: it is left out. Returns whether the file re-exports anything. */
static bool pxc_rx_read_edges(pxc_rx_ctx_t *c, pxc_rx_reading_t *r) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = pxc_rx_edges(c, c->files.items[r->file].node->id, &edges);
    if (count == 0) {
        return false;
    }
    r->binds = (pxc_rx_bind_t *)cbm_arena_alloc(&c->arena, (size_t)count * sizeof(*r->binds));
    if (!r->binds) {
        c->failed = true;
        return false;
    }
    bool passes = false;
    for (int i = 0; i < count; i++) {
        pxc_barrel_step();
        const char *props = edges[i]->properties_json;
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(c->gbuf, edges[i]->target_id);
        if (!target || !props || strstr(props, CBM_IMPORT_PROP_STAND_IN)) {
            continue;
        }
        char kind[CBM_SZ_16] = "";
        bool reexport = pxc_edge_string_prop(props, "reexport", kind, sizeof(kind));
        passes = passes || reexport;
        if (strcmp(kind, "star") == 0) {
            const cbm_gbuf_node_t *to = pxc_barrel_file_of(c->gbuf, c->project, target);
            int index = to && to->file_path ? pxc_rx_file(c, to) : CBM_NOT_FOUND;
            if (index >= 0 && index != r->file) {
                pxc_rx_star_t line = {.from = r->file, .to = index};
                PXC_RX_PUSH(c, &c->stars, line);
            }
        } else if (!reexport || strcmp(kind, "named") == 0) {
            pxc_rx_bind_t bind = {.name = pxc_edge_name(&c->arena, props, "local_name"),
                                  .target = target};
            bind.imported = reexport ? pxc_edge_name(&c->arena, props, "imported") : NULL;
            if (bind.name && (bind.imported || !reexport)) {
                r->binds[r->bind_count++] = bind;
            }
        }
    }
    qsort(r->binds, (size_t)r->bind_count, sizeof(*r->binds), pxc_rx_cmp_bind);
    return passes;
}

/* Note one export of a file, in the lists of its name and of its question. */
static void pxc_rx_export(pxc_rx_ctx_t *c, pxc_rx_export_t e, const char *text) {
    pxc_barrel_step();
    e.name = pxc_rx_name(c, text);
    if (e.name < 0) {
        return;
    }
    e.next = c->names.items[e.name].exports;
    e.next_asker = e.question >= 0 ? c->questions.items[e.question].askers : -1;
    PXC_RX_PUSH(c, &c->exports, e);
    if (c->failed) {
        return;
    }
    c->names.items[e.name].exports = c->exports.count - 1;
    if (e.question >= 0) {
        c->questions.items[e.question].askers = c->exports.count - 1;
    }
}

/* One record of an exported name. An imported name is what its import binds:
 * `import { a as b } from './m'; export { b as c }` exports m's `a`, and so does
 * `import { c } from './m'; export { a as c } from './m'`, whose two lines share
 * one edge. */
static void pxc_rx_read_export(pxc_rx_ctx_t *c, const pxc_rx_reading_t *r,
                               const pxc_ts_rec_t *rec) {
    const char *text = pxc_ts_name(&c->arena, rec->field[0]);
    if (!text) {
        c->files.items[r->file].unread = true;
        return;
    }
    pxc_rx_export_t e = {.file = r->file, .question = -1, .value = PXC_RX_UNKNOWN};
    const char *local = rec->kind == 'L' ? rec->field[SKIP_ONE] : rec->field[0];
    const pxc_ts_rec_t *import =
        rec->kind == 'F' || rec->kind == 'L' ? pxc_rx_record(r, 'I', local) : NULL;
    if (rec->kind == 'F') {
        const char *imported = rec->field[PAIR_LEN];
        const cbm_gbuf_node_t *target = pxc_rx_bound(r, local, imported);
        if (!target && import && strcmp(import->field[PAIR_LEN], rec->field[SKIP_ONE]) == 0) {
            target = pxc_rx_bound(r, local, NULL);
        }
        e.type_only = rec->field[PXC_TS_FIELDS - 1][0] != '\0';
        pxc_rx_from(c, &e, target, pxc_ts_name(&c->arena, imported));
    } else if (rec->kind == 'L') {
        e.type_only = rec->field[PAIR_LEN][0] != '\0';
        char kind = import ? import->field[SKIP_ONE][0] : '\0';
        if (!import) {
            e.own = pxc_ts_name(&c->arena, local);
        } else if (kind != 's') { /* 's' is the module itself, 'd' its default export */
            pxc_rx_from(c, &e, pxc_rx_bound(r, local, NULL),
                        kind == 'd' ? "default"
                                    : pxc_ts_name(&c->arena, import->field[PXC_TS_FIELDS - 1]));
        }
    } else if (rec->kind != 'S') {
        e.own = text;
        /* A named default declaration binds only "default" outside its file. */
        if (rec->kind == 'D' && strchr(rec->field[SKIP_ONE], 'd')) {
            text = "default";
        }
    }
    pxc_rx_export(c, e, text);
}

/* Read what a file exports. The files its lines name join c->files, and are read
 * in their turn. */
static void pxc_rx_read(pxc_rx_ctx_t *c, int file) {
    pxc_rx_reading_t r = {.file = file};
    char *text = pxc_rx_scope(c, c->files.items[file].node->file_path);
    if (text) {
        pxc_rx_read_scope(c, text, &r);
    }
    bool module = false;
    bool unread = false;
    bool passes_on = !text;
    for (int i = 0; i < r.rec_count; i++) {
        char kind = r.recs[i].kind;
        module = module || kind == 'M';
        unread = unread || kind == 'U';
        passes_on = passes_on || kind == 'A' || kind == 'F' ||
                    (kind == 'L' && pxc_rx_record(&r, 'I', r.recs[i].field[SKIP_ONE]));
    }
    bool passes = passes_on && pxc_rx_read_edges(c, &r);
    if (c->failed) {
        return;
    }
    c->files.items[file].loose = !module;
    c->loose_count += !module;
    c->files.items[file].unread = unread || (!text && passes);
    for (int i = 0; i < r.rec_count; i++) {
        if (strchr("FSLED", r.recs[i].kind)) {
            pxc_rx_read_export(c, &r, &r.recs[i]);
        }
    }
}

/* The star lines, by the file they name; and up those lines, which files export
 * a name that nobody can read. */
static bool pxc_rx_link_stars(pxc_rx_ctx_t *c) {
    c->above = (int *)cbm_arena_alloc(&c->arena, ((size_t)c->stars.count + SKIP_ONE) * sizeof(int));
    if (!c->above) {
        return false;
    }
    for (int i = 0; i < c->stars.count; i++) {
        c->files.items[c->stars.items[i].to].above_count++;
    }
    int above = 0;
    for (int i = 0; i < c->files.count; i++) {
        pxc_rx_file_t *f = &c->files.items[i];
        f->above = above;
        above += f->above_count;
        f->above_count = 0;
        if (f->unread) {
            PXC_RX_PUSH(c, &c->work, i);
        }
    }
    for (int i = 0; i < c->stars.count; i++) {
        pxc_rx_file_t *to = &c->files.items[c->stars.items[i].to];
        c->above[to->above + to->above_count++] = c->stars.items[i].from;
    }
    while (c->work.count > 0) {
        const pxc_rx_file_t f = c->files.items[c->work.items[--c->work.count]];
        for (int i = 0; i < f.above_count; i++) {
            int up = c->above[f.above + i];
            if (!c->files.items[up].unread) {
                c->files.items[up].unread = true;
                PXC_RX_PUSH(c, &c->work, up);
            }
        }
    }
    return !c->failed;
}

/* ── One name after the other ── */

/* Let `name` have a turn, when anybody asks for it and it does not wait for one. */
static void pxc_rx_due(pxc_rx_ctx_t *c, int name) {
    if (c->names.items[name].questions >= 0 && !c->names.items[name].due) {
        c->names.items[name].due = true;
        PXC_RX_PUSH(c, &c->due, name);
    }
}

/* Join `value` into what the file has for the present name; the file is looked at
 * again when that changes it. */
static void pxc_rx_raise(pxc_rx_ctx_t *c, int file, int64_t value) {
    pxc_barrel_step();
    pxc_rx_file_t *f = &c->files.items[file];
    int64_t before = f->turn == c->turn ? f->value : PXC_RX_NOTHING;
    int64_t after = pxc_rx_join(before, value);
    if (after != before) {
        f->turn = c->turn;
        f->value = after;
        PXC_RX_PUSH(c, &c->work, file);
    }
}

/* The present name's question `q` has `value`: the exports that asked it take
 * it over, those of the same name at once, the others in a turn of their name. */
static void pxc_rx_answer(pxc_rx_ctx_t *c, int q, int64_t value) {
    pxc_rx_question_t *question = &c->questions.items[q];
    int64_t after = pxc_rx_join(question->value, value);
    if (after == question->value) {
        return;
    }
    question->value = after;
    for (int i = question->askers; i >= 0; i = c->exports.items[i].next_asker) {
        const pxc_rx_export_t *e = &c->exports.items[i];
        if (e->name == question->name) {
            pxc_rx_raise(c, e->file, after);
        } else {
            pxc_rx_due(c, e->name);
        }
    }
}

/* What an export stands for as far as it is known. A definition of its file is
 * looked up now, when somebody asks for the name. */
static int64_t pxc_rx_export_value(const pxc_rx_ctx_t *c, pxc_rx_export_t *e) {
    if (e->question >= 0) {
        return c->questions.items[e->question].value;
    }
    if (e->own) {
        const cbm_gbuf_node_t *def = pxc_defined_symbol(
            c->gbuf, c->project, c->files.items[e->file].node->file_path, e->own);
        e->value = def ? def->id : PXC_RX_UNKNOWN;
        e->own = NULL;
    }
    return e->value;
}

/* A file without module syntax counts as exporting all its definitions: raise
 * those of the name `text`. */
static void pxc_rx_raise_loose(pxc_rx_ctx_t *c, const char *text) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (c->loose_count == 0 || cbm_gbuf_find_by_name(c->gbuf, text, &nodes, &count) != 0) {
        return;
    }
    for (int i = 0; i < count; i++) {
        pxc_barrel_step();
        const char *path = nodes[i]->file_path;
        int file = path ? (int)(intptr_t)cbm_ht_get(c->file_ix, path) - 1 : CBM_NOT_FOUND;
        if (file >= 0 && c->files.items[file].loose &&
            pxc_defined_symbol(c->gbuf, c->project, path, text) == nodes[i]) {
            c->files.items[file].exports_it = c->turn;
            pxc_rx_raise(c, file, nodes[i]->id);
        }
    }
}

/* What every file has for one name: its own export of it, else what its star
 * targets have. A name a file exports itself comes from that line alone (the ES
 * rule); `export *` never brings a default export. */
static void pxc_rx_turn(pxc_rx_ctx_t *c, int name) {
    c->turn++;
    cbm_da_clear(&c->work);
    const pxc_rx_name_t *n = &c->names.items[name];
    for (int q = n->questions; q >= 0; q = c->questions.items[q].next) {
        c->files.items[c->questions.items[q].file].asked = c->turn;
        c->files.items[c->questions.items[q].file].question = q;
    }
    for (int i = n->exports; i >= 0; i = c->exports.items[i].next) {
        pxc_rx_export_t *e = &c->exports.items[i];
        if (!e->type_only) {
            c->files.items[e->file].exports_it = c->turn;
        }
        pxc_rx_raise(c, e->file, pxc_rx_export_value(c, e));
    }
    pxc_rx_raise_loose(c, n->text);
    bool by_star = strcmp(n->text, "default") != 0;
    while (c->work.count > 0) {
        const pxc_rx_file_t f = c->files.items[c->work.items[--c->work.count]];
        if (f.asked == c->turn) {
            pxc_rx_answer(c, f.question, f.value);
        }
        for (int i = 0; by_star && i < f.above_count; i++) {
            int up = c->above[f.above + i];
            const pxc_rx_file_t *u = &c->files.items[up];
            if (u->exports_it != c->turn) {
                pxc_rx_raise(c, up, u->unread ? PXC_RX_UNKNOWN : f.value);
            }
        }
    }
}

/* Every name that somebody asks for has its turns. When no answer changes any
 * more, a file that takes a name from one that does not have it still exports
 * that name: what it is, nobody knows. */
static void pxc_rx_turns(pxc_rx_ctx_t *c) {
    int at = 0;
    for (int n = c->names.count; n-- > 0;) {
        pxc_rx_due(c, n); /* the last first: a file is read before the ones it asks */
    }
    for (bool settled = false; !c->failed; settled = true) {
        for (; at < c->due.count && !c->failed; at++) {
            c->names.items[c->due.items[at]].due = false;
            pxc_rx_turn(c, c->due.items[at]);
        }
        if (settled) {
            return;
        }
        for (int q = 0; q < c->questions.count; q++) {
            pxc_rx_question_t *question = &c->questions.items[q];
            if (question->value != PXC_RX_NOTHING) {
                continue;
            }
            question->value = PXC_RX_UNKNOWN;
            for (int i = question->askers; i >= 0; i = c->exports.items[i].next_asker) {
                pxc_rx_due(c, c->exports.items[i].name);
            }
        }
    }
}

CBMTsBarrels *cbm_pxc_ts_barrels_new(void) {
    CBMTsBarrels *b = (CBMTsBarrels *)cbm_calloc(CBM_MEM_CLASS_RESOLVE, sizeof(*b));
    if (!b) {
        return NULL;
    }
    cbm_arena_init(&b->arena);
    cbm_arena_init(&b->scope_arena);
    b->requests = cbm_ht_create(CBM_SZ_64);
    b->reached = cbm_ht_create(CBM_SZ_64);
    b->namespaces = cbm_ht_create(CBM_SZ_16);
    b->scopes = cbm_ht_create(CBM_SZ_64);
    if (!b->requests || !b->reached || !b->namespaces || !b->scopes) {
        cbm_ht_free(b->requests);
        cbm_ht_free(b->reached);
        cbm_ht_free(b->namespaces);
        cbm_ht_free(b->scopes);
        cbm_arena_destroy(&b->arena);
        cbm_arena_destroy(&b->scope_arena);
        cbm_free(CBM_MEM_CLASS_RESOLVE, b);
        return NULL;
    }
    return b;
}

static void pxc_ts_barrels_drop_scopes(CBMTsBarrels *b) {
    cbm_ht_free(b->scopes);
    b->scopes = NULL;
    cbm_arena_destroy(&b->scope_arena);
}

void cbm_pxc_ts_barrels_free(CBMTsBarrels *b) {
    if (!b) {
        return;
    }
    pxc_ts_barrels_drop_scopes(b);
    cbm_ht_free(b->requests);
    cbm_ht_free(b->reached);
    cbm_ht_free(b->namespaces);
    cbm_da_free(&b->order);
    cbm_arena_destroy(&b->arena);
    cbm_free(CBM_MEM_CLASS_RESOLVE, b);
}

/* Default imports bind the public name "default" regardless of the local
 * alias. Namespace and require-member imports keep their module target. */
static const char *pxc_import_member(const CBMImport *imp) {
    if (!imp || !cbm_import_binds_local(imp) || imp->kind != CBM_IMPORT_KIND_DEFAULT) {
        return NULL;
    }
    if (imp->is_default) {
        return "default";
    }
    return imp->member && imp->member[0] ? imp->member : NULL;
}

/* True when `imp` is a JS/TS namespace import (`import * as Ns from '...'`):
 * binds a local name directly to the target module/folder with no member. */
static bool pxc_import_binds_namespace(const CBMImport *imp) {
    return cbm_import_binds_local(imp) && imp->kind == CBM_IMPORT_KIND_DEFAULT &&
           !imp->is_default && (!imp->member || !imp->member[0]);
}

/* For a single-level member access `<local>.<member>`: the target that `namespaces`
 * has for `<local>`, and *member; else NULL. */
static const cbm_gbuf_node_t *pxc_namespace_call(const CBMHashTable *namespaces,
                                                 const char *callee_name, const char **member) {
    const char *dot = callee_name ? strchr(callee_name, '.') : NULL;
    char local[CBM_SZ_512];
    size_t n = dot ? (size_t)(dot - callee_name) : 0;
    if (n == 0 || n >= sizeof(local) || !dot[SKIP_ONE] || strchr(dot + SKIP_ONE, '.')) {
        return NULL;
    }
    memcpy(local, callee_name, n);
    local[n] = '\0';
    *member = dot + SKIP_ONE;
    return cbm_ht_get(namespaces, local);
}

static void pxc_ts_barrels_add_request(CBMTsBarrels *b, int64_t target_id, const char *member) {
    char key[CBM_SZ_512];
    if (!pxc_rx_key(key, sizeof(key), target_id, member) || cbm_ht_has(b->requests, key)) {
        return;
    }
    pxc_barrel_req_t *r = (pxc_barrel_req_t *)cbm_arena_calloc(&b->arena, sizeof(*r));
    char *stored = cbm_arena_strdup(&b->arena, key);
    if (!r || !stored) {
        return; /* no request: the import keeps its target */
    }
    r->target_id = target_id;
    r->member = strchr(stored, '\x1f') + SKIP_ONE;
    cbm_ht_set(b->requests, stored, r);
    cbm_da_push(&b->order, r);
}

void cbm_pxc_ts_barrels_request(CBMTsBarrels *b, const char *rel_path, const CBMImport *imp,
                                const cbm_gbuf_node_t *target) {
    if (!b || !rel_path || !imp || !target || !pxc_label_is_container(target->label) ||
        !pxc_is_js_family(cbm_language_for_filename(rel_path))) {
        return;
    }
    const char *member = pxc_import_member(imp);
    if (member) {
        pxc_ts_barrels_add_request(b, target->id, member);
    } else if (pxc_import_binds_namespace(imp)) {
        cbm_ht_set(b->namespaces, imp->local_name, (void *)target);
    }
}

void cbm_pxc_ts_barrels_request_namespace_calls(CBMTsBarrels *b, const CBMFileResult *result) {
    if (!b || !result || cbm_ht_count(b->namespaces) == 0) {
        return;
    }
    for (int i = 0; i < result->calls.count; i++) {
        pxc_barrel_step();
        const char *member = NULL;
        const cbm_gbuf_node_t *target =
            pxc_namespace_call(b->namespaces, result->calls.items[i].callee_name, &member);
        if (target) {
            pxc_ts_barrels_add_request(b, target->id, member);
        }
    }
    cbm_ht_clear(b->namespaces); /* its keys are the file's */
}

void cbm_pxc_ts_barrels_scope(CBMTsBarrels *b, const char *rel_path, const char *scope) {
    static const char tag[] = CBM_DOCLINK_TS_SCOPE_TAG "\n";
    if (!b || !b->scopes || !rel_path || !scope ||
        strncmp(scope, tag, sizeof(tag) - SKIP_ONE) != 0) {
        return;
    }
    /* only an export by name looks at the imports (pxc_rx_read_export) */
    bool imports = strstr(scope, "\nL\t") || strstr(scope, "\nF\t");
    size_t kept = sizeof(tag);
    for (const char *line = strchr(scope, '\n'); line; line = strchr(line + SKIP_ONE, '\n')) {
        size_t len = strcspn(line + SKIP_ONE, "\n");
        kept += pxc_ts_line_counts(line + SKIP_ONE, len, imports) ? len + SKIP_ONE : 0;
    }
    char *key = cbm_arena_strdup(&b->scope_arena, rel_path);
    char *text = (char *)cbm_arena_alloc(&b->scope_arena, kept);
    if (!key || !text) {
        return; /* a star line without a scope gives nothing (pxc_rx_read) */
    }
    size_t at = sizeof(tag) - PAIR_LEN; /* each line kept brings its line end */
    memcpy(text, tag, at);
    for (const char *line = strchr(scope, '\n'); line; line = strchr(line + SKIP_ONE, '\n')) {
        size_t len = strcspn(line + SKIP_ONE, "\n");
        if (pxc_ts_line_counts(line + SKIP_ONE, len, imports)) {
            memcpy(text + at, line, len + SKIP_ONE);
            at += len + SKIP_ONE;
        }
    }
    text[at] = '\0';
    cbm_ht_set(b->scopes, key, text);
}

/* Note for the engine (pxc_ts_engine_imports) that an import of `member` whose value is
 * the QN of `value` means `def`. */
static void pxc_rx_note(CBMTsBarrels *b, const cbm_gbuf_node_t *value, const char *member,
                        const cbm_gbuf_node_t *def) {
    const char *key = value && value->qualified_name && def->qualified_name
                          ? cbm_arena_sprintf(&b->arena, "%s\x1f%s", value->qualified_name, member)
                          : NULL;
    if (key) {
        cbm_ht_set(b->reached, key, (void *)def->qualified_name);
    }
}

/* Answer the requests of `b`. */
static void pxc_rx_resolve(pxc_rx_ctx_t *c, CBMTsBarrels *b) {
    int *asked =
        (int *)cbm_arena_alloc(&c->arena, ((size_t)b->order.count + SKIP_ONE) * sizeof(int));
    if (!asked) {
        return;
    }
    for (int i = 0; i < b->order.count; i++) {
        const pxc_barrel_req_t *r = b->order.items[i];
        atomic_fetch_add_explicit(&g_pxc_barrel_requests, 1, memory_order_relaxed);
        const cbm_gbuf_node_t *file =
            pxc_barrel_file_of(c->gbuf, c->project, cbm_gbuf_find_by_id(c->gbuf, r->target_id));
        const char *member = pxc_ts_name(&c->arena, r->member);
        asked[i] = file && file->file_path && member ? pxc_rx_ask(c, pxc_rx_file(c, file), member)
                                                     : CBM_NOT_FOUND;
    }
    for (int i = 0; i < c->files.count && !c->failed; i++) {
        pxc_rx_read(c, i); /* the list grows while it is read */
    }
    if (c->failed || !pxc_rx_link_stars(c)) {
        return;
    }
    pxc_rx_turns(c);
    for (int i = 0; i < b->order.count && !c->failed; i++) {
        const pxc_rx_question_t *q = asked[i] >= 0 ? &c->questions.items[asked[i]] : NULL;
        if (!q || q->value <= 0) {
            continue;
        }
        pxc_barrel_req_t *r = b->order.items[i];
        const cbm_gbuf_node_t *own =
            pxc_defined_symbol(c->gbuf, c->project, c->files.items[q->file].node->file_path,
                               c->names.items[q->name].text);
        r->def_id = q->value;
        r->own = own && own->id == q->value;
        const cbm_gbuf_node_t *def = cbm_gbuf_find_by_id(c->gbuf, r->def_id);
        if (def && !r->own) {
            pxc_rx_note(b, def, r->member, def);
            pxc_rx_note(b, cbm_gbuf_find_by_id(c->gbuf, r->target_id), r->member, def);
        }
    }
}

void cbm_pxc_ts_barrels_resolve(CBMTsBarrels *b, cbm_pipeline_ctx_t *ctx) {
    if (!b || !b->scopes || !ctx || !ctx->gbuf) {
        return;
    }
    pxc_rx_ctx_t c = {
        .gbuf = ctx->gbuf, .ctx = ctx, .project = ctx->project_name, .scopes = b->scopes};
    cbm_arena_init(&c.arena);
    c.file_ix = cbm_ht_create(CBM_SZ_64);
    c.name_ix = cbm_ht_create(CBM_SZ_64);
    c.question_ix = cbm_ht_create(CBM_SZ_64);
    if (c.file_ix && c.name_ix && c.question_ix && b->order.count > 0) {
        pxc_rx_resolve(&c, b);
    }
    cbm_ht_free(c.file_ix);
    cbm_ht_free(c.name_ix);
    cbm_ht_free(c.question_ix);
    cbm_ht_free(c.stored_scopes);
    cbm_da_free(&c.files);
    cbm_da_free(&c.names);
    cbm_da_free(&c.exports);
    cbm_da_free(&c.questions);
    cbm_da_free(&c.stars);
    cbm_da_free(&c.work);
    cbm_da_free(&c.due);
    cbm_arena_destroy(&c.arena);
    pxc_ts_barrels_drop_scopes(b);          /* only the search reads them */
    cbm_gbuf_drop_standin_edges(ctx->gbuf); /* and these */
}

/* The published registry: set by the IMPORTS passes before resolve starts,
 * only read afterwards (one active pipeline at a time, as the pkgmap and the
 * declared-package map). */
static CBMTsBarrels *g_pxc_ts_barrels = NULL;

void cbm_pxc_ts_barrels_publish(CBMTsBarrels *b) {
    if (g_pxc_ts_barrels != b) {
        cbm_pxc_ts_barrels_free(g_pxc_ts_barrels);
    }
    g_pxc_ts_barrels = b;
}

/* The definition that the importing file's binding of `local` stands for at
 * `target`, else NULL. The search is for the name at the target (`helper` for
 * `import { helper as format }`), never for the local alias. *member is the name
 * by which a reader looks for it in the defining module: that one, or for a
 * default import, which names nothing there, the local name. *own: it is the
 * target file's own definition; NULL when it has the local name as well, since
 * the target, a module or a folder's index file, is no barrel for it: every reader
 * finds it under the target's QN. */
static const cbm_gbuf_node_t *pxc_ts_barrel_def(const cbm_gbuf_t *gbuf, const CBMFileResult *result,
                                                const char *local, const cbm_gbuf_node_t *target,
                                                const char **member, bool *own) {
    const CBMTsBarrels *b = g_pxc_ts_barrels;
    if (!b || !result || !local || !target) {
        return NULL;
    }
    const CBMImport *imp = NULL;
    for (int i = 0; i < result->imports.count; i++) {
        const CBMImport *it = &result->imports.items[i];
        if (!cbm_import_binds_local(it) || !it->local_name || strcmp(it->local_name, local) != 0) {
            continue;
        }
        if (imp && (!imp->member || !it->member || strcmp(imp->member, it->member) != 0)) {
            return NULL; /* one local, two different bindings */
        }
        imp = it;
    }
    char key[CBM_SZ_512];
    const char *asked = pxc_import_member(imp);
    if (!asked || !pxc_rx_key(key, sizeof(key), target->id, asked)) {
        return NULL;
    }
    const pxc_barrel_req_t *r = (const pxc_barrel_req_t *)cbm_ht_get(b->requests, key);
    if (!r || !r->def_id || (r->own && strcmp(local, asked) == 0)) {
        return NULL;
    }
    *member = strcmp(asked, "default") == 0 ? local : asked;
    *own = r->own;
    return cbm_gbuf_find_by_id(gbuf, r->def_id);
}

/* A definition that stands for itself as an import's value: a function, a class, or a
 * type under another name, for which no reader looks in its module. */
static bool pxc_ts_stands_for_itself(const cbm_gbuf_node_t *def, const char *local) {
    return strcmp(def->label, "Function") == 0 || strcmp(def->label, "Class") == 0 ||
           (cbm_label_is_type_like(def->label) && def->name && strcmp(def->name, local) != 0);
}

/* The node an import through a barrel stands for, else NULL (the import
 * keeps its target). A Function or Class answer is the definition itself, and so
 * is a type under another name. Any other answer (a value such as
 * `export const svc = new Service()`) binds the module that defines it, as an import from
 * that module would, and every reader then takes the member from that module
 * as it does there. That is the same definition only when the answer is
 * defined under the name the import binds: a value renamed on the way
 * (`export { svc as service }`) would read as another member of its module,
 * so it keeps the barrel target, as does one whose module shares its QN with a
 * definition (pxc_rx_direct): the QN names that definition. */
static const cbm_gbuf_node_t *pxc_ts_barrel_value(const cbm_gbuf_t *gbuf,
                                                  const CBMFileResult *result, const char *local,
                                                  const cbm_gbuf_node_t *target) {
    const char *member = NULL;
    bool own = false;
    const cbm_gbuf_node_t *def = pxc_ts_barrel_def(gbuf, result, local, target, &member, &own);
    if (!def || !def->qualified_name || !def->label) {
        return NULL;
    }
    if (pxc_ts_stands_for_itself(def, local)) {
        return def;
    }
    if (own) {
        return NULL;
    }
    const char *dot = strrchr(def->qualified_name, '.');
    if (!dot || dot == def->qualified_name || !member || !def->name ||
        strcmp(def->name, member) != 0 || strcmp(dot + SKIP_ONE, member) != 0) {
        return NULL;
    }
    size_t len = (size_t)(dot - def->qualified_name);
    char module_qn[CBM_SZ_1K];
    if (len >= sizeof(module_qn)) {
        return NULL;
    }
    memcpy(module_qn, def->qualified_name, len);
    module_qn[len] = '\0';
    const cbm_gbuf_node_t *module = cbm_gbuf_find_by_qn(gbuf, module_qn);
    return module && pxc_label_is_container(module->label) ? module : NULL;
}

/* The locals that namespace imports alone bind in a JS/TS file, each with itself for a
 * value; NULL when there is none. */
static CBMHashTable *pxc_namespace_locals(CBMLanguage lang, const CBMFileResult *result) {
    CBMHashTable *locals = NULL;
    if (!result || !g_pxc_ts_barrels || !pxc_is_js_family(lang)) {
        return NULL;
    }
    for (int pass = 0; pass < 2 && (pass == 0 || locals); pass++) {
        for (int i = 0; i < result->imports.count; i++) {
            const CBMImport *it = &result->imports.items[i];
            if (!cbm_import_binds_local(it) || !it->local_name) {
                continue;
            }
            bool space = pxc_import_binds_namespace(it);
            if (pass == 0 && space) {
                locals = locals ? locals : cbm_ht_create(CBM_SZ_16);
                cbm_ht_set(locals, it->local_name, (void *)it->local_name);
            } else if (pass > 0 && !space) {
                cbm_ht_delete(locals, it->local_name);
            }
        }
    }
    return locals;
}

static const cbm_gbuf_node_t *pxc_ts_barrel_namespace_def(const cbm_gbuf_t *gbuf,
                                                          const cbm_gbuf_node_t *target,
                                                          const char *member) {
    const CBMTsBarrels *b = g_pxc_ts_barrels;
    if (!b || !gbuf || !target || !member) {
        return NULL;
    }
    char key[CBM_SZ_512];
    if (!pxc_rx_key(key, sizeof(key), target->id, member)) {
        return NULL;
    }
    const pxc_barrel_req_t *r = (const pxc_barrel_req_t *)cbm_ht_get(b->requests, key);
    if (!r || !r->def_id || r->own) {
        return NULL; /* its own: found in the module that the namespace is */
    }
    const cbm_gbuf_node_t *def = cbm_gbuf_find_by_id(gbuf, r->def_id);
    if (!def || !def->qualified_name || !def->label) {
        return NULL;
    }
    return def;
}

static void pxc_import_map_push_owned(const char **keys, const char **vals, int *count, char *key,
                                      char *val) {
    if (key && val) {
        keys[*count] = key;
        vals[*count] = val;
        (*count)++;
        return;
    }
    free(key);
    free(val);
}

/* JS/TS namespace imports through barrels: materialize dotted
 * `"<Ns>.<Member>" -> def->qualified_name` entries so the TS resolver
 * and def filter see renamed and star re-exported components, functions and objects
 * without disturbing the bare `<Ns> -> <module>` entry. */
static void pxc_import_map_add_members(const cbm_gbuf_t *gbuf, const CBMFileResult *result,
                                       const CBMHashTable *namespaces, const char **keys,
                                       const char **vals, int *count, size_t capacity) {
    CBMHashTable *seen =
        namespaces && cbm_ht_count(namespaces) > 0 ? cbm_ht_create(CBM_SZ_64) : NULL;
    for (int c = 0; seen && c < result->calls.count && (size_t)*count < capacity; c++) {
        pxc_barrel_step();
        const char *cn = result->calls.items[c].callee_name;
        const char *member = NULL;
        const cbm_gbuf_node_t *target = pxc_namespace_call(namespaces, cn, &member);
        if (!target || cbm_ht_set(seen, cn, (void *)cn)) {
            continue;
        }
        const cbm_gbuf_node_t *def = pxc_ts_barrel_namespace_def(gbuf, target, member);
        if (def) {
            pxc_import_map_push_owned(
                keys, vals, count, cbm_strndup(cn, strlen(cn)),
                cbm_strndup(def->qualified_name, strlen(def->qualified_name)));
        }
    }
    cbm_ht_free(seen);
}

static bool pxc_import_map_has_local(const char *const *keys, int count, const char *local_name) {
    if (!keys || !local_name)
        return false;
    for (int i = 0; i < count; i++) {
        if (keys[i] && strcmp(keys[i], local_name) == 0)
            return true;
    }
    return false;
}

/* cbm_pipeline_python_import_qn, but not for a gRPC module (`*_pb2_grpc`, or a
 * class of one) whose generated file is not in the project: that QN holds the
 * source root (`P.src.shop.gen.cart_pb2_grpc`), and the key of the client's
 * Route is compared with the path of a .proto, so the module keeps the name the
 * import gives it (cbm_pipeline_emit_grpc_stub). */
static char *pxc_python_package_import_qn(const cbm_gbuf_t *gbuf,
                                          const cbm_python_packages_t *packages,
                                          const char *project_name, const char *rel_path,
                                          const char *module_path) {
    char *qn = cbm_pipeline_python_import_qn(packages, project_name, rel_path, module_path);
    static const char suffix[] = "_pb2_grpc";
    char *end = qn ? strstr(qn, suffix) : NULL;
    if (!end)
        return qn;
    end += sizeof(suffix) - 1;
    if (*end != '\0' && *end != '.')
        return qn;
    char rest = *end;
    *end = '\0';
    bool held = cbm_pipeline_lsp_target_node(gbuf, project_name, qn, false) != NULL;
    *end = rest;
    if (held)
        return qn;
    free(qn);
    return NULL;
}

/* Recover a Python import directly from extraction metadata when graph import
 * materialization produced no edge. Prefer an already materialized exact node
 * (including the shared project-prefix rule), then the top-level package as
 * the graph holds it (cbm_pipeline_python_import_qn; the only answer for an
 * aliased import and for `import a.b`, which binds `a`); otherwise accept the
 * ordinary non-aliased dotted spelling and let the sealed Python registry
 * decide whether that QN denotes a class/function. A wrong candidate cannot
 * earn a semantic edge because the resolver requires registry materialization. */
static char *pxc_python_import_from_metadata(const cbm_gbuf_t *gbuf,
                                             const cbm_python_packages_t *packages,
                                             const char *project_name, const char *rel_path,
                                             const char *local_name, const char *module_path) {
    if (!gbuf || !local_name || !module_path)
        return NULL;
    const char *source_leaf = pxc_import_leaf(module_path);
    if (!source_leaf || module_path[0] == '.')
        return NULL;
    if (strcmp(source_leaf, local_name) != 0)
        return pxc_python_package_import_qn(gbuf, packages, project_name, rel_path, module_path);

    const cbm_gbuf_node_t *exact =
        cbm_pipeline_lsp_target_node(gbuf, project_name, module_path, false);
    if (exact && exact->qualified_name)
        return strdup(exact->qualified_name);

    const char *last_dot = strrchr(module_path, '.');
    if (last_dot && last_dot > module_path) {
        size_t module_len = (size_t)(last_dot - module_path);
        char *module = cbm_alloc(CBM_MEM_CLASS_RESOLVE, module_len + 1);
        if (!module)
            return NULL;
        memcpy(module, module_path, module_len);
        module[module_len] = '\0';
        const cbm_gbuf_node_t *module_node =
            cbm_pipeline_lsp_target_node(gbuf, project_name, module, false);
        cbm_free(CBM_MEM_CLASS_RESOLVE, module);
        if (module_node && module_node->qualified_name && module_node->label &&
            (strcmp(module_node->label, "Module") == 0 ||
             strcmp(module_node->label, "Folder") == 0)) {
            size_t need = strlen(module_node->qualified_name) + 1 + strlen(source_leaf) + 1;
            char *qualified = (char *)malloc(need);
            if (!qualified)
                return NULL;
            snprintf(qualified, need, "%s.%s", module_node->qualified_name, source_leaf);
            return qualified;
        }
    }

    char *package_qn =
        pxc_python_package_import_qn(gbuf, packages, project_name, rel_path, module_path);
    if (package_qn)
        return package_qn;
    if (!project_name || !project_name[0])
        return strdup(module_path);
    size_t need = strlen(project_name) + 1 + strlen(module_path) + 1;
    char *qualified = (char *)malloc(need);
    if (!qualified)
        return NULL;
    snprintf(qualified, need, "%s.%s", project_name, module_path);
    return qualified;
}

/* The top-level package or folder `name` as a file of the project sees it. */
static char *pxc_python_root_qn(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                                const char *project_name, const char *rel_path, const char *name) {
    char *package = pxc_python_package_import_qn(gbuf, packages, project_name, rel_path, name);
    if (package)
        return package;
    const cbm_gbuf_node_t *node = cbm_pipeline_lsp_target_node(gbuf, project_name, name, false);
    bool folder = node && node->label && strcmp(node->label, "Folder") == 0;
    return folder ? cbm_strndup(node->qualified_name, strlen(node->qualified_name)) : NULL;
}

/* The node a Python local without an IMPORTS edge names, for the CALLS
 * reach map (cbm_pxc_build_calls_import_map): the node the import names when
 * the project holds it, else the module it is imported from (a re-export of
 * a package names the package, as the import resolver does), else NULL (no
 * entry). The value is spelled by pxc_import_value_qn, the map's one
 * allocation. */
static const cbm_gbuf_node_t *pxc_python_import_reach_node(const cbm_gbuf_t *gbuf,
                                                           const char *project_name,
                                                           const char *local_name,
                                                           const char *module_path) {
    if (!gbuf || !local_name || !module_path)
        return NULL;
    const char *source_leaf = pxc_import_leaf(module_path);
    if (!source_leaf || strcmp(source_leaf, local_name) != 0 || module_path[0] == '.')
        return NULL;
    const cbm_gbuf_node_t *exact =
        cbm_pipeline_lsp_target_node(gbuf, project_name, module_path, false);
    if (exact && exact->qualified_name)
        return exact;
    const char *last_dot = strrchr(module_path, '.');
    size_t module_len = last_dot ? (size_t)(last_dot - module_path) : 0;
    char module[CBM_SZ_512];
    if (module_len == 0 || module_len >= sizeof(module))
        return NULL;
    memcpy(module, module_path, module_len);
    module[module_len] = '\0';
    const cbm_gbuf_node_t *module_node =
        cbm_pipeline_lsp_target_node(gbuf, project_name, module, false);
    if (module_node && module_node->qualified_name && module_node->label &&
        (strcmp(module_node->label, "Module") == 0 || strcmp(module_node->label, "Folder") == 0))
        return module_node;
    return NULL;
}

/* Whether the map already holds the local spelled by the span start[0..n). */
static bool pxc_import_map_has_span(const char *const *keys, int count, const char *start,
                                    size_t n) {
    for (int i = 0; keys && i < count; i++) {
        if (keys[i] && strlen(keys[i]) == n && strncmp(keys[i], start, n) == 0)
            return true;
    }
    return false;
}

/* Whether a Python IMPORTS row (`local` -> `target`) names `target` through
 * the import whose dotted path ends target's QN, or ends it once its member
 * is left out (a re-export names the package). */
static bool pxc_import_names_target(const CBMImport *imp, const char *target_qn) {
    const char *path = imp->module_path;
    while (*path == '.')
        path++;
    size_t pl = strlen(path);
    size_t ql = strlen(target_qn);
    if (pl > 0 && ql > pl && target_qn[ql - pl - 1] == '.' &&
        strcmp(target_qn + ql - pl, path) == 0)
        return true;
    const char *dot = strrchr(path, '.');
    size_t ml = dot ? (size_t)(dot - path) : 0;
    return ml > 0 && ql > ml && target_qn[ql - ml - 1] == '.' &&
           strncmp(target_qn + ql - ml, path, ml) == 0;
}

/* Whether a Python IMPORTS row binds its local at runtime, decided per
 * row as the sequential route's CALLS map decides per import: a row that only
 * an annotation-only import (`if TYPE_CHECKING:`) names binds nothing, though
 * the same local has a runtime import elsewhere in the file. A row no import
 * of the local names is judged by the name, as before. */
static bool pxc_python_row_binds_runtime(const CBMFileResult *result, const char *local,
                                         const cbm_gbuf_node_t *target) {
    const CBMImportArray *imports = result ? &result->imports : NULL;
    bool runtime_names = false;
    bool type_only_names = false;
    for (int i = 0; imports && i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (!imp->local_name || !imp->module_path || strcmp(imp->local_name, local) != 0 ||
            !pxc_import_names_target(imp, target->qualified_name))
            continue;
        if (cbm_import_binds_runtime_name(imp))
            runtime_names = true;
        else
            type_only_names = true;
    }
    if (type_only_names && !runtime_names)
        return false;
    return cbm_imports_local_binds_runtime_name(imports, local);
}

static int pxc_build_import_map_impl(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                                     const char *project_name, const char *rel_path,
                                     CBMLanguage lang, const CBMFileResult *result,
                                     bool include_type_only, bool calls_reach,
                                     const char ***out_keys, const char ***out_vals,
                                     int *out_count);

/* Build per-file import map (local_name -> semantic import QN) from gbuf
 * IMPORTS edges. Both pipeline drivers call this implementation. Returns 0
 * with *out_count = 0 when the file has no IMPORTS edges. The CALLS map. */
int cbm_pxc_build_import_map(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                             const char *project_name, const char *rel_path, CBMLanguage lang,
                             const CBMFileResult *result, const char ***out_keys,
                             const char ***out_vals, int *out_count) {
    return cbm_pxc_build_import_map_ex(gbuf, packages, project_name, rel_path, lang, result, false,
                                       out_keys, out_vals, out_count);
}

bool cbm_pxc_needs_lsp_map(CBMLanguage lang, const CBMFileResult *result) {
    for (int i = 0; result && i < result->imports.count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        if (cbm_import_binds_local(imp) && !cbm_import_binds_runtime_name(imp))
            return true;
        const char *leaf = lang == CBM_LANG_PYTHON ? pxc_import_leaf(imp->module_path) : NULL;
        if (leaf && imp->local_name && strcmp(leaf, imp->local_name) != 0)
            return true;
    }
    return false;
}

int cbm_pxc_build_import_map_ex(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                                const char *project_name, const char *rel_path, CBMLanguage lang,
                                const CBMFileResult *result, bool include_type_only,
                                const char ***out_keys, const char ***out_vals, int *out_count) {
    return pxc_build_import_map_impl(gbuf, packages, project_name, rel_path, lang, result,
                                     include_type_only, false, out_keys, out_vals, out_count);
}

int cbm_pxc_build_calls_import_map(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                                   const char *project_name, const char *rel_path, CBMLanguage lang,
                                   const CBMFileResult *result, const char ***out_keys,
                                   const char ***out_vals, int *out_count) {
    return pxc_build_import_map_impl(gbuf, packages, project_name, rel_path, lang, result, false,
                                     lang == CBM_LANG_PYTHON || lang == CBM_LANG_KOTLIN, out_keys,
                                     out_vals, out_count);
}

/* Before the name of an import that binds none: no source text has it. */
enum { PXC_IMPORT_NO_NAME = '\x1f' };

/* calls_reach (Python and Kotlin): the values of cbm_pxc_build_calls_import_map. */
static int pxc_build_import_map_impl(const cbm_gbuf_t *gbuf, const cbm_python_packages_t *packages,
                                     const char *project_name, const char *rel_path,
                                     CBMLanguage lang, const CBMFileResult *result,
                                     bool include_type_only, bool calls_reach,
                                     const char ***out_keys, const char ***out_vals,
                                     int *out_count) {
    *out_keys = NULL;
    *out_vals = NULL;
    *out_count = 0;

    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    char *file_qn = cbm_pipeline_fqn_compute(project_name, rel_path, "__file__");
    const cbm_gbuf_node_t *file_node = file_qn ? cbm_gbuf_find_by_qn(gbuf, file_qn) : NULL;
    free(file_qn);
    if (file_node && cbm_gbuf_find_edges_by_source_type(gbuf, file_node->id, "IMPORTS", &edges,
                                                        &edge_count) != 0) {
        edges = NULL;
        edge_count = 0;
    }

    int metadata_count =
        (lang == CBM_LANG_PYTHON || lang == CBM_LANG_KOTLIN) && result ? result->imports.count : 0;
    /* A completed PHP binding snapshot can establish a genuinely empty map.
     * The ordinary map remains a compatibility projection; only the separate
     * typed snapshot may prove that an import was left unresolved. */
    cbm_php_vendor_names_t php_bindings = {0};
    if (lang == CBM_LANG_PHP)
        cbm_pipeline_php_vendor_names_build(gbuf, project_name, rel_path, result, &php_bindings);
    bool authoritative_empty = php_bindings.targets != NULL;
    cbm_pipeline_php_vendor_names_free(&php_bindings);
    if (edge_count == 0 && metadata_count == 0 && !authoritative_empty)
        return 0;

    /* Reserve space for dotted `<Ns>.<Member>` entries resolved through JS/TS
     * barrel re-exports for namespace imports (`import * as Ns from './dir'`). */
    size_t ns_barrel_cap = 0;
    CBMHashTable *ns_locals = edge_count > 0 ? pxc_namespace_locals(lang, result) : NULL;
    CBMHashTable *namespaces = ns_locals ? cbm_ht_create(CBM_SZ_16) : NULL;
    if (namespaces) {
        for (int i = 0; i < result->calls.count; i++) {
            const char *cn = result->calls.items[i].callee_name;
            if (cn && strchr(cn, '.') != NULL) {
                ns_barrel_cap++;
            }
        }
    }
    size_t capacity = (size_t)edge_count + (size_t)metadata_count + ns_barrel_cap;
    if (capacity == 0)
        capacity = 1;
    const char **keys = (const char **)calloc(capacity, sizeof(const char *));
    const char **vals = (const char **)calloc(capacity, sizeof(const char *));
    if (!keys || !vals) {
        free(keys);
        free(vals);
        cbm_ht_free(ns_locals);
        cbm_ht_free(namespaces);
        return 0;
    }
    int count = 0;
    bool last_binds = calls_reach && lang == CBM_LANG_PYTHON;
    /* last_binds: one entry per local, the last runtime import of it
     * (a later Python import rebinds the name), as the sequential route's
     * CALLS map holds it: the rows are read from the last, and a local that
     * already has its entry is skipped. */
    for (int i = 0; i < edge_count; i++) {
        const cbm_gbuf_edge_t *e = edges[last_binds ? edge_count - 1 - i : i];
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(gbuf, e->target_id);
        /* A re-export (`export { x } from './m'`) binds no local name in the
         * file that writes it. */
        if (!target || !target->qualified_name || !e->properties_json ||
            pxc_edge_is_reexport(e->properties_json))
            continue;
        const char *start = strstr(e->properties_json, "\"local_name\":\"");
        if (!start)
            continue;
        start += strlen("\"local_name\":\"");
        const char *end = strchr(start, '"');
        if (!end || end <= start)
            continue;
        size_t n = (size_t)(end - start);
        if (last_binds && pxc_import_map_has_span(keys, count, start, n))
            continue;
        /* `import './x/safe'` binds no name, so its made-up one answers for none
         * (PXC_IMPORT_NO_NAME). The file it loads still counts as imported. */
        bool no_name = strstr(e->properties_json, CBM_IMPORT_PROP_STAND_IN) != NULL;
        char *local = (char *)malloc(n + (no_name ? 1 : 0) + 1);
        if (!local)
            continue;
        local[0] = PXC_IMPORT_NO_NAME;
        memcpy(local + (no_name ? 1 : 0), start, n);
        local[n + (no_name ? 1 : 0)] = '\0';
        /* An annotation-only import (#1277) binds no CALLS name: it gets no value. */
        const CBMImportArray *imports = result ? &result->imports : NULL;
        bool binds = include_type_only ||
                     (last_binds ? pxc_python_row_binds_runtime(result, local, target)
                                 : cbm_imports_local_binds_runtime_name(imports, local));
        /* JS/TS: a Module that defines the member keeps its own QN; a barrel
         * that only re-exports it stands for the definition it reaches, or
         * for that definition's module (pxc_ts_barrel_value). The answer was
         * computed once for the pass (cbm_pxc_ts_barrels_resolve). The
         * calls_reach maps (Python, Kotlin) never take this step; a JS/TS map
         * is never calls_reach (cbm_pxc_build_calls_import_map). */
        const cbm_gbuf_node_t *value_node = target;
        if (binds && pxc_is_js_family(lang)) {
            const cbm_gbuf_node_t *through = pxc_ts_barrel_value(gbuf, result, local, target);
            if (through) {
                value_node = through;
            }
        }
        char *value = binds ? pxc_import_value_qn(gbuf, lang, result, local, value_node,
                                                  calls_reach, include_type_only)
                            : NULL;
        const char *space = namespaces && value ? cbm_ht_get(ns_locals, local) : NULL;
        if (space) {
            cbm_ht_set(namespaces, space, (void *)target);
        }
        pxc_import_map_push_owned(keys, vals, &count, local, value);
    }
    pxc_import_map_add_members(gbuf, result, namespaces, keys, vals, &count, capacity);
    cbm_ht_free(ns_locals);
    cbm_ht_free(namespaces);

    /* IMPORTS edges are best-effort graph relationships. The cross-LSP still
     * has the authoritative extraction metadata in both sequential and
     * parallel caches, so a missing edge must not erase an otherwise exact
     * Python import. Add only locals not already represented by an edge. The
     * answer is the same for every import of a local: it is asked once. */
    CBMHashTable *asked = metadata_count > 0 ? cbm_ht_create(0) : NULL;
    for (int i = 0; i < metadata_count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        if (!imp->local_name || !imp->local_name[0] || !imp->module_path ||
            (!include_type_only && !cbm_import_binds_runtime_name(imp)) ||
            cbm_ht_has(asked, imp->local_name) ||
            pxc_import_map_has_local(keys, count, imp->local_name)) {
            continue;
        }
        cbm_ht_set(asked, imp->local_name, asked);
        bool ambiguous = false;
        const char *path = pxc_unique_import_path(result, imp->local_name, &ambiguous);
        /* the engine's map: several `import a.x` bind the package a */
        bool one_root = ambiguous && include_type_only && lang == CBM_LANG_PYTHON &&
                        pxc_python_one_root(result, imp->local_name);
        if (!path && !one_root)
            continue;
        char *value = NULL;
        if (one_root) {
            value = pxc_python_root_qn(gbuf, packages, project_name, rel_path, imp->local_name);
        } else if (lang == CBM_LANG_KOTLIN) {
            value = pxc_kotlin_import_from_metadata(result, imp->local_name);
        } else if (calls_reach) {
            const cbm_gbuf_node_t *node =
                pxc_python_import_reach_node(gbuf, project_name, imp->local_name, path);
            value = pxc_import_value_qn(gbuf, lang, result, imp->local_name, node, true, false);
        } else {
            value = pxc_python_import_from_metadata(gbuf, packages, project_name, rel_path,
                                                    imp->local_name, path);
        }
        if (!value)
            continue;
        pxc_import_map_push_owned(keys, vals, &count, strdup(imp->local_name), value);
    }
    cbm_ht_free(asked);
    *out_keys = keys;
    *out_vals = vals;
    *out_count = count;
    return 0;
}

void cbm_pxc_free_import_map(const char **keys, const char **vals, int count) {
    if (keys) {
        for (int i = 0; i < count; i++)
            free((void *)keys[i]);
        free((void *)keys);
    }
    if (vals) {
        for (int i = 0; i < count; i++)
            free((void *)vals[i]);
        free((void *)vals);
    }
}

/* Detect TS dialect flags from a relative path. */
void cbm_pxc_ts_modes(CBMLanguage lang, const char *rel_path, bool *out_js, bool *out_jsx,
                      bool *out_dts) {
    *out_js = (lang == CBM_LANG_JAVASCRIPT);
    *out_jsx = (lang == CBM_LANG_TSX);
    *out_dts = false;
    if (!rel_path)
        return;
    size_t rl = strlen(rel_path);
    if (lang == CBM_LANG_JAVASCRIPT && rl >= 4 && strcmp(rel_path + rl - 4, ".jsx") == 0) {
        *out_jsx = true;
    }
    if (lang == CBM_LANG_TYPESCRIPT && rl >= 5 && strcmp(rel_path + rl - 5, ".d.ts") == 0) {
        *out_dts = true;
    }
}

/* Per-thread arenas for the per-file scratch below (the walk's overlay and the
 * append dedup keys), kept rewound between files on a resolve worker that has
 * promised to drop them at its end (cbm_pxc_thread_scratch_begin/_end).
 * Opened fresh per file they were 18 k 64 KB-default arenas on the Go corpus,
 * 1.6 GB allocated and 60 % never written (waste sanitizer, 2026-09-17). An
 * arena one big file grew past PXC_KEEP_BYTES is dropped, not held; a nested
 * take finds the slot empty and opens its own. Everywhere else (the sequential
 * pass) take/give are exactly init/destroy. */
enum { PXC_SCRATCH_DISPATCH = 0, PXC_SCRATCH_KEYS = 1, PXC_SCRATCH_COUNT = 2 };
enum { PXC_KEEP_BYTES = 4 * 1024 * 1024 };
static CBM_TLS bool tl_pxc_keep;
/* The parked arenas live on the HEAP behind one thread-local pointer. Inline in
 * thread-local storage they were ~8 KB of static TLS charged to every thread in
 * the image, and static TLS comes out of each thread's own stack allocation, so
 * past a certain size a small-stack thread cannot be created at all — which is
 * precisely how this branch broke the 64 KB parent-death watchdog and, with it,
 * indexing on x86-64 Linux (PR #2233). The holder is allocated once per
 * keeping thread, so parking still costs no allocation per file. */
typedef struct {
    CBMArena arena[PXC_SCRATCH_COUNT];
    bool live[PXC_SCRATCH_COUNT];
} pxc_scratch_t;
static CBM_TLS pxc_scratch_t *tl_pxc;

static void pxc_scratch_take(int slot, CBMArena *into) {
    if (tl_pxc && tl_pxc->live[slot]) {
        *into = tl_pxc->arena[slot];
        tl_pxc->live[slot] = false;
        cbm_arena_rewind(into);
        return;
    }
    cbm_arena_init(into);
}

static void pxc_scratch_give(int slot, CBMArena *from) {
    if (tl_pxc_keep && from->nblocks > 0 && cbm_arena_capacity(from) <= (size_t)PXC_KEEP_BYTES) {
        if (!tl_pxc) {
            tl_pxc = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(pxc_scratch_t));
        }
        if (tl_pxc && !tl_pxc->live[slot]) {
            tl_pxc->arena[slot] = *from;
            tl_pxc->live[slot] = true;
            memset(from, 0, sizeof(*from));
            return;
        }
    }
    cbm_arena_destroy(from);
}

void cbm_pxc_thread_scratch_begin(void) {
    tl_pxc_keep = true;
}

void cbm_pxc_thread_scratch_end(void) {
    if (tl_pxc) {
        for (int slot = 0; slot < PXC_SCRATCH_COUNT; slot++) {
            if (tl_pxc->live[slot]) {
                cbm_arena_destroy(&tl_pxc->arena[slot]);
                tl_pxc->live[slot] = false;
            }
        }
        cbm_free(CBM_MEM_CLASS_OTHER, tl_pxc);
        tl_pxc = NULL;
    }
    tl_pxc_keep = false;
}

/* Append cross-file results from `src_out` (allocated in a scratch arena
 * about to be destroyed) into `dst_calls` (lives in cache_entry->arena),
 * copying every string field into dst_arena. A manifest-qualified Rust
 * cross-crate result supersedes any earlier result for the exact same source
 * occurrence: the Cargo member path is stronger evidence than a same-named
 * local fallback. Skips entries whose
 * (kind, caller_qn, callee_qn, source span) is already present — avoids
 * inflating the array with cross-file duplicates without conflating distinct
 * same-named occurrences. For an exact duplicate, retain the higher-confidence
 * record.
 *
 * Dedup uses a hash table keyed on
 * "kind\x1fcaller\x1fcallee\x1fstart:end\x1forigin", giving O(1)
 * membership.
 * The previous linear strcmp scan made each append O(n), so a file that
 * resolved very many cross-calls turned the whole append into O(n^2) and could
 * peg a core for minutes (observed: an index hung in pxc_append_results/strcmp).
 * The key strings live in a scratch arena that is destroyed after the table. */
/* Replace the records of `src`'s exact parser occurrence with `src`. The
 * occurrence keeps ONE record: every earlier record there is superseded by
 * the same evidence, and rewriting each of them would leave identical copies
 * that the dedup table in pxc_append_results only indexes, never collapses. */
static void pxc_supersede_occurrence(CBMArena *dst_arena, CBMResolvedCallArray *dst_calls,
                                     const CBMResolvedCall *src) {
    bool replaced = false;
    int kept = 0;
    for (int i = 0; i < dst_calls->count; i++) {
        const CBMResolvedCall *cur = &dst_calls->items[i];
        bool same_site = cur->caller_qn && cur->kind == src->kind &&
                         cur->site_start_byte == src->site_start_byte &&
                         cur->site_end_byte == src->site_end_byte &&
                         cur->source_origin == src->source_origin &&
                         strcmp(cur->caller_qn, src->caller_qn) == 0;
        if (same_site && replaced) {
            continue; /* dropped: the occurrence already holds the evidence */
        }
        if (kept != i) {
            dst_calls->items[kept] = *cur;
        }
        CBMResolvedCall *dst = &dst_calls->items[kept++];
        if (!same_site) {
            continue;
        }
        replaced = true;
        dst->caller_qn = cbm_arena_strdup(dst_arena, src->caller_qn);
        dst->callee_qn = cbm_arena_strdup(dst_arena, src->callee_qn);
        dst->strategy = cbm_arena_strdup(dst_arena, src->strategy);
        dst->confidence = src->confidence;
        dst->reason = src->reason ? cbm_arena_strdup(dst_arena, src->reason) : NULL;
        dst->kind = src->kind;
        dst->site_start_byte = src->site_start_byte;
        dst->site_end_byte = src->site_end_byte;
        dst->source_origin = src->source_origin;
    }
    dst_calls->count = kept;
}

/* The Kotlin universal-member placeholder: `x.hashCode()` / `toString()` /
 * `equals()` on a receiver the resolver could not type is emitted on kotlin.Any
 * (strategy lsp_kt_any, reduced confidence) -- the "no narrower receiver known"
 * answer. */
static bool pxc_is_kt_any_placeholder(const CBMResolvedCall *rc) {
    return rc->strategy && strcmp(rc->strategy, "lsp_kt_any") == 0;
}

static bool pxc_is_not_kt_any(const CBMResolvedCall *rc) {
    return !pxc_is_kt_any_placeholder(rc);
}

/* A row the project's Rust `use` items decided (rust_scope.h). */
static bool pxc_is_reexport(const CBMResolvedCall *rc) {
    return rc->strategy && (strcmp(rc->strategy, "lsp_reexport") == 0 ||
                            strcmp(rc->strategy, "lsp_use_refused") == 0);
}

/* A call on a library's declaration (py_env.h): the per-file pass, which knows no
 * library, had a guess at most. */
static bool pxc_is_library(const CBMResolvedCall *rc) {
    return rc->external;
}

static bool pxc_is_any_row(const CBMResolvedCall *rc) {
    return rc != NULL;
}

/* A Python request on a class taken for an HTTP library's (py_lsp.c). */
static bool pxc_is_py_external(const CBMResolvedCall *rc) {
    return rc->strategy && strcmp(rc->strategy, "py_external_receiver") == 0;
}

static char *pxc_occurrence_key(CBMArena *keys, const CBMResolvedCall *rc) {
    return cbm_arena_sprintf(keys, "%u\x1f%s\x1f%u:%u\x1f%u", (unsigned)rc->kind, rc->caller_qn,
                             rc->site_start_byte, rc->site_end_byte, (unsigned)rc->source_origin);
}

/* #1555: the per-file pass sees only the file's own declarations, so a receiver
 * typed by another file (`val type: ProtoType`) is unknown there and
 * `type.hashCode()` gets the kotlin.Any placeholder. The cross pass types the
 * receiver and answers with the declared override (`ProtoType.hashCode`), or
 * with kotlin.Any again when no class on the receiver's chain declares one. Two
 * distinct targets at one occurrence are a tombstone in the call join
 * (pass_parallel.c LSP_IDX_AMBIGUOUS), so the occurrence fell to the name-based
 * registry guess (wire: `type.hashCode` -> AllTypes.hashCode). A placeholder is
 * therefore dropped when a cross row resolves the same occurrence; the cross row
 * is then the only evidence.
 *
 * #3497: the per-file pass does not see the other files' `use` items either, and
 * takes the file's own function of that name for a call through a re-export. A
 * cross row those items decided replaces whatever the per-file pass answered at
 * its occurrence.
 *
 * In the project of an HTTP library (httpx, requests) the per-file pass takes
 * `httpx.Client()` for the installed library's, as it does not see the package.
 * The cross pass sees it and answers `client.get(url)` with the project's method;
 * that row, or the external one again, is then the only evidence.
 *
 * Drops the rows of `dst_calls` that `stale` accepts at an occurrence where
 * `src_out` has a row that `evidence` accepts. One hash pass per side keeps this
 * linear. */
static void pxc_drop_superseded(CBMArena *keys, CBMResolvedCallArray *dst_calls,
                                const CBMResolvedCallArray *src_out,
                                bool (*stale)(const CBMResolvedCall *),
                                bool (*evidence)(const CBMResolvedCall *)) {
    bool has_stale = false;
    for (int i = 0; i < dst_calls->count && !has_stale; i++) {
        has_stale = stale(&dst_calls->items[i]);
    }
    bool has_evidence = false;
    for (int j = 0; j < src_out->count && !has_evidence; j++) {
        has_evidence = evidence(&src_out->items[j]);
    }
    if (!has_stale || !has_evidence) {
        return;
    }
    CBMHashTable *resolved = cbm_ht_create((uint32_t)src_out->count + 1);
    for (int j = 0; j < src_out->count; j++) {
        const CBMResolvedCall *src = &src_out->items[j];
        if (!src->caller_qn || !src->callee_qn || !evidence(src) ||
            src->site_end_byte <= src->site_start_byte) {
            continue;
        }
        char *k = pxc_occurrence_key(keys, src);
        if (k) {
            cbm_ht_set(resolved, k, (void *)(uintptr_t)1);
        }
    }
    int kept = 0;
    for (int i = 0; i < dst_calls->count; i++) {
        const CBMResolvedCall *cur = &dst_calls->items[i];
        if (stale(cur) && cur->caller_qn) {
            char *k = pxc_occurrence_key(keys, cur);
            if (k && cbm_ht_get(resolved, k)) {
                continue;
            }
        }
        if (kept != i) {
            dst_calls->items[kept] = *cur;
        }
        kept++;
    }
    dst_calls->count = kept;
    cbm_ht_free(resolved);
}

static void pxc_append_results(CBMArena *dst_arena, CBMResolvedCallArray *dst_calls,
                               const CBMResolvedCallArray *src_out) {
    if (!dst_calls || !src_out)
        return;

    CBMArena keys;
    pxc_scratch_take(PXC_SCRATCH_KEYS, &keys);
    CBMHashTable *seen = cbm_ht_create((uint32_t)(dst_calls->count + src_out->count + 1));

    /* Per-file Rust resolution may already have confidently matched the tail
     * of `member::call()` to a same-named local function. Once the cross pass
     * proves that `member` is a declared Cargo workspace member, replace only
     * records for that exact parser occurrence before constructing the dedup
     * table. This preserves distinct same-named calls at other spans while
     * preventing the stale local result from out-ranking manifest evidence.
     * PHP external-receiver evidence likewise supersedes a speculative local
     * row at that exact occurrence after complete typed import classification.
     * A gRPC client's module is spelled as the import in the per-file row and
     * by its place in the project here: two rows for one client. */
    for (int j = 0; j < src_out->count; j++) {
        const CBMResolvedCall *src = &src_out->items[j];
        if (!src->strategy ||
            (strcmp(src->strategy, "lsp_cross_crate") != 0 &&
             strcmp(src->strategy, "php_external_receiver") != 0 &&
             strcmp(src->strategy, CBM_LSP_GRPC_STUB) != 0) ||
            !src->caller_qn || !src->callee_qn || src->site_end_byte <= src->site_start_byte) {
            continue;
        }
        pxc_supersede_occurrence(dst_arena, dst_calls, src);
    }
    pxc_drop_superseded(&keys, dst_calls, src_out, pxc_is_kt_any_placeholder, pxc_is_not_kt_any);
    pxc_drop_superseded(&keys, dst_calls, src_out, pxc_is_any_row, pxc_is_reexport);
    pxc_drop_superseded(&keys, dst_calls, src_out, pxc_is_py_external, pxc_is_any_row);
    pxc_drop_superseded(&keys, dst_calls, src_out, pxc_is_any_row, pxc_is_library);

    for (int i = 0; i < dst_calls->count; i++) {
        const CBMResolvedCall *rc = &dst_calls->items[i];
        if (rc->caller_qn && rc->callee_qn) {
            char *k = cbm_arena_sprintf(&keys, "%u\x1f%s\x1f%s\x1f%u:%u\x1f%u", (unsigned)rc->kind,
                                        rc->caller_qn, rc->callee_qn, rc->site_start_byte,
                                        rc->site_end_byte, (unsigned)rc->source_origin);
            if (k) {
                void *prior = cbm_ht_get(seen, k);
                if (!prior ||
                    rc->confidence > dst_calls->items[(int)(uintptr_t)prior - 1].confidence) {
                    const char *stored = cbm_ht_get_key(seen, k);
                    cbm_ht_set(seen, stored ? stored : k, (void *)(uintptr_t)(i + 1));
                }
            }
        }
    }

    for (int j = 0; j < src_out->count; j++) {
        const CBMResolvedCall *src = &src_out->items[j];
        if (!src->caller_qn || !src->callee_qn)
            continue;
        char *k = cbm_arena_sprintf(&keys, "%u\x1f%s\x1f%s\x1f%u:%u\x1f%u", (unsigned)src->kind,
                                    src->caller_qn, src->callee_qn, src->site_start_byte,
                                    src->site_end_byte, (unsigned)src->source_origin);
        void *prior = k ? cbm_ht_get(seen, k) : NULL;
        if (prior) {
            CBMResolvedCall *dst = &dst_calls->items[(int)(uintptr_t)prior - 1];
            if (src->confidence > dst->confidence) {
                dst->caller_qn = cbm_arena_strdup(dst_arena, src->caller_qn);
                dst->callee_qn = cbm_arena_strdup(dst_arena, src->callee_qn);
                dst->strategy = src->strategy ? cbm_arena_strdup(dst_arena, src->strategy) : NULL;
                dst->confidence = src->confidence;
                dst->reason = src->reason ? cbm_arena_strdup(dst_arena, src->reason) : NULL;
                dst->kind = src->kind;
                dst->site_start_byte = src->site_start_byte;
                dst->site_end_byte = src->site_end_byte;
                dst->source_origin = src->source_origin;
                dst->pointer_receiver = src->pointer_receiver;
                dst->external = src->external;
            }
            continue;
        }
        CBMResolvedCall dst = {0};
        dst.caller_qn = cbm_arena_strdup(dst_arena, src->caller_qn);
        dst.callee_qn = cbm_arena_strdup(dst_arena, src->callee_qn);
        dst.strategy = src->strategy ? cbm_arena_strdup(dst_arena, src->strategy) : NULL;
        dst.confidence = src->confidence;
        dst.reason = src->reason ? cbm_arena_strdup(dst_arena, src->reason) : NULL;
        dst.kind = src->kind;
        dst.site_start_byte = src->site_start_byte;
        dst.site_end_byte = src->site_end_byte;
        dst.source_origin = src->source_origin;
        dst.pointer_receiver = src->pointer_receiver;
        dst.external = src->external;
        cbm_resolvedcall_push(dst_calls, dst_arena, dst);
        if (k) {
            cbm_ht_set(seen, k, (void *)(uintptr_t)dst_calls->count);
        }
    }

    cbm_ht_free(seen);
    pxc_scratch_give(PXC_SCRATCH_KEYS, &keys);
}

/* Merge exact synthetic call carriers produced by a cross-LSP resolver. The
 * source may live in the per-file result arena or in cbm_pxc_run_one's scratch
 * arena, so every pointer-bearing field is copied explicitly. Invalid/legacy
 * zero-span carriers are rejected: a requires-LSP carrier is safe only when it
 * can join the semantic record for the same source occurrence. */
static void pxc_append_synthetic_calls(CBMArena *dst_arena, CBMCallArray *dst_calls,
                                       const CBMCallArray *src_calls) {
    if (!dst_arena || !dst_calls || !src_calls || src_calls->count <= 0)
        return;

    CBMArena keys;
    pxc_scratch_take(PXC_SCRATCH_KEYS, &keys);
    CBMHashTable *seen = cbm_ht_create((uint32_t)(dst_calls->count + src_calls->count + 1));

    for (int i = 0; i < dst_calls->count; i++) {
        const CBMCall *call = &dst_calls->items[i];
        if (!call->callee_name || !call->enclosing_func_qn ||
            call->site_end_byte <= call->site_start_byte) {
            continue;
        }
        char *key = cbm_arena_sprintf(
            &keys, "%s\x1f%s\x1f%u:%u\x1f%u\x1f%d:%d", call->enclosing_func_qn, call->callee_name,
            call->site_start_byte, call->site_end_byte, (unsigned)call->source_origin,
            call->requires_lsp_resolution ? 1 : 0, call->is_method ? 1 : 0);
        if (key && !cbm_ht_get(seen, key))
            cbm_ht_set(seen, key, (void *)(uintptr_t)(i + 1));
    }

    for (int i = 0; i < src_calls->count; i++) {
        const CBMCall *src = &src_calls->items[i];
        if (!src->requires_lsp_resolution || !src->callee_name || !src->enclosing_func_qn ||
            src->site_end_byte <= src->site_start_byte) {
            continue;
        }
        char *key = cbm_arena_sprintf(
            &keys, "%s\x1f%s\x1f%u:%u\x1f%u\x1f%d:%d", src->enclosing_func_qn, src->callee_name,
            src->site_start_byte, src->site_end_byte, (unsigned)src->source_origin,
            src->requires_lsp_resolution ? 1 : 0, src->is_method ? 1 : 0);
        if (key && cbm_ht_get(seen, key))
            continue;

        CBMCall dst = *src;
        dst.callee_name = cbm_arena_strdup(dst_arena, src->callee_name);
        dst.enclosing_func_qn = cbm_arena_strdup(dst_arena, src->enclosing_func_qn);
        dst.first_string_arg =
            src->first_string_arg ? cbm_arena_strdup(dst_arena, src->first_string_arg) : NULL;
        dst.http_method = src->http_method ? cbm_arena_strdup(dst_arena, src->http_method) : NULL;
        dst.second_arg_name =
            src->second_arg_name ? cbm_arena_strdup(dst_arena, src->second_arg_name) : NULL;
        dst.args = NULL;
        if (src->args && src->arg_count > 0) {
            dst.args = cbm_arena_calloc(dst_arena, (size_t)src->arg_count * sizeof(CBMCallArg));
            if (!dst.args) {
                dst.arg_count = 0;
            }
        }
        for (int ai = 0; dst.args && ai < src->arg_count; ai++) {
            dst.args[ai].index = src->args[ai].index;
            dst.args[ai].expr =
                src->args[ai].expr ? cbm_arena_strdup(dst_arena, src->args[ai].expr) : NULL;
            dst.args[ai].value =
                src->args[ai].value ? cbm_arena_strdup(dst_arena, src->args[ai].value) : NULL;
            dst.args[ai].keyword =
                src->args[ai].keyword ? cbm_arena_strdup(dst_arena, src->args[ai].keyword) : NULL;
        }
        cbm_calls_push(dst_calls, dst_arena, dst);
        if (key)
            cbm_ht_set(seen, key, (void *)(uintptr_t)dst_calls->count);
    }

    cbm_ht_free(seen);
    pxc_scratch_give(PXC_SCRATCH_KEYS, &keys);
}

/* ── Rust workspace manifest (Cargo.toml) for cross-CRATE resolution ──
 *
 * cbm_pxc_run_one's signature is shared with the parallel pass
 * (pass_parallel.c) and cannot grow a manifest parameter without touching
 * that file. We therefore pass the parsed workspace manifest to the Rust
 * cross-file resolver through a file-static borrowed pointer that the
 * sequential driver (cbm_pipeline_pass_lsp_cross, below) sets up once per
 * pass run from the project's root Cargo.toml. The manifest's strings are
 * owned by `g_pxc_rust_manifest_arena`; the pointer is borrowed (NULL when
 * the project has no Cargo.toml — single-crate / non-workspace projects,
 * where in-file resolution needs no workspace metadata). */
static _Thread_local const CBMCargoManifest *g_pxc_rust_manifest = NULL;

void cbm_pxc_set_rust_manifest(const CBMCargoManifest *m) {
    g_pxc_rust_manifest = m;
}

const struct CBMCargoManifest *cbm_pxc_get_rust_manifest(void) {
    return g_pxc_rust_manifest;
}

/* Convert a CBMLSPDef array (the pipeline's lingua franca, go_lsp.h:73)
 * into a CBMRustLSPDef array (rust_lsp.h) inside `arena`. The two structs
 * have similar fields but different layouts; CBMLSPDef adds
 * language/namespace metadata, so a memcpy is unsafe — copy field-by-field.
 * Only Rust defs are kept: the def set is mixed-language, and a Perl or C
 * function must never become a Rust call target (the Go registrar filters
 * the same way). *out_count gets the number kept. */
static CBMRustLSPDef *pxc_lspdefs_to_rust(CBMArena *arena, const CBMLSPDef *defs, int def_count,
                                          int *out_count) {
    *out_count = 0;
    if (!defs || def_count <= 0)
        return NULL;
    CBMRustLSPDef *out =
        (CBMRustLSPDef *)cbm_arena_alloc(arena, (size_t)def_count * sizeof(CBMRustLSPDef));
    if (!out)
        return NULL;
    int n = 0;
    for (int i = 0; i < def_count; i++) {
        if (defs[i].lang != CBM_LANG_RUST) {
            continue;
        }
        out[n].qualified_name = defs[i].qualified_name;
        out[n].short_name = defs[i].short_name;
        out[n].label = defs[i].label;
        out[n].receiver_type = defs[i].receiver_type;
        out[n].def_module_qn = defs[i].def_module_qn;
        out[n].return_types = defs[i].return_types;
        out[n].embedded_types = defs[i].embedded_types;
        out[n].field_defs = defs[i].field_defs;
        out[n].method_names_str = defs[i].method_names_str;
        out[n].signature_param_types = defs[i].signature_param_types;
        out[n].signature_param_count = defs[i].signature_param_count;
        out[n].type_params = defs[i].type_params;
        out[n].trait_qn = defs[i].trait_qn;
        out[n].is_interface = defs[i].is_interface;
        out[n].is_rust_impl_relation = defs[i].is_rust_impl_relation;
        out[n].is_abstract = defs[i].is_abstract;
        n++;
    }
    *out_count = n;
    return out;
}

/* ── The engine table ──────────────────────────────────────────────────
 *
 * One row per type-aware engine. Everything this pass decides per language is
 * a field of that row: the languages it serves, the shared registry it builds
 * once over all defs, its walk of one file against a registry, its walk of
 * one file over a def list (the per-file registry build), whether it reads
 * declared-type identities (type_scope.h), and the flags that keep an
 * engine's present special case. An engine plugs in by adding its row (and
 * its own *_lsp.c); nothing below switches on a language.
 *
 * Each walk runs inside a scratch arena that dies when the file is done. The
 * LSP would otherwise allocate a fresh type registry + stdlib + all project
 * defs into the supplied arena, and that adds up to O(N x project_size)
 * memory if we used cache[i]->arena directly across N files
 * (test_incremental.c saw 3.5 GB peak on a 1100-file repo before this fix).
 * Only the resolved calls and synthetic carriers a walk produces are copied
 * into the file's own arena and merged into its result. */

/* One file's inputs to an engine walk. */
typedef struct {
    CBMLanguage lang;
    CBMFileResult *result;
    const char *source;
    int source_len;
    const char *rel_path; /* NULL on the cbm_pxc_run_one route */
    const char *module_qn;
    const char **imp_keys;
    const char **imp_vals;
    int imp_count;
    const CBMPHPImportBindings *php_bindings;
    /* The dispatch's def universe, for a walk that selects its own defs. */
    const CBMModuleDefIndex *module_def_index;
    CBMLSPDef *all_defs;
    int all_def_count;
    /* The pipeline context (CBMCrossLspRegistries.ctx; NULL on the
     * cbm_pxc_run_one route): a walk reads the calling file's own identities
     * through cbm_pxc_file_scope(f->ctx, ...). */
    const cbm_pipeline_ctx_t *ctx;
    const cbm_pxc_packages_t *packages; /* CBMCrossLspRegistries.packages */
    /* Kotlin: the names the file writes fully qualified
     * (cbm_kotlin_qualified_names), visible to it as imports are; they bind
     * no name. */
    const char **qualified;
    int qualified_count;
    /* Kotlin: the tree the walk reads (the cached one, or the one the
     * dispatch parsed once to read the qualified names). */
    TSTree *tree;
} pxc_file_t;

/* One walk: where it resolves (`reg`, the per-file overlay chained to the
 * shared registry or the lazily built shared registry itself, and `shared`;
 * or the def list `defs` of a per-file registry build) and where it writes
 * (the scratch arena, the resolved calls and the synthetic call carriers,
 * all copied into the result afterwards). */
typedef struct {
    CBMTypeRegistry *reg;
    CBMTypeRegistry *shared;
    CBMLSPDef *defs;
    int def_count;
    CBMArena *scratch;
    CBMResolvedCallArray *out;
    CBMCallArray *synthetic;
} pxc_walk_t;

/* A walk returns false when its proof failed (configured test-definition
 * owners): the file then gets nothing from it, and no fallback. */
typedef bool (*pxc_walk_fn)(const pxc_file_t *f, pxc_walk_t *w);

enum { PXC_ENGINE_LANGS = 3 };

/* Where a file's fields come from. */
typedef enum {
    PXC_FIELDS_NONE = 0,
    /* "Field" definitions (parent_class = the owner QN, name, return_type =
     * the raw type text). extract_defs.c emits one flat CBMDefinition per
     * struct field; pxc_build_lsp_def drops them (pxc_map_label excludes
     * "Field"), so without the fold every struct registers with zero fields:
     * Go field-chain calls (h.svc.Handle) can never resolve, and a C member
     * access on a struct from another file (every header) has no owner to
     * bind. Fields are always declared in the same file as their struct. */
    PXC_FIELDS_DEFS,
    /* The file's annotated instance fields (CBMFileResult.field_types,
     * #1277), each annotation reduced to the one type it names
     * (pxc_py_annotation_type_name) and resolved through the same registry,
     * import map, weak-strategy and type-like vetoes as the file's base
     * classes (pxc_resolve_base_qn): a field whose type is not a
     * confidently-known project type is left out rather than guessed. Needs
     * the pipeline registry (none on the surface-probe path). */
    PXC_FIELDS_ANNOTATIONS,
} pxc_field_source_t;

struct pxc_engine {
    const char *name; /* the registry-build log name */
    CBMLanguage langs[PXC_ENGINE_LANGS];
    int lang_count;
    /* The shared registry over all defs: built once per run, finalized and
     * sealed before any walk reads it (NULL: the engine has none). */
    CBMTypeRegistry *(*build_registry)(CBMArena *arena, CBMLSPDef *defs, int def_count);
    /* build_registry is not built with the others: the parallel driver builds
     * it on the first file that needs it (rust_shared_get), and a walk then
     * reads it directly, with no per-file overlay. */
    bool registry_lazy;
    pxc_walk_fn run_with_registry; /* NULL: no walk against a registry */
    pxc_walk_fn run_one;           /* NULL: no per-file walk */
    /* The per-file def list is the whole project's, never the module filter's:
     * a `crate_a::foo` path names a module in neither own module nor imports
     * (the filter starved cross-crate resolution, #56). */
    bool unfiltered_defs;
    /* The engine reads declared-type identities (type_scope.h): the collector
     * attaches them to the language's defs and the per-file selection follows
     * them. The language has a cbm_type_scope_lang row. */
    bool wants_identities;
    /* The step's import map is built from the file's own import rows over the
     * run's package table (pxc_scope_imports_from_rows), not from IMPORTS
     * edges: for languages whose import names a package member, a package
     * spanning several directories, and whose edges name a file of the
     * package. With scope_own_package, the other modules of the file's own
     * package are open imports as well. */
    bool scope_imports_from_rows;
    bool scope_own_package;
    /* The fold of a file's fields into their owner type's field_defs
     * ("name:type|..."), the text the registrars read (pxc_fold_fields). */
    pxc_field_source_t field_source;
    const char *field_owner_label;     /* the owners' label */
    const char *field_owner_label_alt; /* a second owners' label, or NULL */
    /* PXC_FIELDS_ANNOTATIONS: the one type an annotation names (NULL: Python's) */
    const char *(*field_type_name)(CBMArena *arena, const char *text);
    /* Only the last owner definition of a QN takes the fields (Python: a
     * class defined twice in one file); else every one of that QN does. */
    bool field_owner_last;
    /* The row's languages whose files fold (0: every one of them). */
    CBMLanguage field_langs[PXC_ENGINE_LANGS];
    int field_lang_count;
};

/* ── Go ── */

static bool pxc_go_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    /* Tier 3 (metadata-driven): pure lookup over the Tier-1 lsp_unresolved
     * entries -- no parse, no AST walk -- then the AST walk against the
     * overlay (chained to the sealed base). */
    cbm_go_fast_resolve_qualified_calls(f->result, w->shared, f->imp_keys, f->imp_vals,
                                        f->imp_count);
    cbm_run_go_lsp_cross_with_registry(w->scratch, f->source, f->source_len, f->module_qn,
                                       f->rel_path, w->reg, f->imp_keys, f->imp_vals, f->imp_count,
                                       f->result->cached_tree, w->out);
    return true;
}

static bool pxc_go_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    cbm_run_go_lsp_cross(w->scratch, f->source, f->source_len, f->module_qn, f->rel_path, w->defs,
                         w->def_count, f->imp_keys, f->imp_vals, f->imp_count,
                         f->result->cached_tree, w->out);
    return true;
}

/* ── Python ── */

/* `import numpy as np`, `from lib import make as m`: the import map has no entry
 * for another name of what the graph does not hold; of what was read from the
 * project's environment (py_env.h) the registry knows it. Sets *keys and *vals to
 * the file's map with these names added and returns its count. */
static int pxc_py_library_aliases(const pxc_file_t *f, pxc_walk_t *w, const char ***keys,
                                  const char ***vals) {
    const CBMImportArray *imports = &f->result->imports;
    const char *project = f->ctx ? f->ctx->project_name : NULL;
    int count = f->imp_count;
    for (int i = 0; project && i < imports->count; i++) {
        const char *local = imports->items[i].local_name;
        const char *path = imports->items[i].module_path;
        if (!local || !path || path[0] == '.' || strcmp(pxc_import_leaf(path), local) == 0 ||
            pxc_import_map_has_local(*keys, count, local) ||
            !pxc_unique_import_path(f->result, local, NULL)) {
            continue;
        }
        /* asked as of a member: the module itself counts too */
        const char *member = cbm_arena_sprintf(w->scratch, "%s.%s._", project, path);
        if (!member || !cbm_registry_is_external(w->reg, member)) {
            continue;
        }
        if (*keys == f->imp_keys) {
            size_t size = (size_t)(f->imp_count + imports->count) * sizeof(char *);
            const char **more_keys = cbm_arena_alloc(w->scratch, size);
            const char **more_vals = cbm_arena_alloc(w->scratch, size);
            if (!more_keys || !more_vals) {
                return count;
            }
            for (int k = 0; k < count; k++) {
                more_keys[k] = f->imp_keys[k];
                more_vals[k] = f->imp_vals[k];
            }
            *keys = more_keys;
            *vals = more_vals;
        }
        (*keys)[count] = local;
        (*vals)[count++] = cbm_arena_strndup(w->scratch, member, strlen(member) - 2);
    }
    return count;
}

/* f->rel_path decides the prefix the file's definitions carry (an index stem
 * left out, x.index kept); the cbm_pxc_run_one route has none, and the
 * module QN decides there. */
static bool pxc_py_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    const char **keys = f->imp_keys;
    const char **vals = f->imp_vals;
    int count = pxc_py_library_aliases(f, w, &keys, &vals);
    CBMLSPStatus status = cbm_run_py_lsp_cross_with_registry_status(
        w->scratch, f->source, f->source_len, f->module_qn, f->rel_path, w->reg, keys, vals, count,
        f->result->cached_tree, w->out, w->synthetic);
    if (status != CBM_LSP_COMPLETE)
        cbm_py_lsp_record_failure(f->result, status);
    return true;
}

static bool pxc_py_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    CBMLSPStatus status = cbm_run_py_lsp_cross_status(
        w->scratch, f->source, f->source_len, f->module_qn, f->rel_path, w->defs, w->def_count,
        f->imp_keys, f->imp_vals, f->imp_count, f->result->cached_tree, w->out, w->synthetic);
    if (status != CBM_LSP_COMPLETE)
        cbm_py_lsp_record_failure(f->result, status);
    return true;
}

/* ── C, C++, CUDA ── */

static bool pxc_c_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    bool cpp_mode = (f->lang != CBM_LANG_C);
    if (f->result->has_test_definition_owners) {
        if (!cbm_run_c_lsp_cross_with_registry_with_test_owners(
                w->scratch, f->source, f->source_len, f->module_qn, cpp_mode, w->reg, f->imp_keys,
                f->imp_vals, f->imp_count, f->result->cached_tree, w->out, CBM_SOURCE_ORIGIN_RAW,
                f->result, f->result->cpp_test_macro_names)) {
            cbm_pipeline_test_owner_error(f->result);
            return false; /* no append and no fallback on an invalid proof */
        }
        return true;
    }
    CBMLSPStatus status = cbm_run_c_lsp_cross_with_registry_status(
        w->scratch, f->source, f->source_len, f->module_qn, cpp_mode, w->reg, f->imp_keys,
        f->imp_vals, f->imp_count, f->result->cached_tree, w->out, f->result->cpp_test_macro_names,
        &f->result->scope_moves);
    if (status != CBM_LSP_COMPLETE)
        cbm_c_lsp_record_failure(f->result, status);
    return true;
}

static bool pxc_c_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    bool cpp_mode = (f->lang != CBM_LANG_C);
    /* C/C++ cross LSP takes include_paths/include_ns_qns instead of
     * imports — the existing pipeline doesn't carry C-style include
     * resolution as a separate map, so pass NULL/0 and let the LSP
     * fall back to its own #include scan. */
    if (f->result->has_test_definition_owners) {
        if (!cbm_run_c_lsp_cross_with_test_owners(
                w->scratch, f->source, f->source_len, f->module_qn, cpp_mode, w->defs, w->def_count,
                NULL, NULL, 0, f->result->cached_tree, w->out, CBM_SOURCE_ORIGIN_RAW, f->result,
                f->result->cpp_test_macro_names)) {
            cbm_pipeline_test_owner_error(f->result);
            return false; /* out may be partial: never append it */
        }
        return true;
    }
    CBMLSPStatus status = cbm_run_c_lsp_cross_status(
        w->scratch, f->source, f->source_len, f->module_qn, cpp_mode, w->defs, w->def_count, NULL,
        NULL, 0, f->result->cached_tree, w->out, f->result->cpp_test_macro_names,
        &f->result->scope_moves);
    if (status != CBM_LSP_COMPLETE)
        cbm_c_lsp_record_failure(f->result, status);
    return true;
}

/* ── C# ── */

static bool pxc_cs_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    cbm_run_cs_lsp_cross_with_registry(w->scratch, f->source, f->source_len, f->module_qn, w->reg,
                                       f->imp_vals, f->imp_count, f->result->cached_tree, w->out);
    return true;
}

/* ── TypeScript, JavaScript, TSX ── */

/* A missing IMPORTS edge does not unbind the local JSX name. The cross
 * map only knows resolved modules, but the file already owns every import. */
static void pxc_ts_check_jsx_locals(const CBMImportArray *imports, CBMResolvedCallArray *out) {
    if (!imports->count)
        return;
    int kept = 0;
    for (int i = 0; i < out->count; ++i) {
        const CBMResolvedCall *row = &out->items[i];
        if (row->strategy && strcmp(row->strategy, "lsp_ts_jsx") == 0 && row->callee_qn) {
            const char *name = pxc_import_leaf(row->callee_qn);
            bool imported = false;
            for (int j = 0; name && j < imports->count; ++j) {
                const CBMImport *imp = &imports->items[j];
                if (!imp->local_name_synthesized && imp->local_name &&
                    strcmp(imp->local_name, name) == 0) {
                    imported = true;
                    break;
                }
            }
            if (imported)
                continue;
        }
        if (kept != i)
            out->items[kept] = *row;
        ++kept;
    }
    out->count = kept;
}

/* The prefix the file's function QNs (callers) carry. The module QN keeps an index stem
 * that symbol QNs drop, so the path decides it; the cbm_pxc_run_one route has none.
 * Lookups keep f->module_qn. */
static const char *pxc_ts_symbol_scope(const pxc_file_t *f, CBMArena *arena) {
    if (!f->ctx || !f->rel_path) {
        return f->module_qn;
    }
    return cbm_fqn_symbol_scope(arena, f->ctx->project_name, f->rel_path);
}

/* The imports as the engine reads them: a module, and the name there. Where the
 * search led to a definition in another file, or to a default export, the map's value
 * (pxc_ts_barrel_value) does not say both. The engine gets the module that defines it,
 * and in `names` what it is called there; NULL where the import says it. */
typedef struct {
    const char **modules;
    const char **names;
} pxc_ts_imports_t;

static pxc_ts_imports_t pxc_ts_engine_imports(const pxc_file_t *f, CBMArena *a) {
    pxc_ts_imports_t out = {.modules = f->imp_vals};
    const CBMTsBarrels *b = g_pxc_ts_barrels;
    size_t n = f->imp_count > 0 ? (size_t)f->imp_count : 0;
    if (!b || !f->result || n == 0 || cbm_ht_count(b->reached) == 0) {
        return out;
    }
    CBMHashTable *at = cbm_ht_create((uint32_t)n);
    const char **modules = cbm_arena_alloc(a, n * sizeof(*modules));
    const char **names = cbm_arena_alloc(a, n * sizeof(*names));
    if (at && modules && names) {
        for (size_t i = 0; i < n; i++) {
            modules[i] = f->imp_vals[i];
            names[i] = NULL;
            cbm_ht_set(at, f->imp_keys[i], (void *)(uintptr_t)(i + 1));
        }
        for (int i = 0; i < f->result->imports.count; i++) {
            const CBMImport *imp = &f->result->imports.items[i];
            const char *member = pxc_import_member(imp);
            size_t k = member && imp->local_name ? (uintptr_t)cbm_ht_get(at, imp->local_name) : 0;
            const char *qn = k ? f->imp_vals[k - 1] : NULL;
            const char *key = qn ? cbm_arena_sprintf(a, "%s\x1f%s", qn, member) : NULL;
            const char *def = key ? cbm_ht_get(b->reached, key) : NULL;
            const char *dot = def ? strrchr(def, '.') : NULL;
            const char *module = dot ? cbm_arena_strndup(a, def, (size_t)(dot - def)) : NULL;
            if (module) {
                modules[k - 1] = module;
                names[k - 1] = dot + 1;
            }
        }
        out = (pxc_ts_imports_t){.modules = modules, .names = names};
    }
    cbm_ht_free(at);
    return out;
}

static bool pxc_ts_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    bool js;
    bool jsx;
    bool dts;
    cbm_pxc_ts_modes(f->lang, f->rel_path, &js, &jsx, &dts);
    /* The walk registers the file's own and imported modules' defs into the
     * overlay: the module filter's selection, or every def when it fails. */
    CBMLSPDef *ts_defs = f->all_defs;
    int ts_def_count = f->all_def_count;
    CBMLSPDef *ts_filtered = NULL;
    if (f->module_def_index) {
        int fc = 0;
        bool filter_succeeded = false;
        ts_filtered = cbm_pxc_filter_defs_for_file(
            f->module_def_index, f->all_defs, f->lang, f->result->namespace_name, f->module_qn,
            f->imp_vals, f->imp_count, &fc, &filter_succeeded);
        if (filter_succeeded) {
            ts_defs = ts_filtered;
            ts_def_count = fc;
        }
    }
    const pxc_ts_imports_t imports = pxc_ts_engine_imports(f, w->scratch);
    cbm_run_ts_lsp_cross_with_registry_scoped(
        w->scratch, f->source, f->source_len, f->module_qn, pxc_ts_symbol_scope(f, w->scratch), js,
        jsx, dts, w->reg, ts_defs, ts_def_count, f->imp_keys, imports.modules, imports.names,
        f->imp_count, f->result->cached_tree, &f->result->usages, w->out);
    cbm_free(CBM_MEM_CLASS_EXTRACT, ts_filtered);
    if (jsx)
        pxc_ts_check_jsx_locals(&f->result->imports, w->out);
    return true;
}

static bool pxc_ts_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    bool js;
    bool jsx;
    bool dts;
    cbm_pxc_ts_modes(f->lang, f->rel_path, &js, &jsx, &dts);
    const pxc_ts_imports_t imports = pxc_ts_engine_imports(f, w->scratch);
    cbm_run_ts_lsp_cross_scoped(w->scratch, f->source, f->source_len, f->module_qn,
                                pxc_ts_symbol_scope(f, w->scratch), js, jsx, dts, w->defs,
                                w->def_count, f->imp_keys, imports.modules, imports.names,
                                f->imp_count, f->result->cached_tree, &f->result->usages, w->out);
    if (jsx)
        pxc_ts_check_jsx_locals(&f->result->imports, w->out);
    return true;
}

/* ── Java ── */

/* The calling file's verified import identities (cbm_type_scope_file_imports)
 * in the JVM registries' QN form (pxc_jvm_identity), in `scratch`: an import
 * the step could not verify is not among them. Their count. */
static int pxc_jvm_file_imports(const pxc_file_t *f, CBMArena *scratch, const char ***out_locals,
                                const char ***out_qns) {
    *out_locals = NULL;
    *out_qns = NULL;
    cbm_type_scope_file_t *fs =
        cbm_pxc_file_scope(f->ctx, f->lang, f->result, f->module_qn, f->imp_keys, f->imp_vals,
                           f->imp_count, f->packages, scratch);
    const char *const *locals = NULL;
    const char *const *qns = NULL;
    int n = cbm_type_scope_file_imports(fs, &locals, &qns);
    const char **out_l =
        n > 0 ? (const char **)cbm_arena_alloc(scratch, (size_t)n * sizeof(char *)) : NULL;
    const char **out_q =
        n > 0 ? (const char **)cbm_arena_alloc(scratch, (size_t)n * sizeof(char *)) : NULL;
    const char *own_ns = f->result->namespace_name;
    if ((!own_ns || !own_ns[0]) && f->rel_path) {
        own_ns = pxc_infer_jvm_namespace(scratch, f->rel_path, f->lang);
    }
    int kept = 0;
    for (int i = 0; out_l && out_q && i < n; i++) {
        const char *qn =
            pxc_jvm_identity(scratch, qns[i], strlen(qns[i]), f->module_qn, own_ns, f->packages);
        if (qn) {
            out_l[kept] = cbm_arena_strdup(scratch, locals[i]);
            out_q[kept] = qn;
            kept++;
        }
    }
    cbm_type_scope_file_end(fs); /* NULL-safe; the copies live in scratch */
    *out_locals = out_l;
    *out_qns = out_q;
    return kept;
}

/* An invocation row at an exact call span: its key
 * "<caller>\x1f<start>:<end>", or NULL. */
static const char *pxc_java_call_site(CBMArena *a, const CBMResolvedCall *rc) {
    if (rc->kind != CBM_RESOLVED_INVOCATION || !rc->caller_qn ||
        rc->site_end_byte <= rc->site_start_byte) {
        return NULL;
    }
    return cbm_arena_sprintf(a, "%s\x1f%u:%u", rc->caller_qn, (unsigned)rc->site_start_byte,
                             (unsigned)rc->site_end_byte);
}

/* The class a constructor row names: the class itself for
 * `lsp_constructor_synth`, the constructor's owner for `lsp_constructor`
 * (`<class>.<leaf>`). Length in *len; NULL for any other row. */
static const char *pxc_java_ctor_class(const CBMResolvedCall *rc, size_t *len) {
    if (!rc->strategy || !rc->callee_qn || strncmp(rc->strategy, "lsp_constructor", 15) != 0) {
        return NULL;
    }
    *len = strlen(rc->callee_qn);
    if (strcmp(rc->strategy, "lsp_constructor") == 0) {
        const char *dot = strrchr(rc->callee_qn, '.');
        if (!dot) {
            return NULL;
        }
        *len = (size_t)(dot - rc->callee_qn);
    }
    return rc->callee_qn;
}

/* The per-file row at a call the cross run answered with `cross` is dropped,
 * except at a constructor call whose per-file row names another class: there
 * both rows stay and the call join hands the call to the name chain, as on the
 * base (the class node; `java_typed_calls` pins it for an own-package class
 * that shares its name with a java.lang type). */
static bool pxc_java_superseded(const CBMResolvedCall *cross, const CBMResolvedCall *prior) {
    size_t cross_len = 0;
    const char *cross_class = pxc_java_ctor_class(cross, &cross_len);
    if (!cross_class) {
        return true;
    }
    size_t prior_len = 0;
    const char *prior_class = pxc_java_ctor_class(prior, &prior_len);
    return prior_class && prior_len == cross_len &&
           strncmp(prior_class, cross_class, cross_len) == 0;
}

/* One answer per call. The per-file run (extraction) and the cross run both
 * resolve the file's calls, the per-file one without the other files' types:
 * it types an imported class as its unregistered canonical name, and its
 * sole-implementer scan sees the JDK seed (`HashSet.isEmpty` for a `Set`
 * receiver, where the cross run says `Set.isEmpty`); at `new X()` of an
 * imported class it names the class where the cross run names the declared
 * constructor. Where the two name different targets at one call, the call
 * join reads the call as ambiguous and hands it to the name chain. So where
 * the cross run answers a call (same caller and exact call span, at or above
 * the confidence floor), the per-file run's row for that call is dropped
 * (pxc_java_superseded); a cross constructor row without a class answer is
 * dropped first (pxc_java_drop_unresolved_ctors). One hash per file. */
/* A constructor row of the cross run whose class is a bare name: the cross
 * run has no answer for the type (an import whose class the declared-type
 * step could not verify, or a QN two types share). It is no answer, so it is
 * dropped and the per-file run's row for the call stands alone, as on the
 * base; kept, it would make the call ambiguous and hand it to the name chain. */
static void pxc_java_drop_unresolved_ctors(CBMResolvedCallArray *out) {
    int kept = 0;
    for (int i = 0; i < out->count; i++) {
        size_t len = 0;
        const char *cls = pxc_java_ctor_class(&out->items[i], &len);
        if (cls && !memchr(cls, '.', len)) {
            continue;
        }
        out->items[kept++] = out->items[i];
    }
    out->count = kept;
}

static void pxc_java_one_answer_per_call(const pxc_file_t *f, pxc_walk_t *w) {
    CBMResolvedCallArray *prior = &f->result->resolved_calls;
    if (w->out) {
        pxc_java_drop_unresolved_ctors(w->out);
    }
    const CBMResolvedCallArray *out = w->out;
    if (!out || out->count == 0 || prior->count == 0) {
        return;
    }
    CBMHashTable *answered = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)(out->count + 1));
    if (!answered) {
        return;
    }
    for (int i = 0; i < out->count; i++) {
        const CBMResolvedCall *rc = &out->items[i];
        const char *key =
            rc->confidence >= CBM_LSP_CONFIDENCE_FLOOR ? pxc_java_call_site(w->scratch, rc) : NULL;
        if (key) {
            cbm_ht_set(answered, key, (void *)rc);
        }
    }
    int kept = 0;
    for (int i = 0; i < prior->count; i++) {
        const CBMResolvedCall *rc = &prior->items[i];
        const char *key = pxc_java_call_site(w->scratch, rc);
        const CBMResolvedCall *cross = key ? cbm_ht_get(answered, key) : NULL;
        if (cross && pxc_java_superseded(cross, rc)) {
            continue;
        }
        prior->items[kept++] = *rc;
    }
    prior->count = kept;
    cbm_ht_free(answered);
}

static bool pxc_package_jvm_declared(const void *ud, const char *package, size_t len);

static bool pxc_java_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    /* Java builds its own-module overlay on top of the one it is handed; both
     * live in scratch. It is handed the calling file's verified imports. */
    const char **locals = NULL;
    const char **qns = NULL;
    int n = pxc_jvm_file_imports(f, w->scratch, &locals, &qns);
    /* The registry judges a receiver's package; the Scala packages it does
     * not hold come from the run's package table. */
    CBMJavaProjectPackages packages = {.ud = f->packages, .jvm_declared = pxc_package_jvm_declared};
    cbm_run_java_lsp_cross_with_registry(
        w->scratch, f->result, f->source, f->source_len, f->module_qn, w->reg, locals, qns, n,
        f->result->cached_tree, f->packages ? &packages : NULL, w->out);
    pxc_java_one_answer_per_call(f, w);
    return true;
}

/* Whether some project file declares `package` (len bytes) or a package
 * below it: the package table's answer for a Java cross run without a shared
 * registry (CBMJavaProjectPackages), which is how the shared registry judges
 * a receiver's package. Two binary searches. */
static bool pxc_package_declared(const void *ud, const char *package, size_t len) {
    const cbm_pxc_packages_t *t = (const cbm_pxc_packages_t *)ud;
    if (!t || !package || len == 0 || len + 1 >= CBM_SZ_1K) {
        return false;
    }
    if (cbm_pxc_package_modules(t, package, len, NULL) > 0) {
        return true;
    }
    char below[CBM_SZ_1K]; /* "<package>.": the first package under it */
    memcpy(below, package, len);
    below[len] = '.';
    int lo = 0;
    int hi = t->count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        PXC_PKG_WORK(1);
        if (strncmp(t->by_package[mid].package, below, len + 1) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo < t->count && strncmp(t->by_package[lo].package, below, len + 1) == 0;
}

/* CBMJavaProjectPackages.jvm_declared over the run's package table: a Scala
 * file declares `package` (len bytes) or a package below it. One binary
 * search, then the entries that start with `package`. */
static bool pxc_package_jvm_declared(const void *ud, const char *package, size_t len) {
    const cbm_pxc_packages_t *t = (const cbm_pxc_packages_t *)ud;
    if (!t || !package || len == 0 || t->scala_package_count == 0) {
        return false;
    }
    int lo = 0;
    int hi = t->scala_package_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        PXC_PKG_WORK(1);
        if (pxc_cmp_n(t->scala_packages[mid], package, len) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    for (int i = lo; i < t->scala_package_count; i++) {
        const char *s = t->scala_packages[i];
        if (strncmp(s, package, len) != 0) {
            break;
        }
        if (s[len] == '\0' || s[len] == '.') {
            return true;
        }
    }
    return false;
}

/* CBMJavaProjectPackages.indexed over the run's package table: its type
 * index holds every project type of the run's graph by (package, name). */
static bool pxc_package_indexed(const void *ud, const char *package, size_t len, const char *name,
                                size_t name_len) {
    const cbm_pxc_packages_t *t = (const cbm_pxc_packages_t *)ud;
    char simple[CBM_SZ_256];
    if (!t || !package || !name || name_len == 0 || name_len >= sizeof(simple)) {
        return false;
    }
    memcpy(simple, name, name_len);
    simple[name_len] = '\0';
    int first = 0;
    return pxc_package_type_modules(t, package, len, simple, &first) > 0;
}

static bool pxc_java_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    const char **locals = NULL;
    const char **qns = NULL;
    int n = pxc_jvm_file_imports(f, w->scratch, &locals, &qns);
    /* No shared registry here (an incremental closure of a few files): the
     * engine judges a library receiver by the run's package table. */
    CBMJavaProjectPackages packages = {.declared = pxc_package_declared,
                                       .ud = f->packages,
                                       .indexed = pxc_package_indexed,
                                       .jvm_declared = pxc_package_jvm_declared};
    cbm_run_java_lsp_cross_packages(w->scratch, f->source, f->source_len, f->module_qn, w->defs,
                                    w->def_count, locals, qns, n, f->result->cached_tree,
                                    f->packages ? &packages : NULL, f->result, w->out);
    pxc_java_one_answer_per_call(f, w);
    return true;
}

/* ── PHP ── */

/* The shared PHP registry is a CBMPHPCrossRegistry (stdlib + all PHP defs +
 * arena FQN tables for O(1) same-namespace lookup). Its CBMTypeRegistry is at
 * offset 0 so the engine slot holds it directly. Each file runs with an
 * overlay containing only its own and explicitly imported defs. */
static CBMTypeRegistry *pxc_php_build_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    CBMPHPCrossRegistry *r = cbm_php_build_cross_registry(arena, defs, def_count);
    return r ? &r->reg : NULL;
}

static bool pxc_php_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    _Static_assert(offsetof(CBMPHPCrossRegistry, reg) == 0, "engine slot is the registry");
    CBMLSPDef *php_defs = f->all_defs;
    int php_def_count = f->all_def_count;
    CBMLSPDef *php_filtered = NULL;
    if (f->module_def_index) {
        int fc = 0;
        bool filter_succeeded = false;
        php_filtered = cbm_pxc_filter_defs_for_file(
            f->module_def_index, f->all_defs, f->lang, f->result->namespace_name, f->module_qn,
            f->imp_vals, f->imp_count, &fc, &filter_succeeded);
        if (filter_succeeded) {
            php_defs = php_filtered;
            php_def_count = fc;
        }
    }
    cbm_run_php_lsp_cross_with_registry(w->scratch, f->source, f->source_len, f->module_qn, w->reg,
                                        (const CBMPHPCrossRegistry *)w->shared, php_defs,
                                        php_def_count, f->imp_keys, f->imp_vals, f->imp_count,
                                        f->result->cached_tree, w->out, f->php_bindings);
    cbm_free(CBM_MEM_CLASS_EXTRACT, php_filtered);
    return true;
}

static bool pxc_php_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    cbm_run_php_lsp_cross_with_bindings(w->scratch, f->source, f->source_len, f->module_qn, w->defs,
                                        w->def_count, f->imp_keys, f->imp_vals, f->imp_count,
                                        f->result->cached_tree, w->out, f->php_bindings);
    return true;
}

/* ── Kotlin ── */

/* Kotlin against the run's one Kotlin cross registry, seeing of it what its
 * per-file filter would have selected (defined with the filter below). */
static bool pxc_kotlin_run_registry(const pxc_file_t *f, pxc_walk_t *w);

static bool pxc_kotlin_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    /* No shared registry here: the member walk judges a supertype by the
     * run's package table, as Java's per-file run does. */
    CBMJavaProjectPackages packages = {.declared = pxc_package_declared,
                                       .ud = f->packages,
                                       .indexed = pxc_package_indexed,
                                       .jvm_declared = pxc_package_jvm_declared};
    cbm_run_kotlin_lsp_cross(w->scratch, f->source, f->source_len, f->module_qn, w->defs,
                             w->def_count, f->imp_keys, f->imp_vals, f->imp_count,
                             f->tree ? f->tree : f->result->cached_tree,
                             f->packages ? &packages : NULL, w->out, f->result);
    return true;
}

/* ── Rust ── */

static CBMRustUseAnswer pxc_rust_use(const void *ud, uint32_t line, const char *path, bool imported,
                                     const char **function_qn) {
    const pxc_file_t *f = (const pxc_file_t *)ud;
    const cbm_gbuf_node_t *target = NULL;
    CBMRustUseAnswer answer = cbm_rust_scope_path(f->ctx->rust_scope, f->ctx->gbuf, f->rel_path,
                                                  line, path, imported, &target);
    *function_qn = target ? target->qualified_name : NULL;
    return answer;
}

static CBMRustUses pxc_rust_uses(const pxc_file_t *f) {
    bool has = f->ctx && f->ctx->rust_scope && f->rel_path;
    return (CBMRustUses){.resolve = has ? pxc_rust_use : NULL, .ud = f};
}

static bool pxc_rust_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    CBMRustUses uses = pxc_rust_uses(f);
    cbm_run_rust_lsp_cross_with_registry_uses(w->scratch, f->source, f->source_len, f->module_qn,
                                              w->reg, f->imp_keys, f->imp_vals, f->imp_count,
                                              f->result->cached_tree, cbm_pxc_get_rust_manifest(),
                                              &uses, w->out, w->synthetic);
    return true;
}

static bool pxc_rust_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    /* The Rust resolver wants CBMRustLSPDef (rust_lsp.h), not the
     * pipeline's CBMLSPDef — the structs share their first 9 fields
     * but diverge after, so convert into the scratch arena. The
     * workspace manifest (set once by the sequential driver) lets
     * `crate_a::foo` route across the crate boundary (#56). */
    int rust_def_count = 0;
    CBMRustLSPDef *rdefs = pxc_lspdefs_to_rust(w->scratch, w->defs, w->def_count, &rust_def_count);
    CBMRustUses uses = pxc_rust_uses(f);
    cbm_run_rust_lsp_cross_with_manifest_uses(w->scratch, f->source, f->source_len, f->module_qn,
                                              rdefs, rust_def_count, f->imp_keys, f->imp_vals,
                                              f->imp_count, f->result->cached_tree,
                                              g_pxc_rust_manifest, &uses, w->out, w->synthetic);
    return true;
}

/* ── Ruby ── */

/* The shared Ruby registry is a CBMRubyCrossRegistry (method registry plus a
 * hashed class table); its CBMTypeRegistry is the first member, so that is
 * what the engine slot holds and the walk converts it back. Sealed and
 * read-only: nothing is built per file, so the overlay the dispatcher chains
 * to it goes unused. */
static CBMTypeRegistry *pxc_ruby_build_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    CBMRubyCrossRegistry *r = cbm_ruby_build_cross_registry(arena, defs, def_count);
    return r ? &r->reg : NULL;
}

static bool pxc_ruby_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    _Static_assert(offsetof(CBMRubyCrossRegistry, reg) == 0, "engine slot is the registry");
    cbm_run_ruby_lsp_cross_with_registry(w->scratch, f->source, f->source_len, f->module_qn,
                                         (const CBMRubyCrossRegistry *)w->shared, f->imp_keys,
                                         f->imp_vals, f->imp_count, f->result->cached_tree, w->out);
    return true;
}

static bool pxc_ruby_run_defs(const pxc_file_t *f, pxc_walk_t *w) {
    cbm_run_ruby_lsp_cross(w->scratch, f->source, f->source_len, f->module_qn, w->defs,
                           w->def_count, f->imp_keys, f->imp_vals, f->imp_count,
                           f->result->cached_tree, w->out);
    return true;
}

/* The rows, in the order their shared registries are built. A row's index is
 * its slot in CBMCrossLspRegistries. */
static const pxc_engine_t pxc_engines[] = {
    {.name = "go",
     .langs = {CBM_LANG_GO},
     .lang_count = 1,
     .build_registry = cbm_go_build_cross_registry,
     .run_with_registry = pxc_go_run_registry,
     .run_one = pxc_go_run_defs,
     .wants_identities = true,
     .field_source = PXC_FIELDS_DEFS,
     .field_owner_label = "Struct"},
    {.name = "python",
     .langs = {CBM_LANG_PYTHON},
     .lang_count = 1,
     .build_registry = cbm_py_build_cross_registry,
     .run_with_registry = pxc_py_run_registry,
     .run_one = pxc_py_run_defs,
     .wants_identities = true,
     .field_source = PXC_FIELDS_ANNOTATIONS,
     .field_owner_label = "Class",
     .field_owner_last = true},
    /* A C struct or union is a "Class". C and C++ files fold their fields
     * (a `.h` file is classified C++, and that is where C declares the
     * structs its `.c` files access); CUDA files fold none. */
    {.name = "c",
     .langs = {CBM_LANG_C, CBM_LANG_CPP, CBM_LANG_CUDA},
     .lang_count = 3,
     .build_registry = cbm_c_build_cross_registry,
     .run_with_registry = pxc_c_run_registry,
     .run_one = pxc_c_run_defs,
     .field_source = PXC_FIELDS_DEFS,
     .field_owner_label = "Class",
     .field_langs = {CBM_LANG_C, CBM_LANG_CPP},
     .field_lang_count = 2},
    /* C# has no per-file walk: without its shared registry a C# file gets no
     * cross-file resolution. */
    {.name = "cs",
     .langs = {CBM_LANG_CSHARP},
     .lang_count = 1,
     .build_registry = cbm_cs_build_cross_registry,
     .run_with_registry = pxc_cs_run_registry,
     .field_source = PXC_FIELDS_DEFS,
     .field_owner_label = "Class",
     .field_owner_label_alt = "Interface"},
    {.name = "ts",
     .langs = {CBM_LANG_JAVASCRIPT, CBM_LANG_TYPESCRIPT, CBM_LANG_TSX},
     .lang_count = 3,
     .build_registry = cbm_ts_build_cross_registry,
     .run_with_registry = pxc_ts_run_registry,
     .run_one = pxc_ts_run_defs,
     .field_source = PXC_FIELDS_ANNOTATIONS,
     .field_owner_label = "Class",
     .field_owner_label_alt = "Interface",
     .field_type_name = cbm_pxc_ts_annotation_type_name,
     .field_langs = {CBM_LANG_TYPESCRIPT, CBM_LANG_TSX},
     .field_lang_count = 2},
    /* The JVM def universe, Kotlin defs included. Its imports name members of
     * packages that span directories, and its IMPORTS edges name a file of
     * the package: the step's import map comes from the import rows. */
    {.name = "java",
     .langs = {CBM_LANG_JAVA},
     .lang_count = 1,
     .build_registry = cbm_java_build_cross_registry,
     .run_with_registry = pxc_java_run_registry,
     .run_one = pxc_java_run_defs,
     .wants_identities = true,
     .scope_imports_from_rows = true,
     .scope_own_package = true,
     .field_source = PXC_FIELDS_DEFS,
     .field_owner_label = "Class"},
    /* Ruby constants live in one global namespace and Rails/Zeitwerk autoloads
     * them without require statements, so an own+imports filter would starve
     * almost all cross-file resolution: the walk always sees the whole project. */
    {.name = "ruby",
     .langs = {CBM_LANG_RUBY},
     .lang_count = 1,
     .build_registry = pxc_ruby_build_registry,
     .run_with_registry = pxc_ruby_run_registry,
     .run_one = pxc_ruby_run_defs,
     .unfiltered_defs = true},
    {.name = "php",
     .langs = {CBM_LANG_PHP},
     .lang_count = 1,
     .build_registry = pxc_php_build_registry,
     .run_with_registry = pxc_php_run_registry,
     .run_one = pxc_php_run_defs},
    /* Kotlin reads the declared-type step's identities (type_scope.c) the JVM
     * way: its import map from its own import rows over the run's package
     * table, the other modules of its package open. One registry per run
     * (the JVM definitions), each file seeing what its filter selects. */
    {.name = "kotlin",
     .langs = {CBM_LANG_KOTLIN},
     .lang_count = 1,
     .build_registry = cbm_kotlin_build_cross_registry,
     .run_with_registry = pxc_kotlin_run_registry,
     .run_one = pxc_kotlin_run_defs,
     .wants_identities = true,
     .scope_imports_from_rows = true,
     .scope_own_package = true},
    {.name = "rust",
     .langs = {CBM_LANG_RUST},
     .lang_count = 1,
     .build_registry = cbm_rust_build_cross_registry,
     .registry_lazy = true,
     .run_with_registry = pxc_rust_run_registry,
     .run_one = pxc_rust_run_defs,
     .field_source = PXC_FIELDS_DEFS,
     .field_owner_label = "Struct",
     .unfiltered_defs = true},
};

enum { PXC_ENGINE_COUNT = (int)(sizeof(pxc_engines) / sizeof(pxc_engines[0])) };
/* Both are anonymous enums of their own: compared as ints (gcc -Wenum-compare). */
_Static_assert((int)PXC_ENGINE_COUNT <= (int)CBM_PXC_MAX_ENGINES, "raise CBM_PXC_MAX_ENGINES");

int cbm_pxc_engine_count(void) {
    return PXC_ENGINE_COUNT;
}

const char *cbm_pxc_engine_name(int engine) {
    return engine >= 0 && engine < PXC_ENGINE_COUNT ? pxc_engines[engine].name : NULL;
}

int cbm_pxc_engine_of_lang(CBMLanguage lang) {
    for (int e = 0; e < PXC_ENGINE_COUNT; e++) {
        for (int l = 0; l < pxc_engines[e].lang_count; l++) {
            if (pxc_engines[e].langs[l] == lang) {
                return e;
            }
        }
    }
    return -1;
}

static const pxc_engine_t *pxc_engine_for(CBMLanguage lang) {
    int e = cbm_pxc_engine_of_lang(lang);
    return e >= 0 ? &pxc_engines[e] : NULL;
}

bool cbm_pxc_wants_identities(CBMLanguage lang) {
    const pxc_engine_t *e = pxc_engine_for(lang);
    return e && e->wants_identities;
}

static bool pxc_scope_rows(CBMLanguage lang, bool *own_package) {
    const pxc_engine_t *e = pxc_engine_for(lang);
    if (own_package) {
        *own_package = e && e->scope_own_package;
    }
    return e && e->scope_imports_from_rows;
}

bool cbm_pxc_has_cross_lsp(CBMLanguage lang) {
    return pxc_engine_for(lang) != NULL;
}

bool cbm_pxc_build_engine_registry(int engine, CBMArena *arena, CBMLSPDef *defs, int def_count,
                                   CBMCrossLspRegistries *out) {
    if (!out || engine < 0 || engine >= PXC_ENGINE_COUNT) {
        return false;
    }
    const pxc_engine_t *e = &pxc_engines[engine];
    if (!e->build_registry || e->registry_lazy) {
        return false;
    }
    out->by_engine[engine] = e->build_registry(arena, defs, def_count);
    if (engine == cbm_pxc_engine_of_lang(CBM_LANG_PYTHON)) {
        cbm_python_imports_answer(out->ctx, out->by_engine[engine]);
    }
    return out->by_engine[engine] != NULL;
}

void cbm_pxc_build_cross_registries(CBMArena *arena, CBMLSPDef *defs, int def_count,
                                    CBMCrossLspRegistries *out) {
    for (int e = 0; e < PXC_ENGINE_COUNT; e++) {
        (void)cbm_pxc_build_engine_registry(e, arena, defs, def_count, out);
    }
}

void cbm_pxc_reconcile_cpp_namespace_defs(const cbm_gbuf_t *gbuf, CBMLSPDef *defs, int def_count) {
    if (!gbuf || !defs || def_count <= 0) {
        return;
    }
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if ((d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) || !d->label ||
            strcmp(d->label, "Method") != 0 || !d->qualified_name) {
            continue;
        }
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gbuf, d->qualified_name);
        if (n && n->label && strcmp(n->label, "Function") == 0) {
            d->label = "Function";
            d->receiver_type = NULL;
        }
    }
}

CBMTypeRegistry *cbm_pxc_registry_for_lang(const CBMCrossLspRegistries *r, CBMLanguage lang) {
    int e = r ? cbm_pxc_engine_of_lang(lang) : -1;
    return e >= 0 ? r->by_engine[e] : NULL;
}

cbm_type_scope_file_t *cbm_pxc_file_scope(const cbm_pipeline_ctx_t *ctx, CBMLanguage lang,
                                          const CBMFileResult *result, const char *module_qn,
                                          const char **imp_keys, const char **imp_vals,
                                          int imp_count, const cbm_pxc_packages_t *packages,
                                          CBMArena *scratch) {
    if (!cbm_pxc_wants_identities(lang)) {
        return NULL;
    }
    return pxc_file_scope_begin(ctx, cbm_type_scope_lang(lang), result, module_qn, imp_keys,
                                imp_vals, imp_count, packages, scratch);
}

/* ── The field fold ── */

/* One field of the file, in source order. */
typedef struct {
    const char *owner; /* the owner type's QN */
    const char *name;
    const char *type; /* the raw text (DEFS) or a resolved QN (ANNOTATIONS) */
    int next;         /* 1-based index of the owner's next field; 0 = its last */
} pxc_field_item_t;

/* Whether a definition of this label owns fields in the engine's fold. */
static bool pxc_field_owner(const pxc_engine_t *e, const char *label) {
    return label && ((e->field_owner_label && strcmp(label, e->field_owner_label) == 0) ||
                     (e->field_owner_label_alt && strcmp(label, e->field_owner_label_alt) == 0));
}

static bool pxc_engine_folds(const pxc_engine_t *e, CBMLanguage lang) {
    if (!e || e->field_source == PXC_FIELDS_NONE || !e->field_owner_label) {
        return false;
    }
    bool listed = e->field_lang_count == 0;
    for (int i = 0; i < e->field_lang_count; i++) {
        listed = listed || e->field_langs[i] == lang;
    }
    return listed;
}

static const char *pxc_rust_field_type_name(CBMArena *arena, const pxc_base_scope_t *scope,
                                            const char *module_qn, const char *type) {
    if (!scope->pipeline || strcspn(type, "<&*[() \t\r\n") != strlen(type)) {
        return type;
    }
    const cbm_pipeline_ctx_t *ctx = scope->pipeline;
    if (strstr(type, "::")) {
        const cbm_gbuf_node_t *node = cbm_pipeline_resolve_rust_type_import(ctx, scope->rel, type);
        return node ? node->qualified_name : type;
    }
    if (!scope->imports || scope->imports->count == 0) {
        return type;
    }
    const char *named_path = NULL;
    for (int i = 0; i < scope->imports->count; i++) {
        const CBMImport *imp = &scope->imports->items[i];
        if (imp->local_name && imp->module_path && strcmp(imp->local_name, type) == 0) {
            if (named_path && strcmp(named_path, imp->module_path) != 0) {
                return type;
            }
            named_path = imp->module_path;
        }
    }
    if (named_path) {
        const cbm_gbuf_node_t *node =
            cbm_pipeline_resolve_rust_type_import(ctx, scope->rel, named_path);
        return node ? node->qualified_name : type;
    }

    /* A local declaration takes precedence over names brought in by globs. */
    const char *local = cbm_arena_sprintf(arena, "%s.%s", module_qn, type);
    if (local && pxc_type_node(cbm_gbuf_find_by_qn(ctx->gbuf, local))) {
        return type;
    }
    const char *found = NULL;
    for (int i = 0; i < scope->imports->count; i++) {
        const char *path = scope->imports->items[i].module_path;
        const size_t length = path ? strlen(path) : 0;
        const size_t suffix = sizeof("::*") - 1;
        char item_path[CBM_SZ_1K];
        if (length <= suffix || length >= sizeof(item_path) ||
            strcmp(path + length - suffix, "::*") != 0) {
            continue;
        }
        int written =
            snprintf(item_path, sizeof(item_path), "%.*s%s", (int)(length - 1), path, type);
        if (written < 0 || (size_t)written >= sizeof(item_path)) {
            continue;
        }
        const cbm_gbuf_node_t *node =
            cbm_pipeline_resolve_rust_type_import(ctx, scope->rel, item_path);
        if (!node) {
            continue;
        }
        if (found && strcmp(found, node->qualified_name) != 0) {
            return type;
        }
        found = node->qualified_name;
    }
    return found ? found : type;
}

/* Words a Rust type text may hold that never name a type to resolve:
 * keywords that occur in types, and the primitives. */
static bool pxc_rust_type_word_skipped(const char *word, size_t len) {
    static const char *const words[] = {
        "dyn",   "mut", "impl", "const", "fn",    "for",   "unsafe", "extern",
        "where", "as",  "Self", "self",  "super", "crate", "str",    "bool",
        "char",  "u8",  "u16",  "u32",   "u64",   "u128",  "usize",  "i8",
        "i16",   "i32", "i64",  "i128",  "isize", "f32",   "f64",    NULL};
    for (int i = 0; words[i]; i++) {
        if (strlen(words[i]) == len && strncmp(words[i], word, len) == 0) {
            return true;
        }
    }
    return false;
}

/* The std types a field type may name, by the path a file imports or writes
 * them with, and the QN the Rust std model knows them by. */
typedef struct {
    const char *path;
    const char *qn;
} pxc_rust_std_type_t;

static const pxc_rust_std_type_t PXC_RUST_STD_TYPES[] = {
    {"std::boxed::Box", "alloc.boxed.Box"},
    {"alloc::boxed::Box", "alloc.boxed.Box"},
    {"std::rc::Rc", "alloc.rc.Rc"},
    {"alloc::rc::Rc", "alloc.rc.Rc"},
    {"std::sync::Arc", "alloc.sync.Arc"},
    {"alloc::sync::Arc", "alloc.sync.Arc"},
    {"std::cell::RefCell", "core.cell.RefCell"},
    {"core::cell::RefCell", "core.cell.RefCell"},
    {"std::cell::Cell", "core.cell.Cell"},
    {"core::cell::Cell", "core.cell.Cell"},
    {"std::pin::Pin", "core.pin.Pin"},
    {"core::pin::Pin", "core.pin.Pin"},
    {"std::option::Option", "core.option.Option"},
    {"core::option::Option", "core.option.Option"},
    {"std::result::Result", "core.result.Result"},
    {"core::result::Result", "core.result.Result"},
    {"std::vec::Vec", "alloc.vec.Vec"},
    {"alloc::vec::Vec", "alloc.vec.Vec"},
    {"std::string::String", "alloc.string.String"},
    {"alloc::string::String", "alloc.string.String"},
    {"std::collections::HashMap", "alloc.collections.HashMap"},
    {"std::collections::BTreeMap", "alloc.collections.BTreeMap"},
    {"std::collections::HashSet", "alloc.collections.HashSet"},
    {"std::collections::BTreeSet", "alloc.collections.BTreeSet"},
    {"std::collections::VecDeque", "alloc.collections.VecDeque"},
    {NULL, NULL}};

/* Rust's prelude: the types every module names without a `use`. */
static const pxc_rust_std_type_t PXC_RUST_PRELUDE_TYPES[] = {
    {"Box", "alloc.boxed.Box"}, {"Option", "core.option.Option"},  {"Result", "core.result.Result"},
    {"Vec", "alloc.vec.Vec"},   {"String", "alloc.string.String"}, {NULL, NULL}};

/* A Rust path written as a dotted QN (`parking_lot::Mutex` ->
 * `parking_lot.Mutex`). */
static const char *pxc_rust_dotted(CBMArena *arena, const char *path) {
    size_t n = strlen(path);
    char *out = cbm_arena_alloc(arena, n + 1);
    if (!out) {
        return NULL;
    }
    size_t w = 0;
    for (size_t i = 0; i < n; i++) {
        if (path[i] == ':' && path[i + 1] == ':') {
            out[w++] = '.';
            i++;
        } else {
            out[w++] = path[i];
        }
    }
    out[w] = '\0';
    return out;
}

static const char *pxc_rust_std_qn(CBMArena *arena, const char *path) {
    for (int i = 0; PXC_RUST_STD_TYPES[i].path; i++) {
        if (strcmp(PXC_RUST_STD_TYPES[i].path, path) == 0) {
            return PXC_RUST_STD_TYPES[i].qn;
        }
    }
    return pxc_rust_dotted(arena, path);
}

/* What one path inside a wrapped field type stands for, as a QN to write in
 * its place, or NULL to leave it as written:
 *   - a project type it resolves to (pxc_rust_field_type_name);
 *   - a path written out: the std model's QN when the std table names it,
 *     its dotted form otherwise (an unresolved `crate::a::B` reads
 *     `crate.a.B`, which names no node, the same as the path as written);
 *   - a bare name: none if the module declares it (the project's own `Box`);
 *     the import that binds it, by the same rule; else the std type of
 *     Rust's prelude (`Box`, `Option`, `Vec`). */
static const char *pxc_rust_wrapped_path(CBMArena *arena, const pxc_base_scope_t *scope,
                                         const char *module_qn, const char *path) {
    const char *resolved = pxc_rust_field_type_name(arena, scope, module_qn, path);
    if (resolved != path && strcmp(resolved, path) != 0) {
        return resolved;
    }
    if (strstr(path, "::")) {
        return pxc_rust_std_qn(arena, path);
    }
    const char *local = module_qn ? cbm_arena_sprintf(arena, "%s.%s", module_qn, path) : NULL;
    if (local && pxc_type_node(cbm_gbuf_find_by_qn(scope->pipeline->gbuf, local))) {
        return NULL;
    }
    const char *imported =
        scope->imports ? pxc_rust_import_head(scope->imports, path, strlen(path)) : NULL;
    if (imported) {
        return strcmp(imported, "_") == 0 ? NULL : pxc_rust_std_qn(arena, imported);
    }
    /* A project type a glob brings in resolved above (pxc_rust_field_type_name). */
    for (int i = 0; PXC_RUST_PRELUDE_TYPES[i].path; i++) {
        if (strcmp(PXC_RUST_PRELUDE_TYPES[i].path, path) == 0) {
            return PXC_RUST_PRELUDE_TYPES[i].qn;
        }
    }
    return NULL;
}

/* What one path of a type text stands for: the text to write in its place, or
 * NULL to leave it as written. */
typedef const char *(*pxc_rust_path_fn)(CBMArena *arena, const pxc_base_scope_t *scope,
                                        const char *module_qn, const char *path);

/* `type` with every path in it replaced by what `stands_for` says. Generic
 * parameters (`params`, the '|'-joined list of CBMLSPDef.type_params), also as
 * the head of a path (`T::Item`), keywords, primitives and lifetimes are never
 * paths. `memo` keeps one answer per path of the file; it may be NULL. Returns
 * `type` itself when nothing changes. */
static const char *pxc_rust_replace_paths(CBMArena *arena, const pxc_base_scope_t *scope,
                                          const char *module_qn, const char *type,
                                          const char *params, CBMHashTable *memo,
                                          pxc_rust_path_fn stands_for) {
    const char *out = NULL;
    size_t copied = 0;
    char path[CBM_SZ_512];
    for (size_t i = 0; type[i];) {
        char prev = i ? type[i - 1] : ' ';
        bool head = (isalpha((unsigned char)type[i]) || type[i] == '_') &&
                    !pxc_rust_ident_char(prev) && prev != ':' && prev != '\'';
        if (!head) {
            i++;
            continue;
        }
        size_t len = 0;
        size_t first = 0;
        while (pxc_rust_ident_char(type[i + len]) ||
               (type[i + len] == ':' && type[i + len + 1] == ':' &&
                (isalpha((unsigned char)type[i + len + 2]) || type[i + len + 2] == '_'))) {
            first = first == 0 && type[i + len] == ':' ? len : first;
            len += type[i + len] == ':' ? 2 : 1;
        }
        first = first ? first : len;
        if (len < sizeof(path) && !pxc_rust_type_word_skipped(type + i, len) &&
            !(params && pxc_rust_type_param(params, type + i, first))) {
            memcpy(path, type + i, len);
            path[len] = '\0';
            const char *qn = memo ? (const char *)cbm_ht_get(memo, path) : NULL;
            if (!qn) {
                qn = stands_for(arena, scope, module_qn, path);
                char *key = memo ? cbm_arena_strdup(arena, path) : NULL;
                if (key) {
                    cbm_ht_set(memo, key, (void *)(qn ? qn : key));
                }
            } else if (strcmp(qn, path) == 0) {
                qn = NULL; /* remembered: stays as written */
            }
            if (qn) {
                out = cbm_arena_sprintf(arena, "%s%.*s%s", out ? out : "", (int)(i - copied),
                                        type + copied, qn);
                if (!out) {
                    return type;
                }
                copied = i + len;
            }
        }
        i += len;
    }
    return out ? cbm_arena_sprintf(arena, "%s%s", out, type + copied) : type;
}

/* A Rust field type. A plain name resolves through the declaring file's
 * imports (pxc_rust_field_type_name). A type written through a wrapper
 * (`Arc<Session>`, `&'a Config`, `Option<Box<Node>>`) has every path in it
 * replaced by the QN it stands for (pxc_rust_wrapped_path), so the LSP's
 * smart-pointer and reference peel reaches the inner type and a std wrapper
 * is known as std. */
static const char *pxc_rust_field_type(CBMArena *arena, const pxc_base_scope_t *scope,
                                       const char *module_qn, const char *type, const char *params,
                                       CBMHashTable *memo) {
    if (!scope->pipeline || strcspn(type, "<&*[() \t\r\n") == strlen(type)) {
        if (params && pxc_rust_type_param(params, type, strlen(type))) {
            return type;
        }
        return pxc_rust_field_type_name(arena, scope, module_qn, type);
    }
    return pxc_rust_replace_paths(arena, scope, module_qn, type, params, memo,
                                  pxc_rust_wrapped_path);
}

/* Whether the file's import `path` leads into the project's own crates. */
static bool pxc_rust_import_in_project(const pxc_base_scope_t *scope, const char *path) {
    CBMImport import = {.local_name = path, .module_path = path};
    CBMImportArray one = {.items = &import, .count = 1, .cap = 1};
    const char *name = NULL;
    return scope->pipeline &&
           cbm_pipeline_rust_project_import_names(scope->pipeline, scope->rel, &one, &name, 1) == 1;
}

/* What one path of a signature stands for:
 *   - the QN of the project type it names (pxc_rust_field_type_name);
 *   - else, with a head an import binds, the import's path (`Table<K, V>`
 *     under `use std::collections::HashMap as Table`), `_` when two imports
 *     bind it differently: the type of another crate is known as that;
 *   - but an import of the project's own crates that leads to no type, as
 *     through a re-export, stays as written: `tokio::runtime::Runtime` inside
 *     tokio is not a type of another crate. */
static const char *pxc_rust_signature_path(CBMArena *arena, const pxc_base_scope_t *scope,
                                           const char *module_qn, const char *path) {
    const char *resolved = pxc_rust_field_type_name(arena, scope, module_qn, path);
    if (resolved != path && strcmp(resolved, path) != 0) {
        return resolved;
    }
    size_t head = strcspn(path, ":");
    const char *import = scope->imports ? pxc_rust_import_head(scope->imports, path, head) : NULL;
    if (!import || pxc_rust_import_in_project(scope, import)) {
        return NULL;
    }
    return path[head] ? cbm_arena_sprintf(arena, "%s%s", import, path + head) : import;
}

/* Rust: a function's signature is read where the shared registry is built,
 * away from its file, so the types in it are resolved here, like the types of
 * fields (pxc_rust_signature_path). The resolved texts are the ones the
 * surface stores ("ret", "spt"), so an incremental run reads what a full one
 * reads, and an import edit changes the file's surface. */
static void pxc_rust_resolve_signature(CBMArena *arena, CBMLSPDef *d, const pxc_base_scope_t *scope,
                                       const char *module_qn, CBMHashTable *memo) {
    if (!scope->imports || scope->imports->count == 0) {
        return;
    }
    if (d->return_types) {
        d->return_types = pxc_rust_replace_paths(arena, scope, module_qn, d->return_types,
                                                 d->type_params, memo, pxc_rust_signature_path);
    }
    for (int i = 0; d->signature_param_types && i < d->signature_param_count; i++) {
        if (d->signature_param_types[i]) {
            d->signature_param_types[i] =
                pxc_rust_replace_paths(arena, scope, module_qn, d->signature_param_types[i],
                                       d->type_params, memo, pxc_rust_signature_path);
        }
    }
}

/* Python: whether `qn` may be another class of the name that the file imports.
 * The IMPORTS edge of a name that a package hands on (`from .rdb import Dao`) can
 * lead to a class of that name elsewhere. When the project has several, the
 * class has to lie where the import says. */
static bool pxc_py_import_in_doubt(const pxc_base_scope_t *bs, const char *name, const char *qn) {
    size_t root = strcspn(name, ".");
    const CBMImport *imp = NULL;
    for (int i = 0; bs->imports && i < bs->imports->count && !imp; i++) {
        const CBMImport *at = &bs->imports->items[i];
        if (at->local_name && at->module_path && strlen(at->local_name) == root &&
            strncmp(at->local_name, name, root) == 0) {
            imp = at;
        }
    }
    const char *dot = strrchr(qn, '.');
    const char *leaf = dot ? dot + 1 : qn;
    const char **all = NULL;
    int count = 0;
    if (!imp || cbm_registry_find_by_name(bs->reg, leaf, &all, &count) != 0) {
        return false;
    }
    int types = 0;
    for (int i = 0; i < count && types < 2; i++) {
        types += cbm_label_is_type_like(cbm_registry_label_of(bs->reg, all[i]));
    }
    if (types < 2) {
        return false;
    }
    if (!cbm_python_import_path_matches_qn(imp->module_path, leaf, qn)) {
        return true;
    }
    /* A relative import: below the directory that its dots lead to. */
    size_t dots = strspn(imp->module_path, ".");
    size_t dir = bs->rel ? strlen(bs->rel) : 0;
    for (size_t i = 0; i < dots && dir > 0; i++) {
        dir--; /* the '/' that ended the last round */
        while (dir > 0 && bs->rel[dir - 1] != '/') {
            dir--;
        }
    }
    const cbm_gbuf_node_t *node = dots ? cbm_gbuf_find_by_qn(bs->gbuf, qn) : NULL;
    return node && dir > 0 && (!node->file_path || strncmp(node->file_path, bs->rel, dir) != 0);
}

/* One name of an annotation in the scope of its file: the QN of its class, `@name`
 * for an import that the file alone cannot follow (py_ns_link_fields), a name of
 * typing or of the language as it is, or `Any`. */
static const char *pxc_py_type_word(CBMArena *arena, const pxc_base_scope_t *bs,
                                    const char *module_qn, const char *word) {
    static const char *const own[] = {"list",  "dict", "set",   "frozenset", "tuple", "type", "int",
                                      "float", "str",  "bytes", "bool",      "None",  "...",  NULL};
    size_t root = strcspn(word, ".");
    const CBMImport *imp = NULL;
    for (int i = 0; root > 0 && bs->imports && i < bs->imports->count && !imp; i++) {
        const CBMImport *at = &bs->imports->items[i];
        imp = at->local_name && at->module_path && strlen(at->local_name) == root &&
                      strncmp(at->local_name, word, root) == 0
                  ? at
                  : NULL;
    }
    for (int i = 0; !imp && own[i]; i++) {
        if (strcmp(own[i], word) == 0) {
            return own[i];
        }
    }
    static const char *const typing[] = {"typing", "typing_extensions", "collections", NULL};
    for (int i = 0; imp && typing[i]; i++) {
        size_t n = strlen(typing[i]);
        if (strncmp(imp->module_path, typing[i], n) == 0 &&
            (!imp->module_path[n] || imp->module_path[n] == '.')) {
            const char *full = word[root] ? word : imp->module_path;
            const char *dot = strrchr(full, '.');
            return dot ? dot + 1 : full;
        }
    }
    const char *qn = pxc_resolve_base_qn(bs, word, module_qn, NULL);
    if (qn && !pxc_py_import_in_doubt(bs, word, qn)) {
        return qn;
    }
    return imp ? cbm_arena_sprintf(arena, "@%s", word) : "Any";
}

/* The annotation [p, p + n) with its names read by pxc_py_type_word and without a
 * `|`, which field_defs has for itself. `Any` for what is no plain type. */
static const char *pxc_py_type_text(CBMArena *arena, const pxc_base_scope_t *bs,
                                    const char *module_qn, const char *p, size_t n, int depth) {
    enum { PXC_PY_MAX_TYPE_DEPTH = 8 };
    while (n > 0 && isspace((unsigned char)*p)) {
        p++;
        n--;
    }
    while (n > 0 && isspace((unsigned char)p[n - 1])) {
        n--;
    }
    if (n >= 2 && (p[0] == '"' || p[0] == '\'') && p[n - 1] == p[0]) {
        return pxc_py_type_text(arena, bs, module_qn, p + 1, n - 2, depth + 1);
    }
    size_t word = 0;
    while (word < n && (isalnum((unsigned char)p[word]) || p[word] == '_' || p[word] == '.')) {
        word++;
    }
    int nesting = 0;
    bool united = false;
    size_t closed = 0; /* where the first bracket closes */
    for (size_t i = 0; i < n; i++) {
        nesting += (p[i] == '[' || p[i] == '(') - (p[i] == ']' || p[i] == ')');
        united = united || (p[i] == '|' && nesting == 0);
        closed = !closed && p[i] == ']' && nesting == 0 ? i : closed;
    }
    bool brackets = word < n && p[word] == '[' && closed == n - 1;
    if (depth > PXC_PY_MAX_TYPE_DEPTH || nesting != 0 ||
        (!united && (word == 0 || (word < n && !brackets)))) {
        return "Any";
    }
    const char *out = "Union";
    if (!united) {
        out = pxc_py_type_word(arena, bs, module_qn, cbm_arena_strndup(arena, p, word));
        if (!brackets) {
            return out;
        }
        if (strcmp(out, "Any") == 0 || strcmp(out, "Literal") == 0) {
            return "Any";
        }
        p += word + 1;
        n -= word + 2;
    }
    char separator = united ? '|' : ',';
    bool first = true;
    for (size_t at = 0; at <= n && out; at++) {
        size_t start = at;
        for (nesting = 0; at < n && (nesting > 0 || p[at] != separator); at++) {
            nesting += (p[at] == '[' || p[at] == '(') - (p[at] == ']' || p[at] == ')');
        }
        const char *arg = pxc_py_type_text(arena, bs, module_qn, p + start, at - start, depth + 1);
        out = cbm_arena_sprintf(arena, "%s%s%s", out, first ? "[" : ", ", arg);
        first = false;
    }
    return out ? cbm_arena_sprintf(arena, "%s]", out) : "Any";
}

/* The type of a Python field whose annotation is a class with brackets, `name[...]`,
 * an `Optional` around it aside: `QN[...]`, `@name[...]`, or NULL. */
static const char *pxc_py_generic_field(CBMArena *arena, const pxc_base_scope_t *bs,
                                        const char *module_qn, const char *text) {
    if (!strchr(text, '[') || !cbm_pxc_py_annotation_type_name(arena, text)) {
        return NULL;
    }
    size_t n = strlen(text);
    pxc_py_strip_optional(&text, &n);
    const char *type = pxc_py_type_text(arena, bs, module_qn, text, n, 0);
    const char *open = strchr(type, '[');
    return open && (type[0] == '@' || memchr(type, '.', (size_t)(open - type))) ? type : NULL;
}

/* The fields of one file, whose owner is one of the file's owner definitions,
 * in source order; their count. */
static int pxc_field_items(CBMArena *arena, const CBMFileResult *fr, const pxc_engine_t *e,
                           const CBMHashTable *owners, const CBMLSPDef *defs,
                           const pxc_base_scope_t *bs, const char *module_qn,
                           pxc_field_item_t *items) {
    int n = 0;
    if (e->field_source == PXC_FIELDS_DEFS) {
        /* Rust: one resolution per distinct type text of the file. Each one
         * asks the Rust use resolver, which scans the name's whole bucket, so
         * a file whose structs repeat a field type must not pay it per field.
         * Keys and values are borrowed (the file's definitions, the arena or
         * graph-buffer QNs), all alive past this call. */
        CBMHashTable *rust_types = NULL;
        CBMHashTable *rust_paths = NULL;
        for (int di = 0; di < fr->defs.count; di++) {
            const CBMDefinition *fd = &fr->defs.items[di];
            if (!fd->label || !fd->parent_class || !fd->name || !fd->name[0] || !fd->return_type ||
                !fd->return_type[0] || strcmp(fd->label, "Field") != 0 ||
                !cbm_ht_get(owners, fd->parent_class)) {
                continue;
            }
            const char *type = fd->return_type;
            if (bs && bs->lang == CBM_LANG_CSHARP && strchr(type, '|')) {
                continue;
            }
            if (bs && bs->lang == CBM_LANG_RUST) {
                if (strchr(type, '|')) {
                    continue;
                }
                if (!rust_types) {
                    rust_types = cbm_ht_create(CBM_SZ_16);
                    rust_paths = cbm_ht_create(CBM_SZ_16);
                }
                /* The owner's generic parameters are no paths; the memo key
                 * carries them, as the same text reads differently under
                 * another owner's parameters. */
                intptr_t owner = (intptr_t)cbm_ht_get(owners, fd->parent_class);
                const char *params = owner > 0 && defs ? defs[owner - 1].type_params : NULL;
                const char *key =
                    params ? cbm_arena_sprintf(arena, "%s\x1f%s", params, type) : type;
                const char *known =
                    rust_types && key ? (const char *)cbm_ht_get(rust_types, key) : NULL;
                if (known) {
                    type = known;
                } else {
                    const char *resolved =
                        pxc_rust_field_type(arena, bs, module_qn, type, params, rust_paths);
                    if (rust_types && key) {
                        cbm_ht_set(rust_types, key, (void *)resolved);
                    }
                    type = resolved;
                }
            }
            items[n++] = (pxc_field_item_t){fd->parent_class, fd->name, type, 0};
        }
        cbm_ht_free(rust_types);
        cbm_ht_free(rust_paths);
        return n;
    }
    for (int f = 0; f < fr->field_types.count; f++) {
        const CBMFieldType *ft = &fr->field_types.items[f];
        if (!ft->class_qn || !cbm_ht_get(owners, ft->class_qn)) {
            continue;
        }
        const char *text = ft->type_text;
        const char *field = ft->field_name;
        size_t len = text ? strlen(text) : 0;
        bool made = false;
        if (bs->lang == CBM_LANG_PYTHON && len >= 2 && strcmp(text + len - 2, "()") == 0) {
            /* Typed by its value: under a name of its own, "game()", as an
             * annotation of the field goes first (py_lookup_field_depth). */
            text = cbm_arena_strndup(arena, text, len - 2);
            field = field && field[0] ? cbm_arena_sprintf(arena, "%s()", field) : NULL;
            made = true;
        }
        const char *name = e->field_type_name ? e->field_type_name(arena, text)
                                              : cbm_pxc_py_annotation_type_name(arena, text);
        const char *qn = name ? pxc_resolve_base_qn(bs, name, module_qn, NULL) : NULL;
        if (qn && made && pxc_py_import_in_doubt(bs, name, qn)) {
            qn = NULL;
        }
        /* Python: a field of another type is declared all the same, "name:". An
         * imported name stays as spelled: a package may hand the class on
         * (py_ns_link_fields). */
        if (!qn && bs->lang == CBM_LANG_PYTHON) {
            qn = "";
            for (int i = 0; name && !made && bs->imports && i < bs->imports->count; i++) {
                const char *local = bs->imports->items[i].local_name;
                if (local && !strchr(name, '.') && strcmp(local, name) == 0) {
                    qn = name;
                    break;
                }
            }
        }
        const char *generic = bs->lang == CBM_LANG_PYTHON && name && !made
                                  ? pxc_py_generic_field(arena, bs, module_qn, text)
                                  : NULL;
        qn = generic ? generic : qn;
        if (qn && field && field[0]) {
            items[n++] = (pxc_field_item_t){ft->class_qn, field, qn, 0};
        }
    }
    return n;
}

/* Fold the file's fields into their owner definitions' field_defs as
 * "name:type|name:type", each owner's fields in source order. One hash of the
 * file's owner definitions, one pass over its fields, one chain per owner:
 * linear in the file. An owner without fields keeps its field_defs. */
static void pxc_fold_fields(CBMArena *arena, const CBMFileResult *fr, CBMLSPDef *defs, int start,
                            int end, CBMLanguage lang, const pxc_base_scope_t *bs,
                            const char *module_qn) {
    const pxc_engine_t *e = pxc_engine_for(lang);
    if (!arena || !fr || !defs || start >= end || !pxc_engine_folds(e, lang)) {
        return;
    }
    bool annotations = e->field_source == PXC_FIELDS_ANNOTATIONS;
    int cap = annotations ? fr->field_types.count : fr->defs.count;
    if (cap <= 0 || (annotations && (!bs || !bs->reg))) {
        return;
    }
    /* owner QN -> 1-based index of its owner definition (the last one with
     * field_owner_last; any one otherwise, each is matched below by QN) */
    CBMHashTable *owners = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)(end - start + 1));
    CBMHashTable *chains = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, 32);
    pxc_field_item_t *items = cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)cap * sizeof(*items));
    if (!owners || !chains || !items) {
        cbm_ht_free(owners); /* NULL-safe */
        cbm_ht_free(chains);
        cbm_free(CBM_MEM_CLASS_EXTRACT, items);
        return;
    }
    for (int si = start; si < end; si++) {
        if (defs[si].label && defs[si].qualified_name && pxc_field_owner(e, defs[si].label)) {
            cbm_ht_set(owners, defs[si].qualified_name, (void *)(intptr_t)(si + 1));
        }
    }
    int n = pxc_field_items(arena, fr, e, owners, defs, bs, module_qn, items);
    /* Chain each owner's fields in source order (prepend, walking back). */
    for (int i = n - 1; i >= 0; i--) {
        items[i].next =
            (int)(intptr_t)cbm_ht_set(chains, items[i].owner, (void *)(intptr_t)(i + 1));
    }
    for (int si = start; si < end; si++) {
        CBMLSPDef *dst = &defs[si];
        if (!dst->label || !dst->qualified_name || !pxc_field_owner(e, dst->label) ||
            (e->field_owner_last &&
             (int)(intptr_t)cbm_ht_get(owners, dst->qualified_name) != si + 1)) {
            continue;
        }
        int first = (int)(intptr_t)cbm_ht_get(chains, dst->qualified_name);
        int count = 0;
        size_t total = 0; /* "name:type" bytes; separators and NUL added below */
        for (int link = first; link; link = items[link - 1].next) {
            cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, 1);
            total += strlen(items[link - 1].name) + 1 + strlen(items[link - 1].type);
            count++;
        }
        if (count == 0) {
            continue;
        }
        /* count - 1 separators + NUL. */
        char *buf = (char *)cbm_arena_alloc(arena, total + (size_t)(count - 1) + 1);
        if (!buf) {
            continue;
        }
        char *p = buf;
        for (int link = first; link; link = items[link - 1].next) {
            const pxc_field_item_t *it = &items[link - 1];
            size_t len = strlen(it->name);
            memcpy(p, it->name, len);
            p += len;
            *p++ = ':';
            len = strlen(it->type);
            memcpy(p, it->type, len);
            p += len;
            if (it->next) {
                *p++ = '|';
            }
        }
        *p = '\0';
        dst->field_defs = buf;
    }
    cbm_ht_free(owners);
    cbm_ht_free(chains);
    cbm_free(CBM_MEM_CLASS_EXTRACT, items);
}

/* One walk in its own scratch arena; its output joins the file's result
 * unless the walk's proof failed. */
static void pxc_walk_registry(const pxc_engine_t *e, const pxc_file_t *f, CBMTypeRegistry *shared,
                              bool overlay) {
    CBMArena scratch;
    pxc_scratch_take(PXC_SCRATCH_DISPATCH, &scratch);
    /* One lifecycle for every language (2026-09-13): the walk runs in a
     * scratch arena against a per-file OVERLAY registry chained to the
     * immutable shared base; whatever it registers or refines lands in
     * the overlay and dies with the file; only the resolved calls it
     * produces are copied into the result. Before this, Go/C/C#/Java/TS
     * were handed the RESULT arena (and C/C#/TS the shared base to write
     * into): the kernel proof measured that as 4.4 GB of resolve-time
     * growth in retained results plus arena pointers stored into the
     * shared registry -- a use-after-free class the moment the arena was
     * not the result arena (ASan, lsp_resolution_probe). A lazily built
     * shared registry (registry_lazy) is read directly. */
    CBMTypeRegistry overlay_reg;
    CBMTypeRegistry *reg = shared;
    if (overlay) {
        cbm_registry_init(&overlay_reg, &scratch);
        overlay_reg.fallback = shared;
        reg = &overlay_reg;
    }
    CBMResolvedCallArray out = {0};
    CBMCallArray synthetic_calls = {0};
    pxc_walk_t walk = {.reg = reg,
                       .shared = shared,
                       .scratch = &scratch,
                       .out = &out,
                       .synthetic = &synthetic_calls};
    if (e->run_with_registry(f, &walk)) {
        pxc_append_results(&f->result->arena, &f->result->resolved_calls, &out);
        pxc_append_synthetic_calls(&f->result->arena, &f->result->calls, &synthetic_calls);
    }
    pxc_scratch_give(PXC_SCRATCH_DISPATCH, &scratch);
}

static void pxc_walk_defs(const pxc_engine_t *e, const pxc_file_t *f, CBMLSPDef *defs,
                          int def_count) {
    if (!e || !e->run_one) {
        return;
    }
    CBMArena scratch;
    pxc_scratch_take(PXC_SCRATCH_DISPATCH, &scratch);
    CBMResolvedCallArray out;
    memset(&out, 0, sizeof(out));
    CBMCallArray synthetic_calls;
    memset(&synthetic_calls, 0, sizeof(synthetic_calls));
    pxc_walk_t walk = {.defs = defs,
                       .def_count = def_count,
                       .scratch = &scratch,
                       .out = &out,
                       .synthetic = &synthetic_calls};
    if (e->run_one(f, &walk)) {
        pxc_append_results(&f->result->arena, &f->result->resolved_calls, &out);
        pxc_append_synthetic_calls(&f->result->arena, &f->result->calls, &synthetic_calls);
    }
    pxc_scratch_give(PXC_SCRATCH_DISPATCH, &scratch);
}

void cbm_pxc_run_one(CBMLanguage lang, CBMFileResult *r, const char *source, int source_len,
                     const char *module_qn, CBMLSPDef *defs, int def_count, const char **imp_names,
                     const char **imp_qns, int imp_count) {
    cbm_pxc_run_one_with_php_bindings(lang, r, source, source_len, module_qn, NULL, defs, def_count,
                                      imp_names, imp_qns, imp_count, NULL);
}

void cbm_pxc_run_one_with_php_bindings(CBMLanguage lang, CBMFileResult *r, const char *source,
                                       int source_len, const char *module_qn, const char *rel_path,
                                       CBMLSPDef *defs, int def_count, const char **imp_names,
                                       const char **imp_qns, int imp_count,
                                       const CBMPHPImportBindings *bindings) {
    pxc_file_t f = {.lang = lang,
                    .result = r,
                    .source = source,
                    .source_len = source_len,
                    .rel_path = rel_path,
                    .module_qn = module_qn,
                    .imp_keys = imp_names,
                    .imp_vals = imp_qns,
                    .imp_count = imp_count,
                    .php_bindings = bindings};
    pxc_walk_defs(pxc_engine_for(lang), &f, defs, def_count);
}

/* Per-file cross-LSP dispatch, shared by the PARALLEL resolve worker and the
 * SEQUENTIAL driver. One code path = one semantics: resolve through the
 * engine's shared prebuilt registry when there is one (per-file OVERLAY
 * pattern — no registry build, no finalize); otherwise filter the global defs
 * down to the file's own+imported modules via the module-def index and run
 * the engine's per-file registry build over the FILTERED defs. Before this
 * helper existed the sequential driver fed the FULL def list into full
 * per-file registry builds — O(files x defs), which ground an 81k-file TS
 * corpus for hours.
 *
 * `rust_shared_get` supplies the lazily-built shared registry of the engine
 * whose registry is lazy (Rust; the parallel resolver owns its once-guard);
 * NULL means "no shared registry available" and such files take the per-file
 * build. */
/* Per-file registry-build cost counters (#1669). Surfaced by pass_parallel at
 * end of resolve. */
_Atomic uint64_t g_pxc_defs_registered = 0;
_Atomic uint64_t g_pxc_build_files = 0;
_Atomic uint64_t g_pxc_filter_files = 0;
_Atomic uint64_t g_pxc_filter_failed = 0;

/* Overlay registrations count as per-file registry work too: the complexity
 * gate (test_complexity.c) sums ALL defs registered per file, whichever path
 * built them. Without this the shared-registry languages would report zero and
 * the linearity gate would pass vacuously. */
void cbm_pxc_count_perfile_defs(uint64_t defs) {
    atomic_fetch_add_explicit(&g_pxc_defs_registered, defs, memory_order_relaxed);
    atomic_fetch_add_explicit(&g_pxc_build_files, 1, memory_order_relaxed);
}

void cbm_pxc_filter_stats(uint64_t *defs_registered, uint64_t *build_files, uint64_t *filter_files,
                          uint64_t *filter_failed) {
    if (defs_registered)
        *defs_registered = atomic_load_explicit(&g_pxc_defs_registered, memory_order_relaxed);
    if (build_files)
        *build_files = atomic_load_explicit(&g_pxc_build_files, memory_order_relaxed);
    if (filter_files)
        *filter_files = atomic_load_explicit(&g_pxc_filter_files, memory_order_relaxed);
    if (filter_failed)
        *filter_failed = atomic_load_explicit(&g_pxc_filter_failed, memory_order_relaxed);
}

/* A file the extractor marked lsp_skipped (its parse alone used more than its
 * share of the per-file budget) takes no cross-file resolve either: the same
 * tree the per-file walk could not afford. One check for every language and
 * both drivers. */
void cbm_pxc_dispatch_file(CBMLanguage lang, CBMFileResult *result, const char *source,
                           int source_len, const char *rel, const char *def_module,
                           const CBMCrossLspRegistries *cross_registries,
                           const CBMModuleDefIndex *module_def_index, CBMLSPDef *all_defs,
                           int all_def_count, const char **imp_keys, const char **imp_vals,
                           int imp_count, CBMTypeRegistry *(*rust_shared_get)(void *),
                           void *rust_shared_ctx) {
    cbm_pxc_dispatch_file_with_php_bindings(lang, result, source, source_len, rel, def_module,
                                            cross_registries, module_def_index, all_defs,
                                            all_def_count, imp_keys, imp_vals, imp_count,
                                            rust_shared_get, rust_shared_ctx, NULL);
}

static int pxc_kotlin_qualified_entries(const CBMModuleDefIndex *idx, const char **names, int n,
                                        CBMArena *scratch);
static const char *pxc_namespace_index_key(const char *namespace_name);
typedef struct {
    const CBMModuleDefIndex *idx;
    const char *package_key;
} pxc_kt_package_values_t;
static bool pxc_kt_package_value(const void *ud, const char *name);

void cbm_pxc_dispatch_file_with_php_bindings(
    CBMLanguage lang, CBMFileResult *result, const char *source, int source_len, const char *rel,
    const char *def_module, const CBMCrossLspRegistries *cross_registries,
    const CBMModuleDefIndex *module_def_index, CBMLSPDef *all_defs, int all_def_count,
    const char **imp_keys, const char **imp_vals, int imp_count,
    CBMTypeRegistry *(*rust_shared_get)(void *), void *rust_shared_ctx,
    const CBMPHPImportBindings *bindings) {
    if (result && result->lsp_skipped) {
        if (result->has_test_definition_owners) {
            cbm_pipeline_test_owner_error(result);
        }
        return;
    }
    if (!result) {
        return;
    }
    const pxc_engine_t *e = pxc_engine_for(lang);
    pxc_file_t f = {.lang = lang,
                    .result = result,
                    .source = source,
                    .source_len = source_len,
                    .rel_path = rel,
                    .module_qn = def_module,
                    .imp_keys = imp_keys,
                    .imp_vals = imp_vals,
                    .imp_count = imp_count,
                    .php_bindings = bindings,
                    .module_def_index = module_def_index,
                    .all_defs = all_defs,
                    .all_def_count = all_def_count,
                    .ctx = cross_registries ? cross_registries->ctx : NULL,
                    .packages = cross_registries ? cross_registries->packages : NULL};
    /* Kotlin: a fully qualified name needs no import; its target is visible
     * as an import's is, on both the shared registry's view and the per-file
     * filter (visibility only: the engine still gets the import rows). */
    CBMArena qualified_arena;
    memset(&qualified_arena, 0, sizeof(qualified_arena));
    bool qualified_live = lang == CBM_LANG_KOTLIN && module_def_index;
    bool owns_tree = false;
    const char **filter_qns = imp_vals;
    int filter_count = imp_count;
    if (qualified_live) {
        cbm_arena_init(&qualified_arena);
        /* One parse either way: a tree parsed here is the walk's too. */
        f.tree = result->cached_tree;
        if (!f.tree) {
            f.tree = cbm_kotlin_parse(source, source_len);
            owns_tree = f.tree != NULL;
        }
        f.qualified_count = 0;
        if (f.tree) {
            pxc_kt_package_values_t values;
            values.idx = module_def_index;
            values.package_key = pxc_namespace_index_key(result->namespace_name);
            f.qualified_count = cbm_kotlin_qualified_names(
                &qualified_arena, source, f.tree, pxc_kt_package_value, &values, &f.qualified);
        }
        f.qualified_count = pxc_kotlin_qualified_entries(module_def_index, f.qualified,
                                                         f.qualified_count, &qualified_arena);
        int base = imp_count > 0 ? imp_count : 0;
        const char **joined = NULL;
        if (f.qualified_count > 0) {
            size_t bytes = (size_t)(base + f.qualified_count) * sizeof(*joined);
            joined = (const char **)cbm_arena_alloc(&qualified_arena, bytes);
        }
        if (joined) {
            for (int i = 0; i < base; i++) {
                joined[i] = imp_vals[i];
            }
            for (int i = 0; i < f.qualified_count; i++) {
                joined[base + i] = f.qualified[i];
            }
            filter_qns = joined;
            filter_count = base + f.qualified_count;
        }
    }
    CBMTypeRegistry *prebuilt = cbm_pxc_registry_for_lang(cross_registries, lang);
    if (prebuilt && e && e->run_with_registry) {
        pxc_walk_registry(e, &f, prebuilt, true);
        if (qualified_live) {
            cbm_arena_destroy(&qualified_arena);
        }
        if (owns_tree) {
            cbm_free_tree_ptr(f.tree);
        }
        return;
    }
    /* Fallback: gopls per-file filter + per-file registry build. An engine
     * with unfiltered_defs always resolves against the FULL def universe: its
     * lazily built shared registry when available, else a full per-file
     * build. */
    CBMLSPDef *filtered = NULL;
    CBMLSPDef *file_defs = all_defs;
    int file_def_count = all_def_count;
    if (module_def_index && !(e && e->unfiltered_defs)) {
        int filtered_count = 0;
        bool filter_succeeded = false;
        filtered = cbm_pxc_filter_defs_for_file(module_def_index, all_defs, lang,
                                                result->namespace_name, def_module, filter_qns,
                                                filter_count, &filtered_count, &filter_succeeded);
        if (filter_succeeded) {
            file_defs = filtered;
            file_def_count = filtered_count;
        }
        atomic_fetch_add_explicit(&g_pxc_filter_files, 1, memory_order_relaxed);
        if (!filter_succeeded) {
            atomic_fetch_add_explicit(&g_pxc_filter_failed, 1, memory_order_relaxed);
        }
    }
    /* Per-file registry build cost is driven by THIS number. If it tracks the
     * corpus instead of the file's own module + imports, cross-file LSP is
     * O(files x corpus_defs) — see #1669. */
    atomic_fetch_add_explicit(&g_pxc_defs_registered, (uint64_t)file_def_count,
                              memory_order_relaxed);
    atomic_fetch_add_explicit(&g_pxc_build_files, 1, memory_order_relaxed);
    CBMTypeRegistry *lazy = e && e->registry_lazy && e->run_with_registry && rust_shared_get
                                ? rust_shared_get(rust_shared_ctx)
                                : NULL;
    if (lazy) {
        pxc_walk_registry(e, &f, lazy, false);
    } else {
        pxc_walk_defs(e, &f, file_defs, file_def_count);
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, filtered);
    if (qualified_live) {
        cbm_arena_destroy(&qualified_arena);
    }
    if (owns_tree) {
        cbm_free_tree_ptr(f.tree);
    }
}

/* Parse the project's root Cargo.toml (if present) into `out_m`, using
 * `marena` for the manifest's owned strings. Returns true when a manifest
 * was parsed (a workspace root or any [package]/[dependencies]); false when
 * there is no readable Cargo.toml, leaving *out_m untouched. The resulting
 * manifest feeds cross-CRATE Rust resolution (#56): its [workspace].members
 * map lets `crate_a::foo` route to the member crate's def. */
bool cbm_pxc_build_rust_manifest(const cbm_pipeline_ctx_t *ctx, CBMArena *marena,
                                 CBMCargoManifest *out_m) {
    if (!ctx || !ctx->repo_path || !marena || !out_m)
        return false;
    char path[1024];
    int n = snprintf(path, sizeof(path), "%s/Cargo.toml", ctx->repo_path);
    if (n <= 0 || (size_t)n >= sizeof(path))
        return false;
    int toml_len = 0;
    char *toml = pxc_read_file(path, &toml_len);
    if (!toml || toml_len <= 0) {
        free(toml);
        return false;
    }
    memset(out_m, 0, sizeof(*out_m));
    cbm_cargo_parse(marena, toml, toml_len, out_m);
    free(toml); /* cargo parser copies into marena */
    return true;
}

int cbm_pipeline_pass_lsp_cross(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                int file_count, CBMFileResult **cache) {
    if (!ctx) {
        return 0;
    }
    if (!files || file_count <= 0 || !cache) {
        if (atomic_load(&ctx->test_definition_owners_seen)) {
            atomic_store(&ctx->test_declarations_failed, 1);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        return 0;
    }

    cbm_log_info("pass.start", "pass", "lsp_cross", "files", itoa_buf(file_count));

    /* Build the Rust workspace manifest once (only when the project has at
     * least one Rust file, to avoid an unconditional Cargo.toml read).
     * The manifest's strings live in `cargo_arena`; the resolver borrows
     * the pointer through the file-static set below. */
    bool have_rust = false;
    for (int i = 0; i < file_count; i++) {
        if (!cbm_pipeline_test_result_ok(ctx, cache[i])) {
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        if (cache[i] && files[i].language == CBM_LANG_RUST) {
            have_rust = true;
        }
    }
    bool owner_walk_required = atomic_load(&ctx->test_definition_owners_seen) != 0;
    char cross_disabled[CBM_SZ_16];
    if (owner_walk_required && cbm_safe_getenv("CBM_DISABLE_LSP_CROSS", cross_disabled,
                                               sizeof(cross_disabled), NULL) != NULL) {
        atomic_store(&ctx->test_declarations_failed, 1);
        return CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    CBMArena cargo_arena;
    CBMCargoManifest cargo_manifest;
    bool have_manifest = false;
    if (have_rust) {
        cbm_arena_init(&cargo_arena);
        have_manifest = cbm_pxc_build_rust_manifest(ctx, &cargo_arena, &cargo_manifest);
        cbm_pxc_set_rust_manifest(have_manifest ? &cargo_manifest : NULL);
    }

    /* Per-file module QN cache so we don't recompute it once per def + once
     * per call. cbm_pipeline_fqn_module mallocs; freed at end. */
    char **def_modules = cbm_pipeline_test_force_def_modules_null(ctx)
                             ? NULL
                             : (char **)calloc((size_t)file_count, sizeof(char *));
    if (!def_modules) {
        cbm_log_error("pass.err", "pass", "lsp_cross", "phase", "alloc");
        if (have_rust) {
            cbm_pxc_set_rust_manifest(NULL);
            cbm_arena_destroy(&cargo_arena);
        }
        if (owner_walk_required) {
            atomic_store(&ctx->test_declarations_failed, 1);
            return CBM_PIPELINE_ABORT_PRESERVE_DB;
        }
        return 0;
    }

    int def_count = 0;
    int *def_starts =
        (int *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, ((size_t)file_count + 1) * sizeof(int));
    /* The defs own their strings in the caller-owned seq_cross_arena, which
     * the registries and later passes already borrow from (see below). */
    if (!ctx->seq_cross_arena_live) {
        cbm_arena_init(&ctx->seq_cross_arena);
        ctx->seq_cross_arena_live = true;
    }
    const cbm_pxc_packages_t *packages = NULL; /* in seq_cross_arena, like the defs */
    CBMLSPDef *all_defs = cbm_pxc_collect_all_defs_ex(ctx, &ctx->seq_cross_arena, cache, files,
                                                      file_count, ctx->project_name, def_modules,
                                                      &def_count, def_starts, &packages);
    if (def_count < 0 || (owner_walk_required && (!all_defs || def_count <= 0))) {
        bool over_budget = def_count == CBM_PXC_DEFS_OVER_BUDGET;
        if (!over_budget) {
            atomic_store(&ctx->test_declarations_failed, 1);
        }
        cbm_free(CBM_MEM_CLASS_EXTRACT, def_starts);
        free(all_defs);
        for (int i = 0; i < file_count; i++) {
            free(def_modules[i]);
        }
        free(def_modules);
        if (have_rust) {
            cbm_pxc_set_rust_manifest(NULL);
            cbm_arena_destroy(&cargo_arena);
        }
        return over_budget ? CBM_PIPELINE_ABORT_OVER_BUDGET : CBM_PIPELINE_ABORT_PRESERVE_DB;
    }
    if (ctx->full_run && all_defs && def_count > 0) {
        cbm_py_env_add_defs(ctx, &ctx->seq_cross_arena, cache, files, file_count, 1, def_starts,
                            NULL, &all_defs, &def_count);
    }
    /* Same seam as the parallel driver: serialize per-file surfaces while the
     * result cache is alive. Failure only degrades to a full rebuild on the
     * next incremental run. */
    if (ctx->pipeline && all_defs && def_starts) {
        cbm_lsp_surface_row_t *surface_rows = NULL;
        int surface_count = 0;
        if (cbm_lsp_surface_build_rows(ctx, ctx->project_name, cache, files, file_count, all_defs,
                                       def_starts, &surface_rows, &surface_count) == 0) {
            cbm_pipeline_set_lsp_surfaces(ctx->pipeline, surface_rows, surface_count);
        }
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, def_starts);
    cbm_pxc_reconcile_cpp_namespace_defs(ctx->gbuf, all_defs, def_count);

    /* Shared prepare (mirrors run_parallel_pipeline): inverted module-def
     * index + per-language shared registries, built ONCE for the whole pass.
     * The per-file loop below then dispatches through the SAME helper the
     * parallel resolve worker uses — previously this driver handed the FULL
     * def list to full per-file registry builds (O(files x defs); the
     * ms-typescript sequential crawl). The registries live in the
     * CALLER-OWNED ctx->seq_cross_arena: resolved_calls may borrow registry
     * strings that the later calls pass still reads, so the arena must
     * outlive this pass (run_sequential_pipeline destroys it after all
     * passes; freeing here was a pass_calls use-after-free). */
    CBMCrossLspRegistries cross_registries;
    memset(&cross_registries, 0, sizeof(cross_registries));
    cross_registries.ctx = ctx;
    cross_registries.packages = packages;
    if (all_defs) {
        CBMArena *xa = &ctx->seq_cross_arena;
        if (!ctx->seq_cross_arena_live) {
            cbm_arena_init(xa);
            ctx->seq_cross_arena_live = true;
        }
        cbm_pxc_build_cross_registries(xa, all_defs, def_count, &cross_registries);
    }
    /* After the registries: building them sets cpp_decl_owner_qn, which the
     * index reads (as run_parallel_pipeline does). */
    CBMModuleDefIndex *module_def_index =
        all_defs ? cbm_pxc_build_module_def_index(all_defs, def_count) : NULL;

    int processed = 0;
    int skipped_no_lsp = 0;
    int skipped_no_source = 0;
    int per_lang_calls = 0;

    for (int i = 0; i < file_count; i++) {
        if (!cache[i])
            continue;
        if (!cbm_pipeline_test_result_ok(ctx, cache[i])) {
            break;
        }
        CBMLanguage lang = files[i].language;
        if (!cbm_pxc_has_cross_lsp(lang)) {
            if (cache[i]->has_test_definition_owners) {
                cbm_pipeline_test_owner_error(cache[i]);
                (void)cbm_pipeline_test_result_ok(ctx, cache[i]);
                break;
            }
            skipped_no_lsp++;
            continue;
        }

        int source_len = 0;
        char *source = pxc_read_file(files[i].path, &source_len);
        if (!source || source_len <= 0) {
            free(source);
            if (cache[i]->has_test_definition_owners) {
                cbm_pipeline_test_owner_error(cache[i]);
                (void)cbm_pipeline_test_result_ok(ctx, cache[i]);
                break;
            }
            skipped_no_source++;
            continue;
        }

        if (!def_modules[i]) {
            def_modules[i] = cbm_pipeline_fqn_module_dir(ctx->project_name, files[i].rel_path,
                                                         pxc_module_is_dir(files[i].language));
        }

        if (!def_modules[i] && cache[i]->has_test_definition_owners) {
            free(source);
            cbm_pipeline_test_owner_error(cache[i]);
            (void)cbm_pipeline_test_result_ok(ctx, cache[i]);
            break;
        }

        const char **imp_keys = NULL;
        const char **imp_vals = NULL;
        int imp_count = 0;
        /* The LSP map: annotation-only imports bind for annotations (#1277).
         * MUST match the LSP map of pass_parallel.c. */
        cbm_pxc_build_import_map_ex(ctx->gbuf, ctx->python_packages, ctx->project_name,
                                    files[i].rel_path, lang, cache[i], true, &imp_keys, &imp_vals,
                                    &imp_count);

        /* Journal around the resolve: a hang here must be attributed to THIS
         * file, not to a stale extraction marker (the innocent-quarantine
         * failure mode). */
        cbm_index_mark_start(files[i].rel_path);
        bool had_error = cache[i]->has_error;
        cbm_php_vendor_names_t php_bindings;
        cbm_pipeline_php_vendor_names_build(ctx->gbuf, ctx->project_name, files[i].rel_path,
                                            cache[i], &php_bindings);
        cbm_pxc_dispatch_file_with_php_bindings(
            lang, cache[i], source, source_len, files[i].rel_path, def_modules[i],
            &cross_registries, module_def_index, all_defs, def_count, imp_keys, imp_vals, imp_count,
            NULL, NULL, &php_bindings);
        cbm_pipeline_php_vendor_names_free(&php_bindings);
        cbm_index_mark_done(files[i].rel_path);
        if (!had_error && cache[i]->has_error && ctx->pipeline)
            cbm_pipeline_add_file_error(ctx->pipeline, files[i].rel_path, cache[i]->error_msg,
                                        "lsp_skipped");
        per_lang_calls++;
        processed++;

        cbm_pxc_free_import_map(imp_keys, imp_vals, imp_count);
        free(source);
        if (!cbm_pipeline_test_result_ok(ctx, cache[i])) {
            break;
        }
    }

    cbm_pxc_free_module_def_index(module_def_index);
    free(all_defs);
    /* The module-QN strings are borrowed by the shared cross registries in
     * ctx->seq_cross_arena, which deliberately outlive this pass so that
     * pass_calls can read borrowed registry strings. Freeing the strings here
     * while keeping the registries alive was a use-after-free (pass_calls
     * strcmp on a freed module QN, caught by ASan on the kernel corpus tier).
     * Ownership transfers to the ctx; released beside the arena. */
    ctx->seq_cross_def_modules = def_modules;
    ctx->seq_cross_def_module_count = file_count;

    /* Drop the borrowed manifest pointer before its arena dies, so a later
     * pass (or a stale thread-local) can never read freed manifest memory. */
    if (have_rust) {
        cbm_pxc_set_rust_manifest(NULL);
        cbm_arena_destroy(&cargo_arena);
    }
    (void)have_manifest;

    cbm_log_info("pass.done", "pass", "lsp_cross", "files_processed", itoa_buf(processed),
                 "files_skipped_no_lsp", itoa_buf(skipped_no_lsp), "files_skipped_no_source",
                 itoa_buf(skipped_no_source), "defs_total", itoa_buf(def_count), "lsp_calls",
                 itoa_buf(per_lang_calls));
    return atomic_load(&ctx->test_declarations_failed) ? CBM_PIPELINE_ABORT_PRESERVE_DB : 0;
}

/* ── Per-module def index (gopls "package summary" pattern) ──── */

typedef struct {
    int count;
    int cap;
    int *indices; /* malloc'd; indices into the caller's all_defs[] */
} pxc_module_entry_t;

/* Module entries by pointer (open addressing; key 0 = empty): a set, or with
 * `vals` a map to an object. */
typedef struct {
    uintptr_t *keys;
    void **vals; /* NULL for a set */
    size_t cap;  /* a power of two, or 0 */
    size_t count;
} pxc_entry_map_t;

/* A group of the Kotlin reach graph: its interval list in kt_iv. */
typedef struct {
    int iv_off; /* 2 * iv_count ints: (lo, hi) pairs, inclusive */
    int iv_count;
} pxc_kt_group_t;

struct CBMModuleDefIndex {
    CBMHashTable *ht;                   /* module_qn → pxc_module_entry_t* */
    CBMHashTable *namespace_ht;         /* declared package/namespace → pxc_module_entry_t* */
    CBMHashTable *cpp_class_methods_ht; /* declaring class QN → out-of-line Method defs (#3476) */
    int def_count;                      /* total entries in the all_defs[] array */
    /* Kotlin's shared registry: what the identities of the entries'
     * definitions reach, as groups of the condensed entry graph with interval
     * lists (pxc_kt_groups_build), built once under the lock on the first
     * need (pxc_kt_reach_of) and read-only after. kt_group: entry -> its
     * group's number + 1; kt_iv: every group's (lo, hi) pairs. */
    cbm_mutex_t kt_reach_lock;
    bool kt_groups_built;
    pxc_entry_map_t kt_group;
    pxc_kt_group_t *kt_groups;
    int32_t *kt_iv;
    int kt_iv_count;
    /* The entries by group (kt_member_off[g] .. kt_member_off[g + 1]): each
     * one's key (a file module, or a package key) for the views'
     * each_admitted. */
    int32_t *kt_member_off;
    const char **kt_member_key;
    bool *kt_member_pkg;
    /* Kotlin's top-level properties, as "<package key>\x1f<name>" (a
     * qualified chain's head that is one is no package spelling); the keys
     * live in kt_top_value_keys (CBM_MEM_CLASS_RESOLVE). kt_top_values_partial:
     * the set could not be built whole (every head then counts as a value). */
    CBMHashTable *kt_top_values;
    char *kt_top_value_keys;
    bool kt_top_values_partial;
};

static size_t pxc_entry_slot(uintptr_t key, size_t cap) {
    uint64_t h = (uint64_t)(key >> 3) * 0x9E3779B97F4A7C15ULL;
    return (size_t)(h >> 17) & (cap - 1);
}

/* The slot of `e`, or of the empty slot where it would go (cap > 0). */
static size_t pxc_entry_map_probe(const pxc_entry_map_t *m, uintptr_t key) {
    size_t s = pxc_entry_slot(key, m->cap);
    while (m->keys[s] && m->keys[s] != key) {
        s = (s + 1) & (m->cap - 1);
    }
    return s;
}

static bool pxc_entry_map_has(const pxc_entry_map_t *m, const void *e) {
    return e && m->cap && m->keys[pxc_entry_map_probe(m, (uintptr_t)e)] == (uintptr_t)e;
}

static void *pxc_entry_map_get(const pxc_entry_map_t *m, const void *e) {
    if (!e || !m->cap || !m->vals) {
        return NULL;
    }
    size_t s = pxc_entry_map_probe(m, (uintptr_t)e);
    return m->keys[s] == (uintptr_t)e ? m->vals[s] : NULL;
}

static bool pxc_entry_map_grow(pxc_entry_map_t *m, bool with_vals) {
    size_t cap = m->cap ? m->cap * 2 : 16;
    uintptr_t *keys = (uintptr_t *)cbm_calloc(CBM_MEM_CLASS_RESOLVE, cap * sizeof(*keys));
    void **vals = NULL;
    if (with_vals) {
        vals = (void **)cbm_calloc(CBM_MEM_CLASS_RESOLVE, cap * sizeof(*vals));
    }
    if (!keys || (with_vals && !vals)) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, keys);
        cbm_free(CBM_MEM_CLASS_RESOLVE, vals);
        return false;
    }
    pxc_entry_map_t grown = {.keys = keys, .vals = vals, .cap = cap, .count = m->count};
    for (size_t i = 0; i < m->cap; i++) {
        if (m->keys[i]) {
            size_t s = pxc_entry_map_probe(&grown, m->keys[i]);
            keys[s] = m->keys[i];
            if (vals) {
                vals[s] = m->vals[i];
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, m->keys);
    cbm_free(CBM_MEM_CLASS_RESOLVE, m->vals);
    *m = grown;
    return true;
}

/* Adds `e` (with `val` in a map); false only when memory runs out. */
static bool pxc_entry_map_put(pxc_entry_map_t *m, const void *e, void *val, bool with_vals) {
    if ((m->count + 1) * 2 > m->cap && !pxc_entry_map_grow(m, with_vals)) {
        return false;
    }
    size_t s = pxc_entry_map_probe(m, (uintptr_t)e);
    if (!m->keys[s]) {
        m->keys[s] = (uintptr_t)e;
        m->count++;
    }
    if (with_vals) {
        m->vals[s] = val;
    }
    return true;
}

static void pxc_entry_map_free(pxc_entry_map_t *m) {
    cbm_free(CBM_MEM_CLASS_RESOLVE, m->keys);
    cbm_free(CBM_MEM_CLASS_RESOLVE, m->vals);
    memset(m, 0, sizeof(*m));
}

static void pxc_kt_reach_free(CBMModuleDefIndex *idx) {
    pxc_entry_map_free(&idx->kt_group);
    cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_groups);
    idx->kt_groups = NULL;
    cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_iv);
    idx->kt_iv = NULL;
    cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_member_off);
    idx->kt_member_off = NULL;
    cbm_free(CBM_MEM_CLASS_RESOLVE, (void *)idx->kt_member_key);
    idx->kt_member_key = NULL;
    cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_member_pkg);
    idx->kt_member_pkg = NULL;
}

/* cbm_ht_foreach callback: free each pxc_module_entry_t. */
static void pxc_module_entry_free_cb(const char *key, void *value, void *userdata) {
    (void)key;
    (void)userdata;
    pxc_module_entry_t *e = (pxc_module_entry_t *)value;
    if (!e)
        return;
    free(e->indices);
    free(e);
}
static pxc_module_entry_t *pxc_module_entry_get_or_create(CBMHashTable *ht, const char *key) {
    if (!ht || !key || !key[0]) {
        return NULL;
    }
    pxc_module_entry_t *e = (pxc_module_entry_t *)cbm_ht_get(ht, key);
    if (e) {
        return e;
    }
    e = (pxc_module_entry_t *)calloc(1, sizeof(*e));
    if (!e) {
        return NULL;
    }
    e->cap = 8;
    e->indices = (int *)calloc((size_t)e->cap, sizeof(*e->indices));
    if (!e->indices) {
        free(e);
        return NULL;
    }
    cbm_ht_set(ht, key, e);
    return e;
}

static void pxc_module_entry_add_index(pxc_module_entry_t *e, int index) {
    if (!e) {
        return;
    }
    if (e->count >= e->cap) {
        int new_cap = e->cap * 2;
        int *new_indices = (int *)realloc(e->indices, (size_t)new_cap * sizeof(*new_indices));
        if (!new_indices) {
            return;
        }
        e->indices = new_indices;
        e->cap = new_cap;
    }
    e->indices[e->count++] = index;
}

static bool pxc_is_jvm_lang(CBMLanguage lang);
static bool pxc_def_lang_matches(CBMLanguage caller_lang, CBMLanguage def_lang);

static int pxc_mark_entry_defs(bool *selected, const pxc_module_entry_t *e,
                               const CBMLSPDef *all_defs, CBMLanguage caller_lang) {
    if (!selected || !e) {
        return 0;
    }
    int added = 0;
    for (int j = 0; j < e->count; j++) {
        int idx = e->indices[j];
        const CBMLSPDef *def = &all_defs[idx];
        if (!pxc_def_lang_matches(caller_lang, def->lang) || selected[idx]) {
            continue;
        }
        selected[idx] = true;
        added++;
    }
    return added;
}

static bool pxc_is_jvm_lang(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN;
}

/* Java and Kotlin files without a package declaration still share one JVM
 * default package. The hash table intentionally rejects empty keys, so use an
 * internal-only sentinel to make that package selectable across files. */
static const char *pxc_namespace_index_key(const char *namespace_name) {
    return namespace_name && namespace_name[0] ? namespace_name
                                               : "\x1f"
                                                 "cbm-jvm-default-package";
}

static bool pxc_def_lang_matches(CBMLanguage caller_lang, CBMLanguage def_lang) {
    if (pxc_is_jvm_lang(caller_lang)) {
        return pxc_is_jvm_lang(def_lang);
    }
    return true;
}

static void pxc_mark_module_defs(const CBMModuleDefIndex *idx, bool *selected,
                                 const CBMLSPDef *all_defs, CBMLanguage caller_lang,
                                 const char *module_qn, int *total) {
    if (!idx || !idx->ht || !module_qn || !module_qn[0]) {
        return;
    }
    pxc_module_entry_t *e = (pxc_module_entry_t *)cbm_ht_get(idx->ht, module_qn);
    int added = pxc_mark_entry_defs(selected, e, all_defs, caller_lang);
    if (total) {
        *total += added;
    }
}

/* Import maps bind source locals to semantic targets. A from-import therefore
 * carries a symbol QN (`project.module.Class` / `project.module.function`),
 * while the def index is keyed by the declaring file module
 * (`project.module`). Select the nearest materialized module prefix; the
 * language registry still has to prove the full target QN before an edge is
 * emitted, so this broadens the candidate set without weakening precision. */
#ifdef CBM_ENABLE_TEST_SEAMS
static _Thread_local int pxc_import_probe_allocations_left = -1;
void cbm_pxc_test_import_probe_fail_after(int successful_allocations) {
    pxc_import_probe_allocations_left = successful_allocations;
}
#endif

static bool pxc_mark_import_defs(const CBMModuleDefIndex *idx, bool *selected,
                                 const CBMLSPDef *all_defs, CBMLanguage caller_lang,
                                 const char *import_qn, int *total) {
    if (!idx || !idx->ht || !import_qn || !import_qn[0]) {
        return true;
    }
    static const char init_seg[] = ".__init__";
    size_t import_len = strlen(import_qn);
    if (import_len > SIZE_MAX - sizeof(init_seg))
        return false;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (pxc_import_probe_allocations_left == 0)
        return false;
    if (pxc_import_probe_allocations_left > 0)
        pxc_import_probe_allocations_left--;
#endif
    char *candidate = (char *)malloc(import_len + sizeof(init_seg));
    if (!candidate)
        return false;
    memcpy(candidate, import_qn, import_len + 1);
    bool matched = false;
    for (;;) {
        pxc_module_entry_t *entry = (pxc_module_entry_t *)cbm_ht_get(idx->ht, candidate);
        if (entry) {
            int added = pxc_mark_entry_defs(selected, entry, all_defs, caller_lang);
            if (total) {
                *total += added;
            }
            matched = true;
            break;
        }
        if (caller_lang == CBM_LANG_PYTHON) {
            size_t cand_len = strlen(candidate);
            memcpy(candidate + cand_len, init_seg, sizeof(init_seg));
            entry = (pxc_module_entry_t *)cbm_ht_get(idx->ht, candidate);
            candidate[cand_len] = '\0';
            /* A suffixed module may be a non-Python directory named __init__.
             * Only this new probe filters strictly; normal-entry precedence
             * above remains unchanged. Eligibility is independent of dedup. */
            bool eligible = false;
            for (int j = 0; entry && j < entry->count; j++) {
                int di = entry->indices[j];
                if (all_defs[di].lang != CBM_LANG_PYTHON)
                    continue;
                eligible = true;
                if (!selected[di]) {
                    selected[di] = true;
                    if (total)
                        (*total)++;
                }
            }
            if (eligible) {
                matched = true;
                break;
            }
        }
        char *dot = strrchr(candidate, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
    }
    /* Kotlin/Java source imports are package-qualified while file modules are
     * path-qualified. If no module prefix matched, walk the declared-package
     * index from the full import toward its package. This only selects a small
     * candidate registry; the language resolver must still prove the symbol. */
    if (!matched && pxc_is_jvm_lang(caller_lang) && idx->namespace_ht) {
        strcpy(candidate, import_qn);
        for (;;) {
            pxc_module_entry_t *entry = (pxc_module_entry_t *)cbm_ht_get(
                idx->namespace_ht, pxc_namespace_index_key(candidate));
            if (entry) {
                int added = pxc_mark_entry_defs(selected, entry, all_defs, caller_lang);
                if (total) {
                    *total += added;
                }
                break;
            }
            char *dot = strrchr(candidate, '.');
            if (!dot) {
                break;
            }
            *dot = '\0';
        }
    }
    free(candidate);
    return true;
}

/* A Kotlin top-level property: a Variable with no owner. */
static bool pxc_kt_top_value(const CBMLSPDef *d) {
    return d->lang == CBM_LANG_KOTLIN && d->label && strcmp(d->label, "Variable") == 0 &&
           !d->receiver_type && d->short_name && d->short_name[0];
}

/* idx->kt_top_values from the definitions: one pass to size the keys, one to
 * write them (all in one block), each insert read back. Should any of it fail
 * (no block, no table, an insert lost), the set is not whole and
 * kt_top_values_partial says so: every chain head then counts as a possible
 * value (pxc_kt_package_value), so no chain admits a package; a property left
 * out would let one through. */
static void pxc_kt_index_top_values(CBMModuleDefIndex *idx, const CBMLSPDef *all_defs,
                                    int def_count) {
    size_t bytes = 0;
    int n = 0;
    for (int i = 0; i < def_count; i++) {
        if (pxc_kt_top_value(&all_defs[i])) {
            bytes += strlen(pxc_namespace_index_key(all_defs[i].namespace_name)) +
                     strlen(all_defs[i].short_name) + 2;
            n++;
        }
    }
    if (n == 0) {
        return;
    }
    /* Spelled as a realloc of NULL (the same as cbm_alloc) so the memory
     * core's test fault (cbm_mem_test_fail_next_realloc) can fail it. */
    char *keys = (char *)cbm_realloc(CBM_MEM_CLASS_RESOLVE, NULL, bytes);
    CBMHashTable *ht = keys ? cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, (uint32_t)n * 2) : NULL;
    if (!ht) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, keys);
        idx->kt_top_values_partial = true;
        return;
    }
    char *at = keys;
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &all_defs[i];
        if (!pxc_kt_top_value(d)) {
            continue;
        }
        int w = snprintf(at, (size_t)(keys + bytes - at), "%s\x1f%s",
                         pxc_namespace_index_key(d->namespace_name), d->short_name);
        if (w < 0 || (size_t)w >= (size_t)(keys + bytes - at)) {
            idx->kt_top_values_partial = true; /* cannot happen: the first pass sized every key */
            break;
        }
        cbm_ht_set(ht, at, at);
        if (!cbm_ht_get(ht, at)) {
            idx->kt_top_values_partial = true; /* the insert was lost */
        }
        at += w + 1;
    }
    idx->kt_top_values = ht;
    idx->kt_top_value_keys = keys;
}

/* CBMKotlinPackageValue: whether the package (a key of namespace_ht) declares
 * a top-level property `name`; always, when the set is not whole. */
static bool pxc_kt_package_value(const void *ud, const char *name) {
    const pxc_kt_package_values_t *p = (const pxc_kt_package_values_t *)ud;
    if (p && p->idx && p->idx->kt_top_values_partial) {
        return true;
    }
    if (!p || !p->idx || !p->idx->kt_top_values || !name) {
        return false;
    }
    char key[CBM_SZ_1K];
    int n = snprintf(key, sizeof(key), "%s\x1f%s", p->package_key, name);
    return n > 0 && (size_t)n < sizeof(key) && cbm_ht_get(p->idx->kt_top_values, key) != NULL;
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
bool cbm_pxc_test_kt_package_value(const CBMModuleDefIndex *idx, const char *package,
                                   const char *name) {
    pxc_kt_package_values_t values;
    values.idx = idx;
    values.package_key = pxc_namespace_index_key(package);
    return pxc_kt_package_value(&values, name);
}
#endif

static void pxc_mark_cpp_out_of_line_methods(const CBMModuleDefIndex *idx, bool *selected,
                                             const CBMLSPDef *all_defs, CBMLanguage caller_lang,
                                             int *total) {
    if (!idx->cpp_class_methods_ht ||
        (caller_lang != CBM_LANG_CPP && caller_lang != CBM_LANG_CUDA)) {
        return;
    }
    for (int i = 0; i < idx->def_count; i++) {
        if (!selected[i]) {
            continue;
        }
        const CBMLSPDef *d = &all_defs[i];
        if ((d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) || !d->label ||
            !d->qualified_name || !cbm_label_is_type_like(d->label)) {
            continue;
        }
        const pxc_module_entry_t *e =
            (const pxc_module_entry_t *)cbm_ht_get(idx->cpp_class_methods_ht, d->qualified_name);
        if (e) {
            *total += pxc_mark_entry_defs(selected, e, all_defs, caller_lang);
        }
    }
}

CBMModuleDefIndex *cbm_pxc_build_module_def_index(CBMLSPDef *all_defs, int def_count) {
    if (!all_defs || def_count <= 0) {
        return NULL;
    }

    CBMHashTable *ht = cbm_ht_create(64);
    CBMHashTable *namespace_ht = cbm_ht_create(64);
    if (!ht || !namespace_ht) {
        cbm_ht_free(ht);
        cbm_ht_free(namespace_ht);
        return NULL;
    }

    CBMHashTable *cpp_class_methods_ht = NULL;

    /* Single pass: index each def by file module, by declared package, and
     * (for pre-resolved C++/CUDA out-of-line methods) by declaring class QN
     * (#3476). JVM mixed roots (`src/main/java` + `src/main/kotlin`) share the
     * declared package, not the path-derived module prefix. */
    for (int i = 0; i < def_count; i++) {
        pxc_module_entry_add_index(pxc_module_entry_get_or_create(ht, all_defs[i].def_module_qn),
                                   i);
        pxc_module_entry_add_index(
            pxc_module_entry_get_or_create(namespace_ht,
                                           pxc_namespace_index_key(all_defs[i].namespace_name)),
            i);
        if (all_defs[i].cpp_decl_owner_qn) {
            if (!cpp_class_methods_ht) {
                cpp_class_methods_ht = cbm_ht_create(64);
            }
            if (cpp_class_methods_ht) {
                pxc_module_entry_add_index(pxc_module_entry_get_or_create(
                                               cpp_class_methods_ht, all_defs[i].cpp_decl_owner_qn),
                                           i);
            }
        }
    }

    CBMModuleDefIndex *idx = (CBMModuleDefIndex *)calloc(1, sizeof(*idx));
    if (!idx) {
        cbm_ht_foreach(ht, pxc_module_entry_free_cb, NULL);
        cbm_ht_free(ht);
        cbm_ht_foreach(namespace_ht, pxc_module_entry_free_cb, NULL);
        cbm_ht_free(namespace_ht);
        if (cpp_class_methods_ht) {
            cbm_ht_foreach(cpp_class_methods_ht, pxc_module_entry_free_cb, NULL);
            cbm_ht_free(cpp_class_methods_ht);
        }
        return NULL;
    }
    idx->ht = ht;
    idx->namespace_ht = namespace_ht;
    idx->cpp_class_methods_ht = cpp_class_methods_ht;
    cbm_mutex_init(&idx->kt_reach_lock);
    idx->def_count = def_count;
    pxc_kt_index_top_values(idx, all_defs, def_count);
    return idx;
}

void cbm_pxc_free_module_def_index(CBMModuleDefIndex *idx) {
    /* Every route frees the index once its resolve is done (the sequential
     * driver, the parallel resolve, an incremental run): the measurement of
     * the Java answers the registry cannot fully scope ends there. */
    uint64_t unknown_scope = cbm_java_take_unknown_scope_answers();
    if (cbm_profile_active && unknown_scope > 0) {
        char n[CBM_SZ_32];
        snprintf(n, sizeof(n), "%llu", (unsigned long long)unknown_scope);
        cbm_log_info("java.unknown_scope", "answers", n);
    }
    uint64_t unseen[5];
    cbm_java_take_unseen_counts(&unseen[0], &unseen[1], &unseen[2], &unseen[3], &unseen[4]);
    if (cbm_profile_active) {
        char n[5][CBM_SZ_32];
        for (int i = 0; i < 5; i++) {
            snprintf(n[i], sizeof(n[i]), "%llu", (unsigned long long)unseen[i]);
        }
        cbm_log_info("java.unseen", "project", n[0], "closure", n[1], "external", n[2], "unknown",
                     n[3], "project_package", n[4]);
        /* Kotlin's shared registry: owners whose properties come from more
         * than one file, so their type entry shows each file all of them. */
        char mixed[CBM_SZ_32];
        uint64_t mixed_owners = cbm_kotlin_cross_mixed_owner_fields();
        snprintf(mixed, sizeof(mixed), "%llu", (unsigned long long)mixed_owners);
        cbm_log_info("kotlin.cross", "mixed_owner_fields", mixed);
    }
    if (!idx) {
        return;
    }
    if (idx->ht) {
        cbm_ht_foreach(idx->ht, pxc_module_entry_free_cb, NULL);
        cbm_ht_free(idx->ht);
    }
    if (idx->namespace_ht) {
        cbm_ht_foreach(idx->namespace_ht, pxc_module_entry_free_cb, NULL);
        cbm_ht_free(idx->namespace_ht);
    }
    if (idx->cpp_class_methods_ht) {
        cbm_ht_foreach(idx->cpp_class_methods_ht, pxc_module_entry_free_cb, NULL);
        cbm_ht_free(idx->cpp_class_methods_ht);
    }
    pxc_kt_reach_free(idx);
    cbm_mutex_destroy(&idx->kt_reach_lock);
    cbm_ht_free(idx->kt_top_values); /* NULL-safe */
    cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_top_value_keys);
    free(idx);
}

/* A Python namespace record that points at another module (a re-export or a
 * star import; `__all__` points nowhere). */
static bool pxc_is_py_reexport_record(const CBMLSPDef *d) {
    return d->lang == CBM_LANG_PYTHON && d->label && d->receiver_type &&
           (strcmp(d->label, "PyReexport") == 0 || strcmp(d->label, "PyStarImport") == 0);
}

/* The index entry of the Python module `qn` (a module file, or a package via
 * its `__init__`), or NULL. */
static const pxc_module_entry_t *pxc_py_module_entry(const CBMModuleDefIndex *idx, const char *qn,
                                                     size_t len) {
    char key[CBM_SZ_1K];
    if (len + sizeof(".__init__") > sizeof(key))
        return NULL;
    memcpy(key, qn, len);
    key[len] = '\0';
    const pxc_module_entry_t *e = (const pxc_module_entry_t *)cbm_ht_get(idx->ht, key);
    if (e)
        return e;
    memcpy(key + len, ".__init__", sizeof(".__init__"));
    return (const pxc_module_entry_t *)cbm_ht_get(idx->ht, key);
}

/* The entry of the module `spec` names from inside the module `module_qn`:
 * a relative spec (leading dots) against that module's package, exactly; an
 * absolute spec under the longest prefix of module_qn that has it (the
 * project and any source root precede the import path). `member`, when set,
 * also names a submodule (`from . import base`). NULL when nothing matches. */
static const pxc_module_entry_t *pxc_py_spec_entry(const CBMModuleDefIndex *idx,
                                                   const char *module_qn, const char *spec,
                                                   const char *member) {
    char qn[CBM_SZ_1K];
    size_t level = strspn(spec, ".");
    const char *rest = spec + level;
    if (level > 0) {
        size_t base = strlen(module_qn); /* drop the module's own segment first */
        for (size_t up = 0; up < level; up++) {
            while (base > 0 && module_qn[base - 1] != '.')
                base--;
            if (base == 0)
                return NULL;
            base--;
        }
        int n = rest[0] ? snprintf(qn, sizeof(qn), "%.*s.%s", (int)base, module_qn, rest)
                        : snprintf(qn, sizeof(qn), "%.*s", (int)base, module_qn);
        if (n < 0 || (size_t)n >= sizeof(qn))
            return NULL;
        const pxc_module_entry_t *e = pxc_py_module_entry(idx, qn, (size_t)n);
        if (!e && member) {
            int m = snprintf(qn + n, sizeof(qn) - (size_t)n, ".%s", member);
            if (m > 0 && (size_t)(n + m) < sizeof(qn))
                e = pxc_py_module_entry(idx, qn, (size_t)(n + m));
        }
        return e;
    }
    for (size_t cut = strlen(module_qn); cut > 0; cut--) {
        if (module_qn[cut - 1] != '.')
            continue;
        int n = snprintf(qn, sizeof(qn), "%.*s%s", (int)cut, module_qn, rest);
        if (n < 0 || (size_t)n >= sizeof(qn))
            continue;
        const pxc_module_entry_t *e = pxc_py_module_entry(idx, qn, (size_t)n);
        if (e)
            return e;
    }
    return NULL;
}

/* The declared-package entry of a JVM QN in the namespace form (a JVM row's
 * identities, pxc_jvm_identities): its nearest package prefix, or the default
 * package for a QN without one. `key` holds the QN and is cut in place. */
static const pxc_module_entry_t *pxc_jvm_package_entry(const CBMModuleDefIndex *idx, char *key) {
    if (!idx->namespace_ht) {
        return NULL;
    }
    if (!strchr(key, '.')) {
        return (const pxc_module_entry_t *)cbm_ht_get(idx->namespace_ht,
                                                      pxc_namespace_index_key(NULL));
    }
    for (char *dot = strrchr(key, '.'); dot; dot = strrchr(key, '.')) {
        *dot = '\0';
        const pxc_module_entry_t *e =
            (const pxc_module_entry_t *)cbm_ht_get(idx->namespace_ht, key);
        if (e) {
            return e;
        }
    }
    return NULL;
}

/* The index entry of the module that declares the definition `qn`: its
 * nearest proper module prefix (a Python package through its __init__; for a
 * JVM QN in the namespace form, its package), or NULL. */
static const pxc_module_entry_t *pxc_module_of_qn(const CBMModuleDefIndex *idx, const char *qn,
                                                  size_t len, CBMLanguage lang) {
    char key[CBM_SZ_1K];
    if (len + sizeof(".__init__") > sizeof(key)) {
        return NULL;
    }
    memcpy(key, qn, len);
    key[len] = '\0';
    for (;;) {
        char *dot = strrchr(key, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
        const pxc_module_entry_t *e = (const pxc_module_entry_t *)cbm_ht_get(idx->ht, key);
        if (!e && lang == CBM_LANG_PYTHON) {
            e = pxc_py_module_entry(idx, key, strlen(key));
        }
        if (e) {
            return e;
        }
    }
    if (!pxc_is_jvm_lang(lang)) {
        return NULL;
    }
    memcpy(key, qn, len);
    key[len] = '\0';
    return pxc_jvm_package_entry(idx, key);
}

/* A C++ or CUDA type with bases: after cbm_c_resolve_def_bases, a base the
 * project names is a QN, whose module the per-file view needs for the walk
 * through the base (a spelled base names no module and is passed over). */
static bool pxc_cpp_def_has_bases(const CBMLSPDef *d) {
    return (d->lang == CBM_LANG_CPP || d->lang == CBM_LANG_CUDA) && d->embedded_types &&
           d->embedded_types[0] && d->label &&
           (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Type") == 0 ||
            strcmp(d->label, "Interface") == 0);
}

/* A def the selection reaches through: a Python namespace record, a def
 * whose declared types carry identities (type_scope.h), or a C++ type with
 * bases. */
static bool pxc_def_reaches(const CBMLSPDef *d) {
    return pxc_is_py_reexport_record(d) || d->type_scope || pxc_cpp_def_has_bases(d);
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_pxc_reach_work;
uint64_t cbm_pxc_test_reach_work(void) {
    return atomic_load_explicit(&g_pxc_reach_work, memory_order_relaxed);
}
#define PXC_REACH_WORK(n) \
    atomic_fetch_add_explicit(&g_pxc_reach_work, (uint64_t)(n), memory_order_relaxed)
#else
#define PXC_REACH_WORK(n) ((void)0)
#endif

/* Select every def of module entry `e` the caller can use and queue the ones
 * that reach further (each def is queued at most once). Module entries
 * partition the defs (one def_module_qn each), so an entry is known by its
 * first def: each entry is walked once, however many defs point at it. */
static void pxc_mark_reached_entry(const pxc_module_entry_t *e, bool *selected,
                                   const CBMLSPDef *all_defs, CBMLanguage caller_lang, bool *queued,
                                   bool *entry_done, int *work, int *n, int *total) {
    if (!e || e->count <= 0 || entry_done[e->indices[0]]) {
        return;
    }
    entry_done[e->indices[0]] = true;
    PXC_REACH_WORK(e->count);
    for (int j = 0; j < e->count; j++) {
        int di = e->indices[j];
        const CBMLSPDef *d = &all_defs[di];
        if (!pxc_def_lang_matches(caller_lang, d->lang) ||
            (caller_lang == CBM_LANG_PYTHON && d->lang != CBM_LANG_PYTHON)) {
            continue;
        }
        if (!selected[di]) {
            selected[di] = true;
            (*total)++;
        }
        if (!queued[di] && pxc_def_reaches(d)) {
            queued[di] = true;
            work[(*n)++] = di;
        }
    }
}

/* A per-file selection holds the defs of the caller's own and imported
 * modules. Two kinds of selected def point further:
 *   - A Python package that re-exports a name keeps only the record; the
 *     definition lives in the module the record points at, possibly through
 *     further re-exports.
 *   - A def's declared-type identity names a type in a module the caller
 *     neither owns nor imports (the return type the callee's file imported).
 * Select those modules' defs too, following every reaching def once and
 * walking every module entry once (a worklist over def indices: linear in the
 * defs it reaches and the identities they hold), so the per-file LSP sees what
 * the shared registry holds for a full index. */
static void pxc_mark_reached_targets(const CBMModuleDefIndex *idx, bool *selected,
                                     const CBMLSPDef *all_defs, CBMLanguage caller_lang,
                                     int *total) {
    int cap = idx->def_count;
    int *work = (int *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)cap * sizeof(int));
    bool *queued = (bool *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)cap * sizeof(bool));
    bool *entry_done = (bool *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)cap * sizeof(bool));
    if (!work || !queued || !entry_done) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, work);
        cbm_free(CBM_MEM_CLASS_EXTRACT, queued);
        cbm_free(CBM_MEM_CLASS_EXTRACT, entry_done);
        return;
    }
    int n = 0;
    for (int i = 0; i < cap; i++) {
        if (selected[i] && pxc_def_reaches(&all_defs[i])) {
            queued[i] = true;
            work[n++] = i;
        }
    }
    for (int w = 0; w < n; w++) {
        const CBMLSPDef *r = &all_defs[work[w]];
        /* The modules this def points at: one for a record, one per identity. */
        if (caller_lang == CBM_LANG_PYTHON && pxc_is_py_reexport_record(r)) {
            bool star = strcmp(r->label, "PyStarImport") == 0;
            const pxc_module_entry_t *e =
                r->def_module_qn ? pxc_py_spec_entry(idx, r->def_module_qn, r->receiver_type,
                                                     star ? NULL : r->method_names_str)
                                 : NULL;
            pxc_mark_reached_entry(e, selected, all_defs, caller_lang, queued, entry_done, work, &n,
                                   total);
        }
        for (const char *p = r->type_scope; p && *p;) {
            const char *eq = strchr(p, '=');
            if (!eq) {
                break;
            }
            const char *bar = strchr(eq, '|');
            size_t qn_len = bar ? (size_t)(bar - eq - 1) : strlen(eq + 1);
            PXC_REACH_WORK(1);
            const pxc_module_entry_t *e = pxc_module_of_qn(idx, eq + 1, qn_len, caller_lang);
            pxc_mark_reached_entry(e, selected, all_defs, caller_lang, queued, entry_done, work, &n,
                                   total);
            p = bar ? bar + 1 : eq + 1 + qn_len;
        }
        /* A C++ type's resolved bases: the modules that declare them, so the
         * per-file registry holds each base as the shared registry does. */
        for (const char *p = pxc_cpp_def_has_bases(r) ? r->embedded_types : NULL; p && *p;) {
            const char *bar = strchr(p, '|');
            size_t qn_len = bar ? (size_t)(bar - p) : strlen(p);
            PXC_REACH_WORK(1);
            const pxc_module_entry_t *e = pxc_module_of_qn(idx, p, qn_len, caller_lang);
            pxc_mark_reached_entry(e, selected, all_defs, caller_lang, queued, entry_done, work, &n,
                                   total);
            p = bar ? bar + 1 : p + qn_len;
        }
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, work);
    cbm_free(CBM_MEM_CLASS_EXTRACT, queued);
    cbm_free(CBM_MEM_CLASS_EXTRACT, entry_done);
}

/* ── Kotlin: one shared registry, each file's view of it ──────────
 *
 * A Kotlin file's per-file registry held the JVM definitions its filter
 * selected (cbm_pxc_filter_defs_for_file): its own module, the entries its
 * imports name, its package, and what the identities of those definitions
 * reach. The shared registry holds every JVM definition once; a file's view
 * admits an entry exactly when its module is one of those. */

/* ── What the identities of an entry's definitions reach ──
 *
 * The entries (modules and packages) form a graph: an edge from x to y when an
 * identity of a JVM definition of x names a definition y declares. A file's
 * view admits an entry that one of its seeds (own module, package, the import
 * entries) reaches. The graph is built and condensed once per run, on the
 * first file's need (Tarjan, each entry's definitions walked once, the
 * entries in their definitions' order). The strongly connected groups are
 * then numbered by a DFS over the condensed graph, its roots the groups in
 * order of height (the longest path to a group that reaches no other), the
 * highest first: a group's number comes after its successors', and its DFS
 * descendants hold the numbers just before it, one run. Each group keeps the
 * numbers of every group it reaches, itself included, as sorted, disjoint,
 * non-adjacent intervals: its run merged with its successors' lists. A chain
 * is numbered from its head and a tree from its root, so there each list is
 * one interval (two where another root's DFS reaches into it). A list is
 * never longer than the closure it stands for (one interval per reached
 * group at most); it approaches that only when the reached groups interleave
 * in any numbering (kotlin_growth's interleaving shape counts it). No step
 * reads a hash table's layout, so the lists and their work follow the
 * definitions only, wherever the repository is checked out.
 * Whether a seed reaches an entry is a binary search of the seed's list. The
 * set is the walk's, the seed itself added (every view admits its seeds by an
 * earlier rule). */

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_pxc_kt_intervals;
uint64_t cbm_pxc_test_kt_intervals(void) {
    return atomic_load_explicit(&g_pxc_kt_intervals, memory_order_relaxed);
}
#define PXC_KT_INTERVALS(n) \
    atomic_fetch_add_explicit(&g_pxc_kt_intervals, (uint64_t)(n), memory_order_relaxed)
#else
#define PXC_KT_INTERVALS(n) ((void)0)
#endif

typedef struct {
    const pxc_module_entry_t **items;
    int count;
    int cap;
    bool failed;
} pxc_kt_entry_list_t;

/* One module entry of the definition index into the list (cbm_ht_foreach).
 * WHY: the parameters are cbm_ht_iter_fn's; `value` is only read here. */
// cppcheck-suppress constParameterCallback
static void pxc_kt_collect_entry(const char *key, void *value, void *ud) {
    (void)key;
    pxc_kt_entry_list_t *l = (pxc_kt_entry_list_t *)ud;
    if (!value || l->failed) {
        return;
    }
    if (l->count == l->cap) {
        int ncap = l->cap ? l->cap * 2 : 64;
        const pxc_module_entry_t **grown = (const pxc_module_entry_t **)cbm_realloc(
            CBM_MEM_CLASS_RESOLVE, (void *)l->items, (size_t)ncap * sizeof(*grown));
        if (!grown) {
            l->failed = true;
            return;
        }
        l->items = grown;
        l->cap = ncap;
    }
    l->items[l->count++] = (const pxc_module_entry_t *)value;
}

/* Room for `need` ints in *a; false when memory runs out. */
static bool pxc_kt_ints_reserve(int32_t **a, int *cap, int need) {
    if (need <= *cap) {
        return true;
    }
    int ncap = *cap ? *cap : 64;
    while (ncap < need) {
        ncap *= 2;
    }
    int32_t *grown = (int32_t *)cbm_realloc(CBM_MEM_CLASS_RESOLVE, *a, (size_t)ncap * sizeof(**a));
    if (!grown) {
        return false;
    }
    *a = grown;
    *cap = ncap;
    return true;
}

static int pxc_kt_iv_cmp(const void *a, const void *b) {
    int32_t x = ((const int32_t *)a)[0];
    int32_t y = ((const int32_t *)b)[0];
    return x < y ? -1 : x > y;
}

/* Entries by their first definition's index. Module entries partition the
 * definitions, and so do package entries, so within each kind the order is
 * total: the definitions' order, not the hash tables' layout (which follows
 * the keys, the project's path among them). */
static int pxc_kt_entry_cmp(const void *a, const void *b) {
    const pxc_module_entry_t *x = *(const pxc_module_entry_t *const *)a;
    const pxc_module_entry_t *y = *(const pxc_module_entry_t *const *)b;
    int xi = x->count > 0 ? x->indices[0] : -1;
    int yi = y->count > 0 ? y->indices[0] : -1;
    return xi < yi ? -1 : xi > yi;
}

/* A DFS root of the numbering: a group, its height (the longest path from it
 * to a group that reaches no other) and the first entry it holds. */
typedef struct {
    int32_t height;
    int32_t rep;
    int32_t g;
} pxc_kt_root_t;

/* The higher first, then by the first entry held. */
static int pxc_kt_root_cmp(const void *a, const void *b) {
    const pxc_kt_root_t *x = (const pxc_kt_root_t *)a;
    const pxc_kt_root_t *y = (const pxc_kt_root_t *)b;
    if (x->height != y->height) {
        return x->height > y->height ? -1 : 1;
    }
    return x->rep < y->rep ? -1 : x->rep > y->rep;
}

/* The groups of the run's entries (see above), built once under the lock. On
 * any failure no group is kept: every seed then reaches nothing beyond what
 * the view admits by its other rules (fewer answers, never more). */
static void pxc_kt_groups_build(CBMModuleDefIndex *idx, const CBMLSPDef *all_defs) {
    pxc_kt_entry_list_t ents = {0};
    cbm_ht_foreach(idx->ht, pxc_kt_collect_entry, &ents);
    int n_modules = ents.count; /* the module entries come first */
    if (idx->namespace_ht) {
        cbm_ht_foreach(idx->namespace_ht, pxc_kt_collect_entry, &ents);
    }
    int n = ents.count;
    bool ok = !ents.failed && n > 0;
    /* Each kind in the definitions' order: everything below then follows the
     * definitions only, wherever the repository is checked out. */
    if (ok) {
        qsort((void *)ents.items, (size_t)n_modules, sizeof(*ents.items), pxc_kt_entry_cmp);
        qsort((void *)(ents.items + n_modules), (size_t)(n - n_modules), sizeof(*ents.items),
              pxc_kt_entry_cmp);
    }
    pxc_entry_map_t ids;
    memset(&ids, 0, sizeof(ids));
    for (int i = 0; ok && i < n; i++) {
        ok = pxc_entry_map_put(&ids, ents.items[i], (void *)(uintptr_t)(i + 1), true);
    }
    /* Per entry: its edges' offset, Tarjan's index and low, its group (-1:
     * none yet), the SCC stack, the DFS stack with each frame's next edge, a
     * mark. Per group: its members (gm_off, gm), its successors (goff,
     * gsucc), a mark, its height, its number, the numbers given when it was
     * found (-1: not yet), the numbering's DFS stack with each frame's next
     * successor, and the roots in their order. */
    int32_t *off = NULL;
    int32_t *succ = NULL;
    int32_t *index = NULL;
    int32_t *low = NULL;
    int32_t *comp = NULL;
    int32_t *stack = NULL;
    int32_t *call = NULL;
    int32_t *call_pos = NULL;
    int32_t *mark = NULL;
    int32_t *gm_off = NULL;
    int32_t *gm = NULL;
    int32_t *goff = NULL;
    int32_t *gsucc = NULL;
    int32_t *gmark = NULL;
    int32_t *gh = NULL;
    int32_t *gnum = NULL;
    int32_t *gstart = NULL;
    int32_t *gcall = NULL;
    int32_t *gpos = NULL;
    pxc_kt_root_t *roots = NULL;
    int32_t *buf = NULL;
    int succ_cap = 0;
    int gsucc_cap = 0;
    int buf_cap = 0;
    int iv_cap = 0;
    size_t sz = (size_t)n * sizeof(int32_t);
    if (ok) {
        off = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz + sizeof(int32_t));
        index = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        low = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        comp = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        stack = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        call = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        call_pos = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        mark = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gm_off = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz + sizeof(int32_t));
        gm = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        goff = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz + sizeof(int32_t));
        gmark = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gh = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gnum = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gstart = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gcall = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        gpos = (int32_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, sz);
        roots = (pxc_kt_root_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(*roots));
        idx->kt_groups =
            (pxc_kt_group_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(*idx->kt_groups));
        ok = off && index && low && comp && stack && call && call_pos && mark && gm_off && gm &&
             goff && gmark && gh && gnum && gstart && gcall && gpos && roots && idx->kt_groups;
    }
    for (int i = 0; ok && i < n; i++) {
        index[i] = -1;
        comp[i] = -1;
        mark[i] = -1;
    }
    /* The edges: each entry's definitions walked once, each target once. */
    int m = 0;
    for (int x = 0; ok && x < n; x++) {
        const pxc_module_entry_t *cur = ents.items[x];
        off[x] = m;
        PXC_REACH_WORK(cur->count);
        for (int j = 0; ok && j < cur->count; j++) {
            const CBMLSPDef *d = &all_defs[cur->indices[j]];
            if (!pxc_is_jvm_lang(d->lang) || !pxc_def_reaches(d)) {
                continue;
            }
            for (const char *p = d->type_scope; ok && p && *p;) {
                const char *eq = strchr(p, '=');
                if (!eq) {
                    break;
                }
                const char *bar = strchr(eq, '|');
                size_t qn_len = bar ? (size_t)(bar - eq - 1) : strlen(eq + 1);
                PXC_REACH_WORK(1);
                const pxc_module_entry_t *e =
                    pxc_module_of_qn(idx, eq + 1, qn_len, CBM_LANG_KOTLIN);
                int t = e && e != cur ? (int)(uintptr_t)pxc_entry_map_get(&ids, e) - 1 : -1;
                if (t >= 0 && mark[t] != x) {
                    mark[t] = x;
                    ok = pxc_kt_ints_reserve(&succ, &succ_cap, m + 1);
                    if (ok) {
                        succ[m++] = t;
                    }
                }
                p = bar ? bar + 1 : eq + 1 + qn_len;
            }
        }
    }
    if (ok) {
        off[n] = m;
    }
    /* Tarjan, iterative: the strongly connected groups, numbered in the order
     * they complete, so a group's successors carry smaller numbers. */
    int counter = 0;
    int sp = 0;
    int groups = 0;
    for (int r = 0; ok && r < n; r++) {
        if (index[r] >= 0) {
            continue;
        }
        int cp = 0;
        call[cp] = r;
        call_pos[cp++] = off[r];
        index[r] = low[r] = counter++;
        stack[sp++] = r;
        while (cp > 0) {
            int v = call[cp - 1];
            if (call_pos[cp - 1] < off[v + 1]) {
                int w = succ[call_pos[cp - 1]++];
                PXC_REACH_WORK(1);
                if (index[w] < 0) {
                    index[w] = low[w] = counter++;
                    stack[sp++] = w;
                    call[cp] = w;
                    call_pos[cp++] = off[w];
                } else if (comp[w] < 0 && index[w] < low[v]) {
                    low[v] = index[w]; /* w is on the stack */
                }
                continue;
            }
            cp--;
            if (cp > 0 && low[v] < low[call[cp - 1]]) {
                low[call[cp - 1]] = low[v];
            }
            if (low[v] != index[v]) {
                continue;
            }
            int g = groups++;
            do {
                sp--;
                comp[stack[sp]] = g;
            } while (stack[sp] != v);
        }
    }
    /* The group graph: each group's members in the entries' order (a counting
     * sort), then its successors, each once. */
    for (int g = 0; ok && g <= groups; g++) {
        gm_off[g] = 0;
    }
    for (int i = 0; ok && i < n; i++) {
        gm_off[comp[i] + 1]++;
    }
    for (int g = 0; ok && g < groups; g++) {
        gm_off[g + 1] += gm_off[g];
        gmark[g] = gm_off[g];
    }
    for (int i = 0; ok && i < n; i++) {
        gm[gmark[comp[i]]++] = i;
    }
    for (int g = 0; ok && g < groups; g++) {
        gmark[g] = -1;
    }
    int gn = 0;
    for (int g = 0; ok && g < groups; g++) {
        goff[g] = gn;
        for (int k = gm_off[g]; ok && k < gm_off[g + 1]; k++) {
            int x = gm[k];
            for (int e = off[x]; ok && e < off[x + 1]; e++) {
                int h = comp[succ[e]];
                PXC_REACH_WORK(1);
                if (h == g || gmark[h] == g) {
                    continue;
                }
                gmark[h] = g;
                ok = pxc_kt_ints_reserve(&gsucc, &gsucc_cap, gn + 1);
                if (ok) {
                    gsucc[gn++] = h;
                }
            }
        }
    }
    if (ok) {
        goff[groups] = gn;
    }
    /* Heights, successors first (Tarjan's order), and the roots in their
     * order: the highest first, then by the first entry held. */
    for (int g = 0; ok && g < groups; g++) {
        gh[g] = 0;
        for (int e = goff[g]; e < goff[g + 1]; e++) {
            if (gh[gsucc[e]] + 1 > gh[g]) {
                gh[g] = gh[gsucc[e]] + 1;
            }
        }
        roots[g] = (pxc_kt_root_t){gh[g], gm[gm_off[g]], g};
        gnum[g] = -1;
        gstart[g] = -1;
    }
    if (ok) {
        qsort(roots, (size_t)groups, sizeof(*roots), pxc_kt_root_cmp);
    }
    /* The numbering, a DFS over the group graph from the roots in that order.
     * A group gets its number when its DFS completes, after its successors;
     * the numbers given while its DFS ran are its DFS descendants', one run
     * [gstart, its number], and its list merges that run with its successors'
     * lists. A root of greatest height heads a chain, or is the root of a
     * tree: its DFS runs down all of it before any other root starts, so
     * every group there has all it reaches inside its own run, one interval.
     * A group gets one more interval for each run another DFS numbered first
     * that it reaches (so a chain or a tree beside another root that reaches
     * into it, two). */
    int numbered = 0;
    for (int ri = 0; ok && ri < groups; ri++) {
        int r = roots[ri].g;
        if (gstart[r] >= 0) {
            continue;
        }
        int cp = 0;
        gcall[cp] = r;
        gpos[cp++] = goff[r];
        gstart[r] = numbered;
        while (ok && cp > 0) {
            int v = gcall[cp - 1];
            if (gpos[cp - 1] < goff[v + 1]) {
                int w = gsucc[gpos[cp - 1]++];
                PXC_REACH_WORK(1);
                if (gstart[w] < 0) {
                    gstart[w] = numbered;
                    gcall[cp] = w;
                    gpos[cp++] = goff[w];
                }
                continue;
            }
            cp--;
            int num = numbered++;
            gnum[v] = num;
            int nb = 0;
            ok = pxc_kt_ints_reserve(&buf, &buf_cap, 2);
            if (ok) {
                buf[nb++] = gstart[v];
                buf[nb++] = num;
            }
            for (int e = goff[v]; ok && e < goff[v + 1]; e++) {
                int hn = gnum[gsucc[e]];
                ok = hn >= 0; /* the group graph has no cycle: numbered first */
                const pxc_kt_group_t *hg = ok ? &idx->kt_groups[hn] : NULL;
                ok = ok && pxc_kt_ints_reserve(&buf, &buf_cap, nb + 2 * hg->iv_count);
                for (int q = 0; ok && q < 2 * hg->iv_count; q++) {
                    buf[nb++] = idx->kt_iv[hg->iv_off + q];
                }
                PXC_REACH_WORK(ok ? hg->iv_count : 0);
            }
            if (!ok) {
                break;
            }
            qsort(buf, (size_t)(nb / 2), 2 * sizeof(*buf), pxc_kt_iv_cmp);
            int keep = 0;
            for (int q = 0; q < nb; q += 2) {
                if (keep > 0 && buf[q] <= buf[keep - 1] + 1) {
                    if (buf[q + 1] > buf[keep - 1]) {
                        buf[keep - 1] = buf[q + 1];
                    }
                } else {
                    buf[keep++] = buf[q];
                    buf[keep++] = buf[q + 1];
                }
            }
            ok = pxc_kt_ints_reserve(&idx->kt_iv, &iv_cap, idx->kt_iv_count + keep);
            if (ok) {
                memcpy(idx->kt_iv + idx->kt_iv_count, buf, (size_t)keep * sizeof(*buf));
                idx->kt_groups[num].iv_off = idx->kt_iv_count;
                idx->kt_groups[num].iv_count = keep / 2;
                idx->kt_iv_count += keep;
                PXC_KT_INTERVALS(keep / 2);
            }
        }
    }
    /* Each entry's group number, for the views. */
    for (int i = 0; ok && i < n; i++) {
        ok = pxc_entry_map_put(&idx->kt_group, ents.items[i],
                               (void *)(uintptr_t)(gnum[comp[i]] + 1), true);
    }
    /* The keys of the entries, by group number (a counting sort; `mark` is
     * free). */
    if (ok) {
        idx->kt_member_off =
            (int32_t *)cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)(groups + 1) * sizeof(int32_t));
        idx->kt_member_key =
            (const char **)cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(char *));
        idx->kt_member_pkg = (bool *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(bool));
        ok = idx->kt_member_off && idx->kt_member_key && idx->kt_member_pkg;
    }
    for (int i = 0; ok && i < n; i++) {
        idx->kt_member_off[gnum[comp[i]] + 1]++;
    }
    for (int g = 0; ok && g < groups; g++) {
        idx->kt_member_off[g + 1] += idx->kt_member_off[g];
        mark[g] = idx->kt_member_off[g];
    }
    for (int i = 0; ok && i < n; i++) {
        const CBMLSPDef *d0 = &all_defs[ents.items[i]->indices[0]];
        int at = mark[gnum[comp[i]]]++;
        idx->kt_member_pkg[at] = i >= n_modules;
        idx->kt_member_key[at] =
            i >= n_modules ? pxc_namespace_index_key(d0->namespace_name) : d0->def_module_qn;
    }
    if (!ok) {
        pxc_entry_map_free(&idx->kt_group);
        cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_groups);
        idx->kt_groups = NULL;
        cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_iv);
        idx->kt_iv = NULL;
        idx->kt_iv_count = 0;
        cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_member_off);
        idx->kt_member_off = NULL;
        cbm_free(CBM_MEM_CLASS_RESOLVE, (void *)idx->kt_member_key);
        idx->kt_member_key = NULL;
        cbm_free(CBM_MEM_CLASS_RESOLVE, idx->kt_member_pkg);
        idx->kt_member_pkg = NULL;
    }
    pxc_entry_map_free(&ids);
    cbm_free(CBM_MEM_CLASS_RESOLVE, (void *)ents.items);
    cbm_free(CBM_MEM_CLASS_RESOLVE, off);
    cbm_free(CBM_MEM_CLASS_RESOLVE, succ);
    cbm_free(CBM_MEM_CLASS_RESOLVE, index);
    cbm_free(CBM_MEM_CLASS_RESOLVE, low);
    cbm_free(CBM_MEM_CLASS_RESOLVE, comp);
    cbm_free(CBM_MEM_CLASS_RESOLVE, stack);
    cbm_free(CBM_MEM_CLASS_RESOLVE, call);
    cbm_free(CBM_MEM_CLASS_RESOLVE, call_pos);
    cbm_free(CBM_MEM_CLASS_RESOLVE, mark);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gm_off);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gm);
    cbm_free(CBM_MEM_CLASS_RESOLVE, goff);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gsucc);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gmark);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gh);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gnum);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gstart);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gcall);
    cbm_free(CBM_MEM_CLASS_RESOLVE, gpos);
    cbm_free(CBM_MEM_CLASS_RESOLVE, roots);
    cbm_free(CBM_MEM_CLASS_RESOLVE, buf);
}

/* The group of `seed` (its reach), the groups built on the first call; NULL
 * when there is none. */
static const pxc_kt_group_t *pxc_kt_reach_of(const CBMModuleDefIndex *cidx,
                                             const CBMLSPDef *all_defs,
                                             const pxc_module_entry_t *seed) {
    if (!seed) {
        return NULL;
    }
    CBMModuleDefIndex *idx = (CBMModuleDefIndex *)cidx; /* built once, then read-only */
    cbm_mutex_lock(&idx->kt_reach_lock);
    if (!idx->kt_groups_built) {
        idx->kt_groups_built = true;
        pxc_kt_groups_build(idx, all_defs);
    }
    cbm_mutex_unlock(&idx->kt_reach_lock);
    uintptr_t g = (uintptr_t)pxc_entry_map_get(&idx->kt_group, seed);
    return g && idx->kt_groups ? &idx->kt_groups[g - 1] : NULL;
}

/* Whether the group `reach` reaches the group of entry `e`: a binary search
 * of its list. */
static bool pxc_kt_reaches(const CBMModuleDefIndex *idx, const pxc_kt_group_t *reach,
                           const pxc_module_entry_t *e) {
    uintptr_t g = e ? (uintptr_t)pxc_entry_map_get(&idx->kt_group, e) : 0;
    if (!g || !reach) {
        return false;
    }
    int32_t num = (int32_t)(g - 1);
    const int32_t *iv = idx->kt_iv + reach->iv_off;
    int lo = 0;
    int hi = reach->iv_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        if (iv[2 * mid + 1] < num) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo < reach->iv_count && iv[2 * lo] <= num;
}

/* The entry an import selects (pxc_mark_import_defs, JVM): the longest module
 * prefix of the import, else the longest package prefix. */
static const pxc_module_entry_t *pxc_kt_import_entry(const CBMModuleDefIndex *idx,
                                                     const char *import_qn, CBMArena *scratch) {
    if (!idx->ht || !import_qn || !import_qn[0]) {
        return NULL;
    }
    char *candidate = cbm_arena_strdup(scratch, import_qn);
    if (!candidate) {
        return NULL;
    }
    for (;;) {
        const pxc_module_entry_t *e = (const pxc_module_entry_t *)cbm_ht_get(idx->ht, candidate);
        if (e) {
            return e;
        }
        char *dot = strrchr(candidate, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
    }
    if (!idx->namespace_ht) {
        return NULL;
    }
    strcpy(candidate, import_qn);
    for (;;) {
        const pxc_module_entry_t *e = (const pxc_module_entry_t *)cbm_ht_get(
            idx->namespace_ht, pxc_namespace_index_key(candidate));
        if (e) {
            return e;
        }
        char *dot = strrchr(candidate, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
    }
    return NULL;
}

/* `names` cut to one name per entry they select (pxc_kt_import_entry), in
 * order, names selecting none dropped: a file that writes one package fully
 * qualified many times marks its entry once. The kept count. Should the set
 * run out of memory, the names from there on stay as they are (more work, the
 * same view). */
static int pxc_kotlin_qualified_entries(const CBMModuleDefIndex *idx, const char **names, int n,
                                        CBMArena *scratch) {
    if (!idx || !idx->ht || !names || n <= 0) {
        return 0;
    }
    pxc_entry_map_t seen;
    memset(&seen, 0, sizeof(seen));
    int kept = 0;
    int i = 0;
    for (; i < n; i++) {
        const pxc_module_entry_t *e = pxc_kt_import_entry(idx, names[i], scratch);
        if (!e || pxc_entry_map_has(&seen, e)) {
            continue;
        }
        if (!pxc_entry_map_put(&seen, e, NULL, false)) {
            break;
        }
        names[kept++] = names[i];
    }
    for (; i < n; i++) {
        names[kept++] = names[i];
    }
    pxc_entry_map_free(&seen);
    return kept;
}

typedef struct {
    const CBMModuleDefIndex *idx;
    const CBMLSPDef *all_defs;
    const pxc_module_entry_t *own;     /* the file's module */
    const pxc_module_entry_t *package; /* the file's package */
    const pxc_module_entry_t **imports;
    int import_count;
    const pxc_kt_group_t **reach; /* of own, package and each import */
    int reach_count;
} pxc_kt_view_t;

/* CBMRegistryVisibility.visible: whether the file's filter selects the
 * definitions of `module`. */
static bool pxc_kt_view_visible(const void *ud, const char *module) {
    const pxc_kt_view_t *v = (const pxc_kt_view_t *)ud;
    const pxc_module_entry_t *e = (const pxc_module_entry_t *)cbm_ht_get(v->idx->ht, module);
    if (!e || e->count <= 0) {
        return false;
    }
    if (e == v->own) {
        return true;
    }
    const pxc_module_entry_t *pkg =
        v->idx->namespace_ht
            ? (const pxc_module_entry_t *)cbm_ht_get(
                  v->idx->namespace_ht,
                  pxc_namespace_index_key(v->all_defs[e->indices[0]].namespace_name))
            : NULL;
    if (pkg && pkg == v->package) {
        return true;
    }
    for (int i = 0; i < v->import_count; i++) {
        if (v->imports[i] == e || (pkg && v->imports[i] == pkg)) {
            return true;
        }
    }
    for (int i = 0; i < v->reach_count; i++) {
        if (pxc_kt_reaches(v->idx, v->reach[i], e) || pxc_kt_reaches(v->idx, v->reach[i], pkg)) {
            return true;
        }
    }
    return false;
}

/* One entry the view admits by itself (own, package, an import entry): its
 * key, read from its first definition as the index keyed it. */
static void pxc_kt_admit_entry(const pxc_kt_view_t *v, const pxc_module_entry_t *e,
                               void (*fn)(void *, const char *, bool), void *arg, size_t *count) {
    if (!e || e->count <= 0) {
        return;
    }
    const CBMLSPDef *d0 = &v->all_defs[e->indices[0]];
    bool package = (const pxc_module_entry_t *)cbm_ht_get(v->idx->ht, d0->def_module_qn) != e;
    (*count)++;
    if (fn) {
        fn(arg, package ? pxc_namespace_index_key(d0->namespace_name) : d0->def_module_qn, package);
    }
}

/* CBMRegistryVisibility.each_admitted: the keys pxc_kt_view_visible admits
 * wholesale (own module, package, import entries, every entry the reach
 * lists hold), counted without fn from the groups' member offsets. */
static size_t pxc_kt_view_each_admitted(const void *ud,
                                        void (*fn)(void *arg, const char *key, bool package),
                                        void *arg) {
    const pxc_kt_view_t *v = (const pxc_kt_view_t *)ud;
    const CBMModuleDefIndex *idx = v->idx;
    size_t count = 0;
    pxc_kt_admit_entry(v, v->own, fn, arg, &count);
    pxc_kt_admit_entry(v, v->package, fn, arg, &count);
    for (int i = 0; i < v->import_count; i++) {
        pxc_kt_admit_entry(v, v->imports[i], fn, arg, &count);
    }
    /* reach_count first: a view with reach took kt_reach_lock (pxc_kt_reach_of)
     * after the groups were built, so its reads of them are ordered after the
     * build; a view without reach (no seeds) never took the lock and must not
     * read kt_member_off, which another worker may be writing. */
    for (int i = 0; i < v->reach_count && idx->kt_member_off; i++) {
        const pxc_kt_group_t *g = v->reach[i];
        const int32_t *iv = idx->kt_iv + g->iv_off;
        for (int q = 0; q < g->iv_count; q++) {
            int lo = idx->kt_member_off[iv[2 * q]];
            int hi = idx->kt_member_off[iv[2 * q + 1] + 1];
            count += (size_t)(hi - lo);
            for (int m = lo; fn && m < hi; m++) {
                fn(arg, idx->kt_member_key[m], idx->kt_member_pkg[m]);
            }
        }
    }
    return count;
}

static bool pxc_kotlin_run_registry(const pxc_file_t *f, pxc_walk_t *w) {
    pxc_kt_view_t view;
    memset(&view, 0, sizeof(view));
    CBMRegistryVisibility vis;
    memset(&vis, 0, sizeof(vis));
    vis.visible = pxc_kt_view_visible;
    vis.ud = &view;
    vis.each_admitted = pxc_kt_view_each_admitted;
    const CBMRegistryVisibility *visp = NULL;
    const CBMModuleDefIndex *idx = f->module_def_index;
    pxc_entry_map_t seen;
    memset(&seen, 0, sizeof(seen));
    if (idx && idx->ht && f->all_defs) {
        int k_imports = f->imp_count > 0 ? f->imp_count : 0;
        int k = k_imports + (f->qualified_count > 0 ? f->qualified_count : 0);
        view.idx = idx;
        view.all_defs = f->all_defs;
        if (f->module_qn) {
            view.own = (const pxc_module_entry_t *)cbm_ht_get(idx->ht, f->module_qn);
        }
        if (idx->namespace_ht) {
            const char *key = pxc_namespace_index_key(f->result->namespace_name);
            view.package = (const pxc_module_entry_t *)cbm_ht_get(idx->namespace_ht, key);
        }
        size_t imports_size = (size_t)(k + 1) * sizeof(*view.imports);
        size_t reach_size = (size_t)(k + 2) * sizeof(*view.reach);
        view.imports = (const pxc_module_entry_t **)cbm_arena_alloc(w->scratch, imports_size);
        view.reach = (const pxc_kt_group_t **)cbm_arena_alloc(w->scratch, reach_size);
        if (!view.imports || !view.reach) {
            return false; /* no view, no answer: never the whole registry */
        }
        /* The imports' entries, then those of the names written fully
         * qualified, each entry once (a set, so a file naming one package many
         * times keeps one entry). */
        for (int i = 0; i < k; i++) {
            const char *qn = NULL;
            if (i < k_imports) {
                qn = f->imp_vals ? f->imp_vals[i] : NULL;
            } else {
                qn = f->qualified[i - k_imports];
            }
            const pxc_module_entry_t *e = qn ? pxc_kt_import_entry(idx, qn, w->scratch) : NULL;
            if (!e || pxc_entry_map_has(&seen, e)) {
                continue;
            }
            if (!pxc_entry_map_put(&seen, e, NULL, false)) {
                pxc_entry_map_free(&seen);
                return false; /* no view, no answer: never the whole registry */
            }
            view.imports[view.import_count++] = e;
        }
        const pxc_module_entry_t *seeds[2] = {view.own, view.package};
        for (int i = 0; i < 2; i++) {
            const pxc_kt_group_t *r = pxc_kt_reach_of(idx, f->all_defs, seeds[i]);
            if (r) {
                view.reach[view.reach_count++] = r;
            }
        }
        for (int i = 0; i < view.import_count; i++) {
            const pxc_kt_group_t *r = pxc_kt_reach_of(idx, f->all_defs, view.imports[i]);
            if (r) {
                view.reach[view.reach_count++] = r;
            }
        }
        visp = &vis;
    }
    TSTree *tree = f->tree ? f->tree : f->result->cached_tree;
    /* The member walk's judge, as Java's registry route: the packages the
     * shared registry records, and the Scala ones from the run's table. */
    CBMJavaProjectPackages packages;
    memset(&packages, 0, sizeof(packages));
    packages.ud = f->packages;
    packages.jvm_declared = pxc_package_jvm_declared;
    const CBMJavaProjectPackages *pk = f->packages ? &packages : NULL;
    cbm_run_kotlin_lsp_cross_with_registry(w->scratch, f->source, f->source_len, f->module_qn,
                                           w->reg, w->shared, visp, f->imp_keys, f->imp_vals,
                                           f->imp_count, tree, pk, w->out, f->result);
    pxc_entry_map_free(&seen);
    return true;
}

CBMLSPDef *cbm_pxc_filter_defs_for_file(const CBMModuleDefIndex *idx, CBMLSPDef *all_defs,
                                        CBMLanguage caller_lang, const char *caller_namespace,
                                        const char *own_module, const char *const *imp_qns,
                                        int imp_count, int *out_count, bool *out_success) {
    if (out_count) {
        *out_count = 0;
    }
    if (out_success) {
        *out_success = false;
    }
    if (!idx || !idx->ht || !all_defs || !out_count || !out_success || idx->def_count <= 0) {
        return NULL;
    }

    bool *selected =
        (bool *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)idx->def_count * sizeof(*selected));
    if (!selected) {
        return NULL;
    }

    int total = 0;
    pxc_mark_module_defs(idx, selected, all_defs, caller_lang, own_module, &total);
    for (int i = 0; i < imp_count; i++) {
        if (!pxc_mark_import_defs(idx, selected, all_defs, caller_lang, imp_qns[i], &total)) {
            goto failed; /* out_success remains false: dispatcher uses all_defs */
        }
    }
    if (pxc_is_jvm_lang(caller_lang) && idx->namespace_ht) {
        const char *namespace_key = pxc_namespace_index_key(caller_namespace);
        pxc_module_entry_t *e = (pxc_module_entry_t *)cbm_ht_get(idx->namespace_ht, namespace_key);
        total += pxc_mark_entry_defs(selected, e, all_defs, caller_lang);
    }
    pxc_mark_cpp_out_of_line_methods(idx, selected, all_defs, caller_lang, &total);
    if (caller_lang == CBM_LANG_PYTHON || cbm_pxc_wants_identities(caller_lang) ||
        caller_lang == CBM_LANG_CPP || caller_lang == CBM_LANG_CUDA) {
        int before_reach = total;
        pxc_mark_reached_targets(idx, selected, all_defs, caller_lang, &total);
        if (total > before_reach) {
            pxc_mark_cpp_out_of_line_methods(idx, selected, all_defs, caller_lang, &total);
        }
    }

    if (total == 0) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, selected);
        *out_success = true;
        return NULL;
    }

    CBMLSPDef *out =
        (CBMLSPDef *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)total * sizeof(CBMLSPDef));
    if (!out) {
        goto failed;
    }

    int n = 0;
    for (int i = 0; i < idx->def_count; i++) {
        if (selected[i]) {
            out[n++] = all_defs[i];
        }
    }
    *out_count = n;
    *out_success = true;
    cbm_free(CBM_MEM_CLASS_EXTRACT, selected);
    return out;
failed:
    cbm_free(CBM_MEM_CLASS_EXTRACT, selected);
    return NULL;
}
