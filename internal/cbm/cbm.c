/* Full declaration set for the same CBMArena, and it must precede cbm.h:
 * internal/cbm/arena.h declares a subset and the two share the CBM_ARENA_H
 * guard, so whichever is included first is the one this file sees. */
#include "foundation/arena.h"      // cbm_arena_init_sized
#include "foundation/mem_core.h"   // class accounting for the bound allocators
#include "foundation/mem_events.h" // waste sanitizer: the bound allocators bypass every observer
#include "foundation/log.h"        // cbm_log_warn -- extract.lsp.skipped
#include "cbm.h"
#include "arena.h"   // CBMArena, cbm_arena_init/alloc/strdup/destroy
#include "doclink.h" // cbm_doclinks_extract: doc-comment references + doc-link scope
#include "helpers.h"
#include "lang_specs.h"
#include "extract_unified.h"
#include "extract_url_fold.h"
#include "lsp/go_lsp.h"
#include "lsp/c_lsp.h"
#include "lsp/php_lsp.h"
#include "lsp/perl_lsp.h"
#include "lsp/py_lsp.h"
#include "lsp/ruby_lsp.h"
#include "lsp/ts_lsp.h"
#include "lsp/cs_lsp.h"
#include "lsp/java_lsp.h"
#include "lsp/kotlin_lsp.h"
#include "lsp/rust_lsp.h"
#include "lsp/lsp_work.h"
#include "preprocessor.h"
#include "sql_values.h" // #1735: literal INSERT rows kept out of the SQL parse
#include "cpp_branch_views.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"  // cbm_fopen — crash-supervisor per-file marker write
#include "foundation/limits.h"     // cbm_max_file_bytes — headers read by the #include lookup
#include "foundation/hash_table.h" // CBMHashTable — crash-supervisor quarantine set
#include "foundation/str_util.h"   // cbm_json_escape — variants file_path
#include "tree_sitter/api.h" // TSParser, TSNode, TSTree, TSInput, TSLanguage, TSPoint, TSParseOptions, TSParseState
#include "foundation/platform.h"
#include "foundation/constants.h"
#include "mimalloc.h" // mi_malloc/mi_calloc/mi_realloc/mi_free/mi_usable_size — bind 3rd-party allocators (#424)
#if defined(CBM_BIND_TS_ALLOCATOR) && CBM_BIND_TS_ALLOCATOR
#include "sqlite3.h" // sqlite3_mem_methods, sqlite3_config, SQLITE_CONFIG_MALLOC — bind sqlite to mimalloc
#endif
#include <limits.h> // INT_MAX
#include <stdint.h> // uint32_t, uint64_t, int64_t
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <time.h> // struct timespec, CLOCK_MONOTONIC

// Atomic counters for profiling parse vs extraction time (nanoseconds).
// Accessed from multiple threads; using _Atomic for safe accumulation.
#include <stdatomic.h>
static _Atomic uint64_t total_parse_ns = 0;
static _Atomic uint64_t total_extract_ns = 0;
static _Atomic uint64_t total_lsp_ns = 0;
static _Atomic uint64_t total_preprocess_ns = 0;
static _Atomic uint64_t total_files_preprocessed = 0;
static _Atomic uint64_t total_files = 0;

// C/C++ preprocessor #define macros are extracted as Macro nodes (#375). On a
// macro-dense codebase (e.g. the Linux kernel: ~2.4M macros, 49% of all nodes)
// this is the dominant extraction cost, so it is gated to the full/advanced
// index modes. Default ON to preserve behavior for direct callers/tests; the
// pipeline sets it from the index mode before extraction. Set once pre-extract,
// read-only during, so a relaxed atomic is sufficient.
static _Atomic int g_extract_macros = 1;
void cbm_set_macro_extraction(int enabled) {
    atomic_store_explicit(&g_extract_macros, enabled ? 1 : 0, memory_order_relaxed);
}
int cbm_macro_extraction_enabled(void) {
    return atomic_load_explicit(&g_extract_macros, memory_order_relaxed);
}

#define NSEC_PER_SEC 1000000000ULL
#define USEC_TO_NSEC 1000ULL
/* Use compat.h's cbm_clock_gettime which accepts CLOCK_MONOTONIC (value
 * varies by platform: 1 on Linux/Windows, 6 on macOS). We pass the
 * platform value via the compat.h fallback. */
#if defined(CLOCK_MONOTONIC)
#define CBM_CLOCK_MONO CLOCK_MONOTONIC
#elif defined(__APPLE__)
#define CBM_CLOCK_MONO 6
#else
#define CBM_CLOCK_MONO 1
#endif

static uint64_t now_ns(void) {
    struct timespec ts;
    cbm_clock_gettime(CBM_CLOCK_MONO, &ts);
    return ((uint64_t)ts.tv_sec * NSEC_PER_SEC) + (uint64_t)ts.tv_nsec;
}

// cbm_get_profile returns accumulated parse/extract times and file count.
void cbm_get_profile(cbm_profile_out_t out) {
    *out.parse_ns = atomic_load(&total_parse_ns);
    *out.extract_ns = atomic_load(&total_extract_ns);
    *out.files = atomic_load(&total_files);
}

uint64_t cbm_get_lsp_ns(void) {
    return atomic_load(&total_lsp_ns);
}

uint64_t cbm_get_preprocess_ns(void) {
    return atomic_load(&total_preprocess_ns);
}

uint64_t cbm_get_files_preprocessed(void) {
    return atomic_load(&total_files_preprocessed);
}

// cbm_reset_profile zeros the profiling counters.
void cbm_reset_profile(void) {
    atomic_store(&total_parse_ns, 0);
    atomic_store(&total_extract_ns, 0);
    atomic_store(&total_lsp_ns, 0);
    atomic_store(&total_preprocess_ns, 0);
    atomic_store(&total_files_preprocessed, 0);
    atomic_store(&total_files, 0);
}

/* New facts use checked allocation and atomic publication; legacy extraction
 * arrays retain their existing contracts. */
static bool py_namespace_nonempty(const char *s) {
    return s && s[0];
}

static bool py_namespace_fact_valid(const CBMPyNamespaceFact *f) {
    if (!f || f->name_count < 0 || (size_t)f->name_count > SIZE_MAX / sizeof(*f->names) ||
        (f->name_count == 0 ? f->names != NULL : f->names == NULL))
        return false;
    bool literal = f->kind == CBM_PY_NS_ALL_SET || f->kind == CBM_PY_NS_ALL_APPEND;
    bool settled = (f->flags & CBM_PY_NS_SETTLED) != 0;
    if (!literal && f->sequence_kind != CBM_PY_NS_SEQUENCE_NONE)
        return false;
    if (f->name_count && !literal && !(settled && f->kind == CBM_PY_NS_IMPORT_STAR))
        return false;
    for (int i = 0; i < f->name_count; i++) {
        if (!f->names[i])
            return false;
    }
    if (f->kind != CBM_PY_NS_OWN_DEF && f->def_kind != CBM_PY_NS_DEF_NONE)
        return false;
    if (settled && !literal && f->kind != CBM_PY_NS_IMPORT_NAME && f->kind != CBM_PY_NS_IMPORT_STAR)
        return false;
    if (f->kind != CBM_PY_NS_IMPORT_MODULE && (f->flags & ~CBM_PY_NS_SETTLED))
        return false;
    if (f->kind != CBM_PY_NS_IMPORT_NAME && f->kind != CBM_PY_NS_IMPORT_STAR && f->relative_level)
        return false;
    bool unknown = f->kind == CBM_PY_NS_SHADOW || f->kind == CBM_PY_NS_UNKNOWN ||
                   f->kind == CBM_PY_NS_ALL_UNKNOWN;
    if (!unknown && f->reason != CBM_PY_NS_REASON_NONE)
        return false;
    switch (f->kind) {
    case CBM_PY_NS_OWN_DEF:
        return py_namespace_nonempty(f->local_name) && !f->module_name && !f->member_name &&
               (f->def_kind == CBM_PY_NS_DEF_FUNCTION || f->def_kind == CBM_PY_NS_DEF_CLASS);
    case CBM_PY_NS_IMPORT_MODULE:
        return py_namespace_nonempty(f->local_name) && py_namespace_nonempty(f->module_name) &&
               !f->member_name && !(f->flags & ~CBM_PY_NS_IMPORT_BINDS_ROOT);
    case CBM_PY_NS_IMPORT_NAME:
    case CBM_PY_NS_IMPORT_STAR:
        if (!f->module_name || (!f->module_name[0] && !f->relative_level))
            return false;
        return f->kind == CBM_PY_NS_IMPORT_NAME
                   ? py_namespace_nonempty(f->local_name) && py_namespace_nonempty(f->member_name)
                   : !f->local_name && !f->member_name;
    case CBM_PY_NS_SHADOW:
        return py_namespace_nonempty(f->local_name) && !f->module_name && !f->member_name &&
               (f->reason == CBM_PY_NS_REASON_VALUE || f->reason == CBM_PY_NS_REASON_DECORATED ||
                f->reason == CBM_PY_NS_REASON_UNPROVEN_CLASS ||
                f->reason == CBM_PY_NS_REASON_UNSUPPORTED);
    case CBM_PY_NS_DELETE:
        return py_namespace_nonempty(f->local_name) && strcmp(f->local_name, "__all__") != 0 &&
               !f->module_name && !f->member_name;
    case CBM_PY_NS_UNKNOWN:
        return !f->local_name && !f->module_name && !f->member_name &&
               (f->reason == CBM_PY_NS_REASON_COMPOUND || f->reason == CBM_PY_NS_REASON_EFFECT ||
                f->reason == CBM_PY_NS_REASON_UNSUPPORTED || f->reason == CBM_PY_NS_REASON_PARSE ||
                f->reason == CBM_PY_NS_REASON_IMPORT);
    case CBM_PY_NS_ALL_UNKNOWN:
        return !f->local_name && !f->module_name && !f->member_name &&
               (f->reason == CBM_PY_NS_REASON_VALUE || f->reason == CBM_PY_NS_REASON_EFFECT ||
                f->reason == CBM_PY_NS_REASON_UNSUPPORTED || f->reason == CBM_PY_NS_REASON_PARSE);
    case CBM_PY_NS_ALL_SET:
    case CBM_PY_NS_ALL_APPEND:
        if (f->local_name || f->module_name || f->member_name ||
            (f->sequence_kind != CBM_PY_NS_SEQUENCE_LIST &&
             f->sequence_kind != CBM_PY_NS_SEQUENCE_TUPLE))
            return false;
        return true;
    case CBM_PY_NS_ALL_DELETE:
        return !f->local_name && !f->module_name && !f->member_name;
    default:
        return false;
    }
}

bool cbm_py_namespace_facts_valid(const CBMPyNamespaceFacts *f) {
    if (!f)
        return false;
    bool empty = !f->items && f->count == 0 && f->cap == 0;
    if (f->version == 0)
        return f->status == CBM_PY_NS_NOT_CAPTURED && f->failure == CBM_PY_NS_FAILURE_NONE && empty;
    if (f->version != CBM_PY_NAMESPACE_FACTS_VERSION || f->language < 0 ||
        f->language >= CBM_LANG_COUNT)
        return false;
    switch (f->status) {
    case CBM_PY_NS_NOT_CAPTURED:
        return empty && f->failure == CBM_PY_NS_FAILURE_NONE;
    case CBM_PY_NS_NOT_APPLICABLE:
        return empty && f->language != CBM_LANG_PYTHON && f->failure == CBM_PY_NS_FAILURE_NONE;
    case CBM_PY_NS_INCOMPLETE:
        return empty && f->failure >= CBM_PY_NS_FAILURE_INVALID_INPUT &&
               f->failure <= CBM_PY_NS_FAILURE_LIMIT;
    case CBM_PY_NS_COMPLETE:
        if (f->language != CBM_LANG_PYTHON || f->failure != CBM_PY_NS_FAILURE_NONE ||
            f->count < 0 || f->cap < f->count || (size_t)f->cap > SIZE_MAX / sizeof(*f->items) ||
            (f->count == 0 ? !empty : f->items == NULL))
            return false;
        for (int i = 0; i < f->count; i++) {
            if (!py_namespace_fact_valid(&f->items[i]))
                return false;
        }
        return true;
    default:
        return false;
    }
}

#ifdef CBM_ENABLE_TEST_SEAMS
static CBM_TLS int py_namespace_copy_left = -1;
void cbm_py_namespace_test_copy_fail_after(int successful_allocations) {
    py_namespace_copy_left = successful_allocations;
}
#endif

static void *py_namespace_copy_alloc(CBMArena *arena, size_t size) {
#ifdef CBM_ENABLE_TEST_SEAMS
    if (py_namespace_copy_left == 0)
        return NULL;
    if (py_namespace_copy_left > 0)
        py_namespace_copy_left--;
#endif
    return cbm_arena_alloc(arena, size);
}

static bool py_namespace_copy_string(CBMArena *arena, const char *source, const char **out) {
    *out = NULL;
    if (!source)
        return true;
    size_t len = strlen(source);
    if (len == SIZE_MAX)
        return false;
    char *copy = py_namespace_copy_alloc(arena, len + 1);
    if (!copy)
        return false;
    memcpy(copy, source, len + 1);
    *out = copy;
    return true;
}

bool cbm_py_namespace_facts_copy(CBMArena *arena, const CBMPyNamespaceFacts *source,
                                 CBMPyNamespaceFacts *out) {
    if (!out || source == out)
        return false;
    CBMPyNamespaceFacts failure = {.version = CBM_PY_NAMESPACE_FACTS_VERSION,
                                   .language = CBM_LANG_PYTHON,
                                   .status = CBM_PY_NS_INCOMPLETE,
                                   .failure = CBM_PY_NS_FAILURE_INVALID_INPUT};
    if (!arena || !cbm_py_namespace_facts_valid(source)) {
        *out = failure;
        return false;
    }
    failure.language = source->language;
    failure.failure = CBM_PY_NS_FAILURE_ALLOCATION;
    CBMPyNamespaceFacts copy = *source;
    copy.items = NULL;
    copy.cap = copy.count;
    if (copy.count) {
        copy.items = py_namespace_copy_alloc(arena, (size_t)copy.count * sizeof(*copy.items));
        if (!copy.items)
            goto failed;
        memcpy(copy.items, source->items, (size_t)copy.count * sizeof(*copy.items));
    }
    for (int i = 0; i < copy.count; i++) {
        const CBMPyNamespaceFact *src = &source->items[i];
        CBMPyNamespaceFact *dst = &copy.items[i];
        if (!py_namespace_copy_string(arena, src->local_name, &dst->local_name) ||
            !py_namespace_copy_string(arena, src->module_name, &dst->module_name) ||
            !py_namespace_copy_string(arena, src->member_name, &dst->member_name))
            goto failed;
        dst->names = NULL;
        if (src->name_count) {
            dst->names =
                py_namespace_copy_alloc(arena, (size_t)src->name_count * sizeof(*dst->names));
            if (!dst->names)
                goto failed;
            for (int j = 0; j < src->name_count; j++) {
                if (!py_namespace_copy_string(arena, src->names[j], &dst->names[j]))
                    goto failed;
            }
        }
    }
    *out = copy;
    return true;
failed:
    *out = failure;
    return false;
}

// --- Growable array push functions ---

#define GROW_ARRAY(arr, arena)                                                                   \
    do {                                                                                         \
        if ((arr)->count >= (arr)->cap) {                                                        \
            int new_cap = (arr)->cap == 0 ? CBM_SZ_32 : (arr)->cap * PAIR_LEN;                   \
            void *new_items = cbm_arena_alloc((arena), (size_t)new_cap * sizeof(*(arr)->items)); \
            if (!new_items)                                                                      \
                return;                                                                          \
            if ((arr)->items && (arr)->count > 0) {                                              \
                memcpy(new_items, (arr)->items, (size_t)(arr)->count * sizeof(*(arr)->items));   \
            }                                                                                    \
            (arr)->items = new_items;                                                            \
            (arr)->cap = new_cap;                                                                \
        }                                                                                        \
    } while (0)

/* A definition name never spans lines. Config extractors hand over a node's
 * whole text — a YAML block key, a Makefile recipe (`endif\n\n$(obj)/x.h`), a
 * ktest .conf directive — and the line break rode into the graph (2026-09-16
 * probe: 8,301 Field nodes on elastic/elasticsearch, 91 kernel nodes). Cut at
 * the first line break and drop trailing blanks; the qualified name carries
 * the same text as its last segment and is cut the same way. */
static const char *cbm_first_line(CBMArena *a, const char *text) {
    if (!text) {
        return text;
    }
    const char *nl = strpbrk(text, "\r\n");
    if (!nl) {
        return text;
    }
    size_t n = (size_t)(nl - text);
    while (n > 0 && (text[n - 1] == ' ' || text[n - 1] == '\t')) {
        n--;
    }
    char *cut = (char *)cbm_arena_alloc(a, n + 1);
    if (!cut) {
        return text;
    }
    memcpy(cut, text, n);
    cut[n] = '\0';
    return cut;
}

/* JS/TS files: a definition named by a literal token is the walker naming a
 * function or variable from an object key or a numeric pattern element —
 * `{}` (1,534 incoming CALLS on microsoft/TypeScript's test baselines), `1`
 * (38 nodes), a quoted string. An identifier starts with a letter, `_`, `$`,
 * `#` (private members) or a non-ASCII byte; anything else is not a name. */
static bool cbm_js_family_path(const char *path) {
    if (!path) {
        return false;
    }
    const char *dot = strrchr(path, '.');
    if (!dot) {
        return false;
    }
    static const char *const exts[] = {".js",  ".mjs", ".cjs", ".jsx", ".ts",
                                       ".mts", ".cts", ".tsx", ".ets", NULL};
    for (int i = 0; exts[i]; i++) {
        if (strcmp(dot, exts[i]) == 0) {
            return true;
        }
    }
    return false;
}

static bool cbm_js_name_is_junk(const char *name) {
    if (!name || !name[0]) {
        return false; /* empty names are handled by the callers' own rules */
    }
    unsigned char c = (unsigned char)name[0];
    bool identifier_start = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' ||
                            c == '$' || c == '#' || c >= 0x80;
    /* Member names JS spells without an identifier start are still names:
     * computed keys (`[Symbol.iterator]`), string-literal keys (`"my-key"`,
     * `'x'`) and escaped identifiers (`А`). Measured on the TypeScript
     * corpus: 1,531 `[…]` members, 97 quoted members, 154 escaped
     * identifiers — all real definitions. What remains ({…} patterns, numeric
     * literals, parenthesised types, `...rest`) is a token, not a name. */
    bool member_key_start = c == '[' || c == '"' || c == '\'' || c == '\\';
    /* #3446: the one synthesized name, of an anonymous `module.exports` function. */
    return !identifier_start && !member_key_start && strcmp(name, CBM_CJS_EXPORTS_NAME) != 0;
}

void cbm_defs_push(CBMDefArray *arr, CBMArena *a, CBMDefinition def) {
    def.name = cbm_first_line(a, def.name);
    def.qualified_name = cbm_first_line(a, def.qualified_name);
    if (cbm_js_family_path(def.file_path) && cbm_js_name_is_junk(def.name)) {
        return;
    }
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = def;
}

void cbm_calls_push(CBMCallArray *arr, CBMArena *a, CBMCall call) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = call;
}

void cbm_vb_call_receiver_push(CBMVbCallReceiverArray *arr, CBMArena *a, uint32_t call_index,
                               const char *receiver_type) {
    if (!receiver_type) {
        return;
    }
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = (CBMVbCallReceiver){call_index, receiver_type};
}

const char *cbm_vb_call_receiver_type(const CBMFileResult *result, int call_index) {
    if (!result || call_index < 0) {
        return NULL;
    }
    int lo = 0;
    int hi = result->vb_call_receivers.count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        uint32_t have = result->vb_call_receivers.items[mid].call_index;
        if (have == (uint32_t)call_index) {
            return result->vb_call_receivers.items[mid].receiver_type;
        }
        if (have < (uint32_t)call_index) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return NULL;
}

void cbm_call_url_ref_push(CBMCallUrlRefArray *arr, CBMArena *a, uint32_t call_index,
                           const char *url) {
    if (!url) {
        return;
    }
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = (CBMCallUrlRef){call_index, url};
}

const char *cbm_call_url_ref(const CBMFileResult *result, int call_index) {
    int lo = 0;
    int hi = result && call_index >= 0 ? result->call_url_refs.count - 1 : -1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        const CBMCallUrlRef *ref = &result->call_url_refs.items[mid];
        if (ref->call_index == (uint32_t)call_index) {
            return ref->url;
        }
        if (ref->call_index < (uint32_t)call_index) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return NULL;
}

void cbm_vb_usage_member_push(CBMVbUsageMemberArray *arr, CBMArena *a, uint32_t usage_index,
                              const char *receiver, const char *receiver_type) {
    if (!receiver && !receiver_type) {
        return;
    }
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] =
        (CBMVbUsageMember){usage_index, {.receiver = receiver, .receiver_type = receiver_type}};
}

void cbm_vb_rw_member_push(CBMVbRwMemberArray *arr, CBMArena *a, uint32_t rw_index,
                           const char *receiver, const char *receiver_type) {
    if (!receiver && !receiver_type) {
        return;
    }
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] =
        (CBMVbRwMember){rw_index, {.receiver = receiver, .receiver_type = receiver_type}};
}

/* Binary search over a side array's increasing record indices. */
const CBMVbUsageMember *cbm_vb_usage_member(const CBMFileResult *result, int usage_index) {
    if (!result || usage_index < 0) {
        return NULL;
    }
    int lo = 0;
    int hi = result->vb_usage_members.count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        uint32_t have = result->vb_usage_members.items[mid].usage_index;
        if (have == (uint32_t)usage_index) {
            return &result->vb_usage_members.items[mid];
        }
        if (have < (uint32_t)usage_index) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return NULL;
}

const CBMVbRwMember *cbm_vb_rw_member(const CBMFileResult *result, int rw_index) {
    if (!result || rw_index < 0) {
        return NULL;
    }
    int lo = 0;
    int hi = result->vb_rw_members.count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        uint32_t have = result->vb_rw_members.items[mid].rw_index;
        if (have == (uint32_t)rw_index) {
            return &result->vb_rw_members.items[mid];
        }
        if (have < (uint32_t)rw_index) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return NULL;
}

void cbm_imports_push(CBMImportArray *arr, CBMArena *a, CBMImport imp) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = imp;
}

void cbm_scope_events_push(CBMScopeEventArray *arr, CBMArena *a, CBMScopeEvent ev) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ev;
}

bool cbm_imports_local_span_binds_runtime_name(const CBMImportArray *imports, const char *name,
                                               size_t len) {
    if (!imports || !name) {
        return true;
    }
    bool seen = false;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (!imp->local_name || strncmp(imp->local_name, name, len) != 0 ||
            imp->local_name[len] != '\0') {
            continue;
        }
        if (cbm_import_binds_runtime_name(imp)) {
            return true;
        }
        seen = true;
    }
    return !seen;
}

bool cbm_imports_local_binds_runtime_name(const CBMImportArray *imports, const char *local_name) {
    return !local_name ||
           cbm_imports_local_span_binds_runtime_name(imports, local_name, strlen(local_name));
}

void cbm_usages_push(CBMUsageArray *arr, CBMArena *a, CBMUsage usage) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = usage;
}

void cbm_throws_push(CBMThrowArray *arr, CBMArena *a, CBMThrow thr) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = thr;
}

void cbm_rw_push(CBMRWArray *arr, CBMArena *a, CBMReadWrite rw) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = rw;
}

void cbm_typerefs_push(CBMTypeRefArray *arr, CBMArena *a, CBMTypeRef tr) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = tr;
}

void cbm_envaccess_push(CBMEnvAccessArray *arr, CBMArena *a, CBMEnvAccess ea) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ea;
}

void cbm_typeassign_push(CBMTypeAssignArray *arr, CBMArena *a, CBMTypeAssign ta) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ta;
}

void cbm_fieldtype_push(CBMFieldTypeArray *arr, CBMArena *a, CBMFieldType ft) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ft;
}

void cbm_stringref_push(CBMStringRefArray *arr, CBMArena *a, CBMStringRef sr) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = sr;
}

void cbm_infrabinding_push(CBMInfraBindingArray *arr, CBMArena *a, CBMInfraBinding ib) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ib;
}

void cbm_k8sfact_push(CBMK8sFactArray *arr, CBMArena *a, CBMK8sFact f) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = f;
}

void cbm_impltrait_push(CBMImplTraitArray *arr, CBMArena *a, CBMImplTrait it) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = it;
}

void cbm_resolvedcall_push(CBMResolvedCallArray *arr, CBMArena *a, CBMResolvedCall rc) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = rc;
}

void cbm_channels_push(CBMChannelArray *arr, CBMArena *a, CBMChannel ch) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = ch;
}

void cbm_diagram_arrows_push(CBMDiagramArrowArray *arr, CBMArena *a, CBMDiagramArrow da) {
    GROW_ARRAY(arr, a);
    arr->items[arr->count++] = da;
}

// --- String input reader (for parse_with_options) ---

typedef struct {
    const char *string;
    uint32_t length;
    /* #2078: serve one "\n" at offset `length` -- see cbm_parse_source. */
    bool virtual_newline;
    bool has_nul;
} CBMStringInput;

static const char *cbm_string_read(void *payload, uint32_t byte, TSPoint point,
                                   uint32_t *bytes_read) {
    (void)point;
    CBMStringInput *self = (CBMStringInput *)payload;
    if (byte >= self->length) {
        if (self->virtual_newline && byte == self->length) {
            *bytes_read = 1;
            return "\n";
        }
        *bytes_read = 0;
        return "";
    }
    const char *chunk = self->string + byte;
    uint32_t remaining = self->length - byte;
    if (self->has_nul) {
        if (*chunk == '\0') {
            *bytes_read = 1;
            return "\x01";
        }
        const char *nul = memchr(chunk, '\0', remaining);
        if (nul) {
            remaining = (uint32_t)(nul - chunk);
        }
    }
    *bytes_read = remaining;
    return chunk;
}

/* Where the parser stands after reading all `len` real bytes. */
static TSPoint cbm_source_end_point(const char *source, uint32_t len) {
    TSPoint end = {0, 0};
    const char *p = source;
    const char *stop = source + len;
    const char *nl;
    while (p < stop && (nl = memchr(p, '\n', (size_t)(stop - p))) != NULL) {
        end.row++;
        p = nl + 1;
    }
    end.column = (uint32_t)(stop - p);
    return end;
}

/* #2078: parse every file as if its last line were terminated.
 *
 * Many grammars treat the line terminator as part of the construct it ends --
 * a markdown fence, heading or list marker, a Makefile recipe, a Dockerfile
 * instruction. A file whose last byte is not "\n" leaves that construct
 * unterminated: at best a zero-width MISSING token (#1610/#1746 excuse those at
 * EOF), at worst a WIDTH-BEARING error that costs the whole last line or, for a
 * one-line file, the whole file, and sometimes a silent loss (an unterminated
 * markdown heading produced no Section and no flag). The same bytes plus one
 * "\n" parse clean, so the absent newline is supplied instead of excused.
 *
 * The parser reads one virtual "\n" past EOF; afterwards a single tree edit
 * deletes it again. tree-sitter's own edit arithmetic then clamps every node
 * that reached into the virtual byte back to the real end -- byte offsets AND
 * row/column points -- so every consumer (def line ranges, node text, call
 * byte spans, parse-coverage ranges, the retained tree the LSP passes reuse)
 * sees only real bytes and real lines; nothing downstream needs to know. The
 * caller's buffer is never copied or written.
 *
 * A file that is empty or already ends in "\n" is parsed exactly as before. */
TSTree *cbm_parse_source(TSParser *parser, const char *source, uint32_t source_len,
                         TSParseOptions opts) {
    CBMStringInput input = {source, source_len, source_len > 0 && source[source_len - 1] != '\n',
                            source_len > 0 && memchr(source, '\0', source_len) != NULL};
    TSInput ts_input = {&input, cbm_string_read, TSInputEncodingUTF8, NULL};
    TSTree *tree = ts_parser_parse_with_options(parser, NULL, ts_input, opts);
    if (tree && input.virtual_newline) {
        TSPoint end = cbm_source_end_point(source, source_len);
        TSInputEdit drop_virtual_newline = {
            .start_byte = source_len,
            .old_end_byte = source_len + 1,
            .new_end_byte = source_len,
            .start_point = end,
            .old_end_point = {end.row + 1, 0},
            .new_end_point = end,
        };
        ts_tree_edit(tree, &drop_virtual_newline);
    }
    return tree;
}

// --- Parse timeout callback ---

/* Budget for the tree-sitter progress callback. The PRIMARY gate is per-thread
 * CPU time: a worker descheduled under CI contention burns WALL time but not
 * CPU, so a starved-but-parseable file must NOT be abandoned merely because the
 * 5 s budget elapsed in wall-clock against near-zero CPU. That false "parse
 * timeout" silently dropped a file's defs and, with them, every cross-file edge
 * those defs anchored (e.g. a Celery.send_task definition backing an ASYNC_CALLS
 * edge). A generous WALL ceiling stays as a backstop so a genuinely
 * stuck/spinning parse still terminates in bounded time. */
#define CBM_PARSE_WALL_CEILING_FACTOR 12ULL /* ~60 s ceiling for the 5 s CPU budget */
/* The unified walk has NO budget: it walks every node of every file.
 *
 * It used to stop on a thread-CPU deadline, which made the GRAPH a function of
 * how fast the machine happened to be running. Two indexes of the same C#
 * corpus, same machine, minutes apart, stopped the walk of
 * src/tests/JIT/jit64/opt/cse/hugeSimpleExpr1.cs at node 2,660,352 and at node
 * 2,574,336 (measured 2026-09-19). That file's tail is all field assignments,
 * so the two runs disagreed by 10 WRITES edges: a graph that differed run to
 * run for a reason no user could see or reproduce. A budget in NODES would at
 * least have been reproducible, but it still answers "what is in this repo?"
 * with "depends how much we felt like reading" — so there is no budget at all.
 * Everything the walk does is a pure function of the tree, and now so is when
 * it stops: at the end.
 *
 * What the deadline was protecting against is real and is handled where it
 * belongs — in the cost per node, not in a clock. Generated blobs (2.7-8.2 M
 * node trees) used to cost 18-48 us per node because usage stamping called
 * ts_node_parent, which descends from the root; the walk now carries its own
 * parent chain, so a deep tree costs what a shallow one does.
 *
 * CBM_WALK_MAX_NODES reinstates a budget for an operator who needs one
 * (0 = the default, no budget). */
#define CBM_WALK_MAX_NODES_DEFAULT 0u

/* Read fresh each call, like cbm_max_file_bytes: cheap next to a file walk, and
 * no memoized copy to go stale between runs in the same process. */
static uint32_t cbm_walk_max_nodes(void) {
    const char *raw = getenv("CBM_WALK_MAX_NODES");
    if (raw && raw[0]) {
        errno = 0;
        char *end = NULL;
        unsigned long v = strtoul(raw, &end, 10);
        if (errno == 0 && end != raw && *end == '\0' && v <= UINT32_MAX) {
            return (uint32_t)v; /* 0 is a legitimate choice: no budget */
        }
        /* Unparseable / out-of-range → the default, never an accidental 0. */
    }
    return CBM_WALK_MAX_NODES_DEFAULT;
}

typedef struct {
    uint64_t cpu_deadline_ns; // trip once this thread's CPU time passes it
    uint64_t wall_ceiling_ns; // hard wall backstop for a spinning/stuck parse
    /* Set by the callback when IT ended the parse. ts_parser_parse_with_options
     * returns NULL for several reasons and the budget is only one of them, but
     * the failure used to be reported as "parse timeout" whenever a budget was
     * configured at all. A 7-line .properties file was accused of timing out
     * (2026-09-19); whatever really happened to it, saying "timeout" sent the
     * next reader looking at the clock. */
    bool tripped;
} CBMParseBudget;

#ifdef CBM_ENABLE_TEST_SEAMS
/* Deterministic RED-repro seam (armed by CBM_TEST_WALL_STALL_ON in
 * cbm_extract_file_ex): when set, the timeout callback reads the WALL clock this
 * many ns ahead of reality while CPU time is untouched — emulating a worker
 * descheduled long enough for the old wall-only budget to elapse against
 * near-zero CPU. With the CPU-time budget the parse still completes; a wall-only
 * / tight-ceiling budget drops the file. Thread-local so it cannot leak across
 * worker threads. Compiled only into seam-enabled test artifacts. */
static CBM_TLS uint64_t tl_parse_wall_seam_offset_ns = 0;
#endif

/* tree-sitter's TSProgressCallback mandates a non-const TSParseState*; a const
 * parameter here would not match the opts.progress_callback assignment below. */
// cppcheck-suppress constParameterCallback
static bool cbm_timeout_cb(TSParseState *state) {
    CBMParseBudget *budget = (CBMParseBudget *)state->payload;
    uint64_t wall = now_ns();
#ifdef CBM_ENABLE_TEST_SEAMS
    wall += tl_parse_wall_seam_offset_ns;
#endif
    bool over =
        cbm_thread_cpu_time_ns() > budget->cpu_deadline_ns || wall > budget->wall_ceiling_ns;
    if (over) {
        budget->tripped = true; /* so a NULL tree can name its real cause */
    }
    return over;
}

// --- Thread-local parser pool ---
// TSParser is not thread-safe, but can be reused across files on the same thread.
// We keep one parser per thread, and just switch language as needed.
// This avoids ~70K ts_parser_new()/ts_parser_delete() cycles on large repos.

static CBM_TLS TSParser *tl_parser = NULL;
static CBM_TLS CBMLanguage tl_parser_lang = CBM_LANG_COUNT; // invalid sentinel

// Get or create a thread-local parser configured for the given language.
static TSParser *get_thread_parser(const TSLanguage *ts_lang, CBMLanguage lang) {
    if (!tl_parser) {
        tl_parser = ts_parser_new();
        if (!tl_parser) {
            return NULL;
        }
        tl_parser_lang = CBM_LANG_COUNT;
    }
    if (tl_parser_lang != lang) {
        ts_parser_set_language(tl_parser, ts_lang);
        tl_parser_lang = lang;
    }
    return tl_parser;
}

// --- Allocator binding (defense-in-depth, #424) ---

/* Bind tree-sitter and sqlite3 to mimalloc explicitly so a correct
 * binary does NOT depend on the fragile MI_OVERRIDE symbol override. Under
 * MI_OVERRIDE=1 — particularly the Windows static-MinGW link with
 * --allow-multiple-definition — `malloc`/`free` can resolve to DIFFERENT
 * allocators (mimalloc vs the CRT) inside third-party libs, so a block
 * allocated by mimalloc gets freed by the CRT (or vice-versa), corrupting the
 * heap freelist (#424). Binding each library through one explicit allocator
 * eliminates that mismatch class generically, on every platform.
 *
 * Guarded to the production build (CBM_BIND_TS_ALLOCATOR=1, which CFLAGS_PROD
 * defines alongside MI_OVERRIDE=1). The test build is CRT + ASan, where binding
 * to mimalloc would mismatch ASan/CRT frees — there these binds compile to
 * no-ops and the build stays unchanged. */

/* SQLite on a dedicated mimalloc heap per thread: ON only in the index worker,
 * whose default heap holds the graph (SQLite churn on that heap paid a page
 * walk per allocation: 132 s vs 9.7 s on the kernel's coverage publish). OFF
 * everywhere else: the daemon runs a thread per connection, and a heap
 * created per such thread pins every SQLite block the shared connection
 * keeps (page cache, statement cache) to pages nobody's heap owns any more --
 * the Linux soak grew 180 KB per query, 11 -> 144 MB in ten minutes, where
 * the default thread heap had been flat (2026-09-14). */
static _Atomic int g_sqlite_dedicated_heap;

void cbm_sqlite_dedicated_heap(bool on) {
    atomic_store_explicit(&g_sqlite_dedicated_heap, on ? 1 : 0, memory_order_relaxed);
}

#if defined(CBM_BIND_TS_ALLOCATOR) && CBM_BIND_TS_ALLOCATOR
#include <assert.h>

/* sqlite3 mem methods backed by mimalloc. sqlite's xMalloc/xRealloc/xSize use
 * `int` sizes; wrap with size_t casts. xRoundup rounds to an 8-byte boundary
 * (sqlite requires 8-byte-aligned roundup, and mimalloc honors that alignment).
 * Field order matches struct sqlite3_mem_methods exactly:
 * xMalloc, xFree, xRealloc, xSize, xRoundup, xInit, xShutdown, pAppData. */
/* Profiled: these bindings bypass the malloc interposer entirely, so without a
 * hook here the biggest per-request allocations in the process — SQLite's page
 * cache and its query working set — are invisible to the attribution profile
 * (#581). */
/* SQLite allocates from a mimalloc heap of its own, one per thread. Its page
 * queues then hold SQLite blocks only. Sharing the thread's default heap with
 * the graph -- 40M+ blocks, millions of pages once the graph moved onto the
 * core -- made every statement-journal chunk of the coverage publish step pay
 * a walk over the graph's pages: 132 s on the kernel where v0.10.8, whose
 * graph lived outside mimalloc, took 9.7 s (sampled 2026-09-14). mi_free
 * works across heaps, so xFree and cross-thread frees are unchanged; a
 * thread's heap is released with the thread. */
static _Thread_local mi_heap_t *tl_sqlite_heap;

/* NULL = the calling thread's default heap (mi_malloc); see the switch above. */
static mi_heap_t *sqlite_heap(void) {
    if (!atomic_load_explicit(&g_sqlite_dedicated_heap, memory_order_relaxed)) {
        return NULL;
    }
    if (!tl_sqlite_heap) {
        tl_sqlite_heap = mi_heap_new();
    }
    return tl_sqlite_heap;
}

#if defined(CBM_MEMWASTE) && CBM_MEMWASTE
#define BOUND_ALLOC(block, n, flags)                                                             \
    do {                                                                                         \
        if ((block) && cbm_memev_enabled()) {                                                    \
            cbm_memev_alloc_ex((block), (n), mi_usable_size(block), __builtin_return_address(0), \
                               (unsigned)(flags));                                               \
        }                                                                                        \
    } while (0)
#define BOUND_REALLOC(old_block, grown, n)                                      \
    do {                                                                        \
        if ((grown) && cbm_memev_enabled()) {                                   \
            cbm_memev_realloc((old_block), (grown), (n), mi_usable_size(grown), \
                              __builtin_return_address(0));                     \
        }                                                                       \
    } while (0)
#define BOUND_FREE(block) cbm_memev_free(block)
#else
#define BOUND_ALLOC(block, n, flags) ((void)0)
#define BOUND_REALLOC(old_block, grown, n) ((void)0)
#define BOUND_FREE(block) ((void)0)
#endif

static void *cbm_sqlite_malloc(int n) {
    mi_heap_t *heap = sqlite_heap();
    void *block = heap ? mi_heap_malloc(heap, (size_t)n) : mi_malloc((size_t)n);
    if (block) {
        cbm_mem_class_add_external(CBM_MEM_CLASS_STORE, mi_usable_size(block));
    }
    BOUND_ALLOC(block, (size_t)n, 0);
    return block;
}
static void cbm_sqlite_free(void *p) {
    if (p) {
        cbm_mem_class_remove_external(CBM_MEM_CLASS_STORE, mi_usable_size(p));
        BOUND_FREE(p);
    }
    mi_free(p);
}
static void *cbm_sqlite_realloc(void *p, int n) {
    size_t old_size = p ? mi_usable_size(p) : 0;
    mi_heap_t *heap = sqlite_heap();
    CBM_MEMEV_BACKING(1);
    void *grown = heap ? mi_heap_realloc(heap, p, (size_t)n) : mi_realloc(p, (size_t)n);
    CBM_MEMEV_BACKING(-1);
    if (grown) {
        cbm_mem_class_remove_external(CBM_MEM_CLASS_STORE, old_size);
        cbm_mem_class_add_external(CBM_MEM_CLASS_STORE, mi_usable_size(grown));
    }
    BOUND_REALLOC(p, grown, (size_t)n);
    return grown;
}
static int cbm_sqlite_size(void *p) {
    return (int)mi_usable_size(p);
}
static int cbm_sqlite_roundup(int n) {
    return (n + 7) & ~7; /* round up to 8-byte boundary */
}
/* Same reasoning as the sqlite bindings: tree-sitter allocates its parse trees
 * through these, and they too skip the interposer. */
static void *cbm_ts_malloc(size_t n) {
    void *block = mi_malloc(n);
    if (block) {
        cbm_mem_class_add_external(CBM_MEM_CLASS_TS_TREE, mi_usable_size(block));
    }
    BOUND_ALLOC(block, n, 0);
    return block;
}
static void *cbm_ts_calloc(size_t count, size_t size) {
    void *block = mi_calloc(count, size);
    if (block) {
        cbm_mem_class_add_external(CBM_MEM_CLASS_TS_TREE, mi_usable_size(block));
    }
    BOUND_ALLOC(block, count * size, CBM_MEMEV_ZEROED);
    return block;
}
static void *cbm_ts_realloc(void *p, size_t n) {
    size_t old_size = p ? mi_usable_size(p) : 0;
    CBM_MEMEV_BACKING(1);
    void *grown = mi_realloc(p, n);
    CBM_MEMEV_BACKING(-1);
    if (grown) {
        cbm_mem_class_remove_external(CBM_MEM_CLASS_TS_TREE, old_size);
        cbm_mem_class_add_external(CBM_MEM_CLASS_TS_TREE, mi_usable_size(grown));
    }
    BOUND_REALLOC(p, grown, n);
    return grown;
}
static void cbm_ts_free(void *p) {
    if (p) {
        cbm_mem_class_remove_external(CBM_MEM_CLASS_TS_TREE, mi_usable_size(p));
        BOUND_FREE(p);
    }
    mi_free(p);
}

static int cbm_sqlite_meminit(void *appdata) {
    (void)appdata;
    return SQLITE_OK;
}
static void cbm_sqlite_memshutdown(void *appdata) {
    (void)appdata;
}
#endif /* CBM_BIND_TS_ALLOCATOR */

void cbm_alloc_init(void) {
#if defined(CBM_BIND_TS_ALLOCATOR) && CBM_BIND_TS_ALLOCATOR
    static int alloc_bound = 0; /* single-threaded startup; plain int is fine */
    if (alloc_bound) {
        return;
    }
    alloc_bound = 1;

    /* tree-sitter runtime (was previously bound in cbm_init; consolidated here). */
    ts_set_allocator(cbm_ts_malloc, cbm_ts_calloc, cbm_ts_realloc, cbm_ts_free);

    /* sqlite3. SQLITE_CONFIG_MALLOC MUST run before sqlite3_initialize / the
     * first sqlite3_open* — otherwise sqlite3_config returns SQLITE_MISUSE
     * silently and the binding is ignored. cbm_alloc_init() runs as the very
     * first statement of main(), before cbm_mcp_server_new → cbm_store_open*. */
    static sqlite3_mem_methods cbm_sqlite_mem = {
        cbm_sqlite_malloc,      /* xMalloc */
        cbm_sqlite_free,        /* xFree */
        cbm_sqlite_realloc,     /* xRealloc */
        cbm_sqlite_size,        /* xSize */
        cbm_sqlite_roundup,     /* xRoundup */
        cbm_sqlite_meminit,     /* xInit */
        cbm_sqlite_memshutdown, /* xShutdown */
        NULL,                   /* pAppData */
    };
    int sqlite_rc = sqlite3_config(SQLITE_CONFIG_MALLOC, &cbm_sqlite_mem);
    assert(sqlite_rc == SQLITE_OK && "SQLITE_CONFIG_MALLOC must run before sqlite3_initialize");
    (void)sqlite_rc;
#endif /* CBM_BIND_TS_ALLOCATOR */
}

// --- Init/Shutdown ---

static int cbm_initialized = 0;

int cbm_init(void) {
    if (cbm_initialized) {
        return 0;
    }
    enum { CBM_INIT_DONE = 1 };
    cbm_initialized = CBM_INIT_DONE;
    /* Defense-in-depth allocator binds (idempotent). main() calls cbm_alloc_init
     * first; this covers non-main entry points (pipeline passes call cbm_init).
     * For sqlite the SQLITE_CONFIG_MALLOC bind only takes effect if it runs
     * before sqlite initializes — main() guarantees that ordering; here it is a
     * best-effort idempotent re-assert for paths that never hit main(). */
    cbm_alloc_init();
    return 0;
}

void cbm_reset_thread_parser(void) {
    // Release parser's internal slab-allocated subtrees (stack, cached token).
    // Must be called BEFORE cbm_slab_reset_thread() to avoid corrupting
    // live slab chunks that the parser still references.
    if (tl_parser) {
        ts_parser_reset(tl_parser);
    }
}

enum { FIELD_CACHE_SLOTS = 512, FIELD_NAME_CACHED_MAX = 31 };
typedef struct {
    const TSLanguage *lang;
    uint32_t len;
    TSFieldId id;
    char name[FIELD_NAME_CACHED_MAX + 1];
} field_id_slot_t;
/* On the HEAP behind a thread-local pointer, not a thread-local array: glibc
 * takes the static TLS block out of each thread's stack allocation, so a 24 KB
 * array here is 24 KB every thread must fit — and the threads that ask for a
 * small stack (the 64 KB parent-death watchdog) then fail to start at all,
 * with EINVAL surfacing nowhere near the growth that caused it. See
 * cbm_thread_create's fallback for the other half of that lesson. */
static CBM_TLS field_id_slot_t *tl_field_ids;

static field_id_slot_t *field_cache(void) {
    if (!tl_field_ids) {
        tl_field_ids = cbm_calloc(CBM_MEM_CLASS_OTHER, FIELD_CACHE_SLOTS * sizeof(field_id_slot_t));
    }
    return tl_field_ids;
}

static void cbm_ts_field_cache_release_thread(void) {
    cbm_free(CBM_MEM_CLASS_OTHER, tl_field_ids);
    tl_field_ids = NULL;
}

TSNode cbm_ts_child_by_field_name(TSNode node, const char *name, uint32_t name_length) {
    if (!name || name_length == 0 || name_length > FIELD_NAME_CACHED_MAX || ts_node_is_null(node)) {
        return (ts_node_child_by_field_name)(node, name, name_length); /* the real one */
    }
    field_id_slot_t *cache = field_cache();
    if (!cache) {
        return (ts_node_child_by_field_name)(node, name, name_length); /* uncached, still correct */
    }
    const TSLanguage *lang = ts_node_language(node);
    uint64_t h = 0xcbf29ce484222325ULL ^ (uint64_t)(uintptr_t)lang;
    for (uint32_t i = 0; i < name_length; i++) {
        h ^= (uint8_t)name[i];
        h *= 0x100000001b3ULL;
    }
    field_id_slot_t *slot = &cache[h & (FIELD_CACHE_SLOTS - 1)];
    if (slot->lang != lang || slot->len != name_length ||
        memcmp(slot->name, name, name_length) != 0) {
        /* The content is compared, never just the pointer: callers also pass
         * names built in reused buffers. */
        slot->id = ts_language_field_id_for_name(lang, name, name_length);
        slot->lang = lang;
        slot->len = name_length;
        memcpy(slot->name, name, name_length);
    }
    return ts_node_child_by_field_id(node, slot->id);
}

static CBM_TLS TSTreeCursor tl_cursor;
static CBM_TLS bool tl_cursor_live = false;

TSTreeCursor *cbm_thread_cursor(TSNode node) {
    if (tl_cursor_live) {
        ts_tree_cursor_reset(&tl_cursor, node);
    } else {
        tl_cursor = ts_tree_cursor_new(node);
        tl_cursor_live = true;
    }
    return &tl_cursor;
}

/* Per-depth cursors for recursive walks (cbm_cursor_acquire). A walk at depth d
 * holds slot d while it recurses into depth d + 1; the LSP call walkers used to
 * create and delete a cursor at EVERY node -- 49.8 M cursor stacks on the Go
 * corpus (waste sanitizer, 2026-09-17). Deeper than the pool: private cursors. */
enum { CURSOR_POOL_DEPTH = 128 };
/* Heap-backed for the same reason as the field cache: 4 KB of cursors plus
 * their state in static TLS is 4 KB charged to every thread in the image, and
 * it is the kind of growth that makes a small-stack thread refuse to start. */
typedef struct {
    TSTreeCursor cursors[CURSOR_POOL_DEPTH];
    uint8_t state[CURSOR_POOL_DEPTH]; /* bit0 live, bit1 busy */
} cursor_pool_t;
static CBM_TLS cursor_pool_t *tl_cursor_pool;
enum { CURSOR_LIVE = 1, CURSOR_BUSY = 2 };

TSTreeCursor *cbm_cursor_acquire(cbm_cursor_lease_t *lease, int depth, TSNode node) {
    if (!tl_cursor_pool) {
        tl_cursor_pool = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(cursor_pool_t));
    }
    cursor_pool_t *pool = tl_cursor_pool;
    if (pool && depth >= 0 && depth < CURSOR_POOL_DEPTH && !(pool->state[depth] & CURSOR_BUSY)) {
        if (pool->state[depth] & CURSOR_LIVE) {
            ts_tree_cursor_reset(&pool->cursors[depth], node);
        } else {
            pool->cursors[depth] = ts_tree_cursor_new(node);
        }
        pool->state[depth] = CURSOR_LIVE | CURSOR_BUSY;
        lease->slot = depth;
        lease->cursor = &pool->cursors[depth];
        return lease->cursor;
    }
    /* No pool (or the slot is taken): a private cursor is always correct. */
    lease->private_cursor = ts_tree_cursor_new(node);
    lease->slot = -1;
    lease->cursor = &lease->private_cursor;
    return lease->cursor;
}

void cbm_cursor_release(cbm_cursor_lease_t *lease) {
    if (lease->slot < 0) {
        ts_tree_cursor_delete(&lease->private_cursor);
    } else if (tl_cursor_pool) {
        tl_cursor_pool->state[lease->slot] &= (uint8_t)~CURSOR_BUSY;
    }
    lease->cursor = NULL;
}

void cbm_destroy_thread_parser(void) {
    // Full cleanup: delete the parser. Call on worker thread exit.
    if (tl_parser) {
        ts_parser_delete(tl_parser);
        tl_parser = NULL;
        tl_parser_lang = CBM_LANG_COUNT;
    }
    if (tl_cursor_live) {
        ts_tree_cursor_delete(&tl_cursor);
        tl_cursor_live = false;
    }
    if (tl_cursor_pool) {
        bool busy = false;
        for (int d = 0; d < CURSOR_POOL_DEPTH; d++) {
            /* a busy slot belongs to a walk still on this stack: leave it */
            if (tl_cursor_pool->state[d] == CURSOR_LIVE) {
                ts_tree_cursor_delete(&tl_cursor_pool->cursors[d]);
                tl_cursor_pool->state[d] = 0;
            } else if (tl_cursor_pool->state[d] & CURSOR_BUSY) {
                busy = true;
            }
        }
        /* Outstanding leases point INTO this block, so it is only released once
         * no walk still holds a slot. */
        if (!busy) {
            cbm_free(CBM_MEM_CLASS_OTHER, tl_cursor_pool);
            tl_cursor_pool = NULL;
        }
    }
    cbm_ts_field_cache_release_thread();
}

void cbm_shutdown(void) {
    // Clean up thread-local parser for the calling thread.
    // Note: other threads' TLS parsers are freed when those threads exit.
    cbm_destroy_thread_parser();
    cbm_initialized = 0;
}

// --- Bottleneck call-name classification (language-agnostic heuristics) ---

// Case-insensitive equality for short callee names.
static bool name_ieq(const char *a, const char *b) {
    for (; *a && *b; a++, b++) {
        if (tolower((unsigned char)*a) != tolower((unsigned char)*b)) {
            return false;
        }
    }
    return *a == '\0' && *b == '\0';
}

static bool name_in_set(const char *name, const char *const *set) {
    for (const char *const *s = set; *s; s++) {
        if (name_ieq(name, *s)) {
            return true;
        }
    }
    return false;
}

// Linear-scan / membership calls: a hit inside a loop is the textbook hidden
// O(n^2) (cf. Olivo et al., PLDI'15) that syntactic loop-depth alone misses.
static bool is_linear_scan_name(const char *n) {
    static const char *const set[] = {"find",    "indexof",   "contains", "includes", "search",
                                      "lookup",  "strstr",    "strchr",   "strrchr",  "memchr",
                                      "find_if", "findindex", "count",    "index",    NULL};
    return name_in_set(n, set);
}

// Allocation / growable-append calls: repeated inside a loop is the classic
// accidental reallocation / string-concat O(n^2). Names are deliberately
// conservative; meaningless in some languages → simply never matches there.
static bool is_alloc_name(const char *n) {
    static const char *const set[] = {"malloc",  "calloc",    "realloc",      "strdup", "strndup",
                                      "append",  "push_back", "emplace_back", "concat", "strcat",
                                      "strncat", "push",      "pushback",     NULL};
    return name_in_set(n, set);
}

static bool name_is_span(const char *name, const char *s, size_t len) {
    return strlen(name) == len && strncmp(s, name, len) == 0;
}

static bool span_in_set(const char *s, size_t len, const char *const *set) {
    for (; *set; set++) {
        if (name_is_span(*set, s, len)) {
            return true;
        }
    }
    return false;
}

static bool span_ends_with(const char *s, size_t len, const char *suffix) {
    size_t n = strlen(suffix);
    return len >= n && strncmp(s + len - n, suffix, n) == 0;
}

// The identifier that ends just before `end` in `text` ("objects" for the '.'
// before "get" in "Model.objects.get"). Its length is 0 when a call result or a
// subscript stands there, so only the first call of a method chain has one.
static size_t segment_before(const char *text, const char *end, const char **out) {
    const char *p = end;
    while (p > text && (isalnum((unsigned char)p[-1]) || p[-1] == '_')) {
        p--;
    }
    *out = p;
    return (size_t)(end - p);
}

// Whether a call starts an ORM query, judged by its receiver together with the
// method: `get`, `filter` and `execute` alone name far too much. Known are
// Django managers and querysets, SQLAlchemy sessions, Prisma clients, and the
// finders of model classes and repositories (Sequelize, Mongoose, TypeORM,
// Spring Data). Case-sensitive, as these names are.
static bool is_orm_call(const CBMCall *c) {
    static const char *const queryset[] = {"aggregate",
                                           "all",
                                           "annotate",
                                           "bulk_create",
                                           "bulk_update",
                                           "count",
                                           "create",
                                           "distinct",
                                           "exclude",
                                           "exists",
                                           "filter",
                                           "first",
                                           "get",
                                           "get_or_create",
                                           "in_bulk",
                                           "last",
                                           "only",
                                           "order_by",
                                           "prefetch_related",
                                           "raw",
                                           "select_related",
                                           "update_or_create",
                                           "values",
                                           "values_list",
                                           NULL};
    static const char *const querysets[] = {"qs", "queryset", NULL};
    static const char *const model_vars[] = {"cls", "model", NULL};
    static const char *const session[] = {"execute", "query",          "scalar", "scalars",
                                          "stream",  "stream_scalars", NULL};
    static const char *const prisma[] = {"aggregate",
                                         "count",
                                         "create",
                                         "createMany",
                                         "delete",
                                         "deleteMany",
                                         "findFirst",
                                         "findFirstOrThrow",
                                         "findMany",
                                         "findUnique",
                                         "findUniqueOrThrow",
                                         "groupBy",
                                         "update",
                                         "updateMany",
                                         "upsert",
                                         NULL};
    static const char *const finders[] = {
        "findAll",   "findAllById",   "findAndCount",      "findAndCountAll",
        "findBy",    "findById",      "findByIdAndDelete", "findByIdAndUpdate",
        "findByPk",  "findOne",       "findOneAndDelete",  "findOneAndUpdate",
        "findOneBy", "findOneOrFail", "findOrCreate",      NULL};

    const char *text = c->callee_name;
    const char *dot = strrchr(text, '.');
    if (!dot) {
        return false;
    }
    const char *method = dot + 1;
    const char *recv = NULL;
    size_t len = segment_before(text, dot, &recv);
    if (len == 0) {
        return false;
    }
    const char *owner = NULL; // the segment before the receiver: Model in Model.objects
    size_t owner_len = recv > text && recv[-1] == '.' ? segment_before(text, recv - 1, &owner) : 0;

    if (name_is_span("objects", recv, len)) {
        // `self.objects` is as likely a plain container as a manager.
        return owner_len > 0 &&
               (isupper((unsigned char)owner[0]) || span_in_set(owner, owner_len, model_vars)) &&
               span_in_set(method, strlen(method), queryset);
    }
    if (span_in_set(recv, len, querysets) || span_ends_with(recv, len, "_qs") ||
        span_ends_with(recv, len, "_queryset")) {
        return span_in_set(method, strlen(method), queryset);
    }
    if (span_ends_with(recv, len, "session") || name_is_span("Session", recv, len)) {
        // session.get(User, pk) loads a row; an HTTP session's get takes a URL.
        if (strcmp(method, "get") == 0) {
            bool two = c->arg_count > 1 && !c->args[0].keyword && !c->args[1].keyword;
            const char *arg = two ? c->args[0].expr : NULL;
            const char *leaf = arg ? strrchr(arg, '.') : NULL;
            leaf = leaf ? leaf + 1 : arg;
            return leaf && isupper((unsigned char)leaf[0]);
        }
        return span_in_set(method, strlen(method), session);
    }
    if (owner_len > 0 && name_is_span("prisma", owner, owner_len)) {
        return span_in_set(method, strlen(method), prisma);
    }
    return (isupper((unsigned char)recv[0]) || span_ends_with(recv, len, "Repository") ||
            span_ends_with(recv, len, "repository")) &&
           span_in_set(method, strlen(method), finders);
}

// Extract the receiver identifier from a def's receiver text — Go's
// "(s *Store)" / "(s Store)" → "s". Stores the identifier start in *out and
// returns its length; returns 0 for unnamed receivers ("(*Store)", "(Store)"),
// where no second token follows the identifier (a lone token is the TYPE, not
// a name — such methods have no receiver variable to call through anyway).
static size_t receiver_ident(const char *recv_text, const char **out) {
    const char *p = recv_text;
    if (*p == '(') {
        p++;
    }
    while (*p == ' ' || *p == '\t') {
        p++;
    }
    const char *start = p;
    while ((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') || (*p >= '0' && *p <= '9') ||
           *p == '_') {
        p++;
    }
    size_t len = (size_t)(p - start);
    if (len == 0) {
        return 0; // "(*Store)": leading '*', no identifier
    }
    while (*p == ' ' || *p == '\t') {
        p++;
    }
    if (*p == ')' || *p == '\0') {
        return 0; // "(Store)": single token is the type, receiver unnamed
    }
    *out = start;
    return len;
}

// Whether a callee expression targets the same instance/class as the enclosing
// def, i.e. counts as genuine self-recursion rather than a same-named call on a
// different receiver. callee_name may be bare ("recur") or qualified
// ("self.recur", "this.recur", "super().save", "axios.get", "self.obj.recur").
//
// Bare names have no receiver → assume self-call (free function calling itself
// by bare name; preserves prior behavior). Qualified names: the receiver chain
// is everything before the LAST '.', and the WHOLE chain must name the same
// object — self/this/cls/@self, or the enclosing def's own receiver identifier
// (Go: `s` in `func (s *Store) save()`, from CBMDefinition.receiver). Matching
// the whole chain (not its first segment) keeps self.obj.recur() out: it
// targets self's FIELD obj, a different object. super() is the parent class and
// any other receiver (axios, console, ...) a different target. See #599.
static bool is_self_receiver(const char *callee_name, const char *def_receiver) {
    if (!callee_name || !callee_name[0]) {
        return false;
    }
    const char *dot = strrchr(callee_name, '.');
    if (!dot) {
        return true; // bare name → self-recursion candidate
    }
    size_t rlen = (size_t)(dot - callee_name);
    static const char *const self_receivers[] = {"self", "this", "cls", "@self", NULL};
    for (int i = 0; self_receivers[i]; i++) {
        size_t sl = strlen(self_receivers[i]);
        if (rlen == sl && strncmp(callee_name, self_receivers[i], sl) == 0) {
            return true;
        }
    }
    if (def_receiver) {
        const char *rid = NULL;
        size_t ril = receiver_ident(def_receiver, &rid);
        if (ril > 0 && ril == rlen && strncmp(callee_name, rid, ril) == 0) {
            return true; // call through the enclosing method's own receiver
        }
    }
    return false; // super() / axios / console / self.obj / any other receiver
}

// Count parameters from a signature string like "(int a, Foo* b, cb (*)(int,int))".
// Fallback for languages where param_names isn't populated (e.g. C keeps only the
// signature text). Counts commas at the top paren level; treats "()"/"(void)" as 0.
// Approximate by design (a structural smell, not an exact arity).
static int count_params_from_signature(const char *sig) {
    if (!sig) {
        return 0;
    }
    const char *p = sig;
    while (*p && *p != '(') {
        p++;
    }
    if (*p != '(') {
        return 0;
    }
    p++;
    const char *list = p;
    int depth = 0;
    int commas = 0;
    bool any = false;
    for (; *p; p++) {
        char ch = *p;
        if (ch == '(' || ch == '[' || ch == '{' || ch == '<') {
            depth++;
        } else if (ch == ')') {
            if (depth == 0) {
                break;
            }
            depth--;
        } else if (ch == ']' || ch == '}' || ch == '>') {
            if (depth > 0) {
                depth--;
            }
        } else if (ch == ',' && depth == 0) {
            commas++;
        } else if (!isspace((unsigned char)ch)) {
            any = true;
        }
    }
    if (!any) {
        return 0; /* "()" */
    }
    if (commas == 0) {
        while (*list == ' ' || *list == '\t') {
            list++;
        }
        if (strncmp(list, "void", 4) == 0 &&
            (list[4] == ')' || list[4] == ' ' || list[4] == '\0')) {
            return 0; /* C "(void)" */
        }
    }
    return commas + 1;
}

// --- Main extraction function ---

/* Test-only deterministic fault injection for the crash/hang supervisor tests.
 * Gated entirely behind env vars that are never set in production; a matching
 * rel_path either aborts (a fault signal the supervisor classifies as a crash)
 * or spins forever (an external-scanner infinite loop the quiet-timeout kills).
 * This gives an honest guard — green iff the supervisor actually contains a real
 * fault — instead of a fixture that may stop faulting once a root cause is fixed. */
/* Crash-supervisor per-file marker JOURNAL (Stage 3c skip-and-continue,
 * parallel-safe). Recovery re-runs are PARALLEL (there are no sequential
 * production runs), so a single overwrite-style marker would race across
 * workers and — worse — go stale during non-extract phases, blaming
 * whatever file was extracted LAST (that mis-quarantined four innocent
 * ms-typescript fixtures, one 15-minute retry at a time). Instead every
 * worker APPENDS one short line per event: "S <rel_path>" when it STARTS
 * work on a file, "D <rel_path>" when it finishes it. A single short
 * append of one line is atomic in practice on every target platform, and
 * the parent discards a torn final line by design. The parent's suspect
 * set after a crash/hang = files with an S but no D — exactly the
 * in-flight set; a file is only quarantined after appearing in the
 * suspect set of TWO CONSECUTIVE failed runs, so a stale or merely
 * unlucky in-flight file is never quarantined alone. The env var is set
 * solely by the supervisor during recovery — a no-op on normal runs. */
static void cbm_index_mark(const char *rel_path, char event) {
    char marker_path[CBM_SZ_4K];
    const char *mf =
        cbm_safe_getenv("CBM_INDEX_MARKER_FILE", marker_path, sizeof(marker_path), NULL);
    if (!mf || !mf[0] || !rel_path || !rel_path[0]) {
        return;
    }
    FILE *f = cbm_fopen(mf, "ab");
    if (f) {
        (void)fprintf(f, "%c %s\n", event, rel_path);
        (void)fclose(f);
    }
}

void cbm_index_mark_start(const char *rel_path) {
    cbm_index_mark(rel_path, 'S');
}

void cbm_index_mark_done(const char *rel_path) {
    cbm_index_mark(rel_path, 'D');
}

/* ── Crash-quarantine set (Stage 3c skip-and-continue) ──────────────────────
 * After a crash the supervisor re-runs the worker single-threaded, passing
 * CBM_INDEX_QUARANTINE_FILE — a newline-delimited list of repo-relative paths
 * that already crashed the indexer and MUST NOT be extracted again. Owned here,
 * next to the other env-driven extract hooks (marker + fault injector), so the
 * single hard guard lives at the one choke point every pass funnels through
 * (cbm_extract_file): whether a pass re-extracts from disk on a cache miss
 * (sequential pass_calls/usages/semantic) or extracts fresh, a quarantined file
 * short-circuits to an empty result and never reaches the parser/crash. The
 * pipeline extract loops separately REPORT the skip as phase="crash" via
 * cbm_index_is_quarantined() so the crasher surfaces in the response skipped[].
 * Loaded once, lazily; read-only after load (safe for the parallel workers,
 * though recovery runs single-threaded). Unset env ⇒ empty set ⇒ cheap no-op. */
static CBMHashTable *g_quarantine_set = NULL;
enum { CBM_QSET_UNINIT = 0, CBM_QSET_INITING = 1, CBM_QSET_INITED = 2 };
static atomic_int g_quarantine_state = CBM_QSET_UNINIT;

static void cbm_quarantine_load(void) {
    char quarantine_path[CBM_SZ_4K];
    const char *qf = cbm_safe_getenv("CBM_INDEX_QUARANTINE_FILE", quarantine_path,
                                     sizeof(quarantine_path), NULL);
    if (!qf || !qf[0]) {
        return; /* normal path: empty set */
    }
    FILE *f = cbm_fopen(qf, "rb");
    if (!f) {
        return;
    }
    CBMHashTable *set = cbm_ht_create(16);
    if (!set) {
        (void)fclose(f);
        return;
    }
    char line[2048];
    while (fgets(line, sizeof(line), f)) {
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
            line[--len] = '\0';
        }
        if (len == 0) {
            continue;
        }
        /* Line format: "path\tphase" where phase is "crash" or "hang". A bare
         * "path" line (no tab) is tolerated and defaults to phase "crash" for
         * backward compatibility with older quarantine files. */
        char *tab = strchr(line, '\t');
        const char *phase = "crash";
        if (tab) {
            *tab = '\0';
            if (tab[1]) {
                phase = tab + 1;
            }
        }
        if (line[0] == '\0') {
            continue; /* empty path (line began with a tab) — skip */
        }
        /* The table borrows the key + value pointers, so dup both. Intentionally
         * never freed: the set lives for the whole (short-lived worker) process.
         * The value stores the phase so cbm_index_quarantine_phase() can report
         * "crash" vs "hang"; membership (cbm_index_is_quarantined) is value != NULL. */
        char *pval = cbm_strdup(phase);
        if (!pval) {
            continue;
        }
        if (cbm_ht_has(set, line)) {
            /* Duplicate path line: reuse the stored key (the table borrows key
             * pointers, so a fresh copy would leak on replace) and free the
             * value it displaces. */
            free(cbm_ht_set(set, line, (void *)pval));
        } else {
            char *key = cbm_strdup(line);
            if (key) {
                cbm_ht_set(set, key, (void *)pval);
            } else {
                /* Partial failure: don't leak the value copy. */
                free(pval);
            }
        }
    }
    (void)fclose(f);
    g_quarantine_set = set;
}

bool cbm_index_is_quarantined(const char *rel_path) {
    if (!rel_path || !rel_path[0]) {
        return false;
    }
    int state = atomic_load(&g_quarantine_state);
    if (state != CBM_QSET_INITED) {
        /* First caller wins the CAS and loads; racers spin until INITED.
         * Same once-init pattern as cbm_ui_log_init (http_server.c). */
        state = CBM_QSET_UNINIT;
        if (atomic_compare_exchange_strong(&g_quarantine_state, &state, CBM_QSET_INITING)) {
            cbm_quarantine_load();
            atomic_store(&g_quarantine_state, CBM_QSET_INITED);
        } else {
            while (atomic_load(&g_quarantine_state) != CBM_QSET_INITED) {
                cbm_usleep(1000); /* 1ms */
            }
        }
    }
    return g_quarantine_set && cbm_ht_has(g_quarantine_set, rel_path);
}

const char *cbm_index_quarantine_phase(const char *rel_path) {
    /* cbm_index_is_quarantined drives the lazy once-load and returns true only
     * when the set is loaded and holds rel_path — so on true, g_quarantine_set is
     * non-NULL and the stored value is the phase string ("crash"/"hang"). */
    if (!cbm_index_is_quarantined(rel_path)) {
        return NULL;
    }
    return (const char *)cbm_ht_get(g_quarantine_set, rel_path);
}

#ifdef CBM_ENABLE_TEST_SEAMS
/* Deterministic supervisor fault injection belongs only in explicitly
 * seam-enabled test artifacts. Ordinary release binaries must never expose a
 * filename-selected abort or infinite loop through environment variables. */
static void cbm_test_fault_inject(const char *rel_path) {
    if (!rel_path || !rel_path[0]) {
        return;
    }
    const char *crash_on = getenv("CBM_TEST_CRASH_ON");
    if (crash_on && crash_on[0] && strstr(rel_path, crash_on)) {
        abort(); /* SIGABRT → WIFSIGNALED → classified as a crash */
    }
    const char *hang_on = getenv("CBM_TEST_HANG_ON");
    if (hang_on && hang_on[0] && strstr(rel_path, hang_on)) {
        for (;;) {
            /* Busy-spin: the supervisor's quiet-timeout kills + reports us. */
        }
    }
    const char *exit_on = getenv("CBM_TEST_EXIT_ON");
    if (exit_on && exit_on[0] && strstr(rel_path, exit_on)) {
        exit(1); /* Nonzero exit code → CBM_PROC_EXIT_NONZERO → classified as "error" */
    }
}
#endif

/* Pre-parse nesting guard for pathologically nested input. tree-sitter's GLR
 * parser recurses once per nesting level inside stack_node_add_link
 * (vendored ts_runtime/src/stack.c) while merging ambiguous parse-stack heads.
 * The Perl grammar is genuinely ambiguous for `f(...)` (function call vs.
 * bareword), so a deeply nested call chain `f(f(f(...)))` drives that recursion
 * as deep as the nesting and overflows a small (1 MB Windows) stack *during the
 * parse* — before any of the LSP walk-depth guards can fire. Unambiguous
 * grammars (C/Java/Python) keep a single stack head and don't hit this, which is
 * why only Perl crashed on the Windows/ARM CI runners.
 *
 * This is a workaround: the proper fix is bounding the GLR stack-merge recursion
 * inside the vendored tree-sitter runtime, tracked upstream as #913. Remove this
 * guard once that lands.
 *
 * cbm_source_nesting_exceeds scans the raw bytes for the maximum bracket-nesting
 * depth and returns true as soon as it passes the cap (early-exit, O(n)). Real
 * source never nests brackets this deep, so a file that does is skipped as a
 * parse error (zero edges — graceful degradation, never a crash). Brackets in
 * strings/comments are counted too: the only consequence of a false positive is
 * skipping one absurd file, so string-awareness is not worth the cost. */
#define CBM_PERL_MAX_PARSE_NESTING 128

static bool cbm_source_nesting_exceeds(const char *source, int source_len, int cap) {
    int depth = 0;
    for (int i = 0; i < source_len; i++) {
        char c = source[i];
        if (c == '(' || c == '[' || c == '{') {
            if (++depth > cap) {
                return true;
            }
        } else if ((c == ')' || c == ']' || c == '}') && depth > 0) {
            depth--;
        }
    }
    return false;
}

/* Best-effort parse-coverage collection (#963). Walks only the has_error paths
 * of the tree and records the 1-based line ranges of the TOP-MOST ERROR/MISSING
 * nodes (does not descend into an error subtree — one range per failed region).
 * Bounded by CBM_MAX_ERROR_REGIONS so pathological input can't blow up the
 * output. The ranges mark where constructs were dropped; they are a detection
 * aid, never a completeness proof.
 *
 * `dropped` counts the ranges the cap threw away. It exists so a clipped list
 * cannot read as a complete one: cbm_error_ranges_str turns a non-zero count
 * into a trailing "+<N>" marker. Phase 2 split one whole-file range into many
 * small ones, which pushed real files straight into a cap that used to be
 * unreachable, so the clip is live behaviour and not a theoretical limit. */
#define CBM_MAX_ERROR_REGIONS 256
typedef struct {
    uint32_t starts[CBM_MAX_ERROR_REGIONS];
    uint32_t ends[CBM_MAX_ERROR_REGIONS];
    int count;
    int dropped;
} cbm_error_regions_t;

static void cbm_error_regions_push(cbm_error_regions_t *acc, TSNode n) {
    TSPoint start = ts_node_start_point(n);
    TSPoint end = ts_node_end_point(n);
    uint32_t start_line = start.row + 1;
    uint32_t end_line = end.row + 1;

    /* A node that ends at column 0 stopped right after the previous line's
     * newline, so it holds no text on the row it points at. Counting that row
     * named a line past the end of the file whenever the region ran to EOF:
     * scripts/setup-windows.ps1 has 326 lines and reported "245-327". */
    if (end.column == 0 && end.row > start.row) {
        end_line = end.row;
    }

    /* One line can carry several error nodes, and repeating the same line range
     * says nothing new. Line 113 of scripts/setup-windows.ps1 has two error
     * nodes, at columns 25-29 and 31-32, and the report read "113-113,113-113".
     * Drop the repeat.
     *
     * Only an EXACT repeat of the range already open is dropped. Do not merge
     * ranges that merely overlap. Each range is judged separately later by
     * cbm_region_is_recovered, which asks whether definitions starting inside
     * that range cover it. Two ranges with the same numbers always get the same
     * verdict, so collapsing them changes nothing. Two DIFFERENT ranges do not:
     * merging 3-3 into 2-3 hands the wider range's covering definition to an
     * error the definition does not explain, and a real parse failure then
     * disappears from the report. tests/test_parse_coverage.c pins that case in
     * perl_malformed_source_remains_partial_issue1838.
     *
     * This runs BEFORE the cap check, so a dropped repeat never counts as a
     * range the cap threw away. */
    if (acc->count > 0 && start_line == acc->starts[acc->count - 1] &&
        end_line == acc->ends[acc->count - 1]) {
        return;
    }

    if (acc->count >= CBM_MAX_ERROR_REGIONS) {
        acc->dropped++;
        return;
    }
    acc->starts[acc->count] = start_line;
    acc->ends[acc->count] = end_line;
    acc->count++;
}

/* #1610: a file that does not end with a newline leaves the grammar's
 * mandatory line terminator MISSING. That node is ZERO-WIDTH and sits at EOF.
 *
 * It is not a miss. The parser consumed no source for it — start_byte ==
 * end_byte — so by construction nothing was dropped: no construct can live in
 * a zero-byte span, and every real instruction above it parsed normally. This
 * is a property of the grammar's terminator rule, not of the file.
 *
 * Flagging it made the verdict arbitrary. Grammars whose terminator token is
 * VISIBLE (dockerfile, tcl, fish, gomod, hyprlang) reported parse_partial for
 * a missing final newline; grammars whose terminator is HIDDEN (ini, fsharp,
 * beancount, requirements, gitignore, sshconfig, kconfig) reported nothing for
 * exactly the same omission, because a hidden node is invisible to
 * ts_node_child(). Whether a user was told their file was partially parsed
 * depended on a grammar-authoring accident.
 *
 * The cost was not cosmetic: a phantom parse_partial writes a
 * "<project>::missed" shadow row, and until #1609 that row made the project
 * fail cross-repo validation as both source and target.
 *
 * Deliberately narrow — ZERO-WIDTH AT EOF ONLY. A MISSING or ERROR node with
 * WIDTH still counts even at EOF (a Makefile whose last recipe line is
 * unterminated really does lose the recipe), and anything before EOF is
 * untouched.
 *
 * #1746: the Dockerfile grammar places that zero-width missing newline before
 * trailing whitespace rather than at raw EOF. Preserve the broad exact-EOF
 * rule above; only extend it past blanks when the missing token is specifically
 * a newline.
 *
 * #2078: cbm_parse_source now supplies the absent final newline, so a MISSING
 * newline at EOF no longer arises from it; the rule stays for the other
 * zero-width terminators a grammar can leave at EOF. */
static bool cbm_is_blank_not_newline(char c) {
    return c == ' ' || c == '\t' || c == '\v' || c == '\f' || c == '\r';
}

static bool cbm_is_eof_terminator_miss(TSNode n, const char *source, int source_len) {
    if (!ts_node_is_missing(n) || source_len < 0) {
        return false;
    }
    uint32_t start = ts_node_start_byte(n);
    uint32_t end = ts_node_end_byte(n);
    if (start != end || end > (uint32_t)source_len) {
        return false;
    }
    if (end == (uint32_t)source_len) {
        return true;
    }
    if (!source || strcmp(ts_node_type(n), "\n") != 0) {
        return false;
    }
    for (uint32_t i = end; i < (uint32_t)source_len; i++) {
        if (!cbm_is_blank_not_newline(source[i])) {
            return false;
        }
    }
    return true;
}

/* The two walks below visit, in source order, every ERROR or MISSING node that
 * is top-most in its chain: they step into a child that merely contains an
 * error and never into an ERROR subtree. That descent follows the nesting of
 * the construct that failed — every ancestor of the failing node carries
 * ts_node_has_error — so a recursive walk used one stack frame per nesting
 * level of the indexed file, and a deep enough nest ran the worker thread out
 * of stack. The cursor keeps that path on the heap. The nodes visited and
 * their order are those of the child-index loop it replaced: the cursor
 * stops on exactly the visible children ts_node_child enumerates. */
typedef void (*cbm_error_node_fn)(TSNode node, void *arg);

static void cbm_walk_error_nodes(TSNode root, const char *source, int source_len,
                                 cbm_error_node_fn fn, void *arg) {
    /* The thread's reusable cursor: the walk completes before anything else on
     * this thread can ask for it, and the callbacks never do. */
    TSTreeCursor *cursor = cbm_thread_cursor(root);
    if (!ts_tree_cursor_goto_first_child(cursor)) {
        return;
    }
    int depth = 0; /* 0 while on a direct child of root */
    for (;;) {
        TSNode c = ts_tree_cursor_current_node(cursor);
        bool descend = false;
        if (ts_node_is_missing(c) || strcmp(ts_node_type(c), "ERROR") == 0) {
            /* An absent final newline only means nothing was dropped. Anything
             * else is the top-most region; do not descend. */
            if (!cbm_is_eof_terminator_miss(c, source, source_len)) {
                fn(c, arg);
            }
        } else if (ts_node_has_error(c)) {
            descend = true;
        }
        if (descend && ts_tree_cursor_goto_first_child(cursor)) {
            depth++;
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(cursor)) {
            if (depth == 0) {
                return;
            }
            (void)ts_tree_cursor_goto_parent(cursor);
            depth--;
        }
    }
}

/* Walks to the end even after the cap is full, so `dropped` is the real number
 * of ranges lost rather than a lower bound. This costs little: the walk never
 * descends into an ERROR subtree — it records the top-most node and moves on —
 * so it only visits the spine of nodes that contain an error, plus one level. */
static void cbm_collect_error_region(TSNode c, void *arg) {
    cbm_error_regions_push((cbm_error_regions_t *)arg, c);
}

static void cbm_collect_error_regions(TSNode n, cbm_error_regions_t *acc, const char *source,
                                      int source_len) {
    cbm_walk_error_nodes(n, source, source_len, cbm_collect_error_region, acc);
}

/* ── Phase 2 line map: what the preprocessed parse already explained ───────
 *
 * The raw parse is preprocessor-blind. When an #ifdef splits a brace it sees
 * both branches at once, the braces do not balance, and the ERROR node
 * swallows the whole construct — at file scope it swallows the whole FILE.
 * The second parse, on preprocessed source, does not have that problem: the
 * preprocessor already picked one branch, so that parse is clean.
 *
 * So we build one byte per ORIGINAL line and use it to cut the raw ranges
 * down to the lines the second parse cannot vouch for. Lines in the branch
 * the preprocessor threw away never appear in the second parse at all, so
 * they stay flagged — which is right, because they really are missing from
 * the graph.
 *
 * CBM_LINE_PP_PARSED — the preprocessed parse covered this original line and
 *                      found no error on it. Nothing here was dropped.
 * CBM_LINE_NO_CODE   — the line is empty, is only a comment, or is a
 *                      preprocessor directive. A reported range must never
 *                      begin or end on one.
 *
 *                      Directives are in this set because the preprocessor
 *                      CONSUMES them: no directive line ever survives into
 *                      the expanded text, so the second parse can never
 *                      vouch for one, and treating that silence as a miss
 *                      would flag every #include block in the file. The
 *                      known cost is a #define that the raw parse really did
 *                      drop: it no longer shows up on its own. That trade is
 *                      deliberate — it removes far more noise than signal. */
enum { CBM_LINE_PP_PARSED = 1u, CBM_LINE_NO_CODE = 2u };

/* True when the line's first non-blank character starts a preprocessor
 * directive. */
static bool cbm_is_directive_line(const char *line, int len) {
    int i = 0;
    while (i < len && (line[i] == ' ' || line[i] == '\t')) {
        i++;
    }
    return i < len && line[i] == '#';
}

/* True when the line ends with a backslash, so the directive carries on to
 * the next line. */
static bool cbm_line_continues(const char *line, int len) {
    int end = len;
    while (end > 0 && (line[end - 1] == ' ' || line[end - 1] == '\t' || line[end - 1] == '\r')) {
        end--;
    }
    return end > 0 && line[end - 1] == '\\';
}

/* Set CBM_LINE_NO_CODE on every line of `src` that holds no construct.
 * One pass over the file. Carries block-comment state across lines so a line
 * in the middle of a comment counts as no-code too. */
static void cbm_mark_no_code_lines(const char *src, int src_len, uint8_t *map,
                                   uint32_t line_count) {
    bool in_block = false;
    bool in_directive = false;
    uint32_t line = 1;
    int i = 0;
    while (i <= src_len && line <= line_count) {
        int end = i;
        while (end < src_len && src[end] != '\n') {
            end++;
        }
        bool has_code = false;
        bool line_starts_in_block = in_block;
        for (int j = i; j < end; j++) {
            if (in_block) {
                if (src[j] == '*' && j + 1 < end && src[j + 1] == '/') {
                    in_block = false;
                    j++;
                }
                continue;
            }
            if (src[j] == '/' && j + 1 < end && src[j + 1] == '*') {
                in_block = true;
                j++;
                continue;
            }
            if (src[j] == '/' && j + 1 < end && src[j + 1] == '/') {
                break; /* rest of the line is a comment */
            }
            if (src[j] != ' ' && src[j] != '\t' && src[j] != '\r') {
                has_code = true;
            }
        }
        bool directive =
            !line_starts_in_block && (in_directive || cbm_is_directive_line(src + i, end - i));
        if (!has_code || directive) {
            map[line] |= CBM_LINE_NO_CODE;
        }
        in_directive = directive && cbm_line_continues(src + i, end - i);
        line++;
        i = end + 1;
    }
}

/* Paint CBM_LINE_PP_PARSED for every original line the preprocessed parse
 * covered without an error on it.
 *
 * Step 1 marks the EXPANDED rows that sit under an ERROR/MISSING node.
 * Step 2 walks the expanded lines and, for each one that is unmarked, belongs
 * to the file itself (not an included header) and maps back to a real
 * original line, records that original line as parsed. */
typedef struct {
    uint8_t *rows;
    uint32_t row_count;
} cbm_pp_error_rows_t;

static void cbm_mark_pp_error_row(TSNode c, void *arg) {
    cbm_pp_error_rows_t *marks = (cbm_pp_error_rows_t *)arg;
    uint32_t s = ts_node_start_point(c).row + 1;
    uint32_t e = ts_node_end_point(c).row + 1;
    for (uint32_t r = s; r <= e && r <= marks->row_count; r++) {
        marks->rows[r] = 1;
    }
}

static void cbm_mark_pp_error_rows(TSNode n, uint8_t *rows, uint32_t row_count, const char *src,
                                   int src_len) {
    cbm_pp_error_rows_t marks = {rows, row_count};
    cbm_walk_error_nodes(n, src, src_len, cbm_mark_pp_error_row, &marks);
}

/* The ONE line counter for a source buffer (#1967). Every caller that asks
 * "how many lines does this file have" uses it, so the coverage report never
 * holds two answers for the same buffer.
 *
 * Convention: a '\n' TERMINATES a line; it does not open a new one. So the
 * count is the number of '\n' that have at least one byte after them, plus
 * one. "a\nb" and "a\nb\n" both have 2 lines (the trailing newline adds no
 * phantom empty line, matching what an editor shows); "a\nb" without a final
 * newline still counts its last line. An empty buffer counts as 1 line, because
 * tree-sitter still reports row 0 for it and 1-based line maps index line 1. */
uint32_t cbm_source_line_count(const char *src, int src_len) {
    uint32_t n = 1;
    for (int i = 0; i + 1 < src_len; i++) {
        if (src[i] == '\n') {
            n++;
        }
    }
    return n;
}

/* Recovery subtraction (#963): tree-sitter error recovery plus the
 * ERROR-descending def walker often still extract constructs INSIDE a failed
 * region (verified: a function in an #ifdef-split ERROR region and even a
 * `def broken(:` both came back as defs). The lines a definition that STARTS
 * inside the region covers are therefore in the graph, and only the lines no
 * definition covers can honestly be called missed. Container defs
 * (Module/Package) are ignored: a file-spanning Module node is not evidence
 * the region's constructs survived.
 *
 * This used to be all-or-nothing — a region stayed flagged whole unless every
 * line was covered. On torvalds/linux (2026-09-16 probe) one ERROR node that
 * swallowed the second half of kernel/sched/core.c (lines 5522–11284) survived
 * because of the comment and macro lines between its 286 extracted functions,
 * and the coverage report told a reader 68 % of the scheduler was unindexed.
 * Now the uncovered gaps are reported instead, and a gap holding only blank,
 * comment or preprocessor lines is not a miss at all. */
static uint32_t *cbm_line_offsets(const char *src, int src_len, uint32_t *out_lines) {
    uint32_t lines = cbm_source_line_count(src, src_len);
    uint32_t *offs =
        (uint32_t *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)(lines + 1) * sizeof(uint32_t));
    if (!offs) {
        *out_lines = 0;
        return NULL;
    }
    uint32_t n = 0;
    offs[n++] = 0;
    for (int i = 0; i < src_len && n < lines; i++) {
        if (src[i] == '\n') {
            offs[n++] = (uint32_t)i + 1;
        }
    }
    offs[n] = (uint32_t)src_len;
    *out_lines = n;
    return offs;
}

/* A 1-based line that holds nothing a reader would call missed code: blank,
 * a comment line, or a preprocessor directive (the import pass owns #include;
 * #if/#endif carry no construct of their own). */
static bool cbm_line_is_inert(const char *src, const uint32_t *offs, uint32_t nlines,
                              uint32_t line) {
    if (!src || !offs || line == 0 || line > nlines) {
        return true;
    }
    const char *p = src + offs[line - 1];
    const char *end = src + offs[line];
    while (p < end && (*p == ' ' || *p == '\t' || *p == '\r')) {
        p++;
    }
    if (p >= end || *p == '\n') {
        return true;
    }
    if (p[0] == '/' && p + 1 < end && (p[1] == '/' || p[1] == '*')) {
        return true;
    }
    return p[0] == '*' || p[0] == '#';
}

static void cbm_regions_emit_gap(cbm_error_regions_t *out, uint32_t gs, uint32_t ge,
                                 const char *src, const uint32_t *offs, uint32_t nlines) {
    bool live = false;
    for (uint32_t l = gs; l <= ge && !live; l++) {
        live = !cbm_line_is_inert(src, offs, nlines, l);
    }
    if (!live) {
        return;
    }
    if (out->count < CBM_MAX_ERROR_REGIONS) {
        out->starts[out->count] = gs;
        out->ends[out->count] = ge;
        out->count++;
    } else {
        out->dropped++;
    }
}

/* Replace [rs, re] by the sub-ranges no in-region definition covers. */
static void cbm_region_uncovered_gaps(uint32_t rs, uint32_t re, const CBMDefArray *defs,
                                      const char *src, const uint32_t *offs, uint32_t nlines,
                                      cbm_error_regions_t *out) {
    enum { MAX_COVER_DEFS = 1024 };
    uint32_t starts[MAX_COVER_DEFS];
    uint32_t ends[MAX_COVER_DEFS];
    int n = 0;
    for (int i = 0; i < defs->count && n < MAX_COVER_DEFS; i++) {
        const CBMDefinition *d = &defs->items[i];
        if (!d->label || strcmp(d->label, "Module") == 0 || strcmp(d->label, "Package") == 0) {
            continue;
        }
        if (d->start_line < rs || d->start_line > re) {
            continue; /* recovery evidence must originate inside the region */
        }
        /* A one-line definition salvaged from inside an error region is the
         * walker's guess at broken text (`def x(:` comes back as a def, a
         * mis-parsed `static _Thread_local int x` as a Variable named `int`,
         * and Python's synthetic builtins all sit on line 1); only a construct
         * whose body spans lines proves it was understood. Conservative: real
         * one-line variables and macros inside a failed region keep their line
         * flagged. */
        if (d->end_line <= d->start_line) {
            continue;
        }
        starts[n] = d->start_line;
        ends[n] = d->end_line;
        n++;
    }
    if (n == 0) {
        cbm_regions_emit_gap(out, rs, re, src, offs, nlines);
        return;
    }
    /* Insertion-sort by start, then sweep and emit the gaps in [rs, re]. */
    for (int i = 1; i < n; i++) {
        uint32_t s = starts[i];
        uint32_t e = ends[i];
        int j = i - 1;
        while (j >= 0 && starts[j] > s) {
            starts[j + 1] = starts[j];
            ends[j + 1] = ends[j];
            j--;
        }
        starts[j + 1] = s;
        ends[j + 1] = e;
    }
    uint32_t cursor = rs;
    for (int i = 0; i < n; i++) {
        if (starts[i] > cursor) {
            cbm_regions_emit_gap(out, cursor, starts[i] - 1, src, offs, nlines);
        }
        if (ends[i] + 1 > cursor) {
            cursor = ends[i] + 1;
        }
    }
    if (cursor <= re) {
        cbm_regions_emit_gap(out, cursor, re, src, offs, nlines);
    }
}

/* #961: true when 1-based `line` of `src` contains `name` (used to verify a
 * def recovered from EXPANDED source really lives on that ORIGINAL line —
 * rejects header-inlined defs whose physical expanded lines alias unrelated
 * raw lines when compile_commands include paths are present). */
static bool cbm_line_contains(const char *src, int src_len, uint32_t line, const char *name) {
    if (!src || !name || !name[0] || line == 0) {
        return false;
    }
    uint32_t cur = 1;
    int i = 0;
    while (i < src_len && cur < line) {
        if (src[i] == '\n') {
            cur++;
        }
        i++;
    }
    if (cur != line) {
        return false;
    }
    int end = i;
    while (end < src_len && src[end] != '\n') {
        end++;
    }
    size_t nlen = strlen(name);
    for (int j = i; j + (int)nlen <= end; j++) {
        if (strncmp(src + j, name, nlen) == 0) {
            return true;
        }
    }
    return false;
}

static bool cbm_identifier_char(char c) {
    return isalnum((unsigned char)c) || c == '_';
}

/* Verify that the mapped original span contains callable-definition syntax,
 * not merely the name at a macro invocation or call site. */
static bool cbm_span_contains_callable_def(const char *src, int src_len, uint32_t start_line,
                                           uint32_t end_line, const char *name) {
    if (!src || src_len <= 0 || !name || !name[0] || start_line == 0 || end_line < start_line) {
        return false;
    }
    int span_start = 0;
    uint32_t line = 1;
    while (span_start < src_len && line < start_line) {
        if (src[span_start++] == '\n') {
            line++;
        }
    }
    if (line != start_line) {
        return false;
    }
    int span_end = span_start;
    while (span_end < src_len && line <= end_line) {
        if (src[span_end++] == '\n') {
            line++;
        }
    }
    size_t name_len = strlen(name);
    for (int pos = span_start; pos + (int)name_len <= span_end; pos++) {
        if (strncmp(src + pos, name, name_len) != 0 ||
            (pos > 0 && cbm_identifier_char(src[pos - 1])) ||
            (pos + (int)name_len < src_len && cbm_identifier_char(src[pos + name_len]))) {
            continue;
        }
        int before = pos;
        while (before > span_start && isspace((unsigned char)src[before - 1])) {
            before--;
        }
        if (before > span_start && strchr("(,=!?[.", src[before - 1])) {
            continue;
        }
        int open = pos + (int)name_len;
        while (open < span_end && isspace((unsigned char)src[open])) {
            open++;
        }
        if (open >= span_end || src[open] != '(') {
            continue;
        }
        int depth = 0;
        int close = -1;
        for (int i = open; i < span_end; i++) {
            if (src[i] == '(') {
                depth++;
            } else if (src[i] == ')' && --depth == 0) {
                close = i;
                break;
            }
        }
        if (close < 0) {
            continue;
        }
        for (int i = close + 1; i < span_end; i++) {
            if (src[i] == '{') {
                return true;
            }
            if (src[i] == ';') {
                break;
            }
        }
    }
    return false;
}

/* #1989: type-def counterpart of cbm_span_contains_callable_def. A rescued
 * class/struct/enum definition has its name followed by a base clause (':') or
 * a body ('{'), not a parameter list, so the callable validator would reject
 * every type def pulled from the expanded tree. */
static bool cbm_span_contains_type_def(const char *src, int src_len, uint32_t start_line,
                                       uint32_t end_line, const char *name) {
    if (!src || src_len <= 0 || !name || !name[0] || start_line == 0 || end_line < start_line) {
        return false;
    }
    int span_start = 0;
    uint32_t line = 1;
    while (span_start < src_len && line < start_line) {
        if (src[span_start++] == '\n') {
            line++;
        }
    }
    if (line != start_line) {
        return false;
    }
    int span_end = span_start;
    while (span_end < src_len && line <= end_line) {
        if (src[span_end++] == '\n') {
            line++;
        }
    }
    size_t name_len = strlen(name);
    for (int pos = span_start; pos + (int)name_len <= span_end; pos++) {
        if (strncmp(src + pos, name, name_len) != 0 ||
            (pos > 0 && cbm_identifier_char(src[pos - 1])) ||
            (pos + (int)name_len < src_len && cbm_identifier_char(src[pos + name_len]))) {
            continue;
        }
        int open = pos + (int)name_len;
        while (open < span_end && isspace((unsigned char)src[open])) {
            open++;
        }
        // Base clause (": public B"), body ("{"), or template args ("<...").
        if (open < span_end && (src[open] == ':' || src[open] == '{' || src[open] == '<')) {
            return true;
        }
    }
    return false;
}

/* #1989: label buckets for the misparse-correction gates. A raw def extracted
 * from a broken `class MOD_API Foo` shape lands under a callable label while
 * the expanded tree yields a proper type label for the same name. */
static bool cbm_def_label_is_type(const char *label) {
    return label != NULL && (strcmp(label, "Class") == 0 || strcmp(label, "Enum") == 0 ||
                             strcmp(label, "Interface") == 0 || strcmp(label, "Type") == 0 ||
                             strcmp(label, "Struct") == 0 || strcmp(label, "Union") == 0);
}

static bool cbm_def_label_is_callable(const char *label) {
    return label != NULL && (strcmp(label, "Function") == 0 || strcmp(label, "Method") == 0);
}

/* Remap an expanded-source definition back to the original input file. Every
 * line in the definition must be attributable to the main file; generated
 * macro bodies, included headers, and ambiguous spans fail closed. */
static bool cbm_remap_preprocessed_def(CBMDefinition *def, const CBMPreprocessedSource *pp) {
    if (!def || !pp || !pp->original_line_by_expanded_line || !pp->belongs_to_main_file ||
        def->start_line == 0 || def->end_line < def->start_line ||
        def->end_line > (uint32_t)pp->expanded_line_count) {
        return false;
    }

    uint32_t original_start = pp->original_line_by_expanded_line[def->start_line];
    uint32_t original_end = pp->original_line_by_expanded_line[def->end_line];
    if (!original_start || !original_end || original_end < original_start) {
        return false;
    }
    for (uint32_t line = def->start_line; line <= def->end_line; line++) {
        if (!pp->belongs_to_main_file[line] || !pp->original_line_by_expanded_line[line]) {
            return false;
        }
    }

    def->start_line = original_start;
    def->end_line = original_end;
    def->lines = (int)(original_end - original_start + 1);
    return true;
}

/* ── One definition, two parses: which copy the rescue keeps ──────────────
 *
 * The #961/#1989 rescue re-extracts definitions from the preprocessed parse to
 * recover what the raw parse LOST. When an expanded def d and a raw def r sit
 * at the same site (same label, name and start line, cbm_raw_def_same_site)
 * but carry different QNs, the two parses scoped ONE definition differently,
 * and adopting d minted a second node for it. One decision, in the rescue:
 *
 *   - By default the RAW copy wins and d is not adopted. The expanded parse is
 *     no better judge of scope: it nests utilcode.h's classes inside
 *     CUnorderedArrayWithAllocator, puts rapidjson reader.h's StackStream and
 *     NumberStream specializations at file scope instead of inside
 *     GenericReader, and picks one of the `namespace SVR` / `namespace WKS`
 *     branches of coreclr gc's #ifdef. What the expanded pass gave d's QN
 *     (call and usage scopes, resolved targets, members only it saw) moves to
 *     r's QN (cbm_requalify_result).
 *   - EXCEPT when r's enclosing scope exists only because of a raw ERROR
 *     region the expanded parse resolved (cbm_misnested_raw_twin). A
 *     macro-generated body (`struct s { mixed_members };`, the kernel's
 *     lib/tests/randstruct_kunit.c) keeps the raw field list from closing, and
 *     every later struct of the file nests inside it; the expanded parse gets
 *     them flat. Then d REPLACES r, and whatever carried r's QN or sat under it
 *     (Fields, nested definitions, call/usage scopes, resolved member
 *     references) moves to d's QN (cbm_requalify_result). Every condition is
 *     required:
 *       - d lies in a raw ERROR region;
 *       - r's QN is d's scope plus at least one more segment: the raw parse
 *         nested the definition DEEPER under the same outer scope;
 *       - r's immediate raw parent p is a raw type definition whose span holds
 *         r, and the expanded parse has p too (same label, name and start
 *         line) but closes it BEFORE d starts;
 *       - a raw ERROR region lies between p's opening and d: the raw parse
 *         lost p's closing brace there;
 *       - the original text closes p's braces on exactly the line where the
 *         expanded parse closes p (comments, literals and directive lines
 *         skipped): the source itself ends p there, so no expanded error
 *         closed p early (a local expanded error, such as an attribute macro
 *         the expanded pass does not know, leaves that intact).
 *     A real nested type keeps its nesting: the expanded parse still holds it
 *     inside p, so r is not replaced, and r's own QN follows p's move. */
/* Per expanded def of the rescue: CBM_PP_DEF_UNMAPPED, CBM_PP_DEF_NO_TWIN, or
 * the index of the raw def it replaces. */
enum { CBM_PP_DEF_UNMAPPED = -2, CBM_PP_DEF_NO_TWIN = -1 };

typedef struct {
    const CBMDefinition *defs; /* raw defs [0, raw_count), expanded [raw_count, count) */
    int raw_count;
    int count;
    const int *pp_state;                 /* one per expanded def */
    const cbm_error_regions_t *raw_regs; /* original lines */
    const char *source;                  /* the original file */
    int source_len;
} cbm_twin_ctx_t;

/* The losing copy's QN and the winner's. raw_wins: the expanded copy lost (the
 * default); otherwise a mis-nested raw twin lost to its flat expanded copy. */
typedef struct {
    const char *from;
    const char *to;
    bool raw_wins;
} cbm_requalify_rule_t;

/* Record that `from` now names `to`, allocating room for one rule per expanded
 * def (`cap`) on first use; an allocation failure only skips the move. */
static void cbm_requalify_push(cbm_requalify_rule_t **rules, int *n, int cap, const char *from,
                               const char *to, bool raw_wins) {
    if (!from || !to || strcmp(from, to) == 0 || *n >= cap) {
        return;
    }
    if (!*rules) {
        *rules = (cbm_requalify_rule_t *)cbm_calloc(CBM_MEM_CLASS_EXTRACT,
                                                    (size_t)cap * sizeof(cbm_requalify_rule_t));
        if (!*rules) {
            return;
        }
    }
    (*rules)[(*n)++] = (cbm_requalify_rule_t){from, to, raw_wins};
}

/* True when raw def `r` and the remapped expanded def `d` are one definition's
 * site: same label and name, starting on the same original line. */
static bool cbm_raw_def_same_site(const CBMDefinition *r, const CBMDefinition *d) {
    return r->name && d->name && r->label && d->label && r->start_line == d->start_line &&
           strcmp(r->name, d->name) == 0 && strcmp(r->label, d->label) == 0;
}

/* True when callable `r` is what a parse that keeps the export macro makes of
 * type `d` (`class MOD_API Foo : public Base {...}` read as a function): it
 * covers the class head and is named after the class, or it ends with the class
 * and is named after a base (#1989). It may start above the class, on the
 * `template <...>` line. A real method lies inside the class, below its head. */
static bool cbm_callable_misreads_type(const CBMDefinition *r, const CBMDefinition *d) {
    if (!r->name || !d->name || !cbm_def_label_is_callable(r->label) ||
        !cbm_def_label_is_type(d->label) || r->start_line > d->start_line ||
        r->end_line < d->start_line) {
        return false;
    }
    if (strcmp(r->name, d->name) == 0) {
        return true;
    }
    for (const char **b = d->base_classes; b && *b && r->end_line == d->end_line; b++) {
        if (strcmp(*b, r->name) == 0) {
            return true;
        }
    }
    return false;
}

/* True when another raw def of a different label already holds raw def j's
 * QN. A raw copy that lost its scope can collide with a misparsed raw def of
 * that name (coreclr inc/holder.h: Class `AddressInitHolder` outside its
 * `BaseWrapper` scope vs the raw parse's FORCEINLINE constructor read as a
 * Function), and the graph keeps one node per QN -- "raw wins" would then
 * keep neither the class nor its correctly scoped expanded copy. */
static bool cbm_raw_qn_held_by_other_label(const CBMDefinition *defs, int count, int j) {
    const CBMDefinition *r = &defs[j];
    if (!r->qualified_name || !r->label) {
        return false;
    }
    for (int k = 0; k < count; k++) {
        const CBMDefinition *o = &defs[k];
        if (k != j && o->qualified_name && o->label &&
            strcmp(o->qualified_name, r->qualified_name) == 0 && strcmp(o->label, r->label) != 0) {
            return true;
        }
    }
    return false;
}

static bool cbm_regions_overlap(const cbm_error_regions_t *regs, uint32_t lo, uint32_t hi) {
    for (int i = 0; i < regs->count; i++) {
        if (regs->starts[i] <= hi && regs->ends[i] >= lo) {
            return true;
        }
    }
    return false;
}

/* `qn` (length `len`) is `<scope>.<name>`; returns the scope length, or 0. */
static size_t cbm_qn_scope_len(const char *qn, size_t len, const char *name, size_t name_len) {
    if (len <= name_len + 1 || qn[len - name_len - 1] != '.' ||
        strcmp(qn + len - name_len, name) != 0) {
        return 0;
    }
    return len - name_len - 1;
}

/* The raw type def whose QN is `r`'s scope (`scope_len` bytes of r's QN) and
 * whose span holds r, or NULL. */
static const CBMDefinition *cbm_misnested_raw_parent(const CBMDefinition *defs, int raw_count,
                                                     const CBMDefinition *r, size_t scope_len) {
    for (int k = 0; k < raw_count; k++) {
        const CBMDefinition *p = &defs[k];
        if (p != r && p->qualified_name && p->name && cbm_def_label_is_type(p->label) &&
            p->start_line <= r->start_line && p->end_line >= r->end_line &&
            strncmp(p->qualified_name, r->qualified_name, scope_len) == 0 &&
            p->qualified_name[scope_len] == '\0') {
            return p;
        }
    }
    return NULL;
}

/* Index just past a preprocessor directive starting at `i` (its continuation
 * lines included), and the lines it spans added to *line. */
static int cbm_skip_directive(const char *src, int len, int i, uint32_t *line) {
    while (i < len) {
        if (src[i] != '\n') {
            i++;
            continue;
        }
        int b = i - 1;
        if (b >= 0 && src[b] == '\r') {
            b--;
        }
        (*line)++;
        i++;
        if (b < 0 || src[b] != '\\') {
            break;
        }
    }
    return i;
}

/* Index just past a comment or a string/character literal starting at `i`
 * (lines it spans added to *line), or `i` when none starts there. */
static int cbm_skip_comment_or_literal(const char *src, int len, int i, uint32_t *line) {
    if (src[i] == '/' && i + 1 < len && src[i + 1] == '/') {
        while (i < len && src[i] != '\n') {
            i++;
        }
        return i;
    }
    if (src[i] == '/' && i + 1 < len && src[i + 1] == '*') {
        for (i += 2; i < len && !(src[i] == '*' && i + 1 < len && src[i + 1] == '/'); i++) {
            *line += src[i] == '\n';
        }
        return i + 2;
    }
    if (src[i] == '"' || src[i] == '\'') {
        char quote = src[i];
        for (i++; i < len && src[i] != quote && src[i] != '\n'; i++) {
            i += src[i] == '\\';
        }
        return i + 1;
    }
    return i;
}

/* Index of the '}' that closes the first '{' at or after `i`, or -1 when a '}'
 * comes first or none closes it by `end_line`. *line is the line of `i` and
 * follows the scan. Comments, literals and directive lines are skipped. */
static int cbm_closing_brace(const char *src, int len, int i, uint32_t *line, uint32_t end_line) {
    int depth = 0;
    bool line_start = true;
    while (i < len && *line <= end_line) {
        if (line_start) {
            int k = i;
            while (k < len && (src[k] == ' ' || src[k] == '\t')) {
                k++;
            }
            if (k < len && src[k] == '#') {
                i = cbm_skip_directive(src, len, k, line);
                continue;
            }
            line_start = false;
        }
        int next = cbm_skip_comment_or_literal(src, len, i, line);
        if (next != i) {
            i = next;
            continue;
        }
        if (src[i] == '\n') {
            (*line)++;
            line_start = true;
        } else if (src[i] == '{') {
            depth++;
        } else if (src[i] == '}' && --depth <= 0) {
            return depth == 0 ? i : -1;
        }
        i++;
    }
    return -1;
}

/* One flag per expanded def [raw_count, count), still on expanded lines: set for
 * a type whose braces do not close where the expanded parse ends it. An error in
 * its body stretched it over what follows (fmt's core.h: `basic_format_args` over
 * every free function after it), so its span proves no membership. A type parsed
 * without an error closes where the text does. NULL when there is none. */
static char *cbm_find_runaway_types(const CBMExtractCtx *pp_ctx, int raw_count) {
    const CBMDefArray *defs = &pp_ctx->result->defs;
    char *runaway = NULL;
    TSTreeCursor cur = ts_tree_cursor_new(pp_ctx->root);
    for (bool more = defs->count > raw_count; more;) {
        TSNode node = ts_tree_cursor_current_node(&cur);
        bool enter = ts_node_has_error(node);
        const char *kind = ts_node_type(node);
        if (enter &&
            (strcmp(kind, "class_specifier") == 0 || strcmp(kind, "struct_specifier") == 0 ||
             strcmp(kind, "union_specifier") == 0)) {
            TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
            uint32_t first = ts_node_start_point(node).row + 1;
            uint32_t last = ts_node_end_point(node).row + 1;
            uint32_t line = first;
            bool closes =
                ts_node_is_null(body) ||
                cbm_closing_brace(pp_ctx->source, pp_ctx->source_len, (int)ts_node_start_byte(body),
                                  &line, UINT32_MAX) == (int)ts_node_end_byte(body) - 1;
            if (!closes && !runaway) {
                runaway =
                    (char *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)(defs->count - raw_count));
            }
            for (int i = raw_count; !closes && runaway && i < defs->count; i++) {
                const CBMDefinition *d = &defs->items[i];
                if (d->start_line == first && d->end_line == last &&
                    cbm_def_label_is_type(d->label)) {
                    runaway[i - raw_count] = 1;
                }
            }
        }
        if (enter && ts_tree_cursor_goto_first_child(&cur)) {
            continue;
        }
        while (more && !ts_tree_cursor_goto_next_sibling(&cur)) {
            more = ts_tree_cursor_goto_parent(&cur);
        }
    }
    ts_tree_cursor_delete(&cur);
    return runaway;
}

/* True when the ORIGINAL text, read from the start of `start_line`, opens a
 * brace and closes it again exactly on `end_line`: the source itself ends the
 * definition there. */
static bool cbm_source_braces_close_on(const char *src, int len, uint32_t start_line,
                                       uint32_t end_line) {
    uint32_t line = 1;
    int i = 0;
    for (; i < len && line < start_line; i++) {
        line += src[i] == '\n';
    }
    return cbm_closing_brace(src, len, i, &line, end_line) >= 0 && line == end_line;
}

/* True when raw parent `rp` encloses the expanded def at `di` only because of
 * a raw ERROR region: the raw parse failed between rp's opening and that def,
 * and the expanded parse has rp too but closes it before the def starts, on
 * the line where the original text closes it. */
static bool cbm_raw_parent_is_error_artifact(const cbm_twin_ctx_t *c, const CBMDefinition *rp,
                                             int di) {
    const CBMDefinition *d = &c->defs[di];
    if (!cbm_regions_overlap(c->raw_regs, rp->start_line, d->start_line)) {
        return false;
    }
    for (int e = c->raw_count; e < c->count; e++) {
        const CBMDefinition *ep = &c->defs[e];
        if (c->pp_state[e - c->raw_count] != CBM_PP_DEF_UNMAPPED &&
            ep->start_line == rp->start_line && ep->end_line < d->start_line && ep->name &&
            ep->label && strcmp(ep->name, rp->name) == 0 && strcmp(ep->label, rp->label) == 0 &&
            cbm_source_braces_close_on(c->source, c->source_len, ep->start_line, ep->end_line)) {
            return true;
        }
    }
    return false;
}

/* Index of the raw def that the expanded def at `di` replaces under the rule
 * above, or CBM_PP_DEF_NO_TWIN. */
static int cbm_misnested_raw_twin(const cbm_twin_ctx_t *c, int di) {
    const CBMDefinition *d = &c->defs[di];
    if (!d->name || !d->label || !d->qualified_name || d->qn_sig_off ||
        !cbm_regions_overlap(c->raw_regs, d->start_line, d->end_line)) {
        return CBM_PP_DEF_NO_TWIN;
    }
    size_t name_len = strlen(d->name);
    size_t d_scope =
        cbm_qn_scope_len(d->qualified_name, strlen(d->qualified_name), d->name, name_len);
    if (d_scope == 0) {
        return CBM_PP_DEF_NO_TWIN;
    }
    for (int j = 0; j < c->raw_count; j++) {
        const CBMDefinition *r = &c->defs[j];
        if (!cbm_raw_def_same_site(r, d) || !r->qualified_name || r->qn_sig_off) {
            continue;
        }
        size_t r_scope =
            cbm_qn_scope_len(r->qualified_name, strlen(r->qualified_name), d->name, name_len);
        /* Deeper under d's own scope: "<d scope>.<at least one segment>". */
        if (r_scope <= d_scope + 1 || r->qualified_name[d_scope] != '.' ||
            strncmp(r->qualified_name, d->qualified_name, d_scope) != 0) {
            continue;
        }
        const CBMDefinition *rp = cbm_misnested_raw_parent(c->defs, c->raw_count, r, r_scope);
        if (rp && cbm_raw_parent_is_error_artifact(c, rp, di)) {
            return j;
        }
    }
    return CBM_PP_DEF_NO_TWIN;
}

/* Remap every expanded def [raw_count, count) to original lines and find the
 * raw twin each one replaces: pp_state[i - raw_count] becomes
 * CBM_PP_DEF_UNMAPPED, CBM_PP_DEF_NO_TWIN or the twin's raw index. Returns the
 * number of twins found. */
static int cbm_prepare_preprocessed_defs(CBMFileResult *result, int raw_count,
                                         const CBMPreprocessedSource *pp,
                                         const cbm_error_regions_t *raw_regs, const char *source,
                                         int source_len, int *pp_state) {
    int count = result->defs.count;
    CBMDefinition *defs = result->defs.items;
    for (int i = raw_count; i < count; i++) {
        pp_state[i - raw_count] =
            cbm_remap_preprocessed_def(&defs[i], pp) ? CBM_PP_DEF_NO_TWIN : CBM_PP_DEF_UNMAPPED;
    }
    cbm_twin_ctx_t ctx = {defs, raw_count, count, pp_state, raw_regs, source, source_len};
    int twins = 0;
    for (int i = raw_count; i < count; i++) {
        if (pp_state[i - raw_count] == CBM_PP_DEF_UNMAPPED) {
            continue;
        }
        int twin = cbm_misnested_raw_twin(&ctx, i);
        if (twin >= 0) {
            pp_state[i - raw_count] = twin;
            twins++;
        }
    }
    return twins;
}

/* `qn` with its longest prefix ("<from>" or "<from>.<rest>") that `moved_to`
 * holds replaced by its value; `qn` itself when it holds none. */
static const char *cbm_requalify_qn(CBMArena *a, const char *qn, const CBMHashTable *moved_to) {
    char *scope = qn ? cbm_arena_strdup(a, qn) : NULL;
    while (scope) {
        const char *to = (const char *)cbm_ht_get(moved_to, scope);
        if (to) {
            const char *moved = cbm_arena_sprintf(a, "%s%s", to, qn + strlen(scope));
            return moved ? moved : qn;
        }
        char *dot = strrchr(scope, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
    }
    return qn;
}

/* The rules as a table for cbm_requalify_qn, the first one of a QN winning.
 * With `replacements_only`, raw_wins rules are left out. */
static CBMHashTable *cbm_requalify_table(const cbm_requalify_rule_t *rules, int n,
                                         bool replacements_only) {
    CBMHashTable *moved_to = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)n);
    for (int i = 0; moved_to && i < n; i++) {
        if (rules[i].from && !(replacements_only && rules[i].raw_wins) &&
            !cbm_ht_has(moved_to, rules[i].from)) {
            cbm_ht_set(moved_to, rules[i].from, (void *)rules[i].to);
        }
    }
    return moved_to;
}

/* Move everything the losing copies owned to the winners' QNs: definitions
 * nested under them (Fields, nested types, expanded-only members) and every
 * scope or target QN the result carries (call and usage scopes, resolved
 * callers and targets), so no child and no edge is left on a QN with no node.
 * A losing expanded QN that a kept definition still carries (a raw def at
 * another site, a second expanded copy) leaves nothing dangling and does not
 * move. A raw winner can itself sit under a mis-nested twin that moved: its
 * final QN is resolved first. */
static void cbm_requalify_result(CBMArena *a, CBMFileResult *r, cbm_requalify_rule_t *rules,
                                 int n) {
    CBMHashTable *kept = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)r->defs.count);
    if (!kept) {
        return;
    }
    for (int k = 0; k < r->defs.count; k++) {
        if (r->defs.items[k].qualified_name) {
            cbm_ht_set(kept, r->defs.items[k].qualified_name, r);
        }
    }
    for (int i = 0; i < n; i++) {
        if (rules[i].raw_wins && cbm_ht_has(kept, rules[i].from)) {
            rules[i].from = NULL;
        }
    }
    cbm_ht_free(kept);
    CBMHashTable *replaced = cbm_requalify_table(rules, n, true);
    for (int i = 0; i < n; i++) {
        if (rules[i].from && rules[i].raw_wins) {
            rules[i].to = cbm_requalify_qn(a, rules[i].to, replaced);
        }
    }
    cbm_ht_free(replaced);
    CBMHashTable *moved_to = cbm_requalify_table(rules, n, false);
    for (int i = 0; i < r->defs.count; i++) {
        CBMDefinition *d = &r->defs.items[i];
        d->qualified_name = cbm_requalify_qn(a, d->qualified_name, moved_to);
        d->parent_class = cbm_requalify_qn(a, d->parent_class, moved_to);
    }
    for (int i = 0; i < r->calls.count; i++) {
        CBMCall *c = &r->calls.items[i];
        c->enclosing_func_qn = cbm_requalify_qn(a, c->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->usages.count; i++) {
        CBMUsage *u = &r->usages.items[i];
        u->enclosing_func_qn = cbm_requalify_qn(a, u->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->throws.count; i++) {
        CBMThrow *t = &r->throws.items[i];
        t->enclosing_func_qn = cbm_requalify_qn(a, t->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->rw.count; i++) {
        CBMReadWrite *w = &r->rw.items[i];
        w->enclosing_func_qn = cbm_requalify_qn(a, w->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->type_refs.count; i++) {
        CBMTypeRef *t = &r->type_refs.items[i];
        t->enclosing_func_qn = cbm_requalify_qn(a, t->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->env_accesses.count; i++) {
        CBMEnvAccess *e = &r->env_accesses.items[i];
        e->enclosing_func_qn = cbm_requalify_qn(a, e->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->type_assigns.count; i++) {
        CBMTypeAssign *t = &r->type_assigns.items[i];
        t->enclosing_func_qn = cbm_requalify_qn(a, t->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->string_refs.count; i++) {
        CBMStringRef *s = &r->string_refs.items[i];
        s->enclosing_func_qn = cbm_requalify_qn(a, s->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->channels.count; i++) {
        CBMChannel *c = &r->channels.items[i];
        c->enclosing_func_qn = cbm_requalify_qn(a, c->enclosing_func_qn, moved_to);
    }
    for (int i = 0; i < r->resolved_calls.count; i++) {
        CBMResolvedCall *c = &r->resolved_calls.items[i];
        c->caller_qn = cbm_requalify_qn(a, c->caller_qn, moved_to);
        c->callee_qn = cbm_requalify_qn(a, c->callee_qn, moved_to);
    }
    cbm_ht_free(moved_to);
}

/* Line-scoped body requalify for a superseded raw Function copy of a rescued
 * class Method (#3498), or for a raw def that got its namespace back while
 * another definition keeps the old QN (#3335). Unlike cbm_requalify_result,
 * this never renames definitions (so the rescued class itself or a real
 * same-named free overload such as `swap(a, b)` keeps its QN) and never
 * rewrites resolved_calls callee_qn. Positioned records move only inside the rescued method's own
 * line / byte span; unpositioned records move only when no kept definition still carries `from`.
 * Records of the expanded pass keep their own scope: their positions are not raw ones (`raw_rw`
 * counts the raw reads/writes, which carry no origin). */
typedef struct {
    const char *from;
    const char *to;
    uint32_t start_line;
    uint32_t end_line;
    bool shared; /* another definition keeps `from` (cbm_restore_lost_namespaces) */
} cbm_body_move_t;

static void cbm_body_move_push(cbm_body_move_t **moves, int *n, int cap, const char *from,
                               const char *to, uint32_t start_line, uint32_t end_line) {
    if (!from || !to || strcmp(from, to) == 0 || *n >= cap || start_line == 0 ||
        end_line < start_line) {
        return;
    }
    if (!*moves) {
        *moves = (cbm_body_move_t *)cbm_calloc(CBM_MEM_CLASS_EXTRACT,
                                               (size_t)cap * sizeof(cbm_body_move_t));
        if (!*moves) {
            return;
        }
    }
    (*moves)[(*n)++] = (cbm_body_move_t){from, to, start_line, end_line, false};
}

static void cbm_requalify_method_bodies(CBMFileResult *r, const cbm_body_move_t *moves, int n,
                                        const char *source, int source_len, int raw_rw) {
    if (!r || !moves || n <= 0) {
        return;
    }
    uint32_t nlines = 0;
    uint32_t *offs = cbm_line_offsets(source, source_len, &nlines);
    uint32_t src_bytes = source_len > 0 ? (uint32_t)source_len : 0;

    for (int m = 0; m < n; m++) {
        const cbm_body_move_t *mv = &moves[m];
        bool from_kept = false;
        for (int k = 0; k < r->defs.count; k++) {
            const char *q = r->defs.items[k].qualified_name;
            if (q && strcmp(q, mv->from) == 0) {
                from_kept = true;
                break;
            }
        }
        uint32_t byte_lo = 0;
        uint32_t byte_hi = 0;
        bool has_bytes = false;
        if (offs && mv->start_line >= 1 && mv->start_line <= nlines) {
            byte_lo = offs[mv->start_line - 1];
            byte_hi = mv->end_line < nlines ? offs[mv->end_line] : src_bytes;
            has_bytes = byte_hi > byte_lo;
        }

        for (int i = 0; i < r->calls.count; i++) {
            CBMCall *c = &r->calls.items[i];
            if (c->source_origin != CBM_SOURCE_ORIGIN_PREPROCESSED && c->enclosing_func_qn &&
                strcmp(c->enclosing_func_qn, mv->from) == 0 &&
                (uint32_t)c->start_line >= mv->start_line &&
                (uint32_t)c->start_line <= mv->end_line) {
                c->enclosing_func_qn = mv->to;
            }
        }
        if (has_bytes) {
            for (int i = 0; i < r->usages.count; i++) {
                CBMUsage *u = &r->usages.items[i];
                if (u->source_origin != CBM_SOURCE_ORIGIN_PREPROCESSED && u->enclosing_func_qn &&
                    strcmp(u->enclosing_func_qn, mv->from) == 0 && u->site_start_byte >= byte_lo &&
                    u->site_start_byte < byte_hi) {
                    u->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < raw_rw && i < r->rw.count; i++) {
                CBMReadWrite *w = &r->rw.items[i];
                if (w->enclosing_func_qn && strcmp(w->enclosing_func_qn, mv->from) == 0 &&
                    w->site_start_byte >= byte_lo && w->site_start_byte < byte_hi) {
                    w->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->resolved_calls.count; i++) {
                CBMResolvedCall *c = &r->resolved_calls.items[i];
                if (c->source_origin != CBM_SOURCE_ORIGIN_PREPROCESSED && c->caller_qn &&
                    strcmp(c->caller_qn, mv->from) == 0 && c->site_start_byte >= byte_lo &&
                    c->site_start_byte < byte_hi) {
                    c->caller_qn = mv->to;
                }
            }
        }
        if (!from_kept) {
            for (int i = 0; i < r->throws.count; i++) {
                CBMThrow *t = &r->throws.items[i];
                if (t->enclosing_func_qn && strcmp(t->enclosing_func_qn, mv->from) == 0) {
                    t->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->type_refs.count; i++) {
                CBMTypeRef *t = &r->type_refs.items[i];
                if (t->enclosing_func_qn && strcmp(t->enclosing_func_qn, mv->from) == 0) {
                    t->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->env_accesses.count; i++) {
                CBMEnvAccess *e = &r->env_accesses.items[i];
                if (e->enclosing_func_qn && strcmp(e->enclosing_func_qn, mv->from) == 0) {
                    e->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->type_assigns.count; i++) {
                CBMTypeAssign *t = &r->type_assigns.items[i];
                if (t->enclosing_func_qn && strcmp(t->enclosing_func_qn, mv->from) == 0) {
                    t->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->string_refs.count; i++) {
                CBMStringRef *s = &r->string_refs.items[i];
                if (s->enclosing_func_qn && strcmp(s->enclosing_func_qn, mv->from) == 0) {
                    s->enclosing_func_qn = mv->to;
                }
            }
            for (int i = 0; i < r->channels.count; i++) {
                CBMChannel *c = &r->channels.items[i];
                if (c->enclosing_func_qn && strcmp(c->enclosing_func_qn, mv->from) == 0) {
                    c->enclosing_func_qn = mv->to;
                }
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, offs);
}

static void cbm_subtract_recovered_regions(cbm_error_regions_t *regs, const CBMDefArray *defs,
                                           const char *src, int src_len) {
    if (regs->count <= 0) {
        return;
    }
    uint32_t nlines = 0;
    uint32_t *offs = cbm_line_offsets(src, src_len, &nlines);
    cbm_error_regions_t out = {{0}, {0}, 0, regs->dropped};
    for (int i = 0; i < regs->count; i++) {
        cbm_region_uncovered_gaps(regs->starts[i], regs->ends[i], defs, src, offs, nlines, &out);
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, offs);
    *regs = out;
}

#ifdef CBM_ENABLE_TEST_SEAMS
/* Source bytes this thread has read to locate lines for the #1071 macro check
 * (walks and line-table builds). Lets a test pin the check's cost as a count
 * instead of a clock (#1735). Compiled only into seam-enabled test artifacts. */
static CBM_TLS uint64_t tl_macro_line_scan_bytes = 0;
uint64_t cbm_test_macro_line_scan_bytes(void) {
    return tl_macro_line_scan_bytes;
}
#define CBM_MACRO_LINE_SCAN(n) (tl_macro_line_scan_bytes += (uint64_t)(n))
#else
#define CBM_MACRO_LINE_SCAN(n) ((void)0)
#endif

/* #1071: a function-like macro invocation whose argument is a type token
 * (e.g. ALLOC(int, n)) makes tree-sitter's C/C++ grammar emit an ERROR node — it
 * parses `int` in expression position — which would be recorded as a parse_partial
 * coverage gap. But the macro is #defined in THIS file, so nothing is actually
 * missing from the graph; it's a benign call the grammar can't parse without the
 * preprocessor. True if the [start_line, end_line] span contains a call `NAME(` to
 * a file-defined function-like macro (Macro label + a parameter signature). */
static bool cbm_byte_span_is_macro_invocation(const char *src, int src_len, int span_start,
                                              int span_end, const CBMDefArray *defs) {
    if (!src || src_len <= 0 || !defs || span_start < 0 || span_end > src_len ||
        span_start >= span_end) {
        return false;
    }
    for (int di = 0; di < defs->count; di++) {
        const CBMDefinition *d = &defs->items[di];
        /* Function-like macros only: an object-like macro (#define PI 3.14) has no
         * parameter signature and can't be mistaken for a call. */
        if (!d->label || strcmp(d->label, "Macro") != 0 || !d->signature || !d->name ||
            !d->name[0]) {
            continue;
        }
        int nlen = (int)strlen(d->name);
        for (int pos = span_start; pos + nlen <= span_end; pos++) {
            if (strncmp(src + pos, d->name, (size_t)nlen) != 0 ||
                (pos > 0 && cbm_identifier_char(src[pos - 1])) ||
                (pos + nlen < src_len && cbm_identifier_char(src[pos + nlen]))) {
                continue;
            }
            int open = pos + nlen;
            while (open < span_end && isspace((unsigned char)src[open])) {
                open++;
            }
            if (open < span_end && src[open] == '(') {
                return true; /* NAME( ... ) — an invocation of this file's macro */
            }
        }
    }
    return false;
}

/* Byte offset where every 1-based line starts, so finding a line's span costs
 * one table read instead of a walk from the start of the file.
 *
 * The table holds line_count + 2 entries. Entry [L] is where line L starts, and
 * the last entry is the end of the source, which gives the final line somewhere
 * to stop. A line the file never reaches starts at the end of the source, so its
 * span is empty and nothing can match inside it — the same answer the walk gives.
 *
 * Returns NULL when the allocation fails; a caller then falls back to the walk. */
static int *cbm_build_line_offsets(const char *src, int src_len, uint32_t line_count) {
    int *offsets = (int *)malloc(((size_t)line_count + 2) * sizeof(int));
    if (!offsets) {
        return NULL;
    }
    for (uint32_t l = 0; l <= line_count + 1; l++) {
        offsets[l] = src_len;
    }
    offsets[0] = 0;
    offsets[1] = 0;
    uint32_t line = 1;
    for (int i = 0; i < src_len; i++) {
        if (src[i] != '\n') {
            continue;
        }
        line++;
        if (line > line_count + 1) {
            break;
        }
        offsets[line] = i + 1;
    }
    return offsets;
}

/* Same question by line number, for the few callers that ask about one region
 * rather than every line of a file. This form walks the source to find the span,
 * which is why the per-line caller below uses a table instead. */
static bool cbm_span_is_macro_invocation(const char *src, int src_len, uint32_t start_line,
                                         uint32_t end_line, const CBMDefArray *defs) {
    if (!src || src_len <= 0 || !defs || start_line == 0 || end_line < start_line) {
        return false;
    }
    int span_start = 0;
    uint32_t line = 1;
    while (span_start < src_len && line < start_line) {
        if (src[span_start++] == '\n') {
            line++;
        }
    }
    if (line != start_line) {
        CBM_MACRO_LINE_SCAN(span_start);
        return false;
    }
    int span_end = span_start;
    while (span_end < src_len && line <= end_line) {
        if (src[span_end++] == '\n') {
            line++;
        }
    }
    CBM_MACRO_LINE_SCAN(span_end);
    return cbm_byte_span_is_macro_invocation(src, src_len, span_start, span_end, defs);
}

/* True if [rs, re] is fully enclosed by an extracted callable definition (a
 * Function/Method body). A macro invocation INSIDE a real function body is an
 * expression-level use where nothing is missing (#1071). A TOP-LEVEL invocation
 * is different: the macro may itself expand to a definition that the original
 * span doesn't contain (#949), which must stay flagged. Restricting the #1071
 * suppression to in-body calls keeps that #949 gap honest and fails safe. */
static bool cbm_region_inside_callable(uint32_t rs, uint32_t re, const CBMDefArray *defs) {
    for (int i = 0; i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        if (!d->label) {
            continue;
        }
        if (strcmp(d->label, "Function") != 0 && strcmp(d->label, "Method") != 0 &&
            strcmp(d->label, "Constructor") != 0 && strcmp(d->label, "Destructor") != 0) {
            continue;
        }
        if (d->start_line <= rs && d->end_line >= re && d->end_line > d->start_line) {
            return true;
        }
    }
    return false;
}

/* cbm_span_is_macro_invocation over a cbm_line_offsets table: offs[k] is where
 * 1-based line k+1 starts and offs[nlines] is the end of the source, so a span
 * costs two reads instead of a walk from byte 0. Same answer as the walk; falls
 * back to it when there is no table. */
static bool cbm_lines_are_macro_invocation(const char *src, int src_len, const uint32_t *offs,
                                           uint32_t nlines, uint32_t start_line, uint32_t end_line,
                                           const CBMDefArray *defs) {
    if (!offs) {
        return cbm_span_is_macro_invocation(src, src_len, start_line, end_line, defs);
    }
    if (!src || src_len <= 0 || !defs || start_line == 0 || end_line < start_line ||
        start_line > nlines) {
        return false;
    }
    uint32_t last = end_line < nlines ? end_line : nlines;
    return cbm_byte_span_is_macro_invocation(src, src_len, (int)offs[start_line - 1],
                                             (int)offs[last], defs);
}

/* #1071 subtraction. Both questions are pure, so asking the cheap one first
 * changes no answer: "is the region inside a function?" reads only the
 * definition list, while "is it a macro call?" has to find the region's lines
 * in the source. A region no function encloses — every region of a file with
 * no functions, such as a SQL data dump — never touches the source, and the
 * ones that do share one line table built on first use. The old order walked
 * the source from byte 0 for every region: regions x file bytes (#1735). */
static void cbm_subtract_macro_invocation_regions(cbm_error_regions_t *regs,
                                                  const CBMDefArray *defs, const char *src,
                                                  int src_len) {
    uint32_t *offs = NULL;
    uint32_t nlines = 0;
    bool offs_built = false;
    int kept = 0;
    for (int i = 0; i < regs->count; i++) {
        uint32_t rs = regs->starts[i];
        uint32_t re = regs->ends[i];
        bool benign = false;
        if (cbm_region_inside_callable(rs, re, defs)) {
            if (!offs_built) {
                offs = cbm_line_offsets(src, src_len, &nlines);
                offs_built = true;
                CBM_MACRO_LINE_SCAN(src_len);
            }
            benign = cbm_lines_are_macro_invocation(src, src_len, offs, nlines, rs, re, defs);
        }
        if (!benign) {
            regs->starts[kept] = rs;
            regs->ends[kept] = re;
            kept++;
        }
    }
    regs->count = kept;
    cbm_free(CBM_MEM_CLASS_EXTRACT, offs);
}

/* Push [start, end] after trimming no-code lines off both ends. A run made
 * only of directives, comments or blank lines disappears entirely — there was
 * never a construct on it to lose. */
static void cbm_push_trimmed_run(cbm_error_regions_t *out, uint32_t start, uint32_t end,
                                 const uint8_t *map, uint32_t line_count) {
    while (start <= end && start <= line_count && (map[start] & CBM_LINE_NO_CODE)) {
        start++;
    }
    while (end >= start && end <= line_count && (map[end] & CBM_LINE_NO_CODE)) {
        end--;
    }
    if (start > end) {
        return; /* nothing but blank, comment or directive lines — no construct lost */
    }
    if (out->count >= CBM_MAX_ERROR_REGIONS) {
        out->dropped++;
        return;
    }
    out->starts[out->count] = start;
    out->ends[out->count] = end;
    out->count++;
}

/* #949: a top-level macro invocation is the one place where a clean second
 * parse proves nothing. The macro can expand to a whole definition, and the
 * recovery walker deliberately refuses to adopt that definition because it is
 * absent from the original span. So the expanded line parses fine while the
 * construct really is missing from the graph, and the line must stay flagged.
 * An invocation INSIDE a function body is the benign #1071 case and is left
 * alone here — cbm_subtract_macro_invocation_regions handles it later. */
static bool cbm_line_is_toplevel_macro_call(const char *src, int src_len, uint32_t line,
                                            const int *line_offsets, const CBMDefArray *defs) {
    bool is_call = line_offsets
                       ? cbm_byte_span_is_macro_invocation(src, src_len, line_offsets[line],
                                                           line_offsets[line + 1], defs)
                       : cbm_span_is_macro_invocation(src, src_len, line, line, defs);
    return is_call && !cbm_region_inside_callable(line, line, defs);
}

/* Cut every raw region down to the lines the preprocessed parse could not
 * vouch for. Each region becomes zero or more smaller ranges: one per run of
 * consecutive lines that the second parse did not cover cleanly.
 *
 * This is what collapses a whole-file range on a file whose only real problem
 * is an #ifdef splitting a brace. It deliberately does NOT clear the region
 * outright — the branch the preprocessor discarded is genuinely absent from
 * the graph and must stay flagged. */
static void cbm_refine_regions_with_pp_lines(cbm_error_regions_t *regs, const uint8_t *map,
                                             uint32_t line_count, const char *src, int src_len,
                                             const CBMDefArray *defs) {
    cbm_error_regions_t out = {{0}, {0}, 0, regs->dropped};
    /* One offset table for the whole file. The macro check below runs once per
     * line, and without the table each of those calls walks the source from byte
     * 0 to find its line — bytes times lines, on exactly the whole-file-error
     * shape this refinement exists to narrow. */
    int *line_offsets = cbm_build_line_offsets(src, src_len, line_count);
    for (int i = 0; i < regs->count; i++) {
        uint32_t run_start = 0;
        uint32_t run_end = 0;
        uint32_t end = regs->ends[i] < line_count ? regs->ends[i] : line_count;
        for (uint32_t line = regs->starts[i]; line <= end; line++) {
            if ((map[line] & CBM_LINE_PP_PARSED) &&
                !cbm_line_is_toplevel_macro_call(src, src_len, line, line_offsets, defs)) {
                if (run_start != 0) {
                    cbm_push_trimmed_run(&out, run_start, run_end, map, line_count);
                    run_start = 0;
                }
            } else {
                if (run_start == 0) {
                    run_start = line;
                }
                run_end = line;
            }
        }
        if (run_start != 0) {
            cbm_push_trimmed_run(&out, run_start, run_end, map, line_count);
        }
    }
    free(line_offsets);
    *regs = out;
}

/* Serialize collected regions as "start-end,start-end,..." into the arena. */
/* Share of a file one range must cover before the range stops being advice and
 * becomes noise. 80% is well clear of anything real: the widest single range in
 * this repo covers 25.5% of its file, and the next widest 3.9%. */
#define CBM_UNUSABLE_PCT 80

/* Serialize collected regions as "start-end,start-end,...", with a trailing
 * ",+<N>" when the cap threw N ranges away.
 *
 * The marker must stay a SUFFIX and nothing else. Every reader stops at the
 * first token that is not a range, so a marker in the middle of a string
 * silently hides everything after it. objectscript_export_append_error_ranges
 * strips markers before joining two parts for exactly that reason.
 *
 * N can be non-zero while the kept list is short, because the recovery and
 * macro rules run after collection and remove ranges the cap never saw. That
 * still reports honestly: the cap bound, so what was lost is unknown. */
static const char *cbm_error_ranges_str(CBMArena *a, const cbm_error_regions_t *regs) {
    if (regs->count <= 0 && regs->dropped <= 0) {
        return NULL;
    }
    enum { RANGE_MAX = 24 }; /* "4294967295-4294967295," */
    char *buf = (char *)cbm_arena_alloc(a, (size_t)(regs->count + 1) * RANGE_MAX);
    if (!buf) {
        return NULL;
    }
    size_t off = 0;
    for (int i = 0; i < regs->count; i++) {
        off += (size_t)snprintf(buf + off, RANGE_MAX, "%s%u-%u", i ? "," : "", regs->starts[i],
                                regs->ends[i]);
    }
    if (regs->dropped > 0) {
        snprintf(buf + off, RANGE_MAX, "%s+%d", off ? "," : "", regs->dropped);
    }
    return buf;
}

/* ── Same-file duplicate definitions: the `variants` property ──────────────
 *
 * The graph keeps one node per qualified name. When one file defines a QN more
 * than once under one label -- both branches of an #if, a macro redefined per
 * platform, C++ overloads -- the node shows the winner's span and the other
 * definitions leave no trace. The member the graph keeps gets the group's
 * spans as CBMDefinition.variants (format in cbm.h), so the surviving node
 * carries them.
 *
 * C-preprocessor languages only (cbm_is_c_preprocessor_lang, the caller's
 * gate): conditional compilation is what the property describes. A repeated
 * QN elsewhere is a different matter -- a JSON file repeats one key thousands
 * of times -- and gets no list.
 *
 * Computed here from this file's defs alone: a pure function of the file,
 * hence deterministic, identical on the sequential and the parallel path, and
 * owned by the file under incremental re-extraction. Two defs with the same
 * span are one definition seen twice and count once; a group left with a
 * single span gets nothing. */

typedef struct {
    uint64_t key; /* hash of (QN, label) */
    uint32_t start;
    uint32_t end;
    int idx; /* index into result->defs */
} cbm_variant_ref_t;

static int cbm_variant_ref_cmp(const void *pa, const void *pb) {
    const cbm_variant_ref_t *a = (const cbm_variant_ref_t *)pa;
    const cbm_variant_ref_t *b = (const cbm_variant_ref_t *)pb;
    if (a->key != b->key) {
        return a->key < b->key ? -1 : 1;
    }
    if (a->start != b->start) {
        return a->start < b->start ? -1 : 1;
    }
    if (a->end != b->end) {
        return a->end < b->end ? -1 : 1;
    }
    return (a->idx > b->idx) - (a->idx < b->idx);
}

/* FNV-1a over the QN, a separator and the label. */
static uint64_t cbm_variant_key(const char *qn, const char *label) {
    uint64_t h = 1469598103934665603ULL;
    for (const char *p = qn; *p; p++) {
        h = (h ^ (unsigned char)*p) * 1099511628211ULL;
    }
    h = (h ^ 0xffU) * 1099511628211ULL;
    for (const char *p = label; *p; p++) {
        h = (h ^ (unsigned char)*p) * 1099511628211ULL;
    }
    return h;
}

/* refs[0..n) is one (QN, label) group in span order: give every member the
 * list of the group's distinct spans. */
static void cbm_variant_assign(CBMFileResult *result, const cbm_variant_ref_t *refs, int n) {
    /* ,{"file_path":"","start_line":4294967295,"end_line":4294967295} + path;
     * cbm_json_escape writes at most 6 bytes per source byte (\u00XX). */
    enum { VARIANT_ENTRY_FIXED = 64, JSON_ESCAPE_GROWTH = 6 };
    int distinct = 0;
    for (int i = 0; i < n; i++) {
        if (i == 0 || refs[i].start != refs[i - 1].start || refs[i].end != refs[i - 1].end) {
            distinct++;
        }
    }
    if (distinct < 2) {
        return;
    }
    const char *path = result->defs.items[refs[0].idx].file_path;
    size_t path_cap = (path ? strlen(path) : 0) * JSON_ESCAPE_GROWTH + 1;
    if (path_cap > INT_MAX) {
        return;
    }
    char *esc = (char *)cbm_arena_alloc(&result->arena, path_cap);
    if (!esc) {
        return;
    }
    (void)cbm_json_escape(esc, (int)path_cap, path ? path : "");
    size_t cap = (size_t)distinct * (VARIANT_ENTRY_FIXED + strlen(esc)) + 3;
    char *json = (char *)cbm_arena_alloc(&result->arena, cap);
    if (!json) {
        return;
    }
    size_t pos = 0;
    json[pos++] = '[';
    for (int i = 0; i < n; i++) {
        if (i > 0 && refs[i].start == refs[i - 1].start && refs[i].end == refs[i - 1].end) {
            continue;
        }
        /* graph_buffer.c's variants schema, so its same-QN merge and every
         * reader of the node (the test-impact engine) see one format. */
        int w = snprintf(json + pos, cap - pos,
                         "%s{\"file_path\":\"%s\",\"start_line\":%u,\"end_line\":%u}",
                         pos > 1 ? "," : "", esc, refs[i].start, refs[i].end);
        if (w <= 0 || (size_t)w >= cap - pos) {
            return; /* cannot happen: cap covers the longest entry */
        }
        pos += (size_t)w;
    }
    json[pos++] = ']';
    json[pos] = '\0';
    /* Only the definition the graph keeps for this file carries the list: the
     * one with the largest start line (cbm_gbuf_upsert_node's same-file rule;
     * every member starting on that line, since arrival order breaks that
     * tie). Giving it to all n members would serialize an n-entry list n
     * times -- quadratic on a file that defines one name very often. */
    uint32_t last_start = refs[n - 1].start;
    for (int i = n - 1; i >= 0 && refs[i].start == last_start; i--) {
        result->defs.items[refs[i].idx].variants = json;
    }
}

static void cbm_mark_def_variants(CBMFileResult *result) {
    enum { VARIANT_STACK_REFS = 128 };
    int n = result->defs.count;
    if (n < 2) {
        return;
    }
    cbm_variant_ref_t stack[VARIANT_STACK_REFS];
    cbm_variant_ref_t *refs = stack;
    if (n > VARIANT_STACK_REFS) {
        refs = (cbm_variant_ref_t *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)n * sizeof(*refs));
        if (!refs) {
            return;
        }
    }
    const CBMDefinition *defs = result->defs.items;
    int m = 0;
    for (int i = 0; i < n; i++) {
        if (defs[i].qualified_name && defs[i].label) {
            refs[m].key = cbm_variant_key(defs[i].qualified_name, defs[i].label);
            refs[m].start = defs[i].start_line;
            refs[m].end = defs[i].end_line;
            refs[m].idx = i;
            m++;
        }
    }
    qsort(refs, (size_t)m, sizeof(*refs), cbm_variant_ref_cmp);
    for (int i = 0; i < m;) {
        int j = i + 1;
        while (j < m && refs[j].key == refs[i].key) {
            j++;
        }
        /* [i, j) shares one key. That is one (QN, label) group unless two
         * keys collided, so split it by real equality, keeping span order. */
        int lo = i;
        while (j - i >= 2 && lo < j) {
            const CBMDefinition *lead = &defs[refs[lo].idx];
            int hi = lo + 1;
            for (int k = lo + 1; k < j; k++) {
                const CBMDefinition *d = &defs[refs[k].idx];
                if (strcmp(lead->qualified_name, d->qualified_name) == 0 &&
                    strcmp(lead->label, d->label) == 0) {
                    cbm_variant_ref_t moved = refs[k];
                    memmove(&refs[hi + 1], &refs[hi], (size_t)(k - hi) * sizeof(*refs));
                    refs[hi++] = moved;
                }
            }
            if (hi - lo >= 2) {
                cbm_variant_assign(result, &refs[lo], hi - lo);
            }
            lo = hi;
        }
        i = j;
    }
    if (refs != stack) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, refs);
    }
}

/* ── First-branch projection rescue (C/C++/CUDA) ───────────────────────────
 *
 * The raw parse sees every #if branch at once. When branches split a brace
 * (`#ifndef X (a)) { #else (b)) { #endif`) or a directive sits inside an
 * expression, the braces stop balancing and an ERROR region swallows whole
 * functions: they get no node at all (curl ossl_connect_step2). The #961
 * rescue re-parses the preprocessed source, but with no build defines a
 * whole-file guard (`#ifdef USE_OPENSSL`) leaves nothing to parse. The
 * projection below needs no defines: every conditional group keeps exactly one
 * branch (the first; for `#if 0` the #else), so the kept text is one
 * consistent configuration the author wrote. Directive lines and dropped
 * branches become spaces with newlines kept, so every byte keeps its line and
 * column and a def found there needs no remapping. */

enum { CBM_PROJ_MAX_DEPTH = 64 };

typedef struct {
    uint8_t branch; /* index of the branch being scanned (0 = the #if part) */
    uint8_t keep;   /* branch that survives: 0, or 1 for `#if 0` */
} cbm_proj_frame_t;

/* Directive name after '#' and optional blanks, as [*name, *name + return). */
static int cbm_proj_directive(const char *p, const char *e, const char **name) {
    while (p < e && (*p == ' ' || *p == '\t')) {
        p++;
    }
    if (p >= e || *p != '#') {
        return 0;
    }
    p++;
    while (p < e && (*p == ' ' || *p == '\t')) {
        p++;
    }
    const char *n = p;
    while (p < e && isalpha((unsigned char)*p)) {
        p++;
    }
    *name = n;
    return (int)(p - n);
}

static bool cbm_proj_word_is(const char *n, int len, const char *w) {
    return (size_t)len == strlen(w) && strncmp(n, w, (size_t)len) == 0;
}

/* `#if 0` (the dead-code idiom): the condition is the single token 0. */
static bool cbm_proj_if_zero(const char *after, const char *e) {
    while (after < e && (*after == ' ' || *after == '\t')) {
        after++;
    }
    if (after >= e || *after != '0') {
        return false;
    }
    after++;
    while (after < e && (*after == ' ' || *after == '\t' || *after == '\r')) {
        after++;
    }
    return after >= e || (after + 1 < e && after[0] == '/' && (after[1] == '/' || after[1] == '*'));
}

/* Track block-comment state across one line, skipping string and char
 * literals, so a `#if` inside a block comment is not taken for a directive. */
static bool cbm_proj_scan_comments(const char *p, const char *e, bool in_comment) {
    while (p < e) {
        if (in_comment) {
            if (p + 1 < e && p[0] == '*' && p[1] == '/') {
                in_comment = false;
                p += 2;
                continue;
            }
            p++;
            continue;
        }
        if (*p == '"' || *p == '\'') {
            char q = *p++;
            while (p < e && *p != q) {
                p += (*p == '\\' && p + 1 < e) ? 2 : 1;
            }
            p++;
            continue;
        }
        if (p + 1 < e && p[0] == '/' && p[1] == '/') {
            return false;
        }
        if (p + 1 < e && p[0] == '/' && p[1] == '*') {
            in_comment = true;
            p += 2;
            continue;
        }
        p++;
    }
    return in_comment;
}

static void cbm_proj_blank(char *p, const char *e) {
    for (; p < e; p++) {
        if (*p != '\n') {
            *p = ' ';
        }
    }
}

/* Heap copy of `src` with the first-branch projection applied, or NULL when
 * the source has no conditional group (nothing to project), nests deeper than
 * CBM_PROJ_MAX_DEPTH, or allocation fails. Caller frees with cbm_free. */
static char *cbm_first_branch_projection(const char *src, int len) {
    char *out = cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)len + 1);
    if (!out) {
        return NULL;
    }
    memcpy(out, src, (size_t)len);
    out[len] = '\0';
    cbm_proj_frame_t frames[CBM_PROJ_MAX_DEPTH];
    int depth = 0;
    bool any_group = false;
    bool in_comment = false;
    bool continuation = false; /* previous conditional-directive line ended in '\' */
    const char *end = out + len;
    for (char *line = out; line < end;) {
        char *nl = memchr(line, '\n', (size_t)(end - line));
        char *eol = nl ? nl : (char *)end;
        bool active = true;
        for (int i = 0; i < depth && active; i++) {
            active = frames[i].branch == frames[i].keep;
        }
        bool blank = !active || continuation;
        bool was_continuation = continuation;
        continuation = false;
        const char *name = NULL;
        int nlen = (!in_comment && !was_continuation) ? cbm_proj_directive(line, eol, &name) : 0;
        bool conditional = false;
        if (nlen > 0) {
            if (cbm_proj_word_is(name, nlen, "if") || cbm_proj_word_is(name, nlen, "ifdef") ||
                cbm_proj_word_is(name, nlen, "ifndef")) {
                if (depth >= CBM_PROJ_MAX_DEPTH) {
                    cbm_free(CBM_MEM_CLASS_EXTRACT, out);
                    return NULL;
                }
                bool zero =
                    cbm_proj_word_is(name, nlen, "if") && cbm_proj_if_zero(name + nlen, eol);
                frames[depth].branch = 0;
                frames[depth].keep = zero ? 1 : 0;
                depth++;
                conditional = any_group = true;
            } else if (cbm_proj_word_is(name, nlen, "elif") ||
                       cbm_proj_word_is(name, nlen, "elifdef") ||
                       cbm_proj_word_is(name, nlen, "elifndef") ||
                       cbm_proj_word_is(name, nlen, "else")) {
                if (depth > 0 && frames[depth - 1].branch < UINT8_MAX) {
                    frames[depth - 1].branch++;
                }
                conditional = true;
            } else if (cbm_proj_word_is(name, nlen, "endif")) {
                if (depth > 0) {
                    depth--;
                }
                conditional = true;
            }
        }
        if (conditional) {
            blank = true;
            char *last = eol;
            while (last > line && (last[-1] == '\r' || last[-1] == ' ' || last[-1] == '\t')) {
                last--;
            }
            continuation = last > line && last[-1] == '\\';
        } else if (was_continuation) {
            char *last = eol;
            while (last > line && (last[-1] == '\r' || last[-1] == ' ' || last[-1] == '\t')) {
                last--;
            }
            continuation = last > line && last[-1] == '\\';
        }
        in_comment = cbm_proj_scan_comments(line, eol, in_comment);
        if (blank) {
            cbm_proj_blank(line, eol);
        }
        line = nl ? nl + 1 : (char *)end;
    }
    if (!any_group) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, out);
        return NULL;
    }
    return out;
}

/* ── Namespaces the raw parse lost (#3335) ─────────────────────────────────
 *
 * `class GTEST_API_ Foo {` misparses, and tree-sitter's recovery can drop the
 * `namespace internal {` around it: every definition of that block, before and
 * after the class, keeps its site but loses the segment from its QN
 * (`testing.X` for `testing.internal.X`). The expanded parse, where the export
 * macro is empty, still has the namespace.
 *
 * A raw def that disagrees with the expanded parse about its scope normally
 * wins (see "One definition, two parses"), so the text has to prove the
 * namespace:
 *   - the original line spells `namespace <name>` outside comments: a macro did
 *     not open it;
 *   - no #if group is open across either of its ends: it is not one branch's
 *     choice of namespace;
 *   - its braces close in the expanded text exactly where the expanded parse
 *     ends it: no expanded error stretched it over later definitions.
 * The raw def then takes the expanded QN when its own is that QN with nothing
 * but whole namespace segments missing. This runs ahead of the merge, which
 * therefore sees one QN for the two copies. The misparsed class itself, a
 * callable over the expanded type's head, takes the type's QN the same way, so
 * its references follow before the merge drops it. */
enum { CBM_NS_DEPTH_MAX = 64 };

typedef struct {
    CBMExtractCtx *pp_ctx; /* the expanded source; .result holds both passes' defs */
    const CBMPreprocessedSource *pp;
    const int *pp_state; /* one per expanded def, see cbm_prepare_preprocessed_defs */
    int raw_count;       /* raw defs [0, raw_count), expanded ones after */
    int raw_rw;          /* raw reads/writes [0, raw_rw) */
    const char *source;  /* the original file */
    int source_len;
    cbm_body_move_t *moves; /* one per restored raw def */
    int move_count;
    CBMHashTable *raw_by_name; /* name -> its first raw def, counted from 1 */
    int *raw_next;             /* the next raw def of that name, or 0 */
} cbm_ns_restore_t;

/* Index just past `name` when its first token starts at `i` and it is spelled
 * there in whole tokens, whitespace between them aside, or -1. */
static int cbm_name_spelled_at(const char *src, int len, int i, const char *name) {
    if (isspace((unsigned char)src[i]) || (i > 0 && cbm_identifier_char(src[i - 1]))) {
        return -1;
    }
    for (; *name; name++) {
        if (isspace((unsigned char)*name)) {
            continue;
        }
        while (i < len && isspace((unsigned char)src[i])) {
            i++;
        }
        if (i >= len || src[i] != *name) {
            return -1;
        }
        i++;
    }
    return i < len && cbm_identifier_char(src[i]) ? -1 : i;
}

/* True when the original text opens namespace `name` with a `namespace` keyword
 * on `line`: outside comments and literals, the name stands between the keyword
 * and its '{'. Attributes, macros and enclosing segments may stand there too; a
 * using-directive or an alias has no '{'. */
static bool cbm_line_spells_namespace(const char *src, int len, uint32_t line, const char *name) {
    static const char keyword[] = "namespace";
    const char *end = src + len;
    const char *p = src;
    bool in_comment = false;
    for (uint32_t l = 1; p < end && l < line; l++) {
        const char *nl = memchr(p, '\n', (size_t)(end - p));
        in_comment = cbm_proj_scan_comments(p, nl ? nl : end, in_comment);
        p = nl ? nl + 1 : end;
    }
    int i = (int)(p - src);
    if (in_comment) {
        while (i < len && src[i] != '\n' && !(src[i] == '*' && i + 1 < len && src[i + 1] == '/')) {
            i++;
        }
        if (i + 1 >= len || src[i] != '*' || src[i + 1] != '/') {
            return false;
        }
        i += 2;
    }
    bool opened = false; /* the keyword was read, its '{' not yet */
    bool named = false;
    int depth = 0; /* inside an attribute's brackets */
    uint32_t at = line;
    while (i < len && (opened || at == line)) {
        int next = cbm_skip_comment_or_literal(src, len, i, &at);
        if (next != i) {
            i = next;
            continue;
        }
        char c = src[i];
        if (!opened) {
            next = cbm_name_spelled_at(src, len, i, keyword);
            opened = next > 0;
            named = false;
            depth = 0;
        } else if (c == '(' || c == '[') {
            depth++;
        } else if (c == ')' || c == ']') {
            depth--;
        } else if (depth == 0 && c == '{' && named) {
            return true;
        } else if (depth == 0 && strchr("{};=", c)) {
            opened = false;
        } else if (depth == 0 && !named) {
            next = cbm_name_spelled_at(src, len, i, name);
            named = next > 0;
        }
        if (next > i) {
            i = next;
            continue;
        }
        at += c == '\n';
        i++;
    }
    return false;
}

/* True when every conditional group that [start_line, end_line] touches opens
 * and closes inside it. */
static bool cbm_lines_hold_whole_conditionals(const char *src, int len, uint32_t start_line,
                                              uint32_t end_line) {
    const char *end = src + len;
    bool in_comment = false;
    int depth = 0;
    uint32_t line = 1;
    for (const char *p = src; p < end && line <= end_line; line++) {
        const char *nl = memchr(p, '\n', (size_t)(end - p));
        const char *eol = nl ? nl : end;
        const char *name = NULL;
        int nlen = !in_comment && line >= start_line ? cbm_proj_directive(p, eol, &name) : 0;
        if (nlen >= 2 && strncmp(name, "if", 2) == 0) {
            depth++;
        } else if (nlen >= 2 && strncmp(name, "el", 2) == 0) {
            if (depth == 0) {
                return false;
            }
        } else if (cbm_proj_word_is(name ? name : "", nlen, "endif") && --depth < 0) {
            return false;
        }
        in_comment = cbm_proj_scan_comments(p, eol, in_comment);
        p = nl ? nl + 1 : end;
    }
    return depth == 0;
}

/* True when `qn` is `full` with one or more whole segments missing from
 * full[fixed, ns_len), the namespaces, and nothing else changed. */
static bool cbm_qn_lacks_namespace(const char *qn, const char *full, size_t fixed, size_t ns_len) {
    size_t len = strlen(qn);
    size_t rest = strlen(full + ns_len);
    if (len >= ns_len + rest || len < fixed + rest || strncmp(qn, full, fixed) != 0 ||
        strcmp(qn + len - rest, full + ns_len) != 0) {
        return false;
    }
    const char *q = qn + fixed;
    const char *q_end = qn + len - rest;
    for (const char *f = full + fixed; q < q_end && f < full + ns_len;) {
        size_t seg = 1 + strcspn(f + 1, "."); /* ".<segment>" */
        if ((size_t)(q_end - q) >= seg && strncmp(q, f, seg) == 0 &&
            (q + seg == q_end || q[seg] == '.')) {
            q += seg;
        }
        f += seg;
    }
    return q == q_end;
}

/* Give the namespace QN `ns` (its first `fixed` bytes are the file's) back to
 * the raw twins of the expanded defs on original lines [lo, hi]. */
static void cbm_restore_namespace_on(cbm_ns_restore_t *st, const char *ns, size_t fixed,
                                     uint32_t lo, uint32_t hi) {
    CBMDefArray *defs = &st->pp_ctx->result->defs;
    size_t ns_len = strlen(ns);
    for (int i = st->raw_count; i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        if (st->pp_state[i - st->raw_count] == CBM_PP_DEF_UNMAPPED || d->start_line < lo ||
            d->end_line > hi || !d->name || !d->qualified_name || d->qn_sig_off ||
            strncmp(d->qualified_name, ns, ns_len) != 0 || d->qualified_name[ns_len] != '.') {
            continue;
        }
        /* Only a raw def of the same name can have the QN tail this asks for. */
        for (int j = (int)(intptr_t)cbm_ht_get(st->raw_by_name, d->name); j > 0;
             j = st->raw_next[j - 1]) {
            CBMDefinition *r = &defs->items[j - 1];
            if ((!cbm_raw_def_same_site(r, d) && !cbm_callable_misreads_type(r, d)) ||
                !r->qualified_name || r->qn_sig_off ||
                !cbm_qn_lacks_namespace(r->qualified_name, d->qualified_name, fixed, ns_len)) {
                continue;
            }
            int moves = st->move_count;
            /* The raw parse can run the def on past its end. */
            cbm_body_move_push(&st->moves, &st->move_count, st->raw_count, r->qualified_name,
                               d->qualified_name, r->start_line,
                               r->end_line < d->end_line ? r->end_line : d->end_line);
            if (st->move_count == moves) {
                continue; /* no room to move its references: leave it as it was */
            }
            r->qualified_name = d->qualified_name;
            if (r->parent_class && d->parent_class) {
                r->parent_class = d->parent_class;
            }
        }
    }
}

/* Restore the namespace of one expanded namespace_definition inside `scope`
 * (NULL at file level). *members becomes the scope of its members; false when
 * the text does not prove it. */
static bool cbm_restore_namespace_node(cbm_ns_restore_t *st, TSNode node, const char *scope,
                                       const char **members) {
    const CBMExtractCtx *ctx = st->pp_ctx;
    TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
    TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
    *members = scope;
    if (ts_node_is_null(name)) {
        return true; /* an unnamed namespace adds no segment */
    }
    uint32_t first = ts_node_start_point(node).row + 1;
    uint32_t last = ts_node_end_point(node).row + 1;
    if (ts_node_is_null(body) || last > (uint32_t)st->pp->expanded_line_count ||
        !st->pp->belongs_to_main_file[first] || !st->pp->belongs_to_main_file[last]) {
        return false;
    }
    uint32_t lo = st->pp->original_line_by_expanded_line[first];
    uint32_t hi = st->pp->original_line_by_expanded_line[last];
    char *text = cbm_node_text(ctx->arena, name, ctx->source);
    uint32_t line = first;
    if (!lo || !hi || !text || !text[0] ||
        !cbm_line_spells_namespace(st->source, st->source_len, lo, text) ||
        !cbm_lines_hold_whole_conditionals(st->source, st->source_len, lo, hi) ||
        cbm_closing_brace(ctx->source, ctx->source_len, (int)ts_node_start_byte(body), &line,
                          last) != (int)ts_node_end_byte(body) - 1) {
        return false;
    }
    /* The QN the definition walk gives the members (compute_class_qn). */
    const char *path = cbm_cpp_namespace_segments(ctx->arena, text);
    *members = scope ? cbm_arena_sprintf(ctx->arena, "%s.%s", scope, path)
                     : cbm_fqn_compute_source_lang(ctx->arena, ctx->project, ctx->rel_path, path,
                                                   ctx->language);
    size_t fixed = ctx->result->module_qn ? strlen(ctx->result->module_qn) : 0;
    if (!*members || fixed == 0 || strncmp(*members, ctx->result->module_qn, fixed) != 0 ||
        (*members)[fixed] != '.') {
        return false;
    }
    cbm_restore_namespace_on(st, *members, fixed, lo, hi);
    return true;
}

/* Mark each move whose old QN another definition still answers to: a raw def, or
 * anything the expanded pass, which has the scopes right, put at or under it. */
static void cbm_mark_shared_moves(cbm_ns_restore_t *st) {
    const CBMDefArray *defs = &st->pp_ctx->result->defs;
    CBMArena *scratch = st->pp_ctx->scratch ? st->pp_ctx->scratch : st->pp_ctx->arena;
    /* Old QN -> its first move, counted from 1. That move's flag speaks for all. */
    CBMHashTable *first = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)st->move_count);
    for (int m = 0; m < st->move_count; m++) {
        cbm_body_move_t *mv = &st->moves[m];
        int head = first ? (int)(intptr_t)cbm_ht_get(first, mv->from) : 0;
        if (!first) {
            mv->shared = true;
        } else if (head == 0) {
            cbm_ht_set(first, mv->from, (void *)(intptr_t)(m + 1));
        } else if (strcmp(st->moves[head - 1].to, mv->to) != 0) {
            st->moves[head - 1].shared = true;
        }
    }
    for (int i = 0; first && i < defs->count; i++) {
        const char *qn = defs->items[i].qualified_name;
        bool raw = i < st->raw_count;
        char *scope = qn && !raw ? cbm_arena_strdup(scratch, qn) : NULL;
        for (const char *at = raw ? qn : scope; at;) {
            int head = (int)(intptr_t)cbm_ht_get(first, at);
            if (head > 0) {
                st->moves[head - 1].shared = true;
            }
            char *dot = raw ? NULL : strrchr(scope, '.');
            if (!dot) {
                break;
            }
            *dot = '\0';
        }
    }
    for (int m = 0; first && m < st->move_count; m++) {
        int head = (int)(intptr_t)cbm_ht_get(first, st->moves[m].from);
        st->moves[m].shared = head > 0 ? st->moves[head - 1].shared : true;
    }
    cbm_ht_free(first);
}

static int cbm_body_move_cmp(const void *a, const void *b) {
    const cbm_body_move_t *x = a;
    const cbm_body_move_t *y = b;
    if (x->start_line != y->start_line) {
        return x->start_line < y->start_line ? -1 : 1;
    }
    if (x->end_line != y->end_line) {
        return x->end_line > y->end_line ? -1 : 1;
    }
    return strcmp(x->from, y->from);
}

/* Keep the moves for the cross-file C-LSP, which walks the raw tree again
 * (CBMFileResult.scope_moves). A definition inside a restored one has its
 * namespace, so the outermost ones are enough. Sorts the moves. */
static void cbm_keep_scope_moves(cbm_ns_restore_t *st) {
    CBMScopeMoveArray *kept = &st->pp_ctx->result->scope_moves;
    if (st->move_count == 0) {
        return;
    }
    qsort(st->moves, (size_t)st->move_count, sizeof(*st->moves), cbm_body_move_cmp);
    kept->items = (CBMScopeMove *)cbm_arena_alloc(st->pp_ctx->arena,
                                                  (size_t)st->move_count * sizeof(*kept->items));
    for (int m = 0; kept->items && m < st->move_count; m++) {
        const cbm_body_move_t *mv = &st->moves[m];
        uint32_t covered = kept->count > 0 ? kept->items[kept->count - 1].end_line : 0;
        if (mv->end_line > covered) {
            uint32_t start = mv->start_line > covered ? mv->start_line : covered + 1;
            kept->items[kept->count++] = (CBMScopeMove){mv->from, mv->to, start, mv->end_line};
        }
    }
}

/* The callee of a call as it is written at `text`, as a QN suffix (`a::f<T>(x)`
 * is `a.f`), or NULL when it is no plain or `::`-qualified name. */
static const char *cbm_written_callee(CBMArena *a, const char *text, size_t len, bool *is_global) {
    *is_global = false;
    size_t n = 0;
    while (n < len && (cbm_identifier_char(text[n]) || text[n] == ':')) {
        n++;
    }
    if (n == len || (text[n] != '(' && text[n] != '<')) {
        return NULL;
    }
    *is_global = n >= 2 && text[0] == ':' && text[1] == ':';
    char *name = (char *)cbm_arena_alloc(a, n + 1);
    if (!name) {
        return NULL;
    }
    size_t w = 0;
    for (size_t i = 0; i < n; i++) {
        if (text[i] != ':') {
            name[w++] = text[i];
        } else if (w > 0 && name[w - 1] != '.') {
            name[w++] = '.';
        }
    }
    name[w] = '\0';
    return name;
}

/* Both passes resolve against the raw defs, so a call to one of several defs
 * that shared the QN moves [0, count) leave behind names all of them. Pick the
 * one C++ lookup finds: the written name in the caller's scopes, innermost
 * first. A member call does not say its scope and keeps its target. */
static void cbm_retarget_shared_callees(cbm_ns_restore_t *st, int count) {
    const CBMExtractCtx *ctx = st->pp_ctx;
    CBMResolvedCallArray *calls = &ctx->result->resolved_calls;
    for (int i = 0; i < calls->count; i++) {
        CBMResolvedCall *c = &calls->items[i];
        bool raw = c->source_origin != CBM_SOURCE_ORIGIN_PREPROCESSED;
        bool shared = false;
        for (int m = 0; m < count && c->callee_qn && !shared; m++) {
            shared = strcmp(st->moves[m].from, c->callee_qn) == 0;
        }
        if (!shared || !c->caller_qn || c->site_end_byte <= c->site_start_byte ||
            c->site_end_byte > (uint32_t)(raw ? st->source_len : ctx->source_len)) {
            continue;
        }
        bool is_global = false;
        const char *name =
            cbm_written_callee(ctx->arena, (raw ? st->source : ctx->source) + c->site_start_byte,
                               c->site_end_byte - c->site_start_byte, &is_global);
        const char *target = NULL;
        if (name && is_global) {
            const char *qn = ctx->module_qn
                                 ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name)
                                 : NULL;
            if (qn && strcmp(qn, c->callee_qn) != 0) {
                for (int m = 0; m < count && !target; m++) {
                    if (strcmp(st->moves[m].from, c->callee_qn) == 0 &&
                        strcmp(st->moves[m].to, qn) == 0) {
                        target = st->moves[m].to;
                    }
                }
            }
        } else {
            for (int scope = (int)strlen(c->caller_qn); name && !target && scope > 0;) {
                while (scope > 0 && c->caller_qn[scope] != '.') {
                    scope--;
                }
                const char *qn =
                    cbm_arena_sprintf(ctx->arena, "%.*s.%s", scope, c->caller_qn, name);
                if (!qn || strcmp(qn, c->callee_qn) == 0) {
                    break;
                }
                for (int m = 0; m < count && !target; m++) {
                    if (strcmp(st->moves[m].from, c->callee_qn) == 0 &&
                        strcmp(st->moves[m].to, qn) == 0) {
                        target = st->moves[m].to;
                    }
                }
                scope--;
            }
        }
        if (target) {
            c->callee_qn = target;
        }
    }
}

/* Restore every namespace the raw parse lost, then move what the raw pass
 * recorded under the old QNs: everywhere when nothing else uses the old QN,
 * else only inside the restored definition's own lines. */
static void cbm_restore_lost_namespaces(cbm_ns_restore_t *st) {
    st->raw_by_name = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, (uint32_t)st->raw_count);
    st->raw_next =
        (int *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, ((size_t)st->raw_count + 1) * sizeof(int));
    if (!st->raw_by_name || !st->raw_next) {
        cbm_ht_free(st->raw_by_name);
        cbm_free(CBM_MEM_CLASS_EXTRACT, st->raw_next);
        return;
    }
    for (int j = st->raw_count; j > 0; j--) {
        const char *name = st->pp_ctx->result->defs.items[j - 1].name;
        if (name) {
            st->raw_next[j - 1] =
                (int)(intptr_t)cbm_ht_set(st->raw_by_name, name, (void *)(intptr_t)j);
        }
    }
    const char *scope[CBM_NS_DEPTH_MAX + 1] = {NULL};
    int depth = 0;
    TSTreeCursor cur = ts_tree_cursor_new(st->pp_ctx->root);
    for (;;) {
        TSNode node = ts_tree_cursor_current_node(&cur);
        const char *kind = ts_node_type(node);
        const char *members = scope[depth];
        bool enter = depth == 0 || strcmp(kind, "declaration_list") == 0 ||
                     strcmp(kind, "linkage_specification") == 0 || strcmp(kind, "ERROR") == 0 ||
                     (cbm_is_namespace_scope_kind(st->pp_ctx->language, kind) &&
                      cbm_restore_namespace_node(st, node, scope[depth], &members));
        if (enter && depth < CBM_NS_DEPTH_MAX && ts_tree_cursor_goto_first_child(&cur)) {
            scope[++depth] = members;
            continue;
        }
        while (depth > 0 && !ts_tree_cursor_goto_next_sibling(&cur)) {
            ts_tree_cursor_goto_parent(&cur);
            depth--;
        }
        if (depth == 0) {
            break;
        }
    }
    ts_tree_cursor_delete(&cur);
    cbm_ht_free(st->raw_by_name);
    cbm_free(CBM_MEM_CLASS_EXTRACT, st->raw_next);

    cbm_requalify_rule_t *rules = NULL;
    int rule_count = 0;
    int kept = 0;
    cbm_mark_shared_moves(st);
    cbm_keep_scope_moves(st);
    for (int m = 0; m < st->move_count; m++) {
        if (st->moves[m].shared) {
            st->moves[kept++] = st->moves[m];
        } else {
            cbm_requalify_push(&rules, &rule_count, st->move_count, st->moves[m].from,
                               st->moves[m].to, false);
        }
    }
    CBMFileResult *result = st->pp_ctx->result;
    cbm_requalify_method_bodies(result, st->moves, kept, st->source, st->source_len, st->raw_rw);
    if (rule_count > 0) {
        cbm_requalify_result(st->pp_ctx->arena, result, rules, rule_count);
    }
    cbm_retarget_shared_callees(st, kept);
    cbm_free(CBM_MEM_CLASS_EXTRACT, rules);
    cbm_free(CBM_MEM_CLASS_EXTRACT, st->moves);
}

/* Only a parse that lost structure wholesale is worth a second parse: the raw
 * root is itself an ERROR, or one top-most error region spans this many lines.
 * Small local errors (a macro the grammar cannot read) are the common case —
 * about half the kernel's C files have one — and the projection cannot fix
 * them; the gate keeps the extra parse to ~1% of kernel C bytes (sampled). */
enum { CBM_PROJ_MIN_ERROR_LINES = 20 };

/* True when the projected callable `d` is a raw artifact the rescue above has
 * already corrected in `defs`, minted again because the projection keeps the
 * export macro (#3335): the misread head of a type that is there, or a def that
 * is there at the same site with more of its scope. A constructor on its
 * class's own line is a member of that type, not a misread head. */
static bool cbm_projected_def_is_corrected(const CBMDefinition *defs, int count, size_t module_len,
                                           const CBMDefinition *d) {
    for (int k = 0; k < count; k++) {
        const CBMDefinition *h = &defs[k];
        if (!h->qualified_name || !h->name) {
            continue;
        }
        if (cbm_callable_misreads_type(d, h) &&
            !(d->parent_class && strcmp(d->parent_class, h->qualified_name) == 0)) {
            return true;
        }
        if (h->start_line == d->start_line && strcmp(h->name, d->name) == 0 &&
            cbm_def_label_is_callable(h->label)) {
            size_t len = strlen(h->qualified_name);
            size_t scope = cbm_qn_scope_len(h->qualified_name, len, h->name, strlen(h->name));
            if (scope > module_len &&
                cbm_qn_lacks_namespace(d->qualified_name, h->qualified_name, module_len, scope)) {
                return true;
            }
        }
    }
    return false;
}

/* Adopt from the projection only what the raw pass lost: a Function/Method
 * def that overlaps a raw ERROR region, whose QN no def already holds, whose
 * name is on its first raw line, whose span has definition syntax (the #961
 * gates), and that is no artifact corrected before (#3335). Everything else
 * the projected walk produced is discarded. */
static void cbm_rescue_defs_from_projection(CBMExtractCtx *raw_ctx, const TSLanguage *ts_lang) {
    CBMFileResult *result = raw_ctx->result;
    if (!ts_node_has_error(raw_ctx->root)) {
        return;
    }
    cbm_error_regions_t regs = {{0}, {0}, 0, 0};
    bool broken = strcmp(ts_node_type(raw_ctx->root), "ERROR") == 0;
    if (broken) {
        /* The whole file failed: every line is error territory. */
        regs.starts[0] = 1;
        regs.ends[0] = ts_node_end_point(raw_ctx->root).row + 1;
        regs.count = 1;
    } else {
        cbm_collect_error_regions(raw_ctx->root, &regs, raw_ctx->source, raw_ctx->source_len);
        for (int r = 0; r < regs.count && !broken; r++) {
            broken = regs.ends[r] >= regs.starts[r] + CBM_PROJ_MIN_ERROR_LINES;
        }
    }
    if (!broken) {
        return;
    }
    char *projected = cbm_first_branch_projection(raw_ctx->source, raw_ctx->source_len);
    if (!projected) {
        return;
    }
    TSParser *parser = get_thread_parser(ts_lang, raw_ctx->language);
    TSTree *tree = NULL;
    if (parser) {
        ts_parser_reset(parser);
        TSParseOptions opts = {0};
        /* The projection keeps the raw source's length and line structure,
         * so it is parsed under the same terminated-last-line rule (#2078). */
        tree = cbm_parse_source(parser, projected, (uint32_t)raw_ctx->source_len, opts);
    }
    CBMHashTable *held = tree ? cbm_ht_create(CBM_SZ_256) : NULL;
    if (held) {
        for (int i = 0; i < result->defs.count; i++) {
            if (result->defs.items[i].qualified_name) {
                cbm_ht_set(held, result->defs.items[i].qualified_name, &result->defs.items[i]);
            }
        }
        CBMExtractCtx pctx = {
            .arena = raw_ctx->arena,
            .scratch = raw_ctx->scratch,
            .result = result,
            .source = projected,
            .source_len = raw_ctx->source_len,
            .language = raw_ctx->language,
            .project = raw_ctx->project,
            .rel_path = raw_ctx->rel_path,
            .module_qn = result->module_qn,
            .root = ts_tree_root_node(tree),
        };
        int before = result->defs.count;
        size_t module_len = result->module_qn ? strlen(result->module_qn) : 0;
        cbm_extract_definitions_without_module(&pctx);
        int w = before;
        for (int i = before; i < result->defs.count; i++) {
            CBMDefinition *d = &result->defs.items[i];
            bool adopt = d->name && d->qualified_name && cbm_def_label_is_callable(d->label) &&
                         !cbm_ht_has(held, d->qualified_name);
            bool overlaps = false;
            for (int r = 0; adopt && r < regs.count && !overlaps; r++) {
                overlaps = d->start_line <= regs.ends[r] && d->end_line >= regs.starts[r];
            }
            adopt =
                adopt && overlaps &&
                cbm_line_contains(raw_ctx->source, raw_ctx->source_len, d->start_line, d->name) &&
                cbm_span_contains_callable_def(raw_ctx->source, raw_ctx->source_len, d->start_line,
                                               d->end_line, d->name) &&
                !cbm_projected_def_is_corrected(result->defs.items, before, module_len, d);
            if (adopt) {
                result->defs.items[w++] = *d;
                cbm_ht_set(held, result->defs.items[w - 1].qualified_name,
                           &result->defs.items[w - 1]);
            }
        }
        result->defs.count = w;
        cbm_ht_free(held);
    }
    if (tree) {
        ts_tree_delete(tree);
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, projected);
}

/* Public entry: run the extraction and journal completion. The DONE mark on
 * every ordinary return (including error/timeout results) tells the crash
 * supervisor this file did NOT kill the worker — only a file whose S has no
 * D is a crash/hang suspect. */
CBMFileResult *cbm_extract_file(const char *source, int source_len, CBMLanguage language,
                                const char *project, const char *rel_path, int64_t timeout_micros,
                                const char **extra_defines, const char **include_paths) {
    CBMFileResult *r =
        cbm_extract_file_ex(source, source_len, language, project, rel_path, timeout_micros,
                            extra_defines, include_paths, NULL, NULL);
    return r;
}

/* The grammars built on tree-sitter-c: same set as cbm_conditional_block_types
 * minus C#, which has no backslash line splices. */
static bool c_splice_lang(CBMLanguage language) {
    return language == CBM_LANG_C || language == CBM_LANG_CPP || language == CBM_LANG_CUDA ||
           language == CBM_LANG_OBJC || language == CBM_LANG_GLSL || language == CBM_LANG_HLSL ||
           language == CBM_LANG_ISPC || language == CBM_LANG_SLANG;
}

/* #1546: these grammars read a backslash line splice inside a string literal
 * as an escape_sequence, `\` plus one character. With CRLF line endings that
 * character is the CR, the LF then ends the literal, and the rest of the
 * function, often the rest of the file, becomes one ERROR region.
 * Each `\` CR LF becomes space `\` LF: the same length, the line break in the
 * same place, so offsets and line numbers still refer to the file on disk and
 * the next line is byte-identical. Copied only when a splice is found. The
 * cross-file C/C++ LSP pass reads the file again and applies it too. */
const char *cbm_c_mask_crlf_splices(CBMArena *a, const char *source, int source_len) {
    if (!a || !source) {
        return source;
    }
    char *out = NULL;
    for (int i = 0; i + PAIR_LEN < source_len; i++) {
        if (source[i] != '\\' || source[i + SKIP_ONE] != '\r' || source[i + PAIR_LEN] != '\n') {
            continue;
        }
        if (!out) {
            out = (char *)cbm_arena_alloc(a, (size_t)source_len + SKIP_ONE);
            if (!out) {
                return source;
            }
            memcpy(out, source, (size_t)source_len);
            out[source_len] = '\0';
        }
        out[i] = ' ';
        out[i + SKIP_ONE] = '\\';
        i += PAIR_LEN;
    }
    return out ? out : source;
}

/* A copy of `source` to rewrite in place, NUL-terminated; NULL on failure. */
static char *parse_view_copy(CBMArena *a, const char *source, int source_len) {
    char *view = (char *)cbm_arena_alloc(a, (size_t)source_len + SKIP_ONE);
    if (view) {
        memcpy(view, source, (size_t)source_len);
        view[source_len] = '\0';
    }
    return view;
}

enum { FORTRAN_CONTINUATION_COLUMN = 5 }; /* column 6, counted from 0 */

/* Fixed-form Fortran keeps columns 1 to 5 for labels and comment marks. A line
 * whose text starts there with a letter that is no comment mark, or that ends
 * in the `&` of free form, says the file is free form, whatever its extension
 * (CP2K names free-form files `.F`). */
static bool fortran_is_fixed_form(const char *source, int source_len) {
    bool marks = false;
    for (int i = 0; i < source_len;) {
        int end = i;
        while (end < source_len && source[end] != '\n') {
            end++;
        }
        int last = end;
        while (last > i && isspace((unsigned char)source[last - 1])) {
            last--;
        }
        int first = i;
        while (first < last && source[first] == ' ') {
            first++;
        }
        char c = i < last ? source[i] : ' ';
        bool comment = c == 'C' || c == 'c' || c == '*' || (first < last && source[first] == '!');
        if (first < last && !comment && c != '#') {
            if (first - i < FORTRAN_CONTINUATION_COLUMN && isalpha((unsigned char)source[first])) {
                return false;
            }
            if (source[last - 1] == '&' && last - i <= 72) {
                return false;
            }
        }
        marks = marks || c == 'C' || c == 'c' || c == '*' ||
                (first - i == FORTRAN_CONTINUATION_COLUMN && first < last && source[first] != '!');
        i = end + SKIP_ONE;
    }
    return marks;
}

/* The grammar reads free form. In a fixed-form file a comment line starts with
 * C, c or * in column 1, and `C     CALL OLD(N)` became a call; each such mark
 * becomes `!`, and any continuation mark in column 6 becomes `&`. */
static const char *fortran_mask_fixed_form(CBMArena *a, const char *source, int source_len) {
    if (!a || !source || !fortran_is_fixed_form(source, source_len)) {
        return source;
    }
    char *view = parse_view_copy(a, source, source_len);
    if (!view) {
        return source;
    }
    for (int i = 0; i < source_len;) {
        int end = i;
        while (end < source_len && source[end] != '\n') {
            end++;
        }
        if (source[i] == 'C' || source[i] == 'c' || source[i] == '*') {
            view[i] = '!';
        } else if (end - i > FORTRAN_CONTINUATION_COLUMN &&
                   strncmp(source + i, "     ", FORTRAN_CONTINUATION_COLUMN) == 0) {
            char mark = source[i + FORTRAN_CONTINUATION_COLUMN];
            if (!isspace((unsigned char)mark) && mark != '0' && mark != '!') {
                view[i + FORTRAN_CONTINUATION_COLUMN] = '&';
            }
        }
        i = end + SKIP_ONE;
    }
    return view;
}

/* The bytes the grammar parses. Fixed-form Fortran is rewritten to the free
 * form its grammar reads. PHP that leaves PHP mode (`?> markup <?php`)
 * is parsed with its markup blanked (#2000), and a C-family line splice before
 * a CRLF is rewritten (#1546); both rewrites keep the length and every line
 * break, so offsets and line numbers still refer to the file on disk. Every
 * other language parses the file as it is. */
static const char *extract_parse_bytes(CBMArena *a, CBMLanguage language, const char *source,
                                       int source_len) {
    if (language == CBM_LANG_PHP) {
        return cbm_php_mask_inline_html(a, source, source_len);
    }
    if (c_splice_lang(language)) {
        return cbm_c_mask_crlf_splices(a, source, source_len);
    }
    if (language == CBM_LANG_FORTRAN) {
        return fortran_mask_fixed_form(a, source, source_len);
    }
    return source;
}

/* The Swift grammar rejects conditional directives in type bodies. Mask only
 * real AST directive tokens, so strings/comments and source coordinates survive. */
static bool swift_mask_conditional_node(CBMArena *a, TSNode node, const char *source,
                                        int source_len, char **masked) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "#if") == 0 || strcmp(kind, "#elseif") == 0 || strcmp(kind, "#else") == 0 ||
        strcmp(kind, "#endif") == 0) {
        if (!*masked) {
            *masked = cbm_arena_strndup(a, source, (size_t)source_len);
            if (!*masked) {
                return false;
            }
        }
        for (uint32_t i = ts_node_start_byte(node);
             i < (uint32_t)source_len && source[i] != '\n' && source[i] != '\r'; i++) {
            (*masked)[i] = ' ';
        }
    } else if (*masked &&
               (strcmp(kind, "comment") == 0 || strcmp(kind, "multiline_comment") == 0)) {
        for (uint32_t i = ts_node_start_byte(node);
             i < ts_node_end_byte(node) && i < (uint32_t)source_len; i++) {
            (*masked)[i] = source[i];
        }
    }
    return true;
}

static const char *swift_mask_conditional_directives(CBMArena *a, TSNode root, const char *source,
                                                     int source_len) {
    char *masked = NULL;
    TSTreeCursor cursor = ts_tree_cursor_new(root);
    bool more = true;
    while (more) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (!swift_mask_conditional_node(a, node, source, source_len, &masked)) {
            break;
        }
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                more = false;
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
    return masked ? masked : source;
}

/* Lines the error regions of this tree cover; a region past the cap counts one. */
static uint64_t swift_error_lines(TSTree *tree, const char *source, int source_len) {
    cbm_error_regions_t regions = {{0}, {0}, 0, 0};
    cbm_collect_error_regions(ts_tree_root_node(tree), &regions, source, source_len);
    uint64_t lines = (uint64_t)regions.dropped;
    for (int i = 0; i < regions.count; i++) {
        lines += regions.ends[i] - regions.starts[i] + SKIP_ONE;
    }
    return lines;
}

/* The lines a tree reads as errors, as the parse-coverage report counts them:
 * a root that is itself ERROR is the whole file. */
static uint64_t groovy_error_lines(TSTree *tree, const char *source, int source_len) {
    TSNode root = ts_tree_root_node(tree);
    if (strcmp(ts_node_type(root), "ERROR") == 0) {
        return cbm_source_line_count(source, source_len);
    }
    return swift_error_lines(tree, source, source_len);
}

/* Groovy: tree-sitter-groovy reads a doc comment (one opened by a slash and
 * two stars) as a groovy_doc node, which its grammar admits only in some
 * places. Before a class member it is a syntax error that can cost the class
 * and every member after it, when the comment text does not end in a period
 * (`{@inheritDoc}`; nextflow: about a fifth of its methods). As a plain block
 * comment it parses. The view replaces the second star of each such
 * opener with a space: same length, so every byte offset and point is the
 * source's own, and node text, read from the real source, keeps the doc opener
 * (docstrings stay doc comments). An opener followed at once by a slash is the
 * empty comment and is left alone. Returns `source` when nothing changes. */
static const char *groovy_mask_doc_comments(CBMArena *a, const char *source, int source_len) {
    char *view = NULL;
    for (int i = 0; i + 2 < source_len; i++) {
        if (source[i] != '/' || source[i + 1] != '*' || source[i + 2] != '*' ||
            (i + 3 < source_len && source[i + 3] == '/')) {
            continue;
        }
        if (!view) {
            view = (char *)cbm_arena_alloc(a, (size_t)source_len + 1);
            if (!view) {
                return source;
            }
            memcpy(view, source, (size_t)source_len);
            view[source_len] = '\0';
        }
        view[i + 2] = ' ';
    }
    return view ? view : source;
}

/* Keep the doc-comment view's parse only when it reads more of the file. */
static TSTree *groovy_retry_doc_parse(CBMArena *a, TSParser *parser, TSTree *tree,
                                      CBMLanguage language, const char *source, int source_len,
                                      TSParseOptions opts) {
    if (!tree || language != CBM_LANG_GROOVY || !ts_node_has_error(ts_tree_root_node(tree))) {
        return tree;
    }
    const char *view = groovy_mask_doc_comments(a, source, source_len);
    if (view == source) {
        return tree;
    }
    ts_parser_reset(parser);
    TSTree *retry = cbm_parse_source(parser, view, (uint32_t)source_len, opts);
    if (retry && groovy_error_lines(retry, view, source_len) <
                     groovy_error_lines(tree, source, source_len)) {
        ts_tree_delete(tree);
        return retry;
    }
    if (retry) {
        ts_tree_delete(retry);
    }
    return tree;
}

/* `<<` with no closing line is a scan to the end of the file; stop after these. */
enum { BASH_HEREDOC_MAX_UNENDED = 64 };

typedef struct {
    int op;       /* offset of `<<` */
    int word_end; /* just past the delimiter */
    int body;     /* first byte of the body */
    int end;      /* just past the closing delimiter */
    bool expands; /* unquoted delimiter: bash expands the body */
} bash_heredoc_t;

/* End of the logical line holding `i`: a backslash joins the next line to it. */
static int bash_logical_line_end(const char *source, int source_len, int i) {
    while (i < source_len && (source[i] != '\n' || (i > 0 && source[i - 1] == '\\'))) {
        i++;
    }
    return i;
}

/* Reads the delimiter after `<<` or `<<-` into *word and *word_len. */
static bool bash_heredoc_word(const char *source, int source_len, bash_heredoc_t *h, int *word,
                              int *word_len) {
    int i = h->op + PAIR_LEN;
    if (i < source_len && source[i] == '-') {
        i++;
    }
    while (i < source_len && (source[i] == ' ' || source[i] == '\t')) {
        i++;
    }
    char quote = '\0';
    if (i < source_len && (source[i] == '\'' || source[i] == '"' || source[i] == '\\')) {
        quote = source[i++];
    }
    h->expands = quote == '\0';
    *word = i;
    while (i < source_len && (isalnum((unsigned char)source[i]) || source[i] == '_' ||
                              source[i] == '-' || source[i] == '.')) {
        i++;
    }
    *word_len = i - *word;
    if (quote == '\'' || quote == '"') {
        if (i >= source_len || source[i] != quote) {
            return false;
        }
        i++;
    }
    h->word_end = i;
    return *word_len > 0;
}

/* True when source[from, to) opens a heredoc with this delimiter. */
static bool bash_opens_heredoc(const char *source, int from, int to, int word, int word_len) {
    for (int i = from; i + SKIP_ONE < to; i++) {
        bash_heredoc_t inner = {.op = i};
        int inner_word = 0;
        int inner_len = 0;
        if (source[i] == '<' && source[i + SKIP_ONE] == '<' &&
            bash_heredoc_word(source, to, &inner, &inner_word, &inner_len) &&
            inner_len == word_len &&
            memcmp(source + inner_word, source + word, (size_t)word_len) == 0) {
            return true;
        }
    }
    return false;
}

/* Finds the line that is exactly the delimiter. A body that opens the same
 * heredoc again means the first `<<` was text (a comment, a usage string). */
static bool bash_heredoc_close(const char *source, int source_len, bash_heredoc_t *h, int word,
                               int word_len) {
    bool strip_tabs = source[h->op + PAIR_LEN] == '-';
    for (int line = h->body; line < source_len;) {
        const char *nl = memchr(source + line, '\n', (size_t)(source_len - line));
        int eol = nl ? (int)(nl - source) : source_len;
        int start = line;
        while (strip_tabs && start < eol && source[start] == '\t') {
            start++;
        }
        int stop = eol > start && source[eol - SKIP_ONE] == '\r' ? eol - SKIP_ONE : eol;
        if (stop - start == word_len &&
            memcmp(source + start, source + word, (size_t)word_len) == 0) {
            h->end = stop;
            return true;
        }
        if (bash_opens_heredoc(source, line, eol, word, word_len)) {
            return false;
        }
        line = eol + SKIP_ONE;
    }
    return false;
}

static void bash_blank(char *view, int from, int to) {
    for (int i = from; i < to; i++) {
        if (view[i] != '\n' && view[i] != '\r') {
            view[i] = ' ';
        }
    }
}

/* Just past the `$name`, `${...}` or `$(...)` at `i`: `i` when it is none of
 * these, more than `end` when it never closes. */
static int bash_expansion_end(const char *source, int i, int end) {
    int j = i + SKIP_ONE;
    if (j < end && (isalpha((unsigned char)source[j]) || source[j] == '_')) {
        while (j < end && (isalnum((unsigned char)source[j]) || source[j] == '_')) {
            j++;
        }
        return j;
    }
    bool arithmetic = j + SKIP_ONE < end && source[j] == '(' && source[j + SKIP_ONE] == '(';
    if (j >= end || (source[j] != '(' && source[j] != '{') || arithmetic) {
        return i;
    }
    char open = source[j];
    char close = open == '(' ? ')' : '}';
    for (int depth = 0; j < end; j++) {
        if (source[j] == open) {
            depth++;
        } else if (source[j] == close && --depth == 0) {
            return j + SKIP_ONE;
        }
    }
    return end + SKIP_ONE;
}

/* Blanks a heredoc body. What bash expands in it stays, each expansion as the
 * target of a `<`: a statement of redirects alone has no command name. */
static void bash_blank_heredoc_body(char *view, const char *source, const bash_heredoc_t *h) {
    bash_blank(view, h->body, h->end);
    for (int i = h->body; h->expands && i < h->end; i++) {
        if (source[i] == '\\') {
            i++;
            continue;
        }
        int past = source[i] == '$' ? bash_expansion_end(source, i, h->end) : i;
        if (past > h->end) {
            return;
        }
        if (past == i) {
            continue;
        }
        memcpy(view + i, source + i, (size_t)(past - i));
        if (i > h->body && view[i - SKIP_ONE] == ' ') {
            view[i - SKIP_ONE] = '<';
        }
        i = past - SKIP_ONE;
    }
}

/* Where the last `|`, `;` or `&&` of a line stands, -1 without one. A command
 * follows a heredoc on its own line when this lies behind the delimiter; found
 * once per line, however many heredocs the line opens. */
static int bash_last_separator(const char *source, int from, int line_end) {
    for (int i = line_end - SKIP_ONE; i >= from; i--) {
        if (source[i] == '|' || source[i] == ';' ||
            (source[i] == '&' && i + SKIP_ONE < line_end && source[i + SKIP_ONE] == '&')) {
            return i;
        }
    }
    return -SKIP_ONE;
}

/* Bash: tree-sitter-bash reads the rest of a heredoc's line (`cat <<EOF | while
 * read -r l; do`) as part of the heredoc redirect. When that opens a block, the
 * block's own body starts only after the heredoc, so the heredoc text is parsed
 * as commands and the rest of the file is lost (#1626). The view blanks the
 * operator, delimiter and body of such a heredoc: same length and line breaks,
 * so every offset is the source's own. Returns `source` when nothing changes. */
static const char *bash_mask_heredocs(CBMArena *a, const char *source, int source_len) {
    char *view = NULL;
    int unended = 0;
    int line_end = 0;
    int separator = -SKIP_ONE; /* the line's last */
    int next = 0;              /* where the line after this one, or its next heredoc body, starts */
    for (int i = 0; i + PAIR_LEN < source_len && unended < BASH_HEREDOC_MAX_UNENDED; i++) {
        if (i >= line_end) {
            i = next > i ? next : i;
            line_end = bash_logical_line_end(source, source_len, i);
            separator = bash_last_separator(source, i, line_end);
            next = line_end + SKIP_ONE;
        }
        if (i + PAIR_LEN >= source_len || source[i] != '<' || source[i + SKIP_ONE] != '<') {
            continue;
        }
        if (source[i + PAIR_LEN] == '<') { /* here-string */
            i += PAIR_LEN;
            continue;
        }
        bash_heredoc_t h = {.op = i, .body = next};
        int word = 0;
        int word_len = 0;
        if (!bash_heredoc_word(source, source_len, &h, &word, &word_len)) {
            continue;
        }
        if (!bash_heredoc_close(source, source_len, &h, word, word_len)) {
            unended++;
            continue;
        }
        next = h.end;
        if (separator < h.word_end) {
            continue;
        }
        if (!view) {
            view = cbm_arena_strndup(a, source, (size_t)source_len);
            if (!view) {
                return source;
            }
        }
        bash_blank(view, h.op, h.word_end);
        bash_blank_heredoc_body(view, source, &h);
    }
    return view ? view : source;
}

typedef struct {
    uint64_t file_lines;
    uint64_t lines;
} bash_open_heredoc_t;

static void bash_count_open_heredoc(TSNode node, void *arg) {
    bash_open_heredoc_t *open = (bash_open_heredoc_t *)arg;
    if (!ts_node_is_missing(node) || strcmp(ts_node_type(node), "heredoc_end") != 0) {
        return;
    }
    uint64_t row = ts_node_start_point(ts_node_parent(node)).row;
    open->lines += open->file_lines > row ? open->file_lines - row : 0;
}

/* A heredoc that never closed took the lines down to the end of the file. The
 * coverage report leaves that MISSING node out as an absent final newline, so a
 * negative length makes the walk visit it. */
static uint64_t bash_lost_lines(TSTree *tree, const char *source, int source_len) {
    bash_open_heredoc_t open = {cbm_source_line_count(source, source_len), 0};
    cbm_walk_error_nodes(ts_tree_root_node(tree), source, -1, bash_count_open_heredoc, &open);
    return groovy_error_lines(tree, source, source_len) + open.lines;
}

/* Keep the heredoc view's parse only when it reads more of the file. */
static TSTree *bash_retry_heredoc_parse(CBMArena *a, TSParser *parser, TSTree *tree,
                                        CBMLanguage language, const char *source, int source_len,
                                        TSParseOptions opts) {
    if (!tree || language != CBM_LANG_BASH || !ts_node_has_error(ts_tree_root_node(tree))) {
        return tree;
    }
    const char *view = bash_mask_heredocs(a, source, source_len);
    if (view == source) {
        return tree;
    }
    ts_parser_reset(parser);
    TSTree *retry = cbm_parse_source(parser, view, (uint32_t)source_len, opts);
    if (retry &&
        bash_lost_lines(retry, view, source_len) < bash_lost_lines(tree, source, source_len)) {
        ts_tree_delete(tree);
        return retry;
    }
    if (retry) {
        ts_tree_delete(retry);
    }
    return tree;
}

/* Masking can also make a file read worse: an `#error` line from a dropped
 * branch stays in a type body. Keep the re-parse only when its error regions
 * cover no more lines than the first parse's (#2061). Counting regions instead
 * would reject a re-parse that splits one large region into a few small ones. */
static TSTree *swift_retry_conditional_parse(CBMArena *a, TSParser *parser, TSTree *tree,
                                             CBMLanguage language, const char *source,
                                             int source_len, TSParseOptions opts) {
    if (!tree || language != CBM_LANG_SWIFT || !ts_node_has_error(ts_tree_root_node(tree))) {
        return tree;
    }
    const char *masked =
        swift_mask_conditional_directives(a, ts_tree_root_node(tree), source, source_len);
    if (masked == source) {
        return tree;
    }
    ts_parser_reset(parser);
    TSTree *retry = cbm_parse_source(parser, masked, (uint32_t)source_len, opts);
    if (retry && swift_error_lines(retry, masked, source_len) <=
                     swift_error_lines(tree, source, source_len)) {
        ts_tree_delete(tree);
        return retry;
    }
    if (retry) {
        ts_tree_delete(retry);
    }
    return tree;
}

/* Initial block for the per-file traversal scratch arena, chosen by measuring
 * arena_grow on a 14k-file TypeScript tree: it fires on one file in 12,000 at
 * both this size and at 1 MB, and on most files at 256 KB, where the two
 * channel walks alone are exactly 262144 bytes. 512 KB therefore buys the same
 * growth behaviour as 1 MB for half the resident block per worker. It is also
 * exactly MI_LARGE_MAX_OBJ_SIZE in the vendored mimalloc
 * (vendored/mimalloc/include/mimalloc/types.h:426, MI_LARGE_PAGE_SIZE/8 with
 * MI_ENABLE_LARGE_PAGES defaulting to 1 at :115 and not overridden here), so
 * the block is still bin-allocated from a large page. Growth is not free at
 * this size for the same reason: arena_grow doubles to 1 MiB, which is above
 * that bound and so a singleton OS allocation. One file in twelve thousand
 * pays it, which is why the cost is accepted. */
enum { CBM_EXTRACT_SCRATCH_BLOCK = CBM_SZ_512 * CBM_SZ_1K };
enum { CBM_EXTRACT_SCRATCH_KEEP_BYTES = 4 * CBM_SZ_1K * CBM_SZ_1K };

/* The #1735 value-row exclusion is always on. Test builds can turn it off for
 * one file (CBM_TEST_SQL_FULL_PARSE_ON=<rel_path substring>) so a test can
 * compare the excluded parse against the full one on the same source. */
static bool cbm_sql_values_exclusion_on(const char *rel_path) {
#ifdef CBM_ENABLE_TEST_SEAMS
    const char *full_on = getenv("CBM_TEST_SQL_FULL_PARSE_ON");
    if (full_on && full_on[0] && rel_path && strstr(rel_path, full_on)) {
        return false;
    }
#else
    (void)rel_path;
#endif
    return true;
}

/* Drop the entries a branch view re-extracted from code outside the
 * conditionals: a definition with a QN the file already has at the same line,
 * an import with the same name and path. */
static void cpp_view_drop_seen(CBMFileResult *r, int defs_before, int imports_before) {
    int w = defs_before;
    for (int i = defs_before; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        bool seen = false;
        for (int j = 0; j < w && !seen; j++) {
            const CBMDefinition *e = &r->defs.items[j];
            seen = e->start_line == d->start_line && e->qualified_name && d->qualified_name &&
                   strcmp(e->qualified_name, d->qualified_name) == 0;
        }
        if (!seen) {
            r->defs.items[w++] = *d;
        }
    }
    r->defs.count = w;
    w = imports_before;
    for (int i = imports_before; i < r->imports.count; i++) {
        const CBMImport *m = &r->imports.items[i];
        bool seen = false;
        for (int j = 0; j < w && !seen; j++) {
            const CBMImport *e = &r->imports.items[j];
            seen = e->local_name && m->local_name && e->module_path && m->module_path &&
                   strcmp(e->local_name, m->local_name) == 0 &&
                   strcmp(e->module_path, m->module_path) == 0;
        }
        if (!seen) {
            r->imports.items[w++] = *m;
        }
    }
    r->imports.count = w;
}

/* Haskell: the scanner parses the first branch of an #if group and swallows
 * the rest up to #endif as one token, so what is written once per
 * configuration (a definition, an import, a call in the other branch) was
 * seen in its first variant only. Every further branch is parsed as its own
 * view (cpp_branch_views.h: same bytes and lines, the other branches and the
 * conditional lines blanked) and extracted into the same result, under the
 * raw parse's budget. A definition at another line under a QN the file
 * already has is that definition's variant; the graph keeps one identity with
 * both spans. Calls and usages outside the conditionals come back as
 * duplicates, which the pipeline dedups by caller and callee. The raw parse
 * alone decides the file's parse status. */
static void extract_cpp_branch_views(const CBMExtractCtx *raw, const TSLanguage *ts_lang,
                                     int64_t timeout_micros) {
    int views = cbm_cpp_branch_view_count(raw->arena, raw->source, raw->source_len);
    for (int v = 1; v <= views; v++) {
        char *view = cbm_cpp_branch_view(raw->arena, raw->source, raw->source_len, v);
        TSParser *parser = view ? get_thread_parser(ts_lang, raw->language) : NULL;
        if (!parser) {
            return;
        }
        ts_parser_reset(parser);
        TSParseOptions opts = {0};
        CBMParseBudget budget = {0}; // cppcheck-suppress unreadVariable
        if (timeout_micros > 0) {
            uint64_t budget_ns = (uint64_t)timeout_micros * USEC_TO_NSEC;
            budget.cpu_deadline_ns = cbm_thread_cpu_time_ns() + budget_ns;
            budget.wall_ceiling_ns = now_ns() + budget_ns * CBM_PARSE_WALL_CEILING_FACTOR;
            opts.payload = &budget;
            opts.progress_callback = cbm_timeout_cb;
        }
        /* A view keeps the raw source's length and line structure, so it is
         * parsed under the same terminated-last-line rule (#2078). */
        TSTree *tree = cbm_parse_source(parser, view, (uint32_t)raw->source_len, opts);
        if (!tree) {
            return;
        }
        CBMExtractCtx vctx = {
            .arena = raw->arena,
            .scratch = raw->scratch,
            .result = raw->result,
            .source = view,
            .source_len = raw->source_len,
            .language = raw->language,
            .project = raw->project,
            .rel_path = raw->rel_path,
            .module_qn = raw->module_qn,
            .root = ts_tree_root_node(tree),
            .macro_table = raw->macro_table,
            .return_type_table = raw->return_type_table,
            .walk_budget_nodes = cbm_walk_max_nodes(),
        };
        int defs_before = raw->result->defs.count;
        int imports_before = raw->result->imports.count;
        cbm_extract_definitions(&vctx);
        cbm_extract_imports(&vctx);
        cbm_extract_unified(&vctx);
        cpp_view_drop_seen(raw->result, defs_before, imports_before);
        ts_tree_delete(tree);
    }
}

/* ── Innermost enclosing Function/Method per call (#1527) ──────────────
 * The call-context metrics attribute each call to the Function/Method def with
 * the SMALLEST line span containing the call's line, ties to the lowest def
 * index. Scanning every def for every call made that O(calls x defs) per file
 * -- quadratic in file size, the largest single cost on a module with
 * thousands of methods. The sweep below gives the identical answer in
 * O((calls + defs) log defs): calls in line order, candidates entering a
 * min-heap keyed (span, index) once their start line is reached and leaving it
 * lazily once their end line has passed -- lines only grow, so a def that has
 * ended never contains a later call. The heap top is then the smallest
 * (span, index) among the defs that contain the line. */
static bool enclosing_is_callable(const CBMDefinition *d) {
    return d->name && d->label &&
           (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0);
}

/* The reference answer for one line (and the path when the sweep's arrays
 * cannot be allocated). */
static int cbm_enclosing_callable_scan(const CBMFileResult *result, int line) {
    int best = -1;
    int best_span = -1;
    for (int di = 0; di < result->defs.count; di++) {
        const CBMDefinition *d = &result->defs.items[di];
        CBM_LSP_WORK(1);
        if (!enclosing_is_callable(d)) {
            continue;
        }
        if ((int)d->start_line <= line && line <= (int)d->end_line) {
            int span = (int)d->end_line - (int)d->start_line;
            if (best < 0 || span < best_span) {
                best_span = span;
                best = di;
            }
        }
    }
    return best;
}

static CBM_TLS const CBMFileResult *tl_enclosing_result;

static int enclosing_def_by_start(const void *a, const void *b) {
    int ia = *(const int *)a;
    int ib = *(const int *)b;
    uint32_t la = tl_enclosing_result->defs.items[ia].start_line;
    uint32_t lb = tl_enclosing_result->defs.items[ib].start_line;
    return la < lb ? -1 : la > lb ? 1 : ia - ib;
}

static int enclosing_call_by_line(const void *a, const void *b) {
    int ia = *(const int *)a;
    int ib = *(const int *)b;
    int la = tl_enclosing_result->calls.items[ia].start_line;
    int lb = tl_enclosing_result->calls.items[ib].start_line;
    return la < lb ? -1 : la > lb ? 1 : ia - ib;
}

/* Heap order: smaller span first, then smaller def index. */
static bool enclosing_heap_less(const CBMFileResult *r, int a, int b) {
    const CBMDefinition *da = &r->defs.items[a];
    const CBMDefinition *db = &r->defs.items[b];
    int sa = (int)da->end_line - (int)da->start_line;
    int sb = (int)db->end_line - (int)db->start_line;
    return sa != sb ? sa < sb : a < b;
}

static void enclosing_heap_push(const CBMFileResult *r, int *heap, int *n, int di) {
    int i = (*n)++;
    heap[i] = di;
    while (i > 0) {
        int parent = (i - 1) / 2;
        CBM_LSP_WORK(1);
        if (!enclosing_heap_less(r, heap[i], heap[parent])) {
            break;
        }
        int t = heap[i];
        heap[i] = heap[parent];
        heap[parent] = t;
        i = parent;
    }
}

static void enclosing_heap_pop(const CBMFileResult *r, int *heap, int *n) {
    heap[0] = heap[--(*n)];
    int i = 0;
    for (;;) {
        int l = (2 * i) + 1;
        int m = i;
        CBM_LSP_WORK(1);
        if (l < *n && enclosing_heap_less(r, heap[l], heap[m])) {
            m = l;
        }
        if (l + 1 < *n && enclosing_heap_less(r, heap[l + 1], heap[m])) {
            m = l + 1;
        }
        if (m == i) {
            break;
        }
        int t = heap[i];
        heap[i] = heap[m];
        heap[m] = t;
        i = m;
    }
}

/* enclosing[ci] = innermost Function/Method def index for call ci, or -1.
 * Returns NULL when the working arrays cannot be allocated; the caller then
 * asks cbm_enclosing_callable_scan per call (same answer, old cost). */
static int *cbm_enclosing_callables(const CBMFileResult *result, int call_count) {
    int def_count = result->defs.count;
    if (call_count <= 0) {
        return NULL;
    }
    size_t call_bytes = (size_t)call_count * sizeof(int);
    size_t def_bytes = (size_t)(def_count > 0 ? def_count : 1) * sizeof(int);
    int *enclosing = cbm_alloc(CBM_MEM_CLASS_OTHER, call_bytes);
    int *call_order = cbm_alloc(CBM_MEM_CLASS_OTHER, call_bytes);
    int *cands = cbm_alloc(CBM_MEM_CLASS_OTHER, def_bytes);
    int *heap = cbm_alloc(CBM_MEM_CLASS_OTHER, def_bytes);
    if (!enclosing || !call_order || !cands || !heap) {
        cbm_free(CBM_MEM_CLASS_OTHER, enclosing);
        cbm_free(CBM_MEM_CLASS_OTHER, call_order);
        cbm_free(CBM_MEM_CLASS_OTHER, cands);
        cbm_free(CBM_MEM_CLASS_OTHER, heap);
        return NULL;
    }
    int ncand = 0;
    for (int di = 0; di < def_count; di++) {
        if (enclosing_is_callable(&result->defs.items[di])) {
            cands[ncand++] = di;
        }
    }
    for (int ci = 0; ci < call_count; ci++) {
        call_order[ci] = ci;
        enclosing[ci] = -1;
    }
    tl_enclosing_result = result;
    qsort(cands, (size_t)ncand, sizeof(int), enclosing_def_by_start);
    qsort(call_order, (size_t)call_count, sizeof(int), enclosing_call_by_line);
    tl_enclosing_result = NULL;

    int heap_n = 0;
    int next = 0;
    for (int k = 0; k < call_count; k++) {
        int ci = call_order[k];
        int line = result->calls.items[ci].start_line;
        while (next < ncand && (int)result->defs.items[cands[next]].start_line <= line) {
            enclosing_heap_push(result, heap, &heap_n, cands[next++]);
        }
        while (heap_n > 0 && (int)result->defs.items[heap[0]].end_line < line) {
            enclosing_heap_pop(result, heap, &heap_n);
        }
        enclosing[ci] = heap_n > 0 ? heap[0] : -1;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, call_order);
    cbm_free(CBM_MEM_CLASS_OTHER, cands);
    cbm_free(CBM_MEM_CLASS_OTHER, heap);
    return enclosing;
}

#ifdef CBM_ENABLE_TEST_SEAMS
int cbm_test_enclosing_sweep_mismatches(const CBMFileResult *result) {
    int *enclosing = cbm_enclosing_callables(result, result->calls.count);
    if (!enclosing) {
        return result->calls.count > 0 ? -1 : 0;
    }
    int mismatches = 0;
    for (int ci = 0; ci < result->calls.count; ci++) {
        int line = result->calls.items[ci].start_line;
        if (line > 0 && enclosing[ci] != cbm_enclosing_callable_scan(result, line)) {
            mismatches++;
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, enclosing);
    return mismatches;
}
#endif

/* The full proto name of the service `name` in a generated Go file: the one the
 * file spells in a "/<package>.<Service>/<Method>" string (a *_FullMethodName
 * constant, or the argument of Invoke in older output). NULL when the file names
 * none, or two that differ. */
static const char *grpc_full_name(CBMArena *a, const char *source, size_t source_len,
                                  const char *name, size_t name_len, char quote) {
    const char *end = source + source_len;
    const char *found = NULL;
    size_t found_len = 0;
    for (const char *p = source; (p = memchr(p, quote, (size_t)(end - p))) != NULL;) {
        p++;
        if (p == end || *p != '/') {
            continue;
        }
        const char *full = ++p;
        while (p < end && (isalnum((unsigned char)*p) || *p == '_' || *p == '.')) {
            p++;
        }
        size_t full_len = (size_t)(p - full);
        if (p == end || *p != '/' || full_len < name_len ||
            memcmp(p - name_len, name, name_len) != 0 ||
            (full_len > name_len && p[-(ptrdiff_t)name_len - 1] != '.')) {
            continue;
        }
        if (found && (found_len != full_len || memcmp(found, full, full_len) != 0)) {
            return NULL;
        }
        found = full;
        found_len = full_len;
    }
    return found ? cbm_arena_strndup(a, found, found_len) : NULL;
}

/* X of a type name <prefix><X><suffix>, and its length; NULL when it is none. */
static const char *go_grpc_type_service(const char *type, size_t len, const char *prefix,
                                        const char *suffix, size_t *service_len) {
    size_t head = strlen(prefix);
    size_t tail = strlen(suffix);
    if (len <= head + tail || strncmp(type, prefix, head) != 0 ||
        memcmp(type + len - tail, suffix, tail) != 0) {
        return NULL;
    }
    *service_len = len - head - tail;
    return type + head;
}

bool cbm_go_grpc_server_base(const char *type) {
    size_t len = 0;
    return go_grpc_type_service(type, strlen(type), "Unimplemented", "Server", &len) != NULL;
}

/* Whether a Go import binds the package name `name`. An import without a name of
 * its own has its path's last element here, but Go code calls
 * "example.com/cartpb/v1" cartpb. */
static bool go_import_binds(const CBMImport *imp, const char *name, size_t len) {
    if (!imp->local_name || !imp->module_path) {
        return false;
    }
    if (strlen(imp->local_name) == len && memcmp(imp->local_name, name, len) == 0) {
        return true;
    }
    const char *last = strrchr(imp->module_path, '/');
    if (!last || strcmp(last + 1, imp->local_name) != 0 || last[1] != 'v' || !last[2] ||
        last[2 + strspn(last + 2, "0123456789")] != '\0') {
        return false;
    }
    size_t before = (size_t)(last - imp->module_path);
    return before >= len && memcmp(last - len, name, len) == 0 &&
           (before == len || last[-(ptrdiff_t)len - 1] == '/');
}

/* The CBM_PROP_GRPC_SERVES value of a struct that embeds `embedded`, or NULL. */
static const char *go_grpc_serves(CBMFileResult *result, const char *embedded) {
    const char *serves = NULL;
    for (const char *p = embedded; *p;) {
        size_t len = strcspn(p, "|");
        const char *next = p + len + (p[len] ? 1 : 0);
        const char *dot = memchr(p, '.', len);
        const char *type = dot ? dot + 1 : p;
        size_t type_len = len - (size_t)(type - p);
        size_t name_len = 0;
        const char *name =
            go_grpc_type_service(type, type_len, "Unimplemented", "Server", &name_len);
        if (!name) {
            name = go_grpc_type_service(type, type_len, "Unsafe", "Server", &name_len);
        }
        const char *alias = p + (*p == '*');
        size_t alias_len = dot ? (size_t)(dot - alias) : 0;
        const char *path = dot ? NULL : "";
        for (int i = 0; name && !path && i < result->imports.count; i++) {
            const CBMImport *imp = &result->imports.items[i];
            if (go_import_binds(imp, alias, alias_len)) {
                path = imp->module_path;
            }
        }
        if (name && path) {
            serves = cbm_arena_sprintf(&result->arena, "%s%s%.*s%s%.*s%s%s", serves ? serves : "",
                                       serves ? "|" : "", (int)name_len, name, dot ? " " : "",
                                       (int)alias_len, alias, dot ? " " : "", path);
        }
        p = next;
    }
    return serves;
}

/* Mark what a Go file declares of gRPC services: a generated client interface
 * and server base with their service, a struct with the services it serves. */
static void cbm_go_grpc_types(CBMFileResult *result, const char *source, int source_len,
                              CBMLanguage language) {
    for (int i = 0; language == CBM_LANG_GO && i < result->defs.count; i++) {
        CBMDefinition *def = &result->defs.items[i];
        bool interface = def->label && strcmp(def->label, "Interface") == 0;
        if (!def->name || (!interface && (!def->label || strcmp(def->label, "Struct") != 0))) {
            continue;
        }
        size_t name_len = 0;
        const char *name =
            go_grpc_type_service(def->name, strlen(def->name), interface ? "" : "Unimplemented",
                                 interface ? "Client" : "Server", &name_len);
        const char *service =
            name ? grpc_full_name(&result->arena, source, (size_t)source_len, name, name_len, '"')
                 : NULL;
        if (service) {
            def->extra_props = cbm_props_with_pair(&result->arena, def->extra_props,
                                                   CBM_PROP_GRPC_SERVICE, service);
        }
        const char *embedded = !interface && def->type_facts ? def->type_facts->go_embedded : NULL;
        const char *serves = embedded ? go_grpc_serves(result, embedded) : NULL;
        if (serves) {
            def->extra_props =
                cbm_props_with_pair(&result->arena, def->extra_props, CBM_PROP_GRPC_SERVES, serves);
        }
    }
}

static bool py_grpc_module(const char *module, size_t len) {
    static const char suffix[] = "_pb2_grpc";
    size_t suffix_len = sizeof(suffix) - 1;
    return len > suffix_len && memcmp(module + len - suffix_len, suffix, suffix_len) == 0;
}

/* Whether the class `qn` is one of a generated *_pb2_grpc module. */
static bool py_grpc_class_module(const char *qn) {
    const char *dot = strrchr(qn, '.');
    return dot && py_grpc_module(qn, (size_t)(dot - qn));
}

bool cbm_py_grpc_server_base(const char *qn) {
    const char *dot = strrchr(qn, '.');
    size_t len = 0;
    return py_grpc_class_module(qn) &&
           go_grpc_type_service(dot + 1, strlen(dot + 1), "", "Servicer", &len) != NULL;
}

/* The CBM_PROP_GRPC_SERVES value of a Python class, or NULL: of its bases, the
 * classes <X>Servicer that its imports bring from a *_pb2_grpc module. protoc
 * writes both names, so the module may be outside the project. */
static const char *py_grpc_serves(CBMFileResult *result, const char *const *bases) {
    const char *serves = NULL;
    for (; bases && *bases; bases++) {
        const char *dot = strrchr(*bases, '.');
        const char *type = dot ? dot + 1 : *bases;
        size_t name_len = 0;
        size_t local_len = dot ? (size_t)(dot - *bases) : strlen(*bases);
        for (int i = 0; i < result->imports.count; i++) {
            const CBMImport *imp = &result->imports.items[i];
            if (!imp->local_name || !imp->module_path || strlen(imp->local_name) != local_len ||
                memcmp(imp->local_name, *bases, local_len) != 0) {
                continue;
            }
            /* `from gen import cart_pb2_grpc`, or the class itself, whose own
             * name counts: it may be imported under another. */
            const char *module = imp->module_path;
            const char *end = dot ? module + strlen(module) : strrchr(module, '.');
            const char *cls = dot || !end ? type : end + 1;
            const char *name = go_grpc_type_service(cls, strlen(cls), "", "Servicer", &name_len);
            if (name && end && py_grpc_module(module, (size_t)(end - module))) {
                const char *leaf = end;
                while (leaf > module && leaf[-1] != '.') {
                    leaf--;
                }
                serves = cbm_arena_sprintf(
                    &result->arena, "%s%s%.*s %.*s %.*s", serves ? serves : "", serves ? "|" : "",
                    (int)name_len, name, (int)(end - leaf), leaf, (int)(end - module), module);
            }
            break;
        }
    }
    return serves;
}

/* Mark what a Python file declares of gRPC services: a generated client <X>Stub
 * and server base <X>Servicer with their service, a class with the services it
 * serves. */
static void cbm_py_grpc_types(CBMFileResult *result, const char *source, int source_len,
                              CBMLanguage language) {
    for (int i = 0; language == CBM_LANG_PYTHON && i < result->defs.count; i++) {
        CBMDefinition *def = &result->defs.items[i];
        if (!def->name || !def->label || strcmp(def->label, "Class") != 0) {
            continue;
        }
        size_t name_len = 0;
        const char *name =
            !def->qualified_name ? NULL
            : cbm_py_grpc_server_base(def->qualified_name)
                ? go_grpc_type_service(def->name, strlen(def->name), "", "Servicer", &name_len)
            : py_grpc_class_module(def->qualified_name)
                ? go_grpc_type_service(def->name, strlen(def->name), "", "Stub", &name_len)
                : NULL;
        const char *service =
            name ? grpc_full_name(&result->arena, source, (size_t)source_len, name, name_len, '\'')
                 : NULL;
        if (service) {
            def->extra_props = cbm_props_with_pair(&result->arena, def->extra_props,
                                                   CBM_PROP_GRPC_SERVICE, service);
        }
        const char *serves = py_grpc_serves(result, (const char *const *)def->base_classes);
        if (serves) {
            def->extra_props =
                cbm_props_with_pair(&result->arena, def->extra_props, CBM_PROP_GRPC_SERVES, serves);
        }
    }
}

/* Extension visibility uses the file's direct imports, including imports
 * written after a type declaration. The joined text is shared by its types. */
static void cbm_swift_type_imports(CBMFileResult *result, CBMLanguage language) {
    if (language != CBM_LANG_SWIFT) {
        return;
    }
    size_t length = SKIP_ONE;
    for (int i = 0; i < result->imports.count; i++) {
        const char *path = result->imports.items[i].module_path;
        if (path && path[0]) {
            length += strlen(path) + SKIP_ONE;
        }
    }
    char *imports = cbm_arena_alloc(&result->arena, length);
    if (!imports) {
        return;
    }
    size_t used = 0;
    for (int i = 0; i < result->imports.count; i++) {
        const char *path = result->imports.items[i].module_path;
        if (!path || !path[0]) {
            continue;
        }
        if (used) {
            imports[used++] = '|';
        }
        size_t n = strlen(path);
        memcpy(imports + used, path, n);
        used += n;
    }
    imports[used] = '\0';
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *def = &result->defs.items[i];
        size_t count = 0;
        bool is_type = false;
        for (const char **kv = def->extra_props; kv && kv[0] && kv[SKIP_ONE]; kv += PAIR_LEN) {
            is_type = is_type || strcmp(kv[0], "swift_type_path") == 0 ||
                      strcmp(kv[0], "swift_extension") == 0;
            count += PAIR_LEN;
        }
        if (!is_type) {
            continue;
        }
        const char **props =
            cbm_arena_alloc(&result->arena, (count + PAIR_LEN + SKIP_ONE) * sizeof(*props));
        if (props) {
            memcpy(props, def->extra_props, count * sizeof(*props));
            props[count] = "swift_imports";
            props[count + SKIP_ONE] = imports;
            props[count + PAIR_LEN] = NULL;
            def->extra_props = props;
        }
    }
}

/* ── #include lookup of the preprocessed pass (#2993) ──────────────
 * Quoted #include names of the C-family second pass resolve against the
 * indexed repository: preprocessor.cpp hands over a normalised, root-relative
 * name, and the header is read only when it is one of the files the index run
 * covers (CBMIncludeScope.is_indexed; discovery has already applied its rules:
 * no symlinks or junctions, ignore files, skipped directories), within the
 * per-file size cap. Every file the expansion depends on is therefore in the
 * run's manifest. Paths are UTF-8, opened through cbm_fopen. */
static char *include_tree_read(const void *userdata, const char *rel_path, size_t *out_len) {
    const CBMIncludeScope *scope = (const CBMIncludeScope *)userdata;
    if (!rel_path[0] || !scope->is_indexed || !scope->is_indexed(scope->userdata, rel_path)) {
        return NULL;
    }
    size_t root_len = strlen(scope->root);
    bool sep =
        root_len > 0 && scope->root[root_len - 1] != '/' && scope->root[root_len - 1] != '\\';
    char path[CBM_SZ_4K];
    int written = snprintf(path, sizeof(path), "%s%s%s", scope->root, sep ? "/" : "", rel_path);
    if (written < 0 || (size_t)written >= sizeof(path)) {
        return NULL;
    }
    FILE *f = cbm_fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    long size = fseek(f, 0, SEEK_END) == 0 ? ftell(f) : -1;
    if (size < 0 || size > cbm_max_file_bytes() || fseek(f, 0, SEEK_SET) != 0) {
        (void)fclose(f);
        return NULL;
    }
    char *data = (char *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)size + 1);
    size_t got = data && size > 0 ? fread(data, 1, (size_t)size, f) : 0;
    (void)fclose(f);
    if (data) {
        data[got] = '\0';
        *out_len = got;
    }
    return data;
}

static void include_tree_release(const void *userdata, char *data) {
    (void)userdata;
    cbm_free(CBM_MEM_CLASS_EXTRACT, data);
}

/* result->included_files from what the preprocessed pass's lookup read. An
 * allocation failure marks the result as failed: a missing list would let an
 * incremental refresh skip this file after one of its headers changed. */
static void record_included_files(CBMArena *a, CBMFileResult *result,
                                  const CBMPreprocessedSource *pp) {
    if (!pp || pp->included_count <= 0) {
        return;
    }
    const char **list =
        (const char **)cbm_arena_alloc(a, ((size_t)pp->included_count + 1) * sizeof(char *));
    for (int i = 0; list && i < pp->included_count; i++) {
        list[i] = cbm_arena_strdup(a, pp->included_files[i]);
        if (!list[i]) {
            list = NULL;
        }
    }
    if (!list) {
        result->has_error = true;
        return;
    }
    list[pp->included_count] = NULL;
    result->included_files = list;
}

static int test_span_order(const void *left, const void *right) {
    const CBMTestSpan *a = left;
    const CBMTestSpan *b = right;
    if (a->start_line != b->start_line) {
        return a->start_line < b->start_line ? -1 : 1;
    }
    if (a->end_line != b->end_line) {
        return a->end_line < b->end_line ? -1 : 1;
    }
    return strcmp(a->qualified_name, b->qualified_name);
}

/* The raw view's GoogleTest definitions (recorded by the def walk), sorted, the
 * preprocessor's line map, and the index of the preprocessed view's top-level
 * definitions that map onto them, for that view of the same file. NULL when
 * the raw view named no test or the map is missing. */
static const CBMTestSpanMap *pp_test_span_map(CBMTestSpanMap *map, CBMExtractCtx *raw,
                                              const CBMPreprocessedSource *pp, TSNode pp_root) {
    if (raw->test_span_count <= 0 || !pp->original_line_by_expanded_line ||
        !pp->belongs_to_main_file) {
        return NULL;
    }
    qsort(raw->test_spans, (size_t)raw->test_span_count, sizeof(CBMTestSpan), test_span_order);
#ifdef CBM_ENABLE_TEST_SEAMS
    cbm_test_span_test_count((uint64_t)raw->test_span_count);
#endif
    *map = (CBMTestSpanMap){raw->test_spans,
                            raw->test_span_count,
                            pp->original_line_by_expanded_line,
                            pp->belongs_to_main_file,
                            pp->expanded_line_count,
                            NULL,
                            0};
    cbm_test_span_index_view(map, raw->scratch ? raw->scratch : raw->arena, pp_root);
    return map;
}

/* ── #3517: which C++/CUDA definitions may be a misparse ─────────────────────
 *
 * cbm_cpp_suppress_bare_method_call (src/pipeline/registry.c) keeps every edge
 * that touches a definition marked CBM_PROP_PARSE_UNCERTAIN, or one whose
 * enclosing type is marked. A definition is marked when its line span overlaps
 * an ERROR or MISSING region of the raw parse (all of them when the file has
 * more regions than are recorded), and when it lies inside a marked type, by
 * line span or by QN. Every other definition of the file stays clean. */

static bool cbm_pu_qn_under(const char *qn, const char *outer) {
    size_t n = outer ? strlen(outer) : 0;
    return qn && n > 0 && strncmp(qn, outer, n) == 0 && qn[n] == '.';
}

static void cbm_mark_parse_uncertain(CBMFileResult *result, TSNode root, const char *source,
                                     int source_len) {
    int n = result->defs.count;
    if (n <= 0 || !result->tree_has_error) {
        return;
    }
    CBMDefinition *defs = result->defs.items;
    char *mark = (char *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)n);
    if (!mark) {
        return;
    }
    cbm_error_regions_t regs = {{0}, {0}, 0, 0};
    cbm_collect_error_regions(root, &regs, source, source_len);
    for (int i = 0; i < n; i++) {
        mark[i] = regs.dropped > 0; /* more regions than recorded: none is known clean */
        for (int r = 0; r < regs.count && !mark[i]; r++) {
            if (defs[i].start_line <= regs.ends[r] && defs[i].end_line >= regs.starts[r]) {
                mark[i] = 1;
            }
        }
    }
    /* Everything inside a marked type, by span or by QN; a type marked here
     * passes its contents on in the next round. Nothing is left to do when
     * the whole file is marked already. */
    for (int changed = regs.dropped == 0, round = 0; changed && round < 4; round++) {
        changed = 0;
        for (int i = 0; i < n; i++) {
            CBMDefinition *t = &defs[i];
            if (!mark[i] || !t->label || !cbm_def_label_is_type(t->label)) {
                continue;
            }
            for (int j = 0; j < n; j++) {
                if (mark[j] || j == i) {
                    continue;
                }
                if ((defs[j].start_line >= t->start_line && defs[j].end_line <= t->end_line) ||
                    cbm_pu_qn_under(defs[j].qualified_name, t->qualified_name)) {
                    mark[j] = 1;
                    changed = 1;
                }
            }
        }
    }
    for (int i = 0; i < n; i++) {
        if (mark[i]) {
            defs[i].extra_props = cbm_props_with_pair(&result->arena, defs[i].extra_props,
                                                      CBM_PROP_PARSE_UNCERTAIN, "true");
        }
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, mark);
}

static CBMFileResult *extract_file_ex_body(
    const char *source, int source_len, CBMLanguage language, const char *project,
    const char *rel_path, int64_t timeout_micros, const char **extra_defines,
    const char **include_paths, const CBMMacroTable *macro_table,
    const CBMReturnTypeTable *return_type_table, CBMArena *scratch,
    const cbm_test_declarations_t *test_declarations, const CBMIncludeScope *include_scope) {
    // Allocate result on heap (arena inside for all string data)
    CBMFileResult *result = cbm_result_alloc();
    if (!result) {
        return NULL;
    }

    result->py_namespace.version = CBM_PY_NAMESPACE_FACTS_VERSION;
    result->py_namespace.language = language;
    result->py_namespace.status =
        language == CBM_LANG_PYTHON ? CBM_PY_NS_NOT_CAPTURED : CBM_PY_NS_NOT_APPLICABLE;
    cbm_work_arena_take(&result->arena);
    CBMArena *a = &result->arena;
    result->cpp_test_macro_names = cbm_cpp_test_macro_names_on(language, test_declarations);
    if (!cbm_test_declarations_validate(result, test_declarations)) {
        return result;
    }

    /* Crash-quarantine hard guard (Stage 3c): a file the supervisor pinned as a
     * crasher must NEVER be parsed again. Return a clean empty result BEFORE the
     * marker write and fault injector so no pass (including sequential re-extract
     * passes that miss the result cache) can crash on it. The pipeline extract
     * loops separately record it as a phase="crash" skip. Checked before the
     * marker so quarantined files never overwrite it — the marker keeps pointing
     * at the real (non-quarantined) file being processed when a crash hits. */
    if (cbm_index_is_quarantined(rel_path)) {
        return result;
    }

    cbm_index_mark_start(rel_path);
#ifdef CBM_ENABLE_TEST_SEAMS
    cbm_test_fault_inject(rel_path);
#endif

    /* A PDF has no grammar: its text layer is read directly, a Section per
     * page plus the pages' code mentions (doc_pdf.c). */
    if (language == CBM_LANG_PDF) {
        result->module_qn = cbm_fqn_module_source_lang(a, project, rel_path, language);
        CBMExtractCtx pdf_ctx = {
            .arena = a,
            .scratch = scratch,
            .result = result,
            .source = source,
            .source_len = source_len,
            .language = language,
            .project = project,
            .rel_path = rel_path,
            .module_qn = result->module_qn,
        };
        cbm_pdf_extract_document(&pdf_ctx);
        cbm_index_mark_done(rel_path);
        return result;
    }
    /* AsciiDoc has no grammar either: its headings, includes, attribute
     * references and monospace spans are read from the text (doc_adoc.c). */
    if (language == CBM_LANG_ASCIIDOC) {
        result->module_qn = cbm_fqn_module_source_lang(a, project, rel_path, language);
        CBMExtractCtx adoc_ctx = {
            .arena = a,
            .scratch = scratch,
            .result = result,
            .source = source,
            .source_len = source_len,
            .language = language,
            .project = project,
            .rel_path = rel_path,
            .module_qn = result->module_qn,
        };
        cbm_adoc_extract_document(&adoc_ctx);
        cbm_extract_diagrams(&adoc_ctx); /* after the Sections they hang under */
        cbm_index_mark_done(rel_path);
        return result;
    }
    /* Diagram files have no grammar either: each format is read from the text
     * (diagram.c). */
    if (language == CBM_LANG_DIAGRAM) {
        result->module_qn = cbm_fqn_module_source_lang(a, project, rel_path, language);
        CBMExtractCtx diagram_ctx = {
            .arena = a,
            .scratch = scratch,
            .result = result,
            .source = source,
            .source_len = source_len,
            .language = language,
            .project = project,
            .rel_path = rel_path,
            .module_qn = result->module_qn,
        };
        cbm_extract_diagram_file(&diagram_ctx);
        cbm_index_mark_done(rel_path);
        return result;
    }

    // Get language spec
    const CBMLangSpec *spec = cbm_lang_spec(language);
    if (!spec) {
        result->has_error = true;
        result->error_msg = cbm_arena_strdup(a, "unsupported language");
        cbm_index_mark_done(rel_path);
        return result;
    }

    // Get tree-sitter language
    const TSLanguage *ts_lang = cbm_ts_language(language);
    if (!ts_lang) {
        result->has_error = true;
        result->error_msg = cbm_arena_strdup(a, "no tree-sitter grammar");
        cbm_index_mark_done(rel_path);
        return result;
    }

    source = extract_parse_bytes(a, language, source, source_len);

    // Skip pathologically nested Perl before tree-sitter's recursive GLR stack
    // merge overflows a small stack during the parse (see
    // cbm_source_nesting_exceeds). Scoped to Perl: its ambiguous call grammar is
    // the only one that drives that recursion to the nesting depth.
    if (language == CBM_LANG_PERL &&
        cbm_source_nesting_exceeds(source, source_len, CBM_PERL_MAX_PARSE_NESTING)) {
        result->has_error = true;
        result->error_msg = cbm_arena_strdup(a, "perl source nesting too deep; skipped");
        return result;
    }

    // Get thread-local parser (reused across files on same thread)
    TSParser *parser = get_thread_parser(ts_lang, language);
    if (!parser) {
        result->has_error = true;
        result->error_msg = cbm_arena_strdup(a, "parser alloc failed");
        cbm_index_mark_done(rel_path);
        return result;
    }

    // Reset parser state from any previous parse (cancellation flags etc.)
    ts_parser_reset(parser);

    uint64_t t0 = now_ns();

    // Timeout options for parse_with_options
    TSParseOptions opts = {0};
    CBMParseBudget budget = {0}; // cppcheck-suppress unreadVariable
    uint64_t budget_ns = 0;
    if (timeout_micros > 0) {
        budget_ns = (uint64_t)timeout_micros * USEC_TO_NSEC;
        // Descheduling burns wall time but not CPU: gate on this thread's CPU
        // time so a starved-but-parseable file is not abandoned, with a generous
        // wall ceiling as a backstop against a genuinely spinning/stuck parse.
        budget.cpu_deadline_ns = cbm_thread_cpu_time_ns() + budget_ns;
        budget.wall_ceiling_ns = t0 + budget_ns * CBM_PARSE_WALL_CEILING_FACTOR;
        opts.payload = &budget;
        opts.progress_callback = cbm_timeout_cb;
#ifdef CBM_ENABLE_TEST_SEAMS
        tl_parse_wall_seam_offset_ns = 0;
        const char *stall_on = getenv("CBM_TEST_WALL_STALL_ON");
        if (stall_on && stall_on[0] && rel_path && strstr(rel_path, stall_on)) {
            // Push the wall reading past the 1x budget (the old wall-only budget
            // trips) but well under the generous ceiling (the CPU-time budget
            // survives): budget + 1 s, deterministic, no real timing involved.
            tl_parse_wall_seam_offset_ns = budget_ns + NSEC_PER_SEC;
        }
#endif
    }

    /* #1735: a SQL data dump's literal-only INSERT rows carry no graph content
     * but dominate its parse. Keep them out through included ranges; offsets
     * and positions of everything kept are unchanged. The parser is
     * thread-local and reused, so the ranges are cleared right after. The last
     * range ends at the real EOF, so the virtual final newline cbm_parse_source
     * supplies (#2078) stays outside a ranged parse. */
    CBMSqlKeptRanges sql_kept = {NULL, 0};
    bool sql_ranged = language == CBM_LANG_SQL && cbm_sql_values_exclusion_on(rel_path) &&
                      cbm_sql_values_kept_ranges(source, (uint32_t)source_len, &sql_kept) &&
                      ts_parser_set_included_ranges(parser, sql_kept.items, sql_kept.count);
    TSTree *tree = cbm_parse_source(parser, source, (uint32_t)source_len, opts);
    tree = swift_retry_conditional_parse(a, parser, tree, language, source, source_len, opts);
    tree = groovy_retry_doc_parse(a, parser, tree, language, source, source_len, opts);
    tree = bash_retry_heredoc_parse(a, parser, tree, language, source, source_len, opts);
    if (sql_ranged) {
        (void)ts_parser_set_included_ranges(parser, NULL, 0);
    }
    cbm_sql_kept_ranges_free(&sql_kept);
    uint64_t t1 = now_ns();
#ifdef CBM_ENABLE_TEST_SEAMS
    t1 += tl_parse_wall_seam_offset_ns; /* the stall seam inflates every wall reading */
#endif

    if (!tree) {
        result->has_error = true;
        /* Only the budget's own callback may call this a timeout. Any other
         * NULL is a parse failure, and saying so is the difference between a
         * reader chasing the clock and a reader chasing the real cause. */
        result->error_msg = cbm_arena_strdup(a, budget.tripped ? "parse timeout" : "parse failed");
        cbm_index_mark_done(rel_path);
        return result;
    }

    TSNode root = ts_tree_root_node(tree);

    /* No file is disqualified from the LSP walks by how long its parse took.
     *
     * The rule used to be "a parse that spent more than half its budget means
     * this tree is too heavy for the walks" — a clock deciding which files get
     * type-aware refinement, so the same repo could come back with different
     * graphs. It was added on 2026-09-14 against a 23 MB single-expression C#
     * JIT test that cost 354 s in the per-file walk and then crashed the
     * cross-file resolve.
     *
     * Removing it was checked against exactly that file and that path
     * (2026-09-19): the whole 12k-file C# corpus twice, cross-file resolve
     * included, and hugeexpr1.cs on its own — no crash, same 1,224,981 nodes /
     * 5,794,873 edges as with the rule in place, same ~100 s. Synthetic C# with
     * valid nesting 10,000 levels deep indexes fine; past roughly that depth
     * tree-sitter itself stops producing a usable tree, so a tree deep enough
     * to endanger a recursive walk never reaches one. The 354 s is gone for a
     * different reason: the walk that spent it was C#'s own, climbing with
     * ts_node_parent, and it now uses the cursor (extract_usages.c).
     *
     * CBM_TEST_LSP_SKIP_ON still names a file for the tests that pin the
     * skipped-file behaviour itself. */
#ifdef CBM_ENABLE_TEST_SEAMS
    {
        const char *skip_on = getenv("CBM_TEST_LSP_SKIP_ON");
        if (skip_on && skip_on[0] && rel_path && strstr(rel_path, skip_on)) {
            result->lsp_skipped = true; /* the test names the file; no timing involved */
            cbm_log_warn("extract.lsp.skipped", "reason", "test_seam", "path",
                         rel_path ? rel_path : "");
        }
    }
#endif

    // Compute module QN. Java/Go derive the module from the CONTAINING
    // DIRECTORY (package semantics) rather than baking the filename stem in,
    // so def QNs, the LSP caller_qn, and the textual calls-enclosing QN all
    // agree (e.g. Outer.java -> module "proj", not "proj.Outer"). Other
    // languages are unchanged.
    result->module_qn = cbm_fqn_module_source_lang(a, project, rel_path, language);
    result->is_test_file = cbm_is_test_file(rel_path, language);

    // Build extraction context
    CBMExtractCtx ctx = {
        .arena = a,
        .scratch = scratch,
        .result = result,
        .source = source,
        .source_len = source_len,
        .language = language,
        .project = project,
        .rel_path = rel_path,
        .module_qn = result->module_qn,
        .root = root,
        .macro_table = macro_table,
        .return_type_table = return_type_table,
        .walk_budget_nodes = cbm_walk_max_nodes(),
        .test_declarations = test_declarations,
        .test_declarations_raw_source = true,
    };

    // Run extractors: defs + imports use separate walks (unique recursion patterns),
    // then a single unified cursor walk handles the remaining 7 extractors.
    cbm_extract_definitions(&ctx);
    if (language == CBM_LANG_CPP || language == CBM_LANG_CUDA) {
        result->cpp_namespaces = cbm_cpp_file_namespaces(&ctx);
    }
    cbm_test_declarations_finish(&ctx);
    cbm_extract_imports(&ctx);
    cbm_js_settle_shared_members(&ctx);
    cbm_extract_python_namespace_facts(&ctx);
    // The scope facts (extract_scope.c) step on the unified walk's cursor: one
    // traversal of the tree for both. Begin reads the file's definitions and
    // imports here, before the unified walk: nothing the unified walk runs may
    // add or change a definition or an import.
    CBMScopeWalk *scope = cbm_scope_begin(&ctx);
    bool scope_alone = false;
#ifdef CBM_ENABLE_TEST_SEAMS
    /* CBM_TEST_SCOPE_SOLO: the scope walk on its own after the unified walk,
     * the other side of the tests that compare the two routes. */
    const char *scope_solo = getenv("CBM_TEST_SCOPE_SOLO");
    scope_alone = scope_solo && scope_solo[0];
#endif
    cbm_extract_unified_scoped(&ctx, scope_alone ? NULL : scope);
    if (scope_alone) {
        cbm_scope_walk_tree(scope);
    }
    cbm_scope_end(scope);
    cbm_url_fold_export_constants(&ctx);
    cbm_swift_type_imports(result, language);
    cbm_go_grpc_types(result, source, source_len, language);
    cbm_py_grpc_types(result, source, source_len, language);
    if (cbm_lang_needs_cpp_branch_views(language)) {
        extract_cpp_branch_views(&ctx, ts_lang, timeout_micros);
    }
    result->tree_nodes = ts_node_descendant_count(root);
    result->walk_nodes_visited = ctx.walk_nodes_visited;
    if (ctx.walk_budget_exhausted) {
        result->walk_truncated = true;
        result->lsp_skipped = true;
        cbm_log_warn("extract.walk.truncated", "reason", "node_budget", "path",
                     rel_path ? rel_path : "");
    }

    // Channel detection (Socket.IO / EventEmitter) — JS/TS only.
    cbm_extract_channels(&ctx);

    // Diagrams: blocks of documents and diagram files (self-gated by language).
    cbm_extract_diagrams(&ctx);

    // OpenAPI operations as Routes (self-gated: API description documents).
    cbm_extract_openapi(&ctx);

    // Next.js App Router handlers' routes (self-gated: app/**/route.ts and route.js).
    cbm_extract_nextjs_routes(&ctx);

    // K8s / Kustomize semantic pass (additional structured extraction for YAML-based infra files).
    if (ctx.language == CBM_LANG_KUSTOMIZE || ctx.language == CBM_LANG_K8S) {
        cbm_extract_k8s(&ctx);
    }

    // dbt lineage pass: a dbt model's dependencies live in Jinja ({{ ref(...) }}),
    // which the SQL grammar cannot read. Self-gated — SQL files only, and only
    // those carrying a real dbt builtin call.
    if (ctx.language == CBM_LANG_SQL) {
        cbm_extract_dbt(&ctx);
    }

    // LSP type-aware call/usage resolution (per-file). Runs in every mode;
    // refines the tree-sitter + textual-resolution graph with type info.
    uint64_t lsp_start = now_ns();
    if (!result->lsp_skipped) {
        if (language == CBM_LANG_GO) {
            cbm_run_go_lsp(a, result, source, source_len, root, rel_path);
        }
        if (language == CBM_LANG_C || language == CBM_LANG_CPP || language == CBM_LANG_CUDA) {
            if (!cbm_run_c_lsp_with_test_owners(a, result, source, source_len, root,
                                                language != CBM_LANG_C, CBM_SOURCE_ORIGIN_RAW,
                                                result)) {
                result->has_error = true;
                if (result->test_declarations_status == CBM_TEST_EXTRACT_OK) {
                    result->test_declarations_status = CBM_TEST_EXTRACT_UNSUPPORTED_FORM;
                    result->test_declaration_index = -1;
                    result->test_declaration_line = 0;
                    result->error_msg =
                        cbm_arena_strdup(a, "configured owner source identity mismatch");
                    if (!result->error_msg)
                        result->test_declarations_status = CBM_TEST_EXTRACT_OOM;
                }
            }
        }
        if (language == CBM_LANG_PHP) {
            cbm_run_php_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_PERL) {
            cbm_run_perl_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_RUBY) {
            cbm_run_ruby_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_PYTHON) {
            cbm_run_py_lsp(a, result, source, source_len, root, rel_path);
        }
        if (language == CBM_LANG_JAVASCRIPT || language == CBM_LANG_TYPESCRIPT ||
            language == CBM_LANG_TSX) {
            bool js_mode = (language == CBM_LANG_JAVASCRIPT);
            // jsx_mode: TSX always; .jsx in the JS bucket also enables it.
            bool jsx_mode = (language == CBM_LANG_TSX);
            if (language == CBM_LANG_JAVASCRIPT && rel_path) {
                size_t rl = strlen(rel_path);
                if (rl >= 4 && strcmp(rel_path + rl - 4, ".jsx") == 0)
                    jsx_mode = true;
            }
            // dts_mode: ".d.ts" suffix (TypeScript only).
            bool dts_mode = false;
            if (language == CBM_LANG_TYPESCRIPT && rel_path) {
                size_t rl = strlen(rel_path);
                if (rl >= 5 && strcmp(rel_path + rl - 5, ".d.ts") == 0)
                    dts_mode = true;
            }
            cbm_run_ts_lsp(a, result, source, source_len, root, js_mode, jsx_mode, dts_mode,
                           cbm_fqn_symbol_scope(a, project, rel_path));
        }
        if (language == CBM_LANG_CSHARP) {
            cbm_run_cs_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_JAVA) {
            cbm_run_java_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_KOTLIN) {
            cbm_run_kotlin_lsp(a, result, source, source_len, root);
        }
        if (language == CBM_LANG_RUST) {
            cbm_run_rust_lsp(a, result, source, source_len, root);
        }
    }
    atomic_fetch_add(&total_lsp_ns, now_ns() - lsp_start);

    // Calls extracted so far all carry ORIGINAL-source line numbers; the C/C++
    // preprocessor second pass below appends calls with EXPANDED-source lines,
    // which must not be used for the def line-range attribution of the bottleneck
    // metrics. Remember the boundary.
    int orig_calls_count = result->calls.count;

    /* Phase 2 line map, built by the second (preprocessed) pass below and read
     * by the parse-coverage block near the end of this function. Stays NULL
     * for every language that has no second pass, which leaves the coverage
     * signal exactly as it was. Arena-allocated so it outlives the
     * preprocessed source and its tree. */
    uint8_t *pp_line_map = NULL;
    uint32_t pp_line_map_lines = 0;

    // Second pass: preprocess C/C++/CUDA and extract additional macro-hidden calls.
    // Defs keep original-source line numbers; only CALLS are extracted from expanded source.
    if (language == CBM_LANG_C || language == CBM_LANG_CPP || language == CBM_LANG_CUDA) {
        uint64_t pp_start = now_ns();
        /* #1989: collect build-system export-macro candidates from the raw
         * source. They are predefined empty in the expanded buffer (see
         * preprocessor.cpp) so `class MOD_API Foo` parses with its real name,
         * and the rescue loop below can adopt corrected type defs. Bounded:
         * at most CBM_EXPORT_MACRO_MAX names per file. */
        char export_cands[CBM_EXPORT_MACRO_MAX][CBM_EXPORT_MACRO_NAME_MAX];
        int export_cand_count =
            cbm_export_macro_candidates(source, source_len, export_cands, CBM_EXPORT_MACRO_MAX);
        CBMIncludeReader include_reader = {include_tree_read, include_tree_release, include_scope};
        bool include_lookup = include_scope && include_scope->root && include_scope->root[0];
        CBMPreprocessedSource *preprocessed = cbm_preprocess_with_map(
            source, source_len, rel_path, extra_defines, include_paths, language != CBM_LANG_C,
            include_lookup ? &include_reader : NULL);
        record_included_files(a, result, preprocessed);
        if (preprocessed && preprocessed->source) {
            char *expanded = preprocessed->source;
            int expanded_len = (int)strlen(expanded);
            // Record every site-bearing array boundary before the second pass.
            // Numeric byte spans in `expanded` are not raw-source coordinates.
            int calls_before = result->calls.count;
            int usages_before = result->usages.count;
            int resolved_before = result->resolved_calls.count;
            int rw_before = result->rw.count;

            // Parse expanded source with fresh tree
            TSParser *pp_parser = get_thread_parser(ts_lang, language);
            if (pp_parser) {
                ts_parser_reset(pp_parser);
                CBMStringInput pp_input = {expanded, (uint32_t)expanded_len, false, false};
                TSInput pp_ts_input = {
                    &pp_input,
                    cbm_string_read,
                    TSInputEncodingUTF8,
                    NULL,
                };
                TSParseOptions pp_opts = {0};
                TSTree *pp_tree =
                    ts_parser_parse_with_options(pp_parser, NULL, pp_ts_input, pp_opts);
                if (pp_tree) {
                    TSNode pp_root = ts_tree_root_node(pp_tree);

                    // Build context for expanded source — extract only calls via unified extractor
                    /* The raw view's GoogleTest definitions, so that this
                     * view names their bodies the same way however the
                     * expanded head reads (cbm_test_span_owner_qn). */
                    CBMTestSpanMap pp_map;
                    const CBMTestSpanMap *pp_spans =
                        pp_test_span_map(&pp_map, &ctx, preprocessed, pp_root);
                    CBMExtractCtx pp_ctx = {
                        .arena = a,
                        .scratch = scratch,
                        .result = result,
                        .source = expanded,
                        .source_len = expanded_len,
                        .language = language,
                        .project = project,
                        .rel_path = rel_path,
                        .module_qn = result->module_qn,
                        .root = pp_root,
                        /* Preset switches still apply, but expanded bytes
                         * cannot acquire a raw configured definition identity. */
                        .test_declarations = test_declarations,
                        .test_declarations_raw_source = false,
                        .pp_test_spans = pp_spans,
                    };
                    // Re-run unified extraction on expanded source.
                    // This adds macro-expanded calls; duplicates with original calls are
                    // harmless (pipeline deduplicates by caller+callee).
                    cbm_extract_unified(&pp_ctx);

                    /* Stamp parser carriers before C-LSP performs any
                     * origin-sensitive rewrite. Numeric spans in the expanded
                     * buffer may collide with unrelated raw-source spans. */
                    for (int i = calls_before; i < result->calls.count; i++) {
                        result->calls.items[i].source_origin = CBM_SOURCE_ORIGIN_PREPROCESSED;
                    }
                    for (int i = usages_before; i < result->usages.count; i++) {
                        result->usages.items[i].source_origin = CBM_SOURCE_ORIGIN_PREPROCESSED;
                    }
                    for (int i = rw_before; i < result->rw.count; i++) {
                        result->rw.items[i].source_origin = CBM_SOURCE_ORIGIN_PREPROCESSED;
                    }

                    // Also run LSP on expanded source for additional type-resolved
                    // calls (language is already C/C++/CUDA — checked in enclosing
                    // block). Runs in every mode.
                    if (!result->lsp_skipped) {
                        cbm_run_c_lsp(a, result, expanded, expanded_len, pp_root,
                                      language != CBM_LANG_C, CBM_SOURCE_ORIGIN_PREPROCESSED,
                                      pp_spans);
                    }

                    /* All C-LSP emitters stamp origin directly so rewrite-time
                     * comparisons are already safe. Keep this boundary sweep as
                     * a defensive invariant for any future emitter added to the
                     * C resolver. */
                    for (int i = resolved_before; i < result->resolved_calls.count; i++) {
                        result->resolved_calls.items[i].source_origin =
                            CBM_SOURCE_ORIGIN_PREPROCESSED;
                    }

                    /* #961: a def whose body braces are split across
                     * #ifdef/#else branches parses as an ERROR region on the
                     * RAW source (both branches present at once -> unbalanced
                     * braces), so the raw defs walk silently dropped it. The
                     * expanded tree parses clean (simplecpp picked one
                     * branch) and same-file token lines stay aligned, so
                     * recover defs from it — adopting ONLY those that
                     * intersect a raw ERROR region, whose name is visible on
                     * the raw source line, and whose QN the raw pass did not
                     * already extract.
                     *
                     * #1989: build-system export macros (<MOD>_API,
                     * <lib>_EXPORT, ...) are empty on the real compile line but
                     * opaque to tree-sitter, so `class MOD_API Foo` misparses
                     * with the macro as the type name — often with NO raw ERROR
                     * region at all (the class_specifier "succeeds" with the
                     * wrong name; enums and free functions do error out). When
                     * export-macro candidates were collected for this file, also
                     * adopt expanded defs that replace a raw def literally named
                     * as a candidate, or that correct a raw misparse label (the
                     * raw pass extracted the same name as Function/Method from
                     * the broken function_definition shape; the expanded tree
                     * yields a proper type def). Superseded raw defs are
                     * dropped so the corrected definition is not shadowed by
                     * the qualified-name dedup. For C++/CUDA files, superseded
                     * tracking and nested method rescue also run without
                     * export-macro candidates so a class broken by an `#if`
                     * macro recovers its Class and Methods (#3498). Plain C
                     * files with no export-macro candidates keep the original
                     * #961 behavior. */
                    if (ts_node_has_error(root) || export_cand_count > 0) {
                        cbm_error_regions_t raw_regs = {{0}, {0}, 0, 0};
                        cbm_collect_error_regions(root, &raw_regs, source, source_len);
                        if (raw_regs.count > 0 || export_cand_count > 0) {
                            bool cpp_class_rescue =
                                (language == CBM_LANG_CPP || language == CBM_LANG_CUDA);
                            int defs_before = result->defs.count;
                            cbm_extract_definitions(&pp_ctx);
                            int w = defs_before;
                            char *superseded = NULL;
                            if ((export_cand_count > 0 || cpp_class_rescue) && defs_before > 0) {
                                superseded =
                                    (char *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)defs_before);
                            }
                            /* Remap every expanded def up front and find the
                             * mis-nested raw twins that flat expanded copies
                             * replace (cbm_misnested_raw_twin). A twin is
                             * dropped only once its replacement is adopted. */
                            /* Counted through the context the extraction
                             * appended to (pp_ctx.result is `result`). */
                            int pp_count = pp_ctx.result->defs.count - defs_before;
                            int *pp_state = pp_count > 0
                                                ? (int *)cbm_calloc(CBM_MEM_CLASS_EXTRACT,
                                                                    (size_t)pp_count * sizeof(int))
                                                : NULL;
                            char *runaway = cbm_find_runaway_types(&pp_ctx, defs_before);
                            int twin_count = pp_state ? cbm_prepare_preprocessed_defs(
                                                            result, defs_before, preprocessed,
                                                            &raw_regs, source, source_len, pp_state)
                                                      : 0;
                            if (pp_state && cpp_class_rescue && export_cand_count > 0) {
                                cbm_ns_restore_t restore = {.pp_ctx = &pp_ctx,
                                                            .pp = preprocessed,
                                                            .pp_state = pp_state,
                                                            .raw_count = defs_before,
                                                            .raw_rw = rw_before,
                                                            .source = source,
                                                            .source_len = source_len};
                                cbm_restore_lost_namespaces(&restore);
                            }
                            char *misnested =
                                twin_count > 0
                                    ? (char *)cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)defs_before)
                                    : NULL;
                            /* Losing copy -> winner, one per expanded def at
                             * most (cbm_requalify_push allocates on use). */
                            cbm_requalify_rule_t *requalify = NULL;
                            int requalify_count = 0;
                            cbm_body_move_t *body_moves = NULL;
                            int body_move_count = 0;
                            /* #1989: spans of defs already adopted from the
                             * expanded tree. A def nested inside one of these
                             * (an inline method of a rescued class) was dropped
                             * by the raw pass — the misparsed
                             * `class MOD_API Foo {...}` parsed as a
                             * function_definition, and nested defs in its body
                             * are never walked. One span per adopted def:
                             * gtest.h alone adopts more than 64, and a class
                             * past a fixed cap lost its methods (#3335). A
                             * type that runs away has none
                             * (cbm_find_runaway_types). */
                            struct {
                                uint32_t start;
                                uint32_t end;
                                bool is_type;
                            } *rescued_spans = NULL;
                            if (pp_count > 0) {
                                rescued_spans =
                                    cbm_calloc(CBM_MEM_CLASS_EXTRACT,
                                               (size_t)pp_count * sizeof(*rescued_spans));
                            }
                            int rescued_count = 0;
                            for (int i = defs_before; i < result->defs.count; i++) {
                                CBMDefinition *d = &result->defs.items[i];
                                bool adopt = false;
                                int supersede_j = -1;
                                int pp_twin =
                                    pp_state ? pp_state[i - defs_before] : CBM_PP_DEF_NO_TWIN;
                                bool mapped = pp_state
                                                  ? pp_twin != CBM_PP_DEF_UNMAPPED
                                                  : cbm_remap_preprocessed_def(d, preprocessed);
                                if (mapped) {
                                    for (int rj = 0; rj < raw_regs.count && !adopt; rj++) {
                                        if (d->start_line <= raw_regs.ends[rj] &&
                                            d->end_line >= raw_regs.starts[rj]) {
                                            adopt = true;
                                        }
                                    }
                                    if (!adopt && export_cand_count > 0 && d->name) {
                                        for (int ci = 0; ci < export_cand_count && !adopt; ci++) {
                                            for (int j = 0; j < defs_before && !adopt; j++) {
                                                CBMDefinition *r = &result->defs.items[j];
                                                if (!r->name ||
                                                    strcmp(r->name, export_cands[ci]) != 0) {
                                                    continue;
                                                }
                                                if (r->start_line <= d->end_line &&
                                                    d->start_line <= r->end_line &&
                                                    cbm_span_contains_type_def(
                                                        source, source_len, d->start_line,
                                                        d->end_line, d->name)) {
                                                    adopt = true;
                                                    supersede_j = j;
                                                }
                                            }
                                        }
                                        if (!adopt && d->label && cbm_def_label_is_type(d->label)) {
                                            for (int j = 0; j < defs_before && !adopt; j++) {
                                                CBMDefinition *r = &result->defs.items[j];
                                                /* Widened past callables (#1989): the
                                                 * misparse also mints value-label raw
                                                 * defs for types (`class X_API FEmpty {}`
                                                 * -> Variable FEmpty). Same name,
                                                 * overlapping span, raw label is NOT a
                                                 * type => raw is the misparse artifact. */
                                                if (!r->name || !r->label || !d->name ||
                                                    strcmp(r->name, d->name) != 0 ||
                                                    cbm_def_label_is_type(r->label)) {
                                                    continue;
                                                }
                                                if (r->start_line <= d->end_line &&
                                                    d->start_line <= r->end_line) {
                                                    adopt = true;
                                                    supersede_j = j;
                                                }
                                            }
                                        }
                                    }
                                    /* Nested rescue (#1989/#3498): a def nested inside
                                     * an already-adopted def's span -- an inline method
                                     * of a rescued class, dropped or misparsed as a
                                     * free function when the raw pass lost the class.
                                     * Runs for export-macro rescues and C++/CUDA class
                                     * rescues; plain C without candidates keeps #961. */
                                    if (!adopt && (export_cand_count > 0 || cpp_class_rescue) &&
                                        rescued_count > 0) {
                                        for (int k = 0; k < rescued_count && !adopt; k++) {
                                            if (d->start_line >= rescued_spans[k].start &&
                                                d->end_line <= rescued_spans[k].end) {
                                                adopt = true;
                                            }
                                        }
                                    }
                                }
                                if (adopt &&
                                    (!d->name ||
                                     !cbm_line_contains(source, source_len, d->start_line,
                                                        d->name) ||
                                     (!cbm_span_contains_callable_def(source, source_len,
                                                                      d->start_line, d->end_line,
                                                                      d->name) &&
                                      !cbm_span_contains_type_def(source, source_len, d->start_line,
                                                                  d->end_line, d->name)))) {
                                    adopt = false;
                                }
                                bool qn_supersede_any = false;
                                bool inside_rescued_type = false;
                                uint32_t rescued_type_start = 0;
                                if (adopt && d->label && strcmp(d->label, "Method") == 0) {
                                    for (int k = 0; k < rescued_count; k++) {
                                        if (rescued_spans[k].is_type &&
                                            d->start_line >= rescued_spans[k].start &&
                                            d->end_line <= rescued_spans[k].end) {
                                            inside_rescued_type = true;
                                            rescued_type_start = rescued_spans[k].start;
                                            break;
                                        }
                                    }
                                }
                                for (int j = 0; j < defs_before && adopt; j++) {
                                    if (j == supersede_j || (superseded && superseded[j])) {
                                        continue; // being replaced by this very def
                                    }
                                    CBMDefinition *r = &result->defs.items[j];
                                    const char *q = r->qualified_name;
                                    if (q && d->qualified_name &&
                                        strcmp(q, d->qualified_name) == 0) {
                                        /* #1989/#3498: a raw def holding the same QN is
                                         * usually a reject -- unless it is a non-type raw
                                         * artifact inside this rescued type's lines (e.g.
                                         * `class MOD_API FCalc` parsed as Function FCalc,
                                         * or constructors emitted as free Functions when
                                         * an `#if` macro broke the enclosing class). */
                                        if (d->label && cbm_def_label_is_type(d->label) &&
                                            r->label && r->name && d->name &&
                                            strcmp(r->name, d->name) == 0 &&
                                            !cbm_def_label_is_type(r->label) &&
                                            ((r->start_line >= d->start_line &&
                                              r->end_line <= d->end_line) ||
                                             cbm_callable_misreads_type(r, d)) &&
                                            superseded) {
                                            qn_supersede_any = true;
                                            continue;
                                        }
                                        adopt = false;
                                    }
                                    /* Same site, different QN: one definition the
                                     * two parses scoped differently. The raw copy
                                     * wins, unless it is the mis-nested twin this
                                     * def replaces (cbm_misnested_raw_twin) or its
                                     * QN is already another label's
                                     * (cbm_raw_qn_held_by_other_label); what the
                                     * expanded pass gave this copy's QN moves to
                                     * the raw one. */
                                    if (adopt && j != pp_twin &&
                                        cbm_raw_def_same_site(&result->defs.items[j], d) &&
                                        !cbm_raw_qn_held_by_other_label(result->defs.items,
                                                                        defs_before, j)) {
                                        adopt = false;
                                        cbm_requalify_push(&requalify, &requalify_count, pp_count,
                                                           d->qualified_name,
                                                           result->defs.items[j].qualified_name,
                                                           true);
                                    }
                                }
                                if (adopt) {
                                    if (supersede_j >= 0 && supersede_j < defs_before &&
                                        superseded) {
                                        superseded[supersede_j] = 1;
                                    }
                                    /* Mark every same-QN raw non-type artifact inside the
                                     * rescued type's span (e.g. multiple misparsed ctors). */
                                    if (qn_supersede_any && superseded) {
                                        for (int j = 0; j < defs_before; j++) {
                                            CBMDefinition *r = &result->defs.items[j];
                                            if (r->qualified_name && d->qualified_name &&
                                                strcmp(r->qualified_name, d->qualified_name) == 0 &&
                                                r->label && r->name && d->name &&
                                                strcmp(r->name, d->name) == 0 &&
                                                !cbm_def_label_is_type(r->label) &&
                                                r->start_line >= d->start_line &&
                                                r->end_line <= d->end_line) {
                                                superseded[j] = 1;
                                            }
                                        }
                                    }
                                    /* #3498: supersede any raw free Function copy of a
                                     * rescued Method ending on the same line inside the
                                     * rescued class, and move only items inside this
                                     * method's own line/byte span (never renaming the
                                     * class or a same-named free overload). */
                                    if (inside_rescued_type && superseded && d->name) {
                                        const char *moved_from = NULL;
                                        for (int j = 0; j < defs_before; j++) {
                                            CBMDefinition *r = &result->defs.items[j];
                                            if (r->label && strcmp(r->label, "Function") == 0 &&
                                                r->name && strcmp(r->name, d->name) == 0 &&
                                                r->start_line >= rescued_type_start &&
                                                r->start_line <= d->start_line &&
                                                r->end_line == d->end_line) {
                                                superseded[j] = 1;
                                                if (!moved_from && r->qualified_name) {
                                                    moved_from = r->qualified_name;
                                                }
                                            }
                                        }
                                        if (moved_from) {
                                            cbm_body_move_push(
                                                &body_moves, &body_move_count, pp_count, moved_from,
                                                d->qualified_name, d->start_line, d->end_line);
                                        }
                                    }
                                    /* The flat copy replaces its mis-nested raw
                                     * twin; what sat under the twin's QN moves
                                     * to this one below. Without room for that
                                     * move the twin stays. */
                                    if (pp_twin >= 0 && misnested && !misnested[pp_twin]) {
                                        int moves = requalify_count;
                                        cbm_requalify_push(
                                            &requalify, &requalify_count, pp_count,
                                            result->defs.items[pp_twin].qualified_name,
                                            d->qualified_name, false);
                                        misnested[pp_twin] = (char)(requalify_count > moves);
                                    }
                                    /* Phantom-artifact suppression (#1989): on the
                                     * raw tree `class MOD_API Foo : public Base
                                     * {...}` parses as a function_definition whose
                                     * declarator is the BASE-CLASS name, so the raw
                                     * pass mints a bogus Function def named after
                                     * the base spanning the whole class, or after
                                     * the class itself. */
                                    if (superseded) {
                                        for (int j = 0; j < defs_before; j++) {
                                            if (cbm_callable_misreads_type(&result->defs.items[j],
                                                                           d)) {
                                                superseded[j] = 1;
                                            }
                                        }
                                    }
                                    if (rescued_spans && !(runaway && runaway[i - defs_before])) {
                                        rescued_spans[rescued_count].start = d->start_line;
                                        rescued_spans[rescued_count].end = d->end_line;
                                        rescued_spans[rescued_count].is_type =
                                            d->label != NULL && cbm_def_label_is_type(d->label);
                                        rescued_count++;
                                    }
                                    result->defs.items[w++] = *d;
                                }
                            }
                            if (superseded || misnested) {
                                int rw = 0;
                                for (int j = 0; j < defs_before; j++) {
                                    if (!(superseded && superseded[j]) &&
                                        !(misnested && misnested[j])) {
                                        result->defs.items[rw++] = result->defs.items[j];
                                    }
                                }
                                int shift = defs_before - rw;
                                if (shift > 0 && w > defs_before) {
                                    memmove(&result->defs.items[rw],
                                            &result->defs.items[defs_before],
                                            (size_t)(w - defs_before) * sizeof(CBMDefinition));
                                }
                                w -= shift;
                                cbm_free(CBM_MEM_CLASS_EXTRACT, superseded);
                            }
                            result->defs.count = w;
                            if (requalify_count > 0) {
                                cbm_requalify_result(a, result, requalify, requalify_count);
                            }
                            if (body_move_count > 0) {
                                cbm_requalify_method_bodies(result, body_moves, body_move_count,
                                                            source, source_len, rw_before);
                            }
                            cbm_free(CBM_MEM_CLASS_EXTRACT, rescued_spans);
                            cbm_free(CBM_MEM_CLASS_EXTRACT, runaway);
                            cbm_free(CBM_MEM_CLASS_EXTRACT, misnested);
                            cbm_free(CBM_MEM_CLASS_EXTRACT, requalify);
                            cbm_free(CBM_MEM_CLASS_EXTRACT, body_moves);
                            cbm_free(CBM_MEM_CLASS_EXTRACT, pp_state);
                        }
                    }

                    /* Build the original-line map before the expanded tree
                     * goes away. Skipped when the expanded parse is itself a
                     * total loss (root is ERROR), because then it vouches for
                     * nothing and there is no refinement to make. */
                    if (strcmp(ts_node_type(pp_root), "ERROR") != 0) {
                        uint32_t orig_lines = cbm_source_line_count(source, source_len);
                        uint8_t *map = (uint8_t *)cbm_arena_alloc(a, (size_t)orig_lines + 2);
                        int exp_lines = preprocessed->expanded_line_count;
                        uint8_t *bad_rows =
                            exp_lines > 0 ? (uint8_t *)calloc((size_t)exp_lines + 2, 1) : NULL;
                        if (map && bad_rows) {
                            memset(map, 0, (size_t)orig_lines + 2);
                            cbm_mark_no_code_lines(source, source_len, map, orig_lines);
                            cbm_mark_pp_error_rows(pp_root, bad_rows, (uint32_t)exp_lines, expanded,
                                                   expanded_len);
                            /* Walk the expanded text once. An expanded line
                             * only vouches for its original line when it
                             * actually HAS content: the preprocessor emits a
                             * blank line where it dropped a branch, and a
                             * blank line proves nothing about the code that
                             * used to be there. */
                            uint32_t eline = 1;
                            bool eline_has_text = false;
                            for (int ci = 0; ci <= expanded_len; ci++) {
                                if (ci < expanded_len && expanded[ci] != '\n') {
                                    char ch = expanded[ci];
                                    if (ch != ' ' && ch != '\t' && ch != '\r') {
                                        eline_has_text = true;
                                    }
                                    continue;
                                }
                                if (eline_has_text && (int)eline <= exp_lines && !bad_rows[eline] &&
                                    preprocessed->belongs_to_main_file[eline]) {
                                    uint32_t orig =
                                        preprocessed->original_line_by_expanded_line[eline];
                                    if (orig >= 1 && orig <= orig_lines) {
                                        map[orig] |= CBM_LINE_PP_PARSED;
                                    }
                                }
                                eline++;
                                eline_has_text = false;
                            }
                            pp_line_map = map;
                            pp_line_map_lines = orig_lines;
                        }
                        free(bad_rows);
                    }

                    ts_tree_delete(pp_tree);
                }
            }
            cbm_preprocessed_source_free(preprocessed);
            atomic_fetch_add(&total_files_preprocessed, 1);
            (void)calls_before; // used for future logging
        } else {
            cbm_preprocessed_source_free(preprocessed);
        }
        atomic_fetch_add(&total_preprocess_ns, now_ns() - pp_start);

        /* Functions both the raw parse and the #961 preprocessed rescue lost
         * (whole-file feature guards, directives inside expressions). Runs
         * only when the raw tree has errors and the file has #if groups. */
        cbm_rescue_defs_from_projection(&ctx, ts_lang);
    }

    // Bottleneck call-context metrics. Each call is attributed to the INNERMOST
    // enclosing Function/Method def by source-line range (defs and calls in one
    // CBMFileResult share the same file). Range matching is used instead of
    // enclosing_func_qn string matching because some grammars (notably C, whose
    // function_definition has no "name" field) attribute the call's scope to the
    // module rather than the function — line ranges are unambiguous and
    // language-agnostic. Bounded per file (defs x calls), not a repo-scale scan.
    int def_count = result->defs.count;
    bool *has_self = def_count > 0 ? calloc((size_t)def_count, sizeof(bool)) : NULL;
    bool *has_guarded = def_count > 0 ? calloc((size_t)def_count, sizeof(bool)) : NULL;

    // param_count is a standalone structural smell (independent of calls). Prefer
    // the parsed param_names array; fall back to counting from the signature text
    // for languages (e.g. C) that populate only the signature.
    for (int di = 0; di < def_count; di++) {
        CBMDefinition *d = &result->defs.items[di];
        int pc = 0;
        if (d->param_names) {
            while (d->param_names[pc]) {
                pc++;
            }
        }
        if (pc == 0 && d->signature) {
            pc = count_params_from_signature(d->signature);
        }
        d->param_count = pc;
    }

    int *enclosing = cbm_enclosing_callables(result, orig_calls_count);
    for (int ci = 0; ci < orig_calls_count; ci++) {
        const CBMCall *c = &result->calls.items[ci];
        if (!c->callee_name || c->start_line <= 0) {
            continue;
        }
        // Innermost enclosing Function/Method def by line range (smallest span).
        int best = enclosing ? enclosing[ci] : cbm_enclosing_callable_scan(result, c->start_line);
        if (best < 0) {
            continue;
        }
        CBMDefinition *d = &result->defs.items[best];
        // callee_name may be bare ("recur") or qualified ("self.recur",
        // "super().save", "axios.get"). A short-name match alone is not
        // self-recursion: the callee must also target the same object
        // (is_self_receiver), or super().save() inside save and axios.get
        // inside get are false positives (#599).
        const char *dot = strrchr(c->callee_name, '.');
        const char *callee_short = dot ? dot + 1 : c->callee_name;
        bool in_loop = c->loop_depth > 0;

        if (strcmp(callee_short, d->name) == 0 && is_self_receiver(c->callee_name, d->receiver)) {
            // Direct self-recursion. The call graph omits self-edges (pass_calls
            // skips source==target), so detect it here; seeds "recursive".
            d->is_recursive = true;
            if (has_self) {
                has_self[best] = true;
            }
            if (in_loop) {
                d->recursion_in_loop = true; // recursion compounded by a loop
            }
            if (c->branch_depth > 0 && has_guarded) {
                has_guarded[best] = true; // a self-call guarded by some conditional
            }
        }
        if (in_loop && is_linear_scan_name(callee_short)) {
            d->linear_scan_in_loop++; // hidden O(n^2): linear scan inside a loop
        }
        if (in_loop && is_alloc_name(callee_short)) {
            d->alloc_in_loop++; // repeated allocation/append inside a loop
        }
        if (c->in_loop_body && is_orm_call(c)) {
            d->orm_call_in_loop++; // N+1: one query per iteration
        }
    }

    // Recursive with no self-call guarded by any conditional → no obvious base
    // case on the recursive path: a stronger "potentially unbounded" signal.
    for (int di = 0; di < def_count; di++) {
        if (has_self && has_self[di] && !(has_guarded && has_guarded[di])) {
            result->defs.items[di].unguarded_recursion = true;
        }
    }
    free(has_self);
    free(has_guarded);
    cbm_free(CBM_MEM_CLASS_OTHER, enclosing);

    uint64_t t2 = now_ns();

    /* Best-effort parse-coverage signal (#963): flag files whose tree contains
     * ERROR/MISSING regions. Computed AFTER extraction so definite recovery is
     * subtracted first — a region fully re-extracted as definitions is not a
     * miss, and a fully recovered file is not flagged at all. Detection aid
     * only: the absence of this flag is NOT a completeness guarantee. */
    if (ts_node_has_error(root)) {
        result->tree_has_error = true; /* before any region counts as recovered */
        cbm_error_regions_t regs = {{0}, {0}, 0, 0};
        if (strcmp(ts_node_type(root), "ERROR") == 0) {
            cbm_error_regions_push(&regs, root); /* whole file unparseable */
        } else {
            cbm_collect_error_regions(root, &regs, source, source_len);
        }
        /* Recovery subtraction runs on the RAW ranges, before the Phase 2
         * refinement below. Its evidence is a whole definition that starts
         * inside the range, so it has to be asked while the range still
         * matches the construct. Ask it after the refinement and an #ifdef
         * splitting a brace inside a recovered function looks unrecovered:
         * the refinement keeps only the discarded branch, the function starts
         * above it, and the evidence falls outside the range. */
        cbm_subtract_recovered_regions(&regs, &result->defs, source, source_len);
        /* Phase 2: cut what is left down to the lines the preprocessed parse
         * could not explain. */
        if (pp_line_map) {
            cbm_refine_regions_with_pp_lines(&regs, pp_line_map, pp_line_map_lines, source,
                                             source_len, &result->defs);
        }
        /* #1071: don't flag a benign function-like-macro call (defined in-file)
         * that tree-sitter can't parse without the preprocessor. Runs AFTER the
         * refinement, because its evidence is per-line: a narrow range points at
         * the call itself instead of the whole blob around it. */
        cbm_subtract_macro_invocation_regions(&regs, &result->defs, source, source_len);
        /* A file whose kept list is empty but whose cap still bound is NOT clean:
         * the ranges the cap threw away were never judged by the two rules
         * above, so nothing proves they were recovered. Flag it. */
        if (regs.count > 0 || regs.dropped > 0) {
            result->parse_incomplete = true;
            result->error_region_count = regs.count;
            result->error_ranges = cbm_error_ranges_str(a, &regs);
            /* One range covering nearly the whole file is not advice, it is
             * noise: "look at lines 1 to 13047" of a 13046-line file tells a
             * reader nothing they did not already know. Mark those separately
             * so the report can say "read the source" instead. See
             * parse_unusable in cbm.h for which files land here and why. */
            if (regs.count == 1 && regs.dropped == 0) {
                uint32_t total = cbm_source_line_count(source, source_len);
                uint32_t span = regs.ends[0] - regs.starts[0] + 1;
                if (total > 0 && span * 100 >= total * CBM_UNUSABLE_PCT) {
                    result->parse_unusable = true;
                }
            }
        }
    }

    /* The def list is final here (raw walk, preprocessed and projection rescues). */
    if (cbm_is_c_preprocessor_lang(language)) {
        cbm_mark_def_variants(result);
    }
    if (language == CBM_LANG_CPP || language == CBM_LANG_CUDA) {
        cbm_mark_parse_uncertain(result, root, source, source_len);
    }

    result->imports_count = result->imports.count;

    /* Doc-comment references of the documented definitions, and the file's
     * doc-link scope: both read the complete docstrings and the tree. */
    cbm_doclinks_extract(&ctx);

    // Accumulate profiling counters
    atomic_fetch_add(&total_parse_ns, t1 - t0);
    atomic_fetch_add(&total_extract_ns, t2 - t1);
    atomic_fetch_add(&total_files, 1);

    // Retain tree for cross-file LSP reuse (caller frees via cbm_free_tree)
    result->cached_tree = tree;
    result->cached_lang = language;
    cbm_index_mark_done(rel_path);
    return result;
}

/* ── Per-worker working arena (see cbm.h) ───────────────────────────── */
static CBM_TLS CBMArena tl_work_arena;
static CBM_TLS bool tl_work_arena_live = false;

/* The traversal scratch arena is kept per worker the same way. A thread keeps
 * one only after it has given a working arena back (so only pipeline workers,
 * which call cbm_work_arena_release when they end), and only while it holds no
 * more than CBM_EXTRACT_SCRATCH_KEEP_BYTES (an outsized file's arena is not
 * worth holding). Before this every file created and destroyed a
 * 512 KB block -- 28,145 of them on the Go corpus, 14 GB allocated, 99.9 %
 * never written and 7,136 never touched (waste sanitizer, 2026-09-17). */
/* The parked arena lives on the HEAP, reached through a thread-local pointer,
 * not inline in thread-local storage: a CBMArena is ~4 KB (256 block pointers
 * and 256 sizes), and static TLS is charged to every thread AND taken out of
 * each thread's stack allocation — enough of it and a small-stack thread stops
 * being creatable at all (PR #2233). The holder is allocated once per thread
 * and reused, so parking still costs no allocation per file. */
static CBM_TLS CBMArena *tl_scratch_slot;
static CBM_TLS bool tl_scratch_live = false;
static CBM_TLS bool tl_scratch_keep = false;

void cbm_work_arena_take(CBMArena *into) {
    if (tl_work_arena_live) {
        *into = tl_work_arena;
        tl_work_arena_live = false;
        cbm_arena_rewind(into);
        return;
    }
    cbm_arena_init(into);
}

void cbm_work_arena_release(void) {
    if (tl_work_arena_live) {
        cbm_arena_destroy(&tl_work_arena);
        tl_work_arena_live = false;
    }
    if (tl_scratch_live && tl_scratch_slot) {
        cbm_arena_destroy(tl_scratch_slot);
        tl_scratch_live = false;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, tl_scratch_slot);
    tl_scratch_slot = NULL;
    cbm_result_compact_release_thread();
    tl_scratch_keep = false;
}

bool cbm_work_arena_keeping(void) {
    return tl_scratch_keep;
}

void cbm_work_arena_keep_begin(void) {
    tl_scratch_keep = true;
}

void cbm_work_arena_give(CBMArena *from) {
    if (!from || from->nblocks == 0) {
        return;
    }
    tl_scratch_keep = true; /* a pipeline worker: its release call will come */
    if (tl_work_arena_live || cbm_arena_capacity(from) > (size_t)CBM_WORK_ARENA_KEEP_BYTES) {
        cbm_arena_destroy(from);
        return;
    }
    tl_work_arena = *from;
    tl_work_arena_live = true;
    memset(from, 0, sizeof(*from));
}

/* Public entry. Owns the traversal scratch arena for the whole of one file's
 * extraction: created here, handed to the body as ctx->scratch, destroyed on
 * the way out. The body has seven early returns, so bracketing it in a wrapper
 * is what keeps that to one create and one destroy. The arena is LAZY: it takes
 * its first block when a traversal stack first needs one, so a file that builds
 * no stack (most non-code files) costs nothing -- opened eagerly, 3.3 GB of
 * 512 KB blocks were never read or written on the Go corpus (waste sanitizer,
 * 2026-09-17). If the block cannot be allocated, the stack's allocation fails
 * and it stops growing, exactly as on any later out-of-memory. */
#ifdef CBM_ENABLE_TEST_SEAMS
/* Definitions named in this NULL-terminated list leave extraction marked
 * CBM_PROP_TYPED_ONLY, in any language: the mark an extractor sets on a
 * definition only typed rules reach, without that extractor. An entry without a
 * '.' names a short name; one with a '.' names the end of a qualified name at a
 * '.' boundary ("Base.run" marks that one method, not every `run`). Set before
 * an index runs and read-only while it does (workers read it). NULL: none. */
static const char *const *g_test_typed_only_names = NULL;

void cbm_extract_test_mark_typed_only(const char *const *names) {
    g_test_typed_only_names = names;
}

static bool test_typed_only_named(const char *name, const char *qn) {
    for (const char *const *n = g_test_typed_only_names; name && n && *n; n++) {
        if (!strchr(*n, '.')) {
            if (strcmp(*n, name) == 0) {
                return true;
            }
            continue;
        }
        size_t ql = qn ? strlen(qn) : 0;
        size_t el = strlen(*n);
        if (ql >= el && strcmp(qn + ql - el, *n) == 0 && (ql == el || qn[ql - el - 1] == '.')) {
            return true;
        }
    }
    return false;
}

/* Append the mark to each named definition's extra_props (copied into the
 * result's arena; the list stays NULL-terminated). */
static void test_mark_typed_only(CBMFileResult *result) {
    if (!result || !g_test_typed_only_names) {
        return;
    }
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!test_typed_only_named(d->name, d->qualified_name)) {
            continue;
        }
        int n = 0;
        while (d->extra_props && d->extra_props[n]) {
            n++;
        }
        const char **kv =
            (const char **)cbm_arena_alloc(&result->arena, (size_t)(n + 3) * sizeof(char *));
        if (!kv) {
            continue;
        }
        for (int k = 0; k < n; k++) {
            kv[k] = d->extra_props[k];
        }
        kv[n] = CBM_PROP_TYPED_ONLY;
        kv[n + 1] = CBM_TYPED_ONLY_TRUE;
        kv[n + 2] = NULL;
        d->extra_props = kv;
    }
}
#endif

CBMFileResult *cbm_extract_file_ex(const char *source, int source_len, CBMLanguage language,
                                   const char *project, const char *rel_path,
                                   int64_t timeout_micros, const char **extra_defines,
                                   const char **include_paths, const CBMMacroTable *macro_table,
                                   const CBMReturnTypeTable *return_type_table) {
    return cbm_extract_file_ex_with_tests(source, source_len, language, project, rel_path,
                                          timeout_micros, extra_defines, include_paths, macro_table,
                                          return_type_table, NULL, NULL);
}

CBMFileResult *cbm_extract_file_ex_with_tests(
    const char *source, int source_len, CBMLanguage language, const char *project,
    const char *rel_path, int64_t timeout_micros, const char **extra_defines,
    const char **include_paths, const CBMMacroTable *macro_table,
    const CBMReturnTypeTable *return_type_table, const cbm_test_declarations_t *test_declarations,
    const CBMIncludeScope *include_scope) {
    CBMArena scratch;
    if (tl_scratch_live && tl_scratch_slot) {
        scratch = *tl_scratch_slot;
        tl_scratch_live = false;
        cbm_arena_rewind(&scratch);
    } else {
        cbm_arena_init_lazy(&scratch, CBM_EXTRACT_SCRATCH_BLOCK);
    }
    CBMFileResult *result = extract_file_ex_body(
        source, source_len, language, project, rel_path, timeout_micros, extra_defines,
        include_paths, macro_table, return_type_table, &scratch, test_declarations, include_scope);
    /* Even early parse/quarantine exits publish conservative Python metadata.
     * No tree is reparsed, and existing best-effort extraction flags stay intact. */
    if (result && language == CBM_LANG_PYTHON &&
        result->py_namespace.status == CBM_PY_NS_NOT_CAPTURED) {
        CBMPyNamespaceFailure failure = CBM_PY_NS_FAILURE_NONE;
        if (!result->module_qn || !result->module_qn[0]) {
            if (!project || !project[0] || !rel_path || !rel_path[0]) {
                failure = CBM_PY_NS_FAILURE_INVALID_INPUT;
            } else {
                result->module_qn =
                    cbm_fqn_module_source_lang(&result->arena, project, rel_path, language);
                if (!result->module_qn || !result->module_qn[0])
                    failure = CBM_PY_NS_FAILURE_ALLOCATION;
            }
        }
        if (failure) {
            result->py_namespace = (CBMPyNamespaceFacts){.version = CBM_PY_NAMESPACE_FACTS_VERSION,
                                                         .language = language,
                                                         .status = CBM_PY_NS_INCOMPLETE,
                                                         .failure = failure};
        } else {
            CBMExtractCtx facts_ctx = {.arena = &result->arena,
                                       .result = result,
                                       .source = source,
                                       .source_len = source_len,
                                       .language = language};
            cbm_extract_python_namespace_facts(&facts_ctx);
        }
    }
    /* !tl_scratch_live: a nested extraction (an embedded language inside this
     * file) may already have parked its own; never overwrite it. */
    /* Kept up to CBM_EXTRACT_SCRATCH_KEEP_BYTES, grown blocks included: the
     * definitions walk draws its frames from this arena too, so a file with
     * many definitions grows it past the first block, and dropping every grown
     * arena turned those files into fresh 512 KB blocks for the next file. */
    if (tl_scratch_keep && !tl_scratch_live && scratch.nblocks > 0 &&
        cbm_arena_capacity(&scratch) <= (size_t)CBM_EXTRACT_SCRATCH_KEEP_BYTES) {
        if (!tl_scratch_slot) {
            tl_scratch_slot = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(CBMArena));
        }
        if (tl_scratch_slot) {
            *tl_scratch_slot = scratch;
            tl_scratch_live = true;
        } else {
            cbm_arena_destroy(&scratch); /* no holder: keep nothing, stay correct */
        }
    } else {
        cbm_arena_destroy(&scratch);
    }
    cbm_test_declarations_degrade(result);
#ifdef CBM_ENABLE_TEST_SEAMS
    test_mark_typed_only(result);
#endif
    return result;
}

CBMFileResult *cbm_result_alloc(void) {
    /* The one raw allocation of a result: cbm_free_result releases it with
     * the matching free. Extraction and the spill loader both come here. */
    enum { SINGLE = 1 };
    return (CBMFileResult *)calloc(SINGLE, sizeof(CBMFileResult));
}

void cbm_result_release_owned(CBMFileResult *result) {
    if (!result) {
        return;
    }
    for (int i = 0; i < result->owned_result_count; i++) {
        cbm_free_result(result->owned_results[i]);
    }
    free(result->owned_results);
    result->owned_results = NULL;
    result->owned_result_count = 0;
}

void cbm_free_result(CBMFileResult *result) {
    if (!result) {
        return;
    }
    if (result->cached_tree) {
        ts_tree_delete(result->cached_tree);
        result->cached_tree = NULL;
    }
    cbm_result_release_owned(result);
    cbm_arena_destroy(&result->arena);
    free(result);
}

void cbm_free_tree(CBMFileResult *result) {
    if (result && result->cached_tree) {
        ts_tree_delete(result->cached_tree);
        result->cached_tree = NULL;
    }
}

void cbm_free_tree_ptr(TSTree *tree) {
    if (tree) {
        ts_tree_delete(tree);
    }
}
