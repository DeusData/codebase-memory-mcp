#include "helpers.h"
#include "foundation/arena.h" // CBMArena, cbm_arena_alloc/strdup/strndup/sprintf
#include "cbm.h"              // CBMExtractCtx, CBMLanguage, CBM_LANG_*, EFCEntry, EFC_SIZE
#include "lang_specs.h"
#include "tree_sitter/api.h" // TSNode, ts_node_*
#include "foundation/constants.h"
#include "foundation/compat.h"   // CBM_TLS
#include "foundation/log.h"      // cbm_log_error -- walker stack allocation failure
#include "foundation/mem_core.h" // cbm_alloc/cbm_realloc/cbm_free -- walker stacks
#include <stdlib.h>              // calloc/free for the symbol-set cache

enum {
    MIN_ROUTE_LEN = 3,
    MIN_SYS_PATH_LEN = 4,
    MAX_ROUTE_SCAN = 20,
    NOEXT_BUF = 256,
    MIN_HEX_LEN = 3,
    MAX_HEX_NAME_LEN = 64,
    INIT_FILE_LEN = 8,  /* strlen("__init__") */
    INDEX_FILE_LEN = 5, /* strlen("index") */
    NOT_FOUND = -1,
    /* Ancestor-walk bound for cbm_lisp_node_in_quote. A quote nest deeper than
     * this is pathological input, not Chialisp; bounding it keeps the walk O(1)
     * per node rather than O(depth) on adversarially nested data. */
    CBM_LISP_QUOTE_ANCESTOR_MAX = 256,
};

/* Prefix length helper for strncmp with string literals. */
#define SLEN(s) (sizeof(s) - SKIP_ONE)
#include <stdint.h> // uint32_t, SIZE_MAX
#include <limits.h> // INT_MAX
#include <string.h>
#include <ctype.h>
#include <stdio.h>
#include "foundation/hash_table.h"
#include "lsp/lsp_work.h" // CBM_LSP_WORK: a counter in test builds only

// --- Portable substring search ---

// Hand-rolled memmem: does not rely on the system memmem (GNU/BSD-only;
// msys2-clang on Windows lacks it), so it compiles identically everywhere.
void *cbm_memmem(const void *haystack, size_t haystack_len, const void *needle, size_t needle_len) {
    if (needle_len == 0) {
        return (void *)haystack;
    }
    if (needle_len > haystack_len) {
        return NULL;
    }
    const char *h = (const char *)haystack;
    size_t last = haystack_len - needle_len;
    for (size_t i = 0; i <= last; i++) {
        if (memcmp(h + i, needle, needle_len) == 0) {
            return (void *)(h + i);
        }
    }
    return NULL;
}

// --- Node text extraction ---

char *cbm_node_text(CBMArena *a, TSNode node, const char *source) {
    uint32_t start = ts_node_start_byte(node);
    uint32_t end = ts_node_end_byte(node);
    if (end <= start) {
        return cbm_arena_strdup(a, "");
    }
    return cbm_arena_strndup(a, source + start, end - start);
}

bool cbm_cjs_flat_pattern_entry(TSNode entry, TSNode *member, TSNode *local) {
    const char *kind = ts_node_type(entry);
    if (strcmp(kind, "shorthand_property_identifier_pattern") == 0) {
        *member = entry;
        *local = entry;
        return true;
    }
    if (strcmp(kind, "pair_pattern") == 0) {
        *member = ts_node_child_by_field_name(entry, TS_FIELD("key"));
        *local = ts_node_child_by_field_name(entry, TS_FIELD("value"));
        return !ts_node_is_null(*member) && !ts_node_is_null(*local) &&
               strcmp(ts_node_type(*member), "property_identifier") == 0 &&
               strcmp(ts_node_type(*local), "identifier") == 0;
    }
    return false;
}

bool cbm_cjs_flat_require_pattern(TSNode declarator, const char *source) {
    if (ts_node_is_null(declarator) ||
        strcmp(ts_node_type(declarator), "variable_declarator") != 0) {
        return false;
    }
    TSNode decl = ts_node_parent(declarator);
    TSNode prog = ts_node_is_null(decl) ? decl : ts_node_parent(decl);
    if (ts_node_is_null(prog) || strcmp(ts_node_type(prog), "program") != 0) {
        return false;
    }
    TSNode pattern = ts_node_child_by_field_name(declarator, TS_FIELD("name"));
    TSNode call = ts_node_child_by_field_name(declarator, TS_FIELD("value"));
    if (ts_node_is_null(pattern) || ts_node_is_null(call) ||
        strcmp(ts_node_type(pattern), "object_pattern") != 0 ||
        strcmp(ts_node_type(call), "call_expression") != 0) {
        return false;
    }
    TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
    TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (ts_node_is_null(fn) || ts_node_is_null(args) ||
        strcmp(ts_node_type(fn), "identifier") != 0 ||
        ts_node_end_byte(fn) - ts_node_start_byte(fn) != strlen("require") ||
        memcmp(source + ts_node_start_byte(fn), "require", strlen("require")) != 0 ||
        ts_node_named_child_count(args) != SKIP_ONE) {
        return false;
    }
    TSNode arg = ts_node_named_child(args, 0);
    uint32_t len = ts_node_end_byte(arg) - ts_node_start_byte(arg);
    const char *text = source + ts_node_start_byte(arg);
    /* "./x" or "../x", quoted: at least quote + "./" + one char + quote. */
    if (strcmp(ts_node_type(arg), "string") != 0 || len < SLEN("'./x'") ||
        !(strncmp(text + SKIP_ONE, "./", SLEN("./")) == 0 ||
          strncmp(text + SKIP_ONE, "../", SLEN("../")) == 0)) {
        return false;
    }
    int entries = 0;
    uint32_t n = ts_node_named_child_count(pattern);
    for (uint32_t i = 0; i < n; i++) {
        TSNode entry = ts_node_named_child(pattern, i);
        TSNode member;
        TSNode local;
        if (strcmp(ts_node_type(entry), "comment") == 0) {
            continue;
        }
        if (!cbm_cjs_flat_pattern_entry(entry, &member, &local)) {
            return false;
        }
        entries++;
    }
    return entries > 0;
}

// --- Keyword sets per language ---

static const char *go_keywords[] = {
    "break",       "case",    "chan",   "const",   "continue", "default", "defer",  "else",
    "fallthrough", "for",     "func",   "go",      "goto",     "if",      "import", "interface",
    "map",         "package", "range",  "return",  "select",   "struct",  "switch", "type",
    "var",         "true",    "false",  "nil",     "iota",     "append",  "cap",    "close",
    "complex",     "copy",    "delete", "imag",    "len",      "make",    "new",    "panic",
    "print",       "println", "real",   "recover", NULL};

static const char *python_keywords[] = {
    "False",   "None",     "True",     "and",    "as",        "assert",   "async",    "await",
    "break",   "class",    "continue", "def",    "del",       "elif",     "else",     "except",
    "finally", "for",      "from",     "global", "if",        "import",   "in",       "is",
    "lambda",  "nonlocal", "not",      "or",     "pass",      "raise",    "return",   "try",
    "while",   "with",     "yield",    "self",   "cls",       "__init__", "__name__", "__main__",
    "super",   "print",    "len",      "range",  "enumerate", "zip",      "map",      "filter",
    "type",    "int",      "str",      "float",  "bool",      "list",     "dict",     "set",
    "tuple",   "bytes",    NULL};

static const char *js_keywords[] = {
    "break",       "case",         "catch",         "class",    "const",       "continue",
    "debugger",    "default",      "delete",        "do",       "else",        "export",
    "extends",     "false",        "finally",       "for",      "function",    "if",
    "import",      "in",           "instanceof",    "let",      "new",         "null",
    "return",      "super",        "switch",        "this",     "throw",       "true",
    "try",         "typeof",       "undefined",     "var",      "void",        "while",
    "with",        "yield",        "async",         "await",    "of",          "static",
    "get",         "set",          "from",          "as",       "constructor", "prototype",
    "console",     "window",       "document",      "process",  "module",      "exports",
    "require",     "Array",        "Object",        "String",   "Number",      "Boolean",
    "Symbol",      "Map",          "Set",           "Promise",  "Error",       "RegExp",
    "Date",        "Math",         "JSON",          "parseInt", "parseFloat",  "setTimeout",
    "setInterval", "clearTimeout", "clearInterval", NULL};

static const char *rust_keywords[] = {
    "as",        "async",        "await",    "break",         "const",  "continue",
    "crate",     "dyn",          "else",     "enum",          "extern", "false",
    "fn",        "for",          "if",       "impl",          "in",     "let",
    "loop",      "match",        "mod",      "move",          "mut",    "pub",
    "ref",       "return",       "self",     "Self",          "static", "struct",
    "super",     "trait",        "true",     "type",          "unsafe", "use",
    "where",     "while",        "abstract", "become",        "box",    "do",
    "final",     "macro",        "override", "priv",          "try",    "typeof",
    "unsized",   "virtual",      "yield",    "Some",          "None",   "Ok",
    "Err",       "Vec",          "String",   "Box",           "Rc",     "Arc",
    "Option",    "Result",       "println",  "eprintln",      "format", "write",
    "writeln",   "print",        "eprint",   "panic",         "assert", "assert_eq",
    "assert_ne", "debug_assert", "todo",     "unimplemented", "cfg",    "derive",
    "test",      "allow",        "deny",     "warn",          "forbid", "deprecated",
    NULL};

static const char *java_keywords[] = {
    "abstract",  "assert",       "boolean",     "break",      "byte",    "case",       "catch",
    "char",      "class",        "const",       "continue",   "default", "do",         "double",
    "else",      "enum",         "extends",     "false",      "final",   "finally",    "float",
    "for",       "goto",         "if",          "implements", "import",  "instanceof", "int",
    "interface", "long",         "native",      "new",        "null",    "package",    "private",
    "protected", "public",       "return",      "short",      "static",  "strictfp",   "super",
    "switch",    "synchronized", "this",        "throw",      "throws",  "transient",  "true",
    "try",       "void",         "volatile",    "while",      "var",     "record",     "sealed",
    "permits",   "yield",        "System",      "String",     "Integer", "Long",       "Double",
    "Float",     "Boolean",      "Object",      "List",       "Map",     "Set",        "Optional",
    "Stream",    "Arrays",       "Collections", NULL};

/* Kotlin hard keywords (those reserved everywhere). Kotlin does NOT reserve
 * primitive type names — `double`, `int`, `float`, `boolean` are ordinary
 * identifiers (the types are `Double`, `Int`, …), so a function named
 * `fun double()` is legal and must NOT be filtered as a keyword the way the
 * Java list (which lists Java primitives) would.  Soft/modifier keywords
 * (`data`, `open`, `sealed`, `suspend`, …) are context-sensitive and usable as
 * identifiers, so they are intentionally omitted. */
static const char *kotlin_keywords[] = {
    "as",     "break", "class", "continue",  "do",   "else", "false",     "for",
    "fun",    "if",    "in",    "interface", "is",   "null", "object",    "package",
    "return", "super", "this",  "throw",     "true", "try",  "typealias", "typeof",
    "val",    "var",   "when",  "while",     NULL};

static const char *generic_keywords[] = {
    "true",     "false",     "null",      "nil",    "None",   "undefined", "void",    "if",
    "else",     "for",       "while",     "do",     "switch", "case",      "default", "break",
    "continue", "return",    "throw",     "try",    "catch",  "finally",   "class",   "struct",
    "enum",     "interface", "trait",     "impl",   "import", "export",    "package", "module",
    "use",      "require",   "include",   "new",    "delete", "this",      "self",    "super",
    "public",   "private",   "protected", "static", "const",  "var",       "let",     "function",
    "def",      "fn",        "func",      "fun",    "proc",   "sub",       "method",  "async",
    "await",    "yield",     NULL};

/* Puppet reserves control-flow words but NOT `include`/`require`/`contain`,
 * which are ordinary built-in functions invoked as calls. Using the generic
 * list would wrongly drop `include`/`require` call edges, so Puppet gets its
 * own reserved-word set that omits them. */
static const char *puppet_keywords[] = {"true",   "false",  "undef",    "if",      "elsif",  "else",
                                        "unless", "case",   "and",      "or",      "in",     "node",
                                        "class",  "define", "inherits", "default", "return", NULL};

/* VB6/VBA reserved words + intrinsic type names. The VB6 IDE canonicalises
 * keyword casing on save, so the PascalCase spellings below are what exported
 * source contains (strcmp is exact). `Me` is a keyword, not a resolvable
 * receiver; `Debug` is the Debug object (`Debug.Print`). */
static const char *vb6_keywords[] = {
    "If",         "Then",      "Else",     "ElseIf",     "End",        "Sub",       "Function",
    "Property",   "Get",       "Let",      "Set",        "Dim",        "As",        "New",
    "Nothing",    "True",      "False",    "Not",        "And",        "Or",        "Xor",
    "Eqv",        "Imp",       "Mod",      "Is",         "Like",       "For",       "Next",
    "To",         "Step",      "Each",     "In",         "Do",         "Loop",      "While",
    "Wend",       "Until",     "Select",   "Case",       "With",       "Exit",      "GoTo",
    "GoSub",      "Return",    "On",       "Error",      "Resume",     "Call",      "Const",
    "Static",     "Public",    "Private",  "Friend",     "Global",     "Option",    "Explicit",
    "Base",       "Compare",   "Type",     "Enum",       "Declare",    "Lib",       "Alias",
    "ByVal",      "ByRef",     "Optional", "ParamArray", "Implements", "Event",     "RaiseEvent",
    "WithEvents", "Me",        "Null",     "Empty",      "ReDim",      "Preserve",  "Erase",
    "Integer",    "Long",      "Single",   "Double",     "String",     "Boolean",   "Byte",
    "Currency",   "Date",      "Object",   "Variant",    "Any",        "Print",     "Debug",
    "Stop",       "Beep",      "Open",     "Close",      "Input",      "Output",    "Append",
    "Write",      "Attribute", "Version",  "Begin",      "TypeOf",     "AddressOf", "Len",
    "LenB",       "Seek",      "Lock",     "Unlock",     "Load",       "Unload",    "Name",
    "Line",       "Rem",       NULL};

// True when `label` names a type-like container definition (see cbm.h). Single
// source of truth for the type-resolution / registry / IMPLEMENTS / LSP-type
// consumers — adding a label here updates them all.
bool cbm_label_is_type_like(const char *label) {
    if (!label) {
        return false;
    }
    return strcmp(label, "Class") == 0 || strcmp(label, "Struct") == 0 ||
           strcmp(label, "Interface") == 0 || strcmp(label, "Enum") == 0 ||
           strcmp(label, "Type") == 0 || strcmp(label, "Trait") == 0;
}

/* --- Scala companion objects ---
 *
 * The answer for every Scala object_definition whose scope has been read: is
 * there a class, trait or enum of the same name beside it. The table is keyed
 * by node id (open addressing, power-of-two capacity) and holds one more key
 * per read scope, so no scope is read twice. Reading a scope walks its children
 * with a cursor: indexed child access and ts_node_parent both re-walk from the
 * start, which made a wide scope quadratic. The table lives in `scratch` (or
 * `arena`) for one file and records the source it was built for: a copy of the
 * context with another source (extract_defs.c's spliced-source audit) builds a
 * table of its own instead of answering from another tree's node ids. */
enum { SCC_EMPTY = 0, SCC_PLAIN = 1, SCC_COMPANION = 2, SCC_SCOPE = 3 };
enum { SCC_MIN_CAP = 64 };

typedef struct {
    const void *id;
    uint8_t kind; /* SCC_*; SCC_EMPTY marks a free slot */
} scc_slot_t;

typedef struct {
    const char *source;
    scc_slot_t *slots;
    uint32_t cap;
    uint32_t count;
    bool root_read;
} scc_table_t;

/* The class/trait/enum names of one scope while it is read: byte ranges into
 * the source, len 0 = free slot. */
typedef struct {
    uint32_t off;
    uint32_t len;
} scc_name_t;

static uint32_t scc_id_hash(const void *id) {
    uint64_t x = (uint64_t)(uintptr_t)id;
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    return (uint32_t)x;
}

static uint32_t scc_bytes_hash(const char *p, uint32_t len) {
    uint32_t h = 2166136261U;
    for (uint32_t i = 0; i < len; i++) {
        h = (h ^ (unsigned char)p[i]) * 16777619U;
    }
    return h;
}

/* The slot holding `id` (an object answer, or with `scope` the read mark), or
 * the free slot where it would go. */
static scc_slot_t *scc_find(const scc_table_t *t, const void *id, bool scope) {
    uint32_t mask = t->cap - 1;
    for (uint32_t i = scc_id_hash(id) & mask;; i = (i + 1) & mask) {
        scc_slot_t *s = &t->slots[i];
        if (s->kind == SCC_EMPTY || (s->id == id && (s->kind == SCC_SCOPE) == scope)) {
            return s;
        }
    }
}

/* Room for `more` new keys at half load; false on OOM (the table is kept). */
static bool scc_reserve(scc_table_t *t, CBMArena *a, uint32_t more) {
    if (t->count > UINT32_MAX / 4 || more > UINT32_MAX / 4 - t->count) {
        return false;
    }
    uint32_t need = (t->count + more) * 2;
    if (need <= t->cap) {
        return true;
    }
    uint32_t cap = t->cap ? t->cap : SCC_MIN_CAP;
    while (cap < need) {
        cap *= 2;
    }
    scc_slot_t *slots = cbm_arena_calloc(a, (size_t)cap * sizeof(*slots));
    if (!slots) {
        return false;
    }
    scc_table_t grown = {.source = t->source, .slots = slots, .cap = cap};
    for (uint32_t i = 0; i < t->cap; i++) {
        if (t->slots[i].kind != SCC_EMPTY) {
            *scc_find(&grown, t->slots[i].id, t->slots[i].kind == SCC_SCOPE) = t->slots[i];
        }
    }
    t->slots = slots;
    t->cap = cap;
    return true;
}

static void scc_put(scc_table_t *t, const void *id, uint8_t kind) {
    scc_slot_t *s = scc_find(t, id, kind == SCC_SCOPE);
    if (s->kind == SCC_EMPTY) {
        t->count++;
    }
    s->id = id;
    s->kind = kind;
}

static bool scc_is_type_kind(const char *kind) {
    return strcmp(kind, "class_definition") == 0 || strcmp(kind, "trait_definition") == 0 ||
           strcmp(kind, "enum_definition") == 0;
}

/* The name of a definition as a byte range of the source; false when it has
 * none (or it lies outside the source). */
static bool scc_name_range(const CBMExtractCtx *ctx, TSNode def, uint32_t *off, uint32_t *len) {
    TSNode name = ts_node_child_by_field_name(def, TS_FIELD("name"));
    if (ts_node_is_null(name)) {
        return false;
    }
    uint32_t start = ts_node_start_byte(name);
    uint32_t end = ts_node_end_byte(name);
    if (end <= start || ctx->source_len < 0 || end > (uint32_t)ctx->source_len) {
        return false;
    }
    *off = start;
    *len = end - start;
    return true;
}

static scc_name_t *scc_name_find(scc_name_t *names, uint32_t mask, const char *source, uint32_t off,
                                 uint32_t len) {
    for (uint32_t i = scc_bytes_hash(source + off, len) & mask;; i = (i + 1) & mask) {
        scc_name_t *n = &names[i];
        if (n->len == 0 || (n->len == len && memcmp(source + n->off, source + off, len) == 0)) {
            return n;
        }
    }
}

/* Read `scope` once: answer each of its object_definition children and mark
 * the scope read. Three linear cursor passes over the children, the last two
 * only for a scope that holds an object: count, collect the type names, answer
 * the objects (a companion may come before or after its type). */
static void scc_read_scope(CBMExtractCtx *ctx, scc_table_t *t, CBMArena *a, TSNode scope) {
    if (ts_node_is_null(scope) || (t->cap && scc_find(t, scope.id, true)->kind != SCC_EMPTY)) {
        return;
    }
    uint32_t types = 0;
    uint32_t objects = 0;
    TSTreeCursor cur = ts_tree_cursor_new(scope);
    if (ts_tree_cursor_goto_first_child(&cur)) {
        do {
            const char *kind = ts_node_type(ts_tree_cursor_current_node(&cur));
            if (strcmp(kind, "object_definition") == 0) {
                objects++;
            } else if (scc_is_type_kind(kind)) {
                types++;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cur));
    }
    if (!scc_reserve(t, a, objects + 1)) {
        ts_tree_cursor_delete(&cur);
        return;
    }
    scc_name_t *names = NULL;
    uint32_t mask = 0;
    if (objects && types && types <= UINT32_MAX / 4) {
        uint32_t cap = SCC_MIN_CAP;
        while (cap < types * 2) {
            cap *= 2;
        }
        names = cbm_arena_calloc(a, (size_t)cap * sizeof(*names));
        mask = cap - 1;
    }
    if (names) {
        ts_tree_cursor_reset(&cur, scope);
        if (ts_tree_cursor_goto_first_child(&cur)) {
            do {
                TSNode kid = ts_tree_cursor_current_node(&cur);
                uint32_t off = 0;
                uint32_t len = 0;
                if (scc_is_type_kind(ts_node_type(kid)) && scc_name_range(ctx, kid, &off, &len)) {
                    scc_name_t *n = scc_name_find(names, mask, ctx->source, off, len);
                    n->off = off;
                    n->len = len;
                }
            } while (ts_tree_cursor_goto_next_sibling(&cur));
        }
    }
    if (objects) {
        ts_tree_cursor_reset(&cur, scope);
        if (ts_tree_cursor_goto_first_child(&cur)) {
            do {
                TSNode kid = ts_tree_cursor_current_node(&cur);
                if (strcmp(ts_node_type(kid), "object_definition") != 0) {
                    continue;
                }
                uint32_t off = 0;
                uint32_t len = 0;
                bool companion = names && scc_name_range(ctx, kid, &off, &len) &&
                                 scc_name_find(names, mask, ctx->source, off, len)->len != 0;
                scc_put(t, kid.id, companion ? SCC_COMPANION : SCC_PLAIN);
            } while (ts_tree_cursor_goto_next_sibling(&cur));
        }
    }
    ts_tree_cursor_delete(&cur);
    scc_put(t, scope.id, SCC_SCOPE);
}

/* This context's table, built for its own source; NULL without an arena. */
static scc_table_t *scc_table(CBMExtractCtx *ctx, CBMArena **arena) {
    CBMArena *a = ctx->scratch ? ctx->scratch : ctx->arena;
    if (!a || !ctx->source) {
        return NULL;
    }
    *arena = a;
    scc_table_t *t = (scc_table_t *)ctx->scala_companions;
    if (t && t->source == ctx->source) {
        return t;
    }
    t = cbm_arena_calloc(a, sizeof(*t));
    if (!t) {
        return NULL;
    }
    t->source = ctx->source;
    ctx->scala_companions = t;
    return t;
}

void cbm_scala_prime_scope(CBMExtractCtx *ctx, TSNode scope) {
    CBMArena *a = NULL;
    scc_table_t *t = ctx && ctx->language == CBM_LANG_SCALA ? scc_table(ctx, &a) : NULL;
    if (t) {
        scc_read_scope(ctx, t, a, scope);
    }
}

/* The answer recorded for `node`: SCC_EMPTY until its scope has been read. */
static uint8_t scc_answer(const scc_table_t *t, TSNode node) {
    return t->cap ? scc_find(t, node.id, false)->kind : SCC_EMPTY;
}

bool cbm_scala_is_companion_object(CBMExtractCtx *ctx, TSNode node, TSNode scope) {
    if (!ctx || ctx->language != CBM_LANG_SCALA || ts_node_is_null(node) ||
        strcmp(ts_node_type(node), "object_definition") != 0) {
        return false;
    }
    CBMArena *a = NULL;
    scc_table_t *t = scc_table(ctx, &a);
    if (!t) {
        return false;
    }
    uint8_t kind = scc_answer(t, node);
    if (kind == SCC_EMPTY && !t->root_read) {
        t->root_read = true;
        scc_read_scope(ctx, t, a, ctx->root);
        kind = scc_answer(t, node);
    }
    if (kind == SCC_EMPTY && !ts_node_is_null(scope)) {
        scc_read_scope(ctx, t, a, scope);
        kind = scc_answer(t, node);
    }
    if (kind == SCC_EMPTY) {
        /* An object in a scope nobody read ahead (a block, a package body):
         * one parent step, and that whole scope is answered with it. */
        scc_read_scope(ctx, t, a, ts_node_parent(node));
        kind = scc_answer(t, node);
    }
    return kind == SCC_COMPANION;
}

TSNode cbm_csharp_last_operand(TSNode op) {
    const char *kind = ts_node_type(op);
    if (strcmp(kind, "binary_expression") == 0) {
        return ts_node_child_by_field_name(op, TS_FIELD("right"));
    }
    if (strcmp(kind, "cast_expression") == 0) {
        return ts_node_child_by_field_name(op, TS_FIELD("value"));
    }
    if (strcmp(kind, "prefix_unary_expression") != 0 && strcmp(kind, "await_expression") != 0 &&
        strcmp(kind, "range_expression") != 0) {
        return (TSNode){0};
    }
    for (uint32_t i = ts_node_child_count(op); i > 0; i--) {
        TSNode last = ts_node_child(op, i - 1);
        const char *last_kind = ts_node_type(last);
        if (strcmp(last_kind, "comment") != 0) {
            bool value = ts_node_is_named(last) || strcmp(last_kind, "this") == 0;
            return value ? last : (TSNode){0};
        }
    }
    return (TSNode){0};
}

TSNode cbm_csharp_null_conditional_receiver(TSNode access) {
    TSNode at = ts_node_child_by_field_name(access, TS_FIELD("condition"));
    for (TSNode next = at; !ts_node_is_null(next);) {
        at = next;
        next = cbm_csharp_last_operand(at);
    }
    return at;
}

int cbm_csharp_type_arity(TSNode node) {
    TSNode tps = ts_node_child_by_field_name(node, TS_FIELD("type_parameters"));
    if (ts_node_is_null(tps)) {
        tps = cbm_find_child_by_kind(node, "type_parameter_list");
    }
    int arity = 0;
    uint32_t tpc = ts_node_is_null(tps) ? 0 : ts_node_named_child_count(tps);
    for (uint32_t t = 0; t < tpc; t++) {
        arity += strcmp(ts_node_type(ts_node_named_child(tps, t)), "type_parameter") == 0;
    }
    return arity;
}

size_t cbm_csharp_plain_base_len(const char *base) {
    const char *tick = base ? strrchr(base, '`') : NULL;
    if (!tick || tick == base) {
        return 0;
    }
    const char *digits = tick + SKIP_ONE;
    size_t n = strspn(digits, "0123456789");
    return n > 0 && digits[n] == '\0' ? (size_t)(tick - base) : 0;
}

/* The type arguments `<...>` opening at `lt`: their count (the first, then one
 * per top-level comma) into *arity; returns the character after the matching `>`, or the end of
 * the text when it is unbalanced. */
static const char *csharp_skip_type_args(const char *lt, int *arity) {
    int depth = 0;
    *arity = 0;
    for (const char *p = lt; *p; p++) {
        if (*p == '<' || *p == '(' || *p == '[') {
            *arity += depth == 0; /* the opening `<`: the first argument */
            depth++;
        } else if (*p == '>' || *p == ')' || *p == ']') {
            if (--depth == 0) {
                return p + SKIP_ONE;
            }
        } else if (*p == ',' && depth == SKIP_ONE) {
            (*arity)++;
        }
    }
    return lt + strlen(lt);
}

const char *cbm_csharp_arity_name(CBMArena *a, const char *text) {
    if (!text || !strchr(text, '<')) {
        return text;
    }
    /* A closed `<T>` (3 characters) becomes "`1" (2), so the result is never
     * longer; an unclosed trailing `<` could be, and gives NULL below. */
    size_t cap = strlen(text) + SKIP_ONE;
    char *out = (char *)cbm_arena_alloc(a, cap);
    if (!out) {
        return NULL;
    }
    size_t w = 0;
    for (const char *p = text; *p;) {
        if (*p != '<') {
            out[w++] = *p++;
            continue;
        }
        int arity = 0;
        p = csharp_skip_type_args(p, &arity);
        int n = snprintf(out + w, cap - w, "`%d", arity);
        if (n < 0 || (size_t)n >= cap - w) {
            return NULL;
        }
        w += (size_t)n;
    }
    out[w] = '\0';
    return out;
}

const char *cbm_scala_object_qn(CBMExtractCtx *ctx, TSNode node, TSNode scope,
                                const char *plain_qn) {
    if (!ctx || ctx->language != CBM_LANG_SCALA || !plain_qn ||
        !cbm_scala_is_companion_object(ctx, node, scope)) {
        return plain_qn;
    }
    const char *qn = cbm_arena_sprintf(ctx->arena, "%s" CBM_SCALA_OBJECT_QN_SUFFIX, plain_qn);
    return qn ? qn : plain_qn;
}

// True when `label` names a data relation: SQL CREATE TABLE / CREATE VIEW, and
// a dbt Model (a Jinja-templated .sql file, which materializes as a warehouse
// table or view). Relations live in the registry so FROM/JOIN and dbt ref()
// lineage can resolve, and sharing one label class is what lets a dbt model's
// ref() reach a Table declared in plain DDL elsewhere in the same repository.
// They are deliberately NOT type-like: they must never satisfy inheritance,
// impl-receiver, semantic-type, or LSP-registrar lookups, and resolver
// fallbacks treat them as lineage-only targets (see cbm_label_is_registry_symbol
// call sites).
bool cbm_label_is_relation(const char *label) {
    if (!label) {
        return false;
    }
    return strcmp(label, "Table") == 0 || strcmp(label, "View") == 0 || strcmp(label, "Model") == 0;
}

// True when `label` belongs in the cross-file name registry (see cbm.h). Single
// source of truth for every registry-seeding site — full, parallel and
// incremental pipelines MUST admit the same set or an incremental re-resolve
// diverges from a clean full reindex.
bool cbm_label_is_registry_symbol(const char *label) {
    if (!label) {
        return false;
    }
    /* "Constant" is a named, file-scope-transcending symbol exactly like
     * Variable: Chialisp's `(defconstant CREATE_COIN 51)` lives in an included
     * .clib and is referenced by name from every puzzle that includes it. Left
     * out of the registry it can never be the target of a cross-file resolve,
     * and the ~half of a Chialisp graph that is constants would be unreachable.
     * It is deliberately NOT type-like (cbm_label_is_type_like): a constant
     * must never satisfy an inheritance, impl-receiver or semantic-type
     * lookup. */
    return strcmp(label, "Function") == 0 || strcmp(label, "Method") == 0 ||
           cbm_label_is_type_like(label) || strcmp(label, "Variable") == 0 ||
           strcmp(label, "Constant") == 0 || strcmp(label, "Field") == 0 ||
           cbm_label_is_relation(label);
}

bool cbm_lisp_node_in_quote(CBMArena *a, TSNode node, const char *source) {
    TSNode cur = ts_node_parent(node);
    for (int guard = 0; guard < CBM_LISP_QUOTE_ANCESTOR_MAX && !ts_node_is_null(cur); guard++) {
        const char *ck = ts_node_type(cur);
        if ((strcmp(ck, "list") == 0 || strcmp(ck, "list_lit") == 0) &&
            ts_node_named_child_count(cur) > 0) {
            TSNode h = ts_node_named_child(cur, 0);
            const char *hk = ts_node_type(h);
            if (strcmp(hk, "symbol") == 0 || strcmp(hk, "sym_lit") == 0) {
                char *ht = cbm_node_text(a, h, source);
                if (ht &&
                    (strcmp(ht, "q") == 0 || strcmp(ht, "quote") == 0 || strcmp(ht, "qq") == 0)) {
                    return true;
                }
            }
        }
        cur = ts_node_parent(cur);
    }
    return false;
}

TSNode cbm_lisp_named_child_skip_comments(TSNode node, uint32_t want) {
    uint32_t nc = ts_node_named_child_count(node);
    uint32_t seen = 0;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(node, i);
        if (strcmp(ts_node_type(c), "comment") == 0) {
            continue;
        }
        if (seen == want) {
            return c;
        }
        seen++;
    }
    TSNode null_node = {0};
    return null_node;
}

bool cbm_chialisp_is_def_head(const char *t) {
    if (!t) {
        return false;
    }
    /* `export` and `namespace` are absent ON PURPOSE. `(export foo)` re-exports
     * a function `(defun foo ...)` already defined in the same file, so
     * admitting it here mints a SECOND node for the same symbol. They stay in
     * the not-a-call filter (extract_calls.c) because they are still not calls.
     */
    static const char *heads[] = {"mod",          "defun",       "defun-inline", "defmacro",
                                  "defmac",       "defconstant", "defconst",     "embed-file",
                                  "compile-file", NULL};
    for (int i = 0; heads[i]; i++) {
        if (strcmp(t, heads[i]) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_is_keyword(const char *name, CBMLanguage lang) {
    if (!name || !name[0]) {
        return true;
    }

    const char **keywords;
    switch (lang) {
    case CBM_LANG_GO:
        keywords = go_keywords;
        break;
    case CBM_LANG_PYTHON:
        keywords = python_keywords;
        break;
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
        keywords = js_keywords;
        break;
    case CBM_LANG_RUST:
        keywords = rust_keywords;
        break;
    case CBM_LANG_JAVA:
    case CBM_LANG_SCALA:
        keywords = java_keywords;
        break;
    case CBM_LANG_KOTLIN:
        keywords = kotlin_keywords;
        break;
    case CBM_LANG_PUPPET:
        keywords = puppet_keywords;
        break;
    case CBM_LANG_VB6:
        keywords = vb6_keywords;
        break;
    case CBM_LANG_SWIFT:
        /* `init` and `deinit` are Swift keywords. A reference to one
         * (`.init(...)`, `Foo.init`) names an initializer of a type the bare
         * name does not carry, so resolving it by name can only guess among
         * every type's initializer (#2379). Otherwise the generic set. */
        if (strcmp(name, "init") == 0 || strcmp(name, "deinit") == 0) {
            return true;
        }
        keywords = generic_keywords;
        break;
    default:
        keywords = generic_keywords;
        break;
    }

    for (const char **kw = keywords; *kw; kw++) {
        if (strcmp(name, *kw) == 0) {
            return true;
        }
    }
    return false;
}

// Builtins that appear in the keyword set above (so they are suppressed as bare
// usages) but for which we mint a real graph node and an LSP resolution, so a
// CALL to them must still be extracted. MUST stay in sync with kPyBuiltinNodes
// in internal/cbm/lsp/py_builtins.c — every entry here has a "builtins.<name>"
// node, so the resulting CALLS edge always has a target (never Module-sourced).
static const char *python_resolvable_builtins[] = {"len",  "print", "str",   "int",
                                                   "list", "dict",  "range", NULL};

bool cbm_is_resolvable_builtin(const char *name, CBMLanguage lang) {
    if (!name || !name[0]) {
        return false;
    }
    if (lang != CBM_LANG_PYTHON) {
        return false;
    }
    for (const char **b = python_resolvable_builtins; *b; b++) {
        if (strcmp(name, *b) == 0) {
            return true;
        }
    }
    return false;
}

// --- Export detection ---

bool cbm_is_exported(const char *name, CBMLanguage lang) {
    if (!name || !name[0]) {
        return false;
    }
    switch (lang) {
    case CBM_LANG_GO:
        return (name[0] >= 'A' && name[0] <= 'Z');
    case CBM_LANG_PYTHON:
        return (name[0] != '_');
    case CBM_LANG_JAVA:
    case CBM_LANG_CSHARP:
    case CBM_LANG_KOTLIN:
        return (name[0] >= 'A' && name[0] <= 'Z');
    default:
        return true;
    }
}

// --- Test file detection ---

static bool has_suffix(const char *str, const char *suffix) {
    size_t slen = strlen(str);
    size_t xlen = strlen(suffix);
    if (xlen > slen) {
        return false;
    }
    return strcmp(str + slen - xlen, suffix) == 0;
}

static bool has_prefix(const char *str, const char *prefix) {
    return strncmp(str, prefix, strlen(prefix)) == 0;
}

// Extract basename from path
static const char *path_basename(const char *path) {
    const char *last = strrchr(path, '/');
    return last ? last + SKIP_ONE : path;
}

// Strip extension from basename
static void strip_ext(const char *base, char *buf, size_t buflen) {
    const char *dot = strrchr(base, '.');
    if (dot && dot != base) {
        size_t len = (size_t)(dot - base);
        if (len >= buflen) {
            len = buflen - SKIP_ONE;
        }
        memcpy(buf, base, len);
        buf[len] = '\0';
    } else {
        snprintf(buf, buflen, "%s", base);
    }
}

static bool is_ascii_lower_char(char c) {
    return c >= 'a' && c <= 'z';
}

const char *cbm_find_jvm_source_set(const char *path, size_t dir_end, const char *seg,
                                    size_t seg_len) {
    if (!path || dir_end < seg_len) {
        return NULL;
    }
    const char *match = NULL;
    for (size_t i = 0; i <= dir_end - seg_len; i++) {
        if ((i == 0 || path[i - SKIP_ONE] == '/') && memcmp(path + i, seg, seg_len) == 0) {
            match = path + i;
        }
    }
    return match;
}

bool cbm_path_in_test_dir(const char *path, size_t dir_end) {
    if (!path || dir_end == 0) {
        return false;
    }
    size_t scan_end = dir_end;
    const char *base = path + dir_end;
    if (has_suffix(base, ".java") || has_suffix(base, ".kt")) {
        const char *main_ss =
            cbm_find_jvm_source_set(path, dir_end, "src/main/", SLEN("src/main/"));
        if (main_ss) {
            const char *test_ss =
                cbm_find_jvm_source_set(path, dir_end, "src/test/", SLEN("src/test/"));
            const char *it_ss = cbm_find_jvm_source_set(path, dir_end, "src/integrationTest/",
                                                        SLEN("src/integrationTest/"));
            bool has_later_test_ss = (test_ss && test_ss > main_ss) || (it_ss && it_ss > main_ss);
            if (!has_later_test_ss) {
                scan_end = (size_t)(main_ss - path);
            }
        }
    }
    if (scan_end == 0) {
        return false;
    }
    if (cbm_memmem(path, scan_end, "__tests__/", SLEN("__tests__/")) != NULL ||
        cbm_find_jvm_source_set(path, scan_end, "tests/", SLEN("tests/")) != NULL ||
        cbm_find_jvm_source_set(path, scan_end, "test/", SLEN("test/")) != NULL ||
        cbm_find_jvm_source_set(path, scan_end, "spec/", SLEN("spec/")) != NULL) {
        return true;
    }
    return cbm_find_jvm_source_set(path, scan_end, "src/integrationTest/",
                                   SLEN("src/integrationTest/")) != NULL;
}

bool cbm_jvm_match_test_filename(const char *base, size_t base_len, bool allow_spec,
                                 size_t *out_stem_len, const char **out_ext, size_t *out_ext_len) {
    if (!base) {
        return false;
    }
    const char *ext = NULL;
    size_t ext_len = 0;
    if (base_len >= SLEN(".kt") && memcmp(base + base_len - SLEN(".kt"), ".kt", SLEN(".kt")) == 0) {
        ext = ".kt";
        ext_len = SLEN(".kt");
    } else if (base_len >= SLEN(".java") &&
               memcmp(base + base_len - SLEN(".java"), ".java", SLEN(".java")) == 0) {
        ext = ".java";
        ext_len = SLEN(".java");
    } else {
        return false;
    }

    size_t noext_len = base_len - ext_len;
    size_t stem_len = 0;
    if (noext_len > SLEN("Tests") &&
        memcmp(base + noext_len - SLEN("Tests"), "Tests", SLEN("Tests")) == 0) {
        stem_len = noext_len - SLEN("Tests");
    } else if (noext_len > SLEN("Test") &&
               memcmp(base + noext_len - SLEN("Test"), "Test", SLEN("Test")) == 0) {
        stem_len = noext_len - SLEN("Test");
    } else if (allow_spec && noext_len > SLEN("Spec") &&
               memcmp(base + noext_len - SLEN("Spec"), "Spec", SLEN("Spec")) == 0) {
        stem_len = noext_len - SLEN("Spec");
    } else if (noext_len > SLEN("IT") &&
               memcmp(base + noext_len - SLEN("IT"), "IT", SLEN("IT")) == 0 &&
               is_ascii_lower_char(base[noext_len - SLEN("IT") - SKIP_ONE])) {
        stem_len = noext_len - SLEN("IT");
    } else {
        return false;
    }

    if (out_stem_len) {
        *out_stem_len = stem_len;
    }
    if (out_ext) {
        *out_ext = ext;
    }
    if (out_ext_len) {
        *out_ext_len = ext_len;
    }
    return true;
}

bool cbm_test_prefix_marks_test(const char *rel_path) {
    const char *base = path_basename(rel_path);
    if (!has_prefix(base, "test_")) {
        return false;
    }
    for (const char *p = rel_path; (p = strstr(p, "src/")) != NULL && p < base; p++) {
        if (p == rel_path || p[-1] == '/') {
            return false;
        }
    }
    return true;
}

bool cbm_is_test_file(const char *rel_path, CBMLanguage lang) {
    if (!rel_path) {
        return false;
    }
    const char *base = path_basename(rel_path);
    size_t dir_end = (size_t)(base - rel_path);

    /* Directory-based, language-agnostic: shared with cbm_is_test_path
     * (src/pipeline/pass_tests.c) so the extraction-time is_test_file flag
     * agrees with TESTS-edge detection (#1294, #1556). */
    if (cbm_path_in_test_dir(rel_path, dir_end)) {
        return true;
    }

    switch (lang) {
    case CBM_LANG_GO:
        return has_suffix(base, "_test.go");
    case CBM_LANG_PYTHON:
        return has_prefix(base, "test_") || has_suffix(base, "_test.py");
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS: {
        char noext[NOEXT_BUF];
        strip_ext(base, noext, sizeof(noext));
        return has_suffix(noext, ".test") || has_suffix(noext, ".spec") ||
               has_suffix(noext, "_test") || has_suffix(noext, "_spec") ||
               cbm_test_prefix_marks_test(rel_path);
    }
    case CBM_LANG_JAVA:
    case CBM_LANG_KOTLIN:
        return cbm_jvm_match_test_filename(base, strlen(base), false, NULL, NULL, NULL);
    case CBM_LANG_SCALA:
        return has_suffix(base, "Test.scala") || has_suffix(base, "Spec.scala");
    case CBM_LANG_RUST:
        // Rust tests are typically mod tests inside the file, but test files too
        return has_suffix(base, "_test.rs") || cbm_test_prefix_marks_test(rel_path);
    case CBM_LANG_RUBY:
        return has_suffix(base, "_test.rb") || has_suffix(base, "_spec.rb") ||
               cbm_test_prefix_marks_test(rel_path);
    case CBM_LANG_PHP:
        return has_suffix(base, "Test.php");
    case CBM_LANG_CSHARP:
        return has_suffix(base, "Tests.cs") || has_suffix(base, "Test.cs");
    case CBM_LANG_VISUALBASIC:
        return has_suffix(base, "Tests.vb") || has_suffix(base, "Test.vb");
    case CBM_LANG_CPP:
    case CBM_LANG_C:
        return has_suffix(base, "_test.c") || has_suffix(base, "_test.cc") ||
               has_suffix(base, "_test.cpp") || cbm_test_prefix_marks_test(rel_path);
    case CBM_LANG_MATLAB:
        return has_prefix(base, "test_") || has_prefix(base, "Test");
    default:
        return false;
    }
}

// --- AST traversal helpers ---

TSNode cbm_find_child_by_kind(TSNode parent, const char *kind) {
    uint32_t count = ts_node_child_count(parent);
    for (uint32_t i = 0; i < count; i++) {
        TSNode child = ts_node_child(parent, i);
        if (strcmp(ts_node_type(child), kind) == 0) {
            return child;
        }
    }
    TSNode null_node = {0};
    return null_node;
}

TSNode cbm_dart_mixin_name(CBMLanguage lang, TSNode node) {
    if (lang != CBM_LANG_DART || strcmp(ts_node_type(node), "mixin_declaration") != 0) {
        return (TSNode){0};
    }
    return cbm_find_child_by_kind(node, "identifier");
}

TSNode cbm_dart_type_alias_name(CBMLanguage lang, TSNode node) {
    if (lang != CBM_LANG_DART || strcmp(ts_node_type(node), "type_alias") != 0) {
        return (TSNode){0};
    }
    TSNode last_tid = {0};
    uint32_t count = ts_node_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        TSNode child = ts_node_child(node, i);
        const char *ck = ts_node_type(child);
        if (!ts_node_is_named(child) && strcmp(ck, "=") == 0) {
            return last_tid;
        }
        if (ts_node_is_named(child) && strcmp(ck, "formal_parameter_list") == 0) {
            return last_tid;
        }
        if (ts_node_is_named(child) && strcmp(ck, "type_identifier") == 0) {
            last_tid = child;
        }
    }
    return (TSNode){0};
}

bool cbm_objectscript_is_instance_call(TSNode node) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "method_call") == 0) {
        return true;
    }
    if (strcmp(kind, "do_parameter") != 0 && strcmp(kind, "job_argument") != 0) {
        return false;
    }
    return !ts_node_is_null(cbm_find_child_by_kind(node, "oref_method"));
}

bool cbm_is_call_site(CBMLanguage lang, TSNode node, const char **call_types) {
    if (cbm_kind_in_set(node, call_types)) {
        return true;
    }
    return lang == CBM_LANG_OBJECTSCRIPT_UDL && cbm_objectscript_is_instance_call(node);
}

int cbm_find_children_by_kind(TSNode parent, const char *kind, TSNode *out, int max) {
    if (ts_node_is_null(parent) || max <= 0) {
        return 0;
    }
    int n = 0;
    TSTreeCursor cur = ts_tree_cursor_new(parent);
    bool more = ts_tree_cursor_goto_first_child(&cur);
    while (more && n < max) {
        TSNode child = ts_tree_cursor_current_node(&cur);
        if (strcmp(ts_node_type(child), kind) == 0) {
            if (out) {
                out[n] = child;
            }
            n++;
        }
        more = ts_tree_cursor_goto_next_sibling(&cur);
    }
    ts_tree_cursor_delete(&cur);
    return n;
}

/* ── Node-type classification: TSSymbol bitset acceleration ───────────────
 * cbm_kind_in_set is called for nearly every AST node (function/class/call/
 * import/branching sets), so a linear strcmp over the type-name array is a hot
 * path. tree-sitter already assigns each node type a small integer TSSymbol, so
 * we precompute — per (language, type-array) — a bitset of the matching symbol
 * ids and test ts_node_symbol() in O(1) with no string work.
 *
 * The cache is THREAD-LOCAL: extraction workers are independent pthreads, so a
 * per-thread cache needs no locking and is trivially correct. Bitsets are built
 * once per (lang, array) per thread from static spec arrays (bounded, stable).
 * Any type name that fails to resolve to a symbol disables the bitset for that
 * set (exact=false) and we fall back to the exact strcmp behavior — so the
 * result is always identical to the original, only faster. */
static bool kind_in_set_strcmp(TSNode node, const char *const *types) {
    const char *kind = ts_node_type(node);
    for (const char *const *t = types; *t; t++) {
        if (strcmp(kind, *t) == 0) {
            return true;
        }
    }
    return false;
}

typedef struct {
    const TSLanguage *lang;   /* NULL = empty slot */
    const char *const *types; /* identity key (static spec array pointer) */
    uint64_t *bits;           /* symbol bitset; NULL when exact==false */
    uint32_t nsyms;           /* ts_language_symbol_count(lang) */
    bool exact;               /* false → every name resolved; use strcmp fallback */
} ks_slot_t;

enum { KS_SLOTS = 512, KS_SLOT_MASK = 511, KS_PROBE = 8 };
static CBM_TLS ks_slot_t ks_cache[KS_SLOTS];

static ks_slot_t *ks_build(const TSLanguage *lang, const char *const *types, ks_slot_t *s) {
    s->lang = lang;
    s->types = types;
    s->bits = NULL;
    s->nsyms = 0;
    s->exact = false;
    uint32_t nsyms = ts_language_symbol_count(lang);
    if (nsyms == 0) {
        return s; /* fall back to strcmp */
    }
    uint64_t *bits = calloc(((size_t)nsyms + 63) / 64, sizeof(uint64_t));
    if (!bits) {
        return s;
    }
    bool all_resolved = true;
    for (const char *const *t = types; *t; t++) {
        uint32_t len = (uint32_t)strlen(*t);
        /* A name may be a named node type or an anonymous token ("for", "&&"):
         * set whichever symbol(s) exist so ts_node_symbol matches either. */
        TSSymbol sn = ts_language_symbol_for_name(lang, *t, len, true);
        TSSymbol sa = ts_language_symbol_for_name(lang, *t, len, false);
        bool any = false;
        if (sn != 0 && sn < nsyms) {
            bits[sn >> 6] |= (uint64_t)1 << (sn & 63);
            any = true;
        }
        if (sa != 0 && sa < nsyms) {
            bits[sa >> 6] |= (uint64_t)1 << (sa & 63);
            any = true;
        }
        if (!any) {
            all_resolved = false; /* unknown name → can't represent exactly */
        }
    }
    if (!all_resolved) {
        free(bits);
        return s; /* exact stays false */
    }
    s->bits = bits;
    s->nsyms = nsyms;
    s->exact = true;
    return s;
}

/* Find or build the cache slot for (lang, types). Returns NULL only if the
 * thread-local table is saturated at this hash (extremely rare → strcmp). */
static ks_slot_t *ks_get(const TSLanguage *lang, const char *const *types) {
    uintptr_t h = ((uintptr_t)types >> 4) ^ ((uintptr_t)lang >> 3) ^ ((uintptr_t)types >> 13);
    for (int probe = 0; probe < KS_PROBE; probe++) {
        ks_slot_t *s = &ks_cache[(size_t)(h + (uintptr_t)probe) & KS_SLOT_MASK];
        if (s->lang == NULL) {
            return ks_build(lang, types, s);
        }
        if (s->lang == lang && s->types == types) {
            return s;
        }
    }
    return NULL;
}

bool cbm_kind_in_set(TSNode node, const char **types) {
    if (!types || !types[0]) {
        return false;
    }
    const TSLanguage *lang = ts_node_language(node);
    if (lang) {
        ks_slot_t *s = ks_get(lang, (const char *const *)types);
        if (s && s->exact && s->bits) {
            TSSymbol sym = ts_node_symbol(node);
            return sym < s->nsyms && (((s->bits[sym >> 6] >> (sym & 63)) & 1U) != 0);
        }
    }
    return kind_in_set_strcmp(node, (const char *const *)types);
}

static bool cpp_namespace_name_byte(unsigned char c) {
    enum { NON_ASCII = 0x80 };
    return isalnum(c) || c == '_' || c == '$' || c >= NON_ASCII;
}

char *cbm_cpp_namespace_segments(CBMArena *a, char *name) {
    if (!name || !strstr(name, "::")) {
        return name;
    }
    char *out = cbm_arena_alloc(a, strlen(name) + 1); /* "::" shrinks to "." */
    if (!out) {
        return name;
    }
    size_t len = 0;
    for (const char *at = name; *at;) {
        if (!cpp_namespace_name_byte((unsigned char)*at)) {
            at++;
            continue;
        }
        const char *word = at;
        while (cpp_namespace_name_byte((unsigned char)*at)) {
            at++;
        }
        size_t word_len = (size_t)(at - word);
        if (word_len == strlen("inline") && memcmp(word, "inline", word_len) == 0) {
            continue;
        }
        if (len) {
            out[len++] = '.';
        }
        memcpy(out + len, word, word_len);
        len += word_len;
    }
    out[len] = '\0';
    return len ? out : name;
}

size_t cbm_js_callback_base_len(const char *qn) {
    size_t len = strlen(qn);
    size_t end = len;
    while (end > 0 && qn[end - SKIP_ONE] >= '0' && qn[end - SKIP_ONE] <= '9') {
        end--;
    }
    size_t suffix = strlen(CBM_JS_CALLBACK_QN_SUFFIX);
    if (end == len || end <= suffix ||
        memcmp(qn + end - suffix, CBM_JS_CALLBACK_QN_SUFFIX, suffix) != 0 ||
        qn[end - suffix - SKIP_ONE] == '.') {
        return 0;
    }
    return end - suffix;
}

bool cbm_js_callback_shares_qn(const char *caller_qn, const char *shared_qn) {
    size_t shared = cbm_js_callback_base_len(caller_qn);
    return shared > 0 && strncmp(caller_qn, shared_qn, shared) == 0 && shared_qn[shared] == '\0';
}

bool cbm_is_namespace_scope_kind(CBMLanguage lang, const char *kind) {
    if (!kind) {
        return false;
    }
    if (lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA) {
        return strcmp(kind, "namespace_definition") == 0;
    }
    if (lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX || lang == CBM_LANG_ARKTS) {
        return strcmp(kind, "internal_module") == 0;
    }
    /* OCaml: `module M = struct ... end` is a module_definition holding one
     * module_binding per `and`-joined module; each binding names its scope. */
    if (lang == CBM_LANG_OCAML) {
        return strcmp(kind, "module_binding") == 0;
    }
    return false;
}

TSNode cbm_ocaml_module_binding_name(CBMLanguage lang, TSNode node) {
    if (lang != CBM_LANG_OCAML || strcmp(ts_node_type(node), "module_binding") != 0) {
        return (TSNode){0};
    }
    return cbm_find_child_by_kind(node, "module_name");
}

/* Free the calling thread's node-type bitset cache (the calloc'd `bits` arrays
 * that cbm_kind_in_set builds lazily). The cache is thread-local, so each worker
 * thread and the main thread must call this at teardown (worker exit / process
 * exit) for LeakSanitizer to report no leak. Safe if no cache was ever built. */
void cbm_kind_in_set_free_cache(void) {
    for (int i = 0; i < KS_SLOTS; i++) {
        free(ks_cache[i].bits);
        ks_cache[i].bits = NULL;
        ks_cache[i].lang = NULL;
        ks_cache[i].types = NULL;
        ks_cache[i].nsyms = 0;
        ks_cache[i].exact = false;
    }
}

bool cbm_has_ancestor_kind(TSNode node, const char *kind, int max_depth) {
    TSNode cur = node;
    for (int i = 0; i < max_depth; i++) {
        TSNode parent = ts_node_parent(cur);
        if (ts_node_is_null(parent)) {
            return false;
        }
        if (strcmp(ts_node_type(parent), kind) == 0) {
            return true;
        }
        cur = parent;
    }
    return false;
}

bool cbm_walk_stack_reserve(void **items, int *cap, int need, size_t elem_size,
                            const void *inline_buf, const char *walker) {
    if (need <= *cap) {
        return true;
    }
    size_t new_cap = (size_t)*cap;
    while (new_cap < (size_t)need) {
        new_cap *= 2;
    }
    void *grown = NULL;
    if (new_cap <= (size_t)INT_MAX && new_cap <= SIZE_MAX / elem_size) {
        if (*items == inline_buf) {
            grown = cbm_alloc(CBM_MEM_CLASS_EXTRACT, new_cap * elem_size);
            if (grown) {
                memcpy(grown, inline_buf, (size_t)*cap * elem_size);
            }
        } else {
            grown = cbm_realloc(CBM_MEM_CLASS_EXTRACT, *items, new_cap * elem_size);
        }
    }
    if (!grown) {
        char pending[24];
        snprintf(pending, sizeof(pending), "%d", need);
        cbm_log_error("extract.walk_stack_alloc_failed", "walker", walker, "pending", pending);
        return false;
    }
    *items = grown;
    *cap = (int)new_cap;
    return true;
}

void cbm_walk_stack_release(void *items, const void *inline_buf) {
    if (items != inline_buf) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, items);
    }
}

// On-stack first chunk of the walker stacks. Normal functions never leave it;
// only a pending set this large (a very wide or deep body) spills to the heap.
enum { WALK_STACK_INLINE = 512 };

// Iterative branching count (pre-order; no cap on the pending set).
static int count_branching_iter(TSNode root, const char **types) {
    TSNode inline_stack[WALK_STACK_INLINE];
    TSNode *stack = inline_stack;
    int cap = WALK_STACK_INLINE;
    int top = 0;
    int count = 0;
    stack[top++] = root;
    while (top > 0) {
        TSNode node = stack[--top];
        const char *kind = ts_node_type(node);
        for (const char **t = types; *t; t++) {
            if (strcmp(kind, *t) == 0) {
                count++;
                break;
            }
        }
        uint32_t n = ts_node_child_count(node);
        if (!cbm_walk_stack_reserve((void **)&stack, &cap, top + (int)n, sizeof(TSNode),
                                    inline_stack, "count_branching")) {
            count = CBM_WALK_METRIC_UNAVAILABLE;
            break;
        }
        for (int i = (int)n - SKIP_ONE; i >= 0; i--) {
            stack[top++] = ts_node_child(node, (uint32_t)i);
        }
    }
    cbm_walk_stack_release(stack, inline_stack);
    return count;
}

int cbm_count_branching(TSNode node, const char **branching_types) {
    if (!branching_types) {
        return 0;
    }
    return count_branching_iter(node, branching_types);
}

// Loop node-type names across tree-sitter grammars, for loop-nesting depth.
bool cbm_is_loop_node_type(const char *kind) {
    static const char *const loops[] = {
        "for_statement", "while_statement", "do_statement", "do_while_statement",
        "for_in_statement", "for_of_statement", "for_each_statement", "foreach_statement",
        "enhanced_for_statement", "for_range_loop", "c_style_for_statement", "for_expression",
        "while_expression", "loop_expression", "while_let_expression", "repeat_statement",
        "repeat_while_statement",
        // Pkl: `for (x in xs) { ... }` inside an object body.
        "forGenerator", "until", "while_modifier", "until_modifier", "for", "while", NULL};
    for (const char *const *l = loops; *l; l++) {
        if (strcmp(kind, *l) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_jvm_other_type(const CBMExtractCtx *ctx, TSNode receiver, const char *scope_qn) {
    if (ts_node_is_null(receiver)) {
        return false;
    }
    const char *text = ctx->source + ts_node_start_byte(receiver);
    size_t len = ts_node_end_byte(receiver) - ts_node_start_byte(receiver);
    size_t last = 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char ch = (unsigned char)text[i];
        if (ch == '.') {
            last = i + 1;
        } else if (!isalnum(ch) && ch != '_' && ch != '$' && ch < 0x80) {
            return false; /* a call, an element, a cast */
        }
    }
    if (last == len || !isupper((unsigned char)text[last])) {
        return false;
    }
    size_t name_len = len - last;
    for (const char *seg = scope_qn; seg; seg = strchr(seg, '.')) {
        seg += *seg == '.';
        if (strncmp(seg, text + last, name_len) == 0 &&
            (seg[name_len] == '.' || seg[name_len] == '\0')) {
            return false;
        }
    }
    return true;
}

// Is `kind` a chained member/subscript access node? Language-agnostic generic
// set covering the common grammars; used only for the structural "access depth"
// smell, so unmatched grammars simply report 0 (never wrong, just silent).
static bool is_member_access_node(const char *kind) {
    static const char *const access[] = {"member_expression",
                                         "field_expression",
                                         "selector_expression",
                                         "field_access",
                                         "member_access_expression",
                                         "navigation_expression",
                                         "attribute",
                                         "subscript_expression",
                                         "subscript",
                                         "index_expression",
                                         "element_access_expression",
                                         "scoped_identifier",
                                         NULL};
    for (const char *const *a = access; *a; a++) {
        if (strcmp(kind, *a) == 0) {
            return true;
        }
    }
    return false;
}

// One traversal computing cyclomatic + cognitive + loop-nesting + access-depth
// metrics. Each frame carries its branch-, loop- and access-nesting depth so
// every metric (cognitive Campbell penalty, loop_depth polynomial-degree proxy,
// max chained access depth) is produced in a single walk.
void cbm_compute_complexity(TSNode node, const char **branching_types, cbm_complexity_t *out) {
    out->cyclomatic = 0;
    out->cognitive = 0;
    out->loop_count = 0;
    out->loop_depth = 0;
    out->max_access_depth = 0;
    if (!branching_types) {
        return;
    }
    struct cx_frame {
        TSNode node;
        int bdepth;
        int ldepth;
        int adepth;
    };
    struct cx_frame inline_stack[WALK_STACK_INLINE];
    struct cx_frame *stack = inline_stack;
    int cap = WALK_STACK_INLINE;
    int top = 0;
    stack[top].node = node;
    stack[top].bdepth = 0;
    stack[top].ldepth = 0;
    stack[top].adepth = 0;
    top++;
    while (top > 0) {
        struct cx_frame f = stack[--top];
        const char *kind = ts_node_type(f.node);
        bool is_branch = false;
        for (const char **t = branching_types; *t; t++) {
            if (strcmp(kind, *t) == 0) {
                is_branch = true;
                break;
            }
        }
        int child_b = f.bdepth;
        int child_l = f.ldepth;
        /* Chained member/subscript access: a.b.c.d nests as access(access(access(a))),
         * so each consecutive access node deepens the chain; non-access nodes reset it. */
        int child_a = 0;
        if (ts_node_is_named(f.node) && is_member_access_node(kind)) {
            child_a = f.adepth + 1;
            if (child_a > out->max_access_depth) {
                out->max_access_depth = child_a;
            }
        }
        if (is_branch) {
            out->cyclomatic++;
            out->cognitive += 1 + f.bdepth; /* +1 plus nesting penalty (Campbell) */
            child_b = f.bdepth + 1;
        }
        /* Only *named* nodes count as loops. In many grammars (Go, C, …) the
         * loop's `for`/`while` keyword is an anonymous child token whose node
         * type literally equals "for"/"while"; without this guard each loop is
         * counted twice and nesting depth is inflated by one. Named loop nodes
         * (e.g. Ruby's `while`/`until`/`for`) still match correctly. */
        if (ts_node_is_named(f.node) && cbm_is_loop_node_type(kind)) {
            out->loop_count++;
            int d = f.ldepth + 1;
            if (d > out->loop_depth) {
                out->loop_depth = d;
            }
            child_l = d;
        }
        uint32_t n = ts_node_child_count(f.node);
        if (!cbm_walk_stack_reserve((void **)&stack, &cap, top + (int)n, sizeof(struct cx_frame),
                                    inline_stack, "compute_complexity")) {
            out->cyclomatic = CBM_WALK_METRIC_UNAVAILABLE;
            out->cognitive = CBM_WALK_METRIC_UNAVAILABLE;
            out->loop_count = CBM_WALK_METRIC_UNAVAILABLE;
            out->loop_depth = CBM_WALK_METRIC_UNAVAILABLE;
            out->max_access_depth = CBM_WALK_METRIC_UNAVAILABLE;
            break;
        }
        for (int i = (int)n - SKIP_ONE; i >= 0; i--) {
            stack[top].node = ts_node_child(f.node, (uint32_t)i);
            stack[top].bdepth = child_b;
            stack[top].ldepth = child_l;
            stack[top].adepth = child_a;
            top++;
        }
    }
    cbm_walk_stack_release(stack, inline_stack);
}

// --- Enclosing function detection ---

// Language-specific function node types for parent-chain walk
static const char *func_kinds_go[] = {"function_declaration", "method_declaration", NULL};
static const char *func_kinds_python[] = {"function_definition", NULL};
static const char *func_kinds_js[] = {"function_declaration", "method_definition", "arrow_function",
                                      "function_expression", NULL};
static const char *func_kinds_rust[] = {"function_item", NULL};
static const char *func_kinds_java[] = {"method_declaration", "constructor_declaration", NULL};
static const char *func_kinds_cpp[] = {"function_definition", NULL};
static const char *func_kinds_ruby[] = {"method", "singleton_method", NULL};
static const char *func_kinds_php[] = {"function_definition", "method_declaration", NULL};
static const char *func_kinds_lua[] = {"function_declaration", "function_definition", NULL};
static const char *func_kinds_scala[] = {"function_definition", NULL};
static const char *func_kinds_kotlin[] = {"function_declaration", NULL};
static const char *func_kinds_elixir[] = {"call", NULL}; // def/defp are call nodes
static const char *func_kinds_haskell[] = {"function", "value_definition", NULL};
static const char *func_kinds_ocaml[] = {"value_definition", "let_binding", NULL};
static const char *func_kinds_zig[] = {"function_declaration", "test_declaration", NULL};
static const char *func_kinds_bash[] = {"function_definition", NULL};
static const char *func_kinds_erlang[] = {"function_clause", NULL};
static const char *func_kinds_csharp[] = {"method_declaration", "constructor_declaration",
                                          "operator_declaration", NULL};
static const char *func_kinds_matlab[] = {"function_definition", NULL};
static const char *func_kinds_lean[] = {"def", "theorem", "instance", "abbrev", NULL};
static const char *func_kinds_form[] = {"procedure_definition", NULL};
static const char *func_kinds_magma[] = {"function_definition", "procedure_definition",
                                         "intrinsic_definition", NULL};
static const char *func_kinds_wolfram[] = {"set_delayed_top", "set_top", "set_delayed", "set",
                                           NULL};
static const char *func_kinds_generic[] = {"function_declaration", "function_definition",
                                           "method_declaration", "method_definition", NULL};

static const char **func_kinds_for_lang(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_GO:
        return func_kinds_go;
    case CBM_LANG_PYTHON:
        return func_kinds_python;
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
        return func_kinds_js;
    case CBM_LANG_RUST:
        return func_kinds_rust;
    case CBM_LANG_JAVA:
        return func_kinds_java;
    case CBM_LANG_CPP:
    case CBM_LANG_C:
        return func_kinds_cpp;
    case CBM_LANG_RUBY:
        return func_kinds_ruby;
    case CBM_LANG_PHP:
        return func_kinds_php;
    case CBM_LANG_LUA:
        return func_kinds_lua;
    case CBM_LANG_SCALA:
        return func_kinds_scala;
    case CBM_LANG_KOTLIN:
        return func_kinds_kotlin;
    case CBM_LANG_ELIXIR:
        return func_kinds_elixir;
    case CBM_LANG_HASKELL:
        return func_kinds_haskell;
    case CBM_LANG_OCAML:
        return func_kinds_ocaml;
    case CBM_LANG_ZIG:
        return func_kinds_zig;
    case CBM_LANG_BASH:
        return func_kinds_bash;
    case CBM_LANG_ERLANG:
        return func_kinds_erlang;
    case CBM_LANG_CSHARP:
        return func_kinds_csharp;
    case CBM_LANG_MATLAB:
        return func_kinds_matlab;
    case CBM_LANG_LEAN:
        return func_kinds_lean;
    case CBM_LANG_FORM:
        return func_kinds_form;
    case CBM_LANG_MAGMA:
        return func_kinds_magma;
    case CBM_LANG_WOLFRAM:
        return func_kinds_wolfram;
    default: {
        /* Enclosing-function drift fix (QUALITY_ANALYSIS gap #3): languages
         * without a curated func_kinds entry previously fell back to
         * func_kinds_generic, which misses their real function node types
         * (e.g. dart function_signature, perl subroutine_declaration_statement,
         * scss mixin_statement, nix function_expression, fortran subroutine,
         * cobol program_definition, verilog/vhdl, ...). The enclosing-function
         * walk then never found the parent function and attributed every
         * in-body call to the Module node. Use the language spec's
         * function_node_types (the single source of truth that extraction
         * already uses) when the curated switch has no entry. Curated languages
         * above are unchanged. */
        const CBMLangSpec *spec = cbm_lang_spec(lang);
        if (spec && spec->function_node_types && spec->function_node_types[0])
            return spec->function_node_types;
        return func_kinds_generic;
    }
    }
}

TSNode cbm_find_enclosing_func(TSNode node, CBMLanguage lang) {
    const char **kinds = func_kinds_for_lang(lang);
    TSNode cur = node;
    for (;;) {
        TSNode parent = ts_node_parent(cur);
        if (ts_node_is_null(parent)) {
            break;
        }
        const char *pk = ts_node_type(parent);
        for (const char **k = kinds; *k; k++) {
            if (strcmp(pk, *k) == 0) {
                return parent;
            }
        }
        cur = parent;
    }
    TSNode null_node = {0};
    return null_node;
}

// Check if a node type is a terminal C declarator name.
static bool is_c_terminal_name(const char *dk) {
    return strcmp(dk, "identifier") == 0 || strcmp(dk, "field_identifier") == 0 ||
           strcmp(dk, "operator_name") == 0 || strcmp(dk, "operator_cast") == 0 ||
           strcmp(dk, "destructor_name") == 0;
}

// Resolve name from a C++ qualified_identifier/scoped_identifier.
static TSNode resolve_qualified_name(TSNode decl) {
    static const char *name_kinds[] = {"operator_name", "operator_cast",    "destructor_name",
                                       "identifier",    "field_identifier", NULL};
    for (TSNode inner = ts_node_child_by_field_name(decl, TS_FIELD("name"));
         !ts_node_is_null(inner) && (strcmp(ts_node_type(inner), "qualified_identifier") == 0 ||
                                     strcmp(ts_node_type(inner), "scoped_identifier") == 0);
         inner = ts_node_child_by_field_name(decl, TS_FIELD("name"))) {
        decl = inner;
    }
    for (const char **k = name_kinds; *k; k++) {
        TSNode found = cbm_find_child_by_kind(decl, *k);
        if (!ts_node_is_null(found)) {
            return found;
        }
    }
    TSNode null_node = {0};
    return null_node;
}

bool cbm_c_qualifier_is_recovered(TSNode qid) {
    if (ts_node_is_null(qid)) {
        return false;
    }
    uint32_t nc = ts_node_child_count(qid);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(qid, i);
        if (!ts_node_is_named(c) && strcmp(ts_node_type(c), "::") == 0) {
            return ts_node_is_missing(c);
        }
    }
    return false;
}

/* A function DEFINITION's parameter list: empty, `(void)`, or every parameter
 * named (variadic `...` allowed). A function-like macro invocation that only
 * looks like a declarator — `TEST_BEGIN(test_name)`, whose one "parameter" is
 * an untyped identifier read as a type — fails this, so its macro name is never
 * mistaken for the defined function's name. */
static bool c_params_name_every_parameter(TSNode params) {
    enum { MAX_PARAMS_CHECKED = 64 }; /* indexed child access: keep it small */
    uint32_t nc = ts_node_named_child_count(params);
    if (nc > MAX_PARAMS_CHECKED) {
        return false;
    }
    for (uint32_t i = 0; i < nc; i++) {
        TSNode p = ts_node_named_child(params, i);
        const char *pk = ts_node_type(p);
        if (strcmp(pk, "comment") == 0 || strcmp(pk, "variadic_parameter") == 0) {
            continue;
        }
        if (!ts_node_is_null(ts_node_child_by_field_name(p, TS_FIELD("declarator")))) {
            continue;
        }
        /* `(void)`: the one parameter is an unnamed primitive type. */
        TSNode type = ts_node_child_by_field_name(p, TS_FIELD("type"));
        if (nc != 1 || ts_node_is_null(type) || strcmp(ts_node_type(type), "primitive_type") != 0) {
            return false;
        }
    }
    return true;
}

TSNode cbm_c_recovered_func_name(TSNode func_declarator) {
    TSNode null_node = {0};
    if (ts_node_is_null(func_declarator) ||
        strcmp(ts_node_type(func_declarator), "function_declarator") != 0) {
        return null_node;
    }
    TSNode params = ts_node_child_by_field_name(func_declarator, TS_FIELD("parameters"));
    if (ts_node_is_null(params) || !c_params_name_every_parameter(params)) {
        return null_node;
    }
    TSNode err = ts_node_prev_sibling(params);
    if (ts_node_is_null(err) || strcmp(ts_node_type(err), "ERROR") != 0) {
        return null_node;
    }
    /* Only the macro-prefix shape: the ERROR holds nothing but bare identifiers
     * (the real name, possibly after further attribute macros). Any other token
     * means the region is not a declaration this rule can vouch for. */
    enum { MAX_PREFIX_TOKENS = 4 };
    uint32_t nc = ts_node_child_count(err);
    if (nc == 0 || nc > MAX_PREFIX_TOKENS) {
        return null_node;
    }
    TSNode last = null_node;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(err, i);
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "identifier") != 0 && strcmp(ck, "type_identifier") != 0) {
            return null_node;
        }
        last = c;
    }
    return last;
}

// Macro-wrapped definition name — see the header for the full rationale (#946).
TSNode cbm_c_macro_wrapped_name_node(TSNode decl) {
    TSNode null_node = {0};
    if (ts_node_is_null(decl) || strcmp(ts_node_type(decl), "function_declarator") != 0) {
        return null_node;
    }
    TSNode macro = ts_node_child_by_field_name(decl, TS_FIELD("declarator"));
    if (ts_node_is_null(macro) || strcmp(ts_node_type(macro), "function_declarator") != 0) {
        return null_node;
    }
    // The macro itself is a plain or class-qualified name: FNAME / Cls::__API_HOOK.
    TSNode macro_name = ts_node_child_by_field_name(macro, TS_FIELD("declarator"));
    const char *mk = ts_node_is_null(macro_name) ? "" : ts_node_type(macro_name);
    if (strcmp(mk, "identifier") != 0 && strcmp(mk, "qualified_identifier") != 0) {
        return null_node;
    }
    // Exactly one argument, and that argument is a bare name: the grammar reads
    // it as a parameter whose type is the name, with no declarator or qualifier.
    // A multi-argument wrapper does not say which argument names the function.
    TSNode args = ts_node_child_by_field_name(macro, TS_FIELD("parameters"));
    if (ts_node_is_null(args) || ts_node_named_child_count(args) != SKIP_ONE) {
        return null_node;
    }
    TSNode arg = ts_node_named_child(args, 0);
    if (strcmp(ts_node_type(arg), "parameter_declaration") != 0 ||
        ts_node_named_child_count(arg) != SKIP_ONE) {
        return null_node;
    }
    TSNode name = ts_node_child_by_field_name(arg, TS_FIELD("type"));
    const char *nk = ts_node_is_null(name) ? "" : ts_node_type(name);
    if (strcmp(nk, "type_identifier") != 0 && strcmp(nk, "identifier") != 0) {
        return null_node;
    }
    return name;
}

// Resolve function name from C/C++/CUDA/GLSL declarator chain. Shared canonical
// implementation — see the header for the full rationale (#438).
TSNode cbm_resolve_c_declarator_name_node(TSNode func_node) {
    TSNode decl = ts_node_child_by_field_name(func_node, TS_FIELD("declarator"));
    /* Set once a recovered `RetT::name` qualifier was stepped through: on that
     * path the C++ grammar names the function with a type_identifier. */
    bool recovered = false;
    for (int depth = 0; depth < CBM_DECLARATOR_DEPTH_LIMIT && !ts_node_is_null(decl); depth++) {
        const char *dk = ts_node_type(decl);
        if (is_c_terminal_name(dk) || (recovered && strcmp(dk, "type_identifier") == 0)) {
            return decl;
        }
        if (strcmp(dk, "function_declarator") == 0) {
            TSNode real = cbm_c_recovered_func_name(decl);
            if (!ts_node_is_null(real)) {
                return real;
            }
        }
        if (strcmp(dk, "qualified_identifier") == 0 || strcmp(dk, "scoped_identifier") == 0) {
            if (cbm_c_qualifier_is_recovered(decl)) {
                /* `API RetT name(...)`: the "scope" is the return type, the name
                 * side carries the real declarator chain. */
                decl = ts_node_child_by_field_name(decl, TS_FIELD("name"));
                recovered = true;
                continue;
            }
            return resolve_qualified_name(decl);
        }
        /* #946: `FNAME(first)(void)` names the def `first`, not `FNAME` — every
         * definition wrapped by the same macro otherwise shares one QN. */
        TSNode wrapped = cbm_c_macro_wrapped_name_node(decl);
        if (!ts_node_is_null(wrapped)) {
            return wrapped;
        }
        TSNode inner = ts_node_child_by_field_name(decl, TS_FIELD("declarator"));
        if (ts_node_is_null(inner) && ts_node_named_child_count(decl) > 0) {
            inner = ts_node_named_child(decl, 0);
        }
        if (ts_node_is_null(inner)) {
            break;
        }
        decl = inner;
    }
    TSNode null_node = {0};
    return null_node;
}

/* The C-declarator grammars: same set resolve_func_name_c_family routes through
 * cbm_resolve_c_declarator_name_node. */
static bool c_declarator_lang(CBMLanguage lang) {
    return lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA ||
           lang == CBM_LANG_GLSL || lang == CBM_LANG_HLSL || lang == CBM_LANG_ISPC ||
           lang == CBM_LANG_SLANG || lang == CBM_LANG_OBJC;
}

bool cbm_c_reserved_func_name(const char *name) {
    /* Statement/operator keywords: error recovery over preprocessor-split code
     * reads `else if (a) (b) {` as a definition `else if(...) {...}`. */
    static const char *const kw[] = {"if",       "else", "for",     "while",   "do",
                                     "switch",   "case", "default", "return",  "break",
                                     "continue", "goto", "sizeof",  "typedef", NULL};
    if (!name) {
        return false;
    }
    for (const char *const *k = kw; *k; k++) {
        if (strcmp(name, *k) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_is_c_preprocessor_lang(CBMLanguage lang) {
    return lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA ||
           lang == CBM_LANG_GLSL || lang == CBM_LANG_OBJC || lang == CBM_LANG_ISPC;
}

// Convert a resolved function/method name node to its name string. Most nodes
// map directly to their text, but a C++ conversion-operator's `operator_cast`
// node spans the full "operator bool() const" — this grammar folds the parameter
// list and cv-qualifiers into the node. The method's name is only the
// "operator <type>" prefix, so truncate at the first '(' and trim trailing
// space. Without this the conversion operator is indexed as "operator bool()
// const", and a member lookup for "operator bool" (the implicit call in
// `if (obj)`) misses.
char *cbm_func_name_node_text(CBMArena *a, TSNode name_node, const char *source, CBMLanguage lang) {
    if (lang == CBM_LANG_SWIFT) {
        const char *kind = ts_node_type(name_node);
        if (strcmp(kind, "init_declaration") == 0) {
            return cbm_arena_strdup(a, "init");
        }
        if (strcmp(kind, "deinit_declaration") == 0) {
            return cbm_arena_strdup(a, "deinit");
        }
    }

    char *text = cbm_node_text(a, name_node, source);
    /* #3446: in the JS family only `module.exports = <anonymous function>` names
     * a function by a member_expression (cbm_resolve_func_name); any other
     * left side stays unnamed. */
    if (text &&
        (lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX ||
         lang == CBM_LANG_ARKTS) &&
        strcmp(ts_node_type(name_node), "member_expression") == 0) {
        return strcmp(text, "module.exports") == 0 ? cbm_arena_strdup(a, CBM_CJS_EXPORTS_NAME)
                                                   : NULL;
    }
    if (text && lang == CBM_LANG_VB6) {
        cbm_vb6_strip_type_suffix(text); /* `Function GetText$()` is GetText */
    }
    /* A C keyword is never a function name: the definition is an error-recovery
     * artifact. No name means no def and no call scope (calls inside fall back
     * to the enclosing scope), the same as any unnamed definition. */
    if (text && c_declarator_lang(lang) && cbm_c_reserved_func_name(text)) {
        return NULL;
    }
    if (text && strcmp(ts_node_type(name_node), "operator_cast") == 0) {
        char *paren = strchr(text, '(');
        if (paren) {
            while (paren > text && (paren[-1] == ' ' || paren[-1] == '\t')) {
                paren--;
            }
            *paren = '\0';
        }
    }
    /* C# `operator +` is named by its token alone, an anonymous node; any other C# name
     * is a named node. Spelled like C++'s `operator+` and `operator bool`, here so the
     * def name and the call-scope QN cannot disagree. */
    if (text && lang == CBM_LANG_CSHARP && !ts_node_is_named(name_node)) {
        bool word = text[0] >= 'a' && text[0] <= 'z'; /* operator true, operator false */
        return cbm_arena_sprintf(a, "operator%s%s", word ? " " : "", text);
    }
    /* Nix quoted attrpath segment: `"kebab-case" = a: a;` and `services."my.svc" = …`
     * are ordinary names that merely need quoting in source. The node text carries
     * the delimiters, so without this the def is named `"kebab-case"` — quotes and
     * all — and every consumer keying on the name (search, CALLS resolution, the
     * LSP join) would have to know to re-quote. Stripped here rather than in the
     * resolver so the def name and the call-scope QN, which both route through this
     * function, cannot disagree. */
    if (text && lang == CBM_LANG_NIX) {
        cbm_nix_strip_attr_quotes(text);
    }
    /* VB keyword-escaped name (`Sub [Option]`): the brackets are lexical, the
     * def name and every reference spell the bare word. Stripped here, not in
     * the resolver, so the def name and the call-scope QN — both route
     * through this function — cannot disagree (review #3402). */
    if (text && lang == CBM_LANG_VISUALBASIC) {
        cbm_vb_strip_escape_brackets(text);
    }
    /* Haskell infix-form operator definition: `a <+> b = …` resolves to the bare
     * `operator` node `<+>`, while the prefix form `(<+>) a b = …` is named by its
     * `prefix_id` text `(<+>)`. Parenthesise here, not in the resolver, so both
     * forms mint the same name and the def name and the call-scope QN, which both
     * route through this function, cannot disagree (#2440). */
    if (text && lang == CBM_LANG_HASKELL && strcmp(ts_node_type(name_node), "operator") == 0) {
        return cbm_arena_sprintf(a, "(%s)", text);
    }
    return text;
}

/* ── Nix attrpath helpers ───────────────────────────────────
 * A Nix binding's name is a PATH (`a.b.c = …`), whose segments may be quoted or
 * interpolated. These render it the way the rest of the extractor expects: leaf
 * segment as the name, leading segments as scope. Shared by the defs and unified
 * (call-scope) extractors so both compute the same QN — if they disagree, a CALLS
 * edge names a source node that does not exist and is dropped at write, which is
 * precisely how the function-header bug manifested. */

/* Strip one matching pair of surrounding double quotes, in place. */
void cbm_nix_strip_attr_quotes(char *text) {
    if (!text) {
        return;
    }
    size_t len = strlen(text);
    if (len >= CBM_QUOTE_PAIR && text[0] == '"' && text[len - SKIP_ONE] == '"') {
        memmove(text, text + SKIP_ONE, len - PAIR_LEN);
        text[len - PAIR_LEN] = '\0';
    }
}

/* Whether one dotted segment (`seg`, `len` bytes) is a VB escaped name whose
 * brackets go: `[Errors]`. A word the keyword filters drop (`[default]`,
 * `[new]`) keeps its brackets, at its declaration and at every reference
 * alike, so the two still meet. `[]` names nothing: cbm_is_keyword counts the
 * empty word as a keyword, so it keeps its brackets the same way. */
static bool vb_escaped_segment(const char *seg, size_t len) {
    if (len < PAIR_LEN || seg[0] != '[' || seg[len - SKIP_ONE] != ']') {
        return false;
    }
    size_t inner_len = len - PAIR_LEN;
    char inner[CBM_SZ_64];
    if (inner_len >= sizeof(inner)) {
        return true; /* longer than any keyword */
    }
    memcpy(inner, seg + SKIP_ONE, inner_len);
    inner[inner_len] = '\0';
    return !cbm_is_keyword(inner, CBM_LANG_VISUALBASIC);
}

/* VB escapes an identifier that collides with a keyword in brackets:
 * `Enum [Errors]` declares the type Errors, and every reference spells it
 * without the brackets. Strip the bracket pair of every dotted segment in
 * place (in place, like cbm_nix_strip_attr_quotes), so a declared name, a
 * callee (`[Stop]`, `a.[Next]`) and a receiver (`Me.[Errors]`) all spell the
 * bare word (review #3402: `Errors.FILE_NOT_FOUND` never reached the member of
 * `[Errors]`). A dot inside parentheses separates nothing. */
void cbm_vb_strip_escape_brackets(char *text) {
    if (!text) {
        return;
    }
    char *out = text;
    const char *seg = text;
    int depth = 0;
    for (const char *p = text;; p++) {
        char c = *p;
        if (c == '(') {
            depth++;
        } else if (c == ')' && depth > 0) {
            depth--;
        }
        if (c != '\0' && (c != '.' || depth > 0)) {
            continue;
        }
        size_t len = (size_t)(p - seg);
        bool strip = vb_escaped_segment(seg, len);
        size_t keep = strip ? len - PAIR_LEN : len;
        memmove(out, strip ? seg + SKIP_ONE : seg, keep);
        out += keep;
        if (c == '\0') {
            break;
        }
        *out++ = '.';
        seg = p + SKIP_ONE;
    }
    *out = '\0';
}

/* True when a segment contains a `${...}` interpolation, and therefore has no
 * statically knowable name. Iterative pre-order cursor walk: no pending-node
 * stack, so a long quoted segment never hides its interpolation (#2388), and the
 * lint forbids unlisted recursion. */
bool cbm_nix_attr_is_interpolated(TSNode attr) {
    if (ts_node_is_null(attr)) {
        return false;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(attr);
    bool found = false;
    for (;;) {
        TSNode cur = ts_tree_cursor_current_node(&cursor);
        if (ts_node_is_named(cur) && strcmp(ts_node_type(cur), "interpolation") == 0) {
            found = true;
            break;
        }
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        bool done = false;
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                done = true;
                break;
            }
        }
        if (done) {
            break;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return found;
}

/* The leaf segment of an attrpath — the name. `attr` is a FIELD in this grammar,
 * not a node type (segments are identifier / string_expression / interpolation),
 * so iterate named children rather than matching on a type string. */
TSNode cbm_nix_attrpath_last_attr(TSNode attrpath) {
    TSNode last = {0};
    if (ts_node_is_null(attrpath)) {
        return last;
    }
    uint32_t n = ts_node_named_child_count(attrpath);
    if (n == 0) {
        return last;
    }
    return ts_node_named_child(attrpath, n - SKIP_ONE);
}

/* The scope prefix of an attrpath: every segment except the leaf, quote-stripped
 * and dot-joined. `a.b.fn = …` yields "a.b" so it qualifies identically to the
 * nested spelling `a = { b = { fn = …; }; }`. Returns NULL for a single-segment
 * path (no scope) or when a leading segment is interpolated (not nameable). */
const char *cbm_nix_attrpath_scope(CBMArena *a, TSNode attrpath, const char *source) {
    if (ts_node_is_null(attrpath)) {
        return NULL;
    }
    uint32_t n = ts_node_named_child_count(attrpath);
    if (n <= SKIP_ONE) {
        return NULL;
    }
    const char *scope = NULL;
    for (uint32_t i = 0; i + SKIP_ONE < n; i++) {
        TSNode seg = ts_node_named_child(attrpath, i);
        if (cbm_nix_attr_is_interpolated(seg)) {
            return NULL;
        }
        char *seg_text = cbm_node_text(a, seg, source);
        if (!seg_text || !seg_text[0]) {
            return NULL;
        }
        cbm_nix_strip_attr_quotes(seg_text);
        scope = scope ? cbm_arena_sprintf(a, "%s.%s", scope, seg_text) : seg_text;
    }
    return scope;
}

/* True when a Nix `binding`'s value is an attribute set, i.e. the binding names a
 * scope rather than defining a value. Deliberately excludes `let` bindings and
 * lambda-valued bindings: the former are lexical (C++ does not qualify by block
 * scope either), the latter are definitions in their own right. */
bool cbm_nix_binding_is_attrset_scope(TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "binding") != 0) {
        return false;
    }
    TSNode value = ts_node_child_by_field_name(node, TS_FIELD("expression"));
    if (ts_node_is_null(value)) {
        return false;
    }
    const char *vk = ts_node_type(value);
    return strcmp(vk, "attrset_expression") == 0 || strcmp(vk, "rec_attrset_expression") == 0;
}

/* The scope QN contributed by a Nix `binding` whose value is an attribute set —
 * `setA = { … }` contributes "…file.setA", and a dotted `a.b = { … }` contributes
 * "…file.a.b". Returns saved_enclosing unchanged when the binding cannot name a
 * scope (empty or interpolated attrpath).
 *
 * Lives here, called by BOTH extract_defs.c and extract_unified.c, because those
 * two files carry separate compute_class_qn implementations. A def QN and a
 * call-scope QN that disagree by even one segment make the CALLS edge name a
 * source node that was never minted, and it is silently dropped at write. Sharing
 * the computation makes that class of drift impossible rather than merely
 * unlikely. */
const char *cbm_nix_binding_scope_qn(CBMExtractCtx *ctx, TSNode node, const char *saved_enclosing) {
    if (!ctx || ts_node_is_null(node) || strcmp(ts_node_type(node), "binding") != 0) {
        return saved_enclosing;
    }
    TSNode attrpath = ts_node_child_by_field_name(node, TS_FIELD("attrpath"));
    TSNode leaf = cbm_nix_attrpath_last_attr(attrpath);
    if (ts_node_is_null(leaf) || cbm_nix_attr_is_interpolated(leaf)) {
        return saved_enclosing;
    }
    char *leaf_text = cbm_node_text(ctx->arena, leaf, ctx->source);
    if (!leaf_text || !leaf_text[0]) {
        return saved_enclosing;
    }
    cbm_nix_strip_attr_quotes(leaf_text);
    const char *scope = cbm_nix_attrpath_scope(ctx->arena, attrpath, ctx->source);
    const char *rel = scope ? cbm_arena_sprintf(ctx->arena, "%s.%s", scope, leaf_text) : leaf_text;
    if (saved_enclosing) {
        return cbm_arena_sprintf(ctx->arena, "%s.%s", saved_enclosing, rel);
    }
    return cbm_fqn_compute_source_lang(ctx->arena, ctx->project, ctx->rel_path, rel, ctx->language);
}

/* The QN-relative name of a Nix binding: its attrpath scope joined to its leaf
 * name. `a.b.fn = …` yields "a.b.fn"; a bare `fn = …` yields "fn". Callers prepend
 * either the enclosing attrset scope or the module QN, so the two scope sources —
 * a dotted attrpath and an enclosing attrset — compose. Takes the already-resolved
 * leaf name rather than re-deriving it, so it cannot disagree with the name the
 * def was minted under. */
const char *cbm_nix_qn_name(CBMArena *a, TSNode func_node, const char *source, const char *name) {
    if (!name) {
        return NULL;
    }
    TSNode parent = ts_node_parent(func_node);
    if (ts_node_is_null(parent) || strcmp(ts_node_type(parent), "binding") != 0) {
        return name;
    }
    TSNode attrpath = ts_node_child_by_field_name(parent, TS_FIELD("attrpath"));
    const char *scope = cbm_nix_attrpath_scope(a, attrpath, source);
    return scope ? cbm_arena_sprintf(a, "%s.%s", scope, name) : name;
}

/* ── Elixir def-head guards ─────────────────────────────────── */

/* The guard sits on the head, not beside it: `def name(args) when guard` parses
 * as a single `when` binary_operator whose left operand is `name(args)`. The
 * operator field is an exact anonymous token, so the check is the token type
 * rather than the node kind — `def a + b` is a binary_operator head too, and
 * unwrapping it would name the function after its left parameter. */
bool cbm_elixir_is_when_guard(TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "binary_operator") != 0) {
        return false;
    }
    TSNode op = ts_node_child_by_field_name(node, TS_FIELD("operator"));
    return !ts_node_is_null(op) && strcmp(ts_node_type(op), "when") == 0;
}

/* One `when` level off a def's first argument, or the node unchanged.
 *
 * There is deliberately no named-child fallback for a missing `left`. An infix
 * operator cannot reduce without a left operand, so tree-sitter-elixir never
 * builds a `when` binary_operator that lacks one: measured over every guarded
 * shape in the suite plus a corpus of truncated heads (`def when true`,
 * `def f(x) when`, `def f(x) when when is_x(x)`, `def when() when when`),
 * `left` was present on all 66 unwraps, ERROR-recovered parses included, and
 * every one had the left operand as named child 0. Where the left operand was
 * genuinely absent the grammar produced no `when` operator at all -- it read
 * `when` as the head identifier -- so the unwrap is never entered. A
 * named-child fallback would therefore be dead on a well-formed tree and, on
 * the hypothetical malformed one, would hand back named child 0 without
 * knowing it is the left operand rather than the guard expression: naming the
 * function after its own guard. Returning the node unchanged degrades to the
 * pre-guard behaviour instead, which is the safe direction. */
static TSNode elixir_unwrap_one_guard(TSNode first_arg) {
    if (!cbm_elixir_is_when_guard(first_arg)) {
        return first_arg;
    }
    TSNode lhs = ts_node_child_by_field_name(first_arg, TS_FIELD("left"));
    return ts_node_is_null(lhs) ? first_arg : lhs;
}

/* The head under every guard a def's first argument carries, or first_arg
 * unchanged when it carries none. Elixir admits more than one guard on a
 * clause -- `def f(x) when is_atom(x) when is_binary(x)` -- and
 * tree-sitter-elixir nests those RIGHT-associatively, measured on that exact
 * source: `when(f(x), when(is_atom(x), is_binary(x)))`. The declared head is
 * therefore the outer operator's left operand and one peel reaches it. The
 * peel still runs to a fixed point: the extra iteration is one token compare,
 * and it is what makes the helper's contract "the head under EVERY guard"
 * rather than "the head under the first one", which is the property the three
 * walks rely on.
 *
 * Left wrapped, the defs walk drops the clause, the unified walk opens no
 * function scope (so every call in a guarded body sources to the FILE node),
 * the calls walk stops recognising the head and emits it as an invocation of
 * the very function being defined, and the usages walk swallows every
 * identifier in the guard as part of the binding. Four walks read this same
 * argument, which is why the unwrap lives here rather than in any one of
 * them. */
TSNode cbm_elixir_def_head_unwrap_guard(TSNode first_arg) {
    for (;;) {
        TSNode next = elixir_unwrap_one_guard(first_arg);
        if (ts_node_eq(next, first_arg)) {
            return first_arg;
        }
        first_arg = next;
    }
}

/* True when `node` is the head a def declares, or any of the `when` guard
 * operators wrapping it. The calls walk needs the whole chain, not just its
 * ends: each member reaches that walk by its own route -- `def f(x) when g`
 * arrives as the inner `f(x)` call, `def f when g` has no inner call at all and
 * the operator itself falls through to extract_callee_name's first-identifier
 * last resort -- and a member it fails to recognise as a declaration is emitted
 * as an invocation of the function being defined. */
bool cbm_elixir_def_head_is(TSNode signature, TSNode node) {
    for (;;) {
        if (ts_node_eq(signature, node)) {
            return true;
        }
        TSNode next = elixir_unwrap_one_guard(signature);
        if (ts_node_eq(next, signature)) {
            return false;
        }
        signature = next;
    }
}

static const char *func_node_name(CBMArena *a, TSNode func_node, const char *source,
                                  CBMLanguage lang) {
    // Wolfram: set_delayed_top/set_top/set_delayed/set — LHS is apply(user_symbol("f"), ...)
    if (lang == CBM_LANG_WOLFRAM) {
        const char *nk = ts_node_type(func_node);
        if (strcmp(nk, "set_delayed_top") == 0 || strcmp(nk, "set_top") == 0 ||
            strcmp(nk, "set_delayed") == 0 || strcmp(nk, "set") == 0) {
            if (ts_node_named_child_count(func_node) > 0) {
                TSNode lhs = ts_node_named_child(func_node, 0);
                if (strcmp(ts_node_type(lhs), "apply") == 0 && ts_node_named_child_count(lhs) > 0) {
                    TSNode head = ts_node_named_child(lhs, 0);
                    if (strcmp(ts_node_type(head), "user_symbol") == 0) {
                        return cbm_node_text(a, head, source);
                    }
                }
            }
            return NULL;
        }
    }

    TSNode name_node = ts_node_child_by_field_name(func_node, TS_FIELD("name"));
    if (!ts_node_is_null(name_node)) {
        return cbm_node_text(a, name_node, source);
    }
    // C#: an overloaded operator has no name field, its token names it.
    if (lang == CBM_LANG_CSHARP && strcmp(ts_node_type(func_node), "operator_declaration") == 0) {
        TSNode op = ts_node_child_by_field_name(func_node, TS_FIELD("operator"));
        return ts_node_is_null(op) ? NULL : cbm_func_name_node_text(a, op, source, lang);
    }
    // Arrow functions: check parent variable_declarator
    if (strcmp(ts_node_type(func_node), "arrow_function") == 0) {
        TSNode parent = ts_node_parent(func_node);
        if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "variable_declarator") == 0) {
            TSNode vname = ts_node_child_by_field_name(parent, TS_FIELD("name"));
            if (!ts_node_is_null(vname)) {
                return cbm_node_text(a, vname, source);
            }
        }
    }
    // C/C++/CUDA/GLSL: function_definition carries its name in the declarator chain.
    if (strcmp(ts_node_type(func_node), "function_definition") == 0) {
        TSNode dn = cbm_resolve_c_declarator_name_node(func_node);
        if (!ts_node_is_null(dn)) {
            return cbm_func_name_node_text(a, dn, source, lang);
        }
    }
    return NULL;
}

const char *cbm_enclosing_func_qn(CBMArena *a, TSNode node, CBMLanguage lang, const char *source,
                                  const char *project, const char *rel_path, const char *module_qn,
                                  bool test_macro_names, const CBMTestSpanMap *pp_test_spans,
                                  CBMExtractCtx *scala_ctx) {
    TSNode func_node = cbm_find_enclosing_func(node, lang);
    if (ts_node_is_null(func_node)) {
        return module_qn;
    }
    /* The preprocessed view: a raw GoogleTest definition's body is that test. */
    if (pp_test_spans && strcmp(ts_node_type(func_node), "function_definition") == 0) {
        const char *raw_test = cbm_test_span_owner_qn(pp_test_spans, func_node);
        if (raw_test) {
            return raw_test;
        }
    }
    const char *name = func_node_name(a, func_node, source, lang);
    if (!name || !name[0]) {
        return module_qn;
    }
    /* GoogleTest TEST(Suite, Case): the def walk's TEST_Suite_Case (#1266). */
    const char *test_name = cbm_cpp_test_macro_name(a, test_macro_names, name, func_node, source);
    if (test_name) {
        name = test_name;
    }

    // Check if the function is inside a class — compute classQN.funcName.
    // For nested classes the class QN must carry the FULL nesting chain
    // (Outer.Inner, not just Inner) so it matches the class/method node QN the
    // def walk produces via compute_class_qn (extract_defs.c). Qualifying with
    // only the innermost class under-qualified the enclosing QN, so a call
    // inside a nested-class method sourced to the file node instead of its
    // method node and failed to join the LSP-resolved call by caller QN.
    const CBMLangSpec *spec = cbm_lang_spec(lang);
    if (spec && spec->class_node_types) {
        // Build the dotted class chain from the outermost enclosing class down
        // to the innermost. Walk parents collecting class names innermost-first,
        // then prepend each as we ascend so the result reads Outer.Inner.
        const char *class_chain = NULL;
        TSNode next = {0};
        for (TSNode cur = ts_node_parent(func_node); !ts_node_is_null(cur); cur = next) {
            next = ts_node_parent(cur);
            if (!cbm_kind_in_set(cur, spec->class_node_types) &&
                !cbm_is_namespace_scope_kind(lang, ts_node_type(cur))) {
                continue;
            }
            TSNode class_name = ts_node_child_by_field_name(cur, TS_FIELD("name"));
            if (ts_node_is_null(class_name)) {
                class_name = cbm_ocaml_module_binding_name(lang, cur);
            }
            if (ts_node_is_null(class_name)) {
                continue;
            }
            const char *cname = cbm_node_text(a, class_name, source);
            if (!cname || !cname[0]) {
                continue;
            }
            /* Scala: a companion object is Owner#object in the def walk, and
             * `next` is its scope. */
            if (scala_ctx) {
                cname = cbm_scala_object_qn(scala_ctx, cur, next, cname);
            }
            class_chain = class_chain ? cbm_arena_sprintf(a, "%s.%s", cname, class_chain) : cname;
        }
        if (class_chain) {
            const char *class_qn = cbm_fqn_compute(a, project, rel_path, class_chain);
            return cbm_arena_sprintf(a, "%s.%s", class_qn, name);
        }
    }

    return cbm_fqn_compute(a, project, rel_path, name);
}

// --- Cached enclosing function QN ---

const char *cbm_enclosing_func_qn_cached(CBMExtractCtx *ctx, TSNode node) {
    if (ctx->test_definition_match_count > 0) {
        const char **function_kinds = func_kinds_for_lang(ctx->language);
        for (TSNode current = node; !ts_node_is_null(current); current = ts_node_parent(current)) {
            const char *configured_qn = cbm_test_definition_qn(ctx, current);
            if (configured_qn)
                return configured_qn;
            /* A nested native function owns its own body; do not inherit a
             * surrounding configured macro's QN through that boundary. */
            if (cbm_kind_in_set(current, function_kinds))
                break;
        }
    }
    uint32_t pos = ts_node_start_byte(node);

    // Check cache: find a function range that contains this position.
    // Linear scan is fine for EFC_SIZE=CBM_SZ_64 (all entries fit in ~1 cache line).
    for (int i = 0; i < ctx->ef_cache.count; i++) {
        EFCEntry *e = &ctx->ef_cache.entries[i];
        if (pos >= e->start_byte && pos < e->end_byte) {
            return e->qn;
        }
    }

    // Cache miss: compute via parent walk
    const char *qn = cbm_enclosing_func_qn(
        ctx->arena, node, ctx->language, ctx->source, ctx->project, ctx->rel_path, ctx->module_qn,
        cbm_cpp_test_macro_names_on(ctx->language, ctx->test_declarations), ctx->pp_test_spans,
        ctx);

    // Cache the result: find the enclosing function's byte range
    TSNode func_node = cbm_find_enclosing_func(node, ctx->language);
    if (!ts_node_is_null(func_node) && ctx->ef_cache.count < EFC_SIZE) {
        EFCEntry *e = &ctx->ef_cache.entries[ctx->ef_cache.count++];
        e->start_byte = ts_node_start_byte(func_node);
        e->end_byte = ts_node_end_byte(func_node);
        e->qn = qn;
    }

    return qn;
}

// --- Module-level detection ---

// Module-level parent kind tables
static const char *module_parents_go[] = {"source_file", NULL};
static const char *module_parents_rust[] = {"source_file", "mod_item", NULL};
static const char *module_parents_java[] = {"program", "class_body", NULL};
static const char *module_parents_kotlin[] = {"source_file", "class_body", NULL};
static const char *module_parents_scala[] = {"compilation_unit", "template_body", NULL};
static const char *module_parents_csharp[] = {"compilation_unit", "class_declaration",
                                              "namespace_declaration", NULL};
static const char *module_parents_php[] = {"program", NULL};
static const char *module_parents_ruby[] = {"program", "class", "module", NULL};
static const char *module_parents_c[] = {"translation_unit", NULL};
static const char *module_parents_zig[] = {"source_file", NULL};
static const char *module_parents_bash[] = {"program", NULL};
static const char *module_parents_erlang[] = {"source", "source_file", NULL};
static const char *module_parents_haskell[] = {"declarations", NULL};
static const char *module_parents_ocaml[] = {"compilation_unit", NULL};
static const char *module_parents_elixir[] = {"source", NULL};
static const char *module_parents_html[] = {"document", NULL};
static const char *module_parents_css[] = {"stylesheet", NULL};
static const char *module_parents_sql[] = {"source_file", "program", "statement", NULL};
static const char *module_parents_toml[] = {"document", "table", "table_array_element", NULL};
static const char *module_parents_config[] = {
    "document", "table", "table_array_element", "section", "object", "element", "array", NULL};
static const char *module_parents_hcl[] = {"config_file", NULL};
static const char *module_parents_makefile[] = {"makefile", NULL};
static const char *module_parents_commonlisp[] = {"source", NULL};
static const char *module_parents_matlab[] = {"source_file", NULL};
static const char *module_parents_form[] = {"source_file", NULL};
static const char *module_parents_magma[] = {"source_file", NULL};
/* tree-sitter-properties roots at `file`. */
static const char *module_parents_properties[] = {"file", "source_file", NULL};

// Check if parent node kind matches direct-or-grandparent for scripting languages.
// Returns true if pk matches root_kind, or pk matches wrapper_kind and grandparent is root_kind.
static bool check_script_module_level(TSNode parent, const char *pk, const char *root_kind,
                                      const char *wrapper_kind) {
    if (strcmp(pk, root_kind) == 0) {
        return true;
    }
    if (wrapper_kind && strcmp(pk, wrapper_kind) == 0) {
        TSNode gp = ts_node_parent(parent);
        return !ts_node_is_null(gp) && strcmp(ts_node_type(gp), root_kind) == 0;
    }
    return false;
}

// Get the module-level parent type list for table-driven languages.
static const char **get_module_parents(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_GO:
        return module_parents_go;
    case CBM_LANG_RUST:
        return module_parents_rust;
    case CBM_LANG_JAVA:
        return module_parents_java;
    case CBM_LANG_KOTLIN:
        return module_parents_kotlin;
    case CBM_LANG_SCALA:
        return module_parents_scala;
    case CBM_LANG_CSHARP:
        return module_parents_csharp;
    case CBM_LANG_PHP:
        return module_parents_php;
    case CBM_LANG_RUBY:
        return module_parents_ruby;
    case CBM_LANG_C:
    case CBM_LANG_CPP:
    case CBM_LANG_OBJC:
        return module_parents_c;
    case CBM_LANG_ZIG:
        return module_parents_zig;
    case CBM_LANG_BASH:
        return module_parents_bash;
    case CBM_LANG_ERLANG:
        return module_parents_erlang;
    case CBM_LANG_HASKELL:
        return module_parents_haskell;
    case CBM_LANG_OCAML:
        return module_parents_ocaml;
    case CBM_LANG_ELIXIR:
        return module_parents_elixir;
    case CBM_LANG_HTML:
        return module_parents_html;
    case CBM_LANG_CSS:
    case CBM_LANG_SCSS:
        return module_parents_css;
    case CBM_LANG_SQL:
        return module_parents_sql;
    case CBM_LANG_TOML:
        return module_parents_toml;
    case CBM_LANG_HCL:
        return module_parents_hcl;
    case CBM_LANG_JSON:
    case CBM_LANG_INI:
    case CBM_LANG_XML:
    case CBM_LANG_MARKDOWN:
        return module_parents_config;
    case CBM_LANG_SWIFT:
        return module_parents_zig;
    case CBM_LANG_DART:
        return module_parents_php;
    case CBM_LANG_PERL:
    case CBM_LANG_GROOVY:
    case CBM_LANG_DOCKERFILE: // top-level instructions are children of source_file
        return module_parents_zig;
    case CBM_LANG_R:
        return module_parents_php;
    case CBM_LANG_MAKEFILE:
        return module_parents_makefile;
    case CBM_LANG_COMMONLISP:
        return module_parents_commonlisp;
    case CBM_LANG_MATLAB:
        return module_parents_matlab;
    case CBM_LANG_LEAN:
        return module_parents_zig;
    case CBM_LANG_FORM:
        return module_parents_form;
    case CBM_LANG_MAGMA:
        return module_parents_magma;
    case CBM_LANG_PROPERTIES:
        return module_parents_properties;
    case CBM_LANG_GOMOD: // require_directive lives at source_file top level
        return module_parents_zig;
    case CBM_LANG_VB6: // module-level Dim/Const/Type/Enum are children of source_file
        return module_parents_zig;
    default:
        return NULL;
    }
}

/* Variant that takes the node's parent DIRECTLY. The callers in
 * extract_defs.c iterate a known parent's children, so they already
 * have the parent — passing it here avoids ts_node_parent(node), which
 * is O(n) per call (tree-sitter nodes carry no parent pointer; the
 * parent is found by rescanning from the root). On a pathologically
 * large file (e.g. a 583k-line generated/fixture file with tens of
 * thousands of top-level statements) the old per-child ts_node_parent
 * made extraction O(n²) and effectively hung. */
bool cbm_is_module_level_p(TSNode parent, CBMLanguage lang) {
    if (ts_node_is_null(parent)) {
        return false;
    }
    const char *pk = ts_node_type(parent);

    // Languages with wrapper-pattern (expression_statement/export_statement/assignment_statement)
    if (lang == CBM_LANG_PYTHON) {
        return check_script_module_level(parent, pk, "module", "expression_statement");
    }
    if (lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX ||
        lang == CBM_LANG_ARKTS) {
        return check_script_module_level(parent, pk, "program", "export_statement");
    }
    if (lang == CBM_LANG_LUA) {
        return check_script_module_level(parent, pk, "chunk", "assignment_statement");
    }
    if (lang == CBM_LANG_YAML) {
        return strcmp(pk, "document") == 0 || strcmp(pk, "stream") == 0 ||
               strcmp(pk, "block_mapping") == 0;
    }

    // Table lookup for the rest
    const char **parents = get_module_parents(lang);
    if (parents) {
        for (const char **p = parents; *p; p++) {
            if (strcmp(pk, *p) == 0) {
                return true;
            }
        }
    }
    return false;
}

/* Back-compat wrapper: computes the parent via ts_node_parent (O(n)).
 * Prefer cbm_is_module_level_p at call sites that already know the
 * parent (the common case — iterating a parent's children). */
bool cbm_is_module_level(TSNode node, CBMLanguage lang) {
    return cbm_is_module_level_p(ts_node_parent(node), lang);
}

// --- FQN computation ---
// Mirrors Go's fqn.Compute(): project + path_parts_dotted + name

// Internal helper: find extension start in basename (returns length without ext)
/* A container build file named for its variant ("Dockerfile.debug") keeps
 * the suffix (no language extension; dropping it gives the variant the QN of
 * the plain Dockerfile beside it). Mirrors strip_file_extension in
 * src/pipeline/fqn.c -- both must agree. */
static bool build_file_variant(const char *s, size_t len) {
    size_t b = len;
    while (b > 0 && s[b - SKIP_ONE] != '/') {
        b--;
    }
    static const char *const BASES[] = {"Dockerfile.", "Containerfile."};
    for (size_t i = 0; i < sizeof(BASES) / sizeof(BASES[0]); i++) {
        size_t bl = strlen(BASES[i]);
        if (len - b > bl && strncmp(s + b, BASES[i], bl) == 0) {
            return true;
        }
    }
    return false;
}

static size_t strip_ext_len(const char *s, size_t len) {
    if (build_file_variant(s, len)) {
        return len;
    }
    for (size_t i = len; i > 0; i--) {
        if (s[i - SKIP_ONE] == '.') {
            /* A dot at the very start of a filename segment (index 0, or right
             * after a '/') is a DOTFILE marker (".env", ".gitignore"), NOT an
             * extension separator. Stripping there leaves an empty stem whose
             * module QN collides with the parent directory/project root. Keep
             * the whole name as the stem; the leading dot is dropped later in
             * append_path_segments. */
            if (i - SKIP_ONE == 0 || s[i - SKIP_ONE - SKIP_ONE] == '/') {
                return len;
            }
            return i - SKIP_ONE;
        }
        if (s[i - SKIP_ONE] == '/') {
            break;
        }
    }
    return len;
}

size_t cbm_fqn_path_stem(const char *rel_path, const char **stem) {
    *stem = rel_path ? rel_path : "";
    if (!rel_path) {
        return 0;
    }
    size_t plen = strip_ext_len(rel_path, strlen(rel_path));
    size_t start = plen;
    while (start > 0 && rel_path[start - SKIP_ONE] != '/') {
        start--;
    }
    *stem = rel_path + start;
    return plen - start;
}

bool cbm_fqn_stem_left_out(const char *stem, size_t len) {
    return stem && ((len == INIT_FILE_LEN && memcmp(stem, "__init__", INIT_FILE_LEN) == 0) ||
                    (len == INDEX_FILE_LEN && memcmp(stem, "index", INDEX_FILE_LEN) == 0));
}

// Check if a path part should be skipped (Python __init__, JS/TS index).
static bool should_skip_fqn_part(const char *part, size_t part_len, bool is_last, bool has_name) {
    return is_last && has_name && cbm_fqn_stem_left_out(part, part_len);
}

// Append dotted path segments from rel_path (extension-stripped) to output buffer.
static char *append_path_segments(char *out, const char *rel_path, size_t plen, bool has_name) {
    const char *start = rel_path;
    const char *end_ptr = rel_path + plen;
    while (start < end_ptr) {
        const char *slash = (const char *)memchr(start, '/', end_ptr - start);
        const char *part_end = slash ? slash : end_ptr;
        size_t part_len = (size_t)(part_end - start);

        if (part_len > 0) {
            bool is_last = (part_end == end_ptr);
            if (!should_skip_fqn_part(start, part_len, is_last, has_name)) {
                /* Drop a leading '.' from a dotfile / hidden-dir segment
                 * (".env" -> "env", ".github" -> "github"). Otherwise the QN
                 * separator '.' plus the segment's own leading '.' produce a
                 * malformed "proj..env" double-dot, and a root dotfile's empty
                 * stem collides with the project QN. */
                const char *seg = start;
                size_t seg_len = part_len;
                if (seg[0] == '.') {
                    seg++;
                    seg_len--;
                }
                if (seg_len > 0) {
                    *out++ = '.';
                    memcpy(out, seg, seg_len);
                    out += seg_len;
                }
            }
        }
        start = part_end + SKIP_ONE;
    }
    return out;
}

char *cbm_fqn_compute(CBMArena *a, const char *project, const char *rel_path, const char *name) {
    if (!project)
        project = "";
    if (!rel_path)
        rel_path = "";
    size_t proj_len = strlen(project);
    size_t path_len = strlen(rel_path);
    size_t name_len = name ? strlen(name) : 0;

    size_t max_len = proj_len + SKIP_ONE + path_len + SKIP_ONE + name_len + SKIP_ONE;
    char *buf = (char *)cbm_arena_alloc(a, max_len);
    if (!buf) {
        return NULL;
    }

    char *out = buf;
    memcpy(out, project, proj_len);
    out += proj_len;

    size_t plen = strip_ext_len(rel_path, path_len);
    out = append_path_segments(out, rel_path, plen, name && name_len > 0);

    if (name && name_len > 0) {
        *out++ = '.';
        memcpy(out, name, name_len);
        out += name_len;
    }
    *out = '\0';
    return buf;
}

char *cbm_fqn_symbol_scope(CBMArena *a, const char *project, const char *rel_path) {
    if (!project) {
        project = "";
    }
    if (!rel_path) {
        rel_path = "";
    }
    size_t proj_len = strlen(project);
    size_t path_len = strlen(rel_path);
    char *buf = (char *)cbm_arena_alloc(a, proj_len + SKIP_ONE + path_len + SKIP_ONE);
    if (!buf) {
        return NULL;
    }
    memcpy(buf, project, proj_len);
    char *out =
        append_path_segments(buf + proj_len, rel_path, strip_ext_len(rel_path, path_len), true);
    *out = '\0';
    return buf;
}

size_t cbm_fqn_symbol_scope_len(const char *module_qn) {
    if (!module_qn)
        return 0;
    size_t len = strlen(module_qn);
    static const char suffix[] = ".__init__";
    size_t suffix_len = sizeof(suffix) - 1;
    if (len > suffix_len && memcmp(module_qn + len - suffix_len, suffix, suffix_len) == 0)
        return len - suffix_len;
    return len;
}

char *cbm_fqn_module(CBMArena *a, const char *project, const char *rel_path) {
    return cbm_fqn_compute(a, project, rel_path, NULL);
}

// True when a language derives its module from the CONTAINING DIRECTORY (Java
// package, Go package) rather than baking the filename stem into the module QN.
// For these languages a sibling file in the same dir shares the module, and the
// type/method name is appended once — so a class `Outer` in `Outer.java` is
// `proj.Outer`, not `proj.Outer.Outer`, and a method in `myapp/db/conn.go`
// belongs to module `proj.myapp.db`, not `proj.myapp.db.conn`.
static bool cbm_lang_module_is_dir(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_GO;
}

size_t cbm_fqn_module_symbol_scope_len(const char *module_qn, CBMLanguage lang) {
    if (!module_qn) {
        return 0;
    }
    size_t len = strlen(module_qn);
    const char *dot = strrchr(module_qn, '.');
    if (cbm_lang_module_is_dir(lang) || !dot || dot == module_qn) {
        return len;
    }
    const char *stem = dot + SKIP_ONE;
    size_t stem_len = len - (size_t)(stem - module_qn);
    if (!cbm_fqn_stem_left_out(stem, stem_len)) {
        return len;
    }
    /* `__init__` marks a Python package only: other languages keep the whole
     * module QN there (registry_python_package_scope_is_explicit). */
    bool init = stem_len == INIT_FILE_LEN;
    return init && lang != CBM_LANG_PYTHON ? len : (size_t)(dot - module_qn);
}

char *cbm_fqn_module_source_lang(CBMArena *a, const char *project, const char *rel_path,
                                 CBMLanguage lang) {
    if (!cbm_lang_module_is_dir(lang)) {
        // All other languages keep the legacy filename-stem module QN.
        return cbm_fqn_module(a, project, rel_path);
    }
    if (!rel_path) {
        rel_path = "";
    }
    // Module is the CONTAINING DIRECTORY: strip the basename (last '/' segment).
    const char *last_slash = strrchr(rel_path, '/');
    if (!last_slash) {
        // Root file: dir is empty → module is just the project.
        return cbm_fqn_folder(a, project, "");
    }
    size_t dir_len = (size_t)(last_slash - rel_path);
    char *dir = (char *)cbm_arena_alloc(a, dir_len + SKIP_ONE);
    if (!dir) {
        return NULL;
    }
    memcpy(dir, rel_path, dir_len);
    dir[dir_len] = '\0';
    return cbm_fqn_folder(a, project, dir);
}

char *cbm_fqn_compute_source_lang(CBMArena *a, const char *project, const char *rel_path,
                                  const char *name, CBMLanguage lang) {
    if (!cbm_lang_module_is_dir(lang)) {
        // All other languages keep the legacy filename-stem symbol QN.
        return cbm_fqn_compute(a, project, rel_path, name);
    }
    char *module = cbm_fqn_module_source_lang(a, project, rel_path, lang);
    if (!module) {
        return NULL;
    }
    if (!name || !name[0]) {
        return module;
    }
    return cbm_arena_sprintf(a, "%s.%s", module, name);
}

/* Operating systems and CPU architectures only: a token names a platform, so a
 * path segment or stem suffix made of one marks a platform alternative. Vague
 * words (generic, default, common, stub) are deliberately absent. */
static const char *const platform_tokens[] = {
    "win",       "win32",       "win64",   "windows", "wince",  "nt",        "posix",   "unix",
    "linux",     "darwin",      "mac",     "macos",   "macosx", "osx",       "apple",   "ios",
    "android",   "bsd",         "freebsd", "openbsd", "netbsd", "dragonfly", "solaris", "sunos",
    "aix",       "hpux",        "haiku",   "fuchsia", "cygwin", "mingw",     "msvc",    "wasm",
    "wasi",      "emscripten",  "x86",     "x86_64",  "x64",    "amd64",     "i386",    "i686",
    "ia32",      "arm",         "arm64",   "aarch64", "armv7",  "riscv",     "riscv64", "mips",
    "mips64",    "ppc",         "ppc64",   "powerpc", "s390",   "s390x",     "sparc",   "sparc64",
    "loongarch", "loongarch64", NULL};

static bool platform_token_eq(const char *s, size_t len) {
    for (int i = 0; platform_tokens[i]; i++) {
        const char *t = platform_tokens[i];
        size_t tl = strlen(t);
        if (tl != len) {
            continue;
        }
        size_t k = 0;
        while (k < len && tolower((unsigned char)s[k]) == t[k]) {
            k++;
        }
        if (k == len) {
            return true;
        }
    }
    return false;
}

/* Length of `stem` without a trailing `_<token>` / `-<token>` / `.<token>`
 * platform suffix (the longest one), or `len` when it has none. */
static size_t platform_stem_len(const char *stem, size_t len) {
    size_t best = len;
    for (size_t sep = 1; sep < len; sep++) {
        char c = stem[sep - 1];
        if ((c == '_' || c == '-' || c == '.') && platform_token_eq(stem + sep, len - sep)) {
            if (sep - 1 < best) {
                best = sep - 1;
            }
        }
    }
    return best;
}

static bool c_family_variant_lang(CBMLanguage lang) {
    return lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA ||
           lang == CBM_LANG_OBJC;
}

static bool func_is_static(TSNode func_node) {
    uint32_t n = ts_node_child_count(func_node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode child = ts_node_child(func_node, i);
        if (strcmp(ts_node_type(child), "storage_class_specifier") == 0 &&
            ts_node_child_count(child) > 0 &&
            strcmp(ts_node_type(ts_node_child(child, 0)), "static") == 0) {
            return true;
        }
    }
    return false;
}

const char *cbm_platform_neutral_qn(CBMArena *a, CBMLanguage lang, const char *project,
                                    const char *rel_path, const char *name, const char *qn,
                                    TSNode func_node) {
    if (!c_family_variant_lang(lang) || !rel_path || !name || !name[0] || !qn ||
        ts_node_is_null(func_node) || func_is_static(func_node)) {
        return NULL;
    }
    char *plain = cbm_fqn_compute(a, project, rel_path, name);
    if (!plain || strcmp(plain, qn) != 0) {
        return NULL; /* namespaced or otherwise scoped: not a file-scope function */
    }
    /* Rebuild the path without platform tokens: a directory segment that is
     * one is dropped; a filename stem loses its platform suffix, and a stem
     * that IS a token leaves the function at its directory. */
    size_t len = strlen(rel_path);
    char *neutral = (char *)cbm_arena_alloc(a, len + SKIP_ONE);
    if (!neutral) {
        return NULL;
    }
    size_t out = 0;
    bool changed = false;
    bool dir_level = false;
    const char *seg = rel_path;
    while (*seg) {
        const char *slash = strchr(seg, '/');
        size_t seg_len = slash ? (size_t)(slash - seg) : strlen(seg);
        if (slash) {
            if (platform_token_eq(seg, seg_len)) {
                changed = true;
            } else {
                memcpy(neutral + out, seg, seg_len);
                out += seg_len;
                neutral[out++] = '/';
            }
            seg = slash + SKIP_ONE;
            continue;
        }
        const char *dot = NULL;
        for (const char *p = seg + seg_len; p > seg; p--) {
            if (p[-1] == '.') {
                dot = p - 1;
                break;
            }
        }
        size_t stem_len = dot && dot > seg ? (size_t)(dot - seg) : seg_len;
        size_t keep = platform_token_eq(seg, stem_len) ? 0 : platform_stem_len(seg, stem_len);
        if (keep != stem_len) {
            changed = true;
        }
        if (keep == 0) {
            dir_level = true; /* the function lives at the directory */
            if (out > 0 && neutral[out - SKIP_ONE] == '/') {
                out--;
            }
        } else {
            memcpy(neutral + out, seg, keep);
            out += keep;
            memcpy(neutral + out, seg + stem_len, seg_len - stem_len);
            out += seg_len - stem_len;
        }
        break;
    }
    neutral[out] = '\0';
    if (!changed) {
        return NULL;
    }
    if (dir_level) {
        /* No file stem left: the folder form keeps every directory segment
         * (cbm_fqn_compute would strip a dotted segment as an extension). */
        char *folder = cbm_fqn_folder(a, project ? project : "", neutral);
        return folder ? cbm_arena_sprintf(a, "%s.%s", folder, name) : NULL;
    }
    return cbm_fqn_compute(a, project, neutral, name);
}

char *cbm_fqn_folder(CBMArena *a, const char *project, const char *rel_dir) {
    // project.dir1.dir2
    size_t proj_len = strlen(project);
    size_t dir_len = strlen(rel_dir);
    size_t max_len = proj_len + SKIP_ONE + dir_len + SKIP_ONE;
    char *buf = (char *)cbm_arena_alloc(a, max_len);
    if (!buf) {
        return NULL;
    }

    char *out = buf;
    memcpy(out, project, proj_len);
    out += proj_len;

    if (dir_len > 0 && !(dir_len == SKIP_ONE && rel_dir[0] == '.')) {
        const char *start = rel_dir;
        const char *end_ptr = rel_dir + dir_len;
        while (start < end_ptr) {
            const char *slash = (const char *)memchr(start, '/', end_ptr - start);
            const char *part_end = slash ? slash : end_ptr;
            size_t part_len = (size_t)(part_end - start);
            if (part_len > 0) {
                *out++ = '.';
                memcpy(out, start, part_len);
                out += part_len;
            }
            start = part_end + SKIP_ONE;
        }
    }
    *out = '\0';
    return buf;
}

/* ── String literal classifier ──────────────────────────────────── */

// Check if a slash-prefixed string looks like a filesystem path.
static bool is_filesystem_path(const char *s, int len) {
    if (len <= MIN_SYS_PATH_LEN) {
        return false;
    }
    return strncmp(s, "/usr/", SLEN("/usr/")) == 0 || strncmp(s, "/bin/", SLEN("/bin/")) == 0 ||
           strncmp(s, "/etc/", SLEN("/etc/")) == 0 || strncmp(s, "/var/", SLEN("/var/")) == 0 ||
           strncmp(s, "/tmp/", SLEN("/tmp/")) == 0 || strncmp(s, "/opt/", SLEN("/opt/")) == 0 ||
           strncmp(s, "/home/", SLEN("/home/")) == 0 || strncmp(s, "/dev/", SLEN("/dev/")) == 0 ||
           strncmp(s, "/sys/", SLEN("/sys/")) == 0 || strncmp(s, "/proc/", SLEN("/proc/")) == 0;
}

// Check if a slash-prefixed string looks like a REST API path.
static bool is_rest_path(const char *s, int len) {
    if (is_filesystem_path(s, len)) {
        return false;
    }
    if (len > SKIP_ONE && s[len - SKIP_ONE] == '/') {
        return false; /* regex pattern */
    }
    if (s[SKIP_ONE] == '^') {
        return false; /* regex */
    }
    if (len == SKIP_ONE || (len == PAIR_LEN && s[SKIP_ONE] == '/')) {
        return false; /* bare / or // */
    }
    if (s[SKIP_ONE] == '.') {
        return false; /* relative path */
    }
    for (int i = SKIP_ONE; i < len && i < MAX_ROUTE_SCAN; i++) {
        char c = s[i];
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
            return true;
        }
    }
    return false;
}

static bool is_url_like(const char *s, int len) {
    if (len < MIN_ROUTE_LEN) {
        return false;
    }
    if (strstr(s, "://")) {
        return true;
    }
    if (s[0] == '/') {
        return is_rest_path(s, len);
    }
    return false;
}

static bool has_config_extension(const char *s, int len) {
    static const char *exts[] = {".toml", ".yaml", ".yml",  ".json",       ".ini",
                                 ".env",  ".cfg",  ".conf", ".properties", NULL};
    for (int i = 0; exts[i]; i++) {
        int elen = (int)strlen(exts[i]);
        if (len > elen && strcmp(s + len - elen, exts[i]) == 0) {
            return true;
        }
    }
    return false;
}

static bool is_env_var_pattern(const char *s, int len) {
    if (len < MIN_ROUTE_LEN || len > MAX_HEX_NAME_LEN) {
        return false;
    }
    bool has_upper = false;
    bool has_underscore = false;
    for (int i = 0; i < len; i++) {
        char c = s[i];
        if (c >= 'A' && c <= 'Z') {
            has_upper = true;
        } else if (c == '_') {
            has_underscore = true;
        } else if (c >= '0' && c <= '9') {
            /* digits ok */
        } else {
            return false;
        }
    }
    return has_upper && has_underscore;
}

/* ── Service addresses in environment values ──────────────────────── */

static bool env_addr_key(const char *key) {
    static const char *const SUFFIXES[] = {"_ADDR", "_ADDRESS",  "_HOST",
                                           "_URL",  "_ENDPOINT", "_URI"};
    size_t kl = strlen(key);
    for (size_t i = 0; i < sizeof(SUFFIXES) / sizeof(SUFFIXES[0]); i++) {
        size_t sl = strlen(SUFFIXES[i]);
        if (kl >= sl && strcmp(key + kl - sl, SUFFIXES[i]) == 0) {
            return true;
        }
    }
    return false;
}

static bool env_label_char(char c) {
    return islower((unsigned char)c) || isdigit((unsigned char)c) || c == '-';
}

/* A bare DNS name: `[a-z0-9][a-z0-9-]*(\.[a-z0-9-]+)*`, not only digits. */
static bool env_bare_name(const char *v) {
    bool digits_only = true;
    if (!env_label_char(v[0]) || v[0] == '-') {
        return false;
    }
    for (const char *p = v; *p; p++) {
        if (*p == '.' ? (p[SKIP_ONE] == '\0' || p[SKIP_ONE] == '.') : !env_label_char(*p)) {
            return false;
        }
        digits_only = digits_only && (isdigit((unsigned char)*p) || *p == '.');
    }
    return !digits_only;
}

static bool env_copy(char *out, size_t sz, const char *s, size_t n) {
    if (n == 0 || n >= sz) {
        return false;
    }
    memcpy(out, s, n);
    out[n] = '\0';
    return true;
}

/* The host of a URL value (after any user@, before :port). */
static bool env_url_host(const char *v, char *host, size_t sz) {
    const char *q = v;
    if (!islower((unsigned char)*q)) {
        return false;
    }
    while (islower((unsigned char)*q) || isdigit((unsigned char)*q) || *q == '+' || *q == '.' ||
           *q == '-') {
        q++;
    }
    if (strncmp(q, "://", strlen("://")) != 0) {
        return false;
    }
    const char *h = q + strlen("://");
    size_t hl = strcspn(h, "/ \t\r\n\"'");
    for (size_t i = hl; i > 0; i--) {
        if (h[i - SKIP_ONE] == '@') {
            hl -= i;
            h += i;
            break;
        }
    }
    size_t colon = strcspn(h, ":");
    return env_copy(host, sz, h, colon < hl ? colon : hl);
}

/* `host:port` with a 2-5 digit port. */
static bool env_hostport(const char *v, char *host, size_t sz) {
    enum { PORT_MIN = 2, PORT_MAX = 5 };
    const char *c = strrchr(v, ':');
    size_t pl = c ? strlen(c + SKIP_ONE) : 0;
    if (!c || c == v || !isalnum((unsigned char)v[0]) || pl < PORT_MIN || pl > PORT_MAX ||
        strspn(c + SKIP_ONE, "0123456789") != pl) {
        return false;
    }
    for (const char *p = v; p < c; p++) {
        if (!isalnum((unsigned char)*p) && *p != '.' && *p != '-') {
            return false;
        }
    }
    return env_copy(host, sz, v, (size_t)(c - v));
}

/* A `<svc>.<ns>.svc` name anywhere in the value. */
static bool env_svc_dns(const char *v, char *host, size_t sz) {
    for (const char *m = strstr(v, ".svc"); m; m = strstr(m + SKIP_ONE, ".svc")) {
        char after = m[strlen(".svc")];
        if (isalnum((unsigned char)after) || after == '_') {
            continue;
        }
        const char *ns = m;
        while (ns > v && env_label_char(ns[-SKIP_ONE])) {
            ns--;
        }
        if (ns == m || ns == v || ns[-SKIP_ONE] != '.' || ns[0] == '-') {
            continue;
        }
        const char *name = ns - SKIP_ONE;
        while (name > v && env_label_char(name[-SKIP_ONE])) {
            name--;
        }
        bool word_start =
            name == v || !(isalnum((unsigned char)name[-SKIP_ONE]) || name[-SKIP_ONE] == '_');
        if (name == ns - SKIP_ONE || name[0] == '-' || !word_start) {
            continue;
        }
        return env_copy(host, sz, name, (size_t)(m + strlen(".svc") - name));
    }
    return false;
}

int cbm_env_address(const char *key, const char *value, char *svc, size_t svc_sz, char *ns,
                    size_t ns_sz) {
    char host[CBM_SZ_256];
    if (!key || !value || !svc || !ns || svc_sz == 0 || ns_sz == 0) {
        return 0;
    }
    bool found = env_addr_key(key) && env_bare_name(value) &&
                 env_copy(host, sizeof(host), value, strlen(value));
    if (!found && (strstr(value, "{{") || strchr(value, '$'))) {
        return 0;
    }
    found = found || env_url_host(value, host, sizeof(host)) ||
            env_hostport(value, host, sizeof(host)) || env_svc_dns(value, host, sizeof(host));
    if (!found) {
        return 0;
    }
    int labels = 0;
    const char *third = NULL;
    for (const char *p = host; p;) {
        const char *dot = strchr(p, '.');
        size_t len = dot ? (size_t)(dot - p) : strlen(p);
        if (labels == 0 && !env_copy(svc, svc_sz, p, len)) {
            return 0;
        }
        if (labels == SKIP_ONE && !env_copy(ns, ns_sz, p, len)) {
            return 0;
        }
        if (labels == PAIR_LEN) {
            third = p;
        }
        labels++;
        p = dot ? dot + SKIP_ONE : NULL;
    }
    if (labels == SKIP_ONE) {
        ns[0] = '\0';
    }
    for (const char *p = svc; *p; p++) {
        if (!env_label_char(*p)) {
            return 0;
        }
    }
    if (strcmp(svc, "localhost") == 0 || strspn(svc, "0123456789") == strlen(svc)) {
        return 0;
    }
    bool svc_form =
        labels <= PAIR_LEN || (third && strncmp(third, "svc", strlen("svc")) == 0 &&
                               (third[strlen("svc")] == '\0' || third[strlen("svc")] == '.'));
    return svc_form ? labels : 0;
}

int cbm_classify_string(const char *str, int len) {
    if (!str || len < PAIR_LEN) {
        return NOT_FOUND;
    }

    if (is_url_like(str, len)) {
        return CBM_STRREF_URL;
    }
    if (has_config_extension(str, len)) {
        return CBM_STRREF_CONFIG;
    }
    if (is_env_var_pattern(str, len)) {
        return CBM_STRREF_CONFIG;
    }

    return NOT_FOUND;
}

/* 1-based source-order ordinal of a top-level Go `init` function_declaration
 * among the file's `init`s. Unlike a line number, the ordinal is stable under
 * edits above the function — QNs are node identity, and a line-based suffix
 * would churn nodes on every unrelated insertion (the #495 cfg suffix and the
 * GoogleTest derivation are both edit-stable for the same reason).
 * One cursor pass over the top-level declarations: ts_node_named_child(root, i)
 * is O(i), so an indexed loop is O(n^2) per init on a wide file, and generated
 * Go (.pb.go, tables) carries thousands of top-level declarations next to its
 * init(). */
static int go_init_ordinal(TSNode fn_node, const char *source) {
    TSNode root = fn_node;
    for (TSNode p = ts_node_parent(root); !ts_node_is_null(p); p = ts_node_parent(p)) {
        root = p;
    }
    int ordinal = 0;
    TSTreeCursor cur = ts_tree_cursor_new(root);
    if (ts_tree_cursor_goto_first_child(&cur)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cur);
            if (strcmp(ts_node_type(child), "function_declaration") != 0) {
                continue;
            }
            TSNode name = ts_node_child_by_field_name(child, TS_FIELD("name"));
            if (ts_node_is_null(name)) {
                continue;
            }
            uint32_t start = ts_node_start_byte(name);
            if (ts_node_end_byte(name) - start != 4 || memcmp(source + start, "init", 4) != 0) {
                continue;
            }
            ordinal++;
            if (ts_node_eq(child, fn_node)) {
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cur));
    }
    ts_tree_cursor_delete(&cur);
    return ordinal;
}

/* Qualified name of a Go `init` function (#1910). Go allows any number of
 * init() per package — even several in one file — so the flat `pkg.init`
 * collides and the graph upsert keeps one node. The QN folds in the file
 * basename and the init's per-file ordinal: `pkg.init#file.go:N`. Every side
 * that names an init calls this one function — the definition extractor, the
 * call-scope side (compute_func_qn) and the Go LSP's enclosing-function QN —
 * so the three cannot drift. A NULL base QN or path keeps base_qn as is. */
const char *cbm_go_init_qn(CBMArena *a, const char *base_qn, const char *rel_path, TSNode fn_node,
                           const char *source) {
    if (!base_qn || !rel_path) {
        return base_qn;
    }
    const char *base = strrchr(rel_path, '/');
    base = base ? base + 1 : rel_path;
    const char *qn =
        cbm_arena_sprintf(a, "%s#%s:%d", base_qn, base, go_init_ordinal(fn_node, source));
    return qn ? qn : base_qn;
}

/* Flatten a JS/TS `template_string` node into plain text (issue #1006).
 * String fragments are kept verbatim; each ${...} substitution becomes the
 * "{}" placeholder so client URLs built from template literals share the
 * canonical parameter shape of server-side route paths
 * (`/things/${id}/x` -> "/things/{}/x"). Returns NULL when the node yields
 * no text or exceeds the route-sized buffer. */
const char *cbm_template_string_text(CBMArena *a, TSNode node, const char *source) {
    enum { TPL_BUF = 512 };
    char buf[TPL_BUF];
    size_t pos = 0;
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(node, i);
        const char *k = ts_node_type(c);
        if (strcmp(k, "string_fragment") == 0) {
            char *frag = cbm_node_text(a, c, source);
            if (!frag) {
                continue;
            }
            size_t fl = strlen(frag);
            if (pos + fl >= TPL_BUF) {
                return NULL;
            }
            memcpy(buf + pos, frag, fl);
            pos += fl;
        } else if (strcmp(k, "template_substitution") == 0) {
            if (pos + PAIR_LEN >= TPL_BUF) {
                return NULL;
            }
            buf[pos++] = '{';
            buf[pos++] = '}';
        }
    }
    if (pos == 0) {
        return NULL;
    }
    return cbm_arena_strndup(a, buf, pos);
}

// --- VB6 class-module identity ---

/* Case-insensitive ASCII compare of a file extension (VB6 projects on Windows
 * mix `.CLS`/`.cls`). Avoids strcasecmp (POSIX-only header on MinGW). */
static bool ext_equals_ci(const char *ext, const char *want) {
    for (; *ext && *want; ext++, want++) {
        if (tolower((unsigned char)*ext) != tolower((unsigned char)*want)) {
            return false;
        }
    }
    return *ext == '\0' && *want == '\0';
}

/* VB6 type-declaration characters: `GetText$`, `Count%`, `Total&`, `Ratio!`,
 * `Value#`, `Price@` and VBA's LongLong `Big^` name GetText, Count, ... A
 * definition and its calls meet on the bare name, whichever way each is
 * written. Strips one trailing character after an identifier character, in
 * place. */
void cbm_vb6_strip_type_suffix(char *name) {
    size_t len = name ? strlen(name) : 0;
    if (len < 2 || !strchr("$%&!#@^", name[len - 1])) {
        return;
    }
    unsigned char prev = (unsigned char)name[len - 2];
    if (isalnum(prev) || prev == '_') {
        name[len - 1] = '\0';
    }
}

bool cbm_vb6_is_class_module_path(const char *rel_path) {
    if (!rel_path) {
        return false;
    }
    const char *dot = strrchr(rel_path, '.');
    if (!dot) {
        return false;
    }
    /* Class module, form, user control, designer, property page — each file is
     * one COM class. `.bas` (standard module) is deliberately absent. */
    static const char *class_exts[] = {".cls", ".frm", ".ctl", ".dsr", ".pag", NULL};
    for (const char **e = class_exts; *e; e++) {
        if (ext_equals_ci(dot, *e)) {
            return true;
        }
    }
    return false;
}

const char *cbm_vb6_file_class_name(CBMExtractCtx *ctx) {
    if (!ctx || ctx->language != CBM_LANG_VB6 || !cbm_vb6_is_class_module_path(ctx->rel_path)) {
        return NULL;
    }
    CBMArena *a = ctx->arena;

    /* `Attribute VB_Name = "Widget"` is written by the IDE and is the class's
     * COM identity — prefer it over the file stem (files get renamed; the
     * attribute is what other modules reference). The header block precedes all
     * code, so a bounded scan of the leading top-level items suffices. */
    enum { VB6_HEADER_SCAN_MAX = 256 };
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    const char *found = NULL;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        int seen = 0;
        do {
            TSNode node = ts_tree_cursor_current_node(&cursor);
            if (!ts_node_is_named(node)) {
                continue;
            }
            if (++seen > VB6_HEADER_SCAN_MAX) {
                break;
            }
            if (strcmp(ts_node_type(node), "attribute_statement") != 0) {
                continue;
            }
            TSNode nm = ts_node_child_by_field_name(node, TS_FIELD("name"));
            TSNode val = ts_node_child_by_field_name(node, TS_FIELD("value"));
            if (ts_node_is_null(nm) || ts_node_is_null(val)) {
                continue;
            }
            char *nt = cbm_node_text(a, nm, ctx->source);
            if (!nt || strcmp(nt, "VB_Name") != 0) {
                continue;
            }
            char *vt = cbm_node_text(a, val, ctx->source);
            size_t vl = vt ? strlen(vt) : 0;
            if (vl >= CBM_QUOTE_PAIR && vt[0] == '"' && vt[vl - CBM_QUOTE_OFFSET] == '"') {
                vt = cbm_arena_strndup(a, vt + CBM_QUOTE_OFFSET, vl - CBM_QUOTE_PAIR);
                vl -= CBM_QUOTE_PAIR;
            }
            if (vt && vl > 0) {
                found = vt;
            }
            break;
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    if (found) {
        return found;
    }

    /* Fallback: file stem (`Forms/MainWindow.frm` -> `MainWindow`). */
    const char *base = strrchr(ctx->rel_path, '/');
    base = base ? base + 1 : ctx->rel_path;
    const char *dot = strrchr(base, '.');
    size_t len = dot ? (size_t)(dot - base) : strlen(base);
    return len > 0 ? cbm_arena_strndup(a, base, len) : NULL;
}

const char *cbm_vb6_file_class_qn(CBMExtractCtx *ctx) {
    const char *name = cbm_vb6_file_class_name(ctx);
    if (!name) {
        return NULL;
    }
    return cbm_fqn_compute_source_lang(ctx->arena, ctx->project, ctx->rel_path, name,
                                       ctx->language);
}

/* ── FastAPI router prefixes (#678) ──────────────────────────────────────── */

/* The methods APIRouter puts its prefix in front of. Those it takes unchanged
 * from Starlette (route, websocket_route, mount) do not. */
static bool py_router_method_takes_prefix(const char *name) {
    static const char *const methods[] = {
        "get",     "post",  "put",       "delete",    "patch",         "head",
        "options", "trace", "api_route", "websocket", "add_api_route", "add_api_websocket_route"};
    for (size_t i = 0; name && i < sizeof(methods) / sizeof(methods[0]); i++) {
        if (strcmp(name, methods[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* The text of a string literal without interpolation or escapes ("" for an
 * empty one), or NULL. */
static const char *py_plain_string(CBMArena *a, TSNode node, const char *source) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "string") != 0) {
        return NULL;
    }
    const char *text = "";
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode part = ts_node_named_child(node, i);
        const char *kind = ts_node_type(part);
        if (strcmp(kind, "interpolation") == 0) {
            return NULL;
        }
        if (strcmp(kind, "string_content") == 0) {
            text = cbm_node_text(a, part, source);
        }
    }
    return text && !strchr(text, '\\') ? text : NULL;
}

static bool py_node_is(TSNode node, const char *source, const char *name) {
    size_t len = strlen(name);
    uint32_t start = ts_node_is_null(node) ? 0 : ts_node_start_byte(node);
    return !ts_node_is_null(node) && ts_node_end_byte(node) - start == len &&
           memcmp(source + start, name, len) == 0;
}

/* The prefix `APIRouter(..., prefix="/users")` states, or NULL. */
static const char *py_apirouter_prefix(CBMArena *a, TSNode value, const char *source) {
    if (ts_node_is_null(value) || strcmp(ts_node_type(value), "call") != 0) {
        return NULL;
    }
    TSNode fn = ts_node_child_by_field_name(value, TS_FIELD("function"));
    if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "attribute") == 0) {
        fn = ts_node_child_by_field_name(fn, TS_FIELD("attribute"));
    }
    if (!py_node_is(fn, source, "APIRouter")) {
        return NULL;
    }
    TSNode args = ts_node_child_by_field_name(value, TS_FIELD("arguments"));
    uint32_t nc = ts_node_is_null(args) ? 0 : ts_node_named_child_count(args);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (strcmp(ts_node_type(arg), "keyword_argument") == 0 &&
            py_node_is(ts_node_child_by_field_name(arg, TS_FIELD("name")), source, "prefix")) {
            return py_plain_string(a, ts_node_child_by_field_name(arg, TS_FIELD("value")), source);
        }
    }
    return NULL;
}

/* A name that stands for a router with a prefix, or no longer does (NULL). */
typedef struct py_binding {
    const char *name;
    const char *prefix;
    struct py_binding *outer; /* what the name was before */
    struct py_binding *last;  /* the binding made before this one */
} py_binding_t;

typedef struct {
    uint32_t depth;     /* of the block, module or function in the tree */
    py_binding_t *last; /* the last binding outside it */
} py_scope_t;

typedef struct {
    uint32_t start; /* of a call `<router>.<method>(...)` */
    const char *prefix;
} py_router_call_t;

/* The registering calls of a file on routers with a prefix, by position. */
typedef struct {
    const char *source;
    py_router_call_t *calls;
    int count;
    int cap;
} py_router_calls_t;

typedef struct {
    CBMArena *a;
    const char *source;
    CBMHashTable *names; /* name -> its innermost py_binding_t */
    py_binding_t *last;
    py_scope_t *scopes;
    int scope_count;
    int scope_cap;
    py_router_calls_t *out;
} py_router_walk_t;

/* `items` with room for one more, or NULL. */
static void *py_grow(CBMArena *a, void *items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return items;
    }
    enum { FIRST_CAP = 16, GROWTH = 2 };
    int more = *cap ? *cap * GROWTH : FIRST_CAP;
    void *grown = cbm_arena_alloc(a, (size_t)more * size);
    if (grown && count > 0) {
        memcpy(grown, items, (size_t)count * size);
    }
    *cap = grown ? more : *cap;
    return grown;
}

static void py_bind(py_router_walk_t *w, TSNode name, const char *prefix) {
    if (ts_node_is_null(name) || strcmp(ts_node_type(name), "identifier") != 0 ||
        (!prefix && cbm_ht_count(w->names) == 0)) {
        return;
    }
    const char *text = cbm_node_text(w->a, name, w->source);
    py_binding_t *outer = text ? cbm_ht_get(w->names, text) : NULL;
    if (!text || (!prefix && !outer)) {
        return; /* it stood for no router before either */
    }
    py_binding_t *b = cbm_arena_alloc(w->a, sizeof(*b));
    if (b) {
        *b = (py_binding_t){text, prefix, outer, w->last};
        w->last = b;
        cbm_ht_set(w->names, text, b);
    }
}

static void py_bind_params(py_router_walk_t *w, TSNode func) {
    TSNode params = ts_node_child_by_field_name(func, TS_FIELD("parameters"));
    if (ts_node_is_null(params) || cbm_ht_count(w->names) == 0) {
        return;
    }
    TSTreeCursor cur = ts_tree_cursor_new(params);
    if (ts_tree_cursor_goto_first_child(&cur)) {
        do {
            TSNode param = ts_tree_cursor_current_node(&cur);
            if (ts_node_is_named(param) && strcmp(ts_node_type(param), "identifier") != 0) {
                TSNode inner = ts_node_child_by_field_name(param, TS_FIELD("name"));
                param = ts_node_is_null(inner) ? ts_node_named_child(param, 0) : inner;
            }
            py_bind(w, param, NULL);
        } while (ts_tree_cursor_goto_next_sibling(&cur));
    }
    ts_tree_cursor_delete(&cur);
}

static void py_leave_scope(py_router_walk_t *w) {
    const py_binding_t *outside = w->scopes[--w->scope_count].last;
    for (; w->last != outside; w->last = w->last->last) {
        if (w->last->outer) {
            cbm_ht_set(w->names, w->last->outer->name, w->last->outer);
        } else {
            cbm_ht_delete(w->names, w->last->name);
        }
    }
}

static void py_router_call(py_router_walk_t *w, TSNode call) {
    TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (cbm_ht_count(w->names) == 0 || ts_node_is_null(fn) ||
        strcmp(ts_node_type(fn), "attribute") != 0) {
        return;
    }
    TSNode router = ts_node_child_by_field_name(fn, TS_FIELD("object"));
    TSNode method = ts_node_child_by_field_name(fn, TS_FIELD("attribute"));
    if (ts_node_is_null(router) || strcmp(ts_node_type(router), "identifier") != 0 ||
        ts_node_is_null(method) ||
        !py_router_method_takes_prefix(cbm_node_text(w->a, method, w->source))) {
        return;
    }
    const char *name = cbm_node_text(w->a, router, w->source);
    const py_binding_t *b = name ? cbm_ht_get(w->names, name) : NULL;
    py_router_calls_t *out = w->out;
    py_router_call_t *calls =
        b && b->prefix ? py_grow(w->a, out->calls, out->count, &out->cap, sizeof(*calls)) : NULL;
    if (calls) {
        out->calls = calls;
        calls[out->count++] = (py_router_call_t){ts_node_start_byte(call), b->prefix};
    }
}

/* False when a scope cannot be recorded: what is bound in it would leak out. */
static bool py_enter_node(py_router_walk_t *w, TSNode node, uint32_t depth) {
    const char *kind = ts_node_type(node);
    bool function = strcmp(kind, "function_definition") == 0;
    if (function || strcmp(kind, "block") == 0 || strcmp(kind, "module") == 0) {
        py_scope_t *scopes =
            py_grow(w->a, w->scopes, w->scope_count, &w->scope_cap, sizeof(*scopes));
        if (!scopes) {
            return false;
        }
        w->scopes = scopes;
        scopes[w->scope_count++] = (py_scope_t){depth, w->last};
        if (function) {
            py_bind_params(w, node);
        }
    } else if (strcmp(kind, "call") == 0) {
        py_router_call(w, node);
    } else if (strcmp(kind, "expression_statement") == 0) {
        TSNode assign = ts_node_named_child(node, 0);
        TSNode right = {0};
        if (!ts_node_is_null(assign) && strcmp(ts_node_type(assign), "assignment") == 0) {
            right = ts_node_child_by_field_name(assign, TS_FIELD("right"));
        }
        if (!ts_node_is_null(right)) { /* `router: APIRouter` alone binds nothing */
            const char *prefix = py_apirouter_prefix(w->a, right, w->source);
            py_bind(w, ts_node_child_by_field_name(assign, TS_FIELD("left")),
                    prefix && prefix[0] == '/' && prefix[1] ? prefix : NULL);
        }
    }
    return true;
}

/* One walk in source order. A name has the value of the nearest assignment
 * before the call, from the innermost block outwards; a parameter hides it. */
static void py_read_router_calls(py_router_walk_t *w, TSNode root) {
    TSTreeCursor cur = ts_tree_cursor_new(root);
    uint32_t depth = 0;
    bool more = true;
    while (more && py_enter_node(w, ts_tree_cursor_current_node(&cur), depth)) {
        CBM_LSP_WORK(1);
        if (ts_tree_cursor_goto_first_child(&cur)) {
            depth++;
            continue;
        }
        while (more) {
            if (w->scope_count > 0 && w->scopes[w->scope_count - 1].depth == depth) {
                py_leave_scope(w);
            }
            if (ts_tree_cursor_goto_next_sibling(&cur)) {
                break;
            }
            more = ts_tree_cursor_goto_parent(&cur);
            depth--;
        }
    }
    ts_tree_cursor_delete(&cur);
}

/* The file's registering calls, read once; NULL when it names no APIRouter. */
static const py_router_calls_t *py_router_calls(CBMExtractCtx *ctx) {
    static const char ROUTER[] = "APIRouter";
    py_router_calls_t *t = ctx->py_router_calls;
    if (!t || t->source != ctx->source) {
        CBMArena *a = ctx->scratch ? ctx->scratch : ctx->arena;
        t = cbm_arena_calloc(a, sizeof(*t));
        if (!t) {
            return NULL;
        }
        t->source = ctx->source;
        ctx->py_router_calls = t;
        if (ctx->source_len > 0 &&
            cbm_memmem(ctx->source, (size_t)ctx->source_len, ROUTER, sizeof(ROUTER) - 1)) {
            py_router_walk_t w = {.a = a, .source = ctx->source, .out = t};
            w.names = cbm_ht_create(0);
            if (w.names) {
                py_read_router_calls(&w, ctx->root);
                cbm_ht_free(w.names);
            }
        }
    }
    return t->count > 0 ? t : NULL;
}

/* The prefix of the router `call` registers on, or NULL. */
static const char *py_router_call_prefix(CBMExtractCtx *ctx, TSNode call) {
    const py_router_calls_t *t = py_router_calls(ctx);
    uint32_t start = ts_node_start_byte(call);
    int lo = 0;
    int hi = t ? t->count : 0;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        if (t->calls[mid].start == start) {
            /* A longer chain starts there too: `router.get("/a").b("/c")`. */
            TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
            TSNode object =
                ts_node_is_null(fn) ? fn : ts_node_child_by_field_name(fn, TS_FIELD("object"));
            return !ts_node_is_null(object) && strcmp(ts_node_type(object), "identifier") == 0
                       ? t->calls[mid].prefix
                       : NULL;
        }
        if (t->calls[mid].start < start) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return NULL;
}

const char *cbm_py_router_route_path(CBMExtractCtx *ctx, TSNode call, const char *path) {
    if (path && path[0] && path[0] != '/') {
        return path;
    }
    const char *prefix = py_router_call_prefix(ctx, call);
    if (!prefix) {
        return path;
    }
    if (!path || !path[0]) {
        TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
        const char *first =
            ts_node_is_null(args) || ts_node_named_child_count(args) == 0
                ? NULL
                : py_plain_string(ctx->arena, ts_node_named_child(args, 0), ctx->source);
        if (!first || first[0]) {
            return path;
        }
    }
    return cbm_arena_sprintf(ctx->arena, "%s%s", prefix, path ? path : "");
}
