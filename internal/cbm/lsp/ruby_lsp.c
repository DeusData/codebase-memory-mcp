/*
 * ruby_lsp.c — Ruby Light Semantic Pass.
 *
 * In-process type-aware call resolver for Ruby. Mirrors the perl_lsp.c /
 * php_lsp.c shape:
 *   1. Build a CBMTypeRegistry from file-local definitions + stdlib
 *      (Ruby core classes + curated Rails surface), with per-class method
 *      tables keyed by receiver QN. Singleton (class-side) methods are
 *      keyed "<class_qn>.self" — Ruby constants cannot be lowercase, so
 *      the suffix never collides with a real nested-constant path.
 *   2. ruby_lsp_process_file does a multi-pass walk:
 *        PASS 1 — collect class/module declarations (with lexical nesting),
 *          superclasses, include/prepend/extend mixins, and method tables
 *          (instance vs singleton classified from the AST — `def m` vs
 *          `def self.m` / `class << self`). Defs and mixin calls inside a
 *          BLOCK (`class_methods do … end`, `included do … end`) belong to
 *          some other module and are not recorded.
 *        PASS 1.5 — infer instance-variable types from `@x = Const.new`
 *          (and `@x ||= Const.new`) inside method bodies. Any other write
 *          to the ivar latches it as untypable.
 *        PASS 2 — walk method bodies, track local variable types through
 *          assignments with Ruby's scope gates (fresh scope per def/class,
 *          chained scope per block, parameters unknown, untyped writes
 *          rebind to unknown), and resolve call expressions into
 *          CBMResolvedCall edges via Ruby method lookup (prepends → own →
 *          includes → superclass chain; extends feed the singleton side).
 *          The walk fails closed the moment an ancestor is unresolved.
 *
 * Verified tree-sitter-ruby node/field names (vendored compiled grammar at
 * internal/cbm/vendored/grammars/ruby/parser.c — ts_symbol_names and
 * ts_field_names tables):
 *   - call : fields `receiver`, `method`, `arguments`, `block`. Both
 *     `foo(x)` and command calls (`foo x`) surface as "call" nodes. A lone
 *     `foo` is an `identifier`, and the extractor emits no call for it. Across
 *     files the resolver tells the locals among them from the calls on self
 *     and gives a call a site of its own (ruby_resolve_word).
 *   - class : fields `name` (constant | scope_resolution), `superclass`
 *     (a `superclass` wrapper node), `body` (body_statement).
 *   - module : fields `name`, `body`.
 *   - method : fields `name`, `parameters`, `body`.
 *   - singleton_method : fields `object` (self | constant), `name`, `body`.
 *   - singleton_class : `class << self` — fields `value`, body children.
 *   - assignment : fields `left`, `right` (`left` may be a
 *     left_assignment_list for `a, b = …`).
 *   - operator_assignment : fields `left`, `operator`, `right` (`||=` etc.).
 *   - block / do_block / lambda : field `parameters` (block_parameters /
 *     lambda_parameters), body.
 *   - method_parameters children: identifier | optional_parameter |
 *     keyword_parameter | splat_parameter | hash_splat_parameter |
 *     block_parameter (each with a `name` field) | destructured_parameter.
 *   - scope_resolution : fields `scope` (may be absent for ::Foo), `name`.
 *   - leaves: constant, identifier, self, instance_variable, super,
 *     string, array, hash, integer, float, simple_symbol, regex.
 *
 * QN scheme (matches the structural extractor): Ruby HAS class node types
 * (class/module), so defs are named `<class_qn>.<method>` with
 * parent_class = `<class_qn>`, where a class QN is the enclosing class QN
 * (or the module QN at top level) joined with the declaration's RAW name
 * text. A compact `class Admin::User` therefore yields `module_qn.Admin::User`
 * while `module Admin; class User` yields `module_qn.Admin.User` — both are
 * reproduced here byte-for-byte because the pipeline joins resolved rows to
 * defs by exact caller name. The dotted form is used only for constant
 * lookup. Constructor calls: the textual extractor rewrites `Widget.new` to
 * callee "Widget" (extract_calls.c), so constructor rows emit the CLASS QN —
 * the edge lands on the Class node, exactly like Python's lsp_constructor.
 *
 * Zero-edge guarantee: if a receiver's type is unknown/unindexed, NO edge
 * is emitted (false edges are worse than missing edges). Concretely:
 *   - dynamic dispatch (`send`, `public_send`, `__send__`, `method_missing`,
 *     `define_method`, the eval/exec family) is never guessed through;
 *   - a block that rebinds `self` (instance_eval/exec, class_eval/exec,
 *     module_eval/exec, define_method, Class.new/Module.new) suppresses bare,
 *     `self.` and `super` dispatch inside it;
 *   - an unresolved prepend blocks even an own-method hit, an unresolved
 *     include/extend/superclass stops the walk, and a blocked walk never
 *     falls through to a same-named top-level def or the Object fallback;
 *   - a local or ivar written with anything the resolver cannot type loses
 *     its type rather than keeping a stale one.
 */

#include "ruby_lsp.h"
#include "lsp_work.h"
#include "../helpers.h"
#include "../arena.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Recursion cap for ruby_eval_expr_type — mirrors perl/php (unknown past 8). */
#define RUBY_EVAL_MAX_DEPTH 8

/* Confidence levels. */
#define RUBY_CONF_HIGH 0.95f  /* constructor / static constant dispatch */
#define RUBY_CONF_TYPED 0.90f /* inferred receiver type (locals, ivars, chains) */

/* Maximum AST-walk recursion depth (see scope.h rationale — graceful
 * degradation on pathologically nested sources, never a crash). */
#define CBM_LSP_RUBY_MAX_WALK_DEPTH 512

/* ── forward declarations ───────────────────────────────────────── */

static void ruby_resolve_calls_in_node(RubyLSPContext *ctx, TSNode node);
static void ruby_resolve_calls_in_node_inner(RubyLSPContext *ctx, TSNode node);
static void ruby_pass1_scan(RubyLSPContext *ctx, TSNode node);
static void ruby_pass1_scan_inner(RubyLSPContext *ctx, TSNode node);
static void ruby_ivar_scan(RubyLSPContext *ctx, TSNode node);
static void ruby_ivar_scan_inner(RubyLSPContext *ctx, TSNode node);
static const CBMType *ruby_eval_call_type(RubyLSPContext *ctx, TSNode call, bool emit);
static bool ruby_call_rebinds_self(RubyLSPContext *ctx, TSNode call);

/* ── helpers ────────────────────────────────────────────────────── */

static char *ruby_node_text(RubyLSPContext *ctx, TSNode node) {
    return cbm_node_text(ctx->arena, node, ctx->source);
}

/* Byte length of a node's source text (0 for an empty node). */
static size_t ruby_node_len(TSNode node) {
    uint32_t start = ts_node_start_byte(node);
    uint32_t end = ts_node_end_byte(node);
    return end > start ? (size_t)(end - start) : 0;
}

/* One step left along a constant path. `*cur` is a scope_resolution whose
 * own segment has been taken; on success `*seg` is the next segment to its
 * left and `*cur` the node to continue from. The path ends at a missing
 * scope (`::Foo`), at a scope that is not a constant path (`expr::Foo`),
 * and at an empty segment. A plain `constant` has no scope field, so it is
 * always the last segment. */
static bool ruby_const_step(TSNode *cur, TSNode *seg) {
    TSNode scope = ts_node_child_by_field_name(*cur, "scope", 5);
    if (ts_node_is_null(scope))
        return false;
    const char *k = ts_node_type(scope);
    if (strcmp(k, "constant") == 0) {
        if (ruby_node_len(scope) == 0)
            return false;
        *seg = scope;
        *cur = scope;
        return true;
    }
    if (strcmp(k, "scope_resolution") != 0)
        return false;
    TSNode name = ts_node_child_by_field_name(scope, "name", 4);
    if (ts_node_is_null(name) || ruby_node_len(name) == 0)
        return false;
    *seg = name;
    *cur = scope;
    return true;
}

/* Convert a constant expression node (constant | scope_resolution) into a
 * dotted path ("Foo", "A.B.C"). Returns NULL for anything else. `::Foo` (a
 * scope_resolution without a scope) yields ".Foo": ruby_resolve_constant looks
 * for it at the top level alone. A scope that is not itself a constant path
 * (`expr::Foo`) contributes nothing.
 *
 * `A::B::C` nests to the LEFT (scope_resolution(scope_resolution(A, B), C)),
 * so the path is read from the outermost node along the `scope` fields: one
 * pass measures the segments, a second copies them right to left into one
 * buffer. No recursion and no re-formatting of a growing prefix, so neither
 * stack depth nor bytes grow faster than the path itself. */
static const char *ruby_const_path(RubyLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return NULL;
    const char *k = ts_node_type(node);
    if (strcmp(k, "constant") == 0)
        return ruby_node_text(ctx, node);
    if (strcmp(k, "scope_resolution") != 0)
        return NULL;
    TSNode name = ts_node_child_by_field_name(node, "name", 4);
    if (ts_node_is_null(name) || ruby_node_len(name) == 0)
        return NULL;

    size_t total = 0;
    TSNode cur = node;
    TSNode seg = name;
    do {
        total += ruby_node_len(seg) + 1; /* segment + its '.' (or the NUL) */
    } while (ruby_const_step(&cur, &seg));
    bool top = strcmp(ts_node_type(cur), "scope_resolution") == 0 &&
               ts_node_is_null(ts_node_child_by_field_name(cur, "scope", 5));
    total += top;

    char *out = (char *)cbm_arena_alloc(ctx->arena, total);
    if (!out)
        return NULL;
    size_t pos = total - 1;
    out[pos] = '\0';
    cur = node;
    seg = name;
    do {
        size_t len = ruby_node_len(seg);
        pos -= len;
        memcpy(out + pos, ctx->source + ts_node_start_byte(seg), len);
        if (pos > 0) /* the first '.' of a path from the top level, too */
            out[--pos] = '.';
    } while (ruby_const_step(&cur, &seg));
    return out;
}

/* Join two dotted path fragments; either side may be empty/NULL. */
static const char *ruby_path_join(CBMArena *a, const char *left, const char *right) {
    if (!left || !left[0])
        return right;
    if (!right || !right[0])
        return left;
    return cbm_arena_sprintf(a, "%s.%s", left, right);
}

/* Dotted form of a raw constant spelling: every "::" becomes ".". Used to
 * turn nesting frames (raw) into class-table paths (dotted). */
static const char *ruby_dotted(CBMArena *a, const char *raw) {
    if (!raw)
        return NULL;
    size_t n = strlen(raw);
    char *out = (char *)cbm_arena_alloc(a, n + 1);
    if (!out)
        return raw;
    size_t j = 0;
    for (size_t i = 0; i < n; i++) {
        if (raw[i] == ':' && i + 1 < n && raw[i + 1] == ':') {
            out[j++] = '.';
            i++;
            continue;
        }
        out[j++] = raw[i];
    }
    out[j] = '\0';
    return out;
}

/* The constant that a declaration below `M` names: `class ::Foo` ("M..Foo") is the
 * top-level one. */
static const char *ruby_declared_path(const char *dotted) {
    for (const char *up; dotted && (up = strstr(dotted, "..")) != NULL;)
        dotted = up + 2;
    return dotted && dotted[0] == '.' ? dotted + 1 : dotted;
}

/* Class-declaration frame shared by every pass, so PASS 1, PASS 1.5 and
 * PASS 2 compute identical nesting + class QNs. `raw_name` is the name
 * field's source text (the extractor's spelling, "Admin::User"); `qn` is
 * the extractor-shaped class QN; `path` is the dotted constant-table path. */
typedef struct {
    const char *raw_name;
    const char *path;
    const char *qn;
    const char *saved_nesting;
    const char *saved_class;
    bool saved_singleton;
    bool saved_self_unknown;
    int saved_block_depth;
} RubyClassFrame;

/* Enter a class/module node: compute names, push nesting + enclosing class.
 * Returns false (nothing pushed) when the name is not a constant path. */
static bool ruby_class_enter(RubyLSPContext *ctx, TSNode node, RubyClassFrame *fr) {
    TSNode name = ts_node_child_by_field_name(node, "name", 4);
    const char *cpath = ruby_const_path(ctx, name);
    if (!cpath)
        return false;
    memset(fr, 0, sizeof(*fr));
    fr->raw_name = ruby_node_text(ctx, name);
    if (!fr->raw_name || !fr->raw_name[0])
        return false;
    fr->saved_nesting = ctx->nesting;
    fr->saved_class = ctx->enclosing_class_qn;
    fr->saved_singleton = ctx->in_singleton_method;
    fr->saved_self_unknown = ctx->self_unknown;
    fr->saved_block_depth = ctx->block_depth;

    fr->path = ruby_declared_path(
        ruby_path_join(ctx->arena, ruby_dotted(ctx->arena, fr->saved_nesting), cpath));
    if (fr->saved_class)
        fr->qn = cbm_arena_sprintf(ctx->arena, "%s.%s", fr->saved_class, fr->raw_name);
    else if (ctx->module_qn)
        fr->qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, fr->raw_name);
    else
        fr->qn = fr->raw_name;

    ctx->nesting = ruby_path_join(ctx->arena, fr->saved_nesting, fr->raw_name);
    ctx->enclosing_class_qn = fr->qn;
    ctx->in_singleton_method = false;
    ctx->self_unknown = false; /* a class body names its self again */
    ctx->block_depth = 0;
    return true;
}

static void ruby_class_leave(RubyLSPContext *ctx, const RubyClassFrame *fr) {
    ctx->nesting = fr->saved_nesting;
    ctx->enclosing_class_qn = fr->saved_class;
    ctx->in_singleton_method = fr->saved_singleton;
    ctx->self_unknown = fr->saved_self_unknown;
    ctx->block_depth = fr->saved_block_depth;
}

/* True when a QN belongs to the indexed project (module_qn's first segment
 * is its prefix). Stdlib seed QNs ("String.upcase", "ActiveRecord.Base")
 * never carry the project prefix, so edges are only ever emitted at
 * project-defined targets. */
static bool ruby_is_project_qn(RubyLSPContext *ctx, const char *qn) {
    if (!qn || !ctx->module_qn || !ctx->module_qn[0])
        return false;
    const char *dot = strchr(ctx->module_qn, '.');
    size_t plen = dot ? (size_t)(dot - ctx->module_qn) : strlen(ctx->module_qn);
    return strncmp(qn, ctx->module_qn, plen) == 0 && qn[plen] == '.';
}

static bool ruby_name_is(const char *s, size_t n, const char *word) {
    return n == strlen(word) && memcmp(s, word, n) == 0;
}

static bool ruby_name_in(const char *s, size_t n, const char *const *words) {
    for (int i = 0; words[i]; i++) {
        if (ruby_name_is(s, n, words[i]))
            return true;
    }
    return false;
}

/* The program a file belongs to, finer than its package root. Files of one program are
 * loaded together; of two programs that declare one class, neither sees the other's
 * members. The place is the QN prefix before the last directory named lib or app
 * ("proj.test.dummy" for test/dummy/app/models/user.rb), without one the file's own
 * directory. The files below a directory of tests are one program, run together, and an
 * example or a script is one by itself. Both are `*guest`s: they see the library they
 * are for, and the library does not see them. Below lib such a name is the library's own
 * (lib/shop/script); below app only the directory right under it counts (app/spec). */
static const char *ruby_program_place(CBMArena *a, const char *module_qn, bool *guest) {
    static const char *const shared[] = {"lib", "app", NULL};
    static const char *const tests[] = {"test", "tests", "spec", "specs", NULL};
    static const char *const alone[] = {"example", "examples",  "sample",     "samples",
                                        "demo",    "demos",     "bin",        "script",
                                        "scripts", "benchmark", "benchmarks", NULL};
    const char *first = module_qn ? strchr(module_qn, '.') : NULL;
    const char *end = NULL;  /* of the prefix, at the last directory that says it */
    const char *test = NULL; /* the end of a directory of tests below it */
    const char *app = NULL;  /* the end of the last directory named app */
    bool library = false;    /* below a lib or an app */
    bool lone = false;
    *guest = false;
    for (const char *p = first; p;) {
        const char *seg = p + 1;
        const char *next = strchr(seg, '.');
        if (!next) { /* the file */
            *guest = lone || test;
            if (lone)
                return module_qn;
            end = test ? test : end ? end : p;
            break;
        }
        size_t n = (size_t)(next - seg);
        if (ruby_name_in(seg, n, shared) && p != test) { /* spec/lib holds tests of lib */
            end = p;
            app = *seg == 'a' ? next : NULL;
            library = true;
            test = NULL;
            lone = false;
        } else if (library && p != app) {
            /* a name of the library, or below its tests */
        } else if (ruby_name_in(seg, n, tests)) {
            test = test ? test : next;
        } else if (ruby_name_in(seg, n, alone)) {
            lone = true;
        }
        p = next;
    }
    return !end || end == first ? "" : cbm_arena_strndup(a, module_qn, (size_t)(end - module_qn));
}

/* ── what a class body says that no node carries ────────────────── */

typedef struct {
    CBMArena *arena;
    const char *source;
    char *buf;
    size_t len;
    size_t cap;
    size_t last;  /* where the last entry starts */
    bool lost;    /* an entry did not fit in memory: the text is no proof */
    bool given;   /* inside `included do`: the statements run on whoever mixes this in */
    bool maybe;   /* inside an `if` and the like: the statement may not run */
    bool file;    /* the top level of a file: only what it says of others counts */
    bool guest;   /* such a file is a test or a script: its blocks are left out */
    int lists;    /* lists in lists, in the arguments of a declaration */
    TSNode names; /* the literal list whose `each` block this is, or null */
    TSNode base;  /* in a hook, the class it is given: `base.attr_reader :a` */
} RubyFacts;

/* Nesting of statements inside one body that the scan follows; a deeper body
 * counts as one that declares computed names. */
enum { RUBY_BODY_MAX_DEPTH = 200 };

static void ruby_facts_add(RubyFacts *f, char mark, const char *text, size_t n) {
    bool of_others = mark == 'b' || mark == 'n' || mark == 'o';
    if (f->file && !of_others)
        return;
    if (f->given && !of_others) { /* the marks of a body, as the marks of what it gives */
        static const char own[] = "dDmguUpPqQ";
        static const char gives[] = "ggggUUwwww";
        const char *at = strchr(own, mark);
        mark = at ? gives[at - own] : 'h';
        n = mark == 'w' || mark == 'h' ? 0 : n;
    }
    /* An entry that repeats the one before says nothing more. */
    if (f->len == f->last + n + 2 && f->buf[f->last] == mark &&
        (!n || memcmp(f->buf + f->last + 2, text, n) == 0))
        return;
    size_t need = f->len + n + 4; /* separator, mark, ':' and the NUL */
    if (need > f->cap) {
        size_t cap = f->cap ? f->cap * 2 : 64;
        while (cap < need)
            cap *= 2;
        char *grown = (char *)cbm_arena_alloc(f->arena, cap);
        if (!grown) {
            f->lost = true;
            return;
        }
        if (f->len)
            memcpy(grown, f->buf, f->len);
        f->buf = grown;
        f->cap = cap;
    }
    if (f->len)
        f->buf[f->len++] = '|';
    f->last = f->len;
    f->buf[f->len++] = mark;
    f->buf[f->len++] = ':';
    if (n)
        memcpy(f->buf + f->len, text, n);
    f->len += n;
    f->buf[f->len] = '\0';
}

static bool ruby_text_is(const char *source, TSNode node, const char *word) {
    return ruby_name_is(source + ts_node_start_byte(node), ruby_node_len(node), word);
}

static bool ruby_text_in(const char *source, TSNode node, const char *const *words) {
    return ruby_name_in(source + ts_node_start_byte(node), ruby_node_len(node), words);
}

/* The name a symbol or a plain string spells (`:a`, `"a"`, a bare symbol of
 * `%i[]`), or NULL for any other expression. */
static const char *ruby_literal_name(const char *source, TSNode node, size_t *n) {
    const char *k = ts_node_type(node);
    uint32_t start = ts_node_start_byte(node);
    *n = ruby_node_len(node);
    if (strcmp(k, "simple_symbol") == 0 && *n > 1) {
        (*n)--;
        return source + start + 1;
    }
    if (strcmp(k, "bare_symbol") == 0 || strcmp(k, "bare_string") == 0)
        return source + start;
    if ((strcmp(k, "string") == 0 || strcmp(k, "delimited_symbol") == 0) &&
        ts_node_named_child_count(node) == 1) {
        TSNode c = ts_node_named_child(node, 0);
        if (strcmp(ts_node_type(c), "string_content") == 0) {
            *n = ruby_node_len(c);
            return source + ts_node_start_byte(c);
        }
    }
    return NULL;
}

static bool ruby_name_char(char c) {
    return c == '_' || isalnum((unsigned char)c) || (unsigned char)c >= 0x80;
}

/* A lone word is a lower-case name without `?`, `!` or `=`: only such a name is
 * worth an entry. */
static bool ruby_is_word(const char *s, size_t n) {
    if (n == 0 || !(s[0] == '_' || (s[0] >= 'a' && s[0] <= 'z') || (unsigned char)s[0] >= 0x80))
        return false;
    for (size_t i = 1; i < n; i++) {
        if (!ruby_name_char(s[i]))
            return false;
    }
    return true;
}

static void ruby_facts_name(RubyFacts *f, char mark, const char *s, size_t n) {
    if (s && ruby_is_word(s, n))
        ruby_facts_add(f, mark, s, n);
}

/* The named children of `node` in one pass (an index lookup per child is
 * quadratic in a long list). */
static uint32_t ruby_named_children(CBMArena *arena, TSNode node, TSNode **out) {
    *out = NULL;
    uint32_t cap = ts_node_is_null(node) ? 0 : ts_node_named_child_count(node);
    if (!cap || !(*out = (TSNode *)cbm_arena_alloc(arena, cap * sizeof(TSNode))))
        return 0;
    uint32_t n = 0;
    TSTreeCursor cur = ts_tree_cursor_new(node);
    for (bool ok = ts_tree_cursor_goto_first_child(&cur); ok && n < cap;
         ok = ts_tree_cursor_goto_next_sibling(&cur)) {
        TSNode c = ts_tree_cursor_current_node(&cur);
        if (ts_node_is_named(c))
            (*out)[n++] = c;
    }
    ts_tree_cursor_delete(&cur);
    return n;
}

static void ruby_body_scan(RubyFacts *f, TSNode scope, bool class_side, bool in_block, int depth);
static void ruby_facts_call(RubyFacts *f, TSNode call, bool class_side, bool in_block, int depth);

static bool ruby_is_list(TSNode node) {
    const char *k = ts_node_type(node);
    return strcmp(k, "symbol_array") == 0 || strcmp(k, "string_array") == 0 ||
           strcmp(k, "array") == 0;
}

/* Members with computed names: nobody can list them. */
static void ruby_facts_open(RubyFacts *f, bool instance, bool class_side) {
    if (instance)
        ruby_facts_add(f, 'x', "", 0);
    if (class_side)
        ruby_facts_add(f, 'X', "", 0);
}

/* The names the arguments of a declaring call spell. An argument that is no
 * literal stands for computed names. */
static void ruby_facts_declared(RubyFacts *f, const TSNode *list, uint32_t n, bool instance,
                                bool class_side) {
    static const char *const options[] = {":to", ":allow_nil", ":private", NULL};
    bool computed = false;
    for (uint32_t i = 0; i < n; i++) {
        TSNode arg = list[i];
        const char *k = ts_node_type(arg);
        size_t len = 0;
        const char *s = ruby_literal_name(f->source, arg, &len);
        TSNode *inner = NULL;
        if (s) {
            if (instance)
                ruby_facts_name(f, 'd', s, len);
            if (class_side)
                ruby_facts_name(f, 'D', s, len);
        } else if (ruby_is_list(arg) && f->lists < RUBY_BODY_MAX_DEPTH) {
            uint32_t count = ruby_named_children(f->arena, arg, &inner);
            f->lists++;
            ruby_facts_declared(f, inner, count, instance, class_side);
            f->lists--;
        } else if (strcmp(k, "identifier") == 0 && !ts_node_is_null(f->names)) {
            /* `%w[a b].each { |n| define_method(n) { } }` */
            TSNode names = f->names;
            f->names = (TSNode){0};
            ruby_facts_declared(f, &names, 1, instance, class_side);
            f->names = names;
        } else if (strcmp(k, "pair") == 0) {
            /* `[:a, :b] => :@t` delegates the key; `prefix: true` renames what a
             * delegation declares. */
            TSNode key = ts_node_child_by_field_name(arg, "key", 3);
            if (ts_node_is_null(key) || ruby_text_in(f->source, key, options))
                continue;
            if (ruby_text_is(f->source, key, "prefix") || ruby_text_is(f->source, key, ":prefix"))
                computed = true;
            else if (strcmp(ts_node_type(key), "hash_key_symbol") != 0)
                ruby_facts_declared(f, &key, 1, instance, class_side);
        } else if (strcmp(k, "comment") != 0) {
            computed = true;
        }
    }
    if (computed)
        ruby_facts_open(f, instance, class_side);
}

/* The names some other call of a body spells, in lists and options too: `field :a`,
 * `enum a: [:b]`, `store :cfg, accessors: [:a]`. */
static void ruby_facts_mentioned(RubyFacts *f, const TSNode *list, uint32_t n, int depth) {
    if (depth > RUBY_BODY_MAX_DEPTH) {
        ruby_facts_open(f, true, true);
        return;
    }
    for (uint32_t i = 0; i < n; i++) {
        size_t len = 0;
        const char *s = ruby_literal_name(f->source, list[i], &len);
        const char *k = ts_node_type(list[i]);
        if (strcmp(k, "hash_key_symbol") == 0) {
            s = f->source + ts_node_start_byte(list[i]);
            len = ruby_node_len(list[i]);
        }
        if (s) {
            ruby_facts_name(f, 'm', s, len);
        } else if (ruby_is_list(list[i]) || strcmp(k, "pair") == 0 || strcmp(k, "hash") == 0) {
            TSNode *inner = NULL;
            uint32_t count = ruby_named_children(f->arena, list[i], &inner);
            ruby_facts_mentioned(f, inner, count, depth + 1);
        }
    }
}

static bool ruby_is_constant(TSNode node) {
    const char *k = ts_node_type(node);
    return strcmp(k, "constant") == 0 || strcmp(k, "scope_resolution") == 0;
}

/* The constant an expression names, as the source spells it, or "?". */
static const char *ruby_facts_constant(const RubyFacts *f, TSNode node, size_t *len) {
    bool constant = ruby_is_constant(node);
    *len = constant ? ruby_node_len(node) : 1;
    return constant ? f->source + ts_node_start_byte(node) : "?";
}

/* include / prepend / extend. Ruby applies the arguments of one call from the
 * last to the first. */
static void ruby_facts_mixins(RubyFacts *f, const TSNode *list, uint32_t n, char mark) {
    for (uint32_t i = n; i > 0; i--) {
        if (strcmp(ts_node_type(list[i - 1]), "comment") == 0)
            continue;
        size_t len = 0;
        const char *s = ruby_facts_constant(f, list[i - 1], &len);
        ruby_facts_add(f, f->maybe ? (char)toupper((unsigned char)mark) : mark, s, len);
    }
}

/* `Other.include(M)`, `Other.prepend self`, `Other.class_eval do`: a statement about
 * the class `target`. `M` is a constant, `self` or "?". */
static void ruby_facts_outside(RubyFacts *f, TSNode target, char kind, const char *module,
                               size_t module_len) {
    size_t n = ruby_node_len(target);
    char *text = (char *)cbm_arena_alloc(f->arena, n + module_len + 2);
    if (!text) {
        f->lost = true;
        return;
    }
    text[0] = kind;
    memcpy(text + 1, f->source + ts_node_start_byte(target), n);
    text[n + 1] = '<';
    memcpy(text + n + 2, module, module_len);
    ruby_facts_add(f, 'o', text, n + module_len + 2);
}

/* Methods that run their block with the receiver as `self`. */
static const char *const ruby_evaluators[] = {"class_eval",  "class_exec",    "module_eval",
                                              "module_exec", "instance_eval", "instance_exec",
                                              NULL};

/* What the source between two offsets mentions: a method that evaluates a block on
 * another object, one that mixes a module in, one that declares a method. */
typedef struct {
    bool rebinds;
    bool mixes;
    bool declares;
} RubyMentions;

static RubyMentions ruby_mentions(const char *source, uint32_t start, uint32_t end) {
    static const char *const mixers[] = {"include", "prepend", "extend", NULL};
    static const char *const declarators[] = {"send",          "public_send",     "__send__",
                                              "define_method", "alias_method",    "attr_reader",
                                              "attr_accessor", "class_attribute", NULL};
    RubyMentions out = {0};
    for (uint32_t i = start; i < end;) {
        char c = source[i];
        if (c == '#' && (i == start || isspace((unsigned char)source[i - 1])) &&
            (i + 1 == end || source[i + 1] != '{')) {
            while (i < end && source[i] != '\n')
                i++;
            continue;
        }
        if (!ruby_name_char(c)) {
            i++;
            continue;
        }
        uint32_t at = i;
        while (i < end && ruby_name_char(source[i]))
            i++;
        size_t n = i - at;
        char next = i < end ? source[i] : '\0';
        if (n < 4 || next == '?' || next == '!')
            continue;
        const char *s = source + at;
        if (c == 'i' || c == 'c' || c == 'm')
            out.rebinds = out.rebinds || ruby_name_in(s, n, ruby_evaluators);
        if ((c == 'i' || c == 'p' || c == 'e') && next != ':') /* `include: x` is an option */
            out.mixes = out.mixes || ruby_name_in(s, n, mixers);
        out.declares = out.declares || ruby_name_in(s, n, declarators);
    }
    return out;
}

/* What the methods of a project do with a block or a class that they are given: a
 * caller of `name` sees it by the name alone. */
static void ruby_facts_method(RubyFacts *f, TSNode def, TSNode name) {
    RubyMentions m = ruby_mentions(f->source, ts_node_start_byte(def), ts_node_end_byte(def));
    const char *s = f->source + ts_node_start_byte(name);
    size_t n = ruby_node_len(name);
    if (!n || !ruby_name_char(s[0]))
        return;
    if (m.rebinds)
        ruby_facts_add(f, 'b', s, n);
    if (m.mixes)
        ruby_facts_add(f, 'n', s, n);
}

/* `def self.included(base)` and the other hooks run code on whoever mixes the
 * module in. One that only extends it leaves its instance side alone. What it tells
 * `base` to declare has names, as in `included do`. */
static void ruby_facts_hook(RubyFacts *f, TSNode def) {
    bool instance = false;
    TSNode *list = NULL;
    uint32_t n = ruby_named_children(f->arena, ts_node_child_by_field_name(def, "body", 4), &list);
    for (uint32_t i = 0; i < n; i++) {
        TSNode c = list[i];
        const char *k = ts_node_type(c);
        TSNode m =
            strcmp(k, "call") == 0 ? ts_node_child_by_field_name(c, "method", 6) : (TSNode){0};
        instance = instance || (strcmp(k, "comment") != 0 && strcmp(k, "super") != 0 &&
                                (ts_node_is_null(m) || !ruby_text_is(f->source, m, "extend")));
        TSNode base =
            ts_node_is_null(m) ? (TSNode){0} : ts_node_child_by_field_name(c, "receiver", 8);
        if (!ts_node_is_null(base) && strcmp(ts_node_type(base), "identifier") == 0 &&
            !ruby_text_is(f->source, m, "extend")) {
            bool given = f->given;
            f->given = true;
            f->base = base;
            ruby_facts_call(f, c, false, false, 1);
            f->base = (TSNode){0};
            f->given = given;
        }
    }
    if (instance)
        ruby_facts_add(f, 'h', "", 0);
    ruby_facts_add(f, 'H', "", 0);
}

/* The class-side method `name` of a body, when Ruby calls it by itself. Registering a
 * subclass is the common use of `inherited`, so that one counts only when it mentions a
 * way to give the subclass members. */
static void ruby_facts_callback(RubyFacts *f, TSNode def, TSNode name) {
    static const char *const hooks[] = {"included", "prepended", "extended", "append_features",
                                        NULL};
    if (ruby_text_in(f->source, name, hooks)) {
        ruby_facts_hook(f, def);
    } else if (ruby_text_is(f->source, name, "inherited")) {
        RubyMentions m = ruby_mentions(f->source, ts_node_start_byte(def), ts_node_end_byte(def));
        if (m.rebinds || m.mixes || m.declares)
            ruby_facts_add(f, 'y', "", 0);
    }
}

/* `before_action :load`, `after_save :touch_all`: the symbols name methods to
 * run, they declare none. */
static bool ruby_names_a_callback(const char *s, size_t len) {
    static const char *const starts[] = {"before_", "after_", "around_", "skip_", NULL};
    for (int i = 0; starts[i]; i++) {
        size_t n = strlen(starts[i]);
        if (len > n && memcmp(s, starts[i], n) == 0)
            return true;
    }
    return false;
}

/* `singleton_class` or `self.singleton_class`, or that of `*of` when it is given. */
static bool ruby_is_singleton_class(const char *source, TSNode node, TSNode *of) {
    if (strcmp(ts_node_type(node), "identifier") == 0)
        return !of && ruby_text_is(source, node, "singleton_class");
    if (strcmp(ts_node_type(node), "call") != 0)
        return false;
    TSNode meth = ts_node_child_by_field_name(node, "method", 6);
    TSNode recv = ts_node_child_by_field_name(node, "receiver", 8);
    if (ts_node_is_null(meth) || ts_node_is_null(recv) ||
        !ruby_text_is(source, meth, "singleton_class"))
        return false;
    if (!of)
        return strcmp(ts_node_type(recv), "self") == 0;
    *of = recv;
    return true;
}

/* One call statement of a class body, or of the top level of a file. */
static void ruby_facts_call(RubyFacts *f, TSNode call, bool class_side, bool in_block, int depth) {
    static const char *const declarators[] = {"attr_reader",
                                              "attr_accessor",
                                              "attr",
                                              "attr_internal",
                                              "delegate",
                                              "instance_delegate",
                                              "undef_method",
                                              "remove_method",
                                              "def_delegators",
                                              "def_instance_delegators",
                                              NULL};
    static const char *const both_sides[] = {"class_attribute",
                                             "mattr_accessor",
                                             "mattr_reader",
                                             "cattr_accessor",
                                             "cattr_reader",
                                             "config_accessor",
                                             NULL};
    static const char *const first_only[] = {"alias_method", "define_method", NULL};
    static const char *const senders[] = {"send", "public_send", "__send__", NULL};
    static const char *const neutral[] = {"private",         "public",
                                          "protected",       "private_class_method",
                                          "module_function", "private_constant",
                                          "require",         "require_relative",
                                          "autoload",        "attr_writer",
                                          "helper_method",   "rescue_from",
                                          "validate",        NULL};
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    TSNode block = ts_node_child_by_field_name(call, "block", 5);
    bool own = ts_node_is_null(recv) || strcmp(ts_node_type(recv), "self") == 0 ||
               (!ts_node_is_null(f->base) && ts_node_eq(recv, f->base));
    if (!own && ruby_is_singleton_class(f->source, recv, NULL)) {
        own = true; /* as in `class << self` */
        class_side = true;
    }
    TSNode target = recv;
    bool target_side = false; /* `Other.singleton_class.include(M)` */
    if (!own && ruby_is_singleton_class(f->source, recv, &target))
        target_side = true;
    bool outside = !own && ruby_is_constant(target);
    bool inst = !class_side || in_block; /* a block's self is not known: both sides */
    bool cls = class_side || in_block;
    if ((own || outside) && !ts_node_is_null(meth)) {
        const char *m = f->source + ts_node_start_byte(meth);
        size_t len = ruby_node_len(meth);
        TSNode *list = NULL;
        uint32_t n = ruby_named_children(f->arena, args, &list);
        bool sent = ruby_name_in(m, len, senders);
        if (sent && n) { /* `send(:define_method, :a) { }` */
            size_t name_len = 0;
            const char *name = ruby_literal_name(f->source, list[0], &name_len);
            sent = !name;
            m = name ? name : m;
            len = name ? name_len : len;
            list += name != NULL;
            n -= name != NULL;
        }
        bool inc = ruby_name_is(m, len, "include");
        bool pre = ruby_name_is(m, len, "prepend");
        bool ext = ruby_name_is(m, len, "extend");
        bool evaluates =
            sent || ruby_name_is(m, len, "eval") || ruby_name_in(m, len, ruby_evaluators);
        bool declares = ruby_name_in(m, len, declarators) || ruby_name_in(m, len, both_sides) ||
                        ruby_name_in(m, len, first_only);
        if (outside) {
            bool side = target_side || ext;
            char kind = pre ? (side ? 'q' : 'p') : side ? 'e' : 'i';
            for (uint32_t i = inc || pre || ext ? n : 0; i > 0; i--) {
                size_t module_len = 4;
                const char *module = "self";
                if (strcmp(ts_node_type(list[i - 1]), "self") != 0)
                    module = ruby_facts_constant(f, list[i - 1], &module_len);
                ruby_facts_outside(f, target, kind, module, module_len);
            }
            if (evaluates || declares) {
                ruby_facts_outside(f, target, '*', "?", 1);
                return; /* the block is about the other class */
            }
        } else if ((inc || pre || ext) && in_block) {
            ruby_facts_open(f, true, true);
        } else if (inc || pre || ext) {
            if (!class_side)
                ruby_facts_mixins(f, list, n, inc ? 'i' : pre ? 'p' : 'e');
            else if (!ext)
                ruby_facts_mixins(f, list, n, inc ? 'e' : 'q');
        } else if (ruby_name_in(m, len, declarators)) {
            ruby_facts_declared(f, list, n, inst, cls);
        } else if (ruby_name_in(m, len, both_sides)) {
            ruby_facts_declared(f, list, n, true, true);
        } else if (ruby_name_in(m, len, first_only)) {
            ruby_facts_declared(f, list, n ? 1 : 0, inst, cls);
            return; /* the block is the method's body */
        } else if (evaluates) {
            if (sent || ts_node_is_null(block))
                ruby_facts_open(f, true, true);
        } else if (ruby_name_is(m, len, "included") || ruby_name_is(m, len, "prepended")) {
            bool given = f->given;
            ruby_facts_add(f, 'H', "", 0);
            f->given = true;
            if (ts_node_is_null(block))
                ruby_facts_add(f, 'h', "", 0);
            else
                ruby_body_scan(f, block, class_side, false, depth + 1);
            f->given = given;
            return;
        } else if (ruby_name_is(m, len, "class_methods")) {
            ruby_facts_add(f, 'H', "", 0);
            return;
        } else if (!ruby_name_in(m, len, neutral) && !ruby_names_a_callback(m, len)) {
            ruby_facts_mentioned(f, list, n, 0);
            if (len && ruby_name_char(m[0])) /* `plugin Mod`, `acts!` */
                ruby_facts_add(f, 'u', m, len);
        } else if (ruby_name_is(m, len, "module_function")) {
            ruby_facts_open(f, false, true);
        }
        if (own && !ts_node_is_null(args))
            ruby_body_scan(f, args, class_side, in_block, depth + 1); /* `private def m` */
    }
    if (!ts_node_is_null(block) && !f->guest) {
        TSNode names = f->names;
        f->names = !ts_node_is_null(recv) && ruby_is_list(recv) && !ts_node_is_null(meth) &&
                           ruby_text_is(f->source, meth, "each")
                       ? recv
                       : (TSNode){0};
        ruby_body_scan(f, block, class_side, true, depth + 1);
        f->names = names;
    }
}

/* A `def` of a class body: the name, where the graph has no node for it. */
static void ruby_facts_def(RubyFacts *f, TSNode def, TSNode name, bool class_side, bool in_block,
                           bool in_args) {
    const char *s = f->source + ts_node_start_byte(name);
    size_t n = ruby_node_len(name);
    ruby_facts_method(f, def, name);
    if (strcmp(ts_node_type(def), "singleton_method") == 0) {
        ruby_facts_callback(f, def, name);
        if (in_block || f->given || f->maybe || in_args)
            ruby_facts_name(f, 'D', s, n);
        return;
    }
    if (class_side)
        ruby_facts_callback(f, def, name);
    if (in_block || class_side || f->given) {
        ruby_facts_name(f, 'D', s, n);
        if (in_block)
            ruby_facts_name(f, 'd', s, n);
    } else if (f->maybe || in_args) { /* `private def m` has no node */
        ruby_facts_name(f, 'd', s, n);
    }
}

/* The statements below `scope`, in source order, not inside a nested class,
 * module or method. */
static void ruby_body_scan(RubyFacts *f, TSNode scope, bool class_side, bool in_block, int depth) {
    if (depth > RUBY_BODY_MAX_DEPTH) {
        ruby_facts_open(f, true, true);
        return;
    }
    bool in_args = strcmp(ts_node_type(scope), "argument_list") == 0;
    TSTreeCursor cur = ts_tree_cursor_new(scope);
    for (bool ok = ts_tree_cursor_goto_first_child(&cur); ok;
         ok = ts_tree_cursor_goto_next_sibling(&cur)) {
        TSNode c = ts_tree_cursor_current_node(&cur);
        const char *k = ts_node_type(c);
        const char *field = ts_tree_cursor_current_field_name(&cur);
        if (!ts_node_is_named(c) || (field && strcmp(field, "condition") == 0))
            continue;
        TSNode name = ts_node_child_by_field_name(c, "name", 4);
        if (strcmp(k, "method") == 0 || strcmp(k, "singleton_method") == 0) {
            if (!ts_node_is_null(name))
                ruby_facts_def(f, c, name, class_side, in_block, in_args);
        } else if (strcmp(k, "module") == 0) {
            if (!ts_node_is_null(name) && ruby_text_is(f->source, name, "ClassMethods"))
                ruby_facts_add(f, 'H', "", 0);
        } else if (strcmp(k, "singleton_class") == 0) {
            TSNode value = ts_node_child_by_field_name(c, "value", 5);
            if (!ts_node_is_null(value) && strcmp(ts_node_type(value), "self") == 0) {
                TSNode body = ts_node_child_by_field_name(c, "body", 4);
                ruby_body_scan(f, ts_node_is_null(body) ? c : body, true, in_block, depth + 1);
            }
        } else if (strcmp(k, "alias") == 0) {
            if (!ts_node_is_null(name))
                ruby_facts_name(f, class_side ? 'D' : 'd', f->source + ts_node_start_byte(name),
                                ruby_node_len(name));
        } else if (strcmp(k, "undef") == 0) {
            TSNode *list = NULL;
            uint32_t n = ruby_named_children(f->arena, c, &list);
            for (uint32_t i = 0; i < n; i++)
                ruby_facts_name(f, class_side ? 'D' : 'd', f->source + ts_node_start_byte(list[i]),
                                ruby_node_len(list[i]));
        } else if (strcmp(k, "call") == 0) {
            ruby_facts_call(f, c, class_side, in_block, depth);
        } else if (strcmp(k, "identifier") == 0) {
            if (ruby_text_is(f->source, c, "module_function"))
                ruby_facts_open(f, false, true);
            else if (!in_args) /* `acts_as_list` */
                ruby_facts_name(f, 'u', f->source + ts_node_start_byte(c), ruby_node_len(c));
        } else if (strcmp(k, "class") != 0 && strcmp(k, "assignment") != 0 &&
                   strcmp(k, "lambda") != 0 && strcmp(k, "string") != 0 &&
                   strcmp(k, "comment") != 0) {
            bool maybe = f->maybe;
            f->maybe = true;
            ruby_body_scan(f, c, class_side, in_block, depth + 1);
            f->maybe = maybe;
        }
    }
    ts_tree_cursor_delete(&cur);
}

const char *cbm_ruby_body_facts(CBMArena *arena, TSNode decl, const char *source) {
    RubyFacts f = {.arena = arena, .source = source};
    TSNode body = ts_node_child_by_field_name(decl, "body", 4);
    if (!ts_node_is_null(body))
        ruby_body_scan(&f, body, false, false, 0);
    if (f.lost)
        return "x:|X:|h:|H:|i:?|e:?";
    return f.len ? f.buf : NULL;
}

const char *cbm_ruby_file_facts(CBMArena *arena, TSNode root, const char *source,
                                const char *module_qn) {
    RubyFacts f = {.arena = arena, .source = source, .file = true};
    (void)ruby_program_place(arena, module_qn, &f.guest);
    ruby_body_scan(&f, root, false, false, 0);
    return f.len ? f.buf : NULL;
}

/* ── table growth helpers ───────────────────────────────────────── */

static RubyClassInfo *ruby_add_class(RubyLSPContext *ctx, const char *path, const char *qn,
                                     bool is_module) {
    if (!ctx || !path || !qn)
        return NULL;
    /* Reopened class/module: reuse the existing record. Keyed on the
     * extractor QN, so `module A; class B` and `class A::B` in one file each
     * keep their own spelling (constant lookup returns whichever was
     * declared first; a miss on the other fails closed at the join). */
    for (int i = 0; i < ctx->class_count; i++) {
        if (strcmp(ctx->classes[i].qn, qn) == 0)
            return &ctx->classes[i];
    }
    if (ctx->class_count >= ctx->class_cap) {
        int newcap = ctx->class_cap ? ctx->class_cap * 2 : 8;
        RubyClassInfo *nc =
            (RubyClassInfo *)cbm_arena_alloc(ctx->arena, (size_t)newcap * sizeof(RubyClassInfo));
        if (!nc)
            return NULL;
        for (int i = 0; i < ctx->class_count; i++)
            nc[i] = ctx->classes[i];
        ctx->classes = nc;
        ctx->class_cap = newcap;
    }
    RubyClassInfo *ci = &ctx->classes[ctx->class_count++];
    memset(ci, 0, sizeof(*ci));
    ci->path = cbm_arena_strdup(ctx->arena, path);
    ci->qn = cbm_arena_strdup(ctx->arena, qn);
    ci->is_module = is_module;
    return ci;
}

static void ruby_add_mixin(RubyLSPContext *ctx, const char *owner_qn, const char *module_ref,
                           RubyMixinKind kind) {
    if (!ctx || !owner_qn || !module_ref)
        return;
    if (ctx->mixin_count >= ctx->mixin_cap) {
        int newcap = ctx->mixin_cap ? ctx->mixin_cap * 2 : 8;
        RubyMixinInfo *nm =
            (RubyMixinInfo *)cbm_arena_alloc(ctx->arena, (size_t)newcap * sizeof(RubyMixinInfo));
        if (!nm)
            return;
        for (int i = 0; i < ctx->mixin_count; i++)
            nm[i] = ctx->mixins[i];
        ctx->mixins = nm;
        ctx->mixin_cap = newcap;
    }
    RubyMixinInfo *mi = &ctx->mixins[ctx->mixin_count++];
    memset(mi, 0, sizeof(*mi));
    mi->owner_qn = cbm_arena_strdup(ctx->arena, owner_qn);
    mi->module_ref = cbm_arena_strdup(ctx->arena, module_ref);
    mi->kind = kind;
}

/* Find-or-create the (class, @ivar) record. `type_qn` may be NULL when the
 * caller only wants to latch a conflict on a name never typed. */
static RubyIvarInfo *ruby_ivar_slot(RubyLSPContext *ctx, const char *class_qn,
                                    const char *ivar_name) {
    for (int i = 0; i < ctx->ivar_count; i++) {
        RubyIvarInfo *iv = &ctx->ivars[i];
        if (strcmp(iv->class_qn, class_qn) == 0 && strcmp(iv->ivar_name, ivar_name) == 0)
            return iv;
    }
    if (ctx->ivar_count >= ctx->ivar_cap) {
        int newcap = ctx->ivar_cap ? ctx->ivar_cap * 2 : 8;
        RubyIvarInfo *ni =
            (RubyIvarInfo *)cbm_arena_alloc(ctx->arena, (size_t)newcap * sizeof(RubyIvarInfo));
        if (!ni)
            return NULL;
        for (int i = 0; i < ctx->ivar_count; i++)
            ni[i] = ctx->ivars[i];
        ctx->ivars = ni;
        ctx->ivar_cap = newcap;
    }
    RubyIvarInfo *iv = &ctx->ivars[ctx->ivar_count++];
    memset(iv, 0, sizeof(*iv));
    iv->class_qn = cbm_arena_strdup(ctx->arena, class_qn);
    iv->ivar_name = cbm_arena_strdup(ctx->arena, ivar_name);
    return iv;
}

/* Record `@x = <type_qn>` (a resolved constructor). A second, different
 * type latches the conflict. */
static void ruby_add_ivar(RubyLSPContext *ctx, const char *class_qn, const char *ivar_name,
                          const char *type_qn) {
    if (!ctx || !class_qn || !ivar_name || !type_qn)
        return;
    RubyIvarInfo *iv = ruby_ivar_slot(ctx, class_qn, ivar_name);
    if (!iv)
        return;
    if (!iv->type_qn)
        iv->type_qn = cbm_arena_strdup(ctx->arena, type_qn);
    else if (strcmp(iv->type_qn, type_qn) != 0)
        iv->conflicted = true; /* disagreeing assignments — no type */
}

/* Latch `@x` as untypable: some write to it was not a resolved constructor
 * (or `nil`). Lookup then returns nothing regardless of other assignments —
 * the zero-edge guarantee beats a coin-flip type. */
static void ruby_ivar_mark_conflict(RubyLSPContext *ctx, const char *class_qn,
                                    const char *ivar_name) {
    if (!ctx || !class_qn || !ivar_name)
        return;
    RubyIvarInfo *iv = ruby_ivar_slot(ctx, class_qn, ivar_name);
    if (iv)
        iv->conflicted = true;
}

static const char *ruby_ivar_type(RubyLSPContext *ctx, const char *class_qn,
                                  const char *ivar_name) {
    if (!ctx || !class_qn || !ivar_name)
        return NULL;
    for (int i = 0; i < ctx->ivar_count; i++) {
        RubyIvarInfo *iv = &ctx->ivars[i];
        if (!iv->conflicted && iv->type_qn && strcmp(iv->class_qn, class_qn) == 0 &&
            strcmp(iv->ivar_name, ivar_name) == 0)
            return iv->type_qn;
    }
    return NULL;
}

/* ── shared (project-wide) class table ──────────────────────────── */

static unsigned ruby_hash(const char *s) {
    unsigned h = 2166136261u;
    for (; *s; s++)
        h = (h ^ (unsigned char)*s) * 16777619u;
    return h;
}

static unsigned ruby_hash_root_path(const char *root, const char *path) {
    unsigned h = 2166136261u;
    for (const char *s = root; *s; s++)
        h = (h ^ (unsigned char)*s) * 16777619u;
    h = (h ^ 0x1fu) * 16777619u;
    for (const char *s = path; *s; s++)
        h = (h ^ (unsigned char)*s) * 16777619u;
    return h;
}

/* Package root of a file, from its module QN ("proj.activemodel.test.models.
 * topic"): the QN prefix before the first directory named lib, app, test or
 * spec ("proj.activemodel"). "" when no such directory exists or it sits
 * directly under the project, so a single-package repository has one root.
 * Derived from the QN alone, so a full build and the incremental route (which
 * has only persisted defs) agree, with no file system access. */
static const char *ruby_package_root(CBMArena *a, const char *module_qn) {
    if (!module_qn)
        return "";
    const char *p = strchr(module_qn, '.'); /* skip the project segment */
    while (p) {
        const char *seg = p + 1;
        const char *end = strchr(seg, '.');
        if (!end)
            break; /* the last segment is the file, not a directory */
        size_t n = (size_t)(end - seg);
        bool marker =
            (n == 3 && strncmp(seg, "lib", 3) == 0) || (n == 3 && strncmp(seg, "app", 3) == 0) ||
            (n == 4 && strncmp(seg, "test", 4) == 0) || (n == 4 && strncmp(seg, "spec", 4) == 0);
        if (marker)
            return p == strchr(module_qn, '.')
                       ? ""
                       : cbm_arena_strndup(a, module_qn, (size_t)(p - module_qn));
        p = end;
    }
    return "";
}

/* Probe the QN index. */
static const RubyClassInfo *ruby_shared_find(const CBMRubyCrossRegistry *sh, const int *slots,
                                             const char *qn) {
    if (!sh || !slots || !qn)
        return NULL;
    unsigned i = ruby_hash(qn) & sh->slot_mask;
    while (slots[i]) {
        CBM_LSP_WORK(1);
        const RubyClassInfo *c = &sh->classes[slots[i] - 1];
        if (strcmp(c->qn, qn) == 0)
            return c;
        i = (i + 1) & sh->slot_mask;
    }
    return NULL;
}

/* The group head declared in `root` for `path`, or NULL. */
static const RubyClassInfo *ruby_shared_find_root_path(const CBMRubyCrossRegistry *sh,
                                                       const char *root, const char *path) {
    if (!sh || !sh->by_path)
        return NULL;
    unsigned i = ruby_hash_root_path(root, path) & sh->slot_mask;
    while (sh->by_path[i]) {
        CBM_LSP_WORK(1);
        const RubyClassInfo *c = &sh->classes[sh->by_path[i] - 1];
        if (strcmp(c->root, root) == 0 && strcmp(c->path, path) == 0)
            return c;
        i = (i + 1) & sh->slot_mask;
    }
    return NULL;
}

/* First package head for this path, carrying the cross-root lookup summary. */
static const RubyClassInfo *ruby_shared_find_path(const CBMRubyCrossRegistry *sh,
                                                  const char *path) {
    if (!sh || !sh->by_pp)
        return NULL;
    unsigned i = ruby_hash(path) & sh->slot_mask;
    while (sh->by_pp[i]) {
        CBM_LSP_WORK(1);
        const RubyClassInfo *c = &sh->classes[sh->by_pp[i] - 1];
        if (strcmp(c->path, path) == 0)
            return c;
        i = (i + 1) & sh->slot_mask;
    }
    return NULL;
}

/* This file's own declaration of a class wins; otherwise the project table.
 * The own-file scan is bounded by the file, the shared probe is O(1). */
static const RubyClassInfo *ruby_class_by_qn(RubyLSPContext *ctx, const char *qn) {
    if (!qn)
        return NULL;
    for (int i = 0; i < ctx->class_count; i++) {
        if (strcmp(ctx->classes[i].qn, qn) == 0)
            return &ctx->classes[i];
    }
    return ruby_shared_find(ctx->shared, ctx->shared ? ctx->shared->by_qn : NULL, qn);
}

/* The merged record for a class of the project table: the group head holding
 * every reopening's methods and the superclass. NULL when `qn` is not in it. */
static const RubyClassInfo *ruby_shared_head(const CBMRubyCrossRegistry *sh, const char *qn) {
    const RubyClassInfo *c = ruby_shared_find(sh, sh ? sh->by_qn : NULL, qn);
    return c && c->group_head ? &sh->classes[c->group_head - 1] : NULL;
}

/* The defining package backs a partial record without importing the patch
 * into callers in other packages. */
static const RubyClassInfo *ruby_reopening_backup(const CBMRubyCrossRegistry *sh,
                                                  const RubyClassInfo *head) {
    if (!head || head->defining_head <= 0 || head->defining_head == head->group_head)
        return NULL;
    return &sh->classes[head->defining_head - 1];
}

/* The entry whose superclass applies to `qn`. A file that reopens a class
 * without `< Base` has an own entry with no superclass, so the merged record
 * backs it up: inherited methods and the model checks keep working there. */
static const RubyClassInfo *ruby_effective_class(RubyLSPContext *ctx, const char *qn) {
    const RubyClassInfo *ci = ruby_class_by_qn(ctx, qn);
    if (ci && ci->superclass_ref)
        return ci;
    const RubyClassInfo *head = ruby_shared_head(ctx->shared, qn);
    const RubyClassInfo *backup = ruby_reopening_backup(ctx->shared, head);
    if (backup)
        return backup;
    return head ? head : ci;
}

/* Conventional Rails superclasses for stdlib-seeded types the class table
 * does not carry (per-file extraction cannot see app/models/
 * application_record.rb from another file; the convention is fixed). */
static const char *ruby_stdlib_superclass(const char *qn) {
    if (!qn)
        return NULL;
    if (strcmp(qn, "ApplicationRecord") == 0)
        return "ActiveRecord.Base";
    if (strcmp(qn, "ApplicationController") == 0)
        return "ActionController.Base";
    if (strcmp(qn, "ApplicationJob") == 0)
        return "ActiveJob.Base";
    if (strcmp(qn, "ApplicationMailer") == 0)
        return "ActionMailer.Base";
    return NULL;
}

/* Superclass QN of a class: table entry first, then the conventional
 * stdlib chain above. */
static const char *ruby_superclass_qn(RubyLSPContext *ctx, const char *class_qn) {
    const RubyClassInfo *ci = ruby_effective_class(ctx, class_qn);
    if (ci)
        return ci->superclass_qn;
    return ruby_stdlib_superclass(class_qn);
}

/* ── constant resolution ────────────────────────────────────────── */

/* Class-table probe by dotted path: this file first, then the project.
 * *ambiguous is set when the project declares `path` under several package
 * roots, none of them the caller's: the constant exists, so Ruby would bind
 * it here and the caller must not fall through to an outer one. */
static const char *ruby_class_qn_by_path(RubyLSPContext *ctx, const char *path, bool *ambiguous) {
    *ambiguous = false;
    for (int i = 0; i < ctx->class_count; i++) {
        if (strcmp(ctx->classes[i].path, path) == 0)
            return ctx->classes[i].qn;
    }
    /* The caller's own package root wins. Failing that, a constant declared
     * in one root resolves there. Several roots require a unique defining root. */
    const CBMRubyCrossRegistry *sh = ctx->shared;
    const RubyClassInfo *c =
        ruby_shared_find_root_path(sh, ctx->caller_root ? ctx->caller_root : "", path);
    if (c)
        return c->qn;
    c = ruby_shared_find_path(sh, path);
    if (c && c->multiple_roots) {
        if (c->defining_head > 0)
            return sh->classes[c->defining_head - 1].qn;
        *ambiguous = true;
        return NULL;
    }
    return c ? c->qn : NULL;
}

const char *ruby_resolve_constant(RubyLSPContext *ctx, const char *path) {
    if (!ctx || !path || !path[0])
        return NULL;
    /* Lexical nesting probe, innermost frame first — Ruby's constant lookup
     * order. The nesting string holds one RAW frame per declaration joined
     * by '.', so stripping at the last '.' drops exactly one frame: inside
     * `module M; class A::B` (nesting "M.A::B") the probes are "M.A.B.path",
     * "M.path", "path" — never "M.A.path", because `class A::B` does not
     * open A's scope. */
    const char *nest = ctx->nesting ? ctx->nesting : "";
    if (path[0] == '.') { /* `::Foo` */
        path++;
        nest = "";
    }
    char prefix[512];
    size_t nlen = strlen(nest);
    if (nlen < sizeof(prefix)) {
        memcpy(prefix, nest, nlen + 1);
        while (prefix[0]) {
            const char *cand = ruby_declared_path(
                cbm_arena_sprintf(ctx->arena, "%s.%s", ruby_dotted(ctx->arena, prefix), path));
            bool ambiguous = false;
            const char *qn = ruby_class_qn_by_path(ctx, cand, &ambiguous);
            if (qn)
                return qn;
            if (ambiguous)
                return NULL; /* declared here in several other roots: fail closed */
            char *last_dot = strrchr(prefix, '.');
            if (last_dot)
                *last_dot = '\0';
            else
                prefix[0] = '\0';
        }
    }
    bool ambiguous = false;
    const char *qn = ruby_class_qn_by_path(ctx, path, &ambiguous);
    if (qn)
        return qn;
    /* Stdlib types are keyed by their dotted bare path. A top-level constant
     * several roots declare and stdlib also has is a reopening of that one
     * global class (`class String` patched in two gems), so stdlib still
     * answers; without a stdlib type an ambiguous constant stays unresolved. */
    (void)ambiguous;
    const CBMRegisteredType *t = cbm_registry_lookup_type(ctx->registry, path);
    if (t)
        return t->qualified_name;
    return NULL;
}

/* ── method lookup (Ruby MRO approximation) ─────────────────────── */

/* Depth cap shared by the instance/singleton lookup walks. */
#define RUBY_LOOKUP_MAX_DEPTH CBM_LSP_MAX_LOOKUP_DEPTH

/* Own method of one exact class (no ancestry walk), instance or singleton
 * ("<qn>.self" receiver key). Against the project table every reopening's
 * methods are registered under the merged record's QN, so a class reopened in
 * any number of files is still one probe. */
static const CBMRegisteredFunc *ruby_own_method(RubyLSPContext *ctx, const char *class_qn,
                                                const char *method_name, bool singleton) {
    const RubyClassInfo *head = ruby_shared_head(ctx->shared, class_qn);
    const char *owner = head ? head->qn : class_qn;
    const char *key = singleton ? cbm_arena_sprintf(ctx->arena, "%s.self", owner) : owner;
    return cbm_registry_lookup_method(ctx->registry, key, method_name);
}

static const CBMRegisteredFunc *ruby_own_instance_method(RubyLSPContext *ctx, const char *class_qn,
                                                         const char *method_name) {
    return ruby_own_method(ctx, class_qn, method_name, false);
}

static const CBMRegisteredFunc *ruby_own_singleton_method(RubyLSPContext *ctx, const char *class_qn,
                                                          const char *method_name) {
    return ruby_own_method(ctx, class_qn, method_name, true);
}

/* Fail-closed ancestry. Every lookup below carries a `blocked` flag that is
 * set the moment the walk meets an ancestor it cannot see: a mixin whose
 * module did not resolve, or a superclass reference that did not resolve.
 * An unseen ancestor may define (or, for a prepend, shadow) the method, so
 * from that point on no hit is trustworthy and callers must emit nothing —
 * including NOT falling through to a same-named top-level def or to the
 * Object typing fallback. Hits found BEFORE the unseen ancestor in Ruby's
 * lookup order are still returned.
 *
 * Each lookup is one walk: the `blocked` flag plus a visit stamp. Ruby
 * linearizes ancestors, so a module reached a second time in one walk
 * (`prepend M; include M`, two includes sharing a module) was already
 * searched and missed: a hit or a block would have ended the walk. Skipping
 * the repeat keeps a lookup linear in the ancestors it can see; without it
 * every module that both prepends and includes the next one doubles the
 * paths per level. */
typedef struct {
    bool blocked;
    unsigned int stamp;
} RubyLookupWalk;

typedef struct RubySharedMark {
    int index; /* shared class index + 1; 0 = empty slot */
    unsigned int seen_instance;
    unsigned int seen_singleton;
    /* Word lookup: the finished order of this class or module on the instance
     * and the class side, whether it is being built, and the place it has in
     * the order `order_stamp` names. */
    struct RubyOrder *order[2];
    bool order_open;
    bool place_before;
    unsigned int order_stamp;
    int place;
} RubySharedMark;

static RubyLookupWalk ruby_walk_begin(RubyLSPContext *ctx) {
    if (++ctx->lookup_stamp == 0) {
        /* Wrapped: clear every mark so no class looks visited. */
        for (int i = 0; i < ctx->class_count; i++) {
            ctx->classes[i].seen_instance = 0;
            ctx->classes[i].seen_singleton = 0;
        }
        for (int i = 0; i < ctx->shared_mark_cap; i++) {
            ctx->shared_marks[i].seen_instance = 0;
            ctx->shared_marks[i].seen_singleton = 0;
        }
        ctx->lookup_stamp = 1;
    }
    RubyLookupWalk w = {false, ctx->lookup_stamp};
    return w;
}

static unsigned ruby_mark_slot(int index, int cap) {
    return ((unsigned)index * 2654435761u) & (unsigned)(cap - 1);
}

/* The mark pair for shared entry `index` (0-based), inserting it on first
 * touch. NULL only when the arena is exhausted. */
static RubySharedMark *ruby_shared_mark(RubyLSPContext *ctx, int index) {
    if ((ctx->shared_mark_count + 1) * 2 > ctx->shared_mark_cap) {
        int newcap = ctx->shared_mark_cap ? ctx->shared_mark_cap * 2 : 16;
        RubySharedMark *nm =
            (RubySharedMark *)cbm_arena_alloc(ctx->arena, (size_t)newcap * sizeof(RubySharedMark));
        if (!nm)
            return NULL;
        memset(nm, 0, (size_t)newcap * sizeof(RubySharedMark));
        for (int i = 0; i < ctx->shared_mark_cap; i++) {
            if (!ctx->shared_marks[i].index)
                continue;
            unsigned j = ruby_mark_slot(ctx->shared_marks[i].index, newcap);
            while (nm[j].index)
                j = (j + 1) & (unsigned)(newcap - 1);
            nm[j] = ctx->shared_marks[i];
        }
        ctx->shared_marks = nm;
        ctx->shared_mark_cap = newcap;
    }
    unsigned j = ruby_mark_slot(index + 1, ctx->shared_mark_cap);
    while (ctx->shared_marks[j].index) {
        if (ctx->shared_marks[j].index == index + 1)
            return &ctx->shared_marks[j];
        j = (j + 1) & (unsigned)(ctx->shared_mark_cap - 1);
    }
    ctx->shared_marks[j].index = index + 1;
    ctx->shared_mark_count++;
    return &ctx->shared_marks[j];
}

/* Marks `class_qn` searched on one side (instance or singleton) in this walk;
 * true when it already was. This file's own entries carry their marks inline;
 * entries of the shared table are read-only, so theirs live in the per-file
 * hash. A type in neither (a stdlib type) has nothing to expand and is never
 * a repeat. */
static bool ruby_walk_seen(RubyLSPContext *ctx, RubyLookupWalk *w, const char *class_qn,
                           bool singleton) {
    unsigned int *mark = NULL;
    for (int i = 0; i < ctx->class_count && !mark; i++) {
        if (strcmp(ctx->classes[i].qn, class_qn) == 0)
            mark = singleton ? &ctx->classes[i].seen_singleton : &ctx->classes[i].seen_instance;
    }
    if (!mark) {
        const CBMRubyCrossRegistry *sh = ctx->shared;
        const RubyClassInfo *c = ruby_shared_find(sh, sh ? sh->by_qn : NULL, class_qn);
        if (!c)
            return false;
        RubySharedMark *m = ruby_shared_mark(ctx, (int)(c - sh->classes));
        if (!m)
            return false;
        mark = singleton ? &m->seen_singleton : &m->seen_instance;
    }
    if (*mark == w->stamp)
        return true;
    *mark = w->stamp;
    return false;
}

static const CBMRegisteredFunc *ruby_lookup_instance_method_depth(RubyLSPContext *ctx,
                                                                  const char *class_qn,
                                                                  const char *method_name,
                                                                  int depth, RubyLookupWalk *w);

/* True when the class declares a superclass the finalize step could not
 * resolve (stdlib-seeded conventions like ApplicationRecord DO resolve). */
static bool ruby_superclass_unresolved(RubyLSPContext *ctx, const char *class_qn) {
    const RubyClassInfo *ci = ruby_effective_class(ctx, class_qn);
    return ci && ci->superclass_ref && !ci->superclass_qn;
}

/* Search a mixin kind on `owner_qn` (most recent first — later mixins win),
 * recursing into each module's own include chain. An UNRESOLVED mixin met
 * before any hit blocks the walk. */
static const CBMRegisteredFunc *ruby_lookup_in_mixins(RubyLSPContext *ctx, const char *owner_qn,
                                                      RubyMixinKind kind, const char *method_name,
                                                      int depth, RubyLookupWalk *w) {
    for (int i = ctx->mixin_count - 1; i >= 0; i--) {
        RubyMixinInfo *mi = &ctx->mixins[i];
        if (mi->kind != kind || strcmp(mi->owner_qn, owner_qn) != 0)
            continue;
        if (!mi->module_qn) {
            w->blocked = true; /* unseen module — it may define/shadow the method */
            return NULL;
        }
        const CBMRegisteredFunc *f =
            ruby_lookup_instance_method_depth(ctx, mi->module_qn, method_name, depth + 1, w);
        if (f || w->blocked)
            return f;
    }
    /* A class reopened in other files: those files' mixins are in the merged
     * record, so a module one of them includes still shadows the superclass. */
    const CBMRubyCrossRegistry *sh = ctx->shared;
    const RubyClassInfo *head = ruby_shared_head(sh, owner_qn);
    for (int i = head ? head->mixin_n - 1 : -1; i >= 0; i--) {
        const RubyMixinInfo *mi = &sh->mixins[head->mixin_start + i];
        if (mi->kind != kind)
            continue;
        if (!mi->module_qn) {
            w->blocked = true;
            return NULL;
        }
        const CBMRegisteredFunc *f =
            ruby_lookup_instance_method_depth(ctx, mi->module_qn, method_name, depth + 1, w);
        if (f || w->blocked)
            return f;
    }
    return NULL;
}

/* One record of a class: prepends (an unresolved one blocks even an own-method
 * hit), own methods, includes (an unresolved one stops before the superclass). */
static const CBMRegisteredFunc *ruby_lookup_instance_record(RubyLSPContext *ctx, const char *qn,
                                                            const char *method_name, int depth,
                                                            RubyLookupWalk *w) {
    const CBMRegisteredFunc *f =
        ruby_lookup_in_mixins(ctx, qn, RUBY_MIXIN_PREPEND, method_name, depth, w);
    if (f || w->blocked)
        return f;
    f = ruby_own_instance_method(ctx, qn, method_name);
    if (f)
        return f;
    return ruby_lookup_in_mixins(ctx, qn, RUBY_MIXIN_INCLUDE, method_name, depth, w);
}

static const CBMRegisteredFunc *ruby_lookup_instance_method_depth(RubyLSPContext *ctx,
                                                                  const char *class_qn,
                                                                  const char *method_name,
                                                                  int depth, RubyLookupWalk *w) {
    if (!ctx || !class_qn || !method_name || depth > RUBY_LOOKUP_MAX_DEPTH)
        return NULL;
    CBM_LSP_WORK(1);
    if (ruby_walk_seen(ctx, w, class_qn, false))
        return NULL; /* searched earlier in this walk: a repeat can only miss */
    /* A reopening's own record first, all of it, then the record of the
     * package that defines the class: an own include must not lose to the
     * other package's method, nor an own method to its prepend. */
    const CBMRegisteredFunc *f = ruby_lookup_instance_record(ctx, class_qn, method_name, depth, w);
    if (f || w->blocked)
        return f;
    const RubyClassInfo *backup =
        ruby_reopening_backup(ctx->shared, ruby_shared_head(ctx->shared, class_qn));
    if (backup) {
        f = ruby_lookup_instance_record(ctx, backup->qn, method_name, depth, w);
        if (f || w->blocked)
            return f;
    }
    if (ruby_superclass_unresolved(ctx, class_qn)) {
        w->blocked = true;
        return NULL;
    }
    const char *sup = ruby_superclass_qn(ctx, class_qn);
    if (sup && strcmp(sup, class_qn) != 0)
        return ruby_lookup_instance_method_depth(ctx, sup, method_name, depth + 1, w);
    return NULL;
}

/* Instance lookup with the universal-receiver typing fallback. Skipped when
 * the ancestry is blocked: nothing below the unseen ancestor is trustworthy. */
static const CBMRegisteredFunc *ruby_lookup_instance_method_b(RubyLSPContext *ctx,
                                                              const char *class_qn,
                                                              const char *method_name,
                                                              RubyLookupWalk *w) {
    const CBMRegisteredFunc *f =
        ruby_lookup_instance_method_depth(ctx, class_qn, method_name, 0, w);
    if (f || w->blocked)
        return f;
    /* Universal receiver fallback (Object / ActiveSupport predicates) —
     * typing only; Object methods are stdlib entries, never project defs. */
    if (class_qn && strcmp(class_qn, "Object") != 0)
        return cbm_registry_lookup_method(ctx->registry, "Object", method_name);
    return NULL;
}

const CBMRegisteredFunc *ruby_lookup_instance_method(RubyLSPContext *ctx, const char *class_qn,
                                                     const char *method_name) {
    if (!ctx)
        return NULL;
    RubyLookupWalk w = ruby_walk_begin(ctx);
    return ruby_lookup_instance_method_b(ctx, class_qn, method_name, &w);
}

static const CBMRegisteredFunc *ruby_lookup_singleton_method_depth(RubyLSPContext *ctx,
                                                                   const char *class_qn,
                                                                   const char *method_name,
                                                                   int depth, RubyLookupWalk *w) {
    if (!ctx || !class_qn || !method_name || depth > RUBY_LOOKUP_MAX_DEPTH)
        return NULL;
    CBM_LSP_WORK(1);
    if (ruby_walk_seen(ctx, w, class_qn, true))
        return NULL; /* searched earlier in this walk: a repeat can only miss */
    const RubyClassInfo *backup =
        ruby_reopening_backup(ctx->shared, ruby_shared_head(ctx->shared, class_qn));
    const char *records[] = {class_qn, backup ? backup->qn : NULL};
    for (int r = 0; r < 2 && records[r]; r++) {
        const CBMRegisteredFunc *f = ruby_own_singleton_method(ctx, records[r], method_name);
        if (f)
            return f;
        /* `extend Mod` adds Mod's instance methods class-side. */
        f = ruby_lookup_in_mixins(ctx, records[r], RUBY_MIXIN_EXTEND, method_name, depth, w);
        if (f || w->blocked)
            return f;
    }
    if (ruby_superclass_unresolved(ctx, class_qn)) {
        w->blocked = true;
        return NULL;
    }
    const char *sup = ruby_superclass_qn(ctx, class_qn);
    if (sup && strcmp(sup, class_qn) != 0)
        return ruby_lookup_singleton_method_depth(ctx, sup, method_name, depth + 1, w);
    return NULL;
}

const CBMRegisteredFunc *ruby_lookup_singleton_method(RubyLSPContext *ctx, const char *class_qn,
                                                      const char *method_name) {
    if (!ctx)
        return NULL;
    RubyLookupWalk w = ruby_walk_begin(ctx);
    return ruby_lookup_singleton_method_depth(ctx, class_qn, method_name, 0, &w);
}

/* ── ActiveRecord model detection (typing special case) ─────────── */

/* Whether the finder rule (`User.find` -> User, relation chains keep the
 * model) also fires for a model declared in ANOTHER file, which is the usual
 * Rails layout. Off for now, so the rule keeps to models declared in the file
 * being resolved and nothing else changes. Across files it mostly meets
 * relation chains, and `Model.where(...).m` reaches the relation or the
 * model's class methods in Ruby, never an instance method `m`; a judged sample
 * of the cross-file edges came in below the 95% precision bar. Turn it on once
 * relations are typed apart from records. */
static bool ruby_ar_finder_cross_file = false;

#ifdef CBM_ENABLE_TEST_SEAMS
bool cbm_ruby_set_ar_finder_cross_file(bool on) {
    bool prev = ruby_ar_finder_cross_file;
    ruby_ar_finder_cross_file = on;
    return prev;
}
#endif

static bool ruby_class_declared_here(const RubyLSPContext *ctx, const char *qn) {
    for (int i = 0; i < ctx->class_count; i++) {
        if (strcmp(ctx->classes[i].qn, qn) == 0)
            return true;
    }
    return false;
}

/* True when class_qn's superclass chain reaches ActiveRecord::Base (or the
 * conventional ApplicationRecord intermediary, which per-file extraction
 * usually cannot see through). */
static bool ruby_is_ar_model(RubyLSPContext *ctx, const char *class_qn, int depth) {
    if (!class_qn || depth > RUBY_LOOKUP_MAX_DEPTH)
        return false;
    if (strcmp(class_qn, "ActiveRecord.Base") == 0 || strcmp(class_qn, "ApplicationRecord") == 0)
        return true;
    if (!ruby_ar_finder_cross_file && !ruby_class_declared_here(ctx, class_qn))
        return false;
    const RubyClassInfo *ci = ruby_effective_class(ctx, class_qn);
    if (ci && ci->superclass_ref &&
        (strcmp(ci->superclass_ref, "ApplicationRecord") == 0 ||
         strcmp(ci->superclass_ref, "ActiveRecord.Base") == 0))
        return true;
    const char *sup = ruby_superclass_qn(ctx, class_qn);
    if (sup && strcmp(sup, class_qn) != 0)
        return ruby_is_ar_model(ctx, sup, depth + 1);
    return false;
}

/* ActiveRecord class-side query methods that return the model (or a
 * relation we approximate as the model, so chains like
 * `User.where(...).first` keep their type). */
static bool ruby_ar_returns_model(const char *m) {
    static const char *names[] = {"find",
                                  "find_by",
                                  "find_by!",
                                  "find_or_create_by",
                                  "find_or_initialize_by",
                                  "where",
                                  "all",
                                  "first",
                                  "last",
                                  "take",
                                  "create",
                                  "create!",
                                  "new",
                                  "order",
                                  "limit",
                                  "offset",
                                  "joins",
                                  "left_joins",
                                  "includes",
                                  "preload",
                                  "eager_load",
                                  "group",
                                  "having",
                                  "distinct",
                                  "none",
                                  "unscoped",
                                  "find_each",
                                  NULL};
    for (int i = 0; names[i]; i++) {
        if (strcmp(m, names[i]) == 0)
            return true;
    }
    return false;
}

/* ── emit ───────────────────────────────────────────────────────── */

static void ruby_emit_resolved(RubyLSPContext *ctx, const char *callee_qn, const char *strategy,
                               float confidence, TSNode site) {
    if (!ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;
    /* Only project-defined targets become edges (stdlib rows would never
     * land on a node and merely add noise). */
    if (!ruby_is_project_qn(ctx, callee_qn))
        return;
    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = callee_qn;
    rc.strategy = strategy;
    rc.confidence = confidence;
    rc.reason = NULL;
    rc.kind = CBM_RESOLVED_INVOCATION;
    if (!ts_node_is_null(site)) {
        rc.site_start_byte = ts_node_start_byte(site);
        rc.site_end_byte = ts_node_end_byte(site);
    }
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

/* ── lone words: whose method `name` calls ──────────────────────── */

/* A word is drawn only on proof, so its lookup is stricter than the walk above.
 * It reads the project's merged classes alone, places the modules as Ruby's
 * include_modules_at does (class.c), and ends without an answer at the first
 * place that may declare the name unseen: a library type, a core type the
 * project reopens, computed members, a name a body declares without a node. */

enum {
    RUBY_BODY_INSTANCE_OPEN = 1u << 0,  /* computed members (x) */
    RUBY_BODY_CLASS_OPEN = 1u << 1,     /* (X) */
    RUBY_BODY_GIVES_INSTANCE = 1u << 2, /* mixing it in adds members (h) */
    RUBY_BODY_GIVES_CLASS = 1u << 3,    /* (H) */
    /* Several files mix modules in: their order is the files' load order. */
    RUBY_BODY_INSTANCE_TIES = 1u << 4,
    RUBY_BODY_CLASS_TIES = 1u << 5,
    /* Declared more than once: another class may have mixed it in, or a subclass
     * its modules, before the last declaration ran. */
    RUBY_BODY_SPLIT = 1u << 6,
    RUBY_BODY_GIVES_NAMES = 1u << 7,    /* mixing it in may add members of known names (g) */
    RUBY_BODY_DECLARED = 1u << 8,       /* one declaration seen */
    RUBY_BODY_SPREAD = 1u << 9,         /* declared in several programs (ruby_program_place) */
    RUBY_BODY_CHANGES_HEIRS = 1u << 10, /* its `inherited` may give a subclass members (y) */
    RUBY_BODY_HEIR = 1u << 11,          /* a superclass has that */
    RUBY_BODY_LINKED = 1u << 12,        /* RUBY_BODY_HEIR is known */
    RUBY_BODY_GIVES_FRONT = 1u << 13,   /* mixing it in prepends something (w) */
    RUBY_BODY_GUESTS = 1u << 14,        /* of one program, and reopened by tests or scripts */
    RUBY_BODY_HAS_SUPER = 1u << 15,     /* the program itself names the superclass */
    RUBY_BODY_CUT = 1u << 16,           /* its superclasses end in a cycle: unknown */
    RUBY_BODY_GIVES = RUBY_BODY_GIVES_INSTANCE | RUBY_BODY_GIVES_CLASS | RUBY_BODY_GIVES_FRONT,
};

enum {
    RUBY_NAME_INSTANCE = 1u << 0,  /* declared without a node (d) */
    RUBY_NAME_CLASS = 1u << 1,     /* (D) */
    RUBY_NAME_MENTIONED = 1u << 2, /* perhaps declared (m) */
    RUBY_NAME_GIVEN = 1u << 3,     /* whoever mixes the module in may have it (g) */
    /* Of the whole project (RUBY_ANY_CLASS), by the name of a method alone: */
    RUBY_NAME_REBINDS = 1u << 4, /* may run a block with another self (b) */
    RUBY_NAME_MIXES = 1u << 5,   /* mixes a module in (n) */
};

enum { RUBY_ANY_CLASS = -1 };

typedef struct RubyBody {
    unsigned flags;
    int mixin_start; /* range of CBMRubyCrossRegistry.body_mixins */
    int mixin_n;
    int super; /* the merged superclass, or -1 where the chain ends or is unknown */
} RubyBody;

typedef struct RubyBodyMixin {
    int module; /* class index of the merged module, or RUBY_PLACE_UNKNOWN */
    char mark;  /* i p e q (cbm_ruby_body_facts) */
    bool maybe; /* mixed in under a condition */
} RubyBodyMixin;

typedef struct RubyBodyName {
    const char *name; /* NULL = empty slot */
    int head;
    unsigned bits;
} RubyBodyName;

enum { RUBY_PLACE_UNKNOWN = -1 }; /* a module outside the project, or none found */

/* One class's or module's own part of the ancestors on one side, in lookup
 * order: what it prepends, itself (at[self]), what it includes or extends. */
typedef struct RubyOrder {
    int *at;
    bool *maybe; /* this place is there only under a condition */
    int n;
    int self;
    const char *self_key; /* what the methods of at[self] are registered under */
    int nested;           /* modules in modules, counted to the deepest */
    unsigned given;       /* RUBY_BODY_GIVES_* of the modules in it */
    int *givers;          /* the modules in it that have RUBY_BODY_GIVES_NAMES */
    int giver_n;
} RubyOrder;

/* Every module's order lists the modules below it, so a chain of n modules would
 * cost n * n. No program nests them this deep; what lies deeper is unknown. */
enum { RUBY_ORDER_MAX_NESTED = 64 };

static unsigned ruby_body_name_slot(const CBMRubyCrossRegistry *sh, int head, const char *name) {
    return (ruby_hash(name) ^ ((unsigned)head * 2654435761u)) & sh->body_name_mask;
}

static unsigned ruby_body_name_bits(const CBMRubyCrossRegistry *sh, int head, const char *name) {
    if (!sh->body_names)
        return 0;
    for (unsigned i = ruby_body_name_slot(sh, head, name); sh->body_names[i].name;
         i = (i + 1) & sh->body_name_mask) {
        CBM_LSP_WORK(1);
        if (sh->body_names[i].head == head && strcmp(sh->body_names[i].name, name) == 0)
            return sh->body_names[i].bits;
    }
    return 0;
}

static bool ruby_mixin_on_side(char mark, bool class_side) {
    return class_side ? mark == 'e' || mark == 'q' : mark == 'i' || mark == 'p';
}

static RubyOrder *ruby_order_cached(RubyLSPContext *ctx, int head, bool class_side) {
    RubySharedMark *m = ruby_shared_mark(ctx, head);
    return m ? m->order[class_side] : NULL;
}

/* The list an order is built in: nodes linked in lookup order, so that a module
 * goes to its place without moving the others. */
typedef struct {
    int val;
    int next;
    bool maybe;
} RubyPlace;

typedef struct {
    RubyPlace *items;
    int count;
    int cap;
} RubyPlaces;

static int ruby_places_insert(CBMArena *a, RubyPlaces *p, int after, int val, bool maybe) {
    if (p->count == p->cap) {
        int cap = p->cap ? p->cap * 2 : 16;
        RubyPlace *grown = (RubyPlace *)cbm_arena_alloc(a, (size_t)cap * sizeof(RubyPlace));
        if (!grown)
            return -1;
        if (p->count)
            memcpy(grown, p->items, (size_t)p->count * sizeof(RubyPlace));
        p->items = grown;
        p->cap = cap;
    }
    int n = p->count++;
    p->items[n] =
        (RubyPlace){.val = val, .next = after < 0 ? -1 : p->items[after].next, .maybe = maybe};
    if (after >= 0)
        p->items[after].next = n;
    CBM_LSP_WORK(1);
    return n;
}

/* Build one order from the finished orders of the modules it mixes in. A module
 * whose order is not finished mixes itself in through others: unknown. */
static RubyOrder *ruby_order_build(RubyLSPContext *ctx, int head, bool class_side) {
    const CBMRubyCrossRegistry *sh = ctx->shared;
    const RubyBody *body = &sh->bodies[head];
    RubyPlaces p = {0};
    int front = ruby_places_insert(ctx->arena, &p, -1, RUBY_PLACE_UNKNOWN, false); /* before all */
    int self = ruby_places_insert(ctx->arena, &p, front, head, false);
    if (front < 0 || self < 0)
        return NULL;
    unsigned stamp = ++ctx->order_stamp;
    unsigned given = 0;
    int nested = 0;
    for (int i = 0; i < body->mixin_n; i++) {
        const RubyBodyMixin *mx = &sh->body_mixins[body->mixin_start + i];
        if (!ruby_mixin_on_side(mx->mark, class_side))
            continue;
        bool before = mx->mark == 'p' || mx->mark == 'q';
        int at = before ? front : self;
        const RubyOrder *chain = mx->module < 0 ? NULL : ruby_order_cached(ctx, mx->module, false);
        if (!chain || chain->nested >= RUBY_ORDER_MAX_NESTED) {
            if (ruby_places_insert(ctx->arena, &p, at, RUBY_PLACE_UNKNOWN, false) < 0)
                return NULL;
            /* A module that mixes itself in (`class << self; include M`) runs its own hook. */
            if (mx->module >= 0 && (sh->bodies[mx->module].flags & RUBY_BODY_GIVES_NAMES))
                given |= RUBY_BODY_GIVES_FRONT;
            continue;
        }
        nested = chain->nested >= nested ? chain->nested + 1 : nested;
        given |= chain->given | (sh->bodies[mx->module].flags & RUBY_BODY_GIVES);
        bool split = sh->bodies[mx->module].flags & RUBY_BODY_SPLIT;
        for (int j = 0; j < chain->n; j++) {
            int v = chain->at[j];
            bool maybe = mx->maybe || chain->maybe[j] || (split && j != chain->self);
            RubySharedMark *m = v < 0 ? NULL : ruby_shared_mark(ctx, v);
            if (m && m->order_stamp == stamp && m->place_before == before) {
                RubyPlace *there = &p.items[m->place];
                if (maybe || !there->maybe) {
                    at = m->place; /* it stays, and what follows goes after it */
                    there->maybe |= maybe;
                    continue;
                }
                maybe = true; /* here, unless the other one came first */
            }
            at = ruby_places_insert(ctx->arena, &p, at, v, maybe);
            if (at < 0)
                return NULL;
            /* A module both prepended and included: what follows it may come to the front
             * of the class, or not at all (2.x and 3.x differ). */
            if (m && m->order_stamp == stamp && m->place_before != before &&
                ruby_places_insert(ctx->arena, &p, front, RUBY_PLACE_UNKNOWN, false) < 0)
                return NULL;
            if (m) {
                m->order_stamp = stamp;
                m->place = at;
                m->place_before = before;
            }
        }
    }
    RubyOrder *o = (RubyOrder *)cbm_arena_alloc(ctx->arena, sizeof(*o));
    int *at = (int *)cbm_arena_alloc(ctx->arena, (size_t)p.count * sizeof(int));
    bool *maybe = (bool *)cbm_arena_alloc(ctx->arena, (size_t)p.count * sizeof(bool));
    if (!o || !at || !maybe)
        return NULL;
    memset(o, 0, sizeof(*o));
    const char *qn = sh->classes[head].qn;
    o->self_key = class_side ? cbm_arena_sprintf(ctx->arena, "%s.self", qn) : qn;
    o->at = at;
    o->maybe = maybe;
    o->given = given;
    o->nested = nested;
    for (int i = p.items[front].next; i >= 0; i = p.items[i].next) {
        if (i == self)
            o->self = o->n;
        else if (p.items[i].val >= 0 && (sh->bodies[p.items[i].val].flags & RUBY_BODY_GIVES_NAMES))
            o->giver_n++;
        at[o->n] = p.items[i].val;
        maybe[o->n++] = p.items[i].maybe;
    }
    if (o->giver_n) {
        o->givers = (int *)cbm_arena_alloc(ctx->arena, (size_t)o->giver_n * sizeof(int));
        if (!o->givers)
            return NULL;
        o->giver_n = 0;
        for (int i = 0; i < o->n; i++) {
            if (i != o->self && at[i] >= 0 && (sh->bodies[at[i]].flags & RUBY_BODY_GIVES_NAMES))
                o->givers[o->giver_n++] = at[i];
        }
    }
    return o;
}

typedef struct {
    int head;
    int at; /* next mixin to look at */
    bool class_side;
} RubyOrderTask;

/* The order of one class or module, built once per file, the modules it mixes in
 * first (an explicit stack: modules nest as deep as a project writes them). */
static const RubyOrder *ruby_order(RubyLSPContext *ctx, int head, bool class_side) {
    const CBMRubyCrossRegistry *sh = ctx->shared;
    RubyOrder *done = ruby_order_cached(ctx, head, class_side);
    if (done)
        return done;
    RubyOrderTask *stack = NULL;
    int count = 0;
    int cap = 0;
    RubyOrderTask task = {.head = head, .class_side = class_side};
    bool push = true;
    for (;;) {
        if (push) {
            if (count == cap) {
                int ncap = cap ? cap * 2 : 16;
                RubyOrderTask *grown = (RubyOrderTask *)cbm_arena_alloc(
                    ctx->arena, (size_t)ncap * sizeof(RubyOrderTask));
                if (!grown)
                    return NULL;
                if (count)
                    memcpy(grown, stack, (size_t)count * sizeof(RubyOrderTask));
                stack = grown;
                cap = ncap;
            }
            RubySharedMark *m = ruby_shared_mark(ctx, task.head);
            if (!m)
                return NULL;
            m->order_open = true;
            stack[count++] = task;
            push = false;
        }
        RubyOrderTask *top = &stack[count - 1];
        const RubyBody *body = &sh->bodies[top->head];
        while (top->at < body->mixin_n && !push) {
            const RubyBodyMixin *mx = &sh->body_mixins[body->mixin_start + top->at++];
            if (mx->module < 0 || !ruby_mixin_on_side(mx->mark, top->class_side))
                continue;
            RubySharedMark *m = ruby_shared_mark(ctx, mx->module);
            if (m && !m->order[0] && !m->order_open) {
                task = (RubyOrderTask){.head = mx->module, .class_side = false};
                push = true;
            }
        }
        if (push)
            continue;
        RubyOrder *o = ruby_order_build(ctx, top->head, top->class_side);
        RubySharedMark *m = ruby_shared_mark(ctx, top->head);
        if (!o || !m)
            return NULL;
        m->order[top->class_side] = o;
        m->order_open = false;
        if (--count == 0)
            return o;
    }
}

/* Ruby leaves a module out of a class whose superclass has it already: 1 when a
 * superclass of `head` has the module, 0 when none does, -1 when it depends on the
 * order files load in. */
static int ruby_word_in_superclasses(RubyLSPContext *ctx, int head, bool class_side, int module) {
    const RubyBody *bodies = ctx->shared->bodies;
    for (int h = bodies[head].super; h >= 0; h = bodies[h].super) {
        const RubyOrder *o = ruby_order(ctx, h, class_side);
        for (int i = 0; o && i < o->n; i++) {
            CBM_LSP_WORK(1);
            if (o->at[i] == module && i != o->self)
                return o->maybe[i] || (bodies[h].flags & RUBY_BODY_SPLIT) ? -1 : 1;
        }
        head = h;
    }
    return bodies[head].flags & RUBY_BODY_CUT ? -1 : 0;
}

/* True when the class or module at `v` shows all it may declare under `name` on
 * that side, which is nothing: the lookup may go on behind it. */
static bool ruby_word_passes(RubyLSPContext *ctx, int v, bool class_side, const char *name) {
    const CBMRubyCrossRegistry *sh = ctx->shared;
    const RubyClassInfo *c = &sh->classes[v];
    if (sh->bodies[v].flags &
        (RUBY_BODY_SPREAD | (class_side ? RUBY_BODY_CLASS_OPEN : RUBY_BODY_INSTANCE_OPEN)))
        return false;
    if (ruby_body_name_bits(sh, v, name) & ~(unsigned)RUBY_NAME_GIVEN)
        return false;
    if (cbm_registry_lookup_type(&sh->reg, c->path))
        return false; /* a core type the project reopens */
    const RubyClassInfo *first = ruby_shared_find_path(sh, c->path);
    return !first || !first->multiple_roots;
}

/* True when a module that the class at `head` mixes in, or the `inherited` of a
 * superclass, may give the class itself a member `name` (a hook, the block of a
 * concern); `by_name`: one that the module names, or puts before the class. */
static bool ruby_word_given(RubyLSPContext *ctx, int head, bool class_side, const char *name,
                            bool by_name) {
    unsigned open = by_name      ? RUBY_BODY_GIVES_FRONT
                    : class_side ? RUBY_BODY_GIVES_CLASS
                                 : RUBY_BODY_GIVES_INSTANCE;
    if (!by_name && (ctx->shared->bodies[head].flags & RUBY_BODY_HEIR))
        return true;
    for (int side = 0; side <= 1; side++) { /* a hook of an include or extend gives both */
        const RubyOrder *o = ruby_order(ctx, head, side != 0);
        if (!o || (o->given & open))
            return true;
        for (int i = 0; i < o->giver_n; i++) {
            CBM_LSP_WORK(1);
            if (ruby_body_name_bits(ctx->shared, o->givers[i], name) & RUBY_NAME_GIVEN)
                return true;
        }
    }
    return false;
}

/* True when the caller's program has the definition `f` of the class at `v`: one of
 * several programs that declare the class may not. */
static bool ruby_word_in_program(RubyLSPContext *ctx, int v, const CBMRegisteredFunc *f) {
    unsigned flags = ctx->shared->bodies[v].flags;
    if (!(flags & (RUBY_BODY_SPREAD | RUBY_BODY_GUESTS)))
        return true;
    const char *dot = strrchr(f->qualified_name, '.');
    const RubyClassInfo *decl =
        dot ? ruby_shared_find(ctx->shared, ctx->shared->by_qn,
                               cbm_arena_strndup(ctx->arena, f->qualified_name,
                                                 (size_t)(dot - f->qualified_name)))
            : NULL;
    if (decl && !decl->guest && !(flags & RUBY_BODY_SPREAD))
        return true; /* the library's own, which its tests see, too */
    return decl && ctx->word_place && strcmp(decl->place, ctx->word_place) == 0;
}

/* The method a lone word calls on `self` of `class_qn`, or NULL without proof. */
static const CBMRegisteredFunc *ruby_word_target(RubyLSPContext *ctx, const char *class_qn,
                                                 bool class_side, const char *name) {
    const CBMRubyCrossRegistry *sh = ctx->shared;
    const RubyClassInfo *start = ruby_shared_head(sh, class_qn);
    if (!start || !sh->bodies)
        return NULL;
    for (int h = (int)(start - sh->classes); h >= 0; h = sh->bodies[h].super) {
        const RubyOrder *o = ruby_order(ctx, h, class_side);
        if (!o)
            return NULL;
        bool ties =
            sh->bodies[h].flags & (class_side ? RUBY_BODY_CLASS_TIES : RUBY_BODY_INSTANCE_TIES);
        const CBMRegisteredFunc *tied = NULL;
        for (int i = 0; i < o->n; i++) {
            CBM_LSP_WORK(1);
            int v = o->at[i];
            if (v < 0)
                return NULL;
            bool own = i == o->self;
            bool side = own && class_side;
            const CBMRegisteredFunc *f =
                cbm_registry_lookup_method(&sh->reg, own ? o->self_key : sh->classes[v].qn, name);
            if (!f) {
                if (!ruby_word_passes(ctx, v, side, name))
                    return NULL;
            } else if (i < o->self || o->maybe[i] || (f->flags & CBM_FUNC_FLAG_AMBIGUOUS_BINDING) ||
                       !ruby_word_in_program(ctx, v, f) ||
                       (ruby_body_name_bits(sh, v, name) &
                        (side ? RUBY_NAME_CLASS : RUBY_NAME_INSTANCE))) {
                return NULL; /* `super` may or may not reach it, or another body has it too */
            } else if (own) {
                /* A concern that is mixed in below the def replaces it. */
                return ruby_word_given(ctx, h, class_side, name, true) ? NULL : f;
            } else {
                int above = ruby_word_in_superclasses(ctx, h, class_side, v);
                if (above < 0 || (!above && ties && tied && tied != f))
                    return NULL;
                if (!above && !ties)
                    return f;
                if (!above)
                    tied = f;
            }
            if (own && ruby_word_given(ctx, h, class_side, name, false))
                return NULL;
        }
        if (tied)
            return tied;
    }
    return NULL;
}

/* Iterators and block takers of Ruby's core and standard library: they call the
 * block, whose `self` stays. Sorted. */
static const char *const ruby_plain_block_takers[] = {
    "all?",
    "any?",
    "at_exit",
    "benchmark",
    "bm",
    "bmbm",
    "bsearch",
    "catch",
    "chdir",
    "chunk",
    "chunk_while",
    "collect",
    "collect!",
    "collect_concat",
    "combination",
    "count",
    "cycle",
    "debug",
    "delete_if",
    "detect",
    "downto",
    "drop_while",
    "each",
    "each_byte",
    "each_char",
    "each_child",
    "each_cons",
    "each_entry",
    "each_index",
    "each_key",
    "each_line",
    "each_pair",
    "each_slice",
    "each_value",
    "each_with_index",
    "each_with_object",
    "error",
    "fetch",
    "fetch_values",
    "fill",
    "filter",
    "filter_map",
    "find",
    "find_all",
    "find_index",
    "flat_map",
    "foreach",
    "fork",
    "group_by",
    "gsub",
    "gsub!",
    "index",
    "info",
    "inject",
    "keep_if",
    "lambda",
    "loop",
    "map",
    "map!",
    "max_by",
    "min_by",
    "minmax_by",
    "mktmpdir",
    "none?",
    "one?",
    "open",
    "partition",
    "permutation",
    "popen",
    "popen3",
    "proc",
    "product",
    "reduce",
    "reject",
    "reject!",
    "reverse_each",
    "rindex",
    "scan",
    "select",
    "select!",
    "slice_when",
    "sort",
    "sort!",
    "sort_by",
    "sort_by!",
    "step",
    "sub",
    "sub!",
    "sum",
    "synchronize",
    "take_while",
    "tap",
    "then",
    "timeout",
    "times",
    "to_h",
    "transform_keys",
    "transform_keys!",
    "transform_values",
    "transform_values!",
    "uniq",
    "uniq!",
    "upto",
    "warn",
    "yield_self",
    "zip",
};

static int ruby_word_cmp(const void *key, const void *entry) {
    return strcmp((const char *)key, *(const char *const *)entry);
}

/* Classes whose `new` calls its block like that. */
static const char *const ruby_plain_block_classes[] = {"Array", "Enumerator", "Fiber",  "Hash",
                                                       "Proc",  "Set",        "Thread", NULL};

static bool ruby_is_literal(TSNode node) {
    const char *k = ts_node_type(node);
    return ruby_is_list(node) || strcmp(k, "hash") == 0 || strcmp(k, "integer") == 0 ||
           strcmp(k, "float") == 0 || strcmp(k, "string") == 0 || strcmp(k, "range") == 0 ||
           strcmp(k, "parenthesized_statements") == 0;
}

/* `lambda { }`, `proc { }`, `Proc.new { }`. */
static bool ruby_makes_lambda(RubyLSPContext *ctx, TSNode call) {
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
    if (ts_node_is_null(meth))
        return false;
    if (ts_node_is_null(recv))
        return ruby_text_is(ctx->source, meth, "lambda") || ruby_text_is(ctx->source, meth, "proc");
    return ruby_text_is(ctx->source, meth, "new") && ruby_text_is(ctx->source, recv, "Proc");
}

/* True when the block of `call` runs with the `self` around it. Any other method
 * may run it with another one (instance_eval, a DSL), and so may one of these names
 * that the project defines itself. */
static bool ruby_block_keeps_self(RubyLSPContext *ctx, TSNode call) {
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
    const char *m = ts_node_is_null(meth) ? NULL : ruby_node_text(ctx, meth);
    if (!m)
        return false;
    if (strcmp(m, "new") == 0) {
        for (int i = 0; !ts_node_is_null(recv) && ruby_plain_block_classes[i]; i++) {
            if (ruby_text_is(ctx->source, recv, ruby_plain_block_classes[i]))
                return !(ctx->shared->block_classes & (1u << i));
        }
        return false;
    }
    if (!bsearch(m, ruby_plain_block_takers,
                 sizeof(ruby_plain_block_takers) / sizeof(ruby_plain_block_takers[0]),
                 sizeof(ruby_plain_block_takers[0]), ruby_word_cmp))
        return false;
    return !(ruby_body_name_bits(ctx->shared, RUBY_ANY_CLASS, m) & RUBY_NAME_REBINDS) ||
           (!ts_node_is_null(recv) && ruby_is_literal(recv));
}

/* A name that the parser takes for a local variable from here on. An existing
 * binding keeps its type. */
static void ruby_bind_word(RubyLSPContext *ctx, const char *name) {
    if (name && name[0] && !cbm_scope_lookup_binding(ctx->current_scope, name))
        cbm_scope_bind(ctx->current_scope, name, cbm_type_unknown());
}

/* Every name a pattern binds (`in {name:, age: Integer => a}`, `in [x, *rest]`,
 * the target of a `for`). `^x` and `^(expr)` read. */
static void ruby_bind_pattern(RubyLSPContext *ctx, TSNode pattern, int depth) {
    if (ts_node_is_null(pattern))
        return;
    if (depth > RUBY_BODY_MAX_DEPTH) {
        ctx->words_off = true;
        return;
    }
    const char *k = ts_node_type(pattern);
    if (strcmp(k, "identifier") == 0) {
        ruby_bind_word(ctx, ruby_node_text(ctx, pattern));
        return;
    }
    if (strcmp(k, "variable_reference_pattern") == 0 ||
        strcmp(k, "expression_reference_pattern") == 0)
        return;
    if (strcmp(k, "keyword_pattern") == 0 &&
        ts_node_is_null(ts_node_child_by_field_name(pattern, "value", 5))) {
        char *key = ruby_node_text(ctx, ts_node_child_by_field_name(pattern, "key", 3));
        size_t n = key ? strlen(key) : 0;
        if (n > 2 && key[0] == '"') {
            key[n - 1] = '\0';
            key++;
        }
        ruby_bind_word(ctx, key);
        return;
    }
    uint32_t n = ts_node_named_child_count(pattern);
    for (uint32_t i = 0; i < n; i++)
        ruby_bind_pattern(ctx, ts_node_named_child(pattern, i), depth + 1);
}

/* `/(?<year>\d+)/ =~ text` assigns the names of its groups. */
static void ruby_bind_captures(RubyLSPContext *ctx, TSNode binary) {
    TSNode op = ts_node_child_by_field_name(binary, "operator", 8);
    TSNode left = ts_node_child_by_field_name(binary, "left", 4);
    if (ts_node_is_null(op) || ts_node_is_null(left) || !ruby_text_is(ctx->source, op, "=~"))
        return;
    while (strcmp(ts_node_type(left), "parenthesized_statements") == 0 &&
           ts_node_named_child_count(left) == 1)
        left = ts_node_named_child(left, 0);
    if (strcmp(ts_node_type(left), "regex") != 0)
        return;
    const char *s = ctx->source + ts_node_start_byte(left);
    const char *end = ctx->source + ts_node_end_byte(left);
    for (; s + 4 < end; s++) {
        if (s[0] != '(' || s[1] != '?' || (s[2] != '<' && s[2] != '\''))
            continue;
        char close = s[2] == '<' ? '>' : '\'';
        const char *e = s + 3;
        while (e < end && *e != close && *e != ')')
            e++;
        if (e < end && *e == close && ruby_is_word(s + 3, (size_t)(e - s - 3)))
            ruby_bind_word(ctx, cbm_arena_strndup(ctx->arena, s + 3, (size_t)(e - s - 3)));
    }
}

/* An identifier in an expression: a local variable, or a call on `self`. */
static void ruby_resolve_word(RubyLSPContext *ctx, TSNode node) {
    if (!ctx->word_calls || !ctx->shared || ctx->words_off || ctx->self_unknown ||
        ctx->block_self_unsure || ctx->refined || ctx->caller_hidden || !ctx->enclosing_class_qn ||
        !ctx->enclosing_func_qn)
        return;
    const char *name = ruby_node_text(ctx, node);
    if (!name || !ruby_is_word(name, strlen(name)) ||
        cbm_scope_lookup_binding(ctx->current_scope, name))
        return;
    if ((name[0] == '_' && name[1] >= '1' && name[1] <= '9' && !name[2]) ||
        (ctx->implicit_params > 0 && strcmp(name, "it") == 0))
        return; /* the parameter of a block that lists none */
    const CBMRegisteredFunc *f =
        ruby_word_target(ctx, ctx->enclosing_class_qn, ctx->in_singleton_method, name);
    if (!f || strcmp(f->qualified_name, ctx->enclosing_func_qn) == 0)
        return;
    CBMCall call;
    memset(&call, 0, sizeof(call));
    call.callee_name = name;
    call.enclosing_func_qn = ctx->enclosing_func_qn;
    call.start_line = (int)ts_node_start_point(node).row + 1;
    call.site_start_byte = ts_node_start_byte(node);
    call.site_end_byte = ts_node_end_byte(node);
    call.requires_lsp_resolution = true;
    cbm_calls_push(ctx->word_calls, ctx->arena, call);
    ruby_emit_resolved(ctx, f->qualified_name, "ruby_self_word", RUBY_CONF_HIGH, node);
}

/* ── expression typing ──────────────────────────────────────────── */

/* Return type of a registered func's signature, or unknown. */
static const CBMType *ruby_func_return_type(const CBMRegisteredFunc *f) {
    if (f && f->signature && f->signature->kind == CBM_TYPE_FUNC &&
        f->signature->data.func.return_types && f->signature->data.func.return_types[0]) {
        return f->signature->data.func.return_types[0];
    }
    return cbm_type_unknown();
}

const CBMType *ruby_eval_expr_type(RubyLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();
    if (ctx->eval_depth >= RUBY_EVAL_MAX_DEPTH)
        return cbm_type_unknown();
    ctx->eval_depth++;
    const CBMType *result = cbm_type_unknown();
    const char *k = ts_node_type(node);

    if (strcmp(k, "identifier") == 0) {
        char *txt = ruby_node_text(ctx, node);
        if (txt) {
            const CBMType *t = cbm_scope_lookup(ctx->current_scope, txt);
            if (t)
                result = t;
        }
    } else if (strcmp(k, "instance_variable") == 0) {
        char *txt = ruby_node_text(ctx, node);
        const char *tqn = ruby_ivar_type(ctx, ctx->enclosing_class_qn, txt);
        if (tqn)
            result = cbm_type_named(ctx->arena, tqn);
    } else if (strcmp(k, "self") == 0) {
        if (ctx->enclosing_class_qn && !ctx->in_singleton_method && !ctx->self_unknown)
            result = cbm_type_named(ctx->arena, ctx->enclosing_class_qn);
    } else if (strcmp(k, "call") == 0) {
        result = ruby_eval_call_type(ctx, node, false);
    } else if (strcmp(k, "assignment") == 0) {
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(right))
            result = ruby_eval_expr_type(ctx, right);
    } else if (strcmp(k, "string") == 0 || strcmp(k, "string_content") == 0 ||
               strcmp(k, "heredoc_body") == 0 || strcmp(k, "chained_string") == 0) {
        result = cbm_type_named(ctx->arena, "String");
    } else if (strcmp(k, "array") == 0 || strcmp(k, "string_array") == 0 ||
               strcmp(k, "symbol_array") == 0) {
        result = cbm_type_named(ctx->arena, "Array");
    } else if (strcmp(k, "hash") == 0) {
        result = cbm_type_named(ctx->arena, "Hash");
    } else if (strcmp(k, "integer") == 0) {
        result = cbm_type_named(ctx->arena, "Integer");
    } else if (strcmp(k, "float") == 0) {
        result = cbm_type_named(ctx->arena, "Float");
    } else if (strcmp(k, "simple_symbol") == 0 || strcmp(k, "delimited_symbol") == 0) {
        result = cbm_type_named(ctx->arena, "Symbol");
    } else if (strcmp(k, "regex") == 0) {
        result = cbm_type_named(ctx->arena, "Regexp");
    } else if (strcmp(k, "parenthesized_statements") == 0 || strcmp(k, "begin") == 0) {
        /* Type of the last meaningful child. */
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = nc; i > 0; i--) {
            TSNode c = ts_node_named_child(node, i - 1);
            if (ts_node_is_null(c))
                continue;
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "comment") == 0)
                continue;
            result = ruby_eval_expr_type(ctx, c);
            break;
        }
    }

    ctx->eval_depth--;
    return result;
}

/* ── call resolution core ───────────────────────────────────────── */

/* Dynamic-dispatch method names the resolver must never guess through. */
static bool ruby_is_dynamic_dispatch(const char *m) {
    return strcmp(m, "send") == 0 || strcmp(m, "public_send") == 0 || strcmp(m, "__send__") == 0 ||
           strcmp(m, "method_missing") == 0 || strcmp(m, "define_method") == 0 ||
           strcmp(m, "instance_eval") == 0 || strcmp(m, "instance_exec") == 0 ||
           strcmp(m, "class_eval") == 0 || strcmp(m, "class_exec") == 0 ||
           strcmp(m, "module_eval") == 0 || strcmp(m, "module_exec") == 0 ||
           strcmp(m, "instance_variable_get") == 0 || strcmp(m, "instance_variable_set") == 0;
}

/* True when `call` carries a block whose body runs with a DIFFERENT `self`
 * than the enclosing lexical scope: the eval/exec family, define_method
 * (self is the future receiver), and `Class.new { }` / `Module.new { }`
 * (self is the anonymous class). Bare and `self.` calls in such a block
 * must not dispatch on the enclosing class. */
static bool ruby_call_rebinds_self(RubyLSPContext *ctx, TSNode call) {
    if (ts_node_is_null(ts_node_child_by_field_name(call, "block", 5)))
        return false;
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    if (ts_node_is_null(meth))
        return false;
    char *m = ruby_node_text(ctx, meth);
    if (!m)
        return false;
    if (strcmp(m, "instance_eval") == 0 || strcmp(m, "instance_exec") == 0 ||
        strcmp(m, "class_eval") == 0 || strcmp(m, "class_exec") == 0 ||
        strcmp(m, "module_eval") == 0 || strcmp(m, "module_exec") == 0 ||
        strcmp(m, "define_method") == 0)
        return true;
    if (strcmp(m, "new") == 0) {
        TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
        if (!ts_node_is_null(recv) && strcmp(ts_node_type(recv), "constant") == 0) {
            char *r = ruby_node_text(ctx, recv);
            if (r && (strcmp(r, "Class") == 0 || strcmp(r, "Module") == 0))
                return true;
        }
    }
    return false;
}

/* Class-body macro-ish names PASS 1 already interpreted (or that never
 * denote resolvable user calls). */
static bool ruby_is_body_macro(const char *m) {
    return strcmp(m, "include") == 0 || strcmp(m, "extend") == 0 || strcmp(m, "prepend") == 0 ||
           strcmp(m, "require") == 0 || strcmp(m, "require_relative") == 0 ||
           strcmp(m, "attr_accessor") == 0 || strcmp(m, "attr_reader") == 0 ||
           strcmp(m, "attr_writer") == 0 || strcmp(m, "private") == 0 || strcmp(m, "public") == 0 ||
           strcmp(m, "protected") == 0 || strcmp(m, "module_function") == 0 ||
           strcmp(m, "alias_method") == 0 || strcmp(m, "loop") == 0 || strcmp(m, "lambda") == 0 ||
           strcmp(m, "proc") == 0;
}

/* Resolve a singleton-side dispatch on a resolved class QN. Emits (when
 * `emit`) and returns the call's type. Also owns the ActiveRecord typing
 * special case (User.find -> User). */
static const CBMType *ruby_dispatch_singleton(RubyLSPContext *ctx, const char *class_qn,
                                              const char *mname, bool emit, TSNode site) {
    const CBMRegisteredFunc *f = ruby_lookup_singleton_method(ctx, class_qn, mname);
    if (f) {
        if (emit)
            ruby_emit_resolved(ctx, f->qualified_name, "ruby_class_method", RUBY_CONF_HIGH, site);
        const CBMType *rt = ruby_func_return_type(f);
        if (!cbm_type_is_unknown(rt))
            return rt;
        /* Stdlib AR query entries return unknown; substitute the model. */
        if (ruby_is_ar_model(ctx, class_qn, 0) && ruby_ar_returns_model(mname))
            return cbm_type_named(ctx->arena, class_qn);
        return rt;
    }
    if (ruby_is_ar_model(ctx, class_qn, 0) && ruby_ar_returns_model(mname))
        return cbm_type_named(ctx->arena, class_qn);
    return cbm_type_unknown();
}

/* Resolve an instance-side dispatch on a receiver type QN. */
static const CBMType *ruby_dispatch_instance(RubyLSPContext *ctx, const char *class_qn,
                                             const char *mname, const char *strategy, bool emit,
                                             TSNode site) {
    const CBMRegisteredFunc *f = ruby_lookup_instance_method(ctx, class_qn, mname);
    if (!f)
        return cbm_type_unknown();
    if (emit)
        ruby_emit_resolved(ctx, f->qualified_name, strategy, RUBY_CONF_TYPED, site);
    return ruby_func_return_type(f);
}

/* Resolve one `call` node. When `emit` is set, resolved project targets are
 * appended as CBMResolvedCall edges; the call's result type is returned
 * either way (so chains and assignments can type through it). */
static const CBMType *ruby_eval_call_type(RubyLSPContext *ctx, TSNode call, bool emit) {
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
    if (ts_node_is_null(meth))
        return cbm_type_unknown();

    /* `super(...)` is dispatched by the walker (ruby_resolve_super); as an
     * expression its type is not modeled. */
    if (strcmp(ts_node_type(meth), "super") == 0)
        return cbm_type_unknown();

    char *mname = ruby_node_text(ctx, meth);
    if (!mname || !mname[0])
        return cbm_type_unknown();
    if (ruby_is_dynamic_dispatch(mname))
        return cbm_type_unknown(); /* zero-edge guarantee */

    /* Constructor: Const.new / A::B.new — the textual extractor rewrites
     * the callee to the constant, so the row targets the CLASS QN. */
    if (strcmp(mname, "new") == 0 && !ts_node_is_null(recv)) {
        const char *cpath = ruby_const_path(ctx, recv);
        if (cpath) {
            const char *cqn = ruby_resolve_constant(ctx, cpath);
            if (cqn) {
                if (emit)
                    ruby_emit_resolved(ctx, cqn, "ruby_constructor", RUBY_CONF_HIGH, call);
                return cbm_type_named(ctx->arena, cqn);
            }
            return cbm_type_unknown();
        }
        /* Fall through: `expr.new` on a non-constant receiver. */
    }

    if (ts_node_is_null(recv)) {
        /* Bare call: self-dispatch inside methods, then file-level funcs. */
        if (ruby_is_body_macro(mname))
            return cbm_type_unknown();
        if (ctx->self_unknown)
            return cbm_type_unknown(); /* receiver is a rebound self — zero-edge */
        if (ctx->enclosing_class_qn) {
            RubyLookupWalk w = ruby_walk_begin(ctx);
            const CBMRegisteredFunc *f =
                ctx->in_singleton_method
                    ? ruby_lookup_singleton_method_depth(ctx, ctx->enclosing_class_qn, mname, 0, &w)
                    : ruby_lookup_instance_method_depth(ctx, ctx->enclosing_class_qn, mname, 0, &w);
            if (f) {
                if (emit)
                    ruby_emit_resolved(ctx, f->qualified_name, "ruby_self_dispatch", RUBY_CONF_HIGH,
                                       call);
                return ruby_func_return_type(f);
            }
            /* An unseen ancestor may define this method: do NOT fall through
             * to a same-named top-level def. */
            if (w.blocked)
                return cbm_type_unknown();
        }
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->module_qn, mname);
        if (!f)
            f = cbm_registry_lookup_func(ctx->registry, mname); /* Kernel builtins */
        if (f) {
            if (emit)
                ruby_emit_resolved(ctx, f->qualified_name, "ruby_function_local", RUBY_CONF_HIGH,
                                   call);
            return ruby_func_return_type(f);
        }
        return cbm_type_unknown();
    }

    const char *rk = ts_node_type(recv);

    /* self.m — explicit self dispatch. */
    if (strcmp(rk, "self") == 0) {
        if (!ctx->enclosing_class_qn || ctx->self_unknown)
            return cbm_type_unknown();
        RubyLookupWalk w = ruby_walk_begin(ctx);
        const CBMRegisteredFunc *f =
            ctx->in_singleton_method
                ? ruby_lookup_singleton_method_depth(ctx, ctx->enclosing_class_qn, mname, 0, &w)
                : ruby_lookup_instance_method_depth(ctx, ctx->enclosing_class_qn, mname, 0, &w);
        if (f) {
            if (emit)
                ruby_emit_resolved(ctx, f->qualified_name, "ruby_self_dispatch", RUBY_CONF_HIGH,
                                   call);
            return ruby_func_return_type(f);
        }
        return cbm_type_unknown();
    }

    /* Const.m / A::B.m — singleton dispatch on the resolved class. */
    if (strcmp(rk, "constant") == 0 || strcmp(rk, "scope_resolution") == 0) {
        const char *cpath = ruby_const_path(ctx, recv);
        const char *cqn = cpath ? ruby_resolve_constant(ctx, cpath) : NULL;
        if (!cqn)
            return cbm_type_unknown(); /* unknown constant — zero-edge */
        return ruby_dispatch_singleton(ctx, cqn, mname, emit, call);
    }

    /* Typed receiver: locals, ivars, chained calls, literals. */
    const CBMType *rt = ruby_eval_expr_type(ctx, recv);
    if (!rt || rt->kind != CBM_TYPE_NAMED)
        return cbm_type_unknown(); /* unknown receiver — zero-edge */
    const char *strategy = "ruby_method_typed";
    if (strcmp(rk, "instance_variable") == 0)
        strategy = "ruby_ivar_method";
    else if (strcmp(rk, "call") == 0)
        strategy = "ruby_method_chained";
    const CBMType *out =
        ruby_dispatch_instance(ctx, rt->data.named.qualified_name, mname, strategy, emit, call);
    if (!cbm_type_is_unknown(out))
        return out;
    /* AR relation approximation: chains on a model type keep the model. */
    if (ruby_is_ar_model(ctx, rt->data.named.qualified_name, 0) && ruby_ar_returns_model(mname))
        return rt;
    return out;
}

/* `super` / `super(...)`: resolve the enclosing method's name starting at
 * the enclosing class's ancestry (own def skipped — that IS the caller). */
static void ruby_resolve_super(RubyLSPContext *ctx, TSNode site) {
    if (!ctx->enclosing_class_qn || !ctx->enclosing_func_qn || ctx->self_unknown)
        return;
    const char *fq = ctx->enclosing_func_qn;
    const char *mname = strrchr(fq, '.');
    mname = mname ? mname + 1 : fq;
    const CBMRegisteredFunc *f = NULL;
    RubyLookupWalk w = ruby_walk_begin(ctx);
    /* Search order mirrors Ruby: includes of the class, then superclass
     * chain — the class's OWN def is the caller and must be skipped. An
     * unresolved mixin or superclass on the way blocks the walk. */
    RubyMixinKind kind = ctx->in_singleton_method ? RUBY_MIXIN_EXTEND : RUBY_MIXIN_INCLUDE;
    f = ruby_lookup_in_mixins(ctx, ctx->enclosing_class_qn, kind, mname, 0, &w);
    const RubyClassInfo *backup =
        ruby_reopening_backup(ctx->shared, ruby_shared_head(ctx->shared, ctx->enclosing_class_qn));
    if (!f && !w.blocked && backup)
        f = ruby_lookup_in_mixins(ctx, backup->qn, kind, mname, 0, &w);
    if (!f && !w.blocked && !ruby_superclass_unresolved(ctx, ctx->enclosing_class_qn)) {
        const char *sup = ruby_superclass_qn(ctx, ctx->enclosing_class_qn);
        if (sup) {
            f = ctx->in_singleton_method
                    ? ruby_lookup_singleton_method_depth(ctx, sup, mname, 0, &w)
                    : ruby_lookup_instance_method_depth(ctx, sup, mname, 0, &w);
        }
    }
    if (f && !w.blocked)
        ruby_emit_resolved(ctx, f->qualified_name, "ruby_method_super", RUBY_CONF_HIGH, site);
    /* No known parent or unresolved — zero-edge guarantee. */
}

/* ── local scope (Ruby scope gates) ─────────────────────────────── */

/* Ruby scoping, as modeled here:
 *   - `def`, `class` and `module` bodies are SCOPE GATES: no outer local is
 *     visible inside, so each gets a fresh, unparented scope.
 *   - Blocks (`{ }`, `do end`, `-> { }`) close over the enclosing locals, so
 *     they get a CHAINED child scope. Block parameters shadow outer names
 *     for the block's extent only.
 *   - Assigning to a name that is already bound in an enclosing frame
 *     rebinds THAT frame (closure assignment), otherwise binds locally.
 *   - Parameters and any reassignment whose right-hand side has no proven
 *     type bind the name to UNKNOWN. A stale type must never survive a
 *     write the resolver could not read (zero-edge guarantee). */

/* Assign `type` to `name`: rebind the nearest existing binding in place, or
 * bind in the current frame when the name is new. */
static void ruby_scope_assign(RubyLSPContext *ctx, const char *name, const CBMType *type) {
    if (!ctx->current_scope || !name || !name[0])
        return;
    for (CBMScope *s = ctx->current_scope; s != NULL; s = s->parent) {
        for (CBMScopeChunk *c = s->chunks; c != NULL; c = c->next) {
            for (int i = 0; i < c->used; i++) {
                if (c->bindings[i].name && strcmp(c->bindings[i].name, name) == 0) {
                    c->bindings[i].type = type;
                    c->bindings[i].callable_qn = NULL;
                    return;
                }
            }
        }
    }
    cbm_scope_bind(ctx->current_scope, name, type);
}

/* Bind every name introduced by a parameter list (method, block or lambda
 * parameters, including destructured groups and block-local `; x` names) to
 * UNKNOWN in the current frame. Parameters arrive untyped, and a parameter
 * that shares its name with an outer local must shadow it. */
static void ruby_bind_params_unknown(RubyLSPContext *ctx, TSNode params) {
    if (ts_node_is_null(params))
        return;
    const char *k = ts_node_type(params);
    if (strcmp(k, "identifier") == 0) {
        char *nm = ruby_node_text(ctx, params);
        if (nm && nm[0])
            cbm_scope_bind(ctx->current_scope, nm, cbm_type_unknown());
        return;
    }
    if (strcmp(k, "optional_parameter") == 0 || strcmp(k, "keyword_parameter") == 0 ||
        strcmp(k, "splat_parameter") == 0 || strcmp(k, "hash_splat_parameter") == 0 ||
        strcmp(k, "block_parameter") == 0) {
        ruby_bind_params_unknown(ctx, ts_node_child_by_field_name(params, "name", 4));
        return;
    }
    /* `->(a; b) { }` parses with an ERROR around the names before the `;`. */
    if (strcmp(k, "method_parameters") == 0 || strcmp(k, "block_parameters") == 0 ||
        strcmp(k, "lambda_parameters") == 0 || strcmp(k, "destructured_parameter") == 0 ||
        strcmp(k, "ERROR") == 0) {
        uint32_t nc = ts_node_named_child_count(params);
        for (uint32_t i = 0; i < nc; i++)
            ruby_bind_params_unknown(ctx, ts_node_named_child(params, i));
    }
}

/* Rebind every local named on the left of a multiple assignment
 * (`a, b = ...`, `a, (b, c) = ...`, `a, *rest = ...`) to UNKNOWN. */
static void ruby_unbind_assignment_list(RubyLSPContext *ctx, TSNode lhs) {
    if (ts_node_is_null(lhs))
        return;
    const char *k = ts_node_type(lhs);
    if (strcmp(k, "identifier") == 0) {
        char *nm = ruby_node_text(ctx, lhs);
        if (nm && nm[0])
            ruby_scope_assign(ctx, nm, cbm_type_unknown());
        return;
    }
    if (strcmp(k, "left_assignment_list") == 0 || strcmp(k, "destructured_left_assignment") == 0 ||
        strcmp(k, "rest_assignment") == 0) {
        uint32_t nc = ts_node_named_child_count(lhs);
        for (uint32_t i = 0; i < nc; i++)
            ruby_unbind_assignment_list(ctx, ts_node_named_child(lhs, i));
    }
}

/* ── assignment observer (scope binding) ────────────────────────── */

static void ruby_process_assignment(RubyLSPContext *ctx, TSNode assign) {
    TSNode left = ts_node_child_by_field_name(assign, "left", 4);
    TSNode right = ts_node_child_by_field_name(assign, "right", 5);
    if (ts_node_is_null(left) || ts_node_is_null(right))
        return;
    const char *lk = ts_node_type(left);
    if (strcmp(lk, "left_assignment_list") == 0) {
        ruby_unbind_assignment_list(ctx, left); /* no per-element typing */
        return;
    }
    if (strcmp(lk, "identifier") != 0)
        return; /* only simple local targets are tracked */
    char *vname = ruby_node_text(ctx, left);
    if (!vname || !vname[0])
        return;
    const CBMType *rt = ruby_eval_expr_type(ctx, right);
    /* An untyped right-hand side REBINDS to unknown — `a = Foo.new; a = x`
     * must not leave `a` typed Foo. */
    ruby_scope_assign(ctx, vname, (rt && rt->kind == CBM_TYPE_NAMED) ? rt : cbm_type_unknown());
}

/* `a ||= expr` and the other compound assignments. `||=` on a name with no
 * binding yet takes the right-hand type; on a name already bound to the same
 * type it keeps it; every other case (untyped right-hand side, different
 * type, or any non-`||=` operator) fails closed to UNKNOWN. */
static void ruby_process_operator_assignment(RubyLSPContext *ctx, TSNode assign) {
    TSNode left = ts_node_child_by_field_name(assign, "left", 4);
    TSNode op = ts_node_child_by_field_name(assign, "operator", 8);
    TSNode right = ts_node_child_by_field_name(assign, "right", 5);
    if (ts_node_is_null(left) || ts_node_is_null(right))
        return;
    if (strcmp(ts_node_type(left), "identifier") != 0)
        return;
    char *vname = ruby_node_text(ctx, left);
    if (!vname || !vname[0])
        return;
    char *optxt = ts_node_is_null(op) ? NULL : ruby_node_text(ctx, op);
    const CBMType *result = cbm_type_unknown();
    if (optxt && strcmp(optxt, "||=") == 0) {
        const CBMType *rt = ruby_eval_expr_type(ctx, right);
        if (rt && rt->kind == CBM_TYPE_NAMED) {
            const CBMVarBinding *cur = cbm_scope_lookup_binding(ctx->current_scope, vname);
            if (!cur)
                result = rt; /* nil || Foo.new → Foo */
            else if (cur->type && cur->type->kind == CBM_TYPE_NAMED &&
                     strcmp(cur->type->data.named.qualified_name, rt->data.named.qualified_name) ==
                         0)
                result = rt;
        }
    }
    ruby_scope_assign(ctx, vname, result);
}

/* ── PASS 2: resolution walk ────────────────────────────────────── */

/* The default values of a parameter list (`def m(a, b = word)`). A name of the list
 * itself is a parameter wherever it stands. */
static void ruby_resolve_defaults(RubyLSPContext *ctx, TSNode params) {
    uint32_t n = ts_node_is_null(params) ? 0 : ts_node_named_child_count(params);
    for (uint32_t i = 0; i < n; i++)
        ruby_resolve_calls_in_node(
            ctx, ts_node_child_by_field_name(ts_node_named_child(params, i), "value", 5));
}

/* Process one method/singleton_method definition node. `def` is a scope
 * gate: the body starts from a FRESH scope holding only its parameters. */
static void ruby_process_method(RubyLSPContext *ctx, TSNode node, bool singleton) {
    CBMScope *saved_scope = ctx->current_scope;
    const char *saved_func = ctx->enclosing_func_qn;
    bool saved_singleton = ctx->in_singleton_method;

    ctx->current_scope = cbm_scope_push(ctx->arena, NULL);
    ctx->in_singleton_method = singleton;
    ruby_bind_params_unknown(ctx, ts_node_child_by_field_name(node, "parameters", 10));

    TSNode name = ts_node_child_by_field_name(node, "name", 4);
    char *mname = ts_node_is_null(name) ? NULL : ruby_node_text(ctx, name);
    if (mname && mname[0]) {
        const char *owner = ctx->enclosing_class_qn ? ctx->enclosing_class_qn : ctx->module_qn;
        if (owner)
            ctx->enclosing_func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", owner, mname);
        else
            ctx->enclosing_func_qn = cbm_arena_strdup(ctx->arena, mname);
    }

    /* A body the parser did not understand hides what it assigns. */
    bool saved_words_off = ctx->words_off;
    bool saved_unsure = ctx->block_self_unsure;
    int saved_implicit = ctx->implicit_params;
    ctx->words_off = ts_node_has_error(node);
    ctx->block_self_unsure = false;
    ctx->implicit_params = 0;

    ruby_resolve_defaults(ctx, ts_node_child_by_field_name(node, "parameters", 10));
    TSNode body = ts_node_child_by_field_name(node, "body", 4);
    if (!ts_node_is_null(body))
        ruby_resolve_calls_in_node(ctx, body);

    ctx->words_off = saved_words_off;
    ctx->block_self_unsure = saved_unsure;
    ctx->implicit_params = saved_implicit;
    ctx->current_scope = saved_scope;
    ctx->enclosing_func_qn = saved_func;
    ctx->in_singleton_method = saved_singleton;
}

/* Process a block / do-block / lambda: a CHAINED scope (closures see the
 * enclosing locals) in which the block parameters shadow as UNKNOWN. */
static void ruby_process_block(RubyLSPContext *ctx, TSNode node) {
    CBMScope *saved_scope = ctx->current_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    TSNode params = ts_node_child_by_field_name(node, "parameters", 10);
    ruby_bind_params_unknown(ctx, params);
    bool implicit = ts_node_is_null(params);
    ctx->implicit_params += implicit;
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (ts_node_is_null(c))
            continue;
        /* Parameters were consumed above; walking them would be harmless
         * (identifiers are not calls) but default values may hold calls. */
        ruby_resolve_calls_in_node(ctx, c);
    }
    ctx->implicit_params -= implicit;
    ctx->current_scope = saved_scope;
}

/* Process a class/module node during PASS 2: update nesting + enclosing
 * class, then walk the body from a fresh scope (class bodies are scope
 * gates too). */
static void ruby_process_class_body(RubyLSPContext *ctx, TSNode node) {
    RubyClassFrame fr;
    if (!ruby_class_enter(ctx, node, &fr))
        return;
    CBMScope *saved_scope = ctx->current_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, NULL);

    TSNode body = ts_node_child_by_field_name(node, "body", 4);
    if (!ts_node_is_null(body))
        ruby_resolve_calls_in_node(ctx, body);

    ctx->current_scope = saved_scope;
    ruby_class_leave(ctx, &fr);
}

/* False for `def obj.run`: the method of one object, whose class is not the one
 * around it. */
static bool ruby_def_is_of_class(RubyLSPContext *ctx, TSNode def) {
    TSNode object = ts_node_child_by_field_name(def, "object", 6);
    if (ts_node_is_null(object) || strcmp(ts_node_type(object), "self") == 0)
        return true;
    const char *name = ctx->enclosing_class_qn ? strrchr(ctx->enclosing_class_qn, '.') : NULL;
    const char *last = name ? strrchr(name, ':') : NULL;
    return name && ruby_text_is(ctx->source, object, last ? last + 1 : name + 1);
}

static void ruby_resolve_calls_in_node(RubyLSPContext *ctx, TSNode node) {
    if (ctx->walk_depth >= CBM_LSP_RUBY_MAX_WALK_DEPTH) {
        ctx->words_off = true; /* what is skipped may assign a local */
        return;
    }
    ctx->walk_depth++;
    ruby_resolve_calls_in_node_inner(ctx, node);
    ctx->walk_depth--;
}

static void ruby_resolve_calls_in_node_inner(RubyLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *k = ts_node_type(node);
    /* A lambda that is itself the argument of a call (ruby_block_keeps_self). */
    bool passed = ctx->lambda_passed;
    ctx->lambda_passed = false;

    if (strcmp(k, "class") == 0 || strcmp(k, "module") == 0) {
        ruby_process_class_body(ctx, node);
        return;
    }
    if (strcmp(k, "singleton_class") == 0) {
        /* `class << self` — methods inside are singleton methods. */
        bool saved = ctx->in_singleton_method;
        bool saved_hidden = ctx->caller_hidden;
        ctx->in_singleton_method = true;
        ctx->caller_hidden = true;
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++)
            ruby_resolve_calls_in_node(ctx, ts_node_named_child(node, i));
        ctx->in_singleton_method = saved;
        ctx->caller_hidden = saved_hidden;
        return;
    }
    if (strcmp(k, "method") == 0 || strcmp(k, "singleton_method") == 0) {
        bool singleton = ctx->in_singleton_method || strcmp(k, "singleton_method") == 0;
        bool saved_hidden = ctx->caller_hidden;
        ctx->caller_hidden = saved_hidden || !ruby_def_is_of_class(ctx, node);
        if (ctx->block_depth > 0) {
            /* A def inside a block. Inside a class body the extractor emits
             * no def for it, so no row could ever join: skip it. At top
             * level the extractor emits a plain Function, so typed-receiver
             * calls in its body may resolve — but its `self` is whatever
             * the block's DSL made it, so bare and self. calls emit nothing. */
            if (ctx->enclosing_class_qn) {
                ctx->caller_hidden = saved_hidden;
                return;
            }
            bool saved = ctx->self_unknown;
            ctx->self_unknown = true;
            ruby_process_method(ctx, node, singleton);
            ctx->self_unknown = saved;
            ctx->caller_hidden = saved_hidden;
            return;
        }
        ruby_process_method(ctx, node, singleton);
        ctx->caller_hidden = saved_hidden;
        return;
    }
    if (strcmp(k, "block") == 0 || strcmp(k, "do_block") == 0 || strcmp(k, "lambda") == 0) {
        bool saved = ctx->block_self_unsure;
        ctx->block_self_unsure = saved || passed;
        ctx->block_depth++;
        ruby_process_block(ctx, node);
        ctx->block_depth--;
        ctx->block_self_unsure = saved;
        return;
    }

    if (strcmp(k, "identifier") == 0) {
        ruby_resolve_word(ctx, node);
        return;
    }
    if (strcmp(k, "alias") == 0 || strcmp(k, "undef") == 0 ||
        strcmp(k, "variable_reference_pattern") == 0)
        return; /* their names are no expressions; `^x` needs a local x */
    if (strcmp(k, "pair") == 0 && ts_node_is_null(ts_node_child_by_field_name(node, "value", 5))) {
        TSNode key = ts_node_child_by_field_name(node, "key", 3);
        if (!ts_node_is_null(key) && strcmp(ts_node_type(key), "hash_key_symbol") == 0)
            ruby_resolve_word(ctx, key); /* `f(x:)` passes x: a local or a call */
        return;
    }

    if (strcmp(k, "assignment") == 0)
        ruby_process_assignment(ctx, node);
    else if (strcmp(k, "operator_assignment") == 0)
        ruby_process_operator_assignment(ctx, node);
    else if (strcmp(k, "exception_variable") == 0)
        ruby_bind_pattern(ctx, ts_node_named_child(node, 0), 0);
    else if (strcmp(k, "for") == 0 || strcmp(k, "in_clause") == 0)
        ruby_bind_pattern(ctx, ts_node_child_by_field_name(node, "pattern", 7), 0);
    else if (strcmp(k, "binary") == 0)
        ruby_bind_captures(ctx, node);
    else if (strcmp(k, "match_pattern") == 0 || strcmp(k, "test_pattern") == 0) {
        ruby_resolve_calls_in_node(ctx, ts_node_child_by_field_name(node, "value", 5));
        TSNode pattern = ts_node_child_by_field_name(node, "pattern", 7);
        ruby_bind_pattern(ctx, pattern, 0);
        ruby_resolve_calls_in_node(ctx, pattern);
        return;
    }

    bool saved_words_off = ctx->words_off;
    bool saved_unsure = ctx->block_self_unsure;
    TSNode method_name = {0};
    bool defined_test = false;
    TSNode unsure_block = {0}; /* may run with another self */
    TSNode unsure_args = {0};  /* so may a lambda in them */
    bool wraps = passed && (strcmp(k, "argument_list") == 0 || strcmp(k, "pair") == 0 ||
                            strcmp(k, "block_argument") == 0 || ruby_is_literal(node));
    if (strcmp(k, "unary") == 0) {
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        defined_test = !ts_node_is_null(op) && ruby_text_is(ctx->source, op, "defined?");
        ctx->words_off = ctx->words_off || defined_test; /* asks, calls nothing */
    }

    if (strcmp(k, "call") == 0) {
        TSNode meth = ts_node_child_by_field_name(node, "method", 6);
        method_name = meth;
        if (!ts_node_is_null(meth) && strcmp(ts_node_type(meth), "super") == 0)
            ruby_resolve_super(ctx, node);
        else
            ruby_eval_call_type(ctx, node, true);
        if (ruby_call_rebinds_self(ctx, node)) {
            /* Receiver and arguments are ordinary expressions; the block
             * body runs with a `self` this resolver cannot name. */
            TSNode blk = ts_node_child_by_field_name(node, "block", 5);
            uint32_t cc = ts_node_child_count(node);
            for (uint32_t i = 0; i < cc; i++) {
                TSNode c = ts_node_child(node, i);
                if (ts_node_is_null(c) || ts_node_eq(c, method_name))
                    continue;
                if (ts_node_eq(c, blk)) {
                    bool saved = ctx->self_unknown;
                    ctx->self_unknown = true;
                    ruby_resolve_calls_in_node(ctx, c);
                    ctx->self_unknown = saved;
                } else {
                    ruby_resolve_calls_in_node(ctx, c);
                }
            }
            return;
        }
        if (ts_node_is_null(ts_node_child_by_field_name(node, "receiver", 8)) &&
            !ts_node_is_null(meth) && ruby_text_is(ctx->source, meth, "using"))
            ctx->refined = true; /* to the end of the file (or class body) */
        /* Recurse into receiver/arguments/blocks for nested calls. */
        if (ctx->word_calls) {
            bool keeps = ruby_block_keeps_self(ctx, node);
            if (!keeps || (passed && ruby_makes_lambda(ctx, node)))
                unsure_block = ts_node_child_by_field_name(node, "block", 5);
            if (!keeps)
                unsure_args = ts_node_child_by_field_name(node, "arguments", 9);
        }
    } else if (strcmp(k, "super") == 0) {
        /* Bare `super` (no argument list) appears as a standalone node. */
        ruby_resolve_super(ctx, node);
        return;
    }

    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (ts_node_is_null(c) || (!ts_node_is_null(method_name) && ts_node_eq(c, method_name)))
            continue;
        if (!ts_node_is_null(unsure_block) && ts_node_eq(c, unsure_block))
            ctx->block_self_unsure = true;
        ctx->lambda_passed = wraps || (!ts_node_is_null(unsure_args) && ts_node_eq(c, unsure_args));
        ruby_resolve_calls_in_node(ctx, c);
        ctx->lambda_passed = false;
        ctx->block_self_unsure = saved_unsure;
    }
    if (defined_test)
        ctx->words_off = saved_words_off;
}

/* ── PASS 1: class/mixin/method collection ──────────────────────── */

/* Register one method into the registry with the proper receiver key. */
static void ruby_register_method(RubyLSPContext *ctx, CBMTypeRegistry *reg, const char *owner_qn,
                                 const char *mname, bool singleton) {
    if (!mname || !mname[0])
        return;
    CBMRegisteredFunc rf;
    memset(&rf, 0, sizeof(rf));
    rf.min_params = -1;
    const char *owner = owner_qn ? owner_qn : ctx->module_qn;
    rf.qualified_name = owner ? cbm_arena_sprintf(ctx->arena, "%s.%s", owner, mname)
                              : cbm_arena_strdup(ctx->arena, mname);
    rf.short_name = cbm_arena_strdup(ctx->arena, mname);
    if (owner_qn) {
        rf.receiver_type = singleton ? cbm_arena_sprintf(ctx->arena, "%s.self", owner_qn)
                                     : cbm_arena_strdup(ctx->arena, owner_qn);
    }
    const CBMType **rets = (const CBMType **)cbm_arena_alloc(ctx->arena, 2 * sizeof(*rets));
    if (rets) {
        rets[0] = cbm_type_unknown();
        rets[1] = NULL;
    }
    rf.signature = cbm_type_func(ctx->arena, NULL, NULL, rets);
    cbm_registry_add_func(reg, rf);
}

/* PASS-1 refs are nesting-scoped: the finalize step resolves superclass and
 * mixin references once the class table is complete, so PASS 1 records raw
 * dotted refs plus the nesting string active at the declaration site
 * (packed as "<nesting>|<ref>" when nesting is set). */
static const char *ruby_pack_ref(RubyLSPContext *ctx, const char *ref) {
    const char *nest = ctx->nesting ? ctx->nesting : "";
    if (!nest[0])
        return ref;
    return cbm_arena_sprintf(ctx->arena, "%s|%s", nest, ref);
}

/* Resolve a packed "<nesting>|<ref>" (or bare "<ref>") against the class
 * table + stdlib, honoring the recorded lexical nesting. */
static const char *ruby_resolve_packed_ref(RubyLSPContext *ctx, const char *packed) {
    if (!packed)
        return NULL;
    const char *bar = strchr(packed, '|');
    const char *saved_nesting = ctx->nesting;
    const char *ref = packed;
    if (bar) {
        ctx->nesting = cbm_arena_strndup(ctx->arena, packed, (size_t)(bar - packed));
        ref = bar + 1;
    } else {
        ctx->nesting = "";
    }
    const char *qn = ruby_resolve_constant(ctx, ref);
    ctx->nesting = saved_nesting;
    return qn;
}

/* Bare ref portion of a packed "<nesting>|<ref>" string. */
static const char *ruby_packed_bare_ref(const char *packed) {
    if (!packed)
        return NULL;
    const char *bar = strchr(packed, '|');
    const char *ref = bar ? bar + 1 : packed;
    return ref[0] == '.' ? ref + 1 : ref;
}

/* Interpret a class-body `include X` / `prepend X` / `extend X` call,
 * recording the mixin with the nesting packed for finalize-time resolve. */
static void ruby_collect_mixin_call(RubyLSPContext *ctx, TSNode call) {
    if (!ctx->enclosing_class_qn)
        return;
    TSNode meth = ts_node_child_by_field_name(call, "method", 6);
    TSNode recv = ts_node_child_by_field_name(call, "receiver", 8);
    if (ts_node_is_null(meth))
        return;
    if (!ts_node_is_null(recv) && strcmp(ts_node_type(recv), "self") != 0)
        return; /* not a bare/self class-body macro */
    char *mname = ruby_node_text(ctx, meth);
    if (!mname)
        return;
    RubyMixinKind kind;
    if (strcmp(mname, "include") == 0)
        kind = RUBY_MIXIN_INCLUDE;
    else if (strcmp(mname, "prepend") == 0)
        kind = RUBY_MIXIN_PREPEND;
    else if (strcmp(mname, "extend") == 0)
        kind = RUBY_MIXIN_EXTEND;
    else
        return;
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    if (ts_node_is_null(args))
        return;
    uint32_t nc = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < nc; i++) {
        const char *mpath = ruby_const_path(ctx, ts_node_named_child(args, i));
        if (!mpath)
            continue; /* `extend self` etc. — not a constant */
        ruby_add_mixin(ctx, ctx->enclosing_class_qn, ruby_pack_ref(ctx, mpath), kind);
    }
}

static void ruby_pass1_class(RubyLSPContext *ctx, TSNode node, bool is_module) {
    RubyClassFrame fr;
    if (!ruby_class_enter(ctx, node, &fr))
        return;
    RubyClassInfo *ci = ruby_add_class(ctx, fr.path, fr.qn, is_module);

    /* Superclass: `class C < Base` — the `superclass` field wraps the
     * expression after `<`. The ref is resolved from the DECLARING scope
     * (the frame just pushed does not apply to its own superclass), so pack
     * it with the outer nesting. */
    if (ci && !is_module && !ci->superclass_ref) {
        TSNode sup = ts_node_child_by_field_name(node, "superclass", 10);
        if (!ts_node_is_null(sup)) {
            uint32_t sc = ts_node_named_child_count(sup);
            for (uint32_t i = 0; i < sc; i++) {
                const char *spath = ruby_const_path(ctx, ts_node_named_child(sup, i));
                if (spath) {
                    const char *inner = ctx->nesting;
                    ctx->nesting = fr.saved_nesting;
                    ci->superclass_ref = ruby_pack_ref(ctx, spath);
                    ctx->nesting = inner;
                    break;
                }
            }
        }
    }

    TSNode body = ts_node_child_by_field_name(node, "body", 4);
    if (!ts_node_is_null(body))
        ruby_pass1_scan(ctx, body);
    ruby_class_leave(ctx, &fr);
}

static void ruby_pass1_scan(RubyLSPContext *ctx, TSNode node) {
    if (ctx->walk_depth >= CBM_LSP_RUBY_MAX_WALK_DEPTH)
        return;
    ctx->walk_depth++;
    ruby_pass1_scan_inner(ctx, node);
    ctx->walk_depth--;
}

/* Registry under construction during PASS 1 (methods are registered as
 * they are discovered). Held in a file-scope slot only for the duration of
 * cbm_run_ruby_lsp's pass-1 invocation — single-threaded per file. */
static void ruby_pass1_scan_inner(RubyLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *k = ts_node_type(node);

    if (strcmp(k, "class") == 0) {
        ruby_pass1_class(ctx, node, false);
        return;
    }
    if (strcmp(k, "module") == 0) {
        ruby_pass1_class(ctx, node, true);
        return;
    }
    if (strcmp(k, "singleton_class") == 0) {
        bool saved = ctx->in_singleton_method;
        ctx->in_singleton_method = true;
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++)
            ruby_pass1_scan(ctx, ts_node_named_child(node, i));
        ctx->in_singleton_method = saved;
        return;
    }
    if (strcmp(k, "method") == 0 || strcmp(k, "singleton_method") == 0) {
        /* A def inside a block (`class_methods do … end`, `included do …
         * end`, a describe group) is not a method of the enclosing
         * class/module — and not a file-level function either. */
        if (ctx->block_depth > 0)
            return;
        bool singleton = ctx->in_singleton_method || strcmp(k, "singleton_method") == 0;
        TSNode name = ts_node_child_by_field_name(node, "name", 4);
        char *mname = ts_node_is_null(name) ? NULL : ruby_node_text(ctx, name);
        if (ctx->build_reg)
            ruby_register_method(ctx, ctx->build_reg, ctx->enclosing_class_qn, mname, singleton);
        return; /* method bodies are PASS-2 territory */
    }
    if (strcmp(k, "call") == 0 && ctx->block_depth == 0) {
        /* `include X` inside a block (`included do include X end`,
         * `Foo.class_eval { include X }`) applies to some other module. */
        TSNode meth = ts_node_child_by_field_name(node, "method", 6);
        if (!ts_node_is_null(meth)) {
            char *mn = ruby_node_text(ctx, meth);
            if (mn && (strcmp(mn, "include") == 0 || strcmp(mn, "prepend") == 0 ||
                       strcmp(mn, "extend") == 0)) {
                ruby_collect_mixin_call(ctx, node);
                return;
            }
        }
    }

    bool is_block =
        strcmp(k, "block") == 0 || strcmp(k, "do_block") == 0 || strcmp(k, "lambda") == 0;
    if (is_block)
        ctx->block_depth++;
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (!ts_node_is_null(c))
            ruby_pass1_scan(ctx, c);
    }
    if (is_block)
        ctx->block_depth--;
}

/* Finalize PASS 1: resolve superclass + mixin references now that the class
 * table is complete. */
static void ruby_finalize_refs(RubyLSPContext *ctx) {
    for (int i = 0; i < ctx->class_count; i++) {
        RubyClassInfo *ci = &ctx->classes[i];
        if (ci->superclass_ref) {
            ci->superclass_qn = ruby_resolve_packed_ref(ctx, ci->superclass_ref);
            /* Keep the bare ref spelling for AR-model heuristics. */
            ci->superclass_ref = ruby_packed_bare_ref(ci->superclass_ref);
        }
    }
    for (int i = 0; i < ctx->mixin_count; i++) {
        RubyMixinInfo *mi = &ctx->mixins[i];
        mi->module_qn = ruby_resolve_packed_ref(ctx, mi->module_ref);
        mi->module_ref = ruby_packed_bare_ref(mi->module_ref);
    }
}

/* ── PASS 1.5: instance-variable type inference ─────────────────── */

/* Statically evaluate `Const.new` / `A::B.new` without scope context. */
static const char *ruby_static_ctor_type(RubyLSPContext *ctx, TSNode expr) {
    if (ts_node_is_null(expr) || strcmp(ts_node_type(expr), "call") != 0)
        return NULL;
    TSNode meth = ts_node_child_by_field_name(expr, "method", 6);
    TSNode recv = ts_node_child_by_field_name(expr, "receiver", 8);
    if (ts_node_is_null(meth) || ts_node_is_null(recv))
        return NULL;
    char *mname = ruby_node_text(ctx, meth);
    if (!mname || strcmp(mname, "new") != 0)
        return NULL;
    const char *cpath = ruby_const_path(ctx, recv);
    if (!cpath)
        return NULL;
    return ruby_resolve_constant(ctx, cpath);
}

/* Observe one write to `@x` (the `left` node) with right-hand side `right`.
 * Only a RESOLVED `Const.new` types the ivar; `nil` is neutral (a common
 * reset that says nothing about the type); every other right-hand side —
 * an unresolved constant's `.new`, a method result, a parameter, a literal
 * — latches the conflict, exactly like two different constructors do. */
static void ruby_ivar_observe_write(RubyLSPContext *ctx, TSNode left, TSNode right) {
    char *ivar = ruby_node_text(ctx, left);
    if (!ivar || !ivar[0])
        return;
    if (!ts_node_is_null(right) && strcmp(ts_node_type(right), "nil") == 0)
        return;
    const char *tqn = ruby_static_ctor_type(ctx, right);
    if (tqn)
        ruby_add_ivar(ctx, ctx->enclosing_class_qn, ivar, tqn);
    else
        ruby_ivar_mark_conflict(ctx, ctx->enclosing_class_qn, ivar);
}

/* Latch every instance variable named on the left of a multiple assignment
 * (`@a, @b = ...`): per-element typing is not attempted. */
static void ruby_ivar_conflict_assignment_list(RubyLSPContext *ctx, TSNode lhs) {
    if (ts_node_is_null(lhs))
        return;
    const char *k = ts_node_type(lhs);
    if (strcmp(k, "instance_variable") == 0) {
        char *ivar = ruby_node_text(ctx, lhs);
        if (ivar && ivar[0])
            ruby_ivar_mark_conflict(ctx, ctx->enclosing_class_qn, ivar);
        return;
    }
    if (strcmp(k, "left_assignment_list") == 0 || strcmp(k, "destructured_left_assignment") == 0 ||
        strcmp(k, "rest_assignment") == 0) {
        uint32_t nc = ts_node_named_child_count(lhs);
        for (uint32_t i = 0; i < nc; i++)
            ruby_ivar_conflict_assignment_list(ctx, ts_node_named_child(lhs, i));
    }
}

static void ruby_ivar_scan(RubyLSPContext *ctx, TSNode node) {
    if (ctx->walk_depth >= CBM_LSP_RUBY_MAX_WALK_DEPTH)
        return;
    ctx->walk_depth++;
    ruby_ivar_scan_inner(ctx, node);
    ctx->walk_depth--;
}

static void ruby_ivar_scan_inner(RubyLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *k = ts_node_type(node);

    if (strcmp(k, "class") == 0 || strcmp(k, "module") == 0) {
        RubyClassFrame fr;
        if (!ruby_class_enter(ctx, node, &fr))
            return;
        TSNode body = ts_node_child_by_field_name(node, "body", 4);
        if (!ts_node_is_null(body))
            ruby_ivar_scan(ctx, body);
        ruby_class_leave(ctx, &fr);
        return;
    }

    if (ctx->enclosing_class_qn) {
        if (strcmp(k, "assignment") == 0) {
            TSNode left = ts_node_child_by_field_name(node, "left", 4);
            TSNode right = ts_node_child_by_field_name(node, "right", 5);
            if (!ts_node_is_null(left)) {
                const char *lk = ts_node_type(left);
                if (strcmp(lk, "instance_variable") == 0)
                    ruby_ivar_observe_write(ctx, left, right);
                else if (strcmp(lk, "left_assignment_list") == 0)
                    ruby_ivar_conflict_assignment_list(ctx, left);
            }
        } else if (strcmp(k, "operator_assignment") == 0) {
            /* `@x ||= Const.new` is the memoised-constructor idiom and counts
             * as a constructor assignment; any other operator is an untyped
             * write. */
            TSNode left = ts_node_child_by_field_name(node, "left", 4);
            TSNode op = ts_node_child_by_field_name(node, "operator", 8);
            TSNode right = ts_node_child_by_field_name(node, "right", 5);
            if (!ts_node_is_null(left) && strcmp(ts_node_type(left), "instance_variable") == 0) {
                char *optxt = ts_node_is_null(op) ? NULL : ruby_node_text(ctx, op);
                if (optxt && strcmp(optxt, "||=") == 0) {
                    ruby_ivar_observe_write(ctx, left, right);
                } else {
                    char *ivar = ruby_node_text(ctx, left);
                    if (ivar && ivar[0])
                        ruby_ivar_mark_conflict(ctx, ctx->enclosing_class_qn, ivar);
                }
            }
        }
    }

    /* A block that rebinds `self` writes ivars on some OTHER object; do not
     * attribute them to the enclosing class. */
    TSNode skip_blk = {0};
    if (strcmp(k, "call") == 0 && ruby_call_rebinds_self(ctx, node))
        skip_blk = ts_node_child_by_field_name(node, "block", 5);

    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (!ts_node_is_null(c) && !(!ts_node_is_null(skip_blk) && ts_node_eq(c, skip_blk)))
            ruby_ivar_scan(ctx, c);
    }
}

/* ── public API ─────────────────────────────────────────────────── */

void ruby_lsp_init(RubyLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                   const CBMTypeRegistry *registry, const char *module_qn,
                   CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->registry = registry;
    ctx->module_qn = module_qn;
    ctx->nesting = "";
    ctx->resolved_calls = out;
    ctx->current_scope = cbm_scope_push(arena, NULL);

    const char *dbg = getenv("CBM_LSP_DEBUG");
    ctx->debug = (dbg && dbg[0]);
}

/* ── entry: cbm_run_ruby_lsp ────────────────────────────────────── */

void cbm_run_ruby_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                      TSNode root) {
    if (!result || !arena || ts_node_is_null(root))
        return;

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);

    /* Phase A: stdlib (Ruby core + curated Rails surface). */
    cbm_ruby_stdlib_register(&reg, arena);

    const char *module_qn = result->module_qn;

    RubyLSPContext ctx;
    ruby_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, &result->resolved_calls);

    /* Phase B: PASS 1 — collect classes/modules, mixins, and methods from
     * the AST (methods register directly into `reg`; the AST is ground
     * truth for the instance-vs-singleton split the defs don't carry). */
    ctx.build_reg = &reg;
    ruby_pass1_scan(&ctx, root);
    ctx.build_reg = NULL;
    ruby_finalize_refs(&ctx);

    /* Finalize the registry for O(1) lookups — index allocations go to a
     * per-call scratch arena that dies with this call (see perl_lsp.c). */
    CBMArena idx_arena;
    cbm_arena_init(&idx_arena);
    cbm_registry_finalize_into(&reg, &idx_arena);

    /* Phase B.5: PASS 1.5 — instance-variable types (needs the finished
     * class table + registry for constant resolution). */
    ctx.nesting = "";
    ctx.enclosing_class_qn = NULL;
    ruby_ivar_scan(&ctx, root);

    /* Phase C: PASS 2 — resolution walk. */
    ctx.nesting = "";
    ctx.enclosing_class_qn = NULL;
    ctx.enclosing_func_qn = NULL;
    ctx.in_singleton_method = false;
    ruby_resolve_calls_in_node(&ctx, root);

    if (ctx.debug) {
        fprintf(stderr, "[ruby_lsp] module_qn=%s defs=%d resolved=%d classes=%d mixins=%d\n",
                module_qn ? module_qn : "(null)", result->defs.count, result->resolved_calls.count,
                ctx.class_count, ctx.mixin_count);
        for (int i = 0; i < result->resolved_calls.count; i++) {
            CBMResolvedCall *r = &result->resolved_calls.items[i];
            fprintf(stderr, "[ruby_lsp]   %s -> %s [%s %.2f]\n", r->caller_qn, r->callee_qn,
                    r->strategy, r->confidence);
        }
    }

    cbm_arena_destroy(&idx_arena);
}

/* ── cross-file: shared registry ────────────────────────────────── */

extern const TSLanguage *tree_sitter_ruby(void);

/* Raw spelling of a cross-file class def below its module: the part of its QN
 * after the module QN ("proj.app.models.user.Admin.Sub::User" with module
 * "proj.app.models.user" → "Admin.Sub::User"), i.e. the extractor's frames
 * joined by '.', each frame as written. NULL when the shape is odd. */
static const char *ruby_cross_class_suffix(const CBMLSPDef *d) {
    if (!d->qualified_name)
        return NULL;
    if (d->def_module_qn && d->def_module_qn[0]) {
        size_t mlen = strlen(d->def_module_qn);
        if (strncmp(d->qualified_name, d->def_module_qn, mlen) == 0 &&
            d->qualified_name[mlen] == '.') {
            return d->qualified_name + mlen + 1;
        }
    }
    return d->short_name;
}

/* The superclass a class def carries (first "|"-separated base, since Ruby
 * has single inheritance; a legacy "< Base" spelling is tolerated), in the
 * dotted form constant lookup uses. NULL when none. */
static const char *ruby_def_superclass_ref(CBMArena *arena, const CBMLSPDef *d) {
    if (!d->embedded_types || !d->embedded_types[0])
        return NULL;
    const char *start = d->embedded_types;
    while (*start == '<' || *start == ' ' || *start == '\t')
        start++;
    const char *bar = strchr(start, '|');
    char *raw = bar ? cbm_arena_strndup(arena, start, (size_t)(bar - start))
                    : cbm_arena_strdup(arena, start);
    if (!raw || !raw[0])
        return NULL;
    return ruby_dotted(arena, raw);
}

/* Insert entry `idx` (already stored in sh->classes) into one hash index. */
/* Insert entry `idx` into the QN index. */
static void ruby_shared_insert_qn(CBMRubyCrossRegistry *sh, int idx) {
    unsigned i = ruby_hash(sh->classes[idx].qn) & sh->slot_mask;
    while (sh->by_qn[i])
        i = (i + 1) & sh->slot_mask;
    sh->by_qn[i] = idx + 1;
}

typedef struct {
    int head;            /* owning merged record (table index) */
    int cls;             /* declaring entry (table index) */
    const char *decl_qn; /* its QN, the canonical order key */
    int seq;             /* position among that declaration's macros */
    RubyMixinKind kind;
    const char *ref; /* dotted constant */
} RubyMixinTmp;

static int ruby_mixin_tmp_cmp(const void *a, const void *b) {
    const RubyMixinTmp *x = (const RubyMixinTmp *)a;
    const RubyMixinTmp *y = (const RubyMixinTmp *)b;
    if (x->head != y->head)
        return x->head < y->head ? -1 : 1;
    int c = strcmp(x->decl_qn, y->decl_qn);
    return c ? c : x->seq - y->seq;
}

/* Resolve every declaration's include/prepend/extend macros once, from the
 * scope that declared them, into the merged record of their constant, so a
 * class's mixins are visible from every file. Order is canonical (declaring QN,
 * then source order), so it does not depend on def order. An unresolvable
 * module keeps module_qn NULL: lookups then fail closed. */
static bool ruby_build_shared_mixins(CBMRubyCrossRegistry *sh, CBMArena *arena, RubyLSPContext *ctx,
                                     const char **decl_mixins, const char **body_nesting) {
    int total = 0;
    for (int i = 0; i < sh->class_count; i++) {
        if (!decl_mixins[i])
            continue;
        total++;
        for (const char *p = decl_mixins[i]; *p; p++)
            if (*p == '|')
                total++;
    }
    if (!total)
        return true;
    RubyMixinTmp *tmp = (RubyMixinTmp *)cbm_arena_alloc(arena, (size_t)total * sizeof(*tmp));
    if (!tmp)
        return false;
    int n = 0;
    for (int i = 0; i < sh->class_count; i++) {
        const char *p = decl_mixins[i];
        int seq = 0;
        while (p && *p) {
            const char *end = strchr(p, '|');
            size_t len = end ? (size_t)(end - p) : strlen(p);
            if (len > 2 && p[1] == ':' && (p[0] == 'i' || p[0] == 'p' || p[0] == 'e') &&
                n < total) {
                tmp[n].head = sh->classes[i].group_head - 1;
                tmp[n].cls = i;
                tmp[n].decl_qn = sh->classes[i].qn;
                tmp[n].seq = seq++;
                tmp[n].kind = p[0] == 'i'   ? RUBY_MIXIN_INCLUDE
                              : p[0] == 'p' ? RUBY_MIXIN_PREPEND
                                            : RUBY_MIXIN_EXTEND;
                tmp[n].ref = ruby_dotted(arena, cbm_arena_strndup(arena, p + 2, len - 2));
                n++;
            }
            p = end ? end + 1 : NULL;
        }
    }
    if (!n)
        return true;
    qsort(tmp, (size_t)n, sizeof(*tmp), ruby_mixin_tmp_cmp);
    sh->mixins = (RubyMixinInfo *)cbm_arena_alloc(arena, (size_t)n * sizeof(RubyMixinInfo));
    if (!sh->mixins)
        return false;
    for (int i = 0; i < n; i++) {
        RubyClassInfo *head = &sh->classes[tmp[i].head];
        if (head->mixin_n == 0)
            head->mixin_start = i;
        head->mixin_n++;
        RubyMixinInfo *mi = &sh->mixins[i];
        memset(mi, 0, sizeof(*mi));
        mi->owner_qn = head->qn;
        mi->module_ref = tmp[i].ref;
        mi->kind = tmp[i].kind;
        ctx->nesting = body_nesting[tmp[i].cls];
        ctx->caller_root = sh->classes[tmp[i].cls].root;
        mi->module_qn = ruby_resolve_constant(ctx, tmp[i].ref);
    }
    sh->mixin_count = n;
    return true;
}

typedef struct {
    int head;
    const char *decl_qn;
    int seq;
    char mark;
    const char *nesting; /* of the declaring body: its constants resolve there */
    const char *root;
    const char *ref;
    int self;   /* the head a `prepend self` names, or -1 */
    bool guest; /* said by a test or a script of a class of the library */
} RubyBodyMixinTmp;

static int ruby_body_mixin_cmp(const void *a, const void *b) {
    const RubyBodyMixinTmp *x = (const RubyBodyMixinTmp *)a;
    const RubyBodyMixinTmp *y = (const RubyBodyMixinTmp *)b;
    if (x->head != y->head)
        return x->head < y->head ? -1 : 1;
    int c = strcmp(x->decl_qn, y->decl_qn);
    return c ? c : x->seq - y->seq;
}

static void ruby_body_name_set(CBMRubyCrossRegistry *sh, int head, const char *name,
                               unsigned bits) {
    unsigned i = ruby_body_name_slot(sh, head, name);
    while (sh->body_names[i].name &&
           (sh->body_names[i].head != head || strcmp(sh->body_names[i].name, name) != 0))
        i = (i + 1) & sh->body_name_mask;
    sh->body_names[i].name = name;
    sh->body_names[i].head = head;
    sh->body_names[i].bits |= bits;
}

/* The superclass of every merged class, once. Classes that are each other's
 * superclass are no one program's: their chains end at once. */
static void ruby_link_superclasses(const CBMRubyCrossRegistry *sh, RubyBody *bodies, int *walk) {
    for (int i = 0; i < sh->class_count; i++) {
        const RubyClassInfo *s = sh->classes[i].group_head == i + 1
                                     ? ruby_shared_head(sh, sh->classes[i].superclass_qn)
                                     : NULL;
        bodies[i].super = s ? (int)(s - sh->classes) : -1;
        walk[i] = 0;
    }
    for (int i = 0; i < sh->class_count; i++) { /* walk[h]: the walk that saw h first, + 1 */
        int h = i;
        while (h >= 0 && !walk[h]) {
            walk[h] = i + 1;
            h = bodies[h].super;
        }
        while (h >= 0 && walk[h] == i + 1) { /* back on its own way: a cycle */
            int next = bodies[h].super;
            bodies[h].super = -1;
            bodies[h].flags |= RUBY_BODY_CUT;
            h = next;
        }
    }
    /* What a superclass does to its subclasses, from the top down: `walk` is the stack. */
    for (int i = 0; i < sh->class_count; i++) {
        int count = 0;
        for (int h = i; h >= 0 && !(bodies[h].flags & RUBY_BODY_LINKED); h = bodies[h].super) {
            bodies[h].flags |= RUBY_BODY_LINKED;
            walk[count++] = h;
        }
        while (count > 0) {
            int h = walk[--count];
            int up = bodies[h].super;
            if (up >= 0 && (bodies[up].flags & (RUBY_BODY_HEIR | RUBY_BODY_CHANGES_HEIRS)))
                bodies[h].flags |= RUBY_BODY_HEIR;
        }
    }
}

/* Which merged classes several programs declare. A test or a script sees the library it
 * is for, and the library does not see it: its declarations leave a class of one
 * program what it is, unless the superclass comes from them. `home` is scratch: of each
 * head, the first declaration of a program. */
static void ruby_mark_programs(const CBMRubyCrossRegistry *sh, RubyBody *bodies, int *home) {
    for (int i = 0; i < sh->class_count; i++)
        home[i] = -1;
    for (int guests = 0; guests < 2; guests++) {
        for (int i = 0; i < sh->class_count; i++) {
            const RubyClassInfo *c = &sh->classes[i];
            int head = c->group_head - 1;
            if (c->guest != (guests != 0))
                continue;
            if (home[head] < 0)
                home[head] = i;
            const RubyClassInfo *first = &sh->classes[home[head]];
            if (c->superclass_ref && !c->guest)
                bodies[head].flags |= RUBY_BODY_HAS_SUPER;
            if (strcmp(c->place, first->place) == 0)
                continue;
            bool guest = c->guest && !first->guest &&
                         (!c->superclass_ref || (bodies[head].flags & RUBY_BODY_HAS_SUPER));
            bodies[head].flags |= guest ? RUBY_BODY_GUESTS : RUBY_BODY_SPREAD;
        }
    }
}

/* `Other.include(M)` of the facts, "<kind><Other><<M>", as the entry that the body of
 * Other would have, or false when Other is no class of the project. Tests, examples and
 * scripts change a class for themselves alone: one that they declare, too. */
static bool ruby_outside_mixin(CBMRubyCrossRegistry *sh, CBMArena *arena, RubyLSPContext *ctx,
                               const char *text, size_t len, const char *place, bool guest,
                               RubyBodyMixinTmp *out) {
    const char *cut = (const char *)memchr(text, '<', len);
    if (!cut)
        return false;
    ctx->nesting = out->nesting;
    ctx->caller_root = out->root;
    const char *qn = ruby_resolve_constant(
        ctx, ruby_dotted(arena, cbm_arena_strndup(arena, text + 1, (size_t)(cut - text) - 1)));
    const RubyClassInfo *other = ruby_shared_head(sh, qn);
    if (!other || (guest && strcmp(other->place, place) != 0 &&
                   !(sh->bodies[other - sh->classes].flags & RUBY_BODY_SPREAD)))
        return false;
    out->mark = text[0];
    out->head = (int)(other - sh->classes);
    size_t n = len - (size_t)(cut - text) - 1;
    if (n != 4 || memcmp(cut + 1, "self", 4) != 0)
        out->self = -1;
    out->ref = ruby_dotted(arena, cbm_arena_strndup(arena, cut + 1, n));
    sh->bodies[out->head].flags |= RUBY_BODY_SPLIT;
    return true;
}

/* The record of a declaration in the merged table, or NULL: a file's own facts
 * ("File") belong to no class. */
static const RubyClassInfo *ruby_facts_owner(const CBMRubyCrossRegistry *sh, const CBMLSPDef *d) {
    return d->lang == CBM_LANG_RUBY && !d->receiver_type
               ? ruby_shared_find(sh, sh->by_qn, d->qualified_name)
               : NULL;
}

/* One entry of a '|'-separated fact list; `*at` moves on to the next. */
static bool ruby_next_fact(const char **at, char *mark, const char **text, size_t *len) {
    const char *p = *at;
    if (!p || !*p)
        return false;
    const char *end = strchr(p, '|');
    size_t n = end ? (size_t)(end - p) : strlen(p);
    *mark = p[0];
    *text = n > 2 ? p + 2 : "";
    *len = n > 2 ? n - 2 : 0;
    *at = end ? end + 1 : NULL;
    return true;
}

/* Merge the body facts of every declaration (cbm_ruby_body_facts) into the
 * record of its constant. Linear in the facts' text. */
static bool ruby_build_bodies(CBMRubyCrossRegistry *sh, CBMArena *arena, RubyLSPContext *ctx,
                              const CBMLSPDef *defs, int def_count, const char **body_nesting) {
    size_t n = (size_t)(sh->class_count ? sh->class_count : 1);
    RubyBody *bodies = (RubyBody *)cbm_arena_alloc(arena, n * sizeof(RubyBody));
    int *walk = (int *)cbm_arena_alloc(arena, n * sizeof(int));
    if (!bodies || !walk)
        return false;
    memset(bodies, 0, n * sizeof(RubyBody));
    ruby_mark_programs(sh, bodies, walk);
    int entries = 0;
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        const RubyClassInfo *cls = ruby_facts_owner(sh, d);
        if (cls) {
            RubyBody *b = &bodies[cls->group_head - 1];
            b->flags |= b->flags & RUBY_BODY_DECLARED ? RUBY_BODY_SPLIT : RUBY_BODY_DECLARED;
        }
        if (d->lang != CBM_LANG_RUBY || !d->ruby_body)
            continue;
        entries++;
        for (const char *p = d->ruby_body; *p; p++)
            entries += *p == '|';
    }
    sh->bodies = bodies;
    if (!entries) {
        ruby_link_superclasses(sh, bodies, walk);
        return true;
    }
    unsigned slots = 16;
    while (slots < (unsigned)entries * 2u)
        slots <<= 1;
    sh->body_name_mask = slots - 1;
    sh->body_names = (RubyBodyName *)cbm_arena_alloc(arena, slots * sizeof(RubyBodyName));
    RubyBodyMixinTmp *tmp =
        (RubyBodyMixinTmp *)cbm_arena_alloc(arena, (size_t)entries * sizeof(*tmp) * 2);
    if (!sh->body_names || !tmp) {
        sh->bodies = NULL;
        return false;
    }
    memset(sh->body_names, 0, slots * sizeof(RubyBodyName));
    int mixins = 0;
    bool macros = false;
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (d->lang != CBM_LANG_RUBY || !d->ruby_body)
            continue;
        const RubyClassInfo *cls = ruby_facts_owner(sh, d);
        int head = cls ? cls->group_head - 1 : -1;
        RubyBodyMixinTmp entry = {.head = head,
                                  .self = head,
                                  .decl_qn = d->qualified_name,
                                  .guest =
                                      cls && cls->guest && (bodies[head].flags & RUBY_BODY_GUESTS),
                                  .nesting = cls ? body_nesting[cls - sh->classes] : "",
                                  .root = ruby_package_root(arena, d->def_module_qn)};
        bool guest = false;
        const char *place = ruby_program_place(arena, d->def_module_qn, &guest);
        const char *at = d->ruby_body;
        char mark = 0;
        const char *text = NULL;
        size_t len = 0;
        while (ruby_next_fact(&at, &mark, &text, &len)) {
            const char *name = strchr("dDmgbn", mark) ? cbm_arena_strndup(arena, text, len) : NULL;
            RubyBodyMixinTmp one = entry;
            one.seq = mixins;
            switch (mark) {
            case 'b':
                ruby_body_name_set(sh, RUBY_ANY_CLASS, name, RUBY_NAME_REBINDS);
                break;
            case 'n':
                ruby_body_name_set(sh, RUBY_ANY_CLASS, name, RUBY_NAME_MIXES);
                break;
            case 'o':
                if (!ruby_outside_mixin(sh, arena, ctx, text, len, place, guest, &one))
                    break;
                if (one.mark == '*') { /* anything may come first, on both sides */
                    one.mark = 'q';
                    tmp[mixins++] = one;
                    one.mark = 'p';
                }
                tmp[mixins++] = one;
                break;
            default:
                if (!cls)
                    break;
                switch (mark) {
                case 'd':
                    ruby_body_name_set(sh, head, name, RUBY_NAME_INSTANCE);
                    break;
                case 'D':
                    ruby_body_name_set(sh, head, name, RUBY_NAME_CLASS);
                    break;
                case 'm':
                    ruby_body_name_set(sh, head, name, RUBY_NAME_MENTIONED);
                    break;
                case 'g':
                    ruby_body_name_set(sh, head, name, RUBY_NAME_GIVEN);
                    bodies[head].flags |= RUBY_BODY_GIVES_NAMES;
                    break;
                case 'x':
                    bodies[head].flags |= RUBY_BODY_INSTANCE_OPEN;
                    break;
                case 'X':
                    bodies[head].flags |= RUBY_BODY_CLASS_OPEN;
                    break;
                case 'h':
                    bodies[head].flags |= RUBY_BODY_GIVES_INSTANCE;
                    break;
                case 'H':
                    bodies[head].flags |= RUBY_BODY_GIVES_CLASS;
                    break;
                case 'w':
                    bodies[head].flags |= RUBY_BODY_GIVES;
                    break;
                case 'y':
                    bodies[head].flags |= RUBY_BODY_CHANGES_HEIRS;
                    break;
                case 'u':
                case 'U':
                    macros = true;
                    break;
                default: /* i p e q */
                    one.self = -1;
                    one.mark = mark;
                    one.ref = ruby_dotted(arena, cbm_arena_strndup(arena, text, len));
                    tmp[mixins++] = one;
                    break;
                }
            }
        }
    }
    /* Macros, once every method of the project is known. */
    for (int i = 0; macros && i < def_count; i++) {
        const RubyClassInfo *cls = defs[i].ruby_body ? ruby_facts_owner(sh, &defs[i]) : NULL;
        const char *at = cls ? defs[i].ruby_body : NULL;
        char mark = 0;
        const char *text = NULL;
        size_t len = 0;
        while (ruby_next_fact(&at, &mark, &text, &len)) {
            if (mark != 'u' && mark != 'U')
                continue;
            unsigned bits =
                ruby_body_name_bits(sh, RUBY_ANY_CLASS, cbm_arena_strndup(arena, text, len));
            if (bits & (RUBY_NAME_MIXES | RUBY_NAME_REBINDS))
                bodies[cls->group_head - 1].flags |=
                    mark == 'u' ? RUBY_BODY_INSTANCE_OPEN | RUBY_BODY_CLASS_OPEN
                                : RUBY_BODY_GIVES_INSTANCE | RUBY_BODY_GIVES_CLASS;
        }
    }
    ruby_link_superclasses(sh, bodies, walk);
    if (!mixins)
        return true;
    qsort(tmp, (size_t)mixins, sizeof(*tmp), ruby_body_mixin_cmp);
    sh->body_mixins =
        (RubyBodyMixin *)cbm_arena_alloc(arena, (size_t)mixins * sizeof(RubyBodyMixin));
    if (!sh->body_mixins) {
        sh->bodies = NULL;
        return false;
    }
    for (int i = 0; i < mixins; i++) {
        RubyBody *b = &bodies[tmp[i].head];
        if (b->mixin_n == 0)
            b->mixin_start = i;
        else if (strcmp(tmp[i].decl_qn, tmp[i - 1].decl_qn) != 0) /* no order between them */
            b->flags |= RUBY_BODY_INSTANCE_TIES | RUBY_BODY_CLASS_TIES;
        b->mixin_n++;
        ctx->nesting = tmp[i].nesting;
        ctx->caller_root = tmp[i].root;
        const RubyClassInfo *m = tmp[i].self >= 0
                                     ? &sh->classes[tmp[i].self]
                                     : ruby_shared_head(sh, ruby_resolve_constant(ctx, tmp[i].ref));
        sh->body_mixins[i].mark = (char)tolower((unsigned char)tmp[i].mark);
        sh->body_mixins[i].maybe = tmp[i].mark < 'a' || tmp[i].guest;
        sh->body_mixins[i].module = m ? (int)(m - sh->classes) : RUBY_PLACE_UNKNOWN;
    }
    return true;
}

/* Slot of (root, path) in the by-path index, or -1 when absent. */
static int ruby_shared_path_slot(const CBMRubyCrossRegistry *sh, const char *root,
                                 const char *path) {
    unsigned i = ruby_hash_root_path(root, path) & sh->slot_mask;
    while (sh->by_path[i]) {
        CBM_LSP_WORK(1);
        const RubyClassInfo *c = &sh->classes[sh->by_path[i] - 1];
        if (strcmp(c->root, root) == 0 && strcmp(c->path, path) == 0)
            return (int)i;
        i = (i + 1) & sh->slot_mask;
    }
    return -1;
}

/* Descending QN order: the registry answers a repeated name with the entry
 * registered last, so registering the largest QN first makes the smallest win. */
static int ruby_def_qn_cmp(const void *a, const void *b) {
    const CBMLSPDef *x = *(const CBMLSPDef *const *)a;
    const CBMLSPDef *y = *(const CBMLSPDef *const *)b;
    return strcmp(y->qualified_name, x->qualified_name);
}

CBMRubyCrossRegistry *cbm_ruby_build_cross_registry(CBMArena *arena, CBMLSPDef *defs,
                                                    int def_count) {
    if (!arena)
        return NULL;
    CBMRubyCrossRegistry *sh = (CBMRubyCrossRegistry *)cbm_arena_alloc(arena, sizeof(*sh));
    if (!sh)
        return NULL;
    memset(sh, 0, sizeof(*sh));
    cbm_registry_init(&sh->reg, arena);
    cbm_ruby_stdlib_register(&sh->reg, arena);

    int max_classes = 0;
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (d->lang == CBM_LANG_RUBY && d->label &&
            (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Module") == 0))
            max_classes++;
    }
    unsigned slots = 16;
    while (slots < (unsigned)max_classes * 2u)
        slots <<= 1;
    sh->slot_mask = slots - 1;
    sh->by_qn = (int *)cbm_arena_alloc(arena, slots * sizeof(int));
    sh->by_path = (int *)cbm_arena_alloc(arena, slots * sizeof(int));
    sh->by_pp = (int *)cbm_arena_alloc(arena, slots * sizeof(int));
    sh->classes = (RubyClassInfo *)cbm_arena_alloc(arena, (size_t)(max_classes ? max_classes : 1) *
                                                              sizeof(RubyClassInfo));
    const char **decl_nesting = (const char **)cbm_arena_alloc(
        arena, (size_t)(max_classes ? max_classes : 1) * sizeof(const char *));
    /* Per entry: the raw mixin macros and the full nesting its body resolves
     * them in. */
    const char **decl_mixins = (const char **)cbm_arena_alloc(
        arena, (size_t)(max_classes ? max_classes : 1) * sizeof(const char *));
    const char **body_nesting = (const char **)cbm_arena_alloc(
        arena, (size_t)(max_classes ? max_classes : 1) * sizeof(const char *));
    if (!sh->by_qn || !sh->by_path || !sh->by_pp || !sh->classes || !decl_nesting || !decl_mixins ||
        !body_nesting)
        return NULL;
    memset(sh->by_qn, 0, slots * sizeof(int));
    memset(sh->by_path, 0, slots * sizeof(int));
    memset(sh->by_pp, 0, slots * sizeof(int));

    /* Ruby constants live in one global namespace, so every project class is
     * a resolution candidate. Pass A: one entry per declaration, and per
     * constant path the entry with the smallest QN becomes the group head, so
     * the head does not depend on def order (a full build and the incremental
     * closure route order defs differently). */
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label || d->lang != CBM_LANG_RUBY)
            continue;
        if (strcmp(d->label, "Class") != 0 && strcmp(d->label, "Module") != 0)
            continue;
        const char *suffix = ruby_cross_class_suffix(d);
        if (!suffix)
            continue;
        if (ruby_shared_find(sh, sh->by_qn, d->qualified_name))
            continue; /* the same class body seen again — one entry per QN */
        const char *path = ruby_declared_path(ruby_dotted(arena, suffix));
        int n = sh->class_count++;
        RubyClassInfo *ci = &sh->classes[n];
        memset(ci, 0, sizeof(*ci));
        ci->path = path;
        ci->root = ruby_package_root(arena, d->def_module_qn);
        ci->place = ruby_program_place(arena, d->def_module_qn, &ci->guest);
        ci->qn = d->qualified_name;
        ci->is_module = strcmp(d->label, "Module") == 0;
        const char *own_name = strrchr(path, '.');
        for (int k = 0; ruby_plain_block_classes[k]; k++) {
            if (strcmp(own_name ? own_name + 1 : path, ruby_plain_block_classes[k]) == 0)
                sh->block_classes |= 1u << k;
        }
        if (!ci->is_module)
            ci->superclass_ref = ruby_def_superclass_ref(arena, d);
        /* Declaring scope = every frame but the last; the superclass is
         * resolved from there, as in the per-file pass. */
        const char *last = strrchr(suffix, '.');
        decl_nesting[n] = last ? cbm_arena_strndup(arena, suffix, (size_t)(last - suffix)) : "";
        decl_mixins[n] = d->mixin_refs;
        body_nesting[n] = suffix;
        ruby_shared_insert_qn(sh, n);
        int slot = ruby_shared_path_slot(sh, ci->root, path);
        if (slot < 0) {
            unsigned h = ruby_hash_root_path(ci->root, path) & sh->slot_mask;
            while (sh->by_path[h])
                h = (h + 1) & sh->slot_mask;
            sh->by_path[h] = n + 1;
        } else if (strcmp(ci->qn, sh->classes[sh->by_path[slot] - 1].qn) < 0)
            sh->by_path[slot] = n + 1;
    }
    for (int i = 0; i < sh->class_count; i++) {
        RubyClassInfo *ci = &sh->classes[i];
        ci->group_head = sh->by_path[ruby_shared_path_slot(sh, ci->root, ci->path)];
    }
    /* Summarize each path before resolving superclass references. Count roots,
     * not declarations: the declaration with a superclass need not be its
     * package's group head. Two roots with a superclass fail closed. (A Ruby
     * module reaches this table labelled Class, so it cannot be told apart.) */
    for (int i = 0; i < sh->class_count; i++) {
        RubyClassInfo *ci = &sh->classes[i];
        unsigned h = ruby_hash(ci->path) & sh->slot_mask;
        while (sh->by_pp[h] && strcmp(sh->classes[sh->by_pp[h] - 1].path, ci->path) != 0)
            h = (h + 1) & sh->slot_mask;
        if (!sh->by_pp[h])
            sh->by_pp[h] = ci->group_head;
        RubyClassInfo *first = &sh->classes[sh->by_pp[h] - 1];
        if (ci->group_head != sh->by_pp[h])
            first->multiple_roots = true;
        if (ci->superclass_ref && first->defining_head && first->defining_head != ci->group_head)
            first->defining_head = -1;
        else if (ci->superclass_ref)
            first->defining_head = ci->group_head;
    }
    for (int i = 0; i < sh->class_count; i++) {
        RubyClassInfo *head = &sh->classes[i];
        if (head->group_head == i + 1)
            head->defining_head = ruby_shared_find_path(sh, head->path)->defining_head;
    }

    /* Pass B: methods, in a fixed QN order so a name defined by two reopenings
     * resolves to the smallest QN whatever the def order. Each registers under its
     * group head's QN (the merged record), so a lookup is one probe however
     * many files reopen the class; the def keeps its own file's QN. A method
     * registers on exactly one key: the instance key, or "<qn>.self" for a
     * `def self.m` / `class << self` method. Registering on both would let an
     * instance call hit a singleton method of the same name and stop there,
     * never reaching the inherited instance method Ruby would call. */
    CBMLSPDef **fdefs = (CBMLSPDef **)cbm_arena_alloc(arena, (size_t)(def_count ? def_count : 1) *
                                                                 sizeof(CBMLSPDef *));
    if (!fdefs)
        return NULL;
    int fcount = 0;
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (d->qualified_name && d->short_name && d->label && d->lang == CBM_LANG_RUBY &&
            (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0))
            fdefs[fcount++] = d;
    }
    qsort(fdefs, (size_t)fcount, sizeof(fdefs[0]), ruby_def_qn_cmp);
    for (int i = 0; i < fcount; i++) {
        const CBMLSPDef *d = fdefs[i];
        const RubyClassInfo *owner = ruby_shared_head(sh, d->receiver_type);
        const char *receiver = owner ? owner->qn : d->receiver_type;
        CBMRegisteredFunc rf;
        memset(&rf, 0, sizeof(rf));
        rf.min_params = -1;
        rf.qualified_name = d->qualified_name;
        rf.short_name = d->short_name;
        rf.receiver_type =
            receiver && d->is_singleton ? cbm_arena_sprintf(arena, "%s.self", receiver) : receiver;
        const CBMType **rets =
            (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
        if (rets) {
            rets[0] = cbm_type_unknown();
            rets[1] = NULL;
        }
        rf.signature = cbm_type_func(arena, NULL, NULL, rets);
        cbm_registry_add_func(&sh->reg, rf);
    }

    cbm_registry_finalize(&sh->reg);
    /* Two files define one method of a class: which one Ruby runs depends on
     * the order they load in. */
    for (int i = 0; i < fcount; i++) {
        const CBMLSPDef *d = fdefs[i];
        const RubyClassInfo *owner = ruby_shared_head(sh, d->receiver_type);
        if (!owner)
            continue;
        const CBMRegisteredFunc *f = cbm_registry_lookup_method(
            &sh->reg, d->is_singleton ? cbm_arena_sprintf(arena, "%s.self", owner->qn) : owner->qn,
            d->short_name);
        if (f && f >= sh->reg.funcs && f < sh->reg.funcs + sh->reg.func_count &&
            strcmp(f->qualified_name, d->qualified_name) != 0)
            sh->reg.funcs[f - sh->reg.funcs].flags |= CBM_FUNC_FLAG_AMBIGUOUS_BINDING;
    }
    sh->reg.read_only = true; /* sealed: shared across resolve workers */

    /* Resolve each superclass against the complete table, once, from the
     * scope that declared it. */
    RubyLSPContext ctx;
    ruby_lsp_init(&ctx, arena, "", 0, &sh->reg, NULL, NULL);
    ctx.shared = sh;
    for (int i = 0; i < sh->class_count; i++) {
        RubyClassInfo *ci = &sh->classes[i];
        if (!ci->superclass_ref)
            continue;
        ctx.nesting = decl_nesting[i];
        ctx.caller_root = ci->root;
        ci->superclass_qn = ruby_resolve_constant(&ctx, ci->superclass_ref);
        ci->superclass_ref = ruby_packed_bare_ref(ci->superclass_ref);
    }
    /* The merged record's superclass comes from the smallest-QN declaration
     * that has one, when the head itself declares none. */
    int *provider = (int *)cbm_arena_alloc(arena, (size_t)(sh->class_count ? sh->class_count : 1) *
                                                      sizeof(int));
    if (!provider)
        return NULL;
    for (int i = 0; i < sh->class_count; i++)
        provider[i] = -1;
    for (int i = 0; i < sh->class_count; i++) {
        const RubyClassInfo *ci = &sh->classes[i];
        int h = ci->group_head - 1;
        if (!ci->superclass_ref || sh->classes[h].superclass_ref)
            continue;
        if (provider[h] < 0 || strcmp(ci->qn, sh->classes[provider[h]].qn) < 0)
            provider[h] = i;
    }
    for (int h = 0; h < sh->class_count; h++) {
        if (provider[h] < 0)
            continue;
        sh->classes[h].superclass_ref = sh->classes[provider[h]].superclass_ref;
        sh->classes[h].superclass_qn = sh->classes[provider[h]].superclass_qn;
    }
    if (!ruby_build_shared_mixins(sh, arena, &ctx, decl_mixins, body_nesting))
        return NULL;
    if (!ruby_build_bodies(sh, arena, &ctx, defs, def_count, body_nesting))
        return NULL;
    return sh;
}

/* ── cross-file: per-file entry ─────────────────────────────────── */

void cbm_run_ruby_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, const CBMRubyCrossRegistry *shared,
                                          const char **import_names, const char **import_qns,
                                          int import_count, TSTree *cached_tree,
                                          CBMResolvedCallArray *out, CBMCallArray *word_calls) {
    if (!arena || !source || !out || !shared)
        return;

    RubyLSPContext ctx;
    ruby_lsp_init(&ctx, arena, source, source_len, &shared->reg, module_qn, out);
    ctx.shared = shared;
    ctx.caller_root = ruby_package_root(arena, module_qn);
    ctx.import_names = import_names;
    ctx.import_qns = import_qns;
    ctx.import_count = import_count;
    ctx.word_calls = word_calls;
    bool guest = false;
    ctx.word_place = ruby_program_place(arena, module_qn, &guest);

    /* Parse if the pipeline didn't hand us a cached tree. */
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        TSParser *parser = ts_parser_new();
        if (!parser)
            return;
        const TSLanguage *lang = tree_sitter_ruby();
        if (!ts_parser_set_language(parser, lang)) {
            ts_parser_delete(parser);
            return;
        }
        tree = ts_parser_parse_string(parser, NULL, source, (uint32_t)source_len);
        ts_parser_delete(parser);
        if (!tree)
            return;
        owns_tree = true;
    }
    TSNode root = ts_tree_root_node(tree);

    /* PASS 1 over this file's AST only: its own classes, mixins and
     * nesting-packed superclass refs. build_reg stays NULL — methods and every
     * other file's classes come from the shared registry, which is never
     * written. */
    ruby_pass1_scan(&ctx, root);
    ruby_finalize_refs(&ctx);

    /* PASS 1.5 + PASS 2. */
    ctx.nesting = "";
    ctx.enclosing_class_qn = NULL;
    ruby_ivar_scan(&ctx, root);

    ctx.nesting = "";
    ctx.enclosing_class_qn = NULL;
    ctx.enclosing_func_qn = NULL;
    ctx.in_singleton_method = false;
    ruby_resolve_calls_in_node(&ctx, root);

    if (owns_tree)
        ts_tree_delete(tree);
}

void cbm_run_ruby_lsp_cross(CBMArena *arena, const char *source, int source_len,
                            const char *module_qn, CBMLSPDef *defs, int def_count,
                            const char **import_names, const char **import_qns, int import_count,
                            TSTree *cached_tree, CBMResolvedCallArray *out,
                            CBMCallArray *word_calls) {
    if (!arena || !source || !out)
        return;
    CBMArena build;
    cbm_arena_init(&build);
    CBMRubyCrossRegistry *sh = cbm_ruby_build_cross_registry(&build, defs, def_count);
    if (sh) {
        cbm_run_ruby_lsp_cross_with_registry(arena, source, source_len, module_qn, sh, import_names,
                                             import_qns, import_count, cached_tree, out,
                                             word_calls);
    }
    cbm_arena_destroy(&build);
}
