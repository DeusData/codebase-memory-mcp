/* rust_lsp.c — Type-aware call resolution for Rust source files.
 *
 * Mirrors the structure of `go_lsp.c` and reverse-engineers the relevant
 * pieces of `rust-analyzer` (`hir-def/resolver.rs`,
 * `hir-ty/method_resolution.rs`, `hir-ty/infer.rs`) into a per-file walk
 * driven by tree-sitter-rust.
 *
 * The compilation unit is split into clearly-labelled sections:
 *
 *   1.  Init + helpers            (~150 lines)
 *   2.  Builtin / prelude tables  (~100 lines)
 *   3.  Path & use resolution     (~250 lines)
 *   4.  Type-AST → CBMType        (~250 lines)
 *   5.  Generic substitution      (~150 lines)
 *   6.  Expression evaluator      (~700 lines)
 *   7.  Method dispatch           (~400 lines)
 *   8.  Macro handling            (~200 lines)
 *   9.  Statement / pattern bind  (~400 lines)
 *   10. Function & file walk      (~250 lines)
 *   11. Per-file entry            (~250 lines)
 *   12. Cross-file + batch        (~250 lines)
 *
 * Total ~3300 lines, matching the depth of go_lsp.c (2750) and py_lsp.c
 * (3188). The code is structured so each section has a single coherent
 * responsibility — there are no surprise back-edges between sections.
 */

#include "rust_lsp.h"
#include "lsp_work.h"
#include "rust_cargo.h"
#include "../../../src/foundation/arena.h"
#include "../../../src/foundation/mem_core.h"
#include "../helpers.h"
#include <ctype.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ════════════════════════════════════════════════════════════════════
 * 1. Initialisation + arena helpers
 * ════════════════════════════════════════════════════════════════════ */

/* Forward declarations for early callers in the file. */
static void rust_resolve_calls_in_node(RustLSPContext *ctx, TSNode node);
static void rust_emit_resolved_call(RustLSPContext *ctx, const char *callee_qn,
                                    const char *strategy, float confidence);
static void rust_inject_syn_call(RustLSPContext *ctx, const char *callee_qn);
static bool rust_map_source_range(const RustLSPContext *ctx, uint32_t start, uint32_t end,
                                  uint32_t *mapped_start, uint32_t *mapped_end);
static void rust_emit_unresolved_call(RustLSPContext *ctx, const char *expr_text,
                                      const char *reason);
static const CBMType *rust_lookup_field(RustLSPContext *ctx, const char *type_qn,
                                        const char *field_name, int depth);
static const CBMRegisteredFunc *rust_lookup_method_in_trait(RustLSPContext *ctx,
                                                            const char *trait_qn,
                                                            const char *method_name,
                                                            bool allow_abstract);
static char *rust_node_text(RustLSPContext *ctx, TSNode node);
static const char *convert_path_to_qn(CBMArena *arena, const char *path);
static bool rust_type_derefs_to_first_arg(const char *type_qn);
static bool rust_type_wraps_first_arg(const char *type_qn);
static const char *rust_lookup_type_param_bound(RustLSPContext *ctx, const char *name);
static void rust_collect_bounds_from_text(RustLSPContext *ctx, const char *text);
static void rust_record_type_param_bound(RustLSPContext *ctx, const char *param_name,
                                         const char *trait_qn);
static void rust_bind_pattern(RustLSPContext *ctx, TSNode pattern, const CBMType *type);
static const CBMType *rust_eval_field_step(RustLSPContext *ctx, const CBMType *recv, TSNode field);

static const TSNode RUST_NO_NODE = {{0, 0, 0, 0}, NULL, NULL};

static const CBMType *rust_deref_step(RustLSPContext *ctx, const CBMType *t);

void rust_lsp_init(RustLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                   const CBMTypeRegistry *registry, const char *module_qn,
                   CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(RustLSPContext));
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->root_source = source;
    ctx->registry = registry;
    ctx->module_qn = module_qn;
    ctx->resolved_calls = out;
    ctx->current_scope = cbm_scope_push(arena, NULL);

    const char *dbg = getenv("CBM_LSP_DEBUG");
    ctx->debug = (dbg && dbg[0]);
}

/* Doubling-array push of a `(local, full-path)` use entry. */
void rust_lsp_add_use(RustLSPContext *ctx, const char *local_name, const char *module_path) {
    if (!ctx || !local_name || !module_path) {
        return;
    }
    if (ctx->use_count % 32 == 0) {
        int new_cap = ctx->use_count + 32;
        const char **nl =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(char *));
        const char **np =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(char *));
        if (!nl || !np) {
            return;
        }
        if (ctx->use_local_names && ctx->use_count > 0) {
            memcpy(nl, ctx->use_local_names, ctx->use_count * sizeof(char *));
            memcpy(np, ctx->use_module_paths, ctx->use_count * sizeof(char *));
        }
        ctx->use_local_names = nl;
        ctx->use_module_paths = np;
    }
    ctx->use_local_names[ctx->use_count] = cbm_arena_strdup(ctx->arena, local_name);
    ctx->use_module_paths[ctx->use_count] = cbm_arena_strdup(ctx->arena, module_path);
    ctx->use_count++;
}

void rust_lsp_add_glob(RustLSPContext *ctx, const char *module_qn) {
    if (!ctx || !module_qn) {
        return;
    }
    if (ctx->glob_count % 16 == 0) {
        int new_cap = ctx->glob_count + 16;
        const char **ng =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(char *));
        if (!ng) {
            return;
        }
        if (ctx->glob_module_qns && ctx->glob_count > 0) {
            memcpy(ng, ctx->glob_module_qns, ctx->glob_count * sizeof(char *));
        }
        ctx->glob_module_qns = ng;
    }
    ctx->glob_module_qns[ctx->glob_count++] = cbm_arena_strdup(ctx->arena, module_qn);
}

static char *rust_node_text(RustLSPContext *ctx, TSNode node) {
    return cbm_node_text(ctx->arena, node, ctx->source);
}

/* ════════════════════════════════════════════════════════════════════
 * 2. Builtin / prelude tables
 * ════════════════════════════════════════════════════════════════════ */

/* Rust primitive types that the grammar reports as `primitive_type`. */
static const char *RUST_PRIMITIVES[] = {"i8",   "i16",  "i32", "i64",  "i128",  "isize", "u8",
                                        "u16",  "u32",  "u64", "u128", "usize", "f32",   "f64",
                                        "bool", "char", "str", "()",   "!",     NULL};

static bool is_rust_primitive(const char *name) {
    if (!name) {
        return false;
    }
    for (const char **p = RUST_PRIMITIVES; *p; p++) {
        if (strcmp(*p, name) == 0) {
            return true;
        }
    }
    return false;
}

/* Names of macros that behave like println-family: side effects only,
 * return type `()`. */
static bool is_void_macro(const char *name) {
    if (!name) {
        return false;
    }
    static const char *m[] = {"println",
                              "print",
                              "eprintln",
                              "eprint",
                              "panic",
                              "unimplemented",
                              "todo",
                              "unreachable",
                              "assert",
                              "assert_eq",
                              "assert_ne",
                              "debug_assert",
                              "debug_assert_eq",
                              "debug_assert_ne",
                              "writeln",
                              "write",
                              NULL};
    for (const char **p = m; *p; p++) {
        if (strcmp(*p, name) == 0) {
            return true;
        }
    }
    return false;
}

/* Names of macros that produce a `String` value. */
static bool is_string_macro(const char *name) {
    if (!name) {
        return false;
    }
    return strcmp(name, "format") == 0 || strcmp(name, "concat") == 0 ||
           strcmp(name, "stringify") == 0 || strcmp(name, "env") == 0 ||
           strcmp(name, "include_str") == 0;
}

/* Prelude trait names whose method short-names we treat as universally
 * available (for emit-on-best-effort when we cannot pin down the trait
 * impl). Borrowed from `core::prelude::v1`. */
static bool is_prelude_trait_method(const char *method_name) {
    if (!method_name) {
        return false;
    }
    static const char *m[] = {/* Clone / Copy / Default */
                              "clone", "default",
                              /* PartialEq / Eq / PartialOrd / Ord */
                              "eq", "ne", "cmp", "partial_cmp", "lt", "le", "gt", "ge",
                              /* Hash */
                              "hash",
                              /* Display / Debug */
                              "fmt", "to_string",
                              /* From / Into / TryFrom / TryInto */
                              "from", "into", "try_from", "try_into",
                              /* AsRef / AsMut / Borrow / BorrowMut */
                              "as_ref", "as_mut", "borrow", "borrow_mut",
                              /* Deref */
                              "deref", "deref_mut",
                              /* Drop */
                              "drop",
                              /* Iterator (most-used subset) */
                              "next", "iter", "iter_mut", "into_iter", "map", "filter", "fold",
                              "for_each", "collect", "count", "sum", "max", "min", "any", "all",
                              "find", "position", "enumerate", "zip", "chain", "take", "skip",
                              "rev", "cloned", "copied", "by_ref", "step_by", "flat_map", "flatten",
                              "filter_map", "peekable",
                              /* Future */
                              "poll", NULL};
    for (const char **p = m; *p; p++) {
        if (strcmp(*p, method_name) == 0) {
            return true;
        }
    }
    return false;
}

/* ════════════════════════════════════════════════════════════════════
 * 3. Path & use resolution
 * ════════════════════════════════════════════════════════════════════ */

/* Return the last `::`-separated segment of a Rust path (`std::io::Read` →
 * `Read`). Pointer aliases into `path` — caller does not own. */
static const char *path_last_segment(const char *path) {
    if (!path || !path[0]) {
        return path;
    }
    const char *p = path;
    const char *last = path;
    while (*p) {
        if (p[0] == ':' && p[1] == ':') {
            last = p + 2;
            p += 2;
            continue;
        }
        p++;
    }
    return last;
}

/* Convert a Rust path with `::` separators into our internal QN form using
 * `.` separators. Always allocates a fresh string. */
static const char *convert_path_to_qn(CBMArena *arena, const char *path) {
    if (!path || !path[0]) {
        return path;
    }
    size_t len = strlen(path);
    char *out = (char *)cbm_arena_alloc(arena, len + 1);
    if (!out) {
        return path;
    }
    size_t j = 0;
    for (size_t i = 0; i < len; i++) {
        if (path[i] == ':' && i + 1 < len && path[i + 1] == ':') {
            out[j++] = '.';
            i++;
        } else {
            out[j++] = path[i];
        }
    }
    out[j] = '\0';
    return out;
}

/* In-place strip turbofish segments (`::<...>`) from a Rust path. The
 * grammar exposes paths like `Vec::<i32>::new` or `parse::<u32>(s)` —
 * the LSP cares about the underlying name, not the explicit type
 * arguments, so we collapse `head::<args>::tail` to `head::tail`.
 *
 * Modifies `path` in place. Safe on NULL. */
static void rust_strip_turbofish(char *path) {
    if (!path)
        return;
    char *read = path;
    char *write = path;
    while (*read) {
        if (read[0] == ':' && read[1] == ':' && read[2] == '<') {
            /* Skip ::< … > balanced. */
            int depth = 1;
            const char *p = read + 3;
            while (*p && depth > 0) {
                if (*p == '<')
                    depth++;
                else if (*p == '>')
                    depth--;
                p++;
            }
            read = (char *)p;
            continue;
        }
        *write++ = *read++;
    }
    *write = '\0';
}

/* In place: `Gen<T>` -> `Gen`, `foo::Bar<'a, T>` -> `foo::Bar` (#763). An
 * impl's self type keeps its generic arguments in the source text, but every
 * def-side QN (a method's receiver, the extractor's call scope) strips them.
 * Unstripped, the LSP's caller QN, `self`/`Self` dispatch and the return-type
 * harvest never matched a generic impl's methods. Text starting with `<` (a
 * qualified path) is left alone. Safe on NULL. */
static void rust_strip_impl_type_args(char *type_text) {
    if (!type_text) {
        return;
    }
    char *lt = strchr(type_text, '<');
    if (lt && lt > type_text) {
        *lt = '\0';
    }
}

/* Look up a `use` alias and return its fully-qualified module path,
 * or NULL if absent. The returned pointer aliases into the use map. */
static const char *rust_resolve_use(RustLSPContext *ctx, const char *local_name) {
    if (!ctx || !local_name) {
        return NULL;
    }
    /* The first use of this local name (lsp_name_rows.h): a scan per use made a
     * file of thousands of `use` items quadratic. */
    int i = cbm_name_rows_first(&ctx->use_rows, ctx->arena, ctx->use_local_names, ctx->use_count,
                                local_name);
    return i >= 0 ? ctx->use_module_paths[i] : NULL;
}

/* The Rust prelude is auto-imported into every module. We map each name
 * to its canonical QN so bare references (`String`, `Vec::new`, …)
 * resolve without an explicit `use`. The list mirrors `core::prelude::v1`
 * + `alloc::prelude` + `std::prelude::v1`. The mapping is consulted before
 * the project-local fallback so prelude names always win. */
typedef struct {
    const char *name;
    const char *qn;
} RustPreludeEntry;

static const RustPreludeEntry RUST_PRELUDE[] = {{"String", "alloc.string.String"},
                                                {"ToString", "alloc.string.ToString"},
                                                {"Vec", "alloc.vec.Vec"},
                                                {"VecDeque", "alloc.collections.VecDeque"},
                                                {"HashMap", "alloc.collections.HashMap"},
                                                {"BTreeMap", "alloc.collections.BTreeMap"},
                                                {"HashSet", "alloc.collections.HashSet"},
                                                {"BTreeSet", "alloc.collections.BTreeSet"},
                                                {"Box", "alloc.boxed.Box"},
                                                {"Rc", "alloc.rc.Rc"},
                                                {"Arc", "alloc.sync.Arc"},
                                                {"Option", "core.option.Option"},
                                                {"Some", "core.option.Option.Some"},
                                                {"None", "core.option.Option.None"},
                                                {"Result", "core.result.Result"},
                                                {"Ok", "core.result.Result.Ok"},
                                                {"Err", "core.result.Result.Err"},
                                                {"Iterator", "core.iter.Iterator"},
                                                {"IntoIterator", "core.iter.IntoIterator"},
                                                {"Future", "core.future.Future"},
                                                {"Clone", "core.clone.Clone"},
                                                {"Copy", "core.marker.Copy"},
                                                {"Send", "core.marker.Send"},
                                                {"Sync", "core.marker.Sync"},
                                                {"Default", "core.default.Default"},
                                                {"PartialEq", "core.cmp.PartialEq"},
                                                {"Eq", "core.cmp.Eq"},
                                                {"PartialOrd", "core.cmp.PartialOrd"},
                                                {"Ord", "core.cmp.Ord"},
                                                {"Hash", "core.hash.Hash"},
                                                {"Display", "core.fmt.Display"},
                                                {"Debug", "core.fmt.Debug"},
                                                {"From", "core.convert.From"},
                                                {"Into", "core.convert.Into"},
                                                {"TryFrom", "core.convert.TryFrom"},
                                                {"TryInto", "core.convert.TryInto"},
                                                {"AsRef", "core.convert.AsRef"},
                                                {"AsMut", "core.convert.AsMut"},
                                                {"Borrow", "core.borrow.Borrow"},
                                                {"BorrowMut", "core.borrow.BorrowMut"},
                                                {"Deref", "core.ops.Deref"},
                                                {"DerefMut", "core.ops.DerefMut"},
                                                {"Drop", "core.ops.Drop"},
                                                {"RefCell", "core.cell.RefCell"},
                                                {"Cell", "core.cell.Cell"},
                                                {"Mutex", "std.sync.Mutex"},
                                                {"RwLock", "std.sync.RwLock"},
                                                {"MutexGuard", "std.sync.MutexGuard"},
                                                {"RwLockReadGuard", "std.sync.RwLockReadGuard"},
                                                {"RwLockWriteGuard", "std.sync.RwLockWriteGuard"},
                                                {NULL, NULL}};

static const char *rust_lookup_prelude(const char *name) {
    if (!name)
        return NULL;
    for (const RustPreludeEntry *e = RUST_PRELUDE; e->name; e++) {
        if (strcmp(e->name, name) == 0)
            return e->qn;
    }
    return NULL;
}

/* Canonical trait-name index used while registries are still under
 * construction.  Every suffix of an interface QN is indexed, but a suffix is
 * usable only if all registrations with that spelling name the same QN.  This
 * makes raw cross-file paths (`Pinger`, `contract::Pinger`) O(1) to resolve
 * without the old leaf-first guess or an impls x types scan. */
typedef struct {
    CBMIdxMemo unique;
    CBMIdxMemo ambiguous;
    const char **qns;
    int qn_count;
} RustTraitNameIndex;

static void rust_trait_name_index_add(RustTraitNameIndex *index, CBMArena *arena, const char *key,
                                      int32_t qn_id) {
    if (!index || !arena || !key || !key[0] || qn_id < 0 || qn_id >= index->qn_count) {
        return;
    }
    int32_t previous = cbm_idxmemo_get(&index->unique, key);
    if (previous < 0) {
        cbm_idxmemo_put_if_absent(&index->unique, arena, key, qn_id);
        return;
    }
    const char *previous_qn = index->qns[previous];
    const char *current_qn = index->qns[qn_id];
    if (previous_qn && current_qn && strcmp(previous_qn, current_qn) != 0) {
        cbm_idxmemo_put_if_absent(&index->ambiguous, arena, key, 1);
    }
}

static void rust_trait_name_index_build(RustTraitNameIndex *index, CBMArena *arena,
                                        const CBMTypeRegistry *reg) {
    memset(index, 0, sizeof(*index));
    if (!arena || !reg) {
        return;
    }
    int total_traits = 0;
    for (const CBMTypeRegistry *link = reg; link; link = link->fallback) {
        for (int i = 0; i < link->type_count; i++) {
            if (link->types[i].is_interface && link->types[i].qualified_name) {
                total_traits++;
            }
        }
    }
    if (total_traits == 0) {
        return;
    }
    index->qns = (const char **)cbm_arena_alloc(arena, (size_t)total_traits * sizeof(*index->qns));
    if (!index->qns) {
        return;
    }
    for (const CBMTypeRegistry *link = reg; link; link = link->fallback) {
        for (int i = 0; i < link->type_count; i++) {
            const CBMRegisteredType *type = &link->types[i];
            if (!type->is_interface || !type->qualified_name) {
                continue;
            }
            int32_t qn_id = index->qn_count++;
            index->qns[qn_id] = type->qualified_name;
            const char *suffix = type->qualified_name;
            for (;;) {
                rust_trait_name_index_add(index, arena, suffix, qn_id);
                const char *dot = strchr(suffix, '.');
                if (!dot || !dot[1]) {
                    break;
                }
                suffix = dot + 1;
            }
        }
    }
}

static const char *rust_trait_name_index_lookup(const RustTraitNameIndex *index, const char *key) {
    if (!index || !key || cbm_idxmemo_get(&index->ambiguous, key) >= 0) {
        return NULL;
    }
    int32_t qn_id = cbm_idxmemo_get(&index->unique, key);
    if (qn_id < 0 || qn_id >= index->qn_count) {
        return NULL;
    }
    return index->qns[qn_id];
}

static const char *rust_canonical_impl_trait(CBMArena *arena, const RustTraitNameIndex *index,
                                             const char *raw_trait, const char *def_module_qn) {
    if (!arena || !index || !raw_trait || !raw_trait[0]) {
        return NULL;
    }
    while (isspace((unsigned char)*raw_trait)) {
        raw_trait++;
    }
    if (strncmp(raw_trait, "dyn ", 4) == 0) {
        raw_trait += 4;
    } else if (strncmp(raw_trait, "impl ", 5) == 0) {
        raw_trait += 5;
    }
    const char *normalized = convert_path_to_qn(arena, raw_trait);
    if (!normalized || !normalized[0]) {
        return NULL;
    }

    /* A bare/relative trait declared in the impl's own module is exact and
     * therefore wins even if another module declares the same leaf. */
    const char *relative = normalized;
    if (strncmp(relative, "self.", 5) == 0) {
        relative += 5;
    }
    if (def_module_qn && relative[0] && strncmp(relative, "crate.", 6) != 0 &&
        strncmp(relative, "super.", 6) != 0) {
        const char *local = cbm_arena_sprintf(arena, "%s.%s", def_module_qn, relative);
        const char *local_qn = rust_trait_name_index_lookup(index, local);
        if (local_qn) {
            return local_qn;
        }
    }

    const char *exact = rust_trait_name_index_lookup(index, normalized);
    if (exact) {
        return exact;
    }

    /* Prelude traits have canonical external QNs.  This remains fail-closed:
     * the canonical QN must actually be registered in this registry. */
    if (!strchr(normalized, '.')) {
        const char *prelude = rust_lookup_prelude(normalized);
        const char *prelude_qn = rust_trait_name_index_lookup(index, prelude);
        if (prelude_qn) {
            return prelude_qn;
        }
    }

    /* `crate::x::Trait` has no literal `crate` segment in extracted QNs.
     * Resolve its semantic tail only when globally unique. */
    const char *suffix = normalized;
    if (strncmp(suffix, "crate.", 6) == 0) {
        suffix += 6;
    } else {
        while (strncmp(suffix, "super.", 6) == 0) {
            suffix += 6;
        }
    }
    return rust_trait_name_index_lookup(index, suffix);
}

/* `text` past a leading `word`, or `text` itself when it does not start so. */
static const char *rust_skip_word(const char *text, const char *word) {
    size_t len = strlen(word);
    return strncmp(text, word, len) == 0 ? text + len : text;
}

/* The last segment of an impl's trait as written, kept only for a trait the
 * registry cannot name: `std::iter::FromIterator<u32>` -> `FromIterator`. A
 * `dyn `/`impl ` prefix and generic arguments are dropped; `::` and `.` both
 * separate. NULL when nothing is left, and NULL when a registered trait ends
 * in the same segment (unique or ambiguous in `index`): canonicalization then
 * failed for another reason, such as two project modules declaring that
 * trait, and the leaf could stand for a trait the impl does not name. NULL as
 * well when the impl's trait was canonicalized (`impl_trait_qn`). The probe
 * copy lives in `scratch`; only a kept leaf is copied into `arena`. */
static const char *rust_impl_trait_leaf(CBMArena *arena, CBMArena *scratch,
                                        const RustTraitNameIndex *index, const char *impl_trait_qn,
                                        const char *raw_trait) {
    if (impl_trait_qn || !arena || !scratch || !index || !raw_trait) {
        return NULL;
    }
    while (isspace((unsigned char)*raw_trait)) {
        raw_trait++;
    }
    raw_trait = rust_skip_word(rust_skip_word(raw_trait, "dyn "), "impl ");
    const char *start = raw_trait;
    const char *end = raw_trait;
    while (*end && *end != '<' && !isspace((unsigned char)*end)) {
        bool separator = *end == ':' || *end == '.';
        end++;
        if (separator) {
            start = end;
        }
    }
    if (end <= start) {
        return NULL;
    }
    size_t len = (size_t)(end - start);
    const char *probe = cbm_arena_strndup(scratch, start, len);
    if (!probe || cbm_idxmemo_get(&index->unique, probe) >= 0 ||
        cbm_idxmemo_get(&index->ambiguous, probe) >= 0) {
        return NULL;
    }
    return cbm_arena_strndup(arena, start, len);
}

static void rust_registered_type_add_embedded(CBMArena *arena, CBMRegisteredType *type,
                                              const char *embedded_qn) {
    if (!arena || !type || !embedded_qn || !embedded_qn[0]) {
        return;
    }
    int count = 0;
    if (type->embedded_types) {
        while (type->embedded_types[count]) {
            if (strcmp(type->embedded_types[count], embedded_qn) == 0) {
                return;
            }
            count++;
        }
    }
    const char **items =
        (const char **)cbm_arena_alloc(arena, (size_t)(count + 2) * sizeof(*items));
    if (!items) {
        return;
    }
    for (int i = 0; i < count; i++) {
        items[i] = type->embedded_types[i];
    }
    items[count] = embedded_qn;
    items[count + 1] = NULL;
    type->embedded_types = items;
}

/* Strip a leading `&` / `&mut` reference prefix from a textual type so we
 * can compare the inner head segment against builtins. */
static const char *skip_ref_prefix(const char *text) {
    if (!text) {
        return text;
    }
    while (*text == '&' || isspace((unsigned char)*text)) {
        text++;
    }
    if (strncmp(text, "mut ", 4) == 0) {
        text += 4;
        while (isspace((unsigned char)*text)) {
            text++;
        }
    }
    /* Also strip a single explicit lifetime: `'a ` */
    if (*text == '\'') {
        text++;
        while (*text && (isalnum((unsigned char)*text) || *text == '_')) {
            text++;
        }
        while (isspace((unsigned char)*text)) {
            text++;
        }
    }
    return text;
}

/* Resolve an otherwise-relative multi-segment type only when its head is an
 * explicit top-level `mod head;` declaration and exactly one graph-qualified
 * candidate exists. Rust filename-stem QNs do not encode whether a source is
 * a crate root, so both the child and sibling layouts are tested and any
 * ambiguity stays unresolved. No short-name/suffix guess is admitted. */
static const char *rust_registered_relative_path(RustLSPContext *ctx, const char *normalized) {
    if (!ctx || !ctx->arena || !ctx->registry || !ctx->module_qn || !normalized || !normalized[0]) {
        return NULL;
    }
    const char *head_end = strchr(normalized, '.');
    if (!head_end || head_end == normalized) {
        return NULL;
    }
    char *head = cbm_arena_strndup(ctx->arena, normalized, (size_t)(head_end - normalized));
    if (!head || cbm_idxmemo_get(&ctx->declared_modules, head) < 0) {
        return NULL;
    }

    const char *current = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, normalized);
    const char *parent_end = strrchr(ctx->module_qn, '.');
    const char *parent =
        parent_end ? cbm_arena_sprintf(ctx->arena, "%.*s.%s", (int)(parent_end - ctx->module_qn),
                                       ctx->module_qn, normalized)
                   : NULL;
    bool current_exists = current && cbm_registry_lookup_type(ctx->registry, current);
    bool parent_exists = parent && cbm_registry_lookup_type(ctx->registry, parent);
    if (current_exists == parent_exists) {
        return NULL;
    }
    return current_exists ? current : parent;
}

/* Resolve a Rust *path expression* (e.g. `Foo::bar` or `crate::x::y`)
 * into a canonical QN. The resolver cascades through these rules,
 * matching what `rust-analyzer`'s name resolver does at the path level:
 *
 *   1.  `Self::X` → `<self_type_qn>.X`
 *   2.  `crate::a::b` → `<root_module_qn>.a.b`
 *   3.  `super::a` → strip last segment of `module_qn` and prepend
 *   4.  Single-segment + matches a `use` local-name → `<full path>.X`
 *   5.  Multi-segment whose first segment is a `use` local → splice
 *   6.  Falls through unchanged (caller decides what to do).
 *
 * The returned string is arena-owned; in case (6) we return the input
 * with `::` already converted to `.`. */
static const char *rust_resolve_path_expr(RustLSPContext *ctx, const char *path) {
    if (!ctx || !path || !path[0]) {
        return path;
    }

    /* Self:: handling — we treat the receiver type's QN as the head. */
    if (strncmp(path, "Self::", 6) == 0 && ctx->self_type_qn) {
        return cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->self_type_qn,
                                 convert_path_to_qn(ctx->arena, path + 6));
    }
    if (strcmp(path, "Self") == 0 && ctx->self_type_qn) {
        return ctx->self_type_qn;
    }

    /* crate:: → <root>. We approximate the crate root as the first dotted
     * segment of `module_qn` after the project prefix. The pipeline
     * forms `module_qn` as `<project>.<crate>.<rel-path-segments>`, so
     * the first two segments are project + crate root. */
    if (strncmp(path, "crate::", 7) == 0 && ctx->module_qn) {
        const char *p = ctx->module_qn;
        int dots = 0;
        const char *second_dot = NULL;
        for (; *p; p++) {
            if (*p == '.') {
                if (++dots == 2) {
                    second_dot = p;
                    break;
                }
            }
        }
        size_t crate_len =
            second_dot ? (size_t)(second_dot - ctx->module_qn) : strlen(ctx->module_qn);
        char *crate_buf = cbm_arena_strndup(ctx->arena, ctx->module_qn, crate_len);
        return cbm_arena_sprintf(ctx->arena, "%s.%s", crate_buf,
                                 convert_path_to_qn(ctx->arena, path + 7));
    }

    /* super:: → drop last segment of module_qn. */
    if (strncmp(path, "super::", 7) == 0 && ctx->module_qn) {
        const char *dot = strrchr(ctx->module_qn, '.');
        if (dot) {
            char *parent =
                cbm_arena_strndup(ctx->arena, ctx->module_qn, (size_t)(dot - ctx->module_qn));
            return cbm_arena_sprintf(ctx->arena, "%s.%s", parent,
                                     convert_path_to_qn(ctx->arena, path + 7));
        }
    }

    /* Find first "::" — split into head + tail. */
    const char *sep = strstr(path, "::");
    if (!sep) {
        const char *full = rust_resolve_use(ctx, path);
        if (full) {
            bool rooted = strncmp(full, "super::", 7) == 0 || strncmp(full, "crate::", 7) == 0;
            return rooted ? rust_resolve_path_expr(ctx, full)
                          : convert_path_to_qn(ctx->arena, full);
        }
        /* A type the module declares shadows the prelude (`pub struct Box`). */
        const char *local = ctx->registry && ctx->module_qn
                                ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, path)
                                : NULL;
        if (local && cbm_registry_lookup_type(ctx->registry, local)) {
            return local;
        }
        /* Prelude name (e.g. `String`, `Vec`)? */
        const char *prelude = rust_lookup_prelude(path);
        if (prelude) {
            return prelude;
        }
        /* Bare identifier — assume same module. */
        if (ctx->module_qn) {
            return cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, path);
        }
        return path;
    }

    char *head = cbm_arena_strndup(ctx->arena, path, (size_t)(sep - path));
    const char *tail = sep + 2;

    const char *full = rust_resolve_use(ctx, head);
    if (full) {
        /* The use-map's full path already includes `head` as the last
         * segment; concat its parent with the rest. */
        const char *full_dotted =
            (strncmp(full, "super::", 7) == 0 || strncmp(full, "crate::", 7) == 0)
                ? rust_resolve_path_expr(ctx, full)
                : convert_path_to_qn(ctx->arena, full);
        const char *tail_dotted = convert_path_to_qn(ctx->arena, tail);
        return cbm_arena_sprintf(ctx->arena, "%s.%s", full_dotted, tail_dotted);
    }

    /* A type the module declares shadows a prelude head (`Box::new` of the
     * project's own Box). */
    const char *local_head = ctx->registry && ctx->module_qn
                                 ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, head)
                                 : NULL;
    if (local_head && cbm_registry_lookup_type(ctx->registry, local_head)) {
        return cbm_arena_sprintf(ctx->arena, "%s.%s", local_head,
                                 convert_path_to_qn(ctx->arena, tail));
    }
    /* Prelude head: `String::from` → `alloc.string.String.from`. */
    const char *prelude = rust_lookup_prelude(head);
    if (prelude) {
        return cbm_arena_sprintf(ctx->arena, "%s.%s", prelude,
                                 convert_path_to_qn(ctx->arena, tail));
    }

    /* Cargo-manifest aware routing — when a Cargo.toml has been parsed
     * and the path head matches either a declared dependency or a
     * workspace member, return the canonical form `<head>.<tail>` so
     * the resolver doesn't pollute the module-prefix space. */
    if (ctx->cargo_manifest) {
        const CBMCargoManifest *m = (const CBMCargoManifest *)ctx->cargo_manifest;
        const CBMCargoMember *mem = cbm_cargo_find_member(m, head);
        if (mem) {
            /* Workspace member: route to `<member_name>.<tail>` so the
             * pipeline's cross-crate resolution can match it. */
            return cbm_arena_sprintf(ctx->arena, "%s.%s", head,
                                     convert_path_to_qn(ctx->arena, tail));
        }
        if (cbm_cargo_is_known_dep_in(m, head, ctx->module_qn)) {
            /* Declared dependency: same canonical form. The actual
             * methods may have been pre-seeded by rust_crates_seed.c;
             * otherwise the call is correctly attributed to an
             * external crate rather than fabricated locally. */
            return cbm_arena_sprintf(ctx->arena, "%s.%s", head,
                                     convert_path_to_qn(ctx->arena, tail));
        }
    }

    /* Treat unknown-head paths as absolute: `std::io::Read` → `std.io.Read`.
     * Type parsing performs the narrower exact project-relative probe; doing
     * it here would reclassify `Type::method` as a direct free-function call
     * before the UFCS/constructor dispatch logic sees it. */
    return convert_path_to_qn(ctx->arena, path);
}

/* Enter block `node`: its declarations count for what is walked until
 * ctx->block is set back to the returned block. */
static CBMRustBlock *rust_enter_block(RustLSPContext *ctx, TSNode node) {
    CBMRustBlock *outer = ctx->block;
    CBMRustBlock *block = (CBMRustBlock *)cbm_arena_alloc(ctx->arena, sizeof(*block));
    if (block) {
        *block = (CBMRustBlock){
            .outer = outer, .scope = ctx->current_scope, .node = node, .source = ctx->source};
        ctx->block = block;
    }
    return outer;
}

/* `path` NULL: an item, not a `use`. */
static void rust_block_add(CBMArena *arena, CBMRustBlock *block, const char *name,
                           const char *path) {
    enum { GROW = 8 };
    int n = block->name_count;
    if (n % GROW == 0) {
        CBMRustBlockName *grown =
            (CBMRustBlockName *)cbm_arena_alloc(arena, (size_t)(n + GROW) * sizeof(*grown));
        if (!grown) {
            return;
        }
        if (n > 0) {
            memcpy(grown, block->names, (size_t)n * sizeof(*grown));
        }
        block->names = grown;
    }
    block->names[block->name_count++] = (CBMRustBlockName){.name = name, .path = path};
}

/* The names of one `use` tree under `prefix` ("" at its root), with the path
 * each stands for. A glob names nothing here. */
static void rust_block_use(CBMArena *arena, CBMRustBlock *block, TSNode node, const char *prefix) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "use_wildcard") == 0) {
        return;
    }
    const char *kind = ts_node_type(node);
    bool list = strcmp(kind, "use_list") == 0;
    bool scoped_list = strcmp(kind, "scoped_use_list") == 0;
    TSNode alias = ts_node_child_by_field_name(node, "alias", 5);
    TSNode path_node = ts_node_is_null(alias) && !scoped_list
                           ? node
                           : ts_node_child_by_field_name(node, "path", 4);
    const char *path = prefix;
    if (!list && !ts_node_is_null(path_node)) {
        const char *text = cbm_node_text(arena, path_node, block->source);
        if (!prefix[0]) {
            path = text;
        } else if (text && strcmp(text, "self") != 0) {
            path = cbm_arena_sprintf(arena, "%s::%s", prefix, text);
        }
    }
    if (!path) {
        return;
    }
    if (scoped_list) {
        rust_block_use(arena, block, ts_node_child_by_field_name(node, "list", 4), path);
    } else if (list) {
        for (uint32_t i = 0; i < ts_node_named_child_count(node); i++) {
            rust_block_use(arena, block, ts_node_named_child(node, i), prefix);
        }
    } else {
        rust_block_add(arena, block,
                       ts_node_is_null(alias) ? path_last_segment(path)
                                              : cbm_node_text(arena, alias, block->source),
                       path);
    }
}

/* The `use` items and the items among the block's own statements, wherever in
 * it they stand; those of a block inside it are that block's. */
static void rust_block_collect(CBMArena *arena, CBMRustBlock *block) {
    block->names_ready = true;
    TSTreeCursor cur = ts_tree_cursor_new(block->node);
    for (bool more = ts_tree_cursor_goto_first_child(&cur); more;
         more = ts_tree_cursor_goto_next_sibling(&cur)) {
        TSNode n = ts_tree_cursor_current_node(&cur);
        const char *k = ts_node_type(n);
        size_t kl = strlen(k);
        if (strcmp(k, "use_declaration") == 0) {
            rust_block_use(arena, block, ts_node_child_by_field_name(n, "argument", 8), "");
        } else if (kl > 5 && strcmp(k + kl - 5, "_item") == 0) {
            TSNode decl = ts_node_child_by_field_name(n, "name", 4);
            if (!ts_node_is_null(decl)) {
                rust_block_add(arena, block, cbm_node_text(arena, decl, block->source), NULL);
            }
        }
    }
    ts_tree_cursor_delete(&cur);
}

/* Does `block` itself declare `name`? *path is what its `use` items make of
 * the name; NULL when an item has it or they differ (`cfg` twins). */
static bool rust_block_has(CBMArena *arena, CBMRustBlock *block, const char *name,
                           const char **path) {
    if (!block->names_ready) {
        rust_block_collect(arena, block);
    }
    bool declared = false;
    *path = NULL;
    for (int i = 0; i < block->name_count; i++) {
        const CBMRustBlockName *b = &block->names[i];
        if (!b->name || strcmp(b->name, name) != 0) {
            continue;
        }
        bool same = !declared || (*path && b->path && strcmp(*path, b->path) == 0);
        *path = same ? b->path : NULL;
        declared = true;
        if (!same) {
            break;
        }
    }
    return declared;
}

/* Is `name` declared by a block around the node being walked, with a `use` or
 * an item, and by nothing nearer? From the innermost block outwards; `local`:
 * local bindings have the name too, and hide what their own block and the outer
 * ones declare. *path as in rust_block_has, of the nearest such block. */
static bool rust_block_declares(RustLSPContext *ctx, const char *name, bool local,
                                const char **path) {
    *path = NULL;
    CBMRustBlock *block = ctx->block;
    for (const CBMScope *scope = ctx->current_scope; scope && block; scope = scope->parent) {
        if (local && cbm_scope_lookup_local(scope, name)) {
            return false;
        }
        for (; block && block->scope == scope; block = block->outer) {
            if (rust_block_has(ctx->arena, block, name, path)) {
                return true;
            }
        }
    }
    return false;
}

/* The local binding `name` means here; NULL when there is none or a nearer
 * block declares the name. */
static const CBMVarBinding *rust_local_binding(RustLSPContext *ctx, const char *name) {
    const CBMVarBinding *binding = cbm_scope_lookup_binding(ctx->current_scope, name);
    const char *path = NULL;
    return binding && !rust_block_declares(ctx, name, true, &path) ? binding : NULL;
}

/* What the project's `use` items make of the function path `path`, written in
 * the active function (turbofish stripped). They are the modules' items: where
 * a local binding or a block around the path hides its first name, their
 * answer is another function's, and no resolver may give it by that name. */
static CBMRustUseAnswer rust_ask_uses(RustLSPContext *ctx, const char *path, const char **qn) {
    *qn = NULL;
    const CBMRustUses *uses = ctx->uses;
    if (!uses || !uses->resolve || !ctx->enclosing_line || !path || !path[0]) {
        return CBM_RUST_USE_NONE;
    }
    const char *sep = strstr(path, "::");
    const char *head = sep ? cbm_arena_strndup(ctx->arena, path, (size_t)(sep - path)) : path;
    const char *own = NULL;
    bool hidden = head && head[0] &&
                  (rust_block_declares(ctx, head, !sep, &own) ||
                   (!sep && cbm_scope_contains(ctx->current_scope, path)));
    if (own) {
        const char *full = sep ? cbm_arena_sprintf(ctx->arena, "%s%s", own, sep) : own;
        CBMRustUseAnswer answer = uses->resolve(uses->ud, ctx->enclosing_line, full, true, qn);
        if (answer != CBM_RUST_USE_NONE) {
            return answer;
        }
    }
    CBMRustUseAnswer answer = uses->resolve(uses->ud, ctx->enclosing_line, path, false, qn);
    if (hidden && answer == CBM_RUST_USE_FUNCTION) {
        *qn = NULL;
        return CBM_RUST_USE_REFUSED;
    }
    return answer;
}

/* The callee of a path the project's `use` items close. `<use>` is in no
 * qualified name, so it is no node; the last name joins it to its call. */
#define RUST_REFUSED_PREFIX "<use>."

static const char *rust_refused_qn(RustLSPContext *ctx, const char *path) {
    return cbm_arena_sprintf(ctx->arena, RUST_REFUSED_PREFIX "%s", path_last_segment(path));
}

static bool rust_is_refused_qn(const char *qn) {
    return qn && strncmp(qn, RUST_REFUSED_PREFIX, strlen(RUST_REFUSED_PREFIX)) == 0;
}

/* rust_resolve_path_expr for the path of a function: through the project's
 * `use` items where they lead to one, and to no function where they close it
 * (rust_is_refused_qn). */
static const char *rust_resolve_func_path(RustLSPContext *ctx, const char *path) {
    const char *qn = NULL;
    switch (rust_ask_uses(ctx, path, &qn)) {
    case CBM_RUST_USE_FUNCTION:
        return qn;
    case CBM_RUST_USE_REFUSED:
        return rust_refused_qn(ctx, path);
    case CBM_RUST_USE_NONE:
        break;
    }
    return rust_resolve_path_expr(ctx, path);
}

/* ════════════════════════════════════════════════════════════════════
 * 4. Type-AST → CBMType
 * ════════════════════════════════════════════════════════════════════ */

/* Reconstruct the textual Rust path under a `scoped_type_identifier` /
 * `scoped_identifier` node. We deliberately walk the named children
 * rather than using the literal source text so we do not preserve
 * whitespace or trailing turbofish noise. */
static char *gather_scoped_path(RustLSPContext *ctx, TSNode node) {
    /* Fall back to the raw source text — the grammar already produces a
     * tight `path::to::name` literal under the node. */
    return rust_node_text(ctx, node);
}

/* Resolve a textual Rust path (with `::`) into a registered type's QN, or
 * NULL if no match. */
static const char *resolve_path_to_type_qn(RustLSPContext *ctx, const char *path) {
    if (!ctx || !path || !path[0]) {
        return NULL;
    }
    if (is_rust_primitive(path)) {
        return NULL;
    }
    const char *qn = rust_resolve_path_expr(ctx, path);
    if (!qn) {
        return NULL;
    }
    if (cbm_registry_lookup_type(ctx->registry, qn)) {
        return qn;
    }
    const char *normalized = convert_path_to_qn(ctx->arena, path);
    if (!normalized || strcmp(qn, normalized) != 0) {
        return qn;
    }
    const char *relative = rust_registered_relative_path(ctx, normalized);
    if (relative) {
        return relative;
    }
    return qn; /* may not be registered yet but caller can still wrap as NAMED */
}

const CBMType *rust_parse_type_node(RustLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node)) {
        return cbm_type_unknown();
    }
    const char *kind = ts_node_type(node);

    /* primitive_type: i32, bool, char, str, … */
    if (strcmp(kind, "primitive_type") == 0) {
        char *name = rust_node_text(ctx, node);
        if (!name) {
            return cbm_type_unknown();
        }
        return cbm_type_builtin(ctx->arena, name);
    }

    /* type_identifier: simple named type */
    if (strcmp(kind, "type_identifier") == 0) {
        char *name = rust_node_text(ctx, node);
        if (!name) {
            return cbm_type_unknown();
        }
        if (is_rust_primitive(name)) {
            return cbm_type_builtin(ctx->arena, name);
        }
        if (strcmp(name, "Self") == 0 && ctx->self_type_qn) {
            return cbm_type_named(ctx->arena, ctx->self_type_qn);
        }
        const char *qn = rust_resolve_path_expr(ctx, name);
        return cbm_type_named(ctx->arena, qn);
    }

    /* scoped_type_identifier: A::B::C */
    if (strcmp(kind, "scoped_type_identifier") == 0) {
        char *path = gather_scoped_path(ctx, node);
        if (!path) {
            return cbm_type_unknown();
        }
        const char *qn = resolve_path_to_type_qn(ctx, path);
        return cbm_type_named(ctx->arena, qn);
    }

    /* reference_type: &T or &mut T */
    if (strcmp(kind, "reference_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner)) {
            uint32_t nc = ts_node_named_child_count(node);
            if (nc > 0) {
                inner = ts_node_named_child(node, nc - 1);
            }
        }
        const CBMType *elem = rust_parse_type_node(ctx, inner);
        return cbm_type_reference(ctx->arena, elem);
    }

    /* pointer_type: *const T / *mut T */
    if (strcmp(kind, "pointer_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner)) {
            uint32_t nc = ts_node_named_child_count(node);
            if (nc > 0) {
                inner = ts_node_named_child(node, nc - 1);
            }
        }
        return cbm_type_pointer(ctx->arena, rust_parse_type_node(ctx, inner));
    }

    /* array_type: [T; N] — treated as slice T */
    if (strcmp(kind, "array_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem)) {
            elem = ts_node_child_by_field_name(node, "type", 4);
        }
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0) {
            elem = ts_node_named_child(node, 0);
        }
        return cbm_type_slice(ctx->arena, rust_parse_type_node(ctx, elem));
    }

    /* slice_type: [T] */
    if (strcmp(kind, "slice_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0) {
            elem = ts_node_named_child(node, 0);
        }
        return cbm_type_slice(ctx->arena, rust_parse_type_node(ctx, elem));
    }

    /* tuple_type: (T1, T2, …) */
    if (strcmp(kind, "tuple_type") == 0) {
        const CBMType *elems[16];
        int count = 0;
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc && count < 16; i++) {
            elems[count++] = rust_parse_type_node(ctx, ts_node_named_child(node, i));
        }
        if (count == 0) {
            return cbm_type_builtin(ctx->arena, "()");
        }
        if (count == 1) {
            return elems[0];
        }
        return cbm_type_tuple(ctx->arena, elems, count);
    }

    /* unit_type: () */
    if (strcmp(kind, "unit_type") == 0) {
        return cbm_type_builtin(ctx->arena, "()");
    }

    /* never_type: ! */
    if (strcmp(kind, "never_type") == 0) {
        return cbm_type_builtin(ctx->arena, "!");
    }

    /* generic_type: Foo<T1, T2, …> */
    if (strcmp(kind, "generic_type") == 0) {
        TSNode tn = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(tn) && ts_node_named_child_count(node) > 0) {
            tn = ts_node_named_child(node, 0);
        }
        char *head = rust_node_text(ctx, tn);
        if (!head) {
            return cbm_type_unknown();
        }
        const char *head_qn = resolve_path_to_type_qn(ctx, head);

        /* Gather type_arguments. */
        TSNode args = ts_node_child_by_field_name(node, "type_arguments", 14);
        const CBMType *targs[16];
        int targ_count = 0;
        if (!ts_node_is_null(args)) {
            uint32_t anc = ts_node_named_child_count(args);
            for (uint32_t i = 0; i < anc && targ_count < 15; i++) {
                TSNode tc = ts_node_named_child(args, i);
                const char *tk = ts_node_type(tc);
                /* Skip lifetime arguments — we ignore lifetimes entirely. */
                if (strcmp(tk, "lifetime") == 0) {
                    continue;
                }
                targs[targ_count++] = rust_parse_type_node(ctx, tc);
            }
        }
        if (targ_count > 0) {
            return cbm_type_template(ctx->arena, head_qn, targs, targ_count);
        }
        return cbm_type_named(ctx->arena, head_qn);
    }

    /* function_type: fn(T1, T2) -> R */
    if (strcmp(kind, "function_type") == 0) {
        return cbm_type_func(ctx->arena, NULL, NULL, NULL);
    }

    /* dynamic_type: dyn Trait — record as named on the trait QN */
    if (strcmp(kind, "dynamic_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "trait", 5);
        if (ts_node_is_null(inner) && ts_node_named_child_count(node) > 0) {
            inner = ts_node_named_child(node, 0);
        }
        return rust_parse_type_node(ctx, inner);
    }

    /* abstract_type: impl Trait — best-effort same as dyn Trait */
    if (strcmp(kind, "abstract_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "trait", 5);
        if (ts_node_is_null(inner) && ts_node_named_child_count(node) > 0) {
            inner = ts_node_named_child(node, 0);
        }
        return rust_parse_type_node(ctx, inner);
    }

    /* bounded_type: T + Trait + 'a — take the first child */
    if (strcmp(kind, "bounded_type") == 0 && ts_node_named_child_count(node) > 0) {
        return rust_parse_type_node(ctx, ts_node_named_child(node, 0));
    }

    /* parenthesized_type or wrapped types */
    if (strcmp(kind, "parenthesized_type") == 0 && ts_node_named_child_count(node) > 0) {
        return rust_parse_type_node(ctx, ts_node_named_child(node, 0));
    }

    /* qualified_type: <T as Trait>::Item */
    if (strcmp(kind, "qualified_type") == 0) {
        return cbm_type_unknown();
    }

    return cbm_type_unknown();
}

typedef struct {
    const char *module_qn;
    const char **type_params;
} RustSignatureParamParserContext;

static const char **rust_split_type_params(CBMArena *arena, const char *params) {
    if (!params || !params[0]) {
        return NULL;
    }
    size_t count = 2;
    for (const char *p = params; *p; p++) {
        count += *p == '|';
    }
    const char **names = cbm_arena_alloc(arena, count * sizeof(*names));
    char *buf = cbm_arena_strdup(arena, params);
    if (!names || !buf) {
        return NULL;
    }
    /* The list is the shared CBMLSPDef.type_params: a const parameter is
     * listed as "?" and names no type. */
    size_t n = 0;
    for (char *name = buf; name;) {
        char *bar = strchr(name, '|');
        if (bar) {
            *bar = '\0';
        }
        if (name[0] && strcmp(name, "?") != 0) {
            names[n++] = name;
        }
        name = bar ? bar + 1 : NULL;
    }
    names[n] = NULL;
    return n ? names : NULL;
}

/* A path in a generic function's signature. Its head was already resolved
 * through the declaring file's imports when the definitions were collected
 * (pxc_rust_signature_text); `_` stands for a head those imports leave
 * undecided, which names no type. */
static const char *rust_signature_path(CBMArena *arena, const char *path,
                                       const RustSignatureParamParserContext *ctx) {
    if (path[0] == '_' && (path[1] == '\0' || strncmp(path + 1, "::", 2) == 0)) {
        return NULL;
    }
    if (strchr(path, '.') && !strstr(path, "::")) {
        return path;
    }
    RustLSPContext scope = {.arena = arena, .module_qn = ctx->module_qn};
    return rust_resolve_path_expr(&scope, path);
}

/* Parse a textual Rust type (`Vec<String>`, `&mut Foo`, `Result<T, E>`)
 * into a CBMType. Used when we receive types as strings (return types of
 * extracted `CBMDefinition`s, cross-file `CBMRustLSPDef::return_types`,
 * stdlib seed entries).
 *
 * The parser is intentionally simple: it recognises the small surface
 * area that tree-sitter would produce in `rust_parse_type_node` but
 * without a parser. This is the same trade-off `cbm_rust_parse_return_type_text`
 * makes for Go. */
static const CBMType *parse_type_text_with_params(CBMArena *arena, const char *text,
                                                  const RustSignatureParamParserContext *ctx) {
    if (!text || !text[0]) {
        return cbm_type_unknown();
    }
    /* Skip leading whitespace + lifetime + mut markers. */
    while (isspace((unsigned char)*text)) {
        text++;
    }
    size_t len = strlen(text);
    while (len > 0 && isspace((unsigned char)text[len - 1])) {
        len--;
    }
    if (len == 0) {
        return cbm_type_unknown();
    }
    if (text[len] != '\0') {
        text = cbm_arena_strndup(arena, text, len);
        if (!text) {
            return cbm_type_unknown();
        }
    }

    /* HRTB: `for<'a, 'b> Fn(&'a T) -> R` — strip the higher-rank
     * binder. We don't reason about explicit lifetimes anywhere, so
     * dropping it leaves the rest of the type untouched. */
    if (strncmp(text, "for<", 4) == 0) {
        const char *p = text + 4;
        int depth = 1;
        while (*p && depth > 0) {
            if (*p == '<')
                depth++;
            else if (*p == '>')
                depth--;
            p++;
        }
        while (*p == ' ')
            p++;
        text = p;
        if (!*text)
            return cbm_type_unknown();
    }

    /* Bare leading lifetime (e.g. `'a`) — accept and skip, treating
     * the rest of the text as the actual type. Rare outside of HRTBs
     * but cheap to handle. */
    if (text[0] == '\'' && (isalpha((unsigned char)text[1]) || text[1] == '_')) {
        const char *p = text + 1;
        while (*p && (isalnum((unsigned char)*p) || *p == '_'))
            p++;
        while (*p == ' ')
            p++;
        text = p;
        if (!*text)
            return cbm_type_unknown();
    }

    /* Reference: &T or &'a T or &mut T or &'a mut T */
    if (text[0] == '&') {
        const char *p = text + 1;
        if (*p == '\'') {
            p++;
            while (*p && (isalnum((unsigned char)*p) || *p == '_')) {
                p++;
            }
        }
        while (*p == ' ') {
            p++;
        }
        if (strncmp(p, "mut ", 4) == 0) {
            p += 4;
        }
        const CBMType *elem = parse_type_text_with_params(arena, p, ctx);
        return cbm_type_reference(arena, elem);
    }

    /* Pointer: *const T / *mut T */
    if (text[0] == '*') {
        const char *p = text + 1;
        if (strncmp(p, "const ", 6) == 0) {
            p += 6;
        } else if (strncmp(p, "mut ", 4) == 0) {
            p += 4;
        }
        return cbm_type_pointer(arena, parse_type_text_with_params(arena, p, ctx));
    }

    /* Slice: [T] */
    if (text[0] == '[' && text[strlen(text) - 1] == ']') {
        const char *p = text + 1;
        const char *end = text + strlen(text) - 1;
        size_t inner_len = (size_t)(end - p);
        char *inner = cbm_arena_strndup(arena, p, inner_len);
        /* Array form `[T; N]` — strip the count. */
        char *semi = strchr(inner, ';');
        if (semi) {
            *semi = '\0';
            /* Trim trailing whitespace. */
            char *q = semi - 1;
            while (q > inner && isspace((unsigned char)*q)) {
                *q-- = '\0';
            }
        }
        return cbm_type_slice(arena, parse_type_text_with_params(arena, inner, ctx));
    }

    /* Unit / never */
    if (strcmp(text, "()") == 0) {
        return cbm_type_builtin(arena, "()");
    }
    if (strcmp(text, "!") == 0) {
        return cbm_type_builtin(arena, "!");
    }

    /* Tuple: (T1, T2, …) — only when not a single parenthesised type. */
    if (text[0] == '(' && text[strlen(text) - 1] == ')') {
        const char *p = text + 1;
        size_t inner_len = strlen(text) - 2;
        char *inner = cbm_arena_strndup(arena, p, inner_len);
        /* Detect comma at top level. */
        int depth = 0;
        bool has_comma = false;
        for (char *q = inner; *q; q++) {
            if (*q == '<' || *q == '(' || *q == '[')
                depth++;
            else if (*q == '>' || *q == ')' || *q == ']')
                depth--;
            else if (*q == ',' && depth == 0) {
                has_comma = true;
                break;
            }
        }
        if (!has_comma) {
            return parse_type_text_with_params(arena, inner, ctx);
        }
        /* Split by top-level commas. */
        const CBMType *elems[16];
        int count = 0;
        char *start = inner;
        depth = 0;
        for (char *q = inner;; q++) {
            if (*q == '<' || *q == '(' || *q == '[')
                depth++;
            else if (*q == '>' || *q == ')' || *q == ']')
                depth--;
            if ((*q == ',' && depth == 0) || *q == '\0') {
                char save = *q;
                *q = '\0';
                /* Trim. */
                while (*start == ' ')
                    start++;
                if (count < 15 && *start) {
                    elems[count++] = parse_type_text_with_params(arena, start, ctx);
                }
                if (save == '\0')
                    break;
                start = q + 1;
            }
        }
        if (count == 0)
            return cbm_type_builtin(arena, "()");
        if (count == 1)
            return elems[0];
        return cbm_type_tuple(arena, elems, count);
    }

    /* Generic head: head<args> */
    const char *lt = strchr(text, '<');
    if (lt) {
        const char *gt = text + strlen(text) - 1;
        if (*gt == '>') {
            const char *head_end = lt;
            while (head_end > text && isspace((unsigned char)head_end[-1])) {
                head_end--;
            }
            char *head = cbm_arena_strndup(arena, text, (size_t)(head_end - text));
            /* Recursive split of args by top-level commas. */
            const char *args = lt + 1;
            size_t args_len = (size_t)(gt - args);
            char *abuf = cbm_arena_strndup(arena, args, args_len);
            const CBMType *targs[16];
            int targ_count = 0;
            int depth = 0;
            char *start = abuf;
            for (char *q = abuf;; q++) {
                if (*q == '<' || *q == '(' || *q == '[')
                    depth++;
                else if (*q == '>' || *q == ')' || *q == ']')
                    depth--;
                if ((*q == ',' && depth == 0) || *q == '\0') {
                    char save = *q;
                    *q = '\0';
                    while (*start == ' ')
                        start++;
                    /* Skip lifetime args. */
                    if (*start != '\'' && *start && targ_count < 15) {
                        targs[targ_count++] = parse_type_text_with_params(arena, start, ctx);
                    }
                    if (save == '\0')
                        break;
                    start = q + 1;
                }
            }
            if (is_rust_primitive(head)) {
                /* Primitives don't take generics in practice except for str ref — pass through. */
                return cbm_type_builtin(arena, head);
            }
            const char *head_qn = NULL;
            if (strstr(head, "::")) {
                head_qn = convert_path_to_qn(arena, head);
            } else if (ctx->type_params || ctx->module_qn) {
                head_qn = rust_signature_path(arena, head, ctx);
            } else {
                head_qn = head;
            }
            return head_qn ? cbm_type_template(arena, head_qn, targs, targ_count)
                           : cbm_type_unknown();
        }
    }

    /* Bare identifier or path. */
    if (is_rust_primitive(text)) {
        return cbm_type_builtin(arena, text);
    }
    if (ctx->type_params) {
        for (int i = 0; ctx->type_params[i]; i++) {
            if (strcmp(text, ctx->type_params[i]) == 0) {
                return cbm_type_type_param(arena, text);
            }
        }
    }
    /* Self -> module-qualified placeholder caller will substitute. */
    if (strcmp(text, "Self") == 0) {
        return cbm_type_named(arena, "Self");
    }
    if (ctx->type_params) {
        const char *qn = rust_signature_path(arena, text, ctx);
        return qn ? cbm_type_named(arena, qn) : cbm_type_unknown();
    }
    /* Has `::` → absolute path; treat dotted paths as already-qualified
     * QNs (cross-file callers pass module-qualified text directly). */
    if (strstr(text, "::")) {
        return cbm_type_named(arena, convert_path_to_qn(arena, text));
    }
    if (strchr(text, '.')) {
        return cbm_type_named(arena, text);
    }
    return cbm_type_named(arena, cbm_arena_sprintf(arena, "%s.%s", ctx->module_qn, text));
}

/* Public-ish helper used by the cross-file path. */
static const CBMType *rust_parse_return_type_text(CBMArena *arena, const char *text,
                                                  const char *module_qn) {
    RustSignatureParamParserContext ctx = {.module_qn = module_qn};
    return parse_type_text_with_params(arena, text, &ctx);
}

static const CBMType *rust_signature_param_type_adapter(CBMArena *arena, const char *text,
                                                        void *parser_ctx) {
    const RustSignatureParamParserContext *ctx =
        (const RustSignatureParamParserContext *)parser_ctx;
    return parse_type_text_with_params(arena, text, ctx);
}

/* ════════════════════════════════════════════════════════════════════
 * 5. Generic substitution
 * ════════════════════════════════════════════════════════════════════ */

/* Recursively substitute every `TYPE_PARAM` reference in `t` whose name
 * matches `params[i]` with `args[i]`. Preserves structure for composite
 * types. */
static const CBMType *rust_substitute_type(CBMArena *arena, const CBMType *t, const char **params,
                                           const CBMType **args) {
    if (!t || !params || !args) {
        return t;
    }
    switch (t->kind) {
    case CBM_TYPE_TYPE_PARAM:
        for (int i = 0; params[i]; i++) {
            if (strcmp(t->data.type_param.name, params[i]) == 0) {
                return args[i];
            }
        }
        return t;
    case CBM_TYPE_REFERENCE:
        return cbm_type_reference(
            arena, rust_substitute_type(arena, t->data.reference.elem, params, args));
    case CBM_TYPE_POINTER:
        return cbm_type_pointer(arena,
                                rust_substitute_type(arena, t->data.pointer.elem, params, args));
    case CBM_TYPE_SLICE:
        return cbm_type_slice(arena, rust_substitute_type(arena, t->data.slice.elem, params, args));
    case CBM_TYPE_TEMPLATE: {
        const CBMType *new_args[16];
        int n = 0;
        for (; n < t->data.template_type.arg_count && n < 16; n++) {
            new_args[n] =
                rust_substitute_type(arena, t->data.template_type.template_args[n], params, args);
        }
        return cbm_type_template(arena, t->data.template_type.template_name, new_args, n);
    }
    case CBM_TYPE_TUPLE: {
        const CBMType *new_elems[16];
        int n = 0;
        for (; n < t->data.tuple.count && n < 16; n++) {
            new_elems[n] = rust_substitute_type(arena, t->data.tuple.elems[n], params, args);
        }
        return cbm_type_tuple(arena, new_elems, n);
    }
    default:
        return t;
    }
}

/* Replace every `Self` placeholder (also inside a template, tuple, reference
 * or function type) with the receiver type QN. Cross-file method signatures
 * are parsed from text without a receiver context, so `fn new(..) -> Result<Self,
 * E>` reaches a caller with `Self` still nested in `Result`. */
static const CBMType *rust_substitute_self(CBMArena *arena, const CBMType *t, const char *self_qn) {
    if (!t || !self_qn || !self_qn[0]) {
        return t;
    }
    switch (t->kind) {
    case CBM_TYPE_NAMED:
        if (t->data.named.qualified_name &&
            strcmp(t->data.named.qualified_name, "Self") == 0) {
            return cbm_type_named(arena, self_qn);
        }
        return t;
    case CBM_TYPE_REFERENCE:
        return cbm_type_reference(arena, rust_substitute_self(arena, t->data.reference.elem, self_qn));
    case CBM_TYPE_RVALUE_REF:
        return cbm_type_rvalue_ref(arena,
                                   rust_substitute_self(arena, t->data.reference.elem, self_qn));
    case CBM_TYPE_POINTER:
        return cbm_type_pointer(arena, rust_substitute_self(arena, t->data.pointer.elem, self_qn));
    case CBM_TYPE_SLICE:
        return cbm_type_slice(arena, rust_substitute_self(arena, t->data.slice.elem, self_qn));
    case CBM_TYPE_TEMPLATE: {
        const CBMType *new_args[16];
        int n = 0;
        for (; n < t->data.template_type.arg_count && n < 16; n++) {
            new_args[n] =
                rust_substitute_self(arena, t->data.template_type.template_args[n], self_qn);
        }
        return cbm_type_template(arena, t->data.template_type.template_name, new_args, n);
    }
    case CBM_TYPE_TUPLE: {
        const CBMType *new_elems[16];
        int n = 0;
        for (; n < t->data.tuple.count && n < 16; n++) {
            new_elems[n] = rust_substitute_self(arena, t->data.tuple.elems[n], self_qn);
        }
        return cbm_type_tuple(arena, new_elems, n);
    }
    case CBM_TYPE_FUNC: {
        const CBMType **params = NULL;
        const CBMType **rets = NULL;
        if (t->data.func.param_types) {
            int count = 0;
            while (t->data.func.param_types[count]) {
                count++;
            }
            params = (const CBMType **)cbm_arena_alloc(arena, (size_t)(count + 1) * sizeof(*params));
            if (!params) {
                return t;
            }
            for (int i = 0; i < count; i++) {
                params[i] = rust_substitute_self(arena, t->data.func.param_types[i], self_qn);
            }
            params[count] = NULL;
        }
        if (t->data.func.return_types) {
            int count = 0;
            while (t->data.func.return_types[count]) {
                count++;
            }
            rets = (const CBMType **)cbm_arena_alloc(arena, (size_t)(count + 1) * sizeof(*rets));
            if (!rets) {
                return t;
            }
            for (int i = 0; i < count; i++) {
                rets[i] = rust_substitute_self(arena, t->data.func.return_types[i], self_qn);
            }
            rets[count] = NULL;
        }
        return cbm_type_func(arena, t->data.func.param_names, params, rets);
    }
    default:
        return t;
    }
}

static bool rust_same_type_path(const CBMTypeRegistry *reg, const char *a, const char *b) {
    if (!a || !b) {
        return false;
    }
    if (strcmp(a, b) == 0) {
        return true;
    }
    const CBMRegisteredType *left = cbm_registry_resolve_alias(reg, a);
    const CBMRegisteredType *right = cbm_registry_resolve_alias(reg, b);
    return left && left == right;
}

/* Bind only variables marked in the callee's signature. Missing argument
 * types supply no evidence. Any known mismatch invalidates the substitution. */
static bool rust_unify_type(const CBMTypeRegistry *reg, const CBMType *param, const CBMType *arg,
                            const char **names, const CBMType **inferred, size_t count) {
    if (cbm_type_is_unknown(param) || cbm_type_is_unknown(arg) ||
        arg->kind == CBM_TYPE_TYPE_PARAM) {
        return true;
    }
    if (param->kind == CBM_TYPE_TYPE_PARAM) {
        for (size_t i = 0; i < count; i++) {
            if (strcmp(param->data.type_param.name, names[i]) == 0) {
                if (inferred[i]) {
                    return cbm_type_equal(inferred[i], arg);
                }
                inferred[i] = arg;
                return true;
            }
        }
        return false;
    }
    if (param->kind != arg->kind) {
        return false;
    }
    switch (param->kind) {
    case CBM_TYPE_NAMED:
        return rust_same_type_path(reg, param->data.named.qualified_name,
                                   arg->data.named.qualified_name);
    case CBM_TYPE_REFERENCE:
        return rust_unify_type(reg, param->data.reference.elem, arg->data.reference.elem, names,
                               inferred, count);
    case CBM_TYPE_POINTER:
        return rust_unify_type(reg, param->data.pointer.elem, arg->data.pointer.elem, names,
                               inferred, count);
    case CBM_TYPE_SLICE:
        return rust_unify_type(reg, param->data.slice.elem, arg->data.slice.elem, names, inferred,
                               count);
    case CBM_TYPE_TEMPLATE:
        if (param->data.template_type.arg_count != arg->data.template_type.arg_count ||
            !rust_same_type_path(reg, param->data.template_type.template_name,
                                 arg->data.template_type.template_name)) {
            return false;
        }
        for (int i = 0; i < param->data.template_type.arg_count; i++) {
            if (!rust_unify_type(reg, param->data.template_type.template_args[i],
                                 arg->data.template_type.template_args[i], names, inferred,
                                 count)) {
                return false;
            }
        }
        return true;
    case CBM_TYPE_TUPLE:
        if (param->data.tuple.count != arg->data.tuple.count) {
            return false;
        }
        for (int i = 0; i < param->data.tuple.count; i++) {
            if (!rust_unify_type(reg, param->data.tuple.elems[i], arg->data.tuple.elems[i], names,
                                 inferred, count)) {
                return false;
            }
        }
        return true;
    default:
        return cbm_type_equal(param, arg);
    }
}

/* Apply a solved type-param environment to a type, recursively
 * substituting bound param names with their concrete types. Returns
 * the substituted type (arena-allocated when new structure is built).
 *
 * This is the post-solve step of HM-lite: after `rust_unify_type` has
 * filled the `inferred` array, this helper walks a target type and
 * rewrites every `TYPE_PARAM` reference. */
static const CBMType *rust_apply_subst(CBMArena *arena, const CBMType *t, const char **names,
                                       const CBMType **inferred, size_t count) {
    if (!t)
        return t;
    switch (t->kind) {
    case CBM_TYPE_TYPE_PARAM:
        for (size_t i = 0; i < count; i++) {
            if (inferred[i] && names[i] && strcmp(t->data.type_param.name, names[i]) == 0) {
                return inferred[i];
            }
        }
        return cbm_type_unknown();
    case CBM_TYPE_REFERENCE:
        return cbm_type_reference(
            arena, rust_apply_subst(arena, t->data.reference.elem, names, inferred, count));
    case CBM_TYPE_POINTER:
        return cbm_type_pointer(
            arena, rust_apply_subst(arena, t->data.pointer.elem, names, inferred, count));
    case CBM_TYPE_SLICE:
        return cbm_type_slice(arena,
                              rust_apply_subst(arena, t->data.slice.elem, names, inferred, count));
    case CBM_TYPE_TEMPLATE: {
        int n = t->data.template_type.arg_count;
        if (n <= 0)
            return t;
        const CBMType *new_args[16];
        if (n > 16)
            n = 16;
        for (int i = 0; i < n; i++) {
            new_args[i] = rust_apply_subst(arena, t->data.template_type.template_args[i], names,
                                           inferred, count);
        }
        return cbm_type_template(arena, t->data.template_type.template_name, new_args, n);
    }
    case CBM_TYPE_TUPLE: {
        int n = t->data.tuple.count;
        if (n <= 0)
            return t;
        const CBMType *new_elems[16];
        if (n > 16)
            n = 16;
        for (int i = 0; i < n; i++) {
            new_elems[i] = rust_apply_subst(arena, t->data.tuple.elems[i], names, inferred, count);
        }
        return cbm_type_tuple(arena, new_elems, n);
    }
    default:
        return t;
    }
}

static const CBMType *rust_infer_call_return(RustLSPContext *ctx, const CBMRegisteredFunc *fn,
                                             TSNode args) {
    const char **names = fn->type_param_names;
    size_t count = 0;
    while (names[count]) {
        count++;
    }
    const CBMType **inferred = cbm_arena_alloc(ctx->arena, count * sizeof(*inferred));
    if (!inferred) {
        return cbm_type_unknown();
    }
    memset(inferred, 0, count * sizeof(*inferred));

    const CBMType **param = fn->signature->data.func.param_types;
    uint32_t argc = ts_node_is_null(args) ? 0 : ts_node_named_child_count(args);
    for (uint32_t i = 0; i < argc; i++) {
        TSNode child = ts_node_named_child(args, i);
        if (ts_node_is_extra(child)) {
            continue;
        }
        if (!param || !*param ||
            !rust_unify_type(ctx->registry, *param, rust_eval_expr_type(ctx, child), names,
                             inferred, count)) {
            return cbm_type_unknown();
        }
        param++;
    }
    if (param && *param) {
        return cbm_type_unknown();
    }
    return rust_apply_subst(ctx->arena, fn->signature->data.func.return_types[0], names, inferred,
                            count);
}

/* ════════════════════════════════════════════════════════════════════
 * 6. Expression evaluator
 * ════════════════════════════════════════════════════════════════════ */

/* Evaluate the type of a literal child like `integer_literal`, `float_literal`,
 * `string_literal`, `char_literal`, `boolean_literal`. */
static const CBMType *rust_eval_literal_type(RustLSPContext *ctx, const char *kind, TSNode node) {
    if (strcmp(kind, "integer_literal") == 0) {
        char *text = rust_node_text(ctx, node);
        /* Look at suffix. */
        if (text) {
            /* Strip leading `-` if any. */
            const char *p = text;
            if (*p == '-')
                p++;
            /* Find suffix start (first non-digit/non-_/non-x/non-X/non-hex). */
            while (*p && (isdigit((unsigned char)*p) || *p == '_' || *p == '.' || *p == 'x' ||
                          *p == 'X' || *p == 'b' || *p == 'B' || *p == 'o' || *p == 'O' ||
                          (*p >= 'a' && *p <= 'f') || (*p >= 'A' && *p <= 'F'))) {
                p++;
            }
            if (*p) {
                return cbm_type_builtin(ctx->arena, p);
            }
        }
        return cbm_type_builtin(ctx->arena, "i32");
    }
    if (strcmp(kind, "float_literal") == 0) {
        char *text = rust_node_text(ctx, node);
        if (text) {
            const char *p = text;
            while (*p && (isdigit((unsigned char)*p) || *p == '.' || *p == 'e' || *p == 'E' ||
                          *p == '+' || *p == '-' || *p == '_')) {
                p++;
            }
            if (*p) {
                return cbm_type_builtin(ctx->arena, p);
            }
        }
        return cbm_type_builtin(ctx->arena, "f64");
    }
    if (strcmp(kind, "string_literal") == 0 || strcmp(kind, "raw_string_literal") == 0) {
        /* &'static str — represented as &str */
        return cbm_type_reference(ctx->arena, cbm_type_builtin(ctx->arena, "str"));
    }
    if (strcmp(kind, "char_literal") == 0) {
        return cbm_type_builtin(ctx->arena, "char");
    }
    if (strcmp(kind, "boolean_literal") == 0 || strcmp(kind, "true") == 0 ||
        strcmp(kind, "false") == 0) {
        return cbm_type_builtin(ctx->arena, "bool");
    }
    return cbm_type_unknown();
}

/* Length of the crate directory prefix inside a module QN (the part before
 * the crate root's `.src`, or the project segment when no `.src.` appears).
 * Two definitions in one crate share this prefix but not another crate's
 * same-named definition. */
static size_t rust_crate_prefix_len(const char *module_qn) {
    if (!module_qn || !module_qn[0]) {
        return 0;
    }
    const char *last_src = NULL;
    for (const char *p = module_qn; (p = strstr(p, ".src.")) != NULL; p += 5) {
        last_src = p;
    }
    if (last_src) {
        return (size_t)(last_src - module_qn) + 4; /* include ".src" */
    }
    const char *dot = strchr(module_qn, '.');
    return dot ? (size_t)(dot - module_qn) : strlen(module_qn);
}

/* The one free function named `name` under the first `prefix_len` bytes of the
 * caller's module QN: its crate, or its project. NULL when there is none or
 * more than one. */
static const CBMRegisteredFunc *rust_unique_func(RustLSPContext *ctx, const char *name,
                                                 size_t prefix_len) {
    if (!ctx || !ctx->registry || !name || !name[0] || !ctx->module_qn || !prefix_len) {
        return NULL;
    }
    const CBMRegisteredFunc *unique = NULL;
    int matches = 0;
    CBMFreeFuncIter it;
    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, name, &it);
    for (int i; matches < 2 && (i = cbm_free_func_iter_next(&it)) >= 0;) {
        const CBMRegisteredFunc *f = &it.reg->funcs[i];
        if (!f->short_name || !f->qualified_name || f->receiver_type ||
            strcmp(f->short_name, name) != 0) {
            continue;
        }
        if (strncmp(f->qualified_name, ctx->module_qn, prefix_len) != 0 ||
            f->qualified_name[prefix_len] != '.') {
            continue;
        }
        matches++;
        if (matches == 1) {
            unique = f;
        }
    }
    return matches == 1 ? unique : NULL;
}

/* A free function whose short name is unique inside the caller's crate.
 * Handles bare names reached through a glob import (`use crate::support::*`)
 * whose module path cannot be resolved to a definition node. */
static const CBMRegisteredFunc *rust_unique_crate_func(RustLSPContext *ctx, const char *name) {
    return rust_unique_func(ctx, name, rust_crate_prefix_len(ctx->module_qn));
}

/* The function a bare call `name()` that resolved to the unregistered `qn`
 * reaches by its name (rust_unique_crate_func), as the call itself does: not
 * for a local (`table()` of a closure parameter), nor where the project's
 * `use` items close the name, nor where an import takes it from a crate the
 * project does not define. */
static const CBMRegisteredFunc *rust_bare_call_by_name(RustLSPContext *ctx, const char *name,
                                                       const char *qn) {
    if (cbm_scope_contains(ctx->current_scope, name) || rust_is_refused_qn(qn) ||
        cbm_cargo_qn_root_is_external_in((const CBMCargoManifest *)ctx->cargo_manifest, qn,
                                         ctx->module_qn)) {
        return NULL;
    }
    return rust_unique_crate_func(ctx, name);
}

/* `!` or `()`: what a value has that diverges, `return` as well as
 * `{ log(); return; }` and `panic!()`, whose blocks and macros type as `()`. */
static bool rust_type_has_no_value(const CBMType *t) {
    return t->kind == CBM_TYPE_BUILTIN && t->data.builtin.name &&
           (strcmp(t->data.builtin.name, "!") == 0 || strcmp(t->data.builtin.name, "()") == 0);
}

/* The slot of `node` in the current epoch: its entry, or the empty one it goes into. */
static struct CBMRustNodeType *rust_node_type_slot(const CBMRustNodeTypes *types,
                                                   const void *node) {
    uint64_t at = ((uint64_t)(uintptr_t)node >> 3) * 0x9e3779b97f4a7c15ULL;
    for (at ^= at >> 32;; at++) {
        struct CBMRustNodeType *slot = &types->slots[at & (uint64_t)(types->cap - 1)];
        if (slot->epoch != types->epoch || slot->node == node) {
            return slot;
        }
    }
}

/* The type kept for `node`, NULL without one. */
static const CBMType *rust_node_type(const RustLSPContext *ctx, TSNode node) {
    if (ctx->node_types.count == 0) {
        return NULL;
    }
    const struct CBMRustNodeType *slot = rust_node_type_slot(&ctx->node_types, node.id);
    return slot->epoch == ctx->node_types.epoch ? slot->type : NULL;
}

static void rust_keep_node_type(RustLSPContext *ctx, TSNode node, const CBMType *type) {
    enum { FIRST_SLOTS = 64 };
    CBMRustNodeTypes *types = &ctx->node_types;
    if ((types->count + 1) * 2 > types->cap) {
        CBMRustNodeTypes grown = {.cap = types->cap > 0 ? types->cap * 2 : FIRST_SLOTS,
                                  .count = types->count,
                                  .epoch = 1};
        grown.slots = cbm_arena_alloc(ctx->arena, (size_t)grown.cap * sizeof(*grown.slots));
        if (!grown.slots) {
            return;
        }
        memset(grown.slots, 0, (size_t)grown.cap * sizeof(*grown.slots));
        for (int i = 0; i < types->cap; i++) {
            if (types->slots[i].epoch == types->epoch) {
                struct CBMRustNodeType *slot =
                    rust_node_type_slot(&grown, types->slots[i].node);
                *slot = types->slots[i];
                slot->epoch = grown.epoch;
            }
        }
        *types = grown;
    }
    struct CBMRustNodeType *slot = rust_node_type_slot(types, node.id);
    types->count += slot->epoch != types->epoch;
    *slot = (struct CBMRustNodeType){node.id, type, types->epoch};
}

/* The next function starts without kept types. */
static void rust_forget_node_types(RustLSPContext *ctx) {
    ctx->node_types.count = 0;
    ctx->node_types.epoch++;
}


/* Look up the registered method or field type for a field/method-style
 * access. Field syntax (`obj.name`) with prefer_field set checks the declared
 * field first; method calls keep inherent method → field order. */
static const CBMType *rust_eval_member_access(RustLSPContext *ctx, const CBMType *recv,
                                              const char *member, bool prefer_field);

static const CBMType *rust_eval_node_type(RustLSPContext *ctx, TSNode node, const char *kind);

/* Whether the type of `node` comes from expressions inside of it: the end of a block,
 * the arm of a match, an element, an argument. */
static bool rust_reads_inside(TSNode node, const char *kind) {
    static const char *const kinds[] = {"block",
                                        "match_expression",
                                        "tuple_expression",
                                        "array_expression",
                                        "range_expression",
                                        "macro_invocation"};
    for (size_t i = 0; i < sizeof(kinds) / sizeof(kinds[0]); i++) {
        if (strcmp(kind, kinds[i]) == 0) {
            return true;
        }
    }
    if (strcmp(kind, "call_expression") != 0) {
        return false;
    }
    TSNode function = ts_node_child_by_field_name(node, "function", 8);
    return !ts_node_is_null(function) && strcmp(ts_node_type(function), "field_expression") != 0;
}

/* The type of an expression. What a node has its type from is known by now when it is
 * an operand (rust_read_operands), and is read anew for each level when it stands
 * inside: that goes INSIDE_DEEP levels down, and what lies deeper is unknown. */
const CBMType *rust_eval_expr_type(RustLSPContext *ctx, TSNode node) {
    enum { INSIDE_DEEP = 32 };
    if (ts_node_is_null(node)) {
        return cbm_type_unknown();
    }
    const CBMType *kept = rust_node_type(ctx, node);
    if (kept) {
        return kept;
    }
    const char *kind = ts_node_type(node);
    const bool inside = rust_reads_inside(node, kind);
    if (inside && ctx->eval_inside >= INSIDE_DEEP) {
        return cbm_type_unknown();
    }
    CBM_LSP_WORK(1);
    ctx->eval_inside += inside;
    const CBMType *type = rust_eval_node_type(ctx, node, kind);
    ctx->eval_inside -= inside;
    return type;
}

static const CBMType *rust_eval_node_type(RustLSPContext *ctx, TSNode node, const char *kind) {
    /* Identifier: scope or registered symbol. */
    if (strcmp(kind, "identifier") == 0) {
        char *name = rust_node_text(ctx, node);
        if (!name) {
            return cbm_type_unknown();
        }
        const CBMType *t = cbm_scope_lookup(ctx->current_scope, name);
        if (!cbm_type_is_unknown(t)) {
            return t;
        }
        /* Module-level function. */
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->module_qn, name);
        if (f && f->signature) {
            return f->signature;
        }
        /* Use-aliased symbol: resolve path then look up. */
        const char *full = rust_resolve_use(ctx, name);
        if (full) {
            const char *qn = convert_path_to_qn(ctx->arena, full);
            const CBMRegisteredFunc *uf = cbm_registry_lookup_func(ctx->registry, qn);
            if (uf && uf->signature) {
                return uf->signature;
            }
            const CBMRegisteredType *ut = cbm_registry_lookup_type(ctx->registry, qn);
            if (ut) {
                return cbm_type_named(ctx->arena, qn);
            }
        }
        /* Same-module type? */
        const char *type_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name);
        if (cbm_registry_lookup_type(ctx->registry, type_qn)) {
            return cbm_type_named(ctx->arena, type_qn);
        }
        return cbm_type_unknown();
    }

    /* self_parameter token: bound in scope as `self`. */
    if (strcmp(kind, "self") == 0 || strcmp(kind, "self_parameter") == 0) {
        return cbm_scope_lookup(ctx->current_scope, "self");
    }

    /* scoped_identifier: A::B::C — could be a function or a type. */
    if (strcmp(kind, "scoped_identifier") == 0) {
        char *path = rust_node_text(ctx, node);
        if (!path) {
            return cbm_type_unknown();
        }
        const char *qn = rust_resolve_path_expr(ctx, path);
        if (!qn) {
            return cbm_type_unknown();
        }
        const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, qn);
        if (f && f->signature) {
            return f->signature;
        }
        if (cbm_registry_lookup_type(ctx->registry, qn)) {
            return cbm_type_named(ctx->arena, qn);
        }
        return cbm_type_unknown();
    }

    /* generic_function: foo::<T> */
    if (strcmp(kind, "generic_function") == 0) {
        TSNode fn = ts_node_child_by_field_name(node, "function", 8);
        if (!ts_node_is_null(fn)) {
            return rust_eval_expr_type(ctx, fn);
        }
    }

    /* field_expression: obj.field or obj.0 (tuple) */
    if (strcmp(kind, "field_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        TSNode field = ts_node_child_by_field_name(node, "field", 5);
        if (ts_node_is_null(value) || ts_node_is_null(field)) {
            return cbm_type_unknown();
        }
        return rust_eval_field_step(ctx, rust_eval_expr_type(ctx, value), field);
    }

    /* call_expression: any callable invocation. */
    if (strcmp(kind, "call_expression") == 0) {
        TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
        TSNode args_node = ts_node_child_by_field_name(node, "arguments", 9);
        if (ts_node_is_null(func_node)) {
            return cbm_type_unknown();
        }
        const char *fk = ts_node_type(func_node);

        /* Constructor of a tuple struct, unit-like struct, or stdlib
         * factory invoked via path. Try the registry; on miss, also try
         * UFCS-style method lookup to catch `String::new()`,
         * `Vec::new()`, etc. */
        if (strcmp(fk, "identifier") == 0 || strcmp(fk, "scoped_identifier") == 0) {
            char *path = rust_node_text(ctx, func_node);
            if (path) {
                /* Strip ALL turbofish (`::<...>`) so the lookup below
                 * ignores explicit type arguments — handles forms like
                 * `Vec::<i32>::new` and `parse::<u32>`. */
                rust_strip_turbofish(path);
                const char *qn = rust_resolve_func_path(ctx, path);
                if (qn) {
                    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, qn);
                    if (rt) {
                        return cbm_type_named(ctx->arena, qn);
                    }
                    const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, qn);
                    if ((!f || !f->signature) && strcmp(fk, "identifier") == 0) {
                        f = rust_bare_call_by_name(ctx, path, qn);
                    }
                    if (f && f->signature && f->signature->kind == CBM_TYPE_FUNC) {
                        const CBMType *const *rt_arr = f->signature->data.func.return_types;
                        if (rt_arr && rt_arr[0]) {
                            if (!f->receiver_type && f->type_param_names) {
                                if (strcmp(fk, "identifier") == 0 &&
                                    cbm_scope_contains(ctx->current_scope, path)) {
                                    const CBMType *local =
                                        cbm_scope_lookup(ctx->current_scope, path);
                                    return local && local->kind == CBM_TYPE_FUNC &&
                                                   local->data.func.return_types &&
                                                   local->data.func.return_types[0]
                                               ? local->data.func.return_types[0]
                                               : cbm_type_unknown();
                                }
                                return rust_infer_call_return(ctx, f, args_node);
                            }
                            const CBMType *ret = rt_arr[0];
                            /* Constructor-style on a stdlib receiver with
                             * `unknown` return — substitute the receiver
                             * type so chains keep typing. The heuristic
                             * matches `new`, `default`, anything starting
                             * with `from_` / `with_`, plus a small list of
                             * common factory verbs.
                             *
                             * For smart-pointer factories (`Box::new`,
                             * `Rc::new`, `Arc::new`, `RefCell::new`,
                             * `Pin::new`, `Mutex::new`, `RwLock::new`)
                             * we also try to capture the first call
                             * argument's type as a TEMPLATE arg so the
                             * Deref chain has something to peel. */
                            if (f->receiver_type && cbm_type_is_unknown(ret) && f->short_name &&
                                (strcmp(f->short_name, "new") == 0 ||
                                 strcmp(f->short_name, "default") == 0 ||
                                 strcmp(f->short_name, "open") == 0 ||
                                 strcmp(f->short_name, "create") == 0 ||
                                 strcmp(f->short_name, "create_new") == 0 ||
                                 strcmp(f->short_name, "bind") == 0 ||
                                 strcmp(f->short_name, "connect") == 0 ||
                                 strcmp(f->short_name, "spawn") == 0 ||
                                 strcmp(f->short_name, "now") == 0 ||
                                 strncmp(f->short_name, "from_", 5) == 0 ||
                                 strncmp(f->short_name, "with_", 5) == 0 ||
                                 strcmp(f->short_name, "from") == 0)) {
                                /* Detect smart-pointer wrappers and
                                 * capture the first arg's type so
                                 * `let b = Box::new(x); b.method()`
                                 * dispatches via Deref. */
                                bool is_wrapper = strcmp(f->short_name, "new") == 0 &&
                                                  rust_type_derefs_to_first_arg(f->receiver_type);
                                if (is_wrapper && !ts_node_is_null(args_node)) {
                                    uint32_t anc = ts_node_named_child_count(args_node);
                                    if (anc > 0) {
                                        const CBMType *arg_t = rust_eval_expr_type(
                                            ctx, ts_node_named_child(args_node, 0));
                                        if (arg_t && !cbm_type_is_unknown(arg_t)) {
                                            return cbm_type_template(ctx->arena, f->receiver_type,
                                                                     &arg_t, 1);
                                        }
                                    }
                                }
                                return cbm_type_named(ctx->arena, f->receiver_type);
                            }
                            /* Self -> receiver_type substitution, also inside Result/Option. */
                            if (f->receiver_type) {
                                return rust_substitute_self(ctx->arena, ret, f->receiver_type);
                            }
                            return ret;
                        }
                    }
                    /* UFCS path lookup: split off short name and try
                     * `cbm_registry_lookup_method`. */
                    const char *dot = strrchr(qn, '.');
                    if (dot) {
                        char *head = cbm_arena_strndup(ctx->arena, qn, (size_t)(dot - qn));
                        const char *short_name = dot + 1;
                        const CBMRegisteredFunc *m =
                            cbm_registry_lookup_method_aliased(ctx->registry, head, short_name);
                        if (!m && ctx->module_qn) {
                            const char *full_head =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, head);
                            m = cbm_registry_lookup_method_aliased(ctx->registry, full_head,
                                                                   short_name);
                            if (m)
                                head = (char *)full_head;
                        }
                        if (m && m->signature && m->signature->kind == CBM_TYPE_FUNC &&
                            m->signature->data.func.return_types &&
                            m->signature->data.func.return_types[0]) {
                            const CBMType *ret = m->signature->data.func.return_types[0];
                            /* Substitute Self / unknown returns with the
                             * receiver type so chained calls keep typing. */
                            const char *self_qn = m->receiver_type ? m->receiver_type : head;
                            ret = rust_substitute_self(ctx->arena, ret, self_qn);
                            if (cbm_type_is_unknown(ret) &&
                                (strcmp(short_name, "new") == 0 ||
                                 strcmp(short_name, "default") == 0 ||
                                 strcmp(short_name, "with_capacity") == 0 ||
                                 strcmp(short_name, "from") == 0)) {
                                /* Smart-pointer wrap: capture first arg
                                 * type into a TEMPLATE so Deref can peel. */
                                if (strcmp(short_name, "new") == 0 &&
                                    (rust_type_derefs_to_first_arg(head) ||
                                     rust_type_wraps_first_arg(head)) &&
                                    !ts_node_is_null(args_node)) {
                                    uint32_t anc = ts_node_named_child_count(args_node);
                                    if (anc > 0) {
                                        const CBMType *arg_t = rust_eval_expr_type(
                                            ctx, ts_node_named_child(args_node, 0));
                                        if (arg_t && !cbm_type_is_unknown(arg_t)) {
                                            return cbm_type_template(ctx->arena, head, &arg_t, 1);
                                        }
                                    }
                                }
                                return cbm_type_named(ctx->arena, head);
                            }
                            return ret;
                        }
                    }
                }
            }
        }

        /* Method call expressed as field_expression callee. */
        if (strcmp(fk, "field_expression") == 0) {
            TSNode value = ts_node_child_by_field_name(func_node, "value", 5);
            TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
            if (!ts_node_is_null(value) && !ts_node_is_null(field)) {
                const CBMType *recv = rust_eval_expr_type(ctx, value);
                char *mname = rust_node_text(ctx, field);
                if (mname && recv) {
                    const CBMType *base = recv;
                    while (base && base->kind == CBM_TYPE_REFERENCE) {
                        base = base->data.reference.elem;
                    }
                    /* Slices and arrays produce the same Iterator chain type as Vec. */
                    if (base && base->kind == CBM_TYPE_SLICE &&
                        (strcmp(mname, "iter") == 0 || strcmp(mname, "iter_mut") == 0 ||
                         strcmp(mname, "into_iter") == 0)) {
                        const CBMType *elem = base->data.slice.elem;
                        if (elem) {
                            return cbm_type_template(ctx->arena, "core.iter.Iterator", &elem, 1);
                        }
                        return cbm_type_template(ctx->arena, "core.iter.Iterator", NULL, 0);
                    }
                    /* Template Vec<T> method handling */
                    if (base && base->kind == CBM_TYPE_TEMPLATE) {
                        const char *tname = base->data.template_type.template_name;
                        /* RefCell: borrow()/borrow_mut() hand out the inner
                         * value (Ref<T>/RefMut<T> dereference to T); RefCell
                         * itself does not dereference. */
                        if (rust_type_wraps_first_arg(tname) &&
                            (strcmp(mname, "borrow") == 0 || strcmp(mname, "borrow_mut") == 0) &&
                            base->data.template_type.arg_count > 0) {
                            return base->data.template_type.template_args[0];
                        }
                        /* Iterator-producing methods on Vec/&[T]/Option/Result/HashMap. */
                        if (strstr(tname, "Vec") || strstr(tname, "VecDeque") ||
                            strstr(tname, "HashSet") || strstr(tname, "BTreeSet")) {
                            if (strcmp(mname, "iter") == 0 || strcmp(mname, "iter_mut") == 0 ||
                                strcmp(mname, "into_iter") == 0 || strcmp(mname, "drain") == 0) {
                                /* Iterator<Item=T> — represent loosely as the elem type for our
                                 * downstream chain calls. Even when the elem type is not
                                 * known, return Iterator (with no args) so further chain calls
                                 * can still attribute via Iterator's registered methods. */
                                if (base->data.template_type.arg_count > 0) {
                                    return cbm_type_template(
                                        ctx->arena, "core.iter.Iterator",
                                        &base->data.template_type.template_args[0], 1);
                                }
                                return cbm_type_template(ctx->arena, "core.iter.Iterator", NULL, 0);
                            }
                            /* Methods returning the element type directly. */
                            if (strcmp(mname, "remove") == 0 || strcmp(mname, "swap_remove") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    return base->data.template_type.template_args[0];
                                }
                            }
                            if (strcmp(mname, "len") == 0 || strcmp(mname, "capacity") == 0) {
                                return cbm_type_builtin(ctx->arena, "usize");
                            }
                            if (strcmp(mname, "is_empty") == 0 || strcmp(mname, "contains") == 0) {
                                return cbm_type_builtin(ctx->arena, "bool");
                            }
                            if (strcmp(mname, "first") == 0 || strcmp(mname, "last") == 0 ||
                                strcmp(mname, "get") == 0 || strcmp(mname, "pop") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    const CBMType *opt_args[1] = {
                                        base->data.template_type.template_args[0]};
                                    return cbm_type_template(ctx->arena, "core.option.Option",
                                                             opt_args, 1);
                                }
                            }
                            if (strcmp(mname, "as_slice") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    return cbm_type_reference(
                                        ctx->arena,
                                        cbm_type_slice(ctx->arena,
                                                       base->data.template_type.template_args[0]));
                                }
                            }
                        }
                        if (strstr(tname, "Option")) {
                            if (strcmp(mname, "unwrap") == 0 || strcmp(mname, "expect") == 0 ||
                                strcmp(mname, "unwrap_or") == 0 ||
                                strcmp(mname, "unwrap_or_default") == 0 ||
                                strcmp(mname, "unwrap_or_else") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    return base->data.template_type.template_args[0];
                                }
                            }
                            if (strcmp(mname, "is_some") == 0 || strcmp(mname, "is_none") == 0) {
                                return cbm_type_builtin(ctx->arena, "bool");
                            }
                            if (strcmp(mname, "as_ref") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    const CBMType *arg0 = cbm_type_reference(
                                        ctx->arena, base->data.template_type.template_args[0]);
                                    return cbm_type_template(ctx->arena, "core.option.Option",
                                                             &arg0, 1);
                                }
                            }
                        }
                        if (strstr(tname, "Result")) {
                            if (strcmp(mname, "unwrap") == 0 || strcmp(mname, "expect") == 0 ||
                                strcmp(mname, "unwrap_or") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    return base->data.template_type.template_args[0];
                                }
                            }
                            if (strcmp(mname, "ok") == 0 &&
                                base->data.template_type.arg_count > 0) {
                                const CBMType *a0 = base->data.template_type.template_args[0];
                                return cbm_type_template(ctx->arena, "core.option.Option", &a0, 1);
                            }
                            if (strcmp(mname, "err") == 0 &&
                                base->data.template_type.arg_count > 1) {
                                const CBMType *a1 = base->data.template_type.template_args[1];
                                return cbm_type_template(ctx->arena, "core.option.Option", &a1, 1);
                            }
                            if (strcmp(mname, "is_ok") == 0 || strcmp(mname, "is_err") == 0) {
                                return cbm_type_builtin(ctx->arena, "bool");
                            }
                        }
                        if (strstr(tname, "Iterator")) {
                            /* map/filter/take/skip/rev/chain → Iterator (with the relevant elem) */
                            if (strcmp(mname, "collect") == 0) {
                                /* Often Vec<Item>; without turbofish info we model as Vec<elem>. */
                                if (base->data.template_type.arg_count > 0) {
                                    return cbm_type_template(ctx->arena, "alloc.vec.Vec",
                                                             base->data.template_type.template_args,
                                                             base->data.template_type.arg_count);
                                }
                            }
                            if (strcmp(mname, "count") == 0 || strcmp(mname, "len") == 0) {
                                return cbm_type_builtin(ctx->arena, "usize");
                            }
                            if (strcmp(mname, "next") == 0 || strcmp(mname, "last") == 0 ||
                                strcmp(mname, "nth") == 0 || strcmp(mname, "find") == 0 ||
                                strcmp(mname, "max") == 0 || strcmp(mname, "min") == 0 ||
                                strcmp(mname, "max_by") == 0 || strcmp(mname, "min_by") == 0) {
                                if (base->data.template_type.arg_count > 0) {
                                    const CBMType *a0 = base->data.template_type.template_args[0];
                                    return cbm_type_template(ctx->arena, "core.option.Option", &a0,
                                                             1);
                                }
                            }
                            if (strcmp(mname, "map") == 0) {
                                /* The closure makes another item; its type is not known here. */
                                return cbm_type_template(ctx->arena, "core.iter.Iterator", NULL, 0);
                            }
                            if (strcmp(mname, "filter") == 0 ||
                                strcmp(mname, "take") == 0 || strcmp(mname, "skip") == 0 ||
                                strcmp(mname, "rev") == 0 || strcmp(mname, "cloned") == 0 ||
                                strcmp(mname, "copied") == 0 || strcmp(mname, "step_by") == 0 ||
                                strcmp(mname, "fuse") == 0 || strcmp(mname, "peekable") == 0 ||
                                strcmp(mname, "by_ref") == 0 || strcmp(mname, "take_while") == 0 ||
                                strcmp(mname, "skip_while") == 0 || strcmp(mname, "inspect") == 0) {
                                return base; /* preserves Iterator<Item> */
                            }
                            if ((strcmp(mname, "sum") == 0 || strcmp(mname, "product") == 0 ||
                                 strcmp(mname, "fold") == 0 || strcmp(mname, "reduce") == 0) &&
                                base->data.template_type.arg_count > 0) {
                                return base->data.template_type.template_args[0];
                            }
                            if (strcmp(mname, "any") == 0 || strcmp(mname, "all") == 0) {
                                return cbm_type_builtin(ctx->arena, "bool");
                            }
                            if (strcmp(mname, "position") == 0) {
                                const CBMType *usize = cbm_type_builtin(ctx->arena, "usize");
                                return cbm_type_template(ctx->arena, "core.option.Option", &usize,
                                                         1);
                            }
                            if (strcmp(mname, "enumerate") == 0 &&
                                base->data.template_type.arg_count > 0) {
                                /* Iterator<(usize, T)>. */
                                const CBMType *pair[2] = {
                                    cbm_type_builtin(ctx->arena, "usize"),
                                    base->data.template_type.template_args[0]};
                                const CBMType *tup = cbm_type_tuple(ctx->arena, pair, 2);
                                return cbm_type_template(ctx->arena, "core.iter.Iterator", &tup, 1);
                            }
                        }
                        /* HashMap<K, V> / BTreeMap<K, V> generics. */
                        if (strstr(tname, "HashMap") || strstr(tname, "BTreeMap")) {
                            if (strcmp(mname, "len") == 0) {
                                return cbm_type_builtin(ctx->arena, "usize");
                            }
                            if (strcmp(mname, "is_empty") == 0 ||
                                strcmp(mname, "contains_key") == 0) {
                                return cbm_type_builtin(ctx->arena, "bool");
                            }
                            if (strcmp(mname, "get") == 0 || strcmp(mname, "get_mut") == 0 ||
                                strcmp(mname, "remove") == 0) {
                                if (base->data.template_type.arg_count > 1) {
                                    const CBMType *v = base->data.template_type.template_args[1];
                                    if (strcmp(mname, "remove") != 0) {
                                        /* get returns Option<&V>, get_mut Option<&mut V>. */
                                        v = cbm_type_reference(ctx->arena, v);
                                    }
                                    return cbm_type_template(ctx->arena, "core.option.Option", &v,
                                                             1);
                                }
                            }
                            if (strcmp(mname, "iter") == 0 || strcmp(mname, "iter_mut") == 0) {
                                /* Iterator<(K, V)>. */
                                if (base->data.template_type.arg_count > 1) {
                                    const CBMType *pair[2] = {
                                        base->data.template_type.template_args[0],
                                        base->data.template_type.template_args[1]};
                                    const CBMType *tup = cbm_type_tuple(ctx->arena, pair, 2);
                                    return cbm_type_template(ctx->arena, "core.iter.Iterator", &tup,
                                                             1);
                                }
                            }
                            if (strcmp(mname, "keys") == 0 &&
                                base->data.template_type.arg_count > 0) {
                                return cbm_type_template(ctx->arena, "core.iter.Iterator",
                                                         &base->data.template_type.template_args[0],
                                                         1);
                            }
                            if (strcmp(mname, "values") == 0 &&
                                base->data.template_type.arg_count > 1) {
                                return cbm_type_template(ctx->arena, "core.iter.Iterator",
                                                         &base->data.template_type.template_args[1],
                                                         1);
                            }
                        }
                    }
                    /* Fall through: registered method on the named type.
                     * Unwrap the resulting FUNC signature to its first
                     * return type so chains like
                     * `String::new().to_uppercase().len()` keep typing
                     * across each link. */
                    const CBMType *t = rust_eval_member_access(ctx, recv, mname, false);
                    if (t && t->kind == CBM_TYPE_FUNC && t->data.func.return_types &&
                        t->data.func.return_types[0]) {
                        const CBMType *ret = t->data.func.return_types[0];
                        /* Self -> receiver (also inside Result/Option). */
                        const CBMType *rb = recv;
                        while (rb && rb->kind == CBM_TYPE_REFERENCE)
                            rb = rb->data.reference.elem;
                        if (rb && rb->kind == CBM_TYPE_NAMED) {
                            ret = rust_substitute_self(ctx->arena, ret,
                                                       rb->data.named.qualified_name);
                        }
                        return ret;
                    }
                    return t;
                }
            }
        }

        /* Fallback: function expression's return type. */
        const CBMType *func_type = rust_eval_expr_type(ctx, func_node);
        if (func_type && func_type->kind == CBM_TYPE_FUNC && func_type->data.func.return_types &&
            func_type->data.func.return_types[0]) {
            return func_type->data.func.return_types[0];
        }
        if (func_type && func_type->kind == CBM_TYPE_NAMED) {
            return func_type;
        }
        return cbm_type_unknown();
    }

    /* macro_invocation: vec!, format!, … */
    if (strcmp(kind, "macro_invocation") == 0) {
        TSNode mname = ts_node_child_by_field_name(node, "macro", 5);
        if (ts_node_is_null(mname) && ts_node_named_child_count(node) > 0) {
            mname = ts_node_named_child(node, 0);
        }
        char *name = rust_node_text(ctx, mname);
        if (!name) {
            return cbm_type_unknown();
        }
        if (strcmp(name, "vec") == 0) {
            /* vec![T] — peek first argument's type. */
            TSNode args = ts_node_child_by_field_name(node, "arguments", 9);
            if (!ts_node_is_null(args)) {
                /* args is a token_tree; skim its named children for the first
                 * expression token. */
                uint32_t nc = ts_node_named_child_count(args);
                for (uint32_t i = 0; i < nc; i++) {
                    TSNode c = ts_node_named_child(args, i);
                    const CBMType *elem = rust_eval_expr_type(ctx, c);
                    if (elem && !cbm_type_is_unknown(elem)) {
                        return cbm_type_template(ctx->arena, "alloc.vec.Vec", &elem, 1);
                    }
                }
            }
            return cbm_type_template(ctx->arena, "alloc.vec.Vec", NULL, 0);
        }
        if (is_string_macro(name)) {
            return cbm_type_named(ctx->arena, "alloc.string.String");
        }
        if (is_void_macro(name)) {
            return cbm_type_builtin(ctx->arena, "()");
        }
        return cbm_type_unknown();
    }

    /* reference_expression: &x or &mut x */
    if (strcmp(kind, "reference_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value) && ts_node_named_child_count(node) > 0) {
            value = ts_node_named_child(node, 0);
        }
        return cbm_type_reference(ctx->arena, rust_eval_expr_type(ctx, value));
    }

    /* unary_expression — *x dereferences, !x is bool, -x same as operand */
    if (strcmp(kind, "unary_expression") == 0) {
        TSNode operand = ts_node_named_child_count(node) > 0
                             ? ts_node_named_child(node, ts_node_named_child_count(node) - 1)
                             : (TSNode){0};
        char *op = NULL;
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode c = ts_node_child(node, i);
            if (!ts_node_is_named(c)) {
                op = rust_node_text(ctx, c);
                if (op)
                    break;
            }
        }
        const CBMType *inner =
            ts_node_is_null(operand) ? cbm_type_unknown() : rust_eval_expr_type(ctx, operand);
        if (op && strcmp(op, "*") == 0) {
            if (inner && inner->kind == CBM_TYPE_REFERENCE) {
                return inner->data.reference.elem;
            }
            if (inner && inner->kind == CBM_TYPE_POINTER) {
                return inner->data.pointer.elem;
            }
            return inner;
        }
        if (op && strcmp(op, "!") == 0) {
            return cbm_type_builtin(ctx->arena, "bool");
        }
        return inner;
    }

    /* binary_expression — comparisons → bool, logical → bool, arith → left */
    if (strcmp(kind, "binary_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_named(c))
                continue;
            char *op = rust_node_text(ctx, c);
            if (!op)
                continue;
            if (strcmp(op, "==") == 0 || strcmp(op, "!=") == 0 || strcmp(op, "<") == 0 ||
                strcmp(op, ">") == 0 || strcmp(op, "<=") == 0 || strcmp(op, ">=") == 0 ||
                strcmp(op, "&&") == 0 || strcmp(op, "||") == 0) {
                return cbm_type_builtin(ctx->arena, "bool");
            }
            break;
        }
        if (!ts_node_is_null(left)) {
            return rust_eval_expr_type(ctx, left);
        }
        return cbm_type_unknown();
    }

    /* index_expression */
    if (strcmp(kind, "index_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value) && ts_node_named_child_count(node) > 0) {
            value = ts_node_named_child(node, 0);
        }
        const CBMType *op_type = rust_eval_expr_type(ctx, value);
        const CBMType *base = op_type;
        while (base && base->kind == CBM_TYPE_REFERENCE)
            base = base->data.reference.elem;
        if (base && base->kind == CBM_TYPE_SLICE) {
            return base->data.slice.elem;
        }
        if (base && base->kind == CBM_TYPE_TEMPLATE) {
            const char *nm = base->data.template_type.template_name;
            if ((strstr(nm, "Vec") || strstr(nm, "VecDeque")) &&
                base->data.template_type.arg_count > 0) {
                return base->data.template_type.template_args[0];
            }
            if ((strstr(nm, "HashMap") || strstr(nm, "BTreeMap")) &&
                base->data.template_type.arg_count > 1) {
                return base->data.template_type.template_args[1];
            }
        }
        return cbm_type_unknown();
    }

    /* parenthesized_expression */
    if (strcmp(kind, "parenthesized_expression") == 0 && ts_node_named_child_count(node) > 0) {
        return rust_eval_expr_type(ctx, ts_node_named_child(node, 0));
    }

    /* try_expression: e? — peel one Result<T, _> / Option<T> layer. */
    if (strcmp(kind, "try_expression") == 0 && ts_node_named_child_count(node) > 0) {
        const CBMType *inner = rust_eval_expr_type(ctx, ts_node_named_child(node, 0));
        if (inner && inner->kind == CBM_TYPE_TEMPLATE) {
            const char *nm = inner->data.template_type.template_name;
            if ((strstr(nm, "Result") || strstr(nm, "Option")) &&
                inner->data.template_type.arg_count > 0) {
                return inner->data.template_type.template_args[0];
            }
        }
        return inner;
    }

    /* await_expression: future.await — peel one Future / Poll layer naively. */
    if (strcmp(kind, "await_expression") == 0 && ts_node_named_child_count(node) > 0) {
        const CBMType *inner = rust_eval_expr_type(ctx, ts_node_named_child(node, 0));
        if (inner && inner->kind == CBM_TYPE_TEMPLATE && inner->data.template_type.arg_count > 0) {
            return inner->data.template_type.template_args[0];
        }
        return inner;
    }

    /* type_cast_expression: x as T */
    if (strcmp(kind, "type_cast_expression") == 0) {
        TSNode tn = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(tn)) {
            return rust_parse_type_node(ctx, tn);
        }
    }

    /* tuple_expression */
    if (strcmp(kind, "tuple_expression") == 0) {
        const CBMType *elems[16];
        int count = 0;
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc && count < 16; i++) {
            elems[count++] = rust_eval_expr_type(ctx, ts_node_named_child(node, i));
        }
        if (count == 0) {
            return cbm_type_builtin(ctx->arena, "()");
        }
        if (count == 1) {
            return elems[0];
        }
        return cbm_type_tuple(ctx->arena, elems, count);
    }

    /* array_expression: [a, b, c] */
    if (strcmp(kind, "array_expression") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            const CBMType *elem = rust_eval_expr_type(ctx, ts_node_named_child(node, 0));
            return cbm_type_slice(ctx->arena, elem);
        }
        return cbm_type_unknown();
    }

    /* range_expression: a..b, a..=b, a.., ..b, .. — model as
     * Iterator<elem> so chains like `(0..n).map(...).count()` keep
     * typing. The element type is the type of the start/end expr. */
    if (strcmp(kind, "range_expression") == 0) {
        const CBMType *elem_type = NULL;
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_named_child(node, i);
            const CBMType *t = rust_eval_expr_type(ctx, c);
            if (t && !cbm_type_is_unknown(t)) {
                elem_type = t;
                break;
            }
        }
        if (elem_type) {
            return cbm_type_template(ctx->arena, "core.iter.Iterator", &elem_type, 1);
        }
        return cbm_type_template(ctx->arena, "core.iter.Iterator", NULL, 0);
    }

    /* unit_expression */
    if (strcmp(kind, "unit_expression") == 0) {
        return cbm_type_builtin(ctx->arena, "()");
    }

    /* struct_expression: Foo { … } */
    if (strcmp(kind, "struct_expression") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (ts_node_is_null(name_node) && ts_node_named_child_count(node) > 0) {
            name_node = ts_node_named_child(node, 0);
        }
        if (!ts_node_is_null(name_node)) {
            char *path = rust_node_text(ctx, name_node);
            if (path) {
                return cbm_type_named(ctx->arena, resolve_path_to_type_qn(ctx, path));
            }
        }
        return cbm_type_unknown();
    }

    /* if_expression / match_expression / block / loop_expression — value of
     * the trailing expression in the consequence. */
    if (strcmp(kind, "if_expression") == 0) {
        TSNode cons = ts_node_child_by_field_name(node, "consequence", 11);
        if (!ts_node_is_null(cons)) {
            return rust_eval_expr_type(ctx, cons);
        }
    }
    if (strcmp(kind, "match_expression") == 0) {
        /* Evaluate each arm's value in a scope where its pattern is bound from
         * the scrutinee type, so `let entry = match map.get_mut(&h) {
         * Some(e) => e, ... };` types `entry`. An arm that diverges (`None =>
         * return` first) says nothing of the match: the next arms are read. */
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        const CBMType *scrutinee =
            ts_node_is_null(value) ? cbm_type_unknown() : rust_eval_expr_type(ctx, value);
        const CBMType *no_value = NULL;
        TSNode body = ts_node_child_by_field_name(node, "body", 4);
        if (!ts_node_is_null(body)) {
            uint32_t nc = ts_node_named_child_count(body);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode arm = ts_node_named_child(body, i);
                if (strcmp(ts_node_type(arm), "match_arm") != 0)
                    continue;
                TSNode pat = ts_node_child_by_field_name(arm, "pattern", 7);
                TSNode v = ts_node_child_by_field_name(arm, "value", 5);
                if (ts_node_is_null(v))
                    continue;
                CBMScope *saved = ctx->current_scope;
                ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
                ctx->evaluating++;
                if (!ts_node_is_null(pat))
                    rust_bind_pattern(ctx, pat, scrutinee);
                ctx->evaluating--;
                const CBMType *arm_type = rust_eval_expr_type(ctx, v);
                ctx->current_scope = saved;
                if (!arm_type || cbm_type_is_unknown(arm_type))
                    continue;
                if (!rust_type_has_no_value(arm_type))
                    return arm_type;
                if (!no_value)
                    no_value = arm_type;
            }
        }
        return no_value ? no_value : cbm_type_unknown();
    }
    if (strcmp(kind, "block") == 0) {
        /* Find the last expression child (the trailing expression of the block). */
        uint32_t nc = ts_node_named_child_count(node);
        TSNode last = {0};
        bool found = false;
        for (uint32_t i = nc; i > 0; i--) {
            TSNode c = ts_node_named_child(node, i - 1);
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "expression_statement") != 0 && strcmp(ck, "let_declaration") != 0 &&
                strcmp(ck, "empty_statement") != 0 && strcmp(ck, "line_comment") != 0 &&
                strcmp(ck, "block_comment") != 0) {
                last = c;
                found = true;
                break;
            }
        }
        if (found) {
            CBMScope *saved = ctx->current_scope;
            ctx->current_scope = cbm_scope_push(ctx->arena, saved);
            CBMRustBlock *outer = rust_enter_block(ctx, node);
            const CBMType *type = rust_eval_expr_type(ctx, last);
            ctx->block = outer;
            ctx->current_scope = saved;
            return type;
        }
        return cbm_type_builtin(ctx->arena, "()");
    }
    if (strcmp(kind, "loop_expression") == 0) {
        return cbm_type_builtin(ctx->arena, "()");
    }

    /* closure_expression: |a, b| body — best effort. Return type comes from
     * the body's last expression if present. */
    if (strcmp(kind, "closure_expression") == 0) {
        TSNode body = ts_node_child_by_field_name(node, "body", 4);
        if (ts_node_is_null(body)) {
            return cbm_type_func(ctx->arena, NULL, NULL, NULL);
        }
        return cbm_type_func(ctx->arena, NULL, NULL, NULL);
    }

    /* Literals fall through. */
    if (strcmp(kind, "integer_literal") == 0 || strcmp(kind, "float_literal") == 0 ||
        strcmp(kind, "string_literal") == 0 || strcmp(kind, "raw_string_literal") == 0 ||
        strcmp(kind, "char_literal") == 0 || strcmp(kind, "boolean_literal") == 0 ||
        strcmp(kind, "true") == 0 || strcmp(kind, "false") == 0) {
        return rust_eval_literal_type(ctx, kind, node);
    }

    /* break / continue / return — expressions with no useful type for callers. */
    if (strcmp(kind, "return_expression") == 0 || strcmp(kind, "break_expression") == 0 ||
        strcmp(kind, "continue_expression") == 0 || strcmp(kind, "yield_expression") == 0) {
        return cbm_type_builtin(ctx->arena, "!");
    }

    return cbm_type_unknown();
}

/* Bidirectional wrapper. Evaluate `node` with an `expected` hint. The
 * hint is used post-synthesis: if synthesis returned an under-specified
 * type (unknown, or a TEMPLATE without args, or a NAMED that the hint
 * refines), we substitute the hint when it matches structurally. */
const CBMType *rust_eval_expr_typed(RustLSPContext *ctx, TSNode node, const CBMType *expected) {
    const CBMType *synth = rust_eval_expr_type(ctx, node);
    if (!expected)
        return synth;
    if (!synth || cbm_type_is_unknown(synth)) {
        return expected;
    }
    /* Template with same head and missing args -> use expected. */
    if (synth->kind == CBM_TYPE_TEMPLATE && expected->kind == CBM_TYPE_TEMPLATE &&
        synth->data.template_type.template_name && expected->data.template_type.template_name &&
        strcmp(synth->data.template_type.template_name,
               expected->data.template_type.template_name) == 0 &&
        synth->data.template_type.arg_count == 0 && expected->data.template_type.arg_count > 0) {
        return expected;
    }
    /* NAMED matches expected NAMED — no refinement needed. */
    if (synth->kind == CBM_TYPE_NAMED && expected->kind == CBM_TYPE_TEMPLATE &&
        synth->data.named.qualified_name && expected->data.template_type.template_name &&
        strcmp(synth->data.named.qualified_name, expected->data.template_type.template_name) == 0) {
        return expected; /* refine NAMED → TEMPLATE with args */
    }
    return synth;
}

/* `recv.field`: a tuple's element or the named field. */
static const CBMType *rust_eval_field_step(RustLSPContext *ctx, const CBMType *recv, TSNode field) {
    CBM_LSP_WORK(1);
    if (strcmp(ts_node_type(field), "integer_literal") != 0) {
        return rust_eval_member_access(ctx, recv, rust_node_text(ctx, field), true);
    }
    while (recv && recv->kind == CBM_TYPE_REFERENCE) {
        recv = recv->data.reference.elem;
    }
    if (recv && recv->kind == CBM_TYPE_TUPLE) {
        const char *text = rust_node_text(ctx, field);
        int idx = text ? atoi(text) : -1;
        if (idx >= 0 && idx < recv->data.tuple.count) {
            return recv->data.tuple.elems[idx];
        }
    }
    return cbm_type_unknown();
}

/* Member access type: returns the CBMType for `recv.field_or_method`.
 * Methods return their FUNC signature; fields return the field type.
 * `prefer_field` is set for field syntax (`self.session`) so a same-named
 * getter method does not shadow the field; method calls leave it false. */
static const CBMType *rust_eval_member_access(RustLSPContext *ctx, const CBMType *recv,
                                              const char *member, bool prefer_field) {
    if (!recv || !member)
        return cbm_type_unknown();
    /* Auto-deref through references. Field syntax also derefs smart-pointer
     * guards/wrappers (`t.map` on a MutexGuard<Table>). */
    const CBMType *base = recv;
    while (base && (base->kind == CBM_TYPE_REFERENCE || base->kind == CBM_TYPE_POINTER)) {
        base = (base->kind == CBM_TYPE_REFERENCE) ? base->data.reference.elem
                                                  : base->data.pointer.elem;
    }
    if (prefer_field) {
        for (int depth = 0; base && depth < 8; depth++) {
            const CBMType *inner = rust_deref_step(ctx, base);
            if (!inner)
                break;
            base = inner;
            while (base && (base->kind == CBM_TYPE_REFERENCE || base->kind == CBM_TYPE_POINTER)) {
                base = (base->kind == CBM_TYPE_REFERENCE) ? base->data.reference.elem
                                                          : base->data.pointer.elem;
            }
        }
    }
    if (!base)
        return cbm_type_unknown();

    const char *type_qn = NULL;
    const CBMType **template_args = NULL;
    int template_count = 0;
    const char **template_params = NULL;

    if (base->kind == CBM_TYPE_NAMED) {
        type_qn = base->data.named.qualified_name;
    } else if (base->kind == CBM_TYPE_TEMPLATE) {
        type_qn = base->data.template_type.template_name;
        template_args = (const CBMType **)base->data.template_type.template_args;
        template_count = base->data.template_type.arg_count;
    } else if (base->kind == CBM_TYPE_BUILTIN) {
        /* Map a few primitives into stdlib QNs so registered methods on
         * `str`/`String`/integers are findable. */
        const char *nm = base->data.builtin.name;
        if (strcmp(nm, "str") == 0)
            type_qn = "core.str";
        else if (strcmp(nm, "String") == 0)
            type_qn = "alloc.string.String";
        else
            type_qn = nm;
    } else if (base->kind == CBM_TYPE_SLICE) {
        type_qn = "core.slice";
    } else {
        return cbm_type_unknown();
    }
    if (!type_qn)
        return cbm_type_unknown();

    /* Field access syntax `obj.name` names the declared field even when the
     * type also has a getter `fn name(&self)`. */
    if (prefer_field) {
        const CBMType *field = rust_lookup_field(ctx, type_qn, member, 0);
        if (field) {
            return field;
        }
    }

    /* Check inherent method first. */
    const CBMRegisteredFunc *method = rust_lookup_method(ctx, type_qn, member);
    if (method && method->signature) {
        const CBMType *sig = method->signature;
        if (template_args && method->type_param_names) {
            template_params = method->type_param_names;
            sig = rust_substitute_type(ctx->arena, sig, template_params, template_args);
        }
        /* Substitute any Self placeholder on the signature (also inside Result/Option). */
        return rust_substitute_self(ctx->arena, sig, type_qn);
    }

    /* Field on the type's RegisteredType. */
    const CBMType *ft = prefer_field ? NULL : rust_lookup_field(ctx, type_qn, member, 0);
    if (ft) {
        if (template_args && template_params) {
            return rust_substitute_type(ctx->arena, ft, template_params, template_args);
        }
        return ft;
    }
    return cbm_type_unknown();
}

/* ════════════════════════════════════════════════════════════════════
 * 7. Method dispatch + field lookup
 * ════════════════════════════════════════════════════════════════════ */

static const CBMType *rust_lookup_field(RustLSPContext *ctx, const char *type_qn,
                                        const char *field_name, int depth) {
    if (!type_qn || !field_name || depth > CBM_LSP_MAX_LOOKUP_DEPTH)
        return NULL;
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (!rt)
        return NULL;
    if (rt->alias_of)
        return rust_lookup_field(ctx, rt->alias_of, field_name, depth + 1);
    if (rt->field_names) {
        for (int i = 0; rt->field_names[i]; i++) {
            if (strcmp(rt->field_names[i], field_name) != 0) {
                continue;
            }
            CBMResolvedCall row = {.caller_qn = ctx->enclosing_func_qn,
                                   .strategy = "lsp_field_access",
                                   .confidence = 0.95f,
                                   .kind = CBM_RESOLVED_FIELD_REFERENCE};
            if (ctx->resolved_calls && row.caller_qn && !ts_node_is_null(ctx->field_site) &&
                rust_map_source_range(ctx, ts_node_start_byte(ctx->field_site),
                                      ts_node_end_byte(ctx->field_site), &row.site_start_byte,
                                      &row.site_end_byte)) {
                row.callee_qn =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", rt->qualified_name, field_name);
                cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, row);
            }
            if (rt->field_types && rt->field_types[i]) {
                return rt->field_types[i];
            }
        }
    }
    if (rt->embedded_types) {
        for (int i = 0; rt->embedded_types[i]; i++) {
            const CBMType *f = rust_lookup_field(ctx, rt->embedded_types[i], field_name, depth + 1);
            if (f)
                return f;
        }
    }
    return NULL;
}

/* Hardcoded Deref<Target=U> map for stdlib smart pointers + guards. The
 * format mirrors the de-facto rule: `<smart-pointer-QN-prefix>` →
 * `<inner-type position>` where inner is taken from the receiver's
 * template args. We don't store U literally; instead we let the call
 * site pass `template_args[idx]` as the new receiver type for retry. */
static bool rust_type_derefs_to_first_arg(const char *type_qn) {
    if (!type_qn)
        return false;
    static const char *derefable[] = {"alloc.boxed.Box",
                                      "std.boxed.Box",
                                      "alloc.rc.Rc",
                                      "std.rc.Rc",
                                      "alloc.sync.Arc",
                                      "std.sync.Arc",
                                      "std.sync.MutexGuard",
                                      "std.sync.RwLockReadGuard",
                                      "std.sync.RwLockWriteGuard",
                                      "core.pin.Pin",
                                      NULL};
    for (const char **p = derefable; *p; p++) {
        if (strcmp(*p, type_qn) == 0)
            return true;
    }
    return false;
}

/* RefCell<T> holds its first type argument without dereferencing to it:
 * `RefCell::new(x)` still types as RefCell<typeof x>, so `.borrow()` can hand
 * out the inner type through its return type. */
static bool rust_type_wraps_first_arg(const char *type_qn) {
    static const char *wrappers[] = {"core.cell.RefCell", "std.cell.RefCell", NULL};
    for (const char **p = wrappers; type_qn && *p; p++) {
        if (strcmp(*p, type_qn) == 0) {
            return true;
        }
    }
    return false;
}

/* Returns the inner type after one Deref step. For NAMED types we check
 * for a registered `embedded_types` entry whose tail is "Target=<U>" or,
 * for stdlib smart pointers, peel the first template arg. Returns NULL
 * if no Deref relationship is known. */
static const CBMType *rust_deref_step(RustLSPContext *ctx, const CBMType *t) {
    if (!t)
        return NULL;
    /* Smart pointers: Box<T>, Rc<T>, Arc<T>, etc. The grammar gives us a
     * TEMPLATE; the inner type is the first template arg. */
    if (t->kind == CBM_TYPE_TEMPLATE && t->data.template_type.template_name) {
        if (rust_type_derefs_to_first_arg(t->data.template_type.template_name)) {
            if (t->data.template_type.arg_count > 0) {
                return t->data.template_type.template_args[0];
            }
            return NULL;
        }
    }
    /* NAMED smart-pointer (rare — only when the user wrote `Rc` without
     * type arg) — no inner to peel. */
    if (t->kind == CBM_TYPE_NAMED && t->data.named.qualified_name) {
        if (rust_type_derefs_to_first_arg(t->data.named.qualified_name)) {
            return NULL;
        }
        /* Project type with a registered Deref impl. We approximate this
         * by checking `embedded_types` for an entry of the form
         * `<TraitQN>:DerefTarget:<U>` — set up by `impl Deref for X`
         * post-processing. (Currently not produced by extract_defs; the
         * call still works for stdlib types.) */
        const CBMRegisteredType *rt =
            cbm_registry_lookup_type(ctx->registry, t->data.named.qualified_name);
        if (rt && rt->embedded_types) {
            for (int i = 0; rt->embedded_types[i]; i++) {
                const char *e = rt->embedded_types[i];
                static const char prefix[] = "DerefTarget:";
                if (strncmp(e, prefix, sizeof(prefix) - 1) == 0) {
                    return cbm_type_named(ctx->arena, e + sizeof(prefix) - 1);
                }
            }
        }
    }
    return NULL;
}

static const CBMRegisteredFunc *rust_registry_lookup_inherent_method(const CBMTypeRegistry *reg,
                                                                     const char *receiver_qn,
                                                                     const char *method_name) {
    if (!reg || !receiver_qn || !method_name) {
        return NULL;
    }
    int best_index = -1;
    CBMMethodIter it;
    cbm_registry_methods(reg, receiver_qn, method_name, &it);
    for (int index; (index = cbm_method_iter_next(&it)) >= 0;) {
        const CBMRegisteredFunc *candidate = &reg->funcs[index];
        if ((candidate->flags & CBM_FUNC_FLAG_RUST_TRAIT_IMPL) == 0 &&
            (best_index < 0 || index < best_index)) {
            best_index = index;
        }
    }
    if (best_index >= 0) {
        return &reg->funcs[best_index];
    }
    return reg->fallback
               ? rust_registry_lookup_inherent_method(reg->fallback, receiver_qn, method_name)
               : NULL;
}

static const CBMRegisteredFunc *rust_registry_lookup_inherent_method_aliased(
    const CBMTypeRegistry *reg, const char *receiver_qn, const char *method_name) {
    const CBMRegisteredFunc *method =
        rust_registry_lookup_inherent_method(reg, receiver_qn, method_name);
    if (method) {
        return method;
    }
    const CBMRegisteredType *type = cbm_registry_lookup_type(reg, receiver_qn);
    for (int depth = 0; depth < 16 && type && type->alias_of; depth++) {
        method = rust_registry_lookup_inherent_method(reg, type->alias_of, method_name);
        if (method) {
            return method;
        }
        type = cbm_registry_lookup_type(reg, type->alias_of);
    }
    return NULL;
}

/* Find the trait-impl method for one concrete receiver. With trait_qn==NULL,
 * exactly one implemented trait may contribute this method; two distinct
 * traits are ambiguous and deliberately resolve to NULL. */
static const CBMRegisteredFunc *rust_registry_lookup_trait_impl_method(const CBMTypeRegistry *reg,
                                                                       const char *receiver_qn,
                                                                       const char *trait_qn,
                                                                       const char *method_name,
                                                                       bool *out_ambiguous) {
    if (out_ambiguous) {
        *out_ambiguous = false;
    }
    if (!reg || !receiver_qn || !method_name) {
        return NULL;
    }
    const CBMRegisteredFunc *best = NULL;
    const CBMTypeRegistry *best_reg = NULL;
    int best_index = -1;
    const char *matched_trait = NULL;
    /* Walk each link directly rather than cbm_registry_methods_chain: Rust
     * inherent and trait-impl methods intentionally share a source-level QN,
     * so QN-based shadowing would hide a distinct trait impl in fallback. */
    for (const CBMTypeRegistry *link = reg; link; link = link->fallback) {
        CBMMethodIter it;
        cbm_registry_methods(link, receiver_qn, method_name, &it);
        for (int index; (index = cbm_method_iter_next(&it)) >= 0;) {
            const CBMRegisteredFunc *candidate = &link->funcs[index];
            if ((candidate->flags & CBM_FUNC_FLAG_RUST_TRAIT_IMPL) == 0 ||
                !candidate->impl_trait_qn) {
                continue;
            }
            if (trait_qn && strcmp(candidate->impl_trait_qn, trait_qn) != 0) {
                continue;
            }
            if (!trait_qn && matched_trait &&
                strcmp(matched_trait, candidate->impl_trait_qn) != 0) {
                if (out_ambiguous) {
                    *out_ambiguous = true;
                }
                return NULL;
            }
            matched_trait = candidate->impl_trait_qn;
            if (!best || (link == best_reg && index < best_index)) {
                best = candidate;
                best_reg = link;
                best_index = index;
            }
        }
    }
    return best;
}

static const CBMRegisteredFunc *rust_lookup_method_depth(RustLSPContext *ctx, const char *type_qn,
                                                         const char *member_name, int depth) {
    if (!type_qn || !member_name)
        return NULL;
    if (depth > CBM_LSP_MAX_LOOKUP_DEPTH)
        return NULL;

    /* Direct inherent method lookup. */
    const CBMRegisteredFunc *f =
        rust_registry_lookup_inherent_method_aliased(ctx->registry, type_qn, member_name);
    if (f)
        return f;

    bool trait_ambiguous = false;
    f = rust_registry_lookup_trait_impl_method(ctx->registry, type_qn, NULL, member_name,
                                               &trait_ambiguous);
    if (f) {
        return f;
    }
    if (trait_ambiguous) {
        return NULL;
    }

    /* Follow alias / embedded chain. */
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (rt) {
        if (rt->alias_of) {
            f = rust_lookup_method_depth(ctx, rt->alias_of, member_name, depth + 1);
            if (f)
                return f;
        }
        if (rt->embedded_types) {
            for (int i = 0; rt->embedded_types[i]; i++) {
                /* Skip the synthetic DerefTarget marker — handled by the
                 * caller in the receiver-walk loop. */
                if (strncmp(rt->embedded_types[i], "DerefTarget:", 12) == 0)
                    continue;
                /* Skip bound markers used for type-param trait bound
                 * recording — those live under "Bound:<TraitQN>". */
                if (strncmp(rt->embedded_types[i], "Bound:", 6) == 0) {
                    /* Dispatch through the bound trait. */
                    f = rust_lookup_method_depth(ctx, rt->embedded_types[i] + 6, member_name,
                                                 depth + 1);
                    if (f)
                        return f;
                    continue;
                }
                f = rust_lookup_method_depth(ctx, rt->embedded_types[i], member_name, depth + 1);
                if (f)
                    return f;
            }
        }
    }
    return NULL;
}

const CBMRegisteredFunc *rust_lookup_method(RustLSPContext *ctx, const char *type_qn,
                                            const char *member_name) {
    return rust_lookup_method_depth(ctx, type_qn, member_name, 0);
}

static const CBMRegisteredFunc *rust_lookup_method_in_trait(RustLSPContext *ctx,
                                                            const char *trait_qn,
                                                            const char *method_name,
                                                            bool allow_abstract) {
    if (!ctx || !trait_qn || !method_name)
        return NULL;
    const CBMRegisteredFunc *best_default = NULL;
    const CBMTypeRegistry *best_default_reg = NULL;
    int best_default_idx = -1;
    const CBMRegisteredFunc *best_any = NULL;
    const CBMTypeRegistry *best_any_reg = NULL;
    int best_any_idx = -1;
    for (const CBMTypeRegistry *link = ctx->registry; link; link = link->fallback) {
        CBMMethodIter it;
        cbm_registry_methods(link, trait_qn, method_name, &it);
        for (int index; (index = cbm_method_iter_next(&it)) >= 0;) {
            const CBMRegisteredFunc *candidate = &link->funcs[index];
            if (candidate->flags & CBM_FUNC_FLAG_RUST_TRAIT_IMPL) {
                continue;
            }
            if (!best_any || (link == best_any_reg && index < best_any_idx)) {
                best_any = candidate;
                best_any_reg = link;
                best_any_idx = index;
            }
            if ((candidate->flags & CBM_FUNC_FLAG_RUST_ABSTRACT) == 0 &&
                (!best_default || (link == best_default_reg && index < best_default_idx))) {
                best_default = candidate;
                best_default_reg = link;
                best_default_idx = index;
            }
        }
        if (best_default) {
            return best_default;
        }
    }
    return allow_abstract ? best_any : NULL;
}

/* Resolve an ordinary method call with Rust precedence: inherent first,
 * concrete trait override second, then an unambiguous trait default. */
static const CBMRegisteredFunc *rust_resolve_trait_method(RustLSPContext *ctx,
                                                          const char *receiver_type_qn,
                                                          const char *method_name,
                                                          int *out_impl_count,
                                                          bool *out_trait_dispatch) {
    if (out_impl_count)
        *out_impl_count = 0;
    if (out_trait_dispatch)
        *out_trait_dispatch = false;
    if (!ctx || !receiver_type_qn || !method_name)
        return NULL;
    const CBMTypeRegistry *reg = ctx->registry;

    const CBMRegisteredType *receiver_type = cbm_registry_lookup_type(reg, receiver_type_qn);
    if (receiver_type && receiver_type->is_interface) {
        const CBMRegisteredFunc *trait_method =
            rust_lookup_method_in_trait(ctx, receiver_type_qn, method_name, true);
        if (trait_method && out_impl_count) {
            *out_impl_count = 2; /* dynamic/bound trait dispatch */
        }
        if (trait_method && out_trait_dispatch) {
            *out_trait_dispatch = true;
        }
        return trait_method;
    }

    /* Ordinary concrete dispatch always prefers an inherent method.  Trait
     * implementations may share the exact same receiver/name/QN, so the
     * generic registry first-match lookup is not precise enough here. */
    const CBMRegisteredFunc *inh =
        rust_registry_lookup_inherent_method_aliased(reg, receiver_type_qn, method_name);
    if (inh) {
        if (out_impl_count)
            *out_impl_count = 1;
        return inh;
    }

    /* Negative memo (sealed registry only): this whole cascade — embedded-
     * impl walk + trait-default tail — reads nothing but the registry and the
     * two query strings, so under read_only a miss is a pure fact. Macro-
     * expanded kernel rust asks the same failing (receiver, method) question
     * thousands of times per file; without the memo each repeat re-paid the
     * full walk (~63 s per trait-heavy file). Only the full miss (0 impls,
     * no trait default) is memoized, preserving out_impl_count fidelity for
     * the ambiguous (>=2 impls) case. */
    bool nm_active = reg && reg->read_only;
    uint64_t nm_key = 0;
    if (nm_active) {
        nm_key = cbm_negmemo_key(1, receiver_type_qn, method_name);
        if (cbm_negmemo_contains(&ctx->neg_memo, nm_key)) {
            return NULL;
        }
    }

    bool trait_ambiguous = false;
    const CBMRegisteredFunc *impl_method = rust_registry_lookup_trait_impl_method(
        reg, receiver_type_qn, NULL, method_name, &trait_ambiguous);
    if (trait_ambiguous) {
        if (out_impl_count) {
            *out_impl_count = 2;
        }
        return NULL;
    }
    if (impl_method) {
        if (out_impl_count) {
            *out_impl_count = 1;
        }
        if (out_trait_dispatch) {
            *out_trait_dispatch = true;
        }
        return impl_method;
    }

    /* No concrete override. Resolve a default through the receiver's exact
     * type-level impl relations. Two traits contributing the same default
     * method are ambiguous without a source-level qualification/import proof. */
    const CBMRegisteredFunc *default_method = NULL;
    const char *default_trait = NULL;
    if (receiver_type && receiver_type->embedded_types) {
        for (int i = 0; receiver_type->embedded_types[i]; i++) {
            const char *trait_qn = receiver_type->embedded_types[i];
            if (strncmp(trait_qn, "DerefTarget:", 12) == 0 || strncmp(trait_qn, "Bound:", 6) == 0) {
                continue;
            }
            const CBMRegisteredType *trait_type = cbm_registry_lookup_type(reg, trait_qn);
            if (!trait_type || !trait_type->is_interface) {
                continue;
            }
            const CBMRegisteredFunc *candidate =
                rust_lookup_method_in_trait(ctx, trait_qn, method_name, false);
            if (!candidate) {
                continue;
            }
            if (default_trait && strcmp(default_trait, trait_qn) != 0) {
                if (out_impl_count) {
                    *out_impl_count = 2;
                }
                return NULL;
            }
            default_trait = trait_qn;
            default_method = candidate;
        }
    }
    if (default_method) {
        if (out_impl_count) {
            *out_impl_count = 1;
        }
        if (out_trait_dispatch) {
            *out_trait_dispatch = true;
        }
        return default_method;
    }
    if (nm_active) {
        cbm_negmemo_insert(&ctx->neg_memo, ctx->arena, nm_key);
    }
    return NULL;
}

// Find the sole concrete implementer of trait `trait_qn` that declares
// `method_name`, returning that impl's method (NULL if none or 2+), setting
// *out_n to the count (capped at 2). Used for `Trait::method` UFCS so it
// resolves to the concrete impl rather than the trait's own abstract method.
// Type-level impl links are canonical full QNs. Concrete lookup additionally
// requires the function's exact impl-trait provenance, so an inherent method
// with the same receiver/name can never satisfy this trait-specific path.
static const CBMRegisteredFunc *rust_find_sole_trait_impl(RustLSPContext *ctx, const char *trait_qn,
                                                          const char *method_name, int *out_n) {
    if (out_n)
        *out_n = 0;
    if (!ctx || !trait_qn || !method_name)
        return NULL;
    const CBMTypeRegistry *reg = ctx->registry;
    /* Negative memo (sealed registry only) — registry-pure cascade; only the
     * zero-implementer miss is memoized (out_n fidelity for the 2+ case). */
    bool nm_active = reg && reg->read_only;
    uint64_t nm_key = 0;
    if (nm_active) {
        nm_key = cbm_negmemo_key(2, trait_qn, method_name);
        if (cbm_negmemo_contains(&ctx->neg_memo, nm_key)) {
            return NULL;
        }
    }
    const CBMRegisteredFunc *first = NULL;
    const char *first_qn = NULL;
    int n = 0;
    const char *tdot = strrchr(trait_qn, '.');
    const char *tbare = tdot ? tdot + 1 : trait_qn;
    CBMTypeEmbedIter eit;
    cbm_registry_types_by_embedded_bare_chain(reg, tbare, &eit);
    for (int ti; n < 2 && (ti = cbm_type_embed_iter_next(&eit)) >= 0;) {
        const CBMRegisteredType *t = &eit.reg->types[ti];
        if (!t->embedded_types || !t->qualified_name)
            continue;
        bool impls = false;
        for (int j = 0; t->embedded_types[j]; j++) {
            const char *e = t->embedded_types[j];
            if (strcmp(e, trait_qn) == 0) {
                impls = true;
                break;
            }
        }
        if (!impls)
            continue;
        const CBMRegisteredFunc *mf = rust_registry_lookup_trait_impl_method(
            reg, t->qualified_name, trait_qn, method_name, NULL);
        if (!first_qn) {
            first = mf;
            first_qn = t->qualified_name;
            n = 1;
        } else if (strcmp(first_qn, t->qualified_name) != 0) {
            n = 2;
        }
    }
    if (out_n)
        *out_n = n;
    if (nm_active && n == 0) {
        cbm_negmemo_insert(&ctx->neg_memo, ctx->arena, nm_key);
    }
    return n == 1 ? first : NULL;
}

/* ════════════════════════════════════════════════════════════════════
 * 8. Macro handling
 * ════════════════════════════════════════════════════════════════════ */

/* Walk a `macro_invocation`'s `token_tree` looking for nested call/method
 * call expressions. We do this so calls inside `vec![foo()]`,
 * `assert_eq!(a.bar(), 0)`, and `dbg!(get_value())` still get attributed
 * to the enclosing function. */
static void rust_walk_macro_tokens(RustLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "call_expression") == 0 || strcmp(kind, "macro_invocation") == 0 ||
        strcmp(kind, "field_expression") == 0) {
        rust_resolve_calls_in_node(ctx, node);
        return;
    }
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (!ts_node_is_null(c))
            rust_walk_macro_tokens(ctx, c);
    }
}

/* Map a Rust infix/index operator token to the std::ops trait method that
 * the compiler desugars it to. `a + b` calls `Add::add`, `a[i]` calls
 * `Index::index`, etc. Returns NULL for operators with no overloadable
 * trait method (comparison/logical operators route through PartialEq /
 * PartialOrd whose methods we don't model here — sound to skip). */
static const char *rust_binop_trait_method(const char *op_text) {
    if (!op_text)
        return NULL;
    if (strcmp(op_text, "+") == 0)
        return "add";
    if (strcmp(op_text, "-") == 0)
        return "sub";
    if (strcmp(op_text, "*") == 0)
        return "mul";
    if (strcmp(op_text, "/") == 0)
        return "div";
    if (strcmp(op_text, "%") == 0)
        return "rem";
    if (strcmp(op_text, "&") == 0)
        return "bitand";
    if (strcmp(op_text, "|") == 0)
        return "bitor";
    if (strcmp(op_text, "^") == 0)
        return "bitxor";
    if (strcmp(op_text, "<<") == 0)
        return "shl";
    if (strcmp(op_text, ">>") == 0)
        return "shr";
    return NULL;
}

/* If `recv` is a user-defined NAMED type that defines operator method
 * `method` (via inherent impl or `impl <trait> for T`), emit a CALLS edge to
 * it. Models Rust operator-overload desugaring (`a + b` → T::add, `a[i]` →
 * T::index). Sound-only: we emit nothing when the operand type is unknown,
 * primitive, or the type has no such method registered — so we never guess on
 * built-in arithmetic. */
static void rust_emit_operator_call(RustLSPContext *ctx, const CBMType *recv, const char *method,
                                    TSNode site) {
    if (!recv || !method)
        return;
    const CBMType *base = recv;
    while (base && (base->kind == CBM_TYPE_REFERENCE || base->kind == CBM_TYPE_POINTER)) {
        base = (base->kind == CBM_TYPE_REFERENCE) ? base->data.reference.elem
                                                  : base->data.pointer.elem;
    }
    /* Only user-defined named types — built-in arithmetic must not emit. */
    if (!base || base->kind != CBM_TYPE_NAMED)
        return;
    const char *type_qn = base->data.named.qualified_name;
    if (!type_qn || is_rust_primitive(type_qn))
        return;
    int impl_count = 0;
    const CBMRegisteredFunc *m = rust_resolve_trait_method(ctx, type_qn, method, &impl_count, NULL);
    if (m && m->qualified_name) {
        uint32_t saved_start = ctx->emit_site_start_byte;
        uint32_t saved_end = ctx->emit_site_end_byte;
        uint32_t mapped_start = 0;
        uint32_t mapped_end = 0;
        bool mapped = !ts_node_is_null(site) &&
                      rust_map_source_range(ctx, ts_node_start_byte(site), ts_node_end_byte(site),
                                            &mapped_start, &mapped_end);
        ctx->emit_site_start_byte = mapped ? mapped_start : 0;
        ctx->emit_site_end_byte = mapped ? mapped_end : 0;
        rust_emit_resolved_call(ctx, m->qualified_name, "lsp_operator_trait",
                                CBM_RUST_CONF_OPERATOR);
        /* `a + b` is a binary_expression, never a syntactic call node, so the
         * extractor produced no CBMCall to pair with the resolved_call above.
         * Inject one so the pipeline emits the CALLS edge. Inside a built-in
         * expression macro rust_emit_resolved_call already injects through
         * inject_syn_calls; outside it, inject explicitly. Generated
         * macro_rules! source has no faithful mapped site and stays semantic
         * only. */
        if (mapped && ctx->inject_syn_calls == 0)
            rust_inject_syn_call(ctx, m->qualified_name);
        ctx->emit_site_start_byte = saved_start;
        ctx->emit_site_end_byte = saved_end;
    }
}

/* ── User-defined macro_rules! support ────────────────────────────
 *
 * Strategy: collect every `macro_rules!` definition in the file
 * during the pre-walk, store each rule's transcriber text, and on
 * `macro_invocation` re-parse the transcriber as a synthetic Rust
 * function body so any calls inside the body are attributed to the
 * enclosing function of the invocation site.
 *
 * Recursion guard caps expansion depth at 8 (matches the rustc
 * default for macro recursion safety). */

typedef struct RustMacroRule {
    const char *macro_name;
    const char *pattern_text; /* left-hand side (without outer brackets) */
    int pattern_len;
    const char *transcriber_text;
    int transcriber_len;
    uint32_t definition_start_byte;
    uint32_t definition_end_byte;
    uint32_t scope_start_byte;
    uint32_t scope_end_byte;
} RustMacroRule;

/* Strip a single outer pair of matching brackets from a token-tree
 * text representation. Returns the inner span via out_text/out_len.
 * If no brackets, returns the original. */
static void rust_macro_strip_outer(const char *tt, int len, const char **out_text, int *out_len) {
    if (len >= 2 && ((tt[0] == '{' && tt[len - 1] == '}') || (tt[0] == '(' && tt[len - 1] == ')') ||
                     (tt[0] == '[' && tt[len - 1] == ']'))) {
        *out_text = tt + 1;
        *out_len = len - 2;
    } else {
        *out_text = tt;
        *out_len = len;
    }
}

static void rust_record_macro_rule(RustLSPContext *ctx, const char *macro_name, TSNode pattern,
                                   TSNode transcriber, TSNode definition, TSNode scope) {
    if (!ctx || !macro_name || ts_node_is_null(transcriber))
        return;
    if (ctx->macro_rules_count % 16 == 0) {
        int new_cap = ctx->macro_rules_count + 16;
        struct RustMacroRule **narr = (struct RustMacroRule **)cbm_arena_alloc(
            ctx->arena, new_cap * sizeof(struct RustMacroRule *));
        if (!narr)
            return;
        if (ctx->macro_rules_arr && ctx->macro_rules_count > 0) {
            memcpy(narr, ctx->macro_rules_arr,
                   ctx->macro_rules_count * sizeof(struct RustMacroRule *));
        }
        ctx->macro_rules_arr = narr;
    }
    RustMacroRule *r = (RustMacroRule *)cbm_arena_alloc(ctx->arena, sizeof(*r));
    if (!r)
        return;
    memset(r, 0, sizeof(*r));
    r->macro_name = cbm_arena_strdup(ctx->arena, macro_name);
    r->definition_start_byte = ts_node_start_byte(definition);
    r->definition_end_byte = ts_node_end_byte(definition);
    r->scope_start_byte = ts_node_start_byte(scope);
    r->scope_end_byte = ts_node_end_byte(scope);

    /* Cache pattern text for matching at invocation time. */
    if (!ts_node_is_null(pattern)) {
        char *pt = cbm_node_text(ctx->arena, pattern, ctx->source);
        if (pt) {
            const char *inner;
            int inner_len;
            rust_macro_strip_outer(pt, (int)strlen(pt), &inner, &inner_len);
            r->pattern_text = cbm_arena_strndup(ctx->arena, inner, (size_t)inner_len);
            r->pattern_len = inner_len;
        }
    }

    char *tt = cbm_node_text(ctx->arena, transcriber, ctx->source);
    if (tt) {
        int len = (int)strlen(tt);
        const char *inner;
        int inner_len;
        rust_macro_strip_outer(tt, len, &inner, &inner_len);
        r->transcriber_text = cbm_arena_strndup(ctx->arena, inner, (size_t)inner_len);
        r->transcriber_len = inner_len;
    }
    ctx->macro_rules_arr[ctx->macro_rules_count++] = r;
}

static void rust_collect_macro_rules(RustLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root))
        return;
    uint32_t nc = ts_node_child_count(root);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(root, i);
        if (ts_node_is_null(c))
            continue;
        const char *k = ts_node_type(c);
        if (strcmp(k, "macro_definition") == 0) {
            TSNode name_node = ts_node_child_by_field_name(c, "name", 4);
            if (ts_node_is_null(name_node))
                continue;
            char *macro_name = rust_node_text(ctx, name_node);
            if (!macro_name)
                continue;
            uint32_t mnc = ts_node_child_count(c);
            for (uint32_t j = 0; j < mnc; j++) {
                TSNode rule = ts_node_child(c, j);
                if (ts_node_is_null(rule) || !ts_node_is_named(rule))
                    continue;
                if (strcmp(ts_node_type(rule), "macro_rule") != 0)
                    continue;
                TSNode left = ts_node_child_by_field_name(rule, "left", 4);
                TSNode right = ts_node_child_by_field_name(rule, "right", 5);
                if (!ts_node_is_null(right)) {
                    rust_record_macro_rule(ctx, macro_name, left, right, c, root);
                }
            }
        } else if (strcmp(k, "mod_item") == 0) {
            TSNode body = ts_node_child_by_field_name(c, "body", 4);
            if (!ts_node_is_null(body))
                rust_collect_macro_rules(ctx, body);
        }
    }
}

/* macro_rules! uses textual scope: a definition is visible only after its
 * declaration, inside the containing module. A nested module may shadow an
 * outer definition; within one scope the latest preceding definition wins.
 * Every rule belonging to the selected definition shares the same source
 * coordinates, so expansion can still try its patterns in declaration order. */
static RustMacroRule *rust_visible_macro_definition(RustLSPContext *ctx, const char *macro_name,
                                                    TSNode invocation) {
    if (!ctx || !macro_name || !ctx->macro_rules_arr)
        return NULL;

    uint32_t position = 0;
    bool have_position = false;
    if (ctx->macro_origin_valid) {
        position = ctx->macro_origin_byte;
        have_position = true;
    } else if (ctx->source == ctx->root_source && !ts_node_is_null(invocation)) {
        position = ts_node_start_byte(invocation);
        have_position = true;
    }
    if (!have_position)
        return NULL;

    RustMacroRule *best = NULL;
    uint32_t best_scope_width = UINT32_MAX;
    for (int i = 0; i < ctx->macro_rules_count; i++) {
        RustMacroRule *rule = ctx->macro_rules_arr[i];
        if (!rule || !rule->macro_name || strcmp(rule->macro_name, macro_name) != 0 ||
            position < rule->definition_end_byte || position < rule->scope_start_byte ||
            position > rule->scope_end_byte) {
            continue;
        }
        uint32_t scope_width = rule->scope_end_byte - rule->scope_start_byte;
        if (!best || scope_width < best_scope_width ||
            (scope_width == best_scope_width &&
             rule->definition_start_byte > best->definition_start_byte)) {
            best = rule;
            best_scope_width = scope_width;
        }
    }
    return best;
}

static bool rust_has_visible_macro_definition(RustLSPContext *ctx, const char *macro_name,
                                              TSNode invocation) {
    return rust_visible_macro_definition(ctx, macro_name, invocation) != NULL;
}

/* ── Metavar matching + substitution ─────────────────────────────
 *
 * Real `macro_rules!` semantics in a clean-room subset. We implement
 * the common shapes:
 *   $name:expr / $name:ty / $name:ident / $name:tt / $name:path /
 *   $name:pat / $name:literal / $name:block / $name:stmt
 *
 * And one form of repetition: `$(...)<sep><kind>` where kind is `*`,
 * `+`, or `?`. Repetitions inside repetitions are NOT supported.
 *
 * Substitution writes the bound values back into the transcriber and
 * re-parses the result so any calls inside are visible to the
 * resolver. */

#define RUST_MACRO_MAX_BINDINGS 32
#define RUST_MACRO_MAX_REPS 32

typedef struct {
    char name[32];     /* metavar name (without `$`) */
    const char *value; /* substring of the invocation args */
    int value_len;
} MacroBinding;

typedef struct {
    MacroBinding kv[RUST_MACRO_MAX_BINDINGS];
    int count;
    /* Repetition bindings: each metavar that appears inside `$(...)*`
     * collects an array of values (one per iteration). */
    struct {
        char name[32];
        const char **values; /* arena-allocated array of strings */
        int *lengths;
        int count;
    } reps[RUST_MACRO_MAX_REPS];
    int rep_count;
} MacroEnv;

/* Skip leading ASCII whitespace and Rust line comments. */
static int macro_skip_ws(const char *s, int len, int from) {
    while (from < len) {
        char c = s[from];
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
            from++;
            continue;
        }
        if (c == '/' && from + 1 < len && s[from + 1] == '/') {
            from += 2;
            while (from < len && s[from] != '\n')
                from++;
            continue;
        }
        break;
    }
    return from;
}

/* Consume an identifier (ASCII rust ident). Returns end position or
 * `from` if no identifier. */
static int macro_consume_ident(const char *s, int len, int from) {
    int p = from;
    if (p >= len)
        return from;
    char c = s[p];
    if (!(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')))
        return from;
    p++;
    while (p < len) {
        c = s[p];
        if (c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9')) {
            p++;
        } else
            break;
    }
    return p;
}

/* Consume a balanced bracket group starting at `from` (which must
 * point at `(`, `[`, or `{`). Returns end position (just after the
 * close bracket) or `from` if not a bracket. */
static int macro_consume_balanced(const char *s, int len, int from) {
    if (from >= len)
        return from;
    char open = s[from];
    char close = 0;
    if (open == '(')
        close = ')';
    else if (open == '[')
        close = ']';
    else if (open == '{')
        close = '}';
    else
        return from;
    int depth = 1;
    int p = from + 1;
    while (p < len && depth > 0) {
        char c = s[p];
        if (c == '"') {
            /* Skip string literal. */
            p++;
            while (p < len && s[p] != '"') {
                if (s[p] == '\\' && p + 1 < len)
                    p += 2;
                else
                    p++;
            }
            if (p < len)
                p++;
            continue;
        }
        if (c == '\'') {
            /* Could be lifetime or char literal — accept char. */
            int q = p + 1;
            if (q < len && s[q] == '\\') {
                q++;
                if (q < len)
                    q++;
            } else if (q < len)
                q++;
            if (q < len && s[q] == '\'') {
                p = q + 1;
                continue;
            }
            /* otherwise treat as lifetime — skip until non-ident. */
            p = macro_consume_ident(s, len, p + 1);
            continue;
        }
        if (c == '(' || c == '[' || c == '{')
            depth++;
        else if (c == ')' || c == ']' || c == '}')
            depth--;
        p++;
    }
    return p;
}

/* Consume a fragment from the input matching the given fragment kind.
 * Returns end position or `from` if the consumption failed. */
static int macro_consume_fragment(const char *s, int len, int from, const char *frag) {
    from = macro_skip_ws(s, len, from);
    if (from >= len)
        return from;
    if (!frag)
        frag = "tt";

    if (strcmp(frag, "ident") == 0) {
        return macro_consume_ident(s, len, from);
    }
    if (strcmp(frag, "literal") == 0) {
        /* Numeric, string, char, bool literal. */
        char c = s[from];
        if (c == '"')
            return macro_consume_balanced(s, len, from);
        if (c == '\'') {
            int q = from + 1;
            if (q < len && s[q] == '\\') {
                q++;
                if (q < len)
                    q++;
            } else if (q < len)
                q++;
            if (q < len && s[q] == '\'')
                return q + 1;
            return from;
        }
        if (c == '-' || (c >= '0' && c <= '9')) {
            int p = from;
            if (c == '-')
                p++;
            while (p < len && ((s[p] >= '0' && s[p] <= '9') || s[p] == '_' || s[p] == '.' ||
                               s[p] == 'x' || s[p] == 'X' || s[p] == 'b' || s[p] == 'o' ||
                               (s[p] >= 'a' && s[p] <= 'f') || (s[p] >= 'A' && s[p] <= 'F')))
                p++;
            /* Allow type suffix. */
            int after = macro_consume_ident(s, len, p);
            return after;
        }
        return macro_consume_ident(s, len, from);
    }
    if (strcmp(frag, "tt") == 0) {
        char c = s[from];
        if (c == '(' || c == '[' || c == '{') {
            return macro_consume_balanced(s, len, from);
        }
        /* Single token: identifier, literal, or single-char punct. */
        if (c == '"' || c == '\'') {
            return macro_consume_fragment(s, len, from, "literal");
        }
        if (c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '-') {
            int p = macro_consume_ident(s, len, from);
            if (p > from)
                return p;
            return macro_consume_fragment(s, len, from, "literal");
        }
        return from + 1;
    }
    /* expr / ty / path / pat / stmt / block — balance brackets, stop
     * at top-level `,` or end of input. */
    if (strcmp(frag, "block") == 0) {
        if (s[from] == '{')
            return macro_consume_balanced(s, len, from);
        return from;
    }
    /* For expr/ty/path/pat/stmt: greedy balanced span. */
    int depth = 0;
    int p = from;
    while (p < len) {
        char c = s[p];
        if (c == '"' || c == '\'') {
            int q = macro_consume_fragment(s, len, p, "literal");
            if (q == p) {
                p++;
                continue;
            }
            p = q;
            continue;
        }
        if (c == '(' || c == '[' || c == '{') {
            int q = macro_consume_balanced(s, len, p);
            if (q == p)
                break;
            p = q;
            continue;
        }
        if (c == ')' || c == ']' || c == '}')
            break;
        if (depth == 0 && c == ',')
            break;
        if (strcmp(frag, "stmt") == 0 && c == ';')
            break;
        p++;
    }
    return p;
}

/* Bind a metavar in the env. Returns false if the table is full or the
 * name doesn't fit. */
static bool macro_env_bind(MacroEnv *env, const char *name, int name_len, const char *val,
                           int val_len) {
    if (env->count >= RUST_MACRO_MAX_BINDINGS)
        return false;
    if (name_len <= 0 || name_len >= 32)
        return false;
    MacroBinding *b = &env->kv[env->count++];
    memcpy(b->name, name, name_len);
    b->name[name_len] = '\0';
    b->value = val;
    b->value_len = val_len;
    return true;
}

static const MacroBinding *macro_env_lookup(const MacroEnv *env, const char *name) {
    for (int i = 0; i < env->count; i++) {
        if (strcmp(env->kv[i].name, name) == 0)
            return &env->kv[i];
    }
    return NULL;
}

/* Match a pattern against an input. Pattern fragments like `$x:expr`
 * bind into `env`. Returns true if the pattern matches the whole input
 * (or up to the end of pattern, with trailing whitespace in input). */
static bool macro_pattern_match(const char *pat, int pat_len, const char *in, int in_len,
                                MacroEnv *env) {
    int pp = 0; /* pattern pos */
    int ip = 0; /* input pos */

    while (pp < pat_len) {
        pp = macro_skip_ws(pat, pat_len, pp);
        ip = macro_skip_ws(in, in_len, ip);
        if (pp >= pat_len)
            break;

        char pc = pat[pp];

        /* Metavar: $name:frag or $name */
        if (pc == '$') {
            pp++;
            /* Repetition group `$( ... )<sep><kind>` — for now we
             * treat any rep group as a wildcard accepting the rest of
             * the input (best-effort). We bind no names inside reps. */
            pp = macro_skip_ws(pat, pat_len, pp);
            if (pp < pat_len && pat[pp] == '(') {
                int after = macro_consume_balanced(pat, pat_len, pp);
                pp = after;
                /* Skip optional separator + kind (one char each). */
                if (pp < pat_len && pat[pp] != ' ' && pat[pp] != '$' && pat[pp] != '\n') {
                    pp++;
                }
                if (pp < pat_len && (pat[pp] == '*' || pat[pp] == '+' || pat[pp] == '?')) {
                    pp++;
                }
                /* Consume the rest of the input greedy until we hit
                 * the next literal pattern char. */
                int next_lit = pp;
                while (next_lit < pat_len && (pat[next_lit] == ' ' || pat[next_lit] == '\t' ||
                                              pat[next_lit] == '\n' || pat[next_lit] == '\r')) {
                    next_lit++;
                }
                if (next_lit >= pat_len) {
                    ip = in_len;
                } else {
                    char target = pat[next_lit];
                    while (ip < in_len && in[ip] != target)
                        ip++;
                }
                continue;
            }
            /* Metavar name. */
            int name_start = pp;
            pp = macro_consume_ident(pat, pat_len, pp);
            int name_end = pp;
            if (name_end == name_start)
                return false;
            /* The fragment specifier is copied into this frame, not a static
             * buffer: parallel extraction runs this matcher on several workers
             * at once, and a shared buffer let one worker's specifier replace
             * another's before macro_consume_fragment read it. */
            char frag_buf[16];
            const char *frag = "tt";
            if (pp < pat_len && pat[pp] == ':') {
                pp++;
                int frag_start = pp;
                pp = macro_consume_ident(pat, pat_len, pp);
                int fl = pp - frag_start;
                if (fl > 0 && fl < (int)sizeof(frag_buf)) {
                    memcpy(frag_buf, pat + frag_start, fl);
                    frag_buf[fl] = '\0';
                    frag = frag_buf;
                }
            }
            /* Consume the fragment from input. */
            int val_start = ip;
            int val_end = macro_consume_fragment(in, in_len, ip, frag);
            if (val_end <= val_start) {
                /* For "expr"/"ty" the matcher may need to accept empty
                 * input (e.g. trailing `$($x:expr),*` form). */
                return false;
            }
            ip = val_end;
            if (!macro_env_bind(env, pat + name_start, name_end - name_start, in + val_start,
                                val_end - val_start)) {
                return false;
            }
            continue;
        }

        /* Literal: must match input verbatim. */
        if (ip >= in_len)
            return false;
        char ic = in[ip];
        if (pc != ic)
            return false;
        pp++;
        ip++;
    }
    /* Allow trailing whitespace in input. */
    ip = macro_skip_ws(in, in_len, ip);
    return ip == in_len;
}

/* Substitute env bindings into the transcriber text. Allocates a
 * fresh string in the arena. */
static char *macro_substitute(CBMArena *arena, const char *xs, int xs_len, const MacroEnv *env) {
    /* Estimate output size: each metavar expansion could be up to
     * ~256 bytes; bound the total at xs_len * 4 + 4KB. */
    int cap = xs_len * 4 + 4096;
    char *out = (char *)cbm_arena_alloc(arena, cap + 1);
    if (!out)
        return NULL;
    int op = 0;
    int xp = 0;
    while (xp < xs_len) {
        char c = xs[xp];
        if (c == '$' && xp + 1 < xs_len) {
            /* Skip rep groups: `$(...)<sep><kind>` — naive expansion:
             * emit the body once, no separator handling. */
            if (xs[xp + 1] == '(') {
                int body_start = xp + 2;
                int after = macro_consume_balanced(xs, xs_len, xp + 1);
                int body_end = after - 1;
                /* Emit the body recursively substituted. */
                char *inner = macro_substitute(arena, xs + body_start, body_end - body_start, env);
                if (inner) {
                    int il = (int)strlen(inner);
                    if (op + il < cap) {
                        memcpy(out + op, inner, il);
                        op += il;
                    }
                }
                xp = after;
                /* Skip optional separator + kind. */
                if (xp < xs_len && xs[xp] != ' ' && xs[xp] != '\n')
                    xp++;
                if (xp < xs_len && (xs[xp] == '*' || xs[xp] == '+' || xs[xp] == '?')) {
                    xp++;
                }
                continue;
            }
            /* $name reference. */
            int name_start = xp + 1;
            int name_end = macro_consume_ident(xs, xs_len, name_start);
            if (name_end > name_start) {
                char name_buf[32];
                int nl = name_end - name_start;
                if (nl < 32) {
                    memcpy(name_buf, xs + name_start, nl);
                    name_buf[nl] = '\0';
                    const MacroBinding *b = macro_env_lookup(env, name_buf);
                    if (b && b->value && op + b->value_len < cap) {
                        memcpy(out + op, b->value, b->value_len);
                        op += b->value_len;
                        xp = name_end;
                        continue;
                    }
                }
            }
        }
        if (op < cap)
            out[op++] = c;
        xp++;
    }
    out[op] = '\0';
    return out;
}

/* Re-parse a user macro's transcriber body as a synthetic Rust
 * function and walk it for calls. */
extern const TSLanguage *tree_sitter_rust(void);
static void rust_expand_user_macro(RustLSPContext *ctx, const char *mname, TSNode invocation) {
    if (!ctx || !mname || !ctx->macro_rules_arr)
        return;
    if (ctx->macro_expand_depth >= 8)
        return;

    RustMacroRule *visible = rust_visible_macro_definition(ctx, mname, invocation);
    if (!visible)
        return;

    /* Try each rule from the lexically selected definition until one matches;
     * first matching rule wins. */
    RustMacroRule *hit = NULL;
    MacroEnv env;
    memset(&env, 0, sizeof(env));

    /* Extract the invocation argument text. */
    const char *inv_args = NULL;
    int inv_args_len = 0;
    if (!ts_node_is_null(invocation)) {
        TSNode args_tt = ts_node_child_by_field_name(invocation, "arguments", 9);
        if (!ts_node_is_null(args_tt)) {
            char *at = cbm_node_text(ctx->arena, args_tt, ctx->source);
            if (at) {
                rust_macro_strip_outer(at, (int)strlen(at), &inv_args, &inv_args_len);
            }
        }
    }

    for (int i = 0; i < ctx->macro_rules_count; i++) {
        RustMacroRule *r = ctx->macro_rules_arr[i];
        if (strcmp(r->macro_name, mname) != 0 ||
            r->definition_start_byte != visible->definition_start_byte ||
            r->scope_start_byte != visible->scope_start_byte ||
            r->scope_end_byte != visible->scope_end_byte) {
            continue;
        }
        memset(&env, 0, sizeof(env));
        if (r->pattern_text && inv_args &&
            macro_pattern_match(r->pattern_text, r->pattern_len, inv_args, inv_args_len, &env)) {
            hit = r;
            break;
        }
        /* Fall back to first-rule match without arg substitution if
         * the pattern doesn't match — still expand to walk the body. */
        if (!hit)
            hit = r;
    }
    if (!hit || !hit->transcriber_text || hit->transcriber_len <= 0)
        return;

    /* Substitute the bound metavars into the transcriber body. */
    char *substituted =
        macro_substitute(ctx->arena, hit->transcriber_text, hit->transcriber_len, &env);
    if (!substituted)
        return;

    /* Expansion memo (see RustLSPContext.macro_memo): reset per top-level
     * invocation, dedup identical (macro, substituted body) within the
     * recursion chain — kills the exponential breadth of self-recursive
     * macro_rules without losing any distinctly-attributed source site. */
    if (ctx->macro_expand_depth == 0 && ctx->macro_memo.slots) {
        memset(ctx->macro_memo.slots, 0, sizeof(uint64_t) * (size_t)ctx->macro_memo.cap);
        ctx->macro_memo.count = 0;
    }
    uint64_t mm_key = cbm_negmemo_key(3, mname, substituted);
    if (cbm_negmemo_contains(&ctx->macro_memo, mm_key)) {
        return;
    }
    cbm_negmemo_insert(&ctx->macro_memo, ctx->arena, mm_key);

    /* Wrap and parse. */
    char *wrapped = cbm_arena_sprintf(ctx->arena, "fn __cbm_macro_expand() { %s; }\n", substituted);
    if (!wrapped)
        return;

    TSParser *parser = ts_parser_new();
    if (!parser)
        return;
    ts_parser_set_language(parser, tree_sitter_rust());
    TSTree *tree = ts_parser_parse_string(parser, NULL, wrapped, (uint32_t)strlen(wrapped));
    if (tree) {
        ctx->macro_expand_depth++;
        TSNode root = ts_tree_root_node(tree);
        uint32_t rnc = ts_node_child_count(root);
        for (uint32_t i = 0; i < rnc; i++) {
            TSNode top = ts_node_child(root, i);
            if (ts_node_is_null(top))
                continue;
            if (strcmp(ts_node_type(top), "function_item") != 0)
                continue;
            TSNode body = ts_node_child_by_field_name(top, "body", 4);
            if (ts_node_is_null(body))
                continue;
            /* Swap source so node_text inside reads from `wrapped`. A
             * transcriber is generated source: even when this expansion was
             * reached through a mapped built-in-macro argument, its offsets
             * do not have an affine relationship to the invocation tokens. */
            const char *saved_source = ctx->source;
            int saved_len = ctx->source_len;
            bool saved_map_active = ctx->site_map_active;
            uint32_t saved_map_synthetic_start = ctx->site_map_synthetic_start_byte;
            uint32_t saved_map_synthetic_end = ctx->site_map_synthetic_end_byte;
            uint32_t saved_map_original_start = ctx->site_map_original_start_byte;
            uint32_t saved_emit_start = ctx->emit_site_start_byte;
            uint32_t saved_emit_end = ctx->emit_site_end_byte;
            ctx->source = wrapped;
            ctx->source_len = (int)strlen(wrapped);
            ctx->site_map_active = false;
            ctx->emit_site_start_byte = 0;
            ctx->emit_site_end_byte = 0;
            const CBMRustNodeTypes saved_types = ctx->node_types;
            ctx->node_types = (CBMRustNodeTypes){0};
            rust_resolve_calls_in_node(ctx, body);
            ctx->node_types = saved_types;
            ctx->source = saved_source;
            ctx->source_len = saved_len;
            ctx->site_map_active = saved_map_active;
            ctx->site_map_synthetic_start_byte = saved_map_synthetic_start;
            ctx->site_map_synthetic_end_byte = saved_map_synthetic_end;
            ctx->site_map_original_start_byte = saved_map_original_start;
            ctx->emit_site_start_byte = saved_emit_start;
            ctx->emit_site_end_byte = saved_emit_end;
        }
        ctx->macro_expand_depth--;
        ts_tree_delete(tree);
    }
    ts_parser_delete(parser);
}

/* Re-parse the argument list of a built-in expression-macro (format!,
 * println!, assert!, …) as ordinary Rust expressions and walk them for
 * calls. The tree-sitter-rust grammar tokenises macro arguments rather than
 * parsing them as expression AST, so a method call like `format!("{}",
 * d.label())` never appears as a call_expression/field_expression node and
 * rust_walk_macro_tokens cannot recover it. Because these macros DO evaluate
 * their arguments as normal expressions, re-parsing the argument text and
 * resolving calls in it is sound — it recovers exactly the calls the program
 * makes. We wrap the args in a block so each comma-separated argument parses
 * as its own statement; the current scope (params/locals) is preserved so
 * typed receivers still resolve. */
static void rust_resolve_macro_arg_exprs(RustLSPContext *ctx, TSNode invocation, bool array) {
    if (!ctx || ts_node_is_null(invocation))
        return;
    if (ctx->macro_expand_depth >= 8)
        return;

    /* The grammar exposes the argument list as a `token_tree` child rather
     * than via an `arguments` field, so locate it by node type. */
    TSNode args_tt = {0};
    uint32_t inc = ts_node_child_count(invocation);
    for (uint32_t i = 0; i < inc; i++) {
        TSNode c = ts_node_child(invocation, i);
        if (!ts_node_is_null(c) && strcmp(ts_node_type(c), "token_tree") == 0) {
            args_tt = c;
            break;
        }
    }
    if (ts_node_is_null(args_tt))
        return;
    char *at = cbm_node_text(ctx->arena, args_tt, ctx->source);
    if (!at)
        return;
    const char *inner;
    int inner_len;
    rust_macro_strip_outer(at, (int)strlen(at), &inner, &inner_len);
    if (inner_len <= 0)
        return;
    char *arg_text = cbm_arena_strndup(ctx->arena, inner, (size_t)inner_len);
    if (!arg_text)
        return;

    /* Same expansion memo as rust_expand_user_macro (site tag 4), but ONLY
     * inside a recursion chain (depth > 0): there the identical argument text
     * is re-parsed on every re-expansion of a self-recursive macro and has no
     * distinct source site. Top-level invocations (depth 0) always parse —
     * identical args in different enclosing functions attribute differently
     * and must all be walked. */
    if (ctx->macro_expand_depth > 0) {
        uint64_t am_key = cbm_negmemo_key(4, arg_text, NULL);
        if (cbm_negmemo_contains(&ctx->macro_memo, am_key)) {
            return;
        }
        cbm_negmemo_insert(&ctx->macro_memo, ctx->arena, am_key);
    }

    /* Wrap the comma-separated arguments in a tuple expression so the whole
     * thing parses as one valid expression (a trailing format-spec arg like
     * `width = w` would otherwise break statement parsing). Calls inside any
     * element are still walked. */
    /* `vec![a, b]` and `vec![x; n]` are array forms: wrapped as an array, both parse. */
    static const char macro_arg_prefix[] = "fn __cbm_macro_args() { let _ = (";
    static const char macro_array_prefix[] = "fn __cbm_macro_args() { let _ = [";
    char *wrapped = array
                        ? cbm_arena_sprintf(ctx->arena, "%s%s]; }\n", macro_array_prefix, arg_text)
                        : cbm_arena_sprintf(ctx->arena, "%s%s); }\n", macro_arg_prefix, arg_text);
    if (!wrapped)
        return;

    TSParser *parser = ts_parser_new();
    if (!parser)
        return;
    ts_parser_set_language(parser, tree_sitter_rust());
    TSTree *tree = ts_parser_parse_string(parser, NULL, wrapped, (uint32_t)strlen(wrapped));
    if (tree) {
        TSNode root = ts_tree_root_node(tree);
        /* Bail out if the synthetic source failed to parse cleanly — a
         * format-string-only arg, named args, or other non-expression token
         * soup must not produce bogus edges. */
        if (!ts_node_has_error(root)) {
            ctx->macro_expand_depth++;
            uint32_t rnc = ts_node_child_count(root);
            for (uint32_t i = 0; i < rnc; i++) {
                TSNode top = ts_node_child(root, i);
                if (ts_node_is_null(top))
                    continue;
                if (strcmp(ts_node_type(top), "function_item") != 0)
                    continue;
                TSNode body = ts_node_child_by_field_name(top, "body", 4);
                if (ts_node_is_null(body))
                    continue;
                const char *saved_source = ctx->source;
                int saved_len = ctx->source_len;
                bool saved_map_active = ctx->site_map_active;
                uint32_t saved_map_synthetic_start = ctx->site_map_synthetic_start_byte;
                uint32_t saved_map_synthetic_end = ctx->site_map_synthetic_end_byte;
                uint32_t saved_map_original_start = ctx->site_map_original_start_byte;

                /* `arg_text` is a byte-for-byte copy of the token tree's inner
                 * text. Translate that inner range through any enclosing
                 * built-in-macro map before switching to the synthetic wrapper.
                 * If the current source is macro_rules!-generated, no faithful
                 * original occurrence exists and the new map stays disabled. */
                uint32_t inner_start = ts_node_start_byte(args_tt) + (uint32_t)(inner - at);
                uint32_t inner_end = inner_start + (uint32_t)inner_len;
                uint32_t original_start = 0;
                uint32_t original_end = 0;
                bool mapped = rust_map_source_range(ctx, inner_start, inner_end, &original_start,
                                                    &original_end);
                ctx->source = wrapped;
                ctx->source_len = (int)strlen(wrapped);
                ctx->site_map_active = mapped;
                if (mapped) {
                    ctx->site_map_synthetic_start_byte = (uint32_t)strlen(macro_arg_prefix);
                    ctx->site_map_synthetic_end_byte =
                        ctx->site_map_synthetic_start_byte + (uint32_t)inner_len;
                    ctx->site_map_original_start_byte = original_start;
                }
                /* The syntactic extractor never produced call nodes for these
                 * macro-hidden expressions, so resolved_calls emitted here have
                 * no CBMCall to pair with. Inject matching synthetic calls. */
                ctx->inject_syn_calls++;
                const CBMRustNodeTypes saved_types = ctx->node_types;
                ctx->node_types = (CBMRustNodeTypes){0};
                rust_resolve_calls_in_node(ctx, body);
                ctx->node_types = saved_types;
                ctx->inject_syn_calls--;
                ctx->source = saved_source;
                ctx->source_len = saved_len;
                ctx->site_map_active = saved_map_active;
                ctx->site_map_synthetic_start_byte = saved_map_synthetic_start;
                ctx->site_map_synthetic_end_byte = saved_map_synthetic_end;
                ctx->site_map_original_start_byte = saved_map_original_start;
            }
            ctx->macro_expand_depth--;
        }
        ts_tree_delete(tree);
    }
    ts_parser_delete(parser);
}

/* ════════════════════════════════════════════════════════════════════
 * 9. Statement / pattern binding
 * ════════════════════════════════════════════════════════════════════ */

/* The type of the field that a struct literal or pattern of the type `type_qn`
 * names at `site`, with the owner published (rust_lookup_field). A type of
 * another file of the project is asked for in the cross-file resolve. */
static const CBMType *rust_named_field(RustLSPContext *ctx, const char *type_qn, const char *name,
                                       TSNode site) {
    const size_t root = ctx->module_qn ? strcspn(ctx->module_qn, ".") : 0;
    if (!type_qn || (!cbm_registry_lookup_type(ctx->registry, type_qn) &&
                     strncmp(type_qn, ctx->module_qn ? ctx->module_qn : "", root) == 0)) {
        ctx->open_member_names = true;
    }
    if (!type_qn) {
        return cbm_type_unknown();
    }
    if (ctx->evaluating == 0) {
        ctx->field_site = site;
    }
    const CBMType *type = rust_lookup_field(ctx, type_qn, name, 0);
    ctx->field_site = RUST_NO_NODE;
    return type ? type : cbm_type_unknown();
}

/* Recursively bind every identifier inside a pattern node to the given
 * fallback type. Handles tuple_pattern, struct_pattern, tuple_struct_pattern,
 * ref_pattern, mut_pattern, captured_pattern, identifier. */
static void rust_bind_pattern(RustLSPContext *ctx, TSNode pattern, const CBMType *type) {
    if (ts_node_is_null(pattern))
        return;
    const char *kind = ts_node_type(pattern);

    if (strcmp(kind, "match_pattern") == 0) {
        /* A match arm wraps its pattern and its guard. The guard is no
         * pattern (`n if quiet` binds n alone), and it is the only named node
         * of `_ if quiet`. */
        TSNode first = ts_node_named_child(pattern, 0);
        if (!ts_node_is_null(first) &&
            !ts_node_eq(first, ts_node_child_by_field_name(pattern, "condition", 9)))
            rust_bind_pattern(ctx, first, type);
        return;
    }
    if (strcmp(kind, "identifier") == 0) {
        char *name = rust_node_text(ctx, pattern);
        if (name && strcmp(name, "_") != 0) {
            cbm_scope_bind(ctx->current_scope, name, type);
        }
        return;
    }
    if (strcmp(kind, "captured_pattern") == 0) {
        /* name @ subpattern */
        TSNode name_node = ts_node_child_by_field_name(pattern, "name", 4);
        if (!ts_node_is_null(name_node)) {
            char *name = rust_node_text(ctx, name_node);
            if (name && strcmp(name, "_") != 0) {
                cbm_scope_bind(ctx->current_scope, name, type);
            }
        }
        TSNode sub = ts_node_child_by_field_name(pattern, "pattern", 7);
        if (!ts_node_is_null(sub))
            rust_bind_pattern(ctx, sub, type);
        return;
    }
    if (strcmp(kind, "ref_pattern") == 0 || strcmp(kind, "mut_pattern") == 0 ||
        strcmp(kind, "reference_pattern") == 0) {
        uint32_t child_count = ts_node_named_child_count(pattern);
        if (child_count > 0) {
            /* A named mutable_specifier can precede the nested pattern. */
            rust_bind_pattern(ctx, ts_node_named_child(pattern, child_count - 1), type);
        }
        return;
    }
    if (strcmp(kind, "tuple_pattern") == 0) {
        const CBMType *base = type;
        while (base && base->kind == CBM_TYPE_REFERENCE)
            base = base->data.reference.elem;
        uint32_t nc = ts_node_named_child_count(pattern);
        for (uint32_t i = 0; i < nc; i++) {
            const CBMType *elem_t = cbm_type_unknown();
            if (base && base->kind == CBM_TYPE_TUPLE && (int)i < base->data.tuple.count) {
                elem_t = base->data.tuple.elems[i];
            }
            rust_bind_pattern(ctx, ts_node_named_child(pattern, i), elem_t);
        }
        return;
    }
    if (strcmp(kind, "tuple_struct_pattern") == 0) {
        /* Some(x), Ok(x), Err(e) — peel one Option/Result/template. */
        const CBMType *base = type;
        while (base && base->kind == CBM_TYPE_REFERENCE)
            base = base->data.reference.elem;
        const CBMType *inner = cbm_type_unknown();
        if (base && base->kind == CBM_TYPE_TEMPLATE && base->data.template_type.arg_count > 0) {
            inner = base->data.template_type.template_args[0];
        }
        uint32_t nc = ts_node_named_child_count(pattern);
        /* First named child is the path; subsequent are sub-patterns. */
        for (uint32_t i = 1; i < nc; i++) {
            rust_bind_pattern(ctx, ts_node_named_child(pattern, i), inner);
        }
        return;
    }
    if (strcmp(kind, "struct_pattern") == 0) {
        /* For each field_pattern, bind the local name to the field's type. */
        TSNode body = ts_node_child_by_field_name(pattern, "body", 4);
        TSNode iter = ts_node_is_null(body) ? pattern : body;
        const CBMType *base = type;
        while (base && base->kind == CBM_TYPE_REFERENCE)
            base = base->data.reference.elem;
        const char *type_qn = NULL;
        if (base && base->kind == CBM_TYPE_NAMED)
            type_qn = base->data.named.qualified_name;
        else if (base && base->kind == CBM_TYPE_TEMPLATE)
            type_qn = base->data.template_type.template_name;

        uint32_t nc = ts_node_named_child_count(iter);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode fp = ts_node_named_child(iter, i);
            const char *fk = ts_node_type(fp);
            if (strcmp(fk, "field_pattern") == 0) {
                TSNode name_node = ts_node_child_by_field_name(fp, "name", 4);
                TSNode pat_node = ts_node_child_by_field_name(fp, "pattern", 7);
                char *fname = rust_node_text(ctx, name_node);
                if (!fname)
                    continue;
                const CBMType *ft = rust_named_field(ctx, type_qn, fname, name_node);
                if (!ts_node_is_null(pat_node)) {
                    rust_bind_pattern(ctx, pat_node, ft);
                } else {
                    cbm_scope_bind(ctx->current_scope, fname, ft);
                }
            } else if (strcmp(fk, "shorthand_field_identifier") == 0 ||
                       strcmp(fk, "identifier") == 0) {
                char *fname = rust_node_text(ctx, fp);
                if (fname && strcmp(fname, "_") != 0) {
                    cbm_scope_bind(ctx->current_scope, fname,
                                   rust_named_field(ctx, type_qn, fname, fp));
                }
            }
        }
        return;
    }
    if (strcmp(kind, "or_pattern") == 0) {
        /* For an OR pattern we attempt to bind names from the first branch. */
        if (ts_node_named_child_count(pattern) > 0) {
            rust_bind_pattern(ctx, ts_node_named_child(pattern, 0), type);
        }
        return;
    }
    /* Other patterns we ignore for binding purposes. */
}

static const char *rust_resolve_callable_value(RustLSPContext *ctx, TSNode value,
                                               const char **source_name, CBMRustUseAnswer *uses);

void rust_process_statement(RustLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    /* let_declaration: let pat: T = expr;
     *
     * Bidirectional inference: if the user wrote `let v: Vec<String> = …;`
     * we pass `Vec<String>` as the expected hint when synthesising the
     * RHS. That lets ambiguous calls like `Vec::new()` keep their full
     * template arguments through the chain. */
    if (strcmp(kind, "let_declaration") == 0) {
        TSNode pat = ts_node_child_by_field_name(node, "pattern", 7);
        TSNode tn = ts_node_child_by_field_name(node, "type", 4);
        TSNode val = ts_node_child_by_field_name(node, "value", 5);

        const CBMType *annotated = NULL;
        if (!ts_node_is_null(tn)) {
            annotated = rust_parse_type_node(ctx, tn);
        }
        const CBMType *let_type = annotated;
        if ((!let_type || cbm_type_is_unknown(let_type)) && !ts_node_is_null(val)) {
            /* Synthesis: evaluate the RHS with the (possibly NULL)
             * annotated type as a hint. */
            let_type = rust_eval_expr_typed(ctx, val, annotated);
        }
        if (!let_type)
            let_type = cbm_type_unknown();
        /* The new binding starts after the whole statement, so what the value
         * names (`let f = f;`) is looked up before the pattern binds. */
        char *binding_name = NULL;
        const char *callable_qn = NULL;
        if (!ts_node_is_null(pat) && strcmp(ts_node_type(pat), "identifier") == 0 &&
            !ts_node_is_null(val)) {
            binding_name = rust_node_text(ctx, pat);
            const char *value_kind = ts_node_type(val);
            if (strcmp(value_kind, "identifier") == 0) {
                char *value_name = rust_node_text(ctx, val);
                const CBMVarBinding *local = rust_local_binding(ctx, value_name);
                if (local) {
                    callable_qn = local->callable_qn;
                } else if (value_name) {
                    const char *resolved = rust_resolve_func_path(ctx, value_name);
                    const CBMRegisteredFunc *function =
                        resolved ? cbm_registry_lookup_func(ctx->registry, resolved) : NULL;
                    if (!function && resolved && ctx->module_qn) {
                        function = cbm_registry_lookup_func(
                            ctx->registry,
                            cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, resolved));
                    }
                    callable_qn = function                       ? function->qualified_name
                                  : rust_is_refused_qn(resolved) ? resolved
                                                                 : NULL;
                }
            } else if (strcmp(value_kind, "scoped_identifier") == 0) {
                char *value_path = rust_node_text(ctx, val);
                const char *resolved = value_path ? rust_resolve_func_path(ctx, value_path) : NULL;
                const CBMRegisteredFunc *function =
                    resolved ? cbm_registry_lookup_func(ctx->registry, resolved) : NULL;
                callable_qn = function                       ? function->qualified_name
                              : rust_is_refused_qn(resolved) ? resolved
                                                             : NULL;
            }
        }
        if (!ts_node_is_null(pat))
            rust_bind_pattern(ctx, pat, let_type);
        if (binding_name && callable_qn) {
            cbm_scope_bind_callable(ctx->current_scope, binding_name, let_type, callable_qn);
        }
        return;
    }

    if (strcmp(kind, "assignment_expression") == 0 ||
        strcmp(kind, "compound_assignment_expr") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(left) && strcmp(ts_node_type(left), "identifier") == 0) {
            char *name = rust_node_text(ctx, left);
            if (name && cbm_scope_contains(ctx->current_scope, name)) {
                const char *target = NULL;
                if (strcmp(kind, "assignment_expression") == 0 &&
                    ctx->callable_control_flow_depth == 0 && !ts_node_is_null(right)) {
                    target = rust_resolve_callable_value(ctx, right, NULL, NULL);
                }
                cbm_scope_update_callable(ctx->current_scope, name, target);
            }
        }
        return;
    }

    /* const_item / static_item: const NAME: T = …; */
    if (strcmp(kind, "const_item") == 0 || strcmp(kind, "static_item") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode tn = ts_node_child_by_field_name(node, "type", 4);
        const CBMType *type =
            ts_node_is_null(tn) ? cbm_type_unknown() : rust_parse_type_node(ctx, tn);
        if (!ts_node_is_null(name_node)) {
            char *name = rust_node_text(ctx, name_node);
            if (name)
                cbm_scope_bind(ctx->current_scope, name, type);
        }
        return;
    }
}

/* ════════════════════════════════════════════════════════════════════
 * 10. Function & file walk
 * ════════════════════════════════════════════════════════════════════ */

/* Inject a synthetic CBMCall into result->calls so the downstream pipeline
 * (cbm_pipeline_find_lsp_resolution) can pair it with the resolved_call and
 * emit a CALLS edge. `callee_qn`'s last dot segment is used as the textual
 * callee_name, matching how the resolver's short-name comparison works. Only
 * used for calls the syntactic extractor cannot see (operator desugaring,
 * macro-hidden method calls). */
static bool rust_map_source_range(const RustLSPContext *ctx, uint32_t start, uint32_t end,
                                  uint32_t *mapped_start, uint32_t *mapped_end) {
    if (!ctx || !mapped_start || !mapped_end || end <= start)
        return false;
    if (ctx->site_map_active) {
        if (start < ctx->site_map_synthetic_start_byte || end > ctx->site_map_synthetic_end_byte) {
            return false;
        }
        *mapped_start =
            ctx->site_map_original_start_byte + (start - ctx->site_map_synthetic_start_byte);
        *mapped_end =
            ctx->site_map_original_start_byte + (end - ctx->site_map_synthetic_start_byte);
        return *mapped_end > *mapped_start;
    }
    /* Only the immutable root buffer has identity coordinates. A
     * macro_rules! transcriber is reparsed from substituted generated text and
     * cannot be mapped by a single offset. */
    if (ctx->source != ctx->root_source)
        return false;
    *mapped_start = start;
    *mapped_end = end;
    return true;
}

static void rust_inject_syn_call(RustLSPContext *ctx, const char *callee_qn) {
    if (!ctx || !ctx->syn_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;
    const char *dot = strrchr(callee_qn, '.');
    const char *short_name = dot ? dot + 1 : callee_qn;
    if (!short_name || !short_name[0])
        return;
    CBMArena *call_arena = ctx->syn_calls_arena ? ctx->syn_calls_arena : ctx->arena;
    CBMCall call = {0};
    call.callee_name = cbm_arena_strdup(call_arena, short_name);
    call.enclosing_func_qn = cbm_arena_strdup(call_arena, ctx->enclosing_func_qn);
    if (ctx->emit_site_end_byte > ctx->emit_site_start_byte) {
        call.site_start_byte = ctx->emit_site_start_byte;
        call.site_end_byte = ctx->emit_site_end_byte;
        call.requires_lsp_resolution = true;
    }
    cbm_calls_push(ctx->syn_calls, call_arena, call);
}

/* The generic call extractor intentionally filters Rust built-in macro names
 * that live in its keyword table (`println`, `panic`, ...). Once the LSP has
 * proven a canonical macro target, restore exactly one source-occurrence
 * carrier and require that semantic result: a same-named local function must
 * never win through the legacy fallback. Non-keyword macros already have a
 * parser carrier, so leave them alone to avoid duplicate cross-pass carriers. */
static void rust_ensure_known_macro_carrier(RustLSPContext *ctx, const char *macro_name,
                                            const char *callee_qn) {
    if (!ctx || !ctx->syn_calls || !macro_name || !callee_qn ||
        !cbm_is_keyword(macro_name, CBM_LANG_RUST) ||
        ctx->emit_site_end_byte <= ctx->emit_site_start_byte) {
        return;
    }

    const char *dot = strrchr(callee_qn, '.');
    const char *short_name = dot ? dot + 1 : callee_qn;
    for (int i = 0; i < ctx->syn_calls->count; i++) {
        CBMCall *call = &ctx->syn_calls->items[i];
        if (!call->callee_name || !call->enclosing_func_qn ||
            strcmp(call->enclosing_func_qn, ctx->enclosing_func_qn) != 0 ||
            (strcmp(call->callee_name, macro_name) != 0 &&
             strcmp(call->callee_name, short_name) != 0) ||
            call->site_start_byte != ctx->emit_site_start_byte ||
            call->site_end_byte != ctx->emit_site_end_byte) {
            continue;
        }
        call->requires_lsp_resolution = true;
        return;
    }
    rust_inject_syn_call(ctx, callee_qn);
}

static void rust_emit_resolved_call_reason(RustLSPContext *ctx, const char *callee_qn,
                                           const char *strategy, float confidence,
                                           const char *reason) {
    if (!ctx || !ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;
    CBMResolvedCall rc = {
        .caller_qn = ctx->enclosing_func_qn,
        .callee_qn = callee_qn,
        .strategy = strategy,
        .confidence = confidence,
        .reason = reason,
        .kind = CBM_RESOLVED_INVOCATION,
        .site_start_byte = ctx->emit_site_start_byte,
        .site_end_byte = ctx->emit_site_end_byte,
    };
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
    if (ctx->inject_syn_calls > 0 && ctx->emit_site_end_byte > ctx->emit_site_start_byte) {
        rust_inject_syn_call(ctx, callee_qn);
    }
}

static void rust_emit_resolved_call(RustLSPContext *ctx, const char *callee_qn,
                                    const char *strategy, float confidence) {
    rust_emit_resolved_call_reason(ctx, callee_qn, strategy, confidence, NULL);
}

static bool rust_qn_has_suffix(const char *qualified_name, const char *suffix) {
    if (!qualified_name || !suffix) {
        return false;
    }
    size_t qn_len = strlen(qualified_name);
    size_t suffix_len = strlen(suffix);
    return qn_len >= suffix_len && strcmp(qualified_name + qn_len - suffix_len, suffix) == 0 &&
           (qn_len == suffix_len || qualified_name[qn_len - suffix_len - 1U] == '.');
}

/* True when the segment that qualifies a call path's tail names a TYPE:
 * `Store::new`, `Self::helper`, `T::default`, `<T as Tr>::f` (turbofish is
 * already stripped, so a `>` before the last `::` closes a qualified path).
 * Such a call is an associated function, never a free function, so the
 * free-function short-name fallbacks must not bind it: with a project-wide
 * unique free `new`/`write`, `Store::new()` landed on that function and the
 * LSP row pre-empted the registry's correct `Store.new`. Module segments are
 * snake_case, so an ASCII-uppercase initial is a type. `tail` must point just
 * past the path's last `::`, or equal `path` when there is none. */
static bool rust_path_qualifier_is_type(const char *path, const char *tail) {
    if (!path || !tail || tail - path < 3) {
        return false;
    }
    const char *seg_end = tail - 2; /* the last "::" */
    if (seg_end[-1] == '>') {
        return true;
    }
    const char *seg = path;
    for (const char *p = path; p + 1 < seg_end; p++) {
        if (p[0] == ':' && p[1] == ':') {
            seg = p + 2;
        }
    }
    return seg < seg_end && seg[0] >= 'A' && seg[0] <= 'Z';
}

/* Resolve only an exact identifier/scoped-path value. No branch, closure, or
 * other composite expression enters this helper. A suffix fallback is admitted
 * only for a qualified import path and only when it identifies one free func.
 * A path the project's `use` items close, or a local that holds one, is
 * rust_is_refused_qn: no function, and none by name either.
 * *uses (optional): what the project's `use` items made of the path. */
static const char *rust_resolve_callable_value(RustLSPContext *ctx, TSNode value,
                                               const char **source_name, CBMRustUseAnswer *uses) {
    const char *kind = ts_node_type(value);
    if (strcmp(kind, "identifier") != 0 && strcmp(kind, "scoped_identifier") != 0) {
        return NULL;
    }
    char *path = rust_node_text(ctx, value);
    if (!path || !path[0]) {
        return NULL;
    }
    if (source_name) {
        *source_name = path;
    }
    const CBMVarBinding *local =
        strcmp(kind, "identifier") == 0 ? rust_local_binding(ctx, path) : NULL;
    if (local) {
        return local->callable_qn;
    }
    const char *reexported = NULL;
    CBMRustUseAnswer answer = rust_ask_uses(ctx, path, &reexported);
    if (uses) {
        *uses = answer;
    }
    if (answer != CBM_RUST_USE_NONE) {
        return answer == CBM_RUST_USE_REFUSED ? rust_refused_qn(ctx, path) : reexported;
    }
    const char *resolved = rust_resolve_path_expr(ctx, path);
    if (!resolved) {
        return NULL;
    }
    const CBMRegisteredFunc *function = cbm_registry_lookup_func(ctx->registry, resolved);
    if (!function && ctx->module_qn) {
        function = cbm_registry_lookup_func(
            ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, resolved));
    }
    if (function && !function->receiver_type) {
        return function->qualified_name;
    }
    if (!strchr(resolved, '.')) {
        return NULL;
    }
    const char *tail = strrchr(resolved, '.');
    tail = tail ? tail + 1 : resolved;
    const CBMRegisteredFunc *unique = NULL;
    int matches = 0;
    CBMFreeFuncIter iter;
    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, tail, &iter);
    for (int index; matches < 2 && (index = cbm_free_func_iter_next(&iter)) >= 0;) {
        const CBMRegisteredFunc *candidate = &iter.reg->funcs[index];
        if (!candidate->receiver_type && candidate->qualified_name &&
            rust_qn_has_suffix(candidate->qualified_name, resolved)) {
            unique = candidate;
            matches++;
        }
    }
    return matches == 1 && unique ? unique->qualified_name : NULL;
}

static void rust_resolve_callable_argument_references(RustLSPContext *ctx, TSNode arguments) {
    if (ts_node_is_null(arguments)) {
        return;
    }
    uint32_t count = ts_node_named_child_count(arguments);
    for (uint32_t i = 0; i < count; i++) {
        TSNode value = ts_node_named_child(arguments, i);
        const char *source_name = NULL;
        const char *strategy = "lsp_callable_value_reference";
        CBMRustUseAnswer uses = CBM_RUST_USE_NONE;
        const char *target = rust_resolve_callable_value(ctx, value, &source_name, &uses);
        const char *own = NULL;
        if (uses == CBM_RUST_USE_FUNCTION) {
            /* a block's `use` binds a local name; only an alias row may answer
             * for one (cbm_pipeline_usage_allows_semantic_reference) */
            strategy = rust_block_declares(ctx, source_name, true, &own) ? "lsp_callable_alias"
                                                                         : "lsp_reexport";
        } else if (rust_is_refused_qn(target)) {
            strategy = "lsp_use_refused";
            target = rust_refused_qn(ctx, source_name);
        }
        if (!target) {
            continue;
        }
        uint32_t start = 0;
        uint32_t end = 0;
        if (!rust_map_source_range(ctx, ts_node_start_byte(value), ts_node_end_byte(value), &start,
                                   &end)) {
            continue;
        }
        CBMResolvedCall reference = {
            .caller_qn = ctx->enclosing_func_qn,
            .callee_qn = target,
            .strategy = strategy,
            .confidence = CBM_RUST_CONF_DIRECT,
            .reason = source_name,
            .kind = CBM_RESOLVED_CALL_REFERENCE,
            .site_start_byte = start,
            .site_end_byte = end,
        };
        cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, reference);
    }
}

static void rust_emit_unresolved_call(RustLSPContext *ctx, const char *expr_text,
                                      const char *reason) {
    if (!ctx || !ctx->resolved_calls || !ctx->enclosing_func_qn)
        return;
    CBMResolvedCall rc = {
        .caller_qn = ctx->enclosing_func_qn,
        .callee_qn = expr_text ? expr_text : "?",
        .strategy = "lsp_unresolved",
        .confidence = 0.0f,
        .reason = reason,
        .kind = CBM_RESOLVED_INVOCATION,
        .site_start_byte = ctx->emit_site_start_byte,
        .site_end_byte = ctx->emit_site_end_byte,
    };
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

/* UFCS passes the receiver as one leading argument; a QN's segments are
 * joined by one `.`; an arity is unknown without a registered signature. */
enum { RUST_UFCS_RECEIVER_ARGS = 1, RUST_QN_SEPARATOR_LEN = 1, RUST_PARAMS_UNKNOWN = -1 };

/* Declared parameters of a registered Rust function (self excluded), or
 * RUST_PARAMS_UNKNOWN when no signature was registered. */
static int rust_signature_param_count(const CBMType *signature) {
    if (!signature || signature->kind != CBM_TYPE_FUNC) {
        return RUST_PARAMS_UNKNOWN;
    }
    if (!signature->data.func.param_types) {
        return 0;
    }
    int count = 0;
    while (signature->data.func.param_types[count]) {
        count++;
    }
    return count;
}

/* The first real argument of a UFCS call (comments and attributes skipped)
 * and the number of real arguments. */
static int rust_ufcs_args(TSNode args_node, TSNode *receiver) {
    int arg_count = 0;
    uint32_t child_count = ts_node_named_child_count(args_node);
    for (uint32_t i = 0; i < child_count; i++) {
        TSNode arg = ts_node_named_child(args_node, i);
        const char *kind = ts_node_type(arg);
        if (strstr(kind, "comment") || strcmp(kind, "attribute_item") == 0) {
            continue;
        }
        if (arg_count == 0) {
            *receiver = arg;
        }
        arg_count++;
    }
    return arg_count;
}

/* The QN of the type an expression evaluates to, references and pointers
 * peeled (`&mut File` -> File). NULL when it is not a named type. */
static const char *rust_receiver_type_qn(RustLSPContext *ctx, TSNode receiver) {
    const CBMType *type = rust_eval_expr_type(ctx, receiver);
    while (type && (type->kind == CBM_TYPE_REFERENCE || type->kind == CBM_TYPE_POINTER)) {
        type =
            type->kind == CBM_TYPE_REFERENCE ? type->data.reference.elem : type->data.pointer.elem;
    }
    if (type && type->kind == CBM_TYPE_NAMED) {
        return type->data.named.qualified_name;
    }
    if (type && type->kind == CBM_TYPE_TEMPLATE) {
        return type->data.template_type.template_name;
    }
    return NULL;
}

/* Does a receiver type's method come from an impl of the trait the UFCS path
 * names, with a self method's arity? The trait identity is the impl's
 * canonical trait QN when it has one, else its written trait leaf. */
static bool rust_external_trait_impl_matches(const CBMRegisteredFunc *candidate,
                                             const char *trait_qn, const char *trait_leaf,
                                             int arg_count) {
    if (!candidate->qualified_name ||
        ((unsigned)candidate->flags & (unsigned)CBM_FUNC_FLAG_RUST_TRAIT_IMPL) == 0U) {
        return false;
    }
    bool same_trait =
        candidate->impl_trait_qn
            ? strcmp(candidate->impl_trait_qn, trait_qn) == 0
            : candidate->impl_trait_leaf && strcmp(candidate->impl_trait_leaf, trait_leaf) == 0;
    return same_trait &&
           rust_signature_param_count(candidate->signature) == arg_count - RUST_UFCS_RECEIVER_ARGS;
}

/* #3404: `std::os::unix::io::AsRawFd::as_raw_fd(self)` names a trait the
 * registry does not hold (std or a dependency), so the trait lookups find
 * nothing. UFCS passes the receiver as the first argument: when its type is a
 * project type, that type's own impl of the method is the target (tokio's
 * `impl AsRawFd for File`). Such an impl carries no trait QN (its trait is
 * unregistered), so three facts stand in for the trait's identity: the method
 * comes from a trait impl, never an inherent one; the trait's last segment as
 * the impl wrote it equals the path's (`AsRawFd`), so a module or type head
 * (`toml::ser::to_string(&cfg)`, `ext::Value::f(x)`) or another trait never
 * reaches it, and an aliased `use .. as X` impl misses; and its arity is a self
 * method's (declared parameters, self excluded, are the arguments minus the
 * receiver). An associated function takes its first argument as a parameter,
 * so `FromIterator::from_iter(bag)` never binds to `Bag::from_iter`. One
 * distinct target or none. */
static const CBMRegisteredFunc *rust_external_trait_ufcs_target(RustLSPContext *ctx,
                                                                const char *trait_qn,
                                                                const char *method_name,
                                                                TSNode args_node) {
    if (!ctx || !ctx->registry || !trait_qn || !method_name || ts_node_is_null(args_node)) {
        return NULL;
    }
    TSNode receiver = args_node;
    int arg_count = rust_ufcs_args(args_node, &receiver);
    const char *type_qn = arg_count > 0 ? rust_receiver_type_qn(ctx, receiver) : NULL;
    if (!type_qn) {
        return NULL;
    }
    const char *last_dot = strrchr(trait_qn, '.');
    const char *trait_leaf = last_dot ? last_dot + RUST_QN_SEPARATOR_LEN : trait_qn;
    const CBMRegisteredFunc *found = NULL;
    for (const CBMTypeRegistry *link = ctx->registry; link; link = link->fallback) {
        CBMMethodIter it;
        cbm_registry_methods(link, type_qn, method_name, &it);
        for (int index; (index = cbm_method_iter_next(&it)) >= 0;) {
            const CBMRegisteredFunc *candidate = &link->funcs[index];
            if (!rust_external_trait_impl_matches(candidate, trait_qn, trait_leaf, arg_count)) {
                continue;
            }
            if (found && strcmp(found->qualified_name, candidate->qualified_name) != 0) {
                return NULL;
            }
            found = candidate;
        }
    }
    return found;
}

/* #3404: emit the external-trait UFCS edge for `Trait::method(recv, ..)` when
 * the head is no registered type and is rooted in std or a dependency.
 * Returns true when it emitted. */
static bool rust_try_external_trait_ufcs(RustLSPContext *ctx, const CBMRegisteredType *head_t,
                                         const char *head, const char *short_name,
                                         TSNode args_node) {
    if (head_t || !cbm_cargo_qn_root_is_external_in((const CBMCargoManifest *)ctx->cargo_manifest,
                                                    head, ctx->module_qn)) {
        return false;
    }
    const CBMRegisteredFunc *impl_m =
        rust_external_trait_ufcs_target(ctx, head, short_name, args_node);
    if (!impl_m) {
        return false;
    }
    rust_emit_resolved_call(ctx, impl_m->qualified_name, "lsp_trait_ufcs",
                            CBM_RUST_CONF_TRAIT_SOLE);
    return true;
}

/* Entry hook implementation: classify a call_expression and emit the best
 * edge we can. The wrapper below establishes the exact original occurrence
 * for every return path through this function. */
static void rust_resolve_call_expression_inner(RustLSPContext *ctx, TSNode node) {
    TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
    TSNode args_node = ts_node_child_by_field_name(node, "arguments", 9);
    if (ts_node_is_null(func_node))
        return;
    rust_resolve_callable_argument_references(ctx, args_node);
    const char *fk = ts_node_type(func_node);

    /* Method call via field_expression. The grammar can also expose
     * `s.cast::<T>(x)` as a `generic_function` callee whose inner
     * `function` is a field_expression — peel that wrapper here. */
    if (strcmp(fk, "generic_function") == 0) {
        TSNode inner = ts_node_child_by_field_name(func_node, "function", 8);
        if (!ts_node_is_null(inner)) {
            func_node = inner;
            fk = ts_node_type(func_node);
        }
    }
    if (strcmp(fk, "field_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(func_node, "value", 5);
        TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
        if (ts_node_is_null(value) || ts_node_is_null(field))
            return;
        char *mname = rust_node_text(ctx, field);
        if (!mname)
            return;
        /* Strip turbofish from the method name in case the grammar
         * embedded it as part of the field token. */
        rust_strip_turbofish(mname);

        const CBMType *recv = rust_eval_expr_type(ctx, value);
        const CBMType *base = recv;
        while (base && (base->kind == CBM_TYPE_REFERENCE || base->kind == CBM_TYPE_POINTER)) {
            base = (base->kind == CBM_TYPE_REFERENCE) ? base->data.reference.elem
                                                      : base->data.pointer.elem;
        }

        const char *type_qn = NULL;
        if (base && base->kind == CBM_TYPE_NAMED)
            type_qn = base->data.named.qualified_name;
        else if (base && base->kind == CBM_TYPE_TEMPLATE)
            type_qn = base->data.template_type.template_name;
        else if (base && base->kind == CBM_TYPE_BUILTIN) {
            const char *nm = base->data.builtin.name;
            if (strcmp(nm, "str") == 0)
                type_qn = "core.str";
            else if (strcmp(nm, "String") == 0)
                type_qn = "alloc.string.String";
            else if (is_rust_primitive(nm)) {
                /* Primitive integer / float / char / bool / unit / never
                 * methods are registered under their primitive name. */
                type_qn = nm;
            }
        } else if (base && base->kind == CBM_TYPE_SLICE) {
            /* `&[T]` / `[T]` method dispatch. */
            type_qn = "core.slice";
        }

        if (type_qn) {
            int impl_count = 0;
            bool trait_dispatch = false;
            const CBMRegisteredFunc *m =
                rust_resolve_trait_method(ctx, type_qn, mname, &impl_count, &trait_dispatch);
            if (m) {
                const char *strategy = "lsp_method_dispatch";
                float conf = CBM_RUST_CONF_METHOD;
                const CBMRegisteredType *method_owner =
                    m->receiver_type ? cbm_registry_lookup_type(ctx->registry, m->receiver_type)
                                     : NULL;
                if ((m->flags & CBM_FUNC_FLAG_RUST_TRAIT_IMPL) != 0 ||
                    (method_owner && method_owner->is_interface) || trait_dispatch) {
                    strategy = "lsp_trait_dispatch";
                    conf = (impl_count == 1) ? CBM_RUST_CONF_TRAIT_SOLE : CBM_RUST_CONF_TRAIT_AMB;
                }
                rust_emit_resolved_call(ctx, m->qualified_name, strategy, conf);
                (void)args_node;
                return;
            }

            /* Walk the Deref chain — `Box<T>::method` may live on `T`,
             * `Rc<RefCell<T>>::method` peels two levels, etc. We bound
             * the chain at 8 hops to mirror the rust-analyzer cap. */
            const CBMType *cur = base;
            for (int hop = 0; hop < 8; hop++) {
                const CBMType *next = rust_deref_step(ctx, cur);
                if (!next)
                    break;
                /* Unwrap reference layers introduced by deref. */
                while (next &&
                       (next->kind == CBM_TYPE_REFERENCE || next->kind == CBM_TYPE_POINTER)) {
                    next = (next->kind == CBM_TYPE_REFERENCE) ? next->data.reference.elem
                                                              : next->data.pointer.elem;
                }
                if (!next)
                    break;
                const char *next_qn = NULL;
                if (next->kind == CBM_TYPE_NAMED)
                    next_qn = next->data.named.qualified_name;
                else if (next->kind == CBM_TYPE_TEMPLATE)
                    next_qn = next->data.template_type.template_name;
                else if (next->kind == CBM_TYPE_BUILTIN) {
                    const char *nm = next->data.builtin.name;
                    if (strcmp(nm, "str") == 0)
                        next_qn = "core.str";
                    else if (strcmp(nm, "String") == 0)
                        next_qn = "alloc.string.String";
                }
                if (!next_qn)
                    break;
                int hop_impls = 0;
                const CBMRegisteredFunc *hm =
                    rust_resolve_trait_method(ctx, next_qn, mname, &hop_impls, NULL);
                if (hm) {
                    rust_emit_resolved_call(ctx, hm->qualified_name, "lsp_deref_dispatch",
                                            CBM_RUST_CONF_PROMOTED);
                    return;
                }
                cur = next;
            }

            /* Chalk-lite: receiver is typed as a NAMED with a name
             * that matches a current type-param bound. Resolve through
             * the bound trait. */
            {
                /* Just the local tail name. */
                const char *short_qn = type_qn;
                const char *dot = strrchr(type_qn, '.');
                if (dot)
                    short_qn = dot + 1;
                const char *bound = rust_lookup_type_param_bound(ctx, short_qn);
                if (bound) {
                    int bimpls = 0;
                    const CBMRegisteredFunc *bm =
                        rust_resolve_trait_method(ctx, bound, mname, &bimpls, NULL);
                    if (bm) {
                        rust_emit_resolved_call(ctx, bm->qualified_name, "lsp_bound_dispatch",
                                                CBM_RUST_CONF_TRAIT_AMB);
                        return;
                    }
                }
            }

            /* Prelude trait method best-effort. */
            if (is_prelude_trait_method(mname)) {
                rust_emit_resolved_call(ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, mname),
                                        "lsp_prelude_trait", CBM_RUST_CONF_TRAIT_AMB);
                return;
            }
            rust_emit_unresolved_call(ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, mname),
                                      "method_not_found");
            return;
        }

        /* Receiver type is unknown — record best-effort with the textual
         * receiver path so downstream can still see what we tried. */
        char *recv_text = rust_node_text(ctx, value);
        rust_emit_unresolved_call(
            ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", recv_text ? recv_text : "?", mname),
            "unknown_receiver_type");
        return;
    }

    /* Direct identifier or scoped path call. */
    if (strcmp(fk, "identifier") == 0 || strcmp(fk, "scoped_identifier") == 0 ||
        strcmp(fk, "generic_function") == 0) {
        TSNode actual_func = func_node;
        if (strcmp(fk, "generic_function") == 0) {
            TSNode inner = ts_node_child_by_field_name(actual_func, "function", 8);
            if (!ts_node_is_null(inner))
                actual_func = inner;
        }
        char *path = rust_node_text(ctx, actual_func);
        if (!path)
            return;
        /* Strip ALL turbofish (`Vec::<i32>::new` → `Vec::new`). */
        rust_strip_turbofish(path);

        if (strcmp(ts_node_type(actual_func), "identifier") == 0) {
            const CBMVarBinding *local = rust_local_binding(ctx, path);
            const char *alias_target = local ? local->callable_qn : NULL;
            if (rust_is_refused_qn(alias_target)) {
                rust_emit_resolved_call_reason(ctx, rust_refused_qn(ctx, path), "lsp_use_refused",
                                               CBM_RUST_CONF_DIRECT, path);
                return;
            }
            if (alias_target) {
                rust_emit_resolved_call_reason(ctx, alias_target, "lsp_callable_alias",
                                               CBM_RUST_CONF_DIRECT, path);
                return;
            }
        }

        /* A path through another module's `use` item names what that item
         * leads to, under whatever name, and nothing by name otherwise. */
        const char *reexported = NULL;
        switch (rust_ask_uses(ctx, path, &reexported)) {
        case CBM_RUST_USE_FUNCTION:
            rust_emit_resolved_call_reason(ctx, reexported, "lsp_reexport", CBM_RUST_CONF_DIRECT,
                                           path);
            return;
        case CBM_RUST_USE_REFUSED:
            rust_emit_resolved_call_reason(ctx, rust_refused_qn(ctx, path), "lsp_use_refused",
                                           CBM_RUST_CONF_DIRECT, path);
            return;
        case CBM_RUST_USE_NONE:
            break;
        }
        if (strcmp(ts_node_type(actual_func), "identifier") == 0 &&
            cbm_scope_contains(ctx->current_scope, path)) {
            return;
        }

        const char *qn = rust_resolve_path_expr(ctx, path);
        if (!qn)
            return;

        /* Try registered free function first. Also try module-prefixed
         * fallback so `Logger::new` (which resolves to "Logger.new")
         * still finds the project's `<module>.Logger.new`. */
        if (cbm_registry_lookup_func(ctx->registry, qn)) {
            rust_emit_resolved_call(ctx, qn, "lsp_direct", CBM_RUST_CONF_DIRECT);
            return;
        }
        if (ctx->module_qn && strstr(qn, ".") == NULL) {
            const char *full = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, qn);
            if (cbm_registry_lookup_func(ctx->registry, full)) {
                rust_emit_resolved_call(ctx, full, "lsp_direct", CBM_RUST_CONF_DIRECT);
                return;
            }
        }

        /* UFCS form: T::method or trait_qn::method. */
        const char *dot = strrchr(qn, '.');
        if (dot) {
            char *head = cbm_arena_strndup(ctx->arena, qn, (size_t)(dot - qn));
            const char *short_name = dot + 1;
            /* If `head` is a trait, `Trait::method` UFCS resolves to the sole
             * concrete impl (lsp_trait_ufcs), NEVER the trait's own abstract
             * method that the inherent lookup below would find. Resolve the trait
             * QN (head or module-qualified) via its is_interface flag — set at
             * type-registration time, so it is reliable even on an early pass
             * before impl links are wired. When the impl isn't known yet, emit
             * nothing: a partial-pass lsp_ufcs to the abstract method would
             * otherwise outrank (higher conf) the real trait_ufcs from the
             * complete pass and win the join. */
            const char *trait_qn = NULL;
            const CBMRegisteredType *head_t = cbm_registry_lookup_type(ctx->registry, head);
            if (head_t && head_t->is_interface) {
                trait_qn = head;
            } else if (ctx->module_qn) {
                const char *fh = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, head);
                const CBMRegisteredType *ft = cbm_registry_lookup_type(ctx->registry, fh);
                if (ft && ft->is_interface)
                    trait_qn = fh;
            }
            if (trait_qn) {
                int tn = 0;
                const CBMRegisteredFunc *ti_m =
                    rust_find_sole_trait_impl(ctx, trait_qn, short_name, &tn);
                if (tn == 1) {
                    rust_emit_resolved_call(
                        ctx,
                        ti_m ? ti_m->qualified_name
                             : cbm_arena_sprintf(ctx->arena, "%s.%s", trait_qn, short_name),
                        "lsp_trait_ufcs", CBM_RUST_CONF_TRAIT_SOLE);
                }
                return;
            }
            const CBMRegisteredFunc *m =
                cbm_registry_lookup_method_aliased(ctx->registry, head, short_name);
            if (!m && ctx->module_qn) {
                /* Fall back to module-qualified head: `Logger.new` →
                 * `<module>.Logger.new`. */
                const char *full_head =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, head);
                m = cbm_registry_lookup_method_aliased(ctx->registry, full_head, short_name);
            }
            if (m) {
                rust_emit_resolved_call(ctx, m->qualified_name,
                                        strcmp(short_name, "new") == 0 ? "lsp_constructor"
                                                                       : "lsp_ufcs",
                                        CBM_RUST_CONF_UFCS);
                return;
            }
            /* Trait method through single-impl dispatch. */
            int impls = 0;
            const CBMRegisteredFunc *tm =
                rust_resolve_trait_method(ctx, head, short_name, &impls, NULL);
            if (!tm && ctx->module_qn) {
                const char *full_head =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, head);
                tm = rust_resolve_trait_method(ctx, full_head, short_name, &impls, NULL);
            }
            if (tm && impls == 1) {
                rust_emit_resolved_call(ctx, tm->qualified_name, "lsp_trait_ufcs",
                                        CBM_RUST_CONF_TRAIT_SOLE);
                return;
            }
            /* #3404: UFCS through a trait the registry does not hold
             * (`std::os::unix::io::AsRawFd::as_raw_fd(self)`). */
            if (rust_try_external_trait_ufcs(ctx, head_t, head, short_name, args_node)) {
                return;
            }
        }

        const char *tail = strrchr(path, ':');
        if (tail && tail > path && tail[-1] == ':') {
            tail += 1;
        } else {
            tail = path;
        }
        /* `Type::f` is an associated function: the two free-function
         * fallbacks below never bind it (see rust_path_qualifier_is_type). */
        const bool assoc_call = rust_path_qualifier_is_type(path, tail);

        /* Cross-crate workspace-member resolution (#56): when the call
         * path's head is a declared Cargo workspace member (e.g.
         * `crate_a::helper` from inside crate_b) we cannot rely on the
         * caller-crate-scoped fallback below — that filters by the
         * CALLER's module prefix and would resolve to a same-named local
         * function instead. Route to the function defined inside the
         * MEMBER crate by matching the registered QN's `.<member>.`
         * path segment plus the call tail. Requires a parsed manifest
         * (threaded through pass_lsp_cross.c); NULL manifest skips this. */
        if (!assoc_call && ctx->cargo_manifest && tail && *tail) {
            const char *head_sep = strstr(path, "::");
            if (head_sep && head_sep > path) {
                char *head = cbm_arena_strndup(ctx->arena, path, (size_t)(head_sep - path));
                const CBMCargoManifest *m = (const CBMCargoManifest *)ctx->cargo_manifest;
                if (head && cbm_cargo_find_member(m, head)) {
                    /* `.crate_a.` — the member directory appears as a dotted
                     * QN segment for every def inside that crate. */
                    char *needle = cbm_arena_sprintf(ctx->arena, ".%s.", head);
                    const CBMRegisteredFunc *mem_unique = NULL;
                    int mem_matches = 0;
                    /* Iterate only free funcs whose short_name == tail via the index;
                     * the receiver/short_name/needle re-checks below are unchanged. */
                    CBMFreeFuncIter ffit;
                    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, tail, &ffit);
                    for (int i; mem_matches < 2 && (i = cbm_free_func_iter_next(&ffit)) >= 0;) {
                        const CBMRegisteredFunc *f = &ffit.reg->funcs[i];
                        if (!f->short_name || !f->qualified_name)
                            continue;
                        if (f->receiver_type)
                            continue; /* free functions only */
                        if (strcmp(f->short_name, tail) != 0)
                            continue;
                        if (!strstr(f->qualified_name, needle))
                            continue; /* not defined in the member crate */
                        mem_matches++;
                        if (mem_matches == 1)
                            mem_unique = f;
                    }
                    if (mem_matches == 1 && mem_unique) {
                        rust_emit_resolved_call(ctx, mem_unique->qualified_name, "lsp_cross_crate",
                                                CBM_RUST_CONF_DIRECT);
                        return;
                    }
                }
            }
        }

        /* Global short-name fallback: scan the registry for a unique
         * function whose short_name matches the path's tail and whose
         * QN starts with the current crate prefix. This gives `mod
         * foo; use foo::bar; bar()` a chance to resolve when the
         * intermediate module wasn't tracked through an explicit
         * use-map entry.
         *
         * A short name is not evidence that the target is local when the
         * path is rooted in a crate the project does not define: `std::path::
         * absolute(p)` must not bind to a local `fn absolute`. Paths whose head
         * is an untracked INTERNAL module are canonicalised to a root that is
         * neither a std root nor a declared dependency, so they keep this
         * fallback. */
        const CBMCargoManifest *manifest = (const CBMCargoManifest *)ctx->cargo_manifest;
        bool external_root = cbm_cargo_qn_root_is_external_in(manifest, qn, ctx->module_qn);
        bool block_declared = false;
        if (strcmp(ts_node_type(actual_func), "identifier") == 0) {
            const char *declared_path = NULL;
            block_declared = rust_block_declares(ctx, path, true, &declared_path);
            if (block_declared && declared_path) {
                /* A `use` in the block, no item of it: its path decides, as
                 * any path does (`use crate::util::poll_read_buf;`). */
                char *dotted = cbm_arena_strndup(ctx->arena, declared_path, strlen(declared_path));
                enum { RUST_PATH_SEP_LEN = 2 }; /* `::` */
                for (char *c = dotted; c && (c = strstr(c, "::")) != NULL;) {
                    memmove(c + 1, c + RUST_PATH_SEP_LEN, strlen(c + RUST_PATH_SEP_LEN) + 1);
                    *c = '.';
                }
                block_declared = false;
                external_root = external_root ||
                                cbm_cargo_qn_root_is_external_in(manifest, dotted, ctx->module_qn);
            }
        }
        if (!assoc_call && tail && *tail && ctx->module_qn) {
            const CBMRegisteredFunc *unique = NULL;
            if (!block_declared) {
                unique = rust_unique_crate_func(ctx, tail);
                if (!unique) {
                    /* Another crate of the project, whose items a glob import or a
                     * module path brings in (`use alpha::prelude::*`, `spine::chain::x()`). */
                    unique = rust_unique_func(ctx, tail, strcspn(ctx->module_qn, "."));
                }
                /* A root not known to lie outside the project (a crate of the
                 * workspace, a module of the file, `self::`) keeps the answer. */
                if (unique && !external_root) {
                    rust_emit_resolved_call(ctx, unique->qualified_name, "lsp_short_name_unique",
                                            CBM_RUST_CONF_PROMOTED);
                    return;
                }
            }
            if (block_declared || unique) {
                /* A nested local item (`fn s`, `fn delta`), a name from an
                 * external `use`, or an external crate path (`minreq::get`,
                 * `libm::log`): no project free function of this tail is its
                 * target. Refuse it so the textual registry does not bind the
                 * same-named test helper or unrelated project function. */
                rust_emit_resolved_call_reason(ctx, rust_refused_qn(ctx, tail), "lsp_use_refused",
                                               CBM_RUST_CONF_DIRECT, path);
                return;
            }
        }

        /* Last-ditch: emit with the resolved path. */
        rust_emit_unresolved_call(
            ctx, qn, external_root ? "external_crate_path" : "function_not_in_registry");
        return;
    }
}

static void rust_resolve_call_expression(RustLSPContext *ctx, TSNode node) {
    uint32_t saved_start = ctx->emit_site_start_byte;
    uint32_t saved_end = ctx->emit_site_end_byte;
    uint32_t mapped_start = 0;
    uint32_t mapped_end = 0;
    if (rust_map_source_range(ctx, ts_node_start_byte(node), ts_node_end_byte(node), &mapped_start,
                              &mapped_end)) {
        ctx->emit_site_start_byte = mapped_start;
        ctx->emit_site_end_byte = mapped_end;
    } else {
        ctx->emit_site_start_byte = 0;
        ctx->emit_site_end_byte = 0;
    }
    rust_resolve_call_expression_inner(ctx, node);
    ctx->emit_site_start_byte = saved_start;
    ctx->emit_site_end_byte = saved_end;
}

/* for_expression: bind the loop variable from the iter's element type. */
static void rust_bind_for_pattern(RustLSPContext *ctx, TSNode node) {
    TSNode pat = ts_node_child_by_field_name(node, "pattern", 7);
    TSNode val = ts_node_child_by_field_name(node, "value", 5);
    if (!ts_node_is_null(pat) && !ts_node_is_null(val)) {
        const CBMType *vt = rust_eval_expr_type(ctx, val);
        const CBMType *base = vt;
        while (base && base->kind == CBM_TYPE_REFERENCE)
            base = base->data.reference.elem;
        const CBMType *elem = cbm_type_unknown();
        if (base && base->kind == CBM_TYPE_SLICE) {
            elem = base->data.slice.elem;
        } else if (base && base->kind == CBM_TYPE_TEMPLATE) {
            const char *nm = base->data.template_type.template_name;
            if ((strstr(nm, "Vec") || strstr(nm, "VecDeque") || strstr(nm, "Iterator") ||
                 strstr(nm, "Range")) &&
                base->data.template_type.arg_count > 0) {
                elem = base->data.template_type.template_args[0];
            }
            if ((strstr(nm, "HashMap") || strstr(nm, "BTreeMap")) &&
                base->data.template_type.arg_count > 1) {
                /* Iter over (K, V) tuples. */
                const CBMType *pair[2] = {base->data.template_type.template_args[0],
                                          base->data.template_type.template_args[1]};
                elem = cbm_type_tuple(ctx->arena, pair, 2);
            }
        }
        rust_bind_pattern(ctx, pat, elem);
    }
}

static void rust_resolve_calls_in_node(RustLSPContext *ctx, TSNode node);

/* The children of `node` but `skip_a` and `skip_b`, in order. */
static void rust_resolve_children_except(RustLSPContext *ctx, TSNode node, TSNode skip_a,
                                         TSNode skip_b) {
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(node, i);
        if (!ts_node_is_null(c) && !ts_node_eq(c, skip_a) && !ts_node_eq(c, skip_b)) {
            rust_resolve_calls_in_node(ctx, c);
        }
    }
}

/* `let pat = value else { .. };` binds after the whole statement: the value
 * and the `else` block are walked first, so a name they call is not the new
 * local (#3497). */
static void rust_resolve_let(RustLSPContext *ctx, TSNode node) {
    TSNode val = ts_node_child_by_field_name(node, "value", 5);
    TSNode alt = ts_node_child_by_field_name(node, "alternative", 11);
    if (!ts_node_is_null(val)) {
        rust_resolve_calls_in_node(ctx, val);
    }
    if (!ts_node_is_null(alt)) {
        rust_resolve_calls_in_node(ctx, alt);
    }
    rust_process_statement(ctx, node);
    rust_resolve_children_except(ctx, node, val, alt);
}

/* The condition of an `if` or a `while`: a `let` in it binds after its own
 * value, for the rest of the condition and the body. */
static void rust_resolve_condition(RustLSPContext *ctx, TSNode cond) {
    const char *ck = ts_node_type(cond);
    if (strcmp(ck, "let_condition") == 0) {
        TSNode pat = ts_node_child_by_field_name(cond, "pattern", 7);
        TSNode val = ts_node_child_by_field_name(cond, "value", 5);
        if (!ts_node_is_null(val)) {
            rust_resolve_calls_in_node(ctx, val);
            if (!ts_node_is_null(pat)) {
                rust_bind_pattern(ctx, pat, rust_eval_expr_type(ctx, val));
            }
        }
        rust_resolve_children_except(ctx, cond, val, RUST_NO_NODE);
        return;
    }
    if (strcmp(ck, "let_chain") == 0) {
        uint32_t nc = ts_node_child_count(cond);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(cond, i);
            if (!ts_node_is_null(c)) {
                rust_resolve_condition(ctx, c);
            }
        }
        return;
    }
    rust_resolve_calls_in_node(ctx, cond);
}

/* The operand that the type of `node` is read from, a null node without one. */
static TSNode rust_operand(TSNode node) {
    static const struct {
        const char *kind;
        const char *field; /* NULL: the first named child */
    } operands[] = {{"field_expression", "value"},    {"call_expression", "function"},
                    {"generic_function", "function"}, {"reference_expression", "value"},
                    {"binary_expression", "left"},    {"try_expression", NULL},
                    {"index_expression", NULL},       {"parenthesized_expression", NULL},
                    {"await_expression", NULL},       {"unary_expression", NULL}};
    const char *kind = ts_node_type(node);
    for (size_t i = 0; i < sizeof(operands) / sizeof(operands[0]); i++) {
        if (strcmp(kind, operands[i].kind) == 0) {
            return operands[i].field ? ts_node_child_by_field_name(
                                           node, operands[i].field,
                                           (uint32_t)strlen(operands[i].field))
                                     : ts_node_named_child(node, 0);
        }
    }
    return RUST_NO_NODE;
}

/* Keep the type of every operand of `node`, from the innermost outwards, before the
 * walk goes into them: each level of `x.a?.b[0].c()` asks for the one below. */
static void rust_read_operands(RustLSPContext *ctx, TSNode node) {
    int count = 0;
    for (TSNode at = rust_operand(node); !ts_node_is_null(at) && !rust_node_type(ctx, at);
         at = rust_operand(at)) {
        count++;
    }
    TSNode *operands =
        count > 0 ? cbm_arena_alloc(ctx->arena, (size_t)count * sizeof(*operands)) : NULL;
    TSNode at = node;
    for (int i = 0; operands && i < count; i++) {
        at = rust_operand(at);
        operands[i] = at;
    }
    for (int i = count - 1; operands && i >= 0; i--) {
        rust_keep_node_type(ctx, operands[i], rust_eval_expr_type(ctx, operands[i]));
    }
}

/* Walk every node in a function body, recording calls and refining scope
 * for control-flow constructs that bind variables. */
#define CBM_RUST_EVAL_STEP_CAP 200000 /* per-file budget */
static void rust_resolve_calls_in_node(RustLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    /* Pathological-input guard: bail out once we've spent too many
     * eval steps on this file. Prevents hangs on adversarial input. */
    if (ctx->eval_step_count > CBM_RUST_EVAL_STEP_CAP)
        return;
    ctx->eval_step_count++;
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "let_declaration") == 0) {
        rust_resolve_let(ctx, node);
        return;
    }

    /* Bind variables introduced by this statement. */
    rust_process_statement(ctx, node);

    rust_read_operands(ctx, node);
    TSNode field = ts_node_child_by_field_name(node, "field", 5);
    if (strcmp(kind, "field_expression") == 0 && !ts_node_is_null(field)) {
        const CBMType *object =
            rust_eval_expr_type(ctx, ts_node_child_by_field_name(node, "value", 5));
        ctx->field_site = node;
        (void)rust_eval_field_step(ctx, object, field);
        ctx->field_site = RUST_NO_NODE;
    } else if (strcmp(kind, "struct_expression") == 0) {
        const CBMType *type = rust_eval_expr_type(ctx, node);
        TSNode body = ts_node_child_by_field_name(node, "body", 4);
        const char *type_qn =
            type && type->kind == CBM_TYPE_NAMED ? type->data.named.qualified_name : NULL;
        uint32_t count = ts_node_is_null(body) ? 0 : ts_node_named_child_count(body);
        for (uint32_t i = 0; i < count; i++) {
            TSNode item = ts_node_named_child(body, i);
            TSNode name = strcmp(ts_node_type(item), "shorthand_field_initializer") == 0
                              ? ts_node_named_child(item, ts_node_named_child_count(item) - 1)
                              : ts_node_child_by_field_name(item, "field", 5);
            if (ts_node_is_null(name)) {
                continue;
            }
            (void)rust_named_field(ctx, type_qn, rust_node_text(ctx, name), name);
        }
    }

    /* Resolve a call expression. */
    if (strcmp(kind, "call_expression") == 0) {
        rust_resolve_call_expression(ctx, node);
        /* Closure-parameter inference: when the call is a known
         * iterator-style method that takes a closure of `Item`, stash
         * the receiver's element type so the closure_expression child
         * binds its first param to it. We compute this here (after
         * the call edge is emitted) so the recursion picks it up. */
        TSNode fn = ts_node_child_by_field_name(node, "function", 8);
        if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "field_expression") == 0) {
            TSNode val = ts_node_child_by_field_name(fn, "value", 5);
            TSNode fld = ts_node_child_by_field_name(fn, "field", 5);
            if (!ts_node_is_null(val) && !ts_node_is_null(fld)) {
                char *mname = rust_node_text(ctx, fld);
                static const char *item_methods[] = {
                    "map",    "filter",     "for_each",   "find",        "position", "any",
                    "all",    "take_while", "skip_while", "filter_map",  "inspect",  "max_by",
                    "min_by", "max_by_key", "min_by_key", "sort_by_key", NULL};
                bool is_item_method = false;
                if (mname) {
                    for (const char **mm = item_methods; *mm; mm++) {
                        if (strcmp(mname, *mm) == 0) {
                            is_item_method = true;
                            break;
                        }
                    }
                }
                if (is_item_method) {
                    const CBMType *recv = rust_eval_expr_type(ctx, val);
                    const CBMType *base = recv;
                    while (base &&
                           (base->kind == CBM_TYPE_REFERENCE || base->kind == CBM_TYPE_POINTER)) {
                        base = (base->kind == CBM_TYPE_REFERENCE) ? base->data.reference.elem
                                                                  : base->data.pointer.elem;
                    }
                    if (base && base->kind == CBM_TYPE_TEMPLATE &&
                        base->data.template_type.arg_count > 0) {
                        const char *tn = base->data.template_type.template_name;
                        if (tn && (strstr(tn, "Iterator") || strstr(tn, "Vec") ||
                                   strstr(tn, "VecDeque") || strstr(tn, "Option") ||
                                   strstr(tn, "Result") || strstr(tn, "HashSet") ||
                                   strstr(tn, "BTreeSet") || strstr(tn, "Slice"))) {
                            ctx->pending_closure_param_type =
                                base->data.template_type.template_args[0];
                        }
                    } else if (base && base->kind == CBM_TYPE_SLICE) {
                        ctx->pending_closure_param_type = base->data.slice.elem;
                    }
                }
            }
        }
        /* Continue recursion so calls inside arguments are also seen. */
    }

    /* Operator-overload desugaring: `a + b` calls <T as Add>::add when the
     * left operand is a user-defined type T with that operator method;
     * `a[i]` calls T::index. The tree-sitter-rust grammar models these as
     * binary_expression / index_expression rather than call_expression, so
     * lang_specs.c's call-type whitelist never sees them — we recover the
     * call edge here. Sound-only via rust_emit_operator_call (no edge unless
     * the operand type actually defines the method). */
    if (strcmp(kind, "binary_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        if (!ts_node_is_null(left)) {
            for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
                TSNode c = ts_node_child(node, i);
                if (ts_node_is_named(c))
                    continue;
                char *op = rust_node_text(ctx, c);
                const char *method = rust_binop_trait_method(op);
                if (method) {
                    rust_emit_operator_call(ctx, rust_eval_expr_type(ctx, left), method, node);
                }
                break; /* operator is the sole anonymous child */
            }
        }
    } else if (strcmp(kind, "index_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value) && ts_node_named_child_count(node) > 0) {
            value = ts_node_named_child(node, 0);
        }
        if (!ts_node_is_null(value)) {
            rust_emit_operator_call(ctx, rust_eval_expr_type(ctx, value), "index", node);
        }
    }

    /* Macro invocation: walk inner tokens for nested calls and try the
     * macro-as-function mapping. */
    if (strcmp(kind, "macro_invocation") == 0) {
        uint32_t saved_start = ctx->emit_site_start_byte;
        uint32_t saved_end = ctx->emit_site_end_byte;
        uint32_t mapped_start = 0;
        uint32_t mapped_end = 0;
        bool mapped = rust_map_source_range(ctx, ts_node_start_byte(node), ts_node_end_byte(node),
                                            &mapped_start, &mapped_end);
        ctx->emit_site_start_byte = mapped ? mapped_start : 0;
        ctx->emit_site_end_byte = mapped ? mapped_end : 0;

        uint32_t saved_macro_origin = ctx->macro_origin_byte;
        bool saved_macro_origin_valid = ctx->macro_origin_valid;
        /* A mapped macro-argument wrapper still identifies an exact original
         * occurrence; generated macro_rules! transcribers deliberately do not
         * map and therefore inherit the invocation that established them. */
        if (mapped) {
            ctx->macro_origin_byte = mapped_start;
            ctx->macro_origin_valid = true;
        }

        TSNode mname_node = ts_node_child_by_field_name(node, "macro", 5);
        if (!ts_node_is_null(mname_node)) {
            char *mname = rust_node_text(ctx, mname_node);
            if (mname) {
                /* A source-visible macro_rules! definition wins over prelude
                 * macros with the same name. Do this before applying any
                 * built-in argument grammar or canonical std path. */
                if (rust_has_visible_macro_definition(ctx, mname, node)) {
                    rust_expand_user_macro(ctx, mname, node);
                } else {
                    /* For known std macros emit a synthetic call under their
                     * canonical paths so trace tools can see the dependency. */
                    const char *path = NULL;
                    /* Macros whose arguments are ordinary Rust expressions — their
                     * call sites are lost to tree-sitter's macro tokenisation, so
                     * re-parse the args to recover calls like `format!("{}",
                     * d.label())`. */
                    bool expr_arg_macro =
                        strcmp(mname, "println") == 0 || strcmp(mname, "eprintln") == 0 ||
                        strcmp(mname, "print") == 0 || strcmp(mname, "eprint") == 0 ||
                        strcmp(mname, "format") == 0 || strcmp(mname, "write") == 0 ||
                        strcmp(mname, "writeln") == 0 || strcmp(mname, "panic") == 0 ||
                        strcmp(mname, "assert") == 0 || strcmp(mname, "assert_eq") == 0 ||
                        strcmp(mname, "assert_ne") == 0 || strcmp(mname, "debug_assert") == 0 ||
                        strcmp(mname, "debug_assert_eq") == 0 ||
                        strcmp(mname, "debug_assert_ne") == 0 || strcmp(mname, "dbg") == 0;
                    if (expr_arg_macro) {
                        rust_resolve_macro_arg_exprs(ctx, node, false);
                    } else if (strcmp(mname, "vec") == 0) {
                        rust_resolve_macro_arg_exprs(ctx, node, true);
                    }
                    if (strcmp(mname, "println") == 0 || strcmp(mname, "eprintln") == 0 ||
                        strcmp(mname, "print") == 0 || strcmp(mname, "eprint") == 0 ||
                        strcmp(mname, "format") == 0 || strcmp(mname, "write") == 0 ||
                        strcmp(mname, "writeln") == 0) {
                        path = cbm_arena_sprintf(ctx->arena, "std.macros.%s", mname);
                    } else if (strcmp(mname, "vec") == 0) {
                        path = "alloc.vec.vec";
                    } else if (strcmp(mname, "panic") == 0) {
                        path = "core.panicking.panic";
                    } else if (strcmp(mname, "include") == 0) {
                        /* `include!` pulls another file in at compile time —
                         * we never see the included source. Emit a
                         * documentation edge so trace tools can flag it. */
                        path = "core.macros.include";
                    } else if (strcmp(mname, "include_str") == 0 ||
                               strcmp(mname, "include_bytes") == 0) {
                        /* Equivalent for data inclusion. */
                        path = cbm_arena_sprintf(ctx->arena, "core.macros.%s", mname);
                    } else if (strcmp(mname, "env") == 0 || strcmp(mname, "option_env") == 0) {
                        /* Compile-time env var read. Specifically: an
                         * `include!(concat!(env!("OUT_DIR"), …))` pattern
                         * indicates code generated by a build.rs that we
                         * cannot see. We surface the env! call so trace
                         * tools know to look for OUT_DIR. */
                        path = cbm_arena_sprintf(ctx->arena, "core.macros.%s", mname);
                    }
                    if (path) {
                        rust_emit_resolved_call(ctx, path, "lsp_macro", CBM_RUST_CONF_MACRO_KNOWN);
                        rust_ensure_known_macro_carrier(ctx, mname, path);
                    }
                }
            }
        }
        TSNode args = ts_node_child_by_field_name(node, "arguments", 9);
        if (!ts_node_is_null(args))
            rust_walk_macro_tokens(ctx, args);
        ctx->macro_origin_byte = saved_macro_origin;
        ctx->macro_origin_valid = saved_macro_origin_valid;
        ctx->emit_site_start_byte = saved_start;
        ctx->emit_site_end_byte = saved_end;
        /* Don't recurse normally below — we already drilled into args. */
        return;
    }

    /* Push a fresh scope for blocks and constructs introducing new bindings. */
    bool push_scope =
        (strcmp(kind, "block") == 0 || strcmp(kind, "if_expression") == 0 ||
         strcmp(kind, "if_let_expression") == 0 || strcmp(kind, "while_expression") == 0 ||
         strcmp(kind, "while_let_expression") == 0 || strcmp(kind, "for_expression") == 0 ||
         strcmp(kind, "match_arm") == 0 || strcmp(kind, "closure_expression") == 0);
    bool uncertain_callable_flow =
        strcmp(kind, "if_expression") == 0 || strcmp(kind, "if_let_expression") == 0 ||
        strcmp(kind, "while_expression") == 0 || strcmp(kind, "while_let_expression") == 0 ||
        strcmp(kind, "for_expression") == 0 || strcmp(kind, "loop_expression") == 0 ||
        strcmp(kind, "match_arm") == 0 || strcmp(kind, "closure_expression") == 0;

    CBMScope *saved = ctx->current_scope;
    if (push_scope) {
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    }
    CBMRustBlock *saved_block = ctx->block;
    if (strcmp(kind, "block") == 0) {
        rust_enter_block(ctx, node);
    }
    if (uncertain_callable_flow) {
        ctx->callable_control_flow_depth++;
    }

    /* if_let / while_let bind a pattern from the value's matched form.
     * Modern tree-sitter-rust parses `if let X = y { ... }` as
     * `if_expression` containing a `let_condition` child rather than as
     * the legacy `if_let_expression`. Same for `while let`. We handle
     * both shapes here. */
    if (strcmp(kind, "if_let_expression") == 0 || strcmp(kind, "while_let_expression") == 0) {
        TSNode pat = ts_node_child_by_field_name(node, "pattern", 7);
        TSNode val = ts_node_child_by_field_name(node, "value", 5);
        if (!ts_node_is_null(pat) && !ts_node_is_null(val)) {
            const CBMType *vt = rust_eval_expr_type(ctx, val);
            rust_bind_pattern(ctx, pat, vt);
        }
    }
    /* match_expression: per-arm scope handled when we descend. */
    /* match_expression: the matched value's type, evaluated once for all of
     * its arms (a match of many arms, or matches nested in one another, stay
     * linear) and restored when the match is left. */
    const CBMType *saved_match_type = ctx->match_value_type;
    if (strcmp(kind, "match_expression") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        ctx->match_value_type = ts_node_is_null(value) ? NULL : rust_eval_expr_type(ctx, value);
    }
    if (strcmp(kind, "match_arm") == 0) {
        /* The arm's pattern binds for its guard and its body, with the type of
         * the matched value, as an `if let` binds with its value's:
         * `s if s.parse()..` keeps `&str`. */
        const CBMType *vt = ctx->match_value_type;
        rust_bind_pattern(ctx, ts_node_child_by_field_name(node, "pattern", 7),
                          vt ? vt : cbm_type_unknown());
    }

    /* closure_expression: bind closure parameters.
     *
     * Priority order for each param:
     *   1. Explicit type annotation (`|n: &i32|`) — use it directly.
     *   2. `ctx->pending_closure_param_type` for the FIRST param when the
     *      surrounding call resolver inferred one (`.map(|x| ...)` on
     *      Iterator<T>).
     *   3. Otherwise unknown.
     *
     * After binding, clear the pending type so it doesn't leak into a
     * sibling closure. */
    if (strcmp(kind, "closure_expression") == 0) {
        const CBMType *hint = ctx->pending_closure_param_type;
        ctx->pending_closure_param_type = NULL;
        TSNode params = ts_node_child_by_field_name(node, "parameters", 10);
        if (!ts_node_is_null(params)) {
            uint32_t pc = ts_node_named_child_count(params);
            for (uint32_t i = 0; i < pc; i++) {
                TSNode p = ts_node_named_child(params, i);
                /* For `parameter`-shaped nodes, peel off the type
                 * annotation if present; otherwise treat the whole node
                 * as the pattern. */
                TSNode pat = p;
                const CBMType *bound = (i == 0 && hint) ? hint : cbm_type_unknown();
                if (strcmp(ts_node_type(p), "parameter") == 0) {
                    TSNode tn = ts_node_child_by_field_name(p, "type", 4);
                    TSNode pn = ts_node_child_by_field_name(p, "pattern", 7);
                    if (!ts_node_is_null(pn))
                        pat = pn;
                    if (!ts_node_is_null(tn)) {
                        bound = rust_parse_type_node(ctx, tn);
                    }
                }
                rust_bind_pattern(ctx, pat, bound);
            }
        }
    }

    /* Recurse. A pattern binds after what it is matched against: the
     * iterator of a `for`, the value of a `let` in a condition. The `else`
     * branch of an `if` does not see what its condition binds. */
    if (strcmp(kind, "if_expression") == 0 || strcmp(kind, "while_expression") == 0) {
        TSNode cond = ts_node_child_by_field_name(node, "condition", 9);
        TSNode alt = ts_node_child_by_field_name(node, "alternative", 11);
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_null(c)) {
                continue;
            }
            if (ts_node_eq(c, cond)) {
                rust_resolve_condition(ctx, c);
            } else if (ts_node_eq(c, alt)) {
                CBMScope *bound = ctx->current_scope;
                ctx->current_scope = saved;
                rust_resolve_calls_in_node(ctx, c);
                ctx->current_scope = bound;
            } else {
                rust_resolve_calls_in_node(ctx, c);
            }
        }
    } else if (strcmp(kind, "for_expression") == 0) {
        TSNode val = ts_node_child_by_field_name(node, "value", 5);
        if (!ts_node_is_null(val)) {
            rust_resolve_calls_in_node(ctx, val);
        }
        rust_bind_for_pattern(ctx, node);
        rust_resolve_children_except(ctx, node, val, RUST_NO_NODE);
    } else {
        rust_resolve_children_except(ctx, node, RUST_NO_NODE, RUST_NO_NODE);
    }

    ctx->block = saved_block;
    ctx->match_value_type = saved_match_type;
    if (push_scope) {
        ctx->current_scope = saved;
    }
    if (uncertain_callable_flow) {
        ctx->callable_control_flow_depth--;
    }
}

/* Process a single function: bind parameters / `self`, then walk body. */
static void rust_process_function(RustLSPContext *ctx, TSNode func_node, const char *parent_qn) {
    TSNode name_node = ts_node_child_by_field_name(func_node, "name", 4);
    if (ts_node_is_null(name_node))
        return;
    char *name = rust_node_text(ctx, name_node);
    if (!name || !name[0])
        return;

    const char *prefix = parent_qn ? parent_qn : ctx->module_qn;
    ctx->enclosing_func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", prefix, name);
    /* A hint that no closure took (`v.iter().any(is_big)`) is none for this body. */
    ctx->pending_closure_param_type = NULL;

    CBMScope *saved = ctx->current_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

    /* Chalk-lite: capture the active function's type-parameter bounds
     * and where-clause bounds into ctx so dispatch through generic
     * receivers can route via the bound trait. */
    int saved_bound_count = ctx->type_param_bound_count;
    TSNode tp_list = ts_node_child_by_field_name(func_node, "type_parameters", 15);
    if (!ts_node_is_null(tp_list)) {
        char *tp_text = rust_node_text(ctx, tp_list);
        if (tp_text)
            rust_collect_bounds_from_text(ctx, tp_text);
    }
    TSNode where_clause = ts_node_child_by_field_name(func_node, "where_clause", 12);
    if (!ts_node_is_null(where_clause)) {
        char *wt = rust_node_text(ctx, where_clause);
        if (wt)
            rust_collect_bounds_from_text(ctx, wt);
    }

    /* Bind self for impl/trait methods. */
    TSNode params = ts_node_child_by_field_name(func_node, "parameters", 10);
    if (!ts_node_is_null(params)) {
        uint32_t pc = ts_node_named_child_count(params);
        for (uint32_t i = 0; i < pc; i++) {
            TSNode p = ts_node_named_child(params, i);
            const char *pk = ts_node_type(p);
            if (strcmp(pk, "self_parameter") == 0) {
                if (ctx->self_type_qn) {
                    /* Determine if &self / &mut self / self by reference. */
                    char *text = rust_node_text(ctx, p);
                    const CBMType *self_t = cbm_type_named(ctx->arena, ctx->self_type_qn);
                    if (text && strchr(text, '&')) {
                        self_t = cbm_type_reference(ctx->arena, self_t);
                    }
                    cbm_scope_bind(ctx->current_scope, "self", self_t);
                }
                continue;
            }
            if (strcmp(pk, "parameter") == 0) {
                TSNode pat = ts_node_child_by_field_name(p, "pattern", 7);
                TSNode tn = ts_node_child_by_field_name(p, "type", 4);
                const CBMType *pt =
                    ts_node_is_null(tn) ? cbm_type_unknown() : rust_parse_type_node(ctx, tn);
                if (!ts_node_is_null(pat))
                    rust_bind_pattern(ctx, pat, pt);
            }
        }
    }

    /* Walk function body. */
    TSNode body = ts_node_child_by_field_name(func_node, "body", 4);
    if (!ts_node_is_null(body)) {
        ctx->enclosing_line = ts_node_start_point(func_node).row + 1;
        rust_forget_node_types(ctx);
        rust_resolve_calls_in_node(ctx, body);
        ctx->enclosing_line = 0;
    }

    ctx->current_scope = saved;
    ctx->enclosing_func_qn = NULL;
    /* Restore bound-env count so the caller's bounds are unaffected. */
    ctx->type_param_bound_count = saved_bound_count;
}

/* Walk an `impl_item`, processing each `function_item` inside its body
 * with the appropriate `self_type_qn` (and `self_trait_qn` for trait impls). */
/* Chalk-lite: record a `T: Trait` bound in the per-function bound
 * environment. The arrays grow by 8 to keep allocs cheap. */
static void rust_record_type_param_bound(RustLSPContext *ctx, const char *param_name,
                                         const char *trait_qn) {
    if (!ctx || !param_name || !trait_qn)
        return;
    /* Grow by 8s. */
    if (ctx->type_param_bound_count % 8 == 0) {
        int new_cap = ctx->type_param_bound_count + 8;
        void *narr = cbm_arena_alloc(ctx->arena, new_cap * sizeof(*ctx->type_param_bounds));
        if (!narr)
            return;
        if (ctx->type_param_bounds && ctx->type_param_bound_count > 0) {
            memcpy(narr, ctx->type_param_bounds,
                   ctx->type_param_bound_count * sizeof(*ctx->type_param_bounds));
        }
        ctx->type_param_bounds = narr;
    }
    ctx->type_param_bounds[ctx->type_param_bound_count].param_name =
        cbm_arena_strdup(ctx->arena, param_name);
    ctx->type_param_bounds[ctx->type_param_bound_count].trait_qn =
        cbm_arena_strdup(ctx->arena, trait_qn);
    ctx->type_param_bound_count++;
}

/* Look up the first trait bound for a given type-param name. Returns
 * NULL if `name` has no bound recorded. */
static const char *rust_lookup_type_param_bound(RustLSPContext *ctx, const char *name) {
    if (!ctx || !name)
        return NULL;
    for (int i = 0; i < ctx->type_param_bound_count; i++) {
        if (strcmp(ctx->type_param_bounds[i].param_name, name) == 0) {
            return ctx->type_param_bounds[i].trait_qn;
        }
    }
    return NULL;
}

/* Parse the impl/function's <T: Bound + Bound, U: Bound> + where clause
 * text into the per-context bound environment. We don't reason about
 * lifetimes; we record only trait bounds and associated-type bindings.
 *
 * Format we accept (simplified TOML-like grammar):
 *   `<T: Clone + Debug, U: Iterator<Item = V>>`
 *   `where T: Clone, U: Iterator<Item = V>`
 *
 * Multiple bounds are split on `+` (top-level), entries on `,`. */
static void rust_collect_bounds_from_text(RustLSPContext *ctx, const char *text) {
    if (!ctx || !text)
        return;
    /* Walk text, find segments separated by `,` at top depth. For each
     * segment, split on `:` to get (param, bound-list); split bounds on `+`
     * at top depth. Resolve each bound through the path resolver to its QN. */
    int len = (int)strlen(text);
    int from = 0;
    while (from < len) {
        /* Skip whitespace + leading 'where'/punct. */
        while (from < len && (text[from] == ' ' || text[from] == '\n' || text[from] == '<' ||
                              text[from] == ',' || text[from] == '>' || text[from] == 'w')) {
            if (text[from] == 'w' && from + 5 < len && strncmp(text + from, "where", 5) == 0) {
                from += 5;
            } else {
                from++;
            }
        }
        if (from >= len)
            break;

        /* Param name. */
        int name_start = from;
        if (text[from] == '\'') {
            /* Lifetime — skip. */
            from++;
            while (from < len && (isalnum((unsigned char)text[from]) || text[from] == '_'))
                from++;
            continue;
        }
        while (from < len && (isalnum((unsigned char)text[from]) || text[from] == '_'))
            from++;
        int name_end = from;
        if (name_end == name_start) {
            from++;
            continue;
        }
        char *pname =
            cbm_arena_strndup(ctx->arena, text + name_start, (size_t)(name_end - name_start));
        /* Look for `:`. */
        while (from < len && (text[from] == ' ' || text[from] == '\t'))
            from++;
        if (from >= len || text[from] != ':') {
            /* No bound; skip to next entry. */
            while (from < len && text[from] != ',' && text[from] != '>' && text[from] != '\n')
                from++;
            continue;
        }
        from++; /* consume `:` */

        /* Bound list: split on `+` at depth 0, terminated by `,` / `>` /
         * end of where clause. */
        int depth = 0;
        int bound_start = from;
        while (from < len) {
            char c = text[from];
            if (c == '<' || c == '(' || c == '[')
                depth++;
            else if (c == '>' || c == ')' || c == ']') {
                if (depth == 0)
                    break;
                depth--;
            } else if (depth == 0 && (c == '+' || c == ',' || c == '\n')) {
                /* End of one bound. */
                int b_end = from;
                /* Trim trailing whitespace. */
                while (b_end > bound_start && (text[b_end - 1] == ' ' || text[b_end - 1] == '\t')) {
                    b_end--;
                }
                /* Trim leading whitespace. */
                int b_start = bound_start;
                while (b_start < b_end && (text[b_start] == ' ' || text[b_start] == '\t')) {
                    b_start++;
                }
                if (b_end > b_start) {
                    char *btext =
                        cbm_arena_strndup(ctx->arena, text + b_start, (size_t)(b_end - b_start));
                    /* Strip any `<…>` associated-type suffix for the
                     * trait QN lookup — we keep the trait name only. */
                    char *langle = strchr(btext, '<');
                    if (langle)
                        *langle = '\0';
                    const char *qn = rust_resolve_path_expr(ctx, btext);
                    if (qn) {
                        rust_record_type_param_bound(ctx, pname, qn);
                    }
                }
                if (c == '+') {
                    from++;
                    bound_start = from;
                    continue;
                }
                /* End of entry. */
                break;
            }
            from++;
        }
        /* Advance past entry terminator. */
        if (from < len && (text[from] == ',' || text[from] == '\n'))
            from++;
    }
}

/* Helper: does `name` appear in the impl's `<T, U, ...>` type
 * parameter list? Used to detect blanket impls (impl<T: Trait> X for T). */
static bool rust_impl_has_type_param(RustLSPContext *ctx, TSNode impl_node, const char *name) {
    if (!name)
        return false;
    TSNode tp = ts_node_child_by_field_name(impl_node, "type_parameters", 15);
    if (ts_node_is_null(tp))
        return false;
    uint32_t nc = ts_node_named_child_count(tp);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(tp, i);
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "type_identifier") == 0 || strcmp(ck, "constrained_type_parameter") == 0) {
            char *nm = rust_node_text(ctx, c);
            if (!nm)
                continue;
            /* For constrained_type_parameter, the name is the
             * first identifier-y child. */
            if (strcmp(ck, "constrained_type_parameter") == 0) {
                TSNode lhs = ts_node_child_by_field_name(c, "left", 4);
                if (!ts_node_is_null(lhs))
                    nm = rust_node_text(ctx, lhs);
            }
            if (nm && strcmp(nm, name) == 0)
                return true;
        }
    }
    return false;
}

static void rust_process_impl(RustLSPContext *ctx, TSNode impl_node) {
    TSNode type_node = ts_node_child_by_field_name(impl_node, "type", 4);
    if (ts_node_is_null(type_node))
        return;
    char *type_text = rust_node_text(ctx, type_node);
    if (!type_text)
        return;
    rust_strip_impl_type_args(type_text);

    /* Detect blanket impl: `impl<T: Trait> ForeignTrait for T { ... }`
     * where type_text is a name that appears in the impl's type
     * parameters. In that case the receiver isn't a concrete type — it's
     * any T satisfying the bound. We register the methods on the trait
     * QN itself so dispatch through T: Trait finds them. */
    TSNode trait_node = ts_node_child_by_field_name(impl_node, "trait", 5);
    bool is_blanket =
        !ts_node_is_null(trait_node) && rust_impl_has_type_param(ctx, impl_node, type_text);
    const char *effective_recv = NULL;

    if (is_blanket) {
        char *tt = rust_node_text(ctx, trait_node);
        if (tt)
            effective_recv = rust_resolve_path_expr(ctx, tt);
    } else {
        effective_recv = rust_resolve_path_expr(ctx, type_text);
    }
    if (!effective_recv)
        return;

    const char *saved_self = ctx->self_type_qn;
    const char *saved_trait = ctx->self_trait_qn;
    ctx->self_type_qn = effective_recv;
    ctx->self_trait_qn = NULL;
    /* The extractor qualifies an impl method's QN from the file's module and
     * the type name as written (`restart.Host.m`), not the imported target
     * (`host.Host.m`). Emit resolved calls under that same caller QN so the
     * pipeline can match them to the syntactic call node. */
    const char *caller_parent_qn =
        ctx->module_qn ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_text)
                       : effective_recv;

    if (!ts_node_is_null(trait_node) && !is_blanket) {
        char *tt = rust_node_text(ctx, trait_node);
        if (tt)
            ctx->self_trait_qn = rust_resolve_path_expr(ctx, tt);
    }

    TSNode body = ts_node_child_by_field_name(impl_node, "body", 4);
    if (!ts_node_is_null(body)) {
        uint32_t nc = ts_node_child_count(body);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(body, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "function_item") == 0) {
                rust_process_function(ctx, c, caller_parent_qn);
            }
        }
    }

    ctx->self_type_qn = saved_self;
    ctx->self_trait_qn = saved_trait;
}

/* Walk a `trait_item`, processing each method it gives a body. The body runs for every
 * type that implements the trait, so `self` and `Self` are the trait in it. */
static void rust_process_trait(RustLSPContext *ctx, TSNode trait_node) {
    TSNode name_node = ts_node_child_by_field_name(trait_node, "name", 4);
    TSNode body = ts_node_child_by_field_name(trait_node, "body", 4);
    char *name = ts_node_is_null(name_node) ? NULL : rust_node_text(ctx, name_node);
    if (!name || !name[0] || ts_node_is_null(body) || !ctx->module_qn) {
        return;
    }
    const char *saved_self = ctx->self_type_qn;
    const char *saved_trait = ctx->self_trait_qn;
    ctx->self_type_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name);
    ctx->self_trait_qn = NULL;
    uint32_t nc = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode item = ts_node_named_child(body, i);
        if (strcmp(ts_node_type(item), "function_item") == 0) {
            rust_process_function(ctx, item, ctx->self_type_qn);
        }
    }
    ctx->self_type_qn = saved_self;
    ctx->self_trait_qn = saved_trait;
}

void rust_lsp_process_file(RustLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root))
        return;

    /* Pass 0: collect macro_rules! definitions before walking bodies so
     * macro_invocation handlers can expand user-defined macros. */
    rust_collect_macro_rules(ctx, root);

    /* Record bare `mod foo;` declarations (file links). The pipeline
     * uses these to know which sibling files to include in cross-file
     * resolution. We just store them as Imports with a `mod:` prefix
     * so the pipeline can distinguish them from `use` imports.
     *
     * `mod foo { ... }` (inline module) is NOT recorded — the body is
     * already in this file. Only bare `mod foo;` declarations are. */
    {
        uint32_t rnc = ts_node_child_count(root);
        for (uint32_t i = 0; i < rnc; i++) {
            TSNode c = ts_node_child(root, i);
            if (ts_node_is_null(c))
                continue;
            if (strcmp(ts_node_type(c), "mod_item") != 0)
                continue;
            /* Inline mod has a `body` field; bare decl does not. */
            TSNode body = ts_node_child_by_field_name(c, "body", 4);
            TSNode mname = ts_node_child_by_field_name(c, "name", 4);
            if (ts_node_is_null(mname))
                continue;
            char *name = rust_node_text(ctx, mname);
            if (!name)
                continue;
            cbm_idxmemo_put_if_absent(&ctx->local_modules, ctx->arena, name, 1);
            if (!ts_node_is_null(body))
                continue; /* inline */
            cbm_idxmemo_put_if_absent(&ctx->declared_modules, ctx->arena, name, 1);
            /* Surface as a synthetic CALLS edge from "<module>" to
             * the sibling module so the cross-file pass picks it up
             * via short-name fallback. We attribute it to the file's
             * synthetic module-scope caller. */
            const char *save_caller = ctx->enclosing_func_qn;
            ctx->enclosing_func_qn = ctx->module_qn;
            rust_emit_resolved_call(ctx,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name),
                                    "lsp_mod_decl", 0.70f);
            ctx->enclosing_func_qn = save_caller;
        }
    }

    /* Pass 1: bind module-level const/static so functions can see them. */
    uint32_t nc = ts_node_child_count(root);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(root, i);
        if (ts_node_is_null(c))
            continue;
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "const_item") == 0 || strcmp(ck, "static_item") == 0) {
            rust_process_statement(ctx, c);
        }
    }

    /* Pass 2: walk every top-level item. */
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(root, i);
        if (ts_node_is_null(c))
            continue;
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "function_item") == 0) {
            rust_process_function(ctx, c, NULL);
        } else if (strcmp(ck, "impl_item") == 0) {
            rust_process_impl(ctx, c);
        } else if (strcmp(ck, "trait_item") == 0) {
            rust_process_trait(ctx, c);
        } else if (strcmp(ck, "mod_item") == 0) {
            /* Inline module — recurse into its declaration_list. */
            TSNode body = ts_node_child_by_field_name(c, "body", 4);
            if (!ts_node_is_null(body)) {
                uint32_t mnc = ts_node_child_count(body);
                for (uint32_t j = 0; j < mnc; j++) {
                    TSNode mc = ts_node_child(body, j);
                    if (ts_node_is_null(mc))
                        continue;
                    const char *mck = ts_node_type(mc);
                    if (strcmp(mck, "function_item") == 0) {
                        rust_process_function(ctx, mc, NULL);
                    } else if (strcmp(mck, "impl_item") == 0) {
                        rust_process_impl(ctx, mc);
                    } else if (strcmp(mck, "trait_item") == 0) {
                        rust_process_trait(ctx, mc);
                    }
                }
            }
        }
    }
}

/* ════════════════════════════════════════════════════════════════════
 * 11. Per-file entry: build registry + run
 * ════════════════════════════════════════════════════════════════════ */

/* Collect `use_declaration`s in the file and materialise our use map.
 * Tree-sitter-rust models the pattern as:
 *
 *   use_declaration → identifier | scoped_identifier | scoped_use_list |
 *                     use_list | use_as_clause | use_wildcard.
 *
 * We expand each of these into one or more (alias, full-path) entries. */
static void rust_collect_uses(RustLSPContext *ctx, TSNode root) {
    /* Recursive walker. */
    typedef struct stack_t {
        TSNode node;
        struct stack_t *prev;
    } stack_t;
    stack_t *top = (stack_t *)cbm_arena_alloc(ctx->arena, sizeof(stack_t));
    top->node = root;
    top->prev = NULL;
    while (top) {
        TSNode n = top->node;
        top = top->prev;
        if (ts_node_is_null(n))
            continue;
        const char *k = ts_node_type(n);
        if (strcmp(k, "use_declaration") == 0) {
            char *full = rust_node_text(ctx, n);
            if (full) {
                if (strncmp(full, "use ", 4) == 0)
                    full += 4;
                size_t len = strlen(full);
                if (len > 0 && full[len - 1] == ';')
                    full[len - 1] = '\0';
                /* Trim leading whitespace. */
                while (*full == ' ')
                    full++;
                /* Detect glob. */
                size_t flen = strlen(full);
                if (flen >= 3 && strcmp(full + flen - 3, "::*") == 0) {
                    char *mod = cbm_arena_strndup(ctx->arena, full, flen - 3);
                    rust_lsp_add_glob(ctx, convert_path_to_qn(ctx->arena, mod));
                } else if (flen >= 1 && full[flen - 1] == '}') {
                    /* Brace list: prefix::{a, b as c, d}. */
                    char *lbr = strchr(full, '{');
                    if (lbr) {
                        size_t prefix_len = (size_t)(lbr - full);
                        /* Strip trailing "::" from prefix. */
                        while (prefix_len >= 2 && full[prefix_len - 1] == ':' &&
                               full[prefix_len - 2] == ':') {
                            prefix_len -= 2;
                        }
                        char *prefix = cbm_arena_strndup(ctx->arena, full, prefix_len);
                        char *body = cbm_arena_strdup(ctx->arena, lbr + 1);
                        size_t blen = strlen(body);
                        if (blen > 0 && body[blen - 1] == '}')
                            body[blen - 1] = '\0';
                        char *save = NULL;
                        char *tok = strtok_r(body, ",", &save);
                        while (tok) {
                            while (*tok == ' ')
                                tok++;
                            char *eb = tok + strlen(tok) - 1;
                            while (eb > tok && *eb == ' ')
                                *eb-- = '\0';
                            if (*tok == '\0') {
                                tok = strtok_r(NULL, ",", &save);
                                continue;
                            }
                            /* `Read` or `Read as R`. */
                            char *asp = strstr(tok, " as ");
                            char *alias = NULL;
                            char *path_part = tok;
                            if (asp) {
                                *asp = '\0';
                                alias = asp + 4;
                                while (*alias == ' ')
                                    alias++;
                            } else {
                                alias = (char *)path_last_segment(tok);
                            }
                            char *full_path =
                                (strcmp(tok, "self") == 0)
                                    ? cbm_arena_strdup(ctx->arena, prefix)
                                    : cbm_arena_sprintf(ctx->arena, "%s::%s", prefix, path_part);
                            rust_lsp_add_use(ctx, alias, full_path);
                            tok = strtok_r(NULL, ",", &save);
                        }
                    }
                } else {
                    /* Single path; possibly followed by ` as X`. */
                    char *asp = strstr(full, " as ");
                    char *alias = NULL;
                    char *path_part = full;
                    if (asp) {
                        *asp = '\0';
                        alias = asp + 4;
                        while (*alias == ' ')
                            alias++;
                    } else {
                        alias = (char *)path_last_segment(full);
                    }
                    rust_lsp_add_use(ctx, alias, path_part);
                }
            }
        }
        /* Recurse into mod_item bodies so nested uses are captured too. */
        if (strcmp(k, "mod_item") == 0 || strcmp(k, "source_file") == 0 ||
            strcmp(k, "declaration_list") == 0) {
            uint32_t nc = ts_node_child_count(n);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(n, i);
                if (ts_node_is_null(c))
                    continue;
                stack_t *nx = (stack_t *)cbm_arena_alloc(ctx->arena, sizeof(stack_t));
                nx->node = c;
                nx->prev = top;
                top = nx;
            }
        }
    }
}

/* The first function row of each key, for a pass that patches registered
 * functions while the function list does not change: the pass starts its old
 * loop at that row instead of the top. A row the memo cannot take (no memory)
 * sets `failed`, and every loop starts at the top again. Scratch memory. */
enum { RUST_FIRST_ROWS_BLOCK = 4096 };

typedef struct {
    CBMIdxMemo first;
    CBMArena arena;
    bool failed;
} RustFirstRows;

static void rust_first_rows_init(RustFirstRows *rows) {
    memset(rows, 0, sizeof(*rows));
    cbm_arena_init_lazy(&rows->arena, RUST_FIRST_ROWS_BLOCK);
}

static void rust_first_rows_destroy(RustFirstRows *rows) {
    cbm_arena_destroy(&rows->arena);
}

static void rust_first_rows_put(RustFirstRows *rows, const char *key, int row) {
    if (rows->failed)
        return;
    CBM_LSP_WORK(1);
    if (key)
        cbm_idxmemo_put_if_absent(&rows->first, &rows->arena, key, row);
    if (!key || cbm_idxmemo_get(&rows->first, key) < 0)
        rows->failed = true;
}

/* Where a patch loop over `count` functions starts for this key. */
static int rust_first_rows_start(const RustFirstRows *rows, const char *key, int count) {
    CBM_LSP_WORK(1);
    if (rows->failed || !key)
        return 0;
    int row = cbm_idxmemo_get(&rows->first, key);
    return row >= 0 ? row : count;
}

/* A method's key: receiver and name, joined by a byte no name holds. */
static const char *rust_method_key(RustFirstRows *rows, const char *receiver, const char *name) {
    return cbm_arena_sprintf(&rows->arena, "%s\x1f%s", receiver, name);
}

/* The Rust stdlib + crate seed (276 types, 1,753 functions) registered ONCE per
 * process into a finalized, sealed registry that every per-file and cross-file
 * registry chains to as its fallback — the overlay contract of type_registry.h:
 * lookups and chain iterators reach it, refinements copy into the head, nothing
 * mutates it. Threads racing the first build each build a copy and the first to
 * publish wins; the others free theirs — no thread waits. Returns NULL on
 * allocation failure so callers fall back to registering into their own arena. */
typedef struct {
    CBMArena arena;
    CBMTypeRegistry reg;
} rust_stdlib_holder_t;

static _Atomic(rust_stdlib_holder_t *) g_rust_stdlib_shared;

#ifdef CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_rust_stdlib_builds;

uint64_t cbm_rust_stdlib_test_build_count(void) {
    return atomic_load_explicit(&g_rust_stdlib_builds, memory_order_relaxed);
}
#endif

static const CBMTypeRegistry *rust_stdlib_shared(void) {
    rust_stdlib_holder_t *ready = atomic_load_explicit(&g_rust_stdlib_shared, memory_order_acquire);
    if (ready)
        return &ready->reg;
    rust_stdlib_holder_t *built = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*built));
    if (!built)
        return NULL;
    cbm_arena_init(&built->arena);
    if (built->arena.nblocks == 0) {
        cbm_free(CBM_MEM_CLASS_OTHER, built);
        return NULL;
    }
    cbm_registry_init(&built->reg, &built->arena);
#ifdef CBM_ENABLE_TEST_SEAMS
    atomic_fetch_add_explicit(&g_rust_stdlib_builds, 1, memory_order_relaxed);
#endif
    cbm_rust_stdlib_register(&built->reg, &built->arena);
    cbm_registry_finalize(&built->reg);
    built->reg.read_only = true;
    rust_stdlib_holder_t *expected = NULL;
    if (atomic_compare_exchange_strong_explicit(&g_rust_stdlib_shared, &expected, built,
                                                memory_order_acq_rel, memory_order_acquire)) {
        return &built->reg;
    }
    cbm_arena_destroy(&built->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, built);
    return &expected->reg;
}

static void rust_registry_with_stdlib(CBMTypeRegistry *reg, CBMArena *arena) {
    const CBMTypeRegistry *shared = rust_stdlib_shared();
    if (shared) {
        reg->fallback = shared;
    } else {
#ifdef CBM_ENABLE_TEST_SEAMS
        atomic_fetch_add_explicit(&g_rust_stdlib_builds, 1, memory_order_relaxed);
#endif
        cbm_rust_stdlib_register(reg, arena);
    }
}

/* Return a writable CBMRegisteredType for `type_qn` in `reg` (never mutating
 * `reg->fallback`). If `type_qn` is already in `reg`, return it; if it exists in
 * `reg->fallback`, copy-on-write into `reg` (preserving stdlib metadata such as
 * `embedded_types`); otherwise auto-register a new stub type. Updates `type_idx`.
 *
 * `cbm_registry_type_for_update` is not reused here because: (1) `reg` is not
 * yet finalized during construction, so `lookup_type_self` would linearly scan
 * `reg->types` and leave `type_idx` stale; (2) it returns NULL on miss instead
 * of auto-stubbing external types; and (3) Rust only appends `embedded_types`
 * via a fresh arena array and never mutates `field_types`. */
static CBMRegisteredType *rust_ensure_mutable_type(CBMArena *arena, CBMArena *idx_arena,
                                                   CBMTypeRegistry *reg, CBMIdxMemo *type_idx,
                                                   const char *type_qn, bool dup_strings) {
    if (!arena || !idx_arena || !reg || !type_idx || !type_qn) {
        return NULL;
    }
    int32_t type_index = cbm_idxmemo_get(type_idx, type_qn);
    if (type_index >= 0 && type_index < reg->type_count) {
        return &reg->types[type_index];
    }
    const CBMRegisteredType *base =
        reg->fallback ? cbm_registry_lookup_type(reg->fallback, type_qn) : NULL;
    CBMRegisteredType copy;
    if (base) {
        copy = *base;
    } else {
        memset(&copy, 0, sizeof(copy));
        copy.qualified_name = dup_strings ? cbm_arena_strdup(arena, type_qn) : type_qn;
        if (!copy.qualified_name) {
            return NULL;
        }
        const char *dot = strrchr(type_qn, '.');
        copy.short_name =
            dot ? (dup_strings ? cbm_arena_strdup(arena, dot + 1) : dot + 1) : copy.qualified_name;
    }
    int before = reg->type_count;
    cbm_registry_add_type(reg, copy);
    if (reg->type_count != before + 1) {
        return NULL;
    }
    cbm_idxmemo_put_if_absent(type_idx, idx_arena, reg->types[before].qualified_name, before);
    return &reg->types[before];
}

/* True when `ptr` points inside one of `arena`'s live blocks. Keeps static
 * literal `strategy`/`reason` pointers zero-copy when copying calls out of a
 * scratch arena while still duplicating scratch-owned strings (e.g.
 * `lsp_callable_alias` / `lsp_callable_value_reference` reasons). */
static bool rust_arena_owns_ptr(const CBMArena *arena, const void *ptr) {
    if (!arena || !ptr) {
        return false;
    }
    uintptr_t p = (uintptr_t)ptr;
    for (int i = 0; i < arena->nblocks; i++) {
        uintptr_t lo = (uintptr_t)arena->blocks[i];
        uintptr_t hi = lo + arena->block_sizes[i];
        if (p >= lo && p < hi) {
            return true;
        }
    }
    return false;
}

static const char *rust_copy_if_owned(CBMArena *dst_arena, const CBMArena *src_arena,
                                      const char *s) {
    if (!s) {
        return NULL;
    }
    if (!src_arena || rust_arena_owns_ptr(src_arena, s)) {
        return cbm_arena_strdup(dst_arena, s);
    }
    return s;
}

/* Copy `caller_qn` once per enclosing function (4-entry stack MRU handles
 * consecutive calls in a function plus nested functions/closures). */
static const char *rust_copy_caller_qn(CBMArena *dst_arena, const char *caller_qn,
                                       const char **cache_src, const char **cache_dst,
                                       int *cache_n) {
    if (!caller_qn) {
        return NULL;
    }
    for (int i = 0; i < *cache_n; i++) {
        if (cache_src[i] == caller_qn || strcmp(cache_src[i], caller_qn) == 0) {
            return cache_dst[i];
        }
    }
    const char *dup = cbm_arena_strdup(dst_arena, caller_qn);
    if (!dup) {
        return NULL;
    }
    int slot = *cache_n < 4 ? (*cache_n)++ : 3;
    for (int i = slot; i > 0; i--) {
        cache_src[i] = cache_src[i - 1];
        cache_dst[i] = cache_dst[i - 1];
    }
    cache_src[0] = caller_qn;
    cache_dst[0] = dup;
    return dup;
}

/* Copy resolved calls from a per-file scratch arena (`src_arena`) into the
 * caller's longer-lived arena. Static literal `strategy`/`reason` strings stay
 * zero-copy, `caller_qn` is copied once per function, and `dst->items` is
 * exact-sized when `dst` starts empty. */
static void rust_copy_resolved_calls(CBMArena *arena, const CBMArena *src_arena,
                                     const CBMResolvedCallArray *src, CBMResolvedCallArray *dst) {
    if (!arena || !src || !dst || src->count <= 0) {
        return;
    }
    const char *caller_src[4] = {0};
    const char *caller_dst[4] = {0};
    int caller_n = 0;
    if (!dst->items && dst->count == 0) {
        CBMResolvedCall *items =
            (CBMResolvedCall *)cbm_arena_alloc(arena, (size_t)src->count * sizeof(CBMResolvedCall));
        if (!items) {
            return;
        }
        dst->items = items;
        dst->cap = src->count;
        dst->count = src->count;
        for (int j = 0; j < src->count; j++) {
            const CBMResolvedCall *s = &src->items[j];
            CBMResolvedCall *d = &dst->items[j];
            memset(d, 0, sizeof(*d));
            d->caller_qn =
                rust_copy_caller_qn(arena, s->caller_qn, caller_src, caller_dst, &caller_n);
            d->callee_qn = s->callee_qn ? cbm_arena_strdup(arena, s->callee_qn) : NULL;
            d->strategy = rust_copy_if_owned(arena, src_arena, s->strategy);
            d->confidence = s->confidence;
            d->reason = rust_copy_if_owned(arena, src_arena, s->reason);
            d->kind = s->kind;
            d->site_start_byte = s->site_start_byte;
            d->site_end_byte = s->site_end_byte;
            d->source_origin = s->source_origin;
            d->callee_sig = s->callee_sig ? cbm_arena_strdup(arena, s->callee_sig) : NULL;
        }
        return;
    }
    for (int j = 0; j < src->count; j++) {
        const CBMResolvedCall *s = &src->items[j];
        CBMResolvedCall copy = {
            .caller_qn =
                rust_copy_caller_qn(arena, s->caller_qn, caller_src, caller_dst, &caller_n),
            .callee_qn = s->callee_qn ? cbm_arena_strdup(arena, s->callee_qn) : NULL,
            .strategy = rust_copy_if_owned(arena, src_arena, s->strategy),
            .confidence = s->confidence,
            .reason = rust_copy_if_owned(arena, src_arena, s->reason),
            .kind = s->kind,
            .site_start_byte = s->site_start_byte,
            .site_end_byte = s->site_end_byte,
            .source_origin = s->source_origin,
            .callee_sig = s->callee_sig ? cbm_arena_strdup(arena, s->callee_sig) : NULL,
        };
        cbm_resolvedcall_push(dst, arena, copy);
    }
}

/* Build the registry from the per-file `result->defs`, `result->impl_traits`,
 * and the shared sealed Rust prelude seed. Temporary build tables (`type_idx`,
 * `trait_names`, tail memo, normalized trait keys) live in `build_scratch`. */
static void rust_build_local_registry_with_scratch(CBMArena *arena, CBMArena *build_scratch,
                                                   CBMTypeRegistry *reg, CBMFileResult *result,
                                                   const char *module_qn, TSNode root,
                                                   const char *source) {

    cbm_registry_init(reg, arena);
    rust_registry_with_stdlib(reg, arena);
    reg->tail_arena = build_scratch;

    /* Phase A1: register all type containers first. Trait provenance on a
     * later method can then be canonicalized without declaration-order or
     * leaf-first guesses. */
    CBMIdxMemo type_idx = {0};
    for (int i = 0; i < reg->type_count; i++) {
        if (reg->types[i].qualified_name) {
            cbm_idxmemo_put_if_absent(&type_idx, build_scratch, reg->types[i].qualified_name, i);
        }
    }
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name || !cbm_label_is_type_like(d->label)) {
            continue;
        }
        CBMRegisteredType rt;
        memset(&rt, 0, sizeof(rt));
        rt.qualified_name = d->qualified_name;
        rt.short_name = d->name;
        rt.is_interface = (strcmp(d->label, "Interface") == 0 || strcmp(d->label, "Trait") == 0);
        cbm_registry_add_type(reg, rt);
        cbm_idxmemo_put_if_absent(&type_idx, build_scratch, rt.qualified_name, reg->type_count - 1);
    }
    RustTraitNameIndex trait_names;
    rust_trait_name_index_build(&trait_names, build_scratch, reg);

    /* Phase A2: register every Function/Method definition. */
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name)
            continue;

        if (d->label && (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0)) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name;
            rf.short_name = d->name;
            rf.min_params = -1;
            if (d->is_abstract) {
                rf.flags |= CBM_FUNC_FLAG_RUST_ABSTRACT;
            }
            if (d->impl_trait) {
                rf.flags |= CBM_FUNC_FLAG_RUST_TRAIT_IMPL;
                rf.impl_trait_qn = rust_canonical_impl_trait(build_scratch, &trait_names,
                                                             d->impl_trait, module_qn);
                rf.impl_trait_leaf = rust_impl_trait_leaf(arena, build_scratch, &trait_names,
                                                          rf.impl_trait_qn, d->impl_trait);
            }

            /* Build FUNC sig from return_types / param_types. */
            const char *self_qn =
                (strcmp(d->label, "Method") == 0 && d->parent_class) ? d->parent_class : NULL;
            const CBMType **ret_types = NULL;
            if (d->return_types) {
                int count = 0;
                while (d->return_types[count])
                    count++;
                if (count > 0) {
                    ret_types = (const CBMType **)cbm_arena_alloc(
                        arena, (count + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < count; j++) {
                        ret_types[j] =
                            rust_parse_return_type_text(arena, d->return_types[j], module_qn);
                        ret_types[j] = rust_substitute_self(arena, ret_types[j], self_qn);
                    }
                    ret_types[count] = NULL;
                }
            } else if (d->return_type && d->return_type[0]) {
                ret_types = (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                ret_types[0] = rust_parse_return_type_text(arena, d->return_type, module_qn);
                ret_types[0] = rust_substitute_self(arena, ret_types[0], self_qn);
                ret_types[1] = NULL;
            }
            const CBMType **param_types = NULL;
            const char **param_names = d->param_names;
            if (d->signature_param_types || d->signature_param_count > 0) {
                RustSignatureParamParserContext parser_ctx = {.module_qn = module_qn};
                param_types = cbm_type_materialize_signature_params(
                    arena, d->signature_param_types, d->signature_param_count,
                    rust_signature_param_type_adapter, &parser_ctx);
                param_names = NULL;
            } else if (d->param_types) {
                int count = 0;
                while (d->param_types[count])
                    count++;
                if (count > 0) {
                    param_types = (const CBMType **)cbm_arena_alloc(
                        arena, (count + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < count; j++) {
                        param_types[j] =
                            rust_parse_return_type_text(arena, d->param_types[j], module_qn);
                    }
                    param_types[count] = NULL;
                }
            }
            rf.signature = cbm_type_func(arena, param_names, param_types, ret_types);

            if (strcmp(d->label, "Method") == 0 && d->parent_class) {
                rf.receiver_type = d->parent_class;
                if (cbm_idxmemo_get(&type_idx, rf.receiver_type) < 0 &&
                    (!reg->fallback ||
                     !cbm_registry_lookup_type(reg->fallback, rf.receiver_type))) {
                    CBMRegisteredType auto_t;
                    memset(&auto_t, 0, sizeof(auto_t));
                    auto_t.qualified_name = rf.receiver_type;
                    const char *dot = strrchr(rf.receiver_type, '.');
                    auto_t.short_name = dot ? cbm_arena_strdup(arena, dot + 1) : rf.receiver_type;
                    cbm_registry_add_type(reg, auto_t);
                    cbm_idxmemo_put_if_absent(&type_idx, build_scratch, auto_t.qualified_name,
                                              reg->type_count - 1);
                }
            }

            cbm_registry_add_func(reg, rf);
        }
    }

    /* Phase B: walk the AST to extract struct fields + record `impl Trait
     * for Type` linkage as embedded types. Collect only top-level `use`
     * declarations (never `#[cfg(test)] mod tests`) and keep only entries that
     * name a registered seed type in `reg->fallback` (e.g. `reqwest.Client`,
     * `std.path.PathBuf`). Filtering the use map itself ensures every type
     * name at any nesting depth (including template arguments like
     * `Option<HashMap<..>>` or `Option<Arc<Inner>>` over project re-exports)
     * is checked, rather than only the outer type name. */
    if (!ts_node_is_null(root)) {
        RustLSPContext tmp;
        memset(&tmp, 0, sizeof(tmp));
        tmp.arena = arena;
        tmp.source = source;
        tmp.source_len = (int)strlen(source);
        tmp.registry = reg;
        tmp.module_qn = module_qn;

        uint32_t nc = ts_node_child_count(root);
        if (reg->fallback) {
            RustLSPContext raw_uses;
            memset(&raw_uses, 0, sizeof(raw_uses));
            raw_uses.arena = build_scratch;
            raw_uses.source = source;
            raw_uses.source_len = tmp.source_len;
            raw_uses.registry = reg;
            raw_uses.module_qn = module_qn;

            for (uint32_t i = 0; i < nc; i++) {
                TSNode top = ts_node_child(root, i);
                if (!ts_node_is_null(top) && strcmp(ts_node_type(top), "use_declaration") == 0) {
                    rust_collect_uses(&raw_uses, top);
                }
            }
            for (int ui = 0; ui < raw_uses.use_count; ui++) {
                const char *local_name = raw_uses.use_local_names[ui];
                const char *mod_path = raw_uses.use_module_paths[ui];
                if (!local_name || !local_name[0] || !mod_path || !mod_path[0]) {
                    continue;
                }
                const char *qn = convert_path_to_qn(build_scratch, mod_path);
                if (qn && qn[0] && cbm_registry_lookup_type(reg->fallback, qn)) {
                    rust_lsp_add_use(&tmp, local_name, mod_path);
                }
            }
        }

        for (uint32_t i = 0; i < nc; i++) {
            TSNode top = ts_node_child(root, i);
            if (ts_node_is_null(top))
                continue;
            const char *tk = ts_node_type(top);

            if (strcmp(tk, "struct_item") == 0) {
                TSNode name_node = ts_node_child_by_field_name(top, "name", 4);
                TSNode body = ts_node_child_by_field_name(top, "body", 4);
                if (ts_node_is_null(name_node) || ts_node_is_null(body))
                    continue;
                char *tn = cbm_node_text(arena, name_node, source);
                if (!tn || !tn[0])
                    continue;
                const char *type_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, tn);

                /* Iterate field_declaration_list / ordered_field_declaration_list. */
                if (strcmp(ts_node_type(body), "field_declaration_list") == 0) {
                    uint32_t fc = ts_node_named_child_count(body);
                    const char *fld_names[64];
                    const CBMType *fld_types[64];
                    int fld_count = 0;
                    for (uint32_t j = 0; j < fc && fld_count < 63; j++) {
                        TSNode fd = ts_node_named_child(body, j);
                        if (strcmp(ts_node_type(fd), "field_declaration") != 0)
                            continue;
                        TSNode fn = ts_node_child_by_field_name(fd, "name", 4);
                        TSNode ft = ts_node_child_by_field_name(fd, "type", 4);
                        char *fname = cbm_node_text(arena, fn, source);
                        if (!fname)
                            continue;
                        const CBMType *ft_t = rust_parse_type_node(&tmp, ft);
                        fld_names[fld_count] = fname;
                        fld_types[fld_count] = ft_t;
                        fld_count++;
                    }
                    if (fld_count > 0) {
                        /* The type's first registration (type_idx); the loop starts there. */
                        CBM_LSP_WORK(1);
                        int first = cbm_idxmemo_get(&type_idx, type_qn);
                        for (int ti = first >= 0 ? first : reg->type_count; ti < reg->type_count;
                             ti++) {
                            if (reg->types[ti].qualified_name &&
                                strcmp(reg->types[ti].qualified_name, type_qn) == 0) {
                                const char **names = (const char **)cbm_arena_alloc(
                                    arena, (fld_count + 1) * sizeof(const char *));
                                const CBMType **types = (const CBMType **)cbm_arena_alloc(
                                    arena, (fld_count + 1) * sizeof(const CBMType *));
                                for (int fi = 0; fi < fld_count; fi++) {
                                    names[fi] = fld_names[fi];
                                    types[fi] = fld_types[fi];
                                }
                                names[fld_count] = NULL;
                                types[fld_count] = NULL;
                                reg->types[ti].field_names = names;
                                reg->types[ti].field_types = types;
                                break;
                            }
                        }
                    }
                }
            }

            if (strcmp(tk, "trait_item") == 0) {
                TSNode name_node = ts_node_child_by_field_name(top, "name", 4);
                TSNode body = ts_node_child_by_field_name(top, "body", 4);
                if (ts_node_is_null(name_node))
                    continue;
                char *tn = cbm_node_text(arena, name_node, source);
                if (!tn || !tn[0])
                    continue;
                const char *trait_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, tn);

                /* Mark as interface and collect method names: the trait's first
                 * registration (type_idx); the loop starts there. */
                CBM_LSP_WORK(1);
                int first = cbm_idxmemo_get(&type_idx, trait_qn);
                for (int ti = first >= 0 ? first : reg->type_count; ti < reg->type_count; ti++) {
                    if (!reg->types[ti].qualified_name)
                        continue;
                    if (strcmp(reg->types[ti].qualified_name, trait_qn) == 0) {
                        reg->types[ti].is_interface = true;
                        if (!ts_node_is_null(body)) {
                            const char *methods[64];
                            int mc = 0;
                            uint32_t bc = ts_node_named_child_count(body);
                            for (uint32_t j = 0; j < bc && mc < 63; j++) {
                                TSNode item = ts_node_named_child(body, j);
                                const char *ik = ts_node_type(item);
                                if (strcmp(ik, "function_item") != 0 &&
                                    strcmp(ik, "function_signature_item") != 0)
                                    continue;
                                TSNode mn = ts_node_child_by_field_name(item, "name", 4);
                                if (ts_node_is_null(mn))
                                    continue;
                                char *mname = cbm_node_text(arena, mn, source);
                                if (mname)
                                    methods[mc++] = mname;
                            }
                            if (mc > 0) {
                                const char **arr = (const char **)cbm_arena_alloc(
                                    arena, (mc + 1) * sizeof(const char *));
                                for (int mi = 0; mi < mc; mi++)
                                    arr[mi] = methods[mi];
                                arr[mc] = NULL;
                                reg->types[ti].method_names = arr;
                            }
                        }
                        break;
                    }
                }
            }
        }
    }

    /* Phase B1: walk top-level free `function_item`s to harvest their
     * return types into the registry — `extract_defs` does not fill
     * `return_type` for Rust free functions either, so a let-binding
     * like `let v = pair();` would otherwise know nothing about pair's
     * return tuple. */
    if (!ts_node_is_null(root)) {
        RustLSPContext tmp;
        memset(&tmp, 0, sizeof(tmp));
        tmp.arena = arena;
        tmp.source = source;
        tmp.source_len = (int)strlen(source);
        tmp.registry = reg;
        tmp.module_qn = module_qn;

        /* The first free function of each QN; the patch loop starts there. */
        RustFirstRows free_rows;
        rust_first_rows_init(&free_rows);
        for (int k = 0; k < reg->func_count; k++) {
            if (reg->funcs[k].qualified_name && !reg->funcs[k].receiver_type)
                rust_first_rows_put(&free_rows, reg->funcs[k].qualified_name, k);
        }
        uint32_t rnc = ts_node_child_count(root);
        for (uint32_t i = 0; i < rnc; i++) {
            TSNode top = ts_node_child(root, i);
            if (ts_node_is_null(top) || strcmp(ts_node_type(top), "function_item") != 0)
                continue;
            TSNode mn = ts_node_child_by_field_name(top, "name", 4);
            TSNode rtn = ts_node_child_by_field_name(top, "return_type", 11);
            if (ts_node_is_null(mn) || ts_node_is_null(rtn))
                continue;
            char *fname = cbm_node_text(arena, mn, source);
            if (!fname)
                continue;
            const CBMType *ret = rust_parse_type_node(&tmp, rtn);
            const char *fn_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, fname);
            for (int k = rust_first_rows_start(&free_rows, fn_qn, reg->func_count);
                 k < reg->func_count; k++) {
                CBMRegisteredFunc *rf = &reg->funcs[k];
                if (!rf->qualified_name)
                    continue;
                if (rf->receiver_type)
                    continue; /* free fns only */
                if (strcmp(rf->qualified_name, fn_qn) != 0)
                    continue;
                const CBMType **ret_arr =
                    (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                ret_arr[0] = ret;
                ret_arr[1] = NULL;
                rf->signature = cbm_type_func_replace_returns(arena, rf->signature, ret_arr);
                break;
            }
        }
        rust_first_rows_destroy(&free_rows);
    }

    /* Phase A2: derive-macro synthesis.
     *
     * Real Rust code is saturated with `#[derive(Clone, Debug, …)]`.
     * Without expanding proc-macros we can still synthesize the trait
     * impl footprint that each well-known derive generates, so calls
     * like `x.clone()` / `format!("{:?}", x)` / `MyT::default()` on the
     * derived type actually resolve.
     *
     * We only synthesize the curated, high-frequency derives — anything
     * unknown is left alone (per the FOLLOWUP doc's "no false edge"
     * policy). Each synthesized impl:
     *   - registers a method (or static fn for `default`/`parse`) on
     *     the receiver type with the right short name and return type;
     *   - appends the trait's QN to the receiver's `embedded_types` so
     *     trait dispatch via `resolve_trait_method` walks it.
     */
    {
        /* Curated derive → (trait QN, [methods with sig sketch]) table. */
        struct DeriveMethod {
            const char *short_name;
            const char *return_type; /* QN or NULL for unknown */
            bool is_static;          /* no `self` (e.g. `default`, `parse`) */
        };
        struct DeriveImpl {
            const char *derive_name;
            const char *trait_qn;
            struct DeriveMethod methods[4]; /* NULL-terminated by empty short_name */
        };
        static const struct DeriveImpl derives[] = {
            {"Clone", "core.clone.Clone", {{"clone", NULL, false}, {NULL, NULL, false}}},
            {"Copy", "core.marker.Copy", {{NULL, NULL, false}}}, /* marker — no methods */
            {"Debug", "core.fmt.Debug", {{"fmt", NULL, false}, {NULL, NULL, false}}},
            {"Display", "core.fmt.Display", {{"fmt", NULL, false}, {NULL, NULL, false}}},
            {"Default", "core.default.Default", {{"default", NULL, true}, {NULL, NULL, false}}},
            {"PartialEq",
             "core.cmp.PartialEq",
             {{"eq", "bool", false}, {"ne", "bool", false}, {NULL, NULL, false}}},
            {"Eq", "core.cmp.Eq", {{NULL, NULL, false}}}, /* marker only */
            {"PartialOrd",
             "core.cmp.PartialOrd",
             {{"partial_cmp", NULL, false},
              {"lt", "bool", false},
              {"le", "bool", false},
              {NULL, NULL, false}}},
            {"Ord", "core.cmp.Ord", {{"cmp", NULL, false}, {NULL, NULL, false}}},
            {"Hash", "core.hash.Hash", {{"hash", "()", false}, {NULL, NULL, false}}},
            {"Send", "core.marker.Send", {{NULL, NULL, false}}},
            {"Sync", "core.marker.Sync", {{NULL, NULL, false}}},
            /* serde — extremely common. */
            {"Serialize", "serde.Serialize", {{"serialize", NULL, false}, {NULL, NULL, false}}},
            {"Deserialize",
             "serde.Deserialize",
             {{"deserialize", NULL, true}, {NULL, NULL, false}}},
            /* clap derive — synthesizes the Parser interface. */
            {"Parser",
             "clap.Parser",
             {{"parse", NULL, true},
              {"try_parse", NULL, true},
              {"parse_from", NULL, true},
              {"try_parse_from", NULL, true}}},
            {"Args", "clap.Args", {{NULL, NULL, false}}},
            {"Subcommand", "clap.Subcommand", {{NULL, NULL, false}}},
            {"ValueEnum", "clap.ValueEnum", {{NULL, NULL, false}}},
            /* thiserror — adds the Error impl. */
            {"Error", "core.error.Error", {{NULL, NULL, false}}},
        };
        const int derive_count = (int)(sizeof(derives) / sizeof(derives[0]));

        for (int i = 0; i < result->defs.count; i++) {
            CBMDefinition *d = &result->defs.items[i];
            if (!d->qualified_name || !d->name)
                continue;
            /* `#[derive(...)]` rides on type-like defs — most often a struct or
             * enum (now labelled "Struct"/"Enum"), also type aliases. Accept the
             * whole type-like set so a derive on a struct is not dropped. */
            if (!cbm_label_is_type_like(d->label))
                continue;
            if (!d->decorators)
                continue;

            /* Scan decorator strings for `#[derive(...)]`. */
            for (int di = 0; d->decorators[di]; di++) {
                const char *dec = d->decorators[di];
                const char *p = strstr(dec, "derive");
                if (!p)
                    continue;
                const char *lparen = strchr(p, '(');
                if (!lparen)
                    continue;
                const char *rparen = strchr(lparen, ')');
                if (!rparen)
                    continue;
                /* Now walk between the parens, splitting on comma. */
                const char *q = lparen + 1;
                while (q < rparen) {
                    while (q < rparen && (*q == ' ' || *q == ','))
                        q++;
                    /* Find the end of the identifier (may be qualified
                     * like `serde::Serialize`). We grab the trailing
                     * segment as the derive name. */
                    const char *tok_start = q;
                    while (q < rparen && *q != ',' && *q != ' ')
                        q++;
                    if (q == tok_start)
                        break;
                    /* Trailing-segment after the last `::`. */
                    const char *short_start = tok_start;
                    for (const char *r = tok_start; r < q - 1; r++) {
                        if (r[0] == ':' && r[1] == ':')
                            short_start = r + 2;
                    }
                    size_t name_len = (size_t)(q - short_start);
                    if (name_len == 0 || name_len > 64)
                        continue;
                    /* Look up in curated table. */
                    for (int di2 = 0; di2 < derive_count; di2++) {
                        const struct DeriveImpl *di_entry = &derives[di2];
                        size_t entry_len = strlen(di_entry->derive_name);
                        if (entry_len != name_len)
                            continue;
                        if (strncmp(di_entry->derive_name, short_start, name_len) != 0)
                            continue;

                        /* Found a matching curated derive. Register the
                         * trait QN as an embedded_type on the receiver
                         * AND synthesize the method entries. */
                        CBMRegisteredType *rt = NULL;
                        CBM_LSP_WORK(1);
                        int first = cbm_idxmemo_get(&type_idx, d->qualified_name);
                        for (int ti = first >= 0 ? first : reg->type_count; ti < reg->type_count;
                             ti++) {
                            if (reg->types[ti].qualified_name &&
                                strcmp(reg->types[ti].qualified_name, d->qualified_name) == 0) {
                                rt = &reg->types[ti];
                                break;
                            }
                        }
                        if (!rt)
                            break;

                        /* Append trait QN to embedded_types. */
                        int existing = 0;
                        if (rt->embedded_types) {
                            while (rt->embedded_types[existing])
                                existing++;
                        }
                        const char **new_arr = (const char **)cbm_arena_alloc(
                            arena, (existing + 2) * sizeof(const char *));
                        for (int k = 0; k < existing; k++) {
                            new_arr[k] = rt->embedded_types[k];
                        }
                        new_arr[existing] = di_entry->trait_qn;
                        new_arr[existing + 1] = NULL;
                        rt->embedded_types = new_arr;

                        /* Synthesize methods. Bound `mi < 4` BEFORE dereferencing
                         * methods[mi] so we never read methods[4] (OOB). */
                        for (int mi = 0; mi < 4 && di_entry->methods[mi].short_name; mi++) {
                            const struct DeriveMethod *dm = &di_entry->methods[mi];
                            CBMRegisteredFunc rf;
                            memset(&rf, 0, sizeof(rf));
                            rf.short_name = dm->short_name;
                            rf.qualified_name = cbm_arena_sprintf(arena, "%s.%s", d->qualified_name,
                                                                  dm->short_name);
                            /* Static methods (default/parse) have no
                             * receiver; method calls treat them as
                             * static path lookups via UFCS. */
                            rf.receiver_type = d->qualified_name;
                            rf.min_params = -1;
                            rf.flags |= CBM_FUNC_FLAG_RUST_TRAIT_IMPL;
                            rf.impl_trait_qn = di_entry->trait_qn;
                            const CBMType *ret_t = cbm_type_unknown();
                            if (dm->return_type) {
                                if (strcmp(dm->return_type, "bool") == 0) {
                                    ret_t = cbm_type_builtin(arena, "bool");
                                } else if (strcmp(dm->return_type, "()") == 0) {
                                    ret_t = cbm_type_builtin(arena, "()");
                                }
                            } else if (dm->is_static) {
                                /* `default()`, `parse()` return Self. */
                                ret_t = cbm_type_named(arena, d->qualified_name);
                            }
                            const CBMType **ra = (const CBMType **)cbm_arena_alloc(
                                arena, 2 * sizeof(const CBMType *));
                            ra[0] = ret_t;
                            ra[1] = NULL;
                            rf.signature = cbm_type_func(arena, NULL, NULL, ra);
                            cbm_registry_add_func(reg, rf);
                        }
                        break;
                    }
                }
            }
        }
    }

    /* Phase B2: walk impl bodies to harvest each method's return type
     * from the AST. The unified `extract_defs` extractor does not fill
     * `return_type` for Rust impl methods, so without this pass our
     * registered functions have no return-type signature and chained
     * method calls (`File::open().read()`) break. */
    if (!ts_node_is_null(root)) {
        /* The first function of each receiver and name; the patch loop starts there. */
        RustFirstRows method_rows;
        rust_first_rows_init(&method_rows);
        for (int k = 0; k < reg->func_count; k++) {
            const CBMRegisteredFunc *rf = &reg->funcs[k];
            if (rf->receiver_type && rf->short_name)
                rust_first_rows_put(
                    &method_rows, rust_method_key(&method_rows, rf->receiver_type, rf->short_name),
                    k);
        }
        uint32_t rnc = ts_node_child_count(root);
        for (uint32_t i = 0; i < rnc; i++) {
            TSNode top = ts_node_child(root, i);
            if (ts_node_is_null(top) || strcmp(ts_node_type(top), "impl_item") != 0)
                continue;
            TSNode type_node = ts_node_child_by_field_name(top, "type", 4);
            TSNode body = ts_node_child_by_field_name(top, "body", 4);
            if (ts_node_is_null(type_node) || ts_node_is_null(body))
                continue;
            char *type_name = cbm_node_text(arena, type_node, source);
            rust_strip_impl_type_args(type_name);
            if (!type_name || !type_name[0])
                continue;
            const char *type_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, type_name);

            RustLSPContext tmp;
            memset(&tmp, 0, sizeof(tmp));
            tmp.arena = arena;
            tmp.source = source;
            tmp.source_len = (int)strlen(source);
            tmp.registry = reg;
            tmp.module_qn = module_qn;
            tmp.self_type_qn = type_qn;

            uint32_t bnc = ts_node_child_count(body);
            for (uint32_t j = 0; j < bnc; j++) {
                TSNode item = ts_node_child(body, j);
                if (ts_node_is_null(item) || !ts_node_is_named(item))
                    continue;
                if (strcmp(ts_node_type(item), "function_item") != 0)
                    continue;
                TSNode mn = ts_node_child_by_field_name(item, "name", 4);
                TSNode rtn = ts_node_child_by_field_name(item, "return_type", 11);
                if (ts_node_is_null(mn) || ts_node_is_null(rtn))
                    continue;
                char *mname = cbm_node_text(arena, mn, source);
                if (!mname)
                    continue;
                const CBMType *ret = rust_parse_type_node(&tmp, rtn);
                /* Substitute Self -> receiver type so chains work. */
                if (ret && ret->kind == CBM_TYPE_NAMED &&
                    strcmp(ret->data.named.qualified_name, "Self") == 0) {
                    ret = cbm_type_named(arena, type_qn);
                }
                /* Patch the registered function's signature. */
                const char *key = type_qn ? rust_method_key(&method_rows, type_qn, mname) : NULL;
                for (int k = rust_first_rows_start(&method_rows, key, reg->func_count);
                     k < reg->func_count; k++) {
                    CBMRegisteredFunc *rf = &reg->funcs[k];
                    if (!rf->receiver_type || !rf->short_name)
                        continue;
                    if (strcmp(rf->receiver_type, type_qn) != 0)
                        continue;
                    if (strcmp(rf->short_name, mname) != 0)
                        continue;
                    const CBMType **ret_arr =
                        (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                    ret_arr[0] = ret;
                    ret_arr[1] = NULL;
                    rf->signature = cbm_type_func_replace_returns(arena, rf->signature, ret_arr);
                    break;
                }
            }
        }
        rust_first_rows_destroy(&method_rows);
    }

    /* Phase C: encode `impl Trait for Type` as `embedded_types` on the
     * receiver type so trait dispatch can find them. */
    for (int i = 0; i < result->impl_traits.count; i++) {
        CBMImplTrait *it = &result->impl_traits.items[i];
        if (!it->struct_name || !it->trait_name)
            continue;
        const char *recv_qn = it->struct_qn
                                  ? it->struct_qn
                                  : cbm_arena_sprintf(arena, "%s.%s", module_qn, it->struct_name);
        const char *trait_qn =
            rust_canonical_impl_trait(build_scratch, &trait_names, it->trait_name, module_qn);
        if (!trait_qn) {
            continue;
        }
        CBMRegisteredType *rt =
            rust_ensure_mutable_type(arena, build_scratch, reg, &type_idx, recv_qn, false);
        if (rt) {
            rust_registered_type_add_embedded(arena, rt, trait_qn);
        }
    }

    reg->tail_arena = NULL;
    memset(&reg->func_tail, 0, sizeof(reg->func_tail));
    memset(&reg->type_tail, 0, sizeof(reg->type_tail));
}

void cbm_rust_build_local_registry(CBMArena *arena, CBMTypeRegistry *reg, CBMFileResult *result,
                                   const char *module_qn, TSNode root, const char *source) {
    if (!reg) {
        return;
    }
    CBMArena build_scratch;
    cbm_arena_init_lazy(&build_scratch, RUST_FIRST_ROWS_BLOCK);
    CBMTypeRegistry local_reg;
    rust_build_local_registry_with_scratch(arena, &build_scratch, &local_reg, result, module_qn,
                                           root, source);
    cbm_arena_destroy(&build_scratch);
    *reg = local_reg;
}

void cbm_run_rust_lsp_with_manifest(CBMArena *arena, CBMFileResult *result, const char *source,
                                    int source_len, TSNode root,
                                    const struct CBMCargoManifest *manifest) {
    if (!arena || !result || !source)
        return;
    const char *module_qn = result->module_qn ? result->module_qn : "rust";

    /* Run local registry construction, hash indexing, and the AST walk in a
     * per-call scratch arena so only emitted resolved calls and synthetic
     * calls are retained in the caller's longer-lived result arena. */
    CBMArena work_arena;
    cbm_arena_init(&work_arena);

    CBMTypeRegistry reg;
    cbm_rust_build_local_registry(&work_arena, &reg, result, module_qn, root, source);
    cbm_registry_finalize(&reg);
    reg.read_only = true;

    CBMResolvedCallArray local_resolved;
    memset(&local_resolved, 0, sizeof(local_resolved));

    RustLSPContext ctx;
    rust_lsp_init(&ctx, &work_arena, source, source_len, &reg, module_qn, &local_resolved);
    ctx.cargo_manifest = manifest;
    /* Let the resolver inject synthetic syntactic calls for operator/macro
     * desugaring so those recovered calls reach the CALLS-edge pipeline. */
    ctx.syn_calls = &result->calls;
    ctx.syn_calls_arena = arena;

    rust_collect_uses(&ctx, root);
    /* Bridge any extracted CBMImports the unified extractor saw. */
    for (int i = 0; i < result->imports.count; i++) {
        CBMImport *imp = &result->imports.items[i];
        if (imp->local_name && imp->module_path) {
            rust_lsp_add_use(&ctx, imp->local_name, imp->module_path);
        }
    }

    rust_lsp_process_file(&ctx, root);
    result->open_member_names = result->open_member_names || ctx.open_member_names;
    rust_copy_resolved_calls(arena, &work_arena, &local_resolved, &result->resolved_calls);
    cbm_arena_destroy(&work_arena);
}

void cbm_run_rust_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                      TSNode root) {
    cbm_run_rust_lsp_with_manifest(arena, result, source, source_len, root, NULL);
}

/* ════════════════════════════════════════════════════════════════════
 * 12. Cross-file + batch
 * ════════════════════════════════════════════════════════════════════ */

extern const TSLanguage *tree_sitter_rust(void);

static void rust_cross_struct_fields(CBMArena *arena, CBMRegisteredType *type, const char *fields,
                                     const char *module_qn) {
    if (!fields || !*fields) {
        return;
    }
    size_t capacity = 2;
    for (const char *p = fields; *p; p++) {
        capacity += *p == '|';
    }
    const char **names = cbm_arena_alloc(arena, capacity * sizeof(*names));
    const CBMType **types = cbm_arena_alloc(arena, capacity * sizeof(*types));
    if (!names || !types) {
        return;
    }
    size_t count = 0;
    for (const char *p = fields; *p;) {
        size_t length = strcspn(p, "|");
        const char *colon = memchr(p, ':', length);
        if (colon && colon > p && colon + 1 < p + length) {
            names[count] = cbm_arena_strndup(arena, p, (size_t)(colon - p));
            const char *text =
                cbm_arena_strndup(arena, colon + 1, (size_t)(p + length - colon - 1));
            if (!names[count] || !text) {
                return;
            }
            types[count++] = rust_parse_return_type_text(arena, text, module_qn);
        }
        p += length;
        p += *p == '|';
    }
    names[count] = NULL;
    types[count] = NULL;
    type->field_names = names;
    type->field_types = types;
}

/* Populate + finalize a Rust cross-file type registry from `defs`. Shared by the
 * per-file resolver (cbm_run_rust_lsp_cross_with_manifest) and the build-once shared
 * registry (cbm_rust_build_cross_registry) so both produce a byte-identical registry.
 * `module_qn` is ONLY the fallback used to qualify a def's return type when that def
 * carries no def_module_qn; pass NULL for the shared build (all_defs always carry
 * def_module_qn — verified: 0 NULL across the C + Rust kernel corpora). */
static void rust_populate_cross_registry(CBMTypeRegistry *reg, CBMArena *arena, CBMRustLSPDef *defs,
                                         int def_count, const char *module_qn) {
    cbm_registry_init(reg, arena);
    rust_registry_with_stdlib(reg, arena);

    /* Temporary build tables (`type_idx`, `trait_names`, normalized trait keys,
     * split return-type scratch) live in a lazy scratch arena destroyed before
     * finalize so the shared cross-file arena retains only registry payload. */
    CBMArena build_scratch;
    cbm_arena_init_lazy(&build_scratch, RUST_FIRST_ROWS_BLOCK);

    /* qn → (type index + 1), FIRST occurrence wins (mirrors the linear scans
     * this map replaces). Both in-loop registry probes below — the receiver
     * auto-registration check and the trait-linkage lookup — used to scan the
     * UNFINALIZED registry linearly (no buckets exist before finalize): the
     * checklist's lookup-in-registration-loop pattern. Invisible on small
     * per-file builds; on the shared all_defs build (~1.4M entries) those
     * scans were a constant ~63 s of the kernel run — and the sibling
     * null-filter files waited on the build once-guard for exactly that long,
     * which is why no resolution-side fix ever moved their wall time. Index,
     * not pointer, because reg->types reallocs as it grows. */
    CBMIdxMemo type_idx = {0};
    for (int ti = 0; ti < reg->type_count; ti++) {
        const char *qn = reg->types[ti].qualified_name;
        if (qn) {
            cbm_idxmemo_put_if_absent(&type_idx, &build_scratch, qn, ti);
        }
    }

    /* Register all type declarations before resolving raw impl-trait names.
     * This makes provenance independent of source/file ordering. */
    for (int i = 0; i < def_count; i++) {
        CBMRustLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label)
            continue;
        if (!cbm_label_is_type_like(d->label)) {
            continue;
        }
        CBMRegisteredType rt;
        memset(&rt, 0, sizeof(rt));
        rt.qualified_name = cbm_arena_strdup(arena, d->qualified_name);
        rt.short_name = cbm_arena_strdup(arena, d->short_name);
        rt.is_interface =
            d->is_interface || strcmp(d->label, "Trait") == 0 || strcmp(d->label, "Interface") == 0;
        rust_cross_struct_fields(arena, &rt, d->field_defs,
                                 d->def_module_qn ? d->def_module_qn : module_qn);
        cbm_registry_add_type(reg, rt);
        cbm_idxmemo_put_if_absent(&type_idx, &build_scratch, rt.qualified_name,
                                  reg->type_count - 1);
    }

    RustTraitNameIndex trait_names;
    rust_trait_name_index_build(&trait_names, &build_scratch, reg);

    /* Materialize independent impl relations first, including empty impls. */
    for (int i = 0; i < def_count; i++) {
        CBMRustLSPDef *d = &defs[i];
        if (!d->is_rust_impl_relation || !d->receiver_type || !d->trait_qn) {
            continue;
        }
        const char *def_mod = d->def_module_qn ? d->def_module_qn : module_qn;
        const char *trait_qn =
            rust_canonical_impl_trait(&build_scratch, &trait_names, d->trait_qn, def_mod);
        if (!trait_qn) {
            continue;
        }
        CBMRegisteredType *rt =
            rust_ensure_mutable_type(arena, &build_scratch, reg, &type_idx, d->receiver_type, true);
        if (rt) {
            rust_registered_type_add_embedded(arena, rt, trait_qn);
        }
    }

    for (int i = 0; i < def_count; i++) {
        CBMRustLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label || d->is_rust_impl_relation)
            continue;
        const char *def_mod = d->def_module_qn ? d->def_module_qn : module_qn;

        if (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = cbm_arena_strdup(arena, d->qualified_name);
            rf.short_name = cbm_arena_strdup(arena, d->short_name);
            rf.min_params = -1;
            if (d->is_abstract) {
                rf.flags |= CBM_FUNC_FLAG_RUST_ABSTRACT;
            }
            if (d->trait_qn && d->trait_qn[0]) {
                rf.flags |= CBM_FUNC_FLAG_RUST_TRAIT_IMPL;
                rf.impl_trait_qn =
                    rust_canonical_impl_trait(&build_scratch, &trait_names, d->trait_qn, def_mod);
                rf.impl_trait_leaf = rust_impl_trait_leaf(arena, &build_scratch, &trait_names,
                                                          rf.impl_trait_qn, d->trait_qn);
            }

            if (strcmp(d->label, "Function") == 0) {
                rf.type_param_names = rust_split_type_params(arena, d->type_params);
            }
            RustSignatureParamParserContext parser_ctx = {.module_qn = def_mod,
                                                          .type_params = rf.type_param_names};
            /* Build sig from return_types text. */
            const char *self_qn =
                (strcmp(d->label, "Method") == 0 && d->receiver_type && d->receiver_type[0])
                    ? d->receiver_type
                    : NULL;
            const CBMType **ret_types = NULL;
            if (d->return_types && d->return_types[0]) {
                int count = 1;
                for (const char *p = d->return_types; *p; p++) {
                    if (*p == '|')
                        count++;
                }
                ret_types =
                    (const CBMType **)cbm_arena_alloc(arena, (count + 1) * sizeof(const CBMType *));
                int idx = 0;
                char *buf = cbm_arena_strdup(&build_scratch, d->return_types);
                if (buf && ret_types) {
                    char *start = buf;
                    for (char *p = buf;; p++) {
                        if (*p == '|' || *p == '\0') {
                            char save = *p;
                            *p = '\0';
                            if (start[0]) {
                                ret_types[idx++] =
                                    parse_type_text_with_params(arena, start, &parser_ctx);
                                ret_types[idx - 1] =
                                    rust_substitute_self(arena, ret_types[idx - 1], self_qn);
                            }
                            if (save == '\0')
                                break;
                            start = p + 1;
                        }
                    }
                    ret_types[idx] = NULL;
                }
            }
            const CBMType **param_types = cbm_type_materialize_signature_params(
                arena, d->signature_param_types, d->signature_param_count,
                rust_signature_param_type_adapter, &parser_ctx);
            rf.signature = cbm_type_func(arena, NULL, param_types, ret_types);

            if (strcmp(d->label, "Method") == 0 && d->receiver_type && d->receiver_type[0]) {
                rf.receiver_type = cbm_arena_strdup(arena, d->receiver_type);
                if (rf.receiver_type && cbm_idxmemo_get(&type_idx, rf.receiver_type) < 0 &&
                    (!reg->fallback ||
                     !cbm_registry_lookup_type(reg->fallback, rf.receiver_type))) {
                    CBMRegisteredType auto_t;
                    memset(&auto_t, 0, sizeof(auto_t));
                    auto_t.qualified_name = rf.receiver_type;
                    const char *dot = strrchr(d->receiver_type, '.');
                    auto_t.short_name = dot ? cbm_arena_strdup(arena, dot + 1) : rf.receiver_type;
                    cbm_registry_add_type(reg, auto_t);
                    cbm_idxmemo_put_if_absent(&type_idx, &build_scratch, auto_t.qualified_name,
                                              reg->type_count - 1);
                }
            }

            cbm_registry_add_func(reg, rf);

            /* Method provenance also carries the type-level relation for
             * backwards-compatible direct CBMRustLSPDef callers. Production
             * extraction additionally emits an independent relation record. */
            if (rf.receiver_type && rf.impl_trait_qn) {
                CBMRegisteredType *rt = rust_ensure_mutable_type(arena, &build_scratch, reg,
                                                                 &type_idx, rf.receiver_type, true);
                if (rt) {
                    rust_registered_type_add_embedded(arena, rt, rf.impl_trait_qn);
                }
            }
        }
    }

    cbm_arena_destroy(&build_scratch);

    /* Finalise the cross-file registry now that all defs are added. */
    cbm_registry_finalize(reg);
}

/* The last segment of a path or QN, whichever separator it is written with
 * (`a::b::C`, `p.a.b.C`). */
static const char *rust_last_name(const char *path) {
    const char *last = path;
    for (const char *p = path; p && *p; p++) {
        if (*p == '.' || *p == ':') {
            last = p + 1;
        }
    }
    return last;
}

/* The pipeline's verified target of one import (the node its IMPORTS edge
 * names), for the local name the file's `use` binds.
 *
 * rust_collect_uses has stored that `use` as written ("crate::build::make").
 * A written path names no project definition until its head is resolved
 * against the crate, and the verified target is that resolution, so it takes
 * the written entry's place. It does so only when both end in the same name:
 * the edge then names the imported item itself, or the module of a module
 * import. An edge that fell back to the item's module or to its owner type
 * ends in another name and is left out; otherwise `use crate::a::T` with no
 * node for `T` would turn `T::new` into a function `new` of module `a`. A
 * local name the file's text does not bind is appended, as before. */
static void rust_lsp_bind_import(RustLSPContext *ctx, const char *local_name,
                                 const char *target_qn) {
    int row = cbm_name_rows_first(&ctx->use_rows, ctx->arena, ctx->use_local_names, ctx->use_count,
                                  local_name);
    if (row < 0) {
        rust_lsp_add_use(ctx, local_name, target_qn);
        return;
    }
    if (strcmp(rust_last_name(ctx->use_module_paths[row]), rust_last_name(target_qn)) == 0) {
        ctx->use_module_paths[row] = cbm_arena_strdup(ctx->arena, target_qn);
    }
}

/* Resolve one Rust file against an ALREADY-built (per-file or shared) registry. */
static void rust_resolve_against_registry(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, const CBMTypeRegistry *reg,
                                          const char **import_names, const char **import_qns,
                                          int import_count, TSNode root,
                                          const struct CBMCargoManifest *manifest,
                                          const CBMRustUses *uses, CBMResolvedCallArray *out,
                                          CBMCallArray *synthetic_calls) {
    RustLSPContext ctx;
    rust_lsp_init(&ctx, arena, source, source_len, reg, module_qn, out);
    ctx.cargo_manifest = manifest;
    ctx.uses = uses;
    ctx.syn_calls = synthetic_calls;
    rust_collect_uses(&ctx, root);
    for (int i = 0; i < import_count; i++) {
        if (import_names[i] && import_qns[i]) {
            rust_lsp_bind_import(&ctx, import_names[i], import_qns[i]);
        }
    }
    rust_lsp_process_file(&ctx, root);
}

/* Tier-2: build the Rust cross registry ONCE from all project defs, sealed
 * read-only, and shared across every Rust file's resolve (mirrors C/py/cs/ts).
 * Converts the pipeline's CBMLSPDef into CBMRustLSPDef inline (same field copy as
 * pass_lsp_cross.c's pxc_lspdefs_to_rust, including proven trait provenance).
 * module_qn=NULL is byte-identical because all_defs always carry def_module_qn.
 * all_defs is mixed-language: only Rust defs are registered, exactly like the
 * per-file conversion, so a Perl `new` or a C function can never become the
 * target of a Rust call (the Go builder filters the same way). */
CBMTypeRegistry *cbm_rust_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    if (!arena)
        return NULL;
    CBMTypeRegistry *reg = (CBMTypeRegistry *)cbm_arena_alloc(arena, sizeof(*reg));
    if (!reg)
        return NULL;
    CBMArena convert_scratch;
    cbm_arena_init_lazy(&convert_scratch, RUST_FIRST_ROWS_BLOCK);
    int rust_count = 0;
    for (int i = 0; i < def_count; i++) {
        if (defs[i].lang == CBM_LANG_RUST) {
            rust_count++;
        }
    }
    CBMRustLSPDef *rdefs = NULL;
    int n = 0;
    if (rust_count > 0) {
        rdefs = (CBMRustLSPDef *)cbm_arena_alloc(&convert_scratch,
                                                 (size_t)rust_count * sizeof(CBMRustLSPDef));
        if (!rdefs) {
            cbm_arena_destroy(&convert_scratch);
            return NULL;
        }
        for (int i = 0; i < def_count; i++) {
            if (defs[i].lang != CBM_LANG_RUST) {
                continue;
            }
            rdefs[n].qualified_name = defs[i].qualified_name;
            rdefs[n].short_name = defs[i].short_name;
            rdefs[n].label = defs[i].label;
            rdefs[n].receiver_type = defs[i].receiver_type;
            rdefs[n].def_module_qn = defs[i].def_module_qn;
            rdefs[n].return_types = defs[i].return_types;
            rdefs[n].embedded_types = defs[i].embedded_types;
            rdefs[n].field_defs = defs[i].field_defs;
            rdefs[n].method_names_str = defs[i].method_names_str;
            rdefs[n].signature_param_types = defs[i].signature_param_types;
            rdefs[n].signature_param_count = defs[i].signature_param_count;
            rdefs[n].type_params = defs[i].type_params;
            rdefs[n].trait_qn = defs[i].trait_qn;
            rdefs[n].is_interface = defs[i].is_interface;
            rdefs[n].is_rust_impl_relation = defs[i].is_rust_impl_relation;
            rdefs[n].is_abstract = defs[i].is_abstract;
            n++;
        }
    }
    rust_populate_cross_registry(reg, arena, n > 0 ? rdefs : NULL, n, /*module_qn=*/NULL);
    cbm_arena_destroy(&convert_scratch);
    reg->read_only = true; /* seal: shared Tier-2 registry is read-only during resolve */
    return reg;
}

/* Cross-file Rust resolve using a pre-built shared registry (Tier-2). Skips the
 * per-file registry build; just parse + resolve. Mirrors cbm_run_c_lsp_cross_with_registry. */
void cbm_run_rust_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, const CBMTypeRegistry *reg,
                                          const char **import_names, const char **import_qns,
                                          int import_count, TSTree *cached_tree,
                                          const struct CBMCargoManifest *manifest,
                                          CBMResolvedCallArray *out,
                                          CBMCallArray *synthetic_calls) {
    cbm_run_rust_lsp_cross_with_registry_uses(arena, source, source_len, module_qn, reg,
                                              import_names, import_qns, import_count, cached_tree,
                                              manifest, NULL, out, synthetic_calls);
}

void cbm_run_rust_lsp_cross_with_registry_uses(CBMArena *arena, const char *source, int source_len,
                                               const char *module_qn, const CBMTypeRegistry *reg,
                                               const char **import_names, const char **import_qns,
                                               int import_count, TSTree *cached_tree,
                                               const struct CBMCargoManifest *manifest,
                                               const CBMRustUses *uses, CBMResolvedCallArray *out,
                                               CBMCallArray *synthetic_calls) {
    if (!source || source_len <= 0 || !out || !reg)
        return;
    TSParser *parser = NULL;
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_rust());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        owns_tree = true;
        if (!tree) {
            ts_parser_delete(parser);
            return;
        }
    }
    TSNode root = ts_tree_root_node(tree);
    rust_resolve_against_registry(arena, source, source_len, module_qn, reg, import_names,
                                  import_qns, import_count, root, manifest, uses, out,
                                  synthetic_calls);
    if (owns_tree) {
        ts_tree_delete(tree);
        if (parser)
            ts_parser_delete(parser);
    }
}

void cbm_run_rust_lsp_cross_with_manifest(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, CBMRustLSPDef *defs, int def_count,
                                          const char **import_names, const char **import_qns,
                                          int import_count, TSTree *cached_tree,
                                          const struct CBMCargoManifest *manifest,
                                          CBMResolvedCallArray *out,
                                          CBMCallArray *synthetic_calls) {
    cbm_run_rust_lsp_cross_with_manifest_uses(arena, source, source_len, module_qn, defs, def_count,
                                              import_names, import_qns, import_count, cached_tree,
                                              manifest, NULL, out, synthetic_calls);
}

void cbm_run_rust_lsp_cross_with_manifest_uses(
    CBMArena *arena, const char *source, int source_len, const char *module_qn, CBMRustLSPDef *defs,
    int def_count, const char **import_names, const char **import_qns, int import_count,
    TSTree *cached_tree, const struct CBMCargoManifest *manifest, const CBMRustUses *uses,
    CBMResolvedCallArray *out, CBMCallArray *synthetic_calls) {
    if (!source || source_len <= 0 || !out)
        return;

    TSParser *parser = NULL;
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_rust());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        owns_tree = true;
        if (!tree) {
            ts_parser_delete(parser);
            return;
        }
    }
    TSNode root = ts_tree_root_node(tree);

    /* Build registry from cross-file defs + stdlib (per-file). */
    CBMTypeRegistry reg;
    rust_populate_cross_registry(&reg, arena, defs, def_count, module_qn);
    reg.read_only = true;

    rust_resolve_against_registry(arena, source, source_len, module_qn, &reg, import_names,
                                  import_qns, import_count, root, manifest, uses, out,
                                  synthetic_calls);

    if (owns_tree) {
        ts_tree_delete(tree);
        if (parser)
            ts_parser_delete(parser);
    }
}

/* Manifest-free entry point. Preserves the pre-existing signature used by
 * the unit tests (test_rust_lsp.c) and the batch wrapper — delegates to
 * the manifest-aware variant with a NULL manifest. */
void cbm_run_rust_lsp_cross(CBMArena *arena, const char *source, int source_len,
                            const char *module_qn, CBMRustLSPDef *defs, int def_count,
                            const char **import_names, const char **import_qns, int import_count,
                            TSTree *cached_tree, CBMResolvedCallArray *out) {
    cbm_run_rust_lsp_cross_with_manifest(arena, source, source_len, module_qn, defs, def_count,
                                         import_names, import_qns, import_count, cached_tree, NULL,
                                         out, NULL);
}

void cbm_batch_rust_lsp_cross(CBMArena *arena, CBMBatchRustLSPFile *files, int file_count,
                              CBMResolvedCallArray *out) {
    if (!files || file_count <= 0 || !out)
        return;

    for (int f = 0; f < file_count; f++) {
        CBMBatchRustLSPFile *file = &files[f];
        memset(&out[f], 0, sizeof(CBMResolvedCallArray));
        if (!file->source || file->source_len <= 0)
            continue;

        CBMArena file_arena;
        cbm_arena_init(&file_arena);

        CBMResolvedCallArray file_out;
        memset(&file_out, 0, sizeof(file_out));

        cbm_run_rust_lsp_cross(&file_arena, file->source, file->source_len, file->module_qn,
                               file->defs, file->def_count, file->import_names, file->import_qns,
                               file->import_count, file->cached_tree, &file_out);

        rust_copy_resolved_calls(arena, &file_arena, &file_out, &out[f]);

        cbm_arena_destroy(&file_arena);
    }
}
