#ifndef CBM_HELPERS_H
#define CBM_HELPERS_H

#include "cbm.h"

// Portable memmem: find first occurrence of `needle` (needle_len bytes) within
// `haystack` (haystack_len bytes). Returns a pointer into haystack, or NULL.
// Hand-rolled so it compiles identically on all platforms (GNU/BSD-only
// memmem is unavailable under msys2-clang on Windows).
void *cbm_memmem(const void *haystack, size_t haystack_len, const void *needle, size_t needle_len);

// Extract text of a node from source. Returns arena-allocated string.
char *cbm_node_text(CBMArena *a, TSNode node, const char *source);

// #3406: true for the declarator of a module-level `const|let|var { a, b: c } =
// require('./rel')`: a flat object pattern of shorthand names and
// identifier-to-identifier aliases bound to one string-literal relative path.
// Anything else (nested, default, computed, rest, dynamic or package path)
// is false, so import extraction, definition extraction and the TS resolver
// agree on exactly one shape.
bool cbm_cjs_flat_require_pattern(TSNode declarator, const char *source);

// One entry of such a pattern: the exported member and the local binding
// (equal for shorthand). False for a comment child.
bool cbm_cjs_flat_pattern_entry(TSNode entry, TSNode *member, TSNode *local);

// Check if a string is a language keyword (should be skipped as callee/usage).
bool cbm_is_keyword(const char *name, CBMLanguage lang);

// Check if a name is a builtin we mint a real graph node for, so a CALL to it
// must NOT be keyword-filtered out of call extraction (the LSP resolves it to
// the injected builtin node and forms a CALLS edge). Narrower than
// cbm_is_keyword: it only covers builtins with a target node, so un-filtering
// them cannot produce a node-less / Module-sourced edge. The Python set MUST
// stay in sync with kPyBuiltinNodes in internal/cbm/lsp/py_builtins.c.
bool cbm_is_resolvable_builtin(const char *name, CBMLanguage lang);

// The service an environment variable's value addresses -- never the value
// itself: the host of a URL, of `host:port`, a `<svc>.<ns>.svc[.<domain>]`
// name inside it, or the whole value when `key` names an address (*_ADDR,
// *_ADDRESS, *_HOST, *_URL, *_ENDPOINT, *_URI) and it is a bare DNS name. A
// templated value, localhost or an IP addresses nothing. Writes the host's
// first label to `svc` and its second (`svc.ns`, `svc.ns.svc...`) to `ns`
// ("" for one label), and returns the label count when the host is a
// service DNS name (`svc`, `svc.ns`, `svc.ns.svc[...]`), else 0.
int cbm_env_address(const char *key, const char *value, char *svc, size_t svc_sz, char *ns,
                    size_t ns_sz);

// Classify a string literal as URL, config, or neither.
// Returns CBM_STRREF_URL (0), CBM_STRREF_CONFIG (1), or -1 for neither.
int cbm_classify_string(const char *str, int len);

// Check if a name is exported per language convention.
bool cbm_is_exported(const char *name, CBMLanguage lang);

// Check if a file is a test file based on path and language.
bool cbm_is_test_file(const char *rel_path, CBMLanguage lang);

// `test_` in front of a file name marks a test, except below a source folder:
// lib/test_bitmap.c is one, src/mcp/test_impact.c is code about tests.
bool cbm_test_prefix_marks_test(const char *rel_path);

// Find the rightmost occurrence of a path-bounded JVM source-set segment
// (e.g. "src/main/", "src/test/", "src/integrationTest/") inside path[0..dir_end).
const char *cbm_find_jvm_source_set(const char *path, size_t dir_end, const char *seg,
                                    size_t seg_len);

// True when path[0..dir_end) contains a conventional test directory
// (__tests__/, tests/, test/, spec/, src/integrationTest/). For .java/.kt files
// whose rightmost JVM source set is src/main/, subpackages inside src/main/
// (such as com.app.spec or com.app.test) are production packages and are skipped.
bool cbm_path_in_test_dir(const char *path, size_t dir_end);

// Match a JVM (.kt / .java) test filename (<Stem>Tests, <Stem>Test,
// <Stem>[a-z]IT, and <Stem>Spec only when allow_spec is true). Shared by
// cbm_is_test_file() and pass_tests.c so extraction and pipeline agree.
bool cbm_jvm_match_test_filename(const char *base, size_t base_len, bool allow_spec,
                                 size_t *out_stem_len, const char **out_ext, size_t *out_ext_len);

// Find the innermost enclosing function node by walking parent chain.
// Returns a null node if none found.
TSNode cbm_find_enclosing_func(TSNode node, CBMLanguage lang);

// Get the QN of an enclosing function, or module_qn if none. test_macro_names:
// a GoogleTest macro head is named as the def walk names it
// (cbm_cpp_test_macro_name; cbm_cpp_test_macro_names_on gives the value).
// pp_test_spans: the preprocessed view's map to the raw tests
// (cbm_test_span_owner_qn), NULL in a raw view. scala_ctx: the extraction
// context whose companion answers fence a Scala companion object in the class
// chain (Owner#object.m, as the def walk names it); NULL names bare chains.
const char *cbm_enclosing_func_qn(CBMArena *a, TSNode node, CBMLanguage lang, const char *source,
                                  const char *project, const char *rel_path, const char *module_qn,
                                  bool test_macro_names, const CBMTestSpanMap *pp_test_spans,
                                  CBMExtractCtx *scala_ctx);

// Cached version: uses ctx->ef_cache to avoid repeated parent-chain walks.
const char *cbm_enclosing_func_qn_cached(CBMExtractCtx *ctx, TSNode node);

// Scala: true for an object_definition with a class, trait or enum of the same
// name in the same scope (its companion). `scope` is the node's parent when the
// caller holds it, else a null node. An answered object costs O(1): a scope's
// children are read once, with a cursor, and every object among them answered
// (the first query reads ctx->root; cbm_scala_prime_scope reads others ahead).
bool cbm_scala_is_companion_object(CBMExtractCtx *ctx, TSNode node, TSNode scope);
void cbm_scala_prime_scope(CBMExtractCtx *ctx, TSNode scope);

// Scala: `plain_qn` + CBM_SCALA_OBJECT_QN_SUFFIX for a companion object, else
// `plain_qn` unchanged (every other node and language).
const char *cbm_scala_object_qn(CBMExtractCtx *ctx, TSNode node, TSNode scope,
                                const char *plain_qn);

// C#: the number of type parameters a type declaration declares (`class X<T, U>`
// is 2, `class X` is 0). A generic type's QN carries it in the .NET metadata
// form, X`2; the def walk and the scope walk both name types through it, so a
// type, its members and the types nested in it agree on both sides (#3357).
int cbm_csharp_type_arity(TSNode node);
/* The last operand of a C# operator, cast, `await` or range: `n` in `a + n`, `(T)n` and
 * `-n`. A null node for any other expression. */
TSNode cbm_csharp_last_operand(TSNode op);
/* The `a` of a C# `a?.B` (conditional_access_expression). The grammar binds `?.` weaker
 * than an operator and reads `x ?? a?.B()` as `(x ?? a)?.B()`: then it is the
 * operator's last operand, as C# has it. */
TSNode cbm_csharp_null_conditional_receiver(TSNode access);

// C#: a generic base is recorded with its arity (`List<Order>` is List`1). The
// length of its plain name (List) when `base` ends in an arity suffix, else 0.
// A base that is no project type of that arity is looked up by it (#3357).
size_t cbm_csharp_plain_base_len(const char *base);

// C#: a type reference in the form a generic type's QN carries, the arity per
// path segment: `Outer<int>.Inner` is Outer`1.Inner, `Outer<A, B>.Inner<C>` is
// Outer`2.Inner`1, `Ns.Outer.Inner<T>` is Ns.Outer.Inner`1. `text` itself when
// it has no type arguments; NULL when the arena is exhausted or the text ends
// in an unclosed `<` (malformed source).
const char *cbm_csharp_arity_name(CBMArena *a, const char *text);

// Max declarator-chain descent depth for C/C++/CUDA/GLSL function-name
// resolution. Single source of truth — extract_defs.c's DECLARATOR_DEPTH_LIMIT
// is derived from this so the three extractors cannot drift.
#define CBM_DECLARATOR_DEPTH_LIMIT 8

// Resolve the function-name node for a C/C++/CUDA/GLSL `function_definition`.
// Such nodes have no `name` field — the name is nested in the declarator chain
// (pointer/function/parenthesized/array declarators wrap it; out-of-line method
// definitions name it with a qualified_identifier). Descends the `declarator`
// field to the innermost name node and returns it, or a null node if none is
// found. Shared by the defs, calls, and unified extractors so all three agree on
// enclosing-function attribution — drift between private copies caused #438.
TSNode cbm_resolve_c_declarator_name_node(TSNode func_node);

// tree-sitter error recovery around an unknown leading macro: `API RetT name(...)`
// (`XXH_PUBLIC_API XXH64_hash_t XXH64(...)`, `JEMALLOC_ALWAYS_INLINE T *f(...)`)
// carries one identifier more than the declaration grammar admits, so the parser
// recovers in one of two shapes, and neither names the function:
//   - C++ inserts a zero-width MISSING "::" and reads `RetT name` as the
//     out-of-line name `RetT::name`; with a pointer return, the name side is a
//     pointer_type_declarator that wraps the function_declarator;
//   - C and C++ keep RetT as the declarator identifier and put the real name in
//     an ERROR node directly before the parameter list.
// cbm_c_qualifier_is_recovered: true when `qid` (a qualified_identifier or
// scoped_identifier) is the first shape, i.e. its "::" token is MISSING.
// cbm_c_recovered_func_name: the real name node of the second shape for a
// function_declarator, or a null node when the declarator is not that shape.
// Shared by every C-family declarator walk (defs, call scope, params, C LSP) so
// the def QN and every caller QN agree on the recovered name.
bool cbm_c_qualifier_is_recovered(TSNode qid);
TSNode cbm_c_recovered_func_name(TSNode func_declarator);

// True for a C keyword that error recovery can surface as a function "name"
// (`else if (a) (b) {` split by #ifdef reads as a definition named `if`).
// cbm_func_name_node_text returns NULL for these in the C-declarator grammars,
// so neither a def nor a call scope is minted; the C LSP applies the same test.
bool cbm_c_reserved_func_name(const char *name);

// True for the languages whose `#define`s become Macro nodes: C, C++, CUDA,
// GLSL, Objective-C and ISPC. The one predicate for what follows from the C
// preprocessor: the `#macro` QN namespace (CBM_MACRO_QN_SUFFIX) and the
// `variants` property (CBMDefinition.variants), because #if branches are what
// lets one of these files define a name more than once.
bool cbm_is_c_preprocessor_lang(CBMLanguage lang);

// Macro-wrapped definition name (#946): `void FNAME(first)(void)` and
// `void Cls::__API_HOOK(Spawn)()` parse as a function_declarator whose own
// declarator is ANOTHER function_declarator — the macro call. Valid C/C++ never
// nests them directly (a function cannot return a function; a function-pointer
// return has a parenthesized_declarator in between), so the shape is always a
// function-like macro spelling the name. When `decl` is such an outer
// function_declarator and the macro takes exactly one bare name, returns that
// name node ("first", "Spawn"); otherwise a null node, and callers keep their
// ordinary declarator walk. Shared by the declarator resolver and the C LSP so
// the def name and the LSP caller QN agree.
TSNode cbm_c_macro_wrapped_name_node(TSNode decl);

// Convert a resolved function/method name node to its name string, normalizing a
// C++ conversion-operator's `operator_cast` node (which spans the full
// "operator bool() const") down to "operator bool". Shared by the defs and
// unified extractors so the def name and call-scope QN agree.
// Also strips the surrounding quotes from a Nix quoted attrpath segment, so
// `"kebab-case" = a: a;` is named kebab-case rather than "kebab-case". Takes the
// language for that reason; every caller must pass ctx->language.
char *cbm_func_name_node_text(CBMArena *a, TSNode name_node, const char *source, CBMLanguage lang);

// ── Nix attrpath helpers ──
// A Nix binding's name is a PATH (`a.b.c = …`) whose segments may be quoted or
// interpolated. Shared by the defs and unified (call-scope) extractors so both
// derive the same name and the same scope prefix — divergence makes a CALLS edge
// name a source node that does not exist, and it is dropped at write.

// Strip one matching pair of surrounding double quotes, in place.
void cbm_nix_strip_attr_quotes(char *text);

// VB keyword-escaped identifiers: strip the bracket pair of every dotted
// segment, in place (`[Errors]` -> `Errors`, `Me.[Errors].X` -> `Me.Errors.X`),
// so declared names, callees and receivers agree. `[]` and a bracketed word the
// keyword filters drop (`[default]`) keep their brackets everywhere.
void cbm_vb_strip_escape_brackets(char *text);

// True when an attrpath segment contains a `${...}` interpolation and therefore
// has no statically knowable name.
bool cbm_nix_attr_is_interpolated(TSNode attr);

// The leaf segment of an attrpath — the name. Null node for an empty attrpath.
TSNode cbm_nix_attrpath_last_attr(TSNode attrpath);

// The scope prefix of an attrpath: all segments but the leaf, quote-stripped and
// dot-joined, so `a.b.fn = …` qualifies identically to `a = { b = { fn = …; }; }`.
// NULL for a single-segment path, or when a leading segment is interpolated.
const char *cbm_nix_attrpath_scope(CBMArena *a, TSNode attrpath, const char *source);

// True when a Nix `binding`'s value is an attribute set — the binding names a
// scope rather than defining a value. Excludes let-bindings and lambda values.
bool cbm_nix_binding_is_attrset_scope(TSNode node);

// The scope QN contributed by a Nix `binding` whose value is an attribute set.
// Called by BOTH extract_defs.c and extract_unified.c, which carry separate
// compute_class_qn implementations — sharing this makes a def/call-scope QN
// mismatch (which silently drops the CALLS edge) structurally impossible.
const char *cbm_nix_binding_scope_qn(CBMExtractCtx *ctx, TSNode node, const char *saved_enclosing);

// The QN-relative name of a Nix binding — its attrpath scope joined to `name`.
// Callers prepend the enclosing attrset scope (or the module QN), so a dotted
// attrpath and an enclosing attrset compose into one qualified name.
const char *cbm_nix_qn_name(CBMArena *a, TSNode func_node, const char *source, const char *name);

// ── Elixir def-head guards ──
// `def f(x) when g` parses its WHOLE head as a `when` binary_operator, so the
// `f(x)` call naming the function is the operator's left operand, and more than
// one guard (`when a when b`) nests those operators right-associatively, so the
// head stays the outermost operator's left operand in either shape. Four
// walks read that same first argument — the defs walk names the function from
// it, the unified walk opens the function's call scope from it, the calls walk
// tells a head apart from an invocation by it, and the usages walk excludes the
// head's identifiers from the usage set by it — so a private copy in one of
// them makes the rest disagree about what a guarded clause is.
// cbm_elixir_is_when_guard answers "is this node a guarded head"; the unwrap
// returns the head under every guard, or the node unchanged when it carries
// none; cbm_elixir_def_head_is answers whether a node is that head or one of
// the guard operators above it, which is the question the calls walk asks.
// All three test the operator token, so an operator definition (`def a + b`) is
// left alone rather than mis-read as a guard.
bool cbm_elixir_is_when_guard(TSNode node);
TSNode cbm_elixir_def_head_unwrap_guard(TSNode first_arg);
bool cbm_elixir_def_head_is(TSNode signature, TSNode node);

// Resolve a function/method definition node's NAME node across all ~130 grammars
// (generic `name` field, arrow→declarator, C/C++ declarator chain, plus the many
// per-language quirks: Fortran subroutine, SCSS mixin, SQL create_function, R,
// PowerShell, Ada, the Lisp/FP family, etc.). Defined in extract_defs.c. Shared by
// the defs, calls, and unified extractors so all three agree on enclosing-function
// naming — drift between private copies caused the Module-mis-attribution of
// gap #3 (and #438 for the C-declarator case).
TSNode cbm_resolve_func_name(TSNode node, CBMLanguage lang);
/* F#: the name node of a member_defn, or a null node when it names nothing.
 * An auto-property (`member val Count = 0`) is named by its property, never
 * `val`; `source` is the file text the node spans. */
TSNode cbm_fsharp_member_name(TSNode member, const char *source);
/* F#: the name of the type_definition enclosing a member_defn, or NULL. */
char *cbm_fsharp_member_type_name(CBMArena *a, TSNode member, const char *source);

// C++/CUDA out-of-line method definition (`void Foo::bar() {...}`): return the
// declarator's scope path ("Foo", "ns.Foo") from the qualified declarator, or NULL
// for a plain free function. Defined in extract_defs.c. Shared so the unified
// (call-scope) extractor computes the SAME class-qualified enclosing QN as the
// def extractor — drift dropped the class qualifier from in-body calls (#554/#621).
char *cbm_cpp_out_of_line_parent_class(CBMArena *a, TSNode node, const char *source);
TSNode cbm_type_param_child_name(TSNode param);

TSNode cbm_cpp_class_template_scope(TSNode scope, const char *source);

bool cbm_cpp_namespace_listed(const char *list, const char *name, size_t len);
size_t cbm_cpp_namespace_names_fill(const CBMExtractCtx *ctx, char *out, size_t cap);

/* Java and Kotlin, `receiver.name`: whether the receiver is written like a type
 * (names joined by dots, the last with a capital first letter) that is none of
 * the classes around `scope_qn`, the definition it stands in. */
bool cbm_jvm_other_type(const CBMExtractCtx *ctx, TSNode receiver, const char *scope_qn);
bool cbm_cpp_file_declares_namespace(CBMExtractCtx *ctx, const char *name);
/* The dotted path of every namespace the file opens, separated by spaces
 * (CBMFileResult.cpp_namespaces); NULL when the file opens no named namespace. */
const char *cbm_cpp_file_namespaces(CBMExtractCtx *ctx);

/* Go: resolve a method_declaration's receiver parameter_list down to the bare
 * receiver type_identifier (unwrapping pointer_type / generic_type). Shared by
 * def extraction (extract_defs.c) and call-scope attribution
 * (extract_unified.c) so the receiver-qualified method QN has ONE formula. */
char *cbm_go_receiver_type_name(CBMArena *a, TSNode recv, const char *source);

/* C#: true for a C# 14 extension block, which the grammar parses as a
 * constructor_declaration named `extension` inside `class_node` (#2071).
 * Defined in extract_defs.c, which lifts the block's members onto the type;
 * shared so call-scope attribution (extract_unified.c) names those members
 * the same way. */
bool cbm_csharp_is_extension_block(TSNode node, TSNode class_node, const char *source);

// Find a child node by kind string.
TSNode cbm_find_child_by_kind(TSNode parent, const char *kind);

// Dart: the name of a `mixin_declaration` (`mixin M`, `base mixin M`), which
// the grammar gives no `name` field: its first identifier child. A null node
// for every other node and language.
TSNode cbm_dart_mixin_name(CBMLanguage lang, TSNode node);
/* Dart `type_alias` carries no `name` field. Return the declared alias
 * `type_identifier` for both modern (`typedef Name<T> = RHS;`) and legacy
 * function-typedef (`typedef [Ret] Name<T>(...);`) forms, else null. */
TSNode cbm_dart_type_alias_name(CBMLanguage lang, TSNode node);

// ObjectScript `Do obj.M()` / `Job obj.M()`: grammar v1.9.15+ hides the old
// `method_call` wrapper, so its receiver and `oref_method` sit directly under
// `do_parameter` / `job_argument`. True for `method_call` itself or for one of
// those parents carrying a direct `oref_method` child.
bool cbm_objectscript_is_instance_call(TSNode node);

// Find every child node matching `kind` (unlike cbm_find_child_by_kind,
// which stops at the first match). Writes up to `max` nodes into `out` (NULL
// only counts); returns how many were found. Repeated sibling nodes of the
// same kind are common in some grammars (e.g. C#/PHP stack each `[Attr]` as
// its own attribute_list child), see #1692.
int cbm_find_children_by_kind(TSNode parent, const char *kind, TSNode *out, int max);

/* --- Lisp-family shared gates ---------------------------------------------
 * The defs, calls and unified extractors each walk the same generic `list`
 * node and must agree on what it means. The predicates below therefore live
 * here rather than being copied per translation unit: a private copy in each
 * drifts, and the drift is silent — defs and call-scope simply stop describing
 * the same tree.
 */

/* True when any ancestor list of `node` is headed by a quote symbol
 * (`q` / `quote` / `qq`) — its contents are DATA, not code, so no def and no
 * call may be minted from them. Bounded ancestor walk; the arena is used only
 * for the head-text reads. */
bool cbm_lisp_node_in_quote(CBMArena *a, TSNode node, const char *source);

/* The `want`-th named child of `node`, skipping `comment` nodes. Comments are
 * named in the s-expression grammars and so occupy named-child indices: a
 * comment between a def head and its name shifts every later index by one.
 * Definition extraction and call-scope attribution MUST use this same skipping
 * rule or they desynchronise on exactly the files that carry doc comments. */
TSNode cbm_lisp_named_child_skip_comments(TSNode node, uint32_t want);

/* True for a Chialisp definition-form head. Deliberately separate from the
 * Clojure/Scheme def-head set: Chialisp shares the generic `list` kind, and
 * treating `mod`/`defconstant` as defs must not leak into the other lisps (in
 * Scheme `(mod x y)` is a call). Excludes the expression-local binding forms
 * (`let`, `assign`, `lambda`), which would fragment call attribution, and
 * excludes `export`/`namespace`, which NAME an already-defined function rather
 * than defining one. */
bool cbm_chialisp_is_def_head(const char *t);

// Check if node kind matches a set of types (NULL-terminated array of strings).
bool cbm_kind_in_set(TSNode node, const char **types);

// cbm_kind_in_set over a language's call_node_types, plus the ObjectScript UDL
// `Do obj.M()` sites that no longer have a dedicated node kind (see
// cbm_objectscript_is_instance_call).
bool cbm_is_call_site(CBMLanguage lang, TSNode node, const char **call_types);

/* Namespace/module declarations that extend a qualified-name scope without
 * turning their children into class methods. Shared by definition and unified
 * walks so TS/TSX scope attribution cannot drift. */
bool cbm_is_namespace_scope_kind(CBMLanguage lang, const char *kind);
/* The QN segments a C++ namespace_definition's `name` text opens: `a::b` and
 * `a::inline b` are `a.b`, as `namespace a { namespace b {} }` spells it. A
 * name without "::" is returned as it is. */
char *cbm_cpp_namespace_segments(CBMArena *a, char *name);
/* OCaml module_binding: its module_name child (null node otherwise). */
TSNode cbm_ocaml_module_binding_name(CBMLanguage lang, TSNode node);

// Free the calling thread's cbm_kind_in_set bitset cache (call at thread/process
// teardown so the thread-local cache is not reported as a leak).
void cbm_kind_in_set_free_cache(void);

// Check if node has an ancestor of the given kind, within max_depth levels.
bool cbm_has_ancestor_kind(TSNode node, const char *kind, int max_depth);

// Growable pending-node stack for the iterative AST walkers.
//
// No work cap may decide graph content, so walker stacks never truncate: a
// walker starts on a small caller-owned on-stack chunk (`inline_buf`) and spills
// to the heap (through the memory core, class EXTRACT) only for trees whose
// pending set outgrows it. Traversal order is unaffected by where the frames
// live. Ensures room for `need` frames in total; on success `*items`/`*cap`
// describe the (possibly moved) stack and true is returned. On allocation
// failure the stack is left intact, the failure is logged at error level under
// "extract.walk_stack_alloc_failed" (walker=<walker>), and false is returned —
// the caller then reports its documented failure sentinel instead of a
// silently truncated result.
bool cbm_walk_stack_reserve(void **items, int *cap, int need, size_t elem_size,
                            const void *inline_buf, const char *walker);
// Release a stack grown by cbm_walk_stack_reserve (no-op for the inline chunk).
void cbm_walk_stack_release(void *items, const void *inline_buf);

// Sentinel reported by the walkers below when their pending stack could not be
// grown (allocation failure): the metric is unavailable, never an undercount.
#define CBM_WALK_METRIC_UNAVAILABLE (-1)

// Count nodes of given kinds in subtree (for complexity metric).
// Returns CBM_WALK_METRIC_UNAVAILABLE on allocation failure.
int cbm_count_branching(TSNode node, const char **branching_types);

// Per-function structural complexity, computed in a single AST walk.
typedef struct {
    int cyclomatic;       // branching-node count (matches def.complexity)
    int cognitive;        // nesting-weighted flow-break count (Campbell-style approximation)
    int loop_count;       // total loop constructs in the body
    int loop_depth;       // maximum nested-loop depth — structural bottleneck proxy
    int max_access_depth; // deepest chained member/subscript access (a.b.c.d → 4) — structure smell
} cbm_complexity_t;

// Compute the metrics above in one traversal of `node`'s subtree.
// `branching_types` is the language's branching node-type set.
// On allocation failure every field is CBM_WALK_METRIC_UNAVAILABLE.
void cbm_compute_complexity(TSNode node, const char **branching_types, cbm_complexity_t *out);

// Is `kind` a loop construct node type? Language-agnostic curated set (for/while/
// do/foreach/repeat/loop variants). Exposed so the unified walk can track loop
// nesting at call sites without re-deriving the set.
bool cbm_is_loop_node_type(const char *kind);

// Is this a module-level node? (not nested inside function/class body)
bool cbm_is_module_level(TSNode node, CBMLanguage lang);

// Same check, but the node's PARENT is supplied directly — avoids the
// O(n) ts_node_parent rescan. Use at call sites iterating a known
// parent's children (the common case). `parent` is the parent of the
// node being classified.
bool cbm_is_module_level_p(TSNode parent, CBMLanguage lang);

/* QN of a Go `init` function_declaration (#1910): base_qn + "#<file basename>:<N>",
 * N = its 1-based ordinal among the file's top-level `init`s. The ONE formula
 * for the def extractor, compute_func_qn and the Go LSP's enclosing-function
 * QN. A NULL base_qn or rel_path returns base_qn unchanged. */
const char *cbm_go_init_qn(CBMArena *a, const char *base_qn, const char *rel_path, TSNode fn_node,
                           const char *source);

// --- FQN computation ---

// VB6/VBA: a .cls/.frm/.ctl/.dsr/.pag file IS a class (one COM class per file)
// but the grammar has no class node. These resolve the class's name (from the
// IDE-written `Attribute VB_Name = "..."` header, else the file stem) and its
// QN. Both return NULL for .bas standard modules and for non-VB6 contexts.
// Shared by the def extractor (which synthesises the Class node and labels the
// file's procedures as its Methods) and the unified call-scope walker (which
// seeds the same QN as its enclosing_class_qn baseline so in-body calls source
// to those Methods).
bool cbm_vb6_is_class_module_path(const char *rel_path);
void cbm_vb6_strip_type_suffix(char *name);
const char *cbm_vb6_file_class_name(CBMExtractCtx *ctx);
const char *cbm_vb6_file_class_qn(CBMExtractCtx *ctx);

// Compute qualified name: project.rel_path_parts.name
char *cbm_fqn_compute(CBMArena *a, const char *project, const char *rel_path, const char *name);

// Module QN (file without name): project.rel_path_parts
char *cbm_fqn_module(CBMArena *a, const char *project, const char *rel_path);

// The QN prefix symbols of this file carry: cbm_fqn_compute(project, rel_path, name)
// without the ".name". Unlike the module QN it drops an index / __init__ stem.
char *cbm_fqn_symbol_scope(CBMArena *a, const char *project, const char *rel_path);

// Language-aware module QN. For directory-module languages (Java package, Go
// package) the module is derived from the CONTAINING DIRECTORY (the filename
// stem is NOT baked in): `Outer.java` at root -> "proj", `myapp/db/conn.go` ->
// "proj.myapp.db". For every OTHER language this returns exactly what
// cbm_fqn_module returns (no behavior change).
char *cbm_fqn_module_source_lang(CBMArena *a, const char *project, const char *rel_path,
                                 CBMLanguage lang);

// Language-aware symbol QN. For directory-module languages this is the
// directory-based module + "." + name (so a top-level class `Outer` in
// `Outer.java` is "proj.Outer", not "proj.Outer.Outer"). For every other
// language this is exactly cbm_fqn_compute (no behavior change).
char *cbm_fqn_compute_source_lang(CBMArena *a, const char *project, const char *rel_path,
                                  const char *name, CBMLanguage lang);

// C-family platform variants: the same external-linkage function defined in
// files that differ only by a platform token (foo_win.c / foo_posix.c,
// src/unix/fs.c / src/win/fs.c) is one function with platform variants — two
// external definitions of one name cannot link into one program, so they are
// alternatives by construction. Each definition keeps its own path QN (it is
// found by its file); this returns the KEY that relates the variants: the
// platform-neutral QN (the path with its platform tokens removed), for a
// non-static file-scope function of C/C++/CUDA/ObjC whose `qn` is the plain
// file-stem form and whose path carries a platform token. NULL otherwise. A
// pure function of the definition's own path, name and linkage: no other file
// takes part, so a full index and an incremental repair write the same key.
// It becomes the node's `variant_key` property (CBMDefinition.variant_key).
const char *cbm_platform_neutral_qn(CBMArena *a, CBMLanguage lang, const char *project,
                                    const char *rel_path, const char *name, const char *qn,
                                    TSNode func_node);

// Folder QN: project.dir_parts
char *cbm_fqn_folder(CBMArena *a, const char *project, const char *rel_dir);

/* Flatten a JS/TS `template_string` node into plain text: string fragments are
 * kept verbatim and each ${...} substitution becomes the "{}" placeholder, so
 * client-side URLs built from template literals share the canonical parameter
 * shape that server-side route paths already use. NULL when empty/oversized. */
const char *cbm_template_string_text(CBMArena *a, TSNode node, const char *source);

/* The path FastAPI serves for a registration on a router with its own prefix:
 * `router = APIRouter(prefix="/users")` and `@router.get("/{id}")` give
 * "/users/{id}" (#678). `call` is the registering call, `path` the path it
 * names, or NULL when no path was read from it; an empty string argument then
 * stands for the prefix itself. Returns `path` when the router has no prefix or
 * the source does not state it as a plain string. */
const char *cbm_py_router_route_path(CBMExtractCtx *ctx, TSNode call, const char *path);

#endif // CBM_HELPERS_H
