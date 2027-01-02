#ifndef CBM_LSP_RUBY_LSP_H
#define CBM_LSP_RUBY_LSP_H

#include "type_rep.h"
#include "scope.h"
#include "type_registry.h"
#include "../cbm.h"
#include "go_lsp.h" /* CBMLSPDef reused across languages */

/* Ruby mixin kinds. Lookup order for an instance method on class C:
 *   prepended modules (last prepended first) → C's own methods →
 *   included modules (last included first) → superclass chain.
 * `extend` adds a module's instance methods to C's singleton (class-side). */
typedef enum {
    RUBY_MIXIN_INCLUDE = 0,
    RUBY_MIXIN_PREPEND,
    RUBY_MIXIN_EXTEND,
} RubyMixinKind;

/* One class/module discovered in the file (or, cross-file, in the project).
 * `path` is the dotted constant path used ONLY for constant lookup ("Admin.User"
 * for both `module Admin; class User` and `class Admin::User`). `qn` is the
 * graph QN built exactly the way the structural extractor builds it: each
 * declaration's raw name text appended to the enclosing class QN (or the
 * module QN at top level), so a compact `class Admin::User` yields
 * "<module_qn>.Admin::User" while the lexically nested form yields
 * "<module_qn>.Admin.User". Emitted rows must carry the extractor spelling
 * or the pipeline's exact-name join silently drops them. `superclass_qn` is
 * resolved against the class table + stdlib after collection; NULL when
 * unknown. */
typedef struct {
    const char *path;
    const char *qn;
    const char *superclass_ref; /* raw dotted superclass spelling, or NULL */
    const char *superclass_qn;  /* resolved QN (table/stdlib), or NULL */
    bool is_module;             /* `module` (mixin source) vs `class` */
    /* Shared (project-wide) table only. A class reopened in another file has
     * a different QN there (the QN carries the file's module QN) but the same
     * constant path. All declarations of one path share one merged record: the
     * entry with the smallest QN (the group head), which holds every
     * reopening's methods and the superclass. `group_head` is the head's table
     * index + 1 (the entry's own index + 1 for the head itself); 0 in a
     * per-file table. */
    int group_head;
    const char *root;    /* package root, or "" for a single-package repository */
    const char *place;   /* the program its file belongs to (ruby_program_place) */
    bool guest;          /* its file is a test, an example or a script */
    bool multiple_roots; /* on the by_pp entry, several roots declare this path */
    int defining_head;   /* unique group with a superclass, 0 if absent, -1 if ambiguous */
    /* Head entries only: this constant's include/prepend/extend records, a
     * range of the registry's `mixins` array (all reopenings, in declaring-QN
     * then source order). */
    int mixin_start;
    int mixin_n;
    /* Method-lookup visit marks: the stamp of the last walk that searched
     * this class on the instance / singleton side (ruby_walk_seen). */
    unsigned int seen_instance;
    unsigned int seen_singleton;
} RubyClassInfo;

struct CBMRubyCrossRegistry;

/* One `include`/`prepend`/`extend` record: owner class QN → module ref. */
typedef struct {
    const char *owner_qn;   /* class/module whose body held the call */
    const char *module_ref; /* raw dotted module spelling */
    const char *module_qn;  /* resolved QN, or NULL */
    RubyMixinKind kind;
} RubyMixinInfo;

/* One inferred instance-variable type: (class QN, @name) → type QN.
 * `conflicted` latches when two assignments disagree — lookup then returns
 * nothing (zero-edge guarantee beats a coin-flip type). */
typedef struct {
    const char *class_qn;
    const char *ivar_name; /* including the leading '@' */
    const char *type_qn;
    bool conflicted;
} RubyIvarInfo;

/* RubyLSPContext — per-file state for Ruby type-aware call resolution.
 * Mirrors PerlLSPContext / PHPLSPContext structure.
 *
 * Ruby specifics that shape this context:
 *   - Classes/modules nest lexically (`module A; class B`), and constants
 *     resolve through the lexical nesting outward (A::B sees A's constants
 *     before top-level ones). `nesting` tracks the current dotted path.
 *   - Inheritance is `class C < Base`; mixins arrive via include/prepend/
 *     extend and participate in method lookup (see RubyMixinKind).
 *   - `Foo.new` constructs a Foo and dispatches to Foo#initialize.
 *   - `def m` defines an instance method; `def self.m` a singleton (class)
 *     method. Singleton methods are registered under the receiver key
 *     "<class_qn>.self" — constants cannot be lowercase, so the suffix can
 *     never collide with a real nested-constant path. */
typedef struct {
    CBMArena *arena;
    const char *source;
    int source_len;
    const CBMTypeRegistry *registry;
    /* Mutable alias of `registry`, set only while PASS 1 populates method
     * tables (mirrors perl_lsp's mutable-reg build phase). NULL afterwards. */
    CBMTypeRegistry *build_reg;
    CBMScope *current_scope;

    /* Lexical nesting: one frame per enclosing class/module declaration,
     * frames joined by '.', each frame keeping its raw source spelling ("" at
     * top level, "M.A::B" inside `module M; class A::B`). Ruby's constant
     * lookup walks the frames outward — inside `class A::B` the nesting is
     * [A::B] only, so A's constants are NOT probed. */
    const char *nesting;

    /* Project-wide read-only class table + method registry (cross-file
     * resolution). NULL for per-file extraction. Consulted after this file's
     * own table, so a class declared here always wins. */
    const struct CBMRubyCrossRegistry *shared;
    /* Package root of the file being resolved ("" = none); picks which
     * root's classes a shared-table constant lookup prefers. */
    const char *caller_root;

    /* Class/module table (pass 1) — this file's own declarations only. */
    RubyClassInfo *classes;
    int class_count;
    int class_cap;

    /* Mixin table (pass 1). */
    RubyMixinInfo *mixins;
    int mixin_count;
    int mixin_cap;

    /* Instance-variable type table (pass 1). */
    RubyIvarInfo *ivars;
    int ivar_count;
    int ivar_cap;

    /* Cross-file import map (require/require_relative resolved by the
     * pipeline). Unused per-file: Ruby constants are file-global. */
    const char **import_names;
    const char **import_qns;
    int import_count;

    /* Current enclosing context during the resolution walk. */
    const char *enclosing_class_qn; /* class QN, or NULL at top level */
    const char *enclosing_func_qn;  /* enclosing method QN, or NULL */
    bool in_singleton_method;       /* `def self.m` / class << self scope */
    /* Inside a block that rebinds `self` (instance_eval/exec, class_eval/
     * exec, module_eval/exec, define_method, Class.new/Module.new): the
     * receiver of bare and `self.` calls is NOT the enclosing class, and
     * the resolver cannot know what it is — so they emit nothing. */
    bool self_unknown;
    /* Number of enclosing blocks (`{ }`, `do end`, `-> { }`) since the
     * nearest class/module body. A `def` met here is NOT a method of the
     * enclosing class — ActiveSupport's `class_methods do … end`,
     * `included do … end`, RSpec groups — so PASS 1 registers nothing for
     * it and collects no mixins from it. */
    int block_depth;
    const char *module_qn;

    /* Output: resolved calls accumulate here. */
    CBMResolvedCallArray *resolved_calls;

    /* Lone words (`name` without arguments, parentheses or receiver). The
     * grammar reads one as an identifier and the extractor sees no call, so a
     * word that calls a method gets a call site of its own here. NULL = words
     * are not resolved (the per-file pass: the facts that prove one are the
     * project's). */
    CBMCallArray *word_calls;
    bool words_off;         /* this method's locals are not all known, or nothing runs here */
    bool block_self_unsure; /* inside a block that may run with another self */
    int implicit_params;    /* enclosing blocks without a parameter list: `it` may be theirs */
    bool refined;           /* a `using` stands above: a word may call a refined method */
    const char *word_place; /* ruby_program_place of this file */
    bool caller_hidden;     /* in a method without a node to call from, or of another object */
    bool lambda_passed;     /* the next node is the argument of a call that may run a lambda with
                             * another self */

    /* Recursion guards. */
    int eval_depth;
    int walk_depth;

    /* Stamp of the current method-lookup walk; each walk takes a fresh one
     * so marks left by earlier walks never match. */
    unsigned int lookup_stamp;

    /* Visit marks for entries of the shared (read-only) class table. The table
     * is read by every resolve worker at once, so a walk never marks it; its
     * marks live here, in an open-addressing hash keyed by the shared index and
     * sized by what this file touches. */
    struct RubySharedMark *shared_marks;
    int shared_mark_cap;
    int shared_mark_count;
    unsigned int order_stamp; /* of the ancestor order being built (ruby_order_build) */

    /* Debug mode (CBM_LSP_DEBUG env). */
    bool debug;
} RubyLSPContext;

/* Initialize a RubyLSPContext for processing one file. */
void ruby_lsp_init(RubyLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                   const CBMTypeRegistry *registry, const char *module_qn,
                   CBMResolvedCallArray *out);

/* Resolve a dotted constant path (e.g. "Foo", "A.B") against the class
 * table using the current lexical nesting, then the stdlib. Returns the
 * resolved QN or NULL. */
const char *ruby_resolve_constant(RubyLSPContext *ctx, const char *path);

/* Look up an instance method on a class, walking prepends → own → includes →
 * superclass chain. Returns the resolved CBMRegisteredFunc or NULL. */
const CBMRegisteredFunc *ruby_lookup_instance_method(RubyLSPContext *ctx, const char *class_qn,
                                                     const char *method_name);

/* Look up a singleton (class-side) method: own singleton methods →
 * `extend`ed modules' instance methods → superclass singleton chain. */
const CBMRegisteredFunc *ruby_lookup_singleton_method(RubyLSPContext *ctx, const char *class_qn,
                                                      const char *method_name);

/* Evaluate a Ruby expression's type. May return CBM_TYPE_UNKNOWN. */
const CBMType *ruby_eval_expr_type(RubyLSPContext *ctx, TSNode node);

/* Entry point: build registry from file defs + stdlib, then run resolution.
 * Called from cbm_extract_file() via the language dispatch in cbm.c. */
void cbm_run_ruby_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                      TSNode root);

/* Register Ruby core stdlib types/methods + a curated Rails surface
 * (ActiveRecord/ActiveSupport/ActionController) into a registry. */
void cbm_ruby_stdlib_register(CBMTypeRegistry *reg, CBMArena *arena);

/* What a Ruby class or module body says about its members and ancestors that no
 * node of the graph carries (CBMDefTypeFacts.ruby_body): '|'-separated
 * "<mark>:<text>" entries in source order, NULL for a body without one.
 *   i p e q  a module put into the ancestors by include, prepend, extend, or a
 *            prepend in `class << self`; several arguments of one call in the
 *            order Ruby applies them (the last first); "?" = no constant; the
 *            capital letter under a condition (`include M if x`)
 *   d D      a name the body declares without a node, on the instance or the
 *            class side: attr_*, alias, delegate, a def in `class << self`, in a
 *            block, under a condition or as an argument (`private def`), undef
 *   m        a name some other call of the body mentions, and may declare
 *   x X      members of the instance / class side have computed names
 *   h H      whoever mixes this module in gets instance / class members from it
 *            that nobody can list (a hook, a concern's class methods)
 *   g        a name the block of a concern (`included do`) declares or mentions:
 *            whoever mixes the module in may have a member of that name
 *   w        whoever mixes this module in gets another one prepended
 *   u U      the body calls a method that may mix a module in (`plugin Mod`,
 *            `acts_as_list`); in `included do`
 *   y        its `inherited` may give a subclass members
 *   o        a statement about another class, "<kind><class><<module>": what its body
 *            would say with i p e q, or '*' for an evaluated block or a declaration
 *            (`Order.prepend self`, `Order.class_eval do`); module `self` = this one
 *   b n      a method by that name evaluates something on another object
 *            (instance_eval and the like); mixes a module in */
const char *cbm_ruby_body_facts(CBMArena *arena, TSNode decl, const char *source);

/* The marks o, b and n of the top level of a file, or NULL. In a file of tests, examples
 * or scripts not those inside a block. */
const char *cbm_ruby_file_facts(CBMArena *arena, TSNode root, const char *source,
                                const char *module_qn);

/* --- Cross-file LSP resolution ---
 *
 * Ruby constants live in one global namespace and Rails/Zeitwerk autoloads
 * them with no require, so a file may name any class in the project. The
 * project's definitions are therefore indexed ONCE (cbm_ruby_build_cross_
 * registry) into a sealed, read-only registry: a finalized method registry
 * plus a hashed class table. Each file then resolves against it with O(1)
 * lookups and builds nothing proportional to the project. */
typedef struct CBMRubyCrossRegistry {
    CBMTypeRegistry reg; /* stdlib + every project method; finalized, sealed */
    RubyClassInfo *classes;
    int class_count;
    /* Open-addressing hash indexes over `classes` (values are index + 1, 0 =
     * empty slot): by QN, and by dotted constant path (group head only). */
    int *by_qn;
    int *by_path; /* (package root, path) -> group head */
    int *by_pp;   /* path alone -> first package head */
    unsigned slot_mask;
    RubyMixinInfo *mixins; /* owner_qn = the merged record's QN; grouped by head */
    int mixin_count;
    /* The body facts of every declaration (cbm_ruby_body_facts), merged per
     * group head: one record per entry of `classes` (only a head's is used),
     * the ancestors the bodies name, grouped by head, and a hash of the names
     * they declare without a node. */
    struct RubyBody *bodies;
    struct RubyBodyMixin *body_mixins;
    struct RubyBodyName *body_names;
    unsigned body_name_mask;
    unsigned block_classes; /* bit i: the project declares ruby_plain_block_classes[i] */
} CBMRubyCrossRegistry;

#ifdef CBM_ENABLE_TEST_SEAMS
/* Test seam: turn the cross-file half of the ActiveRecord finder rule on or
 * off (see ruby_ar_finder_cross_file in ruby_lsp.c). Returns the previous
 * setting, so a test restores what it found rather than a fixed value. */
bool cbm_ruby_set_ar_finder_cross_file(bool on);
#endif

/* Build the shared registry from every project def. Strings are borrowed from
 * `defs` (as the other languages' cross registries do) or copied into `arena`.
 * Returns NULL on allocation failure; callers then fall back to the
 * per-file path. */
CBMRubyCrossRegistry *cbm_ruby_build_cross_registry(CBMArena *arena, CBMLSPDef *defs,
                                                    int def_count);

/* Resolve one file against a prebuilt shared registry. Reads `shared` only;
 * everything it allocates lives in `arena`. `word_calls` receives a call site for
 * every lone word that calls a method of the project (NULL: none is resolved). */
void cbm_run_ruby_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, const CBMRubyCrossRegistry *shared,
                                          const char **import_names, const char **import_qns,
                                          int import_count,
                                          TSTree *cached_tree, /* NULL = parse internally */
                                          CBMResolvedCallArray *out, CBMCallArray *word_calls);

/* Convenience for callers with a def list but no prebuilt registry (the
 * per-file fallback path and tests): builds a registry in a scratch arena for
 * this one call. Cost is proportional to the def list, so the pipeline uses
 * the prebuilt path instead. */
void cbm_run_ruby_lsp_cross(CBMArena *arena, const char *source, int source_len,
                            const char *module_qn, CBMLSPDef *defs, int def_count,
                            const char **import_names, const char **import_qns, int import_count,
                            TSTree *cached_tree, /* NULL = parse internally */
                            CBMResolvedCallArray *out, CBMCallArray *word_calls);

#endif /* CBM_LSP_RUBY_LSP_H */
