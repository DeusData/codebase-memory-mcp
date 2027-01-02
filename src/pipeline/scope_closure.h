#ifndef CBM_SCOPE_CLOSURE_H
#define CBM_SCOPE_CLOSURE_H

/*
 * scope_closure.h — which definitions named N a file sees, unordered mode:
 * the closure and the lookup of the shared cross-file layer.
 *
 * A file sees its own definitions, those of its package mates where the row
 * says a package is visible, and what each file it includes exports. A file
 * exports its own definitions and what its re-exporting includes export
 * (Protobuf `import public`); a plain include is not passed on. The closure is
 * never listed per file: re-exporting includes are collapsed into strongly
 * connected components, and a lookup of N searches backwards from the
 * components of N's defining files along re-export edges, once per name
 * (memoised per name and component).
 *
 * The lookup answers, in its own terms (possible against proven):
 *   PROVEN         exactly one visible definition, the closure complete, the
 *                  name not bound locally, the definition not conditional;
 *   POSSIBLE       exactly one visible definition otherwise (a source on the way
 *                  is unresolved or outside the repository, opaque, a prelude);
 *   NO_ANSWER      none visible with an incomplete closure, or two or more;
 *   PROVEN_ABSENT  none visible, the closure complete (counted only).
 * `why` says what kept an answer from being proven; drawing is the caller's.
 *
 * Threads: built and sealed on one thread; afterwards the closure is read
 * only. A lookup writes nothing but the memo it is handed, so each thread
 * brings its own (cbm_closure_memo_t). The memo only saves work: an answer is
 * the same with a fresh memo, a used one or none.
 */

#include "cbm.h"

#include <stdbool.h>
#include <stdint.h>

/* A type outside the run whose members a row knows (Scala: Any, AnyRef,
 * Product, ...): an ancestor that is known. */
typedef struct {
    const char *full;           /* its full name */
    bool in_scope;              /* its simple name is visible in every file (the prelude) */
    const char *const *members; /* its member names, inherited ones included; NULL-terminated */
} cbm_closure_prelude_t;

/* One language's scope row. */
typedef struct {
    CBMLanguage lang;
    bool package_visible;    /* a file sees its package mates' definitions without an include */
    bool prelude_external;   /* names may come from an implicit external prelude */
    bool ambiguity_is_error; /* two visible definitions do not compile: one visible past an
                              * unresolved or external source is still the one */
    bool qualified_refs;     /* a reference as written is read against full names from the
                              * scopes around it (Protobuf; see cbm_closure_ref_t) */
    bool symbol_imports;     /* imports name definitions and packages by full name, not
                              * files (Scala): answered by full name (cbm_closure_by_full),
                              * by the precedence rules of site_bind.c */
    bool libraries;          /* a file is a library or a part of one: its directives name
                              * files, filtered by name and under a prefix (Dart): answered
                              * by cbm_closure_library_lookup */
    const cbm_closure_prelude_t *prelude; /* the types outside the run it knows */
    int nprelude;
} cbm_closure_lang_t;

/* The row of a language, or NULL. */
const cbm_closure_lang_t *cbm_closure_lang(CBMLanguage lang);

typedef enum {
    CBM_CLOSURE_NO_ANSWER = 0,
    CBM_CLOSURE_PROVEN,
    CBM_CLOSURE_POSSIBLE,
    CBM_CLOSURE_PROVEN_ABSENT,
} cbm_closure_verdict_t;

/* Why an answer is not proven (several may hold). */
enum {
    CBM_CLOSURE_WHY_UNRESOLVED = 1u << 0,  /* an include on the way names no repository file */
    CBM_CLOSURE_WHY_OPAQUE = 1u << 1,      /* a file on the way has a part the facts cannot read */
    CBM_CLOSURE_WHY_PRELUDE = 1u << 2,     /* the row's names may come from a prelude */
    CBM_CLOSURE_WHY_LOCAL = 1u << 3,       /* the reference is bound by a parameter or local */
    CBM_CLOSURE_WHY_CONDITIONAL = 1u << 4, /* the one definition may not be in effect */
    CBM_CLOSURE_WHY_AMBIGUOUS = 1u << 5,   /* two or more definitions are visible */
    CBM_CLOSURE_WHY_NO_NODE = 1u << 6,     /* the one definition has no graph node */
    /* the one definition is in a message of the referring file (or the
     * file's package is unknown) and the reference carries no scope: the
     * enclosing message decides (protoc's scope walk) */
    CBM_CLOSURE_WHY_SCOPE = 1u << 7,
    /* the one definition is a name no call constructs: an alias, an extension
     * (Dart; the verdict says whether it is the one the name means) */
    CBM_CLOSURE_WHY_NO_CALL = 1u << 8,
};

/* How the answer's definition is visible. */
enum { CBM_CLOSURE_VIA_OWN = 1, CBM_CLOSURE_VIA_INCLUDE = 2, CBM_CLOSURE_VIA_PACKAGE = 3 };

/* The lookup key of one site. */
typedef struct {
    const char *name; /* the last identifier */
    /* the reference as written, qualifier included ("common.Status",
     * ".a.b.Outer.Inner"), or NULL for the bare name. A row with qualified
     * references reads it against definitions' full names: a leading dot is
     * the root; otherwise the full name is a scope around the referring site
     * followed by it, the innermost scope in which its first component names
     * a symbol deciding. A definition whose full name is unknown matches by
     * its name alone. */
    const char *written;
    /* the innermost scope around the site, the first one searched
     * ("a.b.Outer": the enclosing message; "a.b": the package; "": the
     * root), or NULL when it is unknown: then the scopes are the referring
     * file's package and each package around it, and any message of the
     * file holding a definition of the first component may decide first
     * (an answer is then at most possible) */
    const char *scope;
    uint32_t pos;  /* the site's byte (ordered rows; unused in unordered mode) */
    uint8_t ns;    /* namespace (unused in unordered mode) */
    uint8_t flags; /* CBM_CLOSURE_REF_* */
} cbm_closure_ref_t;

enum { CBM_CLOSURE_REF_LOCAL = 1u << 0 /* bound by a parameter or a local */ };

typedef struct {
    cbm_closure_verdict_t verdict;
    const char *qn;   /* the definition's qualified name (PROVEN, POSSIBLE), else NULL */
    const char *full; /* ... and its full name, NULL when unknown */
    int file;         /* its file, else -1 */
    int visible;      /* definitions named N visible from the file (2 means two or more) */
    bool complete;    /* every source on the way is a repository file the facts read whole */
    uint32_t why;     /* CBM_CLOSURE_WHY_* */
    uint8_t via;      /* CBM_CLOSURE_VIA_* of the answer */
} cbm_closure_answer_t;

typedef struct cbm_closure cbm_closure_t;
/* One thread's memo (cbm_closure_memo_new). */
typedef struct cbm_closure_memo cbm_closure_memo_t;

cbm_closure_t *cbm_closure_new(void);
void cbm_closure_free(cbm_closure_t *s);

/* A file of a language with a row; returns its index, -1 on failure (also
 * for a path added twice). `package` "" when it has none, NULL when unknown
 * (references from the file then read every scope as possibly around them). */
int cbm_closure_add_file(cbm_closure_t *s, const char *rel, const cbm_closure_lang_t *row,
                         const char *package);
/* A definition of `file`: its name, full name (or NULL: unknown), graph
 * qualified name (NULL: the graph has no node for it) and whether it is
 * conditional. Strings are copied. */
bool cbm_closure_add_def(cbm_closure_t *s, int file, const char *name, const char *full,
                         const char *qn, bool conditional);
/* The same, with the definition's CBM_SCOPE_* flags (STATIC, OBJECT,
 * PARENTS) kept for full-name lookups. */
bool cbm_closure_add_def_flags(cbm_closure_t *s, int file, const char *name, const char *full,
                               const char *qn, bool conditional, uint8_t flags);
/* The access of the definition of `file` with the full name `full` added
 * last (an ACCESS event right after its DEF or ASSIGN): CBM_SCOPE_ACC_* and
 * the full name of the package or template inside which it is visible (NULL:
 * unplaced). False when no such definition was added. Before seal. */
bool cbm_closure_add_access(cbm_closure_t *s, int file, const char *full, uint8_t access,
                            const char *domain);
/* A package `file` makes visible (Scala: one per leading package clause,
 * outermost first; the last is the file's own). */
bool cbm_closure_add_package(cbm_closure_t *s, int file, const char *package);

/* One definition, as full-name lookups return it. */
typedef struct {
    const char *qn;   /* graph node, or NULL */
    const char *full; /* full name */
    int file;
    uint8_t flags; /* CBM_SCOPE_* */
    bool conditional;
    uint8_t access;     /* CBM_SCOPE_ACC_* (0: public) */
    const char *domain; /* where a non-public one is visible: a package or a template (NULL:
                           a qualifier the facts cannot place) */
} cbm_closure_def_t;

/* The definitions whose full name is `full` (after seal): up to `max` into
 * `out`; returns how many there are. */
int cbm_closure_by_full(const cbm_closure_t *s, const char *full, cbm_closure_def_t *out, int max);
/* The names of the definitions and the packages directly inside `full`
 * (symbol-import rows, after seal; one entry per definition): up to `max`
 * into `out`; returns how many there are. */
int cbm_closure_member_names(const cbm_closure_t *s, const char *full, const char **out, int max);
/* The full names with a definition (symbol-import rows) or a package named
 * `name` directly inside them (after seal; one entry per definition or
 * package, so a full name may repeat): the closure's own list in *out (read
 * only, valid while the closure lives); returns how many there are. Built
 * before seal returns and only read after it: threads share it without a
 * lock. */
int cbm_closure_member_owners(const cbm_closure_t *s, const char *name, const char *const **out);
/* Whether `full` has a definition (symbol-import rows) or a package named
 * `name` directly inside it: the relation cbm_closure_member_owners lists,
 * read from the other side (after seal). */
bool cbm_closure_has_member(const cbm_closure_t *s, const char *full, const char *name);
/* Whether some file of the run is in package `package` or in one inside it. */
bool cbm_closure_package_known(const cbm_closure_t *s, const char *package);
/* The packages `file` makes visible, outermost first: up to `max` into `out`;
 * returns how many. */
int cbm_closure_file_packages(const cbm_closure_t *s, int file, const char **out, int max);

/* Ancestry (symbol-import rows). A template is named by its full name and
 * whether it is an object (a class and its companion object share the full
 * name, not their parents). */

/* A member of the template `full` that no definition carries (a class
 * parameter), or with `name` NULL: its members are not read whole. Before
 * cbm_closure_seal_ancestry. */
bool cbm_closure_add_member(cbm_closure_t *s, int file, const char *full, bool object,
                            const char *name);
/* A parent of the template `full` defined in `file`: the full name it
 * resolves to, or NULL when that is not known. After cbm_closure_seal, before
 * cbm_closure_seal_ancestry. */
bool cbm_closure_add_parent(cbm_closure_t *s, int file, const char *full, bool object,
                            const char *parent);
/* After the last parent: which templates have every ancestor known. 0, or -1
 * (then every inherits query answers UNKNOWN). */
int cbm_closure_seal_ancestry(cbm_closure_t *s);
/* Whether `name` names a member of the template `full` no definition carries
 * (a class parameter), or its members are not read whole. */
bool cbm_closure_member_unread(const cbm_closure_t *s, const char *full, bool object,
                               const char *name);

typedef enum {
    CBM_CLOSURE_INHERITS_UNKNOWN = 0,
    CBM_CLOSURE_INHERITS_NONE, /* every ancestor known, none has a member of the name */
    CBM_CLOSURE_INHERITS_SOME, /* an ancestor has one */
} cbm_closure_inherits_t;

/* Whether an ancestor of the template `full` has a member `name`. NONE only
 * when a parent of it is recorded and every ancestor is known: a template of
 * the run defined once, in a file the facts read whole, with its members read
 * whole and its own ancestors known, or a prelude type of the row. Anything
 * else is UNKNOWN: a parent outside the run, one that resolves to no template
 * or to several, a cycle. The template itself must be defined once with its
 * members read whole. `memo` may be NULL (then nothing is kept). */
cbm_closure_inherits_t cbm_closure_inherits(const cbm_closure_t *s, cbm_closure_memo_t *memo,
                                            const char *full, bool object, const char *name);

/* An include of `file`: the included file, or -1 when it names no repository
 * file; re-exporting or plain. */
bool cbm_closure_add_include(cbm_closure_t *s, int file, int target, bool reexport);
/* A part of `file` the facts cannot read (an OPAQUE event). */
bool cbm_closure_add_opaque(cbm_closure_t *s, int file);

/* Libraries (rows with `libraries`). A library sees, under no prefix, what it
 * and its parts declare, and before anything else; then what its imports show.
 * An import shows what its target declares and exports, unless a combinator
 * leaves the name out. Two libraries importing each other are no error. */
typedef enum {
    CBM_CLOSURE_IMPORT = 0,
    CBM_CLOSURE_EXPORT,
    CBM_CLOSURE_PART,
    CBM_CLOSURE_PART_OF,
} cbm_closure_directive_t;

/* The target of a directive that names no file of the run (-1), and of one the
 * facts or the path rule cannot place: it may name one. */
enum { CBM_CLOSURE_OUTSIDE = -1, CBM_CLOSURE_UNREAD = -2 };

/* A directive of `file`, before seal. `filter`: its prefix and combinators as
 * the INCLUDE event writes them (cbm.h), or NULL. */
bool cbm_closure_add_directive(cbm_closure_t *s, int file, cbm_closure_directive_t kind, int target,
                               const char *filter);

typedef enum {
    CBM_CLOSURE_MEMBER_NONE = 0,
    CBM_CLOSURE_MEMBER_STATIC,
    CBM_CLOSURE_MEMBER_CONSTRUCTOR,
    CBM_CLOSURE_MEMBER_PREFIX,    /* an import prefix; its owner is "" */
    CBM_CLOSURE_MEMBER_EXTENSION, /* of an extension without a name; its owner is "extension" */
} cbm_closure_member_t;

/* A static method or a named constructor of the class `owner` of `file`. */
bool cbm_closure_add_library_member(cbm_closure_t *s, int file, const char *owner,
                                    const char *member, cbm_closure_member_t kind);
cbm_closure_member_t cbm_closure_library_member(const cbm_closure_t *s, int file, const char *owner,
                                                const char *member);

/* A member of an extension without a name in `file`, before seal. */
bool cbm_closure_add_extension_member(cbm_closure_t *s, int file, const char *name);

/* Whether the library of `file` imports something under the prefix `name`. */
bool cbm_closure_library_prefix(const cbm_closure_t *s, int file, const char *name);

/* What `name` is in the library of `file`, or under `prefix` (NULL: none).
 * PROVEN: the one declaration (two visible ones do not compile, so an import
 * from outside the run changes nothing). POSSIBLE: the same, its file has a
 * parse error (OPAQUE), or it is imported and the library, or each way to it,
 * may declare a name that hides it: a file there has a parse error or a part
 * that is not in the run (UNRESOLVED).
 * PROVEN_ABSENT: no file of the run declares it where the library sees it, and
 * no extension without a name of the library has a member of it.
 * NO_ANSWER: several, a declaration without a node, a directive that is not
 * read, a part without a library. `memo` is required. */
cbm_closure_answer_t cbm_closure_library_lookup(const cbm_closure_t *s, cbm_closure_memo_t *memo,
                                                int file, const char *prefix, const char *name);

/* The path of the file, or NULL. */
const char *cbm_closure_file_path(const cbm_closure_t *s, int file);

/* After the last file: components, completeness and the by-name index.
 * Returns 0, or -1 on allocation failure. No file is added after it. */
int cbm_closure_seal(cbm_closure_t *s);

/* The index of the file at `rel`, or -1. */
int cbm_closure_file(const cbm_closure_t *s, const char *rel);

/* Files and definitions added (memory reports). */
int cbm_closure_file_count(const cbm_closure_t *s);
int cbm_closure_def_count(const cbm_closure_t *s);

/* One thread's memo of what components export per name. */
cbm_closure_memo_t *cbm_closure_memo_new(void);
void cbm_closure_memo_free(cbm_closure_memo_t *m);

/* What `ref` names from `file`. `memo` may be NULL (nothing is kept). */
cbm_closure_answer_t cbm_closure_lookup(const cbm_closure_t *s, cbm_closure_memo_t *memo, int file,
                                        const cbm_closure_ref_t *ref);

/* Counted work (growth tests): of building and sealing the closure, and of
 * the lookups a memo served (reach steps, lookup steps). */
uint64_t cbm_closure_work(const cbm_closure_t *s);
uint64_t cbm_closure_memo_work(const cbm_closure_memo_t *m);

#endif /* CBM_SCOPE_CLOSURE_H */
