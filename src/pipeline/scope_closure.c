/*
 * scope_closure.c — the closure and lookup of the shared cross-file layer in
 * unordered mode; see scope_closure.h.
 *
 * After the parked include-scope branch (round 5, include_scope.c sections 3
 * and 4): components of the include graph, the per-name reach memo and the
 * unique-provider step. Its ordered mode (shell, Make flow order, call
 * segments, barriers) is not part of this file.
 */
#include "pipeline/scope_closure.h"

#include "foundation/arena.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/mem_core.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Rows ────────────────────────────────────────────────────────────── */

/* Scala's prelude types the row knows, with their members (Any's and
 * AnyRef's among them: a site never proves those names). */
static const char *const SC_SCALA_ANY[] = {"==",       "!=", "equals",       "hashCode",
                                           "toString", "##", "isInstanceOf", "asInstanceOf",
                                           "getClass", NULL};
static const char *const SC_SCALA_ANYREF[] = {
    "==",           "!=",           "equals",    "hashCode", "toString", "##",
    "isInstanceOf", "asInstanceOf", "getClass",  "eq",       "ne",       "synchronized",
    "wait",         "notify",       "notifyAll", "clone",    "finalize", NULL};
static const char *const SC_SCALA_PRODUCT[] = {"==",
                                               "!=",
                                               "equals",
                                               "hashCode",
                                               "toString",
                                               "##",
                                               "isInstanceOf",
                                               "asInstanceOf",
                                               "getClass",
                                               "eq",
                                               "ne",
                                               "synchronized",
                                               "wait",
                                               "notify",
                                               "notifyAll",
                                               "clone",
                                               "finalize",
                                               "canEqual",
                                               "productArity",
                                               "productElement",
                                               "productIterator",
                                               "productPrefix",
                                               "productElementName",
                                               "productElementNames",
                                               NULL};
static const cbm_closure_prelude_t SC_SCALA_PRELUDE[] = {
    {.full = "scala.Any", .in_scope = true, .members = SC_SCALA_ANY},
    {.full = "scala.AnyRef", .in_scope = true, .members = SC_SCALA_ANYREF},
    {.full = "java.lang.Object", .in_scope = true, .members = SC_SCALA_ANYREF},
    {.full = "scala.Serializable", .in_scope = true, .members = SC_SCALA_ANYREF},
    {.full = "java.io.Serializable", .in_scope = false, .members = SC_SCALA_ANYREF},
    {.full = "scala.Product", .in_scope = true, .members = SC_SCALA_PRODUCT},
};

static const cbm_closure_lang_t SC_ROWS[] = {
    /* Protobuf: an import is needed even inside one package; `import public`
     * passes the imported file's names on; a type reference is read against
     * full names from the scopes around it (protoc's scope walk). */
    {.lang = CBM_LANG_PROTOBUF, .qualified_refs = true},
    /* Scala: a package's members are visible to its files; scala._,
     * scala.Predef._ and java.lang._ are the prelude; two bindings of one
     * standing do not compile; imports name definitions by full name. */
    {.lang = CBM_LANG_SCALA,
     .package_visible = true,
     .prelude_external = true,
     .ambiguity_is_error = true,
     .symbol_imports = true,
     .prelude = SC_SCALA_PRELUDE,
     .nprelude = (int)(sizeof(SC_SCALA_PRELUDE) / sizeof(SC_SCALA_PRELUDE[0]))},
    /* Dart: directives with prefixes and combinators, and parts. */
    {.lang = CBM_LANG_DART, .libraries = true},
};

const cbm_closure_lang_t *cbm_closure_lang(CBMLanguage lang) {
    for (size_t i = 0; i < sizeof(SC_ROWS) / sizeof(SC_ROWS[0]); i++) {
        if (SC_ROWS[i].lang == lang) {
            return &SC_ROWS[i];
        }
    }
    return NULL;
}

/* ── Storage ─────────────────────────────────────────────────────────── */

typedef struct {
    int *v;
    int n;
    int cap;
} sc_ivec_t;

typedef struct {
    const char *name;
    const char *full; /* full name, or NULL */
    const char *qn;   /* graph node, or NULL */
    int file;
    bool conditional;
    uint8_t flags;      /* CBM_SCOPE_* (symbol-import rows) */
    uint8_t access;     /* CBM_SCOPE_ACC_* (0: public) */
    const char *domain; /* where a non-public one is visible (NULL: unplaced) */
} sc_def_t;

/* A directive of a file of a row with libraries. */
typedef struct sc_directive {
    struct sc_directive *next;          /* of the same file */
    struct sc_directive *next_exporter; /* sealed: the next export of the target */
    const char *prefix;                 /* NULL: none */
    const char *ops;                    /* its combinators: `+` (show) or `-` (hide) each */
    int listed;                         /* the number of the first one (cbm_closure.listed) */
    int target;                         /* a file, or CBM_CLOSURE_OUTSIDE or _UNREAD */
    int file;                           /* the file it is in */
    cbm_closure_directive_t kind;
} sc_directive_t;

/* A member of an extension without a name. */
typedef struct sc_extension {
    struct sc_extension *next;
    const char *name;
    int file;
} sc_extension_t;

typedef struct {
    const char *rel;
    const cbm_closure_lang_t *row;
    const char *package; /* "" when none, NULL when unknown */
    sc_ivec_t includes;  /* target file per include (-1: none) */
    sc_ivec_t reexports; /* parallel: 1 for a re-exporting include */
    bool opaque;
    int comp;
    const char **packages; /* symbol-import rows: the packages it makes visible */
    int npackages;
    int cap_packages;
    /* rows with libraries; all but the directives are sealed */
    sc_directive_t *directives;
    sc_directive_t *exporters; /* the exports that name this file */
    sc_directive_t **imports;  /* by target */
    int nimports;
    int library;   /* the library's file: itself or, of a part, its library; -1: none */
    int part_of;   /* the file its own directive names, or CBM_CLOSURE_UNREAD */
    bool part;     /* it is a part */
    bool claimed;  /* a library names it as a part */
    bool imported; /* a library imports it */
    bool torn;     /* it, or a part of it, has a parse error or is not in the run: it may
                    * declare a name that hides an imported or exported one */
    bool open;     /* it may export a name the facts do not show */
    bool whole;    /* every name its library sees is one the facts show */
} sc_file_t;

typedef struct {
    sc_ivec_t files;
    sc_ivec_t succ;           /* components it re-exports from (deduplicated) */
    sc_ivec_t pred;           /* components re-exporting from it */
    bool export_complete;     /* every file whole, every re-export resolved and complete */
    bool reexport_unresolved; /* a re-export names no file: unresolved, not opaque */
} sc_comp_t;

/* A template of a symbol-import row, named by its full name and whether it is
 * an object. */
typedef struct {
    const char *full;
    const cbm_closure_lang_t *row; /* whose prelude a parent of it may be */
    sc_ivec_t parents;             /* template indexes; -1: a parent not known */
    sc_ivec_t extra;               /* sealed: its ancestors off its primary chain, sorted */
    const char *const *prelude;    /* sealed: a prelude type's members, else NULL */
    int primary;                   /* sealed: its first parent when known, else -1 */
    int tin;                       /* sealed: its interval in the primary forest, -1: none */
    int tout;
    int ndefs; /* sealed: its definitions in the run */
    bool object;
    bool recorded; /* a parent of it is recorded */
    bool unread;   /* its members are not read whole */
    bool readable; /* sealed: its one definition is in a file read whole, not conditional */
    bool pflag;    /* sealed: its one definition names a parent (PARENTS) */
    bool ok;       /* sealed: as an ancestor its members are known */
    bool known;    /* sealed: every ancestor of it is ok and known */
    uint8_t state; /* the seal's walk: 0 new, 1 open, 2 done */
} sc_tmpl_t;

struct cbm_closure {
    CBMArena arena;
    sc_file_t *files;
    int nfiles;
    int cap_files;
    sc_def_t *defs;
    int ndefs;
    int cap_defs;
    sc_comp_t *comps;
    int ncomps;
    CBMHashTable *by_name;  /* name -> sc_ivec_t* of def indexes */
    CBMHashTable *packages; /* package -> sc_ivec_t* of file indexes (rows with package_visible) */
    CBMHashTable *by_rel;   /* rel -> file index + 1 */
    /* qualified rows (protoc's scope walk): every definition's full name ->
     * sc_ivec_t* of def indexes; every package and each package around it;
     * "<file>\x1f<name>" -> sc_ivec_t* of the definitions of `name` nested in
     * a message of that file */
    CBMHashTable *fulls;
    CBMHashTable *pkgs;
    CBMHashTable *nested;
    /* symbol-import rows: a full name -> sc_ivec_t* of the definitions
     * directly inside it (its members), filled at seal */
    CBMHashTable *members;
    /* a package -> sc_svec_t* of the names of the packages directly inside
     * it, filled as packages are added */
    CBMHashTable *pkg_children;
    /* a name -> sc_svec_t* of the full names with a definition (symbol-import
     * rows) or a package of that name directly inside them: one entry per
     * definition or package, filled as packages are added and at seal; read
     * only after seal, by every thread without a lock (wildcard imports) */
    CBMHashTable *owners;
    /* ancestry (symbol-import rows): template key (sc_tkey) -> index + 1; the
     * templates; member name -> sc_ivec_t* of the templates with a MEMBER of
     * it; "<template>\x1f<name>" of each such MEMBER; a prelude member name ->
     * sc_ivec_t* of the prelude templates with it (at the ancestry seal) */
    CBMHashTable *tkeys;
    sc_tmpl_t *tmpls;
    int ntmpls;
    int cap_tmpls;
    CBMHashTable *mnames;
    CBMHashTable *mpairs;
    CBMHashTable *pnames;
    /* rows with libraries: "<file>\x1f<class>\x1f<member>" -> cbm_closure_member_t,
     * an import prefix being a member of no class, and a member of an extension
     * without a name one of the library's file (from `extensions`, at seal); and
     * the names each combinator lists, "<combinator>\x1f<name>", with the number
     * of combinators */
    CBMHashTable *lib_members;
    sc_extension_t *extensions;
    CBMHashTable *listed;
    int nlisted;
    bool ancestry_failed;
    bool ancestry_sealed;
    bool sealed;
    uint64_t work;
};

/* One thread's memo. Per name, the components that export each definition of
 * it (a backward search, built once); per file of the last lookups, its start
 * components (its own and its includes'), its why bits and, once it asked a
 * second name no reach was built for, every component it sees (a forward
 * search). A lookup reads whichever is smaller; no answer depends on which. */
struct cbm_closure_memo {
    const cbm_closure_t *owner; /* the closure the memo was filled from */
    CBMArena arena;
    CBMHashTable *reach; /* name -> CBMHashTable* ("#def" -> sc_ivec_t* of components,
                          * "comp:def" -> present) */
    uint32_t *stamp;     /* per component: the backward search that reached it last */
    uint32_t epoch;      /* the current backward search */
    int *queue;          /* per component: a search's queue */
    uint32_t *start;     /* per component: file_mark when a start of cur_file */
    uint32_t *seen;      /* per component: file_mark when cur_file sees it (forward) */
    uint32_t fepoch;     /* file marks used */
    uint32_t file_mark;
    int cur_file; /* the file start/seen/file_why describe, -1 none */
    int nstarts;
    int misses; /* names cur_file built a reach for */
    bool forward;
    uint32_t file_why;
    int ncomps;
    uint64_t work;
    CBMHashTable *owners;  /* name -> sc_owners_t*: the templates with a member of it */
    CBMHashTable *inh;     /* "<template>\x1f<name>" -> cbm_closure_inherits_t + 1 */
    CBMHashTable *exports; /* rows with libraries: name -> sc_exports_t* */
};

static bool sc_push(CBMArena *a, sc_ivec_t *x, int val) {
    if (x->n >= x->cap) {
        int ncap = x->cap ? x->cap * PAIR_LEN : CBM_SZ_4;
        int *nv = cbm_arena_alloc(a, (size_t)ncap * sizeof(*nv));
        if (!nv) {
            return false;
        }
        if (x->n) {
            memcpy(nv, x->v, (size_t)x->n * sizeof(*nv));
        }
        x->v = nv;
        x->cap = ncap;
    }
    x->v[x->n++] = val;
    return true;
}

enum { SC_FULL_MAX = 1024 }; /* a full name or a lookup key */

/* A list of names in the closure arena. */
typedef struct {
    const char **v;
    int n;
    int cap;
} sc_svec_t;

/* The name list of `key` in `t`, made empty on first use; NULL: out of memory. */
static sc_svec_t *sc_sslot(CBMArena *a, CBMHashTable *t, const char *key) {
    sc_svec_t *x = cbm_ht_get(t, key);
    if (!x) {
        x = cbm_arena_alloc(a, sizeof(*x));
        const char *k = cbm_arena_strdup(a, key);
        if (!x || !k) {
            return NULL;
        }
        memset(x, 0, sizeof(*x));
        cbm_ht_set(t, k, x);
    }
    return x;
}

static bool sc_spush(CBMArena *a, sc_svec_t *x, const char *v) {
    if (x->n == x->cap) {
        int ncap = x->cap ? x->cap * PAIR_LEN : CBM_SZ_4;
        const char **nv = cbm_arena_alloc(a, (size_t)ncap * sizeof(*nv));
        if (!nv) {
            return false;
        }
        if (x->n) {
            memcpy(nv, x->v, (size_t)x->n * sizeof(*nv));
        }
        x->v = nv;
        x->cap = ncap;
    }
    x->v[x->n++] = v;
    return true;
}

/* The decimal digits of `v` into `buf` (no terminator): their count. */
static size_t sc_digits(char *buf, long long v) {
    char tmp[CBM_SZ_32];
    size_t n = 0;
    unsigned long long u = v < 0 ? 0ULL - (unsigned long long)v : (unsigned long long)v;
    do {
        tmp[n++] = (char)('0' + (int)(u % 10U));
        u /= 10U;
    } while (u > 0);
    size_t at = 0;
    if (v < 0) {
        buf[at++] = '-';
    }
    while (n > 0) {
        buf[at++] = tmp[--n];
    }
    return at;
}

/* "<i>\x1f<s>" into `buf` (as snprintf "%d\x1f%s" writes it): its length, or
 * -1 when it does not fit. */
static int sc_key_int(char *buf, size_t cap, long long i, const char *s) {
    char num[CBM_SZ_32];
    size_t nl = sc_digits(num, i);
    size_t sl = strlen(s);
    if (nl + SKIP_ONE + sl >= cap) {
        return -1;
    }
    memcpy(buf, num, nl);
    buf[nl] = '\x1f';
    memcpy(buf + nl + SKIP_ONE, s, sl + SKIP_ONE);
    return (int)(nl + SKIP_ONE + sl);
}

static sc_ivec_t *sc_slot(CBMArena *a, CBMHashTable *t, const char *key) {
    sc_ivec_t *x = cbm_ht_get(t, key);
    if (!x) {
        x = cbm_arena_alloc(a, sizeof(*x));
        const char *k = cbm_arena_strdup(a, key);
        if (!x || !k) {
            return NULL;
        }
        memset(x, 0, sizeof(*x));
        cbm_ht_set(t, k, x);
    }
    return x;
}

cbm_closure_t *cbm_closure_new(void) {
    cbm_closure_t *s = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s) {
        return NULL;
    }
    memset(s, 0, sizeof(*s));
    cbm_arena_init(&s->arena);
    s->by_name = cbm_ht_create(CBM_SZ_256);
    s->packages = cbm_ht_create(CBM_SZ_16);
    s->by_rel = cbm_ht_create(CBM_SZ_256);
    s->fulls = cbm_ht_create(CBM_SZ_256);
    s->members = cbm_ht_create(CBM_SZ_256);
    s->pkg_children = cbm_ht_create(CBM_SZ_64);
    s->owners = cbm_ht_create(CBM_SZ_256);
    s->pkgs = cbm_ht_create(CBM_SZ_16);
    s->nested = cbm_ht_create(CBM_SZ_16);
    s->tkeys = cbm_ht_create(CBM_SZ_64);
    s->mnames = cbm_ht_create(CBM_SZ_64);
    s->mpairs = cbm_ht_create(CBM_SZ_64);
    s->pnames = cbm_ht_create(CBM_SZ_64);
    s->lib_members = cbm_ht_create(CBM_SZ_64);
    s->listed = cbm_ht_create(CBM_SZ_64);
    if (!s->by_name || !s->packages || !s->by_rel || !s->fulls || !s->pkgs || !s->nested ||
        !s->members || !s->pkg_children || !s->owners || !s->tkeys || !s->mnames || !s->mpairs ||
        !s->pnames || !s->lib_members || !s->listed) {
        cbm_closure_free(s);
        return NULL;
    }
    return s;
}

void cbm_closure_free(cbm_closure_t *s) {
    if (!s) {
        return;
    }
    if (s->by_name) {
        cbm_ht_free(s->by_name);
    }
    if (s->packages) {
        cbm_ht_free(s->packages);
    }
    if (s->by_rel) {
        cbm_ht_free(s->by_rel);
    }
    if (s->fulls) {
        cbm_ht_free(s->fulls);
    }
    if (s->pkgs) {
        cbm_ht_free(s->pkgs);
    }
    if (s->nested) {
        cbm_ht_free(s->nested);
    }
    if (s->members) {
        cbm_ht_free(s->members);
    }
    if (s->pkg_children) {
        cbm_ht_free(s->pkg_children);
    }
    if (s->owners) {
        cbm_ht_free(s->owners);
    }
    CBMHashTable *anc[] = {s->tkeys, s->mnames, s->mpairs, s->pnames, s->lib_members, s->listed};
    for (size_t i = 0; i < sizeof(anc) / sizeof(anc[0]); i++) {
        if (anc[i]) {
            cbm_ht_free(anc[i]);
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, s->tmpls);
    cbm_free(CBM_MEM_CLASS_OTHER, s->files);
    cbm_free(CBM_MEM_CLASS_OTHER, s->defs);
    cbm_free(CBM_MEM_CLASS_OTHER, s->comps);
    cbm_arena_destroy(&s->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, s);
}

uint64_t cbm_closure_work(const cbm_closure_t *s) {
    return s ? s->work : 0;
}

int cbm_closure_file_count(const cbm_closure_t *s) {
    return s ? s->nfiles : 0;
}

int cbm_closure_def_count(const cbm_closure_t *s) {
    return s ? s->ndefs : 0;
}

/* Grow a heap array of `size`-byte elements to hold one more. */
static bool sc_grow(void **arr, int n, int *cap, size_t size) {
    if (n < *cap) {
        return true;
    }
    int ncap = *cap ? *cap * PAIR_LEN : CBM_SZ_16;
    void *na = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)ncap * size);
    if (!na) {
        return false;
    }
    if (n) {
        memcpy(na, *arr, (size_t)n * size);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, *arr);
    *arr = na;
    *cap = ncap;
    return true;
}

int cbm_closure_add_file(cbm_closure_t *s, const char *rel, const cbm_closure_lang_t *row,
                         const char *package) {
    if (!s || s->sealed || !rel || !row || cbm_ht_get(s->by_rel, rel) ||
        !sc_grow((void **)&s->files, s->nfiles, &s->cap_files, sizeof(*s->files))) {
        return CBM_NOT_FOUND;
    }
    sc_file_t *f = &s->files[s->nfiles];
    memset(f, 0, sizeof(*f));
    f->rel = cbm_arena_strdup(&s->arena, rel);
    f->row = row;
    f->package = package ? cbm_arena_strdup(&s->arena, package) : NULL;
    f->comp = -1;
    if (!f->rel || (package && !f->package)) {
        return CBM_NOT_FOUND;
    }
    if (row->package_visible && f->package && f->package[0]) {
        sc_ivec_t *mates = sc_slot(&s->arena, s->packages, f->package);
        if (!mates || !sc_push(&s->arena, mates, s->nfiles)) {
            return CBM_NOT_FOUND;
        }
    }
    if (row->qualified_refs && f->package && f->package[0]) {
        for (size_t l = strlen(f->package); l > 0;) {
            char *k = cbm_arena_alloc(&s->arena, l + SKIP_ONE);
            if (!k) {
                return CBM_NOT_FOUND;
            }
            memcpy(k, f->package, l);
            k[l] = '\0';
            cbm_ht_set(s->pkgs, k, k);
            while (l > 0 && f->package[l - SKIP_ONE] != '.') {
                l--;
            }
            l = l > 0 ? l - SKIP_ONE : 0;
        }
    }
    cbm_ht_set(s->by_rel, f->rel, (void *)(intptr_t)(s->nfiles + SKIP_ONE));
    return s->nfiles++;
}

int cbm_closure_file(const cbm_closure_t *s, const char *rel) {
    if (!s || !rel) {
        return CBM_NOT_FOUND;
    }
    intptr_t v = (intptr_t)cbm_ht_get(s->by_rel, rel);
    return v > 0 ? (int)(v - SKIP_ONE) : CBM_NOT_FOUND;
}

bool cbm_closure_add_def(cbm_closure_t *s, int file, const char *name, const char *full,
                         const char *qn, bool conditional) {
    return cbm_closure_add_def_flags(s, file, name, full, qn, conditional, 0);
}

bool cbm_closure_add_package(cbm_closure_t *s, int file, const char *package) {
    if (!s || s->sealed || file < 0 || file >= s->nfiles || !package || !package[0]) {
        return false;
    }
    sc_file_t *f = &s->files[file];
    if (f->npackages >= f->cap_packages) {
        int ncap = f->cap_packages ? f->cap_packages * PAIR_LEN : CBM_SZ_4;
        const char **np = cbm_arena_alloc(&s->arena, (size_t)ncap * sizeof(*np));
        if (!np) {
            return false;
        }
        if (f->npackages) {
            memcpy(np, f->packages, (size_t)f->npackages * sizeof(*np));
        }
        f->packages = np;
        f->cap_packages = ncap;
    }
    const char *p = cbm_arena_strdup(&s->arena, package);
    if (!p) {
        return false;
    }
    f->packages[f->npackages++] = p;
    /* the package and each package around it are known; a package known
     * already came with every package around it, so the walk stops there (a
     * chain of k clauses costs k, not k squared) */
    for (size_t l = strlen(p); l > 0;) {
        const char *key = cbm_arena_strndup(&s->arena, p, l);
        if (!key) {
            return false;
        }
        if (cbm_ht_get(s->pkgs, key)) {
            break;
        }
        cbm_ht_set(s->pkgs, key, (void *)(intptr_t)SKIP_ONE);
        const char *dot = strrchr(key, '.');
        if (dot) { /* a package inside another: one of its members */
            const char *parent = cbm_arena_strndup(&s->arena, key, (size_t)(dot - key));
            sc_svec_t *ch = parent ? sc_sslot(&s->arena, s->pkg_children, parent) : NULL;
            sc_svec_t *ow = parent ? sc_sslot(&s->arena, s->owners, dot + SKIP_ONE) : NULL;
            if (!ch || !sc_spush(&s->arena, ch, dot + SKIP_ONE) || !ow ||
                !sc_spush(&s->arena, ow, parent)) {
                return false;
            }
        }
        while (l > 0 && p[l - SKIP_ONE] != '.') {
            l--;
        }
        if (l > 0) {
            l--;
        }
        s->work++;
    }
    return true;
}

int cbm_closure_file_packages(const cbm_closure_t *s, int file, const char **out, int max) {
    if (!s || file < 0 || file >= s->nfiles) {
        return 0;
    }
    const sc_file_t *f = &s->files[file];
    for (int i = 0; i < f->npackages && i < max; i++) {
        out[i] = f->packages[i];
    }
    return f->npackages;
}

int cbm_closure_member_names(const cbm_closure_t *s, const char *full, const char **out, int max) {
    const sc_ivec_t *x = s && s->sealed && full ? cbm_ht_get(s->members, full) : NULL;
    const sc_svec_t *p = s && s->sealed && full ? cbm_ht_get(s->pkg_children, full) : NULL;
    int nd = x ? x->n : 0;
    int np = p ? p->n : 0;
    for (int i = 0; out && i < nd && i < max; i++) {
        out[i] = s->defs[x->v[i]].name;
    }
    for (int i = 0; out && i < np && nd + i < max; i++) {
        out[nd + i] = p->v[i];
    }
    return nd + np;
}

int cbm_closure_member_owners(const cbm_closure_t *s, const char *name, const char *const **out) {
    const sc_svec_t *x = s && s->sealed && name ? cbm_ht_get(s->owners, name) : NULL;
    if (out) {
        *out = x ? x->v : NULL;
    }
    return x ? x->n : 0;
}

bool cbm_closure_has_member(const cbm_closure_t *s, const char *full, const char *name) {
    if (!s || !s->sealed || !full || !name) {
        return false;
    }
    char stack[SC_FULL_MAX];
    size_t lf = strlen(full);
    size_t ln = strlen(name);
    char *key = lf + ln + PAIR_LEN <= sizeof(stack)
                    ? stack
                    : cbm_alloc(CBM_MEM_CLASS_OTHER, lf + ln + PAIR_LEN);
    if (!key) {
        return true; /* out of memory: as if it had it (its owners say the same) */
    }
    memcpy(key, full, lf);
    key[lf] = '.';
    memcpy(key + lf + SKIP_ONE, name, ln + SKIP_ONE);
    /* the same relation as the owners index: a package inside it, or a
     * definition of a symbol-import row with that full name */
    bool has = cbm_ht_get(s->pkgs, key) != NULL;
    const sc_ivec_t *x = has ? NULL : cbm_ht_get(s->fulls, key);
    for (int i = 0; x && i < x->n && !has; i++) {
        has = s->files[s->defs[x->v[i]].file].row->symbol_imports;
    }
    if (key != stack) {
        cbm_free(CBM_MEM_CLASS_OTHER, key);
    }
    return has;
}

bool cbm_closure_package_known(const cbm_closure_t *s, const char *package) {
    return s && package && cbm_ht_get(s->pkgs, package) != NULL;
}

int cbm_closure_by_full(const cbm_closure_t *s, const char *full, cbm_closure_def_t *out, int max) {
    const sc_ivec_t *x = s && s->sealed && full ? cbm_ht_get(s->fulls, full) : NULL;
    if (!x) {
        return 0;
    }
    for (int i = 0; out && i < x->n && i < max; i++) {
        const sc_def_t *d = &s->defs[x->v[i]];
        out[i] = (cbm_closure_def_t){.qn = d->qn,
                                     .full = d->full,
                                     .file = d->file,
                                     .flags = d->flags,
                                     .conditional = d->conditional,
                                     .access = d->access,
                                     .domain = d->domain};
    }
    return x->n;
}

bool cbm_closure_add_access(cbm_closure_t *s, int file, const char *full, uint8_t access,
                            const char *domain) {
    if (!s || s->sealed || !full || !access) {
        return false;
    }
    /* its definition was added just before (an ACCESS event follows its DEF
     * or ASSIGN at the same position): the latest one of the file with that
     * full name */
    for (int k = s->ndefs - SKIP_ONE; k >= 0 && s->defs[k].file == file; k--) {
        sc_def_t *d = &s->defs[k];
        if (d->full && strcmp(d->full, full) == 0) {
            d->access = access;
            d->domain = domain ? cbm_arena_strdup(&s->arena, domain) : NULL;
            return !domain || d->domain;
        }
    }
    return false;
}

bool cbm_closure_add_def_flags(cbm_closure_t *s, int file, const char *name, const char *full,
                               const char *qn, bool conditional, uint8_t flags) {
    if (!s || s->sealed || file < 0 || file >= s->nfiles || !name || !name[0] ||
        !sc_grow((void **)&s->defs, s->ndefs, &s->cap_defs, sizeof(*s->defs))) {
        return false;
    }
    sc_def_t *d = &s->defs[s->ndefs];
    d->name = cbm_arena_strdup(&s->arena, name);
    d->full = full ? cbm_arena_strdup(&s->arena, full) : NULL;
    d->qn = qn ? cbm_arena_strdup(&s->arena, qn) : NULL;
    d->file = file;
    d->conditional = conditional;
    d->flags = flags;
    d->access = 0;
    d->domain = NULL;
    sc_ivec_t *named = d->name ? sc_slot(&s->arena, s->by_name, d->name) : NULL;
    if (!named || !sc_push(&s->arena, named, s->ndefs)) {
        return false;
    }
    const sc_file_t *f = &s->files[file];
    if (f->row->qualified_refs && d->full) {
        sc_ivec_t *same = sc_slot(&s->arena, s->fulls, d->full);
        if (!same || !sc_push(&s->arena, same, s->ndefs)) {
            return false;
        }
        /* nested in a message of the file: its full name is not the package's
         * name followed by its own */
        size_t fl = strlen(d->full);
        size_t nl = strlen(d->name);
        size_t pl = fl > nl ? fl - nl - SKIP_ONE : 0;
        const char *pkg = f->package ? f->package : "";
        bool at_package =
            fl == nl ? !pkg[0] : (strlen(pkg) == pl && strncmp(d->full, pkg, pl) == 0);
        if (!at_package) {
            char key[SC_FULL_MAX];
            int kn = sc_key_int(key, sizeof(key), file, d->name);
            sc_ivec_t *own = NULL;
            if (kn > 0) {
                own = sc_slot(&s->arena, s->nested, key);
            }
            if (!own || !sc_push(&s->arena, own, s->ndefs)) {
                return false;
            }
        }
    }
    s->ndefs++;
    s->work++;
    return true;
}

bool cbm_closure_add_include(cbm_closure_t *s, int file, int target, bool reexport) {
    if (!s || s->sealed || file < 0 || file >= s->nfiles || target >= s->nfiles) {
        return false;
    }
    sc_file_t *f = &s->files[file];
    s->work++;
    return sc_push(&s->arena, &f->includes, target < 0 ? CBM_NOT_FOUND : target) &&
           sc_push(&s->arena, &f->reexports, reexport ? SKIP_ONE : 0);
}

bool cbm_closure_add_opaque(cbm_closure_t *s, int file) {
    if (!s || s->sealed || file < 0 || file >= s->nfiles) {
        return false;
    }
    s->files[file].opaque = true;
    return true;
}

/* ── Components (iterative Tarjan over re-export edges) ──────────────── */

typedef struct {
    int *index;
    int *low;
    bool *on_stack;
    int *stack;
    int top;
    int *call_node;
    int *call_edge;
    int next;
    bool all; /* every include edge (marks cycles), else re-export edges (components) */
} sc_tarjan_t;

static bool sc_new_comp(cbm_closure_t *s, sc_tarjan_t *t, int root) {
    if (t->all) {
        /* an import cycle of more than one file: each one is opaque */
        int k = t->top;
        while (k > 0 && t->stack[k - SKIP_ONE] != root) {
            k--;
        }
        k = k > 0 ? k - SKIP_ONE : 0;
        bool cycle = t->top - k > SKIP_ONE;
        for (int i = k; i < t->top; i++) {
            t->on_stack[t->stack[i]] = false;
            if (cycle) {
                s->files[t->stack[i]].opaque = true;
            }
            s->work++;
        }
        t->top = k;
        return true;
    }
    int c = s->ncomps++;
    sc_comp_t *comp = &s->comps[c];
    memset(comp, 0, sizeof(*comp));
    int w;
    do {
        w = t->stack[--t->top];
        t->on_stack[w] = false;
        s->files[w].comp = c;
        if (!sc_push(&s->arena, &comp->files, w)) {
            return false;
        }
        s->work++;
    } while (w != root);
    return true;
}

/* One depth-first search from `start`, without recursion. */
static bool sc_tarjan_from(cbm_closure_t *s, sc_tarjan_t *t, int start) {
    int depth = 0;
    t->call_node[0] = start;
    t->call_edge[0] = 0;
    t->index[start] = t->low[start] = t->next++;
    t->stack[t->top++] = start;
    t->on_stack[start] = true;
    while (depth >= 0) {
        int v = t->call_node[depth];
        sc_file_t *f = &s->files[v];
        bool descended = false;
        while (t->call_edge[depth] < f->includes.n) {
            int e = t->call_edge[depth]++;
            int w = f->includes.v[e];
            s->work++;
            if (w < 0 || (!t->all && !f->reexports.v[e])) {
                continue;
            }
            if (t->all && w == v) {
                f->opaque = true; /* imports itself */
                continue;
            }
            if (t->index[w] < 0) {
                t->index[w] = t->low[w] = t->next++;
                t->stack[t->top++] = w;
                t->on_stack[w] = true;
                depth++;
                t->call_node[depth] = w;
                t->call_edge[depth] = 0;
                descended = true;
                break;
            }
            if (t->on_stack[w] && t->index[w] < t->low[v]) {
                t->low[v] = t->index[w];
            }
        }
        if (descended) {
            continue;
        }
        if (t->low[v] == t->index[v] && !sc_new_comp(s, t, v)) {
            return false;
        }
        depth--;
        if (depth >= 0) {
            int u = t->call_node[depth];
            if (t->low[v] < t->low[u]) {
                t->low[u] = t->low[v];
            }
        }
    }
    return true;
}

/* Successor and predecessor components, without duplicates. */
static bool sc_comp_edges(cbm_closure_t *s) {
    int *seen = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)(s->ncomps ? s->ncomps : 1) * sizeof(int));
    if (!seen) {
        return false;
    }
    for (int c = 0; c < s->ncomps; c++) {
        seen[c] = -1;
    }
    bool ok = true;
    for (int c = 0; ok && c < s->ncomps; c++) {
        sc_comp_t *comp = &s->comps[c];
        for (int i = 0; ok && i < comp->files.n; i++) {
            const sc_file_t *f = &s->files[comp->files.v[i]];
            for (int e = 0; ok && e < f->includes.n; e++) {
                s->work++;
                if (!f->reexports.v[e]) {
                    continue;
                }
                int w = f->includes.v[e];
                if (w < 0) {
                    comp->reexport_unresolved = true;
                    continue;
                }
                int d = s->files[w].comp;
                if (d == c || seen[d] == c) {
                    continue;
                }
                seen[d] = c;
                ok = sc_push(&s->arena, &comp->succ, d) && sc_push(&s->arena, &s->comps[d].pred, c);
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, seen);
    return ok;
}

/* Tarjan numbers components in reverse topological order of the re-export
 * graph: a component's successors have smaller numbers, so one pass upward
 * settles export completeness. */
static void sc_export_complete(cbm_closure_t *s) {
    for (int c = 0; c < s->ncomps; c++) {
        sc_comp_t *comp = &s->comps[c];
        bool ok = !comp->reexport_unresolved;
        for (int i = 0; ok && i < comp->files.n; i++) {
            ok = !s->files[comp->files.v[i]].opaque;
        }
        for (int i = 0; ok && i < comp->succ.n; i++) {
            ok = s->comps[comp->succ.v[i]].export_complete;
        }
        comp->export_complete = ok;
        s->work++;
    }
}

/* ── Libraries (rows with `libraries`: Dart) ─────────────────────────── */

bool cbm_closure_add_library_member(cbm_closure_t *s, int file, const char *owner,
                                    const char *member, cbm_closure_member_t kind) {
    const char *key = s && !s->sealed && owner && member
                          ? cbm_arena_sprintf(&s->arena, "%d\x1f%s\x1f%s", file, owner, member)
                          : NULL;
    if (key) {
        cbm_ht_set(s->lib_members, key, (void *)(uintptr_t)kind);
        s->work++;
    }
    return key != NULL;
}

bool cbm_closure_add_extension_member(cbm_closure_t *s, int file, const char *name) {
    sc_extension_t *e = s && !s->sealed && file >= 0 && file < s->nfiles && name
                            ? cbm_arena_alloc(&s->arena, sizeof(*e))
                            : NULL;
    if (e) {
        *e = (sc_extension_t){s->extensions, cbm_arena_strdup(&s->arena, name), file};
        s->extensions = e;
        s->work++;
    }
    return e && e->name;
}

cbm_closure_member_t cbm_closure_library_member(const cbm_closure_t *s, int file, const char *owner,
                                                const char *member) {
    char key[SC_FULL_MAX];
    int n = snprintf(key, sizeof(key), "%d\x1f%s\x1f%s", file, owner, member);
    return n > 0 && (size_t)n < sizeof(key)
               ? (cbm_closure_member_t)(uintptr_t)cbm_ht_get(s->lib_members, key)
               : CBM_CLOSURE_MEMBER_NONE;
}

bool cbm_closure_add_directive(cbm_closure_t *s, int file, cbm_closure_directive_t kind, int target,
                               const char *filter) {
    if (!s || s->sealed || file < 0 || file >= s->nfiles || target >= s->nfiles) {
        return false;
    }
    const char *at = filter ? filter : "";
    size_t len = strcspn(at, "+-");
    sc_directive_t *d = cbm_arena_alloc(&s->arena, sizeof(*d));
    char *ops = cbm_arena_strdup(&s->arena, at); /* room for every operator */
    if (!d || !ops) {
        return false;
    }
    memset(d, 0, sizeof(*d));
    d->kind = kind;
    d->target = target;
    d->file = file;
    d->ops = ops;
    d->listed = s->nlisted;
    d->next = s->files[file].directives;
    s->files[file].directives = d;
    if (len > 0) {
        d->prefix = cbm_arena_strndup(&s->arena, at, len);
        if (!cbm_closure_add_library_member(s, file, "", d->prefix, CBM_CLOSURE_MEMBER_PREFIX)) {
            return false;
        }
    }
    for (at += len; *at; s->nlisted++) {
        *ops++ = *at++;
        for (; *at && *at != '+' && *at != '-'; s->work++) {
            len = strcspn(at, ",");
            const char *key = cbm_arena_sprintf(&s->arena, "%d\x1f%.*s", s->nlisted, (int)len, at);
            if (!key) {
                return false;
            }
            cbm_ht_set(s->listed, key, (void *)key);
            at += len + (at[len] == ',');
        }
    }
    *ops = '\0';
    s->work++;
    return true;
}

bool cbm_closure_library_prefix(const cbm_closure_t *s, int file, const char *name) {
    int library = s && s->sealed && file >= 0 && file < s->nfiles ? s->files[file].library : -1;
    return library >= 0 &&
           cbm_closure_library_member(s, library, "", name) == CBM_CLOSURE_MEMBER_PREFIX;
}

/* Whether the directive's combinators let `name` through. */
static bool sc_admits(const cbm_closure_t *s, cbm_closure_memo_t *m, const sc_directive_t *d,
                      const char *name) {
    for (int i = 0; d->ops[i]; i++) {
        char key[SC_FULL_MAX];
        m->work++;
        bool listed =
            sc_key_int(key, sizeof(key), d->listed + i, name) > 0 && cbm_ht_get(s->listed, key);
        if (listed != (d->ops[i] == '+')) {
            return false;
        }
    }
    return true;
}

static int sc_import_cmp(const void *a, const void *b) {
    const sc_directive_t *x = *(const sc_directive_t *const *)a;
    const sc_directive_t *y = *(const sc_directive_t *const *)b;
    return (x->target > y->target) - (x->target < y->target);
}

/* Give every part its library: the one file that names it as a part and that
 * its own directive, when it names a file, agrees with. A part nobody claims,
 * or that two files claim, has none. */
static void sc_library_parts(cbm_closure_t *s) {
    for (int i = 0; i < s->nfiles; i++) {
        sc_file_t *f = &s->files[i];
        f->library = f->row->libraries ? i : CBM_NOT_FOUND;
        for (const sc_directive_t *d = f->directives; d; d = d->next) {
            if (d->kind == CBM_CLOSURE_PART_OF) {
                f->library = CBM_NOT_FOUND;
                f->part_of = d->target >= 0 ? d->target : CBM_CLOSURE_UNREAD;
                f->part = true;
            }
        }
    }
    for (int i = 0; i < s->nfiles; i++) {
        sc_file_t *f = &s->files[i];
        for (const sc_directive_t *d = f->directives; d; d = d->next) {
            s->work++;
            if (d->kind != CBM_CLOSURE_PART) {
                continue;
            }
            sc_file_t *p = d->target >= 0 ? &s->files[d->target] : NULL;
            if (!p || !p->part || f->part || (p->part_of >= 0 && p->part_of != i)) {
                f->torn = true;
                continue;
            }
            p->library = p->claimed ? CBM_NOT_FOUND : i;
            p->claimed = true;
            f->torn = f->torn || p->opaque;
            f->open = f->open || p->opaque;
        }
        f->torn = f->torn || f->opaque;
        f->open = f->open || f->opaque;
    }
}

/* Each library's imports by target, the way back along exports, and which
 * libraries show every name they may export, and see every one they import. */
static bool sc_seal_libraries(cbm_closure_t *s) {
    sc_library_parts(s);
    int *queue = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)(s->nfiles ? s->nfiles : 1) * sizeof(int));
    bool ok = queue != NULL;
    int tail = 0;
    for (const sc_extension_t *e = s->extensions; ok && e; e = e->next) {
        int library = s->files[e->file].library;
        ok = library < 0 || cbm_closure_add_library_member(s, library, "extension", e->name,
                                                           CBM_CLOSURE_MEMBER_EXTENSION);
    }
    for (int i = 0; ok && i < s->nfiles; i++) {
        sc_file_t *f = &s->files[i];
        int n = 0;
        for (sc_directive_t *d = f->directives; d; d = d->next) {
            n += d->kind == CBM_CLOSURE_IMPORT;
            f->open = f->open || (d->target == CBM_CLOSURE_UNREAD &&
                                  (d->kind == CBM_CLOSURE_EXPORT || d->kind == CBM_CLOSURE_PART));
            if (d->kind == CBM_CLOSURE_EXPORT && d->target >= 0) {
                d->next_exporter = s->files[d->target].exporters;
                s->files[d->target].exporters = d;
            }
        }
        f->whole = !f->open;
        if (f->open) {
            queue[tail++] = i;
        }
        f->imports = n ? cbm_arena_alloc(&s->arena, (size_t)n * sizeof(*f->imports)) : NULL;
        ok = !n || f->imports;
        for (sc_directive_t *d = f->directives; f->imports && d; d = d->next) {
            if (d->kind == CBM_CLOSURE_IMPORT) {
                f->imports[f->nimports++] = d;
            }
        }
        if (f->nimports > SKIP_ONE) {
            qsort(f->imports, (size_t)f->nimports, sizeof(*f->imports), sc_import_cmp);
        }
    }
    for (int head = 0; ok && head < tail; head++) {
        for (const sc_directive_t *d = s->files[queue[head]].exporters; d; d = d->next_exporter) {
            s->work++;
            if (!s->files[d->file].open) {
                s->files[d->file].open = true;
                queue[tail++] = d->file;
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, queue);
    for (int i = 0; ok && i < s->nfiles; i++) {
        sc_file_t *f = &s->files[i];
        for (int k = 0; k < f->nimports; k++) {
            s->work++;
            f->whole = f->whole && f->imports[k]->target != CBM_CLOSURE_UNREAD;
            if (f->imports[k]->target >= 0) {
                f->whole = f->whole && !s->files[f->imports[k]->target].open;
                s->files[f->imports[k]->target].imported = true;
            }
        }
    }
    return ok;
}

int cbm_closure_seal(cbm_closure_t *s) {
    if (!s || s->sealed) {
        return CBM_NOT_FOUND;
    }
    int n = s->nfiles;
    size_t m = (size_t)(n ? n : 1);
    sc_tarjan_t t = {0};
    t.index = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    t.low = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    t.on_stack = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(bool));
    t.stack = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    t.call_node = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    t.call_edge = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    s->comps = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(*s->comps));
    bool ok = t.index && t.low && t.on_stack && t.stack && t.call_node && t.call_edge && s->comps;
    for (int pass = 0; ok && pass < PAIR_LEN; pass++) {
        t.all = pass == 0; /* first the import cycles, then the components */
        t.top = 0;
        t.next = 0;
        for (int i = 0; i < n; i++) {
            t.index[i] = -1;
            t.on_stack[i] = false;
        }
        for (int i = 0; ok && i < n; i++) {
            if (t.index[i] < 0) {
                ok = sc_tarjan_from(s, &t, i);
            }
        }
    }
    ok = ok && sc_comp_edges(s);
    if (ok) {
        sc_export_complete(s);
    }
    ok = ok && sc_seal_libraries(s);
    /* the full-name index of the symbol-import rows */
    for (int i = 0; ok && i < s->ndefs; i++) {
        const sc_def_t *d = &s->defs[i];
        if (d->full && s->files[d->file].row->symbol_imports) {
            sc_ivec_t *x = sc_slot(&s->arena, s->fulls, d->full);
            ok = x && sc_push(&s->arena, x, i);
            const char *dot = strrchr(d->full, '.');
            if (ok && dot && dot > d->full) {
                /* the parent's name looked up from a buffer; the owners list
                 * keeps the members table's own copy of it */
                size_t pl = (size_t)(dot - d->full);
                char pbuf[SC_FULL_MAX];
                const char *parent = NULL;
                if (pl < sizeof(pbuf)) {
                    memcpy(pbuf, d->full, pl);
                    pbuf[pl] = '\0';
                    parent = pbuf;
                } else {
                    parent = cbm_arena_strndup(&s->arena, d->full, pl);
                }
                sc_ivec_t *mem = parent ? sc_slot(&s->arena, s->members, parent) : NULL;
                const char *kept = mem ? cbm_ht_get_key(s->members, parent) : NULL;
                sc_svec_t *ow = kept ? sc_sslot(&s->arena, s->owners, dot + SKIP_ONE) : NULL;
                ok = mem && kept && sc_push(&s->arena, mem, i) && ow &&
                     sc_spush(&s->arena, ow, kept);
            }
            s->work++;
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, t.index);
    cbm_free(CBM_MEM_CLASS_OTHER, t.low);
    cbm_free(CBM_MEM_CLASS_OTHER, t.on_stack);
    cbm_free(CBM_MEM_CLASS_OTHER, t.stack);
    cbm_free(CBM_MEM_CLASS_OTHER, t.call_node);
    cbm_free(CBM_MEM_CLASS_OTHER, t.call_edge);
    s->sealed = ok;
    return ok ? 0 : CBM_NOT_FOUND;
}

/* ── Ancestry (symbol-import rows) ───────────────────────────────────── */

/* A template's key: its full name, an object's followed by "\x1fo". */
static const char *sc_tkey(char *buf, size_t cap, const char *full, bool object) {
    size_t fl = strlen(full);
    size_t n = fl + (object ? PAIR_LEN : 0);
    if (n == 0 || n >= cap) {
        return NULL;
    }
    memcpy(buf, full, fl);
    if (object) {
        buf[fl] = '\x1f';
        buf[fl + SKIP_ONE] = 'o';
    }
    buf[n] = '\0';
    return buf;
}

static int sc_tmpl_find(const cbm_closure_t *s, const char *full, bool object) {
    char key[SC_FULL_MAX];
    intptr_t at = 0;
    if (full && sc_tkey(key, sizeof(key), full, object)) {
        at = (intptr_t)cbm_ht_get(s->tkeys, key);
    }
    return at > 0 ? (int)(at - SKIP_ONE) : CBM_NOT_FOUND;
}

/* The template of a key, made on first use; -1: out of memory. */
static int sc_tmpl_of(cbm_closure_t *s, const char *full, bool object,
                      const cbm_closure_lang_t *row) {
    int at = sc_tmpl_find(s, full, object);
    char key[SC_FULL_MAX];
    if (at >= 0 || !full || !sc_tkey(key, sizeof(key), full, object) ||
        !sc_grow((void **)&s->tmpls, s->ntmpls, &s->cap_tmpls, sizeof(*s->tmpls))) {
        return at;
    }
    sc_tmpl_t *t = &s->tmpls[s->ntmpls];
    memset(t, 0, sizeof(*t));
    t->full = cbm_arena_strdup(&s->arena, full);
    const char *k = cbm_arena_strdup(&s->arena, key);
    if (!t->full || !k) {
        return CBM_NOT_FOUND;
    }
    t->object = object;
    t->row = row;
    t->primary = CBM_NOT_FOUND;
    t->tin = CBM_NOT_FOUND;
    t->tout = CBM_NOT_FOUND;
    cbm_ht_set(s->tkeys, k, (void *)(intptr_t)(s->ntmpls + SKIP_ONE));
    s->work++;
    return s->ntmpls++;
}

bool cbm_closure_add_member(cbm_closure_t *s, int file, const char *full, bool object,
                            const char *name) {
    if (!s || s->ancestry_sealed || file < 0 || file >= s->nfiles || !full) {
        return false;
    }
    int t = sc_tmpl_of(s, full, object, s->files[file].row);
    bool ok = t >= 0;
    if (ok && !name) {
        s->tmpls[t].unread = true;
    } else if (ok) {
        char key[SC_FULL_MAX];
        int kn = sc_key_int(key, sizeof(key), t, name);
        sc_ivec_t *x = sc_slot(&s->arena, s->mnames, name);
        const char *k = NULL;
        if (kn > 0) {
            k = cbm_arena_strdup(&s->arena, key);
        }
        ok = x && k && sc_push(&s->arena, x, t);
        if (ok) {
            cbm_ht_set(s->mpairs, k, (void *)(intptr_t)SKIP_ONE);
        }
    }
    s->ancestry_failed = s->ancestry_failed || !ok;
    return ok;
}

bool cbm_closure_add_parent(cbm_closure_t *s, int file, const char *full, bool object,
                            const char *parent) {
    if (!s || !s->sealed || s->ancestry_sealed || file < 0 || file >= s->nfiles || !full) {
        return false;
    }
    const cbm_closure_lang_t *row = s->files[file].row;
    int t = sc_tmpl_of(s, full, object, row);
    int p = parent ? sc_tmpl_of(s, parent, false, row) : CBM_NOT_FOUND;
    bool ok = t >= 0 && (!parent || p >= 0) && sc_push(&s->arena, &s->tmpls[t].parents, p);
    if (ok) {
        s->tmpls[t].recorded = true;
    }
    s->ancestry_failed = s->ancestry_failed || !ok;
    return ok;
}

bool cbm_closure_member_unread(const cbm_closure_t *s, const char *full, bool object,
                               const char *name) {
    int t = s ? sc_tmpl_find(s, full, object) : CBM_NOT_FOUND;
    if (t < 0) {
        return false;
    }
    char key[SC_FULL_MAX];
    int kn = name ? sc_key_int(key, sizeof(key), t, name) : 0;
    return s->tmpls[t].unread || (kn > 0 && cbm_ht_get(s->mpairs, key) != NULL);
}

/* A prelude type of `row` named `full`: its members, else NULL. */
static const char *const *sc_prelude(const cbm_closure_lang_t *row, const char *full) {
    for (int i = 0; row && i < row->nprelude; i++) {
        if (strcmp(row->prelude[i].full, full) == 0) {
            return row->prelude[i].members;
        }
    }
    return NULL;
}

/* A template's definitions in the run (of its kind: an object or not). */
static void sc_tmpl_defs(cbm_closure_t *s, sc_tmpl_t *t) {
    const sc_ivec_t *x = cbm_ht_get(s->fulls, t->full);
    const sc_def_t *one = NULL;
    for (int i = 0; x && i < x->n; i++) {
        const sc_def_t *d = &s->defs[x->v[i]];
        s->work++;
        if ((d->flags & CBM_SCOPE_TEMPLATE) && ((d->flags & CBM_SCOPE_OBJECT) != 0) == t->object) {
            t->ndefs++;
            one = d;
        }
    }
    t->readable = t->ndefs == SKIP_ONE && !one->conditional && !s->files[one->file].opaque;
    t->pflag = t->ndefs == SKIP_ONE && (one->flags & CBM_SCOPE_PARENTS) != 0;
    t->prelude = !t->object && (!x || x->n == 0) ? sc_prelude(t->row, t->full) : NULL;
    t->ok = t->prelude ||
            (t->ndefs == SKIP_ONE && t->readable && !t->unread && (!t->pflag || t->recorded));
}

/* Every template's `known`: each parent resolved, ok and known, no cycle
 * (an iterative depth-first walk over the parents). Fills `order` with the
 * templates as they finished, each after its parents; returns how many. */
static int sc_known(cbm_closure_t *s, int *stack, int *next, int *order) {
    int norder = 0;
    for (int r = 0; r < s->ntmpls; r++) {
        if (s->tmpls[r].state != 0) {
            continue;
        }
        int top = 0;
        stack[top++] = r;
        next[r] = 0;
        s->tmpls[r].state = SKIP_ONE;
        s->tmpls[r].known = true;
        while (top > 0) {
            int u = stack[top - SKIP_ONE];
            sc_tmpl_t *tu = &s->tmpls[u];
            s->work++;
            if (next[u] < tu->parents.n) {
                int p = tu->parents.v[next[u]++];
                if (p < 0 || s->tmpls[p].state == SKIP_ONE) {
                    tu->known = false; /* not resolved, or a cycle */
                } else if (s->tmpls[p].state == 0) {
                    s->tmpls[p].state = SKIP_ONE;
                    s->tmpls[p].known = true;
                    next[p] = 0;
                    stack[top++] = p;
                } else {
                    tu->known = tu->known && s->tmpls[p].ok && s->tmpls[p].known;
                }
                continue;
            }
            tu->state = PAIR_LEN;
            order[norder++] = u;
            top--;
            if (top > 0) { /* the child that opened it */
                sc_tmpl_t *c = &s->tmpls[stack[top - SKIP_ONE]];
                c->known = c->known && tu->ok && tu->known;
            }
        }
    }
    return norder;
}

/* The primary forest (each known template under its first parent) and its
 * intervals: a template's primary ancestors are those whose interval holds
 * its own. */
static void sc_intervals(cbm_closure_t *s, int *stack, int *cur, int *head, int *sib) {
    int n = s->ntmpls;
    for (int i = 0; i < n; i++) {
        head[i] = CBM_NOT_FOUND;
    }
    for (int i = n - SKIP_ONE; i >= 0; i--) { /* children in index order */
        sc_tmpl_t *t = &s->tmpls[i];
        t->primary = t->known && t->parents.n > 0 ? t->parents.v[0] : CBM_NOT_FOUND;
        if (t->primary >= 0) {
            sib[i] = head[t->primary];
            head[t->primary] = i;
        }
    }
    int clock = 0;
    for (int r = 0; r < n; r++) {
        if (!s->tmpls[r].known || s->tmpls[r].primary >= 0) {
            continue; /* a root is known and has no parent */
        }
        int top = 0;
        s->tmpls[r].tin = clock++;
        stack[top++] = r;
        cur[r] = head[r];
        while (top > 0) {
            int u = stack[top - SKIP_ONE];
            int c = cur[u];
            s->work++;
            if (c >= 0) {
                cur[u] = sib[c];
                s->tmpls[c].tin = clock++;
                cur[c] = head[c];
                stack[top++] = c;
            } else {
                s->tmpls[u].tout = clock++;
                top--;
            }
        }
    }
}

static int sc_int_cmp(const void *a, const void *b) {
    int x = *(const int *)a;
    int y = *(const int *)b;
    return (x > y) - (x < y);
}

/* A known template's ancestors off its primary chain, sorted: its first
 * parent's, and for each other parent, it, its primary chain and its own. A
 * template with one parent shares its parent's. */
static bool sc_extra(cbm_closure_t *s, int i) {
    sc_tmpl_t *t = &s->tmpls[i];
    if (!t->known || t->parents.n == 0) {
        return true;
    }
    const sc_tmpl_t *first = &s->tmpls[t->parents.v[0]];
    t->extra = first->extra;
    if (t->parents.n < PAIR_LEN) {
        return true;
    }
    sc_ivec_t g = {0};
    for (int k = 0; k < first->extra.n; k++) {
        if (!sc_push(&s->arena, &g, first->extra.v[k])) {
            return false;
        }
    }
    for (int j = SKIP_ONE; j < t->parents.n; j++) {
        int e = t->parents.v[j];
        for (int a = e; a >= 0; a = s->tmpls[a].primary) {
            s->work++;
            if (!sc_push(&s->arena, &g, a)) {
                return false;
            }
        }
        const sc_tmpl_t *te = &s->tmpls[e];
        for (int k = 0; k < te->extra.n; k++) {
            s->work++;
            if (!sc_push(&s->arena, &g, te->extra.v[k])) {
                return false;
            }
        }
    }
    qsort(g.v, (size_t)g.n, sizeof(int), sc_int_cmp);
    int u = 0;
    for (int k = 0; k < g.n; k++) {
        if (u == 0 || g.v[u - SKIP_ONE] != g.v[k]) {
            g.v[u++] = g.v[k];
        }
    }
    g.n = u;
    s->tmpls[i].extra = g;
    return true;
}

int cbm_closure_seal_ancestry(cbm_closure_t *s) {
    if (!s || !s->sealed || s->ancestry_sealed || s->ancestry_failed) {
        return CBM_NOT_FOUND;
    }
    int n = s->ntmpls;
    bool ok = true;
    for (int i = 0; ok && i < n; i++) {
        sc_tmpl_defs(s, &s->tmpls[i]);
        for (const char *const *m = s->tmpls[i].prelude; ok && m && *m; m++) {
            sc_ivec_t *x = sc_slot(&s->arena, s->pnames, *m);
            ok = x && sc_push(&s->arena, x, i);
        }
    }
    size_t m = (size_t)(n ? n : 1);
    int *stack = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    int *next = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    int *order = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    int *head = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    int *sib = cbm_alloc(CBM_MEM_CLASS_OTHER, m * sizeof(int));
    ok = ok && stack && next && order && head && sib;
    int norder = ok ? sc_known(s, stack, next, order) : 0;
    if (ok) {
        sc_intervals(s, stack, next, head, sib);
    }
    for (int k = 0; ok && k < norder; k++) {
        ok = sc_extra(s, order[k]);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, stack);
    cbm_free(CBM_MEM_CLASS_OTHER, next);
    cbm_free(CBM_MEM_CLASS_OTHER, order);
    cbm_free(CBM_MEM_CLASS_OTHER, head);
    cbm_free(CBM_MEM_CLASS_OTHER, sib);
    s->ancestry_sealed = ok;
    return ok ? 0 : CBM_NOT_FOUND;
}

/* ── The memo ────────────────────────────────────────────────────────── */

cbm_closure_memo_t *cbm_closure_memo_new(void) {
    cbm_closure_memo_t *m = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*m));
    if (!m) {
        return NULL;
    }
    memset(m, 0, sizeof(*m));
    cbm_arena_init(&m->arena);
    return m;
}

static void sc_free_reach(const char *key, void *val, void *ud) {
    (void)key;
    (void)ud;
    cbm_ht_free((CBMHashTable *)val);
}

/* Forget everything (another closure, or the memo's first use). */
static void sc_memo_clear(cbm_closure_memo_t *m) {
    if (m->reach) {
        cbm_ht_foreach(m->reach, sc_free_reach, NULL);
        cbm_ht_free(m->reach);
        m->reach = NULL;
    }
    if (m->owners) {
        cbm_ht_free(m->owners); /* its values are in the memo arena */
        m->owners = NULL;
    }
    if (m->inh) {
        cbm_ht_free(m->inh);
        m->inh = NULL;
    }
    if (m->exports) {
        cbm_ht_free(m->exports); /* its values are in the memo arena */
        m->exports = NULL;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, m->stamp);
    cbm_free(CBM_MEM_CLASS_OTHER, m->queue);
    cbm_free(CBM_MEM_CLASS_OTHER, m->start);
    cbm_free(CBM_MEM_CLASS_OTHER, m->seen);
    m->stamp = NULL;
    m->queue = NULL;
    m->start = NULL;
    m->seen = NULL;
    m->ncomps = 0;
    m->owner = NULL;
    m->cur_file = -1;
    cbm_arena_destroy(&m->arena);
    cbm_arena_init(&m->arena);
}

void cbm_closure_memo_free(cbm_closure_memo_t *m) {
    if (!m) {
        return;
    }
    sc_memo_clear(m);
    cbm_arena_destroy(&m->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, m);
}

uint64_t cbm_closure_memo_work(const cbm_closure_memo_t *m) {
    return m ? m->work : 0;
}

/* Bind the memo to `s`: emptied when it was filled from another closure. */
static bool sc_memo_bind(cbm_closure_memo_t *m, const cbm_closure_t *s) {
    if (m->owner == s && m->reach) {
        return true;
    }
    uint64_t work = m->work;
    sc_memo_clear(m);
    m->work = work;
    size_t n = (size_t)(s->ncomps ? s->ncomps : 1);
    m->reach = cbm_ht_create(CBM_SZ_256);
    m->exports = cbm_ht_create(CBM_SZ_256);
    m->stamp = cbm_alloc(CBM_MEM_CLASS_OTHER, n * sizeof(*m->stamp));
    m->queue = cbm_alloc(CBM_MEM_CLASS_OTHER, n * sizeof(int));
    m->start = cbm_alloc(CBM_MEM_CLASS_OTHER, n * sizeof(*m->start));
    m->seen = cbm_alloc(CBM_MEM_CLASS_OTHER, n * sizeof(*m->seen));
    if (!m->reach || !m->exports || !m->stamp || !m->queue || !m->start || !m->seen) {
        sc_memo_clear(m);
        return false;
    }
    memset(m->stamp, 0, n * sizeof(*m->stamp));
    memset(m->start, 0, n * sizeof(*m->start));
    memset(m->seen, 0, n * sizeof(*m->seen));
    m->epoch = 0;
    m->fepoch = 0;
    m->cur_file = -1;
    m->ncomps = s->ncomps;
    m->owner = s;
    return true;
}

/* A mark no component carries yet: one per backward search. */
static uint32_t sc_memo_epoch(cbm_closure_memo_t *m) {
    if (m->epoch == UINT32_MAX) {
        memset(m->stamp, 0, (size_t)(m->ncomps ? m->ncomps : 1) * sizeof(*m->stamp));
        m->epoch = 0;
    }
    return ++m->epoch;
}

/* The reach of a name, built once per memo: for each definition named `name`,
 * the components that export it, its own and every one re-exporting it
 * (transitively): "#def" -> sc_ivec_t of components, and "comp:def". A
 * backward search from each definition's component along re-export edges,
 * each component once per definition. */
static CBMHashTable *sc_reach(const cbm_closure_t *s, cbm_closure_memo_t *m, const char *name,
                              const sc_ivec_t *named) {
    CBMHashTable *reach = cbm_ht_get(m->reach, name);
    if (reach) {
        return reach;
    }
    reach = cbm_ht_create(CBM_SZ_16);
    const char *key = cbm_arena_strdup(&m->arena, name);
    if (!reach || !key) {
        if (reach) {
            cbm_ht_free(reach);
        }
        return NULL;
    }
    /* kept only once whole: a failed build leaves the memo as it was */
    bool ok = true;
    for (int k = 0; ok && named && k < named->n; k++) {
        int d = named->v[k];
        sc_ivec_t *anc = cbm_arena_alloc(&m->arena, sizeof(*anc));
        const char *dk = cbm_arena_sprintf(&m->arena, "#%d", d);
        ok = anc && dk;
        if (!ok) {
            break;
        }
        memset(anc, 0, sizeof(*anc));
        cbm_ht_set(reach, dk, anc);
        int head = 0;
        int tail = 0;
        int start = s->files[s->defs[d].file].comp;
        uint32_t mark = sc_memo_epoch(m);
        m->queue[tail++] = start;
        m->stamp[start] = mark;
        while (ok && head < tail) {
            int c = m->queue[head++];
            m->work++;
            const char *pk = cbm_arena_sprintf(&m->arena, "%d:%d", c, d);
            ok = pk && sc_push(&m->arena, anc, c);
            if (ok) {
                cbm_ht_set(reach, pk, (void *)pk);
            }
            const sc_comp_t *comp = &s->comps[c];
            for (int i = 0; ok && i < comp->pred.n; i++) {
                int p = comp->pred.v[i];
                if (m->stamp[p] != mark) {
                    m->stamp[p] = mark;
                    m->queue[tail++] = p;
                }
            }
        }
    }
    if (!ok) {
        cbm_ht_free(reach);
        return NULL;
    }
    cbm_ht_set(m->reach, key, reach);
    return reach;
}

/* The file's start components (its own and each include's), marked, and its
 * why bits: once per file (a file's lookups come together). */
static void sc_memo_file(const cbm_closure_t *s, cbm_closure_memo_t *m, int file) {
    if (m->cur_file == file) {
        return;
    }
    if (m->fepoch == UINT32_MAX) {
        memset(m->start, 0, (size_t)(m->ncomps ? m->ncomps : 1) * sizeof(*m->start));
        memset(m->seen, 0, (size_t)(m->ncomps ? m->ncomps : 1) * sizeof(*m->seen));
        m->fepoch = 0;
    }
    m->file_mark = ++m->fepoch;
    m->cur_file = file;
    m->forward = false;
    m->misses = 0;
    const sc_file_t *f = &s->files[file];
    uint32_t why = 0;
    m->start[f->comp] = m->file_mark;
    m->nstarts = 1;
    for (int e = 0; e < f->includes.n; e++) {
        m->work++;
        int t = f->includes.v[e];
        if (t < 0) {
            why |= CBM_CLOSURE_WHY_UNRESOLVED;
            continue;
        }
        const sc_comp_t *comp = &s->comps[s->files[t].comp];
        if (!comp->export_complete) {
            why |= comp->reexport_unresolved ? CBM_CLOSURE_WHY_UNRESOLVED : CBM_CLOSURE_WHY_OPAQUE;
        }
        m->start[s->files[t].comp] = m->file_mark;
        m->nstarts++;
    }
    if (f->opaque) {
        why |= CBM_CLOSURE_WHY_OPAQUE;
    }
    if (f->row->prelude_external) {
        why |= CBM_CLOSURE_WHY_PRELUDE;
    }
    m->file_why = why;
}

/* Every component the current file sees: forward from its starts along
 * re-export edges, each component once. */
static void sc_memo_forward(const cbm_closure_t *s, cbm_closure_memo_t *m, int file) {
    const sc_file_t *f = &s->files[file];
    uint32_t mark = m->file_mark;
    int head = 0;
    int tail = 0;
    m->seen[f->comp] = mark;
    m->queue[tail++] = f->comp;
    for (int e = 0; e < f->includes.n; e++) {
        int t = f->includes.v[e];
        m->work++;
        if (t >= 0 && m->seen[s->files[t].comp] != mark) {
            m->seen[s->files[t].comp] = mark;
            m->queue[tail++] = s->files[t].comp;
        }
    }
    while (head < tail) {
        const sc_comp_t *comp = &s->comps[m->queue[head++]];
        for (int i = 0; i < comp->succ.n; i++) {
            int d = comp->succ.v[i];
            m->work++;
            if (m->seen[d] != mark) {
                m->seen[d] = mark;
                m->queue[tail++] = d;
            }
        }
    }
    m->forward = true;
}

/* Whether the current file sees definition `d` (named `name`): 1 yes, 0 no,
 * -1 out of memory. Its own component and its includes' are its starts; past
 * them, either the name's reach (iterating the fewer of the definition's
 * exporters and the file's starts) or, once the file asked a second name
 * without a reach, its forward search. */
static int sc_sees(const cbm_closure_t *s, cbm_closure_memo_t *m, int file, const char *name,
                   int d) {
    int c = s->files[s->defs[d].file].comp;
    m->work++;
    if (m->start[c] == m->file_mark) {
        return 1;
    }
    if (m->forward) {
        return m->seen[c] == m->file_mark;
    }
    CBMHashTable *reach = cbm_ht_get(m->reach, name);
    if (!reach) {
        if (m->misses > 0) {
            sc_memo_forward(s, m, file);
            return m->seen[c] == m->file_mark;
        }
        m->misses++;
        const sc_ivec_t *named = cbm_ht_get(s->by_name, name);
        reach = named ? sc_reach(s, m, name, named) : NULL;
        if (!reach) {
            return -1;
        }
    }
    char k[CBM_SZ_32];
    snprintf(k, sizeof(k), "#%d", d);
    const sc_ivec_t *anc = cbm_ht_get(reach, k);
    int na = anc ? anc->n : 0;
    if (na <= m->nstarts) {
        for (int i = 0; i < na; i++) {
            m->work++;
            if (m->start[anc->v[i]] == m->file_mark) {
                return 1;
            }
        }
        return 0;
    }
    const sc_file_t *f = &s->files[file];
    for (int e = -1; e < f->includes.n; e++) {
        int t = e < 0 ? file : f->includes.v[e];
        m->work++;
        if (t < 0) {
            continue;
        }
        snprintf(k, sizeof(k), "%d:%d", s->files[t].comp, d);
        if (cbm_ht_get(reach, k)) {
            return 1;
        }
    }
    return 0;
}

/* ── Lookup ──────────────────────────────────────────────────────────── */

/* protoc's scope walk for a reference written `r` (DescriptorBuilder::
 * LookupSymbol): the innermost scope around the site in which the FIRST
 * component names a symbol decides, and the whole reference must be there (no
 * backtracking). The scopes are the reference's own (the enclosing message,
 * each message and package around it, the root) when the facts carry it;
 * otherwise the file's package, each package around it and the root, and a
 * message of the referring file that holds a definition of the first
 * component's name may decide first, which makes an answer at most possible.
 * Symbols are read from the whole run, a superset of what protoc sees: a scope
 * taken too early only finds nothing visible there (no answer), never another
 * definition. */
typedef struct {
    const char *target;   /* the full name the reference names, or NULL */
    const sc_ivec_t *own; /* maybe: the referring file's nested definitions of the name */
    bool qualified;       /* the row reads references against full names */
    bool any_scope;       /* the file's package is unknown: every scope may be around the site */
    bool maybe;           /* a message of the referring file may hold the first component */
    char buf[SC_FULL_MAX];
} sc_scope_t;

static void sc_scope_walk(const cbm_closure_t *s, int file, const cbm_closure_ref_t *ref,
                          sc_scope_t *w) {
    const sc_file_t *f = &s->files[file];
    const char *r = ref->written ? ref->written : ref->name;
    w->target = NULL;
    w->own = NULL;
    w->qualified = f->row->qualified_refs;
    w->any_scope = false;
    w->maybe = false;
    if (!w->qualified) {
        return;
    }
    if (r[0] == '.') {
        w->target = r + SKIP_ONE;
        return;
    }
    size_t xl = strcspn(r, ".");
    char key[SC_FULL_MAX];
    const char *k = ref->scope; /* the innermost scope around the site */
    if (!k) {
        if (!f->package) {
            w->any_scope = true;
            return;
        }
        int kn = snprintf(key, sizeof(key), "%d\x1f%s", file, ref->name);
        if (kn > 0 && (size_t)kn < sizeof(key)) {
            w->own = cbm_ht_get(s->nested, key);
        }
        kn = snprintf(key, sizeof(key), "%d\x1f%.*s", file, (int)xl, r);
        w->maybe = kn > 0 && (size_t)kn < sizeof(key) && cbm_ht_get(s->nested, key);
        k = f->package;
    }
    for (size_t l = strlen(k);;) {
        int n = l ? snprintf(key, sizeof(key), "%.*s.%.*s", (int)l, k, (int)xl, r)
                  : snprintf(key, sizeof(key), "%.*s", (int)xl, r);
        if (n > 0 && (size_t)n < sizeof(key) &&
            (cbm_ht_get(s->fulls, key) || cbm_ht_get(s->pkgs, key))) {
            int m = l ? snprintf(w->buf, sizeof(w->buf), "%.*s.%s", (int)l, k, r)
                      : snprintf(w->buf, sizeof(w->buf), "%s", r);
            w->target = m > 0 && (size_t)m < sizeof(w->buf) ? w->buf : NULL;
            return;
        }
        if (l == 0) {
            return; /* the first component names nothing: protoc fails, no target */
        }
        while (l > 0 && k[l - SKIP_ONE] != '.') {
            l--;
        }
        l = l > 0 ? l - SKIP_ONE : 0;
    }
}

enum { SC_NO = 0, SC_YES = 1, SC_MAYBE = 2 };

/* Whether a definition is what the reference names: by name (a row read by
 * name, or a definition whose full name is unknown); for a row with qualified
 * references the walk's target, or maybe: a definition of the referring file
 * nested in a message (the site may be inside it), or any scope when the
 * file's package is unknown. */
static int sc_def_matches(const sc_def_t *d, int file, const cbm_closure_ref_t *ref,
                          const sc_scope_t *w) {
    if (strcmp(d->name, ref->name) != 0) {
        return SC_NO;
    }
    if (!w->qualified || !d->full) {
        return SC_YES;
    }
    if (w->target && strcmp(d->full, w->target) == 0) {
        return SC_YES;
    }
    if (!w->any_scope && !(w->maybe && d->file == file)) {
        return SC_NO;
    }
    const char *r = ref->written ? ref->written : ref->name;
    size_t fl = strlen(d->full);
    size_t rl = strlen(r);
    bool tail = fl == rl ? strcmp(d->full, r) == 0
                         : (fl > rl && d->full[fl - rl - SKIP_ONE] == '.' &&
                            strcmp(d->full + fl - rl, r) == 0);
    return tail ? SC_MAYBE : SC_NO;
}

/* The visible candidates so far: the first, and whether another differs. */
typedef struct {
    int first;
    bool several;
    bool maybe; /* the first one only maybe (the enclosing message may decide) */
    uint8_t via;
} sc_acc_t;

static void sc_take(const cbm_closure_t *s, cbm_closure_memo_t *m, const sc_ivec_t *list,
                    const cbm_closure_ref_t *ref, const sc_scope_t *w, int file, uint8_t via,
                    sc_acc_t *acc) {
    for (int i = 0; list && i < list->n && !acc->several; i++) {
        m->work++;
        int d = list->v[i];
        int match = d == acc->first ? SC_NO : sc_def_matches(&s->defs[d], file, ref, w);
        if (match == SC_NO) {
            continue;
        }
        if (acc->first < 0) {
            acc->first = d;
            acc->maybe = match == SC_MAYBE;
            acc->via = s->defs[d].file == file ? (uint8_t)CBM_CLOSURE_VIA_OWN : via;
        } else {
            acc->several = true;
        }
    }
}

/* The definitions a file sees of the name, and how the closure stands. */
static void sc_visible(const cbm_closure_t *s, cbm_closure_memo_t *m, int file,
                       const cbm_closure_ref_t *ref, const sc_scope_t *w, sc_acc_t *acc,
                       uint32_t *why) {
    const sc_file_t *f = &s->files[file];
    sc_memo_file(s, m, file);
    *why |= m->file_why;
    const sc_ivec_t *named = cbm_ht_get(s->by_name, ref->name);
    /* the candidates: the walk's target by its full name, and where a message
     * of the file may decide first, the file's own nested definitions of the
     * name; every definition of the name only when no scope is known */
    const sc_ivec_t *cands = named;
    const sc_ivec_t *own = NULL;
    if (w->qualified && !w->any_scope) {
        cands = w->target ? cbm_ht_get(s->fulls, w->target) : NULL;
        own = w->maybe ? w->own : NULL;
    }
    int ncands = cands ? cands->n : 0;
    for (int i = 0; i < ncands + (own ? own->n : 0) && !acc->several; i++) {
        m->work++;
        int d = i < ncands ? cands->v[i] : own->v[i - ncands];
        int match = d == acc->first ? SC_NO : sc_def_matches(&s->defs[d], file, ref, w);
        if (match == SC_NO) {
            continue;
        }
        int seen = sc_sees(s, m, file, ref->name, d);
        if (seen < 0) {
            *why |= CBM_CLOSURE_WHY_OPAQUE; /* out of memory: nothing is proven */
            continue;
        }
        if (!seen) {
            continue;
        }
        if (acc->first < 0) {
            acc->first = d;
            acc->maybe = match == SC_MAYBE;
            acc->via = s->defs[d].file == file ? (uint8_t)CBM_CLOSURE_VIA_OWN
                                               : (uint8_t)CBM_CLOSURE_VIA_INCLUDE;
        } else {
            acc->several = true;
        }
    }
    /* package mates (rows with package_visible): their own definitions */
    if (f->row->package_visible && f->package && f->package[0]) {
        for (int k = 0; named && k < named->n && !acc->several; k++) {
            m->work++;
            const sc_def_t *d = &s->defs[named->v[k]];
            const sc_file_t *g = &s->files[d->file];
            if (d->file != file && g->row == f->row && g->package &&
                strcmp(g->package, f->package) == 0) {
                sc_ivec_t one = {.v = &named->v[k], .n = SKIP_ONE, .cap = SKIP_ONE};
                sc_take(s, m, &one, ref, w, file, CBM_CLOSURE_VIA_PACKAGE, acc);
            }
        }
        const sc_ivec_t *mates = cbm_ht_get(s->packages, f->package);
        for (int i = 0; mates && i < mates->n; i++) {
            m->work++;
            if (s->files[mates->v[i]].opaque) {
                *why |= CBM_CLOSURE_WHY_OPAQUE;
            }
        }
    }
}

static cbm_closure_answer_t sc_lookup(const cbm_closure_t *s, cbm_closure_memo_t *m, int file,
                                      const cbm_closure_ref_t *ref) {
    cbm_closure_answer_t a = {.verdict = CBM_CLOSURE_NO_ANSWER, .file = -1};
    if (ref->flags & CBM_CLOSURE_REF_LOCAL) {
        a.why = CBM_CLOSURE_WHY_LOCAL;
        return a;
    }
    sc_acc_t acc = {.first = -1, .several = false, .maybe = false, .via = 0};
    uint32_t why = 0;
    sc_scope_t walk;
    sc_scope_walk(s, file, ref, &walk);
    sc_visible(s, m, file, ref, &walk, &acc, &why);
    if (acc.maybe) {
        why |= CBM_CLOSURE_WHY_SCOPE;
    }
    a.visible = acc.several ? PAIR_LEN : (acc.first >= 0 ? SKIP_ONE : 0);
    a.complete =
        (why & (CBM_CLOSURE_WHY_UNRESOLVED | CBM_CLOSURE_WHY_OPAQUE | CBM_CLOSURE_WHY_PRELUDE)) ==
        0;
    if (acc.first < 0) {
        a.verdict = a.complete ? CBM_CLOSURE_PROVEN_ABSENT : CBM_CLOSURE_NO_ANSWER;
        a.why = why;
        return a;
    }
    if (acc.several) {
        a.why = why | CBM_CLOSURE_WHY_AMBIGUOUS;
        return a;
    }
    const sc_def_t *d = &s->defs[acc.first];
    if (!d->qn) {
        a.why = why | CBM_CLOSURE_WHY_NO_NODE;
        return a;
    }
    if (d->conditional) {
        why |= CBM_CLOSURE_WHY_CONDITIONAL;
    }
    a.qn = d->qn;
    a.full = d->full;
    a.file = d->file;
    a.via = acc.via;
    a.why = why;
    /* a row where a second visible definition would not compile: one found
     * past an unresolved source or a prelude is still the one (never past an
     * opaque part or a conditional definition: those may hide or not hold) */
    uint32_t unproven = why;
    if (s->files[file].row->ambiguity_is_error) {
        unproven &= ~(uint32_t)(CBM_CLOSURE_WHY_UNRESOLVED | CBM_CLOSURE_WHY_PRELUDE);
    }
    a.verdict = unproven == 0 ? CBM_CLOSURE_PROVEN : CBM_CLOSURE_POSSIBLE;
    return a;
}

cbm_closure_answer_t cbm_closure_lookup(const cbm_closure_t *s, cbm_closure_memo_t *memo, int file,
                                        const cbm_closure_ref_t *ref) {
    cbm_closure_answer_t none = {.verdict = CBM_CLOSURE_NO_ANSWER, .file = -1};
    if (!s || !s->sealed || file < 0 || file >= s->nfiles || !ref || !ref->name || !ref->name[0]) {
        return none;
    }
    cbm_closure_memo_t *own = memo ? NULL : cbm_closure_memo_new();
    cbm_closure_memo_t *m = memo ? memo : own;
    if (!m || !sc_memo_bind(m, s)) {
        cbm_closure_memo_free(own);
        return none;
    }
    cbm_closure_answer_t a = sc_lookup(s, m, file, ref);
    cbm_closure_memo_free(own);
    return a;
}

/* ── Lookup in a library ─────────────────────────────────────────────── */

/* A library a name can be found in, in a memo: by library, its own declarations
 * first. */
typedef struct {
    int library;
    int def;
    bool own;
    bool torn; /* only past a library that may hide the name (sc_file_t.torn) */
} sc_export_t;

typedef struct {
    sc_export_t *v;
    int n;
    int cap;
} sc_exports_t;

static int sc_export_cmp(const void *a, const void *b) {
    const sc_export_t *x = a;
    const sc_export_t *y = b;
    if (x->library != y->library) {
        return x->library < y->library ? -1 : 1;
    }
    return x->own != y->own ? y->own - x->own : (x->def > y->def) - (x->def < y->def);
}

/* The first export at `library` or past it. */
static int sc_export_at(const sc_export_t *v, int n, int library) {
    int lo = 0;
    while (lo < n) {
        int mid = lo + (n - lo) / PAIR_LEN;
        if (v[mid].library < library) {
            lo = mid + SKIP_ONE;
        } else {
            n = mid;
        }
    }
    return lo;
}

/* The first import at `target` or past it. */
static int sc_import_at(const sc_file_t *f, int target) {
    int lo = 0;
    int hi = f->nimports;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (f->imports[mid]->target < target) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return lo;
}

static bool sc_export_push(cbm_closure_memo_t *m, sc_exports_t *x, sc_export_t e) {
    if (x->n == x->cap) {
        int cap = x->cap ? x->cap * PAIR_LEN : CBM_SZ_4;
        sc_export_t *v = cbm_arena_alloc(&m->arena, (size_t)cap * sizeof(*v));
        if (!v) {
            return false;
        }
        if (x->n) {
            memcpy(v, x->v, (size_t)x->n * sizeof(*v));
        }
        x->v = v;
        x->cap = cap;
    }
    x->v[x->n++] = e;
    return true;
}

/* Where `name` can be found, built once per memo: the libraries that declare
 * it, and of those that export it the ones some library imports. The search
 * goes backwards from each declaration along the exports that let the name
 * through, each library once: first those with no torn one on the way, then the
 * others. A library's own declaration stands before an exported one of the
 * name, so the search ends there. */
static const sc_exports_t *sc_name_exports(const cbm_closure_t *s, cbm_closure_memo_t *m,
                                           const char *name) {
    sc_exports_t *x = cbm_ht_get(m->exports, name);
    if (x) {
        return x;
    }
    x = cbm_arena_alloc(&m->arena, sizeof(*x));
    const char *key = cbm_arena_strdup(&m->arena, name);
    if (!x || !key) {
        return NULL;
    }
    memset(x, 0, sizeof(*x));
    const sc_ivec_t *named = cbm_ht_get(s->by_name, name);
    for (int i = 0; named && i < named->n; i++) {
        m->work++;
        sc_export_t e = {s->files[s->defs[named->v[i]].file].library, named->v[i], true, false};
        if (e.library >= 0 && !sc_export_push(m, x, e)) {
            return NULL;
        }
    }
    int own = x->n;
    if (own > SKIP_ONE) {
        qsort(x->v, (size_t)own, sizeof(*x->v), sc_export_cmp);
    }
    for (int i = 0; i < own && name[0] != '_'; i++) {
        uint32_t mark = sc_memo_epoch(m);
        sc_export_t e = {.def = x->v[i].def};
        int tail = 0;
        m->queue[tail++] = x->v[i].library;
        for (int past_torn = 0; past_torn < 2; past_torn++) {
            e.torn = past_torn;
            for (int head = 0; head < tail; head++) {
                for (const sc_directive_t *d = s->files[m->queue[head]].exporters; d;
                     d = d->next_exporter) {
                    m->work++;
                    const sc_file_t *from = &s->files[d->file];
                    int at = sc_export_at(x->v, own, d->file);
                    if (m->stamp[from->comp] == mark || (from->torn && !past_torn) ||
                        (at < own && x->v[at].library == d->file) || !sc_admits(s, m, d, name)) {
                        continue;
                    }
                    m->stamp[from->comp] = mark;
                    m->queue[tail++] = e.library = d->file;
                    if (from->imported && !sc_export_push(m, x, e)) {
                        return NULL;
                    }
                }
            }
        }
    }
    if (x->n > own) {
        qsort(x->v, (size_t)x->n, sizeof(*x->v), sc_export_cmp);
    }
    cbm_ht_set(m->exports, key, x);
    return x;
}

/* What `library` imports of `name` under `prefix`: each import that shows one
 * of the libraries in `x`, walked from the shorter list. */
static int sc_library_imports(const cbm_closure_t *s, cbm_closure_memo_t *m, int library,
                              const char *prefix, const char *name, const sc_exports_t *x,
                              bool *several, bool *torn) {
    const sc_file_t *f = &s->files[library];
    int def = CBM_NOT_FOUND;
    bool by_name = x->n <= f->nimports;
    for (int i = 0; i < (by_name ? x->n : f->nimports); i++) {
        int k = by_name ? sc_import_at(f, x->v[i].library)
                        : sc_export_at(x->v, x->n, f->imports[i]->target);
        for (; k < (by_name ? f->nimports : x->n); k++) {
            const sc_directive_t *d = f->imports[by_name ? k : i];
            const sc_export_t *e = &x->v[by_name ? i : k];
            m->work++;
            if (d->target != e->library) {
                break;
            }
            if ((prefix ? d->prefix && strcmp(d->prefix, prefix) == 0 : !d->prefix) &&
                sc_admits(s, m, d, name)) {
                *several = *several || (def >= 0 && def != e->def);
                def = e->def;
                *torn = *torn && e->torn;
            }
        }
    }
    return def;
}

cbm_closure_answer_t cbm_closure_library_lookup(const cbm_closure_t *s, cbm_closure_memo_t *m,
                                                int file, const char *prefix, const char *name) {
    cbm_closure_answer_t a = {.verdict = CBM_CLOSURE_NO_ANSWER, .file = -1};
    if (!s || !s->sealed || !m || file < 0 || file >= s->nfiles || !name ||
        s->files[file].library < 0 || !sc_memo_bind(m, s)) {
        return a;
    }
    int library = s->files[file].library;
    const sc_exports_t *x = sc_name_exports(s, m, name);
    if (!x) {
        return a;
    }
    int def = CBM_NOT_FOUND;
    bool several = false;
    bool torn = false; /* something may hide the declaration */
    for (int at = prefix ? x->n : sc_export_at(x->v, x->n, library);
         at < x->n && x->v[at].library == library && x->v[at].own; at++) {
        several = several || def >= 0;
        def = x->v[at].def;
    }
    if (def < 0 && name[0] != '_') {
        torn = true;
        def = sc_library_imports(s, m, library, prefix, name, x, &several, &torn);
        torn = torn || s->files[library].torn;
    }
    if (several) {
        return a;
    }
    if (def < 0) {
        bool extension = !prefix && cbm_closure_library_member(s, library, "extension", name) !=
                                        CBM_CLOSURE_MEMBER_NONE;
        a.verdict = s->files[library].whole && !extension ? CBM_CLOSURE_PROVEN_ABSENT
                                                          : CBM_CLOSURE_NO_ANSWER;
        return a;
    }
    const sc_def_t *d = &s->defs[def];
    a.file = d->file;
    a.qn = d->qn;
    a.via = d->file == file ? CBM_CLOSURE_VIA_OWN : CBM_CLOSURE_VIA_INCLUDE;
    if (!d->qn) {
        a.why = CBM_CLOSURE_WHY_NO_NODE;
        return a;
    }
    a.why = (s->files[d->file].opaque ? CBM_CLOSURE_WHY_OPAQUE : 0) |
            (torn ? CBM_CLOSURE_WHY_UNRESOLVED : 0);
    a.verdict = a.why ? CBM_CLOSURE_POSSIBLE : CBM_CLOSURE_PROVEN;
    a.why |= d->flags & CBM_SCOPE_TYPE ? CBM_CLOSURE_WHY_NO_CALL : 0;
    return a;
}

const char *cbm_closure_file_path(const cbm_closure_t *s, int file) {
    return s && file >= 0 && file < s->nfiles ? s->files[file].rel : NULL;
}

/* ── Inherited members ───────────────────────────────────────────────── */

/* The templates with a member of one name (in the memo arena). */
typedef struct {
    int *by_tin; /* by interval start (known templates only) */
    int *enc;    /* per entry: the nearest earlier entry whose interval holds it, -1 */
    int *by_id;  /* the same templates, by index */
    int n;
} sc_owners_t;

/* The closure the interval sort reads (one sort at a time per thread). */
static _Thread_local const cbm_closure_t *sc_sort_closure;

static int sc_tin_cmp(const void *a, const void *b) {
    int x = sc_sort_closure->tmpls[*(const int *)a].tin;
    int y = sc_sort_closure->tmpls[*(const int *)b].tin;
    return (x > y) - (x < y);
}

/* The templates with a member `name`: a definition inside it that is not
 * static and not private (the members index), a MEMBER of it, a prelude type listing it.
 * Built once per name and memo; NULL: out of memory. */
static const sc_owners_t *sc_owners(const cbm_closure_t *s, cbm_closure_memo_t *m,
                                    const char *name) {
    sc_owners_t *o = cbm_ht_get(m->owners, name);
    if (o) {
        return o;
    }
    sc_ivec_t g = {0};
    bool ok = true;
    const sc_ivec_t *defs = cbm_ht_get(s->by_name, name);
    char key[SC_FULL_MAX];
    for (int i = 0; ok && defs && i < defs->n; i++) {
        const sc_def_t *d = &s->defs[defs->v[i]];
        m->work++;
        if ((d->access & CBM_SCOPE_ACC_PRIVATE) && !(d->access & CBM_SCOPE_ACC_QUALIFIED)) {
            continue; /* private, private[this]: no member of a subclass */
        }
        const char *dot = d->full && !(d->flags & CBM_SCOPE_STATIC) ? strrchr(d->full, '.') : NULL;
        size_t l = dot ? (size_t)(dot - d->full) : 0;
        if (l == 0 || l >= sizeof(key) || !s->files[d->file].row->symbol_imports) {
            continue;
        }
        memcpy(key, d->full, l);
        key[l] = '\0';
        intptr_t at = (intptr_t)cbm_ht_get(s->tkeys, key); /* a class or trait */
        if (at > 0) {
            ok = sc_push(&m->arena, &g, (int)(at - SKIP_ONE));
        }
    }
    const sc_ivec_t *lists[] = {cbm_ht_get(s->mnames, name), cbm_ht_get(s->pnames, name)};
    for (size_t l = 0; l < sizeof(lists) / sizeof(lists[0]); l++) {
        for (int k = 0; ok && lists[l] && k < lists[l]->n; k++) {
            m->work++;
            ok = sc_push(&m->arena, &g, lists[l]->v[k]);
        }
    }
    o = ok ? cbm_arena_alloc(&m->arena, sizeof(*o)) : NULL;
    size_t cap = (size_t)(g.n ? g.n : 1);
    int *st = o ? cbm_arena_alloc(&m->arena, cap * sizeof(int)) : NULL;
    if (o) {
        o->by_id = cbm_arena_alloc(&m->arena, cap * sizeof(int));
        o->by_tin = cbm_arena_alloc(&m->arena, cap * sizeof(int));
        o->enc = cbm_arena_alloc(&m->arena, cap * sizeof(int));
    }
    const char *k = cbm_arena_strdup(&m->arena, name);
    if (!o || !st || !o->by_id || !o->by_tin || !o->enc || !k) {
        return NULL;
    }
    o->n = 0;
    if (g.n > 0) {
        qsort(g.v, (size_t)g.n, sizeof(int), sc_int_cmp);
    }
    for (int i = 0; i < g.n; i++) {
        if (s->tmpls[g.v[i]].tin >= 0 && (o->n == 0 || o->by_id[o->n - SKIP_ONE] != g.v[i])) {
            o->by_id[o->n++] = g.v[i];
        }
    }
    memcpy(o->by_tin, o->by_id, (size_t)o->n * sizeof(int));
    sc_sort_closure = s;
    if (o->n > SKIP_ONE) {
        qsort(o->by_tin, (size_t)o->n, sizeof(int), sc_tin_cmp);
    }
    sc_sort_closure = NULL;
    int top = 0;
    for (int i = 0; i < o->n; i++) { /* intervals nest or lie apart */
        const sc_tmpl_t *x = &s->tmpls[o->by_tin[i]];
        while (top > 0 && s->tmpls[o->by_tin[st[top - SKIP_ONE]]].tout < x->tout) {
            top--;
        }
        o->enc[i] = top > 0 ? st[top - SKIP_ONE] : CBM_NOT_FOUND;
        st[top++] = i;
        m->work++;
    }
    cbm_ht_set(m->owners, k, o);
    return o;
}

/* Whether an owner is an ancestor of template `t`: on its primary chain (the
 * last owner starting before it, then out to the owners around that one), or
 * among its ancestors off the chain (the shorter list searched in the other). */
static bool sc_owner_above(const cbm_closure_t *s, cbm_closure_memo_t *m, const sc_owners_t *o,
                           int t) {
    const sc_tmpl_t *x = &s->tmpls[t];
    int lo = 0;
    int hi = o->n;
    m->work++;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (s->tmpls[o->by_tin[mid]].tin < x->tin) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    for (int k = lo - SKIP_ONE; k >= 0; k = o->enc[k]) {
        m->work++;
        if (s->tmpls[o->by_tin[k]].tout > x->tout) {
            return true;
        }
    }
    const int *a = x->extra.v;
    int na = x->extra.n;
    const int *b = o->by_id;
    int nb = o->n;
    if (na > nb) {
        a = o->by_id;
        na = o->n;
        b = x->extra.v;
        nb = x->extra.n;
    }
    for (int k = 0; k < na; k++) {
        m->work++;
        if (bsearch(&a[k], b, (size_t)nb, sizeof(int), sc_int_cmp)) {
            return true;
        }
    }
    return false;
}

cbm_closure_inherits_t cbm_closure_inherits(const cbm_closure_t *s, cbm_closure_memo_t *memo,
                                            const char *full, bool object, const char *name) {
    if (!s || !s->ancestry_sealed || !full || !name) {
        return CBM_CLOSURE_INHERITS_UNKNOWN;
    }
    int t = sc_tmpl_find(s, full, object);
    if (t < 0) {
        return CBM_CLOSURE_INHERITS_UNKNOWN;
    }
    const sc_tmpl_t *x = &s->tmpls[t];
    if (!x->recorded || x->ndefs != SKIP_ONE || x->unread || !x->known) {
        return CBM_CLOSURE_INHERITS_UNKNOWN;
    }
    cbm_closure_memo_t *m = memo ? memo : cbm_closure_memo_new();
    bool bound = m && sc_memo_bind(m, s);
    if (bound && !m->owners) {
        m->owners = cbm_ht_create(CBM_SZ_64);
    }
    if (bound && !m->inh) {
        m->inh = cbm_ht_create(CBM_SZ_256);
    }
    if (!bound || !m->owners || !m->inh) {
        if (!memo) {
            cbm_closure_memo_free(m);
        }
        return CBM_CLOSURE_INHERITS_UNKNOWN;
    }
    char key[SC_FULL_MAX];
    int kn = sc_key_int(key, sizeof(key), t, name);
    bool keyed = kn > 0;
    intptr_t hit = keyed ? (intptr_t)cbm_ht_get(m->inh, key) : 0;
    cbm_closure_inherits_t r = CBM_CLOSURE_INHERITS_UNKNOWN;
    if (hit > 0) {
        r = (cbm_closure_inherits_t)(hit - SKIP_ONE);
    } else {
        m->work++;
        const sc_owners_t *o = sc_owners(s, m, name);
        if (o && sc_owner_above(s, m, o, t)) {
            r = CBM_CLOSURE_INHERITS_SOME;
        } else if (o) {
            r = CBM_CLOSURE_INHERITS_NONE;
        }
        const char *k = o && keyed ? cbm_arena_strdup(&m->arena, key) : NULL;
        if (k) {
            cbm_ht_set(m->inh, k, (void *)(intptr_t)(r + SKIP_ONE));
        }
    }
    if (!memo) {
        cbm_closure_memo_free(m);
    }
    return r;
}
