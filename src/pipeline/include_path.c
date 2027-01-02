/*
 * include_path.c — the path rule; see include_path.h.
 *
 * Lifted from the parked include-scope branch (round 5, include_scope.c,
 * "2. The include path"): is_join, is_dirname, the listing (is_list,
 * is_list_add, the suffix index), is_pick, is_unique_tail and the import
 * node. The names a listing keeps come from the rows instead of a table per
 * language; evaluated shell and Make paths, run directories and proven
 * absence are not part of this rule.
 */
#include "pipeline/include_path.h"

#include "foundation/arena.h"
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/sha256.h"
#include "graph_buffer/graph_buffer.h"
#include "pipeline/pipeline_internal.h"

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    IP_PATH_MAX = 1024,
    IP_UP_LEN = 3,             /* "../" */
    IP_DART_SCHEME_LEN = 5,    /* "dart:" */
    IP_PACKAGE_SCHEME_LEN = 8, /* "package:" */
    IP_PERL_LIB_LEN = 3,       /* "lib" */
    IP_SEGS_MAX = 512,         /* segments of one Dart URI path */
    IP_WS_DEPTH = 16,          /* nested pub workspaces followed */
};

/* Test seams (include_path.h): the work the rule counts, an insert dropped. */
#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
static _Thread_local uint64_t ip_test_steps;
static _Thread_local int ip_test_drop_at;
static _Thread_local bool ip_test_dropped;
static _Thread_local int ip_test_read_fail_at;
static _Thread_local bool ip_test_read_failed;

void cbm_include_path_test_fail_insert(int nth) {
    ip_test_drop_at = nth;
    ip_test_dropped = false;
}

bool cbm_include_path_test_reset_insert_failure(void) {
    bool fired = ip_test_dropped;
    ip_test_drop_at = 0;
    ip_test_dropped = false;
    return fired;
}

void cbm_include_path_test_fail_read(int nth) {
    ip_test_read_fail_at = nth;
    ip_test_read_failed = false;
}

bool cbm_include_path_test_reset_read_failure(void) {
    bool fired = ip_test_read_failed;
    ip_test_read_fail_at = 0;
    ip_test_read_failed = false;
    return fired;
}

static bool ip_test_read_fail(void) {
    if (ip_test_read_fail_at > 0 && --ip_test_read_fail_at == 0) {
        ip_test_read_failed = true;
        return true;
    }
    return false;
}

uint64_t cbm_include_path_test_steps(void) {
    return ip_test_steps;
}

static bool ip_test_drop(void) {
    if (ip_test_drop_at > 0 && --ip_test_drop_at == 0) {
        ip_test_dropped = true;
        return true;
    }
    return false;
}

static _Thread_local int ip_test_answers_fail_at;
static _Thread_local bool ip_test_answers_failed;
static _Thread_local uint64_t ip_test_probes;

void cbm_include_path_test_fail_answers(int nth) {
    ip_test_answers_fail_at = nth;
    ip_test_answers_failed = false;
}

bool cbm_include_path_test_reset_answers_failure(void) {
    bool fired = ip_test_answers_failed;
    ip_test_answers_fail_at = 0;
    ip_test_answers_failed = false;
    return fired;
}

static bool ip_test_answers_fail(void) {
    if (ip_test_answers_fail_at > 0 && --ip_test_answers_fail_at == 0) {
        ip_test_answers_failed = true;
        return true;
    }
    return false;
}

uint64_t cbm_include_path_test_probes(void) {
    return ip_test_probes;
}
#define IP_COUNT() (ip_test_steps++)
#define IP_PROBE() (ip_test_probes++)
#else
#define ip_test_drop() false
#define ip_test_read_fail() false
#define ip_test_answers_fail() false
#define IP_COUNT() ((void)0)
#define IP_PROBE() ((void)0)
#endif

/* ── Rows ────────────────────────────────────────────────────────────── */

static const char *const IP_PROTO_SUFFIXES[] = {".proto", NULL};
static const char *const IP_MAKE_SUFFIXES[] = {".mk", ".make", NULL};
static const char *const IP_MAKE_PREFIXES[] = {"Makefile", "makefile", "GNUmakefile", NULL};
static const char *const IP_DART_SUFFIXES[] = {".dart", NULL};
static const char *const IP_DART_ROOTS[] = {"pubspec.yaml", "pubspec_overrides.yaml", NULL};
static const char *const IP_PERL_SUFFIXES[] = {".pm", ".pl", NULL};
static const char IP_PUB_OVERRIDES[] = "pubspec_overrides.yaml";

static const cbm_include_path_row_t IP_ROWS[] = {
    /* Protobuf: `import "a/b.proto"` names the one indexed file that is that
     * path or ends with it. When several do, the file beside the importer is
     * only a guess (protoc reads the one under its -I root). A row that names
     * no `.proto` file, or a path protoc refuses, is not read as a path. */
    {.lang = CBM_LANG_PROTOBUF,
     .suffixes = IP_PROTO_SUFFIXES,
     .path_needs_suffix = true,
     .virtual_path = true,
     .base_file_dir = true,
     .whole_path_tail = true},
    /* Make: `include x.mk` names the file from the makefile's directory or
     * the repository root, and only when exactly one of them is a file. Below
     * the root that is a guess: GNU make reads a relative include from the
     * directory it runs in, which the index does not know. */
    {.lang = CBM_LANG_MAKEFILE,
     .suffixes = IP_MAKE_SUFFIXES,
     .prefixes = IP_MAKE_PREFIXES,
     .base_file_dir = true,
     .base_root = true,
     .exactly_one = true},
    /* CFML reads relative templates beside the includer. A leading slash
     * uses a server mapping, so use Protobuf's unique whole-path tail rule.
     * The fallback filter passes CFML: templates are always decided, other imports are no path. */
    {.lang = CBM_LANG_CFML, .base_file_dir = true, .whole_path_tail = true},
    /* Dart: `import 'package:dio/dio.dart'` names lib/dio.dart of the package
     * dio as the importer's own pubspec.yaml resolves it; `import 'src/a.dart'`
     * the file relative to the importing library; `dart:` an SDK library,
     * never a repository file. */
    {.lang = CBM_LANG_DART,
     .suffixes = IP_DART_SUFFIXES,
     .root_names = IP_DART_ROOTS,
     .dart_uri = true},
    /* Perl: `use My::Other` names My/Other.pm below a directory of @INC. */
    {.lang = CBM_LANG_PERL, .suffixes = IP_PERL_SUFFIXES, .perl_module = true},
};

const cbm_include_path_row_t *cbm_include_path_row(CBMLanguage lang) {
    for (size_t i = 0; i < sizeof(IP_ROWS) / sizeof(IP_ROWS[0]); i++) {
        if (IP_ROWS[i].lang == lang) {
            return &IP_ROWS[i];
        }
    }
    return NULL;
}

static bool ip_has_suffix(const char *name, const char *suffix) {
    size_t n = strlen(name);
    size_t s = strlen(suffix);
    return n > s && strcmp(name + n - s, suffix) == 0;
}

static bool ip_row_names(const cbm_include_path_row_t *row, const char *name) {
    for (const char *const *s = row->suffixes; s && *s; s++) {
        if (ip_has_suffix(name, *s)) {
            return true;
        }
    }
    for (const char *const *p = row->prefixes; p && *p; p++) {
        if (strncmp(name, *p, strlen(*p)) == 0) {
            return true;
        }
    }
    for (const char *const *r = row->root_names; r && *r; r++) {
        if (strcmp(name, *r) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_include_path_listed_name(const char *name) {
    for (size_t i = 0; name && i < sizeof(IP_ROWS) / sizeof(IP_ROWS[0]); i++) {
        if (ip_row_names(&IP_ROWS[i], name)) {
            return true;
        }
    }
    return false;
}

/* A root name of some row ("pubspec.yaml"). */
static bool ip_root_name(const char *name) {
    for (size_t i = 0; name && i < sizeof(IP_ROWS) / sizeof(IP_ROWS[0]); i++) {
        for (const char *const *r = IP_ROWS[i].root_names; r && *r; r++) {
            if (strcmp(name, *r) == 0) {
                return true;
            }
        }
    }
    return false;
}

bool cbm_include_path_root_file(const char *rel) {
    const char *base = rel ? strrchr(rel, '/') : NULL;
    base = base ? base + SKIP_ONE : rel;
    return base && ip_root_name(base);
}

/* A name the Perl row keeps. */
static bool ip_perl_name(const char *name) {
    const cbm_include_path_row_t *row = cbm_include_path_row(CBM_LANG_PERL);
    return name && row && ip_row_names(row, name);
}

/* A name a row other than Dart's and Perl's keeps: a Protobuf or Make suffix or prefix
 * (CFML keeps none of its own). This is main's set of listed names: the Make
 * and Protobuf candidates are gated by it, and only its paths go into the
 * suffix tables. Not a Dart file or a pubspec: the Dart row lists those for its
 * own answers, and no Make or Protobuf answer may change because it does. Not
 * a Perl file either, for the same reason. */
static bool ip_path_row_name(const char *name) {
    for (size_t i = 0; name && i < sizeof(IP_ROWS) / sizeof(IP_ROWS[0]); i++) {
        if (!IP_ROWS[i].dart_uri && !IP_ROWS[i].perl_module && ip_row_names(&IP_ROWS[i], name)) {
            return true;
        }
    }
    return false;
}

/* A listed name whose indexed SET decides an answer for other paths: a name a
 * base or tail row keeps (Protobuf, Make, Perl: a file elsewhere can make a tail
 * ambiguous or a base exist), or a root name. Not a Dart file: a Dart URI
 * names one exact path, so deleting a Dart file changes only the answers that
 * named that file, whose importers had their edges into it. */
static bool ip_keyed_name(const char *name) {
    return ip_path_row_name(name) || ip_perl_name(name) || ip_root_name(name);
}

/* ── Paths ───────────────────────────────────────────────────────────── */

/* `rel` (./ and ../ allowed) inside repository directory `base` ("" = the
 * root), normalized into out; false when it leaves the repository or does
 * not fit. */
static bool ip_join(char *out, size_t sz, const char *base, const char *rel) {
    size_t n = 0;
    out[0] = '\0';
    const char *parts[2] = {base, rel};
    for (int k = 0; k < 2; k++) {
        for (const char *p = parts[k]; p && *p;) {
            while (*p == '/') {
                p++;
            }
            size_t sl = strcspn(p, "/");
            if (sl == 0) {
                break;
            }
            if (sl == 1 && p[0] == '.') {
                p += sl;
                continue;
            }
            if (sl == 2 && p[0] == '.' && p[1] == '.') {
                if (n == 0) {
                    return false;
                }
                while (n > 0 && out[n - 1] != '/') {
                    n--;
                }
                if (n > 0) {
                    n--;
                }
                out[n] = '\0';
                p += sl;
                continue;
            }
            if (n + sl + 2 > sz) {
                return false;
            }
            if (n) {
                out[n++] = '/';
            }
            memcpy(out + n, p, sl);
            n += sl;
            out[n] = '\0';
            p += sl;
        }
    }
    return n > 0;
}

/* The directory of rel ("" at the root); false when it does not fit. */
static bool ip_dirname(char *out, size_t sz, const char *rel) {
    const char *slash = strrchr(rel, '/');
    size_t n = slash ? (size_t)(slash - rel) : 0;
    if (n >= sz) {
        return false;
    }
    memcpy(out, rel, n);
    out[n] = '\0';
    return true;
}

/* ── The universe: the run's indexed files ───────────────────────────── */

typedef struct {
    const char *path; /* the one path with this tail, or the first of several */
    int n;
} ip_tail_t;

/* Where a pubspec says a dependency comes from. */
typedef enum {
    IP_SRC_PLAIN = 0, /* a version constraint, or none: pub's default host */
    IP_SRC_PATH,      /* `path:` a directory */
    IP_SRC_EXTERNAL,  /* `git:`, `hosted:` with a URL, `sdk:` */
    IP_SRC_UNKNOWN,   /* a form the reader does not take */
} ip_src_t;

enum { IP_SEC_DEPS = 0, IP_SEC_DEV = 1, IP_SEC_OVERRIDES = 2, IP_SEC_COUNT = 3 };

typedef struct ip_dep {
    const char *name;
    const char *path; /* IP_SRC_PATH: as written */
    ip_src_t src;
    bool hosted_open; /* `hosted:` with nested keys, no `url:` seen yet */
    struct ip_dep *next;
} ip_dep_t;

typedef struct ip_str {
    const char *s;
    struct ip_str *next;
} ip_str_t;

typedef struct ip_pkg ip_pkg_t;

/* The package one name stands for in a resolution. */
typedef enum {
    IP_RES_DIR,       /* a package of the repository */
    IP_RES_EXTERNAL,  /* git, a hosted URL, the SDK */
    IP_RES_PLAIN,     /* a version constraint: pub's default host (the convention class) */
    IP_RES_UNDECIDED, /* two sources, a form the reader does not take, a path it cannot follow */
    IP_RES_ABSENT,    /* listed by no package the walk reached */
} ip_res_kind_t;

typedef enum {
    IP_VIA_MEMBER = 0, /* a package of the resolution itself (the root, a workspace member) */
    IP_VIA_PATH,       /* a path dependency of one of those */
    IP_VIA_TRANSITIVE, /* a path dependency of a path dependency */
} ip_via_t;

typedef struct {
    ip_res_kind_t kind;
    ip_via_t via;
    const ip_pkg_t *pkg; /* IP_RES_DIR */
    bool whole;          /* IP_RES_ABSENT: every package the walk reached was read */
} ip_res_t;

/* One name's answer in a root's resolution, kept after the walk: the name
 * (a universe string), its package, its kind and how it was reached. */
typedef struct {
    const char *name; /* NULL: an empty slot */
    const ip_pkg_t *pkg;
    uint32_t h;
    uint8_t kind; /* ip_res_kind_t */
    uint8_t via;  /* ip_via_t */
} ip_answer_t;

/* A resolution root's parts, made on its first question (under the
 * universe's lock): the packages of the resolution itself (the root and its
 * workspace members), their overrides, and its answers. The first question
 * walks the root's closure once, level by level, keeping the walk's state (a
 * name table with the sources found per name, the packages reached, the next
 * level) in an arena of that question; when the walk is done, only the
 * answers are kept (an open-addressed array, one slot per name of the
 * closure) and the walk's state is freed. */
typedef struct ip_root {
    const ip_pkg_t **self; /* the root first */
    int n_self;
    int cap_self;
    bool unread;         /* a package of the resolution itself not read whole: every answer NONE */
    bool whole;          /* every member listed is indexed and named */
    CBMHashTable *ov;    /* override name -> ip_ovr_t */
    CBMHashTable *names; /* during the walk: name -> ip_name_t, every name it has met */
    CBMHashTable *seen;  /* during the walk: package directory -> package reached */
    CBMArena *walk;      /* during the walk: the arena of its name entries */
    const ip_pkg_t **level; /* the walk's next level */
    int n_level;
    int cap_level;
    int depth;  /* the level the walk takes next */
    bool lost;  /* a package reached was not read, or an entry could not be followed */
    bool done;  /* the walk has reached the whole closure */
    bool clash; /* a name has two known sources: pub refuses the resolution, every answer NONE */
    ip_res_t absent;  /* when done: the answer for a name the walk never met */
    ip_answer_t *ans; /* when done: the answers, cap_ans slots (a power of two), or NULL */
    uint32_t cap_ans;
    ip_res_t res; /* the last answer looked up (read under the universe's lock) */
} ip_root_t;

/* The indexed pubspecs that carry one name. */
typedef struct {
    int n;
    const ip_pkg_t *first;
} ip_pubname_t;

/* One indexed pubspec.yaml: its package, read once. */
struct ip_pkg {
    const char *dir;    /* "." at the repository root */
    const char *lib;    /* "lib" at the root, else "<dir>/lib" */
    const char *name;   /* NULL when `name:` is no identifier */
    bool name_seen;     /* a `name:` line was read */
    bool name_unsure;   /* ... with a value the reader cannot decode (pub may read a name) */
    bool read;          /* every line the rule needs was read */
    bool member;        /* `resolution: workspace` */
    bool members_whole; /* every `workspace:` entry is a directory the rule reads */
    ip_str_t *members;  /* `workspace:` entries, as repository directories */
    ip_dep_t *secs[IP_SEC_COUNT];
    bool ovfile;     /* a pubspec_overrides.yaml (read into a package of its own) */
    bool has_ov_key; /* ... that holds a `dependency_overrides:` key */
    ip_pkg_t *root;  /* the package whose resolution it shares; NULL: unknown */
    ip_root_t *rs;   /* at a resolution root: its parts, made on the first question */
    uint64_t walk;   /* the walk that reached it last (under the universe's lock) */
};

struct cbm_include_universe {
    CBMArena arena;
    CBMHashTable *listed; /* rel -> non-NULL */
    CBMHashTable *tails;  /* every path suffix on a '/' boundary -> ip_tail_t */
    /* the same suffixes in lower case: a path that matches one only when case
     * is ignored is not known absent (a case-insensitive disk opens it) */
    CBMHashTable *ftails;
    CBMHashTable *pkgs;  /* package directory -> ip_pkg_t */
    CBMHashTable *ws_of; /* workspace member directory -> the ip_pkg_t listing it */
    /* package directory -> ip_pkg_t of its pubspec_overrides.yaml (its
     * dependency_overrides replace the pubspec's) */
    CBMHashTable *ovfiles;
    CBMHashTable *pub_names; /* package name -> ip_pubname_t (the convention class) */
    ip_pkg_t **pkg_list;
    int n_pkgs;
    int cap_pkgs;
    /* indexed pubspecs whose path did not fit: a directory that long may hold
     * the package of a file below it */
    int long_pubs;
    /* indexed pubspec.yaml files whose name the reader did not take (unread
     * before `name:`, larger than 1 MB, a path that did not fit, a name it
     * does not take): each may carry any name, so while one is indexed no name
     * is known to have exactly one package, or none, in the repository */
    int unnamed_pubs;
    /* false when an indexed path of a keyed name (ip_keyed_name) did not fit
     * the rule's buffers: then no uniqueness and no absence is proven for the
     * tail and base rows. A Dart file that does not fit changes nothing: no
     * URI the rule reads can name it (its candidate does not fit either). */
    bool complete;
    bool perl_complete; /* the same for the Perl row's names */
    bool all_paths;     /* CFML templates can name any indexed file */
    /* an insert into a table failed (no memory): every answer is NONE. Atomic:
     * a Dart walk may set it (under the lock) while any question reads it
     * (without the lock); only ip_fail and ip_failed touch it */
    _Atomic bool failed;
    /* a Dart manifest could not be read at all (opened, or no memory): every
     * Dart answer is NONE; the Protobuf, Make and CFML answers read no
     * manifest and stay decided */
    bool dart_failed;
    uint64_t tail_steps; /* suffix keys made while building */
    /* the resolutions are made on demand: their parts and the walk counter
     * are written under this lock (a question may come from any worker) */
    cbm_mutex_t lock;
    uint64_t walks;
};

/* The failed flag (relaxed: it only turns answers into NONE; what a walk wrote
 * is read under the lock that ordered it). */
static void ip_fail(cbm_include_universe_t *u) {
    atomic_store_explicit(&u->failed, true, memory_order_relaxed);
}

static bool ip_failed(const cbm_include_universe_t *u) {
    return atomic_load_explicit(&u->failed, memory_order_relaxed);
}

static bool ip_has_cfml(const cbm_file_info_t *files, int count) {
    for (int i = 0; files && i < count; i++) {
        if (files[i].language == CBM_LANG_CFML) {
            return true;
        }
    }
    return false;
}

void cbm_include_universe_free(cbm_include_universe_t *u) {
    if (!u) {
        return;
    }
    for (int i = 0; i < u->n_pkgs; i++) {
        ip_root_t *rs = u->pkg_list[i]->rs;
        if (rs) {
            cbm_ht_free(rs->ov);
            if (rs->names) {
                cbm_ht_free(rs->names);
            }
            if (rs->seen) {
                cbm_ht_free(rs->seen);
            }
            cbm_free(CBM_MEM_CLASS_OTHER, (void *)rs->self);
            cbm_free(CBM_MEM_CLASS_OTHER, (void *)rs->level);
            cbm_free(CBM_MEM_CLASS_OTHER, rs->ans);
        }
    }
    cbm_mutex_destroy(&u->lock);
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)u->pkg_list);
    CBMHashTable *tables[] = {u->listed, u->tails,     u->ftails, u->pkgs,
                              u->ws_of,  u->pub_names, u->ovfiles};
    for (size_t i = 0; i < sizeof(tables) / sizeof(tables[0]); i++) {
        if (tables[i]) {
            cbm_ht_free(tables[i]);
        }
    }
    cbm_arena_destroy(&u->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, u);
}

uint64_t cbm_include_universe_tail_steps(const cbm_include_universe_t *u) {
    return u ? u->tail_steps : 0;
}

/* One insert, checked: cbm_ht_set reports no failed allocation, so the value
 * is read back. A failed insert marks the universe failed (every answer
 * NONE: a lost key would read as an absent file or package). */
static bool ip_set(cbm_include_universe_t *u, CBMHashTable *ht, const char *key, void *val) {
    if (!ip_test_drop()) {
        (void)cbm_ht_set(ht, key, val);
    }
    if (cbm_ht_get(ht, key) != val) {
        ip_fail(u);
        return false;
    }
    return true;
}

/* "a/B.proto" -> "a/b.proto" (ASCII) into out; false when it does not fit. */
static bool ip_fold_into(char *out, size_t sz, const char *p) {
    size_t n = strlen(p);
    if (n >= sz) {
        return false;
    }
    for (size_t i = 0; i <= n; i++) {
        char c = p[i];
        out[i] = (c >= 'A' && c <= 'Z') ? (char)(c - 'A' + 'a') : c;
    }
    return true;
}

/* One indexed path, building only: into the set; into the exact suffix index
 * (`tails`) for a name a base or tail row keeps and for any path a CFML
 * template may name (a repository with a CFML file); into the case-folded
 * suffix index (`folded`) for a base or tail row's name only (CFML consults
 * the exact index, so its additional paths stay out of the absence proof). A
 * Dart path or a pubspec goes into the set only, unless a CFML template may
 * name it: a Dart answer reads the exact listed path. */
static bool ip_list_add(cbm_include_universe_t *u, const char *path, bool tails, bool folded) {
    const char *rel = cbm_arena_strdup(&u->arena, path);
    if (!rel) {
        return false;
    }
    if (folded) {
        char fold[IP_PATH_MAX];
        if (!ip_fold_into(fold, sizeof(fold), rel)) {
            return false;
        }
        const char *f = cbm_arena_strdup(&u->arena, fold);
        if (!f) {
            return false;
        }
        for (const char *p = f; p;) {
            if (!ip_set(u, u->ftails, p, (void *)f)) {
                return true; /* failed: marked */
            }
            const char *slash = strchr(p, '/');
            p = slash ? slash + SKIP_ONE : NULL;
        }
    }
    if (!ip_set(u, u->listed, rel, (void *)rel) || !tails) {
        return true; /* failed: marked; or the set only */
    }
    for (const char *p = rel; p;) {
        u->tail_steps++;
        IP_COUNT();
        ip_tail_t *e = cbm_ht_get(u->tails, p);
        if (!e) {
            e = cbm_arena_alloc(&u->arena, sizeof(*e));
            if (!e) {
                return false;
            }
            e->path = rel;
            e->n = 0;
            if (!ip_set(u, u->tails, p, e)) { /* p points into rel: arena-owned */
                return true;
            }
        }
        e->n++;
        const char *slash = strchr(p, '/');
        p = slash ? slash + SKIP_ONE : NULL;
    }
    return true;
}

enum { IP_READ_OK = 0, IP_READ_TOO_BIG = 1, IP_READ_FAILED = 2 };

/* The bytes of an indexed manifest (1 MB at most, as the package map reads
 * it; "" for an empty file), core-owned, into *out. IP_READ_TOO_BIG: larger;
 * IP_READ_FAILED: it could not be opened or read, or no memory. */
static int ip_read_manifest(const char *path, char **out) {
    *out = NULL;
    FILE *f = path && !ip_test_read_fail() ? cbm_fopen(path, "rb") : NULL;
    if (!f) {
        return IP_READ_FAILED;
    }
    long size = fseek(f, 0, SEEK_END) == 0 ? ftell(f) : -1;
    int rc = size < 0 || fseek(f, 0, SEEK_SET) != 0 ? IP_READ_FAILED : IP_READ_OK;
    if (rc == IP_READ_OK && size > (long)CBM_SZ_1K * CBM_SZ_1K) {
        rc = IP_READ_TOO_BIG;
    }
    char *buf = rc == IP_READ_OK ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)size + SKIP_ONE) : NULL;
    if (rc == IP_READ_OK && (!buf || fread(buf, SKIP_ONE, (size_t)size, f) != (size_t)size)) {
        rc = IP_READ_FAILED;
    }
    if (rc == IP_READ_OK) {
        buf[size] = '\0';
        *out = buf;
    } else {
        cbm_free(CBM_MEM_CLASS_OTHER, buf);
    }
    (void)fclose(f);
    return rc;
}

/* ── Dart packages: the pubspec reader ───────────────────────────────── */

/* A Dart package name: an identifier, bare or in one pair of matching quotes,
 * into out. False for anything else. */
static bool ip_pub_name(const char *raw, char *out, size_t out_sz) {
    size_t n = strlen(raw);
    if (n >= PAIR_LEN + SKIP_ONE && (raw[0] == '"' || raw[0] == '\'') &&
        raw[n - SKIP_ONE] == raw[0]) {
        raw++;
        n -= PAIR_LEN;
    }
    if (n == 0 || n >= out_sz || (raw[0] >= '0' && raw[0] <= '9')) {
        return false;
    }
    for (size_t i = 0; i < n; i++) {
        char c = raw[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '_')) {
            return false;
        }
    }
    memcpy(out, raw, n);
    out[n] = '\0';
    return true;
}

/* A scalar without its one pair of quotes, in place. */
static char *ip_unquote(char *v) {
    size_t n = strlen(v);
    if (n >= PAIR_LEN && (v[0] == '"' || v[0] == '\'') && v[n - SKIP_ONE] == v[0]) {
        v[n - SKIP_ONE] = '\0';
        return v + SKIP_ONE;
    }
    return v;
}

/* A value the reader cannot take as a plain scalar: a flow collection, a
 * block scalar, an anchor, alias or tag. */
static bool ip_yaml_complex(const char *v) {
    return v[0] == '{' || v[0] == '[' || v[0] == '|' || v[0] == '>' || v[0] == '&' || v[0] == '*' ||
           v[0] == '!';
}

/* A value that opens a quote, `[` or `{` and does not close it on its own
 * line (its comment cut): the lines after it belong to the value, so no key
 * on them can be told from it. The Dart SDK 3.14.1's `dart pub get` takes a
 * quoted value continued over the next lines, at column 0 too, as one value
 * (a `dependency_overrides:` line inside it is no key), and refuses a `[` or
 * `{` continued at column 0; a line reader would take that line as a key. A
 * quote opens only where a scalar starts; `\` escapes in double quotes, a
 * doubled quote in single ones. A plain scalar opens nothing. */
static bool ip_yaml_open(const char *v) {
    if (v[0] != '"' && v[0] != '\'' && v[0] != '[' && v[0] != '{') {
        return false;
    }
    int depth = 0;
    char q = 0;
    for (const char *s = v; *s; s++) {
        if (q == '"') {
            if (*s == '\\' && s[1]) {
                s++;
            } else if (*s == '"') {
                q = 0;
            }
        } else if (q == '\'') {
            if (*s == '\'' && s[1] == '\'') {
                s++;
            } else if (*s == '\'') {
                q = 0;
            }
        } else if ((*s == '"' || *s == '\'') && (s == v || strchr("[{,: ", s[-1]))) {
            q = *s;
        } else if (*s == '[' || *s == '{') {
            depth++;
        } else if (*s == ']' || *s == '}') {
            depth--;
        }
    }
    return q != 0 || depth > 0;
}

typedef struct {
    int indent;
    bool item; /* `- value` */
    char *key; /* NULL for an item or a line with no key */
    char *val; /* "" when none */
} ip_yline_t;

/* One line (in place): its indent, `key: value` or `- value`, the comment
 * cut. 0: blank or a comment; 1: a key or an item; 2: some other content
 * (a continued scalar); -1: a tab in the indent. */
static int ip_yaml_line(char *line, ip_yline_t *out) {
    int ind = 0;
    while (line[ind] == ' ') {
        ind++;
    }
    if (line[ind] == '\t') {
        return -1;
    }
    char *c = line + ind;
    char q = 0;
    for (char *s = c; *s; s++) {
        if (q) {
            q = *s == q ? 0 : q;
        } else if ((*s == '"' || *s == '\'') && (s == c || s[-1] == ' ' || s[-1] == ':')) {
            q = *s;
        } else if (*s == '#' && (s == c || s[-1] == ' ' || s[-1] == '\t')) {
            *s = '\0';
            break;
        }
    }
    size_t n = strlen(c);
    while (n > 0 && (c[n - 1] == ' ' || c[n - 1] == '\t' || c[n - 1] == '\r')) {
        c[--n] = '\0';
    }
    if (n == 0) {
        return 0;
    }
    out->indent = ind;
    out->item = false;
    out->key = NULL;
    out->val = c + n;
    if (c[0] == '-' && (c[1] == ' ' || c[1] == '\0')) {
        out->item = true;
        out->val = c[1] ? c + PAIR_LEN : c + SKIP_ONE;
        while (*out->val == ' ') {
            out->val++;
        }
        return 1;
    }
    char *colon = NULL;
    if (c[0] == '"' || c[0] == '\'') {
        char *close = strchr(c + SKIP_ONE, c[0]);
        colon = close && close[1] == ':' ? close + SKIP_ONE : NULL;
    } else {
        for (char *s = c; *s && !colon; s++) {
            colon = *s == ':' && (s[1] == ' ' || s[1] == '\0') ? s : NULL;
        }
    }
    if (!colon || colon == c) {
        return PAIR_LEN;
    }
    *colon = '\0';
    /* `key :` names key: pub reads `dependency_overrides :` as the section
     * (a blank before the colon of a section or an entry key) */
    for (char *e = colon; e > c && (e[-1] == ' ' || e[-1] == '\t'); e--) {
        e[-1] = '\0';
    }
    out->key = ip_unquote(c);
    out->val = colon + SKIP_ONE;
    while (*out->val == ' ') {
        out->val++;
    }
    return 1;
}

enum { IP_URI_LEAVES = -1, IP_URI_DIR = 0, IP_URI_FILE = 1 };

static int ip_uri_join(char *out, size_t sz, const char *base, const char *ref, bool clamp,
                       bool *clamped);

/* `rel` of a pubspec (a dependency's `path:`, a `workspace:` entry) from the
 * package directory `dir` ("." at the root), normalized into out ("." for
 * the root); false when it is absolute, leaves the repository, or does not
 * fit. */
static bool ip_pkg_join(char *out, size_t sz, const char *dir, const char *rel) {
    if (!rel[0] || rel[0] == '/' || strpbrk(rel, "\\:") || sz < PAIR_LEN) {
        return false;
    }
    bool clamped = false;
    if (ip_uri_join(out, sz, strcmp(dir, ".") == 0 ? "" : dir, rel, false, &clamped) ==
        IP_URI_LEAVES) {
        return false;
    }
    if (!out[0]) {
        memcpy(out, ".", PAIR_LEN); /* the root itself */
    }
    return true;
}

typedef struct {
    cbm_include_universe_t *u;
    ip_pkg_t *pk;
    int sec;          /* -1 none, else IP_SEC_*; IP_SEC_COUNT: `workspace:` */
    int entry_indent; /* the indent of a section's entries */
    int sub_indent;   /* the indent of an entry's keys */
    ip_dep_t *cur;
    bool map_open;     /* the entry's last key opened a map (`git:`, `hosted:`) */
    bool entry_scalar; /* the entry's line held a value (`foo: ^1.0.0`): nothing may follow below */
    unsigned keys;     /* the entry's keys seen (IP_KEY_*), a map's under it in the high bits */
    CBMHashTable *names[IP_SEC_COUNT]; /* each section's entry names (a name twice: not read) */
    CBMHashTable *root_keys;           /* the root's keys (a key twice: not read) */
    bool ok;                           /* no allocation failed */
} ip_yread_t;

/* An entry's keys and the keys of a `git:` or `hosted:` map under it, each
 * allowed once (YAML refuses a mapping key twice: pub "Duplicate mapping key"). */
enum {
    IP_KEY_VERSION = 1U << 0,
    IP_KEY_PATH = 1U << 1,
    IP_KEY_GIT = 1U << 2,
    IP_KEY_SDK = 1U << 3,
    IP_KEY_HOSTED = 1U << 4,
    IP_KEY_MAP_URL = 1U << 8,
    IP_KEY_MAP_REF = 1U << 9,
    IP_KEY_MAP_PATH = 1U << 10,
    IP_KEY_MAP_NAME = 1U << 11,
};

/* The bit of a key, of the entry or of the map under it; 0 for another key. */
static unsigned ip_key_bit(const char *key, bool in_map) {
    static const struct {
        const char *k;
        unsigned entry;
        unsigned map;
    } bits[] = {{"version", IP_KEY_VERSION, 0}, {"path", IP_KEY_PATH, IP_KEY_MAP_PATH},
                {"git", IP_KEY_GIT, 0},         {"sdk", IP_KEY_SDK, 0},
                {"hosted", IP_KEY_HOSTED, 0},   {"url", 0, IP_KEY_MAP_URL},
                {"ref", 0, IP_KEY_MAP_REF},     {"name", 0, IP_KEY_MAP_NAME}};
    for (size_t i = 0; i < sizeof(bits) / sizeof(bits[0]); i++) {
        if (strcmp(key, bits[i].k) == 0) {
            return in_map ? bits[i].map : bits[i].entry;
        }
    }
    return 0;
}

/* `key` taken once in the table `*ht` (made on first use); false when it is
 * there already (a key twice) or the table cannot be made (r->ok false). */
static bool ip_key_once(ip_yread_t *r, CBMHashTable **ht, const char *key) {
    if (!*ht && !(*ht = cbm_ht_create(CBM_SZ_16))) {
        r->ok = false;
        return false;
    }
    if (cbm_ht_get(*ht, key)) {
        return false;
    }
    (void)cbm_ht_set(*ht, key, (void *)key);
    if (cbm_ht_get(*ht, key) != key) {
        r->ok = false;
        return false;
    }
    return true;
}

/* A plain root key: letters, digits and underscores, and a hyphen after the
 * first (no known key has one, YAML reads a hyphenated plain scalar as
 * itself, and dart reads a pubspec with such a key), after the one pair of
 * quotes an exact key may have. */
static bool ip_plain_key(const char *k) {
    if (!k || !k[0] || k[0] == '-') {
        return false;
    }
    for (const char *s = k; *s; s++) {
        if (!((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || (*s >= '0' && *s <= '9') ||
              *s == '_' || *s == '-')) {
            return false;
        }
    }
    return true;
}

static void ip_dep_close(ip_yread_t *r) {
    if (r->cur && r->sec >= 0 && r->sec < IP_SEC_COUNT) {
        r->cur->next = r->pk->secs[r->sec];
        r->pk->secs[r->sec] = r->cur;
    }
    r->cur = NULL;
}

/* A key line at the root of the pubspec. */
static void ip_yaml_root(ip_yread_t *r, const ip_yline_t *l, unsigned *seen) {
    static const char *const keys[] = {"dependencies", "dev_dependencies", "dependency_overrides"};
    ip_pkg_t *pk = r->pk;
    r->sec = -1;
    r->entry_indent = -1;
    if (pk->ovfile && strcmp(l->key, keys[IP_SEC_OVERRIDES]) != 0) {
        pk->read = false; /* pub refuses another key there */
        return;
    }
    if (strcmp(l->key, "name") == 0) {
        char pname[IP_PATH_MAX];
        pk->read = pk->read && !(*seen & (1U << IP_SEC_COUNT)); /* `name:` twice */
        *seen |= 1U << IP_SEC_COUNT;
        pk->name = NULL;
        if (ip_pub_name(l->val, pname, sizeof(pname))) {
            pk->name = cbm_arena_strdup(&r->u->arena, pname);
            r->ok = r->ok && pk->name;
        }
        /* a value the reader cannot decode may still be an identifier to pub:
         * none on this line (an indented one may follow), a tag, anchor,
         * alias, block scalar, an escape in double quotes. A plain scalar,
         * single quotes, double quotes without an escape, a flow map or list
         * (a template's `{{name}}`) are read as written: no package name */
        const char *v = l->val;
        pk->name_seen = true;
        pk->name_unsure =
            !pk->name && (!v[0] || strchr("!&*|>", v[0]) || (v[0] == '"' && strchr(v, '\\')));
        return;
    }
    if (strcmp(l->key, "resolution") == 0) {
        char v[CBM_SZ_64];
        snprintf(v, sizeof(v), "%s", l->val);
        pk->read = pk->read && !ip_yaml_complex(l->val) && !(*seen & (1U << (IP_SEC_COUNT + 1)));
        *seen |= 1U << (IP_SEC_COUNT + 1);
        pk->member = strcmp(ip_unquote(v), "workspace") == 0;
        return;
    }
    if (strcmp(l->key, "workspace") == 0) {
        /* a flow list, or the key twice: not read */
        pk->read = pk->read && !l->val[0] && !(*seen & (1U << (IP_SEC_COUNT + PAIR_LEN)));
        *seen |= 1U << (IP_SEC_COUNT + PAIR_LEN);
        r->sec = IP_SEC_COUNT;
        return;
    }
    for (int s = 0; s < IP_SEC_COUNT; s++) {
        if (strcmp(l->key, keys[s]) == 0) {
            /* a key twice, or a section the reader cannot take as a block map */
            pk->read =
                pk->read && !(*seen & (1U << s)) && (!l->val[0] || strcmp(l->val, "{}") == 0);
            *seen |= 1U << s;
            pk->has_ov_key = pk->has_ov_key || s == IP_SEC_OVERRIDES;
            r->sec = l->val[0] ? -1 : s;
            return;
        }
    }
}

/* A `workspace:` entry. */
static void ip_yaml_member(ip_yread_t *r, const ip_yline_t *l) {
    char raw[IP_PATH_MAX];
    char dir[IP_PATH_MAX];
    snprintf(raw, sizeof(raw), "%s", l->val);
    const char *v = ip_unquote(raw);
    if (!l->item || !v[0] || ip_yaml_complex(v) || strpbrk(v, "*?[]{}") ||
        !ip_pkg_join(dir, sizeof(dir), r->pk->dir, v)) {
        r->pk->read = false; /* a glob, or a form the reader does not take */
        return;
    }
    /* pub refuses a member outside the workspace's own directory
     * ("\"workspace\" members must be subdirectories", for two workspaces
     * both listing ../m), and the member then finds no workspace
     * root among its parent directories: that workspace is not read, so no
     * two pubspecs of one directory depth can be a member's workspace */
    size_t dl = strlen(r->pk->dir);
    bool below = strcmp(r->pk->dir, ".") == 0 ? strcmp(dir, ".") != 0
                                              : strncmp(dir, r->pk->dir, dl) == 0 && dir[dl] == '/';
    if (!below) {
        r->pk->read = false;
        return;
    }
    ip_str_t *m = cbm_arena_alloc(&r->u->arena, sizeof(*m));
    const char *s = cbm_arena_strdup(&r->u->arena, dir);
    if (!m || !s) {
        r->ok = false;
        return;
    }
    m->s = s;
    m->next = r->pk->members;
    r->pk->members = m;
}

/* A nested line of a dependency section. */
static void ip_yaml_dep_line(ip_yread_t *r, const ip_yline_t *l) {
    if (r->entry_indent < 0) {
        r->entry_indent = l->indent;
    }
    if (l->indent < r->entry_indent) {
        r->pk->read = false;
        return;
    }
    if (l->indent == r->entry_indent) {
        ip_dep_close(r);
        if (!l->key) {
            r->pk->read = false;
            return;
        }
        char pname[IP_PATH_MAX];
        if (!ip_pub_name(l->key, pname, sizeof(pname)) || strcmp(pname, l->key) != 0 ||
            ip_yaml_complex(l->val)) {
            /* no package name (a merge key `<<`, a quoted key), a flow map, an
             * anchor, alias or tag: the pubspec is not read */
            r->pk->read = false;
            return;
        }
        ip_dep_t *d = cbm_arena_calloc(&r->u->arena, sizeof(*d));
        const char *name = cbm_arena_strdup(&r->u->arena, l->key);
        if (!d || !name) {
            r->ok = false;
            return;
        }
        if (!ip_key_once(r, &r->names[r->sec], name)) {
            r->pk->read = false; /* an entry twice: pub "Duplicate mapping key" */
            return;
        }
        d->name = name;
        d->src = IP_SRC_PLAIN;
        r->cur = d;
        r->sub_indent = -1;
        r->map_open = false;
        r->entry_scalar = l->val[0] != '\0';
        r->keys = 0;
        return;
    }
    ip_dep_t *d = r->cur;
    if (!d || r->entry_scalar) {
        /* a line below an entry whose own line held a value (`foo: ^1.0.0`,
         * then `path: foo_a` deeper): pub "Mapping values are not allowed
         * here" */
        r->pk->read = false;
        return;
    }
    if (r->sub_indent < 0) {
        r->sub_indent = l->indent;
    }
    if (l->indent > r->sub_indent) {
        /* below a key of the entry: only a `git:` or `hosted:` map has lines
         * there (`url:`, `ref:`, `path:`, `name:`); `hosted:`'s `url:` decides */
        unsigned bit = l->key ? ip_key_bit(l->key, true) : 0;
        if (!r->map_open || !l->key || ip_yaml_complex(l->val) || (r->keys & bit)) {
            r->pk->read = false;
            return;
        }
        r->keys |= bit;
        if (d->hosted_open && strcmp(l->key, "url") == 0 && d->src == IP_SRC_PLAIN) {
            d->src = IP_SRC_EXTERNAL;
        }
        return;
    }
    bool empty = !l->val[0];
    bool complex = !empty && ip_yaml_complex(l->val);
    unsigned bit = l->key ? ip_key_bit(l->key, false) : 0;
    if (l->indent < r->sub_indent || !l->key || complex || d->src == IP_SRC_UNKNOWN ||
        (r->keys & bit)) {
        r->pk->read = false; /* a flow map on its own line, an anchor, a key twice: not read */
        return;
    }
    r->keys =
        (r->keys & ~(IP_KEY_MAP_URL | IP_KEY_MAP_REF | IP_KEY_MAP_PATH | IP_KEY_MAP_NAME)) | bit;
    r->map_open = empty && (strcmp(l->key, "git") == 0 || strcmp(l->key, "hosted") == 0);
    if (strcmp(l->key, "version") == 0) {
        return; /* a version constraint: the source stays */
    }
    if (strcmp(l->key, "path") == 0 && d->src == IP_SRC_PLAIN && !empty && !d->hosted_open) {
        char raw[IP_PATH_MAX];
        snprintf(raw, sizeof(raw), "%s", l->val);
        d->path = cbm_arena_strdup(&r->u->arena, ip_unquote(raw));
        d->src = d->path ? IP_SRC_PATH : IP_SRC_UNKNOWN;
        r->ok = r->ok && d->path;
    } else if ((strcmp(l->key, "git") == 0 || strcmp(l->key, "sdk") == 0) &&
               d->src == IP_SRC_PLAIN && !d->hosted_open) {
        d->src = IP_SRC_EXTERNAL;
    } else if (strcmp(l->key, "hosted") == 0 && d->src == IP_SRC_PLAIN && !d->hosted_open) {
        d->hosted_open = empty;
        d->src = empty ? IP_SRC_PLAIN : IP_SRC_EXTERNAL; /* `hosted: <url>` */
    } else {
        r->pk->read = false; /* another key, or two sources: not read */
    }
}

/* Reads one pubspec (src, in place) into pk: `name:`, `resolution:`,
 * `workspace:` and the three dependency sections. The reader is a whitelist.
 * At the root, a line is blank, a comment, or a PLAIN key (letters, digits,
 * underscore, then a colon); a plain key the reader does not know is skipped
 * with its section. ANY other root line makes the pubspec unread: a key
 * starting with `&`, `!`, `?`, `*`, a quote with an escape, `[`, `{`, `<<`, a
 * byte-order mark, a tab, a document marker after content, `...` (the Dart
 * SDK 3.14.1's `dart pub get` reads most of them). Inside the sections it
 * takes, an entry key twice, a key of an entry twice, a scalar entry followed
 * by a deeper line, a flow map, an anchor, alias or tag, a merge key, a tab in the
 * indent, a glob in a workspace list make it unread. CRLF line ends and a
 * quoted key without an escape are read (dart reads them: CRLF line ends, a
 * double- or single-quoted root key, entry key or sub-key); a CR alone is not
 * (dart reads a pubspec broken by lone CRs; this reader does not). Block scalars
 * are skipped whole, so an indented line of one is never a key. A value that
 * opens a quote, `[` or `{` and does not close it on its line makes the
 * pubspec unread, at the root and in any section (ip_yaml_open). False on
 * allocation failure. */
static bool ip_yaml_read(cbm_include_universe_t *u, ip_pkg_t *pk, char *src) {
    ip_yread_t r = {.u = u, .pk = pk, .sec = -1, .entry_indent = -1, .sub_indent = -1, .ok = true};
    unsigned seen = 0;
    int block = -1; /* the indent of the key that opened a block scalar */
    bool content = false;
    /* a CR that ends no CRLF is a line break to YAML (pub reads such a file)
     * that this reader does not split on: not read */
    for (const char *s = strchr(src, '\r'); s && pk->read; s = strchr(s + SKIP_ONE, '\r')) {
        pk->read = s[1] == '\n';
    }
    for (char *line = src; line && pk->read;) {
        char *nl = strchr(line, '\n');
        if (nl) {
            *nl = '\0'; /* the CR of a CRLF is cut with the line's trailing blanks */
        }
        char *next = nl ? nl + SKIP_ONE : NULL;
        int ind = 0;
        while (line[ind] == ' ') {
            ind++;
        }
        if (block >= 0 && (line[ind] == '\0' || line[ind] == '\r' || ind > block)) {
            line = next;
            continue;
        }
        block = -1;
        ip_yline_t l;
        int k = ip_yaml_line(line, &l);
        if (k == 0) {
            line = next;
            continue;
        }
        if (k < 0 || ip_yaml_open(k == 1 ? l.val : line + ind)) {
            pk->read = false; /* a tab in the indent; a value open past its line */
            break;
        }
        if (k == PAIR_LEN && ind == 0 && strcmp(line, "---") == 0 && !content) {
            line = next;
            continue;
        }
        content = true;
        if (l.indent == 0) {
            ip_dep_close(&r);
            /* the root is a whitelist: a line is blank, a comment or a plain
             * key; any other root line makes the pubspec unread */
            if (k != 1 || l.item || !ip_plain_key(l.key) || !ip_key_once(&r, &r.root_keys, l.key)) {
                pk->read = false; /* a second document, a list, a continued root scalar, an
                                   * anchor, tag, explicit or merge key, an escaped key, a
                                   * byte-order mark, a key twice */
                break;
            }
            if (l.val[0] == '|' || l.val[0] == '>') {
                block = 0;
            }
            ip_yaml_root(&r, &l, &seen);
            if (block == 0 && r.sec >= 0) {
                pk->read = false;
            }
        } else if (r.sec == IP_SEC_COUNT) {
            if (k == 1 && l.item) {
                ip_yaml_member(&r, &l);
            } else {
                pk->read = false;
            }
        } else if (r.sec >= 0) {
            if (k != 1) {
                pk->read = false;
                break;
            }
            ip_yaml_dep_line(&r, &l);
        } else if (k == 1 && (l.val[0] == '|' || l.val[0] == '>')) {
            block = l.indent; /* a block scalar in a section the rule skips */
        }
        line = next;
    }
    ip_dep_close(&r);
    for (int s = 0; s < IP_SEC_COUNT; s++) {
        if (r.names[s]) {
            cbm_ht_free(r.names[s]);
        }
    }
    if (r.root_keys) {
        cbm_ht_free(r.root_keys);
    }
    return r.ok;
}

/* One indexed pubspec.yaml (rel fits): its package read and kept under its
 * directory; or a pubspec_overrides.yaml, kept under its directory for the
 * package beside it (building only). False on allocation failure. */
static bool ip_pkg_add(cbm_include_universe_t *u, const cbm_file_info_t *fi) {
    char dir[IP_PATH_MAX];
    if (!ip_dirname(dir, sizeof(dir), fi->rel_path)) {
        return true;
    }
    const char *base = strrchr(fi->rel_path, '/');
    bool ovfile = strcmp(base ? base + SKIP_ONE : fi->rel_path, IP_PUB_OVERRIDES) == 0;
    ip_pkg_t *pk = cbm_arena_calloc(&u->arena, sizeof(*pk));
    char lib[IP_PATH_MAX + 4];
    snprintf(lib, sizeof(lib), "%s%slib", dir, dir[0] ? "/" : "");
    if (!pk || !(pk->dir = cbm_arena_strdup(&u->arena, dir[0] ? dir : ".")) ||
        !(pk->lib = cbm_arena_strdup(&u->arena, lib))) {
        return false;
    }
    pk->members_whole = true;
    pk->ovfile = ovfile;
    char *src = NULL;
    int rc = ip_read_manifest(fi->path, &src);
    if (rc == IP_READ_FAILED) {
        u->dart_failed = true; /* a Dart answer would read it as absent or unnamed */
        return true;
    }
    pk->read = src != NULL;
    bool ok = !src || ip_yaml_read(u, pk, src);
    cbm_free(CBM_MEM_CLASS_OTHER, src);
    if (!ok) {
        return false;
    }
    if (ovfile) {
        (void)ip_set(u, u->ovfiles, pk->dir, pk);
        return true;
    }
    /* a name not taken: unread before its `name:` line, too big, or a value the
     * reader cannot decode; a pubspec with no `name:` line, or with a value that
     * is no identifier as written, names nothing */
    u->unnamed_pubs += !pk->name && (pk->name_unsure || (!pk->read && !pk->name_seen));
    if (u->n_pkgs == u->cap_pkgs) {
        int cap = u->cap_pkgs ? u->cap_pkgs * PAIR_LEN : CBM_SZ_16;
        ip_pkg_t **grown =
            cbm_realloc(CBM_MEM_CLASS_OTHER, (void *)u->pkg_list, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        u->pkg_list = grown;
        u->cap_pkgs = cap;
    }
    u->pkg_list[u->n_pkgs++] = pk;
    if (!ip_set(u, u->pkgs, pk->dir, pk)) {
        return true;
    }
    ip_pubname_t *pn = pk->name ? cbm_ht_get(u->pub_names, pk->name) : NULL;
    if (pk->name && !pn) {
        pn = cbm_arena_calloc(&u->arena, sizeof(*pn));
        if (!pn) {
            return false;
        }
        pn->first = pk;
        if (!ip_set(u, u->pub_names, pk->name, pn)) {
            return true;
        }
    }
    if (pn) {
        pn->n++;
    }
    for (const ip_str_t *m = pk->members; m && !ip_failed(u); m = m->next) {
        /* the nearest workspace listing a directory is its workspace */
        const ip_pkg_t *had = cbm_ht_get(u->ws_of, m->s);
        if (!had || strlen(had->dir) < strlen(pk->dir)) {
            (void)ip_set(u, u->ws_of, m->s, pk);
        }
    }
    return true;
}

/* ── Dart packages: the resolution of a root package ─────────────────── */

/* An override of the resolution and the package whose pubspec states it. */
typedef struct {
    const ip_dep_t *dep;
    const ip_pkg_t *decl; /* NULL: two packages override the name */
} ip_ovr_t;

static bool ip_grow(cbm_include_universe_t *u, const ip_pkg_t ***arr, int *n, int *cap,
                    const ip_pkg_t *pk) {
    if (*n == *cap) {
        int c = *cap ? *cap * PAIR_LEN : CBM_SZ_16;
        const ip_pkg_t **g = cbm_realloc(CBM_MEM_CLASS_OTHER, (void *)*arr, (size_t)c * sizeof(*g));
        if (!g) {
            ip_fail(u);
            return false;
        }
        *arr = g;
        *cap = c;
    }
    (*arr)[(*n)++] = pk;
    return true;
}

/* The package a path dependency `e` of `decl` names: its indexed, read
 * pubspec of that name; NULL otherwise (no indexed pubspec there, one the
 * rule cannot read, or another name: pub refuses it). */
static const ip_pkg_t *ip_path_target(const cbm_include_universe_t *u, const ip_dep_t *e,
                                      const ip_pkg_t *decl, const char *name) {
    char dir[IP_PATH_MAX];
    const ip_pkg_t *tp = e->path && ip_pkg_join(dir, sizeof(dir), decl->dir, e->path)
                             ? cbm_ht_get(u->pkgs, dir)
                             : NULL;
    return tp && tp->read && tp->name && strcmp(tp->name, name) == 0 ? tp : NULL;
}

/* The root's own parts (once): the root and its workspace members (nested
 * workspaces included), and the overrides they state. */
static ip_root_t *ip_root_parts(cbm_include_universe_t *u, ip_pkg_t *r) {
    if (r->rs) {
        return r->rs;
    }
    ip_root_t *rs = cbm_arena_calloc(&u->arena, sizeof(*rs));
    if (!rs || !(rs->ov = cbm_ht_create(CBM_SZ_16))) {
        ip_fail(u);
        return NULL;
    }
    r->rs = rs;
    rs->whole = true;
    uint64_t walk = ++u->walks;
    r->walk = walk;
    if (!ip_grow(u, &rs->self, &rs->n_self, &rs->cap_self, r)) {
        return NULL;
    }
    for (int i = 0; i < rs->n_self; i++) {
        IP_COUNT();
        const ip_pkg_t *p = rs->self[i];
        rs->unread = rs->unread || !p->read;
        rs->whole = rs->whole && p->name != NULL;
        for (const ip_str_t *m = p->members; m; m = m->next) {
            ip_pkg_t *mp = cbm_ht_get(u->pkgs, m->s);
            if (!mp) {
                rs->whole = false; /* a member the index does not hold */
            } else if (mp->walk != walk) {
                mp->walk = walk;
                if (!ip_grow(u, &rs->self, &rs->n_self, &rs->cap_self, mp)) {
                    return NULL;
                }
            }
        }
        for (const ip_dep_t *o = p->secs[IP_SEC_OVERRIDES]; o; o = o->next) {
            IP_COUNT();
            ip_ovr_t *had = cbm_ht_get(rs->ov, o->name);
            if (had) {
                had->decl = NULL;
                continue;
            }
            ip_ovr_t *e = cbm_arena_alloc(&u->arena, sizeof(*e));
            if (!e) {
                ip_fail(u);
                return NULL;
            }
            e->dep = o;
            e->decl = p;
            if (!ip_set(u, rs->ov, o->name, e)) {
                return NULL;
            }
        }
    }
    return rs;
}

/* The sources found for a name anywhere in a root's closure: pub takes one
 * source per name for the whole closure. */
typedef struct {
    ip_res_kind_t kind;
    const ip_pkg_t *pkg;
    int n;
    bool conflict; /* two sources differ (one of them perhaps unknown): the name is undecided */
    /* two sources both known (a directory, pub's host, git, a hosted URL, the
     * SDK) and different: pub refuses the root's whole resolution ("version
     * solving failed", whether the second source is one level deeper or more) */
    bool clash;
    bool has_known;
    ip_res_kind_t known_kind;
    const ip_pkg_t *known_pkg;
} ip_found_t;

static void ip_found_add(ip_found_t *f, ip_res_kind_t kind, const ip_pkg_t *pkg) {
    if (f->n > 0 && (f->kind != kind || f->pkg != pkg)) {
        f->conflict = true;
    }
    if (kind != IP_RES_UNDECIDED) {
        f->clash = f->clash || (f->has_known && (f->known_kind != kind || f->known_pkg != pkg));
        f->has_known = true;
        f->known_kind = kind;
        f->known_pkg = pkg;
    }
    f->kind = kind;
    f->pkg = pkg;
    f->n++;
}

/* The source a dependency entry stands for, an override of its name applied;
 * *next: the package a path source names (NULL otherwise or when it cannot be
 * followed, *lost then true). */
static ip_res_kind_t ip_source(const cbm_include_universe_t *u, const ip_root_t *rs,
                               const ip_dep_t *d, const ip_pkg_t *decl, const ip_pkg_t **next,
                               bool *lost) {
    const ip_ovr_t *o = cbm_ht_get(rs->ov, d->name);
    const ip_dep_t *e = o && o->decl ? o->dep : d;
    const ip_pkg_t *edecl = o && o->decl ? o->decl : decl;
    *next = NULL;
    if (o && !o->decl) {
        *lost = true;
        return IP_RES_UNDECIDED; /* two overrides of one name */
    }
    switch (e->src) {
    case IP_SRC_PLAIN: {
        /* A version constraint (`^1.0.0`, `any`, none) on a name exactly one
         * package of the repository carries: that package, by the
         * project's decision (the working setup; by the committed
         * files pub takes the published copy, and refuses the resolution
         * when a path entry of the same name is in it). Two or more
         * namesakes, or none: pub's host, as before. Not for an entry
         * written with `hosted:`, git or the SDK, nor while a pubspec whose
         * name the reader did not take is indexed (it may be a namesake). */
        const ip_pubname_t *pn = e->hosted_open ? NULL : cbm_ht_get(u->pub_names, d->name);
        if (!pn || pn->n != SKIP_ONE || u->unnamed_pubs > 0) {
            return IP_RES_PLAIN;
        }
        if (!pn->first->read) {
            *lost = true; /* the namesake's own dependencies are unknown */
            return IP_RES_UNDECIDED;
        }
        *next = pn->first;
        return IP_RES_DIR;
    }
    case IP_SRC_EXTERNAL:
        return IP_RES_EXTERNAL;
    case IP_SRC_UNKNOWN:
        *lost = true;
        return IP_RES_UNDECIDED;
    case IP_SRC_PATH:
        break;
    }
    *next = ip_path_target(u, e, edecl, d->name);
    if (!*next) {
        *lost = true; /* what it depends on is unknown */
        return IP_RES_UNDECIDED;
    }
    return IP_RES_DIR;
}

/* One name of a root's table: every source found for it in the root's
 * closure, and where it was first met (IP_LEVEL_SELF: a package of the
 * resolution itself; IP_LEVEL_OVERRIDE: an override of a name that is not its
 * own; else the walk level that first lists it: the class of the answer). */
enum { IP_LEVEL_SELF = -2, IP_LEVEL_OVERRIDE = -1 };

typedef struct {
    ip_res_t res;
    ip_found_t f;
    int level;
} ip_name_t;

/* The entry of `name` (an arena string) in rs's table, made at `level` when it
 * has none. NULL on allocation failure (the universe marked failed). */
static ip_name_t *ip_name_at(cbm_include_universe_t *u, ip_root_t *rs, const char *name, int level,
                             ip_via_t via) {
    ip_name_t *nm = cbm_ht_get(rs->names, name);
    if (nm) {
        return nm;
    }
    nm = cbm_arena_calloc(rs->walk, sizeof(*nm)); /* the walk's state: freed when it is done */
    if (!nm) {
        ip_fail(u);
        return NULL;
    }
    nm->level = level;
    nm->res.via = via;
    return ip_set(u, rs->names, name, nm) ? nm : NULL;
}

/* A package the root's walk reaches: taken once (its directory into rs->seen)
 * and put on the level `*arr`. False when it was reached before or on
 * allocation failure (the universe marked failed). */
static bool ip_reach(cbm_include_universe_t *u, ip_root_t *rs, const ip_pkg_t ***arr, int *n,
                     int *cap, const ip_pkg_t *pk) {
    if (cbm_ht_get(rs->seen, pk->dir)) {
        return false;
    }
    return ip_set(u, rs->seen, pk->dir, (void *)pk) && ip_grow(u, arr, n, cap, pk);
}

/* The start of root r's name table, on its first question: the root's own
 * packages first, then an override of a name that is not their own (it
 * enters the resolution even when nothing depends on it, as pub reads an
 * override no entry uses); the walk's first level is the root's own packages.
 * False on allocation failure (the universe marked failed). */
static bool ip_names_start(cbm_include_universe_t *u, ip_pkg_t *r, ip_root_t *rs) {
    if (!(rs->names = cbm_ht_create(CBM_SZ_64)) || !(rs->seen = cbm_ht_create(CBM_SZ_64))) {
        ip_fail(u);
        return false;
    }
    for (int i = 0; i < rs->n_self; i++) {
        IP_COUNT();
        const ip_pkg_t *p = rs->self[i];
        ip_name_t *nm = p->name ? ip_name_at(u, rs, p->name, IP_LEVEL_SELF, IP_VIA_MEMBER) : NULL;
        if (p->name && !nm) {
            return false;
        }
        if (nm) {
            ip_found_add(&nm->f, IP_RES_DIR, p);
            rs->clash = rs->clash || nm->f.clash;
        }
        (void)ip_reach(u, rs, &rs->level, &rs->n_level, &rs->cap_level, p);
    }
    for (int i = 0; i < rs->n_self && !ip_failed(u); i++) {
        for (const ip_dep_t *o = rs->self[i]->secs[IP_SEC_OVERRIDES]; o; o = o->next) {
            IP_COUNT();
            if (cbm_ht_get(rs->names, o->name)) {
                continue; /* a name of the resolution itself, or overridden twice: made once */
            }
            const ip_ovr_t *ov = cbm_ht_get(rs->ov, o->name);
            ip_name_t *nm = ip_name_at(u, rs, o->name, IP_LEVEL_OVERRIDE, IP_VIA_PATH);
            if (!ov || !nm) {
                ip_fail(u);
                return false;
            }
            /* Two statements, not one call: ip_source sets `next`, and the
             * order in which a call's arguments are evaluated is unspecified.
             * Passed in the same call, `next` may be read before it is set,
             * and the override then clashes with its own source (DIR with no
             * package against DIR with the package), which refuses the root's
             * whole resolution. */
            const ip_pkg_t *next = NULL;
            ip_res_kind_t k = ip_source(u, rs, ov->dep, ov->decl ? ov->decl : r, &next, &rs->lost);
            ip_found_add(&nm->f, k, next);
        }
    }
    return !ip_failed(u);
}

/* One level of root r's walk (the dependencies and dev_dependencies of the
 * root's own packages at level 0, then the dependencies of each path
 * dependency reached): every entry's source is added to its name's, at any
 * level, since pub takes one source per name for the whole closure (two
 * sources: the name undecided; two known ones: pub refuses the resolution,
 * rs->clash). The next level is the path dependencies reached for the first
 * time. When none is, the walk is done and a name it never met is absent,
 * decided only when every package it reached was read. Work: the level's
 * packages and entries, once per root. */
static void ip_names_step(cbm_include_universe_t *u, ip_root_t *rs) {
    const ip_pkg_t **deeper = NULL;
    int n_deeper = 0;
    int cap_deeper = 0;
    int depth = rs->depth;
    ip_via_t via = depth == 0 ? IP_VIA_PATH : IP_VIA_TRANSITIVE;
    for (int i = 0; i < rs->n_level && !ip_failed(u); i++) {
        const ip_pkg_t *p = rs->level[i];
        IP_COUNT();
        rs->lost = rs->lost || !p->read;
        int secs = depth == 0 ? IP_SEC_DEV + SKIP_ONE : SKIP_ONE;
        for (int s = 0; s < secs && !ip_failed(u); s++) {
            for (const ip_dep_t *d = p->secs[s]; d && !ip_failed(u); d = d->next) {
                IP_COUNT();
                const ip_pkg_t *next = NULL;
                ip_res_kind_t k = ip_source(u, rs, d, p, &next, &rs->lost);
                ip_name_t *nm = ip_name_at(u, rs, d->name, depth, via);
                /* a package of the resolution itself is that name whatever an
                 * entry says (a workspace member listed by version) */
                if (nm && nm->level != IP_LEVEL_SELF) {
                    ip_found_add(&nm->f, k, next);
                    rs->clash = rs->clash || nm->f.clash;
                }
                if (next) {
                    (void)ip_reach(u, rs, &deeper, &n_deeper, &cap_deeper, next);
                }
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)rs->level);
    rs->level = deeper;
    rs->n_level = n_deeper;
    rs->cap_level = cap_deeper;
    rs->depth = depth + 1;
    if (rs->n_level == 0) {
        rs->done = true;
        rs->absent = (ip_res_t){.kind = IP_RES_ABSENT, .whole = rs->whole && !rs->lost};
    }
}

/* murmur3's 32-bit finaliser. FNV-1a's low bits depend only on the low bits
 * of the bytes, and an answer's slot is the low bits of its key (the capacity
 * is a power of two): names that agree there would all share one probe run.
 * The finaliser mixes every bit of the value into the low ones. */
static uint32_t ip_slot_mix(uint32_t h) {
    enum { IP_MIX_A = 16, IP_MIX_B = 13 };
    h ^= h >> IP_MIX_A;
    h *= 0x85ebca6bU;
    h ^= h >> IP_MIX_B;
    h *= 0xc2b2ae35U;
    h ^= h >> IP_MIX_A;
    return h;
}

/* The key of a package name's answer, whose low bits are its slot: FNV-1a,
 * mixed. */
static uint32_t ip_answer_key(const char *s) {
    uint32_t h = 2166136261U;
    for (; *s; s++) {
        h = (h ^ (uint8_t)*s) * 16777619U;
    }
    return ip_slot_mix(h);
}

/* One name of the finished walk into the answers (cbm_ht_foreach).
 * WHY: the parameters are cbm_ht_iter_fn's; `value` is only read here. */
// cppcheck-suppress constParameterCallback
static void ip_answer_put(const char *name, void *value, void *ctx) {
    ip_root_t *rs = ctx;
    const ip_name_t *nm = value;
    uint32_t h = ip_answer_key(name);
    uint32_t i = h & (rs->cap_ans - SKIP_ONE);
    IP_PROBE();
    while (rs->ans[i].name) {
        IP_PROBE();
        i = (i + SKIP_ONE) & (rs->cap_ans - SKIP_ONE);
    }
    rs->ans[i] = (ip_answer_t){.name = name,
                               .pkg = nm->f.conflict ? NULL : nm->f.pkg,
                               .h = h,
                               .kind = (uint8_t)(nm->f.conflict ? IP_RES_UNDECIDED : nm->f.kind),
                               .via = (uint8_t)nm->res.via};
}

/* The answers of a finished walk: one slot per name, at most three quarters
 * of the slots filled. False on allocation failure (the universe marked failed). */
static bool ip_answers_make(cbm_include_universe_t *u, ip_root_t *rs) {
    uint32_t n = cbm_ht_count(rs->names);
    if (n == 0) {
        return true;
    }
    uint32_t cap = CBM_SZ_4;
    while (cap - cap / CBM_SZ_4 < n + SKIP_ONE) {
        cap *= PAIR_LEN;
    }
    rs->ans = ip_test_answers_fail()
                  ? NULL
                  : cbm_calloc(CBM_MEM_CLASS_OTHER, (size_t)cap * sizeof(*rs->ans));
    if (!rs->ans) {
        ip_fail(u);
        return false;
    }
    rs->cap_ans = cap;
    cbm_ht_foreach(rs->names, ip_answer_put, rs);
    return true;
}

/* The walk's state, freed: the name table and its entries, the packages
 * reached, the next level. */
static void ip_walk_free(ip_root_t *rs) {
    if (rs->names) {
        cbm_ht_free(rs->names);
        rs->names = NULL;
    }
    if (rs->seen) {
        cbm_ht_free(rs->seen);
        rs->seen = NULL;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)rs->level);
    rs->level = NULL;
    rs->n_level = 0;
    rs->cap_level = 0;
    if (rs->walk) {
        cbm_arena_destroy(rs->walk);
        rs->walk = NULL;
    }
}

/* What `name` stands for in the resolution of root r: one lookup in the
 * root's answers. The root's first question walks its closure once,
 * completely (an answer is right only when no second source of the name, and
 * none of any other name, lies deeper), keeps one answer
 * per name and frees the walk's state; every later question is one lookup. A
 * root costs its closure once; roots that share a subgraph each walk it.
 * Under u->lock. NULL on allocation failure (the universe marked failed). */
static const ip_res_t *ip_res_get(cbm_include_universe_t *u, ip_pkg_t *r, const char *name) {
    ip_root_t *rs = ip_root_parts(u, r);
    if (!rs || ip_failed(u)) {
        return NULL;
    }
    if (!rs->done) {
        CBMArena walk;
        cbm_arena_init_lazy(&walk, CBM_ARENA_APPEND_BLOCK);
        rs->walk = &walk;
        if (ip_names_start(u, r, rs)) {
            while (!rs->done && !ip_failed(u)) {
                ip_names_step(u, rs);
            }
        }
        if (!ip_failed(u)) {
            (void)ip_answers_make(u, rs);
        }
        ip_walk_free(rs);
        if (ip_failed(u)) {
            return NULL;
        }
    }
    IP_COUNT();
    uint32_t h = ip_answer_key(name);
    for (uint32_t i = h & (rs->cap_ans - SKIP_ONE); rs->ans && rs->ans[i].name;
         i = (i + SKIP_ONE) & (rs->cap_ans - SKIP_ONE)) {
        IP_PROBE();
        const ip_answer_t *a = &rs->ans[i];
        if (a->h == h && strcmp(a->name, name) == 0) {
            rs->res =
                (ip_res_t){.kind = (ip_res_kind_t)a->kind, .via = (ip_via_t)a->via, .pkg = a->pkg};
            return &rs->res;
        }
    }
    return &rs->absent;
}

/* Every package's resolution root (a workspace member: its workspace's), and
 * the overrides file beside it (building only). No resolution is made here:
 * each is made on its first question (ip_res_get). */
static bool ip_res_all(cbm_include_universe_t *u) {
    for (int i = 0; i < u->n_pkgs; i++) {
        ip_pkg_t *pk = u->pkg_list[i];
        /* a pubspec_overrides.yaml beside it: its dependency_overrides
         * replace the pubspec's; without that key (a comment, an empty file)
         * the pubspec's stay; another key makes pub refuse it */
        const ip_pkg_t *ov = cbm_ht_get(u->ovfiles, pk->dir);
        if (ov) {
            IP_COUNT();
            pk->read = pk->read && ov->read;
            if (ov->has_ov_key) {
                pk->secs[IP_SEC_OVERRIDES] = ov->secs[IP_SEC_OVERRIDES];
            }
        }
    }
    for (int i = 0; i < u->n_pkgs; i++) {
        ip_pkg_t *pk = u->pkg_list[i];
        ip_pkg_t *at = pk;
        for (int depth = 0; at && at->member && depth < IP_WS_DEPTH; depth++) {
            IP_COUNT();
            at = cbm_ht_get(u->ws_of, at->dir); /* NULL: no workspace lists it */
        }
        pk->root = at && !at->member ? at : NULL;
    }
    return true;
}

cbm_include_universe_t *cbm_include_universe_new(const cbm_file_info_t *files, int count) {
    cbm_include_universe_t *u = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*u));
    if (!u) {
        return NULL;
    }
    memset(u, 0, sizeof(*u));
    cbm_arena_init(&u->arena);
    cbm_mutex_init(&u->lock);
    u->listed = cbm_ht_create(CBM_SZ_4K);
    u->tails = cbm_ht_create(CBM_SZ_4K);
    u->ftails = cbm_ht_create(CBM_SZ_4K);
    u->pkgs = cbm_ht_create(CBM_SZ_64);
    u->ws_of = cbm_ht_create(CBM_SZ_16);
    u->ovfiles = cbm_ht_create(CBM_SZ_16);
    u->pub_names = cbm_ht_create(CBM_SZ_64);
    if (!u->listed || !u->tails || !u->ftails || !u->pkgs || !u->ws_of || !u->pub_names ||
        !u->ovfiles) {
        cbm_include_universe_free(u);
        return NULL;
    }
    /* Keep the usual name-filtered inventory in repos without CFML. */
    bool has_cfml = ip_has_cfml(files, count);
    u->complete = true;
    u->perl_complete = true;
    u->all_paths = has_cfml;
    for (int i = 0; files && i < count && !ip_failed(u); i++) {
        const char *rel = files[i].rel_path;
        if (!rel || !rel[0]) {
            continue;
        }
        const char *base = strrchr(rel, '/');
        base = base ? base + SKIP_ONE : rel;
        bool listed_name = cbm_include_path_listed_name(base);
        if ((!has_cfml && !listed_name) || cbm_ht_get(u->listed, rel)) {
            continue; /* a name no row's import names, or listed already */
        }
        /* a base or tail row's name (not a Dart file or a pubspec) */
        bool keyed = ip_path_row_name(base);
        bool perl = ip_perl_name(base);
        if (strlen(rel) >= IP_PATH_MAX) {
            /* a path the rule cannot hold: a pubspec whose package may hold a
             * file below it, or a keyed name the tail and base rows cannot
             * account for */
            if (ip_root_name(base)) {
                u->long_pubs++;
                u->unnamed_pubs += strcmp(base, IP_DART_ROOTS[0]) == 0;
            } else if (keyed) {
                u->complete = false;
            } else if (perl) {
                u->perl_complete = false;
            }
            if (!has_cfml) {
                continue;
            }
            /* CFML still counts long paths when checking tail uniqueness:
             * the set and the exact suffix index, not the folded one */
            if (!ip_list_add(u, rel, true, false)) {
                cbm_include_universe_free(u);
                return NULL;
            }
            continue;
        }
        if (!ip_list_add(u, rel, keyed || perl || has_cfml, keyed) ||
            (ip_root_name(base) && !ip_pkg_add(u, &files[i]))) {
            cbm_include_universe_free(u);
            return NULL;
        }
    }
    if (!ip_failed(u)) {
        (void)ip_res_all(u);
    }
    return u;
}

enum { IP_EXISTS_NO = 0, IP_EXISTS_YES = 1, IP_EXISTS_UNKNOWN = 2 };

/* An indexed file: the listed path itself; unknown when the universe is not
 * whole for a name a row keeps. Never a node found by name: a File node's
 * name joins the path's segments with dots, so a.b.proto and a/b.proto share
 * one (protoc, make and a CFML engine open only the file the path names). A
 * CFML template may name any indexed file (`template`). A Make or Protobuf
 * candidate of a name outside main's set (ip_path_row_name: not a Dart file or
 * a pubspec, which the Dart row lists) is no file to the rule before the
 * listing is asked: a CFML file in the run lists every path, the Dart row
 * lists its own names, and a Make include of such a name must not become the
 * rule's answer only then. */
static int ip_exists(const cbm_include_universe_t *u, const char *rel, bool template) {
    const char *base = strrchr(rel, '/');
    base = base ? base + SKIP_ONE : rel;
    if (!template && !ip_path_row_name(base)) {
        return IP_EXISTS_NO;
    }
    if (cbm_ht_get(u->listed, rel)) {
        return IP_EXISTS_YES;
    }
    return (template ? u->all_paths : u->complete) ? IP_EXISTS_NO : IP_EXISTS_UNKNOWN;
}

/* Of the candidates, the one that names a file; NULL when none does, when
 * (exactly one required) several do, or when existence is unknown for a
 * candidate that decides the answer. */
static const char *ip_pick(const cbm_include_universe_t *u, char cands[][IP_PATH_MAX], int n,
                           bool exactly_one, char *buf, size_t buf_sz) {
    const char *hit = NULL;
    for (int i = 0; i < n; i++) {
        bool dup = false;
        for (int j = 0; j < i; j++) {
            dup = dup || strcmp(cands[i], cands[j]) == 0;
        }
        if (dup) {
            continue;
        }
        int ex = ip_exists(u, cands[i], false);
        if (ex == IP_EXISTS_UNKNOWN) {
            return NULL;
        }
        if (ex == IP_EXISTS_NO) {
            continue;
        }
        if (!exactly_one) {
            hit = cands[i];
            break;
        }
        if (hit) {
            return NULL;
        }
        hit = cands[i];
    }
    if (!hit || strlen(hit) >= buf_sz) {
        return NULL;
    }
    memcpy(buf, hit, strlen(hit) + SKIP_ONE);
    return buf;
}

/* The one indexed file whose repository path is `key` or ends with "/" + key. */
static const char *ip_unique_tail(const cbm_include_universe_t *u,
                                  const cbm_include_path_row_t *row, const char *key, char *buf,
                                  size_t buf_sz) {
    const char *base = strrchr(key, '/');
    base = base ? base + SKIP_ONE : key;
    bool complete =
        row->lang == CBM_LANG_CFML
            ? u->all_paths
            : (row->perl_module ? u->perl_complete : u->complete) && ip_row_names(row, base);
    if (!base[0] || !complete) {
        return NULL; /* a name the universe does not keep, or not whole */
    }
    const ip_tail_t *e = cbm_ht_get(u->tails, key);
    if (!e || e->n != SKIP_ONE || strlen(e->path) >= buf_sz) {
        return NULL; /* none, or two files end with it */
    }
    memcpy(buf, e->path, strlen(e->path) + SKIP_ONE);
    return buf;
}

/* Proven that no indexed file is `key` or ends with "/" + key, also when
 * letter case is ignored. */
static bool ip_absent_tail(const cbm_include_universe_t *u, const cbm_include_path_row_t *row,
                           const char *key) {
    const char *base = strrchr(key, '/');
    base = base ? base + SKIP_ONE : key;
    char folded[IP_PATH_MAX];
    if (!base[0] || !ip_row_names(row, base) || !u->complete ||
        !ip_fold_into(folded, sizeof(folded), key)) {
        return false;
    }
    return !cbm_ht_get(u->tails, key) && !cbm_ht_get(u->ftails, folded);
}

/* A path protoc accepts as a virtual path: no `.` or `..` segment, no empty
 * segment (`//`), no backslash. */
static bool ip_virtual_ok(const char *p) {
    if (strchr(p, '\\')) {
        return false;
    }
    for (const char *s = p; *s;) {
        size_t sl = strcspn(s, "/");
        if (sl == 0 || (sl == SKIP_ONE && s[0] == '.') ||
            (sl == PAIR_LEN && s[0] == '.' && s[1] == '.')) {
            return false;
        }
        s += sl;
        if (*s == '/') {
            s++;
            if (!*s) {
                return false; /* a trailing slash: an empty segment */
            }
        }
    }
    return true;
}

/* A doubled hash spells a literal hash. Any other hash can start an
 * expression, which the index cannot evaluate. */
static bool ip_cfml_literal(char *out, size_t size, const char *raw) {
    size_t n = 0;
    for (; *raw && n + 1 < size; raw++) {
        if (*raw == '#' && *++raw != '#') {
            return false;
        }
        out[n++] = *raw;
    }
    out[n] = '\0';
    return !*raw && n > 0;
}

static cbm_include_path_verdict_t ip_cfml_resolve(const cbm_include_universe_t *u,
                                                  const cbm_include_path_row_t *row,
                                                  const char *rel, const char *raw, char *buf,
                                                  size_t buf_sz) {
    char path[IP_PATH_MAX];
    char key[IP_PATH_MAX];
    if (!u || !ip_cfml_literal(path, sizeof(path), raw)) {
        return CBM_INCLUDE_PATH_NONE;
    }
    if (path[0] == '/' && row->whole_path_tail) {
        const char *target = ip_unique_tail(u, row, path + SKIP_ONE, buf, buf_sz);
        return target ? CBM_INCLUDE_PATH_FILE : CBM_INCLUDE_PATH_NO_FILE;
    }
    char dir[IP_PATH_MAX];
    if (row->base_file_dir && ip_dirname(dir, sizeof(dir), rel) &&
        ip_join(key, sizeof(key), dir, path) && ip_exists(u, key, true) == IP_EXISTS_YES &&
        strlen(key) < buf_sz) {
        memcpy(buf, key, strlen(key) + SKIP_ONE);
        return CBM_INCLUDE_PATH_FILE;
    }
    return CBM_INCLUDE_PATH_NO_FILE;
}

/* ── Perl modules ────────────────────────────────────────────────────── */

/* `use My::Other`, `require My::Other` -> "My/Other.pm"; `require 'My/Other.pm'`
 * and `require 'util.pl'` are paths already. False for a path that does not
 * go through @INC (absolute, `./`, `../`) or does not fit. */
static bool ip_perl_path(char *out, size_t sz, const char *raw) {
    bool path = strchr(raw, '/') || ip_has_suffix(raw, ".pm") || ip_has_suffix(raw, ".pl");
    size_t n = 0;
    for (const char *p = raw; *p && n + 1 < sz; p++) {
        bool sep = !path && p[0] == ':' && p[1] == ':';
        out[n++] = sep ? '/' : *p;
        p += sep;
    }
    out[n] = '\0';
    int suffix = path ? 0 : snprintf(out + n, sz - n, ".pm");
    return n + 1 < sz && suffix >= 0 && (size_t)suffix < sz - n && ip_virtual_ok(out);
}

/* Whether the directory `file` holds `key` in can be one of @INC. Below a
 * `lib`, a capitalised directory is a part of the module's name (perlmodlib:
 * module names are capitalised), so the file is another module. With no `lib`
 * that is taken for the directory of a one-word module: MyApp/Carp.pm is
 * MyApp::Carp, not Carp. */
static bool ip_perl_inc_dir(const char *file, const char *key) {
    const char *end = file + (strlen(file) - strlen(key));
    bool below_lib = false;
    bool named = false; /* a capitalised directory after the last `lib` */
    bool last_named = false;
    for (const char *s = file; s < end;) {
        size_t sl = strcspn(s, "/");
        if (sl == IP_PERL_LIB_LEN && strncmp(s, "lib", sl) == 0) {
            below_lib = true;
            named = false;
            last_named = false;
        } else {
            last_named = *s >= 'A' && *s <= 'Z';
            named = named || last_named;
        }
        s += sl + SKIP_ONE;
    }
    if (below_lib) {
        return !named;
    }
    return !last_named || strchr(key, '/') || !ip_has_suffix(key, ".pm");
}

/* The file a Perl `use` or `require` names (include_path.h). */
static cbm_include_path_verdict_t ip_perl_resolve(const cbm_include_universe_t *u,
                                                  const cbm_include_path_row_t *row,
                                                  const char *rel, const char *raw, char *buf,
                                                  size_t buf_sz) {
    char key[IP_PATH_MAX];
    char dir[IP_PATH_MAX];
    char cand[IP_PATH_MAX];
    char beside[IP_PATH_MAX];
    if (!ip_perl_path(key, sizeof(key), raw) || !ip_dirname(dir, sizeof(dir), rel)) {
        return CBM_INCLUDE_PATH_NO_FILE;
    }
    const char *hit = NULL;
    bool here = ip_join(beside, sizeof(beside), dir, key) && cbm_ht_get(u->listed, beside) &&
                ip_perl_inc_dir(beside, key);
    for (bool more = true; more && !hit;) {
        int n = snprintf(cand, sizeof(cand), "%s%slib/%s", dir, dir[0] ? "/" : "", key);
        if (n > 0 && (size_t)n < sizeof(cand) && cbm_ht_get(u->listed, cand)) {
            hit = cand;
        }
        more = dir[0] != '\0';
        char *slash = strrchr(dir, '/');
        *(slash ? slash : dir) = '\0';
    }
    if (!hit && here) {
        hit = beside;
    }
    if (!hit) {
        hit = ip_unique_tail(u, row, key, cand, sizeof(cand));
        hit = hit && ip_perl_inc_dir(hit, key) ? hit : NULL;
    }
    /* a file does not load itself: util/Carp.pm that uses Carp means perl's */
    if (!hit || strcmp(hit, rel) == 0 || strlen(hit) >= buf_sz) {
        return CBM_INCLUDE_PATH_NO_FILE;
    }
    memcpy(buf, hit, strlen(hit) + SKIP_ONE);
    return CBM_INCLUDE_PATH_FILE;
}

/* ── Dart URIs ───────────────────────────────────────────────────────── */

/* A URI path `ref` resolved against the directory `base` (segments of a
 * repository path, "" for none) as RFC 3986 does it, dart's order: the paths
 * merged, then `.` and `..` removed one segment at a time, an empty segment
 * (`//`) counting as one (`sub//../a.dart` is sub/a.dart). `..` above the
 * start is dropped when `clamp` (a package library: `package:app/../x` stays
 * in the package, *clamped set), else the path leaves (IP_URI_LEAVES). The
 * result into out, empty segments left out (the file system reads `a//b` as
 * a/b: dart opens bin/sub/a.dart for 'sub//a.dart'). IP_URI_DIR: the path
 * ends with `/` (it names a directory: dart fails to read 'u.dart/'). */
static int ip_uri_join(char *out, size_t sz, const char *base, const char *ref, bool clamp,
                       bool *clamped) {
    const char *seg[IP_SEGS_MAX];
    size_t len[IP_SEGS_MAX];
    int n = 0;
    for (const char *s = base; *s;) {
        IP_COUNT();
        size_t sl = strcspn(s, "/");
        if (n == IP_SEGS_MAX) {
            return IP_URI_LEAVES;
        }
        seg[n] = s;
        len[n++] = sl;
        s += sl;
        s += *s == '/' ? SKIP_ONE : 0;
    }
    const char *s = ref;
    for (;;) {
        IP_COUNT();
        size_t sl = strcspn(s, "/");
        bool last = s[sl] == '\0';
        bool dot = sl == SKIP_ONE && s[0] == '.';
        bool up = sl == PAIR_LEN && s[0] == '.' && s[1] == '.';
        if (up) {
            if (n > 0) {
                n--;
            } else if (clamp) {
                *clamped = true;
            } else {
                return IP_URI_LEAVES;
            }
        }
        if (!dot && !up) {
            if (n == IP_SEGS_MAX) {
                return IP_URI_LEAVES;
            }
            seg[n] = s;
            len[n++] = sl;
        }
        if (last) {
            break;
        }
        s += sl + SKIP_ONE;
    }
    /* s is the last segment: `` (a trailing `/`), `.` or `..` end in a directory */
    bool dir_end = !s[0] || strcmp(s, ".") == 0 || strcmp(s, "..") == 0;
    size_t o = 0;
    for (int i = 0; i < n; i++) {
        if (len[i] == 0) {
            continue;
        }
        if (o + len[i] + PAIR_LEN > sz) {
            return IP_URI_LEAVES;
        }
        if (o) {
            out[o++] = '/';
        }
        memcpy(out + o, seg[i], len[i]);
        o += len[i];
    }
    out[o] = '\0';
    return dir_end || o == 0 ? IP_URI_DIR : IP_URI_FILE;
}

/* The package of a repository file: the one whose pubspec.yaml is in its
 * directory or the nearest above. NULL when none is, or *unknown when a
 * pubspec too long for the rule may be the nearest. */
static const ip_pkg_t *ip_pkg_of(const cbm_include_universe_t *u, const char *rel, bool *unknown) {
    char dir[IP_PATH_MAX];
    if (!ip_dirname(dir, sizeof(dir), rel)) {
        *unknown = true;
        return NULL;
    }
    for (;;) {
        IP_COUNT();
        const char *key = dir[0] ? dir : ".";
        if (u->long_pubs > 0 && strlen(dir) + sizeof("/pubspec.yaml") > IP_PATH_MAX) {
            *unknown = true;
            return NULL;
        }
        const ip_pkg_t *pk = cbm_ht_get(u->pkgs, key);
        if (pk) {
            return pk;
        }
        if (!dir[0]) {
            return NULL;
        }
        char *slash = strrchr(dir, '/');
        if (slash) {
            *slash = '\0';
        } else {
            dir[0] = '\0';
        }
    }
}

/* The resolution class of a package answer (include_path.h; logged at debug
 * level as `include_path.dart_package class=`). */
static const char *const IP_CLASS[] = {
    [CBM_INCLUDE_DART_SELF] = "i_self",
    [CBM_INCLUDE_DART_PATH] = "ii_path",
    [CBM_INCLUDE_DART_TRANSITIVE] = "ii_transitive",
    [CBM_INCLUDE_DART_MEMBER] = "iii_member",
    [CBM_INCLUDE_DART_PLAIN] = "iv_plain",
    [CBM_INCLUDE_DART_EXTERNAL] = "v_external",
    [CBM_INCLUDE_DART_UNLISTED] = "vi_unlisted",
    [CBM_INCLUDE_DART_UNDECIDED] = "undecided",
};

/* `package:<name>/<path>` from the file rel: <path> under the lib/ of the
 * package <name> stands for in the importer's resolution. */
static cbm_include_path_verdict_t ip_dart_package(const cbm_include_universe_t *u, const char *rel,
                                                  const char *uri, char *cand, size_t cand_sz,
                                                  cbm_include_dart_class_t *cls, int *namesakes) {
    *cls = CBM_INCLUDE_DART_UNDECIDED;
    *namesakes = 0;
    const char *name = uri + IP_PACKAGE_SCHEME_LEN;
    const char *slash = strchr(name, '/');
    const char *path = slash ? slash + SKIP_ONE : NULL;
    char pname[IP_PATH_MAX];
    size_t nl = slash ? (size_t)(slash - name) : 0;
    if (nl == 0 || nl >= sizeof(pname) || !path[0] || strpbrk(path, "\\%?#")) {
        return CBM_INCLUDE_PATH_NONE;
    }
    for (const char *s = path; *s;) {
        size_t sl = strcspn(s, "/");
        if ((sl == SKIP_ONE && s[0] == '.') || (sl == PAIR_LEN && s[0] == '.' && s[1] == '.')) {
            return CBM_INCLUDE_PATH_NONE; /* not decided by dart */
        }
        s += sl;
        s += *s == '/' ? SKIP_ONE : 0;
    }
    memcpy(pname, name, nl);
    pname[nl] = '\0';
    bool unknown = false;
    const ip_pkg_t *own = ip_pkg_of(u, rel, &unknown);
    ip_pkg_t *root = own && !unknown && own->read ? own->root : NULL;
    if (!root) {
        /* no package, one whose resolution is unknown, or a pubspec the
         * reader does not take whole: undecided */
        return CBM_INCLUDE_PATH_NONE;
    }
    cbm_include_universe_t *mu = (cbm_include_universe_t *)u; /* the name table: under its lock */
    cbm_mutex_lock(&mu->lock);
    const ip_res_t *got = ip_res_get(mu, root, pname);
    ip_res_t e = got ? *got : (ip_res_t){.kind = IP_RES_UNDECIDED};
    bool unread = !got || root->rs->unread || root->rs->clash || root->rs->lost || !root->rs->whole;
    cbm_mutex_unlock(&mu->lock);
    if (unread) {
        /* a package of the resolution itself not read whole; a name with two
         * known sources in the closure: pub refuses the resolution ("version
         * solving failed"), dart resolves no package: URI;
         * or a package of the closure not read, a source the reader cannot
         * place, a workspace member the index does not hold: it may hold a
         * second source of the name. A readable closure is the condition for any
         * package: answer. */
        return CBM_INCLUDE_PATH_NONE;
    }
    const ip_pubname_t *pn = cbm_ht_get(u->pub_names, pname);
    switch (e.kind) {
    case IP_RES_ABSENT:
        /* listed by no package of the resolution: dart cannot resolve it,
         * or only through a package outside the
         * repository; unknown when a package the walk reached was not read */
        *cls = CBM_INCLUDE_DART_UNLISTED;
        return e.whole ? CBM_INCLUDE_PATH_NO_FILE : CBM_INCLUDE_PATH_NONE;
    case IP_RES_EXTERNAL:
    case IP_RES_PLAIN:
        /* pub's default host, git, a hosted URL, the SDK. No indexed pubspec
         * carries the name: no repository file (an override the index cannot
         * see would point at an indexed pubspec of that name, or at no
         * indexed file). One or more do, or a pubspec whose name the reader
         * did not take may: undecided (a version constraint lands here only
         * with two or more namesakes or such a pubspec; with exactly one,
         * ip_source takes its directory and the class is a path's). */
        *cls = e.kind == IP_RES_PLAIN ? CBM_INCLUDE_DART_PLAIN : CBM_INCLUDE_DART_EXTERNAL;
        *namesakes = pn ? pn->n : 0;
        return pn || u->unnamed_pubs > 0 ? CBM_INCLUDE_PATH_NONE : CBM_INCLUDE_PATH_NO_FILE;
    case IP_RES_UNDECIDED:
        return CBM_INCLUDE_PATH_NONE;
    case IP_RES_DIR:
        break;
    }
    *cls = e.pkg == own             ? CBM_INCLUDE_DART_SELF
           : e.via == IP_VIA_MEMBER ? CBM_INCLUDE_DART_MEMBER
           : e.via == IP_VIA_PATH   ? CBM_INCLUDE_DART_PATH
                                    : CBM_INCLUDE_DART_TRANSITIVE;
    bool clamped = false;
    char sub[IP_PATH_MAX];
    int k = ip_uri_join(sub, sizeof(sub), "", path, false, &clamped);
    if (k == IP_URI_DIR) {
        return CBM_INCLUDE_PATH_NO_FILE; /* 'package:app/u.dart/': dart fails to read it */
    }
    int w = k == IP_URI_FILE ? snprintf(cand, cand_sz, "%s/%s", e.pkg->lib, sub) : -1;
    return w > 0 && (size_t)w < cand_sz ? CBM_INCLUDE_PATH_FILE : CBM_INCLUDE_PATH_NONE;
}

/* A relative URI from the file rel. A file under its package's lib/ is the
 * library package:<name>/<path> (as dart analyze reads it), so the URI
 * resolves inside lib/ and a `..` above lib/ is dropped (fixtures f2_*: from
 * lib/app.dart, '../test/t.dart' is lib/test/t.dart, uri_does_not_exist).
 * Any other file resolves on disk, from its directory. `any_pubspec`: the
 * candidate also when the package's pubspec is not read whole (the one file
 * the URI means, for cbm_include_path_accepts; the rule itself then answers
 * NONE for a URI that leaves lib/). */
static cbm_include_path_verdict_t ip_dart_relative(const cbm_include_universe_t *u, const char *rel,
                                                   const char *uri, char *cand, size_t cand_sz,
                                                   bool any_pubspec) {
    if (uri[0] == '/' || strpbrk(uri, ":\\%?#")) {
        return CBM_INCLUDE_PATH_NONE; /* another scheme, or a path the rule cannot read */
    }
    bool unknown = false;
    const ip_pkg_t *own = ip_pkg_of(u, rel, &unknown);
    if (unknown) {
        return CBM_INCLUDE_PATH_NONE;
    }
    size_t ll = own ? strlen(own->lib) : 0;
    bool in_lib = own && strncmp(rel, own->lib, ll) == 0 && rel[ll] == '/';
    char dir[IP_PATH_MAX];
    if (!ip_dirname(dir, sizeof(dir), in_lib ? rel + ll + SKIP_ONE : rel)) {
        return CBM_INCLUDE_PATH_NONE;
    }
    bool clamped = false;
    char sub[IP_PATH_MAX];
    int k = ip_uri_join(sub, sizeof(sub), dir, uri, in_lib, &clamped);
    if (k == IP_URI_LEAVES || (clamped && !any_pubspec && (!own->read || !own->name))) {
        /* out of the repository; or out of lib/ in a package whose library
         * names are unknown (its pubspec is not read whole) */
        return CBM_INCLUDE_PATH_NONE;
    }
    if (k == IP_URI_DIR) {
        return CBM_INCLUDE_PATH_NO_FILE; /* 'u.dart/': dart fails to read it */
    }
    int w = in_lib ? snprintf(cand, cand_sz, "%s/%s", own->lib, sub)
                   : snprintf(cand, cand_sz, "%s", sub);
    return w > 0 && (size_t)w < cand_sz ? CBM_INCLUDE_PATH_FILE : CBM_INCLUDE_PATH_NONE;
}

/* A Dart URI: the one file it names when that exact path is indexed; provably
 * none otherwise. Existence is the listed path itself, never a node found by
 * name (lib/a.b.dart and lib/a/b.dart share one File node name: dart rejects
 * 'a/b.dart' when only lib/a.b.dart exists, fixtures f1_*). The answer reads
 * no other indexed path: a file of another letter case is not the file (dart
 * on a case-sensitive file system: uri_does_not_exist), and every indexed
 * Dart path the candidate could equal fits the listing. So deleting a Dart
 * file changes only the answers that named it. */
static cbm_include_path_verdict_t ip_dart_resolve(const cbm_include_universe_t *u, const char *rel,
                                                  const char *p, char *buf, size_t buf_sz) {
    buf[0] = '\0';
    if (strncmp(p, "dart:", IP_DART_SCHEME_LEN) == 0) {
        return CBM_INCLUDE_PATH_NO_FILE; /* a library of the SDK */
    }
    char cand[IP_PATH_MAX];
    cbm_include_path_verdict_t v;
    if (strncmp(p, "package:", IP_PACKAGE_SCHEME_LEN) == 0) {
        cbm_include_dart_class_t cls;
        int namesakes = 0;
        v = ip_dart_package(u, rel, p, cand, sizeof(cand), &cls, &namesakes);
        char ns[CBM_SZ_16];
        snprintf(ns, sizeof(ns), "%d", namesakes);
        cbm_log_debug("include_path.dart_package", "class", IP_CLASS[cls], "namesakes", ns, "file",
                      rel, "uri", p);
    } else {
        v = ip_dart_relative(u, rel, p, cand, sizeof(cand), false);
    }
    if (v != CBM_INCLUDE_PATH_FILE) {
        return v;
    }
    /* the listed path of a name the listing keeps without a CFML file: a CFML
     * file lists every path, which must not change a Dart answer */
    const char *cb = strrchr(cand, '/');
    bool listed =
        cbm_ht_get(u->listed, cand) && cbm_include_path_listed_name(cb ? cb + SKIP_ONE : cand);
    if (strlen(cand) >= buf_sz) {
        return CBM_INCLUDE_PATH_NONE;
    }
    memcpy(buf, cand, strlen(cand) + SKIP_ONE);
    return listed ? CBM_INCLUDE_PATH_FILE : CBM_INCLUDE_PATH_NO_FILE;
}

cbm_include_dart_class_t cbm_include_path_dart_class(const cbm_include_universe_t *u,
                                                     const char *rel, const char *uri) {
    cbm_include_dart_class_t cls = CBM_INCLUDE_DART_UNDECIDED;
    if (u && !ip_failed(u) && !u->dart_failed && rel && uri &&
        strncmp(uri, "package:", IP_PACKAGE_SCHEME_LEN) == 0) {
        char cand[IP_PATH_MAX];
        int namesakes = 0;
        (void)ip_dart_package(u, rel, uri, cand, sizeof(cand), &cls, &namesakes);
    }
    return cls;
}

cbm_include_path_verdict_t cbm_include_path_resolve(const cbm_include_universe_t *u,
                                                    const cbm_gbuf_t *graph, const char *project,
                                                    const char *rel, CBMLanguage lang,
                                                    const CBMImport *imp, char *buf,
                                                    size_t buf_sz) {
    const cbm_include_path_row_t *row = cbm_include_path_row(lang);
    if (!row || !imp || !imp->module_path || !imp->module_path[0] || !rel) {
        return CBM_INCLUDE_PATH_NOT_A_PATH;
    }
    const char *p = imp->module_path;
    (void)graph; /* existence is the listed path, never a node found by name */
    (void)project;
    if (lang == CBM_LANG_CFML && imp->kind != CBM_IMPORT_KIND_TEMPLATE) {
        return CBM_INCLUDE_PATH_NOT_A_PATH; /* a CFML import other than a template */
    }
    if (!u || ip_failed(u)) {
        return CBM_INCLUDE_PATH_NONE; /* no universe, or one an allocation failure left partial */
    }
    if (lang == CBM_LANG_CFML) {
        return ip_cfml_resolve(u, row, rel, p, buf, buf_sz);
    }
    if (row->dart_uri) {
        return u->dart_failed ? CBM_INCLUDE_PATH_NONE : ip_dart_resolve(u, rel, p, buf, buf_sz);
    }
    if (row->perl_module) {
        return ip_perl_resolve(u, row, rel, p, buf, buf_sz);
    }
    if (row->path_needs_suffix) {
        bool named = false;
        for (const char *const *s = row->suffixes; s && *s; s++) {
            named = named || ip_has_suffix(p, *s);
        }
        if (!named) {
            return CBM_INCLUDE_PATH_NOT_A_PATH;
        }
    }
    char dir[IP_PATH_MAX];
    if (p[0] == '/' || strpbrk(p, "$`") || (row->virtual_path && !ip_virtual_ok(p)) ||
        !ip_dirname(dir, sizeof(dir), rel)) {
        return CBM_INCLUDE_PATH_NONE; /* a path the rule cannot read */
    }
    /* The tail key: the path after its leading `./` and `../` segments (a
     * Make path climbing out of its directory, from any directory make runs
     * in, still names a file that ends with the rest). */
    const char *kp = p;
    while (strncmp(kp, "./", PAIR_LEN) == 0 || strncmp(kp, "../", IP_UP_LEN) == 0) {
        kp += kp[1] == '.' ? IP_UP_LEN : PAIR_LEN;
    }
    char key[IP_PATH_MAX];
    bool keyed = ip_join(key, sizeof(key), "", kp);
    if (row->whole_path_tail && keyed && ip_unique_tail(u, row, key, buf, buf_sz)) {
        return CBM_INCLUDE_PATH_FILE;
    }
    char cands[2][IP_PATH_MAX];
    int n = 0;
    if (row->base_file_dir && ip_join(cands[n], sizeof(cands[n]), dir, p)) {
        n++;
    }
    if (row->base_root && ip_join(cands[n], sizeof(cands[n]), "", p)) {
        n++;
    }
    if (ip_pick(u, cands, n, row->exactly_one, buf, buf_sz)) {
        /* A tail row gets here only when several indexed files end with the
         * path: the one beside the importer is an assumption about the include
         * root. Below the root, a base is an assumption about the directory
         * the tool runs in. Only a makefile at the root decides. */
        return row->whole_path_tail || dir[0] ? CBM_INCLUDE_PATH_GUESS : CBM_INCLUDE_PATH_FILE;
    }
    /* Proof of "no file": no indexed file is the path or ends with it, so no
     * include root or run directory inside the index can supply one (absence
     * at the bases alone would not do: another directory may). */
    return keyed && ip_absent_tail(u, row, key) ? CBM_INCLUDE_PATH_NO_FILE : CBM_INCLUDE_PATH_NONE;
}

/* The file's Module node (named by its path) when it has one: the node a
 * module-path import named before; else its File node. Only a node of that
 * exact file: a node found by name may be another file's (lib/a.b.dart and
 * lib/a/b.dart share one name). NULL when the file has neither. */
static const cbm_gbuf_node_t *ip_file_target(const cbm_pipeline_ctx_t *ctx, const char *path) {
    const cbm_gbuf_node_t **hits = NULL;
    int n = 0;
    if (cbm_gbuf_find_by_name(ctx->gbuf, path, &hits, &n) == 0 && hits) {
        for (int i = 0; i < n; i++) {
            if (hits[i] && hits[i]->label && strcmp(hits[i]->label, "Module") == 0 &&
                hits[i]->file_path && strcmp(hits[i]->file_path, path) == 0) {
                return hits[i];
            }
        }
    }
    const cbm_gbuf_node_t *f = cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, path);
    return f && f->file_path && strcmp(f->file_path, path) == 0 ? f : NULL;
}

bool cbm_include_path_decides(const cbm_pipeline_ctx_t *ctx, const char *rel, CBMLanguage lang,
                              const CBMImport *imp, const cbm_gbuf_node_t **out) {
    *out = NULL;
    bool template = imp && lang == CBM_LANG_CFML && imp->kind == CBM_IMPORT_KIND_TEMPLATE;
    if (!ctx || (!ctx->include_universe && !template) || !cbm_include_path_row(lang)) {
        return false;
    }
    char buf[IP_PATH_MAX];
    cbm_include_path_verdict_t v = cbm_include_path_resolve(
        ctx->include_universe, ctx->gbuf, ctx->project_name, rel, lang, imp, buf, sizeof(buf));
    if (v == CBM_INCLUDE_PATH_FILE) {
        /* the statement names this repository file: its node, or no edge when
         * the graph has none (a file in a skipped directory) */
        *out = ip_file_target(ctx, buf);
        return true;
    }
    /* proven to name no repository file: neither a file nor a symbol of the
     * repository can be its target. Otherwise (not a path, several files,
     * unknown) main's strategies propose the target, and
     * cbm_include_path_accepts judges it. A template path never falls
     * through to the symbol strategies. */
    return template || v == CBM_INCLUDE_PATH_NO_FILE;
}

/* `s` ends with `tail` at a '/' boundary (or is it). */
static bool ip_ends_with_path(const char *s, const char *tail) {
    size_t n = strlen(s);
    size_t t = strlen(tail);
    return t > 0 && n >= t && strcmp(s + n - t, tail) == 0 && (n == t || s[n - t - 1] == '/');
}

/* The Dart row: a URI means at most one file, so a proposed target is taken
 * only when it is a File or Module node (an import names a file, never a
 * symbol in it) of the one file a relative URI means, against the importer's
 * directory as the rule reads it (in its package's lib/ for a file under
 * lib/): no tail match, no root candidate ('../../x.dart' from lib/a.dart is
 * never tool/x.dart). A `package:` URI the rule does not decide
 * (its resolution unread or undecided), `dart:` or another scheme: nothing. */
static bool ip_dart_accepts(const cbm_pipeline_ctx_t *ctx, const char *rel, const char *p,
                            const cbm_gbuf_node_t *target) {
    const char *label = target->label;
    if (!ctx || !ctx->include_universe || !label ||
        (strcmp(label, "File") != 0 && strcmp(label, "Module") != 0) ||
        strncmp(p, "package:", IP_PACKAGE_SCHEME_LEN) == 0) {
        return false;
    }
    char cand[IP_PATH_MAX];
    return ip_dart_relative(ctx->include_universe, rel, p, cand, sizeof(cand), true) ==
               CBM_INCLUDE_PATH_FILE &&
           strcmp(cand, target->file_path) == 0;
}

bool cbm_include_path_accepts(const cbm_pipeline_ctx_t *ctx, const char *rel, CBMLanguage lang,
                              const CBMImport *imp, const cbm_gbuf_node_t *target) {
    const cbm_include_path_row_t *row = cbm_include_path_row(lang);
    if (!row || !target || lang == CBM_LANG_CFML) {
        return true; /* not a path row, nothing proposed, or CFML (see its row) */
    }
    const char *fp = target->file_path;
    const char *p = imp ? imp->module_path : NULL;
    if (!fp || !p || !p[0] || !rel) {
        return false;
    }
    if (row->dart_uri) {
        return ip_dart_accepts(ctx, rel, p, target);
    }
    /* the named path itself, or a file that ends with it */
    if (ip_ends_with_path(fp, p)) {
        return true;
    }
    /* one of the rule's own candidates: the path from the importer's
     * directory or from the root, `.` and `..` folded */
    char dir[IP_PATH_MAX];
    char cand[IP_PATH_MAX];
    if (ip_dirname(dir, sizeof(dir), rel) && ip_join(cand, sizeof(cand), dir, p) &&
        strcmp(cand, fp) == 0) {
        return true;
    }
    if (ip_join(cand, sizeof(cand), "", p) && strcmp(cand, fp) == 0) {
        return true;
    }
    /* the path after its leading `./` and `../` segments, as the rule's tail
     * key reads it, at a '/' boundary */
    const char *kp = p;
    while (strncmp(kp, "./", PAIR_LEN) == 0 || strncmp(kp, "../", IP_UP_LEN) == 0) {
        kp += kp[1] == '.' ? IP_UP_LEN : PAIR_LEN;
    }
    char key[IP_PATH_MAX];
    return ip_join(key, sizeof(key), "", kp) && ip_ends_with_path(fp, key);
}

static int ip_strcmp_ptr(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

int cbm_include_path_inventory_digest(const cbm_file_info_t *files, int count,
                                      char out[CBM_SHA256_HEX_LEN + 1]) {
    const char **sorted =
        count > 0 ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)count * sizeof(*sorted)) : NULL;
    if (count > 0 && !sorted) {
        return CBM_NOT_FOUND;
    }
    size_t n = 0;
    bool has_cfml = ip_has_cfml(files, count);
    for (int i = 0; i < count; i++) {
        const char *rel = files[i].rel_path;
        const char *base = rel ? strrchr(rel, '/') : NULL;
        base = base ? base + SKIP_ONE : rel;
        /* every path when a CFML template may name any file; else the names
         * whose indexed set decides an answer (not a Dart file) */
        if (rel && rel[0] && (has_cfml || ip_keyed_name(base))) {
            sorted[n++] = rel;
        }
    }
    if (n > SKIP_ONE) {
        qsort((void *)sorted, n, sizeof(*sorted), ip_strcmp_ptr);
    }
    cbm_sha256_ctx sha;
    cbm_sha256_init(&sha);
    static const char version[] = "include-inventory-v1";
    cbm_sha256_update(&sha, version, sizeof(version));
    for (size_t i = 0; i < n; i++) {
        cbm_sha256_update(&sha, sorted[i], strlen(sorted[i]) + SKIP_ONE);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)sorted);
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&sha, digest);
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        out[i * PAIR_LEN] = hex[digest[i] >> 4];
        out[i * PAIR_LEN + SKIP_ONE] = hex[digest[i] & 0x0f];
    }
    out[CBM_SHA256_HEX_LEN] = '\0';
    return 0;
}
