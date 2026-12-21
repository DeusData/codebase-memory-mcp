/*
 * site_bind.c — answers of the shared cross-file layer at call and usage
 * sites. See site_bind.h for where the resolvers ask and how they apply an
 * answer.
 *
 * The run's scope is the visibility closure (scope_closure.h) of every file
 * of a row language, from its scope facts (extract_scope.c): DEF events are
 * the definitions, INCLUDE events the includes, resolved to repository files
 * by the path rule (include_path.h), OPAQUE events parts the facts cannot
 * read. A usage is looked up by the type reference it ends (a QREF event).
 */
#include "pipeline/site_bind.h"

#include "cbm.h"
#include "foundation/compat_fs.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/str_util.h"
#include "graph_buffer/graph_buffer.h"
#include "pipeline/doc_links.h"
#include "pipeline/include_path.h"
#include "pipeline/import_binding.h"
#include "discover/discover.h"
#include "helpers.h"
#include "pipeline/lsp_surface.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/scope_closure.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* Strategies and confidences of the layer's edges: include rows (Protobuf),
 * and symbol-import rows (Scala). */
#define SB_PROVEN_STRATEGY "include_scope"
#define SB_POSSIBLE_STRATEGY "include_scope_may"
#define SB_PROVEN_IMPORT_STRATEGY "import_scope"
#define SB_POSSIBLE_IMPORT_STRATEGY "import_scope_may"
#define SB_PROVEN_CONF 0.95
#define SB_POSSIBLE_CONF 0.85

enum { SB_PATH_BUF = 1024, SB_PROPS_BUF = 2048 };

struct cbm_site_scope {
    cbm_closure_t *closure;
    int files;
    int stored_files;
    int unreadable_files;
    int includes;
    int includes_resolved;
    /* run totals (count only), summed by every resolver thread */
    _Atomic uint64_t proven;
    _Atomic uint64_t possible;
    _Atomic uint64_t drawn;
    _Atomic uint64_t same;
    _Atomic uint64_t disagree;
    _Atomic uint64_t present;
    _Atomic uint64_t unsettled;
    _Atomic uint64_t absent;
    /* CBM_SITE_BIND_DUMP=<path> (test-seam builds only): one line per
     * answered site and per settled possible answer, appended (measurement) */
    FILE *dump;
    /* building only: resolved include path -> the first import spelling
     * that named it (in spell_arena); freed before the closure is sealed */
    CBMHashTable *spellings;
    CBMArena spell_arena;
};

static const char *sb_verdict_name(cbm_closure_verdict_t v) {
    switch (v) {
    case CBM_CLOSURE_PROVEN:
        return "proven";
    case CBM_CLOSURE_POSSIBLE:
        return "possible";
    case CBM_CLOSURE_PROVEN_ABSENT:
        return "absent";
    default:
        return "no_answer";
    }
}

struct cbm_site_memo {
    cbm_closure_memo_t *closure_memo;
};

void cbm_pipeline_site_memo_free(cbm_site_memo_t *m) {
    if (m) {
        cbm_closure_memo_free(m->closure_memo);
        cbm_free(CBM_MEM_CLASS_OTHER, m);
    }
}

/* A POSSIBLE answer, settled when the file is done. */
struct sb_pending {
    int64_t source_id;
    const cbm_gbuf_node_t *target;
    int index; /* the usage or call in sf->result */
    bool is_call;
    bool main_drew;                     /* usage: main's chain drew a USAGE edge at the site */
    const cbm_gbuf_node_t *main_target; /* ... to this node */
};

/* ── Building the run's scope ───────────────────────────────────────── */

/* One file's facts: fresh (a result) or stored (a surface row's "is"). */
typedef struct {
    const char *rel;
    CBMLanguage lang;
    const cbm_closure_lang_t *row;
    const CBMFileResult *result; /* fresh */
    cbm_lsp_scope_facts_t facts; /* stored */
    bool stored;
    bool readable;
    int index; /* in the closure */
} sb_file_t;

static void sb_parents_resolve(cbm_site_scope_t *sc, const sb_file_t *f);

/* Counted work of the Scala ancestry (growth tests): the parent resolution's
 * steps and the closure's ancestry work. */
static _Atomic uint64_t g_ancestry_steps;

/* The package a file's facts name: every INCLUDE event carries it; NULL
 * (unknown) for a file without one. */
/* The file's package: the one its INCLUDE events carry; a file without one
 * (no import) gives it through its definitions: the full name of the one with
 * the fewest components is the package followed by its name (a top-level
 * definition; a nested one has more). NULL: unknown (no import, no
 * definition). `buf` holds a derived package. */
static const char *sb_package(const CBMScopeEvent *ev, int n, char *buf, size_t cap) {
    const char *clause = NULL; /* the innermost package clause (Scala's PACKAGE events) */
    for (int i = 0; i < n; i++) {
        if (ev[i].kind == CBM_SCOPE_PACKAGE && ev[i].name) {
            clause = ev[i].name;
        }
    }
    if (clause) {
        return clause;
    }
    int best = -1;
    size_t best_dots = SIZE_MAX;
    for (int i = 0; i < n; i++) {
        if (ev[i].kind == CBM_SCOPE_INCLUDE && ev[i].qual) {
            return ev[i].qual; /* a stored row's INCLUDE carries none: read the definitions */
        }
        if (ev[i].kind == CBM_SCOPE_DEF && ev[i].qual && ev[i].name) {
            size_t dots = 0;
            for (const char *c = ev[i].qual; *c; c++) {
                dots += *c == '.';
            }
            if (dots < best_dots) {
                best_dots = dots;
                best = i;
            }
        }
    }
    if (best < 0) {
        return NULL;
    }
    const char *qual = ev[best].qual;
    size_t ql = strlen(qual);
    size_t nl = strlen(ev[best].name);
    if (ql == nl) {
        return strcmp(qual, ev[best].name) == 0 ? "" : NULL;
    }
    if (ql <= nl + SKIP_ONE || qual[ql - nl - SKIP_ONE] != '.' ||
        strcmp(qual + ql - nl, ev[best].name) != 0 || ql - nl - SKIP_ONE >= cap) {
        return NULL;
    }
    memcpy(buf, qual, ql - nl - SKIP_ONE);
    buf[ql - nl - SKIP_ONE] = '\0';
    return buf;
}

static void sb_add_events(const cbm_pipeline_ctx_t *ctx, cbm_site_scope_t *sc, const sb_file_t *f) {
    const CBMScopeEvent *ev = f->stored ? f->facts.events : f->result->scope.items;
    int n = f->stored ? f->facts.event_count : f->result->scope.count;
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &ev[i];
        bool conditional = (e->flags & CBM_SCOPE_CONDITIONAL) != 0;
        switch (e->kind) {
        case CBM_SCOPE_DEF: {
            const CBMDefinition *d = NULL;
            if (f->stored && e->index >= 0 && e->index < f->facts.def_count) {
                d = &f->facts.defs[e->index];
            } else if (!f->stored && e->index >= 0 && e->index < f->result->defs.count) {
                d = &f->result->defs.items[e->index];
            }
            (void)cbm_closure_add_def_flags(
                sc->closure, f->index, e->name, e->qual, d ? d->qualified_name : NULL, conditional,
                (uint8_t)(e->flags & (CBM_SCOPE_STATIC | CBM_SCOPE_OBJECT | CBM_SCOPE_PARENTS |
                                      CBM_SCOPE_TYPE | CBM_SCOPE_TEMPLATE)));
            if (sc->dump) {
                fprintf(sc->dump, "D\t%s\t%s\t%s\t%s\n", f->rel, e->name ? e->name : "",
                        e->qual ? e->qual : "", d && d->qualified_name ? d->qualified_name : "");
            }
            break;
        }
        case CBM_SCOPE_ASSIGN:
            /* a name defined here with no node of the graph (a Scala val: its
             * full name; Protobuf: none) */
            (void)cbm_closure_add_def_flags(
                sc->closure, f->index, e->name, f->row->symbol_imports ? e->qual : NULL, NULL,
                conditional,
                (uint8_t)(e->flags & (CBM_SCOPE_STATIC | CBM_SCOPE_OBJECT | CBM_SCOPE_PARENTS |
                                      CBM_SCOPE_TYPE | CBM_SCOPE_TEMPLATE)));
            break;
        case CBM_SCOPE_MEMBER:
            if (f->row->symbol_imports && e->qual) {
                (void)cbm_closure_add_member(sc->closure, f->index, e->qual,
                                             (e->flags & CBM_SCOPE_OBJECT) != 0, e->name);
            }
            break;
        case CBM_SCOPE_PACKAGE:
            (void)cbm_closure_add_package(sc->closure, f->index, e->name);
            break;
        case CBM_SCOPE_ACCESS:
            if (f->row->symbol_imports && e->qual) {
                (void)cbm_closure_add_access(sc->closure, f->index, e->qual,
                                             (uint8_t)(e->flags & ~CBM_SCOPE_CONDITIONAL), e->name);
            }
            break;
        case CBM_SCOPE_INCLUDE: {
            if (f->row->symbol_imports) {
                break; /* names, not files: read at the referring site */
            }
            CBMImport imp;
            memset(&imp, 0, sizeof(imp));
            if (f->stored && e->index >= 0 && e->index < f->facts.module_count) {
                imp.module_path = f->facts.modules[e->index];
            } else if (!f->stored && e->index >= 0 && e->index < f->result->imports.count) {
                imp = f->result->imports.items[e->index];
            }
            char path[SB_PATH_BUF];
            int target = CBM_NOT_FOUND;
            if (imp.module_path &&
                cbm_include_path_resolve(ctx->include_universe, ctx->gbuf, ctx->project_name,
                                         f->rel, f->lang, &imp, path,
                                         sizeof(path)) == CBM_INCLUDE_PATH_FILE) {
                target = cbm_closure_file(sc->closure, path);
            }
            if (target >= 0 && sc->spellings) {
                const char *first = cbm_ht_get(sc->spellings, path);
                if (!first) {
                    const char *k = cbm_arena_strdup(&sc->spell_arena, path);
                    const char *v = cbm_arena_strdup(&sc->spell_arena, imp.module_path);
                    if (k && v) {
                        cbm_ht_set(sc->spellings, k, (void *)v);
                    }
                } else if (strcmp(first, imp.module_path) != 0) {
                    /* one file named by two import spellings: protoc reads two
                     * virtual files that define the same names ("already
                     * defined"), so nothing through it is proven */
                    (void)cbm_closure_add_opaque(sc->closure, target);
                }
            }
            sc->includes++;
            sc->includes_resolved += target >= 0;
            (void)cbm_closure_add_include(sc->closure, f->index, target,
                                          (e->flags & CBM_SCOPE_REEXPORT) != 0);
            break;
        }
        case CBM_SCOPE_OPAQUE:
            (void)cbm_closure_add_opaque(sc->closure, f->index);
            break;
        default:
            break;
        }
    }
}

cbm_site_scope_t *cbm_pipeline_site_scope_build(const cbm_pipeline_ctx_t *ctx,
                                                const cbm_file_info_t *fresh, int fresh_count,
                                                CBMFileResult **cache, const cbm_file_info_t *all,
                                                int all_count, const cbm_lsp_surface_row_t *stored,
                                                int stored_count) {
    if (!ctx || !ctx->include_universe) {
        return NULL;
    }
    /* Row files: the fresh ones, then the other discovered ones (stored). */
    int nrow = 0;
    for (int i = 0; i < fresh_count; i++) {
        nrow += cbm_closure_lang(fresh[i].language) != NULL;
    }
    for (int i = 0; all && i < all_count; i++) {
        nrow += cbm_closure_lang(all[i].language) != NULL;
    }
    if (nrow == 0) {
        return NULL; /* no file of a row language: no cost at all */
    }
    cbm_site_scope_t *sc = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*sc));
    sb_file_t *files = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)nrow * sizeof(*files));
    bool *loaded = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)nrow * sizeof(*loaded));
    CBMHashTable *fresh_rel = cbm_ht_create(CBM_SZ_64);
    CBMHashTable *rows_by_rel = stored_count > 0 ? cbm_ht_create(CBM_SZ_256) : NULL;
    CBMArena facts_arena;
    cbm_arena_init(&facts_arena);
    bool ok = sc && files && loaded && fresh_rel && (stored_count == 0 || rows_by_rel);
    if (ok) {
        memset(sc, 0, sizeof(*sc));
        memset(files, 0, (size_t)nrow * sizeof(*files));
        memset(loaded, 0, (size_t)nrow * sizeof(*loaded));
        sc->closure = cbm_closure_new();
        ok = sc->closure != NULL;
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
        /* measurement only, in test-seam builds: the product never reads the
         * variable nor opens a file (sc->dump stays NULL) */
        char dump_path[SB_PATH_BUF];
        if (ok && cbm_safe_getenv("CBM_SITE_BIND_DUMP", dump_path, sizeof(dump_path), NULL)) {
            sc->dump = cbm_fopen(dump_path, "a");
        }
#endif
    } else if (sc) {
        memset(sc, 0, sizeof(*sc));
    }
    int n = 0;
    for (int i = 0; ok && i < fresh_count; i++) {
        const cbm_closure_lang_t *row = cbm_closure_lang(fresh[i].language);
        if (!row) {
            continue;
        }
        sb_file_t *f = &files[n];
        f->rel = fresh[i].rel_path;
        f->lang = fresh[i].language;
        f->row = row;
        f->result = cache ? cbm_pipeline_result_acquire(ctx, cache, i, NULL, &loaded[n]) : NULL;
        f->readable = f->result != NULL;
        cbm_ht_set(fresh_rel, f->rel, f);
        n++;
    }
    for (int i = 0; ok && i < stored_count; i++) {
        if (stored[i].rel_path) {
            cbm_ht_set(rows_by_rel, stored[i].rel_path, (void *)&stored[i]);
        }
    }
    for (int i = 0; ok && all && i < all_count; i++) {
        const cbm_closure_lang_t *row = cbm_closure_lang(all[i].language);
        if (!row || cbm_ht_get(fresh_rel, all[i].rel_path)) {
            continue;
        }
        sb_file_t *f = &files[n++];
        f->rel = all[i].rel_path;
        f->lang = all[i].language;
        f->row = row;
        f->stored = true;
        const cbm_lsp_surface_row_t *r = rows_by_rel ? cbm_ht_get(rows_by_rel, f->rel) : NULL;
        f->readable =
            r && cbm_lsp_surface_scope_from_json(&facts_arena, r->defs_json, &f->facts) == SKIP_ONE;
    }
    /* Files first, so an include can name any of them. */
    for (int i = 0; ok && i < n; i++) {
        sb_file_t *f = &files[i];
        const char *package = NULL;
        char pkgbuf[SB_PATH_BUF];
        if (f->readable) {
            package = f->stored ? sb_package(f->facts.events, f->facts.event_count, pkgbuf,
                                             sizeof(pkgbuf))
                                : sb_package(f->result->scope.items, f->result->scope.count, pkgbuf,
                                             sizeof(pkgbuf));
        }
        f->index = cbm_closure_add_file(sc->closure, f->rel, f->row, package);
        if (f->index < 0) {
            f->readable = false; /* a path seen twice: the first one stands */
            continue;
        }
        sc->files++;
        sc->stored_files += f->stored;
        if (!f->readable) {
            sc->unreadable_files++;
            (void)cbm_closure_add_opaque(sc->closure, f->index);
        }
    }
    if (ok) {
        cbm_arena_init(&sc->spell_arena);
        sc->spellings = cbm_ht_create(CBM_SZ_256);
    }
    long long events = 0; /* the facts the fresh results carry (memory reports) */
    for (int i = 0; ok && i < n; i++) {
        if (files[i].readable) {
            sb_add_events(ctx, sc, &files[i]);
            events += files[i].stored ? 0 : files[i].result->scope.count;
        }
    }
    if (sc && sc->spellings) {
        cbm_ht_free(sc->spellings);
        sc->spellings = NULL;
        cbm_arena_destroy(&sc->spell_arena);
    }
    ok = ok && cbm_closure_seal(sc->closure) == 0;
    /* the written parents, by the full names the sealed closure holds; then
     * the ancestry (on failure every inherits query is unknown) */
    uint64_t anc_work = ok ? cbm_closure_work(sc->closure) : 0;
    for (int i = 0; ok && i < n; i++) {
        if (files[i].readable && files[i].row->symbol_imports) {
            sb_parents_resolve(sc, &files[i]);
        }
    }
    if (ok) {
        (void)cbm_closure_seal_ancestry(sc->closure);
        atomic_fetch_add(&g_ancestry_steps, cbm_closure_work(sc->closure) - anc_work);
    }
    if (ok && sc->dump) {
        fprintf(sc->dump, "E\tfiles\t%d\tdefs\t%d\tfresh_events\t%lld\tevent_bytes\t%lld\n",
                sc->files, cbm_closure_def_count(sc->closure), events,
                events * (long long)sizeof(CBMScopeEvent));
    }
    for (int i = 0; files && i < n; i++) {
        if (!files[i].stored && files[i].result) {
            cbm_pipeline_result_release((CBMFileResult *)files[i].result, loaded[i]);
        }
    }
    cbm_arena_destroy(&facts_arena); /* the closure copied what it keeps */
    cbm_free(CBM_MEM_CLASS_OTHER, files);
    cbm_free(CBM_MEM_CLASS_OTHER, loaded);
    if (fresh_rel) {
        cbm_ht_free(fresh_rel);
    }
    if (rows_by_rel) {
        cbm_ht_free(rows_by_rel);
    }
    if (!ok) {
        cbm_pipeline_site_scope_free(sc);
        return NULL;
    }
    char b[4][CBM_SZ_16];
    snprintf(b[0], sizeof(b[0]), "%d", sc->files);
    snprintf(b[1], sizeof(b[1]), "%d", cbm_closure_def_count(sc->closure));
    snprintf(b[2], sizeof(b[2]), "%d", sc->includes);
    snprintf(b[3], sizeof(b[3]), "%d", sc->includes_resolved);
    cbm_log_info("site_bind.scope", "files", b[0], "defs", b[1], "includes", b[2], "resolved",
                 b[3]);
    return sc;
}

void cbm_pipeline_site_scope_free(cbm_site_scope_t *sc) {
    if (!sc) {
        return;
    }
    if (sc->closure) {
        char b[8][CBM_SZ_32];
        const _Atomic uint64_t *v[8] = {&sc->proven,   &sc->possible, &sc->drawn,     &sc->same,
                                        &sc->disagree, &sc->present,  &sc->unsettled, &sc->absent};
        for (int i = 0; i < 8; i++) {
            snprintf(b[i], sizeof(b[i]), "%llu", (unsigned long long)atomic_load(v[i]));
        }
        /* drawn and present together: whether a possible answer's edge was drawn
         * by the layer or already there depends on which worker's buffer holds
         * main's edge (route-dependent); that it exists does not */
        snprintf(b[2], sizeof(b[2]), "%llu",
                 (unsigned long long)(atomic_load(v[2]) + atomic_load(v[5])));
        cbm_log_info("site_bind.run", "proven", b[0], "possible", b[1], "possible_drawn", b[2],
                     "possible_same", b[3], "possible_disagree", b[4], "possible_unsettled", b[6],
                     "proven_absent", b[7]);
    }
    if (sc->dump) {
        fclose(sc->dump);
    }
    cbm_closure_free(sc->closure);
    cbm_free(CBM_MEM_CLASS_OTHER, sc);
}

/* Counted work of the symbol-row lookups (growth tests): every lookup and
 * every extent link followed, a search counted once. */
static _Atomic uint64_t g_lookup_steps;

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
uint64_t cbm_pipeline_site_bind_test_lookup_steps(void) {
    return atomic_load(&g_lookup_steps);
}

uint64_t cbm_pipeline_site_bind_test_ancestry_steps(void) {
    return atomic_load(&g_ancestry_steps);
}
#endif

/* ── The test seam ───────────────────────────────────────────────────── */

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
enum { SB_MARKS = 16 };
static struct {
    char name[CBM_SZ_128];
    char target[CBM_SZ_512];
    cbm_site_verdict_t verdict;
} g_marks[SB_MARKS];
static int g_nmarks;

void cbm_pipeline_site_bind_test_mark(const char *name, const char *target_qn,
                                      cbm_site_verdict_t verdict) {
    if (!name) {
        g_nmarks = 0;
        return;
    }
    if (g_nmarks < SB_MARKS) {
        snprintf(g_marks[g_nmarks].name, sizeof(g_marks[g_nmarks].name), "%s", name);
        snprintf(g_marks[g_nmarks].target, sizeof(g_marks[g_nmarks].target), "%s",
                 target_qn ? target_qn : "");
        g_marks[g_nmarks].verdict = verdict;
        g_nmarks++;
    }
}

/* The mark of a site's name, or -1. */
static int sb_marked(const char *name) {
    for (int i = 0; name && i < g_nmarks; i++) {
        if (strcmp(name, g_marks[i].name) == 0) {
            return i;
        }
    }
    return CBM_NOT_FOUND;
}

static _Atomic uint64_t g_dart_steps;

void cbm_pipeline_site_bind_test_dart_steps_reset(void) {
    atomic_store(&g_dart_steps, 0);
}

uint64_t cbm_pipeline_site_bind_test_dart_steps(void) {
    return atomic_load(&g_dart_steps);
}

#define SB_DART_STEPS(n) atomic_fetch_add(&g_dart_steps, (uint64_t)(n))
#else
#define SB_DART_STEPS(n) ((void)0)
#endif

/* ── Sites ───────────────────────────────────────────────────────────── */

void cbm_pipeline_site_bind_begin(cbm_site_file_t *sf, const cbm_pipeline_ctx_t *ctx,
                                  const cbm_gbuf_t *graph, const char *rel, CBMLanguage lang,
                                  const CBMFileResult *result, cbm_site_memo_t **memo,
                                  const CBMCallEvidence *evidence) {
    if (!sf) {
        return;
    }
    memset(sf, 0, sizeof(*sf));
    sf->ctx = ctx;
    sf->graph = graph;
    sf->result = result;
    sf->rel = rel;
    sf->lang = lang;
    sf->memo = memo;
    sf->evidence = evidence;
    sf->file = CBM_NOT_FOUND;
    if (result &&
        (lang == CBM_LANG_ELIXIR || lang == CBM_LANG_ERLANG || lang == CBM_LANG_HASKELL ||
         lang == CBM_LANG_LUA || lang == CBM_LANG_DLANG || lang == CBM_LANG_GDSCRIPT) &&
        result->imports.count) {
        sf->module_names = cbm_ht_create((uint32_t)result->imports.count);
        for (int i = 0; sf->module_names && i < result->imports.count; i++) {
            const CBMImport *imp = &result->imports.items[i];
            const char *key =
                lang == CBM_LANG_LUA && !imp->local_name ? imp->member : imp->local_name;
            if (imp->vis != CBM_VIS_NAMED || !key || !imp->module_path)
                continue;
            const CBMImport *prior = cbm_ht_get(sf->module_names, key);
            if (!prior || (prior->module_path && (strcmp(prior->module_path, imp->module_path) ||
                                                  prior->kind != imp->kind))) {
                static const CBMImport conflict;
                cbm_ht_set(sf->module_names, key, prior ? (void *)&conflict : (void *)imp);
            }
        }
    }
    const cbm_site_scope_t *sc = ctx ? ctx->site_scope : NULL;
    const cbm_closure_lang_t *row = cbm_closure_lang(lang);
    if (sc && result && graph && rel && row) {
        sf->file = cbm_closure_file(sc->closure, rel);
        sf->active = sf->file >= 0;
        sf->symbol = row->symbol_imports;
    }
}

/* The answer at every site of a file no row covers. */
static cbm_site_answer_t sb_no_answer(void) {
    cbm_site_answer_t none = {.verdict = CBM_SITE_NO_ANSWER, .res = {0}, .target = NULL};
    return none;
}

static cbm_site_answer_t sb_proven(const cbm_site_file_t *sf, const cbm_gbuf_node_t *target) {
    cbm_site_answer_t a = {.verdict = CBM_SITE_PROVEN, .target = target};
    a.res.qualified_name = target->qualified_name;
    a.res.strategy = sf->symbol ? SB_PROVEN_IMPORT_STRATEGY : SB_PROVEN_STRATEGY;
    a.res.confidence = SB_PROVEN_CONF;
    a.res.candidate_count = SKIP_ONE;
    return a;
}

/* Keep a POSSIBLE answer for the end step; false when out of memory (the
 * site then has no answer). */
static bool sb_pend(cbm_site_file_t *sf, const cbm_gbuf_node_t *source,
                    const cbm_gbuf_node_t *target, int index, bool is_call) {
    if (sf->npending >= sf->cap_pending) {
        int ncap = sf->cap_pending ? sf->cap_pending * PAIR_LEN : CBM_SZ_16;
        sb_pending_t *np = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)ncap * sizeof(*np));
        if (!np) {
            return false;
        }
        if (sf->npending) {
            memcpy(np, sf->pending, (size_t)sf->npending * sizeof(*np));
        }
        cbm_free(CBM_MEM_CLASS_RESOLVE, sf->pending);
        sf->pending = np;
        sf->cap_pending = ncap;
    }
    sf->pending[sf->npending++] = (sb_pending_t){.source_id = source->id,
                                                 .target = target,
                                                 .index = index,
                                                 .is_call = is_call,
                                                 .main_drew = false,
                                                 .main_target = NULL};
    return true;
}

/* Turn a target node and a verdict into the site's answer. */
static cbm_site_answer_t sb_answer(cbm_site_file_t *sf, cbm_site_verdict_t v,
                                   const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                                   int index, bool is_call) {
    if (!target) {
        return sb_no_answer();
    }
    if (v == CBM_SITE_PROVEN) {
        sf->proven++;
        return sb_proven(sf, target);
    }
    if (v == CBM_SITE_POSSIBLE && sb_pend(sf, source, target, index, is_call)) {
        sf->possible++;
        cbm_site_answer_t a = {.verdict = CBM_SITE_POSSIBLE, .target = target};
        return a;
    }
    return sb_no_answer();
}

/* ── Dart: a bare call to a method of its own class ─────────────────── */

/* One Method definition of the file, keyed by its class and name. */
struct sb_dart_method {
    const char *cls; /* the definition's parent_class */
    const char *name;
    int index; /* in result->defs */
};

static int sb_dart_method_cmp(const void *left, const void *right) {
    const sb_dart_method_t *a = left;
    const sb_dart_method_t *b = right;
    int c = strcmp(a->cls, b->cls);
    return c ? c : strcmp(a->name, b->name);
}

/* The file's Method table, made once: false when it could not be made. */
static bool sb_dart_methods(cbm_site_file_t *sf) {
    if (sf->dart_methods_state) {
        return sf->dart_methods_state > 0;
    }
    sf->dart_methods_state = CBM_NOT_FOUND;
    const CBMDefArray *defs = &sf->result->defs;
    int n = 0;
    for (int i = 0; i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        n += d->label && strcmp(d->label, "Method") == 0 && d->parent_class && d->name;
    }
    sb_dart_method_t *table = NULL;
    if (n > 0) {
        table = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(*table));
        if (!table) {
            return false;
        }
        int k = 0;
        for (int i = 0; i < defs->count; i++) {
            const CBMDefinition *d = &defs->items[i];
            if (d->label && strcmp(d->label, "Method") == 0 && d->parent_class && d->name) {
                table[k++] = (sb_dart_method_t){d->parent_class, d->name, i};
            }
        }
        qsort(table, (size_t)n, sizeof(*table), sb_dart_method_cmp);
        SB_DART_STEPS(n);
    }
    sf->dart_methods = table;
    sf->dart_method_count = n;
    sf->dart_methods_state = SKIP_ONE;
    return true;
}

/* The one Method definition named `name` that the class `cls` declares, or
 * NULL (none, or more than one). */
static const CBMDefinition *sb_dart_own_method(const cbm_site_file_t *sf, const char *cls,
                                               const char *name) {
    SB_DART_STEPS(1);
    const sb_dart_method_t key = {cls, name, 0};
    const sb_dart_method_t *t = sf->dart_methods;
    int n = sf->dart_method_count;
    const sb_dart_method_t *hit =
        t ? (const sb_dart_method_t *)bsearch(&key, t, (size_t)n, sizeof(key), sb_dart_method_cmp)
          : NULL;
    if (!hit || (hit > t && sb_dart_method_cmp(hit - 1, &key) == 0) ||
        (hit + 1 < t + n && sb_dart_method_cmp(hit + 1, &key) == 0)) {
        return NULL;
    }
    return &sf->result->defs.items[hit->index];
}

static bool sb_dart_class_like(const char *label) {
    return label && (strcmp(label, "Class") == 0 || strcmp(label, "Enum") == 0 ||
                     strcmp(label, "Interface") == 0);
}

/* The file's parse had an error. Recovery can attach a later declaration's
 * members to an earlier class or swallow a local declaration, so neither the
 * enclosing class nor the local bindings are trusted anywhere in the file. */
static bool sb_dart_parse_error(const CBMFileResult *r) {
    return r->has_error || r->parse_incomplete || r->tree_has_error;
}

/* A Dart call: the one step of the lexical lookup this layer answers. The
 * class fact is read first and stands for the whole record: a record
 * without it is read no further. */
static cbm_site_answer_t sb_dart_call(cbm_site_file_t *sf, const CBMCall *call) {
    uint16_t fact = call->enclosing_class;
    if (fact == CBM_CALL_CLASS_UNKNOWN) {
        return sb_no_answer();
    }
    if (sb_dart_parse_error(sf->result)) {
        return sb_no_answer();
    }
    if (fact == CBM_CALL_CLASS_NONE || fact == CBM_CALL_CLASS_UNDEFINED) {
        return sb_no_answer();
    }
    if (call->callee_not_bare) {
        return sb_no_answer();
    }
    if (call->callee_is_locally_bound) {
        return sb_no_answer();
    }
    /* The class's definition: an index is only as good as the array it
     * points into, so its kind and its lines are checked against the call. */
    const CBMDefArray *defs = &sf->result->defs;
    int at = (int)fact - SKIP_ONE;
    if (at >= defs->count) {
        return sb_no_answer();
    }
    const CBMDefinition *cls = &defs->items[at];
    if (!sb_dart_class_like(cls->label) || !cls->qualified_name) {
        return sb_no_answer();
    }
    if (call->start_line < (int)cls->start_line || call->start_line > (int)cls->end_line) {
        return sb_no_answer();
    }
    if (!call->callee_name || !sf->graph || !sb_dart_methods(sf)) {
        return sb_no_answer();
    }
    const CBMDefinition *method = sb_dart_own_method(sf, cls->qualified_name, call->callee_name);
    if (!method || !method->qualified_name) {
        return sb_no_answer();
    }
    const cbm_gbuf_node_t *target = cbm_gbuf_find_by_qn(sf->graph, method->qualified_name);
    if (!target || !target->label || strcmp(target->label, "Method") != 0) {
        return sb_no_answer();
    }
    sf->proven++;
    cbm_site_answer_t a = sb_proven(sf, target);
    a.res.strategy = SB_PROVEN_IMPORT_STRATEGY;
    return a;
}

/* ── Scala: binding precedence ───────────────────────────────────────── */

typedef struct {
    uint32_t start;
    uint32_t end;
    const char *full;
    uint8_t flags;
} sb_body_t;

typedef struct {
    uint32_t start;
    uint32_t end;
    const char *name; /* NULL: any name */
} sb_shadow_t;

/* A list of ints in the lex arena. */
typedef struct {
    int *v;
    int n;
    int cap;
} sb_list_t;

static bool sb_list_push(CBMArena *a, sb_list_t *l, int x) {
    if (l->n == l->cap) {
        int ncap = l->cap ? l->cap * PAIR_LEN : CBM_SZ_4;
        int *nv = cbm_arena_alloc(a, (size_t)ncap * sizeof(int));
        if (!nv) {
            return false;
        }
        if (l->n) {
            memcpy(nv, l->v, (size_t)l->n * sizeof(int));
        }
        l->v = nv;
        l->cap = ncap;
    }
    l->v[l->n++] = x;
    return true;
}

/* A wildcard import, resolved once per file. */
typedef struct {
    bool usable; /* an object or a package of the run */
    bool open;   /* an object with parents: its members are not read whole */
} sb_wild_t;

/* One target of a file's usable wildcard imports. */
typedef struct {
    const char *full; /* the object or package it imports */
    sb_list_t xs;     /* the `wild` entries importing it, in source order */
    uint32_t mark;    /* the walk that last took its entries */
} sb_wtarget_t;

/* A name's walk over the file's usable wildcard imports whose target has a
 * member of it: the entries found so far (in walk order) and where the walk
 * stands. Kept per name once every wildcard of the file is in, so each lookup
 * reads only as far as its question needs. */
typedef struct {
    sb_list_t hits;            /* `wild` entries found */
    const char *const *owners; /* the run's owners of the name, or NULL: the file's targets */
    int nowners;
    int next; /* the next owner or target to read */
    uint32_t id;
    bool done;
} sb_wwalk_t;

/* One file's lexical facts (its fresh scope events), made on its first site. */
struct sb_lex {
    const char **pkgs; /* the packages its clauses make visible, outermost first */
    int npkgs;
    sb_body_t *bodies; /* by start (outer first on a tie) */
    int nbodies;
    int *body_parent;     /* the body around each, -1 */
    sb_shadow_t *shadows; /* any-name ones, then by name; each group by start */
    int nshadows;
    int *shadow_parent; /* the shadow of the same group around each, -1 */
    int *named;         /* the named imports' indexes, by local name */
    int nnamed;
    int *wild; /* the other imports' indexes */
    int nwild;
    sb_wild_t *wild_info;  /* per entry of `wild` */
    const char **imp_path; /* per import: the full name its path denotes, NULL: cannot be told */
    bool *pkg_open;        /* per package: an object with parents is its package object */
    sb_body_t *news;       /* the types `new` expressions name, by start */
    int nnews;
    int *new_parent;
    int nany; /* the any-name shadows (they come first) */
    /* the distinct targets of the usable wildcard imports (objects open or
     * not, packages), and target full name -> its index in `wt` + 1; which
     * of them has a member of a name is read from the run's closure
     * (cbm_closure_member_owners), not copied per file */
    sb_wtarget_t *wt;
    int nwt;
    CBMHashTable *wild_targets;
    bool resolved;  /* every wildcard import is in `wt` */
    uint32_t walks; /* the walks started (their ids) */
    /* member name -> sb_wwalk_t*, kept per name asked once every wildcard is
     * in `wt` */
    CBMHashTable *wild_names;
    /* the earliest start of a wildcard import that may bind any name the
     * facts do not read (a given import, one outside the run, an object with
     * parents); UINT32_MAX: none */
    uint32_t wild_unknown_from;
    /* the names the file defines (its DEF and ASSIGN events): with the named
     * imports, the wildcards' members and the packages' members, every name a
     * site of the file can bind; built once per file */
    CBMHashTable *own_names;
    /* (template body, skipped flags, name) -> sb_level_t*: the level's own
     * candidates and whether a binding the facts do not read lies there; one
     * entry per distinct triple a site of the file asks */
    CBMHashTable *levels;
    CBMArena arena;
    bool opaque;
    uint64_t steps; /* counted work (growth) */
};

static bool sb_lex_resolve(cbm_site_file_t *sf, struct sb_lex *lx);
static const char *sb_join(char *buf, size_t cap, const char *a, const char *b);
static cbm_closure_memo_t *sb_memo(cbm_site_file_t *sf);
static sb_wwalk_t *sb_wwalk(const cbm_closure_t *cl, struct sb_lex *lx, const char *name,
                            sb_wwalk_t *tmp);
static int sb_wwalk_at(const cbm_closure_t *cl, struct sb_lex *lx, const char *name, sb_wwalk_t *w,
                       int i);

/* Any-name shadows first, then by name; by start, the longer first: a total
 * order in which an extent comes after the one around it. */
static int sb_shadow_cmp(const void *a, const void *b) {
    const sb_shadow_t *x = a;
    const sb_shadow_t *y = b;
    if (!x->name || !y->name) {
        if (x->name != y->name) {
            return x->name ? 1 : -1;
        }
    } else {
        int c = strcmp(x->name, y->name);
        if (c != 0) {
            return c;
        }
    }
    if (x->start != y->start) {
        return x->start < y->start ? -1 : 1;
    }
    return (x->end < y->end) - (x->end > y->end);
}

static int sb_body_cmp(const void *a, const void *b) {
    const sb_body_t *x = a;
    const sb_body_t *y = b;
    if (x->start != y->start) {
        return x->start < y->start ? -1 : 1;
    }
    if (x->end != y->end) {
        return x->end > y->end ? -1 : 1;
    }
    return strcmp(x->full ? x->full : "", y->full ? y->full : "");
}

/* The imports the named-import sort reads (one sort at a time, under the
 * lex build of one file: set and cleared around the qsort call). */
static _Thread_local const CBMImportArray *sb_sort_imports;

static int sb_named_cmp(const void *a, const void *b) {
    const CBMImport *x = &sb_sort_imports->items[*(const int *)a];
    const CBMImport *y = &sb_sort_imports->items[*(const int *)b];
    int c = strcmp(x->local_name, y->local_name);
    return c != 0 ? c : (*(const int *)a > *(const int *)b) - (*(const int *)a < *(const int *)b);
}

/* Link each extent of a sorted array (start then end as its first two
 * uint32 fields) to the nearest earlier one of its group around it; groups
 * of shadows are their names (`by_name`). */
static bool sb_link(void *items, int n, size_t size, int **parent_out, bool by_name) {
    *parent_out = NULL;
    if (n == 0) {
        return true;
    }
    int *parent = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(int));
    int *stack = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(int));
    if (!parent || !stack) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, parent);
        cbm_free(CBM_MEM_CLASS_RESOLVE, stack);
        return false;
    }
    int top = 0;
    for (int i = 0; i < n; i++) {
        const uint32_t *ext = (const uint32_t *)((const char *)items + (size_t)i * size);
        if (by_name && i > 0) {
            const sb_shadow_t *a = (const sb_shadow_t *)items + i - SKIP_ONE;
            const sb_shadow_t *b = (const sb_shadow_t *)items + i;
            if ((a->name == NULL) != (b->name == NULL) ||
                (a->name && strcmp(a->name, b->name) != 0)) {
                top = 0; /* a new group */
            }
        }
        while (top > 0) {
            const uint32_t *o =
                (const uint32_t *)((const char *)items + (size_t)stack[top - SKIP_ONE] * size);
            if (o[1] >= ext[1]) {
                break; /* it holds this one */
            }
            top--;
        }
        parent[i] = top > 0 ? stack[top - SKIP_ONE] : CBM_NOT_FOUND;
        stack[top++] = i;
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, stack);
    *parent_out = parent;
    return true;
}

static void sb_site_forget(const struct sb_lex *lx);

static void sb_lex_free(struct sb_lex *lx) {
    if (lx) {
        sb_site_forget(lx); /* no site points into a freed table */
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->pkgs);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->bodies);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->body_parent);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->shadows);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->shadow_parent);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->named);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->wild);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->wild_info);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->imp_path);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->pkg_open);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->news);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx->new_parent);
        if (lx->wild_names) {
            cbm_ht_free(lx->wild_names);
        }
        if (lx->wild_targets) {
            cbm_ht_free(lx->wild_targets);
        }
        if (lx->own_names) {
            cbm_ht_free(lx->own_names);
        }
        if (lx->levels) {
            cbm_ht_free(lx->levels); /* its keys and values are in the arena */
        }
        cbm_arena_destroy(&lx->arena);
        cbm_free(CBM_MEM_CLASS_RESOLVE, lx);
    }
}

static struct sb_lex *sb_lex(cbm_site_file_t *sf) {
    if (sf->lex) {
        return sf->lex;
    }
    const CBMScopeEventArray *ev = &sf->result->scope;
    int np = 0;
    int nb = 0;
    int ns = 0;
    int nn = 0;
    for (int i = 0; i < ev->count; i++) {
        np += ev->items[i].kind == CBM_SCOPE_PACKAGE;
        nb += ev->items[i].kind == CBM_SCOPE_BODY;
        ns += ev->items[i].kind == CBM_SCOPE_SHADOW;
        nn += ev->items[i].kind == CBM_SCOPE_NEW;
    }
    struct sb_lex *lx = cbm_alloc(CBM_MEM_CLASS_RESOLVE, sizeof(*lx));
    if (!lx) {
        return NULL;
    }
    memset(lx, 0, sizeof(*lx));
    cbm_arena_init(&lx->arena);
    lx->news = nn ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)nn * sizeof(*lx->news)) : NULL;
    lx->pkg_open = np ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)np * sizeof(*lx->pkg_open)) : NULL;
    if ((nn && !lx->news) || (np && !lx->pkg_open)) {
        sb_lex_free(lx);
        return NULL;
    }
    lx->pkgs = np ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)np * sizeof(*lx->pkgs)) : NULL;
    lx->bodies = nb ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)nb * sizeof(*lx->bodies)) : NULL;
    lx->shadows = ns ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)ns * sizeof(*lx->shadows)) : NULL;
    lx->own_names = cbm_ht_create(CBM_SZ_64);
    lx->levels = cbm_ht_create(CBM_SZ_64);
    if ((np && !lx->pkgs) || (nb && !lx->bodies) || (ns && !lx->shadows) || !lx->own_names ||
        !lx->levels) {
        sb_lex_free(lx);
        return NULL;
    }
    for (int i = 0; i < ev->count; i++) {
        const CBMScopeEvent *e = &ev->items[i];
        switch (e->kind) {
        case CBM_SCOPE_PACKAGE:
            if (e->name) {
                lx->pkgs[lx->npkgs++] = e->name;
            }
            break;
        case CBM_SCOPE_BODY:
            lx->bodies[lx->nbodies++] = (sb_body_t){(uint32_t)e->index, e->pos, e->name, e->flags};
            break;
        case CBM_SCOPE_SHADOW:
            lx->shadows[lx->nshadows++] = (sb_shadow_t){(uint32_t)e->index, e->pos, e->name};
            break;
        case CBM_SCOPE_NEW:
            lx->news[lx->nnews++] = (sb_body_t){(uint32_t)e->index, e->pos, NULL, 0};
            break;
        case CBM_SCOPE_DEF:
        case CBM_SCOPE_ASSIGN:
            if (e->name) {
                cbm_ht_set(lx->own_names, e->name, (void *)(intptr_t)SKIP_ONE);
            }
            break;
        case CBM_SCOPE_OPAQUE:
            lx->opaque = true;
            break;
        default:
            break;
        }
    }
    /* PACKAGE events carry no position: their order is the clauses' order.
     * Shadows by name (any-name ones first), bodies by start; each extent
     * linked to the nearest extent of its group around it (extents come from
     * syntax nodes: nested or apart). Imports: the named ones by local name,
     * the others in a list. */
    if (lx->nshadows > SKIP_ONE) {
        qsort(lx->shadows, (size_t)lx->nshadows, sizeof(*lx->shadows), sb_shadow_cmp);
    }
    if (lx->nbodies > SKIP_ONE) {
        qsort(lx->bodies, (size_t)lx->nbodies, sizeof(*lx->bodies), sb_body_cmp);
    }
    if (lx->nnews > SKIP_ONE) {
        qsort(lx->news, (size_t)lx->nnews, sizeof(*lx->news), sb_body_cmp);
    }
    while (lx->nany < lx->nshadows && !lx->shadows[lx->nany].name) {
        lx->nany++; /* counted once per file */
    }
    bool ok = sb_link(lx->shadows, lx->nshadows, sizeof(*lx->shadows), &lx->shadow_parent, true) &&
              sb_link(lx->bodies, lx->nbodies, sizeof(*lx->bodies), &lx->body_parent, false) &&
              sb_link(lx->news, lx->nnews, sizeof(*lx->news), &lx->new_parent, false);
    const CBMImportArray *imps = &sf->result->imports;
    if (ok && imps->count > 0) {
        lx->named = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)imps->count * sizeof(int));
        lx->wild = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)imps->count * sizeof(int));
        ok = lx->named && lx->wild;
        for (int i = 0; ok && i < imps->count; i++) {
            const CBMImport *imp = &imps->items[i];
            if (!imp->module_path) {
                continue;
            }
            if (imp->vis == CBM_VIS_NAMED && imp->local_name) {
                lx->named[lx->nnamed++] = i;
            } else if (imp->vis != CBM_VIS_NAMED) {
                lx->wild[lx->nwild++] = i;
            }
        }
        if (ok && lx->nnamed > SKIP_ONE) {
            sb_sort_imports = imps;
            qsort(lx->named, (size_t)lx->nnamed, sizeof(int), sb_named_cmp);
            sb_sort_imports = NULL;
        }
    }
    ok = ok && sb_lex_resolve(sf, lx);
    if (!ok) {
        sb_lex_free(lx);
        return NULL;
    }
    sf->lex = lx;
    return lx;
}

/* The innermost extent of [lo, hi) (sorted by start, linked to the extent
 * around each) holding `pos`, or -1: the last one starting at or before it,
 * then out along the links while it ended before `pos`. */
static int sb_extent_at(const void *items, size_t size, const int *parent, int lo, int hi,
                        uint32_t pos, uint64_t *steps) {
    int base = lo;
    (*steps)++; /* one search (its probes are its logarithm, not counted) */
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        const uint32_t *start = (const uint32_t *)((const char *)items + (size_t)mid * size);
        if (*start <= pos) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    for (int k = lo - SKIP_ONE; k >= base; k = parent[k]) {
        const uint32_t *ext = (const uint32_t *)((const char *)items + (size_t)k * size);
        (*steps)++;
        if (pos < ext[1]) { /* start <= pos already */
            return k;
        }
    }
    return CBM_NOT_FOUND;
}

/* Whether a binding the facts do not read covers `name` at `pos`. */
static bool sb_shadowed(struct sb_lex *lx, const char *name, uint32_t pos) {
    int nany = lx->nany;
    if (sb_extent_at(lx->shadows, sizeof(*lx->shadows), lx->shadow_parent, 0, nany, pos,
                     &lx->steps) >= 0) {
        return true;
    }
    int lo = nany;
    int hi = lx->nshadows;
    lx->steps++;      /* one search for the name's group */
    while (lo < hi) { /* the first of `name` */
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (strcmp(lx->shadows[mid].name, name) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    int end = lo;
    int top = lx->nshadows;
    while (end < top) { /* past the last of `name` */
        int mid = end + (top - end) / PAIR_LEN;
        if (strcmp(lx->shadows[mid].name, name) <= 0) {
            end = mid + SKIP_ONE;
        } else {
            top = mid;
        }
    }
    return sb_extent_at(lx->shadows, sizeof(*lx->shadows), lx->shadow_parent, lo, end, pos,
                        &lx->steps) >= 0;
}

enum { SB_DEFS_STACK = 16 };

/* Every definition of a full name: into `stack` when they fit, else into a
 * heap array (*heap, the caller frees it). The count, or -1 when memory ran
 * out. No count decides an answer: overloads of one node are one candidate. */
static int sb_by_full(const cbm_closure_t *cl, const char *full, cbm_closure_def_t *stack,
                      cbm_closure_def_t **heap, const cbm_closure_def_t **out) {
    *heap = NULL;
    *out = stack;
    int n = cbm_closure_by_full(cl, full, stack, SB_DEFS_STACK);
    if (n > SB_DEFS_STACK) {
        *heap = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)n * sizeof(**heap));
        if (!*heap) {
            return CBM_NOT_FOUND;
        }
        n = cbm_closure_by_full(cl, full, *heap, n);
        *out = *heap;
    }
    return n;
}

/* The definition flags the current call's lookup skips: a type (a type
 * alias, a trait, a class without a case companion) where a term is wanted,
 * nothing inside a `new` expression. Set around one call's lookup. */
static _Thread_local uint8_t sb_skip_flags;

/* The distinct graph nodes among a full name's definitions that pass a
 * filter: none, one (in *qn, *full, *flags), or several. */
typedef struct {
    int n; /* distinct nodes (a definition without a node counts as its own) */
    const char *qn;
    const char *full;
    uint8_t flags;
    bool conditional;
} sb_cands_t;

enum { SB_ANY_FILE = -2, SB_OTHER_FILES = -3 };

/* The site a lookup is for (set per call, and per import for its path): its
 * file's facts and the innermost body around its position (-1: none); the
 * position itself is not kept. A candidate's access is judged from it. */
static _Thread_local const struct sb_lex *sb_site_lx;
static _Thread_local int sb_site_body;
/* At the wildcard and package levels an inaccessible candidate is passed over,
 * as the compilers pass it over; anywhere else (an explicit import, a
 * qualified path) the compilers reject the reference, so it gives no answer. */
static _Thread_local bool sb_access_skip;

/* The site is the table `lx`'s: no site from here on (the thread's next
 * lookup without one judges a non-public candidate unplaced). */
static void sb_site_forget(const struct sb_lex *lx) {
    if (sb_site_lx == lx) {
        sb_site_lx = NULL;
        sb_site_body = CBM_NOT_FOUND;
    }
}

static void sb_site_set(const struct sb_lex *lx, uint32_t pos) {
    uint64_t steps = 0; /* one search per site, not per candidate */
    sb_site_lx = lx;
    sb_site_body = lx && lx->nbodies > 0
                       ? sb_extent_at(lx->bodies, sizeof(*lx->bodies), lx->body_parent, 0,
                                      lx->nbodies, pos, &steps)
                       : CBM_NOT_FOUND;
}

/* Whether the site is inside the template `full`: one of a companion pair
 * (`object` 0 or 1), or either (-1). */
static bool sb_site_inside(const char *full, int object) {
    const struct sb_lex *lx = sb_site_lx;
    if (!lx) {
        return false;
    }
    for (int k = sb_site_body; k >= 0; k = lx->body_parent[k]) {
        const sb_body_t *b = &lx->bodies[k];
        if (b->full && strcmp(b->full, full) == 0 &&
            (object < 0 || ((b->flags & CBM_SCOPE_OBJECT) != 0) == (object != 0))) {
            return true;
        }
    }
    return false;
}

typedef enum {
    SB_SEEN = 0,  /* accessible from the site */
    SB_HIDDEN,    /* not accessible: the compilers pass it over or reject it */
    SB_UNPLACED,  /* a qualifier the facts cannot place: possible, never proven */
    SB_COMPANION, /* a private member of the companion through an import: scalac
                   * 2.11.12 passes it over, Scala 3.3.4 binds it */
} sb_vis_t;

/* Whether a definition is accessible from the site (Scala). */
static sb_vis_t sb_visible(const cbm_closure_def_t *d) {
    if (!d->access) {
        return SB_SEEN;
    }
    if (!d->domain || !sb_site_lx) {
        return SB_UNPLACED;
    }
    if (d->access & CBM_SCOPE_ACC_PACKAGE) { /* the package and the packages in it */
        const struct sb_lex *lx = sb_site_lx;
        const char *pkg = lx->npkgs ? lx->pkgs[lx->npkgs - SKIP_ONE] : "";
        size_t l = strlen(d->domain);
        bool in =
            l == 0 ? !pkg[0] : strncmp(pkg, d->domain, l) == 0 && (pkg[l] == '\0' || pkg[l] == '.');
        return in ? SB_SEEN : SB_HIDDEN;
    }
    if (d->access & CBM_SCOPE_ACC_QUALIFIED) { /* [X]: inside the template X (either of a pair) */
        return sb_site_inside(d->domain, -1) ? SB_SEEN : SB_HIDDEN;
    }
    int object = (d->access & CBM_SCOPE_ACC_OBJECT) ? 1 : 0;
    if (sb_site_inside(d->domain, object)) {
        return SB_SEEN; /* inside its owner */
    }
    if (!(d->access & CBM_SCOPE_ACC_THIS) && sb_site_inside(d->domain, !object)) {
        return SB_COMPANION;
    }
    return SB_HIDDEN;
}

/* `file`: only definitions of that file; SB_OTHER_FILES (with `self`): all
 * but `self`'s; SB_ANY_FILE: any. `want_static`: 1 static only, 0 not static. */
static void sb_take_full(const cbm_closure_t *cl, const char *full, int file, int self,
                         int want_static, sb_cands_t *c) {
    cbm_closure_def_t stack[SB_DEFS_STACK];
    cbm_closure_def_t *heap = NULL;
    const cbm_closure_def_t *defs = NULL;
    int n = sb_by_full(cl, full, stack, &heap, &defs);
    if (n < 0) {
        c->n += PAIR_LEN; /* out of memory: no answer */
        return;
    }
    for (int i = 0; i < n; i++) {
        const cbm_closure_def_t *d = &defs[i];
        if (d->flags & sb_skip_flags) {
            continue; /* a type where a term is wanted */
        }
        bool st = (d->flags & CBM_SCOPE_STATIC) != 0;
        if ((want_static == 1 && !st) || (want_static == 0 && st)) {
            continue;
        }
        if ((file >= 0 && d->file != file) || (file == SB_OTHER_FILES && d->file == self)) {
            continue;
        }
        sb_vis_t vis = sb_visible(d);
        if (vis == SB_HIDDEN && sb_access_skip) {
            continue; /* passed over: the next definition or level decides */
        }
        if (vis == SB_HIDDEN || vis == SB_COMPANION) {
            c->n += PAIR_LEN; /* rejected, or the version decides: no answer */
            continue;
        }
        /* a qualifier the facts cannot place: possible, never proven */
        bool unplaced = vis == SB_UNPLACED;
        if (c->n > 0 && d->qn && c->qn && strcmp(d->qn, c->qn) == 0) {
            c->conditional = c->conditional || d->conditional || unplaced;
            c->flags |= d->flags;
            continue; /* the same node (a class and its companion, overloads) */
        }
        c->n++;
        if (c->n == SKIP_ONE) {
            c->qn = d->qn;
            c->full = d->full;
            c->flags = d->flags;
            c->conditional = d->conditional || unplaced;
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, heap);
}

/* Whether a full name's definitions include an object with parents (its
 * members may be inherited: a wildcard import of it, or of the package it is
 * the package object of, is not read whole). */
static bool sb_open_object(const cbm_closure_t *cl, const char *full, bool *is_object) {
    cbm_closure_def_t stack[SB_DEFS_STACK];
    cbm_closure_def_t *heap = NULL;
    const cbm_closure_def_t *defs = NULL;
    int n = sb_by_full(cl, full, stack, &heap, &defs);
    bool open = n < 0; /* out of memory: not read whole */
    *is_object = false;
    for (int i = 0; i < n; i++) {
        if (defs[i].flags & CBM_SCOPE_OBJECT) {
            *is_object = true;
            open = open || (defs[i].flags & CBM_SCOPE_PARENTS);
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, heap);
    return open;
}

/* Whether a full name's definitions are an object and a class, case class or
 * trait beside it, its companion pair (two nodes: Owner and Owner#object). */
static bool sb_class_twin(const cbm_closure_t *cl, const char *full) {
    cbm_closure_def_t stack[SB_DEFS_STACK];
    cbm_closure_def_t *heap = NULL;
    const cbm_closure_def_t *defs = NULL;
    int n = sb_by_full(cl, full, stack, &heap, &defs);
    bool object = n < 0; /* out of memory: as a pair, no answer */
    bool other = n < 0;
    for (int i = 0; i < n; i++) {
        bool is_object = (defs[i].flags & CBM_SCOPE_OBJECT) != 0;
        object = object || is_object;
        other = other || !is_object;
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, heap);
    return object && other;
}

/* The full name an import's path denotes. Scala resolves its first
 * component where the import stands: from the innermost visible package
 * outward, then the root (`_root_.` names the root). NULL when an earlier
 * import of the file may bind that component (which one is meant is not
 * told here). A path nothing in the run has is kept as written: outside the
 * run, no member of it is read. */
static const char *sb_import_full(const cbm_closure_t *cl, struct sb_lex *lx,
                                  const CBMImportArray *imps, int self) {
    const CBMImport *imp = &imps->items[self];
    const char *path = imp->module_path;
    static const char root[] = "_root_.";
    if (strncmp(path, root, sizeof(root) - SKIP_ONE) == 0) {
        return path + sizeof(root) - SKIP_ONE;
    }
    size_t fl = strcspn(path, ".");
    char first[CBM_SZ_256];
    char buf[CBM_SZ_1K];
    if (fl == 0 || fl >= sizeof(first)) {
        return NULL;
    }
    memcpy(first, path, fl);
    first[fl] = '\0';
    /* an earlier named import of that name, or an earlier wildcard import
     * that may hold it */
    int lo = 0;
    int hi = lx->nnamed;
    lx->steps++;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (strcmp(imps->items[lx->named[mid]].local_name, first) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    for (int x = lo; x < lx->nnamed && strcmp(imps->items[lx->named[x]].local_name, first) == 0;
         x++) {
        if (imps->items[lx->named[x]].start_byte < imp->start_byte) {
            return NULL;
        }
    }
    /* imports are resolved in source order, so the wildcard index and the
     * earliest unread wildcard hold earlier imports only */
    if (lx->wild_unknown_from < imp->start_byte) {
        return NULL;
    }
    sb_wwalk_t tmp;
    sb_wwalk_t *ws = sb_wwalk(cl, lx, first, &tmp);
    for (int k = 0, x; (x = sb_wwalk_at(cl, lx, first, ws, k)) >= 0; k++) {
        if (imps->items[lx->wild[x]].start_byte < imp->start_byte) {
            return NULL; /* an earlier wildcard import binds it */
        }
    }
    for (int p = lx->npkgs - SKIP_ONE; p >= 0; p--) {
        lx->steps++;
        if (!sb_join(buf, sizeof(buf), lx->pkgs[p], first)) {
            return NULL;
        }
        if (cbm_closure_by_full(cl, buf, NULL, 0) > 0 || cbm_closure_package_known(cl, buf)) {
            return cbm_arena_sprintf(&lx->arena, "%s.%s", lx->pkgs[p], path);
        }
    }
    return path; /* the root's, or outside the run */
}

/* Wildcard import `x` of target `w`, under the file's entry for the target.
 * Its members are not copied: which target has a member of a name is read
 * from the run's closure when a site asks (sb_wwalk). */
static bool sb_wild_add(struct sb_lex *lx, const char *w, int x) {
    lx->steps++;
    if (!lx->wild_targets) {
        lx->wild_targets = cbm_ht_create(CBM_SZ_16);
        lx->wt = cbm_arena_alloc(&lx->arena, (size_t)lx->nwild * sizeof(*lx->wt));
        if (!lx->wild_targets || !lx->wt) {
            return false;
        }
    }
    intptr_t k = (intptr_t)cbm_ht_get(lx->wild_targets, w);
    if (k == 0) {
        memset(&lx->wt[lx->nwt], 0, sizeof(lx->wt[lx->nwt]));
        lx->wt[lx->nwt].full = w;
        k = ++lx->nwt;
        cbm_ht_set(lx->wild_targets, w, (void *)k);
    }
    return sb_list_push(&lx->arena, &lx->wt[k - SKIP_ONE].xs, x);
}

static void sb_list_append(CBMArena *a, sb_list_t *out, const sb_list_t *in, bool *ok) {
    for (int i = 0; *ok && i < in->n; i++) {
        *ok = sb_list_push(a, out, in->v[i]);
    }
}

/* A walk of `name` from its start: read from the smaller side, the run's
 * owners of the name (cbm_closure_member_owners: built once when the closure
 * is sealed, before any worker starts, and only read after, so every worker
 * shares it without a lock) or the file's targets, each asked whether it has
 * the name. */
static void sb_wwalk_start(const cbm_closure_t *cl, struct sb_lex *lx, const char *name,
                           sb_wwalk_t *w) {
    memset(w, 0, sizeof(*w));
    w->id = ++lx->walks;
    const char *const *owners = NULL;
    int n = lx->nwt > 0 ? cbm_closure_member_owners(cl, name, &owners) : 0;
    w->done = n <= 0;
    if (n > 0 && n <= lx->nwt) {
        w->owners = owners;
        w->nowners = n;
    }
}

/* The walk of `name`: kept per name once every wildcard of the file is in,
 * else `tmp` (while imports resolve, only the earlier ones are in). */
static sb_wwalk_t *sb_wwalk(const cbm_closure_t *cl, struct sb_lex *lx, const char *name,
                            sb_wwalk_t *tmp) {
    lx->steps++; /* one lookup */
    sb_wwalk_t *kept = lx->resolved && lx->wild_names ? cbm_ht_get(lx->wild_names, name) : NULL;
    if (kept) {
        return kept;
    }
    if (lx->resolved && !lx->wild_names) {
        lx->wild_names = cbm_ht_create(CBM_SZ_64);
    }
    sb_wwalk_t *w = lx->resolved && lx->wild_names ? cbm_arena_alloc(&lx->arena, sizeof(*w)) : NULL;
    const char *key = w ? cbm_arena_strdup(&lx->arena, name) : NULL;
    if (!w || !key) {
        sb_wwalk_start(cl, lx, name, tmp);
        return tmp;
    }
    sb_wwalk_start(cl, lx, name, w);
    cbm_ht_set(lx->wild_names, key, w);
    return w;
}

/* The walk's entry `i` (a `wild` entry), read on as far as it needs; -1 when
 * the name has fewer. A target whose entries the walk took already (an owner
 * named twice, for overloads) is not taken again. */
static int sb_wwalk_at(const cbm_closure_t *cl, struct sb_lex *lx, const char *name, sb_wwalk_t *w,
                       int i) {
    while (w->hits.n <= i && !w->done) {
        int k = CBM_NOT_FOUND;
        if (w->owners ? w->next >= w->nowners : w->next >= lx->nwt) {
            w->done = true;
            break;
        }
        lx->steps++;
        if (w->owners) {
            intptr_t t = (intptr_t)cbm_ht_get(lx->wild_targets, w->owners[w->next++]);
            k = t > 0 ? (int)(t - SKIP_ONE) : CBM_NOT_FOUND;
        } else {
            int t = w->next++;
            k = cbm_closure_has_member(cl, lx->wt[t].full, name) ? t : CBM_NOT_FOUND;
        }
        if (k >= 0 && lx->wt[k].mark != w->id) {
            lx->wt[k].mark = w->id;
            bool ok = true;
            sb_list_append(&lx->arena, &w->hits, &lx->wt[k].xs, &ok);
            if (!ok) {
                lx->opaque = true; /* memory ran out: nothing of the file is proven */
                w->done = true;
            }
        }
    }
    return i < w->hits.n ? w->hits.v[i] : CBM_NOT_FOUND;
}

/* Whether the templates on the path `path` are accessible from the site: each
 * prefix, and `path` itself when `whole` (a wildcard's target). An import
 * through an owner the importer cannot access does not compile. */
static bool sb_path_open(const cbm_closure_t *cl, const char *path, bool whole) {
    char buf[CBM_SZ_1K];
    size_t l = strlen(path);
    if (l >= sizeof(buf)) {
        return false;
    }
    memcpy(buf, path, l + SKIP_ONE);
    for (size_t end = 0; end <= l; end++) {
        if (!(buf[end] == '.' || (end == l && whole))) {
            continue;
        }
        char keep = buf[end];
        buf[end] = '\0';
        cbm_closure_def_t stack[SB_DEFS_STACK];
        cbm_closure_def_t *heap = NULL;
        const cbm_closure_def_t *defs = NULL;
        int n = sb_by_full(cl, buf, stack, &heap, &defs);
        bool open = n >= 0;
        for (int i = 0; open && i < n; i++) {
            open = sb_visible(&defs[i]) == SB_SEEN;
        }
        cbm_free(CBM_MEM_CLASS_RESOLVE, heap);
        buf[end] = keep;
        if (!open) {
            return false;
        }
    }
    return true;
}

/* Each import's full name, each wildcard import and each package resolved
 * once per file (not per call); false when memory ran out. Wildcard imports
 * come in source order in `wild`, so an import's earlier ones are resolved
 * before it. */
static bool sb_lex_resolve(cbm_site_file_t *sf, struct sb_lex *lx) {
    const cbm_closure_t *cl = sf->ctx->site_scope->closure;
    const CBMImportArray *imps = &sf->result->imports;
    lx->wild_unknown_from = UINT32_MAX; /* set again below as wildcards resolve */
    for (int p = 0; p < lx->npkgs; p++) {
        bool is_object = false;
        lx->pkg_open[p] = sb_open_object(cl, lx->pkgs[p], &is_object);
    }
    if (imps->count == 0) {
        lx->resolved = true;
        return true;
    }
    lx->imp_path = cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)imps->count * sizeof(*lx->imp_path));
    lx->wild_info =
        lx->nwild ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)lx->nwild * sizeof(*lx->wild_info))
                  : NULL;
    if (!lx->imp_path || (lx->nwild && !lx->wild_info)) {
        return false;
    }
    memset(lx->imp_path, 0, (size_t)imps->count * sizeof(*lx->imp_path));
    int x = 0;
    for (int i = 0; i < imps->count; i++) {
        if (!imps->items[i].module_path) {
            continue;
        }
        lx->imp_path[i] = sb_import_full(cl, lx, imps, i);
        bool wildcard = x < lx->nwild && lx->wild[x] == i;
        bool reachable = true;
        if (lx->imp_path[i]) {
            sb_site_set(lx, imps->items[i].start_byte);
            reachable = sb_path_open(cl, lx->imp_path[i], wildcard);
        }
        if (!reachable && !wildcard) {
            lx->imp_path[i] = NULL; /* which one it names is not told: no answer */
        }
        if (wildcard) {
            const char *w = lx->imp_path[i];
            bool is_object = false;
            bool open = w && sb_open_object(cl, w, &is_object);
            lx->wild_info[x].usable =
                w && reachable && (is_object || cbm_closure_package_known(cl, w));
            lx->wild_info[x].open = open;
            const CBMImport *imp = &imps->items[i];
            if (imp->vis != CBM_VIS_OPEN || !lx->wild_info[x].usable || open) {
                if (imp->start_byte < lx->wild_unknown_from) {
                    lx->wild_unknown_from = imp->start_byte;
                }
            }
            if (imp->vis == CBM_VIS_OPEN && lx->wild_info[x].usable && !sb_wild_add(lx, w, x)) {
                return false;
            }
            x++;
        }
    }
    lx->resolved = true;
    return true;
}

/* A name every class and object inherits from Any or AnyRef. */
static bool sb_anyref_name(const char *name) {
    static const char *const names[] = {"equals", "hashCode",     "toString",     "getClass",
                                        "wait",   "notify",       "notifyAll",    "synchronized",
                                        "clone",  "finalize",     "eq",           "ne",
                                        "##",     "isInstanceOf", "asInstanceOf", NULL};
    for (const char *const *n = names; *n; n++) {
        if (strcmp(*n, name) == 0) {
            return true;
        }
    }
    return false;
}

/* What kept a Scala answer from being proven (measurement: the dump). */
enum {
    SB_WHY_PARENTS = 1u << 0,   /* an enclosing template's members may be inherited */
    SB_WHY_WILDCARD = 1u << 1,  /* a wildcard import's names are not read whole */
    SB_WHY_PACKAGE = 1u << 2,   /* a package object's members may be inherited */
    SB_WHY_OPAQUE = 1u << 3,    /* the file has a part the facts cannot read */
    SB_WHY_COND = 1u << 4,      /* the definition is inside a parse error */
    SB_WHY_QUALIFIER = 1u << 5, /* Q.m: Q's own answer was not proven */
    SB_WHY_VERSION = 1u << 6    /* no answer: Scala 2 and Scala 3 bind the name differently */
};

typedef struct {
    cbm_closure_verdict_t verdict; /* PROVEN, POSSIBLE or NO_ANSWER */
    const char *qn;
    const char *full;
    uint32_t why; /* SB_WHY_* */
} sb_scala_t;

/* A level's candidates decide: one is the answer (possible when a binding
 * the facts do not read lay further in), several or one without a node is
 * no answer. */
static sb_scala_t sb_decide(const sb_cands_t *c, uint32_t why, bool opaque) {
    sb_scala_t r = {.verdict = CBM_CLOSURE_NO_ANSWER};
    if (c->n != SKIP_ONE || !c->qn) {
        return r;
    }
    r.qn = c->qn;
    r.full = c->full;
    r.why = why | (opaque ? SB_WHY_OPAQUE : 0) | (c->conditional ? SB_WHY_COND : 0);
    r.verdict = r.why ? CBM_CLOSURE_POSSIBLE : CBM_CLOSURE_PROVEN;
    return r;
}

/* The decimal digits of `v` into `buf` (no terminator): their count. */
static size_t sb_digits(char *buf, long long v) {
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

/* `a`.`b`, or `b` when `a` is empty, into `buf`; NULL when it does not fit
 * or is empty (the bytes snprintf "%s.%s" writes, without its locale lock). */
static const char *sb_join(char *buf, size_t cap, const char *a, const char *b) {
    size_t la = a && a[0] ? strlen(a) : 0;
    size_t lb = strlen(b);
    size_t n = la + (la ? SKIP_ONE : 0) + lb;
    if (n == 0 || n >= cap) {
        return NULL;
    }
    if (la) {
        memcpy(buf, a, la);
        buf[la] = '.';
        la++;
    }
    memcpy(buf + la, b, lb + SKIP_ONE);
    return buf;
}

/* An import binds the name (`imported`) and so does a member of the file's
 * innermost package from another file (`mate`): Scala 2 binds the package's
 * member before the file's imports (scalac 2.11.12 on the fixture: W and W2,
 * an explicit import too, "permanently hidden"), Scala 3 the import (the
 * specification). Unless both are the same node, the version decides. */
static bool sb_versions_differ(const sb_cands_t *imported, const sb_cands_t *mate) {
    if (mate->n == 0) {
        return false;
    }
    return !(imported->n == SKIP_ONE && mate->n == SKIP_ONE && imported->qn && mate->qn &&
             strcmp(imported->qn, mate->qn) == 0);
}

/* ── Scala: what the written parents of templates name ──────────────── */

/* One top-level import of a file, as the parent resolution reads it. */
typedef struct {
    const char *path; /* the full name its path denotes; NULL: cannot be told */
    const char *name; /* a named import's local name; NULL: a wildcard */
    uint8_t flags;    /* CBM_SCOPE_IMPORT_* */
} sb_pimp_t;

/* One file's parent resolution: what is read before the event at hand. */
typedef struct {
    const cbm_closure_t *cl;
    const cbm_closure_lang_t *row;
    int file;
    const char **pkgs; /* its package clauses so far, outermost first */
    int npkgs;
    sb_pimp_t *imps; /* its imports so far */
    int nimps;
    CBMHashTable *tmpls; /* "<full>\x1f<o|c>" -> its template's definition flags + 1 */
    CBMArena arena;
    uint64_t steps; /* counted work */
} sb_pctx_t;

enum { SB_BIND_NONE = 0, SB_BIND_ONE, SB_BIND_UNKNOWN };

/* What the imports so far bind `name` to (*full): an explicit import first,
 * else a wildcard's static member or subpackage. UNKNOWN when it cannot be
 * told: an import whose path cannot be told, two that differ, or none binding
 * it while a wildcard is not read whole (outside the run, givens, an object
 * with parents, one that may hide the name). */
static int sb_imports_bind(sb_pctx_t *p, const char *name, const char **full) {
    const char *one = NULL;
    for (int i = 0; i < p->nimps; i++) {
        const sb_pimp_t *m = &p->imps[i];
        p->steps++;
        if (!m->name || strcmp(m->name, name) != 0) {
            continue;
        }
        if (!m->path || (one && strcmp(one, m->path) != 0)) {
            return SB_BIND_UNKNOWN;
        }
        one = m->path;
    }
    if (one) {
        *full = one;
        return SB_BIND_ONE;
    }
    bool unknown = false;
    char buf[SB_PATH_BUF];
    for (int i = 0; i < p->nimps; i++) {
        const sb_pimp_t *m = &p->imps[i];
        p->steps++;
        if (m->name) {
            continue;
        }
        bool is_object = false;
        if (!m->path || (m->flags & CBM_SCOPE_IMPORT_GIVEN) ||
            sb_open_object(p->cl, m->path, &is_object) ||
            (!is_object && !cbm_closure_package_known(p->cl, m->path))) {
            unknown = true; /* not read whole */
            continue;
        }
        if (!sb_join(buf, sizeof(buf), m->path, name)) {
            return SB_BIND_UNKNOWN;
        }
        sb_cands_t c = {0};
        sb_take_full(p->cl, buf, SB_ANY_FILE, p->file, 1, &c);
        if (c.n == 0 && !cbm_closure_package_known(p->cl, buf)) {
            continue;
        }
        if (c.conditional) {
            return SB_BIND_UNKNOWN; /* a candidate the pass cannot place */
        }
        if (m->flags & CBM_SCOPE_IMPORT_HIDES) {
            unknown = true; /* it may hide the name */
            continue;
        }
        if (one && strcmp(one, buf) != 0) {
            return SB_BIND_UNKNOWN; /* would not compile: not told here */
        }
        one = one ? one : cbm_arena_strdup(&p->arena, buf);
        if (!one) {
            return SB_BIND_UNKNOWN;
        }
    }
    if (one) {
        *full = one;
        return SB_BIND_ONE;
    }
    return unknown ? SB_BIND_UNKNOWN : SB_BIND_NONE;
}

/* The full name an import path denotes where it stands (as sb_import_full):
 * NULL when an earlier import may bind its first component. */
static const char *sb_pimp_path(sb_pctx_t *p, const char *path) {
    static const char root[] = "_root_.";
    if (strncmp(path, root, sizeof(root) - SKIP_ONE) == 0) {
        return path + sizeof(root) - SKIP_ONE;
    }
    size_t fl = strcspn(path, ".");
    char first[CBM_SZ_256];
    char buf[SB_PATH_BUF];
    if (fl == 0 || fl >= sizeof(first)) {
        return NULL;
    }
    memcpy(first, path, fl);
    first[fl] = '\0';
    const char *bound = NULL;
    if (sb_imports_bind(p, first, &bound) != SB_BIND_NONE) {
        return NULL;
    }
    for (int k = p->npkgs - SKIP_ONE; k >= 0; k--) {
        if (!sb_join(buf, sizeof(buf), p->pkgs[k], first)) {
            return NULL;
        }
        if (cbm_closure_by_full(p->cl, buf, NULL, 0) > 0 || cbm_closure_package_known(p->cl, buf)) {
            return cbm_arena_sprintf(&p->arena, "%s.%s", p->pkgs[k], path);
        }
    }
    return path;
}

/* Whether `full` (a member of an object when `object`) is a template of the
 * file: its definition's flags + 1, else 0. */
static intptr_t sb_ptemplate(const sb_pctx_t *p, const char *full, bool object) {
    char key[SB_PATH_BUF];
    size_t fl = strlen(full);
    if (fl + PAIR_LEN >= sizeof(key)) {
        return 0;
    }
    memcpy(key, full, fl);
    key[fl] = '\x1f';
    key[fl + SKIP_ONE] = object ? 'o' : 'c';
    key[fl + PAIR_LEN] = '\0';
    return (intptr_t)cbm_ht_get(p->tmpls, key);
}

/* The first component of a written parent among the members of the
 * templates around it, innermost first: 1 with *prefix, 0 at the package,
 * -1 when it cannot be told (a template not of the file, a companion's or a
 * parameter's name, an enclosing template with parents). */
static int sb_parent_around(sb_pctx_t *p, const CBMScopeEvent *e, const char *first,
                            const char *pkg, const char **prefix) {
    char outer[SB_PATH_BUF];
    char buf[SB_PATH_BUF];
    size_t ql = strlen(e->qual);
    if (ql >= sizeof(outer)) {
        return CBM_NOT_FOUND;
    }
    memcpy(outer, e->qual, ql + SKIP_ONE);
    bool object = (e->flags & CBM_SCOPE_STATIC) != 0; /* the template around it is an object */
    for (;;) {
        p->steps++;
        char *dot = strrchr(outer, '.');
        if (dot) {
            *dot = '\0';
        } else {
            outer[0] = '\0';
        }
        if (strcmp(outer, pkg) == 0) {
            return 0;
        }
        intptr_t fl = outer[0] ? sb_ptemplate(p, outer, object) : 0;
        if (fl <= 0 || !sb_join(buf, sizeof(buf), outer, first)) {
            return CBM_NOT_FOUND; /* an anonymous template, a braced region */
        }
        sb_cands_t own = {0};
        sb_take_full(p->cl, buf, SB_ANY_FILE, p->file, object ? 1 : 0, &own);
        if (own.n > 0 && own.conditional) {
            return CBM_NOT_FOUND; /* a candidate the pass cannot place */
        }
        if (own.n > 0) {
            *prefix = cbm_arena_strdup(&p->arena, buf);
            return *prefix ? SKIP_ONE : CBM_NOT_FOUND;
        }
        sb_cands_t any = {0};
        sb_take_full(p->cl, buf, SB_ANY_FILE, p->file, CBM_NOT_FOUND, &any);
        uint8_t flags = (uint8_t)(fl - SKIP_ONE);
        if (any.n > 0 || cbm_closure_member_unread(p->cl, outer, object, first) ||
            (flags & CBM_SCOPE_PARENTS)) {
            return CBM_NOT_FOUND;
        }
        object = (flags & CBM_SCOPE_STATIC) != 0;
    }
}

/* The full name a written parent names (Scala's precedence, as the sites
 * read it), or NULL when it cannot be told. */
static const char *sb_parent_full(sb_pctx_t *p, const CBMScopeEvent *e) {
    static const char root[] = "_root_.";
    const char *w = e->name;
    if (!w || !e->qual) {
        return NULL;
    }
    if (strncmp(w, root, sizeof(root) - SKIP_ONE) == 0) {
        return w + sizeof(root) - SKIP_ONE;
    }
    size_t fl = strcspn(w, ".");
    char first[CBM_SZ_256];
    char buf[SB_PATH_BUF];
    if (fl == 0 || fl >= sizeof(first)) {
        return NULL;
    }
    memcpy(first, w, fl);
    first[fl] = '\0';
    const char *rest = w[fl] ? w + fl + SKIP_ONE : NULL;
    const char *pkg = p->npkgs ? p->pkgs[p->npkgs - SKIP_ONE] : "";
    const char *prefix = NULL;
    /* 1. the members of the templates around it */
    if (sb_parent_around(p, e, first, pkg, &prefix) < 0) {
        return NULL;
    }
    /* 2. the file's own definitions in its package */
    if (!prefix && sb_join(buf, sizeof(buf), pkg, first)) {
        sb_cands_t own = {0};
        sb_take_full(p->cl, buf, p->file, p->file, 1, &own);
        if (own.n > 0 && own.conditional) {
            return NULL; /* a candidate the pass cannot place */
        }
        prefix = own.n > 0 ? cbm_arena_strdup(&p->arena, buf) : NULL;
    }
    /* 3, 4. the imports before it; where the innermost package has the name
     * from another file too, the language version decides */
    if (!prefix) {
        const char *bound = NULL;
        int b = sb_imports_bind(p, first, &bound);
        sb_cands_t mate = {0};
        if (b == SB_BIND_ONE && sb_join(buf, sizeof(buf), pkg, first)) {
            sb_take_full(p->cl, buf, SB_OTHER_FILES, p->file, 1, &mate);
        }
        if (b == SB_BIND_UNKNOWN || (mate.n > 0 && mate.conditional) ||
            (mate.n > 0 && !(mate.n == SKIP_ONE && mate.full && strcmp(mate.full, bound) == 0))) {
            return NULL;
        }
        prefix = b == SB_BIND_ONE ? bound : NULL;
    }
    /* 5. the packages' members, innermost first (a package object with
     * parents may bind it) */
    for (int k = p->npkgs - SKIP_ONE; !prefix && k >= 0; k--) {
        p->steps++;
        if (!sb_join(buf, sizeof(buf), p->pkgs[k], first)) {
            return NULL;
        }
        if (cbm_closure_by_full(p->cl, buf, NULL, 0) > 0 || cbm_closure_package_known(p->cl, buf)) {
            prefix = cbm_arena_strdup(&p->arena, buf);
            break;
        }
        bool is_object = false;
        if (sb_open_object(p->cl, p->pkgs[k], &is_object)) {
            return NULL;
        }
    }
    /* 6. the root's: a package, or a definition of the empty package */
    if (!prefix && ((p->npkgs == 0 && cbm_closure_by_full(p->cl, first, NULL, 0) > 0) ||
                    cbm_closure_package_known(p->cl, first))) {
        prefix = first;
    }
    /* 7. the prelude by its simple name; a path outside the run as written
     * (a prelude type by its full name, or no known type) */
    if (!prefix && !rest) {
        for (int i = 0; p->row && i < p->row->nprelude; i++) {
            const char *pf = p->row->prelude[i].full;
            const char *last = strrchr(pf, '.');
            if (p->row->prelude[i].in_scope && strcmp(last ? last + SKIP_ONE : pf, first) == 0) {
                return pf;
            }
        }
        return NULL;
    }
    prefix = prefix ? prefix : first;
    return rest ? cbm_arena_sprintf(&p->arena, "%s.%s", prefix, rest) : prefix;
}

/* The module path of an INCLUDE event of a file's facts. */
static const char *sb_event_module(const sb_file_t *f, const CBMScopeEvent *e) {
    int n = f->stored ? f->facts.module_count : f->result->imports.count;
    if (e->index < 0 || e->index >= n) {
        return NULL;
    }
    return f->stored ? f->facts.modules[e->index] : f->result->imports.items[e->index].module_path;
}

/* Each PARENT event of a file: the full name it names into the closure (in
 * source order, so the imports and package clauses before it are read). */
static void sb_parents_resolve(cbm_site_scope_t *sc, const sb_file_t *f) {
    const CBMScopeEvent *ev = f->stored ? f->facts.events : f->result->scope.items;
    int n = f->stored ? f->facts.event_count : f->result->scope.count;
    int npar = 0;
    int ninc = 0;
    int npk = 0;
    for (int i = 0; i < n; i++) {
        npar += ev[i].kind == CBM_SCOPE_PARENT;
        ninc += ev[i].kind == CBM_SCOPE_INCLUDE;
        npk += ev[i].kind == CBM_SCOPE_PACKAGE;
    }
    if (npar == 0) {
        return;
    }
    /* a parent is judged from no call site, whatever the thread bound
     * before: a non-public parent candidate is unplaced, and a candidate the
     * pass cannot place gives the parent no answer (the heir's ancestry is
     * unknown, nothing bound past it is proven); no definition flag is
     * skipped (a parent is a type) and nothing is passed over */
    sb_site_set(NULL, 0);
    sb_skip_flags = 0;
    sb_access_skip = false;
    sb_pctx_t p = {.cl = sc->closure, .row = f->row, .file = f->index};
    cbm_arena_init(&p.arena);
    p.tmpls = cbm_ht_create(CBM_SZ_64);
    p.pkgs = npk ? cbm_arena_alloc(&p.arena, (size_t)npk * sizeof(*p.pkgs)) : NULL;
    p.imps = ninc ? cbm_arena_alloc(&p.arena, (size_t)ninc * sizeof(*p.imps)) : NULL;
    bool ok = p.tmpls && (!npk || p.pkgs) && (!ninc || p.imps);
    for (int i = 0; ok && i < n; i++) { /* the file's templates */
        const CBMScopeEvent *e = &ev[i];
        if ((e->kind == CBM_SCOPE_DEF || e->kind == CBM_SCOPE_ASSIGN) &&
            (e->flags & CBM_SCOPE_TEMPLATE) && e->qual) {
            const char *k = cbm_arena_sprintf(&p.arena, "%s\x1f%c", e->qual,
                                              (e->flags & CBM_SCOPE_OBJECT) ? 'o' : 'c');
            ok = k != NULL;
            if (ok) {
                cbm_ht_set(p.tmpls, k, (void *)(intptr_t)(e->flags + SKIP_ONE));
            }
        }
    }
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &ev[i];
        if (ok && e->kind == CBM_SCOPE_PACKAGE && e->name) {
            p.pkgs[p.npkgs++] = e->name;
        } else if (ok && e->kind == CBM_SCOPE_INCLUDE) {
            const char *module = sb_event_module(f, e);
            if (module) {
                sb_pimp_t m = {
                    .path = sb_pimp_path(&p, module), .name = e->name, .flags = e->flags};
                p.imps[p.nimps++] = m;
            }
        } else if (e->kind == CBM_SCOPE_PARENT && e->qual) {
            /* out of memory: the parent is not known */
            const char *full = ok ? sb_parent_full(&p, e) : NULL;
            (void)cbm_closure_add_parent(sc->closure, f->index, e->qual,
                                         (e->flags & CBM_SCOPE_OBJECT) != 0, full);
            if (sc->dump) {
                fprintf(sc->dump, "P\t%s\t%s\t%s\t%s\n", f->rel, e->qual, e->name ? e->name : "",
                        full ? full : "");
            }
        }
    }
    atomic_fetch_add(&g_ancestry_steps, p.steps + (uint64_t)n);
    if (p.tmpls) {
        cbm_ht_free(p.tmpls);
    }
    cbm_arena_destroy(&p.arena);
}

/* Whether an ancestor of the template `full` may have a member `name`
 * (cbm_closure_inherits, counted in the file's steps). */
static cbm_closure_inherits_t sb_inherits(cbm_site_file_t *sf, struct sb_lex *lx, const char *full,
                                          bool object, const char *name) {
    cbm_closure_memo_t *memo = sb_memo(sf);
    uint64_t before = cbm_closure_memo_work(memo);
    cbm_closure_inherits_t r =
        cbm_closure_inherits(sf->ctx->site_scope->closure, memo, full, object, name);
    lx->steps += cbm_closure_memo_work(memo) - before;
    return r;
}

/* Whether some level could supply `name` to a site of the file: the file
 * defines it, a named import's local name or a wildcard's member is it, or a
 * package of the file (the root without one) has a definition of it. When
 * none does, every level finds nothing and the answer is no answer. */
static bool sb_could_bind(const cbm_closure_t *cl, struct sb_lex *lx, const CBMImportArray *imps,
                          const char *name) {
    lx->steps++; /* one check */
    sb_wwalk_t tmp;
    if (cbm_ht_get(lx->own_names, name) ||
        sb_wwalk_at(cl, lx, name, sb_wwalk(cl, lx, name, &tmp), 0) >= 0) {
        return true;
    }
    int lo = 0;
    int hi = lx->nnamed;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (strcmp(imps->items[lx->named[mid]].local_name, name) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    if (lo < lx->nnamed && strcmp(imps->items[lx->named[lo]].local_name, name) == 0) {
        return true;
    }
    char full[CBM_SZ_1K];
    for (int p = 0; p < lx->npkgs; p++) {
        if (sb_join(full, sizeof(full), lx->pkgs[p], name) &&
            cbm_closure_by_full(cl, full, NULL, 0) > 0) {
            return true;
        }
    }
    return lx->npkgs == 0 && cbm_closure_by_full(cl, name, NULL, 0) > 0;
}

/* One enclosing template's level for `name`, the same at every site of the
 * file (the skipped flags are part of the key: a `new` expression differs). */
typedef struct {
    sb_cands_t c; /* the template's own members of the name */
    bool parents; /* a binding the facts do not read may supply it here */
} sb_level_t;

static const sb_level_t *sb_level(cbm_site_file_t *sf, struct sb_lex *lx, int k, const char *name,
                                  bool anyref) {
    char key[CBM_SZ_1K]; /* "<k>\x1f<skipped flags>\x1f<name>" */
    size_t kl = sb_digits(key, k);
    key[kl++] = '\x1f';
    kl += sb_digits(key + kl, (long long)sb_skip_flags);
    size_t nl = strlen(name);
    bool keyed = kl + SKIP_ONE + nl < sizeof(key);
    if (keyed) {
        key[kl] = '\x1f';
        memcpy(key + kl + SKIP_ONE, name, nl + SKIP_ONE);
    }
    const sb_level_t *hit = keyed ? cbm_ht_get(lx->levels, key) : NULL;
    if (hit) {
        return hit;
    }
    const cbm_closure_t *cl = sf->ctx->site_scope->closure;
    const sb_body_t *b = &lx->bodies[k];
    sb_level_t *v = cbm_arena_alloc(&lx->arena, sizeof(*v));
    const char *k2 = keyed ? cbm_arena_strdup(&lx->arena, key) : NULL;
    if (!v || !k2) {
        return NULL;
    }
    memset(v, 0, sizeof(*v));
    char full[CBM_SZ_1K];
    if (b->full && sb_join(full, sizeof(full), b->full, name)) {
        sb_take_full(cl, full, sf->file, sf->file, (b->flags & CBM_SCOPE_OBJECT) ? 1 : 0, &v->c);
    }
    /* an ancestor may have the name, unless every ancestor is known and none
     * has it (any of Any's and AnyRef's names: always); so may a member of its
     * own no definition carries (a synthetic one) */
    bool object = (b->flags & CBM_SCOPE_OBJECT) != 0;
    bool own_unread = b->full && cbm_closure_member_unread(cl, b->full, object, name);
    v->parents = anyref || own_unread ||
                 ((b->flags & CBM_SCOPE_PARENTS) &&
                  sb_inherits(sf, lx, b->full, object, name) != CBM_CLOSURE_INHERITS_NONE);
    cbm_ht_set(lx->levels, k2, v);
    return v;
}

/* What the bare name `name` denotes at byte `pos` of the file (Scala). */
static sb_scala_t sb_scala_name_at(cbm_site_file_t *sf, struct sb_lex *lx, const char *name,
                                   uint32_t pos);

/* What the bare name `name` denotes at byte `pos`: an inaccessible candidate
 * is passed over at every level but the explicit imports. */
static sb_scala_t sb_scala_name(cbm_site_file_t *sf, struct sb_lex *lx, const char *name,
                                uint32_t pos) {
    bool skip = sb_access_skip;
    sb_access_skip = true;
    sb_scala_t r = sb_scala_name_at(sf, lx, name, pos);
    sb_access_skip = skip;
    return r;
}

static sb_scala_t sb_scala_name_at(cbm_site_file_t *sf, struct sb_lex *lx, const char *name,
                                   uint32_t pos) {
    sb_scala_t none = {.verdict = CBM_CLOSURE_NO_ANSWER};
    const cbm_closure_t *cl = sf->ctx->site_scope->closure;
    /* the cheapest decisive check first: no level can supply the name */
    if (!name || !name[0] || !sb_could_bind(cl, lx, &sf->result->imports, name) ||
        sb_shadowed(lx, name, pos)) {
        return none;
    }
    char full[CBM_SZ_1K];
    uint32_t unknown = 0; /* bindings the facts do not read further in (SB_WHY_*) */
    bool anyref = sb_anyref_name(name);
    /* 1. the enclosing templates' own members, innermost first (the innermost
     * body holding the site, then each body around it) */
    int k0 = sb_extent_at(lx->bodies, sizeof(*lx->bodies), lx->body_parent, 0, lx->nbodies, pos,
                          &lx->steps);
    for (int k = k0; k >= 0; k = lx->body_parent[k]) {
        lx->steps++;
        const sb_level_t *lv = sb_level(sf, lx, k, name, anyref);
        if (!lv) {
            return none; /* out of memory */
        }
        if (lv->c.n > 0) {
            /* an own member where an inherited overload may bind the call */
            return sb_decide(&lv->c, unknown | (lv->parents ? SB_WHY_PARENTS : 0), lx->opaque);
        }
        if (lv->parents) {
            unknown |= SB_WHY_PARENTS; /* an inherited member may bind it here */
        }
    }
    if (anyref) {
        return none; /* inherited by every template, before any import */
    }
    /* 2. the file's own definitions in its package */
    const char *pkg = lx->npkgs ? lx->pkgs[lx->npkgs - SKIP_ONE] : "";
    {
        sb_cands_t c = {0};
        if (sb_join(full, sizeof(full), pkg, name)) {
            sb_take_full(cl, full, sf->file, sf->file, 1, &c);
        }
        if (c.n > 0) {
            return sb_decide(&c, unknown, lx->opaque);
        }
    }
    /* 3. explicit imports, 4. wildcard imports (where the innermost package
     * has the name from another file, the language version decides; an outer
     * package of a clause chain binds after the imports in both: Chain3) */
    sb_scala_t version = {.verdict = CBM_CLOSURE_NO_ANSWER, .why = SB_WHY_VERSION};
    sb_cands_t mate = {0};
    if (sb_join(full, sizeof(full), pkg, name)) {
        sb_take_full(cl, full, SB_OTHER_FILES, sf->file, 1, &mate);
    }
    const CBMImportArray *imps = &sf->result->imports;
    sb_cands_t named = {0};
    bool external_named = false;
    int lo = 0;
    int hi = lx->nnamed;
    lx->steps++;      /* one search */
    while (lo < hi) { /* the first named import binding `name` */
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (strcmp(imps->items[lx->named[mid]].local_name, name) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    for (int x = lo; x < lx->nnamed && strcmp(imps->items[lx->named[x]].local_name, name) == 0;
         x++) {
        const CBMImport *imp = &imps->items[lx->named[x]];
        lx->steps++;
        if (imp->start_byte >= pos) {
            continue;
        }
        const char *path = lx->imp_path ? lx->imp_path[lx->named[x]] : NULL;
        if (!path) {
            external_named = true; /* which one it names is not told: no answer */
            continue;
        }
        int before = named.n;
        sb_access_skip = false; /* an explicit import of it does not compile */
        sb_take_full(cl, path, SB_ANY_FILE, sf->file, 1, &named);
        sb_access_skip = true;
        if (named.n == before) {
            external_named = true; /* binds the name to something outside the run */
        }
    }
    if (named.n > 0 || external_named) {
        if (external_named) {
            return none;
        }
        if (sb_versions_differ(&named, &mate)) {
            return version;
        }
        return sb_decide(&named, unknown, lx->opaque);
    }
    sb_cands_t wild = {0};
    /* a wildcard import before the site that may bind any name unread (a
     * given import, one outside the run, an object with parents) */
    bool wild_unknown = lx->wild_unknown_from < pos;
    /* only the wildcard imports whose target defines the name */
    sb_wwalk_t tmp;
    sb_wwalk_t *ws = sb_wwalk(cl, lx, name, &tmp);
    for (int k = 0, x; (x = sb_wwalk_at(cl, lx, name, ws, k)) >= 0; k++) {
        const CBMImport *imp = &imps->items[lx->wild[x]];
        lx->steps++;
        if (imp->start_byte >= pos) {
            continue;
        }
        bool hidden = false;
        for (int h = 0; h < imp->hidden_count && imp->hidden; h++) {
            hidden = hidden || (imp->hidden[h] && strcmp(imp->hidden[h], name) == 0);
        }
        if (hidden) {
            continue;
        }
        const char *path = lx->imp_path[lx->wild[x]];
        if (sb_join(full, sizeof(full), path, name)) {
            sb_take_full(cl, full, SB_ANY_FILE, sf->file, 1, &wild);
        }
        if (wild.n >= PAIR_LEN) {
            break; /* two nodes: no answer, whatever the later imports hold */
        }
    }
    if (wild.n > 0) {
        /* another wildcard binding it too would not compile */
        if (sb_versions_differ(&wild, &mate)) {
            return version;
        }
        return sb_decide(&wild, unknown, lx->opaque);
    }
    unknown |= wild_unknown ? SB_WHY_WILDCARD : 0;
    /* 5. the package's members from other files, innermost package first */
    for (int p = lx->npkgs - SKIP_ONE; p >= 0; p--) {
        sb_cands_t c = {0};
        if (sb_join(full, sizeof(full), lx->pkgs[p], name)) {
            sb_take_full(cl, full, p == lx->npkgs - SKIP_ONE ? SB_OTHER_FILES : SB_ANY_FILE,
                         sf->file, 1, &c);
        }
        if (c.n > 0) {
            return sb_decide(&c, unknown, lx->opaque);
        }
        unknown |= lx->pkg_open[p] ? SB_WHY_PACKAGE : 0; /* a package object with parents */
    }
    /* the root package's members from other files */
    if (lx->npkgs == 0) {
        sb_cands_t c = {0};
        sb_take_full(cl, name, SB_OTHER_FILES, sf->file, 1, &c);
        if (c.n > 0) {
            return sb_decide(&c, unknown, lx->opaque);
        }
    }
    /* nothing in the run: the prelude's or outside the run; never proven */
    return none;
}

/* What a Scala call can invoke: a method or a function, or a template (the
 * class a `new` constructs, the object whose apply `X(..)` calls). A value's
 * node is none of these: `f(1)` on a `val f` calls the value's apply, which
 * has no node, and a template's value has a file-level name that two
 * templates of one file share. */
static bool sb_scala_callable(const cbm_gbuf_node_t *n) {
    return n && n->label &&
           (strcmp(n->label, "Method") == 0 || strcmp(n->label, "Function") == 0 ||
            strcmp(n->label, "Class") == 0);
}

/* A call `f(..)` or `Q.m(..)` of a Scala file. */
static cbm_site_answer_t sb_scala_call(cbm_site_file_t *sf, const CBMCall *call,
                                       const cbm_gbuf_node_t *source) {
    const char *callee = call->callee_name;
    if (!callee || !callee[0] || call->site_end_byte <= call->site_start_byte) {
        return sb_no_answer();
    }
    struct sb_lex *lx = sb_lex(sf);
    if (!lx) {
        return sb_no_answer();
    }
    const char *dot = strchr(callee, '.');
    if (dot && strchr(dot + SKIP_ONE, '.')) {
        return sb_no_answer(); /* a longer path */
    }
    char head[CBM_SZ_256];
    size_t hl = dot ? (size_t)(dot - callee) : strlen(callee);
    if (hl == 0 || hl >= sizeof(head)) {
        return sb_no_answer();
    }
    memcpy(head, callee, hl);
    head[hl] = '\0';
    for (size_t i = 0; i < hl; i++) { /* a name, not an operator or a keyword form */
        unsigned char ch = (unsigned char)head[i];
        if (!(ch == '_' || ch == '$' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (i > 0 && ch >= '0' && ch <= '9'))) {
            return sb_no_answer();
        }
    }
    if (strcmp(head, "this") == 0 || strcmp(head, "super") == 0) {
        return sb_no_answer();
    }
    /* inside a `new` expression the call constructs: the class is its target,
     * never an object (a class and its companion object are two nodes,
     * Owner and Owner#object); elsewhere a type is no
     * target of a call. A qualifier (`new Q.C(..)`) may be an object. */
    bool in_new = lx->nnews > 0 && sb_extent_at(lx->news, sizeof(*lx->news), lx->new_parent, 0,
                                                lx->nnews, call->site_start_byte, &lx->steps) >= 0;
    const uint8_t constructed = (uint8_t)CBM_SCOPE_OBJECT;
    sb_skip_flags = !in_new ? (uint8_t)CBM_SCOPE_TYPE : dot ? 0 : constructed;
    sb_site_set(lx, call->site_start_byte);
    sb_scala_t r = sb_scala_name(sf, lx, head, call->site_start_byte);
    if (r.verdict != CBM_CLOSURE_NO_ANSWER && !dot && !in_new && r.full &&
        sb_class_twin(sf->ctx->site_scope->closure, r.full)) {
        /* `X(..)` where X is a class and its companion object: scalac
         * (2.11.12 and 3.3.4) calls the object's apply, main names the class;
         * the layer answers only where main agrees or draws nothing, so it
         * answers neither */
        sb_skip_flags = 0;
        return sb_no_answer();
    }
    if (r.verdict != CBM_CLOSURE_NO_ANSWER && dot) {
        /* m among Q's own static members (an object's, a companion's); an
         * object with parents may inherit another m */
        const cbm_closure_t *cl = sf->ctx->site_scope->closure;
        char full[CBM_SZ_1K];
        sb_cands_t c = {0};
        if (!r.full || !sb_join(full, sizeof(full), r.full, dot + SKIP_ONE)) {
            sb_skip_flags = 0;
            return sb_no_answer();
        }
        if (!in_new && sb_class_twin(cl, full)) {
            /* `Owner.X(..)` where X is a class and its companion object: as
             * `X(..)` above, the object's apply runs and main names the class;
             * no answer of the layer, main's edge stays */
            sb_skip_flags = 0;
            return sb_no_answer();
        }
        sb_skip_flags = in_new ? constructed : sb_skip_flags;
        bool is_object = false;
        bool open = sb_open_object(cl, r.full, &is_object);
        if (open &&
            sb_inherits(sf, lx, r.full, true, dot + SKIP_ONE) == CBM_CLOSURE_INHERITS_NONE) {
            open = false; /* every ancestor known, none has m */
        }
        /* a synthetic m (a case class companion's apply) beside its own */
        open = open || cbm_closure_member_unread(cl, r.full, true, dot + SKIP_ONE);
        sb_take_full(cl, full, SB_ANY_FILE, sf->file, 1, &c);
        r = sb_decide(&c,
                      r.why | (r.verdict != CBM_CLOSURE_PROVEN ? SB_WHY_QUALIFIER : 0) |
                          (open ? SB_WHY_PARENTS : 0),
                      false);
    }
    sb_skip_flags = 0;
    const cbm_gbuf_node_t *target =
        r.verdict != CBM_CLOSURE_NO_ANSWER ? cbm_gbuf_find_by_qn(sf->graph, r.qn) : NULL;
    /* the one gate ahead of the only answer, proven or possible: only into
     * what a call invokes */
    bool refused = r.verdict != CBM_CLOSURE_NO_ANSWER && !sb_scala_callable(target);
    const cbm_site_scope_t *sc = sf->ctx->site_scope;
    if (sc->dump) { /* after the gate: a refused answer is printed as refused */
        fprintf(sc->dump, "C\t%s\t%u\t%u\t%s\t%s\t%s\t%s\t%u\n", sf->rel, call->site_start_byte,
                call->site_end_byte, callee, refused ? "refused" : sb_verdict_name(r.verdict),
                r.qn ? r.qn : "", r.full ? r.full : "", r.why);
    }
    if (r.verdict == CBM_CLOSURE_NO_ANSWER || refused) {
        return sb_no_answer();
    }
    return sb_answer(sf, r.verdict == CBM_CLOSURE_PROVEN ? CBM_SITE_PROVEN : CBM_SITE_POSSIBLE,
                     source, target, (int)(call - sf->result->calls.items), true);
}

static const cbm_gbuf_node_t *sb_module_target(const cbm_site_file_t *sf, const char *module,
                                               const char *member, bool factory) {
    if (!sf->ctx)
        return NULL;
    const cbm_gbuf_node_t *decl = cbm_pipeline_declared_module(
        sf->graph, sf->ctx->project_name, cbm_pipeline_get_nsmap(), sf->lang, module);
    if (!decl)
        return NULL;
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    if (sf->lang == CBM_LANG_LUA) {
        const char *key = factory ? "\"lua_factory_table\":\"" : "\"lua_return_table\":\"";
        const char *table = decl->properties_json ? strstr(decl->properties_json, key) : NULL;
        table = table ? table + strlen(key) : NULL;
        const char *end = table ? strchr(table, '"') : NULL;
        if (!end || end <= table || end - table >= SB_PATH_BUF) {
            cbm_arena_destroy(&arena);
            return NULL;
        }
        member = cbm_arena_sprintf(&arena, "%.*s.%s", (int)(end - table), table, member);
    }
    const char *qn =
        member ? cbm_fqn_compute(&arena, sf->ctx->project_name, decl->file_path, member) : NULL;
    const cbm_gbuf_node_t *target = qn ? cbm_gbuf_find_named_by_qn(sf->graph, qn) : NULL;
    cbm_arena_destroy(&arena);
    if (!target || !target->file_path || strcmp(target->file_path, decl->file_path) ||
        strcmp(target->label, "Function") || !target->properties_json ||
        !strstr(target->properties_json, "\"is_exported\":true"))
        return NULL;
    if (sf->lang == CBM_LANG_ELIXIR) {
        char owner[SB_PATH_BUF];
        int n = snprintf(owner, sizeof(owner), "\"parent_class\":\"%s\"", module);
        if (n <= 0 || (size_t)n >= sizeof(owner) || !strstr(target->properties_json, owner))
            return NULL;
    }
    return target;
}

static const cbm_gbuf_node_t *sb_module_bare(const cbm_site_file_t *sf, const char *member,
                                             uint32_t pos) {
    if (!sf->graph || !sf->result || !sf->result->module_qn)
        return NULL;
    char qn[SB_PATH_BUF];
    int n = snprintf(qn, sizeof(qn), "%s.%s", sf->result->module_qn, member);
    if (n <= 0 || (size_t)n >= sizeof(qn))
        return NULL;
    const cbm_gbuf_node_t *local = cbm_gbuf_find_named_by_qn(sf->graph, qn);
    const CBMImport *imp = sf->module_names ? cbm_ht_get(sf->module_names, member) : NULL;
    if (local)
        return !imp && local->file_path && sf->rel && !strcmp(local->file_path, sf->rel) &&
                       !strcmp(local->label, "Function")
                   ? local
                   : NULL;
    if (sf->lang == CBM_LANG_ERLANG || sf->lang == CBM_LANG_HASKELL)
        return imp ? sb_module_target(sf, imp->module_path, member, false) : NULL;
    const cbm_gbuf_node_t *target = NULL;
    for (int i = 0; i < sf->result->imports.count; i++) {
        const CBMImport *row = &sf->result->imports.items[i];
        if (row->vis != CBM_VIS_OPEN || row->start_byte > pos)
            continue;
        const cbm_gbuf_node_t *hit = sb_module_target(sf, row->module_path, member, false);
        if (hit && target && target != hit)
            return NULL;
        if (hit)
            target = hit;
    }
    return target;
}

/* Literal module calls and member references share one proof. A remote
 * module name never falls through to a project-wide member guess. */
static cbm_site_answer_t sb_module_member(cbm_site_file_t *sf, const char *name, uint32_t pos,
                                          const CBMCall *call) {
    bool erl = sf->lang == CBM_LANG_ERLANG;
    const char *sep = strrchr(name, erl ? ':' : '.');
    cbm_site_answer_t blocked = {.verdict = CBM_SITE_BLOCKED};
    bool lua = sf->lang == CBM_LANG_LUA;
    if (lua && !sep)
        return sb_no_answer();
    const char *member = sep ? sep + 1 : name;
    char signature[SB_PATH_BUF];
    if (erl && call) {
        int n = snprintf(signature, sizeof(signature), "%s(%d)", member, call->arg_count);
        if (call->args_truncated || n <= 0 || (size_t)n >= sizeof(signature))
            return blocked;
        member = signature;
    }
    const cbm_gbuf_node_t *target = NULL;
    if (!sep) {
        target = sb_module_bare(sf, member, pos);
    } else {
        char literal[SB_PATH_BUF];
        size_t len = (size_t)(sep - name);
        if (!len || len >= sizeof(literal) || !sep[1] ||
            (!lua && (erl ? (*name < 'a' || *name > 'z') : (*name < 'A' || *name > 'Z'))))
            return blocked;
        memcpy(literal, name, len);
        literal[len] = '\0';
        const CBMImport *alias =
            !erl && sf->module_names ? cbm_ht_get(sf->module_names, literal) : NULL;
        if (lua && !alias)
            return sb_no_answer();
        if (sf->lang == CBM_LANG_HASKELL &&
            (!alias || !alias->module_path || *member < 'a' || *member > 'z'))
            return blocked;
        if (alias && (pos < alias->start_byte || !alias->module_path))
            return blocked;
        target = sb_module_target(sf, alias ? alias->module_path : literal, member,
                                  lua && alias && alias->kind == CBM_IMPORT_KIND_LUA_FACTORY);
    }
    if (!target)
        return blocked;
    cbm_site_answer_t answer = sb_proven(sf, target);
    answer.res.strategy = "declared_module";
    return answer;
}

/* The preprocessor's dependency list includes probes and inactive branches.
 * Follow only direct, unconditional, source-relative quoted IMPORTS. A file
 * enters the work list once. Its first visible offset is the offset of the
 * first direct include reaching it, since those are processed in order. */
typedef struct sb_header {
    const cbm_gbuf_node_t *file;
    const char *prefix;
    uint32_t pos;
    uint32_t end;
    struct sb_header *next;
    struct sb_header *other_scope;
} sb_header_t;

struct sb_headers {
    CBMArena arena;
    CBMHashTable *seen;
    sb_header_t *first, *last;
    bool complete;
};

static bool sb_header_add(struct sb_headers *h, const char *project, const cbm_gbuf_node_t *file,
                          uint32_t pos) {
    if (!file || !file->file_path || cbm_ht_has(h->seen, file->file_path))
        return true;
    sb_header_t *entry = cbm_arena_calloc(&h->arena, sizeof(*entry));
    if (!entry || !(entry->prefix = cbm_fqn_module(&h->arena, project, file->file_path)))
        return false;
    entry->file = file;
    entry->pos = pos;
    cbm_ht_set(h->seen, file->file_path, entry);
    if (!cbm_ht_has(h->seen, file->file_path))
        return false;
    if (h->last)
        h->last->next = entry;
    else
        h->first = entry;
    h->last = entry;
    return true;
}

static bool sb_header_scope(cbm_site_file_t *sf) {
    if (sf->headers)
        return sf->headers->complete;
    struct sb_headers *h = cbm_calloc(CBM_MEM_CLASS_RESOLVE, sizeof(*h));
    if (!h)
        return false;
    sf->headers = h;
    cbm_arena_init_lazy(&h->arena, CBM_SZ_4K);
    h->seen = cbm_ht_create(16);
    if (!h->seen)
        return false;
    const char *project = sf->ctx->project_name;
    cbm_ht_set(h->seen, sf->rel, h);
    for (int i = 0; i < sf->result->imports.count; i++) {
        const CBMImport *imp = &sf->result->imports.items[i];
        const cbm_gbuf_node_t *file = cbm_pipeline_quoted_header(sf->ctx, sf->rel, imp);
        if (imp->kind == CBM_IMPORT_KIND_SOURCE &&
            (imp->vis != CBM_VIS_OPEN || !file ||
             cbm_suppress_cross_language_ref(sf->lang, file->file_path)))
            return false;
        sb_header_t *prior = h->last;
        if (!sb_header_add(h, project, file, imp->start_byte))
            return false;
        if (imp->kind == CBM_IMPORT_KIND_SOURCE) {
            /* One provider can be sourced independently in several functions.
             * Keep the file unique for ambiguity checks, with all its scopes. */
            sb_header_t *entry = cbm_ht_get(h->seen, file->file_path);
            if (!entry || !strcmp(file->file_path, sf->rel))
                return false;
            if (prior == h->last) {
                sb_header_t *scope = cbm_arena_calloc(&h->arena, sizeof(*scope));
                if (!scope)
                    return false;
                scope->other_scope = entry->other_scope;
                entry->other_scope = scope;
                entry = scope;
                entry->pos = imp->start_byte;
            }
            entry->end = imp->scope_end_byte;
            continue;
        }
        for (sb_header_t *p = prior ? prior->next : h->first; p; p = p->next) {
            const cbm_gbuf_edge_t **edges = NULL;
            int n = 0;
            if (cbm_gbuf_find_edges_by_source_type(sf->graph, p->file->id, "IMPORTS", &edges, &n))
                return false;
            for (int j = 0; j < n; j++) {
                if (!edges[j]->properties_json ||
                    !strstr(edges[j]->properties_json, "\"quoted_local\":true"))
                    continue;
                if (!sb_header_add(h, project, cbm_gbuf_find_by_id(sf->graph, edges[j]->target_id),
                                   p->pos))
                    return false;
            }
        }
    }
    h->complete = true;
    return true;
}

/* A namespace-qualified type cannot be bound by its leaf. */
static cbm_site_answer_t sb_cpp_type(cbm_site_file_t *sf, const CBMUsage *usage) {
    cbm_site_answer_t blocked = {.verdict = CBM_SITE_BLOCKED};
    char type[SB_PATH_BUF];
    const char *name = usage->ref_name;
    if (!sf->ctx || !sf->graph || !sf->rel || !*name || strlen(name) >= sizeof(type) ||
        usage->source_origin != CBM_SOURCE_ORIGIN_RAW)
        return blocked;
    if (name[0] == ':' && name[1] == ':')
        name += 2;
    size_t n = 0;
    for (; *name; name++) {
        if (*name == ':' && name[1] == ':') {
            type[n++] = '.';
            name++;
        } else if ((*name >= 'a' && *name <= 'z') || (*name >= 'A' && *name <= 'Z') ||
                   (*name >= '0' && *name <= '9') || *name == '_') {
            type[n++] = *name;
        } else {
            return blocked;
        }
    }
    type[n] = '\0';
    if (!sf->result->module_qn || !sb_header_scope(sf))
        return blocked;
    const cbm_gbuf_node_t *target = NULL;
    const char *prefix = sf->result->module_qn;
    const char *path = sf->rel;
    sb_header_t *entry = sf->headers->first;
    for (;;) {
        char qn[SB_PATH_BUF];
        int size = snprintf(qn, sizeof(qn), "%s.%s", prefix, type);
        if (size <= 0 || (size_t)size >= sizeof(qn))
            return blocked;
        const cbm_gbuf_node_t *hit = cbm_gbuf_find_named_by_qn(sf->graph, qn);
        if (hit && hit->file_path && !strcmp(hit->file_path, path) &&
            cbm_label_is_type_like(hit->label)) {
            if (target && target != hit)
                return blocked;
            target = hit;
        }
        if (!entry || entry->pos >= usage->site_start_byte)
            break;
        path = entry->file->file_path;
        prefix = entry->prefix;
        entry = entry->next;
    }
    return target ? sb_proven(sf, target) : blocked;
}

static bool sb_script(CBMLanguage lang) {
    return lang == CBM_LANG_BASH || lang == CBM_LANG_ZSH || lang == CBM_LANG_R;
}

/* source opens the script's top-level names. Resolve the whole name (R names
 * can contain dots) and require the exact file as well as its module prefix.
 * File order alone cannot disambiguate two providers of the same name. */
static cbm_site_answer_t sb_included_function(cbm_site_file_t *sf, const char *name, uint32_t pos) {
    cbm_site_answer_t blocked = {.verdict = CBM_SITE_BLOCKED};
    if (!sf->ctx || !sf->graph || !sf->result->module_qn || !name || !*name)
        return sb_no_answer();
    char qn[SB_PATH_BUF];
    int n = snprintf(qn, sizeof(qn), "%s.%s", sf->result->module_qn, name);
    if (n <= 0 || (size_t)n >= sizeof(qn))
        return blocked;
    const cbm_gbuf_node_t *local = cbm_gbuf_find_named_by_qn(sf->graph, qn);
    if (local && local->file_path && !strcmp(local->file_path, sf->rel))
        return sb_no_answer();
    const cbm_gbuf_node_t **candidates = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(sf->graph, name, &candidates, &count) || !count)
        return sf->lang == CBM_LANG_C ? sb_no_answer() : blocked;
    if (!sb_header_scope(sf))
        return blocked;
    const cbm_gbuf_node_t *target = NULL;
    /* Probe the smaller of the exact name bucket and the include list.
     * The seen map also contains the importing file as a cycle sentinel. */
    bool by_name = (size_t)count < cbm_ht_count(sf->headers->seen);
    sb_header_t *next = sf->headers->first;
    for (int i = 0; by_name ? i < count : next != NULL; i++) {
        const cbm_gbuf_node_t *hit = by_name ? candidates[i] : NULL;
        const sb_header_t *entry = next;
        if (by_name) {
            if (!hit->file_path || !strcmp(hit->file_path, sf->rel))
                continue;
            entry = cbm_ht_get(sf->headers->seen, hit->file_path);
        } else {
            next = next->next;
        }
        const sb_header_t *scope = entry;
        while (scope && (scope->pos >= pos || (scope->end && pos >= scope->end)))
            scope = scope->other_scope;
        if (!scope)
            continue;
        n = snprintf(qn, sizeof(qn), "%s.%s", entry->prefix, name);
        if (n <= 0 || (size_t)n >= sizeof(qn))
            return blocked;
        if (!by_name)
            hit = cbm_gbuf_find_named_by_qn(sf->graph, qn);
        if (!hit || !hit->file_path || strcmp(hit->file_path, entry->file->file_path) ||
            strcmp(hit->qualified_name, qn))
            continue;
        if (target || strcmp(hit->label, "Function"))
            return blocked;
        target = hit;
    }
    if (!target && sf->lang == CBM_LANG_C)
        return sb_no_answer();
    return target ? sb_proven(sf, target) : blocked;
}

static bool sb_has_module_binding(const cbm_site_file_t *sf, const char *name) {
    if (sf->lang == CBM_LANG_LUA) {
        const char *sep = name ? strrchr(name, '.') : NULL;
        char key[SB_PATH_BUF];
        if (!sep || !sf->module_names || (size_t)(sep - name) >= sizeof(key))
            return false;
        memcpy(key, name, (size_t)(sep - name));
        key[sep - name] = '\0';
        return cbm_ht_has(sf->module_names, key);
    }
    return name && (sf->lang == CBM_LANG_ERLANG || sf->lang == CBM_LANG_ELIXIR ||
                    (sf->lang == CBM_LANG_HASKELL &&
                     (strchr(name, '.') || ((*name >= 'a' && *name <= 'z') && sf->module_names &&
                                            cbm_ht_has(sf->module_names, name)))));
}

static cbm_site_answer_t sb_receiver(cbm_site_file_t *sf, const char *scope, const char *name,
                                     uint32_t pos, bool call) {
    if (!call && sb_has_module_binding(sf, name))
        return sb_module_member(sf, name, pos, NULL);
    const cbm_gbuf_node_t *target = NULL;
    if (!cbm_registry_receiver_target(sf->graph, sf->lang, scope, name, pos, call, &target))
        return sb_no_answer();
    if (!target)
        return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
    cbm_site_answer_t answer = sb_proven(sf, target);
    answer.res.strategy = "receiver_scope";
    return answer;
}

/* Only a single, unrestricted local import can supply the owner here.
 * Reject missing or ambiguous declarations before the bare-name chain. */
static cbm_site_answer_t sb_dart_parameter_call(cbm_site_file_t *sf, const CBMCall *call) {
    cbm_site_answer_t blocked = {.verdict = CBM_SITE_BLOCKED};
    const char *type = cbm_registry_receiver_type(call->enclosing_func_qn, call->callee_name,
                                                  call->site_start_byte, false);
    if (!type || *type == '_' || sb_dart_parse_error(sf->result) ||
        sf->result->imports.count != 1 || !sf->ctx || !sf->graph || !sf->result->module_qn)
        return blocked;
    const char *member = strchr(call->callee_name, '.') + 1;
    if (*member == '_')
        return blocked;
    CBMImport imp = sf->result->imports.items[0];
    if (imp.vis != CBM_VIS_OPEN)
        return blocked;
    char qn[SB_PATH_BUF];
    int n = snprintf(qn, sizeof(qn), "%s.%s", sf->result->module_qn, type);
    if (n <= 0 || (size_t)n >= sizeof(qn) || cbm_gbuf_find_named_by_qn(sf->graph, qn))
        return blocked;
    imp.kind = CBM_IMPORT_KIND_SOURCE;
    const char *path = cbm_pipeline_quoted_path(sf->ctx, sf->rel, &imp);
    if (!path || cbm_language_for_filename(path) != CBM_LANG_DART)
        return blocked;
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    const char *owner_qn = cbm_fqn_compute(&arena, sf->ctx->project_name, path, type);
    const cbm_gbuf_node_t *owner = owner_qn ? cbm_gbuf_find_named_by_qn(sf->graph, owner_qn) : NULL;
    cbm_arena_destroy(&arena);
    if (!owner || !owner->file_path || strcmp(owner->file_path, path) ||
        !sb_dart_class_like(owner->label))
        return blocked;
    n = snprintf(qn, sizeof(qn), "%s.%s", owner->qualified_name, member);
    if (n <= 0 || (size_t)n >= sizeof(qn))
        return blocked;
    const cbm_gbuf_node_t *target = cbm_gbuf_find_named_by_qn(sf->graph, qn);
    if (!target || !target->file_path || strcmp(target->file_path, path) ||
        strcmp(target->label, "Method"))
        return blocked;
    return sb_proven(sf, target);
}

static bool sb_ocaml_visible(const cbm_site_file_t *sf, const char *path, const char *member) {
    char key[SB_PATH_BUF];
    int n = snprintf(key, sizeof(key), "mli/%si/", path);
    if (n <= 0 || (size_t)n >= sizeof(key) || !sf->ctx->indexed_files)
        return false;
    key[n - 1] = '\0';
    if (!cbm_ht_has(sf->ctx->indexed_files, key + 4))
        return true;
    key[n - 1] = '/';
    CBMHashTable *map = cbm_pipeline_get_nsmap();
    if (!map || strlen(member) >= sizeof(key) - (size_t)n)
        return false;
    memcpy(key + n, member, strlen(member) + 1);
    const char *entry = cbm_ht_get(map, key);
    return entry && *entry;
}

/* OCaml names a compilation unit directly. D and GDScript reach the
 * import through a declared receiver. Require the exact provider path
 * as well as the fully qualified name, even for unique method names. */
static cbm_site_answer_t sb_explicit_provider(cbm_site_file_t *sf, const char *name,
                                              const char *caller, uint32_t pos, bool shadow) {
    cbm_site_answer_t blocked = {.verdict = CBM_SITE_BLOCKED};
    const char *dot = name ? strchr(name, '.') : NULL;
    if (!name || !*name || !sf->ctx || !sf->graph)
        return sb_no_answer();
    char key[SB_PATH_BUF];
    const char *binding = NULL;
    const CBMImport *imp;
    CBMImport unit = {.vis = CBM_VIS_NAMED};
    const char *value = dot ? dot + 1 : name;
    if (!dot) {
        if (sf->lang != CBM_LANG_OCAML || shadow)
            return sb_no_answer();
        /* OCaml opens are recorded in source order. The latest one
         * can prove a name it exports, never a guess at an earlier one. */
        int lo = 0, hi = sf->result->imports.count;
        while (lo < hi) {
            int mid = lo + (hi - lo) / PAIR_LEN;
            if (sf->result->imports.items[mid].start_byte < pos)
                lo = mid + 1;
            else
                hi = mid;
        }
        if (!lo)
            return sb_no_answer();
        imp = &sf->result->imports.items[lo - 1];
        if (imp->vis != CBM_VIS_NAMED || !imp->module_path ||
            (imp->scope_end_byte && pos >= imp->scope_end_byte))
            return sb_no_answer();
    } else if (dot == name || !dot[1]) {
        return sb_no_answer();
    } else if (sf->lang == CBM_LANG_OCAML) {
        /* Unit.value identifies a compilation unit even without open.
         * Do not consult visibility through another file's imports. */
        if (shadow || strchr(dot + 1, '.') || (size_t)(dot - name) >= sizeof(key))
            return blocked;
        memcpy(key, name, (size_t)(dot - name));
        key[dot - name] = '\0';
        binding = key;
        unit.module_path = key;
        imp = &unit;
    } else {
        if (!sf->module_names)
            return sb_no_answer();
        binding = cbm_registry_receiver_type(caller, name, pos, false);
        if (!binding)
            return sb_no_answer();
        imp = cbm_ht_get(sf->module_names, binding);
        if (!imp)
            return sb_no_answer();
        if (shadow || !imp->module_path || imp->start_byte >= pos || strchr(dot + 1, '.'))
            return blocked;
    }
    const cbm_gbuf_node_t *file = cbm_pipeline_resolve_import_node(
        sf->ctx, sf->rel, NULL, sf->lang, imp, cbm_pipeline_get_nsmap(), NULL);
    if (!file || !file->file_path)
        return dot ? blocked : sb_no_answer();
    bool method = sf->lang == CBM_LANG_DLANG;
    if (sf->lang == CBM_LANG_OCAML && !sb_ocaml_visible(sf, file->file_path, value))
        return dot ? blocked : sb_no_answer();
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    if (method) {
        const char *type = cbm_fqn_compute(&arena, sf->ctx->project_name, file->file_path, binding);
        const cbm_gbuf_node_t *owner = type ? cbm_gbuf_find_named_by_qn(sf->graph, type) : NULL;
        if (!owner || !owner->file_path || strcmp(owner->file_path, file->file_path) ||
            !cbm_label_is_type_like(owner->label) || !owner->properties_json ||
            !strstr(owner->properties_json, "\"is_exported\":true")) {
            cbm_arena_destroy(&arena);
            return dot ? blocked : sb_no_answer();
        }
    }
    const char *member = method ? cbm_arena_sprintf(&arena, "%s.%s", binding, value) : value;
    const char *qn =
        member ? cbm_fqn_compute(&arena, sf->ctx->project_name, file->file_path, member) : NULL;
    const cbm_gbuf_node_t *target = qn ? cbm_gbuf_find_named_by_qn(sf->graph, qn) : NULL;
    cbm_arena_destroy(&arena);
    if (!target || !target->file_path || strcmp(target->file_path, file->file_path) ||
        strcmp(target->label, method ? "Method" : "Function") || !target->properties_json ||
        !strstr(target->properties_json, "\"is_exported\":true"))
        return dot ? blocked : sb_no_answer();
    cbm_site_answer_t answer = sb_proven(sf, target);
    answer.res.strategy = sf->lang == CBM_LANG_OCAML ? "declared_module" : "receiver_scope";
    return answer;
}

cbm_site_answer_t cbm_pipeline_site_bind_call(cbm_site_file_t *sf, const CBMCall *call,
                                              const cbm_gbuf_node_t *source) {
    if (!sf || !call || !source || !sf->result) {
        return sb_no_answer();
    }
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    int mark = sb_marked(call->callee_name);
    if (mark >= 0 && sf->graph) {
        return sb_answer(sf, g_marks[mark].verdict, source,
                         cbm_gbuf_find_by_qn(sf->graph, g_marks[mark].target),
                         (int)(call - sf->result->calls.items), true);
    }
#endif
    if (sf->lang == CBM_LANG_RUST && call->callee_name && strstr(call->callee_name, "::")) {
        bool self = !strncmp(call->callee_name, "Self::", sizeof("Self::") - 1);
        if (call->callee_is_locally_bound || self) {
            const cbm_gbuf_node_t *method =
                sf->ctx ? cbm_rs_scoped_method(cbm_doclinks_rs_index(sf->ctx->doc_links), sf->graph,
                                               sf->rel, call)
                        : NULL;
            if (!method)
                return self ? sb_no_answer() : (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
            cbm_site_answer_t answer = sb_proven(sf, method);
            answer.res.strategy = "receiver_scope";
            return answer;
        }
        if ((sf->ctx &&
             cbm_rs_external_path(cbm_doclinks_rs_index(sf->ctx->doc_links), sf->rel, call)) ||
            cbm_pipeline_rust_missing_module(sf->ctx, sf->rel, call->callee_name))
            return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
        const cbm_gbuf_node_t *target = cbm_pipeline_rust_factory(
            sf->ctx, sf->rel, call,
            sf->result->calls.count - (int)(call - sf->result->calls.items));
        if (target) {
            cbm_site_answer_t answer = sb_proven(sf, target);
            answer.res.strategy = "factory_return";
            return answer;
        }
    }
    if (sb_script(sf->lang) ||
        (sf->lang == CBM_LANG_C && sf->result->imports.count && call->callee_name &&
         !call->callee_is_locally_bound && call->source_origin == CBM_SOURCE_ORIGIN_RAW &&
         !strpbrk(call->callee_name, ".->(")))
        return sb_included_function(sf, call->callee_name, call->site_start_byte);
    if (sf->lang == CBM_LANG_OCAML || sf->lang == CBM_LANG_DLANG || sf->lang == CBM_LANG_GDSCRIPT) {
        cbm_site_answer_t answer =
            sb_explicit_provider(sf, call->callee_name, call->enclosing_func_qn,
                                 call->site_start_byte, call->callee_is_locally_bound);
        if (answer.verdict != CBM_SITE_NO_ANSWER)
            return answer;
    }
    /* Dart's branch stands first on purpose; the two cannot both hold today:
     * Dart has no closure row, so `active` is false for a Dart file. */
    if (sf->lang == CBM_LANG_DART) {
        if (call->is_method && call->callee_not_bare && call->callee_name &&
            strchr(call->callee_name, '.'))
            return sb_dart_parameter_call(sf, call);
        return sb_dart_call(sf, call);
    }
    if (sf->active && sf->symbol) {
        cbm_site_answer_t answer = sb_scala_call(sf, call, source);
        if (answer.verdict != CBM_SITE_NO_ANSWER ||
            !cbm_registry_receiver_type(call->enclosing_func_qn, call->callee_name,
                                        call->site_start_byte, true))
            return answer;
        return sb_receiver(sf, call->enclosing_func_qn, call->callee_name, call->site_start_byte,
                           true);
    }
    if (sf->lang == CBM_LANG_PYTHON) {
        const cbm_gbuf_node_t *target = NULL;
        if (cbm_registry_python_instance(sf->graph, call, &target)) {
            if (!target)
                return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
            cbm_site_answer_t answer = sb_proven(sf, target);
            answer.res.strategy = "receiver_scope";
            return answer;
        }
    }
    if (sb_has_module_binding(sf, call->callee_name)) {
        if ((sf->lang == CBM_LANG_HASKELL || sf->lang == CBM_LANG_LUA) &&
            call->callee_is_locally_bound)
            return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
        return sb_module_member(sf, call->callee_name, call->site_start_byte, call);
    }
    return sb_receiver(sf, call->enclosing_func_qn, call->callee_name, call->site_start_byte, true);
}

/* The type reference (a QREF event) that the site [start, end) is the last
 * name of, or NULL. Events are sorted by position (a QREF's is its end byte,
 * its index the start byte). */
static const CBMScopeEvent *sb_qref_ending(const CBMFileResult *r, uint32_t start, uint32_t end) {
    const CBMScopeEvent *ev = r->scope.items;
    int lo = 0;
    int hi = r->scope.count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (ev[mid].pos < end) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    for (int i = lo; i < r->scope.count && ev[i].pos == end; i++) {
        if (ev[i].kind == CBM_SCOPE_QREF && ev[i].name && ev[i].index >= 0 &&
            (uint32_t)ev[i].index <= start) {
            return &ev[i];
        }
    }
    return NULL;
}

/* The thread's closure memo, made on its first lookup. */
static cbm_closure_memo_t *sb_memo(cbm_site_file_t *sf) {
    if (!sf->memo) {
        return NULL;
    }
    if (!*sf->memo) {
        cbm_site_memo_t *m = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*m));
        if (!m) {
            return NULL;
        }
        m->closure_memo = cbm_closure_memo_new();
        if (!m->closure_memo) {
            cbm_free(CBM_MEM_CLASS_OTHER, m);
            return NULL;
        }
        *sf->memo = m;
    }
    return (*sf->memo)->closure_memo;
}

cbm_site_answer_t cbm_pipeline_site_bind_usage(cbm_site_file_t *sf, const CBMUsage *usage,
                                               const cbm_gbuf_node_t *source) {
    if (!sf || !usage || !source || !sf->result || !usage->ref_name) {
        return sb_no_answer();
    }
    int index = (int)(usage - sf->result->usages.items);
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    int mark = sb_marked(usage->ref_name);
    if (mark >= 0 && sf->graph) {
        return sb_answer(sf, g_marks[mark].verdict, source,
                         cbm_gbuf_find_by_qn(sf->graph, g_marks[mark].target), index, false);
    }
#endif
    if (sf->lang == CBM_LANG_RUST && usage->kind == CBM_USAGE_TYPE_PATH) {
        /* Distinct trait impls can share a method QN. The graph's surviving
         * declaration must actually contain the type occurrence. */
        bool body = source->label &&
                    (!strcmp(source->label, "Method") || !strcmp(source->label, "Function"));
        if (!source->file_path || !sf->rel || strcmp(source->file_path, sf->rel) ||
            (body &&
             (usage->site_line < source->start_line || usage->site_line > source->end_line)))
            return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
        if (sf->ctx && !usage->semantic_reference_blocked) {
            const cbm_gbuf_node_t *type =
                cbm_rs_type_usage(cbm_doclinks_rs_index(sf->ctx->doc_links), sf->graph, sf->rel,
                                  usage->site_line, usage->ref_name);
            if (type)
                return sb_proven(sf, type);
        }
        return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
    }
    if (sf->lang == CBM_LANG_OCAML) {
        /* A visible file binding hides opened names but still denotes the
         * file's own declaration. A parameter or nested pattern hides both. */
        if (usage->semantic_reference_blocked && !usage->semantic_reference_local_shadow &&
            !strchr(usage->ref_name, '.') && sf->ctx && sf->graph && sf->rel) {
            CBMArena arena;
            cbm_arena_init_lazy(&arena, CBM_SZ_4K);
            const char *qn =
                cbm_fqn_compute(&arena, sf->ctx->project_name, sf->rel, usage->ref_name);
            const cbm_gbuf_node_t *target = qn ? cbm_gbuf_find_named_by_qn(sf->graph, qn) : NULL;
            cbm_arena_destroy(&arena);
            if (target && target->file_path && !strcmp(target->file_path, sf->rel) &&
                !strcmp(target->label, "Function")) {
                cbm_site_answer_t answer = sb_proven(sf, target);
                answer.res.strategy = "same_module";
                return answer;
            }
        }
        return sb_explicit_provider(sf, usage->ref_name, usage->enclosing_func_qn,
                                    usage->site_start_byte, usage->semantic_reference_blocked);
    }
    if (sb_script(sf->lang) ||
        (sf->lang == CBM_LANG_C && sf->result->imports.count &&
         usage->kind == CBM_USAGE_CALL_REFERENCE && !usage->is_member_access &&
         usage->source_origin == CBM_SOURCE_ORIGIN_RAW))
        return sb_included_function(sf, usage->ref_name, usage->site_start_byte);
    if ((sf->lang == CBM_LANG_HASKELL || sf->lang == CBM_LANG_LUA) &&
        usage->semantic_reference_local_shadow && sb_has_module_binding(sf, usage->ref_name))
        return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
    if ((sf->lang == CBM_LANG_CPP || sf->lang == CBM_LANG_CUDA) && usage->kind == CBM_USAGE_VALUE &&
        strstr(usage->ref_name, "::"))
        return sb_cpp_type(sf, usage);
    if ((sf->lang == CBM_LANG_ERLANG || sf->lang == CBM_LANG_ELIXIR) &&
        usage->kind != CBM_USAGE_CALL_REFERENCE)
        return (cbm_site_answer_t){.verdict = CBM_SITE_BLOCKED};
    if (!sf->active || sf->symbol || usage->site_end_byte <= usage->site_start_byte) {
        return sb_receiver(sf, usage->enclosing_func_qn, usage->ref_name, usage->site_start_byte,
                           false);
    }
    const CBMScopeEvent *qref =
        sb_qref_ending(sf->result, usage->site_start_byte, usage->site_end_byte);
    if (!qref) {
        return sb_no_answer(); /* not the last name of a type reference */
    }
    if (qref->flags & CBM_SCOPE_NOT_A_TYPE) {
        return sb_no_answer(); /* protoc resolves it to a method or a service */
    }
    const char *written = qref->name;
    const char *dot = strrchr(written, '.');
    if (strcmp(dot ? dot + SKIP_ONE : written, usage->ref_name) != 0) {
        return sb_no_answer();
    }
    cbm_closure_ref_t ref = {
        .name = usage->ref_name, .written = dot ? written : NULL, .scope = qref->qual};
    const cbm_site_scope_t *sc = sf->ctx->site_scope;
    cbm_closure_answer_t a = cbm_closure_lookup(sc->closure, sb_memo(sf), sf->file, &ref);
    if (sc->dump) {
        fprintf(sc->dump, "A\t%s\t%u\t%u\t%s\t%s\t%s\t%s\t%s\t%u\t%d\n", sf->rel,
                usage->site_start_byte, usage->site_end_byte, usage->ref_name, written,
                sb_verdict_name(a.verdict), a.qn ? a.qn : "", a.full ? a.full : "", a.why,
                a.visible);
    }
    switch (a.verdict) {
    case CBM_CLOSURE_PROVEN:
    case CBM_CLOSURE_POSSIBLE: {
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_qn(sf->graph, a.qn);
        return sb_answer(sf, a.verdict == CBM_CLOSURE_PROVEN ? CBM_SITE_PROVEN : CBM_SITE_POSSIBLE,
                         source, target, index, false);
    }
    case CBM_CLOSURE_PROVEN_ABSENT:
        sf->absent++;
        return sb_no_answer();
    default:
        return sb_no_answer();
    }
}

void cbm_pipeline_site_bind_usage_drawn(cbm_site_file_t *sf, const CBMUsage *usage,
                                        const cbm_gbuf_node_t *target) {
    if (!sf || sf->npending == 0 || !usage || !sf->result) {
        return;
    }
    sb_pending_t *last = &sf->pending[sf->npending - SKIP_ONE];
    if (!last->is_call && last->index == (int)(usage - sf->result->usages.items)) {
        last->main_drew = true;
        last->main_target = target;
    }
}

void cbm_pipeline_site_usage_props(char *buf, size_t cap, const CBMUsage *usage,
                                   cbm_site_verdict_t verdict, const char *strategy) {
    char esc[CBM_SZ_256];
    cbm_json_escape(esc, sizeof(esc), usage && usage->ref_name ? usage->ref_name : "");
    bool proven = verdict == CBM_SITE_PROVEN;
    snprintf(buf, cap, "{\"callee\":\"%s\",\"confidence\":%.2f,\"strategy\":\"%s\"}", esc,
             proven ? SB_PROVEN_CONF : SB_POSSIBLE_CONF,
             proven ? (strategy ? strategy : SB_PROVEN_STRATEGY) : SB_POSSIBLE_STRATEGY);
}

/* ── The end step ────────────────────────────────────────────────────── */

static bool sb_has_edge(const cbm_gbuf_t *gb, int64_t source, int64_t target, const char *type) {
    const cbm_gbuf_edge_t **out = NULL;
    int count = 0;
    if (!gb || cbm_gbuf_find_edges_by_source_type(gb, source, type, &out, &count) != 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (out[i]->target_id == target) {
            return true;
        }
    }
    return false;
}

/* Draw a possible edge (the site's main drew nothing of its type). */
static bool sb_draw(cbm_site_file_t *sf, cbm_gbuf_t *edges, const sb_pending_t *p) {
    char props[SB_PROPS_BUF];
    if (!p->is_call) {
        cbm_pipeline_site_usage_props(props, sizeof(props), &sf->result->usages.items[p->index],
                                      CBM_SITE_POSSIBLE, NULL);
        return cbm_gbuf_insert_edge(edges, p->source_id, p->target->id, "USAGE", props) > 0;
    }
    const CBMCall *call = &sf->result->calls.items[p->index];
    char esc[CBM_SZ_256];
    cbm_json_escape(esc, sizeof(esc), call->callee_name ? call->callee_name : "");
    int n = snprintf(props, sizeof(props),
                     "{\"callee\":\"%s\",\"confidence\":%.2f,\"strategy\":\"%s\",\"candidates\":%d",
                     esc, SB_POSSIBLE_CONF,
                     sf->symbol ? SB_POSSIBLE_IMPORT_STRATEGY : SB_POSSIBLE_STRATEGY, SKIP_ONE);
    cbm_pipeline_close_call_props(props, n, call, true);
    return cbm_gbuf_insert_edge(edges, p->source_id, p->target->id, "CALLS", props) > 0;
}

void cbm_pipeline_site_bind_end(cbm_site_file_t *sf, cbm_gbuf_t *edges) {
    if (!sf) {
        return;
    }
    cbm_site_scope_t *sc = sf->ctx ? sf->ctx->site_scope : NULL;
    int drawn = 0;
    int same = 0;
    int disagree = 0;
    int present = 0;
    int unsettled = 0;
    for (int i = 0; edges && i < sf->npending; i++) {
        const sb_pending_t *p = &sf->pending[i];
        const char *type = p->is_call ? "CALLS" : "USAGE";
        bool drew = false;
        const cbm_gbuf_node_t *main_target = NULL;
        if (p->is_call) {
            if (!sf->evidence) {
                unsettled++; /* what main emitted at the site is unknown: nothing drawn */
                continue;
            }
            const CBMCallEvidence *ev = &sf->evidence[p->index];
            drew = ev->calls_emitted;
            main_target =
                ev->candidate_qn ? cbm_gbuf_find_by_qn(sf->graph, ev->candidate_qn) : NULL;
        } else {
            drew = p->main_drew;
            main_target = p->main_target;
        }
        bool exists =
            sb_has_edge(edges, p->source_id, p->target->id, type) ||
            (sf->graph != edges && sb_has_edge(sf->graph, p->source_id, p->target->id, type));
        const char *outcome = "drawn";
        if (drew) {
            if (main_target == p->target || (!main_target && exists)) {
                same++;
                outcome = "same";
            } else {
                disagree++; /* main's edge stays alone */
                outcome = "disagree";
            }
        } else if (p->target->id == p->source_id || exists) {
            present++; /* the edge is there already (another site): nothing added */
            outcome = "present";
        } else if (sb_draw(sf, edges, p)) {
            drawn++;
        } else {
            outcome = "failed";
        }
        if (sc && sc->dump) {
            uint32_t at = p->is_call ? 0 : sf->result->usages.items[p->index].site_start_byte;
            fprintf(sc->dump, "S\t%s\t%u\t%s\t%s\t%s\n", sf->rel ? sf->rel : "", at, outcome,
                    p->target->qualified_name,
                    main_target && main_target->qualified_name ? main_target->qualified_name : "");
        }
    }
    if (sc && (sf->proven || sf->possible || sf->absent)) {
        atomic_fetch_add(&sc->proven, (uint64_t)sf->proven);
        atomic_fetch_add(&sc->possible, (uint64_t)sf->possible);
        atomic_fetch_add(&sc->drawn, (uint64_t)drawn);
        atomic_fetch_add(&sc->same, (uint64_t)same);
        atomic_fetch_add(&sc->disagree, (uint64_t)disagree);
        atomic_fetch_add(&sc->present, (uint64_t)present);
        atomic_fetch_add(&sc->unsettled, (uint64_t)unsettled);
        atomic_fetch_add(&sc->absent, (uint64_t)sf->absent);
        if (cbm_log_get_level() <= CBM_LOG_DEBUG) { /* per file: debug only */
            char b[8][CBM_SZ_16];
            const int v[8] = {sf->proven, sf->possible, drawn,     same,
                              disagree,   present,      unsettled, sf->absent};
            for (int i = 0; i < 8; i++) {
                snprintf(b[i], sizeof(b[i]), "%d", v[i]);
            }
            cbm_log_debug("site_bind.file", "rel", sf->rel ? sf->rel : "", "proven", b[0],
                          "possible", b[1], "drawn", b[2], "same", b[3], "disagree", b[4],
                          "present", b[5], "unsettled", b[6], "absent", b[7]);
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, sf->pending);
    if (sf->lex) {
        atomic_fetch_add(&g_lookup_steps, sf->lex->steps);
    }
    sb_lex_free(sf->lex);
    sf->lex = NULL;
    sf->pending = NULL;
    sf->npending = 0;
    sf->cap_pending = 0;
    if (sf->headers) {
        cbm_ht_free(sf->headers->seen);
        cbm_arena_destroy(&sf->headers->arena);
        cbm_free(CBM_MEM_CLASS_RESOLVE, sf->headers);
        sf->headers = NULL;
    }
    cbm_ht_free(sf->module_names);
    sf->module_names = NULL;
    cbm_free(CBM_MEM_CLASS_RESOLVE, sf->dart_methods);
    sf->dart_methods = NULL;
    sf->dart_method_count = 0;
    sf->dart_methods_state = 0;
}
