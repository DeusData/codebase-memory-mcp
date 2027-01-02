/*
 * test_complexity.c — Complexity guard: superlinearity detection at tiny input
 *                     sizes, gated on DETERMINISTIC work counters — never time.
 *
 * Why this suite exists: the v0.9.0→v0.10.x indexing regression was a
 * files×corpus_defs coupling in cross-file LSP (#1669). Finding it took an
 * 11-corpus A/B across two release binaries, because nothing in CI could see
 * an O(n^2) forming. This suite makes that class of bug fail a unit test.
 *
 * Method — replicated independent modules:
 *   Build a synthetic corpus of k INDEPENDENT module copies per language
 *   (module i never references module j). Then every extensive quantity —
 *   nodes, edges, and Σ per-file work — MUST grow linearly in k. Run the full
 *   in-process pipeline at k and 2k and assert counter RATIOS:
 *
 *       linear pipeline    ratio ≈ 2      (gate: within [lo, hi])
 *       files×corpus bug   ratio ≈ 4      (per-file work itself grows with k)
 *
 *   Ratios expose the exponent at TINY sizes (dozens of files, seconds of
 *   runtime): a counter that counts the quadratic term directly doubles its
 *   growth per doubling regardless of absolute scale. No large corpora needed.
 *
 * Determinism doctrine (O9): a verdict must be a pure function of
 * (code, input). Work counters are sums over per-file work and do not depend
 * on scheduling; wall time does. Therefore ONLY counters gate. Throughput
 * (nodes/s, edges/s) is measured and written to a LOCAL report under private/
 * as information for trend comparison — it never gates, and the report step is
 * skipped entirely under CBM_SKIP_PERF (starved fidelity legs would record
 * meaningless rates).
 *
 * Dynamic coverage: languages come from two providers, iterated over the full
 * CBM_LANG_COUNT enum —
 *   1. embedded templates below (the LSP-hybrid languages, where cross-file
 *      machinery — and therefore files×corpus coupling risk — lives);
 *   2. auto-discovered fixture dirs tests/fixtures/complexity/<lang-name>/
 *      (drop files there when adding a language; no test edit needed).
 * Languages with neither provider are recorded in the report as skipped with
 * the reason "no complexity template": their extractors are per-file by
 * construction (grammar-only, no cross-file resolution), so the coupling this
 * suite hunts cannot arise from them; the shared passes they feed (registry,
 * similarity, semantic) are exercised by the template corpus.
 */
#include "test_framework.h"
#include "test_helpers.h"

#include "../src/foundation/compat.h"
#include "../src/foundation/compat_fs.h"
#include "../src/foundation/log.h"
#include "../src/foundation/profile.h"
#include "cbm.h"
#include "java_scope.h"
#include "discover/discover.h"
#include "lang_specs.h"
#include "lsp/lsp_name_rows.h"
#include "lsp/lsp_work.h"
#include "lsp/rust_cargo.h"
#include "lsp/py_lsp.h"
#include "tree_sitter/api.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "resolve_stats.h"
#include "spawn_patterns.h"
#include "store/store.h"
#include "yyjson/yyjson.h"

#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* Tail-match scan counters (defined in pass_parallel.c, declared in
 * lsp_resolve.h — re-declared here to avoid pulling that header's statics). */
extern _Atomic uint64_t g_lsp_tail_lookups;
extern _Atomic uint64_t g_lsp_tail_candidates;
/* Infra resolver candidate counters (pass_k8s.c, pass_operator.c,
 * pass_shell.c, pass_terraform.c). */
extern _Atomic uint64_t g_k8s_candidates;
extern _Atomic uint64_t g_op_candidates;
extern _Atomic uint64_t g_sh_candidates;
extern _Atomic uint64_t g_tf_candidates;
extern _Atomic uint64_t g_dk_hub_edges;

/* ── Corpus scale ──────────────────────────────────────────────────────
 * Small on purpose: the gate reads exponents from ratios, not magnitudes.
 * K_BASE modules vs 2*K_BASE modules, CX_FILES_PER_MOD files each, per
 * provider language. Total runtime target for the whole suite: seconds. */
enum {
    CX_K_BASE = 3,
    CX_FILES_PER_MOD = 5,
    /* Gate only when the base run produced enough work for the ratio to be
     * meaningful — a near-zero denominator would make the gate noise. The
     * false-guard audit rule applies: a separate assertion below proves the
     * counter is genuinely nonzero so this gate can never pass vacuously. */
    CX_MIN_BASE_WORK = 40,
    /* The pipeline resolves sequentially below MIN_FILES_FOR_PARALLEL (50
     * files, pipeline.c) and that path builds no shared registries — so both
     * legs of every corpus pair must exceed it or the gates measure the wrong
     * code path. The sequential path's own per-file registry work is bounded
     * by the 50-file ceiling and is deliberately out of scope here. */
    CX_BIGPKG_FILES_PER_K = 20,
    CX_PYEXT_FILES_PER_MOD = 20,
    CX_PYEXT_DEFS_PER_FILE = 120,
    CX_PYEXT_PROBES_PER_FILE = 3,
    /* One shared TS barrel: per k, this many star-exported modules and as
     * many importers (each imports a different name through the barrel). */
    CX_TSBARREL_MODULES_PER_K = 20,
    /* A chain of TS barrels: per k, this many levels, one importer each. */
    CX_TSCHAIN_LEVELS_PER_K = 10,
    /* One TS module that many barrels star-export: per k, this many barrels
     * and this many functions in the module. */
    CX_TSSTAR_BARRELS_PER_K = 20,
    CX_TSSTAR_DEFS_PER_K = 40,
    /* TS barrels with a barrel of their own: per k, this many, one name each. */
    CX_TSNEST_PER_K = 20,
};

/* Linear growth bounds for a 2x input doubling. Fixed structural overhead
 * (Project/root nodes) pulls node ratios slightly under 2; template boundary
 * effects push edge ratios slightly around 2. A files×corpus coupling lands
 * at ~4 — far outside. */
#define CX_RATIO_LO 1.45
#define CX_RATIO_HI 2.75

/* ── Language templates ────────────────────────────────────────────────
 * Each emitter writes file j of a module. Files reference file j-1 of the
 * SAME module (cross-file resolution work); modules never reference each
 * other (independence — the property the linearity gate rests on). */

static void cx_emit_java(FILE *f, int m, int j) {
    fprintf(f, "package mod%d;\n\npublic class C%d {\n", m, j);
    fprintf(f, "    public int val%d(int x) {\n        return x + %d;\n    }\n", j, j);
    if (j > 0) {
        fprintf(f, "    public int chain() {\n");
        fprintf(f, "        C%d prev = new C%d();\n", j - 1, j - 1);
        fprintf(f, "        return prev.val%d(1) + val%d(2);\n    }\n", j - 1, j);
    } else {
        fprintf(f, "    public int chain() {\n        return val0(2);\n    }\n");
    }
    fprintf(f, "}\n");
}

static void cx_emit_python(FILE *f, int m, int j) {
    (void)m;
    if (j > 0) {
        fprintf(f, "import f%d\n\n", j - 1);
    }
    fprintf(f, "def val%d(x):\n    return x + %d\n\n", j, j);
    if (j > 0) {
        fprintf(f, "def chain%d():\n    return f%d.val%d(1) + val%d(2)\n", j, j - 1, j - 1, j);
    } else {
        fprintf(f, "def chain0():\n    return val0(2)\n");
    }
}

static void cx_emit_go(FILE *f, int m, int j) {
    fprintf(f, "package mod%d\n\n", m);
    fprintf(f, "func Val%d(x int) int {\n\treturn x + %d\n}\n\n", j, j);
    if (j > 0) {
        fprintf(f, "func Chain%d() int {\n\treturn Val%d(1) + Val%d(2)\n}\n", j, j - 1, j);
    } else {
        fprintf(f, "func Chain0() int {\n\treturn Val0(2)\n}\n");
    }
}

static void cx_emit_ts(FILE *f, int m, int j) {
    (void)m;
    if (j > 0) {
        fprintf(f, "import { val%d } from \"./f%d\";\n\n", j - 1, j - 1);
    }
    fprintf(f, "export function val%d(x: number): number {\n    return x + %d;\n}\n\n", j, j);
    if (j > 0) {
        fprintf(f, "export function chain%d(): number {\n    return val%d(1) + val%d(2);\n}\n", j,
                j - 1, j);
    } else {
        fprintf(f, "export function chain0(): number {\n    return val0(2);\n}\n");
    }
}

typedef struct {
    CBMLanguage lang;
    const char *dirname; /* corpus subdir, doubles as the per-lang scope */
    const char *file_prefix;
    const char *ext;
    void (*emit)(FILE *f, int m, int j);
} CxTemplate;

static const CxTemplate CX_TEMPLATES[] = {
    {CBM_LANG_JAVA, "javasrc", "C", ".java", cx_emit_java},
    {CBM_LANG_PYTHON, "pysrc", "f", ".py", cx_emit_python},
    {CBM_LANG_GO, "gosrc", "f", ".go", cx_emit_go},
    {CBM_LANG_TYPESCRIPT, "tssrc", "f", ".ts", cx_emit_ts},
};
enum { CX_TEMPLATE_COUNT = sizeof(CX_TEMPLATES) / sizeof(CX_TEMPLATES[0]) };

/* Fixture-dir provider: tests/fixtures/complexity/<lang-name>/ — every file
 * and directory in it (dot-names aside) is copied verbatim into each module
 * dir. Lets a new language join the
 * guard by dropping fixtures, with no edit to this suite. */
static bool cx_fixture_dir_for(CBMLanguage lang, char *out, size_t cap) {
    const char *name = cbm_language_name(lang);
    if (!name || !name[0]) {
        return false;
    }
    snprintf(out, cap, "tests/fixtures/complexity/%s", name);
    cbm_dir_t *d = cbm_opendir(out);
    if (!d) {
        return false;
    }
    cbm_closedir(d);
    return true;
}

static int cx_copy_file(const char *src, const char *dst) {
    FILE *in = fopen(src, "rb");
    if (!in) {
        return -1;
    }
    FILE *out = fopen(dst, "wb");
    if (!out) {
        fclose(in);
        return -1;
    }
    char buf[4096];
    size_t n;
    while ((n = fread(buf, 1, sizeof(buf), in)) > 0) {
        fwrite(buf, 1, n, out);
    }
    fclose(in);
    fclose(out);
    return 0;
}

/* A fixture entry into `dst`: a file, or a directory with its contents. */
static int cx_copy_entry(const char *src, const char *dst, bool is_dir) {
    if (!is_dir) {
        return cx_copy_file(src, dst);
    }
    if (th_mkdir_p(dst) != 0) {
        return -1;
    }
    cbm_dir_t *d = cbm_opendir(src);
    if (!d) {
        return -1;
    }
    int rc = 0;
    cbm_dirent_t *entry;
    while ((entry = cbm_readdir(d)) != NULL) {
        if (entry->name[0] == '.') {
            continue;
        }
        char from[1024];
        char to[1024];
        snprintf(from, sizeof(from), "%s/%s", src, entry->name);
        snprintf(to, sizeof(to), "%s/%s", dst, entry->name);
        if (cx_copy_entry(from, to, entry->is_dir) != 0) {
            rc = -1;
        }
    }
    cbm_closedir(d);
    return rc;
}

/* ── Corpus builder ──────────────────────────────────────────────────── */

static int cx_build_corpus(const char *root, int k_modules) {
    char dir[1024];
    char path[1200];
    for (int t = 0; t < CX_TEMPLATE_COUNT; t++) {
        const CxTemplate *tp = &CX_TEMPLATES[t];
        for (int m = 0; m < k_modules; m++) {
            snprintf(dir, sizeof(dir), "%s/%s/mod%d", root, tp->dirname, m);
            if (th_mkdir_p(dir) != 0) {
                return -1;
            }
            for (int j = 0; j < CX_FILES_PER_MOD; j++) {
                snprintf(path, sizeof(path), "%s/%s%d%s", dir, tp->file_prefix, j, tp->ext);
                FILE *f = fopen(path, "w");
                if (!f) {
                    return -1;
                }
                tp->emit(f, m, j);
                fclose(f);
            }
        }
    }
    /* Fixture-dir providers: replicate each discovered language dir into
     * k module copies. Distinct paths make distinct modules/QNs, which is all
     * the independence argument needs. */
    for (int lang = 0; lang < CBM_LANG_COUNT; lang++) {
        /* a templated language may add fixtures too (Go: the operator
         * corpus); they land in their own fx_<lang> root */
        char fixdir[512];
        if (!cx_fixture_dir_for((CBMLanguage)lang, fixdir, sizeof(fixdir))) {
            continue;
        }
        cbm_dir_t *d = cbm_opendir(fixdir);
        if (!d) {
            continue;
        }
        cbm_dirent_t *entry;
        while ((entry = cbm_readdir(d)) != NULL) {
            if (entry->name[0] == '.') {
                continue;
            }
            for (int m = 0; m < k_modules; m++) {
                snprintf(dir, sizeof(dir), "%s/fx_%s/mod%d", root,
                         cbm_language_name((CBMLanguage)lang), m);
                if (th_mkdir_p(dir) != 0) {
                    continue;
                }
                char src[1024];
                snprintf(src, sizeof(src), "%s/%s", fixdir, entry->name);
                snprintf(path, sizeof(path), "%s/%s", dir, entry->name);
                (void)cx_copy_entry(src, path, entry->is_dir);
            }
        }
        cbm_closedir(d);
    }
    return 0;
}

/* Corpus shape #2 — the growing shared package. Real monorepos concentrate
 * files in a few large packages (org.<org>.common, …), and the JVM filter
 * branch includes every def sharing the file's namespace — so per-file work
 * tracks PACKAGE size. A package whose file count scales with the corpus is
 * therefore the honest reproducer for the #1669 growth pattern that fully
 * independent modules cannot show: here every extensive quantity must STILL
 * be linear in k, while a namespace/module-scoped per-file registry build
 * goes quadratic. */
static int cx_build_bigpkg(const char *root, int k) {
    char dir[1024];
    char path[1200];
    snprintf(dir, sizeof(dir), "%s/bigsrc/bigpkg", root);
    if (th_mkdir_p(dir) != 0) {
        return -1;
    }
    int files = k * CX_BIGPKG_FILES_PER_K;
    for (int j = 0; j < files; j++) {
        snprintf(path, sizeof(path), "%s/B%d.java", dir, j);
        FILE *f = fopen(path, "w");
        if (!f) {
            return -1;
        }
        fprintf(f, "package bigpkg;\n\npublic class B%d {\n", j);
        fprintf(f, "    public int val%d(int x) {\n        return x + %d;\n    }\n", j, j);
        if (j > 0) {
            fprintf(f, "    public int chain() {\n");
            fprintf(f, "        B%d prev = new B%d();\n", j - 1, j - 1);
            fprintf(f, "        return prev.val%d(1) + val%d(2);\n    }\n", j - 1, j);
        } else {
            fprintf(f, "    public int chain() {\n        return val0(2);\n    }\n");
        }
        fprintf(f, "}\n");
        fclose(f);
    }
    return 0;
}

/* Every file probes absent external submodules and retains a real local-call
 * control. Independent module copies grow the shared registry without adding
 * cross-copy dependencies. Both sizes exceed the parallel-driver threshold. */
static int cx_build_pyext(const char *root, int k) {
    char dir[1024];
    char path[1200];
    for (int m = 0; m < k; m++) {
        int n = snprintf(dir, sizeof(dir), "%s/pyext/mod%d", root, m);
        if (n < 0 || (size_t)n >= sizeof(dir) || th_mkdir_p(dir) != 0)
            return -1;
        for (int j = 0; j < CX_PYEXT_FILES_PER_MOD; j++) {
            n = snprintf(path, sizeof(path), "%s/p%d.py", dir, j);
            if (n < 0 || (size_t)n >= sizeof(path))
                return -1;
            FILE *f = fopen(path, "w");
            if (!f)
                return -1;
            bool written = fprintf(f, "import extlib\n\n") >= 0;
            for (int d = 0; written && d < CX_PYEXT_DEFS_PER_FILE; d++) {
                written =
                    fprintf(f, "def cx_pyext_definition_%d(x):\n    return x + %d\n\n", d, d) >= 0;
            }
            if (written)
                written =
                    fprintf(f, "def cx_pyext_use():\n    return (cx_pyext_definition_0(0)") >= 0;
            for (int probe = 0; written && probe < CX_PYEXT_PROBES_PER_FILE; probe++) {
                written = fprintf(f, " + extlib.sub%d.helper(%d)", probe, probe) >= 0;
            }
            if (written)
                written = fprintf(f, ")\n") >= 0;
            int closed = fclose(f);
            if (!written || closed != 0)
                return -1;
        }
    }
    return 0;
}

/* Corpus shape #3 — one shared TypeScript barrel. lib/index.ts star-exports
 * every module, and every importer imports its own name through the barrel:
 * the barrel grows with k, and so do its importers. Answering each importer
 * by scanning the barrel's star lines is importers x barrel size (~4 per
 * doubling); the per-pass barrel registry answers each (barrel, name) once
 * from a per-barrel index, so its work stays linear. */
static int cx_build_tsbarrel(const char *root, int k) {
    char dir[1024];
    char path[1200];
    int n = snprintf(dir, sizeof(dir), "%s/tsbarrel/lib", root);
    if (n < 0 || (size_t)n >= sizeof(dir) || th_mkdir_p(dir) != 0)
        return -1;
    int modules = k * CX_TSBARREL_MODULES_PER_K;
    n = snprintf(path, sizeof(path), "%s/index.ts", dir);
    if (n < 0 || (size_t)n >= sizeof(path))
        return -1;
    FILE *barrel = fopen(path, "w");
    if (!barrel)
        return -1;
    bool written = true;
    for (int j = 0; written && j < modules; j++)
        written = fprintf(barrel, "export * from './m%d';\n", j) >= 0;
    if (fclose(barrel) != 0 || !written)
        return -1;
    for (int j = 0; j < modules; j++) {
        n = snprintf(path, sizeof(path), "%s/m%d.ts", dir, j);
        if (n < 0 || (size_t)n >= sizeof(path))
            return -1;
        FILE *f = fopen(path, "w");
        if (!f)
            return -1;
        written =
            fprintf(f, "export function barrelFn%d(): number {\n  return %d;\n}\n", j, j) >= 0;
        if (fclose(f) != 0 || !written)
            return -1;
        n = snprintf(path, sizeof(path), "%s/tsbarrel/u%d.ts", root, j);
        if (n < 0 || (size_t)n >= sizeof(path))
            return -1;
        f = fopen(path, "w");
        if (!f)
            return -1;
        written = fprintf(f,
                          "import { barrelFn%d } from './lib';\n"
                          "export function useBarrel%d(): number {\n  return barrelFn%d();\n}\n",
                          j, j, j) >= 0;
        if (fclose(f) != 0 || !written)
            return -1;
    }
    return 0;
}

/* One file with many namespace imports of one index and a call through each. Looking all
 * calls through for every import is imports x calls (~4 per doubling). */
enum { CX_TSSPACES_PER_K = 60 };
static int cx_build_tsspaces(const char *root, int k) {
    char path[1200];
    int spaces = k * CX_TSSPACES_PER_K;
    size_t cap = (size_t)spaces * 96 + 256;
    char *text = malloc(cap);
    if (!text) {
        return -1;
    }
    size_t at = 0;
    for (int j = 0; j < spaces; j++) {
        at += (size_t)snprintf(text + at, cap - at, "import * as N%d from './lib';\n", j);
    }
    at += (size_t)snprintf(text + at, cap - at, "export function useAll(): void {\n");
    for (int j = 0; j < spaces; j++) {
        at += (size_t)snprintf(text + at, cap - at, "  N%d.shown();\n", j);
    }
    (void)snprintf(text + at, cap - at, "}\n");
    bool ok = true;
    const char *files[][2] = {
        {"tsspaces/lib/impl.ts", "export function inner(): number {\n  return 1;\n}\n"},
        {"tsspaces/lib/index.ts", "export { inner as shown } from './impl';\n"},
        {"tsspaces/all.ts", text}};
    for (int i = 0; ok && i < 3; i++) {
        snprintf(path, sizeof(path), "%s/%s", root, files[i][0]);
        ok = th_write_file(path, files[i][1]) == 0;
    }
    free(text);
    return ok ? 0 : -1;
}

/* One file with many imported classes and a call through each, where the module of the
 * classes has a free function of that name. Looking all imports through for each call is
 * imports x calls (~4 per doubling). */
enum { CX_TSCLASSES_PER_K = 60 };
static int cx_build_tsclasses(const char *root, int k) {
    int classes = k * CX_TSCLASSES_PER_K;
    size_t cap = (size_t)classes * 96 + 256;
    char *lib = malloc(cap);
    char *app = malloc(cap);
    bool ok = lib && app;
    size_t l = 0;
    size_t a = 0;
    if (ok) {
        l = (size_t)snprintf(lib, cap, "export function make(): number {\n  return 1;\n}\n");
    }
    for (int j = 0; ok && j < classes; j++) {
        l += (size_t)snprintf(lib + l, cap - l, "export class C%d {\n  own(): void {}\n}\n", j);
        a += (size_t)snprintf(app + a, cap - a, "import { C%d } from './lib';\n", j);
    }
    if (ok) {
        a += (size_t)snprintf(app + a, cap - a, "export function useAll(): void {\n");
    }
    for (int j = 0; ok && j < classes; j++) {
        a += (size_t)snprintf(app + a, cap - a, "  C%d.make();\n", j);
    }
    if (ok) {
        (void)snprintf(app + a, cap - a, "}\n");
    }
    char path[1200];
    snprintf(path, sizeof(path), "%s/tsclasses/lib.ts", root);
    ok = ok && th_write_file(path, lib) == 0;
    snprintf(path, sizeof(path), "%s/tsclasses/app.ts", root);
    ok = ok && th_write_file(path, app) == 0;
    free(lib);
    free(app);
    return ok ? 0 : -1;
}

/* One file with many imports and many calls on a client imported as the default of a module
 * that has another client of its name. Looking the imports through for each call is
 * imports x calls. */
static int cx_build_tsclient(const char *root, int k) {
    int n = k * CX_TSCLASSES_PER_K;
    size_t cap = (size_t)n * 96 + 256;
    char *app = malloc(cap);
    bool ok = app != NULL;
    size_t a = 0;
    for (int j = 0; ok && j < n; j++) {
        a += (size_t)snprintf(app + a, cap - a, "import { f%d } from './lib';\n", j);
    }
    if (ok) {
        a += (size_t)snprintf(app + a, cap - a, "import api from './client';\n");
    }
    for (int j = 0; ok && j < n; j++) {
        a += (size_t)snprintf(app + a, cap - a, "export const g%d = () => api.get('/x');\n", j);
    }
    char path[1200];
    snprintf(path, sizeof(path), "%s/tsclient/client.ts", root);
    ok = ok && th_write_file(path, "import axios from 'axios';\n"
                                   "export const api = axios.create({ baseURL: '/one' });\n"
                                   "export default axios.create({ baseURL: '/two' });\n") == 0;
    snprintf(path, sizeof(path), "%s/tsclient/app.ts", root);
    ok = ok && th_write_file(path, app) == 0;
    free(app);
    app = ok ? malloc(cap) : NULL;
    for (int j = a = 0; app && j < n; j++) {
        a += (size_t)snprintf(app + a, cap - a, "export function f%d() {}\n", j);
    }
    snprintf(path, sizeof(path), "%s/tsclient/lib.ts", root);
    ok = app && th_write_file(path, app) == 0;
    free(app);
    return ok ? 0 : -1;
}

/* Corpus shape #4: a chain of TypeScript barrels entered at every level.
 * tschain/l0/index.ts star-exports base.ts, each tschain/lI/index.ts
 * star-exports the level below, and one importer per level imports baseFn
 * from its own level. Each importer's search passes every level below its
 * own: answering every importer by its own walk is levels x levels / 2 (~4
 * per doubling); the barrel registry answers each (barrel, name) state once
 * per pass, so the chain is walked once and the work stays linear. */
static int cx_build_tschain(const char *root, int k) {
    int levels = k * CX_TSCHAIN_LEVELS_PER_K;
    if (th_write_file(TH_PATH(root, "tschain/l0/base.ts"),
                      "export function baseFn(): number {\n  return 0;\n}\n") != 0)
        return -1;
    for (int i = 0; i < levels; i++) {
        char rel[128];
        char body[256];
        int n = snprintf(rel, sizeof(rel), "tschain/l%d/index.ts", i);
        int b = i == 0 ? snprintf(body, sizeof(body), "export * from './base';\n")
                       : snprintf(body, sizeof(body), "export * from '../l%d';\n", i - 1);
        if (n < 0 || (size_t)n >= sizeof(rel) || b < 0 || (size_t)b >= sizeof(body) ||
            th_write_file(TH_PATH(root, rel), body) != 0)
            return -1;
        n = snprintf(rel, sizeof(rel), "tschain/u%d.ts", i);
        b = snprintf(body, sizeof(body),
                     "import { baseFn } from './l%d';\n"
                     "export function useChain%d(): number {\n  return baseFn();\n}\n",
                     i, i);
        if (n < 0 || (size_t)n >= sizeof(rel) || b < 0 || (size_t)b >= sizeof(body) ||
            th_write_file(TH_PATH(root, rel), body) != 0)
            return -1;
    }
    return 0;
}

/* Corpus shape #5: many TypeScript barrels over one module. tsstar/big.ts
 * defines functions, each tsstar/bI.ts is `export * from './big'`, the index
 * star-exports every bI, and one importer takes one function through it. A copy
 * of the module's definitions per barrel is definitions x barrels (~4 per
 * doubling); looked up by name they cost each barrel one step. */
static int cx_build_tsstar(const char *root, int k) {
    char path[1200];
    if (th_write_file(TH_PATH(root, "tsstar/app.ts"),
                      "import { starredFn0 } from './index';\n"
                      "export function useStarred0(): number {\n  return starredFn0();\n}\n") != 0)
        return -1;
    int n = snprintf(path, sizeof(path), "%s/tsstar/big.ts", root);
    if (n < 0 || (size_t)n >= sizeof(path))
        return -1;
    FILE *f = fopen(path, "w");
    if (!f)
        return -1;
    bool written = true;
    for (int j = 0; written && j < k * CX_TSSTAR_DEFS_PER_K; j++)
        written =
            fprintf(f, "export function starredFn%d(): number {\n  return %d;\n}\n", j, j) >= 0;
    if (fclose(f) != 0 || !written)
        return -1;
    n = snprintf(path, sizeof(path), "%s/tsstar/index.ts", root);
    if (n < 0 || (size_t)n >= sizeof(path))
        return -1;
    f = fopen(path, "w");
    if (!f)
        return -1;
    for (int i = 0; written && i < k * CX_TSSTAR_BARRELS_PER_K; i++) {
        char rel[64];
        snprintf(rel, sizeof(rel), "tsstar/b%d.ts", i);
        written = fprintf(f, "export * from './b%d';\n", i) >= 0 &&
                  th_write_file(TH_PATH(root, rel), "export * from './big';\n") == 0;
    }
    return fclose(f) == 0 && written ? 0 : -1;
}

/* Corpus shape #6: nested TypeScript barrels times names, both growing with k.
 * tsnest/index.ts star-exports every oI/index.ts, that one ../iI, and iI/index.ts
 * its impl.ts, which defines nestedFnI; app.ts imports all the names. A name is in
 * one of the nested barrels: something kept or asked for per name and barrel is
 * ~4 per doubling. */
static int cx_build_tsnest(const char *root, int k) {
    const int barrels = k * CX_TSNEST_PER_K;
    char path[1200];
    int n = snprintf(path, sizeof(path), "%s/tsnest/index.ts", root);
    if (n < 0 || (size_t)n >= sizeof(path) ||
        th_write_file(TH_PATH(root, "tsnest/index.ts"), "") != 0 ||
        th_write_file(TH_PATH(root, "tsnest/app.ts"), "") != 0)
        return -1;
    FILE *index = fopen(path, "w");
    snprintf(path, sizeof(path), "%s/tsnest/app.ts", root);
    FILE *app = fopen(path, "w");
    bool written = index && app;
    for (int i = 0; written && i < barrels; i++) {
        char rel[64];
        char body[128];
        snprintf(rel, sizeof(rel), "tsnest/o%d/index.ts", i);
        snprintf(body, sizeof(body), "export * from '../i%d';\n", i);
        written = th_write_file(TH_PATH(root, rel), body) == 0;
        snprintf(rel, sizeof(rel), "tsnest/i%d/index.ts", i);
        written = written && th_write_file(TH_PATH(root, rel), "export * from './impl';\n") == 0;
        snprintf(rel, sizeof(rel), "tsnest/i%d/impl.ts", i);
        snprintf(body, sizeof(body), "export function nestedFn%d(): number {\n  return %d;\n}\n", i,
                 i);
        written = written && th_write_file(TH_PATH(root, rel), body) == 0 &&
                  fprintf(index, "export * from './o%d';\n", i) >= 0 &&
                  fprintf(app,
                          "import { nestedFn%d } from './index';\n"
                          "export function useNested%d(): number {\n  return nestedFn%d();\n}\n",
                          i, i, i) >= 0;
    }
    if (index && fclose(index) != 0)
        written = false;
    if (app && fclose(app) != 0)
        written = false;
    return written ? 0 : -1;
}

/* ── Metrics ─────────────────────────────────────────────────────────── */

/* Per-pass timing capture: a TEE log sink parses `pass.timing` lines during a
 * run. Information for the report only — pass timings are wall-clock and never
 * gate (O9). */
enum { CX_MAX_PASSES = 48 };
typedef struct {
    char name[64];
    long ms;
} CxPassMs;
static CxPassMs g_cx_passes[CX_MAX_PASSES];
static _Atomic int g_cx_pass_count = 0;

static void cx_pass_sink(const char *line) {
    if (!line || !strstr(line, "pass.timing")) {
        return;
    }
    const char *pp = strstr(line, "pass=");
    const char *ee = strstr(line, "elapsed_ms=");
    if (!pp || !ee) {
        return;
    }
    int n = atomic_fetch_add_explicit(&g_cx_pass_count, 1, memory_order_relaxed);
    if (n >= CX_MAX_PASSES) {
        return;
    }
    size_t i = 0;
    pp += 5;
    while (pp[i] && pp[i] != ' ' && i < sizeof(g_cx_passes[n].name) - 1) {
        g_cx_passes[n].name[i] = pp[i];
        i++;
    }
    g_cx_passes[n].name[i] = '\0';
    g_cx_passes[n].ms = atol(ee + 11);
}

/* Fixture-provided infra corpora (tests/fixtures/complexity/<name>/), scoped
 * by their copy root: Kubernetes manifests with a kustomization (and a Flux
 * HelmRelease whose chartRef names an OCIRepository), a Go operator
 * (controller, API types with +groupName, an embedded CRD, a chart loader), a
 * shell deploy chain (composite CI action -> make -> scripts -> kubectl / helm
 * of the copy's own manifests and chart), and Terraform helm_releases (one of
 * a chart dir of the module, one of an external chart). An API
 * group/kind is one identity across a repository: copies declaring the same
 * one ARE joined (a CRD links to every package marking its group), so the
 * fixtures' CRDs use groups no copy's Go code declares -- the guard measures
 * accidental growth, not that by-design join. The container layer (Docker)
 * has Dockerfiles with stage ENV, an ENTRYPOINT script and a compose project
 * building two components of one repository; an image repository is one
 * identity too, so every copy's builds of it join one Image -- that join
 * must stay linear (the component split examines its edges). */
static const char *const CX_INFRA_DIRS[] = {"fx_Kubernetes", "fx_Go", "fx_Bash", "fx_HCL",
                                            "fx_Dockerfile"};
enum { CX_INFRA_COUNT = sizeof(CX_INFRA_DIRS) / sizeof(CX_INFRA_DIRS[0]) };

typedef struct {
    int nodes;
    int edges;
    int lang_nodes[CX_TEMPLATE_COUNT];
    int lang_edges[CX_TEMPLATE_COUNT];
    int swift_extension_calls;
    int swift_foreign_extension_calls;
    CxPassMs passes[CX_MAX_PASSES];
    int pass_count;
    uint64_t perfile_defs; /* Σ defs registered by per-file/overlay registry builds */
    uint64_t build_files;
    uint64_t filter_failed;
    uint64_t tail_lookups;
    uint64_t tail_candidates;
    uint64_t fallback_rows;
    uint64_t imp_nodes;       /* symbols scored by the importance pass */
    uint64_t imp_name_visits; /* same-name-group members visited by that pass */
    uint64_t k8s_candidates;  /* objects the K8s resolvers examined */
    uint64_t op_candidates;   /* Go types / dirs the operator pass examined */
    uint64_t sh_candidates;   /* paths / make rules the shell layer examined */
    uint64_t tf_candidates;   /* blocks the Terraform layer examined */
    uint64_t dk_hub_edges;    /* Image edges the component split examined */
    int infra_nodes[CX_INFRA_COUNT];
    int infra_edges[CX_INFRA_COUNT];
    uint64_t py_probes;
    uint64_t py_probe_visits;
    int pyext_files;
    int pyext_defs;
    int pyext_controls;
    uint64_t py_class_binds;
    uint64_t py_class_visits;
    uint64_t py_wildcards;
    uint64_t py_wildcard_visits;
    int pyrange_files;
    int pyrange_defs;
    int pyrange_classes;
    int pyrange_peer_classes;
    int pyrange_controls;
    uint64_t barrel_requests; /* (barrel, name) requests answered */
    uint64_t barrel_steps;    /* barrel walk work: states, index entries, edges */
    int tsbarrel_calls;       /* importer calls bound to the defining module */
    int tschain_calls;        /* chain importer calls bound to the bottom level */
    int tsstar_calls;         /* the importer's call bound to the starred module */
    int tsnest_calls;         /* the call of the last nested barrel's name bound */
    int errors;
    double wall_s;
} CxMetrics;

/* Count the importer calls that bound to the defining module tsbarrel/lib/mJ.ts. */
static bool cx_tsbarrel_population(cbm_store_t *store, const char *project, CxMetrics *out) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_label(store, project, "Function", &nodes, &count) != CBM_STORE_OK)
        return false;
    for (int i = 0; i < count; i++) {
        const cbm_node_t *caller = &nodes[i];
        int j = -1;
        if (!caller->name || sscanf(caller->name, "useBarrel%d", &j) != 1 || j < 0)
            continue;
        char want_name[64];
        char want_path[96];
        snprintf(want_name, sizeof(want_name), "barrelFn%d", j);
        snprintf(want_path, sizeof(want_path), "tsbarrel/lib/m%d.ts", j);
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_source_type(store, caller->id, "CALLS", &edges, &edge_count) !=
            CBM_STORE_OK)
            continue;
        for (int e = 0; e < edge_count; e++) {
            cbm_node_t target = {0};
            if (cbm_store_find_node_by_id(store, edges[e].target_id, &target) == CBM_STORE_OK &&
                target.name && target.file_path && strcmp(target.name, want_name) == 0 &&
                strcmp(target.file_path, want_path) == 0)
                out->tsbarrel_calls++;
            cbm_node_free_fields(&target);
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(nodes, count);
    return true;
}

/* Count the calls of the functions `caller_name` ("useChain%d") that bound to
 * `name` in the file `path`. */
static bool cx_calls_to(cbm_store_t *store, const char *project, const char *caller_name,
                        const char *name, const char *path, int *out) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_label(store, project, "Function", &nodes, &count) != CBM_STORE_OK)
        return false;
    for (int i = 0; i < count; i++) {
        const cbm_node_t *caller = &nodes[i];
        int j = -1;
        if (!caller->name || sscanf(caller->name, caller_name, &j) != 1 || j < 0)
            continue;
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_source_type(store, caller->id, "CALLS", &edges, &edge_count) !=
            CBM_STORE_OK)
            continue;
        for (int e = 0; e < edge_count; e++) {
            cbm_node_t target = {0};
            if (cbm_store_find_node_by_id(store, edges[e].target_id, &target) == CBM_STORE_OK &&
                target.name && target.file_path && strcmp(target.name, name) == 0 &&
                strcmp(target.file_path, path) == 0)
                (*out)++;
            cbm_node_free_fields(&target);
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(nodes, count);
    return true;
}

/* Count the intended corpus, then prove each use() kept its exact local LSP
 * call. Query errors are failures, never indistinguishable from zero rows. */
static bool cx_pyext_control(cbm_store_t *store, const char *project, const cbm_node_t *caller) {
    if (!caller->qualified_name || !caller->file_path)
        return false;
    const char *dot = strrchr(caller->qualified_name, '.');
    if (!dot || dot - caller->qualified_name > 1000)
        return false;
    char target_qn[1200];
    int n = snprintf(target_qn, sizeof(target_qn), "%.*s.cx_pyext_definition_0",
                     (int)(dot - caller->qualified_name), caller->qualified_name);
    if (n < 0 || (size_t)n >= sizeof(target_qn))
        return false;
    cbm_node_t target = {0};
    cbm_edge_t *edges = NULL;
    int count = 0;
    bool found = false;
    if (cbm_store_find_node_by_qn(store, project, target_qn, &target) == CBM_STORE_OK &&
        target.label && strcmp(target.label, "Function") == 0 && target.file_path &&
        strcmp(target.file_path, caller->file_path) == 0 &&
        cbm_store_find_edges_by_source_type(store, caller->id, "CALLS", &edges, &count) ==
            CBM_STORE_OK) {
        for (int i = 0; i < count; i++) {
            if (edges[i].target_id != target.id || !edges[i].properties_json)
                continue;
            /* an LSP resolution records an lsp_* strategy (lsp_direct here) */
            yyjson_doc *doc =
                yyjson_read(edges[i].properties_json, strlen(edges[i].properties_json), 0);
            const char *strategy =
                doc ? yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "strategy")) : NULL;
            found = found || (strategy && strncmp(strategy, "lsp_", 4) == 0);
            yyjson_doc_free(doc);
        }
    }
    cbm_store_free_edges(edges, count);
    cbm_node_free_fields(&target);
    return found;
}

static bool cx_pyext_population(cbm_store_t *store, const char *project, CxMetrics *out) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    bool ok = cbm_store_find_nodes_by_label(store, project, "File", &nodes, &count) == CBM_STORE_OK;
    for (int i = 0; ok && i < count; i++) {
        if (nodes[i].file_path && strncmp(nodes[i].file_path, "pyext/", 6) == 0)
            out->pyext_files++;
    }
    cbm_store_free_nodes(nodes, count);
    nodes = NULL;
    count = 0;
    ok = ok &&
         cbm_store_find_nodes_by_label(store, project, "Function", &nodes, &count) == CBM_STORE_OK;
    for (int i = 0; ok && i < count; i++) {
        const cbm_node_t *node = &nodes[i];
        if (!node->file_path || strncmp(node->file_path, "pyext/", 6) != 0 || !node->name)
            continue;
        static const char definition_prefix[] = "cx_pyext_definition_";
        if (strncmp(node->name, definition_prefix, sizeof(definition_prefix) - 1) == 0)
            out->pyext_defs++;
        if (strcmp(node->name, "cx_pyext_use") == 0 && cx_pyext_control(store, project, node))
            out->pyext_controls++;
    }
    cbm_store_free_nodes(nodes, count);
    return ok;
}

/* Each package has many registered direct members; other packages are decoys.
 * Wildcards precede definitions so the fixture retains explicit LSP positives.
 * Exact invalidation-order negatives live in test_py_lsp.c. */
enum { CX_PYRANGE_FILES_PER_K = 20, CX_PYRANGE_DEFS = 40, CX_PYRANGE_WILDCARDS = 4 };

static int cx_build_pyrange(const char *root, int k) {
    for (int m = 0; m < k; m++) {
        for (int j = 0; j < CX_PYRANGE_FILES_PER_K; j++) {
            char dir[1024], path[1200];
            int dn = snprintf(dir, sizeof(dir), "%s/pyrange/mod%d/p%d", root, m, j);
            if (dn < 0 || (size_t)dn >= sizeof(dir) || th_mkdir_p(dir) != 0)
                return -1;
            int pn = snprintf(path, sizeof(path), "%s/__init__.py", dir);
            if (pn < 0 || (size_t)pn >= sizeof(path))
                return -1;
            FILE *f = fopen(path, "w");
            if (!f)
                return -1;
            bool written = true;
            for (int w = 0; written && w < CX_PYRANGE_WILDCARDS; w++)
                written = fprintf(f, "from range_vendor_%d import *\n", w) >= 0;
            int peer = (j + 1) % CX_PYRANGE_FILES_PER_K;
            if (written)
                written = fprintf(f, "from pyrange.mod%d.p%d import Peer_%d_%d\n\n", m, peer, m,
                                  peer) >= 0;
            for (int d = 0; written && d < CX_PYRANGE_DEFS; d++) {
                written = fprintf(f,
                                  "def cx_pyrange_definition_%d(x):\n    return x + %d\n\n"
                                  "class RangeClass_%d:\n    def value(self):\n"
                                  "        return %d\n\n",
                                  d, d, d, d) >= 0;
            }
            if (written)
                written = fprintf(f,
                                  "class Peer_%d_%d:\n    def remote_%d_%d(self):\n"
                                  "        return %d\n\n"
                                  "def cx_pyrange_use():\n    obj = RangeClass_0()\n"
                                  "    peer = Peer_%d_%d()\n"
                                  "    return (cx_pyrange_definition_0(1) + obj.value()\n"
                                  "            + peer.remote_%d_%d())\n",
                                  m, j, m, j, j, m, peer, m, peer) >= 0;
            int closed = fclose(f);
            if (!written || closed != 0)
                return -1;
        }
    }
    return 0;
}

static bool cx_pyrange_exact_control(cbm_store_t *store, const char *project,
                                     const cbm_node_t *caller, const char *qn,
                                     const char *target_file, const char *label) {
    if (!caller->qualified_name || !caller->file_path || !caller->label ||
        strcmp(caller->label, "Function") != 0)
        return false;
    cbm_node_t target = {0};
    cbm_edge_t *edges = NULL;
    int count = 0, exact = 0;
    bool ok = cbm_store_find_node_by_qn(store, project, qn, &target) == CBM_STORE_OK &&
              target.qualified_name && strcmp(target.qualified_name, qn) == 0 && target.label &&
              strcmp(target.label, label) == 0 && target.file_path &&
              strcmp(target.file_path, target_file) == 0 &&
              cbm_store_find_edges_by_source_type(store, caller->id, "CALLS", &edges, &count) ==
                  CBM_STORE_OK;
    for (int i = 0; ok && i < count; i++) {
        if (edges[i].target_id != target.id)
            continue;
        yyjson_doc *doc =
            edges[i].properties_json
                ? yyjson_read(edges[i].properties_json, strlen(edges[i].properties_json), 0)
                : NULL;
        /* an LSP resolution records an lsp_* strategy */
        const char *strategy =
            doc ? yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "strategy")) : NULL;
        if (strategy && strncmp(strategy, "lsp_", 4) == 0)
            exact++;
        yyjson_doc_free(doc);
    }
    cbm_store_free_edges(edges, count);
    cbm_node_free_fields(&target);
    return ok && exact == 1;
}

/* A remote method has no declaration in the importer/raw file registry. Its
 * source=lsp edge proves that cross-file registry evidence reached resolution. */
static bool cx_pyrange_controls(cbm_store_t *store, const char *project, const cbm_node_t *caller) {
    if (!caller->qualified_name || !caller->file_path)
        return false;
    const char *dot = strrchr(caller->qualified_name, '.');
    if (!dot || dot - caller->qualified_name > 1000)
        return false;
    char module[1200], qn[1400];
    int n = snprintf(module, sizeof(module), "%.*s", (int)(dot - caller->qualified_name),
                     caller->qualified_name);
    if (n < 0 || (size_t)n >= sizeof(module))
        return false;
    n = snprintf(qn, sizeof(qn), "%s.cx_pyrange_definition_0", module);
    bool function =
        n >= 0 && (size_t)n < sizeof(qn) &&
        cx_pyrange_exact_control(store, project, caller, qn, caller->file_path, "Function");
    n = snprintf(qn, sizeof(qn), "%s.RangeClass_0.value", module);
    bool method = n >= 0 && (size_t)n < sizeof(qn) &&
                  cx_pyrange_exact_control(store, project, caller, qn, caller->file_path, "Method");
    int m = -1, j = -1;
    if (sscanf(caller->file_path, "pyrange/mod%d/p%d/__init__.py", &m, &j) != 2 || m < 0 || j < 0 ||
        j >= CX_PYRANGE_FILES_PER_K)
        return false;
    char path[1200], slot_name[64];
    n = snprintf(path, sizeof(path), "pyrange/mod%d/p%d/__init__.py", m, j);
    if (n < 0 || (size_t)n >= sizeof(path) || strcmp(path, caller->file_path) != 0)
        return false;
    n = snprintf(slot_name, sizeof(slot_name), "p%d", j);
    char *slot = strrchr(module, '.');
    if (n < 0 || (size_t)n >= sizeof(slot_name) || !slot || strcmp(slot + 1, slot_name) != 0)
        return false;
    *slot = '\0';
    int peer = (j + 1) % CX_PYRANGE_FILES_PER_K;
    n = snprintf(qn, sizeof(qn), "%s.p%d.Peer_%d_%d.remote_%d_%d", module, peer, m, peer, m, peer);
    int pn = snprintf(path, sizeof(path), "pyrange/mod%d/p%d/__init__.py", m, peer);
    bool remote = n >= 0 && (size_t)n < sizeof(qn) && pn >= 0 && (size_t)pn < sizeof(path) &&
                  strcmp(path, caller->file_path) != 0 &&
                  cx_pyrange_exact_control(store, project, caller, qn, path, "Method");
    return function && method && remote;
}

static bool cx_pyrange_population(cbm_store_t *store, const char *project, CxMetrics *out) {
    static const char *const labels[] = {"File", "Function", "Class"};
    bool ok = true;
    for (int l = 0; l < 3; l++) {
        cbm_node_t *nodes = NULL;
        int count = 0;
        bool queried = cbm_store_find_nodes_by_label(store, project, labels[l], &nodes, &count) ==
                       CBM_STORE_OK;
        ok = queried && ok;
        for (int i = 0; queried && i < count; i++) {
            const cbm_node_t *node = &nodes[i];
            if (!node->file_path || strncmp(node->file_path, "pyrange/", 8) != 0)
                continue;
            if (l == 0)
                out->pyrange_files++;
            if (l == 1 && node->name) {
                static const char def_prefix[] = "cx_pyrange_definition_";
                if (strncmp(node->name, def_prefix, sizeof(def_prefix) - 1) == 0)
                    out->pyrange_defs++;
                if (strcmp(node->name, "cx_pyrange_use") == 0 &&
                    cx_pyrange_controls(store, project, node))
                    out->pyrange_controls++;
            }
            if (l == 2 && node->name && strncmp(node->name, "RangeClass_", 11) == 0)
                out->pyrange_classes++;
            if (l == 2 && node->name && strncmp(node->name, "Peer_", 5) == 0)
                out->pyrange_peer_classes++;
        }
        cbm_store_free_nodes(nodes, count);
    }
    return ok;
}

static double cx_now_s(void) {
    struct timespec ts;
    cbm_profile_now(&ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* Positive extension edges keep the scaling guard from passing by dropping calls. */
static bool cx_swift_extension_population(cbm_store_t *store, const char *project, CxMetrics *out) {
    cbm_node_t *callers = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_name(store, project, "extensionCaller", &callers, &count) !=
        CBM_STORE_OK)
        return false;
    bool ok = true;
    for (int i = 0; i < count; i++) {
        const cbm_node_t *caller = &callers[i];
        if (!caller->file_path || strncmp(caller->file_path, "fx_Swift/", 9) != 0)
            continue;
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_source_type(store, caller->id, "CALLS", &edges, &edge_count) !=
            CBM_STORE_OK) {
            ok = false;
            continue;
        }
        const char *slash = strrchr(caller->file_path, '/');
        size_t directory = slash ? (size_t)(slash - caller->file_path + 1) : 0;
        for (int j = 0; j < edge_count; j++) {
            cbm_node_t target = {0};
            if (cbm_store_find_node_by_id(store, edges[j].target_id, &target) != CBM_STORE_OK) {
                ok = false;
                continue;
            }
            if (target.file_path && strstr(target.file_path, "/Extensions.swift")) {
                out->swift_extension_calls++;
                if (strncmp(caller->file_path, target.file_path, directory) != 0)
                    out->swift_foreign_extension_calls++;
            }
            cbm_node_free_fields(&target);
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(callers, count);
    return ok;
}

static int cx_run(const char *root, const char *db_path, CxMetrics *out, bool pyext, bool pyrange,
                  bool tsbarrel, bool tschain, bool tsstar, bool tsnest) {
    memset(out, 0, sizeof(*out));
    uint64_t br0;
    uint64_t bs0;
    cbm_pxc_ts_barrel_stats(&br0, &bs0);

    uint64_t d0;
    uint64_t b0;
    uint64_t f0;
    uint64_t x0;
    cbm_pxc_filter_stats(&d0, &b0, &f0, &x0);
    uint64_t tl0 = atomic_load_explicit(&g_lsp_tail_lookups, memory_order_relaxed);
    uint64_t tc0 = atomic_load_explicit(&g_lsp_tail_candidates, memory_order_relaxed);
    uint64_t fb0 = cbm_pp_lsp_linear_fallback_rows();
    uint64_t in0 = atomic_load_explicit(&g_importance_nodes, memory_order_relaxed);
    uint64_t iv0 = atomic_load_explicit(&g_importance_name_visits, memory_order_relaxed);
    uint64_t kc0 = atomic_load_explicit(&g_k8s_candidates, memory_order_relaxed);
    uint64_t oc0 = atomic_load_explicit(&g_op_candidates, memory_order_relaxed);
    uint64_t sc0 = atomic_load_explicit(&g_sh_candidates, memory_order_relaxed);
    uint64_t fc0 = atomic_load_explicit(&g_tf_candidates, memory_order_relaxed);
    uint64_t dh0 = atomic_load_explicit(&g_dk_hub_edges, memory_order_relaxed);
    uint64_t pp0 = atomic_load_explicit(&cbm_py_submodule_probes, memory_order_relaxed);
    uint64_t pv0 = atomic_load_explicit(&cbm_py_submodule_probe_visits, memory_order_relaxed);
    uint64_t pc0 = atomic_load_explicit(&cbm_py_module_class_binds, memory_order_relaxed);
    uint64_t pcv0 = atomic_load_explicit(&cbm_py_module_class_bind_visits, memory_order_relaxed);
    uint64_t pw0 = atomic_load_explicit(&cbm_py_wildcard_invalidations, memory_order_relaxed);
    uint64_t pwv0 =
        atomic_load_explicit(&cbm_py_wildcard_invalidation_visits, memory_order_relaxed);

    atomic_store_explicit(&g_cx_pass_count, 0, memory_order_relaxed);
    cbm_log_set_sink_ex(cx_pass_sink, CBM_LOG_SINK_TEE);

    double t0 = cx_now_s();
    cbm_pipeline_t *p = cbm_pipeline_new(root, db_path, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    int rc = cbm_pipeline_run(p);
    out->wall_s = cx_now_s() - t0;
    cbm_pipeline_get_file_errors(p, NULL, &out->errors);
    cbm_log_set_sink(NULL);
    int captured = atomic_load_explicit(&g_cx_pass_count, memory_order_relaxed);
    out->pass_count = captured < CX_MAX_PASSES ? captured : CX_MAX_PASSES;
    memcpy(out->passes, g_cx_passes, (size_t)out->pass_count * sizeof(CxPassMs));

    char project[512];
    snprintf(project, sizeof(project), "%s", cbm_pipeline_project_name(p));
    cbm_pipeline_free(p);
    if (rc != 0) {
        return rc;
    }

    uint64_t d1;
    uint64_t b1;
    uint64_t f1;
    uint64_t x1;
    cbm_pxc_filter_stats(&d1, &b1, &f1, &x1);
    out->perfile_defs = d1 - d0;
    out->build_files = b1 - b0;
    out->filter_failed = x1 - x0;
    out->tail_lookups = atomic_load_explicit(&g_lsp_tail_lookups, memory_order_relaxed) - tl0;
    out->tail_candidates = atomic_load_explicit(&g_lsp_tail_candidates, memory_order_relaxed) - tc0;
    out->fallback_rows = cbm_pp_lsp_linear_fallback_rows() - fb0;
    out->imp_nodes = atomic_load_explicit(&g_importance_nodes, memory_order_relaxed) - in0;
    out->imp_name_visits =
        atomic_load_explicit(&g_importance_name_visits, memory_order_relaxed) - iv0;
    out->k8s_candidates = atomic_load_explicit(&g_k8s_candidates, memory_order_relaxed) - kc0;
    out->op_candidates = atomic_load_explicit(&g_op_candidates, memory_order_relaxed) - oc0;
    out->sh_candidates = atomic_load_explicit(&g_sh_candidates, memory_order_relaxed) - sc0;
    out->tf_candidates = atomic_load_explicit(&g_tf_candidates, memory_order_relaxed) - fc0;
    out->dk_hub_edges = atomic_load_explicit(&g_dk_hub_edges, memory_order_relaxed) - dh0;

    uint64_t br1;
    uint64_t bs1;
    cbm_pxc_ts_barrel_stats(&br1, &bs1);
    out->barrel_requests = br1 - br0;
    out->barrel_steps = bs1 - bs0;
    out->py_probes = atomic_load_explicit(&cbm_py_submodule_probes, memory_order_relaxed) - pp0;
    out->py_probe_visits =
        atomic_load_explicit(&cbm_py_submodule_probe_visits, memory_order_relaxed) - pv0;

    cbm_store_t *s = cbm_store_open_path(db_path);
    if (!s) {
        return -1;
    }
    out->nodes = cbm_store_count_nodes(s, project);
    out->edges = cbm_store_count_edges(s, project);
    for (int t = 0; t < CX_TEMPLATE_COUNT; t++) {
        out->lang_nodes[t] = cbm_store_count_nodes_scoped(s, project, CX_TEMPLATES[t].dirname);
        out->lang_edges[t] = cbm_store_count_edges_scoped(s, project, CX_TEMPLATES[t].dirname);
    }
    for (int i = 0; i < CX_INFRA_COUNT; i++) {
        out->infra_nodes[i] = cbm_store_count_nodes_scoped(s, project, CX_INFRA_DIRS[i]);
        out->infra_edges[i] = cbm_store_count_edges_scoped(s, project, CX_INFRA_DIRS[i]);
    }
    out->py_class_binds =
        atomic_load_explicit(&cbm_py_module_class_binds, memory_order_relaxed) - pc0;
    out->py_class_visits =
        atomic_load_explicit(&cbm_py_module_class_bind_visits, memory_order_relaxed) - pcv0;
    out->py_wildcards =
        atomic_load_explicit(&cbm_py_wildcard_invalidations, memory_order_relaxed) - pw0;
    out->py_wildcard_visits =
        atomic_load_explicit(&cbm_py_wildcard_invalidation_visits, memory_order_relaxed) - pwv0;
    bool extra_ok = cx_swift_extension_population(s, project, out) &&
                    (!pyext || cx_pyext_population(s, project, out)) &&
                    (!pyrange || cx_pyrange_population(s, project, out)) &&
                    (!tsbarrel || cx_tsbarrel_population(s, project, out)) &&
                    (!tschain || cx_calls_to(s, project, "useChain%d", "baseFn",
                                             "tschain/l0/base.ts", &out->tschain_calls)) &&
                    (!tsstar || cx_calls_to(s, project, "useStarred%d", "starredFn0",
                                            "tsstar/big.ts", &out->tsstar_calls)) &&
                    (!tsnest || cx_calls_to(s, project, "useNested%d", "nestedFn7",
                                            "tsnest/i7/impl.ts", &out->tsnest_calls));
    cbm_store_close(s);
    return extra_ok ? 0 : -1;
}

static double cx_ratio(double num, double den) {
    return den > 0.0 ? num / den : 0.0;
}

typedef int (*CxCorpusBuilder)(const char *root, int k);

static int cx_remove_corpus(const char *root) {
    int rc = th_rmtree(root);
    if (rc != 0) {
        fprintf(stderr, "  [complexity] WARN: could not remove temp corpus %s\n", root);
    }
    return rc;
}

/* Build one corpus shape at k and 2k in two fresh temp dirs, run the pipeline
 * on both, and remove both dirs before returning — on success and on every
 * failure path. Only the metrics outlive the call; the corpora used to stay
 * behind in the temp root, four per suite run. Only dirs this call created
 * are removed (the temp root is shared with concurrent runs). */
static int cx_measure(CxCorpusBuilder build, const char *prefix_a, const char *prefix_b,
                      CxMetrics *out_a, CxMetrics *out_b) {
    const char *tmp = cbm_tmpdir();
    char root_a[512];
    char root_b[512];
    int na = snprintf(root_a, sizeof(root_a), "%s/%s_XXXXXX", tmp, prefix_a);
    int nb = snprintf(root_b, sizeof(root_b), "%s/%s_XXXXXX", tmp, prefix_b);
    if (na < 0 || (size_t)na >= sizeof(root_a) || nb < 0 || (size_t)nb >= sizeof(root_b))
        return -1;
    bool made_a = cbm_mkdtemp(root_a) != NULL;
    bool made_b = made_a && cbm_mkdtemp(root_b) != NULL;
    int rc = -1;
    if (made_b && build(root_a, CX_K_BASE) == 0 && build(root_b, CX_K_BASE * 2) == 0) {
        char db_a[600];
        char db_b[600];
        int da = snprintf(db_a, sizeof(db_a), "%s/cx.db", root_a);
        int db = snprintf(db_b, sizeof(db_b), "%s/cx.db", root_b);
        bool paths = da >= 0 && (size_t)da < sizeof(db_a) && db >= 0 && (size_t)db < sizeof(db_b);
        bool pyext = build == cx_build_pyext;
        bool pyrange = build == cx_build_pyrange;
        bool tsbarrel = build == cx_build_tsbarrel;
        bool tschain = build == cx_build_tschain;
        bool tsstar = build == cx_build_tsstar;
        bool tsnest = build == cx_build_tsnest;
        if (paths &&
            cx_run(root_a, db_a, out_a, pyext, pyrange, tsbarrel, tschain, tsstar, tsnest) == 0 &&
            cx_run(root_b, db_b, out_b, pyext, pyrange, tsbarrel, tschain, tsstar, tsnest) == 0) {
            rc = 0;
        }
    }
    if (made_b && cx_remove_corpus(root_b) != 0 && build == cx_build_pyrange)
        rc = -1;
    if (made_a && cx_remove_corpus(root_a) != 0 && build == cx_build_pyrange)
        rc = -1;
    return rc;
}

/* Shared across the suite so the report test reuses the measured pair instead
 * of paying two more pipeline runs. */
static CxMetrics g_cx_base;
static CxMetrics g_cx_doubled;
static bool g_cx_measured = false;

static int cx_measure_pair(void) {
    if (g_cx_measured) {
        return 0;
    }
    if (cx_measure(cx_build_corpus, "cbm_cx_base", "cbm_cx_dbl", &g_cx_base, &g_cx_doubled) != 0) {
        return -1;
    }
    g_cx_measured = true;
    return 0;
}

/* ── Tests ───────────────────────────────────────────────────────────── */

/* The flagship gate. Independent module copies ⇒ every extensive quantity must
 * scale linearly in the copy count. A files×corpus coupling shows up as a
 * ratio near 4 on the counter that sums per-file work. */
TEST(complexity_replicated_modules_scale_linearly) {
    if (cx_measure_pair() != 0) {
        FAIL("failed to build/run the complexity corpus pair");
    }
    const CxMetrics *a = &g_cx_base;
    const CxMetrics *b = &g_cx_doubled;

    /* Sanity: the corpus is real. */
    ASSERT_GT(a->nodes, 50);
    ASSERT_GT(a->edges, 20);

    double node_r = cx_ratio(b->nodes, a->nodes);
    double edge_r = cx_ratio(b->edges, a->edges);
    printf("    nodes %d -> %d (ratio %.2f)  edges %d -> %d (ratio %.2f)\n", a->nodes, b->nodes,
           node_r, a->edges, b->edges, edge_r);
    ASSERT_TRUE(node_r >= CX_RATIO_LO && node_r <= CX_RATIO_HI);
    ASSERT_TRUE(edge_r >= CX_RATIO_LO && edge_r <= CX_RATIO_HI);

    ASSERT_EQ(a->swift_extension_calls, CX_K_BASE * 2);
    ASSERT_EQ(b->swift_extension_calls, CX_K_BASE * 4);
    ASSERT_EQ(a->swift_foreign_extension_calls, 0);
    ASSERT_EQ(b->swift_foreign_extension_calls, 0);

    /* Per-language linearity, from the same run pair (scoped by subtree). If
     * scoped counting returns 0 for the base run the scope semantics changed —
     * surface that rather than silently skipping. */
    for (int t = 0; t < CX_TEMPLATE_COUNT; t++) {
        ASSERT_GT(a->lang_nodes[t], 0);
        double lr = cx_ratio(b->lang_nodes[t], a->lang_nodes[t]);
        printf("    %-8s nodes %d -> %d (ratio %.2f)\n", CX_TEMPLATES[t].dirname, a->lang_nodes[t],
               b->lang_nodes[t], lr);
        ASSERT_TRUE(lr >= CX_RATIO_LO && lr <= CX_RATIO_HI);
    }
    PASS();
}

/* The infra resolvers (K8s references / selectors / CRDs / chartRefs, the Go
 * operator's controller kinds, CRD types and loaded charts, the shell layer's
 * manifest dirs and make rules, Terraform's helm_release blocks) examine
 * candidates by name. Independent
 * copies share every name, so a candidate set that is not scoped to the
 * bundle / package / module grows with the copy count: the examined count
 * goes ~4x per doubling while the edges stay ~2x. Both are gated, on the
 * fixture corpora's own subtrees, and neither may be vacuous. */
TEST(complexity_infra_resolution_is_linear) {
    if (cx_measure_pair() != 0) {
        FAIL("failed to build/run the complexity corpus pair");
    }
    const CxMetrics *a = &g_cx_base;
    const CxMetrics *b = &g_cx_doubled;
    printf("    k8s_candidates %llu -> %llu  op_candidates %llu -> %llu\n",
           (unsigned long long)a->k8s_candidates, (unsigned long long)b->k8s_candidates,
           (unsigned long long)a->op_candidates, (unsigned long long)b->op_candidates);
    ASSERT_GT((long long)a->k8s_candidates, 0);
    ASSERT_GT((long long)a->op_candidates, 0);
    double kr = cx_ratio((double)b->k8s_candidates, (double)a->k8s_candidates);
    double orr = cx_ratio((double)b->op_candidates, (double)a->op_candidates);
    printf("    k8s_candidates ratio %.2f  op_candidates ratio %.2f\n", kr, orr);
    ASSERT_TRUE(kr >= CX_RATIO_LO && kr <= CX_RATIO_HI);
    ASSERT_TRUE(orr >= CX_RATIO_LO && orr <= CX_RATIO_HI);
    printf("    sh_candidates %llu -> %llu  tf_candidates %llu -> %llu\n",
           (unsigned long long)a->sh_candidates, (unsigned long long)b->sh_candidates,
           (unsigned long long)a->tf_candidates, (unsigned long long)b->tf_candidates);
    ASSERT_GT((long long)a->sh_candidates, 0);
    ASSERT_GT((long long)a->tf_candidates, 0);
    double sr = cx_ratio((double)b->sh_candidates, (double)a->sh_candidates);
    double fr = cx_ratio((double)b->tf_candidates, (double)a->tf_candidates);
    printf("    sh_candidates ratio %.2f  tf_candidates ratio %.2f\n", sr, fr);
    ASSERT_TRUE(sr >= CX_RATIO_LO && sr <= CX_RATIO_HI);
    ASSERT_TRUE(fr >= CX_RATIO_LO && fr <= CX_RATIO_HI);
    printf("    dk_hub_edges %llu -> %llu\n", (unsigned long long)a->dk_hub_edges,
           (unsigned long long)b->dk_hub_edges);
    ASSERT_GT((long long)a->dk_hub_edges, 0);
    double dr = cx_ratio((double)b->dk_hub_edges, (double)a->dk_hub_edges);
    printf("    dk_hub_edges ratio %.2f\n", dr);
    ASSERT_TRUE(dr >= CX_RATIO_LO && dr <= CX_RATIO_HI);
    for (int i = 0; i < CX_INFRA_COUNT; i++) {
        ASSERT_GT(a->infra_nodes[i], 0);
        ASSERT_GT(a->infra_edges[i], 0);
        double nr = cx_ratio(b->infra_nodes[i], a->infra_nodes[i]);
        double er = cx_ratio(b->infra_edges[i], a->infra_edges[i]);
        printf("    %-14s nodes %d -> %d (%.2f)  edges %d -> %d (%.2f)\n", CX_INFRA_DIRS[i],
               a->infra_nodes[i], b->infra_nodes[i], nr, a->infra_edges[i], b->infra_edges[i], er);
        ASSERT_TRUE(nr >= CX_RATIO_LO && nr <= CX_RATIO_HI);
        ASSERT_TRUE(er >= CX_RATIO_LO && er <= CX_RATIO_HI);
    }
    PASS();
}

/* Σ per-file registry work must be linear in independent copies. This is the
 * counter that measured ~4x/doubling on the v0.10.x Java path (defs_per_file
 * tracked defs_total — #1669). Guarded against vacuous passes: the base run
 * must have produced real registry work, so an accidental zeroing of the
 * counter fails loudly instead of green-washing the gate. */
TEST(complexity_perfile_registry_work_is_linear) {
    if (cx_measure_pair() != 0) {
        FAIL("failed to build/run the complexity corpus pair");
    }
    const CxMetrics *a = &g_cx_base;
    const CxMetrics *b = &g_cx_doubled;

    printf("    perfile_defs %llu -> %llu  build_files %llu -> %llu  filter_failed %llu\n",
           (unsigned long long)a->perfile_defs, (unsigned long long)b->perfile_defs,
           (unsigned long long)a->build_files, (unsigned long long)b->build_files,
           (unsigned long long)(a->filter_failed + b->filter_failed));

    /* Non-vacuous: the corpus includes languages that register per-file defs
     * (Java at minimum). If this is ever 0 the counter wiring broke — that is
     * a test defect to fix, not a pass. */
    ASSERT_GT((long long)a->perfile_defs, (long long)CX_MIN_BASE_WORK);

    double defs_r = cx_ratio((double)b->perfile_defs, (double)a->perfile_defs);
    printf("    perfile_defs ratio %.2f (linear ~2, files x corpus ~4)\n", defs_r);
    ASSERT_TRUE(defs_r <= CX_RATIO_HI);

    /* Recorded, deliberately NOT gated (the O10 note): tail_candidates and
     * fallback_rows are legitimately superlinear under replication TODAY —
     * same-short-name candidate sets grow with the copy count by design of
     * the current tail scan. Both measured ~1 ns/unit (#1669: indexing the
     * scan away cut 242M visits for 0% wall). Gate them only after those
     * scans are bounded; until then they are trend data for the report. */
    printf("    [info] tail_lookups %llu -> %llu  tail_candidates %llu -> %llu  fallback_rows "
           "%llu -> %llu\n",
           (unsigned long long)a->tail_lookups, (unsigned long long)b->tail_lookups,
           (unsigned long long)a->tail_candidates, (unsigned long long)b->tail_candidates,
           (unsigned long long)a->fallback_rows, (unsigned long long)b->fallback_rows);
    PASS();
}

static CxMetrics g_cx_big_base;
static CxMetrics g_cx_big_doubled;
static bool g_cx_big_measured = false;

static int cx_measure_bigpkg_pair(void) {
    if (g_cx_big_measured) {
        return 0;
    }
    if (cx_measure(cx_build_bigpkg, "cbm_cxbig_a", "cbm_cxbig_b", &g_cx_big_base,
                   &g_cx_big_doubled) != 0) {
        return -1;
    }
    g_cx_big_measured = true;
    return 0;
}

/* One growing package instead of independent modules. Nodes and edges must
 * still be linear in file count — and so must Σ per-file registry work: a
 * build scoped to the file's MODULE or NAMESPACE pays package-size per file
 * and lands at ratio ~4 here. Only a per-FILE-scoped build stays at ~2. This
 * is the exact #1669 growth pattern (per-file work tracking corpus share). */
TEST(complexity_shared_package_growth_stays_linear) {
    if (cx_measure_bigpkg_pair() != 0) {
        FAIL("failed to build/run the big-package corpus pair");
    }
    const CxMetrics *a = &g_cx_big_base;
    const CxMetrics *b = &g_cx_big_doubled;

    double node_r = cx_ratio(b->nodes, a->nodes);
    double edge_r = cx_ratio(b->edges, a->edges);
    printf("    nodes %d -> %d (ratio %.2f)  edges %d -> %d (ratio %.2f)\n", a->nodes, b->nodes,
           node_r, a->edges, b->edges, edge_r);
    ASSERT_GT(a->nodes, 30);
    ASSERT_TRUE(node_r >= CX_RATIO_LO && node_r <= CX_RATIO_HI);
    ASSERT_TRUE(edge_r >= CX_RATIO_LO && edge_r <= CX_RATIO_HI);

    printf("    perfile_defs %llu -> %llu (ratio %.2f; linear ~2, namespace/module-scoped ~4)\n",
           (unsigned long long)a->perfile_defs, (unsigned long long)b->perfile_defs,
           cx_ratio((double)b->perfile_defs, (double)a->perfile_defs));
    /* Non-vacuous floor (false-guard audit): the package produces real
     * registry work; zero means the counter wiring broke. */
    ASSERT_GT((long long)a->perfile_defs, (long long)CX_MIN_BASE_WORK);
    double defs_r = cx_ratio((double)b->perfile_defs, (double)a->perfile_defs);
    ASSERT_TRUE(defs_r <= CX_RATIO_HI);
    PASS();
}

/* One shared TS barrel that grows with k, imported through by importers that
 * grow with k (shape #3). Every importer must bind to its defining module, and
 * the barrel walk work must stay linear: answering each importer by scanning
 * the barrel's star lines would be ~4 per doubling. */
TEST(complexity_ts_shared_barrel_stays_linear) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    ASSERT_EQ(cx_measure(cx_build_tsbarrel, "cbm_cxbarrel_a", "cbm_cxbarrel_b", &a, &b), 0);
    const int modules = CX_K_BASE * CX_TSBARREL_MODULES_PER_K;
    /* both legs take the parallel driver (2 files per module + the barrel) */
    ASSERT_GT(2 * modules + 1, 50);
    printf("    barrel requests %llu -> %llu  steps %llu -> %llu  calls %d -> %d\n",
           (unsigned long long)a.barrel_requests, (unsigned long long)b.barrel_requests,
           (unsigned long long)a.barrel_steps, (unsigned long long)b.barrel_steps, a.tsbarrel_calls,
           b.tsbarrel_calls);
    /* Non-vacuous: every importer bound through the barrel, and the requests
     * were really answered by the registry. */
    ASSERT_EQ(a.tsbarrel_calls, modules);
    ASSERT_EQ(b.tsbarrel_calls, modules * 2);
    ASSERT_GTE(a.barrel_requests, (uint64_t)modules);
    ASSERT_GT((long long)a.barrel_steps, (long long)CX_MIN_BASE_WORK);
    double req_r = cx_ratio((double)b.barrel_requests, (double)a.barrel_requests);
    double steps_r = cx_ratio((double)b.barrel_steps, (double)a.barrel_steps);
    printf("    barrel requests ratio %.2f  steps ratio %.2f (linear ~2, importers x barrel ~4)\n",
           req_r, steps_r);
    ASSERT_TRUE(req_r >= CX_RATIO_LO && req_r <= CX_RATIO_HI);
    ASSERT_TRUE(steps_r >= CX_RATIO_LO && steps_r <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_ts_namespace_members_take_one_walk) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    ASSERT_EQ(cx_measure(cx_build_tsspaces, "cbm_cxspaces_a", "cbm_cxspaces_b", &a, &b), 0);
    double ratio = cx_ratio((double)b.barrel_steps, (double)a.barrel_steps);
    printf(
        "    namespace members: steps %llu -> %llu, ratio %.2f (linear ~2, imports x calls ~4)\n",
        (unsigned long long)a.barrel_steps, (unsigned long long)b.barrel_steps, ratio);
    /* every call is looked at, and no more than a few times */
    ASSERT_GTE(a.barrel_steps, (uint64_t)(CX_K_BASE * CX_TSSPACES_PER_K));
    ASSERT_TRUE(ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_ts_calls_on_imported_classes_look_imports_up_once) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    uint64_t w0 = cbm_registry_test_js_module_name_work();
    ASSERT_EQ(cx_measure(cx_build_tsclasses, "cbm_cxclasses_a", "cbm_cxclasses_b", &a, &b), 0);
    uint64_t work = cbm_registry_test_js_module_name_work() - w0;
    /* both legs: each import and each call once */
    uint64_t each = (uint64_t)3 * CX_K_BASE * CX_TSCLASSES_PER_K;
    printf("    imported classes: %llu looked at, %llu imports\n", (unsigned long long)work,
           (unsigned long long)each);
    ASSERT_GTE(work, each); /* the calls reach the rule */
    ASSERT_TRUE(work <= 3 * each);
    PASS();
}

/* One name with `n` definitions of its own and two object members, `n` names that
 * only members of two objects have, and `n` calls of each from another file. */
static int cx_build_tsmembers(const char *root, int n, int edit) {
    enum { LINE = 160 };
    size_t cap = (size_t)(n + 1) * 2 * LINE;
    char *big = malloc(cap);
    char *use = malloc(cap);
    size_t b = 0;
    size_t u = 0;
    bool ok = big && use;
    if (ok) {
        b += (size_t)snprintf(big, cap,
                              "export function next() {}\n"
                              "export const p = {next() {}};\nexport const q = {next() {}};\n");
        u += (size_t)snprintf(use, cap, "// %d\nimport {next, p} from './big';\n", edit);
    }
    for (int i = 0; ok && i < n; i++) {
        b += (size_t)snprintf(
            big + b, cap - b,
            "export function scope%d() { const next = () => %d; }\n"
            "export const a%d = {spin%d() {}}; export const b%d = {spin%d() {}};\n",
            i, i, i, i, i, i);
        u += (size_t)snprintf(use + u, cap - u, "next(%d);\nspin%d(%d);\n", i, i, i);
    }
    ok = ok && th_write_file(TH_PATH(root, "big.ts"), big) == 0 &&
         th_write_file(TH_PATH(root, "use.ts"), use) == 0;
    free(big);
    free(use);
    return ok ? 0 : -1;
}

/* The work that shared member names take in a full index and in the update of the
 * calling file, for `n` definitions and `n` calls. */
static int cx_tsmembers_work(int n, uint64_t *full, uint64_t *update) {
    char root[512];
    char db[600];
    snprintf(root, sizeof(root), "%s/cbm_cxmembers_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(root)) {
        return -1;
    }
    snprintf(db, sizeof(db), "%s/cx.db", root);
    uint64_t *out[] = {full, update};
    int rc = 0;
    for (int edit = 0; rc == 0 && edit < 2; edit++) {
        uint64_t w0 = cbm_registry_test_shared_member_work() + cbm_js_callback_test_work();
        rc = cx_build_tsmembers(root, n, edit);
        cbm_pipeline_t *p = rc == 0 ? cbm_pipeline_new(root, db, CBM_MODE_FULL) : NULL;
        rc = p ? cbm_pipeline_run(p) : -1;
        cbm_pipeline_free(p);
        *out[edit] = cbm_registry_test_shared_member_work() + cbm_js_callback_test_work() - w0;
    }
    bool updated =
        cbm_pipeline_incremental_test_last_route() == CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR;
    (void)cx_remove_corpus(root);
    return rc == 0 && updated ? 0 : -1;
}

TEST(complexity_ts_shared_member_names_stay_linear) {
    enum { N = 100 };
    uint64_t full[2];
    uint64_t update[2];
    ASSERT_EQ(cx_tsmembers_work(N, &full[0], &update[0]), 0);
    ASSERT_EQ(cx_tsmembers_work(2 * N, &full[1], &update[1]), 0);
    double full_r = cx_ratio((double)full[1], (double)full[0]);
    double update_r = cx_ratio((double)update[1], (double)update[0]);
    printf("    shared member names: full %llu -> %llu, update %llu -> %llu (ratios %.2f, %.2f)\n",
           (unsigned long long)full[0], (unsigned long long)full[1], (unsigned long long)update[0],
           (unsigned long long)update[1], full_r, update_r);
    /* every refused call asks, in both runs */
    ASSERT_GTE(full[0], (uint64_t)N);
    ASSERT_GTE(update[0], (uint64_t)N);
    ASSERT_TRUE(full_r >= CX_RATIO_LO && full_r <= CX_RATIO_HI);
    ASSERT_TRUE(update_r >= CX_RATIO_LO && update_r <= CX_RATIO_HI);
    PASS();
}

/* Typed object literals: `n` members or literals against `n` types, keys, sides or helpers.
 * Reading the types and matching the members are counted apart; both grow with the sum. */
typedef enum {
    CX_LIT_TYPES,    /* one literal, its type an intersection of n interfaces */
    CX_LIT_OMIT,     /* ... Omit with n keys of an interface with n methods */
    CX_LIT_PICK,     /* ... the same for Pick */
    CX_LIT_SIDES,    /* ... a union of n strings and one interface */
    CX_LIT_NESTED,   /* ... n times Omit around each other */
    CX_LIT_LITERALS, /* n literals with one member each of an interface with n methods */
    CX_LIT_BLOCKS,   /* n functions with a type and a literal of their own */
    CX_LIT_SHAPES
} cx_literal_shape_t;

static const char *const cx_literal_names[CX_LIT_SHAPES] = {
    "types",        "keys of Omit", "keys of Pick", "union sides",
    "nested Omits", "literals",     "functions"};

static int cx_build_tsliteral(const char *root, cx_literal_shape_t shape, int n) {
    size_t cap = ((size_t)n + 1) * 256;
    char *out = malloc(cap);
    if (!out) {
        return -1;
    }
    size_t at = 0;
#define CX_ADD(...) at += (size_t)snprintf(out + at, cap - at, __VA_ARGS__)
#define CX_EACH(...)              \
    for (int i = 0; i < n; i++) { \
        CX_ADD(__VA_ARGS__);      \
    }
    if (shape == CX_LIT_TYPES) {
        CX_EACH("interface T%d { m%d(): void }\n", i, i);
        CX_ADD("const a: T0");
        for (int i = 1; i < n; i++) {
            CX_ADD(" & T%d", i);
        }
    } else if (shape == CX_LIT_BLOCKS) {
        CX_EACH("function f%d() { interface T%d { m%d(): void } const a: T%d = { m%d() {} }; }\n",
                i, i, i, i, i);
    } else {
        CX_ADD("interface Big {\n");
        CX_EACH("  m%d(): void;\n", i);
        CX_ADD("}\n");
    }
    if (shape == CX_LIT_OMIT || shape == CX_LIT_PICK) {
        CX_ADD("const a: %s<Big, 'none'", shape == CX_LIT_OMIT ? "Omit" : "Pick");
        for (int i = 0; i < n; i += 2) {
            CX_ADD(" | 'm%d'", i);
        }
        CX_ADD(">");
    } else if (shape == CX_LIT_SIDES) {
        CX_ADD("const a: ");
        CX_EACH("'s%d' | ", i);
        CX_ADD("Big");
    } else if (shape == CX_LIT_NESTED) {
        CX_ADD("const a: ");
        CX_EACH("Omit<");
        CX_ADD("Big");
        CX_EACH(", 'x%d'>", i);
    } else if (shape == CX_LIT_LITERALS) {
        CX_EACH("const a%d: Big = { m%d() {} };\n", i, i);
    }
    if (shape != CX_LIT_LITERALS && shape != CX_LIT_BLOCKS) {
        CX_ADD(" = {\n");
        CX_EACH("  m%d() {},\n", i);
        CX_ADD("};\n");
    }
#undef CX_EACH
#undef CX_ADD
    int rc = at < cap ? th_write_file(TH_PATH(root, "literal.ts"), out) : -1;
    free(out);
    return rc;
}

/* The work of reading and of matching, and the OVERRIDE edges. */
static int cx_tsliteral_work(cx_literal_shape_t shape, int n, uint64_t work[2], int *edges) {
    char root[512];
    char db[600];
    snprintf(root, sizeof(root), "%s/cbm_cxliteral_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(root)) {
        return -1;
    }
    snprintf(db, sizeof(db), "%s/cx.db", root);
    int rc = cx_build_tsliteral(root, shape, n);
    cbm_pipeline_t *p = rc == 0 ? cbm_pipeline_new(root, db, CBM_MODE_FULL) : NULL;
    uint64_t read = cbm_ts_literal_test_work();
    uint64_t match = cbm_test_override_match_work();
    rc = p ? cbm_pipeline_run(p) : -1;
    work[0] = cbm_ts_literal_test_work() - read;
    work[1] = cbm_test_override_match_work() - match;
    cbm_store_t *s = rc == 0 ? cbm_store_open_path(db) : NULL;
    *edges = s ? cbm_store_count_edges_by_type(s, cbm_pipeline_project_name(p), "OVERRIDE") : -1;
    if (s) {
        cbm_store_close(s);
    }
    cbm_pipeline_free(p);
    (void)cx_remove_corpus(root);
    return rc;
}

TEST(complexity_ts_typed_literals_cost_the_sum) {
    enum { N = 200 };
    bool linear = true;
    for (int shape = 0; shape < CX_LIT_SHAPES; shape++) {
        uint64_t small[2] = {0};
        uint64_t large[2] = {0};
        int edges[2] = {0};
        ASSERT_EQ(cx_tsliteral_work((cx_literal_shape_t)shape, N, small, &edges[0]), 0);
        ASSERT_EQ(cx_tsliteral_work((cx_literal_shape_t)shape, 2 * N, large, &edges[1]), 0);
        double read = cx_ratio((double)large[0], (double)small[0]);
        double match = cx_ratio((double)large[1], (double)small[1]);
        printf("    typed literals, %s: read %llu (%.2f), match %llu (%.2f), %d edges\n",
               cx_literal_names[shape], (unsigned long long)small[0], read,
               (unsigned long long)small[1], match, edges[0]);
        /* Every member has its edge, but for the half that the keys take away. */
        int want = shape == CX_LIT_OMIT || shape == CX_LIT_PICK ? N / 2 : N;
        ASSERT_EQ(edges[0], want);
        ASSERT_EQ(edges[1], 2 * want);
        linear = linear && read <= CX_RATIO_HI && match >= CX_RATIO_LO && match <= CX_RATIO_HI;
        linear = linear && small[0] < (uint64_t)N * 20 && small[1] < (uint64_t)N * 20;
    }
    ASSERT_TRUE(linear);
    PASS();
}

TEST(complexity_ts_calls_on_a_default_client_look_imports_up_once) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    uint64_t w0 = cbm_registry_test_js_module_name_work();
    ASSERT_EQ(cx_measure(cx_build_tsclient, "cbm_cxclient_a", "cbm_cxclient_b", &a, &b), 0);
    uint64_t work = cbm_registry_test_js_module_name_work() - w0;
    uint64_t each = (uint64_t)3 * CX_K_BASE * CX_TSCLASSES_PER_K;
    printf("    default client: %llu looked at, %llu imports\n", (unsigned long long)work,
           (unsigned long long)each);
    ASSERT_GTE(work, each); /* the calls reach the rule */
    ASSERT_TRUE(work <= 3 * each);
    PASS();
}

/* A chain of TS barrels that grows with k, entered at every level (shape
 * #4). Every importer must bind to the definition at the bottom, and the walk
 * work must stay linear: each importer walking the levels below its own would
 * be ~4 per doubling. */
TEST(complexity_ts_barrel_chain_stays_linear) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    ASSERT_EQ(cx_measure(cx_build_tschain, "cbm_cxchain_a", "cbm_cxchain_b", &a, &b), 0);
    const int levels = CX_K_BASE * CX_TSCHAIN_LEVELS_PER_K;
    /* both legs take the parallel driver (2 files per level + base.ts) */
    ASSERT_GT(2 * levels + 1, 50);
    printf("    chain requests %llu -> %llu  steps %llu -> %llu  calls %d -> %d\n",
           (unsigned long long)a.barrel_requests, (unsigned long long)b.barrel_requests,
           (unsigned long long)a.barrel_steps, (unsigned long long)b.barrel_steps, a.tschain_calls,
           b.tschain_calls);
    /* Non-vacuous: every importer bound through the whole chain below it, and
     * the requests were really answered by the registry. */
    ASSERT_EQ(a.tschain_calls, levels);
    ASSERT_EQ(b.tschain_calls, levels * 2);
    ASSERT_GTE(a.barrel_requests, (uint64_t)levels);
    ASSERT_GT((long long)a.barrel_steps, (long long)CX_MIN_BASE_WORK);
    double req_r = cx_ratio((double)b.barrel_requests, (double)a.barrel_requests);
    double steps_r = cx_ratio((double)b.barrel_steps, (double)a.barrel_steps);
    printf("    chain requests ratio %.2f  steps ratio %.2f (linear ~2, levels x levels ~4)\n",
           req_r, steps_r);
    ASSERT_TRUE(req_r >= CX_RATIO_LO && req_r <= CX_RATIO_HI);
    ASSERT_TRUE(steps_r >= CX_RATIO_LO && steps_r <= CX_RATIO_HI);
    PASS();
}

/* Many TS barrels over one module, both growing with k (shape #5), and one
 * import. The walk visits every barrel and looks one name up in each; a copy of
 * the module's definitions per barrel would be ~4 per doubling. */
TEST(complexity_ts_barrels_share_a_star_target) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    ASSERT_EQ(cx_measure(cx_build_tsstar, "cbm_cxstar_a", "cbm_cxstar_b", &a, &b), 0);
    const int barrels = CX_K_BASE * CX_TSSTAR_BARRELS_PER_K;
    ASSERT_GT(barrels, 50); /* both legs take the parallel driver */
    double steps_r = cx_ratio((double)b.barrel_steps, (double)a.barrel_steps);
    printf("    starred steps %llu -> %llu  ratio %.2f (linear ~2, definitions x barrels ~4)\n",
           (unsigned long long)a.barrel_steps, (unsigned long long)b.barrel_steps, steps_r);
    /* Non-vacuous: the call bound through every barrel, and each was visited. */
    ASSERT_EQ(a.tsstar_calls, 1);
    ASSERT_EQ(b.tsstar_calls, 1);
    ASSERT_GTE(a.barrel_steps, (uint64_t)barrels);
    ASSERT_TRUE(steps_r >= CX_RATIO_LO && steps_r <= CX_RATIO_HI);
    PASS();
}

/* Nested TS barrels times names, both growing with k (shape #6). Every name is
 * asked of the index above all barrels, and only one of them has it: the work
 * follows the names and the barrels, not their product. */
TEST(complexity_ts_nested_barrels_times_names_stay_linear) {
    CxMetrics a = {0};
    CxMetrics b = {0};
    ASSERT_EQ(cx_measure(cx_build_tsnest, "cbm_cxnest_a", "cbm_cxnest_b", &a, &b), 0);
    const int names = CX_K_BASE * CX_TSNEST_PER_K;
    ASSERT_GT(names, 50); /* both legs take the parallel driver */
    double req_r = cx_ratio((double)b.barrel_requests, (double)a.barrel_requests);
    double steps_r = cx_ratio((double)b.barrel_steps, (double)a.barrel_steps);
    printf("    nested requests %llu -> %llu (%.2f)  steps %llu -> %llu (%.2f; linear ~2, names x "
           "barrels ~4)\n",
           (unsigned long long)a.barrel_requests, (unsigned long long)b.barrel_requests, req_r,
           (unsigned long long)a.barrel_steps, (unsigned long long)b.barrel_steps, steps_r);
    /* Non-vacuous: every name was asked for, and a call bound three barrels down. */
    ASSERT_EQ(a.tsnest_calls, 1);
    ASSERT_EQ(b.tsnest_calls, 1);
    ASSERT_GTE(a.barrel_requests, (uint64_t)names);
    ASSERT_GT((long long)a.barrel_steps, (long long)CX_MIN_BASE_WORK);
    ASSERT_TRUE(req_r >= CX_RATIO_LO && req_r <= CX_RATIO_HI);
    ASSERT_TRUE(steps_r >= CX_RATIO_LO && steps_r <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_py_submodule_probe_avoids_registry_scan) {
    static const char *const keys[] = {"CBM_WORKERS", "CBM_INDEX_SINGLE_THREAD"};
    char *saved[2] = {NULL, NULL};
    bool ready = true;
    for (int i = 0; i < 2; i++) {
        const char *old = getenv(keys[i]);
        saved[i] = old ? strdup(old) : NULL;
        if (old && !saved[i])
            ready = false;
    }
    CxMetrics a = {0}, b = {0};
    int rc = -1, restored = 0;
    if (ready) {
        int configured = cbm_setenv(keys[0], "2", 1);
        configured |= cbm_unsetenv(keys[1]);
        if (configured == 0)
            rc = cx_measure(cx_build_pyext, "cbm_cxpy_a", "cbm_cxpy_b", &a, &b);
        for (int i = 0; i < 2; i++)
            restored |= saved[i] ? cbm_setenv(keys[i], saved[i], 1) : cbm_unsetenv(keys[i]);
    }
    for (int i = 0; i < 2; i++)
        free(saved[i]);
    /* cx_measure removes both owned corpora before any assertion below. */
    ASSERT_TRUE(ready);
    ASSERT_EQ(restored, 0);
    ASSERT_EQ(rc, 0);
    int files = CX_K_BASE * CX_PYEXT_FILES_PER_MOD;
    ASSERT_EQ(a.errors, 0);
    ASSERT_EQ(b.errors, 0);
    ASSERT_EQ(a.pyext_files, files);
    ASSERT_EQ(b.pyext_files, files * 2);
    ASSERT_EQ(a.pyext_defs, files * CX_PYEXT_DEFS_PER_FILE);
    ASSERT_EQ(b.pyext_defs, files * 2 * CX_PYEXT_DEFS_PER_FILE);
    ASSERT_EQ(a.pyext_controls, files);
    ASSERT_EQ(b.pyext_controls, files * 2);
    ASSERT_GT((long long)a.py_probes, (long long)CX_MIN_BASE_WORK);
    ASSERT_GT((long long)b.py_probes, (long long)CX_MIN_BASE_WORK);
    ASSERT_GT((long long)a.py_probe_visits, 0);
    ASSERT_GT((long long)b.py_probe_visits, 0);
    double probes_ratio = cx_ratio((double)b.py_probes, (double)a.py_probes);
    double visits_ratio = cx_ratio((double)b.py_probe_visits, (double)a.py_probe_visits);
    printf("    py_probes %llu -> %llu (%.2f), visits %llu -> %llu (%.2f)\n",
           (unsigned long long)a.py_probes, (unsigned long long)b.py_probes, probes_ratio,
           (unsigned long long)a.py_probe_visits, (unsigned long long)b.py_probe_visits,
           visits_ratio);
    ASSERT_TRUE(probes_ratio >= CX_RATIO_LO && probes_ratio <= CX_RATIO_HI);
    ASSERT_TRUE(visits_ratio <= CX_RATIO_HI);
    /* The direct registry test also enforces a logarithmic comparison bound,
     * independently of fixed stdlib size and this corpus-growth ratio. */
    PASS();
}

/* Throughput report — information only, never a gate (CI-determinism rule:
 * rates depend on the machine and scheduler, so a threshold would be a
 * lottery). Written locally under private/ (gitignored); CBM_COMPLEXITY_
 * REPORT_DIR overrides. Skipped on starved legs where rates are meaningless. */
TEST(complexity_throughput_report_written) {
    const char *skip_perf = getenv("CBM_SKIP_PERF");
    if (skip_perf && skip_perf[0] == '1') {
        /* Deliberate operator config, not a hidden environment failure
         * (no-skips policy): rates measured under CBM_SKIP_PERF starvation
         * would only mislead, so reporting is OFF and there is nothing left
         * for this test to assert. */
        fprintf(stderr, "  [complexity] CBM_SKIP_PERF=1: throughput report disabled by config\n");
        PASS();
    }
    if (cx_measure_pair() != 0) {
        FAIL("failed to build/run the complexity corpus pair");
    }
    const char *dir = getenv("CBM_COMPLEXITY_REPORT_DIR");
    if (!dir || !dir[0]) {
        dir = "private/benchmarks";
    }
    if (th_mkdir_p(dir) != 0) {
        FAIL("report dir not creatable (set CBM_COMPLEXITY_REPORT_DIR to a writable path)");
    }
    char path[1024];
    snprintf(path, sizeof(path), "%s/complexity-%lld.json", dir, (long long)time(NULL));
    FILE *f = fopen(path, "w");
    ASSERT_NOT_NULL(f);

    const CxMetrics *a = &g_cx_base;
    const CxMetrics *b = &g_cx_doubled;
#if defined(__APPLE__)
    const char *plat = "darwin";
#elif defined(_WIN32)
    const char *plat = "windows";
#else
    const char *plat = "linux";
#endif
#if defined(__aarch64__) || defined(_M_ARM64)
    const char *arch = "arm64";
#else
    const char *arch = "x86_64";
#endif
    fprintf(f, "{\n  \"schema\": 1,\n  \"suite\": \"complexity\",\n");
    fprintf(f, "  \"timestamp\": %lld,\n  \"platform\": \"%s\",\n  \"arch\": \"%s\",\n",
            (long long)time(NULL), plat, arch);
    fprintf(f, "  \"k_base\": %d,\n  \"files_per_module\": %d,\n", CX_K_BASE, CX_FILES_PER_MOD);
    fprintf(f, "  \"runs\": [\n");
    const CxMetrics *runs[2] = {a, b};
    for (int i = 0; i < 2; i++) {
        const CxMetrics *m = runs[i];
        fprintf(f,
                "    {\"k\": %d, \"nodes\": %d, \"edges\": %d, \"wall_s\": %.3f,\n"
                "     \"nodes_per_s\": %.0f, \"edges_per_s\": %.0f,\n"
                "     \"perfile_defs\": %llu, \"tail_candidates\": %llu, \"fallback_rows\": "
                "%llu}%s\n",
                i == 0 ? CX_K_BASE : CX_K_BASE * 2, m->nodes, m->edges, m->wall_s,
                m->wall_s > 0 ? (double)m->nodes / m->wall_s : 0.0,
                m->wall_s > 0 ? (double)m->edges / m->wall_s : 0.0,
                (unsigned long long)m->perfile_defs, (unsigned long long)m->tail_candidates,
                (unsigned long long)m->fallback_rows, i == 0 ? "," : "");
    }
    fprintf(f, "  ],\n");
    fprintf(f, "  \"languages\": [\n");
    for (int t = 0; t < CX_TEMPLATE_COUNT; t++) {
        fprintf(f,
                "    {\"name\": \"%s\", \"nodes\": [%d, %d], \"edges\": [%d, %d], "
                "\"node_ratio\": %.3f}%s\n",
                CX_TEMPLATES[t].dirname, a->lang_nodes[t], b->lang_nodes[t], a->lang_edges[t],
                b->lang_edges[t], cx_ratio(b->lang_nodes[t], a->lang_nodes[t]),
                t + 1 < CX_TEMPLATE_COUNT ? "," : "");
    }
    fprintf(f, "  ],\n");
    fprintf(f, "  \"passes_ms\": {\n");
    for (int i = 0; i < 2; i++) {
        const CxMetrics *m = runs[i];
        fprintf(f, "    \"k%d\": {", i == 0 ? CX_K_BASE : CX_K_BASE * 2);
        for (int j = 0; j < m->pass_count; j++) {
            fprintf(f, "%s\"%s\": %ld", j == 0 ? "" : ", ", m->passes[j].name, m->passes[j].ms);
        }
        fprintf(f, "}%s\n", i == 0 ? "," : "");
    }
    fprintf(f, "  },\n");
    fprintf(f, "  \"ratios\": {\"nodes\": %.3f, \"edges\": %.3f, \"perfile_defs\": %.3f},\n",
            cx_ratio(b->nodes, a->nodes), cx_ratio(b->edges, a->edges),
            cx_ratio((double)b->perfile_defs, (double)a->perfile_defs));
    /* Languages without a provider, so the coverage boundary is explicit in
     * the artifact rather than implied. */
    fprintf(f, "  \"skipped_languages\": [");
    bool first = true;
    for (int lang = 0; lang < CBM_LANG_COUNT; lang++) {
        bool covered = false;
        for (int t = 0; t < CX_TEMPLATE_COUNT; t++) {
            if (CX_TEMPLATES[t].lang == (CBMLanguage)lang) {
                covered = true;
            }
        }
        char fixdir[512];
        if (!covered && cx_fixture_dir_for((CBMLanguage)lang, fixdir, sizeof(fixdir))) {
            covered = true;
        }
        if (!covered) {
            const char *name = cbm_language_name((CBMLanguage)lang);
            if (name && name[0]) {
                fprintf(f, "%s\"%s\"", first ? "" : ", ", name);
                first = false;
            }
        }
    }
    fprintf(f, "]\n}\n");
    fclose(f);
    printf("    report: %s\n", path);
    PASS();
}

/* Importance scoring must stay linear in the graph. Its generic-name
 * multiplier needs |{files a name is defined in}|; computing that per NODE
 * instead of once per distinct NAME makes a same-name group of size k cost
 * O(k^3) — measured on a large Java corpus as a multi-minute cost for a
 * handful of names. Under replication the same-name groups grow with the copy
 * count, so the per-node shape lands at ~4x per doubling here while the
 * memoized shape stays at ~2x. Gated on the counter ratio, never on wall time
 * (O9). This counter is GATED, not merely recorded: the whole point of the
 * work is that this quantity must not go superlinear. */
TEST(complexity_importance_scoring_is_linear) {
    if (cx_measure_pair() != 0) {
        FAIL("failed to build/run the complexity corpus pair");
    }
    const CxMetrics *a = &g_cx_base;
    const CxMetrics *b = &g_cx_doubled;

    printf("    imp_nodes %llu -> %llu  imp_name_visits %llu -> %llu\n",
           (unsigned long long)a->imp_nodes, (unsigned long long)b->imp_nodes,
           (unsigned long long)a->imp_name_visits, (unsigned long long)b->imp_name_visits);

    /* Non-vacuous, twice over: the pass must have run at all (a miscounted
     * PREDUMP_PASS_COUNT would silently skip it and zero both counters), and
     * the base leg must have produced enough work for a ratio to mean
     * anything. A zero here is a wiring defect to fix, never a pass. */
    ASSERT_GT((long long)a->imp_nodes, 0);
    ASSERT_GT((long long)a->imp_name_visits, (long long)CX_MIN_BASE_WORK);

    double node_r = cx_ratio((double)b->imp_nodes, (double)a->imp_nodes);
    double visit_r = cx_ratio((double)b->imp_name_visits, (double)a->imp_name_visits);
    printf("    imp_nodes ratio %.2f  imp_name_visits ratio %.2f (linear ~2, per-node ~4)\n",
           node_r, visit_r);
    ASSERT_TRUE(node_r >= CX_RATIO_LO && node_r <= CX_RATIO_HI);
    ASSERT_TRUE(visit_r <= CX_RATIO_HI);
    PASS();
}

/* ── Lexer work in error recovery (#2176) ──────────────────────────────
 * tree-sitter lexes an unparseable stretch by retrying at every byte with
 * every external token marked valid. The ReScript scanner then ran its
 * template-string loop from each byte to the next '`', '$', '\\' or NUL — to
 * the end of the file when there is none — and threw the result away. That
 * is O(stretch) per byte, O(n^2) per file, all inside lexing where the parse
 * budget's progress callback never runs; a binary Godot `.res` of high bytes
 * (or plain text such as a run of '~') was dropped by the clock instead of
 * parsed. Work is counted as the bytes the lexer pulls through a chunked
 * TSInput: a pure function of (grammar, input), independent of speed. */
enum { CX_LEX_CHUNK = 64, CX_LEX_BASE_BYTES = 4096 };

typedef struct {
    const char *src;
    uint32_t len;
    uint64_t bytes_pulled;
} CxLexInput;

static const char *cx_lex_read(void *payload, uint32_t byte_index, TSPoint position,
                               uint32_t *bytes_read) {
    (void)position;
    CxLexInput *in = (CxLexInput *)payload;
    if (byte_index >= in->len) {
        *bytes_read = 0;
        return "";
    }
    uint32_t n = in->len - byte_index;
    if (n > CX_LEX_CHUNK) {
        n = CX_LEX_CHUNK;
    }
    in->bytes_pulled += n;
    *bytes_read = n;
    return in->src + byte_index;
}

/* Bytes pulled while parsing `len` copies of `fill` as ReScript; 0 on failure. */
static uint64_t cx_rescript_lex_work(unsigned char fill, uint32_t len) {
    char *src = malloc(len);
    TSParser *parser = ts_parser_new();
    uint64_t work = 0;
    if (src && parser && ts_parser_set_language(parser, cbm_ts_language(CBM_LANG_RESCRIPT))) {
        memset(src, fill, len);
        CxLexInput in = {src, len, 0};
        TSInput input = {&in, cx_lex_read, TSInputEncodingUTF8, NULL};
        TSTree *tree = ts_parser_parse(parser, NULL, input);
        if (tree) {
            work = in.bytes_pulled;
            ts_tree_delete(tree);
        }
    }
    if (parser) {
        ts_parser_delete(parser);
    }
    free(src);
    return work;
}

TEST(complexity_rescript_error_recovery_lexing_is_linear) {
    /* 0xFF: the reporter's binary bytes (invalid UTF-8). '~': plain ASCII text
     * that ReScript cannot parse either — the defect is not binary-only. */
    static const unsigned char fills[] = {0xFF, '~'};
    for (size_t i = 0; i < sizeof(fills); i++) {
        uint64_t base = cx_rescript_lex_work(fills[i], CX_LEX_BASE_BYTES);
        uint64_t doubled = cx_rescript_lex_work(fills[i], 2 * CX_LEX_BASE_BYTES);
        double r = cx_ratio((double)doubled, (double)base);
        printf("    fill 0x%02x: lexer bytes %llu -> %llu  ratio %.2f (linear ~2, quadratic ~4)\n",
               fills[i], (unsigned long long)base, (unsigned long long)doubled, r);
        /* Non-vacuous: the lexer must at least have read the input once. */
        ASSERT_GTE(base, (uint64_t)CX_LEX_BASE_BYTES);
        ASSERT_TRUE(r >= CX_RATIO_LO && r <= CX_RATIO_HI);
    }
    PASS();
}

/* ── Attribute lines in the VB.NET XML-literal scanner ───────────────────
 * The vendored vbnet grammar (not yet routed to any file) lexes a whole VB
 * XML literal as one external token, and its scanner is offered a '<' where a
 * declaration or member starts. In valid VB that '<' opens an attribute block
 * (`<Serializable()> _`), never an XML literal, but the scanner read
 * `<Serializable` as an element start and searched the rest of the file for a
 * closing tag before giving up: O(rest of file) per attribute, O(n^2) per
 * file, and generated proxies put an attribute on every member. A
 * well-formed XML tag cannot contain '(' outside a quoted value, so the scan
 * now fails there. Work is bytes pulled through the chunked TSInput above. */
extern const TSLanguage *tree_sitter_vbnet(void);

enum { CX_VB_ATTR_COPIES = 200 };

static const char CX_VB_ATTR_CLASS[] = "<Serializable()> _\n"
                                       "Public Class Item\n"
                                       "    <System.Runtime.Serialization.DataMember()> _\n"
                                       "    Public Property Id As Integer\n"
                                       "    <Obsolete(\"use Id\")> _\n"
                                       "    Public Function Key(x As Integer) As Integer\n"
                                       "        Return x\n"
                                       "    End Function\n"
                                       "End Class\n"
                                       "\n";

/* Bytes pulled while parsing `copies` copies of CX_VB_ATTR_CLASS; 0 on failure
 * or when the tree has an ERROR node (the work must be a clean parse's). */
static uint64_t cx_vbnet_attr_lex_work(uint32_t copies) {
    size_t unit = sizeof(CX_VB_ATTR_CLASS) - 1;
    uint32_t len = (uint32_t)(unit * copies);
    char *src = malloc(len);
    TSParser *parser = ts_parser_new();
    uint64_t work = 0;
    if (src && parser && ts_parser_set_language(parser, tree_sitter_vbnet())) {
        for (uint32_t i = 0; i < copies; i++) {
            memcpy(src + (size_t)i * unit, CX_VB_ATTR_CLASS, unit);
        }
        CxLexInput in = {src, len, 0};
        TSInput input = {&in, cx_lex_read, TSInputEncodingUTF8, NULL};
        TSTree *tree = ts_parser_parse(parser, NULL, input);
        if (tree) {
            if (!ts_node_has_error(ts_tree_root_node(tree))) {
                work = in.bytes_pulled;
            }
            ts_tree_delete(tree);
        }
    }
    if (parser) {
        ts_parser_delete(parser);
    }
    free(src);
    return work;
}

TEST(complexity_vbnet_attribute_lexing_is_linear) {
    uint64_t base = cx_vbnet_attr_lex_work(CX_VB_ATTR_COPIES);
    uint64_t doubled = cx_vbnet_attr_lex_work(2 * CX_VB_ATTR_COPIES);
    double r = cx_ratio((double)doubled, (double)base);
    printf("    vbnet attributes: lexer bytes %llu -> %llu  ratio %.2f (linear ~2, quadratic ~4)\n",
           (unsigned long long)base, (unsigned long long)doubled, r);
    /* Non-vacuous: a clean parse that read the input at least once. */
    ASSERT_GTE(base, (uint64_t)(sizeof(CX_VB_ATTR_CLASS) - 1) * CX_VB_ATTR_COPIES);
    ASSERT_TRUE(r >= CX_RATIO_LO && r <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_py_module_ranges_preserve_calls_with_bounded_work) {
    static const char *const keys[] = {"CBM_WORKERS", "CBM_INDEX_SINGLE_THREAD"};
    char *saved[2] = {NULL, NULL};
    bool ready = true;
    for (int i = 0; i < 2; i++) {
        const char *old = getenv(keys[i]);
        saved[i] = old ? strdup(old) : NULL;
        if (old && !saved[i])
            ready = false;
    }
    CxMetrics a = {0}, b = {0};
    int rc = -1, restored = 0;
    if (ready) {
        int configured = cbm_setenv(keys[0], "2", 1);
        configured |= cbm_unsetenv(keys[1]);
        if (configured == 0)
            rc = cx_measure(cx_build_pyrange, "cbm_cxrange_a", "cbm_cxrange_b", &a, &b);
        for (int i = 0; i < 2; i++)
            restored |= saved[i] ? cbm_setenv(keys[i], saved[i], 1) : cbm_unsetenv(keys[i]);
    }
    for (int i = 0; i < 2; i++)
        free(saved[i]);
    /* Both owned corpora are removed and environment restored before assertions. */
    ASSERT_TRUE(ready);
    ASSERT_EQ(restored, 0);
    ASSERT_EQ(rc, 0);
    const int files = CX_K_BASE * CX_PYRANGE_FILES_PER_K;
    ASSERT_GT(files, 50);
    ASSERT_EQ(a.errors, 0);
    ASSERT_EQ(b.errors, 0);
    ASSERT_EQ(a.pyrange_files, files);
    ASSERT_EQ(b.pyrange_files, files * 2);
    ASSERT_EQ(a.pyrange_defs, files * CX_PYRANGE_DEFS);
    ASSERT_EQ(b.pyrange_defs, files * 2 * CX_PYRANGE_DEFS);
    ASSERT_EQ(a.pyrange_classes, files * CX_PYRANGE_DEFS);
    ASSERT_EQ(b.pyrange_classes, files * 2 * CX_PYRANGE_DEFS);
    ASSERT_EQ(a.pyrange_peer_classes, files);
    ASSERT_EQ(b.pyrange_peer_classes, files * 2);
    ASSERT_EQ(a.pyrange_controls, files);
    ASSERT_EQ(b.pyrange_controls, files * 2);
    ASSERT_GTE(a.py_class_binds, (uint64_t)files);
    ASSERT_GTE(b.py_class_binds, (uint64_t)(files * 2));
    ASSERT_GTE(a.py_wildcards, (uint64_t)(files * CX_PYRANGE_WILDCARDS));
    ASSERT_GTE(b.py_wildcards, (uint64_t)(files * 2 * CX_PYRANGE_WILDCARDS));
    ASSERT_GT(a.py_class_visits, (uint64_t)0);
    ASSERT_GT(b.py_class_visits, (uint64_t)0);
    ASSERT_GT(a.py_wildcard_visits, (uint64_t)0);
    ASSERT_GT(b.py_wildcard_visits, (uint64_t)0);
    double classes = cx_ratio((double)b.py_class_binds, (double)a.py_class_binds);
    double wildcards = cx_ratio((double)b.py_wildcards, (double)a.py_wildcards);
    ASSERT_TRUE(classes >= CX_RATIO_LO && classes <= CX_RATIO_HI);
    ASSERT_TRUE(wildcards >= CX_RATIO_LO && wildcards <= CX_RATIO_HI);
    ASSERT_TRUE(cx_ratio((double)b.py_class_visits, (double)a.py_class_visits) <= CX_RATIO_HI);
    ASSERT_TRUE(cx_ratio((double)b.py_wildcard_visits, (double)a.py_wildcard_visits) <=
                CX_RATIO_HI);
    /* These counters exclude sorting/string-length work. The direct registry
     * tests separately pin absolute bounds and exact ordered answers. */
    PASS();
}

/* ── One file's extraction, counted ────────────────────────────────────
 * A shape is a head, CX_BINDING_LINES generated rows and a tail. It is
 * extracted in-process with a work sink bound (resolve_stats.h), then again
 * with twice the rows, so a counter speaks for that one file and nothing else:
 * linear work grows about 2x, a scan per row about 4x. */
enum { CX_BINDING_LINES = 1500, CX_BINDING_LINE_ROOM = 128 };

typedef const char *(*CxLineFn)(char *out, size_t cap, int i);

static char *cx_lines_text(const char *head, CxLineFn line, const char *tail, int lines) {
    size_t room = strlen(head) + strlen(tail) + (size_t)lines * CX_BINDING_LINE_ROOM + 1;
    char *source = malloc(room);
    if (!source)
        return NULL;
    size_t length = (size_t)snprintf(source, room, "%s", head);
    for (int i = 0; i < lines; i++) {
        char row[CX_BINDING_LINE_ROOM];
        length += (size_t)snprintf(source + length, room - length, "%s", line(row, sizeof(row), i));
    }
    (void)snprintf(source + length, room - length, "%s", tail);
    return source;
}

/* The `stat` work of extracting the shape with `lines` rows; 0 on failure. */
static uint64_t cx_extract_work(CBMLanguage language, const char *path, const char *head,
                                CxLineFn line, const char *tail, int lines,
                                cbm_resolve_stat_t stat) {
    char *source = cx_lines_text(head, line, tail, lines);
    if (!source)
        return 0;
    cbm_resolve_stats_t stats;
    cbm_resolve_stats_reset(&stats);
    cbm_resolve_stats_t *previous = cbm_resolve_stats_bind(&stats);
    CBMFileResult *result =
        cbm_extract_file(source, (int)strlen(source), language, "test", path, 0, NULL, NULL);
    cbm_resolve_stats_bind(previous);
    uint64_t work = result ? cbm_resolve_stats_snapshot(&stats).values[stat] : 0;
    if (result)
        cbm_free_result(result);
    free(source);
    return work;
}

/* Work at twice the rows over work at CX_BINDING_LINES rows; *base gets the latter. */
static double cx_extract_ratio(CBMLanguage language, const char *path, const char *head,
                               CxLineFn line, const char *tail, cbm_resolve_stat_t stat,
                               uint64_t *base) {
    uint64_t first = cx_extract_work(language, path, head, line, tail, CX_BINDING_LINES, stat);
    uint64_t second = cx_extract_work(language, path, head, line, tail, CX_BINDING_LINES * 2, stat);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    %s %s %llu -> %llu (ratio %.2f)\n", path, cbm_resolve_stat_name(stat),
           (unsigned long long)first, (unsigned long long)second, ratio);
    *base = first;
    return ratio;
}

/* Each C# class looked through the file's top level for a file-scoped namespace. */
static const char *cx_line_csharp_class(char *out, size_t cap, int i) {
    snprintf(out, cap, "class C%d { public int X; int F(int a) { return a; } }\n", i);
    return out;
}
TEST(complexity_csharp_namespace_lookup_is_linear) {
    uint64_t base = 0;
    double ratio = cx_extract_ratio(CBM_LANG_CSHARP, "classes.cs", "", cx_line_csharp_class, "",
                                    CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* `n?.F()?.F()...`: each call's text is read without the `?` of its receivers. They are
 * looked up once for the chain; once per call the work would grow with the square. */
enum { CX_CSHARP_LINKS = 200 };
static const char *cx_line_csharp_link(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "?.F()");
    return out;
}
static const char *cx_line_csharp_plain_link(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, ".F()");
    return out;
}
static const char *cx_line_csharp_operand(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, " + n?.F()");
    return out;
}
static const char *cx_line_csharp_plain_operand(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, " + n.F()");
    return out;
}
/* The memory one file's extraction keeps, a chain of `links` calls in it. */
static size_t cx_chain_bytes(CxLineFn link, int links) {
    char *source =
        cx_lines_text("class C { C F() { return this; } void M(C n) { n", link, "; } }", links);
    CBMFileResult *result = source ? cbm_extract_file(source, (int)strlen(source), CBM_LANG_CSHARP,
                                                      "test", "chain.cs", 0, NULL, NULL)
                                   : NULL;
    size_t bytes = result ? cbm_arena_total(&result->arena) : 0;
    if (result)
        cbm_free_result(result);
    free(source);
    return bytes;
}

TEST(complexity_csharp_null_conditional_chain_is_linear) {
    static const struct {
        const char *head;
        CxLineFn link;
    } chains[] = {{"class C { C F() { return this; } void M(C n) { n", cx_line_csharp_link},
                  /* the only `?` is in the first call's argument */
                  {"class C { C F() { return this; } void M(C n, bool b) { n.G(b ? 1 : 2)",
                   cx_line_csharp_plain_link}};
    for (size_t i = 0; i < sizeof(chains) / sizeof(chains[0]); i++) {
        uint64_t first =
            cx_extract_work(CBM_LANG_CSHARP, "chain.cs", chains[i].head, chains[i].link, "; } }",
                            CX_CSHARP_LINKS, CBM_RESOLVE_STAT_LOOKUP_PROBES);
        uint64_t second =
            cx_extract_work(CBM_LANG_CSHARP, "chain.cs", chains[i].head, chains[i].link, "; } }",
                            CX_CSHARP_LINKS * 2, CBM_RESOLVE_STAT_LOOKUP_PROBES);
        printf("    chain.cs %llu -> %llu\n", (unsigned long long)first,
               (unsigned long long)second);
        ASSERT_GTE(first, (uint64_t)CX_CSHARP_LINKS);
        ASSERT_TRUE(cx_ratio((double)second, (double)first) <= CX_RATIO_HI);
    }
    /* A `?.` chain keeps about what the plain one does: its receivers are no type names. */
    size_t plain = cx_chain_bytes(cx_line_csharp_plain_link, CX_CSHARP_LINKS * 2);
    size_t conditional = cx_chain_bytes(cx_line_csharp_link, CX_CSHARP_LINKS * 2);
    printf("    chain.cs %zu bytes plain, %zu with ?.\n", plain, conditional);
    ASSERT_GT(plain, (size_t)0);
    ASSERT_LT(conditional, plain * 3);
    /* Many operands: the grammar has all before a `?.` in its receiver, and none of it is kept. */
    plain = cx_chain_bytes(cx_line_csharp_plain_operand, CX_CSHARP_LINKS * 4);
    conditional = cx_chain_bytes(cx_line_csharp_operand, CX_CSHARP_LINKS * 4);
    printf("    operands %zu bytes plain, %zu with ?.\n", plain, conditional);
    ASSERT_GT(plain, (size_t)0);
    ASSERT_LT(conditional, plain * 3);
    PASS();
}

/* A definition's parent comes through a short list of cached children; the wide root has to
 * stay on that list while its narrow children come and go. */
static const char *cx_line_erlang_function(char *out, size_t cap, int i) {
    snprintf(out, cap, "%% doc %d\nf_%d(A) -> g_%d(A).\ng_%d(B) -> B.\n", i, i, i, i);
    return out;
}
TEST(complexity_doc_lookup_keeps_a_wide_root_cached) {
    uint64_t base = 0;
    double ratio =
        cx_extract_ratio(CBM_LANG_ERLANG, "funcs.erl", "-module(m).\n", cx_line_erlang_function, "",
                         CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* A malformed JSON file parses into one flat ERROR root that holds every token, and the
 * module description's search for a top-level object walked that root by index (yojson's
 * compliance fixtures: 100,000 unclosed `[` took 52 s to index, 50,000 `[{"":` took 244 s). */
static const char *cx_line_json_open_array(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "[");
    return out;
}
static const char *cx_line_json_open_array_object(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "[{\"\":");
    return out;
}
TEST(complexity_json_toplevel_object_lookup_is_linear) {
    uint64_t arrays_base = 0;
    uint64_t objects_base = 0;
    double arrays = cx_extract_ratio(CBM_LANG_JSON, "open_arrays.json", "", cx_line_json_open_array,
                                     "", CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, &arrays_base);
    double objects =
        cx_extract_ratio(CBM_LANG_JSON, "open_objects.json", "", cx_line_json_open_array_object, "",
                         CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, &objects_base);
    /* Non-vacuous: every token of the flat root was stepped over at least once. */
    ASSERT_GTE(arrays_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(objects_base, (uint64_t)CX_BINDING_LINES * 4);
    ASSERT_TRUE(arrays >= CX_RATIO_LO && arrays <= CX_RATIO_HI);
    ASSERT_TRUE(objects >= CX_RATIO_LO && objects <= CX_RATIO_HI);
    PASS();
}

/* Each struct's fields fold into one text, and each struct used to scan the file's defs. */
static const char *cx_line_go_struct(char *out, size_t cap, int i) {
    snprintf(out, cap, "type T%d struct {\n\tA int\n\tB string\n}\n", i);
    return out;
}
static uint64_t cx_field_fold_probes(int lines, int *folded) {
    *folded = 0;
    char *source = cx_lines_text("package p\n", cx_line_go_struct, "", lines);
    if (!source)
        return 0;
    CBMFileResult *result =
        cbm_extract_file(source, (int)strlen(source), CBM_LANG_GO, "p", "a.go", 0, NULL, NULL);
    uint64_t work = 0;
    if (result) {
        CBMFileResult *cache[] = {result};
        cbm_file_info_t files[] = {{.rel_path = "a.go", .language = CBM_LANG_GO}};
        char *modules[1] = {NULL};
        int starts[2] = {0};
        int count = 0;
        CBMArena arena;
        cbm_arena_init(&arena);
        cbm_resolve_stats_t stats;
        cbm_resolve_stats_reset(&stats);
        cbm_resolve_stats_t *previous = cbm_resolve_stats_bind(&stats);
        CBMLSPDef *defs =
            cbm_pxc_collect_all_defs(NULL, &arena, cache, files, 1, "p", modules, &count, starts);
        cbm_resolve_stats_bind(previous);
        work = cbm_resolve_stats_snapshot(&stats).values[CBM_RESOLVE_STAT_LOOKUP_PROBES];
        for (int i = 0; defs && i < count; i++) {
            if (defs[i].label && !strcmp(defs[i].label, "Struct") && defs[i].field_defs &&
                !strcmp(defs[i].field_defs, "A:int|B:string")) {
                (*folded)++;
            }
        }
        free(defs);
        free(modules[0]);
        cbm_arena_destroy(&arena);
        cbm_free_result(result);
    }
    free(source);
    return work;
}
TEST(complexity_struct_field_fold_is_linear) {
    int folded_first = 0;
    int folded_second = 0;
    uint64_t first = cx_field_fold_probes(CX_BINDING_LINES, &folded_first);
    uint64_t second = cx_field_fold_probes(CX_BINDING_LINES * 2, &folded_second);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    struct field fold probes %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    /* Every struct still folds both its fields, in declaration order. */
    ASSERT_EQ(folded_first, CX_BINDING_LINES);
    ASSERT_EQ(folded_second, CX_BINDING_LINES * 2);
    ASSERT_GTE(first, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Calls through variables of a declared type: each call asks for its receiver's
 * type among the variables of its function. */
static const char *cx_line_dart_typed_call(char *out, size_t cap, int i) {
    snprintf(out, cap, "  C v%d = C(); v%d.m();\n", i, i);
    return out;
}
TEST(complexity_receiver_type_lookup_is_linear) {
    uint64_t base = 0;
    double ratio = cx_extract_ratio(
        CBM_LANG_DART, "calls.dart", "class C {\n  void m() {}\n}\nvoid f() {\n",
        cx_line_dart_typed_call, "}\n", CBM_RESOLVE_STAT_RECEIVER_LOOKUP_STEPS, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* The work of a text built in a buffer of `room` bytes by `build`, counted as `stat`. */
typedef size_t (*CxBuildFn)(char *out, size_t room, int n);
static uint64_t cx_built_work(CBMLanguage language, const char *path, CxBuildFn build, int n,
                              size_t room, cbm_resolve_stat_t stat) {
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = build(source, room, n);
    cbm_resolve_stats_t stats;
    cbm_resolve_stats_reset(&stats);
    cbm_resolve_stats_t *previous = cbm_resolve_stats_bind(&stats);
    CBMFileResult *result =
        cbm_extract_file(source, (int)length, language, "test", path, 0, NULL, NULL);
    cbm_resolve_stats_bind(previous);
    uint64_t work = result ? cbm_resolve_stats_snapshot(&stats).values[stat] : 0;
    if (result)
        cbm_free_result(result);
    free(source);
    return work;
}

/* Nested local functions, each with a typed call: each body's table of declared types
 * is built from that body alone. */
enum { CX_NEST_FUNCTIONS = 300, CX_NEST_ROW = 96 };
static size_t cx_build_dart_nested(char *out, size_t room, int n) {
    size_t at = (size_t)snprintf(out, room, "class C {\n  void m() {}\n}\nvoid f() {\n");
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(out + at, room - at, "void g%d() {\n  C v%d = C(); v%d.m();\n", i, i,
                               i);
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(out + at, room - at, "}\n");
    at += (size_t)snprintf(out + at, room - at, "}\n");
    return at;
}
TEST(complexity_receiver_tables_of_nested_functions_are_linear) {
    size_t room = (size_t)CX_NEST_FUNCTIONS * 2 * CX_NEST_ROW + CX_NEST_ROW;
    uint64_t first = cx_built_work(CBM_LANG_DART, "nested.dart", cx_build_dart_nested,
                                   CX_NEST_FUNCTIONS, room, CBM_RESOLVE_STAT_RECEIVER_TABLE_STEPS);
    uint64_t second =
        cx_built_work(CBM_LANG_DART, "nested.dart", cx_build_dart_nested, CX_NEST_FUNCTIONS * 2,
                      room, CBM_RESOLVE_STAT_RECEIVER_TABLE_STEPS);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    nested receiver tables %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_NEST_FUNCTIONS);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Fortran `x%run()` of many types: the procedure a type binds is found without
 * walking the file's types again for every call. */
enum { CX_FORTRAN_TYPES = 400, CX_FORTRAN_ROW = 160 };
static size_t cx_build_fortran_bindings(char *out, size_t room, int n) {
    size_t at = (size_t)snprintf(out, room, "module m\n");
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(out + at, room - at,
                               "type :: t%d\ncontains\nprocedure :: run => run_%d\nend type t%d\n",
                               i, i, i);
    at += (size_t)snprintf(out + at, room - at, "contains\nsubroutine use_all()\n");
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(out + at, room - at, "type(t%d) :: x%d\n", i, i);
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(out + at, room - at, "call x%d%%run()\n", i);
    at += (size_t)snprintf(out + at, room - at, "end subroutine use_all\n");
    for (int i = 0; i < n; i++)
        at +=
            (size_t)snprintf(out + at, room - at,
                             "subroutine run_%d(self)\nclass(t%d) :: self\nend subroutine\n", i, i);
    at += (size_t)snprintf(out + at, room - at, "end module m\n");
    return at;
}
TEST(complexity_fortran_bound_procedure_lookup_is_linear) {
    size_t room = (size_t)CX_FORTRAN_TYPES * 2 * CX_FORTRAN_ROW + CX_FORTRAN_ROW;
    uint64_t first = cx_built_work(CBM_LANG_FORTRAN, "types.f90", cx_build_fortran_bindings,
                                   CX_FORTRAN_TYPES, room, CBM_RESOLVE_STAT_FORTRAN_BINDING_STEPS);
    uint64_t second =
        cx_built_work(CBM_LANG_FORTRAN, "types.f90", cx_build_fortran_bindings,
                      CX_FORTRAN_TYPES * 2, room, CBM_RESOLVE_STAT_FORTRAN_BINDING_STEPS);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    fortran bindings %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_FORTRAN_TYPES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Rust: whether a path root is a registry dependency of the caller's member, asked
 * once per member over the dependencies of all members. */
enum { CX_CARGO_MEMBERS = 2000, CX_CARGO_NAME = 32 };
static uint64_t cx_cargo_dep_work(int n) {
    CBMCargoManifest *m = calloc(1, sizeof(*m));
    CBMCargoDep *deps = calloc((size_t)n, sizeof(*deps));
    char *names = calloc((size_t)n * 3, CX_CARGO_NAME);
    if (!m || !deps || !names) {
        free(m);
        free(deps);
        free(names);
        return 0;
    }
    for (int i = 0; i < n; i++) {
        char *name = names + (size_t)i * 3 * CX_CARGO_NAME;
        snprintf(name, CX_CARGO_NAME, "dep-%d", (i * 7919) % n);
        snprintf(name + CX_CARGO_NAME, CX_CARGO_NAME, "p.m%d", i);
        deps[i] = (CBMCargoDep){name, name + CX_CARGO_NAME};
    }
    m->member_deps = deps;
    m->member_dep_count = n;
    m->member_dep_cap = n;
    cbm_cargo_index_member_deps(m);
    cbm_resolve_stats_t stats;
    cbm_resolve_stats_reset(&stats);
    cbm_resolve_stats_t *previous = cbm_resolve_stats_bind(&stats);
    int found = 0;
    for (int i = 0; i < n; i++) {
        char *caller = names + (size_t)i * 3 * CX_CARGO_NAME + 2 * CX_CARGO_NAME;
        char head[CX_CARGO_NAME];
        snprintf(caller, CX_CARGO_NAME, "p.m%d.src.lib", i);
        snprintf(head, sizeof(head), "dep_%d", (i * 7919) % n);
        found += cbm_cargo_is_known_dep_in(m, head, caller);
    }
    cbm_resolve_stats_bind(previous);
    uint64_t work = cbm_resolve_stats_snapshot(&stats).values[CBM_RESOLVE_STAT_CARGO_DEP_STEPS];
    free(m);
    free(deps);
    free(names);
    return found == n ? work : 0;
}
TEST(complexity_cargo_member_dependency_lookup_is_linear) {
    uint64_t first = cx_cargo_dep_work(CX_CARGO_MEMBERS);
    uint64_t second = cx_cargo_dep_work(CX_CARGO_MEMBERS * 2);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    cargo member dependencies %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_CARGO_MEMBERS);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Flat assembly and routines: each statement looks back over its earlier siblings for the
 * label above it. */
static const char *cx_line_nasm_instruction(char *out, size_t cap, int i) {
    snprintf(out, cap, "    mov eax, %d\n", i);
    return out;
}
static const char *cx_line_objectscript_statement(char *out, size_t cap, int i) {
    snprintf(out, cap, "    Set x = %d\n", i);
    return out;
}
TEST(complexity_flat_preceding_label_is_linear) {
    uint64_t nasm_base = 0;
    uint64_t routine_base = 0;
    double nasm =
        cx_extract_ratio(CBM_LANG_NASM, "flat.nasm", "global start\nstart:\n",
                         cx_line_nasm_instruction, "", CBM_RESOLVE_STAT_LOOKUP_PROBES, &nasm_base);
    double routine = cx_extract_ratio(CBM_LANG_OBJECTSCRIPT_ROUTINE, "Flat.mac", "Main()\n",
                                      cx_line_objectscript_statement, "",
                                      CBM_RESOLVE_STAT_LOOKUP_PROBES, &routine_base);
    ASSERT_GTE(nasm_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(routine_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(nasm >= CX_RATIO_LO && nasm <= CX_RATIO_HI);
    ASSERT_TRUE(routine >= CX_RATIO_LO && routine <= CX_RATIO_HI);
    PASS();
}

/* Nested declarations: each identifier's usage classifiers climb towards the root, and
 * Kotlin's grammar gives them little to stop at, so depth d cost d per identifier. */
enum { CX_NEST_DEPTH = 400 };
static uint64_t cx_usage_climb_work(int depth) {
    static const char open[] = "object A {\n", close[] = "}\n";
    size_t room = (size_t)depth * (sizeof(open) + sizeof(close)) + 1;
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = 0;
    for (int i = 0; i < depth; i++)
        length += (size_t)snprintf(source + length, room - length, "%s", open);
    for (int i = 0; i < depth; i++)
        length += (size_t)snprintf(source + length, room - length, "%s", close);
    cbm_usage_field_lookup_test_reset();
    CBMFileResult *result =
        cbm_extract_file(source, (int)length, CBM_LANG_KOTLIN, "test", "nest.kt", 0, NULL, NULL);
    uint64_t work = result ? cbm_usage_field_lookup_test_work() : 0;
    if (result)
        cbm_free_result(result);
    free(source);
    return work;
}
TEST(complexity_usage_classifiers_on_deep_nesting_are_linear) {
    uint64_t first = cx_usage_climb_work(CX_NEST_DEPTH);
    uint64_t second = cx_usage_climb_work(CX_NEST_DEPTH * 2);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    nest.kt usage climb %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_NEST_DEPTH);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Java: each level of `if (o instanceof T x) return; else { if ... }` asks whether the rest can
 * complete. The rest is read once, not once per level. */
static uint64_t cx_java_else_nest_steps(int depth) {
    enum { CX_ELSE_LEVEL = 64 };
    size_t room = ((size_t)depth + 2) * CX_ELSE_LEVEL;
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = (size_t)snprintf(source, room, "class T {\n  void m(Object o) {\n");
    for (int i = 0; i < depth; i++)
        length += (size_t)snprintf(source + length, room - length,
                                   "if (o instanceof T x%d) return; else {\n", i);
    for (int i = 0; i < depth; i++)
        length += (size_t)snprintf(source + length, room - length, "}\n");
    length += (size_t)snprintf(source + length, room - length, "}\n}\n");
    cbm_java_flow_test_reset();
    CBMFileResult *result =
        cbm_extract_file(source, (int)length, CBM_LANG_JAVA, "test", "T.java", 0, NULL, NULL);
    uint64_t steps = result ? cbm_java_flow_test_steps() : 0;
    if (result)
        cbm_free_result(result);
    free(source);
    return steps;
}
TEST(complexity_java_can_complete_is_asked_once) {
    uint64_t first = cx_java_else_nest_steps(CX_NEST_DEPTH);
    uint64_t second = cx_java_else_nest_steps(CX_NEST_DEPTH * 2);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    T.java statements read %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_NEST_DEPTH);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Every call's spawn check read every import row of its file. A file of N imports and N calls:
 * a callee no row names, a callee the last rows name, and a bare spawn that needs its module
 * imported, which only the last row does. */
enum { CX_SPAWN_NAME = 32 };
static const char *cx_line_tcl_source_call(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "source");
    return out;
}
static const char *cx_line_py_member_call(char *out, size_t cap, int i) {
    snprintf(out, cap, "mod_%d.call", i);
    return out;
}
static const char *cx_line_js_spawn_call(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "spawn");
    return out;
}
/* Probes of `count` calls against `count` rows; *matched gets how many calls matched a spawn. */
static uint64_t cx_spawn_match_probes(CBMLanguage language, CxLineFn line, const char *last_module,
                                      int count, int *matched) {
    *matched = 0;
    CBMImport *rows = calloc((size_t)count, sizeof(*rows));
    char *text = malloc((size_t)count * 2 * CX_SPAWN_NAME);
    if (!rows || !text) {
        free(rows);
        free(text);
        return 0;
    }
    for (int i = 0; i < count; i++) {
        char *local = text + (size_t)i * 2 * CX_SPAWN_NAME;
        char *path = local + CX_SPAWN_NAME;
        snprintf(local, CX_SPAWN_NAME, "mod_%d", i);
        snprintf(path, CX_SPAWN_NAME, "pkg/mod_%d", i);
        rows[i].local_name = local;
        rows[i].module_path = i == count - 1 && last_module ? last_module : path;
    }
    cbm_resolve_stats_t stats;
    cbm_resolve_stats_reset(&stats);
    cbm_resolve_stats_t *previous = cbm_resolve_stats_bind(&stats);
    cbm_spawn_file_begin(rows, count);
    for (int i = 0; i < count; i++) {
        char callee[CX_SPAWN_NAME];
        *matched += cbm_spawn_match(language, line(callee, sizeof(callee), i), rows, count) != NULL;
    }
    cbm_spawn_file_end();
    cbm_resolve_stats_bind(previous);
    free(rows);
    free(text);
    return cbm_resolve_stats_snapshot(&stats).values[CBM_RESOLVE_STAT_LOOKUP_PROBES];
}
/* Probes at twice the size over probes at CX_BINDING_LINES; *base gets the latter, *matched_ok
 * whether both sizes matched matches_per_call spawns per call. */
static double cx_spawn_ratio(const char *label, CBMLanguage language, CxLineFn line,
                             const char *last_module, int matches_per_call, uint64_t *base,
                             bool *matched_ok) {
    int matched_first = 0;
    int matched_second = 0;
    uint64_t first =
        cx_spawn_match_probes(language, line, last_module, CX_BINDING_LINES, &matched_first);
    uint64_t second =
        cx_spawn_match_probes(language, line, last_module, CX_BINDING_LINES * 2, &matched_second);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    %s lookup_probes %llu -> %llu (ratio %.2f, matched %d, %d)\n", label,
           (unsigned long long)first, (unsigned long long)second, ratio, matched_first,
           matched_second);
    *base = first;
    *matched_ok = matched_first == CX_BINDING_LINES * matches_per_call &&
                  matched_second == CX_BINDING_LINES * 2 * matches_per_call;
    return ratio;
}
TEST(complexity_spawn_match_is_linear_in_a_files_imports) {
    uint64_t tcl_base = 0;
    uint64_t py_base = 0;
    uint64_t js_base = 0;
    bool tcl_matched = false;
    bool py_matched = false;
    bool js_matched = false;
    double tcl = cx_spawn_ratio("tcl source", CBM_LANG_TCL, cx_line_tcl_source_call, NULL, 0,
                                &tcl_base, &tcl_matched);
    double py = cx_spawn_ratio("py member", CBM_LANG_PYTHON, cx_line_py_member_call, NULL, 0,
                               &py_base, &py_matched);
    double js = cx_spawn_ratio("js spawn", CBM_LANG_JAVASCRIPT, cx_line_js_spawn_call,
                               "child_process", 1, &js_base, &js_matched);
    ASSERT_TRUE(tcl_matched && py_matched && js_matched);
    ASSERT_GTE(tcl_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(py_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(js_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(tcl >= CX_RATIO_LO && tcl <= CX_RATIO_HI);
    ASSERT_TRUE(py >= CX_RATIO_LO && py <= CX_RATIO_HI);
    ASSERT_TRUE(js >= CX_RATIO_LO && js <= CX_RATIO_HI);
    PASS();
}

/* The first row with a path answers for a name, whatever its later rows say, and rows the file
 * did not name are read. Every call asks twice, since the second answer comes from what the
 * first left behind. */
enum { CX_SPAWN_LONG_NAME = 1024 };
TEST(complexity_spawn_file_index_answers_as_the_rows_do) {
    static const CBMImport rows[] = {
        {.local_name = NULL, .module_path = "subprocess"},
        {.local_name = "sp", .module_path = NULL},
        {.local_name = "sp", .module_path = "subprocess"},
        {.local_name = "sp", .module_path = "os"},
        {.local_name = "run", .module_path = "subprocess.run"},
        {.local_name = "cp", .module_path = "node:child_process"},
        {.local_name = "spawn", .module_path = "child_process"},
        {.local_name = "exec", .module_path = "os/exec"},
        {.local_name = "os", .module_path = "os"},
        {.local_name = "open3", .module_path = "open3"},
        {.local_name = "", .module_path = "empty"},
        {.local_name = "System.Process", .module_path = "System.Process"},
    };
    static const CBMImport others[] = {{.local_name = "sp", .module_path = "os"},
                                       {.local_name = "spawn", .module_path = "fs"}};
    static const CBMLanguage languages[] = {
        CBM_LANG_PYTHON, CBM_LANG_JAVASCRIPT, CBM_LANG_TYPESCRIPT, CBM_LANG_GO,   CBM_LANG_C,
        CBM_LANG_RUBY,   CBM_LANG_HASKELL,    CBM_LANG_TCL,        CBM_LANG_BASH,
    };
    char long_name[CX_SPAWN_LONG_NAME];
    memset(long_name, 'n', sizeof(long_name) - 1);
    long_name[sizeof(long_name) - 1] = '\0';
    const char *const callees[] = {
        "sp.run",       "sp.check_output",
        "sp",           "run",
        "cp.spawn",     "cp.exec",
        "spawn",        "exec",
        "exec.Command", "os.exec",
        "os.system",    "system",
        "source",       "missing",
        "missing.run",  "a::b",
        ".run",         "",
        "callProcess",  "Open3.popen3",
        long_name,
    };
    int rows_count = (int)(sizeof(rows) / sizeof(rows[0]));
    int others_count = (int)(sizeof(others) / sizeof(others[0]));
    int spawns = 0;
    for (size_t l = 0; l < sizeof(languages) / sizeof(languages[0]); l++) {
        for (size_t c = 0; c < sizeof(callees) / sizeof(callees[0]); c++) {
            const cbm_spawn_api_t *read =
                cbm_spawn_match(languages[l], callees[c], rows, rows_count);
            const cbm_spawn_api_t *read_other =
                cbm_spawn_match(languages[l], callees[c], others, others_count);
            cbm_spawn_file_begin(rows, rows_count);
            ASSERT_TRUE(cbm_spawn_match(languages[l], callees[c], rows, rows_count) == read);
            ASSERT_TRUE(cbm_spawn_match(languages[l], callees[c], rows, rows_count) == read);
            ASSERT_TRUE(cbm_spawn_match(languages[l], callees[c], others, others_count) ==
                        read_other);
            ASSERT_TRUE(cbm_spawn_match(languages[l], callees[c], NULL, 0) ==
                        cbm_spawn_match(languages[l], callees[c], others, 0));
            cbm_spawn_file_end();
            spawns += read != NULL;
        }
    }
    /* Both rule families answered, so the comparison is not of NULL with NULL. */
    ASSERT_GTE(spawns, 8);
    ASSERT_NOT_NULL(cbm_spawn_match(CBM_LANG_PYTHON, "sp.run", rows, rows_count));
    ASSERT_NOT_NULL(cbm_spawn_match(CBM_LANG_JAVASCRIPT, "spawn", rows, rows_count));
    ASSERT_TRUE(cbm_spawn_match(CBM_LANG_JAVASCRIPT, "spawn", others, others_count) == NULL);
    PASS();
}

/* A function of route registrations asks, for each, what its receiver was bound to: a
 * parameter no statement binds, a local bound once at the top, and groups bound just before
 * their route. Each answer is a binary search, so the work is near linear, not linear. */
static const char *cx_line_go_route(char *out, size_t cap, int i) {
    snprintf(out, cap, "  r.GET(\"/p%d\", h)\n", i);
    return out;
}
static const char *cx_line_go_group(char *out, size_t cap, int i) {
    snprintf(out, cap, "  g%d := r.Group(\"/g%d\")\n  g%d.GET(\"/x\", h)\n", i, i, i);
    return out;
}
TEST(complexity_go_route_bindings_are_near_linear) {
    uint64_t param_base = 0;
    uint64_t local_base = 0;
    uint64_t group_base = 0;
    double param =
        cx_extract_ratio(CBM_LANG_GO, "routes.go", "package main\nfunc Register(r Router) {\n",
                         cx_line_go_route, "}\n", CBM_RESOLVE_STAT_LOOKUP_PROBES, &param_base);
    double local = cx_extract_ratio(
        CBM_LANG_GO, "routes.go", "package main\nfunc Register() {\n  r := New()\n",
        cx_line_go_route, "}\n", CBM_RESOLVE_STAT_LOOKUP_PROBES, &local_base);
    double group =
        cx_extract_ratio(CBM_LANG_GO, "routes.go", "package main\nfunc Register(r Router) {\n",
                         cx_line_go_group, "}\n", CBM_RESOLVE_STAT_LOOKUP_PROBES, &group_base);
    ASSERT_GTE(param_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(local_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(group_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(param >= CX_RATIO_LO && param <= CX_RATIO_HI);
    ASSERT_TRUE(local >= CX_RATIO_LO && local <= CX_RATIO_HI);
    ASSERT_TRUE(group >= CX_RATIO_LO && group <= CX_RATIO_HI);
    PASS();
}

/* C++ namespace alias expansion (#2388): growing past the old 16-entry cap
 * must stay O(1) per lookup for file-scope aliases (including oldest-alias
 * lookups), unique sequential local aliases, and reused-name local aliases
 * whose expired entries must unwind rather than grow the collision chain. */
static const char *cx_line_cpp_file_alias(char *out, size_t cap, int i) {
    snprintf(out, cap, "namespace a_%d = ns_%d;\nint f_%d() { a_0::go(); return a_%d::go(); }\n", i,
             i, i, i);
    return out;
}
static const char *cx_line_cpp_scoped_alias(char *out, size_t cap, int i) {
    snprintf(out, cap, "int g_%d() { namespace loc_%d = ns_%d; return loc_%d::go(); }\n", i, i, i,
             i);
    return out;
}
static const char *cx_line_cpp_reused_scoped_alias(char *out, size_t cap, int i) {
    snprintf(out, cap, "int h_%d() { { namespace loc = ns_%d; } return loc::go(); }\n", i, i);
    return out;
}
TEST(complexity_cpp_ns_alias_lookup_is_linear) {
    uint64_t file_base = 0;
    uint64_t scoped_base = 0;
    uint64_t reused_base = 0;
    double file_ratio =
        cx_extract_ratio(CBM_LANG_CPP, "file_aliases.cpp", "", cx_line_cpp_file_alias, "",
                         CBM_RESOLVE_STAT_LOOKUP_PROBES, &file_base);
    double scoped_ratio =
        cx_extract_ratio(CBM_LANG_CPP, "scoped_aliases.cpp", "", cx_line_cpp_scoped_alias, "",
                         CBM_RESOLVE_STAT_LOOKUP_PROBES, &scoped_base);
    double reused_ratio = cx_extract_ratio(
        CBM_LANG_CPP, "reused_aliases.cpp", "namespace loc = outer_ns;\n",
        cx_line_cpp_reused_scoped_alias, "", CBM_RESOLVE_STAT_LOOKUP_PROBES, &reused_base);
    ASSERT_GTE(file_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(scoped_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(reused_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(file_ratio >= CX_RATIO_LO && file_ratio <= CX_RATIO_HI);
    ASSERT_TRUE(scoped_ratio >= CX_RATIO_LO && scoped_ratio <= CX_RATIO_HI);
    ASSERT_TRUE(reused_ratio >= CX_RATIO_LO && reused_ratio <= CX_RATIO_HI);
    PASS();
}

/* ── Language passes: imports and registrations found by name ───────────
 * Extraction runs the file's own language pass in-process. Its searches of the
 * import table and the registry charge lsp_work.h, one step per row compared or
 * copied, so a pass that searches per definition or per use shows about 4x when
 * the rows double, and one that asks by name about 2x. */
static uint64_t cx_fnv(uint64_t hash, const char *text) {
    for (const char *at = text ? text : "\x01"; *at; at++)
        hash = (hash ^ (unsigned char)*at) * UINT64_C(0x100000001B3);
    return (hash ^ 0xff) * UINT64_C(0x100000001B3);
}

/* What the pass resolved, in order: a change of answer changes this digest. */
static uint64_t cx_resolved_digest(const CBMResolvedCallArray *calls) {
    uint64_t hash = UINT64_C(0xcbf29ce484222325);
    for (int i = 0; i < calls->count; i++) {
        const CBMResolvedCall *call = &calls->items[i];
        char numbers[64];
        snprintf(numbers, sizeof(numbers), "%d:%u:%u:%.3f", (int)call->kind, call->site_start_byte,
                 call->site_end_byte, (double)call->confidence);
        hash = cx_fnv(hash, call->caller_qn);
        hash = cx_fnv(hash, call->callee_qn);
        hash = cx_fnv(hash, call->strategy);
        hash = cx_fnv(hash, call->reason);
        hash = cx_fnv(hash, numbers);
    }
    return hash;
}

static uint64_t cx_lsp_steps_of(CBMLanguage language, const char *path, const char *source,
                                int *resolved, uint64_t *digest) {
    (void)cbm_lsp_work_take();
    CBMFileResult *result =
        cbm_extract_file(source, (int)strlen(source), language, "test", path, 0, NULL, NULL);
    uint64_t work = cbm_lsp_work_take();
    *resolved = result ? result->resolved_calls.count : -1;
    *digest = result ? cx_resolved_digest(&result->resolved_calls) : 0;
    if (!result || result->lsp_skipped)
        work = 0;
    if (result)
        cbm_free_result(result);
    return work;
}

static uint64_t cx_extract_lsp_steps(CBMLanguage language, const char *path, const char *head,
                                     CxLineFn line, const char *tail, int lines, int *resolved,
                                     uint64_t *digest) {
    char *source = cx_lines_text(head, line, tail, lines);
    if (!source)
        return 0;
    uint64_t work = cx_lsp_steps_of(language, path, source, resolved, digest);
    free(source);
    return work;
}

/* Steps at twice the rows over steps at CX_BINDING_LINES rows; *base gets the latter.
 * The resolved rows and their digest are printed so two builds can be compared. */
static double cx_pass_ratio(CBMLanguage language, const char *path, const char *head, CxLineFn line,
                            const char *tail, uint64_t *base) {
    int resolved[2];
    uint64_t digest[2];
    uint64_t first = cx_extract_lsp_steps(language, path, head, line, tail, CX_BINDING_LINES,
                                          &resolved[0], &digest[0]);
    uint64_t second = cx_extract_lsp_steps(language, path, head, line, tail, CX_BINDING_LINES * 2,
                                           &resolved[1], &digest[1]);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    %s lsp steps %llu -> %llu (ratio %.2f); resolved %d/%016llx, %d/%016llx\n", path,
           (unsigned long long)first, (unsigned long long)second, ratio, resolved[0],
           (unsigned long long)digest[0], resolved[1], (unsigned long long)digest[1]);
    *base = first;
    return ratio;
}

/* The table says the same whichever way a name is found. */
TEST(complexity_name_rows_answer_as_a_scan_does) {
    enum { COUNT = 64 };
    const char *names[COUNT];
    char storage[COUNT][8];
    for (int i = 0; i < COUNT; i++) {
        snprintf(storage[i], sizeof(storage[i]), "n%d", i % 7);
        names[i] = i % 11 == 5 ? NULL : storage[i];
    }
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMNameRows rows = {0};
    bool same = true;
    /* Both short of the threshold and past it; the table may grow between questions. */
    for (int count = 1; count <= COUNT; count++) {
        for (int v = 0; v < 8; v++) {
            char name[8];
            snprintf(name, sizeof(name), "n%d", v);
            int expected = -1;
            for (int i = 0; i < count && expected < 0; i++)
                if (names[i] && !strcmp(names[i], name))
                    expected = i;
            int got = cbm_name_rows_first(&rows, &arena, names, count, name);
            while (same && expected >= 0) {
                same = got == expected;
                int after = -1;
                for (int i = expected + 1; i < count && after < 0; i++)
                    if (names[i] && !strcmp(names[i], name))
                        after = i;
                got = cbm_name_rows_next(&rows, names, count, name, got);
                expected = after;
            }
            same = same && got == -1;
        }
    }
    cbm_arena_destroy(&arena);
    ASSERT_TRUE(same);
    PASS();
}

/* Python's own pass copied its import table on every import, joined each import
 * to every import statement of the module and each statement's items to every
 * import, and scanned the table for each reference. */
static const char *cx_line_py_import_pair(char *out, size_t cap, int i) {
    snprintf(out, cap, "import pkg_%d.part\nfrom mod_%d import name_%d\nname_%d()\n", i, i, i, i);
    return out;
}
static const char *cx_line_py_from_item(char *out, size_t cap, int i) {
    snprintf(out, cap, "    name_%d,\n", i);
    return out;
}
TEST(complexity_python_pass_import_join_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_PYTHON, "pairs.py", "", cx_line_py_import_pair, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* Every elif sees what the conditions before it bound; each bound them all again. */
static const char *cx_line_py_elif(char *out, size_t cap, int i) {
    snprintf(out, cap, "    elif (y%d := x):\n        y%d.go()\n", i, i);
    return out;
}
TEST(complexity_python_pass_elif_chain_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_PYTHON, "elif.py", "def f(x):\n    if x:\n        pass\n",
                                 cx_line_py_elif, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* `import pkg.part_0`, `import pkg.part_1`, .. all bind pkg: each statement asked
 * every row of the name, at the top of the module and in functions. */
static const char *cx_line_py_one_package(char *out, size_t cap, int i) {
    snprintf(out, cap, "import pkg.part_%d\npkg.part_%d.run()\n", i, i);
    return out;
}
static const char *cx_line_py_one_package_def(char *out, size_t cap, int i) {
    snprintf(out, cap, "def use_%d(x):\n    import pkg.part_%d\n    pkg.part_%d.run()\n", i, i, i);
    return out;
}
TEST(complexity_python_pass_imports_of_one_package_are_linear) {
    uint64_t top_base = 0;
    uint64_t def_base = 0;
    double top =
        cx_pass_ratio(CBM_LANG_PYTHON, "package.py", "", cx_line_py_one_package, "", &top_base);
    double def = cx_pass_ratio(CBM_LANG_PYTHON, "package_defs.py", "", cx_line_py_one_package_def,
                               "", &def_base);
    ASSERT_GTE(top_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(def_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(top >= CX_RATIO_LO && top <= CX_RATIO_HI);
    ASSERT_TRUE(def >= CX_RATIO_LO && def <= CX_RATIO_HI);
    PASS();
}
/* `x.a.run()` with x: Library[Cart] asks what else the function uses through x.a:
 * one walk per function files that, whatever the attributes and their order. */
static const char *cx_line_py_type_argument(char *out, size_t cap, int i) {
    snprintf(out, cap, "    x.a.run()\n    y.b.run()\n    d%d = x.a\n    d%d.run()\n", i, i);
    return out;
}
TEST(complexity_python_pass_type_argument_uses_are_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_PYTHON, "argument.py",
                                 "from lib import Library\n\n\nclass Cart:\n    def run(self):\n"
                                 "        return 1\n\n\n"
                                 "def f(x: Library[Cart], y: Library[Cart]):\n",
                                 cx_line_py_type_argument, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES * 8);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* A named lambda is resolved again at each call, with what the function that
 * defines it uses; the calling function's own uses are asked in between. */
static const char *cx_line_py_lambda_call(char *out, size_t cap, int i) {
    (void)i;
    snprintf(out, cap, "    h()\n    x.a.run()\n");
    return out;
}
TEST(complexity_python_pass_lambda_of_another_function_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_PYTHON, "replay.py",
                                 "from lib import Library\n\n\nclass Cart:\n    def run(self):\n"
                                 "        return 1\n\n\n"
                                 "def g(x: Library[Cart]):\n    h = lambda: x.a.run()\n"
                                 "    return h\n\n\ndef f(x: Library[Cart]):\n",
                                 cx_line_py_lambda_call, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES * 4);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* Work of a file with `layers` layers of four classes, each with every class of
 * the layer before as a base. */
static uint64_t cx_py_layers_steps(int layers) {
    enum { WIDTH = 4 };
    size_t room = (size_t)layers * WIDTH * CX_BINDING_LINE_ROOM + CX_BINDING_LINE_ROOM * 4;
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = (size_t)snprintf(source, room, "from lib import Library\n");
    for (int i = 0; i < layers; i++) {
        for (int j = 0; j < WIDTH; j++) {
            length += (size_t)snprintf(source + length, room - length, "class L%d_%d", i, j);
            for (int b = 0; i > 0 && b < WIDTH; b++)
                length += (size_t)snprintf(source + length, room - length, "%sL%d_%d",
                                           b ? ", " : "(", i - 1, b);
            length += (size_t)snprintf(source + length, room - length, "%s:\n    pass\n",
                                       i > 0 ? ")" : "");
        }
    }
    snprintf(source + length, room - length,
             "def f(x: Library[L%d_0], y: L%d_0):\n    x.a.nope()\n    z = y.nope\n", layers - 1,
             layers - 1);
    int resolved = 0;
    uint64_t digest = 0;
    uint64_t steps = cx_lsp_steps_of(CBM_LANG_PYTHON, "layers.py", source, &resolved, &digest);
    free(source);
    return steps;
}
TEST(complexity_python_pass_shared_bases_are_asked_once) {
    enum { LAYERS = 5 };
    uint64_t first = cx_py_layers_steps(LAYERS);
    uint64_t second = cx_py_layers_steps(LAYERS * 2);
    printf("    layers of bases: steps %llu -> %llu\n", (unsigned long long)first,
           (unsigned long long)second);
    ASSERT_GT(first, (uint64_t)0);
    /* The class walk merges orders, so it grows faster than the layers do. */
    ASSERT_LTE(second, first * 8);
    PASS();
}
/* A class nested in n others: its module is found from one copy of its name. */
static uint64_t cx_py_nested_base_steps(int depth) {
    CBMArena arena;
    cbm_arena_init(&arena);
    size_t room = (size_t)depth * 4 + 32;
    char *qn = cbm_arena_alloc(&arena, room);
    if (!qn) {
        cbm_arena_destroy(&arena);
        return 0;
    }
    size_t length = (size_t)snprintf(qn, room, "proj.mod");
    for (int i = 0; i < depth; i++)
        length += (size_t)snprintf(qn + length, room - length, ".Nst");
    CBMLSPDef def = {0};
    def.qualified_name = qn;
    def.short_name = "Nst";
    def.label = "Class";
    def.def_module_qn = "proj.mod";
    def.embedded_types = "Unknown";
    def.lang = CBM_LANG_PYTHON;
    (void)cbm_lsp_work_take();
    CBMTypeRegistry *reg = cbm_py_build_cross_registry(&arena, &def, 1);
    uint64_t steps = cbm_lsp_work_take();
    cbm_arena_destroy(&arena);
    return reg ? steps : 0;
}
TEST(complexity_python_nested_class_base_lookup_is_linear) {
    uint64_t first = cx_py_nested_base_steps(CX_BINDING_LINES);
    uint64_t second = cx_py_nested_base_steps(CX_BINDING_LINES * 2);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    nested class: steps %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* Many imports of one package that the project does not hold: the file's import
 * map asks once what they bind. */
static const char *cx_line_py_outside_package(char *out, size_t cap, int i) {
    snprintf(out, cap, "import google.part_%d\n", i);
    return out;
}
static uint64_t cx_py_import_map_steps(int lines, int *count) {
    char *source = cx_lines_text("", cx_line_py_outside_package, "", lines);
    CBMFileResult *result = source ? cbm_extract_file(source, (int)strlen(source), CBM_LANG_PYTHON,
                                                      "proj", "use.py", 0, NULL, NULL)
                                   : NULL;
    cbm_gbuf_t *gbuf = cbm_gbuf_new("proj", "/unused");
    const char **keys = NULL;
    const char **vals = NULL;
    uint64_t steps = 0;
    *count = -1;
    if (result && gbuf && result->imports.count == lines) {
        (void)cbm_lsp_work_take();
        cbm_pxc_build_import_map_ex(gbuf, NULL, "proj", "use.py", CBM_LANG_PYTHON, result, true,
                                    &keys, &vals, count);
        steps = cbm_lsp_work_take();
        cbm_pxc_free_import_map(keys, vals, *count);
    }
    cbm_gbuf_free(gbuf);
    if (result)
        cbm_free_result(result);
    free(source);
    return steps;
}
TEST(complexity_python_import_map_of_one_outside_package_is_linear) {
    int counts[2];
    uint64_t first = cx_py_import_map_steps(CX_BINDING_LINES, &counts[0]);
    uint64_t second = cx_py_import_map_steps(CX_BINDING_LINES * 2, &counts[1]);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    import map: steps %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_EQ(counts[0], 0);
    ASSERT_EQ(counts[1], 0);
    ASSERT_GTE(first, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* One statement can hold them all: generated SDK packages re-export thousands of names. */
TEST(complexity_python_pass_wide_from_import_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_PYTHON, "reexport.py", "from .models import (\n",
                                 cx_line_py_from_item, ")\n", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Imports, then a use of each: every use scanned the imports. */
typedef struct {
    CBMLanguage language;
    const char *path, *head, *imported, *middle, *used, *tail;
} CxImportShape;

static uint64_t cx_import_shape_steps(const CxImportShape *shape, int lines, int *resolved,
                                      uint64_t *digest) {
    size_t room = strlen(shape->head) + strlen(shape->middle) + strlen(shape->tail) +
                  (size_t)lines * CX_BINDING_LINE_ROOM * 2 + 1;
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = (size_t)snprintf(source, room, "%s", shape->head);
    for (int i = 0; i < lines; i++)
        length += (size_t)snprintf(source + length, room - length, shape->imported, i, i);
    length += (size_t)snprintf(source + length, room - length, "%s", shape->middle);
    for (int i = 0; i < lines; i++)
        length += (size_t)snprintf(source + length, room - length, shape->used, i, i);
    (void)snprintf(source + length, room - length, "%s", shape->tail);
    uint64_t work = cx_lsp_steps_of(shape->language, shape->path, source, resolved, digest);
    free(source);
    return work;
}

static double cx_import_shape_ratio(const CxImportShape *shape, int lines, uint64_t *base) {
    int resolved[2];
    uint64_t digest[2];
    uint64_t first = cx_import_shape_steps(shape, lines, &resolved[0], &digest[0]);
    uint64_t second = cx_import_shape_steps(shape, lines * 2, &resolved[1], &digest[1]);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    %s lsp steps %llu -> %llu (ratio %.2f); resolved %d/%016llx, %d/%016llx\n",
           shape->path, (unsigned long long)first, (unsigned long long)second, ratio, resolved[0],
           (unsigned long long)digest[0], resolved[1], (unsigned long long)digest[1]);
    *base = first;
    return ratio;
}

/* Two classes in turn for one name, and a member of theirs on every line; then a
 * class of its own on every line, and one member. */
TEST(complexity_python_pass_type_argument_answers_are_kept) {
    static const CxImportShape shape = {
        CBM_LANG_PYTHON,
        "turns.py",
        "from lib import Library\n\n\nclass Cart:\n",
        "    def m%d(self):\n        return %d\n",
        "\n\nclass Order(Cart):\n    pass\n\n\ndef f(z):\n",
        "    x: Library[Cart] = z\n    x.a.m%d()\n    x: Library[Order] = z\n    x.a.m%d()\n",
        ""};
    static const CxImportShape classes = {
        CBM_LANG_PYTHON,
        "classes.py",
        "from lib import Library\n\n\nclass Cart:\n    def run(self):\n        return 1\n\n\n",
        "class C%d(Cart):\n    n = %d\n",
        "\n\ndef f(z):\n",
        "    x: Library[C%d] = z\n    x.a.run(%d)\n",
        ""};
    uint64_t base = 0;
    uint64_t classes_base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    double classes_ratio = cx_import_shape_ratio(&classes, CX_BINDING_LINES, &classes_base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES * 4);
    ASSERT_GTE(classes_base, (uint64_t)CX_BINDING_LINES * 2);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    ASSERT_TRUE(classes_ratio >= CX_RATIO_LO && classes_ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_go_import_uses_are_linear) {
    static const CxImportShape shape = {CBM_LANG_GO,
                                        "uses.go",
                                        "package p\nimport (\n",
                                        "\tq%d \"example.com/q%d\"\n",
                                        ")\nfunc F() {\n",
                                        "\tq%d.G()\n",
                                        "}\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Go's own pass looked for each method's receiver among all the file's types, and
 * patched each alias, interface and struct after a scan of the registry. */
static const char *cx_line_go_types(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "type T%d struct{ A int }\ntype U%d = T%d\ntype I%d interface{ M() int }\n"
             "func (t T%d) M() int { return t.A }\n",
             i, i, i, i, i);
    return out;
}
TEST(complexity_go_pass_registration_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_GO, "types.go", "package p\n", cx_line_go_types, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Each generic function patched the first registration of its name after a scan. */
static const char *cx_line_go_generic(char *out, size_t cap, int i) {
    snprintf(out, cap, "func F%d[T any](a T) T { return a }\n", i);
    return out;
}
TEST(complexity_go_generic_registration_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_GO, "generic.go", "package p\n", cx_line_go_generic, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* The text kept for the fields of one declaration of `n` names, under a comment of
 * `n` lines, of a struct of `n` members. 0 on failure. */
static uint64_t cx_go_field_text(int n) {
    enum { LINE = 32 };
    size_t room = (size_t)n * LINE * 3 + CX_BINDING_LINE_ROOM;
    char *source = malloc(room);
    if (!source)
        return 0;
    size_t length = (size_t)snprintf(source, room, "package p\n\ntype T struct {\n");
    for (int i = 0; i < n; i++)
        length += (size_t)snprintf(source + length, room - length, "\t// line %d\n", i);
    for (int i = 0; i < n; i++)
        length += (size_t)snprintf(source + length, room - length, "%sn%d", i ? ", " : "\t", i);
    length += (size_t)snprintf(source + length, room - length, " struct {\n");
    for (int i = 0; i < n; i++)
        length += (size_t)snprintf(source + length, room - length, "\t\tm%d int\n", i);
    (void)snprintf(source + length, room - length, "\t}\n}\n");
    CBMFileResult *result = cbm_extract_file(source, (int)strlen(source), CBM_LANG_GO, "proj",
                                             "names.go", 0, NULL, NULL);
    uint64_t bytes = 0;
    int fields = 0;
    for (int i = 0; result && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        bytes += (d->docstring ? strlen(d->docstring) : 0) +
                 (d->return_type ? strlen(d->return_type) : 0);
        fields += strcmp(d->label, "Field") == 0;
    }
    if (result)
        cbm_free_result(result);
    free(source);
    return fields >= n ? bytes : 0;
}
TEST(complexity_go_field_text_is_linear) {
    enum { NAMES = 300 };
    uint64_t first = cx_go_field_text(NAMES);
    uint64_t second = cx_go_field_text(NAMES * 2);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    go field text: bytes %llu -> %llu (ratio %.2f)\n", (unsigned long long)first,
           (unsigned long long)second, ratio);
    ASSERT_GTE(first, (uint64_t)NAMES * 8);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_java_import_uses_are_linear) {
    static const CxImportShape shape = {CBM_LANG_JAVA,
                                        "Uses.java",
                                        "",
                                        "import p.q%d.R%d;\n",
                                        "public class Uses { void f() {\n",
                                        "  R%d.call();\n",
                                        "} }\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
/* Each call also does work that does not grow with the file (it asks the standard
 * library), so the static imports' scan only dominates at a larger size. */
TEST(complexity_java_static_import_uses_are_linear) {
    enum { STATIC_IMPORT_LINES = 4500 };
    static const CxImportShape shape = {CBM_LANG_JAVA,
                                        "Statics.java",
                                        "",
                                        "import static p.Q%d.m%d;\n",
                                        "public class Statics { void f() {\n",
                                        "  m%d();\n",
                                        "} }\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, STATIC_IMPORT_LINES, &base);
    ASSERT_GTE(base, (uint64_t)STATIC_IMPORT_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Java's own pass looked for each class among all registered types to fill its
 * bases and fields, and for each method among all registered functions. */
static const char *cx_line_java_class(char *out, size_t cap, int i) {
    snprintf(out, cap, "class C%d extends B { int f; void m(int a) { } }\n", i);
    return out;
}
TEST(complexity_java_class_registration_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_JAVA, "Classes.java", "", cx_line_java_class, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* A type name no import explains looked through every registered type. */
static const char *cx_line_java_unknown_type(char *out, size_t cap, int i) {
    snprintf(out, cap, "class A%d { Unknown%d field; Unknown%d get() { return field; } }\n", i, i,
             i);
    return out;
}
TEST(complexity_java_short_name_fallback_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_JAVA, "Types.java", "", cx_line_java_unknown_type, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* The tail index must answer what the scan answers, duplicates and later indexes included. */
static int cx_type_row(const CBMTypeRegistry *reg, const char *name) {
    const CBMRegisteredType *found = cbm_registry_lookup_type(reg, name);
    return found ? (int)(found - reg->types) : -1;
}
static int cx_func_row(const CBMTypeRegistry *reg, const char *name) {
    const CBMRegisteredFunc *found = cbm_registry_lookup_func(reg, name);
    return found ? (int)(found - reg->funcs) : -1;
}
TEST(complexity_registry_tail_answers_as_a_scan_does) {
    enum { ROWS = 600, NAMES = 250, INDEX_AT = 200, PROBE_STEP = 37 };
    CBMArena arena, tail_arena, idx_arena;
    cbm_arena_init(&arena);
    cbm_arena_init(&tail_arena);
    cbm_arena_init(&idx_arena);
    CBMTypeRegistry with, without;
    cbm_registry_init(&with, &arena);
    cbm_registry_init(&without, &arena);
    with.tail_arena = &tail_arena;
    bool memo_used = false;
    bool func_memo_used = false;
    for (int i = 0; i < ROWS; i++) {
        char name[CX_BINDING_LINE_ROOM];
        snprintf(name, sizeof(name), "t%d", i % NAMES);
        const char *qn = cbm_arena_strdup(&arena, name);
        CBMRegisteredType type = {.qualified_name = qn, .short_name = qn};
        CBMRegisteredFunc func = {.qualified_name = qn, .short_name = qn};
        cbm_registry_add_type(&with, type);
        cbm_registry_add_type(&without, type);
        cbm_registry_add_func(&with, func);
        cbm_registry_add_func(&without, func);
        if (i == INDEX_AT) {
            cbm_registry_finalize_into(&with, &idx_arena);
            cbm_registry_finalize_into(&without, &idx_arena);
        }
        memo_used = memo_used || with.type_tail.synced > with.type_tail.start;
        func_memo_used = func_memo_used || with.func_tail.synced > with.func_tail.start;
        for (int probe = 0; probe < NAMES + PROBE_STEP; probe += PROBE_STEP) {
            char ask[CX_BINDING_LINE_ROOM];
            snprintf(ask, sizeof(ask), "t%d", probe);
            ASSERT_EQ(cx_type_row(&with, ask), cx_type_row(&without, ask));
            ASSERT_EQ(cx_func_row(&with, ask), cx_func_row(&without, ask));
            const CBMRegisteredType *own_with = cbm_registry_first_own_type(&with, ask);
            const CBMRegisteredType *own_without = cbm_registry_first_own_type(&without, ask);
            ASSERT_EQ(own_with ? (int)(own_with - with.types) : -1,
                      own_without ? (int)(own_without - without.types) : -1);
            const CBMRegisteredFunc *fn_with = cbm_registry_first_own_func(&with, ask);
            const CBMRegisteredFunc *fn_without = cbm_registry_first_own_func(&without, ask);
            ASSERT_EQ(fn_with ? (int)(fn_with - with.funcs) : -1,
                      fn_without ? (int)(fn_without - without.funcs) : -1);
        }
    }
    ASSERT_TRUE(memo_used);
    ASSERT_TRUE(func_memo_used);
    cbm_arena_destroy(&idx_arena);
    cbm_arena_destroy(&tail_arena);
    cbm_arena_destroy(&arena);
    PASS();
}
TEST(complexity_kotlin_import_uses_are_linear) {
    static const CxImportShape shape = {
        CBM_LANG_KOTLIN, "uses.kt",        "package p\n", "import q.r%d.S%d\n",
        "fun f() {\n",   "  S%d.call()\n", "}\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* A file of classes: each one's registration looked at all that were registered before. */
static const char *cx_line_kotlin_class(char *out, size_t cap, int i) {
    snprintf(out, cap, "class C%d { val x: Int = 1\n fun f(a: Int): Int = a }\n", i);
    return out;
}
TEST(complexity_kotlin_class_registration_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_KOTLIN, "classes.kt", "package p\n", cx_line_kotlin_class,
                                 "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_ts_import_uses_are_linear) {
    static const CxImportShape typescript = {
        CBM_LANG_TYPESCRIPT, "uses.ts", "", "import { n_%d } from './m_%d';\n", "",
        "n_%d();\n",         ""};
    static const CxImportShape javascript = {
        CBM_LANG_JAVASCRIPT, "uses.js", "", "import { n_%d } from './m_%d.js';\n", "",
        "n_%d();\n",         ""};
    uint64_t ts_base = 0;
    uint64_t js_base = 0;
    double ts_ratio = cx_import_shape_ratio(&typescript, CX_BINDING_LINES, &ts_base);
    double js_ratio = cx_import_shape_ratio(&javascript, CX_BINDING_LINES, &js_base);
    ASSERT_GTE(ts_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_GTE(js_base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ts_ratio >= CX_RATIO_LO && ts_ratio <= CX_RATIO_HI);
    ASSERT_TRUE(js_ratio >= CX_RATIO_LO && js_ratio <= CX_RATIO_HI);
    PASS();
}

/* TypeScript's own pass listed each type's methods by scanning every function,
 * and patched each class, alias, JSDoc signature and inferred return after a
 * scan of the registry. */
static const char *cx_line_ts_class(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "export class C%d { x: number = 1; m(a: number): number { return a; } }\n"
             "type A%d = C%d;\n",
             i, i, i);
    return out;
}
TEST(complexity_ts_class_registration_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_TYPESCRIPT, "classes.ts", "", cx_line_ts_class, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}
static const char *cx_line_js_function_pair(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "/** @returns {number} */\nfunction f_%d(a) { return g_%d(a); }\n"
             "function g_%d(b) { return b; }\n",
             i, i, i);
    return out;
}
TEST(complexity_js_pass_registry_lookups_are_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_JAVASCRIPT, "pairs.js", "export {};\n",
                                 cx_line_js_function_pair, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_rust_import_uses_are_linear) {
    static const CxImportShape shape = {
        CBM_LANG_RUST,  "uses.rs",      "",   "use crate::m%d::f%d;\n",
        "fn run() {\n", "    f%d();\n", "}\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Rust's registry build patched each trait, impl method and free function after a
 * scan of every registered type or function. */
static const char *cx_line_rust_items(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "pub trait T%d { fn m(&self); }\nimpl S%d { pub fn n(&self) -> i32 { 1 } }\n"
             "fn f%d() -> i32 { 1 }\n",
             i, i, i);
    return out;
}
TEST(complexity_rust_pass_registration_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_RUST, "items.rs", "", cx_line_rust_items, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Each derive and each struct's fields looked for their type among all registered. */
static const char *cx_line_rust_derive(char *out, size_t cap, int i) {
    snprintf(out, cap, "#[derive(Clone, Debug)]\npub struct S%d { pub a: i32 }\n", i);
    return out;
}
TEST(complexity_rust_derive_registration_is_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_RUST, "derive.rs", "", cx_line_rust_derive, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* C#'s own pass patched each method's parameters and return type, and each class's
 * fields, after a scan of every registered function or type. Every definition also
 * does work of its own, so the scans show at this size. */
static const char *cx_line_csharp_methods(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "class C%d { public int X; int F(int a) { return a; } int G() { return 1; } "
             "int H() { return 1; } }\n",
             i);
    return out;
}
TEST(complexity_csharp_pass_registration_is_linear) {
    enum { CSHARP_LINES = 3000 };
    int resolved[2];
    uint64_t digest[2];
    uint64_t first = cx_extract_lsp_steps(CBM_LANG_CSHARP, "methods.cs", "", cx_line_csharp_methods,
                                          "", CSHARP_LINES, &resolved[0], &digest[0]);
    uint64_t second =
        cx_extract_lsp_steps(CBM_LANG_CSHARP, "methods.cs", "", cx_line_csharp_methods, "",
                             CSHARP_LINES * 2, &resolved[1], &digest[1]);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    methods.cs lsp steps %llu -> %llu (ratio %.2f); resolved %d/%016llx, %d/%016llx\n",
           (unsigned long long)first, (unsigned long long)second, ratio, resolved[0],
           (unsigned long long)digest[0], resolved[1], (unsigned long long)digest[1]);
    ASSERT_GTE(first, (uint64_t)CSHARP_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* A mapper for every model, all of one name and in one namespace: a call asks those of
 * its receiver's type, not all of them. */
static const char *cx_line_csharp_mappers(char *out, size_t cap, int i) {
    snprintf(out, cap,
             "class M%d { } static class X%d { public static int To(this M%d m) => 1; } "
             "class U%d { int Go(M%d m) { return m.To(); } }\n",
             i, i, i, i, i);
    return out;
}
TEST(complexity_csharp_extensions_of_one_name_are_linear) {
    enum { MAPPERS = 400 };
    int resolved[2];
    uint64_t digest[2];
    uint64_t first =
        cx_extract_lsp_steps(CBM_LANG_CSHARP, "map.cs", "namespace App.Mapping {\n",
                             cx_line_csharp_mappers, "}\n", MAPPERS, &resolved[0], &digest[0]);
    uint64_t second =
        cx_extract_lsp_steps(CBM_LANG_CSHARP, "map.cs", "namespace App.Mapping {\n",
                             cx_line_csharp_mappers, "}\n", MAPPERS * 2, &resolved[1], &digest[1]);
    double ratio = cx_ratio((double)second, (double)first);
    printf("    map.cs lsp steps %llu -> %llu (ratio %.2f); resolved %d, %d\n",
           (unsigned long long)first, (unsigned long long)second, ratio, resolved[0], resolved[1]);
    ASSERT_GTE(resolved[0], MAPPERS);
    ASSERT_GTE(resolved[1], MAPPERS * 2);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

TEST(complexity_php_import_uses_are_linear) {
    static const CxImportShape shape = {CBM_LANG_PHP,
                                        "uses.php",
                                        "<?php\nnamespace App;\n",
                                        "use Lib\\A%d;\n",
                                        "function f() {\n",
                                        "  A%d::go();\n",
                                        "}\n"};
    uint64_t base = 0;
    double ratio = cx_import_shape_ratio(&shape, CX_BINDING_LINES, &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* A call to a name nothing declares looked through every registered function. */
static const char *cx_line_php_unknown_call(char *out, size_t cap, int i) {
    snprintf(out, cap, "function f_%d() { return g_%d(); }\n", i, i);
    return out;
}
/* PHP: one shared registry and one file resolved against it, `n` of a thing each time.
 * The work of both, or 0 when the file's calls are not all answered as `want` says. */
typedef struct {
    int parents; /* a chain of this many classes above Kid */
    int fields;  /* typed properties of the topmost one */
    int reads;   /* `$this->p<i>->ask()` in Kid */
    int traits;  /* traits of Kid, each with one typed property, read as `$this->q<i>` */
} CxPhpShape;

static uint64_t cx_php_shared_work(const CxPhpShape *shape) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int count = shape->parents + shape->traits + 3;
    CBMLSPDef *defs = (CBMLSPDef *)cbm_arena_calloc(&arena, (size_t)count * sizeof(*defs));
    size_t cap = ((size_t)shape->fields + (size_t)shape->reads + (size_t)shape->traits) * 48 + 512;
    char *fields = (char *)cbm_arena_calloc(&arena, cap);
    char *src = (char *)cbm_arena_calloc(&arena, cap);
    char *bases = (char *)cbm_arena_calloc(&arena, cap);
    char *kinds = (char *)cbm_arena_calloc(&arena, (size_t)shape->traits + 2);
    if (!defs || !fields || !src || !bases || !kinds) {
        cbm_arena_destroy(&arena);
        return 0;
    }
    size_t at = 0;
    for (int i = 0; i < shape->fields && at < cap; i++) {
        int w = snprintf(fields + at, cap - at, "%sp%d:\\App\\Conn", i ? "|" : "", i);
        at = w > 0 && (size_t)w < cap - at ? at + (size_t)w : cap;
    }
    int n = 0;
    defs[n++] = (CBMLSPDef){.qualified_name = "t.Conn.Conn",
                            .short_name = "Conn",
                            .label = "Class",
                            .def_module_qn = "t.Conn",
                            .namespace_name = "App",
                            .lang = CBM_LANG_PHP};
    defs[n++] = (CBMLSPDef){.qualified_name = "t.Conn.Conn.ask",
                            .short_name = "ask",
                            .label = "Method",
                            .receiver_type = "t.Conn.Conn",
                            .def_module_qn = "t.Conn",
                            .namespace_name = "App",
                            .lang = CBM_LANG_PHP};
    int top = snprintf(bases, cap, "\\App\\P%d", shape->parents - 1);
    at = top > 0 && (size_t)top < cap ? (size_t)top : cap;
    memset(kinds, 't', (size_t)shape->traits + 1);
    kinds[0] = 'e';
    for (int i = 0; i < shape->traits; i++) {
        int w = at < cap ? snprintf(bases + at, cap - at, "|\\App\\T%d", i) : 0;
        at = w > 0 && (size_t)w < cap - at ? at + (size_t)w : cap;
        defs[n++] = (CBMLSPDef){.qualified_name = cbm_arena_sprintf(&arena, "t.T%d.T%d", i, i),
                                .short_name = cbm_arena_sprintf(&arena, "T%d", i),
                                .label = "Trait",
                                .def_module_qn = cbm_arena_sprintf(&arena, "t.T%d", i),
                                .namespace_name = "App",
                                .field_defs = cbm_arena_sprintf(&arena, "q%d:\\App\\Conn", i),
                                .lang = CBM_LANG_PHP};
    }
    for (int i = 0; i <= shape->parents; i++) { /* P0 is the topmost, Kid the last */
        bool kid = i == shape->parents;
        const char *name = kid ? "Kid" : cbm_arena_sprintf(&arena, "P%d", i);
        defs[n++] =
            (CBMLSPDef){.qualified_name = cbm_arena_sprintf(&arena, "t.%s.%s", name, name),
                        .short_name = name,
                        .label = "Class",
                        .def_module_qn = cbm_arena_sprintf(&arena, "t.%s", name),
                        .namespace_name = "App",
                        .embedded_types = kid ? bases
                                          : i ? cbm_arena_sprintf(&arena, "\\App\\P%d", i - 1)
                                              : "\\Vendor\\Base",
                        .supertype_kinds = kid ? kinds : "e",
                        .field_defs = i ? NULL : fields,
                        .lang = CBM_LANG_PHP};
    }
    int head =
        snprintf(src, cap, "<?php\nnamespace App;\nclass Kid extends P%d {\nfunction f() {\n",
                 shape->parents - 1);
    at = head > 0 && (size_t)head < cap ? (size_t)head : cap;
    for (int i = 0; i < shape->reads && at < cap; i++) {
        int w = snprintf(src + at, cap - at, "$this->p%d->ask();\n", i);
        at = w > 0 && (size_t)w < cap - at ? at + (size_t)w : cap;
    }
    for (int i = 0; i < shape->traits && at < cap; i++) {
        int w = snprintf(src + at, cap - at, "$this->q%d->ask();\n", i);
        at = w > 0 && (size_t)w < cap - at ? at + (size_t)w : cap;
    }
    if (at + 5 < cap) {
        memcpy(src + at, "}\n}\n", 5);
        at += 4;
    }
    (void)cbm_lsp_work_take();
    CBMPHPCrossRegistry *shared = cbm_php_build_cross_registry(&arena, defs, n);
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, &arena);
    overlay.fallback = shared ? &shared->reg : NULL;
    CBMResolvedCallArray out = {0};
    if (shared) {
        cbm_run_php_lsp_cross_with_registry(&arena, src, (int)at, "t.Kid", &overlay, shared,
                                            &defs[n - 1], 1, NULL, NULL, 0, NULL, &out, NULL);
    }
    uint64_t work = cbm_lsp_work_take();
    int asked = 0;
    for (int i = 0; i < out.count; i++) {
        asked += strcmp(out.items[i].callee_qn, "t.Conn.Conn.ask") == 0;
    }
    int reads = shape->reads + shape->traits;
    bool answered = asked == reads;
    if (!answered) {
        fprintf(stderr, "  [php shared] answered %d of %d\n", asked, reads);
    }
    cbm_arena_destroy(&arena);
    return answered ? work : 0;
}

static bool cx_php_shared_linear(CxPhpShape once, CxPhpShape twice, const char *what) {
    uint64_t one = cx_php_shared_work(&once);
    uint64_t two = cx_php_shared_work(&twice);
    double ratio = one ? (double)two / (double)one : 0.0;
    fprintf(stderr, "  [php shared] %s: %llu, doubled %llu (%.2f)\n", what, (unsigned long long)one,
            (unsigned long long)two, ratio);
    return one > 0 && two > 0 && ratio <= CX_RATIO_HI;
}

/* A parent's properties read in a child (each found by its name, not by a look through
 * the parent's list), a property of each of many traits, and a long chain. */
TEST(complexity_php_shared_members_are_linear) {
    ASSERT_TRUE(cx_php_shared_linear((CxPhpShape){2, 1000, 1000, 0}, (CxPhpShape){2, 2000, 2000, 0},
                                     "inherited properties"));
    ASSERT_TRUE(cx_php_shared_linear((CxPhpShape){2, 1, 1, 1000}, (CxPhpShape){2, 1, 1, 2000},
                                     "properties of traits"));
    ASSERT_TRUE(
        cx_php_shared_linear((CxPhpShape){1000, 1, 1, 0}, (CxPhpShape){2000, 1, 1, 0}, "parents"));
    PASS();
}

TEST(complexity_php_short_name_fallback_is_linear) {
    uint64_t base = 0;
    double ratio =
        cx_pass_ratio(CBM_LANG_PHP, "calls.php", "<?php\n", cx_line_php_unknown_call, "", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

/* Each method's declared or documented return type patched its registration after
 * a scan of every registered function. The classes sit in namespace blocks of a
 * hundred: the class walk's fixed stack skips the children of a node wider than
 * it holds (php_lsp_collect_class_fields), so one flat list would not grow. */
enum { CX_PHP_CLASS_GROUP = 100 };
static const char *cx_line_php_returns(char *out, size_t cap, int i) {
    int at = 0;
    if (i > 0 && i % CX_PHP_CLASS_GROUP == 0)
        at = snprintf(out, cap, "}\nnamespace N%d {\n", i / CX_PHP_CLASS_GROUP);
    snprintf(out + at, cap - (size_t)at,
             "class C%d { function m(): int { return 1; }\n/** @return int */\n"
             "function n() { return 1; } }\n",
             i);
    return out;
}
TEST(complexity_php_method_returns_are_linear) {
    uint64_t base = 0;
    double ratio = cx_pass_ratio(CBM_LANG_PHP, "returns.php", "<?php\nnamespace N0 {\n",
                                 cx_line_php_returns, "}\n", &base);
    ASSERT_GTE(base, (uint64_t)CX_BINDING_LINES);
    ASSERT_TRUE(ratio >= CX_RATIO_LO && ratio <= CX_RATIO_HI);
    PASS();
}

SUITE(complexity) {
    RUN_TEST(complexity_py_module_ranges_preserve_calls_with_bounded_work);
    RUN_TEST(complexity_rescript_error_recovery_lexing_is_linear);
    RUN_TEST(complexity_vbnet_attribute_lexing_is_linear);
    RUN_TEST(complexity_replicated_modules_scale_linearly);
    RUN_TEST(complexity_perfile_registry_work_is_linear);
    RUN_TEST(complexity_infra_resolution_is_linear);
    RUN_TEST(complexity_importance_scoring_is_linear);
    RUN_TEST(complexity_shared_package_growth_stays_linear);
    RUN_TEST(complexity_ts_shared_barrel_stays_linear);
    RUN_TEST(complexity_ts_namespace_members_take_one_walk);
    RUN_TEST(complexity_ts_calls_on_imported_classes_look_imports_up_once);
    RUN_TEST(complexity_ts_shared_member_names_stay_linear);
    RUN_TEST(complexity_ts_typed_literals_cost_the_sum);
    RUN_TEST(complexity_ts_calls_on_a_default_client_look_imports_up_once);
    RUN_TEST(complexity_ts_barrel_chain_stays_linear);
    RUN_TEST(complexity_ts_barrels_share_a_star_target);
    RUN_TEST(complexity_ts_nested_barrels_times_names_stay_linear);
    RUN_TEST(complexity_py_submodule_probe_avoids_registry_scan);
    RUN_TEST(complexity_throughput_report_written);
    RUN_TEST(complexity_csharp_namespace_lookup_is_linear);
    RUN_TEST(complexity_csharp_null_conditional_chain_is_linear);
    RUN_TEST(complexity_doc_lookup_keeps_a_wide_root_cached);
    RUN_TEST(complexity_json_toplevel_object_lookup_is_linear);
    RUN_TEST(complexity_struct_field_fold_is_linear);
    RUN_TEST(complexity_receiver_type_lookup_is_linear);
    RUN_TEST(complexity_receiver_tables_of_nested_functions_are_linear);
    RUN_TEST(complexity_fortran_bound_procedure_lookup_is_linear);
    RUN_TEST(complexity_cargo_member_dependency_lookup_is_linear);
    RUN_TEST(complexity_flat_preceding_label_is_linear);
    RUN_TEST(complexity_usage_classifiers_on_deep_nesting_are_linear);
    RUN_TEST(complexity_java_can_complete_is_asked_once);
    RUN_TEST(complexity_spawn_match_is_linear_in_a_files_imports);
    RUN_TEST(complexity_spawn_file_index_answers_as_the_rows_do);
    RUN_TEST(complexity_go_route_bindings_are_near_linear);
    RUN_TEST(complexity_cpp_ns_alias_lookup_is_linear);
    RUN_TEST(complexity_name_rows_answer_as_a_scan_does);
    RUN_TEST(complexity_python_pass_import_join_is_linear);
}

/* Second half of complexity, split so the 41-test scaling battery runs across
 * two parallel workers/shards instead of straggling on sanitizer legs. */
SUITE(complexity_b) {
    RUN_TEST(complexity_python_pass_elif_chain_is_linear);
    RUN_TEST(complexity_python_pass_imports_of_one_package_are_linear);
    RUN_TEST(complexity_python_pass_type_argument_uses_are_linear);
    RUN_TEST(complexity_python_pass_type_argument_answers_are_kept);
    RUN_TEST(complexity_python_pass_lambda_of_another_function_is_linear);
    RUN_TEST(complexity_python_pass_shared_bases_are_asked_once);
    RUN_TEST(complexity_python_nested_class_base_lookup_is_linear);
    RUN_TEST(complexity_python_import_map_of_one_outside_package_is_linear);
    RUN_TEST(complexity_python_pass_wide_from_import_is_linear);
    RUN_TEST(complexity_go_import_uses_are_linear);
    RUN_TEST(complexity_go_pass_registration_is_linear);
    RUN_TEST(complexity_go_generic_registration_is_linear);
    RUN_TEST(complexity_go_field_text_is_linear);
    RUN_TEST(complexity_java_import_uses_are_linear);
    RUN_TEST(complexity_java_static_import_uses_are_linear);
    RUN_TEST(complexity_java_class_registration_is_linear);
    RUN_TEST(complexity_java_short_name_fallback_is_linear);
    RUN_TEST(complexity_registry_tail_answers_as_a_scan_does);
    RUN_TEST(complexity_kotlin_import_uses_are_linear);
    RUN_TEST(complexity_kotlin_class_registration_is_linear);
    RUN_TEST(complexity_ts_import_uses_are_linear);
    RUN_TEST(complexity_ts_class_registration_is_linear);
    RUN_TEST(complexity_js_pass_registry_lookups_are_linear);
    RUN_TEST(complexity_rust_import_uses_are_linear);
    RUN_TEST(complexity_rust_pass_registration_is_linear);
    RUN_TEST(complexity_rust_derive_registration_is_linear);
    RUN_TEST(complexity_csharp_pass_registration_is_linear);
    RUN_TEST(complexity_csharp_extensions_of_one_name_are_linear);
    RUN_TEST(complexity_php_import_uses_are_linear);
    RUN_TEST(complexity_php_short_name_fallback_is_linear);
    RUN_TEST(complexity_php_shared_members_are_linear);
    RUN_TEST(complexity_php_method_returns_are_linear);
}
