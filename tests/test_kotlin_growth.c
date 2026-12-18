/*
 * test_kotlin_growth.c -- Kotlin cross-file resolution, counted growth on both
 * routes.
 *
 * The counted work is the per-file registry work of the cross pass
 * (cbm_pxc_filter_stats: the definitions each file's run registers before it
 * resolves) and the walks that decide what each file sees of the shared
 * registry (cbm_pxc_test_reach_work). A file sees its own module, the modules
 * it imports, and for a JVM language every other module of its package. A
 * registry built per file from those costs a package of n files n x package
 * size, and n files (of n packages) that import one hub of n members n x hub
 * size. Each shape is indexed on the sequential route (one worker) at n 6, 24
 * and 96, and on the parallel route (four workers) at n 60, 120 and 240, past
 * the parallel driver's file threshold; test_route_run (test_routes.h) fails a
 * run that reports the other route.
 */
#include "../src/foundation/compat.h"
#include "../src/foundation/compat_fs.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "test_routes.h"
#include "cbm.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"
#include "lsp/lsp_work.h"

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Counted growth ──────────────────────────────────────────────────── */

typedef int (*KtsCorpus)(const char *root, int n);

/* n files in one package: class B<j> calls the previous class's method. */
static int kts_same_package(const char *root, int n) {
    char path[1200];
    char body[512];
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/p/B%d.kt", root, j);
        if (j > 0) {
            snprintf(body, sizeof(body),
                     "package p\n\nclass B%d {\n    fun val%d(x: Int): Int = x + %d\n"
                     "    fun chain(): Int {\n        val prev = B%d()\n"
                     "        return prev.val%d(1) + val%d(2)\n    }\n}\n",
                     j, j, j, j - 1, j - 1, j);
        } else {
            snprintf(body, sizeof(body),
                     "package p\n\nclass B0 {\n    fun val0(x: Int): Int = x\n"
                     "    fun chain(): Int = val0(2)\n}\n");
        }
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* One hub class b.Hub with n methods, and n files, each in a package of its
 * own (a<j>: no package is shared), that import it and call one of its
 * methods. */
static int kts_hub_import(const char *root, int n) {
    char path[1200];
    size_t cap = (size_t)n * 64 + 256;
    char *hub = malloc(cap);
    if (!hub) {
        return -1;
    }
    size_t at = (size_t)snprintf(hub, cap, "package b\n\nclass Hub {\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(hub + at, cap - at, "    fun f%d(): Int = %d\n", i, i);
    }
    snprintf(hub + at, cap - at, "}\n");
    snprintf(path, sizeof(path), "%s/src/main/kotlin/b/Hub.kt", root);
    int rc = th_write_file(path, hub);
    free(hub);
    if (rc != 0) {
        return -1;
    }
    char body[512];
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/a%d/U%d.kt", root, j, j);
        snprintf(body, sizeof(body),
                 "package a%d\n\nimport b.Hub\n\nclass U%d {\n    fun use(): Int = Hub().f%d()\n}\n",
                 j, j, j);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* n files in one package whose signatures name a type of that package: class
 * B<j> returns the previous class (the identities reach the own package). */
static int kts_same_package_sig(const char *root, int n) {
    char path[1200];
    char body[512];
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/p/B%d.kt", root, j);
        snprintf(body, sizeof(body), "package p\n\nclass B%d {\n    fun prev(): B%d = B%d()\n}\n", j,
                 j > 0 ? j - 1 : 0, j > 0 ? j - 1 : 0);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* One hub package b with n classes, and n files, each in a package of its own,
 * whose signature names one hub class (the identities reach the hub). */
static int kts_hub_sig(const char *root, int n) {
    char path[1200];
    char body[512];
    for (int i = 0; i < n; i++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/b/H%d.kt", root, i);
        snprintf(body, sizeof(body), "package b\n\nclass H%d {\n    fun f%d(): Int = %d\n}\n", i, i, i);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/a%d/U%d.kt", root, j, j);
        snprintf(body, sizeof(body),
                 "package a%d\n\nimport b.H%d\n\nclass U%d {\n    fun use(): H%d = H%d()\n}\n", j, j,
                 j, j, j);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* n packages s<j>, each with a nested class State, and n files u<j> that
 * star-import a library package and write the library's State (no project
 * type answers it; kotlinc binds lib4.State). */
static int kts_states(const char *root, int n) {
    char path[1200];
    char body[512];
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/s%d/Screen%d.kt", root, j, j);
        snprintf(body, sizeof(body),
                 "package s%d\n\nclass Screen%d {\n    class State {\n"
                 "        fun x(): Int = %d\n    }\n}\n",
                 j, j, j);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
        snprintf(path, sizeof(path), "%s/src/main/kotlin/u%d/Use%d.kt", root, j, j);
        snprintf(body, sizeof(body),
                 "package u%d\n\nimport lib4.*\n\nfun use%d(): Int {\n    val s: State = State()\n"
                 "    return s.x()\n}\n",
                 j, j);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* n packages c<j>, one file each, whose signature names the next package's
 * class: a chain n long (package j reaches every package after it). */
static int kts_chain_sig(const char *root, int n) {
    char path[1200];
    char body[512];
    for (int j = 0; j < n; j++) {
        snprintf(path, sizeof(path), "%s/src/main/kotlin/c%d/C%d.kt", root, j, j);
        if (j + 1 < n) {
            snprintf(body, sizeof(body),
                     "package c%d\n\nimport c%d.C%d\n\nclass C%d {\n    fun next(): C%d = C%d()\n}\n",
                     j, j + 1, j + 1, j, j + 1, j + 1);
        } else {
            snprintf(body, sizeof(body), "package c%d\n\nclass C%d {\n    fun next(): Int = %d\n}\n",
                     j, j, j);
        }
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* Whether source i of the interleaving shape names target j: a fixed
 * pseudo-random half, so no one numbering of the targets keeps the sources'
 * sets in runs. */
static bool kts_interleave_has(int i, int j) {
    uint32_t h = (uint32_t)i * 2654435761u ^ (uint32_t)j * 40503u;
    h ^= h >> 13;
    h *= 2246822519u;
    h ^= h >> 16;
    return (h & 1u) != 0;
}

/* k source packages s<i> and k target packages t<j>, one file each; source i's
 * class names target j's class in a signature for about half the targets. */
static int kts_interleave_sig(const char *root, int k) {
    char path[1200];
    for (int j = 0; j < k; j++) {
        char body[256];
        snprintf(path, sizeof(path), "%s/src/main/kotlin/t%d/T%d.kt", root, j, j);
        snprintf(body, sizeof(body), "package t%d\n\nclass T%d {\n    fun v(): Int = %d\n}\n", j, j, j);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    size_t cap = (size_t)k * 96 + 256;
    char *body = malloc(cap);
    if (!body) {
        return -1;
    }
    int rc = 0;
    for (int i = 0; i < k && rc == 0; i++) {
        size_t at = (size_t)snprintf(body, cap, "package s%d\n\n", i);
        for (int j = 0; j < k; j++) {
            if (kts_interleave_has(i, j)) {
                at += (size_t)snprintf(body + at, cap - at, "import t%d.T%d\n", j, j);
            }
        }
        at += (size_t)snprintf(body + at, cap - at, "\nclass S%d {\n", i);
        for (int j = 0; j < k; j++) {
            if (kts_interleave_has(i, j)) {
                at += (size_t)snprintf(body + at, cap - at, "    fun to%d(): T%d = T%d()\n", j, j, j);
            }
        }
        snprintf(body + at, cap - at, "}\n");
        snprintf(path, sizeof(path), "%s/src/main/kotlin/s%d/S%d.kt", root, i, i);
        rc = th_write_file(path, body);
    }
    free(body);
    return rc;
}
/* One file of n top-level functions (`wide`) or of one class with n methods,
 * each with two parameters of plainly named types (Int, String): each
 * parameter's type is tested against the type parameters of the declarations
 * around it. */
static int kts_wide(const char *root, int n, bool in_class) {
    char path[1200];
    snprintf(path, sizeof(path), "%s/src/main/kotlin/w/Wide.kt", root);
    size_t cap = (size_t)n * 96 + 64;
    char *body = (char *)malloc(cap);
    if (!body) {
        return -1;
    }
    size_t at = (size_t)snprintf(body, cap, "package w\n\n%s", in_class ? "class Wide {\n" : "");
    for (int j = 0; j < n && at < cap; j++) {
        at += (size_t)snprintf(body + at, cap - at, "%sfun f%d(a: Int, b: String): Int = a + %d\n",
                               in_class ? "    " : "", j, j);
    }
    if (in_class && at < cap) {
        at += (size_t)snprintf(body + at, cap - at, "}\n");
    }
    int rc = at < cap ? th_write_file(path, body) : -1;
    free(body);
    return rc;
}

static int kts_wide_file(const char *root, int n) {
    return kts_wide(root, n, false);
}

static int kts_wide_class(const char *root, int n) {
    return kts_wide(root, n, true);
}

/* Index a fresh corpus of size n on the given route (and project name,
 * unless NULL: the path's otherwise); the definitions the cross pass
 * registered per file, summed. Returns 0 on any failure, a run on the other
 * route included. */
static uint64_t kts_registered_named(KtsCorpus build, int n, test_route_t route,
                                     const char *project) {
    char root[512];
    snprintf(root, sizeof(root), "%s/cbm_kts_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(root)) {
        return 0;
    }
    uint64_t work = 0;
    if (build(root, n) == 0) {
        char db[700];
        snprintf(db, sizeof(db), "%s/kts.db", root);
        uint64_t d0 = 0;
        uint64_t d1 = 0;
        cbm_pxc_filter_stats(&d0, NULL, NULL, NULL);
        uint64_t r0 = cbm_pxc_test_reach_work();
        cbm_pipeline_t *p = cbm_pipeline_new(root, db, CBM_MODE_FULL);
        if (p && (!project || cbm_pipeline_set_project_name(p, project))) {
            if (test_route_run(p, route) == 0) {
                cbm_pxc_filter_stats(&d1, NULL, NULL, NULL);
                /* With the shared registry a file registers only its own
                 * declarations; the view's reach walks count beside them. */
                work = (d1 - d0) + (cbm_pxc_test_reach_work() - r0);
            }
        }
        if (p) {
            cbm_pipeline_free(p);
        }
    }
    th_rmtree(root);
    return work;
}

static uint64_t kts_registered(KtsCorpus build, int n, test_route_t route) {
    return kts_registered_named(build, n, route, NULL);
}

/* The bound, against the first size's run w1, linear with 25% slack. The
 * sequential route indexes n 6 / 24 / 96 (x4, x16): w2 <= 5 x w1 and
 * w3 <= 20 x w1. The parallel route starts past the driver's threshold and
 * indexes n 60 / 120 / 240 (x2, x4): w2 <= 2.5 x w1 and w3 <= 5 x w1. Linear
 * work reads the input's growth; a quadratic curve reads its square and fails
 * both checks (the first already). A zero w1 fails too: the counter must see
 * real work. */
static int kts_linear(const char *what, KtsCorpus build, test_route_t route) {
    bool seq = route == TEST_ROUTE_SEQUENTIAL;
    int n1 = seq ? 6 : 60;
    int step = seq ? 4 : 2;
    uint64_t w1 = kts_registered(build, n1, route);
    uint64_t w2 = kts_registered(build, n1 * step, route);
    uint64_t w3 = kts_registered(build, n1 * step * step, route);
    printf("\n  %s, %s route, n %d/%d/%d: registered %llu / %llu / %llu\n", what,
           seq ? "sequential" : "parallel", n1, n1 * step, n1 * step * step, (unsigned long long)w1,
           (unsigned long long)w2, (unsigned long long)w3);
    if (w1 == 0) {
        return 0;
    }
    return (double)w2 <= (double)w1 * step * 1.25 && (double)w3 <= (double)w1 * step * step * 1.25;
}

/* The engine's counted work (CBM_LSP_WORK, every name comparison of the
 * resolver primitives) for a fresh index of size n on the single-threaded
 * route, where the cross pass runs on this thread and the counter is this
 * thread's. Returns 0 on any failure. */
static uint64_t kts_engine_work(KtsCorpus build, int n) {
    char root[512];
    snprintf(root, sizeof(root), "%s/cbm_kts_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(root)) {
        return 0;
    }
    uint64_t work = 0;
    char *saved = getenv("CBM_INDEX_SINGLE_THREAD") ? strdup(getenv("CBM_INDEX_SINGLE_THREAD")) : NULL;
    if (build(root, n) == 0 && cbm_setenv("CBM_INDEX_SINGLE_THREAD", "1", 1) == 0) {
        char db[700];
        snprintf(db, sizeof(db), "%s/kts.db", root);
        (void)cbm_lsp_work_take();
        cbm_pipeline_t *p = cbm_pipeline_new(root, db, CBM_MODE_FULL);
        if (p) {
            if (cbm_pipeline_run(p) == 0) {
                work = cbm_lsp_work_take();
            }
            cbm_pipeline_free(p);
        }
    }
    if (saved) {
        cbm_setenv("CBM_INDEX_SINGLE_THREAD", saved, 1);
    } else {
        cbm_unsetenv("CBM_INDEX_SINGLE_THREAD");
    }
    free(saved);
    th_rmtree(root);
    return work;
}

/* As kts_linear's sequential bound, for the engine's counted work at n 30 /
 * 120 / 480 (x4, x16): w4 <= 5 x w1 and w16 <= 20 x w1. */
static int kts_engine_linear(const char *what, KtsCorpus build) {
    uint64_t w1 = kts_engine_work(build, 30);
    uint64_t w4 = kts_engine_work(build, 120);
    uint64_t w16 = kts_engine_work(build, 480);
    printf("\n  %s, one thread, n 30/120/480: engine work %llu / %llu / %llu\n", what,
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    if (w1 == 0) {
        return 0;
    }
    return (double)w4 <= (double)w1 * 4.0 * 1.25 && (double)w16 <= (double)w1 * 16.0 * 1.25;
}

/* The shapes whose signatures name project types: each file's identities seed
 * the reach of its view, so these see the reach walks the plain shapes above
 * cannot. */
TEST(kotlin_growth_package_signatures_sequential) {
    ASSERT_TRUE(kts_linear("one package whose signatures name its types", kts_same_package_sig,
                           TEST_ROUTE_SEQUENTIAL));
    PASS();
}

TEST(kotlin_growth_package_signatures_parallel) {
    ASSERT_TRUE(kts_linear("one package whose signatures name its types", kts_same_package_sig,
                           TEST_ROUTE_PARALLEL));
    PASS();
}

TEST(kotlin_growth_hub_signatures_sequential) {
    ASSERT_TRUE(kts_linear("n files whose signatures name a hub class", kts_hub_sig,
                           TEST_ROUTE_SEQUENTIAL));
    PASS();
}

TEST(kotlin_growth_hub_signatures_parallel) {
    ASSERT_TRUE(
        kts_linear("n files whose signatures name a hub class", kts_hub_sig, TEST_ROUTE_PARALLEL));
    PASS();
}

TEST(kotlin_growth_chain_signatures_sequential) {
    ASSERT_TRUE(kts_linear("a chain of n packages, each naming the next", kts_chain_sig,
                           TEST_ROUTE_SEQUENTIAL));
    PASS();
}

TEST(kotlin_growth_chain_signatures_parallel) {
    ASSERT_TRUE(kts_linear("a chain of n packages, each naming the next", kts_chain_sig,
                           TEST_ROUTE_PARALLEL));
    PASS();
}

/* The reach graph's counted work is a function of the definitions, not of
 * the hash tables' layout, which follows their keys: the chain at n 60 under
 * two project names (each key starts with it) counts the same, on the
 * sequential route and on the parallel. */
TEST(kotlin_growth_reach_work_independent_of_project_name) {
    static const test_route_t routes[] = {TEST_ROUTE_SEQUENTIAL, TEST_ROUTE_PARALLEL};
    for (size_t i = 0; i < sizeof(routes) / sizeof(routes[0]); i++) {
        uint64_t a = kts_registered_named(kts_chain_sig, 60, routes[i], "ktsreacha");
        uint64_t b = kts_registered_named(kts_chain_sig, 60, routes[i], "ktsreachzzqx");
        printf("\n  chain n 60, %s route: work %llu under one name, %llu under another\n",
               routes[i] == TEST_ROUTE_SEQUENTIAL ? "sequential" : "parallel",
               (unsigned long long)a, (unsigned long long)b);
        ASSERT_TRUE(a > 0);
        ASSERT_EQ(a, b);
    }
    PASS();
}

/* The limit of the reach lists: k sources each naming a pseudo-random half of
 * k targets, so the targets each source reaches interleave in any numbering.
 * The lists kept (cbm_pxc_test_kt_intervals) stay within the closure they
 * stand for: each source's module and package reach themselves and their
 * targets' packages, each target's module and package themselves. Printed at
 * k = 8 / 16 / 32: this is the shape where a list approaches its closure. */
TEST(kotlin_growth_interleaving_reach) {
    static const int sizes[] = {8, 16, 32};
    for (size_t s = 0; s < sizeof(sizes) / sizeof(sizes[0]); s++) {
        int k = sizes[s];
        uint64_t closure = 0;
        for (int i = 0; i < k; i++) {
            uint64_t h = 0;
            for (int j = 0; j < k; j++) {
                h += kts_interleave_has(i, j) ? 1u : 0u;
            }
            closure += 2 * (1 + h); /* the source's module and package */
        }
        closure += 2 * (uint64_t)k; /* each target's module and package */
        uint64_t i0 = cbm_pxc_test_kt_intervals();
        uint64_t work = kts_registered(kts_interleave_sig, k, TEST_ROUTE_SEQUENTIAL);
        uint64_t kept = cbm_pxc_test_kt_intervals() - i0;
        printf("\n  interleaving, k %d: %llu intervals kept, closure %llu entries, work %llu\n", k,
               (unsigned long long)kept, (unsigned long long)closure, (unsigned long long)work);
        ASSERT_TRUE(work > 0);
        ASSERT_TRUE(kept > 0 && kept <= closure);
    }
    PASS();
}
/* A library State from a star import beside n project packages that each
 * declare a nested State: the engine's work per file must not grow with n. */
TEST(kotlin_growth_library_state_beside_n_states) {
    ASSERT_TRUE(kts_engine_linear("n files writing a library State beside n nested States", kts_states));
    PASS();
}

/* A parameter's type is tested against the type parameters of the
 * declarations around it, not against every declaration of the file or the
 * class body: one file of n functions, or one class of n methods, costs work
 * linear in n. */
TEST(kotlin_growth_wide_file_parameters) {
    ASSERT_TRUE(kts_engine_linear("one file of n two-parameter functions", kts_wide_file));
    PASS();
}

TEST(kotlin_growth_wide_class_parameters) {
    ASSERT_TRUE(kts_engine_linear("one class of n two-parameter methods", kts_wide_class));
    PASS();
}

TEST(kotlin_growth_same_package_sequential) {
    ASSERT_TRUE(kts_linear("one package of n files", kts_same_package, TEST_ROUTE_SEQUENTIAL));
    PASS();
}

TEST(kotlin_growth_same_package_parallel) {
    ASSERT_TRUE(kts_linear("one package of n files", kts_same_package, TEST_ROUTE_PARALLEL));
    PASS();
}

TEST(kotlin_growth_hub_import_sequential) {
    ASSERT_TRUE(
        kts_linear("n files importing a hub of n members", kts_hub_import, TEST_ROUTE_SEQUENTIAL));
    PASS();
}

TEST(kotlin_growth_hub_import_parallel) {
    ASSERT_TRUE(
        kts_linear("n files importing a hub of n members", kts_hub_import, TEST_ROUTE_PARALLEL));
    PASS();
}

SUITE(kotlin_growth) {
    RUN_TEST(kotlin_growth_same_package_sequential);
    RUN_TEST(kotlin_growth_same_package_parallel);
    RUN_TEST(kotlin_growth_hub_import_sequential);
    RUN_TEST(kotlin_growth_hub_import_parallel);
    RUN_TEST(kotlin_growth_package_signatures_sequential);
    RUN_TEST(kotlin_growth_package_signatures_parallel);
    RUN_TEST(kotlin_growth_hub_signatures_sequential);
    RUN_TEST(kotlin_growth_hub_signatures_parallel);
    RUN_TEST(kotlin_growth_chain_signatures_sequential);
    RUN_TEST(kotlin_growth_chain_signatures_parallel);
    RUN_TEST(kotlin_growth_reach_work_independent_of_project_name);
    RUN_TEST(kotlin_growth_interleaving_reach);
    RUN_TEST(kotlin_growth_library_state_beside_n_states);
    RUN_TEST(kotlin_growth_wide_file_parameters);
    RUN_TEST(kotlin_growth_wide_class_parameters);
}
