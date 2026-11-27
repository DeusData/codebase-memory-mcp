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
 * size. Each shape is indexed at 1x, 4x and 16x on the sequential route (one
 * worker) and on the parallel route (two workers, past the parallel driver's
 * file threshold).
 */
#include "../src/foundation/compat.h"
#include "../src/foundation/compat_fs.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"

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

/* Index a fresh corpus of size n with the given worker count; the definitions
 * the cross pass registered per file, summed. Returns 0 on any failure. */
static uint64_t kts_registered(KtsCorpus build, int n, const char *workers) {
    char root[512];
    snprintf(root, sizeof(root), "%s/cbm_kts_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(root)) {
        return 0;
    }
    uint64_t work = 0;
    char *saved = getenv("CBM_WORKERS") ? strdup(getenv("CBM_WORKERS")) : NULL;
    char *saved_single =
        getenv("CBM_INDEX_SINGLE_THREAD") ? strdup(getenv("CBM_INDEX_SINGLE_THREAD")) : NULL;
    if (build(root, n) == 0 && cbm_setenv("CBM_WORKERS", workers, 1) == 0 &&
        cbm_unsetenv("CBM_INDEX_SINGLE_THREAD") == 0) {
        char db[700];
        snprintf(db, sizeof(db), "%s/kts.db", root);
        uint64_t d0 = 0;
        uint64_t d1 = 0;
        cbm_pxc_filter_stats(&d0, NULL, NULL, NULL);
        uint64_t r0 = cbm_pxc_test_reach_work();
        cbm_pipeline_t *p = cbm_pipeline_new(root, db, CBM_MODE_FULL);
        if (p) {
            if (cbm_pipeline_run(p) == 0) {
                cbm_pxc_filter_stats(&d1, NULL, NULL, NULL);
                /* With the shared registry a file registers only its own
                 * declarations; the view's reach walks count beside them. */
                work = (d1 - d0) + (cbm_pxc_test_reach_work() - r0);
            }
            cbm_pipeline_free(p);
        }
    }
    if (saved) {
        cbm_setenv("CBM_WORKERS", saved, 1);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    if (saved_single) {
        cbm_setenv("CBM_INDEX_SINGLE_THREAD", saved_single, 1);
    }
    free(saved);
    free(saved_single);
    th_rmtree(root);
    return work;
}

/* The bound, against the 60-file run w1: w4 <= 5 x w1 and w16 <= 20 x w1
 * (linear with 25% slack). Each shape's input grows 4x and 16x, so linear work
 * reads about 4 and 16; a quadratic curve reads 16 and 256 and fails both
 * checks (it fails the first already); a curve that grows x200 at 16x fails
 * the second. A zero w1 fails too: the counter must see real work. */
static int kts_linear(const char *what, KtsCorpus build, const char *workers) {
    uint64_t w1 = kts_registered(build, 60, workers);
    uint64_t w4 = kts_registered(build, 240, workers);
    uint64_t w16 = kts_registered(build, 960, workers);
    printf("\n  %s, %s worker(s), n 60/240/960: registered %llu / %llu / %llu\n", what, workers,
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    if (w1 == 0) {
        return 0;
    }
    return (double)w4 <= (double)w1 * 4.0 * 1.25 && (double)w16 <= (double)w1 * 16.0 * 1.25;
}

TEST(kotlin_growth_same_package_sequential) {
    ASSERT_TRUE(kts_linear("one package of n files", kts_same_package, "1"));
    PASS();
}

TEST(kotlin_growth_same_package_parallel) {
    ASSERT_TRUE(kts_linear("one package of n files", kts_same_package, "2"));
    PASS();
}

TEST(kotlin_growth_hub_import_sequential) {
    ASSERT_TRUE(kts_linear("n files importing a hub of n members", kts_hub_import, "1"));
    PASS();
}

TEST(kotlin_growth_hub_import_parallel) {
    ASSERT_TRUE(kts_linear("n files importing a hub of n members", kts_hub_import, "2"));
    PASS();
}

SUITE(kotlin_growth) {
    RUN_TEST(kotlin_growth_same_package_sequential);
    RUN_TEST(kotlin_growth_same_package_parallel);
    RUN_TEST(kotlin_growth_hub_import_sequential);
    RUN_TEST(kotlin_growth_hub_import_parallel);
}
