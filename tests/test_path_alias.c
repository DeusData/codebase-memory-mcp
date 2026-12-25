/*
 * test_path_alias.c -- Tests for build-tool path alias resolution.
 *
 * Covers the in-memory resolver (cbm_path_alias_resolve), the
 * directory-scoped collection lookup (cbm_path_alias_find_for_file),
 * and the resource-cap behaviour. Filesystem-based loading is exercised
 * indirectly via the integration test that builds a tmp tsconfig tree.
 */
#include "test_framework.h"
#include "test_helpers.h"
#include "../src/pipeline/path_alias.h"
#include "../src/foundation/compat.h"
#include "../src/foundation/compat_fs.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Build a path alias map programmatically (no file I/O), respecting the
 * specificity ordering invariant the loader establishes via qsort. */
static cbm_path_alias_map_t *make_map(const char *base_url, int count, ...) {
    cbm_path_alias_map_t *map = calloc(1, sizeof(*map));
    map->base_url = base_url ? strdup(base_url) : NULL;
    map->entries = calloc((size_t)count, sizeof(cbm_path_alias_t));
    map->count = count;

    va_list args;
    va_start(args, count);
    for (int i = 0; i < count; i++) {
        const char *alias_pattern = va_arg(args, const char *);
        const char *target_pattern = va_arg(args, const char *);
        const char *star = strchr(alias_pattern, '*');
        if (star) {
            map->entries[i].has_wildcard = true;
            map->entries[i].alias_prefix =
                cbm_strndup(alias_pattern, (size_t)(star - alias_pattern));
            map->entries[i].alias_suffix = strdup(star + 1);
        } else {
            map->entries[i].has_wildcard = false;
            map->entries[i].alias_prefix = strdup(alias_pattern);
            map->entries[i].alias_suffix = strdup("");
        }
        const char *tstar = strchr(target_pattern, '*');
        if (tstar) {
            map->entries[i].target_prefix =
                cbm_strndup(target_pattern, (size_t)(tstar - target_pattern));
            map->entries[i].target_suffix = strdup(tstar + 1);
        } else {
            map->entries[i].target_prefix = strdup(target_pattern);
            map->entries[i].target_suffix = strdup("");
        }
    }
    va_end(args);

    /* Mimic the loader's specificity sort. */
    for (int i = 0; i < count - 1; i++) {
        for (int j = i + 1; j < count; j++) {
            size_t li = strlen(map->entries[i].alias_prefix);
            size_t lj = strlen(map->entries[j].alias_prefix);
            if (lj > li) {
                cbm_path_alias_t tmp = map->entries[i];
                map->entries[i] = map->entries[j];
                map->entries[j] = tmp;
            }
        }
    }
    return map;
}

/* make_map() allocates with the C allocator, the loader through the memory
 * core, so a map built here is freed with this helper and never handed to
 * cbm_path_alias_collection_free. */
static void free_map(cbm_path_alias_map_t *map) {
    if (!map) {
        return;
    }
    for (int i = 0; i < map->count; i++) {
        free(map->entries[i].alias_prefix);
        free(map->entries[i].alias_suffix);
        free(map->entries[i].target_prefix);
        free(map->entries[i].target_suffix);
    }
    free(map->entries);
    free(map->base_url);
    free(map);
}

/* ── Basic wildcard alias ──────────────────────────────────────── */

TEST(path_alias_at_wildcard) {
    cbm_path_alias_map_t *m = make_map(NULL, 1, "@/*", "src/*");
    char *r = cbm_path_alias_resolve(m, "@/lib/auth");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/lib/auth");
    free(r);
    free_map(m);
    PASS();
}

TEST(path_alias_at_nested) {
    cbm_path_alias_map_t *m = make_map(NULL, 1, "@/*", "src/*");
    char *r = cbm_path_alias_resolve(m, "@/components/Button");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/components/Button");
    free(r);
    free_map(m);
    PASS();
}

/* ── Specificity ordering: longest matching prefix wins ────────── */

TEST(path_alias_specificity_longest_first) {
    // @/lib/* must beat @/* even though @/* would also match.
    cbm_path_alias_map_t *m =
        make_map(NULL, 2, "@/*", "src/*", "@/lib/*", "src/shared/lib/*");
    char *r = cbm_path_alias_resolve(m, "@/lib/auth");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/shared/lib/auth");
    free(r);
    /* Non-/lib paths still match the broader rule. */
    char *r2 = cbm_path_alias_resolve(m, "@/components/X");
    ASSERT_NOT_NULL(r2);
    ASSERT_STR_EQ(r2, "src/components/X");
    free(r2);
    free_map(m);
    PASS();
}

/* ── Exact match (no wildcard) ─────────────────────────────────── */

TEST(path_alias_exact_match) {
    cbm_path_alias_map_t *m = make_map(NULL, 1, "@app/config", "src/config/index");
    char *r = cbm_path_alias_resolve(m, "@app/config");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/config/index");
    free(r);
    /* Anything else under @app/ should not match. */
    char *miss = cbm_path_alias_resolve(m, "@app/other");
    ASSERT_NULL(miss);
    free_map(m);
    PASS();
}

/* ── Extension stripping ───────────────────────────────────────── */

TEST(path_alias_strips_ext) {
    cbm_path_alias_map_t *m = make_map(NULL, 1, "@/*", "src/*.ts");
    char *r = cbm_path_alias_resolve(m, "@/lib/auth");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/lib/auth");
    free(r);
    free_map(m);
    PASS();
}

/* ── baseUrl fallback for non-relative, non-package imports ────── */

TEST(path_alias_baseurl_fallback) {
    cbm_path_alias_map_t *m = make_map("src", 0);
    /* Looks like a sub-path → resolve against baseUrl. */
    char *r = cbm_path_alias_resolve(m, "lib/auth");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "src/lib/auth");
    free(r);
    /* Bare package name → not a baseUrl candidate. */
    char *miss = cbm_path_alias_resolve(m, "react");
    ASSERT_NULL(miss);
    free_map(m);
    PASS();
}

/* ── NULL safety ───────────────────────────────────────────────── */

TEST(path_alias_null_safety) {
    ASSERT_NULL(cbm_path_alias_resolve(NULL, "anything"));
    cbm_path_alias_map_t *m = make_map(NULL, 1, "@/*", "src/*");
    ASSERT_NULL(cbm_path_alias_resolve(m, NULL));
    free_map(m);
    /* Free of NULL collection is a no-op, not a crash. */
    cbm_path_alias_collection_free(NULL);
    PASS();
}

/* ── Collection lookup: nearest-ancestor scope wins ───────────── */

TEST(path_alias_find_for_file_nearest_ancestor) {
    /* Build a synthetic collection by hand: two scopes, "" (root) and
     * "apps/manager". A file inside apps/manager/src/... must pick the
     * deeper scope; a file under packages/utils must fall back to root. */
    cbm_path_alias_collection_t *coll = calloc(1, sizeof(*coll));
    coll->scopes = calloc(2, sizeof(cbm_path_alias_scope_t));
    coll->count = 2;

    /* Order matters: most specific first (loader does this via qsort). */
    coll->scopes[0].dir_prefix = strdup("apps/manager");
    coll->scopes[0].map = make_map(NULL, 1, "@/*", "src/*");

    coll->scopes[1].dir_prefix = strdup("");
    coll->scopes[1].map = make_map(NULL, 1, "@root/*", "shared/*");

    const cbm_path_alias_map_t *m1 =
        cbm_path_alias_find_for_file(coll, "apps/manager/src/lib/auth.ts");
    ASSERT_NOT_NULL(m1);
    ASSERT_EQ(m1->count, 1);
    ASSERT_STR_EQ(m1->entries[0].alias_prefix, "@/");

    const cbm_path_alias_map_t *m2 =
        cbm_path_alias_find_for_file(coll, "packages/utils/index.ts");
    ASSERT_NOT_NULL(m2);
    ASSERT_EQ(m2->count, 1);
    ASSERT_STR_EQ(m2->entries[0].alias_prefix, "@root/");

    for (int i = 0; i < coll->count; i++) {
        free(coll->scopes[i].dir_prefix);
        free_map(coll->scopes[i].map);
    }
    free(coll->scopes);
    free(coll);
    PASS();
}

/* ── End-to-end via the loader: real tsconfig in a tmp dir ─────── */

static int write_file(const char *path, const char *content) {
    FILE *f = fopen(path, "w");
    if (!f) {
        return -1;
    }
    size_t len = strlen(content);
    int rc = fwrite(content, 1, len, f) == len ? 0 : -1;
    fclose(f);
    return rc;
}

TEST(path_alias_loader_monorepo) {
    char tmpl[256];
    snprintf(tmpl, sizeof(tmpl), "/tmp/cbm_palias_XXXXXX");
    char *root = cbm_mkdtemp(tmpl);
    ASSERT_NOT_NULL(root);

    char sub[512];
    snprintf(sub, sizeof(sub), "%s/apps", root);
    cbm_mkdir(sub);
    snprintf(sub, sizeof(sub), "%s/apps/manager", root);
    cbm_mkdir(sub);

    char path[512];
    snprintf(path, sizeof(path), "%s/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@root/*\": [\"shared/*\"]\n    }\n  }\n}\n"),
              0);
    snprintf(path, sizeof(path), "%s/apps/manager/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  // monorepo subpackage\n  \"compilerOptions\": {\n"
                         "    \"paths\": {\n      \"@/*\": [\"./src/*\"]\n    }\n  },\n}\n"),
              0);

    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NOT_NULL(coll);
    ASSERT_EQ(coll->count, 2);

    /* sub-package file picks up its own tsconfig. */
    const cbm_path_alias_map_t *m =
        cbm_path_alias_find_for_file(coll, "apps/manager/src/feature/x.ts");
    ASSERT_NOT_NULL(m);
    char *r = cbm_path_alias_resolve(m, "@/lib/auth");
    ASSERT_NOT_NULL(r);
    /* Target paths in the sub-tsconfig are dir_prefix-relative. */
    ASSERT_STR_EQ(r, "apps/manager/src/lib/auth");
    free(r);

    /* Root file falls back to the root tsconfig's aliases. */
    const cbm_path_alias_map_t *m2 = cbm_path_alias_find_for_file(coll, "scripts/build.ts");
    ASSERT_NOT_NULL(m2);
    char *r2 = cbm_path_alias_resolve(m2, "@root/utils");
    ASSERT_NOT_NULL(r2);
    ASSERT_STR_EQ(r2, "shared/utils");
    free(r2);

    cbm_path_alias_collection_free(coll);

    /* Cleanup tmp tree. */
    snprintf(path, sizeof(path), "%s/apps/manager/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/apps/manager", root);
    rmdir(path);
    snprintf(path, sizeof(path), "%s/apps", root);
    rmdir(path);
    rmdir(root);
    PASS();
}

/* ── Monorepo alias climbing out of its tsconfig's directory (#730) ── */

TEST(path_alias_loader_monorepo_dotdot_climb) {
    char tmpl[256];
    snprintf(tmpl, sizeof(tmpl), "/tmp/cbm_palias_climb_XXXXXX");
    char *root = cbm_mkdtemp(tmpl);
    ASSERT_NOT_NULL(root);

    char sub[512];
    snprintf(sub, sizeof(sub), "%s/apps", root);
    cbm_mkdir(sub);
    snprintf(sub, sizeof(sub), "%s/apps/web", root);
    cbm_mkdir(sub);

    char path[512];
    snprintf(path, sizeof(path), "%s/apps/web/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@shared/*\": [\"../../packages/shared/src/*\"]\n"
                         "    }\n  }\n}\n"),
              0);

    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NOT_NULL(coll);

    const cbm_path_alias_map_t *m =
        cbm_path_alias_find_for_file(coll, "apps/web/src/feature/x.ts");
    ASSERT_NOT_NULL(m);
    char *r = cbm_path_alias_resolve(m, "@shared/utils");
    ASSERT_NOT_NULL(r);
    /* "../.." from apps/web climbs to repo root, then descends into
     * packages/shared/src — not the literal (unmatchable) "apps/web/../../..." */
    ASSERT_STR_EQ(r, "packages/shared/src/utils");
    free(r);

    cbm_path_alias_collection_free(coll);

    snprintf(path, sizeof(path), "%s/apps/web/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/apps/web", root);
    rmdir(path);
    snprintf(path, sizeof(path), "%s/apps", root);
    rmdir(path);
    rmdir(root);
    PASS();
}

/* ── Loader honors discovery exclusions (#792) ─────────────────── */

/* find_alias_files must not descend into discovery-excluded subtrees.
 * Control run first (no exclusions → both configs collected) so the
 * exclusion assertion below cannot pass vacuously. */
TEST(path_alias_loader_honors_discovery_exclusions) {
    char tmpl[256];
    snprintf(tmpl, sizeof(tmpl), "/tmp/cbm_palias_excl_XXXXXX");
    char *root = cbm_mkdtemp(tmpl);
    ASSERT_NOT_NULL(root);

    char sub[512];
    snprintf(sub, sizeof(sub), "%s/big_generated", root);
    cbm_mkdir(sub);

    char path[512];
    snprintf(path, sizeof(path), "%s/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@root/*\": [\"shared/*\"]\n    }\n  }\n}\n"),
              0);
    snprintf(path, sizeof(path), "%s/big_generated/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@gen/*\": [\"./src/*\"]\n    }\n  }\n}\n"),
              0);

    /* Control: the unexcluded loader collects BOTH configs. */
    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NOT_NULL(coll);
    ASSERT_EQ(coll->count, 2);
    cbm_path_alias_collection_free(coll);

    /* Excluding big_generated drops its config; the root one survives. */
    char *excluded[] = {(char *)"big_generated"};
    coll = cbm_load_path_aliases_excluded(root, excluded, 1);
    ASSERT_NOT_NULL(coll);
    ASSERT_EQ(coll->count, 1);
    const cbm_path_alias_map_t *m = cbm_path_alias_find_for_file(coll, "src/x.ts");
    ASSERT_NOT_NULL(m);
    char *r = cbm_path_alias_resolve(m, "@root/utils");
    ASSERT_NOT_NULL(r);
    ASSERT_STR_EQ(r, "shared/utils");
    free(r);
    cbm_path_alias_collection_free(coll);

    snprintf(path, sizeof(path), "%s/big_generated/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/big_generated", root);
    rmdir(path);
    rmdir(root);
    PASS();
}

/* ── Loader returns NULL when no configs found ─────────────────── */

TEST(path_alias_loader_no_configs) {
    char tmpl[256];
    snprintf(tmpl, sizeof(tmpl), "/tmp/cbm_palias_empty_XXXXXX");
    char *root = cbm_mkdtemp(tmpl);
    ASSERT_NOT_NULL(root);

    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NULL(coll);

    rmdir(root);
    PASS();
}

/* ── Loader does not follow a linked directory ─────────────────── */

/* The walk must not leave the repository through a link, as discovery does
 * not. A config in a real subdirectory is collected; one reachable only
 * through a link to a directory outside the tree is not. */
TEST(path_alias_loader_skips_linked_directory) {
#ifdef _WIN32
    /* symlink() does not exist on Windows, and creating a symbolic link there
     * needs a privilege an ordinary account (and the CI runner) does not hold.
     * The Windows shape of this case is a directory junction (cmd.exe mklink
     * /J), which this file has no cmd.exe fixture for; the junction case is
     * not covered here. */
    SKIP_PLATFORM("Windows: symlink() unavailable; links need a privilege");
#else
    char tmpl[256];
    snprintf(tmpl, sizeof(tmpl), "/tmp/cbm_palias_link_XXXXXX");
    char *root = cbm_mkdtemp(tmpl);
    ASSERT_NOT_NULL(root);
    char outside_tmpl[256];
    snprintf(outside_tmpl, sizeof(outside_tmpl), "/tmp/cbm_palias_outside_XXXXXX");
    char *outside = cbm_mkdtemp(outside_tmpl);
    ASSERT_NOT_NULL(outside);

    char sub[512];
    snprintf(sub, sizeof(sub), "%s/pkg", root);
    cbm_mkdir(sub);

    char path[512];
    snprintf(path, sizeof(path), "%s/pkg/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@pkg/*\": [\"./src/*\"]\n    }\n  }\n}\n"),
              0);
    snprintf(path, sizeof(path), "%s/tsconfig.json", outside);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@out/*\": [\"./src/*\"]\n    }\n  }\n}\n"),
              0);

    char link[512];
    snprintf(link, sizeof(link), "%s/linked", root);
    ASSERT_EQ(symlink(outside, link), 0);

    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NOT_NULL(coll);
    /* Only the real subdirectory contributes a scope. */
    ASSERT_EQ(coll->count, 1);
    ASSERT_STR_EQ(coll->scopes[0].dir_prefix, "pkg");
    ASSERT_NULL(cbm_path_alias_find_for_file(coll, "linked/src/x.ts"));
    cbm_path_alias_collection_free(coll);

    unlink(link);
    snprintf(path, sizeof(path), "%s/pkg/tsconfig.json", root);
    unlink(path);
    snprintf(path, sizeof(path), "%s/pkg", root);
    rmdir(path);
    rmdir(root);
    snprintf(path, sizeof(path), "%s/tsconfig.json", outside);
    unlink(path);
    rmdir(outside);
    PASS();
#endif
}

#ifdef _WIN32
/* ── Loader does not follow a directory junction (Windows) ─────── */

/* The Windows shape of the linked-directory case. A junction needs no
 * privilege (a symbolic link does), and the directory listing reports it
 * with the directory attribute, so is_dir alone would descend through it.
 * Compiled out elsewhere: cmd.exe and junctions exist only on Windows, so
 * this case runs on the Windows leg and nowhere else. */
TEST(path_alias_loader_skips_junction) {
    char root_tmpl[512];
    char outside_tmpl[512];
    snprintf(root_tmpl, sizeof(root_tmpl), "%s/cbm_palias_junction_XXXXXX", cbm_tmpdir());
    snprintf(outside_tmpl, sizeof(outside_tmpl), "%s/cbm_palias_outside_XXXXXX", cbm_tmpdir());
    char *root = cbm_mkdtemp(root_tmpl);
    ASSERT_NOT_NULL(root);
    char *outside = cbm_mkdtemp(outside_tmpl);
    ASSERT_NOT_NULL(outside);

    char sub[600];
    snprintf(sub, sizeof(sub), "%s/pkg", root);
    cbm_mkdir(sub);

    char path[700];
    snprintf(path, sizeof(path), "%s/pkg/tsconfig.json", root);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@pkg/*\": [\"./src/*\"]\n    }\n  }\n}\n"),
              0);
    snprintf(path, sizeof(path), "%s/tsconfig.json", outside);
    ASSERT_EQ(write_file(path,
                         "{\n  \"compilerOptions\": {\n    \"paths\": {\n"
                         "      \"@out/*\": [\"./src/*\"]\n    }\n  }\n}\n"),
              0);

    /* cbm_tmpdir() can expose the MSYS spelling C:/msys64/...; cmd's mklink
     * builtin treats the slash before "msys64" as another option delimiter.
     * Native backslashes are required only at this cmd.exe fixture boundary. */
    char junction[600];
    snprintf(junction, sizeof(junction), "%s/linked", root);
    char junction_native[sizeof(junction)];
    char outside_native[sizeof(outside_tmpl)];
    snprintf(junction_native, sizeof(junction_native), "%s", junction);
    snprintf(outside_native, sizeof(outside_native), "%s", outside);
    for (char *cursor = junction_native; *cursor; cursor++) {
        if (*cursor == '/') {
            *cursor = '\\';
        }
    }
    for (char *cursor = outside_native; *cursor; cursor++) {
        if (*cursor == '/') {
            *cursor = '\\';
        }
    }
    const char *junction_argv[] = {"cmd.exe",       "/d",           "/c", "mklink", "/J",
                                   junction_native, outside_native, NULL};
    ASSERT_EQ(cbm_exec_no_shell(junction_argv), 0);

    cbm_path_alias_collection_t *coll = cbm_load_path_aliases(root);
    ASSERT_NOT_NULL(coll);
    /* Only the real subdirectory contributes a scope. */
    ASSERT_EQ(coll->count, 1);
    ASSERT_STR_EQ(coll->scopes[0].dir_prefix, "pkg");
    ASSERT_NULL(cbm_path_alias_find_for_file(coll, "linked/src/x.ts"));
    cbm_path_alias_collection_free(coll);

    /* Removing the junction removes the link, not its target. */
    cbm_rmdir(junction);
    snprintf(path, sizeof(path), "%s/pkg/tsconfig.json", root);
    cbm_unlink(path);
    cbm_rmdir(sub);
    cbm_rmdir(root);
    snprintf(path, sizeof(path), "%s/tsconfig.json", outside);
    cbm_unlink(path);
    cbm_rmdir(outside);
    PASS();
}
#endif
/* ── Solution tsconfig referencing sibling configs (#3405) ─────── */

#define SOL_ROOT                                                        \
    "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"}," \
    "{\"path\":\"tsconfig.tools.json\"},{\"path\":\"./tsconfig.x.json\"}]}"
#define SOL_APP                                                                             \
    "{ /* app */ \"compilerOptions\": {\"paths\": {\"@theme/*\": [\"./src/styles/*\"]}},\n" \
    "  \"include\": [\"./src/\"], }\n"
#define SOL_TOOLS                                                      \
    "{\"compilerOptions\":{\"paths\":{\"@theme/*\":[\"./tools/styles/" \
    "*\"]}},\"include\":[\"tools\"]}"

/* A solution root, the app (src) and tools siblings, and a third sibling x.
 * src/pages/index.ts exists, so src/pages is a real nested directory. */
static void sol_write(const char *dir, const char *root, const char *x) {
    th_write_file(TH_PATH(dir, "tsconfig.json"), root);
    th_write_file(TH_PATH(dir, "tsconfig.app.json"), SOL_APP);
    th_write_file(TH_PATH(dir, "tsconfig.tools.json"), SOL_TOOLS);
    th_write_file(TH_PATH(dir, "tsconfig.x.json"), x);
    th_write_file(TH_PATH(dir, "src/pages/index.ts"), "export {};");
    th_write_file(TH_PATH(dir, "tools/a.ts"), "export {};");
}

static const char *sol_resolve(const cbm_path_alias_collection_t *coll, const char *file,
                               char *out) {
    const cbm_path_alias_map_t *m = cbm_path_alias_find_for_file(coll, file);
    return cbm_path_alias_resolve_into(m, "@theme/p", out, CBM_PATH_ALIAS_RESULT_MAX) ? out : NULL;
}

/* Each mapped sibling owns only its literal include directory; a disjoint
 * file include that is not in the snapshot (vite.config.ts) claims nothing. */
TEST(path_alias_solution_scopes_follow_literal_includes) {
    char *dir = th_mktempdir("cbm_palias_sol");
    ASSERT_NOT_NULL(dir);
    sol_write(dir, SOL_ROOT, "{\"include\":[\"vite.config.ts\"]}");
    cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
    ASSERT_NOT_NULL(coll);
    char out[CBM_PATH_ALIAS_RESULT_MAX];
    ASSERT_STR_EQ(sol_resolve(coll, "src/pages/index.ts", out), "src/styles/p");
    ASSERT_STR_EQ(sol_resolve(coll, "tools/a.ts", out), "tools/styles/p");
    ASSERT_NULL(cbm_path_alias_find_for_file(coll, "unrelated/other.ts"));
    ASSERT_NULL(cbm_path_alias_find_for_file(coll, "vite.config.ts"));
    ASSERT_EQ(coll->solution_ref_count, 3);
    cbm_path_alias_collection_free(coll);
    th_cleanup(dir);
    PASS();
}

/* Overlapping or unknown membership of any referenced sibling: no scope for
 * the whole solution. Only forward-slash include spellings are accepted, so
 * "src\\pages" (one backslash once parsed) is unproven, not a disjoint
 * missing path although TypeScript includes src/pages/index.ts there. */
TEST(path_alias_solution_overlap_and_unknown_membership_yield_nothing) {
    static const char *const x_configs[] = {
        "{\"include\":[\"src/pages\"]}",             /* nested in src */
        "{\"include\":[\"src\\\\pages\"]}",          /* backslash spelling of the same */
        "{\"include\":[\"src/gen.ts\"]}",            /* absent, inside src */
        "{\"include\":[\"tools/*\"]}",               /* glob */
        "{\"include\":[\"x\"],\"exclude\":[\"y\"]}", /* exclude */
    };
    for (size_t i = 0; i < sizeof(x_configs) / sizeof(x_configs[0]); i++) {
        char *dir = th_mktempdir("cbm_palias_ovl");
        ASSERT_NOT_NULL(dir);
        sol_write(dir, SOL_ROOT, x_configs[i]);
        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        char out[CBM_PATH_ALIAS_RESULT_MAX];
        if (coll && (sol_resolve(coll, "src/pages/index.ts", out) ||
                     sol_resolve(coll, "tools/a.ts", out))) {
            fprintf(stderr, "  case %zu still supplied an alias\n", i);
            ASSERT_TRUE(0);
        }
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }
    /* A reference name holding a separator is not a direct sibling. */
    char *dir = th_mktempdir("cbm_palias_sep");
    ASSERT_NOT_NULL(dir);
    sol_write(dir,
              "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
              "{\"path\":\"sub\\\\tsconfig.tools.json\"}]}",
              "{}");
    cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
    ASSERT_NOT_NULL(coll);
    ASSERT_EQ(coll->solution_ref_count, 1);
    char out[CBM_PATH_ALIAS_RESULT_MAX];
    ASSERT_NULL(sol_resolve(coll, "src/pages/index.ts", out));
    cbm_path_alias_collection_free(coll);
    th_cleanup(dir);
    PASS();
}

/* A real config inside the included directory is nearer and wins; an
 * excluded directory is never claimed. */
TEST(path_alias_solution_keeps_nearer_config_and_exclusions) {
    char *dir = th_mktempdir("cbm_palias_near");
    ASSERT_NOT_NULL(dir);
    sol_write(dir, SOL_ROOT, "{\"include\":[\"vite.config.ts\"]}");
    th_write_file(TH_PATH(dir, "src/pages/tsconfig.json"),
                  "{\"compilerOptions\":{\"paths\":{\"@theme/*\":[\"./local/*\"]}}}");
    cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
    ASSERT_NOT_NULL(coll);
    char out[CBM_PATH_ALIAS_RESULT_MAX];
    ASSERT_STR_EQ(sol_resolve(coll, "src/pages/a.ts", out), "src/pages/local/p");
    ASSERT_STR_EQ(sol_resolve(coll, "src/other.ts", out), "src/styles/p");
    cbm_path_alias_collection_free(coll);

    char *excluded[] = {"src"};
    coll = cbm_load_path_aliases_excluded(dir, excluded, 1);
    ASSERT_NULL(coll ? sol_resolve(coll, "src/other.ts", out) : NULL);
    cbm_path_alias_collection_free(coll);
    th_cleanup(dir);
    PASS();
}

/* #3415: Disjoint tool configs listing several literal files (tsconfig.node.json)
 * and e2e configs extending a directly referenced sibling (tsconfig.e2e.json) must
 * keep the app's aliases alive across all four reference combinations, and an
 * extending sibling without its own paths/baseUrl inherits the parent's map. */
TEST(path_alias_solution_multiple_includes_and_sibling_extends_issue3415) {
    static const char *const root_variants[] = {
        "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"}]}",
        "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
        "{\"path\":\"./tsconfig.node.json\"}]}",
        "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
        "{\"path\":\"./tsconfig.e2e.json\"}]}",
        "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
        "{\"path\":\"./tsconfig.node.json\"},{\"path\":\"./tsconfig.e2e.json\"}]}",
    };
    for (size_t i = 0; i < sizeof(root_variants) / sizeof(root_variants[0]); i++) {
        char *dir = th_mktempdir("cbm_palias_3415");
        ASSERT_NOT_NULL(dir);
        th_write_file(TH_PATH(dir, "tsconfig.json"), root_variants[i]);
        th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                      "{\"compilerOptions\":{\"composite\":true,\"baseUrl\":\".\","
                      "\"paths\":{\"@/*\":[\"src/*\"]}},\"include\":[\"src\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.node.json"),
                      "{\"compilerOptions\":{\"composite\":true},"
                      "\"include\":[\"vite.config.ts\",\"vitest.config.ts\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.e2e.json"),
                      "{\"extends\":\"./tsconfig.app.json\",\"include\":[\"e2e\"]}");
        th_write_file(TH_PATH(dir, "src/domain/size.ts"), "export type Size = { w: number };\n");
        th_write_file(TH_PATH(dir, "src/card.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "vite.config.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "vitest.config.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "e2e/check.ts"), "export {};\n");

        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        ASSERT_NOT_NULL(coll);
        char out[CBM_PATH_ALIAS_RESULT_MAX];
        const cbm_path_alias_map_t *app_map = cbm_path_alias_find_for_file(coll, "src/card.ts");
        ASSERT_NOT_NULL(app_map);
        ASSERT_TRUE(cbm_path_alias_resolve_into(app_map, "@/domain/size", out, sizeof(out)));
        ASSERT_STR_EQ(out, "src/domain/size");

        const cbm_path_alias_map_t *e2e_map = cbm_path_alias_find_for_file(coll, "e2e/check.ts");
        if (i >= 2) {
            ASSERT_NOT_NULL(e2e_map);
            ASSERT_TRUE(cbm_path_alias_resolve_into(e2e_map, "@/domain/size", out, sizeof(out)));
            ASSERT_STR_EQ(out, "src/domain/size");
        } else {
            ASSERT_NULL(e2e_map);
        }
        ASSERT_NULL(cbm_path_alias_find_for_file(coll, "vite.config.ts"));
        ASSERT_NULL(cbm_path_alias_find_for_file(coll, "vitest.config.ts"));
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }

    /* A mapped sibling with multiple literal directory includes scopes each directory. */
    char *dir = th_mktempdir("cbm_palias_3415_multi");
    ASSERT_NOT_NULL(dir);
    th_write_file(TH_PATH(dir, "tsconfig.json"),
                  "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"}]}");
    th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                  "{\"compilerOptions\":{\"paths\":{\"@/*\":[\"src/*\"]}},"
                  "\"include\":[\"src\",\"shared\"]}");
    th_write_file(TH_PATH(dir, "src/a.ts"), "export {};\n");
    th_write_file(TH_PATH(dir, "shared/b.ts"), "export {};\n");
    cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
    ASSERT_NOT_NULL(coll);
    char out[CBM_PATH_ALIAS_RESULT_MAX];
    const cbm_path_alias_map_t *m1 = cbm_path_alias_find_for_file(coll, "src/a.ts");
    const cbm_path_alias_map_t *m2 = cbm_path_alias_find_for_file(coll, "shared/b.ts");
    ASSERT_NOT_NULL(m1);
    ASSERT_NOT_NULL(m2);
    ASSERT_TRUE(cbm_path_alias_resolve_into(m1, "@/x", out, sizeof(out)));
    ASSERT_STR_EQ(out, "src/x");
    ASSERT_TRUE(cbm_path_alias_resolve_into(m2, "@/x", out, sizeof(out)));
    ASSERT_STR_EQ(out, "src/x");
    cbm_path_alias_collection_free(coll);
    th_cleanup(dir);
    PASS();
}

/* #3415 controls:
 * 1) A second literal include overlapping another sibling fails closed.
 * 2) Extending an unreferenced base config (or a chained extends) fails closed.
 * 3) A child declaring its own paths or baseUrl does not inherit the parent map,
 *    while the parent keeps its own.
 * 4) A parent with a non-dot baseUrl does not lend its paths to an extending child,
 *    while keeping its own. */
TEST(path_alias_solution_extends_guards_and_controls_issue3415) {
    char out[CBM_PATH_ALIAS_RESULT_MAX];

    /* Control 1: second include points inside src/. */
    {
        char *dir = th_mktempdir("cbm_palias_3415_c1");
        ASSERT_NOT_NULL(dir);
        th_write_file(TH_PATH(dir, "tsconfig.json"),
                      "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
                      "{\"path\":\"./tsconfig.node.json\"}]}");
        th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                      "{\"compilerOptions\":{\"paths\":{\"@/*\":[\"src/*\"]}},"
                      "\"include\":[\"src\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.node.json"),
                      "{\"include\":[\"vite.config.ts\",\"src/extra.ts\"]}");
        th_write_file(TH_PATH(dir, "src/card.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "src/extra.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "vite.config.ts"), "export {};\n");
        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        ASSERT_NULL(coll ? cbm_path_alias_find_for_file(coll, "src/card.ts") : NULL);
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }

    /* Control 2: unreferenced extends (could carry inherited files) and chained extends. */
    {
        char *dir = th_mktempdir("cbm_palias_3415_c2");
        ASSERT_NOT_NULL(dir);
        th_write_file(TH_PATH(dir, "tsconfig.json"),
                      "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
                      "{\"path\":\"./tsconfig.e2e.json\"}]}");
        th_write_file(TH_PATH(dir, "tsconfig.base.json"), "{\"files\":[\"src/card.ts\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                      "{\"compilerOptions\":{\"paths\":{\"@/*\":[\"src/*\"]}},"
                      "\"include\":[\"src\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.e2e.json"),
                      "{\"extends\":\"./tsconfig.base.json\",\"include\":[\"e2e\"]}");
        th_write_file(TH_PATH(dir, "src/card.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "e2e/check.ts"), "export {};\n");
        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        ASSERT_NULL(coll ? cbm_path_alias_find_for_file(coll, "src/card.ts") : NULL);
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }

    /* Control 3: child with own paths/baseUrl does not inherit parent map; parent keeps its own. */
    {
        char *dir = th_mktempdir("cbm_palias_3415_c3");
        ASSERT_NOT_NULL(dir);
        th_write_file(TH_PATH(dir, "tsconfig.json"),
                      "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
                      "{\"path\":\"./tsconfig.e2e.json\"},{\"path\":\"./tsconfig.unit.json\"}]}");
        th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                      "{\"compilerOptions\":{\"baseUrl\":\".\","
                      "\"paths\":{\"@/*\":[\"src/*\"]}},\"include\":[\"src\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.e2e.json"),
                      "{\"extends\":\"./tsconfig.app.json\","
                      "\"compilerOptions\":{\"paths\":{\"@e2e/*\":[\"e2e/*\"]}},"
                      "\"include\":[\"e2e\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.unit.json"), "{\"extends\":\"./tsconfig.app.json\","
                                                          "\"compilerOptions\":{\"baseUrl\":\".\"},"
                                                          "\"include\":[\"unit\"]}");
        th_write_file(TH_PATH(dir, "src/card.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "e2e/check.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "unit/spec.ts"), "export {};\n");
        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        ASSERT_NOT_NULL(coll);
        const cbm_path_alias_map_t *app_map = cbm_path_alias_find_for_file(coll, "src/card.ts");
        ASSERT_NOT_NULL(app_map);
        ASSERT_TRUE(cbm_path_alias_resolve_into(app_map, "@/a", out, sizeof(out)));
        ASSERT_STR_EQ(out, "src/a");
        const cbm_path_alias_map_t *e2e_map = cbm_path_alias_find_for_file(coll, "e2e/check.ts");
        ASSERT_NOT_NULL(e2e_map);
        ASSERT_FALSE(cbm_path_alias_resolve_into(e2e_map, "@/a", out, sizeof(out)));
        ASSERT_TRUE(cbm_path_alias_resolve_into(e2e_map, "@e2e/h", out, sizeof(out)));
        ASSERT_STR_EQ(out, "e2e/h");
        const cbm_path_alias_map_t *unit_map = cbm_path_alias_find_for_file(coll, "unit/spec.ts");
        ASSERT_FALSE(cbm_path_alias_resolve_into(unit_map, "@/a", out, sizeof(out)));
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }

    /* Control 4: parent with non-dot baseUrl keeps its own map; child skips inheriting it. */
    {
        char *dir = th_mktempdir("cbm_palias_3415_c4");
        ASSERT_NOT_NULL(dir);
        th_write_file(TH_PATH(dir, "tsconfig.json"),
                      "{\"files\":[],\"references\":[{\"path\":\"./tsconfig.app.json\"},"
                      "{\"path\":\"./tsconfig.e2e.json\"}]}");
        th_write_file(TH_PATH(dir, "tsconfig.app.json"),
                      "{\"compilerOptions\":{\"baseUrl\":\"src\","
                      "\"paths\":{\"@/*\":[\"domain/*\"]}},\"include\":[\"src\"]}");
        th_write_file(TH_PATH(dir, "tsconfig.e2e.json"),
                      "{\"extends\":\"./tsconfig.app.json\",\"include\":[\"e2e\"]}");
        th_write_file(TH_PATH(dir, "src/card.ts"), "export {};\n");
        th_write_file(TH_PATH(dir, "e2e/check.ts"), "export {};\n");
        cbm_path_alias_collection_t *coll = cbm_load_path_aliases_excluded(dir, NULL, 0);
        ASSERT_NOT_NULL(coll);
        const cbm_path_alias_map_t *app_map = cbm_path_alias_find_for_file(coll, "src/card.ts");
        ASSERT_NOT_NULL(app_map);
        ASSERT_NULL(cbm_path_alias_find_for_file(coll, "e2e/check.ts"));
        cbm_path_alias_collection_free(coll);
        th_cleanup(dir);
    }
    PASS();
}

void suite_path_alias(void);
void suite_path_alias(void) {
    RUN_TEST(path_alias_at_wildcard);
    RUN_TEST(path_alias_at_nested);
    RUN_TEST(path_alias_specificity_longest_first);
    RUN_TEST(path_alias_exact_match);
    RUN_TEST(path_alias_strips_ext);
    RUN_TEST(path_alias_baseurl_fallback);
    RUN_TEST(path_alias_null_safety);
    RUN_TEST(path_alias_find_for_file_nearest_ancestor);
    RUN_TEST(path_alias_loader_monorepo);
    RUN_TEST(path_alias_loader_monorepo_dotdot_climb);
    RUN_TEST(path_alias_loader_honors_discovery_exclusions);
    RUN_TEST(path_alias_loader_no_configs);
    RUN_TEST(path_alias_loader_skips_linked_directory);
    RUN_TEST(path_alias_solution_scopes_follow_literal_includes);
    RUN_TEST(path_alias_solution_overlap_and_unknown_membership_yield_nothing);
    RUN_TEST(path_alias_solution_keeps_nearer_config_and_exclusions);
    RUN_TEST(path_alias_solution_multiple_includes_and_sibling_extends_issue3415);
    RUN_TEST(path_alias_solution_extends_guards_and_controls_issue3415);
#ifdef _WIN32
    RUN_TEST(path_alias_loader_skips_junction);
#endif
}
