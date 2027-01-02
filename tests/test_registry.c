/*
 * test_registry.c — Tests for function registry and FQN helpers.
 *
 * RED phase: Define expected behavior for symbol registration,
 * resolution strategies, and qualified name computation.
 */
#include "test_framework.h"
#include "test_helpers.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h" /* cbm_python_import_binding_contradicts (#2127) */
#include "cbm.h"     /* cbm_extract_test_mark_typed_only */
#include "sqlite3.h" /* the indexed graph, read back */
#include "store/store.h"
#include "lsp/lsp_work.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── FQN computation ──────────────────────────────────────────────── */

TEST(fqn_simple) {
    char *qn = cbm_pipeline_fqn_compute("myproj", "cmd/server/main.go", "HandleRequest");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.cmd.server.main.HandleRequest");
    free(qn);
    PASS();
}

TEST(fqn_no_name) {
    char *qn = cbm_pipeline_fqn_compute("myproj", "pkg/service.go", NULL);
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.pkg.service");
    free(qn);
    PASS();
}

TEST(fqn_python_init) {
    /* __init__.py should be stripped */
    char *qn = cbm_pipeline_fqn_compute("myproj", "pkg/__init__.py", "Foo");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.pkg.Foo");
    free(qn);
    PASS();
}

TEST(fqn_js_index) {
    /* index.js should be stripped */
    char *qn = cbm_pipeline_fqn_compute("myproj", "src/index.ts", "App");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.src.App");
    free(qn);
    PASS();
}

TEST(fqn_module) {
    char *qn = cbm_pipeline_fqn_module("myproj", "cmd/server/main.go");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.cmd.server.main");
    free(qn);
    PASS();
}

TEST(fqn_folder) {
    char *qn = cbm_pipeline_fqn_folder("myproj", "cmd/server");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "myproj.cmd.server");
    free(qn);
    PASS();
}

TEST(fqn_root_file) {
    char *qn = cbm_pipeline_fqn_compute("proj", "main.go", "main");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "proj.main.main");
    free(qn);
    PASS();
}

/* ── FQN collision regression tests ──────────────────────────────── */
/* Bug: __init__.py Module QN collided with Folder QN, causing Folder
 * nodes to be overwritten during extraction. Symbols inside __init__.py
 * must still get clean package QNs (no __init__ in their QN). */

TEST(fqn_init_module_distinct_from_folder) {
    /* Module QN for __init__.py must differ from Folder QN for same dir */
    char *mod_qn = cbm_pipeline_fqn_module("proj", "pkg/__init__.py");
    char *folder_qn = cbm_pipeline_fqn_folder("proj", "pkg");
    ASSERT_NOT_NULL(mod_qn);
    ASSERT_NOT_NULL(folder_qn);
    /* These MUST be different — the old bug was they were both "proj.pkg" */
    ASSERT_STR_NEQ(mod_qn, folder_qn);
    /* Module should contain __init__ as disambiguator */
    ASSERT_NOT_NULL(strstr(mod_qn, "__init__"));
    /* Folder should NOT contain __init__ */
    ASSERT_EQ(strstr(folder_qn, "__init__"), NULL);
    free(mod_qn);
    free(folder_qn);
    PASS();
}

TEST(fqn_init_nested_module_distinct) {
    /* Same collision test for deeply nested __init__.py */
    char *mod_qn =
        cbm_pipeline_fqn_module("proj", "docker-images/cloud-runs/bq-sync-api/__init__.py");
    char *folder_qn = cbm_pipeline_fqn_folder("proj", "docker-images/cloud-runs/bq-sync-api");
    ASSERT_NOT_NULL(mod_qn);
    ASSERT_NOT_NULL(folder_qn);
    ASSERT_STR_NEQ(mod_qn, folder_qn);
    free(mod_qn);
    free(folder_qn);
    PASS();
}

TEST(fqn_index_ts_module_distinct_from_folder) {
    /* Same collision for JS/TS index.ts */
    char *mod_qn = cbm_pipeline_fqn_module("proj", "src/components/index.ts");
    char *folder_qn = cbm_pipeline_fqn_folder("proj", "src/components");
    ASSERT_NOT_NULL(mod_qn);
    ASSERT_NOT_NULL(folder_qn);
    ASSERT_STR_NEQ(mod_qn, folder_qn);
    free(mod_qn);
    free(folder_qn);
    PASS();
}

TEST(fqn_init_symbols_get_clean_package_qn) {
    /* Symbols inside __init__.py must NOT have __init__ in their QN.
     * "proj.pkg.Foo" not "proj.pkg.__init__.Foo" */
    char *sym_qn = cbm_pipeline_fqn_compute("proj", "pkg/__init__.py", "Foo");
    ASSERT_NOT_NULL(sym_qn);
    ASSERT_STR_EQ(sym_qn, "proj.pkg.Foo");
    ASSERT_EQ(strstr(sym_qn, "__init__"), NULL);
    free(sym_qn);
    PASS();
}

TEST(fqn_index_symbols_get_clean_qn) {
    /* Symbols inside index.ts must NOT have index in their QN */
    char *sym_qn = cbm_pipeline_fqn_compute("proj", "src/index.ts", "App");
    ASSERT_NOT_NULL(sym_qn);
    ASSERT_STR_EQ(sym_qn, "proj.src.App");
    free(sym_qn);
    PASS();
}

TEST(fqn_init_file_node_distinct) {
    /* File node QN (name="__file__") for __init__.py must be distinct from Folder */
    char *file_qn = cbm_pipeline_fqn_compute("proj", "pkg/__init__.py", "__file__");
    char *folder_qn = cbm_pipeline_fqn_folder("proj", "pkg");
    ASSERT_NOT_NULL(file_qn);
    ASSERT_NOT_NULL(folder_qn);
    ASSERT_STR_NEQ(file_qn, folder_qn);
    free(file_qn);
    free(folder_qn);
    PASS();
}

TEST(fqn_regular_module_unchanged) {
    /* Non-init modules should be unaffected by the fix */
    char *qn = cbm_pipeline_fqn_module("proj", "pkg/utils.py");
    ASSERT_NOT_NULL(qn);
    ASSERT_STR_EQ(qn, "proj.pkg.utils");
    free(qn);
    PASS();
}

TEST(project_name_from_path) {
    char *name = cbm_project_name_from_path("/Users/dev/project");
    ASSERT_NOT_NULL(name);
    ASSERT_STR_EQ(name, "Users-dev-project");
    free(name);
    PASS();
}

TEST(project_name_from_root) {
    char *name = cbm_project_name_from_path("/");
    ASSERT_NOT_NULL(name);
    ASSERT_STR_EQ(name, "root");
    free(name);
    PASS();
}

/* ── Registry lifecycle ───────────────────────────────────────────── */

TEST(registry_create_free) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(cbm_registry_size(r), 0);
    cbm_registry_free(r);
    PASS();
}

TEST(registry_free_null) {
    cbm_registry_free(NULL); /* should not crash */
    PASS();
}

TEST(registry_add_and_exists) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "main", "proj.cmd.main", "Function", false);
    ASSERT_EQ(cbm_registry_size(r), 1);
    ASSERT_TRUE(cbm_registry_exists(r, "proj.cmd.main"));
    ASSERT_FALSE(cbm_registry_exists(r, "proj.cmd.other"));
    cbm_registry_free(r);
    PASS();
}

/* REG_TEST_PENALTY had no direct coverage. Of the registry call sites in this
 * suite, none registered a symbol the scorer would treat as a test, so the
 * layer that keeps production code ahead of test code was never exercised.
 * These three pin it, and pin where the verdict comes from. */
TEST(registry_prefers_non_test_over_test_candidate) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "helper", "proj.app.helper", "Function", false);
    cbm_registry_add(r, "helper", "proj.harness.helper", "Function", true);

    cbm_resolution_t res = cbm_registry_resolve(r, "helper", "proj.other", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.app.helper");
    cbm_registry_free(r);
    PASS();
}

/* The verdict is the caller's, not the QN's spelling. "latest" contains "test",
 * so the scan this replaces read ordinary production code as a test and pushed
 * it below a real one; "harness" spells nothing, so the same scan read a test
 * as production. Both verdicts here are the extractor's, and both are right. */
TEST(registry_test_verdict_comes_from_the_caller_not_the_qn) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "parse", "proj.latest.parse", "Function", false);
    cbm_registry_add(r, "parse", "proj.harness.parse", "Function", true);

    cbm_resolution_t res = cbm_registry_resolve(r, "parse", "proj.other", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.latest.parse");
    cbm_registry_free(r);
    PASS();
}

/* A bucket of one is returned whatever its verdict: the penalty orders
 * candidates, it does not veto them. */
TEST(registry_sole_test_candidate_still_resolves) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "only", "proj.harness.only", "Function", true);

    cbm_resolution_t res = cbm_registry_resolve(r, "only", "proj.other", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.harness.only");
    cbm_registry_free(r);
    PASS();
}

/* The test-double path rule: whole directory segments named fake, mock, mocks,
 * testing or testutil, and Go files named mock_*.go or fake_*.go. Anchored, so
 * the substrings the old QN scan tripped on (inspect, latest, contest) and
 * near-miss names (fakeroot, mockery, testingutil) stay ordinary code. */
TEST(registry_test_double_path_table) {
    static const char *const doubles[] = {
        "pkg/client/fake/clientset.go",
        "fake/x.go",
        "internal/mocks/store.go",
        "pkg/mock/store.go",
        "pkg/testing/fixtures.go",
        "internal/testutil/helpers.go",
        "pkg/mock_store.go",
        "pkg/fake_clock.go",
        "mock_store.go",
        "src/fake/deep/nested/util.py",
    };
    static const char *const ordinary[] = {
        "pkg/inspect/x.go",      "pkg/latest/x.go",      "pkg/contest/x.go", "pkg/fakeroot/x.go",
        "pkg/mockery/x.go",      "pkg/testingutil/x.go", "pkg/mocking.go",   "pkg/mock_store.py",
        "pkg/fake_clock.golang", "pkg/fake.go",          "pkg/x/fake",       "pkg/Fake/x.go",
        "pkg/myfake/x.go",       "pkg/fake-client/x.go", "testing.go",       "",
    };
    char why[256];
    for (size_t i = 0; i < sizeof(doubles) / sizeof(doubles[0]); i++) {
        if (!cbm_registry_test_double_path(doubles[i])) {
            snprintf(why, sizeof(why), "expected a test-double path: %s", doubles[i]);
            FAIL(why);
        }
    }
    for (size_t i = 0; i < sizeof(ordinary) / sizeof(ordinary[0]); i++) {
        if (cbm_registry_test_double_path(ordinary[i])) {
            snprintf(why, sizeof(why), "expected an ordinary path: %s", ordinary[i]);
            FAIL(why);
        }
    }
    ASSERT_FALSE(cbm_registry_test_double_path(NULL));
    PASS();
}

/* The Swift overload choosers score with the verdicts stored at registration,
 * carried through their own filtered lists. Both overloads fit the call and tie
 * on proximity; without the verdicts the smaller QN (the test double) would win
 * the tie. */
TEST(registry_swift_overload_choice_uses_stored_verdicts) {
    cbm_registry_t *r = cbm_registry_new();
    const char *double_qn = "proj.Fixtures.Store.load(path:String)";
    const char *real_qn = "proj.Zeta.Store.load(path:String)";
    cbm_registry_add(r, "load", double_qn, "Method", true);
    cbm_registry_add(r, "load", real_qn, "Method", false);
    cbm_registry_set_swift_signature(r, double_qn, 0, 1, NULL);
    cbm_registry_set_swift_signature(r, real_qn, 0, 1, NULL);

    CBMCallArg arg = {.keyword = "path"};
    CBMCall call = {.callee_name = "load", .args = &arg, .arg_count = 1};
    const char *out[4] = {0};
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], real_qn);
    cbm_registry_free(r);
    PASS();
}

TEST(registry_label_of) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Foo", "proj.pkg.Foo", "Class", false);
    cbm_registry_add(r, "bar", "proj.pkg.bar", "Function", false);

    ASSERT_STR_EQ(cbm_registry_label_of(r, "proj.pkg.Foo"), "Class");
    ASSERT_STR_EQ(cbm_registry_label_of(r, "proj.pkg.bar"), "Function");
    ASSERT_NULL(cbm_registry_label_of(r, "proj.pkg.baz"));

    cbm_registry_free(r);
    PASS();
}

/* A read, write or value reference that resolved to a Method goes to the
 * method's fenced `#field` twin when the class has one; nothing else moves. */
/* A call skips the field beside the method of its own name, and only that
 * one. `specs_` and `format` of a C++ template specialization share the
 * cut-off name `p.std.formatter<`: the field has a fence, but no method of its
 * name, so a name lookup of `specs_` still finds it. */
TEST(registry_field_beside_method) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "count", "p.m.C.count", "Method", false);
    cbm_registry_add(r, "count", "p.m.C.count#field", "Field", false);
    cbm_registry_add(r, "format", "p.std.formatter<", "Method", false);
    cbm_registry_add(r, "specs_", "p.std.formatter<#field", "Field", false);
    cbm_registry_add(r, "specs_", "p.other.Box.specs_", "Field", false);
    cbm_registry_add(r, "lone", "p.m.C.lone#field", "Field", false);
    ASSERT(cbm_registry_field_beside_method(r, "p.m.C.count#field", "count"));
    ASSERT(!cbm_registry_field_beside_method(r, "p.m.C.count", "count"));
    ASSERT(!cbm_registry_field_beside_method(r, "p.std.formatter<#field", "specs_"));
    ASSERT(!cbm_registry_field_beside_method(r, "p.m.C.lone#field", "lone"));
    ASSERT(!cbm_registry_field_beside_method(r, "p.m.C.count#field", "ount"));

    cbm_resolution_t res = cbm_registry_resolve(r, "count", "p.run", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "p.m.C.count");
    ASSERT_STR_EQ(res.strategy, "unique_name");
    res = cbm_registry_resolve(r, "specs_", "p.std", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "p.std.formatter<#field");
    cbm_registry_free(r);
    PASS();
}

TEST(registry_value_target_field_twin) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "count", "p.C.count", "Method", false);
    cbm_registry_add(r, "count", "p.C.count#field", "Field", false);
    cbm_registry_add(r, "size", "p.C.size", "Method", false);
    cbm_registry_add(r, "name", "p.C.name", "Field", false);
    ASSERT_STR_EQ(cbm_registry_value_target(r, "p.C.count"), "p.C.count#field");
    ASSERT_STR_EQ(cbm_registry_value_target(r, "p.C.size"), "p.C.size");
    ASSERT_STR_EQ(cbm_registry_value_target(r, "p.C.name"), "p.C.name");
    ASSERT_STR_EQ(cbm_registry_value_target(r, "p.C.none"), "p.C.none");
    /* the fenced field is still found by its plain name */
    const char **qns = NULL;
    int n = 0;
    ASSERT_EQ(cbm_registry_find_by_name(r, "count", &qns, &n), 0);
    ASSERT_EQ(n, 2);
    cbm_registry_free(r);
    PASS();
}

TEST(registry_find_by_name) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "main", "proj.cmd.main", "Function", false);
    cbm_registry_add(r, "main", "proj.srv.main", "Function", false);
    cbm_registry_add(r, "helper", "proj.util.helper", "Function", false);

    const char **out = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, "main", &out, &count);
    ASSERT_EQ(count, 2);

    cbm_registry_find_by_name(r, "helper", &out, &count);
    ASSERT_EQ(count, 1);

    cbm_registry_find_by_name(r, "nonexistent", &out, &count);
    ASSERT_EQ(count, 0);

    cbm_registry_free(r);
    PASS();
}

TEST(registry_no_duplicates) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "main", "proj.cmd.main", "Function", false);
    cbm_registry_add(r, "main", "proj.cmd.main", "Function", false); /* duplicate */
    ASSERT_EQ(cbm_registry_size(r), 1);

    const char **out = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, "main", &out, &count);
    ASSERT_EQ(count, 1); /* no duplicate in byName list */

    cbm_registry_free(r);
    PASS();
}

/* ── Resolution strategies ────────────────────────────────────────── */

TEST(resolve_same_module) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "helper", "proj.pkg.service.helper", "Function", false);

    /* Call "helper" from the same module → should resolve */
    cbm_resolution_t res = cbm_registry_resolve(r, "helper", "proj.pkg.service", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.pkg.service.helper");
    ASSERT_STR_EQ(res.strategy, "same_module");
    ASSERT_TRUE(res.confidence >= 0.85);

    cbm_registry_free(r);
    PASS();
}

/* An index file's definitions leave its stem out (proj.src.routes.limit in
 * src/routes/index.ts, module proj.src.routes.index): the same-module step
 * finds them under that scope, for a call and a reference -- but that scope is
 * the directory, so it takes only what this index file made, in its language
 * (cbm_registry_note_stem_owner). A sibling file's definition, a `dir.ext`
 * beside it, a package's __init__.py, a Go package or a same-stem file in
 * another language is left to the name lookup exactly as before. The whole
 * module QN is still tried first, so a dotted stem (src/foo.index.ts, whose
 * definitions keep `index`) binds its own name, never foo.ts's. A Go or Java
 * module is its directory: a package called `index` keeps its whole QN. A
 * Python package (__init__) keeps its one unfiltered scope. */
TEST(resolve_same_module_index_file_scope) {
    const char *stem = NULL;
    ASSERT_EQ(cbm_fqn_path_stem("src/routes/index.ts", &stem), strlen("index"));
    ASSERT_STR_EQ(stem, "index.ts");
    ASSERT_EQ(cbm_fqn_path_stem("src/foo.index.ts", &stem), strlen("foo.index"));
    ASSERT_EQ(cbm_fqn_path_stem("src/.index", &stem), strlen(".index"));
    ASSERT_EQ(cbm_fqn_path_stem("index", &stem), strlen("index"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.src.routes.index", CBM_LANG_TYPESCRIPT),
              strlen("proj.src.routes"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.pkg.__init__", CBM_LANG_PYTHON),
              strlen("proj.pkg"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.pkg.__init__", CBM_LANG_JAVASCRIPT),
              strlen("proj.pkg.__init__"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.pkg.index", CBM_LANG_PYTHON),
              strlen("proj.pkg"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.pkg.index", CBM_LANG_GO),
              strlen("proj.pkg.index"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("index", CBM_LANG_JAVASCRIPT), strlen("index"));
    ASSERT_EQ(cbm_fqn_module_symbol_scope_len("proj.src.indexer", CBM_LANG_TYPESCRIPT),
              strlen("proj.src.indexer"));

    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "limit", "proj.src.routes.limit", "Variable", false);
    cbm_registry_note_stem_owner(r, "proj.src.routes.limit", "proj", "src/routes/index.ts",
                                 CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "limit", "proj.src.routes.alpha.limit", "Variable", false);
    cbm_registry_add(r, "run", "proj.src.routes.run", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.src.routes.run", "proj", "src/routes/index.svelte",
                                 CBM_LANG_SVELTE);
    cbm_registry_add(r, "run", "proj.src.routes.alpha.run", "Function", false);
    /* src/routes/session/index.ts is a DEEPER index file of the same
     * language: its load is recorded, under its own scope
     * (proj.src.routes.session), never under src/routes/index.ts's.
     * src/routes.ts is no index file: no record. */
    cbm_registry_add(r, "load", "proj.src.routes.session.load", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.src.routes.session.load", "proj",
                                 "src/routes/session/index.ts", CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "fmt", "proj.src.routes.fmt", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.src.routes.fmt", "proj", "src/routes.ts",
                                 CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "fmt", "proj.src.other.fmt", "Function", false);
    cbm_resolution_t res = cbm_registry_resolve_ref(r, "limit", "proj.src.routes.index", NULL, NULL,
                                                    0, CBM_LANG_TYPESCRIPT, false);
    ASSERT_STR_EQ(res.qualified_name, "proj.src.routes.limit");
    ASSERT_STR_EQ(res.strategy, "same_module");
    res = cbm_registry_resolve_call_lang(r, "run", "proj.src.routes.index", NULL, NULL, 0,
                                         CBM_LANG_SVELTE);
    ASSERT_STR_EQ(res.qualified_name, "proj.src.routes.run");
    ASSERT_STR_EQ(res.strategy, "same_module");
    /* index.svelte's run is not index.ts's, nor any file's of another language */
    res = cbm_registry_resolve_call_lang(r, "run", "proj.src.routes.index", NULL, NULL, 0,
                                         CBM_LANG_TYPESCRIPT);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    /* a dotted callee must not find a sibling file's member under the
     * directory, nor a bare name a `dir.ext` beside it */
    res = cbm_registry_resolve_call_lang(r, "session.load", "proj.src.routes.index", NULL, NULL, 0,
                                         CBM_LANG_TYPESCRIPT);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    res = cbm_registry_resolve_call_lang(r, "fmt", "proj.src.routes.index", NULL, NULL, 0,
                                         CBM_LANG_TYPESCRIPT);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);

    /* pkg/__init__.py made proj.pkg.load: pkg/index.py does not take it as
     * its own; pkg/__init__.py's own lookup is unchanged */
    cbm_registry_add(r, "load", "proj.pkg.load", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.pkg.load", "proj", "pkg/__init__.py", CBM_LANG_PYTHON);
    res =
        cbm_registry_resolve_call_lang(r, "load", "proj.pkg.index", NULL, NULL, 0, CBM_LANG_PYTHON);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    res = cbm_registry_resolve_call_lang(r, "load", "proj.pkg.__init__", NULL, NULL, 0,
                                         CBM_LANG_PYTHON);
    ASSERT_STR_EQ(res.qualified_name, "proj.pkg.load");
    ASSERT_STR_EQ(res.strategy, "same_module");

    /* index.ts and index.svelte both define helper (one QN): each one's own
     * lookup stands, whichever registered first */
    cbm_registry_add(r, "helper", "proj.web.helper", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.web.helper", "proj", "web/index.svelte", CBM_LANG_SVELTE);
    cbm_registry_note_stem_owner(r, "proj.web.helper", "proj", "web/index.ts", CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "draw", "proj.web.draw", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.web.draw", "proj", "web/index.ts", CBM_LANG_TYPESCRIPT);
    cbm_registry_note_stem_owner(r, "proj.web.draw", "proj", "web/index.svelte", CBM_LANG_SVELTE);
    static const char *const both[] = {"helper", "draw"};
    for (size_t i = 0; i < sizeof(both) / sizeof(both[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, both[i], "proj.web.index", NULL, NULL, 0,
                                             CBM_LANG_SVELTE);
        ASSERT_STR_EQ(res.strategy, "same_module");
        res = cbm_registry_resolve_call_lang(r, both[i], "proj.web.index", NULL, NULL, 0,
                                             CBM_LANG_TYPESCRIPT);
        ASSERT_STR_EQ(res.strategy, "same_module");
        res = cbm_registry_resolve_call_lang(r, both[i], "proj.web.index", NULL, NULL, 0,
                                             CBM_LANG_JAVASCRIPT);
        ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    }

    /* SQL lineage from db/index.sql: db/index.ts's `users` variable is no
     * relation of the SQL file's own; the table of db/schema.sql stays */
    cbm_registry_add(r, "users", "proj.db.users", "Variable", false);
    cbm_registry_note_stem_owner(r, "proj.db.users", "proj", "db/index.ts", CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "users", "proj.db.schema.users", "Table", false);
    res = cbm_registry_resolve_lineage(r, "users", "proj.db.index", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.db.schema.users");

    cbm_registry_add(r, "fmt", "proj.src.foo.index.fmt", "Function", false);
    cbm_registry_add(r, "fmt", "proj.src.foo.fmt", "Function", false);
    res = cbm_registry_resolve_call_lang(r, "fmt", "proj.src.foo.index", NULL, NULL, 0,
                                         CBM_LANG_TYPESCRIPT);
    ASSERT_STR_EQ(res.qualified_name, "proj.src.foo.index.fmt");

    cbm_registry_add(r, "Open", "proj.store.index.Open", "Function", false);
    cbm_registry_add(r, "Open", "proj.store.Open", "Function", false);
    res = cbm_registry_resolve_call_lang(r, "Open", "proj.store.index", NULL, NULL, 0, CBM_LANG_GO);
    ASSERT_STR_EQ(res.qualified_name, "proj.store.index.Open");
    cbm_registry_free(r);
    PASS();
}

/* Whether the same-module step answers `name` for a caller in `lang` under
 * proj.web.index's scope. */
static bool idx_same_module(const cbm_registry_t *r, const char *name, CBMLanguage lang) {
    cbm_resolution_t res =
        cbm_registry_resolve_call_lang(r, name, "proj.web.index", NULL, NULL, 0, lang);
    return res.strategy && strcmp(res.strategy, "same_module") == 0;
}

/* The index-owner record is a small owned record per QN (no packing into a
 * pointer-sized value, so it holds on a 32-bit build): three index files of
 * one directory defining one name, in two registration orders, give the same
 * answers, and two of the three makers stand. Under an index file's scope only
 * a bare name looks: a call with a receiver (`canvas.toDataURL`, `this.x`,
 * `make().render`) is no same-module answer there, while a non-index file
 * answers it as before. */
/* An answer under an index file's scope stands only when its node lies in
 * the calling file (cbm_registry_caller_file_begin).
 *  - index.svelte and index.ts both define `helper`: one QN, one node, here
 *    index.svelte's. The svelte file's call keeps the same-module answer; the
 *    ts file's call and reference get what the chain gives without that step
 *    (the name lookup still finds the one node), never a same-module answer.
 *  - index.js's nested `cloneDeep` is named dep.cloneDeep, the QN of
 *    cloneDeep.js's Module node: no same-module answer for index.js.
 *  - Without a declared caller the owner record alone decides, as before. */
TEST(resolve_same_module_index_answer_needs_callers_node) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "helper", "proj.web.helper", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.web.helper", "proj", "web/index.svelte", CBM_LANG_SVELTE);
    cbm_registry_note_stem_owner(r, "proj.web.helper", "proj", "web/index.ts", CBM_LANG_TYPESCRIPT);
    cbm_registry_add(r, "cloneDeep", "proj.dep.cloneDeep", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.dep.cloneDeep", "proj", "dep/index.js",
                                 CBM_LANG_JAVASCRIPT);
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    ASSERT_NOT_NULL(gb);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "helper", "proj.web.helper", "web/index.svelte",
                                   2, 4, "{}"),
              0);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Module", "dep/cloneDeep.js", "proj.dep.cloneDeep",
                                   "dep/cloneDeep.js", 1, 6, "{}"),
              0);

    cbm_registry_caller_file_begin(gb, "web/index.svelte");
    cbm_resolution_t own = cbm_registry_resolve_call_lang(r, "helper", "proj.web.index", NULL, NULL,
                                                          0, CBM_LANG_SVELTE);
    cbm_registry_caller_file_end();
    cbm_registry_caller_file_begin(gb, "web/index.ts");
    cbm_resolution_t call = cbm_registry_resolve_call_lang(r, "helper", "proj.web.index", NULL,
                                                           NULL, 0, CBM_LANG_TYPESCRIPT);
    cbm_resolution_t ref = cbm_registry_resolve_ref(r, "helper", "proj.web.index", NULL, NULL, 0,
                                                    CBM_LANG_TYPESCRIPT, false);
    cbm_registry_caller_file_end();
    cbm_registry_caller_file_begin(gb, "dep/index.js");
    cbm_resolution_t clone = cbm_registry_resolve_call_lang(r, "cloneDeep", "proj.dep.index", NULL,
                                                            NULL, 0, CBM_LANG_JAVASCRIPT);
    cbm_registry_caller_file_end();
    cbm_resolution_t undeclared = cbm_registry_resolve_call_lang(
        r, "helper", "proj.web.index", NULL, NULL, 0, CBM_LANG_TYPESCRIPT);

    ASSERT_STR_EQ(own.qualified_name, "proj.web.helper");
    ASSERT_STR_EQ(own.strategy, "same_module");
    ASSERT_STR_EQ(call.qualified_name, "proj.web.helper");
    ASSERT_TRUE(call.strategy && strcmp(call.strategy, "same_module") != 0);
    ASSERT_STR_EQ(ref.qualified_name, "proj.web.helper");
    ASSERT_TRUE(ref.strategy && strcmp(ref.strategy, "same_module") != 0);
    ASSERT_TRUE(!clone.strategy || strcmp(clone.strategy, "same_module") != 0);
    ASSERT_STR_EQ(undeclared.strategy, "same_module");
    cbm_gbuf_free(gb);
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_same_module_index_owner_record) {
    static const char *const files[] = {"web/index.svelte", "web/index.ts", "web/index.js"};
    static const CBMLanguage langs[] = {CBM_LANG_SVELTE, CBM_LANG_TYPESCRIPT, CBM_LANG_JAVASCRIPT};
    cbm_registry_t *fwd = cbm_registry_new();
    cbm_registry_t *rev = cbm_registry_new();
    cbm_registry_add(fwd, "mix", "proj.web.mix", "Function", false);
    cbm_registry_add(rev, "mix", "proj.web.mix", "Function", false);
    for (int i = 0; i < 3; i++) {
        cbm_registry_note_stem_owner(fwd, "proj.web.mix", "proj", files[i], langs[i]);
        cbm_registry_note_stem_owner(rev, "proj.web.mix", "proj", files[2 - i], langs[2 - i]);
    }
    int standing = 0;
    for (int i = 0; i < 3; i++) {
        bool a = idx_same_module(fwd, "mix", langs[i]);
        ASSERT_EQ(a, idx_same_module(rev, "mix", langs[i]));
        standing += a;
    }
    ASSERT_EQ(standing, 2);
    cbm_registry_free(fwd);
    cbm_registry_free(rev);

    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "toDataURL", "proj.web.toDataURL", "Function", false);
    cbm_registry_note_stem_owner(r, "proj.web.toDataURL", "proj", "web/index.ts",
                                 CBM_LANG_TYPESCRIPT);
    ASSERT_TRUE(idx_same_module(r, "toDataURL", CBM_LANG_TYPESCRIPT));
    ASSERT_FALSE(idx_same_module(r, "canvas.toDataURL", CBM_LANG_TYPESCRIPT));
    ASSERT_FALSE(idx_same_module(r, "this.toDataURL", CBM_LANG_TYPESCRIPT));
    ASSERT_FALSE(idx_same_module(r, "make().toDataURL", CBM_LANG_TYPESCRIPT));
    cbm_registry_add(r, "toDataURL", "proj.web.app.toDataURL", "Function", false);
    cbm_resolution_t res = cbm_registry_resolve_call_lang(r, "canvas.toDataURL", "proj.web.app",
                                                          NULL, NULL, 0, CBM_LANG_TYPESCRIPT);
    ASSERT_STR_EQ(res.qualified_name, "proj.web.app.toDataURL");
    ASSERT_STR_EQ(res.strategy, "same_module");
    cbm_registry_free(r);
    PASS();
}

/* #1128: these cases moved from the strategy chain to the call-site guard (the
 * review of 2026-10-19). The chain stays unchanged - it also resolves type
 * references, field types, reads/writes, SQL lineage and the cross-LSP pass for
 * every language - so it still returns the raw same_module candidate, and
 * cbm_suppress_same_module_bound_receiver decides whether a JS/TS member call
 * keeps it: refused only when the receiver is bound to an import, to an AMD
 * dependency, or is a builtin global. `is_method` is what the extractor sets
 * (false only for a this/super receiver). */
TEST(resolve_same_module_only_on_self_receiver) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "get", "proj.pkg.service.get", "Function", false);
    const CBMLanguage js = CBM_LANG_JAVASCRIPT;
    const char *mod = "proj.pkg.service";
    CBMImport axios_import = {.local_name = "axios", .module_path = "axios", .is_default = true};
    const CBMImportArray imports = {.items = &axios_import, .count = 1, .cap = 1};

    /* Dotted call with an imported receiver (`import axios from 'axios'`,
     * "axios.get"): the chain still finds the local get by its member name, and
     * the guard drops the binding. */
    cbm_resolution_t res1 = cbm_registry_resolve(r, "axios.get", mod, NULL, NULL, 0);
    ASSERT_STR_EQ(res1.qualified_name, "proj.pkg.service.get");
    ASSERT_STR_EQ(res1.strategy, "same_module");
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(js, true, "axios.get", res1.qualified_name,
                                                        res1.strategy, &imports, false));
    /* The same receiver with no binding fact is an ordinary variable and keeps
     * the edge: `context.push()` onto an object-literal method stored at
     * module level is usually right. */
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(js, true, "axios.get", res1.qualified_name,
                                                         res1.strategy, NULL, false));

    /* Dotted call with delegation pattern ("_get_store().get"): a call result
     * carries no binding fact, so it is outside this guard and keeps the edge. */
    cbm_resolution_t res2 = cbm_registry_resolve(r, "_get_store().get", mod, NULL, NULL, 0);
    ASSERT_STR_EQ(res2.strategy, "same_module");
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
        js, true, "_get_store().get", res2.qualified_name, res2.strategy, &imports, false));

    /* Dotted call with self-receiver ("this.get" in JS): unflagged by the
     * extractor, so the guard keeps it. */
    cbm_resolution_t res3 = cbm_registry_resolve(r, "this.get", mod, NULL, NULL, 0);
    ASSERT_STR_EQ(res3.qualified_name, "proj.pkg.service.get");
    ASSERT_STR_EQ(res3.strategy, "same_module");
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(js, false, "this.get", res3.qualified_name,
                                                         res3.strategy, &imports, false));

    /* Dotted call with exact module name prefix ("proj.pkg.service.get"): the
     * whole callee names the target, kept. */
    cbm_resolution_t res4 = cbm_registry_resolve(r, "proj.pkg.service.get", mod, NULL, NULL, 0);
    ASSERT_STR_EQ(res4.qualified_name, "proj.pkg.service.get");
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
        js, true, "proj.pkg.service.get", res4.qualified_name, res4.strategy, &imports, false));

    /* Dotted call with namespace/module last segment ("service.get"): the
     * receiver is bound to nothing, kept. */
    cbm_resolution_t res5 = cbm_registry_resolve(r, "service.get", mod, NULL, NULL, 0);
    ASSERT_STR_EQ(res5.qualified_name, "proj.pkg.service.get");
    ASSERT_STR_EQ(res5.strategy, "same_module");
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
        js, true, "service.get", res5.qualified_name, res5.strategy, &imports, false));

    cbm_registry_free(r);
    PASS();
}

/* #1128: the guard's binding facts, its keep cases and its language gate. */
TEST(suppress_same_module_bound_receiver_binding_facts) {
    const CBMLanguage ts = CBM_LANG_TYPESCRIPT;
    const char *hit = "proj.src.client.get"; /* <module>.get: the receiver was dropped */
    CBMImport items[] = {
        {.local_name = "axios", .module_path = "axios", .is_default = true},
        {.local_name = "fs", .module_path = "node:fs"},                        /* namespace */
        {.local_name = "http", .module_path = "./client", .member = "client"}, /* named */
        {.local_name = "db", .module_path = "../database"},                    /* require */
        {.local_name = "stream", .module_path = "node:stream", .local_name_synthesized = true},
    };
    const CBMImportArray imports = {.items = items, .count = 5, .cap = 5};

    /* Refused: each binding fact on its own. */
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", hit, "same_module",
                                                        &imports, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "fs.get", hit, "same_module",
                                                        &imports, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "http.get", hit, "same_module",
                                                        &imports, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "db.get", hit, "same_module",
                                                        &imports, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "api.get", hit, "same_module",
                                                        NULL, true)); /* AMD dependency */
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "console.get", hit, "same_module",
                                                        NULL, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "Math.get", hit, "same_module",
                                                        NULL, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "window.get", hit, "same_module",
                                                        NULL, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "axios?.get", hit, "same_module",
                                                        &imports, false));
    ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.defaults.get",
                                                        "proj.src.client.defaults.get",
                                                        "same_module", &imports, false));

    /* Kept: a synthesized local (`require('node:stream').Readable` binds no
     * `stream`), an unbound receiver, CommonJS `exports`/`module`, a near-miss
     * of a builtin or import name, no identifier receiver. */
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "stream.get", hit, "same_module",
                                                         &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "context.get", hit,
                                                         "same_module", &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "exports.get", hit,
                                                         "same_module", &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "module.exports.get",
                                                         "proj.src.client.exports.get",
                                                         "same_module", &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "consoles.get", hit,
                                                         "same_module", &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "axio.get", hit, "same_module",
                                                         &imports, false));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "_store().get", hit,
                                                         "same_module", &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "get", hit, "same_module",
                                                         &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "9x.get", hit, "same_module",
                                                         &imports, false));

    /* Kept: the whole-callee lookup matched (the receiver is part of the hit),
     * another strategy, an unflagged call, malformed input. */
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
        ts, true, "axios.get", "proj.src.client.axios.get", "same_module", &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", hit, "unique_name",
                                                         &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", hit, "import_map",
                                                         &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", hit,
                                                         "lsp_ts_method", &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, false, "axios.get", hit, "same_module",
                                                         &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, NULL, hit, "same_module",
                                                         &imports, true));
    ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", NULL, "same_module",
                                                         &imports, true));
    ASSERT_FALSE(
        cbm_suppress_same_module_bound_receiver(ts, true, "axios.get", hit, NULL, &imports, true));

    /* Language gate: the JS/TS family and the <script> hosts are in; Go never
     * (flat receiver-method QNs only this lookup reaches); Python, PHP are not. */
    static const CBMLanguage in[] = {CBM_LANG_JAVASCRIPT, CBM_LANG_TYPESCRIPT, CBM_LANG_TSX,
                                     CBM_LANG_ARKTS,      CBM_LANG_HTML,       CBM_LANG_VUE,
                                     CBM_LANG_SVELTE,     CBM_LANG_ASTRO};
    for (size_t i = 0; i < sizeof(in) / sizeof(in[0]); i++) {
        ASSERT_TRUE(cbm_suppress_same_module_bound_receiver(in[i], true, "console.get", hit,
                                                            "same_module", &imports, false));
    }
    static const CBMLanguage out[] = {CBM_LANG_GO, CBM_LANG_PYTHON, CBM_LANG_PHP};
    for (size_t i = 0; i < sizeof(out) / sizeof(out[0]); i++) {
        ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(out[i], true, "console.get", hit,
                                                             "same_module", &imports, true));
    }
    PASS();
}

/* #1128: these cases asked the name-only strategies (3/4) to refuse a member
 * call whose receiver contradicts the candidate. The chain stays unchanged (the
 * review of 2026-10-19), so they are answered at the call site instead: for the
 * JS/TS family the weak-member guard (#592/#606) drops a member call bound by a
 * name-only strategy, which every negative case below is, and the positive cases
 * resolve as before and pass both guards. */
TEST(resolve_qualified_receiver_awareness) {
    cbm_registry_t *r = cbm_registry_new();
    const CBMLanguage js = CBM_LANG_JAVASCRIPT;

    /* 1. Register a Method candidate under Class Service: proj.pkg.Service.get */
    cbm_registry_add(r, "Service", "proj.pkg.Service", "Class", false);
    cbm_registry_add(r, "get", "proj.pkg.Service.get", "Method", false);

    /* 2. Register a Module axios */
    cbm_registry_add(r, "axios", "proj.axios", "Module", false);

    /* Test Case A: Unrelated receiver that is a known module/type -> name-only
     * guess, dropped by the member guard */
    /* axios.get called, axios is a known Module */
    {
        cbm_resolution_t res = cbm_registry_resolve(r, "axios.get", "proj.app", NULL, NULL, 0);
        ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, res.strategy));
    }

    /* Test Case B: Unrelated receiver that is an imported receiver -> name-only
     * guess, dropped by the member guard */
    /* other_service.get called, other_service is an imported alias/key mapping to OtherService */
    {
        const char *keys[] = {"other_service"};
        const char *vals[] = {"proj.pkg.OtherService"};
        cbm_resolution_t res =
            cbm_registry_resolve(r, "other_service.get", "proj.app", keys, vals, 1);
        ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, res.strategy));
    }

    /* Test Case B2: Related receiver that is an imported receiver -> should resolve */
    /* my_service.get called, my_service is an imported alias/key mapping to Service */
    {
        const char *keys[] = {"my_service"};
        const char *vals[] = {"proj.pkg.Service"};
        cbm_resolution_t res = cbm_registry_resolve(r, "my_service.get", "proj.app", keys, vals, 1);
        ASSERT_STR_EQ(res.qualified_name, "proj.pkg.Service.get");
        ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, res.strategy));
        ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
            js, true, "my_service.get", res.qualified_name, res.strategy, NULL, false));
    }

    /* Test Case D: Fully qualified receiver matching the candidate's parent path -> should resolve
     */
    {
        cbm_resolution_t res = cbm_registry_resolve(r, "Service.get", "proj.app", NULL, NULL, 0);
        ASSERT_STR_EQ(res.qualified_name, "proj.pkg.Service.get");
        ASSERT_FALSE(cbm_suppress_same_module_bound_receiver(
            js, true, "Service.get", res.qualified_name, res.strategy, NULL, false));
    }

    /* Test Case E: Double colon C++/Perl style qualification (e.g. Service::get) -> should resolve
     */
    {
        cbm_resolution_t res = cbm_registry_resolve(r, "Service::get", "proj.app", NULL, NULL, 0);
        ASSERT_STR_EQ(res.qualified_name, "proj.pkg.Service.get");
    }

    /* Test Case F: Function candidate behind an unrelated receiver -> name-only
     * guess, dropped by the member guard */
    /* Register unique Function helper.compute */
    cbm_registry_add(r, "compute", "proj.pkg.helper.compute", "Function", false);
    {
        cbm_resolution_t res =
            cbm_registry_resolve(r, "unrelated.compute", "proj.app", NULL, NULL, 0);
        ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, res.strategy));
    }

    cbm_registry_free(r);
    PASS();
}

/* A package/namespace-qualified callee whose bare name is defined in several
 * places must resolve to the package named in the call — not collapse onto a
 * single winner. Regression for qualified cross-file calls (e.g. Perl
 * Foo::Bar::sub()) where the same sub name exists in multiple packages. */
TEST(resolve_qualified_disambiguates_same_name) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "save", "proj.lib.App.Alpha.save", "Function", false);
    cbm_registry_add(r, "save", "proj.lib.App.Beta.save", "Function", false);
    cbm_registry_add(r, "save", "proj.lib.App.Gamma.save", "Function", false);

    /* Each fully-qualified call routes to its own package. */
    cbm_resolution_t a =
        cbm_registry_resolve(r, "App::Alpha::save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_STR_EQ(a.qualified_name, "proj.lib.App.Alpha.save");
    ASSERT_STR_EQ(a.strategy, "qualified_suffix");

    cbm_resolution_t b =
        cbm_registry_resolve(r, "App::Beta::save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_STR_EQ(b.qualified_name, "proj.lib.App.Beta.save");

    cbm_resolution_t g =
        cbm_registry_resolve(r, "App::Gamma::save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_STR_EQ(g.qualified_name, "proj.lib.App.Gamma.save");

    /* The dotted callee form (Go/Python/C#) disambiguates identically. */
    cbm_resolution_t dotted =
        cbm_registry_resolve(r, "App.Beta.save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_STR_EQ(dotted.qualified_name, "proj.lib.App.Beta.save");
    ASSERT_STR_EQ(dotted.strategy, "qualified_suffix");

    /* A qualified callee whose tail matches NO candidate falls through to the
     * existing bare-name scoring (never a qualified_suffix result). */
    cbm_resolution_t nomatch =
        cbm_registry_resolve(r, "Other::Pkg::save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_TRUE(!nomatch.strategy || strcmp(nomatch.strategy, "qualified_suffix") != 0);

    /* A bare call stays ambiguous (no qualifier → no disambiguation signal). */
    cbm_resolution_t bare = cbm_registry_resolve(r, "save", "proj.lib.App.Caller", NULL, NULL, 0);
    ASSERT_TRUE(!bare.strategy || strcmp(bare.strategy, "qualified_suffix") != 0);

    cbm_registry_free(r);
    PASS();
}

/* When two candidates share the same qualified tail, a qualified callee is
 * genuinely ambiguous and must fall through to bare-name scoring rather than
 * pick arbitrarily under the high-confidence qualified_suffix strategy. */
TEST(resolve_qualified_ambiguous_tail_falls_through) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "run", "proj.svcA.Foo.Bar.run", "Function", false);
    cbm_registry_add(r, "run", "proj.svcB.Foo.Bar.run", "Function", false);

    /* "Foo::Bar::run" tail matches BOTH candidates → not unique → fall through. */
    cbm_resolution_t res =
        cbm_registry_resolve(r, "Foo::Bar::run", "proj.svcA.Caller", NULL, NULL, 0);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "qualified_suffix") != 0);

    cbm_registry_free(r);
    PASS();
}

/* cbm_registry_add used to discard its `name` argument and re-derive the
 * lookup key from the QN's last dot segment. That made the QN's tail load
 * bearing for the bare-name index every language shares: a Rust cfg twin,
 * minted as "add#cfg(test)", was indexed under that literal string and no bare
 * `add` callee could ever reach it. */
TEST(registry_indexes_by_passed_name_not_qn_tail) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "add", "proj.lib.add#cfg(test)", "Function", false);

    cbm_resolution_t res = cbm_registry_resolve(r, "add", "proj.lib.caller", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.lib.add#cfg(test)");

    cbm_registry_free(r);
    PASS();
}

/* The derived key stays unconditional, and this pins that.
 *
 * A name may carry segments the QN's tail drops, and then the tail is the key
 * callers actually spell. An HCL block is named "resource.aws_instance.web" by
 * find_hcl_block_name while its QN tail is bare "web", which is how an
 * `aws_instance.web.id` reference reaches it. Re-keying the index on the passed
 * name would lose that lookup outright, so the fence gate above leaves these
 * shapes exactly as they were.
 *
 * The Module row registers a shape production cannot produce: every caller of
 * cbm_registry_add gates on cbm_label_is_registry_symbol, which does not admit
 * "Module". It is here because the registry's own contract is per-label-string,
 * not per-caller, and a future label change should not silently drop the stem
 * lookup a bare module reference needs. */
TEST(registry_indexes_a_dotted_name_under_its_tail_too) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "resource.aws_instance.web", "proj.main.resource.aws_instance.web", "Class",
                     false);
    cbm_registry_add(r, "helper.py", "proj.pkg.helper", "Module", false);

    cbm_resolution_t tail = cbm_registry_resolve(r, "web", "proj.main", NULL, NULL, 0);
    ASSERT_STR_EQ(tail.qualified_name, "proj.main.resource.aws_instance.web");

    cbm_resolution_t whole =
        cbm_registry_resolve(r, "resource.aws_instance.web", "proj.main", NULL, NULL, 0);
    ASSERT_STR_EQ(whole.qualified_name, "proj.main.resource.aws_instance.web");

    cbm_resolution_t stem = cbm_registry_resolve(r, "helper", "proj.pkg.caller", NULL, NULL, 0);
    ASSERT_STR_EQ(stem.qualified_name, "proj.pkg.helper");

    cbm_registry_free(r);
    PASS();
}

TEST(resolve_import_map) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "proj.pkg.worker.Process", "Function", false);

    /* Import map: "worker" → "proj.pkg.worker" */
    const char *keys[] = {"worker"};
    const char *vals[] = {"proj.pkg.worker"};

    /* Call "worker.Process" → should resolve via import map */
    cbm_resolution_t res =
        cbm_registry_resolve(r, "worker.Process", "proj.cmd.main", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.pkg.worker.Process");
    ASSERT_STR_EQ(res.strategy, "import_map");
    ASSERT_TRUE(res.confidence >= 0.90);

    cbm_registry_free(r);
    PASS();
}

/* Bare function call (no dot) routed through import_map. The candidate QN
 * must be module_qn.callee, not module_qn — otherwise lookups fall through
 * to name-based resolution and pick a same-named function from a different
 * file. Regression for the @/lib/auth-style import case. */
TEST(resolve_import_map_bare_function) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "requireAdmin", "proj.lib.authorization.requireAdmin", "Function", false);
    /* Same name in another module — without the fix this is what gets picked. */
    cbm_registry_add(r, "requireAdmin", "proj.lib.users.requireAdmin", "Function", false);

    const char *keys[] = {"requireAdmin"};
    const char *vals[] = {"proj.lib.authorization"};

    cbm_resolution_t res =
        cbm_registry_resolve(r, "requireAdmin", "proj.actions.settings", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.lib.authorization.requireAdmin");
    ASSERT_STR_EQ(res.strategy, "import_map");

    cbm_registry_free(r);
    PASS();
}

/* Aliased bare import (`from m import f as g`, called as g()). The import-map
 * value is the full symbol QN (IMPORTS edge targets the function node), and
 * the callee at the site is the alias g — NOT f. Resolution must return the
 * symbol directly instead of appending the alias (which yields m.f.g → miss).
 * Regression for #875. */
TEST(resolve_import_map_bare_alias) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "scan_bash", "proj.security_scan.scan_bash", "Function", false);
    /* Import map: alias "_scan_bash" → FULL SYMBOL QN (not the module). */
    const char *keys[] = {"_scan_bash"};
    const char *vals[] = {"proj.security_scan.scan_bash"};
    cbm_resolution_t res =
        cbm_registry_resolve(r, "_scan_bash", "proj.hooks.pre_tool", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.security_scan.scan_bash");
    ASSERT_STR_EQ(res.strategy, "import_map");
    cbm_registry_free(r);
    PASS();
}

/* Adversarial pin: when import_map already stores the def QN under the alias
 * key, bare alias call must CALLS→def (not invent …M.bridge_execute). Behavior
 * already on main via #875/#979; this locks the Yui G1 shape. */
TEST(resolve_import_map_aliased_from_import) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "execute", "proj.services.satori_bridge.gate.execute", "Function", false);
    /* Alias ghost must not win if somehow registered. */
    cbm_registry_add(r, "bridge_execute", "proj.services.satori_bridge.gate.bridge_execute",
                     "Function", false);

    const char *keys[] = {"bridge_execute"};
    const char *vals[] = {"proj.services.satori_bridge.gate.execute"};

    cbm_resolution_t res =
        cbm_registry_resolve(r, "bridge_execute", "proj.services.yui_core.router", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.services.satori_bridge.gate.execute");
    ASSERT_STR_EQ(res.strategy, "import_map");

    cbm_registry_free(r);
    PASS();
}

TEST(resolve_unique_name) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "UniqueFunc", "proj.deep.path.UniqueFunc", "Function", false);

    /* Call "UniqueFunc" — only one candidate project-wide */
    cbm_resolution_t res =
        cbm_registry_resolve(r, "UniqueFunc", "proj.other.module", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.deep.path.UniqueFunc");
    ASSERT_STR_EQ(res.strategy, "unique_name");

    cbm_registry_free(r);
    PASS();
}

TEST(resolve_unresolved) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "foo", "proj.pkg.foo", "Function", false);

    /* Call "nonexistent" — not in registry */
    cbm_resolution_t res = cbm_registry_resolve(r, "nonexistent", "proj.other", NULL, NULL, 0);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');

    cbm_registry_free(r);
    PASS();
}

/* VB.NET names are case-insensitive: a call spelled CALCULATE reaches the
 * Calculate method (shape from #2885). */
TEST(visual_basic_call_resolution_is_case_insensitive) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "Calculate", "proj.Worker.Calculate", "Method",
                          CBM_LANG_VISUALBASIC, false);
    cbm_resolution_t res =
        cbm_registry_resolve_call_scoped(r, "CALCULATE", "proj.Worker", NULL, NULL, 0,
                                         CBM_LANG_VISUALBASIC, "proj.Worker.Run", false);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.Worker.Calculate");
    /* Every segment of a qualified callee is respelled, not only the last. */
    cbm_registry_add_lang(r, "Helpers", "proj.Helpers.Helpers", "Class", CBM_LANG_VISUALBASIC,
                          false);
    cbm_registry_add_lang(r, "Format", "proj.Helpers.Helpers.Format", "Method",
                          CBM_LANG_VISUALBASIC, false);
    res = cbm_registry_resolve_lang(r, "helpers.format", "proj.Worker", NULL, NULL, 0,
                                    CBM_LANG_VISUALBASIC);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.Helpers.Helpers.Format");
    cbm_registry_free(r);
    PASS();
}

/* References (USAGE, READS, WRITES) fold as calls do: they resolve through
 * cbm_registry_resolve_ref, for production and test code alike. */
TEST(visual_basic_reference_resolution_is_case_insensitive) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "Helpers", "proj.Helpers.Helpers", "Class", CBM_LANG_VISUALBASIC,
                          false);
    cbm_resolution_t res = cbm_registry_resolve_ref(r, "helpers", "proj.Worker", NULL, NULL, 0,
                                                    CBM_LANG_VISUALBASIC, false);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.Helpers.Helpers");
    res = cbm_registry_resolve_ref(r, "HELPERS", "proj.WorkerTests", NULL, NULL, 0,
                                   CBM_LANG_VISUALBASIC, true);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.Helpers.Helpers");
    cbm_registry_free(r);
    PASS();
}

/* The folded retry runs only when the spelling as written finds nothing, so
 * an exact spelling keeps its own target. */
TEST(visual_basic_exact_spelling_wins) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "run", "proj.Lower.run", "Method", CBM_LANG_VISUALBASIC, false);
    cbm_registry_add_lang(r, "RUN", "proj.Upper.RUN", "Method", CBM_LANG_VISUALBASIC, false);
    cbm_resolution_t res =
        cbm_registry_resolve_lang(r, "RUN", "proj.Upper", NULL, NULL, 0, CBM_LANG_VISUALBASIC);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.Upper.RUN");
    cbm_registry_free(r);
    PASS();
}

/* A VB.NET member call whose receiver's declared type is known binds the
 * same-named member of THAT type, not the name-only pick among every class
 * that shares the method name (the P1 shape of the 3E graph audit). */
TEST(visual_basic_receiver_resolution_picks_declared_owner) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "Run", "proj.FileA.HelperA.Run", "Method", CBM_LANG_VISUALBASIC,
                          false);
    cbm_registry_add_lang(r, "Run", "proj.FileB.HelperB.Run", "Method", CBM_LANG_VISUALBASIC,
                          false);
    cbm_resolution_t res = cbm_registry_resolve_vb_receiver(r, "h.Run", "HelperB",
                                                            "proj.FileC.Caller", NULL, 0, false);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.FileB.HelperB.Run");
    ASSERT_STR_EQ(res.strategy, "vb_receiver_type");
    /* VB.NET is case-insensitive, the declared type as written may differ in
     * case from the definition's spelling. */
    res = cbm_registry_resolve_vb_receiver(r, "h.Run", "helperb", "proj.FileC.Caller", NULL, 0,
                                           false);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.FileB.HelperB.Run");
    cbm_registry_free(r);
    PASS();
}

/* A declared receiver type that no candidate's owner matches yields EMPTY:
 * the name-only fallback would bind the member to an unrelated class. */
TEST(visual_basic_receiver_resolution_refuses_unknown_owner) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "Debug", "proj.Tests.Fakes.FakeLogMgr.Debug", "Method",
                          CBM_LANG_VISUALBASIC, false);
    cbm_registry_add_lang(r, "Debug", "proj.Log.OtherLogger.Debug", "Method", CBM_LANG_VISUALBASIC,
                          false);
    /* The receiver's declared type LogMgr is a framework type: unindexed. */
    cbm_resolution_t res = cbm_registry_resolve_vb_receiver(r, "Me.LogMgr.Debug", "LogMgr",
                                                            "proj.Worker", NULL, 0, false);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    cbm_registry_free(r);
    PASS();
}

/* Only VB.NET folds: C# stays case-sensitive, even next to VB.NET symbols. */
TEST(case_folding_is_visual_basic_only) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "Calculate", "proj.Worker.Calculate", "Method", CBM_LANG_CSHARP,
                          false);
    cbm_registry_add_lang(r, "Total", "proj.Vb.Total", "Method", CBM_LANG_VISUALBASIC, false);
    cbm_resolution_t res =
        cbm_registry_resolve_lang(r, "CALCULATE", "proj.Worker", NULL, NULL, 0, CBM_LANG_CSHARP);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    res = cbm_registry_resolve_lang(r, "total", "proj.Worker", NULL, NULL, 0, CBM_LANG_CSHARP);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_many_nodes) {
    cbm_registry_t *r = cbm_registry_new();
    /* Add 500 functions */
    for (int i = 0; i < 500; i++) {
        char name[32], qn[64];
        snprintf(name, sizeof(name), "func_%d", i);
        snprintf(qn, sizeof(qn), "proj.pkg.func_%d", i);
        cbm_registry_add(r, name, qn, "Function", false);
    }
    ASSERT_EQ(cbm_registry_size(r), 500);

    /* Resolve one */
    cbm_resolution_t res = cbm_registry_resolve(r, "func_250", "proj.pkg", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.pkg.func_250");

    cbm_registry_free(r);
    PASS();
}

/* ── Confidence band ───────────────────────────────────────────── */

TEST(confidence_band_high) {
    ASSERT_STR_EQ(cbm_confidence_band(0.95), "high");
    ASSERT_STR_EQ(cbm_confidence_band(0.70), "high");
    PASS();
}

TEST(confidence_band_medium) {
    ASSERT_STR_EQ(cbm_confidence_band(0.55), "medium");
    ASSERT_STR_EQ(cbm_confidence_band(0.45), "medium");
    PASS();
}

TEST(confidence_band_speculative) {
    ASSERT_STR_EQ(cbm_confidence_band(0.40), "speculative");
    ASSERT_STR_EQ(cbm_confidence_band(0.25), "speculative");
    ASSERT_STR_EQ(cbm_confidence_band(0.20), "");
    ASSERT_STR_EQ(cbm_confidence_band(0.0), "");
    PASS();
}

/* ── Suffix match resolution ──────────────────────────────────── */

TEST(resolve_suffix_match) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "proj.svcA.Process", "Function", false);
    cbm_registry_add(r, "Process", "proj.svcB.Process", "Function", false);

    /* Caller in svcA — should prefer svcA via import distance */
    cbm_resolution_t res = cbm_registry_resolve(r, "Process", "proj.svcA.caller", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.svcA.Process");
    ASSERT_STR_EQ(res.strategy, "suffix_match");
    ASSERT_TRUE(res.confidence >= 0.50 && res.confidence <= 0.60);

    cbm_registry_free(r);
    PASS();
}

/* A name with more than REG_MAX_CANDIDATES (256) registered definitions is
 * unresolvable by name alone: the candidate penalty floors its confidence to
 * ~3/count (noise), while walking the candidate array per file dominated
 * usage-resolution CPU on the Linux kernel ("flags"/"dev"/"list_head" have
 * 4-7k definitions each). resolve must bail out with an empty result instead
 * of scanning and emitting a near-zero-confidence edge. */
TEST(resolve_caps_unresolvably_ambiguous_names) {
    cbm_registry_t *r = cbm_registry_new();
    for (int i = 0; i < 300; i++) {
        char qn[64];
        snprintf(qn, sizeof(qn), "proj.mod%d.flags", i);
        cbm_registry_add(r, "flags", qn, "Variable", false);
    }
    cbm_resolution_t res = cbm_registry_resolve(r, "flags", "proj.other.caller", NULL, NULL, 0);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');

    /* Same-module resolution still wins regardless of candidate count. */
    res = cbm_registry_resolve(r, "flags", "proj.mod7", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.mod7.flags");
    ASSERT_STR_EQ(res.strategy, "same_module");

    cbm_registry_free(r);
    PASS();
}

/* #2924: the candidate cap is for names that would have to be weighed. A
 * qualified callee whose whole tail names exactly one candidate needs none,
 * so it resolves however crowded the bare name is. */
TEST(resolve_qualified_callee_past_candidate_cap_issue2924) {
    cbm_registry_t *r = cbm_registry_new();
    for (int i = 0; i < 300; i++) {
        char qn[64];
        snprintf(qn, sizeof(qn), "proj.mod%d.S.new", i);
        cbm_registry_add(r, "new", qn, "Method", false);
    }
    cbm_registry_add(r, "new", "proj.other.Other.new", "Method", false);

    cbm_resolution_t res =
        cbm_registry_resolve(r, "other::Other::new", "proj.app.run", NULL, NULL, 0);
    ASSERT_NOT_NULL(res.qualified_name);
    ASSERT_STR_EQ(res.qualified_name, "proj.other.Other.new");
    ASSERT_STR_EQ(res.strategy, "qualified_suffix");

    /* A tail several candidates share, one none has, and the bare name all
     * stay unresolved. */
    res = cbm_registry_resolve(r, "S::new", "proj.app.run", NULL, NULL, 0);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    res = cbm_registry_resolve(r, "Missing::new", "proj.app.run", NULL, NULL, 0);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    res = cbm_registry_resolve(r, "new", "proj.app.run", NULL, NULL, 0);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');

    cbm_registry_free(r);
    PASS();
}

/* Past the cap, the tail answers only for a qualifier that names this
 * project's own namespace: a dependency's name that ends like a project
 * definition abstains, as it did before the cap was lifted for tails. */
static cbm_registry_t *crowded_registry(const char *name, const char *label) {
    cbm_registry_t *r = cbm_registry_new();
    for (int i = 0; i < 300; i++) {
        char qn[64];
        snprintf(qn, sizeof(qn), "proj.pad%d.S.%s", i, name);
        cbm_registry_add(r, name, qn, label, false);
    }
    return r;
}

static bool resolves_to(cbm_resolution_t res, const char *qn) {
    return res.qualified_name && strcmp(res.qualified_name, qn) == 0 &&
           strcmp(res.strategy, "qualified_suffix") == 0;
}

static bool unresolved(cbm_resolution_t res) {
    return res.qualified_name == NULL || res.qualified_name[0] == '\0';
}

TEST(resolve_past_cap_rust_dependency_root_abstains_issue2924) {
    /* tokio: `use std::sync::atomic::AtomicUsize;` then `AtomicUsize::new(0)`
     * must not land on the project's own loom shim. */
    cbm_registry_t *r = crowded_registry("new", "Method");
    cbm_registry_add(r, "new", "proj.loom.shim.AtomicUsize.new", "Method", false);
    cbm_registry_add(r, "new", "proj.shapes.Square.new", "Method", false);
    /* The project's own namespaces, as the caller reaches them. */
    ASSERT_TRUE(unresolved(
        cbm_registry_resolve_lang(r, "AtomicUsize::new", "proj.sync.x", NULL, NULL, 0, CBM_LANG_RUST)));
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "atomic::AtomicUsize::new", "proj.sync.x",
                                                     NULL, NULL, 0, CBM_LANG_RUST)));
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_lang(r, "shapes::Square::new", "proj.app.run",
                                                      NULL, NULL, 0, CBM_LANG_RUST),
                            "proj.shapes.Square.new"));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_rust_sibling_namespace_and_import_resolve_issue2924) {
    cbm_registry_t *r = crowded_registry("new", "Method");
    cbm_registry_add(r, "new", "proj.loom.shim.AtomicUsize.new", "Method", false);
    /* The same tail needs the caller beside it, or an import that bound its root. */
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "shim::AtomicUsize::new", "proj.sync.x",
                                                     NULL, NULL, 0, CBM_LANG_RUST)));
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_lang(r, "shim::AtomicUsize::new", "proj.loom.x",
                                                      NULL, NULL, 0, CBM_LANG_RUST),
                            "proj.loom.shim.AtomicUsize.new"));
    const char *keys[] = {"shim"};
    const char *vals[] = {"proj.elsewhere.unrelated"};
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_lang(r, "shim::AtomicUsize::new", "proj.sync.x",
                                                      keys, vals, 1, CBM_LANG_RUST),
                            "proj.loom.shim.AtomicUsize.new"));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_rust_project_import_name_resolves_issue2924) {
    /* `use crate::loom::cell::UnsafeCell;` through a re-export: the import does
     * not resolve, but its path starts in the project. */
    cbm_registry_t *r = crowded_registry("new", "Method");
    cbm_registry_add(r, "new", "proj.mocks.UnsafeCell.new", "Method", false);
    const char *names[] = {"UnsafeCell"};
    cbm_registry_project_names_begin(names, 1);
    cbm_resolution_t res = cbm_registry_resolve_lang(r, "UnsafeCell::new", "proj.sync.x", NULL,
                                                     NULL, 0, CBM_LANG_RUST);
    cbm_registry_project_names_end();
    ASSERT_TRUE(resolves_to(res, "proj.mocks.UnsafeCell.new"));
    /* The names end with their file. */
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "UnsafeCell::new", "proj.sync.x", NULL,
                                                     NULL, 0, CBM_LANG_RUST)));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_rust_method_call_abstains_issue2924) {
    /* `server.index()` is a method call on a value, not a path into the module
     * `server` that happens to sit beside the caller. */
    cbm_registry_t *r = crowded_registry("index", "Method");
    cbm_registry_add(r, "index", "proj.src.server.index", "Function", false);
    ASSERT_TRUE(unresolved(cbm_registry_resolve_call_lang(r, "server.index", "proj.src.sync", NULL,
                                                          NULL, 0, CBM_LANG_RUST)));
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_call_lang(r, "server::index", "proj.src.sync",
                                                           NULL, NULL, 0, CBM_LANG_RUST),
                            "proj.src.server.index"));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_go_external_package_abstains_issue2924) {
    /* `http.Get` on net/http, with a project package of the same name. */
    cbm_registry_t *r = crowded_registry("Get", "Function");
    cbm_registry_add(r, "Get", "proj.internal.http.Get", "Function", false);
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "http.Get", "proj.cmd.main", NULL, NULL, 0,
                                                     CBM_LANG_GO)));
    /* From inside that package's own tree it is the project's. */
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_lang(r, "http.Get", "proj.internal.http.client",
                                                      NULL, NULL, 0, CBM_LANG_GO),
                            "proj.internal.http.Get"));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_ruby_external_constant_abstains_issue2924) {
    /* A gem's `Faraday::Connection.new` against a project shim that ends alike. */
    cbm_registry_t *r = crowded_registry("new", "Method");
    cbm_registry_add(r, "new", "proj.lib.shim.Faraday.Connection.new", "Method", false);
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "Faraday::Connection.new",
                                                     "proj.app.client", NULL, NULL, 0,
                                                     CBM_LANG_RUBY)));
    ASSERT_TRUE(resolves_to(cbm_registry_resolve_lang(r, "Faraday::Connection.new",
                                                      "proj.lib.shim.client", NULL, NULL, 0,
                                                      CBM_LANG_RUBY),
                            "proj.lib.shim.Faraday.Connection.new"));
    cbm_registry_free(r);
    PASS();
}

TEST(resolve_past_cap_base_name_leaves_members_out_issue2924) {
    /* A qualified base-class name past the cap: a Method whose QN ends alike
     * competes for it unless members are left out, as for a base elsewhere. */
    cbm_registry_t *r = crowded_registry("Base", "Method");
    cbm_registry_add(r, "Base", "proj.ns.Base", "Class", false);
    cbm_registry_add(r, "Base", "proj.other.ns.Base", "Method", false);
    ASSERT_TRUE(resolves_to(
        cbm_registry_resolve_base(r, "ns::Base", "proj.app.run", NULL, NULL, 0, CBM_LANG_RUST),
        "proj.ns.Base"));
    /* An ordinary reference still counts the Method, so the tail is shared. */
    ASSERT_TRUE(unresolved(
        cbm_registry_resolve_lang(r, "ns::Base", "proj.app.run", NULL, NULL, 0, CBM_LANG_RUST)));
    cbm_registry_free(r);
    PASS();
}

/* ── Import map suffix resolution ─────────────────────────────── */

TEST(resolve_import_map_suffix) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Foo", "proj.other.sub.Foo", "Function", false);

    const char *keys[] = {"other"};
    const char *vals[] = {"proj.other"};

    /* "other.Foo" → exact "proj.other.Foo" not found →
     * suffix scan finds "proj.other.sub.Foo" */
    cbm_resolution_t res = cbm_registry_resolve(r, "other.Foo", "proj.pkg", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.other.sub.Foo");
    ASSERT_STR_EQ(res.strategy, "import_map_suffix");
    ASSERT_TRUE(res.confidence >= 0.80 && res.confidence <= 0.90);

    cbm_registry_free(r);
    PASS();
}

/* ── Import reachability tests ────────────────────────────────── */

TEST(resolve_is_import_reachable) {
    /* Test import reachability through unique_name confidence penalty.
     * is_import_reachable is static, so we test it indirectly. */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Helper", "proj.shared.utils.Helper", "Function", false);

    /* With import covering the module → full confidence */
    const char *keys1[] = {"utils"};
    const char *vals1[] = {"proj.shared.utils"};
    cbm_resolution_t res = cbm_registry_resolve(r, "Helper", "proj.caller", keys1, vals1, 1);
    ASSERT_STR_EQ(res.strategy, "unique_name");
    ASSERT_TRUE(res.confidence >= 0.70); /* 0.75, not halved */

    /* With import NOT covering the module → halved */
    const char *keys2[] = {"other"};
    const char *vals2[] = {"proj.other"};
    res = cbm_registry_resolve(r, "Helper", "proj.caller", keys2, vals2, 1);
    ASSERT_STR_EQ(res.strategy, "unique_name");
    ASSERT_TRUE(res.confidence <= 0.40); /* 0.75 * 0.5 = 0.375 */

    cbm_registry_free(r);
    PASS();
}

TEST(resolve_import_reachable_prefix) {
    /* "proj.handler.sub.Process" should be reachable via import "proj.handler" */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "proj.handler.sub.Process", "Function", false);

    const char *keys[] = {"handler"};
    const char *vals[] = {"proj.handler"};
    cbm_resolution_t res = cbm_registry_resolve(r, "Process", "proj.caller", keys, vals, 1);
    ASSERT_STR_EQ(res.strategy, "unique_name");
    ASSERT_TRUE(res.confidence >= 0.70); /* reachable → no penalty */

    cbm_registry_free(r);
    PASS();
}

/* The per-file reachability memo answers exactly what the uncached check
 * answers, file after file: its key arena opens on the first memoized key and
 * is destroyed with the file, and one key is longer than the arena's first
 * block. The two files import different packages, so a memo leaking between
 * files would flip an answer. */
TEST(reach_cache_memo_matches_uncached_across_files) {
    static char long_qn[6000];
    memset(long_qn, 'a', sizeof(long_qn) - 1);
    long_qn[sizeof(long_qn) - 1] = '\0';
    memcpy(long_qn, "pkg.io.", 7);
    long_qn[5000] = '.';
    const char *cands[] = {"pkg.io.Reader", "pkg.net.Dial", "other.fmt.Println", long_qn};
    enum { NCANDS = 4 };
    const char *imports_io[] = {"pkg.io"};
    const char *imports_net[] = {"pkg.net", "other.fmt"};
    for (int file = 0; file < 4; file++) {
        bool io = (file % 2) == 0;
        const char **imports = io ? imports_io : imports_net;
        int nimports = io ? 1 : 2;
        bool expect[NCANDS];
        for (int i = 0; i < NCANDS; i++) {
            expect[i] =
                cbm_registry_is_import_reachable(cands[i], imports, nimports, CBM_LANG_COUNT);
        }
        /* the uncached answers really differ between the files */
        ASSERT_EQ(expect[0], io);
        ASSERT_EQ(expect[1], !io);
        ASSERT_EQ(expect[3], io);
        cbm_registry_reach_cache_begin(8);
        for (int pass = 0; pass < 2; pass++) { /* the second pass is served by the memo */
            for (int i = 0; i < NCANDS; i++) {
                ASSERT_EQ(
                    cbm_registry_is_import_reachable(cands[i], imports, nimports, CBM_LANG_COUNT),
                    expect[i]);
            }
        }
        cbm_registry_reach_cache_end();
    }
    PASS();
}

/* ── Negative import evidence ─────────────────────────────────── */

TEST(negative_import_rejects_unimported) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "proj.billing.Process", "Function", false);
    cbm_registry_add(r, "Process", "proj.handler.Process", "Function", false);

    /* Import only handler's module — suffix_match should prefer handler */
    const char *keys[] = {"handler"};
    const char *vals[] = {"proj.handler"};
    cbm_resolution_t res = cbm_registry_resolve(r, "Process", "proj.caller", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.handler.Process");

    cbm_registry_free(r);
    PASS();
}

/* ── Fuzzy resolve ────────────────────────────────────────────── */

TEST(fuzzy_resolve_single_candidate) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "CreateOrder", "svcA.handlers.CreateOrder", "Function", false);
    cbm_registry_add(r, "ValidateOrder", "svcB.validators.ValidateOrder", "Function", false);

    /* FuzzyResolve should find by simple name even with unknown prefix */
    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknownPkg.CreateOrder", "svcC.caller", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_STR_EQ(fr.result.qualified_name, "svcA.handlers.CreateOrder");

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_nonexistent) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "CreateOrder", "svcA.handlers.CreateOrder", "Function", false);

    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "NonExistent", "svcC.caller", NULL, NULL, 0);
    ASSERT_FALSE(fr.ok);

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_multiple_best_by_distance) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "svcA.handlers.Process", "Function", false);
    cbm_registry_add(r, "Process", "svcB.handlers.Process", "Function", false);

    /* Caller in svcA — should prefer svcA */
    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknown.Process", "svcA.other", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_STR_EQ(fr.result.qualified_name, "svcA.handlers.Process");

    /* Caller in svcB — should prefer svcB */
    fr = cbm_registry_fuzzy_resolve(r, "unknown.Process", "svcB.other", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_STR_EQ(fr.result.qualified_name, "svcB.handlers.Process");

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_deep_name_extraction) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "DoWork", "myproject.utils.DoWork", "Function", false);

    /* Deeply qualified callee — should extract "DoWork" */
    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "some.deep.module.DoWork", "myproject.caller", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_STR_EQ(fr.result.qualified_name, "myproject.utils.DoWork");

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_empty_registry) {
    cbm_registry_t *r = cbm_registry_new();

    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "SomeFunc", "myproject.caller", NULL, NULL, 0);
    ASSERT_FALSE(fr.ok);

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_confidence_single) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Handler", "proj.svc.Handler", "Function", false);

    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknownPkg.Handler", "proj.caller", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_TRUE(fr.result.confidence >= 0.35 && fr.result.confidence <= 0.45);
    ASSERT_STR_EQ(fr.result.strategy, "fuzzy");

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_resolve_confidence_distance) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Process", "proj.svcA.Process", "Function", false);
    cbm_registry_add(r, "Process", "proj.svcB.Process", "Function", false);

    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknownPkg.Process", "proj.svcA.other", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_TRUE(fr.result.confidence >= 0.25 && fr.result.confidence <= 0.35);
    ASSERT_STR_EQ(fr.result.strategy, "fuzzy");

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_penalty_unreachable_import) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Handler", "proj.billing.Handler", "Function", false);

    /* Import for different module → confidence halved */
    const char *keys[] = {"other"};
    const char *vals[] = {"proj.other"};
    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknown.Handler", "proj.caller", keys, vals, 1);
    ASSERT_TRUE(fr.ok);
    /* 0.40 * 0.5 = 0.20 */
    ASSERT_TRUE(fr.result.confidence >= 0.15 && fr.result.confidence <= 0.25);

    cbm_registry_free(r);
    PASS();
}

TEST(fuzzy_no_import_map_passthrough) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Handler", "proj.billing.Handler", "Function", false);

    /* nil import map → full confidence */
    cbm_fuzzy_result_t fr =
        cbm_registry_fuzzy_resolve(r, "unknown.Handler", "proj.caller", NULL, NULL, 0);
    ASSERT_TRUE(fr.ok);
    ASSERT_TRUE(fr.result.confidence >= 0.35 && fr.result.confidence <= 0.45);

    cbm_registry_free(r);
    PASS();
}

/* ── Perl builtin guard (#459 follow-up: call-graph noise) ───────── */

TEST(perl_builtin_set_recognizes_core_builtins) {
    /* Representative core builtins from across the sorted set. */
    ASSERT_TRUE(cbm_perl_is_builtin("push"));
    ASSERT_TRUE(cbm_perl_is_builtin("shift"));
    ASSERT_TRUE(cbm_perl_is_builtin("keys"));
    ASSERT_TRUE(cbm_perl_is_builtin("sprintf"));
    ASSERT_TRUE(cbm_perl_is_builtin("abs"));   /* first element */
    ASSERT_TRUE(cbm_perl_is_builtin("write")); /* last element */
    ASSERT_TRUE(cbm_perl_is_builtin("wantarray"));
    PASS();
}

TEST(perl_builtin_set_rejects_project_subs) {
    /* Genuine project sub names and edge inputs must NOT be flagged. */
    ASSERT_FALSE(cbm_perl_is_builtin("helper"));
    ASSERT_FALSE(cbm_perl_is_builtin("process_request"));
    ASSERT_FALSE(cbm_perl_is_builtin("Push")); /* case-sensitive */
    ASSERT_FALSE(cbm_perl_is_builtin(""));
    ASSERT_FALSE(cbm_perl_is_builtin(NULL));
    PASS();
}

TEST(perl_suppress_drops_weak_builtin_and_method_matches) {
    /* #476: a builtin/method call that landed via a WEAK short-name strategy is
     * generic-resolver noise and must be suppressed. */
    ASSERT_TRUE(cbm_perl_suppress_generic_match(true, false, "push", "suffix_match"));
    ASSERT_TRUE(cbm_perl_suppress_generic_match(true, false, "keys", "unique_name"));
    ASSERT_TRUE(cbm_perl_suppress_generic_match(true, true, "commit", "suffix_match"));
    ASSERT_TRUE(cbm_perl_suppress_generic_match(true, true, "log", "unique_name"));
    PASS();
}

TEST(perl_suppress_keeps_high_confidence_and_genuine_calls) {
    /* #476: high-confidence strategies are kept so a genuine same-file/imported
     * call to a builtin-named sub still resolves (criterion d). */
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, false, "log", "same_module"));
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, false, "open", "import_map"));
    /* import_map_suffix is a genuine import resolution (conf 0.85), not a weak
     * short-name guess — a '::'-qualified call resolved this way must be kept. */
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, true, "Foo::Bar::m", "import_map_suffix"));
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, true, "commit", "same_module"));
    /* A genuine non-builtin function call is never suppressed (edge survives). */
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, false, "helper", "suffix_match"));
    /* Non-Perl languages are never affected. */
    ASSERT_FALSE(cbm_perl_suppress_generic_match(false, false, "push", "suffix_match"));
    ASSERT_FALSE(cbm_perl_suppress_generic_match(false, true, "commit", "suffix_match"));
    /* No match (NULL/empty strategy) → nothing to suppress. */
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, false, "push", NULL));
    ASSERT_FALSE(cbm_perl_suppress_generic_match(true, true, "commit", ""));
    PASS();
}

/* 2026-09-16 probe on torvalds/linux: a Makefile target bound the C function
 * `sk_psock.eval` through unique_name. Build and configuration languages have
 * no cross-language call semantics, so for them a unique match into another
 * language is a collision by construction; a code caller keeps #1572. */
TEST(cross_language_config_caller_drops_unique_name_too) {
    ASSERT_TRUE(cbm_suppress_cross_language_suffix_match(CBM_LANG_MAKEFILE, "include/linux/skmsg.h",
                                                         "unique_name"));
    ASSERT_TRUE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_CMAKE, "src/main.c", "unique_name"));
    ASSERT_TRUE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_YAML, "app/models.py", "unique_name"));
    /* A code caller's unique_name into another language is still #1572. */
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(
        CBM_LANG_PYTHON, "web/src/pages/Editor.js", "unique_name"));
    /* Same-language config targets are untouched. */
    ASSERT_FALSE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_MAKEFILE, "lib/Makefile", "unique_name"));
    /* Receiver-aware strategies are never this guard's business. */
    ASSERT_FALSE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_MAKEFILE, "src/main.c", "same_module"));
    PASS();
}

/* Same-named candidates that tie on test-status and namespace proximity used
 * to be settled by bucket position, i.e. by the order files were registered:
 * two indexes of one kernel tree differed by 632 CALLS edges, `dev_name`
 * landing on any of twenty same-named struct fields or on nothing at all.
 * The tie is now a function of the candidate set: the more plainly callable
 * candidate (the function over the fields), then the smaller QN, whichever
 * order the registry was built in (O9). */
TEST(registry_tie_break_is_independent_of_registration_order) {
    const char *cands[] = {
        "proj.drivers.media.cec.i2c.ch7322.ch7322_conn_match.dev_name", /* struct field */
        "proj.sound.soc.codecs.tas2783-sdw.tas2783_prv.dev_name",       /* struct field */
        "proj.include.linux.device.dev_name",                           /* the function */
        "proj.arch.um.drivers.pty.pty_chan.dev_name",                   /* struct field */
    };
    const char *labels[] = {"Field", "Field", "Function", "Field"};
    const int n = 4;

    cbm_registry_t *forward = cbm_registry_new();
    cbm_registry_t *backward = cbm_registry_new();
    for (int i = 0; i < n; i++) {
        cbm_registry_add(forward, "dev_name", cands[i], labels[i], false);
        cbm_registry_add(backward, "dev_name", cands[n - 1 - i], labels[n - 1 - i], false);
    }

    /* A far-away caller with no imports: every candidate scores the same. */
    cbm_resolution_t f =
        cbm_registry_resolve(forward, "dev_name", "proj.kernel.irq.msi", NULL, NULL, 0);
    cbm_resolution_t b =
        cbm_registry_resolve(backward, "dev_name", "proj.kernel.irq.msi", NULL, NULL, 0);
    ASSERT_NOT_NULL(f.qualified_name);
    ASSERT_NOT_NULL(b.qualified_name);
    ASSERT_STR_EQ(f.qualified_name, "proj.include.linux.device.dev_name");
    ASSERT_STR_EQ(b.qualified_name, "proj.include.linux.device.dev_name");
    ASSERT_STR_EQ(f.strategy, "suffix_match");
    ASSERT_STR_EQ(b.strategy, "suffix_match");

    /* Equal kind: the smaller QN, from either order. */
    cbm_registry_t *lex_a = cbm_registry_new();
    cbm_registry_t *lex_b = cbm_registry_new();
    cbm_registry_add(lex_a, "sg_next", "proj.tools.virtio.scatterlist.sg_next", "Function", false);
    cbm_registry_add(lex_a, "sg_next", "proj.include.linux.scatterlist.sg_next", "Function", false);
    cbm_registry_add(lex_b, "sg_next", "proj.include.linux.scatterlist.sg_next", "Function", false);
    cbm_registry_add(lex_b, "sg_next", "proj.tools.virtio.scatterlist.sg_next", "Function", false);
    cbm_resolution_t la =
        cbm_registry_resolve(lex_a, "sg_next", "proj.drivers.scsi.arm_scsi", NULL, NULL, 0);
    cbm_resolution_t lb =
        cbm_registry_resolve(lex_b, "sg_next", "proj.drivers.scsi.arm_scsi", NULL, NULL, 0);
    ASSERT_STR_EQ(la.qualified_name, "proj.include.linux.scatterlist.sg_next");
    ASSERT_STR_EQ(lb.qualified_name, "proj.include.linux.scatterlist.sg_next");

    /* Proximity outranks the tie order: the sibling wins over a shallower stranger. */
    cbm_registry_t *proximity = cbm_registry_new();
    cbm_registry_add(proximity, "vnic_rq_free", "proj.lib.vnic_rq_free", "Function", false);
    cbm_registry_add(proximity, "vnic_rq_free", "proj.drivers.scsi.fnic.vnic_rq.vnic_rq_free",
                     "Function", false);
    cbm_resolution_t nr = cbm_registry_resolve(proximity, "vnic_rq_free",
                                               "proj.drivers.scsi.fnic.fnic_res", NULL, NULL, 0);
    ASSERT_STR_EQ(nr.qualified_name, "proj.drivers.scsi.fnic.vnic_rq.vnic_rq_free");

    cbm_registry_free(forward);
    cbm_registry_free(backward);
    cbm_registry_free(lex_a);
    cbm_registry_free(lex_b);
    cbm_registry_free(proximity);
    PASS();
}

/* A call names something callable. When same-named candidates tie, a method
 * must not lose to a property or field that merely shares its name. Exposed
 * (Kotlin): `cities.selectAll().where { ... }` bound to the property
 * `AbstractQuery.where` instead of the jdbc `Query.where` function, because the
 * two QNs have the same depth and "exposed-core" sorts first; main moved 785 ->
 * 1,648 Kotlin CALLS edges onto Variable/Field targets this way. */
TEST(registry_tie_prefers_callable_over_property) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(
        r, "where",
        "proj.exposed-core.src.main.kotlin.org.jetbrains.exposed.v1.core.AbstractQuery.where",
        "Variable", false);
    cbm_registry_add(r, "where",
                     "proj.exposed-jdbc.src.main.kotlin.org.jetbrains.exposed.v1.jdbc.Query.where",
                     "Method", false);
    /* A deeper method still beats a shallower field: kind decides before order. */
    cbm_registry_add(r, "limit", "proj.exposed-core.Table.limit", "Field", false);
    cbm_registry_add(r, "limit", "proj.exposed-jdbc.src.main.kotlin.jdbc.Query.limit", "Method",
                     false);

    const char *caller =
        "proj.exposed-tests.src.test.kotlin.org.jetbrains.exposed.v1.tests.SelectTests";
    cbm_resolution_t w = cbm_registry_resolve(r, "where", caller, NULL, NULL, 0);
    cbm_resolution_t l = cbm_registry_resolve(r, "limit", caller, NULL, NULL, 0);
    ASSERT_STR_EQ(w.qualified_name,
                  "proj.exposed-jdbc.src.main.kotlin.org.jetbrains.exposed.v1.jdbc.Query.where");
    ASSERT_STR_EQ(l.qualified_name, "proj.exposed-jdbc.src.main.kotlin.jdbc.Query.limit");
    cbm_registry_free(r);
    PASS();
}

/* Nesting depth says nothing about which same-named method a call means.
 * django: `Model.objects.filter(...)` from tests/ tied between
 * `QuerySet.filter` and the template `Library.filter`; "least nested wins"
 * picked Library (one segment shallower) for most of the ~5,600 `objects.X`
 * calls (QuerySet share 57 % -> 24 %). Equal-kind ties now fall to the QN
 * order alone, which is still a pure function of the candidate set (O9). */
TEST(registry_tie_ignores_nesting_depth) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "filter", "proj.django.template.library.Library.filter", "Method", false);
    cbm_registry_add(r, "filter", "proj.django.db.models.query.QuerySet.filter", "Method", false);
    cbm_resolution_t f =
        cbm_registry_resolve(r, "filter", "proj.tests.lookup.tests", NULL, NULL, 0);
    ASSERT_STR_EQ(f.qualified_name, "proj.django.db.models.query.QuerySet.filter");
    ASSERT_STR_EQ(f.strategy, "suffix_match");
    cbm_registry_free(r);
    PASS();
}

/* .NET reference assemblies (`src/libraries/<Asm>/ref/<Asm>.cs`) declare every
 * public member of an assembly with a `throw null` body in one shallow file.
 * A call that ties between such a stub and the implementation must reach the
 * implementation: dotnet/runtime had 14.1 % of its CALLS on ref/ stubs (4.9 %
 * in v0.11.0) once ties preferred the shallower, then the smaller ("ref" <
 * "src") QN. The preference is C#'s alone: elsewhere a `ref` directory is an
 * ordinary name. */
TEST(registry_tie_prefers_csharp_implementation_over_ref_stub) {
    cbm_registry_t *r = cbm_registry_new();
    /* Shallower stub vs deeper implementation (MemoryStream). */
    cbm_registry_add_lang(
        r, "MemoryStream",
        "proj.src.libraries.System.Runtime.ref.System.Runtime.MemoryStream.MemoryStream", "Method",
        CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(
        r, "MemoryStream",
        "proj.src.libraries.System.Private.CoreLib.src.System.IO.MemoryStream.MemoryStream",
        "Method", CBM_LANG_CSHARP, false);
    /* Equal depth, "ref" sorts before "src" (WithCancellation). */
    cbm_registry_add_lang(r, "WithCancellation",
                          "proj.src.libraries.System.Linq.Parallel.ref.System.Linq."
                          "ParallelEnumerable.WithCancellation",
                          "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "WithCancellation",
                          "proj.src.libraries.System.Linq.Parallel.src.System.Linq."
                          "ParallelEnumerable.WithCancellation",
                          "Method", CBM_LANG_CSHARP, false);
    /* Not C#: a `ref` directory gets no special treatment. */
    cbm_registry_add_lang(r, "resolve", "proj.lib.ref.Resolver.resolve", "Method", CBM_LANG_JAVA,
                          false);
    cbm_registry_add_lang(r, "resolve", "proj.lib.src.Resolver.resolve", "Method", CBM_LANG_JAVA,
                          false);

    const char *caller = "proj.src.libraries.System.Security.Cryptography.src.CapiHelper";
    cbm_resolution_t ms = cbm_registry_resolve(r, "MemoryStream", caller, NULL, NULL, 0);
    cbm_resolution_t wc = cbm_registry_resolve(r, "WithCancellation", caller, NULL, NULL, 0);
    cbm_resolution_t jv = cbm_registry_resolve(r, "resolve", "proj.app.Main", NULL, NULL, 0);
    ASSERT_STR_EQ(
        ms.qualified_name,
        "proj.src.libraries.System.Private.CoreLib.src.System.IO.MemoryStream.MemoryStream");
    ASSERT_STR_EQ(wc.qualified_name, "proj.src.libraries.System.Linq.Parallel.src.System.Linq."
                                     "ParallelEnumerable.WithCancellation");
    ASSERT_STR_EQ(jv.qualified_name, "proj.lib.ref.Resolver.resolve");
    cbm_registry_free(r);
    PASS();
}

TEST(lang_resolution_compatible_families) {
    /* Same language and the interop families the resolvers already honour. */
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_PYTHON, CBM_LANG_PYTHON));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_JAVASCRIPT, CBM_LANG_TYPESCRIPT));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_VUE, CBM_LANG_TSX));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_C, CBM_LANG_CPP));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_OBJC, CBM_LANG_C));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_KOTLIN, CBM_LANG_JAVA));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_SWIFT, CBM_LANG_OBJC));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_OBJC, CBM_LANG_SWIFT));
    /* Unknown on either side: no evidence, no filter. */
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_COUNT, CBM_LANG_PYTHON));
    ASSERT_TRUE(cbm_lang_resolution_compatible(CBM_LANG_JAVASCRIPT, CBM_LANG_COUNT));
    /* Across families: never by name alone. */
    ASSERT_FALSE(cbm_lang_resolution_compatible(CBM_LANG_JAVASCRIPT, CBM_LANG_PYTHON));
    ASSERT_FALSE(cbm_lang_resolution_compatible(CBM_LANG_PYTHON, CBM_LANG_TSX));
    ASSERT_FALSE(cbm_lang_resolution_compatible(CBM_LANG_GO, CBM_LANG_C));
    ASSERT_FALSE(cbm_lang_resolution_compatible(CBM_LANG_SWIFT, CBM_LANG_KOTLIN));
    ASSERT_FALSE(cbm_lang_resolution_compatible(CBM_LANG_MAKEFILE, CBM_LANG_C));
    /* Synthetic LSP sources carry their language. */
    ASSERT_EQ(cbm_registry_synthetic_path_language("<python-builtins>"), CBM_LANG_PYTHON);
    ASSERT_EQ(cbm_registry_synthetic_path_language("<kotlin-builtins>"), CBM_LANG_KOTLIN);
    ASSERT_EQ(cbm_registry_synthetic_path_language("app.py"), CBM_LANG_COUNT);
    ASSERT_EQ(cbm_registry_synthetic_path_language(NULL), CBM_LANG_COUNT);
    PASS();
}

/* Resolve with the unfiltered chain, then apply the cross-language veto the
 * way pass_calls.c / pass_parallel.c do. */
static cbm_resolution_t xl_resolve(const cbm_registry_t *r, CBMLanguage lang, const char *callee,
                                   const char *module_qn) {
    cbm_resolution_t res = cbm_registry_resolve(r, callee, module_qn, NULL, NULL, 0);
    if (cbm_registry_name_guess_vetoed(r, lang, &res)) {
        res = (cbm_resolution_t){0};
    }
    return res;
}

TEST(name_guess_vetoed_across_languages) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "get", "builtins.dict.get", "Method", CBM_LANG_PYTHON, false);
    cbm_registry_add_lang(r, "patch", "proj.web.Panel.patch", "Function", CBM_LANG_TSX, false);
    cbm_registry_add_lang(r, "patch", "proj.api.client.patch", "Function", CBM_LANG_PYTHON, false);
    cbm_registry_add(r, "legacy", "proj.x.legacy", "Function", false); /* unknown language */

    /* JS `app.get`: the only "get" is Python's -> EMPTY, not unique_name. */
    cbm_resolution_t res = xl_resolve(r, CBM_LANG_JAVASCRIPT, "app.get", "proj.app");
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    /* Python keeps its own builtin. */
    res = xl_resolve(r, CBM_LANG_PYTHON, "d.get", "proj.tool");
    ASSERT_STR_EQ(res.qualified_name, "builtins.dict.get");
    ASSERT_STR_EQ(res.strategy, "unique_name");
    /* Two same-named candidates: the chain still picks by import distance;
     * the answer stands only for a caller that can call the winner. */
    res = xl_resolve(r, CBM_LANG_PYTHON, "patch", "proj.api.x");
    ASSERT_STR_EQ(res.qualified_name, "proj.api.client.patch");
    ASSERT_STR_EQ(res.strategy, "suffix_match");
    res = xl_resolve(r, CBM_LANG_TYPESCRIPT, "patch", "proj.api.x");
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    res = xl_resolve(r, CBM_LANG_TYPESCRIPT, "patch", "proj.web.ui");
    ASSERT_STR_EQ(res.qualified_name, "proj.web.Panel.patch");
    /* Unknown-language entries and an unknown caller are never vetoed. */
    res = xl_resolve(r, CBM_LANG_GO, "legacy", "proj.go");
    ASSERT_STR_EQ(res.qualified_name, "proj.x.legacy");
    res = xl_resolve(r, CBM_LANG_COUNT, "app.get", "proj.app");
    ASSERT_STR_EQ(res.qualified_name, "builtins.dict.get");

    /* Evidence-backed strategies are never vetoed, whatever the language. */
    cbm_resolution_t imp = {.qualified_name = "builtins.dict.get",
                            .strategy = "import_map",
                            .confidence = 0.95,
                            .candidate_count = 1};
    ASSERT_FALSE(cbm_registry_name_guess_vetoed(r, CBM_LANG_JAVASCRIPT, &imp));
    imp.strategy = "lsp_generic_method";
    ASSERT_FALSE(cbm_registry_name_guess_vetoed(r, CBM_LANG_JAVASCRIPT, &imp));
    /* The pick by the receiver's name is a guess by name: vetoed too. */
    imp.strategy = "field_type_hint";
    ASSERT_TRUE(cbm_registry_name_guess_vetoed(r, CBM_LANG_JAVASCRIPT, &imp));
    ASSERT_FALSE(cbm_registry_name_guess_vetoed(r, CBM_LANG_PYTHON, &imp));
    cbm_registry_free(r);
    PASS();
}

/* tests/cov.c and tests/cov.py share the module QN proj.tests.cov (module QNs
 * drop the extension): a same_module answer across languages is that
 * collision, not evidence. Within the caller's language it stands. */
TEST(same_module_vetoed_across_languages) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "reducer_worker", "proj.tests.cov.reducer_worker", "Function",
                          CBM_LANG_PYTHON, false);
    cbm_registry_add_lang(r, "reducer_worker", "proj.other.reducer_worker", "Function",
                          CBM_LANG_PYTHON, false);
    cbm_registry_add_lang(r, "stat_child", "proj.tests.cov.stat_child", "Function", CBM_LANG_C,
                          false);

    cbm_resolution_t res =
        cbm_registry_resolve(r, "reducer_worker", "proj.tests.cov", NULL, NULL, 0);
    ASSERT_STR_EQ(res.strategy, "same_module");
    ASSERT_TRUE(cbm_registry_name_guess_vetoed(r, CBM_LANG_C, &res));
    ASSERT_FALSE(cbm_registry_name_guess_vetoed(r, CBM_LANG_PYTHON, &res));

    res = cbm_registry_resolve(r, "stat_child", "proj.tests.cov", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.tests.cov.stat_child");
    ASSERT_FALSE(cbm_registry_name_guess_vetoed(r, CBM_LANG_C, &res));
    cbm_registry_free(r);
    PASS();
}

TEST(cross_language_suffix_match_drops_py_vs_js) {
    /* #725: two same-named symbols in different languages. suffix_match is the
     * strategy that collapses them; unique_name is #1572 and must stay. */
    ASSERT_TRUE(cbm_suppress_cross_language_suffix_match(CBM_LANG_PYTHON, "web/src/pages/Editor.js",
                                                         "suffix_match"));
    ASSERT_TRUE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_JAVASCRIPT, "store.py", "suffix_match"));
    ASSERT_TRUE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_BASH, "cli/main.py", "suffix_match"));
    ASSERT_FALSE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_PYTHON, "store.py", "suffix_match"));
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(
        CBM_LANG_PYTHON, "web/src/pages/Editor.js", "unique_name"));
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(
        CBM_LANG_PYTHON, "web/src/pages/Editor.js", "same_module"));
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(CBM_LANG_PYTHON,
                                                          "web/src/pages/Editor.js", "import_map"));
    /* JS/TS/TSX are one family. */
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(CBM_LANG_JAVASCRIPT, "lib/util.ts",
                                                          "suffix_match"));
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(CBM_LANG_TYPESCRIPT, "ui/Panel.tsx",
                                                          "suffix_match"));
    ASSERT_FALSE(cbm_suppress_cross_language_suffix_match(CBM_LANG_PYTHON, NULL, "suffix_match"));
    ASSERT_FALSE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_COUNT, "store.py", "suffix_match"));
    PASS();
}

TEST(cross_language_ref_drops_go_vs_c) {
    /* #1928: the USAGE/WRITES/READS analog of #725. Reference edges carry no
     * import-closure evidence, so EVERY registry strategy is a bare-name
     * guess and no strategy-level carve-out applies — the predicate takes no
     * strategy at all. */
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "bpf/probe.c"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "driver/mock.hpp"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_C, "pkg/events/event.go"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_PYTHON, "web/src/pages/Editor.js"));
    /* Same language → keep. */
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "pkg/state/state.go"));
    /* C and C++ are one family: .h maps to CBM_LANG_CPP, and a .c file
     * referencing its own header's declarations is not a boundary. */
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_C, "bpf/probe.h"));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_CPP, "driver/compat.c"));
    /* …but Go into a header is still a boundary. */
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "bpf/probe.h"));
    /* JS/TS/TSX/ArkTS are one family. */
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_JAVASCRIPT, "lib/util.ts"));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_TYPESCRIPT, "ui/Panel.tsx"));
    /* Unknown caller/target language or no path → nothing to judge → keep. */
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_COUNT, "store.py"));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_GO, NULL));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_GO, ""));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "Makefile.inc.unknownext"));
    PASS();
}

/* #721: a .bas/.ctl/.dsr/.pag names no language by itself, yet discovery
 * indexes one only as VB6. So another language's reference or suffix_match
 * call stays out of it, while VB6's own stays in; a Dockerfile.ctl keeps the
 * language its name gives. Nothing else changes: the check only blocks. */
TEST(cross_language_ref_keeps_other_languages_out_of_vb6_files) {
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_PYTHON, "src/Module1.bas"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_CSHARP, "ui/Gauge.ctl"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_GO, "ui/Designer.dsr"));
    ASSERT_TRUE(cbm_suppress_cross_language_ref(CBM_LANG_JAVASCRIPT, "ui/Page.pag"));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_VB6, "src/Module1.bas"));
    ASSERT_FALSE(cbm_suppress_cross_language_ref(CBM_LANG_VB6, "ui/Gauge.ctl"));
    ASSERT_TRUE(cbm_suppress_cross_language_suffix_match(CBM_LANG_PYTHON, "src/Module1.bas",
                                                         "suffix_match"));
    ASSERT_FALSE(
        cbm_suppress_cross_language_suffix_match(CBM_LANG_VB6, "src/Module1.bas", "suffix_match"));
    ASSERT_EQ(cbm_language_for_indexed_filename("Module1.bas"), CBM_LANG_VB6);
    ASSERT_EQ(cbm_language_for_indexed_filename("Dockerfile.ctl"),
              cbm_language_for_filename("Dockerfile.ctl"));
    ASSERT_EQ(cbm_language_for_indexed_filename("notes.txt"),
              cbm_language_for_filename("notes.txt"));
    ASSERT_EQ(cbm_language_for_indexed_filename("tool.py"), CBM_LANG_PYTHON);
    PASS();
}

/* VB6: a bare name in a class module is the module's own member first, and
 * `Me.name` is: Foo's Init binds Foo's LoadCommon, never Bar's (both are
 * Methods under <module>.<Class>, which the same-module step misses). A name
 * with another receiver, a standard module's caller (no class in its QN) and a
 * class without that member go on as before. A reference into the caller's
 * own file stands although a .cls reads as Apex by its name. */
TEST(resolve_vb6_own_class_first) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "Foo", "proj.lib.Foo.Foo", "Class", false);
    cbm_registry_add(r, "Bar", "proj.lib.Bar.Bar", "Class", false);
    cbm_registry_add(r, "LoadCommon", "proj.lib.Foo.Foo.LoadCommon", "Method", false);
    cbm_registry_add(r, "LoadCommon", "proj.lib.Bar.Bar.LoadCommon", "Method", false);
    cbm_registry_add(r, "Other", "proj.lib.Bar.Bar.Other", "Method", false);
    static const char *const own[] = {"LoadCommon", "Me.LoadCommon", "me.LoadCommon"};
    for (size_t i = 0; i < sizeof(own) / sizeof(own[0]); i++) {
        cbm_resolution_t res = cbm_registry_resolve_call_scoped(
            r, own[i], "proj.lib.Foo", NULL, NULL, 0, CBM_LANG_VB6, "proj.lib.Foo.Foo.Init", false);
        ASSERT_STR_EQ(res.qualified_name, "proj.lib.Foo.Foo.LoadCommon");
        ASSERT_STR_EQ(res.strategy, "same_module");
    }
    cbm_resolution_t res =
        cbm_registry_resolve_call_scoped(r, "x.LoadCommon", "proj.lib.Foo", NULL, NULL, 0,
                                         CBM_LANG_VB6, "proj.lib.Foo.Foo.Init", false);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    res = cbm_registry_resolve_call_scoped(r, "LoadCommon", "proj.lib.Main", NULL, NULL, 0,
                                           CBM_LANG_VB6, "proj.lib.Main.Go", false);
    ASSERT_TRUE(!res.strategy || strcmp(res.strategy, "same_module") != 0);
    res = cbm_registry_resolve_call_scoped(r, "Other", "proj.lib.Foo", NULL, NULL, 0, CBM_LANG_VB6,
                                           "proj.lib.Foo.Foo.Init", false);
    ASSERT_TRUE(!res.qualified_name || strcmp(res.qualified_name, "proj.lib.Foo.Foo.Other") != 0);
    cbm_registry_free(r);

    ASSERT_TRUE(cbm_vb6_same_file_ref(CBM_LANG_VB6, "lib/Foo.cls", "lib/Foo.cls"));
    ASSERT_FALSE(cbm_vb6_same_file_ref(CBM_LANG_VB6, "lib/Foo.cls", "lib/Bar.cls"));
    ASSERT_FALSE(cbm_vb6_same_file_ref(CBM_LANG_CSHARP, "lib/Foo.cls", "lib/Foo.cls"));
    ASSERT_EQ(cbm_call_onto_field_policy_from(CBM_LANG_VB6, "lib/Foo.cls", "mItems", "Variable",
                                              "lib/Foo.cls", "proj.lib.Foo.Foo.Init",
                                              "proj.lib.Foo.Foo.mItems", NULL),
              CBM_FIELD_CALL_AS_USAGE);
    ASSERT_EQ(cbm_call_onto_field_policy_from(CBM_LANG_VB6, "lib/Foo.cls", "mItems", "Variable",
                                              "lib/Bar.cls", "proj.lib.Foo.Foo.Init",
                                              "proj.lib.Bar.Bar.mItems", NULL),
              CBM_FIELD_CALL_DROP);
    PASS();
}

TEST(go_bare_ref_never_binds_field) {
    /* #1942/#1962: a bare Go identifier can never denote a struct field —
     * field access is always a selector expression. The extractor strips the
     * receiver before the resolver runs (resolve_lhs_write_name writes the
     * trailing name; is_reference_node records the inner field_identifier),
     * so the selector-vs-bare distinction arrives as the recorded
     * is_member_access signal, never as a dot in the reference text. */
    ASSERT_TRUE(cbm_suppress_bare_field_ref(CBM_LANG_GO, false, "Field"));
    /* The member half of a selector may bind a field. */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_GO, true, "Field"));
    /* Bare references to non-fields are untouched. */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_GO, false, "Variable"));
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_GO, false, "Function"));
    /* Other languages reference their own members bare inside methods —
     * never suppressed (cp_reads_writes_cs_static_field pins the C# shape). */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_CSHARP, false, "Field"));
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_JAVA, false, "Field"));
    /* Degenerate input → nothing to judge. */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_GO, false, NULL));
    PASS();
}

TEST(go_bare_init_never_binds_init_namesake) {
    /* Go cannot refer to a package init function, and a method or field
     * named init needs a selector, so a bare `init` (a closure, a parameter,
     * a `package init` clause) is always a local name. */
    /* Every Go Function named init is a package init: refused for every
     * registry strategy, same_module included (the pre-#1915 binding). */
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "same_module", "Function"));
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", "Function"));
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "import_map", "Function"));
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", NULL, "Function"));
    /* A Method or Field namesake found by the name alone is refused. */
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", "Method"));
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "unique_name", "Method"));
    ASSERT_TRUE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", "Field"));
    /* ... but not one that an import- or module-aware strategy produced. */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "same_module", "Method"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "import_map", "Method"));
    /* lsp_* answers are kept: the sequential resolver emits them before its
     * registry guards run, so refusing one here would split the resolvers. */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "lsp_direct", "Function"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "lsp_direct", "Method"));
    /* The member half of a selector (`w.init()`, `e.init`) is not bare. */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, true, "init", "suffix_match", "Method"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, true, "init", "suffix_match", "Field"));
    /* Other names and other target kinds are untouched. */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "initAll", "suffix_match", "Method"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "Init", "suffix_match", "Function"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", "Variable"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", "Module"));
    /* Go only: elsewhere a bare `init()` is an ordinary call (a Java or C++
     * method body calls its own init, a C or Python init is a function). */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(false, false, "init", "suffix_match", "Method"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(false, false, "init", "same_module", "Function"));
    /* Degenerate input → nothing to judge. */
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, NULL, "suffix_match", "Function"));
    ASSERT_FALSE(cbm_go_suppress_bare_init_bind(true, false, "init", "suffix_match", NULL));
    PASS();
}

TEST(python_guess_into_tests_is_production_code_and_name_only) {
    ASSERT_TRUE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "tests/test_db.py",
                                                     "unique_name"));
    ASSERT_TRUE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "shop/test_db.py",
                                                     "suffix_match"));
    /* A test may use test code; an import or a type is no guess. */
    ASSERT_FALSE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, true, "tests/test_db.py",
                                                      "unique_name"));
    ASSERT_FALSE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "tests/test_db.py",
                                                      "import_map"));
    ASSERT_FALSE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "tests/test_db.py",
                                                      "lsp_method"));
    ASSERT_FALSE(
        cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "shop/db.py", "unique_name"));
    ASSERT_FALSE(
        cbm_python_suppress_guess_into_tests(CBM_LANG_RUBY, false, "test/db.rb", "unique_name"));
    ASSERT_FALSE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, NULL, "unique_name"));
    ASSERT_FALSE(cbm_python_suppress_guess_into_tests(CBM_LANG_PYTHON, false, "tests/a.py", NULL));
    PASS();
}

TEST(go_non_test_never_binds_test_file) {
    /* #2037: non-_test.go files cannot reference symbols in _test.go files. */
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go",
                                                 "same_module"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go",
                                                 "unique_name"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "other/x_test.go",
                                                 "import_map"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "other/x_test.go",
                                                 "import_map_suffix"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "other/x_test.go",
                                                 "suffix_match"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "other/x_test.go",
                                                 "qualified_suffix"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go",
                                                 "include_scope"));
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "other/x_test.go",
                                                 "import_scope"));
    ASSERT_TRUE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go", NULL));
    /* Non-_test.go files inside a test/ directory are still non-test in Go. */
    ASSERT_TRUE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "test/e2e/helper.go",
                                                 "test/e2e/suite_test.go", "same_module"));
    /* Exact 8-byte "_test.go" target boundary. */
    ASSERT_TRUE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "_test.go", "same_module"));

    /* _test.go -> _test.go and _test.go -> non-_test.go are allowed. */
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod_test.go",
                                                  "pkg/other_test.go", "same_module"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod_test.go",
                                                  "pkg/other_test.go", "unique_name"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod_test.go", "pkg/prod.go",
                                                  "same_module"));
    /* non-_test.go -> non-_test.go (including test.go without underscore) allowed. */
    ASSERT_FALSE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/real.go", "same_module"));
    ASSERT_FALSE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/test.go", "same_module"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go",
                                                  "pkg/prod_test.go.bak", "same_module"));
    /* Non-Go languages are untouched. */
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_PYTHON, "pkg/prod.go",
                                                  "pkg/prod_test.go", "same_module"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_RUST, "pkg/prod.go", "pkg/prod_test.go",
                                                  "unique_name"));
    /* lsp_* strategies are untouched for seq/parallel parity and sole-mock dispatch. */
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go",
                                                  "lsp_interface_resolve"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "pkg/prod_test.go",
                                                  "lsp_direct"));
    /* Degenerate inputs. */
    ASSERT_FALSE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, NULL, "pkg/prod_test.go", "same_module"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", NULL, "same_module"));
    ASSERT_FALSE(
        cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "", "pkg/prod_test.go", "same_module"));
    ASSERT_FALSE(cbm_go_suppress_non_test_to_test(CBM_LANG_GO, "pkg/prod.go", "", "same_module"));
    PASS();
}

TEST(c_bare_ref_never_binds_field) {
    /* #2666: a C struct member is named only as the member half of `a.b`,
     * `a->b` or a designator `.b` (field_identifier → is_member_access). A
     * bare C identifier — a macro argument like RUN_SELECTED_SUITE(mcp) — is
     * never one, so it must not bind a same-named Field. */
    ASSERT_TRUE(cbm_suppress_bare_field_ref(CBM_LANG_C, false, "Field"));
    /* The member half still binds (through the C owner rows upstream). */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_C, true, "Field"));
    /* A bare C name keeps binding globals, functions and types. */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_C, false, "Variable"));
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_C, false, "Function"));
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_C, false, "Type"));
    /* C++ (and every `.h`, parsed as C++): a method body names its own
     * members bare, so the bind is kept. */
    ASSERT_FALSE(cbm_suppress_bare_field_ref(CBM_LANG_CPP, false, "Field"));
    PASS();
}

TEST(c_bare_call_does_not_weigh_field_namesakes) {
    /* 2026-10-13 kernel audit: a struct member named like a header function
     * made the bare name two candidates, the answer a suffix_match, and the
     * #725 guard (.h is C++) refused it -- `put_page(page)` 345 -> 9 callers.
     * A bare C call never names a member, so its Field namesakes do not
     * compete: the function is the unique name it was in v0.11.0. */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "put_page", "proj.include.linux.mm.put_page", "Function", CBM_LANG_CPP,
                          false);
    cbm_registry_add_lang(r, "put_page",
                          "proj.arch.arm64.include.asm.kvm_pgtable.kvm_pgtable_mm_ops.put_page",
                          "Field", CBM_LANG_CPP, false);
    const char *mod = "proj.arch.arm64.kernel.elfcore";
    cbm_resolution_t res =
        cbm_registry_resolve_call_lang(r, "put_page", mod, NULL, NULL, 0, CBM_LANG_C);
    ASSERT_STR_EQ(res.qualified_name, "proj.include.linux.mm.put_page");
    ASSERT_STR_EQ(res.strategy, "unique_name");
    /* The reference resolver and C++ (which reaches its own members bare) still
     * weigh the member: two candidates. */
    res = cbm_registry_resolve_lang(r, "put_page", mod, NULL, NULL, 0, CBM_LANG_C);
    ASSERT_STR_EQ(res.strategy, "suffix_match");
    res = cbm_registry_resolve_call_lang(r, "put_page", mod, NULL, NULL, 0, CBM_LANG_CPP);
    ASSERT_STR_EQ(res.strategy, "suffix_match");
    /* A name only members carry is no bare C call target at all -- neither a
     * struct member nor a C++ method: redis's libc `read()` became the unique
     * name of a Qt adapter's `read` Method once only Fields were set aside. */
    cbm_registry_add_lang(r, "on_close", "proj.net.sock.sock_ops.on_close", "Field", CBM_LANG_C,
                          false);
    res = cbm_registry_resolve_call_lang(r, "on_close", mod, NULL, NULL, 0, CBM_LANG_C);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    cbm_registry_add_lang(r, "read", "proj.deps.hiredis.adapters.qt.RedisQtAdapter.read", "Method",
                          CBM_LANG_CPP, false);
    cbm_registry_add_lang(r, "read", "proj.src.connection.ConnectionType.read", "Field", CBM_LANG_C,
                          false);
    res = cbm_registry_resolve_call_lang(r, "read", mod, NULL, NULL, 0, CBM_LANG_C);
    ASSERT_TRUE(res.qualified_name == NULL || res.qualified_name[0] == '\0');
    /* C++ still reaches the method by name. */
    res = cbm_registry_resolve_call_lang(r, "read", mod, NULL, NULL, 0, CBM_LANG_CPP);
    ASSERT_TRUE(res.qualified_name && res.qualified_name[0] != '\0');
    cbm_registry_free(r);
    PASS();
}

static bool gate_bound(const cbm_resolution_t *res, const char *qn) {
    return res->qualified_name && strcmp(res->qualified_name, qn) == 0;
}

static bool gate_empty(const cbm_resolution_t *res) {
    return !res->qualified_name || res->qualified_name[0] == '\0';
}

/* The receiver gate at the name-only CALLS exits judges a member call whose
 * receiver is a value (`tp.topic`): it binds only on evidence that the call
 * means the candidate, and is refused otherwise -- a veto, never a re-pick.
 * The evidence rules are shown on C#, where unique_name binds are judged too. */
TEST(registry_receiver_gate_judges_value_receivers) {
    cbm_registry_t *r = cbm_registry_new();
    const char *mod = "proj.streams.src.main.java.org.acme.streams";
    const char *topic = "proj.clients.src.main.java.org.acme.clients.consumer.ConsumerRecord.topic";
    const char *clean = "proj.core.src.main.java.org.acme.log.LogCleanerManager.cleaningState";
    const char *with = "proj.clients.src.main.java.org.acme.clients.RaftContext.Builder.withVoters";
    const char *set_name = "proj.core.src.main.java.org.acme.log.Logger.setName";
    const char *parts = "proj.streams.src.main.java.org.acme.streams.TopicInfo.numPartitions";
    const char *guard = "proj.src.shipping.src.telemetry_conf.OtelGuard.shutdown";
    cbm_registry_add_lang(r, "topic", topic, "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "cleaningState", clean, "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "withVoters", with, "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "setName", set_name, "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "numPartitions", parts, "Method", CBM_LANG_CSHARP, false);
    cbm_registry_add_lang(r, "shutdown", guard, "Method", CBM_LANG_CPP, false);
    const CBMLanguage cs = CBM_LANG_CSHARP;

    /* Nothing ties `tp` to ConsumerRecord: refused on the CALLS path, while
     * every other resolve keeps its answer. */
    cbm_resolution_t res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_empty(&res));
    res = cbm_registry_resolve_lang(r, "tp.topic", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, topic));
    /* The file imports the candidate's class: bound. */
    const char *vals[] = {"proj.clients.src.main.java.org.acme.clients.consumer.ConsumerRecord"};
    const char *keys[] = {"ConsumerRecord"};
    res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, keys, vals, 1, cs);
    ASSERT_TRUE(gate_bound(&res, topic));
    /* Self receivers are not unknown, protobuf's `this_` included. */
    res = cbm_registry_resolve_call_lang(r, "this.topic", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, topic));
    res = cbm_registry_resolve_call_lang(r, "this_.topic", mod, NULL, NULL, 0, CBM_LANG_CPP);
    ASSERT_TRUE(gate_bound(&res, topic));
    res =
        cbm_registry_resolve_call_lang(r, "self.items.topic", mod, NULL, NULL, 0, CBM_LANG_PYTHON);
    ASSERT_TRUE(gate_bound(&res, topic));

    /* A receiver named after the owner type, compared word by word: one name's
     * words ending the other's, snake_case and a PHP sigil included. */
    res = cbm_registry_resolve_call_lang(r, "cleanerManager.cleaningState", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, clean));
    res = cbm_registry_resolve_call_lang(r, "spyLogCleanerManager2.cleaningState", mod, NULL, NULL,
                                         0, cs);
    ASSERT_TRUE(gate_bound(&res, clean));
    res =
        cbm_registry_resolve_call_lang(r, "anotherManagerX.cleaningState", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_empty(&res));
    res = cbm_registry_resolve_call_lang(r, "verify(cleanerManager).cleaningState", mod, NULL, NULL,
                                         0, cs);
    ASSERT_TRUE(gate_bound(&res, clean));
    res = cbm_registry_resolve_call_lang(r, "otel_guard.shutdown", "proj.src.shipping.src.main",
                                         NULL, NULL, 0, CBM_LANG_CPP);
    ASSERT_TRUE(gate_bound(&res, guard));
    res = cbm_registry_resolve_call_lang(r, "$logger.setName", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, set_name));
    /* Languages with their own member-call guard after resolution are left
     * to it. */
    res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, CBM_LANG_TYPESCRIPT);
    ASSERT_TRUE(gate_bound(&res, topic));
    /* A constructor root names its type. */
    res = cbm_registry_resolve_call_lang(r, "new RaftContext.Builder(voters, 1).withVoters", mod,
                                         NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, with));
    res = cbm_registry_resolve_call_lang(r, "new External().setName", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_empty(&res));
    /* A candidate in the caller's own module. */
    res = cbm_registry_resolve_call_lang(r, "topic.numPartitions", mod, NULL, NULL, 0, cs);
    ASSERT_TRUE(gate_bound(&res, parts));

    /* C++ (and C): a member call landing on a struct member is decided by the C
     * member resolver from the object's type. */
    const char *c_mod = "proj.src.redis";
    cbm_registry_add_lang(r, "mallocFn", "proj.deps.hiredis.alloc.hiredisAllocFuncs.mallocFn",
                          "Field", CBM_LANG_CPP, false);
    res = cbm_registry_resolve_call_lang(r, "hiredisAllocFns.mallocFn", c_mod, NULL, NULL, 0,
                                         CBM_LANG_CPP);
    ASSERT_TRUE(gate_bound(&res, "proj.deps.hiredis.alloc.hiredisAllocFuncs.mallocFn"));
    /* C++: a candidate whose owner type the caller's own file declares (a class
     * re-declared above `Widget w(n); w.get_id()`); refused from a file that
     * declares no Widget. */
    const char *get_id = "proj.src.widget.Widget.get_id";
    cbm_registry_add_lang(r, "get_id", get_id, "Method", CBM_LANG_CPP, false);
    cbm_registry_add_lang(r, "Widget", "proj.src.main.Widget", "Class", CBM_LANG_CPP, false);
    res =
        cbm_registry_resolve_call_lang(r, "w.get_id", "proj.src.main", NULL, NULL, 0, CBM_LANG_CPP);
    ASSERT_TRUE(gate_bound(&res, get_id));
    res = cbm_registry_resolve_call_lang(r, "w.get_id", "proj.src.other", NULL, NULL, 0,
                                         CBM_LANG_CPP);
    ASSERT_TRUE(gate_empty(&res));
    cbm_registry_free(r);
    PASS();
}

/* The gate runs by measured language (an allowlist). Whole for Go and Elixir:
 * a unique_name bind is judged too. Suffix-only for Scala, Rust and PHP: they
 * keep their unique_name binds and only a suffix_match pick is judged. Off
 * for every other language -- measured below the bar (Java, Kotlin, Swift,
 * Ruby, Objective-C), refusing nothing (C, Dart), or not measured (Zig). */
TEST(registry_receiver_gate_runs_by_measured_language) {
    cbm_registry_t *r = cbm_registry_new();
    const char *mod = "proj.streams.src.main.scala.org.acme.streams";
    const char *consumer =
        "proj.clients.src.main.java.org.acme.clients.consumer.ConsumerRecord.topic";
    const char *producer =
        "proj.clients.src.main.java.org.acme.clients.producer.ProducerRecord.topic";
    static const CBMLanguage full[] = {CBM_LANG_GO, CBM_LANG_ELIXIR};
    static const CBMLanguage suffix_only[] = {CBM_LANG_SCALA, CBM_LANG_RUST, CBM_LANG_PHP};
    static const CBMLanguage off[] = {CBM_LANG_JAVA, CBM_LANG_KOTLIN, CBM_LANG_SWIFT, CBM_LANG_RUBY,
                                      CBM_LANG_OBJC, CBM_LANG_C,      CBM_LANG_DART,  CBM_LANG_ZIG};
    cbm_registry_add_lang(r, "topic", consumer, "Method", CBM_LANG_JAVA, false);
    /* One definition of the name: refused only where the gate is whole. */
    cbm_resolution_t res;
    for (size_t i = 0; i < sizeof(full) / sizeof(full[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, full[i]);
        ASSERT_TRUE(gate_empty(&res));
    }
    for (size_t i = 0; i < sizeof(suffix_only) / sizeof(suffix_only[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, suffix_only[i]);
        ASSERT_TRUE(gate_bound(&res, consumer));
    }
    for (size_t i = 0; i < sizeof(off) / sizeof(off[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, off[i]);
        ASSERT_TRUE(gate_bound(&res, consumer));
    }
    /* Two: the proximity pick between them is refused where the gate runs,
     * unless the receiver names its owner; the other languages keep theirs. */
    cbm_registry_add_lang(r, "topic", producer, "Method", CBM_LANG_JAVA, false);
    for (size_t i = 0; i < sizeof(suffix_only) / sizeof(suffix_only[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, suffix_only[i]);
        ASSERT_TRUE(gate_empty(&res));
        res = cbm_registry_resolve_call_lang(r, "consumerRecord.topic", mod, NULL, NULL, 0,
                                             suffix_only[i]);
        ASSERT_TRUE(gate_bound(&res, consumer));
    }
    for (size_t i = 0; i < sizeof(off) / sizeof(off[0]); i++) {
        res = cbm_registry_resolve_call_lang(r, "tp.topic", mod, NULL, NULL, 0, off[i]);
        ASSERT_TRUE(gate_bound(&res, consumer));
    }
    cbm_registry_free(r);
    PASS();
}

/* A chain rooted in a TYPE (`Future.exception`) in a file with imports: no
 * candidate is import-reachable, so the fallback ranks every candidate -- a
 * name-only guess that now passes the same type check as the other exits.
 * When some candidate's owner IS named, the answer is left alone for the
 * pick by the receiver's name. */
TEST(registry_receiver_gate_judges_type_roots_at_import_fallback) {
    cbm_registry_t *r = cbm_registry_new();
    const char *mod = "proj.finagle-core.src.main.scala.com.twitter.finagle.service";
    cbm_registry_add_lang(r, "exception",
                          "proj.finagle-thrift.src.main.scala.com.twitter.finagle.thrift."
                          "MultiplexedService.MultiplexedFinagleService.exception",
                          "Method", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(
        r, "exception", "proj.finagle-mux.src.main.scala.com.twitter.finagle.mux.Message.exception",
        "Method", CBM_LANG_SCALA, false);
    const char *vals[] = {"proj.finagle-core.src.main.scala.com.twitter.finagle.Stack"};
    const char *keys[] = {"Stack"};
    cbm_resolution_t res =
        cbm_registry_resolve_call_lang(r, "Future.exception", mod, keys, vals, 1, CBM_LANG_SCALA);
    ASSERT_TRUE(gate_empty(&res));
    /* The reference resolver keeps its answer. */
    res = cbm_registry_resolve_lang(r, "Future.exception", mod, keys, vals, 1, CBM_LANG_SCALA);
    ASSERT_FALSE(gate_empty(&res));
    cbm_registry_free(r);
    PASS();
}

/* Python: the same exit in a file with imports. The receiver names a class, so
 * a method of another class that only shares the name is no answer. Whatever
 * the imports reach, a value as the receiver, a class that is the method's
 * own, and every other language without a gate keep their pick. */
TEST(registry_python_type_root_judged_at_import_fallback) {
    const char *mod = "proj.shop.views";
    const char *order = "proj.shop.models.Order.create";
    const char *keys[] = {"Form"};
    const char *elsewhere[] = {"proj.forms.Form"};
    const char *models[] = {"proj.shop.models.Order"};
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "create", order, "Method", CBM_LANG_PYTHON, false);
    cbm_registry_add_lang(r, "create", "proj.jobs.queue.Queue.create", "Method", CBM_LANG_PYTHON,
                          false);
    static const struct {
        const char *callee;
        bool reaches; /* the file imports what the pick belongs to */
        CBMLanguage lang;
        bool bound;
    } cases[] = {
        {"Author.objects.create", false, CBM_LANG_PYTHON, false},
        {"Author.create", false, CBM_LANG_PYTHON, false},
        {"Order.objects.create", false, CBM_LANG_PYTHON, true},
        {"Author.objects.create", true, CBM_LANG_PYTHON, true},
        {"author.create", false, CBM_LANG_PYTHON, true},
        {"AUTHOR_SET.create", false, CBM_LANG_PYTHON, true},
        {"Author.objects.create", false, CBM_LANG_KOTLIN, true},
    };
    int wrong = 0;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_resolution_t res = cbm_registry_resolve_call_lang(
            r, cases[i].callee, mod, keys, cases[i].reaches ? models : elsewhere, 1, cases[i].lang);
        if (cases[i].bound ? !gate_bound(&res, order) : !gate_empty(&res)) {
            printf("  case %d: %s\n", (int)i, res.qualified_name ? res.qualified_name : "(none)");
            wrong++;
        }
    }
    /* The reference resolver keeps its answer. */
    cbm_resolution_t ref = cbm_registry_resolve_lang(r, "Author.objects.create", mod, keys,
                                                     elsewhere, 1, CBM_LANG_PYTHON);
    bool kept = gate_bound(&ref, order);
    cbm_registry_free(r);
    ASSERT_EQ(wrong, 0);
    ASSERT_TRUE(kept);
    PASS();
}

/* Scala: a method declared in the calling file outranks an imported namesake.
 * Since Scala imports resolve (#2360), Strategy 4 keeps only the
 * import-reachable candidates, and a method of the calling file itself is
 * never import-reachable: in typelevel/cats a bare `bimap` in EitherT.scala
 * bound Bifunctor's syntax class instead of EitherT's own bimap. */
TEST(registry_scala_same_file_candidate_outranks_imported_namesake) {
    const char *mod = "proj.core.src.main.scala.data.Pair";
    const char *own = "proj.core.src.main.scala.data.Pair.Pair.bimap";
    const char *imported = "proj.core.src.main.scala.other.Bi.Bi.bimap";
    const char *keys[] = {"Bi"};
    const char *vals[] = {"proj.core.src.main.scala.other.Bi.Bi"};

    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "bimap", own, "Method", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "bimap", imported, "Method", CBM_LANG_SCALA, false);
    cbm_resolution_t res =
        cbm_registry_resolve_call_lang(r, "bimap", mod, keys, vals, 1, CBM_LANG_SCALA);
    ASSERT_TRUE(gate_bound(&res, own));
    res = cbm_registry_resolve_call_lang(r, "fab.bimap", mod, keys, vals, 1, CBM_LANG_SCALA);
    ASSERT_TRUE(gate_bound(&res, own));
    /* A caller with no namesake of its own still binds the imported one. */
    res = cbm_registry_resolve_call_lang(r, "bimap", "proj.core.src.main.scala.app.Use", keys, vals,
                                         1, CBM_LANG_SCALA);
    ASSERT_TRUE(gate_bound(&res, imported));
    cbm_registry_free(r);

    /* Scala only: the shared path still keeps the import-reachable pick. */
    r = cbm_registry_new();
    cbm_registry_add_lang(r, "bimap", own, "Method", CBM_LANG_KOTLIN, false);
    cbm_registry_add_lang(r, "bimap", imported, "Method", CBM_LANG_KOTLIN, false);
    res = cbm_registry_resolve_call_lang(r, "bimap", mod, keys, vals, 1, CBM_LANG_KOTLIN);
    ASSERT_TRUE(gate_bound(&res, imported));
    cbm_registry_free(r);
    PASS();
}

TEST(call_onto_field_follows_language_and_shape) {
    /* A call the registry resolved onto a Field node. */
    /* Another language: only the spelling connects them. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_BASH, "command", "Field", "src/probe.h", NULL,
                                         NULL, NULL),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_PYTHON, "sorted", "Field", "src/pool.c", NULL,
                                         NULL, NULL),
              CBM_FIELD_CALL_DROP);
    /* A bare C call is never a struct member. */
    ASSERT_EQ(
        cbm_call_onto_field_policy(CBM_LANG_C, "socket", "Field", "tests/t.c", NULL, NULL, NULL),
        CBM_FIELD_CALL_DROP);
    /* A C member call is decided by its object's type, in a .c or a .h. */
    ASSERT_EQ(
        cbm_call_onto_field_policy(CBM_LANG_C, "cb.close", "Field", "src/cb.h", NULL, NULL, NULL),
        CBM_FIELD_CALL_BY_OWNER);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "w->svc->app.cancel", "Field", "src/a.c", NULL,
                                         NULL, NULL),
              CBM_FIELD_CALL_BY_OWNER);
    /* C++ reaches its own members bare, so a bare call keeps its resolution;
     * a member call is typed like C's (`text.size()` is not some struct's
     * `size` member). */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "handler", "Field", "src/a.h",
                                         "p.src.a.Box.run", "p.src.a.Box.handler", NULL),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "handler", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.handler", NULL),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "Box::handler", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.handler", NULL),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "std::string", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Literal.string", NULL),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "text.size", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.size", NULL),
              CBM_FIELD_CALL_BY_OWNER);
    /* The same language as the Field keeps its resolution too. */
    ASSERT_EQ(
        cbm_call_onto_field_policy(CBM_LANG_GO, "s.fn", "Field", "pkg/s.go", NULL, NULL, NULL),
        CBM_FIELD_CALL_KEEP);
    /* VB.NET writes indexing like a call: `items(0)` on a Field references it
     * (a USAGE, as C#'s `items[0]`), it calls nothing. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "items", "Field", "src/Form1.vb",
                                         NULL, NULL, NULL),
              CBM_FIELD_CALL_AS_USAGE);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "Run", "Method", "src/Form1.vb",
                                         NULL, NULL, NULL),
              CBM_FIELD_CALL_KEEP);
    /* Not a Field target: not this rule's business. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_BASH, "main", "Function", "src/main.c", NULL,
                                         NULL, NULL),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "socket", NULL, "tests/t.c", NULL, NULL, NULL),
              CBM_FIELD_CALL_KEEP);
    PASS();
}

/* TZ member-access-resolution R1/R2/R4: a VB member-access call onto a Field
 * by a weak name-only pick is a phantom (`list.Add(x)` bound
 * CmHomeConstBase.ADD — 6,115 bogus USAGE edges); bare indexing and
 * receiver/module-aware binds keep their USAGE. */
TEST(cpp_field_type_says_whether_it_can_be_called) {
    ASSERT_FALSE(cbm_cpp_field_type_callable("Array1D<double>"));
    ASSERT_FALSE(cbm_cpp_field_type_callable("const Array2D<std::pair<int, int>> &"));
    ASSERT_FALSE(cbm_cpp_field_type_callable("std::vector<std::function<void()>>"));
    ASSERT_FALSE(cbm_cpp_field_type_callable("unsigned long"));
    ASSERT_FALSE(cbm_cpp_field_type_callable("mutable int"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("void (*)(int)"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("std::vector<int> (*)(int)"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("std::function<void(int)>"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("llvm::function_ref<bool(int)>"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("folly::Function<void()>"));
    /* A name behind the arguments is a plain name, and so is a text cut off. */
    ASSERT_TRUE(cbm_cpp_field_type_callable("Traits<int>::Callback"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("const Traits<std::pair<int, int>>::Callback &"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("Array1D<std::pair<int"));
    ASSERT_FALSE(cbm_cpp_field_type_callable("Array1D<std::pair<int, a::b>>"));
    /* A plain name may be a typedef of a function type. */
    ASSERT_TRUE(cbm_cpp_field_type_callable("close_cb"));
    ASSERT_TRUE(cbm_cpp_field_type_callable("interval_t"));
    ASSERT_TRUE(cbm_cpp_field_type_callable(""));
    ASSERT_TRUE(cbm_cpp_field_type_callable(NULL));
    PASS();
}

TEST(visual_basic_member_call_onto_field_drops_weak_name_picks) {
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "list.Add", "Field", "src/a.vb",
                                         NULL, NULL, "suffix_match"),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "list.Add", "Field", "src/a.vb",
                                         NULL, NULL, "unique_name"),
              CBM_FIELD_CALL_DROP);
    /* Bare indexing `items(0)` — the shape the AS_USAGE rule exists for. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "items", "Field", "src/a.vb", NULL,
                                         NULL, "suffix_match"),
              CBM_FIELD_CALL_AS_USAGE);
    /* Receiver/module-aware binds keep the read: `Me.Cache(key)` resolved
     * same-module, or the declared-owner pick of the receiver type. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "Me.Cache", "Field", "src/a.vb",
                                         NULL, NULL, "same_module"),
              CBM_FIELD_CALL_AS_USAGE);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "Me.Cache", "Field", "src/a.vb",
                                         NULL, NULL, "vb_receiver_type"),
              CBM_FIELD_CALL_AS_USAGE);
    PASS();
}

/* R1 for references: the member half of a VB member-access never binds a
 * Field by a weak short-name pick unless its receiver names the owner. */
TEST(visual_basic_member_access_field_ref_suppression) {
    /* `list.Count` — receiver is a variable, names no owner: suppressed. */
    ASSERT_TRUE(cbm_vb_suppress_member_field_ref(true, "Field", "suffix_match", false));
    ASSERT_TRUE(cbm_vb_suppress_member_field_ref(true, "Variable", "unique_name", false));
    /* A qualified reference whose receiver names the owner survives. */
    ASSERT_FALSE(cbm_vb_suppress_member_field_ref(true, "Field", "suffix_match", true));
    /* Receiver/module-aware strategies are not weak picks. */
    ASSERT_FALSE(cbm_vb_suppress_member_field_ref(true, "Field", "same_module", false));
    /* Not a member access (bare `ADD` in an expression) or not data: kept. */
    ASSERT_FALSE(cbm_vb_suppress_member_field_ref(false, "Field", "suffix_match", false));
    ASSERT_FALSE(cbm_vb_suppress_member_field_ref(true, "Method", "suffix_match", false));
    PASS();
}

TEST(c_arrow_member_call_is_c_family_and_arrow_only) {
    /* The registry returns nothing for an arrow callee; these are the calls
     * the resolvers then hand to the object's type. */
    ASSERT_TRUE(cbm_c_arrow_member_call(CBM_LANG_C, "o->open"));
    ASSERT_TRUE(cbm_c_arrow_member_call(CBM_LANG_C, "d->ops->shut"));
    ASSERT_TRUE(cbm_c_arrow_member_call(CBM_LANG_CPP, "self->hook"));
    /* A dot call resolves through the registry and its Field policy. */
    ASSERT_FALSE(cbm_c_arrow_member_call(CBM_LANG_C, "cb.close"));
    ASSERT_FALSE(cbm_c_arrow_member_call(CBM_LANG_C, "socket"));
    ASSERT_FALSE(cbm_c_arrow_member_call(CBM_LANG_C, NULL));
    /* Perl and PHP spell method calls with an arrow too: not this rule. */
    ASSERT_FALSE(cbm_c_arrow_member_call(CBM_LANG_PERL, "$obj->method"));
    ASSERT_FALSE(cbm_c_arrow_member_call(CBM_LANG_PHP, "$this->save"));
    PASS();
}

TEST(unique_field_qn_needs_exactly_one_field_of_that_name) {
    /* What an untyped C member access may still bind: a name exactly one
     * Field carries. Two Fields would be a choice; a function or variable of
     * the same name is not a candidate for a member at all. */
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "only_here", "proj.a.Alpha.only_here", "Field", false);
    cbm_registry_add(r, "count", "proj.a.Alpha.count", "Field", false);
    cbm_registry_add(r, "count", "proj.b.Beta.count", "Field", false);
    cbm_registry_add(r, "close", "proj.cb.Callbacks.close", "Field", false);
    cbm_registry_add(r, "close", "proj.io.close", "Function", false);
    cbm_registry_add(r, "lonely_fn", "proj.io.lonely_fn", "Function", false);

    const char *only = cbm_registry_unique_field_qn(r, "only_here");
    ASSERT_NOT_NULL(only);
    ASSERT_STR_EQ(only, "proj.a.Alpha.only_here");
    /* Two fields share the name: no pick. */
    ASSERT_NULL(cbm_registry_unique_field_qn(r, "count"));
    /* One field and one function share the name: the function is not a
     * candidate for a member, so the field is still the only one. */
    const char *member = cbm_registry_unique_field_qn(r, "close");
    ASSERT_NOT_NULL(member);
    ASSERT_STR_EQ(member, "proj.cb.Callbacks.close");
    /* Unique, but not a field. */
    ASSERT_NULL(cbm_registry_unique_field_qn(r, "lonely_fn"));
    /* Unknown name and degenerate input. */
    ASSERT_NULL(cbm_registry_unique_field_qn(r, "absent"));
    ASSERT_NULL(cbm_registry_unique_field_qn(r, NULL));
    ASSERT_NULL(cbm_registry_unique_field_qn(NULL, "count"));
    cbm_registry_free(r);
    PASS();
}

TEST(c_member_access_binds_by_owner_only) {
    /* The member half of a C `a.b` / `a->b` means nothing without the type of
     * `a`: it binds through the C LSP's field-owner rows and never through a
     * bare-name lookup. The selector shape arrives as is_member_access. */
    ASSERT_TRUE(cbm_c_member_binds_by_owner(true, true));
    /* A bare C identifier keeps the ordinary resolution. */
    ASSERT_FALSE(cbm_c_member_binds_by_owner(true, false));
    /* Other languages keep theirs: a C++ or Objective-C method body reaches its
     * own members without a selector, and Go has its own rule above. */
    ASSERT_FALSE(cbm_c_member_binds_by_owner(false, true));
    ASSERT_FALSE(cbm_c_member_binds_by_owner(false, false));
    PASS();
}

TEST(c_member_rule_covers_c_files_and_every_dot_h) {
    ASSERT_TRUE(cbm_c_member_rule_file(CBM_LANG_C, "src/a.c"));
    ASSERT_TRUE(cbm_c_member_rule_file(CBM_LANG_C, NULL));
    /* A header is classified C++ whatever it holds; its inline functions
     * access members like the .c files that include it. */
    ASSERT_TRUE(cbm_c_member_rule_file(CBM_LANG_CPP, "include/linux/list.h"));
    /* Other C++ files keep their own resolution. */
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_CPP, "src/widget.cpp"));
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_CPP, "src/widget.hpp"));
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_CPP, "src/match.hh"));
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_CPP, ".h"));
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_CPP, NULL));
    /* No other language, whatever the file is called. */
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_OBJC, "ui/View.h"));
    ASSERT_FALSE(cbm_c_member_rule_file(CBM_LANG_GO, "pkg/a.go"));
    PASS();
}

TEST(java_call_never_binds_data_member) {
    /* A Java call expression never names data, so a CALLS bind that landed on
     * a Variable or a Field is a spelling collision. The shape that produces
     * it: a record's accessors are implicit, `p.x()` finds no declared `x()`,
     * and the short-name registry hands back the first `x` in the tree — an
     * unrelated class's private field. */
    ASSERT_TRUE(cbm_java_suppress_call_to_data_member(true, "Field"));
    ASSERT_TRUE(cbm_java_suppress_call_to_data_member(true, "Variable"));
    /* Everything callable is kept, including the constructor's Class target. */
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(true, "Method"));
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(true, "Function"));
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(true, "Class"));
    /* Other languages have callable data: a Kotlin property or a C function
     * pointer is a name that is not a method and is called all the same. */
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(false, "Field"));
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(false, "Variable"));
    /* Degenerate input → nothing to judge. */
    ASSERT_FALSE(cbm_java_suppress_call_to_data_member(true, NULL));
    PASS();
}

/* The language gate both call resolvers share: Java, and VB.NET (whose
 * Variables are enum members, never called). Languages with callable data
 * keep their binds. */
TEST(call_never_names_data_gate) {
    ASSERT_TRUE(cbm_call_never_names_data(CBM_LANG_JAVA));
    ASSERT_TRUE(cbm_call_never_names_data(CBM_LANG_VISUALBASIC));
    ASSERT_FALSE(cbm_call_never_names_data(CBM_LANG_KOTLIN));
    ASSERT_FALSE(cbm_call_never_names_data(CBM_LANG_C));
    ASSERT_FALSE(cbm_call_never_names_data(CBM_LANG_CSHARP));
    PASS();
}

TEST(generated_member_registers_by_qn_only) {
    /* A generated member (a Java record's implicit accessor) is found by its
     * qualified name, never by a short-name guess. The same member registered
     * the ordinary way is exactly what the guess binds. */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_qn_only(r, "proj.geo.Point.Point.y", "Method");
    ASSERT_TRUE(cbm_registry_exists(r, "proj.geo.Point.Point.y"));
    ASSERT_STR_EQ(cbm_registry_label_of(r, "proj.geo.Point.Point.y"), "Method");
    const char **qns = NULL;
    int n = -1;
    ASSERT_EQ(cbm_registry_find_by_name(r, "y", &qns, &n), 0);
    ASSERT_EQ(n, 0);
    cbm_resolution_t res = cbm_registry_resolve(r, "v.y", "proj.app.Caller", NULL, NULL, 0);
    ASSERT_NULL(res.qualified_name);
    cbm_registry_add(r, "x", "proj.geo.Point.Point.x", "Method", false);
    res = cbm_registry_resolve(r, "v.x", "proj.app.Caller", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.geo.Point.Point.x");
    /* Degenerate input registers nothing. */
    cbm_registry_add_qn_only(r, NULL, "Method");
    cbm_registry_add_qn_only(r, "proj.geo.Point.Point.z", NULL);
    cbm_registry_add_qn_only(NULL, "proj.geo.Point.Point.z", "Method");
    ASSERT_EQ(cbm_registry_size(r), 2);
    cbm_registry_free(r);
    PASS();
}

TEST(typed_only_definition_answers_no_name_strategy) {
    /* Name-strategy exclusion: a definition only typed rules reach is held for
     * exact lookups (a typed resolver's target) and is no answer of any name
     * strategy: not same module, not the import map, and no second candidate
     * that makes a unique name ambiguous. */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_typed_only(r, "proj.mod.helper", "Function", false);
    cbm_registry_add_typed_only(r, "proj.mod.Box.each", "Method", false);
    ASSERT_TRUE(cbm_registry_exists(r, "proj.mod.helper"));
    ASSERT_STR_EQ(cbm_registry_label_of(r, "proj.mod.helper"), "Function");
    cbm_resolution_t res = cbm_registry_resolve(r, "helper", "proj.mod", NULL, NULL, 0);
    ASSERT_NULL(res.qualified_name);
    const char *keys[] = {"m"};
    const char *vals[] = {"proj.mod"};
    res = cbm_registry_resolve(r, "m.helper", "proj.other", keys, vals, 1);
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve(r, "m.Box.each", "proj.other", keys, vals, 1);
    ASSERT_NULL(res.qualified_name);
    cbm_registry_add(r, "each", "proj.lib.List.each", "Method", false);
    res = cbm_registry_resolve(r, "xs.each", "proj.app", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.lib.List.each");
    ASSERT_STR_EQ(res.strategy, "unique_name");
    /* Degenerate input registers nothing. */
    cbm_registry_add_typed_only(r, NULL, "Method", false);
    cbm_registry_add_typed_only(r, "proj.mod.z", NULL, false);
    cbm_registry_add_typed_only(NULL, "proj.mod.z", "Method", false);
    ASSERT_EQ(cbm_registry_size(r), 3);
    cbm_registry_free(r);
    PASS();
}

/* A member signature's qualified name that another definition has too is found by
 * name, whichever of the two is registered first. */
TEST(typed_only_mark_yields_to_an_unmarked_definition) {
    for (int run = 0; run < 4; run++) {
        bool marked_first = run % 2;
        bool signature = run >= 2;
        cbm_registry_t *r = cbm_registry_new();
        ASSERT_NOT_NULL(r);
        if (marked_first) {
            cbm_registry_add_typed_only(r, "proj.Port.Port.stop", "Method", signature);
        }
        cbm_registry_add(r, "stop", "proj.Port.Port.stop", "Method", false);
        cbm_registry_add_typed_only(r, "proj.Port.Port.stop", "Method", signature);
        cbm_resolution_t res = cbm_registry_resolve(r, "p.stop", "proj.use", NULL, NULL, 0);
        /* Another definition only typed rules reach keeps its mark when it is first. */
        if (marked_first && !signature) {
            ASSERT_TRUE(!res.qualified_name || !res.qualified_name[0]);
        } else {
            ASSERT_STR_EQ(res.qualified_name, "proj.Port.Port.stop");
        }
        ASSERT_EQ(cbm_registry_size(r), 1);
        cbm_registry_free(r);
    }
    PASS();
}

TEST(typed_only_mark_on_defs_and_nodes) {
    static const char *const added[] = {"generated", "signature", "typed_only", "true", NULL};
    static const char *const record[] = {"generated", "record", NULL};
    static const char *const off[] = {"typed_only", "false", NULL};
    ASSERT_TRUE(cbm_def_props_typed_only(added));
    ASSERT_FALSE(cbm_def_props_typed_only(record)); /* a generated member alone is not typed-only */
    ASSERT_FALSE(cbm_def_props_typed_only(off));
    ASSERT_FALSE(cbm_def_props_typed_only(NULL));
    ASSERT_TRUE(cbm_node_props_typed_only("{\"generated\":\"local\",\"typed_only\":\"true\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only("{\"generated\":\"record\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only("{\"docstring\":\"typed_only true\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only(NULL));
    PASS();
}

/* The unmarked definitions of typed_only_definition_leaves_fallbacks; `extra`
 * adds three more: 0 none, 1 typed-only, 2 qn-only (generated members). */
static cbm_registry_t *typed_only_main_defs(int extra) {
    static const char *const qns[] = {
        "proj.m.close",   /* the import map's candidate */
        "proj.mod.x.run", /* same module's callee */
        "proj.m.f",       /* the import map's direct hit */
    };
    static const char *const labels[] = {"Method", "Method", "Function"};
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "close", "proj.m.Real.close", "Method", false);
    cbm_registry_add(r, "run", "proj.mod.run", "Function", false);
    cbm_registry_add(r, "g", "proj.app.g", "Function", false);
    for (int i = 0; extra != 0 && i < 3; i++) {
        if (extra == 1) {
            cbm_registry_add_typed_only(r, qns[i], labels[i], false);
        } else {
            cbm_registry_add_qn_only(r, qns[i], labels[i]);
        }
    }
    return r;
}

TEST(typed_only_definition_leaves_fallbacks) {
    /* Name-strategy exclusion: an exact lookup of a textual strategy that lands
     * on a typed-only definition is a miss inside the strategy, so the strategy
     * goes on to its own fallback (import_map_suffix, the same-module suffix
     * retry) exactly as it does without the definition. Each case resolves once
     * on the unmarked definitions and once with the typed-only ones added; the
     * answers are the same, and are the fallback answers. The same definitions
     * registered qn-only (generated members, cbm_registry_add_qn_only) are
     * ordinary candidates, and the import map and same module answer with them. */
    static const struct {
        const char *callee, *module_qn, *key, *val, *qn, *strategy, *generated_qn;
    } cases[] = {
        {"m.close", "proj.app", "m", "proj.m", "proj.m.Real.close", "import_map_suffix",
         "proj.m.close"},
        {"x.run", "proj.mod", NULL, NULL, "proj.mod.run", "same_module", "proj.mod.x.run"},
        {"g", "proj.app", "g", "proj.m.f", "proj.app.g", "same_module", "proj.m.f"},
    };
    cbm_registry_t *main_defs = typed_only_main_defs(0);
    cbm_registry_t *both = typed_only_main_defs(1);
    cbm_registry_t *generated = typed_only_main_defs(2);
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *keys[] = {cases[i].key};
        const char *vals[] = {cases[i].val};
        int n = cases[i].key ? 1 : 0;
        cbm_resolution_t before =
            cbm_registry_resolve(main_defs, cases[i].callee, cases[i].module_qn, keys, vals, n);
        cbm_resolution_t after =
            cbm_registry_resolve(both, cases[i].callee, cases[i].module_qn, keys, vals, n);
        cbm_resolution_t gen =
            cbm_registry_resolve(generated, cases[i].callee, cases[i].module_qn, keys, vals, n);
        ASSERT_STR_EQ(before.qualified_name, cases[i].qn);
        ASSERT_STR_EQ(before.strategy, cases[i].strategy);
        ASSERT_STR_EQ(after.qualified_name, before.qualified_name);
        ASSERT_STR_EQ(after.strategy, before.strategy);
        ASSERT_TRUE(after.confidence == before.confidence);
        ASSERT_STR_EQ(gen.qualified_name, cases[i].generated_qn);
    }
    cbm_registry_free(generated);
    cbm_registry_free(both);
    cbm_registry_free(main_defs);
    PASS();
}

/* Once the registry holds a Scala companion object, the import map and same
 * module try Owner#object.m before Owner.m. A typed-only companion member is a
 * miss in both probes, as if it were not defined: the class's own member answers.
 * The unmarked partner's companion member wins as it does without any mark. */
TEST(typed_only_companion_member_is_a_miss_in_scala_probes) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "Owner", "proj.m.Owner.Owner", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.m.Owner.Owner.make", "Method", CBM_LANG_SCALA, false);
    cbm_registry_add_typed_only(r, "proj.m.Owner.Owner#object.make", "Method", false);
    cbm_registry_add_lang(r, "Pal", "proj.m.Pal.Pal", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "Pal", "proj.m.Pal.Pal#object", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.m.Pal.Pal.make", "Method", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.m.Pal.Pal#object.make", "Method", CBM_LANG_SCALA,
                          false);
    const char *keys[] = {"Owner", "Pal"};
    const char *vals[] = {"proj.m.Owner.Owner", "proj.m.Pal.Pal"};
    /* import map */
    cbm_resolution_t res = cbm_registry_resolve(r, "Owner.make", "proj.app.Main", keys, vals, 2);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Owner.Owner.make");
    ASSERT_STR_EQ(res.strategy, "import_map");
    res = cbm_registry_resolve(r, "Pal.make", "proj.app.Main", keys, vals, 2);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Pal.Pal#object.make");
    ASSERT_STR_EQ(res.strategy, "import_map");
    /* same module, from each declaring file */
    res = cbm_registry_resolve(r, "Owner.make", "proj.m.Owner", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Owner.Owner.make");
    ASSERT_STR_EQ(res.strategy, "same_module");
    res = cbm_registry_resolve(r, "Pal.make", "proj.m.Pal", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Pal.Pal#object.make");
    ASSERT_STR_EQ(res.strategy, "same_module");
    cbm_registry_free(r);
    PASS();
}

TEST(generated_member_mark_on_defs_and_nodes) {
    static const char *const record[] = {"generated", "record", NULL};
    static const char *const later[] = {"source", "openapi", "generated", "lombok", NULL};
    static const char *const doc[] = {"id", "ADR-7", "status", "accepted", NULL};
    static const char *const keyless[] = {"generated", NULL};
    ASSERT_TRUE(cbm_def_props_generated(record));
    ASSERT_TRUE(cbm_def_props_generated(later));
    ASSERT_FALSE(cbm_def_props_generated(doc));
    ASSERT_FALSE(cbm_def_props_generated(keyless)); /* a key without a value is no fact */
    ASSERT_FALSE(cbm_def_props_generated(NULL));
    ASSERT_TRUE(
        cbm_node_props_generated("{\"parent_class\":\"p.Point\",\"generated\":\"record\"}"));
    ASSERT_FALSE(cbm_node_props_generated("{\"parent_class\":\"p.Point\"}"));
    /* The word inside a value is not the key. */
    ASSERT_FALSE(cbm_node_props_generated("{\"docstring\":\"code generated by protoc\"}"));
    ASSERT_FALSE(cbm_node_props_generated(NULL));
    PASS();
}

TEST(dynamic_suppress_drops_weak_method_matches) {
    /* #592/#606/#1276: a member call whose receiver the LSP could not type, that
     * landed via a WEAK short-name strategy, is generic-resolver noise → drop.
     * The strategies that actually reach the guards are the registry's
     * suffix_match / unique_name and the parallel field_type_hint; "fuzzy" is
     * covered defensively (cbm_registry_fuzzy_resolve is not wired into the
     * resolvers today) so a future wiring cannot silently reintroduce it. */
    ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, "suffix_match"));
    ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, "unique_name"));
    ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, "field_type_hint"));
    ASSERT_TRUE(cbm_suppress_weak_member_match(true, true, "fuzzy"));
    PASS();
}

TEST(dynamic_suppress_keeps_high_confidence_and_non_methods) {
    /* Keep every receiver-/import-aware strategy. Because the PARALLEL resolver
     * runs lsp_* strategies through this same guard variable, an explicit
     * drop-list must never touch them — asserting the lsp_* keeps here is the
     * regression guard for the "kills lsp edges" failure mode. The keep set
     * enumerates the resolver's non-weak strategies: registry
     * {import_map, import_map_suffix, same_module, qualified_suffix}, parallel
     * {callee_suffix, service_pattern}, and lsp_*. */
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "same_module"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "import_map"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "import_map_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "qualified_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "callee_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "service_pattern"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "lsp_ts_method"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "lsp_cross"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, "lsp_ts_local"));
    /* A bare call (is_method=false) is a free-function call → never suppressed. */
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, false, "unique_name"));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, false, "suffix_match"));
    /* Languages outside the caller's guard set are never affected. */
    ASSERT_FALSE(cbm_suppress_weak_member_match(false, true, "suffix_match"));
    /* No match (NULL/empty strategy) → nothing to suppress. */
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, NULL));
    ASSERT_FALSE(cbm_suppress_weak_member_match(true, true, ""));
    PASS();
}

TEST(python_builtin_member_table_matches_builtin_type_methods) {
    /* Ends and middle of the sorted table, so a mis-sorted insert shows up. */
    ASSERT_TRUE(cbm_python_is_builtin_member("add"));
    ASSERT_TRUE(cbm_python_is_builtin_member("extend"));
    ASSERT_TRUE(cbm_python_is_builtin_member("items"));
    ASSERT_TRUE(cbm_python_is_builtin_member("print"));
    ASSERT_TRUE(cbm_python_is_builtin_member("startswith"));
    ASSERT_TRUE(cbm_python_is_builtin_member("zfill"));
    /* Project-specific spellings are not builtin members. */
    ASSERT_FALSE(cbm_python_is_builtin_member("apply_converters"));
    ASSERT_FALSE(cbm_python_is_builtin_member("lazy_model_operation"));
    ASSERT_FALSE(cbm_python_is_builtin_member("describe"));
    ASSERT_FALSE(cbm_python_is_builtin_member(NULL));
    ASSERT_FALSE(cbm_python_is_builtin_member(""));
    PASS();
}

/* After an LSP answer that named the caller itself, only an answer explained
 * by more than the bare name may replace it: an explaining strategy, or a
 * callee written as a path that does not start at `Self`. */
TEST(self_target_fallback_explained_only_beyond_the_bare_name) {
    const char *explained[] = {"import_map",       "import_map_suffix",  "qualified_suffix",
                               "lexical_scope",    "php_psr4",           "php_namespace_path",
                               "vb_receiver_type", "vb_receiver_member", "vb_extension",
                               "vb_self_member"};
    for (size_t i = 0; i < sizeof(explained) / sizeof(explained[0]); i++) {
        ASSERT_TRUE(cbm_registry_self_target_fallback_explained(explained[i], NULL));
    }
    const char *by_name[] = {"suffix_match", "unique_name", "field_type_hint", "fuzzy",
                             "same_module"};
    for (size_t i = 0; i < sizeof(by_name) / sizeof(by_name[0]); i++) {
        ASSERT_FALSE(cbm_registry_self_target_fallback_explained(by_name[i], NULL));
    }
    /* A path explains a name-only pick, unless it starts at the caller's own
     * type. */
    ASSERT_TRUE(cbm_registry_self_target_fallback_explained("suffix_match", "launchd::status"));
    ASSERT_TRUE(cbm_registry_self_target_fallback_explained("unique_name", "svc::status"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained("suffix_match", "Self::area"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained("suffix_match", "area"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained("same_module", "self.area"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained(NULL, "launchd::status"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained("", "launchd::status"));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained(NULL, NULL));
    ASSERT_FALSE(cbm_registry_self_target_fallback_explained("", NULL));
    PASS();
}

TEST(weak_member_unique_name_exempt_is_python_self_rooted_unique_and_specific_only) {
    /* The exemption: Python, self/cls-rooted receiver, unique_name, callee not
     * a builtin member. */
    ASSERT_TRUE(cbm_weak_member_unique_name_exempt(true, true, "self.compiler.apply_converters",
                                                   "unique_name"));
    ASSERT_TRUE(cbm_weak_member_unique_name_exempt(true, true, "cls.registry.lazy_model_operation",
                                                   "unique_name"));
    /* A bare parameter/local receiver carries no ownership evidence: #1276's
     * accelerator.backward() and c.describe() stay suppressed. */
    ASSERT_FALSE(
        cbm_weak_member_unique_name_exempt(true, false, "accelerator.backward", "unique_name"));
    /* A builtin type's own method stays suppressed even on self. */
    ASSERT_FALSE(
        cbm_weak_member_unique_name_exempt(true, true, "self.parts.extend", "unique_name"));
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, "self.out.print", "unique_name"));
    /* Only unique_name carries the one-definition evidence. */
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, "self.compiler.apply_converters",
                                                    "suffix_match"));
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, "self.compiler.apply_converters",
                                                    "field_type_hint"));
    /* Python only: the JS/TS family keeps its recorded trade. */
    ASSERT_FALSE(
        cbm_weak_member_unique_name_exempt(false, true, "this.compiler.apply", "unique_name"));
    /* Degenerate inputs never exempt. */
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, NULL, "unique_name"));
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, "", "unique_name"));
    ASSERT_FALSE(cbm_weak_member_unique_name_exempt(true, true, "self.x.y", NULL));
    PASS();
}

TEST(local_binding_suppress_drops_weak_shadowed_bare_calls) {
    /* A bare `run()` whose callee is a parameter of an enclosing scope cannot be
     * the module-level `run`, so a weak short-name match fabricates the edge. */
    ASSERT_TRUE(cbm_suppress_weak_local_binding_call(true, true, "suffix_match"));
    ASSERT_TRUE(cbm_suppress_weak_local_binding_call(true, true, "unique_name"));
    ASSERT_TRUE(cbm_suppress_weak_local_binding_call(true, true, "field_type_hint"));
    ASSERT_TRUE(cbm_suppress_weak_local_binding_call(true, true, "fuzzy"));
    PASS();
}

TEST(local_binding_suppress_keeps_unshadowed_and_strong_strategies) {
    /* THE RECALL PIN. A bare call to a genuine module-level function is NOT
     * locally bound, so it is never suppressed — whatever the callee is spelled.
     * This is the assertion a name-keyed guard (get/run/execute) would fail: it
     * would drop these purely because of how the callee reads. */
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, false, "suffix_match"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, false, "unique_name"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, false, "field_type_hint"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, false, "fuzzy"));
    /* Every receiver-/import-aware strategy is kept even when shadowed. */
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "same_module"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "import_map"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "import_map_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "qualified_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "callee_suffix"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "service_pattern"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "lsp_cross"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "lsp_py_method"));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, "lsp_direct"));
    /* Languages outside the caller's gate are never affected. */
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(false, true, "suffix_match"));
    /* The gate both resolvers share: the languages whose extractor sets the
     * flag, and no other. */
    ASSERT_TRUE(cbm_weak_local_binding_guard_lang(CBM_LANG_PYTHON));
    ASSERT_TRUE(cbm_weak_local_binding_guard_lang(CBM_LANG_JAVASCRIPT));
    ASSERT_TRUE(cbm_weak_local_binding_guard_lang(CBM_LANG_TYPESCRIPT));
    ASSERT_TRUE(cbm_weak_local_binding_guard_lang(CBM_LANG_TSX));
    ASSERT_TRUE(cbm_weak_local_binding_guard_lang(CBM_LANG_ARKTS));
    ASSERT_FALSE(cbm_weak_local_binding_guard_lang(CBM_LANG_GO));
    ASSERT_FALSE(cbm_weak_local_binding_guard_lang(CBM_LANG_VUE));
    /* No match (NULL/empty strategy) → nothing to suppress. */
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, NULL));
    ASSERT_FALSE(cbm_suppress_weak_local_binding_call(true, true, ""));
    PASS();
}

/* #2127: the import-binding guard drops only weak strategies, and only when the
 * caller established that the file's import contradicts the target. */
TEST(import_binding_suppress_drops_only_weak_contradicted_calls) {
    ASSERT_TRUE(cbm_suppress_weak_import_bound_call(true, true, "unique_name"));
    ASSERT_TRUE(cbm_suppress_weak_import_bound_call(true, true, "suffix_match"));
    ASSERT_TRUE(cbm_suppress_weak_import_bound_call(true, true, "fuzzy"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(true, false, "unique_name"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(false, true, "unique_name"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(true, true, "import_map"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(true, true, "same_module"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(true, true, "lsp_py_method"));
    ASSERT_FALSE(cbm_suppress_weak_import_bound_call(true, true, NULL));
    PASS();
}

/* #2127: when does a Python import binding contradict a resolved target? */
TEST(python_import_binding_contradicts_only_foreign_chains) {
    CBMImport items[] = {
        {.local_name = "patch", .module_path = "unittest.mock.patch"},
        {.local_name = "f", .module_path = "pkg.f"},
        {.local_name = "app", .module_path = "app.util"},
        {.local_name = "h", .module_path = "app.util.helper"},
        {.local_name = "rel", .module_path = ".views.rel"},
        {.local_name = "mock", .module_path = "unittest.mock"},
        {.local_name = "Author", .module_path = ".models.Author"},
        {.local_name = "copy", .module_path = "copy.copy"},
    };
    CBMImportArray imps = {.items = items, .count = 8, .cap = 8};
    /* `from copy import copy` is a from-import (leaf == local), not a root
     * package import: its chain `copy` must appear in the target. */
    ASSERT_TRUE(cbm_python_import_binding_contradicts(
        &imps, "copy", "proj.forms.utils.ErrorList.copy", NULL, NULL, NULL));
    /* Member call through an external module import: foreign → dropped. */
    ASSERT_TRUE(cbm_python_import_binding_contradicts(
        &imps, "mock.patch", "proj.views.generic.RedirectView.patch", NULL, NULL, NULL));
    /* Member reached THROUGH an imported class may live on any type: only the
     * import's own chain (`models`) is compared, so the manager call stays. */
    ASSERT_FALSE(cbm_python_import_binding_contradicts(
        &imps, "Author.objects.create", "proj.db.models.query.QuerySet.create", NULL, NULL, NULL));
    /* The report: external mock.patch must not be a project REST handler. */
    ASSERT_TRUE(cbm_python_import_binding_contradicts(
        &imps, "patch", "proj.app.views.PkgConfigView.patch", NULL, NULL, NULL));
    /* Re-export / src layout: the chain `pkg` is present → keep. */
    ASSERT_FALSE(
        cbm_python_import_binding_contradicts(&imps, "f", "proj.src.pkg.core.f", NULL, NULL, NULL));
    /* `import app.util` binds the root package; the callee spells its path. */
    ASSERT_FALSE(cbm_python_import_binding_contradicts(&imps, "app.util.helper",
                                                       "proj.app.util.helper", NULL, NULL, NULL));
    /* Aliased from-import: consistent target kept, foreign target dropped. */
    ASSERT_FALSE(cbm_python_import_binding_contradicts(&imps, "h", "proj.app.util.helper", NULL,
                                                       NULL, NULL));
    ASSERT_TRUE(
        cbm_python_import_binding_contradicts(&imps, "h", "proj.other.helper", NULL, NULL, NULL));
    /* Relative import: leading dots carry no segment; `views` must appear. */
    ASSERT_FALSE(cbm_python_import_binding_contradicts(&imps, "rel", "proj.app.views.rel", NULL,
                                                       NULL, NULL));
    ASSERT_TRUE(cbm_python_import_binding_contradicts(&imps, "rel", "proj.app.models.rel", NULL,
                                                      NULL, NULL));
    /* Not import-bound → never a contradiction (the recall pin). */
    ASSERT_FALSE(
        cbm_python_import_binding_contradicts(&imps, "helper", "proj.x.helper", NULL, NULL, NULL));
    ASSERT_FALSE(
        cbm_python_import_binding_contradicts(NULL, "patch", "proj.x.patch", NULL, NULL, NULL));
    PASS();
}

/* Base-class twin: the django shapes. Every spelling of the stdlib base must
 * contradict the same-named project class; project bases never do, and the
 * gate is Python-only. */
TEST(python_external_base_contradicts_django_shapes) {
    CBMImport items[] = {
        {.local_name = "unittest", .module_path = "unittest"},
        {.local_name = "ut", .module_path = "unittest"},
        {.local_name = "TestCase", .module_path = "unittest.TestCase"},
        {.local_name = "pkg", .module_path = "pkg.test.models"},
    };
    CBMImportArray imps = {.items = items, .count = 4, .cap = 4};
    const char *project_tc = "proj.django.test.testcases.TestCase";
    ASSERT_TRUE(cbm_python_external_base_contradicts(CBM_LANG_PYTHON, &imps, "unittest.TestCase",
                                                     project_tc, NULL, NULL, NULL));
    ASSERT_TRUE(cbm_python_external_base_contradicts(CBM_LANG_PYTHON, &imps, "TestCase", project_tc,
                                                     NULL, NULL, NULL));
    /* `import unittest as ut`: `ut.TestCase` spells `unittest.TestCase`. */
    ASSERT_TRUE(cbm_python_external_base_contradicts(CBM_LANG_PYTHON, &imps, "ut.TestCase",
                                                     project_tc, NULL, NULL, NULL));
    /* A target that does spell the chain (vendored/src-layout unittest). */
    ASSERT_FALSE(cbm_python_external_base_contradicts(
        CBM_LANG_PYTHON, &imps, "ut.TestCase", "proj.src.unittest.TestCase", NULL, NULL, NULL));
    /* Dotted project base through `import pkg.test.models`. */
    ASSERT_FALSE(
        cbm_python_external_base_contradicts(CBM_LANG_PYTHON, &imps, "pkg.test.models.Base",
                                             "proj.pkg.test.models.Base", NULL, NULL, NULL));
    /* Not import-bound: a same-module base is never judged. */
    ASSERT_FALSE(cbm_python_external_base_contradicts(CBM_LANG_PYTHON, &imps, "SimpleTestCase",
                                                      "proj.django.test.testcases.SimpleTestCase",
                                                      NULL, NULL, NULL));
    /* Python only. */
    ASSERT_FALSE(cbm_python_external_base_contradicts(CBM_LANG_JAVA, &imps, "unittest.TestCase",
                                                      project_tc, NULL, NULL, NULL));
    PASS();
}

TEST(weak_call_guards_share_one_drop_list) {
    /* The member guard and the local-binding guard must agree on what "weak"
     * means. They share a single static predicate for exactly this reason; if
     * someone re-inlines one of the lists and edits only that copy, the two
     * guards start disagreeing and this test catches it at the contract level
     * rather than in a corpus months later. */
    static const char *const strategies[] = {"suffix_match",
                                             "unique_name",
                                             "field_type_hint",
                                             "fuzzy",
                                             "same_module",
                                             "import_map",
                                             "import_map_suffix",
                                             "qualified_suffix",
                                             "callee_suffix",
                                             "service_pattern",
                                             "lsp_cross",
                                             "lsp_ts_method",
                                             "lsp_py_method",
                                             "lsp_direct",
                                             "",
                                             NULL};
    for (int i = 0; strategies[i] != NULL; i++) {
        bool member = cbm_suppress_weak_member_match(true, true, strategies[i]);
        bool binding = cbm_suppress_weak_local_binding_call(true, true, strategies[i]);
        if (member != binding) {
            printf("  drop-list divergence on strategy \"%s\": member=%d binding=%d\n",
                   strategies[i], member, binding);
        }
        ASSERT_EQ(member, binding);
        /* The Go selector guard builds on the same list. At a penalized
         * confidence (0.75 * 0.5) it agrees with it exactly; its one narrowing
         * (an unpenalized unique_name) does not apply here. Any drift from
         * the shared list fails here. */
        bool go = cbm_go_suppress_weak_method_match(true, true, strategies[i], 0.375);
        bool go_expected = member;
        if (go != go_expected) {
            printf("  Go drop-list divergence on strategy \"%s\": go=%d expected=%d\n",
                   strategies[i], go, go_expected);
        }
        ASSERT_EQ(go, go_expected);
    }
    PASS();
}

TEST(external_import_shadow_drops_package_bound_bare_call) {
    /* #1355: `import { eq, sql } from "drizzle-orm"` binds both names to a
     * package outside the indexed tree, so no import-map key exists for them and
     * a project-wide same-name guess is a fabricated edge. */
    CBMImport imports[] = {
        {.local_name = "eq", .module_path = "drizzle-orm"},
        {.local_name = "sql", .module_path = "drizzle-orm"},
        {.local_name = "users", .module_path = "./schema"},
    };
    CBMImportArray arr = {.items = imports, .count = 3, .cap = 3};
    /* Only the relative import materialized an IMPORTS edge. */
    const char *keys[] = {"users"};

    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, keys, 1, NULL, NULL));
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("sql", "unique_name", &arr, keys, 1, NULL, NULL));
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "suffix_match", &arr, keys, 1, NULL, NULL));
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "field_type_hint", &arr, keys, 1, NULL, NULL));
    ASSERT_TRUE(cbm_suppress_external_import_shadow("eq", "fuzzy", &arr, keys, 1, NULL, NULL));
    /* A file whose imports all failed to materialize is still covered: the
     * evidence is the import statement, not the map. */
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, NULL, 0, NULL, NULL));
    PASS();
}

TEST(external_import_shadow_keeps_everything_else) {
    /* Negative space: every input that is NOT "bare call bound to a package
     * import the graph could not resolve" must keep its edge. */
    CBMImport imports[] = {
        {.local_name = "eq", .module_path = "drizzle-orm"},
        {.local_name = "normalize", .module_path = "./text-utils"},
        {.local_name = "getRootContainer", .module_path = "@repo/shared"},
        {.local_name = "fail", .module_path = "pkg.outcomes.fail", .function_scope = true},
    };
    CBMImportArray arr = {.items = imports, .count = 4, .cap = 4};
    /* The relative import and the workspace package both materialized. */
    const char *keys[] = {"normalize", "getRootContainer"};
    const int nkeys = 2;

    /* Import-/receiver-/module-aware strategies are never this guard's business. */
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "import_map", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "import_map_suffix", &arr, keys, nkeys,
                                                     NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "same_module", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "qualified_suffix", &arr, keys, nkeys,
                                                     NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "lsp_ts_import", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "lsp_ts_method", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "service_pattern", &arr, keys, nkeys,
                                                     NULL, NULL));
    /* A relative specifier names a path inside the tree — a missing IMPORTS edge
     * there is an in-project gap, not an external binding. */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("normalize", "unique_name", &arr, keys, nkeys,
                                                     NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("normalize", "unique_name", &arr, NULL, 0, NULL, NULL));
    /* A package the import map DOES bind resolved in-graph (workspace package). */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("getRootContainer", "unique_name", &arr, keys,
                                                     nkeys, NULL, NULL));
    /* A Python def's own import (#2285) never enters the file-wide import map:
     * its missing key is no evidence of an external binding. */
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("fail", "unique_name", &arr, keys, nkeys, NULL, NULL));
    /* A name the file never imports (called with no import at all). */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("helper", "unique_name", &arr, keys, nkeys,
                                                     NULL, NULL));
    /* Member and package/namespace-qualified callees belong to the
     * receiver-aware guards, not to this one. */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq.apply", "unique_name", &arr, keys, nkeys,
                                                     NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq::apply", "unique_name", &arr, keys, nkeys,
                                                     NULL, NULL));
    /* Empty / absent inputs. */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", NULL, &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow(NULL, "unique_name", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("", "unique_name", &arr, keys, nkeys, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "unique_name", NULL, keys, nkeys, NULL, NULL));
    PASS();
}

TEST(external_import_shadow_relative_binding_wins_the_tie) {
    /* A name imported from BOTH a package and a relative path keeps its edge,
     * and does so independently of the order the imports were extracted in —
     * the relative binding is an explicit tie-break, not an emergent property
     * of iteration order. */
    CBMImport pkg_first[] = {
        {.local_name = "eq", .module_path = "drizzle-orm"},
        {.local_name = "eq", .module_path = "./text-utils"},
    };
    CBMImport rel_first[] = {
        {.local_name = "eq", .module_path = "./text-utils"},
        {.local_name = "eq", .module_path = "drizzle-orm"},
    };
    CBMImportArray a = {.items = pkg_first, .count = 2, .cap = 2};
    CBMImportArray b = {.items = rel_first, .count = 2, .cap = 2};
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "unique_name", &a, NULL, 0, NULL, NULL));
    ASSERT_FALSE(cbm_suppress_external_import_shadow("eq", "unique_name", &b, NULL, 0, NULL, NULL));
    PASS();
}

TEST(external_import_shadow_windows_relative_specifier_kept) {
    /* #1355 follow-up: a Windows-style specifier —
     * drive-letter absolute (`C:\...` / `C:/...`) or UNC share (`\\server\...`)
     * — names a path inside the indexed tree exactly like a POSIX "./x" or
     * "/x". pr-smoke runs this pipeline on Windows; before this fix these
     * specifiers fell through to "external package" and the same-name guess
     * they'd otherwise validate got suppressed on that platform only. */
    CBMImport imports[] = {
        {.local_name = "eq", .module_path = "C:\\repo\\src\\text-utils.ts"},
        {.local_name = "sql", .module_path = "C:/repo/src/text-utils.ts"},
        {.local_name = "normalize", .module_path = "\\\\server\\share\\text-utils.ts"},
    };
    CBMImportArray arr = {.items = imports, .count = 3, .cap = 3};

    /* None of these materialized an import-map key (as if resolution missed
     * them, mirroring the reported scenario) — the specifier alone must still
     * keep the edge because it is in-tree, not external. RED before the fix
     * (specifier_is_relative saw '.' / '/' only, so all three were classified
     * external and suppressed); GREEN after. */
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, NULL, 0, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("sql", "unique_name", &arr, NULL, 0, NULL, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("normalize", "unique_name", &arr, NULL, 0, NULL, NULL));
    /* A bare package specifier without any drive letter or leading separator
     * (e.g. "drizzle-orm") must still be external — this predicate must not
     * become "anything with a colon or backslash". */
    CBMImport pkg_only[] = {
        {.local_name = "eq", .module_path = "drizzle-orm"},
    };
    CBMImportArray parr = {.items = pkg_only, .count = 1, .cap = 1};
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &parr, NULL, 0, NULL, NULL));
    PASS();
}

TEST(external_import_shadow_workspace_sibling_kept) {
    /* #1355 / #1732: inside a workspace monorepo a BARE specifier can still name
     * in-tree code — `import { eq } from "drizzle-orm"` written inside the
     * drizzle-orm repository is a sibling package, not a dependency. Measured on
     * drizzle-team/drizzle-orm at b7862528: without this check the guard removed
     * 2609 CALLS edges, 1377 of which pointed at exactly the file the specifier
     * names. The package map is keyed by each in-tree manifest's `name`, so the
     * tree's own claim decides. */
    CBMImport imports[] = {
        {.local_name = "eq", .module_path = "drizzle-orm"},
        {.local_name = "pgTable", .module_path = "drizzle-orm/pg-core"},
        {.local_name = "hoisted", .module_path = "@scope/kit/sub"},
        {.local_name = "test", .module_path = "vitest"},
    };
    CBMImportArray arr = {.items = imports, .count = 4, .cap = 4};

    CBMHashTable *pkgs = cbm_ht_create(8);
    ASSERT_NOT_NULL(pkgs);
    cbm_ht_set(pkgs, "drizzle-orm", (void *)"qn");
    cbm_ht_set(pkgs, "@scope/kit", (void *)"qn");

    /* Exact name, subpath, and scoped subpath all resolve to an in-tree
     * package — the same-name fallback keeps its chance. */
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, NULL, 0, pkgs, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("pgTable", "suffix_match", &arr, NULL, 0, pkgs, NULL));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("hoisted", "unique_name", &arr, NULL, 0, pkgs, NULL));
    /* A genuine third-party dependency is untouched by the new check: the tree
     * declares no package called "vitest", so the #1355 removal still happens. */
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("test", "suffix_match", &arr, NULL, 0, pkgs, NULL));

    /* A tree with no manifests at all (pkgmap NULL) keeps the pre-existing
     * specifier-shape-only contract — every one of these is external again. */
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, NULL, 0, NULL, NULL));
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("pgTable", "suffix_match", &arr, NULL, 0, NULL, NULL));

    /* An unrelated package map must not accidentally match by prefix: "drizzle"
     * is not "drizzle-orm", and the walk is by path segment, not by substring. */
    CBMHashTable *other = cbm_ht_create(8);
    ASSERT_NOT_NULL(other);
    cbm_ht_set(other, "drizzle", (void *)"qn");
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("eq", "unique_name", &arr, NULL, 0, other, NULL));

    cbm_ht_free(other);
    cbm_ht_free(pkgs);
    PASS();
}

TEST(external_import_shadow_declared_package_kept) {
    /* #1355: package-path specifiers (Java, Kotlin, C#, PHP) carry NO shape
     * that separates in-tree from third-party — `import
     * org.jetbrains.exposed.v1.tests.shared.assertEquals` is spelled exactly
     * like `import kotlin.test.assertEquals`, and neither is "relative". Only
     * the tree's own `package` declarations tell them apart; the manifests the
     * package map reads (pom.xml, build.gradle) name artifacts, not packages.
     * Measured on JetBrains/Exposed at 0e4d81a4: without this check the guard
     * removed 426 CALLS edges, every one of them a real in-project call into
     * the repository's own Assert.kt. */
    CBMImport imports[] = {
        {.local_name = "assertEquals", .module_path = "org.example.tests.shared.assertEquals"},
        {.local_name = "assertEquals", .module_path = "kotlin.test.assertEquals"},
        {.local_name = "Helper", .module_path = "org.example.util.Helper"},
        {.local_name = "URL", .module_path = "java.net.URL"},
        {.local_name = "Logger", .module_path = "App\\Support\\Logger"},
    };
    CBMImportArray arr = {.items = imports, .count = 5, .cap = 5};

    CBMHashTable *nspkgs = cbm_ht_create(8);
    ASSERT_NOT_NULL(nspkgs);
    cbm_ht_set(nspkgs, "org.example.tests.shared", (void *)"qn");
    cbm_ht_set(nspkgs, "org.example.util", (void *)"qn");
    cbm_ht_set(nspkgs, "App.Support", (void *)"qn");

    /* The specifier names a member of a package the tree declares, so the walk
     * strips the member segment and finds it — the call keeps its edge. */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("assertEquals", "suffix_match", &arr, NULL, 0,
                                                     NULL, nspkgs));
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("Helper", "unique_name", &arr, NULL, 0, NULL, nspkgs));
    /* PHP writes its separator as a backslash; the key normalization has to
     * match the namespace map's, which stores dots. */
    ASSERT_FALSE(
        cbm_suppress_external_import_shadow("Logger", "unique_name", &arr, NULL, 0, NULL, nspkgs));
    /* Negative space, and the effect the census called valuable: `java.net.URL`
     * walks to "java.net" then "java", neither declared by any project file, so
     * a bare `URL` bound to an in-tree URL class is still cut. */
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("URL", "suffix_match", &arr, NULL, 0, NULL, nspkgs));
    /* NULL restores the previous contract: without the declared-package set
     * every one of these reads as external again. */
    ASSERT_TRUE(cbm_suppress_external_import_shadow("assertEquals", "suffix_match", &arr, NULL, 0,
                                                    NULL, NULL));
    ASSERT_TRUE(
        cbm_suppress_external_import_shadow("Helper", "unique_name", &arr, NULL, 0, NULL, NULL));

    /* The walk is by dotted segment, not by substring: a tree that declares
     * "org.example.tests" must not claim "org.example.testsuite.helper". */
    CBMImport adjacent_imports[] = {
        {.local_name = "near", .module_path = "org.example.testsuite.helper.near"},
    };
    CBMImportArray narr = {.items = adjacent_imports, .count = 1, .cap = 1};
    CBMHashTable *prefix_only = cbm_ht_create(8);
    ASSERT_NOT_NULL(prefix_only);
    cbm_ht_set(prefix_only, "org.example.tests", (void *)"qn");
    ASSERT_TRUE(cbm_suppress_external_import_shadow("near", "unique_name", &narr, NULL, 0, NULL,
                                                    prefix_only));

    cbm_ht_free(prefix_only);
    cbm_ht_free(nspkgs);
    PASS();
}

TEST(external_import_shadow_declared_prefix_is_permissive) {
    /* #1355, known limitation pinned deliberately. The declared-package walk
     * has no floor: once the tree declares `com.example`, a third-party
     * library publishing under `com.example.vendor` reads as in-tree and the
     * guard stands down. The call then keeps exactly the edge it has on main,
     * so this direction costs a fabricated edge the guard could have removed —
     * it never removes a real one, which is the side a call-resolution
     * suppressor has to fail on.
     *
     * This test exists so the behaviour cannot change silently: tightening the
     * walk (stopping at the first type-shaped segment, say) must flip these
     * two assertions, not slip through unnoticed. */
    CBMImport imports[] = {
        {.local_name = "vendorCall", .module_path = "com.example.vendor.pkg.vendorCall"},
    };
    CBMImportArray arr = {.items = imports, .count = 1, .cap = 1};

    CBMHashTable *declares_prefix = cbm_ht_create(8);
    ASSERT_NOT_NULL(declares_prefix);
    cbm_ht_set(declares_prefix, "com.example", (void *)"qn");
    /* The tree declares only the prefix, yet the whole subtree is treated as
     * in-tree — the permissive direction. */
    ASSERT_FALSE(cbm_suppress_external_import_shadow("vendorCall", "unique_name", &arr, NULL, 0,
                                                     NULL, declares_prefix));

    /* Change nothing but the declared package and the guard fires again, which
     * is what proves the previous assertion came from the prefix walk and not
     * from some other clause standing down. */
    CBMHashTable *declares_other = cbm_ht_create(8);
    ASSERT_NOT_NULL(declares_other);
    cbm_ht_set(declares_other, "com.other", (void *)"qn");
    ASSERT_TRUE(cbm_suppress_external_import_shadow("vendorCall", "unique_name", &arr, NULL, 0,
                                                    NULL, declares_other));

    cbm_ht_free(declares_other);
    cbm_ht_free(declares_prefix);
    PASS();
}

TEST(go_suppress_drops_weak_selector_matches) {
    /* Go selector call with an untyped receiver, landed via a receiver-blind
     * short-name strategy → drop (same failure class as #592/#606).
     * suffix_match/fuzzy drop at any confidence; unique_name drops only when
     * import-unreachability-penalized (CONF_UNIQUE_NAME 0.75 * 0.5 = 0.375 —
     * the `io.Copy` -> project `Copy` stdlib-hijack shape). */
    ASSERT_TRUE(cbm_go_suppress_weak_method_match(true, true, "suffix_match", 0.9));
    ASSERT_TRUE(cbm_go_suppress_weak_method_match(true, true, "suffix_match", 0.11));
    ASSERT_TRUE(cbm_go_suppress_weak_method_match(true, true, "fuzzy", 0.9));
    ASSERT_TRUE(cbm_go_suppress_weak_method_match(true, true, "unique_name", 0.375));
    /* field_type_hint is a receiver-NAME substring match, not type evidence
     * (F-G9): weak for Go like the shared list. */
    ASSERT_TRUE(cbm_go_suppress_weak_method_match(true, true, "field_type_hint", 0.85));
    PASS();
}

TEST(go_suppress_keeps_typed_and_import_aware_matches) {
    /* Unpenalized unique_name = lone candidate inside the caller's import
     * closure (or an import-free file, e.g. same-package) — a genuinely-typed
     * lone-candidate call never enters the field-type-hint upgrade, so it must
     * survive (lrp_go_s8_field_type_hint). */
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "unique_name", 0.75));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "same_module", 0.9));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "import_map", 0.95));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "import_map_suffix", 0.9));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "qualified_suffix", 0.9));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "callee_suffix", 0.5));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "service_pattern", 0.5));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "lsp_strategy_cross_file", 0.92));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "lsp_direct", 0.95));
    /* A bare call (is_method=false) is a free-function call → never suppressed. */
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, false, "suffix_match", 0.11));
    /* Non-Go languages are never affected by this gate. */
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(false, true, "suffix_match", 0.11));
    /* No match (NULL/empty strategy) → nothing to suppress. */
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, NULL, 0.5));
    ASSERT_FALSE(cbm_go_suppress_weak_method_match(true, true, "", 0.5));
    PASS();
}

/* ── Suite ─────────────────────────────────────────────────────── */

/* Method call THROUGH an imported symbol that is itself an indexed node
 * (`from m import sig; sig.send()`). The import-map value is the symbol QN
 * and the callee carries a suffix — resolution must return symbol.send, NOT
 * the bare symbol node. The #979 direct-hit early return swallowed the
 * suffix whenever the base symbol existed as an exact node, degrading
 * django-scale graphs by ~11K CALLS/TESTS edges (e.g. every
 * `user_logged_in.send(...)` bound to the signal VARIABLE instead of
 * Signal.send). Regression guard for #1000. */
TEST(resolve_import_map_alias_with_suffix_hits_method) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "user_logged_in", "proj.auth.signals.user_logged_in", "Variable", false);
    cbm_registry_add(r, "send", "proj.auth.signals.user_logged_in.send", "Method", false);
    const char *keys[] = {"user_logged_in"};
    const char *vals[] = {"proj.auth.signals.user_logged_in"};
    cbm_resolution_t res =
        cbm_registry_resolve(r, "user_logged_in.send", "proj.auth.views", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.auth.signals.user_logged_in.send");
    ASSERT_STR_EQ(res.strategy, "import_map");
    cbm_registry_free(r);
    PASS();
}

/* A Scala companion object is Owner#object (CBM_SCALA_OBJECT_QN_SUFFIX). A
 * call written on the class name (`Rational.make`) must reach the companion
 * member through every strategy that compares owner segments: import_map,
 * same_module and the qualified-tail disambiguator. Unfenced QNs are matched
 * exactly as before. */
TEST(resolve_scala_companion_owner_matches_class_name) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "Rational", "proj.num.Rational.Rational", "Class", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "Rational", "proj.num.Rational.Rational#object", "Class",
                          CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.num.Rational.Rational#object.make", "Method",
                          CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.other.Builder.Builder.make", "Method", CBM_LANG_SCALA,
                          false);

    /* import_map: the import binds the class; the method lives in Rational#object */
    const char *keys[] = {"Rational"};
    const char *vals[] = {"proj.num.Rational.Rational"};
    cbm_resolution_t res = cbm_registry_resolve(r, "Rational.make", "proj.app.Main", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.num.Rational.Rational#object.make");
    ASSERT_STR_EQ(res.strategy, "import_map");

    /* same_module: called from the declaring file */
    res = cbm_registry_resolve(r, "Rational.make", "proj.num.Rational", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.num.Rational.Rational#object.make");
    ASSERT_STR_EQ(res.strategy, "same_module");

    /* qualified_suffix: two `make` candidates, the owner segment picks the object */
    res = cbm_registry_resolve(r, "Rational.make", "proj.elsewhere.X", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.num.Rational.Rational#object.make");
    ASSERT_STR_EQ(res.strategy, "qualified_suffix");

    /* A plain owner does not match an unfenced candidate any more loosely. */
    res = cbm_registry_resolve(r, "Builder.make", "proj.elsewhere.X", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.other.Builder.Builder.make");
    ASSERT_STR_EQ(res.strategy, "qualified_suffix");
    res = cbm_registry_resolve(r, "Other.make", "proj.elsewhere.X", NULL, NULL, 0);
    ASSERT(res.strategy == NULL || strcmp(res.strategy, "qualified_suffix") != 0);
    cbm_registry_free(r);
    PASS();
}

/* The class and its companion object both declare the member (cats Chain: the
 * class's `concat(c)`, the object's `concat(c, c2)`). A call written on the
 * name, `Chain.concat(a, b)`, is the object's even from inside the class: the
 * term `Chain` is the object. import_map and same_module try Owner#object.m
 * before Owner.m, and the qualified tail takes the object's twin instead of
 * calling the pair ambiguous. */
TEST(resolve_scala_companion_object_member_beats_class_twin) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "Chain", "proj.data.Chain.Chain", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "Chain", "proj.data.Chain.Chain#object", "Class", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "concat", "proj.data.Chain.Chain.concat", "Method", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "concat", "proj.data.Chain.Chain#object.concat", "Method",
                          CBM_LANG_SCALA, false);

    const char *keys[] = {"Chain"};
    const char *vals[] = {"proj.data.Chain.Chain"};
    cbm_resolution_t res = cbm_registry_resolve(r, "Chain.concat", "proj.app.Main", keys, vals, 1);
    ASSERT_STR_EQ(res.qualified_name, "proj.data.Chain.Chain#object.concat");
    ASSERT_STR_EQ(res.strategy, "import_map");

    res = cbm_registry_resolve(r, "Chain.concat", "proj.data.Chain", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.data.Chain.Chain#object.concat");
    ASSERT_STR_EQ(res.strategy, "same_module");

    res = cbm_registry_resolve(r, "Chain.concat", "proj.elsewhere.X", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.data.Chain.Chain#object.concat");
    ASSERT_STR_EQ(res.strategy, "qualified_suffix");
    cbm_registry_free(r);
    PASS();
}

/* The fence's '#' sorts before '.', so a plain strcmp tie-break would let any
 * member nested in a companion object outrank its unfenced rivals. Ties order
 * as if the fence were absent: `ev.abs` keeps the trait's abs over the abs of
 * a trait nested in the companion (cats Signed, as before the fence existed),
 * and of two twins (X.m, X#object.m) a call through a value takes the class
 * member. */
TEST(resolve_scala_object_fence_does_not_reorder_ties) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "Signed", "proj.ring.Signed.Signed", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "Signed", "proj.ring.Signed.Signed#object", "Class", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "abs", "proj.ring.Signed.Signed.abs", "Method", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "abs", "proj.ring.Signed.Signed#object.forGroup.abs", "Method",
                          CBM_LANG_SCALA, false);
    cbm_resolution_t res = cbm_registry_resolve(r, "ev.abs", "proj.laws.OrderLaws", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.ring.Signed.Signed.abs");

    cbm_registry_add_lang(r, "concat", "proj.ring.Chain.Chain.concat", "Method", CBM_LANG_SCALA,
                          false);
    cbm_registry_add_lang(r, "concat", "proj.ring.Chain.Chain#object.concat", "Method",
                          CBM_LANG_SCALA, false);
    res = cbm_registry_resolve(r, "xs.concat", "proj.laws.OrderLaws", NULL, NULL, 0);
    ASSERT_STR_EQ(res.qualified_name, "proj.ring.Chain.Chain.concat");
    cbm_registry_free(r);
    PASS();
}

/* `$` is not special: it is a legal identifier character in Java and JS/TS
 * (`user$` streams, `Foo$` helper classes), so a class `Foo$` next to `Foo` is
 * an ordinary sibling there, and only the Scala object fence (`#object`)
 * makes `Foo.m` read as a companion member. With both registered from a Java
 * or a TypeScript file, `Foo.m` resolves exactly as it does on a registry
 * without any companion rule: import_map, same_module and the qualified tail
 * never reach the `$` owner's member, and the receiver chain does not admit it
 * as a unique-name hit. */
TEST(resolve_java_ts_dollar_class_next_to_class_is_unchanged) {
    const CBMLanguage langs[] = {CBM_LANG_JAVA, CBM_LANG_TYPESCRIPT};
    for (size_t li = 0; li < sizeof(langs) / sizeof(langs[0]); li++) {
        CBMLanguage lang = langs[li];
        cbm_registry_t *r = cbm_registry_new();
        cbm_registry_add_lang(r, "Foo", "proj.a.Foo", "Class", lang, false);
        cbm_registry_add_lang(r, "Foo$", "proj.a.Foo$", "Class", lang, false);
        cbm_registry_add_lang(r, "m", "proj.a.Foo$.m", "Method", lang, false);
        cbm_registry_add_lang(r, "m", "proj.b.Bar.m", "Method", CBM_LANG_JAVA, false);

        const char *keys[] = {"Foo"};
        const char *vals[] = {"proj.a.Foo"};
        /* Without companion rules the import path gives up and the bare-name
         * scorer picks the import-nearest candidate at suffix_match confidence;
         * that verdict must stay exactly as it is. */
        cbm_resolution_t res = cbm_registry_resolve(r, "Foo.m", "proj.app.Main", keys, vals, 1);
        ASSERT_STR_EQ(res.strategy, "suffix_match");
        ASSERT_STR_EQ(res.qualified_name, "proj.a.Foo$.m");

        res = cbm_registry_resolve(r, "Foo.m", "proj.a", NULL, NULL, 0);
        ASSERT_NULL(res.strategy);

        res = cbm_registry_resolve(r, "Foo.m", "proj.elsewhere.X", NULL, NULL, 0);
        ASSERT_NULL(res.strategy);
        cbm_registry_free(r);

        /* Unique candidate: the receiver chain `Foo` must not be read as the
         * ancestor `Foo$`. */
        r = cbm_registry_new();
        cbm_registry_add_lang(r, "Foo", "proj.a.Foo", "Class", lang, false);
        cbm_registry_add_lang(r, "Foo$", "proj.a.Foo$", "Class", lang, false);
        cbm_registry_add_lang(r, "m", "proj.a.Foo$.m", "Method", lang, false);
        res = cbm_registry_resolve(r, "Foo.m", "proj.elsewhere.X", NULL, NULL, 0);
        ASSERT_NULL(res.strategy);
        cbm_registry_free(r);
    }
    PASS();
}

TEST(swift_overload_labels_defaults_and_trailing_closure) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *qns[] = {
        "proj.Service.work(flag:Bool)",
        "proj.Service.work(name:String)",
        "proj.Service.work(name:Int)",
        "proj.Other.work(name:String)",
        "proj.Service.send(value:Int,completion:()=>Void)",
        "proj.Service.configure(a:Int,b:Int,c:Int)",
        "proj.Service.consume(values:[()=>Void])",
        "proj.Service.consume(completion:()=>Void)",
        "proj.Service.accept(value:Pair<()=>Void,Int>)",
        "proj.Service.perform(completion:(()=>Void)?)",
        "proj.Service.perform(completion:((Int)=>Void))",
        "proj.Service.perform(completion:(()=>Void,Int))",
        "proj.Service.perform(completion:(()=>Result<Int,Error>)?)",
        "proj.Service.collect(_:Int~)",
        "proj.Service.named(name:Int~)",
        "proj.Service.run(completion:()=>Void,flag:Bool)",
        "proj.Service.batch(completions:(()=>Void)~)",
        "proj.Service.sheet(onDismiss:(()=>Void)?,content:()=>Void)",
        "proj.Service.combine(callbacks:(()=>Void)~,completion:()=>Void)",
        "proj.Service.repeated(x:Int,x:Int)",
        "proj.Service.repeated(x:String,x:String)",
        "proj.Service.unlabeled(_:Int,_:Int)",
    };
    const char *names[] = {"work",    "work",     "work",     "work",     "send",    "configure",
                           "consume", "consume",  "accept",   "perform",  "perform", "perform",
                           "perform", "collect",  "named",    "run",      "batch",   "sheet",
                           "combine", "repeated", "repeated", "unlabeled"};
    const uint8_t counts[] = {1, 1, 1, 1, 2, 3, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 2, 2, 2, 2, 2};
    for (int i = 0; i < 22; i++) {
        cbm_registry_add(r, names[i], qns[i], "Method", false);
        uint64_t defaults = (i == 5 || i == 15)  ? UINT64_C(1) << 1
                            : i == 17 || i >= 19 ? UINT64_C(1)
                                                 : 0;
        cbm_registry_set_swift_signature(r, qns[i], defaults, counts[i], NULL);
    }

    const char *out[8] = {0};
    const char *generic_qns[] = {"proj.Service.constrained<T;where T==()=>Void>(_:T)",
                                 "proj.Service.constrained<T>(_:T)async"};
    for (int i = 0; i < 2; i++) {
        cbm_registry_add(r, "constrained", generic_qns[i], "Method", false);
        cbm_registry_set_swift_signature(r, generic_qns[i], 0, 1, NULL);
    }
    CBMCallArg generic_arg = {0};
    CBMCall generic_call = {
        .callee_name = "Service.constrained", .args = &generic_arg, .arg_count = 1};
    ASSERT_EQ(cbm_registry_swift_candidates(r, &generic_call, "proj.Caller", NULL, 0, out, 8), 2);
    const char *nested = "proj.Service.nested<T,U;where T==Box<[Int]>,U==()=>Void>(_:T)=>Int";
    cbm_registry_add(r, "nested", nested, "Method", false);
    cbm_registry_set_swift_signature(r, nested, 0, 1, NULL);
    generic_call.callee_name = "Service.nested";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &generic_call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], nested);
    const char *returns[] = {"proj.Service.pick()=>Int",
                             "proj.Service.pick()async=>(A/Item)=>B/Item"};
    for (int i = 0; i < 2; i++) {
        cbm_registry_add(r, "pick", returns[i], "Method", false);
        cbm_registry_set_swift_signature(r, returns[i], 0, 0, NULL);
    }
    CBMCall returned = {.callee_name = "Service.pick"};
    ASSERT_EQ(cbm_registry_swift_candidates(r, &returned, "proj.Caller", NULL, 0, out, 8), 2);
    const char *malformed[] = {"proj.Service.bad()=>", "proj.Service.bad()=>[Int",
                               "proj.Service.bad()=>Int)"};
    for (int i = 0; i < 3; i++) {
        cbm_registry_add(r, "bad", malformed[i], "Method", false);
        cbm_registry_set_swift_signature(r, malformed[i], 0, 0, NULL);
    }
    returned.callee_name = "Service.bad";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &returned, "proj.Caller", NULL, 0, out, 8), -1);
    const char *operators[] = {"<", ">"};
    for (int i = 0; i < 2; i++) {
        char qn[128];
        snprintf(qn, sizeof(qn), "proj.Service.%s(_:A,_:A)=>Bool", operators[i]);
        cbm_registry_add(r, operators[i], qn, "Method", false);
        cbm_registry_set_swift_signature(r, qn, 0, 2, NULL);
        CBMCallArg operands[2] = {{0}};
        CBMCall operation = {.callee_name = operators[i], .args = operands, .arg_count = 2};
        ASSERT_EQ(cbm_registry_swift_candidates(r, &operation, "proj.Caller", NULL, 0, out, 8), 1);
        ASSERT_STR_EQ(out[0], qn);
    }
    CBMCallArg args[3] = {{.keyword = "name"}};
    CBMCall call = {.callee_name = "Service.work", .args = args, .arg_count = 1};
    int n = cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8);
    ASSERT_EQ(n, 2); /* type is unknown: keep both compatible overloads */
    ASSERT_TRUE((strcmp(out[0], qns[1]) == 0 && strcmp(out[1], qns[2]) == 0) ||
                (strcmp(out[0], qns[2]) == 0 && strcmp(out[1], qns[1]) == 0));

    args[0].keyword = "flag";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[0]);

    args[1].keyword = "unexpected";
    call.arg_count = 2;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    call.arg_count = 0;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    call.arg_count = 1;
    call.has_trailing_closure = true;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    call.has_trailing_closure = false;

    args[1].keyword = NULL;
    args[0].keyword = "missing";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);

    args[0].keyword = "a";
    args[1].keyword = "c";
    call.callee_name = "configure";
    call.arg_count = 2;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[5]);

    /* The first default must remain skippable even when its label matches
     * the argument needed by the following required parameter. */
    call.callee_name = "Service.repeated";
    call.arg_count = 1;
    args[0].keyword = "x";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 2);
    call.arg_count = 2;
    args[1].keyword = "x";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 2);
    call.arg_count = 0;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    call.arg_count = 1;
    args[0].keyword = "wrong";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    call.callee_name = "Service.unlabeled";
    args[0].keyword = NULL;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[21]);

    args[0].keyword = "value";
    call.callee_name = "send";
    call.arg_count = 1;
    call.has_trailing_closure = true;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[4]);
    call.callee_name = "Service.consume";
    call.arg_count = 0;
    call.has_trailing_closure = true;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[7]);
    call.callee_name = "Service.accept";
    call.arg_count = 1;
    call.has_trailing_closure = false;
    args[0].keyword = "value";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[8]);
    call.callee_name = "Service.perform";
    call.arg_count = 0;
    call.has_trailing_closure = true;
    n = cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8);
    ASSERT_EQ(n, 3); /* wrappers transparent; tuple must not match */
    bool has_optional = false, has_grouped = false, has_generic_result = false;
    for (int i = 0; i < n; i++) {
        has_optional |= strcmp(out[i], qns[9]) == 0;
        has_grouped |= strcmp(out[i], qns[10]) == 0;
        has_generic_result |= strcmp(out[i], qns[12]) == 0;
    }
    ASSERT_TRUE(has_optional && has_grouped && has_generic_result);

    call.callee_name = "run";
    call.arg_count = 0;
    call.has_trailing_closure = true;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[15]); /* trailing closure before defaulted parameter */
    call.callee_name = "batch";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[16]); /* variadic closure accepts trailing closure */
    call.arg_count = 1;
    args[0].keyword = "completions";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[16]); /* explicit and trailing variadic closures */
    call.arg_count = 0;

    call.callee_name = "sheet";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[17]); /* skip default closure for required trailing closure */
    call.callee_name = "combine";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    ASSERT_STR_EQ(out[0], qns[18]); /* skip variadic closures for required trailing closure */
    call.has_trailing_closure = false;
    args[1].keyword = NULL;
    call.callee_name = "collect";
    call.arg_count = 0;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    args[0].keyword = NULL;
    call.arg_count = 2;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    call.arg_count = 3;
    args[2].keyword = NULL;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    args[0].keyword = "name";
    call.callee_name = "named";
    call.arg_count = 1;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    args[1].keyword = NULL;
    call.arg_count = 2;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), 1);
    args[0].keyword = "other";
    call.arg_count = 1;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    args[0].keyword = "name";
    args[1].keyword = "name";
    call.arg_count = 2;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 8), -1);
    cbm_registry_free(r);
    PASS();
}

TEST(swift_manifest_root_targets_respect_nested_package_boundaries) {
    char *root = th_mktempdir("cbm_swift_root_targets");
    ASSERT_NOT_NULL(root);
    ASSERT_EQ(th_write_file(TH_PATH(root, "Package.swift"),
                            "let package = Package(name: \"Product\", targets: ["
                            ".target(name: \"Core\", path: \".\")])\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(root, "Nested/Package.swift"),
                            "let package = Package(name: \"Nested\", targets: ["
                            ".target(name: \"Core\", path: \".\")])\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(root, "Unknown/Package.swift"),
                            "let package = Package(name: \"Unknown\", targets: ["
                            ".target(name: \"Computed\", path: computed)])\n"),
              0);
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *graph = cbm_gbuf_new("proj", root);
    ASSERT_NOT_NULL(r);
    ASSERT_NOT_NULL(graph);
    const char *qns[] = {"proj.Root.Type.Service", "proj.Root.Ext.Service",
                         "proj.Nested.Type.Service", "proj.Nested.Ext.Service",
                         "proj.Unknown.Ext.Service"};
    const char *files[] = {"Core/Types.swift", "Extra/Extensions.swift", "Nested/Core/Types.swift",
                           "Nested/Extra/Extensions.swift", "Unknown/Extra/Extensions.swift"};
    const char *methods[] = {"proj.Root.Ext.Service.run()", "proj.Nested.Ext.Service.run()",
                             "proj.Unknown.Ext.Service.run()"};
    for (int i = 0; i < 5; i++) {
        cbm_registry_add(r, "Service", qns[i], "Class", false);
        ASSERT_GT(cbm_gbuf_upsert_node(graph, "Class", "Service", qns[i], files[i], 1, 3,
                                       i == 0 || i == 2 ? "{\"swift_type_path\":\"Service\"}"
                                                        : "{\"swift_extension\":\"Service\"}"),
                  0);
    }
    for (int i = 0; i < 3; i++) {
        cbm_registry_add(r, "run", methods[i], "Method", false);
        cbm_registry_set_swift_signature(r, methods[i], 0, 0, "()");
    }
    cbm_registry_build_swift_owners(r, graph, root, NULL, 0);
    CBMCall call = {.callee_name = "Service.run"};
    const char *out[4] = {0};
    ASSERT_EQ(cbm_registry_swift_candidates_in_file(r, &call, NULL, graph, "proj.Root.Type", NULL,
                                                    0, out, 4),
              1);
    ASSERT_STR_EQ(out[0], methods[0]);
    ASSERT_EQ(cbm_registry_swift_candidates_in_file(r, &call, NULL, graph, "proj.Nested.Type", NULL,
                                                    0, out, 4),
              1);
    ASSERT_STR_EQ(out[0], methods[1]);
    ASSERT_EQ(th_write_file(TH_PATH(root, "Package.swift"),
                            "let package = Package(name: \"Product\", targets: ["
                            ".target(name: \"Core\", path: \".\"),"
                            ".target(name: \"Other\", path: \".\")])\n"),
              0);
    cbm_registry_build_swift_owners(r, graph, root, NULL, 0);
    ASSERT_EQ(cbm_registry_swift_candidates_in_file(r, &call, NULL, graph, "proj.Root.Type", NULL,
                                                    0, out, 4),
              -1);
    cbm_registry_free(r);
    cbm_gbuf_free(graph);
    ASSERT_EQ(th_rmtree(root), 0);
    PASS();
}

TEST(swift_receiver_resolution_is_independent_of_registration_order) {
    const char *alpha = "proj.alpha.Service.work(flag:Bool)";
    const char *beta = "proj.beta.Service.work(flag:Bool)";
    CBMCallArg arg = {.keyword = "flag"};
    CBMCall call = {.callee_name = "Service.work", .args = &arg, .arg_count = 1};
    for (int reverse = 0; reverse < 2; reverse++) {
        cbm_registry_t *r = cbm_registry_new();
        ASSERT_NOT_NULL(r);
        cbm_registry_add(r, "Service", "proj.alpha.Service", "Class", false);
        cbm_registry_add(r, "Service", "proj.beta.Service", "Class", false);
        const char *first = reverse ? beta : alpha;
        const char *second = reverse ? alpha : beta;
        cbm_registry_add(r, "work", first, "Method", false);
        cbm_registry_add(r, "work", second, "Method", false);
        cbm_registry_set_swift_signature(r, first, 0, 1, NULL);
        cbm_registry_set_swift_signature(r, second, 0, 1, NULL);

        const char *out[4] = {0};
        ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.alpha.Caller", NULL, 0, out, 4), 1);
        ASSERT_STR_EQ(out[0], alpha);
        cbm_registry_free(r);
    }
    PASS();
}

/* Two trailing closures bind positionally: the first (unlabelled) to the
 * first free closure parameter, later ones by their exact label (#2061).
 * `handle { } onError: { }` can only be the two-closure overload; a wrong
 * second label matches neither overload. */
TEST(swift_multiple_trailing_closures_match_labels) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *one_qn = "proj.Service.handle(completion:()=>Void)";
    const char *two_qn = "proj.Service.handle(completion:()=>Void,onError:()=>Void)";
    cbm_registry_add(r, "handle", one_qn, "Method", false);
    cbm_registry_add(r, "handle", two_qn, "Method", false);
    cbm_registry_set_swift_signature(r, one_qn, 0, 1, NULL);
    cbm_registry_set_swift_signature(r, two_qn, 0, 2, NULL);

    const char *good[2] = {NULL, "onError"};
    CBMCall call = {.callee_name = "Service.handle",
                    .has_trailing_closure = true,
                    .trailing_closure_count = 2,
                    .trailing_closure_labels = good};
    const char *out[4] = {0};
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], two_qn);

    /* A second closure whose label matches no parameter matches nothing. */
    const char *bad[2] = {NULL, "unknown"};
    call.trailing_closure_labels = bad;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);

    /* Two closures cannot fit the one-closure overload even with no labels. */
    const char *anon[2] = {NULL, NULL};
    call.trailing_closure_labels = anon;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);

    call.trailing_closure_count = 1;
    call.trailing_closure_truncated = true;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);
    call.trailing_closure_count = 2;
    call.trailing_closure_truncated = false;

    /* A later label satisfies its required closure, so the first unlabelled
     * closure can skip an earlier defaulted closure and bind the required one. */
    const char *delayed_qn =
        "proj.Service.delayed(onDismiss:(()=>Void)?,content:()=>Void,onError:(()=>Void)?)";
    cbm_registry_add(r, "delayed", delayed_qn, "Method", false);
    cbm_registry_set_swift_signature(r, delayed_qn, (UINT64_C(1) << 0) | (UINT64_C(1) << 2), 3,
                                     NULL);
    call.callee_name = "Service.delayed";
    call.trailing_closure_labels = good;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], delayed_qn);

    cbm_registry_free(r);
    PASS();
}

/* Repeated external labels must stop the default-skip lookahead at the
 * next trailing label, even if a still later closure has the same label. */
TEST(swift_repeated_labels_skip_default_before_next_trailing_label) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *qn = "proj.Service.repeated(a:()=>Void,b:()=>Void,a:()=>Void,b:()=>Void)";
    cbm_registry_add(r, "repeated", qn, "Method", false);
    cbm_registry_set_swift_signature(r, qn, (UINT64_C(1) << 0) | (UINT64_C(1) << 3), 4, NULL);
    const char *labels[3] = {NULL, "a", "b"};
    CBMCall call = {.callee_name = "Service.repeated",
                    .has_trailing_closure = true,
                    .trailing_closure_count = 3,
                    .trailing_closure_labels = labels};
    const char *out[4] = {0};
    /* Parameter 1 is required before the next label at parameter 2, so
     * parameter 0 uses its default and the closures bind parameters 1-3. */
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], qn);
    cbm_registry_free(r);
    PASS();
}

TEST(swift_repeated_labels_do_not_skip_default_past_next_trailing_label) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *qn = "proj.Service.repeated(a:()=>Void,b:()=>Void,a:()=>Void,b:()=>Void)";
    cbm_registry_add(r, "repeated", qn, "Method", false);
    cbm_registry_set_swift_signature(r, qn, (UINT64_C(1) << 0) | (UINT64_C(1) << 1), 4, NULL);
    const char *labels[2] = {NULL, "b"};
    CBMCall call = {.callee_name = "Service.repeated",
                    .has_trailing_closure = true,
                    .trailing_closure_count = 2,
                    .trailing_closure_labels = labels};
    const char *out[4] = {0};
    /* The next label matches parameter 1 immediately. The first closure
     * binds parameter 0, leaving required parameters 2 and 3 unsupplied. */
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);
    cbm_registry_free(r);
    PASS();
}

/* A variadic closure parameter already skipped by the parenthesized
 * flag argument cannot consume an earlier trailing closure. */
TEST(swift_variadic_trailing_closures_do_not_precede_parenthesized_argument) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *qn = "proj.Service.f(callbacks:(()=>Void)~,flag:Bool,done:()=>Void)";
    cbm_registry_add(r, "f", qn, "Method", false);
    cbm_registry_set_swift_signature(r, qn, UINT64_C(1) << 1, 3, NULL);
    CBMCallArg arg = {.keyword = "flag"};
    const char *labels[2] = {NULL, "done"};
    CBMCall call = {.callee_name = "Service.f",
                    .args = &arg,
                    .arg_count = 1,
                    .has_trailing_closure = true,
                    .trailing_closure_count = 2,
                    .trailing_closure_labels = labels};
    const char *out[4] = {0};
    /* f(flag: true) { } done: { } cannot fill callbacks after flag was
     * supplied. Only the done parameter remains for two trailing closures. */
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);
    cbm_registry_free(r);
    PASS();
}

TEST(swift_overloaded_bucket_fails_closed) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Service", "proj.Service", "Class", false);
    const char *first_qn = "proj.Service.work(flag:Bool)";
    cbm_registry_add(r, "work", first_qn, "Method", false);
    cbm_registry_set_swift_signature(r, first_qn, 0, 1, NULL);
    const char *other = "proj.Other.work(flag:Bool)";
    cbm_registry_add(r, "work", other, "Method", false);
    cbm_registry_set_swift_signature(r, other, 0, 1, NULL);
    char qns[256][64];
    for (int i = 1; i < 256; i++) {
        snprintf(qns[i], sizeof(qns[i]), "proj.Other%d.work(flag:Bool)", i);
        cbm_registry_add(r, "work", qns[i], "Method", false);
        cbm_registry_set_swift_signature(r, qns[i], 0, 1, NULL);
    }
    CBMCall call = {.callee_name = "Service.work"};
    const char *out[4] = {0};
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), -1);
    CBMCallArg arg = {.keyword = "flag"};
    call.args = &arg;
    call.arg_count = 1;
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Caller", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], first_qn);
    call.callee_name = "work";
    ASSERT_EQ(cbm_registry_swift_candidates(r, &call, "proj.Service", NULL, 0, out, 4), 1);
    ASSERT_STR_EQ(out[0], first_qn);
    cbm_registry_free(r);
    PASS();
}

/* Python package scope is an explicit resolver input, not a property inferred
 * from a QN shared by other languages. Keep these fixtures separate from the
 * raw public-API tests above. */
static bool registry_scope_match(cbm_resolution_t result, const char *qn, const char *strategy) {
    return qn && strategy && result.qualified_name && result.strategy &&
           strcmp(result.qualified_name, qn) == 0 && strcmp(result.strategy, strategy) == 0 &&
           result.candidate_count == 1;
}

TEST(python_symbol_scope_len_preserves_file_identity) {
    const char *inputs[] = {"proj.pkg.__init__",
                            "proj.__init__",
                            "proj.pkg.__init__.__init__",
                            "proj.pkg.mod",
                            "proj.pkg.x__init__",
                            "__init__",
                            ".__init__",
                            "proj.pkg.index",
                            "",
                            NULL};
    const char *scopes[] = {"proj.pkg",
                            "proj",
                            "proj.pkg.__init__",
                            "proj.pkg.mod",
                            "proj.pkg.x__init__",
                            "__init__",
                            ".__init__",
                            "proj.pkg.index",
                            "",
                            ""};
    bool lengths = true;
    for (size_t i = 0; i < sizeof(inputs) / sizeof(inputs[0]); i++) {
        lengths = cbm_fqn_symbol_scope_len(inputs[i]) == strlen(scopes[i]) && lengths;
    }
    char *module = cbm_pipeline_fqn_module("proj", "pkg/__init__.py");
    char *symbol = cbm_pipeline_fqn_compute("proj", "pkg/__init__.py", "Field");
    bool identities = module && symbol && strcmp(module, "proj.pkg.__init__") == 0 &&
                      strcmp(symbol, "proj.pkg.Field") == 0 &&
                      cbm_fqn_symbol_scope_len(module) == strlen("proj.pkg");
    free(module);
    free(symbol);
    ASSERT_TRUE(lengths && identities);
    PASS();
}

TEST(registry_python_package_scope_is_explicit) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Field", "proj.forms.fields.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.db.fields.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.db.fields.__init__.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.db.plain.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.db.index.Field", "Class", false);
    const char *keys[] = {"forms"};
    const char *vals[] = {"proj.forms"};
    const char *module = "proj.db.fields.__init__";
    bool seeded = cbm_registry_size(r) == 5;
    cbm_resolution_t package =
        cbm_registry_resolve_lang(r, "Field", module, keys, vals, 1, CBM_LANG_PYTHON);
    bool python = registry_scope_match(package, "proj.db.fields.Field", "same_module");
    cbm_resolution_t plain =
        cbm_registry_resolve_lang(r, "Field", "proj.db.plain", keys, vals, 1, CBM_LANG_PYTHON);
    bool normal = registry_scope_match(plain, "proj.db.plain.Field", "same_module");
    cbm_resolution_t raw = cbm_registry_resolve(r, "Field", module, keys, vals, 1);
    bool preserved = registry_scope_match(raw, "proj.db.fields.__init__.Field", "same_module");
    const CBMLanguage raw_languages[] = {CBM_LANG_JAVA, CBM_LANG_GO, CBM_LANG_JAVASCRIPT,
                                         (CBMLanguage)-1, CBM_LANG_COUNT};
    for (size_t i = 0; i < sizeof(raw_languages) / sizeof(raw_languages[0]); i++) {
        cbm_resolution_t result =
            cbm_registry_resolve_lang(r, "Field", module, keys, vals, 1, raw_languages[i]);
        preserved = registry_scope_match(result, raw.qualified_name, "same_module") &&
                    result.confidence == raw.confidence && preserved;
    }
    cbm_resolution_t index =
        cbm_registry_resolve_lang(r, "Field", "proj.db.index", keys, vals, 1, CBM_LANG_JAVASCRIPT);
    bool index_raw = registry_scope_match(index, "proj.db.index.Field", "same_module");
    cbm_registry_free(r);
    ASSERT_TRUE(seeded && python && normal && preserved && index_raw);
    PASS();
}

TEST(registry_python_scope_keeps_import_precedence_and_raw_scoring) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Field", "proj.vendor.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.pkg.Field", "Class", false);
    cbm_registry_add(r, "Field", "proj.pkg.__init__.Field", "Class", false);
    cbm_registry_add(r, "choose", "proj.pkg.__init__.child.choose", "Function", false);
    cbm_registry_add(r, "choose", "proj.pkg.peer.choose", "Function", false);
    const char *keys[] = {"Field"};
    const char *vals[] = {"proj.vendor.Field"};
    bool seeded = cbm_registry_size(r) == 5;
    cbm_resolution_t imported =
        cbm_registry_resolve_lang(r, "Field", "proj.pkg.__init__", keys, vals, 1, CBM_LANG_PYTHON);
    bool precedence = registry_scope_match(imported, "proj.vendor.Field", "import_map");
    cbm_resolution_t raw = cbm_registry_resolve(r, "choose", "proj.pkg.__init__", NULL, NULL, 0);
    cbm_resolution_t python =
        cbm_registry_resolve_lang(r, "choose", "proj.pkg.__init__", NULL, NULL, 0, CBM_LANG_PYTHON);
    bool scoring =
        raw.qualified_name && python.qualified_name && raw.strategy && python.strategy &&
        strcmp(raw.qualified_name, "proj.pkg.__init__.child.choose") == 0 &&
        strcmp(python.qualified_name, raw.qualified_name) == 0 &&
        strcmp(raw.strategy, "suffix_match") == 0 && strcmp(python.strategy, raw.strategy) == 0 &&
        python.confidence == raw.confidence && python.candidate_count == raw.candidate_count;
    cbm_registry_free(r);
    ASSERT_TRUE(seeded && precedence && scoring);
    PASS();
}

TEST(registry_python_scope_cache_modes_and_raw_lineage) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add(r, "Entry", "proj.pkg.Entry", "Function", false);
    cbm_registry_add(r, "Entry", "proj.pkg.__init__.Entry", "Function", false);
    cbm_registry_add(r, "Reject", "proj.pkg.Reject", "Table", false);
    cbm_registry_add(r, "Reject", "proj.pkg.__init__.Reject", "Function", false);
    cbm_registry_add(r, "Accept", "proj.pkg.Accept", "Function", false);
    cbm_registry_add(r, "Accept", "proj.pkg.__init__.Accept", "Table", false);
    cbm_registry_add(r, "Relation", "proj.pkg.Relation", "View", false);
    cbm_registry_add(r, "Relation", "proj.pkg.__init__.Relation", "Table", false);
    bool seeded = cbm_registry_size(r) == 8;
    bool correct = true;
    /* Each cache lifetime has one fixed module/import map. Alternate modes in
     * both starting orders; repeated same-mode requests also exercise hits. */
    for (int first_python = 0; first_python < 2; first_python++) {
        cbm_registry_resolve_cache_begin(8);
        for (int turn = 0; turn < 16; turn++) {
            bool python = ((turn / 2 + first_python) % 2) != 0;
            const char *names[] = {"Entry", "Reject", "Accept", "Relation", "Missing"};
            for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
                cbm_resolution_t result =
                    python ? cbm_registry_resolve_lang(r, names[i], "proj.pkg.__init__", NULL, NULL,
                                                       0, CBM_LANG_PYTHON)
                           : cbm_registry_resolve(r, names[i], "proj.pkg.__init__", NULL, NULL, 0);
                const char *expected = NULL;
                if (i == 0) {
                    expected = python ? "proj.pkg.Entry" : "proj.pkg.__init__.Entry";
                } else if (i == 1 && !python) {
                    expected = "proj.pkg.__init__.Reject";
                } else if (i == 2 && python) {
                    expected = "proj.pkg.Accept";
                }
                correct =
                    (expected ? registry_scope_match(result, expected, "same_module")
                              : result.qualified_name == NULL && result.candidate_count == 0) &&
                    correct;
            }
            /* The cached relation veto must never poison the uncached SQL API,
             * nor may the SQL result bypass the next default cached veto. */
            cbm_resolution_t lineage =
                cbm_registry_resolve_lineage(r, "Relation", "proj.pkg.__init__", NULL, NULL, 0);
            correct = registry_scope_match(lineage, "proj.pkg.__init__.Relation", "same_module") &&
                      correct;
            cbm_resolution_t veto = cbm_registry_resolve_lang(r, "Relation", "proj.pkg.__init__",
                                                              NULL, NULL, 0, CBM_LANG_PYTHON);
            correct = veto.qualified_name == NULL && veto.candidate_count == 0 && correct;
        }
        cbm_registry_resolve_cache_end();
    }
    cbm_registry_free(r);
    ASSERT_TRUE(seeded && correct);
    PASS();
}

static const char *registry_scope_canonical(cbm_registry_t *r, const char *name, const char *qn) {
    const char **candidates = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, name, &candidates, &count);
    for (int i = 0; i < count; i++) {
        if (strcmp(candidates[i], qn) == 0) {
            return candidates[i];
        }
    }
    return NULL;
}

TEST(registry_python_scope_complete_candidate_boundaries) {
    const size_t lengths[] = {511, 512, 513, 1536};
    bool complete = true;
    for (size_t i = 0; i < sizeof(lengths) / sizeof(lengths[0]); i++) {
        cbm_registry_t *r = cbm_registry_new();
        if (!r) {
            complete = false;
            break;
        }
        char scope[2048];
        char module[2048];
        char target[2048];
        const char *name = "LongTarget";
        size_t scope_len = lengths[i] - strlen(name) - 1;
        memcpy(scope, "proj.", 5);
        memset(scope + 5, 'a', scope_len - 5);
        scope[scope_len] = '\0';
        int mn = snprintf(module, sizeof(module), "%s.__init__", scope);
        int tn = snprintf(target, sizeof(target), "%s.%s", scope, name);
        bool shape = mn > 0 && (size_t)mn < sizeof(module) && tn > 0 && (size_t)tn == lengths[i] &&
                     (size_t)tn < sizeof(target);
        cbm_registry_add(r, name, target, "Function", false);
        if (lengths[i] > 511) {
            char truncated[512];
            memcpy(truncated, target, sizeof(truncated) - 1);
            truncated[sizeof(truncated) - 1] = '\0';
            cbm_registry_add(r, "truncated_decoy", truncated, "Function", false);
        }
        const char *canonical = registry_scope_canonical(r, name, target);
        cbm_resolution_t python =
            cbm_registry_resolve_lang(r, name, module, NULL, NULL, 0, CBM_LANG_PYTHON);
        cbm_resolution_t normal = cbm_registry_resolve(r, name, scope, NULL, NULL, 0);
        complete = shape && canonical && python.qualified_name == canonical &&
                   normal.qualified_name == canonical &&
                   registry_scope_match(python, target, "same_module") &&
                   registry_scope_match(normal, target, "same_module") && complete;
        cbm_registry_free(r);
    }
    ASSERT_TRUE(complete);
    PASS();
}

TEST(registry_python_scope_qualified_terminal_bucket_uncapped) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    /* The exact targets are inserted after the heuristic limit. A long exact
     * comparison must use the canonical terminal bucket, not "Owner.perform"
     * as the bucket key, and must not stop at 256 candidates. */
    bool shape = true;
    for (int i = 0; i < 300; i++) {
        char qn[80];
        int n = snprintf(qn, sizeof(qn), "proj.noise%d.perform", i);
        shape = n > 0 && (size_t)n < sizeof(qn) && shape;
        cbm_registry_add(r, "perform", qn, "Method", false);
    }
    char scope[1024];
    memcpy(scope, "proj.", 5);
    memset(scope + 5, 'b', 900);
    scope[905] = '\0';
    char module[1024];
    int mn = snprintf(module, sizeof(module), "%s.__init__", scope);
    shape = mn > 0 && (size_t)mn < sizeof(module) && shape;
    const char *names[] = {"Owner.perform", "Owner::perform"};
    bool resolved = true;
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
        char target[1024];
        char prefixed[80];
        int tn = snprintf(target, sizeof(target), "%s.%s", scope, names[i]);
        int pn = snprintf(prefixed, sizeof(prefixed), "receiver.%s", names[i]);
        shape = tn > 0 && (size_t)tn < sizeof(target) && pn > 0 && (size_t)pn < sizeof(prefixed) &&
                shape;
        cbm_registry_add(r, "perform", target, "Method", false);
        const char *canonical = registry_scope_canonical(r, "perform", target);
        cbm_resolution_t direct =
            cbm_registry_resolve_lang(r, names[i], module, NULL, NULL, 0, CBM_LANG_PYTHON);
        cbm_resolution_t suffix =
            cbm_registry_resolve_lang(r, prefixed, module, NULL, NULL, 0, CBM_LANG_PYTHON);
        resolved = canonical && direct.qualified_name == canonical &&
                   suffix.qualified_name == canonical &&
                   registry_scope_match(direct, target, "same_module") &&
                   registry_scope_match(suffix, target, "same_module") && resolved;
    }
    bool seeded = cbm_registry_size(r) == 302;
    cbm_registry_free(r);
    ASSERT_TRUE(shape && seeded && resolved);
    PASS();
}

/* #1548: a Python def or class declared in a function body is a local of it.
 * It is registered for exact lookups but kept out of the short-name index, so
 * no weak strategy offers it to a caller elsewhere. A class nested in a class
 * (proj.m.Outer.Inner) is an attribute, not a local, and stays nameable; so
 * does the same QN shape from another language. */
TEST(registry_python_function_local_is_exact_only_issue1548) {
    cbm_registry_t *r = cbm_registry_new();
    const size_t web = strlen("proj.web"); /* symbol prefix of web.py */
    static const char *const defs[][3] = {
        {"create_app", "proj.web.create_app", "Function"},
        {"index", "proj.web.create_app.index", "Function"},
        {"Settings", "proj.web.create_app.Settings", "Class"},
        {"value", "proj.web.create_app.Settings.value", "Method"},
        {"Outer", "proj.web.Outer", "Class"},
        {"Inner", "proj.web.Outer.Inner", "Class"},
    };
    for (size_t i = 0; i < sizeof(defs) / sizeof(defs[0]); i++) {
        cbm_registry_add_lang_in_module(r, defs[i][0], defs[i][1], defs[i][2], CBM_LANG_PYTHON, web,
                                        false);
    }
    cbm_registry_add_lang_in_module(r, "f", "proj.ts.f", "Function", CBM_LANG_TYPESCRIPT,
                                    strlen("proj.ts"), false);
    cbm_registry_add_lang_in_module(r, "g", "proj.ts.f.g", "Function", CBM_LANG_TYPESCRIPT,
                                    strlen("proj.ts"), false);

    static const char *const local[] = {"proj.web.create_app.index", "proj.web.create_app.Settings",
                                        "proj.web.create_app.Settings.value"};
    for (int i = 0; i < 3; i++) {
        ASSERT_TRUE(cbm_registry_exists(r, local[i]));
        ASSERT_TRUE(cbm_registry_qn_is_function_local(r, local[i], web));
        const char *simple = strrchr(local[i], '.') + 1;
        const char **out = NULL;
        int count = -1;
        cbm_registry_find_by_name(r, simple, &out, &count);
        ASSERT_EQ(count, 0);
    }
    static const char *const nameable[][2] = {{"create_app", "proj.web.create_app"},
                                              {"Inner", "proj.web.Outer.Inner"},
                                              {"g", "proj.ts.f.g"}};
    for (int i = 0; i < 3; i++) {
        const char **out = NULL;
        int count = 0;
        cbm_registry_find_by_name(r, nameable[i][0], &out, &count);
        ASSERT_EQ(count, 1);
        ASSERT_STR_EQ(out[0], nameable[i][1]);
    }
    ASSERT_FALSE(cbm_registry_qn_is_function_local(r, "proj.web.Outer.Inner", web));
    /* No module prefix: no local detection. */
    ASSERT_FALSE(cbm_registry_qn_is_function_local(r, "proj.web.create_app.index", 0));
    /* A weak strategy cannot reach the local; before, index() anywhere in
     * the project resolved to it by unique_name. */
    cbm_resolution_t res = cbm_registry_resolve(r, "index", "proj.other", NULL, NULL, 0);
    ASSERT_NULL(res.qualified_name);
    cbm_registry_free(r);
    PASS();
}

/* Python LEGB for bare names: the caller's own def first, then each enclosing
 * def outward; a class body is not a scope its methods see; the module is left
 * to the other strategies. A dotted callee is not a bare name. */
TEST(registry_resolve_lexical_walks_enclosing_defs_issue1548) {
    cbm_registry_t *r = cbm_registry_new();
    static const char *const defs[][3] = {
        {"Tree", "proj.m.Tree", "Class"},
        {"visit", "proj.m.Tree.visit", "Method"},
        {"visit", "proj.m.Tree.visit.visit", "Function"},
        {"helper", "proj.m.Tree.helper", "Method"},
        {"factory", "proj.m.factory", "Function"},
        {"helper", "proj.m.factory.helper", "Function"},
        {"Local", "proj.m.factory.Local", "Class"},
        {"run", "proj.m.factory.Local.run", "Method"},
        {"top", "proj.m.top", "Function"},
    };
    for (size_t i = 0; i < sizeof(defs) / sizeof(defs[0]); i++) {
        cbm_registry_add_lang_in_module(r, defs[i][0], defs[i][1], defs[i][2], CBM_LANG_PYTHON,
                                        strlen("proj.m"), false);
    }

    /* In method Tree.visit, `visit` is its nested def; so it is inside that
     * nested def (its own recursion). */
    cbm_resolution_t res = cbm_registry_resolve_lexical(r, "visit", "proj.m.Tree.visit", "proj.m");
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Tree.visit.visit");
    ASSERT_STR_EQ(res.strategy, "lexical_scope");
    res = cbm_registry_resolve_lexical(r, "visit", "proj.m.Tree.visit.visit", "proj.m");
    ASSERT_STR_EQ(res.qualified_name, "proj.m.Tree.visit.visit");
    /* The class body is skipped: Tree.helper is not a bare name in a method. */
    res = cbm_registry_resolve_lexical(r, "helper", "proj.m.Tree.visit.visit", "proj.m");
    ASSERT_NULL(res.qualified_name);
    /* A method of a local class sees the def enclosing its class. */
    res = cbm_registry_resolve_lexical(r, "helper", "proj.m.factory.Local.run", "proj.m");
    ASSERT_STR_EQ(res.qualified_name, "proj.m.factory.helper");
    res = cbm_registry_resolve_lexical(r, "Local", "proj.m.factory", "proj.m");
    ASSERT_STR_EQ(res.qualified_name, "proj.m.factory.Local");
    /* Module-level names and dotted callees are not this strategy's. */
    res = cbm_registry_resolve_lexical(r, "top", "proj.m.factory", "proj.m");
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve_lexical(r, "self.helper", "proj.m.factory", "proj.m");
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve_lexical(r, "helper", "proj.m", "proj.m");
    ASSERT_NULL(res.qualified_name);
    cbm_registry_free(r);
    PASS();
}

/* Name-strategy exclusion on the Python lexical walk, through the entry both
 * call resolvers use: a typed-only nested def is a miss, as if it were not defined,
 * and the walk goes on outward to the next enclosing def. The same def unmarked
 * is the lexical_scope answer. */
static cbm_registry_t *typed_only_lexical_defs(bool marked) {
    cbm_registry_t *r = cbm_registry_new();
    static const char *const defs[][3] = {
        {"factory", "proj.m.factory", "Function"},
        {"inner", "proj.m.factory.inner", "Function"},
        {"helper", "proj.m.factory.helper", "Function"},
    };
    for (size_t i = 0; i < sizeof(defs) / sizeof(defs[0]); i++) {
        cbm_registry_add_lang_in_module(r, defs[i][0], defs[i][1], defs[i][2], CBM_LANG_PYTHON,
                                        strlen("proj.m"), false);
    }
    if (marked) {
        cbm_registry_add_typed_only(r, "proj.m.factory.inner.helper", "Function", false);
    } else {
        cbm_registry_add_lang_in_module(r, "helper", "proj.m.factory.inner.helper", "Function",
                                        CBM_LANG_PYTHON, strlen("proj.m"), false);
    }
    return r;
}

TEST(typed_only_nested_def_is_no_lexical_scope_answer) {
    cbm_registry_t *plain = typed_only_lexical_defs(false);
    cbm_resolution_t res = cbm_registry_resolve_call_scoped(
        plain, "helper", "proj.m", NULL, NULL, 0, CBM_LANG_PYTHON, "proj.m.factory.inner", false);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.factory.inner.helper");
    ASSERT_STR_EQ(res.strategy, "lexical_scope");
    cbm_registry_free(plain);

    cbm_registry_t *marked = typed_only_lexical_defs(true);
    res = cbm_registry_resolve_call_scoped(marked, "helper", "proj.m", NULL, NULL, 0,
                                           CBM_LANG_PYTHON, "proj.m.factory.inner", false);
    ASSERT_STR_EQ(res.qualified_name, "proj.m.factory.helper");
    ASSERT_STR_EQ(res.strategy, "lexical_scope");
    cbm_registry_free(marked);
    PASS();
}

/* A package __init__.py function can share a submodule's QN: poetry's
 * layouts/__init__.py `def layout` is proj.pkg.layout, the QN prefix of every
 * symbol in layouts/layout.py. Bounded at its own file, class Layout and its
 * methods are no locals of that function, in either registration order (full
 * index: discovery order; incremental: node-id order), and the lexical walk of
 * a caller in layout.py never enters the __init__ function. */
TEST(registry_python_local_bound_at_own_file_issue1548) {
    const size_t init_prefix = strlen("proj.pkg");       /* pkg/__init__.py */
    const size_t mod_prefix = strlen("proj.pkg.layout"); /* pkg/layout.py */
    for (int order = 0; order < 2; order++) {
        cbm_registry_t *r = cbm_registry_new();
        if (order == 0) {
            cbm_registry_add_lang_in_module(r, "layout", "proj.pkg.layout", "Function",
                                            CBM_LANG_PYTHON, init_prefix, false);
        }
        cbm_registry_add_lang_in_module(r, "Layout", "proj.pkg.layout.Layout", "Class",
                                        CBM_LANG_PYTHON, mod_prefix, false);
        cbm_registry_add_lang_in_module(r, "create", "proj.pkg.layout.Layout.create", "Method",
                                        CBM_LANG_PYTHON, mod_prefix, false);
        cbm_registry_add_lang_in_module(r, "make", "proj.pkg.layout.make", "Function",
                                        CBM_LANG_PYTHON, mod_prefix, false);
        if (order == 1) {
            cbm_registry_add_lang_in_module(r, "layout", "proj.pkg.layout", "Function",
                                            CBM_LANG_PYTHON, init_prefix, false);
        }
        static const char *const nameable[][2] = {{"Layout", "proj.pkg.layout.Layout"},
                                                  {"create", "proj.pkg.layout.Layout.create"},
                                                  {"make", "proj.pkg.layout.make"}};
        for (size_t i = 0; i < sizeof(nameable) / sizeof(nameable[0]); i++) {
            const char **out = NULL;
            int count = 0;
            cbm_registry_find_by_name(r, nameable[i][0], &out, &count);
            ASSERT_EQ(count, 1);
            ASSERT_STR_EQ(out[0], nameable[i][1]);
            ASSERT_FALSE(cbm_registry_qn_is_function_local(r, nameable[i][1], mod_prefix));
        }
        /* `Layout()` in layout.py's make(): no lexical local; module strategies own it. */
        cbm_resolution_t res =
            cbm_registry_resolve_lexical(r, "Layout", "proj.pkg.layout.make", "proj.pkg.layout");
        ASSERT_NULL(res.qualified_name);
        cbm_registry_free(r);
    }
    PASS();
}

/* The prefix every def of a file carries, without allocating; the same as
 * cbm_pipeline_fqn_compute(project, path, name) minus ".name". */
TEST(fqn_symbol_prefix_len_matches_fqn_compute) {
    static const char *const paths[] = {"pkg/layout.py",   "pkg/__init__.py", "a.py",
                                        "deep/x/y/mod.py", "web/index.py",    "noext"};
    for (size_t i = 0; i < sizeof(paths) / sizeof(paths[0]); i++) {
        char *qn = cbm_pipeline_fqn_compute("proj", paths[i], "sym");
        ASSERT_NOT_NULL(qn);
        size_t want = strlen(qn) - strlen(".sym");
        free(qn);
        ASSERT_EQ(cbm_pipeline_fqn_symbol_prefix_len("proj", paths[i]), want);
    }
    ASSERT_EQ(cbm_pipeline_fqn_symbol_prefix_len("proj", "pkg/__init__.py"), strlen("proj.pkg"));
    ASSERT_EQ(cbm_pipeline_fqn_symbol_prefix_len(NULL, "a.py"), 0);
    PASS();
}

/* F# has no type-aware member resolution and every type member is a Method,
 * so a member call named like a member every .NET value has (`x.ToString()`
 * on an int), or like a standard collection, delegate or writer member
 * (`xs.Add 1`), is not bound to a project member by a short-name guess. Other
 * member names, and resolver-backed strategies, are untouched. */
TEST(registry_fsharp_dotnet_member_guess_suppressed) {
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "x.ToString", "suffix_match"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "dt.ToString", "unique_name"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "a.Equals", "unique_name"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "h.GetHashCode", "suffix_match"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "conn.Dispose", "suffix_match"));
    /* The standard collection, delegate and writer members too, on every weak
     * strategy the predicate knows (F# itself never runs field_type_hint). */
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "xs.Add", "suffix_match"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "m.Remove", "field_type_hint"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "s.GetEnumerator", "unique_name"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "handler.Invoke", "suffix_match"));
    ASSERT_TRUE(cbm_fsharp_suppress_dotnet_member(true, "w.Write", "unique_name"));
    /* Contains keeps its guess; a longer name is not the member it starts with. */
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "set.Contains", "unique_name"));
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "w.WriteLine", "suffix_match"));
    /* Not a standard member: a project method keeps its guess. */
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "ctx.GetLogger", "unique_name"));
    /* A bare call has no receiver: not a member call on a value. */
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "ToString", "unique_name"));
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "Add", "unique_name"));
    /* Only a guess is refused. */
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "x.ToString", "same_module"));
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(true, "xs.Add", "import_map"));
    /* Other languages are not asked. */
    ASSERT_FALSE(cbm_fsharp_suppress_dotnet_member(false, "x.ToString", "suffix_match"));
    PASS();
}

/* OCaml looks a bare name up in the module holding the caller, then in each
 * module around it, then at the top of the file, and only at bindings written
 * before the call. Two modules each define and call their own `g`, a nested
 * module has one too, and the file has a top-level `g`; a `let g = ... g ...`
 * without `rec` names the outer g. In DB (the merlin_config.ml shape) `get`
 * calls `create` before DB.create is written, `reset` after it. */
TEST(registry_resolve_ocaml_enclosing_modules) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    ASSERT_NOT_NULL(r);
    ASSERT_NOT_NULL(gb);
    /* name, QN, the line its `let` starts on in t.ml */
    static const struct {
        const char *name;
        const char *qn;
        int line;
    } defs[] = {
        {"g", "proj.t.g", 1},
        {"g", "proj.t.A.g", 3},
        {"f", "proj.t.A.f", 4},
        {"g", "proj.t.B.g", 7},
        {"make", "proj.t.B.make", 8},
        {"g", "proj.t.B.Inner.g", 10},
        {"create", "proj.t.B.Inner.create", 11},
        {"h", "proj.t.C.h", 15},
        {"create", "proj.t.create", 18},
        {"get", "proj.t.DB.get", 20},
        {"create", "proj.t.DB.create", 21},
        {"reset", "proj.t.DB.reset", 22},
    };
    for (size_t i = 0; i < sizeof(defs) / sizeof(defs[0]); i++) {
        cbm_registry_add_lang_in_module(r, defs[i].name, defs[i].qn, "Function", CBM_LANG_OCAML,
                                        strlen("proj.t"), false);
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", defs[i].name, defs[i].qn, "t.ml",
                                       defs[i].line, defs[i].line, "{}"),
                  0);
    }
    cbm_resolution_t res =
        cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.A.f", "proj.t", 4);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.A.g");
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.B.make", "proj.t", 8);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.B.g");
    /* The innermost module first. */
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.B.Inner.create", "proj.t", 11);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.B.Inner.g");
    /* A module without its own g: this step answers nothing, and the
     * same-module step that runs after it finds the file's. */
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.C.h", "proj.t", 15);
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve_call_scoped(r, "g", "proj.t", NULL, NULL, 0, CBM_LANG_OCAML,
                                           "proj.t.C.h", false);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.g");
    /* `let g x = g x` in A, without rec: not itself. */
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.A.g", "proj.t", 3);
    ASSERT_NULL(res.qualified_name);
    /* Source order: DB.create is written after get's call, so get's `create`
     * is no DB.create (the file's, by the same-module step); reset's is. */
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "create", "proj.t.DB.get", "proj.t", 20);
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve_call_scoped(r, "create", "proj.t", NULL, NULL, 0, CBM_LANG_OCAML,
                                           "proj.t.DB.get", false);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.create");
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "create", "proj.t.DB.reset", "proj.t", 22);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.DB.create");
    /* A name bound twice in one module (`let f () = 1  let h () = f ()  let f
     * () = 2`): the buffer keeps the later f's line, but h's call follows the
     * first f, which is visible. */
    cbm_registry_add_lang_in_module(r, "f", "proj.t.M.f", "Function", CBM_LANG_OCAML,
                                    strlen("proj.t"), false);
    cbm_registry_add_lang_in_module(r, "h", "proj.t.M.h", "Function", CBM_LANG_OCAML,
                                    strlen("proj.t"), false);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "f", "proj.t.M.f", "t.ml", 30, 30, "{}"), 0);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "h", "proj.t.M.h", "t.ml", 31, 31, "{}"), 0);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "f", "proj.t.M.f", "t.ml", 32, 32, "{}"), 0);
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "f", "proj.t.M.h", "proj.t", 31);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.M.f");
    /* One line (`module N = struct let f x = x let k x = f x end`): f starts on
     * the call's line and is visible. */
    cbm_registry_add_lang_in_module(r, "f", "proj.t.N.f", "Function", CBM_LANG_OCAML,
                                    strlen("proj.t"), false);
    cbm_registry_add_lang_in_module(r, "k", "proj.t.N.k", "Function", CBM_LANG_OCAML,
                                    strlen("proj.t"), false);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "f", "proj.t.N.f", "t.ml", 40, 40, "{}"), 0);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "k", "proj.t.N.k", "t.ml", 40, 40, "{}"), 0);
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "f", "proj.t.N.k", "proj.t", 40);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.N.f");
    /* `let rec g x = ... g (x - 1)` in R sees itself, though the file has a g. */
    cbm_registry_add_lang_in_module(r, "g", "proj.t.R.g", "Function", CBM_LANG_OCAML,
                                    strlen("proj.t"), false);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Function", "g", "proj.t.R.g", "t.ml", 50, 52,
                                   "{\"" CBM_PROP_OCAML_REC "\":\"" CBM_OCAML_REC_TRUE "\"}"),
              0);
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.R.g", "proj.t", 51);
    ASSERT_STR_EQ(res.qualified_name, "proj.t.R.g");
    /* No line to order by: nothing binds. */
    res = cbm_registry_resolve_ocaml_enclosing(r, NULL, "g", "proj.t.A.f", "proj.t", 4);
    ASSERT_NULL(res.qualified_name);
    res = cbm_registry_resolve_ocaml_enclosing(r, gb, "g", "proj.t.A.f", "proj.t", 0);
    ASSERT_NULL(res.qualified_name);
    cbm_gbuf_free(gb);
    cbm_registry_free(r);
    PASS();
}

/* ── The mark through the pipeline, at every registration site ───────────
 * A definition marked CBM_PROP_TYPED_ONLY -- here by a language-neutral test
 * seam, cbm_extract_test_mark_typed_only, not by any extractor -- answers no
 * name strategy on every route that registers definitions: the sequential
 * definitions pass (pass_definitions.c process_def), the parallel one
 * (pass_parallel.c register_and_link_def), the incremental registry built from
 * the stored graph (pipeline_incremental.c registry_visitor) and the
 * closure-delta route's proxies (pipeline_delta.c cbm_delta_preseed, then
 * registry_visitor). The fixture is Lua, which no type-aware resolver serves:
 * a bare call is bound by name strategies alone. The unmarked partner
 * tmb_other, called the same way beside it, shows the strategy binds there. */
enum { TMB_FILLER = 60 }; /* past the parallel route's 50-file floor */

static void tmb_write(const char *dir, const char *rel, const char *text) {
    char path[512];
    snprintf(path, sizeof(path), "%s/%s", dir, rel);
    FILE *f = fopen(path, "wb");
    if (f) {
        fputs(text, f);
        fclose(f);
    }
}

static const char TMB_USE[] = "function tmb_use()\n  return tmb_helper() + tmb_other()\nend\n";

static bool tmb_repo(char *dir, size_t cap, int filler) {
    snprintf(dir, cap, "/tmp/cbm_tmb_XXXXXX");
    if (!cbm_mkdtemp(dir)) {
        return false;
    }
    tmb_write(dir, "a.lua",
              "function tmb_helper()\n  return 1\nend\n\nfunction tmb_other()\n  return 2\nend\n");
    tmb_write(dir, "b.lua", TMB_USE);
    for (int i = 0; i < filler; i++) {
        char name[64];
        char text[128];
        snprintf(name, sizeof(name), "fill_%02d.lua", i);
        snprintf(text, sizeof(text), "function fill_%02d()\n  return %d\nend\n", i, i);
        tmb_write(dir, name, text);
    }
    return true;
}

/* Index `dir` into `db` with CBM_WORKERS=`workers` (restored after). */
static int tmb_index(const char *dir, const char *db, const char *workers) {
    const char *saved = getenv("CBM_WORKERS");
    char *keep = saved ? strdup(saved) : NULL;
    cbm_setenv("CBM_WORKERS", workers, 1);
    cbm_pipeline_t *p = cbm_pipeline_new(dir, db, CBM_MODE_FULL);
    int rc = p ? cbm_pipeline_run(p) : -1;
    if (p) {
        cbm_pipeline_free(p);
    }
    if (keep) {
        cbm_setenv("CBM_WORKERS", keep, 1);
        free(keep);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    return rc;
}

/* One integer the query answers (its ?1, ?2 bound to a, b), -1 on failure. */
static int tmb_int(const char *db, const char *sql, const char *a, const char *b) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, a, -1, SQLITE_STATIC);
        if (b) {
            sqlite3_bind_text(st, 2, b, -1, SQLITE_STATIC);
        }
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

static int tmb_calls(const char *db, const char *src, const char *dst) {
    return tmb_int(db,
                   "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                   "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' AND "
                   "s.name = ?1 AND t.name = ?2",
                   src, dst);
}

/* The marked node is there and carries the mark; no CALLS edge reaches it by
 * name; the partner's does. */
static bool tmb_expect(const char *db, const char *when) {
    int marked = tmb_int(db,
                         "SELECT count(*) FROM nodes WHERE name = ?1 AND "
                         "instr(properties, '\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE
                         "\"') > 0",
                         "tmb_helper", NULL);
    int helper = tmb_calls(db, "tmb_use", "tmb_helper");
    int other = tmb_calls(db, "tmb_use", "tmb_other");
    bool ok = marked == 1 && helper == 0 && other == 1;
    if (!ok) {
        printf("\n  %s: marked node %d (want 1), tmb_use -> tmb_helper %d (want 0), "
               "tmb_use -> tmb_other %d (want 1)",
               when, marked, helper, other);
    }
    return ok;
}

static void tmb_rm_db(const char *db) {
    char side[600];
    remove(db);
    snprintf(side, sizeof(side), "%s-wal", db);
    remove(side);
    snprintf(side, sizeof(side), "%s-shm", db);
    remove(side);
}

static const char *const TMB_MARK[] = {"tmb_helper", NULL};

TEST(typed_only_mark_holds_on_full_routes) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(db, sizeof(db), "%s.db", dir);
    cbm_extract_test_mark_typed_only(TMB_MARK);
    int seq_rc = tmb_index(dir, db, "1"); /* sequential: process_def */
    bool seq = seq_rc == 0 && tmb_expect(db, "sequential");
    tmb_rm_db(db);
    cbm_pipeline_worker_count_test_reset();
    int par_rc = tmb_index(dir, db, "4"); /* parallel: register_and_link_def */
    /* The parallel route runs only past one worker and the 50-file floor
     * (pipeline.c MIN_FILES_FOR_PARALLEL); a run that did not take it proves
     * nothing about register_and_link_def. */
    int par_workers = cbm_pipeline_worker_count_test_last();
    int par_files = tmb_int(db, "SELECT count(*) FROM nodes WHERE label = ?1", "File", NULL);
    bool par = par_rc == 0 && tmb_expect(db, "parallel");
    tmb_rm_db(db);
    cbm_extract_test_mark_typed_only(NULL);
    th_rmtree(dir);
    ASSERT_EQ(seq_rc, 0);
    ASSERT_EQ(par_rc, 0);
    ASSERT_GT(par_workers, 1);
    ASSERT_GT(par_files, 50);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

TEST(typed_only_mark_holds_on_incremental_routes) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
    snprintf(db, sizeof(db), "%s.db", dir);
    cbm_extract_test_mark_typed_only(TMB_MARK);
    /* The closure-delta route: proxies preseeded from the store, a body edit.
     * a.lua is not extracted again in either route below, so its node's stored
     * mark is all the route has. */
    int full_rc = tmb_index(dir, db, "1");
    tmb_write(dir, "b.lua", "function tmb_use()\n  local x = 0\n"
                            "  return tmb_helper() + tmb_other() + x\nend\n");
    int delta_rc = tmb_index(dir, db, "1");
    cbm_incremental_route_t delta_route = cbm_pipeline_incremental_test_last_route();
    bool delta = delta_rc == 0 && tmb_expect(db, "incremental, closure delta");
    /* The stored graph's registry (registry_visitor), forced. */
    tmb_write(dir, "b.lua", "-- edited\n" "function tmb_use()\n"
                            "  return tmb_helper() + tmb_other()\nend\n");
    cbm_pipeline_incremental_test_force_legacy_partial_once();
    int legacy_rc = tmb_index(dir, db, "1");
    cbm_incremental_route_t legacy_route = cbm_pipeline_incremental_test_last_route();
    bool legacy = legacy_rc == 0 && tmb_expect(db, "incremental, stored graph");
    cbm_extract_test_mark_typed_only(NULL);
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(full_rc, 0);
    ASSERT_EQ(legacy_rc, 0);
    ASSERT_EQ(delta_rc, 0);
    ASSERT_EQ(legacy_route, CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL);
    ASSERT_EQ(delta_route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_TRUE(legacy);
    ASSERT_TRUE(delta);
    PASS();
}

/* Outside the registry: a config key names code by its name (pass_configlink.c
 * collect_code_entries), and never a node only typed rules reach. The marked
 * function of a key's name gets no CONFIGURES edge; its unmarked neighbour of
 * another key's name does. */
TEST(typed_only_mark_blinds_config_keys) {
    char dir[256];
    char db[320];
    snprintf(dir, sizeof(dir), "/tmp/cbm_tmbc_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));
    char cfg[300];
    snprintf(cfg, sizeof(cfg), "%s/config", dir);
    ASSERT_EQ(cbm_mkdir(cfg), 0);
    tmb_write(dir, "config/app.yaml", "max_retry_count: 3\ncache_size_limit: 10\n");
    tmb_write(dir, "k.lua",
              "function max_retry_count()\n  return 1\nend\n\n"
              "function cache_size_limit()\n  return 9\nend\n");
    snprintf(db, sizeof(db), "%s.db", dir);
    static const char *const mark[] = {"max_retry_count", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    static const char sql[] = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                              "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CONFIGURES' "
                              "AND s.name = ?1 AND s.label = 'Function' AND t.name = ?2";
    int marked = tmb_int(db, sql, "max_retry_count", "max_retry_count");
    int partner = tmb_int(db, sql, "cache_size_limit", "cache_size_limit");
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(marked, 0);
    ASSERT_EQ(partner, 1);
    PASS();
}

static int tmb_overrides(const char *db, const char *src_suffix, const char *dst_suffix) {
    return tmb_int(db,
                   "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                   "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'OVERRIDE' AND "
                   "s.qualified_name LIKE '%' || ?1 AND t.qualified_name LIKE '%' || ?2",
                   src_suffix, dst_suffix);
}

/* The class OVERRIDE pass (pass_semantic.c ovr_match_ancestor) matches a
 * method to the nearest ancestor's same-named method by name. A marked method
 * nearer in the hierarchy is as if absent on either side: Impl.run binds to
 * Base.run as it does with no Mid.run at all, and the marked Mid.run gets no
 * edge by name. The unmarked partner `stop` binds to the nearest level. */
TEST(typed_only_mark_blinds_override_matching) {
    char dir[256];
    char db[320];
    snprintf(dir, sizeof(dir), "/tmp/cbm_tmbo_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));
    tmb_write(dir, "ovr.py",
              "class Base:\n    def run(self):\n        return 1\n\n"
              "    def stop(self):\n        return 2\n\n\n"
              "class Mid(Base):\n    def run(self):\n        return 3\n\n"
              "    def stop(self):\n        return 4\n\n\n"
              "class Impl(Mid):\n    def run(self):\n        return 5\n\n"
              "    def stop(self):\n        return 6\n");
    snprintf(db, sizeof(db), "%s.db", dir);
    static const char *const mark[] = {"Mid.run", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    int marked = tmb_int(db,
                         "SELECT count(*) FROM nodes WHERE qualified_name LIKE '%' || ?1 AND "
                         "instr(properties, '\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE
                         "\"') > 0",
                         ".Mid.run", NULL);
    int impl_base = tmb_overrides(db, ".Impl.run", ".Base.run");
    int impl_mid = tmb_overrides(db, ".Impl.run", ".Mid.run");
    int mid_base = tmb_overrides(db, ".Mid.run", ".Base.run");
    int stop_mid = tmb_overrides(db, ".Impl.stop", ".Mid.stop");
    int stop_base = tmb_overrides(db, ".Impl.stop", ".Base.stop");
    int mid_stop_base = tmb_overrides(db, ".Mid.stop", ".Base.stop");
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(marked, 1);
    ASSERT_EQ(impl_mid, 0);
    ASSERT_EQ(impl_base, 1);
    ASSERT_EQ(mid_base, 0);
    ASSERT_EQ(stop_mid, 1);
    ASSERT_EQ(stop_base, 0);
    ASSERT_EQ(mid_stop_base, 1);
    PASS();
}

/* A Python class body's bare base names a sibling class of the enclosing
 * class (cbm_registry_resolve_python_class_body_base): a marked sibling is as
 * if absent, so no INHERITS edge reaches it by that name; the unmarked
 * partner's base is bound. */
TEST(typed_only_mark_blinds_class_body_bases) {
    char dir[256];
    char db[320];
    snprintf(dir, sizeof(dir), "/tmp/cbm_tmbb_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));
    tmb_write(dir, "adapter.py",
              "class Outer:\n    class TmbBase(Exception):\n        pass\n\n"
              "    class TmbChild(TmbBase):\n        pass\n\n\n"
              "class Outer2:\n    class TmbBase2(Exception):\n        pass\n\n"
              "    class TmbChild2(TmbBase2):\n        pass\n");
    snprintf(db, sizeof(db), "%s.db", dir);
    static const char *const mark[] = {"Outer.TmbBase", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    static const char sql[] = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                              "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'INHERITS' AND "
                              "s.name = ?1 AND t.name = ?2";
    int marked = tmb_int(db, sql, "TmbChild", "TmbBase");
    int partner = tmb_int(db, sql, "TmbChild2", "TmbBase2");
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(marked, 0);
    ASSERT_EQ(partner, 1);
    PASS();
}

/* A SvelteKit server file's handler is the file's definition of that name,
 * reached through its DEFINES edges (pass_route_nodes.c
 * sveltekit_file_visitor): a marked `load` handles no route; the unmarked
 * `load` of the other route file does. */
TEST(typed_only_mark_blinds_route_handlers) {
    char dir[256];
    char db[320];
    snprintf(dir, sizeof(dir), "/tmp/cbm_tmbr_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));
    static const char *const dirs[] = {"src", "src/routes", "src/routes/blog", "src/routes/about"};
    for (int i = 0; i < 4; i++) {
        char sub[320];
        snprintf(sub, sizeof(sub), "%s/%s", dir, dirs[i]);
        ASSERT_EQ(cbm_mkdir(sub), 0);
    }
    tmb_write(dir, "src/routes/blog/+page.server.js", "export function load() {\n  return 1;\n}\n");
    tmb_write(dir, "src/routes/about/+page.server.js", "export function load() {\n  return 2;\n}\n");
    snprintf(db, sizeof(db), "%s.db", dir);
    static const char *const mark[] = {"blog.+page.server.load", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    static const char sql[] = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                              "WHERE e.type = 'HANDLES' AND s.name = 'load' AND s.file_path = ?1";
    int marked = tmb_int(db, sql, "src/routes/blog/+page.server.js", NULL);
    int partner = tmb_int(db, sql, "src/routes/about/+page.server.js", NULL);
    int marked_nodes = tmb_int(db,
                               "SELECT count(*) FROM nodes WHERE file_path = ?1 AND name = 'load' "
                               "AND instr(properties, '\"" CBM_PROP_TYPED_ONLY
                               "\":\"" CBM_TYPED_ONLY_TRUE "\"') > 0",
                               "src/routes/blog/+page.server.js", NULL);
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(marked_nodes, 1);
    ASSERT_EQ(marked, 0);
    ASSERT_EQ(partner, 1);
    PASS();
}

/* An import names its target (pass_pkgmap.c resolve_import_module_path and
 * its siblings build the target's QN from the import text): a marked
 * definition at that QN is as if absent, so no IMPORTS edge reaches it; the
 * unmarked partner imported the same way is the target. */
TEST(typed_only_mark_blinds_import_targets) {
    char dir[256];
    char db[320];
    snprintf(dir, sizeof(dir), "/tmp/cbm_tmbi_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));
    char pkg[300];
    snprintf(pkg, sizeof(pkg), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(pkg), 0);
    tmb_write(dir, "pkg/__init__.py", "");
    tmb_write(dir, "pkg/mod.py",
              "def tmb_marked():\n    return 1\n\n\ndef tmb_plain():\n    return 2\n");
    tmb_write(dir, "use.py",
              "from pkg.mod import tmb_marked\nfrom pkg.mod import tmb_plain\n\n\n"
              "def tmb_use():\n    return tmb_marked() + tmb_plain()\n");
    snprintf(db, sizeof(db), "%s.db", dir);
    static const char *const mark[] = {"mod.tmb_marked", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    static const char sql[] = "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id "
                              "WHERE e.type = 'IMPORTS' AND t.name = ?1 AND t.label = 'Function'";
    int marked = tmb_int(db, sql, "tmb_marked", NULL);
    int partner = tmb_int(db, sql, "tmb_plain", NULL);
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(marked, 0);
    ASSERT_EQ(partner, 1);
    PASS();
}

/* ── The mark leaves the shared scope layer open (deliberate) ────────────
 * The mark closes name guesses only. The shared scope layer (scope_closure.c,
 * site_bind.c) names its target from the file's own scope facts, so its
 * proven and its possible answers both reach a marked definition. Scala
 * row: topFn is a Scala 3 top-level definition, marked by the
 * seam; topOther beside it is not. Far imports both explicitly (proven);
 * Use3 is their package mate behind a given import, whose names are not read
 * (possible); Inner4 imports them inside a body, where the layer gives no
 * answer and the name chain decides: blind to the marked topFn, it binds
 * the unmarked topOther. */
static const char *const TMB_SCALA[][2] = {
    {"src3/s3/Top.scala", "package s3\n\ndef topFn(): Int = 1\n\ndef topOther(): Int = 2\n\n"
                          "object Gv {\n  given gi: Int = 4\n}\n"},
    {"src3/u3/Far.scala", "package u3\n\nimport s3.topFn\nimport s3.topOther\n\nobject Far {\n"
                          "  def go(): Int = topFn() + topOther()\n}\n"},
    {"src3/s3/Use3.scala", "package s3\n\nimport s3.Gv.given\n\nobject Use3 {\n"
                           "  def go(): Int = topFn() + topOther()\n}\n"},
    {"src3/u4/Inner4.scala", "package u4\n\nobject Inner4 {\n  def go(): Int = {\n"
                             "    import s3._\n    topFn() + topOther()\n  }\n}\n"},
};

/* CALLS edges from the node whose QN ends in `src` to the node named `dst`
 * with strategy `strategy` (NULL: any strategy). */
static int tmb_calls_by(const char *db, const char *src, const char *dst, const char *strategy) {
    char sql[512];
    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
             "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' AND "
             "s.qualified_name LIKE '%%.' || ?1 AND t.name = ?2%s",
             strategy ? " AND json_extract(e.properties, '$.strategy') = ?3" : "");
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, src, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, dst, -1, SQLITE_STATIC);
        if (strategy) {
            sqlite3_bind_text(st, 3, strategy, -1, SQLITE_STATIC);
        }
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* Index the Scala fixture with topFn marked into `db` (dir and db filled). */
static int tmb_scala_index(char *dir, size_t dir_cap, char *db, size_t db_cap) {
    snprintf(dir, dir_cap, "/tmp/cbm_tmbs_XXXXXX");
    if (!cbm_mkdtemp(dir)) {
        return -1;
    }
    for (size_t i = 0; i < sizeof(TMB_SCALA) / sizeof(TMB_SCALA[0]); i++) {
        if (th_write_file(TH_PATH(dir, TMB_SCALA[i][0]), TMB_SCALA[i][1]) != 0) {
            return -1;
        }
    }
    snprintf(db, db_cap, "%s.db", dir);
    static const char *const mark[] = {"topFn", NULL};
    cbm_extract_test_mark_typed_only(mark);
    int rc = tmb_index(dir, db, "1");
    cbm_extract_test_mark_typed_only(NULL);
    return rc;
}

/* The marked node exists, and the name chain, deciding where the layer
 * gives no answer (Inner4), is blind to it and binds its unmarked partner. */
static bool tmb_scala_names_blind(const char *db) {
    int marked = tmb_int(db,
                         "SELECT count(*) FROM nodes WHERE name = ?1 AND "
                         "instr(properties, '\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE
                         "\"') > 0",
                         "topFn", NULL);
    int inner_marked = tmb_calls_by(db, "Inner4.go", "topFn", NULL);
    int inner_other = tmb_calls_by(db, "Inner4.go", "topOther", NULL);
    int inner_other_layer = tmb_calls_by(db, "Inner4.go", "topOther", "import_scope") +
                            tmb_calls_by(db, "Inner4.go", "topOther", "import_scope_may");
    bool ok = marked == 1 && inner_marked == 0 && inner_other == 1 && inner_other_layer == 0;
    if (!ok) {
        printf("\n  marked node %d (want 1), Inner4.go -> topFn %d (want 0), -> topOther %d "
               "(want 1, %d of them the layer's, want 0)",
               marked, inner_marked, inner_other, inner_other_layer);
    }
    return ok;
}

TEST(typed_only_mark_reached_by_a_proven_scope_answer) {
    char dir[256];
    char db[320];
    int rc = tmb_scala_index(dir, sizeof(dir), db, sizeof(db));
    int far_marked = tmb_calls_by(db, "Far.go", "topFn", "import_scope");
    int far_marked_any = tmb_calls_by(db, "Far.go", "topFn", NULL);
    int far_other = tmb_calls_by(db, "Far.go", "topOther", "import_scope");
    bool blind = rc == 0 && tmb_scala_names_blind(db);
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(far_marked, 1); /* proven: reaches the marked definition */
    ASSERT_EQ(far_marked_any, 1);
    ASSERT_EQ(far_other, 1);
    ASSERT_TRUE(blind);
    PASS();
}

TEST(typed_only_mark_reached_by_a_possible_scope_answer) {
    char dir[256];
    char db[320];
    int rc = tmb_scala_index(dir, sizeof(dir), db, sizeof(db));
    /* Possible: the name chain, blind to the marked topFn, draws nothing there,
     * so the layer's own possible edge is the one edge; at topOther the name
     * chain draws, and the layer adds nothing. */
    int use_marked = tmb_calls_by(db, "Use3.go", "topFn", "import_scope_may");
    int use_marked_any = tmb_calls_by(db, "Use3.go", "topFn", NULL);
    int use_other = tmb_calls_by(db, "Use3.go", "topOther", NULL);
    int use_other_proven = tmb_calls_by(db, "Use3.go", "topOther", "import_scope");
    bool blind = rc == 0 && tmb_scala_names_blind(db);
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(use_marked, 1); /* possible: reaches the marked definition */
    ASSERT_EQ(use_marked_any, 1);
    ASSERT_EQ(use_other, 1);
    ASSERT_EQ(use_other_proven, 0);
    ASSERT_TRUE(blind);
    PASS();
}

/* C++ bare calls found by name alone (unique_name / suffix_match) must not
 * bind a Method of an unrelated class (#3475), while keeping same-class,
 * nested-class, derived-class, constructor, qualified, LSP-resolved, and
 * namespace-as-method (#3474) calls. */
TEST(cpp_bare_method_call_policy_issue3475) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/repo");
    ASSERT_NOT_NULL(gb);
    cbm_gbuf_upsert_node(gb, "Class", "QueueTraits", "proj.traits.QueueTraits", "traits.h", 1, 3,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Reader", "proj.reader.Reader", "reader.h", 1, 10, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Inner", "proj.reader.Reader.Inner", "reader.h", 5, 8, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Base", "proj.base.Base", "base.h", 1, 4, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Mid", "proj.base.Mid", "base.h", 5, 6,
                         "{\"base_classes\":[\"public Base<int>\"]}");
    cbm_gbuf_upsert_node(gb, "Class", "Derived", "proj.reader.Derived", "reader.h", 11, 14,
                         "{\"base_classes\":[\"ns::Mid\"]}");
    /* the callers and the target, as the graph holds them */
    cbm_gbuf_upsert_node(gb, "Method", "free", "proj.traits.QueueTraits.free", "traits.h", 2, 2,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Done", "proj.reader.Reader.Done", "reader.h", 2, 2, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Self", "proj.reader.Reader.Self", "reader.h", 3, 3, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "InDone", "proj.reader.Reader.Inner.InDone", "reader.h", 6,
                         6, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Run", "proj.reader.Derived.Run", "reader.h", 12, 12, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "free_func", "proj.reader.free_func", "reader.cc", 1, 1,
                         "{}");

    /* Unrelated class method via unique_name or suffix_match -> drop */
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "free", "Method", "proj.reader.Reader.Done",
        "proj.traits.QueueTraits.free", "unique_name"));
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "free", "Method", "proj.reader.Reader.Done",
        "proj.traits.QueueTraits.free", "suffix_match"));
    /* Free function calling unrelated class method -> drop */
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "free", "Method", "proj.reader.free_func",
        "proj.traits.QueueTraits.free", "unique_name"));

    /* Same class -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "Done", "Method", "proj.reader.Reader.Self",
        "proj.reader.Reader.Done", "unique_name"));
    /* Nested class reaching outer class -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "Self", "Method", "proj.reader.Reader.Inner.InDone",
        "proj.reader.Reader.Self", "unique_name"));
    /* Transitive derived class (Derived -> ns::Mid -> public Base<int>) -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "base_helper", "Method", "proj.reader.Derived.Run",
        "proj.base.Base.base_helper", "unique_name"));

    /* Constructor call -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.other", "Reader", "Method", "proj.other.Other.Make",
        "proj.reader.Reader.Reader", "unique_name"));
    /* Qualified / member calls -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "QueueTraits::free", "Method", "proj.reader.Reader.Qual",
        "proj.traits.QueueTraits.free", "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "q.free", "Method", "proj.reader.Reader.Qual",
        "proj.traits.QueueTraits.free", "unique_name"));
    /* LSP-resolved edge -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "free", "Method", "proj.reader.Reader.Done",
        "proj.traits.QueueTraits.free", "lsp_override"));
    /* Namespace function stored as Method (#3474: no type-like node named myns) -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "ns_fn", "Method", "proj.reader.Reader.Done",
        "proj.reader.myns.ns_fn", "unique_name"));
    /* Non-Method target or non-C++ language -> keep */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.reader", "free", "Function", "proj.reader.Reader.Done",
        "proj.traits.QueueTraits.free", "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_JAVA, "proj.reader", "free",
                                                   "Method", "proj.reader.Reader.Done",
                                                   "proj.traits.QueueTraits.free", "unique_name"));

    cbm_gbuf_free(gb);
    PASS();
}

/* The rule drops only where every fact is clean (#3475 review): a free
 * function, a test body with a clean GoogleTest fixture, or a method of
 * base-less classes found by exact QN; QNs split outside <...> and at "::";
 * a File, Class or out-of-line caller, any base, a parse-uncertain node, a
 * fixture that is unclear, and GoogleTest's own class keep. */
TEST(cpp_bare_method_call_clean_facts_only_issue3475) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/repo");
    ASSERT_NOT_NULL(gb);
    const char *T = "proj.traits.QueueTraits.free";
    const char *U = "{\"parse_uncertain\":\"true\"}";
    cbm_gbuf_upsert_node(gb, "Class", "QueueTraits", "proj.traits.QueueTraits", "traits.h", 1, 5,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Method", "free", T, "traits.h", 2, 2, "{}");
    /* callers */
    cbm_gbuf_upsert_node(gb, "Function", "launch", "proj.k.launch", "k.cu", 1, 1, "{}");
    cbm_gbuf_upsert_node(gb, "File", "app.cpp", "proj.app.__file__", "app.cpp", 1, 9, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "broken", "proj.app.broken", "app.cpp", 2, 3, U);
    cbm_gbuf_upsert_node(gb, "Class", "Child", "proj.c.Child", "c.h", 1, 5,
                         "{\"base_classes\":[\"public Plain\"]}");
    cbm_gbuf_upsert_node(gb, "Method", "Run", "proj.c.Child.Run", "c.h", 2, 2, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Out", "proj.src.impl.Reader.Out", "impl.cpp", 1, 1, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Gen", "proj.g.Gen", "g.h", 1, 9, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "It<Seq<I...>>", "proj.g.Gen.It<Seq<I...>>", "g.h", 2, 8,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Advance", "proj.g.Gen.It<Seq<I...>>.Advance", "g.h", 3, 3,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Compute", "proj.g.Gen.It<Seq<I...>>.Compute", "g.h", 4, 4,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Outer", "proj.o.Outer", "o.h", 1, 9, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "Run", "proj.o.Outer.Run", "o.cc", 1, 3, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "helper", "proj.o.Outer.helper", "o.h", 2, 2, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Outer::State", "proj.o.Outer::State", "o.cc", 4, 8, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "State", "proj.o.Outer::State.State", "o.cc", 5, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "size", "proj.o.Outer::State.size", "o.cc", 6, 6, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Odd", "proj.u.Odd", "u.h", 1, 5, U);
    cbm_gbuf_upsert_node(gb, "Method", "go", "proj.u.Odd.go", "u.h", 2, 2, "{}");
    /* test bodies and fixtures */
    cbm_gbuf_upsert_node(gb, "Class", "DBTest", "proj.t.DBTest", "t.cc", 1, 4,
                         "{\"base_classes\":[\"public ::testing::Test\"]}");
    cbm_gbuf_upsert_node(gb, "Method", "Put", "proj.t.DBTest.Put", "t.cc", 2, 2, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "TEST_F_DBTest_A", "proj.t.TEST_F_DBTest_A", "t.cc", 5, 6,
                         "{\"test_fixture\":\"DBTest\"}");
    cbm_gbuf_upsert_node(gb, "Class", "Derived", "proj.t.Derived", "t.cc", 7, 8,
                         "{\"base_classes\":[\"public DBTest\"]}");
    cbm_gbuf_upsert_node(gb, "Function", "TEST_F_Derived_B", "proj.t.TEST_F_Derived_B", "t.cc", 9,
                         10, "{\"test_fixture\":\"Derived\"}");
    cbm_gbuf_upsert_node(gb, "Function", "TEST_F_Ghost_C", "proj.t.TEST_F_Ghost_C", "t.cc", 11, 12,
                         "{\"test_fixture\":\"Ghost\"}");
    cbm_gbuf_upsert_node(gb, "Function", "TEST_Suite_D", "proj.t.TEST_Suite_D", "t.cc", 13, 14,
                         "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Test", "proj.gt.testing.Test", "gtest.h", 1, 9, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "RecordProperty", "proj.gt.testing.Test.RecordProperty",
                         "gtest.h", 2, 2, "{}");

    /* Clean: a free function (CUDA too), a method of base-less classes split
     * outside <...>, a TEST body, a TEST_F body whose fixture is clean. */
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CUDA, "proj.k", "free", "Method",
                                                  "proj.k.launch", T, "unique_name"));
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.g", "free", "Method",
                                                  "proj.g.Gen.It<Seq<I...>>.Advance", T,
                                                  "suffix_match"));
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.t", "free", "Method",
                                                  "proj.t.TEST_Suite_D", T, "unique_name"));
    ASSERT_TRUE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.t", "free", "Method",
                                                  "proj.t.TEST_F_DBTest_A", T, "unique_name"));

    /* The owner encloses the caller: across <...> (A) and "::" (B2), or as
     * the fixture; a constructor named through "::" (B2). */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.g", "Compute", "Method", "proj.g.Gen.It<Seq<I...>>.Advance",
        "proj.g.Gen.It<Seq<I...>>.Compute", "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.o", "helper", "Method",
                                                   "proj.o.Outer::State.size",
                                                   "proj.o.Outer.helper", "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.o", "State", "Method",
                                                   "proj.o.Outer.Run", "proj.o.Outer::State.State",
                                                   "suffix_match"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.t", "Put", "Method",
                                                   "proj.t.TEST_F_DBTest_A", "proj.t.DBTest.Put",
                                                   "unique_name"));

    /* Unclear: a File caller (C3), a parse-uncertain caller (E) or class, a
     * class with a base, a method whose class is no node, a fixture with a
     * project base or naming no type, GoogleTest's own class. */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.app", "free", "Method",
                                                   "proj.app.__file__", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.app", "free", "Method",
                                                   "proj.app.broken", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.u", "free", "Method",
                                                   "proj.u.Odd.go", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.c", "free", "Method",
                                                   "proj.c.Child.Run", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.src.impl", "free",
                                                   "Method", "proj.src.impl.Reader.Out", T,
                                                   "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.t", "free", "Method",
                                                   "proj.t.TEST_F_Derived_B", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_CPP, "proj.t", "free", "Method",
                                                   "proj.t.TEST_F_Ghost_C", T, "unique_name"));
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(
        gb, CBM_LANG_CPP, "proj.t", "RecordProperty", "Method", "proj.t.TEST_Suite_D",
        "proj.gt.testing.Test.RecordProperty", "unique_name"));
    /* C is out. */
    ASSERT_FALSE(cbm_cpp_suppress_bare_method_call(gb, CBM_LANG_C, "proj.k", "free", "Method",
                                                   "proj.k.launch", T, "unique_name"));
    cbm_gbuf_free(gb);
    PASS();
}

/* A relabel is seen by every lookup, and only a symbol with the old label
 * changes; a second registration of the QN changes nothing (#3474). */
TEST(registry_relabel_changes_one_symbol) {
    cbm_registry_t *r = cbm_registry_new();
    ASSERT_NOT_NULL(r);
    cbm_registry_add_lang(r, "g", "p.ns.ns.g", "Method", CBM_LANG_CPP, false);
    cbm_registry_add_lang(r, "h", "p.ns.ns.h", "Variable", CBM_LANG_CPP, false);
    cbm_registry_add_lang(r, "g", "p.ns.ns.g", "Function", CBM_LANG_CPP, false);
    ASSERT_STR_EQ(cbm_registry_label_of(r, "p.ns.ns.g"), "Method");
    cbm_registry_relabel(r, "p.ns.ns.g", "Method", "Function");
    cbm_registry_relabel(r, "p.ns.ns.h", "Method", "Function");
    cbm_registry_relabel(r, "p.absent", "Method", "Function");
    ASSERT_STR_EQ(cbm_registry_label_of(r, "p.ns.ns.g"), "Function");
    ASSERT_STR_EQ(cbm_registry_label_of(r, "p.ns.ns.h"), "Variable");
    ASSERT_NULL(cbm_registry_label_of(r, "p.absent"));
    ASSERT_EQ(cbm_registry_size(r), 2);
    const char **qns = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, "g", &qns, &count);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(qns[0], "p.ns.ns.g");
    cbm_registry_free(r);
    PASS();
}

/* A Java or Kotlin import reaches a candidate by whole segments of the names,
 * an import of another language also by a part of one. */
TEST(import_reach_ends_at_segments) {
    const CBMLanguage jvm[] = {CBM_LANG_JAVA, CBM_LANG_KOTLIN};
    const char *order[] = {"proj.p.Order"};
    const char *part[] = {"p.Order"};
    /* The value can be the longer name, and can be a part of the path. */
    const char *file[] = {"proj.p.Order.__file__"};
    const char *package[] = {"com.x.p"};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(cbm_registry_is_import_reachable("proj.p.Order.id", order, 1, jvm[i]));
        ASSERT_TRUE(cbm_registry_is_import_reachable("proj.p.Order.Line.id", order, 1, jvm[i]));
        ASSERT_FALSE(cbm_registry_is_import_reachable("proj.p.OrderItem.id", order, 1, jvm[i]));
        ASSERT_TRUE(cbm_registry_is_import_reachable("proj.p.Order.id", part, 1, jvm[i]));
        ASSERT_FALSE(cbm_registry_is_import_reachable("proj.pp.Order.id", part, 1, jvm[i]));
        ASSERT_TRUE(cbm_registry_is_import_reachable("proj.p.Order.id", file, 1, jvm[i]));
        ASSERT_FALSE(cbm_registry_is_import_reachable("proj.p.Ord.id", file, 1, jvm[i]));
        ASSERT_TRUE(
            cbm_registry_is_import_reachable("proj.src.com.x.p.Order.id", package, 1, jvm[i]));
        ASSERT_FALSE(
            cbm_registry_is_import_reachable("proj.src.com.x.pay.Order.id", package, 1, jvm[i]));
        /* The first place the text stands in is not a whole name, a later one is. */
        ASSERT_TRUE(cbm_registry_is_import_reachable("proj.com.x.pay.com.x.p.Order.id", package, 1,
                                                     jvm[i]));
    }
    ASSERT_TRUE(cbm_registry_is_import_reachable("proj.p.OrderItem.id", order, 1, CBM_LANG_RUST));
    PASS();
}

/* The calls (or references) of one file, "<caller QN from the file stem on>><callee name>",
 * sorted and joined with spaces. */
static void jsc_edges(const char *db, const char *type, const char *file, const char *stem,
                      char *out, size_t cap) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    out[0] = '\0';
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(
            h,
            "SELECT group_concat(x, ' ') FROM (SELECT DISTINCT substr(s.qualified_name, "
            "instr(s.qualified_name, ?3) + 1) || '>' || t.name AS x FROM edges e JOIN nodes s ON "
            "s.id = e.source_id JOIN nodes t ON t.id = e.target_id WHERE e.type = ?1 AND "
            "s.file_path = ?2 ORDER BY x)",
            -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, file, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 3, stem, -1, SQLITE_STATIC);
        if (sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
            snprintf(out, cap, "%s", (const char *)sqlite3_column_text(st, 0));
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
}

static bool jsc_expect(const char *db, const char *type, const char *file, const char *stem,
                       const char *want) {
    char got[CBM_SZ_2K];
    jsc_edges(db, type, file, stem, got, sizeof(got));
    if (strcmp(got, want) != 0) {
        printf("\n  %s %s\n    want %s\n    got  %s", file, type, want, got);
        return false;
    }
    return true;
}

static const char JSC_SERVICES[] = "export function load() {}\n"
                                   "export function save() {}\n"
                                   "export function mark() {}\n"
                                   "export const LIMIT = 1;\n"
                                   "export const SPAN = 2;\n"
                                   "export function each(callback) {}\n";

/* Object members that share a name are functions of their own: the last keeps
 * the plain name, the others are numbered, and a call or reference belongs to
 * the member it stands in, two on one line included. */
TEST(js_same_named_object_members_own_their_calls) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "pairs.ts",
              "import {load, save, LIMIT, SPAN} from './services';\n"
              "export const a = {run() { load(); return LIMIT; }}; "
              "export const b = {run() { save(); return SPAN; }};\n");
    tmb_write(dir, "hooks.js",
              "import {load, save} from './services';\n"
              "export const hooks = [\n"
              "  {handler: () => load()},\n"
              "  {handler: async () => { helper(); }},\n"
              "  {handler: () => save()},\n"
              "];\n"
              "function helper() {}\n");
    /* Only the type of `s` tells Store.put from Decoy.put. */
    tmb_write(dir, "decoy.ts", "export class Decoy { put() {} take() {} first() {} last() {} }\n");
    tmb_write(dir, "typed.ts",
              "import {each} from './services';\n"
              "class Store { put() {} take() {} first() {} last() {} }\n"
              "export const x = {act(s: Store) { s.put(); each(s.first); }};\n"
              "export const y = {act(s: Store) { s.take(); each(s.last); }};\n");
    tmb_write(dir, "outside.ts", "export function outsider() { act(); handler(); }\n");
    /* A member that passes a call or a value of its own name on to something
     * else: the last member of that name is found by name alone. */
    tmb_write(dir, "relay.ts",
              "import {each} from './services';\n"
              "export const x = {send(socket) { socket.send(); each(send); }};\n"
              "export const y = {send(socket) { socket.send(); each(send); }};\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "pairs.ts", ".pairs",
                        "pairs.run#callback1>load pairs.run>save") &&
             ok;
        ok = jsc_expect(db, "USAGE", "pairs.ts", ".pairs",
                        "pairs.run#callback1>LIMIT pairs.run>SPAN") &&
             ok;
        ok = jsc_expect(db, "CALLS", "hooks.js", ".hooks",
                        "hooks.handler#callback1>load hooks.handler#callback2>helper "
                        "hooks.handler>save") &&
             ok;
        ok = jsc_expect(db, "CALLS", "typed.ts", ".typed",
                        "typed.act#callback1>each typed.act#callback1>put "
                        "typed.act>each typed.act>take") &&
             ok;
        ok = jsc_expect(db, "CALL_REFERENCE", "typed.ts", ".typed",
                        "typed.act#callback1>first typed.act>last") &&
             ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t "
                     "ON t.id = e.target_id WHERE s.file_path = ?1 AND t.file_path = ?2",
                     "typed.ts", "decoy.ts") == 0 &&
             ok;
        ok = jsc_expect(db, "CALLS", "relay.ts", ".relay",
                        "relay.send#callback1>each relay.send>each") &&
             ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t "
                     "ON t.id = e.target_id WHERE s.file_path = ?1 AND t.name = ?2 AND "
                     "e.type <> 'DEFINES'",
                     "relay.ts", "send") == 0 &&
             ok;
        /* A name alone is no target when members of several objects share it. */
        ok = jsc_expect(db, "CALLS", "outside.ts", ".outside", "") && ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id WHERE "
                     "e.type = ?1 AND instr(t.qualified_name, ?2) > 0",
                     "CALLS", CBM_JS_CALLBACK_QN_SUFFIX) == 0 &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* A named function inside a class member has no node, so its calls are the
 * member's, never the file's or a same-named method's. Its parameter hides the
 * import of that name in its own body alone. */
TEST(js_local_function_of_a_class_member_calls_as_the_member) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "worker.ts",
              "import {load, save, mark, each} from './services';\n"
              "export class Worker {\n"
              "  build() {\n"
              "    const first = () => load();\n"
              "    function halt() { save(); }\n"
              "    const last = {set(mark: number) { each(mark); }};\n"
              "    each(mark);\n"
              "    return {stop: () => this.halt(), make() { first(); }, halt, last};\n"
              "  }\n"
              "  field = () => {\n"
              "    const inner = () => save();\n"
              "    return inner;\n"
              "  };\n"
              "  halt() {}\n"
              "}\n");
    tmb_write(dir, "space.ts",
              "import {load} from './services';\n"
              "export namespace Tools {\n"
              "  export function fix() {\n"
              "    const step = () => load();\n"
              "    step();\n"
              "  }\n"
              "}\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "worker.ts", ".worker",
                        "worker.Worker.build>each worker.Worker.build>halt "
                        "worker.Worker.build>load "
                        "worker.Worker.build>save worker.Worker.field>save") &&
             ok;
        ok = jsc_expect(db, "CALL_REFERENCE", "worker.ts", ".worker", "worker.Worker.build>mark") &&
             ok;
        ok = jsc_expect(db, "CALLS", "space.ts", ".space",
                        "space.Tools.fix>step space.Tools.step>load") &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* The scripts of one page are one module: a name is numbered over the whole
 * file, and the last member of the file keeps it, in one block or in several. */
TEST(js_same_named_object_members_are_numbered_over_all_script_blocks) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "twice.html",
              "<html><body>\n"
              "<script>\n"
              "function one() {}\nfunction two() {}\nfunction three() {}\nfunction four() {}\n"
              "const a = {run() { one(); }};\n"
              "const b = {run() { two(); }};\n"
              "</script>\n"
              "<script>\n"
              "const c = {run() { three(); }};\n"
              "const d = {run() { four(); }};\n"
              "</script>\n"
              "</body></html>\n");
    tmb_write(dir, "single.html",
              "<html><body>\n"
              "<script>\nfunction one() {}\nfunction two() {}\n"
              "const a = {run() { one(); }};\n</script>\n"
              "<script>\nconst b = {run() { two(); }};\n</script>\n"
              "</body></html>\n");
    /* Frontmatter and scripts are found by two walks of the page. */
    tmb_write(dir, "parts.astro",
              "---\n"
              "function one() {}\nfunction two() {}\nfunction three() {}\nfunction four() {}\n"
              "const a = {run() { one(); }};\n"
              "const b = {run() { two(); }};\n"
              "---\n"
              "<div></div>\n"
              "<script>\n"
              "const c = {run() { three(); }};\n"
              "const d = {run() { four(); }};\n"
              "</script>\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "twice.html", ".twice",
                        "twice.run#callback1>one twice.run#callback2>two "
                        "twice.run#callback3>three twice.run>four") &&
             ok;
        ok = jsc_expect(db, "CALLS", "single.html", ".single",
                        "single.run#callback1>one single.run>two") &&
             ok;
        ok = jsc_expect(db, "CALLS", "parts.astro", ".parts",
                        "parts.run#callback1>one parts.run#callback2>two "
                        "parts.run#callback3>three parts.run>four") &&
             ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM nodes WHERE instr(qualified_name, ?1) > 0 AND "
                     "instr(properties, ?2) = 0",
                     CBM_JS_CALLBACK_QN_SUFFIX,
                     "\"" CBM_PROP_TYPED_ONLY "\":\"" CBM_TYPED_ONLY_TRUE "\"") == 0 &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* A function that is no direct member of the class never answers to a method of
 * the class. In an object in a field it has no node, so its calls start at the
 * file, whether a method has its name or not; a method of an unnamed class in a
 * member belongs to that member. */
TEST(js_function_inside_a_class_is_no_same_named_method) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "field.ts",
              "import {load, save, mark, each} from './services';\n"
              "export class A {\n"
              "  plain = mark();\n"
              "  h = { run() { load(); }, stop: () => save(), lone() { each(); } };\n"
              "  run() {}\n"
              "  stop() {}\n"
              "}\n");
    tmb_write(dir, "unnamed.ts",
              "import {load, save} from './services';\n"
              "export class A {\n"
              "  build() {\n"
              "    return class { halt() { save(); } wait = () => load(); };\n"
              "  }\n"
              "  halt() {}\n"
              "  wait() {}\n"
              "}\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        static const char from_label[] = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = "
                                         "e.source_id WHERE e.type = 'CALLS' "
                                         "AND s.file_path = ?1 AND s.label = ?2";
        ok = tmb_int(db, from_label, "field.ts", "Method") == 0 && ok;
        ok = tmb_int(db, from_label, "field.ts", "File") == 3 && ok;
        ok = tmb_int(db, from_label, "field.ts", "Module") == 1 && ok; /* plain = mark() */
        ok = jsc_expect(db, "CALLS", "unnamed.ts", ".unnamed",
                        "unnamed.A.build>load unnamed.A.build>save") &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* What a numbered member throws and writes is its own too; onto the name it
 * shares, neither draws an edge. An accessor pair is two functions of one name,
 * and a quoted key is a name like any other. */
TEST(js_same_named_object_members_own_throws_writes_and_accessors) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "effects.ts",
              "export class Broken extends Error {}\n"
              "export class Refused extends Error {}\n"
              "export let low = 0;\n"
              "export let high = 0;\n"
              "export const a = {act() { low = 1; throw new Broken(); }};\n"
              "export const b = {act() { high = 1; throw new Refused(); }};\n");
    tmb_write(dir, "own.ts",
              "export class Lost extends Error {}\n"
              "export let total = 0;\n"
              "export const a = {total() { total = 1; }, Lost() { throw new Lost(); }};\n"
              "export const b = {total() { total = 2; }, Lost() { throw new Lost(); }};\n");
    tmb_write(dir, "pair.ts",
              "import {load, save} from './services';\n"
              "export const box = {get size() { return load(); }, set size(v) { save(); }};\n");
    tmb_write(dir, "quoted.ts",
              "import {load, save} from './services';\n"
              "export const a = {'on-open'() { load(); }};\n"
              "export const b = {'on-open'() { save(); }};\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "WRITES", "effects.ts", ".effects",
                        "effects.act#callback1>low effects.act>high") &&
             ok;
        ok = jsc_expect(db, "THROWS", "effects.ts", ".effects",
                        "effects.act#callback1>Broken effects.act>Refused") &&
             ok;
        ok = jsc_expect(db, "WRITES", "own.ts", ".own", "") && ok;
        ok = jsc_expect(db, "THROWS", "own.ts", ".own", "") && ok;
        ok = jsc_expect(db, "CALLS", "pair.ts", ".pair",
                        "pair.size#callback1>load pair.size>save") &&
             ok;
        ok = jsc_expect(db, "CALLS", "quoted.ts", ".quoted",
                        "quoted.'on-open'#callback1>load quoted.'on-open'>save") &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* `want` edges of a type lead from a node to another, each named by the end of its
 * qualified name ("" is any node). */
static bool jsc_between(const char *db, const char *type, const char *source, const char *target,
                        int want) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(
            h,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t ON "
            "t.id = e.target_id WHERE e.type = ?1 AND "
            "(?2 = '' OR substr(s.qualified_name, -length(?2)) = ?2) AND "
            "(?3 = '' OR substr(t.qualified_name, -length(?3)) = ?3)",
            -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, source, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 3, target, -1, SQLITE_STATIC);
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    if (n != want) {
        printf("\n    want %d %s %s -> %s\n    got  %d", want, type, source, target, n);
    }
    return n == want;
}

/* A member an interface declares and object members of its name in one file: a
 * call through the interface reaches the declaration, from a numbered member
 * too, where the engine names the caller by the shared name; the implementation
 * overrides the declaration alone; the object members own their calls. */
TEST(js_same_named_object_members_beside_a_member_signature) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "ports.ts",
              "import {load, save} from './services';\n"
              "export interface Port { run(): void; stop(): void; }\n"
              "export class Impl implements Port { run() {} stop() {} }\n"
              "export const a = {run() { load(); }};\n"
              "export const b = {run() { save(); }};\n"
              "export const c = {act(p: Port) { p.run(); }};\n"
              "export const d = {act(p: Port) { p.stop(); }};\n"
              "export function use(p: Port) { p.run(); }\n");
    /* Here the declaration and the object members have one qualified name. */
    tmb_write(dir, "merged.ts",
              "import {load, save} from './services';\n"
              "export interface Shape { area(): void; }\n"
              "export namespace Shape {\n"
              "  export const a = {area() { load(); }};\n"
              "  export const b = {area() { save(); }};\n"
              "}\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "ports.ts", ".ports",
                        "ports.act#callback1>run ports.act>stop ports.run#callback1>load "
                        "ports.run>save ports.use>run") &&
             ok;
        ok = jsc_between(db, "CALLS", ".ports.act#callback1", ".ports.Port.run", 1) && ok;
        ok = jsc_between(db, "CALLS", ".ports.act", ".ports.Port.stop", 1) && ok;
        ok = jsc_between(db, "CALLS", ".ports.use", ".ports.Port.run", 1) && ok;
        ok = jsc_between(db, "OVERRIDE", ".ports.Impl.run", ".ports.Port.run", 1) && ok;
        ok = jsc_between(db, "OVERRIDE", ".ports.Impl.run", "", 1) && ok;
        ok = jsc_between(db, "OVERRIDE", "", ".ports.run", 0) && ok;
        ok = jsc_between(db, "OVERRIDE", "", ".ports.run#callback1", 0) && ok;
        ok = jsc_expect(db, "CALLS", "merged.ts", ".merged",
                        "merged.Shape.area#callback1>load merged.Shape.area>save") &&
             ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM nodes WHERE file_path = ?1 AND "
                     "json_extract(properties, '$.generated') = ?2",
                     "merged.ts", "signature") == 0 &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* Who uses or calls the components A and B of parts/ in `file`, and nobody else. */
static bool jsc_elements(const char *db, const char *file, const char *stem, const char *want) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    char got[CBM_SZ_2K] = "";
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(
            h,
            "SELECT group_concat(x, ' ') FROM (SELECT DISTINCT substr(s.qualified_name, "
            "instr(s.qualified_name, ?2) + 1) || '>' || t.name AS x FROM edges e JOIN nodes s ON "
            "s.id = e.source_id JOIN nodes t ON t.id = e.target_id WHERE e.type IN ('CALLS', "
            "'USAGE') AND s.file_path = ?1 AND t.name IN ('A', 'B') ORDER BY x)",
            -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, file, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, stem, -1, SQLITE_STATIC);
        if (sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
            snprintf(got, sizeof(got), "%s", (const char *)sqlite3_column_text(st, 0));
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    if (strcmp(got, want) != 0) {
        printf("\n  elements of %s\n    want %s\n    got  %s", file, want, got);
    }
    return strcmp(got, want) == 0;
}

/* An element `<Ns.Part />` in same-named object members belongs to the member it
 * stands in. In an object of a declaration the engine names the caller by the
 * shared name, in an object inside a call it takes the caller on record, which
 * has the number. A is a function, so its element is a call; B is a value, so its
 * element is a use. Outside of every member the source is the module. */
TEST(js_elements_in_same_named_object_members_have_their_own_source) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    char parts[300];
    snprintf(parts, sizeof(parts), "%s/parts", dir);
    ASSERT_EQ(cbm_mkdir(parts), 0);
    tmb_write(dir, "parts/A.tsx", "export function A() { return <i />; }\n");
    tmb_write(dir, "parts/B.tsx",
              "import { memo } from 'react';\nexport const B = memo(() => <b />);\n");
    tmb_write(dir, "parts/index.ts", "export { A } from './A';\nexport { B } from './B';\n");
    tmb_write(dir, "other.tsx",
              "export function A() { return <u />; }\nexport function B() { return <u />; }\n");
    tmb_write(dir, "direct.tsx",
              "import * as Ns from './parts';\n"
              "export const a = { render() { return <Ns.A />; } };\n"
              "export const b = { render() { return <Ns.B />; } };\n");
    tmb_write(dir, "back.tsx",
              "import * as Ns from './parts';\n"
              "export const a = { render() { return <Ns.B />; } };\n"
              "export const b = { render() { return <Ns.A />; } };\n");
    tmb_write(dir, "listed.tsx",
              "import * as Ns from './parts';\n"
              "export const all = make([{ render() { return <Ns.A />; } },\n"
              "  { render() { return <Ns.B />; } }]);\n");
    tmb_write(dir, "listback.tsx",
              "import * as Ns from './parts';\n"
              "export const all = make([{ render() { return <Ns.B />; } },\n"
              "  { render() { return <Ns.A />; } }]);\n");
    /* The file has the names of the parts itself, for other components. */
    tmb_write(dir, "named.tsx",
              "import * as Ns from './parts';\nimport { A, B } from './other';\n"
              "export const a = { render() { return <Ns.B />; } };\n"
              "export const b = { render() { return <Ns.A />; } };\n");
    tmb_write(dir, "top.tsx",
              "import * as Ns from './parts';\n"
              "mount(<Ns.A />, document.body);\nmount(<Ns.B />, document.body);\n"
              "export const a = { render() { return <Ns.A />; } };\n"
              "export const b = { render() { return null; } };\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_elements(db, "direct.tsx", ".direct",
                          "direct.render#callback1>A direct.render>B") &&
             ok;
        ok = jsc_elements(db, "back.tsx", ".back", "back.render#callback1>B back.render>A") && ok;
        ok = jsc_elements(db, "listed.tsx", ".listed",
                          "listed.render#callback1>A listed.render>B") &&
             ok;
        ok = jsc_elements(db, "listback.tsx", ".listback",
                          "listback.render#callback1>B listback.render>A") &&
             ok;
        ok = jsc_elements(db, "named.tsx", ".named", "named.render#callback1>B named.render>A") &&
             ok;
        ok = jsc_elements(db, "top.tsx", ".top", "top.render#callback1>A top>A top>B") && ok;
        ok = tmb_int(db,
                     "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id WHERE "
                     "t.file_path = ?1 AND e.type IN ('CALLS', 'USAGE')",
                     "other.tsx", NULL) == 0 &&
             ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* Every edge of the graph as "source|type|target", sorted. */
static char *jsc_graph(const char *db) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    char *all = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h,
                           "SELECT group_concat(x, char(10)) FROM (SELECT s.qualified_name || '|' "
                           "|| e.type || '|' || t.qualified_name || '|' || s.start_line || '|' || "
                           "ifnull(json_extract(t.properties, '$.typed_only'), '') AS x FROM "
                           "edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = "
                           "e.target_id ORDER BY x)",
                           -1, &st, NULL) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
        all = strdup((const char *)sqlite3_column_text(st, 0));
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return all;
}

typedef enum { JSC_SWAP, JSC_ADD_FIRST, JSC_DROP_LAST } jsc_edit_t;

/* An incremental update leaves the graph a full index makes: bodies that change
 * hands (the closure route), a member added in front, which renumbers the ones
 * behind it (the stored graph's route), and the last member dropped, whose plain
 * name the one before it takes: it is alone with it then, and found by it. */
static bool jsc_incremental_equals_full(jsc_edit_t edit) {
    static const char *const after[] = {
        [JSC_SWAP] = ("import {load, save} from './services';\n"
                      "// swapped\n"
                      "export const a = {run() { save(); }};\n"
                      "export const b = {run() { load(); }};\n"),
        [JSC_ADD_FIRST] = ("import {load, save} from './services';\n"
                           "export const z = {run() { load(); save(); }};\n"
                           "export const a = {run() { load(); }};\n"
                           "export const b = {run() { save(); }};\n"),
        [JSC_DROP_LAST] = ("import {load, save} from './services';\n"
                           "export const a = {run() { load(); }};\n"),
    };
    static const char *const expected[] = {
        [JSC_SWAP] = ("pairs.run#callback1>save pairs.run>load"),
        [JSC_ADD_FIRST] = ("pairs.run#callback1>load pairs.run#callback1>save "
                           "pairs.run#callback2>load pairs.run>save"),
        [JSC_DROP_LAST] = ("pairs.run>load"),
    };
    char dir[256];
    char db[320];
    char fresh[320];
    if (!tmb_repo(dir, sizeof(dir), 0)) {
        return false;
    }
    snprintf(db, sizeof(db), "%s.db", dir);
    snprintf(fresh, sizeof(fresh), "%s_fresh.db", dir);
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "pairs.ts",
              "import {load, save} from './services';\n"
              "export const a = {run() { load(); }};\n"
              "export const b = {run() { save(); }};\n");
    tmb_write(dir, "use.ts", "import {a} from './pairs';\nexport function go() { a.run(); }\n");
    int first = tmb_index(dir, db, "1");
    tmb_write(dir, "pairs.ts", after[edit]);
    if (edit == JSC_ADD_FIRST) {
        cbm_pipeline_incremental_test_force_legacy_partial_once();
    }
    int second = tmb_index(dir, db, "1");
    cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
    int full = tmb_index(dir, fresh, "1");
    char *updated = jsc_graph(db);
    char *built = jsc_graph(fresh);
    bool same = updated && built && strcmp(updated, built) == 0;
    if (!same) {
        printf("\n  incremental:\n%s\n  full:\n%s", updated ? updated : "", built ? built : "");
    }
    bool named = jsc_expect(db, "CALLS", "pairs.ts", ".pairs", expected[edit]);
    free(updated);
    free(built);
    tmb_rm_db(db);
    tmb_rm_db(fresh);
    th_rmtree(dir);
    static const cbm_incremental_route_t routes[] = {
        [JSC_SWAP] = CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
        [JSC_ADD_FIRST] = CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL,
        [JSC_DROP_LAST] = CBM_INCREMENTAL_ROUTE_FORCED_FULL,
    };
    bool routed = route == routes[edit];
    if (!routed) {
        printf("\n  edit %d took route %d", (int)edit, (int)route);
    }
    return first == 0 && second == 0 && full == 0 && same && named && routed;
}

TEST(js_same_named_object_members_incremental_equals_full) {
    ASSERT_TRUE(jsc_incremental_equals_full(JSC_SWAP));
    ASSERT_TRUE(jsc_incremental_equals_full(JSC_ADD_FIRST));
    ASSERT_TRUE(jsc_incremental_equals_full(JSC_DROP_LAST));
    PASS();
}

/* A database query in the body of a loop counts for the member it stands in, not
 * for the last member of that name. */
TEST(js_query_in_a_loop_counts_for_its_own_object_member) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "orders.ts",
              "export const a = {load(prisma, ids) {\n"
              "  for (const id of ids) { prisma.order.findMany({where: {id}}); }\n"
              "}};\n"
              "export const b = {load(prisma) { return prisma.order.findMany(); }};\n");
    static const char queries[] = "SELECT json_extract(properties, '$.orm_call_in_loop') FROM nodes "
                                  "WHERE file_path = ?1 AND "
                                  "substr(qualified_name, -length(?2)) = ?2";
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = tmb_int(db, queries, "orders.ts", ".orders.load#callback1") == 1 && ok;
        ok = tmb_int(db, queries, "orders.ts", ".orders.load") == 0 && ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* A function that returns a URL is found by the name it has in the source, not
 * by that of its scope: the local function of a class member, not the member;
 * two object members of one name, whose URLs differ, name none; and a callback
 * without a name lends its URL to no function around it. */
TEST(js_url_builder_has_the_name_of_its_own_function) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "api.ts",
              "import axios from 'axios';\n"
              "export class Api {\n"
              "  load() {\n"
              "    const ordersPath = () => { return '/api/orders'; };\n"
              "    return axios.get(ordersPath());\n"
              "  }\n"
              "  static make() {\n"
              "    function usersUrl() { return '/api/users'; }\n"
              "    return axios.get(usersUrl());\n"
              "  }\n"
              "}\n"
              "export function other() { return axios.get(load()); }\n");
    tmb_write(dir, "p.ts", "export function path() { return String(Date.now()); }\n");
    tmb_write(dir, "twins.ts",
              "import axios from 'axios';\n"
              "import { path } from './p';\n"
              "export const a = {path() { return '/api/a'; }};\n"
              "export const b = {path() { return '/api/b'; }};\n"
              "export function go() { return axios.get(path()); }\n");
    tmb_write(dir, "inner.ts",
              "import axios from 'axios';\n"
              "function ids() { return [1].map(() => { return '/api/ids'; }); }\n"
              "export function go() { return axios.get(ids()); }\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "HTTP_CALLS", "api.ts", ".api",
                        "api.Api.load>/api/orders api.Api.make>/api/users") &&
             ok;
        ok = jsc_expect(db, "HTTP_CALLS", "twins.ts", ".twins", "") && ok;
        ok = jsc_expect(db, "HTTP_CALLS", "inner.ts", ".inner", "") && ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* `#callback` is also the name a private method may have. It has no ordinal and
 * shares its name with nothing: a row without a span answers its calls as those
 * of any other method. */
TEST(js_private_method_named_callback_keeps_its_rows) {
    CBMResolvedCall row = {.caller_qn = "p.m.A.#callback",
                           .callee_qn = "p.m.load",
                           .strategy = "lsp_ts_local",
                           .confidence = 0.95f};
    CBMResolvedCallArray rows = {.items = &row, .count = 1, .cap = 1};
    CBMCall call = {.callee_name = "load",
                    .enclosing_func_qn = "p.m.A.#callback",
                    .site_start_byte = 10,
                    .site_end_byte = 16};
    cbm_pipeline_lsp_index_t index;
    cbm_pipeline_lsp_index_build(&index, &rows, NULL, NULL, false);
    const CBMResolvedCall *hit =
        cbm_pipeline_lsp_index_find(&index, &rows, &call, false, NULL, NULL);
    cbm_pipeline_lsp_index_free(&index);
    ASSERT_TRUE(hit == &row);
    ASSERT_FALSE(cbm_js_callback_shares_qn("p.m.A.#callback1", "p.m.A."));
    PASS();
}

/* The edges of `type` from `file` onto a definition `name`. */
static int jsc_onto(const char *db, const char *type, const char *file, const char *name) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id JOIN "
                           "nodes t ON t.id = e.target_id WHERE e.type = ?1 AND s.file_path = ?2 "
                           "AND t.name = ?3",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, file, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 3, name, -1, SQLITE_STATIC);
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* A name alone names no object member when members of two objects of one file share
 * it: no call, use or write found by name leads to the last of them, outside of a
 * function (where the engine has no row) as inside. One member alone keeps its
 * edges, and so does a function declared beside such members. */
TEST(js_shared_object_member_name_is_no_target_by_name) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "services.ts", JSC_SERVICES);
    tmb_write(dir, "pairs.ts",
              "import {load, save} from './services';\n"
              "export const one = {run() { load(); }};\n"
              "export const two = {run() { save(); }};\n"
              "export function go() { one.run(); run(); return two.run; }\n");
    tmb_write(dir, "single.ts",
              "import {load} from './services';\n"
              "export const lone = {step() { load(); }};\n"
              "export function walk() { lone.step(); return lone.step; }\n");
    tmb_write(dir, "declared.ts",
              "import {load, save} from './services';\n"
              "export function fire() {}\n"
              "export const one = {fire() { load(); }};\n"
              "export const two = {fire() { save(); }};\n"
              "export function near() { fire(); }\n"
              "fire();\n"
              "export const list = [fire];\n");
    tmb_write(dir, "far.ts",
              "import {one} from './pairs';\n"
              "import {lone} from './single';\n"
              "import {fire} from './declared';\n"
              "one.run();\n"
              "lone.step();\n"
              "fire();\n"
              "export const list = [one.run];\n");
    tmb_write(dir, "inside.ts",
              "import {one} from './pairs';\n"
              "import {lone} from './single';\n"
              "import {fire} from './declared';\n"
              "import * as all from './declared';\n"
              "export function first() { one.run(); }\n"
              "export function second() { lone.step(); }\n"
              "export function third() { fire(); }\n"
              "export function fourth() { all.fire(); }\n");
    /* A function that is passed on, an element, a receiver typed by what the name gives. */
    tmb_write(dir, "parts.tsx",
              "export class Box { close() {} }\n"
              "export const one = {Part(): Box { return new Box(); }};\n"
              "export const two = {Part(): Box { return new Box(); }};\n"
              "export const lone = {Sole(): Box { return new Box(); }};\n"
              "export function a() { offer(Part); offer(Sole); }\n"
              "export function b() { return <Part />; }\n"
              "export function c() { Part().close(); }\n"
              "export function d() { return <Sole />; }\n"
              "export function e() { Sole().close(); }\n"
              "export {Part, Sole};\n");
    tmb_write(dir, "show.tsx",
              "import {Part, Sole} from './parts';\n"
              "import * as all from './parts';\n"
              "export function f() { offer(Part); offer(Sole); }\n"
              "export function g() { return <Part />; }\n"
              "export function h() { return <all.Part />; }\n"
              "export function i() { Part().close(); }\n"
              "export function j() { return <Sole />; }\n");
    tmb_write(dir, "hub.ts",
              "export * from './parts';\nexport {Part as Turn, Sole as Still} from './parts';\n");
    tmb_write(dir, "shown.tsx",
              "import * as hub from './hub';\n"
              "export function k() { hub.Part(); hub.Turn(); hub.Still(); }\n"
              "export function l() { return <hub.Part />; }\n"
              "export function m() { return <hub.Turn />; }\n"
              "export function n() { return <hub.Sole />; }\n");
    /* Two objects of one expression; a page. */
    tmb_write(dir, "either.ts",
              "export const way = Math.random() > 1 ? {turn() {}} : {turn() {}};\n"
              "way.turn();\n");
    tmb_write(dir, "page.html",
              "<html><body>\n"
              "<script>const a = {flip() {}};</script>\n"
              "<script>const b = {flip() {}}; a.flip();</script>\n"
              "</body></html>\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "pairs.ts", ".pairs",
                        "pairs.run#callback1>load pairs.run>save") &&
             ok;
        ok = jsc_expect(db, "USAGE", "pairs.ts", ".pairs", "pairs.go>one pairs.go>two") && ok;
        ok = jsc_expect(db, "CALLS", "single.ts", ".single", "single.step>load single.walk>step") &&
             ok;
        ok = jsc_expect(db, "USAGE", "single.ts", ".single", "single.walk>lone single.walk>step") &&
             ok;
        ok = jsc_expect(db, "CALLS", "declared.ts", ".declared",
                        "declared.fire#callback1>load declared.fire>save declared.near>fire "
                        "declared>fire") &&
             ok;
        ok = jsc_expect(db, "USAGE", "declared.ts", ".declared", "declared>fire") && ok;
        ok = jsc_expect(db, "CALLS", "far.ts", ".far", "far>fire far>step") && ok;
        ok = jsc_expect(db, "USAGE", "far.ts", ".far", "far>lone far>one") && ok;
        ok = jsc_expect(db, "CALLS", "inside.ts", ".inside",
                        "inside.fourth>fire inside.second>step inside.third>fire") &&
             ok;
        ok = jsc_expect(db, "CALLS", "parts.tsx", ".parts",
                        "parts.Part#callback1>Box parts.Part>Box parts.Sole>Box parts.d>Sole "
                        "parts.e>Sole parts.e>close") &&
             ok;
        ok = jsc_expect(db, "CALL_REFERENCE", "parts.tsx", ".parts", "parts.a>Sole") && ok;
        ok = jsc_onto(db, "USAGE", "parts.tsx", "Part") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "show.tsx", ".show", "show.j>Sole") && ok;
        ok = jsc_expect(db, "CALL_REFERENCE", "show.tsx", ".show", "show.f>Sole") && ok;
        ok = jsc_onto(db, "USAGE", "show.tsx", "Part") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "shown.tsx", ".shown", "shown.k>Sole shown.n>Sole") && ok;
        ok = jsc_onto(db, "CALL_REFERENCE", "shown.tsx", "Part") == 0 && ok;
        ok = jsc_between(db, "CALLS", "", ".either.turn", 0) && ok;
        ok = jsc_between(db, "CALLS", "", ".page.flip", 0) && ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* Whatever else the scope has under the name owns it, whether it stands before the
 * members or after them: each call outside of a function reaches it by name. */
TEST(js_shared_object_member_name_has_an_owner) {
    static const char *const owners[] = {
        "export function NN(a) { return a; }",
        "export const NN = (a) => a;",
        "export async function* NN(a) { yield a; }",
        "export default function NN(a) { return a; }",
        "let NN;\nNN = function (a) { return a; };",
        "var zz = 1, NN = (a) => a;",
        "export const NN = debounce((a) => a, 100);",
        "export const NN = memo(function (a) { return a; });",
        "const NN = useCallback(async (a) => a, []);",
        "const NN = other.thing.bind(other);",
        "export const NN = flag ? (a) => a : (b) => b;",
        "export const NN = ((a) => a) as Handler;",
        "export const NN = Object.assign((a) => a, {extra: 1});",
        "const {NN} = lib.make();",
        "const {inner: NN} = lib.make();",
        "const [NN] = lib.make();",
        "const NN = require('./ext').NN;",
        "export class NN { go() {} }",
        "let NN = 0;",
    };
    enum { OWNERS = sizeof(owners) / sizeof(owners[0]) };
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    for (int i = 0; i < 2 * OWNERS; i++) {
        char file[64];
        char name[32];
        char decl[256];
        char text[1024];
        snprintf(file, sizeof(file), "own%d.ts", i);
        snprintf(name, sizeof(name), "own%dname", i);
        size_t n = 0;
        for (const char *p = owners[i % OWNERS]; *p; p++) {
            bool here = p[0] == 'N' && p[1] == 'N';
            n += (size_t)snprintf(decl + n, sizeof(decl) - n, "%.*s", here ? (int)strlen(name) : 1,
                                  here ? name : p);
            p += here;
        }
        const char *first = i < OWNERS ? decl : "";
        const char *last = i < OWNERS ? "" : decl;
        snprintf(text, sizeof(text),
                 "%s\nconst one = {%s() { return 1; }};\nconst two = {%s() { return 2; }};\n%s\n"
                 "%s(1);\n",
                 first, name, name, last, name);
        tmb_write(dir, file, text);
    }
    /* On one line with the last member; a getter and its setter beside the variable
     * behind them; one key twice in one object. */
    tmb_write(dir, "line.ts",
              "function tight() {} const one = {tight() {}}, two = {tight() {}};\ntight();\n");
    tmb_write(dir, "theme.js",
              "let theme = 0;\n"
              "export const store = {\n"
              "  get theme() { return theme; },\n"
              "  set theme(v) { theme = v; },\n"
              "};\n"
              "export function reset() { theme = 0; }\n");
    tmb_write(dir, "panel.js",
              "export const panel = {get width() { return 1; }, set width(v) {}};\n"
              "export const twice = {wake() { return 1; }, wake() { return 2; }};\n"
              "export function grow() { twice.wake(); return panel.width; }\n");
    /* Two files of one qualified name: the node is that of dual.js. */
    tmb_write(dir, "dual.js", "export function dual() {}\n");
    tmb_write(dir, "dual.ts", "const one = {dual() {}};\nconst two = {dual() {}};\n");
    tmb_write(dir, "twin.ts", "import {dual} from './dual';\ndual();\n");
    /* An import brings the module's definition and never makes a member the one that is
     * meant, also where nothing is known about the module. */
    tmb_write(dir, "crane.ts", "export function lift() {}\n");
    tmb_write(dir, "taken.ts",
              "import {lift} from './crane';\nimport {drop} from './nowhere';\n"
              "const one = {lift() {}, drop() {}};\nconst two = {lift() {}, drop() {}};\n"
              "export function use() {\n  lift();\n  drop();\n}\n"
              "export function give() {\n  offer(lift, drop);\n}\n"
              "lift();\ndrop();\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        for (int i = 0; i < 2 * OWNERS; i++) {
            char file[64];
            char name[32];
            snprintf(file, sizeof(file), "own%d.ts", i);
            snprintf(name, sizeof(name), "own%dname", i);
            if (jsc_onto(db, "CALLS", file, name) != 1) {
                printf("\n  workers %d, %s: %s", par ? 4 : 1,
                       i < OWNERS ? "before the members" : "behind them", owners[i % OWNERS]);
                ok = false;
            }
        }
        ok = jsc_onto(db, "CALLS", "line.ts", "tight") == 1 && ok;
        ok = jsc_expect(db, "WRITES", "theme.js", ".theme", "theme.reset>theme") && ok;
        ok = jsc_onto(db, "USAGE", "panel.js", "width") == 1 && ok;
        ok = jsc_onto(db, "CALLS", "panel.js", "wake") == 1 && ok;
        ok = jsc_onto(db, "CALLS", "twin.ts", "dual") == 1 && ok;
        static const char marked[] = "SELECT count(*) FROM nodes WHERE name = ?1 AND "
                                     "instr(properties, ?2) > 0";
        ok = jsc_onto(db, "CALLS", "taken.ts", "lift") == 2 && ok;
        ok = jsc_between(db, "CALLS", "", ".crane.lift", 2) && ok;
        ok = jsc_between(db, "CALL_REFERENCE", "", ".crane.lift", 1) && ok;
        ok = jsc_onto(db, "CALL_REFERENCE", "taken.ts", "lift") == 1 && ok;
        ok = jsc_onto(db, "CALL_REFERENCE", "taken.ts", "drop") == 0 && ok;
        ok = jsc_onto(db, "CALLS", "taken.ts", "drop") == 0 && ok;
        ok = jsc_onto(db, "USAGE", "taken.ts", "drop") == 0 && ok;
        ok = tmb_int(db, marked, "lift", "\"" CBM_PROP_SHARED_MEMBER "\":\"true\"") == 1 && ok;
        ok = tmb_int(db, marked, "drop", "\"" CBM_PROP_SHARED_MEMBER "\":\"true\"") == 1 && ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* The call that loses its edge to a member keeps what its text says: the HTTP
 * request and the route it goes to, and the route that a handler serves. */
TEST(js_shared_object_member_name_keeps_requests_and_routes) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "client.ts",
              "import axios from 'axios';\n"
              "export const one = {get() {}};\n"
              "export const two = {get() {}};\n"
              "export function pull() { return axios.get('/api/orders'); }\n");
    tmb_write(dir, "server.js",
              "const express = require('express');\n"
              "const app = express();\n"
              "const one = {post() {}};\n"
              "const two = {post() {}};\n"
              "function keep(req, res) {}\n"
              "app.post('/api/items', keep);\n");
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        ok = jsc_expect(db, "CALLS", "client.ts", ".client", "") && ok;
        ok = jsc_expect(db, "HTTP_CALLS", "client.ts", ".client", "client.pull>/api/orders") && ok;
        ok = jsc_expect(db, "HANDLES", "server.js", ".server", "server.keep>/api/items") && ok;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* A call that is refused for its name is among the unresolved calls of its file,
 * outside of a function as well, with the member it would have got. One that another
 * rule refuses, as it does for a member nobody shares, is not. */
TEST(js_shared_object_member_name_leaves_an_unresolved_call) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "pairs.ts",
              "export const one = {run() {}};\n"
              "export const two = {run() {}};\n");
    tmb_write(dir, "far.ts",
              "import {one} from './pairs';\n"
              "one.run();\n"
              "export function first() { run(); }\n");
    tmb_write(dir, "mocks.js",
              "export const a = {map() {}, get() {}, then() {}};\n"
              "export const b = {map() {}, get() {}, then() {}};\n");
    tmb_write(dir, "app.js",
              "list.map((x) => x);\n"
              "cache.get('a');\n"
              "load().then((r) => r);\n"
              "export function look(xs, get) {\n"
              "  get('b');\n"
              "  cache.get('c');\n"
              "  return xs.map((x) => x);\n"
              "}\n"
              "map();\n");
    static const char *const leaves[] = {"map", "get", "then"};
    bool ok = true;
    for (int par = 0; par < 2; par++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, par);
        ok = tmb_index(dir, db, par ? "4" : "1") == 0 && ok;
        cbm_store_t *store = cbm_store_open_path(db);
        char *project = cbm_project_name_from_path(dir);
        cbm_unresolved_call_t *rows = NULL;
        int count = 0;
        int total = 0;
        ok = store && project &&
             cbm_store_unresolved_calls_by_leaf(store, project, "run", true, 0, 10, &rows, &count,
                                                &total) == CBM_STORE_OK &&
             ok;
        bool outside = false;
        bool inside = false;
        for (int i = 0; i < count; i++) {
            const char *caller = rows[i].caller_qn ? rows[i].caller_qn : "";
            size_t len = strlen(caller);
            outside = outside || (len > 4 && strcmp(caller + len - 4, ".far") == 0);
            inside = inside || (len > 10 && strcmp(caller + len - 10, ".far.first") == 0);
        }
        if (!outside || !inside) {
            printf("\n  workers %d: %d rows, outside %d, inside %d", par ? 4 : 1, count, outside,
                   inside);
            ok = false;
        }
        cbm_store_unresolved_calls_free(rows, count);
        for (int i = 0; i < 3; i++) {
            rows = NULL;
            total = -1;
            ok = store && project &&
                 cbm_store_unresolved_calls_by_leaf(store, project, leaves[i], true, 0, 10, &rows,
                                                    &count, &total) == CBM_STORE_OK &&
                 ok;
            /* the engine has rows of its own, for what it cannot type */
            int refused = 0;
            for (int k = 0; k < count; k++) {
                refused += rows[k].reason && strcmp(rows[k].reason, "shared_object_member") == 0;
            }
            if (refused != (i == 0)) {
                printf("\n  workers %d: %d rows for %s", par ? 4 : 1, refused, leaves[i]);
                ok = false;
            }
            cbm_store_unresolved_calls_free(rows, count);
        }
        free(project);
        cbm_store_close(store);
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

static bool jsc_copy(const char *from, const char *to) {
    FILE *in = fopen(from, "rb");
    FILE *out = fopen(to, "wb");
    char buf[CBM_SZ_4K];
    size_t n = 0;
    bool ok = in && out;
    while (ok && (n = fread(buf, 1, sizeof(buf), in)) > 0) {
        ok = fwrite(buf, 1, n, out) == n;
    }
    if (in) {
        fclose(in);
    }
    if (out) {
        ok = fclose(out) == 0 && ok;
    }
    return ok;
}

#define JSC_ONE "export const one = {\n  run() { return 1; },\n};\n"
#define JSC_TWO "export const two = {\n  run() { return 2; },\n};\n"
#define JSC_FUN "export function run() {\n  return 0;\n}\n"
#define JSC_VAR "export const run = wrap(() => 1);\n"

/* A file that defines a name in one of these ways. */
static const char *const JSC_STATES[] = {
    JSC_ONE,
    JSC_ONE JSC_TWO,
    JSC_FUN JSC_ONE JSC_TWO,
    JSC_ONE JSC_TWO JSC_FUN,
    JSC_VAR JSC_ONE JSC_TWO,
    JSC_ONE JSC_TWO JSC_VAR,
    "export class run {\n  go() {}\n}\n" JSC_ONE JSC_TWO,
    "export const zip = 1;\n",
    JSC_FUN,
    "export function run() {} export const one = { run() {} }, two = { run() {} };\n",
    "let run = 0;\nexport const one = {\n  get run() { return run; },\n"
    "  set run(v) { run = v; },\n};\n",
    JSC_VAR,
    JSC_VAR JSC_ONE,
};
enum { JSC_STATE_COUNT = sizeof(JSC_STATES) / sizeof(JSC_STATES[0]) };

/* Changes from one state to another that take an owner from the name, or give it one,
 * while its short name stays. The first JSC_SCRIPT_CHANGES are made in a script, all
 * of them in a page, where a function is found by name alone. */
static const int JSC_CHANGES[][2] = {{4, 0}, {9, 0},  {10, 0}, {4, 8},   {4, 11}, {9, 11}, {2, 9},
                                     {4, 2}, {4, 12}, {9, 2},  {9, 8},   {9, 12}, {4, 3},  {4, 5},
                                     {9, 3}, {9, 5},  {10, 8}, {10, 11}, {10, 12}};
enum {
    JSC_CHANGE_COUNT = sizeof(JSC_CHANGES) / sizeof(JSC_CHANGES[0]),
    JSC_SCRIPT_CHANGES = 12,
};

static void jsc_write_state(const char *dir, const char *file, bool page, int state) {
    char text[CBM_SZ_1K];
    snprintf(text, sizeof(text), "%s%s%s", page ? "<script>\n" : "", JSC_STATES[state],
             page ? "</script>\n" : "");
    tmb_write(dir, file, text);
}

/* How many of the changes leave another graph than a full index makes, for files that
 * import the name and that guess it. */
static int jsc_state_changes(const char *file, bool page) {
    char dir[256];
    char db[320];
    char kept[JSC_STATE_COUNT][340];
    char *graph[JSC_STATE_COUNT] = {0};
    char text[512];
    int bad = 0;
    if (!tmb_repo(dir, sizeof(dir), 0)) {
        return -1;
    }
    snprintf(db, sizeof(db), "%s.db", dir);
    snprintf(text, sizeof(text),
             "import {one, run} from './%s';\n"
             "export function a() {\n  one.run();\n  run();\n}\n"
             "one.run();\nrun();\nexport const l = [one.run, run];\n",
             page ? file : "pairs");
    tmb_write(dir, "use.ts", text);
    tmb_write(dir, "guess.ts", "export function guess() {\n  run();\n  return run;\n}\nrun();\n");
    for (int i = 0; i < (page ? JSC_CHANGE_COUNT : JSC_SCRIPT_CHANGES); i++) {
        for (int side = 0; side < 2; side++) {
            int state = JSC_CHANGES[i][side];
            if (!graph[state]) {
                snprintf(kept[state], sizeof(kept[state]), "%s_%d.db", dir, state);
                jsc_write_state(dir, file, page, state);
                bad += tmb_index(dir, kept[state], "1") != 0;
                graph[state] = jsc_graph(kept[state]);
            }
        }
        int from = JSC_CHANGES[i][0];
        int to = JSC_CHANGES[i][1];
        jsc_write_state(dir, file, page, to);
        bool ran = jsc_copy(kept[from], db) && tmb_index(dir, db, "1") == 0;
        char *updated = ran ? jsc_graph(db) : NULL;
        if (!updated || !graph[to] || strcmp(updated, graph[to]) != 0) {
            printf("\n  %s: state %d to %d differs from a full index", file, from, to);
            bad++;
        }
        free(updated);
        tmb_rm_db(db);
    }
    for (int i = 0; i < JSC_STATE_COUNT; i++) {
        if (graph[i]) {
            free(graph[i]);
            tmb_rm_db(kept[i]);
        }
    }
    th_rmtree(dir);
    return bad;
}

TEST(js_shared_object_member_name_updates_equal_full) {
    ASSERT_EQ(jsc_state_changes("pairs.ts", false), 0);
    ASSERT_EQ(jsc_state_changes("pairs.vue", true), 0);
    PASS();
}

/* The members go while another file has a function of the name: the calls that were
 * refused have no edge into the changed file, and find that function. A change in
 * the body of a member, or of a caller, is repaired without a full index. */
TEST(js_shared_object_member_name_change_is_a_full_update) {
    static const char both[] = "export const one = {run() { return 1; }};\n"
                               "export const two = {run() { return 2; }};\n";
    static const struct {
        const char *file;
        const char *text; /* NULL: the file is deleted */
        cbm_incremental_route_t route;
        int guess; /* edges of guess.ts onto run */
    } steps[] = {
        {"pairs.ts",
         "export const one = {run() { return 3; }};\n"
         "export const two = {run() { return 4; }};\n",
         CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, 0},
        {"guess.ts", "// moved\nexport function guess() { run(); }\n",
         CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, 0},
        {"pairs.ts", "export const one = 1;\nexport const two = 2;\n",
         CBM_INCREMENTAL_ROUTE_FORCED_FULL, 1},
        {"pairs.ts", both, CBM_INCREMENTAL_ROUTE_FORCED_FULL, 0},
        {"pairs.ts", NULL, CBM_INCREMENTAL_ROUTE_FORCED_FULL, 1},
        {"page.vue",
         "<script>\nexport const one = {run() { return 1; }};\n"
         "export const two = {run() { return 2; }};\n</script>\n",
         CBM_INCREMENTAL_ROUTE_FORCED_FULL, 0},
        {"page.vue", NULL, CBM_INCREMENTAL_ROUTE_FORCED_FULL, 1},
    };
    char dir[256];
    char db[320];
    char fresh[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
    snprintf(db, sizeof(db), "%s.db", dir);
    snprintf(fresh, sizeof(fresh), "%s_fresh.db", dir);
    tmb_write(dir, "pairs.ts", both);
    tmb_write(dir, "zone.ts", "export function run() {}\n");
    tmb_write(dir, "guess.ts", "export function guess() { run(); }\n");
    bool ok = tmb_index(dir, db, "1") == 0;
    for (size_t i = 0; i < sizeof(steps) / sizeof(steps[0]); i++) {
        if (steps[i].text) {
            tmb_write(dir, steps[i].file, steps[i].text);
        } else {
            char path[512];
            snprintf(path, sizeof(path), "%s/%s", dir, steps[i].file);
            remove(path);
        }
        ok = tmb_index(dir, db, "1") == 0 && ok;
        cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
        ok = tmb_index(dir, fresh, "1") == 0 && ok;
        char *updated = jsc_graph(db);
        char *built = jsc_graph(fresh);
        int guess = jsc_onto(db, "CALLS", "guess.ts", "run");
        bool same = updated && built && strcmp(updated, built) == 0;
        if (!same || guess != steps[i].guess || route != steps[i].route) {
            printf("\n  step %d: same %d, route %d (want %d), guess %d (want %d)", (int)i,
                   (int)same, (int)route, (int)steps[i].route, guess, steps[i].guess);
            ok = false;
        }
        free(updated);
        free(built);
        tmb_rm_db(fresh);
    }
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* Twice the same-named members in a file, twice the work to name them and to
 * join their calls: no member and no call reads all the rows of the file. */
TEST(js_same_named_object_members_join_grows_linearly) {
    enum { SMALL = 200, LINE = 64 };
    uint64_t work[2] = {0, 0};
    uint64_t naming[2] = {0, 0};
    int calls[2] = {0, 0};
    for (int big = 0; big < 2; big++) {
        char dir[256];
        char db[320];
        int members = SMALL << big;
        ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
        snprintf(db, sizeof(db), "%s.db", dir);
        char *text = malloc((size_t)(members + 2) * LINE);
        ASSERT_NOT_NULL(text);
        int at = snprintf(text, LINE, "class Store { put() {} }\n");
        for (int i = 0; i < members; i++) {
            at += snprintf(text + at, LINE, "const o%d = {act(s: Store) { s.put(); }};\n", i);
        }
        tmb_write(dir, "many.ts", text);
        free(text);
        cbm_js_callback_test_reset();
        cbm_pp_lsp_linear_fallback_rows_reset();
        int rc = tmb_index(dir, db, "1");
        work[big] = cbm_pp_lsp_scan_rows() + cbm_pp_lsp_index_lookups();
        naming[big] = cbm_js_callback_test_work();
        calls[big] = tmb_calls(db, "act", "put");
        tmb_rm_db(db);
        th_rmtree(dir);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(calls[big], members);
    }
    ASSERT_TRUE(work[0] > 0);
    ASSERT_TRUE(work[1] <= 3 * work[0]);
    /* One settle step a member and a binary search a function. */
    ASSERT_GTE(naming[0], SMALL);
    ASSERT_TRUE(naming[1] <= 3 * naming[0]);
    PASS();
}

/* ── A member call goes to the owner its receiver's variable names ────────
 * cbm_registry_receiver_name_pick: `store.put()` with no type for `store` and
 * several `put` in the project. It is a guess by the variable's name, and it is
 * the same on the sequential and the parallel route. */

typedef struct {
    const char *rel;
    const char *text;
} rnp_file_t;

enum { RNP_FILES = 6, RNP_LINE = 512 };

typedef struct {
    const char *name;
    rnp_file_t files[RNP_FILES];
    const char *caller; /* the calling definition's name */
    const char *callee; /* the called name */
    const char *want;   /* the end of the one target's QN; NULL: no edge. By the
                         * pick, or " [strategy]" behind it says by what. */
} rnp_shape_t;

/* Parents first: tmb_write makes no folder. */
static void rnp_write(const char *dir, const char *rel, const char *text) {
    char path[512];
    snprintf(path, sizeof(path), "%s/%s", dir, rel);
    for (char *p = path + strlen(dir) + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            (void)cbm_mkdir(path);
            *p = '/';
        }
    }
    tmb_write(dir, rel, text);
}

/* The CALLS edges as "source|target|strategy" lines, sorted. */
static char *rnp_graph(const char *db) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    char *all = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h,
                           "SELECT group_concat(x, char(10)) FROM (SELECT s.qualified_name || '|' "
                           "|| t.qualified_name || '|' || ifnull(json_extract(e.properties, "
                           "'$.strategy'), '') AS x FROM edges e JOIN nodes s ON s.id = "
                           "e.source_id JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' "
                           "ORDER BY x)",
                           -1, &st, NULL) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW) {
        const char *text = (const char *)sqlite3_column_text(st, 0);
        all = strdup(text ? text : "");
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return all;
}

/* Every CALLS edge from a definition named `caller` to one named `callee`, as
 * "target [strategy] " in `out`. */
static void rnp_targets(const char *db, const char *caller, const char *callee, char *out,
                        size_t cap) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    size_t len = 0;
    out[0] = '\0';
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h,
                           "SELECT t.qualified_name || ' [' || ifnull(json_extract(e.properties, "
                           "'$.strategy'), '') || '] ' FROM edges e JOIN nodes s ON s.id = "
                           "e.source_id JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' "
                           "AND s.name = ?1 AND t.name = ?2 ORDER BY 1",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, caller, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, callee, -1, SQLITE_STATIC);
        while (sqlite3_step(st) == SQLITE_ROW && len < cap) {
            len += (size_t)snprintf(out + len, cap - len, "%s",
                                    (const char *)sqlite3_column_text(st, 0));
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
}

/* The one edge that is wanted, or none when `want` is NULL. */
static bool rnp_expect(const char *db, const rnp_shape_t *shape, const char *when) {
    char got[RNP_LINE];
    rnp_targets(db, shape->caller, shape->callee, got, sizeof(got));
    bool ok = !shape->want && got[0] == '\0';
    if (shape->want) {
        char tail[RNP_LINE];
        int n = snprintf(tail, sizeof(tail),
                         strchr(shape->want, '[') ? "%s " : "%s [field_type_hint] ", shape->want);
        size_t len = strlen(got);
        const char *first = strstr(got, "] ");
        ok = n > 0 && len >= (size_t)n && strcmp(got + len - (size_t)n, tail) == 0 &&
             first == got + len - 2;
    }
    if (!ok) {
        printf("\n  %s, %s: want %s, got '%s'", shape->name, when,
               shape->want ? shape->want : "no edge", got);
    }
    return ok;
}

/* `shape` on both routes: the wanted edge, and the same CALLS on both. */
static bool rnp_holds(const rnp_shape_t *shape) {
    char dir[256];
    if (!tmb_repo(dir, sizeof(dir), TMB_FILLER)) {
        return false;
    }
    for (int i = 0; i < RNP_FILES && shape->files[i].rel; i++) {
        rnp_write(dir, shape->files[i].rel, shape->files[i].text);
    }
    static const char *const workers[] = {"1", "4"};
    static const char *const route[] = {"sequential", "parallel"};
    char *graph[2] = {NULL, NULL};
    bool ok = true;
    for (int w = 0; w < 2; w++) {
        char db[320];
        snprintf(db, sizeof(db), "%s_%d.db", dir, w);
        ok = tmb_index(dir, db, workers[w]) == 0 && ok;
        ok = rnp_expect(db, shape, route[w]) && ok;
        graph[w] = rnp_graph(db);
        tmb_rm_db(db);
    }
    if (!graph[0] || !graph[1] || strcmp(graph[0], graph[1]) != 0) {
        printf("\n  %s: the routes differ\n%s\n--\n%s", shape->name, graph[0] ? graph[0] : "",
               graph[1] ? graph[1] : "");
        ok = false;
    }
    free(graph[0]);
    free(graph[1]);
    th_rmtree(dir);
    return ok;
}

/* One update of `dir` against a fresh full index of it: the same CALLS, and the
 * wanted edge. */
static bool rnp_update_is_full(const char *dir, const char *db, const rnp_shape_t *shape,
                               const char *when, cbm_incremental_route_t want_route) {
    char fresh[320];
    snprintf(fresh, sizeof(fresh), "%s_fresh.db", dir);
    bool ok = tmb_index(dir, db, "1") == 0;
    cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
    ok = tmb_index(dir, fresh, "1") == 0 && ok;
    char *updated = rnp_graph(db);
    char *built = rnp_graph(fresh);
    if (!updated || !built || strcmp(updated, built) != 0) {
        printf("\n  %s: update\n%s\n  full\n%s", when, updated ? updated : "", built ? built : "");
        ok = false;
    }
    /* CBM_INCREMENTAL_ROUTE_NONE: any route */
    if (want_route != CBM_INCREMENTAL_ROUTE_NONE && route != want_route) {
        printf("\n  %s: route %d, want %d", when, (int)route, (int)want_route);
        ok = false;
    }
    free(updated);
    free(built);
    tmb_rm_db(fresh);
    return rnp_expect(db, shape, when) && ok;
}

/* `shape`, whose last file is the calling one, after a comment is added to that file. */
static bool rnp_update_holds(const rnp_shape_t *shape) {
    char dir[256];
    char db[320];
    char text[RNP_LINE];
    if (!tmb_repo(dir, sizeof(dir), 0)) {
        return false;
    }
    snprintf(db, sizeof(db), "%s.db", dir);
    const rnp_file_t *caller = NULL;
    for (int f = 0; f < RNP_FILES && shape->files[f].rel; f++) {
        caller = &shape->files[f];
        rnp_write(dir, caller->rel, caller->text);
    }
    bool ok = tmb_index(dir, db, "1") == 0 && rnp_expect(db, shape, "first index");
    snprintf(text, sizeof(text), "%s// a comment\n", caller->text);
    rnp_write(dir, caller->rel, text);
    ok = rnp_update_is_full(dir, db, shape, "caller changed", CBM_INCREMENTAL_ROUTE_NONE) && ok;
    tmb_rm_db(db);
    th_rmtree(dir);
    return ok;
}

static bool rnp_all_hold(const rnp_shape_t *shapes, size_t count) {
    bool ok = true;
    for (size_t i = 0; i < count; i++) {
        ok = rnp_holds(&shapes[i]) && ok;
    }
    return ok;
}

/* One owner of the name beside an unrelated one, once per language. Archive is
 * first in every order the name chain has. */
TEST(receiver_name_picks_its_owner_on_both_routes) {
    static const rnp_shape_t shapes[] = {
        {"C#",
         {{"Kit/Archive.cs", "namespace Kit {\n    public class Archive {\n"
                             "        public void Put(int v) { }\n    }\n}\n"},
          {"Kit/Store.cs", "namespace Kit {\n    public class Store {\n"
                           "        public void Put(int v) { }\n    }\n}\n"},
          {"App/Keeper.cs", "namespace App {\n    public class Keeper {\n"
                            "        public void Keep() {\n"
                            "            var store = Services.Resolve();\n"
                            "            store.Put(2);\n        }\n    }\n}\n"}},
         "Keep",
         "Put",
         ".Store.Put"},
        {"C# field prefix",
         {{"Kit/Archive.cs", "namespace Kit {\n    public class Archive {\n"
                             "        public void Put(int v) { }\n    }\n}\n"},
          {"Kit/Store.cs", "namespace Kit {\n    public class Store {\n"
                           "        public void Put(int v) { }\n    }\n}\n"},
          {"App/Keeper.cs", "namespace App {\n    public class Keeper {\n"
                            "        public void Keep() {\n"
                            "            var _store = Services.Resolve();\n"
                            "            _store.Put(2);\n        }\n    }\n}\n"}},
         "Keep",
         "Put",
         ".Store.Put"},
        {"Kotlin",
         {{"kit/Archive.kt", "package kit\n\nclass Archive {\n    fun put(v: Int) { }\n}\n"},
          {"kit/Store.kt", "package kit\n\nclass Store {\n    fun put(v: Int) { }\n}\n"},
          {"app/Keeper.kt", "package app\n\nclass Keeper {\n    fun keep() {\n"
                            "        val store = resolveIt()\n        store.put(2)\n    }\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"Java",
         {{"kit/Archive.java",
           "package kit;\n\npublic class Archive {\n    public void put(int v) { }\n}\n"},
          {"kit/Store.java",
           "package kit;\n\npublic class Store {\n    public void put(int v) { }\n}\n"},
          {"app/Keeper.java", "package app;\n\npublic class Keeper {\n    void keep() {\n"
                              "        var store = Services.resolve();\n"
                              "        store.put(2);\n    }\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"C++",
         {{"kit/archive.cpp", "class Archive {\npublic:\n  void put(int v) { held = v; }\n"
                              "  int held;\n};\n"},
          {"kit/store.cpp", "class Store {\npublic:\n  void put(int v) { held = v; }\n"
                            "  int held;\n};\n"},
          {"app/keeper.cpp", "void keep() {\n  auto store = resolve_it();\n  store.put(2);\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"Scala",
         {{"kit/Archive.scala", "package kit\n\nclass Archive {\n  def put(v: Int): Int = v\n}\n"},
          {"kit/Store.scala", "package kit\n\nclass Store {\n  def put(v: Int): Int = v\n}\n"},
          {"app/Keeper.scala", "package app\n\nclass Keeper {\n  def keep(): Unit = {\n"
                               "    val store = resolveIt()\n    store.put(2)\n  }\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"Ruby",
         {{"kit/archive.rb", "class Archive\n  def put(v)\n    v\n  end\nend\n"},
          {"kit/store.rb", "class Store\n  def put(v)\n    v\n  end\nend\n"},
          {"app/keeper.rb", "class Keeper\n  def keep(store)\n    store.put(2)\n  end\nend\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"Rust",
         {{"src/archive.rs", "pub struct Archive(pub u32);\n\nimpl Archive {\n"
                             "    pub fn put(&self) -> u32 {\n        self.0\n    }\n}\n"},
          {"src/store.rs", "pub struct Store(pub u32);\n\nimpl Store {\n"
                           "    pub fn put(&self) -> u32 {\n        self.0\n    }\n}\n"},
          {"src/lib.rs", "pub mod archive;\npub mod store;\n\n"
                         "pub fn keep(make: fn() -> u32) -> u32 {\n"
                         "    let call = |store| store.put();\n    call(make())\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
        {"Groovy",
         {{"kit/Archive.groovy", "package kit\n\nclass Archive {\n    def put(v) { v }\n}\n"},
          {"kit/Store.groovy", "package kit\n\nclass Store {\n    def put(v) { v }\n}\n"},
          {"app/Keeper.groovy", "package app\n\nclass Keeper {\n    def keep() {\n"
                                "        def store = resolveIt()\n        store.put(2)\n"
                                "    }\n}\n"}},
         "keep",
         "put",
         ".Store.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

#define RNP_JAVA_STORE(pkg) \
    "package " pkg ";\n\npublic class Store {\n    public void put(int v) { }\n}\n"
#define RNP_JAVA_KEEPER(pkg, imports)                              \
    "package " pkg ";\n\n" imports "public class Keeper {\n"       \
    "    void keep() {\n        var store = Services.resolve();\n" \
    "        store.put(2);\n    }\n}\n"
#define RNP_CS_ISTORE \
    "namespace Shop.Api {\n    public interface IStore {\n        void Put(int v);\n    }\n}\n"
#define RNP_CS_STORE(ns)                             \
    "namespace " ns " {\n    public class Store {\n" \
    "        public void Put(int v) { }\n    }\n}\n"
#define RNP_CS_KEEPER(head, ns)                                                          \
    head "namespace " ns " {\n    public class Keeper {\n        public void Keep() {\n" \
         "            var store = Services.Resolve();\n            store.Put(2);\n"      \
         "        }\n    }\n}\n"

/* Several owners of the name: the file's import decides, without one the
 * nearer module path, and between two that are equal in both their paths. */
TEST(receiver_name_ranks_several_owners) {
    static const rnp_shape_t shapes[] = {
        {"import over distance",
         {{"near/a/Store.java", RNP_JAVA_STORE("a")},
          {"far/z/Store.java", RNP_JAVA_STORE("z")},
          {"near/a/Keeper.java", RNP_JAVA_KEEPER("a", "import z.Store;\n\n")}},
         "keep",
         "put",
         ".far.z.Store.put"},
        {"distance",
         {{"biz/Store.java", RNP_JAVA_STORE("biz")},
          {"portal/service/Store.java", RNP_JAVA_STORE("portal.service")},
          {"portal/web/Keeper.java", RNP_JAVA_KEEPER("portal.web", "")}},
         "keep",
         "put",
         ".portal.service.Store.put"},
        {"two equal owners",
         {{"biz/Store.java", RNP_JAVA_STORE("biz")},
          {"portal/Store.java", RNP_JAVA_STORE("portal")},
          {"web/Keeper.java", RNP_JAVA_KEEPER("web", "")}},
         "keep",
         "put",
         ".biz.Store.put"},
        {"two equal owners beside an unrelated one",
         {{"biz/Store.java", RNP_JAVA_STORE("biz")},
          {"portal/Store.java", RNP_JAVA_STORE("portal")},
          {"web/Archive.java",
           "package web;\n\npublic class Archive {\n    public void put(int v) { }\n}\n"},
          {"web/Keeper.java", RNP_JAVA_KEEPER("web", "")}},
         "keep",
         "put",
         ".biz.Store.put"},
        {"class near, interface far",
         {{"Api/IStore.cs", RNP_CS_ISTORE},
          {"Impl/Store.cs", RNP_CS_STORE("Shop.Impl")},
          {"Impl/Keeper.cs", RNP_CS_KEEPER("", "Shop.Impl.Use")}},
         "Keep",
         "Put",
         ".Store.Put"},
        {"interface near, class far",
         {{"Api/IStore.cs", RNP_CS_ISTORE},
          {"Impl/Store.cs", RNP_CS_STORE("Shop.Impl")},
          {"Api/Keeper.cs", RNP_CS_KEEPER("", "Shop.Use")}},
         "Keep",
         "Put",
         ".IStore.Put"},
        {"interface and class equally far",
         {{"Api/IStore.cs", RNP_CS_ISTORE},
          {"Impl/Store.cs", RNP_CS_STORE("Shop.Impl")},
          {"Web/Keeper.cs", RNP_CS_KEEPER("", "Shop.Web")}},
         "Keep",
         "Put",
         ".Api.IStore.IStore.Put"},
        {"an owner in a language the caller cannot call",
         {{"biz/store.rb", "class Store\n  def put(v)\n    v\n  end\nend\n"},
          {"portal/Store.java", RNP_JAVA_STORE("portal")},
          {"web/Keeper.java", RNP_JAVA_KEEPER("web", "")}},
         "keep",
         "put",
         ".portal.Store.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

#define RNP_KT(pkg, cls) "package " pkg "\n\nclass " cls " {\n    fun put(v: Int) { }\n}\n"
#define RNP_KT_KEEPER(pkg, imports, recv)                              \
    "package " pkg "\n\n" imports "class Keeper {\n    fun keep() {\n" \
    "        val " recv " = resolveIt()\n        " recv ".put(2)\n    }\n}\n"
#define RNP_JAVA(pkg, cls) \
    "package " pkg ";\n\npublic class " cls " {\n    public void put(int v) { }\n}\n"
#define RNP_CS(ns, cls)                                                                        \
    "namespace " ns " {\n    public class " cls " {\n        public void Put(int v) { }\n    " \
    "}\n}\n"
#define RNP_CPP(cls) \
    "#pragma once\nclass " cls " {\npublic:\n  void put(int v) { held = v; }\n  int held;\n};\n"
#define RNP_CPP_KEEPER(includes) \
    includes "\nvoid keep() {\n  auto store = resolve_it();\n  store.put(2);\n}\n"
#define RNP_RS(cls)                                    \
    "pub struct " cls "(pub u32);\n\nimpl " cls " {\n" \
    "    pub fn put(&self) -> u32 {\n        self.0\n    }\n}\n"
#define RNP_RS_KEEP                             \
    "pub fn keep(make: fn() -> u32) -> u32 {\n" \
    "    let call = |store| store.put();\n    call(make())\n}\n"

/* An import that names a class whose words end with the receiver's goes before a
 * class of the receiver's very name that the file does not see. Archive has the
 * method as well and is no answer in any of them. */
TEST(receiver_name_takes_the_imported_class_it_abbreviates) {
    static const rnp_shape_t shapes[] = {
        {"Kotlin",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Store.kt", RNP_KT("b", "Store")},
          {"zz/FileStore.kt", RNP_KT("zz", "FileStore")},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.FileStore\n\n", "store")}},
         "keep",
         "put",
         ".FileStore.put"},
        {"Scala",
         {{"a/Archive.scala", "package a\n\nclass Archive {\n  def put(v: Int): Int = v\n}\n"},
          {"b/Store.scala", "package b\n\nclass Store {\n  def put(v: Int): Int = v\n}\n"},
          {"zz/FileStore.scala",
           "package zz\n\nclass FileStore {\n  def put(v: Int): Int = v\n}\n"},
          {"c/Keeper.scala", "package c\n\nimport zz.FileStore\n\nclass Keeper {\n"
                             "  def keep(store: FileStore) = store.put(2)\n}\n"}},
         "keep",
         "put",
         ".FileStore.put"},
        {"Groovy",
         {{"a/Archive.groovy", "package a\n\nclass Archive {\n    def put(v) { v }\n}\n"},
          {"b/Store.groovy", "package b\n\nclass Store {\n    def put(v) { v }\n}\n"},
          {"zz/FileStore.groovy", "package zz\n\nclass FileStore {\n    def put(v) { v }\n}\n"},
          {"c/Keeper.groovy", "package c\n\nimport zz.FileStore\n\nclass Keeper {\n"
                              "    def keep(FileStore store) { store.put(2) }\n}\n"}},
         "keep",
         "put",
         ".FileStore.put"},
        {"Java",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"b/Store.java", RNP_JAVA("b", "Store")},
          {"zz/FileStore.java", RNP_JAVA("zz", "FileStore")},
          {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import zz.FileStore;\n\n")}},
         "keep",
         "put",
         ".FileStore.put"},
        {"C#",
         {{"A/Archive.cs", RNP_CS("A", "Archive")},
          {"B/Store.cs", RNP_CS("B", "Store")},
          {"Zz/FileStore.cs", RNP_CS("Zz", "FileStore")},
          {"C/Keeper.cs", RNP_CS_KEEPER("using Zz;\n", "C")}},
         "Keep",
         "Put",
         ".FileStore.Put"},
        {"C++",
         {{"a/archive.h", RNP_CPP("Archive")},
          {"zed/store.h", RNP_CPP("Store")},
          {"kit/file_store.h", RNP_CPP("FileStore")},
          {"app/keeper.cpp", RNP_CPP_KEEPER("#include \"kit/file_store.h\"\n")}},
         "keep",
         "put",
         ".FileStore.put"},
        {"Rust",
         {{"src/archive.rs", RNP_RS("Archive")},
          {"src/b.rs", RNP_RS("Store")},
          {"src/zz.rs", RNP_RS("FileStore")},
          {"src/lib.rs", "pub mod archive;\npub mod b;\npub mod keeper;\npub mod zz;\n"},
          {"src/keeper.rs", "use crate::zz::FileStore;\n\n" RNP_RS_KEEP}},
         "keep",
         "put",
         ".FileStore.put"},
        {"Java, two classes of the name",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"c/old/FileStore.java", RNP_JAVA("c.old", "FileStore")},
          {"zz/FileStore.java", RNP_JAVA("zz", "FileStore")},
          {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import zz.FileStore;\n\n")}},
         "keep",
         "put",
         ".zz.FileStore.put"},
        {"Kotlin, two letters",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Db.kt", RNP_KT("b", "Db")},
          {"zz/AppDb.kt", RNP_KT("zz", "AppDb")},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.AppDb\n\n", "db")}},
         "keep",
         "put",
         ".AppDb.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

/* A class of the receiver's very name goes first where the file sees it: by an
 * import, in the file, or where the language reads the whole package. */
TEST(receiver_name_takes_its_own_class_where_the_file_sees_it) {
    static const rnp_shape_t shapes[] = {
        {"both imported",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"b/Store.java", RNP_JAVA("b", "Store")},
          {"a/FileStore.java", RNP_JAVA("a", "FileStore")},
          {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import a.FileStore;\nimport b.Store;\n\n")}},
         "keep",
         "put",
         ".b.Store.put"},
        {"Java, own package",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"c/Store.java", RNP_JAVA("c", "Store")},
          {"zz/FileStore.java", RNP_JAVA("zz", "FileStore")},
          {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import zz.FileStore;\n\n")}},
         "keep",
         "put",
         ".c.Store.put"},
        {"Kotlin, own file",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"zz/FileStore.kt", RNP_KT("zz", "FileStore")},
          {"c/Keeper.kt",
           RNP_KT_KEEPER("c", "import zz.FileStore\n\n", "store") "\nclass Store {\n"
                                                                  "    fun put(v: Int) { }\n}\n"}},
         "keep",
         "put",
         ".c.Keeper.Store.put"},
        {"C#, enclosing namespace",
         {{"A/Archive.cs", RNP_CS("A", "Archive")},
          {"Shop/Store.cs", RNP_CS("Shop", "Store")},
          {"Zz/FileStore.cs", RNP_CS("Zz", "FileStore")},
          {"Shop/Web/Keeper.cs", RNP_CS_KEEPER("using Zz;\n", "Shop.Web")}},
         "Keep",
         "Put",
         ".Shop.Store.Store.Put"},
        {"Rust, own module",
         {{"src/archive.rs", RNP_RS("Archive")},
          {"src/zz.rs", RNP_RS("FileStore")},
          {"src/lib.rs", "pub mod archive;\npub mod keeper;\npub mod zz;\n"},
          {"src/keeper.rs", "use crate::zz::FileStore;\n\n" RNP_RS("Store") "\n" RNP_RS_KEEP}},
         "keep",
         "put",
         ".keeper.Store.put"},
        {"Ruby, a require names a file",
         {{"lib/archive.rb", "class Archive\n  def put(v)\n    v\n  end\nend\n"},
          {"lib/store.rb", "class Store\n  def put(v)\n    v\n  end\nend\n"},
          {"lib/zz/file_store.rb", "class FileStore\n  def put(v)\n    v\n  end\nend\n"},
          {"lib/keeper.rb", "require_relative 'zz/file_store'\n\nclass Keeper\n"
                            "  def keep(store)\n    store.put(1)\n  end\nend\n"}},
         "keep",
         "put",
         ".lib.store.Store.put"},
        {"Java, import of the whole package",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"c/old/Store.java", RNP_JAVA("c.old", "Store")},
          {"z/Store.java", RNP_JAVA("z", "Store")},
          {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import z.*;\n\n")}},
         "keep",
         "put",
         ".z.Store.put"},
        {"a Kotlin file called differently from its class",
         {{"aa/Archive.kt", RNP_KT("aa", "Archive")},
          {"kit/Model.kt", RNP_KT("kit", "Store")},
          {"web/Store.kt", RNP_KT("web", "Store")},
          {"web/Keeper.kt", RNP_KT_KEEPER("web", "import kit.Store\n\n", "store")}},
         "keep",
         "put",
         ".kit.Model.Store.put"},
        {"an include reaches its header, not the folder called like it",
         {{"kit/archive.h", RNP_CPP("Archive")},
          {"kit/store.h", RNP_CPP("Store")},
          {"kit/store/Base.h", RNP_CPP("Store")},
          {"app/keeper.cpp", RNP_CPP_KEEPER("#include \"../kit/store.h\"\n")}},
         "keep",
         "put",
         ".kit.store.Store.put"},
        {"an include reaches the source of its header",
         {{"include/store.h", "#pragma once\nclass Store {\npublic:\n  void put(int v);\n"
                              "  int held;\n};\n"},
          {"src/store.cpp", "#include \"../include/store.h\"\n\n"
                            "void Store::put(int v) { held = v; }\n"},
          {"app/archive.h", RNP_CPP("Archive")},
          {"app/old/store.cpp", RNP_CPP("FileStore") "\n"},
          {"app/file_store.h", RNP_CPP("FileStore")},
          {"app/keeper.cpp", RNP_CPP_KEEPER("#include \"../include/store.h\"\n"
                                            "#include \"file_store.h\"\n")}},
         "keep",
         "put",
         ".src.store.Store.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

#define RNP_SCALA(pkg, cls) "package " pkg "\n\nclass " cls " {\n  def put(v: Int): Int = v\n}\n"
#define RNP_SCALA_KEEPER(pkg, imports) \
    "package " pkg "\n\n" imports "class Keeper {\n  def keep(store: Lib) = store.put(2)\n}\n"
#define RNP_GROOVY(pkg, cls) "package " pkg "\n\nclass " cls " {\n    def put(v) { v }\n}\n"
#define RNP_GROOVY_KEEPER(pkg, imports) \
    "package " pkg "\n\n" imports "class Keeper {\n    def keep(store) { store.put(2) }\n}\n"

/* What a file sees besides the classes that its imports name: a whole package, and its
 * own package in every source tree. Each import answers for itself. The calling file
 * comes last. */
static const rnp_shape_t rnp_seen[] = {
    {"Java, the package by a wildcard",
     {{"src/a/Archive.java", RNP_JAVA("a", "Archive")},
      {"src/bay/Alpha.java", RNP_JAVA("bay", "Alpha")},
      {"src/bay/Store.java", RNP_JAVA("bay", "Store")},
      {"src/zz/FileStore.java", RNP_JAVA("zz", "FileStore")},
      {"src/c/Keeper.java", RNP_JAVA_KEEPER("c", "import bay.*;\nimport zz.FileStore;\n\n")}},
     "keep",
     "put",
     ".bay.Store.put"},
    {"Kotlin, the package by a wildcard",
     {{"src/a/Archive.kt", RNP_KT("a", "Archive")},
      {"src/bay/Alpha.kt", RNP_KT("bay", "Alpha")},
      {"src/bay/Store.kt", RNP_KT("bay", "Store")},
      {"src/zz/FileStore.kt", RNP_KT("zz", "FileStore")},
      {"src/c/Keeper.kt", RNP_KT_KEEPER("c", "import bay.*\nimport zz.FileStore\n\n", "store")}},
     "keep",
     "put",
     ".bay.Store.Store.put"},
    {"Scala, the package by a wildcard",
     {{"src/a/Archive.scala", RNP_SCALA("a", "Archive")},
      {"src/bay/Alpha.scala", RNP_SCALA("bay", "Alpha")},
      {"src/bay/Store.scala", RNP_SCALA("bay", "Store")},
      {"src/zz/FileStore.scala", RNP_SCALA("zz", "FileStore")},
      {"src/c/Keeper.scala", RNP_SCALA_KEEPER("c", "import bay._\nimport zz.FileStore\n\n")}},
     "keep",
     "put",
     ".bay.Store.Store.put"},
    {"Groovy, the package by a wildcard",
     {{"a/Archive.groovy", RNP_GROOVY("a", "Archive")},
      {"bay/Store.groovy", RNP_GROOVY("bay", "Store")},
      {"zz/FileStore.groovy", RNP_GROOVY("zz", "FileStore")},
      {"c/Keeper.groovy", RNP_GROOVY_KEEPER("c", "import bay.*\nimport zz.FileStore\n\n")}},
     "keep",
     "put",
     ".bay.Store.Store.put"},
    {"Rust, the module by a wildcard",
     {{"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
      {"src/archive.rs", RNP_RS("Archive")},
      {"src/b.rs", RNP_RS("Store")},
      {"src/zz.rs", RNP_RS("FileStore")},
      {"src/lib.rs", "pub mod archive;\npub mod b;\npub mod keeper;\npub mod zz;\n"},
      {"src/keeper.rs", "use crate::b::*;\nuse crate::zz::FileStore;\n\n" RNP_RS_KEEP}},
     "keep",
     "put",
     ".b.Store.put"},
    {"Rust, a class under another path",
     {{"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
      {"src/archive.rs", RNP_RS("Archive")},
      {"src/b.rs", RNP_RS("Store")},
      {"src/zz.rs", RNP_RS("FileStore")},
      {"src/lib.rs", "pub mod archive;\nmod b;\npub mod keeper;\npub mod zz;\npub use b::Store;\n"},
      {"src/keeper.rs", "use crate::zz::FileStore;\nuse crate::Store;\n\n" RNP_RS_KEEP}},
     "keep",
     "put",
     ".b.Store.put"},
    {"Java, a class inside a class of the package",
     {{"a/Archive.java", RNP_JAVA("a", "Archive")},
      {"bay/Store.java", RNP_JAVA("bay", "Store")},
      {"c/Aside.java", "package c;\n\npublic class Aside {\n    static class Store {\n"
                       "        void put(int v) { }\n    }\n}\n"},
      {"c/Keeper.java", RNP_JAVA_KEEPER("c", "import bay.*;\n\n")}},
     "keep",
     "put",
     ".bay.Store.put"},
    {"Java, one import ends beside the class and another names it",
     {{"aa/Archive.java", RNP_JAVA("aa", "Archive")},
      {"core/dom/Store.java", RNP_JAVA("core.dom", "Store")},
      {"web/util/Store.java", RNP_JAVA("web.util", "Store")},
      {"web/util/Helper.java", RNP_JAVA("web.util", "Helper")},
      {"web/ui/Keeper.java",
       RNP_JAVA_KEEPER("web.ui", "import web.util.*;\nimport core.dom.Store;\n\n")}},
     "keep",
     "put",
     ".core.dom.Store.put"},
    {"Kotlin, one import ends beside the class and another names it",
     {{"aa/Archive.kt", RNP_KT("aa", "Archive")},
      {"core/dom/Store.kt", RNP_KT("core.dom", "Store")},
      {"web/util/Store.kt", RNP_KT("web.util", "Store")},
      {"web/util/Helper.kt", RNP_KT("web.util", "Helper")},
      {"web/ui/Keeper.kt",
       RNP_KT_KEEPER("web.ui", "import web.util.Helper\nimport core.dom.Store\n\n", "store")}},
     "keep",
     "put",
     ".core.dom.Store.Store.put"},
    {"Java, the tests of a package",
     {{"src/main/java/a/Archive.java", RNP_JAVA("a", "Archive")},
      {"src/main/java/app/Store.java", RNP_JAVA("app", "Store")},
      {"src/main/java/zz/FileStore.java", RNP_JAVA("zz", "FileStore")},
      {"src/test/java/app/Keeper.java", RNP_JAVA_KEEPER("app", "import zz.FileStore;\n\n")}},
     "keep",
     "put",
     ".app.Store.put"},
    {"Kotlin, the package in another module",
     {{"kit/src/main/kotlin/a/Archive.kt", RNP_KT("a", "Archive")},
      {"kit/src/main/kotlin/app/Store.kt", RNP_KT("app", "Store")},
      {"kit/src/main/kotlin/zz/FileStore.kt", RNP_KT("zz", "FileStore")},
      {"web/src/main/kotlin/app/Keeper.kt",
       RNP_KT_KEEPER("app", "import zz.FileStore\n\n", "store")}},
     "keep",
     "put",
     ".app.Store.Store.put"},
};
enum { RNP_SEEN = (int)(sizeof(rnp_seen) / sizeof(rnp_seen[0])) };

TEST(receiver_name_takes_what_the_file_sees_first) {
    ASSERT_TRUE(rnp_all_hold(rnp_seen, RNP_SEEN));
    PASS();
}

/* `import zz.DiskSink as Store`: in that file Store is DiskSink. */
TEST(receiver_name_follows_an_alias_of_the_import) {
    static const rnp_shape_t shapes[] = {
        {"Kotlin alias",
         {{"src/a/Archive.kt", RNP_KT("a", "Archive")},
          {"src/b/Store.kt", RNP_KT("b", "Store")},
          {"src/zz/DiskSink.kt", RNP_KT("zz", "DiskSink")},
          {"src/c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.DiskSink as Store\n\n", "store")}},
         "keep",
         "put",
         ".DiskSink.put"},
        {"Rust alias",
         {{"src/archive.rs", RNP_RS("Archive")},
          {"src/b.rs", RNP_RS("Store")},
          {"src/zz.rs", RNP_RS("DiskSink")},
          {"src/lib.rs", "pub mod archive;\npub mod b;\npub mod keeper;\npub mod zz;\n"},
          {"src/keeper.rs", "use crate::zz::DiskSink as Store;\n\n" RNP_RS_KEEP}},
         "keep",
         "put",
         ".DiskSink.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

/* What an import does not say: nothing about the other classes of its file,
 * nothing about a name that only starts like the class or is longer than it, and
 * nothing about a receiver of one letter or one that is a type itself. */
TEST(receiver_name_reads_no_more_into_an_import) {
    static const rnp_shape_t shapes[] = {
        {"another class of the imported file",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Store.kt", RNP_KT("b", "Store")},
          {"zz/Opener.kt", "package zz\n\nclass Opener {\n    fun open(): Int = 1\n}\n\n"
                           "class FileStore {\n    fun put(v: Int) { }\n}\n"},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.Opener\n\n", "store")}},
         "keep",
         "put",
         ".b.Store.Store.put"},
        {"a class whose name starts like the receiver",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Index.kt", RNP_KT("b", "Index")},
          {"zz/IndexScheduler.kt", RNP_KT("zz", "IndexScheduler")},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.IndexScheduler\n\n", "index")}},
         "keep",
         "put",
         ".b.Index.Index.put"},
        {"a receiver longer than the class",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Service.kt", RNP_KT("b", "Service")},
          {"zz/Queue.kt", RNP_KT("zz", "Queue")},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import zz.Queue\n\n", "userService")}},
         "keep",
         "put",
         ".Queue.put [suffix_match]"},
        {"a type as the receiver",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Store.kt", RNP_KT("b", "Ledger")},
          {"zz/FileStore.kt", RNP_KT("zz", "FileStore")},
          {"c/Keeper.kt", "package c\n\nimport zz.FileStore\n\nclass Keeper {\n"
                          "    fun keep() {\n        Store.put(2)\n    }\n}\n"}},
         "keep",
         "put",
         ".FileStore.put [suffix_match]"},
        {"an Objective-C header of another class",
         {{"a/Archive.m", "@implementation Archive\n- (void)put:(int)v { }\n@end\n"},
          {"b/Store.m", "@implementation Store\n- (void)put:(int)v { }\n@end\n"},
          {"b/FileStore.h", "@interface FileStore : NSObject\n- (void)put:(int)v;\n@end\n"},
          {"b/FileStore.m", "#import \"FileStore.h\"\n@implementation FileStore\n"
                            "- (void)put:(int)v { }\n@end\n"},
          {"b/Keeper.m", "#import \"FileStore.h\"\n@implementation Keeper\n"
                         "- (void)keep { id store = [Lib resolve]; [store put:2]; }\n@end\n"}},
         "keep",
         "put",
         ".b.Store.Store.put"},
        {"a receiver of one letter",
         {{"a/T.kt", RNP_KT("a", "T")},
          {"b/Big.kt", RNP_KT("b", "Big")},
          {"c/Keeper.kt", RNP_KT_KEEPER("c", "import b.Big\n\n", "t")}},
         "keep",
         "put",
         ".b.Big.Big.put [suffix_match]"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

/* A method of a `.m` file is a target by the receiver's name on both routes, without a
 * type and with one that two files implement. */
TEST(receiver_name_of_an_objective_c_message) {
    static const rnp_shape_t shapes[] = {
        {"no type",
         {{"a/Archive.m", "@implementation Archive\n- (void)put:(int)v { }\n@end\n"},
          {"b/Store.h", "@interface Store\n- (void)put:(int)v;\n@end\n"},
          {"b/Store.m", "@implementation Store\n- (void)put:(int)v { }\n@end\n"},
          {"c/Keeper.m", "#import \"../b/Store.h\"\n@implementation Keeper\n"
                         "- (void)keep { id store = [Lib resolve]; [store put:2]; }\n@end\n"}},
         "keep",
         "put",
         ".b.Store.Store.put"},
        {"a type that two files implement",
         {{"a/Archive.m", "@implementation Archive\n- (void)put:(int)v { }\n@end\n"},
          {"b/Store.h", "@interface Store : NSObject\n- (void)put:(int)v;\n@end\n"},
          {"b/Store.m", "#import \"Store.h\"\n@implementation Store\n"
                        "- (void)put:(int)v { }\n@end\n"},
          {"q/Store.m", "@implementation Store\n- (void)put:(int)v { }\n@end\n"},
          {"b/Keeper.m", "#import \"Store.h\"\n@implementation Keeper\n"
                         "- (void)keep:(Store *)store { [store put:2]; }\n@end\n"}},
         "keep",
         "put",
         ".b.Store.Store.put"},
    };
    bool ok = rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0]));
    ok = rnp_update_holds(&shapes[1]) && ok;
    ASSERT_TRUE(ok);
    PASS();
}

/* `node.visit(v)` inside Node.visit, another Node elsewhere: the caller is the
 * nearest owner of the name, so the call is its own and no edge is written. */
TEST(receiver_name_ranks_the_caller_as_well) {
    static const rnp_shape_t shapes[] = {
        {"Ruby recursion",
         {{"lib/graph/node.rb",
           "module Graph\n  class Node\n    def visit(v)\n      v\n    end\n  end\nend\n"},
          {"lib/tree/node.rb",
           "module Tree\n  class Node\n    def visit(v)\n"
           "      @children.each { |node| node.visit(v) }\n    end\n  end\nend\n"}},
         "visit",
         "visit",
         NULL},
        {"Groovy recursion",
         {{"graph/Node.groovy", "package graph\n\nclass Node {\n    def visit(v) { v }\n}\n"},
          {"tree/Node.groovy",
           "package tree\n\nclass Node {\n    def children\n"
           "    def visit(v) { children.each { node -> node.visit(v) } }\n}\n"}},
         "visit",
         "visit",
         NULL},
        {"the caller is the only owner",
         {{"lib/archive.rb", "class Archive\n  def put(v)\n    v\n  end\nend\n"},
          {"lib/store.rb", "class Store\n  def put(v)\n    store.put(v)\n  end\nend\n"}},
         "put",
         "put",
         NULL},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

#define RNP_RB(cls) "class " cls "\n  def put(v)\n    v\n  end\nend\n"
#define RNP_RB_KEEPER "class Keeper\n  def keep(store)\n    store.put(1)\n  end\nend\n"

/* A class that only the tests have is what a test means by the name, and not
 * what other code means by it. */
TEST(receiver_name_of_a_test_class_is_for_tests) {
    static const rnp_shape_t shapes[] = {
        {"caller outside tests",
         {{"app/file_store.rb", RNP_RB("FileStore")},
          {"app/other.rb", RNP_RB("Other")},
          {"spec/support/store.rb", RNP_RB("Store")},
          {"app/keeper.rb", RNP_RB_KEEPER}},
         "keep",
         "put",
         ".FileStore.put [suffix_match]"},
        {"caller in a test",
         {{"app/file_store.rb", RNP_RB("FileStore")},
          {"app/other.rb", RNP_RB("Other")},
          {"spec/support/store.rb", RNP_RB("Store")},
          {"spec/keeper_spec.rb", RNP_RB_KEEPER}},
         "keep",
         "put",
         ".Store.put"},
    };
    ASSERT_TRUE(rnp_all_hold(shapes, sizeof(shapes) / sizeof(shapes[0])));
    PASS();
}

#define RNP_KT_TWIN "package kit\n\nclass Store {\n    fun put(v: Int) { }\n}\n"
#define RNP_KT_TWIN_KEEPER(note)                               \
    "package app\n\nimport kit.Store\n\nclass Keeper {\n" note \
    "    fun keep() {\n        val store = resolveIt()\n        store.put(2)\n    }\n}\n"

/* Two source trees with one class each of the same package, and the one import
 * that names both. */
TEST(receiver_name_of_kotlin_twins) {
    static const rnp_shape_t twins = {"Kotlin twins",
                                      {{"v1/Store.kt", RNP_KT_TWIN},
                                       {"v2/Store.kt", RNP_KT_TWIN},
                                       {"web/Keeper.kt", RNP_KT_TWIN_KEEPER("")}},
                                      "keep",
                                      "put",
                                      ".v1.Store.Store.put"};
    ASSERT_TRUE(rnp_holds(&twins));
    PASS();
}

/* An update gives what a full index gives: for a change of the calling file
 * alone, and when a second owner of the name comes and goes. */
TEST(receiver_name_pick_update_equals_full) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
    snprintf(db, sizeof(db), "%s.db", dir);
    rnp_write(dir, "biz/Archive.java",
              "package biz;\n\npublic class Archive {\n    public void put(int v) { }\n}\n");
    rnp_write(dir, "portal/Store.java", RNP_JAVA_STORE("portal"));
    rnp_write(dir, "web/Keeper.java", RNP_JAVA_KEEPER("web", ""));
    rnp_shape_t one = {.name = "one owner", .caller = "keep", .callee = "put"};
    one.want = ".portal.Store.put";
    rnp_shape_t two = {.name = "two owners", .caller = "keep", .callee = "put"};
    two.want = ".biz.Store.put";
    bool ok = tmb_index(dir, db, "1") == 0 && rnp_expect(db, &one, "first index");

    rnp_write(dir, "web/Keeper.java", RNP_JAVA_KEEPER("web", "// a comment\n"));
    ok =
        rnp_update_is_full(dir, db, &one, "caller changed", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) &&
        ok;
    cbm_pipeline_incremental_test_force_legacy_partial_once();
    rnp_write(dir, "web/Keeper.java", RNP_JAVA_KEEPER("web", "// another comment\n"));
    ok = rnp_update_is_full(dir, db, &one, "caller changed, stored graph",
                            CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL) &&
         ok;
    rnp_write(dir, "biz/Store.java", RNP_JAVA_STORE("biz"));
    ok = rnp_update_is_full(dir, db, &two, "a second owner comes",
                            CBM_INCREMENTAL_ROUTE_FORCED_FULL) &&
         ok;
    char second[512];
    snprintf(second, sizeof(second), "%s/biz/Store.java", dir);
    ok = remove(second) == 0 && ok;
    ok = rnp_update_is_full(dir, db, &one, "the second owner goes", CBM_INCREMENTAL_ROUTE_NONE) &&
         ok;
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

typedef struct {
    const char *name;
    const char *ext;
    const char *other; /* a third class that has the method */
    const char *owner; /* the class Store; "%s": its method */
    const char *method;
    const char *caller;
} rnp_pair_t;

/* Two equal owners; one of them loses the method, or its file goes. The caller's
 * file is not touched. `gone` is the owner that changes: 0 the one the call goes
 * to, 1 the other. */
static bool rnp_owner_goes(const rnp_pair_t *pair, int gone, bool whole_file) {
    static const char *const folder[] = {"biz", "portal"};
    char dir[256];
    char db[320];
    char rel[2][64];
    char text[512];
    if (!tmb_repo(dir, sizeof(dir), 0)) {
        return false;
    }
    snprintf(db, sizeof(db), "%s.db", dir);
    snprintf(rel[0], sizeof(rel[0]), "web/keeper.%s", pair->ext);
    rnp_write(dir, rel[0], pair->caller);
    snprintf(rel[0], sizeof(rel[0]), "web/zz_archive.%s", pair->ext);
    rnp_write(dir, rel[0], pair->other);
    for (int i = 0; i < 2; i++) {
        snprintf(rel[i], sizeof(rel[i]), "%s/store.%s", folder[i], pair->ext);
        snprintf(text, sizeof(text), pair->owner, pair->method);
        rnp_write(dir, rel[i], text);
    }
    rnp_shape_t shape = {.name = pair->name, .caller = "keep", .callee = "put"};
    shape.want = ".Store.put";
    bool ok = tmb_index(dir, db, "1") == 0 && rnp_expect(db, &shape, "first index");
    if (whole_file) {
        char path[512];
        snprintf(path, sizeof(path), "%s/%s", dir, rel[gone]);
        ok = remove(path) == 0 && ok;
    } else {
        snprintf(text, sizeof(text), pair->owner, "");
        rnp_write(dir, rel[gone], text);
    }
    char when[64];
    snprintf(when, sizeof(when), "%s %s goes", folder[gone], whole_file ? "file" : "method");
    ok = rnp_update_is_full(dir, db, &shape, when, CBM_INCREMENTAL_ROUTE_NONE) && ok;
    tmb_rm_db(db);
    th_rmtree(dir);
    return ok;
}

/* The caller of two equal owners has an edge into the file of the one it goes to,
 * so an update that takes this one away reads the caller again. */
TEST(receiver_name_pick_update_when_an_equal_owner_goes) {
    static const rnp_pair_t pairs[] = {
        {"Ruby", "rb", "class Archive\n  def put(v)\n    v\n  end\nend\n",
         "class Store\n%s  def load(v)\n    v\n  end\nend\n", "  def put(v)\n    v\n  end\n",
         RNP_RB_KEEPER},
        {"C++", "cpp",
         "class Archive {\npublic:\n  void put(int v) { held = v; }\n  int held;\n};\n",
         "class Store {\npublic:\n%s  void load(int v) { held = v; }\n  int held;\n};\n",
         "  void put(int v) { held = v; }\n",
         "void keep() {\n  auto store = resolve_it();\n  store.put(2);\n}\n"},
        {"Groovy", "groovy", "class Archive {\n    def put(v) { v }\n}\n",
         "class Store {\n%s    def load(v) { v }\n}\n", "    def put(v) { v }\n",
         "class Keeper {\n    def keep() {\n        def store = resolveIt()\n"
         "        store.put(2)\n    }\n}\n"},
        {"Kotlin", "kt", "class Archive {\n    fun put(v: Int) { }\n}\n",
         "class Store {\n%s    fun load(v: Int) { }\n}\n", "    fun put(v: Int) { }\n",
         "class Keeper {\n    fun keep() {\n        val store = resolveIt()\n"
         "        store.put(2)\n    }\n}\n"},
        {"Java", "java", "class Archive {\n    public void put(int v) { }\n}\n",
         "class Store {\n%s    public void load(int v) { }\n}\n",
         "    public void put(int v) { }\n",
         "class Keeper {\n    void keep() {\n        var store = Services.resolve();\n"
         "        store.put(2);\n    }\n}\n"},
    };
    bool ok = true;
    for (size_t i = 0; i < sizeof(pairs) / sizeof(pairs[0]); i++) {
        for (int gone = 0; gone < 2; gone++) {
            ok = rnp_owner_goes(&pairs[i], gone, false) && ok;
            ok = rnp_owner_goes(&pairs[i], gone, true) && ok;
        }
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* The Kotlin twins again: the calling file alone changes. */
TEST(receiver_name_of_kotlin_twins_update_equals_full) {
    char dir[256];
    char db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
    snprintf(db, sizeof(db), "%s.db", dir);
    rnp_write(dir, "v1/Store.kt", RNP_KT_TWIN);
    rnp_write(dir, "v2/Store.kt", RNP_KT_TWIN);
    rnp_write(dir, "web/Keeper.kt", RNP_KT_TWIN_KEEPER(""));
    rnp_shape_t twins = {.name = "Kotlin twins", .caller = "keep", .callee = "put"};
    twins.want = ".v1.Store.Store.put";
    bool ok = tmb_index(dir, db, "1") == 0 && rnp_expect(db, &twins, "first index");
    rnp_write(dir, "web/Keeper.kt", RNP_KT_TWIN_KEEPER("    // a comment\n"));
    ok = rnp_update_is_full(dir, db, &twins, "caller changed",
                            CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) &&
         ok;
    tmb_rm_db(db);
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* The same for an update of the calling file alone. */
TEST(receiver_name_takes_what_the_file_sees_first_in_an_update) {
    bool ok = true;
    for (int i = 0; i < RNP_SEEN; i++) {
        ok = rnp_update_holds(&rnp_seen[i]) && ok;
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* The imports weigh the same in an update: the calling file changes, the class of
 * its own package comes and goes. */
TEST(receiver_name_by_the_imports_update_equals_full) {
    static const struct {
        const char *ext;
        rnp_file_t files[3];
        const char *own;
        const char *caller;
        const char *changed;
    } langs[] = {
        {"kt",
         {{"a/Archive.kt", RNP_KT("a", "Archive")},
          {"b/Store.kt", RNP_KT("b", "Store")},
          {"zz/FileStore.kt", RNP_KT("zz", "FileStore")}},
         RNP_KT("c", "Store"),
         RNP_KT_KEEPER("c", "import zz.FileStore\n\n", "store"),
         RNP_KT_KEEPER("c", "import zz.FileStore\n\n// a comment\n", "store")},
        {"java",
         {{"a/Archive.java", RNP_JAVA("a", "Archive")},
          {"b/Store.java", RNP_JAVA("b", "Store")},
          {"zz/FileStore.java", RNP_JAVA("zz", "FileStore")}},
         RNP_JAVA("c", "Store"),
         RNP_JAVA_KEEPER("c", "import zz.FileStore;\n\n"),
         RNP_JAVA_KEEPER("c", "import zz.FileStore;\n\n// a comment\n")},
    };
    bool ok = true;
    for (size_t i = 0; i < sizeof(langs) / sizeof(langs[0]); i++) {
        char dir[256];
        char db[320];
        char keeper[64];
        char own[64];
        char path[512];
        ASSERT_TRUE(tmb_repo(dir, sizeof(dir), 0));
        snprintf(db, sizeof(db), "%s.db", dir);
        snprintf(keeper, sizeof(keeper), "c/Keeper.%s", langs[i].ext);
        snprintf(own, sizeof(own), "c/Store.%s", langs[i].ext);
        for (int f = 0; f < 3; f++) {
            rnp_write(dir, langs[i].files[f].rel, langs[i].files[f].text);
        }
        rnp_write(dir, keeper, langs[i].caller);
        rnp_shape_t imported = {.name = langs[i].ext, .caller = "keep", .callee = "put"};
        imported.want = ".FileStore.put";
        rnp_shape_t near_own = {.name = langs[i].ext, .caller = "keep", .callee = "put"};
        near_own.want = ".Store.put";
        ok = tmb_index(dir, db, "1") == 0 && rnp_expect(db, &imported, "first index") && ok;
        rnp_write(dir, keeper, langs[i].changed);
        ok = rnp_update_is_full(dir, db, &imported, "caller changed",
                                CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) &&
             ok;
        rnp_write(dir, own, langs[i].own);
        ok = rnp_update_is_full(dir, db, &near_own, "a class of the package comes",
                                CBM_INCREMENTAL_ROUTE_NONE) &&
             ok;
        snprintf(path, sizeof(path), "%s/%s", dir, own);
        ok = remove(path) == 0 && ok;
        ok = rnp_update_is_full(dir, db, &imported, "the class of the package goes",
                                CBM_INCREMENTAL_ROUTE_NONE) &&
             ok;
        tmb_rm_db(db);
        th_rmtree(dir);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* The steps of one pick among `owners` classes Store that all hold `put`. */
static uint64_t rnp_steps(int owners) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    for (int i = 0; i < owners; i++) {
        char qn[96];
        snprintf(qn, sizeof(qn), "proj.m%03d.Store.put", i);
        cbm_registry_add_lang(r, "put", qn, "Method", CBM_LANG_JAVA, false);
        (void)cbm_gbuf_upsert_node(gb, "Method", "put", qn, "m/Store.java", 1, 2, "{}");
    }
    cbm_resolution_t chain = {"proj.m000.Store.put", "suffix_match", 0.5, owners};
    (void)cbm_lsp_work_take();
    cbm_resolution_t got = cbm_registry_receiver_name_pick(
        r, gb, chain, "store.put", "proj.m001.Keeper", NULL, NULL, 0, CBM_LANG_JAVA, false);
    uint64_t steps = cbm_lsp_work_take();
    bool right = got.qualified_name && strcmp(got.qualified_name, "proj.m001.Store.put") == 0;
    cbm_gbuf_free(gb);
    cbm_registry_free(r);
    return right ? steps : 0;
}

/* The pick reads each owner a fixed number of times. */
TEST(receiver_name_pick_work_is_linear_in_the_owners) {
    uint64_t some = rnp_steps(50);
    uint64_t twice = rnp_steps(100);
    ASSERT_GT(some, 0);
    ASSERT_GT(twice, 0);
    ASSERT_LTE(twice, 2 * some + 8);
    PASS();
}

/* The steps of `calls` picks in one calling file with `imports` imports, the last
 * of which names the class. */
static uint64_t rnp_import_steps(int calls, int imports, CBMLanguage lang) {
    enum { RNP_IMPORTS = 200 };
    static char names[RNP_IMPORTS][32];
    const char *keys[RNP_IMPORTS];
    const char *vals[RNP_IMPORTS];
    for (int i = 0; i < imports; i++) {
        snprintf(names[i], sizeof(names[i]), "proj.m.Other%d", i);
        vals[i] = names[i];
        keys[i] = names[i] + strlen("proj.m.");
    }
    vals[imports - 1] = "proj.zz.FileStore";
    keys[imports - 1] = "FileStore";
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    static const char *const qns[] = {"proj.a.Archive.put", "proj.b.Store.put",
                                      "proj.zz.FileStore.put"};
    static const char *const files[] = {"a/Archive.x", "b/Store.x", "zz/FileStore.x"};
    for (int i = 0; i < 3; i++) {
        cbm_registry_add_lang(r, "put", qns[i], "Method", lang, false);
        (void)cbm_gbuf_upsert_node(gb, "Method", "put", qns[i], files[i], 1, 2, "{}");
    }
    cbm_resolution_t chain = {qns[0], "suffix_match", 0.5, 3};
    bool right = true;
    (void)cbm_lsp_work_take();
    cbm_registry_caller_file_begin(gb, "c/Keeper.x");
    for (int i = 0; i < calls; i++) {
        cbm_resolution_t got = cbm_registry_receiver_name_pick(
            r, gb, chain, "store.put", "proj.c.Keeper", keys, vals, imports, lang, false);
        right = right && got.qualified_name && strcmp(got.qualified_name, qns[2]) == 0;
    }
    cbm_registry_caller_file_end();
    uint64_t steps = cbm_lsp_work_take();
    cbm_gbuf_free(gb);
    cbm_registry_free(r);
    return right ? steps : 0;
}

/* The imports are read once per calling file and owner, whatever the number of its
 * calls, and that reading is linear in them. */
TEST(receiver_name_pick_reads_the_imports_once_per_file) {
    uint64_t one = rnp_import_steps(1, 200, CBM_LANG_JAVA);
    uint64_t many = rnp_import_steps(50, 200, CBM_LANG_JAVA);
    uint64_t half = rnp_import_steps(1, 100, CBM_LANG_JAVA);
    ASSERT_GT(one, 0);
    ASSERT_GT(many, 0);
    ASSERT_GT(half, 0);
    ASSERT_LTE(many, one + 50 * 3);
    ASSERT_LTE(one, 2 * half + 8);
    PASS();
}

/* The languages without the pick keep the answer of the name chain. */
TEST(receiver_name_pick_leaves_five_languages_out) {
    static const CBMLanguage out[] = {CBM_LANG_GO, CBM_LANG_OCAML, CBM_LANG_FSHARP, CBM_LANG_VB6,
                                      CBM_LANG_PHP};
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    static const char *const qns[] = {"proj.a.Archive.put", "proj.a.Store.put"};
    for (int i = 0; i < 2; i++) {
        cbm_registry_add(r, "put", qns[i], "Method", false);
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "put", qns[i], "a/x", 1, 2, "{}"), 0);
    }
    cbm_resolution_t chain = {qns[0], "suffix_match", 0.5, 2};
    for (size_t i = 0; i < sizeof(out) / sizeof(out[0]); i++) {
        cbm_resolution_t res = cbm_registry_receiver_name_pick(
            r, gb, chain, "store.put", "proj.b.Keeper", NULL, NULL, 0, out[i], false);
        ASSERT_STR_EQ(res.qualified_name, qns[0]);
        ASSERT_STR_EQ(res.strategy, "suffix_match");
    }
    cbm_resolution_t res = cbm_registry_receiver_name_pick(
        r, gb, chain, "store.put", "proj.b.Keeper", NULL, NULL, 0, CBM_LANG_JAVA, false);
    ASSERT_STR_EQ(res.qualified_name, qns[1]);
    ASSERT_STR_EQ(res.strategy, "field_type_hint");
    /* Overloads carry their parameter list behind the name. */
    static const char *const overloads[] = {"proj.c.Cart.put(_:Int)", "proj.c.Cart.put(_:String)"};
    for (int i = 0; i < 2; i++) {
        cbm_registry_add(r, "put", overloads[i], "Method", false);
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "put", overloads[i], "c/x", 1, 2, "{}"), 0);
    }
    res = cbm_registry_receiver_name_pick(r, gb, chain, "cart.put", "proj.b.Keeper", NULL, NULL, 0,
                                          CBM_LANG_SWIFT, false);
    ASSERT_STR_EQ(res.qualified_name, overloads[0]);
    /* An answer that was no choice among several stays. */
    chain.candidate_count = 1;
    res = cbm_registry_receiver_name_pick(r, gb, chain, "store.put", "proj.b.Keeper", NULL, NULL, 0,
                                          CBM_LANG_JAVA, false);
    ASSERT_STR_EQ(res.qualified_name, qns[0]);
    cbm_gbuf_free(gb);
    cbm_registry_free(r);
    PASS();
}

/* A chain rooted in a type two owners carry, in a file whose imports reach
 * neither: the nearest definition of the name belongs to another type. Where the
 * pick runs, the answer is left to it; Go has no pick, so the guess is refused. */
TEST(receiver_gate_leaves_a_type_root_only_to_the_pick) {
    cbm_registry_t *r = cbm_registry_new();
    static const char *const qns[] = {"proj.near.shape.Shape.draw", "proj.b.widget.Widget.draw",
                                      "proj.c.widget.Widget.draw"};
    for (int i = 0; i < 3; i++) {
        cbm_registry_add(r, "draw", qns[i], "Method", false);
    }
    const char *vals[] = {"proj.other.Stack"};
    const char *keys[] = {"Stack"};
    cbm_resolution_t res = cbm_registry_resolve_call_lang(r, "Widget.draw", "proj.near.use", keys,
                                                          vals, 1, CBM_LANG_SCALA);
    ASSERT_TRUE(gate_bound(&res, qns[0]));
    res = cbm_registry_resolve_call_lang(r, "Widget.draw", "proj.near.use", keys, vals, 1,
                                         CBM_LANG_GO);
    ASSERT_TRUE(gate_empty(&res));
    /* PHP has no pick either, and its gates spare the call: the answer stands. */
    res = cbm_registry_resolve_call_lang(r, "Widget.draw", "proj.near.use", keys, vals, 1,
                                         CBM_LANG_PHP);
    ASSERT_TRUE(gate_bound(&res, qns[0]));
    res = cbm_registry_resolve_call_lang(r, "$widget.draw", "proj.near.use", keys, vals, 1,
                                         CBM_LANG_PHP);
    ASSERT_TRUE(gate_bound(&res, qns[0]));
    cbm_registry_free(r);
    PASS();
}

/* With an update's graph the definitions of one name stand in the order of their
 * files' paths, whatever the order of registration. */
TEST(registry_keeps_the_path_order_of_a_name) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/test");
    static const char *const qns[] = {"proj.c.T.put", "proj.a.T.put", "proj.b.T.put"};
    static const char *const files[] = {"c.rs", "a.rs", "b.rs"};
    static const int order[] = {1, 2, 0};
    cbm_registry_keep_path_order(r, gb);
    for (int i = 0; i < 3; i++) {
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "put", qns[i], files[i], 1, 2, "{}"), 0);
        cbm_registry_add(r, "put", qns[i], "Method", false);
    }
    const char **got = NULL;
    int count = 0;
    ASSERT_EQ(cbm_registry_find_by_name(r, "put", &got, &count), 0);
    ASSERT_EQ(count, 3);
    for (int i = 0; i < 3; i++) {
        ASSERT_STR_EQ(got[i], qns[order[i]]);
    }
    cbm_registry_free(r);
    cbm_gbuf_free(gb);
    PASS();
}

SUITE(registry) {
    RUN_TEST(import_reach_ends_at_segments);
    RUN_TEST(python_symbol_scope_len_preserves_file_identity);
    RUN_TEST(registry_python_package_scope_is_explicit);
    RUN_TEST(registry_python_scope_keeps_import_precedence_and_raw_scoring);
    RUN_TEST(registry_python_scope_cache_modes_and_raw_lineage);
    RUN_TEST(registry_python_scope_complete_candidate_boundaries);
    RUN_TEST(registry_python_scope_qualified_terminal_bucket_uncapped);
    /* FQN */
    RUN_TEST(fqn_simple);
    RUN_TEST(fqn_no_name);
    RUN_TEST(fqn_python_init);
    RUN_TEST(fqn_js_index);
    RUN_TEST(fqn_module);
    RUN_TEST(fqn_folder);
    RUN_TEST(fqn_root_file);
    /* FQN collision regression (Folder vs __init__.py Module) */
    RUN_TEST(fqn_init_module_distinct_from_folder);
    RUN_TEST(fqn_init_nested_module_distinct);
    RUN_TEST(fqn_index_ts_module_distinct_from_folder);
    RUN_TEST(fqn_init_symbols_get_clean_package_qn);
    RUN_TEST(fqn_index_symbols_get_clean_qn);
    RUN_TEST(fqn_init_file_node_distinct);
    RUN_TEST(fqn_regular_module_unchanged);
    RUN_TEST(project_name_from_path);
    RUN_TEST(project_name_from_root);
    /* Registry lifecycle */
    RUN_TEST(registry_create_free);
    RUN_TEST(registry_free_null);
    RUN_TEST(registry_add_and_exists);
    RUN_TEST(registry_prefers_non_test_over_test_candidate);
    RUN_TEST(registry_test_verdict_comes_from_the_caller_not_the_qn);
    RUN_TEST(registry_sole_test_candidate_still_resolves);
    RUN_TEST(registry_test_double_path_table);
    RUN_TEST(registry_swift_overload_choice_uses_stored_verdicts);
    RUN_TEST(registry_label_of);
    RUN_TEST(registry_field_beside_method);
    RUN_TEST(registry_value_target_field_twin);
    RUN_TEST(registry_find_by_name);
    RUN_TEST(registry_no_duplicates);
    /* Resolution */
    RUN_TEST(resolve_same_module);
    RUN_TEST(resolve_same_module_index_file_scope);
    RUN_TEST(resolve_same_module_index_owner_record);
    RUN_TEST(resolve_same_module_index_answer_needs_callers_node);
    RUN_TEST(resolve_same_module_only_on_self_receiver);
    RUN_TEST(suppress_same_module_bound_receiver_binding_facts);
    RUN_TEST(resolve_qualified_disambiguates_same_name);
    RUN_TEST(resolve_qualified_ambiguous_tail_falls_through);
    RUN_TEST(registry_indexes_by_passed_name_not_qn_tail);
    RUN_TEST(registry_indexes_a_dotted_name_under_its_tail_too);
    RUN_TEST(resolve_import_map);
    RUN_TEST(resolve_import_map_bare_function);
    RUN_TEST(resolve_import_map_bare_alias);
    RUN_TEST(resolve_import_map_aliased_from_import);
    RUN_TEST(resolve_import_map_alias_with_suffix_hits_method);
    RUN_TEST(resolve_scala_companion_owner_matches_class_name);
    RUN_TEST(resolve_scala_companion_object_member_beats_class_twin);
    RUN_TEST(resolve_scala_object_fence_does_not_reorder_ties);
    RUN_TEST(resolve_java_ts_dollar_class_next_to_class_is_unchanged);
    RUN_TEST(swift_receiver_resolution_is_independent_of_registration_order);
    RUN_TEST(swift_manifest_root_targets_respect_nested_package_boundaries);
    RUN_TEST(swift_overload_labels_defaults_and_trailing_closure);
    RUN_TEST(swift_multiple_trailing_closures_match_labels);
    RUN_TEST(swift_repeated_labels_skip_default_before_next_trailing_label);
    RUN_TEST(swift_repeated_labels_do_not_skip_default_past_next_trailing_label);
    RUN_TEST(swift_variadic_trailing_closures_do_not_precede_parenthesized_argument);
    RUN_TEST(swift_overloaded_bucket_fails_closed);
    RUN_TEST(resolve_unique_name);
    RUN_TEST(resolve_qualified_receiver_awareness);
    RUN_TEST(resolve_unresolved);
    RUN_TEST(visual_basic_call_resolution_is_case_insensitive);
    RUN_TEST(visual_basic_reference_resolution_is_case_insensitive);
    RUN_TEST(visual_basic_exact_spelling_wins);
    RUN_TEST(visual_basic_receiver_resolution_picks_declared_owner);
    RUN_TEST(visual_basic_receiver_resolution_refuses_unknown_owner);
    RUN_TEST(case_folding_is_visual_basic_only);
    RUN_TEST(resolve_many_nodes);
    /* Confidence band */
    RUN_TEST(confidence_band_high);
    RUN_TEST(confidence_band_medium);
    RUN_TEST(confidence_band_speculative);
    /* Suffix match + import map suffix */
    RUN_TEST(resolve_suffix_match);
    RUN_TEST(resolve_caps_unresolvably_ambiguous_names);
    RUN_TEST(resolve_qualified_callee_past_candidate_cap_issue2924);
    RUN_TEST(resolve_past_cap_rust_dependency_root_abstains_issue2924);
    RUN_TEST(resolve_past_cap_rust_sibling_namespace_and_import_resolve_issue2924);
    RUN_TEST(resolve_past_cap_rust_project_import_name_resolves_issue2924);
    RUN_TEST(resolve_past_cap_rust_method_call_abstains_issue2924);
    RUN_TEST(resolve_past_cap_go_external_package_abstains_issue2924);
    RUN_TEST(resolve_past_cap_ruby_external_constant_abstains_issue2924);
    RUN_TEST(resolve_past_cap_base_name_leaves_members_out_issue2924);
    RUN_TEST(resolve_import_map_suffix);
    /* Import reachability */
    RUN_TEST(resolve_is_import_reachable);
    RUN_TEST(resolve_import_reachable_prefix);
    RUN_TEST(reach_cache_memo_matches_uncached_across_files);
    /* Negative import evidence */
    RUN_TEST(negative_import_rejects_unimported);
    /* Fuzzy resolve */
    RUN_TEST(fuzzy_resolve_single_candidate);
    RUN_TEST(fuzzy_resolve_nonexistent);
    RUN_TEST(fuzzy_resolve_multiple_best_by_distance);
    RUN_TEST(fuzzy_resolve_deep_name_extraction);
    RUN_TEST(fuzzy_resolve_empty_registry);
    RUN_TEST(fuzzy_resolve_confidence_single);
    RUN_TEST(fuzzy_resolve_confidence_distance);
    RUN_TEST(fuzzy_penalty_unreachable_import);
    RUN_TEST(fuzzy_no_import_map_passthrough);

    /* Perl builtin guard */
    RUN_TEST(perl_builtin_set_recognizes_core_builtins);
    RUN_TEST(perl_builtin_set_rejects_project_subs);
    RUN_TEST(perl_suppress_drops_weak_builtin_and_method_matches);
    RUN_TEST(perl_suppress_keeps_high_confidence_and_genuine_calls);
    RUN_TEST(cross_language_suffix_match_drops_py_vs_js);
    RUN_TEST(lang_resolution_compatible_families);
    RUN_TEST(name_guess_vetoed_across_languages);
    RUN_TEST(same_module_vetoed_across_languages);
    RUN_TEST(cross_language_config_caller_drops_unique_name_too);
    RUN_TEST(registry_tie_break_is_independent_of_registration_order);
    RUN_TEST(registry_tie_prefers_callable_over_property);
    RUN_TEST(registry_tie_ignores_nesting_depth);
    RUN_TEST(registry_tie_prefers_csharp_implementation_over_ref_stub);
    RUN_TEST(cross_language_ref_drops_go_vs_c);
    RUN_TEST(cross_language_ref_keeps_other_languages_out_of_vb6_files);
    RUN_TEST(resolve_vb6_own_class_first);
    RUN_TEST(go_bare_ref_never_binds_field);
    RUN_TEST(go_bare_init_never_binds_init_namesake);
    RUN_TEST(python_guess_into_tests_is_production_code_and_name_only);
    RUN_TEST(go_non_test_never_binds_test_file);
    RUN_TEST(c_bare_ref_never_binds_field);
    RUN_TEST(registry_receiver_gate_judges_value_receivers);
    RUN_TEST(registry_receiver_gate_runs_by_measured_language);
    RUN_TEST(registry_receiver_gate_judges_type_roots_at_import_fallback);
    RUN_TEST(registry_python_type_root_judged_at_import_fallback);
    RUN_TEST(registry_scala_same_file_candidate_outranks_imported_namesake);
    RUN_TEST(call_onto_field_follows_language_and_shape);
    RUN_TEST(cpp_field_type_says_whether_it_can_be_called);
    RUN_TEST(visual_basic_member_call_onto_field_drops_weak_name_picks);
    RUN_TEST(visual_basic_member_access_field_ref_suppression);
    RUN_TEST(c_bare_call_does_not_weigh_field_namesakes);
    RUN_TEST(c_arrow_member_call_is_c_family_and_arrow_only);
    RUN_TEST(unique_field_qn_needs_exactly_one_field_of_that_name);
    RUN_TEST(c_member_access_binds_by_owner_only);
    RUN_TEST(c_member_rule_covers_c_files_and_every_dot_h);
    RUN_TEST(java_call_never_binds_data_member);
    RUN_TEST(call_never_names_data_gate);
    RUN_TEST(generated_member_registers_by_qn_only);
    RUN_TEST(generated_member_mark_on_defs_and_nodes);
    RUN_TEST(typed_only_definition_answers_no_name_strategy);
    RUN_TEST(typed_only_mark_on_defs_and_nodes);
    RUN_TEST(typed_only_mark_yields_to_an_unmarked_definition);
    RUN_TEST(typed_only_definition_leaves_fallbacks);
    RUN_TEST(typed_only_companion_member_is_a_miss_in_scala_probes);
    RUN_TEST(typed_only_mark_holds_on_full_routes);
    RUN_TEST(typed_only_mark_holds_on_incremental_routes);
    RUN_TEST(js_same_named_object_members_own_their_calls);
    RUN_TEST(js_local_function_of_a_class_member_calls_as_the_member);
    RUN_TEST(js_same_named_object_members_are_numbered_over_all_script_blocks);
    RUN_TEST(js_function_inside_a_class_is_no_same_named_method);
    RUN_TEST(js_same_named_object_members_own_throws_writes_and_accessors);
    RUN_TEST(js_query_in_a_loop_counts_for_its_own_object_member);
    RUN_TEST(js_url_builder_has_the_name_of_its_own_function);
    RUN_TEST(js_private_method_named_callback_keeps_its_rows);
    RUN_TEST(js_same_named_object_members_beside_a_member_signature);
    RUN_TEST(js_elements_in_same_named_object_members_have_their_own_source);
    RUN_TEST(js_same_named_object_members_incremental_equals_full);
    RUN_TEST(js_shared_object_member_name_is_no_target_by_name);
    RUN_TEST(js_shared_object_member_name_has_an_owner);
    RUN_TEST(js_shared_object_member_name_keeps_requests_and_routes);
    RUN_TEST(js_shared_object_member_name_leaves_an_unresolved_call);
    RUN_TEST(js_shared_object_member_name_updates_equal_full);
    RUN_TEST(js_shared_object_member_name_change_is_a_full_update);
    RUN_TEST(js_same_named_object_members_join_grows_linearly);
    RUN_TEST(typed_only_mark_blinds_config_keys);
    RUN_TEST(typed_only_mark_blinds_override_matching);
    RUN_TEST(typed_only_mark_blinds_import_targets);
    RUN_TEST(typed_only_mark_blinds_route_handlers);
    RUN_TEST(typed_only_mark_blinds_class_body_bases);
    RUN_TEST(typed_only_mark_reached_by_a_proven_scope_answer);
    RUN_TEST(typed_only_mark_reached_by_a_possible_scope_answer);
    RUN_TEST(dynamic_suppress_drops_weak_method_matches);
    RUN_TEST(dynamic_suppress_keeps_high_confidence_and_non_methods);
    RUN_TEST(python_builtin_member_table_matches_builtin_type_methods);
    RUN_TEST(self_target_fallback_explained_only_beyond_the_bare_name);
    RUN_TEST(weak_member_unique_name_exempt_is_python_self_rooted_unique_and_specific_only);
    RUN_TEST(local_binding_suppress_drops_weak_shadowed_bare_calls);
    RUN_TEST(local_binding_suppress_keeps_unshadowed_and_strong_strategies);
    RUN_TEST(import_binding_suppress_drops_only_weak_contradicted_calls);
    RUN_TEST(python_import_binding_contradicts_only_foreign_chains);
    RUN_TEST(python_external_base_contradicts_django_shapes);
    RUN_TEST(weak_call_guards_share_one_drop_list);
    RUN_TEST(external_import_shadow_drops_package_bound_bare_call);
    RUN_TEST(external_import_shadow_keeps_everything_else);
    RUN_TEST(external_import_shadow_relative_binding_wins_the_tie);
    RUN_TEST(external_import_shadow_windows_relative_specifier_kept);
    RUN_TEST(external_import_shadow_workspace_sibling_kept);
    RUN_TEST(external_import_shadow_declared_package_kept);
    RUN_TEST(external_import_shadow_declared_prefix_is_permissive);
    RUN_TEST(go_suppress_drops_weak_selector_matches);
    RUN_TEST(go_suppress_keeps_typed_and_import_aware_matches);
    RUN_TEST(registry_python_function_local_is_exact_only_issue1548);
    RUN_TEST(registry_resolve_lexical_walks_enclosing_defs_issue1548);
    RUN_TEST(typed_only_nested_def_is_no_lexical_scope_answer);
    RUN_TEST(registry_python_local_bound_at_own_file_issue1548);
    RUN_TEST(registry_fsharp_dotnet_member_guess_suppressed);
    RUN_TEST(registry_resolve_ocaml_enclosing_modules);
    RUN_TEST(fqn_symbol_prefix_len_matches_fqn_compute);
    RUN_TEST(cpp_bare_method_call_policy_issue3475);
    RUN_TEST(cpp_bare_method_call_clean_facts_only_issue3475);
    RUN_TEST(registry_relabel_changes_one_symbol);
    RUN_TEST(receiver_name_picks_its_owner_on_both_routes);
    RUN_TEST(receiver_name_ranks_several_owners);
    RUN_TEST(receiver_name_takes_the_imported_class_it_abbreviates);
    RUN_TEST(receiver_name_takes_its_own_class_where_the_file_sees_it);
    RUN_TEST(receiver_name_takes_what_the_file_sees_first);
    RUN_TEST(receiver_name_follows_an_alias_of_the_import);
    RUN_TEST(receiver_name_reads_no_more_into_an_import);
    RUN_TEST(receiver_name_of_an_objective_c_message);
    RUN_TEST(receiver_name_ranks_the_caller_as_well);
    RUN_TEST(receiver_name_of_a_test_class_is_for_tests);
    RUN_TEST(receiver_name_of_kotlin_twins);
    RUN_TEST(receiver_name_pick_update_equals_full);
    RUN_TEST(receiver_name_pick_update_when_an_equal_owner_goes);
    RUN_TEST(receiver_name_of_kotlin_twins_update_equals_full);
    RUN_TEST(receiver_name_takes_what_the_file_sees_first_in_an_update);
    RUN_TEST(receiver_name_by_the_imports_update_equals_full);
    RUN_TEST(receiver_name_pick_work_is_linear_in_the_owners);
    RUN_TEST(receiver_name_pick_reads_the_imports_once_per_file);
    RUN_TEST(receiver_name_pick_leaves_five_languages_out);
    RUN_TEST(receiver_gate_leaves_a_type_root_only_to_the_pick);
    RUN_TEST(registry_keeps_the_path_order_of_a_name);
}
