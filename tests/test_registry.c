/*
 * test_registry.c — Tests for function registry and FQN helpers.
 *
 * RED phase: Define expected behavior for symbol registration,
 * resolution strategies, and qualified name computation.
 */
#include "test_framework.h"
#include "test_helpers.h"
#include "pipeline/pipeline.h"
#include "pipeline/import_binding.h"
#include "pipeline/pipeline_internal.h" /* cbm_python_import_binding_contradicts (#2127) */
#include "cbm.h"     /* cbm_extract_test_mark_typed_only */
#include "sqlite3.h" /* the indexed graph, read back */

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

    /* The imported OtherService has no get. Service.get is unrelated. */
    {
        const char *keys[] = {"other_service"};
        const char *vals[] = {"proj.pkg.OtherService"};
        cbm_resolution_t res =
            cbm_registry_resolve(r, "other_service.get", "proj.app", keys, vals, 1);
        ASSERT_NULL(res.qualified_name);
        ASSERT_NULL(res.strategy);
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
    ASSERT_TRUE(unresolved(cbm_registry_resolve_lang(r, "shim::AtomicUsize::new", "proj.sync.x",
                                                     keys, vals, 1, CBM_LANG_RUST)));
    vals[0] = "proj.loom.shim";
    cbm_resolution_t bound = cbm_registry_resolve_lang(r, "shim::AtomicUsize::new", "proj.sync.x",
                                                       keys, vals, 1, CBM_LANG_RUST);
    ASSERT_STR_EQ(bound.qualified_name, "proj.loom.shim.AtomicUsize.new");
    ASSERT_STR_EQ(bound.strategy, "import_map");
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

/* A qualified import can identify a target or rule out a guess. Both paths
 * must agree even when the file's cached map sees the bindings in reverse. */
static bool import_answer_matches(cbm_resolution_t res, const char *want) {
    return want ? res.qualified_name && strcmp(res.qualified_name, want) == 0 : unresolved(res);
}

static bool check_import_answers(cbm_registry_t *r, const char **keys, const char **vals, int n,
                                 const char *callee, const char *want) {
    bool ok = true;
    for (int cached = 0; cached < 2; cached++) {
        if (cached) {
            cbm_registry_import_map_cache_begin(keys, vals, n);
            cbm_registry_resolve_cache_begin(8);
        }
        cbm_resolution_t call =
            cbm_registry_resolve_call_lang(r, callee, "proj.app", keys, vals, n, CBM_LANG_ZIG);
        cbm_resolution_t ref =
            cbm_registry_resolve_ref(r, callee, "proj.app", keys, vals, n, CBM_LANG_ZIG, false);
        cbm_resolution_t generic = cbm_registry_resolve(r, callee, "proj.app", keys, vals, n);
        cbm_registry_resolve_cache_end();
        cbm_registry_import_map_cache_end();
        ok = import_answer_matches(call, want) && import_answer_matches(ref, want) &&
             import_answer_matches(generic, want) && ok;
    }
    return ok;
}

TEST(resolve_import_conflicting_bindings_abstain) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "read", "proj.a.read", "Function", false);
    cbm_registry_add(r, "read", "proj.b.read", "Function", false);
    const char *keys[] = {"io", "io", "io"};
    const char *same[] = {"proj.a", "proj.a", "proj.a"};
    const char *aba[] = {"proj.a", "proj.b", "proj.a"};
    const char *ba[] = {"proj.b", "proj.a"};
    bool identical = check_import_answers(r, keys, same, 3, "io.read", "proj.a.read");
    bool conflict = check_import_answers(r, keys, aba, 3, "io.read", NULL);
    bool reverse = check_import_answers(r, keys, ba, 2, "io::read", NULL);
    cbm_registry_add(r, "io", "proj.app.io", "Function", false);
    bool bare = check_import_answers(r, keys, ba, 2, "io", NULL);
    cbm_registry_free(r);
    ASSERT_TRUE(identical);
    ASSERT_TRUE(conflict);
    ASSERT_TRUE(reverse);
    ASSERT_TRUE(bare);
    PASS();
}

TEST(resolve_import_ambiguous_suffix_abstains) {
    const char *keys[] = {"io"};
    const char *vals[] = {"proj.lib"};
    const char *defs[] = {"proj.lib.a.read", "proj.lib.b.read"};
    for (int first = 0; first < 2; first++) {
        cbm_registry_t *r = cbm_registry_new();
        cbm_registry_add(r, "read", "proj.library.read", "Function", false);
        cbm_registry_add(r, "read", defs[first], "Function", false);
        bool single = check_import_answers(r, keys, vals, 1, "io.read", defs[first]);
        cbm_registry_add(r, "read", defs[1 - first], "Function", false);
        cbm_registry_add(r, "read", "proj.app.read", "Function", false);
        bool ambiguous = check_import_answers(r, keys, vals, 1, "io.read", NULL);
        cbm_registry_add(r, "read", "proj.lib.read", "Function", false);
        bool exact = check_import_answers(r, keys, vals, 1, "io.read", "proj.lib.read");
        cbm_registry_free(r);
        ASSERT_TRUE(single);
        ASSERT_TRUE(ambiguous);
        ASSERT_TRUE(exact);
    }
    PASS();
}

TEST(resolve_import_missing_member_rejects_namesake) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "read", "proj.other.read", "Function", false);
    const char *keys[] = {"io"};
    const char *vals[] = {"proj.lib"};
    bool missing = check_import_answers(r, keys, vals, 1, "io.read", NULL);
    cbm_registry_free(r);
    ASSERT_TRUE(missing);
    PASS();
}

TEST(resolve_import_long_path_preserves_identity) {
    char module[510];
    memset(module, 'm', sizeof(module) - 1);
    module[sizeof(module) - 1] = '\0';
    char exact[530], truncated[530];
    snprintf(exact, sizeof(exact), "%s.read", module);
    snprintf(truncated, sizeof(truncated), "%s.r", module);
    const char *keys[] = {"io"};
    const char *vals[] = {module};
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "r", truncated, "Function", false);
    cbm_registry_add(r, "read", exact, "Function", false);
    bool ok = check_import_answers(r, keys, vals, 1, "io.read", exact);
    cbm_registry_free(r);
    ASSERT_TRUE(ok);
    PASS();
}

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
            expect[i] = cbm_registry_is_import_reachable(cands[i], imports, nimports);
        }
        /* the uncached answers really differ between the files */
        ASSERT_EQ(expect[0], io);
        ASSERT_EQ(expect[1], !io);
        ASSERT_EQ(expect[3], io);
        cbm_registry_reach_cache_begin(8);
        for (int pass = 0; pass < 2; pass++) { /* the second pass is served by the memo */
            for (int i = 0; i < NCANDS; i++) {
                ASSERT_EQ(cbm_registry_is_import_reachable(cands[i], imports, nimports), expect[i]);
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
    /* The parallel field-type hint re-picks language-blind: vetoed too. */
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
 * When some candidate's owner IS named, the pick is left alone for the
 * parallel resolver's field-type hint. */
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
                                         NULL),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_PYTHON, "sorted", "Field", "src/pool.c", NULL,
                                         NULL),
              CBM_FIELD_CALL_DROP);
    /* A bare C call is never a struct member. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "socket", "Field", "tests/t.c", NULL, NULL),
              CBM_FIELD_CALL_DROP);
    /* A C member call is decided by its object's type, in a .c or a .h. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "cb.close", "Field", "src/cb.h", NULL, NULL),
              CBM_FIELD_CALL_BY_OWNER);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "w->svc->app.cancel", "Field", "src/a.c",
                                         NULL, NULL),
              CBM_FIELD_CALL_BY_OWNER);
    /* C++ reaches its own members bare, so a bare call keeps its resolution;
     * a member call is typed like C's (`text.size()` is not some struct's
     * `size` member). */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "handler", "Field", "src/a.h",
                                         "p.src.a.Box.run", "p.src.a.Box.handler"),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "handler", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.handler"),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "Box::handler", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.handler"),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "std::string", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Literal.string"),
              CBM_FIELD_CALL_DROP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_CPP, "text.size", "Field", "src/a.h",
                                         "p.src.b.main", "p.src.a.Box.size"),
              CBM_FIELD_CALL_BY_OWNER);
    /* The same language as the Field keeps its resolution too. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_GO, "s.fn", "Field", "pkg/s.go", NULL, NULL),
              CBM_FIELD_CALL_KEEP);
    /* VB.NET writes indexing like a call: `items(0)` on a Field references it
     * (a USAGE, as C#'s `items[0]`), it calls nothing. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "items", "Field", "src/Form1.vb",
                                         NULL, NULL),
              CBM_FIELD_CALL_AS_USAGE);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_VISUALBASIC, "Run", "Method", "src/Form1.vb",
                                         NULL, NULL),
              CBM_FIELD_CALL_KEEP);
    /* Not a Field target: not this rule's business. */
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_BASH, "main", "Function", "src/main.c", NULL,
                                         NULL),
              CBM_FIELD_CALL_KEEP);
    ASSERT_EQ(cbm_call_onto_field_policy(CBM_LANG_C, "socket", NULL, "tests/t.c", NULL, NULL),
              CBM_FIELD_CALL_KEEP);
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
    /* Name-strategy exclusion: a definition main had no node for is held for
     * exact lookups (a typed resolver's target) and is no answer of any name
     * strategy: not same module, not the import map, and no second candidate
     * that makes a unique name ambiguous. */
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_typed_only(r, "proj.mod.helper", "Function");
    cbm_registry_add_typed_only(r, "proj.mod.Box.each", "Method");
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
    cbm_registry_add_typed_only(r, NULL, "Method");
    cbm_registry_add_typed_only(r, "proj.mod.z", NULL);
    cbm_registry_add_typed_only(NULL, "proj.mod.z", "Method");
    ASSERT_EQ(cbm_registry_size(r), 3);
    cbm_registry_free(r);
    PASS();
}

TEST(typed_only_mark_on_defs_and_nodes) {
    static const char *const added[] = {"generated", "signature", "typed_only", "true", NULL};
    static const char *const record[] = {"generated", "record", NULL};
    static const char *const off[] = {"typed_only", "false", NULL};
    ASSERT_TRUE(cbm_def_props_typed_only(added));
    ASSERT_FALSE(cbm_def_props_typed_only(record)); /* main's generated member keeps main's rules */
    ASSERT_FALSE(cbm_def_props_typed_only(off));
    ASSERT_FALSE(cbm_def_props_typed_only(NULL));
    ASSERT_TRUE(cbm_node_props_typed_only("{\"generated\":\"local\",\"typed_only\":\"true\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only("{\"generated\":\"record\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only("{\"docstring\":\"typed_only true\"}"));
    ASSERT_FALSE(cbm_node_props_typed_only(NULL));
    PASS();
}

/* Main's definitions for typed_only_definition_leaves_fallbacks; `extra` adds
 * three more: 0 none, 1 typed-only, 2 qn-only (generated members main has). */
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
            cbm_registry_add_typed_only(r, qns[i], labels[i]);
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
     * retry) exactly as before the definition existed. Each case resolves once
     * on main's definitions and once with the typed-only ones added; the answers
     * are the same, and are main's fallback answers. The same definitions
     * registered qn-only (generated members main has, cbm_registry_add_qn_only)
     * are main's own nodes, and the import map and same module answer with them. */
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
 * miss in both probes, as before it existed: the class's own member answers.
 * The unmarked partner's companion member wins as it does without any mark. */
TEST(typed_only_companion_member_is_a_miss_in_scala_probes) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "Owner", "proj.m.Owner.Owner", "Class", CBM_LANG_SCALA, false);
    cbm_registry_add_lang(r, "make", "proj.m.Owner.Owner.make", "Method", CBM_LANG_SCALA, false);
    cbm_registry_add_typed_only(r, "proj.m.Owner.Owner#object.make", "Method");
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
    };
    CBMImportArray arr = {.items = imports, .count = 3, .cap = 3};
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
        /* Foo$ is a sibling, so a member missing on imported Foo stays missing. */
        cbm_resolution_t res = cbm_registry_resolve(r, "Foo.m", "proj.app.Main", keys, vals, 1);
        ASSERT_NULL(res.strategy);
        ASSERT_NULL(res.qualified_name);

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
 * call resolvers use: a typed-only nested def is a miss, as before it existed,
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
        cbm_registry_add_typed_only(r, "proj.m.factory.inner.helper", "Function");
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

TEST(resolve_import_named_alias) {
    char dir[256], db[320], pkg[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(pkg, sizeof(pkg), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(pkg), 0);
    tmb_write(dir, "pkg/index.ts",
              "export function actual() { return 1; }\n"
              "export function local() { return 2; }\n"
              "const secret = 7;\nconst listed = 4;\nexport { listed };\nexport const limit = "
              "8;\nexport const renamed = 3;\n");
    tmb_write(dir, "consumer.ts",
              "import { actual as local, limit as renamed, secret as hidden, listed as shown } "
              "from './pkg';\n"
              "export function invoke() { return local(); }\n"
              "export function capture() { return renamed + hidden + shown; }\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                      "JOIN nodes t ON t.id=e.target_id WHERE "
                      "((s.name='invoke' AND t.name=?1 AND e.type='CALLS') OR "
                      "(s.name='capture' AND t.name=?2 AND e.type='USAGE'))";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_int(db, sql, "actual", "limit");
        int bad = tmb_int(db, sql, "local", "renamed");
        int hidden = tmb_int(db, sql, "absent", "secret");
        int listed = tmb_int(db, sql, "absent", "listed");
        if (rc || (parallel && workers <= 1) || good != 2 || bad || hidden || listed != 1) {
            printf("\n  private %d listed %d\n", hidden, listed);
            printf("\n  Named alias workers %d, correct %d, decoy %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* General JS visibility does not prove a named export. The engine can
 * resolve function aliases and the registry can resolve constructor aliases. */
TEST(resolve_import_private_alias) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "lib.ts",
              "function hidden() {}\nfunction listed() {}\nexport { listed };\n"
              "class Secret {}\nexport default class OnlyDefault {}\n"
              "export class Visible {}\n");
    tmb_write(dir, "consumer.ts",
              "import { hidden as h, listed as l, Secret as S, OnlyDefault as D, "
              "Visible as V } from './lib';\n"
              "export function demo() { h(); l(); new S(); new D(); new V(); }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_calls(db, "demo", "listed") + tmb_calls(db, "demo", "Visible");
        int bad = tmb_calls(db, "demo", "hidden") + tmb_calls(db, "demo", "Secret") +
                  tmb_calls(db, "demo", "OnlyDefault");
        if (rc || (parallel && workers <= 1) || good != 2 || bad) {
            printf("\n  Export workers %d, correct %d, private/default %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* An optional dependency guards a module import. Only the successful
 * branch binds the name. A fallback or parameter makes it unsafe file-wide. */
TEST(resolve_import_guarded_module) {
    char dir[256], db[320], pkg[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(pkg, sizeof(pkg), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(pkg), 0);
    tmb_write(dir, "pkg/__init__.py", "\n");
    tmb_write(dir, "pkg/images.py", "def measure():\n    return 1\n");
    tmb_write(dir, "pkg/other.py", "def measure():\n    return 2\n");
    tmb_write(dir, "consumer.py",
              "try:\n    import optional\nexcept ImportError:\n    optional = None\n"
              "else:\n    from pkg import images as reader\n"
              "def check():\n    return reader.measure()\n");
    tmb_write(
        dir, "fallback.py",
        "try:\n    import optional\nexcept ImportError:\n    from pkg import other as reader\n"
        "else:\n    from pkg import images as reader\n"
        "def fallback():\n    return reader.measure()\n");
    tmb_write(dir, "shadow.py",
              "try:\n    import optional\nexcept ImportError:\n    pass\n"
              "else:\n    from pkg import images as reader\n"
              "def shadow(reader):\n    return reader.measure()\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                      "JOIN nodes t ON t.id=e.target_id WHERE s.file_path=?1 AND "
                      "t.file_path='pkg/images.py' AND e.type=?2";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int imports = tmb_int(db, sql, "consumer.py", "IMPORTS");
        int calls = tmb_int(db, sql, "consumer.py", "CALLS");
        int fallback = tmb_int(db, sql, "fallback.py", "IMPORTS");
        int shadow = tmb_int(db, sql, "shadow.py", "IMPORTS");
        int wrong =
            tmb_int(db, sql, "fallback.py", "CALLS") + tmb_int(db, sql, "shadow.py", "CALLS");
        if (rc || wrong || (parallel && workers <= 1) || imports != 1 || calls != 1 || fallback ||
            shadow) {
            printf(
                "\n  Guarded workers %d, imports %d, calls %d, fallback %d, shadow %d wrong %d\n",
                workers, imports, calls, fallback, shadow, wrong);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(resolve_import_package_method_decoy) {
    char dir[256], db[320], pkg[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(pkg, sizeof(pkg), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(pkg), 0);
    tmb_write(dir, "pkg/__init__.py", "from pkg.impl import status\n");
    tmb_write(dir, "pkg/impl.py", "def status():\n    return 1\n");
    tmb_write(dir, "pkg/decoy.py",
              "class Other:\n    def status(self): pass\n"
              "    def reset_all(self): pass\n"
              "class reset_all: pass\n");
    tmb_write(dir, "consumer.py",
              "import pkg\ndef use_pkg():\n    pkg.reset_all()\n    return pkg.status()\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                      "JOIN nodes t ON t.id=e.target_id WHERE t.file_path=?1 AND "
                      "s.name='use_pkg' AND e.type='CALLS'";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_int(db, sql, "pkg/impl.py", NULL);
        int bad = tmb_int(db, sql, "pkg/decoy.py", NULL);
        if (rc || (parallel && workers <= 1) || good != 1 || bad) {
            printf("\n  Module workers %d, correct %d, decoy %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(resolve_import_package_exports) {
    char dir[256], db[320], pkg[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(pkg, sizeof(pkg), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(pkg), 0);
    tmb_write(dir, "pkg/__init__.py", "from pkg.impl import Base, run_job\n");
    const char *defs =
        "class Base:\n    def __init__(self): pass\n\ndef run_job():\n    return 1\n";
    tmb_write(dir, "pkg/impl.py", defs);
    tmb_write(dir, "pkg/decoy.py", defs);
    tmb_write(dir, "consumer.py",
              "from pkg import Base, run_job\nclass Derived(Base):\n    pass\n\n"
              "def submit():\n    Base()\n    return run_job()\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                      "JOIN nodes t ON t.id=e.target_id WHERE t.file_path=?1 AND "
                      "((s.name='Derived' AND e.type='INHERITS' AND t.name='Base') OR "
                      "(s.name='submit' AND e.type='CALLS' AND t.name='run_job'))";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_int(db, sql, "pkg/impl.py", NULL);
        int init = tmb_int(
            db,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
            "JOIN nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND "
            "s.name='submit' AND t.file_path=?1 AND t.qualified_name LIKE '%.Base.__init__'",
            "pkg/impl.py", NULL);
        int bad = tmb_int(db, sql, "pkg/decoy.py", NULL);
        if (rc || (parallel && workers <= 1) || good != 2 || bad || init != 1) {
            printf("\n  Package exports workers %d, correct %d, decoy %d, init %d\n", workers, good,
                   bad, init);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

/* Both modules are imported. Only the qualifier selects one of them.
 * Lua exercises the generic registry without a dedicated typed engine. */
TEST(resolve_import_lua_full_routes) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "tools.lua", "local T = {}\nfunction T.good() return 1 end\nreturn T\n");
    tmb_write(dir, "other.lua", "local O = {}\nfunction O.bad() return 2 end\nreturn O\n");
    tmb_write(dir, "lazy.lua", "return {}\n");
    tmb_write(dir, "noise.lua", "return {}\n");
    tmb_write(dir, "consumer.lua",
              "-- require('noise')\nlocal example = \"require('noise')\"\n"
              "function lazy_load() local hidden = require('lazy') return hidden end\n"
              "local kit = require('tools')\nlocal other = require('other')\n"
              "function use_tools() return kit.good() + kit.bad() end\n"
              "function use_other() return other.bad() end\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int imports = tmb_int(db, "SELECT count(*) FROM edges WHERE type = ?1", "IMPORTS", NULL);
        int lazy = tmb_int(db,
                           "SELECT count(*) FROM edges e JOIN nodes t ON e.target_id=t.id "
                           "WHERE e.type='IMPORTS' AND t.file_path=?1 AND "
                           "coalesce(json_extract(e.properties,'$.local_name'),'')=''",
                           "lazy.lua", NULL);
        int alias = tmb_int(db,
                            "SELECT count(*) FROM edges WHERE type = 'IMPORTS' AND "
                            "json_extract(properties,'$.local_name') = ?1",
                            "kit", NULL);
        int good = tmb_calls(db, "use_tools", "T.good");
        int bad = tmb_calls(db, "use_tools", "O.bad");
        int other = tmb_calls(db, "use_other", "O.bad");
        const char *usage = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                            "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'USAGE' AND "
                            "s.name = ?1 AND t.name = ?2";
        int good_ref = tmb_int(db, usage, "use_tools", "T.good");
        int bad_ref = tmb_int(db, usage, "use_tools", "O.bad");
        int other_ref = tmb_int(db, usage, "use_other", "O.bad");
        if (rc || (parallel && workers <= 1) || imports != 3 || lazy != 1 || alias != 1 ||
            good != 1 || bad || other != 1 || good_ref != 1 || bad_ref || other_ref != 1) {
            printf("\n  Lua imports %d, alias %d, workers %d, calls %d/%d/%d, usages %d/%d/%d\n",
                   imports, alias, workers, good, bad, other, good_ref, bad_ref, other_ref);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_lua_module) {
    char dir[256], db[320], path[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(path, sizeof(path), "%s/pkg", dir);
    ASSERT_EQ(cbm_mkdir(path), 0);
    snprintf(path, sizeof(path), "%s/pkg/dup", dir);
    ASSERT_EQ(cbm_mkdir(path), 0);
    const char *provider = "local M = {}\nlocal Private = {}\nfunction M.open() end\n"
                           "function Private.hidden() end\nreturn M\n";
    tmb_write(dir, "pkg/client.lua", provider);
    tmb_write(dir, "unrelated.lua",
              "local inspect = 1\nfunction min(a,b) return b end\n"
              "local function privateHelper() end\nfunction sameFile() privateHelper() end\n");
    tmb_write(dir, "pkg.lua", "local client = {}\nreturn client\n");
    tmb_write(dir, "pkg/dup.lua", provider);
    tmb_write(dir, "pkg/dup/init.lua", provider);
    tmb_write(
        dir, "app.lua",
        "local api = require('pkg.client')\nlocal dup = require('pkg.dup')\n"
        "function smallest() return math.min(1,2) end\n"
        "function accidental() return inspect() end\nfunction outside() privateHelper() end\n"
        "function request() api.open() end\nfunction direct() require('pkg.client').open() end\n"
        "function hidden() api.hidden() end\nfunction ambiguous() dup.open() end\n"
        "function ref() return api.open end\n"
        "function shadow(api) api.open() end\nfunction rebound() local api = {} api.open() end\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE s.file_path='app.lua' AND "
            "t.file_path='pkg/client.lua' AND e.type=?1 AND (?1<>'IMPORTS' OR t.label='File') AND "
            "(?2 IS NULL OR (s.name=?2 AND t.name='M.open' AND "
            "(?1<>'CALLS' OR json_extract(e.properties,'$.strategy')='declared_module')))";
        int imports = tmb_int(db, sql, "IMPORTS", NULL);
        int aliases = tmb_int(
            db,
            "SELECT count(DISTINCT coalesce(json_extract(e.properties,'$.local_name'),'')) "
            "FROM edges e JOIN nodes t ON t.id=e.target_id WHERE e.type='IMPORTS' AND "
            "t.file_path=?1 AND coalesce(json_extract(e.properties,'$.local_name'),'') IN ('',?2)",
            "pkg/client.lua", "api");
        int local = tmb_calls(db, "sameFile", "privateHelper");
        int named = tmb_int(db, sql, "CALLS", "request");
        int direct = tmb_int(db, sql, "CALLS", "direct");
        int ref = tmb_int(db, sql, "USAGE", "ref");
        int wrong = tmb_int(
            db,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE s.file_path=?1 AND s.file_path<>t.file_path "
            "AND ((e.type='IMPORTS' AND t.file_path<>?2) OR (e.type IN ('CALLS','USAGE') "
            "AND (s.name IN ('hidden','ambiguous','shadow','rebound') OR t.file_path<>?2)))",
            "app.lua", "pkg/client.lua");
        if (rc || (parallel && workers <= 1) || local != 1 || imports != 2 || aliases != 2 || named != 1 ||
            direct != 1 || ref != 1 || wrong) {
            printf("\n Lua modules workers %d imports %d named %d direct %d ref %d wrong %d\n",
                   workers, imports, named, direct, ref, wrong);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_lua_factory) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "factory.lua",
              "local M = {}\nfunction M.run() end\n"
              "return function()\n if log then log() end\n return M\nend\n");
    tmb_write(dir, "either.lua",
              "local T = {}\nfunction T.choose() end\n"
              "return function()\n if alt then return alt end\n return T\nend\n");
    tmb_write(dir, "plain.lua", "local P = {}\nfunction P.exec() end\nreturn P\n");
    tmb_write(dir, "main.lua",
              "local f = require('factory')()\nlocal plain = require('factory')\n"
              "local bad = require('either')()\nlocal p = require('plain')()\n"
              "function good() f.run() end\nfunction capture() return f.run end\n"
              "function shadow(f) f.run() end\nfunction missing() plain.run() end\n"
              "function maybe() bad.choose() end\nfunction extra() p.exec() end\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE s.file_path='main.lua' AND "
            "t.file_path='factory.lua' AND t.name='M.run' AND s.name=?1 AND e.type=?2 AND "
            "(?2<>'CALLS' OR json_extract(e.properties,'$.strategy')='declared_module')";
        int calls = tmb_int(db, sql, "good", "CALLS");
        int refs = tmb_int(db, sql, "capture", "USAGE");
        /* f holds the result, not the module. Advertising it to the ordinary
         * import map changes unrelated bare-name suffix matches. */
        int leaks = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                            "WHERE s.file_path=?1 AND e.type='IMPORTS' AND "
                            "json_extract(e.properties,'$.local_name')=?2",
                            "main.lua", "f");
        int wrong =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE s.file_path=?1 AND t.file_path<>?1 AND "
                    "s.name IN ('maybe','extra','missing','shadow') AND e.type IN ('CALLS',?2)",
                    "main.lua", "USAGE");
        if (rc || (parallel && workers <= 1) || calls != 1 || refs != 1 || wrong || leaks) {
            printf("\n Lua factory workers %d calls %d refs %d wrong %d leaks %d\n", workers, calls,
                   refs, wrong, leaks);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_hint) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "actual.lua",
              "local Actual = {}\nfunction Actual.send() return 1 end\nreturn Actual\n");
    tmb_write(dir, "unrelated.lua",
              "local Client = {}\nfunction Client.send() return 2 end\nreturn Client\n");
    tmb_write(dir, "app.lua",
              "local api = require('actual')\nfunction execute() local client = api; return "
              "client.send() end\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_calls(db, "execute", "Actual.send");
        int bad = tmb_calls(db, "execute", "Client.send");
        if (rc || (parallel && workers <= 1) || good != 1 || bad) {
            printf("\n hint workers %d actual %d decoy %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_nested_package_base) {
    char dir[256], db[320], pkg[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    const char *dirs[] = {"suite", "suite/checks", "elsewhere", "elsewhere/checks"};
    for (size_t i = 0; i < sizeof(dirs) / sizeof(dirs[0]); i++) {
        snprintf(pkg, sizeof(pkg), "%s/%s", dir, dirs[i]);
        ASSERT_EQ(cbm_mkdir(pkg), 0);
    }
    tmb_write(dir, "suite/checks/__init__.py", "# package\n");
    tmb_write(dir, "elsewhere/checks/__init__.py", "# different package\n");
    const char *base = "import unittest\nclass Report(unittest.TestResult):\n"
                       "    def record(self): return 1\n";
    tmb_write(dir, "suite/checks/result.py", base);
    tmb_write(dir, "elsewhere/checks/result.py", base);
    tmb_write(dir, "suite/checks/runner.py",
              "from checks import result\n"
              "class Reporter(result.Report):\n"
              "    def dispatch(self): return super(Reporter, self).record()\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type=?1 AND s.file_path='suite/checks/runner.py' "
            "AND t.file_path=?2";
        int imp = tmb_int(db, sql, "IMPORTS", "suite/checks/result.py");
        int good = tmb_int(db, sql, "CALLS", "suite/checks/result.py");
        int bad = tmb_int(db, sql, "CALLS", "elsewhere/checks/result.py") +
                  tmb_int(db, sql, "IMPORTS", "elsewhere/checks/result.py");
        if (rc || (parallel && workers <= 1) || imp != 1 || good != 1 || bad) {
            printf("\n nested workers %d imports %d methods %d decoy %d\n", workers, imp, good,
                   bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

static bool module_instance_edges(const char *db, int workers, bool edited) {
    const char *sql =
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
        "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.file_path='kit/events.py' "
        "AND t.qualified_name LIKE '%.events.Channel.%' AND t.name=?2 "
        "AND json_extract(e.properties,'$.strategy')='receiver_scope'";
    int wrong_usage = tmb_int(
        db,
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
        "JOIN nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.name=?1 AND t.file_path=?2",
        "configure", "decoy.py");
    if (wrong_usage) {
        printf("\n Python instance unrelated usage %d\n", wrong_usage);
        return false;
    }
    int direct = tmb_int(db, sql, "direct", "attach");
    int module = tmb_int(db, sql, "qualified", "detach");
    int named = tmb_int(db, sql, "named", "attach");
    int extra = tmb_int(db, sql, "extra", edited ? "detach" : "attach");
    int inherited = tmb_int(
        db,
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t "
        "ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='entry.py' "
        "AND s.name IN (?1,?2,'empty_package') AND t.file_path='transport.py' AND t.name='deliver' "
        "AND json_extract(e.properties,'$.strategy')='receiver_scope'",
        "inherited", "external");
    int bad =
        tmb_int(db,
                "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t "
                "ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='entry.py' "
                "AND ((t.name IN (?1,?2) AND (s.name NOT IN ('direct','qualified','named',"
                "'extra') OR t.file_path!='kit/events.py' OR t.qualified_name NOT LIKE "
                "'%.events.Channel.%')) OR (s.name='extra' AND t.name!=?2) OR t.name='hidden')",
                edited ? "attach" : "detach", edited ? "detach" : "attach");
    int uncertain = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id "
                            "WHERE e.type='CALLS' AND s.name IN (?1,?2)",
                            "too_early", "ambiguous");
    if (direct == 1 && module == 1 && named == 1 && extra == 1 && inherited == 3 && !bad &&
        !uncertain)
        return true;
    printf("\n Python instances workers %d edited %d direct %d module %d named %d extra %d "
           "inherited %d bad %d uncertain %d\n",
           workers, edited, direct, module, named, extra, inherited, bad, uncertain);
    return false;
}

TEST(crossfile_module_instances) {
    char dir[256], db[320], kit[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(kit, sizeof(kit), "%s/kit", dir);
    ASSERT_EQ(cbm_mkdir(kit), 0);
    tmb_write(dir, "transport.py", "class Transport:\n    def deliver(self): pass\n");
    tmb_write(dir, "bridge.py", "from transport import Transport\n");
    tmb_write(dir, "decoy.py", "class Unrelated:\n    def label(self): pass\n");
    tmb_write(dir, "exports.py", "__all__ = ['other']\nother = None\n");
    tmb_write(dir, "kit/__init__.py", "from kit import events\nfrom exports import *\n");
    const char *provider = "from bridge import Transport as Base\n"
                           "class Channel(Base):\n"
                           "    def __init__(self, active=True): pass\n"
                           "    def attach(self): pass\n"
                           "    def detach(self): pass\n"
                           "    @property\n    def hidden(self): pass\n"
                           "class Other:\n"
                           "    def attach(self): pass\n"
                           "    def detach(self): pass\n"
                           "first = %s()\nsecond = Channel(active=True)\n"
                           "item = Channel()\nitem = None\nplain = Base()\n";
    snprintf(kit, sizeof(kit), "%s/empty", dir);
    ASSERT_EQ(cbm_mkdir(kit), 0);
    tmb_write(dir, "empty/__init__.py", "");
    tmb_write(dir, "empty/events.py", "from transport import Transport\nbus = Transport()\n");
    tmb_write(dir, "wild.py",
              "from kit.events import first as events\n"
              "from conflict import *\ndef ambiguous(): events.attach()\n");
    tmb_write(dir, "late.py", "instance = Transport()\nfrom transport import Transport\n");
    tmb_write(dir, "swapped.py",
              "class Changed:\n    def __new__(cls): return None\n    def attach(self): pass\n"
              "item = Changed()\n");
    tmb_write(dir, "conflict.py", "__all__ = ['events']\nevents = None\n");
    snprintf(kit, sizeof(kit), "%s/other", dir);
    ASSERT_EQ(cbm_mkdir(kit), 0);
    tmb_write(dir, "other/__init__.py", "from other import events\nfrom conflict import *\n");
    tmb_write(dir, "other/events.py",
              "class Decoy:\n    def attach(self): pass\nfirst = Decoy()\n");
    tmb_write(dir, "unknown.py",
              "class Channel:\n    def attach(self): pass\n    def detach(self): pass\n"
              "def factory(): return Channel()\nvalue = factory()\n");
    const char *entry =
        "from kit.events import first as imported\n"
        "import kit.events as ev\nfrom kit import events as hub\nfrom unknown import value\n"
        "from other import events as bad\nfrom swapped import item\n"
        "from late import instance\nfrom empty import events as empty_events\n"
        "def empty_package(): empty_events.bus.deliver()\n"
        "def too_early(): instance.deliver()\n"
        "def overwritten(): bad.first.attach()\n"
        "def custom(): item.attach()\n"
        "def decorated(): imported.hidden()\n"
        "class Config:\n    def configure(self):\n        self.label = 'x'\n"
        "        return self.label.title()\n"
        "def external(): ev.plain.deliver()\n"
        "def inherited(): imported.deliver()\n"
        "def direct(): imported.attach()\n"
        "def qualified():\n    ev.second.active = True\n    ev.second.detach()\n"
        "def named(): hub.first.attach()\n"
        "def shadow(ev): ev.second.attach()\n"
        "def later():\n    ev.second.attach()\n    ev = None\n"
        "def changed():\n    imported = None\n    imported.attach()\n"
        "def dynamic(): value.attach()\n"
        "def rebound(): ev.item.detach()\n";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        const char *workers = parallel ? "4" : "1";
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        char edited[2048];
        snprintf(edited, sizeof(edited), provider, "Channel");
        tmb_write(dir, "kit/events.py", edited);
        snprintf(edited, sizeof(edited), "%sdef extra(): ev.first.attach()\n", entry);
        tmb_write(dir, "entry.py", edited);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, workers);
        int n = cbm_pipeline_worker_count_test_last();
        if (rc || (parallel && n <= 1) || !module_instance_edges(db, n, false))
            ok = false;
        snprintf(edited, sizeof(edited), "%sdef extra(): ev.first.detach()\n", entry);
        tmb_write(dir, "entry.py", edited);
        if (tmb_index(dir, db, workers) ||
            cbm_pipeline_incremental_test_last_route() != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR ||
            !module_instance_edges(db, n, true))
            ok = false;
        /* Only the right-hand side changes. A stale constructor would
         * leave both direct and inherited edges on the old class. */
        snprintf(edited, sizeof(edited), provider, "Other");
        tmb_write(dir, "kit/events.py", edited);
        const char *changed =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t "
            "ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='entry.py' "
            "AND s.name IN ('direct','named','extra','inherited') "
            "AND t.qualified_name LIKE ?1 AND t.name LIKE ?2";
        if (tmb_index(dir, db, workers) || tmb_int(db, changed, "%.events.Other.%", "%") != 3 ||
            tmb_int(db, changed, "%.events.Channel.%", "%") != 0 ||
            tmb_int(db, changed, "%", "deliver") != 0)
            ok = false;
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_constructed_field) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "service.py",
              "class Sender:\n    def deliver(self): return 1\n"
              "class Other:\n    def deliver(self): return 2\n"
              "def factory(): return Other()\n"
              "class Service:\n    transport = Sender()\n    dynamic = factory()\n");
    tmb_write(dir, "entry.py",
              "from service import Service\n"
              "def ship(): return Service.transport.deliver()\n"
              "def unknown(): return Service.dynamic.deliver()\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.qualified_name LIKE ?2";
        int good = tmb_int(db, sql, "ship", "%.Sender.deliver");
        int bad =
            tmb_int(db, sql, "ship", "%.Other.deliver") + tmb_int(db, sql, "unknown", "%.deliver");
        if (rc || (parallel && workers <= 1) || good != 1 || bad) {
            printf("\n class field workers %d picked %d decoy %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_matrix) {
    const char *keys[] = {"item", "item"};
    const char *vals[] = {"proj.lib.Widget", "proj.other.Widget"};
    int failed = 0;
    for (int i = 0; i < CBM_LANG_COUNT; i++) {
        CBMLanguage lang = (CBMLanguage)i;
        cbm_registry_t *r = cbm_registry_new();
        cbm_registry_add_lang(r, "Widget", vals[0], "Class", lang, false);
        cbm_registry_add_lang(r, "start", "proj.lib.Widget.start", "Method", lang, false);
        cbm_registry_add_lang(r, "start", "proj.other.Widget.start", "Method", lang, false);
        cbm_registry_add_lang(r, "missing", "proj.other.Widget.missing", "Method", lang, false);
        cbm_resolution_t call = cbm_registry_resolve_call_scoped(
            r, "item.start", "proj.app", keys, vals, 1, lang, "proj.app.run", false);
        cbm_resolution_t ref =
            cbm_registry_resolve_ref(r, "item.start", "proj.app", keys, vals, 1, lang, false);
        cbm_resolution_t absent = cbm_registry_resolve_call_scoped(
            r, "item.missing", "proj.app", keys, vals, 1, lang, "proj.app.run", false);
        cbm_resolution_t conflict =
            cbm_registry_resolve_ref(r, "item.start", "proj.app", keys, vals, 2, lang, false);
        if (!call.qualified_name || strcmp(call.qualified_name, "proj.lib.Widget.start") ||
            !ref.qualified_name || strcmp(ref.qualified_name, "proj.lib.Widget.start") ||
            (absent.qualified_name && *absent.qualified_name) ||
            (conflict.qualified_name && *conflict.qualified_name)) {
            if (++failed <= 5)
                printf("\n binding failed for language %d\n", i);
        }
        cbm_registry_free(r);
    }
    ASSERT_EQ(failed, 0);
    PASS();
}

TEST(crossfile_deploy) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "vars.tf", "variable \"dup\" {}\nvariable \"safe\" {}\n");
    tmb_write(dir, "more.tf", "variable \"dup\" {}\n");
    tmb_write(dir, "use.tf",
              "output \"bad\" {\n value = var.dup\n}\noutput \"good\" {\n value = var.safe\n}\n");
    tmb_write(dir, "charts.tf",
              "resource \"helm_release\" \"a\" {\n chart = \"cache\"\n repository = "
              "\"https://one.example/charts\"\n}\n"
              "resource \"helm_release\" \"b\" {\n chart = \"cache\"\n repository = "
              "\"https://two.example/charts\"\n}\n");
    const char *dup = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: dup\n";
    tmb_write(dir, "one.yaml", dup);
    tmb_write(dir, "two.yaml", dup);
    tmb_write(dir, "only.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: safe\n");
    tmb_write(dir, "app.yaml",
              "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: app\nspec:\n"
              "  template:\n    spec:\n      containers:\n        - name: app\n          image: "
              "acme/web\n"
              "          envFrom:\n            - configMapRef:\n                name: dup\n"
              "            - configMapRef:\n                name: safe\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *uses =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='USAGE' AND s.name=?1 AND t.name=?2";
        int bad = tmb_int(db, uses, "output.bad", "variable.dup");
        int good = tmb_int(db, uses, "output.good", "variable.safe");
        const char *refs =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path=?1 AND t.label='Resource' AND t.name=?2";
        int amb = tmb_int(db, refs, "app.yaml", "ConfigMap/dup");
        int unique = tmb_int(db, refs, "app.yaml", "ConfigMap/safe");
        int charts = tmb_int(db,
                             "SELECT count(DISTINCT e.target_id) FROM edges e JOIN nodes s ON "
                             "s.id=e.source_id WHERE e.type='DEPLOYS' AND s.file_path=?1",
                             "charts.tf", NULL);
        if (rc || (parallel && workers <= 1) || bad || good != 1 || amb || unique != 1 ||
            charts != 2) {
            printf("\n deployment workers %d tf %d/%d k8s %d/%d charts %d\n", workers, good, bad,
                   unique, amb, charts);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_qualified_type) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "kit.hpp", "namespace kit {struct Client {void send() {}};}\n");
    tmb_write(dir, "other.hpp", "namespace kit {struct Client {};}\n");
    tmb_write(dir, "decoy.cpp", "namespace other {struct Client {void send() {}};}\n");
    tmb_write(dir, "app.cpp", "#include \"kit.hpp\"\nvoid run(kit::Client& item){item.send();}\n");
    tmb_write(dir, "bad.cpp", "#include \"kit.hpp\"\nvoid wrong(absent::Client& item){}\n");
    tmb_write(
        dir, "both.cpp",
        "#include \"kit.hpp\"\n#include \"other.hpp\"\nvoid ambiguous(kit::Client& item){}\n");
    tmb_write(dir, "middle.hpp", "#include \"deep.hpp\"\n");
    tmb_write(dir, "probe.cpp",
              "#if __has_include(\"kit.hpp\")\n#endif\nvoid probe(kit::Client& x){}\n");
    tmb_write(dir, "later.cpp", "void before(kit::Client& x){}\n#include \"kit.hpp\"\n");
    tmb_write(dir, "inactive.cpp",
              "#if 0\n#include \"kit.hpp\"\n#endif\nvoid inactive(kit::Client& x){}\n");
    tmb_write(dir, "deep.cpp", "#include \"middle.hpp\"\nvoid deep_run(deep::Client& item){}\n");
    tmb_write(dir, "shadow.hpp", "namespace local {struct Client {};}\n");
    char src[320];
    snprintf(src, sizeof(src), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(src), 0);
    tmb_write(dir, "src/shadow.hpp", "namespace local {struct Client {};}\n");
    tmb_write(dir, "src/client.cpp",
              "#include \"shadow.hpp\"\nvoid local_run(local::Client& item){}\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        tmb_write(dir, "deep.hpp", "namespace deep {struct Client {};}\n");
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND t.name='Client' "
                          "AND s.file_path=?1 AND t.file_path LIKE ?2";
        int direct = tmb_int(db, sql, "app.cpp", "kit.hpp");
        int local_header = tmb_int(db, sql, "src/client.cpp", "src/shadow.hpp");
        int bad = tmb_int(db, sql, "bad.cpp", "%") + tmb_int(db, sql, "both.cpp", "%") +
                  tmb_int(db, sql, "app.cpp", "decoy.cpp");
        int imported =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
                    "t.id=e.target_id WHERE e.type='IMPORTS' AND s.file_path=?1 AND t.file_path=?2",
                    "src/client.cpp", "src/shadow.hpp");
        int called = tmb_int(db,
                             "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                             "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND t.name='send' "
                             "AND s.file_path=?1 AND t.file_path=?2",
                             "app.cpp", "kit.hpp");
        bad += tmb_int(db, sql, "probe.cpp", "%") + tmb_int(db, sql, "later.cpp", "%") +
               tmb_int(db, sql, "inactive.cpp", "%");
        int deep = tmb_int(db, sql, "deep.cpp", "deep.hpp");
        tmb_write(dir, "deep.hpp", "namespace changed {struct Client {};}\n");
        int refresh = tmb_index(dir, db, parallel ? "4" : "1");
        int stale = tmb_int(db, sql, "deep.cpp", "%");
        tmb_write(dir, "deep.hpp",
                  "#pragma once\n#include \"middle.hpp\"\nnamespace deep {struct Client {};}\n");
        int rebuilt = tmb_index(dir, db, parallel ? "4" : "1");
        int restored = tmb_int(db, sql, "deep.cpp", "deep.hpp");
        if (rc || refresh || rebuilt || restored != 1 || deep != 1 || stale ||
            (parallel && workers <= 1) || direct != 1 || local_header != 1 || imported != 1 ||
            called != 1 || bad) {
            printf("\n qualified workers %d direct %d near %d imported %d called %d bad %d deep %d "
                   "stale %d restored %d\n",
                   workers, direct, local_header, imported, called, bad, deep, stale, restored);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_module_identity) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(
        dir, "client.erl",
        "-module(client).\n-import(kit,[send/0]).\n-export([run/0]).\nrun() -> kit:send(), "
        "kit:hidden(), absent:send(), clash:send().\nlocal() -> send().\ntake() -> fun "
        "kit:send/0.\nwrong() -> kit:send(1), stray(), send(2, 3), fun kit:send/1.\nagain() -> "
        "kit:send(1,2), helpers:open({a,b}), helpers:open(one,two), here().\nhere() -> ok.\n");
    tmb_write(dir, "left.erl", "-module(clash).\n-export([send/0]).\nsend() -> ok.\n");
    tmb_write(dir, "right.erl", "-module(clash).\n-export([send/0]).\nsend() -> ok.\n");
    tmb_write(dir, "provider.erl",
              "-module(kit).\n-compile(nowarn_export_all).\n-export([send/0,send/2]).\nsend() -> "
              "ok.\nsend(A,B) -> {A,B}.\nhidden() -> ok.\n");
    tmb_write(
        dir, "helpers.erl",
        "-module(helpers).\n-compile(export_all).\nopen({A,B}) -> {A,B}.\nopen(A,B) -> {A,B}.\n");
    tmb_write(dir, "decoy.erl",
              "-module(other).\n-export([send/0, stray/0]).\nsend() -> ok.\nstray() -> ok.\n");
    tmb_write(dir, "consumer.ex",
              "defmodule Consumer do\n alias My.Tools, as: Tools\n import My.Shared\n def run(), "
              "do: Tools.deliver()\n def inner(), do: shared()\n def take(), do: {&shared/0, "
              "&Tools.deliver/0}\n def stray(), do: invented()\n def nested(), do: {Tools.other(), "
              "My.Shared.outer_only()}\n "
              "def missing(), do: Tools.hidden()\nend\n");
    tmb_write(dir, "provider_ex.ex",
              "defmodule My.Tools do\n defmodule Error do\n  def other(), do: :oops\n end\n def "
              "deliver(), do: :ok\n defp hidden(), do: :ok\nend\n");
    tmb_write(dir, "ambiguous.ex",
              "defmodule Ambiguous do\n import My.Shared\n import My.More\n def run(), do: "
              "shared()\nend\n");
    tmb_write(dir, "more.ex", "defmodule My.More do\n def shared(), do: :oops\nend\n");
    tmb_write(dir, "shared.ex",
              "defmodule My.First do\n def outer_only(), do: :oops\nend\ndefmodule My.Shared do\n "
              "def shared(), do: :ok\nend\n");
    tmb_write(dir, "decoy_ex.ex",
              "defmodule Tools do\n def invented(), do: :oops\n def deliver(), do: :ok\nend\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql = "SELECT count(DISTINCT e.type) FROM edges e JOIN nodes s ON "
                          "s.id=e.source_id JOIN nodes t ON "
                          "t.id=e.target_id WHERE s.file_path=?1 AND e.type IN "
                          "('CALLS','USAGE','IMPORTS') AND t.file_path=?2";
        int erl = tmb_int(db, sql, "client.erl", "provider.erl");
        int ex = tmb_int(db, sql, "consumer.ex", "provider_ex.ex");
        int bad = tmb_int(db, sql, "client.erl", "decoy.erl") +
                  tmb_int(db, sql, "consumer.ex", "decoy_ex.ex");
        bad += tmb_int(db, sql, "client.erl", "left.erl") +
               tmb_int(db, sql, "client.erl", "right.erl");
        bad += tmb_int(
            db,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type IN ('CALLS','USAGE') AND s.name=?1 AND t.file_path=?2",
            "wrong", "provider.erl");
        int direct = tmb_int(
            db,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 AND t.file_path=?2 AND "
            "t.name='send' AND json_extract(e.properties,'$.strategy')='declared_module'",
            "client.erl", "provider.erl");
        const char *private_edge =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path=?1 AND t.file_path<>s.file_path AND t.name=?2 AND "
            "e.type IN ('CALLS','USAGE')";
        bad += tmb_int(db, private_edge, "client.erl", "hidden") +
               tmb_int(db, private_edge, "consumer.ex", "hidden");
        bad += tmb_int(db, private_edge, "consumer.ex", "other");
        bad += tmb_int(db, private_edge, "consumer.ex", "outer_only");
        int shared = tmb_int(db, sql, "consumer.ex", "shared.ex");
        const char *refs =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='USAGE' AND s.name=?1 AND t.file_path=?2";
        int captures = tmb_int(db, refs, "take", "shared.ex") +
                       tmb_int(db, refs, "take", "provider_ex.ex") +
                       tmb_int(db, refs, "take", "provider.erl");
        bad += tmb_int(db, refs, "run", "provider.erl") +
               tmb_int(db, refs, "run", "provider_ex.ex") + tmb_int(db, refs, "inner", "shared.ex");
        bad += tmb_int(db, private_edge, "ambiguous.ex", "shared");
        bad += tmb_int(db,
                       "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t "
                       "ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND s.file_path=?2",
                       "take", "consumer.ex");
        int overloads = tmb_int(db,
                                "SELECT count(DISTINCT t.id) FROM edges e JOIN nodes s ON "
                                "s.id=e.source_id JOIN nodes t ON t.id=e.target_id WHERE "
                                "e.type='CALLS' AND s.name=?1 AND t.file_path=?2 AND t.name='open'",
                                "again", "helpers.erl");
        int local = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND "
                            "t.name=?2 AND s.file_path=t.file_path",
                            "again", "here");
        if (rc || (parallel && workers <= 1) || captures != 3 || shared != 3 || overloads != 2 ||
            local != 1 || direct != 3 || erl != 3 || ex != 3 || bad) {
            printf("\n module workers %d erl %d ex %d wrong %d direct %d overload %d local %d "
                   "shared %d refs %d\n",
                   workers, erl, ex, bad, direct, overloads, local, shared, captures);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_sourced_functions) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "client.sh", "source ./kit.sh\nrun() { deliver; missing; }\n");
    tmb_write(dir, "kit.sh", "deliver() { :; }\n");
    tmb_write(dir, "kits.sh", "deliver() { :; }\nmissing() { :; }\n");
    tmb_write(dir, "consumer.R", "source(\"data.R\")\nrun <- function() { store(); absent() }\n");
    tmb_write(dir, "data.R", "store <- function() { 1 }\n");
    tmb_write(dir, "dataset.R", "store <- function() { 1 }\nabsent <- function() { 1 }\n");
    tmb_write(dir, "both.sh", "source ./kit.sh\nsource ./kits.sh\nrun() { deliver; }\n");
    tmb_write(dir, "own.sh", "source ./kit.sh\ndeliver() { :; }\nrun() { deliver; }\n");
    tmb_write(
        dir, "sub.sh",
        "main() { (\n . $(dirname $0)/kit.sh\n deliver\n); deliver; }\nother() { deliver; }\n");
    tmb_write(dir, "repeat.sh", "one() { . ./kit.sh; deliver; }\ntwo() { . ./kit.sh; deliver; }\n");
    tmb_write(dir, "beside.sh", ". $(dirname $0)/kit.sh\nrun() { deliver; }\n");
    tmb_write(dir, "variable.sh",
              "BASE=\"$(cd -- \"$(dirname -- \"$0\")\" && pwd)\" || exit 1\n# comment\n"
              ". \"$BASE/kit.sh\"\nrun() { deliver; }\n");
    tmb_write(dir, "reassigned.sh",
              "BASE=\"$(dirname \"$0\")\"\nBASE=elsewhere\n"
              ". \"$BASE/kit.sh\"\nrun() { deliver; }\n");
    tmb_write(dir, "literal.sh", ". '$(dirname $0)/kit.sh'\nrun() { deliver; }\n");
    tmb_write(dir, "later.sh", "run() { deliver; }\nsource ./kit.sh\n");
    tmb_write(dir, "dynamic.sh", "source \"$file\"\nrun() { missing; }\n");
    tmb_write(dir, "package.R", "library(dataset)\nrun <- function() { absent() }\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                      "AND t.file_path=?2 AND t.name IN ('deliver','missing','store','absent')";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int sh = tmb_int(db, sql, "client.sh", "kit.sh");
        int r = tmb_int(db, sql, "consumer.R", "data.R");
        int own = tmb_int(db, sql, "own.sh", "own.sh");
        int repeated = tmb_int(db, sql, "repeat.sh", "kit.sh");
        int relative = tmb_int(db, sql, "beside.sh", "kit.sh") +
                       tmb_int(db, sql, "variable.sh", "kit.sh") +
                       tmb_int(db, sql, "sub.sh", "kit.sh");
        int bad =
            tmb_int(db, sql, "client.sh", "kits.sh") + tmb_int(db, sql, "consumer.R", "dataset.R") +
            tmb_int(db, sql, "both.sh", "kit.sh") + tmb_int(db, sql, "both.sh", "kits.sh") +
            tmb_int(db, sql, "own.sh", "kit.sh") + tmb_int(db, sql, "later.sh", "kit.sh") +
            tmb_int(db, sql, "reassigned.sh", "kit.sh") + tmb_int(db, sql, "literal.sh", "kit.sh") +
            tmb_int(db, sql, "dynamic.sh", "kits.sh") + tmb_int(db, sql, "package.R", "dataset.R");
        if (rc || (parallel && workers <= 1) || sh != 1 || r != 1 || own != 1 || relative != 3 ||
            repeated != 2 || bad) {
            printf("\n source workers=%d sh=%d r=%d local=%d relative=%d repeated=%d wrong=%d\n",
                   workers, sh, r, own, relative, repeated, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_c_internal_linkage) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "client.c",
              "#include \"api.h\"\nstatic void own(void) {}\n"
              "void run(void) { deliver(); buried(); missing(); own(); external(); }\n");
    tmb_write(dir, "api.h",
              "#include \"inner.h\"\nstatic inline void deliver(void) {}\nvoid external(void);\n");
    tmb_write(dir, "inner.h", "static inline void buried(void) {}\n");
    tmb_write(dir, "other.c",
              "static inline void deliver(void) {}\nstatic void missing(void) {}\n"
              "static inline void buried(void) {}\nvoid external(void) {}\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='client.c' "
                      "AND t.file_path=?1 AND (?2 IS NULL OR t.name=?2)";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int direct = tmb_int(db, sql, "api.h", "deliver");
        int nested = tmb_int(db, sql, "inner.h", "buried");
        int own = tmb_int(db, sql, "client.c", "own");
        int external = tmb_int(db, sql, "other.c", "external");
        int bad = tmb_int(db, sql, "other.c", NULL) - external;
        if (rc || (parallel && workers <= 1) || direct != 1 || nested != 1 || own != 1 ||
            external != 1 || bad) {
            printf("\n C workers=%d direct=%d nested=%d own=%d external=%d wrong=%d\n", workers,
                   direct, nested, own, external, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_scala_receiver) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "Provider.scala", "package lib\nclass Client { def send(): Unit = {} }\n");
    tmb_write(dir, "Other.scala",
              "package other\nclass Client { def send(): Unit = {}; def missing(): Unit = {} }\n");
    tmb_write(dir, "Use.scala",
              "package app\nimport lib.Client\nobject App {\n"
              "def run(item: Client): Unit = {item.send()}\n"
              "def bad(item: Client): Unit = {item.missing()}\n}\n");
    const char *sql =
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
        "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='Use.scala' "
        "AND t.file_path=?1 AND (?2 IS NULL OR t.name=?2)";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int good = tmb_int(db, sql, "Provider.scala", "send");
        int bad = tmb_int(db, sql, "Other.scala", NULL);
        if (rc || (parallel && workers <= 1) || good != 1 || bad) {
            printf("\n Scala workers=%d imported=%d wrong=%d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_member_invocations) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "app.d",
              "module app;\nimport kit : Client;\n"
              "void run(Client item){item.send();}\n");
    tmb_write(dir, "kit.d", "module kit;\nclass Client {void available(){}}\n");
    tmb_write(dir, "decoy.d", "module decoy;\nclass Client {void send(){}}\n");
    tmb_write(dir, "use.dart", "import 'api.dart';\nvoid run(Client item){item.submit();}\n");
    tmb_write(dir, "api.dart", "class Client {void available() {}}\n");
    tmb_write(dir, "other.dart", "class Client {void submit() {} void available() {}}\n");
    tmb_write(dir, "valid.dart", "import 'api.dart';\nvoid run(Client item){item.available();}\n");
    tmb_write(dir, "hidden.dart",
              "import 'api.dart' hide Client;\nvoid run(Client item){item.available();}\n");
    tmb_write(dir, "conflict.dart",
              "import 'api.dart';\nimport 'other.dart';\n"
              "void run(Client item){item.available();}\n");
    const char *calls = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                        "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                        "AND t.name='available' AND t.file_path=?2";
    const char *sql =
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
        "nodes t ON t.id=e.target_id WHERE e.type IN ('CALLS','USAGE','CALL_REFERENCE') "
        "AND s.file_path=?1 AND t.file_path=?2";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int d = tmb_int(db, sql, "app.d", "decoy.d");
        int dart = tmb_int(db, sql, "use.dart", "other.dart");
        int good = tmb_int(db, calls, "valid.dart", "api.dart");
        dart += tmb_int(db, calls, "valid.dart", "other.dart") +
                tmb_int(db, calls, "hidden.dart", "api.dart") +
                tmb_int(db, calls, "conflict.dart", "api.dart") +
                tmb_int(db, calls, "conflict.dart", "other.dart");
        if (rc || (parallel && workers <= 1) || d || dart || good != 1) {
            printf("\n member workers=%d wrong D=%d Dart=%d valid=%d\n", workers, d, dart, good);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_explicit_providers) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "lib.d",
              "module lib;\nvoid helper() {}\nclass Client { void deliver() { helper(); } private "
              "void secret() {} }\n"
              "class Other { void absent() {} }\n");
    tmb_write(dir, "wrong.d", "module wrong;\nclass Client { void deliver() {} }\n");
    tmb_write(dir, "use.d",
              "module use;\nimport lib : Client;\n"
              "void run(Client item){item.deliver();}\n"
              "void bad(Client item){item.absent();}\n"
              "void denied(Client item){item.secret();}\n");
    tmb_write(dir, "kit.ml", "let send x = x + 1\n");
    tmb_write(dir, "other.ml", "let send x = x\nlet absent x = x\n");
    tmb_write(dir, "caller.ml", "open Kit\nlet run x = Kit.send x\nlet bad x = Kit.absent x\n");
    tmb_write(dir, "project.godot", "config_version=5\n");
    tmb_write(dir, "api.gd", "extends Node\nfunc submit():\n    pass\n");
    tmb_write(dir, "wronglib.gd",
              "extends Node\nfunc submit():\n    pass\nfunc absent():\n    pass\n");
    tmb_write(dir, "scene.gd",
              "extends Node\nconst Kit = preload(\"res://api.gd\")\n"
              "func run(item: Kit):\n    item.submit()\n"
              "func bad(item: Kit):\n    item.absent()\n");
    const char *sql =
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
        "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
        "AND s.name='run' AND t.file_path=?2 AND t.name IN ('deliver','submit','send')";
    const char *imports = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='IMPORTS' AND s.file_path=?1 "
                          "AND t.file_path=?2";
    const char *wrong =
        "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
        "nodes t ON t.id=e.target_id WHERE s.file_path=?1 AND s.file_path<>t.file_path "
        "AND e.type IN ('CALLS','USAGE','CALL_REFERENCE','IMPORTS') "
        "AND (t.file_path<>?2 OR t.name IN ('absent','secret'))";
    const char *owner = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                        "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                        "AND s.label='Method' AND s.qualified_name LIKE '%.lib.Client.deliver' "
                        "AND t.name=?2";
    const char *cases[][2] = {{"use.d", "lib.d"}, {"caller.ml", "kit.ml"}, {"scene.gd", "api.gd"}};
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        if (tmb_int(db, owner, "lib.d", "helper") != 1) {
            printf("\n missing D caller ownership workers=%d\n", workers);
            ok = false;
        }
        for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
            const char *src = cases[i][0], *dest = cases[i][1];
            int good = tmb_int(db, sql, src, dest), imp = tmb_int(db, imports, src, dest);
            int bad = tmb_int(db, wrong, src, dest);
            if (rc || (parallel && workers <= 1) || good != 1 || imp != 1 || bad) {
                printf("\n provider %s workers=%d calls=%d imports=%d wrong=%d\n", src, workers,
                       good, imp, bad);
                ok = false;
            }
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_provider_boundaries) {
    char dir[256], db[320], nested[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "lib.d",
              "module lib;\nclass Client { private: void secret() {} public: void ok() {} }\n");
    tmb_write(dir, "use.d",
              "module use;\nimport lib : Client;\n"
              "void run(Client item){item.secret();}\n"
              "void active(Client item){item.ok();}\n");
    tmb_write(dir, "kit.ml", "let send x = x + 1\n");
    tmb_write(dir, "shadow.ml",
              "open Kit\nmodule Kit = struct let send x = x end\nlet run x = Kit.send x\n");
    tmb_write(dir, "local.ml",
              "open Kit\nlet run x = let module Kit = Other in Kit.send x\nlet restored x = "
              "Kit.send x\n");
    tmb_write(dir, "other.ml", "let send x = x\n");
    tmb_write(dir, "project.godot", "config_version=5\n");
    tmb_write(dir, "api.gd", "extends Node\nfunc submit():\n    pass\n");
    snprintf(nested, sizeof(nested), "%s/game", dir);
    ASSERT_EQ(cbm_mkdir(nested), 0);
    tmb_write(dir, "game/project.godot", "config_version=5\n");
    tmb_write(dir, "game/api.gd", "extends Node\nfunc submit():\n    pass\n");
    tmb_write(dir, "game/scene.gd",
              "extends Node\nconst Kit = preload(\"res://api.gd\")\n"
              "func run(item: Kit):\n    item.submit()\n");
    tmb_write(dir, "game/missing.gd",
              "extends Node\nconst Kit = preload(\"res://missing/api.gd\")\n"
              "func run(item: Kit):\n    item.submit()\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                      "AND t.file_path=?2 AND t.name IN ('secret','send','submit')";
    const char *pub = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                      "AND t.file_path=?2 AND t.name='ok'";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int d = tmb_int(db, sql, "use.d", "lib.d");
        int good = tmb_int(db, pub, "use.d", "lib.d");
        int ml = tmb_int(db, sql, "shadow.ml", "kit.ml") +
                 tmb_int(db,
                         "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                         "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                         "AND s.name='run' AND t.file_path=?2",
                         "local.ml", "kit.ml");
        int after = tmb_int(db, sql, "local.ml", "kit.ml");
        int gd = tmb_int(db, sql, "game/scene.gd", "api.gd") +
                 tmb_int(db, sql, "game/missing.gd", "api.gd") +
                 tmb_int(db, sql, "game/missing.gd", "game/api.gd");
        int nested_call = tmb_int(db, sql, "game/scene.gd", "game/api.gd");
        if (rc || (parallel && workers <= 1) || d || ml || gd || good != 1 || after != 1 ||
            nested_call != 1) {
            printf("\n boundaries workers=%d wrong D=%d ML=%d GD=%d public=%d nested=%d\n", workers,
                   d, ml, gd, good, nested_call);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_provider_exports) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "lib.d",
              "module lib;\nprivate class Client { public void secret() {} }\n"
              "private:\nclass Restricted { public void limited() {} }\n"
              "public:\nclass Visible { private { void inside() {} } void outside() {} }\n");
    tmb_write(dir, "use.d",
              "module use;\nimport lib : Client;\nimport lib : Restricted;\nimport lib : Visible;\n"
              "void run(Client item){item.secret();}\n"
              "void blocked(Restricted item){item.limited();}\n"
              "void nested(Visible item){item.inside();}\n"
              "void valid(Visible item){item.outside();}\n");
    tmb_write(dir, "kit.ml", "let hidden x = x + 1\nlet shown x = x\n");
    tmb_write(dir, "kit.mli",
              "(** Public API *)\nmodule X : sig val hidden : int -> int end\n"
              "val shown :\n  int -> int\n");
    tmb_write(dir, "caller.ml", "open Kit\nlet run x = Kit.hidden x\nlet active x = Kit.shown x\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                      "AND s.file_path<>t.file_path AND t.name=?2";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int d = tmb_int(db, sql, "use.d", "secret");
        int section = tmb_int(db, sql, "use.d", "limited");
        int inside = tmb_int(db, sql, "use.d", "inside");
        int outside = tmb_int(db, sql, "use.d", "outside");
        int ml = tmb_int(db, sql, "caller.ml", "hidden");
        int shown = tmb_int(db, sql, "caller.ml", "shown");
        if (rc || (parallel && workers <= 1) || d || section || inside || outside != 1 || ml ||
            shown != 1) {
            printf(
                "\n exports workers=%d wrong D=%d section=%d inside=%d outside=%d ML=%d shown=%d\n",
                workers, d, section, inside, outside, ml, shown);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_ocaml_qualified_values) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "kit.ml", "let send x = x\nlet secret x = x\n");
    tmb_write(dir, "kit.mli", "val send : int -> int\n");
    tmb_write(dir, "alias.ml", "let send x = x\nlet of_string x = x\nlet stray x = x\n");
    tmb_write(dir, "unit.ml",
              "let info x = x\nmodule Hidden = struct\n"
              "  let info x = Kit.send x\n  let private_only x = x\nend\n"
              "include Wrap.Make (struct let info x = x end)\n");
    tmb_write(dir, "reader.ml", "let call x = Unit.info x\nlet missing x = Unit.private_only x\n");
    tmb_write(dir, "user.ml",
              "let direct x = Kit.send x\nlet saved = Kit.send\n"
              "let local x = x\nlet keep x = local x\nlet same = local\n"
              "let parameter local = local\nlet bind x = let local = x in local\n"
              "let hidden x = Kit.secret x\nlet hidden_ref = Kit.secret\n"
              "let shadow x = let module Kit = Other in Kit.send x\n"
              "let shadow_ref = let module Kit = Other in Kit.send\n");
    tmb_write(dir, "consumer.ml",
              "open Kit\nlet bogus x = Unknown.of_string x\nlet bogus_ref = Unknown.of_string\n"
              "let missing x = stray x\nlet missing_ref = stray\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE s.file_path='user.ml' AND s.name=?1 "
                      "AND t.file_path='kit.ml' AND t.name='send' AND e.type=?2";
    const char *bad = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type IN ('CALLS','USAGE') "
                      "AND s.file_path=?1 AND t.file_path=?2";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int called = tmb_int(db, sql, "direct", "CALLS");
        int saved = tmb_int(db, sql, "saved", "USAGE");
        int total = tmb_int(db, bad, "user.ml", "kit.ml");
        int false_hits =
            tmb_int(db, bad, "consumer.ml", "alias.ml") + tmb_int(db, bad, "user.ml", "alias.ml");
        int local = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                            "AND t.name=?2 AND t.file_path='user.ml'",
                            "keep", "local");
        int owner = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                            "AND t.file_path=?2 AND t.name='info' AND t.start_line=1",
                            "reader.ml", "unit.ml");
        int nested = tmb_int(
            db,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
            "AND t.file_path=?2 AND s.qualified_name LIKE '%.Hidden.info' AND t.name='send'",
            "unit.ml", "kit.ml");
        int targets = tmb_int(db, bad, "reader.ml", "unit.ml");
        int local_refs =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.file_path=?1 "
                    "AND t.file_path=?1 AND t.name=?2",
                    "user.ml", "local");
        int same =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.file_path='user.ml' "
                    "AND s.name=?1 AND t.name=?2",
                    "same", "local");
        if (rc || (parallel && workers <= 1) || called != 1 || saved != 1 || total != 2 ||
            false_hits || local != 1 || owner != 1 || nested != 1 || targets != 1 ||
            local_refs != 1 || same != 1) {
            printf("\n local refs=%d same=%d", local_refs, same);
            printf("\n owner=%d nested=%d targets=%d", owner, nested, targets);
            printf("\n OCaml workers=%d direct=%d saved=%d total=%d wrong=%d local=%d\n", workers,
                   called, saved, total, false_hits, local);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_ocaml_open_values) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "kit.ml", "let send x = x\nlet secret x = x\n");
    tmb_write(dir, "kit.mli", "val send : int -> int\n");
    tmb_write(dir, "other.ml", "let send x = x\n");
    tmb_write(dir, "use.ml",
              "let early x = send x\nopen Kit\nlet save = send\nlet live x = send x\n"
              "let param send = send 2\nlet inner x = let send z = z in send x\n"
              "let nested x = let open Other in send x\nlet hidden x = secret x\n"
              "let send x = x\nlet after x = send x\n");
    tmb_write(dir, "two.ml",
              "open Kit\nlet first x = send x\nopen Other\nlet second x = send x\n"
              "open Missing\nlet unknown x = send x\n");
    tmb_write(dir, "alias.ml", "module Kit = Other\nopen Kit\nlet use x = send x\n");
    tmb_write(dir, "order.ml",
              "let send x = x\nlet before = send\nopen Kit\n"
              "let after = send\nlet run x = send x\nlet param send = send\n"
              "let invoke send = send 2\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE s.file_path='use.ml' AND s.name=?1 "
                      "AND t.file_path='kit.ml' AND t.name='send' AND e.type=?2 "
                      "AND json_extract(e.properties,'$.strategy')='declared_module'";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int called = tmb_int(db, sql, "live", "CALLS");
        int saved = tmb_int(db, sql, "save", "USAGE");
        int total =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type IN ('CALLS','USAGE') "
                    "AND s.file_path IN ('use.ml','two.ml','alias.ml') AND t.file_path IN (?1,?2)",
                    "kit.ml", "other.ml");
        int alias = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='IMPORTS' AND s.file_path=?1 "
                            "AND t.file_path=?2",
                            "alias.ml", "kit.ml");
        const char *which =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='two.ml' "
            "AND s.name=?1 AND t.file_path=?2 AND t.name='send'";
        int first = tmb_int(db, which, "first", "kit.ml");
        int second = tmb_int(db, which, "second", "other.ml");
        const char *order =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type IN ('CALLS','USAGE') "
            "AND s.file_path='order.ml' AND s.name=?1 AND t.file_path=?2 AND t.name='send'";
        int before = tmb_int(db, order, "before", "order.ml");
        int after = tmb_int(db, order, "after", "kit.ml");
        int run = tmb_int(db, order, "run", "kit.ml");
        int bad = tmb_int(db, order, "after", "order.ml") + tmb_int(db, order, "run", "order.ml") +
                  tmb_int(db, order, "param", "order.ml") + tmb_int(db, order, "param", "kit.ml") +
                  tmb_int(db, order, "invoke", "order.ml") + tmb_int(db, order, "invoke", "kit.ml");
        if (rc || (parallel && workers <= 1) || called != 1 || saved != 1 || total != 4 || alias ||
            first != 1 || second != 1 || before != 1 || after != 1 || run != 1 || bad) {
            printf("\n order before=%d after=%d run=%d bad=%d", before, after, run, bad);
            printf("\n open workers=%d live=%d saved=%d total=%d alias=%d first=%d second=%d\n",
                   workers, called, saved, total, alias, first, second);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_rust_path_result) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add(r, "visit", "proj.src.worker.Task.visit", "Method", false);
    cbm_registry_add(r, "visit", "proj.src.db.Cursor.visit", "Method", false);
    cbm_registry_add(r, "unpack", "proj.src.worker.Task.unpack", "Method", false);
    const char *mod = "proj.src.client";
    cbm_resolution_t ambiguous = cbm_registry_resolve_call_lang(r, "vendor::make().visit", mod,
                                                                NULL, NULL, 0, CBM_LANG_RUST);
    cbm_resolution_t single = cbm_registry_resolve_call_lang(r, "vendor::make().unpack", mod, NULL,
                                                             NULL, 0, CBM_LANG_RUST);
    cbm_resolution_t direct =
        cbm_registry_resolve_call_lang(r, "Task::visit", mod, NULL, NULL, 0, CBM_LANG_RUST);
    bool ok = unresolved(ambiguous) && unresolved(single) &&
              resolves_to(direct, "proj.src.worker.Task.visit");
    if (!ok)
        printf("\n mixed ambiguous=%s single=%s direct=%s\n",
               ambiguous.strategy ? ambiguous.strategy : "-",
               single.strategy ? single.strategy : "-", direct.strategy ? direct.strategy : "-");
    cbm_registry_free(r);
    ASSERT_TRUE(ok);
    PASS();
}

static bool rust_factory_fixture(bool nested) {
    char dir[256], db[320], src[320], root[320];
    if (!tmb_repo(dir, sizeof(dir), TMB_FILLER))
        return false;
    snprintf(root, sizeof(root), "%s%s", dir, nested ? "/kit" : "");
    bool ok = !nested || cbm_mkdir(root) == 0;
    snprintf(src, sizeof(src), "%s/%s", dir, nested ? "kit/src" : "src");
    ok = ok && cbm_mkdir(src) == 0;
    if (nested) {
        snprintf(src, sizeof(src), "%s/kit/src/api", dir);
        ok = ok && cbm_mkdir(src) == 0;
    }
    if (!ok) {
        th_rmtree(dir);
        return false;
    }
    tmb_write(root, "Cargo.toml", "[package]\nname=\"sample\"\nversion=\"0.1.0\"\n");
    tmb_write(root, "src/lib.rs", "pub mod api;\nmod client;\nmod other;\npub mod exports;\n");
    snprintf(src, sizeof(src), "%s/%s", dir, nested ? "kit/src/exports" : "src/exports");
    if (cbm_mkdir(src) != 0) {
        th_rmtree(dir);
        return false;
    }
    tmb_write(root, "src/exports/mod.rs", "mod inner;\npub use self::inner::Alias;\n");
    tmb_write(root, "src/exports/inner.rs",
              "pub struct Alias;\nimpl Alias { pub fn from_inner() {} }\n");
    tmb_write(root, nested ? "src/api/mod.rs" : "src/api.rs",
              "pub struct Client;\npub struct Builder;\n"
              "impl Client { pub fn builder() -> Builder { Builder } }\n"
              "impl Builder { pub fn fresh() -> Self { Builder }\n"
              "pub fn finish(self) {} pub fn static_only() {}\n"
              "pub fn prepare(self, f: impl FnOnce()) -> Builder { f(); self }\n"
              "pub fn again(self) -> Self { self }\n"
              "pub fn reset(self) -> Client { Client }\n"
              "pub fn optional(self) -> Option<Self> { Some(self) } }\n");
    tmb_write(
        root, "src/other.rs",
        "pub struct Builder;\nimpl Builder { pub fn finish(self) {} pub fn absent(self) {} }\n");
    tmb_write(root, "src/client.rs",
              "pub fn direct() { crate::api::Client::builder()\n    .finish(); }\n"
              "pub fn same() { crate::api::Builder::fresh().finish(); }\n"
              "pub fn wrong() { crate::api::Client::builder().absent(); }\n"
              "pub fn static_call() { crate::api::Client::builder().static_only(); }\n"
              "pub fn qualified() { crate::api::Builder::static_only(); }\n"
              "pub fn exported() { crate::exports::Alias::from_inner(); }\n"
              "pub fn chain() { crate::api::Client::builder()\n"
              "    .prepare(|| { std::mem::drop(1.to_string()); })\n    .finish(); }\n"
              "pub fn longer() { crate::api::Builder::fresh().again().again().finish(); }\n"
              "pub fn changed() { crate::api::Builder::fresh().reset().finish(); }\n"
              "pub fn wrapped() { crate::api::Builder::fresh().optional().finish(); }\n"
              "pub fn field() { crate::api::Builder::fresh().again.field().finish(); }\n"
              "pub fn unknown() { crate::absent::Client::builder().finish(); }\n");
    const char *module = nested ? "kit/src/api/mod.rs" : "src/api.rs";
    const char *client = nested ? "kit/src/client.rs" : "src/client.rs";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                          "AND t.file_path=?2 AND t.name='finish'";
        int direct = tmb_int(db, sql, "direct", module);
        int same = tmb_int(db, sql, "same", module);
        int chain = tmb_int(db, sql, "chain", module);
        int longer = tmb_int(db, sql, "longer", module);
        int all = tmb_int(db,
                          "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                          "AND (t.name IN ('finish','absent','static_only') OR s.name=?2)",
                          client, "unknown");
        int qualified =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                    "AND t.file_path=?2 AND t.name='static_only'",
                    "qualified", module);
        int exported =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                    "AND t.file_path=?2 AND t.name='from_inner'",
                    "exported", nested ? "kit/src/exports/inner.rs" : "src/exports/inner.rs");
        if (rc || (parallel && workers <= 1) || direct != 1 || same != 1 || qualified != 1 ||
            chain != 1 || longer != 1 || all != 5 || exported != 1) {
            printf("\n reexported=%d chain=%d longer=%d", exported, chain, longer);
            printf("\n factory nested=%d workers=%d direct=%d same=%d all=%d\n", nested, workers,
                   direct, same, all);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    return ok;
}

TEST(crossfile_rust_factory) {
    ASSERT_TRUE(rust_factory_fixture(false));
    PASS();
}

TEST(crossfile_rust_workspace_factory) {
    ASSERT_TRUE(rust_factory_fixture(true));
    PASS();
}

TEST(crossfile_rust_reexport_factory) {
    char dir[256], db[320], path[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    const char *dirs[] = {"app", "app/src", "facade", "facade/src", "engine", "engine/src"};
    for (size_t i = 0; i < sizeof(dirs) / sizeof(dirs[0]); i++) {
        snprintf(path, sizeof(path), "%s/%s", dir, dirs[i]);
        ASSERT_EQ(cbm_mkdir(path), 0);
    }
    tmb_write(dir, "Cargo.toml", "[workspace]\nmembers = [\"app\", \"facade\", \"engine\"]\n");
    tmb_write(dir, "app/Cargo.toml",
              "[package]\nname=\"app\"\nversion=\"0.1.0\"\nedition=\"2021\"\n"
              "[dependencies]\nfacade={path=\"../facade\"}\n");
    tmb_write(dir, "facade/Cargo.toml",
              "[package]\nname=\"facade\"\nversion=\"0.1.0\"\nedition=\"2021\"\n"
              "[dependencies]\nengine={path=\"../engine\"}\n");
    tmb_write(dir, "engine/Cargo.toml", "[package]\nname=\"engine\"\nversion=\"0.1.0\"\n");
    tmb_write(dir, "engine/src/lib.rs",
              "mod pool;\npub use pool::{Builder, Other, Actual, Decoy};\n");
    tmb_write(dir, "engine/src/pool.rs",
              "pub struct Builder;\npub struct Other;\n"
              "pub trait Actual { fn emit(); }\npub trait Decoy { fn emit(); }\n"
              "impl Builder { pub fn fresh() -> Self { Builder }\n"
              "pub fn threads(self, n: usize) -> Self { self } }\n"
              "impl Other { pub fn threads(self, n: usize) -> Self { self } }\n");
    tmb_write(dir, "facade/src/lib.rs", "pub use {engine};\n");
    tmb_write(dir, "app/src/lib.rs", "mod client;\n");
    tmb_write(dir, "app/src/client.rs",
              "use facade::engine::{Builder, Actual, Decoy};\n"
              "pub fn bound<T: Actual + 'static>() { T::emit(); }\n"
              "pub fn predicate<T>() where T: Actual { T::emit(); }\n"
              "pub fn many<T: Actual + Decoy>() { T::emit(); }\n"
              "pub fn inside() { use facade::engine::{Builder as B, Other}; B::fresh(); }\n"
              "pub fn run() { Builder::fresh()\n    .threads(4); }\n"
              "pub fn value(Builder: usize) { Builder::fresh().threads(Builder); }\n"
              "pub fn missing() { Unknown::fresh().threads(8); }\n"
              "pub fn shadow() { Builder::fresh().threads(9);\n"
              "    use facade::engine::Other as Builder; }\n"
              "pub fn local() { struct Builder; Builder::fresh().threads(10); }\n"
              "pub fn generic<Builder>() { Builder::fresh().threads(11); }\n");
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                          "AND t.file_path='engine/src/pool.rs' AND t.qualified_name LIKE ?2 "
                          "AND json_extract(e.properties,'$.strategy')='factory_return'";
        int methods = tmb_int(db, sql, "run", "%.Builder.threads");
        int factories = tmb_int(db, sql, "run", "%.Builder.fresh");
        int value = tmb_int(db, sql, "value", "%.Builder.threads");
        const char *bound_sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
            "AND t.file_path='engine/src/pool.rs' AND t.qualified_name LIKE ?2";
        int bound = tmb_int(db, bound_sql, "bound", "%.Actual.emit");
        int predicate = tmb_int(db, bound_sql, "predicate", "%.Actual.emit");
        int many = tmb_int(db, bound_sql, "many", "%.emit");
        int inside = tmb_int(db, bound_sql, "inside", "%.Builder.fresh");
        if (bound != 1 || predicate != 1 || many || inside != 1)
            printf("\n bound=%d where=%d many=%d local=%d\n", bound, predicate, many, inside);
        int missing = tmb_int(db, sql, "missing", "%");
        int shadow = tmb_int(db,
                             "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                             "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name IN "
                             "('shadow','local','generic','missing') AND t.file_path=?1 "
                             "AND t.qualified_name LIKE ?2",
                             "engine/src/pool.rs", "%.Builder.%");
        if (shadow)
            printf("\n unexpected Builder edges=%d\n", shadow);
        tmb_rm_db(db);
        ASSERT_EQ(rc, 0);
        ASSERT_TRUE(!parallel || workers > 1);
        ASSERT_EQ(methods, 1);
        ASSERT_EQ(factories, 1);
        ASSERT_EQ(value, 1);
        ASSERT_EQ(missing, 0);
        ASSERT_EQ(shadow, 0);
        ASSERT_EQ(bound, 1);
        ASSERT_EQ(predicate, 1);
        ASSERT_EQ(many, 0);
        ASSERT_EQ(inside, 1);
    }
    th_rmtree(dir);
    PASS();
}

TEST(crossfile_rust_external_paths) {
    char dir[256], db[320], path[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(path, sizeof(path), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(path), 0);
    tmb_write(dir, "Cargo.toml",
              "[package]\nname=\"sample\"\nversion=\"0.1.0\"\nedition=\"2021\"\n"
              "[dependencies]\nremote=\"1\"\nrenamed={package=\"outside\",version=\"1\"}\n");
    tmb_write(dir, "src/lib.rs", "mod client;\nmod shadow;\nmod local;\nmod decoy;\n");
    tmb_write(dir, "src/decoy.rs",
              "pub fn Object() {}\npub fn Error() {}\npub fn decode() {}\n"
              "pub fn from_parts() {}\npub fn parse_value() {}\npub struct Remote(pub u8);\n"
              "pub struct Other;\nimpl Default for Other { fn default() -> Self { Other } }\n");
    tmb_write(dir, "src/local.rs",
              "pub fn decode() {}\nuse crate::client::Reader;\n"
              "impl Reader { pub fn from_parts() -> Self { Reader } }\n");
    tmb_write(dir, "src/client.rs",
              "use remote as other;\n"
              "pub fn external() { remote::Value::Object(); }\n"
              "pub fn renamed_dep() { renamed::Err::Error(); }\n"
              "pub fn aliased() { other::Value::Object(); }\n"
              "pub struct Reader;\nimpl Reader {\n"
              "pub fn read() -> Self { Self::parse_value(); Self::from_parts() }\n"
              "fn parse_value() {}\n}\n"
              "#[derive(Default)]\npub struct Config;\n"
              "impl Config { pub fn init() -> Self { Self::default() } }\n"
              "pub enum Source { Remote(u8) }\n"
              "impl Source { pub fn wrap() -> Self { Self::Remote(1) } }\n");
    tmb_write(dir, "src/shadow.rs",
              "use crate::local as remote;\npub fn scoped() { remote::decode(); }\n");
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                          "AND t.file_path=?2";
        int bad = tmb_int(db, sql, "src/client.rs", "src/decoy.rs");
        int local = tmb_int(db, sql, "src/shadow.rs", "src/local.rs");
        int wrong = tmb_int(db, sql, "src/shadow.rs", "src/decoy.rs");
        int split = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                            "AND t.file_path=?2 AND t.name='from_parts' AND t.label='Method' "
                            "AND (json_extract(e.properties,'$.strategy')='receiver_scope' OR "
                            "json_extract(e.properties,'$.strategy') LIKE 'lsp_%')",
                            "src/client.rs", "src/local.rs");
        int own = tmb_int(db,
                          "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                          "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                          "AND t.name=?2 AND t.label='Method' AND s.file_path=t.file_path",
                          "read", "parse_value");
        tmb_rm_db(db);
        if (bad || wrong || local != 1)
            printf("\n external=%d local=%d wrong=%d workers=%d\n", bad, local, wrong, workers);
        ASSERT_EQ(rc, 0);
        ASSERT_TRUE(!parallel || workers > 1);
        ASSERT_EQ(bad, 0);
        ASSERT_EQ(local, 1);
        ASSERT_EQ(wrong, 0);
        ASSERT_EQ(split, 1);
        ASSERT_EQ(own, 1);
    }
    th_rmtree(dir);
    PASS();
}

TEST(crossfile_rust_self_fallback) {
    CBMCall call = {.callee_name = "Self::parse_value"};
    cbm_gbuf_node_t target = {.label = "Function"};
    ASSERT_TRUE(cbm_pipeline_wrong_call_kind(NULL, CBM_LANG_RUST, &call, "suffix_match", &target));
    target.label = "Method";
    ASSERT_FALSE(cbm_pipeline_wrong_call_kind(NULL, CBM_LANG_RUST, &call, "suffix_match", &target));
    cbm_gbuf_t *graph = cbm_gbuf_new("proj", "/tmp");
    ASSERT_NOT_NULL(graph);
    call.enclosing_func_qn = "proj.client.Reader.parse";
    ASSERT_GT(cbm_gbuf_upsert_node(graph, "Method", "parse", call.enclosing_func_qn, "client.rs", 1,
                                   3, "{}"),
              0);
    target.qualified_name = "proj.extra.Reader.parse_value";
    ASSERT_FALSE(
        cbm_pipeline_wrong_call_kind(graph, CBM_LANG_RUST, &call, "suffix_match", &target));
    target.qualified_name = "proj.extra.Unrelated.parse_value";
    ASSERT_TRUE(cbm_pipeline_wrong_call_kind(graph, CBM_LANG_RUST, &call, "suffix_match", &target));
    ASSERT_FALSE(cbm_pipeline_wrong_call_kind(graph, CBM_LANG_RUST, &call, "lsp_direct", &target));
    cbm_gbuf_free(graph);
    target.label = "Struct";
    call.callee_name = "Self::Remote";
    ASSERT_TRUE(cbm_pipeline_wrong_call_kind(NULL, CBM_LANG_RUST, &call, "unique_name", &target));
    call.callee_name = "self::Remote";
    ASSERT_FALSE(cbm_pipeline_wrong_call_kind(NULL, CBM_LANG_RUST, &call, "unique_name", &target));
    call.callee_name = "Self::Nested::Remote";
    ASSERT_FALSE(cbm_pipeline_wrong_call_kind(NULL, CBM_LANG_RUST, &call, "unique_name", &target));
    PASS();
}

TEST(crossfile_rust_versioned_types) {
    char dir[256], db[320], path[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(path, sizeof(path), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(path), 0);
    tmb_write(dir, "Cargo.toml",
              "[package]\nname=\"sample\"\nversion=\"0.1.0\"\nedition=\"2021\"\n");
    tmb_write(dir, "src/lib.rs", "mod client;\nmod v1;\nmod v2;\nmod decoy;\n");
    const char *types = "pub mod tasks {\n pub enum Task { Load { id: u32 } }\n}\n";
    tmb_write(dir, "src/v1.rs", types);
    tmb_write(dir, "src/v2.rs", types);
    tmb_write(dir, "src/decoy.rs", types);
    tmb_write(
        dir, "src/client.rs",
        "use crate::{v1, v2};\n"
        "fn convert(old: v1::tasks::Task) -> v2::tasks::Task {\n"
        " match old { v1::tasks::Task::Load { id } => v2::tasks::Task::Load { id } }\n}\n"
        "fn current() -> v2::tasks::Task { v2::tasks::Task::Load { id: 2 } }\n"
        "fn shadow() { use crate::v1 as v2; let _: v2::tasks::Task; }\n"
        "fn missing() { let _: unknown::tasks::Task; }\n"
        "fn construct() { let _ = v2::tasks::Task::Load { id: 2 }; }\n"
        "fn outside(_: v2::tasks::Task) {} mod other { use crate::v1 as v2; }\n"
        "mod nested {\n use crate::v1 as v2;\n pub type Saved = v2::tasks::Task;\n}\n"
        "struct Dest;\n"
        "impl From<u8> for Dest {\n fn from(_: u8) -> Self { let _: v1::tasks::Task; Dest }\n}\n"
        "impl From<u16> for Dest {\n fn from(_: u16) -> Self { let _: v2::tasks::Task; Dest "
        "}\n}\n");
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.name=?1 "
                      "AND t.name='Task' AND t.file_path=?2";
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int old = tmb_int(db, sql, "convert", "src/v1.rs");
        int latest = tmb_int(db, sql, "convert", "src/v2.rs");
        int current = tmb_int(db, sql, "current", "src/v2.rs");
        const char *alias_sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.file_path='src/client.rs' "
            "AND s.label IN ('Module','File','Type') "
            "AND t.name='Task' AND t.file_path=?1";
        int nested = tmb_int(db, alias_sql, "src/v1.rs", NULL);
        int owner = tmb_int(db, sql, "construct", "src/v2.rs");
        int attributed =
            tmb_int(db, sql, "from", "src/v1.rs") + tmb_int(db, sql, "from", "src/v2.rs");
        int misplaced =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.name='from' "
                    "AND t.name='Task' AND ((s.start_line=16 AND t.file_path=?1) OR "
                    "(s.start_line=19 AND t.file_path=?2))",
                    "src/v2.rs", "src/v1.rs");
        int wrong =
            tmb_int(db, sql, "current", "src/v1.rs") + tmb_int(db, sql, "current", "src/decoy.rs") +
            tmb_int(db, sql, "convert", "src/decoy.rs") + tmb_int(db, sql, "shadow", "src/v2.rs") +
            tmb_int(db, sql, "missing", "src/v1.rs") + tmb_int(db, sql, "missing", "src/v2.rs") +
            tmb_int(db, sql, "missing", "src/decoy.rs") +
            tmb_int(db, alias_sql, "src/v2.rs", NULL) + tmb_int(db, sql, "construct", "src/v1.rs") +
            tmb_int(db, sql, "outside", "src/v1.rs") + misplaced;
        tmb_rm_db(db);
        if (rc || (parallel && workers <= 1) || !old || !latest || !current || !nested || !owner ||
            !attributed || wrong) {
            printf("\n Rust type paths workers %d old %d latest %d current %d nested %d owner %d "
                   "wrong %d\n",
                   workers, old, latest, current, nested, owner, wrong);
            ok = false;
        }
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_haskell_modules) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "Client.hs",
              "module Client where\nimport Data.Real.Config qualified as C\n"
              "import qualified Missing.Config as M\nimport Duplicate\n"
              "import \"external\" Local\nrun n = C.readSetting n\n"
              "bad n = M.readSetting n\nuse n = map C.readSetting n\n");
    tmb_write(dir, "Provider.hs",
              "module Data.Real.Config (readSetting) where\nreadSetting n = n\n");
    tmb_write(dir, "Shadow.hs", "module Shadow where\nreadSetting n = n + 1\n");
    tmb_write(dir, "Named.hs",
              "module Named where\nimport Data.Real.Config (readSetting)\n"
              "selected = readSetting 1\nshadow readSetting = readSetting 2\n");
    tmb_write(dir, "Missing.hs",
              "module Missing where\nimport Private (absent)\n"
              "fails = absent 1\n");
    tmb_write(dir, "Other.hs", "module Other where\nabsent n = n\n");
    tmb_write(
        dir, "Restricted.hs",
        "module Restricted where\nimport qualified Data.Real.Config as X hiding (readSetting)\n"
        "import qualified Private as P\nblocked n = X.readSetting (P.secret n)\n");
    tmb_write(dir, "Private.hs", "module Private (public) where\npublic n = n\nsecret n = n\n");
    tmb_write(dir, "Wrapped.hs",
              "module Wrapped where\nimport Library.Result qualified as Result\n"
              "newtype Result = Result Int\nwrap n = Result (n + 1)\n");
    tmb_write(dir, "Lib.hs", "module Library.Result where\nnewtype Result = Result Int\n");
    tmb_write(dir, "Config.hs", "module Other.Config where\ndata Config = Config\n");
    tmb_write(dir, "One.hs", "module Duplicate where\nfirst = 1\n");
    tmb_write(dir, "Two.hs", "module Duplicate where\nsecond = 2\n");
    tmb_write(dir, "Local.hs", "module Local where\nvalue = 1\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='IMPORTS' AND s.file_path=?1 AND "
            "(?2 IS NULL OR (t.file_path=?2 AND t.label='File' AND "
            "json_extract(e.properties,'$.local_name')='C'))";
        int good = tmb_int(db, sql, "Client.hs", "Provider.hs");
        int total = tmb_int(db, sql, "Client.hs", NULL);
        int wrong = tmb_int(db,
                            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                            "AND t.file_path=?2",
                            "Wrapped.hs", "Lib.hs");
        const char *member =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type=?1 AND s.name=?2 AND t.name='readSetting' AND "
            "t.file_path='Provider.hs'";
        int calls = tmb_int(db, member, "CALLS", "run");
        int refs = tmb_int(db, member, "USAGE", "use");
        int selected = tmb_int(db, member, "CALLS", "selected");
        wrong += tmb_int(db,
                         "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                         "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND "
                         "(s.name IN ('fails','shadow') OR (s.name='selected' AND "
                         "(t.file_path<>?1 OR json_extract(e.properties,'$.strategy')<>?2)))",
                         "Provider.hs", "declared_module");
        wrong +=
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                    "nodes t ON t.id=e.target_id WHERE e.type IN ('CALLS','USAGE') AND "
                    "s.name IN ('bad','blocked','use','run') AND t.name IN ('readSetting','secret')"
                    " AND (s.name IN ('bad','blocked') OR t.file_path<>?1)",
                    "Provider.hs", NULL);
        if (rc || (parallel && workers <= 1) || good != 1 || total != 1 || wrong || calls != 1 ||
            refs != 1 || selected != 1) {
            printf(" wrong %d calls %d refs %d selected %d ", wrong, calls, refs, selected);
            printf("\n Haskell imports workers %d good %d total %d\n", workers, good, total);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_named_exports) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    char hidden[320];
    snprintf(hidden, sizeof(hidden), "%s/.github", dir);
    ASSERT_EQ(cbm_mkdir(hidden), 0);
    tmb_write(dir, ".github/util.mjs", "export function deploy(){}\nexport const PORT=42;\n");
    tmb_write(dir, ".github/wrapper.mjs",
              "import {deploy as build} from './util.mjs';\nexport {build as publish};\n");
    tmb_write(dir, ".github/caller.mjs",
              "import {publish} from './wrapper.mjs';\nexport function runBuild(){publish();}\n");
    tmb_write(dir, ".github/release.mjs",
              "import {deploy, PORT} from './util.mjs';\nexport function ship(){deploy(PORT);}\n");
    tmb_write(dir, "client.py",
              "from kit import send, keep\nfrom bridge import via\n"
              "def run():\n    send()\n    keep()\n    via()\n");
    tmb_write(dir, "kit.py", "def keep(): pass\n");
    tmb_write(dir, "bridge.py", "from origin import via\n");
    tmb_write(dir, "origin.py", "def via(): pass\n");
    tmb_write(dir, "other.py", "def send(): pass\n");
    tmb_write(dir, "app.js",
              "import {post, stay} from './lib.js';\nimport {relay, hidden} from './index.js';\n"
              "export function main(){post(); stay(); relay(); hidden();}\n");
    tmb_write(dir, "lib.js", "export function stay(){}\n");
    tmb_write(dir, "index.js", "export {relay, hidden} from './service.js';\n");
    tmb_write(dir, "service.js", "export function relay(){}\nfunction hidden(){}\n");
    tmb_write(dir, "other.js", "export function post(){}\nexport function relay(){}\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 AND t.file_path=?2";
        int mjs = tmb_int(db, sql, ".github/release.mjs", ".github/util.mjs");
        int wrapper = tmb_int(db, sql, ".github/caller.mjs", ".github/util.mjs");
        int port = tmb_int(db,
                           "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                           "nodes t ON t.id=e.target_id WHERE e.type='USAGE' AND s.file_path=?1 "
                           "AND t.file_path=?2 AND t.name='PORT'",
                           ".github/release.mjs", ".github/util.mjs");
        int py = tmb_int(db, sql, "client.py", "other.py");
        int js = tmb_int(db, sql, "app.js", "other.js");
        int direct = tmb_int(db, sql, "client.py", "kit.py") + tmb_int(db, sql, "app.js", "lib.js");
        int via = tmb_int(db, sql, "client.py", "origin.py");
        int relay = tmb_int(db, sql, "app.js", "service.js");
        int linked = tmb_int(db,
                             "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                             "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 "
                             "AND t.file_path='service.js' AND t.name=?2",
                             "app.js", "relay");
        if (rc || (parallel && workers <= 1) || py || js || direct != 2 || via != 1 ||
            relay != 1 || linked != 1 || mjs != 1 || port != 1 || wrapper != 1) {
            printf(" mjs %d port %d wrapper %d ", mjs, port, wrapper);
            printf("\n named exports workers %d bad %d/%d direct %d via %d/%d\n", workers, py, js,
                   direct, via, relay);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_bare_call) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "render", "proj.api.View.render", "Method", CBM_LANG_PYTHON, false);
    cbm_registry_add_lang(r, "encode", "proj.config.encode", "Variable", CBM_LANG_PHP, false);
    for (int i = 0; i < 2; i++) {
        cbm_resolution_t method = cbm_registry_resolve_call_lang(r, "render", "proj.client", NULL,
                                                                 NULL, 0, CBM_LANG_PYTHON);
        cbm_resolution_t variable =
            cbm_registry_resolve_call_lang(r, "encode", "proj.client", NULL, NULL, 0, CBM_LANG_PHP);
        ASSERT_TRUE(gate_empty(&method));
        ASSERT_TRUE(gate_empty(&variable));
        const char *names[] = {"View"};
        const char *values[] = {"proj.api.View"};
        cbm_resolution_t explicit_call = cbm_registry_resolve_call_lang(
            r, "View.render", "proj.client", names, values, 1, CBM_LANG_PYTHON);
        ASSERT_TRUE(gate_bound(&explicit_call, "proj.api.View.render"));
        if (!i) {
            cbm_registry_add_lang(r, "render", "proj.other.Widget.render", "Method",
                                  CBM_LANG_PYTHON, false);
            cbm_registry_add_lang(r, "encode", "proj.other.encode", "Variable", CBM_LANG_PHP,
                                  false);
        }
    }
    cbm_registry_free(r);
    PASS();
}

TEST(crossfile_weak_owner) {
    cbm_registry_t *r = cbm_registry_new();
    const char *keys[] = {"Store"};
    const char *vals[] = {"proj.store.Store"};
    cbm_registry_add_lang(r, "fetch", "proj.types.Item.fetch", "Method", CBM_LANG_RUST, false);
    cbm_registry_add_lang(r, "fetch", "proj.store.Store.fetch", "Method", CBM_LANG_RUST, false);
    cbm_resolution_t res = cbm_registry_resolve_call_lang(r, "item.fetch", "proj.client", keys,
                                                          vals, 1, CBM_LANG_RUST);
    ASSERT_TRUE(gate_empty(&res));
    res = cbm_registry_resolve_call_lang(r, "Store::fetch", "proj.client", keys, vals, 1,
                                         CBM_LANG_RUST);
    ASSERT_TRUE(gate_bound(&res, "proj.store.Store.fetch"));
    cbm_registry_add_lang(r, "fetch", "proj.other.Store.fetch", "Method", CBM_LANG_RUST, false);
    res = cbm_registry_resolve_call_lang(r, "store.fetch", "proj.client", keys, vals, 1,
                                         CBM_LANG_RUST);
    ASSERT_TRUE(gate_empty(&res));
    /* A field and method can share the same qualified name. The first
     * label registered may be Field even though the graph keeps Method. */
    cbm_registry_add_lang(r, "query", "proj.types.Search.query", "Field", CBM_LANG_RUST, false);
    cbm_registry_add_lang(r, "query", "proj.types.Search.query", "Method", CBM_LANG_RUST, false);
    cbm_registry_add_lang(r, "query", "proj.store.Store.query", "Method", CBM_LANG_RUST, false);
    res = cbm_registry_resolve_call_lang(r, "search.query", "proj.client", keys, vals, 1,
                                         CBM_LANG_RUST);
    ASSERT_TRUE(gate_empty(&res));
    cbm_registry_free(r);
    PASS();
}

TEST(crossfile_php_this_owner) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "page.php",
              "<?php\nnamespace Web;\nuse Forms\\Request;\nuse Mix\\Shared as Tools;\n"
              "class Page extends BasePage { use Tools { helper as renamed; }\n"
              " public function submit() { $this->authorize(); }\n"
              " public function check(Request $form) { $form->authorize(); }\n"
              " public function show() { $this->render(); $this->title(); }\n"
              " public function fromBase() { $this->inherited(); }\n"
              " public function hidden() { $this->secret(); }\n"
              " public function unknown() { $this->missing(); }\n}\n");
    tmb_write(dir, "form.php",
              "<?php\nnamespace Forms;\nclass Request { public function authorize() {} }\n");
    tmb_write(dir, "base.php",
              "<?php\nnamespace Web;\nclass BasePage { use \\Mix\\Requests; public function "
              "title() {} private function secret() {} public function inside() { $this->secret(); "
              "} }\n");
    tmb_write(dir, "shared.php",
              "<?php\nnamespace Mix;\ntrait Shared { public function helper() {} public function "
              "render() {} }\n");
    tmb_write(dir, "requests.php",
              "<?php\nnamespace Mix;\ntrait Requests { public function inherited() {} }\n");
    tmb_write(dir, "other.php",
              "<?php\nnamespace Other;\nclass Other { public function missing() {} public function "
              "inherited() {} "
              "public function render() {} public function title() {} }\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                      "AND t.file_path=?2";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int wrong = tmb_int(db, sql, "unknown", "other.php");
        int hidden = tmb_int(db, sql, "hidden", "base.php");
        int other = tmb_int(db, sql, "show", "other.php");
        int request = tmb_int(db, sql, "submit", "form.php");
        int form = tmb_int(db, sql, "check", "form.php");
        int trait = tmb_int(db, sql, "show", "shared.php");
        int base = tmb_int(db, sql, "show", "base.php");
        int inherited = tmb_int(db, sql, "fromBase", "requests.php");
        int decoy = tmb_int(db, sql, "fromBase", "other.php");
        int present = tmb_int(db, "SELECT count(*) FROM nodes WHERE file_path=?1 AND name=?2",
                              "base.php", "secret");
        int local = tmb_int(db, sql, "inside", "base.php");
        if (local != 1 || present != 1 || hidden || inherited != 1 || decoy || rc ||
            (parallel && workers <= 1) || wrong || request || other || form != 1 || trait != 1 ||
            base != 1) {
            printf("\nworkers %d wrong %d request %d other %d form %d trait %d base %d\n", workers,
                   wrong, request, other, form, trait, base);
            printf("local %d ", local);
            printf("inherited %d decoy %d hidden %d present %d\n", inherited, decoy, hidden,
                   present);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_php_this_traits) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "actions.php",
              "<?php\nnamespace Mix;\ntrait Actions { public function delegate() { "
              "$this->items(); } }\n"
              "trait Common { public function uncertain() { $this->ambiguous(); } "
              "private function helper() {} public function localCall() { $this->helper(); } }\n");
    tmb_write(dir, "base.php",
              "<?php\nnamespace Web;\nabstract class BasePage extends \\Vendor\\Page { "
              "use \\Mix\\Needs; }\n");
    const char *page =
        "<?php\nnamespace Web;\nabstract class Page extends BasePage { "
        "use \\Mix\\Actions, \\Mix\\Common; public function items() {} "
        "public function ambiguous() {} public function ask() { %s$this->required(); } }\n";
    tmb_write(dir, "impl.php",
              "<?php\nnamespace Web;\nclass ParentPage { public function provided() {} }\n");
    tmb_write(dir, "second.php",
              "<?php\nnamespace Web;\nabstract class Second extends ParentPage { "
              "use \\Mix\\Needs, \\Mix\\Common; public function ambiguous() {} "
              "public function checkParent() { $this->provided(); } }\n");
    tmb_write(dir, "decoy.php",
              "<?php\nnamespace Other;\nclass Other { public function items() {} "
              "public function required() {} public function provided() {} }\n");
    bool ok = true;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
                      "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 "
                      "AND t.file_path=?2";
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        tmb_write(dir, "needs.php",
                  "<?php\nnamespace Mix;\ntrait Needs { abstract public function required(); "
                  "abstract public function provided(); }\n");
        tmb_write(dir, "more.php",
                  "<?php\nnamespace Web;\nclass More { public function items() {} }\n");
        char edited[1024];
        snprintf(edited, sizeof(edited), page, "");
        tmb_write(dir, "page.php", edited);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        int host = tmb_int(db, sql, "delegate", "page.php");
        int req = tmb_int(db, sql, "ask", "needs.php");
        int impl = tmb_int(db, sql, "checkParent", "impl.php");
        int wrong = tmb_int(db, sql, "delegate", "decoy.php") +
                    tmb_int(db, sql, "ask", "decoy.php") +
                    tmb_int(db, sql, "uncertain", "page.php") +
                    tmb_int(db, sql, "uncertain", "second.php") +
                    tmb_int(db, sql, "checkParent", "needs.php");
        int local = tmb_int(db, sql, "localCall", "actions.php");
        if (local != 1 || rc || (parallel && workers <= 1) || host != 1 || req != 1 || impl != 1 ||
            wrong) {
            printf("\nlocal %d", local);
            printf("\nworkers %d host %d requirement %d implementation %d wrong %d\n", workers,
                   host, req, impl, wrong);
            ok = false;
        }
        snprintf(edited, sizeof(edited), page, "/* caller only */ ");
        tmb_write(dir, "page.php", edited);
        int delta = tmb_index(dir, db, parallel ? "4" : "1");
        int after = tmb_int(db, sql, "ask", "needs.php");
        const char *abstract_sql = "SELECT count(*) FROM nodes WHERE file_path=?1 AND name=?2 "
                                   "AND json_extract(properties, '$.php_abstract')='true'";
        if (delta || after != 1 || tmb_int(db, sql, "ask", "decoy.php") != 0 ||
            cbm_pipeline_incremental_test_last_route() != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR ||
            tmb_int(db, abstract_sql, "needs.php", "provided") != 1) {
            printf("\nworkers %d incremental %d requirement %d route %d\n", workers, delta, after,
                   (int)cbm_pipeline_incremental_test_last_route());
            ok = false;
        }
        tmb_write(dir, "needs.php",
                  "<?php\nnamespace Mix;\ntrait Needs { abstract public function provided(); }\n");
        if (tmb_index(dir, db, parallel ? "4" : "1") || tmb_int(db, sql, "ask", "needs.php") != 0 ||
            tmb_int(db, sql, "ask", "decoy.php") != 0 ||
            tmb_int(db, abstract_sql, "needs.php", "provided") != 1) {
            printf("\nworkers %d retained a removed requirement or guessed a replacement\n",
                   workers);
            ok = false;
        }
        tmb_write(dir, "more.php",
                  "<?php\nnamespace Web;\nclass More { use \\Mix\\Actions; public function items() "
                  "{} }\n");
        if (tmb_index(dir, db, parallel ? "4" : "1") ||
            tmb_int(db, sql, "delegate", "page.php") != 0 ||
            tmb_int(db, sql, "delegate", "more.php") != 0) {
            printf("\nworkers %d kept an ambiguous trait consumer\n", workers);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_call_owners) {
    char dir[256], db[320], src[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(src, sizeof(src), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(src), 0);
    tmb_write(dir, "Cargo.toml", "[package]\nname=\"sample\"\nversion=\"0.1.0\"\n");
    tmb_write(dir, "src/lib.rs", "mod app;\nmod kit;\nmod decoy;\n");
    tmb_write(dir, "src/app.rs",
              "use crate::kit::Client;\n"
              "pub fn missing(item: &Client) { item.send(); }\n"
              "pub fn borrowed(item: &mut Client) { item.fetch(); }\n"
              "pub fn foreign() { serde_json::from_slice(); }\n"
              "pub fn valid() { Client::open(); }\n");
    tmb_write(dir, "src/kit.rs",
              "pub struct Client;\nimpl Client { pub fn fetch(&self) {} pub fn open() {} }\n");
    tmb_write(dir, "src/decoy.rs",
              "pub struct Client;\nimpl Client { pub fn send(&self) {} }\n"
              "pub struct Parser;\nimpl Parser { pub fn from_slice() {} }\n");
    tmb_write(dir, "app.php",
              "<?php\nnamespace App;\nuse Kit\\Client;\n"
              "function absent(Client $x) { $x->post(); }\n"
              "function present(Client $x) { $x->read(); }\n"
              "function helper() { collect(); }\n"
              "function factory() { Client::create(); }\n"
              "function sibling() { Client::redirect(); }\n"
              "function inherited() { Client::viaBase(); }\n"
              "function mixed() { Client::viaTrait(); }\n"
              "function instance(Client $x) { $x->fromTrait(); }\n"
              "function unrelated(Client $x) { $x->elsewhere(); }\n");
    tmb_write(dir, "alias.php",
              "<?php\nnamespace App;\nuse Kit\\Client as Renamed;\n"
              "function aliased(Renamed $x) { $x->fromTrait(); }\n"
              "function wrongAlias() { Renamed::redirect(); }\n");
    tmb_write(
        dir, "conflict.php",
        "<?php\nnamespace Kit;\nclass Conflict { use SharedMethods, \\Other\\SharedMethods; }\n"
        "function conflict(Conflict $x) { $x->fromTrait(); }\n");
    tmb_write(dir, "local.php",
              "<?php\nnamespace Kit;\nfunction local(Client $x) { $x->fromTrait(); }\n");
    tmb_write(dir, "kit.php",
              "<?php\nnamespace Kit;\nclass Client extends Base { use SharedMethods; "
              "public function read() {} public static function create() {} }\n");
    tmb_write(dir, "base.php",
              "<?php\nnamespace Kit;\nclass Base { public static function viaBase() {} }\n");
    tmb_write(dir, "trait.php",
              "<?php\nnamespace Kit;\ntrait SharedMethods { public static function viaTrait() {} "
              "public function fromTrait() {} }\n");
    tmb_write(dir, "other.php",
              "<?php\nnamespace Other;\ntrait SharedMethods { public function fromTrait() {} "
              "public function elsewhere() {} }\n");
    tmb_write(dir, "decoy.php",
              "<?php\nnamespace Other;\nclass Client { public function post() {} "
              "public function collect() {} }\n"
              "class Unrelated extends \\Kit\\Base { public static function redirect() {} }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN "
            "nodes t ON t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.file_path=?2";
        int rust = tmb_int(db, sql, "missing", "src/decoy.rs");
        int path = tmb_int(db, sql, "foreign", "src/decoy.rs");
        int php = tmb_int(db, sql, "absent", "decoy.php");
        int bare = tmb_int(db, sql, "helper", "decoy.php");
        int sibling = tmb_int(db, sql, "sibling", "decoy.php");
        int parent = tmb_int(db, sql, "inherited", "base.php");
        int trait = tmb_int(db, sql, "mixed", "trait.php");
        int direct = tmb_int(db, sql, "instance", "trait.php");
        int local = tmb_int(db, sql, "local", "trait.php");
        int alias = tmb_int(db, sql, "aliased", "trait.php");
        int conflict =
            tmb_int(db, sql, "conflict", "trait.php") + tmb_int(db, sql, "conflict", "other.php");
        int wrong_alias = tmb_int(db, sql, "wrongAlias", "decoy.php");
        int other = tmb_int(db, sql, "unrelated", "other.php") +
                    tmb_int(db, sql, "instance", "other.php") +
                    tmb_int(db, sql, "local", "other.php");
        int good = tmb_int(db, sql, "borrowed", "src/kit.rs") == 1 &&
                   tmb_int(db, sql, "valid", "src/kit.rs") == 1 &&
                   tmb_int(db, sql, "present", "kit.php") == 1 &&
                   tmb_int(db, sql, "factory", "kit.php") == 1;
        if (rc || (parallel && workers <= 1) || rust || path || php || bare || !good || sibling ||
            parent != 1 || trait != 1 || direct != 1 || local != 1 || other || alias != 1 ||
            conflict || wrong_alias) {
            printf("\n direct %d local %d other %d alias %d conflict %d wrong alias %d", direct,
                   local, other, alias, conflict, wrong_alias);
            printf("\n sibling %d parent %d trait %d", sibling, parent, trait);
            printf("\n owners workers %d rust %d path %d php %d bare %d good %d\n", workers, rust,
                   path, php, bare, good);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_borrowed_extent) {
    const char *src = "fn nested(index: &Index) { Ok(index.size()) }\n"
                      "fn convert(value: Input) { Output::Text(value.into()) }\n"
                      "fn direct(index: &Index) { index.size() }\n";
    CBMFileResult *f =
        cbm_extract_file(src, (int)strlen(src), CBM_LANG_RUST, "proj", "lib.rs", 0, NULL, NULL);
    ASSERT_NOT_NULL(f);
    int direct = 0, extra = 0, existing = 0;
    for (int i = 0; i < f->type_assigns.count; i++) {
        const CBMTypeAssign *x = &f->type_assigns.items[i];
        if (!x->declared_receiver)
            continue;
        if (x->enclosing_func_qn && strstr(x->enclosing_func_qn, ".direct"))
            direct++;
        else if (x->enclosing_func_qn && strstr(x->enclosing_func_qn, ".convert"))
            existing++;
        else
            extra++;
    }
    cbm_free_result(f);
    ASSERT_EQ(direct, 1);
    ASSERT_EQ(existing, 1);
    ASSERT_EQ(extra, 0);
    PASS();
}

TEST(crossfile_rust_self_field) {
    char dir[256], db[320], src[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(src, sizeof(src), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(src), 0);
    tmb_write(dir, "Cargo.toml", "[package]\nname=\"sample\"\nversion=\"0.1.0\"\n");
    tmb_write(dir, "src/lib.rs", "mod app;\nmod kit;\nmod decoy;\nmod extra;\nmod model;\n");
    tmb_write(dir, "src/kit.rs", "pub struct Client;\nimpl Client { pub fn fetch(&self) {} }\n");
    tmb_write(dir, "src/extra.rs",
              "use crate::kit::Client;\nimpl Client { pub fn from_extra(&self) {} }\n");
    tmb_write(dir, "src/model.rs",
              "use crate::kit::Client;\npub struct Job { pub remote: Client }\n");
    tmb_write(dir, "src/app.rs",
              "use vendor::Buffer as Writer;\n"
              "fn produce() { let mut writer = Writer::new(); writer.missing(); }\n"
              "use crate::kit::Client as Remote;\n"
              "struct App<'a> { api: &'a Remote }\n"
              "impl<'a> App<'a> { fn probe(&self) { self.api.fetch(); self.api.missing(); "
              "self.api.from_extra(); } }\n"
              "use crate::model::Job;\n"
              "fn dispatch(job: &mut Job) { job.remote.fetch(); }\n"
              "struct Generic<Remote> { api: Remote }\n"
              "impl<Remote> Generic<Remote> { fn shadow(&self) { self.api.fetch(); } }\n");
    tmb_write(
        dir, "src/decoy.rs",
        "pub struct Other;\nimpl Other { pub fn fetch(&self) {} pub fn missing(&self) {} }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.file_path=?2";
        int bad = tmb_int(db, sql, "produce", "src/decoy.rs") +
                  tmb_int(db, sql, "probe", "src/decoy.rs") +
                  tmb_int(db, sql, "shadow", "src/kit.rs") +
                  tmb_int(db, sql, "shadow", "src/decoy.rs");
        int good = tmb_int(db, sql, "probe", "src/kit.rs");
        int extra = tmb_int(db, sql, "probe", "src/extra.rs");
        const char *typed =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.file_path=?2 "
            "AND json_extract(e.properties,'$.strategy') LIKE 'lsp_%'";
        int field = tmb_int(db, typed, "dispatch", "src/kit.rs");
        if (rc || (parallel && workers <= 1) || bad || good != 1 || extra != 1 || field != 1) {
            printf("\n rust typed field %d", field);
            printf("\n rust self field workers %d bad %d good %d extra %d\n", workers, bad, good,
                   extra);
            ok = false;
        }
        if (parallel) {
            /* Only the caller changes. The model and split impl are restored
             * from stored surfaces, including their declaring-file imports. */
            tmb_write(dir, "src/app.rs",
                      "use vendor::Buffer as Writer;\n"
                      "fn produce() { let mut writer = Writer::new(); writer.missing(); }\n"
                      "use crate::kit::Client as Remote;\n"
                      "struct App<'a> { api: &'a Remote }\n"
                      "impl<'a> App<'a> { fn probe(&self) { self.api.from_extra(); "
                      "self.api.missing(); } }\n"
                      "use crate::model::Job;\n"
                      "fn dispatch(job: &mut Job) { job.remote.fetch(); }\n"
                      "struct Generic<Remote> { api: Remote }\n"
                      "impl<Remote> Generic<Remote> { fn shadow(&self) { self.api.fetch(); } }\n");
            int repair = tmb_index(dir, db, "4");
            int route = cbm_pipeline_incremental_test_last_route();
            int split = tmb_int(db, sql, "probe", "src/extra.rs");
            int direct = tmb_int(db, typed, "dispatch", "src/kit.rs");
            int wrong = tmb_int(db, sql, "probe", "src/decoy.rs");
            if (repair || route != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR || split != 1 ||
                direct != 1 || wrong != 0 || tmb_int(db, sql, "probe", "src/kit.rs") != 0) {
                printf("\n rust repair %d route %d split %d direct %d wrong %d\n", repair, route,
                       split, direct, wrong);
                ok = false;
            }
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_rust_call_kind) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "client.rs",
              "fn run(x: External) { x.threshold(); x.update(); threshold(); }\n");
    tmb_write(dir, "provider.rs",
              "pub struct Config { pub threshold: usize }\npub fn update() {}\n");
    tmb_write(dir, "good.rs",
              "struct Service { value: i32 }\nimpl Service { fn value(&self) -> i32 { self.value } "
              "}\nfn check(x: Service) { x.value(); }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.file_path=?2";
        int bad = tmb_int(db, sql, "run", "provider.rs");
        int good = tmb_int(db, sql, "check", "good.rs");
        if (rc || (parallel && workers <= 1) || bad || good != 1) {
            printf("\n rust call kind workers %d bad %d good %d\n", workers, bad, good);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_impl_owner) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    char src[320];
    snprintf(src, sizeof(src), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(src), 0);
    tmb_write(dir, "Cargo.toml", "[package]\nname = \"sample\"\nversion = \"0.1.0\"\n");
    tmb_write(dir, "src/lib.rs",
              "mod types;\nmod extra;\nmod client;\nmod decoy;\nmod factory;\n"
              "#[cfg(unix)] mod unix;\n#[cfg(not(unix))] mod other;\n");
    const char *conditional =
        "use crate::types::Service;\nimpl Service { pub fn clash(&self) {} }\n";
    tmb_write(dir, "src/unix.rs", conditional);
    tmb_write(dir, "src/other.rs",
              "pub mod api {\nuse crate::types::Service;\n"
              "impl Service { pub fn clash(&self) {} }\n}\n");
    tmb_write(dir, "src/types.rs",
              "pub struct Service;\npub struct Ticket<'a>(pub &'a str);\n"
              "impl<'a> Ticket<'a> { pub fn consume(&self) {} }\n");
    tmb_write(dir, "src/factory.rs",
              "use crate::types::Ticket;\npub struct Factory;\n"
              "pub struct Pool<T>(pub T);\nimpl Pool<u8> {\n"
              "pub fn shared() -> &'static Pool<u8> { &Pool(0) }\n"
              "pub fn inspect(&self) {} }\n"
              "impl Factory { pub fn issue(&self) -> Ticket<'_> { Ticket(\"ok\") } }\n");
    tmb_write(dir, "src/extra.rs",
              "use crate::types::Service;\nimpl Service { pub fn create() -> Self { Service }\n"
              "pub fn fetch(&self) {} }\n");
    tmb_write(
        dir, "src/decoy.rs",
        "pub struct Other;\nimpl Other { pub fn consume(&self) {} pub fn inspect(&self) {} }\n"
        "pub struct Service;\nimpl Service { pub fn create() -> Self { Service }\n"
        "pub fn fetch(&self) {} }\n");
    tmb_write(dir, "src/client.rs",
              "use crate::factory::{Factory, Pool};\nuse crate::types::Service;\n"
              "pub fn visit() { let x = Pool::shared(); x.inspect(); }\n"
              "pub fn issue(factory: &Factory) { let t = factory.issue(); t.consume(); }\n"
              "pub fn conditional(service: &Service) { service.clash(); }\n"
              "pub fn run(item: &Service) {\n"
              "    let _ = Service::create();\n    item.fetch();\n}\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='src/client.rs' "
            "AND t.file_path=?1 AND t.name=?2";
        const char *typed =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type='CALLS' AND s.file_path='src/client.rs' "
            "AND t.file_path=?1 AND t.name=?2 AND json_extract(e.properties,'$.strategy') "
            "LIKE 'lsp_%'";
        int pool = tmb_int(db, typed, "src/factory.rs", "inspect");
        int ticket = tmb_int(db, typed, "src/types.rs", "consume");
        int ctor = tmb_int(db, sql, "src/extra.rs", "create");
        int call = tmb_int(db, sql, "src/extra.rs", "fetch");
        int bad =
            tmb_int(db, sql, "src/decoy.rs", "create") + tmb_int(db, sql, "src/decoy.rs", "fetch");
        bad += tmb_int(db, sql, "src/decoy.rs", "consume");
        bad += tmb_int(db, sql, "src/decoy.rs", "inspect");
        bad += tmb_int(db, sql, "src/unix.rs", "clash");
        bad += tmb_int(db, sql, "src/other.rs", "clash");
        if (rc || (parallel && workers <= 1) || ctor != 1 || call != 1 || ticket != 1 ||
            pool != 1 || bad) {
            printf("\n returned ticket %d pool %d", ticket, pool);
            printf("\n impl workers %d ctor %d call %d decoy %d\n", workers, ctor, call, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_rust_path) {
    char dir[256], db[320], src[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    snprintf(src, sizeof(src), "%s/src", dir);
    ASSERT_EQ(cbm_mkdir(src), 0);
    tmb_write(dir, "Cargo.toml", "[package]\nname = \"sample\"\nversion = \"0.1.0\"\n");
    tmb_write(dir, "src/lib.rs", "mod parent;\nmod client;\nmod other;\n");
    tmb_write(dir, "src/parent.rs",
              "#[path = \"alternate.rs\"]\npub mod tools;\n"
              "#[path = \"missing.rs\"]\npub mod absent;\n"
              "#[cfg(unix)]\n#[path = \"alternate.rs\"]\npub mod conflict;\n"
              "#[cfg(not(unix))]\npub mod conflict;\n");
    tmb_write(dir, "src/alternate.rs",
              "pub struct Task;\npub struct Ambiguous;\nimpl Task { pub fn begin(&self) {} }\n");
    tmb_write(dir, "src/other.rs",
              "pub struct Task;\nimpl Task { pub fn begin(&self) {} }\npub struct Absent;\n");
    tmb_write(dir, "src/client.rs",
              "use crate::parent::tools::Task;\nuse crate::parent::absent::Absent;\nuse "
              "crate::parent::conflict::Ambiguous;\n"
              "fn make() -> Task { Task }\npub fn run() { let x = make(); x.begin(); }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path='src/client.rs' AND t.file_path=?1 "
            "AND t.name=?2 AND (e.type='IMPORTS' OR (e.type='CALLS' AND "
            "(t.file_path='src/other.rs' OR json_extract(e.properties,'$.strategy') "
            "LIKE 'lsp_%')))";
        int imp = tmb_int(db, sql, "src/alternate.rs", "Task");
        int method = tmb_int(db, sql, "src/alternate.rs", "begin");
        int bad = tmb_int(db, sql, "src/other.rs", "Task") +
                  tmb_int(db, sql, "src/other.rs", "begin") +
                  tmb_int(db, sql, "src/other.rs", "Absent") +
                  tmb_int(db, sql, "src/alternate.rs", "Ambiguous");
        if (rc || (parallel && workers <= 1) || imp != 1 || method != 1 || bad) {
            printf("\n path workers %d import %d method %d decoy %d\n", workers, imp, method, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_kotlin_owner) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "helper.ts", "export function localHelper() { return 7; }\n");
    tmb_write(dir, "Flow.kt", "package diagrams\ninternal class Flow { fun parse() = 1 }\n");
    tmb_write(dir, "Other.kt", "package diagrams\nprivate class Flow\n");
    tmb_write(dir, "History.kt", "package diagrams\nclass History { fun parse() = 2 }\n");
    tmb_write(dir, "Client.kt",
              "package diagrams\nprivate fun localHelper() = 0\nfun run() = Flow().parse() + "
              "localHelper()\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path='Client.kt' AND e.type='CALLS' AND "
            "t.file_path=?1 AND t.name=?2 AND json_extract(e.properties,'$.strategy') LIKE 'lsp_%'";
        int good = tmb_int(db, sql, "Flow.kt", "parse");
        int bad =
            tmb_calls(db, "run", "History.parse") + tmb_int(db, sql, "helper.ts", "localHelper");
        int local = tmb_int(db, sql, "Client.kt", "localHelper");
        if (local != 1)
            ok = false;
        if (rc || (parallel && workers <= 1) || good != 1 || bad) {
            printf("\n kotlin workers %d flow %d wrong %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_java_owner) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "Form.java",
              "package play.data;\npublic class Form<T> {\n"
              " public int errors(String key) { return 1; }\n"
              " public int errors() { return 2; }\n"
              " public class Field { public int errors() { return 3; } }\n}\n");
    char sub[320];
    snprintf(sub, sizeof(sub), "%s/other", dir);
    ASSERT_EQ(cbm_mkdir(sub), 0);
    tmb_write(dir, "other/Form.java",
              "package other;\npublic class Form { public int errors() { return 0; } }\n");
    tmb_write(dir, "Client.java",
              "package play.data;\nclass Client {\n"
              " void inspect(Form<?> form) { assertThat(form.errors(\"k\")).isEmpty(); }\n"
              " void local() { Form<String> form = bind(); assertThat(form.errors()).isEmpty(); }\n"
              "}\n");
    tmb_write(dir, "Unrelated.java",
              "package other;\nclass Unrelated { boolean isEmpty() { return true; } }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path='Client.java' AND e.type='CALLS' AND "
            "t.file_path=?1 AND t.qualified_name LIKE ?2";
        int good = tmb_int(db, sql, "Form.java", "%.Form.errors");
        int bad = tmb_int(db, sql, "Form.java", "%.Field.errors") +
                  tmb_int(db, sql, "Unrelated.java", "%.isEmpty") +
                  tmb_int(db, sql, "other/Form.java", "%.errors");
        if (rc || (parallel && workers <= 1) || good != 2 || bad) {
            printf("\n java workers %d form %d wrong %d\n", workers, good, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_zig) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "tools.zig", "pub fn good() void {}\nfn hidden() void {}\n");
    tmb_write(dir, "other.zig", "pub fn good() void {}\npub fn bad() void {}\n");
    tmb_write(
        dir, "use.zig",
        "const kit = @import(\"tools.zig\");\npub fn use_tools() void { kit.good(); "
        "kit.bad(); kit.hidden(); _ = kit.good; _ = kit.bad; _ = kit.hidden; }\n"
        "const absent = @import(\"missing.zig\");\n"
        "pub fn missing() void { absent.bad(); _ = absent.bad; }\n"
        "pub fn unknown() void { const builder = getBuilder(); builder.good(); builder.bad(); }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *edges =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path='use.zig' AND e.type=?1 AND t.file_path=?2";
        int imp = tmb_int(db, edges, "IMPORTS", "tools.zig");
        int calls = tmb_int(db, edges, "CALLS", "tools.zig");
        int refs = tmb_int(db, edges, "USAGE", "tools.zig");
        int wrong =
            tmb_int(db, edges, "CALLS", "other.zig") + tmb_int(db, edges, "USAGE", "other.zig");
        if (rc || (parallel && workers <= 1) || imp != 1 || calls != 1 || refs != 1 || wrong) {
            printf("\n zig workers %d imports %d calls %d usage %d wrong %d\n", workers, imp, calls,
                   refs, wrong);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_import_conflict) {
    cbm_gbuf_t *graph = cbm_gbuf_new("proj", "/tmp");
    ASSERT_NOT_NULL(graph);
    cbm_pipeline_ctx_t ctx = {.project_name = "proj", .gbuf = graph};
    CBMImport imp = {.local_name = "Thing", .module_path = "lib.Thing"};
    CBMHashTable *saved = cbm_pipeline_get_pkgmap();
    cbm_pipeline_set_pkgmap(NULL);
    int64_t foreign =
        cbm_gbuf_upsert_node(graph, "Class", "Thing", "proj.a.Thing", "a.py", 1, 2, "{}");
    const cbm_gbuf_node_t *wrong = cbm_pipeline_resolve_import_node(
        &ctx, "Use.java", "proj.Use.__file__", CBM_LANG_JAVA, &imp, NULL, NULL);
    bool rejected = wrong == NULL;
    int64_t first =
        cbm_gbuf_upsert_node(graph, "Class", "Thing", "proj.b.Thing", "b.java", 1, 2, "{}");
    bool unrelated = !cbm_pipeline_resolve_import_node(&ctx, "Use.java", "proj.Use.__file__",
                                                       CBM_LANG_JAVA, &imp, NULL, NULL);
    int64_t second =
        cbm_gbuf_upsert_node(graph, "Class", "Thing", "proj.c.Thing", "c.java", 1, 2, "{}");
    const cbm_gbuf_node_t *ambiguous = cbm_pipeline_resolve_import_node(
        &ctx, "Use.java", "proj.Use.__file__", CBM_LANG_JAVA, &imp, NULL, NULL);
    bool abstained = ambiguous == NULL;
    cbm_pipeline_set_pkgmap(saved);
    cbm_gbuf_free(graph);
    ASSERT_TRUE(foreign > 0 && first > 0 && second > 0);
    ASSERT_TRUE(rejected);
    ASSERT_TRUE(unrelated);
    ASSERT_TRUE(abstained);
    PASS();
}

/* Exercise the shared receiver contract independently of which grammars
 * currently publish exact parameter facts. */
TEST(crossfile_ambiguous_receiver) {
    cbm_registry_t *r = cbm_registry_new();
    cbm_registry_add_lang(r, "send", "proj.a.Client.send", "Method", CBM_LANG_CPP, false);
    cbm_registry_add_lang(r, "send", "proj.b.Service.send", "Method", CBM_LANG_CPP, false);
    const char *keys[] = {"a", "b"}, *vals[] = {"proj.a", "proj.b"};
    cbm_resolution_t res = cbm_registry_resolve_call_scoped(
        r, "client.send", "proj.use", keys, vals, 2, CBM_LANG_CPP, "proj.use.run", false);
    bool guessed = res.qualified_name && *res.qualified_name;
    cbm_registry_free(r);
    ASSERT_FALSE(guessed);
    PASS();
}

TEST(crossfile_receiver_limits) {
    const char *src =
        "import { Client } from './lib';\n"
        "function changed(item: Client) {item = other; item.send();}\n"
        "function generic<Client>(item: Client) {item.send();}\n"
        "function inner(item: Client) {item.send(() => {const item = other; item.send();});}\n";
    CBMFileResult *f = cbm_extract_file(src, (int)strlen(src), CBM_LANG_TYPESCRIPT, "proj",
                                        "app.ts", 0, NULL, NULL);
    ASSERT_NOT_NULL(f);
    int matched = 0, unsafe = 0;
    for (int i = 0; i < f->type_assigns.count; i++) {
        const CBMTypeAssign *x = &f->type_assigns.items[i];
        if (!x->declared_receiver)
            continue;
        const char *outer = strstr(strstr(src, "function inner"), "item.send");
        if (x->enclosing_func_qn && strstr(x->enclosing_func_qn, ".inner") &&
            x->scope_end_byte == (uint32_t)(outer - src + strlen("item.send")))
            matched++;
        else
            unsafe++;
    }
    cbm_free_result(f);
    ASSERT_EQ(unsafe, 0);
    ASSERT_EQ(matched, 1);
    PASS();
}

TEST(crossfile_blocked_service) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "client.ts",
              "export function read(dev: unknown) { return dev.load('/api/data'); }\n"
              "export function local(router: unknown) { return router.push('/api/list'); }\n");
    bool ok = true;
    for (int i = 0; i < 2; i++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, i);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, i ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *sql =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE e.type=?1 AND s.name=?2 AND s.file_path='client.ts'";
        int urls = tmb_int(db, sql, "HTTP_CALLS", "read");
        int bad = tmb_int(db, sql, "CALLS", "read") + tmb_int(db, sql, "HTTP_CALLS", "local");
        if (rc || (i && workers <= 1) || urls != 1 || bad) {
            printf("\n blocked service workers %d urls %d wrong %d\n", workers, urls, bad);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

TEST(crossfile_parameter_sources) {
    static const struct {
        CBMLanguage lang;
        const char *path;
        const char *code;
    } cases[] = {
        {CBM_LANG_JAVA, "App.java",
         "import lib.Client;\nclass App { void run(Client item){item.send();} }"},
        {CBM_LANG_CSHARP, "App.cs",
         "using Client = Lib.Client;\nclass App { void Run(Client item){item.Send();} }"},
        {CBM_LANG_TYPESCRIPT, "app.ts",
         "import { Client } from './lib';\nfunction run(item: Client) {item.send();}"},
        {CBM_LANG_TSX, "app.tsx",
         "import { Client } from './lib';\nfunction run(item: Client) {item.send();}"},
        {CBM_LANG_PHP, "app.php",
         "<?php\nuse Kit\\Client;\nfunction run(Client $item) { $item->send(); }"},
        {CBM_LANG_RUST, "borrow.rs", "fn run(item: &mut Client) {item.send();}"},
        {CBM_LANG_RUST, "app.rs", "use crate::lib::Client;\nfn run(item: Client) {item.send();}"},
        {CBM_LANG_KOTLIN, "app.kt", "import lib.Client\nfun run(item: Client) {item.send()}\n"},
        {CBM_LANG_SCALA, "app.scala",
         "import lib.Client\nobject App { def run(item: Client): Unit = {item.send()} }\n"},
        {CBM_LANG_PYTHON, "app.py",
         "from lib import Client\ndef run(item: Client):\n    item.send()\n"},
        {CBM_LANG_GO, "app.go",
         "package app\nimport \"lib\"\nfunc run(item lib.Client) {item.Send()}\n"},
        {CBM_LANG_DLANG, "app.d", "import lib;\nvoid run(Client item) {item.send();}\n"},
        {CBM_LANG_GDSCRIPT, "app.gd", "func run(item: Client):\n    item.send()\n"},
        {CBM_LANG_ZIG, "app.zig",
         "const lib = @import(\"lib.zig\");\nfn run(item: lib.Client) void {item.send();}"}};
    int failed = 0;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *s = cases[i].code;
        CBMFileResult *f = cbm_extract_file(s, (int)strlen(s), cases[i].lang, "proj", cases[i].path,
                                            0, NULL, NULL);
        ASSERT_NOT_NULL(f);
        bool php = cases[i].lang == CBM_LANG_PHP;
        const char *site = strstr(s, php ? "$item->" : "item.");
        const char *expected = php                        ? "\\Kit\\Client"
                               : strstr(s, "lib.Client)") ? "lib.Client"
                                                          : "Client";
        int hits = 0;
        for (int j = 0; j < f->type_assigns.count; j++) {
            const CBMTypeAssign *x = &f->type_assigns.items[j];
            if (x->declared_receiver && x->enclosing_func_qn && x->var_name &&
                !strcmp(x->var_name, php ? "$item" : "item") && x->type_name &&
                !strcmp(x->type_name, expected) && x->decl_end_byte <= (uint32_t)(site - s) &&
                x->scope_end_byte > (uint32_t)(site - s))
                hits++;
        }
        bool qualified = false;
        for (int j = 0; j < f->calls.count; j++) {
            const CBMCall *call = &f->calls.items[j];
            if (call->callee_name &&
                !strncmp(call->callee_name, php ? "$item." : "item.", php ? 6 : 5))
                qualified = true;
        }
        if (hits != 1 || !qualified) {
            printf("\n parameter source %s facts %d hits %d calls %d qualified %d\n", cases[i].path,
                   f->type_assigns.count, hits, f->calls.count, qualified);
            failed++;
        }
        cbm_free_result(f);
    }
    ASSERT_EQ(failed, 0);
    PASS();
}

TEST(crossfile_type_matrix) {
    cbm_gbuf_t *graph = cbm_gbuf_new("proj", "/tmp");
    ASSERT_NOT_NULL(graph);
    const char *props = "{\"is_exported\":true}";
    ASSERT_GT(
        cbm_gbuf_upsert_node(graph, "Class", "Client", "proj.Client", "lib.fixture", 1, 3, props),
        0);
    int64_t method = cbm_gbuf_upsert_node(graph, "Method", "send", "proj.Client.send",
                                          "lib.fixture", 2, 3, props);
    ASSERT_GT(method, 0);
    CBMTypeAssign facts[] = {{.var_name = "x",
                              .type_name = "T",
                              .declared_receiver = true,
                              .enclosing_func_qn = "proj.run",
                              .decl_end_byte = 10,
                              .scope_end_byte = 50},
                             {.var_name = "x",
                              .type_name = "Unknown",
                              .declared_receiver = true,
                              .enclosing_func_qn = "proj.other",
                              .decl_end_byte = 70,
                              .scope_end_byte = 90}};
    CBMFileResult file = {.type_assigns = {.items = facts, .count = 2}};
    const char *keys[] = {"T", "T"}, *vals[] = {"proj.Client", "proj.Other"};
    int failed = 0;
    for (int id = 0; id < CBM_LANG_COUNT; id++) {
        CBMLanguage lang = (CBMLanguage)id;
        const cbm_gbuf_node_t *node = NULL;
        cbm_registry_file_imports_begin(NULL, NULL, NULL, graph, "proj", lang, &file, keys, vals,
                                        1);
        bool ok =
            cbm_registry_receiver_target(graph, lang, "proj.run", "x.send", 20, true, &node) &&
            node && node->id == method;
        ok = ok &&
             cbm_registry_receiver_target(graph, lang, "proj.run", "x.send", 20, false, &node) &&
             node && node->id == method;
        ok = ok &&
             cbm_registry_receiver_target(graph, lang, "proj.run", "x.send", 50, true, &node) &&
             !node;
        ok = ok &&
             cbm_registry_receiver_target(graph, lang, "proj.other", "x.send", 80, true, &node) &&
             !node;
        ok = ok &&
             cbm_registry_receiver_target(graph, lang, "proj.run", "x.missing", 24, true, &node) &&
             !node;
        cbm_registry_import_map_cache_end();
        cbm_registry_file_imports_begin(NULL, NULL, NULL, graph, "proj", lang, &file, keys, vals,
                                        2);
        ok = ok &&
             cbm_registry_receiver_target(graph, lang, "proj.run", "x.send", 20, true, &node) &&
             !node;
        cbm_registry_import_map_cache_end();
        if (!ok)
            failed++;
    }
    cbm_gbuf_free(graph);
    ASSERT_EQ(failed, 0);
    PASS();
}

TEST(crossfile_receiver) {
    char dir[256], db[320];
    ASSERT_TRUE(tmb_repo(dir, sizeof(dir), TMB_FILLER));
    tmb_write(dir, "tools.zig",
              "pub const Client = struct { pub fn send(self: Client) void { _ = self; } };\n"
              "pub fn ping(server: *@This()) void { _ = server; }\n");
    tmb_write(dir, "other.zig",
              "pub const Decoy = struct { pub fn send(self: Decoy) void { _ = self; } pub fn "
              "absent(self: Decoy) void { _ = self; } };\n");
    tmb_write(dir, "use.zig",
              "const kit = @import(\"tools.zig\");\npub fn use_tools(client: kit.Client) void { "
              "client.send(); client.absent(); }\n"
              "pub fn indirect(client: *const kit.Client) void { client.send(); }\n"
              "pub fn direct(server: *kit) void { server.ping(); }\n");
    bool ok = true;
    for (int parallel = 0; parallel < 2; parallel++) {
        snprintf(db, sizeof(db), "%s_%d.db", dir, parallel);
        cbm_pipeline_worker_count_test_reset();
        int rc = tmb_index(dir, db, parallel ? "4" : "1");
        int workers = cbm_pipeline_worker_count_test_last();
        const char *edges =
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
            "t.id=e.target_id WHERE s.file_path='use.zig' AND e.type=?1 AND t.file_path=?2";
        int imp = tmb_int(db, edges, "IMPORTS", "tools.zig");
        int calls = tmb_int(db, edges, "CALLS", "tools.zig");
        int typed =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
                    "t.id=e.target_id WHERE e.type='CALLS' AND s.file_path=?1 AND t.file_path=?2 "
                    "AND json_extract(e.properties,'$.strategy')='receiver_scope'",
                    "use.zig", "tools.zig");
        int refs =
            tmb_int(db,
                    "SELECT count(*) FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
                    "t.id=e.target_id WHERE e.type='CALLS' AND s.name=?1 AND t.label='Method' AND "
                    "t.qualified_name LIKE '%.Client.send' AND t.file_path=?2",
                    "use_tools", "tools.zig");
        int wrong =
            tmb_int(db, edges, "CALLS", "other.zig") + tmb_int(db, edges, "USAGE", "other.zig");
        if (rc || (parallel && workers <= 1) || imp != 1 || calls != 3 || typed != 3 || refs != 1 ||
            wrong) {
            printf("\n receiver workers %d imports %d calls %d owner %d wrong %d\n", workers, imp,
                   calls, refs, wrong);
            ok = false;
        }
        tmb_rm_db(db);
    }
    th_rmtree(dir);
    ASSERT_TRUE(ok);
    PASS();
}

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
 * proven and its possible answers both reach a marked definition. Scala row,
 * as main has it: topFn is a Scala 3 top-level definition, marked by the
 * seam; topOther beside it is not. Far imports both explicitly (proven);
 * Use3 is their package mate behind a given import, whose names are not read
 * (possible); Inner4 imports them inside a body, where the layer gives no
 * answer and main's name chain decides: blind to the marked topFn, it binds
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

/* The marked node exists, and main's name chain, deciding where the layer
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
    /* Possible: main's chain, blind to the marked topFn, draws nothing there,
     * so the layer's own possible edge is the one edge; at topOther main's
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

SUITE(registry) {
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
    RUN_TEST(registry_value_target_field_twin);
    RUN_TEST(registry_find_by_name);
    RUN_TEST(registry_no_duplicates);
    /* Resolution */
    RUN_TEST(resolve_same_module);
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
    RUN_TEST(resolve_import_conflicting_bindings_abstain);
    RUN_TEST(resolve_import_ambiguous_suffix_abstains);
    RUN_TEST(resolve_import_missing_member_rejects_namesake);
    RUN_TEST(resolve_import_long_path_preserves_identity);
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
    RUN_TEST(go_bare_ref_never_binds_field);
    RUN_TEST(go_bare_init_never_binds_init_namesake);
    RUN_TEST(c_bare_ref_never_binds_field);
    RUN_TEST(registry_receiver_gate_judges_value_receivers);
    RUN_TEST(registry_receiver_gate_runs_by_measured_language);
    RUN_TEST(registry_receiver_gate_judges_type_roots_at_import_fallback);
    RUN_TEST(registry_scala_same_file_candidate_outranks_imported_namesake);
    RUN_TEST(call_onto_field_follows_language_and_shape);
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
    RUN_TEST(typed_only_definition_leaves_fallbacks);
    RUN_TEST(typed_only_companion_member_is_a_miss_in_scala_probes);
    RUN_TEST(resolve_import_named_alias);
    RUN_TEST(resolve_import_private_alias);
    RUN_TEST(resolve_import_guarded_module);
    RUN_TEST(resolve_import_package_method_decoy);
    RUN_TEST(resolve_import_package_exports);
    RUN_TEST(resolve_import_lua_full_routes);
    RUN_TEST(crossfile_lua_module);
    RUN_TEST(crossfile_lua_factory);
    RUN_TEST(crossfile_hint);
    RUN_TEST(crossfile_module_instances);
    RUN_TEST(crossfile_constructed_field);
    RUN_TEST(crossfile_nested_package_base);
    RUN_TEST(crossfile_matrix);
    RUN_TEST(crossfile_deploy);
    RUN_TEST(crossfile_qualified_type);
    RUN_TEST(crossfile_module_identity);
    RUN_TEST(crossfile_sourced_functions);
    RUN_TEST(crossfile_c_internal_linkage);
    RUN_TEST(crossfile_scala_receiver);
    RUN_TEST(crossfile_member_invocations);
    RUN_TEST(crossfile_explicit_providers);
    RUN_TEST(crossfile_provider_boundaries);
    RUN_TEST(crossfile_provider_exports);
    RUN_TEST(crossfile_ocaml_qualified_values);
    RUN_TEST(crossfile_ocaml_open_values);
    RUN_TEST(crossfile_rust_path_result);
    RUN_TEST(crossfile_rust_factory);
    RUN_TEST(crossfile_rust_workspace_factory);
    RUN_TEST(crossfile_rust_reexport_factory);
    RUN_TEST(crossfile_rust_external_paths);
    RUN_TEST(crossfile_rust_self_fallback);
    RUN_TEST(crossfile_rust_versioned_types);
    RUN_TEST(crossfile_haskell_modules);
    RUN_TEST(crossfile_named_exports);
    RUN_TEST(crossfile_bare_call);
    RUN_TEST(crossfile_weak_owner);
    RUN_TEST(crossfile_php_this_owner);
    RUN_TEST(crossfile_php_this_traits);
    RUN_TEST(crossfile_call_owners);
    RUN_TEST(crossfile_borrowed_extent);
    RUN_TEST(crossfile_rust_self_field);
    RUN_TEST(crossfile_rust_call_kind);
    RUN_TEST(crossfile_impl_owner);
    RUN_TEST(crossfile_rust_path);
    RUN_TEST(crossfile_kotlin_owner);
    RUN_TEST(crossfile_java_owner);
    RUN_TEST(crossfile_zig);
    RUN_TEST(crossfile_receiver);
    RUN_TEST(crossfile_import_conflict);
    RUN_TEST(crossfile_ambiguous_receiver);
    RUN_TEST(crossfile_receiver_limits);
    RUN_TEST(crossfile_blocked_service);
    RUN_TEST(crossfile_parameter_sources);
    RUN_TEST(crossfile_type_matrix);
    RUN_TEST(typed_only_mark_holds_on_full_routes);
    RUN_TEST(typed_only_mark_holds_on_incremental_routes);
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
    RUN_TEST(fqn_symbol_prefix_len_matches_fqn_compute);
}
