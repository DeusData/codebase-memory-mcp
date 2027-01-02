/*
 * pass_tests.c — Create TESTS edges from test functions to production functions.
 *
 * Scans CALLS edges in the graph buffer: if the source function has
 * is_test=true and the target does not, creates a TESTS edge.
 *
 * Also creates TESTS_FILE edges from test File nodes to the production
 * File nodes they correspond to (naming convention: _test.go → .go, etc.)
 *
 * Depends on: pass_calls having populated CALLS edges
 */
#include "foundation/constants.h"

enum {
    PT_RING = 4,
    PT_RING_MASK = 3,
    PT_TEST_LEN = 4,      /* strlen("Test") */
    PT_DESCRIBE_LEN = 9,  /* strlen("Describe") + 1... actually strlen("describe_") */
    PT_CONTEXT_LEN = 7,   /* strlen("context") */
    PT_SUFFIX_LEN = 8,    /* strlen("_test.go") */
    PT_EXT_PY = 3,        /* strlen(".py") / strlen(".go") */
    PT_PYTEST_PREFIX = 5, /* strlen("test_") */
    PT_SEARCH_COUNT = 2,  /* number of search passes */
    PT_FOUND_SKIP = 5,    /* strlen("_test") + 1 or strlen("_spec") + 1 */
};

#define SLEN(s) (sizeof(s) - 1)
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "graph_buffer/graph_buffer.h"
#include "discover/discover.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "helpers.h" /* cbm_is_test_file */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char *itoa_log(int val) {
    static char bufs[PT_RING][CBM_SZ_32];
    static int idx = 0;
    int i = idx;
    idx = (idx + SKIP_ONE) & PT_RING_MASK;
    snprintf(bufs[i], sizeof(bufs[i]), "%d", val);
    return bufs[i];
}

/* Check if a node has is_test:true in its properties JSON. */
bool cbm_node_is_test(const cbm_gbuf_node_t *n) {
    if (!n || !n->properties_json) {
        return false;
    }
    return strstr(n->properties_json, "\"is_test\":true") != NULL;
}

bool cbm_pipeline_caller_is_test(const cbm_gbuf_node_t *source, const char *rel, CBMLanguage lang) {
    return cbm_node_is_test(source) || cbm_is_test_file(rel, lang) ||
           cbm_registry_test_double_path(rel);
}

/* Helper to check suffix. */
static bool str_ends_with(const char *s, size_t slen, const char *suffix) {
    size_t sflen = strlen(suffix);
    return slen >= sflen && strcmp(s + slen - sflen, suffix) == 0;
}

bool cbm_is_generated_path(const char *path) {
    static const char *const marks[] = {
        ".pb.go",  "zz_generated", "_generated.go", ".gen.go", "/applyconfigurations/",
        "_pb2.py", "_pb2_grpc.py", ".pb.cc",        ".pb.h",   ".pb-c.c",
        ".pb-c.h",
    };
    for (size_t i = 0; path && i < sizeof(marks) / sizeof(marks[0]); i++) {
        if (strstr(path, marks[i])) {
            return true;
        }
    }
    return false;
}

/* Check if a file path looks like a test file (language-agnostic). */
bool cbm_is_test_path(const char *path) {
    if (!path) {
        return false;
    }
    const char *base = strrchr(path, '/');
    base = base ? base + SKIP_ONE : path;
    size_t len = strlen(path);
    size_t dir_end = (size_t)(base - path);
    size_t base_len = len - dir_end;

    /* Prefix-based: Python test_*.py everywhere, other files outside src/ */
    if ((strncmp(base, "test_", SLEN("test_")) == 0 && str_ends_with(path, len, ".py")) ||
        cbm_test_prefix_marks_test(path)) {
        return true;
    }

    /* Suffix-based: _test.<ext> pattern (Go, Python, Rust, C/C++, Ruby, Lua) */
    if (str_ends_with(path, len, "_test.go") || str_ends_with(path, len, "_test.py") ||
        str_ends_with(path, len, "_test.rs") || str_ends_with(path, len, "_test.c") ||
        str_ends_with(path, len, "_test.cc") || str_ends_with(path, len, "_test.cpp") ||
        str_ends_with(path, len, "_test.rb") || str_ends_with(path, len, "_test.lua")) {
        return true;
    }

    /* .test.<ext> / .spec.<ext> pattern (JS/TS/TSX) */
    if (strstr(path, ".test.ts") || strstr(path, ".spec.ts") || strstr(path, ".test.js") ||
        strstr(path, ".spec.js") || strstr(path, ".test.tsx") || strstr(path, ".spec.tsx")) {
        return true;
    }

    /* Name ends with "Test", "Tests", or "[a-z]IT" before extension (JVM *Spec
     * is intentionally gated on test directories below so production classes
     * like PodSpec.java / RetrySpec.kt stay non-test files). */
    if (cbm_jvm_match_test_filename(base, base_len, false, NULL, NULL, NULL) ||
        str_ends_with(path, len, "Test.cs") || str_ends_with(path, len, "Test.php") ||
        str_ends_with(path, len, "Spec.scala")) {
        return true;
    }

    if (cbm_path_in_test_dir(path, dir_end)) {
        return true;
    }

    /* Ruby: _spec.rb suffix */
    if (str_ends_with(path, len, "_spec.rb")) {
        return true;
    }

    return false;
}

/* Check if a function name looks like a test function (language-agnostic). */
bool cbm_is_test_func_name(const char *name) {
    if (!name) {
        return false;
    }
    /* Go: Test/Benchmark/Example + uppercase letter or end-of-string.
     * "TestFoo" = test, "Testable" = not test (lowercase after prefix). */
    if (strncmp(name, "Test", SLEN("Test")) == 0 &&
        (name[PT_TEST_LEN] == '\0' || (name[PT_TEST_LEN] >= 'A' && name[PT_TEST_LEN] <= 'Z'))) {
        return true;
    }
    if (strncmp(name, "Benchmark", SLEN("Benchmark")) == 0 &&
        (name[PT_DESCRIBE_LEN] == '\0' ||
         (name[PT_DESCRIBE_LEN] >= 'A' && name[PT_DESCRIBE_LEN] <= 'Z'))) {
        return true;
    }
    if (strncmp(name, "Example", SLEN("Example")) == 0 &&
        (name[PT_CONTEXT_LEN] == '\0' ||
         (name[PT_CONTEXT_LEN] >= 'A' && name[PT_CONTEXT_LEN] <= 'Z'))) {
        return true;
    }
    /* Python/Rust/C++/Lua/Java: test_ or test prefix (lowercase) */
    if (strncmp(name, "test_", SLEN("test_")) == 0) {
        return true;
    }
    if (strncmp(name, "test", SLEN("test")) == 0 && name[PT_TEST_LEN] >= 'A' &&
        name[PT_TEST_LEN] <= 'Z') {
        return true;
    }
    /* JS/TS: test/it/describe + lifecycle hooks */
    if (strcmp(name, "test") == 0 || strcmp(name, "it") == 0 || strcmp(name, "describe") == 0 ||
        strcmp(name, "beforeAll") == 0 || strcmp(name, "afterAll") == 0 ||
        strcmp(name, "beforeEach") == 0 || strcmp(name, "afterEach") == 0) {
        return true;
    }
    /* Julia: @testset, @test */
    if (strcmp(name, "@testset") == 0 || strcmp(name, "@test") == 0) {
        return true;
    }
    return false;
}

/* Assemble dir/name+ext into a heap-allocated path. */
static char *build_path(const char *test_path, size_t dir_len, const char *name, size_t name_len,
                        const char *ext, size_t ext_len) {
    char *result = malloc(dir_len + SKIP_ONE + name_len + ext_len + SKIP_ONE);
    if (dir_len > 0) {
        memcpy(result, test_path, dir_len);
        result[dir_len] = '/';
        memcpy(result + dir_len + SKIP_ONE, name, name_len);
        memcpy(result + dir_len + SKIP_ONE + name_len, ext, ext_len + SKIP_ONE);
    } else {
        memcpy(result, name, name_len);
        memcpy(result + name_len, ext, ext_len + SKIP_ONE);
    }
    return result;
}

/* Derive production path for Kotlin/Java test files, mirroring standard
 * Maven/Gradle source sets (src/test/ or src/integrationTest/ -> src/main/)
 * and falling back to the same directory when no test source set is present. */
static char *jvm_test_to_prod_path(const char *test_path, size_t dir_len, const char *base) {
    size_t dir_end = (size_t)(base - test_path);
    const char *match = cbm_find_jvm_source_set(test_path, dir_end, "src/test/", SLEN("src/test/"));
    size_t match_len = SLEN("src/test/");
    const char *it_match = cbm_find_jvm_source_set(test_path, dir_end, "src/integrationTest/",
                                                   SLEN("src/integrationTest/"));
    if (it_match && (!match || it_match > match)) {
        match = it_match;
        match_len = SLEN("src/integrationTest/");
    }
    const char *main_ss =
        cbm_find_jvm_source_set(test_path, dir_end, "src/main/", SLEN("src/main/"));
    bool in_main_ss = main_ss && (!match || main_ss > match);

    bool allow_spec = !in_main_ss && (match != NULL || cbm_path_in_test_dir(test_path, dir_end));
    size_t stem_len = 0;
    const char *ext = NULL;
    size_t ext_len = 0;
    if (!cbm_jvm_match_test_filename(base, strlen(base), allow_spec, &stem_len, &ext, &ext_len)) {
        return NULL;
    }

    if (!match || in_main_ss) {
        return build_path(test_path, dir_len, base, stem_len, ext, ext_len);
    }

    size_t prefix_len = (size_t)(match - test_path);
    size_t main_len = SLEN("src/main/");
    size_t rest_offset = prefix_len + match_len;
    size_t rest_len = dir_end - rest_offset;
    /* prefix + "src/main/" + rest always ends with '/'; drop that final '/' for build_path(). */
    size_t mirrored_total = prefix_len + main_len + rest_len;
    size_t mirrored_dir_len = mirrored_total - SKIP_ONE;

    char *mirrored_dir = cbm_alloc(CBM_MEM_CLASS_OTHER, mirrored_total);
    if (!mirrored_dir) {
        return NULL;
    }
    if (prefix_len > 0) {
        memcpy(mirrored_dir, test_path, prefix_len);
    }
    memcpy(mirrored_dir + prefix_len, "src/main/", main_len);
    if (rest_len > 0) {
        memcpy(mirrored_dir + prefix_len + main_len, test_path + rest_offset, rest_len);
    }
    mirrored_dir[mirrored_dir_len] = '\0';

    char *result = build_path(mirrored_dir, mirrored_dir_len, base, stem_len, ext, ext_len);
    cbm_free(CBM_MEM_CLASS_OTHER, mirrored_dir);
    return result;
}

/* Try to derive the production file path from a test file path.
 * Returns heap-allocated string or NULL. Caller must free(). */
static char *test_to_prod_path(const char *test_path) {
    if (!test_path) {
        return NULL;
    }

    const char *base = strrchr(test_path, '/');
    size_t dir_len = base ? (size_t)(base - test_path) : 0;
    base = base ? base + SKIP_ONE : test_path;

    /* Go: foo_test.go → foo.go */
    const char *suffix = strstr(base, "_test.go");
    if (suffix && suffix[PT_SUFFIX_LEN] == '\0') {
        return build_path(test_path, dir_len, base, (size_t)(suffix - base), ".go", PT_EXT_PY);
    }

    /* Python: test_foo.py → foo.py */
    if (strncmp(base, "test_", SLEN("test_")) == 0) {
        const char *ext = strstr(base, ".py");
        if (ext && ext[PT_EXT_PY] == '\0') {
            return build_path(test_path, dir_len, base + PT_PYTEST_PREFIX,
                              (size_t)(ext - base - PT_PYTEST_PREFIX), ".py", PT_EXT_PY);
        }
    }

    /* JS/TS: foo.test.ts → foo.ts, foo.spec.ts → foo.ts */
    for (int s = 0; s < PT_SEARCH_COUNT; s++) {
        const char *pat = s == 0 ? ".test." : ".spec.";
        const char *found = strstr(base, pat);
        if (found) {
            const char *ext = found + PT_FOUND_SKIP;
            return build_path(test_path, dir_len, base, (size_t)(found - base), ext, strlen(ext));
        }
    }

    /* JVM (Kotlin/Java): FooTest.kt, FooTests.java, FooSpec.kt, FooIT.kt */
    return jvm_test_to_prod_path(test_path, dir_len, base);
}

/* #1548: a def declared inside a Python test function (a closure, a local
 * helper, a method of a test-local class) is that test's own code, extracted
 * as a node of its own. Its calls exercise the target on the test's behalf, so
 * TESTS is attributed to the nearest enclosing test function of the same file
 * (QN prefix walk). Before #1548 those calls hung on the test FILE node, whose
 * name passes the test-name check. NULL when no enclosing test function exists
 * (a helper nested in a non-test function stays without TESTS, like a
 * module-level helper). */
static const cbm_gbuf_node_t *enclosing_python_test_func(const cbm_gbuf_t *gb,
                                                         const cbm_gbuf_node_t *src) {
    if (!src->qualified_name || !src->file_path || !src->label ||
        (strcmp(src->label, "Function") != 0 && strcmp(src->label, "Method") != 0)) {
        return NULL;
    }
    const char *slash = strrchr(src->file_path, '/');
    if (cbm_language_for_filename(slash ? slash + SKIP_ONE : src->file_path) != CBM_LANG_PYTHON) {
        return NULL;
    }
    char scope[CBM_SZ_512];
    size_t len = strlen(src->qualified_name);
    if (len >= sizeof(scope)) {
        return NULL;
    }
    memcpy(scope, src->qualified_name, len + SKIP_ONE);
    for (char *dot = strrchr(scope, '.'); dot; dot = strrchr(scope, '.')) {
        *dot = '\0';
        const cbm_gbuf_node_t *outer = cbm_gbuf_find_by_qn(gb, scope);
        if (!outer) {
            continue;
        }
        if (!outer->file_path || strcmp(outer->file_path, src->file_path) != 0) {
            return NULL; /* left the file: no enclosing test function */
        }
        if (outer->label &&
            (strcmp(outer->label, "Function") == 0 || strcmp(outer->label, "Method") == 0) &&
            cbm_is_test_func_name(outer->name)) {
            return outer;
        }
    }
    return NULL;
}

/* Create TESTS edges from test functions to production functions via CALLS edges. */
static int create_tests_edges(cbm_pipeline_ctx_t *ctx) {
    int count = 0;
    const cbm_gbuf_edge_t **call_edges = NULL;
    int call_count = 0;
    int rc = cbm_gbuf_find_edges_by_type(ctx->gbuf, "CALLS", &call_edges, &call_count);
    if (rc != 0 || call_count == 0) {
        return 0;
    }

    for (int i = 0; i < call_count; i++) {
        const cbm_gbuf_edge_t *e = call_edges[i];
        const cbm_gbuf_node_t *src = cbm_gbuf_find_by_id(ctx->gbuf, e->source_id);
        const cbm_gbuf_node_t *tgt = cbm_gbuf_find_by_id(ctx->gbuf, e->target_id);
        if (!src || !tgt) {
            continue;
        }

        bool src_is_test =
            cbm_node_is_test(src) || (src->file_path && cbm_is_test_path(src->file_path));
        if (!src_is_test) {
            continue;
        }

        bool tgt_is_test =
            cbm_node_is_test(tgt) || (tgt->file_path && cbm_is_test_path(tgt->file_path));
        if (tgt_is_test) {
            continue;
        }

        const cbm_gbuf_node_t *test_src = src;
        if (!cbm_is_test_func_name(src->name)) {
            test_src = enclosing_python_test_func(ctx->gbuf, src);
            if (!test_src) {
                continue;
            }
        }

        cbm_gbuf_insert_edge(ctx->gbuf, test_src->id, tgt->id, "TESTS", "{}");
        count++;
    }
    return count;
}

/* Whether production code handles the Route. A Variable is not code: the
 * default of `config.get(KEY, DEFAULT_LOG)` is read as a handler. */
static bool route_has_production_handler(const cbm_gbuf_t *gb, int64_t route_id) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    if (cbm_gbuf_find_edges_by_target_type(gb, route_id, "HANDLES", &edges, &count) != 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *src = cbm_gbuf_find_by_id(gb, edges[i]->source_id);
        if (src && src->label && strcmp(src->label, "Variable") != 0 && !cbm_node_is_test(src)) {
            return true;
        }
    }
    return false;
}

/* Whether the test has a TESTS edge to the node already. Its own edges are few;
 * those onto one Route can be as many as the project has tests. */
static bool has_tests_edge(const cbm_gbuf_t *gb, int64_t test_id, int64_t target_id) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    if (cbm_gbuf_find_edges_by_source_type(gb, test_id, "TESTS", &edges, &count) != 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (edges[i]->target_id == target_id) {
            return true;
        }
    }
    return false;
}

/* A test that requests a route the project serves tests that route. The
 * handler must be production code: an app a test builds for itself is not what
 * it tests. An address with a host is somebody else's. */
int cbm_pipeline_tests_over_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_edge_t **calls = NULL;
    int call_count = 0;
    if (!gb || cbm_gbuf_find_edges_by_type(gb, "HTTP_CALLS", &calls, &call_count) != 0) {
        return 0;
    }
    int made = 0;
    for (int i = 0; i < call_count; i++) {
        const cbm_gbuf_node_t *src = cbm_gbuf_find_by_id(gb, calls[i]->source_id);
        const cbm_gbuf_node_t *route = cbm_gbuf_find_by_id(gb, calls[i]->target_id);
        if (!src || !route || !route->label || strcmp(route->label, "Route") != 0 ||
            !route->qualified_name || strstr(route->qualified_name, "://") ||
            !cbm_is_test_func_name(src->name) ||
            !(cbm_node_is_test(src) || cbm_is_test_path(src->file_path)) ||
            !route_has_production_handler(gb, route->id) ||
            has_tests_edge(gb, src->id, route->id)) {
            continue;
        }
        cbm_gbuf_insert_edge(gb, src->id, route->id, "TESTS", CBM_TESTS_OVER_HTTP_PROPS);
        made++;
    }
    return made;
}

/* Create TESTS_FILE edges from test File nodes to production File nodes. */
static int create_tests_file_edges(cbm_pipeline_ctx_t *ctx) {
    int count = 0;
    const cbm_gbuf_node_t **file_nodes = NULL;
    int file_node_count = 0;
    int rc = cbm_gbuf_find_by_label(ctx->gbuf, "File", &file_nodes, &file_node_count);
    if (rc != 0) {
        return 0;
    }

    for (int i = 0; i < file_node_count; i++) {
        const cbm_gbuf_node_t *fnode = file_nodes[i];
        if (!fnode->file_path || !cbm_is_test_path(fnode->file_path)) {
            continue;
        }

        char *prod_path = test_to_prod_path(fnode->file_path);
        if (!prod_path) {
            continue;
        }

        char *prod_qn = cbm_pipeline_fqn_compute(ctx->project_name, prod_path, "__file__");
        const cbm_gbuf_node_t *prod_node = cbm_gbuf_find_by_qn(ctx->gbuf, prod_qn);
        free(prod_qn);
        free(prod_path);

        if (prod_node && fnode->id != prod_node->id) {
            cbm_gbuf_insert_edge(ctx->gbuf, fnode->id, prod_node->id, "TESTS_FILE", "{}");
            count++;
        }
    }
    return count;
}

int cbm_pipeline_pass_tests(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count) {
    cbm_log_info("pass.start", "pass", "tests");
    (void)files;
    (void)file_count;

    int tests_count = create_tests_edges(ctx);
    int tests_file_count = create_tests_file_edges(ctx);

    cbm_log_info("pass.done", "pass", "tests", "tests", itoa_log(tests_count), "tests_file",
                 itoa_log(tests_file_count));
    return 0;
}
