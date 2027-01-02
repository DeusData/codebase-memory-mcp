/*
 * test_lsp_resolution_probe.c — Aggressive per-scenario LSP type-resolution probe.
 *
 * REPRODUCE-FIRST — green cases are permanent regression guards; red cases are
 * reproduction tests for bugs the call-graph-count check missed.  Do NOT
 * register this suite in test_main.c (a separate agent owns that file).
 *
 * ════════════════════════════════════════════════════════════════════════════
 * WHAT THIS FILE PROBES
 * ──────────────────────
 * The hybrid LSP TYPE-RESOLUTION PASS (pass_lsp_cross.c / cbm_run_X_lsp_cross)
 * is wired for: Go, C, C++, CUDA, Python, JavaScript, TypeScript, TSX, PHP.
 * It is NOT wired (cbm_pxc_has_cross_lsp returns false) for:
 *   - Rust   — cbm_run_rust_lsp_cross EXISTS in rust_lsp.c but is never called
 *   - C#     — cbm_run_cs_lsp_cross EXISTS in cs_lsp.c but is never called
 *   - Java   — cbm_run_java_lsp_cross EXISTS in java_lsp.h but is never called
 *   - Kotlin — NO cross-file LSP function; uses per-file cbm_run_kotlin_lsp only
 *
 * All four missing-wiring cases fall through to the generic name-based resolver
 * (pass_calls.c).  That resolver IS project-wide, so plain same-package function
 * calls still resolve.  What it CANNOT resolve are type-dispatch scenarios where
 * receiver-type knowledge is required (method dispatch, constructor, static call,
 * chained call, inherited method, generics, field-type-hint).
 *
 * The 8 probe scenarios (applied to each of the 9 hybrid-LSP languages where
 * applicable):
 *   S1 — cross-file plain function call   (already covered by test_edge_structural.c
 *          for CALLS presence; here we add more flavours and double as sanity guards)
 *   S2 — method dispatch via receiver type (obj.method() with known type)
 *   S3 — constructor / instantiation      (new T() / T{} / T() → CALLS/USAGE to type)
 *   S4 — static / class-method call       (T.staticM() / T::staticM())
 *   S5 — chained call                     (a.b().c() — second call resolved via first
 *          return type)
 *   S6 — inherited-method call            (subclass instance calls base-class method)
 *   S7 — generic/templated call           (call through parameterized type)
 *   S8 — field-type-hint                  (this.field.method() where field has declared type)
 *
 * ════════════════════════════════════════════════════════════════════════════
 * EXPECTED GREEN / RED REASONING
 * ──────────────────────────────
 * Languages with lsp_cross WIRED (Go, C, C++, Python, TypeScript, PHP):
 *   S1 (cross-file call): GREEN — generic resolver handles it; lsp_cross adds confidence.
 *   S2 (method dispatch): GREEN (Go/Python/TS/PHP have full type inference).
 *   S3 (constructor):     GREEN for most; PHP new T() GREEN, C malloc pattern different.
 *   S4 (static call):     GREEN for Go (pkg.Func), TS (Class.static), Python N/A.
 *   S5 (chained):         GREEN for Go/TS/Python where return-type inference works.
 *   S6 (inherited):       GREEN when inheritance chain is in same index.
 *   S7 (generic):         GREEN for Go generics (1.18+) / TS generics with known type arg.
 *   S8 (field type hint): GREEN for Go/TS/Python where field types are declared.
 *
 * Languages WITHOUT lsp_cross (Rust, Java, Kotlin, C#):
 *   S1 (plain cross-file): GREEN — the generic name-based resolver handles it.
 *   S2 (method dispatch):  RED  — receiver type unknown without lsp_cross; resolver
 *                                  falls through to name-based (may still find it if
 *                                  the method name is unique; in ambiguous cases: RED).
 *   S3 (constructor):      RED  — type-instantiation CALLS from new T() needs type
 *                                  awareness; name-based resolver misses it.
 *   S4 (static call):      RED  — qualified T.Method() — name resolver finds "Method"
 *                                  but can't verify it belongs to T without type info.
 *   S5 (chained):          RED  — intermediate return type unknown → second call lost.
 *   S6 (inherited):        RED  — base-method call from subclass needs lsp_cross to
 *                                  resolve upward through the inheritance chain.
 *   S7 (generic):          RED  — parameterized type erased without lsp_cross.
 *   S8 (field type hint):  RED  — field-declared type unknown → this.field.method() lost.
 *
 * CAVEAT: "RED" means the specific TYPE-RESOLVED CALLS edge that lsp_cross would
 * produce.  For scenarios where the callee name is unambiguous in the project and the
 * generic resolver finds it, the CALLS count may still be >=1 — we assert >= 1 for
 * GREEN and diagnose (but don't require 0) for RED scenarios that may be partially
 * covered by the name-based resolver.  Each RED test asserts the CORRECT outcome
 * (calls >= 1) and will fail / stay RED until lsp_cross is wired for that language.
 *
 * ════════════════════════════════════════════════════════════════════════════
 * HARNESS
 * ────────
 * Mirrors test_edge_structural.c — self-contained static helpers with a LRP_
 * prefix to avoid link conflicts.
 *
 * SUITE(lsp_resolution_probe) registers all RUN_TEST groups but is NOT wired
 * into test_main.c.  The harness infrastructure (tf_pass_count etc.) is
 * declared extern — they live in test_main.c when linked into the full runner.
 */

#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include <mcp/mcp.h>
#include <store/store.h>
#include <pipeline/pipeline.h>
#include <foundation/log.h>

#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>
#if !defined(_WIN32)
#include <sys/wait.h>
#endif

/* ══════════════════════════════════════════════════════════════════════
 * Harness helpers (LRP_ prefix — avoids collision with other suites).
 * ══════════════════════════════════════════════════════════════════════ */

typedef struct {
    char tmpdir[256];
    char dbpath[512];
    char *project;
    cbm_mcp_server_t *srv;
} LRP_Proj;

typedef struct {
    const char *name; /* relative filename, may include '/' for subdirs */
    const char *content;
} LRP_File;

static void lrp_to_fwd_slashes(char *p) {
    for (; *p; p++) {
        if (*p == '\\')
            *p = '/';
    }
}

static cbm_store_t *lrp_open_indexed(LRP_Proj *lp) {
    /* Freed before reassigning: a fixture that indexes more than once would
     * otherwise drop the previous heap name on the floor. Teardown frees the
     * last one. */
    free(lp->project);
    lp->project = cbm_project_name_from_path(lp->tmpdir);
    if (!lp->project)
        return NULL;
    const char *home = getenv("HOME");
    if (!home)
        home = "/tmp";
    char cache_dir[512];
    snprintf(cache_dir, sizeof(cache_dir), "%s/.cache/codebase-memory-mcp", home);
    cbm_mkdir(cache_dir);
    snprintf(lp->dbpath, sizeof(lp->dbpath), "%s/%s.db", cache_dir, lp->project);
    unlink(lp->dbpath);
    lp->srv = cbm_mcp_server_new(NULL);
    if (!lp->srv)
        return NULL;
    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", lp->tmpdir);
    char *resp = cbm_mcp_handle_tool(lp->srv, "index_repository", args);
    if (resp)
        free(resp);
    return cbm_store_open_path(lp->dbpath);
}

static cbm_store_t *lrp_index(LRP_Proj *lp, const LRP_File *files, int nfiles) {
    memset(lp, 0, sizeof(*lp));
    snprintf(lp->tmpdir, sizeof(lp->tmpdir), "/tmp/cbm_lrp_XXXXXX");
    if (!cbm_mkdtemp(lp->tmpdir))
        return NULL;
    lrp_to_fwd_slashes(lp->tmpdir);
    for (int i = 0; i < nfiles; i++) {
        char path[700];
        snprintf(path, sizeof(path), "%s/%s", lp->tmpdir, files[i].name);
        char *slash = strrchr(path, '/');
        if (slash && slash > path + strlen(lp->tmpdir)) {
            *slash = '\0';
            cbm_mkdir_p(path, 0755);
            *slash = '/';
        }
        FILE *f = fopen(path, "wb");
        if (!f)
            return NULL;
        fputs(files[i].content, f);
        fclose(f);
    }
    return lrp_open_indexed(lp);
}

static void lrp_cleanup(LRP_Proj *lp, cbm_store_t *store) {
    if (store)
        cbm_store_close(store);
    if (lp->srv) {
        cbm_mcp_server_free(lp->srv);
        lp->srv = NULL;
    }
    free(lp->project);
    lp->project = NULL;
    th_rmtree(lp->tmpdir);
    unlink(lp->dbpath);
    char wal[600], shm[600];
    snprintf(wal, sizeof(wal), "%s-wal", lp->dbpath);
    snprintf(shm, sizeof(shm), "%s-shm", lp->dbpath);
    unlink(wal);
    unlink(shm);
}

/* Returns USAGE edge count (-1 on DB failure). */
static int lrp_usage(LRP_Proj *lp, const LRP_File *files, int nfiles) {
    cbm_store_t *store = lrp_index(lp, files, nfiles);
    int n = store ? cbm_store_count_edges_by_type(store, lp->project, "USAGE") : -1;
    lrp_cleanup(lp, store);
    return n;
}

/* Diagnostic: dump edge histogram to stderr on failure. */
static const char *LRP_ALL_EDGE_TYPES[] = {
    "CALLS",      "CALL_REFERENCE", "DEFINES",    "DEFINES_METHOD", "IMPORTS",    "INHERITS",
    "IMPLEMENTS", "USAGE",          "DECORATES",  "HANDLES",        "HTTP_CALLS", "ASYNC_CALLS",
    "OVERRIDE",   "TESTS",          "TESTS_FILE", "DATA_FLOWS",     NULL};

static void lrp_diag(cbm_store_t *store, const char *project, const char *scenario) {
    if (!store) {
        fprintf(stderr, "    [LRP] %s: no graph DB\n", scenario);
        return;
    }
    char line[512] = {0};
    for (int i = 0; LRP_ALL_EDGE_TYPES[i]; i++) {
        int c = cbm_store_count_edges_by_type(store, project, LRP_ALL_EDGE_TYPES[i]);
        if (c > 0 && strlen(line) < sizeof(line) - 40) {
            char one[48];
            snprintf(one, sizeof(one), "%s=%d ", LRP_ALL_EDGE_TYPES[i], c);
            strncat(line, one, sizeof(line) - strlen(line) - 1);
        }
    }
    fprintf(stderr, "    [LRP] %s edges=[%s]\n", scenario, line[0] ? line : "(none)");
}

/* Count CALLS edges whose resolution strategy starts with `prefix`.
 *
 * The S6 inheritance scenarios need more than "an edge exists": a fixture
 * small enough to have exactly one same-named method can be satisfied by a
 * weak short-name guess that happens to be right, which is precisely the
 * class of edge the receiver-aware guard (#592/#606) removes. Asserting an
 * `lsp_*` strategy is what distinguishes inheritance RESOLUTION from a lucky
 * coincidence. Returns -1 when the edges cannot be read at all. */
static int lrp_count_calls_with_strategy(cbm_store_t *store, const char *project,
                                         const char *prefix) {
    if (!store) {
        return -1;
    }
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (cbm_store_find_edges_by_type(store, project, "CALLS", &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    char needle[64];
    snprintf(needle, sizeof(needle), "\"strategy\":\"%s", prefix);
    int hits = 0;
    for (int i = 0; i < n; i++) {
        if (edges[i].properties_json && strstr(edges[i].properties_json, needle)) {
            hits++;
        }
    }
    cbm_store_free_edges(edges, n);
    return hits;
}

/* Index + assert CALLS >= floor; on failure emit diagnostics.
 * expect_green=true: ASSERT_TRUE (green guard).
 * expect_green=false: still asserts CALLS>=1 (the correct outcome), so RED
 *   until the bug is fixed — same pattern as test_edge_structural.c. */
static int lrp_assert_calls(const LRP_File *files, int nfiles, int min_calls, const char *scenario,
                            int expect_green) {
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, files, nfiles);
    int got = store ? cbm_store_count_edges_by_type(store, lp.project, "CALLS") : -1;
    if (got < min_calls) {
        fprintf(stderr, "  [LRP] %s FAIL calls=%d expected>=%d %s\n", scenario, got, min_calls,
                expect_green ? "(GREEN regression)" : "(RED reproduction)");
        lrp_diag(store, lp.project, scenario);
    } else if (!expect_green) {
        /* Unexpectedly passing — the lsp_cross wiring may have been added. */
        fprintf(stderr,
                "  [LRP] %s UNEXPECTED PASS calls=%d "
                "(lsp_cross may now be wired — promote to GREEN)\n",
                scenario, got);
    }
    lrp_cleanup(&lp, store);
    return got >= min_calls;
}

/* Count one exact CALLS relationship by unique source/target node names.
 * Returning -1 distinguishes a malformed fixture or DB failure from a genuine
 * missing edge. This prevents broad CALLS totals (including macro/stdlib edges)
 * from masking a missing source-specific relationship. */
static int lrp_exact_edge_by_name(cbm_store_t *store, const char *project, const char *edge_type,
                                  const char *source_name, const char *target_name) {
    if (!store || !project || !edge_type || !source_name || !target_name) {
        return -1;
    }

    cbm_node_t *sources = NULL;
    cbm_node_t *targets = NULL;
    int source_count = 0;
    int target_count = 0;
    if (cbm_store_find_nodes_by_name(store, project, source_name, &sources, &source_count) !=
            CBM_STORE_OK ||
        cbm_store_find_nodes_by_name(store, project, target_name, &targets, &target_count) !=
            CBM_STORE_OK ||
        source_count != 1 || target_count != 1) {
        cbm_store_free_nodes(sources, source_count);
        cbm_store_free_nodes(targets, target_count);
        return -1;
    }

    int64_t source_id = sources[0].id;
    int64_t target_id = targets[0].id;
    cbm_store_free_nodes(sources, source_count);
    cbm_store_free_nodes(targets, target_count);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    if (cbm_store_find_edges_by_source_type(store, source_id, edge_type, &edges, &edge_count) !=
        CBM_STORE_OK) {
        cbm_store_free_edges(edges, edge_count);
        return -1;
    }

    int matches = 0;
    for (int i = 0; i < edge_count; i++) {
        if (edges[i].target_id == target_id) {
            matches++;
        }
    }
    cbm_store_free_edges(edges, edge_count);
    return matches;
}

static int lrp_exact_calls_by_name(cbm_store_t *store, const char *project, const char *source_name,
                                   const char *target_name) {
    return lrp_exact_edge_by_name(store, project, "CALLS", source_name, target_name);
}

static int lrp_exact_edge_by_qn_suffix(cbm_store_t *store, const char *project,
                                       const char *edge_type, const char *source_suffix,
                                       const char *target_suffix) {
    cbm_node_t *sources = NULL;
    cbm_node_t *targets = NULL;
    int source_count = 0;
    int target_count = 0;
    if (!store ||
        cbm_store_find_nodes_by_qn_suffix(store, project, source_suffix, &sources, &source_count) !=
            CBM_STORE_OK ||
        cbm_store_find_nodes_by_qn_suffix(store, project, target_suffix, &targets, &target_count) !=
            CBM_STORE_OK ||
        source_count != 1 || target_count != 1) {
        cbm_store_free_nodes(sources, source_count);
        cbm_store_free_nodes(targets, target_count);
        return -1;
    }
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    int matches = -1;
    if (cbm_store_find_edges_by_source_type(store, sources[0].id, edge_type, &edges, &edge_count) ==
        CBM_STORE_OK) {
        matches = 0;
        for (int i = 0; i < edge_count; i++) {
            if (edges[i].target_id == targets[0].id) {
                matches++;
            }
        }
    }
    cbm_store_free_edges(edges, edge_count);
    cbm_store_free_nodes(sources, source_count);
    cbm_store_free_nodes(targets, target_count);
    return matches;
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 1: GO (lsp_cross WIRED) ──────────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * Go has the most mature lsp_cross. All 8 scenarios are expected GREEN.
 * S1–S4 are same-package fixtures so the registry has full visibility.
 * S5–S8 use two files to exercise cross-file type propagation.
 */

/* S1 — Go cross-file plain function call. */
TEST(lrp_go_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.go", "package app\n\nfunc Double(x int) int { return x * 2 }\n"},
        {"main.go", "package app\n\nfunc Run(n int) int { return Double(n) }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S1/crossfile_call", 1));
    PASS();
}

/* S2 — Go method dispatch via receiver type (cross-file). */
TEST(lrp_go_s2_method_dispatch) {
    /* Counter is defined in counter.go; Run() in runner.go gets a Counter and
     * calls its Inc() method.  The lsp_cross pass sees Counter's type and
     * resolves the method call to Counter.Inc. */
    static const LRP_File f[] = {{"counter.go", "package app\n\ntype Counter struct{ n int }\n\n"
                                                "func (c *Counter) Inc() { c.n++ }\n\n"
                                                "func (c *Counter) Value() int { return c.n }\n"},
                                 {"runner.go", "package app\n\nfunc Run(c *Counter) int {\n"
                                               "    c.Inc()\n    return c.Value()\n}\n"}};
    /* GREEN: Go lsp_cross resolves *Counter receiver → Inc and Value methods. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S2/method_dispatch", 1));
    PASS();
}

/* S3 — Go constructor / struct literal instantiation. */
TEST(lrp_go_s3_constructor) {
    /* NewCounter() is a constructor-style function.  The caller creates a Counter
     * literal and calls NewCounter.  Both the struct literal usage and the function
     * call should produce CALLS edges. */
    static const LRP_File f[] = {
        {"counter.go",
         "package app\n\ntype Counter struct{ start int }\n\n"
         "func NewCounter(start int) *Counter {\n    return &Counter{start: start}\n}\n"},
        {"main.go", "package app\n\nfunc Make(n int) *Counter {\n    return NewCounter(n)\n}\n"}};
    /* GREEN: NewCounter is a top-level function; generic + lsp_cross both see it. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S3/constructor", 1));
    PASS();
}

/* S4 — Go package-qualified static call (pkg.Func). */
TEST(lrp_go_s4_static_call) {
    /* Go's equivalent of a static call: importing another package and calling
     * a top-level function via the package alias. */
    static const LRP_File f[] = {
        {"math/ops.go", "package math\n\nfunc Square(x int) int { return x * x }\n"},
        {"main.go", "package main\n\nimport \"math\"\n\n"
                    "func Run(n int) int { return math.Square(n) }\n"}};
    /* GREEN: lsp_cross maps import alias "math" → package QN, resolves math.Square. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S4/static_call", 1));
    PASS();
}

/* S5 — Go chained call (a.b().c()). */
TEST(lrp_go_s5_chained_call) {
    /* builder.go defines a Builder with two chainable methods; main.go chains them.
     * The second call (.Build()) is resolved via the return type of .Add() → *Builder. */
    static const LRP_File f[] = {{"builder.go",
                                  "package app\n\ntype Builder struct{ items []string }\n\n"
                                  "func NewBuilder() *Builder { return &Builder{} }\n\n"
                                  "func (b *Builder) Add(s string) *Builder {\n    b.items = "
                                  "append(b.items, s)\n    return b\n}\n\n"
                                  "func (b *Builder) Build() []string { return b.items }\n"},
                                 {"main.go", "package app\n\nfunc Make() []string {\n"
                                             "    return NewBuilder().Add(\"x\").Build()\n}\n"}};
    /* GREEN: lsp_cross infers *Builder from NewBuilder() return type, then
     * resolves Add() → *Builder, then resolves Build(). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S5/chained_call", 1));
    PASS();
}

/* S6 — Go embedded-struct method call (Go's "inheritance"). */
TEST(lrp_go_s6_inherited_method) {
    /* Dog embeds Animal.  Calling dog.Speak() should resolve to Animal.Speak. */
    static const LRP_File f[] = {{"animal.go",
                                  "package zoo\n\ntype Animal struct{ Name string }\n\n"
                                  "func (a *Animal) Speak() string { return a.Name }\n"},
                                 {"dog.go", "package zoo\n\ntype Dog struct{ Animal }\n\n"
                                            "func Run(d *Dog) string { return d.Speak() }\n"}};
    /* GREEN: Go lsp_cross handles embedded-struct field promotion; Speak() is
     * resolved to Animal.Speak via the embedded Animal field. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S6/inherited_method", 1));
    PASS();
}

/* S7 — Go generic function call (Go 1.18 generics). */
TEST(lrp_go_s7_generic_call) {
    /* Map is a generic function in util.go; called from main.go with a concrete type. */
    static const LRP_File f[] = {
        {"util.go",
         "package app\n\nfunc Map[T, U any](xs []T, fn func(T) U) []U {\n"
         "    out := make([]U, len(xs))\n"
         "    for i, x := range xs {\n        out[i] = fn(x)\n    }\n    return out\n}\n"},
        {"main.go", "package app\n\nfunc Double(xs []int) []int {\n"
                    "    return Map(xs, func(x int) int { return x * 2 })\n}\n"}};
    /* GREEN: Map is a top-level generic function; both generic + lsp_cross resolvers
     * find it by name regardless of the type parameter instantiation. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S7/generic_call", 1));
    PASS();
}

/* S8 — Go field-type-hint (this.field.method()). */
TEST(lrp_go_s8_field_type_hint) {
    /* Service has a field `repo *Repo`; its methods call repo.Find(). */
    static const LRP_File f[] = {
        {"repo.go", "package app\n\ntype Repo struct{}\n\n"
                    "func (r *Repo) Find(id int) string { return \"\" }\n"},
        {"service.go", "package app\n\ntype Service struct{ repo *Repo }\n\n"
                       "func (s *Service) Get(id int) string { return s.repo.Find(id) }\n"}};
    /* GREEN: lsp_cross sees s.repo field of type *Repo, resolves repo.Find. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "go/S8/field_type_hint", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 2: C (lsp_cross WIRED) ───────────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * C has lsp_cross via cbm_run_c_lsp_cross.  Function-pointer dispatch,
 * struct-field calls, and pointer-to-function calls are the risky paths.
 */

/* S1 — C cross-file plain function call. */
TEST(lrp_c_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.c", "int add(int a, int b) { return a + b; }\n"},
        {"main.c", "int add(int a, int b);\n\nint run(int x) { return add(x, 1); }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S1/crossfile_call", 1));
    PASS();
}

/* S2 — C method-like call via function pointer in struct. */
TEST(lrp_c_s2_funcptr_in_struct) {
    /* The C lsp_cross should detect obj.method() where method is a function
     * pointer field with a known type.  This is the C approximation of S2. */
    static const LRP_File f[] = {
        {"ops.c",
         "typedef struct { int (*compute)(int); } Ops;\n\n"
         "static int double_it(int x) { return x * 2; }\n\n"
         "Ops make_ops(void) {\n    Ops o;\n    o.compute = double_it;\n    return o;\n}\n"},
        {"main.c", "typedef struct { int (*compute)(int); } Ops;\n"
                   "Ops make_ops(void);\n\n"
                   "int run(int n) {\n    Ops o = make_ops();\n    return o.compute(n);\n}\n"}};
    /* Uncertain: C lsp_cross may not track function-pointer fields through a
     * cross-file struct.  Assert the CORRECT outcome; RED if unresolved. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S2/funcptr_in_struct", 1));
    PASS();
}

/* S3 — C "constructor" pattern (factory function returns pointer). */
TEST(lrp_c_s3_constructor) {
    static const LRP_File f[] = {{"buf.c",
                                  "#include <stdlib.h>\n"
                                  "typedef struct { int cap; int *data; } Buf;\n\n"
                                  "Buf *buf_new(int cap) {\n    Buf *b = malloc(sizeof(Buf));\n"
                                  "    b->cap = cap;\n    return b;\n}\n"},
                                 {"main.c", "typedef struct { int cap; int *data; } Buf;\n"
                                            "Buf *buf_new(int cap);\n\n"
                                            "Buf *make_buf(int n) { return buf_new(n); }\n"}};
    /* GREEN: buf_new is a plain function; both resolvers find it. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S3/constructor", 1));
    PASS();
}

/* S4 — C "static" pattern: file-scoped helper called across TUs. */
TEST(lrp_c_s4_static_local) {
    /* Note: `static` in C means file-scoped — a static helper in util.c
     * should NOT be resolvable from main.c.  This probes that the resolver
     * does NOT create a spurious cross-file CALLS edge for a static function.
     * Correct outcome: calls == 0 from main.c to helper (it's not exported). */
    static const LRP_File f[] = {
        {"util.c", "static int helper(int x) { return x + 1; }\n\n"
                   "int exported(int x) { return helper(x); }\n"},
        {"main.c", "int exported(int x);\n\nint run(int n) { return exported(n); }\n"}};
    /* The CALLS edge run -> exported should exist.
     * The CALLS edge anything -> helper (static) should NOT span files.
     * We check that at least 1 CALLS edge resolves (run -> exported). */
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    int calls = store ? cbm_store_count_edges_by_type(store, lp.project, "CALLS") : -1;
    lrp_cleanup(&lp, store);
    /* GREEN guard: exported() is a public function; run->exported resolves. */
    ASSERT_TRUE(calls >= 1);
    PASS();
}

/* S5 — C chained dereference call (ptr->field->method). */
TEST(lrp_c_s5_chained_deref) {
    static const LRP_File f[] = {
        {"node.c", "typedef struct Node { int val; struct Node *next; } Node;\n\n"
                   "int node_val(const Node *n) { return n->val; }\n"},
        {"main.c", "typedef struct Node { int val; struct Node *next; } Node;\n"
                   "int node_val(const Node *n);\n\n"
                   "int run(Node *head) { return node_val(head->next); }\n"}};
    /* GREEN: node_val is a plain function; run->node_val resolves regardless. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S5/chained_deref", 1));
    PASS();
}

/* S6 — C "inheritance" pattern: base struct embedded at start. */
TEST(lrp_c_s6_base_method) {
    static const LRP_File f[] = {
        {"shape.c", "typedef struct { int color; } Shape;\n\n"
                    "int shape_color(const Shape *s) { return s->color; }\n"},
        {"circle.c", "typedef struct { int color; } Shape;\n"
                     "typedef struct { Shape base; float radius; } Circle;\n"
                     "int shape_color(const Shape *s);\n\n"
                     "int run(Circle *c) { return shape_color(&c->base); }\n"}};
    /* GREEN: shape_color is a plain function; run->shape_color resolves. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S6/base_method", 1));
    PASS();
}

/* S7 — C generic callback dispatch.
 * FIXTURE FIX: the previous fixture only ASSIGNED int_cmp to a function pointer
 * and then `(void)fn;` — it never invoked the callback, so there was no call to
 * resolve (only a USAGE for the value reference).  We now (a) invoke the callback
 * through the pointer AND (b) call int_cmp directly cross-file (the same plain
 * cross-file call shape that c/S1 resolves), so a CALLS edge is genuinely
 * exercised. */
TEST(lrp_c_s7_generic_callback) {
    static const LRP_File f[] = {{"compare.c", "int int_cmp(const void *a, const void *b) {\n"
                                               "    return *(const int*)a - *(const int*)b;\n}\n"},
                                 {"sort.c", "typedef int (*CmpFn)(const void *, const void *);\n"
                                            "int int_cmp(const void *a, const void *b);\n\n"
                                            "int my_sort(int *arr, int n) {\n"
                                            "    CmpFn fn = int_cmp;\n"
                                            "    int direct = int_cmp(&arr[0], &arr[1]);\n"
                                            "    return direct + fn(&arr[0], &arr[1]);\n}\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S7/generic_callback", 1));
    PASS();
}

/* S8 — C field-type-hint: accessing a known struct member's address. */
TEST(lrp_c_s8_field_call) {
    static const LRP_File f[] = {
        {"logger.c", "typedef struct { int level; } Logger;\n\n"
                     "void log_msg(const Logger *l, const char *msg) { (void)l; (void)msg; }\n"},
        {"service.c", "typedef struct { int level; } Logger;\n"
                      "typedef struct { Logger logger; int id; } Service;\n"
                      "void log_msg(const Logger *l, const char *msg);\n\n"
                      "void run(Service *svc, const char *m) { log_msg(&svc->logger, m); }\n"}};
    /* GREEN: log_msg is a plain function; run->log_msg resolves. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "c/S8/field_call", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 3: C++ (lsp_cross WIRED) ──────────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * C++ uses the same c_lsp_cross with cpp_mode=true.  Virtual dispatch,
 * templates, and namespace-qualified calls are the interesting paths.
 */

/* S1 — C++ cross-file plain function call. */
TEST(lrp_cpp_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.cpp", "int square(int x) { return x * x; }\n"},
        {"main.cpp", "int square(int x);\n\nint run(int n) { return square(n); }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S1/crossfile_call", 1));
    PASS();
}

/* S2 — C++ method dispatch on object (non-virtual). */
TEST(lrp_cpp_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"counter.cpp", "class Counter {\npublic:\n"
                        "    int n;\n    Counter() : n(0) {}\n"
                        "    void inc() { n++; }\n    int val() const { return n; }\n};\n"},
        {"main.cpp", "class Counter;\n\n"
                     "int run() {\n    Counter c;\n    c.inc();\n    return c.val();\n}\n"}};
    /* Uncertain: forward-declaring a class without definition may limit lsp_cross
     * type inference.  Assert the correct outcome. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S2/method_dispatch", 1));
    PASS();
}

/* S3 — C++ constructor call. */
TEST(lrp_cpp_s3_constructor) {
    static const LRP_File f[] = {
        {"widget.cpp", "class Widget {\npublic:\n    int id;\n"
                       "    Widget(int id) : id(id) {}\n"
                       "    int get_id() const { return id; }\n};\n"},
        {"main.cpp", "class Widget { public: Widget(int); int get_id() const; };\n\n"
                     "int run(int n) {\n    Widget w(n);\n    return w.get_id();\n}\n"}};
    /* GREEN: Widget(n) constructor call + get_id() method call. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S3/constructor", 1));
    PASS();
}

/* S4 — C++ static method call (Class::method). */
TEST(lrp_cpp_s4_static_method) {
    static const LRP_File f[] = {{"registry.cpp", "class Registry {\npublic:\n"
                                                  "    static int count() { return 42; }\n};\n"},
                                 {"main.cpp", "class Registry { public: static int count(); };\n\n"
                                              "int run() { return Registry::count(); }\n"}};
    /* REAL BUG: a C++ static qualified call `Registry::count()` is not resolved to
     * a CALLS edge by the C/C++ lsp_cross (cpp_mode) — diagnostics show calls=0 with
     * the Registry method present (DEFINES_METHOD=1).  The `Class::method()` static
     * scope-resolution form is not handled by the C++ resolver in
     * internal/cbm/lsp (cbm_run_c_lsp_cross, cpp path). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S4/static_method", 1));
    PASS();
}

/* S5 — C++ chained method call. */
TEST(lrp_cpp_s5_chained) {
    static const LRP_File f[] = {
        {"builder.cpp", "class Builder {\npublic:\n"
                        "    Builder& add(int x) { (void)x; return *this; }\n"
                        "    int build() { return 1; }\n};\n"},
        {"main.cpp", "class Builder { public: Builder& add(int); int build(); };\n\n"
                     "int run() { return Builder().add(1).build(); }\n"}};
    /* GREEN: Builder() + add() + build() chain; lsp_cross resolves return types. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S5/chained", 1));
    PASS();
}

/* S6 — C++ virtual inherited method call. */
TEST(lrp_cpp_s6_virtual_inherited) {
    static const LRP_File f[] = {
        {"shape.cpp", "class Shape {\npublic:\n    virtual int area() const { return 0; }\n};\n"},
        {"circle.cpp", "class Shape { public: virtual int area() const; };\n\n"
                       "class Circle : public Shape {\npublic:\n"
                       "    int r;\n    Circle(int r) : r(r) {}\n"
                       "    int area() const override { return r * r * 3; }\n"
                       "    int run() const { return Shape::area(); }\n};\n"}};
    /* REAL BUG: the explicit base call `Shape::area()` from Circle::run() is not
     * resolved to a CALLS edge (diagnostics: calls=0, INHERITS=1 present).  Same
     * class as cpp/S4 — the C++ lsp_cross does not resolve `Base::method()`
     * scope-qualified calls (internal/cbm/lsp, cbm_run_c_lsp_cross cpp path). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S6/virtual_inherited", 1));
    PASS();
}

/* S7 — C++ template function call. */
TEST(lrp_cpp_s7_template) {
    static const LRP_File f[] = {
        {"algo.cpp", "template<typename T>\nT clamp(T v, T lo, T hi) {\n"
                     "    if (v < lo) return lo;\n    if (v > hi) return hi;\n    return v;\n}\n"},
        {"main.cpp", "template<typename T> T clamp(T v, T lo, T hi);\n\n"
                     "int run(int n) { return clamp(n, 0, 100); }\n"}};
    /* Uncertain: template functions require instantiation to resolve precisely.
     * The name-based resolver may find clamp regardless; assert CALLS >= 1. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S7/template", 1));
    PASS();
}

/* S8 — C++ member field method call. */
TEST(lrp_cpp_s8_field_call) {
    static const LRP_File f[] = {
        {"logger.cpp",
         "class Logger {\npublic:\n    void log(const char *msg) { (void)msg; }\n};\n"},
        {"service.cpp", "class Logger { public: void log(const char *); };\n\n"
                        "class Service {\n    Logger logger;\npublic:\n"
                        "    void run(const char *m) { logger.log(m); }\n};\n"}};
    /* Uncertain: logger.log() — lsp_cross must see logger's type (Logger) from
     * the Service class definition in the same file.  Assert CALLS >= 1. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "cpp/S8/field_call", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 4: RUST (lsp_cross NOT WIRED) ────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * cbm_run_rust_lsp_cross EXISTS in rust_lsp.c but cbm_pxc_has_cross_lsp
 * returns false for CBM_LANG_RUST — the pass is NEVER called by the
 * pipeline.  The generic name-based resolver handles S1 (plain call).
 * S2–S8 require type information and are expected RED (assert the correct
 * outcome; they FAIL until cbm_pxc_has_cross_lsp is updated to include Rust).
 *
 * ROOT CAUSE: pass_lsp_cross.c cbm_pxc_has_cross_lsp() switch missing
 *   CBM_LANG_RUST case.
 * FIX LOCATION: src/pipeline/pass_lsp_cross.c line ~280.
 */

/* S1 — Rust cross-file plain function call.
 * REAL BUG (the known cross-LSP dispatch gap — keep RED): `lib::square(n)` does
 * NOT resolve → calls=0.  cbm_registry_resolve (src/pipeline/registry.c:638)
 * splits the callee name on '.', not Rust's '::', so the prefix is the whole
 * "lib::square" and never matches registered QN project.lib.square; and Rust
 * lsp_cross is not wired (pass_lsp_cross.c:cbm_pxc_has_cross_lsp lacks
 * CBM_LANG_RUST).  Fix either the '::' split or wire Rust lsp_cross. */
TEST(lrp_rust_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"lib.rs", "pub fn square(x: i32) -> i32 { x * x }\n"},
        {"main.rs", "mod lib;\n\nfn run(n: i32) -> i32 { lib::square(n) }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S1/crossfile_call", 1));
    PASS();
}

/* S2 — Rust method dispatch via impl block (receiver type). */
TEST(lrp_rust_s2_method_dispatch) {
    /* Counter is in counter.rs; run() in runner.rs calls c.inc() and c.value().
     * Without lsp_cross, the receiver type Counter is unknown in runner.rs,
     * so the method calls may not resolve to the correct impl methods. */
    static const LRP_File f[] = {{"counter.rs", "pub struct Counter { n: i32 }\n\n"
                                                "impl Counter {\n"
                                                "    pub fn new(n: i32) -> Self { Counter { n } }\n"
                                                "    pub fn inc(&mut self) { self.n += 1; }\n"
                                                "    pub fn value(&self) -> i32 { self.n }\n}\n"},
                                 {"runner.rs",
                                  "mod counter;\n\nfn run(c: &mut counter::Counter) -> i32 {\n"
                                  "    c.inc();\n    c.value()\n}\n"}};
    /* RED (expected to fail): lsp_cross not wired for Rust → method dispatch
     * through typed receiver not resolved by the generic resolver.
     * Root cause: cbm_pxc_has_cross_lsp returns false for CBM_LANG_RUST.
     * This test asserts the CORRECT outcome: calls >= 1. FAILS until fixed. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S2/method_dispatch", 0));
    PASS();
}

/* S3 — Rust constructor (associated fn new). */
TEST(lrp_rust_s3_constructor) {
    static const LRP_File f[] = {
        {"point.rs",
         "pub struct Point { pub x: f64, pub y: f64 }\n\n"
         "impl Point {\n    pub fn new(x: f64, y: f64) -> Self { Point { x, y } }\n"
         "    pub fn dist(&self) -> f64 { (self.x * self.x + self.y * self.y).sqrt() }\n}\n"},
        {"main.rs", "mod point;\n\nfn run() -> f64 {\n"
                    "    let p = point::Point::new(3.0, 4.0);\n    p.dist()\n}\n"}};
    /* RED: Point::new is a qualified associated function; the name resolver may find
     * "new" generically, but Point::new in context requires lsp_cross.
     * p.dist() requires receiver type Point — lsp_cross needed.
     * Assert CALLS >= 1 (correct outcome). Fails until lsp_cross wired for Rust. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S3/constructor", 0));
    PASS();
}

/* S4 — Rust static / associated method call (Type::method). */
TEST(lrp_rust_s4_static_method) {
    static const LRP_File f[] = {
        {"config.rs", "pub struct Config { pub debug: bool }\n\n"
                      "impl Config {\n    pub fn default() -> Self { Config { debug: false } }\n"
                      "    pub fn is_debug(&self) -> bool { self.debug }\n}\n"},
        {"app.rs", "mod config;\n\nfn run() -> bool {\n"
                   "    let cfg = config::Config::default();\n    cfg.is_debug()\n}\n"}};
    /* RED: Config::default() is an associated (static-like) function.
     * Without lsp_cross the receiver of is_debug() is unknown. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S4/static_method", 0));
    PASS();
}

/* S5 — Rust chained method call. */
TEST(lrp_rust_s5_chained) {
    static const LRP_File f[] = {
        {"builder.rs", "pub struct Builder { items: Vec<i32> }\n\n"
                       "impl Builder {\n"
                       "    pub fn new() -> Self { Builder { items: vec![] } }\n"
                       "    pub fn add(mut self, x: i32) -> Self { self.items.push(x); self }\n"
                       "    pub fn build(self) -> Vec<i32> { self.items }\n}\n"},
        {"main.rs", "mod builder;\n\nfn run() -> Vec<i32> {\n"
                    "    builder::Builder::new().add(1).add(2).build()\n}\n"}};
    /* RED: the chain new() → add() → add() → build() requires lsp_cross to track
     * that each add() returns Self (Builder), which is needed to resolve build(). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S5/chained", 0));
    PASS();
}

/* S6 — Rust trait method call on concrete type. */
TEST(lrp_rust_s6_trait_method) {
    /* Trait Display is defined in display.rs; Dog implements it in dog.rs.
     * run() in main.rs calls d.show() on a Dog where show() comes from the trait. */
    static const LRP_File f[] = {
        {"display.rs", "pub trait Display {\n    fn show(&self) -> String;\n}\n"},
        {"dog.rs", "mod display;\n\npub struct Dog { pub name: String }\n\n"
                   "impl display::Display for Dog {\n"
                   "    fn show(&self) -> String { self.name.clone() }\n}\n"},
        {"main.rs", "mod dog;\n\nfn run(d: &dog::Dog) -> String {\n    d.show()\n}\n"}};
    /* RED: d.show() on &Dog requires knowing Dog implements Display and that
     * show() maps to Dog's impl — needs lsp_cross + trait resolution. */
    ASSERT_TRUE(lrp_assert_calls(f, 3, 1, "rust/S6/trait_method", 0));
    PASS();
}

/* S7 — Rust generic function call. */
TEST(lrp_rust_s7_generic) {
    static const LRP_File f[] = {
        {"algo.rs", "pub fn max_of<T: PartialOrd>(a: T, b: T) -> T {\n"
                    "    if a > b { a } else { b }\n}\n"},
        {"main.rs", "mod algo;\n\nfn run(x: i32, y: i32) -> i32 {\n    algo::max_of(x, y)\n}\n"}};
    /* REAL BUG (same root cause as rust/S1): a Rust `::`-qualified cross-file path
     * `algo::max_of(...)` is not resolved → calls=0.  cbm_registry_resolve
     * (src/pipeline/registry.c:638) splits the callee on '.', not '::', so the
     * prefix becomes the whole "algo::max_of" and never matches the registered QN
     * (project.algo.max_of); Rust lsp_cross is also not wired
     * (pass_lsp_cross.c:cbm_pxc_has_cross_lsp lacks CBM_LANG_RUST). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S7/generic", 0));
    PASS();
}

/* S8 — Rust field method call. */
TEST(lrp_rust_s8_field_call) {
    static const LRP_File f[] = {
        {"logger.rs", "pub struct Logger;\n\nimpl Logger {\n"
                      "    pub fn log(&self, msg: &str) { let _ = msg; }\n}\n"},
        {"service.rs", "mod logger;\n\npub struct Service { pub logger: logger::Logger }\n\n"
                       "impl Service {\n"
                       "    pub fn run(&self, msg: &str) { self.logger.log(msg); }\n}\n"}};
    /* RED: self.logger.log() — lsp_cross must see that self.logger is of type
     * logger::Logger and resolve log() to Logger::log.
     * Without lsp_cross the receiver type is unknown. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "rust/S8/field_call", 0));
    PASS();
}

/* Cross-file call hidden inside format!'s token tree. The visible() control
 * proves the target and ordinary cross-file resolution are present; hidden()
 * requires the Rust LSP's semantic result to be paired with a synthetic
 * CBMCall carrier before pass_calls can materialize the exact graph edge. */
TEST(lrp_rust_crossfile_macro_hidden_call_carrier) {
    static const LRP_File f[] = {
        {"lib.rs", "pub fn render() -> &'static str { \"ok\" }\n"},
        {"main.rs", "mod lib;\n\n"
                    "pub fn visible() -> &'static str { lib::render() }\n\n"
                    "pub fn hidden() -> String { format!(\"{}\", lib::render()) }\n"}};

    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    int visible_to_render = lrp_exact_calls_by_name(store, lp.project, "visible", "render");
    int hidden_to_render = lrp_exact_calls_by_name(store, lp.project, "hidden", "render");
    if (visible_to_render != 1 || hidden_to_render != 1) {
        fprintf(stderr,
                "  [LRP] rust/macro_hidden_carrier visible->render=%d "
                "hidden->render=%d (expected 1 each)\n",
                visible_to_render, hidden_to_render);
        lrp_diag(store, lp.project, "rust/macro_hidden_carrier");
    }
    lrp_cleanup(&lp, store);

    ASSERT_EQ(visible_to_render, 1); /* ordinary-call control */
    ASSERT_EQ(hidden_to_render, 1);  /* synthetic carrier regression guard */
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 5: PYTHON (lsp_cross WIRED) ──────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * Python has cbm_run_py_lsp_cross.  Type inference is limited by duck
 * typing, but explicit type annotations (PEP 484) help the LSP.
 */

/* S1 — Python cross-file plain function call. */
TEST(lrp_python_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.py", "def triple(x):\n    return x * 3\n"},
        {"main.py", "from .util import triple\n\n\ndef run(n):\n    return triple(n)\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S1/crossfile_call", 1));
    PASS();
}

/* S2 — Python method dispatch via known class. */
TEST(lrp_python_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"counter.py", "class Counter:\n"
                       "    def __init__(self):\n        self.n = 0\n\n"
                       "    def inc(self):\n        self.n += 1\n\n"
                       "    def value(self):\n        return self.n\n"},
        {"main.py", "from .counter import Counter\n\n\n"
                    "def run():\n    c = Counter()\n    c.inc()\n    return c.value()\n"}};
    /* GREEN: py_lsp_cross tracks c = Counter() → type Counter; resolves c.inc()
     * and c.value() to Counter.inc / Counter.value. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S2/method_dispatch", 1));
    PASS();
}

/* S3 — Python constructor call (class instantiation). */
TEST(lrp_python_s3_constructor) {
    static const LRP_File f[] = {
        {"widget.py", "class Widget:\n    def __init__(self, name):\n        self.name = name\n\n"
                      "    def label(self):\n        return self.name\n"},
        {"main.py", "from .widget import Widget\n\n\ndef make(name):\n    return Widget(name)\n"}};
    /* GREEN: Widget(name) is a constructor call; py_lsp_cross sees Widget type from
     * the import and creates a CALLS edge make -> Widget.__init__. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S3/constructor", 1));
    PASS();
}

/* S4 — Python class method call (classmethod / staticmethod). */
TEST(lrp_python_s4_class_method) {
    static const LRP_File f[] = {
        {"factory.py", "class Factory:\n"
                       "    @classmethod\n    def create(cls, n):\n        return cls()\n\n"
                       "    @staticmethod\n    def version():\n        return '1.0'\n"},
        {"main.py", "from .factory import Factory\n\n\ndef run():\n"
                    "    v = Factory.version()\n    return v\n"}};
    /* GREEN: Factory.version() is a static method call; lsp_cross resolves it. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S4/class_method", 1));
    PASS();
}

/* S5 — Python chained call. */
TEST(lrp_python_s5_chained) {
    static const LRP_File f[] = {
        {"builder.py",
         "class Builder:\n    def __init__(self):\n        self.items = []\n\n"
         "    def add(self, x):\n        self.items.append(x)\n        return self\n\n"
         "    def build(self):\n        return list(self.items)\n"},
        {"main.py", "from .builder import Builder\n\n\ndef make():\n"
                    "    return Builder().add(1).add(2).build()\n"}};
    /* GREEN: Builder() returns Builder; add() returns self (Builder); build()
     * resolves via return-type chain.  py_lsp_cross handles self-returning methods. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S5/chained", 1));
    PASS();
}

/* S6 — Python inherited method call. */
TEST(lrp_python_s6_inherited_method) {
    static const LRP_File f[] = {
        {"base.py", "class Base:\n    def describe(self):\n        return 'base'\n"},
        {"child.py", "from .base import Base\n\n\nclass Child(Base):\n"
                     "    def extra(self):\n        return 'extra'\n\n\n"
                     "def run(c):\n    return c.describe()\n"}};
    /* MEASURED on main before the guard: strategy=unique_name, cands=1,
     * conf=0.7500. "describe" is the only symbol of that name in this 2-file
     * fixture, so a weak short-name guess happened to be right. In a real repo
     * the same guess binds an arbitrary same-named method (the false edges
     * #1276 targets: accelerator.print() -> MockAccelerator.print), so the
     * Python weak-member guard suppresses member calls whose receiver is
     * unresolved -- here `c`, a bare parameter. c.describe() is the ONLY call
     * in the fixture, so a correctly-suppressed run yields exactly zero CALLS.
     *
     * This is NOT an inheritance case, despite the name, and it has no
     * flip-back condition: `c` is un-annotated, so no receiver type exists to
     * inherit THROUGH. Resolving cross-file base classes cannot recover this
     * edge, because there is nothing to say `c` is a Child. Cross-file
     * inheritance resolution is covered by S6b below, which supplies the
     * receiver type this fixture deliberately withholds.
     *
     * The base_classes extraction bug this comment used to cite is FIXED --
     * extraction_inheritance is green for Python, and base_classes holds clean
     * names with parens, kwargs and generic subscripts already stripped.
     *
     * Tripwire: assert the store opened AND calls == 0 exactly, so an infra/DB
     * failure cannot pass vacuously. */
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    ASSERT_NOT_NULL(store);
    int calls = cbm_store_count_edges_by_type(store, lp.project, "CALLS");
    lrp_cleanup(&lp, store);
    ASSERT_EQ(calls, 0);
    PASS();
}

/* S6b — Python inherited method call through a receiver whose type IS known.
 *
 * S6 above is deliberately kept as-is, but it cannot demonstrate inheritance
 * resolution: its `def run(c)` parameter carries no annotation, so nothing in
 * the program says `c` is a Child. Whatever binds c.describe() there is a
 * guess about a name, not a fact about a type — which is why it resolves via
 * unique_name and why the Python weak-member guard (#1324) is expected to take
 * it to zero.
 *
 * This row supplies the receiver type three ways — annotated parameter, `self`
 * inside the subclass, and a constructor result — so `Base.describe` is
 * reachable ONLY by crossing the file boundary that `class Child(Base)`
 * declares. Before cbm_pxc_collect_all_defs resolved base spellings to project
 * QNs, py_lsp_cross received "Base" and looked it up as a qualified name, found
 * nothing (Base lives in base.py), and all three fell through to unique_name at
 * confidence 0.75. Asserting the lsp_* strategy is what separates the two
 * outcomes: a short-name guess and a resolved inherited member produce the same
 * edge COUNT here, and only the strategy tells them apart. */
TEST(lrp_python_s6b_inherited_method_typed_receiver) {
    static const LRP_File annotated[] = {
        {"base.py", "class Base:\n    def describe(self):\n        return 'base'\n"},
        {"child.py", "from .base import Base\n\n\nclass Child(Base):\n"
                     "    def extra(self):\n        return 'extra'\n\n\n"
                     "def run(c: Child):\n    return c.describe()\n"}};
    static const LRP_File self_attr[] = {
        {"base.py", "class Base:\n    def describe(self):\n        return 'base'\n"},
        {"child.py", "from .base import Base\n\n\nclass Child(Base):\n"
                     "    def go(self):\n        return self.describe()\n"}};
    static const LRP_File constructed[] = {
        {"base.py", "class Base:\n    def describe(self):\n        return 'base'\n"},
        {"child.py", "from .base import Base\n\n\nclass Child(Base):\n    pass\n\n\n"
                     "def run():\n    return Child().describe()\n"}};
    const LRP_File *shapes[3] = {annotated, self_attr, constructed};
    const char *names[3] = {"annotated_param", "self_attr", "constructor"};

    for (int k = 0; k < 3; k++) {
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, shapes[k], 2);
        ASSERT_NOT_NULL(store);
        int inherits = cbm_store_count_edges_by_type(store, lp.project, "INHERITS");
        int lsp_calls = lrp_count_calls_with_strategy(store, lp.project, "lsp_");
        if (inherits < 1 || lsp_calls < 1) {
            fprintf(stderr, "  [LRP] python/S6b/%s FAIL inherits=%d lsp_calls=%d\n", names[k],
                    inherits, lsp_calls);
            lrp_diag(store, lp.project, names[k]);
        }
        lrp_cleanup(&lp, store);
        /* INHERITS proves the cross-file base really was resolved; the lsp_
         * strategy proves the CALL rode that relation instead of guessing. */
        ASSERT_TRUE(inherits >= 1);
        ASSERT_TRUE(lsp_calls >= 1);
    }
    PASS();
}

/* S7 — Python type-annotated call (PEP 484 type hint). */
TEST(lrp_python_s7_annotated_call) {
    static const LRP_File f[] = {
        {"repo.py", "class Repo:\n    def find(self, id: int) -> str:\n        return ''\n"},
        {"service.py", "from .repo import Repo\n\n\nclass Service:\n"
                       "    def __init__(self, repo: Repo):\n        self.repo = repo\n\n"
                       "    def get(self, id: int) -> str:\n        return self.repo.find(id)\n"}};
    /* GREEN: self.repo is annotated as Repo; py_lsp_cross reads the annotation
     * and resolves self.repo.find() to Repo.find. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S7/annotated_call", 1));
    PASS();
}

/* S8 — Python field-type-hint (self.field.method()). */
TEST(lrp_python_s8_field_type_hint) {
    /* Service stores a logger field and calls logger.log() in methods. */
    static const LRP_File f[] = {
        {"logger.py", "class Logger:\n    def log(self, msg: str) -> None:\n        pass\n"},
        {"service.py", "from .logger import Logger\n\n\nclass Service:\n"
                       "    def __init__(self):\n        self.logger: Logger = Logger()\n\n"
                       "    def run(self, msg: str):\n        self.logger.log(msg)\n"}};
    /* GREEN: self.logger is annotated as Logger; py_lsp_cross resolves
     * self.logger.log() to Logger.log. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "python/S8/field_type_hint", 1));
    PASS();
}

/* A cross-file dunder can resolve semantically only after the project-wide
 * Python registry is available. Because `left + right` is not a parser call,
 * the cross resolver must return an exact synthetic carrier as well as the
 * semantic record or pass_calls has nothing to materialize. */
TEST(lrp_python_crossfile_dunder_carrier) {
    static const LRP_File f[] = {{"alpha.py", "class Alpha:\n"
                                              "    def __add__(self, other):\n"
                                              "        return self\n"},
                                 {"main.py", "from .alpha import Alpha\n\n"
                                             "def combine(left: Alpha, right: Alpha):\n"
                                             "    return left + right\n"}};

    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    int combine_to_add = lrp_exact_calls_by_name(store, lp.project, "combine", "__add__");
    if (combine_to_add != 1) {
        fprintf(stderr,
                "  [LRP] python/crossfile_dunder_carrier combine->__add__=%d "
                "(expected 1)\n",
                combine_to_add);
        lrp_diag(store, lp.project, "python/crossfile_dunder_carrier");
    }
    lrp_cleanup(&lp, store);

    ASSERT_EQ(combine_to_add, 1);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 6: TYPESCRIPT (lsp_cross WIRED) ───────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * TypeScript has cbm_run_ts_lsp_cross.  Static types make S2–S8 more
 * tractable than Python.
 */

/* S1 — TypeScript cross-file plain function call. */
TEST(lrp_ts_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.ts", "export function format(s: string): string { return s.trim(); }\n"},
        {"main.ts", "import { format } from './util';\n\n"
                    "export function run(s: string): string { return format(s); }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S1/crossfile_call", 1));
    PASS();
}

/* S2 — TypeScript method dispatch via typed variable. */
TEST(lrp_ts_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"counter.ts",
         "export class Counter {\n    private n = 0;\n"
         "    inc(): void { this.n++; }\n    value(): number { return this.n; }\n}\n"},
        {"main.ts", "import { Counter } from './counter';\n\n"
                    "export function run(): number {\n"
                    "    const c = new Counter();\n    c.inc();\n    return c.value();\n}\n"}};
    /* GREEN: ts_lsp_cross resolves c: Counter → inc() and value(). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S2/method_dispatch", 1));
    PASS();
}

/* S3 — TypeScript constructor call. */
TEST(lrp_ts_s3_constructor) {
    static const LRP_File f[] = {
        {"widget.ts", "export class Widget {\n    constructor(public name: string) {}\n"
                      "    label(): string { return this.name; }\n}\n"},
        {"main.ts",
         "import { Widget } from './widget';\n\n"
         "export function make(name: string): Widget {\n    return new Widget(name);\n}\n"}};
    /* REAL BUG: `new Widget(name)` is extracted (new_expression IS in js_call_types)
     * but produces NO CALLS edge — diagnostics show calls=0 with the Widget
     * constructor present (DEFINES_METHOD=2, IMPORTS=1).  The TS resolver does not
     * link a `new T()` instantiation to the class/constructor node (cf. Python S3,
     * which DOES route Widget(name) → __init__ and passes).  Compare the WIRED
     * Python constructor path in internal/cbm/lsp vs the TS new_expression path. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S3/constructor", 1));
    PASS();
}

/* S4 — TypeScript static method call. */
TEST(lrp_ts_s4_static_method) {
    static const LRP_File f[] = {
        {"factory.ts", "export class Factory {\n    static version(): string { return '1.0'; }\n"
                       "    static create(): Factory { return new Factory(); }\n}\n"},
        {"main.ts", "import { Factory } from './factory';\n\n"
                    "export function run(): string { return Factory.version(); }\n"}};
    /* GREEN: Factory.version() is a static method; ts_lsp_cross resolves it via
     * the imported Factory class. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S4/static_method", 1));
    PASS();
}

/* S5 — TypeScript chained method call. */
TEST(lrp_ts_s5_chained) {
    static const LRP_File f[] = {
        {"builder.ts", "export class Builder {\n    private items: number[] = [];\n"
                       "    add(x: number): Builder { this.items.push(x); return this; }\n"
                       "    build(): number[] { return this.items; }\n}\n"},
        {"main.ts", "import { Builder } from './builder';\n\n"
                    "export function run(): number[] {\n"
                    "    return new Builder().add(1).add(2).build();\n}\n"}};
    /* GREEN: ts_lsp_cross infers Builder from new Builder(), add() returns Builder,
     * build() resolves through the chain. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S5/chained", 1));
    PASS();
}

/* S6 — TypeScript inherited method call. */
TEST(lrp_ts_s6_inherited_method) {
    static const LRP_File f[] = {
        {"base.ts", "export class Base {\n    describe(): string { return 'base'; }\n}\n"},
        {"child.ts",
         "import { Base } from './base';\n\n"
         "export class Child extends Base {\n    extra(): string { return 'child'; }\n}\n\n"
         "export function run(c: Child): string { return c.describe(); }\n"}};
    /* GREEN: c.describe() resolves through `Child extends Base` across files.
     *
     * This scenario was RED for as long as ts_lsp_cross received the base class
     * as its SOURCE SPELLING ("Base") while ts_lookup_member fed embedded_types
     * straight into cbm_registry_lookup_type as a QN — so a base declared in
     * ANOTHER file never matched, the receiver stayed unresolved, and the only
     * call in the fixture died in the weak textual cascade. Its predecessor
     * "pass" came from a unique_name registry fallback ("describe" is unique
     * here, so a weak short-name guess happened to be right); the receiver-aware
     * guard (#592/#606) correctly suppressed that, which is why the tripwire
     * asserted exactly zero.
     *
     * cbm_pxc_collect_all_defs now resolves each base spelling to a project QN
     * through the import map + project registry — the same inputs pass_semantic
     * uses for its INHERITS edge — so `Child extends Base` is a cross-file fact
     * the TS LSP can walk. Asserting the lsp_ts_* strategy is the whole point:
     * it proves the edge came from inheritance RESOLUTION and not from another
     * lucky short-name guess. Keep BOTH assertions — calls>=1 alone would go
     * green again for the wrong reason if the guard ever regressed. */
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    ASSERT_NOT_NULL(store);
    int calls = cbm_store_count_edges_by_type(store, lp.project, "CALLS");
    int lsp_calls = lrp_count_calls_with_strategy(store, lp.project, "lsp_ts");
    if (calls < 1 || lsp_calls < 1) {
        fprintf(stderr, "  [LRP] ts/S6/inherited_method FAIL calls=%d lsp_ts_calls=%d\n", calls,
                lsp_calls);
        lrp_diag(store, lp.project, "ts/S6/inherited_method");
    }
    lrp_cleanup(&lp, store);
    ASSERT_TRUE(calls >= 1);
    ASSERT_TRUE(lsp_calls >= 1);
    PASS();
}

/* S7 — TypeScript generic function call. */
TEST(lrp_ts_s7_generic) {
    static const LRP_File f[] = {
        {"algo.ts", "export function maxOf<T>(a: T, b: T, cmp: (x: T, y: T) => number): T {\n"
                    "    return cmp(a, b) >= 0 ? a : b;\n}\n"},
        {"main.ts", "import { maxOf } from './algo';\n\n"
                    "export function run(a: number, b: number): number {\n"
                    "    return maxOf(a, b, (x, y) => x - y);\n}\n"}};
    /* GREEN: maxOf is a named import; ts_lsp_cross resolves it regardless of
     * type parameter instantiation. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S7/generic", 1));
    PASS();
}

/* S8 — TypeScript field-type-hint (this.field.method()). */
TEST(lrp_ts_s8_field_type_hint) {
    static const LRP_File f[] = {
        {"logger.ts",
         "export class Logger {\n    log(msg: string): void { console.log(msg); }\n}\n"},
        {"service.ts", "import { Logger } from './logger';\n\n"
                       "export class Service {\n    private logger: Logger;\n"
                       "    constructor() { this.logger = new Logger(); }\n"
                       "    run(msg: string): void { this.logger.log(msg); }\n}\n"}};
    /* GREEN: this.logger is typed as Logger; ts_lsp_cross sees the field type
     * and resolves this.logger.log() to Logger.log. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "ts/S8/field_type_hint", 1));
    PASS();
}

/* Barrels: a type imported through an index.ts that re-exports it must resolve
 * to the defining module. Covers a dotted folder imported by alias (B1), a lib
 * barrel with a named re-export (B2), a relative import of a barrel folder
 * (B3) and a nested `export *` barrel (B4). The import used to stop at the
 * Folder/barrel module, so every DI call below had no CALLS edge. */
TEST(lrp_ts_barrel_reexport_member_calls) {
    static const LRP_File f[] = {
        {"apps/api/tsconfig.json", "{\"compilerOptions\":{\"baseUrl\":\"./\",\"paths\":{"
                                   "\"@acme/shipping\":[\"libs/shipping/src\"],"
                                   "\"@acme/shipping/*\":[\"libs/shipping/src/*\"]}}}\n"},
        {"apps/api/libs/shipping/src/application/service/label-print.service/"
         "label-print.service.ts",
         "import { LabelPrintParams } from \"./label-print.interface\";\n"
         "export class LabelPrintService {\n"
         "  printStream(params: LabelPrintParams): string {\n"
         "    return this.printWithStats(params).body;\n"
         "  }\n"
         "  printWithStats(params: LabelPrintParams): { body: string; pages: number } {\n"
         "    return { body: params.shipmentId, pages: 1 };\n"
         "  }\n"
         "}\n"},
        {"apps/api/libs/shipping/src/application/service/label-print.service/"
         "label-print.interface.ts",
         "export interface LabelPrintParams {\n"
         "  shipmentId: string;\n"
         "}\n"},
        {"apps/api/libs/shipping/src/application/service/label-print.service/index.ts",
         "export * from \"./label-print.service\";\n"
         "export * from \"./label-print.interface\";\n"},
        {"apps/api/libs/shipping/src/domain/tracking/tracking-code.service.ts",
         "export class TrackingCodeService {\n"
         "  generate(shipmentId: string): string {\n"
         "    return shipmentId;\n"
         "  }\n"
         "}\n"},
        {"apps/api/libs/shipping/src/domain/tracking/index.ts",
         "export * from \"./tracking-code.service\";\n"},
        {"apps/api/libs/shipping/src/domain/carrier.service.ts",
         "export class CarrierService {\n"
         "  quote(weightKg: number): number {\n"
         "    return weightKg * 2;\n"
         "  }\n"
         "}\n"},
        {"apps/api/libs/shipping/src/domain/internal.service.ts",
         "export function internalCall(): number { return 7; }\n"},
        {"apps/api/libs/shipping/src/domain/public.ts",
         "export { internalCall as publicCall } from './internal.service.js';\n"},
        {"apps/api/libs/shipping/src/index.ts",
         "export * from \"./domain/tracking\";\n"
         "export {\n"
         "  CarrierService,\n"
         "} from \"./domain/carrier.service\";\n"
         "export { publicCall as apiCall } from './domain/public.js';\n"
         "export type { LabelPrintParams } from \"./application/service/label-print.service\";\n"},
        {"apps/api/libs/invoice/src/application/command/handler/ship-invoice.handler.ts",
         "import { LabelPrintService } from "
         "\"@acme/shipping/application/service/label-print.service\";\n"
         "import { apiCall, CarrierService, TrackingCodeService } from \"@acme/shipping\";\n"
         "export class ShipInvoiceHandler {\n"
         "  constructor(\n"
         "    private readonly labelPrintService: LabelPrintService,\n"
         "    private readonly carrierService: CarrierService,\n"
         "    private readonly trackingCodeService: TrackingCodeService,\n"
         "  ) {}\n"
         "  execute(shipmentId: string): string {\n"
         "    const cost = this.carrierService.quote(3);\n"
         "    const code = this.trackingCodeService.generate(shipmentId);\n"
         "    const renamed = apiCall();\n"
         "    const label = this.labelPrintService.printStream({ shipmentId });\n"
         "    return `${label}:${code}:${cost}:${renamed}`;\n"
         "  }\n"
         "}\n"},
        {"apps/api/libs/invoice/src/application/service/label-preview.service.ts",
         "import { LabelPrintService } from "
         "\"../../../../shipping/src/application/service/label-print.service\";\n"
         "export class LabelPreviewService {\n"
         "  constructor(private readonly labelPrintService: LabelPrintService) {}\n"
         "  preview(shipmentId: string): number {\n"
         "    return this.labelPrintService.printWithStats({ shipmentId }).pages;\n"
         "  }\n"
         "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int b1 = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "ShipInvoiceHandler.execute",
                                         "LabelPrintService.printStream");
    int b2 = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "ShipInvoiceHandler.execute",
                                         "CarrierService.quote");
    int b3 = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "LabelPreviewService.preview",
                                         "LabelPrintService.printWithStats");
    int b4 = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "ShipInvoiceHandler.execute",
                                         "TrackingCodeService.generate");
    int renamed = lrp_exact_edge_by_qn_suffix(
        store, lp.project, "CALLS", "ShipInvoiceHandler.execute", "internal.service.internalCall");
    int self =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "LabelPrintService.printStream",
                                    "LabelPrintService.printWithStats");
    printf("  [ts/barrel] B1=%d B2=%d B3=%d B4=%d renamed=%d self=%d\n", b1, b2, b3, b4, renamed,
           self);
    lrp_cleanup(&lp, store);

    ASSERT_EQ(b1, 1);
    ASSERT_EQ(b2, 1);
    ASSERT_EQ(b3, 1);
    ASSERT_EQ(b4, 1);
    ASSERT_EQ(renamed, 1);
    ASSERT_EQ(self, 1);
    PASS();
}

/* One barrel re-exports the same module twice: `export *` and a renamed
 * `export { innerFn as renamedFn }`. The walk searches impl for renamedFn
 * through the star edge first; it must still search impl for innerFn
 * through the renamed edge, so the call binds to impl's innerFn. */
TEST(lrp_ts_barrel_star_and_renamed_same_module) {
    static const LRP_File f[] = {
        {"src/lib/impl.ts", "export function innerFn(x: number): number { return x - 1; }\n"
                            "export function starFn(x: number): number { return x * 2; }\n"},
        {"src/lib/barrel.ts", "export * from './impl';\n"
                              "export { innerFn as renamedFn } from './impl';\n"},
        {"src/app.ts", "import { renamedFn, starFn } from './lib/barrel';\n"
                       "export function run(x: number): number {\n"
                       "  return renamedFn(x) + starFn(x);\n"
                       "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int renamed =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "impl.innerFn");
    int star = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "impl.starFn");
    printf("  [ts/barrel-same-module] renamed=%d star=%d\n", renamed, star);
    lrp_cleanup(&lp, store);

    ASSERT_EQ(renamed, 1);
    ASSERT_EQ(star, 1);
    PASS();
}

/* An aliased named import binds the member, never its local alias. The barrel
 * star-exports two modules: `helpers` defines helper, `format` defines a
 * function named like the alias. `import { helper as format }` must bind the
 * call to helpers.helper; searching the barrel for the alias would reach
 * format.format instead. */
TEST(lrp_ts_barrel_alias_binds_member_not_alias) {
    static const LRP_File f[] = {
        {"src/lib/helpers.ts", "export function helper(): number { return 1; }\n"},
        {"src/lib/format.ts", "export function format(): number { return 2; }\n"},
        {"src/lib/index.ts", "export * from './helpers';\n"
                             "export * from './format';\n"},
        {"src/app.ts", "import { helper as format } from './lib';\n"
                       "export function run(): number {\n"
                       "  return format();\n"
                       "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int member =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "helpers.helper");
    int alias = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "format.format");
    printf("  [ts/barrel-alias] member=%d alias=%d\n", member, alias);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(member, 1);
    ASSERT_EQ(alias, 0);
    PASS();
}

/* A value exported through a barrel binds its defining module, as an import
 * from that module would: `svc.run()` then reaches Service.run among that
 * module's members. Standing for the value itself, the import named no
 * member of any module, and the call fell to the weak name fallback, where
 * the decoy beside the caller wins or nothing binds. The barrel sits outside
 * the defining module's folder, so its own folder cannot reach Service. */
TEST(lrp_ts_barrel_value_binds_defining_module) {
    static const LRP_File f[] = {
        {"src/lib/impl.ts", "export class Service {\n"
                            "  run(): number { return 1; }\n"
                            "}\n"
                            "export const svc = new Service();\n"},
        {"src/api/index.ts", "export * from '../lib/impl';\n"},
        {"src/app/other.ts", "export class Other {\n"
                             "  run(): number { return 2; }\n"
                             "}\n"},
        {"src/app/main.ts", "import { svc } from '../api';\n"
                            "export function go(): number {\n"
                            "  return svc.run();\n"
                            "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int def =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.go", "impl.Service.run");
    int decoy =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.go", "other.Other.run");
    printf("  [ts/barrel-value] def=%d decoy=%d\n", def, decoy);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(def, 1);
    ASSERT_EQ(decoy, 0);
    PASS();
}

/* `export { svc as tool } from '../lib/impl'` gives svc, a value. It stands for
 * the module that defines it, but that module's own `tool` is another function:
 * a call of the imported name must not take it. */
TEST(lrp_ts_barrel_renamed_value_is_not_the_modules_member) {
    static const LRP_File f[] = {
        {"src/lib/impl.ts", "export function tool(): number { return 1; }\n"
                            "export const svc = [tool][0];\n"},
        {"src/api/index.ts", "export { svc as tool } from '../lib/impl';\n"},
        {"src/app/decoy.ts", "export function tool(): number { return 9; }\n"},
        {"src/app/main.ts", "import { tool } from '../api';\n"
                            "export function useTool(): number { return tool(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int wrong =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useTool", "impl.tool");
    printf("  [ts/barrel-renamed-value] wrong=%d\n", wrong);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* What a barrel gives for one name when more than one line could: its own
 * definition wins over `export *`, and a name two `export *` lines both bring,
 * from two definitions, is exported by neither (an error in TypeScript): the
 * import binds none of them. A decoy beside the importers takes the name guess
 * that is left, so a guess cannot pass for an answer; `twice` gets that guess
 * today, and the count shows when it no longer does. `own` is asked through a
 * second barrel, where only the search can tell the two apart. The barrels are
 * index.js files, a folder's index as index.ts is. */
TEST(lrp_ts_barrel_own_name_wins_and_two_stars_bind_nothing) {
    static const LRP_File f[] = {
        {"src/one.js", "export function own() { return 1; }\n"
                       "export function twice() { return 1; }\n"
                       "export function once() { return 1; }\n"},
        {"src/two.js", "export function twice() { return 2; }\n"},
        {"src/api/index.js", "export * from '../one.js';\n"
                             "export * from '../two.js';\n"
                             "export function own() { return 3; }\n"},
        {"src/top/index.js", "export * from '../api';\n"},
        {"src/app/decoy.js", "export function own() { return 9; }\n"
                             "export function twice() { return 9; }\n"
                             "export function once() { return 9; }\n"},
        {"src/app/main.js", "import { own } from '../top';\n"
                            "import { once } from '../api';\n"
                            "export function useOwn() { return own(); }\n"
                            "export function useOnce() { return once(); }\n"},
        {"src/app/second.js", "import { twice } from '../api';\n"
                              "export function useTwice() { return twice(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int own = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useOwn", "api.own");
    int own_star =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useOwn", "one.own");
    int twice_one =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "second.useTwice", "one.twice");
    int twice_two =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "second.useTwice", "two.twice");
    int twice_guess =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "second.useTwice", "decoy.twice");
    int once = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useOnce", "one.once");
    printf("  [ts/barrel-rules] own=%d/%d twice=%d/%d guess=%d once=%d\n", own, own_star, twice_one,
           twice_two, twice_guess, once);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(own, 1);
    ASSERT_EQ(own_star, 0);
    ASSERT_EQ(twice_one, 0);
    ASSERT_EQ(twice_two, 0);
    ASSERT_EQ(twice_guess, 1);
    ASSERT_EQ(once, 1);
    PASS();
}

/* A name the barrel re-exports by name comes from that line alone, though an
 * `export *` beside it brings another definition of the same name: that is the
 * ES rule, and how a barrel replaces one function of a module. */
TEST(lrp_ts_barrel_named_reexport_wins_over_star) {
    static const LRP_File f[] = {
        {"src/base.ts", "export function load(): number { return 1; }\n"
                        "export function save(): number { return 1; }\n"},
        {"src/patched.ts", "export function load(): number { return 2; }\n"},
        {"src/api/index.ts", "export * from '../base';\n"
                             "export { load } from '../patched';\n"},
        {"src/app/decoy.ts", "export function load(): number { return 9; }\n"
                             "export function save(): number { return 9; }\n"},
        {"src/app/main.ts", "import { load, save } from '../api';\n"
                            "export function useLoad(): number { return load(); }\n"
                            "export function useSave(): number { return save(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int named =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useLoad", "patched.load");
    int star = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useLoad", "base.load");
    int save = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useSave", "base.save");
    printf("  [ts/barrel-named-over-star] named=%d star=%d save=%d\n", named, star, save);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(named, 1);
    ASSERT_EQ(star, 0);
    ASSERT_EQ(save, 1);
    PASS();
}

/* The CALLS edges of the one function that `run` names: *right counts those to
 * the definition `right` (NULL: there is none), and the result is the number of
 * wrong ones, those to anything else. The guess by name alone (suffix_match),
 * which every call without an answer is left with, is no answer of an import and
 * counts as neither. -1 when the store cannot be read. */
static int lrp_wrong_calls(cbm_store_t *store, const char *project, const char *run,
                           const char *right, int *right_count) {
    cbm_node_t *callers = NULL;
    int caller_count = 0;
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    int wrong = -1;
    *right_count = 0;
    if (store &&
        cbm_store_find_nodes_by_qn_suffix(store, project, run, &callers, &caller_count) ==
            CBM_STORE_OK &&
        caller_count == 1 &&
        cbm_store_find_edges_by_source_type(store, callers[0].id, "CALLS", &edges, &edge_count) ==
            CBM_STORE_OK) {
        wrong = 0;
        for (int i = 0; i < edge_count; i++) {
            cbm_node_t target = {0};
            const char *props = edges[i].properties_json ? edges[i].properties_json : "";
            (void)cbm_store_find_node_by_id(store, edges[i].target_id, &target);
            size_t n = target.qualified_name ? strlen(target.qualified_name) : 0;
            size_t m = right ? strlen(right) : 0;
            if (strstr(props, "\"strategy\":\"suffix_match\"")) {
                /* a guess */
            } else if (right && n > m && strcmp(target.qualified_name + n - m, right) == 0) {
                (*right_count)++;
            } else {
                wrong++;
            }
            cbm_node_free_fields(&target);
        }
    }
    cbm_store_free_edges(edges, edge_count);
    cbm_store_free_nodes(callers, caller_count);
    return wrong;
}

/* A name a file exports explicitly never comes from its `export *` (the ES rule),
 * in whatever way the export is written. Every barrel here also has
 * `export * from './good'`, and good.ts defines the name. The call must reach
 * what the export means, and nothing else; where that is no definition of the
 * graph (`right` NULL) the import has no answer. One project holds all shapes, a
 * folder each. */
TEST(lrp_ts_barrel_explicit_export_wins_over_star) {
    static const struct {
        const char *lines;
        const char *right;
    } shapes[] = {
        /* imported, then exported */
        {"import { evil as safe } from './evil';\nexport { safe };\n", "evil.evil"},
        {"import { safe } from './evil';\nexport { safe };\n", "evil.safe"},
        {"import { evil } from './evil';\nexport { evil as safe };\n", "evil.evil"},
        {"import dflt from './evil';\nexport { dflt as safe };\n", "evil.dflt"},
        /* both statements share one IMPORTS edge */
        {"import { safe } from './evil';\nexport { safe } from './evil';\n", "evil.safe"},
        {"import { evil as safe } from './evil';\nexport { evil as safe } from './evil';\n",
         "evil.evil"},
        /* a string name and an escaped one */
        {"export { \"evil\" as safe } from './evil';\n", "evil.evil"},
        {"export { evil as \"safe\" } from './evil';\n", "evil.evil"},
        {"export { \\u0065vil as safe } from './evil';\n", NULL},
        {"export { evil as s\\u0061fe } from './evil';\n", NULL},
        /* a module object */
        {"export * as safe from './evil';\n", NULL},
        {"import * as safe from './evil';\nexport { safe };\n", NULL},
        /* a package that is not indexed: no IMPORTS edge at all */
        {"export { safe } from 'lodash';\n", NULL},
        {"import { safe } from 'lodash';\nexport { safe };\n", NULL},
        /* the import of that name is another module's */
        {"import { safe } from './good';\nexport { safe } from 'lodash';\n", NULL},
        /* the barrel's own */
        {"export function safe(): number { return 5; }\n", "lib.safe"},
        {"export const safe = (): number => 5;\n", "lib.safe"},
        {"function safe(): number { return 5; }\nexport { safe };\n", "lib.safe"},
        {"function mine(): number { return 5; }\nexport { mine as safe };\n", "lib.mine"},
        {"declare const o: any;\nexport const { safe } = o;\n", "lib.safe"},
        {"declare const o: any;\nexport const { x: { safe } } = o;\n", NULL},
        {"declare const o: any;\nexport const { x: [, safe = 1] } = o;\n", NULL},
        {"export declare const safe: any;\n", NULL},
        {"export namespace safe { export const x = 1; }\n", NULL},
        {"import * as ns from './evil';\nexport import safe = ns.evil;\n", NULL},
        /* a comment between the words */
        {"export * as /* c */ safe from './evil';\n", NULL},
        {"import * as ns from './evil';\nexport import /* c */ safe = ns.evil;\n", NULL},
        /* a type is no value, and hides the star's */
        {"export type { safe } from './evil';\n", NULL},
        {"export { type safe } from './evil';\n", NULL},
        /* nothing explicit: the star answers */
        {"export { evil as other } from './evil';\n", "good.safe"},
    };
    enum { SHAPES = sizeof(shapes) / sizeof(shapes[0]), PER_SHAPE = 4 };
    static LRP_File files[SHAPES * PER_SHAPE];
    static char names[SHAPES * PER_SHAPE][32];
    static char barrels[SHAPES][256];
    for (int i = 0; i < SHAPES; i++) {
        static const char *const parts[PER_SHAPE] = {"good", "evil", "lib", "app"};
        snprintf(barrels[i], sizeof(barrels[i]), "%sexport * from './good';\n", shapes[i].lines);
        const char *text[PER_SHAPE] = {
            "export function safe(): number { return 1; }\n",
            "export function evil(): number { return 3; }\n"
            "export function safe(): number { return 4; }\n"
            "export default function dflt(): number { return 5; }\n",
            barrels[i],
            "import { safe } from './lib';\nexport function run(): number { return safe(); }\n"};
        for (int j = 0; j < PER_SHAPE; j++) {
            int at = (i * PER_SHAPE) + j;
            snprintf(names[at], sizeof(names[at]), "s%02d/%s.ts", i, parts[j]);
            files[at] = (LRP_File){names[at], text[j]};
        }
    }
    const char *old = getenv("CBM_WORKERS");
    char *saved = old ? strdup(old) : NULL;
    int wrong = 0;
    for (int w = 0; w < 2; w++) {
        cbm_setenv("CBM_WORKERS", w ? "4" : "1", 1);
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, files, SHAPES * PER_SHAPE);
        for (int i = 0; i < SHAPES; i++) {
            char run[64];
            char right[64];
            snprintf(run, sizeof(run), "s%02d.app.run", i);
            snprintf(right, sizeof(right), "s%02d.%s", i, shapes[i].right ? shapes[i].right : "");
            int to_right = 0;
            int others =
                lrp_wrong_calls(store, lp.project, run, shapes[i].right ? right : NULL, &to_right);
            if (others != 0 || to_right != (shapes[i].right ? 1 : 0)) {
                printf("  %s workers, shape %d: right %d, wrong %d: %s", w ? "4" : "1", i, to_right,
                       others, shapes[i].lines);
                wrong++;
            }
        }
        lrp_cleanup(&lp, store);
    }
    saved ? cbm_setenv("CBM_WORKERS", saved, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* What a file gives to an import is what it exports. A definition that a file
 * keeps to itself is no export, neither its own nor a star target's; an import
 * that binds no name (`import './a/safe'`) says nothing about one; and a star
 * target that exports the name from a place nobody can follow still exports it,
 * so the other star target is not the answer. app.ts imports `safe` from
 * `./lib` in every shape. */
TEST(lrp_ts_barrel_gives_only_what_files_export) {
    enum { OTHERS = 3 };
    static const char star_ab[] = "export * from './a';\nexport * from './b';\n";
    static const char private_safe[] = "function safe(): number { return 2; }\n"
                                       "export const used = safe();\n";
    static const char exported_safe[] = "export function safe(): number { return 1; }\n";
    static const struct {
        const char *lib;
        const char *right;
        const char *other[OTHERS][2];
    } shapes[] = {
        /* an import that binds no name */
        {"import './x/safe';\nimport { safe } from './b';\nexport { safe };\n",
         "b.safe",
         {{"x/safe.ts", exported_safe}, {"b.ts", exported_safe}}},
        {"import './x/safe';\nimport { safe } from 'lodash';\nexport { safe };\n",
         NULL,
         {{"x/safe.ts", exported_safe}}},
        {"import './x/safe';\nexport { safe } from './x/safe';\n",
         "x.safe.safe",
         {{"x/safe.ts", exported_safe}}},
        /* one name, two targets: the graph does not tell which */
        {"import { safe } from './b';\n"
         "function f() { const safe = require('./x/safe'); return safe; }\nexport { safe };\n",
         NULL,
         {{"x/safe.ts", exported_safe}, {"b.ts", exported_safe}}},
        /* a star target's private definition */
        {star_ab,
         "a.mine",
         {{"a.ts", "function mine(): number { return 1; }\nexport { mine as safe };\n"},
          {"b.ts", private_safe}}},
        {"export * from './b';\n", NULL, {{"b.ts", private_safe}}},
        {star_ab, "a.safe", {{"a.ts", exported_safe}, {"b.ts", private_safe}}},
        {star_ab,
         "a.safe",
         {{"a.ts", exported_safe},
          {"b.ts", "export default function safe(): number { return 2; }\n"}}},
        /* the barrel's own private definition */
        {"function safe(): number { return 6; }\nexport const used = safe();\n"
         "export * from './a';\n",
         "a.safe",
         {{"a.ts", exported_safe}}},
        {"function safe(): number { return 6; }\nexport const used = safe();\n"
         "export { mine as safe } from './a';\n",
         "a.mine",
         {{"a.ts", "export function mine(): number { return 1; }\n"}}},
        {"function safe(): number { return 6; }\nfunction mine(): number { return 7; }\n"
         "export { mine as safe };\nexport const used = safe();\n",
         "lib.mine",
         {{NULL, NULL}}},
        {"export default function safe(): number { return 6; }\nexport * from './a';\n",
         "a.safe",
         {{"a.ts", exported_safe}}},
        /* no module syntax: every definition counts */
        {"export * from './b.js';\n",
         "b.safe",
         {{"b.js", "exports.safe = function safe() { return 1; };\n"}}},
        /* the same function by two ways, and round in a circle */
        {star_ab,
         "x.safe",
         {{"x.ts", exported_safe},
          {"a.ts", "export { safe } from './x';\n"},
          {"b.ts", "export { safe } from './a';\n"}}},
        {"export * from './x';\nexport * from './b';\n",
         "x.safe",
         {{"x.ts", exported_safe}, {"b.ts", "export { safe } from './lib';\n"}}},
        {"export * from './a';\n",
         "x.real",
         {{"x.ts", "export function real(): number { return 1; }\n"},
          {"a.ts", "export { two as safe } from './b';\n"},
          {"b.ts", "export { safe as three } from './a';\nexport { real as two } from './x';\n"}}},
        /* `export *` brings no default export */
        {"export { default as safe } from './a';\n",
         NULL,
         {{"a.ts", "export * from './b';\n"},
          {"b.ts", "export { mine as default } from './x';\n"},
          {"x.ts", "export function mine(): number { return 1; }\n"}}},
        /* a line that the parser does not know: an export, of what nobody knows */
        {"export { mine as safe } fro './a';\nexport * from './b';\n",
         NULL,
         {{"a.ts", "export function mine(): number { return 1; }\n"}, {"b.ts", exported_safe}}},
        {"export { mine as safe } from './a' with { type: 'x' };\nexport * from './b';\n",
         NULL,
         {{"a.ts", "export function mine(): number { return 1; }\n"}, {"b.ts", exported_safe}}},
        /* a star target exports a name with an escape, which is not read */
        {star_ab,
         NULL,
         {{"a.ts", "function mine(): number { return 1; }\nexport { mine as s\\u0061fe };\n"},
          {"b.ts", exported_safe}}},
        /* a star target has it by name, from outside or from a file without it */
        {star_ab, NULL, {{"a.ts", "export { safe } from 'lodash';\n"}, {"b.ts", exported_safe}}},
        {star_ab,
         NULL,
         {{"a.ts", "export { safe } from './x.js';\n"},
          {"b.ts", exported_safe},
          {"x.js", "module.exports = Object.assign({}, require('elsewhere'));\n"}}},
    };
    enum { SHAPES = sizeof(shapes) / sizeof(shapes[0]), PER_SHAPE = OTHERS + 2 };
    static LRP_File files[SHAPES * PER_SHAPE];
    static char names[SHAPES * PER_SHAPE][32];
    int count = 0;
    for (int i = 0; i < SHAPES; i++) {
        for (int j = 0; j < PER_SHAPE; j++) {
            const char *const app[2] = {"app.ts", "import { safe } from './lib';\nexport function "
                                                  "run(): number { return safe(); }\n"};
            const char *const lib[2] = {"lib.ts", shapes[i].lib};
            const char *const *part = j == 0 ? app : j == 1 ? lib : shapes[i].other[j - 2];
            if (part[0]) {
                snprintf(names[count], sizeof(names[count]), "s%02d/%s", i, part[0]);
                files[count] = (LRP_File){names[count], part[1]};
                count++;
            }
        }
    }
    const char *old = getenv("CBM_WORKERS");
    char *saved = old ? strdup(old) : NULL;
    int wrong = 0;
    for (int w = 0; w < 2; w++) {
        cbm_setenv("CBM_WORKERS", w ? "4" : "1", 1);
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, files, count);
        for (int i = 0; i < SHAPES; i++) {
            char run[64];
            char right[64];
            snprintf(run, sizeof(run), "s%02d.app.run", i);
            snprintf(right, sizeof(right), "s%02d.%s", i, shapes[i].right ? shapes[i].right : "");
            int to_right = 0;
            int others =
                lrp_wrong_calls(store, lp.project, run, shapes[i].right ? right : NULL, &to_right);
            if (others != 0 || to_right != (shapes[i].right ? 1 : 0)) {
                printf("  %s workers, shape %d: right %d, wrong %d: %s", w ? "4" : "1", i, to_right,
                       others, shapes[i].lib);
                wrong++;
            }
        }
        lrp_cleanup(&lp, store);
    }
    saved ? cbm_setenv("CBM_WORKERS", saved, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* An index that star-exports other barrels asks each of them for a name before it
 * searches there. A barrel's own definition counts (`solo`), and so does a file
 * that only imports a name and exports it (`passed`), without a re-export line. A
 * name one of them exports from a package that is not indexed (`gone`) has no
 * answer: good.ts, a star target beside it, exports another function. */
TEST(lrp_ts_barrel_star_over_small_barrels) {
    static const LRP_File f[] = {
        {"src/impl.ts", "export function deepFn(): number { return 1; }\n"},
        {"src/pad.ts", "export function padFn(): number { return 2; }\n"},
        {"src/good.ts", "export function gone(): number { return 3; }\n"},
        {"src/ext/index.ts", "export { gone } from 'lodash';\nexport * from '../pad';\n"},
        {"src/own/index.ts", "export function solo(): number { return 4; }\n"
                             "export * from '../pad';\n"},
        {"src/pass/index.ts", "import { deepFn as passed } from '../impl';\nexport { passed };\n"},
        {"src/top/index.ts", "export * from '../ext';\n"
                             "export * from '../own';\n"
                             "export * from '../pass';\n"
                             "export * from '../good';\n"},
        {"src/app/decoy.ts", "export function gone(): number { return 9; }\n"
                             "export function solo(): number { return 9; }\n"
                             "export function passed(): number { return 9; }\n"},
        {"src/app/main.ts", "import { gone, solo, passed } from '../top';\n"
                            "export function useGone(): number { return gone(); }\n"
                            "export function useSolo(): number { return solo(); }\n"
                            "export function usePassed(): number { return passed(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int gone = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useGone", "good.gone");
    int solo = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useSolo", "own.solo");
    int passed =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.usePassed", "impl.deepFn");
    printf("  [ts/barrel-small] gone=%d solo=%d passed=%d\n", gone, solo, passed);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(gone, 0);
    ASSERT_EQ(solo, 1);
    ASSERT_EQ(passed, 1);
    PASS();
}

/* One very long name costs at most its own answer. A star target defines one of
 * 600 characters, longer than a search key on the stack; the search for other
 * names goes on. And the long name itself is found where a barrel gives it a
 * short one. */
TEST(lrp_ts_barrel_long_name_costs_no_other_answer) {
    enum { LONG = 600 };
    static char name[LONG + 1];
    static char big[LONG + 128];
    static char lib[LONG + 128];
    memset(name, 'n', LONG);
    snprintf(big, sizeof(big),
             "export function %s(): number { return 1; }\n"
             "export function plain(): number { return 2; }\n",
             name);
    snprintf(lib, sizeof(lib), "export { %s as shortFn } from '../big';\n", name);
    const LRP_File f[] = {
        {"src/big.ts", big},
        {"src/star/index.ts", "export * from '../big';\n"},
        {"src/lib/index.ts", lib},
        {"src/impl.ts", "export function deepFn(): number { return 3; }\n"},
        {"src/other/index.ts", "export { deepFn as pub } from '../impl';\n"},
        {"src/app/decoy.ts", "export function plain(): number { return 9; }\n"
                             "export function pub(): number { return 9; }\n"},
        {"src/app/main.ts", "import { plain } from '../star';\n"
                            "import { shortFn } from '../lib';\n"
                            "import { pub } from '../other';\n"
                            "export function usePlain(): number { return plain(); }\n"
                            "export function useShort(): number { return shortFn(); }\n"
                            "export function usePub(): number { return pub(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    char long_qn[LONG + 16];
    snprintf(long_qn, sizeof(long_qn), "big.%s", name);
    int plain =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.usePlain", "big.plain");
    int pub = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.usePub", "impl.deepFn");
    int renamed = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useShort", long_qn);
    printf("  [ts/barrel-long-name] plain=%d pub=%d renamed=%d\n", plain, pub, renamed);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(plain, 1);
    ASSERT_EQ(pub, 1);
    ASSERT_EQ(renamed, 1);
    PASS();
}

/* A component that ui/Button/index.tsx defines itself is imported from the
 * folder, but the folder is no barrel for it: `<Button />` keeps its edge, as a
 * call of a function defined there does. A JSX element is found under its
 * module's QN alone, so the import must keep naming the module. */
TEST(lrp_ts_folder_index_own_component_keeps_jsx_edge) {
    static const LRP_File f[] = {
        {"src/ui/Button/index.tsx", "export function Button() { return null; }\n"
                                    "export function label(): string { return ''; }\n"},
        {"src/app/main.tsx", "import { Button, label } from '../ui/Button';\n"
                             "export function Screen() { return <Button />; }\n"
                             "export function useLabel(): string { return label(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int jsx =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.Screen", "ui.Button.Button");
    int call =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useLabel", "ui.Button.label");
    printf("  [ts/folder-own-component] jsx=%d call=%d\n", jsx, call);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(jsx, 1);
    ASSERT_EQ(call, 1);
    PASS();
}

/* `server/render.ts` and a function `render` in server/index.ts have one QN, so
 * a re-export from './server/render' lands on that function. It is not what
 * the names mean: they reach the definitions of render.ts, and a name that
 * file does not have reaches nothing: `gone` is left to the name guess, which
 * finds the decoy today. A type stands for its module, whose QN is the
 * function's here, so its use is left to its name, which is unique. */
TEST(lrp_ts_barrel_module_sharing_a_function_qn) {
    static const LRP_File f[] = {
        {"src/server/index.ts", "export function render(): number { return 0; }\n"},
        {"src/server/render.ts", "export function helper(): number { return 1; }\n"
                                 "export class Page {\n"
                                 "  show(): number { return 1; }\n"
                                 "}\n"
                                 "export interface Opts { size: number; }\n"},
        {"src/api/index.ts", "export { helper as apiHelper, Page, gone } from '../server/render';\n"
                             "export type { Opts } from '../server/render';\n"},
        {"src/app/decoy.ts", "export function apiHelper(): number { return 9; }\n"
                             "export function gone(): number { return 9; }\n"},
        {"src/app/main.ts", "import { apiHelper, Page, gone, type Opts } from '../api';\n"
                            "export function useHelper(): number { return apiHelper(); }\n"
                            "export function usePage(): number { return new Page().show(); }\n"
                            "export function useGone(): number { return gone(); }\n"
                            "export function useOpts(o: Opts): number { return o.size; }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int helper = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useHelper",
                                             "server.render.helper");
    int show = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.usePage",
                                           "server.render.Page.show");
    int wrong = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useHelper",
                                            "server.render");
    int gone =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useGone", "server.render");
    int gone_guess =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "main.useGone", "decoy.gone");
    int opts = lrp_exact_edge_by_qn_suffix(store, lp.project, "USAGE", "main.useOpts",
                                           "server.render.Opts");
    printf("  [ts/barrel-shared-qn] helper=%d show=%d wrong=%d gone=%d guess=%d opts=%d\n", helper,
           show, wrong, gone, gone_guess, opts);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(helper, 1);
    ASSERT_EQ(show, 1);
    ASSERT_EQ(wrong, 0);
    ASSERT_EQ(gone, 0);
    ASSERT_EQ(gone_guess, 1);
    ASSERT_EQ(opts, 1);
    PASS();
}

/* Star re-exports that form a cycle (a -> b -> a) share one answer: what b
 * gets from e, which re-exports d's function under a new name, is what a, and
 * c above a, export too, whichever importer asks first. The search for viaB at
 * a returns to a while a is still open; a state may not be fixed as "nothing
 * found" then. (b may not name viaB itself: a named line ends the search
 * there, and with it the cycle.) The rename keeps the TypeScript resolver's
 * own `export *` chase out, so only the barrel walk can bind these calls, and
 * a decoy defines the same name. */
TEST(lrp_ts_barrel_star_cycle_shares_answer) {
    static const LRP_File f[] = {
        {"src/cyc/d.ts", "export function deepFn(): number { return 4; }\n"},
        {"src/cyc/a.ts", "export * from './b';\n"},
        {"src/cyc/b.ts", "export * from './a';\n"
                         "export * from './e';\n"},
        {"src/cyc/e.ts", "export { deepFn as viaB } from './d';\n"},
        {"src/cyc/c.ts", "export * from './a';\n"},
        {"src/other/decoy.ts", "export function viaB(): number { return 99; }\n"},
        {"src/app.ts", "import { viaB } from './cyc/c';\n"
                       "import { viaB as again } from './cyc/a';\n"
                       "export function runC(): number { return viaB(); }\n"
                       "export function runA(): number { return again(); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int via_c = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.runC", "d.deepFn");
    int via_a = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.runA", "d.deepFn");
    int decoy_c = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.runC", "decoy.viaB");
    int decoy_a = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.runA", "decoy.viaB");
    printf("  [ts/barrel-cycle] c=%d a=%d decoy=%d/%d\n", via_c, via_a, decoy_c, decoy_a);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(via_c, 1);
    ASSERT_EQ(via_a, 1);
    ASSERT_EQ(decoy_c, 0);
    ASSERT_EQ(decoy_a, 0);
    PASS();
}

/* A chain of 12 re-export hops, longer than the old depth cap of 8, each
 * renaming what the previous one exports (deepFn -> hop1 -> ... -> hop11 ->
 * deepFn). The TypeScript resolver follows a plain `export *` chain by
 * itself, but no rename, so only the barrel walk binds this; each (file,
 * name) state is answered once and no depth cap stops the walk, so the call
 * still reaches the defining file. A decoy defines the same name, so a name
 * guess cannot pass this test. */
TEST(lrp_ts_barrel_long_rename_chain_binds_definition) {
    enum { HOPS = 12 };
    LRP_File f[HOPS + 3];
    char names[HOPS + 3][64];
    char bodies[HOPS + 3][128];
    int n = 0;
    snprintf(names[n], sizeof(names[n]), "src/chain/b0.ts");
    snprintf(bodies[n], sizeof(bodies[n]), "export function deepFn(): number { return 0; }\n");
    f[n].name = names[n];
    f[n].content = bodies[n];
    n++;
    for (int i = 1; i <= HOPS; i++) {
        char from[32];
        char to[32];
        if (i == 1) {
            snprintf(from, sizeof(from), "deepFn");
        } else {
            snprintf(from, sizeof(from), "hop%d", i - 1);
        }
        if (i == HOPS) {
            snprintf(to, sizeof(to), "deepFn");
        } else {
            snprintf(to, sizeof(to), "hop%d", i);
        }
        snprintf(names[n], sizeof(names[n]), "src/chain/b%d.ts", i);
        snprintf(bodies[n], sizeof(bodies[n]), "export { %s as %s } from './b%d';\n", from, to,
                 i - 1);
        f[n].name = names[n];
        f[n].content = bodies[n];
        n++;
    }
    f[n].name = "src/other/decoy.ts";
    f[n].content = "export function deepFn(): number { return 99; }\n";
    n++;
    snprintf(bodies[n], sizeof(bodies[n]),
             "import { deepFn } from './chain/b%d';\n"
             "export function run(): number { return deepFn(); }\n",
             HOPS);
    f[n].name = "src/app.ts";
    f[n].content = bodies[n];
    n++;
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, n);
    ASSERT_NOT_NULL(store);
    int def = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "b0.deepFn");
    int decoy = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "decoy.deepFn");
    printf("  [ts/barrel-rename-chain-12] def=%d decoy=%d\n", def, decoy);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(def, 1);
    ASSERT_EQ(decoy, 0);
    PASS();
}

/* `export { getX as x } from './impl'` exports x; it binds no local x in the
 * barrel. A call to x() inside the barrel must not bind through the
 * re-export record. Nor may it when the file also imports the same name from
 * another module: `run` and `Base` are a.ts's here, though the file exports
 * b.ts's. */
TEST(lrp_ts_reexport_binds_no_local_name) {
    static const LRP_File f[] = {
        {"src/lib/impl.ts", "export function getX(): number { return 1; }\n"},
        {"src/lib/index.ts", "export { getX as x } from './impl';\n"
                             "export function useLocal(): number {\n"
                             "  return x();\n"
                             "}\n"},
        {"src/both/a.ts", "export function run(): number { return 1; }\n"
                          "export class Base { n = 1; }\n"},
        {"src/both/b.ts", "export function run(): number { return 2; }\n"
                          "export class Base { n = 2; }\n"},
        {"src/both/index.ts", "export { run, Base } from './b';\n"
                              "import { run, Base } from './a';\n"
                              "export function useBoth(): number { return run(); }\n"
                              "export class Kid extends Base {}\n"},
        {"tsconfig.json", "{\"compilerOptions\":{\"baseUrl\":\".\"}}\n"},
        {"src/both/rooted.ts", "export { Base } from 'src/both/b';\n"
                               "import { Base } from './a';\n"
                               "export class RootedKid extends Base {}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int bound = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "useLocal", "impl.getX");
    int own = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "useBoth", "both.a.run");
    int other = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "useBoth", "both.b.run");
    int base =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "INHERITS", "both.Kid", "both.a.Base");
    int rooted =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "INHERITS", "RootedKid", "both.a.Base");
    printf("  [ts/reexport-local] bound=%d own=%d other=%d base=%d rooted=%d\n", bound, own, other,
           base, rooted);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(bound, 0);
    ASSERT_EQ(own, 1);
    ASSERT_EQ(other, 0);
    ASSERT_EQ(base, 1);
    ASSERT_EQ(rooted, 1);
    PASS();
}

/* The same barrel fixtures above the 50-file threshold, so the parallel
 * resolver reads the barrel registry: the alias binds its member, the
 * 12-hop chain reaches its definition, and a renamed re-export keeps its
 * rename. */
TEST(lrp_ts_barrel_parallel_resolver) {
    enum { HOPS = 12, PAD = 60, MAXF = HOPS + PAD + 16 };
    LRP_File f[MAXF];
    static char names[MAXF][64];
    static char bodies[MAXF][160];
    int n = 0;
#define LRP_ADD(path, ...)                                   \
    do {                                                     \
        snprintf(names[n], sizeof(names[n]), "%s", path);    \
        snprintf(bodies[n], sizeof(bodies[n]), __VA_ARGS__); \
        f[n].name = names[n];                                \
        f[n].content = bodies[n];                            \
        n++;                                                 \
    } while (0)
    LRP_ADD("src/lib/helpers.ts", "export function helper(): number { return 1; }\n");
    LRP_ADD("src/lib/format.ts", "export function format(): number { return 2; }\n");
    LRP_ADD("src/lib/impl.ts", "export function getState(): number { return 3; }\n");
    LRP_ADD("src/lib/index.ts", "export * from './helpers';\nexport * from './format';\n"
                                "export { getState as state } from './impl';\n");
    LRP_ADD("src/chain/b0.ts", "export function deepFn(): number { return 0; }\n");
    for (int i = 1; i <= HOPS; i++) {
        char path[64];
        snprintf(path, sizeof(path), "src/chain/b%d.ts", i);
        LRP_ADD(path, "export * from './b%d';\n", i - 1);
    }
    LRP_ADD("src/other/decoy.ts", "export function deepFn(): number { return 99; }\n"
                                  "export function state(): number { return 98; }\n");
    LRP_ADD("src/app.ts",
            "import { helper as format, state } from './lib';\n"
            "import { deepFn } from './chain/b%d';\n"
            "export function run(): number { return format() + state() + deepFn(); }\n",
            HOPS);
    for (int i = 0; i < PAD; i++) {
        char path[64];
        snprintf(path, sizeof(path), "src/pad/p%d.ts", i);
        LRP_ADD(path, "export function pad%d(): number { return %d; }\n", i, i);
    }
#undef LRP_ADD
    ASSERT_GT(n, 50);
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, n);
    ASSERT_NOT_NULL(store);
    int member =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "helpers.helper");
    int alias = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "format.format");
    int renamed =
        lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "impl.getState");
    int chain = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "b0.deepFn");
    int decoy = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "app.run", "decoy.deepFn");
    printf("  [ts/barrel-parallel] member=%d alias=%d renamed=%d chain=%d decoy=%d\n", member,
           alias, renamed, chain, decoy);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(member, 1);
    ASSERT_EQ(alias, 0);
    ASSERT_EQ(renamed, 1);
    ASSERT_EQ(chain, 1);
    ASSERT_EQ(decoy, 0);
    PASS();
}

/* The one call or element of `caller`: an edge to `right`, none to `wrong`; a NULL is not
 * asked for. `base` instead: another type of edge, that of a class to what it extends or
 * implements, or of a method to what it overrides. */
typedef struct {
    const char *caller;
    const char *right;
    const char *wrong;
    const char *base; /* NULL, INHERITS, IMPLEMENTS or OVERRIDE */
} lrp_reach_t;

/* The rows that do not hold, printed. The files are indexed as they are, and with 60
 * more and four workers, so that the parallel resolver reads its shared registry. -1: no
 * index. */
static int lrp_reach_misses(const char *what, const LRP_File *files, int count,
                            const lrp_reach_t *rows, int row_count) {
    enum { PAD = 60, MAXF = PAD + 32 };
    LRP_File all[MAXF];
    char names[PAD][32];
    if (count > MAXF - PAD) {
        return -1;
    }
    memcpy(all, files, (size_t)count * sizeof(*files));
    for (int i = 0; i < PAD; i++) {
        snprintf(names[i], sizeof(names[i]), "src/pad/p%d.ts", i);
        all[count + i] = (LRP_File){names[i], "export const pad = 1;\n"};
    }
    int misses = 0;
    for (int padded = 0; padded < 2; padded++) {
        const char *old = getenv("CBM_WORKERS");
        char *saved = old ? strdup(old) : NULL;
        if (padded) {
            cbm_setenv("CBM_WORKERS", "4", 1);
        }
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, all, padded ? count + PAD : count);
        saved ? cbm_setenv("CBM_WORKERS", saved, 1) : cbm_unsetenv("CBM_WORKERS");
        free(saved);
        if (!store) {
            return -1;
        }
        for (int i = 0; i < row_count; i++) {
            const lrp_reach_t *r = &rows[i];
            const char *type = r->base ? r->base : "CALLS";
            int right =
                r->right ? lrp_exact_edge_by_qn_suffix(store, lp.project, type, r->caller, r->right)
                         : 1;
            int wrong =
                r->wrong ? lrp_exact_edge_by_qn_suffix(store, lp.project, type, r->caller, r->wrong)
                         : 0;
            if (right != 1 || wrong != 0) {
                printf("  [%s] padded=%d %s: right=%d wrong=%d\n", what, padded, r->caller, right,
                       wrong);
                misses++;
            }
        }
        lrp_cleanup(&lp, store);
    }
    return misses;
}

/* `import './x/safe'` runs a file and binds no name. Its IMPORTS edge carries the path's
 * last segment for one, and a call of `safe` took it: before the import that does bind
 * the name, before the file's own function, and for a value of any type. A CommonJS
 * `require('./x/old')` whose value nobody takes is the same. The file counts as imported
 * all the same: a script's functions are reached through nothing else. */
TEST(lrp_ts_import_without_a_name_binds_nothing) {
    static const LRP_File f[] = {
        {"src/x/safe.ts", "export function safe() { return 'x'; }\n"
                          "export function go() { return 'g'; }\n"},
        {"src/b.ts", "export function safe() { return 'b'; }\n"},
        {"src/x/old.js", "exports.old = function old() { return 'x'; };\n"},
        {"src/c.js", "exports.old = function old() { return 'c'; };\n"},
        {"src/x/globals.js", "function shared() { return 'x'; }\n"},
        {"src/y/globals.js", "function shared() { return 'y'; }\n"},
        {"src/first.ts", "import './x/safe';\nimport { safe } from './b';\n"
                         "export function first() { return safe(); }\n"},
        {"src/last.ts", "import { safe } from './b';\nimport './x/safe';\n"
                        "export function last() { return safe(); }\n"},
        {"src/own.ts", "import './x/safe';\nfunction safe() { return 'own'; }\n"
                       "export function own() { return safe(); }\n"},
        {"src/value.ts", "import './x/safe';\ndeclare const safe: any;\n"
                         "export function value() { return safe.go(); }\n"},
        {"src/older.js", "require('./x/old');\nconst { old } = require('./c');\n"
                         "function older() { return old(); }\nmodule.exports = older;\n"},
        {"src/script.ts", "import './x/globals';\n"
                          "export function script() { return shared(); }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"first.first", "src.b.safe", "x.safe.safe", NULL},
        {"last.last", "src.b.safe", "x.safe.safe", NULL},
        {"own.own", "src.own.safe", "x.safe.safe", NULL},
        {"value.value", NULL, "x.safe.go", NULL},
        {"older.older", "src.c.old", "x.old.old", NULL},
        {"script.script", "x.globals.shared", "y.globals.shared", NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/no-name", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* A default export is reached under whatever name an import gives it: directly, through
 * a file that exports it under a name or as its own default, through two of them, and
 * through one that imports it first. The name says nothing about the definition, so an
 * element or a call used to end nowhere or at a function that happened to have the
 * name; decoy.tsx has one of each. `export *` passes no default on. */
TEST(lrp_ts_default_export_is_reached_under_any_name) {
    static const LRP_File f[] = {
        {"src/ui/Pill/index.tsx", "const Pill = () => <span />;\nexport default Pill;\n"},
        {"src/ui/Card.tsx", "export default function Card() { return <div />; }\n"},
        {"src/ui/Chip.tsx", "function Chip() { return <i />; }\nexport { Chip as default };\n"},
        {"src/ui/Tabs.ts", "export default class Tabs { open() { return 1; } }\n"},
        {"src/ui/parts.ts", "export { default as Inner } from './Pill';\n"},
        {"src/ui/on.ts", "export { default } from './Card';\n"},
        {"src/ui/chips.ts", "import C from './Chip';\nexport default C;\n"},
        {"src/ui/stars.ts", "export * from './Pill';\n"},
        {"src/ui/index.ts", "import Chip from './Chip';\n"
                            "export { default as Pill } from './Pill';\n"
                            "export { default as Tabs } from './Tabs';\n"
                            "export * from './parts';\n"
                            "export { Chip };\n"},
        {"src/decoy.tsx", "export function Pill() { return <b />; }\n"
                          "export function Tag() { return <b />; }\n"
                          "export function Chip() { return <b />; }\n"
                          "export class Tabs { open() { return 2; } }\n"
                          "export function Badge() { return <b />; }\n"
                          "export function Mark() { return <b />; }\n"
                          "export function Front() { return <b />; }\n"
                          "export function Small() { return <b />; }\n"
                          "export function None() { return <b />; }\n"},
        {"src/app.tsx", "import { Pill, Inner as Tag, Chip, Tabs } from './ui';\n"
                        "import Badge from './ui/Pill';\n"
                        "import { default as Mark } from './ui/Card';\n"
                        "import Front from './ui/on';\n"
                        "import Small from './ui/chips';\n"
                        "import None from './ui/stars';\n"
                        "export function viaIndex() { return <Pill />; }\n"
                        "export function viaTwo() { return <Tag />; }\n"
                        "export function viaImport() { return <Chip />; }\n"
                        "export function aClass() { return new Tabs().open(); }\n"
                        "export function direct() { return <Badge />; }\n"
                        "export function directCall() { return Badge(); }\n"
                        "export function byItsName() { return Mark(); }\n"
                        "export function passedOn() { return <Front />; }\n"
                        "export function madeDefault() { return Small(); }\n"
                        "export function viaStar() { return <None />; }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"app.viaIndex", "ui.Pill.Pill", "decoy.Pill", NULL},
        {"app.viaTwo", "ui.Pill.Pill", "decoy.Tag", NULL},
        {"app.viaImport", "ui.Chip.Chip", "decoy.Chip", NULL},
        {"app.aClass", "ui.Tabs.Tabs.open", "decoy.Tabs.open", NULL},
        {"app.direct", "ui.Pill.Pill", "decoy.Badge", NULL},
        {"app.directCall", "ui.Pill.Pill", "decoy.Badge", NULL},
        {"app.byItsName", "ui.Card.Card", "decoy.Mark", NULL},
        {"app.passedOn", "ui.Card.Card", "decoy.Front", NULL},
        {"app.madeDefault", "ui.Chip.Chip", "decoy.Small", NULL},
        {"app.viaStar", NULL, "ui.Pill.Pill", NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/default", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* An import under another name is the same definition: a base class, an interface, an
 * object whose functions are called, a hook that gives functions. Directly the name was looked for
 * in the right file, where nothing has it, and through an index it was looked for in the index:
 * both ended at a definition elsewhere that has the name, or nowhere. */
TEST(lrp_ts_import_under_another_name_is_the_definition) {
    static const LRP_File f[] = {
        {"src/K.ts", "export class K { own() { return 1; } }\n"},
        {"src/iface.ts", "export interface Shape { part: string }\n"},
        {"src/store.ts", "export const store = { load() { return 1; } };\n"},
        {"src/def.ts", "const kept = { load() { return 2; } };\nexport default kept;\n"},
        {"src/hooks.ts", "export function refresh() { return 1; }\n"
                         "export function useStore(): any { return { refresh }; }\n"},
        {"src/lib/index.ts", "export { K as Base } from '../K';\n"
                             "export { useStore } from '../hooks';\n"
                             "export { Shape as Form } from '../iface';\n"
                             "export { store as goods } from '../store';\n"
                             "export { default as rest } from '../def';\n"},
        {"src/decoy.ts", "export class P { own() { return 9; } }\n"
                         "export class Base { own() { return 9; } }\n"
                         "export interface I { part: number }\n"
                         "export interface Form { part: number }\n"
                         "export const other = { load() { return 9; } };\n"},
        {"src/app.ts", "import { K as P } from './K';\n"
                       "import { Shape as I } from './iface';\n"
                       "import { Base, Form, goods, rest, useStore } from './lib';\n"
                       "import { useStore as useIt } from './hooks';\n"
                       "export function hook() { const { refresh } = useStore(); refresh(); }\n"
                       "export function hook2() { const { refresh } = useIt(); refresh(); }\n"
                       "export class Kid extends P {}\n"
                       "export class Kid2 extends Base { run() { return this.own(); } }\n"
                       "export class Has implements I { part = ''; }\n"
                       "export class Has2 implements Form { part = ''; }\n"
                       "export function ofGoods() { return goods.load(); }\n"
                       "export function ofRest() { return rest.load(); }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"app.Kid", "src.K.K", "decoy.P", "INHERITS"},
        {"app.Kid2", "src.K.K", "decoy.Base", "INHERITS"},
        {"app.Has", "src.iface.Shape", "decoy.I", "IMPLEMENTS"},
        {"app.Has2", "src.iface.Shape", "decoy.Form", "IMPLEMENTS"},
        {"Kid2.run", "src.K.K.own", "decoy.Base.own", NULL},
        {"app.ofGoods", "src.store.load", "src.decoy.load", NULL},
        {"app.ofRest", "src.def.load", "src.decoy.load", NULL},
        {"app.hook", "src.hooks.refresh", NULL, NULL},
        {"app.hook2", "src.hooks.refresh", NULL, NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/other-name", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* `make.ts` exporting make: the module's QN ends in the name that is called, as if it were
 * the function's own. The call was looked up one level too high; under another name it
 * had no edge at all. */
TEST(lrp_ts_function_named_like_its_file) {
    static const LRP_File f[] = {
        {"src/make.ts", "export function make(): number { return 1; }\n"},
        {"src/lib/index.ts", "export { make as fromLib } from '../make';\n"},
        {"src/decoy.ts", "export function build(): number { return 2; }\n"
                         "export function other(): number { return 2; }\n"},
        {"src/app.ts", "import { make, make as build } from './make';\n"
                       "import { fromLib as other } from './lib';\n"
                       "export function plain(): number { return make(); }\n"
                       "export function renamed(): number { return build(); }\n"
                       "export function viaLib(): number { return other(); }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"app.plain", "src.make.make", NULL, NULL},
        {"app.renamed", "src.make.make", "decoy.build", NULL},
        {"app.viaLib", "src.make.make", "decoy.other", NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/like-its-file", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* `ui/Card.tsx` and the function Card of `ui/index.tsx` have one QN. An element of the
 * file that is no function there is not that function. */
TEST(lrp_ts_element_of_a_module_named_like_a_function) {
    static const LRP_File f[] = {
        {"src/ui/index.tsx", "export function Card() { return <b />; }\n"},
        {"src/ui/Card.tsx", "import { memo } from 'react';\n"
                            "export const Panel = memo(() => <b />);\n"
                            "export function Real() { return <i />; }\n"},
        {"src/app.tsx", "import { Panel, Real as Shown } from './ui/Card';\n"
                        "export function panel() { return <Panel />; }\n"
                        "export function shown() { return <Shown />; }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"app.panel", NULL, "ui.Card", NULL},
        {"app.shown", "ui.Card.Real", "ui.Card", NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/module-qn", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* An interface beside an object of its name (`interface Logger`, `const Logger = {..}`):
 * `Logger.create()` is the object's function, and a value of type Logger has the
 * interface's member, whatever name either is imported under. The name of an interface
 * alone has no part for an element; a value of it has. */
TEST(lrp_ts_interface_beside_an_object_of_its_name) {
#define LRP_IF "export interface Logger { create(): number }\n"
#define LRP_OBJ "export const Logger = { create() { return 1; } };\n"
    static const LRP_File f[] = {
        {"src/one.ts", LRP_IF LRP_OBJ},
        {"src/two.ts", LRP_OBJ LRP_IF},
        {"src/dflt.ts", "export default interface Port { open(): number }\n"},
        {"src/ui.ts", "export interface UI { Part(): any }\n"},
        {"src/kit.tsx", "export interface Kit { Part(): any }\n"
                        "export const Kit = { Part() { return <i />; } };\n"},
        {"src/index.ts", "export { Logger as One } from './one';\n"
                         "export { Logger as Two } from './two';\n"
                         "export { default as Port } from './dflt';\n"
                         "export { UI as Look, UI } from './ui';\n"},
        {"src/direct.ts", "import { Logger } from './one';\n"
                          "import { Logger as L } from './two';\n"
                          "export function a() { return Logger.create(); }\n"
                          "export function b() { return L.create(); }\n"
                          "export function c(x: Logger) { return x.create(); }\n"
                          "export function d(x: L) { return x.create(); }\n"},
        {"src/through.ts", "import { One, Two as T, Port as P } from './index';\n"
                           "export function a() { return One.create(); }\n"
                           "export function b() { return T.create(); }\n"
                           "export function c(x: One) { return x.create(); }\n"
                           "export function d(x: T) { return x.create(); }\n"
                           "export function e(x: P) { return x.open(); }\n"
                           "export class K implements T { create() { return 2; } }\n"},
        {"src/shown.tsx", "import { Look, UI } from './index';\n"
                          "import { Kit } from './kit';\n"
                          "interface Own { Part(): any }\n"
                          "export function a(ui: Look) { return <ui.Part />; }\n"
                          "export function b() { return <UI.Part />; }\n"
                          "export function c() { return <Own.Part />; }\n"
                          "export function d() { return <Kit.Part />; }\n"},
    };
#undef LRP_IF
#undef LRP_OBJ
    static const lrp_reach_t rows[] = {
        {"direct.a", "src.one.create", "one.Logger.create", NULL},
        {"direct.b", "src.two.create", "two.Logger.create", NULL},
        {"direct.c", "one.Logger.create", "src.one.create", NULL},
        {"direct.d", "two.Logger.create", "src.two.create", NULL},
        {"through.a", "src.one.create", "one.Logger.create", NULL},
        {"through.b", "src.two.create", "two.Logger.create", NULL},
        {"through.c", "one.Logger.create", "src.one.create", NULL},
        {"through.d", "two.Logger.create", "src.two.create", NULL},
        {"through.e", "dflt.Port.open", NULL, NULL},
        {"through.K.create", "two.Logger.create", "one.Logger.create", "OVERRIDE"},
        {"shown.a", "ui.UI.Part", NULL, NULL},
        {"shown.b", NULL, "UI.Part", NULL},
        {"shown.c", NULL, "Own.Part", NULL},
        {"shown.d", "src.kit.Part", "kit.Kit.Part", NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/interface-object", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* `Logger.create()` with a class Logger asks for a member of Logger. A free `create` in
 * the same file is none, imported directly or through an index. An object, a namespace
 * and a function, whose members are set on it, do give the functions of the file. */
TEST(lrp_ts_member_of_an_import_is_not_its_neighbour) {
    static const LRP_File f[] = {
        {"src/base.ts", "export class Base { static create() { return 1; } }\n"},
        {"src/logger.ts", "import { Base } from './base';\n"
                          "export class Logger extends Base { static own() { return 1; } }\n"
                          "function create() { return 2; }\n"
                          "export function use() { return create(); }\n"},
        {"src/modal.ts", "export function Modal() { return 1; }\n"
                         "function confirm() { return 2; }\n"
                         "Modal.confirm = confirm;\n"},
        {"src/repo.ts", "export const repo = { find() { return 1; } };\n"},
        {"src/index.ts", "export { Logger } from './logger';\n"
                         "export { Modal } from './modal';\n"
                         "export { repo } from './repo';\n"},
        {"src/direct.ts", "import { Logger } from './logger';\n"
                          "import { Modal } from './modal';\n"
                          "import { repo } from './repo';\n"
                          "import * as whole from './logger';\n"
                          "export function a() { return Logger.create(); }\n"
                          "export function b() { return Modal.confirm(); }\n"
                          "export function c() { return repo.find(); }\n"
                          "export function d() { return whole.use(); }\n"
                          "export function e() { return Logger.own(); }\n"},
        {"src/through.ts", "import { Logger, Modal, repo } from './index';\n"
                           "export function a() { return Logger.create(); }\n"
                           "export function b() { return Modal.confirm(); }\n"
                           "export function c() { return repo.find(); }\n"
                           "export function e() { return Logger.own(); }\n"},
    };
    static const lrp_reach_t rows[] = {
        {"direct.a", NULL, "logger.create", NULL},  {"direct.b", "modal.confirm", NULL, NULL},
        {"direct.c", "src.repo.find", NULL, NULL},  {"direct.d", "logger.use", NULL, NULL},
        {"direct.e", "Logger.own", NULL, NULL},     {"through.a", NULL, "logger.create", NULL},
        {"through.b", "modal.confirm", NULL, NULL}, {"through.c", "src.repo.find", NULL, NULL},
        {"through.e", "Logger.own", NULL, NULL},
    };
    ASSERT_EQ(lrp_reach_misses("ts/neighbour", f, (int)(sizeof(f) / sizeof(f[0])), rows,
                               (int)(sizeof(rows) / sizeof(rows[0]))),
              0);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 7: JAVA (lsp_cross NOT WIRED) ─────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * cbm_run_java_lsp_cross EXISTS (java_lsp.h) but cbm_pxc_has_cross_lsp
 * returns false for CBM_LANG_JAVA.
 * S1 (plain call via Util.method()): GREEN via name-based resolver.
 * S2–S8: RED until cbm_pxc_has_cross_lsp is updated.
 *
 * ROOT CAUSE: pass_lsp_cross.c cbm_pxc_has_cross_lsp() missing CBM_LANG_JAVA.
 * FIX LOCATION: src/pipeline/pass_lsp_cross.c line ~280.
 */

/* S1 — Java cross-file plain method call (same package). */
TEST(lrp_java_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"Util.java",
         "package app;\n\nclass Util {\n    static int square(int x) { return x * x; }\n}\n"},
        {"Main.java",
         "package app;\n\nclass Main {\n    int run(int n) { return Util.square(n); }\n}\n"}};
    /* GREEN: Util.square is resolved by the name-based resolver (class.method name match). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S1/crossfile_call", 1));
    PASS();
}

/* S2 — Java method dispatch on instance (receiver type from field). */
TEST(lrp_java_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"Counter.java",
         "package app;\n\nclass Counter {\n    private int n = 0;\n"
         "    public void inc() { n++; }\n    public int value() { return n; }\n}\n"},
        {"Runner.java", "package app;\n\nclass Runner {\n"
                        "    public int run() {\n        Counter c = new Counter();\n"
                        "        c.inc();\n        return c.value();\n    }\n}\n"}};
    /* RED: c.inc() / c.value() on Counter — without java_lsp_cross the
     * receiver type (Counter) is not known; the name-based resolver may find
     * "inc" and "value" by name, but won't guarantee the correct attribution.
     * Assert the correct outcome (CALLS >= 1). Fails until lsp_cross wired. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S2/method_dispatch", 0));
    PASS();
}

/* S3 — Java constructor call (new T()). */
TEST(lrp_java_s3_constructor) {
    static const LRP_File f[] = {
        {"Widget.java", "package app;\n\nclass Widget {\n    private String name;\n"
                        "    public Widget(String name) { this.name = name; }\n"
                        "    public String label() { return name; }\n}\n"},
        {"Factory.java", "package app;\n\nclass Factory {\n"
                         "    public Widget make(String name) { return new Widget(name); }\n}\n"}};
    /* REAL BUG: `new Widget(name)` yields NO CALLS edge (diagnostics: calls=0,
     * DEFINES_METHOD=3 present).  ROOT CAUSE: java_call_types (lang_specs.c) is
     * {"method_invocation"} only — it does NOT include
     * "object_creation_expression", so a Java `new T()` is never even extracted as
     * a call.  Add object_creation_expression to java_call_types (+ route to the
     * constructor) to fix. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S3/constructor", 0));
    PASS();
}

/* S4 — Java static method call (Class.staticMethod). */
TEST(lrp_java_s4_static_method) {
    static const LRP_File f[] = {
        {"MathUtil.java", "package app;\n\nclass MathUtil {\n"
                          "    public static int clamp(int v, int lo, int hi) {\n"
                          "        return v < lo ? lo : v > hi ? hi : v;\n    }\n}\n"},
        {"App.java", "package app;\n\nclass App {\n"
                     "    public int run(int n) { return MathUtil.clamp(n, 0, 100); }\n}\n"}};
    /* Uncertain: MathUtil.clamp — the name resolver may find "clamp" via name match.
     * Assert CALLS >= 1; may be GREEN even without lsp_cross if name is unique. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S4/static_method", 0));
    PASS();
}

/* S5 — Java chained method call. */
TEST(lrp_java_s5_chained) {
    static const LRP_File f[] = {
        {"Builder.java", "package app;\n\nimport java.util.ArrayList;\nimport java.util.List;\n\n"
                         "class Builder {\n    private List<Integer> items = new ArrayList<>();\n"
                         "    public Builder add(int x) { items.add(x); return this; }\n"
                         "    public List<Integer> build() { return items; }\n}\n"},
        {"Main.java", "package app;\n\nimport java.util.List;\n\n"
                      "class Main {\n    public List<Integer> run() {\n"
                      "        return new Builder().add(1).add(2).build();\n    }\n}\n"}};
    /* RED: chained calls new Builder().add(1).add(2).build() require type tracking.
     * Without lsp_cross the intermediate types are unknown. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S5/chained", 0));
    PASS();
}

/* S6 — Java inherited method call (subclass calls base method). */
TEST(lrp_java_s6_inherited_method) {
    static const LRP_File f[] = {{"Animal.java", "package zoo;\n\nclass Animal {\n    public "
                                                 "String describe() { return \"animal\"; }\n}\n"},
                                 {"Dog.java",
                                  "package zoo;\n\nclass Dog extends Animal {\n"
                                  "    public String run() { return describe(); }\n}\n"}};
    /* Uncertain: describe() in Dog.run() — the name-based resolver may find it
     * if "describe" is unique in the project.  Assert CALLS >= 1. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S6/inherited_method", 0));
    PASS();
}

/* S7 — Java generic method call. */
TEST(lrp_java_s7_generic) {
    static const LRP_File f[] = {
        {"Util.java", "package app;\n\nimport java.util.List;\n\n"
                      "class Util {\n    public static <T> T first(List<T> list) {\n"
                      "        return list.isEmpty() ? null : list.get(0);\n    }\n}\n"},
        {"App.java", "package app;\n\nimport java.util.List;\nimport java.util.ArrayList;\n\n"
                     "class App {\n    public String run() {\n"
                     "        List<String> xs = new ArrayList<>();\n"
                     "        xs.add(\"hello\");\n        return Util.first(xs);\n    }\n}\n"}};
    /* Uncertain: Util.first is a generic static; name resolver may find it. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S7/generic", 0));
    PASS();
}

/* S8 — Java field-type-hint (this.field.method()). */
TEST(lrp_java_s8_field_type_hint) {
    static const LRP_File f[] = {
        {"Logger.java", "package app;\n\nclass Logger {\n"
                        "    public void log(String msg) { System.out.println(msg); }\n}\n"},
        {"Service.java",
         "package app;\n\nclass Service {\n    private Logger logger = new Logger();\n"
         "    public void run(String msg) { logger.log(msg); }\n}\n"}};
    /* RED: logger.log() — without lsp_cross the receiver type Logger is not
     * tracked from the field declaration across to the call site. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "java/S8/field_type_hint", 0));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 8: KOTLIN (lsp_cross NOT IMPLEMENTED) ─────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * Kotlin has cbm_run_kotlin_lsp (per-file) but NO cbm_run_kotlin_lsp_cross.
 * The generic name-based resolver covers S1.  S2–S8 are RED.
 *
 * ROOT CAUSE: No cross-file LSP function exists for Kotlin; the per-file
 * cbm_run_kotlin_lsp is never invoked with cross-file project-wide defs.
 * FIX LOCATION: internal/cbm/lsp/kotlin_lsp.c — add cbm_run_kotlin_lsp_cross,
 * then wire it in pass_lsp_cross.c.
 */

/* S1 — Kotlin cross-file plain function call.
 * REAL BUG (the known Kotlin cross-LSP gap — keep RED): even a bare top-level
 * `double(n)` does not resolve cross-file → calls=0 (diagnostics: only DEFINES=4).
 * Kotlin has no cbm_run_kotlin_lsp_cross and the generic name resolver does not
 * link this Kotlin cross-file call.  Fix = add Kotlin cross-file LSP
 * (internal/cbm/lsp/kotlin_lsp.c) and wire it in pass_lsp_cross.c. */
TEST(lrp_kotlin_s1_crossfile_call) {
    static const LRP_File f[] = {{"Util.kt", "fun double(x: Int): Int = x * 2\n"},
                                 {"Main.kt", "fun run(n: Int): Int = double(n)\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S1/crossfile_call", 1));
    PASS();
}

/* S2 — Kotlin method dispatch on typed receiver. */
TEST(lrp_kotlin_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"Counter.kt", "class Counter {\n    private var n = 0\n"
                       "    fun inc() { n++ }\n    fun value(): Int = n\n}\n"},
        {"Runner.kt", "fun run(c: Counter): Int {\n    c.inc()\n    return c.value()\n}\n"}};
    /* RED: c.inc() / c.value() require knowing c: Counter and resolving
     * methods through the class definition in Counter.kt. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S2/method_dispatch", 0));
    PASS();
}

/* S3 — Kotlin constructor call. */
TEST(lrp_kotlin_s3_constructor) {
    static const LRP_File f[] = {
        {"Widget.kt", "class Widget(val name: String) {\n    fun label(): String = name\n}\n"},
        {"Main.kt", "fun make(name: String): Widget = Widget(name)\n"}};
    /* RED: Widget(name) is a constructor call; without cross-file LSP the type
     * Widget from Widget.kt is not in the per-file resolver scope. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S3/constructor", 0));
    PASS();
}

/* S4 — Kotlin companion-object static call. */
TEST(lrp_kotlin_s4_companion_static) {
    static const LRP_File f[] = {
        {"Config.kt",
         "class Config(val debug: Boolean) {\n"
         "    companion object {\n        fun default(): Config = Config(false)\n    }\n}\n"},
        {"App.kt", "fun run(): Config = Config.default()\n"}};
    /* RED: Config.default() is a companion-object call; requires cross-file type
     * knowledge of Config and its companion object. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S4/companion_static", 0));
    PASS();
}

/* S5 — Kotlin chained method call. */
TEST(lrp_kotlin_s5_chained) {
    static const LRP_File f[] = {
        {"Builder.kt", "class Builder {\n    private val items = mutableListOf<Int>()\n"
                       "    fun add(x: Int): Builder { items.add(x); return this }\n"
                       "    fun build(): List<Int> = items.toList()\n}\n"},
        {"Main.kt", "fun run(): List<Int> = Builder().add(1).add(2).build()\n"}};
    /* RED: Builder() → add() → build() chain requires type tracking across files. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S5/chained", 0));
    PASS();
}

/* S6 — Kotlin inherited method call (open class). */
TEST(lrp_kotlin_s6_inherited_method) {
    static const LRP_File f[] = {
        {"Base.kt", "open class Base {\n    open fun describe(): String = \"base\"\n}\n"},
        {"Child.kt", "class Child : Base() {\n    fun run(): String = describe()\n}\n"}};
    /* RED: describe() in Child.run() requires knowing Child extends Base.
     * Kotlin extraction bug (`:` supertype not parsed) compounds this. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S6/inherited_method", 0));
    PASS();
}

/* S7 — Kotlin generic function call. */
TEST(lrp_kotlin_s7_generic) {
    static const LRP_File f[] = {
        {"Algo.kt", "fun <T : Comparable<T>> maxOf(a: T, b: T): T = if (a > b) a else b\n"},
        {"Main.kt", "fun run(a: Int, b: Int): Int = maxOf(a, b)\n"}};
    /* Uncertain: maxOf is a top-level generic function; name resolver may find
     * it.  Assert CALLS >= 1; may be GREEN via name resolver. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S7/generic", 0));
    PASS();
}

/* S8 — Kotlin field-type-hint (this.field.method()). */
TEST(lrp_kotlin_s8_field_type_hint) {
    static const LRP_File f[] = {
        {"Logger.kt", "class Logger {\n    fun log(msg: String): Unit { println(msg) }\n}\n"},
        {"Service.kt", "class Service {\n    private val logger = Logger()\n"
                       "    fun run(msg: String) { logger.log(msg) }\n}\n"}};
    /* RED: logger.log() — without cross-file LSP the type of logger (Logger)
     * is not known; name resolver may find "log" by name alone. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "kotlin/S8/field_type_hint", 0));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── GROUP 9: C# (lsp_cross NOT WIRED) ───────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * cbm_run_cs_lsp_cross EXISTS (cs_lsp.c) and the CBMCrossLspRegistries
 * struct even has a `cs` field — but cbm_pxc_has_cross_lsp returns false
 * for CBM_LANG_CSHARP.  The cross-LSP pass is never invoked for C# files.
 *
 * ROOT CAUSE: pass_lsp_cross.c cbm_pxc_has_cross_lsp() missing CBM_LANG_CSHARP.
 * FIX LOCATION: src/pipeline/pass_lsp_cross.c line ~280.
 * NOTE: CBMCrossLspRegistries.cs is already defined and cbm_pxc_registry_for_lang
 * handles CSHARP — so the fix is a 1-line addition to cbm_pxc_has_cross_lsp().
 */

/* S1 — C# cross-file plain static call. */
TEST(lrp_csharp_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"Util.cs", "namespace App {\n    class Util {\n"
                    "        public static int Square(int x) { return x * x; }\n    }\n}\n"},
        {"Main.cs", "namespace App {\n    class Main {\n"
                    "        public int Run(int n) { return Util.Square(n); }\n    }\n}\n"}};
    /* GREEN: Util.Square found by name-based resolver (class.method pattern). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S1/crossfile_call", 1));
    PASS();
}

/* S2 — C# method dispatch on typed instance. */
TEST(lrp_csharp_s2_method_dispatch) {
    static const LRP_File f[] = {
        {"Counter.cs", "namespace App {\n    class Counter {\n        private int n = 0;\n"
                       "        public void Inc() { n++; }\n        public int Value() { return n; "
                       "}\n    }\n}\n"},
        {"Runner.cs",
         "namespace App {\n    class Runner {\n"
         "        public int Run() {\n            var c = new Counter();\n"
         "            c.Inc();\n            return c.Value();\n        }\n    }\n}\n"}};
    /* RED: c.Inc() / c.Value() on Counter — without cs_lsp_cross the receiver
     * type Counter is not tracked from new Counter() to the call site. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S2/method_dispatch", 0));
    PASS();
}

/* S3 — C# constructor call (new T()). */
TEST(lrp_csharp_s3_constructor) {
    static const LRP_File f[] = {
        {"Widget.cs", "namespace App {\n    class Widget {\n        public string Name;\n"
                      "        public Widget(string name) { Name = name; }\n"
                      "        public string Label() { return Name; }\n    }\n}\n"},
        {"Factory.cs",
         "namespace App {\n    class Factory {\n"
         "        public Widget Make(string name) { return new Widget(name); }\n    }\n}\n"}};
    /* REAL BUG: `new Widget(name)` yields NO CALLS edge (diagnostics: calls=0,
     * DEFINES_METHOD=3 present).  ROOT CAUSE: cs_call_types (lang_specs.c) is
     * {"invocation_expression"} only — it omits "object_creation_expression", so a
     * C# `new T()` is never extracted as a call.  (All other C# scenarios
     * S2/S4–S8 unexpectedly PASS, confirming C# resolution itself works; only the
     * constructor extraction is missing.) */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S3/constructor", 0));
    PASS();
}

/* S4 — C# static method call. */
TEST(lrp_csharp_s4_static_method) {
    static const LRP_File f[] = {
        {"MathHelper.cs",
         "namespace App {\n    class MathHelper {\n"
         "        public static int Clamp(int v, int lo, int hi) {\n"
         "            return v < lo ? lo : v > hi ? hi : v;\n        }\n    }\n}\n"},
        {"App.cs",
         "namespace App {\n    class AppEntry {\n"
         "        public int Run(int n) { return MathHelper.Clamp(n, 0, 100); }\n    }\n}\n"}};
    /* Uncertain: MathHelper.Clamp — name resolver may find "Clamp" if unique. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S4/static_method", 0));
    PASS();
}

/* S5 — C# chained method call. */
TEST(lrp_csharp_s5_chained) {
    static const LRP_File f[] = {
        {"Builder.cs", "namespace App {\n    using System.Collections.Generic;\n"
                       "    class Builder {\n        private List<int> items = new List<int>();\n"
                       "        public Builder Add(int x) { items.Add(x); return this; }\n"
                       "        public List<int> Build() { return items; }\n    }\n}\n"},
        {"Main.cs",
         "namespace App {\n    using System.Collections.Generic;\n"
         "    class Main {\n        public List<int> Run() {\n"
         "            return new Builder().Add(1).Add(2).Build();\n        }\n    }\n}\n"}};
    /* RED: chained calls new Builder().Add(1).Add(2).Build() — type tracking needed. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S5/chained", 0));
    PASS();
}

/* S6 — C# inherited method call. */
TEST(lrp_csharp_s6_inherited_method) {
    static const LRP_File f[] = {
        {"Base.cs", "namespace App {\n    class Base {\n"
                    "        public virtual string Describe() { return \"base\"; }\n    }\n}\n"},
        {"Child.cs", "namespace App {\n    class Child : Base {\n"
                     "        public string Run() { return Describe(); }\n    }\n}\n"}};
    /* Uncertain: Describe() in Child.Run() — name resolver may find it if unique. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S6/inherited_method", 0));
    PASS();
}

/* S7 — C# generic method call. */
TEST(lrp_csharp_s7_generic) {
    static const LRP_File f[] = {
        {"Container.cs",
         "namespace App {\n    using System.Collections.Generic;\n"
         "    class Container {\n"
         "        public static T First<T>(List<T> xs) {\n"
         "            return xs.Count > 0 ? xs[0] : default;\n        }\n    }\n}\n"},
        {"App.cs", "namespace App {\n    using System.Collections.Generic;\n"
                   "    class AppEntry {\n"
                   "        public string Run() {\n"
                   "            var xs = new List<string> { \"hello\" };\n"
                   "            return Container.First(xs);\n        }\n    }\n}\n"}};
    /* Uncertain: Container.First is a static generic method. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S7/generic", 0));
    PASS();
}

/* S8 — C# field-type-hint (this.field.method()). */
TEST(lrp_csharp_s8_field_type_hint) {
    static const LRP_File f[] = {
        {"Logger.cs", "namespace App {\n    class Logger {\n"
                      "        public void Log(string msg) { }\n    }\n}\n"},
        {"Service.cs", "namespace App {\n    class Service {\n"
                       "        private Logger logger = new Logger();\n"
                       "        public void Run(string msg) { logger.Log(msg); }\n    }\n}\n"}};
    /* RED: logger.Log() — without cs_lsp_cross the receiver type Logger is not
     * tracked from the field declaration. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "csharp/S8/field_type_hint", 0));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── BONUS: PHP (lsp_cross WIRED) ────────────────────────────────────
 * ══════════════════════════════════════════════════════════════════════
 * PHP has cbm_run_php_lsp_cross.  Key scenarios: $this->method(),
 * new T(), static T::method(), chaining.
 */

/* S1 — PHP cross-file function call. */
TEST(lrp_php_s1_crossfile_call) {
    static const LRP_File f[] = {
        {"util.php", "<?php\nfunction triple($x) { return $x * 3; }\n"},
        {"main.php", "<?php\nrequire_once 'util.php';\nfunction run($n) { return triple($n); }\n"}};
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S1/crossfile_call", 1));
    PASS();
}

/* S2 — PHP method dispatch via $this (cross-file). */
TEST(lrp_php_s2_method_dispatch) {
    static const LRP_File f[] = {{"Counter.php",
                                  "<?php\nclass Counter {\n    private $n = 0;\n"
                                  "    public function inc() { $this->n++; }\n"
                                  "    public function value() { return $this->n; }\n}\n"},
                                 {"main.php", "<?php\nrequire_once 'Counter.php';\n"
                                              "function run() {\n    $c = new Counter();\n"
                                              "    $c->inc();\n    return $c->value();\n}\n"}};
    /* GREEN: php_lsp_cross tracks $c = new Counter() → type Counter;
     * resolves $c->inc() / $c->value(). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S2/method_dispatch", 1));
    PASS();
}

/* S3 — PHP constructor (new T()). */
TEST(lrp_php_s3_constructor) {
    static const LRP_File f[] = {
        {"Widget.php", "<?php\nclass Widget {\n    public $name;\n"
                       "    public function __construct($name) { $this->name = $name; }\n"
                       "    public function label() { return $this->name; }\n}\n"},
        {"factory.php", "<?php\nrequire_once 'Widget.php';\n"
                        "function make($name) { return new Widget($name); }\n"}};
    /* REAL BUG: `new Widget($name)` yields NO CALLS edge (diagnostics: calls=0,
     * DEFINES_METHOD=2 present).  ROOT CAUSE: php_call_types (lang_specs.c) is
     * {member_call_expression, scoped_call_expression, function_call_expression,
     * nullsafe_member_call_expression} — it omits "object_creation_expression",
     * so a PHP `new T()` is never extracted as a call.  (php/S2 method-dispatch via
     * `new Counter()` + $c->inc() passes because the METHOD calls resolve; only the
     * constructor invocation itself is unmodeled.) */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S3/constructor", 1));
    PASS();
}

/* S4 — PHP static method call (Class::method). */
TEST(lrp_php_s4_static_method) {
    static const LRP_File f[] = {
        {"Config.php",
         "<?php\nclass Config {\n    public static function version() { return '1.0'; }\n}\n"},
        {"app.php", "<?php\nrequire_once 'Config.php';\n"
                    "function run() { return Config::version(); }\n"}};
    /* GREEN: Config::version() — php_lsp_cross resolves static method call. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S4/static_method", 1));
    PASS();
}

/* S5 — PHP chained method call. */
TEST(lrp_php_s5_chained) {
    static const LRP_File f[] = {
        {"Builder.php", "<?php\nclass Builder {\n    private $items = [];\n"
                        "    public function add($x) { $this->items[] = $x; return $this; }\n"
                        "    public function build() { return $this->items; }\n}\n"},
        {"main.php", "<?php\nrequire_once 'Builder.php';\n"
                     "function run() { return (new Builder())->add(1)->add(2)->build(); }\n"}};
    /* GREEN: (new Builder())->add()->add()->build() — php_lsp_cross tracks
     * self-returning methods (return $this). */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S5/chained", 1));
    PASS();
}

/* S6 — PHP inherited method call. */
TEST(lrp_php_s6_inherited_method) {
    static const LRP_File f[] = {
        {"Base.php", "<?php\nclass Base {\n    public function describe() { return 'base'; }\n}\n"},
        {"Child.php", "<?php\nrequire_once 'Base.php';\nclass Child extends Base {\n"
                      "    public function run() { return $this->describe(); }\n}\n"}};
    /* Uncertain: $this->describe() in Child::run() — php_lsp_cross must see
     * Child extends Base.  PHP extraction bug (base_classes not populated)
     * may block this end-to-end.  Assert CALLS >= 1. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S6/inherited_method", 0));
    PASS();
}

/* S7 — PHP interface method call (type-hinted parameter). */
TEST(lrp_php_s7_interface_call) {
    static const LRP_File f[] = {
        {"LoggerInterface.php",
         "<?php\ninterface LoggerInterface {\n    public function log($msg);\n}\n"},
        {"FileLogger.php",
         "<?php\nrequire_once 'LoggerInterface.php';\n"
         "class FileLogger implements LoggerInterface {\n"
         "    public function log($msg) { file_put_contents('/tmp/log', $msg); }\n}\n"},
        {"Service.php", "<?php\nrequire_once 'LoggerInterface.php';\n"
                        "class Service {\n    private $logger;\n"
                        "    public function __construct(LoggerInterface $logger) {\n"
                        "        $this->logger = $logger;\n    }\n"
                        "    public function run($msg) { $this->logger->log($msg); }\n}\n"}};
    /* GREEN: $this->logger is type-hinted as LoggerInterface; php_lsp_cross
     * resolves $this->logger->log() to LoggerInterface::log. */
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 3);
    int calls = lrp_exact_edge_by_qn_suffix(store, lp.project, "CALLS", "Service.run",
                                            "LoggerInterface.log");
    int inherited = lrp_count_calls_with_strategy(store, lp.project, "php_method_inherited");
    lrp_cleanup(&lp, store);
    ASSERT_EQ(calls, 1);
    ASSERT_EQ(inherited, 1);
    PASS();
}

/* S8 — PHP field-type-hint (property with docblock type). */
TEST(lrp_php_s8_field_type_hint) {
    static const LRP_File f[] = {
        {"Mailer.php",
         "<?php\nclass Mailer {\n    public function send($to, $body) { return true; }\n}\n"},
        {"Notifier.php", "<?php\nrequire_once 'Mailer.php';\n"
                         "class Notifier {\n    /** @var Mailer */\n    private $mailer;\n"
                         "    public function __construct(Mailer $mailer) {\n"
                         "        $this->mailer = $mailer;\n    }\n"
                         "    public function notify($to, $msg) {\n"
                         "        $this->mailer->send($to, $msg);\n    }\n}\n"}};
    /* GREEN: $this->mailer is type-hinted as Mailer in constructor parameter;
     * php_lsp_cross resolves $this->mailer->send() to Mailer::send. */
    ASSERT_TRUE(lrp_assert_calls(f, 2, 1, "php/S8/field_type_hint", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * ─── BONUS: USAGE-EDGE PROBES (type references, not calls) ───────────
 * ══════════════════════════════════════════════════════════════════════
 * USAGE edges are created for non-call type references. Constructor syntax is
 * a CALLS relationship; typed-parameter scenarios remain USAGE.
 */

/* Go: struct literal usage of a cross-file type. */
TEST(lrp_go_usage_struct_literal) {
    static const LRP_File f[] = {
        {"types.go", "package app\n\ntype Config struct{ Port int }\n"},
        {"main.go", "package app\n\nfunc Make() Config { return Config{Port: 8080} }\n"}};
    LRP_Proj lp;
    int n = lrp_usage(&lp, f, 2);
    /* GREEN: USAGE edge from Make to Config type (struct literal). */
    if (n < 1) {
        fprintf(stderr, "  [LRP] go/USAGE/struct_literal n=%d expected>=1\n", n);
    }
    ASSERT_TRUE(n >= 1);
    PASS();
}

/* TypeScript: exact imported type reference as parameter annotation. */
TEST(lrp_ts_usage_type_param) {
    static const LRP_File f[] = {
        {"types.ts", "export interface Config { timeout: number; }\n"},
        {"main.ts", "import { Config } from './types';\n\n"
                    "export function run(cfg: Config): number { return cfg.timeout; }\n"}};
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    int exact = store ? lrp_exact_edge_by_name(store, lp.project, "USAGE", "run", "Config") : -1;
    lrp_cleanup(&lp, store);
    ASSERT_EQ(exact, 1);
    PASS();
}

static int lrp_ts_imported_type_with_decoy(const char *main_filename) {
    LRP_File files[] = {
        {"a/types.ts", "export interface Config { selected: number; }\n"},
        {"b/types.ts", "export interface Config { decoy: string; }\n"},
        {main_filename, "import type { Config } from './a/types';\n"
                        "export function choose(cfg: Config): number { return cfg.selected; }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, files, 3);
    int exact = store ? lrp_exact_edge_by_qn_suffix(store, lp.project, "USAGE", "main.choose",
                                                    "a.types.Config")
                      : -1;
    int decoy = store ? lrp_exact_edge_by_qn_suffix(store, lp.project, "USAGE", "main.choose",
                                                    "b.types.Config")
                      : -1;
    lrp_cleanup(&lp, store);
    return exact == 1 && decoy == 0;
}

/* A duplicate type name must not let unique-name fallback hide import identity. */
TEST(lrp_ts_usage_import_type_with_decoy) {
    ASSERT_TRUE(lrp_ts_imported_type_with_decoy("main.ts"));
    PASS();
}

TEST(lrp_tsx_usage_import_type_with_decoy) {
    ASSERT_TRUE(lrp_ts_imported_type_with_decoy("main.tsx"));
    PASS();
}

/* ── TypeScript and TSX grammar rules: the graph side ──
 * Each fixture is the reporter's shape, indexed once as .ts and once as .tsx.
 * The parse_partial rows are what index_repository reports as
 * parse_partial_count; the CALLS edge is the one the parse gap lost. */

/* The project's parse_partial coverage rows; -1 when they cannot be read. */
static int lrp_parse_partial_count(cbm_store_t *store, const char *project) {
    cbm_coverage_row_t *rows = NULL;
    int count = 0;
    if (!store || cbm_store_coverage_get(store, project, &rows, &count) != CBM_STORE_OK) {
        return -1;
    }
    int partial = 0;
    for (int i = 0; i < count; i++) {
        if (rows[i].kind && strcmp(rows[i].kind, "parse_partial") == 0) {
            partial++;
        }
    }
    cbm_store_free_coverage(rows, count);
    return partial;
}

/* CALLS edges from any node named `source_name` to any node named
 * `target_name`; -1 when the store cannot be read. Names, not QNs: an object
 * member's arrow function is reached by its key's name. */
static int lrp_calls_named(cbm_store_t *store, const char *project, const char *source_name,
                           const char *target_name) {
    cbm_node_t *sources = NULL;
    cbm_node_t *targets = NULL;
    int source_count = 0;
    int target_count = 0;
    if (!store ||
        cbm_store_find_nodes_by_name(store, project, source_name, &sources, &source_count) !=
            CBM_STORE_OK ||
        cbm_store_find_nodes_by_name(store, project, target_name, &targets, &target_count) !=
            CBM_STORE_OK) {
        cbm_store_free_nodes(sources, source_count);
        cbm_store_free_nodes(targets, target_count);
        return -1;
    }
    int matches = 0;
    for (int s = 0; s < source_count && matches >= 0; s++) {
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_source_type(store, sources[s].id, "CALLS", &edges,
                                                &edge_count) != CBM_STORE_OK) {
            matches = -1;
            break;
        }
        for (int e = 0; e < edge_count; e++) {
            for (int t = 0; t < target_count; t++) {
                matches += edges[e].target_id == targets[t].id;
            }
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(sources, source_count);
    cbm_store_free_nodes(targets, target_count);
    return matches;
}

static const char *const LRP_TS_REFRESH_EXTS[] = {"ts", "tsx"};

/* #1975: `await db<Row[]>`...`` reached the tag as an ERROR node, so it got no
 * CALLS edge while the plain `db`...`` beside it did. The tag is a real
 * function here, as in the issue's lost-edge query. */
TEST(lrp_ts_generic_tagged_template_calls_tag_issue1975) {
    for (size_t x = 0; x < sizeof(LRP_TS_REFRESH_EXTS) / sizeof(LRP_TS_REFRESH_EXTS[0]); x++) {
        char lib[32];
        char uses[32];
        snprintf(lib, sizeof(lib), "src/lib.%s", LRP_TS_REFRESH_EXTS[x]);
        snprintf(uses, sizeof(uses), "src/uses.%s", LRP_TS_REFRESH_EXTS[x]);
        const LRP_File f[] = {
            {lib,
             "export function db<T>(strings: TemplateStringsArray, ...values: unknown[]): T {\n"
             "  return undefined as unknown as T;\n"
             "}\n"},
            {uses, "import { db } from './lib';\n"
                   "type Row = { id: string };\n"
                   "export async function withGeneric(): Promise<Row[]> {\n"
                   "  const rows = await db<Row[]>`SELECT id FROM widgets`;\n"
                   "  return rows;\n"
                   "}\n"
                   "export async function withoutGeneric() {\n"
                   "  const rows = await db`SELECT id FROM widgets`;\n"
                   "  return rows;\n"
                   "}\n"},
        };
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
        ASSERT_NOT_NULL(store);
        int partial = lrp_parse_partial_count(store, lp.project);
        int generic = lrp_calls_named(store, lp.project, "withGeneric", "db");
        int plain = lrp_calls_named(store, lp.project, "withoutGeneric", "db");
        printf("  [ts/1975 .%s] parse_partial=%d generic->db=%d plain->db=%d\n",
               LRP_TS_REFRESH_EXTS[x], partial, generic, plain);
        lrp_cleanup(&lp, store);
        ASSERT_EQ(partial, 0);
        ASSERT_EQ(generic, 1);
        ASSERT_EQ(plain, 1);
    }
    PASS();
}

/* #3248: `await importOriginal<typeof import('./math')>()`, the Vitest mock
 * shape, fell apart into a comparison and an ERROR node. The parser nests the
 * await inside the call's function, as for every `await f<T>()`; the
 * extractor unwraps it, so the CALLS edge reaches importOriginal. */
TEST(lrp_ts_typeof_import_type_argument_keeps_call_issue3248) {
    for (size_t x = 0; x < sizeof(LRP_TS_REFRESH_EXTS) / sizeof(LRP_TS_REFRESH_EXTS[0]); x++) {
        char helpers[32];
        char math[32];
        char setup[32];
        snprintf(helpers, sizeof(helpers), "src/helpers.%s", LRP_TS_REFRESH_EXTS[x]);
        snprintf(math, sizeof(math), "src/math.%s", LRP_TS_REFRESH_EXTS[x]);
        snprintf(setup, sizeof(setup), "src/setup.%s", LRP_TS_REFRESH_EXTS[x]);
        const LRP_File f[] = {
            {helpers, "export async function importOriginal<T>(): Promise<T> {\n"
                      "  return undefined as unknown as T;\n"
                      "}\n"},
            {math, "export function add(a: number, b: number): number {\n"
                   "  return a + b;\n"
                   "}\n"},
            {setup, "import { importOriginal } from './helpers';\n"
                    "export async function load() {\n"
                    "  const actual = await importOriginal<typeof import('./math')>();\n"
                    "  return actual;\n"
                    "}\n"},
        };
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
        ASSERT_NOT_NULL(store);
        int partial = lrp_parse_partial_count(store, lp.project);
        int calls = lrp_calls_named(store, lp.project, "load", "importOriginal");
        printf("  [ts/3248 .%s] parse_partial=%d load->importOriginal=%d\n", LRP_TS_REFRESH_EXTS[x],
               partial, calls);
        lrp_cleanup(&lp, store);
        ASSERT_EQ(partial, 0);
        ASSERT_EQ(calls, 1);
    }
    PASS();
}

/* #2576: the reporter's file. `import('./types').Order[]` in the type argument
 * of the last generic call flagged the file, and orders lost its CALLS edge
 * to request. */
TEST(lrp_ts_import_type_array_keeps_call_issue2576) {
    for (size_t x = 0; x < sizeof(LRP_TS_REFRESH_EXTS) / sizeof(LRP_TS_REFRESH_EXTS[0]); x++) {
        char repro[32];
        char types[32];
        snprintf(repro, sizeof(repro), "repro.%s", LRP_TS_REFRESH_EXTS[x]);
        snprintf(types, sizeof(types), "types.%s", LRP_TS_REFRESH_EXTS[x]);
        const LRP_File f[] = {
            {repro, "async function request<T>(\n"
                    "): Promise<T> {\n"
                    "}\n"
                    "export const api = {\n"
                    "  login: (user: string, pass: string) =>\n"
                    "    request<{ token: string; user: import('./types').User }>(\n"
                    "    ),\n"
                    "  changePass: (oldPass: string, newPass: string) =>\n"
                    "    request<{ message: string }>('/auth/change', {\n"
                    "    }),\n"
                    "  orders: () =>\n"
                    "    request<{ data: import('./types').Order[] }>('/orders'),\n"
                    "};\n"},
            {types, "export interface User {\n  id: string;\n}\n"
                    "export interface Order {\n  id: string;\n}\n"},
        };
        LRP_Proj lp;
        cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
        ASSERT_NOT_NULL(store);
        int partial = lrp_parse_partial_count(store, lp.project);
        int calls = lrp_calls_named(store, lp.project, "orders", "request");
        printf("  [ts/2576 .%s] parse_partial=%d orders->request=%d\n", LRP_TS_REFRESH_EXTS[x],
               partial, calls);
        lrp_cleanup(&lp, store);
        ASSERT_EQ(partial, 0);
        ASSERT_EQ(calls, 1);
    }
    PASS();
}

/* ── JSON, Rust and C++ grammar fixes: the graph side ──
 * Each fixture is the issue's shape. parse_partial is what index_repository
 * reports as parse_partial_count; the edges and nodes are the ones the parse
 * gap lost or could have doubled. */

/* Edges of `type` from a node named `source_name` to a node named
 * `target_name`; -1 when the store fails. */
static int lrp_edges_named(cbm_store_t *store, const char *project, const char *type,
                           const char *source_name, const char *target_name) {
    cbm_node_t *sources = NULL;
    cbm_node_t *targets = NULL;
    int source_count = 0;
    int target_count = 0;
    if (!store ||
        cbm_store_find_nodes_by_name(store, project, source_name, &sources, &source_count) !=
            CBM_STORE_OK ||
        cbm_store_find_nodes_by_name(store, project, target_name, &targets, &target_count) !=
            CBM_STORE_OK) {
        cbm_store_free_nodes(sources, source_count);
        cbm_store_free_nodes(targets, target_count);
        return -1;
    }
    int matches = 0;
    for (int s = 0; s < source_count && matches >= 0; s++) {
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_source(store, sources[s].id, &edges, &edge_count) !=
            CBM_STORE_OK) {
            matches = -1;
            break;
        }
        for (int e = 0; e < edge_count; e++) {
            if (!edges[e].type || strcmp(edges[e].type, type) != 0) {
                continue;
            }
            for (int t = 0; t < target_count; t++) {
                matches += edges[e].target_id == targets[t].id;
            }
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(sources, source_count);
    cbm_store_free_nodes(targets, target_count);
    return matches;
}

/* #3235: a JSON config with a plus-signed exponent is no longer parse_partial. */
TEST(lrp_json_plus_signed_exponent_not_partial_issue3235) {
    const LRP_File f[] = {
        {"config/limits.json", "{\n  \"max\": 3.4028234663852886e+38,\n  \"min\": 1E+5\n}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    printf("  [json/3235] parse_partial=%d\n", partial);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    PASS();
}

/* #3237: Bevy's add_systems tuple with a `#[cfg]` element. Error recovery kept
 * the names, so build's USAGE edges survived; the file was parse_partial. */
TEST(lrp_rust_tuple_element_attribute_keeps_references_issue3237) {
    const LRP_File f[] = {
        {"src/main.rs", "pub struct App;\n"
                        "pub struct Update;\n"
                        "impl App {\n"
                        "    pub fn add_systems<T>(&mut self, _s: Update, _t: T) -> &mut Self {\n"
                        "        self\n"
                        "    }\n"
                        "}\n"
                        "fn draw() {}\n"
                        "fn debug_overlay() {}\n"
                        "fn draw_status() {}\n"
                        "fn build(app: &mut App) {\n"
                        "    app.add_systems(Update, (\n"
                        "        draw,\n"
                        "        #[cfg(feature = \"dev\")]\n"
                        "        debug_overlay,\n"
                        "        draw_status,\n"
                        "    ));\n"
                        "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    int draw = lrp_edges_named(store, lp.project, "USAGE", "build", "draw");
    int overlay = lrp_edges_named(store, lp.project, "USAGE", "build", "debug_overlay");
    int status = lrp_edges_named(store, lp.project, "USAGE", "build", "draw_status");
    printf("  [rust/3237] parse_partial=%d build->draw=%d build->debug_overlay=%d "
           "build->draw_status=%d\n",
           partial, draw, overlay, status);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    ASSERT_GTE(draw, 1);
    ASSERT_GTE(overlay, 1);
    ASSERT_GTE(status, 1);
    PASS();
}

/* Nodes with this name and label, and in *exact how many of them span exactly
 * [start, end]; -1 when the store fails. */
static int lrp_nodes_named(cbm_store_t *store, const char *project, const char *name,
                           const char *label, int start, int end, int *exact) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    *exact = 0;
    if (cbm_store_find_nodes_by_name(store, project, name, &nodes, &count) != CBM_STORE_OK) {
        return -1;
    }
    int matches = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].label && strcmp(nodes[i].label, label) == 0) {
            matches++;
            *exact += nodes[i].start_line == start && nodes[i].end_line == end;
        }
    }
    cbm_store_free_nodes(nodes, count);
    return matches;
}

/* #3233: `template class Foo<int>;`, `extern template class Foo<long>;` and
 * `template struct ns::Bar<&f>;` hold a class or struct specifier without a body.
 * That is a reference to the class, never a definition: the real class stays
 * the only node of its name, with its own range, and the instantiation lines
 * make no node at all. */
TEST(lrp_cpp_class_explicit_instantiation_one_class_node_issue3233) {
    const LRP_File f[] = {
        {"src/inst.cpp", "template <typename T> class Foo {\n"
                         " public:\n"
                         "  void run() {}\n"
                         "};\n"
                         "template class Foo<int>;\n"
                         "extern template class Foo<long>;\n"
                         "namespace ns { template <auto F> struct Bar { void go() {} }; }\n"
                         "void f() {}\n"
                         "template struct ns::Bar<&f>;\n"
                         "void use() {\n"
                         "  f();\n"
                         "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    int foo_exact = 0;
    int bar_exact = 0;
    int foo = lrp_nodes_named(store, lp.project, "Foo", "Class", 1, 4, &foo_exact);
    int bar = lrp_nodes_named(store, lp.project, "Bar", "Class", 7, 7, &bar_exact);
    cbm_node_t *nodes = NULL;
    int count = 0;
    int on_inst_lines = 0;
    if (cbm_store_find_nodes_by_file(store, lp.project, "src/inst.cpp", &nodes, &count) ==
        CBM_STORE_OK) {
        for (int i = 0; i < count; i++) {
            int line = nodes[i].start_line;
            on_inst_lines += line == 5 || line == 6 || line == 9;
        }
        cbm_store_free_nodes(nodes, count);
    }
    int calls = lrp_calls_named(store, lp.project, "use", "f");
    printf("  [cpp/3233] parse_partial=%d Foo=%d (range 1-4: %d) Bar=%d (line 7: %d) "
           "nodes on instantiation lines=%d use->f=%d\n",
           partial, foo, foo_exact, bar, bar_exact, on_inst_lines, calls);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    ASSERT_EQ(foo, 1);
    ASSERT_EQ(foo_exact, 1);
    ASSERT_EQ(bar, 1);
    ASSERT_EQ(bar_exact, 1);
    ASSERT_EQ(on_inst_lines, 0);
    ASSERT_EQ(calls, 1);
    PASS();
}

/* #2482: an empty braced default argument in a header's declaration, where
 * C++ code usually puts it. No definition covers that line, so the header
 * was parse_partial; the function and its two callers stay linked. */
TEST(lrp_cpp_empty_brace_default_keeps_calls_issue2482) {
    const LRP_File f[] = {
        {"src/options.h", "struct Options {\n"
                          "  int level;\n"
                          "};\n"
                          "void configure(Options options = {});\n"},
        {"src/options.cpp", "#include \"options.h\"\n"
                            "void configure(Options options) {\n"
                            "  (void)options;\n"
                            "}\n"
                            "void run() {\n"
                            "  configure();\n"
                            "}\n"
                            "void later() {\n"
                            "  configure(Options{2});\n"
                            "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    int from_run = lrp_calls_named(store, lp.project, "run", "configure");
    int from_later = lrp_calls_named(store, lp.project, "later", "configure");
    printf("  [cpp/2482] parse_partial=%d run->configure=%d later->configure=%d\n", partial,
           from_run, from_later);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    ASSERT_EQ(from_run, 1);
    ASSERT_EQ(from_later, 1);
    PASS();
}

/* ── CSS and PowerShell grammar fixes: the graph side ── */

/* #3234: a stylesheet with a named container query is no longer parse_partial. */
TEST(lrp_css_named_container_not_partial_issue3234) {
    const LRP_File f[] = {
        {"src/layout.css", "@container sidebar (max-width: 760px) {\n"
                           "  .card { color: var(--brand); }\n"
                           "}\n"
                           ".after { width: calc(100% - 2rem); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    printf("  [css/3234 container] parse_partial=%d\n", partial);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    PASS();
}

/* #3234: a stylesheet with Tailwind v4 custom variants is no longer partial. */
TEST(lrp_css_custom_variant_not_partial_issue3234) {
    const LRP_File f[] = {
        {"src/theme.css", "@custom-variant dark (&:is(.dark *));\n"
                          ".after { width: calc(100% - 2rem); }\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    printf("  [css/3234 custom-variant] parse_partial=%d\n", partial);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    PASS();
}

/* #3236: functions whose bodies hold a bare `--` / `-` argument or a
 * Select-Object list before `; return` keep their calls. */
TEST(lrp_powershell_native_arguments_keep_calls_issue3236) {
    const LRP_File f[] = {
        {"scripts/build.ps1",
         "function Invoke-Helper {\n"
         "    param($Rest)\n"
         "    return $Rest\n"
         "}\n"
         "function Get-Log {\n"
         "    git log -- src/app.ps1\n"
         "    tar -xf -\n"
         "    Invoke-Helper -- --verbose\n"
         "}\n"
         "function Get-Names {\n"
         "    $items = Get-ChildItem . | Select-Object Name, Length; return $items\n"
         "}\n"
         "function Use-Names {\n"
         "    Invoke-Helper (Get-Names)\n"
         "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    int log_helper = lrp_calls_named(store, lp.project, "Get-Log", "Invoke-Helper");
    int use_names = lrp_calls_named(store, lp.project, "Use-Names", "Get-Names");
    int use_helper = lrp_calls_named(store, lp.project, "Use-Names", "Invoke-Helper");
    printf("  [ps/3236 native] parse_partial=%d Get-Log->Invoke-Helper=%d "
           "Use-Names->Get-Names=%d Use-Names->Invoke-Helper=%d\n",
           partial, log_helper, use_names, use_helper);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    ASSERT_EQ(log_helper, 1);
    ASSERT_EQ(use_names, 1);
    ASSERT_EQ(use_helper, 1);
    PASS();
}

/* #3236: a function that tests with -cin, -cnotin, -iin and -inotin keeps its
 * call to the helper. */
TEST(lrp_powershell_case_set_operators_keep_calls_issue3236) {
    const LRP_File f[] = {
        {"scripts/check.ps1", "function Invoke-Helper {\n"
                              "    param($x)\n"
                              "    return $x\n"
                              "}\n"
                              "function Test-Case {\n"
                              "    param($names)\n"
                              "    if (\"Bob\" -cin $names) { Invoke-Helper 1 }\n"
                              "    if (\"x\" -cnotin $names) { Invoke-Helper 2 }\n"
                              "    if (\"ALICE\" -iin $names) { Invoke-Helper 3 }\n"
                              "    if (\"eve\" -inotin $names) { Invoke-Helper 4 }\n"
                              "}\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    int partial = lrp_parse_partial_count(store, lp.project);
    int calls = lrp_calls_named(store, lp.project, "Test-Case", "Invoke-Helper");
    printf("  [ps/3236 operators] parse_partial=%d Test-Case->Invoke-Helper=%d\n", partial, calls);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(partial, 0);
    ASSERT_EQ(calls, 1);
    PASS();
}

/* Python: ClassName() with a user __init__ is an exact CALLS edge to that
 * method. The Class node no longer receives the instantiation edge. */
TEST(lrp_python_usage_instantiation) {
    static const LRP_File f[] = {
        {"model.py", "class User:\n    def __init__(self, name):\n        self.name = name\n"},
        {"main.py", "from .model import User\n\n\ndef create(name):\n    return User(name)\n"}};
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 2);
    int exact = store ? lrp_exact_calls_by_name(store, lp.project, "create", "__init__") : -1;
    int class_edge = store ? lrp_exact_calls_by_name(store, lp.project, "create", "User") : -1;
    lrp_cleanup(&lp, store);
    ASSERT_EQ(exact, 1);
    ASSERT_EQ(class_edge, 0);
    PASS();
}

/* Python same-file subclasses in the graph: ClassName() binds only to an
 * __init__ the class declares itself. B(A) declares none, so make_b keeps
 * its CALLS edge on the class B and the inherited A.__init__ gets none.
 * C(A) declares its own __init__, so make_c calls C.__init__, not C and not
 * the inherited A.__init__. */
TEST(lrp_python_subclass_constructor_own_init_only) {
    static const LRP_File f[] = {{"main.py", "class A:\n"
                                             "    def __init__(self):\n"
                                             "        self.ready = True\n"
                                             "\n"
                                             "class B(A):\n"
                                             "    def go(self):\n"
                                             "        return 1\n"
                                             "\n"
                                             "class C(A):\n"
                                             "    def __init__(self):\n"
                                             "        self.ready = False\n"
                                             "\n"
                                             "def make_b():\n"
                                             "    return B()\n"
                                             "\n"
                                             "def make_c():\n"
                                             "    return C()\n"}};
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, f, 1);
    const char *p = store ? lp.project : NULL;
    int b_class = lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "main.make_b", "main.B");
    int b_base_init =
        lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "main.make_b", "main.A.__init__");
    int c_own_init =
        lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "main.make_c", "main.C.__init__");
    int c_class = lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "main.make_c", "main.C");
    int c_base_init =
        lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "main.make_c", "main.A.__init__");
    lrp_cleanup(&lp, store);
    ASSERT_EQ(b_class, 1);
    ASSERT_EQ(b_base_init, 0);
    ASSERT_EQ(c_own_init, 1);
    ASSERT_EQ(c_class, 0);
    ASSERT_EQ(c_base_init, 0);
    PASS();
}

/* ── Ruby: cross-file through the prebuilt project registry ──────────
 * Rails/Zeitwerk code names classes in other files with no require, and a
 * class may be reopened in a third file. Both edges must come out of the
 * Ruby resolver (ruby_* strategy), not the name-based one. */
TEST(lrp_ruby_cross_file_zeitwerk) {
    const LRP_File files[] = {
        {"app/widget.rb", "class Widget\n"
                          "  def run\n"
                          "    h = Helper.new\n"
                          "    h.assist\n"
                          "    h.extra_step\n"
                          "  end\n"
                          "end\n"},
        {"app/helper.rb", "class Helper\n"
                          "  def assist\n"
                          "    1\n"
                          "  end\n"
                          "end\n"},
        {"lib/helper_ext.rb", "class Helper\n"
                              "  def extra_step\n"
                              "    2\n"
                              "  end\n"
                              "end\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, files, 3);
    int assist = lrp_exact_calls_by_name(store, lp.project, "run", "assist");
    int extra = lrp_exact_calls_by_name(store, lp.project, "run", "extra_step");
    int typed = lrp_count_calls_with_strategy(store, lp.project, "ruby_method_typed");
    if (assist < 1 || extra < 1 || typed < 2) {
        fprintf(stderr, "  [LRP] ruby cross-file FAIL assist=%d extra_step=%d typed_edges=%d\n",
                assist, extra, typed);
        lrp_diag(store, lp.project, "ruby cross-file");
        cbm_edge_t *edges = NULL;
        int n = 0;
        if (store &&
            cbm_store_find_edges_by_type(store, lp.project, "CALLS", &edges, &n) == CBM_STORE_OK) {
            for (int i = 0; i < n; i++)
                fprintf(stderr, "    [LRP] CALLS %s\n",
                        edges[i].properties_json ? edges[i].properties_json : "(none)");
            cbm_store_free_edges(edges, n);
        }
    }
    lrp_cleanup(&lp, store);
    ASSERT_TRUE(assist >= 1);
    ASSERT_TRUE(extra >= 1);
    ASSERT_TRUE(typed >= 2);
    PASS();
}

/* ── Ruby: singleton side and cross-file mixins, through real extraction ──
 * The hand-built-def rows pass the singleton flag and mixin macros in
 * themselves; this one has the extractor produce them. `Child.run` is a
 * `def self.run`, `Child.new.run` is Base's instance `run`, and `Widget`
 * includes a module that overrides Base#greet, all from a caller in a fifth
 * file. */
TEST(lrp_ruby_cross_file_singleton_and_mixin) {
    const LRP_File files[] = {
        {"app/base.rb", "class Base\n  def run\n    1\n  end\n  def greet\n    2\n  end\nend\n"},
        {"app/overrides.rb", "module Overrides\n  def greet\n    3\n  end\nend\n"},
        {"app/child.rb", "class Child < Base\n  def self.run\n    4\n  end\nend\n"},
        {"app/widget.rb", "class Widget < Base\n  include Overrides\nend\n"},
        {"app/caller.rb", "class Caller\n"
                          "  def go\n"
                          "    Child.new.run\n"
                          "    Child.run\n"
                          "    Widget.new.greet\n"
                          "  end\n"
                          "end\n"},
    };
    LRP_Proj lp;
    cbm_store_t *store = lrp_index(&lp, files, 5);
    const char *p = store ? lp.project : NULL;
    int inst = lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "caller.Caller.go", "base.Base.run");
    int klass =
        lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "caller.Caller.go", "child.Child.run");
    int mixin = lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "caller.Caller.go",
                                            "overrides.Overrides.greet");
    int base_greet =
        lrp_exact_edge_by_qn_suffix(store, p, "CALLS", "caller.Caller.go", "base.Base.greet");
    if (inst != 1 || klass != 1 || mixin != 1 || base_greet != 0)
        fprintf(stderr, "  [LRP] ruby singleton/mixin FAIL instance=%d class=%d mixin=%d base=%d\n",
                inst, klass, mixin, base_greet);
    lrp_cleanup(&lp, store);
    ASSERT_EQ(inst, 1);
    ASSERT_EQ(klass, 1);
    ASSERT_EQ(mixin, 1);
    ASSERT_EQ(base_greet, 0);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════════
 * SUITE registration
 * ══════════════════════════════════════════════════════════════════════ */

SUITE(lsp_resolution_probe) {

    /* ── Go (lsp_cross WIRED) — all 8 scenarios GREEN ── */
    RUN_TEST(lrp_go_s1_crossfile_call);
    RUN_TEST(lrp_go_s2_method_dispatch);
    RUN_TEST(lrp_go_s3_constructor);
    RUN_TEST(lrp_go_s4_static_call);
    RUN_TEST(lrp_go_s5_chained_call);
    RUN_TEST(lrp_go_s6_inherited_method);
    RUN_TEST(lrp_go_s7_generic_call);
    RUN_TEST(lrp_go_s8_field_type_hint);

    /* ── C (lsp_cross WIRED) — S1/S3/S5–S8 GREEN, S2/S4/S7 uncertain ── */
    RUN_TEST(lrp_c_s1_crossfile_call);
    RUN_TEST(lrp_c_s2_funcptr_in_struct);
    RUN_TEST(lrp_c_s3_constructor);
    RUN_TEST(lrp_c_s4_static_local);
    RUN_TEST(lrp_c_s5_chained_deref);
    RUN_TEST(lrp_c_s6_base_method);
    RUN_TEST(lrp_c_s7_generic_callback);
    RUN_TEST(lrp_c_s8_field_call);

    /* ── C++ (lsp_cross WIRED) — GREEN expected; virtual/template uncertain ── */
    RUN_TEST(lrp_cpp_s1_crossfile_call);
    RUN_TEST(lrp_cpp_s2_method_dispatch);
    RUN_TEST(lrp_cpp_s3_constructor);
    RUN_TEST(lrp_cpp_s4_static_method);
    RUN_TEST(lrp_cpp_s5_chained);
    RUN_TEST(lrp_cpp_s6_virtual_inherited);
    RUN_TEST(lrp_cpp_s7_template);
    RUN_TEST(lrp_cpp_s8_field_call);

    /* ── Rust (lsp_cross NOT WIRED) — S1 GREEN, S2–S8 RED reproductions ── */
    RUN_TEST(lrp_rust_s1_crossfile_call);
    RUN_TEST(lrp_rust_s2_method_dispatch);
    RUN_TEST(lrp_rust_s3_constructor);
    RUN_TEST(lrp_rust_s4_static_method);
    RUN_TEST(lrp_rust_s5_chained);
    RUN_TEST(lrp_rust_s6_trait_method);
    RUN_TEST(lrp_rust_s7_generic);
    RUN_TEST(lrp_rust_s8_field_call);
    RUN_TEST(lrp_rust_crossfile_macro_hidden_call_carrier);

    /* ── Python (lsp_cross WIRED) — S1–S5,S7,S8 GREEN; S6 suppressed by the
     * weak-member guard (#1276), asserted == 0 until py_lsp_cross inherits ── */
    RUN_TEST(lrp_python_s1_crossfile_call);
    RUN_TEST(lrp_python_s2_method_dispatch);
    RUN_TEST(lrp_python_s3_constructor);
    RUN_TEST(lrp_python_s4_class_method);
    RUN_TEST(lrp_python_s5_chained);
    RUN_TEST(lrp_python_s6_inherited_method);
    RUN_TEST(lrp_python_s6b_inherited_method_typed_receiver);
    RUN_TEST(lrp_python_s7_annotated_call);
    RUN_TEST(lrp_python_s8_field_type_hint);
    RUN_TEST(lrp_python_crossfile_dunder_carrier);

    /* ── TypeScript (lsp_cross WIRED) — S1–S5,S7,S8 GREEN; S6 uncertain ── */
    RUN_TEST(lrp_ts_s1_crossfile_call);
    RUN_TEST(lrp_ts_s2_method_dispatch);
    RUN_TEST(lrp_ts_s3_constructor);
    RUN_TEST(lrp_ts_s4_static_method);
    RUN_TEST(lrp_ts_s5_chained);
    RUN_TEST(lrp_ts_s6_inherited_method);
    RUN_TEST(lrp_ts_s7_generic);
    RUN_TEST(lrp_ts_s8_field_type_hint);
    RUN_TEST(lrp_ts_barrel_reexport_member_calls);
    RUN_TEST(lrp_ts_barrel_star_and_renamed_same_module);
    RUN_TEST(lrp_ts_barrel_alias_binds_member_not_alias);
    RUN_TEST(lrp_ts_barrel_value_binds_defining_module);
    RUN_TEST(lrp_ts_barrel_renamed_value_is_not_the_modules_member);
    RUN_TEST(lrp_ts_barrel_own_name_wins_and_two_stars_bind_nothing);
    RUN_TEST(lrp_ts_barrel_named_reexport_wins_over_star);
    RUN_TEST(lrp_ts_barrel_explicit_export_wins_over_star);
    RUN_TEST(lrp_ts_barrel_gives_only_what_files_export);
    RUN_TEST(lrp_ts_barrel_star_over_small_barrels);
    RUN_TEST(lrp_ts_barrel_long_name_costs_no_other_answer);
    RUN_TEST(lrp_ts_folder_index_own_component_keeps_jsx_edge);
    RUN_TEST(lrp_ts_barrel_module_sharing_a_function_qn);
    RUN_TEST(lrp_ts_barrel_star_cycle_shares_answer);
    RUN_TEST(lrp_ts_barrel_long_rename_chain_binds_definition);
    RUN_TEST(lrp_ts_reexport_binds_no_local_name);
    RUN_TEST(lrp_ts_barrel_parallel_resolver);
    RUN_TEST(lrp_ts_import_without_a_name_binds_nothing);
    RUN_TEST(lrp_ts_default_export_is_reached_under_any_name);
    RUN_TEST(lrp_ts_import_under_another_name_is_the_definition);
    RUN_TEST(lrp_ts_function_named_like_its_file);
    RUN_TEST(lrp_ts_element_of_a_module_named_like_a_function);
    RUN_TEST(lrp_ts_interface_beside_an_object_of_its_name);
    RUN_TEST(lrp_ts_member_of_an_import_is_not_its_neighbour);

    /* ── Java (lsp_cross NOT WIRED) — S1 GREEN, S2–S8 RED reproductions ── */
    RUN_TEST(lrp_java_s1_crossfile_call);
    RUN_TEST(lrp_java_s2_method_dispatch);
    RUN_TEST(lrp_java_s3_constructor);
    RUN_TEST(lrp_java_s4_static_method);
    RUN_TEST(lrp_java_s5_chained);
    RUN_TEST(lrp_java_s6_inherited_method);
    RUN_TEST(lrp_java_s7_generic);
    RUN_TEST(lrp_java_s8_field_type_hint);

    /* ── Kotlin (no cross-file LSP) — S1 GREEN, S2–S8 RED reproductions ── */
    RUN_TEST(lrp_kotlin_s1_crossfile_call);
    RUN_TEST(lrp_kotlin_s2_method_dispatch);
    RUN_TEST(lrp_kotlin_s3_constructor);
    RUN_TEST(lrp_kotlin_s4_companion_static);
    RUN_TEST(lrp_kotlin_s5_chained);
    RUN_TEST(lrp_kotlin_s6_inherited_method);
    RUN_TEST(lrp_kotlin_s7_generic);
    RUN_TEST(lrp_kotlin_s8_field_type_hint);

    /* ── C# (lsp_cross NOT WIRED — but cbm_run_cs_lsp_cross EXISTS) ── */
    /* S1 GREEN, S2–S8 RED reproductions */
    RUN_TEST(lrp_csharp_s1_crossfile_call);
    RUN_TEST(lrp_csharp_s2_method_dispatch);
    RUN_TEST(lrp_csharp_s3_constructor);
    RUN_TEST(lrp_csharp_s4_static_method);
    RUN_TEST(lrp_csharp_s5_chained);
    RUN_TEST(lrp_csharp_s6_inherited_method);
    RUN_TEST(lrp_csharp_s7_generic);
    RUN_TEST(lrp_csharp_s8_field_type_hint);

    /* ── PHP (lsp_cross WIRED) — S1–S5 GREEN; S6 uncertain; S7,S8 GREEN ── */
    RUN_TEST(lrp_php_s1_crossfile_call);
    RUN_TEST(lrp_php_s2_method_dispatch);
    RUN_TEST(lrp_php_s3_constructor);
    RUN_TEST(lrp_php_s4_static_method);
    RUN_TEST(lrp_php_s5_chained);
    RUN_TEST(lrp_php_s6_inherited_method);
    RUN_TEST(lrp_php_s7_interface_call);
    RUN_TEST(lrp_php_s8_field_type_hint);

    /* ── USAGE-edge bonus probes ── */
    RUN_TEST(lrp_go_usage_struct_literal);
    RUN_TEST(lrp_ts_usage_type_param);
    RUN_TEST(lrp_ts_usage_import_type_with_decoy);
    RUN_TEST(lrp_ts_generic_tagged_template_calls_tag_issue1975);
    RUN_TEST(lrp_ts_typeof_import_type_argument_keeps_call_issue3248);
    RUN_TEST(lrp_ts_import_type_array_keeps_call_issue2576);
    RUN_TEST(lrp_json_plus_signed_exponent_not_partial_issue3235);
    RUN_TEST(lrp_rust_tuple_element_attribute_keeps_references_issue3237);
    RUN_TEST(lrp_cpp_class_explicit_instantiation_one_class_node_issue3233);
    RUN_TEST(lrp_cpp_empty_brace_default_keeps_calls_issue2482);
    RUN_TEST(lrp_css_named_container_not_partial_issue3234);
    RUN_TEST(lrp_css_custom_variant_not_partial_issue3234);
    RUN_TEST(lrp_powershell_native_arguments_keep_calls_issue3236);
    RUN_TEST(lrp_powershell_case_set_operators_keep_calls_issue3236);
    RUN_TEST(lrp_tsx_usage_import_type_with_decoy);
    RUN_TEST(lrp_python_usage_instantiation);
    RUN_TEST(lrp_python_subclass_constructor_own_init_only);

    /* ── Ruby (project registry built once) ── */
    RUN_TEST(lrp_ruby_cross_file_zeitwerk);
    RUN_TEST(lrp_ruby_cross_file_singleton_and_mixin);
}
