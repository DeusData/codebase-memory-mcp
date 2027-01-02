/*
 * test_edge_imports.c — Pipeline/edge-creation reproduction suite for IMPORTS
 * edges across all 9 hybrid-LSP languages.
 *
 * ── CONTEXT ─────────────────────────────────────────────────────────────────
 * This suite tests the GRAPH LEVEL (pipeline / edge-creation), NOT extraction.
 * A real-repo sanity check (2026-06) found IMPORTS edges ≈ 0 for several
 * languages even though CBMFileResult.imports IS populated at extraction time:
 *
 *   Language     import keyword   real-repo edges   status
 *   ----------   --------------   ---------------   --------
 *   Rust         use              2168 uses → 0      BUG (expected RED)
 *   Kotlin       import           6110 → ~0          BUG (expected RED)
 *   Java         import           many  → 0          BUG (expected RED)
 *   C#           using            many  → 0          BUG (expected RED)
 *   PHP          use              many  → ~0          BUG (expected RED)
 *   Python       import/from      working             OK  (expected GREEN)
 *   TypeScript   import           working             OK  (expected GREEN)
 *   Go           import           working             OK  (expected GREEN)
 *
 * ── WHAT THIS FILE TESTS ────────────────────────────────────────────────────
 * Each test indexes a small multi-file fixture through the FULL production
 * pipeline (index_repository → graph DB), then asserts:
 *   cbm_store_count_edges_by_type(store, project, "IMPORTS") >= N
 *
 * GREEN (guard) tests: Python, TypeScript, Go — these already produce IMPORTS
 * edges and MUST keep doing so. A RED here is a real regression.
 *
 * RED (bug reproduction) tests: Rust, Kotlin, Java, C#, PHP — the pipeline
 * does not yet turn extracted imports into resolved IMPORTS graph edges for
 * these languages. Each test should FAIL until the bug is fixed, at which
 * point it becomes a permanent regression guard.
 *
 * ── FIXTURE DESIGN ──────────────────────────────────────────────────────────
 * Every fixture uses two files in the same project: one defines a module/type,
 * the other imports it by the language's normal internal mechanism. Single-file
 * fixtures cannot produce inter-file IMPORTS edges; the import must cross files
 * so the resolver has a resolvable target in the same project graph.
 *
 * ── REGISTRATION ────────────────────────────────────────────────────────────
 * SUITE(edge_imports) is declared here. Do NOT register it in test_main.c
 * (another agent owns that file); the suite runs standalone via its own runner
 * when linked.
 */

#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include <mcp/mcp.h>
#include <store/store.h>
#include <pipeline/pipeline.h>
#include <pipeline/pipeline_internal.h>
#include <pipeline/lsp_surface.h>
#include <foundation/log.h>

#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>
#include "yyjson/yyjson.h"

/* ── Harness (mirrors test_lang_contract.c) ─────────────────────────────── */

typedef struct {
    char tmpdir[256];
    char dbpath[512];
    char *project;
    cbm_mcp_server_t *srv;
} EILangProj;

typedef struct {
    const char *name; /* relative filename, may include '/' for subdirs */
    const char *content;
} EILangFile;

typedef struct {
    const char *name; /* fixture filename relative to a checked-in fixture root */
} EILangFixtureFile;

static void ei_to_fwd_slashes(char *p) {
    for (; *p; p++) {
        if (*p == '\\')
            *p = '/';
    }
}

/* Write files, run index_repository, open graph DB.  Returns NULL on failure. */
static cbm_store_t *ei_index_files(EILangProj *lp, const EILangFile *files, int nfiles) {
    memset(lp, 0, sizeof(*lp));
    snprintf(lp->tmpdir, sizeof(lp->tmpdir), "/tmp/cbm_ei_XXXXXX");
    if (!cbm_mkdtemp(lp->tmpdir))
        return NULL;
    ei_to_fwd_slashes(lp->tmpdir);

    for (int i = 0; i < nfiles; i++) {
        char path[700];
        snprintf(path, sizeof(path), "%s/%s", lp->tmpdir, files[i].name);
        /* Create intermediate directories for sub-path fixtures. */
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

/* Rewrite one already-indexed fixture file and index the same repository
 * again, closing `store` first. One changed file and nothing new keeps the
 * second run on an incremental route. Returns the reopened store. */
static cbm_store_t *ei_rewrite_and_reindex(EILangProj *lp, cbm_store_t *store,
                                           const EILangFile *file) {
    cbm_store_close(store);
    char path[700];
    snprintf(path, sizeof(path), "%s/%s", lp->tmpdir, file->name);
    FILE *f = fopen(path, "wb");
    if (!f)
        return NULL;
    fputs(file->content, f);
    fclose(f);

    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", lp->tmpdir);
    char *resp = cbm_mcp_handle_tool(lp->srv, "index_repository", args);
    if (resp)
        free(resp);
    return cbm_store_open_path(lp->dbpath);
}

static char *ei_slurp_file(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return NULL;
    }
    long size = ftell(f);
    if (size < 0) {
        fclose(f);
        return NULL;
    }
    if (fseek(f, 0, SEEK_SET) != 0) {
        fclose(f);
        return NULL;
    }
    char *buf = (char *)calloc((size_t)size + 1, 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    size_t nread = fread(buf, 1, (size_t)size, f);
    fclose(f);
    buf[nread] = '\0';
    return buf;
}

static cbm_store_t *ei_index_fixture_files(EILangProj *lp, const char *fixture_root,
                                           const EILangFixtureFile *files, int nfiles) {
    EILangFile *loaded = (EILangFile *)calloc((size_t)nfiles, sizeof(EILangFile));
    char **contents = (char **)calloc((size_t)nfiles, sizeof(char *));
    if (!loaded || !contents) {
        free(loaded);
        free(contents);
        return NULL;
    }

    cbm_store_t *store = NULL;
    for (int i = 0; i < nfiles; i++) {
        char path[512];
        snprintf(path, sizeof(path), "%s/%s", fixture_root, files[i].name);
        contents[i] = ei_slurp_file(path);
        if (!contents[i]) {
            goto done;
        }
        loaded[i].name = files[i].name;
        loaded[i].content = contents[i];
    }

    store = ei_index_files(lp, loaded, nfiles);

done:
    for (int i = 0; i < nfiles; i++) {
        free(contents[i]);
    }
    free(contents);
    free(loaded);
    return store;
}

static int64_t ei_node_id_for_file_label(cbm_store_t *store, const char *project,
                                         const char *file_path, const char *label) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_file(store, project, file_path, &nodes, &count) != CBM_STORE_OK) {
        return 0;
    }
    int64_t id = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].label && strcmp(nodes[i].label, label) == 0) {
            id = nodes[i].id;
            break;
        }
    }
    if (id == 0 && count > 0) {
        id = nodes[0].id;
    }
    cbm_store_free_nodes(nodes, count);
    return id;
}

static void ei_cleanup(EILangProj *lp, cbm_store_t *store) {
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
    unlink(wal);
    snprintf(shm, sizeof(shm), "%s-shm", lp->dbpath);
    unlink(shm);
}

/* Index `files`, check IMPORTS count >= `floor`.  Dumps a diagnostic on
 * failure so failures are self-diagnosable without re-running manually. */
/* Exact-count variant of ei_edge_present: a fabricated EXTRA edge must fail
 * the probe, so a floor is not enough (#1932's negative-assertion gap). */
static int ei_edge_count_is(const EILangFile *files, int nfiles, const char *edge_type,
                            int expected) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    int got = store ? cbm_store_count_edges_by_type(store, lp.project, edge_type) : -1;
    if (got != expected) {
        fprintf(stderr, "  [%s] FAIL count=%d expected==%d\n", edge_type, got, expected);
    }
    ei_cleanup(&lp, store);
    return got == expected;
}

static int ei_edge_present(const EILangFile *files, int nfiles, const char *edge_type, int floor) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    int got = store ? cbm_store_count_edges_by_type(store, lp.project, edge_type) : -1;
    if (got < floor) {
        fprintf(stderr, "  [%s] FAIL count=%d expected>=%d\n", edge_type, got, floor);
    }
    ei_cleanup(&lp, store);
    return got >= floor;
}

typedef struct {
    const char *importer;
    const char *target;
} EIFileEdgeExpect;

static int ei_file_edges_match(const EILangFile *files, int nfiles, const EIFileEdgeExpect *want,
                               int nwant, int expected_count, const char *target_label) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    int ok = store && cbm_store_count_edges_by_type(store, lp.project, "IMPORTS") == expected_count;
    if (store && !ok) {
        int got = cbm_store_count_edges_by_type(store, lp.project, "IMPORTS");
        fprintf(stderr, "  [IMPORTS] FAIL count=%d expected==%d\n", got, expected_count);
    }
    for (int i = 0; store && i < nwant; i++) {
        int64_t source_id = ei_node_id_for_file_label(store, lp.project, want[i].importer, "File");
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        int found = 0;
        if (source_id > 0 &&
            cbm_store_find_edges_by_source_type(store, source_id, "IMPORTS", &edges, &edge_count) ==
                CBM_STORE_OK) {
            for (int j = 0; j < edge_count; j++) {
                cbm_node_t target;
                memset(&target, 0, sizeof(target));
                if (cbm_store_find_node_by_id(store, edges[j].target_id, &target) == CBM_STORE_OK) {
                    found = target.file_path && strcmp(target.file_path, want[i].target) == 0 &&
                            (!target_label ||
                             (target.label && strcmp(target.label, target_label) == 0));
                    if (!found && target_label && edge_count == 1) {
                        fprintf(stderr, "  [IMPORTS] %s -> %s (%s), expected %s (%s)\n",
                                want[i].importer, target.file_path ? target.file_path : "",
                                target.label ? target.label : "", want[i].target, target_label);
                    }
                    cbm_node_free_fields(&target);
                }
                if (found) {
                    break;
                }
            }
        }
        cbm_store_free_edges(edges, edge_count);
        if (!found) {
            fprintf(stderr, "  [IMPORTS] FAIL %s -> %s\n", want[i].importer, want[i].target);
            ok = 0;
        }
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_relative_astro_css_imports_issue2558) {
    static const EILangFile f[] = {
        {"Badge.astro", "<span>outside</span>\n"},
        {"src/components/shared/Button.astro",
         "---\nexport function buttonLabel(t: string): string { return t; }\n---\n<button />\n"},
        {"src/components/Badge.astro", "<span>badge</span>\n"},
        {"src/components/Card.astro",
         "---\nimport Badge from './Badge.astro';\n"
         "import Button from './shared/Button.astro';\n---\n<div><Badge /><Button /></div>\n"},
        {"src/layouts/local.css", "body { margin: 0; }\n"},
        {"src/styles/global.css", "body { color: black; }\n"},
        {"src/layouts/Layout.astro",
         "---\nimport '../styles/global.css';\nimport './local.css';\n---\n"
         "<html><body><slot /></body></html>\n"},
        {"src/lib/format.ts", "export function formatTitle(t: string): string { return t.trim(); }\n"},
        {"src/lib/registry.ts",
         "import Badge from '../components/Badge.astro';\n"
         "import '../styles/global.css';\n"
         "import { formatTitle } from './format';\n"
         "export function registry(): unknown[] { return [Badge, formatTitle]; }\n"},
        {"src/lib/sub/deep.ts",
         "import { formatTitle } from '../format';\n"
         "import { registry } from '../registry.ts';\n"
         "export function deep(): string { registry(); return formatTitle('x'); }\n"},
        {"src/pages/index.astro",
         "---\nimport Layout from '../layouts/Layout.astro';\n"
         "import Card from '../components/Card.astro';\n"
         "import Outside from '../../../Badge.astro';\n"
         "import { formatTitle } from '../lib/format';\n"
         "const title = formatTitle(' Home ');\n---\n"
         "<Layout><h1>{title}</h1><Card /></Layout>\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"src/components/Card.astro", "src/components/Badge.astro"},
        {"src/components/Card.astro", "src/components/shared/Button.astro"},
        {"src/layouts/Layout.astro", "src/styles/global.css"},
        {"src/layouts/Layout.astro", "src/layouts/local.css"},
        {"src/lib/registry.ts", "src/components/Badge.astro"},
        {"src/lib/registry.ts", "src/styles/global.css"},
        {"src/lib/registry.ts", "src/lib/format.ts"},
        {"src/lib/sub/deep.ts", "src/lib/format.ts"},
        {"src/lib/sub/deep.ts", "src/lib/registry.ts"},
        {"src/pages/index.astro", "src/layouts/Layout.astro"},
        {"src/pages/index.astro", "src/components/Card.astro"},
        {"src/pages/index.astro", "src/lib/format.ts"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 12, NULL));
    PASS();
}

/* #2797: an explicit `../` path names one file. A same-named file beside the
 * importer (checks/values.nix) must not stand in for it, whether the named
 * file exists (lib/values.nix) or not (gone/values.nix). */
TEST(ei_nix_parent_relative_import_issue2797) {
    static const EILangFile f[] = {
        {"lib/values.nix", "{ port = 1; }\n"},
        {"lib/helper.nix", "{ x }: { id = x; }\n"},
        {"checks/values.nix", "{ unrelated = true; }\n"},
        {"checks/user.nix", "let\n"
                            "  inherit (import ../lib/helper.nix { x = 1; }) id;\n"
                            "  port = (import ../lib/values.nix).port;\n"
                            "  gone = import ../gone/values.nix;\n"
                            "in\n"
                            "{ inherit id port; }\n"},
        {"top.nix", "{ v = (import ./lib/values.nix).port; }\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"checks/user.nix", "lib/helper.nix"},
        {"checks/user.nix", "lib/values.nix"},
        {"top.nix", "lib/values.nix"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 3, NULL));
    PASS();
}

/* #2797: the same basename guess applies to any grammar whose import is a
 * file path, not only Nix. */
TEST(ei_thrift_parent_relative_import_issue2797) {
    static const EILangFile f[] = {
        {"shared/base.thrift", "struct Base { 1: i32 id }\n"},
        {"service/base.thrift", "struct Unrelated { 1: bool flag }\n"},
        {"service/api.thrift", "include \"../shared/base.thrift\"\n"
                               "service Api { base.Base get() }\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"service/api.thrift", "shared/base.thrift"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 1, NULL));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * GREEN GUARD — Python
 *
 * Python `from .mod import x` and `import mod` already resolve to IMPORTS
 * edges via the relative-import resolver.  These tests MUST stay GREEN.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Python: `from .util import helper` — canonical relative import. */
TEST(ei_python_relative_from_import) {
    static const EILangFile f[] = {
        {"util.py", "def helper(x):\n    return x + 1\n"},
        {"main.py", "from .util import helper\n\ndef run(y):\n    return helper(y)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: bare `import util` (absolute, same directory). */
TEST(ei_python_absolute_import) {
    static const EILangFile f[] = {
        {"util.py", "def compute(x):\n    return x * 2\n"},
        {"main.py", "import util\n\ndef run(y):\n    return util.compute(y)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: `from util import compute` — named absolute import. */
TEST(ei_python_from_absolute_import) {
    static const EILangFile f[] = {
        {"util.py", "def compute(x):\n    return x * 2\n"},
        {"main.py", "from util import compute\n\ndef run(y):\n    return compute(y)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: multiple names in one `from` statement. */
TEST(ei_python_from_multi_names) {
    static const EILangFile f[] = {
        {"ops.py", "def add(a, b):\n    return a + b\n\ndef mul(a, b):\n    return a * b\n"},
        {"client.py",
         "from ops import add, mul\n\ndef run(x, y):\n    return add(x, mul(x, y))\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: aliased import `import util as u`. */
TEST(ei_python_aliased_import) {
    static const EILangFile f[] = {
        {"util.py", "def helper(x):\n    return x + 1\n"},
        {"main.py", "import util as u\n\ndef run(y):\n    return u.helper(y)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: sub-package path `from pkg.util import fn`. */
TEST(ei_python_subpackage_import) {
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"pkg/util.py", "def fn(x):\n    return x\n"},
        {"main.py", "from pkg.util import fn\n\ndef run(y):\n    return fn(y)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Python: wildcard `from util import *`. */
TEST(ei_python_wildcard_import) {
    static const EILangFile f[] = {
        {"util.py", "X = 42\n\ndef helper():\n    return X\n"},
        {"main.py", "from util import *\n\ndef run():\n    return helper()\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Python: sibling relative `from .sibling import x` in a package. */
TEST(ei_python_package_sibling_import) {
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"pkg/a.py", "def alpha():\n    return 1\n"},
        {"pkg/b.py", "from .a import alpha\n\ndef beta():\n    return alpha() + 1\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * GREEN GUARD — TypeScript
 *
 * TypeScript `import { x } from './mod'` already resolves via the relative-
 * import resolver.  These tests MUST stay GREEN.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* TypeScript: named relative import — the canonical GREEN guard. */
TEST(ei_typescript_named_relative_import) {
    static const EILangFile f[] = {
        {"util.ts", "export function helper(x: number): number { return x + 1; }\n"},
        {"main.ts", "import { helper } from './util';\n\n"
                    "export function run(y: number): number { return helper(y); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* #1682: extensionless dotted basenames are part of the module name.  The
 * resolver used to strip `.engine`, miss the module, and bind both imports to
 * the same-named fixture Function in the sibling spec file. */
TEST(ei_typescript_dotted_relative_import_targets_source_module_issue1682) {
    static const char *engine_path = "packages/api/src/modules/featureX/featureX.engine.ts";
    static const char *consumer_path = "packages/api/src/modules/consumer/consumer.service.ts";
    static const EILangFile f[] = {
        {"packages/api/src/modules/featureX/featureX.engine.ts",
         "export interface SomeType { id: string; qty: number; }\n"
         "export interface Evaluation { rateByItem: Record<string, number>; }\n"
         "export function helperB(configs: SomeType[], lines: SomeType[]): Evaluation {\n"
         "  return { rateByItem: { [lines[0].id]: lines[0].qty + configs.length } };\n"
         "}\n"},
        {"packages/api/src/modules/featureX/featureX.service.ts",
         "import { SomeType, Evaluation, helperB } from './featureX.engine';\n"
         "export class FeatureXService {\n"
         "  evaluate(configs: SomeType[], lines: SomeType[]): Evaluation {\n"
         "    return helperB(configs, lines);\n"
         "  }\n"
         "}\n"},
        {"packages/api/src/modules/featureX/featureX.service.spec.ts",
         "import { SomeType, helperB } from './featureX.engine';\n"
         "function featureX(overrides: Partial<SomeType>): SomeType {\n"
         "  return { id: 'x', qty: 1, ...overrides };\n"
         "}\n"
         "export function exerciseFixture(): number {\n"
         "  return helperB([featureX({})], [featureX({ qty: 2 })]).rateByItem.x;\n"
         "}\n"},
        {"packages/api/src/modules/consumer/consumer.service.ts",
         "import { helperB, type SomeType } from '../featureX/featureX.engine';\n"
         "export class ConsumerService {\n"
         "  callerMethod(items: SomeType[]): number {\n"
         "    return helperB(items, [{ id: 'p1', qty: 1 }]).rateByItem.p1;\n"
         "  }\n"
         "}\n"},
        {"packages/mobile/src/api.ts",
         "export function helperB(token: string): Promise<unknown> {\n"
         "  return fetch('/api/x', { method: 'POST', body: token });\n"
         "}\n"},
    };

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int64_t consumer_id = ei_node_id_for_file_label(store, lp.project, consumer_path, "File");
    ASSERT_GT(consumer_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(
        cbm_store_find_edges_by_source_type(store, consumer_id, "IMPORTS", &edges, &edge_count),
        CBM_STORE_OK);

    bool saw_helper = false;
    bool saw_type = false;
    bool helper_target_ok = false;
    bool type_target_ok = false;
    for (int i = 0; i < edge_count; i++) {
        const char *props = edges[i].properties_json ? edges[i].properties_json : "";
        bool is_helper = strstr(props, "\"local_name\":\"helperB\"") != NULL;
        bool is_type = strstr(props, "\"local_name\":\"SomeType\"") != NULL;
        if (!is_helper && !is_type) {
            continue;
        }

        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        ASSERT_NOT_NULL(target);
        ASSERT_EQ(cbm_store_find_node_by_id(store, edges[i].target_id, target), CBM_STORE_OK);
        bool target_ok = target->file_path && strcmp(target->file_path, engine_path) == 0;
        if (is_helper) {
            saw_helper = true;
            helper_target_ok = target_ok;
        }
        if (is_type) {
            saw_type = true;
            type_target_ok = target_ok;
        }
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);

    ASSERT_TRUE(saw_helper);
    ASSERT_TRUE(saw_type);
    ASSERT_TRUE(helper_target_ok);
    ASSERT_TRUE(type_target_ok);
    PASS();
}

/* #514 follow-up: the tsconfig `paths` branch must preserve dotted basenames
 * like the relative branch (#1682). It stripped `.service` from
 * `@app/cats/cat.service`, missed the module, and bound the import by last
 * segment to an unrelated node. */
TEST(ei_typescript_dotted_alias_import_targets_source_module) {
    static const char *service_path = "apps/api/src/cats/cat.service.ts";
    static const char *controller_path = "apps/api/src/cats/cat.controller.ts";
    static const EILangFile f[] = {
        {"apps/api/tsconfig.json",
         "{\"compilerOptions\":{\"baseUrl\":\"./\",\"paths\":{\"@app/*\":[\"src/*\"]}}}\n"},
        {"apps/api/src/cats/cat.service.ts", "export class CatService {\n"
                                             "  findAll(): string[] {\n"
                                             "    return [\"a\"];\n"
                                             "  }\n"
                                             "}\n"},
        {"apps/api/src/cats/cat.controller.ts",
         "import { CatService } from \"@app/cats/cat.service\";\n"
         "export class CatController {\n"
         "  constructor(private readonly catService: CatService) {}\n"
         "}\n"},
        {"apps/api/src/other/service.ts", "export function service(): number {\n"
                                          "  return 1;\n"
                                          "}\n"},
    };

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int64_t controller_id = ei_node_id_for_file_label(store, lp.project, controller_path, "File");
    ASSERT_GT(controller_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(
        cbm_store_find_edges_by_source_type(store, controller_id, "IMPORTS", &edges, &edge_count),
        CBM_STORE_OK);

    bool saw_import = false;
    bool target_ok = false;
    for (int i = 0; i < edge_count; i++) {
        const char *props = edges[i].properties_json ? edges[i].properties_json : "";
        if (!strstr(props, "\"local_name\":\"CatService\"")) {
            continue;
        }
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        ASSERT_NOT_NULL(target);
        ASSERT_EQ(cbm_store_find_node_by_id(store, edges[i].target_id, target), CBM_STORE_OK);
        saw_import = true;
        target_ok = target->file_path && strcmp(target->file_path, service_path) == 0 &&
                    target->label && strcmp(target->label, "Module") == 0;
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);

    ASSERT_TRUE(saw_import);
    ASSERT_TRUE(target_ok);
    PASS();
}

/* An alias import that spells out `/index` keeps the `index` segment (the
 * alias branch of cbm_pipeline_resolve_module reads no extension there). It
 * must still reach lib/index.ts, not the lib Folder or a same-named node
 * elsewhere. */
TEST(ei_typescript_alias_import_spelling_index_targets_index_module) {
    static const char *index_path = "src/lib/index.ts";
    static const EILangFile f[] = {
        {"tsconfig.json",
         "{\"compilerOptions\":{\"baseUrl\":\"./\",\"paths\":{\"@app/*\":[\"src/*\"]}}}\n"},
        {"src/lib/index.ts", "export function libFn(): number {\n"
                             "  return 1;\n"
                             "}\n"},
        {"src/other/index.ts", "export function libFn(): number {\n"
                               "  return 2;\n"
                               "}\n"},
        {"src/app.ts", "import { libFn } from \"@app/lib/index\";\n"
                       "export function run(): number {\n"
                       "  return libFn();\n"
                       "}\n"},
    };

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int64_t app_id = ei_node_id_for_file_label(store, lp.project, "src/app.ts", "File");
    ASSERT_GT(app_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(cbm_store_find_edges_by_source_type(store, app_id, "IMPORTS", &edges, &edge_count),
              CBM_STORE_OK);

    bool saw_import = false;
    bool target_ok = false;
    for (int i = 0; i < edge_count; i++) {
        const char *props = edges[i].properties_json ? edges[i].properties_json : "";
        if (!strstr(props, "\"local_name\":\"libFn\"")) {
            continue;
        }
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        ASSERT_NOT_NULL(target);
        ASSERT_EQ(cbm_store_find_node_by_id(store, edges[i].target_id, target), CBM_STORE_OK);
        saw_import = true;
        target_ok = target->file_path && strcmp(target->file_path, index_path) == 0;
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);

    ASSERT_TRUE(saw_import);
    ASSERT_TRUE(target_ok);
    PASS();
}

/* `export * as ns from './m'` keeps the module dependency: one IMPORTS edge
 * from the barrel, named `ns`, of the namespace kind (no name of m is walked
 * through it), also with a comment between the words. */
TEST(ei_typescript_namespace_reexport_keeps_imports_edge) {
    static const EILangFile f[] = {
        {"src/m.ts", "export function one(): number {\n"
                     "  return 1;\n"
                     "}\n"},
        {"src/barrel.ts", "export * as ns from './m';\n"
                          "export * as /* c */ other from './m';\n"},
    };

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);

    int64_t barrel_id = ei_node_id_for_file_label(store, lp.project, "src/barrel.ts", "File");
    ASSERT_GT(barrel_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(cbm_store_find_edges_by_source_type(store, barrel_id, "IMPORTS", &edges, &edge_count),
              CBM_STORE_OK);
    int named = 0;
    for (int i = 0; i < edge_count; i++) {
        const char *props = edges[i].properties_json ? edges[i].properties_json : "";
        bool ns = strstr(props, "\"local_name\":\"ns\"") != NULL;
        bool other = strstr(props, "\"local_name\":\"other\"") != NULL;
        named += (ns || other) && strstr(props, "\"reexport\":\"namespace\"") ? 1 : 0;
    }
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);

    ASSERT_EQ(named, 2);
    PASS();
}

/* An import that spells the module extension of a dotted name gets that
 * file, not the shorter file beside it: ~/tokens.css.ts is tokens.css.ts
 * (never tokens.css), and ~/worker.task.mjs.ts is worker.task.mjs.ts (never
 * worker.task.mjs). */
TEST(ei_typescript_alias_import_spelled_ext_on_dotted_name) {
    static const EILangFile f[] = {
        {"tsconfig.json",
         "{\"compilerOptions\":{\"baseUrl\":\".\",\"paths\":{\"~/*\":[\"src/*\"]}}}\n"},
        {"src/tokens.css", ":root { --gap: 4px; }\n"},
        {"src/tokens.css.ts", "export const tokens = { gap: 4 };\n"},
        {"src/worker.task.mjs", "export function run() {}\n"},
        {"src/worker.task.mjs.ts", "export function typedRun(): void {}\n"},
        {"src/a.ts", "import { tokens } from '~/tokens.css.ts';\nexport const a = tokens;\n"},
        {"src/b.ts", "import { typedRun } from '~/worker.task.mjs.ts';\nexport const b = typedRun;\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"src/a.ts", "src/tokens.css.ts"},
        {"src/b.ts", "src/worker.task.mjs.ts"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 2, "Module"));
    PASS();
}

#ifndef _WIN32
/* A `?` in a folder name is part of the path, not a bundler query: the alias
 * import ~/dir?name/file names src/dir?name/file.ts, never src/dir.ts.
 * Windows file names cannot hold `?`. */
TEST(ei_typescript_alias_import_keeps_question_mark_folder) {
    static const EILangFile f[] = {
        {"tsconfig.json",
         "{\"compilerOptions\":{\"baseUrl\":\".\",\"paths\":{\"~/*\":[\"src/*\"]}}}\n"},
        {"src/dir?name/file.ts", "export const wanted = 1;\n"},
        {"src/dir.ts", "export const decoy = 2;\n"},
        {"src/user.ts", "import { wanted } from '~/dir?name/file';\n"
                        "export const u = wanted;\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"src/user.ts", "src/dir?name/file.ts"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 1, "Module"));
    PASS();
}
#endif

/* The alias branch keeps a dotted basename, but an alias import of a non-JS
 * file still names that file: `~/styles/globals.css` and the bundler query
 * form `~/styles.css?url` reach the CSS modules, not src/styles/css.ts or the
 * unrelated `css` function a last-segment guess finds. A dotted name that is
 * itself a module stays whole: theme.css.ts imported as `~/theme.css` or
 * `~/theme.css.ts`, and `~/cats/cat.service`. Explicit .mjs/.cjs/.mts/.cts/.json imports
 * drop their module extension even beside a dotted TypeScript module. The
 * reverse import ~/styles/css still names src/styles/css.ts, and ~/cat.service
 * must keep its basename even with src/cat/service.ts alongside it. A file
 * that exists under the imported name wins over a dotted module beside it
 * (tokens.css over tokens.css.ts), and a #fragment does not hide the
 * extension (~/tokens.css#frag from another folder, with unrelated functions
 * named like its segments). */
TEST(ei_typescript_alias_import_non_js_file_targets_its_module) {
    static const EILangFile f[] = {
        {"tsconfig.json",
         "{\"compilerOptions\":{\"baseUrl\":\".\",\"paths\":{\"~/*\":[\"src/*\"]}}}\n"},
        {"src/styles/globals.css", "body { margin: 0; }\n"},
        {"src/styles.css", "html { color: black; }\n"},
        {"src/styles/css.ts", "export const decoy = 1;\n"},
        {"src/cat.service.ts", "export const cat = 1;\n"},
        {"src/cat/service.ts", "export const decoy = 2;\n"},
        {"src/theme.css.ts", "export const vars = { gap: 4 };\n"},
        {"src/worker.task.mjs", "export function run() {}\n"},
        {"src/worker.task.mjs.ts", "export function other() {}\n"},
        {"src/helper.task.cjs", "exports.helper = function() {};\n"},
        {"src/typed.task.mts", "export function typed() {}\n"},
        {"src/compat.task.cts", "export function compat() {}\n"},
        {"src/config.task.json", "{\"gap\":4}\n"},
        {"src/cats/cat.service.ts", "export class CatService {\n"
                                    "  findAll(): string[] { return []; }\n"
                                    "}\n"},
        {"src/lib/highlighter.ts", "export function css(): number { return 1; }\n"
                                   "export function service(): number { return 2; }\n"},
        {"src/app.ts", "import '~/styles/globals.css';\n"
                       "import appCss from '~/styles.css?url';\n"
                       "import { run } from '~/worker.task.mjs';\n"
                       "import { helper } from '~/helper.task.cjs';\n"
                       "import { typed } from '~/typed.task.mts';\n"
                       "import { compat } from '~/compat.task.cts';\n"
                       "import config from '~/config.task.json';\n"
                       "import { CatService } from '~/cats/cat.service';\n"
                       "export function app(): unknown[] { return [appCss, CatService]; }\n"},
        {"src/panel.ts", "import { vars } from '~/theme.css';\n"
                         "export function panel(): number { return vars.gap; }\n"},
        {"src/card.ts", "import { vars } from '~/theme.css.ts';\n"
                        "export function card(): number { return vars.gap; }\n"},
        {"src/plain.ts", "import appCss from '~/styles.css';\n"},
        {"src/nested.ts", "import { decoy } from '~/styles/css';\n"},
        {"src/cat-user.ts", "import { cat } from '~/cat.service';\n"},
        {"src/tokens.css", "a { gap: 4px; }\n"},
        {"src/tokens.css.ts", "export const tokens = 4;\n"},
        {"src/tokens-plain.ts", "import tokensCss from '~/tokens.css';\n"},
        {"src/tokens-url.ts", "import tokensUrl from '~/tokens.css?url';\n"},
        {"aaa/decoy.ts", "export function tokens(): number { return 1; }\n"
                         "export function frag(): number { return 2; }\n"},
        {"apps/frag.ts", "import tokensFrag from '~/tokens.css#frag';\n"},
        {"src/lib/worker.ts", "export const w = 1;\n"},
        {"src/worker-user.ts", "import W from '~/lib/worker.ts?worker';\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"src/app.ts", "src/styles/globals.css"},    {"src/app.ts", "src/styles.css"},
        {"src/app.ts", "src/cats/cat.service.ts"},   {"src/app.ts", "src/worker.task.mjs"},
        {"src/app.ts", "src/helper.task.cjs"},       {"src/app.ts", "src/typed.task.mts"},
        {"src/app.ts", "src/compat.task.cts"},       {"src/app.ts", "src/config.task.json"},
        {"src/panel.ts", "src/theme.css.ts"},        {"src/card.ts", "src/theme.css.ts"},
        {"src/plain.ts", "src/styles.css"},          {"src/nested.ts", "src/styles/css.ts"},
        {"src/cat-user.ts", "src/cat.service.ts"},   {"src/tokens-plain.ts", "src/tokens.css"},
        {"src/tokens-url.ts", "src/tokens.css"},     {"apps/frag.ts", "src/tokens.css"},
        {"src/worker-user.ts", "src/lib/worker.ts"},
    };

    ASSERT_TRUE(ei_file_edges_match(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                    (int)(sizeof(want) / sizeof(want[0])), 17, "Module"));
    PASS();
}

/* TypeScript: default import `import helper from './util'`. */
TEST(ei_typescript_default_import) {
    static const EILangFile f[] = {
        {"util.ts", "export default function helper(x: number): number { return x + 1; }\n"},
        {"main.ts", "import helper from './util';\n\n"
                    "export function run(y: number): number { return helper(y); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: namespace import `import * as util from './util'`. */
TEST(ei_typescript_namespace_import) {
    static const EILangFile f[] = {
        {"util.ts", "export const VALUE = 42;\n"
                    "export function compute(x: number): number { return x * VALUE; }\n"},
        {"main.ts", "import * as util from './util';\n\n"
                    "export function run(): number { return util.compute(util.VALUE); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: aliased named import `import { helper as h } from './util'`. */
TEST(ei_typescript_aliased_import) {
    static const EILangFile f[] = {
        {"util.ts", "export function helper(x: number): number { return x + 1; }\n"},
        {"main.ts", "import { helper as h } from './util';\n\n"
                    "export function run(y: number): number { return h(y); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: multi-name import `import { a, b } from './ops'`. */
TEST(ei_typescript_multi_names_import) {
    static const EILangFile f[] = {
        {"ops.ts", "export function add(a: number, b: number): number { return a + b; }\n"
                   "export function mul(a: number, b: number): number { return a * b; }\n"},
        {"client.ts",
         "import { add, mul } from './ops';\n\n"
         "export function run(x: number, y: number): number { return add(x, mul(x, y)); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: subdirectory import `import { fn } from './pkg/util'`. */
TEST(ei_typescript_subdir_import) {
    static const EILangFile f[] = {
        {"pkg/util.ts", "export function fn(x: number): number { return x; }\n"},
        {"main.ts", "import { fn } from './pkg/util';\n\n"
                    "export function run(y: number): number { return fn(y); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: re-export `export { fn } from './util'`. */
TEST(ei_typescript_re_export) {
    static const EILangFile f[] = {
        {"util.ts", "export function fn(x: number): number { return x; }\n"},
        {"index.ts", "export { fn } from './util';\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* TypeScript: `import type { T } from './types'` (type-only import). */
TEST(ei_typescript_type_import) {
    static const EILangFile f[] = {
        {"types.ts", "export interface Config { value: number; }\n"},
        {"main.ts", "import type { Config } from './types';\n\n"
                    "export function run(c: Config): number { return c.value; }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Edges of `edge_type` from any node of `from_file` into any node of
 * `to_file`; -1 on a store error. */
static int ei_file_to_file_edges(cbm_store_t *store, const char *project, const char *from_file,
                                 const char *to_file, const char *edge_type) {
    cbm_node_t *targets = NULL;
    int target_count = 0;
    if (cbm_store_find_nodes_by_file(store, project, to_file, &targets, &target_count) !=
        CBM_STORE_OK) {
        return -1;
    }
    int n = 0;
    for (int i = 0; i < target_count; i++) {
        cbm_edge_t *edges = NULL;
        int edge_count = 0;
        if (cbm_store_find_edges_by_target_type(store, targets[i].id, edge_type, &edges,
                                                &edge_count) != CBM_STORE_OK) {
            continue;
        }
        for (int j = 0; j < edge_count; j++) {
            cbm_node_t source;
            memset(&source, 0, sizeof(source));
            if (cbm_store_find_node_by_id(store, edges[j].source_id, &source) == CBM_STORE_OK) {
                n += source.file_path && strcmp(source.file_path, from_file) == 0;
                cbm_node_free_fields(&source);
            }
        }
        cbm_store_free_edges(edges, edge_count);
    }
    cbm_store_free_nodes(targets, target_count);
    return n;
}

/* An ECMAScript import names one file (`./x`, `../x`, a tsconfig/jsconfig
 * alias) or a package outside the tree (a `node:` URL, a Node builtin, a
 * dependency a package.json declares from a registry). When that file has no
 * node, or the package is not in the tree, the import binds nothing. Main's
 * name fallbacks bound each of them to an unrelated project definition: the
 * symbol-name fallback took a trailing segment of the specifier (`./App.vue`
 * absent -> a test's App, `node:assert/strict` -> a spec's assert, `connect`
 * -> the project's own connect, a missing `@app/lib/helper.util` -> helper),
 * and the sibling-file fallback took the file beside the importer (`ws` ->
 * ws.ts, `fs` -> fs.ts). Each such IMPORTS edge then fed an import_map CALLS
 * edge. The controls must keep binding: a present dotted alias module (#2975),
 * a workspace package declared `workspace:*`, a relative module, a relative
 * `.vue` file, and a relative module in a dot-directory (`.theme`, as vite's
 * `.vitepress`), whose Module QN drops the dot so Strategy 1 cannot reach it.
 * `pad` above MIN_FILES_FOR_PARALLEL(50) runs the same fixture through the
 * parallel pipeline. */
static int ei_es_unbound_import_case(int pad) {
    enum { EI_ES_BASE = 16, EI_ES_MAX = EI_ES_BASE + 64 };
    static char names[EI_ES_MAX][32];
    static const char importer[] = "src/server/index.ts";
    EILangFile f[EI_ES_MAX];
    int n = 0;
    f[n++] =
        (EILangFile){"package.json", "{\"name\":\"fx-app\",\"private\":true,\"dependencies\":{"
                                     "\"ws\":\"^8.18.0\",\"connect\":\"^3.7.0\",\"@fx/shared\":"
                                     "\"workspace:*\"}}\n"};
    f[n++] = (EILangFile){"tsconfig.json",
                          "{\"compilerOptions\":{\"baseUrl\":\".\",\"paths\":{\"@app/*\":"
                          "[\"src/*\"]}}}\n"};
    f[n++] = (EILangFile){"packages/shared/package.json",
                          "{\"name\":\"@fx/shared\",\"main\":\"src/index.ts\"}\n"};
    f[n++] = (EILangFile){"packages/shared/src/index.ts",
                          "export function sharedHelper(): number {\n  return 1;\n}\n"};
    f[n++] = (EILangFile){"src/cats/cat.service.ts",
                          "export class CatService {\n  findAll(): string[] {\n"
                          "    return [];\n  }\n}\n"};
    f[n++] = (EILangFile){"src/server/ws.ts", "export class WebSocketServer {\n"
                                              "  close(): void {}\n}\n"};
    f[n++] = (EILangFile){"src/server/fs.ts",
                          "export function readFileSync(): string {\n  return \"\";\n}\n"};
    f[n++] = (EILangFile){"src/server/util.ts", "export function local(): number {\n"
                                                "  return 3;\n}\n"};
    f[n++] =
        (EILangFile){"src/server/Widget.vue", "<template><div /></template>\n<script>\n"
                                              "export default { name: \"Widget\" };\n</script>\n"};
    f[n++] = (EILangFile){"src/client/client.ts", "export function connect(): void {}\n"};
    f[n++] = (EILangFile){"src/tests/app.spec.ts", "export function App(): void {}\n"};
    f[n++] = (EILangFile){"src/tests/assert.spec.ts",
                          "export function assert(value: boolean): void {}\n"};
    f[n++] = (EILangFile){"src/other/misc.ts", "export function helper(): number {\n"
                                               "  return 2;\n}\n"};
    f[n++] = (EILangFile){importer, "import { WebSocketServer } from 'ws';\n"
                                    "import connect from 'connect';\n"
                                    "import { readFileSync } from 'fs';\n"
                                    "import assert from 'node:assert/strict';\n"
                                    "import { helper } from '@app/lib/helper.util';\n"
                                    "import App from './App.vue';\n"
                                    "import { CatService } from '@app/cats/cat.service';\n"
                                    "import { sharedHelper } from '@fx/shared';\n"
                                    "import { local } from './util';\n"
                                    "import Widget from './Widget.vue';\n\n"
                                    "export function start(): number {\n"
                                    "  assert(true);\n"
                                    "  connect();\n"
                                    "  readFileSync();\n"
                                    "  helper();\n"
                                    "  sharedHelper();\n"
                                    "  local();\n"
                                    "  new WebSocketServer();\n"
                                    "  new CatService();\n"
                                    "  return [App, Widget].length;\n"
                                    "}\n"};
    f[n++] = (EILangFile){"src/.theme/useTheme.ts", "export function useTheme(): number {\n"
                                                    "  return 4;\n}\n"};
    f[n++] = (EILangFile){"src/.theme/App.ts", "import { useTheme } from './useTheme';\n"
                                               "export const theme = useTheme();\n"};
    for (int i = 0; i < pad && n < EI_ES_MAX; i++) {
        snprintf(names[n], sizeof(names[n]), "pad/mod_%02d.ts", i);
        f[n] = (EILangFile){names[n], "export const filler = 0;\n"};
        n++;
    }
    static const struct {
        const char *file;
        const char *why;
    } decoys[] = {
        {"src/tests/app.spec.ts", "missing relative file ./App.vue"},
        {"src/other/misc.ts", "missing alias file @app/lib/helper.util"},
        {"src/server/ws.ts", "declared npm dependency 'ws' beside ws.ts"},
        {"src/client/client.ts", "declared npm dependency 'connect'"},
        {"src/server/fs.ts", "Node builtin 'fs' beside fs.ts"},
        {"src/tests/assert.spec.ts", "'node:assert/strict'"},
    };
    static const struct {
        const char *importer;
        const char *file;
        const char *why;
    } controls[] = {
        {importer, "src/cats/cat.service.ts", "present dotted alias module @app/cats/cat.service"},
        {importer, "packages/shared/src/index.ts", "workspace package @fx/shared"},
        {importer, "src/server/util.ts", "relative module ./util"},
        {importer, "src/server/Widget.vue", "relative file ./Widget.vue"},
        {"src/.theme/App.ts", "src/.theme/useTheme.ts", "relative module in a dot-directory"},
    };
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int ok = store != NULL;
    for (size_t i = 0; store && i < sizeof(decoys) / sizeof(decoys[0]); i++) {
        int imports = ei_file_to_file_edges(store, lp.project, importer, decoys[i].file, "IMPORTS");
        int calls = ei_file_to_file_edges(store, lp.project, importer, decoys[i].file, "CALLS");
        if (imports != 0 || calls != 0) {
            fprintf(stderr, "  [es-import pad=%d] %s: IMPORTS=%d CALLS=%d into %s (want 0/0)\n",
                    pad, decoys[i].why, imports, calls, decoys[i].file);
            ok = 0;
        }
    }
    for (size_t i = 0; store && i < sizeof(controls) / sizeof(controls[0]); i++) {
        int imports = ei_file_to_file_edges(store, lp.project, controls[i].importer,
                                            controls[i].file, "IMPORTS");
        if (imports != 1) {
            fprintf(stderr, "  [es-import pad=%d] control %s: IMPORTS=%d into %s (want 1)\n", pad,
                    controls[i].why, imports, controls[i].file);
            ok = 0;
        }
    }
    int shared_calls = store ? ei_file_to_file_edges(store, lp.project, importer,
                                                     "packages/shared/src/index.ts", "CALLS")
                             : -1;
    if (shared_calls < 1) {
        fprintf(stderr, "  [es-import pad=%d] control sharedHelper(): CALLS=%d (want >=1)\n", pad,
                shared_calls);
        ok = 0;
    }
    int total = store ? cbm_store_count_edges_by_type(store, lp.project, "IMPORTS") : -1;
    if (total != (int)(sizeof(controls) / sizeof(controls[0]))) {
        fprintf(stderr, "  [es-import pad=%d] IMPORTS total=%d (want %d)\n", pad, total,
                (int)(sizeof(controls) / sizeof(controls[0])));
        ok = 0;
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_es_import_of_missing_file_or_external_package_binds_nothing) {
    /* Both legs run before asserting so a failure diagnoses both drivers. */
    int sequential_ok = ei_es_unbound_import_case(0);
    int parallel_ok = ei_es_unbound_import_case(60);
    ASSERT_TRUE(sequential_ok);
    ASSERT_TRUE(parallel_ok);
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * GREEN GUARD — Go
 *
 * Go `import "mod/pkg"` resolves via the Go module resolver.  These MUST
 * stay GREEN.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Go: simple same-module cross-package import. */
TEST(ei_go_same_module_import) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/demo\n\ngo 1.21\n"},
        {"util/util.go", "package util\n\nfunc Helper(x int) int { return x + 1 }\n"},
        {"main.go", "package main\n\nimport \"example.com/demo/util\"\n\n"
                    "func main() { _ = util.Helper(1) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Go: grouped import block `import ( "pkg1"; "pkg2" )`. */
TEST(ei_go_grouped_import_block) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/grp\n\ngo 1.21\n"},
        {"math/math.go", "package math\n\nfunc Add(a, b int) int { return a + b }\n"},
        {"strutil/str.go", "package strutil\n\nfunc Join(a, b string) string { return a + b }\n"},
        {"main.go", "package main\n\nimport (\n"
                    "\t\"example.com/grp/math\"\n"
                    "\t\"example.com/grp/strutil\"\n)\n\n"
                    "func main() {\n"
                    "\t_ = math.Add(1, 2)\n"
                    "\t_ = strutil.Join(\"a\", \"b\")\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 4, "IMPORTS", 1));
    PASS();
}

/* Go: aliased import `import util "example.com/demo/util"`. */
TEST(ei_go_aliased_import) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/alias\n\ngo 1.21\n"},
        {"util/util.go", "package util\n\nfunc Helper(x int) int { return x + 1 }\n"},
        {"main.go", "package main\n\nimport u \"example.com/alias/util\"\n\n"
                    "func main() { _ = u.Helper(1) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Go: dot import `import . "example.com/demo/util"` (members into current ns). */
TEST(ei_go_dot_import) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/dot\n\ngo 1.21\n"},
        {"util/util.go", "package util\n\nfunc Helper(x int) int { return x + 1 }\n"},
        {"main.go", "package main\n\nimport . \"example.com/dot/util\"\n\n"
                    "func main() { _ = Helper(1) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Go: sub-package path import (multi-level directory). */
TEST(ei_go_subpackage_import) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/sub\n\ngo 1.21\n"},
        {"pkg/math/ops.go", "package math\n\nfunc Mul(a, b int) int { return a * b }\n"},
        {"main.go", "package main\n\nimport \"example.com/sub/pkg/math\"\n\n"
                    "func main() { _ = math.Mul(2, 3) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Go: blank import `import _ "example.com/demo/util"` (side-effects only). */
TEST(ei_go_blank_import) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/blank\n\ngo 1.21\n"},
        {"util/util.go", "package util\n\nfunc init() {}\n"},
        {"main.go", "package main\n\nimport _ \"example.com/blank/util\"\n\nfunc main() {}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Go: two files importing the same internal package (both should yield edges). */
TEST(ei_go_two_consumers_same_package) {
    static const EILangFile f[] = {
        {"go.mod", "module example.com/two\n\ngo 1.21\n"},
        {"util/util.go", "package util\n\nfunc Helper(x int) int { return x + 1 }\n"},
        {"a/a.go", "package a\n\nimport \"example.com/two/util\"\n\n"
                   "func Run() int { return util.Helper(1) }\n"},
        {"b/b.go", "package b\n\nimport \"example.com/two/util\"\n\n"
                   "func Run() int { return util.Helper(2) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 4, "IMPORTS", 2));
    PASS();
}

TEST(ei_go_import_never_binds_symbol) {
    /* #1934: a Go import path names a package, never a symbol. `os/exec` is
     * external (not in the graph), so the ONLY correct outcome is no edge —
     * but Strategy 3's symbol-name fallback matched the path's last segment
     * against any project definition named `exec` and bound the import to a
     * test harness's method. Exact count: the internal `util` import (edge 1,
     * via Strategy 1 → the package Folder) must be the whole IMPORTS
     * relation; the fallback edge onto harness.exec (reproduce-first RED:
     * count 2) must not exist. */
    static const EILangFile f[] = {
        {"go.mod", "module example.com/fxi\n\ngo 1.22\n"},
        {"util/util.go", "package util\n\nfunc Tag() string { return \"t\" }\n"},
        {"helper/harness.go", "package helper\n\ntype harness struct{ n int }\n\n"
                              "func (h *harness) exec(cmd string) error { return nil }\n"},
        /* Same-package decoy: the field-measured survivor bound os/exec to a
         * method in the IMPORTER'S OWN package (Strategy 1b's sibling-file
         * resolution accepts symbol labels too), so the fixture needs the
         * collision both cross-package and same-package. */
        {"app/aux.go", "package app\n\ntype runner struct{ n int }\n\n"
                       "func (r *runner) exec(cmd string) error { return nil }\n"},
        {"app/run.go", "package app\n\nimport (\n\t\"os/exec\"\n\n"
                       "\t\"example.com/fxi/util\"\n)\n\n"
                       "func Run() error {\n\t_ = util.Tag()\n"
                       "\treturn exec.Command(\"true\").Run()\n}\n"}};
    ASSERT_TRUE(ei_edge_count_is(f, 5, "IMPORTS", 1));
    PASS();
}

/* #2127 helper: inbound edges of `edge_type` onto the (single) node named
 * `name` with label `label`; -1 when that node is missing. */
static int ei_inbound_edges_on(cbm_store_t *store, const char *project, const char *name,
                               const char *label, const char *edge_type) {
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_name(store, project, name, &nodes, &count) != CBM_STORE_OK) {
        return -1;
    }
    int64_t id = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].label && strcmp(nodes[i].label, label) == 0) {
            id = nodes[i].id;
        }
    }
    cbm_store_free_nodes(nodes, count);
    if (id == 0) {
        return -1;
    }
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (cbm_store_find_edges_by_target_type(store, id, edge_type, &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    cbm_store_free_edges(edges, n);
    return n;
}

/* #2127: `from unittest.mock import patch` names an EXTERNAL module. Strategy
 * 1 cannot resolve it, and Strategy 3's symbol-name fallback bound the import
 * to the only project definition named `patch` — an unrelated REST view's
 * HTTP handler — so every patch(...) call became an import_map CALLS edge at
 * confidence 0.95 (and, once the import edge is gone, a unique_name edge; the
 * member form `mock.patch(...)` a suffix_match edge). A Python import path
 * names its module chain, so a symbol hit whose QN does not contain the chain
 * of an EXTERNAL import is not the imported thing. The true project import
 * (`from app.util import helper`) must keep both its IMPORTS and its CALLS
 * edge. `pad` > MIN_FILES_FOR_PARALLEL(50) runs the
 * same fixture through the parallel pipeline, so both drivers are covered. */
static int ei_py_external_import_case(int pad) {
    enum { EI_2127_BASE = 5, EI_2127_MAX = EI_2127_BASE + 64 };
    static char names[EI_2127_MAX][32];
    EILangFile f[EI_2127_MAX];
    int n = 0;
    f[n++] = (EILangFile){"app/views.py", "class PkgConfigView:\n"
                                          "    def get(self, request):\n        return 1\n\n"
                                          "    def patch(self, request):\n        return 2\n\n"
                                          "    def copy(self):\n        return 3\n"};
    f[n++] = (EILangFile){"app/util.py", "def helper():\n    return 1\n"};
    /* Recall pin: a PROJECT module re-exporting a name defined elsewhere
     * (`app.base` re-exports `app.errors.BoomError`) is an internal import;
     * its weak resolution is never judged by the #2127 guard. */
    f[n++] = (EILangFile){"app/errors.py", "class BoomError(Exception):\n    pass\n"};
    f[n++] = (EILangFile){"app/base.py", "from app.errors import BoomError\n"};
    f[n++] = (EILangFile){"tests/test_views.py", "import copy\n"
                                                 "from unittest import mock\n"
                                                 "from unittest.mock import patch\n"
                                                 "from app.base import BoomError\n"
                                                 "from app.util import helper\n\n\n"
                                                 "def test_something():\n"
                                                 "    mock.patch(\"app.views.other\")\n"
                                                 "    copy.copy(helper)\n"
                                                 "    if helper() > 1:\n"
                                                 "        raise BoomError()\n"
                                                 "    with patch(\"app.views.thing\"):\n"
                                                 "        return helper()\n"};
    for (int i = 0; i < pad && n < EI_2127_MAX; i++) {
        snprintf(names[n], sizeof(names[n]), "pad/mod_%02d.py", i);
        f[n] = (EILangFile){names[n], "def filler():\n    return 0\n"};
        n++;
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int bad_imports =
        store ? ei_inbound_edges_on(store, lp.project, "patch", "Method", "IMPORTS") : -1;
    int bad_calls = store ? ei_inbound_edges_on(store, lp.project, "patch", "Method", "CALLS") : -1;
    /* `import copy` (a plain module import of stdlib `copy`) is no project
     * method: neither the import nor `copy.copy(...)` may bind it. */
    bad_imports += store ? ei_inbound_edges_on(store, lp.project, "copy", "Method", "IMPORTS") : 0;
    bad_calls += store ? ei_inbound_edges_on(store, lp.project, "copy", "Method", "CALLS") : 0;
    int good_imports =
        store ? ei_inbound_edges_on(store, lp.project, "helper", "Function", "IMPORTS") : -1;
    int good_calls =
        store ? ei_inbound_edges_on(store, lp.project, "helper", "Function", "CALLS") : -1;
    int reexport_calls =
        store ? ei_inbound_edges_on(store, lp.project, "BoomError", "Class", "CALLS") : -1;
    int ok = bad_imports == 0 && bad_calls == 0 && good_imports >= 1 && good_calls >= 1 &&
             reexport_calls >= 1;
    if (!ok) {
        fprintf(stderr,
                "  [#2127 pad=%d] PkgConfigView.patch+copy IMPORTS=%d CALLS=%d (want 0/0); "
                "helper IMPORTS=%d CALLS=%d (want >=1/>=1); BoomError CALLS=%d (want >=1)\n",
                pad, bad_imports, bad_calls, good_imports, good_calls, reexport_calls);
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_py_external_import_never_binds_project_symbol) {
    /* Both legs run before asserting so a failure diagnoses both drivers. */
    int sequential_ok = ei_py_external_import_case(0);
    int parallel_ok = ei_py_external_import_case(60);
    ASSERT_TRUE(sequential_ok);
    ASSERT_TRUE(parallel_ok);
    PASS();
}

/* #3549: under a src/ layout, `from pkg import add_resource` (pkg/__init__.py
 * re-exports it from pkg/_context.py) misses the module resolver, which has no
 * src/ root, and Strategy 3's symbol-name fallback picked the lexicographically
 * smallest same-named hit: ComponentContext.add_resource, a method of a class
 * in pkg/_component.py. A class-body member is no module attribute, so no
 * import can name it; the call must reach the re-exported function. `pad` >
 * MIN_FILES_FOR_PARALLEL(50) covers the parallel pipeline too. */
static int ei_py_src_layout_reexport_case(int pad) {
    enum { EI_3549_BASE = 4, EI_3549_MAX = EI_3549_BASE + 64 };
    static char names[EI_3549_MAX][32];
    EILangFile f[EI_3549_MAX];
    int n = 0;
    f[n++] = (EILangFile){"src/pkg/__init__.py", "from ._context import add_resource\n"};
    f[n++] = (EILangFile){"src/pkg/_context.py", "def add_resource(value):\n    return value\n"};
    f[n++] = (EILangFile){"src/pkg/_component.py", "class ComponentContext:\n"
                                                   "    def add_resource(self, value):\n"
                                                   "        return value\n"};
    f[n++] = (EILangFile){"app.py", "from pkg import add_resource\n\n\n"
                                    "def main():\n"
                                    "    add_resource(\"hello\")\n"};
    for (int i = 0; i < pad && n < EI_3549_MAX; i++) {
        snprintf(names[n], sizeof(names[n]), "pad/mod_%02d.py", i);
        f[n] = (EILangFile){names[n], "def filler():\n    return 0\n"};
        n++;
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int bad_imports =
        store ? ei_inbound_edges_on(store, lp.project, "add_resource", "Method", "IMPORTS") : -1;
    int bad_calls =
        store ? ei_inbound_edges_on(store, lp.project, "add_resource", "Method", "CALLS") : -1;
    int good_calls =
        store ? ei_inbound_edges_on(store, lp.project, "add_resource", "Function", "CALLS") : -1;
    int ok = bad_imports == 0 && bad_calls == 0 && good_calls >= 1;
    if (!ok) {
        fprintf(stderr,
                "  [#3549 pad=%d] ComponentContext.add_resource IMPORTS=%d CALLS=%d (want 0/0); "
                "_context.add_resource CALLS=%d (want >=1)\n",
                pad, bad_imports, bad_calls, good_calls);
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_py_src_layout_reexport_never_binds_method_issue3549) {
    int sequential_ok = ei_py_src_layout_reexport_case(0);
    int parallel_ok = ei_py_src_layout_reexport_case(60);
    ASSERT_TRUE(sequential_ok);
    ASSERT_TRUE(parallel_ok);
    PASS();
}

/* ── Python: a call through a module or package ─────────────────────────────
 * `click.command()` names what the package exports as `command`, never the
 * method Group.command of a class inside it. The package may lie below a source
 * root (src/, lib/), at the repository root or be declared by a manifest, and
 * the name may come through several re-exports. `pad` above
 * MIN_FILES_FOR_PARALLEL(50) runs the same files through the parallel route. */
enum { EI_PKGCALL_PAD = 60, EI_PKGCALL_FILES = EI_PKGCALL_PAD + 32 };

/* A calling function of the fixture and the end of the QN its one CALLS edge
 * has; NULL: it has none. */
typedef struct {
    const char *caller;
    const char *target;
} EIPkgCall;

/* `type` edges out of the Function or Method `caller`; how many of them end on a node whose
 * QN ends with `suffix` in *to_suffix. -1 when the function is missing. */
static int ei_pkgcall_edges(cbm_store_t *store, const char *project, const char *type,
                            const char *caller, const char *suffix, int *to_suffix) {
    *to_suffix = 0;
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_name(store, project, caller, &nodes, &count) != CBM_STORE_OK) {
        return -1;
    }
    int64_t id = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].label && (strcmp(nodes[i].label, "Function") == 0 ||
                               (id == 0 && strcmp(nodes[i].label, "Method") == 0))) {
            id = nodes[i].id;
        }
    }
    cbm_store_free_nodes(nodes, count);
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (id == 0 ||
        cbm_store_find_edges_by_source_type(store, id, type, &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    for (int i = 0; i < n; i++) {
        cbm_node_t target = {0};
        if (suffix &&
            cbm_store_find_node_by_id(store, edges[i].target_id, &target) == CBM_STORE_OK &&
            target.qualified_name) {
            size_t ql = strlen(target.qualified_name);
            size_t sl = strlen(suffix);
            *to_suffix += ql >= sl && strcmp(target.qualified_name + ql - sl, suffix) == 0;
        }
        cbm_node_free_fields(&target);
    }
    cbm_store_free_edges(edges, n);
    return n;
}

static bool ei_pkgcall_right(cbm_store_t *store, const char *project, const char *title, int pad,
                             const EIPkgCall *want, int want_count) {
    bool ok = store != NULL;
    for (int i = 0; store && i < want_count; i++) {
        int hits = 0;
        int calls =
            ei_pkgcall_edges(store, project, "CALLS", want[i].caller, want[i].target, &hits);
        bool right = want[i].target ? calls >= 1 && hits == calls : calls == 0;
        if (!right) {
            fprintf(stderr, "  [%s pad=%d] %s(): %d CALLS, %d onto %s\n", title, pad,
                    want[i].caller, calls, hits, want[i].target ? want[i].target : "(want none)");
            ok = false;
        }
    }
    return ok;
}

static cbm_store_t *ei_pkgcall_index(EILangProj *lp, const EILangFile *files, int nfiles, int pad) {
    static char names[EI_PKGCALL_PAD][32];
    EILangFile f[EI_PKGCALL_FILES];
    int n = 0;
    for (int i = 0; i < nfiles; i++) {
        f[n++] = files[i];
    }
    for (int i = 0; i < pad && i < EI_PKGCALL_PAD; i++) {
        snprintf(names[i], sizeof(names[i]), "pad/mod_%02d.py", i);
        f[n++] = (EILangFile){names[i], "def filler():\n    return 0\n"};
    }
    return ei_index_files(lp, f, n);
}

static bool ei_pkgcall_case(const char *title, const EILangFile *files, int nfiles,
                            const EIPkgCall *want, int want_count, int pad) {
    EILangProj lp;
    cbm_store_t *store = ei_pkgcall_index(&lp, files, nfiles, pad);
    bool ok = ei_pkgcall_right(store, lp.project, title, pad, want, want_count);
    ei_cleanup(&lp, store);
    return ok;
}

/* Every name `core.Group` has as a method is also asked of the package. */
#define EI_PKGCALL_CORE                                                                        \
    "class Group:\n    def command(self, name):\n        return name\n\n"                      \
    "    def helper(self):\n        return 1\n\n    def exported(self):\n        return 2\n\n" \
    "    def only(self):\n        return 3\n"
#define EI_PKGCALL_DECO "def command(name):\n    return name\n"
#define EI_PKGCALL_APP                                                     \
    "import pkg\nfrom pkg import sub\nfrom pkg.core import Group\n\n\n"    \
    "def whole():\n    pkg.command('x')\n\n\n"                             \
    "def through_sub():\n    sub.command('x')\n\n\n"                       \
    "def local_import():\n    import pkg as p\n\n    p.command('x')\n\n\n" \
    "def no_such_name():\n    pkg.helper()\n\n\n"                          \
    "def bound_method():\n    pkg.exported()\n\n\n"                        \
    "def by_class():\n    Group.only(None)\n\n\n"                          \
    "def shadowed(sub):\n    pkg = Group()\n    pkg.only()\n"

static const EIPkgCall EI_PKGCALL_WANT[] = {
    {"whole", ".pkg.deco.command"},        {"through_sub", ".pkg.deco.command"},
    {"local_import", ".pkg.deco.command"}, {"no_such_name", NULL},
    {"bound_method", ".exported"},         {"by_class", ".pkg.core.Group.only"},
};
enum { EI_PKGCALL_WANTS = sizeof(EI_PKGCALL_WANT) / sizeof(EI_PKGCALL_WANT[0]) };

/* The package re-exports `command` in two steps, its subpackage in one;
 * `exported` is a method the package exports through a variable. */
#define EI_PKGCALL_PACKAGE(dir)                                                                  \
    {dir "pkg/__init__.py", "from .api import command\nfrom .state import exported\n"},          \
        {dir "pkg/api.py", "from .deco import command\n"}, {dir "pkg/core.py", EI_PKGCALL_CORE}, \
        {dir "pkg/deco.py", EI_PKGCALL_DECO},                                                    \
        {dir "pkg/state.py", "from .core import Group\n\n_default = Group()\n"                   \
                             "exported = _default.exported\n"},                                  \
        {dir "pkg/sub/__init__.py", "from ..deco import command\n"}, {                           \
        "tests/app.py", EI_PKGCALL_APP                                                           \
    }

TEST(ei_py_package_call_below_source_root) {
    static const EILangFile files[] = {EI_PKGCALL_PACKAGE("src/")};
    bool seq = ei_pkgcall_case("src", files, 7, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, 0);
    bool par = ei_pkgcall_case("src", files, 7, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

TEST(ei_py_package_call_at_repository_root) {
    static const EILangFile files[] = {EI_PKGCALL_PACKAGE("")};
    bool seq = ei_pkgcall_case("root", files, 7, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, 0);
    bool par = ei_pkgcall_case("root", files, 7, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* A manifest that declares the package makes its imports name the file
 * src/pkg/__init__.py, as click's pyproject.toml does. */
TEST(ei_py_package_call_declared_package) {
    static const EILangFile files[] = {
        {"pyproject.toml", "[project]\nname = \"pkg\"\nversion = \"1\"\n"},
        EI_PKGCALL_PACKAGE("src/")};
    bool seq = ei_pkgcall_case("declared", files, 8, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, 0);
    bool par =
        ei_pkgcall_case("declared", files, 8, EI_PKGCALL_WANT, EI_PKGCALL_WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* Which package a bare name means. Two services with a package of one name: each
 * file means the nearest, one equally near to both means none. A package inside
 * another is not importable by its last name (`helpers` is some installed
 * package), nor is a folder without an __init__.py (`plug`), and a module of the
 * standard library stays the library's (`logging`). */
TEST(ei_py_package_call_which_package) {
    static const EILangFile files[] = {
        {"a/pkg/__init__.py", "from .m import start as run\n"},
        {"a/pkg/m.py", "def start():\n    return 1\n"},
        {"a/tests/use.py", "import pkg\n\n\ndef in_a():\n    pkg.run()\n"},
        {"b/pkg/__init__.py", "from .m import start as run\n"},
        {"b/pkg/m.py", "def start():\n    return 2\n"},
        {"b/tests/use.py", "import pkg\n\n\ndef in_b():\n    pkg.run()\n"},
        {"c/use.py", "import pkg\n\n\ndef in_neither():\n    pkg.run()\n"},
        {"src/shop/__init__.py", ""},
        {"src/shop/helpers/__init__.py", "from .m import parse as load\n"},
        {"src/shop/helpers/m.py", "def parse(x):\n    return x\n"},
        {"data/plug/loader.py", "from .m import fetch as load\n"},
        {"data/plug/m.py", "def fetch():\n    return 1\n"},
        {"tools/logging/__init__.py", "from .m import decode as read\n"},
        {"tools/logging/m.py", "def decode(x):\n    return x\n"},
        {"use.py", "import helpers\nimport logging\nfrom plug import loader\n\n\n"
                   "def installed():\n    helpers.load(1)\n\n\n"
                   "def folder():\n    loader.load()\n\n\n"
                   "def standard():\n    logging.read('1')\n"}};
    static const EIPkgCall want[] = {{"in_a", ".a.pkg.m.start"}, {"in_b", ".b.pkg.m.start"},
                                     {"in_neither", NULL},       {"installed", NULL},
                                     {"folder", NULL},           {"standard", NULL}};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("which", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("which", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* A package that runs code after its imports keeps them, as long as nothing in
 * it can take the name away. `helper` has a fallback, `private` is not in the
 * __all__ of the module the star names, `pick` is chosen by a branch: all three
 * stay unknown, and the method of that name is no answer. So does `Tone`: the
 * second star brings it, the block may replace it. `High` is appended to the
 * __all__ of its module: which names that exports is not known, so a star takes
 * every public one. */
#define EI_SETTLED_CORE                                                       \
    "class Group:\n    def command(self):\n        return 1\n\n"               \
    "    def helper(self):\n        return 2\n\n"                             \
    "    def private(self):\n        return 3\n\n"                            \
    "    def pick(self):\n        return 4\n"
#define EI_SETTLED_INIT                                                       \
    "import logging\nimport sys\n\nfrom .api import command\n"                 \
    "from .shapes import *\nfrom .more import *\nfrom .extra import *\n"        \
    "from .slow import helper\n\n"                                           \
    "try:\n    from .fast import helper, Tone\nexcept ImportError:\n    pass\n\n" \
    "if sys.version_info >= (3, 11):\n    from .fast import pick\n"           \
    "else:\n    from .slow import pick\n\n"                                   \
    "logger = logging.getLogger(__name__)\n"
#define EI_SETTLED_APP                                                       \
    "import pkg\nfrom pkg import command as imported\n\n\n"                   \
    "def whole():\n    pkg.command()\n\n\ndef by_name():\n    imported()\n\n\n" \
    "def made():\n    shape = pkg.Shape()\n    shape.area()\n\n\n"             \
    "def overruled():\n    tone = pkg.Tone()\n    tone.ring()\n\n\n"           \
    "def appended():\n    high = pkg.High()\n    high.climb()\n\n\n"           \
    "def fallback():\n    pkg.helper()\n\n\n"                                 \
    "def not_exported():\n    pkg.private()\n\n\n"                            \
    "def by_version():\n    pkg.pick()\n"
/* clang-format off */
#define EI_SETTLED_PACKAGE(init)                                                            \
    {"src/pkg/__init__.py", init},                                                          \
    {"src/pkg/api.py", "from .deco import command\n\n\nclass Error(Exception):\n    pass\n"}, \
    {"src/pkg/core.py", EI_SETTLED_CORE},                                                   \
    {"src/pkg/deco.py", "def command():\n    return 1\n"},                                  \
    {"src/pkg/fast.py", "from outside.fast import helper, pick, Tone\n"},                   \
    {"src/pkg/slow.py", "from outside.slow import helper, pick\n"},                         \
    {"src/pkg/shapes.py", "from .deco import command as private\n\n__all__ = [\"Shape\"]\n" \
                          "\n\nclass Shape(Exception):\n    def area(self):\n        return 1\n"}, \
    {"src/pkg/more.py", "__all__ = [\"Tone\"]\n\n\nclass Tone(Exception):\n"                \
                        "    def ring(self):\n        return 1\n"},                         \
    {"src/pkg/extra.py", "__all__ = [\"Low\"]\n\n\nclass Low(Exception):\n    pass\n\n\n"    \
                         "class High(Low):\n    def climb(self):\n        return 1\n\n\n"      \
                         "__all__.append(\"High\")\n"},                                       \
    {"tests/app.py", EI_SETTLED_APP}
/* clang-format on */
static const EIPkgCall EI_SETTLED_WANT[] = {
    {"whole", ".pkg.deco.command"}, {"by_name", ".pkg.deco.command"},
    {"fallback", NULL},             {"not_exported", NULL},
    {"by_version", NULL},
};
enum { EI_SETTLED_WANTS = sizeof(EI_SETTLED_WANT) / sizeof(EI_SETTLED_WANT[0]) };

/* Whether `caller` reaches the method of the object it made: its class is known. */
static bool ei_settled_typed(cbm_store_t *store, const char *project, const char *caller,
                             const char *method) {
    int hits = 0;
    (void)ei_pkgcall_edges(store, project, "CALLS", caller, method, &hits);
    return hits == 1;
}

static bool ei_settled_shape(cbm_store_t *store, const char *project) {
    return ei_settled_typed(store, project, "made", ".pkg.shapes.Shape.area");
}

TEST(ei_py_package_call_after_an_effect) {
    static const EILangFile files[] = {EI_SETTLED_PACKAGE(EI_SETTLED_INIT)};
    enum { FILES = sizeof(files) / sizeof(files[0]) };
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, FILES);
    bool typed = store && ei_settled_shape(store, lp.project);
    bool overruled =
        store && ei_settled_typed(store, lp.project, "overruled", ".pkg.more.Tone.ring");
    bool appended =
        store && ei_settled_typed(store, lp.project, "appended", ".pkg.extra.High.climb");
    ei_cleanup(&lp, store);
    bool seq = ei_pkgcall_case("effect", files, FILES, EI_SETTLED_WANT, EI_SETTLED_WANTS, 0);
    bool par = ei_pkgcall_case("effect", files, FILES, EI_SETTLED_WANT, EI_SETTLED_WANTS,
                               EI_PKGCALL_PAD);
    ASSERT_TRUE(typed);
    ASSERT_FALSE(overruled);
    ASSERT_TRUE(appended);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* An edit of the package that may rebind the name takes the answer away from a
 * file that did not change, and the edit back gives it again. */
TEST(ei_py_package_call_unsettled_by_an_edit) {
    static const EILangFile files[] = {EI_SETTLED_PACKAGE(EI_SETTLED_INIT)};
    static const EILangFile open = {"src/pkg/__init__.py",
                                    EI_SETTLED_INIT "globals()['command'] = None\n"};
    static const EILangFile back = {"src/pkg/__init__.py", EI_SETTLED_INIT};
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, sizeof(files) / sizeof(files[0]));
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_pkgcall_right(store, lp.project, "new", 0, EI_SETTLED_WANT, EI_SETTLED_WANTS));
    store = ei_rewrite_and_reindex(&lp, store, &open);
    ASSERT_NOT_NULL(store);
    ASSERT_FALSE(ei_settled_shape(store, lp.project)); /* a guess may still find command */
    store = ei_rewrite_and_reindex(&lp, store, &back);
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_pkgcall_right(store, lp.project, "back", 0, EI_SETTLED_WANT, EI_SETTLED_WANTS));
    ASSERT_TRUE(ei_settled_shape(store, lp.project));
    ei_cleanup(&lp, store);
    PASS();
}

/* The table those imports are looked up in: the package of the name that shares
 * the most leading directories with the importing file, none when two share
 * equally many. A folder whose name sorts around the slash (`src-old`,
 * `src.bak`) is not below src/; a package inside a package is no top level. */
TEST(ei_py_top_package_lookup) {
    static char *const paths[] = {
        "src/pkg/__init__.py",    "svc/b/util/__init__.py", "src0/pkg/__init__.py",
        "src-old/pkg/__init__.py", "src/pkg/m.py",          "solo/deep/one/__init__.py",
        "src.bak/pkg/__init__.py", "svc/a/util/__init__.py", "src/pkg/inner/__init__.py",
        "odd/x__init__.py"};
    static const struct {
        const char *from;
        const char *module;
        const char *dir; /* what the module path stands for, NULL: unknown */
    } want[] = {{"src/app/use.py", "pkg", "src/pkg"},
                {"src/use.py", "pkg", "src/pkg"},
                {"src/pkg/m.py", "pkg.m", "src/pkg/m"},
                {"src-old/use.py", "pkg", "src-old/pkg"},
                {"src.bak/a/b/use.py", "pkg as p", "src.bak/pkg"},
                {"tests/use.py", "pkg", NULL},
                {"svc/a/x/use.py", "util", "svc/a/util"},
                {"svc/use.py", "util", NULL},
                {"svc/c/use.py", "util", NULL},
                {"use.py", "one.two", "solo/deep/one/two"},
                {"use.py", "deep", NULL},
                {"use.py", "inner", NULL},
                {"use.py", "odd", NULL}};
    enum { PATHS = sizeof(paths) / sizeof(paths[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    cbm_file_info_t files[PATHS] = {0};
    for (int i = 0; i < PATHS; i++) {
        files[i].rel_path = paths[i];
    }
    ASSERT_NULL(cbm_python_packages_new(files + 4, 1)); /* a module alone: no package */
    cbm_python_packages_t *packages = cbm_python_packages_new(files, PATHS);
    ASSERT_NOT_NULL(packages);
    int wrong = 0;
    for (int i = 0; i < WANTS; i++) {
        char *got = cbm_pipeline_python_import_qn(packages, "p", want[i].from, want[i].module);
        char *exp = want[i].dir ? cbm_pipeline_fqn_folder("p", want[i].dir) : NULL;
        if ((got == NULL) != (exp == NULL) || (got && strcmp(got, exp) != 0)) {
            printf("  %s in %s: got %s, want %s\n", want[i].module, want[i].from,
                   got ? got : "none", exp ? exp : "none");
            wrong++;
        }
        free(got);
        free(exp);
    }
    cbm_python_packages_free(packages);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* Base-class helper: INHERITS edges out of the (single) Class named `src`
 * (return value), and how many land on a node whose QN ends with
 * `want_qn_suffix` (*to_want); -1 when the class is missing. */
static int ei_inherits_out(cbm_store_t *store, const char *project, const char *src,
                           const char *want_qn_suffix, int *to_want) {
    *to_want = 0;
    cbm_node_t *nodes = NULL;
    int count = 0;
    if (cbm_store_find_nodes_by_name(store, project, src, &nodes, &count) != CBM_STORE_OK) {
        return -1;
    }
    int64_t id = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].label && strcmp(nodes[i].label, "Class") == 0) {
            id = nodes[i].id;
        }
    }
    cbm_store_free_nodes(nodes, count);
    if (id == 0) {
        return -1;
    }
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (cbm_store_find_edges_by_source_type(store, id, "INHERITS", &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    size_t wl = strlen(want_qn_suffix);
    for (int i = 0; i < n; i++) {
        cbm_node_t tgt = {0};
        if (cbm_store_find_node_by_id(store, edges[i].target_id, &tgt) == CBM_STORE_OK &&
            tgt.qualified_name) {
            size_t ql = strlen(tgt.qualified_name);
            if (ql >= wl && strcmp(tgt.qualified_name + ql - wl, want_qn_suffix) == 0) {
                (*to_want)++;
            }
        }
        cbm_node_free_fields(&tgt);
    }
    cbm_store_free_edges(edges, n);
    return n;
}

/* Count one exact method-to-method OVERRIDE in this fixture's testcases.py.
 * Missing endpoints or a failed edge query are fixture failures, not zero. */
static int ei_testcases_override(cbm_store_t *store, const char *project, const char *source,
                                 const char *target) {
    char source_qn[512];
    char target_qn[512];
    snprintf(source_qn, sizeof(source_qn), "%s.pkg.test.testcases.%s", project, source);
    snprintf(target_qn, sizeof(target_qn), "%s.pkg.test.testcases.%s", project, target);
    cbm_node_t src = {0};
    cbm_node_t tgt = {0};
    int found_src = cbm_store_find_node_by_qn(store, project, source_qn, &src);
    int found_tgt = cbm_store_find_node_by_qn(store, project, target_qn, &tgt);
    int matches = -1;
    if (found_src == CBM_STORE_OK && found_tgt == CBM_STORE_OK) {
        cbm_edge_t *edges = NULL;
        int count = 0;
        if (cbm_store_find_edges_by_source_type(store, src.id, "OVERRIDE", &edges, &count) ==
            CBM_STORE_OK) {
            matches = 0;
            for (int i = 0; i < count; i++) {
                matches += edges[i].target_id == tgt.id;
            }
        }
        cbm_store_free_edges(edges, count);
    }
    cbm_node_free_fields(&src);
    cbm_node_free_fields(&tgt);
    return matches;
}

/* The django shape (django/test/testcases.py): `class SimpleTestCase(
 * unittest.TestCase)` names the STDLIB base through `import unittest`, an
 * external module. The registry fell through to a short-name strategy and
 * bound it to the project's own `TestCase` -- which itself descends from
 * SimpleTestCase, so the graph grew an inheritance CYCLE
 * (SimpleTestCase -> TestCase -> TransactionTestCase -> SimpleTestCase) and a
 * fabricated OVERRIDE (SimpleTestCase.setUp -> TestCase.setUp). Same family
 * as #2127: a name bound by an external import can never denote a same-named
 * project symbol. Controls: the project bases (same-module, relative
 * `from .testcases import TestCase`, dotted `pkg.test.models.Base` through a
 * project `import`) keep their edge. `pad` > MIN_FILES_FOR_PARALLEL(50) runs
 * the parallel resolver; 0 the sequential one. */
static int ei_py_external_base_case(int pad) {
    enum { EI_BASE_FIXED = 7, EI_BASE_MAX = EI_BASE_FIXED + 64 };
    static char names[EI_BASE_MAX][32];
    EILangFile f[EI_BASE_MAX];
    int n = 0;
    f[n++] = (EILangFile){"pkg/__init__.py", ""};
    f[n++] = (EILangFile){"pkg/test/__init__.py", ""};
    f[n++] = (EILangFile){"pkg/test/testcases.py", "import unittest\n\n\n"
                                                   "class SimpleTestCase(unittest.TestCase):\n"
                                                   "    def setUp(self):\n        pass\n\n\n"
                                                   "class TransactionTestCase(SimpleTestCase):\n"
                                                   "    pass\n\n\n"
                                                   "class TestCase(TransactionTestCase):\n"
                                                   "    def setUp(self):\n        pass\n"};
    f[n++] = (EILangFile){"pkg/test/models.py", "class Base:\n    pass\n"};
    f[n++] = (EILangFile){"pkg/test/suite.py", "import pkg.test.models\n"
                                               "from .testcases import TestCase\n\n\n"
                                               "class RelativeUser(TestCase):\n    pass\n\n\n"
                                               "class DottedLocal(pkg.test.models.Base):\n"
                                               "    pass\n"};
    f[n++] = (EILangFile){"pkg/test/stdbare.py", "from unittest import TestCase\n\n\n"
                                                 "class BareStd(TestCase):\n    pass\n"};
    f[n++] = (EILangFile){"pkg/test/stdalias.py", "import unittest as ut\n\n\n"
                                                  "class AliasStd(ut.TestCase):\n    pass\n"};
    for (int i = 0; i < pad && n < EI_BASE_MAX; i++) {
        snprintf(names[n], sizeof(names[n]), "pad/mod_%02d.py", i);
        f[n] = (EILangFile){names[n], "def filler():\n    return 0\n"};
        n++;
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int w = 0;
    int simple = store ? ei_inherits_out(store, lp.project, "SimpleTestCase", ".TestCase", &w) : -1;
    int bare = store ? ei_inherits_out(store, lp.project, "BareStd", ".TestCase", &w) : -1;
    int alias = store ? ei_inherits_out(store, lp.project, "AliasStd", ".TestCase", &w) : -1;
    int w_tx = 0;
    int w_tc = 0;
    int w_rel = 0;
    int w_dot = 0;
    int tx = store ? ei_inherits_out(store, lp.project, "TransactionTestCase",
                                     "testcases.SimpleTestCase", &w_tx)
                   : -1;
    int tc = store ? ei_inherits_out(store, lp.project, "TestCase", "testcases.TransactionTestCase",
                                     &w_tc)
                   : -1;
    int rel = store
                  ? ei_inherits_out(store, lp.project, "RelativeUser", "testcases.TestCase", &w_rel)
                  : -1;
    int dot = store ? ei_inherits_out(store, lp.project, "DottedLocal", "models.Base", &w_dot) : -1;
    int overrides = store ? cbm_store_count_edges_by_type(store, lp.project, "OVERRIDE") : -1;
    /* #1278: TransactionTestCase declares no setUp. The nearest declaring
     * project ancestor of TestCase.setUp is SimpleTestCase.setUp. The missing
     * external INHERITS edge must still forbid the reverse override. */
    int forward = store ? ei_testcases_override(store, lp.project, "TestCase.setUp",
                                                "SimpleTestCase.setUp")
                        : -1;
    int reverse = store ? ei_testcases_override(store, lp.project, "SimpleTestCase.setUp",
                                                "TestCase.setUp")
                        : -1;
    int ok = simple == 0 && bare == 0 && alias == 0 && tx == 1 && w_tx == 1 && tc == 1 &&
             w_tc == 1 && rel == 1 && w_rel == 1 && dot == 1 && w_dot == 1 && overrides == 1 &&
             forward == 1 && reverse == 0;
    if (!ok) {
        fprintf(stderr,
                "  [py-ext-base pad=%d] external bases SimpleTestCase=%d BareStd=%d AliasStd=%d "
                "(want 0/0/0); project bases Transaction=%d/%d TestCase=%d/%d Relative=%d/%d "
                "Dotted=%d/%d (want 1/1 each); OVERRIDE=%d (want 1); "
                "forward=%d reverse=%d (want 1/0)\n",
                pad, simple, bare, alias, tx, w_tx, tc, w_tc, rel, w_rel, dot, w_dot, overrides,
                forward, reverse);
    }
    ei_cleanup(&lp, store);
    return ok;
}

/* Import aliases and lists outside Python, on both routes: a Kotlin alias leads
 * to the class or function it renames; a Julia name imported from a package
 * outside the project is no function that adds to that package; a Haskell
 * module alias is no constructor of the same letter, though the module holds a
 * type of its own name. */
TEST(ei_import_aliases_and_lists_lead_where_they_say) {
    static const EILangFile files[] = {
        {"D.kt", "package a.b\n\nclass D { fun run() {} }\nfun help() {}\n"},
        {"E.kt", "package c.d\n\nclass D { fun run() {} }\nfun help() {}\n"},
        {"U.kt", "package u\n\nimport c.d.D as E\nimport c.d.help as h2\n\n"
                 "fun kt_class(e: E) { e.run() }\nfun kt_constructor() { E() }\n"
                 "fun kt_function() { h2() }\n"},
        {"adds.jl", "function MLUtils.getobs(x)\n    x\nend\n"},
        {"tools.jl", "module Tools\nfunction polish(x)\n    x\nend\nend\n"},
        {"use.jl", "using MLUtils: mapobs\nusing Tools: polish, other\n\n"
                   "function jl_outside(x)\n    mapobs(x)\nend\n\n"
                   "function jl_inside(x)\n    polish(x)\nend\n"},
        {"lib/src/Data/Tool.hs", "module Data.Tool where\n\nnewtype Tool = Tool Int\n"},
        {"Main.hs", "module Main where\n\nimport qualified Data.Tool as S\n\n"
                    "hs_constructor x = S x\n"}};
    static const EIPkgCall want[] = {{"kt_class", ".E.D.run"},
                                     {"kt_constructor", ".E.D"},
                                     {"kt_function", ".E.help"},
                                     {"jl_outside", NULL},
                                     {"jl_inside", ".polish"},
                                     {"hs_constructor", NULL}};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("import aliases", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("import aliases", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* A guess by name alone from production code never means a test: `sessions()` is
 * a local variable, `self.clock` some object with the fake's method name. A test
 * may still be bound that way, an import of test code is no guess, and a guess
 * onto production code stays. */
TEST(ei_py_name_guess_does_not_lead_into_tests) {
    static const EILangFile files[] = {
        {"shop/db.py", "from vendor import make_sessions\n\n\n"
                       "def open_session(engine):\n    sessions = make_sessions(engine)\n"
                       "    return sessions()\n"},
        {"shop/monitor.py", "class Monitor:\n    def __init__(self, clock, codec):\n"
                            "        self.clock = clock\n        self.codec = codec\n\n"
                            "    def tick(self):\n        return self.clock.current_tick()\n\n"
                            "    def pack(self):\n        return self.codec.encode_order()\n"},
        {"shop/codec.py", "class Codec:\n    def encode_order(self):\n        return b''\n"},
        {"scripts/seed.py", "from tests.factories import make_order\n\n\n"
                            "def seed():\n    return make_order()\n"},
        {"tests/__init__.py", ""},
        {"tests/factories.py", "def make_order():\n    return {}\n"},
        {"tests/test_db.py", "def sessions():\n    return None\n"},
        {"tests/test_clock.py",
         "class FakeClock:\n    def current_tick(self):\n        return 1\n"},
        {"tests/test_other.py", "class Case:\n    def check_tick(self):\n"
                                "        return self.clock.current_tick()\n"}};
    static const EIPkgCall want[] = {{"open_session", NULL},
                                     {"tick", NULL},
                                     {"pack", ".Codec.encode_order"},
                                     {"seed", ".tests.factories.make_order"},
                                     {"check_tick", ".FakeClock.current_tick"}};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("into tests", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("into tests", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* The refused guess takes only its CALLS edge: a request built by an outside
 * library still names its Route. The parallel route alone reads a URL that is
 * not the first argument. */
TEST(ei_py_name_guess_into_tests_keeps_the_route) {
    static char names[EI_PKGCALL_PAD][32];
    static const EIPkgCall want[] = {{"build_request", NULL}};
    EILangFile f[EI_PKGCALL_PAD + 2] = {
        {"sdk/auth.py",
         "import httpx2\n\n\nclass Exchange:\n    def build_request(self):\n"
         "        return httpx2.Request(\"POST\", f\"{self.base_url}/v1/oauth2/token\")\n"},
        {"tests/test_catalog.py", "class Request:\n    pass\n"}};
    for (int i = 0; i < EI_PKGCALL_PAD; i++) {
        snprintf(names[i], sizeof(names[i]), "pad/mod_%02d.py", i);
        f[i + 2] = (EILangFile){names[i], "def filler():\n    return 0\n"};
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, EI_PKGCALL_PAD + 2);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ(cbm_store_count_edges_by_type(store, lp.project, "HTTP_CALLS"), 1);
    ASSERT_TRUE(ei_pkgcall_right(store, lp.project, "route", EI_PKGCALL_PAD, want, 1));
    ei_cleanup(&lp, store);
    PASS();
}

TEST(ei_py_external_base_never_inherits_project_class) {
    /* Both legs run before asserting so a failure diagnoses both drivers. */
    int sequential_ok = ei_py_external_base_case(0);
    int parallel_ok = ei_py_external_base_case(60);
    ASSERT_TRUE(sequential_ok);
    ASSERT_TRUE(parallel_ok);
    PASS();
}

/* Several headers end with the text of an #include. `pads` more files take the
 * parallel route. */
static int ei_c_include_copies_case(int pads) {
    static const EILangFile base[] = {
        /* quoted: the file beside the includer; angled: the include path above it */
        {"src/config.h", "#define OUTER 1\n"},
        {"src/app/config.h", "#define INNER 1\n"},
        {"src/util/time.h", "int outer_time(void);\n"},
        {"src/app/util/time.h", "int inner_time(void);\n"},
        {"src/app/quoted.c", "#include \"config.h\"\n"},
        {"src/app/quoted_path.c", "#include \"util/time.h\"\n"},
        {"src/app/angled.c", "#include <config.h>\n"},
        {"src/app/angled_path.c", "#include <util/time.h>\n"},
        /* an include path above the file goes before one that lies aside, however
         * many folders that one shares with the file */
        {"src/check.h", "int check(void);\n"},
        {"src/app/mock/check.h", "int mock_check(void);\n"},
        {"src/app/above.c", "#include <check.h>\n"},
        /* fewest folders aside: include/ before ext/php/ */
        {"include/rpc/buf.h", "int buf(void);\n"},
        {"src/ext/php/rpc/buf.h", "int php_buf(void);\n"},
        {"src/core/lib/aside.c", "#include <rpc/buf.h>\n"},
        /* equally many aside: the one sharing most folders with the file */
        {"include/asm/io.h", "int io(void);\n"},
        {"arch/alpha/include/asm/io.h", "int alpha_io(void);\n"},
        {"arch/x86/include/asm/io.h", "int x86_io(void);\n"},
        {"arch/x86/kernel/near.c", "#include <asm/io.h>\n"},
        /* nothing tells the two apart: the smaller path */
        {"two/include/tie.h", "int two(void);\n"},
        {"one/include/tie.h", "int one(void);\n"},
        {"far/tie.c", "#include <tie.h>\n"},
        /* the whole path as written: data/clock.h is no a/clock.h */
        {"data/clock.h", "int data_clock(void);\n"},
        {"lib/deep/a/clock.h", "int clock(void);\n"},
        {"whole.c", "#include \"a/clock.h\"\n"},
        {"data/alone.h", "int alone(void);\n"},
        {"none.c", "#include \"a/alone.h\"\n"},
    };
    static const EIFileEdgeExpect want[] = {
        {"src/app/quoted.c", "src/app/config.h"},
        {"src/app/quoted_path.c", "src/app/util/time.h"},
        {"src/app/angled.c", "src/config.h"},
        {"src/app/angled_path.c", "src/util/time.h"},
        {"src/app/above.c", "src/check.h"},
        {"src/core/lib/aside.c", "include/rpc/buf.h"},
        {"arch/x86/kernel/near.c", "arch/x86/include/asm/io.h"},
        {"far/tie.c", "one/include/tie.h"},
        {"whole.c", "lib/deep/a/clock.h"},
    };
    enum { BASE = sizeof(base) / sizeof(base[0]), WANT = sizeof(want) / sizeof(want[0]) };
    static EILangFile files[BASE + 60];
    static char names[60][32];
    memcpy(files, base, sizeof(base));
    for (int i = 0; i < pads; i++) {
        snprintf(names[i], sizeof(names[i]), "pad/pad_%d.c", i);
        files[BASE + i] = (EILangFile){names[i], "int pad;\n"};
    }
    return ei_file_edges_match(files, BASE + pads, want, WANT, WANT, "File");
}

/* Which of several headers of one name an #include takes: as a compiler, the one
 * beside the file when it is quoted; else the one whose include path is the most
 * likely, judged by where it lies. */
TEST(ei_c_include_takes_the_likely_copy) {
    int sequential_ok = ei_c_include_copies_case(0);
    int parallel_ok = ei_c_include_copies_case(60);
    ASSERT_TRUE(sequential_ok);
    ASSERT_TRUE(parallel_ok);
    PASS();
}

/* C++: header include should resolve to the header file node, not the same-stem
 * source node. Also exercises angle-bracket include resolution. */
TEST(ei_cpp_header_include_targets_header_file) {
    static const EILangFixtureFile fixture_files[] = {
        {"main.cpp"},           {"NodeController.h"},     {"NodeController.cpp"},
        {"SystemController.h"}, {"SystemController.cpp"},
    };

    EILangProj lp;
    cbm_store_t *store =
        ei_index_fixture_files(&lp, "tests/fixtures/cpp_include", fixture_files,
                               (int)(sizeof(fixture_files) / sizeof(fixture_files[0])));
    ASSERT_NOT_NULL(store);

    int64_t main_id = ei_node_id_for_file_label(store, lp.project, "main.cpp", "File");
    int64_t node_source_id =
        ei_node_id_for_file_label(store, lp.project, "NodeController.cpp", "File");
    int64_t system_source_id =
        ei_node_id_for_file_label(store, lp.project, "SystemController.cpp", "File");

    ASSERT_GT(main_id, 0);
    ASSERT_GT(node_source_id, 0);
    ASSERT_GT(system_source_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    int rc = cbm_store_find_edges_by_source_type(store, main_id, "IMPORTS", &edges, &edge_count);
    ASSERT_EQ(rc, CBM_STORE_OK);
    ASSERT_TRUE(edge_count >= 2);

    bool saw_node_header = false;
    bool saw_system_header = false;
    for (int i = 0; i < edge_count; i++) {
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));

        /* Pass target directly (no &) because it is already a pointer */
        ASSERT_EQ(cbm_store_find_node_by_id(store, edges[i].target_id, target), CBM_STORE_OK);
        ASSERT_EQ(edges[i].source_id, main_id);
        ASSERT_NEQ(edges[i].target_id, node_source_id);
        ASSERT_NEQ(edges[i].target_id, system_source_id);

        /* Use -> instead of . to access fields on a pointer */
        if (target->file_path && strcmp(target->file_path, "NodeController.h") == 0) {
            saw_node_header = true;
        }
        if (target->file_path && strcmp(target->file_path, "SystemController.h") == 0) {
            saw_system_header = true;
        }

        /* Free the node inside the loop */
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);

    ASSERT_TRUE(saw_node_header);
    ASSERT_TRUE(saw_system_header);

    ei_cleanup(&lp, store);
    PASS();
}

/* Scala packages do not have to mirror the repository path. Concrete imports
 * must resolve to the symbol declared in the source package, while package
 * wildcards may only resolve inside that exact package. External wildcards
 * must fail closed instead of selecting an unrelated same-name node. */
TEST(ei_scala_package_imports_ignore_physical_layout) {
    static const EILangFile f[] = {
        {"modules/model/src/odd/layout/Target.scala",
         "package com.example.model\nobject Target { def build(): Int = 1 }\n"},
        {"modules/model/src/another/layout/Aux.scala",
         "package com.example.model\nobject Aux { def value: Int = 2 }\n"},
        {"modules/decoy/src/App.scala", "package unrelated\nobject App\n"},
        {"modules/client/src/Consumer.scala",
         "package com.example.client\n"
         "import com.example.model.Target\n"
         "import com.example.model._\n"
         "import outside.library._\n"
         "object Consumer { def run(): Int = Target.build() }\n"}};

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 4);
    ASSERT_NOT_NULL(store);
    int64_t source_id =
        ei_node_id_for_file_label(store, lp.project, "modules/client/src/Consumer.scala", "File");
    ASSERT_GT(source_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(cbm_store_find_edges_by_source_type(store, source_id, "IMPORTS", &edges, &edge_count),
              CBM_STORE_OK);
    ASSERT_EQ(edge_count, 2);

    bool saw_target_symbol = false;
    for (int i = 0; i < edge_count; i++) {
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        ASSERT_NOT_NULL(target);
        ASSERT_EQ(cbm_store_find_node_by_id(store, edges[i].target_id, target), CBM_STORE_OK);
        ASSERT_NOT_NULL(target->file_path);
        ASSERT_TRUE(strstr(target->file_path, "modules/model/src/") == target->file_path);
        if (target->name && strcmp(target->name, "Target") == 0 &&
            strstr(target->file_path, "Target.scala") != NULL) {
            saw_target_symbol = true;
        }
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    ASSERT_TRUE(saw_target_symbol);
    ei_cleanup(&lp, store);
    PASS();
}

/* Scala package clauses feed only the Scala resolver. A Java import whose
 * package is external must not bind to a Scala file that merely declares a
 * shared prefix of that package. */
TEST(ei_java_import_ignores_scala_package_prefix) {
    static const EILangFile f[] = {
        {"core/src/main/scala/com/acme/package.scala",
         "package com.acme\npackage object core { val marker: Int = 1 }\n"},
        {"client/src/main/java/com/acme/client/Consumer.java",
         "package com.acme.client;\n"
         "import com.acme.util.Future;\n"
         "public class Consumer { Future pending; }\n"}};

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 2);
    ASSERT_NOT_NULL(store);
    int64_t source_id = ei_node_id_for_file_label(
        store, lp.project, "client/src/main/java/com/acme/client/Consumer.java", "File");
    ASSERT_GT(source_id, 0);

    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(cbm_store_find_edges_by_source_type(store, source_id, "IMPORTS", &edges, &edge_count),
              CBM_STORE_OK);
    ASSERT_EQ(edge_count, 0);
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);
    PASS();
}

/* A Java or Kotlin import names a declaration by its package: the edge goes to
 * the file declaring the name, whatever the file is called, and not to the
 * first file of the package. A package or a name nobody in the project
 * declares gives no edge, though a class of the same name exists; a .proto
 * declares the package its classes are generated into. One importer per line;
 * `pad` above MIN_FILES_FOR_PARALLEL(50) takes the parallel route. */
static int ei_declared_import_case(int pad) {
    static const struct {
        const char *dir; /* the importer's */
        const char *ext;
        const char *line;
        const char *file; /* NULL: no edge */
    } rows[] = {
        {"app", "java", "import com.x.dto.Beta;", "dto/Beta.java"},
        {"app", "java", "import com.x.dto.Gamma;", "dto/Beta.java"},
        {"app", "java", "import com.x.dto.Alpha.Inner;", "dto/Alpha.java"},
        {"app", "java", "import static com.x.dto.Beta.size;", "dto/Beta.java"},
        {"app", "java", "import static com.x.dto.Beta.*;", "dto/Beta.java"},
        {"app", "java", "import com.x.dto.*;", "dto/Alpha.java"},
        {"app", "java", "import com.x.dto.Generated;", NULL},
        {"app", "java", "import org.lib.Beta;", NULL},
        {"two/app", "java", "import com.x.near.Twin;", "two/near/Twin.java"},
        {"app", "java", "import com.x.near.Twin;", "one/near/Twin.java"},
        {"app", "kt", "import com.x.kt.helper", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.over", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.LIMIT", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.Shape as S", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.*", "kt/Aaa.kt"},
        {"app", "kt", "import org.lib.helper", NULL},
        /* a comment behind the import, blanks around `as` */
        {"app", "kt", "import com.x.kt.helper // why", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.Shape /* why */", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.*   // all", "kt/Aaa.kt"},
        {"app", "kt", "import com.x.kt.helper   as\th", "kt/Names.kt"},
        {"app", "kt", "import com.x.kt.*\n\n/** Doc. */\nabstract", "kt/Aaa.kt"},
        /* the class that holds a Kotlin file's functions for Java */
        {"app", "java", "import com.x.kt.NamesKt;", "kt/Names.kt"},
        {"app", "java", "import static com.x.kt.NamesKt.helper;", "kt/Names.kt"},
        {"app", "java", "import com.x.g.Gr;", "groovy/Gr.groovy"},
        {"app", "kt", "import com.x.g.Gr", "groovy/Gr.groovy"},
        {"app", "groovy", "import com.x.g.Gr", "groovy/Gr.groovy"},
        /* classes generated from a .proto; its own package without the option */
        {"app", "java", "import com.x.proto.Order;", "proto/order.proto"},
        {"app", "java", "import com.x.proto.OrderSvcGrpc;", "proto/order.proto"},
        {"app", "java", "import com.x.proto.*;", "proto/order.proto"},
        {"app", "java", "import com.x.inv.InvProto.Invoice;", "proto/inv.proto"},
        {"app", "java", "import com.x.inv.Payment;", "proto/pay.proto"},
        {"app", "java", "import com.x.inv.Unclear;", NULL},
        {"app", "java", "import x.y.Order;", NULL},
        {"app", "java", "import own.pkg.Plain;", "proto/plain.proto"},
        /* a package Kotlin files declare too: the names of the .proto, no more */
        {"app", "java", "import com.x.kt.Mixed;", "proto/mixed.proto"},
        {"app", "java", "import com.x.kt.Gone;", NULL},
    };
    enum { ROWS = sizeof(rows) / sizeof(rows[0]), FIXED = 13, MOST = FIXED + ROWS + 64 };
    static char names[MOST][48];
    static char bodies[MOST][256];
    EILangFile f[MOST];
    int n = 0;
    f[n++] = (EILangFile){"dto/Alpha.java",
                          "package com.x.dto;\n\npublic class Alpha {\n    public static class Inner "
                          "{}\n}\n"};
    f[n++] = (EILangFile){"dto/Beta.java",
                          "package com.x.dto;\n\npublic class Beta {\n    public static int size() "
                          "{\n        return 2;\n    }\n}\n\nclass Gamma {}\n"};
    f[n++] = (EILangFile){"one/near/Twin.java", "package com.x.near;\n\npublic class Twin {}\n"};
    f[n++] = (EILangFile){"two/near/Twin.java", "package com.x.near;\n\npublic class Twin {}\n"};
    f[n++] = (EILangFile){"kt/Aaa.kt", "package com.x.kt\n\nfun first(): Int = 1\n"};
    f[n++] = (EILangFile){"kt/Names.kt",
                          "package com.x.kt\n\nval LIMIT = 3\n\nclass Shape\n\nfun helper(): Int = 1\n"
                          "\nfun over(a: Int): Int = a\n\nfun over(a: String): Int = 2\n"};
    f[n++] = (EILangFile){"groovy/Aaa.groovy", "package com.x.g\n\nclass Aaa {\n}\n"};
    f[n++] = (EILangFile){"groovy/Gr.groovy", "package com.x.g\n\nclass Gr {\n}\n"};
    f[n++] =
        (EILangFile){"proto/inv.proto",
                     "syntax = \"proto3\";\npackage x.z;\noption java_package = \"com.x.inv\";\n"
                     "option java_outer_classname = \"InvProto\";\nmessage Invoice {\n"
                     "  int32 id = 1;\n}\n"};
    f[n++] = (EILangFile){"proto/mixed.proto",
                          "syntax = \"proto3\";\noption java_package = \"com.x.kt\";\n"
                          "message Mixed {\n  int32 id = 1;\n}\n"};
    f[n++] = (EILangFile){"proto/order.proto",
                          "syntax = \"proto3\";\npackage x.y;\noption java_package = "
                          "\"com.x.proto\";\nmessage Order {\n  int32 id = 1;\n}\n"
                          "service OrderSvc {\n  rpc Get(Order) returns (Order);\n}\n"};
    f[n++] =
        (EILangFile){"proto/pay.proto", "syntax = \"proto3\";\noption java_package = 'com.x.inv';\n"
                                        "message Payment {\n  int32 id = 1;\n}\n"};
    f[n++] = (EILangFile){"proto/plain.proto", "syntax = \"proto3\";\npackage own.pkg;\n"
                                               "message Plain {\n  int32 id = 1;\n}\n"};
    for (int i = 0; i < ROWS; i++, n++) {
        snprintf(names[n], sizeof(names[n]), "%s/Use%02d.%s", rows[i].dir, i, rows[i].ext);
        snprintf(bodies[n], sizeof(bodies[n]),
                 strcmp(rows[i].ext, "kt") != 0
                     ? "package com.x.app;\n\n%s\n\npublic class Use%02d {}\n"
                     : "package com.x.app\n\n%s\n\nclass Use%02d\n",
                 rows[i].line, i);
        f[n] = (EILangFile){names[n], bodies[n]};
    }
    for (int i = 0; i < pad; i++, n++) {
        snprintf(names[n], sizeof(names[n]), "pad/fill_%02d.c", i);
        f[n] = (EILangFile){names[n], "int filler;\n"};
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int ok = store != NULL;
    for (int i = 0; store && i < ROWS; i++) {
        int64_t source = ei_node_id_for_file_label(store, lp.project, names[FIXED + i], "File");
        cbm_edge_t *edges = NULL;
        int count = -1;
        cbm_node_t target = {0};
        if (source > 0) {
            (void)cbm_store_find_edges_by_source_type(store, source, "IMPORTS", &edges, &count);
        }
        if (count == 1) {
            (void)cbm_store_find_node_by_id(store, edges[0].target_id, &target);
        }
        const char *got = count == 1 && target.file_path ? target.file_path : "none";
        if (count != (rows[i].file ? 1 : 0) || strcmp(got, rows[i].file ? rows[i].file : "none")) {
            fprintf(stderr, "  [declared-import pad=%d] %s/ %s: %d edges, %s (want %s)\n", pad,
                    rows[i].dir, rows[i].line, count, got, rows[i].file ? rows[i].file : "none");
            ok = 0;
        }
        cbm_node_free_fields(&target);
        cbm_store_free_edges(edges, count > 0 ? count : 0);
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_declared_import_targets_the_declaring_file) {
    ASSERT_TRUE(ei_declared_import_case(0));
    PASS();
}

TEST(ei_declared_import_targets_the_declaring_file_parallel) {
    ASSERT_TRUE(ei_declared_import_case(60));
    PASS();
}

/* Two classes named Zed, each with a nested class that has pick(). The call's
 * receiver has no known type, so the import decides which pick() is meant: the
 * imported Zed's, not that of the other Zed, which comes first by path. */
static int ei_java_import_decides_call_case(int pad) {
    enum { FIXED = 3, MOST = FIXED + 64 };
    static char names[MOST][32];
    EILangFile f[MOST];
    int n = 0;
    f[n++] = (EILangFile){"alt/Zed.java",
                          "package com.x.alt;\n\npublic class Zed {\n    public static class Part {\n"
                          "        public int pick() {\n            return 1;\n        }\n    }\n}\n"};
    f[n++] = (EILangFile){"dto/Zed.java",
                          "package com.x.dto;\n\npublic class Zed {\n    public static class Part {\n"
                          "        public int pick() {\n            return 2;\n        }\n    }\n}\n"};
    f[n++] = (EILangFile){"use/Main.java", "package com.x.use;\n\nimport com.x.dto.Zed;\n\n"
                                           "public class Main {\n    int go(Missing thing) {\n"
                                           "        return thing.pick();\n    }\n}\n"};
    for (int i = 0; i < pad; i++, n++) {
        snprintf(names[n], sizeof(names[n]), "pad/fill_%02d.c", i);
        f[n] = (EILangFile){names[n], "int filler;\n"};
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int wanted =
        store ? ei_file_to_file_edges(store, lp.project, "use/Main.java", "dto/Zed.java", "CALLS")
              : -1;
    int other =
        store ? ei_file_to_file_edges(store, lp.project, "use/Main.java", "alt/Zed.java", "CALLS")
              : -1;
    ei_cleanup(&lp, store);
    if (wanted != 1 || other != 0) {
        fprintf(stderr, "  [java-import-call pad=%d] CALLS into dto/Zed.java %d, alt/Zed.java %d\n",
                pad, wanted, other);
    }
    return wanted == 1 && other == 0;
}

TEST(ei_java_import_decides_among_same_named_calls) {
    ASSERT_TRUE(ei_java_import_decides_call_case(0));
    PASS();
}

TEST(ei_java_import_decides_among_same_named_calls_parallel) {
    ASSERT_TRUE(ei_java_import_decides_call_case(60));
    PASS();
}

/* One edge an indexed table project must have, or must not have (`absent`).
 * QNs without the project name. */
typedef struct {
    const char *type;
    const char *source;
    const char *target;
    bool absent;
} EIEdgeRow;

static bool ei_has_edge(cbm_store_t *store, const char *project, const EIEdgeRow *row) {
    char qn[2][256];
    snprintf(qn[0], sizeof(qn[0]), "%s.%s", project, row->source);
    snprintf(qn[1], sizeof(qn[1]), "%s.%s", project, row->target);
    cbm_node_t source = {0};
    cbm_edge_t *edges = NULL;
    int count = 0;
    bool found = false;
    if (cbm_store_find_node_by_qn(store, project, qn[0], &source) == CBM_STORE_OK &&
        cbm_store_find_edges_by_source_type(store, source.id, row->type, &edges, &count) ==
            CBM_STORE_OK) {
        for (int i = 0; i < count && !found; i++) {
            cbm_node_t target = {0};
            found = cbm_store_find_node_by_id(store, edges[i].target_id, &target) == CBM_STORE_OK &&
                    target.qualified_name && strcmp(target.qualified_name, qn[1]) == 0;
            cbm_node_free_fields(&target);
        }
        cbm_store_free_edges(edges, count);
    }
    cbm_node_free_fields(&source);
    return found;
}

/* Index `files` (with `pad` files more: above MIN_FILES_FOR_PARALLEL(50) the
 * parallel route) and check every row. */
static int ei_edge_table(const char *name, const EILangFile *files, int file_count,
                         const EIEdgeRow *rows, int row_count, int pad) {
    enum { MOST = 96 };
    static char names[MOST][32];
    EILangFile f[MOST];
    int n = 0;
    for (; n < file_count; n++) {
        f[n] = files[n];
    }
    for (int i = 0; i < pad && n < MOST; i++, n++) {
        snprintf(names[n], sizeof(names[n]), "pad/fill_%02d.c", i);
        f[n] = (EILangFile){names[n], "int filler;\n"};
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int ok = store != NULL;
    for (int i = 0; store && i < row_count; i++) {
        if (ei_has_edge(store, lp.project, &rows[i]) == rows[i].absent) {
            fprintf(stderr, "  [%s pad=%d] %s %s -> %s is %s\n", name, pad, rows[i].type,
                    rows[i].source, rows[i].target, rows[i].absent ? "there" : "missing");
            ok = 0;
        }
    }
    ei_cleanup(&lp, store);
    return ok;
}
#define EI_COUNT(a) ((int)(sizeof(a) / sizeof((a)[0])))

/* A Java or Kotlin class body reads a name as a member of the class first, then
 * of its bases and of the classes around it, before the members of a class its
 * file imports. `B.MAX` is B's all the same. The base is a class nested beside
 * it before one of that name in another file. */
static const EILangFile ei_own_files[] = {
    {"a/A.java",
     "package com.x.a;\n\nimport com.x.b.B;\nimport com.x.b.Extra;\n\n"
     "public class A extends Base {\n  private int count;\n  static final int MAX = 1;\n"
     "  A(int c, B b) { this.count = c; }\n  int bare() { return count; }\n"
     "  int inherited() { return total; }\n  boolean equal(A o) { return o.count == 1; }\n"
     "  int limit() { return B.MAX; }\n  int ownLimit() { return A.MAX; }\n"
     "  int call() { return helper(); }\n  int helper() { return 1; }\n"
     "  class In { int outer() { return count; } }\n  static int lim;\n"
     "  void set() { B.lim = 3; }\n  void own() { A.lim = 3; }\n}\n"},
    {"a/Base.java", "package com.x.a;\n\nclass Base {\n  protected int total;\n}\n"},
    {"b/B.java", "package com.x.b;\n\npublic class B {\n  private int count;\n"
                 "  static final int MAX = 2;\n  int b() { return count; }\n"
                 "  public int helper() { return 2; }\n  public static int lim;\n}\n"},
    {"b/Extra.java", "package com.x.b;\n\npublic class Extra {\n  public int total;\n"
                     "  public boolean open;\n}\n"},
    /* the accessor of a field of the same name */
    {"a/Gate.java", "package com.x.a;\n\nimport com.x.b.Extra;\n\nclass Gate {\n"
                    "  private boolean open;\n  boolean open() { return open; }\n}\n"},
    /* a method is no value, a class of the name of a library's is no base */
    {"a/Meth.java", "package com.x.a;\n\nimport com.x.b.Extra;\n\nclass Meth {\n"
                    "  int total() { return 0; }\n  int use(Extra e) { return e.total; }\n}\n"},
    {"a/Lib.java", "package com.x.a;\n\nimport com.x.b.Extra;\nimport org.lib.Ext;\n\n"
                   "class Lib extends Ext {\n  int use(Extra e) { return e.total; }\n}\n"},
    {"z/Ext.java", "package com.x.z;\n\npublic class Ext {\n  int total;\n}\n"},
    {"k/K.kt",
     "package com.x.k\n\nimport com.x.b.B\n\nclass K(b: B) {\n  fun run(): Int = helper()\n"
     "  fun helper(): Int = 1\n}\n"},
    {"k/Conf.kt", "package com.x.k\n\nclass Conf(val a: Int) {\n  constructor() : this(1)\n"
                  "  fun copy() = Conf(2)\n  fun grow(n: Int) = grow(n, 1)\n}\n\n"
                  "fun grow(n: Int, m: Int) = n + m\n"},
    {"k/Eng.kt", "package com.x.e\n\nclass Eng {\n  fun lint(code: Int) = code\n}\n"},
    {"k/Nest.kt", "package com.x.k\n\nimport com.x.e.Eng\n\nclass Nest(val e: Eng) {\n"
                  "  inner class In {\n    fun first() = lint(1)\n  }\n"
                  "  private fun lint(code: Int) = 1\n}\n"},
    /* two files with classes of the same names inside */
    {"n/First.java", "package com.x.n;\n\npublic class First {\n  static class Base { int size; }\n"
                     "  static class Item extends Base { int of() { return size; } }\n}\n"},
    {"n/Second.java",
     "package com.x.n;\n\npublic class Second {\n  static class Base { int size; }\n"
     "  static class Item extends Base { int of() { return size; } }\n}\n"},
};
static const EIEdgeRow ei_own_rows[] = {
    {"WRITES", "a.A.A", "a.A.count", false},
    {"WRITES", "a.A.A", "b.B.count", true},
    {"USAGE", "a.A.bare", "a.A.count", false},
    {"USAGE", "a.A.bare", "b.B.count", true},
    {"USAGE", "a.A.inherited", "a.Base.total", false},
    {"USAGE", "a.A.inherited", "b.Extra.total", true},
    {"USAGE", "a.A.equal", "a.A.count", false},
    {"USAGE", "a.A.limit", "b.B.MAX", false},
    {"USAGE", "a.A.limit", "a.A.MAX", true},
    {"USAGE", "a.A.ownLimit", "a.A.MAX", false},
    {"USAGE", "a.A.In.outer", "a.A.count", false},
    {"USAGE", "b.B.b", "b.B.count", false},
    {"CALLS", "a.A.call", "a.A.helper", false},
    {"CALLS", "a.A.call", "b.B.helper", true},
    {"WRITES", "a.A.set", "b.B.lim", false},
    {"WRITES", "a.A.set", "a.A.lim", true},
    {"WRITES", "a.A.own", "a.A.lim", false},
    {"USAGE", "a.Gate.open", "a.Gate.open#field", false},
    {"USAGE", "a.Gate.open", "b.Extra.open", true},
    {"USAGE", "a.Meth.use", "b.Extra.total", false},
    {"USAGE", "a.Lib.use", "b.Extra.total", false},
    {"USAGE", "a.Lib.use", "z.Ext.total", true},
    {"CALLS", "k.K.K.run", "k.K.K.helper", false},
    {"CALLS", "k.Conf.Conf.copy", "k.Conf.Conf", false},
    {"CALLS", "k.Conf.Conf.copy", "k.Conf.Conf.Conf", true},
    {"CALLS", "k.Conf.Conf.grow", "k.Conf.grow", false},
    {"CALLS", "k.Nest.kt.__file__", "k.Nest.Nest.lint", false},
    {"CALLS", "k.Nest.kt.__file__", "k.Eng.Eng.lint", true},
    {"INHERITS", "n.First.Item", "n.First.Base", false},
    {"INHERITS", "n.Second.Item", "n.Second.Base", false},
    {"INHERITS", "n.Second.Item", "n.First.Base", true},
    {"USAGE", "n.Second.Item.of", "n.Second.Base.size", false},
};

TEST(ei_own_members_go_before_imported_ones) {
    ASSERT_TRUE(ei_edge_table("own-member", ei_own_files, EI_COUNT(ei_own_files), ei_own_rows,
                              EI_COUNT(ei_own_rows), 0));
    PASS();
}

TEST(ei_own_members_go_before_imported_ones_parallel) {
    ASSERT_TRUE(ei_edge_table("own-member", ei_own_files, EI_COUNT(ei_own_files), ei_own_rows,
                              EI_COUNT(ei_own_rows), 60));
    PASS();
}

static const EILangFile ei_cpp_field_files[] = {
    {"cpp/verbs.hpp",
     "#pragma once\nstruct Command { int count; };\n"
     "class AlphaVerb { public: void wire(); private: Command* command; };\n"
     "class BuildVerb { public: void wire(); int shadow(); private: Command* command; };\n"
     "class RunVerb { public: void wire(); int read() const; private: Command* command; };\n"},
    {"cpp/verbs.cpp", "#include \"verbs.hpp\"\nvoid AlphaVerb::wire() { command = nullptr; }\n"
                      "void BuildVerb::wire() { command = nullptr; }\n"
                      "int BuildVerb::shadow() { int command = 1; return command; }\n"
                      "void RunVerb::wire() { this->command = nullptr; }\n"
                      "int RunVerb::read() const { return command->count; }\n"},
    {"cpp/include/area.hpp", "#pragma once\nstruct Area { int revision; int total; };\n"
                             "struct Track { int revision; };\nstruct Lap { int second; };\n"
                             "struct Word { int text; };\n"},
    {"cpp/include/deck.hpp", "#pragma once\n#include \"area.hpp\"\nnamespace app {\n"
                             "class Base { protected: int total; };\n"
                             "class Deck : public Base {\n  public:\n    void sync(const Track& track);\n"
                             "    int sum() const;\n  private:\n    int revision;\n};\n}\n"},
    {"cpp/src/ops.cpp", "#include <list>\n#include <utility>\n#include \"../include/deck.hpp\"\nnamespace app {\n"
                        "void Deck::sync(const Track& track) { revision = track.revision; }\n"
                        "int Deck::sum() const { return total; }\n"
                        "int gap_of(const std::pair<int, int>& gap) { return gap.second; }\n"
                        "int lap_of(const Lap& lap) { return lap.second; }\n"
                        "int text_of() {\n  for (const auto& list : unseen().lists) {\n    return list.text;\n  }\n  return 0;\n}\n}\n"},
};
static const EIEdgeRow ei_cpp_field_rows[] = {
    {"WRITES", "cpp.verbs.AlphaVerb.wire", "cpp.verbs.AlphaVerb.command", false},
    {"WRITES", "cpp.verbs.BuildVerb.wire", "cpp.verbs.BuildVerb.command", false},
    {"WRITES", "cpp.verbs.BuildVerb.wire", "cpp.verbs.AlphaVerb.command", true},
    {"USAGE", "cpp.verbs.BuildVerb.shadow", "cpp.verbs.BuildVerb.command", true},
    {"USAGE", "cpp.verbs.BuildVerb.shadow", "cpp.verbs.AlphaVerb.command", true},
    {"WRITES", "cpp.verbs.RunVerb.wire", "cpp.verbs.RunVerb.command", false},
    {"WRITES", "cpp.verbs.RunVerb.wire", "cpp.verbs.AlphaVerb.command", true},
    {"USAGE", "cpp.verbs.RunVerb.read", "cpp.verbs.RunVerb.command", false},
    {"USAGE", "cpp.verbs.RunVerb.read", "cpp.verbs.AlphaVerb.command", true},
    {"USAGE", "cpp.verbs.RunVerb.read", "cpp.verbs.Command.count", false},
    {"WRITES", "cpp.src.ops.app.Deck.sync", "cpp.include.deck.app.Deck.revision", false},
    {"WRITES", "cpp.src.ops.app.Deck.sync", "cpp.include.area.Area.revision", true},
    {"WRITES", "cpp.src.ops.app.Deck.sync", "cpp.include.area.Track.revision", true},
    {"USAGE", "cpp.src.ops.app.Deck.sync", "cpp.include.area.Track.revision", false},
    {"USAGE", "cpp.src.ops.app.Deck.sync", "cpp.include.area.Area.revision", true},
    {"USAGE", "cpp.src.ops.app.Deck.sum", "cpp.include.deck.app.Base.total", false},
    {"USAGE", "cpp.src.ops.app.Deck.sum", "cpp.include.area.Area.total", true},
    {"USAGE", "cpp.src.ops.app.gap_of", "cpp.include.area.Lap.second", true},
    {"USAGE", "cpp.src.ops.app.lap_of", "cpp.include.area.Lap.second", false},
    {"USAGE", "cpp.src.ops.app.text_of", "cpp.include.area.Word.text", false},
};

TEST(ei_cpp_fields_bind_by_object_type) {
    ASSERT_TRUE(ei_edge_table("cpp-field", ei_cpp_field_files, EI_COUNT(ei_cpp_field_files),
                              ei_cpp_field_rows, EI_COUNT(ei_cpp_field_rows), 0));
    PASS();
}

TEST(ei_cpp_fields_bind_by_object_type_parallel) {
    ASSERT_TRUE(ei_edge_table("cpp-field", ei_cpp_field_files, EI_COUNT(ei_cpp_field_files),
                              ei_cpp_field_rows, EI_COUNT(ei_cpp_field_rows), 60));
    PASS();
}

/* Several objects with the same member in one function, and names that look like a
 * member of the class: each access goes to its own field. */
static const EILangFile ei_cpp_access_files[] = {
    {"cpp/deck.h", "#pragma once\nstruct Area { int revision; };\n"
                   "struct Deck {\n  int revision;\n"
                   "  void push(Area& a) { a.revision = revision; }\n};\n"
                   "struct Card {\n  int suit;\n  Card(Card&& other) : suit(other.suit) {"
                   " other.suit = 0; }\n};\nstruct Suit { int suit; };\n"
                   "struct Rank {\n  int suit;\n"
                   "  void take(Unseen& u) { u.suit = suit; }\n};\n"
                   "struct Limits { static int most; };\nstruct Most { int most; };\n"
                   "inline void raise() { unseen()->most = Limits::most; }\n"},
    {"cpp/zone.cpp",
     "template <class T> struct Arr { T& operator()(int i); };\n"
     "struct Zone { Arr<double> grid; void (*fire)(int); };\n"
     "class Pane {\n  Arr<double> grid;\n  void (*fire)(int);\n"
     "  void step(Zone& o) { grid(0); o.grid(1); }\n"
     "  void call(Zone& o) { if (fire) o.fire(1); }\n};\n"
     "struct Inner { int x; };\nstruct Outer { Inner x; };\n"
     "void put(Outer& a) { a.x.x = 1; }\n"},
    {"cpp/params.cpp",
     "struct Par {\n  int width;\n  char buf[4];\n"
     "  int plain() { return width; }\n"
     "  int dflt(int width = 0) { return width; }\n"
     "  int list(int width[]) { return width[0]; }\n"
     "  char sized(char buf[16]) { return buf[0]; }\n"
     "  int fixed(int (&width)[3]) { return width[1]; }\n"
     "  int handle(int*& width) { return *width; }\n"
     "  template <class... A> int pack(A&&... width) { return sum(width...); }\n"
     "  void set(int width = 0) { this->width = width; }\n};\n"
     "struct Lamp { void lit() {} };\nstruct Wick { void lit() {} };\n"
     "void burn(Lamp* lamp = nullptr) { lamp->lit(); }\n"},
    {"cpp/names.cpp",
     "struct Defaults { static int width; };\nstruct Bar { int height; };\n"
     "struct Frame { int height; };\n"
     "template <class T> struct Traits { typedef void (*Callback)(int); };\n"
     "class View : public Frame {\n  int width;\n  int height;\n  Traits<int>::Callback done;\n"
     "  void reset() { width = Defaults::width; }\n"
     "  int inherited() { return Frame::height; }\n"
     "  void finish() { done(1); }\n};\n"},
    {"cpp/base.h", "#pragma once\nstruct Base { int total; };\n"},
    {"cpp/a/other.h", "#pragma once\nstruct Other { int total; };\n"},
    {"cpp/sum.h", "#pragma once\n#include \"base.h\"\n"
                  "struct Sum : Base { int get() const; void put(); };\n"},
    /* nothing but names without an object */
    {"cpp/sum.cpp", "#include \"sum.h\"\nint Sum::get() const { return total; }\n"
                    "void Sum::put() { total = 1; }\n"},
};
static const EIEdgeRow ei_cpp_access_rows[] = {
    {"WRITES", "cpp.deck.Deck.push", "cpp.deck.Area.revision", false},
    {"WRITES", "cpp.deck.Deck.push", "cpp.deck.Deck.revision", true},
    {"USAGE", "cpp.deck.Deck.push", "cpp.deck.Deck.revision", false},
    {"USAGE", "cpp.deck.Card.Card", "cpp.deck.Card.suit", false},
    {"USAGE", "cpp.deck.Rank.take", "cpp.deck.Rank.suit", false},
    {"WRITES", "cpp.deck.Rank.take", "cpp.deck.Rank.suit", true},
    {"USAGE", "cpp.zone.Pane.step", "cpp.zone.Pane.grid", false},
    {"USAGE", "cpp.zone.Pane.step", "cpp.zone.Zone.grid", false},
    {"CALLS", "cpp.zone.Pane.call", "cpp.zone.Zone.fire", false},
    {"CALLS", "cpp.zone.Pane.call", "cpp.zone.Pane.fire", true},
    {"WRITES", "cpp.zone.put", "cpp.zone.Inner.x", false},
    {"WRITES", "cpp.zone.put", "cpp.zone.Outer.x", true},
    {"WRITES", "cpp.deck.raise", "cpp.deck.Limits.most", true},
    {"USAGE", "cpp.deck.raise", "cpp.deck.Limits.most", false},
    {"USAGE", "cpp.params.Par.plain", "cpp.params.Par.width", false},
    {"USAGE", "cpp.params.Par.dflt", "cpp.params.Par.width", true},
    {"USAGE", "cpp.params.Par.list", "cpp.params.Par.width", true},
    {"USAGE", "cpp.params.Par.sized", "cpp.params.Par.buf", true},
    {"USAGE", "cpp.params.Par.fixed", "cpp.params.Par.width", true},
    {"USAGE", "cpp.params.Par.handle", "cpp.params.Par.width", true},
    {"USAGE", "cpp.params.Par.pack", "cpp.params.Par.width", true},
    {"USAGE", "cpp.params.Par.set", "cpp.params.Par.width", true},
    {"WRITES", "cpp.params.Par.set", "cpp.params.Par.width", false},
    {"CALLS", "cpp.params.burn", "cpp.params.Lamp.lit", false},
    {"CALLS", "cpp.params.burn", "cpp.params.Wick.lit", true},
    {"USAGE", "cpp.names.View.reset", "cpp.names.Defaults.width", false},
    {"USAGE", "cpp.names.View.reset", "cpp.names.View.width", true},
    {"WRITES", "cpp.names.View.reset", "cpp.names.View.width", false},
    {"USAGE", "cpp.names.View.inherited", "cpp.names.Frame.height", false},
    {"USAGE", "cpp.names.View.inherited", "cpp.names.View.height", true},
    {"USAGE", "cpp.names.View.inherited", "cpp.names.Bar.height", true},
    {"CALLS", "cpp.names.View.finish", "cpp.names.View.done", false},
    {"USAGE", "cpp.sum.Sum.get", "cpp.base.Base.total", false},
    {"USAGE", "cpp.sum.Sum.get", "cpp.a.other.Other.total", true},
    {"WRITES", "cpp.sum.Sum.put", "cpp.base.Base.total", false},
    {"WRITES", "cpp.sum.Sum.put", "cpp.a.other.Other.total", true},
};

TEST(ei_cpp_each_access_has_its_own_field) {
    ASSERT_TRUE(ei_edge_table("cpp-access", ei_cpp_access_files, EI_COUNT(ei_cpp_access_files),
                              ei_cpp_access_rows, EI_COUNT(ei_cpp_access_rows), 0));
    PASS();
}

TEST(ei_cpp_each_access_has_its_own_field_parallel) {
    ASSERT_TRUE(ei_edge_table("cpp-access", ei_cpp_access_files, EI_COUNT(ei_cpp_access_files),
                              ei_cpp_access_rows, EI_COUNT(ei_cpp_access_rows), 60));
    PASS();
}

/* Calls and accesses through a data member named without `this->`, whose class and whose
 * type stand in other files. */
static const EILangFile ei_cpp_member_files[] = {
    {"cpp/node.h", "#pragma once\nstruct Node {\n  int left;\n  void run() {}\n};\n"},
    {"cpp/a/decoy.h", "#pragma once\nstruct Decoy {\n  int left;\n  void run() {}\n};\n"},
    {"cpp/list.h", "#pragma once\n#include \"node.h\"\nstruct Root { Node deep; };\n"
                   "class List : public Root {\n  Node head;\n  Node* tail;\n public:\n"
                   "  void go();\n  int count();\n  void far();\n"
                   "  void here() { head.run(); }\n};\n"},
    {"cpp/list.cpp", "#include \"list.h\"\nvoid List::go() { head.run(); }\n"
                     "int List::count() { return tail->left; }\n"
                     "void List::far() { deep.run(); }\n"},
    /* The class only declares `next()`, which hides the pointer of its base. */
    {"cpp/chain.h", "#pragma once\n#include \"node.h\"\nstruct Chain { Node* next; };\n"
                    "struct Link : Chain { Other* next(); void walk(); void step(); };\n"},
    {"cpp/chain.cpp", "#include \"chain.h\"\nvoid Link::walk() { next()->run(); }\n"
                      "void Link::step() { for (Other* next : all()) next->run(); }\n"},
};
static const EIEdgeRow ei_cpp_member_rows[] = {
    {"CALLS", "cpp.chain.Link.walk", "cpp.node.Node.run", true},
    {"CALLS", "cpp.chain.Link.step", "cpp.node.Node.run", true},
    {"CALLS", "cpp.list.List.go", "cpp.node.Node.run", false},
    {"CALLS", "cpp.list.List.go", "cpp.a.decoy.Decoy.run", true},
    {"CALLS", "cpp.list.List.far", "cpp.node.Node.run", false},
    {"CALLS", "cpp.list.List.far", "cpp.a.decoy.Decoy.run", true},
    {"CALLS", "cpp.list.List.here", "cpp.node.Node.run", false},
    {"CALLS", "cpp.list.List.here", "cpp.a.decoy.Decoy.run", true},
    {"USAGE", "cpp.list.List.count", "cpp.node.Node.left", false},
    {"USAGE", "cpp.list.List.count", "cpp.a.decoy.Decoy.left", true},
};

TEST(ei_cpp_member_without_this_has_its_type) {
    ASSERT_TRUE(ei_edge_table("cpp-member", ei_cpp_member_files, EI_COUNT(ei_cpp_member_files),
                              ei_cpp_member_rows, EI_COUNT(ei_cpp_member_rows), 0));
    PASS();
}

TEST(ei_cpp_member_without_this_has_its_type_parallel) {
    ASSERT_TRUE(ei_edge_table("cpp-member", ei_cpp_member_files, EI_COUNT(ei_cpp_member_files),
                              ei_cpp_member_rows, EI_COUNT(ei_cpp_member_rows), 60));
    PASS();
}

/* A field that only a literal names, of a type of another file. */
static const EILangFile ei_rust_named_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"},
    {"src/lib.rs", "pub mod area;\npub mod deck;\npub mod make;\n"},
    {"src/area.rs", "pub struct Area {\n    pub total: i32,\n}\n"},
    {"src/deck.rs", "pub struct Deck {\n    pub total: i32,\n}\n"},
    {"src/make.rs", "use crate::deck::Deck;\n\npub fn make(total: i32) -> Deck {\n    Deck { total }\n}\n"},
};
static const EIEdgeRow ei_rust_named_rows[] = {
    {"USAGE", "src.make.make", "src.deck.Deck.total", false},
    {"USAGE", "src.make.make", "src.area.Area.total", true},
};

TEST(ei_rust_named_fields_of_other_files) {
    ASSERT_TRUE(ei_edge_table("rust-named", ei_rust_named_files, EI_COUNT(ei_rust_named_files),
                              ei_rust_named_rows, EI_COUNT(ei_rust_named_rows), 0));
    PASS();
}

TEST(ei_rust_named_fields_of_other_files_parallel) {
    ASSERT_TRUE(ei_edge_table("rust-named", ei_rust_named_files, EI_COUNT(ei_rust_named_files),
                              ei_rust_named_rows, EI_COUNT(ei_rust_named_rows), 60));
    PASS();
}

static const EILangFile ei_rust_field_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"},
    {"src/lib.rs", "pub mod deck;\npub mod gate;\npub mod track;\n"},
    {"src/gate.rs", "pub struct Door {\n    pub open: bool,\n}\n\npub struct Gate {\n    open: bool,\n}\n\n"
                    "impl Gate {\n    pub fn open(&self) -> bool {\n        self.open\n    }\n"
                    "    pub fn ready(&self) -> bool {\n        self.open()\n    }\n}\n"},
    {"src/track.rs", "pub struct Lane {\n    pub revision: u32,\n}\n\n"
                     "pub struct Track {\n    pub revision: u32,\n}\n\nimpl Track {\n"
                     "    pub fn current(&self) -> u32 {\n        self.revision\n    }\n}\n"},
    {"src/deck.rs", "use crate::track::Track;\n\npub struct Area {\n    pub revision: u32,\n}\n\n"
                    "pub struct Deck {\n    pub revision: u32,\n"
                    "    pub track: Track,\n}\n\nimpl Deck {\n"
                    "    pub fn sync(&mut self, track: &Track) {\n"
                    "        self.revision = track.revision;\n    }\n"
                    "    pub fn nested(&self) -> u32 {\n        self.track.revision\n    }\n"
                    "    pub fn log(&self) {\n        println!(\"{}\", self.revision);\n    }\n"
                    "    pub fn fresh(revision: u32) -> Deck {\n"
                    "        Deck { revision, track: Track { revision: 1 } }\n    }\n"
                    "    pub fn split(track: &Track) -> u32 {\n"
                    "        let Track { revision } = track;\n        *revision\n    }\n"
                    "    pub fn next(&self) -> Deck {\n"
                    "        Deck { revision: 2, ..Deck::fresh(1) }\n    }\n}\n"},
};
static const EIEdgeRow ei_rust_field_rows[] = {
    {"USAGE", "src.gate.Gate.open", "src.gate.Gate.open#field", false},
    {"USAGE", "src.gate.Gate.open", "src.gate.Door.open", true},
    {"CALLS", "src.gate.Gate.ready", "src.gate.Gate.open", false},
    {"USAGE", "src.gate.Gate.ready", "src.gate.Gate.open#field", true},
    {"USAGE", "src.track.Track.current", "src.track.Track.revision", false},
    {"USAGE", "src.track.Track.current", "src.track.Lane.revision", true},
    {"WRITES", "src.deck.Deck.sync", "src.deck.Deck.revision", false},
    {"WRITES", "src.deck.Deck.sync", "src.deck.Area.revision", true},
    {"WRITES", "src.deck.Deck.sync", "src.track.Track.revision", true},
    {"USAGE", "src.deck.Deck.sync", "src.track.Track.revision", false},
    {"USAGE", "src.deck.Deck.sync", "src.deck.Area.revision", true},
    {"USAGE", "src.deck.Deck.nested", "src.deck.Deck.track", false},
    {"USAGE", "src.deck.Deck.nested", "src.track.Track.revision", false},
    {"USAGE", "src.deck.Deck.nested", "src.deck.Area.revision", true},
    {"USAGE", "src.deck.Deck.log", "src.deck.Deck.revision", false},
    {"USAGE", "src.deck.Deck.log", "src.deck.Area.revision", true},
    {"USAGE", "src.deck.Deck.fresh", "src.deck.Deck.revision", false},
    {"USAGE", "src.deck.Deck.fresh", "src.track.Track.revision", false},
    {"USAGE", "src.deck.Deck.fresh", "src.deck.Area.revision", true},
    {"USAGE", "src.deck.Deck.split", "src.track.Track.revision", false},
    {"USAGE", "src.deck.Deck.split", "src.deck.Area.revision", true},
    {"USAGE", "src.deck.Deck.next", "src.deck.Deck.revision", false},
    {"USAGE", "src.deck.Deck.next", "src.deck.Area.revision", true},
};

TEST(ei_rust_fields_bind_by_object_type) {
    ASSERT_TRUE(ei_edge_table("rust-field", ei_rust_field_files, EI_COUNT(ei_rust_field_files),
                              ei_rust_field_rows, EI_COUNT(ei_rust_field_rows), 0));
    PASS();
}

TEST(ei_rust_fields_bind_by_object_type_parallel) {
    ASSERT_TRUE(ei_edge_table("rust-field", ei_rust_field_files, EI_COUNT(ei_rust_field_files),
                              ei_rust_field_rows, EI_COUNT(ei_rust_field_rows), 60));
    PASS();
}

/* An imported class says nothing about one whose name only starts like it:
 * with Order imported, OrderItem is no nearer than Cart of the caller's own
 * package. */
static const EILangFile ei_prefix_files[] = {
    {"p/Order.java",
     "package com.p;\n\npublic class Order {\n  public int id() { return 1; }\n}\n"},
    {"p/OrderItem.java", "package com.p;\n\npublic class OrderItem {\n  int cnt;\n"
                         "  public int total() { return 1; }\n}\n"},
    {"r/Cart.java", "package com.r;\n\npublic class Cart {\n  int cnt;\n"
                    "  public int total() { return 1; }\n}\n"},
    {"r/Use.java", "package com.r;\n\nimport com.p.Order;\n\npublic class Use {\n"
                   "  int go(Unknown u) { return u.total() + u.cnt; }\n}\n"},
};
static const EIEdgeRow ei_prefix_rows[] = {
    {"CALLS", "r.Use.go", "r.Cart.total", false},
    {"CALLS", "r.Use.go", "p.OrderItem.total", true},
    {"USAGE", "r.Use.go", "r.Cart.cnt", false},
    {"USAGE", "r.Use.go", "p.OrderItem.cnt", true},
};

TEST(ei_import_reaches_whole_names) {
    ASSERT_TRUE(ei_edge_table("prefix", ei_prefix_files, EI_COUNT(ei_prefix_files), ei_prefix_rows,
                              EI_COUNT(ei_prefix_rows), 0));
    PASS();
}

TEST(ei_import_reaches_whole_names_parallel) {
    ASSERT_TRUE(ei_edge_table("prefix", ei_prefix_files, EI_COUNT(ei_prefix_files), ei_prefix_rows,
                              EI_COUNT(ei_prefix_rows), 60));
    PASS();
}

/* Kotlin, one worker or a small project: of two functions or objects of one
 * name the imported one is called, also through `pkg.*`. Inside `x.apply { }`
 * a bare name is a member of x before it is one of the class around. */
static const EILangFile ei_kotlin_files[] = {
    {"k/One.kt", "package com.x.k1\n\nfun shared() = 1\n\nobject Reg {\n  fun reg() = 1\n}\n"},
    {"k/Two.kt", "package com.x.k2\n\nfun shared() = 2\n\nobject Reg {\n  fun reg() = 2\n}\n"},
    {"u/Name.kt", "package com.x.u\n\nimport com.x.k2.shared\n\nfun byName() = shared()\n"},
    {"u/Object.kt", "package com.x.u\n\nimport com.x.k2.Reg\n\nfun byObject() = Reg.reg()\n"},
    {"u/Package.kt", "package com.x.u\n\nimport com.x.k2.*\n\nfun byPackage() = shared()\n"},
    {"u/Other.kt", "package com.x.u\n\nimport com.x.k1.*\n\nfun other() = shared()\n"},
    {"k/Eng.kt", "package com.x.e\n\nclass Eng {\n  fun lint(code: Int) = code\n}\n"},
    {"u/Scope.kt", "package com.x.u\n\nimport com.x.e.Eng\n\nclass Scope {\n"
                   "  fun inside(e: Eng) { e.apply { lint(1) } }\n"
                   "  private fun lint(code: Int) = 1\n}\n"},
};
static const EIEdgeRow ei_kotlin_rows[] = {
    {"CALLS", "u.Name.byName", "k.Two.shared", false},
    {"CALLS", "u.Object.byObject", "k.Two.Reg.reg", false},
    {"CALLS", "u.Package.byPackage", "k.Two.shared", false},
    {"CALLS", "u.Other.other", "k.One.shared", false},
    {"CALLS", "u.Scope.Scope.inside", "k.Eng.Eng.lint", false},
    {"CALLS", "u.Scope.Scope.inside", "u.Scope.Scope.lint", true},
};

TEST(ei_kotlin_calls_follow_the_import) {
    ASSERT_TRUE(ei_edge_table("kotlin-import", ei_kotlin_files, EI_COUNT(ei_kotlin_files),
                              ei_kotlin_rows, EI_COUNT(ei_kotlin_rows), 0));
    PASS();
}

/* Index `files`, return the IMPORTS edges leaving `source_file` and, when
 * exactly one is expected, the name and file of its target. */
static int ei_scala_single_import_target(const EILangFile *files, int nfiles,
                                         const char *source_file, char *target_name, size_t name_sz,
                                         char *target_file, size_t file_sz) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    if (!store) {
        return -1;
    }
    int64_t source_id = ei_node_id_for_file_label(store, lp.project, source_file, "File");
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    if (source_id <= 0 || cbm_store_find_edges_by_source_type(store, source_id, "IMPORTS", &edges,
                                                              &edge_count) != CBM_STORE_OK) {
        ei_cleanup(&lp, store);
        return -1;
    }
    if (edge_count == 1) {
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        if (target &&
            cbm_store_find_node_by_id(store, edges[0].target_id, target) == CBM_STORE_OK) {
            snprintf(target_name, name_sz, "%s", target->name ? target->name : "");
            snprintf(target_file, file_sz, "%s", target->file_path ? target->file_path : "");
        }
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    ei_cleanup(&lp, store);
    return edge_count;
}

/* The most common mixed-package case: a Scala file imports a Java class that
 * lives in the same source package but a different source root. */
TEST(ei_scala_imports_java_class_from_mixed_package) {
    static const EILangFile f[] = {
        {"core/src/main/java/com/acme/core/Codec.java",
         "package com.acme.core;\npublic class Codec { public static int size() { return 1; } }\n"},
        {"core/src/main/scala/com/acme/core/Util.scala", "package com.acme.core\nobject Util\n"},
        {"client/src/main/scala/com/acme/client/Consumer.scala",
         "package com.acme.client\n"
         "import com.acme.core.Codec\n"
         "object Consumer { def run(): Int = Codec.size() }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 3,
                                            "client/src/main/scala/com/acme/client/Consumer.scala",
                                            name, sizeof(name), file, sizeof(file)),
              1);
    ASSERT_STR_EQ(name, "Codec");
    ASSERT_TRUE(strstr(file, "Codec.java") != NULL);
    PASS();
}

/* A package declared by both Java and Scala files: a Java import still binds
 * the Java declaring file exactly as on main, never a Scala sibling. */
TEST(ei_java_import_of_mixed_package_binds_java_file) {
    static const EILangFile f[] = {{"a/src/main/scala/com/acme/shared/Helper.scala",
                                    "package com.acme.shared\nobject Helper\n"},
                                   {"b/src/main/java/com/acme/shared/Shared.java",
                                    "package com.acme.shared;\npublic class Shared {}\n"},
                                   {"c/src/main/java/com/acme/app/App.java",
                                    "package com.acme.app;\nimport com.acme.shared.Shared;\npublic "
                                    "class App { Shared s; }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 3, "c/src/main/java/com/acme/app/App.java", name,
                                            sizeof(name), file, sizeof(file)),
              1);
    ASSERT_TRUE(strstr(file, "Shared.java") != NULL);
    PASS();
}

/* Two files of a split package both declare a top-level `Codec`: the import is
 * ambiguous and must produce no edge rather than pick one. */
TEST(ei_scala_split_package_same_name_top_level_is_ambiguous) {
    static const EILangFile f[] = {{"main/src/com/acme/model/Codec.scala",
                                    "package com.acme.model\nobject Codec { def a(): Int = 1 }\n"},
                                   {"bench/src/com/acme/model/Codec.scala",
                                    "package com.acme.model\nobject Codec { def b(): Int = 2 }\n"},
                                   {"client/src/Consumer.scala",
                                    "package com.acme.client\n"
                                    "import com.acme.model.Codec\n"
                                    "object Consumer { def run(): Int = Codec.a() }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 3, "client/src/Consumer.scala", name, sizeof(name),
                                            file, sizeof(file)),
              0);
    PASS();
}

/* `import pkg.Name` matches only a top-level Name. A nested object of the same
 * name neither becomes the target nor makes the real top-level one ambiguous. */
TEST(ei_scala_import_ignores_nested_same_name) {
    static const EILangFile f[] = {
        {"model/src/Codec.scala", "package com.acme.model\nobject Codec { def a(): Int = 1 }\n"},
        {"model/src/Outer.scala",
         "package com.acme.model\nobject Outer { object Codec { def b(): Int = 2 } }\n"},
        {"client/src/Consumer.scala", "package com.acme.client\n"
                                      "import com.acme.model.Codec\n"
                                      "object Consumer { def run(): Int = Codec.a() }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 3, "client/src/Consumer.scala", name, sizeof(name),
                                            file, sizeof(file)),
              1);
    ASSERT_STR_EQ(name, "Codec");
    ASSERT_TRUE(strstr(file, "model/src/Codec.scala") != NULL);
    PASS();
}

/* `import pkg.Owner.member` binds the member under the owner's QN. When the
 * member does not exist the import fails closed: no IMPORTS edge, and the bare
 * `missing()` call must not become a CALLS edge to the `Config` class. */
TEST(ei_scala_unresolvable_member_import_yields_no_owner_edge) {
    static const EILangFile f[] = {
        {"model/src/Config.scala",
         "package com.acme.model\nobject Config { def load(): Int = 1 }\n"},
        {"client/src/Loader.scala", "package com.acme.client\n"
                                    "import com.acme.model.Config.load\n"
                                    "object Loader { def run(): Int = load() }\n"},
        {"client/src/Consumer.scala", "package com.acme.client\n"
                                      "import com.acme.model.Config.missing\n"
                                      "object Consumer { def run(): Int = missing() }\n"}};

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 3);
    ASSERT_NOT_NULL(store);

    int64_t loader_id =
        ei_node_id_for_file_label(store, lp.project, "client/src/Loader.scala", "File");
    ASSERT_GT(loader_id, 0);
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    ASSERT_EQ(cbm_store_find_edges_by_source_type(store, loader_id, "IMPORTS", &edges, &edge_count),
              CBM_STORE_OK);
    ASSERT_EQ(edge_count, 1);
    cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
    ASSERT_NOT_NULL(target);
    ASSERT_EQ(cbm_store_find_node_by_id(store, edges[0].target_id, target), CBM_STORE_OK);
    ASSERT_STR_EQ(target->name, "load");
    cbm_store_free_nodes(target, 1);
    cbm_store_free_edges(edges, edge_count);

    int64_t consumer_id =
        ei_node_id_for_file_label(store, lp.project, "client/src/Consumer.scala", "File");
    ASSERT_GT(consumer_id, 0);
    edges = NULL;
    edge_count = 0;
    ASSERT_EQ(
        cbm_store_find_edges_by_source_type(store, consumer_id, "IMPORTS", &edges, &edge_count),
        CBM_STORE_OK);
    ASSERT_EQ(edge_count, 0);
    cbm_store_free_edges(edges, edge_count);

    cbm_node_t *configs = NULL;
    int config_count = 0;
    ASSERT_EQ(cbm_store_find_nodes_by_name(store, lp.project, "Config", &configs, &config_count),
              CBM_STORE_OK);
    ASSERT_GT(config_count, 0);
    for (int i = 0; i < config_count; i++) {
        cbm_edge_t *calls = NULL;
        int call_count = 0;
        ASSERT_EQ(
            cbm_store_find_edges_by_target_type(store, configs[i].id, "CALLS", &calls, &call_count),
            CBM_STORE_OK);
        ASSERT_EQ(call_count, 0);
        cbm_store_free_edges(calls, call_count);
    }
    cbm_store_free_nodes(configs, config_count);
    ei_cleanup(&lp, store);
    PASS();
}

/* Consecutive `package a` / `package b` clauses declare a.b. */
TEST(ei_scala_chained_package_clauses_resolve) {
    static const EILangFile f[] = {
        {"model/src/Target.scala",
         "package com.acme\npackage model\nobject Target { def build(): Int = 1 }\n"},
        {"client/src/Consumer.scala", "package com.acme.client\n"
                                      "import com.acme.model.Target\n"
                                      "object Consumer { def run(): Int = Target.build() }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 2, "client/src/Consumer.scala", name, sizeof(name),
                                            file, sizeof(file)),
              1);
    ASSERT_STR_EQ(name, "Target");
    ASSERT_TRUE(strstr(file, "Target.scala") != NULL);
    PASS();
}

/* Java class QNs are directory-based (`Request` in Request.java is
 * <dir>.Request), so its nested `Builder` sits one segment below the stem
 * module QN. It is not a top-level symbol of the package and must neither
 * bind `import pkg.Builder` nor make the real top-level Scala `Builder`
 * ambiguous. */
TEST(ei_scala_import_ignores_java_nested_type_of_same_name) {
    static const EILangFile f[] = {
        {"core/src/main/java/com/acme/core/Request.java",
         "package com.acme.core;\n"
         "public class Request {\n"
         "  public static class Builder { public Request build() { return null; } }\n"
         "}\n"},
        {"core/src/main/scala/com/acme/core/Builder.scala",
         "package com.acme.core\nobject Builder { def make(): Int = 1 }\n"},
        {"client/src/Consumer.scala", "package com.acme.client\n"
                                      "import com.acme.core.Builder\n"
                                      "object Consumer { def run(): Int = Builder.make() }\n"}};
    char name[64] = "";
    char file[256] = "";
    ASSERT_EQ(ei_scala_single_import_target(f, 3, "client/src/Consumer.scala", name, sizeof(name),
                                            file, sizeof(file)),
              1);
    ASSERT_STR_EQ(name, "Builder");
    ASSERT_TRUE(strstr(file, "Builder.scala") != NULL);
    PASS();
}

/* The Scala IMPORTS of client/src/Consumer.scala in the incremental fixture
 * below: exactly the symbol import of `Target` and the wildcard bound to the
 * package's smallest declaring file, plus the `run() -> build()` CALLS edge
 * the import map yields. */
static int ei_scala_incr_consumer_edges_ok(cbm_store_t *store, const char *project) {
    int64_t source_id =
        ei_node_id_for_file_label(store, project, "client/src/Consumer.scala", "File");
    if (source_id <= 0) {
        fprintf(stderr, "  no File node for Consumer.scala\n");
        return 0;
    }
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    if (cbm_store_find_edges_by_source_type(store, source_id, "IMPORTS", &edges, &edge_count) !=
        CBM_STORE_OK) {
        return 0;
    }
    bool saw_target = false;
    bool saw_wildcard = false;
    for (int i = 0; i < edge_count; i++) {
        cbm_node_t *target = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
        if (!target ||
            cbm_store_find_node_by_id(store, edges[i].target_id, target) != CBM_STORE_OK) {
            free(target);
            continue;
        }
        if (target->name && strcmp(target->name, "Target") == 0 && target->file_path &&
            strstr(target->file_path, "model/src/Target.scala")) {
            saw_target = true;
        } else if (target->label && strcmp(target->label, "File") == 0 && target->file_path &&
                   strcmp(target->file_path, "model/src/Aux.scala") == 0) {
            saw_wildcard = true;
        }
        cbm_store_free_nodes(target, 1);
    }
    cbm_store_free_edges(edges, edge_count);
    if (edge_count != 2 || !saw_target || !saw_wildcard) {
        fprintf(stderr, "  Consumer IMPORTS: count=%d target=%d wildcard=%d\n", edge_count,
                saw_target, saw_wildcard);
        return 0;
    }

    cbm_node_t *runs = NULL;
    int run_count = 0;
    if (cbm_store_find_nodes_by_name(store, project, "run", &runs, &run_count) != CBM_STORE_OK) {
        return 0;
    }
    bool saw_call = false;
    for (int i = 0; i < run_count && !saw_call; i++) {
        cbm_edge_t *calls = NULL;
        int call_count = 0;
        if (cbm_store_find_edges_by_source_type(store, runs[i].id, "CALLS", &calls, &call_count) !=
            CBM_STORE_OK) {
            continue;
        }
        for (int j = 0; j < call_count && !saw_call; j++) {
            cbm_node_t *callee = (cbm_node_t *)calloc(1, sizeof(cbm_node_t));
            if (callee &&
                cbm_store_find_node_by_id(store, calls[j].target_id, callee) == CBM_STORE_OK &&
                callee->name && strcmp(callee->name, "build") == 0) {
                saw_call = true;
            }
            if (callee) {
                cbm_store_free_nodes(callee, 1);
            }
        }
        cbm_store_free_edges(calls, call_count);
    }
    cbm_store_free_nodes(runs, run_count);
    if (!saw_call) {
        fprintf(stderr, "  no CALLS run -> build\n");
    }
    return saw_call;
}

/* Graph content must not depend on whether the last index was full or
 * incremental. An incremental run hands the passes only the changed file, so
 * the namespace map and the Scala index must be completed from the package
 * clauses persisted for the unchanged files; otherwise the fail-closed Scala
 * resolver drops every import into an unchanged package, and the CALLS built
 * on them, until the next full index. Exercised on both incremental routes
 * (closure repair, then the legacy partial fallback), each proven by the
 * route probe so a silent fall-back to a full reindex cannot pass this. */
TEST(ei_scala_incremental_reindex_keeps_imports_into_unchanged_packages) {
    static const EILangFile f[] = {
        {"model/src/Target.scala",
         "package com.acme.model\nobject Target { def build(): Int = 1 }\n"},
        {"model/src/Aux.scala", "package com.acme.model\nobject Aux { def value: Int = 2 }\n"},
        {"client/src/Consumer.scala", "package com.acme.client\n"
                                      "import com.acme.model.Target\n"
                                      "import com.acme.model._\n"
                                      "object Consumer { def run(): Int = Target.build() }\n"}};
    /* Body-only edits: a new definition name makes the closure route decline
     * (another file might reference it), which would fall back to a full
     * reindex and void the route proof below. */
    static const EILangFile edit1 = {"client/src/Consumer.scala",
                                     "package com.acme.client\n"
                                     "import com.acme.model.Target\n"
                                     "import com.acme.model._\n"
                                     "object Consumer { def run(): Int = Target.build() + 1 }\n"};
    static const EILangFile edit2 = {"client/src/Consumer.scala",
                                     "package com.acme.client\n"
                                     "import com.acme.model.Target\n"
                                     "import com.acme.model._\n"
                                     "object Consumer { def run(): Int = Target.build() + 2 }\n"};

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 3);
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_scala_incr_consumer_edges_ok(store, lp.project));

    store = ei_rewrite_and_reindex(&lp, store, &edit1);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
              (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_TRUE(ei_scala_incr_consumer_edges_ok(store, lp.project));

    cbm_pipeline_incremental_test_force_legacy_partial_once();
    store = ei_rewrite_and_reindex(&lp, store, &edit2);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
              (int)CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL);
    ASSERT_TRUE(ei_scala_incr_consumer_edges_ok(store, lp.project));

    ei_cleanup(&lp, store);
    PASS();
}

/* An update that reads only the edited caller again finds the package among
 * all files of the project. */
TEST(ei_py_package_call_after_an_update) {
    static const EILangFile files[] = {EI_PKGCALL_PACKAGE("src/")};
    static const EILangFile edit = {"tests/app.py", EI_PKGCALL_APP "    pkg = None\n"};
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, sizeof(files) / sizeof(files[0]));
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(
        ei_pkgcall_right(store, lp.project, "new", 0, EI_PKGCALL_WANT, EI_PKGCALL_WANTS));

    store = ei_rewrite_and_reindex(&lp, store, &edit);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
              (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_TRUE(
        ei_pkgcall_right(store, lp.project, "repair", 0, EI_PKGCALL_WANT, EI_PKGCALL_WANTS));

    ei_cleanup(&lp, store);
    PASS();
}

/* The project is an HTTP library itself. A file of its tests, seen alone, uses
 * the installed library; the package beside it says otherwise, so a call on the
 * client reaches the project's method. A project module of a library's name that
 * is no HTTP client keeps its class as well. */
#define EI_OWN_CLIENT_USE                                          \
    "import httpx\nimport requests\nfrom httpx import Client\n"    \
    "from office import aiohttp\n\n"                               \
    "CLIENT = httpx.Client()\nSESSION = requests.Session()\n"      \
    "SHIFT = aiohttp.ClientSession()\n\n\n"                        \
    "def by_module(url):\n    CLIENT.get(url)\n\n\n"               \
    "def by_name(client: Client, url):\n    client.get(url)\n\n\n" \
    "def below_src(url):\n    SESSION.get(url)\n\n\n"              \
    "def no_http(day):\n    SHIFT.get(day)\n"
#define EI_GET_CLASS(name) "class " name ":\n    def get(self, key):\n        return key\n"

TEST(ei_py_http_library_calls_its_own_client) {
    static const EILangFile files[] = {
        {"httpx/__init__.py", "from ._client import Client\n"},
        {"httpx/_client.py", EI_GET_CLASS("Client")},
        {"src/requests/__init__.py", "from .sessions import Session\n"},
        {"src/requests/sessions.py", EI_GET_CLASS("Session")},
        {"office/__init__.py", ""},
        {"office/aiohttp.py", EI_GET_CLASS("ClientSession")},
        {"office/cache.py", EI_GET_CLASS("Cache")},
        {"tests/use.py", EI_OWN_CLIENT_USE}};
    static const EIPkgCall want[] = {{"by_module", ".httpx._client.Client.get"},
                                     {"by_name", ".httpx._client.Client.get"},
                                     {"below_src", ".src.requests.sessions.Session.get"},
                                     {"no_http", ".office.aiohttp.ClientSession.get"}};
    static const EILangFile edit = {"tests/use.py", EI_OWN_CLIENT_USE "    shift = None\n"};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("own client", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("own client", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, FILES);
    ASSERT_NOT_NULL(store);
    store = ei_rewrite_and_reindex(&lp, store, &edit);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
              (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_TRUE(ei_pkgcall_right(store, lp.project, "own client, repair", 0, want, WANTS));
    ei_cleanup(&lp, store);
    PASS();
}

/* The control: the same code in a project that only uses the libraries. Its own
 * classes with a method of that name are no answer. */
TEST(ei_py_installed_http_client_is_no_project_class) {
    static const EILangFile files[] = {{"office/__init__.py", ""},
                                       {"office/aiohttp.py", EI_GET_CLASS("ClientSession")},
                                       {"office/cache.py", EI_GET_CLASS("Cache")},
                                       {"tests/use.py", EI_OWN_CLIENT_USE}};
    static const EIPkgCall want[] = {{"by_module", NULL},
                                     {"by_name", NULL},
                                     {"below_src", NULL},
                                     {"no_http", ".office.aiohttp.ClientSession.get"}};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("installed", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("installed", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* A type written through the module that holds it: `def f(x: models.User)`. The
 * package has two classes of that name with that method, so an answer by name is
 * no answer. */
#define EI_DOTTED_USER                                                     \
    "class User:\n    def save(self):\n        return 1\n\n"               \
    "    class Meta:\n        def save(self):\n            return 2\n\n\n" \
    "def save():\n    return 3\n"
#define EI_DOTTED_FN(name, type) "\n\ndef " name "(x: " type "):\n    x.save()\n"
#define EI_DOTTED_PATHS                                                                   \
    "import shop.models\nimport shop.other\n\n\nclass Below(shop.other.User):\n    "      \
    "pass\n" EI_DOTTED_FN("path_first", "shop.models.User")                               \
        EI_DOTTED_FN("path_second", "shop.other.User") EI_DOTTED_FN("path_base", "Below") \
            EI_DOTTED_FN("a_module", "shop.models")

#define EI_DOTTED_ONE_LINE                                                             \
    "import shop.models, shop.other\n" EI_DOTTED_FN("paths_first", "shop.models.User") \
        EI_DOTTED_FN("paths_second", "shop.other.User")

TEST(ei_py_type_named_through_its_module) {
    static const EILangFile files[] = {
        {"plain.py", EI_DOTTED_USER},
        {"tools/__init__.py", ""},
        {"tools/kit.py", EI_DOTTED_USER},
        {"use_kit.py",
         "def ours():\n    from tools import kit\n\n    return kit\n\n\n"
         "def library(y):\n    import kit.sub\n\n    x: kit.User = y\n    x.save()\n"},
        {"use_tool.py", "import tools.kit as tool\n" EI_DOTTED_FN("short_alias", "tool.User")},
        /* The base is the standard library's, not the class itself. */
        {"shop/collections.py",
         "from collections import OrderedDict as _OrderedDict\n\n\n"
         "class OrderedDict(_OrderedDict):\n    pass\n\n\n"
         "class Buffer(OrderedDict):\n    def __init__(self, size):\n        self.size = size\n\n"
         "    def put(self):\n        return 1\n"},
        {"use_buffer.py", "from shop.collections import Buffer\n\nBUFFER = Buffer(1)\n\n\n"
                          "def own_name():\n    BUFFER.put()\n"},
        {"use_renamed.py",
         "import shop.models as shop\n" EI_DOTTED_FN("renamed", "shop.other.User")},
        {"bare/models.py", EI_DOTTED_USER},
        {"bare/other.py", EI_DOTTED_USER},
        {"use_bare.py",
         "import bare.models\nimport bare.other\n" EI_DOTTED_FN("no_init", "bare.other.User")},
        {"shop/for_types.py",
         "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n"
         "    from shop import models\n" EI_DOTTED_FN("for_types", "'models.User'")},
        {"shop/__init__.py", ""},
        {"shop/models.py", EI_DOTTED_USER},
        {"shop/other.py", EI_DOTTED_USER},
        {"shop/api/__init__.py", "from ..models import User\n"},
        {"shop/api/deep/__init__.py", ""},
        {"shop/api/deep/kinds.py", EI_DOTTED_USER},
        {"shop/by_name.py",
         "from shop import api, models\nfrom shop.api import deep\n"
         "from shop.models import User\n" EI_DOTTED_FN("name", "models.User") EI_DOTTED_FN(
             "empty_package", "deep.kinds.User") EI_DOTTED_FN("quoted", "'models.User'")
             EI_DOTTED_FN("nested", "models.User.Meta") EI_DOTTED_FN("of_class", "User.Meta")
                 EI_DOTTED_FN("exported", "api.User") EI_DOTTED_FN("no_class", "models.Usr")
                     EI_DOTTED_FN("no_inner", "models.User.Nope")},
        {"shop/by_path.py", EI_DOTTED_PATHS},
        {"shop/by_paths.py", EI_DOTTED_ONE_LINE},
        {"shop/by_deep_path.py",
         "import shop.api.deep.kinds\n"
         "\n\nclass Deep(shop.api.deep.kinds.User):\n    pass\n" EI_DOTTED_FN(
             "deep_path", "shop.api.deep.kinds.User") EI_DOTTED_FN("deep_base", "Deep")},
        {"shop/by_alias.py",
         "import shop.models as m\nimport shop.api.deep.kinds as k\n\n\n"
         "class Own(m.User):\n    pass\n" EI_DOTTED_FN("alias", "m.User")
             EI_DOTTED_FN("deep_alias", "k.User") EI_DOTTED_FN("inherited", "Own")},
        {"shop/in_function.py",
         "def in_function(y):\n    import shop.models\n    import shop.other\n\n"
         "    x: shop.other.User = y\n    x.save()\n"},
        {"shop/two_roots.py", "import shop.models\nimport plain as shop\n" EI_DOTTED_FN(
                                  "two_roots", "shop.models.User")},
        {"shop/rebound.py",
         "from shop import models\n\nmodels = object()\n" EI_DOTTED_FN("rebound", "models.User")},
        {"shop/unimported.py", EI_DOTTED_FN("unimported", "models.User")},
        {"shop/installed.py", "import numpy\n" EI_DOTTED_FN("installed", "numpy.User")}};
    static const EIPkgCall want[] = {{"name", ".shop.models.User.save"},
                                     {"quoted", ".shop.models.User.save"},
                                     {"nested", ".shop.models.User.Meta.save"},
                                     {"of_class", ".shop.models.User.Meta.save"},
                                     {"exported", ".shop.models.User.save"},
                                     {"path_first", ".shop.models.User.save"},
                                     {"path_second", ".shop.other.User.save"},
                                     {"path_base", ".shop.other.User.save"},
                                     {"no_init", ".bare.other.User.save"},
                                     {"a_module", NULL},
                                     {"renamed", NULL},
                                     {"paths_first", ".shop.models.User.save"},
                                     {"paths_second", ".shop.other.User.save"},
                                     {"deep_path", ".shop.api.deep.kinds.User.save"},
                                     {"alias", ".shop.models.User.save"},
                                     {"deep_alias", ".shop.api.deep.kinds.User.save"},
                                     {"inherited", ".shop.models.User.save"},
                                     {"in_function", ".shop.other.User.save"},
                                     {"empty_package", ".shop.api.deep.kinds.User.save"},
                                     {"short_alias", ".tools.kit.User.save"},
                                     {"own_name", ".shop.collections.Buffer.put"},
                                     {"for_types", ".shop.models.User.save"},
                                     {"no_class", NULL},
                                     {"no_inner", NULL},
                                     {"deep_base", ".shop.api.deep.kinds.User.save"},
                                     {"two_roots", NULL},
                                     {"rebound", NULL},
                                     {"unimported", NULL},
                                     {"installed", NULL},
                                     {"library", NULL}};
    static const EILangFile edit = {"shop/by_paths.py", EI_DOTTED_ONE_LINE "    x = None\n"};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("dotted", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("dotted", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, FILES);
    ASSERT_NOT_NULL(store);
    store = ei_rewrite_and_reindex(&lp, store, &edit);
    ASSERT_NOT_NULL(store);
    ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
              (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_TRUE(ei_pkgcall_right(store, lp.project, "dotted, repair", 0, want, WANTS));
    ei_cleanup(&lp, store);
    PASS();
}

/* The same in a package a manifest declares: its import leads to the package's
 * own file. */
TEST(ei_py_type_named_through_a_declared_package) {
    static const EILangFile files[] = {
        {"pyproject.toml", "[project]\nname = \"shop\"\nversion = \"1\"\n"},
        {"src/shop/__init__.py", "VERSION = 1\n"},
        {"src/shop/models.py", EI_DOTTED_USER},
        {"src/shop/other.py", EI_DOTTED_USER},
        {"tests/paths.py", EI_DOTTED_PATHS},
        {"tests/alias.py", "import shop.models as m\n" EI_DOTTED_FN("alias", "m.User")}};
    static const EIPkgCall want[] = {{"path_first", ".shop.models.User.save"},
                                     {"path_second", ".shop.other.User.save"},
                                     {"path_base", ".shop.other.User.save"},
                                     {"alias", ".shop.models.User.save"}};
    enum { FILES = sizeof(files) / sizeof(files[0]), WANTS = sizeof(want) / sizeof(want[0]) };
    bool seq = ei_pkgcall_case("dotted, declared", files, FILES, want, WANTS, 0);
    bool par = ei_pkgcall_case("dotted, declared", files, FILES, want, WANTS, EI_PKGCALL_PAD);
    ASSERT_TRUE(seq);
    ASSERT_TRUE(par);
    PASS();
}

/* `capi` is all of geo.raw for a type written through it. The search by name for an
 * untyped value keeps the package geo as its reach: its own file is in it. */
TEST(ei_py_renamed_module_leaves_the_search_by_name_alone) {
    static const EILangFile files[] = {
        {"geo/__init__.py", ""},
        {"geo/shapes.py", "from geo import raw as capi\n\n\n"
                          "class Shape:\n    @property\n    def srid(self):\n"
                          "        return capi.get_srid(self)\n\n\n"
                          "def same_place(a, b):\n    return a.srid == b.srid\n"},
        {"geo/raw/__init__.py", "from geo.raw.writer import get_srid\n"},
        {"geo/raw/writer.py", "def get_srid(x):\n    return x\n\n\n"
                              "class Writer:\n    @property\n    def srid(self):\n"
                              "        return 1\n"}};
    for (int pad = 0; pad <= EI_PKGCALL_PAD; pad += EI_PKGCALL_PAD) {
        EILangProj lp;
        cbm_store_t *store = ei_pkgcall_index(&lp, files, sizeof(files) / sizeof(files[0]), pad);
        int own = 0;
        int all = store ? ei_pkgcall_edges(store, lp.project, "USAGE", "same_place",
                                           ".geo.shapes.Shape.srid", &own)
                        : -1;
        ei_cleanup(&lp, store);
        ASSERT_EQ(all, 1);
        ASSERT_EQ(own, 1);
    }
    PASS();
}

/* Rewrite every file of `files` and index the same repository again, closing
 * `store` first: one update holds all of them. Returns the reopened store. */
static cbm_store_t *ei_rewrite_files_and_reindex(EILangProj *lp, cbm_store_t *store,
                                                 const EILangFile *files, int nfiles) {
    cbm_store_close(store);
    for (int i = 0; i < nfiles; i++) {
        if (th_write_file(TH_PATH(lp->tmpdir, files[i].name), files[i].content) != 0) {
            return NULL;
        }
    }
    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", lp->tmpdir);
    char *resp = cbm_mcp_handle_tool(lp->srv, "index_repository", args);
    free(resp);
    return cbm_store_open_path(lp->dbpath);
}

static bool ei_ends_with(const char *s, const char *suffix) {
    size_t n = s ? strlen(s) : 0;
    size_t m = strlen(suffix);
    return n >= m && strcmp(s + n - m, suffix) == 0;
}

/* One call of the barrel fixture below: the caller, the QN suffix of the
 * definition its import names through the barrels, and that of a decoy with
 * the same public name. */
typedef struct {
    const char *caller;
    const char *def;
    const char *decoy;
} ei_barrel_call_t;

/* How many of `c->caller`'s CALLS reach the definition and how many the
 * decoy; the strategy of the last edge onto the definition goes to
 * `strategy`. False when the store cannot be read. */
static bool ei_barrel_call_read(cbm_store_t *store, const char *project, const ei_barrel_call_t *c,
                                int *right, int *decoy, char *strategy, size_t strategy_sz) {
    *right = 0;
    *decoy = 0;
    strategy[0] = '\0';
    cbm_node_t *callers = NULL;
    int caller_count = 0;
    if (cbm_store_find_nodes_by_name(store, project, c->caller, &callers, &caller_count) !=
        CBM_STORE_OK) {
        return false;
    }
    bool ok = true;
    for (int i = 0; ok && i < caller_count; i++) {
        cbm_edge_t *calls = NULL;
        int call_count = 0;
        if (cbm_store_find_edges_by_source_type(store, callers[i].id, "CALLS", &calls,
                                                &call_count) != CBM_STORE_OK) {
            ok = false;
            break;
        }
        for (int j = 0; j < call_count; j++) {
            cbm_node_t target = {0};
            if (cbm_store_find_node_by_id(store, calls[j].target_id, &target) != CBM_STORE_OK) {
                continue;
            }
            if (ei_ends_with(target.qualified_name, c->def)) {
                (*right)++;
                const char *props = calls[j].properties_json ? calls[j].properties_json : "";
                const char *st = strstr(props, "\"strategy\":\"");
                const char *from = st ? st + strlen("\"strategy\":\"") : NULL;
                const char *end = from ? strchr(from, '"') : NULL;
                snprintf(strategy, strategy_sz, "%.*s", end ? (int)(end - from) : 0,
                         from ? from : "");
            } else if (ei_ends_with(target.qualified_name, c->decoy)) {
                (*decoy)++;
            }
            cbm_node_free_fields(&target);
        }
        cbm_store_free_edges(calls, call_count);
    }
    cbm_store_free_nodes(callers, caller_count);
    return ok;
}

/* The IMPORTS edge of `export { from as to } from './impl'` holds both names.
 * With two names of `len` characters: whether its properties are the whole
 * text, and how many calls through the barrel reach the definition. */
enum { EI_LONG_CAP = 2048 };
static bool ei_long_reexport_read(size_t len, int *whole, int *right) {
    char from[EI_LONG_CAP];
    char to[EI_LONG_CAP];
    char impl[EI_LONG_CAP];
    char barrel[EI_LONG_CAP];
    char app[EI_LONG_CAP];
    char want[EI_LONG_CAP];
    memset(from, 'f', len);
    memset(to, 't', len);
    from[len] = '\0';
    to[len] = '\0';
    snprintf(impl, sizeof(impl), "export function %s(): number { return 1; }\n", from);
    snprintf(barrel, sizeof(barrel), "export { %s as %s } from './impl';\n", from, to);
    snprintf(app, sizeof(app),
             "import { %s } from './lib';\n"
             "export function run(): number { return %s(); }\n",
             to, to);
    snprintf(want, sizeof(want),
             "{\"local_name\":\"%s\",\"reexport\":\"named\",\"imported\":\"%s\"}", to, from);
    const EILangFile f[] = {
        {"src/lib/impl.ts", impl},
        {"src/lib/index.ts", barrel},
        {"src/app.ts", app},
    };

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    if (!store) {
        return false;
    }
    cbm_edge_t *edges = NULL;
    int edge_count = 0;
    int64_t barrel_id = ei_node_id_for_file_label(store, lp.project, "src/lib/index.ts", "File");
    bool ok = barrel_id > 0 && cbm_store_find_edges_by_source_type(
                                   store, barrel_id, "IMPORTS", &edges, &edge_count) ==
                                   CBM_STORE_OK;
    *whole = 0;
    for (int i = 0; ok && i < edge_count; i++) {
        *whole += edges[i].properties_json && strcmp(edges[i].properties_json, want) == 0 ? 1 : 0;
    }
    cbm_store_free_edges(edges, edge_count);
    ei_barrel_call_t call = {"run", from, "none"};
    int decoy = 0;
    char strategy[64];
    ok = ok && ei_barrel_call_read(store, lp.project, &call, right, &decoy, strategy,
                                   sizeof(strategy));
    ei_cleanup(&lp, store);
    return ok;
}

/* Two long names (generated API clients have them) must still give whole
 * properties, never a cut text that is no JSON, and at a length names do reach
 * the call finds the definition. At 900 characters the imported name is not asked
 * for (cbm_pxc_ts_barrels_request: its key would not fit), so the call has no
 * edge to the definition today. */
TEST(ei_typescript_long_reexport_names_keep_whole_properties) {
    int whole = 0;
    int right = 0;
    ASSERT_TRUE(ei_long_reexport_read(150, &whole, &right));
    ASSERT_EQ(whole, 1);
    ASSERT_EQ(right, 1);
    ASSERT_TRUE(ei_long_reexport_read(900, &whole, &right));
    ASSERT_EQ(whole, 1);
    ASSERT_EQ(right, 0);
    PASS();
}

/* A barrel import keeps its target across an incremental update. The closure
 * repair resolves a re-parsed importer against proxies of the unchanged
 * files' nodes, which carry no edges, so its barrel walk found no re-export of
 * an unchanged barrel, and the import fell to the name fallback: onto a decoy
 * of the same public name here. It loads those edges as stand-ins now
 * (cbm_delta_load_standin_edges): a named re-export; a named one into a star
 * barrel over a plain module, whose definitions are stored too; and a named
 * one into a file the same update re-parses, whose edge the purge removed and
 * the inbound snapshot keeps. Every call must reach the same definition as in
 * the full index, on the closure route and on the legacy route, each proven by
 * the route probe, and on the closure route with the same strategy. The legacy
 * route, which only a test takes, runs no engine across files: the import map
 * answers there, for the direct import of `useDirect` too. Every re-export renames, so
 * the TypeScript resolver's own `export *` chase cannot bind a call, and no
 * barrel sits in a folder above its definitions. */
TEST(ei_ts_barrel_incremental_reindex_keeps_targets) {
    static const EILangFile f[] = {
        {"src/lib/impl.ts", "export function helper(): number { return 1; }\n"},
        {"src/lib/stars.ts", "export function viaStar(): number { return 2; }\n"},
        {"src/lib/late.ts", "export function lateFn(): number { return 3; }\n"},
        {"src/mid/index.ts", "export * from '../lib/stars';\n"},
        {"src/api/index.ts", "export { helper as apiHelper } from '../lib/impl';\n"
                             "export { viaStar as apiStar } from '../mid';\n"
                             "export { lateFn as apiLate } from '../lib/late';\n"},
        {"src/other/decoy.ts", "export function apiHelper(): number { return 7; }\n"
                               "export function apiStar(): number { return 8; }\n"
                               "export function apiLate(): number { return 9; }\n"},
        {"src/app/main.ts", "import { apiHelper, apiStar, apiLate } from '../api';\n"
                            "import { helper } from '../lib/impl';\n"
                            "export function useDirect(): number { return helper(); }\n"
                            "export function useHelper(): number { return apiHelper(); }\n"
                            "export function useStar(): number { return apiStar(); }\n"
                            "export function useLate(): number { return apiLate(); }\n"},
    };
    /* Body-only edits, of the importer and of the module behind the last
     * re-export (a new definition name would decline the closure route). */
    static const EILangFile edit1[] = {
        {"src/app/main.ts", "import { apiHelper, apiStar, apiLate } from '../api';\n"
                            "import { helper } from '../lib/impl';\n"
                            "export function useDirect(): number { return helper(); }\n"
                            "export function useHelper(): number { return apiHelper() * 1; }\n"
                            "export function useStar(): number { return apiStar() * 1; }\n"
                            "export function useLate(): number { return apiLate() * 1; }\n"},
        {"src/lib/late.ts", "export function lateFn(): number { return 3 + 1; }\n"},
    };
    static const EILangFile edit2[] = {
        {"src/app/main.ts", "import { apiHelper, apiStar, apiLate } from '../api';\n"
                            "import { helper } from '../lib/impl';\n"
                            "export function useDirect(): number { return helper(); }\n"
                            "export function useHelper(): number { return apiHelper() * 2; }\n"
                            "export function useStar(): number { return apiStar() * 2; }\n"
                            "export function useLate(): number { return apiLate() * 2; }\n"},
        {"src/lib/late.ts", "export function lateFn(): number { return 3 + 2; }\n"},
    };
    static const ei_barrel_call_t calls[] = {
        {"useHelper", "lib.impl.helper", "other.decoy.apiHelper"},
        {"useStar", "lib.stars.viaStar", "other.decoy.apiStar"},
        {"useLate", "lib.late.lateFn", "other.decoy.apiLate"},
        {"useDirect", "lib.impl.helper", "other.decoy.apiHelper"},
    };
    enum { EI_BARREL_CALLS = (int)(sizeof(calls) / sizeof(calls[0])) };
    char full[EI_BARREL_CALLS][64];

    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    ASSERT_NOT_NULL(store);
    /* The full index binds every call through its barrels: else nothing is
     * tested below. */
    for (int i = 0; i < EI_BARREL_CALLS; i++) {
        int right = 0;
        int decoy = 0;
        ASSERT_TRUE(ei_barrel_call_read(store, lp.project, &calls[i], &right, &decoy, full[i],
                                        sizeof(full[i])));
        printf("  [ts/barrel-incr] full %s: def=%d decoy=%d strategy=%s\n", calls[i].caller, right,
               decoy, full[i]);
        ASSERT_EQ(right, 1);
        ASSERT_EQ(decoy, 0);
        ASSERT_TRUE(strncmp(full[i], "lsp_", 4) == 0);
    }

    for (int round = 0; round < 2; round++) {
        bool legacy = round == 1;
        if (legacy) {
            cbm_pipeline_incremental_test_force_legacy_partial_once();
        }
        store = ei_rewrite_files_and_reindex(&lp, store, legacy ? edit2 : edit1, 2);
        ASSERT_NOT_NULL(store);
        ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
                  legacy ? (int)CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL
                         : (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
        for (int i = 0; i < EI_BARREL_CALLS; i++) {
            int right = 0;
            int decoy = 0;
            char strategy[64];
            ASSERT_TRUE(ei_barrel_call_read(store, lp.project, &calls[i], &right, &decoy, strategy,
                                            sizeof(strategy)));
            printf("  [ts/barrel-incr] %s %s: def=%d decoy=%d strategy=%s\n",
                   legacy ? "legacy" : "closure", calls[i].caller, right, decoy, strategy);
            ASSERT_EQ(right, 1);
            ASSERT_EQ(decoy, 0);
            ASSERT_STR_EQ(strategy, legacy ? "import_map" : full[i]);
        }
    }

    ei_cleanup(&lp, store);
    PASS();
}

/* What a barrel exports explicitly stays what it was across an update that does
 * not re-parse the barrel: the search reads its export lines from the stored
 * scope and its imports from the stored edges. `lateSafe`'s import ends in a
 * file the same update re-parses, so that edge is in the inbound snapshot only;
 * `ext` comes from a package that is not indexed. good.ts, which the barrel
 * star-exports, defines all three. */
TEST(ei_ts_explicit_export_update_keeps_targets) {
    static const EILangFile f[] = {
        {"src/evil.ts", "export function evil(): number { return 3; }\n"},
        {"src/late.ts", "export function lateFn(): number { return 4; }\n"},
        {"src/good.ts", "export function safe(): number { return 1; }\n"
                        "export function lateSafe(): number { return 1; }\n"
                        "export function ext(): number { return 1; }\n"},
        {"src/api/index.ts", "import { evil as safe } from '../evil';\n"
                             "import { lateFn as lateSafe } from '../late';\n"
                             "export { safe, lateSafe };\n"
                             "export { ext } from 'lodash';\n"
                             "export * from '../good';\n"},
        {"src/app/decoy.ts", "export function safe(): number { return 9; }\n"
                             "export function lateSafe(): number { return 9; }\n"
                             "export function ext(): number { return 9; }\n"},
        {"src/app/main.ts", "import { safe, lateSafe, ext } from '../api';\n"
                            "export function useSafe(): number { return safe(); }\n"
                            "export function useLate(): number { return lateSafe(); }\n"
                            "export function useExt(): number { return ext(); }\n"},
    };
    static const EILangFile edit1[] = {
        {"src/app/main.ts", "import { safe, lateSafe, ext } from '../api';\n"
                            "export function useSafe(): number { return safe() * 1; }\n"
                            "export function useLate(): number { return lateSafe() * 1; }\n"
                            "export function useExt(): number { return ext() * 1; }\n"},
        {"src/late.ts", "export function lateFn(): number { return 4 + 1; }\n"},
    };
    static const EILangFile edit2[] = {
        {"src/app/main.ts", "import { safe, lateSafe, ext } from '../api';\n"
                            "export function useSafe(): number { return safe() * 2; }\n"
                            "export function useLate(): number { return lateSafe() * 2; }\n"
                            "export function useExt(): number { return ext() * 2; }\n"},
        {"src/late.ts", "export function lateFn(): number { return 4 + 2; }\n"},
    };
    static const ei_barrel_call_t calls[] = {
        {"useSafe", "src.evil.evil", "src.good.safe"},
        {"useLate", "src.late.lateFn", "src.good.lateSafe"},
        {"useExt", "src.app.decoy.ext", "src.good.ext"}, /* the name guess */
    };
    static const cbm_incremental_route_t routes[] = {CBM_INCREMENTAL_ROUTE_NONE,
                                                     CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
                                                     CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL};
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    for (int round = 0; round < 3; round++) {
        if (round == 2) {
            cbm_pipeline_incremental_test_force_legacy_partial_once();
        }
        if (round > 0) {
            store = ei_rewrite_files_and_reindex(&lp, store, round == 1 ? edit1 : edit2, 2);
            ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(), (int)routes[round]);
        }
        ASSERT_NOT_NULL(store);
        for (int i = 0; i < (int)(sizeof(calls) / sizeof(calls[0])); i++) {
            int right = 0;
            int star = 0;
            char strategy[64];
            ASSERT_TRUE(ei_barrel_call_read(store, lp.project, &calls[i], &right, &star, strategy,
                                            sizeof(strategy)));
            printf("  [ts/explicit-update] round %d %s: right=%d star=%d strategy=%s\n", round,
                   calls[i].caller, right, star, strategy);
            ASSERT_EQ(right, 1);
            ASSERT_EQ(star, 0);
        }
    }
    ei_cleanup(&lp, store);
    PASS();
}

/* An update and a full index give an import the same answer, also when the file
 * it leads to has neither a star line nor an import: p.ts exports a function
 * under another name, in one line of its own. */
TEST(ei_ts_export_under_another_name_full_equals_update) {
    static const EILangFile f[] = {
        {"src/p.ts", "function mine(): number { return 5; }\nexport { mine as safe };\n"},
        {"src/decoy.ts", "export function safe(): number { return 9; }\n"},
        {"src/main.ts", "import { safe } from './p';\n"
                        "export function useSafe(): number { return safe(); }\n"},
    };
    static const EILangFile edit = {"src/main.ts",
                                    "import { safe } from './p';\n"
                                    "export function useSafe(): number { return safe() * 1; }\n"};
    static const ei_barrel_call_t call = {"useSafe", "src.p.mine", "src.decoy.safe"};
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    for (int round = 0; round < 2; round++) {
        if (round > 0) {
            store = ei_rewrite_and_reindex(&lp, store, &edit);
            ASSERT_EQ((int)cbm_pipeline_incremental_test_last_route(),
                      (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
        }
        ASSERT_NOT_NULL(store);
        int right = 0;
        int decoy = 0;
        char strategy[64];
        ASSERT_TRUE(ei_barrel_call_read(store, lp.project, &call, &right, &decoy, strategy,
                                        sizeof(strategy)));
        printf("  [ts/other-name] round %d: right=%d decoy=%d strategy=%s\n", round, right, decoy,
               strategy);
        ASSERT_EQ(right, 1);
        ASSERT_EQ(decoy, 0);
    }
    ei_cleanup(&lp, store);
    PASS();
}

enum { EI_RUNS = 7 };
/* An edit of a project, and what holds after it: how many files the update reads again,
 * and the definition that each run<i> calls (NULL: none that is known). */
typedef struct {
    EILangFile file;
    int read;
    const char *def[EI_RUNS];
} ei_follow_t;

/* Whether each edit, one after the other, is repaired with these results. */
static bool ei_updates_follow(const char *what, const EILangFile *files, int nfiles,
                              const ei_follow_t *edits, int count) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    bool ok = store != NULL;
    for (int i = 0; ok && i < count; i++) {
        store = ei_rewrite_and_reindex(&lp, store, &edits[i].file);
        ok = store != NULL;
        int route = (int)cbm_pipeline_incremental_test_last_route();
        int read = cbm_pipeline_incremental_test_last_closure_plan().files;
        printf("  [%s] edit %d of %s: route %d, %d files read\n", what, i, edits[i].file.name,
               route, read);
        for (int c = 0; ok && c < EI_RUNS; c++) {
            char caller[8];
            char strategy[64];
            int right = 0;
            int decoy = 0;
            const char *def = edits[i].def[c];
            snprintf(caller, sizeof(caller), "run%d", c + 1);
            ei_barrel_call_t call = {caller, def ? def : "none", "none"};
            ok = ei_barrel_call_read(store, lp.project, &call, &right, &decoy, strategy,
                                     sizeof(strategy)) &&
                 right == (def ? 1 : 0) && !(def && strcmp(strategy, "suffix_match") == 0);
            if (!ok) {
                printf("  %s: %d calls to %s, strategy %s\n", caller, right, def ? def : "none",
                       strategy);
            }
        }
        ok = ok && route == (int)CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR && read == edits[i].read;
    }
    ei_cleanup(&lp, store);
    return ok;
}

/* A file that imports through an index has its edge into the index, not into the
 * file that defines the name. When that file's declarations change, an update
 * reads it again all the same, as if it had imported the file directly: a class
 * that it uses as a type gets another base (`run1`, and through a second index
 * `run2`), a value turns into a function (`run3`, under two other names), one of two
 * functions of the same name goes, so that the other one is meant (`run4`, and
 * `run5` with a file without an import or export line, and `run7` through a name
 * that the first index gets back from the second). Another body alone reads
 * the edited file only, and app6.ts, which imports another name from the same
 * index, is left alone. */
TEST(ei_ts_importers_through_an_index_follow_an_update) {
#define EI_BASE "import { Base, Other } from './base';\n"
    static const EILangFile f[] = {
        {"src/base.ts", "export class Base { go(): number { return 1; } }\n"
                        "export class Other { go(): number { return 2; } }\n"},
        {"src/a.ts", EI_BASE "export class E extends Base { own(): number { return 3; } }\n"},
        {"src/v.ts", "export const mine = 1;\n"},
        {"src/one.ts", "export function dup(): number { return 1; }\n"
                       "export function bare(): number { return 1; }\n"},
        {"src/two.ts", "export function dup(): number { return 2; }\n"
                       "export function rest(): number { return 2; }\n"},
        {"src/plain.js", "function bare() { return 6; }\nfunction last() { return 6; }\n"},
        {"src/lib/index.ts", "export * from '../a';\n"
                             "export * from '../one';\n"
                             "export * from '../two';\n"
                             "export * from '../plain.js';\n"
                             "export { mine as safe } from '../v';\n"
                             "export { ring } from '../top';\n"},
        {"src/top/index.ts", "import { E, safe } from '../lib';\n"
                             "export { E, safe as sure };\n"
                             "export { dup, dup as ring } from '../lib';\n"},
        {"src/app1.ts", "import { E } from './lib';\n"
                        "export function run1(e: E): number { return e.go(); }\n"},
        {"src/app2.ts", "import { E } from './top';\n"
                        "export function run2(e: E): number { return e.go(); }\n"},
        {"src/app3.ts", "import { sure as s } from './top';\n"
                        "export function run3(): number { return s(); }\n"},
        {"src/app4.ts", "import { dup } from './top';\n"
                        "export function run4(): number { return dup(); }\n"},
        {"src/app5.ts", "import { bare } from './lib';\n"
                        "export function run5(): number { return bare(); }\n"},
        {"src/app6.ts", "import { rest } from './lib';\n"
                        "export function run6(): number { return rest(); }\n"},
        {"src/app7.ts", "import { ring } from './lib';\n"
                        "export function run7(): number { return ring(); }\n"},
    };
    static const ei_follow_t edits[] = {
        {{"src/one.ts", "export function dup(): number { return 7; }\n"
                        "export function bare(): number { return 1; }\n"},
         1,
         {"src.base.Base.go", "src.base.Base.go", NULL, NULL, NULL, "src.two.rest", NULL}},
        /* also in a class with a base from another file */
        {{"src/a.ts", EI_BASE "export class E extends Base { own(): number { return 4; } }\n"},
         1,
         {"src.base.Base.go", "src.base.Base.go", NULL, NULL, NULL, "src.two.rest", NULL}},
        /* a.ts, both indexes, app1.ts, app2.ts */
        {{"src/a.ts", EI_BASE "export class E extends Other { own(): number { return 4; } }\n"},
         5,
         {"src.base.Other.go", "src.base.Other.go", NULL, NULL, NULL, "src.two.rest", NULL}},
        /* v.ts, both indexes, app3.ts */
        {{"src/v.ts", "export function mine(): number { return 1; }\n"},
         4,
         {"src.base.Other.go", "src.base.Other.go", "src.v.mine", NULL, NULL, "src.two.rest",
          NULL}},
        /* two.ts, the index, app4.ts, app7.ts, and app6.ts for `rest` */
        {{"src/two.ts", "export function rest(): number { return 2; }\n"},
         5,
         {"src.base.Other.go", "src.base.Other.go", "src.v.mine", "src.one.dup", NULL,
          "src.two.rest", "src.one.dup"}},
        /* plain.js, the index, app5.ts */
        {{"src/plain.js", "function last() { return 6; }\n"},
         3,
         {"src.base.Other.go", "src.base.Other.go", "src.v.mine", "src.one.dup", "src.one.bare",
          "src.two.rest", "src.one.dup"}},
    };
#undef EI_BASE
    ASSERT_TRUE(ei_updates_follow("ts/index-importers", f, (int)(sizeof(f) / sizeof(f[0])), edits,
                                  (int)(sizeof(edits) / sizeof(edits[0]))));
    PASS();
}

/* The same through a default export, under whatever name it is imported: as a type (`run1`
 * through an index, `run3` directly), called (`run2`, through two files), and under a
 * string name, which has its quotes in the source and none in what it is compared with
 * (`run4`, `run5`). An edit of a default function reads what imports it, not what imports
 * the index's other names. `run6` has the whole index as `U`, whose names can be any of
 * them: it is read with each. `run7` has a type by the default import of a second index. */
TEST(ei_ts_default_exports_follow_an_update) {
#define EI_BASE "import { Base, Other } from './base';\n"
    static const EILangFile f[] = {
        {"src/base.ts", "export class Base { go(): number { return 1; } }\n"
                        "export class Other { go(): number { return 2; } }\n"},
        {"src/Pill.ts", EI_BASE "export default class Pill extends Base {}\n"},
        {"src/fab.ts", "function make(): number { return 1; }\nexport default make;\n"},
        {"src/ui/index.ts", "export { default as Pill } from '../Pill';\n"
                            "export { default as build } from '../fab';\n"
                            "export { default as \"a b\" } from '../Pill';\n"},
        {"src/top/index.ts", "export { build as default } from '../ui';\n"},
        {"src/app1.ts", "import { Pill } from './ui';\n"
                        "export function run1(p: Pill): number { return p.go(); }\n"},
        {"src/app2.ts", "import make from './top';\n"
                        "export function run2(): number { return make(); }\n"},
        {"src/app3.ts", "import Any from './Pill';\n"
                        "export function run3(p: Any): number { return p.go(); }\n"},
        {"src/app4.ts", "import { \"a b\" as P } from './ui';\n"
                        "export function run4(p: P): number { return p.go(); }\n"},
        {"src/app5.ts", "import { \"Pill\" as Q } from './ui';\n"
                        "export function run5(p: Q): number { return p.go(); }\n"},
        {"src/app6.tsx", "import * as U from './ui';\n"
                         "export function run6() { return <U.build />; }\n"},
        {"src/kit/index.ts", "export { Pill as default } from '../ui';\n"},
        {"src/app7.ts", "import Kit from './kit';\n"
                        "export function run7(p: Kit): number { return p.go(); }\n"},
    };
    static const ei_follow_t edits[] = {
        /* Pill.ts, its index, app1.ts, app3.ts, app4.ts, app5.ts, app6.tsx, app7.ts */
        {{"src/Pill.ts", EI_BASE "export default class Pill extends Other {}\n"},
         8,
         {"src.base.Other.go", "src.fab.make", "src.base.Other.go", "src.base.Other.go",
          "src.base.Other.go", "src.fab.make", "src.base.Other.go"}},
        /* fab.ts, the index, app2.ts, app6.tsx */
        {{"src/fab.ts", "function make(n: string): number { return 1; }\nexport default make;\n"},
         4,
         {"src.base.Other.go", "src.fab.make", "src.base.Other.go", "src.base.Other.go",
          "src.base.Other.go", "src.fab.make", "src.base.Other.go"}},
    };
#undef EI_BASE
    ASSERT_TRUE(ei_updates_follow("ts/default-importers", f, (int)(sizeof(f) / sizeof(f[0])), edits,
                                  (int)(sizeof(edits) / sizeof(edits[0]))));
    PASS();
}

/* `lib.foo()` after `const lib = require('./lib')`, where two files behind the index have a
 * foo: when the first loses it, an update calls the second, as a full index does. */
TEST(ei_js_require_of_an_index_follows_an_update) {
    static const EILangFile f[] = {
        {"src/lib/index.ts", "export * from './a';\nexport * from './b';\n"},
        {"src/lib/a.ts", "export function foo() { return 1; }\n"
                         "export function rest() { return 1; }\n"},
        {"src/lib/b.ts", "export function foo() { return 2; }\n"},
        {"src/app.js", "const lib = require('./lib');\n"
                       "function run1() { return lib.foo(); }\n"
                       "module.exports = run1;\n"},
    };
    static const ei_follow_t edits[] = {
        /* a.ts, the index, app.js */
        {{"src/lib/a.ts", "export function rest() { return 1; }\n"}, 3, {"src.lib.b.foo"}},
    };
    ASSERT_TRUE(
        ei_updates_follow("js/require-index", f, (int)(sizeof(f) / sizeof(f[0])), edits, 1));
    PASS();
}

/* A row in which `key` has another value: of the row itself, or of its first
 * definition. A key that it does not have is added; without a key, the first
 * definition is there twice. */
static char *ei_row_with(const char *row, bool of_def, const char *key) {
    yyjson_doc *read = yyjson_read(row, strlen(row), 0);
    yyjson_mut_doc *doc = read ? yyjson_doc_mut_copy(read, NULL) : NULL;
    yyjson_mut_val *root = yyjson_mut_doc_get_root(doc);
    yyjson_mut_val *defs = yyjson_mut_obj_get(root, "lsp");
    yyjson_mut_val *def = yyjson_mut_arr_get_first(defs);
    bool done = key ? yyjson_mut_obj_put(of_def ? def : root, yyjson_mut_strcpy(doc, key),
                                         yyjson_mut_str(doc, "changed"))
                    : yyjson_mut_arr_append(defs, yyjson_mut_val_mut_copy(doc, def));
    char *out = done ? yyjson_mut_write(doc, 0, NULL) : NULL;
    yyjson_mut_doc_free(doc);
    yyjson_doc_free(read);
    return out;
}

/* What an update hides of a changed file is a list of two values: the bases and
 * the field types of a definition, for which the row has a number. Any other
 * value counts, whatever the writer writes: this row has one of each kind that a
 * JS/TS row can have, and a key that no row has yet. The base address of an
 * axios client was missing from the list of keys that this replaced. */
TEST(ei_ts_every_value_of_a_row_counts) {
    static const char src[] = "import axios from 'axios';\n"
                              "import { Base } from './base';\n"
                              "export const api = axios.create({ baseURL: '/v1' });\n"
                              "export class E extends Base { part: Base; go(x: Base) {} }\n";
    CBMFileResult *result = cbm_extract_file(src, (int)sizeof(src) - 1, CBM_LANG_TYPESCRIPT, "p",
                                             "src/a.ts", 0, NULL, NULL);
    ASSERT_NOT_NULL(result);
    static const char *types[] = {"Base"};
    static const char *decorators[] = {"@deco", NULL};
    CBMLSPDef defs[] = {{.qualified_name = "p.src.a.E",
                         .short_name = "E",
                         .label = "Class",
                         .receiver_type = "p.src.a",
                         .def_module_qn = "p.src.a",
                         .return_types = "Base",
                         .embedded_types = "Base",
                         .field_defs = "part:p.src.base.Base",
                         .method_names_str = "go",
                         .signature_param_types = types,
                         .signature_param_count = 1,
                         .signature_param_marks = "p",
                         .lang = CBM_LANG_TYPESCRIPT,
                         .namespace_name = "n",
                         .trait_qn = "t",
                         .decorators = decorators,
                         .alias_target = "a",
                         .is_override = true,
                         .mixin_refs = "i:M",
                         .type_scope = "Base=p.src.base.Base",
                         .supertype_kinds = "e",
                         .member_rules = "r",
                         .members_unread = true,
                         .type_params = "T"}};
    CBMFileResult *cache[] = {result};
    const cbm_file_info_t files[] = {{.rel_path = "src/a.ts", .language = CBM_LANG_TYPESCRIPT}};
    const int starts[] = {0, 1};
    cbm_lsp_surface_row_t *rows = NULL;
    int count = 0;
    int rc = cbm_lsp_surface_build_rows(NULL, "p", cache, files, 1, defs, starts, &rows, &count);
    const char *row = rc == 0 && count == 1 ? rows[0].defs_json : NULL;
    yyjson_doc *doc = row ? yyjson_read(row, strlen(row), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *of[] = {root, yyjson_arr_get_first(yyjson_obj_get(root, "lsp"))};
    bool whole = yyjson_obj_get(root, "http") && yyjson_obj_get(root, "dl") &&
                 yyjson_obj_get(root, "see") && yyjson_obj_size(of[1]) > 25 &&
                 cbm_lsp_surface_same_declarations(row, row);
    char *twice = row ? ei_row_with(row, true, NULL) : NULL;
    bool number = twice && !cbm_lsp_surface_same_declarations(row, twice) &&
                  !cbm_lsp_surface_same_declarations(twice, row);
    free(twice);
    int wrong = 0;
    for (int part = 0; part < 2; part++) {
        yyjson_obj_iter it = yyjson_obj_iter_with(of[part]);
        yyjson_val *key = NULL;
        do {
            key = yyjson_obj_iter_next(&it);
            const char *name = key ? yyjson_get_str(key) : "one that no row has yet";
            bool hidden = part == 1 && (strcmp(name, "emb") == 0 || strcmp(name, "fd") == 0);
            char *changed = row ? ei_row_with(row, part == 1, name) : NULL;
            if (!changed || cbm_lsp_surface_same_declarations(row, changed) != hidden ||
                cbm_lsp_surface_same_declarations(changed, row) != hidden) {
                printf("  [ts/row] %s of the %s: %s\n", name, part ? "definition" : "row",
                       hidden ? "counts" : "is hidden");
                wrong++;
            }
            free(changed);
        } while (key);
    }
    yyjson_doc_free(doc);
    cbm_store_free_lsp_surfaces(rows, count);
    cbm_free_result(result);
    ASSERT_TRUE(whole);
    ASSERT_TRUE(number);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* A full index finds the class behind a field's type in more ways than the imports
 * of the file show. Each time the type goes from User to Order, or comes to be
 * Order: a call through the field in another file has to follow, imported directly
 * or through an index, as in a full index of the same text. */
TEST(ei_ts_field_types_follow_an_update_however_they_are_found) {
#define EI_TWO \
    "export class User { hit() { return 1; } }\nexport class Order { hit() { return 2; } }\n"
    static const struct {
        const char *what;
        const char *more; /* src/more.ts */
        const char *head; /* of src/d.ts */
        const char *before;
        const char *after;
    } shapes[] = {
        {"import = require", "", "import user = require('./user');\n", "user.User", "user.Order"},
        {"import type = require", "", "import type user = require('./user');\n", "user.User",
         "user.Order"},
        {"export as namespace", EI_TWO "export as namespace more;\n", "", "more.User",
         "more.Order"},
        {"declare global",
         "import * as m from './user';\n"
         "declare global { namespace App {\n"
         "  class User extends m.User {}\n  class Order extends m.Order {}\n} }\n",
         "", "App.User", "App.Order"},
        {"namespace of a script file", "namespace Api {\n" EI_TWO "}\n", "", "Api.User",
         "Api.Order"},
        {"no type before", "namespace Api {\n" EI_TWO "}\n", "", "string", "Api.Order"},
    };
    int wrong = 0;
    for (size_t i = 0; i < sizeof(shapes) / sizeof(shapes[0]); i++) {
        for (int index = 0; index < 2; index++) {
            char text[2][256];
            for (int k = 0; k < 2; k++) {
                snprintf(text[k], sizeof(text[k]), "%sexport class H { svc: %s = null as any; }\n",
                         shapes[i].head, k ? shapes[i].after : shapes[i].before);
            }
            EILangFile f[] = {
                {"src/user.ts", EI_TWO},
                {"src/other.ts", EI_TWO},
                {"src/more.ts", shapes[i].more},
                {"src/d.ts", text[0]},
                {"src/lib.ts", "export * from './d';\n"},
                {"src/app.ts", index ? "import { H } from './lib';\n"
                                       "export function run(h: H) { return h.svc.hit(); }\n"
                                     : "import { H } from './d';\n"
                                       "export function run(h: H) { return h.svc.hit(); }\n"},
            };
            const int count = (int)(sizeof(f) / sizeof(f[0]));
            static const ei_barrel_call_t call = {"run", "Order.hit", "User.hit"};
            int right[2] = {0};
            int stale[2] = {0};
            char strategy[64];
            for (int full = 0; full < 2; full++) {
                f[3].content = text[full];
                EILangProj lp;
                cbm_store_t *store = ei_index_files(&lp, f, count);
                if (!full) {
                    const EILangFile edit = {"src/d.ts", text[1]};
                    store = ei_rewrite_and_reindex(&lp, store, &edit);
                }
                bool read = store && ei_barrel_call_read(store, lp.project, &call, &right[full],
                                                         &stale[full], strategy, sizeof(strategy));
                ei_cleanup(&lp, store);
                ASSERT_TRUE(read);
            }
            if (right[0] != 1 || stale[0] != 0 || right[1] != 1 || stale[1] != 0) {
                printf("  [ts/field-type] %s, %s: update %d right %d stale, full %d and %d\n",
                       shapes[i].what, index ? "index" : "direct", right[0], stale[0], right[1],
                       stale[1]);
                wrong++;
            }
        }
    }
#undef EI_TWO
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* The update compares the row of the edited file with the stored one, to tell an
 * edit that importers see from one of a body or a comment. An edit of each kind:
 * every one that can change what a call in another file reaches has to count.
 * Class E has a base and types from another file, which the update does not know
 * when it looks at a.ts. */
TEST(ei_ts_every_change_that_importers_see_counts) {
#define EI_CLASS(deco, exp, base, impl, field, made, getter, param, ret, dep, body)              \
    "import { Base, Other, Shape, Form } from './base';\n" deco "\n" exp "class E extends " base \
    " implements " impl " {\n  part: " field ";\n  static made: " made ";\n  " getter            \
    " { return null!; }\n  constructor(private readonly dep: " dep                               \
    ") { super(); }\n  go(x: " param "): " ret " { " body " }\n}\n"
#define EI_PLAIN(text) "import { Base, Other, Shape, Form } from './base';\n" text "\n"
    static const char whole[] = EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base",
                                         "get size(): Base", "Base", "Base", "Base", "return x;");
    static const struct {
        const char *what;
        const char *before;
        const char *after;
        bool seen;
    } edits[] = {
        {"base class", whole,
         EI_CLASS("@deco()", "export ", "Other", "Shape", "Base", "Base", "get size(): Base",
                  "Base", "Base", "Base", "return x;"),
         true},
        {"interface", whole,
         EI_CLASS("@deco()", "export ", "Base", "Form", "Base", "Base", "get size(): Base", "Base",
                  "Base", "Base", "return x;"),
         true},
        {"field type", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Other", "Base", "get size(): Base",
                  "Base", "Base", "Base", "return x;"),
         true},
        {"static field type", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Other", "get size(): Base",
                  "Base", "Base", "Base", "return x;"),
         true},
        {"getter's type", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "get size(): Other",
                  "Base", "Base", "Base", "return x;"),
         true},
        {"getter to method", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "size(): Base", "Base",
                  "Base", "Base", "return x;"),
         true},
        {"parameter type", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "get size(): Base",
                  "Other", "Base", "Base", "return x;"),
         true},
        {"return type", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "get size(): Base", "Base",
                  "Other", "Base", "return x;"),
         true},
        {"field in the constructor", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "get size(): Base", "Base",
                  "Base", "Other", "return x;"),
         true},
        {"decorator", whole,
         EI_CLASS("@other()", "export ", "Base", "Shape", "Base", "Base", "get size(): Base",
                  "Base", "Base", "Base", "return x;"),
         true},
        {"not exported", whole,
         EI_CLASS("@deco()", "", "Base", "Shape", "Base", "Base", "get size(): Base", "Base",
                  "Base", "Base", "return x;"),
         true},
        {"interface field", EI_PLAIN("export interface E { part: Base }"),
         EI_PLAIN("export interface E { part: Other }"), true},
        {"interface base", EI_PLAIN("export interface E extends Shape { a: number }"),
         EI_PLAIN("export interface E extends Form { a: number }"), true},
        {"function's type", EI_PLAIN("export function E(x: Base): Base { return x; }"),
         EI_PLAIN("export function E(x: Base): Other { return x; }"), true},
        {"value to function", EI_PLAIN("export const E = 1;"),
         EI_PLAIN("export function E() { return 1; }"), true},
        {"interface to class", EI_PLAIN("export interface E { a: number }"),
         EI_PLAIN("export class E { a: number }"), true},
        {"field of any gets a class", EI_PLAIN("export interface E { part: any }"),
         EI_PLAIN("export interface E { part: Base }"), true},
        {"field type of the file's own",
         EI_PLAIN("class P {}\nclass Q {}\nexport interface E { part: P; base: Base }"),
         EI_PLAIN("class P {}\nclass Q {}\nexport interface E { part: Q; base: Base }"), true},
        {"field's name", EI_PLAIN("export interface E { part: Base }"),
         EI_PLAIN("export interface E { whole: Base }"), true},
        {"field in another class",
         EI_PLAIN("export class E { part: Base = null!; }\nexport class F {}"),
         EI_PLAIN("export class E {}\nexport class F { part: Base = null!; }"), true},
        {"field type that nothing here declares",
         EI_PLAIN("export interface E { part: models.Base }"),
         EI_PLAIN("export interface E { part: models.Other }"), true},
        {"field type of a namespace",
         EI_PLAIN("import * as ns from './base';\nexport interface E { part: ns.Base }"),
         EI_PLAIN("import * as ns from './base';\nexport interface E { part: ns.Other }"), true},
        {"base address of requests",
         EI_PLAIN("import axios from 'axios';\n"
                  "export const E = axios.create({ baseURL: '/v1' });"),
         EI_PLAIN("import axios from 'axios';\n"
                  "export const E = axios.create({ baseURL: '/v2' });"),
         true},
        {"one of two overloads",
         EI_PLAIN("export function E(x: Base): Base;\nexport function E(x: Other): Other;\n"
                  "export function E(x: any) { return x; }"),
         EI_PLAIN("export function E(x: Base): Base;\nexport function E(x: any) { return x; }"),
         true},
        {"method's body", whole,
         EI_CLASS("@deco()", "export ", "Base", "Shape", "Base", "Base", "get size(): Base", "Base",
                  "Base", "Base", "return this.dep;"),
         false},
        {"comment", whole,
         EI_CLASS("@deco()", "/* c */ export ", "Base", "Shape", "Base", "Base", "get size(): Base",
                  "Base", "Base", "Base", "return x;"),
         false},
        {"function's body", EI_PLAIN("export function E(x: Base): Base { return x; }"),
         EI_PLAIN("export function E(x: Base): Base { return x.base(); }"), false},
        {"value", EI_PLAIN("export const E = 1;"), EI_PLAIN("export const E = 2;"), false},
        {"parameter's name",
         EI_PLAIN("export class E extends Base { go(a: number) { return 1; } }"),
         EI_PLAIN("export class E extends Base { go(b: number) { return 1; } }"), false},
        {"default value", EI_PLAIN("export function E(a: number) { return 1; }"),
         EI_PLAIN("export function E(a: number = 1) { return 1; }"), false},
        {"fields of built-in types", EI_PLAIN("export interface E { part: Base; a: string }"),
         EI_PLAIN("export interface E { part: Base; a?: any; b: number; c: null }"), false},
    };
#undef EI_CLASS
#undef EI_PLAIN
    static const EILangFile f[] = {
        {"src/base.ts", "export class Base { base(): Base { return this; } }\n"
                        "export class Other { other(): number { return 2; } }\n"
                        "export interface Shape { a: number }\n"
                        "export interface Form { b: number }\n"},
        {"src/a.ts", whole},
        {"src/lib.ts", "export * from './a';\n"},
        {"src/app.ts", "import { E } from './lib';\n"
                       "export function run(e: E) { return e; }\n"},
    };
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, (int)(sizeof(f) / sizeof(f[0])));
    const char *now = whole;
    int wrong = 0;
    for (int i = 0; i < (int)(sizeof(edits) / sizeof(edits[0])); i++) {
        if (strcmp(now, edits[i].before) != 0) {
            const EILangFile before = {"src/a.ts", edits[i].before};
            store = ei_rewrite_and_reindex(&lp, store, &before);
        }
        const EILangFile after = {"src/a.ts", edits[i].after};
        store = ei_rewrite_and_reindex(&lp, store, &after);
        ASSERT_NOT_NULL(store);
        now = edits[i].after;
        cbm_incremental_closure_plan_t plan = cbm_pipeline_incremental_test_last_closure_plan();
        bool seen = plan.decline != NULL || plan.surface_changed == 1;
        if (seen != edits[i].seen || (!seen && plan.files != 1)) {
            printf("  [ts/seen] %s: %s, surface changed %d, %d files read\n", edits[i].what,
                   plan.decline ? plan.decline : "repaired", plan.surface_changed, plan.files);
            wrong++;
        }
    }
    ei_cleanup(&lp, store);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* The edits of one file and whether the update has to see them: the loop the
 * Python and Rust tests below share with the TypeScript one above. */
typedef struct {
    const char *what;
    const char *before;
    const char *after;
    bool seen;
} EIDeclEdit;

static int ei_declared_edits(const char *lang, const EILangFile *files, int nfiles,
                             const char *path, const EIDeclEdit *edits, int nedits) {
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    if (!store) {
        return -1;
    }
    const char *now = NULL;
    for (int i = 0; i < nfiles; i++) {
        if (strcmp(files[i].name, path) == 0) {
            now = files[i].content;
        }
    }
    int wrong = 0;
    for (int i = 0; i < nedits && store; i++) {
        if (!now || strcmp(now, edits[i].before) != 0) {
            const EILangFile before = {path, edits[i].before};
            store = ei_rewrite_and_reindex(&lp, store, &before);
        }
        const EILangFile after = {path, edits[i].after};
        store = ei_rewrite_and_reindex(&lp, store, &after);
        now = edits[i].after;
        cbm_incremental_closure_plan_t plan = cbm_pipeline_incremental_test_last_closure_plan();
        bool seen = plan.decline != NULL || plan.surface_changed == 1;
        if (seen != edits[i].seen || (!seen && plan.files != 1)) {
            printf("  [%s/seen] %s: %s, surface changed %d, %d files read\n", lang, edits[i].what,
                   plan.decline ? plan.decline : "repaired", plan.surface_changed, plan.files);
            wrong++;
        }
    }
    if (!store) {
        wrong = -1;
    }
    ei_cleanup(&lp, store);
    return wrong;
}

/* Python: class E has bases and annotations from another file, which a full index
 * writes as the project's QNs and the update, looking at a.py alone, as
 * spelled. Every edit that can change what a call in another file reaches has to
 * count (here: a full index); a body or a comment reads a.py alone. */
TEST(ei_py_every_change_that_importers_see_counts) {
#define EI_PYCLASS(imp, deco, bases, field, attr, dep, param, ret, method, body, extra)      \
    imp "\n\n" deco "\nclass E(" bases "):\n    part: " field "\n    " attr                  \
        " = 1\n\n    def __init__(self, dep: " dep "):\n        self.dep: " dep " = dep\n\n" \
        "    def " method "(self, x: " param ") -> " ret ":\n        " body "\n" extra       \
        "\n\ndef helper(x: Base) -> Base:\n    return x\n\n\nVALUE = 1\n"
#define EI_PYIMP "from .base import Base, Other, Mixin, deco, other"
    static const char whole[] = EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base",
                                           "Base", "Base", "go", "return x", "");
    static const EIDeclEdit edits[] = {
        {"base class", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Other", "Base", "size", "Base", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"one more base", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base, Mixin", "Base", "size", "Base", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"decorator", whole,
         EI_PYCLASS(EI_PYIMP, "@other", "Base", "Base", "size", "Base", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"class field annotation", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Other", "size", "Base", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"class attribute", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "width", "Base", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"field annotation in __init__", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Other", "Base", "Base", "go",
                    "return x", ""),
         true},
        {"parameter annotation", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Other", "Base", "go",
                    "return x", ""),
         true},
        {"return annotation", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Base", "Other", "go",
                    "return x", ""),
         true},
        {"method name", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Base", "Base", "run",
                    "return x", ""),
         true},
        {"one more method", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Base", "Base", "go",
                    "return x", "\n    def more(self) -> Base:\n        return self.dep\n"),
         true},
        {"import", whole,
         EI_PYCLASS("from .base import Other as Base, Mixin, deco, other", "@deco", "Base", "Base",
                    "size", "Base", "Base", "Base", "go", "return x", ""),
         true},
        {"field of object gets a class",
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "object", "size", "Base", "Base", "Base", "go",
                    "return x", ""),
         whole, true},
        {"method's body", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Base", "Base", "go",
                    "return self.dep", ""),
         false},
        {"comment", whole,
         EI_PYCLASS(EI_PYIMP "  # the bases", "@deco", "Base", "Base", "size", "Base", "Base",
                    "Base", "go", "return x", ""),
         false},
        {"statement in a body", whole,
         EI_PYCLASS(EI_PYIMP, "@deco", "Base", "Base", "size", "Base", "Base", "Base", "go",
                    "y = x\n        return y", ""),
         false},
    };
#undef EI_PYCLASS
#undef EI_PYIMP
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"pkg/base.py", "class Base:\n    def base(self):\n        return self\n\n\n"
                        "class Other:\n    def other(self):\n        return 2\n\n\n"
                        "class Mixin:\n    def mix(self):\n        return 3\n\n\n"
                        "def deco(f):\n    return f\n\n\ndef other(f):\n    return f\n"},
        {"pkg/a.py", whole},
        {"pkg/app.py", "from .a import E, helper\n\n\ndef run(e: E):\n    e.go(e.part)\n"
                       "    return helper(e.dep).base()\n"},
    };
    ASSERT_EQ(ei_declared_edits("py", f, (int)(sizeof(f) / sizeof(f[0])), "pkg/a.py", edits,
                                (int)(sizeof(edits) / sizeof(edits[0]))),
              0);
    PASS();
}

/* Rust: struct E, its impl blocks and functions name types of another module,
 * which a full index resolves through the `use` line and the update, looking at
 * a.rs alone, keeps as spelled. */
TEST(ei_rust_every_change_that_importers_see_counts) {
#define EI_RSFILE(use, derive, field, fname, trait, param, ret, method, body, extra)            \
    use "\n\n#[derive(" derive ")]\npub struct E {\n    pub " fname ": " field                  \
        ",\n}\n\nimpl " trait " for E {\n    fn a(&self) {}\n}\n\nimpl E {\n    pub fn " method \
        "(&self, x: " param ") -> " ret " {\n        " body "\n    }\n" extra                   \
        "}\n\npub fn helper(x: Base) -> Base {\n    x\n}\n\npub const VALUE: u32 = 1;\n"
#define EI_RSUSE "use crate::base::{Base, Other, Shape, Form};"
    static const char whole[] =
        EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Base", "Base", "go", "x", "");
    static const EIDeclEdit edits[] = {
        {"field type", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Other", "part", "Shape", "Base", "Base", "go", "x", ""),
         true},
        {"field name", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "piece", "Shape", "Base", "Base", "go", "x", ""),
         true},
        {"impl trait", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Form", "Base", "Base", "go", "x", ""), true},
        {"parameter type", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Other", "Base", "go", "x", ""),
         true},
        {"return type", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Base", "Other", "go", "x", ""),
         true},
        {"method name", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Base", "Base", "run", "x", ""),
         true},
        {"one more method", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Base", "Base", "go", "x",
                   "    pub fn more(&self) -> Other {\n        Other\n    }\n"),
         true},
        {"use line", whole,
         EI_RSFILE("use crate::base::{Other as Base, Shape, Form};", "Debug", "Base", "part",
                   "Shape", "Base", "Base", "go", "x", ""),
         true},
        {"field of u32 gets a type of the project",
         EI_RSFILE(EI_RSUSE, "Debug", "u32", "part", "Shape", "Base", "Base", "go", "x", ""), whole,
         true},
        {"method's body", whole,
         EI_RSFILE(EI_RSUSE, "Debug", "Base", "part", "Shape", "Base", "Base", "go",
                   "let y = x;\n        y", ""),
         false},
        {"comment", whole,
         EI_RSFILE(EI_RSUSE " // the types", "Debug", "Base", "part", "Shape", "Base", "Base", "go",
                   "x", ""),
         false},
    };
#undef EI_RSFILE
#undef EI_RSUSE
    static const EILangFile f[] = {
        {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"},
        {"src/lib.rs", "pub mod base;\npub mod a;\npub mod app;\n"},
        {"src/base.rs", "pub struct Base;\nimpl Base {\n    pub fn base(&self) -> u32 { 1 }\n}\n"
                        "pub struct Other;\nimpl Other {\n    pub fn other(&self) -> u32 { 2 }\n}\n"
                        "pub trait Shape {\n    fn a(&self);\n}\npub trait Form {\n"
                        "    fn a(&self);\n}\n"},
        {"src/a.rs", whole},
        {"src/app.rs", "use crate::a::{helper, E};\n\npub fn run(e: &E) -> u32 {\n"
                       "    let b = e.go(helper(crate::base::Base));\n    b.base()\n}\n"},
    };
    ASSERT_EQ(ei_declared_edits("rust", f, (int)(sizeof(f) / sizeof(f[0])), "src/a.rs", edits,
                                (int)(sizeof(edits) / sizeof(edits[0]))),
              0);
    PASS();
}

/* Edits that no other value of the row shows: each changes what a call in app.py
 * reaches. */
TEST(ei_py_edits_that_only_the_declared_text_shows) {
#define EI_PYLOCAL(imported)                                                        \
    "class E(Base):\n    part: Base\n\n\ndef f():\n    from .base import " imported \
    "\n    return Base()\n"
#define EI_PYPLAIN(more) \
    "from .base import Base, Other\n\n\ndef f(x: Base) -> Base:\n    return x\n\n\n" more "\n"
#define EI_PYFIELD(type) \
    "from typing import Optional\nfrom .base import Base, Other\n\n\nclass E:\n    part: " type "\n"
    static const EIDeclEdit edits[] = {
        {"import in a function of a file with a base", EI_PYLOCAL("Base"),
         EI_PYLOCAL("Other as Base"), true},
        {"name of a global", EI_PYPLAIN("def g():\n    global Other\n    Other = 1"),
         EI_PYPLAIN("def g():\n    global Base\n    Base = 1"), true},
        {"name of a type parameter", EI_PYPLAIN("def g[T](y):\n    return y"),
         EI_PYPLAIN("def g[Base](y):\n    return y"), true},
        {"class of an optional field", EI_PYFIELD("Optional[Base]"), EI_PYFIELD("Optional[Other]"),
         true},
        {"the same as a union", EI_PYFIELD("Base | None"), EI_PYFIELD("Other | None"), true},
    };
#undef EI_PYLOCAL
#undef EI_PYPLAIN
#undef EI_PYFIELD
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"pkg/base.py", "class Base:\n    def go(self):\n        return 1\n\n\n"
                        "class Other:\n    def go(self):\n        return 2\n"},
        {"pkg/a.py", "VALUE = 1\n"},
        {"pkg/app.py", "from .a import E, f\n\n\ndef run(e: E):\n    e.go()\n    e.part.go()\n"
                       "    return f(1).go()\n"},
    };
    ASSERT_EQ(ei_declared_edits("py-declared", f, (int)(sizeof(f) / sizeof(f[0])), "pkg/a.py",
                                edits, (int)(sizeof(edits) / sizeof(edits[0]))),
              0);
    PASS();
}

/* The same for types written through their module: a full index finds the class
 * by the imports, the update keeps `models.User` as spelled. A field whose type
 * names no class is in the row by its name. */
TEST(ei_py_types_through_a_module_count_as_written) {
#define EI_PYMOD(imp, count, field, param, made, body)                          \
    imp "\nimport pkg.models as m\n\n\nclass Shop:\n    owner: " field          \
        "\n\n    def __init__(self):\n        self." count ": list[int] = []\n" \
        "\n    def go(self, x: " param "):\n        " body "\n\n\nfirst = " made "()\n"
#define EI_PYIMP "from pkg import models"
    static const char whole[] =
        EI_PYMOD(EI_PYIMP, "count", "m.User", "models.User", "models.User", "return x.save()");
    static const EIDeclEdit edits[] = {
        {"comment", whole,
         EI_PYMOD(EI_PYIMP "  # the models", "count", "m.User", "models.User", "models.User",
                  "return x.save()"),
         false},
        {"method's body", whole,
         EI_PYMOD(EI_PYIMP, "count", "m.User", "models.User", "models.User",
                  "return self.owner.save()"),
         false},
        {"parameter type", whole,
         EI_PYMOD(EI_PYIMP, "count", "m.User", "models.Order", "models.User", "return x.save()"),
         true},
        {"field type", whole,
         EI_PYMOD(EI_PYIMP, "count", "m.Order", "models.User", "models.User", "return x.save()"),
         true},
        {"name of a field without a class", whole,
         EI_PYMOD(EI_PYIMP, "size", "m.User", "models.User", "models.User", "return x.save()"),
         true},
        {"class of a variable", whole,
         EI_PYMOD(EI_PYIMP, "count", "m.User", "models.User", "models.Order", "return x.save()"),
         true},
        {"import", whole,
         EI_PYMOD("from other import models", "count", "m.User", "models.User", "models.User",
                  "return x.save()"),
         true},
    };
#undef EI_PYMOD
#undef EI_PYIMP
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"other/__init__.py", ""},
        {"pkg/models.py", "class User:\n    def save(self):\n        return 1\n\n\n"
                          "class Order:\n    def save(self):\n        return 2\n"},
        {"other/models.py", "class User:\n    def save(self):\n        return 3\n"},
        {"pkg/shop.py", whole},
        {"pkg/app.py", "from pkg.shop import Shop, first\n\n\ndef run(s: Shop):\n"
                       "    s.go(first)\n    return s.owner.save()\n"},
    };
    ASSERT_EQ(ei_declared_edits("py-module", f, (int)(sizeof(f) / sizeof(f[0])), "pkg/shop.py",
                                edits, (int)(sizeof(edits) / sizeof(edits[0]))),
              0);
    PASS();
}

/* An edit that the old rule calls a body edit (a parameter's name, a default
 * value) stays one: the fingerprint holds no parameter names and no defaults. */
TEST(ei_py_edits_the_old_rule_passed_stay_body_edits) {
    static const char whole[] = "def f(x, y=1):\n    return x\n";
    static const EIDeclEdit edits[] = {
        {"parameter name", whole, "def f(z, y=1):\n    return z\n", false},
        {"default value", whole, "def f(x, y=2):\n    return x\n", false},
        {"comment", whole, "def f(x, y=1):  # a remark\n    return x\n", false},
        {"import in a function", whole, "def f(x, y=1):\n    import os\n    return x\n", false},
        {"parameter annotation", whole, "def f(x: int, y=1):\n    return x\n", true},
    };
    static const EILangFile f[] = {
        {"pkg/__init__.py", ""},
        {"pkg/util.py", whole},
        {"pkg/app.py", "from .util import f\n\n\ndef run():\n    return f(1)\n"},
    };
    ASSERT_EQ(ei_declared_edits("py-plain", f, (int)(sizeof(f) / sizeof(f[0])), "pkg/util.py",
                                edits, (int)(sizeof(edits) / sizeof(edits[0]))),
              0);
    PASS();
}

/* What an update hides of a changed Python or Rust file is the list of values
 * that other files decide (surface_other_files_decide): bases, field types and
 * identities, and for Rust the types of a signature. Any other value counts:
 * a row with one of each kind that the writer can give a definition, and a key
 * that no row has yet. */
static int ei_every_value_counts(CBMLanguage lang, const char *path, const char *src,
                                 const char *const *hidden_keys) {
    CBMFileResult *result = cbm_extract_file(src, (int)strlen(src), lang, "p", path, 0, NULL, NULL);
    if (!result) {
        return -1;
    }
    static const char *types[] = {"Base"};
    static const char *decorators[] = {"@deco", NULL};
    CBMLSPDef defs[] = {{.qualified_name = "p.a.E",
                         .short_name = "E",
                         .label = "Class",
                         .receiver_type = "p.a",
                         .def_module_qn = "p.a",
                         .return_types = "Base",
                         .embedded_types = "Base",
                         .field_defs = "part:p.base.Base",
                         .method_names_str = "go",
                         .signature_param_types = types,
                         .signature_param_count = 1,
                         .signature_param_marks = "p",
                         .lang = lang,
                         .namespace_name = "n",
                         .trait_qn = "t",
                         .decorators = decorators,
                         .alias_target = "a",
                         .is_override = true,
                         .mixin_refs = "i:M",
                         .type_scope = "Base=p.base.Base",
                         .supertype_kinds = "e",
                         .member_rules = "r",
                         .members_unread = true,
                         .type_params = "T"}};
    CBMFileResult *cache[] = {result};
    char rel[CBM_SZ_64];
    snprintf(rel, sizeof(rel), "%s", path);
    const cbm_file_info_t files[] = {{.rel_path = rel, .language = lang}};
    const int starts[] = {0, 1};
    cbm_lsp_surface_row_t *rows = NULL;
    int count = 0;
    int rc = cbm_lsp_surface_build_rows(NULL, "p", cache, files, 1, defs, starts, &rows, &count);
    const char *row = rc == 0 && count == 1 ? rows[0].defs_json : NULL;
    yyjson_doc *doc = row ? yyjson_read(row, strlen(row), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *of[] = {root, yyjson_arr_get_first(yyjson_obj_get(root, "lsp"))};
    int wrong =
        row && yyjson_obj_get(root, "see") && cbm_lsp_surface_same_declarations(row, row) ? 0 : 1;
    for (int part = 0; part < 2 && row; part++) {
        yyjson_obj_iter it = yyjson_obj_iter_with(of[part]);
        yyjson_val *key = NULL;
        do {
            key = yyjson_obj_iter_next(&it);
            const char *name = key ? yyjson_get_str(key) : "one that no row has yet";
            bool hidden = false;
            for (int h = 0; part == 1 && hidden_keys[h]; h++) {
                hidden = hidden || strcmp(name, hidden_keys[h]) == 0;
            }
            char *changed = ei_row_with(row, part == 1, name);
            if (!changed || cbm_lsp_surface_same_declarations(row, changed) != hidden ||
                cbm_lsp_surface_same_declarations(changed, row) != hidden) {
                printf("  [%d/row] %s of the %s: %s\n", (int)lang, name,
                       part ? "definition" : "row", hidden ? "counts" : "is hidden");
                wrong++;
            }
            free(changed);
        } while (key);
    }
    yyjson_doc_free(doc);
    cbm_store_free_lsp_surfaces(rows, count);
    cbm_free_result(result);
    return wrong;
}

TEST(ei_py_rust_every_value_of_a_row_counts) {
    static const char *const py_hidden[] = {"emb", "fd", "ty", NULL};
    static const char *const rs_hidden[] = {"emb", "fd", "spt", "ret", NULL};
    ASSERT_EQ(ei_every_value_counts(CBM_LANG_PYTHON, "a.py",
                                    "from .base import Base\n\n\nclass E(Base):\n"
                                    "    part: Base\n\n    def go(self, x: Base) -> Base:\n"
                                    "        return x\n",
                                    py_hidden),
              0);
    ASSERT_EQ(
        ei_every_value_counts(CBM_LANG_RUST, "src/a.rs",
                              "use crate::base::Base;\n\npub struct E {\n    pub part: Base,\n}\n"
                              "\nimpl E {\n    pub fn go(&self, x: Base) -> Base {\n        x\n"
                              "    }\n}\n",
                              rs_hidden),
        0);
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * RED REPRODUCTION — Rust
 *
 * The pipeline does NOT create IMPORTS graph edges for Rust `use` declarations
 * even though extraction captures them.  Each test below should FAIL (count=0)
 * until the edge-creation pipeline is fixed.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Rust: `mod a;` file inclusion + `use crate::a::f` cross-module use. */
TEST(ei_rust_mod_plus_use) {
    static const EILangFile f[] = {
        {"a.rs", "pub fn f(x: i32) -> i32 { x + 1 }\n"},
        {"main.rs", "mod a;\nuse crate::a::f;\n\nfn main() { let _ = f(1); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: `use crate::util::helper` — top-level function in a sibling module. */
TEST(ei_rust_use_crate_path) {
    static const EILangFile f[] = {
        {"util.rs", "pub fn helper(x: i32) -> i32 { x * 2 }\n"},
        {"main.rs", "mod util;\nuse crate::util::helper;\n\nfn main() { let _ = helper(3); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: grouped use `use crate::ops::{add, mul}`. */
TEST(ei_rust_grouped_use) {
    static const EILangFile f[] = {{"ops.rs", "pub fn add(a: i32, b: i32) -> i32 { a + b }\n"
                                              "pub fn mul(a: i32, b: i32) -> i32 { a * b }\n"},
                                   {"main.rs", "mod ops;\nuse crate::ops::{add, mul};\n\n"
                                               "fn main() { let _ = add(mul(2, 3), 1); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: aliased use `use crate::util::helper as h`. */
TEST(ei_rust_aliased_use) {
    static const EILangFile f[] = {
        {"util.rs", "pub fn helper(x: i32) -> i32 { x + 1 }\n"},
        {"main.rs", "mod util;\nuse crate::util::helper as h;\n\nfn run() -> i32 { h(5) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: pub re-export `pub use crate::util::helper`. */
TEST(ei_rust_pub_re_export) {
    static const EILangFile f[] = {{"util.rs", "pub fn helper(x: i32) -> i32 { x + 1 }\n"},
                                   {"lib.rs", "mod util;\npub use crate::util::helper;\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: struct import `use crate::models::Config`. */
TEST(ei_rust_struct_use) {
    static const EILangFile f[] = {{"models.rs", "pub struct Config { pub value: i32 }\n"},
                                   {"main.rs", "mod models;\nuse crate::models::Config;\n\n"
                                               "fn make() -> Config { Config { value: 1 } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: glob use `use crate::ops::*`. */
TEST(ei_rust_glob_use) {
    static const EILangFile f[] = {
        {"ops.rs", "pub fn add(a: i32, b: i32) -> i32 { a + b }\n"
                   "pub fn sub(a: i32, b: i32) -> i32 { a - b }\n"},
        {"main.rs", "mod ops;\nuse crate::ops::*;\n\nfn run() -> i32 { add(sub(5, 1), 2) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Rust: trait import `use crate::traits::Compute`. */
TEST(ei_rust_trait_use) {
    static const EILangFile f[] = {
        {"traits.rs", "pub trait Compute { fn run(&self) -> i32; }\n"},
        {"main.rs", "mod traits;\nuse crate::traits::Compute;\n\n"
                    "struct Impl;\nimpl Compute for Impl { fn run(&self) -> i32 { 42 } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * RED REPRODUCTION — Kotlin
 *
 * The pipeline does NOT create IMPORTS graph edges for Kotlin `import`
 * statements even though extraction captures them.  Expected RED.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Kotlin: `import com.example.Util` — basic cross-file class import. */
TEST(ei_kotlin_basic_class_import) {
    static const EILangFile f[] = {
        {"Util.kt", "package com.example\n\nclass Util {\n    fun greet() = \"hello\"\n}\n"},
        {"Main.kt", "package com.example\n\nimport com.example.Util\n\n"
                    "fun main() { val u = Util(); println(u.greet()) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Kotlin: `import com.example.fn` — top-level function import. */
TEST(ei_kotlin_toplevel_function_import) {
    static const EILangFile f[] = {
        {"ops.kt", "package com.example\n\nfun add(a: Int, b: Int): Int = a + b\n"},
        {"main.kt", "package com.example\n\nimport com.example.add\n\n"
                    "fun run(): Int = add(1, 2)\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Kotlin: aliased import `import com.example.Util as U`. */
TEST(ei_kotlin_aliased_import) {
    static const EILangFile f[] = {
        {"Util.kt", "package com.example\n\nclass Util {\n    fun compute(x: Int) = x + 1\n}\n"},
        {"Main.kt", "package com.example\n\nimport com.example.Util as U\n\n"
                    "fun run(): Int { val u = U(); return u.compute(5) }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Kotlin: wildcard import `import com.example.*`. */
TEST(ei_kotlin_wildcard_import) {
    static const EILangFile f[] = {{"ops.kt",
                                    "package com.example\n\nfun add(a: Int, b: Int) = a + b\n"
                                    "fun mul(a: Int, b: Int) = a * b\n"},
                                   {"main.kt", "package com.example\n\nimport com.example.*\n\n"
                                               "fun run() = add(1, mul(2, 3))\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Kotlin: multiple imports in one file. */
TEST(ei_kotlin_multiple_imports) {
    static const EILangFile f[] = {{"A.kt", "package com.x\n\nclass A { fun a() = 1 }\n"},
                                   {"B.kt", "package com.x\n\nclass B { fun b() = 2 }\n"},
                                   {"Main.kt", "package com.x\n\nimport com.x.A\nimport com.x.B\n\n"
                                               "fun run(): Int { return A().a() + B().b() }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Kotlin: object/companion import `import com.example.Config.DEFAULT`. */
TEST(ei_kotlin_object_member_import) {
    static const EILangFile f[] = {
        {"Config.kt", "package com.example\n\nobject Config {\n    const val DEFAULT = 42\n}\n"},
        {"Main.kt", "package com.example\n\nimport com.example.Config.DEFAULT\n\n"
                    "fun run() = DEFAULT\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Kotlin: data class import across packages. */
TEST(ei_kotlin_data_class_import) {
    static const EILangFile f[] = {
        {"model/User.kt", "package com.example.model\n\ndata class User(val name: String)\n"},
        {"service/Svc.kt", "package com.example.service\n\nimport com.example.model.User\n\n"
                           "fun greet(u: User) = \"Hello \" + u.name\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * RED REPRODUCTION — Java
 *
 * The pipeline does NOT create IMPORTS graph edges for Java `import`
 * statements.  Expected RED.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Java: `import com.example.Util` — basic class import. */
TEST(ei_java_basic_class_import) {
    static const EILangFile f[] = {
        {"Util.java", "package com.example;\npublic class Util {\n"
                      "    public int compute(int x) { return x + 1; }\n}\n"},
        {"Main.java", "package com.example;\nimport com.example.Util;\n"
                      "public class Main {\n"
                      "    public static void main(String[] args) {\n"
                      "        Util u = new Util();\n        System.out.println(u.compute(1));\n"
                      "    }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Java: `import com.example.util.MathOps` — utility class in sub-package. */
TEST(ei_java_subpackage_import) {
    static const EILangFile f[] = {
        {"util/MathOps.java", "package com.example.util;\n"
                              "public class MathOps {\n"
                              "    public static int add(int a, int b) { return a + b; }\n}\n"},
        {"Main.java", "package com.example;\nimport com.example.util.MathOps;\n"
                      "public class Main {\n"
                      "    void run() { int x = MathOps.add(1, 2); }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Java: wildcard import `import com.example.util.*`. */
TEST(ei_java_wildcard_import) {
    static const EILangFile f[] = {
        {"util/Ops.java", "package com.example.util;\n"
                          "public class Ops { public static int add(int a,int b){return a+b;} }\n"},
        {"Main.java", "package com.example;\nimport com.example.util.*;\n"
                      "public class Main { void run() { int x = Ops.add(1, 2); } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Java: static import `import static com.example.MathOps.add`. */
TEST(ei_java_static_import) {
    static const EILangFile f[] = {
        {"MathOps.java",
         "package com.example;\n"
         "public class MathOps { public static int add(int a,int b){return a+b;} }\n"},
        {"Main.java", "package com.example;\nimport static com.example.MathOps.add;\n"
                      "public class Main { void run() { int x = add(1, 2); } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Java: multiple imports in one file. */
TEST(ei_java_multiple_imports) {
    static const EILangFile f[] = {
        {"A.java", "package com.x;\npublic class A { public int a() { return 1; } }\n"},
        {"B.java", "package com.x;\npublic class B { public int b() { return 2; } }\n"},
        {"Main.java", "package com.x;\nimport com.x.A;\nimport com.x.B;\n"
                      "public class Main { void run() { new A().a(); new B().b(); } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* Java: interface import across files. */
TEST(ei_java_interface_import) {
    static const EILangFile f[] = {
        {"Compute.java", "package com.example;\npublic interface Compute { int run(int x); }\n"},
        {"Impl.java", "package com.example;\nimport com.example.Compute;\n"
                      "public class Impl implements Compute {\n"
                      "    public int run(int x) { return x + 1; }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* Java: static wildcard import `import static com.example.Constants.*`. */
TEST(ei_java_static_wildcard_import) {
    static const EILangFile f[] = {
        {"Constants.java", "package com.example;\n"
                           "public class Constants { public static final int MAX = 100; }\n"},
        {"Main.java", "package com.example;\nimport static com.example.Constants.*;\n"
                      "public class Main { void check() { int x = MAX; } }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * RED REPRODUCTION — C#
 *
 * The pipeline does NOT create IMPORTS graph edges for C# `using` directives.
 * Expected RED.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* C#: `using App.Utils` — basic namespace import. */
TEST(ei_csharp_basic_using) {
    static const EILangFile f[] = {
        {"Utils.cs", "namespace App.Utils {\n"
                     "    public class Helper {\n"
                     "        public int Compute(int x) { return x + 1; }\n    }\n}\n"},
        {"Main.cs", "using App.Utils;\nnamespace App {\n"
                    "    class Main {\n"
                    "        void Run() { var h = new Helper(); _ = h.Compute(1); }\n    }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* C#: aliased using `using H = App.Utils.Helper`. */
TEST(ei_csharp_aliased_using) {
    static const EILangFile f[] = {
        {"Utils.cs",
         "namespace App.Utils {\n"
         "    public class Helper { public int Compute(int x) { return x + 1; } }\n}\n"},
        {"Main.cs", "using H = App.Utils.Helper;\nnamespace App {\n"
                    "    class Main { void Run() { var h = new H(); } }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* C#: `using static App.MathOps` — static member access. */
TEST(ei_csharp_using_static) {
    static const EILangFile f[] = {
        {"MathOps.cs", "namespace App {\n"
                       "    public static class MathOps {\n"
                       "        public static int Add(int a, int b) { return a + b; }\n    }\n}\n"},
        {"Main.cs", "using static App.MathOps;\nnamespace App {\n"
                    "    class Main { void Run() { int x = Add(1, 2); } }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* C#: multiple using directives in one file. */
TEST(ei_csharp_multiple_usings) {
    static const EILangFile f[] = {
        {"A.cs", "namespace Com.X { public class A { public int a() { return 1; } } }\n"},
        {"B.cs", "namespace Com.X { public class B { public int b() { return 2; } } }\n"},
        {"Main.cs", "using Com.X;\nnamespace Com.X {\n"
                    "    class Main { void Run() { new A().a(); new B().b(); } }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* C#: interface in a separate namespace imported via using. */
TEST(ei_csharp_interface_using) {
    static const EILangFile f[] = {
        {"Interfaces.cs", "namespace App.Contracts {\n"
                          "    public interface ICompute { int Run(int x); }\n}\n"},
        {"Impl.cs", "using App.Contracts;\nnamespace App {\n"
                    "    public class Impl : ICompute {\n"
                    "        public int Run(int x) { return x + 1; }\n    }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* C#: sub-namespace import `using App.Models.Domain`. */
TEST(ei_csharp_subnamespace_using) {
    static const EILangFile f[] = {
        {"models/User.cs", "namespace App.Models.Domain {\n"
                           "    public class User { public string Name { get; set; } }\n}\n"},
        {"service/Svc.cs", "using App.Models.Domain;\nnamespace App.Service {\n"
                           "    public class UserService {\n"
                           "        public string Greet(User u) { return \"Hello \" + u.Name; }\n"
                           "    }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* C#: file-scoped namespace + using (C# 10 style). */
TEST(ei_csharp_file_scoped_namespace) {
    static const EILangFile f[] = {
        {"Ops.cs", "namespace App.Ops;\npublic static class Ops {\n"
                   "    public static int Add(int a, int b) => a + b;\n}\n"},
        {"Main.cs", "using App.Ops;\nnamespace App.Main;\npublic class Main {\n"
                    "    public void Run() { int x = Ops.Add(1, 2); }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * RED REPRODUCTION — PHP
 *
 * The pipeline does NOT create IMPORTS graph edges for PHP `use` statements.
 * Expected RED.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* PHP: `use App\Utils\Helper` — basic namespace import. */
TEST(ei_php_basic_use) {
    static const EILangFile f[] = {
        {"Utils/Helper.php", "<?php\nnamespace App\\Utils;\nclass Helper {\n"
                             "    public function compute(int $x): int { return $x + 1; }\n}\n"},
        {"main.php", "<?php\nuse App\\Utils\\Helper;\n"
                     "function run(): int { $h = new Helper(); return $h->compute(1); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* PHP: aliased use `use App\Utils\Helper as H`. */
TEST(ei_php_aliased_use) {
    static const EILangFile f[] = {
        {"Utils/Helper.php", "<?php\nnamespace App\\Utils;\nclass Helper {\n"
                             "    public function compute(int $x): int { return $x + 1; }\n}\n"},
        {"main.php", "<?php\nuse App\\Utils\\Helper as H;\n"
                     "function run(): int { $h = new H(); return $h->compute(1); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* PHP: grouped use `use App\Utils\{A, B}`. */
TEST(ei_php_grouped_use) {
    static const EILangFile f[] = {
        {"Utils/A.php",
         "<?php\nnamespace App\\Utils;\nclass A { public function a(): int { return 1; } }\n"},
        {"Utils/B.php",
         "<?php\nnamespace App\\Utils;\nclass B { public function b(): int { return 2; } }\n"},
        {"main.php",
         "<?php\nuse App\\Utils\\{A, B};\n"
         "function run(): int { $a = new A(); $b = new B(); return $a->a() + $b->b(); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* PHP: `use function App\Utils\compute` — function import. */
TEST(ei_php_function_use) {
    static const EILangFile f[] = {
        {"Utils/funcs.php",
         "<?php\nnamespace App\\Utils;\nfunction compute(int $x): int { return $x * 2; }\n"},
        {"main.php", "<?php\nuse function App\\Utils\\compute;\n"
                     "function run(): int { return compute(5); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* PHP: `use const App\Utils\MAX_VALUE` — constant import. */
TEST(ei_php_const_use) {
    static const EILangFile f[] = {
        {"Utils/consts.php", "<?php\nnamespace App\\Utils;\nconst MAX_VALUE = 100;\n"},
        {"main.php", "<?php\nuse const App\\Utils\\MAX_VALUE;\n"
                     "function check(int $x): bool { return $x < MAX_VALUE; }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* PHP: multiple use statements in one file. */
TEST(ei_php_multiple_use_statements) {
    static const EILangFile f[] = {
        {"A.php", "<?php\nnamespace Com\\X;\nclass A { public function a(): int { return 1; } }\n"},
        {"B.php", "<?php\nnamespace Com\\X;\nclass B { public function b(): int { return 2; } }\n"},
        {"main.php",
         "<?php\nuse Com\\X\\A;\nuse Com\\X\\B;\n"
         "function run(): int { $a = new A(); $b = new B(); return $a->a() + $b->b(); }\n"}};
    ASSERT_TRUE(ei_edge_present(f, 3, "IMPORTS", 1));
    PASS();
}

/* PHP: interface use across files. */
TEST(ei_php_interface_use) {
    static const EILangFile f[] = {
        {"Contracts/Computable.php",
         "<?php\nnamespace App\\Contracts;\n"
         "interface Computable { public function run(int $x): int; }\n"},
        {"Impl.php", "<?php\nuse App\\Contracts\\Computable;\n"
                     "class Impl implements Computable {\n"
                     "    public function run(int $x): int { return $x + 1; }\n}\n"}};
    ASSERT_TRUE(ei_edge_present(f, 2, "IMPORTS", 1));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * PHP PSR-4 — #1186
 *
 * With composer.json `autoload.psr-4`, `use App\Models\Agency;` names exactly
 * one file: <mapped-dir>/Models/Agency.php. The resolver instead fell through
 * to the namespace bucket and bound every class import of App\Models to the
 * FIRST file declaring that namespace (User.php), fabricating a hub. These
 * tests pin the exact target file per local name; a missing class file must
 * leave the import unresolved rather than land on a sibling.
 * ═══════════════════════════════════════════════════════════════════════════ */

typedef struct {
    const char *local_name; /* IMPORTS edge local_name */
    const char *want_path;  /* expected target file_path; NULL = no edge */
} EIPhpImportExpect;

/* Return the number of matching IMPORTS edges, or -1 on a setup/query error.
 * A failed query or missing importer must never look like a valid no-edge result. */
static int ei_import_target_path(cbm_store_t *store, const char *project, const char *importer,
                                 const char *local, char *out, size_t outsz) {
    out[0] = '\0';
    cbm_node_t *sources = NULL;
    int source_count = 0;
    if (cbm_store_find_nodes_by_file(store, project, importer, &sources, &source_count) !=
        CBM_STORE_OK) {
        return -1;
    }
    int64_t src_id = 0;
    for (int i = 0; i < source_count; i++) {
        if (sources[i].label && strcmp(sources[i].label, "File") == 0) {
            src_id = sources[i].id;
            break;
        }
    }
    cbm_store_free_nodes(sources, source_count);
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (src_id <= 0 ||
        cbm_store_find_edges_by_source_type(store, src_id, "IMPORTS", &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    int matches = 0;
    char needle[256];
    snprintf(needle, sizeof(needle), "\"local_name\":\"%s\"", local);
    for (int i = 0; i < n; i++) {
        if (!edges[i].properties_json || !strstr(edges[i].properties_json, needle)) {
            continue;
        }
        cbm_node_t target;
        memset(&target, 0, sizeof(target));
        if (cbm_store_find_node_by_id(store, edges[i].target_id, &target) != CBM_STORE_OK) {
            matches = -1;
            break;
        }
        snprintf(out, outsz, "%s", target.file_path ? target.file_path : "?");
        cbm_node_free_fields(&target);
        matches++;
    }
    cbm_store_free_edges(edges, n);
    return matches;
}

/* Index `files` and check every expectation for `importer`. Returns 1 when
 * all hold; prints each mismatch so a RED names the fabricated target. */
static int ei_php_imports_match(const EILangFile *files, int nfiles, const char *importer,
                                const EIPhpImportExpect *want, int nwant) {
    const char *source = NULL;
    for (int i = 0; i < nfiles; i++) {
        if (strcmp(files[i].name, importer) == 0) {
            source = files[i].content;
            break;
        }
    }
    CBMFileResult *extracted = source ? cbm_extract_file(source, (int)strlen(source), CBM_LANG_PHP,
                                                         "php_import_test", importer, 0, NULL, NULL)
                                      : NULL;
    if (!extracted) {
        return 0;
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    if (!store) {
        cbm_free_result(extracted);
        ei_cleanup(&lp, store);
        return 0;
    }
    int ok = 1;
    for (int i = 0; i < nwant; i++) {
        int import_count = 0;
        for (int j = 0; j < extracted->imports.count; j++) {
            const CBMImport *imp = &extracted->imports.items[j];
            if (imp->local_name && strcmp(imp->local_name, want[i].local_name) == 0 &&
                imp->module_path && imp->module_path[0] && !imp->is_default) {
                import_count++;
            }
        }
        char got[512];
        int edge_count = ei_import_target_path(store, lp.project, importer, want[i].local_name, got,
                                               sizeof(got));
        const char *expect = want[i].want_path ? want[i].want_path : "";
        if (import_count != 1 || edge_count != (want[i].want_path ? 1 : 0) ||
            strcmp(got, expect) != 0) {
            fprintf(stderr, "  [IMPORTS %s] %s -> got \"%s\", want \"%s\"\n", importer,
                    want[i].local_name, got, expect);
            fprintf(stderr, "  extracted=%d, matching edges=%d\n", import_count, edge_count);
            ok = 0;
        }
    }
    cbm_free_result(extracted);
    ei_cleanup(&lp, store);
    return ok;
}

#define EI_PHP_CLASS(ns, cls) "<?php\nnamespace " ns ";\n\nclass " cls " {\n}\n"

/* Several classes in one namespace directory: each import binds its own file,
 * not the first file of App\Models. */
TEST(ei_php_psr4_class_per_file_issue1186) {
    static const EILangFile f[] = {
        {"composer.json",
         "{\"name\":\"acme/app\",\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Models/Agency.php", EI_PHP_CLASS("App\\Models", "Agency")},
        {"app/Models/Client.php", EI_PHP_CLASS("App\\Models", "Client")},
        {"app/Models/Property.php", EI_PHP_CLASS("App\\Models", "Property")},
        {"app/Models/User.php", EI_PHP_CLASS("App\\Models", "User")},
        {"app/Http/Controller.php", "<?php\nnamespace App\\Http;\n\n"
                                    "use App\\Models\\Property;\nuse App\\Models\\User;\n"
                                    "use App\\Models\\Client as C;\n\n"
                                    "class Controller {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Property", "app/Models/Property.php"},
        {"User", "app/Models/User.php"},
        {"C", "app/Models/Client.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 6, "app/Http/Controller.php", want, 3));
    PASS();
}

/* Sub-namespaces map to subdirectories of the PSR-4 root, at any depth. */
TEST(ei_php_psr4_nested_subnamespace_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Models/Billing/Account.php", EI_PHP_CLASS("App\\Models\\Billing", "Account")},
        {"app/Models/Billing/Invoice.php", EI_PHP_CLASS("App\\Models\\Billing", "Invoice")},
        {"app/Models/Billing/Tax/Exempt.php", EI_PHP_CLASS("App\\Models\\Billing\\Tax", "Exempt")},
        {"app/Models/Billing/Tax/Rate.php", EI_PHP_CLASS("App\\Models\\Billing\\Tax", "Rate")},
        {"app/Jobs/Bill.php", "<?php\nnamespace App\\Jobs;\n\n"
                              "use App\\Models\\Billing\\Invoice;\n"
                              "use App\\Models\\Billing\\Tax\\Rate;\n\n"
                              "class Bill {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Invoice", "app/Models/Billing/Invoice.php"},
        {"Rate", "app/Models/Billing/Tax/Rate.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 6, "app/Jobs/Bill.php", want, 2));
    PASS();
}

/* Several psr-4 roots, across two composer.json files and both autoload
 * sections: the longest matching prefix wins (App\Domain\ -> src/Domain/ over
 * App\ -> app/), a package's own root maps its namespace, and autoload-dev
 * maps Tests\. The decoy app/Domain/Order.php declares the same namespace and
 * sorts first. */
TEST(ei_php_psr4_multiple_roots_longest_prefix_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\","
                          "\"App\\\\Domain\\\\\":\"src/Domain/\"}},"
                          "\"autoload-dev\":{\"psr-4\":{\"Tests\\\\\":\"tests/\"}}}\n"},
        {"tests/Support/Assert.php", EI_PHP_CLASS("Tests\\Support", "Assert")},
        {"tests/Support/Factory.php", EI_PHP_CLASS("Tests\\Support", "Factory")},
        {"packages/billing/composer.json",
         "{\"name\":\"acme/billing\",\"autoload\":{\"psr-4\":{\"Billing\\\\\":\"src/\"}}}\n"},
        {"app/Domain/Order.php", EI_PHP_CLASS("App\\Domain", "Order")},
        {"src/Domain/Customer.php", EI_PHP_CLASS("App\\Domain", "Customer")},
        {"src/Domain/Order.php", EI_PHP_CLASS("App\\Domain", "Order")},
        {"packages/billing/src/Account.php", EI_PHP_CLASS("Billing", "Account")},
        {"packages/billing/src/Ledger.php", EI_PHP_CLASS("Billing", "Ledger")},
        {"app/Http/Checkout.php", "<?php\nnamespace App\\Http;\n\n"
                                  "use App\\Domain\\Order;\nuse Billing\\Ledger;\n"
                                  "use Tests\\Support\\Assert;\n\n"
                                  "class Checkout {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Order", "src/Domain/Order.php"},
        {"Ledger", "packages/billing/src/Ledger.php"},
        {"Assert", "tests/Support/Assert.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 10, "app/Http/Checkout.php", want, 3));
    PASS();
}

/* Control: `use function` / `use const` name a namespace member, not a class
 * file, so they must not go through PSR-4 class-file mapping (there is no
 * app/Helpers/format_money.php); they keep resolving to the declaring file. */
TEST(ei_php_psr4_use_function_not_class_mapped_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Helpers/money.php", "<?php\nnamespace App\\Helpers;\n\n"
                                  "const CURRENCY = 'EUR';\n\n"
                                  "function format_money($x) { return $x; }\n"},
        {"app/Http/Shop.php", "<?php\nnamespace App\\Http;\n\n"
                              "use function App\\Helpers\\format_money;\n"
                              "use const App\\Helpers\\CURRENCY;\n\n"
                              "class Shop {\n"
                              "    public function show() { return format_money(CURRENCY); }\n"
                              "}\n"}};
    static const EIPhpImportExpect want[] = {
        {"format_money", "app/Helpers/money.php"},
        {"CURRENCY", "app/Helpers/money.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 3, "app/Http/Shop.php", want, 2));
    PASS();
}

/* Control: a PSR-4 class whose file does not exist stays unresolved — it must
 * never fall back to the first file of the namespace directory. The present
 * sibling import still resolves. */
TEST(ei_php_psr4_missing_class_file_unresolved_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Models/User.php", EI_PHP_CLASS("App\\Models", "User")},
        {"app/Http/Guard.php", "<?php\nnamespace App\\Http;\n\n"
                               "use App\\Models\\Ghost;\nuse App\\Models\\User;\n\n"
                               "class Guard {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Ghost", NULL},
        {"User", "app/Models/User.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 3, "app/Http/Guard.php", want, 2));
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * PHP vendor / unmapped namespaces — #1186 follow-up
 *
 * A `use` of a namespace that no composer psr-4 prefix covers and no project
 * file declares (Illuminate\, Spatie\, ...) names a class outside the project.
 * The name-guess fallbacks bound it to any same-named project symbol, even in
 * another language (`use Illuminate\Http\JsonResponse` -> a TypeScript class
 * Http). Such an import must produce no edge. Namespaces that project files
 * do declare keep resolving, to the file that declares the imported class.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* A vendor class import whose short name matches a project class binds to
 * nothing; the project's own PSR-4 import of that class still resolves. */
TEST(ei_php_vendor_use_same_name_no_edge_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Enums/Acl/Role.php", "<?php\nnamespace App\\Enums\\Acl;\n\nenum Role: string {\n"
                                   "    case ADMIN = 'admin';\n}\n"},
        {"app/Models/Permission.php", EI_PHP_CLASS("App\\Models", "Permission")},
        {"app/Models/User.php", "<?php\nnamespace App\\Models;\n\n"
                                "use Spatie\\Permission\\Models\\Role;\n"
                                "use Spatie\\Permission\\Models\\Permission as SpatiePermission;\n"
                                "use App\\Enums\\Acl\\Role as AclRole;\n\n"
                                "class User {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Role", NULL},
        {"SpatiePermission", NULL},
        {"AclRole", "app/Enums/Acl/Role.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 4, "app/Models/User.php", want, 3));
    PASS();
}

/* A vendor class import never binds to a non-PHP file: neither through a
 * namespace segment (`Http` -> a TS class Http) nor through the class name
 * (`Request` -> a TS class Request). Nor does a global-namespace `use Closure;`
 * (-> a TS type Closure). */
TEST(ei_php_vendor_use_cross_language_no_edge_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"resources/js/services/http.ts", "export class Http {\n  get(url: string) {}\n}\n"},
        {"resources/js/services/request.ts", "export class Request {\n  send() {}\n}\n"},
        {"resources/js/types.d.ts", "type Closure = () => void\n"},
        {"app/Http/Controllers/SongController.php",
         "<?php\nnamespace App\\Http\\Controllers;\n\n"
         "use Closure;\nuse Illuminate\\Http\\JsonResponse;\nuse Illuminate\\Http\\Request;\n\n"
         "class SongController {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"JsonResponse", NULL},
        {"Request", NULL},
        {"Closure", NULL},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 5, "app/Http/Controllers/SongController.php", want, 3));
    PASS();
}

/* Without composer.json the rule is the same: a namespace no project file
 * declares binds to nothing, while a declared one still resolves. */
TEST(ei_php_undeclared_namespace_no_composer_no_edge_issue1186) {
    static const EILangFile f[] = {
        {"lib/Util/Helper.php", EI_PHP_CLASS("Lib\\Util", "Helper")},
        {"main.php", "<?php\nnamespace Main;\n\n"
                     "use Vendor\\Pkg\\Helper as VendorHelper;\nuse Lib\\Util\\Helper;\n\n"
                     "class Main {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"VendorHelper", NULL},
        {"Helper", "lib/Util/Helper.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 2, "main.php", want, 2));
    PASS();
}

/* ── #3124: a PHP base binds the class its fully qualified name names ──── */

/* The file of the class an INHERITS edge from the class in `child` reaches
 * ("" when none). Returns the number of such edges, -1 on a store error. */
static int ei_php_base_path(cbm_store_t *store, const char *project, const char *child, char *out,
                            size_t outsz) {
    out[0] = '\0';
    cbm_node_t *nodes = NULL;
    int node_count = 0;
    if (cbm_store_find_nodes_by_file(store, project, child, &nodes, &node_count) != CBM_STORE_OK) {
        return -1;
    }
    int64_t cls = 0;
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].label && strcmp(nodes[i].label, "Class") == 0) {
            cls = nodes[i].id;
            break;
        }
    }
    cbm_store_free_nodes(nodes, node_count);
    cbm_edge_t *edges = NULL;
    int n = 0;
    if (cls <= 0 ||
        cbm_store_find_edges_by_source_type(store, cls, "INHERITS", &edges, &n) != CBM_STORE_OK) {
        return -1;
    }
    for (int i = 0; i < n; i++) {
        cbm_node_t target;
        memset(&target, 0, sizeof(target));
        if (cbm_store_find_node_by_id(store, edges[i].target_id, &target) == CBM_STORE_OK) {
            snprintf(out, outsz, "%s", target.file_path ? target.file_path : "?");
            cbm_node_free_fields(&target);
        }
    }
    cbm_store_free_edges(edges, n);
    return n;
}

enum { EI_PHP_BASE_FILES = 10, EI_PHP_BASE_PAD = 60 };

/* `extends \A\B\C` and `extends Alias` (`use A\B\C as Alias`) name C, not
 * the class of the child's own namespace that shares C's short name, and a
 * vendor base binds nothing. `pad` filler files push the run past
 * MIN_FILES_FOR_PARALLEL, so both INHERITS venues are covered. */
static int ei_php_bases_match(int pad) {
    static const EILangFile base[EI_PHP_BASE_FILES] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"Acme\\\\Shop\\\\\":\"src/\","
                          "\"Acme\\\\Portal\\\\\":\"portal/\"}}}\n"},
        {"src/Base.php", "<?php\nnamespace Acme\\Shop;\nclass Base {}\n"},
        {"src/Model/Imported.php", "<?php\nnamespace Acme\\Shop\\Model;\nuse "
                                   "Acme\\Shop\\Base;\nclass Imported extends Base {}\n"},
        {"src/Controller/NewController.php", "<?php\nnamespace Acme\\Shop\\Controller;\nclass "
                                             "NewController extends \\Acme\\Shop\\Base {}\n"},
        {"portal/Controller/NewController.php",
         "<?php\nnamespace Acme\\Portal\\Controller;\n"
         "class NewController extends \\Acme\\Shop\\Controller\\NewController {}\n"},
        {"portal/Controller/ListController.php",
         "<?php\nnamespace Acme\\Portal\\Controller;\n"
         "class ListController extends \\Acme\\Shop\\Controller\\NewController {}\n"},
        {"portal/Controller/EditController.php",
         "<?php\nnamespace Acme\\Portal\\Controller;\n"
         "use Acme\\Shop\\Controller\\NewController as ShopNewController;\n"
         "class EditController extends ShopNewController {}\n"},
        {"portal/Controller/AliasController.php",
         "<?php\nnamespace Acme\\Portal\\Controller;\nuse Acme\\Shop\\Base as ShopBase;\n"
         "class AliasController extends ShopBase {}\n"},
        {"portal/Controller/RelativeController.php",
         "<?php\nnamespace Acme\\Portal\\Controller;\n"
         "class RelativeController extends NewController {}\n"},
        {"portal/VendorChild.php", "<?php\nnamespace Acme\\Portal;\nclass VendorChild extends "
                                   "\\Illuminate\\Support\\Base {}\n"},
    };
    static const struct {
        const char *child;
        const char *want; /* "" = no INHERITS edge */
    } want[] = {
        {"src/Model/Imported.php", "src/Base.php"},
        {"src/Controller/NewController.php", "src/Base.php"},
        {"portal/Controller/NewController.php", "src/Controller/NewController.php"},
        {"portal/Controller/ListController.php", "src/Controller/NewController.php"},
        {"portal/Controller/EditController.php", "src/Controller/NewController.php"},
        {"portal/Controller/AliasController.php", "src/Base.php"},
        {"portal/Controller/RelativeController.php", "portal/Controller/NewController.php"},
        {"portal/VendorChild.php", ""},
    };
    EILangFile files[EI_PHP_BASE_FILES + EI_PHP_BASE_PAD];
    static char names[EI_PHP_BASE_PAD][64];
    static char bodies[EI_PHP_BASE_PAD][96];
    int nfiles = 0;
    for (int i = 0; i < EI_PHP_BASE_FILES; i++) {
        files[nfiles++] = base[i];
    }
    for (int i = 0; i < pad && i < EI_PHP_BASE_PAD; i++) {
        snprintf(names[i], sizeof(names[i]), "src/Pad/Pad%d.php", i);
        snprintf(bodies[i], sizeof(bodies[i]),
                 "<?php\nnamespace Acme\\Shop\\Pad;\nclass Pad%d {}\n", i);
        files[nfiles].name = names[i];
        files[nfiles].content = bodies[i];
        nfiles++;
    }
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, files, nfiles);
    if (!store) {
        ei_cleanup(&lp, store);
        return 0;
    }
    int ok = 1;
    for (size_t i = 0; i < sizeof(want) / sizeof(want[0]); i++) {
        char got[512];
        int n = ei_php_base_path(store, lp.project, want[i].child, got, sizeof(got));
        if (n != (want[i].want[0] ? 1 : 0) || strcmp(got, want[i].want) != 0) {
            fprintf(stderr, "  [INHERITS pad=%d] %s -> got \"%s\" (%d edges), want \"%s\"\n", pad,
                    want[i].child, got, n, want[i].want);
            ok = 0;
        }
    }
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_php_extends_fully_qualified_and_alias_issue3124) {
    ASSERT_TRUE(ei_php_bases_match(0));
    PASS();
}

TEST(ei_php_extends_fully_qualified_and_alias_parallel_issue3124) {
    ASSERT_TRUE(ei_php_bases_match(EI_PHP_BASE_PAD));
    PASS();
}

/* Control (no composer.json): a namespace declared by several project files
 * resolves each class import to the file that declares that class, not to the
 * first file of the namespace. */
TEST(ei_php_declared_namespace_per_class_file_issue1186) {
    static const EILangFile f[] = {
        {"lib/Util/Aaa.php", EI_PHP_CLASS("Lib\\Util", "Aaa")},
        {"lib/Util/Helper.php", EI_PHP_CLASS("Lib\\Util", "Helper")},
        {"lib/Util/Zed.php", EI_PHP_CLASS("Lib\\Util", "Zed")},
        {"main.php", "<?php\nnamespace Main;\n\n"
                     "use Lib\\Util\\Helper;\nuse Lib\\Util\\Zed as Z;\nuse Lib\\Util\\Aaa;\n\n"
                     "class Main {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Helper", "lib/Util/Helper.php"},
        {"Z", "lib/Util/Zed.php"},
        {"Aaa", "lib/Util/Aaa.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 4, "main.php", want, 3));
    PASS();
}

/* No namespace declarations anywhere: an empty map must still block vendor
 * name guessing, while an imported global project class remains valid. */
TEST(ei_php_vendor_use_empty_namespace_map_issue1186) {
    static const EILangFile f[] = {{"Helper.php", "<?php\nclass Helper {\n}\n"},
                                   {"Legacy.php", "<?php\nclass LocalHelper {\n}\n"},
                                   {"main.php",
                                    "<?php\nuse Vendor\\Pkg\\Helper;\nuse LocalHelper as Local;\n"
                                    "function run() {}\n"}};
    static const EIPhpImportExpect want[] = {
        {"Helper", NULL},
        {"Local", "Legacy.php"},
    };
    ASSERT_TRUE(ei_php_imports_match(f, 3, "main.php", want, 2));
    PASS();
}

/* Filtering one generic winner would discard Helper when a.ts sorts first.
 * Filtering candidates must instead preserve the valid global PHP class. */
TEST(ei_php_global_use_keeps_php_candidate_issue1186) {
    static const EILangFile f[] = {
        {"a.ts", "export class Helper {\n}\n"},
        {"z.php", "<?php\nclass Helper {\n}\n"},
        {"main.php", "<?php\nnamespace Client;\nuse Helper;\nclass Main {\n}\n"}};
    static const EIPhpImportExpect want[] = {{"Helper", "z.php"}};
    ASSERT_TRUE(ei_php_imports_match(f, 3, "main.php", want, 1));
    PASS();
}

/* Unmapped project namespaces retain exact member-file targets, mixed grouped
 * use kinds, aliases, fully qualified names, and imports of a namespace itself. */
TEST(ei_php_declared_functions_and_alias_issue1186) {
    static const EILangFile f[] = {
        {"lib/Util/Aaa.php", EI_PHP_CLASS("Lib\\Util", "Aaa")},
        {"lib/Util/render.php", "<?php\nnamespace Lib\\Util;\nfunction render() {}\n"},
        {"lib/Util/encode.php", "<?php\nnamespace Lib\\Util;\nfunction encode() {}\n"},
        {"lib/Util/Helper.php", EI_PHP_CLASS("Lib\\Util", "Helper")},
        {"lib/Extra/Extra.php", EI_PHP_CLASS("Lib\\Extra", "Extra")},
        {"lib/Other/Other.php", EI_PHP_CLASS("Lib\\Other", "Other")},
        {"main.php",
         "<?php\nnamespace Main;\n"
         "use Lib\\Util\\{function render as fmt, function encode as enc, Helper as H};\n"
         "use Lib\\Extra as Tools;\nuse \\Lib\\Other\\Other as FullyQualified;\n"
         "class Main {\n}\n"}};
    static const EIPhpImportExpect want[] = {
        {"fmt", "lib/Util/render.php"},
        {"enc", "lib/Util/encode.php"},
        {"H", "lib/Util/Helper.php"},
        {"Tools", "lib/Extra/Extra.php"},
        {"FullyQualified", "lib/Other/Other.php"},
    };
    CBMFileResult *r = cbm_extract_file(f[6].content, (int)strlen(f[6].content), CBM_LANG_PHP,
                                        "php_import_test", "main.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    int kinds_ok = 0;
    for (int i = 0; i < r->imports.count; i++) {
        const CBMImport *imp = &r->imports.items[i];
        if (!imp->local_name || !imp->module_path || imp->is_default) {
            continue;
        }
        if ((strcmp(imp->local_name, "fmt") == 0 &&
             strcmp(imp->module_path, "Lib\\Util\\render") == 0 &&
             imp->kind == CBM_IMPORT_KIND_FUNCTION) ||
            (strcmp(imp->local_name, "enc") == 0 &&
             strcmp(imp->module_path, "Lib\\Util\\encode") == 0 &&
             imp->kind == CBM_IMPORT_KIND_FUNCTION) ||
            (strcmp(imp->local_name, "H") == 0 &&
             strcmp(imp->module_path, "Lib\\Util\\Helper") == 0 &&
             imp->kind == CBM_IMPORT_KIND_DEFAULT)) {
            kinds_ok++;
        }
    }
    cbm_free_result(r);
    ASSERT_EQ(kinds_ok, 3);
    ASSERT_TRUE(ei_php_imports_match(f, 7, "main.php", want, 5));
    PASS();
}

/* Exercise the NULL namespace-map contract used by CALLS directly. Try both
 * a direct module-path collision and an earlier-sorting symbol-name collision. */
static int ei_php_null_map_candidate(bool direct_collision) {
    cbm_gbuf_t *gbuf = cbm_gbuf_new("phpimports", "/tmp");
    if (!gbuf) {
        return 0;
    }
    int64_t decoy = cbm_gbuf_upsert_node(
        gbuf, "Function", "render",
        direct_collision ? "phpimports.Lib.render" : "phpimports.a.render", "a.ts", 1, 1, "{}");
    int64_t valid = cbm_gbuf_upsert_node(gbuf, "Function", "render", "phpimports.z.render", "z.php",
                                         1, 1, "{}");
    cbm_pipeline_ctx_t ctx = {.project_name = "phpimports", .gbuf = gbuf};
    CBMImport imp = {
        .local_name = "fmt", .module_path = "Lib\\render", .kind = CBM_IMPORT_KIND_FUNCTION};
    CBMHashTable *saved_pkgmap = cbm_pipeline_get_pkgmap();
    cbm_pipeline_set_pkgmap(NULL);
    const cbm_gbuf_node_t *target = cbm_pipeline_resolve_import_node(
        &ctx, "main.php", "phpimports.main.__file__", CBM_LANG_PHP, &imp, NULL, NULL);
    int ok = decoy > 0 && valid > 0 && target && target->id == valid;
    cbm_pipeline_set_pkgmap(saved_pkgmap);
    cbm_gbuf_free(gbuf);
    return ok;
}

TEST(ei_php_null_namespace_map_keeps_php_candidate_issue1186) {
    ASSERT_TRUE(ei_php_null_map_candidate(false));
    ASSERT_TRUE(ei_php_null_map_candidate(true));
    PASS();
}

/* A require/include path is not a namespace use. Even with an empty namespace
 * map it retains generic path resolution to the named file. */
TEST(ei_php_require_path_keeps_generic_resolution_issue1186) {
    cbm_gbuf_t *gbuf = cbm_gbuf_new("phpimports", "/tmp");
    ASSERT_NOT_NULL(gbuf);
    int64_t valid = cbm_gbuf_upsert_node(gbuf, "File", "helper.php", "phpimports.lib.helper",
                                         "lib/helper.php", 1, 1, "{}");
    cbm_pipeline_ctx_t ctx = {.project_name = "phpimports", .gbuf = gbuf};
    CBMImport imp = {.local_name = "helper", .module_path = "lib/helper.php"};
    CBMHashTable *map = cbm_pipeline_namespace_map_build_names("phpimports", NULL, NULL, 0);
    CBMHashTable *saved_pkgmap = cbm_pipeline_get_pkgmap();
    cbm_pipeline_set_pkgmap(NULL);
    const cbm_gbuf_node_t *target = cbm_pipeline_resolve_import_node(
        &ctx, "main.php", "phpimports.main.__file__", CBM_LANG_PHP, &imp, map, NULL);
    int ok = map && valid > 0 && target && target->id == valid;
    cbm_pipeline_set_pkgmap(saved_pkgmap);
    cbm_pipeline_namespace_map_free(map);
    cbm_gbuf_free(gbuf);
    ASSERT_TRUE(ok);
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * PHP vendor-imported types — #1186 follow-up (CALLS / INHERITS / USAGE)
 *
 * With the vendor `use` unresolved, the edges that NAME the imported type fell
 * back to name guessing: `extends Request` bound to the project's own Request
 * class, calls on a Request-typed receiver to its same-named methods (or to a
 * TypeScript function), and the type references to that class. A name bound
 * by a vendor `use` must take the LSP result or nothing.
 * ═══════════════════════════════════════════════════════════════════════════ */

/* Missing source/target nodes or any failed query are fixture failures, not
 * evidence that a forbidden edge is absent. */
static int ei_php_checked_file_edges(cbm_store_t *store, const char *project, const char *source,
                                     const char *type, const char *target) {
    cbm_node_t *src = NULL, *dst = NULL;
    int nsrc = 0, ndst = 0;
    if (cbm_store_find_nodes_by_file(store, project, source, &src, &nsrc) != CBM_STORE_OK ||
        cbm_store_find_nodes_by_file(store, project, target, &dst, &ndst) != CBM_STORE_OK) {
        cbm_store_free_nodes(src, nsrc);
        cbm_store_free_nodes(dst, ndst);
        return -1;
    }
    int source_files = 0, target_files = 0, source_defs = 0, target_defs = 0;
    for (int i = 0; i < nsrc; i++) {
        source_files += src[i].label && strcmp(src[i].label, "File") == 0;
        source_defs += src[i].label &&
                       (strcmp(src[i].label, "Class") == 0 || strcmp(src[i].label, "Method") == 0);
    }
    for (int i = 0; i < ndst; i++) {
        target_files += dst[i].label && strcmp(dst[i].label, "File") == 0;
        target_defs += dst[i].label && (strcmp(dst[i].label, "Class") == 0 ||
                                        strcmp(dst[i].label, "Function") == 0 ||
                                        strcmp(dst[i].label, "Method") == 0);
    }
    int hits =
        source_files == 1 && target_files == 1 && source_defs > 0 && target_defs > 0 ? 0 : -1;
    for (int i = 0; hits >= 0 && i < nsrc; i++) {
        cbm_edge_t *edges = NULL;
        int count = 0;
        if (cbm_store_find_edges_by_source_type(store, src[i].id, type, &edges, &count) !=
            CBM_STORE_OK) {
            hits = -1;
        }
        for (int j = 0; hits >= 0 && j < count; j++) {
            cbm_node_t node = {0};
            if (cbm_store_find_node_by_id(store, edges[j].target_id, &node) != CBM_STORE_OK) {
                hits = -1;
            } else {
                hits += node.file_path && strcmp(node.file_path, target) == 0;
                cbm_node_free_fields(&node);
            }
        }
        cbm_store_free_edges(edges, count);
    }
    cbm_store_free_nodes(src, nsrc);
    cbm_store_free_nodes(dst, ndst);
    return hits;
}

static bool ei_php_vendor_sites_present(const char *source, const char *path) {
    CBMFileResult *r = cbm_extract_file(source, (int)strlen(source), CBM_LANG_PHP, "vendor_types",
                                        path, 0, NULL, NULL);
    if (!r)
        return false;
    const char *names[] = {"validated", "makeIt", "go", "build", "get", "sendAsync"};
    bool ok = r->defs.count > 0 && r->imports.count == 2;
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
        int found = 0;
        for (int j = 0; j < r->calls.count; j++) {
            const CBMCall *call = &r->calls.items[j];
            if (call->callee_name && strstr(call->callee_name, names[i]) &&
                call->enclosing_func_qn && strstr(call->enclosing_func_qn, "Foo.run") &&
                call->site_end_byte > call->site_start_byte &&
                call->site_end_byte <= strlen(source))
                found++;
        }
        ok = found == 1 && ok;
    }
    int request_uses = 0;
    for (int i = 0; i < r->usages.count; i++) {
        request_uses +=
            r->usages.items[i].ref_name && strcmp(r->usages.items[i].ref_name, "Request") == 0;
    }
    ok = request_uses > 0 && ok;
    cbm_free_result(r);
    return ok;
}

TEST(ei_php_vendor_types_never_bind_by_name_issue1186) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Http/Requests/Request.php",
         "<?php\nnamespace App\\Http\\Requests;\n\nclass Request {\n"
         "    public function validated() { return 1; }\n"
         "    public static function makeIt() { return 2; }\n"
         "    public function get($k) { return $k; }\n}\n"},
        {"app/Services/Svc.php", "<?php\nnamespace App\\Services;\n\nclass Svc {\n"
                                 "    public function go() { return 3; }\n"
                                 "    public static function build() { return 4; }\n}\n"},
        {"resources/js/api.ts", "export function sendAsync(x: number) { return x; }\n"},
        {"app/Http/Integrations/Foo.php", "<?php\nnamespace App\\Http\\Integrations;\n\n"
                                          "use Saloon\\Http\\Request;\nuse App\\Services\\Svc;\n\n"
                                          "class Foo extends Request {\n"
                                          "    public function run(Request $r, Svc $s) {\n"
                                          "        $r->validated();\n"
                                          "        Request::makeIt();\n"
                                          "        $made = new Request();\n"
                                          "        $s->go();\n"
                                          "        Svc::build();\n"
                                          "        $r->get('id');\n"
                                          "        return $r->sendAsync(1);\n"
                                          "    }\n}\n\n"
                                          "class Bar extends Svc {\n}\n"}};
    static const char *const foo = "app/Http/Integrations/Foo.php";
    static const char *const req = "app/Http/Requests/Request.php";
    static const char *const svc = "app/Services/Svc.php";
    static const struct {
        const char *type;
        const char *tgt;
        int want_min;
        int want_max;
    } checks[] = {
        {"INHERITS", req, 0, 0}, {"CALLS", req, 0, 0},
        {"USAGE", req, 0, 0},    {"CALLS", "resources/js/api.ts", 0, 0},
        {"INHERITS", svc, 1, 1}, {"CALLS", svc, 2, 2},
        {"CALLS", foo, 0, 0},    {"USAGE", svc, 1, 1 << 20},
    };
    ASSERT_TRUE(ei_php_vendor_sites_present(f[4].content, foo));
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 5);
    int ok = store != NULL;
    for (size_t i = 0; store && i < sizeof(checks) / sizeof(checks[0]); i++) {
        int got = ei_php_checked_file_edges(store, lp.project, foo, checks[i].type, checks[i].tgt);
        if (got < checks[i].want_min || got > checks[i].want_max) {
            fprintf(stderr, "  [%s] Foo.php -> %s: got %d, want %d..%d\n", checks[i].type,
                    checks[i].tgt, got, checks[i].want_min, checks[i].want_max);
            ok = 0;
        }
    }
    ei_cleanup(&lp, store);
    ASSERT_TRUE(ok);
    PASS();
}

/* A vendor `use function` import shares its local name with a project class the
 * file also imports. `new Thing()`, a `Thing $t` parameter and `extends Thing`
 * name the class, so the function import must not veto their edges. The check
 * reads each site's syntax from the parse tree, which the sequential
 * definitions pass (a repo of 50 files or fewer) keeps for PHP results. */
TEST(ei_php_vendor_function_import_keeps_same_named_class_sites) {
    static const EILangFile f[] = {
        {"composer.json", "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\"}}}\n"},
        {"app/Models/Thing.php", "<?php\nnamespace App\\Models;\n\nclass Thing {\n"
                                 "    public function __construct() {}\n"
                                 "    public function go() { return 1; }\n}\n"},
        {"app/Http/UsesThing.php", "<?php\nnamespace App\\Http;\n\n"
                                   "use App\\Models\\Thing;\nuse function Vendor\\Lib\\Thing;\n\n"
                                   "class UsesThing extends Thing {\n"
                                   "    public function run(Thing $t) {\n"
                                   "        $made = new Thing();\n"
                                   "        return $made->go();\n"
                                   "    }\n}\n"}};
    static const char *const uses = "app/Http/UsesThing.php";
    static const char *const thing = "app/Models/Thing.php";
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 3);
    int calls = store ? ei_php_checked_file_edges(store, lp.project, uses, "CALLS", thing) : -1;
    int usages = store ? ei_php_checked_file_edges(store, lp.project, uses, "USAGE", thing) : -1;
    int inherits =
        store ? ei_php_checked_file_edges(store, lp.project, uses, "INHERITS", thing) : -1;
    ei_cleanup(&lp, store);
    if (calls != 2 || usages != 2 || inherits != 1) {
        fprintf(stderr,
                "  UsesThing.php -> Thing.php: CALLS %d (want 2), USAGE %d (want 2), "
                "INHERITS %d (want 1)\n",
                calls, usages, inherits);
    }
    ASSERT_EQ(calls, 2);    /* new Thing() and $made->go() */
    ASSERT_EQ(usages, 2);   /* extends Thing and the Thing $t parameter */
    ASSERT_EQ(inherits, 1); /* never vetoed: control */
    PASS();
}

/* Build the metadata through the production writer, then challenge its
 * readback. A File node or an empty edge query alone is never completeness. */
static bool ei_php_seed_result(cbm_gbuf_t *gb, const char *project, const char *rel,
                               const CBMFileResult *r) {
    char *qn = cbm_pipeline_fqn_compute(project, rel, "__file__");
    if (!qn)
        return false;
    int64_t id = cbm_gbuf_upsert_node(gb, "File", rel, qn, rel, 0, 0, "{}");
    free(qn);
    if (id <= 0 || !r || r->defs.count == 0)
        return false;
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        if (!d->label || !d->name || !d->qualified_name ||
            cbm_gbuf_upsert_node(gb, d->label, d->name, d->qualified_name, rel, d->start_line,
                                 d->end_line, "{}") <= 0)
            return false;
    }
    return true;
}

TEST(ei_php_binding_snapshot_requires_current_complete_evidence) {
    const char *source = "<?php\nnamespace Local;\nuse Vendor\\Http\\Request;\n"
                         "class Main { function run(Request $r) { $r->send(); } }\n";
    CBMFileResult *r =
        cbm_extract_file(source, (int)strlen(source), CBM_LANG_PHP, "p", "main.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(r->imports.count, 1);
    ASSERT_GT(r->calls.count, 0);
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp");
    ASSERT_NOT_NULL(gb);
    cbm_php_vendor_names_t names = {0};
    cbm_pipeline_php_vendor_names_build(NULL, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets); /* no File node */
    ASSERT_TRUE(ei_php_seed_result(gb, "p", "main.php", r));
    char *file_qn = cbm_pipeline_fqn_compute("p", "main.php", "__file__");
    ASSERT_NOT_NULL(file_qn);
    const cbm_gbuf_node_t *file = cbm_gbuf_find_by_qn(gb, file_qn);
    ASSERT_NOT_NULL(file);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets); /* legacy File properties */
    const char *rels[] = {"main.php"};
    CBMFileResult *results[] = {r};
    CBMHashTable *ns = cbm_pipeline_namespace_map_build("p", results, rels, 1);
    ASSERT_NOT_NULL(ns);
    cbm_pipeline_ctx_t ctx = {.project_name = "p", .gbuf = gb};
    CBMHashTable *saved = cbm_pipeline_get_pkgmap();
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, r, "main.php", file_qn, file, ns);
    cbm_pipeline_set_pkgmap(saved);
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = -1;
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, file->id, "IMPORTS", &edges, &edge_count), 0);
    ASSERT_EQ(edge_count, 0);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NOT_NULL(names.targets);
    ASSERT_NULL(names.targets[0]);
    ASSERT_TRUE(cbm_pipeline_php_vendor_bound(&names, "Request"));
    cbm_pipeline_php_vendor_names_free(&names);

    /* A failed/unknown resolver state cannot reuse the preceding proof. */
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, r, "main.php", file_qn, file, NULL);
    cbm_pipeline_set_pkgmap(saved);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets);
    char overlong[4096];
    memset(overlong, 'X', sizeof(overlong));
    memcpy(overlong + sizeof(overlong) - 9, "\\Request", 9);
    CBMImport oversized = r->imports.items[0];
    oversized.module_path = overlong;
    CBMFileResult oversized_result = *r;
    oversized_result.imports.items = &oversized;
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, &oversized_result, "main.php", file_qn, file, ns);
    cbm_pipeline_set_pkgmap(saved);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", &oversized_result, &names);
    ASSERT_NULL(names.targets);
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, r, "main.php", file_qn, file, ns);
    cbm_pipeline_set_pkgmap(saved);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NOT_NULL(names.targets);
    cbm_pipeline_php_vendor_names_free(&names);

    CBMImport changed = r->imports.items[0];
    changed.module_path = "Different\\Http\\Request";
    CBMFileResult stale = *r;
    stale.imports.items = &changed;
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", &stale, &names);
    ASSERT_NULL(names.targets); /* old marker does not cover new extraction */
    stale.imports.count = 0;
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", &stale, &names);
    ASSERT_NULL(names.targets); /* even removal invalidates the full manifest */

    ASSERT_EQ(cbm_gbuf_node_set_properties_json(gb, (cbm_gbuf_node_t *)file,
                                                "{\"php_imports_complete\":1}"),
              0);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets);
    ASSERT_EQ(cbm_gbuf_node_set_properties_json(gb, (cbm_gbuf_node_t *)file, "{invalid"), 0);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets);
    cbm_pipeline_namespace_map_free(ns);
    free(file_qn);
    cbm_gbuf_free(gb);
    cbm_free_result(r);
    PASS();
}

TEST(ei_php_binding_snapshot_groups_kinds_and_invalidates_failed_rebuild) {
    const char *source =
        "<?php\nnamespace Local;\n"
        "use Lib\\Pkg\\{Thing as Same, function render as Same, const VALUE as Same};\n"
        "class Main { function run(Same $x) { $x->go(); } }\n";
    const char *library =
        "<?php\nnamespace Lib\\Pkg;\n"
        "class Thing { function go() {} }\nfunction render() {}\nconst VALUE = 1;\n";
    CBMFileResult *r =
        cbm_extract_file(source, (int)strlen(source), CBM_LANG_PHP, "p", "main.php", 0, NULL, NULL);
    CBMFileResult *lib = cbm_extract_file(library, (int)strlen(library), CBM_LANG_PHP, "p",
                                          "lib/Thing.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    ASSERT_NOT_NULL(lib);
    ASSERT_EQ(r->imports.count, 3);
    int class_kind = 0, function_kind = 0, const_kind = 0;
    for (int i = 0; i < r->imports.count; i++) {
        ASSERT_STR_EQ(r->imports.items[i].local_name, "Same");
        class_kind += r->imports.items[i].kind == CBM_IMPORT_KIND_DEFAULT;
        function_kind += r->imports.items[i].kind == CBM_IMPORT_KIND_FUNCTION;
        const_kind += r->imports.items[i].kind == CBM_IMPORT_KIND_CONST;
    }
    ASSERT_EQ(class_kind, 1);
    ASSERT_EQ(function_kind, 1);
    ASSERT_EQ(const_kind, 1);
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp");
    ASSERT_NOT_NULL(gb);
    ASSERT_TRUE(ei_php_seed_result(gb, "p", "main.php", r));
    ASSERT_TRUE(ei_php_seed_result(gb, "p", "lib/Thing.php", lib));
    char *file_qn = cbm_pipeline_fqn_compute("p", "main.php", "__file__");
    char *target_qn = cbm_pipeline_fqn_compute("p", "lib/Thing.php", "__file__");
    ASSERT_NOT_NULL(file_qn);
    ASSERT_NOT_NULL(target_qn);
    const cbm_gbuf_node_t *file = cbm_gbuf_find_by_qn(gb, file_qn);
    ASSERT_NOT_NULL(file);
    CBMFileResult *results[] = {r, lib};
    const char *rels[] = {"main.php", "lib/Thing.php"};
    CBMHashTable *ns = cbm_pipeline_namespace_map_build("p", results, rels, 2);
    ASSERT_NOT_NULL(ns);
    cbm_pipeline_ctx_t ctx = {.project_name = "p", .gbuf = gb};
    CBMHashTable *saved = cbm_pipeline_get_pkgmap();
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, r, "main.php", file_qn, file, ns);
    cbm_pipeline_set_pkgmap(saved);
    cbm_php_vendor_names_t names = {0};
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NOT_NULL(names.targets);
    for (int i = 0; i < r->imports.count; i++)
        ASSERT_STR_EQ(names.targets[i], target_qn);
    ASSERT_TRUE(!cbm_pipeline_php_vendor_bound(&names, "Same"));
    cbm_pipeline_php_vendor_names_free(&names);
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = -1;
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, file->id, "IMPORTS", &edges, &edge_count), 0);
    ASSERT_EQ(edge_count, 1); /* same target and alias, three represented kinds */
    ASSERT_NOT_NULL(strstr(edges[0]->properties_json, "php_import_bindings"));

    /* A copied File marker cannot certify legacy, malformed or dangling
     * IMPORTS rows. The query succeeds and returns the deliberately bad row. */
    const char *bad_properties[] = {
        "{\"local_name\":\"Same\"}",
        "{\"local_name\":\"Same\",\"php_import_bindings\":[{\"kind\":0}]}",
        edges[0]->properties_json,
    };
    for (int bad = 0; bad < 3; bad++) {
        cbm_gbuf_t *legacy = cbm_gbuf_new("p", "/tmp");
        ASSERT_NOT_NULL(legacy);
        ASSERT_TRUE(ei_php_seed_result(legacy, "p", "main.php", r));
        ASSERT_TRUE(ei_php_seed_result(legacy, "p", "lib/Thing.php", lib));
        const cbm_gbuf_node_t *legacy_file = cbm_gbuf_find_by_qn(legacy, file_qn);
        const cbm_gbuf_node_t *legacy_target = cbm_gbuf_find_by_qn(legacy, target_qn);
        ASSERT_NOT_NULL(legacy_file);
        ASSERT_NOT_NULL(legacy_target);
        ASSERT_EQ(cbm_gbuf_node_set_properties_json(legacy, (cbm_gbuf_node_t *)legacy_file,
                                                    file->properties_json),
                  0);
        cbm_gbuf_insert_edge(legacy, legacy_file->id,
                             bad == 2 ? legacy_target->id + 10000 : legacy_target->id, "IMPORTS",
                             bad_properties[bad]);
        const cbm_gbuf_edge_t **bad_edges = NULL;
        int bad_count = 0;
        ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(legacy, legacy_file->id, "IMPORTS", &bad_edges,
                                                     &bad_count),
                  0);
        ASSERT_EQ(bad_count, 1);
        cbm_pipeline_php_vendor_names_build(legacy, "p", "main.php", r, &names);
        ASSERT_NULL(names.targets);
        cbm_gbuf_free(legacy);
    }

    CBMImport duplicates[] = {r->imports.items[0], r->imports.items[0]};
    CBMFileResult malformed = *r;
    malformed.imports.items = duplicates;
    malformed.imports.count = 2;
    cbm_pipeline_set_pkgmap(NULL);
    cbm_pipeline_php_create_import_edges(&ctx, &malformed, "main.php", file_qn, file, ns);
    cbm_pipeline_set_pkgmap(saved);
    ASSERT_NOT_NULL(strstr(file->properties_json, "\"php_imports_complete\":0"));
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", &malformed, &names);
    ASSERT_NULL(names.targets);
    cbm_pipeline_php_vendor_names_build(gb, "p", "main.php", r, &names);
    ASSERT_NULL(names.targets); /* failed rebuild cannot revive old proof */
    cbm_pipeline_namespace_map_free(ns);
    free(file_qn);
    free(target_qn);
    cbm_gbuf_free(gb);
    cbm_free_result(r);
    cbm_free_result(lib);
    PASS();
}

TEST(ei_php_psr4_missing_class_leaves_type_evidence_unknown) {
    EILangFile files[] = {
        {"composer.json",
         "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\",\"Vendor\\\\\":\"missing/\"}}}\n"},
        {"app/Svc.php", "<?php\nnamespace App;\nclass Svc { function go() {} }\n"},
        {"app/Main.php", "<?php\nnamespace App;\nuse Vendor\\Request;\nuse App\\Svc;\n"
                         "class Main { function run(Request $r, Svc $s) { $s->go(); } }\n"},
    };
    CBMFileResult *r = cbm_extract_file(files[2].content, (int)strlen(files[2].content),
                                        CBM_LANG_PHP, "p", files[2].name, 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(r->imports.count, 2);
    int sites = 0;
    for (int i = 0; i < r->calls.count; i++) {
        const CBMCall *c = &r->calls.items[i];
        sites += c->callee_name && strstr(c->callee_name, "go") && c->enclosing_func_qn &&
                 strstr(c->enclosing_func_qn, "Main.run") && c->site_end_byte > c->site_start_byte;
    }
    cbm_free_result(r);
    ASSERT_EQ(sites, 1);
    const char *covered_missing = files[0].content;
    const char *empty_prefix =
        "{\"autoload\":{\"psr-4\":{\"App\\\\\":\"app/\",\"\":\"missing/\"}}}\n";
    /* The baseline resolver also cannot certify a Composer fallback prefix. */
    for (int scenario = 0; scenario < 2; scenario++) {
        files[0].content = scenario == 0 ? covered_missing : empty_prefix;
        EILangProj lp;
        cbm_store_t *store = ei_index_files(&lp, files, 3);
        bool ok = store != NULL;
        cbm_node_t *nodes = NULL;
        int count = 0, file_count = 0;
        if (!store || cbm_store_find_nodes_by_file(store, lp.project, "app/Main.php", &nodes,
                                                   &count) != CBM_STORE_OK) {
            ok = false;
        }
        for (int i = 0; i < count; i++) {
            if (nodes[i].label && strcmp(nodes[i].label, "File") == 0) {
                file_count++;
                ok = nodes[i].properties_json &&
                     !strstr(nodes[i].properties_json, "\"php_imports_complete\":1") && ok;
            }
        }
        cbm_store_free_nodes(nodes, count);
        char target[512];
        if (store) {
            ok = ei_import_target_path(store, lp.project, "app/Main.php", "Request", target,
                                       sizeof(target)) == 0 &&
                 ok;
            ok = ei_import_target_path(store, lp.project, "app/Main.php", "Svc", target,
                                       sizeof(target)) == 1 &&
                 strcmp(target, "app/Svc.php") == 0 && ok;
            ok = ei_php_checked_file_edges(store, lp.project, "app/Main.php", "CALLS",
                                           "app/Svc.php") == 1 &&
                 ok;
        }
        ei_cleanup(&lp, store);
        ASSERT_EQ(file_count, 1);
        ASSERT_TRUE(ok);
    }
    PASS();
}

/* Two manifests can declare the same package name: a repository's own go.mod
 * and a test fixture's copy of it. Which extraction worker parses which manifest
 * is thread scheduling, so the package map must not depend on it. The manifest
 * nearest the repository root wins, and an equal depth is settled by path.
 * Found on cli/cli, where the fixture won in about one index run in thirty and
 * the IMPORTS edges fell from 3,869 to 690. */
static char *ei_pkgmap_winner(const char *first_worker_manifest,
                              const char *second_worker_manifest) {
    static const char go_mod[] = "module github.com/acme/tool/v2\n\ngo 1.22\n";
    cbm_pkg_entries_t workers[2];
    cbm_pkg_entries_init(&workers[0]);
    cbm_pkg_entries_init(&workers[1]);
    bool parsed = cbm_pkgmap_try_parse("go.mod", first_worker_manifest, go_mod, (int)strlen(go_mod),
                                       &workers[0]) &&
                  cbm_pkgmap_try_parse("go.mod", second_worker_manifest, go_mod,
                                       (int)strlen(go_mod), &workers[1]);
    CBMHashTable *map = parsed ? cbm_pkgmap_build(workers, 2, "proj") : NULL;
    const char *qn = map ? (const char *)cbm_ht_get(map, "github.com/acme/tool/v2") : NULL;
    char *winner = qn ? strdup(qn) : NULL;
    if (map) {
        cbm_pkgmap_free(map);
    }
    cbm_pkg_entries_free(&workers[0]);
    cbm_pkg_entries_free(&workers[1]);
    return winner;
}

TEST(ei_pkgmap_duplicate_package_name_prefers_root_manifest_in_any_worker_order) {
    char *want = cbm_pipeline_fqn_module("proj", "");
    char *root_first = ei_pkgmap_winner("go.mod", ".github/codeql/tests/fixture/go.mod");
    char *fixture_first = ei_pkgmap_winner(".github/codeql/tests/fixture/go.mod", "go.mod");
    bool root_first_ok = want && root_first && strcmp(root_first, want) == 0;
    bool fixture_first_ok = want && fixture_first && strcmp(fixture_first, want) == 0;
    free(want);
    free(root_first);
    free(fixture_first);
    ASSERT_TRUE(root_first_ok);
    ASSERT_TRUE(fixture_first_ok);
    PASS();
}

TEST(ei_pkgmap_duplicate_package_name_at_equal_depth_is_settled_by_path) {
    char *want = cbm_pipeline_fqn_module("proj", "examples/alpha");
    char *alpha_first = ei_pkgmap_winner("examples/alpha/go.mod", "examples/beta/go.mod");
    char *beta_first = ei_pkgmap_winner("examples/beta/go.mod", "examples/alpha/go.mod");
    bool alpha_first_ok = want && alpha_first && strcmp(alpha_first, want) == 0;
    bool beta_first_ok = want && beta_first && strcmp(beta_first, want) == 0;
    free(want);
    free(alpha_first);
    free(beta_first);
    ASSERT_TRUE(alpha_first_ok);
    ASSERT_TRUE(beta_first_ok);
    PASS();
}

/* One manifest can yield two candidates for its own package name: a
 * pyproject.toml registers src/<name> first and <name> second, and the first
 * has always won. Ordering the manifests of a repository (above) must not
 * reorder the candidates of one manifest. When the nearest-the-root rule was
 * applied to every candidate of a name, the second one won for every Python
 * package, and flask's `from flaskr import create_app` in examples/tutorial
 * bound to the celery example's create_app. */
static char *ei_pkgmap_pyproject_winner(bool tutorial_parsed_by_first_worker) {
    static const char tutorial[] = "[project]\nname = \"flaskr\"\n";
    static const char celery[] = "[project]\nname = \"flask-example-celery\"\n";
    cbm_pkg_entries_t workers[2];
    cbm_pkg_entries_init(&workers[0]);
    cbm_pkg_entries_init(&workers[1]);
    int tutorial_worker = tutorial_parsed_by_first_worker ? 0 : 1;
    bool parsed =
        cbm_pkgmap_try_parse("pyproject.toml", "examples/tutorial/pyproject.toml", tutorial,
                             (int)strlen(tutorial), &workers[tutorial_worker]) &&
        cbm_pkgmap_try_parse("pyproject.toml", "examples/celery/pyproject.toml", celery,
                             (int)strlen(celery), &workers[1 - tutorial_worker]);
    CBMHashTable *map = parsed ? cbm_pkgmap_build(workers, 2, "proj") : NULL;
    const char *qn = map ? (const char *)cbm_ht_get(map, "flaskr") : NULL;
    char *winner = qn ? strdup(qn) : NULL;
    if (map) {
        cbm_pkgmap_free(map);
    }
    cbm_pkg_entries_free(&workers[0]);
    cbm_pkg_entries_free(&workers[1]);
    return winner;
}

TEST(ei_pkgmap_one_manifest_keeps_its_candidate_order) {
    char *want = cbm_pipeline_fqn_module("proj", "examples/tutorial/src/flaskr/__init__");
    char *tutorial_first = ei_pkgmap_pyproject_winner(true);
    char *celery_first = ei_pkgmap_pyproject_winner(false);
    bool tutorial_first_ok = want && tutorial_first && strcmp(tutorial_first, want) == 0;
    bool celery_first_ok = want && celery_first && strcmp(celery_first, want) == 0;
    free(want);
    free(tutorial_first);
    free(celery_first);
    ASSERT_TRUE(tutorial_first_ok);
    ASSERT_TRUE(celery_first_ok);
    PASS();
}

/* The same defect seen from the graph: an example project's test imports its
 * own package by name, and a sibling example defines a function of the same
 * name. The import must bind the importing project's own package. */
TEST(ei_python_example_project_import_binds_its_own_package) {
    static const EILangFile f[] = {
        {"examples/celery/pyproject.toml", "[project]\nname = \"flask-example-celery\"\n"},
        {"examples/celery/src/task_app/__init__.py", "def create_app():\n    return 1\n"},
        {"examples/tutorial/pyproject.toml", "[project]\nname = \"flaskr\"\n"},
        {"examples/tutorial/flaskr/__init__.py", "def create_app(config=None):\n    return 2\n"},
        {"examples/tutorial/tests/conftest.py",
         "from flaskr import create_app\n\ndef app():\n    return create_app()\n"}};
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, 5);
    char target[512] = "";
    int edges =
        store ? ei_import_target_path(store, lp.project, "examples/tutorial/tests/conftest.py",
                                      "create_app", target, sizeof(target))
              : -1;
    bool own_package = strcmp(target, "examples/tutorial/flaskr/__init__.py") == 0;
    ei_cleanup(&lp, store);
    ASSERT_EQ(edges, 1);
    ASSERT_TRUE(own_package);
    PASS();
}

/* #3405: a solution tsconfig (files: [], references) owns no sources; each
 * referenced sibling's paths map governs only its sole literal include
 * directory. Both siblings map @theme differently. tsconfig.vite.json names
 * a file that is not in the snapshot and claims nothing. The sibling name
 * app.json is arbitrary: identity comes from the reference. pad > 50 takes
 * the parallel pipeline. */
#define EI_SCOPES_ROOT_BOTH                                                           \
    "{ // solution\n \"files\": [],\n \"references\": [{\"path\": \"./app.json\"},\n" \
    " {\"path\": \"tsconfig.tools.json\"}, {\"path\": \"./tsconfig.vite.json\"},],\n}\n"
#define EI_SCOPES_ROOT_APP                                           \
    "{\"files\": [], \"references\": [{\"path\": \"./app.json\"},\n" \
    " {\"path\": \"./tsconfig.vite.json\"}]}\n"

static int ei_scopes_fixture(EILangFile *f, int pad, const char *root_cfg, bool with_app) {
    static char names[64][32];
    int n = 0;
    f[n++] = (EILangFile){"tsconfig.json", root_cfg};
    if (with_app) {
        f[n++] = (EILangFile){"app.json", "{ /* app */ \"compilerOptions\": {\"paths\": "
                                          "{\"@theme/*\": [\"./src/styles/*\"]}}, "
                                          "\"include\": [\"src\"]}\n"};
    }
    f[n++] = (EILangFile){"tsconfig.tools.json",
                          "{\"compilerOptions\": {\"paths\": {\"@theme/*\": "
                          "[\"./tools/styles/*\"]}}, \"include\": [\"tools\"]}\n"};
    f[n++] = (EILangFile){"tsconfig.vite.json", "{\"include\": [\"vite.config.ts\"]}\n"};
    f[n++] = (EILangFile){"src/styles/palette.ts", "export function shade() { return 1; }\n"};
    f[n++] = (EILangFile){"tools/styles/palette.ts", "export function shade() { return 2; }\n"};
    static const char *const user = "import { shade } from '@theme/palette';\n"
                                    "export function paint() { return shade(); }\n";
    f[n++] = (EILangFile){"src/pages/index.ts", user};
    f[n++] = (EILangFile){"tools/pages/index.ts", user};
    f[n++] = (EILangFile){"unrelated/other.ts", user};
    for (int i = 0; i < pad && i < 64; i++) {
        snprintf(names[i], sizeof(names[i]), "pad/p%d.ts", i);
        f[n++] = (EILangFile){names[i], "export const pad = 1;\n"};
    }
    return n;
}

/* Exactly the wanted IMPORTS: total count plus each importer's own palette. */
static int ei_scopes_imports_ok(cbm_store_t *store, const char *project, bool app, bool tools) {
    return cbm_store_count_edges_by_type(store, project, "IMPORTS") ==
               (app ? 1 : 0) + (tools ? 1 : 0) &&
           ei_file_to_file_edges(store, project, "src/pages/index.ts", "src/styles/palette.ts",
                                 "IMPORTS") == (app ? 1 : 0) &&
           ei_file_to_file_edges(store, project, "tools/pages/index.ts", "tools/styles/palette.ts",
                                 "IMPORTS") == (tools ? 1 : 0);
}

static int ei_scopes_case(int pad) {
    EILangFile f[80];
    int n = ei_scopes_fixture(f, pad, EI_SCOPES_ROOT_BOTH, true);
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    int ok = store && ei_scopes_imports_ok(store, lp.project, true, true);
    ei_cleanup(&lp, store);
    return ok;
}

TEST(ei_typescript_solution_references_scope_conflicting_aliases) {
    ASSERT_TRUE(ei_scopes_case(0));
    ASSERT_TRUE(ei_scopes_case(60));
    PASS();
}

/* Config edits with no source edit must leave the graph a fresh index of the
 * same contents produces: dropping a reference keeps only the app scope, and
 * deleting the active app.json leaves a solution naming a missing config, so
 * no scope and no import remains. */
TEST(ei_typescript_solution_config_edits_match_fresh_index) {
    EILangFile f[16];
    int n = ei_scopes_fixture(f, 0, EI_SCOPES_ROOT_BOTH, true);
    EILangProj lp;
    cbm_store_t *store = ei_index_files(&lp, f, n);
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_scopes_imports_ok(store, lp.project, true, true));

    static const EILangFile drop_ref = {"tsconfig.json", EI_SCOPES_ROOT_APP};
    store = ei_rewrite_and_reindex(&lp, store, &drop_ref);
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_scopes_imports_ok(store, lp.project, true, false));

    cbm_store_close(store);
    ASSERT_EQ(unlink(TH_PATH(lp.tmpdir, "app.json")), 0);
    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", lp.tmpdir);
    free(cbm_mcp_handle_tool(lp.srv, "index_repository", args));
    store = cbm_store_open_path(lp.dbpath);
    ASSERT_NOT_NULL(store);
    ASSERT_TRUE(ei_scopes_imports_ok(store, lp.project, false, false));

    EILangFile g[16];
    int gn = ei_scopes_fixture(g, 0, EI_SCOPES_ROOT_APP, false);
    EILangProj fresh;
    cbm_store_t *fresh_store = ei_index_files(&fresh, g, gn);
    ASSERT_NOT_NULL(fresh_store);
    ASSERT_TRUE(ei_scopes_imports_ok(fresh_store, fresh.project, false, false));
    ASSERT_EQ(cbm_store_count_edges(store, lp.project),
              cbm_store_count_edges(fresh_store, fresh.project));
    ASSERT_EQ(cbm_store_count_edges_by_type(store, lp.project, "CALLS"),
              cbm_store_count_edges_by_type(fresh_store, fresh.project, "CALLS"));
    ei_cleanup(&fresh, fresh_store);
    ei_cleanup(&lp, store);
    PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════
 * SUITE registration
 * ═══════════════════════════════════════════════════════════════════════════ */

SUITE(edge_imports) {
    RUN_TEST(ei_typescript_solution_references_scope_conflicting_aliases);
    RUN_TEST(ei_typescript_solution_config_edits_match_fresh_index);
    RUN_TEST(ei_relative_astro_css_imports_issue2558);
    RUN_TEST(ei_nix_parent_relative_import_issue2797);
    RUN_TEST(ei_thrift_parent_relative_import_issue2797);

    /* ── GREEN GUARDS — Python (must stay passing) ── */
    RUN_TEST(ei_python_relative_from_import);
    RUN_TEST(ei_python_absolute_import);
    RUN_TEST(ei_python_from_absolute_import);
    RUN_TEST(ei_python_from_multi_names);
    RUN_TEST(ei_python_aliased_import);
    RUN_TEST(ei_python_subpackage_import);
    RUN_TEST(ei_python_wildcard_import);
    RUN_TEST(ei_python_package_sibling_import);

    /* ── GREEN GUARDS — TypeScript (must stay passing) ── */
    RUN_TEST(ei_typescript_named_relative_import);
    RUN_TEST(ei_typescript_dotted_relative_import_targets_source_module_issue1682);
    RUN_TEST(ei_typescript_dotted_alias_import_targets_source_module);
    RUN_TEST(ei_typescript_alias_import_spelling_index_targets_index_module);
    RUN_TEST(ei_typescript_namespace_reexport_keeps_imports_edge);
    RUN_TEST(ei_typescript_alias_import_non_js_file_targets_its_module);
    RUN_TEST(ei_typescript_alias_import_spelled_ext_on_dotted_name);
#ifndef _WIN32
    RUN_TEST(ei_typescript_alias_import_keeps_question_mark_folder);
#endif
    RUN_TEST(ei_typescript_default_import);
    RUN_TEST(ei_typescript_namespace_import);
    RUN_TEST(ei_typescript_aliased_import);
    RUN_TEST(ei_typescript_multi_names_import);
    RUN_TEST(ei_typescript_subdir_import);
    RUN_TEST(ei_typescript_re_export);
    RUN_TEST(ei_typescript_type_import);
    RUN_TEST(ei_es_import_of_missing_file_or_external_package_binds_nothing);

    /* ── GREEN GUARDS — Go (must stay passing) ── */
    RUN_TEST(ei_go_same_module_import);
    RUN_TEST(ei_go_grouped_import_block);
    RUN_TEST(ei_go_aliased_import);
    RUN_TEST(ei_go_dot_import);
    RUN_TEST(ei_go_subpackage_import);
    RUN_TEST(ei_go_blank_import);
    RUN_TEST(ei_go_two_consumers_same_package);
    RUN_TEST(ei_go_import_never_binds_symbol);
    RUN_TEST(ei_py_external_import_never_binds_project_symbol);
    RUN_TEST(ei_py_src_layout_reexport_never_binds_method_issue3549);
    RUN_TEST(ei_py_package_call_below_source_root);
    RUN_TEST(ei_py_package_call_at_repository_root);
    RUN_TEST(ei_py_package_call_declared_package);
    RUN_TEST(ei_py_package_call_which_package);
    RUN_TEST(ei_py_package_call_after_an_effect);
    RUN_TEST(ei_py_package_call_unsettled_by_an_edit);
    RUN_TEST(ei_py_top_package_lookup);
    RUN_TEST(ei_py_package_call_after_an_update);
    RUN_TEST(ei_py_http_library_calls_its_own_client);
    RUN_TEST(ei_py_installed_http_client_is_no_project_class);
    RUN_TEST(ei_py_type_named_through_its_module);
    RUN_TEST(ei_py_type_named_through_a_declared_package);
    RUN_TEST(ei_py_renamed_module_leaves_the_search_by_name_alone);
    RUN_TEST(ei_py_external_base_never_inherits_project_class);
    RUN_TEST(ei_import_aliases_and_lists_lead_where_they_say);
    RUN_TEST(ei_py_name_guess_does_not_lead_into_tests);
    RUN_TEST(ei_py_name_guess_into_tests_keeps_the_route);
    RUN_TEST(ei_cpp_header_include_targets_header_file);
    RUN_TEST(ei_c_include_takes_the_likely_copy);

    /* ── GREEN GUARDS — Scala package-aware resolution ── */
    RUN_TEST(ei_scala_package_imports_ignore_physical_layout);
    RUN_TEST(ei_java_import_ignores_scala_package_prefix);
    RUN_TEST(ei_scala_imports_java_class_from_mixed_package);
    RUN_TEST(ei_java_import_of_mixed_package_binds_java_file);
    RUN_TEST(ei_declared_import_targets_the_declaring_file);
    RUN_TEST(ei_declared_import_targets_the_declaring_file_parallel);
    RUN_TEST(ei_java_import_decides_among_same_named_calls);
    RUN_TEST(ei_java_import_decides_among_same_named_calls_parallel);
    RUN_TEST(ei_own_members_go_before_imported_ones);
    RUN_TEST(ei_own_members_go_before_imported_ones_parallel);
    RUN_TEST(ei_cpp_fields_bind_by_object_type);
    RUN_TEST(ei_cpp_fields_bind_by_object_type_parallel);
    RUN_TEST(ei_cpp_each_access_has_its_own_field);
    RUN_TEST(ei_cpp_each_access_has_its_own_field_parallel);
    RUN_TEST(ei_cpp_member_without_this_has_its_type);
    RUN_TEST(ei_cpp_member_without_this_has_its_type_parallel);
    RUN_TEST(ei_rust_named_fields_of_other_files);
    RUN_TEST(ei_rust_named_fields_of_other_files_parallel);
    RUN_TEST(ei_rust_fields_bind_by_object_type);
    RUN_TEST(ei_rust_fields_bind_by_object_type_parallel);
    RUN_TEST(ei_import_reaches_whole_names);
    RUN_TEST(ei_import_reaches_whole_names_parallel);
    RUN_TEST(ei_kotlin_calls_follow_the_import);
    RUN_TEST(ei_scala_split_package_same_name_top_level_is_ambiguous);
    RUN_TEST(ei_scala_import_ignores_nested_same_name);
    RUN_TEST(ei_scala_unresolvable_member_import_yields_no_owner_edge);
    RUN_TEST(ei_scala_chained_package_clauses_resolve);
    RUN_TEST(ei_scala_import_ignores_java_nested_type_of_same_name);
    RUN_TEST(ei_scala_incremental_reindex_keeps_imports_into_unchanged_packages);
    RUN_TEST(ei_ts_barrel_incremental_reindex_keeps_targets);
    RUN_TEST(ei_ts_explicit_export_update_keeps_targets);
    RUN_TEST(ei_ts_export_under_another_name_full_equals_update);
    RUN_TEST(ei_ts_importers_through_an_index_follow_an_update);
    RUN_TEST(ei_ts_default_exports_follow_an_update);
    RUN_TEST(ei_js_require_of_an_index_follows_an_update);
    RUN_TEST(ei_ts_every_value_of_a_row_counts);
    RUN_TEST(ei_ts_field_types_follow_an_update_however_they_are_found);
    RUN_TEST(ei_ts_every_change_that_importers_see_counts);
    RUN_TEST(ei_py_every_change_that_importers_see_counts);
    RUN_TEST(ei_rust_every_change_that_importers_see_counts);
    RUN_TEST(ei_py_types_through_a_module_count_as_written);
    RUN_TEST(ei_py_edits_that_only_the_declared_text_shows);
    RUN_TEST(ei_py_edits_the_old_rule_passed_stay_body_edits);
    RUN_TEST(ei_py_rust_every_value_of_a_row_counts);
    RUN_TEST(ei_typescript_long_reexport_names_keep_whole_properties);

    /* ── RED REPRODUCTIONS — Rust (expected to FAIL until pipeline fixed) ── */
    RUN_TEST(ei_rust_mod_plus_use);
    RUN_TEST(ei_rust_use_crate_path);
    RUN_TEST(ei_rust_grouped_use);
    RUN_TEST(ei_rust_aliased_use);
    RUN_TEST(ei_rust_pub_re_export);
    RUN_TEST(ei_rust_struct_use);
    RUN_TEST(ei_rust_glob_use);
    RUN_TEST(ei_rust_trait_use);

    /* ── RED REPRODUCTIONS — Kotlin (expected to FAIL until pipeline fixed) ── */
    RUN_TEST(ei_kotlin_basic_class_import);
    RUN_TEST(ei_kotlin_toplevel_function_import);
    RUN_TEST(ei_kotlin_aliased_import);
    RUN_TEST(ei_kotlin_wildcard_import);
    RUN_TEST(ei_kotlin_multiple_imports);
    RUN_TEST(ei_kotlin_object_member_import);
    RUN_TEST(ei_kotlin_data_class_import);

    /* ── RED REPRODUCTIONS — Java (expected to FAIL until pipeline fixed) ── */
    RUN_TEST(ei_java_basic_class_import);
    RUN_TEST(ei_java_subpackage_import);
    RUN_TEST(ei_java_wildcard_import);
    RUN_TEST(ei_java_static_import);
    RUN_TEST(ei_java_multiple_imports);
    RUN_TEST(ei_java_interface_import);
    RUN_TEST(ei_java_static_wildcard_import);

    /* ── RED REPRODUCTIONS — C# (expected to FAIL until pipeline fixed) ── */
    RUN_TEST(ei_csharp_basic_using);
    RUN_TEST(ei_csharp_aliased_using);
    RUN_TEST(ei_csharp_using_static);
    RUN_TEST(ei_csharp_multiple_usings);
    RUN_TEST(ei_csharp_interface_using);
    RUN_TEST(ei_csharp_subnamespace_using);
    RUN_TEST(ei_csharp_file_scoped_namespace);

    /* ── RED REPRODUCTIONS — PHP (expected to FAIL until pipeline fixed) ── */
    RUN_TEST(ei_php_basic_use);
    RUN_TEST(ei_php_aliased_use);
    RUN_TEST(ei_php_grouped_use);
    RUN_TEST(ei_php_function_use);
    RUN_TEST(ei_php_const_use);
    RUN_TEST(ei_php_multiple_use_statements);
    RUN_TEST(ei_php_interface_use);
    RUN_TEST(ei_php_psr4_class_per_file_issue1186);
    RUN_TEST(ei_php_psr4_nested_subnamespace_issue1186);
    RUN_TEST(ei_php_psr4_multiple_roots_longest_prefix_issue1186);
    RUN_TEST(ei_php_psr4_use_function_not_class_mapped_issue1186);
    RUN_TEST(ei_php_psr4_missing_class_file_unresolved_issue1186);
    RUN_TEST(ei_php_vendor_use_same_name_no_edge_issue1186);
    RUN_TEST(ei_php_vendor_use_cross_language_no_edge_issue1186);
    RUN_TEST(ei_php_undeclared_namespace_no_composer_no_edge_issue1186);
    RUN_TEST(ei_php_extends_fully_qualified_and_alias_issue3124);
    RUN_TEST(ei_php_extends_fully_qualified_and_alias_parallel_issue3124);
    RUN_TEST(ei_php_declared_namespace_per_class_file_issue1186);
    RUN_TEST(ei_php_vendor_use_empty_namespace_map_issue1186);
    RUN_TEST(ei_php_global_use_keeps_php_candidate_issue1186);
    RUN_TEST(ei_php_declared_functions_and_alias_issue1186);
    RUN_TEST(ei_php_null_namespace_map_keeps_php_candidate_issue1186);
    RUN_TEST(ei_php_require_path_keeps_generic_resolution_issue1186);
    RUN_TEST(ei_php_vendor_types_never_bind_by_name_issue1186);
    RUN_TEST(ei_php_vendor_function_import_keeps_same_named_class_sites);
    RUN_TEST(ei_php_binding_snapshot_requires_current_complete_evidence);
    RUN_TEST(ei_php_binding_snapshot_groups_kinds_and_invalidates_failed_rebuild);
    RUN_TEST(ei_php_psr4_missing_class_leaves_type_evidence_unknown);
    RUN_TEST(ei_pkgmap_duplicate_package_name_prefers_root_manifest_in_any_worker_order);
    RUN_TEST(ei_pkgmap_one_manifest_keeps_its_candidate_order);
    RUN_TEST(ei_python_example_project_import_binds_its_own_package);
    RUN_TEST(ei_pkgmap_duplicate_package_name_at_equal_depth_is_settled_by_path);
}
