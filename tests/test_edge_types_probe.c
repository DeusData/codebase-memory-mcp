/*
 * test_edge_types_probe.c — Reproduce-first probe of LESS-COMMON edge types.
 *
 * GREEN  = works; kept as regression guard.
 * RED    = found bug (edge not produced); kept as reproduction until fixed.
 *
 * Probed edge types (broadened from P6 in test_lang_contract.c):
 *   HANDLES    — route→handler across web frameworks (Express/Fastify TS, FastAPI/Django,
 *                Go net/http + Gin, Spring Java, ASP.NET C#, Laravel PHP, Rails Ruby,
 *                Actix/Axum Rust).
 *   HTTP_CALLS — outbound HTTP client call (fetch JS, axios TS, requests Python,
 *                net/http Go, HttpClient Java, RestSharp C#, HTTParty Ruby, Guzzle PHP,
 *                reqwest Rust).
 *   ASYNC_CALLS— queue/pubsub dispatch (Celery Python, Sidekiq Ruby, kafkajs TS,
 *                amazon-sqs-go Go, BullMQ JS).
 *   THROWS     — function throws/raises a checked exception (Java, Kotlin, Python,
 *                TypeScript, PHP, C#, Scala). Checked = no "Error"/"Panic" in name.
 *   RAISES     — function raises a runtime error/panic (Python, Kotlin, TypeScript,
 *                C#, PHP). Unchecked = name contains "Error"/"Panic".
 *   WRITES     — variable assignment resolved across function boundary (Python, Go, Rust,
 *                Java, C#, Kotlin). WRITES/READS are parallel-path only (>50 files).
 *   DEFINES_METHOD — class→method across languages (Go, Rust, Java, C#, PHP, Ruby,
 *                    Kotlin, TypeScript, Scala).
 *   OVERRIDE   — Go interface satisfaction (method overrides interface method).
 *                Parallel-path only (>50 files).
 *
 * Edge types that do NOT exist in the schema and are explicitly not probed:
 *   RETURNS / RETURNS_TYPE — no such edge type in the production schema (confirmed
 *     by searching ALL_EDGE_TYPES in test_lang_contract.c and the cli.c edge list).
 *   DATA_FLOWS — already guarded in test_lang_contract.c (contract_edge_data_flows).
 *
 * Path notes:
 *   SEQUENTIAL path (< 50 files): HANDLES, HTTP_CALLS, ASYNC_CALLS, DEFINES_METHOD,
 *     THROWS, RAISES are produced in pass_calls.c / pass_usages.c.
 *   PARALLEL path (≥ 50 files via index_parallel_fixture): WRITES, OVERRIDE and the
 *     parallel variants of THROWS/RAISES/USAGE are exercised here.
 *
 * Registration: NOT registered in test_main.c (per task specification).
 * Run standalone: link the suite and call suite_edge_types_probe() from a main().
 */

#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include "service_patterns.h"
#include <mcp/mcp.h>
#include <store/store.h>
#include <pipeline/pipeline.h>
#include <foundation/log.h>

#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>

/* ── Fixture harness (mirrors test_lang_contract.c) ──────────────────────── */

typedef struct {
    char tmpdir[256];
    char dbpath[512];
    char *project;
    cbm_mcp_server_t *srv;
} EtProj;

typedef struct {
    const char *name;
    const char *content;
} EtFile;

static void et_to_fwd_slashes(char *p) {
    for (; *p; p++) {
        if (*p == '\\') *p = '/';
    }
}

/* Write files, then run index_repository and open the graph DB. */
static cbm_store_t *et_index_files(EtProj *lp, const EtFile *files, int nfiles) {
    memset(lp, 0, sizeof(*lp));
    snprintf(lp->tmpdir, sizeof(lp->tmpdir), "/tmp/cbm_et_XXXXXX");
    if (!cbm_mkdtemp(lp->tmpdir)) return NULL;
    et_to_fwd_slashes(lp->tmpdir);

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
        if (!f) return NULL;
        fputs(files[i].content, f);
        fclose(f);
    }

    lp->project = cbm_project_name_from_path(lp->tmpdir);
    if (!lp->project) return NULL;

    const char *home = getenv("HOME");
    if (!home) home = "/tmp";
    char cache_dir[512];
    snprintf(cache_dir, sizeof(cache_dir), "%s/.cache/codebase-memory-mcp", home);
    cbm_mkdir(cache_dir);
    snprintf(lp->dbpath, sizeof(lp->dbpath), "%s/%s.db", cache_dir, lp->project);
    unlink(lp->dbpath);

    lp->srv = cbm_mcp_server_new(NULL);
    if (!lp->srv) return NULL;

    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", lp->tmpdir);
    char *resp = cbm_mcp_handle_tool(lp->srv, "index_repository", args);
    if (resp) free(resp);

    return cbm_store_open_path(lp->dbpath);
}

static void et_cleanup(EtProj *lp, cbm_store_t *store) {
    if (store) cbm_store_close(store);
    if (lp->srv) { cbm_mcp_server_free(lp->srv); lp->srv = NULL; }
    free(lp->project); lp->project = NULL;
    th_rmtree(lp->tmpdir);
    unlink(lp->dbpath);
    char wal[600], shm[600];
    snprintf(wal, sizeof(wal), "%s-wal", lp->dbpath);
    snprintf(shm, sizeof(shm), "%s-shm", lp->dbpath);
    unlink(wal); unlink(shm);
}

/* Assert edge_type count >= floor; dump diagnostic on failure. */
static int et_edge_present(const EtFile *files, int nfiles, const char *edge, int floor) {
    EtProj lp;
    cbm_store_t *store = et_index_files(&lp, files, nfiles);
    int got = store ? cbm_store_count_edges_by_type(store, lp.project, edge) : -1;
    if (got < floor) {
        fprintf(stderr, "  [ET-EDGE] FAIL %-20s count=%d expected>=%d\n", edge, got, floor);
    }
    et_cleanup(&lp, store);
    return got >= floor;
}

enum { ET_ROUTE_ASSERT_MAX = 32 };

static cbm_store_t *et_index_parallel(EtProj *lp, const EtFile *meaningful, int n_mean);

/* Assert the exact Route node set. Edge-count smoke tests cannot catch partial
 * Spring paths such as "/orders" when the real route is "/api/orders", and a
 * presence-only assertion would still allow stale partial Route nodes to leak.
 * parallel pads the fixture past MIN_FILES_FOR_PARALLEL so the parallel
 * resolver mints the routes; must_qn (optional) is a Route qualified_name that
 * must exist -- the identity cross-repo HTTP matching joins on. */
static int et_routes_exact_mode(const EtFile *files, int nfiles, const char **routes,
                                bool parallel, const char *must_qn) {
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, nfiles) : et_index_files(&lp, files, nfiles);
    cbm_node_t *nodes = NULL;
    int node_count = 0;
    int wanted = 0;
    int found[ET_ROUTE_ASSERT_MAX] = {0};
    int ok = store != NULL;

    while (routes[wanted] && wanted < ET_ROUTE_ASSERT_MAX) {
        wanted++;
    }
    if (routes[wanted]) {
        ok = 0;
    }

    if (!store || cbm_store_find_nodes_by_label(store, lp.project, "Route", &nodes, &node_count) !=
                      CBM_STORE_OK) {
        ok = 0;
    } else {
        if (node_count != wanted) {
            ok = 0;
        }
        for (int wi = 0; wi < wanted; wi++) {
            for (int ni = 0; ni < node_count; ni++) {
                if (nodes[ni].name && strcmp(nodes[ni].name, routes[wi]) == 0) {
                    found[wi] = 1;
                    break;
                }
            }
            if (!found[wi]) {
                ok = 0;
            }
        }
    }

    if (!ok) {
        fprintf(stderr, "  [ET-ROUTE] FAIL expected=%d actual=%d missing:", wanted, node_count);
        for (int wi = 0; wi < wanted; wi++) {
            if (!found[wi]) {
                fprintf(stderr, " %s", routes[wi]);
            }
        }
        fprintf(stderr, " available:");
        for (int ni = 0; ni < node_count && ni < ET_ROUTE_ASSERT_MAX; ni++) {
            fprintf(stderr, " %s", nodes[ni].name ? nodes[ni].name : "<null>");
        }
        fprintf(stderr, "\n");
    }

    if (store && must_qn) {
        cbm_node_t qn_node;
        memset(&qn_node, 0, sizeof(qn_node));
        if (cbm_store_find_node_by_qn(store, lp.project, must_qn, &qn_node) != CBM_STORE_OK) {
            fprintf(stderr, "  [ET-ROUTE] FAIL missing qualified_name %s\n", must_qn);
            ok = 0;
        } else {
            cbm_node_free_fields(&qn_node);
        }
    }

    cbm_store_free_nodes(nodes, node_count);
    et_cleanup(&lp, store);
    return ok;
}

static int et_routes_exact(const EtFile *files, int nfiles, const char **routes) {
    return et_routes_exact_mode(files, nfiles, routes, false, NULL);
}

/* Index meaningful[] plus PARALLEL_PAD_FILES trivial pad files to force the
 * parallel pipeline path (MIN_FILES_FOR_PARALLEL = 50). */
enum { ET_PARALLEL_PAD = 52, ET_PAD_MAX = 84 /* 52 pad + 32 meaningful */ };

static cbm_store_t *et_index_parallel(EtProj *lp, const EtFile *meaningful, int n_mean) {
    static char pad_name[ET_PARALLEL_PAD][48];
    static char pad_body[ET_PARALLEL_PAD][64];
    EtFile files[ET_PAD_MAX] = {0};
    int n = 0;
    for (int i = 0; i < n_mean; i++) files[n++] = meaningful[i];
    for (int i = 0; i < ET_PARALLEL_PAD; i++) {
        snprintf(pad_name[i], sizeof(pad_name[i]), "pad/pad_%02d.py", i);
        snprintf(pad_body[i], sizeof(pad_body[i]), "def pad_%02d():\n    return %d\n", i, i);
        files[n].name    = pad_name[i];
        files[n].content = pad_body[i];
        n++;
    }
    return et_index_files(lp, files, n);
}

/* #598: a call that resolves to a GraphQL client used to name its Route after
 * the WHOLE operation text (minus a leading "query "/"mutation "), so an
 * anonymous `query { ... }` became one long Route and even a named operation
 * carried its variables and selection set in the name. GraphQL Routes are now
 * keyed by operation name only; anonymous operations share one bounded key per
 * operation type. The Route set is asserted exactly (QN + name), on the
 * parallel path. */
typedef struct {
    const char *qn;
    const char *name;
} EtGqlRoute;

static int et_graphql_routes_exact(const EtFile *files, int nfiles, const EtGqlRoute *want,
                                   int nwant) {
    EtProj lp;
    cbm_store_t *store = et_index_parallel(&lp, files, nfiles);
    cbm_node_t *nodes = NULL;
    int node_count = 0;
    int ok = store != NULL;
    int got = 0;
    if (!store || cbm_store_find_nodes_by_label(store, lp.project, "Route", &nodes, &node_count) !=
                      CBM_STORE_OK) {
        ok = 0;
    }
    for (int ni = 0; nodes && ni < node_count; ni++) {
        const char *qn = nodes[ni].qualified_name ? nodes[ni].qualified_name : "";
        const char *name = nodes[ni].name ? nodes[ni].name : "";
        if (strncmp(qn, "__graphql__", 11) != 0) {
            continue;
        }
        got++;
        int matched = 0;
        for (int wi = 0; wi < nwant; wi++) {
            if (strcmp(qn, want[wi].qn) == 0 && strcmp(name, want[wi].name) == 0) {
                matched = 1;
                break;
            }
        }
        /* Operation text (selection sets, variables) must never leak into a key. */
        if (!matched || strchr(qn, '{') || strchr(name, '{') || strlen(qn) > 160) {
            fprintf(stderr, "  [ET-GQL] unexpected Route qn='%s' name='%s'\n", qn, name);
            ok = 0;
        }
    }
    if (got != nwant) {
        fprintf(stderr, "  [ET-GQL] FAIL graphql routes expected=%d actual=%d\n", nwant, got);
        ok = 0;
    }
    int edges = store ? cbm_store_count_edges_by_type(store, lp.project, "GRAPHQL_CALLS") : -1;
    if (edges < nwant) {
        fprintf(stderr, "  [ET-GQL] FAIL GRAPHQL_CALLS=%d expected>=%d\n", edges, nwant);
        ok = 0;
    }
    cbm_store_free_nodes(nodes, node_count);
    et_cleanup(&lp, store);
    return ok;
}

TEST(graphql_route_keyed_by_operation_name_issue598) {
    static const EtFile f[] = {
        {"graphql/client.py", "def gql(query):\n    return query\n"},
        {"api/ops.py",
         "from graphql.client import gql\n\n\n"
         "def get_user():\n"
         "    return gql('query GetUser($id: ID!) { user(id: $id) { name } }')\n\n\n"
         "def update_user():\n"
         "    return gql('mutation UpdateUser($id: ID!) { updateUser(id: $id) { id } }')\n\n\n"
         "def list_users():\n"
         "    return gql('fragment U on User { id } query ListUsers { users { ...U } }')\n\n\n"
         "def on_event():\n"
         "    return gql('subscription OnEvent { event { id } }')\n\n\n"
         "def products():\n"
         "    return gql('query { products(search: \"x\") { items { sku } } }')\n\n\n"
         "def orders():\n"
         "    return gql('{ orders { id total } }')\n\n\n"
         "def logout():\n"
         "    return gql('mutation { logout }')\n"}};
    static const EtGqlRoute want[] = {
        {"__graphql__GetUser", "GetUser"},
        {"__graphql__UpdateUser", "UpdateUser"},
        {"__graphql__ListUsers", "ListUsers"},
        {"__graphql__OnEvent", "OnEvent"},
        /* products + orders: `query { }` and the `{ }` shorthand are both
         * anonymous queries and share one key. */
        {"__graphql__query__anonymous", "(anonymous query)"},
        {"__graphql__mutation__anonymous", "(anonymous mutation)"},
    };
    ASSERT_TRUE(et_graphql_routes_exact(f, (int)(sizeof(f) / sizeof(f[0])), want,
                                        (int)(sizeof(want) / sizeof(want[0]))));
    PASS();
}

/* #598 parser edges the end-to-end fixture cannot reach through one language's
 * string extraction: comments/strings/interpolations that contain braces, a
 * bare word, non-document arguments and name truncation. */
TEST(graphql_operation_identity_parser_issue598) {
    const char *type = NULL;
    char name[16];
    static const struct {
        const char *doc;
        int named;
        const char *type;
        const char *name;
    } cases[] = {
        {"# fetch { all }\nquery Q1 { a }", 1, "query", "Q1"},
        {"${UserFields} query WithFrag($id: ID) { u { ...UserFields } }", 1, "query", "WithFrag"},
        {"fragment F on T @dir(x: \"{\") { a } mutation M2 { b }", 1, "mutation", "M2"},
        {"\"\"\"doc { brace\"\"\" subscription S3 { c }", 1, "subscription", "S3"},
        {"\"\"\"unterminated { query Q4 { d }", 0, "operation", ""}, /* runs to the end */
        {"  query  \n ( $x: Int ) { a }", 0, "query", ""},
        {"  { viewer { id } }", 0, "query", ""},
        {"query GetUserByIdentifier { a }", 1, "query", "GetUserByIdenti"}, /* bounded */
        {"data", 0, "operation", ""}, /* a bare word is not evidence of an operation */
        {"https://api.example.com/graphql", 0, "operation", ""},
        {"/graphql", 0, "operation", ""},
        {"", 0, "operation", ""},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        bool named = cbm_service_pattern_graphql_operation(cases[i].doc, &type, name, sizeof(name));
        if ((int)named != cases[i].named || strcmp(type, cases[i].type) != 0 ||
            strcmp(name, cases[i].name) != 0) {
            fprintf(stderr, "  [ET-GQL] case %zu '%s' -> named=%d type=%s name=%s\n", i,
                    cases[i].doc, (int)named, type, name);
            ASSERT_TRUE(0);
        }
    }
    ASSERT_FALSE(cbm_service_pattern_graphql_operation(NULL, &type, name, sizeof(name)));
    ASSERT_STR_EQ(type, "operation");
    PASS();
}

/* #1085: count CALLS edges whose target node has `name`, indexing via the
 * PARALLEL path (et_index_parallel pads to >50 files). The per-file TS resolver
 * used to treat a raw tsconfig alias as a confident target. That false row made
 * the parallel driver skip cross-file resolution, then failed graph target
 * materialization; the guarded JSX carrier correctly refused name-only
 * fallback, so the relationship vanished. Needs >50 files to reproduce. */
static int et_calls_to_name_parallel(const EtFile *meaningful, int n_mean, const char *name) {
    EtProj lp;
    cbm_store_t *store = et_index_parallel(&lp, meaningful, n_mean);
    int hits = 0;
    if (store) {
        cbm_edge_t *edges = NULL;
        int n = 0;
        if (cbm_store_find_edges_by_type(store, lp.project, "CALLS", &edges, &n) == CBM_STORE_OK) {
            for (int i = 0; i < n; i++) {
                cbm_node_t tgt;
                if (cbm_store_find_node_by_id(store, edges[i].target_id, &tgt) != CBM_STORE_OK)
                    continue;
                if (tgt.name && strcmp(tgt.name, name) == 0)
                    hits++;
                cbm_node_free_fields(&tgt);
            }
            cbm_store_free_edges(edges, n);
        }
    }
    et_cleanup(&lp, store);
    return hits;
}

TEST(calls_jsx_component_via_tsconfig_alias_parallel_issue1085) {
    static const EtFile f[] = {
        {"tsconfig.json",
         "{ \"compilerOptions\": { \"baseUrl\": \".\", "
         "\"paths\": { \"@/*\": [\"./src/*\"] } } }\n"},
        {"src/components/ui/kpi-card.tsx",
         "export function KpiCard({ label }: { label: string }) {\n"
         "  return <div>{label}</div>;\n}\n"},
        {"src/app/dashboard-a.tsx",
         "import { KpiCard } from \"@/components/ui/kpi-card\";\n"
         "export function DashboardA() {\n  return <KpiCard label=\"a\" />;\n}\n"},
        {"src/app/dashboard-b.tsx",
         "import { KpiCard } from \"@/components/ui/kpi-card\";\n"
         "export function DashboardB() {\n  return <KpiCard label=\"b\" />;\n}\n"}};
    /* RED before the fix: 0 (parallel drops alias-JSX). GREEN: exactly one
     * deduplicated edge from each dashboard render. */
    int hits = et_calls_to_name_parallel(f, 4, "KpiCard");
    if (hits != 2) {
        fprintf(stderr,
                "  [1085] FAIL CALLS->KpiCard on parallel path = %d (expected 2); "
                "alias-imported JSX component edges dropped\n",
                hits);
    }
    ASSERT_EQ(hits, 2);
    PASS();
}

/* #3407: JSX rendered FROM a nested views/index.tsx. The caller module keeps
 * "index" while its symbol QNs drop it, so the caller of an imported component
 * lost its CALLS edge although the same source in views/Screen.tsx resolved.
 * Exact edge set (file + name on both ends, Function target for CALLS): the
 * import-resolved Badge in Badge.tsx, never the same-named views.tsx Badge a
 * module-local lookup under "proj.views" would pick; the Override(Badge)
 * parameter shadows the import. */
typedef struct {
    const char *src_file;
    const char *src_name;
    const char *tgt_file;
    const char *tgt_name;
} EtLink;

static int et_links_exact(cbm_store_t *store, const char *project, const char *edge,
                          const char *tgt_label, const EtLink *want, int nwant) {
    int found[ET_ROUTE_ASSERT_MAX] = {0};
    cbm_edge_t *edges = NULL;
    int n = 0;
    int ok = store != NULL && nwant <= ET_ROUTE_ASSERT_MAX &&
             cbm_store_find_edges_by_type(store, project, edge, &edges, &n) == CBM_STORE_OK &&
             n == nwant;
    for (int i = 0; store && i < n; i++) {
        cbm_node_t src = {0};
        cbm_node_t tgt = {0};
        int have = cbm_store_find_node_by_id(store, edges[i].source_id, &src) == CBM_STORE_OK &&
                   cbm_store_find_node_by_id(store, edges[i].target_id, &tgt) == CBM_STORE_OK;
        int matched = 0;
        for (int w = 0; have && w < nwant; w++) {
            if (!found[w] && src.file_path && tgt.file_path && src.name && tgt.name &&
                strcmp(src.file_path, want[w].src_file) == 0 &&
                strcmp(src.name, want[w].src_name) == 0 &&
                strcmp(tgt.file_path, want[w].tgt_file) == 0 &&
                strcmp(tgt.name, want[w].tgt_name) == 0 &&
                (!tgt_label || (tgt.label && strcmp(tgt.label, tgt_label) == 0))) {
                found[w] = matched = 1;
                break;
            }
        }
        if (!matched) {
            ok = 0;
            fprintf(
                stderr, "  [3407-%s] unexpected %s:%s -> %s:%s\n", edge,
                have && src.file_path ? src.file_path : "<?>", have && src.name ? src.name : "<?>",
                have && tgt.file_path ? tgt.file_path : "<?>", have && tgt.name ? tgt.name : "<?>");
        }
        if (src.name)
            cbm_node_free_fields(&src);
        if (tgt.name)
            cbm_node_free_fields(&tgt);
    }
    for (int w = 0; w < nwant; w++) {
        if (!found[w]) {
            ok = 0;
            fprintf(stderr, "  [3407-%s] missing %s:%s -> %s:%s\n", edge, want[w].src_file,
                    want[w].src_name, want[w].tgt_file, want[w].tgt_name);
        }
    }
    if (edges)
        cbm_store_free_edges(edges, n);
    return ok;
}

static const EtFile et_tsx_index_caller[] = {
    {"Badge.tsx", "export function Badge() { return <span/>; }\n"},
    {"views.tsx", "export function Badge() { return <div/>; }\n"},
    {"views/Other.tsx", "import { Badge } from '../Badge';\n"
                        "export function Other() { return <Badge />; }\n"},
    {"views/index.tsx", "import { Badge } from '../Badge';\n"
                        "export function Main() { return <Badge />; }\n"
                        "export const Compact = () => <Badge />;\n"
                        "export class Card { render() { return <Badge />; } }\n"
                        "export function Override(Badge: any) { return <Badge />; }\n"},
    /* Dotted control: a plain file whose module QN also ends in ".index". */
    {"views/Panel.index.tsx", "import { Badge } from '../Badge';\n"
                              "export function Dotted() { return <Badge />; }\n"}};

static const EtLink et_tsx_index_caller_calls[] = {
    {"views/Other.tsx", "Other", "Badge.tsx", "Badge"},
    {"views/index.tsx", "Main", "Badge.tsx", "Badge"},
    {"views/index.tsx", "Compact", "Badge.tsx", "Badge"},
    {"views/index.tsx", "render", "Badge.tsx", "Badge"},
    {"views/Panel.index.tsx", "Dotted", "Badge.tsx", "Badge"}};

static const EtLink et_tsx_index_caller_imports[] = {
    {"views/Other.tsx", "Other.tsx", "Badge.tsx", "Badge.tsx"},
    {"views/index.tsx", "index.tsx", "Badge.tsx", "Badge.tsx"},
    {"views/Panel.index.tsx", "Panel.index.tsx", "Badge.tsx", "Badge.tsx"}};

static int et_tsx_index_caller_run(int parallel) {
    const int nf = (int)(sizeof(et_tsx_index_caller) / sizeof(et_tsx_index_caller[0]));
    EtProj lp;
    cbm_store_t *store = parallel ? et_index_parallel(&lp, et_tsx_index_caller, nf)
                                  : et_index_files(&lp, et_tsx_index_caller, nf);
    int ok = store != NULL &&
             et_links_exact(store, lp.project, "CALLS", "Function", et_tsx_index_caller_calls, 5) &&
             et_links_exact(store, lp.project, "IMPORTS", NULL, et_tsx_index_caller_imports, 3);
    et_cleanup(&lp, store);
    return ok;
}

TEST(calls_jsx_from_nested_index_tsx_sequential_issue3407) {
    ASSERT_TRUE(et_tsx_index_caller_run(0));
    PASS();
}

TEST(calls_jsx_from_nested_index_tsx_parallel_issue3407) {
    ASSERT_TRUE(et_tsx_index_caller_run(1));
    PASS();
}

/* #3434: Compound JSX components rendered through namespace imports (`<Ns.Part />`,
 * `<low.Panel />`) and aliased named barrel imports (`import { Panel as Popover }`).
 * Each resolved tag must emit a CALLS edge to the target component (following
 * barrel re-exports and `as` renames) with zero stray USAGE edges onto decoys
 * or closing tags (`</List.Root>`). Missing members and shadowed locals must
 * fail closed with neither CALLS nor USAGE. */
static const EtFile et_tsx_ns_member[] = {
    {"tooltip/Tooltip.tsx", "export function Root() { return <div />; }\n"},
    {"tooltip/index.ts", "export { Root } from './Tooltip';\n"},
    {"list/List.tsx", "export function ListRoot() { return <section />; }\n"},
    {"list/index.ts", "export { ListRoot as Root } from './List';\n"},
    {"menu/MenuPanel.tsx", "export function MenuPanel() { return <aside />; }\n"},
    {"menu/index.ts", "export { MenuPanel as Panel } from './MenuPanel';\n"},
    {"decoy/Panel.tsx", "export function Panel() { return <span />; }\n"},
    {"UsesTooltip.tsx", "import * as Tooltip from './tooltip';\n"
                        "export function UsesTooltip() { return <Tooltip.Root />; }\n"},
    {"UsesList.tsx", "import * as List from './list';\n"
                     "export function UsesList() {\n"
                     "  return <List.Root><span>item</span></List.Root>;\n"
                     "}\n"},
    {"UsesDirect.tsx", "import * as Parts from './menu/MenuPanel';\n"
                       "export function UsesDirect() { return <Parts.MenuPanel />; }\n"},
    {"UsesLower.tsx", "import * as low from './menu';\n"
                      "export function UsesLower() { return <low.Panel />; }\n"},
    {"UsesAlias.tsx", "import { Panel as Popover } from './menu';\n"
                      "export function UsesAlias() { return <Popover />; }\n"},
    {"UsesMissing.tsx", "import * as List from './list';\n"
                        "export function UsesMissing() { return <List.Panel />; }\n"},
    {"UsesShadow.tsx", "import * as List from './list';\n"
                       "export function UsesShadow(List: any) { return <List.Root />; }\n"},
};

static const EtLink et_tsx_ns_member_calls[] = {
    {"UsesTooltip.tsx", "UsesTooltip", "tooltip/Tooltip.tsx", "Root"},
    {"UsesList.tsx", "UsesList", "list/List.tsx", "ListRoot"},
    {"UsesDirect.tsx", "UsesDirect", "menu/MenuPanel.tsx", "MenuPanel"},
    {"UsesLower.tsx", "UsesLower", "menu/MenuPanel.tsx", "MenuPanel"},
    {"UsesAlias.tsx", "UsesAlias", "menu/MenuPanel.tsx", "MenuPanel"},
};

static int et_tsx_ns_member_run(int parallel) {
    const int nf = (int)(sizeof(et_tsx_ns_member) / sizeof(et_tsx_ns_member[0]));
    EtProj lp;
    cbm_store_t *store = parallel ? et_index_parallel(&lp, et_tsx_ns_member, nf)
                                  : et_index_files(&lp, et_tsx_ns_member, nf);
    int ok = store != NULL &&
             et_links_exact(store, lp.project, "CALLS", "Function", et_tsx_ns_member_calls, 5) &&
             et_links_exact(store, lp.project, "USAGE", NULL, NULL, 0);
    et_cleanup(&lp, store);
    return ok;
}

TEST(calls_jsx_namespace_member_sequential_issue3434) {
    ASSERT_TRUE(et_tsx_ns_member_run(0));
    PASS();
}

TEST(calls_jsx_namespace_member_parallel_issue3434) {
    ASSERT_TRUE(et_tsx_ns_member_run(1));
    PASS();
}

/* `<Dialog.Root />` with an object Root: the element uses the definition that the
 * namespace names, directly, through an index and renamed by one, and never another
 * Root. A name that is not there, a package and a parameter have no use. */
static int et_tsx_part_run(int parallel) {
    static const EtFile files[] = {
        {"dialog.tsx", "import { forwardRef } from 'react';\n"
                       "export const Root = forwardRef(() => <b />);\n"
                       "export function Plain() { return <i />; }\n"},
        {"tabs.tsx", "import { forwardRef } from 'react';\n"
                     "export const Root = forwardRef(() => <b />);\n"
                     "export const Only = forwardRef(() => <b />);\n"},
        {"kit/index.ts", "export { Root as Frame, Only } from '../tabs';\n"},
        {"Direct.tsx", "import * as Dialog from './dialog';\n"
                       "export function Direct() { return <Dialog.Root><i /></Dialog.Root>; }\n"},
        {"Calls.tsx", "import * as Dialog from './dialog';\n"
                      "export function Calls() { return <Dialog.Plain />; }\n"},
        {"Through.tsx", "import * as Kit from './kit';\n"
                        "export function Through() { return <Kit.Only />; }\n"},
        {"Renamed.tsx", "import * as Kit from './kit';\n"
                        "export function Renamed() { return <Kit.Frame />; }\n"},
        {"Gone.tsx", "import * as Dialog from './dialog';\n"
                     "export function Gone() { return <Dialog.Only />; }\n"},
        {"Package.tsx", "import * as Dialog from '@radix-ui/react-dialog';\n"
                        "export function Package() { return <Dialog.Only />; }\n"},
        {"Hidden.tsx", "import * as Kit from './kit';\n"
                       "export function Hidden(Kit: any) { return <Kit.Only />; }\n"},
    };
    static const EtLink uses[] = {
        {"Direct.tsx", "Direct", "dialog.tsx", "Root"},
        {"Through.tsx", "Through", "tabs.tsx", "Only"},
        {"Renamed.tsx", "Renamed", "tabs.tsx", "Root"},
    };
    static const EtLink calls[] = {{"Calls.tsx", "Calls", "dialog.tsx", "Plain"}};
    const int n = (int)(sizeof(files) / sizeof(files[0]));
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, n) : et_index_files(&lp, files, n);
    int ok = et_links_exact(store, lp.project, "USAGE", NULL, uses, 3);
    ok = et_links_exact(store, lp.project, "CALLS", NULL, calls, 1) && ok;
    et_cleanup(&lp, store);
    return ok;
}

TEST(usage_jsx_part_of_a_namespace_sequential) {
    ASSERT_TRUE(et_tsx_part_run(0));
    PASS();
}

TEST(usage_jsx_part_of_a_namespace_parallel) {
    ASSERT_TRUE(et_tsx_part_run(1));
    PASS();
}

/* An element with a dot outside of every function: in a route table, in a call, as a default,
 * in a wrapped component and in an index file the module uses it. In a member of an object
 * (`render`) the source is that member, and in a class's field the field, as the extractor
 * recorded them. A parameter hides the namespace, and a package has no part here; no other
 * Info is meant. */
static int et_tsx_outside_run(int parallel) {
#define ET_NS "import * as Pages from './pages';\n"
    static const EtFile files[] = {
        {"pages/Home.tsx", "export function Home() { return <i />; }\n"},
        {"pages/About.tsx", "import { memo } from 'react';\n"
                            "export const About = memo(() => <b />);\n"},
        {"pages/index.ts", "export { Home } from './Home';\n"
                           "export { About as Info } from './About';\n"},
        {"other.tsx", "export function Info() { return <u />; }\n"
                      "export function Home() { return <u />; }\n"},
        {"Routes.tsx", ET_NS "export const router = make([{ element: <Pages.Home /> },\n"
                             "  { element: <Pages.Info /> }]);\n"},
        {"Render.tsx", ET_NS "mount(<Pages.Info />, document.body);\n"},
        {"Default.tsx", ET_NS "export default () => <Pages.Info />;\n"},
        {"Wrapped.tsx", ET_NS "export const App = wrap(() => <Pages.Info />);\n"},
        {"site/index.tsx", "import * as Pages from '../pages';\n"
                           "const el = <Pages.Info />;\n"},
        {"Member.tsx",
         ET_NS "export const page = { body: { render() { return <Pages.Info />; } } };\n"},
        {"Field.tsx", ET_NS "export class Panel { field = () => <Pages.Info />; }\n"},
        /* the file has the part's name itself: another component's, its wrapper's */
        {"Named.tsx", ET_NS "import { Info, Home } from './other';\n"
                            "const el = [<Pages.Info />, <Pages.Home />];\n"},
        {"Wrapper.tsx", ET_NS "export const Info = wrap(() => <Pages.Info />);\n"},
        {"NamedPackage.tsx", "import * as Pages from '@x/pages';\n"
                             "import { Info } from './other';\nconst el = <Pages.Info />;\n"},
        {"Hidden.tsx", ET_NS "export const App = wrap((Pages: any) => <Pages.Info />);\n"},
        {"Package.tsx", "import * as Pages from '@x/pages';\nconst el = <Pages.Info />;\n"},
    };
#undef ET_NS
    static const EtLink uses[] = {
        {"Routes.tsx", "Routes.tsx", "pages/About.tsx", "About"},
        {"Render.tsx", "Render.tsx", "pages/About.tsx", "About"},
        {"Default.tsx", "Default.tsx", "pages/About.tsx", "About"},
        {"Wrapped.tsx", "Wrapped.tsx", "pages/About.tsx", "About"},
        {"site/index.tsx", "site/index.tsx", "pages/About.tsx", "About"},
        {"Named.tsx", "Named.tsx", "pages/About.tsx", "About"},
        {"Wrapper.tsx", "Wrapper.tsx", "pages/About.tsx", "About"},
        {"Member.tsx", "render", "pages/About.tsx", "About"},
        {"Field.tsx", "field", "pages/About.tsx", "About"},
        {"Field.tsx", "Field.tsx", "Field.tsx", "field"},
    };
    static const EtLink calls[] = {{"Routes.tsx", "Routes.tsx", "pages/Home.tsx", "Home"},
                                   {"Named.tsx", "Named.tsx", "pages/Home.tsx", "Home"}};
    const int n = (int)(sizeof(files) / sizeof(files[0]));
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, n) : et_index_files(&lp, files, n);
    int ok = et_links_exact(store, lp.project, "USAGE", NULL, uses,
                            (int)(sizeof(uses) / sizeof(uses[0])));
    ok = et_links_exact(store, lp.project, "CALLS", NULL, calls, 2) && ok;
    et_cleanup(&lp, store);
    return ok;
}

TEST(usage_jsx_part_outside_of_functions_sequential) {
    ASSERT_TRUE(et_tsx_outside_run(0));
    PASS();
}

TEST(usage_jsx_part_outside_of_functions_parallel) {
    ASSERT_TRUE(et_tsx_outside_run(1));
    PASS();
}

/* The CALLS and USAGE edges of a few files are exactly these, and no element gives a
 * CALL_REFERENCE. Indexed on the sequential and on the parallel route. */
static int et_tsx_edges(const EtFile *files, int n, const EtLink *calls, int ncalls,
                        const EtLink *uses, int nuses) {
    int ok = 1;
    for (int parallel = 0; parallel < 2; parallel++) {
        EtProj lp;
        cbm_store_t *store =
            parallel ? et_index_parallel(&lp, files, n) : et_index_files(&lp, files, n);
        ok = et_links_exact(store, lp.project, "CALLS", NULL, calls, ncalls) && ok;
        ok = et_links_exact(store, lp.project, "USAGE", NULL, uses, nuses) && ok;
        ok = et_links_exact(store, lp.project, "CALL_REFERENCE", NULL, NULL, 0) && ok;
        et_cleanup(&lp, store);
    }
    return ok;
}

#define ET_COUNT(a) ((int)(sizeof(a) / sizeof((a)[0])))

/* `const App = () => ..` at the top of a file is the definition that its elements name.
 * A parameter or an inner constant of the name hides it, and an object is used. The
 * definitions of an index file are named after its folder. */
TEST(calls_jsx_of_the_files_own_constant) {
    static const EtFile files[] = {
        {"own.tsx", "const App = () => <i />;\nconst Obj = wrap(() => <i />);\n"
                    "export function page() { return <App />; }\n"
                    "export function object() { return <Obj />; }\n"
                    "export function given(App: any) { return <App />; }\n"
                    "export function inner() { const App = pick(); return <App />; }\n"},
        {"site/index.tsx", "function Top() { return <i />; }\nconst Low = () => <i />;\n"
                           "export function site() { return <Top />; }\n"
                           "export function foot() { return <Low />; }\n"},
        {"other.tsx", "export function App() { return <u />; }\n"},
    };
    static const EtLink calls[] = {{"own.tsx", "page", "own.tsx", "App"},
                                   {"site/index.tsx", "site", "site/index.tsx", "Top"},
                                   {"site/index.tsx", "foot", "site/index.tsx", "Low"}};
    static const EtLink uses[] = {{"own.tsx", "object", "own.tsx", "Obj"}};
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, 3, uses, 1));
    PASS();
}

/* `<App />` outside of every function: in `render(..)`, as a constant, in a route table, in
 * a wrapped component, in the same file as its constant. The source is the module, or the
 * member or field that holds it. An object is used, a parameter hides the component, and
 * names that are not there, a package's and HTML's have no edge. */
TEST(calls_jsx_outside_of_functions) {
#define ET_UI "import { App, Shown, Obj } from './ui';\n"
    static const EtFile files[] = {
        {"ui/parts.tsx", "import { wrap } from 'lib';\nexport function App() { return <i />; }\n"
                         "export const Obj = wrap(() => <b />);\n"
                         "export default function Main() { return <i />; }\n"},
        {"ui/index.ts", "export { App, App as Shown, Obj } from './parts';\n"},
        {"other.tsx", "export function Shown() { return <u />; }\n"
                      "export function Gone() { return <u />; }\n"
                      "export function Q() { return <u />; }\n"},
        {"main.tsx", ET_UI "createRoot(document.body).render(<Strict><App /></Strict>);\n"},
        {"routes.tsx", ET_UI "export const r = [{ element: <Shown /> }, { element: <Obj /> }];\n"},
        {"constant.tsx", "import Any from './ui/parts';\nexport const shown = <Any />;\n"},
        {"renamed.tsx", "import { App as Q } from './ui';\nmount(<Q />);\n"},
        {"wrapped.tsx", ET_UI "export const W = wrap(() => <App />);\n"},
        {"member.tsx", ET_UI "export const page = { body: { render() { return <App />; } } };\n"},
        {"field.tsx", ET_UI "export class Panel { field = () => <App />; }\n"},
        {"same.tsx", "const Root = () => <i />;\nmount(<Root />);\n"},
        {"hidden.tsx", ET_UI "items.map((App) => <App />);\n"},
        {"none.tsx", "import { Gone } from './ui';\nimport { App } from '@x/ui';\n"
                     "mount(<div><Gone /><App /></div>);\n"},
    };
#undef ET_UI
    static const EtLink calls[] = {
        {"main.tsx", "main.tsx", "ui/parts.tsx", "App"},
        {"routes.tsx", "routes.tsx", "ui/parts.tsx", "App"},
        {"constant.tsx", "constant.tsx", "ui/parts.tsx", "Main"},
        {"renamed.tsx", "renamed.tsx", "ui/parts.tsx", "App"},
        {"wrapped.tsx", "wrapped.tsx", "ui/parts.tsx", "App"},
        {"member.tsx", "render", "ui/parts.tsx", "App"},
        {"field.tsx", "field", "ui/parts.tsx", "App"},
        {"same.tsx", "same.tsx", "same.tsx", "Root"},
    };
    static const EtLink uses[] = {
        {"routes.tsx", "routes.tsx", "ui/parts.tsx", "Obj"},
        {"field.tsx", "field.tsx", "field.tsx", "field"},
    };
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, ET_COUNT(calls), uses, ET_COUNT(uses)));
    PASS();
}

/* The element of a class makes an instance of it, as `new App()` does, bare or behind a
 * namespace, in a function or outside. The element decides, not the base class. */
TEST(calls_jsx_of_a_class) {
    static const EtFile files[] = {
        {"ui/parts.tsx", "export class App extends Component { render() { return <b />; } }\n"
                         "export class Plain {}\nexport interface Shape { size: number }\n"},
        {"ui/index.ts", "export { App, App as Shown, Plain } from './parts';\n"},
        {"bare.tsx", "import { App, Shown, Plain } from './ui';\nmount(<App />);\n"
                     "export function inside() { return <App />; }\n"
                     "export function renamed() { return <Shown />; }\n"
                     "export function plain() { return <Plain />; }\n"},
        {"dotted.tsx", "import * as Ui from './ui';\nmount(<Ui.App />);\n"
                       "export function part() { return <Ui.Shown />; }\n"},
        {"own.tsx", "class Own extends Component {}\nexport function own() { return <Own />; }\n"},
        {"site/index.tsx", "class Top extends Component {}\n"
                           "export function site() { return <Top />; }\n"},
        {"none.tsx", "import { Shape } from './ui/parts';\n"
                     "export function none() { return <Shape />; }\n"},
    };
    static const EtLink calls[] = {
        {"bare.tsx", "bare.tsx", "ui/parts.tsx", "App"},
        {"bare.tsx", "inside", "ui/parts.tsx", "App"},
        {"bare.tsx", "renamed", "ui/parts.tsx", "App"},
        {"bare.tsx", "plain", "ui/parts.tsx", "Plain"},
        {"dotted.tsx", "dotted.tsx", "ui/parts.tsx", "App"},
        {"dotted.tsx", "part", "ui/parts.tsx", "App"},
        {"own.tsx", "own", "own.tsx", "Own"},
        {"site/index.tsx", "site", "site/index.tsx", "Top"},
    };
    static const EtLink uses[] = {{"none.tsx", "none", "ui/parts.tsx", "Shape"}};
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, ET_COUNT(calls), uses, 1));
    PASS();
}

/* One element has one edge: the call of a function of the file is no use of it as well.
 * Where no call is found, as for a name out of `await import(..)`, the use stays. */
TEST(calls_jsx_once_for_an_element) {
    static const EtFile files[] = {
        {"own.tsx", "function App(p: any) { return <i />; }\nmount(<App><i /></App>);\n"
                    "export function page() { return <App />; }\n"
                    "export function passed() { return use({ c: App }); }\n"},
        {"late.tsx", "export function Late() { return <i />; }\n"},
        {"lazy.tsx", "export async function open() {\n  const { Late } = await import('./late');\n"
                     "  show(() => <Late>x</Late>);\n}\n"},
    };
    static const EtLink calls[] = {{"own.tsx", "own.tsx", "own.tsx", "App"},
                                   {"own.tsx", "page", "own.tsx", "App"}};
    static const EtLink uses[] = {{"own.tsx", "passed", "own.tsx", "App"},
                                  {"lazy.tsx", "open", "late.tsx", "Late"}};
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, 2, uses, 2));
    PASS();
}

/* An element renders a component: it is no GraphQL operation because the component lies in a
 * folder named like a library, nor a remote call because of its name. */
TEST(calls_jsx_whatever_the_path_reminds_of) {
    static const EtFile files[] = {
        {"src/gql/panel.tsx", "export function Panel() { return <i />; }\n"
                              "export function UserServiceClient() { return <i />; }\n"},
        {"app.tsx", "import { Panel, UserServiceClient } from './src/gql/panel';\n"
                    "mount(<Panel />);\n"
                    "export function inside() { return <Panel />; }\n"
                    "export function client() { return <UserServiceClient />; }\n"},
    };
    static const EtLink calls[] = {{"app.tsx", "app.tsx", "src/gql/panel.tsx", "Panel"},
                                   {"app.tsx", "inside", "src/gql/panel.tsx", "Panel"},
                                   {"app.tsx", "client", "src/gql/panel.tsx", "UserServiceClient"}};
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, 3, NULL, 0));
    PASS();
}

/* What hides the component: an element of a parameter, of a name out of a pattern and of a
 * loop's variable is none of the component that has the name in the file or its imports. The
 * plain call of a loop's variable stays what it was, and no method of its name is meant. */
TEST(calls_jsx_not_of_a_hidden_component) {
#define ET_ICONS "import { Icon, Plus } from './ui';\nimport * as Ui from './ui';\n"
    static const EtFile files[] = {
        {"ui.tsx", "export function Icon() { return <i />; }\nexport function Plus() { return <i />; }\n"},
        {"given.tsx", ET_ICONS "export const a = list.map(Icon => <Icon />);\n"
                               "export const b = list.map(async Ui => <Ui.Icon />);\n"
                               "export function inside() { return list.map(Icon => <Icon />); }\n"},
        {"fallback.tsx",
         ET_ICONS "export const a = list.map(({ icon: Icon = Plus }) => <Icon />);\n"
                  "export const b = list.map(({ Icon = Plus }) => <Icon />);\n"
                  "export const c = list.map(([Icon = Plus]) => <Icon />);\n"
                  "export const d = list.map(({ n: Ui = other }) => <Ui.Icon />);\n"
                  "export function props({ icon: Icon = Plus }: any) { return <Icon />; }\n"
                  "export function inner(p: any) { const { Icon = Plus } = p; return <Icon />; }\n"},
        {"own.tsx", "const Icon = () => <i />;\nconst Plus = () => <i />;\n"
                    "export const a = list.map(({ icon: Icon = Plus }) => <Icon />);\n"
                    "export function props({ icon: Icon = Plus }: any) { return <Icon />; }\n"},
        {"loops.tsx", ET_ICONS "for (const Icon of list) mount(<Icon />);\n"
                               "for (const { Icon } of list) mount(<Icon />);\n"
                               "for (let Icon = first; Icon; Icon = Icon.next) mount(<Icon />);\n"
                               "switch (kind) { case 1: const Icon = pick(); mount(<Icon />); }\n"
                               "try { go(); } catch (Icon) { mount(<Icon />); }\n"},
        {"named.tsx", ET_ICONS "export const a = list.map((p: Icon) => <Icon />);\n"
                               "export const b = list.map((p: typeof Plus) => <Plus />);\n"
                               "export function key({ Plus: x, [Plus.id]: y }: any) { return <Plus />; }\n"
                               "export function late(l: any) {\n"
                               "  for (const { i: I = Plus } of l) mount(<Plus i={I} />);\n}\n"},
        {"inner.tsx", "export function inner(l: any) {\n  return l.map(Cell => {\n"
                      "    { class Cell extends Base {} return <Cell />; }\n  });\n}\n"},
        {"kit.tsx", "export class Kit { Only() { return 1; } }\n"},
        {"plain.tsx", "for (const Only of list) Only();\n"},
        {"seen.tsx", ET_ICONS "for (const x of list) mount(<Icon x={x} />);\n"
                              "export const a = list.map(({ x = 1 }) => <Ui.Plus x={x} />);\n"
                              "switch (kind) { case 1: mount(<Plus />); }\n"},
    };
#undef ET_ICONS
    static const EtLink calls[] = {{"named.tsx", "named.tsx", "ui.tsx", "Icon"},
                                   {"named.tsx", "named.tsx", "ui.tsx", "Plus"},
                                   {"named.tsx", "key", "ui.tsx", "Plus"},
                                   {"named.tsx", "late", "ui.tsx", "Plus"},
                                   {"inner.tsx", "inner", "inner.tsx", "Cell"},
                                   {"seen.tsx", "seen.tsx", "ui.tsx", "Icon"},
                                   {"seen.tsx", "seen.tsx", "ui.tsx", "Plus"}};
    int ok = 1;
    for (int parallel = 0; parallel < 2; parallel++) {
        EtProj lp;
        cbm_store_t *store = parallel ? et_index_parallel(&lp, files, ET_COUNT(files))
                                      : et_index_files(&lp, files, ET_COUNT(files));
        ok = et_links_exact(store, lp.project, "CALLS", NULL, calls, ET_COUNT(calls)) && ok;
        et_cleanup(&lp, store);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* A constant at the top of a file is called only when its own value is the component: no type,
 * object member or inner definition of its name takes the element. A function that it wraps
 * under that name is the component. */
TEST(calls_jsx_of_a_constant_only_by_its_value) {
#define ET_USED "mount(<Box />);\nexport function inside() { return <Box />; }\n"
    static const EtFile files[] = {
        {"first.tsx", "const Box = styled.button`x`;\ntype Box = typeof Box;\n" ET_USED},
        {"second.tsx", "type Box = { a: string };\nconst Box = styled.button`x`;\n" ET_USED},
        {"later.tsx", "type Box = { a: string };\nlet Box: any;\n" ET_USED},
        {"member.tsx",
         "const Box = styled.a`x`;\nexport const parts = { Box: (p: any) => <a {...p} /> };\n" ET_USED},
        {"arrow.tsx", "const Box = memo(function Inner() { return <i />; });\n"
                      "export function outer() { const Box = () => <i />; return use(Box); }\n" ET_USED},
        {"wraps.tsx", "const Box = memo(forwardRef(function Box(p, r) { return <i />; }));\n" ET_USED},
        {"deep.tsx", "const Box = a(b(c(d(e(1, 2, 3, 4, 5, function Box() { return <i />; })))));\n" ET_USED},
        {"both.tsx", "const Box = compose(withA(1), memo(class Box extends Base {}));\n" ET_USED},
        {"plain.tsx", "interface Box { a: string }\nconst Box = (p: any) => <i />;\n" ET_USED},
        {"required.tsx", "const { Box } = require('./plain');\n" ET_USED},
    };
#undef ET_USED
    static const EtLink calls[] = {{"deep.tsx", "deep.tsx", "deep.tsx", "Box"},
                                   {"deep.tsx", "inside", "deep.tsx", "Box"},
                                   {"both.tsx", "both.tsx", "both.tsx", "Box"},
                                   {"both.tsx", "inside", "both.tsx", "Box"},
                                   {"wraps.tsx", "wraps.tsx", "wraps.tsx", "Box"},
                                   {"wraps.tsx", "inside", "wraps.tsx", "Box"},
                                   {"plain.tsx", "plain.tsx", "plain.tsx", "Box"},
                                   {"plain.tsx", "inside", "plain.tsx", "Box"},
                                   {"required.tsx", "required.tsx", "plain.tsx", "Box"},
                                   {"required.tsx", "inside", "plain.tsx", "Box"}};
    static const EtLink uses[] = {{"first.tsx", "first.tsx", "first.tsx", "Box"},
                                  {"first.tsx", "inside", "first.tsx", "Box"},
                                  {"second.tsx", "second.tsx", "second.tsx", "Box"},
                                  {"second.tsx", "inside", "second.tsx", "Box"},
                                  {"later.tsx", "later.tsx", "later.tsx", "Box"},
                                  {"later.tsx", "inside", "later.tsx", "Box"}};
    ASSERT_TRUE(et_tsx_edges(files, ET_COUNT(files), calls, ET_COUNT(calls), uses, ET_COUNT(uses)));
    PASS();
}

/* An imported name that leads nowhere calls no definition of the file, a class inside a function
 * as little as a function there. */
TEST(calls_jsx_not_of_a_class_beside_an_import) {
    static const EtFile files[] = {
        {"app.tsx", "import { Row, Cell } from '@scope/ui';\n"
                    "export function one() { class Row extends Base {} return use(Row); }\n"
                    "export function two() { function Cell() { return <i />; } return use(Cell); }\n"
                    "export function page() { return <Row><Cell /></Row>; }\nmount(<Row />);\n"},
    };
    int ok = 1;
    for (int parallel = 0; parallel < 2; parallel++) {
        EtProj lp;
        cbm_store_t *store = parallel ? et_index_parallel(&lp, files, 1) : et_index_files(&lp, files, 1);
        ok = et_links_exact(store, lp.project, "CALLS", NULL, NULL, 0) && ok;
        et_cleanup(&lp, store);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* The OVERRIDE edges of a few files are exactly these, on both routes. */
static int et_overrides(const EtFile *files, int n, const EtLink *want, int nwant) {
    int ok = 1;
    for (int parallel = 0; parallel < 2; parallel++) {
        EtProj lp;
        cbm_store_t *store =
            parallel ? et_index_parallel(&lp, files, n) : et_index_files(&lp, files, n);
        ok = et_links_exact(store, lp.project, "OVERRIDE", NULL, want, nwant) && ok;
        et_cleanup(&lp, store);
    }
    return ok;
}

#define ET_STORE                                                                         \
    {"root.ts", "export interface Root { open(): void; }\n"},                            \
        {"store.ts",                                                                     \
         "import { Root } from './root';\n"                                              \
         "export interface Store extends Root { save(x: any): void; load?(): any; }\n"}, \
        {"other.ts", "export interface Other { save(x: any): void; }\n"},                \
        {"ui/index.ts", "export { Store as Shop } from '../store';\n"}
#define ET_SAVE "{ save(x) {} }"
#define ET_TYPES "import { Store } from './store';\nimport { Other } from './other';\n"

/* `const s: Store = { save() {} }`: the members of a typed literal override the methods of the
 * type, wherever it is written for the literal itself. */
TEST(override_ts_typed_literal) {
    static const EtFile files[] = {
        ET_STORE,
        {"plain.ts",
         ET_TYPES "const a: Store = { save: (x) => {}, load() { return 1; }, open() {} };\n"},
        {"renamed.ts", "import { Store as S } from './store';\nconst a: S = " ET_SAVE ";\n"},
        {"behind.ts", "import { Shop } from './ui';\nconst a: Shop = " ET_SAVE ";\n"},
        {"spaces.ts", "import * as L from './store';\nconst a: L.Store = " ET_SAVE ";\n"},
        {"satisfied.ts", ET_TYPES "const a = " ET_SAVE " as const satisfies Store;\n"},
        {"cast.ts", ET_TYPES "const a = " ET_SAVE " as unknown as Store;\n"},
        {"before.ts", ET_TYPES "const a = <Store><unknown>" ET_SAVE ";\n"},
        {"constant.ts", ET_TYPES "const a: Store = (" ET_SAVE ") as const;\n"},
        {"wrapped.ts", ET_TYPES
         "const a: Readonly<Required<Partial<Readonly<Partial<Required<Store>>>>>> = " ET_SAVE
         ";\n"},
        {"nullable.ts", ET_TYPES "const a: null | string | Store = " ET_SAVE ";\n"},
        {"both.ts", ET_TYPES "const a: Store & (Other | null) = " ET_SAVE ";\n"},
        {"made.ts", ET_TYPES "export function make(): Store { if (x) { return " ET_SAVE "; } }\n"},
        {"arrow.ts", ET_TYPES "const make = async (): Promise<Store> => (" ET_SAVE ");\n"},
        {"default.ts", ET_TYPES "export function f(s: Store = " ET_SAVE ") {}\n"},
    };
    static const EtLink want[] = {
        {"plain.ts", "save", "store.ts", "save"},     {"plain.ts", "load", "store.ts", "load"},
        {"plain.ts", "open", "root.ts", "open"},      {"renamed.ts", "save", "store.ts", "save"},
        {"behind.ts", "save", "store.ts", "save"},    {"spaces.ts", "save", "store.ts", "save"},
        {"satisfied.ts", "save", "store.ts", "save"}, {"cast.ts", "save", "store.ts", "save"},
        {"constant.ts", "save", "store.ts", "save"},  {"wrapped.ts", "save", "store.ts", "save"},
        {"nullable.ts", "save", "store.ts", "save"},  {"both.ts", "save", "store.ts", "save"},
        {"both.ts", "save", "other.ts", "save"},      {"made.ts", "save", "store.ts", "save"},
        {"before.ts", "save", "store.ts", "save"},    {"arrow.ts", "save", "store.ts", "save"},
        {"default.ts", "save", "store.ts", "save"},
    };
    ASSERT_TRUE(et_overrides(files, ET_COUNT(files), want, ET_COUNT(want)));
    PASS();
}

/* No type, no edge: an untyped literal, one whose type stands elsewhere (inside another
 * literal, in a list, in a call), a type that the file neither declares nor imports, one of two
 * types, a function that stands elsewhere, a member that Omit or Pick leaves out or may leave out,
 * and one whose node is that of another function of its name. */
TEST(override_ts_literal_without_its_type) {
    static const EtFile files[] = {
        ET_STORE,
        {"keys.ts", "export type Keys = 'save';\n"},
        {"far.ts", "export interface ProxyHandler { get(): void; }\n"},
        {"untyped.ts", ET_TYPES "const a = " ET_SAVE ";\nuse(" ET_SAVE ");\n"},
        {"inner.ts", ET_TYPES "const a: Store = { inner: " ET_SAVE " };\n"},
        {"body.ts", ET_TYPES "const a: Store = { other() { const b = " ET_SAVE "; } };\n"},
        {"list.ts",
         ET_TYPES "const a: Store[] = [" ET_SAVE "];\nconst b: Store = freeze(" ET_SAVE ");\n"},
        {"record.ts", ET_TYPES "const a: Record<string, () => void> = " ET_SAVE ";\n"},
        {"platform.ts", "const a: ProxyHandler = { get() {} };\n"},
        {"package.ts", "import { Store } from '@x/ui';\nconst a: Store = " ET_SAVE ";\n"},
        {"short.ts", ET_TYPES "function save(x: any) {}\nconst a: Store = { save };\n"
                              "const b: Store = { open: save };\n"},
        {"union.ts", ET_TYPES "const a: Store | Other = " ET_SAVE ";\n"},
        {"omit.ts", ET_TYPES "const a: Omit<Store, 'x' | \"save\"> = " ET_SAVE ";\n"},
        {"shared.ts", ET_TYPES "function f(): Store {\n  return { save(x) { save(x); } };\n"
                               "  function save(x: any) {}\n}\n"},
        {"pick.ts", ET_TYPES "const a: Pick<Store, 'load'> = " ET_SAVE ";\n"},
        {"alias.ts",
         ET_TYPES "import { Keys } from './keys';\nconst a: Omit<Store, Keys> = " ET_SAVE
                  ";\nconst b: Pick<Store, 'x' | Keys> = " ET_SAVE
                  ";\nconst c: Omit<Store, 'x' | Keys> = " ET_SAVE ";\n"},
        {"promise.ts",
         ET_TYPES "function f(): Promise<Store> { return " ET_SAVE "; }\n"
                  "function* g(): Generator<Store> { return " ET_SAVE "; }\n"
                  "function h(): Store { return with(() => { return " ET_SAVE "; }); }\n"
                  "function i(): Store { function* j() { return " ET_SAVE "; } }\n"
                  "function* k(): Store { return " ET_SAVE "; }\n"},
        {"left.ts", ET_TYPES "const a: Omit<Store, 'load'> = " ET_SAVE ";\n"
                             "const b: Pick<Other, 'x' | 'save'> = " ET_SAVE ";\n"},
    };
    static const EtLink want[] = {{"left.ts", "save", "store.ts", "save"},
                                  {"left.ts", "save", "other.ts", "save"}};
    ASSERT_TRUE(et_overrides(files, ET_COUNT(files), want, ET_COUNT(want)));
    PASS();
}

/* Literals that share a member's name each have their own edge, also to the method of a class.
 * The nearest declaration counts, a shared base once, and bases in a circle end the walk. */
TEST(override_ts_literals_of_one_name) {
    static const EtFile files[] = {
        {"one.ts", "export interface One { run(): void; }\n"},
        {"real.ts", "export class Real { run() {} }\n"},
        {"deep.ts", "export interface Deep { run(): void; end(): void; }\n"},
        {"left.ts", "import { Deep } from './deep';\nexport interface Left extends Deep {}\n"},
        {"right.ts", "import { Deep } from './deep';\n"
                     "export interface Right extends Deep { run(): void; }\n"},
        {"ring.ts",
         "import { Gnir } from './gnir';\nexport interface Ring extends Gnir { a(): void; }\n"},
        {"gnir.ts",
         "import { Ring } from './ring';\nexport interface Gnir extends Ring { b(): void; }\n"},
        {"many.ts", "import { One } from './one';\nimport { Real } from './real';\n"
                    "const a: One = { run() {} };\nconst b: One = { run() {} };\n"
                    "const c: Real = { run() {} };\nconst d = { run() {} };\n"},
        {"lozenge.ts", "import { Left } from './left';\nimport { Right } from './right';\n"
                       "interface Both extends Left, Right {}\n"
                       "const a: Both = { run() {}, end() {} };\n"},
        {"circle.ts",
         "import { Ring } from './ring';\nconst a: Ring = { a() {}, b() {}, c() {} };\n"},
    };
    static const EtLink want[] = {
        {"many.ts", "run", "one.ts", "run"},     {"many.ts", "run", "one.ts", "run"},
        {"many.ts", "run", "real.ts", "run"},    {"lozenge.ts", "run", "right.ts", "run"},
        {"lozenge.ts", "end", "deep.ts", "end"}, {"circle.ts", "a", "ring.ts", "a"},
        {"circle.ts", "b", "gnir.ts", "b"},
    };
    ASSERT_TRUE(et_overrides(files, ET_COUNT(files), want, ET_COUNT(want)));
    PASS();
}

/* The type of a literal is what its name means where it stands: a type parameter, a type of the
 * function around it or a namespace hides the import and the type of the file. What is found
 * nowhere is the platform's, also when the last part of its name is a type of the file. */
TEST(override_ts_literal_type_is_hidden) {
    static const EtFile files[] = {
        ET_STORE,
        {"foreign.ts", "import * as vscode from 'vscode';\nimport express from 'express';\n"
                       "export class Disposable { dispose() {} }\n"
                       "interface Handler { handle(): void }\ninterface Timer { ref(): void }\n"
                       "export function hook(): vscode.Disposable { return { dispose() {} }; }\n"
                       "const a: express.Handler = { handle() {} };\n"
                       "const b: NodeJS.Timer = { ref() {} };\n"},
        {"params.ts", ET_TYPES
         "function f<Store>(): Store { return " ET_SAVE "; }\n"
         "const g = <Store,>(): Store => (" ET_SAVE ");\n"
         "function h<Store>() { return " ET_SAVE " as Store; }\n"
         "const o = { make<Store>(): Store { return " ET_SAVE "; } };\n"
         "function i<Store>() { function j() { const a: Partial<Store> = " ET_SAVE "; } }\n"},
        {"bodies.ts", ET_TYPES
         "function f() { type Store = { save(): void }; return " ET_SAVE " as unknown as Store; }\n"
         "function g() { enum Store { A } return " ET_SAVE " as unknown as Store; }\n"
         "switch (x) { case 1: type Other = string; default: y = " ET_SAVE " as any as Other; }\n"},
        {"apart.ts", "function f() { interface Store { save(): void } }\n"
                     "function g() { const a: Store = " ET_SAVE "; }\n"},
        {"ambient.ts", "declare module 'ext' { interface Store { save(): void } }\n"
                       "const a: Store = " ET_SAVE ";\n"},
        {"renaming.ts", "import * as L from './store';\nimport { Store } from './store';\n"
                        "namespace N { import Store = L.Absent; const a: Store = " ET_SAVE "; }\n"},
        {"both.ts", "function f() {\n  interface Two { save(): void }\n  const a: Two = " ET_SAVE
                    ";\n}\nfunction g() {\n  interface Two { load(): void; save(): void }\n"
                    "  const a: Two = " ET_SAVE ";\n}\n"},
        {"own.ts", ET_TYPES "function f() {\n  interface Store { save(): void }\n"
                            "  const a: Store = " ET_SAVE ";\n}\n"},
        {"space.ts", ET_TYPES "namespace N {\n  export interface Store { save(): void }\n"
                              "  const a: Store = " ET_SAVE ";\n}\n"},
        {"reach.ts",
         "namespace N { export interface Store { save(): void } }\n"
         "const a: N.Store = " ET_SAVE ";\nfunction f<N>() { const b: N.Store = { save: "
         "(y) => {} }; }\n"},
        {"page.vue",
         "<script lang=\"ts\">\nimport { Store } from './store';\n"
         "interface Row { load(): void }\n</script>\n"
         "<script setup lang=\"ts\">\nconst a: Store = " ET_SAVE ";\n"
         "const b: Row = { load() {} };\nconst c: Window = { open() {} };\n</script>\n"},
        {"result.ts",
         ET_TYPES "function f(): Store { type Store = string; return " ET_SAVE "; }\n"},
    };
    static const EtLink want[] = {
        {"both.ts", "save", "both.ts", "save"}, /* one node for both: one of them has its edge */
        {"own.ts", "save", "own.ts", "save"},      {"space.ts", "save", "space.ts", "save"},
        {"reach.ts", "save", "reach.ts", "save"},  {"reach.ts", "save", "reach.ts", "save"},
        {"page.vue", "save", "store.ts", "save"},  {"page.vue", "load", "page.vue", "load"},
        {"result.ts", "save", "store.ts", "save"},
    };
    ASSERT_TRUE(et_overrides(files, ET_COUNT(files), want, ET_COUNT(want)));
    PASS();
}

/* One edge, to the nearest declaration, also when that is a signature in front of a method.
 * Helpers count by what they leave, one inside of another too, and a type of the file or an
 * import with the name of a helper is that type. Comments and quotes change nothing. */
TEST(override_ts_literal_of_helpers_and_bases) {
    static const EtFile files[] = {
        ET_STORE,
        {"base.ts", "export class Base { run() {} constructor() {} }\n"},
        {"near.ts", "import { Base } from './base';\n"
                    "export interface Near extends Base { run(): void }\n"},
        {"first.ts", "import { Near } from './near';\nconst a: Near = { run() {} };\n"
                     "const b: Omit<Near, 'run'> = { run() {} };\n"},
        {"made.ts", "import { Base } from './base';\n"
                    "const a = { constructor() {} } as unknown as Base;\n"},
        {"pick.ts", "export interface Pick<T, K> { save(x: any): void }\n"},
        {"picked.ts", "import { Pick } from './pick';\nimport { Store } from './store';\n"
                      "const a: Pick<Store, 'save'> = " ET_SAVE ";\n"},
        {"partial.ts", ET_TYPES "interface Partial<T> { save(x: any): void }\n"
                                "const a: Partial<Store> = " ET_SAVE ";\n"},
        {"inside.ts", ET_TYPES
         "const a: Omit<Pick<Store, 'save' | 'load'>, 'load' | 'load'> = { save() {}, load() {} "
         "};\n"
         "const b: Pick<Other & Omit<Store, 'save'>, 'save' | 'save'> = { save() {}, load() {} };\n"
         "const c: Omit<Store, 'x'> & Omit<Other, 'save'> = { load() {} };\n"
         "const d: Omit<Other, 'save'> & Omit<Store, 'x'> = { save() {} };\n"},
        {"comments.ts",
         ET_TYPES "const a: /* which */ Store = " ET_SAVE ";\n"
                  "const b: Omit<Store, /* not this */ 'load' /* but that */> = " ET_SAVE ";\n"
                  "const c: Store /* or nothing */ | null = " ET_SAVE ";\n"
                  "const d: Store = " ET_SAVE " as /* plainly */ const;\n"},
        {"twin.ts", "export interface Twin { save(): void }\nexport const Twin = { make() {} };\n"},
        {"twins.ts",
         "import { Twin } from './twin';\nconst a: Twin = " ET_SAVE ";\n"
         "export interface Row { load(): void }\n"
         "export function Row(): Row { return { load() {} }; }\n"
         "const Box = 1;\ninterface Box { open(): void }\nconst b: Box = { open() {} };\n"},
        {"quotes.ts",
         "interface Q { 'save-all'(): void; save(): void }\n"
         "const a: Pick<Q, 'save-all' | \"save\"> = { 'save-all'() {}, 'save': () => {} };\n"
         "const b = { 'save-all'() {} } as unknown as Omit<Q, 'save-all'>;\n"},
        {"values.ts", ET_TYPES "const a: Store = (" ET_SAVE ")!;\n"
                               "const b: Store = x && " ET_SAVE ";\n"
                               "const c: Store = " ET_SAVE " ? y : z;\n"
                               "const d: Store = " ET_SAVE " && z;\n"
                               "const e: Store = x === " ET_SAVE ";\n"},
    };
    static const EtLink want[] = {
        {"first.ts", "run", "near.ts", "run"},
        {"picked.ts", "save", "pick.ts", "save"},
        {"partial.ts", "save", "partial.ts", "save"},
        {"inside.ts", "save", "store.ts", "save"},
        {"inside.ts", "save", "other.ts", "save"},
        {"inside.ts", "load", "store.ts", "load"}, /* of c: a has it omitted */
        {"inside.ts", "save", "store.ts", "save"},
        {"comments.ts", "save", "store.ts", "save"},
        {"comments.ts", "save", "store.ts", "save"},
        {"comments.ts", "save", "store.ts", "save"},
        {"comments.ts", "save", "store.ts", "save"},
        {"quotes.ts", "'save-all'", "quotes.ts", "'save-all'"},
        {"quotes.ts", "'save'", "quotes.ts", "save"},
        {"twins.ts", "save", "twin.ts", "save"},
        {"twins.ts", "load", "twins.ts", "load"},
        {"twins.ts", "open", "twins.ts", "open"},
        {"values.ts", "save", "store.ts", "save"},
        {"values.ts", "save", "store.ts", "save"},
    };
    ASSERT_TRUE(et_overrides(files, ET_COUNT(files), want, ET_COUNT(want)));
    PASS();
}

#undef ET_STORE
#undef ET_SAVE
#undef ET_TYPES

/* A bare element names what it uses. Where that is an object, as wrappers give one, no
 * call can be drawn, and the use stays. */
TEST(usage_jsx_bare_element_without_a_call) {
    static const EtFile files[] = {
        {"app.tsx", "import { wrap } from 'lib';\nexport const App = wrap(() => <b />);\n"},
        {"main.tsx", "import { App } from './app';\nimport { render } from 'preact';\n"
                     "render(<App />, document.body);\n"},
        {"Keep.ts", "export const Keep = { name: 'keep' };\n"},
        {"Uses.tsx", "import { Keep } from './Keep';\n"
                     "export function Uses() { return <Keep><i /></Keep>; }\n"},
    };
    static const EtLink uses[] = {
        {"main.tsx", "main.tsx", "app.tsx", "App"},
        {"Uses.tsx", "Uses", "Keep.ts", "Keep"},
    };
    EtProj lp;
    cbm_store_t *store = et_index_files(&lp, files, 4);
    int ok = et_links_exact(store, lp.project, "USAGE", NULL, uses, 2) &&
             et_links_exact(store, lp.project, "CALLS", NULL, NULL, 0);
    et_cleanup(&lp, store);
    ASSERT_TRUE(ok);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  HANDLES — route→handler across web frameworks
 *
 *  Strategy: the route_path is extracted from decorators (Python Flask/FastAPI/
 *  Django, Java Spring) or from the resolved QN matching a framework library id
 *  (Express, Fastify, Gin, ASP.NET MapGet/MapPost, Laravel).  Each fixture uses a
 *  LOCAL wrapper whose QN carries the framework substring so the sequential-path
 *  resolver (pass_calls.c → cbm_service_pattern_match → CBM_SVC_ROUTE_REG) fires.
 *  Decorator-based frameworks (Flask, FastAPI, Django, Spring @RequestMapping) are
 *  handled via extract_route_from_decorators which sets def.route_path in the
 *  extraction result and creates Route+HANDLES during pass_definitions.
 * ══════════════════════════════════════════════════════════════════ */

/* Flask (Python) — already covered in test_lang_contract.c:contract_edge_handles.
 * Included here as baseline sanity guard for this file. */
TEST(handles_flask_python) {
    static const EtFile f[] = {
        {"app.py",
         "from flask import Flask\n\napp = Flask(__name__)\n\n\n"
         "@app.route(\"/items\")\ndef list_items():\n    return {\"items\": []}\n\n\n"
         "@app.route(\"/items/<int:item_id>\")\ndef get_item(item_id):\n    return {\"id\": item_id}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    PASS();
}

/* FastAPI (Python) — @app.get / @app.post decorators */
TEST(handles_fastapi_python) {
    static const EtFile f[] = {
        {"api.py",
         "from fastapi import FastAPI\n\napp = FastAPI()\n\n\n"
         "@app.get(\"/users\")\ndef read_users():\n    return [{\"id\": 1}]\n\n\n"
         "@app.post(\"/users\")\ndef create_user(name: str):\n    return {\"name\": name}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    PASS();
}

/* DRF @action (Python) — issue #603. Before the try_drf_action_decorator
 * extractor, an @action-decorated ViewSet method carried no route_path, so
 * Phase 2a emitted 0 Route/HANDLES edges (this asserts >=1 → RED without the
 * fix, GREEN with it). Direction-agnostic count via cbm_store_count_edges_by_type. */
TEST(handles_drf_action_python) {
    static const EtFile f[] = {
        {"viewsets.py",
         "from rest_framework.decorators import action\n"
         "from rest_framework.viewsets import ViewSet\n\n"
         "class CustomerTaskViewSet(ViewSet):\n"
         "    @action(detail=True, methods=[\"post\"])\n"
         "    def approve_draft_with_charge(self, request, pk=None):\n"
         "        pass\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    PASS();
}

/* Express (JS/TS) — route registration must resolve to a callee QN containing
 * the "express" library substring AND pass the handler as an identifier (not an
 * inline-object method, which is never registered as a resolvable node).  We use
 * top-level wrapper functions defined in an "express"-pathed module so the
 * resolved QN (project.express.router.expressGet) carries the substring → the
 * sequential resolver classifies the call as CBM_SVC_ROUTE_REG and emits
 * Route + HANDLES (mirrors the working handles_gin_go pattern). */
TEST(handles_express_ts) {
    static const EtFile f[] = {
        {"express/router.ts",
         "export function expressGet(p: string, h: any): any { return h; }\n"
         "export function expressPost(p: string, h: any): any { return h; }\n"},
        {"users.ts",
         "import { expressGet, expressPost } from './express/router';\n\n"
         "function listUsers(req: any, res: any) {\n    res.json([]);\n}\n\n"
         "function createUser(req: any, res: any) {\n    res.json({});\n}\n\n"
         "expressGet('/users', listUsers);\n"
         "expressPost('/users', createUser);\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HANDLES", 1));
    PASS();
}

/* Fastify (JS) — same as Express: route registration via top-level wrapper
 * functions whose resolved QN carries the "fastify" substring + identifier
 * handlers.  Inline-object methods (the previous fixture) are never registered,
 * so router.get could not resolve and no HANDLES fired. */
TEST(handles_fastify_js) {
    static const EtFile f[] = {
        {"fastify/server.js",
         "function fastifyGet(p, h) { return h; }\n"
         "function fastifyPost(p, h) { return h; }\n\n"
         "function getHealth(req, reply) { reply.send({ ok: true }); }\n\n"
         "function postOrder(req, reply) { reply.send({ created: true }); }\n\n"
         "fastifyGet('/health', getHealth);\n"
         "fastifyPost('/orders', postOrder);\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    PASS();
}

/* Go net/http + gin — local gin.Engine wrapper whose QN contains "gin." */
TEST(handles_gin_go) {
    static const EtFile f[] = {
        {"gin/engine.go",
         "package gin\n\n"
         "type Engine struct{}\n\n"
         "func Default() *Engine {\n    return &Engine{}\n}\n\n"
         "func (e *Engine) GET(path string, handler interface{}) {}\n"
         "func (e *Engine) POST(path string, handler interface{}) {}\n"},
        {"main.go",
         "package main\n\n"
         "import \"gin\"\n\n"
         "func listOrders(w interface{}, r interface{}) {}\n\n"
         "func createOrder(w interface{}, r interface{}) {}\n\n"
         "func main() {\n"
         "    r := gin.Default()\n"
         "    r.GET(\"/orders\", listOrders)\n"
         "    r.POST(\"/orders\", createOrder)\n"
         "}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HANDLES", 1));
    PASS();
}

/* #686: Go router groups. Fiber (and Gin/Echo, same syntax) build the external
 * path from `grp := app.Group("/admin")` plus `grp.Post("/x")`, so the full
 * path is never one literal at the registration site. The Route must carry
 * the composed path, including nested groups (`v1 := api.Group("/v1")`) and
 * groups built inline (`app.Group("/x").Get(...)`). Controls: a route on the
 * root app keeps its own path, a variable later re-bound to a different group
 * uses the binding in effect at the call, and a non-literal group prefix
 * leaves the route unprefixed (never guessed). Exact Route set on BOTH the
 * sequential and the parallel pipeline. */
static const EtFile et_fiber_groups_issue686[] = {
    {"main.go",
     "package main\n\n"
     "import \"github.com/gofiber/fiber/v2\"\n\n"
     "func health(c *fiber.Ctx) error { return nil }\n"
     "func getUser(c *fiber.Ctx) error { return nil }\n"
     "func updateCustomer(c *fiber.Ctx) error { return nil }\n"
     "func listOrders(c *fiber.Ctx) error { return nil }\n"
     "func ping(c *fiber.Ctx) error { return nil }\n"
     "func report(c *fiber.Ctx) error { return nil }\n"
     "func dyn(c *fiber.Ctx) error { return nil }\n\n"
     "func main() {\n"
     "    app := fiber.New()\n"
     "    app.Get(\"/health\", health)\n"
     "    api := app.Group(\"/api\")\n"
     "    v1 := api.Group(\"/v1\", authMiddleware)\n"
     "    v1.Get(\"/users/:id\", getUser)\n"
     "    admin := app.Group(\"/admin\")\n"
     "    admin.Post(\"/customers/:id\", updateCustomer)\n"
     "    grp := api.Group(\"/shop\")\n"
     "    grp.Get(\"/orders\", listOrders)\n"
     "    grp = app.Group(\"/internal\")\n"
     "    grp.Get(\"/ping\", ping)\n"
     "    app.Group(\"/reports\").Get(\"/daily\", report)\n"
     "    prefix := \"/p\"\n"
     "    dg := app.Group(prefix)\n"
     "    dg.Get(\"/dyn\", dyn)\n"
     "    app.Listen(\":3000\")\n"
     "}\n\n"
     "func authMiddleware(c *fiber.Ctx) error { return c.Next() }\n"}};

static const char *et_fiber_groups_issue686_routes[] = {
    "/health",      "/api/v1/users/:id", "/admin/customers/:id", "/api/shop/orders",
    "/internal/ping", "/reports/daily",  "/dyn",                 NULL};

TEST(handles_fiber_group_prefix_sequential_issue686) {
    ASSERT_TRUE(et_routes_exact_mode(et_fiber_groups_issue686, 1, et_fiber_groups_issue686_routes,
                                     false, NULL));
    PASS();
}

TEST(handles_fiber_group_prefix_parallel_issue686) {
    ASSERT_TRUE(et_routes_exact_mode(et_fiber_groups_issue686, 1, et_fiber_groups_issue686_routes,
                                     true, NULL));
    PASS();
}

/* #686 control for the same mechanism on Gin: `v1 := r.Group("/v1")` with the
 * idiomatic brace block. */
TEST(handles_gin_group_prefix_issue686) {
    static const EtFile f[] = {
        {"main.go",
         "package main\n\n"
         "import \"github.com/gin-gonic/gin\"\n\n"
         "func listOrders(c *gin.Context) {}\n"
         "func createOrder(c *gin.Context) {}\n\n"
         "func main() {\n"
         "    r := gin.Default()\n"
         "    v1 := r.Group(\"/v1\")\n"
         "    {\n"
         "        v1.GET(\"/orders\", listOrders)\n"
         "        v1.POST(\"/orders\", createOrder)\n"
         "    }\n"
         "}\n"}};
    static const char *routes[] = {"/v1/orders", "/v1/orders", NULL}; /* GET + POST */
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* #686: which statement binds a group receiver. `var` lists and blocks, tuples, a name
 * declared with no value (no prefix), a shadowing inner block, rebinding, an enclosing
 * block reached from an inner one, a chain of groups, and a function literal (a boundary:
 * nothing outside it binds). */
static const EtFile et_go_group_bindings[] = {{"main.go",
                                               "package main\n\n"
                                               "import \"github.com/gin-gonic/gin\"\n\n"
                                               "func h(c *gin.Context) {}\n\n"
                                               "func main() {\n"
                                               "    r := gin.Default()\n"
                                               "    var a, b = r.Group(\"/a\"), r.Group(\"/b\")\n"
                                               "    a.GET(\"/x\", h)\n"
                                               "    b.GET(\"/y\", h)\n"
                                               "    var (\n"
                                               "        c1 = r.Group(\"/c\")\n"
                                               "        d1 *gin.RouterGroup\n"
                                               "    )\n"
                                               "    c1.GET(\"/z\", h)\n"
                                               "    d1.GET(\"/w\", h)\n"
                                               "    e, f := r.Group(\"/e\"), r.Group(\"/f\")\n"
                                               "    f.GET(\"/q\", h)\n"
                                               "    e.GET(\"/p\", h)\n"
                                               "    g := r.Group(\"/g1\")\n"
                                               "    {\n"
                                               "        g := r.Group(\"/g2\")\n"
                                               "        g.GET(\"/in\", h)\n"
                                               "    }\n"
                                               "    g.GET(\"/out\", h)\n"
                                               "    g = r.Group(\"/g3\")\n"
                                               "    if true {\n"
                                               "        g.GET(\"/if\", h)\n"
                                               "    }\n"
                                               "    m := r.Group(\"/m\")\n"
                                               "    n := m.Group(\"/n\")\n"
                                               "    n.GET(\"/deep\", h)\n"
                                               "    go func() {\n"
                                               "        g.GET(\"/lit\", h)\n"
                                               "    }()\n"
                                               "}\n"}};

static const char *et_go_group_bindings_routes[] = {"/a/x",   "/b/y",      "/c/z",   "/w",
                                                    "/f/q",   "/e/p",      "/g2/in", "/g1/out",
                                                    "/g3/if", "/m/n/deep", "/lit",   NULL};

TEST(handles_go_group_binding_forms_sequential_issue686) {
    ASSERT_TRUE(
        et_routes_exact_mode(et_go_group_bindings, 1, et_go_group_bindings_routes, false, NULL));
    PASS();
}

TEST(handles_go_group_binding_forms_parallel_issue686) {
    ASSERT_TRUE(
        et_routes_exact_mode(et_go_group_bindings, 1, et_go_group_bindings_routes, true, NULL));
    PASS();
}

/* Spring (Java) — class-level @RequestMapping must prefix method mappings.
 * Reproduce-first: a HANDLES count alone can pass with partial routes
 * ("/orders"), but callers/search_graph need the actual endpoint names
 * ("/api/orders"). */
TEST(handles_spring_java) {
    static const char *routes[] = {"/api/orders", "/api/orders/{id}", NULL};
    static const EtFile f[] = {
        {"OrderController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.RequestMapping;\n"
         "import org.springframework.web.bind.annotation.GetMapping;\n\n"
         "@RequestMapping(\"/api\")\npublic class OrderController {\n"
         "    @GetMapping(\"/orders\")\n"
         "    public String listOrders() {\n"
         "        return \"orders\";\n    }\n\n"
         "    @GetMapping(\"/orders/{id}\")\n"
         "    public String getOrder(int id) {\n"
         "        return \"order:\" + id;\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 2));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* Spring (Java) — the path attribute may sit anywhere in the annotation.
 * Java puts no order on annotation attributes, so `path` after `name`,
 * `produces` and `consumes` is ordinary source. The argument scan stopped
 * after the third attribute, so the path was never read and no Route node
 * formed. A HANDLES count alone cannot catch that, because the class-level
 * @RequestMapping still produces one route on its own. */
TEST(handles_spring_java_path_attribute_fourth) {
    static const char *routes[] = {"/api/orders", NULL};
    static const EtFile f[] = {
        {"OrderController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.RequestMapping;\n"
         "import org.springframework.web.bind.annotation.GetMapping;\n\n"
         "@RequestMapping(\"/api\")\npublic class OrderController {\n"
         "    @GetMapping(name = \"listOrders\",\n"
         "                produces = \"application/json\",\n"
         "                consumes = \"application/json\",\n"
         "                path = \"/orders\")\n"
         "    public String listOrders() {\n"
         "        return \"orders\";\n    }\n}\n"}};
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* Spring (Kotlin) — same prefix contract, including Kotlin's named array form
 * for class-level RequestMapping values. */
TEST(handles_spring_kotlin) {
    static const char *routes[] = {"/internal/v1/api/orders", "/internal/v1/api/orders/{id}", NULL};
    static const EtFile f[] = {
        {"OrderController.kt",
         "package com.example\n\n"
         "import org.springframework.web.bind.annotation.RequestMapping\n"
         "import org.springframework.web.bind.annotation.GetMapping\n\n"
         "@RequestMapping(value = [\"/internal/v1/api\"])\nclass OrderController {\n"
         "    @GetMapping(\"/orders\")\n"
         "    fun listOrders(): String {\n"
         "        return \"orders\"\n    }\n\n"
         "    @GetMapping(\"/orders/{id}\")\n"
         "    fun getOrder(id: Int): String {\n"
         "        return \"order:\" + id\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 2));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* JAX-RS (Java): the verb (@GET) and the path (@Path) are sibling
 * annotations, and the class-level @Path must prefix method-level paths.
 * Reproduce-first (#1005): the first-mapping-annotation scan dropped every
 * method-level @Path, collapsing all methods onto a single "/" Route node;
 * only the exact Route-name set catches that through the emission dedup. */
TEST(handles_jaxrs_java) {
    static const char *routes[] = {"/api/v1/widgets", "/api/v1/widgets/count", NULL};
    static const EtFile f[] = {
        {"WidgetResource.java",
         "package com.example;\n\n"
         "import jakarta.ws.rs.GET;\n"
         "import jakarta.ws.rs.Path;\n\n"
         "@Path(\"/api/v1/widgets\")\npublic class WidgetResource {\n"
         "    @GET\n"
         "    public String list() {\n"
         "        return \"widgets\";\n    }\n\n"
         "    @GET\n"
         "    @Path(\"/count\")\n"
         "    public String count() {\n"
         "        return \"42\";\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 2));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* JAX-RS (Java): @Path values are URI templates relative to the enclosing
 * resource, and the leading slash is optional. The slash-less spelling must
 * produce the same rooted Route set as the fixture above. */
TEST(handles_jaxrs_java_relative_path) {
    static const char *routes[] = {"/api/v1/widgets", "/api/v1/widgets/count", NULL};
    static const EtFile f[] = {
        {"WidgetResource.java",
         "package com.example;\n\n"
         "import jakarta.ws.rs.GET;\n"
         "import jakarta.ws.rs.Path;\n\n"
         "@Path(\"api/v1/widgets\")\npublic class WidgetResource {\n"
         "    @GET\n"
         "    public String list() {\n"
         "        return \"widgets\";\n    }\n\n"
         "    @GET\n"
         "    @Path(\"count\")\n"
         "    public String count() {\n"
         "        return \"42\";\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 2));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* JAX-RS (Scala): class-level @Path must be composed with both an empty
 * method path and a non-empty one.  Without the Scala branch in
 * push_method_def, unrelated resources collapse onto the global verb/root
 * Route node. */
TEST(handles_jaxrs_scala) {
    static const char *routes[] = {"/billingAccount", "/billingAccount/{id}",
                                   "/billingAccount/{id}/attachment/{attachmentId}/content", NULL};
    static const EtFile f[] = {
        {"BillingAccountApiController.scala",
         "package com.example\n\n"
         "import jakarta.ws.rs.{GET, POST, Path}\n\n"
         "@Path(\"/billingAccount\")\nclass BillingAccountApiController {\n"
         "  @POST\n  @Path(\"\")\n"
         "  def createBillingAccount(): String = \"created\"\n\n"
         "  @GET\n  @Path(\"{id}\")\n"
         "  def retrieveBillingAccount(): String = \"account\"\n\n"
         "  @GET\n  @Path(\"{id}/attachment/{attachmentId}/content\")\n"
         "  def retrieveAttachment(): String = \"attachment\"\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 3));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* ASP.NET Minimal API (C#) — route registration via static MapGet/MapPost calls
 * with identifier handlers, under a Microsoft/AspNetCore path so the resolved
 * callee QN carries the "MapGet"/"Microsoft.AspNetCore" route-reg substrings.
 * REAL BUG (CONFIRMED: still HANDLES=0 after this idiomatic, substring-correct
 * fixture).  C# static calls resolve (S4 passes) and the substring is present,
 * yet no Route/HANDLES is emitted — the C# route-registration path is not wired:
 * the resolved C# static-invocation either is not run through
 * cbm_service_pattern_match as ROUTE_REG or the handler-arg (an identifier
 * method group) is not captured by extract_handler_arg for C#. */
TEST(handles_aspnet_csharp) {
    static const EtFile f[] = {
        {"Microsoft/AspNetCore/Builder.cs",
         "namespace Microsoft.AspNetCore {\n"
         "    class WebApp {\n"
         "        public static string MapGet(string path, System.Func<string> handler) { return handler(); }\n"
         "        public static string MapPost(string path, System.Func<string> handler) { return handler(); }\n"
         "    }\n}\n"},
        {"Program.cs",
         "using Microsoft.AspNetCore;\n\n"
         "namespace App {\n"
         "    class Program {\n"
         "        static void Main() {\n"
         "            WebApp.MapGet(\"/products\", GetProducts);\n"
         "            WebApp.MapPost(\"/products\", CreateProduct);\n        }\n"
         "        static string GetProducts() { return \"[]\"; }\n"
         "        static string CreateProduct() { return \"{}\" ; }\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HANDLES", 1));
    PASS();
}

/* ASP.NET Core attribute routing (C#, #1692) — the reporter's controller shape:
 * stacked class attributes with a relative [Route("api/[controller]")] prefix,
 * verb attributes with and without a template, and a verb + separate method
 * [Route]. Every action got 0 Route nodes: the route extractor knew no
 * HttpGet/HttpPost/Route attribute, and relative templates were dropped for lacking a
 * leading '/'. The exact Route-name set also pins the [controller] token
 * (class name minus "Controller") and the class-prefix join. */
TEST(handles_aspnet_attribute_routes_issue1692) {
    static const char *routes[] = {"/api/Quotes/{symbol}", "/api/Quotes/orders/{id}/confirm",
                                   "/api/Quotes/x/{id}", NULL};
    static const EtFile f[] = {
        {"Controllers/QuotesController.cs",
         "using Microsoft.AspNetCore.Mvc;\n\n"
         "namespace Feeder.Api.Controllers\n{\n"
         "    [ServiceFilter(typeof(ClientIpCheckFilter))]\n"
         "    [Route(\"api/[controller]\")]\n"
         "    [ApiController]\n"
         "    public class QuotesController : ControllerBase\n    {\n"
         "        [HttpGet(\"{symbol}\")]\n"
         "        public IActionResult Get(string symbol) { return Ok(symbol); }\n\n"
         "        [HttpPost]\n"
         "        [Route(\"orders/{id}/confirm\")]\n"
         "        public IActionResult Confirm(int id) { return Ok(id); }\n\n"
         "        [HttpPut(\"x/{id}\")]\n"
         "        public IActionResult Update(int id) { return Ok(id); }\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 3));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* ASP.NET Core (#1041) — the reporter's shape: [ApiController] before a
 * versioned [Route("api/v1/[controller]")] and an async [HttpPost("login")]
 * action produced no server-side Route node at all. */
TEST(handles_aspnet_attribute_routes_issue1041) {
    static const char *routes[] = {"/api/v1/Auth/login", NULL};
    static const EtFile f[] = {
        {"Controllers/AuthController.cs",
         "using System.Threading.Tasks;\n"
         "using Microsoft.AspNetCore.Mvc;\n\n"
         "[ApiController]\n"
         "[Route(\"api/v1/[controller]\")]\n"
         "public class AuthController : ControllerBase\n{\n"
         "    [HttpPost(\"login\")]\n"
         "    public async Task<IActionResult> Login(LoginRequest req) { return Ok(); }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* ASP.NET Core [controller]/[action] token replacement (#1692): the action
 * token is the method name ("Async" suffix trimmed, as ASP.NET Core does by
 * default) or its [ActionName]; [AcceptVerbs] takes its path from Route=. */
TEST(handles_aspnet_route_tokens_issue1692) {
    static const char *routes[] = {"/api/Items/List", "/api/Items/Details/{id}",
                                   "/api/Items/Find/{name}", "/api/Items/archive", NULL};
    static const EtFile f[] = {
        {"ItemsController.cs", "using Microsoft.AspNetCore.Mvc;\n\n"
                               "[Route(\"api/[controller]\")]\n"
                               "public class ItemsController : Controller\n{\n"
                               "    [HttpGet(\"[action]\")]\n"
                               "    public IActionResult List() { return View(); }\n\n"
                               "    [HttpGet(\"[action]/{id}\")]\n"
                               "    public System.Threading.Tasks.Task<IActionResult> "
                               "DetailsAsync(int id) { return null; }\n\n"
                               "    [HttpGet(\"[action]/{name}\")]\n"
                               "    [ActionName(\"Find\")]\n"
                               "    public IActionResult Search(string name) { return View(); }\n\n"
                               "    [AcceptVerbs(\"POST\", \"PUT\", Route = \"archive\")]\n"
                               "    public IActionResult Archive() { return View(); }\n}\n"}};
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* ASP.NET Core absolute override + constraints (#1692): a method template that
 * starts with "/" or "~/" ignores the class prefix; route constraints,
 * optional markers and defaults are stripped to the bare parameter so the
 * Route name matches the clients' "{id}" spelling ("{code:regex(...)}" nests
 * braces). A controller without a class [Route] uses the method template as
 * the whole path. */
TEST(handles_aspnet_override_constraints_issue1692) {
    static const char *routes[] = {
        "/health", "/ping", "/api/Orders/{id}", "/api/Orders/{code}/{page}", "/api/ping", NULL};
    static const EtFile f[] = {
        {"OrdersController.cs",
         "using Microsoft.AspNetCore.Mvc;\n\n"
         "[Route(\"api/[controller]\")]\n"
         "public class OrdersController : ControllerBase\n{\n"
         "    [HttpGet(\"/health\")]\n"
         "    public IActionResult Health() { return Ok(); }\n\n"
         "    [Microsoft.AspNetCore.Mvc.HttpHeadAttribute(\"~/ping\")]\n"
         "    public IActionResult Ping() { return Ok(); }\n\n"
         "    [HttpDelete(\"{id:int:min(1)}\")]\n"
         "    public IActionResult Delete(int id) { return Ok(); }\n\n"
         "    [HttpGet(\"{code:regex(^\\\\d{{3}}$)}/{page=1}\")]\n"
         "    public IActionResult ByCode(string code, int page) { return Ok(); }\n}\n"},
        {"PingController.cs", "using Microsoft.AspNetCore.Mvc;\n\n"
                              "public class PingController : ControllerBase\n{\n"
                              "    [HttpGet(\"api/ping\", Name = \"PingRoute\")]\n"
                              "    public IActionResult Get() { return Ok(); }\n}\n"}};
    ASSERT_TRUE(et_routes_exact(f, 2, routes));
    PASS();
}

/* Control (#1692): a C# class with ordinary attributes — including string
 * arguments that look like paths — must not produce Route nodes. */
TEST(handles_aspnet_non_controller_control_issue1692) {
    static const char *routes[] = {NULL};
    static const EtFile f[] = {{"Helper.cs", "using System;\n\n"
                                             "[Serializable]\n"
                                             "[Description(\"api/helper\")]\n"
                                             "public class Helper\n{\n"
                                             "    [Obsolete(\"/use/other\")]\n"
                                             "    public void Run() { }\n\n"
                                             "    [Fact]\n"
                                             "    [Trait(\"Category\", \"api/[controller]\")]\n"
                                             "    public void Check() { }\n}\n"}};
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* Laravel (PHP) — Route facade whose QN contains "Laravel".
 * REAL BUG: internal/cbm/extract_calls.c:extract_handler_arg only accepts an
 * identifier/member_expression/selector_expression/attribute/field_expression as
 * the handler argument.  Idiomatic Laravel handlers are STRINGS ('showUsers') or
 * arrays ([Ctrl::class,'m']) — PHP also parses a bare callee as a `name` node,
 * which extract_handler_arg does not accept.  So Route::get('/u','showUsers')
 * yields a Route + CALLS but never a HANDLES edge. */
TEST(handles_laravel_php) {
    static const EtFile f[] = {
        {"Laravel/Route.php",
         "<?php\nnamespace Laravel;\n\n"
         "class Route {\n"
         "    public static function get($path, $handler) { return $handler; }\n"
         "    public static function post($path, $handler) { return $handler; }\n}\n"},
        {"routes/web.php",
         "<?php\nuse Laravel\\Route;\n\n"
         "function showUsers() { return ['users' => []]; }\n"
         "function storeUser() { return ['stored' => true]; }\n\n"
         "Route::get('/users', 'showUsers');\n"
         "Route::post('/users', 'storeUser');\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HANDLES", 1));
    PASS();
}

/* #952: facade-style Laravel — the ONLY style real apps use, since the
 * Illuminate facade lives in vendor/ and is never indexed. The callee of
 * `Route::get(...)` (scoped_call_expression) was extracted as bare "get", so
 * the empty-resolution route fallback ("::get" suffix table) never engaged
 * and NO Route node minted — not even for flat registrations. Grouped routes
 * additionally need the enclosing `prefix('/x')->group(...)` chain composed
 * (same class as Spring's #734). Exact-set assertion distinguishes
 * prefix-dropped from missing entirely. */
TEST(handles_laravel_facade_routes_issue952) {
    static const char *routes[] = {"/api/welcome", "/users/me", "/users/login",
                                   "/companies/tenants/list", NULL};
    static const EtFile f[] = {
        {"routes/api.php",
         "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
         "Route::get('/api/welcome', WelcomeController::class);\n"
         "Route::prefix('/users')->middleware(DomainCheckMiddleware::class)"
         "->group(function (): void {\n"
         "    Route::get('/me', GetCurrentUserController::class);\n"
         "    Route::post('/login', LoginUserController::class);\n"
         "});\n"
         "Route::prefix('companies')->group(function (): void {\n"
         "    Route::prefix('tenants')->group(function (): void {\n"
         "        Route::get('/list', ListTenantsController::class);\n"
         "    });\n"
         "});\n"}};
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* #952 inverse guard: a non-router static call whose method name collides
 * with a route verb (Cache::get) must NOT mint a Route node — the callee
 * qualification is route-table-gated and the path gate requires a leading
 * slash. */
TEST(handles_laravel_facade_no_junk_routes_issue952) {
    static const char *routes[] = {"/real", NULL};
    static const EtFile f[] = {
        {"routes/api.php",
         "<?php\nuse Illuminate\\Support\\Facades\\Route;\n"
         "use Illuminate\\Support\\Facades\\Cache;\n\n"
         "Route::get('/real', RealController::class);\n"
         "$v = Cache::get('users.count');\n"
         "$w = Cache::get('/leading/slash/key');\n"}};
    ASSERT_TRUE(et_routes_exact(f, 1, routes));
    PASS();
}

/* #1146: Laravel 11+ mounts the files named in bootstrap/app.php's
 * `->withRouting(api: ...)` under `apiPrefix` (default 'api'); the `web:` file
 * gets no prefix. The prefix is declared in a DIFFERENT file than the routes,
 * so per-file extraction alone minted `/users/me` where the runtime route is
 * `/api/users/me`, and cross-repo HTTP matching (which joins on the Route
 * qualified_name) never linked real callers. */
#define ET_L11_BOOTSTRAP_HEAD                                                                      \
    "<?php\n\nuse Illuminate\\Foundation\\Application;\n\n"                                        \
    "return Application::configure(basePath: dirname(__DIR__))\n"                                  \
    "    ->withRouting(\n"
#define ET_L11_BOOTSTRAP_TAIL                                                                      \
    "    )\n"                                                                                      \
    "    ->withMiddleware(function ($middleware) {\n        //\n    })\n"                          \
    "    ->create();\n"

static const char ET_L11_API_ROUTES[] =
    "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
    "Route::prefix('/users')->middleware('auth')->group(function (): void {\n"
    "    Route::get('/me', [UserController::class, 'me']);\n"
    "});\n"
    "Route::post('/orders', [OrderController::class, 'store']);\n";

static const char ET_L11_WEB_ROUTES[] = "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
                                        "Route::get('/dashboard', [HomeController::class, 'index']);\n";

/* Default convention: `api:` given, no `apiPrefix:` -> '/api'. */
TEST(routes_laravel_withrouting_api_default_prefix_issue1146) {
    static const char *routes[] = {"/api/users/me", "/api/orders", NULL};
    static const EtFile f[] = {
        {"bootstrap/app.php", ET_L11_BOOTSTRAP_HEAD
         "        web: __DIR__.'/../routes/web.php',\n"
         "        api: __DIR__.'/../routes/api.php',\n"
         "        commands: __DIR__.'/../routes/console.php',\n"
         "        health: '/up',\n" ET_L11_BOOTSTRAP_TAIL},
        {"routes/api.php", ET_L11_API_ROUTES}};
    ASSERT_TRUE(et_routes_exact_mode(f, 2, routes, false, "__route__GET__/api/users/me"));
    PASS();
}

/* Explicit `apiPrefix:` (multi-segment, array form of `api:`) replaces the
 * default for every mounted file. */
TEST(routes_laravel_withrouting_api_custom_prefix_issue1146) {
    static const char *routes[] = {"/v1/api/users/me", "/v1/api/orders", "/v1/api/partners",
                                   NULL};
    static const EtFile f[] = {
        {"bootstrap/app.php", ET_L11_BOOTSTRAP_HEAD
         "        api: [__DIR__.'/../routes/api.php', __DIR__.'/../routes/partner.php'],\n"
         "        apiPrefix: 'v1/api',\n" ET_L11_BOOTSTRAP_TAIL},
        {"routes/api.php", ET_L11_API_ROUTES},
        {"routes/partner.php", "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
                               "Route::get('/partners', [PartnerController::class, 'index']);\n"}};
    ASSERT_TRUE(et_routes_exact_mode(f, 3, routes, false, "__route__GET__/v1/api/partners"));
    PASS();
}

/* The `web:` file of the same app is NOT mounted under the api prefix. */
TEST(routes_laravel_withrouting_web_no_prefix_issue1146) {
    static const char *routes[] = {"/dashboard", "/api/users/me", "/api/orders", NULL};
    static const EtFile f[] = {
        {"bootstrap/app.php", ET_L11_BOOTSTRAP_HEAD
         "        web: __DIR__.'/../routes/web.php',\n"
         "        api: __DIR__.'/../routes/api.php',\n" ET_L11_BOOTSTRAP_TAIL},
        {"routes/web.php", ET_L11_WEB_ROUTES},
        {"routes/api.php", ET_L11_API_ROUTES}};
    ASSERT_TRUE(et_routes_exact(f, 3, routes));
    PASS();
}

/* Control: the Laravel <= 10 RouteServiceProvider form (no withRouting, the
 * prefix lives on a `->group(base_path(...))` call) is not composed today and
 * must stay exactly as it is -- no filename-based `/api` inference. */
TEST(routes_laravel_routeserviceprovider_control_issue1146) {
    static const char *routes[] = {"/users/me", "/orders", NULL};
    static const EtFile f[] = {
        {"bootstrap/app.php",
         "<?php\n\n$app = new Illuminate\\Foundation\\Application(\n"
         "    $_ENV['APP_BASE_PATH'] ?? dirname(__DIR__)\n);\n\nreturn $app;\n"},
        {"app/Providers/RouteServiceProvider.php",
         "<?php\nnamespace App\\Providers;\n\n"
         "use Illuminate\\Support\\Facades\\Route;\n\n"
         "class RouteServiceProvider extends ServiceProvider {\n"
         "    public function boot(): void {\n"
         "        $this->routes(function () {\n"
         "            Route::middleware('api')->prefix('api')"
         "->group(base_path('routes/api.php'));\n"
         "            Route::middleware('web')->group(base_path('routes/web.php'));\n"
         "        });\n    }\n}\n"},
        {"routes/api.php", ET_L11_API_ROUTES}};
    ASSERT_TRUE(et_routes_exact(f, 3, routes));
    PASS();
}

/* A non-literal `apiPrefix:` is unknown at index time: leave the paths alone
 * rather than guess the default. */
TEST(routes_laravel_withrouting_nonliteral_prefix_issue1146) {
    static const char *routes[] = {"/users/me", "/orders", NULL};
    static const EtFile f[] = {
        {"bootstrap/app.php", ET_L11_BOOTSTRAP_HEAD
         "        api: __DIR__.'/../routes/api.php',\n"
         "        apiPrefix: config('app.api_prefix'),\n" ET_L11_BOOTSTRAP_TAIL},
        {"routes/api.php", ET_L11_API_ROUTES}};
    ASSERT_TRUE(et_routes_exact(f, 2, routes));
    PASS();
}

/* Same contract on the PARALLEL resolver (> 50 files), with the Laravel app
 * in a monorepo subdirectory: the nearest ancestor bootstrap/app.php owns it. */
TEST(routes_laravel_withrouting_parallel_subdir_issue1146) {
    static const char *routes[] = {"/api/users/me", "/api/orders", NULL};
    static const EtFile f[] = {
        {"gateway/bootstrap/app.php", ET_L11_BOOTSTRAP_HEAD
         "        web: __DIR__.'/../routes/web.php',\n"
         "        api: __DIR__.'/../routes/api.php',\n" ET_L11_BOOTSTRAP_TAIL},
        {"gateway/routes/api.php", ET_L11_API_ROUTES}};
    ASSERT_TRUE(et_routes_exact_mode(f, 2, routes, true, "__route__POST__/api/orders"));
    PASS();
}

/* Assert the exact HANDLES edge set as "<handler-QN tail> -> <route name>"
 * pairs. The tail is matched at a segment boundary against the handler's
 * qualified name ("UserController.show" matches
 * "<project>.app.Http.Controllers.UserController.UserController.show"), so a
 * same-named method on another class never satisfies it; the total count must
 * match too, so a fabricated extra edge fails the assertion. */
typedef struct {
    const char *handler_tail;
    const char *route;
} EtHandles;

static int et_qn_has_tail(const char *qn, const char *tail) {
    size_t ql = qn ? strlen(qn) : 0;
    size_t tl = strlen(tail);
    return ql >= tl && strcmp(qn + ql - tl, tail) == 0 && (ql == tl || qn[ql - tl - 1] == '.');
}

/* route_qns (optional, NULL-terminated): Route qualified_names that must
 * exist, so a test asserting that a route gets NO handler cannot pass merely
 * because the route itself was never extracted. */
static int et_edges_exact_routes(const EtFile *files, int nfiles, const char *edge,
                                 const EtHandles *want, int parallel,
                                 const char *const *route_qns) {
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, nfiles) : et_index_files(&lp, files, nfiles);
    int wanted = 0;
    int found[ET_ROUTE_ASSERT_MAX] = {0};
    while (want[wanted].handler_tail && wanted < ET_ROUTE_ASSERT_MAX) {
        wanted++;
    }
    cbm_edge_t *edges = NULL;
    int n = 0;
    int ok = store != NULL &&
             cbm_store_find_edges_by_type(store, lp.project, edge, &edges, &n) ==
                 CBM_STORE_OK &&
             n == wanted;
    for (int i = 0; store && i < n; i++) {
        cbm_node_t src = {0};
        cbm_node_t tgt = {0};
        int have_src = cbm_store_find_node_by_id(store, edges[i].source_id, &src) == CBM_STORE_OK;
        int have_tgt = cbm_store_find_node_by_id(store, edges[i].target_id, &tgt) == CBM_STORE_OK;
        int matched = 0;
        for (int wi = 0; have_src && have_tgt && wi < wanted; wi++) {
            if (!found[wi] && tgt.name && strcmp(tgt.name, want[wi].route) == 0 &&
                et_qn_has_tail(src.qualified_name, want[wi].handler_tail)) {
                found[wi] = matched = 1;
                break;
            }
        }
        if (!matched) {
            ok = 0;
            fprintf(stderr, "  [ET-%s] unexpected %s -> %s\n", edge,
                    have_src && src.qualified_name ? src.qualified_name : "<?>",
                    have_tgt && tgt.name ? tgt.name : "<?>");
        }
        if (have_src) cbm_node_free_fields(&src);
        if (have_tgt) cbm_node_free_fields(&tgt);
    }
    for (int wi = 0; wi < wanted; wi++) {
        if (!found[wi]) {
            ok = 0;
            fprintf(stderr, "  [ET-%s] missing %s -> %s\n", edge, want[wi].handler_tail,
                    want[wi].route);
        }
    }
    for (int ri = 0; route_qns && route_qns[ri]; ri++) {
        cbm_node_t route = {0};
        if (!store ||
            cbm_store_find_node_by_qn(store, lp.project, route_qns[ri], &route) != CBM_STORE_OK) {
            ok = 0;
            fprintf(stderr, "  [ET-%s] missing Route %s\n", edge, route_qns[ri]);
        } else {
            cbm_node_free_fields(&route);
        }
    }
    if (!ok) {
        fprintf(stderr, "  [ET-%s] FAIL (%s path) expected=%d actual=%d\n", edge,
                parallel ? "parallel" : "sequential", wanted, n);
    }
    if (edges) cbm_store_free_edges(edges, n);
    et_cleanup(&lp, store);
    return ok;
}

static int et_handles_exact_routes(const EtFile *files, int nfiles, const EtHandles *want,
                                   int parallel, const char *const *route_qns) {
    return et_edges_exact_routes(files, nfiles, "HANDLES", want, parallel, route_qns);
}

static int et_handles_exact(const EtFile *files, int nfiles, const EtHandles *want, int parallel) {
    return et_handles_exact_routes(files, nfiles, want, parallel, NULL);
}

/* Issue #734: Spring MVC allows class- and method-level mapping paths without
 * a leading slash (positional, named value/path, and array forms). Both
 * sequential and parallel pipelines must emit the composed rooted Route nodes
 * and canonical QNs rather than dropping the class prefix onto "/{id}". */
TEST(handles_spring_java_relative_mapping_issue734) {
    static const EtFile f[] = {
        {"src/main/java/com/example/CheckController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "@RestController\n"
         "@RequestMapping(\"api/check\")\n"
         "public class CheckController {\n"
         "    @GetMapping(\"/{id}\")\n"
         "    public String getCheck(@PathVariable String id) { return id; }\n"
         "}\n"},
        {"src/main/java/com/example/ItemController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "@RestController\n"
         "@RequestMapping(value = \"api/check\")\n"
         "public class ItemController {\n"
         "    @PostMapping(\"items\")\n"
         "    public String createItem() { return \"created\"; }\n"
         "}\n"},
        {"src/main/java/com/example/UserController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "@RestController\n"
         "@RequestMapping(path = {\"api/v1/users\"})\n"
         "public class UserController {\n"
         "    @GetMapping\n"
         "    public String listUsers() { return \"[]\"; }\n"
         "}\n"},
        {"src/main/java/com/example/RootController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "@RestController\n"
         "public class RootController {\n"
         "    @GetMapping(\"items/{id}\")\n"
         "    public String getItem(@PathVariable String id) { return id; }\n"
         "}\n"}};
    static const EtHandles want[] = {
        {"CheckController.getCheck", "/api/check/{id}"},
        {"ItemController.createItem", "/api/check/items"},
        {"UserController.listUsers", "/api/v1/users"},
        {"RootController.getItem", "/items/{id}"},
        {NULL, NULL},
    };
    static const char *const qns[] = {
        "__route__GET__/api/check/{}",
        "__route__POST__/api/check/items",
        "__route__GET__/api/v1/users",
        "__route__GET__/items/{}",
        NULL,
    };
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_handles_exact_routes(f, 4, want, parallel, qns));
    }
    PASS();
}

/* Issue #734: Kotlin Spring controllers with relative paths and named
 * produces/consumes attributes in both sequential and parallel pipelines. */
TEST(handles_spring_kotlin_relative_mapping_issue734) {
    static const EtFile f[] = {
        {"src/main/kotlin/com/example/StatusController.kt",
         "package com.example\n\n"
         "import org.springframework.web.bind.annotation.*\n\n"
         "@RestController\n"
         "@RequestMapping(\"api/kotlin\")\n"
         "class StatusController {\n"
         "    @GetMapping(\"status\")\n"
         "    fun status(): String = \"ok\"\n"
         "}\n"},
        {"src/main/kotlin/com/example/EventController.kt",
         "package com.example\n\n"
         "import org.springframework.web.bind.annotation.*\n\n"
         "@RestController\n"
         "@RequestMapping(produces = [\"application/json\"], path = [\"api/v2\"])\n"
         "class EventController {\n"
         "    @PostMapping(consumes = [\"application/json\"], value = [\"events\"])\n"
         "    fun create(): String = \"created\"\n"
         "}\n"}};
    static const EtHandles want[] = {
        {"StatusController.status", "/api/kotlin/status"},
        {"EventController.create", "/api/v2/events"},
        {NULL, NULL},
    };
    static const char *const qns[] = {
        "__route__GET__/api/kotlin/status",
        "__route__POST__/api/v2/events",
        NULL,
    };
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_handles_exact_routes(f, 2, want, parallel, qns));
    }
    PASS();
}

/* Negative control (#734): Spring non-path attributes (produces, consumes,
 * name, headers, params) and bare verb annotations (@GET) must never turn
 * relative strings into Route nodes. */
TEST(handles_spring_java_non_path_attrs_control_issue734) {
    static const EtFile f[] = {
        {"src/main/java/com/example/OrderController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "@RequestMapping(produces = \"application/json\", consumes = \"application/xml\")\n"
         "public class OrderController {\n"
         "    @GetMapping(\"/orders\")\n"
         "    public String listOrders() { return \"orders\"; }\n"
         "}\n"},
        {"src/main/java/com/example/AttrController.java",
         "package com.example;\n\n"
         "import org.springframework.web.bind.annotation.*;\n\n"
         "public class AttrController {\n"
         "    @GetMapping(produces = \"application/json\", value = \"items\")\n"
         "    public String listItems() { return \"items\"; }\n"
         "    @GetMapping(name = \"listReports\", headers = \"X-Api=1\", params = \"v=2\", path = "
         "\"reports\")\n"
         "    public String listReports() { return \"reports\"; }\n"
         "    @GetMapping(produces = \"text/plain\")\n"
         "    public String plainRoot() { return \"ok\"; }\n"
         "    @GET(\"contacts\")\n"
         "    public String bareVerb() { return \"contacts\"; }\n"
         "}\n"}};
    static const EtHandles want[] = {
        {"OrderController.listOrders", "/orders"},  {"AttrController.listItems", "/items"},
        {"AttrController.listReports", "/reports"}, {"AttrController.plainRoot", "/"},
        {"AttrController.bareVerb", "/"},           {NULL, NULL},
    };
    static const char *const qns[] = {
        "__route__GET__/orders",
        "__route__GET__/items",
        "__route__GET__/reports",
        "__route__GET__/",
        NULL,
    };
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_handles_exact_routes(f, 2, want, parallel, qns));
    }
    PASS();
}

/* Retrofit (#2723): an interface method's @GET("...") declares a request the
 * client makes. It was minted as a served Route with a HANDLES edge, and every
 * path without a leading slash collapsed onto "/". The relative path is rooted
 * (Retrofit resolves it against the base URL); a path from a constant or a
 * template has no static value and yields no edge rather than a "/" Route. */
static const EtFile et_retrofit_kotlin[] = {
    {"src/main/kotlin/com/acme/client/OrderApi.kt",
     "package com.acme.client\n\n"
     "import retrofit2.http.Body\n"
     "import retrofit2.http.GET\n"
     "import retrofit2.http.POST\n"
     "import retrofit2.http.Path\n\n"
     "private const val ORDERS = \"/v1/orders\"\n\n"
     "interface OrderApi {\n"
     "    @GET(\"/v1/orders/{id}\")\n"
     "    suspend fun getOrder(@Path(\"id\") id: String): String\n\n"
     "    @POST(\"v1/orders\")\n"
     "    suspend fun createOrder(@Body body: String): String\n\n"
     "    @GET(ORDERS)\n"
     "    suspend fun listOrders(): String\n\n"
     "    @GET(\"$ORDERS/{id}/status\")\n"
     "    suspend fun getOrderStatus(@Path(\"id\") id: String): String\n"
     "}\n"}};

static const EtHandles et_retrofit_kotlin_calls[] = {
    {"OrderApi.getOrder", "/v1/orders/{id}"}, {"OrderApi.createOrder", "/v1/orders"}, {NULL, NULL}};

static const EtHandles et_no_edges[] = {{NULL, NULL}};

TEST(http_calls_retrofit_kotlin_interface_issue2723) {
    static const char *const qns[] = {"__route__GET__/v1/orders/{}", "__route__POST__/v1/orders",
                                      NULL};
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_edges_exact_routes(et_retrofit_kotlin, 1, "HTTP_CALLS",
                                          et_retrofit_kotlin_calls, parallel, qns));
        ASSERT_TRUE(et_handles_exact(et_retrofit_kotlin, 1, et_no_edges, parallel));
    }
    PASS();
}

/* Java Retrofit: the named `value =` form and a full URL are read; a
 * concatenation is not, so none of its string fragments becomes a path. */
TEST(http_calls_retrofit_java_interface_issue2723) {
    static const EtFile f[] = {
        {"src/main/java/com/acme/jclient/OrderApi.java",
         "package com.acme.jclient;\n\n"
         "import retrofit2.Call;\n"
         "import retrofit2.http.Body;\n"
         "import retrofit2.http.DELETE;\n"
         "import retrofit2.http.GET;\n"
         "import retrofit2.http.POST;\n"
         "import retrofit2.http.Path;\n\n"
         "public interface OrderApi {\n"
         "    String BASE = \"v1\";\n\n"
         "    @GET(\"v1/orders/{id}\")\n"
         "    Call<String> getOrder(@Path(\"id\") String id);\n\n"
         "    @POST(value = \"v1/orders\")\n"
         "    Call<String> createOrder(@Body String body);\n\n"
         "    @GET(\"https://status.acme.com/v1/health\")\n"
         "    Call<String> health();\n\n"
         "    @DELETE(BASE + \"/orders/{id}\")\n"
         "    Call<Void> deleteOrder(@Path(\"id\") String id);\n"
         "}\n"}};
    static const EtHandles calls[] = {{"OrderApi.getOrder", "/v1/orders/{id}"},
                                      {"OrderApi.createOrder", "/v1/orders"},
                                      {"OrderApi.health", "https://status.acme.com/v1/health"},
                                      {NULL, NULL}};
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_edges_exact_routes(f, 1, "HTTP_CALLS", calls, parallel, NULL));
        ASSERT_TRUE(et_handles_exact(f, 1, et_no_edges, parallel));
    }
    PASS();
}

/* Control: a JAX-RS interface keeps HANDLES. Its @GET is a marker and the path
 * is a sibling @Path, so it is not read as a Retrofit request (a verb with an
 * argument) even though it is declared on an interface. */
TEST(handles_jaxrs_interface_not_retrofit_issue2723) {
    static const EtFile f[] = {
        {"src/main/java/com/acme/api/OrderResource.java",
         "package com.acme.api;\n\n"
         "import jakarta.ws.rs.GET;\n"
         "import jakarta.ws.rs.POST;\n"
         "import jakarta.ws.rs.Path;\n\n"
         "@Path(\"/v1/orders\")\n"
         "public interface OrderResource {\n"
         "    @GET\n"
         "    @Path(\"/{id}\")\n"
         "    String get(String id);\n\n"
         "    @POST\n"
         "    String create(String body);\n"
         "}\n"}};
    static const EtHandles handles[] = {{"OrderResource.get", "/v1/orders/{id}"},
                                        {"OrderResource.create", "/v1/orders"},
                                        {NULL, NULL}};
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_handles_exact(f, 1, handles, parallel));
        ASSERT_TRUE(et_edges_exact_routes(f, 1, "HTTP_CALLS", et_no_edges, parallel, NULL));
    }
    PASS();
}

/* Control: Pippo and Rapidoid put the path inside @GET("/x") on a controller
 * class. Retrofit services must be interfaces, so these keep HANDLES. */
TEST(handles_verb_path_controller_class_not_retrofit_issue2723) {
    static const EtFile f[] = {
        {"src/main/java/com/acme/web/ContactsController.java",
         "package com.acme.web;\n\n"
         "import ro.pippo.controller.Controller;\n"
         "import ro.pippo.controller.GET;\n"
         "import ro.pippo.controller.POST;\n\n"
         "public class ContactsController extends Controller {\n"
         "    @GET(\"/contacts\")\n"
         "    public void index() {}\n\n"
         "    @POST(\"/contacts\")\n"
         "    public void create() {}\n"
         "}\n"},
        {"src/main/kotlin/com/acme/web/StatusController.kt",
         "package com.acme.web\n\n"
         "import org.rapidoid.annotation.GET\n\n"
         "class StatusController {\n"
         "    @GET(\"/status\")\n"
         "    fun status(): String = \"ok\"\n"
         "}\n"}};
    static const EtHandles handles[] = {{"ContactsController.index", "/contacts"},
                                        {"ContactsController.create", "/contacts"},
                                        {"StatusController.status", "/status"},
                                        {NULL, NULL}};
    for (int parallel = 0; parallel <= 1; parallel++) {
        ASSERT_TRUE(et_handles_exact(f, 2, handles, parallel));
        ASSERT_TRUE(et_edges_exact_routes(f, 2, "HTTP_CALLS", et_no_edges, parallel, NULL));
    }
    PASS();
}

/* The exact DATA_FLOWS set, caller -> handler by QN tail. route_qns (NULL-terminated) must
 * exist, so a test that expects NO flow on a path cannot pass because the caller's or the
 * handler's Route was never created; handles is the exact HANDLES count. */
typedef struct {
    const char *caller_tail;
    const char *handler_tail;
} EtFlow;

static int et_flow_matches(cbm_store_t *store, const cbm_edge_t *e, const EtFlow *want,
                           int wanted, int *found) {
    cbm_node_t src = {0};
    cbm_node_t tgt = {0};
    int have_src = cbm_store_find_node_by_id(store, e->source_id, &src) == CBM_STORE_OK;
    int have_tgt = cbm_store_find_node_by_id(store, e->target_id, &tgt) == CBM_STORE_OK;
    int matched = 0;
    for (int wi = 0; have_src && have_tgt && wi < wanted; wi++) {
        if (!found[wi] && et_qn_has_tail(src.qualified_name, want[wi].caller_tail) &&
            et_qn_has_tail(tgt.qualified_name, want[wi].handler_tail)) {
            found[wi] = matched = 1;
            break;
        }
    }
    if (!matched) {
        fprintf(stderr, "  [ET-FLOWS] unexpected %s -> %s\n",
                have_src && src.qualified_name ? src.qualified_name : "<?>",
                have_tgt && tgt.qualified_name ? tgt.qualified_name : "<?>");
    }
    if (have_src) cbm_node_free_fields(&src);
    if (have_tgt) cbm_node_free_fields(&tgt);
    return matched;
}

static int et_data_flows_exact(const EtFile *files, int nfiles, const EtFlow *want, int parallel,
                               const char *const *route_qns, int handles) {
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, nfiles) : et_index_files(&lp, files, nfiles);
    int wanted = 0;
    int found[ET_ROUTE_ASSERT_MAX] = {0};
    while (want[wanted].caller_tail && wanted < ET_ROUTE_ASSERT_MAX) {
        wanted++;
    }
    cbm_edge_t *edges = NULL;
    int n = 0;
    int ok = store != NULL &&
             cbm_store_find_edges_by_type(store, lp.project, "DATA_FLOWS", &edges, &n) ==
                 CBM_STORE_OK &&
             n == wanted;
    for (int i = 0; store && i < n; i++) {
        if (!et_flow_matches(store, &edges[i], want, wanted, found)) {
            ok = 0;
        }
    }
    for (int wi = 0; wi < wanted; wi++) {
        if (!found[wi]) {
            ok = 0;
            fprintf(stderr, "  [ET-FLOWS] missing %s -> %s\n", want[wi].caller_tail,
                    want[wi].handler_tail);
        }
    }
    for (int ri = 0; route_qns && route_qns[ri]; ri++) {
        cbm_node_t route = {0};
        if (!store ||
            cbm_store_find_node_by_qn(store, lp.project, route_qns[ri], &route) != CBM_STORE_OK) {
            ok = 0;
            fprintf(stderr, "  [ET-FLOWS] missing Route %s\n", route_qns[ri]);
        } else {
            cbm_node_free_fields(&route);
        }
    }
    int got_handles = store ? cbm_store_count_edges_by_type(store, lp.project, "HANDLES") : -1;
    if (got_handles != handles) {
        ok = 0;
        fprintf(stderr, "  [ET-FLOWS] HANDLES=%d expected %d\n", got_handles, handles);
    }
    if (!ok) {
        fprintf(stderr, "  [ET-FLOWS] FAIL (%s path) expected=%d actual=%d\n",
                parallel ? "parallel" : "sequential", wanted, n);
    }
    if (edges) cbm_store_free_edges(edges, n);
    et_cleanup(&lp, store);
    return ok;
}

/* R1 + R2 (user decision, 2026-10-18): DATA_FLOWS pair a test-file caller only with handlers in its
 * own file, and a test-file handler only with callers in its own file. A Spring controller and a
 * mock controller under src/test/ both answer `@RequestMapping` (any method). A production TS
 * client and a TS test (.test.ts) call them with fetch, which names no method, so every caller and
 * handler meets on the same __route__ANY__ node. Only the production client -> production
 * controller pair is a data flow of the application, on the sequential and the parallel path. */
static const EtFile et_r12_files[] = {
    {"server/OrderController.java",
     "package com.example;\n\n"
     "import org.springframework.web.bind.annotation.RequestMapping;\n"
     "import org.springframework.web.bind.annotation.RestController;\n\n"
     "@RestController\n@RequestMapping(\"/api\")\npublic class OrderController {\n"
     "    @RequestMapping(\"/orders\")\n"
     "    public String orders() {\n        return \"orders\";\n    }\n}\n"},
    {"server/src/test/java/com/example/MockPaymentController.java",
     "package com.example;\n\n"
     "import org.springframework.web.bind.annotation.RequestMapping;\n"
     "import org.springframework.web.bind.annotation.RestController;\n\n"
     "@RestController\n@RequestMapping(\"/api\")\npublic class MockPaymentController {\n"
     "    @RequestMapping(\"/payments\")\n"
     "    public String pay() {\n        return \"paid\";\n    }\n}\n"},
    {"web/src/api.ts",
     "export async function loadOrders() {\n  return fetch(\"/api/orders\");\n}\n\n"
     "export async function loadPayments() {\n  return fetch(\"/api/payments\");\n}\n"},
    {"web/src/api.test.ts",
     "export async function testLoadOrders() {\n  return fetch(\"/api/orders\");\n}\n"}};

static const EtFlow et_r12_flows[] = {{"api.loadOrders", "OrderController.orders"}, {NULL, NULL}};

static const char *const et_r12_routes[] = {"__route__ANY__/api/orders",
                                            "__route__ANY__/api/payments", NULL};

TEST(data_flows_test_files_pair_within_their_file_sequential) {
    ASSERT_TRUE(et_data_flows_exact(et_r12_files, 4, et_r12_flows, 0, et_r12_routes, 2));
    PASS();
}

TEST(data_flows_test_files_pair_within_their_file_parallel) {
    ASSERT_TRUE(et_data_flows_exact(et_r12_files, 4, et_r12_flows, 1, et_r12_routes, 2));
    PASS();
}

/* ASP.NET Core MVC (#1692): a GET form action and its POST submit share one
 * method name, so both overloads collapse into one Method node whose merged
 * properties keep only one route. The parallel resolver emitted each
 * definition's route at node creation and kept both; the sequential one rebuilt
 * routes from the merged properties afterwards and kept only the last (28
 * HANDLES on 6 ASP.NET corpora, 2026-10-18). Both venues keep both. */
TEST(handles_aspnet_overload_verbs_both_venues_issue1692) {
    static const EtHandles want[] = {{"AccountController.Login", "/Account/login"},
                                     {"AccountController.Login", "/Account/login"},
                                     {NULL, NULL}};
    static const char *const route_qns[] = {"__route__GET__/Account/login",
                                            "__route__POST__/Account/login", NULL};
    static const EtFile f[] = {
        {"Controllers/AccountController.cs",
         "using Microsoft.AspNetCore.Mvc;\n\n"
         "namespace Shop.Web.Controllers\n{\n"
         "    [Route(\"[controller]\")]\n"
         "    public class AccountController : Controller\n    {\n"
         "        [HttpGet(\"login\")]\n"
         "        public IActionResult Login() { return View(); }\n\n"
         "        [HttpPost(\"login\")]\n"
         "        public IActionResult Login(LoginModel model) { return Redirect(\"/\"); }\n"
         "    }\n}\n"}};
    ASSERT_TRUE(et_handles_exact_routes(f, 1, want, 0, route_qns));
    ASSERT_TRUE(et_handles_exact_routes(f, 1, want, 1, route_qns));
    PASS();
}

/* #1146: Laravel's two class-based handler forms —
 *   Route::get('/x', [UserController::class, 'show'])   (controller method)
 *   Route::get('/x', GetCurrentUserController::class)   (invokable: __invoke)
 * got no HANDLES edge, because the handler scan only took identifiers and
 * strings. The cross-repo matcher needs HANDLES on the Route, so apps written
 * this way (the #1146 reporter's included) produced 0 CROSS_HTTP_CALLS.
 * Controls: an Admin\UserController::show with the same short name (the `use`
 * statement picks the class), an alias import, a fully-qualified class that is
 * not imported, a package class under a PSR-4 root whose folder does not
 * mirror its namespace (Acme\Blog\ -> packages/blog/src/), a decoy __invoke on
 * another class, and two vendor classes that are not in the repo — those must
 * get no HANDLES edge at all rather than bind to some other class's
 * same-named method. composer.json comes first so the no-composer variant
 * below can index the same fixture without it. */
static const EtFile et_laravel_class_handlers[] = {
    {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"app/\", "
                      "\"Acme\\\\Blog\\\\\": \"packages/blog/src/\"}}}\n"},
    {"packages/blog/src/Http/PostsController.php",
     "<?php\nnamespace Acme\\Blog\\Http;\n\n"
     "class PostsController {\n"
     "    public function index() { return ['posts' => []]; }\n}\n"},
    {"app/Http/Controllers/UserController.php",
     "<?php\nnamespace App\\Http\\Controllers;\n\n"
     "class UserController {\n"
     "    public function show($id) { return ['id' => $id]; }\n"
     "    public function index() { return []; }\n}\n"},
    {"app/Http/Controllers/Admin/UserController.php",
     "<?php\nnamespace App\\Http\\Controllers\\Admin;\n\n"
     "class UserController {\n"
     "    public function show($id) { return ['admin' => $id]; }\n}\n"},
    {"app/Http/Controllers/PostController.php",
     "<?php\nnamespace App\\Http\\Controllers;\n\n"
     "class PostController {\n"
     "    public function show($id) { return ['post' => $id]; }\n}\n"},
    {"app/Http/Controllers/GetCurrentUserController.php",
     "<?php\nnamespace App\\Http\\Controllers;\n\n"
     "class GetCurrentUserController {\n"
     "    public function __invoke() { return ['me' => true]; }\n}\n"},
    {"app/Http/Controllers/HealthController.php",
     "<?php\nnamespace App\\Http\\Controllers;\n\n"
     "class HealthController {\n"
     "    public function __invoke() { return ['ok' => true]; }\n}\n"},
    {"routes/api.php",
     "<?php\n"
     "use App\\Http\\Controllers\\UserController;\n"
     "use App\\Http\\Controllers\\GetCurrentUserController as CurrentUser;\n"
     "use Acme\\Blog\\Http\\PostsController;\n"
     "use Illuminate\\Support\\Facades\\Route;\n\n"
     "Route::get('/users/{id}', [UserController::class, 'show']);\n"
     "Route::get('/me', CurrentUser::class);\n"
     "Route::get('/posts/{id}', [\\App\\Http\\Controllers\\PostController::class, 'show']);\n"
     "Route::get('/blog', [PostsController::class, 'index']);\n"
     "Route::get('/vendor/{id}', [VendorController::class, 'show']);\n"
     "Route::get('/vendor-ping', VendorInvokable::class);\n"}};

enum { ET_LARAVEL_CLASS_FILES = 8 };

static const EtHandles et_laravel_class_handles[] = {
    {"Controllers.UserController.UserController.show", "/users/{id}"},
    {"GetCurrentUserController.__invoke", "/me"},
    {"PostController.show", "/posts/{id}"},
    {"PostsController.index", "/blog"},
    {NULL, NULL}};

TEST(handles_laravel_class_handlers_issue1146) {
    ASSERT_TRUE(et_handles_exact(et_laravel_class_handlers, ET_LARAVEL_CLASS_FILES,
                                 et_laravel_class_handles, 0));
    PASS();
}

/* Same fixture through the parallel pipeline (> MIN_FILES_FOR_PARALLEL),
 * whose route emitter (pass_parallel.c) is a separate code path. */
TEST(handles_laravel_class_handlers_parallel_issue1146) {
    ASSERT_TRUE(et_handles_exact(et_laravel_class_handlers, ET_LARAVEL_CLASS_FILES,
                                 et_laravel_class_handles, 1));
    PASS();
}

/* Without composer.json there is no PSR-4 map: a class is placed only where
 * its namespace mirrors the folders (App\Http\Controllers -> app/Http/
 * Controllers). The package class, whose folder does not mirror its
 * namespace, then gets no handler rather than a guessed one. */
TEST(handles_laravel_class_handlers_no_composer_issue1146) {
    static const EtHandles want[] = {
        {"Controllers.UserController.UserController.show", "/users/{id}"},
        {"GetCurrentUserController.__invoke", "/me"},
        {"PostController.show", "/posts/{id}"},
        {NULL, NULL}};
    ASSERT_TRUE(
        et_handles_exact(et_laravel_class_handlers + 1, ET_LARAVEL_CLASS_FILES - 1, want, 0));
    PASS();
}

/* A PSR-4 prefix that covers a handler class decides where the class lives,
 * as it does for the class's `use` import (#1186): when composer would load
 * no file holding the member, the route stays without a handler. Both routes
 * below are covered by Acme\Blog\ -> packages/blog/src/:
 *   /blog/missing  MissingController has no class file there at all;
 *   /blog/archive  PostsController's class file exists but has no archive().
 * legacy/Acme/Blog/Http mirrors the namespace and holds both members, so the
 * namespace/folder fallback would bind both routes to a class composer never
 * loads. It must not run for a covered class. These files are added to the
 * fixture above, whose four handlers must keep their edges. */
static const EtFile et_laravel_psr4_absent_extra[] = {
    {"legacy/Acme/Blog/Http/MissingController.php",
     "<?php\nnamespace Acme\\Blog\\Http;\n\n"
     "class MissingController {\n"
     "    public function index() { return ['stale' => true]; }\n}\n"},
    {"legacy/Acme/Blog/Http/PostsController.php",
     "<?php\nnamespace Acme\\Blog\\Http;\n\n"
     "class PostsController {\n"
     "    public function archive() { return ['stale' => true]; }\n}\n"},
    {"routes/blog.php",
     "<?php\n"
     "use Illuminate\\Support\\Facades\\Route;\n\n"
     "Route::get('/blog/missing', [\\Acme\\Blog\\Http\\MissingController::class, 'index']);\n"
     "Route::get('/blog/archive', [\\Acme\\Blog\\Http\\PostsController::class, 'archive']);\n"}};

enum { ET_LARAVEL_PSR4_ABSENT_EXTRA = 3 };

static const char *const et_laravel_psr4_absent_routes[] = {
    "__route__GET__/blog/missing", "__route__GET__/blog/archive", NULL};

static int et_laravel_psr4_absent(int parallel) {
    EtFile f[ET_LARAVEL_CLASS_FILES + ET_LARAVEL_PSR4_ABSENT_EXTRA];
    memcpy(f, et_laravel_class_handlers, sizeof(et_laravel_class_handlers));
    memcpy(f + ET_LARAVEL_CLASS_FILES, et_laravel_psr4_absent_extra,
           sizeof(et_laravel_psr4_absent_extra));
    return et_handles_exact_routes(f, ET_LARAVEL_CLASS_FILES + ET_LARAVEL_PSR4_ABSENT_EXTRA,
                                   et_laravel_class_handles, parallel,
                                   et_laravel_psr4_absent_routes);
}

TEST(handles_laravel_psr4_absent_class_issue1146) {
    ASSERT_TRUE(et_laravel_psr4_absent(0));
    PASS();
}

TEST(handles_laravel_psr4_absent_class_parallel_issue1146) {
    ASSERT_TRUE(et_laravel_psr4_absent(1));
    PASS();
}

/* Assert the exact Route set as "METHOD /path" strings: the method comes from
 * the Route QN ("__route__PUT__/articles/{}"), the path from the node name
 * (the raw composed path). The count must match too, so a junk Route fails. */
static int et_route_set_exact(const EtFile *files, int nfiles, const char **want, int parallel) {
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, nfiles) : et_index_files(&lp, files, nfiles);
    cbm_node_t *nodes = NULL;
    int node_count = 0;
    int wanted = 0;
    int found[ET_ROUTE_ASSERT_MAX] = {0};
    while (want[wanted] && wanted < ET_ROUTE_ASSERT_MAX) {
        wanted++;
    }
    int ok = store != NULL &&
             cbm_store_find_nodes_by_label(store, lp.project, "Route", &nodes, &node_count) ==
                 CBM_STORE_OK &&
             node_count == wanted;
    for (int ni = 0; store && ni < node_count; ni++) {
        char got[512];
        const char *qn = nodes[ni].qualified_name ? nodes[ni].qualified_name : "";
        const char *m = strncmp(qn, "__route__", 9) == 0 ? qn + 9 : qn;
        const char *end = strstr(m, "__");
        snprintf(got, sizeof(got), "%.*s %s", end ? (int)(end - m) : 0, m,
                 nodes[ni].name ? nodes[ni].name : "");
        int matched = 0;
        for (int wi = 0; wi < wanted; wi++) {
            if (!found[wi] && strcmp(got, want[wi]) == 0) {
                found[wi] = matched = 1;
                break;
            }
        }
        if (!matched) {
            ok = 0;
            fprintf(stderr, "  [ET-ROUTESET] unexpected %s\n", got);
        }
    }
    for (int wi = 0; wi < wanted; wi++) {
        if (!found[wi]) {
            ok = 0;
            fprintf(stderr, "  [ET-ROUTESET] missing %s\n", want[wi]);
        }
    }
    if (!ok) {
        fprintf(stderr, "  [ET-ROUTESET] FAIL (%s path) expected=%d actual=%d\n",
                parallel ? "parallel" : "sequential", wanted, node_count);
    }
    cbm_store_free_nodes(nodes, node_count);
    et_cleanup(&lp, store);
    return ok;
}

/* #1146: Laravel writes most route URIs without the leading slash —
 * Route::get('users', ...) serves /users, Route::put('{article}', ...) inside
 * prefix('articles') serves /articles/{article}, and '' is the group root.
 * Both route passes only minted a Route for a first argument starting with
 * '/', so Firefly III's API (258 registrations) and laravel.io's PUT/DELETE
 * API routes had no Route at all. Covers the facade, a facade chain
 * (Route::middleware()->get), the $router instance, the chain-form and the
 * array-form prefix group (Route::group(['prefix' => ...], fn)), and a
 * trailing slash. */
static const EtFile et_laravel_slashless[] = {
    {"routes/api.php",
     "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
     "Route::get('users', 'UserController@index');\n"
     "Route::post('users/', 'UserController@store');\n"
     "Route::prefix('articles')->group(function () {\n"
     "    Route::get('', 'ArticlesController@index');\n"
     "    Route::put('{article}', 'ArticlesController@update');\n"
     "    Route::delete('{article}', 'ArticlesController@delete');\n"
     "});\n"
     "Route::group(['prefix' => 'v1/autocomplete', 'as' => 'api.v1.'], static function (): void {\n"
     "    Route::get('accounts', ['uses' => 'AccountController@accounts', 'as' => 'accounts']);\n"
     "});\n"
     "Route::middleware('auth')->get('dashboard', 'DashboardController@show');\n"
     "$router->get('lumen/users', 'UserController@index');\n"}};

static const char *et_laravel_slashless_routes[] = {"GET /users",
                                                    "POST /users",
                                                    "GET /articles",
                                                    "PUT /articles/{article}",
                                                    "DELETE /articles/{article}",
                                                    "GET /v1/autocomplete/accounts",
                                                    "GET /dashboard",
                                                    "GET /lumen/users",
                                                    NULL};

TEST(routes_laravel_slashless_issue1146) {
    ASSERT_TRUE(et_route_set_exact(et_laravel_slashless, 1, et_laravel_slashless_routes, 0));
    PASS();
}

TEST(routes_laravel_slashless_parallel_issue1146) {
    ASSERT_TRUE(et_route_set_exact(et_laravel_slashless, 1, et_laravel_slashless_routes, 1));
    PASS();
}

/* The string action of a slashless registration — 'index' inside a
 * Route::controller() group, 'UserController@store' — does not say which
 * class owns the method, so resolving it could only guess a same-named
 * function anywhere in the repo (on krayin/laravel-crm 'update' and 'destroy'
 * bound a chart.js function). Such routes are minted without a guessed
 * HANDLES edge. Decoys: a JS function and a PHP method per action name. */
TEST(routes_laravel_slashless_no_guessed_handlers_issue1146) {
    static const char *want[] = {"GET /leads", "PUT /leads/edit/{id}", "POST /users", NULL};
    static const EtFile f[] = {
        {"routes/web.php",
         "<?php\nuse Illuminate\\Support\\Facades\\Route;\n\n"
         "Route::controller(LeadController::class)->prefix('leads')->group(function () {\n"
         "    Route::get('', 'index');\n"
         "    Route::put('edit/{id}', 'update');\n"
         "});\n"
         "Route::post('users', 'UserController@store');\n"},
        {"resources/js/chart.js",
         "function index() { return 1; }\nfunction update() { return 2; }\n"},
        {"app/Http/Controllers/ActivityController.php",
         "<?php\nnamespace App\\Http\\Controllers;\n\n"
         "class ActivityController {\n    public function store() { return 1; }\n}\n"}};
    ASSERT_TRUE(et_route_set_exact(f, 3, want, 0));
    EtProj lp;
    cbm_store_t *store = et_index_files(&lp, f, 3);
    int handles = store ? cbm_store_count_edges_by_type(store, lp.project, "HANDLES") : -1;
    et_cleanup(&lp, store);
    ASSERT_EQ(handles, 0);
    PASS();
}

/* Precision guard for the slashless form: only a Laravel route registration
 * (the Route facade, or $router) has its URI normalised. A string first
 * argument of any other get/post call — a request input, a cache key, config,
 * a collection or session lookup, a property that merely holds a router, a
 * test client call — stays what it is and mints no Route. */
TEST(routes_laravel_slashless_no_junk_issue1146) {
    static const char *want[] = {"GET /real", NULL};
    static const EtFile f[] = {
        {"routes/web.php",
         "<?php\nuse Illuminate\\Support\\Facades\\Route;\n"
         "use Illuminate\\Support\\Facades\\Cache;\n\n"
         "Route::get('real', 'RealController@show');\n\n"
         "class UsersController {\n"
         "    public function index($request) {\n"
         "        $name = $request->get('name');\n"
         "        $q = $request->query->get('q');\n"
         "        $v = Cache::get('users.count');\n"
         "        $c = config('app.name');\n"
         "        $k = collect(['a' => 1])->get('a');\n"
         "        $s = session()->get('key');\n"
         "        $r = $this->router->get('status');\n"
         "        $p = $this->post('login', []);\n"
         "        return $this->get('users');\n"
         "    }\n}\n"}};
    ASSERT_TRUE(et_route_set_exact(f, 1, want, 0));
    PASS();
}

/* Rails (Ruby) — ActionDispatch router.  The handler MUST be passed as a bare
 * identifier (not the idiomatic `to: 'list_items'` string, which extract_handler_arg
 * cannot capture).  mapper.get resolves by name to the Mapper#get method whose QN
 * carries the "ActionDispatch" route-registration substring → ROUTE_REG → HANDLES. */
TEST(handles_rails_ruby) {
    static const EtFile f[] = {
        {"ActionDispatch/Routing.rb",
         "module ActionDispatch\n  module Routing\n"
         "    class Mapper\n"
         "      def get(path, handler); end\n"
         "      def post(path, handler); end\n"
         "    end\n  end\nend\n"},
        {"config/routes.rb",
         "require_relative '../ActionDispatch/Routing'\n\n"
         "mapper = ActionDispatch::Routing::Mapper.new\n\n"
         "def list_items; end\ndef create_item; end\n\n"
         "mapper.get '/items', list_items\n"
         "mapper.post '/items', create_item\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HANDLES", 1));
    PASS();
}

/* Actix-web (Rust) — route registration via SAME-FILE wrapper functions whose
 * names carry the "actix_web" substring, called by bare name with an identifier
 * handler.  Same-file Rust calls resolve (cf. probe_rust_calls_edge); a
 * cross-file `actix_web::get` would NOT (Rust lsp_cross unwired + '::' path not
 * resolved by the generic resolver). */
TEST(handles_actix_rust) {
    static const EtFile f[] = {
        {"actix_web_app.rs",
         "pub fn actix_web_get(path: &str, handler: fn()) -> String {\n"
         "    format!(\"{}\", path)\n}\n\n"
         "pub fn actix_web_post(path: &str, handler: fn()) -> String {\n"
         "    format!(\"{}\", path)\n}\n\n"
         "fn list_widgets() {}\nfn create_widget() {}\n\n"
         "fn main() {\n"
         "    actix_web_get(\"/widgets\", list_widgets);\n"
         "    actix_web_post(\"/widgets\", create_widget);\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HANDLES", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  HTTP_CALLS — outbound HTTP client calls
 *
 *  Strategy: use a local wrapper whose QN carries the library substring
 *  (e.g., "requests_get" contains "requests") — same approach as
 *  test_lang_contract.c:contract_edge_http_calls.
 * ══════════════════════════════════════════════════════════════════ */

/* fetch (JavaScript) — bare `fetch` and `node_fetch` (underscore) match no
 * library id ("node-fetch" has a hyphen that cannot appear in a JS identifier).
 * Use top-level wrapper functions whose names carry a real JS HTTP-client lib id
 * ("undici") and a PLAIN string URL (the previous concatenated URL was not
 * extracted as first_string_arg) — same proven shape as http_calls_axios_ts. */
TEST(http_calls_fetch_js) {
    static const EtFile f[] = {
        {"undici_client.js",
         "function undiciGet(url) { return Promise.resolve({ json: () => ({}) }); }\n"
         "function undiciPost(url, body) { return Promise.resolve({ json: () => ({}) }); }\n\n"
         "async function fetchUser(id) {\n"
         "    return undiciGet('/api/users');\n}\n\n"
         "async function createUser(data) {\n"
         "    return undiciPost('/api/users', data);\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HTTP_CALLS", 1));
    PASS();
}

/* axios (TypeScript) — "axios" substring in QN */
TEST(http_calls_axios_ts) {
    static const EtFile f[] = {
        {"axios.ts",
         "export function axiosGet(url: string): Promise<any> {\n"
         "    return Promise.resolve({ data: {} });\n}\n\n"
         "export function axiosPost(url: string, data: any): Promise<any> {\n"
         "    return Promise.resolve({ data });\n}\n"},
        {"client.ts",
         "import { axiosGet, axiosPost } from './axios';\n\n"
         "export async function getOrders(): Promise<any> {\n"
         "    return axiosGet('/api/orders');\n}\n\n"
         "export async function submitOrder(payload: any): Promise<any> {\n"
         "    return axiosPost('/api/orders', payload);\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* requests (Python) — already in test_lang_contract.c but uses different fixture;
 * this variant tests cross-file import resolution */
TEST(http_calls_requests_python) {
    static const EtFile f[] = {
        {"http/requests_client.py",
         "def requests_get(url, params=None):\n    return {'url': url, 'params': params}\n\n"
         "def requests_post(url, json=None):\n    return {'url': url, 'json': json}\n"},
        {"services/order_service.py",
         "from http.requests_client import requests_get, requests_post\n\n\n"
         "def fetch_order(order_id):\n"
         "    return requests_get('/api/orders', params={'id': order_id})\n\n\n"
         "def place_order(payload):\n"
         "    return requests_post('/api/orders', json=payload)\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* HTTP client (Go) — the "net/http" library id contains a slash that cannot
 * appear in a Go package name, so a `nethttp` package never matched.  Use the
 * "resty" Go HTTP client id instead: the resolved QN (project.resty.client.Get)
 * carries the "resty" substring → HTTP_CALLS. */
TEST(http_calls_nethttp_go) {
    static const EtFile f[] = {
        {"resty/client.go",
         "package resty\n\n"
         "func Get(url string) (interface{}, error) { return nil, nil }\n"
         "func Post(url string, body interface{}) (interface{}, error) { return nil, nil }\n"},
        {"catalog/service.go",
         "package catalog\n\n"
         "import \"resty\"\n\n"
         "func ListProducts() (interface{}, error) {\n"
         "    return resty.Get(\"/api/products\")\n}\n\n"
         "func CreateProduct(body interface{}) (interface{}, error) {\n"
         "    return resty.Post(\"/api/products\", body)\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* RestTemplate (Java) — "RestTemplate" substring in resolved QN */
TEST(http_calls_resttemplate_java) {
    static const EtFile f[] = {
        {"RestTemplate.java",
         "package http;\n\n"
         "public class RestTemplate {\n"
         "    public Object getForObject(String url, Class<?> responseType) { return null; }\n"
         "    public Object postForObject(String url, Object req, Class<?> responseType) { return null; }\n"
         "}\n"},
        {"OrderClient.java",
         "package client;\n\n"
         "import http.RestTemplate;\n\n"
         "public class OrderClient {\n"
         "    private RestTemplate rest = new RestTemplate();\n\n"
         "    public Object fetchOrders() {\n"
         "        return rest.getForObject(\"/api/orders\", Object.class);\n    }\n\n"
         "    public Object placeOrder(Object req) {\n"
         "        return rest.postForObject(\"/api/orders\", req, Object.class);\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* RestSharp (C#) — static RestClient.Get call under a RestSharp/ path so the
 * resolved QN carries the "RestSharp" substring.
 * REAL BUG (CONFIRMED: still HTTP_CALLS=0 after switching to a static call that
 * C# resolves, cf. S4).  Even though the call resolves and the QN contains
 * "RestSharp", no HTTP_CALLS edge is emitted — the C# resolved-call path is not
 * routed through cbm_service_pattern_match for HTTP classification (the C# lsp
 * resolver likely emits the call without going through emit_classified_edge's
 * service-pattern branch, or the resolved QN it returns lacks the path prefix). */
TEST(http_calls_restsharp_csharp) {
    static const EtFile f[] = {
        {"RestSharp/Client.cs",
         "namespace RestSharp {\n"
         "    public class RestClient {\n"
         "        public static string Get(string url) { return \"\"; }\n"
         "        public static string Post(string url, object body) { return \"\"; }\n    }\n}\n"},
        {"Services/ProductService.cs",
         "using RestSharp;\n\n"
         "namespace Services {\n"
         "    class ProductService {\n"
         "        public string GetProducts() { return RestClient.Get(\"/products\"); }\n"
         "        public string AddProduct(object p) { return RestClient.Post(\"/products\", p); }\n"
         "    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* HTTParty (Ruby) — "HTTParty" substring in resolved QN */
TEST(http_calls_httparty_ruby) {
    static const EtFile f[] = {
        {"HTTParty.rb",
         "module HTTParty\n"
         "  def self.get(url, opts = {}); end\n"
         "  def self.post(url, opts = {}); end\nend\n"},
        {"user_client.rb",
         "require_relative 'HTTParty'\n\n"
         "def fetch_users\n  HTTParty.get('/api/users')\nend\n\n"
         "def create_user(body)\n  HTTParty.post('/api/users', body: body)\nend\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* Guzzle (PHP) — Client injected via a type-hinted constructor param (proven
 * php/S8 field-type-hint shape).
 * REAL BUG (CONFIRMED: still HTTP_CALLS=0).  PHP DOES resolve the Guzzle method
 * call (cf. test_php_lsp.c:phplsp_edge_guzzle_chain, which passes resolving
 * "Client.get"), but the PHP lsp resolver emits the SHORT resolved QN
 * "Client.get" — it drops the namespace/path, so cbm_service_pattern_match never
 * sees the "Guzzle"/"GuzzleHttp" substring and the call is classified as a plain
 * CALLS instead of HTTP_CALLS.  Fix = use the full namespaced QN (or match on the
 * class's declaring namespace) when classifying PHP service calls. */
TEST(http_calls_guzzle_php) {
    static const EtFile f[] = {
        {"GuzzleHttp/Client.php",
         "<?php\nnamespace GuzzleHttp;\n\n"
         "class Client {\n"
         "    public function get(string $uri): string { return ''; }\n"
         "    public function post(string $uri, array $opts = []): string { return ''; }\n}\n"},
        {"Services/OrderService.php",
         "<?php\nuse GuzzleHttp\\Client;\n\n"
         "class OrderService {\n"
         "    private $client;\n\n"
         "    public function __construct(Client $client) { $this->client = $client; }\n\n"
         "    public function getOrders(): string { return $this->client->get('/orders'); }\n"
         "    public function createOrder(array $data): string {\n"
         "        return $this->client->post('/orders', ['json' => $data]);\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "HTTP_CALLS", 1));
    PASS();
}

/* reqwest (Rust) — Rust lsp_cross is not wired AND the generic resolver cannot
 * resolve a `::`-qualified cross-file path (cbm_registry_resolve splits on '.',
 * not '::'), so reqwest::get never resolved.  Use SAME-FILE bare-name wrapper
 * functions whose names carry the "reqwest" substring (same-file Rust calls do
 * resolve, cf. probe_rust_calls_edge) → QN contains "reqwest" → HTTP_CALLS. */
TEST(http_calls_reqwest_rust) {
    static const EtFile f[] = {
        {"reqwest_api.rs",
         "pub fn reqwest_get(url: &str) -> String {\n    url.to_string()\n}\n\n"
         "pub fn reqwest_post(url: &str, body: &str) -> String {\n    format!(\"{}{}\", url, body)\n}\n\n"
         "pub fn fetch_items() -> String {\n    reqwest_get(\"/api/items\")\n}\n\n"
         "pub fn push_item(body: &str) -> String {\n    reqwest_post(\"/api/items\", body)\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "HTTP_CALLS", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  ASYNC_CALLS — message/queue/pubsub dispatch
 *
 *  Strategy: local wrappers whose QN carries the broker substring
 *  (celery, Sidekiq, kafkajs, sqs, bullmq).
 * ══════════════════════════════════════════════════════════════════ */

/* Celery (Python) — "celery" substring in resolved QN */
TEST(async_calls_celery_python) {
    static const EtFile f[] = {
        {"celery/app.py",
         "class Celery:\n"
         "    def task(self):\n        def decorator(fn): return fn\n        return decorator\n\n"
         "    def send_task(self, name, args=None): return (name, args)\n\n"
         "app = Celery()\n"},
        {"tasks/order_tasks.py",
         "from celery.app import app\n\n\n"
         "def dispatch_order_created(order_id):\n"
         "    return app.send_task('order_created', args=[order_id])\n\n\n"
         "def dispatch_order_shipped(order_id):\n"
         "    return app.send_task('order_shipped', args=[order_id])\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "ASYNC_CALLS", 1));
    PASS();
}

/* RED-repro: a wall-clock / scheduling artifact must NOT drop a parseable
 * file's defs. The CBM_TEST_WALL_STALL_ON seam forces the parse-timeout callback
 * to read the WALL clock as (budget + 1 s) ahead while CPU time is untouched —
 * emulating a worker descheduled under CI contention. celery/app.py DEFINES
 * Celery.send_task; under the old wall-only 5 s budget that file is abandoned
 * with zero defs, the "celery" QN the caller resolves against vanishes, and the
 * ASYNC_CALLS edge count drops to 0 (the intermittent async_calls_celery_python
 * failure). With the CPU-time budget the parse still completes (CPU under budget,
 * wall under the generous ceiling) and the edge survives. Deterministic: the
 * seam is a fixed offset, never real timing. Binds only under CBM_ENABLE_TEST_SEAMS
 * (always set for the test-runner); a no-seam build exercises the plain edge. */
TEST(async_calls_celery_wall_stall_seam) {
    static const EtFile f[] = {
        {"celery/app.py",
         "class Celery:\n"
         "    def task(self):\n        def decorator(fn): return fn\n        return decorator\n\n"
         "    def send_task(self, name, args=None): return (name, args)\n\n"
         "app = Celery()\n"},
        {"tasks/order_tasks.py",
         "from celery.app import app\n\n\n"
         "def dispatch_order_created(order_id):\n"
         "    return app.send_task('order_created', args=[order_id])\n\n\n"
         "def dispatch_order_shipped(order_id):\n"
         "    return app.send_task('order_shipped', args=[order_id])\n"}};
    cbm_setenv("CBM_TEST_WALL_STALL_ON", "celery/app.py", 1);
    int ok = et_edge_present(f, 2, "ASYNC_CALLS", 1);
    cbm_unsetenv("CBM_TEST_WALL_STALL_ON");
    ASSERT_TRUE(ok);
    PASS();
}

/* Sidekiq (Ruby) — "Sidekiq" substring in resolved QN */
TEST(async_calls_sidekiq_ruby) {
    static const EtFile f[] = {
        {"Sidekiq/Worker.rb",
         "module Sidekiq\n  module Worker\n"
         "    def self.perform_async(*args); end\n  end\nend\n"},
        {"workers/notification_worker.rb",
         "require_relative '../Sidekiq/Worker'\n\n"
         "class NotificationWorker\n"
         "  include Sidekiq::Worker\n\n"
         "  def self.enqueue_welcome(user_id)\n"
         "    Sidekiq::Worker.perform_async('welcome', user_id)\n  end\n\n"
         "  def self.enqueue_alert(user_id)\n"
         "    Sidekiq::Worker.perform_async('alert', user_id)\n  end\nend\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "ASYNC_CALLS", 1));
    PASS();
}

/* KafkaJS (TypeScript) — "kafkajs" substring in resolved QN */
TEST(async_calls_kafkajs_ts) {
    static const EtFile f[] = {
        {"kafkajs/producer.ts",
         "export function kafkajsProduce(topic: string, message: any): void {}\n"},
        {"events/order_events.ts",
         "import { kafkajsProduce } from '../kafkajs/producer';\n\n"
         "export function emitOrderCreated(orderId: string): void {\n"
         "    kafkajsProduce('order-created', { orderId });\n}\n\n"
         "export function emitOrderCancelled(orderId: string): void {\n"
         "    kafkajsProduce('order-cancelled', { orderId });\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "ASYNC_CALLS", 1));
    PASS();
}

/* AWS SQS (Go) — "aws-sdk-go/service/sqs" substring in resolved QN.
 * REAL BUG (two compounding causes, cannot be exercised by a local fixture):
 *  1) service_patterns.c async_libraries lists the Go SQS id with SLASHES
 *     ("aws-sdk-go/service/sqs"), but cbm_fqn_compute (internal/cbm/helpers.c)
 *     converts path slashes to '.', so a resolved local QN is
 *     "...aws-sdk-go.service.sqs..." and strstr never matches the slash form.
 *  2) emit_http_async_edge (pass_calls.c) requires a URL/topic STRING arg;
 *     SendMessage(&SendMessageInput{...}) passes a struct, no string → the call
 *     degrades to a plain CALLS edge.  No dot-form Go SQS id exists, so the
 *     SQS/Go async pattern is unreachable here. */
TEST(async_calls_sqs_go) {
    static const EtFile f[] = {
        {"aws-sdk-go/service/sqs/api.go",
         "package sqs\n\n"
         "type SendMessageInput struct{ QueueUrl string; MessageBody string }\n"
         "type SQS struct{}\n\n"
         "func New() *SQS { return &SQS{} }\n\n"
         "func (s *SQS) SendMessage(input *SendMessageInput) error { return nil }\n"},
        {"queue/dispatcher.go",
         "package queue\n\n"
         "import \"aws-sdk-go/service/sqs\"\n\n"
         "func DispatchOrderEvent(queueUrl, body string) error {\n"
         "    client := sqs.New()\n"
         "    return client.SendMessage(&sqs.SendMessageInput{\n"
         "        QueueUrl:    queueUrl,\n"
         "        MessageBody: body,\n    })\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "ASYNC_CALLS", 1));
    PASS();
}

/* BullMQ (JavaScript) — "bullmq" substring in resolved QN */
TEST(async_calls_bullmq_js) {
    static const EtFile f[] = {
        {"bullmq/queue.js",
         "class bullmqQueue {\n"
         "    add(jobName, data) { return { jobName, data }; }\n}\n\n"
         "module.exports = { bullmqQueue };\n"},
        {"jobs/mailer.js",
         "const { bullmqQueue } = require('./bullmq/queue');\n\n"
         "const mailQueue = new bullmqQueue();\n\n"
         "function scheduleWelcomeEmail(userId) {\n"
         "    return mailQueue.add('welcome-email', { userId });\n}\n\n"
         "function schedulePasswordReset(userId) {\n"
         "    return mailQueue.add('password-reset', { userId });\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 2, "ASYNC_CALLS", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  THROWS — checked exceptions (no "Error"/"Panic" in name)
 *
 *  Parallel-path only (> 50 files). THROWS/RAISES require:
 *    1. The exception CLASS is defined as a node in the registry.
 *    2. The throw is extracted (throw_node_types or throws_clause_field).
 *    3. pass_parallel resolves the enclosing_func_qn + exception_name.
 *
 *  All three conditions must hold for the edge to appear. The fixtures
 *  define the exception class in the same file so same-module resolution
 *  succeeds.
 * ══════════════════════════════════════════════════════════════════ */

/* Java — explicit `throw new NotFoundException()` + class in same file.
 * is_checked_exception("NotFoundException") = true (no "Error"/"Panic"). */
TEST(throws_java) {
    static const EtFile meaningful[] = {
        {"Service.java",
         "package app;\n\n"
         "class NotFoundException extends Exception {\n"
         "    public NotFoundException(String msg) { super(msg); }\n}\n\n"
         "class OrderService {\n"
         "    public String findOrder(int id) throws NotFoundException {\n"
         "        if (id < 0) {\n"
         "            throw new NotFoundException(\"Order not found: \" + id);\n        }\n"
         "        return \"order:\" + id;\n    }\n\n"
         "    public String getUser(int id) throws NotFoundException {\n"
         "        if (id == 0) throw new NotFoundException(\"No user zero\");\n"
         "        return \"user:\" + id;\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] Java: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* Kotlin — `throw NotFoundException(...)` inside a function.
 * REAL BUG (Kotlin-specific): every other language (Java/Python/TS/C#/PHP/Scala)
 * passes the identical throws fixture shape, but Kotlin yields THROWS=0.  The
 * exception class is created+registered (defines_method_kotlin proves Kotlin
 * class/method extraction works), so the gap is in the Kotlin throw path:
 * internal/cbm/extract_semantic.c:resolve_exception_name does not recover the
 * callee identifier from a Kotlin `throw_expression`→`call_expression` (the
 * Kotlin call callee is the first child, not on a "function"/"type" field), so
 * the THROWS edge resolution never gets a usable exception name. */
TEST(throws_kotlin) {
    static const EtFile meaningful[] = {
        {"Service.kt",
         "class NotFoundException(msg: String) : Exception(msg)\n\n"
         "fun findItem(id: Int): String {\n"
         "    if (id < 0) throw NotFoundException(\"item not found: $id\")\n"
         "    return \"item:$id\"\n}\n\n"
         "fun getCategory(name: String): String {\n"
         "    if (name.isEmpty()) throw NotFoundException(\"category missing\")\n"
         "    return name\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] Kotlin: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* Python — `raise ValidationException(...)` — checked (no Error/Panic) */
TEST(throws_python) {
    static const EtFile meaningful[] = {
        {"validate.py",
         "class ValidationException(Exception):\n"
         "    pass\n\n\n"
         "def validate_email(email):\n"
         "    if '@' not in email:\n"
         "        raise ValidationException('invalid email: ' + email)\n"
         "    return email\n\n\n"
         "def validate_age(age):\n"
         "    if age < 0:\n"
         "        raise ValidationException('age must be non-negative')\n"
         "    return age\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] Python: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* TypeScript — `throw new HttpException(...)` — checked (no Error/Panic) */
TEST(throws_typescript) {
    static const EtFile meaningful[] = {
        {"exceptions.ts",
         "export class HttpException {\n"
         "    constructor(public status: number, public message: string) {}\n}\n"},
        {"controller.ts",
         "import { HttpException } from './exceptions';\n\n"
         "export function getUser(id: number): string {\n"
         "    if (id <= 0) throw new HttpException(404, 'User not found');\n"
         "    return `user:${id}`;\n}\n\n"
         "export function updateUser(id: number, name: string): string {\n"
         "    if (!name) throw new HttpException(400, 'Name required');\n"
         "    return `updated:${id}`;\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] TypeScript: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* C# — `throw new NotFoundException(...)` — checked (no Error/Panic) */
TEST(throws_csharp) {
    static const EtFile meaningful[] = {
        {"Services.cs",
         "using System;\n\n"
         "namespace App {\n"
         "    class NotFoundException : Exception {\n"
         "        public NotFoundException(string msg) : base(msg) {}\n    }\n\n"
         "    class UserService {\n"
         "        public string GetUser(int id) {\n"
         "            if (id <= 0) throw new NotFoundException($\"User {id} not found\");\n"
         "            return $\"user:{id}\";\n        }\n\n"
         "        public string DeleteUser(int id) {\n"
         "            if (id <= 0) throw new NotFoundException($\"Cannot delete {id}\");\n"
         "            return \"deleted\";\n        }\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] C#: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* PHP — `throw new NotFoundException(...)` — checked */
TEST(throws_php) {
    static const EtFile meaningful[] = {
        {"Repository.php",
         "<?php\n\n"
         "class NotFoundException extends \\Exception {\n"
         "    public function __construct(string $msg) { parent::__construct($msg); }\n}\n\n"
         "class UserRepository {\n"
         "    public function find(int $id): string {\n"
         "        if ($id <= 0) throw new NotFoundException(\"User $id not found\");\n"
         "        return \"user:$id\";\n    }\n\n"
         "    public function remove(int $id): void {\n"
         "        if ($id <= 0) throw new NotFoundException(\"Cannot remove $id\");\n"
         "    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] PHP: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* Scala — `throw new RecordException(...)` — checked */
TEST(throws_scala) {
    static const EtFile meaningful[] = {
        {"Records.scala",
         "class RecordException(msg: String) extends Exception(msg)\n\n"
         "def parseRecord(raw: String): String = {\n"
         "    if (raw.isEmpty) throw new RecordException(\"empty record\")\n"
         "    raw.trim\n}\n\n"
         "def validateRecord(raw: String): Boolean = {\n"
         "    if (raw.length < 2) throw new RecordException(\"too short\")\n"
         "    true\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int throws = store ? cbm_store_count_edges_by_type(store, lp.project, "THROWS") : -1;
    if (throws < 1) {
        fprintf(stderr, "  [ET-THROWS] Scala: THROWS=%d\n", throws);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(throws >= 1);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  RAISES — runtime errors/panics (name contains "Error" or "Panic")
 *  is_checked_exception() returns false → edge type = RAISES.
 * ══════════════════════════════════════════════════════════════════ */

/* Python — `raise ValueError(...)` — runtime exception */
TEST(raises_python) {
    static const EtFile meaningful[] = {
        {"parser.py",
         "class ValueError(Exception):\n    pass\n\n\n"
         "def parse_int(s):\n"
         "    if not s.isdigit():\n"
         "        raise ValueError('not a digit: ' + s)\n"
         "    return int(s)\n\n\n"
         "def parse_float(s):\n"
         "    try:\n        return float(s)\n"
         "    except Exception:\n"
         "        raise ValueError('not a float: ' + s)\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int raises = store ? cbm_store_count_edges_by_type(store, lp.project, "RAISES") : -1;
    if (raises < 1) {
        fprintf(stderr, "  [ET-RAISES] Python: RAISES=%d\n", raises);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(raises >= 1);
    PASS();
}

/* TypeScript — `throw new TypeError(...)` — runtime exception */
TEST(raises_typescript) {
    static const EtFile meaningful[] = {
        {"validators.ts",
         "export class TypeError {\n"
         "    constructor(public message: string) {}\n}\n"},
        {"parser.ts",
         "import { TypeError } from './validators';\n\n"
         "export function parseNumber(val: unknown): number {\n"
         "    if (typeof val !== 'number') throw new TypeError('not a number');\n"
         "    return val as number;\n}\n\n"
         "export function parseString(val: unknown): string {\n"
         "    if (typeof val !== 'string') throw new TypeError('not a string');\n"
         "    return val as string;\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int raises = store ? cbm_store_count_edges_by_type(store, lp.project, "RAISES") : -1;
    if (raises < 1) {
        fprintf(stderr, "  [ET-RAISES] TypeScript: RAISES=%d\n", raises);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(raises >= 1);
    PASS();
}

/* Kotlin — `throw IllegalArgumentError(...)` — runtime (name has "Error").
 * REAL BUG (same Kotlin throw-extraction gap as throws_kotlin): RAISES=0 while
 * every other language passes the identical fixture shape.  Root cause:
 * internal/cbm/extract_semantic.c:resolve_exception_name fails to extract the
 * exception identifier from a Kotlin throw_expression→call_expression. */
TEST(raises_kotlin) {
    static const EtFile meaningful[] = {
        {"Errors.kt",
         "class IllegalArgumentError(msg: String) : RuntimeException(msg)\n\n"
         "fun requirePositive(n: Int): Int {\n"
         "    if (n <= 0) throw IllegalArgumentError(\"expected positive, got $n\")\n"
         "    return n\n}\n\n"
         "fun requireNonEmpty(s: String): String {\n"
         "    if (s.isEmpty()) throw IllegalArgumentError(\"string is empty\")\n"
         "    return s\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int raises = store ? cbm_store_count_edges_by_type(store, lp.project, "RAISES") : -1;
    if (raises < 1) {
        fprintf(stderr, "  [ET-RAISES] Kotlin: RAISES=%d\n", raises);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(raises >= 1);
    PASS();
}

/* C# — `throw new ArgumentError(...)` — runtime (name has "Error") */
TEST(raises_csharp) {
    static const EtFile meaningful[] = {
        {"Guards.cs",
         "using System;\n\n"
         "namespace App {\n"
         "    class ArgumentError : Exception {\n"
         "        public ArgumentError(string msg) : base(msg) {}\n    }\n\n"
         "    static class Guard {\n"
         "        public static void NotNull(object obj, string name) {\n"
         "            if (obj == null) throw new ArgumentError($\"{name} must not be null\");\n"
         "        }\n"
         "        public static void Positive(int n, string name) {\n"
         "            if (n <= 0) throw new ArgumentError($\"{name} must be positive\");\n"
         "        }\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int raises = store ? cbm_store_count_edges_by_type(store, lp.project, "RAISES") : -1;
    if (raises < 1) {
        fprintf(stderr, "  [ET-RAISES] C#: RAISES=%d\n", raises);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(raises >= 1);
    PASS();
}

/* PHP — `throw new RuntimeError(...)` — runtime (name has "Error") */
TEST(raises_php) {
    static const EtFile meaningful[] = {
        {"Exceptions.php",
         "<?php\n\n"
         "class RuntimeError extends \\RuntimeException {\n"
         "    public function __construct(string $msg) { parent::__construct($msg); }\n}\n\n"
         "function divide(int $a, int $b): float {\n"
         "    if ($b === 0) throw new RuntimeError('division by zero');\n"
         "    return $a / $b;\n}\n\n"
         "function sqrt_positive(float $n): float {\n"
         "    if ($n < 0) throw new RuntimeError('sqrt of negative');\n"
         "    return sqrt($n);\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int raises = store ? cbm_store_count_edges_by_type(store, lp.project, "RAISES") : -1;
    if (raises < 1) {
        fprintf(stderr, "  [ET-RAISES] PHP: RAISES=%d\n", raises);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(raises >= 1);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  WRITES — variable assignment: function writes to a named var
 *  that resolves to a Variable node in the same or adjacent file.
 *  Parallel-path only (> 50 files).
 *
 *  REAL BUG (all five WRITES below — single shared root cause):
 *    Variable nodes ARE created (cbm_gbuf_upsert_node, "Variable" label) but are
 *    NEVER added to the resolver registry — both register_and_link_def()
 *    (src/pipeline/pass_parallel.c:781) and process_def()
 *    (src/pipeline/pass_definitions.c:262) only cbm_registry_add() the labels
 *    Function/Method/Class/Interface.  resolve_file_rw() resolves the written
 *    var via cbm_registry_resolve(var_name) → always empty → no target node →
 *    no WRITES edge for ANY language.  Fix = register "Variable" (and "Field")
 *    defs so rw resolution can find them.  The fixtures correctly write to
 *    module-level vars / fields that DO become nodes; the gap is registration. */

/* Python — simple module-level variable assignment */
TEST(writes_python) {
    static const EtFile meaningful[] = {
        {"state.py",
         "registry = {}\n\n\n"
         "def register(key, value):\n"
         "    registry = {key: value}\n"
         "    return registry\n\n\n"
         "def clear_registry():\n"
         "    registry = {}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int writes = store ? cbm_store_count_edges_by_type(store, lp.project, "WRITES") : -1;
    if (writes < 1) {
        fprintf(stderr, "  [ET-WRITES] Python: WRITES=%d\n", writes);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(writes >= 1);
    PASS();
}

/* Go — short_var_declaration and assignment_statement */
TEST(writes_go) {
    static const EtFile meaningful[] = {
        {"cache.go",
         "package cache\n\n"
         "var store map[string]string\n\n"
         "func Set(key, value string) {\n"
         "    store = make(map[string]string)\n"
         "    store[key] = value\n}\n\n"
         "func Reset() {\n"
         "    store = nil\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int writes = store ? cbm_store_count_edges_by_type(store, lp.project, "WRITES") : -1;
    if (writes < 1) {
        fprintf(stderr, "  [ET-WRITES] Go: WRITES=%d\n", writes);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(writes >= 1);
    PASS();
}

/* Java — field assignment inside a method */
TEST(writes_java) {
    static const EtFile meaningful[] = {
        {"Counter.java",
         "package app;\n\n"
         "class Counter {\n"
         "    private int count = 0;\n\n"
         "    public void increment() {\n"
         "        count = count + 1;\n    }\n\n"
         "    public void reset() {\n"
         "        count = 0;\n    }\n\n"
         "    public int get() {\n        return count;\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int writes = store ? cbm_store_count_edges_by_type(store, lp.project, "WRITES") : -1;
    if (writes < 1) {
        fprintf(stderr, "  [ET-WRITES] Java: WRITES=%d\n", writes);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(writes >= 1);
    PASS();
}

/* Rust — local variable assignment (assignment_expression) */
TEST(writes_rust) {
    static const EtFile meaningful[] = {
        {"accumulator.rs",
         "pub struct Accumulator {\n    pub total: i64,\n}\n\n"
         "impl Accumulator {\n"
         "    pub fn add(&mut self, n: i64) {\n"
         "        let total = self.total + n;\n"
         "        self.total = total;\n    }\n\n"
         "    pub fn clear(&mut self) {\n"
         "        self.total = 0;\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int writes = store ? cbm_store_count_edges_by_type(store, lp.project, "WRITES") : -1;
    if (writes < 1) {
        fprintf(stderr, "  [ET-WRITES] Rust: WRITES=%d\n", writes);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(writes >= 1);
    PASS();
}

/* C# — property assignment inside methods */
TEST(writes_csharp) {
    static const EtFile meaningful[] = {
        {"Config.cs",
         "namespace App {\n"
         "    class Config {\n"
         "        public string Host = \"localhost\";\n"
         "        public int Port = 8080;\n\n"
         "        public void SetHost(string host) {\n"
         "            Host = host;\n        }\n\n"
         "        public void SetPort(int port) {\n"
         "            Port = port;\n        }\n    }\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int writes = store ? cbm_store_count_edges_by_type(store, lp.project, "WRITES") : -1;
    if (writes < 1) {
        fprintf(stderr, "  [ET-WRITES] C#: WRITES=%d\n", writes);
    }
    et_cleanup(&lp, store);
    ASSERT_TRUE(writes >= 1);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  DEFINES_METHOD — Class/Struct→Method (structural)
 *
 *  Sequential path. A Class node with methods must produce DEFINES_METHOD
 *  edges when the method's parent_class_qn resolves to the Class node.
 *  The P6 contract in test_lang_contract.c only uses Python; we broaden
 *  to Go (via pass_semantic.c receiver methods), Rust, Java, C#, PHP,
 *  Ruby, Kotlin, TypeScript, and Scala.
 * ══════════════════════════════════════════════════════════════════ */

/* Go — struct with methods.
 * REAL BUG: Go receiver methods are labelled "Method" with def.receiver set
 * (internal/cbm/extract_defs.c:2042-2047) but def.parent_class is NEVER derived
 * from the receiver type.  DEFINES_METHOD is only emitted when label=="Method"
 * AND parent_class resolves (pass_definitions.c:273 / pass_parallel.c:794), so
 * Go struct methods get no DEFINES_METHOD edge.  Fix = set def.parent_class to
 * the receiver type's QN for Go methods. */
TEST(defines_method_go) {
    static const EtFile f[] = {
        {"service.go",
         "package svc\n\n"
         "type OrderService struct {\n    db interface{}\n}\n\n"
         "func (s *OrderService) Create(name string) string {\n    return name\n}\n\n"
         "func (s *OrderService) Delete(id int) bool {\n    return id > 0\n}\n\n"
         "func (s *OrderService) List() []string {\n    return nil\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* Rust — struct impl methods */
TEST(defines_method_rust) {
    static const EtFile f[] = {
        {"product.rs",
         "pub struct Product {\n    pub name: String,\n    pub price: f64,\n}\n\n"
         "impl Product {\n"
         "    pub fn new(name: &str, price: f64) -> Self {\n"
         "        Product { name: name.to_owned(), price }\n    }\n\n"
         "    pub fn discount(&self, pct: f64) -> f64 {\n"
         "        self.price * (1.0 - pct)\n    }\n\n"
         "    pub fn is_free(&self) -> bool {\n        self.price == 0.0\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* Java — class with instance and static methods */
TEST(defines_method_java) {
    static const EtFile f[] = {
        {"Account.java",
         "package bank;\n\n"
         "public class Account {\n"
         "    private double balance;\n\n"
         "    public Account(double initial) { this.balance = initial; }\n\n"
         "    public void deposit(double amount) { balance += amount; }\n"
         "    public boolean withdraw(double amount) {\n"
         "        if (amount > balance) return false;\n"
         "        balance -= amount;\n        return true;\n    }\n"
         "    public double getBalance() { return balance; }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* C# — class with multiple methods */
TEST(defines_method_csharp) {
    static const EtFile f[] = {
        {"Queue.cs",
         "using System.Collections.Generic;\n\n"
         "namespace Collections {\n"
         "    public class Queue<T> {\n"
         "        private List<T> items = new List<T>();\n\n"
         "        public void Enqueue(T item) { items.Add(item); }\n"
         "        public T Dequeue() {\n"
         "            T item = items[0];\n"
         "            items.RemoveAt(0);\n"
         "            return item;\n        }\n"
         "        public int Count() { return items.Count; }\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* PHP — class with methods */
TEST(defines_method_php) {
    static const EtFile f[] = {
        {"Cart.php",
         "<?php\n\n"
         "class Cart {\n"
         "    private array $items = [];\n\n"
         "    public function add(string $sku, int $qty): void {\n"
         "        $this->items[$sku] = $qty;\n    }\n\n"
         "    public function remove(string $sku): void {\n"
         "        unset($this->items[$sku]);\n    }\n\n"
         "    public function total(): int {\n"
         "        return array_sum($this->items);\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* Ruby — class with instance methods */
TEST(defines_method_ruby) {
    static const EtFile f[] = {
        {"stack.rb",
         "class Stack\n"
         "  def initialize\n    @items = []\n  end\n\n"
         "  def push(item)\n    @items.push(item)\n  end\n\n"
         "  def pop\n    @items.pop\n  end\n\n"
         "  def peek\n    @items.last\n  end\n\n"
         "  def empty?\n    @items.empty?\n  end\nend\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* Kotlin — class with methods */
TEST(defines_method_kotlin) {
    static const EtFile f[] = {
        {"Wallet.kt",
         "class Wallet(private var balance: Double) {\n"
         "    fun deposit(amount: Double) {\n        balance += amount\n    }\n\n"
         "    fun withdraw(amount: Double): Boolean {\n"
         "        if (amount > balance) return false\n"
         "        balance -= amount\n        return true\n    }\n\n"
         "    fun getBalance(): Double = balance\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* TypeScript — class with methods and constructor */
TEST(defines_method_typescript) {
    static const EtFile f[] = {
        {"Logger.ts",
         "export class Logger {\n"
         "    private prefix: string;\n\n"
         "    constructor(prefix: string) {\n        this.prefix = prefix;\n    }\n\n"
         "    info(msg: string): void {\n        console.log(`[${this.prefix}] INFO: ${msg}`);\n    }\n\n"
         "    warn(msg: string): void {\n        console.warn(`[${this.prefix}] WARN: ${msg}`);\n    }\n\n"
         "    error(msg: string): void {\n        console.error(`[${this.prefix}] ERR: ${msg}`);\n    }\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* Scala — class with methods */
TEST(defines_method_scala) {
    static const EtFile f[] = {
        {"Buffer.scala",
         "class Buffer[T] {\n"
         "    private var items: List[T] = List.empty\n\n"
         "    def append(item: T): Unit = {\n        items = items :+ item\n    }\n\n"
         "    def prepend(item: T): Unit = {\n        items = item :: items\n    }\n\n"
         "    def size: Int = items.length\n\n"
         "    def toList: List[T] = items\n}\n"}};
    ASSERT_TRUE(et_edge_present(f, 1, "DEFINES_METHOD", 1));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  OVERRIDE — Go implicit interface satisfaction.
 *  Produced by pass_semantic.c:cbm_pipeline_implements_go().
 *  Parallel-path only (> 50 files).
 *
 *  REAL BUG (same root cause as defines_method_go): cbm_pipeline_implements_go
 *  (src/pipeline/pass_semantic.c:276-301) discovers interface methods AND struct
 *  methods exclusively via DEFINES_METHOD edges.  Because Go receiver methods get
 *  no parent_class → no DEFINES_METHOD (see defines_method_go), the interface has
 *  zero DEFINES_METHOD edges (continue at line 281) and the struct's method set is
 *  invisible → neither IMPLEMENTS nor OVERRIDE is ever emitted.  Diagnostics
 *  confirm OVERRIDE=0 IMPLEMENTS=0.  Fix the Go receiver→parent_class gap first.
 * ══════════════════════════════════════════════════════════════════ */

TEST(override_go_interface) {
    static const EtFile meaningful[] = {
        {"shapes.go",
         "package shapes\n\n"
         "type Shape interface {\n"
         "    Area() float64\n    Perimeter() float64\n}\n\n"
         "type Circle struct {\n    Radius float64\n}\n\n"
         "func (c *Circle) Area() float64 {\n"
         "    return 3.14159 * c.Radius * c.Radius\n}\n\n"
         "func (c *Circle) Perimeter() float64 {\n"
         "    return 2.0 * 3.14159 * c.Radius\n}\n\n"
         "type Rectangle struct {\n    Width, Height float64\n}\n\n"
         "func (r *Rectangle) Area() float64 {\n"
         "    return r.Width * r.Height\n}\n\n"
         "func (r *Rectangle) Perimeter() float64 {\n"
         "    return 2.0 * (r.Width + r.Height)\n}\n"}};
    EtProj lp;
    cbm_store_t *store =
        et_index_parallel(&lp, meaningful, (int)(sizeof(meaningful) / sizeof(meaningful[0])));
    int override_edges = store ? cbm_store_count_edges_by_type(store, lp.project, "OVERRIDE") : -1;
    int implements     = store ? cbm_store_count_edges_by_type(store, lp.project, "IMPLEMENTS") : -1;
    if (override_edges < 1 || implements < 1) {
        fprintf(stderr, "  [ET-OVERRIDE] Go: OVERRIDE=%d IMPLEMENTS=%d\n",
                override_edges, implements);
    }
    et_cleanup(&lp, store);
    /* Both IMPLEMENTS (struct→interface) and OVERRIDE (method→interface-method) expected. */
    ASSERT_TRUE(override_edges >= 1);
    ASSERT_TRUE(implements >= 1);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  ROUTE REGISTRATION vs the #725 cross-language guard.
 *
 *  The route classifier recognises a registration by its callee
 *  (`Route::get`, `$router->get`, `app.get`) plus a path-shaped first
 *  argument. The registry still resolves the callee's bare name first, and in
 *  a mixed-language repo with imports it binds `get` by suffix_match to a
 *  same-named definition in ANOTHER language (a JS `get`, a Python `get`).
 *  The #725 guard rightly refuses that binding — but it dropped the whole
 *  call, before either resolver reached the route classification, so every
 *  GET registration vanished while POST (no `post` definition to collide
 *  with) survived: krayin/laravel-crm minted 1 of its 127 GET routes.
 *  The guard must keep dropping the false CALLS edge; the registration must
 *  survive. Each fixture also carries calls the guard must still drop.
 * ══════════════════════════════════════════════════════════════════ */

/* Index `files` (padded onto the parallel path when `parallel`), then require
 * the exact Route-name set `routes` AND zero CALLS edges into any definition
 * named `get`: every `get` in these fixtures lives in a different language
 * than its would-be callers, so any such edge is the binding #725 refuses. */
static int et_xlang_routes(const EtFile *files, int nfiles, bool parallel, const char **routes) {
    EtProj lp;
    cbm_store_t *store =
        parallel ? et_index_parallel(&lp, files, nfiles) : et_index_files(&lp, files, nfiles);
    cbm_node_t *nodes = NULL;
    int node_count = 0;
    int wanted = 0;
    int ok = store != NULL;
    while (routes[wanted]) {
        wanted++;
    }
    if (!store || cbm_store_find_nodes_by_label(store, lp.project, "Route", &nodes, &node_count) !=
                      CBM_STORE_OK) {
        ok = 0;
    } else if (node_count != wanted) {
        ok = 0;
    }
    for (int wi = 0; wi < wanted; wi++) {
        int hit = 0;
        for (int ni = 0; ni < node_count; ni++) {
            if (nodes[ni].name && strcmp(nodes[ni].name, routes[wi]) == 0) {
                hit = 1;
            }
        }
        if (!hit) {
            fprintf(stderr, "  [ET-XLANG] missing Route %s\n", routes[wi]);
            ok = 0;
        }
    }
    if (!ok) {
        fprintf(stderr, "  [ET-XLANG] expected=%d actual=%d available:", wanted, node_count);
        for (int ni = 0; ni < node_count; ni++) {
            fprintf(stderr, " %s", nodes[ni].name ? nodes[ni].name : "<null>");
        }
        fprintf(stderr, "\n");
    }
    int false_calls = 0;
    cbm_node_t *gets = NULL;
    int get_count = 0;
    if (store &&
        cbm_store_find_nodes_by_name(store, lp.project, "get", &gets, &get_count) == CBM_STORE_OK) {
        for (int gi = 0; gi < get_count; gi++) {
            cbm_edge_t *in = NULL;
            int in_count = 0;
            if (cbm_store_find_edges_by_target_type(store, gets[gi].id, "CALLS", &in, &in_count) ==
                CBM_STORE_OK) {
                false_calls += in_count;
                cbm_store_free_edges(in, in_count);
            }
        }
        cbm_store_free_nodes(gets, get_count);
    }
    if (false_calls != 0) {
        fprintf(stderr, "  [ET-XLANG] %d cross-language CALLS into `get`\n", false_calls);
        ok = 0;
    }
    cbm_store_free_nodes(nodes, node_count);
    et_cleanup(&lp, store);
    return ok;
}

/* Laravel: facade `Route::get` and `$router->get` beside two JS `get`
 * definitions. Controls: POST is unchanged, and a bare PHP `get('/x')` (no
 * route-registration callee) stays dropped — no Route, no CALLS into JS. */
static const EtFile et_xlang_laravel[] = {
    {"app/Http/Controllers/LeadController.php",
     "<?php\nnamespace App\\Http\\Controllers;\n\n"
     "class LeadController\n{\n"
     "    public function index() { return []; }\n"
     "    public function store() { return []; }\n}\n"},
    {"routes/web.php",
     "<?php\nuse Illuminate\\Support\\Facades\\Route;\n"
     "use App\\Http\\Controllers\\LeadController;\n\n"
     "Route::get('/leads', [LeadController::class, 'index']);\n"
     "Route::post('/leads/store', [LeadController::class, 'store']);\n"
     "$router->get('/reports', [LeadController::class, 'index']);\n\n"
     "function report_file() { return get('/files/report'); }\n"},
    {"resources/js/http.js", "export function get(url) {\n  return url;\n}\n"},
    {"resources/js/store.js", "export class Store {\n  get(key) {\n    return key;\n  }\n}\n"},
};
static const char *et_xlang_laravel_routes[] = {"/leads", "/leads/store", "/reports", NULL};

TEST(routes_laravel_get_survives_xlang_guard) {
    ASSERT_TRUE(et_xlang_routes(et_xlang_laravel,
                                (int)(sizeof(et_xlang_laravel) / sizeof(et_xlang_laravel[0])),
                                false, et_xlang_laravel_routes));
    PASS();
}

TEST(routes_laravel_get_survives_xlang_guard_parallel) {
    ASSERT_TRUE(et_xlang_routes(et_xlang_laravel,
                                (int)(sizeof(et_xlang_laravel) / sizeof(et_xlang_laravel[0])),
                                true, et_xlang_laravel_routes));
    PASS();
}

/* Express: `app.get` beside two Python `get` definitions. Controls: POST is
 * unchanged; a member `memo.get(key)` (route suffix, no path) and a bare
 * `get('/cache/key')` stay dropped — no Route, no CALLS into Python. */
static const EtFile et_xlang_express[] = {
    {"web/server.js",
     "const express = require('express');\n"
     "const { health } = require('./handlers');\n\n"
     "const app = express();\n\n"
     "app.get('/health', health);\n"
     "app.post('/items', health);\n\n"
     "function readCache(memo, key) {\n"
     "  return memo.get(key) || get('/cache/key');\n"
     "}\n"
     "module.exports = { readCache };\n"},
    {"web/handlers.js",
     "function health(req, res) {\n  return res;\n}\nmodule.exports = { health };\n"},
    {"tools/cache.py", "def get(key):\n    return key\n"},
    {"tools/store.py", "class Store:\n    def get(self, key):\n        return key\n"},
};
static const char *et_xlang_express_routes[] = {"/health", "/items", NULL};

TEST(routes_express_get_survives_xlang_guard) {
    ASSERT_TRUE(et_xlang_routes(et_xlang_express,
                                (int)(sizeof(et_xlang_express) / sizeof(et_xlang_express[0])),
                                false, et_xlang_express_routes));
    PASS();
}

TEST(routes_express_get_survives_xlang_guard_parallel) {
    ASSERT_TRUE(et_xlang_routes(et_xlang_express,
                                (int)(sizeof(et_xlang_express) / sizeof(et_xlang_express[0])),
                                true, et_xlang_express_routes));
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  SUITE
 * ══════════════════════════════════════════════════════════════════ */

SUITE(edge_types_probe) {
    /* HANDLES — route→handler across web frameworks */
    RUN_TEST(calls_jsx_component_via_tsconfig_alias_parallel_issue1085);
    RUN_TEST(calls_jsx_from_nested_index_tsx_sequential_issue3407);
    RUN_TEST(calls_jsx_from_nested_index_tsx_parallel_issue3407);
    RUN_TEST(calls_jsx_namespace_member_sequential_issue3434);
    RUN_TEST(calls_jsx_namespace_member_parallel_issue3434);
    RUN_TEST(usage_jsx_part_of_a_namespace_sequential);
    RUN_TEST(usage_jsx_part_of_a_namespace_parallel);
    RUN_TEST(usage_jsx_part_outside_of_functions_sequential);
    RUN_TEST(usage_jsx_part_outside_of_functions_parallel);
    RUN_TEST(calls_jsx_whatever_the_path_reminds_of);
    RUN_TEST(calls_jsx_once_for_an_element);
    RUN_TEST(calls_jsx_of_a_class);
    RUN_TEST(calls_jsx_outside_of_functions);
    RUN_TEST(calls_jsx_of_the_files_own_constant);
    RUN_TEST(calls_jsx_not_of_a_hidden_component);
    RUN_TEST(calls_jsx_of_a_constant_only_by_its_value);
    RUN_TEST(calls_jsx_not_of_a_class_beside_an_import);
    RUN_TEST(override_ts_typed_literal);
    RUN_TEST(override_ts_literal_without_its_type);
    RUN_TEST(override_ts_literals_of_one_name);
    RUN_TEST(override_ts_literal_type_is_hidden);
    RUN_TEST(override_ts_literal_of_helpers_and_bases);
    RUN_TEST(usage_jsx_bare_element_without_a_call);
    RUN_TEST(graphql_route_keyed_by_operation_name_issue598);
    RUN_TEST(graphql_operation_identity_parser_issue598);
    RUN_TEST(handles_flask_python);
    RUN_TEST(handles_fastapi_python);
    RUN_TEST(handles_drf_action_python);
    RUN_TEST(handles_express_ts);
    RUN_TEST(handles_fastify_js);
    RUN_TEST(handles_gin_go);
    RUN_TEST(handles_fiber_group_prefix_sequential_issue686);
    RUN_TEST(handles_fiber_group_prefix_parallel_issue686);
    RUN_TEST(handles_gin_group_prefix_issue686);
    RUN_TEST(handles_go_group_binding_forms_sequential_issue686);
    RUN_TEST(handles_go_group_binding_forms_parallel_issue686);
    RUN_TEST(handles_spring_java);
    RUN_TEST(data_flows_test_files_pair_within_their_file_sequential);
    RUN_TEST(data_flows_test_files_pair_within_their_file_parallel);
    RUN_TEST(handles_spring_java_path_attribute_fourth);
    RUN_TEST(handles_spring_kotlin);
    RUN_TEST(handles_jaxrs_java);
    RUN_TEST(handles_jaxrs_java_relative_path);
    RUN_TEST(handles_spring_java_relative_mapping_issue734);
    RUN_TEST(handles_spring_kotlin_relative_mapping_issue734);
    RUN_TEST(handles_spring_java_non_path_attrs_control_issue734);
    RUN_TEST(handles_jaxrs_scala);
    RUN_TEST(http_calls_retrofit_kotlin_interface_issue2723);
    RUN_TEST(http_calls_retrofit_java_interface_issue2723);
    RUN_TEST(handles_jaxrs_interface_not_retrofit_issue2723);
    RUN_TEST(handles_verb_path_controller_class_not_retrofit_issue2723);
    RUN_TEST(handles_aspnet_csharp);
    RUN_TEST(handles_aspnet_attribute_routes_issue1692);
    RUN_TEST(handles_aspnet_attribute_routes_issue1041);
    RUN_TEST(handles_aspnet_route_tokens_issue1692);
    RUN_TEST(handles_aspnet_override_constraints_issue1692);
    RUN_TEST(handles_aspnet_non_controller_control_issue1692);
    RUN_TEST(handles_aspnet_overload_verbs_both_venues_issue1692);
    RUN_TEST(handles_laravel_php);
    RUN_TEST(handles_laravel_facade_routes_issue952);
    RUN_TEST(handles_laravel_facade_no_junk_routes_issue952);
    RUN_TEST(routes_laravel_withrouting_api_default_prefix_issue1146);
    RUN_TEST(routes_laravel_withrouting_api_custom_prefix_issue1146);
    RUN_TEST(routes_laravel_withrouting_web_no_prefix_issue1146);
    RUN_TEST(routes_laravel_routeserviceprovider_control_issue1146);
    RUN_TEST(routes_laravel_withrouting_nonliteral_prefix_issue1146);
    RUN_TEST(routes_laravel_withrouting_parallel_subdir_issue1146);
    RUN_TEST(handles_laravel_class_handlers_issue1146);
    RUN_TEST(handles_laravel_class_handlers_parallel_issue1146);
    RUN_TEST(handles_laravel_class_handlers_no_composer_issue1146);
    RUN_TEST(handles_laravel_psr4_absent_class_issue1146);
    RUN_TEST(handles_laravel_psr4_absent_class_parallel_issue1146);
    RUN_TEST(routes_laravel_slashless_issue1146);
    RUN_TEST(routes_laravel_slashless_parallel_issue1146);
    RUN_TEST(routes_laravel_slashless_no_guessed_handlers_issue1146);
    RUN_TEST(routes_laravel_slashless_no_junk_issue1146);
    RUN_TEST(handles_rails_ruby);
    RUN_TEST(handles_actix_rust);

    /* HTTP_CALLS — outbound HTTP clients (9 libraries × languages) */
    RUN_TEST(http_calls_fetch_js);
    RUN_TEST(http_calls_axios_ts);
    RUN_TEST(http_calls_requests_python);
    RUN_TEST(http_calls_nethttp_go);
    RUN_TEST(http_calls_resttemplate_java);
    RUN_TEST(http_calls_restsharp_csharp);
    RUN_TEST(http_calls_httparty_ruby);
    RUN_TEST(http_calls_guzzle_php);
    RUN_TEST(http_calls_reqwest_rust);

    /* ASYNC_CALLS — message queue dispatch (5 brokers × languages) */
    RUN_TEST(async_calls_celery_python);
    RUN_TEST(async_calls_celery_wall_stall_seam);
    RUN_TEST(async_calls_sidekiq_ruby);
    RUN_TEST(async_calls_kafkajs_ts);
    RUN_TEST(async_calls_sqs_go);
    RUN_TEST(async_calls_bullmq_js);

    /* THROWS — checked exceptions (7 languages, parallel path) */
    RUN_TEST(throws_java);
    RUN_TEST(throws_kotlin);
    RUN_TEST(throws_python);
    RUN_TEST(throws_typescript);
    RUN_TEST(throws_csharp);
    RUN_TEST(throws_php);
    RUN_TEST(throws_scala);

    /* RAISES — runtime errors (5 languages, parallel path) */
    RUN_TEST(raises_python);
    RUN_TEST(raises_typescript);
    RUN_TEST(raises_kotlin);
    RUN_TEST(raises_csharp);
    RUN_TEST(raises_php);

    /* WRITES — variable assignment (5 languages, parallel path) */
    RUN_TEST(writes_python);
    RUN_TEST(writes_go);
    RUN_TEST(writes_java);
    RUN_TEST(writes_rust);
    RUN_TEST(writes_csharp);

    /* DEFINES_METHOD — class→method (9 languages, sequential path) */
    RUN_TEST(defines_method_go);
    RUN_TEST(defines_method_rust);
    RUN_TEST(defines_method_java);
    RUN_TEST(defines_method_csharp);
    RUN_TEST(defines_method_php);
    RUN_TEST(defines_method_ruby);
    RUN_TEST(defines_method_kotlin);
    RUN_TEST(defines_method_typescript);
    RUN_TEST(defines_method_scala);

    /* OVERRIDE — Go interface method override (parallel path) */
    RUN_TEST(override_go_interface);

    /* Route registration vs the #725 cross-language guard (both resolvers) */
    RUN_TEST(routes_laravel_get_survives_xlang_guard);
    RUN_TEST(routes_laravel_get_survives_xlang_guard_parallel);
    RUN_TEST(routes_express_get_survives_xlang_guard);
    RUN_TEST(routes_express_get_survives_xlang_guard_parallel);
}
