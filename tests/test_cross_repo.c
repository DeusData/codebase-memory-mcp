/*
 * test_cross_repo.c — Input, work-bound, and write-failure guards for the
 * cross-repository matching pass.
 */
#include "test_framework.h"
#include "test_helpers.h"

#include "foundation/compat.h"
#include "pipeline/pass_cross_repo.h"
#include "pipeline/pipeline_internal.h"

#include <sqlite3/sqlite3.h>
#include <yyjson/yyjson.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if !defined(_WIN32)
#include <sys/wait.h>
#endif

typedef struct {
    char cache[256];
    char *saved_cache;
} cross_repo_fixture_t;

static bool cross_repo_fixture_begin(cross_repo_fixture_t *fixture) {
    memset(fixture, 0, sizeof(*fixture));
    const char *saved = getenv("CBM_CACHE_DIR");
    if (saved) {
        fixture->saved_cache = strdup(saved);
        if (!fixture->saved_cache) {
            return false;
        }
    }
    snprintf(fixture->cache, sizeof(fixture->cache), "/tmp/cbm-cross-hardening-XXXXXX");
    return cbm_mkdtemp(fixture->cache) != NULL &&
           cbm_setenv("CBM_CACHE_DIR", fixture->cache, 1) == 0;
}

static void cross_repo_fixture_end(cross_repo_fixture_t *fixture) {
    if (fixture->saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", fixture->saved_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    if (fixture->cache[0]) {
        th_rmtree(fixture->cache);
    }
    free(fixture->saved_cache);
    memset(fixture, 0, sizeof(*fixture));
}

static bool cross_repo_project_path(const cross_repo_fixture_t *fixture, const char *project,
                                    char *out, size_t out_size) {
    int written = snprintf(out, out_size, "%s/%s.db", fixture->cache, project);
    return written > 0 && (size_t)written < out_size;
}

static bool cross_repo_create_project(const cross_repo_fixture_t *fixture, const char *project) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path(path);
    if (!store) {
        return false;
    }
    bool ok = cbm_store_upsert_project(store, project, fixture->cache) == CBM_STORE_OK;
    cbm_store_close(store);
    return ok;
}

/* Seed one HTTP_CALLS/HANDLES pair into two exact project stores. The suffix
 * keeps node QNs unique when a source is linked to more than one target. */
static bool cross_repo_seed_http_pair(const cross_repo_fixture_t *fixture,
                                      const char *source_project, const char *target_project,
                                      const char *route_path, const char *suffix) {
    char source_path[512];
    char target_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path)) ||
        !cross_repo_project_path(fixture, target_project, target_path, sizeof(target_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    cbm_store_t *target = cbm_store_open_path(target_path);
    if (!source || !target) {
        cbm_store_close(source);
        cbm_store_close(target);
        return false;
    }

    bool ok = cbm_store_upsert_project(source, source_project, fixture->cache) == CBM_STORE_OK &&
              cbm_store_upsert_project(target, target_project, fixture->cache) == CBM_STORE_OK;
    char caller_qn[256];
    char local_route_qn[256];
    char target_route_qn[256];
    char handler_qn[256];
    char route_name[128];
    char edge_props[256];
    snprintf(caller_qn, sizeof(caller_qn), "%s.call.%s", source_project, suffix);
    snprintf(local_route_qn, sizeof(local_route_qn), "%s.local-route.%s", source_project, suffix);
    snprintf(target_route_qn, sizeof(target_route_qn), "__route__GET__%s", route_path);
    snprintf(handler_qn, sizeof(handler_qn), "%s.handle.%s", target_project, suffix);
    snprintf(route_name, sizeof(route_name), "GET %s", route_path);
    snprintf(edge_props, sizeof(edge_props), "{\"url_path\":\"%s\",\"method\":\"GET\"}",
             route_path);

    cbm_node_t caller = {.project = source_project,
                         .label = "Function",
                         .name = "call_remote",
                         .qualified_name = caller_qn,
                         .file_path = "client.c"};
    cbm_node_t local_route = {.project = source_project,
                              .label = "Route",
                              .name = route_name,
                              .qualified_name = local_route_qn,
                              .file_path = "client.c"};
    int64_t caller_id = ok ? cbm_store_upsert_node(source, &caller) : 0;
    int64_t local_route_id = ok ? cbm_store_upsert_node(source, &local_route) : 0;
    cbm_edge_t http_call = {.project = source_project,
                            .source_id = caller_id,
                            .target_id = local_route_id,
                            .type = "HTTP_CALLS",
                            .properties_json = edge_props};
    ok = ok && caller_id > 0 && local_route_id > 0 && cbm_store_insert_edge(source, &http_call) > 0;

    cbm_node_t target_route = {.project = target_project,
                               .label = "Route",
                               .name = route_name,
                               .qualified_name = target_route_qn,
                               .file_path = "server.c"};
    cbm_node_t handler = {.project = target_project,
                          .label = "Function",
                          .name = "handle_remote",
                          .qualified_name = handler_qn,
                          .file_path = "server.c"};
    int64_t target_route_id = ok ? cbm_store_upsert_node(target, &target_route) : 0;
    int64_t handler_id = ok ? cbm_store_upsert_node(target, &handler) : 0;
    cbm_edge_t handles = {.project = target_project,
                          .source_id = handler_id,
                          .target_id = target_route_id,
                          .type = "HANDLES"};
    ok = ok && target_route_id > 0 && handler_id > 0 && cbm_store_insert_edge(target, &handles) > 0;

    cbm_store_close(source);
    cbm_store_close(target);
    return ok;
}

/* Give the source project its own handler for the local Route the seeded
 * HTTP_CALLS edge points at (caller-local HANDLES), as when a monorepo's
 * client code calls the API the same repo serves. (#1459) */
static bool cross_repo_seed_local_handler(const cross_repo_fixture_t *fixture,
                                          const char *source_project, const char *suffix) {
    char source_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    if (!source) {
        return false;
    }
    char local_route_qn[256];
    char handler_qn[256];
    snprintf(local_route_qn, sizeof(local_route_qn), "%s.local-route.%s", source_project, suffix);
    snprintf(handler_qn, sizeof(handler_qn), "%s.local-handle.%s", source_project, suffix);
    cbm_node_t route = {0};
    bool ok =
        cbm_store_find_node_by_qn(source, source_project, local_route_qn, &route) == CBM_STORE_OK;
    int64_t route_id = ok ? route.id : 0;
    if (ok) {
        cbm_node_free_fields(&route);
    }
    cbm_node_t handler = {.project = source_project,
                          .label = "Function",
                          .name = "handle_local",
                          .qualified_name = handler_qn,
                          .file_path = "server.c"};
    int64_t handler_id = ok ? cbm_store_upsert_node(source, &handler) : 0;
    cbm_edge_t handles = {.project = source_project,
                          .source_id = handler_id,
                          .target_id = route_id,
                          .type = "HANDLES"};
    ok = ok && route_id > 0 && handler_id > 0 && cbm_store_insert_edge(source, &handles) > 0;
    cbm_store_close(source);
    return ok;
}

/* Give the source project a canonical "__route__GET__<path>" Route with its
 * own handler, distinct from the node the seeded HTTP_CALLS points at — the
 * shape extraction produces for a method-less fetch() against a local
 * app.get() route. (#1459) */
static bool cross_repo_seed_local_get_route(const cross_repo_fixture_t *fixture,
                                            const char *source_project, const char *route_path) {
    char source_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    if (!source) {
        return false;
    }
    char route_qn[256];
    char handler_qn[256];
    snprintf(route_qn, sizeof(route_qn), "__route__GET__%s", route_path);
    snprintf(handler_qn, sizeof(handler_qn), "%s.local-get-handler", source_project);
    cbm_node_t route = {.project = source_project,
                        .label = "Route",
                        .name = route_path,
                        .qualified_name = route_qn,
                        .file_path = "server.c"};
    cbm_node_t handler = {.project = source_project,
                          .label = "Function",
                          .name = "handle_local_get",
                          .qualified_name = handler_qn,
                          .file_path = "server.c"};
    int64_t route_id = cbm_store_upsert_node(source, &route);
    int64_t handler_id = cbm_store_upsert_node(source, &handler);
    cbm_edge_t handles = {.project = source_project,
                          .source_id = handler_id,
                          .target_id = route_id,
                          .type = "HANDLES"};
    bool ok = route_id > 0 && handler_id > 0 && cbm_store_insert_edge(source, &handles) > 0;
    cbm_store_close(source);
    return ok;
}

static bool cross_repo_exec(const cross_repo_fixture_t *fixture, const char *project,
                            const char *sql) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_existing(path);
    if (!store) {
        return false;
    }
    char *error = NULL;
    int rc = sqlite3_exec(cbm_store_get_db(store), sql, NULL, NULL, &error);
    sqlite3_free(error);
    cbm_store_close(store);
    return rc == SQLITE_OK;
}

static int cross_repo_count_edges(const cross_repo_fixture_t *fixture, const char *project,
                                  const char *edge_type) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return -1;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (!store) {
        return -1;
    }
    int count = cbm_store_count_edges_by_type(store, project, edge_type);
    cbm_store_close(store);
    return count;
}

TEST(cross_repo_null_target_fails_without_dereference) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture) ||
        !cross_repo_create_project(&fixture, "null-target-source")) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to create isolated source project");
    }

    bool rejected = false;
#if defined(_WIN32)
    const char *targets[] = {NULL};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("null-target-source", targets, 1);
    rejected = result.failed;
    cbm_cross_repo_result_free(&result);
#else
    fflush(NULL);
    pid_t child = fork();
    if (child == 0) {
        const char *targets[] = {NULL};
        cbm_cross_repo_result_t result = cbm_cross_repo_match("null-target-source", targets, 1);
        cbm_cross_repo_result_free(&result);
        _exit(result.failed ? 0 : 2);
    }
    int status = 0;
    rejected = child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) &&
               WEXITSTATUS(status) == 0;
#endif

    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(rejected);
    PASS();
}

TEST(cross_repo_wildcard_keeps_projects_containing_internal_tokens) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "wildcard-source", "orders_config_service",
                                           "/config-orders", "a") &&
                 cross_repo_seed_http_pair(&fixture, "wildcard-source", "orders_cross_repo_service",
                                           "/cross-orders", "b") &&
                 cross_repo_seed_http_pair(&fixture, "wildcard-source", "orders-wal-service",
                                           "/wal-orders", "c") &&
                 cross_repo_seed_http_pair(&fixture, "wildcard-source", "orders-shm-service",
                                           "/shm-orders", "d");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed wildcard fixture");
    }

    const char *targets[] = {"*"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("wildcard-source", targets, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 4);
    ASSERT_EQ(result.http_edges, 4);
    PASS();
}

/* A project store written before the #768 edges.local_name_gen column: it
 * still answers read-only queries (list_projects shows it), but the
 * read-write open every cross-repo target needs refuses it until a reindex. */
static bool cross_repo_create_pre768_project(const cross_repo_fixture_t *fixture,
                                             const char *project) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    sqlite3 *db = NULL;
    if (sqlite3_open(path, &db) != SQLITE_OK) {
        sqlite3_close(db);
        return false;
    }
    char sql[1024];
    snprintf(sql, sizeof(sql),
             "CREATE TABLE projects(name TEXT PRIMARY KEY, indexed_at TEXT NOT NULL,"
             " root_path TEXT NOT NULL);"
             "CREATE TABLE nodes(id INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT NOT NULL,"
             " label TEXT NOT NULL, name TEXT NOT NULL, qualified_name TEXT NOT NULL,"
             " file_path TEXT DEFAULT '', start_line INTEGER DEFAULT 0,"
             " end_line INTEGER DEFAULT 0, properties TEXT DEFAULT '{}',"
             " UNIQUE(project, qualified_name));"
             "CREATE TABLE edges(id INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT NOT NULL,"
             " source_id INTEGER NOT NULL, target_id INTEGER NOT NULL, type TEXT NOT NULL,"
             " properties TEXT DEFAULT '{}', UNIQUE(source_id, target_id, type));"
             "INSERT INTO projects VALUES('%s', '2026-06-01T00:00:00Z', '/pre768');",
             project);
    bool ok = sqlite3_exec(db, sql, NULL, NULL, NULL) == SQLITE_OK;
    sqlite3_close(db);
    return ok;
}

/* #2133: ["*"] enumerated every store a read-only open accepts, then aborted
 * the whole run on the first one the matcher's read-write open refused — a
 * single pre-#768 index anywhere in the cache made the wildcard fail with
 * "missing, invalid, or not indexed" while naming the same live targets
 * worked. A store the matcher cannot use is not a wildcard target. */
TEST(cross_repo_wildcard_skips_pre768_store_issue2133) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "wild-src", "wild-api", "/orders", "w") &&
                 cross_repo_create_pre768_project(&fixture, "aa-pre768-store");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed pre-#768 wildcard fixture");
    }

    const char *targets[] = {"*"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("wild-src", targets, 1);
    int edges = cross_repo_count_edges(&fixture, "wild-src", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 1);
    ASSERT_EQ(result.http_edges, 1);
    ASSERT_EQ(edges, 1);
    PASS();
}

/* Naming an unusable store stays an error, but it must be refused during
 * validation, before the source's previous CROSS_* generation is deleted. */
TEST(cross_repo_named_pre768_target_fails_before_cleanup_issue2133) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "named-src", "named-api", "/orders", "n") &&
                 cross_repo_create_pre768_project(&fixture, "aa-pre768-store");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed pre-#768 named fixture");
    }

    const char *live[] = {"named-api"};
    cbm_cross_repo_result_t initial = cbm_cross_repo_match("named-src", live, 1);
    int before = cross_repo_count_edges(&fixture, "named-src", "CROSS_HTTP_CALLS");
    const char *with_pre768[] = {"named-api", "aa-pre768-store"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("named-src", with_pre768, 2);
    int after = cross_repo_count_edges(&fixture, "named-src", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&initial);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(initial.failed);
    ASSERT_EQ(before, 1);
    ASSERT_TRUE(result.failed);
    ASSERT_EQ(after, before);
    PASS();
}

/* Render the "cross_repo" status object the MCP/UI surfaces attach for
 * `project`, read from its store the way index_status does (query open). */
static char *cross_repo_status_json(const cross_repo_fixture_t *fixture, const char *project) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return NULL;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (!store) {
        return NULL;
    }
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, root);
    char *json = NULL;
    if (cbm_cross_repo_add_status_json(doc, root, store, project)) {
        json = yyjson_mut_write(doc, 0, NULL);
    }
    yyjson_mut_doc_free(doc);
    cbm_store_close(store);
    return json;
}

/* #2133 follow-up: an empty CROSS_* set could mean "never linked" or "linked,
 * nothing matched" and no surface told them apart. The source store records
 * each run; before any run the status says so explicitly. */
TEST(cross_repo_status_distinguishes_never_run_from_ran_without_links) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_create_project(&fixture, "status-src") &&
                 cross_repo_create_project(&fixture, "status-api");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed status fixture");
    }

    char *before = cross_repo_status_json(&fixture, "status-src");
    const char *targets[] = {"status-api"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("status-src", targets, 1);
    char *after = cross_repo_status_json(&fixture, "status-src");
    cross_repo_fixture_end(&fixture);

    bool before_never = before && strstr(before, "\"cross_repo\":{\"status\":\"never_run\"}");
    bool after_ran =
        after && strstr(after, "\"status\":\"ran\"") && strstr(after, "\"outcome\":\"complete\"") &&
        strstr(after, "\"targets\":[\"status-api\"]") && strstr(after, "\"projects_scanned\":1") &&
        strstr(after, "\"total_cross_edges\":0") && strstr(after, "\"last_run_at\":\"20");
    free(before);
    free(after);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_TRUE(before_never);
    ASSERT_TRUE(after_ran);
    PASS();
}

/* #2133 follow-up: ["*"] skips a pre-#768 store (it cannot be linked until a
 * reindex); the result must name it rather than silently covering fewer
 * projects, and the recorded status counts it. */
TEST(cross_repo_wildcard_reports_skipped_pre768_store) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "skip-src", "skip-api", "/orders", "s") &&
                 cross_repo_create_pre768_project(&fixture, "aa-pre768-store");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed skipped-store fixture");
    }

    const char *targets[] = {"*"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("skip-src", targets, 1);
    char *status = cross_repo_status_json(&fixture, "skip-src");
    cross_repo_fixture_end(&fixture);

    bool named = result.skipped_count == 1 && result.skipped_projects &&
                 strcmp(result.skipped_projects[0].project, "aa-pre768-store") == 0 &&
                 strcmp(result.skipped_projects[0].reason, "pre_768_schema") == 0;
    bool status_counts =
        status && strstr(status, "\"skipped_projects\":1") && strstr(status, "\"targets\":[\"*\"]");
    free(status);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 1);
    ASSERT_TRUE(named);
    ASSERT_TRUE(status_counts);
    PASS();
}

static bool cross_repo_seed_bounded_scan(const cross_repo_fixture_t *fixture,
                                         const char *source_project, const char *target_project) {
    enum { TEST_SCAN_ROWS = 4097 };
    char source_path[512];
    char target_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path)) ||
        !cross_repo_project_path(fixture, target_project, target_path, sizeof(target_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    cbm_store_t *target = cbm_store_open_path(target_path);
    if (!source || !target) {
        cbm_store_close(source);
        cbm_store_close(target);
        return false;
    }
    bool ok = cbm_store_upsert_project(source, source_project, fixture->cache) == CBM_STORE_OK &&
              cbm_store_upsert_project(target, target_project, fixture->cache) == CBM_STORE_OK;
    cbm_node_t caller = {.project = source_project,
                         .label = "Function",
                         .name = "bounded_caller",
                         .qualified_name = "bounded.source.caller",
                         .file_path = "client.c"};
    int64_t caller_id = ok ? cbm_store_upsert_node(source, &caller) : 0;
    ok = ok && caller_id > 0 &&
         sqlite3_exec(cbm_store_get_db(source), "BEGIN IMMEDIATE", NULL, NULL, NULL) == SQLITE_OK;
    for (int i = 0; ok && i < TEST_SCAN_ROWS; i++) {
        char name[64];
        char qn[96];
        snprintf(name, sizeof(name), "local_route_%d", i);
        snprintf(qn, sizeof(qn), "bounded.source.route.%d", i);
        cbm_node_t local_route = {.project = source_project,
                                  .label = "Route",
                                  .name = name,
                                  .qualified_name = qn,
                                  .file_path = "client.c"};
        int64_t route_id = cbm_store_upsert_node(source, &local_route);
        cbm_edge_t edge = {
            .project = source_project,
            .source_id = caller_id,
            .target_id = route_id,
            .type = "HTTP_CALLS",
            .properties_json = i == TEST_SCAN_ROWS - 1
                                   ? "{\"url_path\":\"/after-bound\",\"method\":\"GET\"}"
                                   : "{}",
        };
        ok = route_id > 0 && cbm_store_insert_edge(source, &edge) > 0;
    }
    if (ok) {
        ok = sqlite3_exec(cbm_store_get_db(source), "COMMIT", NULL, NULL, NULL) == SQLITE_OK;
    } else {
        (void)sqlite3_exec(cbm_store_get_db(source), "ROLLBACK", NULL, NULL, NULL);
    }

    cbm_node_t target_route = {.project = target_project,
                               .label = "Route",
                               .name = "GET /after-bound",
                               .qualified_name = "__route__GET__/after-bound",
                               .file_path = "server.c"};
    cbm_node_t handler = {.project = target_project,
                          .label = "Function",
                          .name = "bounded_handler",
                          .qualified_name = "bounded.target.handler",
                          .file_path = "server.c"};
    int64_t target_route_id = ok ? cbm_store_upsert_node(target, &target_route) : 0;
    int64_t handler_id = ok ? cbm_store_upsert_node(target, &handler) : 0;
    cbm_edge_t handles = {.project = target_project,
                          .source_id = handler_id,
                          .target_id = target_route_id,
                          .type = "HANDLES"};
    ok = ok && target_route_id > 0 && handler_id > 0 && cbm_store_insert_edge(target, &handles) > 0;
    cbm_store_close(source);
    cbm_store_close(target);
    return ok;
}

/* No row count decides which calls are matched: the scans stopped after 4,096
 * rows, so a call examined after 4,096 others never got its CROSS_HTTP_CALLS
 * edge even though the target serves its route. */
TEST(cross_repo_matches_calls_past_4096_rows) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_bounded_scan(&fixture, "bounded-source", "bounded-target");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed bounded scan fixture");
    }
    const char *target = "bounded-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("bounded-source", &target, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 1);
    ASSERT_EQ(result.http_edges, 1);
    PASS();
}

TEST(cross_repo_propagates_delete_failure) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "delete-source", "delete-target",
                                           "/delete-failure", "delete");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed delete failure fixture");
    }
    const char *target = "delete-target";
    cbm_cross_repo_result_t initial = cbm_cross_repo_match("delete-source", &target, 1);
    bool trigger_created =
        !initial.failed && initial.http_edges == 1 &&
        cross_repo_exec(&fixture, "delete-source",
                        "CREATE TRIGGER fail_cross_delete BEFORE DELETE ON edges "
                        "WHEN OLD.type = 'CROSS_HTTP_CALLS' BEGIN "
                        "SELECT RAISE(ABORT, 'forced cross delete failure'); END;");
    cbm_cross_repo_result_t failed = {0};
    if (trigger_created) {
        failed = cbm_cross_repo_match("delete-source", &target, 1);
    }
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&initial);
    cbm_cross_repo_result_free(&failed);

    ASSERT_TRUE(trigger_created);
    ASSERT_TRUE(failed.failed);
    ASSERT_EQ(failed.http_edges, 0);
    PASS();
}

TEST(cross_repo_failed_bidirectional_insert_is_not_counted) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "insert-source", "insert-target",
                                           "/insert-failure", "insert") &&
                 cross_repo_exec(&fixture, "insert-target",
                                 "CREATE TRIGGER fail_cross_insert BEFORE INSERT ON edges "
                                 "WHEN NEW.type = 'CROSS_HTTP_CALLS' BEGIN "
                                 "SELECT RAISE(ABORT, 'forced cross insert failure'); END;");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed insert failure fixture");
    }
    const char *target = "insert-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("insert-source", &target, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_TRUE(result.failed);
    ASSERT_EQ(result.http_edges, 0);
    ASSERT_EQ(result.projects_scanned, 0);
    PASS();
}

typedef struct {
    atomic_int *cancelled;
    int fired;
} cross_repo_cancel_hook_t;

static void cross_repo_cancel_after_target_write(const char *project, const char *edge_type,
                                                 void *opaque) {
    cross_repo_cancel_hook_t *hook = opaque;
    if (strcmp(project, "cancel-target-b") == 0 && strcmp(edge_type, "CROSS_HTTP_CALLS") == 0) {
        hook->fired++;
        atomic_store_explicit(hook->cancelled, 1, memory_order_release);
    }
}

TEST(cross_repo_cancel_mid_run_keeps_completed_target_and_stops_before_later_target) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "cancel-source", "cancel-target-a", "/cancel-a", "a") &&
        cross_repo_seed_http_pair(&fixture, "cancel-source", "cancel-target-b", "/cancel-b", "b") &&
        cross_repo_seed_http_pair(&fixture, "cancel-source", "cancel-target-c", "/cancel-c", "c");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed cancellation fixture");
    }

    atomic_int cancelled;
    atomic_init(&cancelled, 0);
    cross_repo_cancel_hook_t hook = {
        .cancelled = &cancelled,
    };

    const char *targets[] = {"cancel-target-c", "cancel-target-a", "cancel-target-b"};
    cbm_cross_repo_set_after_insert_hook_for_tests(cross_repo_cancel_after_target_write, &hook);
    cbm_cross_repo_result_t result =
        cbm_cross_repo_match_cancellable("cancel-source", targets, 3, &cancelled);
    cbm_cross_repo_set_after_insert_hook_for_tests(NULL, NULL);

    int completed_target_edges =
        cross_repo_count_edges(&fixture, "cancel-target-a", "CROSS_HTTP_CALLS");
    int interrupted_target_edges =
        cross_repo_count_edges(&fixture, "cancel-target-b", "CROSS_HTTP_CALLS");
    int later_target_edges =
        cross_repo_count_edges(&fixture, "cancel-target-c", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_EQ(hook.fired, 1);
    ASSERT_TRUE(result.cancelled);
    ASSERT_TRUE(result.partial_results);
    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 1);
    ASSERT_TRUE(completed_target_edges > 0);
    ASSERT_TRUE(interrupted_target_edges > 0);
    ASSERT_EQ(later_target_edges, 0);
    PASS();
}

TEST(cross_repo_pre_cancel_preserves_existing_cross_edges) {
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_http_pair(&fixture, "pre-cancel-source", "pre-cancel-target",
                                           "/pre-cancel", "pre");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed pre-cancel fixture");
    }

    const char *target = "pre-cancel-target";
    cbm_cross_repo_result_t initial = cbm_cross_repo_match("pre-cancel-source", &target, 1);
    int before = cross_repo_count_edges(&fixture, "pre-cancel-source", "CROSS_HTTP_CALLS");
    atomic_int cancelled;
    atomic_init(&cancelled, 1);
    cbm_cross_repo_result_t result =
        cbm_cross_repo_match_cancellable("pre-cancel-source", &target, 1, &cancelled);
    int after = cross_repo_count_edges(&fixture, "pre-cancel-source", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&initial);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(initial.failed);
    ASSERT_TRUE(before > 0);
    ASSERT_TRUE(result.cancelled);
    ASSERT_FALSE(result.partial_results);
    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 0);
    ASSERT_EQ(after, before);
    PASS();
}

/* #1133: a run whose targets resolve to nothing but the source project must
 * fail explicitly. It used to report "success" with projects_scanned:0 --
 * indistinguishable from "these services share no routes" -- and, worse, it
 * had already wiped the source's existing CROSS_* edges before noticing there
 * was nothing to match against. */
TEST(cross_repo_self_only_target_fails_and_keeps_edges_issue1133) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "self-source", "self-target", "/self-only", "self");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed self-only fixture");
    }

    const char *target = "self-target";
    cbm_cross_repo_result_t initial = cbm_cross_repo_match("self-source", &target, 1);
    int before = cross_repo_count_edges(&fixture, "self-source", "CROSS_HTTP_CALLS");
    const char *self = "self-source";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("self-source", &self, 1);
    int after = cross_repo_count_edges(&fixture, "self-source", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&initial);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(initial.failed);
    ASSERT_TRUE(before > 0);
    ASSERT_TRUE(result.failed);
    ASSERT_TRUE(result.no_targets);
    ASSERT_EQ(result.projects_scanned, 0);
    ASSERT_EQ(after, before);
    PASS();
}

/* #1133: ["*"] in a store that holds only the source project resolves to zero
 * targets -- same contract as an explicit self-only list. */
TEST(cross_repo_wildcard_with_no_other_project_fails_issue1133) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture) ||
        !cross_repo_create_project(&fixture, "lonely-source")) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to create isolated source project");
    }

    const char *targets[] = {"*"};
    cbm_cross_repo_result_t result = cbm_cross_repo_match("lonely-source", targets, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_TRUE(result.failed);
    ASSERT_TRUE(result.no_targets);
    ASSERT_EQ(result.projects_scanned, 0);
    PASS();
}

/* Add the internal "<name>::missed" miss-graph row that indexing writes into
 * the SAME db whenever a file parses partially. */
static bool cross_repo_add_missed_shadow(const cross_repo_fixture_t *fixture, const char *project) {
    char path[512];
    char shadow[256];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    snprintf(shadow, sizeof(shadow), "%s::missed", project);
    cbm_store_t *store = cbm_store_open_path(path);
    if (!store) {
        return false;
    }
    bool ok = cbm_store_upsert_project(store, shadow, fixture->cache) == CBM_STORE_OK;
    cbm_store_close(store);
    return ok;
}

/* #1609: any project that has ever recorded a parse miss carries a
 * "<name>::missed" shadow row in its own db. cr_store_has_exact_project
 * demanded count == 1 over ALL rows, so that second row made the project
 * unresolvable — as source AND as target — and the whole feature failed with
 * "not indexed" for a project that plainly was. mcp.c already solved exactly
 * this shape for list_projects in #1044; this site never learned it.
 *
 * The control is the pair without shadow rows: the tests above already prove
 * that path returns edges, so a regression here cannot hide behind a fixture
 * that never matched in the first place. */
TEST(cross_repo_accepts_project_with_missed_shadow_row_issue1609) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "shadow-source", "shadow-target", "/orders", "s") &&
        cross_repo_add_missed_shadow(&fixture, "shadow-source") &&
        cross_repo_add_missed_shadow(&fixture, "shadow-target");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed shadow-row fixture");
    }

    const char *target = "shadow-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("shadow-source", &target, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.projects_scanned, 1);
    ASSERT_EQ(result.http_edges, 1);
    PASS();
}

/* #1459 floor: a caller whose own project handles the route it calls is
 * calling itself — another project exposing the same path is not evidence of
 * a cross-service call. Neither direction of the pass may link it. */
TEST(cross_repo_caller_local_handler_blocks_cross_http_issue1459) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "mono-1459", "api-1459", "/api/users", "mono") &&
        cross_repo_seed_local_handler(&fixture, "mono-1459", "mono");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed caller-local route fixture");
    }
    const char *target = "api-1459";
    cbm_cross_repo_result_t fwd = cbm_cross_repo_match("mono-1459", &target, 1);
    const char *consumer = "mono-1459";
    cbm_cross_repo_result_t rev = cbm_cross_repo_match("api-1459", &consumer, 1);
    int mono_edges = cross_repo_count_edges(&fixture, "mono-1459", "CROSS_HTTP_CALLS");
    int api_edges = cross_repo_count_edges(&fixture, "api-1459", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&fwd);
    cbm_cross_repo_result_free(&rev);

    ASSERT_FALSE(fwd.failed);
    ASSERT_FALSE(rev.failed);
    ASSERT_EQ(fwd.http_edges, 0);
    ASSERT_EQ(rev.http_edges, 0);
    ASSERT_EQ(mono_edges, 0);
    ASSERT_EQ(api_edges, 0);
    PASS();
}

/* #1459 floor, real-world shape: a method-less client call points at the ANY
 * Route node, while the caller's own handler sits on the GET node for the same
 * path. The call is still served in-project and must not cross. */
TEST(cross_repo_methodless_call_to_local_get_route_blocks_cross_http_issue1459) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "mono2-1459", "api3-1459", "/api/users", "mono2") &&
        cross_repo_exec(&fixture, "mono2-1459",
                        "UPDATE edges SET properties = '{\"url_path\":\"/api/users\"}' "
                        "WHERE type = 'HTTP_CALLS';") &&
        cross_repo_seed_local_get_route(&fixture, "mono2-1459", "/api/users");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed method-less caller-local fixture");
    }
    const char *target = "api3-1459";
    cbm_cross_repo_result_t fwd = cbm_cross_repo_match("mono2-1459", &target, 1);
    const char *consumer = "mono2-1459";
    cbm_cross_repo_result_t rev = cbm_cross_repo_match("api3-1459", &consumer, 1);
    int mono_edges = cross_repo_count_edges(&fixture, "mono2-1459", "CROSS_HTTP_CALLS");
    int api_edges = cross_repo_count_edges(&fixture, "api3-1459", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&fwd);
    cbm_cross_repo_result_free(&rev);

    ASSERT_FALSE(fwd.failed);
    ASSERT_FALSE(rev.failed);
    ASSERT_EQ(fwd.http_edges, 0);
    ASSERT_EQ(rev.http_edges, 0);
    ASSERT_EQ(mono_edges, 0);
    ASSERT_EQ(api_edges, 0);
    PASS();
}

/* Control for the #1459 floor: without a caller-local handler the path match
 * still links the caller to the remote handler, in both run directions. */
TEST(cross_repo_caller_without_local_handler_keeps_cross_http_issue1459) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        cross_repo_seed_http_pair(&fixture, "client-1459", "api2-1459", "/api/users", "client");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed remote-only route fixture");
    }
    const char *target = "api2-1459";
    cbm_cross_repo_result_t fwd = cbm_cross_repo_match("client-1459", &target, 1);
    int client_edges = cross_repo_count_edges(&fixture, "client-1459", "CROSS_HTTP_CALLS");
    int api_edges = cross_repo_count_edges(&fixture, "api2-1459", "CROSS_HTTP_CALLS");
    const char *consumer = "client-1459";
    cbm_cross_repo_result_t rev = cbm_cross_repo_match("api2-1459", &consumer, 1);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&fwd);
    cbm_cross_repo_result_free(&rev);

    ASSERT_FALSE(fwd.failed);
    ASSERT_FALSE(rev.failed);
    ASSERT_EQ(fwd.http_edges, 1);
    ASSERT_EQ(rev.http_edges, 1);
    ASSERT_EQ(client_edges, 1);
    ASSERT_EQ(api_edges, 1);
    PASS();
}

static bool cross_repo_seed_server_route(const cross_repo_fixture_t *fixture,
                                         const char *target_project, const char *method,
                                         const char *route_path, const char *handler_name) {
    char target_path[512];
    if (!cross_repo_project_path(fixture, target_project, target_path, sizeof(target_path))) {
        return false;
    }
    cbm_store_t *target = cbm_store_open_path(target_path);
    if (!target) {
        return false;
    }
    bool ok = cbm_store_upsert_project(target, target_project, fixture->cache) == CBM_STORE_OK;
    char target_route_qn[256];
    char handler_qn[256];
    char route_name[128];
    snprintf(target_route_qn, sizeof(target_route_qn), "__route__%s__%s", method, route_path);
    snprintf(handler_qn, sizeof(handler_qn), "%s.%s", target_project, handler_name);
    snprintf(route_name, sizeof(route_name), "%s %s", method, route_path);

    cbm_node_t target_route = {.project = target_project,
                               .label = "Route",
                               .name = route_name,
                               .qualified_name = target_route_qn,
                               .file_path = "server.java"};
    cbm_node_t handler = {.project = target_project,
                          .label = "Function",
                          .name = handler_name,
                          .qualified_name = handler_qn,
                          .file_path = "server.java"};
    int64_t target_route_id = ok ? cbm_store_upsert_node(target, &target_route) : 0;
    int64_t handler_id = ok ? cbm_store_upsert_node(target, &handler) : 0;
    cbm_edge_t handles = {.project = target_project,
                          .source_id = handler_id,
                          .target_id = target_route_id,
                          .type = "HANDLES"};
    ok = ok && target_route_id > 0 && handler_id > 0 && cbm_store_insert_edge(target, &handles) > 0;
    cbm_store_close(target);
    return ok;
}

static bool cross_repo_seed_client_call(const cross_repo_fixture_t *fixture,
                                        const char *source_project, const char *caller_name,
                                        const char *callee_name, const char *url_path,
                                        const char *method) {
    char source_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    if (!source) {
        return false;
    }
    bool ok = cbm_store_upsert_project(source, source_project, fixture->cache) == CBM_STORE_OK;
    char caller_qn[256];
    char local_route_qn[256];
    char edge_props[512];
    snprintf(caller_qn, sizeof(caller_qn), "%s.%s", source_project, caller_name);
    snprintf(local_route_qn, sizeof(local_route_qn), "__route__%s__%s", method ? method : "ANY",
             url_path);
    if (method) {
        snprintf(edge_props, sizeof(edge_props),
                 "{\"callee\":\"%s\",\"url_path\":\"%s\",\"method\":\"%s\"}", callee_name, url_path,
                 method);
    } else {
        snprintf(edge_props, sizeof(edge_props), "{\"callee\":\"%s\",\"url_path\":\"%s\"}",
                 callee_name, url_path);
    }
    cbm_node_t caller = {.project = source_project,
                         .label = "Function",
                         .name = caller_name,
                         .qualified_name = caller_qn,
                         .file_path = "item.service.ts"};
    cbm_node_t local_route = {.project = source_project,
                              .label = "Route",
                              .name = url_path,
                              .qualified_name = local_route_qn,
                              .file_path = "item.service.ts"};
    int64_t caller_id = ok ? cbm_store_upsert_node(source, &caller) : 0;
    int64_t local_route_id = ok ? cbm_store_upsert_node(source, &local_route) : 0;
    cbm_edge_t http_call = {.project = source_project,
                            .source_id = caller_id,
                            .target_id = local_route_id,
                            .type = "HTTP_CALLS",
                            .properties_json = edge_props};
    ok = ok && caller_id > 0 && local_route_id > 0 && cbm_store_insert_edge(source, &http_call) > 0;
    cbm_store_close(source);
    return ok;
}

static int cross_repo_count_edges_like(const cross_repo_fixture_t *fixture, const char *project,
                                       const char *edge_type, const char *pattern) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return -1;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (!store) {
        return -1;
    }
    sqlite3_stmt *s = NULL;
    int count = -1;
    if (sqlite3_prepare_v2(
            cbm_store_get_db(store),
            "SELECT COUNT(*) FROM edges WHERE project = ?1 AND type = ?2 AND properties LIKE ?3",
            -1, &s, NULL) == SQLITE_OK) {
        sqlite3_bind_text(s, 1, project, -1, SQLITE_STATIC);
        sqlite3_bind_text(s, 2, edge_type, -1, SQLITE_STATIC);
        sqlite3_bind_text(s, 3, pattern, -1, SQLITE_STATIC);
        if (sqlite3_step(s) == SQLITE_ROW) {
            count = sqlite3_column_int(s, 0);
        }
        sqlite3_finalize(s);
    }
    cbm_store_close(store);
    return count;
}

/* #2768: Angular HttpClient calls must match cross-repo routes with exact HTTP verbs.
 * When client makes GET requests to /items/list, /items/42, and /items/job/10,
 * and the server defines overlapping routes:
 *   DELETE /items/{id} (seeded first in DB)
 *   GET    /items/{id} (seeded second in DB)
 *   POST   /items/{parentId}/{id} (seeded first in DB)
 *   GET    /items/job/{jobId} (seeded second in DB)
 * the fuzzy route matcher must enforce method compatibility, linking the GET calls
 * to their respective GET endpoints and never to DELETE or POST endpoints.
 * getItem and getJob are seeded WITHOUT a method property (an edge written by an
 * index that did not record the verb): the matcher must infer GET from the
 * callee's verb suffix, or the method-less fuzzy match lands on the DELETE / POST
 * route seeded first. getItems keeps its explicit "GET". */
TEST(cross_repo_angular_http_client_exact_verb_matching_issue2768) {
    cross_repo_fixture_t fixture;
    bool setup =
        cross_repo_fixture_begin(&fixture) &&
        /* Target server with overlapping endpoints */
        cross_repo_seed_server_route(&fixture, "api-2768", "GET", "/items/list",
                                     "handle_list_items") &&
        cross_repo_seed_server_route(&fixture, "api-2768", "DELETE", "/items/{}",
                                     "handle_delete_item") &&
        cross_repo_seed_server_route(&fixture, "api-2768", "GET", "/items/{}", "handle_get_item") &&
        cross_repo_seed_server_route(&fixture, "api-2768", "POST", "/items/{}/{}",
                                     "handle_post_nested_item") &&
        cross_repo_seed_server_route(&fixture, "api-2768", "GET", "/items/job/{}",
                                     "handle_get_job") &&
        /* Angular client making GET requests */
        cross_repo_seed_client_call(&fixture, "angular-2768", "getItems", "this.http.get",
                                    "/items/list", "GET") &&
        cross_repo_seed_client_call(&fixture, "angular-2768", "getItem", "this.http.get",
                                    "/items/42", NULL) &&
        cross_repo_seed_client_call(&fixture, "angular-2768", "getJob", "this.http.get",
                                    "/items/job/10", NULL);
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed issue 2768 fixture");
    }

    const char *target = "api-2768";
    cbm_cross_repo_result_t fwd = cbm_cross_repo_match("angular-2768", &target, 1);
    ASSERT_FALSE(fwd.failed);
    ASSERT_EQ(fwd.http_edges, 3);

    /* Assert that client CROSS_HTTP_CALLS edges are linked to GET handlers, not DELETE or POST */
    ASSERT_EQ(cross_repo_count_edges_like(&fixture, "angular-2768", "CROSS_HTTP_CALLS",
                                          "%handle_delete_item%"),
              0);
    ASSERT_EQ(cross_repo_count_edges_like(&fixture, "angular-2768", "CROSS_HTTP_CALLS",
                                          "%handle_post_nested_item%"),
              0);
    ASSERT_EQ(cross_repo_count_edges_like(&fixture, "angular-2768", "CROSS_HTTP_CALLS",
                                          "%handle_list_items%"),
              1);
    ASSERT_EQ(cross_repo_count_edges_like(&fixture, "angular-2768", "CROSS_HTTP_CALLS",
                                          "%handle_get_item%"),
              1);
    ASSERT_EQ(cross_repo_count_edges_like(&fixture, "angular-2768", "CROSS_HTTP_CALLS",
                                          "%handle_get_job%"),
              1);

    /* Reverse pass */
    const char *consumer = "angular-2768";
    cbm_cross_repo_result_t rev = cbm_cross_repo_match("api-2768", &consumer, 1);
    ASSERT_FALSE(rev.failed);
    ASSERT_EQ(rev.http_edges, 3);

    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&fwd);
    cbm_cross_repo_result_free(&rev);
    PASS();
}

/* ── #3266: CROSS_* edge properties must be valid JSON ─────────── */

/* Seed a method-less HTTP_CALLS edge whose url_path is written through yyjson,
 * so the seed holds correctly escaped JSON, plus a handled target Route.
 * Caller and handler metadata are caller-chosen so tests can put JSON
 * metacharacters into every value the cross-repo pass copies into its props. */
static bool cross_repo_seed_escaped_http_pair(const cross_repo_fixture_t *fixture,
                                              const char *source_project,
                                              const char *target_project, const char *url_path,
                                              const char *target_route_qn, const char *caller_name,
                                              const char *handler_name, const char *handler_file) {
    char source_path[512];
    char target_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path)) ||
        !cross_repo_project_path(fixture, target_project, target_path, sizeof(target_path))) {
        return false;
    }
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    char *edge_props = NULL;
    if (root) {
        yyjson_mut_doc_set_root(doc, root);
        yyjson_mut_obj_add_str(doc, root, "callee", "urllib.parse.quote_plus");
        yyjson_mut_obj_add_str(doc, root, "url_path", url_path);
        edge_props = yyjson_mut_write(doc, 0, NULL);
    }
    yyjson_mut_doc_free(doc);
    cbm_store_t *source = cbm_store_open_path(source_path);
    cbm_store_t *target = cbm_store_open_path(target_path);
    bool ok = edge_props && source && target &&
              cbm_store_upsert_project(source, source_project, fixture->cache) == CBM_STORE_OK &&
              cbm_store_upsert_project(target, target_project, fixture->cache) == CBM_STORE_OK;

    char caller_qn[256];
    char local_route_qn[256];
    char handler_qn[256];
    snprintf(caller_qn, sizeof(caller_qn), "%s.caller", source_project);
    snprintf(local_route_qn, sizeof(local_route_qn), "%s.local-route", source_project);
    snprintf(handler_qn, sizeof(handler_qn), "%s.handler", target_project);

    cbm_node_t caller = {.project = source_project,
                         .label = "Function",
                         .name = caller_name,
                         .qualified_name = caller_qn,
                         .file_path = "client.py"};
    cbm_node_t local_route = {.project = source_project,
                              .label = "Route",
                              .name = "local route",
                              .qualified_name = local_route_qn,
                              .file_path = "client.py"};
    int64_t caller_id = ok ? cbm_store_upsert_node(source, &caller) : 0;
    int64_t local_route_id = ok ? cbm_store_upsert_node(source, &local_route) : 0;
    cbm_edge_t http_call = {.project = source_project,
                            .source_id = caller_id,
                            .target_id = local_route_id,
                            .type = "HTTP_CALLS",
                            .properties_json = edge_props};
    ok = ok && caller_id > 0 && local_route_id > 0 && cbm_store_insert_edge(source, &http_call) > 0;

    cbm_node_t target_route = {.project = target_project,
                               .label = "Route",
                               .name = "target route",
                               .qualified_name = target_route_qn,
                               .file_path = handler_file};
    cbm_node_t handler = {.project = target_project,
                          .label = "Function",
                          .name = handler_name,
                          .qualified_name = handler_qn,
                          .file_path = handler_file};
    int64_t target_route_id = ok ? cbm_store_upsert_node(target, &target_route) : 0;
    int64_t handler_id = ok ? cbm_store_upsert_node(target, &handler) : 0;
    cbm_edge_t handles = {.project = target_project,
                          .source_id = handler_id,
                          .target_id = target_route_id,
                          .type = "HANDLES"};
    ok = ok && target_route_id > 0 && handler_id > 0 && cbm_store_insert_edge(target, &handles) > 0;

    cbm_store_close(source);
    cbm_store_close(target);
    free(edge_props);
    return ok;
}

/* Seed an emitter → Channel (EMITS) in the source and a listener → Channel
 * (LISTENS_ON) with the same channel name in the target. */
static bool cross_repo_seed_channel_pair(const cross_repo_fixture_t *fixture,
                                         const char *source_project, const char *target_project,
                                         const char *channel_name, const char *channel_props) {
    char source_path[512];
    char target_path[512];
    if (!cross_repo_project_path(fixture, source_project, source_path, sizeof(source_path)) ||
        !cross_repo_project_path(fixture, target_project, target_path, sizeof(target_path))) {
        return false;
    }
    cbm_store_t *source = cbm_store_open_path(source_path);
    cbm_store_t *target = cbm_store_open_path(target_path);
    bool ok = source && target &&
              cbm_store_upsert_project(source, source_project, fixture->cache) == CBM_STORE_OK &&
              cbm_store_upsert_project(target, target_project, fixture->cache) == CBM_STORE_OK;

    char emitter_qn[256];
    char source_channel_qn[256];
    char listener_qn[256];
    char target_channel_qn[256];
    snprintf(emitter_qn, sizeof(emitter_qn), "%s.emitter", source_project);
    snprintf(source_channel_qn, sizeof(source_channel_qn), "%s.channel", source_project);
    snprintf(listener_qn, sizeof(listener_qn), "%s.listener", target_project);
    snprintf(target_channel_qn, sizeof(target_channel_qn), "%s.channel", target_project);

    cbm_node_t emitter = {.project = source_project,
                          .label = "Function",
                          .name = "emit_event",
                          .qualified_name = emitter_qn,
                          .file_path = "emitter.py"};
    cbm_node_t source_channel = {.project = source_project,
                                 .label = "Channel",
                                 .name = channel_name,
                                 .qualified_name = source_channel_qn,
                                 .file_path = "emitter.py",
                                 .properties_json = channel_props};
    int64_t emitter_id = ok ? cbm_store_upsert_node(source, &emitter) : 0;
    int64_t source_channel_id = ok ? cbm_store_upsert_node(source, &source_channel) : 0;
    cbm_edge_t emits = {.project = source_project,
                        .source_id = emitter_id,
                        .target_id = source_channel_id,
                        .type = "EMITS"};
    ok = ok && emitter_id > 0 && source_channel_id > 0 && cbm_store_insert_edge(source, &emits) > 0;

    cbm_node_t listener = {.project = target_project,
                           .label = "Function",
                           .name = "on_event",
                           .qualified_name = listener_qn,
                           .file_path = "listener.py"};
    cbm_node_t target_channel = {.project = target_project,
                                 .label = "Channel",
                                 .name = channel_name,
                                 .qualified_name = target_channel_qn,
                                 .file_path = "listener.py",
                                 .properties_json = channel_props};
    int64_t listener_id = ok ? cbm_store_upsert_node(target, &listener) : 0;
    int64_t target_channel_id = ok ? cbm_store_upsert_node(target, &target_channel) : 0;
    cbm_edge_t listens = {.project = target_project,
                          .source_id = listener_id,
                          .target_id = target_channel_id,
                          .type = "LISTENS_ON"};
    ok = ok && listener_id > 0 && target_channel_id > 0 &&
         cbm_store_insert_edge(target, &listens) > 0;

    cbm_store_close(source);
    cbm_store_close(target);
    return ok;
}

/* Count edges of edge_type in project whose properties are valid JSON and
 * carry exactly `expected` at json_path. -1 on a query error. */
static int cross_repo_count_props_equal(const cross_repo_fixture_t *fixture, const char *project,
                                        const char *edge_type, const char *json_path,
                                        const char *expected) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return -1;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (!store) {
        return -1;
    }
    sqlite3_stmt *s = NULL;
    int count = -1;
    if (sqlite3_prepare_v2(cbm_store_get_db(store),
                           "SELECT COUNT(*) FROM edges WHERE project = ?1 AND type = ?2 "
                           "AND json_valid(properties) AND json_extract(properties, ?3) = ?4",
                           -1, &s, NULL) == SQLITE_OK) {
        sqlite3_bind_text(s, 1, project, -1, SQLITE_STATIC);
        sqlite3_bind_text(s, 2, edge_type, -1, SQLITE_STATIC);
        sqlite3_bind_text(s, 3, json_path, -1, SQLITE_STATIC);
        sqlite3_bind_text(s, 4, expected, -1, SQLITE_STATIC);
        if (sqlite3_step(s) == SQLITE_ROW) {
            count = sqlite3_column_int(s, 0);
        }
        sqlite3_finalize(s);
    }
    cbm_store_close(store);
    return count;
}

/* Count CROSS_* edges in project whose properties are not valid JSON. */
static int cross_repo_count_invalid_cross_props(const cross_repo_fixture_t *fixture,
                                                const char *project) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return -1;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (!store) {
        return -1;
    }
    sqlite3_stmt *s = NULL;
    int count = -1;
    if (sqlite3_prepare_v2(cbm_store_get_db(store),
                           "SELECT COUNT(*) FROM edges WHERE project = ?1 "
                           "AND type LIKE 'CROSS_%' AND NOT json_valid(properties)",
                           -1, &s, NULL) == SQLITE_OK) {
        sqlite3_bind_text(s, 1, project, -1, SQLITE_STATIC);
        if (sqlite3_step(s) == SQLITE_ROW) {
            count = sqlite3_column_int(s, 0);
        }
        sqlite3_finalize(s);
    }
    cbm_store_close(store);
    return count;
}

/* #3266: a url_path holding an escaped quote was cut at the quote by the
 * props reader (leaving a trailing backslash) and pasted unescaped into the
 * CROSS_* props, so the insert failed with "malformed JSON" and the whole run
 * reported the projects as not indexed. The quoted URL resolves to "/" and
 * matches the target's handled POST "/" (as zitadel's debug_events route
 * does for synapse's test URL); both directions must store valid props that
 * round-trip the original URL. */
TEST(cross_repo_quoted_url_path_yields_valid_props_issue3266) {
    const char *url = "https://x?a\"b";
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_escaped_http_pair(&fixture, "quote-source", "quote-target", url,
                                                   "__route__POST__/", "build_link", "create_thing",
                                                   "svc.proto");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed quoted url fixture");
    }
    const char *target = "quote-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("quote-source", &target, 1);
    int fwd = cross_repo_count_props_equal(&fixture, "quote-source", "CROSS_HTTP_CALLS",
                                           "$.url_path", url);
    int rev = cross_repo_count_props_equal(&fixture, "quote-target", "CROSS_HTTP_CALLS",
                                           "$.url_path", url);
    int invalid_src = cross_repo_count_invalid_cross_props(&fixture, "quote-source");
    int invalid_tgt = cross_repo_count_invalid_cross_props(&fixture, "quote-target");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.http_edges, 1);
    ASSERT_EQ(fwd, 1);
    ASSERT_EQ(rev, 1);
    ASSERT_EQ(invalid_src, 0);
    ASSERT_EQ(invalid_tgt, 0);
    PASS();
}

/* #3266: handler and caller names and files are copied from node rows into
 * the CROSS_* props; quotes and backslashes in them must be escaped too. */
TEST(cross_repo_escapes_handler_and_caller_names_issue3266) {
    const char *caller_name = "call\"er";
    const char *handler_name = "handle\"it\\";
    const char *handler_file = "srv\\a\"b.py";
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_escaped_http_pair(&fixture, "names-source", "names-target",
                                                   "/escape", "__route__GET__/escape", caller_name,
                                                   handler_name, handler_file);
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to seed escaped names fixture");
    }
    const char *target = "names-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("names-source", &target, 1);
    int fwd_function = cross_repo_count_props_equal(&fixture, "names-source", "CROSS_HTTP_CALLS",
                                                    "$.target_function", handler_name);
    int fwd_file = cross_repo_count_props_equal(&fixture, "names-source", "CROSS_HTTP_CALLS",
                                                "$.target_file", handler_file);
    int rev_function = cross_repo_count_props_equal(&fixture, "names-target", "CROSS_HTTP_CALLS",
                                                    "$.target_function", caller_name);
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.http_edges, 1);
    ASSERT_EQ(fwd_function, 1);
    ASSERT_EQ(fwd_file, 1);
    ASSERT_EQ(rev_function, 1);
    PASS();
}

/* #3266: channel names are not length-bounded. With the fixed props buffer, a
 * long channel name pushed the append offset past the buffer, so the next
 * append (the transport) computed a wrapped-around remaining size and wrote
 * beyond the stack buffer, and the truncated props then failed the insert. */
TEST(cross_repo_long_channel_name_props_issue3266) {
    enum { LONG_CHANNEL_LEN = 3000 };
    char *channel_name = malloc(LONG_CHANNEL_LEN + 1);
    if (!channel_name) {
        FAIL("failed to allocate channel name");
    }
    memset(channel_name, 'c', LONG_CHANNEL_LEN);
    channel_name[LONG_CHANNEL_LEN] = '\0';
    cross_repo_fixture_t fixture;
    bool setup = cross_repo_fixture_begin(&fixture) &&
                 cross_repo_seed_channel_pair(&fixture, "channel-source", "channel-target",
                                              channel_name, "{\"transport\":\"redis\"}");
    if (!setup) {
        cross_repo_fixture_end(&fixture);
        free(channel_name);
        FAIL("failed to seed long channel fixture");
    }
    const char *target = "channel-target";
    cbm_cross_repo_result_t result = cbm_cross_repo_match("channel-source", &target, 1);
    int fwd = cross_repo_count_props_equal(&fixture, "channel-source", "CROSS_CHANNEL",
                                           "$.channel_name", channel_name);
    int rev = cross_repo_count_props_equal(&fixture, "channel-target", "CROSS_CHANNEL",
                                           "$.channel_name", channel_name);
    int fwd_transport = cross_repo_count_props_equal(&fixture, "channel-source", "CROSS_CHANNEL",
                                                     "$.transport", "redis");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);
    free(channel_name);

    ASSERT_FALSE(result.failed);
    ASSERT_EQ(result.channel_edges, 1);
    ASSERT_EQ(fwd, 1);
    ASSERT_EQ(rev, 1);
    ASSERT_EQ(fwd_transport, 1);
    PASS();
}

/* #1611: vanilla JS `fetch(url, { method: 'POST' })` and `axios({ url, method })`
 * must extract the literal HTTP verb so cross-repo matching links to the exact
 * Express handler (`app.post('/api/orders', createOrder)`) and never falls onto
 * a competing decoy verb (`app.get('/api/orders', listOrders)`) or links a GET
 * call to a POST-only route. */
TEST(cross_repo_js_fetch_options_method_matches_exact_route_issue1611) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }

    char client_dir[256];
    char server_dir[256];
    snprintf(client_dir, sizeof(client_dir), "/tmp/cbm_cr1611_cli_XXXXXX");
    snprintf(server_dir, sizeof(server_dir), "/tmp/cbm_cr1611_srv_XXXXXX");
    if (!cbm_mkdtemp(client_dir)) {
        cross_repo_fixture_end(&fixture);
        FAIL("client tmpdir");
    }
    if (!cbm_mkdtemp(server_dir)) {
        th_rmtree(client_dir);
        cross_repo_fixture_end(&fixture);
        FAIL("server tmpdir");
    }

    bool wrote =
        th_write_file(TH_PATH(server_dir, "src/server.js"),
                      "const express = require('express');\n"
                      "const app = express();\n"
                      "function listOrders(req, res) { return res.json([]); }\n"
                      "function createOrder(req, res) { return res.json({ ok: true }); }\n"
                      "function deleteOrder(req, res) { return res.json({ deleted: true }); }\n"
                      "function updateOrder(req, res) { return res.json({ updated: true }); }\n"
                      "function onlyPost(req, res) { return res.json({ posted: true }); }\n"
                      "app.get('/api/orders', listOrders);\n"
                      "app.post('/api/orders', createOrder);\n"
                      "app.delete('/api/orders/:id', deleteOrder);\n"
                      "app.put('/api/orders/:id', updateOrder);\n"
                      "app.post('/api/only-post', onlyPost);\n") == 0 &&
        th_write_file(TH_PATH(client_dir, "src/client.js"),
                      "import axios from 'axios';\n"
                      "export function submitOrder() {\n"
                      "  return fetch('http://svc/api/orders', { method: 'POST' });\n"
                      "}\n"
                      "export function editOrder() {\n"
                      "  return axios({ url: 'http://svc/api/orders/42', method: 'PUT' });\n"
                      "}\n"
                      "export function wrongVerbRead() {\n"
                      "  return fetch('http://svc/api/only-post', { method: 'GET' });\n"
                      "}\n") == 0;

    cbm_pipeline_t *srv_p = wrote ? cbm_pipeline_new(server_dir, NULL, CBM_MODE_FULL) : NULL;
    cbm_pipeline_t *cli_p = srv_p ? cbm_pipeline_new(client_dir, NULL, CBM_MODE_FULL) : NULL;
    int srv_rc = srv_p ? cbm_pipeline_run(srv_p) : -1;
    int cli_rc = cli_p ? cbm_pipeline_run(cli_p) : -1;

    char srv_project[256] = {0};
    char cli_project[256] = {0};
    if (srv_rc == 0 && cli_rc == 0) {
        snprintf(srv_project, sizeof(srv_project), "%s", cbm_pipeline_project_name(srv_p));
        snprintf(cli_project, sizeof(cli_project), "%s", cbm_pipeline_project_name(cli_p));
    }
    cbm_pipeline_free(cli_p);
    cbm_pipeline_free(srv_p);

    if (!wrote || srv_rc != 0 || cli_rc != 0) {
        th_rmtree(client_dir);
        th_rmtree(server_dir);
        cross_repo_fixture_end(&fixture);
        FAIL("failed to index cross-repo #1611 fixtures");
    }

    const char *target = srv_project;
    cbm_cross_repo_result_t result = cbm_cross_repo_match(cli_project, &target, 1);

    int to_create = cross_repo_count_props_equal(&fixture, cli_project, "CROSS_HTTP_CALLS",
                                                 "$.target_function", "createOrder");
    int to_list = cross_repo_count_props_equal(&fixture, cli_project, "CROSS_HTTP_CALLS",
                                               "$.target_function", "listOrders");
    int to_update = cross_repo_count_props_equal(&fixture, cli_project, "CROSS_HTTP_CALLS",
                                                 "$.target_function", "updateOrder");
    int to_delete = cross_repo_count_props_equal(&fixture, cli_project, "CROSS_HTTP_CALLS",
                                                 "$.target_function", "deleteOrder");
    int to_only_post = cross_repo_count_props_equal(&fixture, cli_project, "CROSS_HTTP_CALLS",
                                                    "$.target_function", "onlyPost");
    int post_edges =
        cross_repo_count_props_equal(&fixture, cli_project, "HTTP_CALLS", "$.method", "POST");
    int put_edges =
        cross_repo_count_props_equal(&fixture, cli_project, "HTTP_CALLS", "$.method", "PUT");
    int get_edges =
        cross_repo_count_props_equal(&fixture, cli_project, "HTTP_CALLS", "$.method", "GET");
    int rev_submit = cross_repo_count_props_equal(&fixture, srv_project, "CROSS_HTTP_CALLS",
                                                  "$.target_function", "submitOrder");
    int rev_wrong = cross_repo_count_props_equal(&fixture, srv_project, "CROSS_HTTP_CALLS",
                                                 "$.target_function", "wrongVerbRead");

    th_rmtree(client_dir);
    th_rmtree(server_dir);
    cross_repo_fixture_end(&fixture);
    bool failed = result.failed;
    int http_edges = result.http_edges;
    cbm_cross_repo_result_free(&result);

    ASSERT_FALSE(failed);
    ASSERT_EQ(http_edges, 2);
    ASSERT_EQ(to_create, 1);
    ASSERT_EQ(to_list, 0);
    ASSERT_EQ(to_update, 1);
    ASSERT_EQ(to_delete, 0);
    ASSERT_EQ(to_only_post, 0);
    ASSERT_EQ(post_edges, 1);
    ASSERT_EQ(put_edges, 1);
    ASSERT_EQ(get_edges, 1);
    ASSERT_EQ(rev_submit, 1);
    ASSERT_EQ(rev_wrong, 0);
    PASS();
}

/* Write a Go repo that calls CartService/GetCart and WishlistService/GetCart
 * through generated clients. The fillers take it past MIN_FILES_FOR_PARALLEL
 * (50): only the parallel route emits GRPC_CALLS. `cart_package` is the proto
 * package the CartService client names, NULL when it names none. */
static bool cross_repo_write_grpc_client(const char *dir, const char *cart_package) {
    static const char *const services[] = {"Cart", "Wishlist"};
    for (int i = 0; i < 2; i++) {
        char rel[64];
        char body[1024];
        char full_name[128] = "";
        if (cart_package && i == 0) {
            snprintf(full_name, sizeof(full_name),
                     "const CartService_GetCart_FullMethodName = \"/%s.CartService/GetCart\"\n\n",
                     cart_package);
        }
        snprintf(rel, sizeof(rel), "gen/shoppb/%s_grpc.pb.go", services[i]);
        snprintf(body, sizeof(body),
                 "package shoppb\n\n"
                 "import \"context\"\n\n%s"
                 "type %sServiceClient interface {\n"
                 "\tGetCart(ctx context.Context, id string) (string, error)\n"
                 "}\n\n"
                 "func New%sServiceClient(cc any) %sServiceClient { return nil }\n",
                 full_name, services[i], services[i], services[i]);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return false;
        }
    }
    for (int i = 0; i < 60; i++) {
        char rel[64];
        char body[64];
        snprintf(rel, sizeof(rel), "pad/pad%02d.go", i);
        snprintf(body, sizeof(body), "package pad\n\nfunc Pad%02d() {}\n", i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return false;
        }
    }
    return th_write_file(TH_PATH(dir, "go.mod"), "module example.com/web\n\ngo 1.22\n") == 0 &&
           th_write_file(TH_PATH(dir, "web/page.go"),
                         "package web\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/web/gen/shoppb\"\n)\n\n"
                         "func ShowCart(ctx context.Context, conn any) {\n"
                         "\tclient := shoppb.NewCartServiceClient(conn)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func ShowWishlist(ctx context.Context, conn any) {\n"
                         "\tclient := shoppb.NewWishlistServiceClient(conn)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n") == 0;
}

/* Index dir into the fixture's cache and report the project name it got. */
static bool cross_repo_index(const char *dir, char *project, size_t project_size) {
    cbm_pipeline_t *p = cbm_pipeline_new(dir, NULL, CBM_MODE_FULL);
    bool ok = p && cbm_pipeline_run(p) == 0;
    if (ok) {
        snprintf(project, project_size, "%s", cbm_pipeline_project_name(p));
    }
    cbm_pipeline_free(p);
    return ok;
}

/* issue #953: the client's Route was keyed by the resolved QN of the generated
 * client (project and package path included), so it never equalled the Route the
 * .proto declares and no CROSS_GRPC_CALLS edge could exist. The same method
 * name on a service the target does not declare must stay unlinked. */
TEST(cross_repo_grpc_client_matches_proto_service_issue953) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char client_dir[256] = "/tmp/cbm_cr953_cli_XXXXXX";
    char server_dir[256] = "/tmp/cbm_cr953_srv_XXXXXX";
    char client[256] = {0};
    char server[256] = {0};
    bool have_client = cbm_mkdtemp(client_dir) != NULL;
    bool have_server = cbm_mkdtemp(server_dir) != NULL;
    bool indexed = have_client && have_server && cross_repo_write_grpc_client(client_dir, NULL) &&
                   th_write_file(TH_PATH(server_dir, "proto/cart.proto"),
                                 "syntax = \"proto3\";\npackage shop.v1;\n\n"
                                 "message GetCartRequest { string id = 1; }\n"
                                 "message GetCartResponse { string id = 1; }\n\n"
                                 "service CartService {\n"
                                 "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                                 "}\n") == 0 &&
                   cross_repo_index(client_dir, client, sizeof(client)) &&
                   cross_repo_index(server_dir, server, sizeof(server));

    const char *target = server;
    cbm_cross_repo_result_t result = {0};
    int local_calls = -1;
    int from_cart = -1;
    int cross_total = -1;
    if (indexed) {
        result = cbm_cross_repo_match(client, &target, 1);
        local_calls = cross_repo_count_edges(&fixture, client, "GRPC_CALLS");
        cross_total = cross_repo_count_edges(&fixture, client, "CROSS_GRPC_CALLS");
        from_cart = cross_repo_count_props_equal(&fixture, server, "CROSS_GRPC_CALLS",
                                                 "$.target_function", "ShowCart");
    }

    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    if (have_client) {
        th_rmtree(client_dir);
    }
    if (have_server) {
        th_rmtree(server_dir);
    }
    cross_repo_fixture_end(&fixture);
    bool failed = result.failed;
    int grpc_edges = result.grpc_edges;
    cbm_cross_repo_result_free(&result);

    ASSERT_TRUE(indexed);
    ASSERT_FALSE(failed);
    ASSERT_EQ(local_calls, 2); /* both calls are seen; only one has a server */
    ASSERT_EQ(grpc_edges, 1);
    ASSERT_EQ(cross_total, 1);
    ASSERT_EQ(from_cart, 1);
    PASS();
}

/* ── Go module imports (#969) ─────────────────────────────────────── */

enum { GO_LINK_MAX_REPOS = 4, GO_LINK_MAX_FILES = 16 };

/* Repositories side by side under one directory. A file is "<repo>/<path>";
 * one without a repo ("go.work") lies above them all. */
typedef struct {
    const char *path;
    const char *body;
} go_link_file_t;

typedef struct {
    cross_repo_fixture_t cache;
    char dir[256];
    char project[GO_LINK_MAX_REPOS][256]; /* in the order of the repos given */
    cbm_cross_repo_result_t result;
    bool ready;
} go_link_case_t;

/* Write the files, index each repo as its own project and link the first one
 * against `targets` ("*", or the name of one of the repos). */
static void go_link_begin(go_link_case_t *c, const char *const repos[GO_LINK_MAX_REPOS],
                          const go_link_file_t files[GO_LINK_MAX_FILES], const char *targets) {
    memset(c, 0, sizeof(*c));
    snprintf(c->dir, sizeof(c->dir), "/tmp/cbm_cr969_XXXXXX");
    bool ok = cross_repo_fixture_begin(&c->cache) && cbm_mkdtemp(c->dir) != NULL;
    for (int i = 0; ok && i < GO_LINK_MAX_FILES && files[i].path; i++) {
        ok = th_write_file(TH_PATH(c->dir, files[i].path), files[i].body) == 0;
    }
    const char *target = targets;
    for (int i = 0; ok && i < GO_LINK_MAX_REPOS && repos[i]; i++) {
        ok = cross_repo_index(TH_PATH(c->dir, repos[i]), c->project[i], sizeof(c->project[i]));
        if (strcmp(repos[i], targets) == 0) {
            target = c->project[i];
        }
    }
    if (ok) {
        c->result = cbm_cross_repo_match(c->project[0], &target, 1);
    }
    c->ready = ok && !c->result.failed;
}

static void go_link_end(go_link_case_t *c) {
    cbm_cross_repo_result_free(&c->result);
    th_rmtree(c->dir);
    cross_repo_fixture_end(&c->cache);
}

/* CROSS_IMPORTS edges in repo `at` whose other side is repo `to`. */
static int go_links(const go_link_case_t *c, int at, int to) {
    return cross_repo_count_props_equal(&c->cache, c->project[at], "CROSS_IMPORTS",
                                        "$.target_project", c->project[to]);
}

/* The integer `sql` yields in repo `at`, -1 on an error. */
static int go_link_query(const go_link_case_t *c, int at, const char *sql) {
    char path[512];
    cbm_store_t *store = cross_repo_project_path(&c->cache, c->project[at], path, sizeof(path))
                             ? cbm_store_open_path_query(path)
                             : NULL;
    sqlite3_stmt *s = NULL;
    int value = -1;
    if (store && sqlite3_prepare_v2(cbm_store_get_db(store), sql, -1, &s, NULL) == SQLITE_OK &&
        sqlite3_step(s) == SQLITE_ROW) {
        value = sqlite3_column_int(s, 0);
    }
    sqlite3_finalize(s);
    cbm_store_close(store);
    return value;
}

/* Packages this pass added to repo `at`. */
static int go_stand_ins(const go_link_case_t *c, int at) {
    return go_link_query(c, at,
                         "SELECT COUNT(*) FROM nodes WHERE label = 'Package' "
                         "AND json_extract(properties, '$.source') = 'cross_repo'");
}

/* CROSS_IMPORTS edges with their two nodes, for go_link_query. */
#define GO_EDGES                                                       \
    "SELECT COUNT(*) FROM edges e JOIN nodes s ON s.id = e.source_id " \
    "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CROSS_IMPORTS' "
#define GO_PROP(key) "json_extract(e.properties, '$." key "')"

#define GO_APP_MOD {"app/go.mod", "module example.com/org/app\n\ngo 1.23\n"}
#define GO_LIB_MOD {"lib/go.mod", "module example.com/org/lib // the library\n\ngo 1.23\n"}
#define GO_LIB_PKG {"lib/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"}
#define GO_IMPORT(path) "package app\n\nimport \"" path "\"\n\nvar _ = pkg.F\n"

/* An import links the importing file to the one project declaring the module,
 * and in that project the importing module to its go.mod: importer to imported
 * in both graphs. A requirement nobody imports links nothing. The edge ends at
 * the Package the requirement already has. */
TEST(cross_repo_go_import_links_declaring_project_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "unused"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.mod", "module example.com/org/app\n\ngo 1.23\n\nrequire (\n"
                       "\texample.com/org/lib v1.0.0\n\texample.com/org/unused v1.0.0\n)\n"},
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", "package app\n\nimport \"fmt\"\n\nvar _ = fmt.Sprint\n"},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"unused/go.mod", "module example.com/org/unused\n\ngo 1.23\n"},
        {"unused/pkg/pkg.go", "package pkg\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int to_lib = go_links(&c, 0, 1);
    int to_unused = go_links(&c, 0, 2);
    int from_lib = go_links(&c, 1, 0);
    int app_side = go_link_query(
        &c, 0,
        GO_EDGES
        "AND s.label = 'File' AND s.file_path = 'a.go' "
        "AND t.label = 'Package' AND t.name = 'example.com/org/lib' "
        "AND json_extract(t.properties, '$.source') = 'gomod' "
        "AND " GO_PROP(
            "target_file") " = 'go.mod' "
                           "AND " GO_PROP(
                               "package") " = 'example.com/org/lib' "
                                          "AND " GO_PROP(
                                              "resolved_by") " = 'unique_package' "
                                                             "AND " GO_PROP(
                                                                 "imports") " = "
                                                                            "'[\"example.com/org/"
                                                                            "lib/pkg\"]'");
    int lib_side = go_link_query(
        &c, 1,
        GO_EDGES "AND s.label = 'Package' AND s.name = 'example.com/org/app' "
                 "AND t.label = 'File' AND t.file_path = 'go.mod' "
                 "AND " GO_PROP("target_file") " = 'a.go' "
                                               "AND " GO_PROP("package") " = 'example.com/org/lib' "
                                                                         "AND " GO_PROP(
                                                                             "imports") " IS NULL");
    int lib_packages = go_link_query(
        &c, 0,
        "SELECT COUNT(*) FROM nodes WHERE label = 'Package' AND name = 'example.com/org/lib'");
    /* Run again from the library: same edges, none lost or doubled. */
    const char *app = c.project[0];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[1], &app, 1);
    int again_edges = again.import_edges;
    cbm_cross_repo_result_free(&again);
    int to_lib_again = go_links(&c, 0, 1);
    int from_lib_again = go_links(&c, 1, 0);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 1);
    ASSERT_EQ(to_lib, 1);
    ASSERT_EQ(to_unused, 0);
    ASSERT_EQ(from_lib, 1);
    ASSERT_EQ(app_side, 1);
    ASSERT_EQ(lib_side, 1);
    ASSERT_EQ(lib_packages, 1);
    ASSERT_EQ(again_edges, 1);
    ASSERT_EQ(to_lib_again, 1);
    ASSERT_EQ(from_lib_again, 1);
    PASS();
}

/* Nested module paths: the longest declared path takes the import. */
TEST(cross_repo_go_import_prefers_nested_module_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "sub"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/sub/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"sub/go.mod", "module example.com/org/lib/sub\n\ngo 1.23\n"},
        {"sub/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    int to_sub = go_links(&c, 0, 2);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 0);
    ASSERT_EQ(to_sub, 1);
    PASS();
}

/* A longer module that go.mod requires but nobody indexed is not given to the
 * shorter one: example.com/org/lib/v2 is another module than example.com/org/lib. */
TEST(cross_repo_go_import_of_unindexed_longer_module_stays_unlinked_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.mod", "module example.com/org/app\n\ngo 1.23\n\n"
                       "require example.com/org/lib/v2 v2.0.0\n"},
        {"app/a.go", GO_IMPORT("example.com/org/lib/v2/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 0);
    PASS();
}

/* The same text without a path-segment boundary is another module. */
TEST(cross_repo_go_import_needs_segment_boundary_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/library/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/lib-extra/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 0);
    PASS();
}

/* Two projects declare the module: no link, even when the run names only one
 * of them, and the result says which two. */
TEST(cross_repo_go_import_of_module_declared_twice_is_ambiguous_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "copy", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"copy/go.mod", "module example.com/org/lib\n\ngo 1.23\n"},
        {"copy/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "lib");
    int edges = c.result.import_edges;
    int ambiguous = c.result.ambiguous_count;
    const cbm_cross_repo_ambiguous_t *row = c.result.ambiguous_packages;
    bool named = ambiguous == 1 && strcmp(row->package, "example.com/org/lib") == 0 &&
                 row->projects[1] && strcmp(row->projects[0], row->projects[1]) != 0;
    int to_copy = go_links(&c, 0, 1);
    int to_lib = go_links(&c, 0, 2);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 0);
    ASSERT_EQ(ambiguous, 1);
    ASSERT_TRUE(named);
    ASSERT_EQ(to_copy, 0);
    ASSERT_EQ(to_lib, 0);
    PASS();
}

/* A go.work picks the copy of a module it uses, so a second copy does not make
 * that module ambiguous. A module it does not use is resolved as without it. */
TEST(cross_repo_go_work_picks_the_used_copy_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "copy", "tools"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"go.work", "go 1.23\n\nuse (\n\t./app // main\n\t\"./lib\"\n)\n"},
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/tools/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"copy/go.mod", "module example.com/org/lib\n\ngo 1.23\n"},
        {"copy/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
        {"tools/go.mod", "module example.com/org/tools\n\ngo 1.23\n"},
        {"tools/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int ambiguous = c.result.ambiguous_count;
    int to_lib = go_links(&c, 0, 1);
    int to_copy = go_links(&c, 0, 2);
    int to_tools = go_links(&c, 0, 3);
    int by_workspace = cross_repo_count_props_equal(&c.cache, c.project[0], "CROSS_IMPORTS",
                                                    "$.resolved_by", "workspace");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(ambiguous, 0);
    ASSERT_EQ(to_lib, 1);
    ASSERT_EQ(to_copy, 0);
    ASSERT_EQ(to_tools, 1);
    ASSERT_EQ(by_workspace, 1);
    PASS();
}

/* A repository's own go.work, using none but its own modules, does not hide the
 * other repositories it imports. */
TEST(cross_repo_go_work_of_one_repository_keeps_links_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.work", "go 1.23\n\nuse .\nuse ./tool\n"},
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/tool/go.mod", "module example.com/org/app/tool\n\ngo 1.23\n"},
        {"app/tool/t.go", GO_IMPORT("example.com/org/app/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int to_lib = go_links(&c, 0, 1);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 1);
    ASSERT_EQ(to_lib, 1);
    PASS();
}

/* What the go command leaves out declares nothing and imports nothing. */
TEST(cross_repo_go_left_out_files_link_nothing_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "other"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/fake/pkg")},
        {"app/testdata/t.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/vendor/example.com/org/v/v.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/_old/o.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/_x.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/.x.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/gen.go", "//go:build ignore\n\n" GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"other/go.mod", "module example.com/org/other\n\ngo 1.23\n"},
        {"other/testdata/fake/go.mod", "module example.com/org/fake\n\ngo 1.23\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    int to_other = go_links(&c, 0, 2);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 0);
    ASSERT_EQ(to_other, 0);
    PASS();
}

/* An import that is gone takes its edge and its stand-in along, in each project
 * with the next run from it. */
TEST(cross_repo_go_removed_import_removes_link_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int before = go_links(&c, 0, 1) + go_links(&c, 1, 0);
    int stand_ins = go_stand_ins(&c, 0) + go_stand_ins(&c, 1);
    /* As a reindex stores the file without the import, edges kept. */
    bool ok = c.ready && cross_repo_exec(&c.cache, c.project[0],
                                         "UPDATE lsp_surface SET defs_json = "
                                         "replace(defs_json, 'example.com/org/lib/pkg', 'fmt')");
    for (int i = 0; ok && i < 2; i++) {
        const char *target = c.project[1 - i];
        cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[i], &target, 1);
        ok = !again.failed && again.import_edges == 0;
        cbm_cross_repo_result_free(&again);
    }
    int after = go_links(&c, 0, 1) + go_links(&c, 1, 0);
    int stand_ins_after = go_stand_ins(&c, 0) + go_stand_ins(&c, 1);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_EQ(before, 2);
    ASSERT_EQ(stand_ins, 2);
    ASSERT_EQ(after, 0);
    ASSERT_EQ(stand_ins_after, 0);
    PASS();
}

/* `import "errors"` is the standard library, whatever an indexed project calls
 * itself. A path without a dot is linked only when a go.work uses the module. */
TEST(cross_repo_go_import_without_dot_needs_go_work_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "errors", "go", "tool"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"go.work", "go 1.23\n\nuse ./app\nuse ./tool\n"},
        GO_APP_MOD,
        {"app/a.go", "package app\n\nimport (\n\t\"errors\"\n\t\"go/ast\"\n\t\"tool/pkg\"\n)\n\n"
                     "var _ = errors.New\nvar _ ast.Node\nvar _ = pkg.F\n"},
        {"errors/go.mod", "module errors\n\ngo 1.23\n"},
        {"errors/e.go", "package errors\n"},
        {"go/go.mod", "module go\n\ngo 1.23\n"},
        {"go/ast/a.go", "package ast\n"},
        {"tool/go.mod", "module tool\n\ngo 1.23\n"},
        {"tool/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_errors = go_links(&c, 0, 1);
    int to_go = go_links(&c, 0, 2);
    int to_tool = go_links(&c, 0, 3);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_errors, 0);
    ASSERT_EQ(to_go, 0);
    ASSERT_EQ(to_tool, 1);
    PASS();
}

/* The build takes a replaced module from elsewhere, so it is not linked. */
TEST(cross_repo_go_replaced_module_stays_unlinked_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "other", "kept"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.mod", "module example.com/org/app\n\ngo 1.23\n\n"
                       "replace example.com/org/lib v1.0.0 => example.com/fork/lib v1.0.1\n\n"
                       "replace (\n\texample.com/org/other => ../fork\n)\n"},
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/other/pkg")},
        {"app/c.go", GO_IMPORT("example.com/org/kept/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"other/go.mod", "module example.com/org/other\n\ngo 1.23\n"},
        {"other/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
        /* Only the importing module's replace directives count. */
        {"kept/go.mod", "module example.com/org/kept\n\ngo 1.23\n\n"
                        "replace example.com/org/kept => ../fork\n"},
        {"kept/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    int to_other = go_links(&c, 0, 2);
    int to_kept = go_links(&c, 0, 3);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 0);
    ASSERT_EQ(to_other, 0);
    ASSERT_EQ(to_kept, 1);
    PASS();
}

/* In a workspace the replace directives of all its modules count, but none
 * replaces a module the workspace uses. */
TEST(cross_repo_go_work_applies_replace_of_its_modules_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "tools"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"go.work", "go 1.23\n\nuse (\n\t./app\n\t./lib\n)\n"},
        {"app/go.mod", "module example.com/org/app\n\ngo 1.23\n\n"
                       "replace example.com/org/lib => ../fork\n"},
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/tools/pkg")},
        {"lib/go.mod", "module example.com/org/lib\n\ngo 1.23\n\n"
                       "replace example.com/org/tools => ../fork\n"},
        GO_LIB_PKG,
        {"tools/go.mod", "module example.com/org/tools\n\ngo 1.23\n"},
        {"tools/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_lib = go_links(&c, 0, 1);
    int to_tools = go_links(&c, 0, 2);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_lib, 1);
    ASSERT_EQ(to_tools, 0);
    PASS();
}

/* The go.work uses a lib that is not checked out: another indexed copy of it is
 * not the one the build means. */
TEST(cross_repo_go_work_with_missing_member_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "copy"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.work", "go 1.23\n\nuse .\nuse ../lib\n"},
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"copy/go.mod", "module example.com/org/lib\n\ngo 1.23\n"},
        {"copy/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_copy = go_links(&c, 0, 1);
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_copy, 0);
    PASS();
}

/* Two modules of one repository: each import leads to its own go.mod. */
TEST(cross_repo_go_import_names_the_nested_go_mod_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/lib/v2/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"lib/v2/go.mod", "module example.com/org/lib/v2\n\ngo 1.23\n"},
        {"lib/v2/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int root = go_link_query(
        &c, 0, GO_EDGES "AND s.file_path = 'a.go' AND " GO_PROP("target_file") " = 'go.mod'");
    int nested = go_link_query(
        &c, 0, GO_EDGES "AND s.file_path = 'b.go' AND " GO_PROP("target_file") " = 'v2/go.mod'");
    int nested_lib = go_link_query(&c, 1, GO_EDGES "AND t.file_path = 'v2/go.mod'");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 2);
    ASSERT_EQ(root, 1);
    ASSERT_EQ(nested, 1);
    ASSERT_EQ(nested_lib, 1);
    PASS();
}

/* Two repositories that import each other: both directions, in both graphs. */
TEST(cross_repo_go_mutual_imports_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
        {"lib/go.mod", "module example.com/org/lib\n\ngo 1.23\n\n"
                       "require example.com/org/app v1.0.0\n"},
        GO_LIB_PKG,
        {"lib/l.go", GO_IMPORT("example.com/org/app/pkg")},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int in_app = go_links(&c, 0, 1);
    int in_lib = go_links(&c, 1, 0);
    /* The app that lib requires, and the app that imports lib. */
    int app_packages = go_link_query(
        &c, 1,
        "SELECT COUNT(*) FROM nodes WHERE label = 'Package' AND name = 'example.com/org/app'");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 2);
    ASSERT_EQ(in_app, 2);
    ASSERT_EQ(in_lib, 2);
    ASSERT_EQ(app_packages, 2);
    PASS();
}

/* A file the graph has no node for is not linked; the run goes on. */
TEST(cross_repo_go_file_without_node_is_skipped_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/b.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    const char *lib = c.project[1];
    bool ok = c.ready && cross_repo_exec(&c.cache, c.project[0],
                                         "DELETE FROM nodes WHERE label = 'File' "
                                         "AND file_path = 'a.go'");
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[0], &lib, 1);
    bool failed = again.failed;
    int edges = again.import_edges;
    cbm_cross_repo_result_free(&again);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_FALSE(failed);
    ASSERT_EQ(edges, 1);
    PASS();
}

/* Without the list of indexed projects no import can be checked, and the result
 * says so. A cache with more entries than the pass reads has no such list. */
TEST(cross_repo_go_reports_unreadable_project_list_issue969) {
    enum { TOO_MANY_ENTRIES = 16384 + 1 };
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    bool available = !c.result.imports_unavailable;
    bool ok = c.ready;
    for (int i = 0; ok && i < TOO_MANY_ENTRIES; i++) {
        char name[32];
        snprintf(name, sizeof(name), "filler-%d", i);
        ok = th_write_file(TH_PATH(c.cache.cache, name), "") == 0;
    }
    const char *lib = c.project[1];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[0], &lib, 1);
    bool failed = again.failed;
    bool unavailable = again.imports_unavailable;
    cbm_cross_repo_result_free(&again);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_TRUE(available);
    ASSERT_FALSE(failed);
    ASSERT_TRUE(unavailable);
    PASS();
}

/* Two checkouts of one importing module, indexed as two projects: the library
 * keeps an edge from each. */
TEST(cross_repo_go_two_copies_of_an_importer_stay_apart_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "fork", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"fork/go.mod", "module example.com/org/app\n\ngo 1.23\n"},
        {"fork/f.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "lib");
    const char *lib = c.project[2];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[1], &lib, 1);
    bool ok = c.ready && !again.failed;
    cbm_cross_repo_result_free(&again);
    int from_app = go_links(&c, 2, 0);
    int from_fork = go_links(&c, 2, 1);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_EQ(from_app, 1);
    ASSERT_EQ(from_fork, 1);
    PASS();
}

/* A store of the old schema opens for reading only, so this writes past it. */
static bool go_link_add_gomod_to_old_store(const go_link_case_t *c, const char *project) {
    char path[512];
    char sql[512];
    snprintf(sql, sizeof(sql),
             "INSERT INTO nodes(project, label, name, qualified_name, file_path) "
             "VALUES('%s', 'File', 'go.mod', '%s.go.mod', 'go.mod')",
             project, project);
    sqlite3 *db = NULL;
    bool ok = cross_repo_project_path(&c->cache, project, path, sizeof(path)) &&
              sqlite3_open(path, &db) == SQLITE_OK &&
              sqlite3_exec(db, sql, NULL, NULL, NULL) == SQLITE_OK;
    sqlite3_close(db);
    return ok;
}

/* A project with a go.mod whose index names no module may be the second one to
 * declare a module, so the result names it: a store without surface rows, and
 * one with a pre-#768 schema. A run from a project without Go names none. */
TEST(cross_repo_go_names_projects_with_unreadable_modules_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "copy", "py"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"copy/go.mod", "module example.com/org/lib\n\ngo 1.23\n"},
        {"copy/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
        {"py/main.py", "def main():\n    pass\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "lib");
    int all_read = c.result.unchecked_count;
    const char *old_store = "pre768-go";
    bool ok = c.ready && cross_repo_create_pre768_project(&c.cache, old_store) &&
              go_link_add_gomod_to_old_store(&c, old_store) &&
              cross_repo_exec(&c.cache, c.project[2], "DELETE FROM lsp_surface") &&
              cross_repo_exec(&c.cache, c.project[3], "DELETE FROM lsp_surface");
    const char *lib = c.project[1];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[0], &lib, 1);
    int links = again.import_edges;
    int unchecked = again.unchecked_count;
    bool copy_named = false;
    bool old_named = false;
    for (int i = 0; i < unchecked; i++) {
        copy_named |= strcmp(again.unchecked_projects[i].project, c.project[2]) == 0;
        old_named |= strcmp(again.unchecked_projects[i].project, old_store) == 0;
    }
    cbm_cross_repo_result_free(&again);
    cbm_cross_repo_result_t from_py = cbm_cross_repo_match(c.project[3], &lib, 1);
    bool py_failed = from_py.failed;
    int py_unchecked = from_py.unchecked_count;
    cbm_cross_repo_result_free(&from_py);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_EQ(all_read, 0);
    ASSERT_EQ(links, 1);
    ASSERT_EQ(unchecked, 2);
    ASSERT_TRUE(copy_named);
    ASSERT_TRUE(old_named);
    ASSERT_FALSE(py_failed);
    ASSERT_EQ(py_unchecked, 0);
    PASS();
}

/* The go.work in force is the nearest one at or above the importing module, not
 * above the project: services/go.work picks the lib for services/a and replaces
 * tools there. It says nothing about the module beside it, which has the outer
 * go.work. */
TEST(cross_repo_go_work_below_the_project_root_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib", "copy", "tools"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        {"app/go.work", "go 1.23\n\nuse ./cmd\n"},
        {"app/cmd/go.mod", "module example.com/org/cmd\n\ngo 1.23\n"},
        {"app/cmd/l.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/cmd/t.go", GO_IMPORT("example.com/org/tools/pkg")},
        {"app/services/go.work", "go 1.23\n\nuse ./a\nuse ../../lib\n\n"
                                 "replace example.com/org/tools => ../fork\n"},
        {"app/services/a/go.mod", "module example.com/org/a\n\ngo 1.23\n"},
        {"app/services/a/l.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/services/a/t.go", GO_IMPORT("example.com/org/tools/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
        {"copy/go.mod", "module example.com/org/lib\n\ngo 1.23\n"},
        {"copy/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
        {"tools/go.mod", "module example.com/org/tools\n\ngo 1.23\n"},
        {"tools/pkg/pkg.go", "package pkg\n\nfunc F() {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int ambiguous = c.result.ambiguous_count;
    int a_to_lib = go_link_query(&c, 0,
                                 GO_EDGES "AND s.file_path = 'services/a/l.go' "
                                          "AND " GO_PROP("resolved_by") " = 'workspace'");
    int to_lib = go_links(&c, 0, 1);
    int cmd_to_tools = go_link_query(&c, 0,
                                     GO_EDGES "AND s.file_path = 'cmd/t.go' "
                                              "AND " GO_PROP("resolved_by") " = 'unique_package'");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(a_to_lib, 1);
    ASSERT_EQ(to_lib, 1);
    ASSERT_EQ(cmd_to_tools, 1);
    ASSERT_EQ(edges, 2);
    ASSERT_EQ(ambiguous, 1); /* the lib that cmd imports */
    PASS();
}

/* Index a client whose CartService client names `cart_package` and one server
 * per entry of `packages`, match the client against all of them, and put the
 * number of links each server got into `links`. */
static bool cross_repo_grpc_links(const char *cart_package, const char *const *packages,
                                  int server_count, int *links) {
    enum { MAX_SERVERS = 2 };
    cross_repo_fixture_t fixture;
    if (server_count > MAX_SERVERS || !cross_repo_fixture_begin(&fixture)) {
        return false;
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char client_dir[256] = "/tmp/cbm_cr953p_cli_XXXXXX";
    char client[256] = {0};
    char servers[MAX_SERVERS][256] = {{0}};
    const char *targets[MAX_SERVERS] = {servers[0], servers[1]};
    bool ok = cbm_mkdtemp(client_dir) != NULL;
    ok = ok && cross_repo_write_grpc_client(client_dir, cart_package) &&
         cross_repo_index(client_dir, client, sizeof(client));
    for (int i = 0; ok && i < server_count; i++) {
        char dir[256] = "/tmp/cbm_cr953p_srv_XXXXXX";
        char proto[512];
        snprintf(proto, sizeof(proto),
                 "syntax = \"proto3\";\npackage %s;\n\n"
                 "message GetCartRequest { string id = 1; }\n"
                 "message GetCartResponse { string id = 1; }\n\n"
                 "service CartService {\n"
                 "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                 "}\n",
                 packages[i]);
        ok = cbm_mkdtemp(dir) != NULL;
        if (ok) {
            ok = th_write_file(TH_PATH(dir, "proto/cart.proto"), proto) == 0 &&
                 cross_repo_index(dir, servers[i], sizeof(servers[i]));
            th_rmtree(dir);
        }
    }
    if (ok) {
        cbm_cross_repo_result_t result = cbm_cross_repo_match(client, targets, server_count);
        ok = !result.failed;
        cbm_cross_repo_result_free(&result);
    }
    for (int i = 0; ok && i < server_count; i++) {
        links[i] = cross_repo_count_edges(&fixture, servers[i], "CROSS_GRPC_CALLS");
    }

    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    th_rmtree(client_dir);
    cross_repo_fixture_end(&fixture);
    return ok;
}

/* issue #953: two projects declare a CartService in different packages. The
 * client that names its package reaches that one alone. */
TEST(cross_repo_grpc_package_picks_the_service_issue953) {
    const char *const packages[] = {"cart.private.v1", "cart.public.v1"};
    int links[2] = {-1, -1};
    ASSERT_TRUE(cross_repo_grpc_links("cart.public.v1", packages, 2, links));
    ASSERT_EQ(links[0], 0);
    ASSERT_EQ(links[1], 1);
    PASS();
}

/* A client that names no package reaches neither of two services, and both
 * projects when they hold the same one. */
TEST(cross_repo_grpc_unknown_package_needs_one_service_issue953) {
    const char *const two[] = {"cart.private.v1", "cart.public.v1"};
    const char *const same[] = {"cart.public.v1", "cart.public.v1"};
    int links[2] = {-1, -1};
    ASSERT_TRUE(cross_repo_grpc_links(NULL, two, 2, links));
    ASSERT_EQ(links[0], 0);
    ASSERT_EQ(links[1], 0);
    ASSERT_TRUE(cross_repo_grpc_links(NULL, same, 2, links));
    ASSERT_EQ(links[0], 1);
    ASSERT_EQ(links[1], 1);
    PASS();
}

/* ── Go calls into another repository ─────────────────────────────── */

#define GO_CLIENT_MOD {"client/go.mod", "module example.com/shop/cart-client\n\ngo 1.23\n"}
#define GO_CLIENT_PKG                                                                \
    {"client/cartclient/client.go", "package cartclient\n\ntype Client struct{}\n\n" \
                                    "func New() *Client { return &Client{} }\n\n"    \
                                    "func (c *Client) GetCart(id string) {}\n"}
#define GO_ORDERS_MOD {"orders/go.mod", "module example.com/shop/orders\n\ngo 1.23\n"}

/* CROSS_CALLS edges in repo `at` that name function `to` on the other side. */
static int go_calls(const go_link_case_t *c, int at, const char *to) {
    return cross_repo_count_props_equal(&c->cache, c->project[at], "CROSS_CALLS",
                                        "$.target_function", to);
}

/* The client sits in a struct field: the call is linked to its method, also
 * from a file that does not import the client, and where a local type and method
 * of the same names draw a guessed CALLS edge. Each side names the other's end
 * of the call. */
TEST(cross_repo_go_call_through_client_field_links_method) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/internal/checkout.go",
         "package internal\n\nimport cc \"example.com/shop/cart-client/cartclient\"\n\n"
         "type Checkout struct {\n\tcarts *cc.Client\n}\n\n"
         "func NewCheckout() *Checkout { return &Checkout{carts: cc.New()} }\n"},
        {"orders/internal/total.go",
         "package internal\n\nfunc (c *Checkout) Total(id string) { c.carts.GetCart(id) }\n"},
        {"orders/internal/local.go",
         "package internal\n\ntype Client struct{}\n\nfunc (c *Client) GetCart(id string) {}\n"},
        GO_CLIENT_MOD,
        GO_CLIENT_PKG,
        {"client/other/other.go",
         "package other\n\ntype Client struct{}\n\nfunc (c *Client) GetCart(id string) {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.call_edges;
    int to_method = go_calls(&c, 0, "GetCart");
    int to_new = go_calls(&c, 0, "New");
    int in_package = cross_repo_count_props_equal(&c.cache, c.project[0], "CROSS_CALLS",
                                                  "$.target_file", "cartclient/client.go");
    int from_total = go_calls(&c, 1, "Total");
    int from_new = go_calls(&c, 1, "NewCheckout");
    /* Again from the client's side: nothing lost, nothing doubled. */
    const char *orders = c.project[0];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[1], &orders, 1);
    int again_edges = again.call_edges;
    cbm_cross_repo_result_free(&again);
    int all_forward = cross_repo_count_edges(&c.cache, c.project[0], "CROSS_CALLS");
    int all_reverse = cross_repo_count_edges(&c.cache, c.project[1], "CROSS_CALLS");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 2);
    ASSERT_EQ(to_method, 1);
    ASSERT_EQ(to_new, 1);
    ASSERT_EQ(in_package, 2);
    ASSERT_EQ(from_total, 1);
    ASSERT_EQ(from_new, 1);
    ASSERT_EQ(again_edges, 2);
    ASSERT_EQ(all_forward, 2);
    ASSERT_EQ(all_reverse, 2);
    PASS();
}

/* An import without a name is called by the package's own name, whatever its
 * directory is called. */
TEST(cross_repo_go_call_reads_the_package_name) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/a.go", "package orders\n\nimport \"example.com/shop/cart-client/client/v1\"\n\n"
                        "type A struct {\n\tcarts *cartclient.Client\n}\n\n"
                        "func (a *A) Total(id string) { a.carts.GetCart(id) }\n"},
        GO_CLIENT_MOD,
        {"client/client/v1/client.go",
         "package cartclient\n\ntype Client struct{}\n\nfunc (c *Client) GetCart(id string) {}\n"},
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int to_method = go_calls(&c, 0, "GetCart");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(to_method, 1);
    PASS();
}

/* The method's name alone links nothing: a client of another module, a method
 * the client does not have, a local type, a receiver of unknown type, and a
 * package that only shares its last directory with the imported one. */
TEST(cross_repo_go_call_needs_the_receivers_type) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/use/use.go",
         "package use\n\nimport \"example.com/shop/cart-client/cartclient\"\n\n"
         "type S struct {\n\tcarts *cartclient.Client\n}\n\n"
         "func (s *S) Missing(id string) { s.carts.DropCart(id) }\n"},
        {"orders/foreign/foreign.go",
         "package foreign\n\nimport \"example.com/elsewhere/cartclient\"\n\n"
         "type S struct {\n\tcarts *cartclient.Client\n}\n\n"
         "func (s *S) Foreign(id string) { s.carts.GetCart(id) }\n"},
        {"orders/local/local.go",
         "package local\n\ntype Client struct{}\n\nfunc (c *Client) GetCart(id string) {}\n\n"
         "type S struct {\n\tcarts *Client\n}\n\n"
         "func (s *S) Local(id string) { s.carts.GetCart(id) }\n\n"
         "func Unknown(id string) { pick().GetCart(id) }\n"},
        GO_CLIENT_MOD,
        GO_CLIENT_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int imports = c.result.import_edges;
    int calls = c.result.call_edges;
    int forward = cross_repo_count_edges(&c.cache, c.project[0], "CROSS_CALLS");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(imports, 1); /* use/use.go: the repositories are linked */
    ASSERT_EQ(calls, 0);
    ASSERT_EQ(forward, 0);
    PASS();
}

/* Two files of one package call two imports by the same name. The field is
 * declared in one of them, the stored type does not say in which: no link. */
TEST(cross_repo_go_call_with_two_imports_of_one_name_is_ambiguous) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/a.go",
         "package orders\n\nimport cc \"example.com/shop/cart-client/cartclient\"\n\n"
         "type A struct {\n\tcarts *cc.Client\n}\n"},
        {"orders/b.go", "package orders\n\nimport cc \"example.com/elsewhere/client\"\n\n"
                        "type B struct {\n\tcarts *cc.Client\n}\n"},
        {"orders/c.go", "package orders\n\nfunc (b *B) Total(id string) { b.carts.GetCart(id) }\n"},
        GO_CLIENT_MOD,
        GO_CLIENT_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int calls = c.result.call_edges;
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(calls, 0);
    PASS();
}

/* No link to a module two projects declare, and none is left behind when the
 * second one appears after the first run. */
TEST(cross_repo_go_call_into_ambiguous_module_is_unlinked) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/a.go", "package orders\n\nimport \"example.com/shop/cart-client/cartclient\"\n\n"
                        "func Total(c *cartclient.Client) { c.GetCart(\"1\") }\n"},
        GO_CLIENT_MOD,
        GO_CLIENT_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int first = c.result.call_edges;
    char copy[256] = "";
    bool copied = th_write_file(TH_PATH(c.dir, "copy/go.mod"),
                                "module example.com/shop/cart-client\n\ngo 1.23\n") == 0 &&
                  cross_repo_index(TH_PATH(c.dir, "copy"), copy, sizeof(copy));
    const char *client = c.project[1];
    cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[0], &client, 1);
    int second = again.call_edges;
    int ambiguous = again.ambiguous_count;
    cbm_cross_repo_result_free(&again);
    int left = cross_repo_count_edges(&c.cache, c.project[0], "CROSS_CALLS");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_TRUE(copied);
    ASSERT_EQ(first, 1);
    ASSERT_EQ(second, 0);
    ASSERT_EQ(ambiguous, 1);
    ASSERT_EQ(left, 0);
    PASS();
}

/* A file the go command leaves out calls nothing, as it imports nothing. */
TEST(cross_repo_go_call_from_left_out_file_is_unlinked) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"orders", "client"};
#define GO_NEW_CALL \
    "import \"example.com/shop/cart-client/cartclient\"\n\nfunc main() { cartclient.New() }\n"
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_ORDERS_MOD,
        {"orders/main.go", "package main\n\n" GO_NEW_CALL},
        {"orders/testdata/t.go", "package main\n\n" GO_NEW_CALL},
        {"orders/tools/gen.go", "//go:build ignore\n\npackage main\n\n" GO_NEW_CALL},
        GO_CLIENT_MOD,
        GO_CLIENT_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.call_edges;
    int from_main = cross_repo_count_props_equal(&c.cache, c.project[1], "CROSS_CALLS",
                                                 "$.target_file", "main.go");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 1);
    ASSERT_EQ(from_main, 1);
    PASS();
}

SUITE(cross_repo) {
    RUN_TEST(cross_repo_js_fetch_options_method_matches_exact_route_issue1611);
    RUN_TEST(cross_repo_grpc_client_matches_proto_service_issue953);
    RUN_TEST(cross_repo_go_import_links_declaring_project_issue969);
    RUN_TEST(cross_repo_go_import_prefers_nested_module_issue969);
    RUN_TEST(cross_repo_go_import_of_unindexed_longer_module_stays_unlinked_issue969);
    RUN_TEST(cross_repo_go_import_needs_segment_boundary_issue969);
    RUN_TEST(cross_repo_go_import_of_module_declared_twice_is_ambiguous_issue969);
    RUN_TEST(cross_repo_go_work_picks_the_used_copy_issue969);
    RUN_TEST(cross_repo_go_work_of_one_repository_keeps_links_issue969);
    RUN_TEST(cross_repo_go_left_out_files_link_nothing_issue969);
    RUN_TEST(cross_repo_go_removed_import_removes_link_issue969);
    RUN_TEST(cross_repo_go_import_without_dot_needs_go_work_issue969);
    RUN_TEST(cross_repo_go_replaced_module_stays_unlinked_issue969);
    RUN_TEST(cross_repo_go_work_applies_replace_of_its_modules_issue969);
    RUN_TEST(cross_repo_go_work_with_missing_member_issue969);
    RUN_TEST(cross_repo_go_import_names_the_nested_go_mod_issue969);
    RUN_TEST(cross_repo_go_mutual_imports_issue969);
    RUN_TEST(cross_repo_go_file_without_node_is_skipped_issue969);
    RUN_TEST(cross_repo_go_reports_unreadable_project_list_issue969);
    RUN_TEST(cross_repo_go_two_copies_of_an_importer_stay_apart_issue969);
    RUN_TEST(cross_repo_go_names_projects_with_unreadable_modules_issue969);
    RUN_TEST(cross_repo_go_work_below_the_project_root_issue969);
    RUN_TEST(cross_repo_go_call_through_client_field_links_method);
    RUN_TEST(cross_repo_go_call_reads_the_package_name);
    RUN_TEST(cross_repo_go_call_needs_the_receivers_type);
    RUN_TEST(cross_repo_go_call_with_two_imports_of_one_name_is_ambiguous);
    RUN_TEST(cross_repo_go_call_into_ambiguous_module_is_unlinked);
    RUN_TEST(cross_repo_go_call_from_left_out_file_is_unlinked);
    RUN_TEST(cross_repo_grpc_package_picks_the_service_issue953);
    RUN_TEST(cross_repo_grpc_unknown_package_needs_one_service_issue953);
    RUN_TEST(cross_repo_quoted_url_path_yields_valid_props_issue3266);
    RUN_TEST(cross_repo_escapes_handler_and_caller_names_issue3266);
    RUN_TEST(cross_repo_long_channel_name_props_issue3266);
    RUN_TEST(cross_repo_caller_local_handler_blocks_cross_http_issue1459);
    RUN_TEST(cross_repo_methodless_call_to_local_get_route_blocks_cross_http_issue1459);
    RUN_TEST(cross_repo_caller_without_local_handler_keeps_cross_http_issue1459);
    RUN_TEST(cross_repo_angular_http_client_exact_verb_matching_issue2768);
    RUN_TEST(cross_repo_accepts_project_with_missed_shadow_row_issue1609);
    RUN_TEST(cross_repo_null_target_fails_without_dereference);
    RUN_TEST(cross_repo_wildcard_keeps_projects_containing_internal_tokens);
    RUN_TEST(cross_repo_wildcard_skips_pre768_store_issue2133);
    RUN_TEST(cross_repo_named_pre768_target_fails_before_cleanup_issue2133);
    RUN_TEST(cross_repo_status_distinguishes_never_run_from_ran_without_links);
    RUN_TEST(cross_repo_wildcard_reports_skipped_pre768_store);
    RUN_TEST(cross_repo_matches_calls_past_4096_rows);
    RUN_TEST(cross_repo_propagates_delete_failure);
    RUN_TEST(cross_repo_failed_bidirectional_insert_is_not_counted);
    RUN_TEST(cross_repo_cancel_mid_run_keeps_completed_target_and_stops_before_later_target);
    RUN_TEST(cross_repo_pre_cancel_preserves_existing_cross_edges);
    RUN_TEST(cross_repo_self_only_target_fails_and_keeps_edges_issue1133);
    RUN_TEST(cross_repo_wildcard_with_no_other_project_fails_issue1133);
}
