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
    int one_sided = cross_repo_count_edges(&fixture, "insert-source", "CROSS_HTTP_CALLS");
    cross_repo_fixture_end(&fixture);
    cbm_cross_repo_result_free(&result);

    ASSERT_EQ(one_sided, 0); /* no link on the caller's side alone */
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

/* Edges of a type that start at the function or method named `caller`. */
static int cross_repo_count_from(const cross_repo_fixture_t *fixture, const char *project,
                                 const char *edge_type, const char *caller) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return -1;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    sqlite3_stmt *stmt = NULL;
    int count = -1;
    if (store && sqlite3_prepare_v2(cbm_store_get_db(store),
                                    "SELECT count(*) FROM edges e JOIN nodes n ON n.id = "
                                    "e.source_id WHERE e.type = ?1 AND n.name = ?2",
                                    -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, edge_type, -1, SQLITE_STATIC);
        sqlite3_bind_text(stmt, 2, caller, -1, SQLITE_STATIC);
        count = sqlite3_step(stmt) == SQLITE_ROW ? sqlite3_column_int(stmt, 0) : -1;
    }
    sqlite3_finalize(stmt);
    cbm_store_close(store);
    return count;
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
 * package the CartService client names, "" when it names a service without one,
 * NULL when it does not tell. */
static bool cross_repo_write_grpc_client(const char *dir, const char *cart_package) {
    static const char *const services[] = {"Cart", "Wishlist"};
    for (int i = 0; i < 2; i++) {
        char rel[64];
        char body[1024];
        char full_name[128] = "";
        if (cart_package && i == 0) {
            snprintf(full_name, sizeof(full_name),
                     "const CartService_GetCart_FullMethodName = \"/%s%sCartService/GetCart\"\n\n",
                     cart_package, cart_package[0] ? "." : "");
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

/* Write a Go repo that calls CartService through a client generated in another
 * module, and the look-alikes of such a call: `calls.go` holds both. */
static bool cross_repo_write_grpc_importer(const char *dir) {
    for (int i = 0; i < 60; i++) { /* past MIN_FILES_FOR_PARALLEL */
        char rel[64];
        char body[64];
        snprintf(rel, sizeof(rel), "pad/pad%02d.go", i);
        snprintf(body, sizeof(body), "package pad\n\nfunc Pad%02d() {}\n", i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return false;
        }
    }
    return th_write_file(TH_PATH(dir, "go.mod"), "module example.com/web\n\ngo 1.22\n") == 0 &&
           th_write_file(TH_PATH(dir, "web/handler.go"),
                         "package web\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/billing/billing\"\n"
                         "\t\"example.com/cart/gen/cartpb\"\n"
                         "\t\"github.com/gophercloud/gophercloud\"\n"
                         "\t\"google.golang.org/grpc\"\n)\n\n"
                         "type Handler struct {\n"
                         "\tcartClient cartpb.CartServiceClient\n"
                         "\tconn       *grpc.ClientConn\n"
                         "\tlink       *billing.ClientConn\n"
                         "\turl        string\n"
                         "\tbills      *billing.CartServiceClient\n"
                         "\tcloud      *gophercloud.ServiceClient\n"
                         "}\n\n"
                         "func (h *Handler) Field(ctx context.Context) {\n"
                         "\th.cartClient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func (h *Handler) HeldConn(ctx context.Context) {\n"
                         "\tcartpb.NewCartServiceClient(h.conn).GetCart(ctx, \"u1\")\n"
                         "}\n") == 0 &&
           th_write_file(TH_PATH(dir, "web/calls.go"),
                         "package web\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/billing/billing\"\n"
                         "\t\"example.com/cart/gen/cartpb\"\n"
                         "\t\"example.com/cart/mocks\"\n"
                         "\t\"example.com/lib/http\"\n"
                         "\t\"example.com/lib/redis\"\n"
                         "\t\"example.com/lib/storage\"\n"
                         "\t\"google.golang.org/grpc\"\n)\n\n"
                         "func (h *Handler) OtherFileField(ctx context.Context) {\n"
                         "\th.cartClient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func Param(ctx context.Context, c cartpb.CartServiceClient) {\n"
                         "\tc.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func VerbMethod(ctx context.Context, c cartpb.CartServiceClient) {\n"
                         "\tc.Get(ctx, \"u1\")\n"
                         "}\n\n"
                         "func Local(ctx context.Context, conn grpc.ClientConnInterface) {\n"
                         "\tclient := cartpb.NewCartServiceClient(conn)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func Dialed(ctx context.Context) {\n"
                         "\tconn, _ := grpc.NewClient(\"cart:80\")\n"
                         "\tcartpb.NewCartServiceClient(conn).GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         /* No gRPC client below: each GetCart would reach the service. */
                         "func (h *Handler) NotPointer(ctx context.Context) {\n"
                         "\th.bills.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func (h *Handler) NotCloud(ctx context.Context) {\n"
                         "\th.cloud.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotURL(ctx context.Context, url string) {\n"
                         "\tclient := billing.NewCartServiceClient(url)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotMock(ctx context.Context, ctrl any) {\n"
                         "\tclient := mocks.NewMockCartServiceClient(ctrl)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotHTTP(ctx context.Context) {\n"
                         "\tclient := http.NewClient()\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotRedis(ctx context.Context, c *redis.Client) {\n"
                         "\tc.GetCart(ctx, \"u1\")\n"
                         "\tredis.NewClient(nil).GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotStorage(ctx context.Context, conn *grpc.ClientConn) {\n"
                         "\tclient := storage.NewCartClient(conn)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func NotNamed(ctx context.Context, b storage.CartServiceBucket) {\n"
                         "\tb.GetCart(ctx, \"u1\")\n"
                         "}\n") == 0 &&
           /* The connection is a field, and this file does not import grpc. */
           th_write_file(TH_PATH(dir, "web/held.go"),
                         "package web\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/billing/billing\"\n"
                         "\t\"example.com/cart/gen/cartpb\"\n)\n\n"
                         "func (h *Handler) HeldConnOtherFile(ctx context.Context) {\n"
                         "\tclient := cartpb.NewCartServiceClient(h.conn)\n"
                         "\tclient.GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func (h *Handler) NotHeldURL(ctx context.Context) {\n"
                         "\tbilling.NewCartServiceClient(h.url).GetCart(ctx, \"u1\")\n"
                         "}\n\n"
                         "func (h *Handler) NotHeldConn(ctx context.Context) {\n"
                         "\tbilling.NewCartServiceClient(h.link).GetCart(ctx, \"u1\")\n"
                         "}\n") == 0 &&
           /* A result of this file, with grpc under another name. */
           th_write_file(TH_PATH(dir, "web/dial.go"),
                         "package web\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/cart/gen/cartpb\"\n"
                         "\trpc \"google.golang.org/grpc\"\n)\n\n"
                         "func dial() (*rpc.ClientConn, error) {\n\treturn nil, nil\n}\n\n"
                         "func DialedByHelper(ctx context.Context) {\n"
                         "\tconn, _ := dial()\n"
                         "\tcartpb.NewCartServiceClient(conn).GetCart(ctx, \"u1\")\n"
                         "}\n") == 0;
}

/* issue #953: a caller whose generated client lives in another module. The type
 * of the field, parameter or variable names the service; a client that is not
 * proven to be a generated one gets no gRPC edge. */
TEST(cross_repo_grpc_client_of_another_module_issue953) {
    static const char *const linked[] = {
        "Field",    "OtherFileField",    "Param",         "VerbMethod", "Local", "Dialed",
        "HeldConn", "HeldConnOtherFile", "DialedByHelper"};
    enum { LINKED = sizeof(linked) / sizeof(linked[0]) };
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char client_dir[256] = "/tmp/cbm_cr953m_cli_XXXXXX";
    char server_dir[256] = "/tmp/cbm_cr953m_srv_XXXXXX";
    char client[256] = {0};
    char server[256] = {0};
    bool have_client = cbm_mkdtemp(client_dir) != NULL;
    bool have_server = cbm_mkdtemp(server_dir) != NULL;
    bool indexed = have_client && have_server && cross_repo_write_grpc_importer(client_dir) &&
                   th_write_file(TH_PATH(server_dir, "proto/cart.proto"),
                                 "syntax = \"proto3\";\npackage shop.v1;\n\n"
                                 "message GetCartRequest { string id = 1; }\n"
                                 "message GetCartResponse { string id = 1; }\n\n"
                                 "service CartService {\n"
                                 "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                                 "  rpc Get(GetCartRequest) returns (GetCartResponse);\n"
                                 "}\n") == 0 &&
                   cross_repo_index(client_dir, client, sizeof(client)) &&
                   cross_repo_index(server_dir, server, sizeof(server));

    int local_calls = -1;
    int cross_total = -1;
    int wrong = 0;
    if (indexed) {
        const char *target = server;
        cbm_cross_repo_result_t result = cbm_cross_repo_match(client, &target, 1);
        cbm_cross_repo_result_free(&result);
        local_calls = cross_repo_count_edges(&fixture, client, "GRPC_CALLS");
        cross_total = cross_repo_count_edges(&fixture, client, "CROSS_GRPC_CALLS");
        for (int i = 0; i < LINKED; i++) {
            int links = cross_repo_count_from(&fixture, client, "CROSS_GRPC_CALLS", linked[i]);
            if (links != 1) {
                printf("  %s: %d links, want 1\n", linked[i], links);
                wrong++;
            }
        }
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

    ASSERT_TRUE(indexed);
    ASSERT_EQ(wrong, 0);
    ASSERT_EQ(local_calls, LINKED); /* so none of the Not* functions has an edge */
    ASSERT_EQ(cross_total, LINKED);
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

/* CROSS_IMPORTS edges in repo `at` with repo `to` among their far ends. */
static int go_links(const go_link_case_t *c, int at, int to) {
    char sql[1024];
    snprintf(sql, sizeof(sql),
             "SELECT COUNT(*) FROM edges e, json_each(coalesce("
             "json_extract(e.properties, '$.targets'), json_array(json(e.properties)))) far "
             "WHERE e.type = 'CROSS_IMPORTS' "
             "AND json_extract(far.value, '$.target_project') = '%s'",
             c->project[to]);
    return go_link_query(c, at, sql);
}

/* Packages of repo `at` with the name of `module`. */
static int go_packages(const go_link_case_t *c, int at, const char *module) {
    char sql[256];
    snprintf(sql, sizeof(sql), "SELECT COUNT(*) FROM nodes WHERE label = 'Package' AND name = '%s'",
             module);
    return go_link_query(c, at, sql);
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
        GO_EDGES
        "AND s.label = 'Package' AND s.name = 'example.com/org/app' "
        "AND t.label = 'File' AND t.file_path = 'go.mod' "
        "AND " GO_PROP("ecosystem") " = 'gomod' "
                                    "AND " GO_PROP(
                                        "target_file") " = 'a.go' "
                                                       "AND " GO_PROP(
                                                           "package") " = 'example.com/org/lib' "
                                                                      "AND " GO_PROP(
                                                                          "imports") " IS NULL");
    int lib_packages = go_packages(&c, 0, "example.com/org/lib");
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
    bool named = ambiguous == 1 && strcmp(row->ecosystem, "gomod") == 0 &&
                 strcmp(row->package, "example.com/org/lib") == 0 && row->projects[1] &&
                 strcmp(row->projects[0], row->projects[1]) != 0;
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

/* A run from either of the two projects clears a removed import from both
 * graphs, with the stand-ins it leaves behind. */
TEST(cross_repo_go_removed_import_removes_link_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    for (int from = 0; from < 2; from++) {
        go_link_case_t c;
        go_link_begin(&c, repos, files, "*");
        int before = go_links(&c, 0, 1) + go_links(&c, 1, 0);
        int stand_ins = go_stand_ins(&c, 0) + go_stand_ins(&c, 1);
        /* As a reindex stores the file without the import, edges kept. */
        bool ok =
            c.ready && cross_repo_exec(&c.cache, c.project[0],
                                       "UPDATE lsp_surface SET defs_json = "
                                       "replace(defs_json, 'example.com/org/lib/pkg', 'fmt')");
        const char *target = c.project[1 - from];
        cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[from], &target, 1);
        ok = ok && !again.failed && again.import_edges == 0;
        cbm_cross_repo_result_free(&again);
        int in_app = go_links(&c, 0, 1);
        int in_lib = go_links(&c, 1, 0);
        int app_stand_ins = go_stand_ins(&c, 0);
        int lib_stand_ins = go_stand_ins(&c, 1);
        go_link_end(&c);

        ASSERT_TRUE(ok);
        ASSERT_EQ(before, 2);
        ASSERT_EQ(stand_ins, 2);
        ASSERT_EQ(in_app, 0);
        ASSERT_EQ(in_lib, 0);
        ASSERT_EQ(app_stand_ins, 0);
        ASSERT_EQ(lib_stand_ins, 0);
    }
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

/* The files of a nested importing module sort between those of the outer one
 * (a.go, sub/s.go, z.go). The library has one edge from each module, with one
 * far end, also when a run repeats. */
TEST(cross_repo_go_nested_importing_module_issue969) {
    static const char *const repos[GO_LINK_MAX_REPOS] = {"app", "lib"};
    static const go_link_file_t files[GO_LINK_MAX_FILES] = {
        GO_APP_MOD,
        {"app/a.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/z.go", GO_IMPORT("example.com/org/lib/pkg")},
        {"app/sub/go.mod", "module example.com/org/app/sub\n\ngo 1.23\n"},
        {"app/sub/s.go", GO_IMPORT("example.com/org/lib/pkg")},
        GO_LIB_MOD,
        GO_LIB_PKG,
    };
    go_link_case_t c;
    go_link_begin(&c, repos, files, "*");
    int edges = c.result.import_edges;
    int ends = 0;
    int outer = 0;
    int nested = 0;
    for (int run = 0; run < 2; run++) {
        ends += go_links(&c, 1, 0);
        outer += go_link_query(&c, 1,
                               GO_EDGES "AND s.name = 'example.com/org/app' AND " GO_PROP(
                                   "target_file") " = 'a.go' AND " GO_PROP("targets") " IS NULL");
        nested +=
            go_link_query(&c, 1,
                          GO_EDGES "AND s.name = 'example.com/org/app/sub' AND " GO_PROP(
                              "target_file") " = 'sub/s.go' AND " GO_PROP("targets") " IS NULL");
        const char *app = c.project[0];
        cbm_cross_repo_result_t again = cbm_cross_repo_match(c.project[1], &app, 1);
        cbm_cross_repo_result_free(&again);
    }
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 3);
    ASSERT_EQ(ends, 2 * 2);
    ASSERT_EQ(outer, 2);
    ASSERT_EQ(nested, 2);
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
    /* The app that lib requires is the app that imports lib. */
    int app_packages = go_packages(&c, 1, "example.com/org/app");
    bool ready = c.ready;
    go_link_end(&c);

    ASSERT_TRUE(ready);
    ASSERT_EQ(edges, 2);
    ASSERT_EQ(in_app, 2);
    ASSERT_EQ(in_lib, 2);
    ASSERT_EQ(app_packages, 1);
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
 * has one Package for the module, and its edge lists both projects. When one of
 * them drops the import, the other one stays. */
TEST(cross_repo_go_two_copies_of_an_importer_share_an_edge_issue969) {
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
    int packages = go_packages(&c, 2, "example.com/org/app");
    int edges = go_link_query(&c, 2, GO_EDGES "AND json_array_length(" GO_PROP("targets") ") = 2");
    ok = ok && cross_repo_exec(&c.cache, c.project[0],
                               "UPDATE lsp_surface SET defs_json = "
                               "replace(defs_json, 'example.com/org/lib/pkg', 'fmt')");
    again = cbm_cross_repo_match(c.project[0], &lib, 1);
    ok = ok && !again.failed;
    cbm_cross_repo_result_free(&again);
    int app_left = go_links(&c, 2, 0);
    int fork_left = go_links(&c, 2, 1);
    go_link_end(&c);

    ASSERT_TRUE(ok);
    ASSERT_EQ(from_app, 1);
    ASSERT_EQ(from_fork, 1);
    ASSERT_EQ(packages, 1);
    ASSERT_EQ(edges, 1);
    ASSERT_EQ(app_left, 0);
    ASSERT_EQ(fork_left, 1);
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
    int reasons = 0;
    for (int i = 0; i < unchecked; i++) {
        copy_named |= strcmp(again.unchecked_projects[i].project, c.project[2]) == 0;
        old_named |= strcmp(again.unchecked_projects[i].project, old_store) == 0;
        reasons += strcmp(again.unchecked_projects[i].reason, "packages_unreadable") == 0;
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
    ASSERT_EQ(reasons, 2);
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
                 "syntax = \"proto3\";\n%s%s%s\n"
                 "message GetCartRequest { string id = 1; }\n"
                 "message GetCartResponse { string id = 1; }\n\n"
                 "service CartService {\n"
                 "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                 "}\n",
                 packages[i][0] ? "package " : "", packages[i], packages[i][0] ? ";\n" : "");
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

/* The same for a service without a package: the client that knows it reaches that
 * one alone, and a client that does not tell reaches it when it is the only one. */
TEST(cross_repo_grpc_service_without_package_issue953) {
    const char *const packages[] = {"", "cart.public.v1"};
    int links[2] = {-1, -1};
    ASSERT_TRUE(cross_repo_grpc_links("", packages, 2, links));
    ASSERT_EQ(links[0], 1);
    ASSERT_EQ(links[1], 0);
    ASSERT_TRUE(cross_repo_grpc_links(NULL, packages, 2, links));
    ASSERT_EQ(links[0], 0);
    ASSERT_EQ(links[1], 0);
    ASSERT_TRUE(cross_repo_grpc_links(NULL, packages, 1, links));
    ASSERT_EQ(links[0], 1);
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

/* A Python client of an installed package reaches the service whose .proto its
 * module names, whichever project the pass runs from, though the project itself
 * and another one declare an AuthService of another package. Without that .proto
 * it reaches none of them. */
TEST(cross_repo_python_grpc_module_picks_the_proto) {
    static const char PROTO[] =
        "syntax = \"proto3\";\n\npackage %s;\n\nmessage Req {}\n\n"
        "service AuthService {\n  rpc GetPublicKey (Req) returns (Req);\n}\n";
    enum { CLIENT, OTHER, RIGHT, PROJECTS };
    static const struct {
        const char *package, *path;
    } protos[PROJECTS] = {{"auth.private.v1", "proto/auth/private/v1/auth.proto"},
                          {"auth.client.v1", "proto/auth/client/v1/auth.proto"},
                          {"authpb", "authpb/auth.proto"}};
    static const struct {
        int from, to[2], count;
        int links[PROJECTS]; /* CROSS_GRPC_CALLS in each project after the run */
    } runs[] = {{OTHER, {CLIENT}, 1, {0, 0, 0}},
                {RIGHT, {CLIENT}, 1, {1, 0, 1}},
                {CLIENT, {OTHER, RIGHT}, 2, {1, 0, 1}},
                {OTHER, {CLIENT, RIGHT}, 2, {1, 0, 1}}};
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    char names[PROJECTS][256] = {{0}};
    bool ok = true;
    for (int i = 0; ok && i < PROJECTS; i++) {
        char dir[256] = "/tmp/cbm_cr953m_XXXXXX";
        char body[512];
        snprintf(body, sizeof(body), PROTO, protos[i].package);
        ok = cbm_mkdtemp(dir) != NULL && th_write_file(TH_PATH(dir, protos[i].path), body) == 0 &&
             (i != CLIENT ||
              th_write_file(TH_PATH(dir, "shop/keys.py"),
                            "from contracts.authpb.auth_pb2_grpc import AuthServiceStub\n\n\n"
                            "def key(channel):\n"
                            "    return AuthServiceStub(channel).GetPublicKey('a')\n") == 0) &&
             cross_repo_index(dir, names[i], sizeof(names[i]));
        th_rmtree(dir);
    }
    int wrong = 0;
    for (size_t r = 0; ok && r < sizeof(runs) / sizeof(runs[0]); r++) {
        const char *to[] = {names[runs[r].to[0]], names[runs[r].to[1]]};
        cbm_cross_repo_result_t result =
            cbm_cross_repo_match(names[runs[r].from], to, runs[r].count);
        ok = !result.failed;
        cbm_cross_repo_result_free(&result);
        for (int i = 0; ok && i < PROJECTS; i++) {
            int links = cross_repo_count_edges(&fixture, names[i], "CROSS_GRPC_CALLS");
            if (links != runs[r].links[i]) {
                printf("  run %zu, project %d: %d links\n", r, i, links);
                wrong++;
            }
        }
    }
    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(ok);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* A generated client of the project itself, held in a field or a parameter: the
 * type names the service, whatever the variable is called. */
TEST(cross_repo_grpc_service_is_named_by_the_client_type_issue953) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char client_dir[256] = "/tmp/cbm_cr953t_cli_XXXXXX";
    char server_dir[256] = "/tmp/cbm_cr953t_srv_XXXXXX";
    char client[256] = {0};
    char server[256] = {0};
    bool have_client = cbm_mkdtemp(client_dir) != NULL;
    bool have_server = cbm_mkdtemp(server_dir) != NULL;
    bool indexed =
        have_client && have_server && cross_repo_write_grpc_client(client_dir, "shop.v1") &&
        th_write_file(TH_PATH(client_dir, "web/handler.go"),
                      "package web\n\n"
                      "import (\n\t\"context\"\n\n"
                      "\t\"example.com/web/gen/shoppb\"\n)\n\n"
                      "type Handler struct {\n\tcartClient shoppb.CartServiceClient\n}\n\n"
                      "func (h *Handler) Show(ctx context.Context) {\n"
                      "\th.cartClient.GetCart(ctx, \"u1\")\n"
                      "}\n\n"
                      "func Misnamed(ctx context.Context, wishlistServiceClient "
                      "shoppb.CartServiceClient) {\n"
                      "\twishlistServiceClient.GetCart(ctx, \"u1\")\n"
                      "}\n") == 0 &&
        th_write_file(TH_PATH(server_dir, "proto/cart.proto"),
                      "syntax = \"proto3\";\npackage shop.v1;\n\n"
                      "message GetCartRequest { string id = 1; }\n"
                      "message GetCartResponse { string id = 1; }\n\n"
                      "service CartService {\n"
                      "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                      "}\n") == 0 &&
        cross_repo_index(client_dir, client, sizeof(client)) &&
        cross_repo_index(server_dir, server, sizeof(server));

    int links = -1;
    if (indexed) {
        const char *target = server;
        cbm_cross_repo_result_t result = cbm_cross_repo_match(client, &target, 1);
        cbm_cross_repo_result_free(&result);
        links = cross_repo_count_edges(&fixture, client, "CROSS_GRPC_CALLS");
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

    ASSERT_TRUE(indexed);
    ASSERT_EQ(links, 3); /* Show, Misnamed, and ShowCart of the shared client */
    PASS();
}

/* A Go server whose generated code is in another module: the struct and its
 * methods are in different files, as is usual. */
static bool cross_repo_write_go_server(const char *dir) {
    return th_write_file(TH_PATH(dir, "go.mod"), "module example.com/cart\n\ngo 1.22\n") == 0 &&
           th_write_file(TH_PATH(dir, "server/handler.go"),
                         "package server\n\n"
                         "import \"example.com/contracts/gen/cartpb\"\n\n"
                         "type Handler struct {\n"
                         "\tcartpb.UnimplementedCartServiceServer\n"
                         "}\n") == 0 &&
           th_write_file(TH_PATH(dir, "server/cart.go"),
                         "package server\n\n"
                         "import (\n\t\"context\"\n\n"
                         "\t\"example.com/contracts/gen/cartpb\"\n)\n\n"
                         "func (h *Handler) GetCart(ctx context.Context, "
                         "req *cartpb.GetCartRequest) (*cartpb.GetCartResponse, error) {\n"
                         "\treturn nil, nil\n"
                         "}\n") == 0;
}

/* Index a client whose CartService client names `cart_package`, and one target
 * per entry of `targets`: "go" is the Go server above, "all" the same with the
 * .proto and the generated code of shop.v1 in its project, anything else a
 * project that only has the .proto of a CartService of that package. Match the client
 * against all of them in this order. `code` gets the calls that end in the
 * server's code, `proto` those that end in a .proto. */
static bool cross_repo_go_server_links(const char *cart_package, const char *const *targets,
                                       int count, int *code, int *proto) {
    enum { MAX_TARGETS = 3 };
    cross_repo_fixture_t fixture;
    *code = *proto = -1;
    if (count > MAX_TARGETS || !cross_repo_fixture_begin(&fixture)) {
        return false;
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char dirs[MAX_TARGETS + 1][256];
    char names[MAX_TARGETS + 1][256];
    const char *projects[MAX_TARGETS];
    bool ok = true;
    for (int i = 0; i <= count; i++) {
        snprintf(dirs[i], sizeof(dirs[i]), "/tmp/cbm_cr953s_%d_XXXXXX", i);
        bool made = cbm_mkdtemp(dirs[i]) != NULL;
        if (!made) {
            dirs[i][0] = '\0';
        }
        if (ok && made && i == count) {
            ok = cross_repo_write_grpc_client(dirs[i], cart_package);
        } else if (ok && made && strcmp(targets[i], "go") == 0) {
            ok = cross_repo_write_go_server(dirs[i]);
        } else if (ok && made) {
            bool all = strcmp(targets[i], "all") == 0;
            ok =
                !all || (cross_repo_write_go_server(dirs[i]) &&
                         th_write_file(TH_PATH(dirs[i], "go.mod"),
                                       "module example.com/contracts\n\ngo 1.22\n") == 0 &&
                         th_write_file(TH_PATH(dirs[i], "gen/cartpb/cart_grpc.pb.go"),
                                       "package cartpb\n\nimport \"context\"\n\n"
                                       "const CartService_GetCart_FullMethodName = "
                                       "\"/shop.v1.CartService/GetCart\"\n\n"
                                       "type UnimplementedCartServiceServer struct{}\n\n"
                                       "func (UnimplementedCartServiceServer) GetCart("
                                       "context.Context, *GetCartRequest) "
                                       "(*GetCartResponse, error) {\n\treturn nil, nil\n}\n") == 0);
            char body[512];
            snprintf(body, sizeof(body),
                     "syntax = \"proto3\";\npackage %s;\n\n"
                     "message GetCartRequest { string id = 1; }\n"
                     "message GetCartResponse { string id = 1; }\n\n"
                     "service CartService {\n"
                     "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                     "}\n",
                     all ? "shop.v1" : targets[i]);
            ok = ok && th_write_file(TH_PATH(dirs[i], "proto/cart.proto"), body) == 0;
        }
        ok = ok && made && cross_repo_index(dirs[i], names[i], sizeof(names[i]));
        if (i < count) {
            projects[i] = names[i];
        }
    }
    if (ok) {
        cbm_cross_repo_result_t result = cbm_cross_repo_match(names[count], projects, count);
        cbm_cross_repo_result_free(&result);
        *code = cross_repo_count_props_equal(&fixture, names[count], "CROSS_GRPC_CALLS",
                                             "$.target_file", "server/cart.go");
        *proto = cross_repo_count_props_equal(&fixture, names[count], "CROSS_GRPC_CALLS",
                                              "$.target_file", "proto/cart.proto");
    }
    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    for (int i = 0; i <= count; i++) {
        if (dirs[i][0]) {
            th_rmtree(dirs[i]);
        }
    }
    cross_repo_fixture_end(&fixture);
    return ok;
}

/* issue #953: a call ends in the Go code that serves it. The server's project
 * has no .proto, and does not know the proto package. */
TEST(cross_repo_grpc_call_reaches_the_go_server_issue953) {
    static const struct {
        const char *cart_package; /* what the client knows */
        const char *targets[3];
        int code;
        int proto;
    } cases[] = {
        {"shop.v1", {"go"}, 1, 0},
        {NULL, {"go"}, 1, 0},
        /* The .proto is in a third project: the call still ends in the code,
         * whichever of the two is matched last. */
        {"shop.v1", {"shop.v1", "go"}, 1, 0},
        {"shop.v1", {"go", "shop.v1"}, 1, 0},
        {NULL, {"shop.v1", "go"}, 1, 0},
        {NULL, {"go", "shop.v1"}, 1, 0},
        /* The .proto and the code are handlers of one Route. */
        {"shop.v1", {"all"}, 1, 0},
        {NULL, {"all"}, 1, 0},
        /* Not certain which service the server is: two have the name ... */
        {"shop.v1", {"shop.v1", "go", "depot.v1"}, 0, 1},
        {NULL, {"shop.v1", "go", "depot.v1"}, 0, 0},
        /* ... or which server the call means. */
        {"shop.v1", {"go", "go"}, 0, 0},
        {"shop.v1", {"go", "shop.v1", "go"}, 0, 1},
        /* The client's service is of another package than the only .proto. */
        {"depot.v1", {"shop.v1", "go"}, 0, 0},
    };
    int wrong = 0;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        int count = 0;
        while (count < 3 && cases[i].targets[count]) {
            count++;
        }
        int code = 0;
        int proto = 0;
        bool ok = cross_repo_go_server_links(cases[i].cart_package, cases[i].targets, count, &code,
                                             &proto);
        if (!ok || code != cases[i].code || proto != cases[i].proto) {
            printf("  case %zu: ok %d, code %d (want %d), proto %d (want %d)\n", i, ok, code,
                   cases[i].code, proto, cases[i].proto);
            wrong++;
        }
    }
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* One project of the test below. A server embeds the generated base of Go
 * package `import`, and a second one that of `second`; a contract project holds
 * generated code of proto package `package`, in module `module`, whose go.mod is
 * at the root or in `dir` ("sub/"). */
typedef struct {
    const char *import;
    const char *second;
    const char *module;
    const char *dir;
    const char *package;
} cross_repo_side_t;

static bool cross_repo_write_side(const char *dir, const cross_repo_side_t *side) {
    char body[1024];
    char path[256];
    const char *const imports[] = {side->import, side->second};
    bool ok = !side->import ||
              th_write_file(TH_PATH(dir, "go.mod"), "module example.com/cart\n\ngo 1.22\n") == 0;
    for (int i = 0; ok && i < 2 && imports[i]; i++) {
        snprintf(path, sizeof(path), "server%d/cart.go", i);
        snprintf(body, sizeof(body),
                 "package server\n\nimport (\n\t\"context\"\n\n\tcartpb \"%s\"\n)\n\n"
                 "type Handler struct {\n\tcartpb.UnimplementedCartServiceServer\n}\n\n"
                 "func (h *Handler) GetCart(ctx context.Context, req *cartpb.GetCartRequest) "
                 "(*cartpb.GetCartResponse, error) {\n\treturn nil, nil\n}\n",
                 imports[i]);
        ok = th_write_file(TH_PATH(dir, path), body) == 0;
    }
    if (!ok || side->import) {
        return ok;
    }
    const char *sub = side->dir ? side->dir : "";
    snprintf(body, sizeof(body), "module %s\n\ngo 1.22\n", side->module);
    snprintf(path, sizeof(path), "%sgo.mod", sub);
    ok = th_write_file(TH_PATH(dir, path), body) == 0;
    snprintf(body, sizeof(body),
             "package cartpb\n\nimport \"context\"\n\n"
             "const CartService_GetCart_FullMethodName = \"/%s.CartService/GetCart\"\n\n"
             "type UnimplementedCartServiceServer struct{}\n\n"
             "func (UnimplementedCartServiceServer) GetCart(context.Context, *GetCartRequest) "
             "(*GetCartResponse, error) {\n\treturn nil, nil\n}\n",
             side->package);
    snprintf(path, sizeof(path), "%sgen/cartpb/cart_grpc.pb.go", sub);
    return ok && th_write_file(TH_PATH(dir, path), body) == 0;
}

/* Two servers of a CartService, whose generated code is in other modules. The
 * projects that hold it tell which service each one is, so a call that names its
 * package reaches its server; what nothing tells gets no link. */
TEST(cross_repo_grpc_server_is_told_by_its_generated_package) {
    enum {
        OLD,
        NEW,
        TWIN,
        V2,
        BOTH,
        OLD_CODE,
        NEW_CODE,
        FORK,
        V2_CODE,
        SIDES,
        CLIENTS = 3,
        MAX_TARGETS = 5
    };
    static const cross_repo_side_t sides[SIDES] = {
        [OLD] = {.import = "example.com/contracts/gen/cartpb"},
        [NEW] = {.import = "example.com/cart-client/gen/cartpb"},
        [TWIN] = {.import = "example.com/contracts/gen/cartpb"},
        [V2] = {.import = "example.com/contracts/api/v2/gen/cartpb"},
        /* one project with a server of each service */
        [BOTH] = {.import = "example.com/contracts/gen/cartpb",
                  .second = "example.com/cart-client/gen/cartpb"},
        [OLD_CODE] = {.module = "example.com/contracts", .package = "shop.v1"},
        [NEW_CODE] = {.module = "example.com/cart-client", .package = "depot.v1"},
        /* the path of OLD_CODE, with another service behind it */
        [FORK] = {.module = "example.com/contracts", .package = "depot.v1"},
        [V2_CODE] = {
            .module = "example.com/contracts/api/v2", .dir = "api/", .package = "depot.v1"}};
    static const char *const packages[CLIENTS] = {"shop.v1", "depot.v1", NULL};
    static const struct {
        int client;
        int targets[MAX_TARGETS];
        int count;
        int server; /* the one linked, or -1 */
    } cases[] = {
        {0, {OLD, NEW, OLD_CODE, NEW_CODE}, 4, OLD},
        {1, {OLD, NEW, OLD_CODE, NEW_CODE}, 4, NEW},
        {1, {NEW_CODE, OLD_CODE, NEW, OLD}, 4, NEW}, /* in any order */
        /* The other server's package is not known: this one's is. */
        {0, {OLD, NEW, OLD_CODE}, 3, OLD},
        {1, {OLD, NEW, OLD_CODE}, 3, -1},
        /* One server, and it is known to be of another service. */
        {1, {OLD, OLD_CODE}, 2, -1},
        /* A client that does not know the package means the one service there is. */
        {2, {OLD, OLD_CODE}, 2, OLD},
        {2, {OLD, NEW, OLD_CODE, NEW_CODE}, 4, -1},
        {2, {OLD, NEW, OLD_CODE}, 3, -1},
        /* A module in a directory of its repository, and of a later version. */
        {1, {OLD, V2, OLD_CODE, V2_CODE}, 4, V2},
        {0, {OLD, V2, OLD_CODE, V2_CODE}, 4, OLD},
        {1, {OLD, V2, V2_CODE}, 3, V2},
        {0, {BOTH, OLD_CODE, NEW_CODE}, 3, BOTH},
        {1, {BOTH, OLD_CODE, NEW_CODE}, 3, BOTH},
        {2, {BOTH, OLD_CODE, NEW_CODE}, 3, -1},
        /* The packages are not known, are the same, or are told two ways. */
        {0, {OLD, NEW}, 2, -1},
        {0, {OLD, TWIN, OLD_CODE}, 3, -1},
        {0, {OLD, NEW, OLD_CODE, FORK}, 4, -1},
        {1, {OLD, NEW, OLD_CODE, FORK}, 4, -1}, /* OLD is not of the last one's service */
    };
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */

    char names[SIDES + CLIENTS][256];
    bool ok = true;
    for (int i = 0; ok && i < SIDES + CLIENTS; i++) {
        char dir[256] = "/tmp/cbm_crgopkg_XXXXXX";
        ok = cbm_mkdtemp(dir) != NULL;
        if (ok) {
            ok = (i < SIDES ? cross_repo_write_side(dir, &sides[i])
                            : cross_repo_write_grpc_client(dir, packages[i - SIDES])) &&
                 cross_repo_index(dir, names[i], sizeof(names[i]));
            th_rmtree(dir);
        }
    }
    int wrong = 0;
    for (size_t i = 0; ok && i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *client = names[SIDES + cases[i].client];
        const char *targets[MAX_TARGETS];
        for (int t = 0; t < cases[i].count; t++) {
            targets[t] = names[cases[i].targets[t]];
        }
        cbm_cross_repo_result_t result = cbm_cross_repo_match(client, targets, cases[i].count);
        ok = !result.failed;
        cbm_cross_repo_result_free(&result);
        /* Of two servers in one project the call reaches its own. */
        if (cases[i].server == BOTH &&
            cross_repo_count_props_equal(&fixture, client, "CROSS_GRPC_CALLS", "$.target_file",
                                         cases[i].client == 0 ? "server0/cart.go"
                                                              : "server1/cart.go") != 1) {
            printf("  case %zu: the other server of the project\n", i);
            wrong++;
        }
        for (int t = 0; t < cases[i].count; t++) {
            int want = cases[i].targets[t] == cases[i].server;
            int links = cross_repo_count_props_equal(&fixture, client, "CROSS_GRPC_CALLS",
                                                     "$.target_project", targets[t]);
            if (links != want) {
                printf("  case %zu, target %d: %d links, want %d\n", i, t, links, want);
                wrong++;
            }
        }
    }
    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(ok);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* The gRPC HANDLES of one Go project, "<method> <route>" a line, sorted. */
static bool cross_repo_grpc_handles(const cross_repo_fixture_t *fixture, const char *project,
                                    char *out, size_t size) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    sqlite3_stmt *stmt = NULL;
    size_t at = 0;
    out[0] = '\0';
    bool ok = store && sqlite3_prepare_v2(
                           cbm_store_get_db(store),
                           "SELECT substr(m.qualified_name, length(?1) + 2) || ' ' ||"
                           " substr(r.qualified_name, 9) FROM edges e"
                           " JOIN nodes m ON m.id = e.source_id JOIN nodes r ON r.id = e.target_id"
                           " WHERE e.type = 'HANDLES' AND r.qualified_name LIKE '\\_\\_grpc%' "
                           "ESCAPE '\\' ORDER BY 1",
                           -1, &stmt, NULL) == SQLITE_OK;
    if (ok) {
        sqlite3_bind_text(stmt, 1, project, -1, SQLITE_STATIC);
        while (sqlite3_step(stmt) == SQLITE_ROW && at < size) {
            at += (size_t)snprintf(out + at, size - at, "%s\n", sqlite3_column_text(stmt, 0));
        }
    }
    sqlite3_finalize(stmt);
    cbm_store_close(store);
    return ok;
}

/* Which Go methods handle an rpc: those of a struct that embeds a generated
 * server base, when they belong to its service. */
TEST(go_grpc_server_methods_handle_their_rpcs_issue953) {
    static const char HEAD[] = "import (\n\t\"context\"\n\n"
                               "\t\"example.com/contracts/gen/cartpb\"\n"
                               "\t\"google.golang.org/grpc\"\n"
                               "\t\"google.golang.org/protobuf/types/known/emptypb\"\n)\n\n";
    static const char RPC[] = "GetCart(ctx context.Context, r *cartpb.GetCartRequest) "
                              "(*cartpb.GetCartResponse, error) {\n\treturn nil, nil\n}\n\n";
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    char dir[256] = "/tmp/cbm_cr953h_XXXXXX";
    char project[256] = {0};
    char handles[4096] = {0};
    char body[4096];
    bool made = cbm_mkdtemp(dir) != NULL;
    bool ok =
        made && th_write_file(TH_PATH(dir, "go.mod"), "module example.com/shop\n\ngo 1.22\n") == 0;

    /* The rpcs are listed in another module: the signature tells. */
    snprintf(body, sizeof(body),
             "package cart\n\n%s"
             "type Handler struct {\n\t*cartpb.UnimplementedCartServiceServer\n}\n\n"
             "func (h *Handler) %s"
             "func (h Handler) Ping(_ context.Context, _ *emptypb.Empty) "
             "(resp *cartpb.Pong, err error) {\n\treturn nil, nil\n}\n\n"
             "func (h *Handler) Watch(r *cartpb.WatchRequest, "
             "s cartpb.CartService_WatchServer) error {\n\treturn nil\n}\n\n"
             "func (h *Handler) Sync("
             "s grpc.BidiStreamingServer[cartpb.SyncRequest, cartpb.SyncResponse]) error {\n"
             "\treturn nil\n}\n\n"
             /* and none of these is an rpc */
             "func (h *Handler) Load(ctx context.Context, id string) "
             "(*cartpb.Cart, error) {\n\treturn nil, nil\n}\n\n"
             "func (h *Handler) Stats(ctx context.Context, r *emptypb.Empty) "
             "(*emptypb.Empty, error) {\n\treturn nil, nil\n}\n\n"
             "func (h *Handler) Put(ctx context.Context, c *cartpb.Cart) error {\n"
             "\treturn nil\n}\n\n"
             /* each of these three lacks one thing, the error or the context */
             "func (h *Handler) Find(ctx context.Context, r *cartpb.FindRequest) "
             "(*cartpb.Cart, bool) {\n\treturn nil, false\n}\n\n"
             "func (h *Handler) Follow("
             "s grpc.BidiStreamingServer[cartpb.SyncRequest, cartpb.SyncResponse]) bool {\n"
             "\treturn false\n}\n\n"
             "func (h *Handler) Merge(c *cartpb.Cart, r *cartpb.MergeRequest) "
             "(*cartpb.Cart, error) {\n\treturn nil, nil\n}\n\n"
             "func (h *Handler) fill(ctx context.Context, r *cartpb.Cart) "
             "(*cartpb.Cart, error) {\n\treturn nil, nil\n}\n\n"
             "func (h *Handler) Close() error {\n\treturn nil\n}\n",
             HEAD, RPC);
    ok = ok && th_write_file(TH_PATH(dir, "cart/handler.go"), body) == 0;

    /* A service may lack "Service" in its name, its package may be imported by a
     * versioned path, and Unsafe<X>Server opts out of the default methods. */
    ok = ok &&
         th_write_file(TH_PATH(dir, "greet/greet.go"),
                       "package greet\n\nimport (\n\t\"context\"\n\n"
                       "\t\"example.com/contracts/gen/greeterpb/v1\"\n)\n\n"
                       "type Server struct {\n\tgreeterpb.UnsafeGreeterServer\n}\n\n"
                       "func (s *Server) SayHello(ctx context.Context, r *greeterpb.HelloRequest) "
                       "(*greeterpb.HelloReply, error) {\n\treturn nil, nil\n}\n") == 0;

    /* Not a server: the base in a named field, another base, no base; two
     * services the method may be of; a mock and a test. */
    snprintf(body, sizeof(body),
             "package fakes\n\n%s"
             "type Named struct {\n\tbase cartpb.UnimplementedCartServiceServer\n}\n\n"
             "func (h *Named) %s"
             "type Other struct {\n\tcartpb.UnimplementedCartService\n}\n\n"
             "func (h *Other) %s"
             "type Plain struct{}\n\n"
             "func (h *Plain) %s"
             "type Both struct {\n\tcartpb.UnimplementedCartServiceServer\n"
             "\tcartpb.UnimplementedStockServiceServer\n}\n\n"
             "func (h *Both) %s",
             HEAD, RPC, RPC, RPC, RPC);
    ok = ok && th_write_file(TH_PATH(dir, "fakes/fakes.go"), body) == 0;
    snprintf(body, sizeof(body),
             "package mocks\n\n%s"
             "type Handler struct {\n\tcartpb.UnimplementedCartServiceServer\n}\n\n"
             "func (h *Handler) %s",
             HEAD, RPC);
    ok = ok && th_write_file(TH_PATH(dir, "mocks/cart.go"), body) == 0;
    /* The test's type has a name of its own: a second cart.Handler would be the
     * same node as the real one, whose edge would hide the test's. */
    snprintf(body, sizeof(body),
             "package cart\n\n%s"
             "type stubHandler struct {\n\tcartpb.UnimplementedCartServiceServer\n}\n\n"
             "func (h *stubHandler) %s",
             HEAD, RPC);
    ok = ok && th_write_file(TH_PATH(dir, "cart/server_test.go"), body) == 0;

    /* The generated code is in the project: it lists the rpcs and names the
     * package, so a helper with the signature of an rpc is told apart. */
    ok = ok &&
         th_write_file(TH_PATH(dir, "gen/orderpb/order_grpc.pb.go"),
                       "package orderpb\n\nimport \"context\"\n\n"
                       "const OrderService_GetOrder_FullMethodName = "
                       "\"/shop.v1.OrderService/GetOrder\"\n\n"
                       "type UnimplementedOrderServiceServer struct{}\n\n"
                       "func (UnimplementedOrderServiceServer) GetOrder(context.Context, "
                       "*OrderRequest) (*Order, error) {\n\treturn nil, nil\n}\n"
                       "func (UnimplementedOrderServiceServer) "
                       "mustEmbedUnimplementedOrderServiceServer() {}\n") == 0 &&
         th_write_file(TH_PATH(dir, "order/order.go"),
                       "package order\n\nimport (\n\t\"context\"\n\n"
                       "\t\"example.com/shop/gen/orderpb\"\n)\n\n"
                       "type Server struct {\n\torderpb.UnimplementedOrderServiceServer\n}\n\n"
                       "func (s *Server) GetOrder(ctx context.Context, r *orderpb.OrderRequest) "
                       "(*orderpb.Order, error) {\n\treturn nil, nil\n}\n\n"
                       "func (s *Server) Preview(ctx context.Context, r *orderpb.OrderRequest) "
                       "(*orderpb.Order, error) {\n\treturn nil, nil\n}\n") == 0;

    ok = ok && cross_repo_index(dir, project, sizeof(project)) &&
         cross_repo_grpc_handles(&fixture, project, handles, sizeof(handles));
    if (made) {
        th_rmtree(dir);
    }
    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ(handles, "cart.Handler.GetCart CartService/GetCart\n"
                           "cart.Handler.Ping CartService/Ping\n"
                           "cart.Handler.Sync CartService/Sync\n"
                           "cart.Handler.Watch CartService/Watch\n"
                           "greet.Server.SayHello Greeter/SayHello\n"
                           "order.Server.GetOrder shop.v1.OrderService/GetOrder\n");
    PASS();
}

/* The Go server above, with its generated code and its .proto in the project;
 * `package` "" is a service without one. With `clients`, the project also
 * calls the service through a typed client and through go-kit. */
static bool cross_repo_write_service_project(const char *dir, const char *package, bool clients,
                                             int pads) {
    char gen[1024];
    char proto[512];
    snprintf(gen, sizeof(gen),
             "package cartpb\n\nimport \"context\"\n\n"
             "const CartService_GetCart_FullMethodName = \"/%s%sCartService/GetCart\"\n\n"
             "type CartServiceClient interface {\n"
             "\tGetCart(ctx context.Context, in *GetCartRequest) (*GetCartResponse, error)\n"
             "}\n\n"
             "func NewCartServiceClient(cc any) CartServiceClient { return nil }\n\n"
             "type UnimplementedCartServiceServer struct{}\n\n"
             "func (UnimplementedCartServiceServer) GetCart(context.Context, *GetCartRequest) "
             "(*GetCartResponse, error) {\n\treturn nil, nil\n}\n",
             package, package[0] ? "." : "");
    snprintf(proto, sizeof(proto),
             "syntax = \"proto3\";\n%s%s%s\n"
             "message GetCartRequest { string id = 1; }\n"
             "message GetCartResponse { string id = 1; }\n\n"
             "service CartService {\n"
             "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
             "}\n",
             package[0] ? "package " : "", package, package[0] ? ";\n" : "");
    bool ok =
        cross_repo_write_go_server(dir) &&
        th_write_file(TH_PATH(dir, "go.mod"), "module example.com/contracts\n\ngo 1.22\n") == 0 &&
        th_write_file(TH_PATH(dir, "gen/cartpb/cart_grpc.pb.go"), gen) == 0 &&
        th_write_file(TH_PATH(dir, "proto/cart.proto"), proto) == 0;
    for (int i = 0; ok && i < pads; i++) {
        char rel[64];
        char body[64];
        snprintf(rel, sizeof(rel), "pad/pad%02d.go", i);
        snprintf(body, sizeof(body), "package pad\n\nfunc Pad%02d() {}\n", i);
        ok = th_write_file(TH_PATH(dir, rel), body) == 0;
    }
    return ok && (!clients ||
                  th_write_file(TH_PATH(dir, "web/page.go"),
                                "package web\n\n"
                                "import (\n\t\"context\"\n\n"
                                "\tgrpctransport \"github.com/go-kit/kit/transport/grpc\"\n\n"
                                "\t\"example.com/contracts/gen/cartpb\"\n)\n\n"
                                "type Page struct {\n\tcart cartpb.CartServiceClient\n}\n\n"
                                "func (p *Page) Show(ctx context.Context) {\n"
                                "\tp.cart.GetCart(ctx, nil)\n"
                                "}\n\n"
                                "func Kit(conn any) {\n"
                                "\tgrpctransport.NewClient(conn, \"CartService\", \"GetCart\", "
                                "nil, nil, cartpb.GetCartResponse{})\n"
                                "}\n") == 0);
}

/* The gRPC HANDLES and GRPC_CALLS of one project, "<type> <source> <file>
 * <route>" a line, sorted; the HANDLES a short key gets by the name of one
 * service left out. */
static bool cross_repo_grpc_route_ends(const cross_repo_fixture_t *fixture, const char *project,
                                       char *out, size_t size) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path_query(path);
    sqlite3_stmt *stmt = NULL;
    size_t at = 0;
    out[0] = '\0';
    bool ok = store && sqlite3_prepare_v2(
                           cbm_store_get_db(store),
                           "SELECT e.type || ' ' || m.name || ' ' || m.file_path || ' ' ||"
                           " substr(r.qualified_name, 9) FROM edges e"
                           " JOIN nodes m ON m.id = e.source_id JOIN nodes r ON r.id = e.target_id"
                           " WHERE e.type IN ('HANDLES', 'GRPC_CALLS')"
                           " AND r.qualified_name LIKE '\\_\\_grpc%' ESCAPE '\\'"
                           " AND instr(e.properties, '\"" CBM_GRPC_VIA_NAME "\"') = 0 ORDER BY 1",
                           -1, &stmt, NULL) == SQLITE_OK;
    if (ok) {
        while (sqlite3_step(stmt) == SQLITE_ROW && at < size) {
            at += (size_t)snprintf(out + at, size - at, "%s\n", sqlite3_column_text(stmt, 0));
        }
    }
    sqlite3_finalize(stmt);
    cbm_store_close(store);
    return ok;
}

/* A service without a package: its Go server, its .proto, a typed client and a
 * go-kit client of it meet on one Route, __grpc__.CartService/GetCart, on both
 * call resolvers. And a client in another project
 * that knows the service has no package reaches that server, also when a second project serves a
 * CartService of another package: the server counts as one of the service. */
TEST(go_grpc_server_of_a_service_without_package_shares_its_route_issue953) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */
#define CR_BARE_KIT "GRPC_CALLS Kit web/page.go .CartService/GetCart\n"
#define CR_BARE_TYPED "GRPC_CALLS Show web/page.go .CartService/GetCart\n"
#define CR_BARE_PROTO "HANDLES GetCart proto/cart.proto .CartService/GetCart\n"
#define CR_BARE_SERVER "HANDLES GetCart server/cart.go .CartService/GetCart\n"
    int wrong = 0;
    for (int pads = 0; pads <= 60; pads += 60) {
        char dir[256] = "/tmp/cbm_cr953b_XXXXXX";
        char project[256] = {0};
        char ends[2048] = {0};
        bool made = cbm_mkdtemp(dir) != NULL;
        bool ok = made && cross_repo_write_service_project(dir, "", true, pads) &&
                  cross_repo_index(dir, project, sizeof(project)) &&
                  cross_repo_grpc_route_ends(&fixture, project, ends, sizeof(ends));
        bool right = strcmp(ends, CR_BARE_KIT CR_BARE_TYPED CR_BARE_PROTO CR_BARE_SERVER) == 0;
        if (!ok || !right) {
            printf("  %d pads: ok %d, route ends:\n%s", pads, ok, ends);
            wrong++;
        }
        if (made) {
            th_rmtree(dir);
        }
    }

    /* The client says the service has no package ("/CartService/GetCart"). */
    for (int order = 0; order < 2; order++) {
        char dirs[3][256] = {"/tmp/cbm_cr953c_XXXXXX", "/tmp/cbm_cr953d_XXXXXX",
                             "/tmp/cbm_cr953e_XXXXXX"};
        char names[3][256] = {{0}};
        bool made[3];
        bool ok = true;
        for (int i = 0; i < 3; i++) {
            made[i] = cbm_mkdtemp(dirs[i]) != NULL;
            ok = ok && made[i];
        }
        /* 0: the client, 1: the server without a package, 2: one of shop.v1 */
        ok = ok && cross_repo_write_grpc_client(dirs[0], "") &&
             cross_repo_write_service_project(dirs[1], "", false, 0) &&
             cross_repo_write_service_project(dirs[2], "shop.v1", false, 0);
        for (int i = 0; ok && i < 3; i++) {
            ok = cross_repo_index(dirs[i], names[i], sizeof(names[i]));
        }
        int to_bare = -1;
        int all = -1;
        if (ok) {
            const char *targets[2] = {order ? names[2] : names[1], order ? names[1] : names[2]};
            cbm_cross_repo_result_t result = cbm_cross_repo_match(names[0], targets, 2);
            cbm_cross_repo_result_free(&result);
            to_bare = cross_repo_count_props_equal(&fixture, names[0], "CROSS_GRPC_CALLS",
                                                   "$.target_project", names[1]);
            all = cross_repo_count_edges(&fixture, names[0], "CROSS_GRPC_CALLS");
        }
        int to_code = ok ? cross_repo_count_props_equal(&fixture, names[0], "CROSS_GRPC_CALLS",
                                                        "$.target_file", "server/cart.go")
                         : -1;
        if (!ok || to_bare != 1 || all != 1 || to_code != 1) {
            printf("  order %d: ok %d, to the server without a package %d, to code %d, all %d\n",
                   order, ok, to_bare, to_code, all);
            wrong++;
        }
        for (int i = 0; i < 3; i++) {
            if (made[i]) {
                th_rmtree(dirs[i]);
            }
        }
    }
    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    cross_repo_fixture_end(&fixture);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* One call of each kind the pass links: the caller's edge, the Route or Channel
 * both projects name, and the CROSS_* edge the pair gets. */
typedef struct {
    const char *call;
    const char *props;
    const char *point;
    const char *cross;
} cross_repo_kind_t;

static const cross_repo_kind_t cross_repo_kinds[] = {
    {"HTTP_CALLS", "{\"url_path\":\"/carts\",\"method\":\"GET\"}", "__route__GET__/carts",
     "CROSS_HTTP_CALLS"},
    {"ASYNC_CALLS", "{\"url_path\":\"carts\",\"broker\":\"nats\"}", "__route__nats__carts",
     "CROSS_ASYNC_CALLS"},
    {"GRPC_CALLS", "{\"service\":\"CartService\",\"method\":\"GetCart\"}",
     "__grpc__shop.v1.CartService/GetCart", "CROSS_GRPC_CALLS"},
    {"GRAPHQL_CALLS", "{\"operation\":\"getCart\"}", "__graphql__getCart", "CROSS_GRAPHQL_CALLS"},
    {"TRPC_CALLS", "{\"procedure\":\"cart.get\"}", "__trpc__cart.get", "CROSS_TRPC_CALLS"},
    {"EMITS", "{}", "carts", "CROSS_CHANNEL"},
};
enum { CROSS_REPO_KINDS = sizeof(cross_repo_kinds) / sizeof(cross_repo_kinds[0]) };

/* Add function `name` to `project` with an edge of `type` to the Route or
 * Channel `point`. */
static bool cross_repo_seed_edge(const cross_repo_fixture_t *fixture, const char *project,
                                 const char *name, const char *type, const char *point,
                                 const char *props) {
    char path[512];
    if (!cross_repo_project_path(fixture, project, path, sizeof(path))) {
        return false;
    }
    cbm_store_t *store = cbm_store_open_path(path);
    if (!store) {
        return false;
    }
    char qn[256];
    char file[128];
    snprintf(qn, sizeof(qn), "%s.%s", project, name);
    snprintf(file, sizeof(file), "%s.c", project);
    cbm_node_t function = {.project = project,
                           .label = "Function",
                           .name = name,
                           .qualified_name = qn,
                           .file_path = file};
    cbm_node_t end = {.project = project,
                      .label = strncmp(point, "__", 2) == 0 ? "Route" : "Channel",
                      .name = point,
                      .qualified_name = point,
                      .file_path = file};
    bool ok = cbm_store_upsert_project(store, project, fixture->cache) == CBM_STORE_OK;
    cbm_edge_t edge = {.project = project,
                       .source_id = ok ? cbm_store_upsert_node(store, &function) : 0,
                       .target_id = ok ? cbm_store_upsert_node(store, &end) : 0,
                       .type = type,
                       .properties_json = props};
    ok = ok && edge.source_id > 0 && edge.target_id > 0 && cbm_store_insert_edge(store, &edge) > 0;
    cbm_store_close(store);
    return ok;
}

/* Projects client-a and client-b call project server, once in every kind. */
static bool cross_repo_seed_kinds(const cross_repo_fixture_t *fixture) {
    bool ok = true;
    for (int i = 0; ok && i < CROSS_REPO_KINDS; i++) {
        const cross_repo_kind_t *kind = &cross_repo_kinds[i];
        const char *serves = strcmp(kind->call, "EMITS") == 0 ? "LISTENS_ON" : "HANDLES";
        ok = cross_repo_seed_edge(fixture, "client-a", "show_a", kind->call, kind->point,
                                  kind->props) &&
             cross_repo_seed_edge(fixture, "client-b", "show_b", kind->call, kind->point,
                                  kind->props) &&
             cross_repo_seed_edge(fixture, "server", "serve", serves, kind->point, "{}");
    }
    return ok;
}

/* Link `project` with every other one. Returns the number of links, -1 when
 * the run fails. */
static int cross_repo_link_all(const char *project) {
    const char *all = "*";
    cbm_cross_repo_result_t result = cbm_cross_repo_match(project, &all, 1);
    int links = result.failed ? -1
                              : result.http_edges + result.async_edges + result.channel_edges +
                                    result.grpc_edges + result.graphql_edges + result.trpc_edges;
    cbm_cross_repo_result_free(&result);
    return links;
}

/* Every CROSS_* edge of the three projects, as text. */
static void cross_repo_dump(const cross_repo_fixture_t *fixture, char *out, size_t size) {
    static const char *const projects[] = {"client-a", "client-b", "server"};
    size_t len = 0;
    out[0] = '\0';
    for (int i = 0; i < 3; i++) {
        char path[512];
        cbm_store_t *store = cross_repo_project_path(fixture, projects[i], path, sizeof(path))
                                 ? cbm_store_open_path_query(path)
                                 : NULL;
        sqlite3_stmt *s = NULL;
        if (store && sqlite3_prepare_v2(cbm_store_get_db(store),
                                        "SELECT s.qualified_name || ' ' || e.type || ' ' || "
                                        "t.qualified_name || ' ' || e.properties FROM edges e "
                                        "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = "
                                        "e.target_id WHERE e.type LIKE 'CROSS_%' ORDER BY 1",
                                        -1, &s, NULL) == SQLITE_OK) {
            while (sqlite3_step(s) == SQLITE_ROW && len < size) {
                len += (size_t)snprintf(out + len, size - len, "%s\n",
                                        (const char *)sqlite3_column_text(s, 0));
            }
        }
        sqlite3_finalize(s);
        cbm_store_close(store);
    }
}

/* The links are the same whichever projects the pass runs from, and in which
 * order: a run from the server used to wipe the links to it of every kind but
 * HTTP, and the last caller of a handler replaced the others. */
TEST(cross_repo_links_do_not_depend_on_the_order_of_runs) {
    static const char *const orders[][3] = {
        {"client-a", "client-b", "server"}, {"client-b", "client-a", NULL},
        {"client-a", "client-b", NULL},     {"server", NULL, NULL},
        {"server", "client-b", "client-a"}, {"client-b", "server", "server"},
    };
    enum { DUMP_SIZE = 16384, ORDERS = sizeof(orders) / sizeof(orders[0]) };
    static char first[DUMP_SIZE];
    static char next[DUMP_SIZE];
    int server_links = -1;
    int callers_a = 0;
    int callers_b = 0;
    int different = 0;
    bool ok = true;
    for (int i = 0; ok && i < ORDERS; i++) {
        cross_repo_fixture_t fixture;
        ok = cross_repo_fixture_begin(&fixture) && cross_repo_seed_kinds(&fixture);
        for (int j = 0; ok && j < 3 && orders[i][j]; j++) {
            int links = cross_repo_link_all(orders[i][j]);
            ok = links >= 0;
            server_links = strcmp(orders[i][j], "server") == 0 ? links : server_links;
        }
        cross_repo_dump(&fixture, i ? next : first, DUMP_SIZE);
        different += i && strcmp(first, next) != 0;
        for (int k = 0; i == 0 && k < CROSS_REPO_KINDS; k++) {
            callers_a += cross_repo_count_props_equal(&fixture, "server", cross_repo_kinds[k].cross,
                                                      "$.targets[0].target_function", "show_a");
            callers_b += cross_repo_count_props_equal(&fixture, "server", cross_repo_kinds[k].cross,
                                                      "$.targets[1].target_function", "show_b");
        }
        cross_repo_fixture_end(&fixture);
    }
    ASSERT_TRUE(ok);
    ASSERT_EQ(different, 0);
    ASSERT_EQ(server_links, 2 * CROSS_REPO_KINDS);
    /* An async link is written on the caller's side only. */
    ASSERT_EQ(callers_a, CROSS_REPO_KINDS - 1);
    ASSERT_EQ(callers_b, CROSS_REPO_KINDS - 1);
    PASS();
}

/* A call that is gone loses its link on both sides, whichever side runs, and
 * the other caller keeps its own. */
TEST(cross_repo_rerun_removes_links_of_a_removed_call) {
    static const char *const runs[] = {"client-a", "server"};
    enum { DUMP_SIZE = 16384 };
    static char dump[DUMP_SIZE];
    for (int i = 0; i < 2; i++) {
        cross_repo_fixture_t fixture;
        bool ok = cross_repo_fixture_begin(&fixture) && cross_repo_seed_kinds(&fixture) &&
                  cross_repo_link_all("server") == 2 * CROSS_REPO_KINDS &&
                  cross_repo_exec(&fixture, "client-a",
                                  "DELETE FROM edges WHERE type NOT LIKE 'CROSS_%'") &&
                  cross_repo_link_all(runs[i]) >= 0;
        cross_repo_dump(&fixture, dump, DUMP_SIZE);
        int kept = 0;
        for (int k = 0; k < CROSS_REPO_KINDS; k++) {
            kept += cross_repo_count_props_equal(&fixture, "server", cross_repo_kinds[k].cross,
                                                 "$.target_function", "show_b");
        }
        cross_repo_fixture_end(&fixture);
        ASSERT_TRUE(ok);
        ASSERT_NULL(strstr(dump, "client-a"));
        ASSERT_NULL(strstr(dump, "\"targets\""));
        ASSERT_EQ(kept, CROSS_REPO_KINDS - 1);
    }
    PASS();
}

/* Counts the writes of CROSS_* edges into project "server". */
static void cross_repo_count_server_write(const char *project, const char *edge_type,
                                          void *opaque) {
    (void)edge_type;
    *(int *)opaque += strcmp(project, "server") == 0;
}

/* Many callers of one handler: its edge is written once for all of them, not
 * once for each with the whole list read again. It names every caller, in text
 * order whatever the order of the calls, and a second run changes nothing. */
TEST(cross_repo_writes_the_edge_of_a_handler_once_for_all_callers) {
    enum { CALLERS = 12, DUMP_SIZE = 65536 };
    static char first[DUMP_SIZE];
    static char next[DUMP_SIZE];
    cross_repo_fixture_t fixture;
    bool ok = cross_repo_fixture_begin(&fixture);
    for (int k = 0; ok && k < CROSS_REPO_KINDS; k++) {
        const cross_repo_kind_t *kind = &cross_repo_kinds[k];
        const char *serves = strcmp(kind->call, "EMITS") == 0 ? "LISTENS_ON" : "HANDLES";
        ok = cross_repo_seed_edge(&fixture, "server", "serve", serves, kind->point, "{}");
        for (int i = CALLERS - 1; ok && i >= 0; i--) {
            char name[32];
            snprintf(name, sizeof(name), "show_%02d", i);
            ok = cross_repo_seed_edge(&fixture, "client-a", name, kind->call, kind->point,
                                      kind->props);
        }
    }
    int writes = 0;
    cbm_cross_repo_set_after_insert_hook_for_tests(cross_repo_count_server_write, &writes);
    int links = ok ? cross_repo_link_all("client-a") : -1;
    cbm_cross_repo_set_after_insert_hook_for_tests(NULL, NULL);
    cross_repo_dump(&fixture, first, DUMP_SIZE);
    int in_order = 0;
    for (int i = 0; i < CALLERS; i++) {
        char path[64];
        char name[32];
        snprintf(path, sizeof(path), "$.targets[%d].target_function", i);
        snprintf(name, sizeof(name), "show_%02d", i);
        for (int k = 0; k < CROSS_REPO_KINDS; k++) {
            in_order += cross_repo_count_props_equal(&fixture, "server", cross_repo_kinds[k].cross,
                                                     path, name);
        }
    }
    int again = ok ? cross_repo_link_all("server") : -1;
    cross_repo_dump(&fixture, next, DUMP_SIZE);
    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(ok);
    ASSERT_EQ(links, CALLERS * CROSS_REPO_KINDS);
    ASSERT_EQ(again, links);
    /* An async link is written on the caller's side only. */
    ASSERT_EQ(in_order, CALLERS * (CROSS_REPO_KINDS - 1));
    ASSERT_EQ(writes, CROSS_REPO_KINDS - 1);
    ASSERT_STR_EQ(first, next);
    PASS();
}

/* A gRPC call that names no package is linked from the server's side as from
 * the caller's: when one service of the run has the name, not when two do. */
TEST(cross_repo_grpc_unknown_package_from_the_server_side) {
    static const char *const declares =
        "{\"via\":\"proto_rpc\",\"short\":\"__grpc__CartService/GetCart\"}";
    cross_repo_fixture_t fixture;
    bool ok = cross_repo_fixture_begin(&fixture) &&
              cross_repo_seed_edge(&fixture, "client", "show", "GRPC_CALLS",
                                   "__grpc__CartService/GetCart",
                                   "{\"service\":\"CartService\",\"method\":\"GetCart\"}") &&
              cross_repo_seed_edge(&fixture, "public", "GetCart", "HANDLES",
                                   "__grpc__cart.public.v1.CartService/GetCart", declares);
    int one = ok ? cross_repo_link_all("public") : -1;
    ok = ok && cross_repo_seed_edge(&fixture, "private", "GetCart", "HANDLES",
                                    "__grpc__cart.private.v1.CartService/GetCart", declares);
    int two = ok ? cross_repo_link_all("public") : -1;
    int left = cross_repo_count_edges(&fixture, "client", "CROSS_GRPC_CALLS");
    cross_repo_fixture_end(&fixture);
    ASSERT_TRUE(ok);
    ASSERT_EQ(one, 1);
    ASSERT_EQ(two, 0);
    ASSERT_EQ(left, 0);
    PASS();
}

/* One call, two far ends: the Go server that serves it and, in a third project,
 * the .proto that declares it. The edge lists the code first, whichever project
 * is matched first and although the .proto's project sorts first by name. */
TEST(cross_repo_grpc_code_goes_before_the_proto_in_targets_issue953) {
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    const char *old_workers = getenv("CBM_WORKERS");
    char *saved_workers = old_workers ? strdup(old_workers) : NULL;
    cbm_setenv("CBM_WORKERS", "2", 1); /* one worker takes the sequential route */
    int wrong = 0;
    for (int order = 0; order < 2; order++) {
        /* 0: the client, 1: the .proto (sorts first), 2: the server */
        char dirs[3][256] = {"/tmp/cbm_cr3544z_XXXXXX", "/tmp/cbm_cr3544a_XXXXXX",
                             "/tmp/cbm_cr3544b_XXXXXX"};
        char names[3][256] = {{0}};
        bool made[3];
        bool ok = true;
        for (int i = 0; i < 3; i++) {
            made[i] = cbm_mkdtemp(dirs[i]) != NULL;
            ok = ok && made[i];
        }
        ok = ok && cross_repo_write_grpc_client(dirs[0], "shop.v1") &&
             th_write_file(TH_PATH(dirs[1], "proto/cart.proto"),
                           "syntax = \"proto3\";\npackage shop.v1;\n\n"
                           "message GetCartRequest { string id = 1; }\n"
                           "message GetCartResponse { string id = 1; }\n\n"
                           "service CartService {\n"
                           "  rpc GetCart(GetCartRequest) returns (GetCartResponse);\n"
                           "}\n") == 0 &&
             cross_repo_write_go_server(dirs[2]);
        for (int i = 0; ok && i < 3; i++) {
            ok = cross_repo_index(dirs[i], names[i], sizeof(names[i]));
        }
        int top = -1;
        int first = -1;
        int second = -1;
        if (ok) {
            const char *targets[2] = {order ? names[2] : names[1], order ? names[1] : names[2]};
            cbm_cross_repo_result_t result = cbm_cross_repo_match(names[0], targets, 2);
            cbm_cross_repo_result_free(&result);
            top = cross_repo_count_props_equal(&fixture, names[0], "CROSS_GRPC_CALLS",
                                               "$.target_file", "server/cart.go");
            first = cross_repo_count_props_equal(&fixture, names[0], "CROSS_GRPC_CALLS",
                                                 "$.targets[0].target_file", "server/cart.go");
            second = cross_repo_count_props_equal(&fixture, names[0], "CROSS_GRPC_CALLS",
                                                  "$.targets[1].target_file", "proto/cart.proto");
        }
        if (!ok || top != 1 || first != 1 || second != 1) {
            printf(
                "  order %d: ok %d, top-level code %d, targets[0] code %d, targets[1] .proto %d\n",
                order, ok, top, first, second);
            wrong++;
        }
        for (int i = 0; i < 3; i++) {
            if (made[i]) {
                th_rmtree(dirs[i]);
            }
        }
    }
    saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
    free(saved_workers);
    cross_repo_fixture_end(&fixture);
    ASSERT_EQ(wrong, 0);
    PASS();
}

TEST(python_grpc_server_methods_handle_their_rpcs_issue953) {
#define PY_RPC(name) "    def " name "(self, request, context):\n        return None\n\n"
#define PY_ORDER_BASE(package)                                \
    "class OrderServiceStub(object):\n"                       \
    "    def __init__(self, channel):\n"                      \
    "        self.GetOrder = channel.unary_unary(\n"          \
    "                '/" package ".OrderService/GetOrder',\n" \
    "                )\n\n\n"                                 \
    "class OrderServiceServicer(object):\n" PY_RPC("GetOrder") PY_RPC("listOrders")
    static const struct {
        const char *path, *text;
    } files[] = {
        /* The rpcs are listed in another package: the shape of a method tells. */
        {"cart/server.py",
         "from contracts.cart import cart_pb2, cart_pb2_grpc\n\n\n"
         "class Cart(cart_pb2_grpc.CartServiceServicer):\n" PY_RPC(
             "GetCart") "    async def Watch(\n"
                        "        self,\n"
                        "        request: cart_pb2.WatchRequest,\n"
                        "        context: ServicerContext[cart_pb2.WatchRequest, cart_pb2.Event],\n"
                        "    ) -> AsyncIterator[cart_pb2.Event]:\n"
                        "        yield None\n\n"
                        /* and none of these is an rpc */
                        "    def load(self, request, context):\n        return None\n\n"
                        "    def Load(self, cart_id):\n        return None\n\n"
                        "    def Store(self, *carts, context):\n        return None\n\n"
                        "    @staticmethod\n"
                        "    def Total(cart, prices, context):\n        return None\n"},
        /* The class itself is imported, under another name; it has no "Service". */
        {"greet/server.py",
         "from contracts.greet.greeter_pb2_grpc import GreeterServicer as Base\n\n\n"
         "class Greeter(Base):\n" PY_RPC("SayHello")},
        /* Not a server: a hand-written base, no base; two services the method
         * may be of; a test. */
        {"cart/other.py",
         "from contracts import cart_pb2_grpc, stock_pb2_grpc\n"
         "from cart.paper import PaperServicer\n\n\n"
         "class Paper(PaperServicer):\n" PY_RPC("Print") "\nclass Plain:\n" PY_RPC(
             "GetCart") "\nclass Both(cart_pb2_grpc.CartServiceServicer, "
                        "stock_pb2_grpc.StockServiceServicer):\n" PY_RPC("GetBoth")},
        {"tests/test_cart.py",
         "from contracts.cart import cart_pb2_grpc\n\n\n"
         "class FakeCart(cart_pb2_grpc.CartServiceServicer):\n" PY_RPC("GetCart")},
        /* The generated file is in the project: it lists the rpcs and names the
         * package, so a helper that looks like an rpc is told apart. The other
         * service of the class, listed elsewhere, does not get GetOrder. */
        {"gen/order_pb2_grpc.py", PY_ORDER_BASE("shop.v1")},
        {"order/server.py", "from gen import order_pb2_grpc\n\n\n"
                            "class Order(order_pb2_grpc.OrderServiceServicer):\n" PY_RPC("GetOrder")
                                PY_RPC("listOrders") PY_RPC("Preview")},
        {"order/health.py",
         "from gen import order_pb2_grpc\n"
         "from grpc_health.v1 import health_pb2_grpc\n\n\n"
         "class Checked(order_pb2_grpc.OrderServiceServicer, "
         "health_pb2_grpc.HealthServicer):\n" PY_RPC("GetOrder") PY_RPC("Check")},
        /* Two scripts, each with its own generated file next to it. */
        {"one/bill_pb2_grpc.py",
         "class BillServicer(object):\n" PY_RPC("Pay") "\nPATH = '/one.Bill/Pay'\n"},
        {"two/bill_pb2_grpc.py",
         "class BillServicer(object):\n" PY_RPC("Pay") "\nPATH = '/two.Bill/Pay'\n"},
        {"two/server.py", "import bill_pb2_grpc\n\n\n"
                          "class Bill(bill_pb2_grpc.BillServicer):\n" PY_RPC("Pay")}};
    cross_repo_fixture_t fixture;
    if (!cross_repo_fixture_begin(&fixture)) {
        cross_repo_fixture_end(&fixture);
        FAIL("failed to initialize cross-repo fixture");
    }
    char dir[256] = "/tmp/cbm_cr953p_XXXXXX";
    char project[256] = {0};
    char handles[4096] = {0};
    bool made = cbm_mkdtemp(dir) != NULL;
    bool ok = made;
    for (size_t i = 0; ok && i < sizeof(files) / sizeof(files[0]); i++) {
        ok = th_write_file(TH_PATH(dir, files[i].path), files[i].text) == 0;
    }
    ok = ok && cross_repo_index(dir, project, sizeof(project)) &&
         cross_repo_grpc_handles(&fixture, project, handles, sizeof(handles));
    if (made) {
        th_rmtree(dir);
    }
    cross_repo_fixture_end(&fixture);
#undef PY_ORDER_BASE
#undef PY_RPC
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ(handles, "cart.server.Cart.GetCart CartService/GetCart\n"
                           "cart.server.Cart.Watch CartService/Watch\n"
                           "greet.server.Greeter.SayHello Greeter/SayHello\n"
                           "order.health.Checked.Check Health/Check\n"
                           "order.health.Checked.GetOrder shop.v1.OrderService/GetOrder\n"
                           "order.server.Order.GetOrder shop.v1.OrderService/GetOrder\n"
                           "order.server.Order.listOrders shop.v1.OrderService/listOrders\n"
                           "two.server.Bill.Pay two.Bill/Pay\n");
    PASS();
}

SUITE(cross_repo) {
    RUN_TEST(cross_repo_js_fetch_options_method_matches_exact_route_issue1611);
    RUN_TEST(cross_repo_grpc_client_matches_proto_service_issue953);
    RUN_TEST(cross_repo_grpc_client_of_another_module_issue953);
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
    RUN_TEST(cross_repo_go_nested_importing_module_issue969);
    RUN_TEST(cross_repo_go_mutual_imports_issue969);
    RUN_TEST(cross_repo_go_file_without_node_is_skipped_issue969);
    RUN_TEST(cross_repo_go_reports_unreadable_project_list_issue969);
    RUN_TEST(cross_repo_go_two_copies_of_an_importer_share_an_edge_issue969);
    RUN_TEST(cross_repo_go_names_projects_with_unreadable_modules_issue969);
    RUN_TEST(cross_repo_go_work_below_the_project_root_issue969);
    RUN_TEST(cross_repo_grpc_package_picks_the_service_issue953);
    RUN_TEST(cross_repo_grpc_unknown_package_needs_one_service_issue953);
    RUN_TEST(cross_repo_python_grpc_module_picks_the_proto);
    RUN_TEST(cross_repo_grpc_service_is_named_by_the_client_type_issue953);
    RUN_TEST(cross_repo_grpc_service_without_package_issue953);
    RUN_TEST(cross_repo_grpc_call_reaches_the_go_server_issue953);
    RUN_TEST(cross_repo_grpc_server_is_told_by_its_generated_package);
    RUN_TEST(go_grpc_server_methods_handle_their_rpcs_issue953);
    RUN_TEST(go_grpc_server_of_a_service_without_package_shares_its_route_issue953);
    RUN_TEST(cross_repo_links_do_not_depend_on_the_order_of_runs);
    RUN_TEST(cross_repo_rerun_removes_links_of_a_removed_call);
    RUN_TEST(cross_repo_writes_the_edge_of_a_handler_once_for_all_callers);
    RUN_TEST(cross_repo_grpc_unknown_package_from_the_server_side);
    RUN_TEST(cross_repo_grpc_code_goes_before_the_proto_in_targets_issue953);
    RUN_TEST(python_grpc_server_methods_handle_their_rpcs_issue953);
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
