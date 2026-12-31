#include "test_framework.h"
#include "test_helpers.h"
#include "foundation/mem_core.h"
#include "verify/ledger.h"
#include "verify/api.h"
#include <sqlite3.h>
#include <yyjson/yyjson.h>

#define CHECK_UPPER(body)                                             \
    "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"sample\"," \
    "\"ensures\":\"result <= d\",\"source\":\"int sample(int d) { " body " }\"}"
#define A_CLAIM(body) "{\"id\":\"a\",\"request\":" CHECK_UPPER(body) "}"
#define GOOD_CHECK CHECK_UPPER("return d;")
#define CHAIN                                                           \
    "{\"id\":\"c\",\"depends_on\":[\"b\"],\"request\":" GOOD_CHECK "}," \
    "{\"id\":\"b\",\"depends_on\":[\"a\"],\"request\":" GOOD_CHECK "},"
#define BASE "{\"run\":\"first\",\"claims\":[" CHAIN A_CLAIM("return d;") "]}"

static bool run_ledger(const char *path, const char *input, int want, const char *expected) {
    int code = -1;
    char *result = hv_ledger_run(path, input, NULL, NULL, &code);
    bool ok = code == want && result && strstr(result, expected);
    if (!ok) {
        printf("ledger exit %d: %s\n", code, result ? result : "(null)");
    }
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

TEST(verify_ledger_replay_and_invalidate) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    ASSERT(run_ledger(path, BASE, 3, "run_exists_or_write_failed"));
    ASSERT(run_ledger(
        path, "{\"run\":\"second\",\"base\":\"first\",\"claims\":[" CHAIN A_CLAIM("return d;") "]}",
        0, "\"replayed\":3"));
    ASSERT(run_ledger(
        path, "{\"run\":\"third\",\"base\":\"second\",\"claims\":[" CHAIN A_CLAIM("return 0;") "]}",
        1, "\"blocked\":2"));
    ASSERT(run_ledger(
        path,
        "{\"run\":\"lost\",\"base\":\"first\",\"claims\":[" CHAIN A_CLAIM("return d + d;") "]}", 2,
        "lost_proof"));
    ASSERT(run_ledger(
        path, "{\"run\":\"subset\",\"base\":\"first\",\"claims\":[" A_CLAIM("return d;") "]}", 2,
        "\"removed\":[\"b\",\"c\"]"));
    ASSERT(run_ledger(path,
                      "{\"run\":\"weaker\",\"base\":\"subset\",\"claims\":["
                      "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"language\":\"c\","
                      "\"symbol\":\"sample\",\"source\":\"int sample(int d) { return d; }\","
                      "\"ensures\":\"result == result\"}}]}",
                      2, "policy_drift"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

static bool selected(const char *base, const char *manifest, const char *id, int expected,
                     const char *marker) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    yyjson_mut_doc_set_root(d, o);
    yyjson_mut_obj_add_str(d, o, "action", base ? "compare" : "check");
    if (base)
        yyjson_mut_obj_add_str(d, o, "base_manifest", base);
    yyjson_mut_obj_add_str(d, o, "manifest", manifest);
    if (id)
        yyjson_mut_obj_add_str(d, o, "claim_id", id);
    char *args = yyjson_mut_write(d, 0, NULL);
    char *result = cbm_verify(NULL, NULL, args);
    char wrapped[32768];
    int n =
        snprintf(wrapped, sizeof(wrapped), "{\"structuredContent\":%s}", result ? result : "null");
    bool ok = n > 0 && (size_t)n < sizeof(wrapped) && result && strstr(result, marker) &&
              cbm_verify_exit_status(wrapped) == expected;
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    free(args);
    yyjson_mut_doc_free(d);
    return ok;
}

static bool live_pair(const char *base, const char *manifest, int expected, const char *marker) {
    return selected(base, manifest, NULL, expected, marker);
}

TEST(verify_ledger_selected_evidence) {
    const char *edited = "{\"run\":\"new\",\"claims\":[" CHAIN A_CLAIM("return 0;") "]}";
    ASSERT(selected(NULL, BASE, "a", 0, "\"certificate\":\"HV1."));
    ASSERT(selected(BASE, edited, "a", 1, "\"witness\":"));
    ASSERT(selected(BASE, edited, "b", 1, "\"detail\":{\"id\":\"b\",\"result\":{"));
    ASSERT(selected(BASE, edited, "missing", 3, "input_error"));
    ASSERT(selected(NULL, BASE, "", 3, "input_error"));
    PASS();
}

static bool live_request(const char *manifest, int expected, const char *marker) {
    return live_pair(NULL, manifest, expected, marker);
}

TEST(verify_ledger_live_compare) {
    const char *same = "{\"run\":\"new\",\"claims\":[" CHAIN A_CLAIM("return d;") "]}";
    const char *changed =
        "{\"run\":\"new\",\"overlay\":true,\"claims\":[" CHAIN A_CLAIM("return 0;") "]}";
    const char *subset = "{\"run\":\"new\",\"claims\":[" A_CLAIM("return d;") "]}";
    ASSERT(live_pair(BASE, same, 0, "\"replayed\":3"));
    ASSERT(live_pair(BASE, changed, 1, "\"change\":\"regressed\""));
    ASSERT(live_pair(BASE, changed, 1, "\"blocked\":2"));
    ASSERT(live_pair(BASE, changed, 1, "INVALIDATED_BY"));
    ASSERT(live_pair(BASE, subset, 2, "\"removed\":[\"b\",\"c\"]"));
    ASSERT(live_pair("{}", same, 3, "input_error"));
    ASSERT(live_pair(BASE, BASE, 3, "input_error"));
    ASSERT(live_pair(BASE,
                     "{\"run\":\"new\",\"base\":\"other\",\"claims\":[" A_CLAIM("return d;") "]}",
                     3, "input_error"));
    PASS();
}

TEST(verify_ledger_ephemeral) {
    const char *view =
        "{\"run\":\"view\",\"overlay\":true,\"claims\":[" CHAIN A_CLAIM("return d;") "]}";
    ASSERT(live_request(view, 0, "\"ephemeral\":true"));
    ASSERT(live_request(view, 0, "DEPENDS_ON"));
    ASSERT(
        live_request("{\"run\":\"view\",\"claims\":[" A_CLAIM("return 0;") "]}", 1, "DISPROVEN"));
    ASSERT(
        live_request("{\"run\":\"view\",\"claims\":[" A_CLAIM("return d + d;") "]}", 2, "UNKNOWN"));
    PASS();
}

TEST(verify_ledger_ephemeral_limits) {
    ASSERT(live_request("{\"export\":\"view\"}", 3, "input_error"));
    ASSERT(live_request("{\"run\":\"view\",\"base\":\"old\",\"claims\":[" A_CLAIM("return d;") "]}",
                        3, "input_error"));
    ASSERT(live_request("{\"run\":\"view\",\"claims\":[{\"id\":\"x\",\"request\":{\"action\":"
                        "\"check\",\"manifest\":\"{}\"}}]}",
                        3, "input_error"));
    ASSERT(live_request("{\"run\":\"view\",\"claims\":[{\"id\":\"x\",\"request\":{\"action\":"
                        "\"check\",\"manifest\":\"{}\"}}]}",
                        3, "invalid_manifest_or_dependency"));
    PASS();
}

TEST(verify_ledger_live_overlay) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    const char *manifest =
        "{\"run\":\"live\",\"base\":\"first\",\"overlay\":true,\"claims\":[" CHAIN A_CLAIM(
            "return 0;") "]}";
    int code;
    char *raw = hv_ledger_run(path, BASE, NULL, NULL, &code);
    bool plain = raw && !strstr(raw, "\"overlay\"") && code == 0;
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(plain);
    raw = hv_ledger_run(path, manifest, NULL, NULL, &code);
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    yyjson_val *graph = yyjson_obj_get(yyjson_doc_get_root(doc), "overlay");
    bool ok = code == 1 && yyjson_is_arr(yyjson_obj_get(graph, "nodes")) &&
              yyjson_is_arr(yyjson_obj_get(graph, "edges")) && strstr(raw, "REFUTED_BY") &&
              strstr(raw, "DEPENDS_ON") && strstr(raw, "Counterexample") &&
              !strstr(raw, "int sample");
    size_t i, n;
    yyjson_val *node;
    int goals = 0;
    yyjson_arr_foreach(yyjson_obj_get(graph, "nodes"), i, n, node) {
        if (yyjson_equals_str(yyjson_obj_get(node, "kind"), "Obligation")) {
            goals++;
            ok = ok && yyjson_is_false(yyjson_obj_get(node, "eligible"));
        }
    }
    ok = ok && goals == 3 && !yyjson_obj_get(graph, "generation");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(ok);
    ASSERT(run_ledger(path, "{\"export\":\"live\",\"overlay\":true}", 3, "error"));
    ASSERT(run_ledger(
        path, "{\"run\":\"bad\",\"overlay\":\"true\",\"claims\":[" A_CLAIM("return d;") "]}", 3,
        "error"));
    ASSERT(run_ledger(path,
                      "{\"run\":\"bad\",\"overlay\":false,\"overlay\":true,\"claims\":[" A_CLAIM(
                          "return d;") "]}",
                      3, "error"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_overlay_unknown) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    int code;
    char *raw = hv_ledger_run(
        path, "{\"run\":\"gap\",\"overlay\":true,\"claims\":[" A_CLAIM("return d + d;") "]}", NULL,
        NULL, &code);
    bool ok = code == 2 && raw && strstr(raw, "Obligation") && !strstr(raw, "PROVEN_BY") &&
              !strstr(raw, "REFUTED_BY");
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(ok);
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_export_pages) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    const char *first = "{\"export\":\"first\"}";
    ASSERT(run_ledger(path, first, 3, "error"));
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    int code;
    char *raw = hv_ledger_run(path, first, NULL, NULL, &code);
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    yyjson_val *page = yyjson_doc_get_root(doc);
    const char *cursor = yyjson_get_str(yyjson_obj_get(page, "next_cursor"));
    char next[256] = {0};
    if (cursor)
        snprintf(next, sizeof(next), "{\"export\":\"first\",\"cursor\":\"%s\"}", cursor);
    bool ok = code == 0 && cursor && yyjson_equals_str(yyjson_obj_get(page, "id"), "a") &&
              yyjson_get_uint(yyjson_obj_get(page, "total")) == 3 &&
              yyjson_get_uint(yyjson_obj_get(page, "remaining")) == 2 &&
              yyjson_is_str(yyjson_obj_get(page, "certificate")) &&
              yyjson_is_false(yyjson_obj_get(page, "verified"));
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(ok);
    ASSERT(run_ledger(path, next, 0, "\"id\":\"b\""));
    ASSERT(run_ledger(path, "{\"export\":\"first\",\"cursor\":\"1\"}", 3, "error"));
    ASSERT(run_ledger(path, "{\"export\":\"first\",\"run\":\"other\"}", 3, "error"));
    sqlite3 *db = NULL;
    ASSERT_EQ(sqlite3_open(path, &db), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "UPDATE hv_claims SET certificate='changed' WHERE id='c'", NULL,
                           NULL, NULL),
              SQLITE_OK);
    sqlite3_close(db);
    ASSERT(run_ledger(path, next, 3, "stale_cursor"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_atomic_and_bounded) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path,
                      "{\"run\":\"bad\",\"claims\":[{\"id\":\"a\",\"depends_on\":[\"a\"],"
                      "\"request\":" CHECK_UPPER("return d;") "}]}",
                      3, "error"));
    ASSERT(run_ledger(
        path, "{\"run\":\"bad\",\"claims\":[" A_CLAIM("return d;") "," A_CLAIM("return d;") "]}", 3,
        "error"));
    ASSERT(run_ledger(path,
                      "{\"run\":\"bad\",\"claims\":[{\"id\":\"x\",\"depends_on\":[\"z\"],"
                      "\"request\":" CHECK_UPPER("return d;") "}]}",
                      3, "error"));
    ASSERT(run_ledger(path,
                      "{\"run\":\"first\",\"claims\":[" A_CLAIM(
                          "return d;") ",{\"id\":\"z\",\"request\":{\"action\":\"check\"}}]}",
                      3, "error"));
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    ASSERT(run_ledger(
        path, "{\"run\":\"first\",\"run\":\"second\",\"claims\":[" A_CLAIM("return d;") "]}", 3,
        "error"));
    ASSERT(run_ledger(path,
                      "{\"run\":\"new\",\"base\":\"absent\",\"claims\":[" A_CLAIM("return d;") "]}",
                      3, "error"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_trust_and_bad_cache) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    /* Independent local facts still hold, but a second argument changes the
     * boundary. A downstream unchanged proof cannot silently pass. */
    ASSERT(run_ledger(
        path,
        "{\"run\":\"wide\",\"base\":\"first\",\"claims\":[" CHAIN
        "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"language\":\"c\","
        "\"symbol\":\"sample\",\"source\":\"int sample(int extra, int d) { return d; }\","
        "\"ensures\":\"result <= d\"}}]}",
        2, "assumption_drift"));
    /* Damage the leaf's proof. All three must take the ordinary checker path. */
    sqlite3 *db = NULL;
    ASSERT_EQ(sqlite3_open(path, &db), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db,
                           "UPDATE hv_claims SET certificate='bad' WHERE run='first' AND id='a'",
                           NULL, NULL, NULL),
              SQLITE_OK);
    ASSERT_EQ(sqlite3_changes(db), 1);
    ASSERT_EQ(sqlite3_close(db), SQLITE_OK);
    ASSERT(run_ledger(
        path, "{\"run\":\"clean\",\"base\":\"first\",\"claims\":[" CHAIN A_CLAIM("return d;") "]}",
        0, "\"replayed\":0"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_foreign_db) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "other.db");
    sqlite3 *db = NULL;
    ASSERT_EQ(sqlite3_open(path, &db), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE unrelated(a INTEGER)", NULL, NULL, NULL), SQLITE_OK);
    ASSERT_EQ(sqlite3_close(db), SQLITE_OK);
    ASSERT(run_ledger(path, BASE, 3, "ledger_unavailable_or_incompatible"));
    ASSERT_EQ(sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, NULL), SQLITE_OK);
    sqlite3_stmt *st = NULL;
    ASSERT_EQ(sqlite3_prepare_v2(db, "SELECT name FROM sqlite_master", -1, &st, NULL), SQLITE_OK);
    ASSERT_EQ(sqlite3_step(st), SQLITE_ROW);
    ASSERT_STR_EQ((const char *)sqlite3_column_text(st, 0), "unrelated");
    ASSERT_EQ(sqlite3_step(st), SQLITE_DONE);
    sqlite3_finalize(st);
    sqlite3_close(db);
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

#define LOOP_CLAIM(hint)                                                                         \
    "{\"id\":\"counter\",\"request\":{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\"," \
    "\"source\":\"int f(int x,int y){while(x<y){x+=1;}return x;}\","                             \
    "\"ensures\":\"result >= y\",\"invariant\":\"" hint "\"}}"

TEST(verify_ledger_loop_policy) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path, "{\"run\":\"base\",\"claims\":[" LOOP_CLAIM("current >= x") "]}", 0,
                      "\"proven\":1"));
    ASSERT(run_ledger(
        path, "{\"run\":\"same\",\"base\":\"base\",\"claims\":[" LOOP_CLAIM("current >= x") "]}", 0,
        "\"replayed\":1"));
    ASSERT(run_ledger(
        path, "{\"run\":\"edit\",\"base\":\"same\",\"claims\":[" LOOP_CLAIM("current <= y") "]}", 2,
        "policy_drift"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

static bool graph_run(cbm_store_t *s, const char *path, const char *run, const char *from,
                      int expected, const char *marker) {
    char input[1024];
    snprintf(input, sizeof(input),
             "{%s,\"claims\":[{\"id\":\"g\",\"request\":{\"action\":\"check\","
             "\"rule\":\"no_path\",\"edge_type\":\"CALLS\",\"scope\":\"{\\\"from\\\":[\\\"%s\\\"],"
             "\\\"to\\\":[\\\"T\\\"]}\"}}]}",
             run, from);
    int status;
    char *result = hv_ledger_run(path, input, s, "p", &status);
    bool ok = status == expected && result && strstr(result, marker);
    if (ok && strstr(run, "\"overlay\"")) {
        yyjson_doc *doc = yyjson_read(result, strlen(result), 0);
        yyjson_val *root = yyjson_doc_get_root(doc);
        yyjson_val *graph = yyjson_obj_get(root, "overlay");
        const char *gen = yyjson_get_str(yyjson_obj_get(root, "generation"));
        ok = gen && yyjson_equals_str(yyjson_obj_get(graph, "generation"), gen) &&
             yyjson_equals_str(yyjson_obj_get(graph, "project"), "p");
        yyjson_doc_free(doc);
    }
    if (!ok)
        printf("ledger exit %d: %s\n", status, result ? result : "(null)");
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

TEST(verify_ledger_graph_policy) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "graph.db");
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    const char *names[] = {"A", "B", "T"};
    int64_t ids[3];
    for (int i = 0; i < 3; i++) {
        cbm_node_t n = {
            .project = "p", .name = names[i], .qualified_name = names[i], .label = "Function"};
        ids[i] = cbm_store_upsert_node(s, &n);
        ASSERT(ids[i] > 0);
    }
    cbm_edge_t edge = {.project = "p", .source_id = ids[0], .target_id = ids[1], .type = "CALLS"};
    ASSERT(cbm_store_insert_edge(s, &edge) > 0);
    ASSERT(graph_run(s, path, "\"run\":\"base\"", "A", 0, "\"proven\":1"));
    ASSERT(graph_run(s, path, "\"run\":\"same\",\"base\":\"base\"", "A", 0, "\"replayed\":1"));
    ASSERT(graph_run(s, path, "\"run\":\"edit\",\"base\":\"same\"", "B", 2, "policy_drift"));
    ASSERT(graph_run(s, path, "\"run\":\"projection\",\"base\":\"base\",\"overlay\":true", "A", 0,
                     "\"replayed\":1"));
    cbm_store_close(s);
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

/* Raw proof counts include valid local proofs held back by dependencies or
 * drift. The legacy proven count remains the number eligible for the gate. */
typedef struct {
    int requested, proven, refuted, unknown, eligible, blocked, attempts, successes;
    int invalidations, policy_drift, assumption_drift, removed;
} score_expect;

static bool counted(yyjson_val *obj, const char *key, int expected) {
    yyjson_val *field = yyjson_obj_get(obj, key);
    return yyjson_is_int(field) && yyjson_get_sint(field) == expected;
}

/* An edge edit can change the truth of an absence claim even when the
 * manifest is byte-identical. Compare a warm replay with a fresh check. */
static yyjson_doc *graph_batch(cbm_store_t *store, const char *path, const char *run, int want) {
    char input[2048];
    snprintf(input, sizeof(input),
             "{%s,\"claims\":[" CHAIN
             "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"rule\":\"no_path\","
             "\"edge_type\":\"CALLS\",\"from\":\"A\",\"to\":\"T\"}},"
             "{\"id\":\"d\",\"request\":" GOOD_CHECK "}]}",
             run);
    int status = -1;
    char *result = hv_ledger_run(path, input, store, "p", &status);
    yyjson_doc *doc = result && status == want ? yyjson_read(result, strlen(result), 0) : NULL;
    if (!doc)
        printf("graph batch exit %d: %s\n", status, result ? result : "(null)");
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return doc;
}

static bool same_claims(yyjson_val *warm, yyjson_val *fresh) {
    yyjson_val *rows = yyjson_obj_get(warm, "claims");
    yyjson_val *other = yyjson_obj_get(fresh, "claims");
    if (yyjson_arr_size(rows) != 4 || yyjson_arr_size(other) != 4)
        return false;
    const char *keys[] = {"id", "verdict", "status", "eligible", "binding"};
    for (size_t i = 0; i < 4; i++) {
        yyjson_val *a = yyjson_arr_get(rows, i);
        yyjson_val *b = yyjson_arr_get(other, i);
        for (size_t k = 0; k < sizeof(keys) / sizeof(*keys); k++) {
            if (!yyjson_equals(yyjson_obj_get(a, keys[k]), yyjson_obj_get(b, keys[k])))
                return false;
        }
    }
    return true;
}

static cbm_store_t *revision_graph(const char *project, bool reverse, char *out, size_t cap) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_node_t n = {.project = project, .label = "Function", .name = "A"};
    char qn[32];
    snprintf(qn, sizeof(qn), "%s.A", project);
    n.qualified_name = qn;
    if (!s || cbm_store_upsert_project(s, project, ".") != CBM_STORE_OK)
        goto error;
    int64_t a = cbm_store_upsert_node(s, &n);
    n.name = "T";
    snprintf(qn, sizeof(qn), "%s.T", project);
    int64_t t = cbm_store_upsert_node(s, &n);
    cbm_edge_t edge = {.project = project,
                       .type = "CALLS",
                       .source_id = reverse ? t : a,
                       .target_id = reverse ? a : t};
    char generation[64];
    if (a <= 0 || t <= 0 || cbm_store_insert_edge(s, &edge) <= 0 ||
        cbm_store_generation_advance(s) != CBM_STORE_OK ||
        cbm_store_generation(s, generation, sizeof(generation)) != CBM_STORE_OK)
        goto error;
    snprintf(out, cap,
             "{\"run\":\"%s\",\"claims\":[{\"id\":\"boundary\",\"request\":{"
             "\"action\":\"check\",\"rule\":\"no_path\",\"edge_type\":\"CALLS\","
             "\"from\":\"%s.A\",\"to\":\"%s.T\",\"expected_generation\":\"%s\"}}]}",
             project, project, project, generation);
    return s;
error:
    if (s)
        cbm_store_close(s);
    return NULL;
}

/* An eligible graph proof must show the recorded gaps of its index in every
 * row, including rows served from a shared projection. */
TEST(verify_ledger_rows_show_limits) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t ids[2];
    const char *names[] = {"A", "B"};
    for (int i = 0; i < 2; i++) {
        cbm_node_t n = {
            .project = "p", .name = names[i], .qualified_name = names[i], .label = "Function"};
        ids[i] = cbm_store_upsert_node(s, &n);
        ASSERT(ids[i] > 0);
    }
    cbm_edge_t edge = {.project = "p", .source_id = ids[0], .target_id = ids[1], .type = "CALLS"};
    ASSERT(cbm_store_insert_edge(s, &edge) > 0);
#define NO_PATH(id)                                                                 \
    "{\"id\":\"" id "\",\"request\":{\"action\":\"check\",\"edge_type\":\"CALLS\"," \
    "\"rule\":\"no_path\",\"from\":\"B\",\"to\":\"A\"}}"
    const char *manifest = "{\"run\":\"gaps\",\"claims\":[" NO_PATH("one") "," NO_PATH("two") "]}";
#undef NO_PATH
    const char *error = NULL;
    char *raw = hv_live_batch(s, "p", manifest, NULL, NULL, &error);
    ASSERT(raw && strstr(raw, "\"recording_status\":\"unavailable\""));
    cbm_free(CBM_MEM_CLASS_OTHER, raw);

    ASSERT_EQ(cbm_store_upsert_file_hash(s, "p", "broken.py", "x", 0, 1), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, "p", "calls.py", "x", 0, 1), CBM_STORE_OK);
    cbm_coverage_row_t rows[] = {
        {.rel_path = "broken.py", .kind = "parse_partial", .detail = "2-4"},
        {.rel_path = "calls.py", .kind = "unresolved_calls", .detail = "[]"}};
    cbm_coverage_meta_t meta = {.project = "p",
                                .generation = "g",
                                .index_mode = "full",
                                .recorded_at = "g",
                                .recording_status = "complete",
                                .hash_records_complete = true,
                                .unresolved_calls_complete = true,
                                .coverage_version = CBM_UNRESOLVED_CALL_COVERAGE_VERSION};
    ASSERT_EQ(cbm_store_coverage_replace_ex(s, "p", rows, 2, &meta), CBM_STORE_OK);
    raw = hv_live_batch(s, "p", manifest, NULL, NULL, &error);
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    yyjson_val *claims = yyjson_obj_get(yyjson_doc_get_root(doc), "claims");
    ASSERT_EQ(yyjson_arr_size(claims), 2);
    size_t i, count;
    yyjson_val *row;
    yyjson_arr_foreach(claims, i, count, row) {
        ASSERT(yyjson_equals_str(yyjson_obj_get(row, "verdict"), "PROVEN"));
        ASSERT(yyjson_equals_str(yyjson_obj_get(row, "subject"), "graph"));
        const char *scope = yyjson_get_str(yyjson_obj_get(row, "scope"));
        ASSERT(scope && strstr(scope, "source completeness unknown"));
        yyjson_val *coverage = yyjson_obj_get(row, "coverage");
        ASSERT(yyjson_equals_str(yyjson_obj_get(coverage, "recording_status"), "complete"));
        ASSERT(yyjson_get_bool(yyjson_obj_get(coverage, "unresolved_calls_complete")));
        yyjson_val *gaps = yyjson_obj_get(coverage, "files_with_gaps");
        ASSERT_EQ(yyjson_get_int(yyjson_obj_get(gaps, "parse_partial")), 1);
        ASSERT_EQ(yyjson_get_int(yyjson_obj_get(gaps, "unresolved_calls")), 1);
    }
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    cbm_store_close(s);
    ASSERT(selected(NULL, BASE, NULL, 0, "\"assumption\":\"C11"));
    PASS();
}

TEST(verify_ledger_revision_comparison) {
    char base[512], candidate[512];
    cbm_store_t *before = revision_graph("previous", true, base, sizeof(base));
    cbm_store_t *after = revision_graph("candidate", false, candidate, sizeof(candidate));
    ASSERT_NOT_NULL(before);
    ASSERT_NOT_NULL(after);
    int code = -1;
    char *result =
        hv_compare_revisions(before, "previous", base, after, "candidate", candidate, &code);
    bool regression = result && code == 1 && strstr(result, "\"change\":\"regressed\"") &&
                      strstr(result, "\"base_generation\"") &&
                      strstr(result, "\"base_project\":\"previous\"") &&
                      strstr(result, "\"replayed\":false");
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    result = hv_compare_revisions(after, "candidate", candidate, before, "previous", base, &code);
    bool recovery = result && code == 0 && strstr(result, "\"change\":\"recovered\"");
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    ASSERT_EQ(cbm_store_generation_advance(before), CBM_STORE_OK);
    result = hv_compare_revisions(before, "previous", base, after, "candidate", candidate, &code);
    bool stale = !result && code == 3;
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    cbm_store_close(before);
    cbm_store_close(after);
    ASSERT(regression);
    ASSERT(recovery);
    ASSERT(stale);
    PASS();
}

TEST(verify_ledger_projection_isolation) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    cbm_node_t n = {.project = "p", .label = "Function"};
    const char *names[] = {"A", "B", "T"};
    int64_t ids[3];
    for (int i = 0; i < 3; i++) {
        n.name = n.qualified_name = names[i];
        ids[i] = cbm_store_upsert_node(s, &n);
        ASSERT(ids[i] > 0);
    }
    cbm_edge_t edge = {.project = "p", .source_id = ids[0], .target_id = ids[1], .type = "CALLS"};
    ASSERT(cbm_store_insert_edge(s, &edge) > 0);
    edge.target_id = ids[2];
    ASSERT(cbm_store_insert_edge(s, &edge) > 0);
    edge.type = "USAGE";
    ASSERT(cbm_store_insert_edge(s, &edge) > 0);
    const char *input = "{\"run\":\"isolation\",\"claims\":["
                        "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"rule\":\"no_path\","
                        "\"edge_type\":\"CALLS\","
                        "\"scope\":\"{\\\"from\\\":[\\\"T\\\"],\\\"to\\\":[\\\"A\\\"],"
                        "\\\"exclude\\\":[\\\"B\\\"]}\"}},"
                        "{\"id\":\"b\",\"request\":{\"action\":\"check\",\"rule\":\"no_path\","
                        "\"edge_type\":\"CALLS\",\"from\":\"A\",\"to\":\"B\"}},"
                        "{\"id\":\"c\",\"request\":{\"action\":\"check\",\"rule\":\"no_path\","
                        "\"edge_type\":\"CALLS\",\"from\":\"T\",\"to\":\"A\"}},"
                        "{\"id\":\"d\",\"request\":{\"action\":\"check\",\"rule\":\"no_path\","
                        "\"edge_type\":\"USAGE\",\"from\":\"A\",\"to\":\"B\"}}]}";
    const char *error = NULL;
    char *result = hv_live_batch(s, "p", input, NULL, NULL, &error);
    ASSERT_NOT_NULL(result);
    yyjson_doc *doc = yyjson_read(result, strlen(result), 0);
    yyjson_val *score = yyjson_obj_get(yyjson_doc_get_root(doc), "scorecard");
    bool valid = counted(score, "proven", 3) && counted(score, "refuted", 1);
    bool shared = counted(score, "projection_loads", 2) && counted(score, "projection_reuses", 2);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    cbm_store_close(s);
    ASSERT(valid);
    ASSERT(shared);
    PASS();
}

TEST(verify_ledger_graph_edit_matches_clean_run) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "graph-edit.db");
    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_NOT_NULL(store);
    ASSERT_EQ(cbm_store_upsert_project(store, "p", "."), CBM_STORE_OK);
    cbm_node_t n = {.project = "p", .name = "A", .qualified_name = "A", .label = "Function"};
    int64_t a = cbm_store_upsert_node(store, &n);
    n.name = n.qualified_name = "T";
    int64_t t = cbm_store_upsert_node(store, &n);
    ASSERT(a > 0 && t > 0);
    cbm_edge_t reverse = {.project = "p", .source_id = t, .target_id = a, .type = "CALLS"};
    ASSERT(cbm_store_insert_edge(store, &reverse) > 0);
    yyjson_doc *base = graph_batch(store, path, "\"run\":\"base\"", 0);
    ASSERT_NOT_NULL(base);
    yyjson_doc *same = graph_batch(store, path, "\"run\":\"same\",\"base\":\"base\"", 0);
    ASSERT_NOT_NULL(same);
    ASSERT(counted(yyjson_doc_get_root(same), "replayed", 4));
    cbm_edge_t edge = {.project = "p", .source_id = a, .target_id = t, .type = "CALLS"};
    ASSERT(cbm_store_insert_edge(store, &edge) > 0);
    yyjson_doc *warm = graph_batch(store, path, "\"run\":\"edit\",\"base\":\"same\"", 1);
    yyjson_doc *fresh = graph_batch(store, path, "\"run\":\"fresh\"", 1);
    yyjson_val *root = yyjson_doc_get_root(warm);
    yyjson_val *score = yyjson_obj_get(root, "scorecard");
    yyjson_val *changes = yyjson_obj_get(score, "changes");
    bool matches = same_claims(root, yyjson_doc_get_root(fresh)) &&
                   counted(score, "dependency_invalidations", 2) &&
                   counted(score, "replay_successes", 1) && counted(score, "eligible", 1);
    bool breakdown = counted(changes, "regressed", 1) &&
                     counted(changes, "dependency_blocked", 2) &&
                     counted(changes, "preserved", 1) && yyjson_obj_size(changes) == 3;
    yyjson_doc_free(fresh);
    yyjson_doc_free(warm);
    yyjson_doc_free(same);
    yyjson_doc_free(base);
    cbm_store_close(store);
    ASSERT_EQ(th_rmtree(dir), 0);
    ASSERT(matches);
    ASSERT(breakdown);
    PASS();
}

static int persisted_bytes(const char *path, const char *run) {
    sqlite3 *db = NULL;
    sqlite3_stmt *st = NULL;
    const char *sql = "SELECT coalesce(sum(length(cast(certificate AS blob))),0) "
                      "FROM hv_claims WHERE run=?";
    int result = -1;
    if (sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(db, sql, -1, &st, NULL) == SQLITE_OK &&
        sqlite3_bind_text(st, 1, run, -1, SQLITE_TRANSIENT) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW)
        result = sqlite3_column_int(st, 0);
    sqlite3_finalize(st);
    sqlite3_close(db);
    return result;
}

static bool scored(const char *path, const char *input, int want, score_expect e) {
    int code = -1;
    char *result = hv_ledger_run(path, input, NULL, NULL, &code);
    yyjson_doc *doc = result ? yyjson_read(result, strlen(result), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *s = yyjson_obj_get(root, "scorecard");
    yyjson_val *statuses = yyjson_obj_get(s, "statuses");
    yyjson_val *unknown = yyjson_obj_get(s, "unknown_by_status");
    yyjson_val *subjects = yyjson_obj_get(s, "subjects");
    int current = e.proven + e.refuted;
    int bytes = persisted_bytes(path, yyjson_get_str(yyjson_obj_get(root, "run")));
    bool ok = code == want && counted(root, "exit_code", want) &&
              counted(root, "proven", e.eligible) && counted(root, "blocked", e.blocked) &&
              counted(root, "replayed", e.successes) && counted(s, "requested", e.requested) &&
              counted(s, "proven", e.proven) && counted(s, "refuted", e.refuted) &&
              counted(s, "unknown", e.unknown) && counted(s, "eligible", e.eligible) &&
              counted(s, "ineligible", e.requested - e.eligible) &&
              counted(s, "blocked", e.blocked) && counted(s, "replay_attempts", e.attempts) &&
              counted(s, "replay_successes", e.successes) &&
              counted(s, "dependency_invalidations", e.invalidations) &&
              counted(s, "policy_drift", e.policy_drift) &&
              counted(s, "assumption_drift", e.assumption_drift) &&
              counted(s, "removed", e.removed) && counted(s, "evidence_bytes", bytes) &&
              (current ? bytes > 0 : bytes == 0) && counted(s, "unreported_subjects", e.unknown) &&
              yyjson_is_obj(statuses) && yyjson_is_obj(subjects) && yyjson_is_obj(unknown) &&
              yyjson_obj_size(unknown) == (size_t)(e.unknown != 0) &&
              (!current ||
               (counted(statuses, "current", current) && counted(subjects, "source", current))) &&
              (!e.unknown || (counted(statuses, "unsupported", e.unknown) &&
                              counted(unknown, "unsupported", e.unknown)));
    if (!ok)
        printf("scorecard exit %d: %s\n", code, result ? result : "(null)");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

#define NEXT_RUN(name, body) \
    "{\"run\":\"" name "\",\"base\":\"first\",\"claims\":[" CHAIN A_CLAIM(body) "]}"

TEST(verify_ledger_scorecard_cold_warm_and_mutations) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    const score_expect clean = {.requested = 3, .proven = 3, .eligible = 3};
    ASSERT(scored(path, BASE, 0, clean));
    score_expect warm = clean;
    warm.attempts = warm.successes = 3;
    ASSERT(scored(path, NEXT_RUN("warm", "return d;"), 0, warm));
    score_expect changed = {
        .requested = 3, .proven = 2, .refuted = 1, .attempts = 1, .invalidations = 2, .blocked = 2};
    ASSERT(scored(path, NEXT_RUN("refuted", "return 0;"), 1, changed));
    changed.refuted = 0;
    changed.unknown = 1;
    ASSERT(scored(path, NEXT_RUN("lost", "return sample(d);"), 2, changed));
    score_expect subset = {
        .requested = 1, .proven = 1, .eligible = 1, .attempts = 1, .successes = 1, .removed = 2};
    ASSERT(scored(path,
                  "{\"run\":\"subset\",\"base\":\"first\",\"claims\":[" A_CLAIM("return d;") "]}",
                  2, subset));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

/* A diamond and one independent claim. Reordering both the rows and
 * the two incoming edges must preserve the baseline's policy identity. */
TEST(verify_ledger_scheduler_blockers) {
    const char *input = "{\"run\":\"order\",\"claims\":[" CHAIN A_CLAIM("return 0;") "]}";
    const char *error = NULL;
    char *result = hv_live_batch(NULL, NULL, input, NULL, NULL, &error);
    yyjson_doc *doc = result ? yyjson_read(result, strlen(result), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *rows = yyjson_obj_get(root, "claims");
    yyjson_val *score = yyjson_obj_get(root, "scorecard");
    bool links = counted(score, "dependency_visits", 2) && counted(score, "dependency_depth", 2);
    bool blockers = !yyjson_obj_get(yyjson_arr_get(rows, 0), "blocked_by") &&
                    yyjson_equals_str(yyjson_obj_get(yyjson_arr_get(rows, 1), "blocked_by"), "a") &&
                    yyjson_equals_str(yyjson_obj_get(yyjson_arr_get(rows, 2), "blocked_by"), "b") &&
                    yyjson_equals_str(yyjson_obj_get(yyjson_arr_get(rows, 2), "root_blocker"), "a");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    ASSERT(links);
    ASSERT(blockers);
    PASS();
}

TEST(verify_ledger_commit_contention) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    /* Hold a real SQLite read lock through publication. The writer can begin and
     * evaluate all claims but cannot obtain the exclusive lock for COMMIT. */
    sqlite3 *reader = NULL;
    ASSERT_EQ(sqlite3_open_v2(path, &reader, SQLITE_OPEN_READONLY, NULL), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(reader, "BEGIN;SELECT * FROM hv_runs", NULL, NULL, NULL), SQLITE_OK);
    const char *input = NEXT_RUN("interrupted", "return d;");
    bool refused = run_ledger(path, input, 3, "publication_failed");
    ASSERT_EQ(sqlite3_close(reader), SQLITE_OK);
    ASSERT(refused);
    ASSERT(run_ledger(path, input, 0, "\"replayed\":3"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_shared_provider) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    const char *left = "{\"id\":\"b\",\"depends_on\":[\"a\"],\"request\":" GOOD_CHECK "}";
    const char *right = "{\"id\":\"c\",\"depends_on\":[\"a\"],\"request\":" GOOD_CHECK "}";
    const char *other = "{\"id\":\"e\",\"request\":" GOOD_CHECK "}";
    char input[2048];
    snprintf(input, sizeof(input),
             "{\"run\":\"base\",\"claims\":[" A_CLAIM(
                 "return d;") ",%s,%s,"
                              "{\"id\":\"d\",\"depends_on\":[\"b\",\"c\"],\"request\":" GOOD_CHECK
                              "},%s]}",
             left, right, other);
    score_expect clean = {.requested = 5, .proven = 5, .eligible = 5};
    ASSERT(scored(path, input, 0, clean));
    const char *ordered =
        "{\"run\":\"%s\",\"base\":\"base\",\"claims\":[%s,"
        "{\"id\":\"d\",\"depends_on\":[\"c\",\"b\"],\"request\":" GOOD_CHECK "},%s,%s,%s]}";
    snprintf(input, sizeof(input), ordered, "warm", other, right, left, A_CLAIM("return d;"));
    clean.attempts = clean.successes = 5;
    ASSERT(scored(path, input, 0, clean));
    snprintf(input, sizeof(input), ordered, "edit", other, right, left, A_CLAIM("return 0;"));
    score_expect changed = {.requested = 5,
                            .proven = 4,
                            .refuted = 1,
                            .eligible = 1,
                            .blocked = 3,
                            .attempts = 2,
                            .successes = 1,
                            .invalidations = 3};
    ASSERT(scored(path, input, 1, changed));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_ledger_scorecard_drift_and_missing_cache) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "ledger.db");
    ASSERT(run_ledger(path, BASE, 0, "\"proven\":3"));
    score_expect drift = {
        .requested = 3, .proven = 3, .blocked = 2, .invalidations = 2, .policy_drift = 1};
    ASSERT(scored(path,
                  "{\"run\":\"policy\",\"base\":\"first\",\"claims\":[" CHAIN
                  "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"language\":\"c\","
                  "\"symbol\":\"sample\",\"source\":\"int sample(int d) { return d; }\","
                  "\"ensures\":\"result == d\"}}]}",
                  2, drift));
    drift.policy_drift = 0;
    drift.assumption_drift = 1;
    drift.attempts = 1;
    ASSERT(scored(path,
                  "{\"run\":\"trust\",\"base\":\"first\",\"claims\":[" CHAIN
                  "{\"id\":\"a\",\"request\":{\"action\":\"check\",\"language\":\"c\","
                  "\"symbol\":\"sample\",\"source\":\"int sample(int extra, int d) { return d; }\","
                  "\"ensures\":\"result <= d\"}}]}",
                  2, drift));
    sqlite3 *db = NULL;
    ASSERT_EQ(sqlite3_open(path, &db), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db,
                           "UPDATE hv_claims SET certificate='bad' WHERE run='first' AND id='a'",
                           NULL, NULL, NULL),
              SQLITE_OK);
    ASSERT_EQ(sqlite3_changes(db), 1);
    ASSERT_EQ(sqlite3_close(db), SQLITE_OK);
    score_expect fresh = {
        .requested = 3, .proven = 3, .eligible = 3, .invalidations = 2, .attempts = 1};
    ASSERT(scored(path, NEXT_RUN("invalid", "return d;"), 0, fresh));
    ASSERT_EQ(sqlite3_open(path, &db), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "UPDATE hv_claims SET certificate=NULL WHERE run='first' AND id='a'",
                           NULL, NULL, NULL),
              SQLITE_OK);
    ASSERT_EQ(sqlite3_changes(db), 1);
    ASSERT_EQ(sqlite3_close(db), SQLITE_OK);
    fresh.attempts = 0;
    ASSERT(scored(path, NEXT_RUN("missing", "return d;"), 0, fresh));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

SUITE(verify_ledger) {
    RUN_TEST(verify_ledger_scheduler_blockers);
    RUN_TEST(verify_ledger_commit_contention);
    RUN_TEST(verify_ledger_revision_comparison);
    RUN_TEST(verify_ledger_projection_isolation);
    RUN_TEST(verify_ledger_graph_edit_matches_clean_run);
    RUN_TEST(verify_ledger_scorecard_cold_warm_and_mutations);
    RUN_TEST(verify_ledger_scorecard_drift_and_missing_cache);
    RUN_TEST(verify_ledger_graph_policy);
    RUN_TEST(verify_ledger_loop_policy);
    RUN_TEST(verify_ledger_shared_provider);
    RUN_TEST(verify_ledger_replay_and_invalidate);
    RUN_TEST(verify_ledger_selected_evidence);
    RUN_TEST(verify_ledger_live_compare);
    RUN_TEST(verify_ledger_ephemeral);
    RUN_TEST(verify_ledger_ephemeral_limits);
    RUN_TEST(verify_ledger_live_overlay);
    RUN_TEST(verify_ledger_overlay_unknown);
    RUN_TEST(verify_ledger_rows_show_limits);
    RUN_TEST(verify_ledger_export_pages);
    RUN_TEST(verify_ledger_atomic_and_bounded);
    RUN_TEST(verify_ledger_foreign_db);
    RUN_TEST(verify_ledger_trust_and_bad_cache);
}
