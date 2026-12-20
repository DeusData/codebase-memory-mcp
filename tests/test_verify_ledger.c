#include "test_framework.h"
#include "test_helpers.h"
#include "foundation/mem_core.h"
#include "verify/ledger.h"
#include <sqlite3.h>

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

SUITE(verify_ledger) {
    RUN_TEST(verify_ledger_loop_policy);
    RUN_TEST(verify_ledger_replay_and_invalidate);
    RUN_TEST(verify_ledger_atomic_and_bounded);
    RUN_TEST(verify_ledger_foreign_db);
    RUN_TEST(verify_ledger_trust_and_bad_cache);
}
