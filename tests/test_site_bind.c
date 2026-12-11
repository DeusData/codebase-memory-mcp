/*
 * test_site_bind.c -- the site hook of the shared cross-file layer
 * (src/pipeline/site_bind.h).
 *
 * A file of a language without a row is inactive: every call and usage site
 * of it gets NO_ANSWER (main's name chain decides, unchanged) and the end
 * step draws no edge. Go has an engine and never gets a row of this layer,
 * so these hold as rows for other languages arrive.
 *
 * Protobuf has a row: a type reference names the definition the scope facts
 * prove it names (protoc's scope walk over the file's imports), on both
 * resolver routes and incrementally as in a full index. The expected targets
 * were decided by protoc 3.21.12 (descriptor set of the fixture, see
 * resolver-evidence/.../shared/scope.md, A3b).
 *
 * Dart calls: a bare call to a method its own class-like declaration
 * declares is proven to that method (`import_scope`); every fact the answer
 * reads withholds it when broken, on real input where one reaches it and on
 * hand-made records where none does.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "test_routes.h"
#include "../src/pipeline/site_bind.h"
#include "../src/graph_buffer/graph_buffer.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "sqlite3.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

TEST(site_bind_language_without_row_answers_nothing) {
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp/p");
    ASSERT_NOT_NULL(gb);
    int64_t caller = cbm_gbuf_upsert_node(gb, "Function", "f", "p.a.f", "a.go", 1, 3, "{}");
    int64_t callee = cbm_gbuf_upsert_node(gb, "Function", "g", "p.b.g", "b.go", 1, 3, "{}");
    ASSERT_GT(caller, 0);
    ASSERT_GT(callee, 0);
    const cbm_gbuf_node_t *source = cbm_gbuf_find_by_qn(gb, "p.a.f");
    ASSERT_NOT_NULL(source);

    CBMCall calls[1];
    memset(calls, 0, sizeof(calls));
    calls[0].callee_name = "g";
    calls[0].enclosing_func_qn = "p.a.f";
    CBMUsage usages[1];
    memset(usages, 0, sizeof(usages));
    usages[0].ref_name = "g";
    usages[0].enclosing_func_qn = "p.a.f";
    CBMFileResult result;
    memset(&result, 0, sizeof(result));
    result.calls.items = calls;
    result.calls.count = 1;
    result.usages.items = usages;
    result.usages.count = 1;

    cbm_site_memo_t *memo = NULL;
    cbm_site_file_t sf;
    cbm_pipeline_site_bind_begin(&sf, NULL, gb, "a.go", CBM_LANG_GO, &result, &memo, NULL);
    ASSERT_FALSE(sf.active);

    cbm_site_answer_t at_call = cbm_pipeline_site_bind_call(&sf, &calls[0], source);
    ASSERT_EQ(at_call.verdict, CBM_SITE_NO_ANSWER);
    ASSERT_NULL(at_call.res.qualified_name);
    ASSERT_NULL(at_call.target);

    cbm_site_answer_t at_usage = cbm_pipeline_site_bind_usage(&sf, &usages[0], source);
    ASSERT_EQ(at_usage.verdict, CBM_SITE_NO_ANSWER);
    ASSERT_NULL(at_usage.res.qualified_name);
    ASSERT_NULL(at_usage.target);

    int edges_before = cbm_gbuf_edge_count(gb);
    cbm_pipeline_site_bind_end(&sf, gb);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), edges_before);
    ASSERT_NULL(memo); /* nothing was looked up */

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Indexing helpers ────────────────────────────────────────────────── */

/* Index `repo` into `db` (a second call on the same database takes the
 * incremental route) with `workers` workers (0: leave CBM_WORKERS as it is);
 * `marks` (test seam, NULL-terminated name/target-suffix/verdict triples)
 * are set once the project name is known. */
typedef struct {
    const char *name;
    const char *rel;    /* the target's file */
    const char *symbol; /* the target's name in it */
    cbm_site_verdict_t verdict;
} sb_mark_t;

static int sb_index(const char *repo, const char *db, int workers, const sb_mark_t *marks) {
    const char *saved = getenv("CBM_WORKERS");
    char *saved_copy = saved ? strdup(saved) : NULL;
    if (workers > 0) {
        char w[8];
        snprintf(w, sizeof(w), "%d", workers);
        cbm_setenv("CBM_WORKERS", w, 1);
    }
    int rc = -1;
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (p) {
        for (int i = 0; marks && marks[i].name; i++) {
            char *qn = cbm_pipeline_fqn_compute(cbm_pipeline_project_name(p), marks[i].rel,
                                                marks[i].symbol);
            cbm_pipeline_site_bind_test_mark(marks[i].name, qn, marks[i].verdict);
            free(qn);
        }
        rc = cbm_pipeline_run(p);
        cbm_pipeline_site_bind_test_mark(NULL, NULL, CBM_SITE_NO_ANSWER);
        cbm_pipeline_free(p);
    }
    if (saved_copy) {
        cbm_setenv("CBM_WORKERS", saved_copy, 1);
        free(saved_copy);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    return rc;
}

static void sb_unlink_db(const char *db) {
    char side[600];
    unlink(db);
    snprintf(side, sizeof(side), "%s-wal", db);
    unlink(side);
    snprintf(side, sizeof(side), "%s-shm", db);
    unlink(side);
}

/* The edges of the given types as "type source -> target [strategy]" lines,
 * sorted: what two indexes of one tree must agree on (D1: property text left
 * out). The caller frees it; NULL when the database cannot be read. */
static char *sb_state(const char *db) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return NULL;
    }
    size_t cap = 4096;
    size_t len = 0;
    char *buf = malloc(cap);
    buf[0] = '\0';
    sqlite3_stmt *st = NULL;
    const char *sql =
        "SELECT e.type || ' ' || s.qualified_name || ' -> ' || t.qualified_name || ' [' || "
        "coalesce(json_extract(e.properties, '$.strategy'), '') || ']' FROM edges e "
        "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
        "WHERE e.type IN ('USAGE', 'IMPORTS', 'CALLS', 'HTTP_CALLS', 'ASYNC_CALLS', "
        "'CALL_REFERENCE', 'SPAWNS') ORDER BY 1";
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char *line = (const char *)sqlite3_column_text(st, 0);
            size_t l = strlen(line);
            if (len + l + 2 > cap) {
                cap = (len + l + 2) * 2;
                buf = realloc(buf, cap);
            }
            memcpy(buf + len, line, l);
            len += l;
            buf[len++] = '\n';
            buf[len] = '\0';
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return buf;
}

/* The strategy of the `type` edge from the node whose QN ends in `.<src>`
 * to the node whose QN ends in `.<tgt>` ("" when it has none) into out;
 * returns how many such edges there are. */
static int sb_edge(const char *db, const char *type, const char *src, const char *tgt, char *out,
                   size_t cap) {
    out[0] = '\0';
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = 0;
    const char *sql = "SELECT coalesce(json_extract(e.properties, '$.strategy'), '') FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = ?1 AND s.qualified_name LIKE '%.' || ?2 "
                      "AND t.qualified_name LIKE '%.' || ?3";
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 2, src, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 3, tgt, -1, SQLITE_TRANSIENT);
        while (sqlite3_step(st) == SQLITE_ROW) {
            n++;
            snprintf(out, cap, "%s", (const char *)sqlite3_column_text(st, 0));
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* One edge with this strategy ("*": any; want NULL: no such edge at all). */
static int sb_expect(const char *db, const char *venue, const char *type, const char *src,
                     const char *tgt, const char *want) {
    char got[64];
    int n = sb_edge(db, type, src, tgt, got, sizeof(got));
    if (!want && n == 0) {
        return 1;
    }
    if (want && n == 1 && (strcmp(want, "*") == 0 || strcmp(got, want) == 0)) {
        return 1;
    }
    printf("\n  [%s] %s %s -> %s: want %s%s%s, have %d edge(s), strategy '%s'\n", venue, type, src,
           tgt, want ? "one edge, strategy '" : "no edge", want ? want : "", want ? "'" : "", n,
           got);
    return 0;
}

/* ── The Protobuf fixture ────────────────────────────────────────────── */

static const char *const SB_PROTO[][2] = {
    {"x/common.proto", "syntax = \"proto3\";\npackage common;\n\n"
                       "message Status { int32 code = 1; }\nmessage Only { int32 v = 1; }\n"},
    {"y/twin.proto", "syntax = \"proto3\";\npackage y;\n\nmessage Status { string y = 1; }\n"},
    {"x/shared.proto",
     "syntax = \"proto3\";\npackage shared;\n\nimport public \"x/common.proto\";\n\n"
     "message Shared { int32 s = 1; }\n"},
    /* two imported Status messages: the qualifier decides (protoc: y.Status,
     * common.Status, common.Only); main's name chain gives both the same */
    {"u/user.proto", "syntax = \"proto3\";\npackage u;\n\nimport \"x/common.proto\";\n"
                     "import \"y/twin.proto\";\n\nmessage User {\n  y.Status st = 1;\n"
                     "  common.Status cs = 2;\n  common.Only only = 3;\n}\n"},
    /* common.Status through shared's `import public` */
    {"u/via.proto", "syntax = \"proto3\";\npackage u;\n\nimport \"x/shared.proto\";\n\n"
                    "message Via {\n  common.Status st = 1;\n  shared.Shared sh = 2;\n}\n"},
    /* nested messages; rpc request and response */
    {"n/nested.proto", "syntax = \"proto3\";\npackage n.m;\n\nmessage L1 {\n  message L2 {\n"
                       "    message L3 { int32 v = 1; }\n  }\n  L2.L3 deep = 1;\n}\n\n"
                       "service S { rpc Get(L1) returns (L1.L2.L3); }\n"},
    /* an import outside the repository: one candidate, not proven (main's
     * chain names the same target: nothing added) */
    {"p/outside.proto",
     "syntax = \"proto3\";\npackage p;\n\nimport \"google/protobuf/empty.proto\";\n"
     "import \"y/twin.proto\";\n\nmessage Outside {\n  y.Status st = 1;\n"
     "  google.protobuf.Empty e = 2;\n}\n"},
    /* the same, with common imported too: main's chain names common.Status,
     * the possible answer y.Status; main's edge stays alone */
    {"p/outside2.proto", "syntax = \"proto3\";\npackage p;\n\n"
                         "import \"google/protobuf/empty.proto\";\nimport \"x/common.proto\";\n"
                         "import \"y/twin.proto\";\n\nmessage Outside2 {\n  y.Status st = 1;\n"
                         "  google.protobuf.Empty e = 2;\n}\n"},
};

static int sb_write_proto(const char *dir, int pad) {
    for (size_t i = 0; i < sizeof(SB_PROTO) / sizeof(SB_PROTO[0]); i++) {
        if (th_write_file(TH_PATH(dir, SB_PROTO[i][0]), SB_PROTO[i][1]) != 0) {
            return -1;
        }
    }
    for (int i = 0; i < pad; i++) { /* past MIN_FILES_FOR_PARALLEL (50) */
        char rel[64];
        char body[128];
        snprintf(rel, sizeof(rel), "pad/p%02d.proto", i);
        snprintf(body, sizeof(body),
                 "syntax = \"proto3\";\npackage pad;\n\nmessage P%02d { int32 v = 1; }\n", i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return -1;
        }
    }
    return 0;
}

static int sb_check_proto(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_expect(db, venue, "USAGE", "u.user", "y.twin.Status", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "u.user", "x.common.Status", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "u.user", "x.common.Only", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "u.via", "x.common.Status", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "u.via", "x.shared.Shared", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "n.nested.Get", "n.nested.L1", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "n.nested.Get", "n.nested.L3", "include_scope");
    ok &= sb_expect(db, venue, "USAGE", "p.outside", "y.twin.Status", "");
    ok &= sb_expect(db, venue, "USAGE", "p.outside2", "x.common.Status", "");
    ok &= sb_expect(db, venue, "USAGE", "p.outside2", "y.twin.Status", NULL);
    return ok;
}

/* A type reference binds the definition its qualifier names, on both
 * routes, and the routes agree edge for edge. */
TEST(site_bind_protobuf_reference_binds_what_protoc_resolves) {
    char *tmp = th_mktempdir("sb_proto");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_proto(dir, 55), 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index(dir, par_db, 4, NULL), 0);
    int ok = sb_check_proto(seq_db, "sequential") & sb_check_proto(par_db, "parallel");
    char *seq = sb_state(seq_db);
    char *par = sb_state(par_db);
    bool same = seq && par && strcmp(seq, par) == 0;
    if (!same) {
        printf("\n  parallel != sequential\n--- parallel\n%s--- sequential\n%s", par ? par : "",
               seq ? seq : "");
    }
    free(seq);
    free(par);
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    ASSERT_TRUE(same);
    PASS();
}

/* ── Incremental equals full ─────────────────────────────────────────── */

/* After the caller edited the tree: index incrementally into `inc_db`, then
 * fully into a fresh `full_db`; the edges must be the same and the route the
 * expected one. Returns 0, or -1 after printing what differs. */
static int sb_step(const char *repo, const char *inc_db, const char *full_db, const char *what,
                   cbm_incremental_route_t want_route, const char *want_decline) {
    cbm_pipeline_incremental_test_reset_faults();
    if (sb_index(repo, inc_db, 0, NULL) != 0) {
        printf("  %s: incremental index failed\n", what);
        return -1;
    }
    cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
    cbm_incremental_closure_plan_t plan = cbm_pipeline_incremental_test_last_closure_plan();
    sb_unlink_db(full_db);
    if (sb_index(repo, full_db, 0, NULL) != 0) {
        printf("  %s: full index failed\n", what);
        return -1;
    }
    char *inc = sb_state(inc_db);
    char *full = sb_state(full_db);
    int rc = 0;
    if (!inc || !full || strcmp(inc, full) != 0) {
        printf("  %s: incremental != full\n--- incremental (route %d)\n%s--- full\n%s", what,
               (int)route, inc ? inc : "(null)", full ? full : "(null)");
        rc = -1;
    } else if (route != want_route) {
        printf("  %s: route %d (decline %s), expected %d\n", what, (int)route,
               plan.decline ? plan.decline : "-", (int)want_route);
        rc = -1;
    } else if (want_decline && (!plan.decline || strcmp(plan.decline, want_decline) != 0)) {
        printf("  %s: decline %s, expected %s\n", what, plan.decline ? plan.decline : "(none)",
               want_decline);
        rc = -1;
    }
    free(inc);
    free(full);
    return rc;
}

/* Remove the stored scope facts of one file (a row an older binary wrote). */
static int sb_strip_facts(const char *db, const char *rel) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READWRITE, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int rc = -1;
    if (sqlite3_prepare_v2(h,
                           "UPDATE lsp_surface SET defs_json = json_remove(defs_json, '$.is') "
                           "WHERE rel_path = ?1",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, rel, -1, SQLITE_TRANSIENT);
        rc = sqlite3_step(st) == SQLITE_DONE && sqlite3_changes(h) == 1 ? 0 : -1;
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return rc;
}

/* An import added or removed repairs incrementally to what a full index
 * draws; a stored row without scope facts declines to a full index. */
TEST(site_bind_protobuf_incremental_equals_full) {
    char *tmp = th_mktempdir("sb_proto_incr");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_proto(dir, 0), 0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_check_proto(inc_db, "full"));

    /* via imports twin and names y.Status */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "u/via.proto"),
                            "syntax = \"proto3\";\npackage u;\n\nimport \"x/shared.proto\";\n"
                            "import \"y/twin.proto\";\n\nmessage Via {\n  common.Status st = 1;\n"
                            "  shared.Shared sh = 2;\n  y.Status ys = 3;\n}\n"),
              0);
    ASSERT_EQ(
        sb_step(dir, inc_db, full_db, "import added", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
        0);
    ASSERT_TRUE(
        sb_expect(inc_db, "import added", "USAGE", "u.via", "y.twin.Status", "include_scope"));

    /* user drops twin: its y.Status is no longer seen, common.Status is */
    ASSERT_EQ(
        th_write_file(TH_PATH(dir, "u/user.proto"),
                      "syntax = \"proto3\";\npackage u;\n\nimport \"x/common.proto\";\n\n"
                      "message User {\n  common.Status cs = 2;\n  common.Only only = 3;\n}\n"),
        0);
    ASSERT_EQ(
        sb_step(dir, inc_db, full_db, "import removed", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
        0);
    ASSERT_TRUE(sb_expect(inc_db, "import removed", "USAGE", "u.user", "y.twin.Status", NULL));
    ASSERT_TRUE(
        sb_expect(inc_db, "import removed", "USAGE", "u.user", "x.common.Status", "include_scope"));

    /* a re-exported file's surface changes (shared re-exports common): the
     * re-exporter's includers have no edge into it, so the repair declines */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "x/common.proto"),
                            "syntax = \"proto3\";\npackage common;\n\n"
                            "message Status { int32 code = 1; }\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "re-exported file changed",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_reexport_changed"),
              0);

    /* a stored row without facts: the repair cannot read that file's scope */
    ASSERT_EQ(sb_strip_facts(inc_db, "x/common.proto"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "u/via.proto"),
                            "syntax = \"proto3\";\npackage u;\n\nimport \"x/shared.proto\";\n\n"
                            "message Via {\n  common.Status st = 1;\n  shared.Shared sh = 2;\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "stored row without facts",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_facts_missing"),
              0);
    th_cleanup(tmp);
    PASS();
}

/* ── The guarded call shapes, through the test seam ──────────────────── */

/* Every mark has its own target, so an edge shows which site it came from. */
static const char *const SB_SEAM[][2] = {
    {"lib.lua", "function target_fn()\n  return 1\nend\n\nfunction other_fn()\n  return 2\nend\n\n"
                "function third_fn()\n  return 3\nend\n\nfunction svc_fn()\n  return 5\nend\n\n"
                "function swift_fn()\n  return 6\nend\n\nfunction php_fn()\n  return 7\nend\n\n"
                "function rust_fn()\n  return 8\nend\n\nfunction java_fn()\n  return 9\nend\n"},
    /* markd proven, markp possible where main draws nothing, markq possible
     * where main draws another target; markv a proven usage; a service call */
    {"app.lua", "function markq()\n  return 4\nend\n\nfunction run()\n  markd()\n  markp()\n"
                "  markq()\n  local v = markv\n  requests.get(\"http://svc/api/items\")\n"
                "  return v\nend\n"},
    /* Swift label candidates: one compatible overload, and none */
    {"s/Labels.swift", "func marks(a: Int) {}\nfunc marks(b: Int) {}\n\n"
                       "func use() {\n    marks(a: 1)\n    marks(c: 2)\n}\n"},
    /* a PHP call on a vendor class */
    {"php/Go.php", "<?php\nuse GuzzleHttp\\Client;\n\nfunction go() {\n    $c = new Client();\n"
                   "    $c->markh();\n}\n"},
    /* a Rust call the engine places on an external type */
    {"r/main.rs", "use std::path::Path;\n\nfn main() {\n    let p = Path::new(\"x\");\n"
                  "    p.markr();\n}\n"},
    /* a Java call on a JDK type */
    {"j/J.java", "import java.util.List;\n\nclass J {\n    void f(List<String> l) {\n"
                 "        l.markj();\n    }\n}\n"},
};

static int sb_write_seam(const char *dir) {
    for (size_t i = 0; i < sizeof(SB_SEAM) / sizeof(SB_SEAM[0]); i++) {
        if (th_write_file(TH_PATH(dir, SB_SEAM[i][0]), SB_SEAM[i][1]) != 0) {
            return -1;
        }
    }
    for (int i = 0; i < 55; i++) {
        char rel[64];
        char body[128];
        snprintf(rel, sizeof(rel), "pad/p%02d.lua", i);
        snprintf(body, sizeof(body), "function pad%02d()\n  return %d\nend\n", i, i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return -1;
        }
    }
    return 0;
}

static const sb_mark_t SB_MARKS[] = {
    {"markd", "lib.lua", "target_fn", CBM_SITE_PROVEN},
    {"markp", "lib.lua", "other_fn", CBM_SITE_POSSIBLE},
    {"markq", "lib.lua", "third_fn", CBM_SITE_POSSIBLE},
    {"markv", "lib.lua", "target_fn", CBM_SITE_PROVEN},
    {"requests.get", "lib.lua", "svc_fn", CBM_SITE_PROVEN},
    {"marks", "lib.lua", "swift_fn", CBM_SITE_PROVEN},
    {"markh", "lib.lua", "php_fn", CBM_SITE_PROVEN},
    {"markr", "lib.lua", "rust_fn", CBM_SITE_PROVEN},
    {"markj", "lib.lua", "java_fn", CBM_SITE_PROVEN},
    {NULL, NULL, NULL, CBM_SITE_NO_ANSWER},
};

static int sb_check_seam(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_expect(db, venue, "CALLS", "app.run", "lib.target_fn", "include_scope");
    ok &= sb_expect(db, venue, "CALLS", "app.run", "lib.other_fn", "include_scope_may");
    ok &= sb_expect(db, venue, "CALLS", "app.run", "lib.third_fn", NULL);
    ok &= sb_expect(db, venue, "CALLS", "app.run", "app.markq", "*");
    ok &= sb_expect(db, venue, "USAGE", "app.run", "lib.target_fn", "include_scope");
    /* the guards keep main's answer: a service call is classified as such, a
     * Swift label set, a vendor call and an engine-placed call bind nothing
     * of the layer */
    ok &= sb_expect(db, venue, "CALLS", "app.run", "lib.svc_fn", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Labels.use", "lib.swift_fn", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Go.go", "lib.php_fn", NULL);
    return ok;
}

/* A proven call answer is applied the same way on both routes at every
 * guarded shape (Swift label candidates, a vendor call, an engine-placed
 * external call, a service call); a possible one is drawn only where main
 * drew nothing at the site. */
TEST(site_bind_seam_answers_agree_on_both_routes) {
    char *tmp = th_mktempdir("sb_seam");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_seam(dir), 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, SB_MARKS), 0);
    ASSERT_EQ(sb_index(dir, par_db, 4, SB_MARKS), 0);
    int ok = sb_check_seam(seq_db, "sequential") & sb_check_seam(par_db, "parallel");
    char *seq = sb_state(seq_db);
    char *par = sb_state(par_db);
    bool same = seq && par && strcmp(seq, par) == 0;
    if (!same) {
        printf("\n  parallel != sequential\n--- parallel\n%s--- sequential\n%s", par ? par : "",
               seq ? seq : "");
    }
    free(seq);
    free(par);
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    ASSERT_TRUE(same);
    PASS();
}

/* USAGE edges proven by the layer (strategy include_scope) into a node whose
 * QN ends in `.tgt`. */
static int sb_proven_to(const char *db, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id "
                           "WHERE e.type = 'USAGE' AND t.qualified_name LIKE '%.' || ?1 "
                           "AND json_extract(e.properties, '$.strategy') = 'include_scope'",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, tgt, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* One tree of the protoc fixtures (review 1, B2), indexed on one route; the
 * proven USAGE edges into `tgt`. */
static int sb_protoc_case(const char *const files[][2], int nfiles, const char *tgt) {
    char *tmp = th_mktempdir("sb_protoc");
    if (!tmp) {
        return -1;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (int i = 0; i < nfiles && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, files[i][0]), files[i][1]);
    }
    char db[512];
    snprintf(db, sizeof(db), "%s/p.db", tmp);
    int n = rc == 0 && sb_index(dir, db, 1, NULL) == 0 ? sb_proven_to(db, tgt) : -1;
    th_cleanup(tmp);
    return n;
}

/* One protoc case: the proven edges it should have; a miss is printed, so
 * every shape is reported. */
static int sb_protoc_expect(const char *shape, int got, int want) {
    if (got != want) {
        printf("\n  protoc case %s: %d proven edge(s), want %d\n", shape, got, want);
    }
    return got == want;
}

/* Proven never where protoc resolves nothing (protoc 3.21.12 on each tree,
 * review 1 fixtures, messages quoted): the first component decides the scope
 * with no backtracking; a MISSING token; an import cycle; one file under two
 * spellings; a path protoc refuses. The compiling partner stays proven. */
TEST(site_bind_protobuf_never_proven_where_protoc_rejects) {
    int ok = 1;
    /* "common.Status" is resolved to "x.common.Status", which is not defined */
    static const char *const prefix[][2] = {
        {"common.proto", "syntax = \"proto3\";\npackage common;\nmessage Status { int32 a = 1; }\n"},
        {"x/y.proto", "syntax = \"proto3\";\npackage x.common;\nimport \"common.proto\";\n"
                      "message M { common.Status s = 1; }\n"}};
    ok &= sb_protoc_expect("prefix", sb_protoc_case(prefix, 2, "common.Status"), 0);
    /* "b.C" is resolved to "a.b.C", which is not defined */
    static const char *const pk2[][2] = {
        {"c2.proto", "syntax = \"proto3\";\npackage b;\nmessage C { int32 a = 1; }\n"},
        {"pk2.proto", "syntax = \"proto3\";\npackage a.b;\nimport \"c2.proto\";\n"
                      "message M2 { b.C x = 1; }\n"}};
    ok &= sb_protoc_expect("pk2", sb_protoc_case(pk2, 2, "c2.C"), 0);
    /* compiles: b.D is .a.b.b.D (the innermost scope holding `b`) */
    static const char *const pk[][2] = {
        {"pk.proto", "syntax = \"proto3\";\npackage a.b;\nmessage b { message D {} }\n"
                     "message M { b.D x = 1; }\n"}};
    ok &= sb_protoc_expect("pk", sb_protoc_case(pk, 1, "pk.D"), 1); /* node pk.D: the file and its name */
    /* Expected ";" (a MISSING token after the field), Expected field number */
    static const char *const missing[][2] = {
        {"t.proto", "syntax = \"proto3\";\npackage t;\nmessage T { int32 a = 1; }\n"},
        {"u.proto", "syntax = \"proto3\";\npackage u;\nimport \"t.proto\";\n"
                    "message M { t.T x = 1 }\n"},
        {"w.proto", "syntax = \"proto3\";\npackage w;\nimport \"t.proto\";\n"
                    "message P { int32 y = ; t.T x = 1; }\n"}};
    ok &= sb_protoc_expect("missing", sb_protoc_case(missing, 3, "t.T"), 0);
    /* File recursively imports itself */
    static const char *const cycle[][2] = {
        {"k1.proto", "syntax = \"proto3\";\npackage k;\nimport public \"k2.proto\";\n"
                     "message K1 { int32 a = 1; }\n"},
        {"k2.proto", "syntax = \"proto3\";\npackage k;\nimport public \"k1.proto\";\n"
                     "message K2 { K1 a = 1; }\n"}};
    ok &= sb_protoc_expect("cycle", sb_protoc_case(cycle, 2, "k1.K1"), 0);
    /* "cc.T" is already defined in file "common/c.proto" (two spellings) */
    static const char *const spell[][2] = {
        {"proto/common/c.proto", "syntax = \"proto3\";\npackage cc;\nmessage T { int32 a = 1; }\n"},
        {"x.proto", "syntax = \"proto3\";\nimport public \"common/c.proto\";\n"},
        {"y.proto", "syntax = \"proto3\";\nimport public \"proto/common/c.proto\";\n"},
        {"z.proto", "syntax = \"proto3\";\nimport \"x.proto\";\nimport \"y.proto\";\n"
                    "message Z { cc.T t = 1; }\n"}};
    ok &= sb_protoc_expect("spell", sb_protoc_case(spell, 4, "c.T"), 0);
    /* Backslashes, consecutive slashes, ".", or ".." are not allowed in the
     * virtual path */
    static const char *const dot[][2] = {
        {"t.proto", "syntax = \"proto3\";\npackage t;\nmessage T { int32 a = 1; }\n"},
        {"dot.proto", "syntax = \"proto3\";\npackage dot;\nimport \"./t.proto\";\n"
                      "message D { t.T x = 1; }\n"}};
    ok &= sb_protoc_expect("dot", sb_protoc_case(dot, 2, "t.T"), 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* protoc 3.21.12 on rpc types (scope-evidence/review-3/rpc): protoc searches
 * an rpc's types from its service, so a method named like the type is found
 * first: `rpc Foo(Foo)` gives "Foo" is not a message type, as does a method
 * named like an imported message and a response named like its method.
 * `.p.Foo` from the root and a method named unlike every type compile. In
 * the graph the method Foo and the message Foo are one node (`s.Foo`, the
 * method's), so `rpc Foo(.p.Foo)` has no node of protoc's target and nothing
 * is proven there; `rpc Get(.p.Foo)` is the root reference's partner. The
 * same collision leaves nothing to prove in `same` and `response` before the
 * fix too: the imported cases (method and message in two files) are the ones
 * the walk proved wrong. */
TEST(site_bind_protobuf_rpc_type_a_method_hides_is_never_proven) {
    static const char *const same[][2] = {
        {"s.proto", "syntax = \"proto3\";\npackage p;\nmessage Foo { int32 a = 1; }\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Foo(Foo) returns (Bar);\n}\n"}};
    static const char *const dotted[][2] = {
        {"s.proto", "syntax = \"proto3\";\npackage p;\nmessage Foo { int32 a = 1; }\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Foo(.p.Foo) returns (Bar);\n}\n"}};
    static const char *const dotted_get[][2] = {
        {"s.proto", "syntax = \"proto3\";\npackage p;\nmessage Foo { int32 a = 1; }\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Get(.p.Foo) returns (Bar);\n}\n"}};
    static const char *const partner[][2] = {
        {"s.proto", "syntax = \"proto3\";\npackage p;\nmessage Foo { int32 a = 1; }\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Get(Foo) returns (Bar);\n}\n"}};
    static const char *const imported[][2] = {
        {"q.proto", "syntax = \"proto3\";\npackage p;\nmessage Baz { int32 a = 1; }\n"},
        {"s.proto", "syntax = \"proto3\";\npackage p;\nimport \"q.proto\";\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Baz(Baz) returns (Bar);\n}\n"}};
    static const char *const imported_response[][2] = {
        {"q.proto", "syntax = \"proto3\";\npackage p;\nmessage Baz { int32 a = 1; }\n"},
        {"s.proto", "syntax = \"proto3\";\npackage p;\nimport \"q.proto\";\n"
                    "message Foo { int32 b = 1; }\nservice S {\n  rpc Baz(Foo) returns (Baz);\n}\n"}};
    static const char *const response[][2] = {
        {"s.proto", "syntax = \"proto3\";\npackage p;\nmessage Foo { int32 a = 1; }\n"
                    "message Bar { int32 b = 1; }\nservice S {\n  rpc Bar(Foo) returns (Bar);\n}\n"}};
    int ok = 1;
    ok &= sb_protoc_expect("rpc same", sb_protoc_case(same, 1, "s.Foo"), 0);
    ok &= sb_protoc_expect("rpc dotted", sb_protoc_case(dotted, 1, "s.Foo"), 0);
    ok &= sb_protoc_expect("rpc dotted get", sb_protoc_case(dotted_get, 1, "s.Foo"), 1);
    ok &= sb_protoc_expect("rpc partner request", sb_protoc_case(partner, 1, "s.Foo"), 1);
    ok &= sb_protoc_expect("rpc partner response", sb_protoc_case(partner, 1, "s.Bar"), 1);
    ok &= sb_protoc_expect("rpc imported", sb_protoc_case(imported, 2, "q.Baz"), 0);
    ok &= sb_protoc_expect("rpc imported response", sb_protoc_case(imported_response, 2, "q.Baz"),
                           0);
    ok &= sb_protoc_expect("rpc imported response request",
                           sb_protoc_case(imported_response, 2, "s.Foo"), 1);
    ok &= sb_protoc_expect("rpc response", sb_protoc_case(response, 1, "s.Bar"), 0);
    ok &= sb_protoc_expect("rpc response request", sb_protoc_case(response, 1, "s.Foo"), 1);
    ASSERT_TRUE(ok);
    PASS();
}

/* protoc 3.21.12 on review 3's fx4/scope: A's field is .p.A.Type (the
 * enclosing message is searched first), B's is .p.Type. Both are proven to
 * those, and the outer Type never at A's site, where the inner one shadows
 * it. */
TEST(site_bind_protobuf_enclosing_message_decides_first) {
    static const char *const scope[][2] = {
        {"t.proto", "syntax = \"proto3\";\npackage p;\nenum Type { T0 = 0; }\n"},
        {"a.proto", "syntax = \"proto3\";\npackage p;\nimport \"t.proto\";\n"
                    "message A {\n  enum Type { A0 = 0; }\n  Type t = 1;\n}\n"
                    "message B {\n  Type t = 1;\n}\n"}};
    char *tmp = th_mktempdir("sb_scope");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (int i = 0; i < 2 && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, scope[i][0]), scope[i][1]);
    }
    char db[512];
    snprintf(db, sizeof(db), "%s/p.db", tmp);
    int indexed = rc == 0 ? sb_index(dir, db, 1, NULL) : -1;
    int inner = indexed == 0 ? sb_proven_to(db, "a.Type") : -1; /* A's site */
    int outer = indexed == 0 ? sb_proven_to(db, "t.Type") : -1; /* B's site only */
    th_cleanup(tmp);
    printf("\n  proven: a.Type %d, t.Type %d\n", inner, outer);
    ASSERT_EQ(indexed, 0);
    ASSERT_EQ(inner, 1);
    ASSERT_EQ(outer, 1);
    PASS();
}

/* ── Dart: a bare call to a method of its own class ─────────────────── */

/* Each fixture's target was decided by the Dart SDK (3.14.1): every function
 * prints its own name and `dart run` shows which one a call reaches. */

typedef struct {
    const char *rel;
    const char *text;
} sb_src_t;

typedef struct {
    const char *name;
    const sb_src_t *files;
    int nfiles;
    const char *src;  /* the caller: a QN suffix */
    const char *tgt;  /* the SDK's target */
    const char *main; /* main's target before the row (NULL: none) */
    const char *main_strategy;
} sb_dart_case_t;

#define SB_NFILES(a) ((int)(sizeof(a) / sizeof((a)[0])))

static const char SB_DART_TOOLS[] = "void helper() => print('tools.helper');\n";

static const sb_src_t SB_DART_METHOD[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  void helper() => print('Job.helper');\n  void run() => helper();\n}\n\n"
                      "void main() {\n  Job().run();\n}\n"},
    {"lib/far/helper.dart", "void helper() => print('far.helper');\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_STATIC[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  static void helper() => print('Job.static.helper');\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_SHOW[] = {
    {"bin/main.dart", "import 'package:app/tools.dart' show helper;\n\nclass Job {\n"
                      "  void helper() => print('Job.helper');\n  void run() => helper();\n}\n\n"
                      "void main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_MIXIN[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nmixin M {\n"
                      "  void helper() => print('M.helper');\n  void run() => helper();\n}\n\n"
                      "class Job with M {}\n\nvoid main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_EXTENSION[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nextension E on String {\n"
                      "  void helper() => print('E.helper');\n  void run() => helper();\n}\n\n"
                      "void main() {\n  'x'.run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_ENUM[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nenum Color {\n  red;\n\n"
                      "  void helper() => print('Color.helper');\n  void run() => helper();\n}\n\n"
                      "void main() {\n  Color.red.run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_CLOSURE[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  void helper() => print('Job.helper');\n  void run() {\n"
                      "    final g = () => helper();\n    g();\n  }\n}\n\n"
                      "void main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_INIT[] = {
    {"bin/main.dart",
     "import 'package:app/tools.dart';\n\nclass Job {\n"
     "  static String helper() {\n    print('Job.helper');\n    return 'j';\n  }\n\n"
     "  static final x = helper();\n  final y = helper();\n}\n\n"
     "void main() {\n  print(Job.x);\n  print(Job().y);\n}\n"},
    {"lib/tools.dart", "String helper() {\n  print('tools.helper');\n  return 't';\n}\n"}};
static const sb_src_t SB_DART_SUPER_BODY[] = {
    {"bin/main.dart", "class B {\n  B(int Function() compute);\n}\n\nclass C extends B {\n"
                      "  C(super.compute) {\n    print(compute());\n  }\n\n  int compute() {\n"
                      "    print('C.compute');\n    return 0;\n  }\n}\n\nvoid main() {\n  C(() {\n"
                      "    print('super parameter');\n    return 9;\n  });\n}\n"}};

/* The eight shapes the row answers: a method, a static method, a `show`
 * import, a mixin, an extension, an enum, a closure in a method, and a
 * super-parameter's name called in the constructor's body, where the
 * parameter is not in scope and the method is the call (the call leaves from
 * the file's module, as on main). */
static const sb_dart_case_t SB_DART_RIGHT[] = {
    {"method", SB_DART_METHOD, SB_NFILES(SB_DART_METHOD), "bin.main.Job.run", "bin.main.Job.helper",
     "lib.tools.helper", NULL},
    {"static", SB_DART_STATIC, SB_NFILES(SB_DART_STATIC), "bin.main.Job.run", "bin.main.Job.helper",
     "lib.tools.helper", NULL},
    {"show", SB_DART_SHOW, SB_NFILES(SB_DART_SHOW), "bin.main.Job.run", "bin.main.Job.helper",
     "lib.tools.helper", NULL},
    {"mixin", SB_DART_MIXIN, SB_NFILES(SB_DART_MIXIN), "bin.main.M.run", "bin.main.M.helper",
     "lib.tools.helper", NULL},
    {"extension", SB_DART_EXTENSION, SB_NFILES(SB_DART_EXTENSION), "bin.main.E.run",
     "bin.main.E.helper", "lib.tools.helper", NULL},
    {"enum", SB_DART_ENUM, SB_NFILES(SB_DART_ENUM), "bin.main.Color.run", "bin.main.Color.helper",
     "lib.tools.helper", NULL},
    {"closure", SB_DART_CLOSURE, SB_NFILES(SB_DART_CLOSURE), "bin.main.Job.run",
     "bin.main.Job.helper", "lib.tools.helper", NULL},
    {"super_body", SB_DART_SUPER_BODY, SB_NFILES(SB_DART_SUPER_BODY), "bin.main",
     "bin.main.C.compute", NULL, NULL},
};

static const sb_src_t SB_DART_INHERITED[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Base {\n"
                      "  void helper() => print('Base.helper');\n}\n\nclass Job extends Base {\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_INHERITED_LIB[] = {
    {"bin/main.dart", "import 'package:app/base.dart';\nimport 'package:app/tools.dart';\n\n"
                      "class Job extends Base {\n  void run() => helper();\n}\n\n"
                      "void main() {\n  Job().run();\n}\n"},
    {"lib/base.dart", "class Base {\n  void helper() => print('Base.helper');\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_ON_TYPE[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Box {\n"
                      "  void helper() => print('Box.helper');\n}\n\nextension E on Box {\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  Box().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_TOP_CALLER[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  void helper() => print('Job.helper');\n}\n\nvoid run() => helper();\n\n"
                      "void main() {\n  run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
/* the class declares a method of the called name (f), so a wrong answer is
 * possible: Dart calls the local holding the tear-off */
static const sb_src_t SB_DART_TEAR_OFF[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  void helper() => print('Job.helper');\n"
                      "  void f() => print('Job.f');\n"
                      "  String get label => 'Job.label';\n  void run() {\n"
                      "    final f = helper;\n    f();\n    print(label);\n  }\n}\n\n"
                      "void main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart",
     "void helper() => print('tools.helper');\nString get label => 'tools.label';\n"}};
static const sb_src_t SB_DART_OWN_TOP[] = {
    {"bin/main.dart", "import 'package:app/base.dart';\n\n"
                      "void helper() => print('main.helper');\n\nclass Job extends Base {\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  Job().run();\n}\n"},
    {"lib/base.dart", "class Base {\n  void helper() => print('Base.helper');\n}\n"}};
static const sb_src_t SB_DART_UNNAMED_EXT[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nextension on String {\n"
                      "  void helper() => print('ext.helper');\n  void run() => helper();\n}\n\n"
                      "void go() => helper();\n\nvoid main() {\n  'x'.run();\n  go();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_EXT_TYPE[] = {
    {"bin/main.dart", "void helper() => print('main.helper');\n\n"
                      "extension type T(int v) {\n  void helper() => print('T.helper');\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  T(1).run();\n}\n"}};
/* a field and a getter holding a callable of the method's name: neither has
 * a definition, so the class declares no Method of the name */
static const sb_src_t SB_DART_FIELD[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  final void Function() helper;\n  Job(this.helper);\n"
                      "  void run() => helper();\n}\n\n"
                      "void main() {\n  Job(() => print('closure')).run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};
static const sb_src_t SB_DART_GETTER[] = {
    {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                      "  void Function() get helper => () => print('getter');\n"
                      "  void run() => helper();\n}\n\nvoid main() {\n  Job().run();\n}\n"},
    {"lib/tools.dart", SB_DART_TOOLS}};

/* Shapes the row leaves to main: an inherited method, from the file and
 * from an import (the import wins), an `on` type's method, a top-level
 * caller, a local holding a tear-off, the file's own top-level function,
 * an unnamed extension, an extension type, a field and a getter of the
 * name, and field initialisers: class-level code, where the walk does not
 * model what a name binds, so the call carries no class fact (the SDK runs
 * Job.helper there; main's edge, which the row no longer replaces, does not).
 * Main's edge is asserted where it draws one. */
static const sb_dart_case_t SB_DART_STAY[] = {
    {"inherited", SB_DART_INHERITED, SB_NFILES(SB_DART_INHERITED), "bin.main.Job.run", NULL,
     "lib.tools.helper", "suffix_match"},
    {"inherited_import", SB_DART_INHERITED_LIB, SB_NFILES(SB_DART_INHERITED_LIB),
     "bin.main.Job.run", NULL, "lib.base.Base.helper", "suffix_match"},
    {"on_type", SB_DART_ON_TYPE, SB_NFILES(SB_DART_ON_TYPE), "bin.main.E.run", NULL,
     "lib.tools.helper", "suffix_match"},
    {"top_caller", SB_DART_TOP_CALLER, SB_NFILES(SB_DART_TOP_CALLER), "bin.main.run", NULL,
     "lib.tools.helper", "suffix_match"},
    {"tear_off", SB_DART_TEAR_OFF, SB_NFILES(SB_DART_TEAR_OFF), "bin.main.Job.run", NULL, NULL,
     NULL},
    {"own_top_level", SB_DART_OWN_TOP, SB_NFILES(SB_DART_OWN_TOP), "bin.main.Job.run", NULL,
     "bin.main.helper", "same_module"},
    {"unnamed_extension", SB_DART_UNNAMED_EXT, SB_NFILES(SB_DART_UNNAMED_EXT), "bin.main.go", NULL,
     "bin.main.helper", "same_module"},
    {"extension_type", SB_DART_EXT_TYPE, SB_NFILES(SB_DART_EXT_TYPE), "bin.main.dart.__file__",
     NULL, "bin.main.helper", "same_module"},
    {"field", SB_DART_FIELD, SB_NFILES(SB_DART_FIELD), "bin.main.Job.run", NULL, NULL, NULL},
    {"getter", SB_DART_GETTER, SB_NFILES(SB_DART_GETTER), "bin.main.Job.run", NULL, NULL, NULL},
    {"initialiser", SB_DART_INIT, SB_NFILES(SB_DART_INIT), "bin.main", NULL, "lib.tools.helper",
     "suffix_match"},
};

/* Write a Dart package: its pubspec, `files`, and `pad` small libraries
 * (past MIN_FILES_FOR_PARALLEL when pad > 50). */
static int sb_dart_write(const char *dir, const sb_src_t *files, int nfiles, int pad) {
    if (th_write_file(TH_PATH(dir, "pubspec.yaml"), "name: app\nenvironment:\n  sdk: ^3.0.0\n") !=
        0) {
        return -1;
    }
    for (int i = 0; i < nfiles; i++) {
        if (th_write_file(TH_PATH(dir, files[i].rel), files[i].text) != 0) {
            return -1;
        }
    }
    for (int i = 0; i < pad; i++) {
        char rel[64];
        char body[64];
        snprintf(rel, sizeof(rel), "lib/pad/p%02d.dart", i);
        snprintf(body, sizeof(body), "void p%02d() {}\n", i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* Index `repo` into `db` on `route`: the run's result, or -1 when the run
 * took another route (test_routes.h reads the route from the run's own log). */
static int sb_index_route(const char *repo, const char *db, test_route_t route) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    int rc = test_route_run(p, route);
    cbm_pipeline_free(p);
    return rc;
}

/* Index `dir` on the sequential route into `seq` and on the parallel one
 * into `par`, each route asserted. */
static int sb_dart_both(const char *dir, const char *seq, const char *par) {
    if (sb_index_route(dir, seq, TEST_ROUTE_SEQUENTIAL) != 0) {
        printf("\n  sequential index failed\n");
        return -1;
    }
    if (sb_index_route(dir, par, TEST_ROUTE_PARALLEL) != 0) {
        printf("\n  parallel index failed\n");
        return -1;
    }
    return 0;
}

/* The CALLS edges from the node whose QN ends in `.<src>` to the one whose QN
 * ends in `.<tgt>`: how many, and the last one's strategy and confidence. */
static int sb_dart_calls(const char *db, const char *src, const char *tgt, char *strategy,
                         size_t cap, double *conf) {
    strategy[0] = '\0';
    *conf = -1;
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = 0;
    const char *sql = "SELECT coalesce(json_extract(e.properties, '$.strategy'), ''), "
                      "coalesce(json_extract(e.properties, '$.confidence'), -1) FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = 'CALLS' AND s.qualified_name LIKE '%.' || ?1 "
                      "AND t.qualified_name LIKE '%.' || ?2";
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, src, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 2, tgt, -1, SQLITE_TRANSIENT);
        while (sqlite3_step(st) == SQLITE_ROW) {
            n++;
            snprintf(strategy, cap, "%s", (const char *)sqlite3_column_text(st, 0));
            *conf = sqlite3_column_double(st, 1);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* How many edges of the database carry the strategy `import_scope`. */
static int sb_dart_answers(const char *db) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges WHERE "
                           "json_extract(properties, '$.strategy') = 'import_scope'",
                           -1, &st, NULL) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW) {
        n = sqlite3_column_int(st, 0);
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* One CALLS edge src -> tgt, the row's proven answer (import_scope, 0.95). */
static int sb_dart_proven(const char *db, const char *venue, const char *src, const char *tgt) {
    char st[64];
    double conf;
    int n = sb_dart_calls(db, src, tgt, st, sizeof(st), &conf);
    if (n == 1 && strcmp(st, "import_scope") == 0 && conf > 0.9499 && conf < 0.9501) {
        return 1;
    }
    printf("\n  [%s] CALLS %s -> %s: want one edge, import_scope 0.95; have %d, '%s' %.4f\n", venue,
           src, tgt, n, st, conf);
    return 0;
}

/* No edge of the database is the row's answer. */
static int sb_dart_none(const char *db, const char *venue) {
    int n = sb_dart_answers(db);
    if (n == 0) {
        return 1;
    }
    printf("\n  [%s] %d import_scope edge(s), want none\n", venue, n);
    return 0;
}

/* One case on both routes into a fresh temporary directory: 1 when every
 * expectation holds on both. */
static int sb_dart_case(const sb_dart_case_t *c) {
    char prefix[64];
    snprintf(prefix, sizeof(prefix), "sb_dart_%s", c->name);
    char *tmp = th_mktempdir(prefix);
    if (!tmp) {
        return 0;
    }
    char dir[512];
    char seq[512];
    char par[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
    snprintf(par, sizeof(par), "%s/par.db", tmp);
    int ok = sb_dart_write(dir, c->files, c->nfiles, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
    const char *dbs[2] = {seq, par};
    for (int r = 0; ok && r < 2; r++) {
        char venue[64];
        snprintf(venue, sizeof(venue), "%s %s", c->name, r ? "parallel" : "sequential");
        if (c->tgt) {
            ok &= sb_dart_proven(dbs[r], venue, c->src, c->tgt);
            ok &= sb_dart_answers(dbs[r]) == 1;
            if (c->main) {
                ok &= sb_expect(dbs[r], venue, "CALLS", c->src, c->main, NULL);
            }
        } else {
            ok &= sb_dart_none(dbs[r], venue);
            if (c->main) {
                ok &= sb_expect(dbs[r], venue, "CALLS", c->src, c->main, c->main_strategy);
            }
        }
    }
    th_cleanup(tmp);
    if (!ok) {
        printf("  case %s failed\n", c->name);
    }
    return ok;
}

/* A bare call to a method its own class-like declaration declares is that
 * method's call, on both routes; main's edge to the import is gone. */
TEST(site_bind_dart_own_method_is_proven) {
    int ok = 1;
    for (int i = 0; i < SB_NFILES(SB_DART_RIGHT); i++) {
        ok &= sb_dart_case(&SB_DART_RIGHT[i]);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* Every other shape keeps main's answer, on both routes. */
TEST(site_bind_dart_other_shapes_stay) {
    int ok = 1;
    for (int i = 0; i < SB_NFILES(SB_DART_STAY); i++) {
        ok &= sb_dart_case(&SB_DART_STAY[i]);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* ── Dart: the abstentions on real input ─────────────────────────────── */

/* The call named `callee` on `line` of an extracted Dart file, or NULL. */
static const CBMCall *sb_dart_call_at(const CBMFileResult *r, const char *callee, int line) {
    for (int i = 0; r && i < r->calls.count; i++) {
        const CBMCall *c = &r->calls.items[i];
        if (c->callee_name && strcmp(c->callee_name, callee) == 0 && c->start_line == line) {
            return c;
        }
    }
    return NULL;
}

/* What an abstention's input must be, so that only its own check can
 * withhold the answer: the record's facts as extracted. */
typedef struct {
    const char *rel;
    const char *text;
    const char *callee;
    int line;
    bool not_bare;
    bool bound;
    bool tree_error;
    bool incomplete; /* parse_incomplete: false where recovery hid the error */
    const char *src; /* the caller and the method a wrong answer would reach */
    const char *tgt;
    bool class_level; /* a call in class-level code: the record carries no class fact */
} sb_dart_abstain_t;

/* The input's premise holds: 1, or 0 after printing what differs. */
static int sb_dart_premise(const sb_dart_abstain_t *a) {
    CBMFileResult *r =
        cbm_extract_file(a->text, (int)strlen(a->text), CBM_LANG_DART, "t", a->rel, 0, NULL, NULL);
    const CBMCall *c = sb_dart_call_at(r, a->callee, a->line);
    int ok = c && c->callee_not_bare == a->not_bare && c->callee_is_locally_bound == a->bound &&
             (a->class_level ? c->enclosing_class == CBM_CALL_CLASS_UNKNOWN
                             : c->enclosing_class != CBM_CALL_CLASS_UNKNOWN &&
                                   c->enclosing_class < CBM_CALL_CLASS_UNDEFINED) &&
             r->tree_has_error == a->tree_error && r->parse_incomplete == a->incomplete &&
             !r->has_error;
    printf("\n  [%s] %s line %d: %s not_bare %d bound %d class %u; tree_has_error %d "
           "parse_incomplete %d has_error %d\n",
           a->rel, a->callee, a->line, c ? "found" : "MISSING", c ? c->callee_not_bare : -1,
           c ? c->callee_is_locally_bound : -1, c ? c->enclosing_class : 0,
           r ? r->tree_has_error : -1, r ? r->parse_incomplete : -1, r ? r->has_error : -1);
    if (r) {
        cbm_free_result(r);
    }
    return ok;
}

/* How many CALLS edges from a node whose QN ends in `.<src>` to one whose QN
 * ends in `.<tgt>` are the row's answer (strategy import_scope): every such
 * edge is read, whatever else runs between the two names. -1 on a read
 * error. */
static int sb_dart_row_answers(const char *db, const char *src, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                      "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' "
                      "AND s.qualified_name LIKE '%.' || ?1 AND t.qualified_name LIKE '%.' || ?2 "
                      "AND json_extract(e.properties, '$.strategy') = 'import_scope'";
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, src, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 2, tgt, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* Each input on both routes: the premise holds and no CALLS edge from the
 * caller to the method is the row's answer. */
static int sb_dart_abstains(const char *name, const sb_dart_abstain_t *in, int n) {
    int ok = 1;
    for (int i = 0; i < n; i++) {
        ok &= sb_dart_premise(&in[i]);
    }
    char prefix[64];
    snprintf(prefix, sizeof(prefix), "sb_dart_%s", name);
    char *tmp = th_mktempdir(prefix);
    if (!tmp) {
        return 0;
    }
    char dir[512];
    char seq[512];
    char par[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
    snprintf(par, sizeof(par), "%s/par.db", tmp);
    sb_src_t files[4];
    for (int i = 0; i < n && i < 4; i++) {
        files[i] = (sb_src_t){in[i].rel, in[i].text};
    }
    int indexed =
        sb_dart_write(dir, files, n < 4 ? n : 4, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
    ok &= indexed;
    const char *dbs[2] = {seq, par};
    for (int r = 0; indexed && r < 2; r++) {
        for (int i = 0; i < n; i++) {
            int answers = sb_dart_row_answers(dbs[r], in[i].src, in[i].tgt);
            if (answers != 0) {
                printf("\n  [%s %s] %s: CALLS %s -> %s answered by the row (%d)\n", name,
                       r ? "parallel" : "sequential", in[i].rel, in[i].src, in[i].tgt, answers);
                ok = 0;
            }
        }
    }
    th_cleanup(tmp);
    return ok;
}

/* A local binding of the method's name hides it: the call is the
 * parameter's. */
TEST(site_bind_dart_locally_bound_has_no_answer) {
    static const sb_dart_abstain_t in[] = {{"lib/bound.dart",
                                            "class Job {\n  void helper() {}\n  void run(void "
                                            "Function() helper) {\n    helper();\n  }\n"
                                            "}\n",
                                            "helper", 4, false, true, false, false,
                                            "lib.bound.Job.run", "lib.bound.Job.helper", false}};
    ASSERT_TRUE(sb_dart_abstains("bound", in, SB_NFILES(in)));
    PASS();
}

/* Each input's premise holds, and no edge of the database is the row's
 * answer, on both routes: 1, or 0 after printing what differs. */
static int sb_dart_none_on_both(const char *name, const sb_dart_abstain_t *in, int n) {
    int ok = 1;
    sb_src_t files[16];
    for (int i = 0; i < n && i < 16; i++) {
        ok &= sb_dart_premise(&in[i]);
        files[i] = (sb_src_t){in[i].rel, in[i].text};
    }
    char prefix[64];
    snprintf(prefix, sizeof(prefix), "sb_dart_%s", name);
    char *tmp = th_mktempdir(prefix);
    if (!tmp) {
        return 0;
    }
    char dir[512];
    char seq[512];
    char par[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
    snprintf(par, sizeof(par), "%s/par.db", tmp);
    int indexed =
        sb_dart_write(dir, files, n < 16 ? n : 16, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
    ok &= indexed;
    ok &= indexed && sb_dart_none(seq, "sequential");
    ok &= indexed && sb_dart_none(par, "parallel");
    th_cleanup(tmp);
    return ok;
}

/* Class-level code: a call where the walk does not model what a name binds
 * carries no class fact, and the row gives it no answer, although the class
 * declares a method of the called name. The SDK runs the binding in each: a
 * loop variable, a switch-arm variable and an if-case variable in field
 * initialisers; a super-parameter in an initialiser list, before no body and
 * before a body; a constructor's parameter in a field initialiser, a
 * this(...) redirection, a super(...) call and an assert of the list. The
 * premise of each of these leaves the class fact the only check that
 * withholds the answer: the calls are bare, unbound and in clean trees.
 * Beside them a static method's parameter, which its body binds, is no answer
 * either; there the local binding withholds it. */
TEST(site_bind_dart_class_level_code_has_no_answer) {
    static const sb_dart_abstain_t in[] = {
        {"lib/field_for_variable.dart",
         "class C {\n  static int helper() {\n    print('C.helper');\n    return 0;\n  }\n\n"
         "  static final List<int Function()> fs = [\n    () {\n      print('loop variable');\n"
         "      return 1;\n    }\n  ];\n"
         "  static final List<int> xs = [for (final helper in fs) helper()];\n}\n",
         "helper", 13, false, false, false, false, "lib.field_for_variable", "lib.field_for_variable.C.helper", true},
        {"lib/field_switch_variable.dart",
         "class D {\n  static int helper() {\n    print('D.helper');\n    return 0;\n  }\n\n"
         "  static final int Function() f = () {\n    print('arm variable');\n    return 2;\n"
         "  };\n  static final int y = switch (f) { final helper => helper() };\n}\n",
         "helper", 11, false, false, false, false, "lib.field_switch_variable", "lib.field_switch_variable.D.helper", true},
        {"lib/field_case_variable.dart",
         "class E {\n  static int helper() {\n    print('E.helper');\n    return 0;\n  }\n\n"
         "  static final Object o = () {\n    print('case variable');\n    return 3;\n  };\n"
         "  static final List<int> zs = [if (o case final int Function() helper) helper()];\n"
         "}\n",
         "helper", 11, false, false, false, false, "lib.field_case_variable", "lib.field_case_variable.E.helper", true},
        {"lib/static_parameter_call.dart",
         "class Log {\n  static void write(String m) {\n    print('Log.write $m');\n  }\n\n"
         "  static void using(void Function(String) write) {\n    write('x');\n  }\n}\n",
         "write", 7, false, true, false, false, "lib.static_parameter_call.Log.using", "lib.static_parameter_call.Log.write", false},
        {"lib/super_parameter_init.dart",
         "class B {\n  B(int Function() compute);\n}\n\nclass C extends B {\n  final int size;\n"
         "  C(super.compute) : size = compute();\n  int compute() {\n    print('C.compute');\n"
         "    return 0;\n  }\n}\n",
         "compute", 7, false, false, false, false, "lib.super_parameter_init", "lib.super_parameter_init.C.compute", true},
        {"lib/init_list_call.dart",
         "class Cache {\n  final int size;\n  Cache(int Function() compute) : size = compute();\n"
         "  int compute() {\n    print('Cache.compute');\n    return 0;\n  }\n}\n",
         "compute", 3, false, false, false, false, "lib.init_list_call", "lib.init_list_call.Cache.compute", true},
        {"lib/redirection_call.dart",
         "class Cache {\n  final int size;\n  Cache(this.size);\n"
         "  Cache.from(int Function() compute) : this(compute());\n  int compute() {\n"
         "    print('Cache.compute');\n    return 0;\n  }\n}\n",
         "compute", 4, false, false, false, false, "lib.redirection_call", "lib.redirection_call.Cache.compute", true},
        {"lib/super_arguments_call.dart",
         "class Base {\n  final int size;\n  Base(this.size);\n}\n\nclass Cache extends Base {\n"
         "  Cache(int Function() compute) : super(compute());\n  int compute() {\n"
         "    print('Cache.compute');\n    return 0;\n  }\n}\n",
         "compute", 7, false, false, false, false, "lib.super_arguments_call", "lib.super_arguments_call.Cache.compute", true},
        {"lib/assert_call.dart",
         "class Cache {\n  Cache(bool Function() compute) : assert(compute());\n"
         "  bool compute() {\n    print('Cache.compute');\n    return true;\n  }\n}\n",
         "compute", 2, false, false, false, false, "lib.assert_call", "lib.assert_call.Cache.compute", true},
        {"lib/superinit.dart",
         "class B {\n  final int Function() f;\n  B(int Function() helper) : f = helper;\n}\n\n"
         "class C extends B {\n  static int helper() {\n    print('C.helper');\n    return 1;\n"
         "  }\n\n  final int y;\n  C(super.helper) : y = helper() {\n    print('body');\n  }\n}\n",
         "helper", 13, false, false, false, false, "lib.superinit", "lib.superinit.C.helper", true},
    };
    ASSERT_TRUE(sb_dart_none_on_both("class_level", in, SB_NFILES(in)));
    PASS();
}

/* The shape whose walk overflows, with usages beside it: a module-scope read
 * of an enum's value, two reads inside a function and a module-scope tear-off
 * of a top-level function; then a static method whose optional parameter's
 * default holds a closure with a local function, whose own default holds the
 * next, `levels` deep (source the Dart analyzer rejects and the indexer
 * reads), and a static method calling the class's method. */
static void sb_dart_overflow_source(char *buf, size_t cap, int levels) {
    int n = snprintf(buf, cap,
                     "enum Color { red }\nfinal shade = Color.red;\nColor pick() => Color.red;\n"
                     "void top() {}\nfinal tear = top;\n\nclass K {\n  static void helper() {}\n"
                     "  static void m(void Function() helper, ");
    for (int i = 0; i < levels && n > 0 && (size_t)n < cap; i++) {
        n += snprintf(buf + n, cap - (size_t)n, "[Object f%d = () { void g%d(", i, i);
    }
    for (int i = 0; i < levels && n > 0 && (size_t)n < cap; i++) {
        n += snprintf(buf + n, cap - (size_t)n, ") {} }]");
    }
    if (n > 0 && (size_t)n < cap) {
        (void)snprintf(buf + n, cap - (size_t)n,
                       ") {\n    helper();\n  }\n  static void n() {\n    helper();\n  }\n}\n");
    }
}

/* A walk whose lexical tracking fails keeps what main keeps on any such
 * failure, pinned here on both routes, each route asserted (55 more files
 * carry the parallel one). At sixteen signatures nested in signatures the
 * walk holds: the class's call is the row's answer and the file draws its
 * four usage edges.
 * At seventeen it gives the tracking up: no call is the row's answer, the
 * class's call keeps the name chain's edge, and of the usage edges only the
 * module-scope one to a target that is no function, method, constructor or
 * class stays; the reads inside a function and the module-scope tear-off of a
 * function go. */
TEST(site_bind_dart_failed_walk_keeps_what_main_keeps) {
    int ok = 1;
    for (int levels = 16; levels <= 17; levels++) {
        bool failed = levels > 16;
        char source[2048];
        sb_dart_overflow_source(source, sizeof(source), levels);
        const sb_src_t files[] = {{"bin/main.dart", source}};
        char prefix[64];
        snprintf(prefix, sizeof(prefix), "sb_dart_overflow%d", levels);
        char *tmp = th_mktempdir(prefix);
        if (!tmp) {
            ok = 0;
            break;
        }
        char dir[512];
        char seq[512];
        char par[512];
        snprintf(dir, sizeof(dir), "%s/app", tmp);
        snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
        snprintf(par, sizeof(par), "%s/par.db", tmp);
        int indexed = sb_dart_write(dir, files, 1, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
        ok &= indexed;
        const char *dbs[2] = {seq, par};
        for (int r = 0; indexed && r < 2; r++) {
            char venue[64];
            snprintf(venue, sizeof(venue), "%d levels %s", levels, r ? "parallel" : "sequential");
            if (failed) {
                ok &= sb_dart_none(dbs[r], venue);
                ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.K.n", "bin.main.K.helper",
                                "unique_name");
            } else {
                ok &= sb_dart_proven(dbs[r], venue, "bin.main.K.n", "bin.main.K.helper");
                ok &= sb_dart_answers(dbs[r]) == 1;
            }
            ok &= sb_expect(dbs[r], venue, "USAGE", "bin.main", "bin.main.Color.red", "*");
            ok &= sb_expect(dbs[r], venue, "USAGE", "bin.main.pick", "bin.main.Color",
                            failed ? NULL : "*");
            ok &= sb_expect(dbs[r], venue, "USAGE", "bin.main.pick", "bin.main.Color.red",
                            failed ? NULL : "*");
            ok &=
                sb_expect(dbs[r], venue, "USAGE", "bin.main", "bin.main.top", failed ? NULL : "*");
        }
        th_cleanup(tmp);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* A name read as a receiver (`size` in `size.toString()`, a tear-off) is no
 * call of the method of that name (#3074): the clean extraction records no
 * call named after it, and on both routes no CALLS edge of any strategy runs
 * from the caller to the method, although the class declares one. */
TEST(site_bind_dart_receiver_named_has_no_answer) {
    static const char text[] =
        "class Job {\n  int size() => 1;\n  void run() {\n    size.toString();\n  }\n}\n";
    CBMFileResult *r = cbm_extract_file(text, (int)strlen(text), CBM_LANG_DART, "t",
                                        "lib/receiver.dart", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    bool clean = !r->has_error && !r->tree_has_error && !r->parse_incomplete;
    bool recorded = sb_dart_call_at(r, "size", 4) != NULL;
    cbm_free_result(r);
    ASSERT_TRUE(clean);
    ASSERT_FALSE(recorded);

    const sb_src_t files[] = {{"lib/receiver.dart", text}};
    char *tmp = th_mktempdir("sb_dart_receiver");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char seq[512];
    char par[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
    snprintf(par, sizeof(par), "%s/par.db", tmp);
    int ok = sb_dart_write(dir, files, 1, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
    if (ok) {
        ok &= sb_expect(seq, "sequential", "CALLS", "lib.receiver.Job.run",
                        "lib.receiver.Job.size", NULL);
        ok &= sb_expect(par, "parallel", "CALLS", "lib.receiver.Job.run",
                        "lib.receiver.Job.size", NULL);
    }
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* A file whose tree has an error anywhere gets no answer, though the call
 * parses cleanly: a stray brace after the class, a broken function after
 * it, a broken member inside it, and a broken header of another class,
 * whose error the extraction counts as recovered by that class's definition
 * (parse_incomplete stays false: only the tree's own flag withholds that
 * file). */
TEST(site_bind_dart_parse_error_has_no_answer) {
    static const sb_dart_abstain_t in[] = {
        {"lib/brace.dart", "class Job {\n  void helper() {}\n  void run() => helper();\n}\n}\n",
         "helper", 3, false, false, true, true, "lib.brace.Job.run", "lib.brace.Job.helper", false},
        {"lib/broken.dart",
         "class Job {\n  void helper() {}\n  void run() => helper();\n}\n\nvoid broken( {}\n",
         "helper", 3, false, false, true, true, "lib.broken.Job.run", "lib.broken.Job.helper",
         false},
        {"lib/member.dart",
         "class Job {\n  void helper() {}\n  void run() => helper();\n  new Job.make();\n}\n",
         "helper", 3, false, false, true, true, "lib.member.Job.run", "lib.member.Job.helper",
         false},
        {"lib/header.dart",
         "class Job {\n  void helper() {}\n  void run() => helper();\n}\n\n"
         "class Other<T,, U> {\n  void f() {}\n}\n",
         "helper", 3, false, false, true, false, "lib.header.Job.run", "lib.header.Job.helper",
         false}};
    ASSERT_TRUE(sb_dart_abstains("parse", in, SB_NFILES(in)));
    PASS();
}

/* ── Dart: the checks on hand-made records ───────────────────────────── */

/* A class p.a.Job on lines 1 to 10 declaring the Methods helper and run, and
 * a bare call of helper on line 5 inside run: the row proves it. Each case
 * below breaks one fact, which only its own check reads. */
typedef struct {
    cbm_gbuf_t *gb;
    CBMDefinition *backing; /* defs.items points into it */
    CBMCall call;
    CBMFileResult r;
    CBMLanguage lang;
} sb_dart_world_t;

enum { SB_WORLD_DEFS = 4 };

static int sb_dart_world(sb_dart_world_t *w, const char *helper_label) {
    memset(w, 0, sizeof(*w));
    w->lang = CBM_LANG_DART;
    w->gb = cbm_gbuf_new("p", "/tmp/p");
    w->backing = calloc(SB_WORLD_DEFS, sizeof(CBMDefinition));
    if (!w->gb || !w->backing) {
        return -1;
    }
    cbm_gbuf_upsert_node(w->gb, "Class", "Job", "p.a.Job", "a.dart", 1, 10, "{}");
    cbm_gbuf_upsert_node(w->gb, helper_label, "helper", "p.a.Job.helper", "a.dart", 2, 2, "{}");
    cbm_gbuf_upsert_node(w->gb, "Method", "run", "p.a.Job.run", "a.dart", 3, 3, "{}");
    w->backing[0] = (CBMDefinition){.name = "Job",
                                    .qualified_name = "p.a.Job",
                                    .label = "Class",
                                    .start_line = 1,
                                    .end_line = 10};
    w->backing[1] = (CBMDefinition){.name = "helper",
                                    .qualified_name = "p.a.Job.helper",
                                    .label = "Method",
                                    .parent_class = "p.a.Job",
                                    .start_line = 2,
                                    .end_line = 2};
    w->backing[2] = (CBMDefinition){.name = "run",
                                    .qualified_name = "p.a.Job.run",
                                    .label = "Method",
                                    .parent_class = "p.a.Job",
                                    .start_line = 3,
                                    .end_line = 3};
    w->r.defs.items = w->backing;
    w->r.defs.count = 3;
    w->call.callee_name = "helper";
    w->call.enclosing_func_qn = "p.a.Job.run";
    w->call.start_line = 5;
    w->call.enclosing_class = 1;
    w->r.calls.items = &w->call;
    w->r.calls.count = 1;
    return 0;
}

static void sb_dart_world_free(sb_dart_world_t *w) {
    cbm_gbuf_free(w->gb);
    free(w->backing);
}

/* The answer at the world's call. */
static cbm_site_answer_t sb_dart_ask(sb_dart_world_t *w) {
    const cbm_gbuf_node_t *source = cbm_gbuf_find_by_qn(w->gb, "p.a.Job.run");
    cbm_site_memo_t *memo = NULL;
    cbm_site_file_t sf;
    cbm_pipeline_site_bind_begin(&sf, NULL, w->gb, "a.dart", w->lang, &w->r, &memo, NULL);
    cbm_site_answer_t a = cbm_pipeline_site_bind_call(&sf, &w->call, source);
    cbm_pipeline_site_bind_end(&sf, w->gb);
    cbm_pipeline_site_memo_free(memo);
    return a;
}

/* One case's answer must be `want`: 1, or 0 after printing the case. */
static int sb_dart_hand(const char *name, cbm_site_answer_t a, cbm_site_verdict_t want) {
    if (a.verdict == want) {
        return 1;
    }
    printf("\n  hand-made %s: verdict %d (%s), want %d\n", name, (int)a.verdict,
           a.res.qualified_name ? a.res.qualified_name : "-", (int)want);
    return 0;
}

/* The proven answer: the Method's node, `import_scope` at 0.95, one
 * candidate. */
TEST(site_bind_dart_proven_answer_shape) {
    sb_dart_world_t w;
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    cbm_site_answer_t a = sb_dart_ask(&w);
    ASSERT_EQ(a.verdict, CBM_SITE_PROVEN);
    ASSERT_NOT_NULL(a.target);
    ASSERT_STR_EQ(a.target->qualified_name, "p.a.Job.helper");
    ASSERT_STR_EQ(a.res.qualified_name, "p.a.Job.helper");
    ASSERT_STR_EQ(a.res.strategy, "import_scope");
    ASSERT_TRUE(a.res.confidence > 0.9499 && a.res.confidence < 0.9501);
    ASSERT_EQ(a.res.candidate_count, 1);
    sb_dart_world_free(&w);
    PASS();
}

/* Each fact the row reads, broken alone, withholds the answer. */
TEST(site_bind_dart_each_check_withholds) {
    int ok = 1;
    sb_dart_world_t w;

    /* the class fact's zero stands for the whole record: here the index
     * before the definitions would name a class */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.r.defs.items = w.backing + 1; /* helper, run; items[-1] is the class */
    w.r.defs.count = 2;
    w.call.enclosing_class = CBM_CALL_CLASS_UNKNOWN;
    ok &= sb_dart_hand("no class fact", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* each parse flag */
    for (int flag = 0; flag < 3; flag++) {
        ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
        w.r.has_error = flag == 0;
        w.r.parse_incomplete = flag == 1;
        w.r.tree_has_error = flag == 2;
        static const char *const names[] = {"has_error", "parse_incomplete", "tree_has_error"};
        ok &= sb_dart_hand(names[flag], sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
        sb_dart_world_free(&w);
    }

    /* not bare; locally bound */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.call.callee_not_bare = true;
    ok &= sb_dart_hand("not bare", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.call.callee_is_locally_bound = true;
    ok &= sb_dart_hand("locally bound", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* the index points past the definitions, at memory that holds a class */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.backing[3] = w.backing[0];
    w.r.defs.items = w.backing + 1; /* helper, run; items[2] is the class */
    w.r.defs.count = 2;
    w.call.enclosing_class = 3;
    ok &= sb_dart_hand("index past the definitions", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* the indexed definition is no class-like one */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.backing[0].label = "Function";
    ok &= sb_dart_hand("not class-like", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* the call lies outside the class's lines, after and before */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.call.start_line = 11;
    ok &= sb_dart_hand("after the class", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.backing[0].start_line = 6;
    ok &= sb_dart_hand("before the class", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* the class's member of the name is no Method definition (its node is) */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.backing[1].label = "Field";
    ok &= sb_dart_hand("member not a Method", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* two Methods of the name */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.backing[3] = w.backing[1];
    w.r.defs.count = 4;
    ok &= sb_dart_hand("two Methods of the name", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* the graph's node of that QN is no Method */
    ASSERT_EQ(sb_dart_world(&w, "Field"), 0);
    ok &= sb_dart_hand("node not a Method", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    /* another language's record with the same facts */
    ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
    w.lang = CBM_LANG_KOTLIN;
    ok &= sb_dart_hand("not Dart", sb_dart_ask(&w), CBM_SITE_NO_ANSWER);
    sb_dart_world_free(&w);

    ASSERT_TRUE(ok);
    PASS();
}

/* "Outside any class-like declaration" and "inside one without a
 * definition" withhold the answer even where the file has that many
 * definitions, so the reserved values never read as an index. */
TEST(site_bind_dart_reserved_class_values_withhold) {
    enum { MANY = 0xFFFF };
    int ok = 1;
    static const uint16_t facts[] = {CBM_CALL_CLASS_UNDEFINED, CBM_CALL_CLASS_NONE};
    for (int k = 0; k < 2; k++) {
        sb_dart_world_t w;
        ASSERT_EQ(sb_dart_world(&w, "Method"), 0);
        CBMDefinition *many = calloc(MANY, sizeof(CBMDefinition));
        ASSERT_NOT_NULL(many);
        many[0] = w.backing[1];            /* helper */
        many[1] = w.backing[2];            /* run */
        many[facts[k] - 1] = w.backing[0]; /* the index the value would name */
        w.r.defs.items = many;
        w.r.defs.count = MANY;
        w.call.enclosing_class = facts[k];
        ok &= sb_dart_hand(k ? "outside any class" : "class without a definition", sb_dart_ask(&w),
                           CBM_SITE_NO_ANSWER);
        free(many);
        sb_dart_world_free(&w);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* ── Dart: incremental and growth ────────────────────────────────────── */

/* An edit inside a method body answers incrementally as a fresh index
 * does. */
TEST(site_bind_dart_incremental_equals_full) {
    static const sb_src_t files[] = {
        {"bin/main.dart", "import 'package:app/tools.dart';\n\nclass Job {\n"
                          "  void helper() => print('Job.helper');\n"
                          "  void other() => print('Job.other');\n  void run() => helper();\n}\n\n"
                          "void main() {\n  Job().run();\n}\n"},
        {"lib/tools.dart", SB_DART_TOOLS}};
    char *tmp = th_mktempdir("sb_dart_incr");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_dart_write(dir, files, SB_NFILES(files), 0), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_dart_proven(inc_db, "full", "bin.main.Job.run", "bin.main.Job.helper"));

    ASSERT_EQ(th_write_file(TH_PATH(dir, "bin/main.dart"),
                            "import 'package:app/tools.dart';\n\nclass Job {\n"
                            "  void helper() => print('Job.helper');\n"
                            "  void other() => print('Job.other');\n"
                            "  void run() {\n    helper();\n    other();\n  }\n}\n\n"
                            "void main() {\n  Job().run();\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "method body edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_TRUE(sb_dart_proven(inc_db, "incremental", "bin.main.Job.run", "bin.main.Job.helper"));
    ASSERT_TRUE(sb_dart_proven(inc_db, "incremental", "bin.main.Job.run", "bin.main.Job.other"));
    th_cleanup(tmp);
    PASS();
}

/* One file: a class of `m` methods (run among them) whose run makes `n`
 * bare calls to the others. Indexes it on the sequential route, asserted, and
 * returns the row's work and the number of its answers. */
static int sb_dart_growth(int n, int m, uint64_t *steps, int *answers) {
    size_t cap = (size_t)(n + m) * 32 + 64;
    char *src = malloc(cap);
    if (!src) {
        return -1;
    }
    size_t len = (size_t)snprintf(src, cap, "class Big {\n");
    for (int i = 0; i < m - 1; i++) {
        len += (size_t)snprintf(src + len, cap - len, "  void m%d() {}\n", i);
    }
    len += (size_t)snprintf(src + len, cap - len, "  void run() {\n");
    for (int i = 0; i < n; i++) {
        len += (size_t)snprintf(src + len, cap - len, "    m%d();\n", i % (m - 1));
    }
    snprintf(src + len, cap - len, "  }\n}\n");
    char *tmp = th_mktempdir("sb_dart_growth");
    int rc = -1;
    if (tmp) {
        char dir[512];
        char db[512];
        snprintf(dir, sizeof(dir), "%s/app", tmp);
        snprintf(db, sizeof(db), "%s/g.db", tmp);
        const sb_src_t files[] = {{"lib/big.dart", src}};
        if (sb_dart_write(dir, files, 1, 0) == 0) {
            cbm_pipeline_site_bind_test_dart_steps_reset();
            rc = sb_index_route(dir, db, TEST_ROUTE_SEQUENTIAL);
            *steps = cbm_pipeline_site_bind_test_dart_steps();
            *answers = sb_dart_answers(db);
        }
        th_cleanup(tmp);
    }
    free(src);
    return rc;
}

/* The row's work is one step per Method taken into the file's table and one
 * per call looked up: n + m at two sizes, where a scan of the definitions
 * per call would take n * m. */
TEST(site_bind_dart_work_is_calls_plus_methods) {
    static const int sizes[][2] = {{300, 100}, {600, 200}};
    for (int k = 0; k < 2; k++) {
        int n = sizes[k][0];
        int m = sizes[k][1];
        uint64_t steps = 0;
        int answers = -1;
        ASSERT_EQ(sb_dart_growth(n, m, &steps, &answers), 0);
        printf("\n  n %d, m %d: steps %llu, answers %d\n", n, m, (unsigned long long)steps,
               answers);
        ASSERT_EQ(steps, (uint64_t)(n + m));
        ASSERT_EQ(answers, m - 1);
    }
    PASS();
}

SUITE(site_bind) {
    RUN_TEST(site_bind_protobuf_never_proven_where_protoc_rejects);
    RUN_TEST(site_bind_protobuf_enclosing_message_decides_first);
    RUN_TEST(site_bind_protobuf_rpc_type_a_method_hides_is_never_proven);
    RUN_TEST(site_bind_language_without_row_answers_nothing);
    RUN_TEST(site_bind_protobuf_reference_binds_what_protoc_resolves);
    RUN_TEST(site_bind_protobuf_incremental_equals_full);
    RUN_TEST(site_bind_seam_answers_agree_on_both_routes);
}

/* The Dart answers: a suite of their own, so that each language's tests
 * of the hook stay within one suite's time. */
SUITE(site_bind_dart) {
    RUN_TEST(site_bind_dart_proven_answer_shape);
    RUN_TEST(site_bind_dart_each_check_withholds);
    RUN_TEST(site_bind_dart_reserved_class_values_withhold);
    RUN_TEST(site_bind_dart_own_method_is_proven);
    RUN_TEST(site_bind_dart_other_shapes_stay);
    RUN_TEST(site_bind_dart_locally_bound_has_no_answer);
    RUN_TEST(site_bind_dart_class_level_code_has_no_answer);
    RUN_TEST(site_bind_dart_failed_walk_keeps_what_main_keeps);
    RUN_TEST(site_bind_dart_receiver_named_has_no_answer);
    RUN_TEST(site_bind_dart_parse_error_has_no_answer);
    RUN_TEST(site_bind_dart_incremental_equals_full);
    RUN_TEST(site_bind_dart_work_is_calls_plus_methods);
}
