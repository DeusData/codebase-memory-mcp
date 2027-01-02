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
#include "foundation/compat_thread.h"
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

/* ── The Scala row ───────────────────────────────────────────────────── */

/* Each call's target was decided by scalac 2.11.12 -Xprint:typer. */
static const char *const SB_SCALA[][2] = {
    {"src/a/b/Util.scala",
     "package a.b\n\nobject Util {\n  def helper(x: Int): Int = x + 1\n"
     "  def twice(x: Int): Int = helper(helper(x))\n  def shared(x: Int): Int = x\n}\n\n"
     "class Thing(val n: Int) {\n  def show: String = n.toString\n}\n\nobject Thing {\n"
     "  def make(n: Int): Thing = new Thing(n)\n}\n\ncase class Box(w: Int)\n"},
    {"src/x/y/Other.scala", "package x.y\n\nobject Other {\n  def helper(x: Int): Int = x * 2\n"
                            "  def shared(x: Int): Int = x * 3\n}\n"},
    {"src/c/Tools.scala", "package c\n\nobject Tools {\n  def tool(): Int = 7\n"
                          "  def shared(x: Int): Int = x * 5\n}\n"},
    /* explicit import over wildcard (helper: Other's), wildcard (twice,
     * shared: Util's), a renaming import (B is Box), a package mate (Tools),
     * a local definition and an import inside a body (no answer), a
     * template with an outside supertype (possible) */
    {"src/c/Main.scala",
     "package c\n\nimport a.b.Util._\nimport x.y.Other.helper\nimport a.b.{Thing, Box => B}\n\n"
     "object Main {\n  def run(): Int = {\n    val t = Thing.make(3)\n    val b = B(2)\n"
     "    helper(t.n) + twice(1) + shared(2) + Tools.tool()\n  }\n  def local(): Int = {\n"
     "    def twice(y: Int): Int = y\n    twice(5)\n  }\n  def nested(): Int = {\n"
     "    import x.y.Other._\n    shared(4)\n  }\n}\n\nobject Runner extends App {\n"
     "  val r = twice(3)\n}\n"},
    /* a template's own member over a wildcard import: main's chain names the
     * import's (Util.helper, Util.twice), scalac the member */
    {"src/c/Shadow.scala",
     "package c\n\nimport a.b.Util._\n\nobject Shadow {\n  def helper(x: Int): Int = x - 1\n"
     "  def run(): Int = helper(1) + twice(2)\n}\n\nclass K {\n  def twice(x: Int): Int = x\n"
     "  def go(): Int = twice(3) + shared(1)\n}\n\nobject Lone {\n  def make(n: Int): Int = n\n"
     "  def go(): Int = make(1)\n}\n"},
    /* a package object's member, a chained package clause */
    {"src/a/b/util/package.scala", "package a.b\n\npackage object util {\n  def pkgFn(): Int = 11\n}\n"},
    {"src/a/b/util/U.scala", "package a.b.util\n\nobject U {\n  def go(): Int = pkgFn()\n}\n"},
    {"src/a/top/AObj.scala", "package a\n\nobject AObj {\n  def foo(): Int = 13\n}\n"},
    {"src/a/b/Chain.scala",
     "package a\npackage b\n\nobject Chain {\n  def go(): Int = AObj.foo() + Util.helper(1)\n}\n"},
    /* scalac 2.11.12 and Scala 3.3.4 agree on these unless noted (typed trees and
     * bytecode calls) */
    {"src/r/s/Lib.scala", "package r.s\n\nobject Lib {\n  def alpha(): Int = 1\n"
                          "  def beta(): Int = 2\n  def gamma(): Int = 3\n}\n"},
    {"src/t/Alt.scala", "package t\n\nobject Alt {\n  def alpha(): Int = 10\n  def beta(): Int = 20\n"
                        "  def make(): Int = 30\n}\n\nobject Mk {\n  def apply(n: Int): Int = n\n}\n"},
    /* a renamed selector hides its name (alpha: Alt's), `X => _` hides it from
     * the group's wildcard (beta: Alt's), an import inside a body starts at
     * its position (late: gamma before it is Lib's, alpha after it is not
     * answered), a companion's members are not in the class body (make: Alt's) */
    {"src/t/Use.scala",
     "package t\n\nimport t.Alt._\nimport r.s.Lib.{alpha => a1, beta => _, _}\n\nobject Use {\n"
     "  def go(): Int = alpha() + beta() + gamma() + a1() + Mk(3)\n  def late(): Int = {\n"
     "    val x = gamma()\n    import r.s.Lib.alpha\n    x + alpha()\n  }\n}\n\nclass Comp {\n"
     "  def go(): Int = make() + Comp.make()\n}\n\nobject Comp {\n  def make(): Int = 40\n}\n"},
    /* a template's member over an explicit import, the innermost template
     * first, the file's own object, a template's member over the file's own */
    {"src/t/Own.scala",
     "package t\n\nimport r.s.Lib.gamma\n\nobject Own {\n  def gamma(): Int = 5\n"
     "  def go(): Int = gamma()\n  object Inner {\n    def gamma(): Int = 6\n"
     "    def go(): Int = gamma()\n  }\n}\n\nobject Lone2 {\n  def go(): Int = Own.go()\n}\n\n"
     "object Holder {\n  object Own {\n    def go(): Int = 7\n  }\n  def go(): Int = Own.go()\n}\n"},
    {"src/w/Pk.scala", "package w\n\nobject Pk {\n  object Alt {\n    def alpha(): Int = 99\n  }\n"
                       "  object AObj {\n    def foo(): Int = 98\n  }\n}\n"},
    /* a chained clause sees its outer package's package object over the
     * prelude; a single clause does not (Predef.println: no answer) */
    {"src/a2/package.scala", "package object a2 {\n  def println(x: Any): Unit = ()\n}\n"},
    {"src/a2/inner/PI.scala",
     "package a2\npackage inner\n\nobject PI {\n  def go(): Unit = println(\"x\")\n}\n"},
    {"src/a2/inner2/PJ.scala",
     "package a2.inner2\n\nobject PJ {\n  def go(): Unit = println(\"y\")\n}\n"},
    /* the inner package of a chain first; a wildcard import over the outer
     * package's member from another file */
    {"src/a/Dup.scala", "package a\n\nobject Dup {\n  def v(): Int = 1\n}\n"},
    {"src/a/b/Dup.scala", "package a.b\n\nobject Dup {\n  def v(): Int = 2\n}\n"},
    {"src/a/b/Chain2.scala", "package a\npackage b\n\nobject Chain2 {\n  def go(): Int = Dup.v()\n}\n"},
    {"src/a/b/Chain3.scala",
     "package a\npackage b\n\nimport w.Pk._\n\nobject Chain3 {\n  def go(): Int = AObj.foo()\n}\n"},
    /* Scala 3 only (3.3.4): a top-level definition, a given import (which
     * names it binds is not read), an export (its forwarders are not read) */
    {"src3/s3/Top.scala",
     "package s3\n\ndef topFn(): Int = 1\n\nobject Lib3 {\n  def alpha(): Int = 2\n"
     "  def beta(): Int = 3\n}\n\nobject Gv {\n  given gi: Int = 4\n  def plain(): Int = 5\n}\n"},
    {"src3/s3/Use3.scala",
     "package s3\n\nimport s3.Gv.given\n\nobject Ex {\n  export Lib3.*\n"
     "  def go(): Int = alpha() + topFn()\n}\n\nobject Use3 {\n"
     "  def go(): Int = topFn() + Ex.beta() + Lib3.beta()\n}\n"},
    {"src3/u3/Far.scala", "package u3\n\nimport s3.topFn\n\nobject Far {\n  def go(): Int = topFn()\n}\n"},
};

/* The layer drew no import_scope edge here (main's chain may have one). */
static int sb_not_scope(const char *db, const char *venue, const char *src, const char *tgt) {
    char got[64];
    int n = sb_edge(db, "CALLS", src, tgt, got, sizeof(got));
    if (n <= 0 || strcmp(got, "import_scope") != 0) {
        return 1;
    }
    printf("\n  [%s] CALLS %s -> %s: want no proven answer, have %d edge(s), strategy '%s'\n", venue,
           src, tgt, n, got);
    return 0;
}

/* No answer of the layer: no edge with either of its strategies (main's
 * chain may draw one). */
static int sb_no_layer(const char *db, const char *venue, const char *src, const char *tgt) {
    char got[64];
    int n = sb_edge(db, "CALLS", src, tgt, got, sizeof(got));
    if (n <= 0 || strncmp(got, "import_scope", strlen("import_scope")) != 0) {
        return 1;
    }
    printf("\n  [%s] CALLS %s -> %s: want no answer of the layer, have %d edge(s), strategy '%s'\n",
           venue, src, tgt, n, got);
    return 0;
}

/* Main's edge alone: one edge, with none of the layer's strategies. */
static int sb_main_only(const char *db, const char *venue, const char *src, const char *tgt) {
    char got[64];
    int n = sb_edge(db, "CALLS", src, tgt, got, sizeof(got));
    if (n == 1 && strncmp(got, "import_scope", strlen("import_scope")) != 0) {
        return 1;
    }
    printf("\n  [%s] CALLS %s -> %s: want main's edge alone, have %d edge(s), strategy '%s'\n",
           venue, src, tgt, n, got);
    return 0;
}

/* A possible answer: one edge, by main's chain or the layer's own, not proven. */
static int sb_possible(const char *db, const char *venue, const char *src, const char *tgt) {
    char got[64];
    int n = sb_edge(db, "CALLS", src, tgt, got, sizeof(got));
    if (n == 1 && strcmp(got, "import_scope") != 0) {
        return 1;
    }
    printf("\n  [%s] CALLS %s -> %s: want one edge not proven, have %d edge(s), strategy '%s'\n",
           venue, src, tgt, n, got);
    return 0;
}


/* The parallel route takes more than MIN_FILES_FOR_PARALLEL (50) files and
 * more than one worker (pipeline.c). */
enum { SB_PARALLEL_MIN_FILES = 50 };

/* `n` one-object Scala files under src/pad. */
static int sb_pad_scala(const char *dir, int n) {
    for (int i = 0; i < n; i++) {
        char rel[64];
        char body[128];
        snprintf(rel, sizeof(rel), "src/pad/P%02d.scala", i);
        snprintf(body, sizeof(body), "package pad\n\nobject P%02d {\n  def v(): Int = %d\n}\n", i, i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return -1;
        }
    }
    return 0;
}

/* The File nodes of an index. */
static int sb_file_count(const char *db) {
    sqlite3 *h = NULL;
    int n = -1;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK) {
        sqlite3_stmt *st = NULL;
        if (sqlite3_prepare_v2(h, "SELECT count(*) FROM nodes WHERE label = 'File'", -1, &st, NULL) ==
                SQLITE_OK &&
            sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
        sqlite3_finalize(st);
    }
    sqlite3_close(h);
    return n;
}

/* Index `repo` with four workers on the parallel route: -1 (printed) when the
 * run did not take it. */
static int sb_index_parallel(const char *repo, const char *db) {
    if (sb_index(repo, db, 4, NULL) != 0) {
        return -1;
    }
    int workers = cbm_pipeline_worker_count_test_last();
    int files = sb_file_count(db);
    if (workers <= 1 || files <= SB_PARALLEL_MIN_FILES) {
        printf("\n  %s: not the parallel route (%d workers, %d files)\n", repo, workers, files);
        return -1;
    }
    return 0;
}

static int sb_write_scala(const char *dir, int pad) {
    for (size_t i = 0; i < sizeof(SB_SCALA) / sizeof(SB_SCALA[0]); i++) {
        if (th_write_file(TH_PATH(dir, SB_SCALA[i][0]), SB_SCALA[i][1]) != 0) {
            return -1;
        }
    }
    for (int i = 0; i < pad; i++) {
        char rel[64];
        char body[128];
        snprintf(rel, sizeof(rel), "src/pad/P%02d.scala", i);
        snprintf(body, sizeof(body), "package pad\n\nobject P%02d {\n  def v(): Int = %d\n}\n", i, i);
        if (th_write_file(TH_PATH(dir, rel), body) != 0) {
            return -1;
        }
    }
    return 0;
}

static int sb_check_scala(const char *db, const char *venue) {
    int ok = 1;
    /* a template's own member, where main's chain named the import's */
    ok &= sb_expect(db, venue, "CALLS", "Shadow.run", "Shadow.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Shadow.run", "Util.helper", NULL);
    ok &= sb_expect(db, venue, "CALLS", "K.go", "K.twice", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "K.go", "Util.twice", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Shadow.run", "Util.twice", "import_scope");
    /* precedence: explicit import, wildcard, rename, package mate, Q.m */
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Other.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Util.twice", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Util.shared", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Util.Box", "import_scope");
    /* a companion object is its own node (Thing#object) */
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Thing#object.make", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Main.run", "Tools.tool", "import_scope");
    /* a package object's member, a chained clause's outer package */
    ok &= sb_expect(db, venue, "CALLS", "U.go", "package.pkgFn", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Chain.go", "AObj.foo", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Chain.go", "Util.helper", "import_scope");
    /* hiding, renaming, a package mate's apply, an import's position */
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Alt.Alt.alpha", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Alt.Alt.beta", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Lib.Lib.gamma", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Lib.Lib.alpha", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Lib.Lib.beta", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Use.go", "Alt.Mk", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Use.late", "Lib.Lib.gamma", "import_scope");
    ok &= sb_not_scope(db, venue, "Use.late", "Lib.Lib.alpha");
    ok &= sb_not_scope(db, venue, "Use.late", "Alt.Alt.alpha");
    /* the companion's make is not in the class body; Comp.make is (the
     * companion object, its own node: Comp#object) */
    ok &= sb_expect(db, venue, "CALLS", "Comp.go", "Alt.Alt.make", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Comp.go", "Comp#object.make", "import_scope");
    /* templates first, innermost first; the file's own object */
    ok &= sb_expect(db, venue, "CALLS", "Own.Own.go", "Own.Own.gamma", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Own.Own.go", "Lib.Lib.gamma", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Inner.go", "Inner.gamma", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Lone2.go", "Own.Own.go", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Holder.go", "Holder.Own.go", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Holder.go", "Own.Own.go", NULL);
    /* a chain's outer package object over the prelude; a single clause's
     * prelude call is no answer */
    ok &= sb_expect(db, venue, "CALLS", "PI.go", "a2.package.println", "import_scope");
    ok &= sb_not_scope(db, venue, "PJ.go", "a2.package.println");
    /* the inner package first; a wildcard over the outer package's member */
    ok &= sb_expect(db, venue, "CALLS", "Chain2.go", "b.Dup.Dup.v", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Chain2.go", "a.Dup.Dup.v", NULL);
    ok &= sb_expect(db, venue, "CALLS", "Chain3.go", "Pk.AObj.foo", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Chain3.go", "AObj.AObj.foo", NULL);
    /* Scala 3: an explicit import of a top-level definition is proven; a
     * given import or an export further in leaves a package mate possible;
     * an exported member is not answered */
    ok &= sb_expect(db, venue, "CALLS", "Far.go", "Top.topFn", "import_scope");
    ok &= sb_possible(db, venue, "Use3.go", "Top.topFn");
    ok &= sb_possible(db, venue, "Use3.go", "Lib3.beta");
    ok &= sb_possible(db, venue, "Ex.go", "Top.topFn");
    ok &= sb_not_scope(db, venue, "Ex.go", "Lib3.alpha");
    /* not answered: a local definition, an import inside a body (main's
     * chain decides, its edge stays as it was); a template with an outside
     * supertype (possible: main names the same target, nothing added) */
    char strategy[64];
    int kept = 1;
    int n = sb_edge(db, "CALLS", "Main.local", "Util.twice", strategy, sizeof(strategy));
    kept &= n == 1 && strncmp(strategy, "import_scope", 12) != 0;
    n = sb_edge(db, "CALLS", "Main.nested", "Util.shared", strategy, sizeof(strategy));
    kept &= n == 1 && strncmp(strategy, "import_scope", 12) != 0;
    n = sb_edge(db, "CALLS", "c.Main", "Util.twice", strategy, sizeof(strategy));
    kept &= n == 1 && strncmp(strategy, "import_scope", 12) != 0;
    if (!kept) {
        printf("\n  [%s] a not-answered site changed\n", venue);
    }
    return ok & kept;
}

/* Scala calls bind by the language's precedence, on both routes. */
TEST(site_bind_scala_calls_bind_by_precedence) {
    char *tmp = th_mktempdir("sb_scala");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 55), 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_check_scala(seq_db, "sequential") & sb_check_scala(par_db, "parallel");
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

/* A class and its companion object are two nodes (Thing, Thing#object).
 * scalac 2.11.12 and 3.3.4, on these shapes: `new X(..)` constructs the
 * class; `X.m(..)` is the object's member; `X(..)` is
 * the companion's apply (a case class's synthetic one too), where main names
 * the class. The layer draws the class for `new`, the object's member for
 * `X.m`, the case class (main's target, no companion node) for `Pt(..)`, and
 * leaves `Q(..)`, `Holder.Inner(..)` and, inside a trait, `Owner.Mark(..)` of
 * a class with a companion object to main: it answers only where main agrees
 * or draws nothing. Both routes. */
static const char *const SB_SCALA_TWIN[][2] = {
    {"src/p/Thing.scala", "package p\n\nclass Thing(val n: Int) {\n  def show: String = n.toString\n}\n\n"
                          "object Thing {\n  def make(n: Int): Thing = new Thing(n)\n}\n"},
    {"src/q/TwinMain.scala", "package q\n\nimport p.Thing\n\nobject TwinMain {\n"
                         "  def run(): Int = Thing.make(1).n\n  def build(): Thing = new Thing(2)\n}\n"},
    {"src/k/Shapes.scala", "package k\n\ncase class Pt(x: Int)\n\nclass Q(val x: Int)\n\nobject Q {\n"
                           "  def apply(x: Int): Q = new Q(x)\n}\n\nclass R(val x: Int)\n\nobject Holder {\n"
                           "  class Inner(val x: Int)\n  object Inner {\n"
                           "    def apply(x: Int): Inner = new Inner(x)\n  }\n}\n"},
    {"src/k/TwinUse.scala", "package k\n\nobject TwinUse {\n  def a(): Pt = Pt(1)\n  def b(): Q = Q(2)\n"
                        "  def d(): R = new R(4)\n  def e(): Holder.Inner = Holder.Inner(5)\n}\n"},
    {"src/k/Owner.scala", "package k\n\ntrait Owner {\n"
                          "  def sign(a: Int): Owner.Mark = Owner.Mark(a)\n}\n\n"
                          "object Owner {\n  class Mark(val x: Int)\n  object Mark {\n"
                          "    def apply(x: Int): Mark = new Mark(x)\n  }\n}\n"},
};

static int sb_check_twin(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_expect(db, venue, "CALLS", "Thing#object.make", "Thing.Thing", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Thing#object.make", "Thing.Thing#object", NULL);
    ok &= sb_expect(db, venue, "CALLS", "TwinMain.build", "Thing.Thing", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "TwinMain.build", "Thing.Thing#object", NULL);
    ok &= sb_expect(db, venue, "CALLS", "TwinMain.run", "Thing.Thing#object.make", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Q#object.apply", "Shapes.Q", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "Q#object.apply", "Shapes.Q#object", NULL);
    ok &= sb_expect(db, venue, "CALLS", "TwinUse.a", "Shapes.Pt", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "TwinUse.d", "Shapes.R", "import_scope");
    ok &= sb_not_scope(db, venue, "TwinUse.b", "Shapes.Q#object");
    ok &= sb_possible(db, venue, "TwinUse.b", "Shapes.Q");
    /* `Holder.Inner(5)` (a plain object's members) and `Owner.Mark(a)` (the
     * members of a trait's companion, called inside the trait): the
     * companion's apply runs, main names the class. No answer of the layer to
     * the object, and main's edge to the class alone. */
    ok &= sb_no_layer(db, venue, "TwinUse.e", "Shapes.Holder.Inner#object");
    ok &= sb_main_only(db, venue, "TwinUse.e", "Shapes.Holder.Inner");
    ok &= sb_no_layer(db, venue, "Owner.sign", "Owner.Owner#object.Mark#object");
    ok &= sb_main_only(db, venue, "Owner.sign", "Owner.Owner#object.Mark");
    return ok;
}

TEST(site_bind_scala_companion_is_its_own_node) {
    char *tmp = th_mktempdir("sb_scala_twin");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 55), 0);
    for (size_t i = 0; i < sizeof(SB_SCALA_TWIN) / sizeof(SB_SCALA_TWIN[0]); i++) {
        ASSERT_EQ(th_write_file(TH_PATH(dir, SB_SCALA_TWIN[i][0]), SB_SCALA_TWIN[i][1]), 0);
    }
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_check_twin(seq_db, "sequential") & sb_check_twin(par_db, "parallel");
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* The language version decides: scalac 2.11.12 binds t.Alt (the package's
 * member from another file; W2's explicit import is "permanently hidden"),
 * Scala 3.3.4 w.Pk.Alt. The layer gives no answer on either route. Only the
 * layer's part is checked: main's chain decides these sites, and its target
 * there differs from one run to the next (W.go's edge was t.Alt.alpha on one
 * route and w.Pk.Alt.alpha on the other on Linux, its label field_type_hint or
 * suffix_match on macOS: a finding of main's), so the routes' graphs are not
 * compared here. */
static const char *const SB_SCALA_VERSION[][2] = {
    {"src/t/W.scala", "package t\n\nimport w.Pk._\n\nobject W {\n  def go(): Int = Alt.alpha()\n}\n"},
    {"src/t/W2.scala", "package t\n\nimport w.Pk.Alt\n\nobject W2 {\n  def go(): Int = Alt.alpha()\n}\n"},
};

TEST(site_bind_scala_version_dependent_binding_is_no_answer) {
    char *tmp = th_mktempdir("sb_scala_version");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 55), 0);
    for (size_t i = 0; i < sizeof(SB_SCALA_VERSION) / sizeof(SB_SCALA_VERSION[0]); i++) {
        ASSERT_EQ(th_write_file(TH_PATH(dir, SB_SCALA_VERSION[i][0]), SB_SCALA_VERSION[i][1]), 0);
    }
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = 1;
    const char *dbs[2][2] = {{seq_db, "sequential"}, {par_db, "parallel"}};
    for (int d = 0; d < 2; d++) {
        ok &= sb_not_scope(dbs[d][0], dbs[d][1], "W.go", "Alt.Alt.alpha");
        ok &= sb_not_scope(dbs[d][0], dbs[d][1], "W.go", "Pk.Alt.alpha");
        ok &= sb_not_scope(dbs[d][0], dbs[d][1], "W2.go", "Alt.Alt.alpha");
        ok &= sb_not_scope(dbs[d][0], dbs[d][1], "W2.go", "Pk.Alt.alpha");
        /* the rest of the fixture keeps its answers beside them */
        ok &= sb_expect(dbs[d][0], dbs[d][1], "CALLS", "Chain3.go", "Pk.AObj.foo", "import_scope");
    }
    th_cleanup(tmp);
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

/* An imported function stands before a member the class only inherits, from
 * the file or from an import, and before one of an `on` type; a top-level
 * caller sees no member of a class, nor of an unnamed extension. */
static const sb_dart_case_t SB_DART_IMPORTED[] = {
    {"inherited", SB_DART_INHERITED, SB_NFILES(SB_DART_INHERITED), "bin.main.Job.run",
     "lib.tools.helper", "bin.main.Base.helper", NULL},
    {"inherited_import", SB_DART_INHERITED_LIB, SB_NFILES(SB_DART_INHERITED_LIB),
     "bin.main.Job.run", "lib.tools.helper", "lib.base.Base.helper", NULL},
    {"on_type", SB_DART_ON_TYPE, SB_NFILES(SB_DART_ON_TYPE), "bin.main.E.run", "lib.tools.helper",
     "bin.main.Box.helper", NULL},
    {"top_caller", SB_DART_TOP_CALLER, SB_NFILES(SB_DART_TOP_CALLER), "bin.main.run",
     "lib.tools.helper", "bin.main.Job.helper", NULL},
    {"unnamed_extension", SB_DART_UNNAMED_EXT, SB_NFILES(SB_DART_UNNAMED_EXT), "bin.main.go",
     "lib.tools.helper", "bin.main.helper", NULL},
};

/* Shapes the row leaves to main: a local holding a tear-off, the file's own
 * top-level function, an extension type, a field and a getter of the
 * name, and field initialisers: class-level code, where the walk does not
 * model what a name binds, so the call carries no class fact (the SDK runs
 * Job.helper there; main's edge, which the row no longer replaces, does not).
 * Main's edge is asserted where it draws one. */
static const sb_dart_case_t SB_DART_STAY[] = {
    {"tear_off", SB_DART_TEAR_OFF, SB_NFILES(SB_DART_TEAR_OFF), "bin.main.Job.run", NULL, NULL,
     NULL},
    {"own_top_level", SB_DART_OWN_TOP, SB_NFILES(SB_DART_OWN_TOP), "bin.main.Job.run", NULL,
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

/* A class that nobody imports, with a method of each name the cases call: no
 * name lookup has a single candidate. */
static const sb_src_t SB_DART_NAMESAKE = {
    "lib/namesake.dart", "class Namesake {\n  void helper() {}\n  int compute() => 1;\n}\n"};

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
    int ok = (!c->tgt ||
              th_write_file(TH_PATH(dir, SB_DART_NAMESAKE.rel), SB_DART_NAMESAKE.text) == 0) &&
             sb_dart_write(dir, c->files, c->nfiles, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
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

/* The library's name is the call's where nothing nearer has it. */
TEST(site_bind_dart_imported_name_is_proven) {
    int ok = 1;
    for (int i = 0; i < SB_NFILES(SB_DART_IMPORTED); i++) {
        ok &= sb_dart_case(&SB_DART_IMPORTED[i]);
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
        const sb_src_t files[] = {{"bin/main.dart", source}, SB_DART_NAMESAKE};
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
        /* the name chain's own edge needs the single candidate */
        int indexed =
            sb_dart_write(dir, files, failed ? 1 : 2, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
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

/* ── Dart: a name of the library ─────────────────────────────────────── */

/* One package for the shapes below. lib/decoy.dart declares every name again
 * and nothing imports it, so a guess by name has two candidates at least. */
static const sb_src_t SB_DART_LIBRARY[] = {
    {"lib/decoy.dart",
     "class Box {\n  Box();\n  Box.named();\n  factory Box.make() => Box();\n"
     "  factory Box.other() = Box.named;\n  static Box build() => Box();\n}\nclass Piece {}\n"
     "class Deep {\n  const Deep();\n  const Deep.at(int x);\n}\n"
     "class Gen<T> {\n  Gen();\n  Gen.of(T t);\n}\nclass Hidden {}\nclass Twice {}\n"
     "class Cond {}\nclass Lonely {}\nclass Whole {}\nvoid loose() {}\nvoid open() {}\n"
     "void deepCall() {}\nvoid partCall() {}\n"},
    {"lib/lonely.dart", "class Lonely {}\nclass Solo {}\nvoid soloCall() {}\n"},
    {"lib/twice_a.dart", "class Twice {}\n"},
    {"lib/broken.dart", "class Whole {}\nvoid loose() {}\nclass Broken {\n  void f( {\n}\n"},
    {"lib/twice_b.dart", "class Twice {}\n"},
    {"lib/cond_io.dart", "class Cond {}\n"},
    {"lib/cond_web.dart", "class Cond {}\n"},
    {"lib/src/deep.dart",
     "export '../shapes.dart';\nclass Deep {\n  const Deep();\n  const Deep.at(int x);\n}\n"
     "class Hidden {}\nvoid deepCall() {}\n"},
    {"lib/shapes.dart",
     "library shapes;\n\nimport 'src/deep.dart' as inner;\nexport 'src/deep.dart' hide Hidden;\n"
     "part 'shapes_part.dart';\n\nclass Box {\n  Box();\n  Box.named();\n"
     "  factory Box.make() => Box();\n  factory Box.other() = Box.named;\n"
     "  static Box build() => Box();\n  static final Box Function() field = build;\n"
     "  void named() {}\n}\n\nclass Gen<T> {\n  Gen();\n  Gen.of(T t);\n}\n\nvoid open() {}\n"},
    {"lib/shapes_part.dart",
     "part of 'shapes.dart';\n\nclass Piece {}\nvoid partCall() {\n  open();\n}\n"
     "void partInner() {\n  Piece();\n  deepInner();\n}\nvoid partStatic() {\n  Box.build();\n}\n"},
    {"lib/gen.dart", "import 'src/deep.dart';\npart 'gen.g.dart';\n\nvoid generated() {\n"
                     "  print(const Deep());\n}\n"},
    {"bin/main.dart",
     "library;\n\nimport 'package:app/broken.dart';\nimport 'package:app/shapes.dart' as P;\n"
     "import 'package:app/shapes.dart';\nimport 'package:app/shapes.dart' as s show Box, open;\n"
     "import 'package:app/src/deep.dart' as d hide deepCall;\nimport 'dart:io' as io;\n\n"
     "void ctor() {\n  Box();\n}\nvoid named() {\n  Box.named();\n}\nvoid factory_() {\n"
     "  Box.make();\n}\nvoid redirecting() {\n  Box.other();\n}\nvoid static_() {\n"
     "  Box.build();\n}\nvoid new_() {\n  new Box();\n}\nvoid newNamed() {\n  new Box.named();\n}\n"
     "void const_() {\n  print(const Deep());\n}\nvoid constNamed() {\n  print(const "
     "Deep.at(1));\n}\n"
     "void generic() {\n  Gen<int>();\n}\nvoid genericNamed() {\n  Gen<int>.of(1);\n}\n"
     "void callable() {\n  open();\n}\nvoid exported() {\n  deepCall();\n}\nvoid ofPart() {\n"
     "  Piece();\n}\nvoid prefixed() {\n  s.open();\n}\nvoid prefixedCtor() {\n  s.Box();\n}\n"
     "void prefixedStatic() {\n  s.Box.build();\n}\nvoid prefixedNamed() {\n  s.Box.named();\n}\n"
     "void prefixedNew() {\n  new s.Box();\n}\nvoid prefixedConst() {\n  print(const "
     "d.Deep());\n}\n"
     "void upperPrefix() {\n  P.open();\n}\nvoid upperPrefixCtor() {\n  P.Box();\n}\n"
     "void fromBroken() {\n  Whole();\n  loose();\n}\n"
     "class Holder {\n  final Box box;\n  Holder() : box = Box();\n}\nfinal Box top = "
     "Box.build();\n"},
};

static const char *const SB_DART_LIBRARY_RIGHT[][2] = {
    {"bin.main.ctor", "lib.shapes.Box"},
    {"bin.main.named", "lib.shapes.Box"},
    {"bin.main.factory_", "lib.shapes.Box"},
    {"bin.main.redirecting", "lib.shapes.Box"},
    {"bin.main.static_", "lib.shapes.Box.build"},
    {"bin.main.new_", "lib.shapes.Box"},
    {"bin.main.newNamed", "lib.shapes.Box"},
    {"bin.main.const_", "lib.src.deep.Deep"},
    {"bin.main.constNamed", "lib.src.deep.Deep"},
    {"bin.main.generic", "lib.shapes.Gen"},
    {"bin.main.fromBroken", "lib.broken.Whole"},
    {"bin.main.upperPrefix", "lib.shapes.open"},
    {"bin.main.upperPrefixCtor", "lib.shapes.Box"},
    {"bin.main.genericNamed", "lib.shapes.Gen"},
    {"bin.main.callable", "lib.shapes.open"},
    {"bin.main.exported", "lib.src.deep.deepCall"},
    {"bin.main.ofPart", "lib.shapes_part.Piece"},
    {"bin.main.prefixed", "lib.shapes.open"},
    {"bin.main.prefixedCtor", "lib.shapes.Box"},
    {"bin.main.prefixedStatic", "lib.shapes.Box.build"},
    {"bin.main.prefixedNamed", "lib.shapes.Box"},
    {"bin.main.prefixedNew", "lib.shapes.Box"},
    {"bin.main.prefixedConst", "lib.src.deep.Deep"},
    {"lib.shapes_part.partCall", "lib.shapes.open"},
    {"lib.shapes_part.partStatic", "lib.shapes.Box.build"},
    {"bin.main", "lib.shapes.Box"},
    {"bin.main", "lib.shapes.Box.build"},
};

/* The shapes with no answer: each caller's CALLS edges are listed whole, ""
 * for none. */
static const sb_src_t SB_DART_LIBRARY_NOT[] = {
    {"bin/main.dart",
     "import 'package:app/shapes.dart';\nimport 'package:app/shapes.dart' as s show Box;\n"
     "import 'package:app/twice_a.dart';\nimport 'package:app/twice_b.dart';\n"
     "import 'package:test/test.dart';\n\n"
     "void hidden() {\n  Hidden();\n}\nvoid notShown() {\n  s.open();\n}\n"
     "void notImported() {\n  Solo();\n  soloCall();\n}\nvoid outside() {\n  expect(1, 1);\n}\n"
     "void prefixLocal(dynamic s) {\n  s.Box();\n}\nvoid local(void Function() open) {\n"
     "  open();\n}\nvoid localType(dynamic Box) {\n  Box.build();\n}\nvoid twice() {\n"
     "  Twice();\n}\n"
     "class Own {\n  void Function() get open => () {};\n  void viaGetter() {\n    open();\n  "
     "}\n}\n"
     "class Init {\n  final Object x;\n  Init(Object Function() open) : x = open();\n}\n"
     "final List<Object> each = [for (final open in <Object Function()>[]) open()];\n"
     "void caught() {\n  try {\n    print(1);\n  } catch (open) {\n    open();\n  }\n}\n"
     "void matched(Object o) {\n  if (o case final void Function() open) {\n    open();\n  }\n}\n"
     "extension type Rep(void Function() open) {\n  void viaRepresentation() {\n    open();\n  "
     "}\n}\n"
     "class Ext {\n  external void Function() open;\n  void viaExternal() {\n    open();\n  }\n}\n"
     "class Late {\n  covariant late final Function open;\n  void viaLate() {\n    open();\n  "
     "}\n}\n"
     "class Sub extends Unknown {\n  void inherited() {\n    soloMember();\n  }\n}\n"},
    {"lib/member.dart", "class Member {\n  void soloMember() {}\n}\n"},
};

static const char *const SB_DART_LIBRARY_NONE[][2] = {
    {"bin.main.hidden", "lib.src.deep.Hidden"},      {"bin.main.hidden", "lib.decoy.Hidden"},
    {"bin.main.notShown", "lib.shapes.open"},        {"bin.main.notImported", "lib.lonely.Solo"},
    {"bin.main.notImported", "lib.lonely.soloCall"}, {"bin.main.prefixLocal", "lib.shapes.Box"},
    {"bin.main.localType", "lib.shapes.Box.build"},
};

/* The library's files with `last` in place of its bin/main.dart. */
static int sb_dart_library_index(const sb_src_t *last, int nlast, char **tmp, char *seq, char *par,
                                 size_t cap) {
    char dir[512];
    sb_src_t files[16];
    int nfiles = SB_NFILES(SB_DART_LIBRARY) - 1;
    memcpy(files, SB_DART_LIBRARY, (size_t)nfiles * sizeof(*files));
    for (int i = 0; i < nlast; i++) {
        files[nfiles++] = last[i];
    }
    *tmp = th_mktempdir("sb_dart_library");
    if (!*tmp) {
        return 0;
    }
    snprintf(dir, sizeof(dir), "%s/app", *tmp);
    snprintf(seq, cap, "%s/seq.db", *tmp);
    snprintf(par, cap, "%s/par.db", *tmp);
    return sb_dart_write(dir, files, nfiles, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
}

/* Every way to write a call to a name the library sees, on both routes. */
TEST(site_bind_dart_library_name_is_proven) {
    char *tmp = NULL;
    char dbs[2][512];
    int ok = sb_dart_library_index(&SB_DART_LIBRARY[SB_NFILES(SB_DART_LIBRARY) - 1], 1, &tmp,
                                   dbs[0], dbs[1], sizeof(dbs[0]));
    for (int r = 0; tmp && r < 2; r++) {
        for (int i = 0; i < SB_NFILES(SB_DART_LIBRARY_RIGHT); i++) {
            ok &= sb_dart_proven(dbs[r], r ? "parallel" : "sequential", SB_DART_LIBRARY_RIGHT[i][0],
                                 SB_DART_LIBRARY_RIGHT[i][1]);
        }
        /* a function of a file with a parse error is no proof */
        ok &= sb_dart_row_answers(dbs[r], "bin.main.fromBroken", "lib.broken.loose") == 0;
        /* the part that is not in the run may declare the imported name */
        ok &= sb_expect(dbs[r], r ? "parallel" : "sequential", "CALLS", "lib.gen.generated",
                        "lib.src.deep.Deep", "import_scope_may");
    }
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* A name the library does not see, and one that something nearer hides, on
 * both routes: no answer, and no guess at a class or a function. The guess at
 * a method stays where the class around the call may inherit it. */
TEST(site_bind_dart_name_out_of_sight_has_no_edge) {
    char *tmp = NULL;
    char dbs[2][512];
    int ok = sb_dart_library_index(SB_DART_LIBRARY_NOT, SB_NFILES(SB_DART_LIBRARY_NOT), &tmp,
                                   dbs[0], dbs[1], sizeof(dbs[0]));
    static const char *const callers[] = {
        "bin.main.hidden",          "bin.main.notShown",      "bin.main.notImported",
        "bin.main.outside",         "bin.main.prefixLocal",   "bin.main.local",
        "bin.main.twice",           "bin.main.Own.viaGetter", "bin.main",
        "bin.main.caught",          "bin.main.matched",       "bin.main.dart.__file__",
        "bin.main.Ext.viaExternal", "bin.main.Late.viaLate",
    };
    for (int r = 0; tmp && r < 2; r++) {
        const char *venue = r ? "parallel" : "sequential";
        for (int i = 0; i < SB_NFILES(SB_DART_LIBRARY_NONE); i++) {
            ok &= sb_expect(dbs[r], venue, "CALLS", SB_DART_LIBRARY_NONE[i][0],
                            SB_DART_LIBRARY_NONE[i][1], NULL);
        }
        for (int i = 0; i < SB_NFILES(callers); i++) {
            int n = sb_dart_row_answers(dbs[r], callers[i], "%");
            if (n != 0) {
                printf("\n  [%s] %s: %d import_scope edge(s), want none\n", venue, callers[i], n);
                ok = 0;
            }
        }
        ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.Sub.inherited",
                        "lib.member.Member.soloMember", "unique_name");
    }
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* A member the named type does not declare itself: inherited, of a type
 * parameter's bound, of an interface, or none at all. lib/other.dart declares
 * a class with a member of each name and nothing imports it. */
static const sb_src_t SB_DART_MEMBER_NOT_OWN[] = {
    {"bin/main.dart",
     "import 'package:app/types.dart';\nimport 'package:app/types.dart' as p;\n\n"
     "void inherited(Square s) {\n  s.area();\n}\nvoid bounded<T extends Shape>(T t) {\n"
     "  t.area();\n}\nvoid interface_(Repo r) {\n  r.load();\n}\n"
     "void viaLocal() {\n  final s = Square();\n  s.area();\n}\n"
     "void missing() {\n  Foo.make();\n}\nvoid missingPrefixed() {\n  p.Foo.make();\n}\n"
     "void baseStatic() {\n  Sub.made();\n}\nvoid baseStaticPrefixed() {\n  p.Sub.made();\n}\n"
     "class Own {}\nvoid missingOwn() {\n  Own.make();\n}\n"},
    {"lib/other.dart", "class Circle {\n  int area() => 1;\n}\nclass Other {\n  void load() {}\n"
                       "  static void make() {}\n  static void made() {}\n}\n"},
    {"lib/types.dart",
     "abstract class Shape {\n  int area();\n}\nclass Square extends Shape {\n  Square();\n}\n"
     "abstract interface class Repo {\n  void load();\n}\nclass Foo {\n  void size() {}\n}\n"
     "class Sub extends Base {}\nclass Base {\n  static void made() {}\n}\n"},
};

/* No CALLS edge of any strategy runs to the unrelated class, on both routes.
 * `Foo.make()` has no answer: the name chain's edge to the class Foo stays as
 * it is, and under a prefix, where there is no name chain, there is none. */
TEST(site_bind_dart_member_of_another_class_has_no_edge) {
    static const char *const callers[] = {
        "bin.main.inherited",  "bin.main.bounded",    "bin.main.interface_",
        "bin.main.viaLocal",   "bin.main.missing",    "bin.main.missingPrefixed",
        "bin.main.baseStatic", "bin.main.missingOwn", "bin.main.baseStaticPrefixed",
    };
    static const char *const unrelated[] = {
        "lib.other.Circle",     "lib.other.Circle.area", "lib.other.Other",
        "lib.other.Other.load", "lib.other.Other.make",  "lib.other.Other.made",
    };
    char *tmp = th_mktempdir("sb_dart_not_own");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char dbs[2][512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(dbs[0], sizeof(dbs[0]), "%s/seq.db", tmp);
    snprintf(dbs[1], sizeof(dbs[1]), "%s/par.db", tmp);
    int ok =
        sb_dart_write(dir, SB_DART_MEMBER_NOT_OWN, SB_NFILES(SB_DART_MEMBER_NOT_OWN), 55) == 0 &&
        sb_dart_both(dir, dbs[0], dbs[1]) == 0;
    for (int r = 0; ok && r < 2; r++) {
        const char *venue = r ? "parallel" : "sequential";
        for (int i = 0; i < SB_NFILES(callers); i++) {
            for (int k = 0; k < SB_NFILES(unrelated); k++) {
                ok &= sb_expect(dbs[r], venue, "CALLS", callers[i], unrelated[k], NULL);
            }
        }
        ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.missing", "lib.types.Foo", "unique_name");
        ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.missingPrefixed", "lib.types.Foo", NULL);
        /* a static member is not inherited */
        ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.baseStatic", "lib.types.Base.made", NULL);
        ok &= sb_expect(dbs[r], venue, "CALLS", "bin.main.baseStaticPrefixed",
                        "lib.types.Base.made", NULL);
    }
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* Calls through a receiver of a declared type. Box has a constructor and a
 * method `named`, Tub the constructor alone and the method from its base, and
 * the library a top-level `open` beside the method. lib/other.dart declares a
 * class with each method, and nothing imports it. */
static const sb_src_t SB_DART_TYPED[] = {
    {"bin/main.dart",
     "import 'package:app/shapes.dart';\nimport 'package:app/shapes.dart' as p;\n\n"
     "void own(Box b) {\n  b.named();\n}\nvoid inherited(Tub t) {\n  t.named();\n}\n"
     "void prefixed(p.Box b) {\n  b.open();\n}\n"
     "void viaClass() {\n  Box.named();\n}\nvoid viaPrefix() {\n  p.open();\n}\n"},
    {"lib/other.dart", "class Crate {\n  void named() {}\n  void open() {}\n}\n"},
    {"lib/shapes.dart",
     "class Base {\n  void named() {}\n}\nclass Tub extends Base {\n  Tub.named();\n}\n"
     "class Box {\n  Box.named();\n  void named() {}\n  void open() {}\n}\nvoid open() {}\n"},
};

static int sb_dart_typed_holds(const char *db, const char *venue) {
    static const char *const none[][2] = {
        {"bin.main.own", "lib.shapes.Box"},       {"bin.main.own", "lib.other.Crate.named"},
        {"bin.main.inherited", "lib.shapes.Tub"}, {"bin.main.inherited", "lib.other.Crate.named"},
        {"bin.main.prefixed", "lib.shapes.open"}, {"bin.main.prefixed", "lib.other.Crate.open"},
    };
    int ok =
        sb_expect(db, venue, "CALLS", "bin.main.own", "lib.shapes.Box.named", "qualified_suffix");
    for (int i = 0; i < SB_NFILES(none); i++) {
        ok &= sb_expect(db, venue, "CALLS", none[i][0], none[i][1], NULL);
        ok &= sb_dart_row_answers(db, none[i][0], "%") == 0;
    }
    /* the same names where the source writes them */
    ok &= sb_dart_proven(db, venue, "bin.main.viaClass", "lib.shapes.Box");
    ok &= sb_dart_proven(db, venue, "bin.main.viaPrefix", "lib.shapes.open");
    return ok;
}

/* `b.named()` is no call of the constructor `Box.named`, and `b.open()` with
 * `p.Box b` none of the library's function `p.open`: the type of a receiver
 * is not written at the call. On both routes, and after an update that parses
 * the caller again and one that parses the library. */
TEST(site_bind_dart_typed_receiver_is_no_written_name) {
    char *tmp = th_mktempdir("sb_dart_typed");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char seq[512];
    char par[512];
    char full_db[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
    snprintf(par, sizeof(par), "%s/par.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_dart_write(dir, SB_DART_TYPED, SB_NFILES(SB_DART_TYPED), 55), 0);
    ASSERT_EQ(sb_dart_both(dir, seq, par), 0);
    int ok = sb_dart_typed_holds(seq, "sequential") & sb_dart_typed_holds(par, "parallel");
    for (int i = 0; i < SB_NFILES(SB_DART_TYPED); i += 2) {
        char text[1024];
        snprintf(text, sizeof(text), "%s// a second look\n", SB_DART_TYPED[i].text);
        ASSERT_EQ(th_write_file(TH_PATH(dir, SB_DART_TYPED[i].rel), text), 0);
        ok &= sb_step(dir, seq, full_db, SB_DART_TYPED[i].rel, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
                      NULL) == 0;
        ok &= sb_dart_typed_holds(seq, "incremental");
    }
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* A class whose name is written without a call of it: a value, a tear-off, a
 * member of a static field, a callable static field, an extension override;
 * of a clean file and of one with a parse error. */
static const sb_src_t SB_DART_READS[] = {
    {"bin/main.dart",
     "import 'package:app/torn.dart';\nimport 'package:app/types.dart';\n\n"
     "void enumValue() {\n  print(Status.active);\n}\nvoid enumValues() {\n  "
     "print(Status.values);\n}\n"
     "void constant() {\n  print(Colors.red);\n}\nvoid tearOff() {\n  print(Foo.paint);\n}\n"
     "void chained() {\n  Foo.instance.run();\n}\nvoid callback() {\n  Foo.callback();\n}\n"
     "void override_() {\n  Ext(1).m();\n}\nvoid tornConstant() {\n  print(Torn.red);\n}\n"
     "void tornCallback() {\n  Torn.callback();\n}\n"
     "void ctor() {\n  Foo();\n}\nvoid static_() {\n  Foo.paint();\n}\n"
     "void extensionStatic() {\n  Ext.make();\n}\nvoid tornCtor() {\n  Torn();\n}\n"},
    {"lib/torn.dart",
     "class Torn {\n  static const red = 1;\n  static void Function() callback = () {};\n}\n"
     "class Bad {\n  void f( {\n}\n"},
    {"lib/types.dart",
     "enum Status { active, idle }\nclass Colors {\n  static const red = 1;\n}\nclass Foo {\n"
     "  static final Foo instance = Foo();\n  static void Function() callback = () {};\n"
     "  static void paint() {}\n  void run() {}\n}\n"
     "extension Ext on int {\n  void m() {}\n  static void make() {}\n}\n"},
    {"lib/namesake.dart", "class Foo {\n  static void paint() {}\n}\nclass Torn {}\n"
                          "extension Ext on String {\n  static void make() {}\n}\n"},
};

/* Such a name proves no call: the edge is the name chain's, on both routes. The
 * controls call the class and its static members, also beside a namesake of
 * each that nothing imports, where the name chain has two candidates. */
TEST(site_bind_dart_name_that_is_read_is_no_call) {
    static const char *const reads[][2] = {
        {"bin.main.enumValue", "lib.types.Status"}, {"bin.main.enumValues", "lib.types.Status"},
        {"bin.main.constant", "lib.types.Colors"},  {"bin.main.tearOff", "lib.types.Foo"},
        {"bin.main.chained", "lib.types.Foo"},      {"bin.main.callback", "lib.types.Foo"},
        {"bin.main.override_", "lib.types.Ext"},    {"bin.main.tornConstant", "lib.torn.Torn"},
        {"bin.main.tornCallback", "lib.torn.Torn"},
    };
    static const char *const calls[][2] = {
        {"bin.main.ctor", "lib.types.Foo"},
        {"bin.main.static_", "lib.types.Foo.paint"},
        {"bin.main.extensionStatic", "lib.types.Ext.make"},
        {"bin.main.tornCtor", "lib.torn.Torn"},
    };
    int ok = 1;
    for (int namesake = 0; namesake < 2; namesake++) {
        char *tmp = th_mktempdir("sb_dart_reads");
        ASSERT_NOT_NULL(tmp);
        char dir[512];
        char dbs[2][512];
        snprintf(dir, sizeof(dir), "%s/app", tmp);
        snprintf(dbs[0], sizeof(dbs[0]), "%s/seq.db", tmp);
        snprintf(dbs[1], sizeof(dbs[1]), "%s/par.db", tmp);
        int nfiles = SB_NFILES(SB_DART_READS) - 1 + namesake;
        ok &= sb_dart_write(dir, SB_DART_READS, nfiles, 55) == 0 &&
              sb_dart_both(dir, dbs[0], dbs[1]) == 0;
        for (int r = 0; r < 2; r++) {
            const char *venue = r ? "parallel" : "sequential";
            for (int i = 0; i < SB_NFILES(reads); i++) {
                ok &= namesake ? sb_dart_row_answers(dbs[r], reads[i][0], "%") == 0
                               : sb_expect(dbs[r], venue, "CALLS", reads[i][0], reads[i][1],
                                           "unique_name");
            }
            for (int i = 0; i < SB_NFILES(calls); i++) {
                ok &= sb_dart_proven(dbs[r], venue, calls[i][0], calls[i][1]);
            }
        }
        th_cleanup(tmp);
    }
    ASSERT_TRUE(ok);
    PASS();
}

/* An exported alias becomes a class of its name: what a call of it reaches
 * changes, so the edit is answered by a full index. */
TEST(site_bind_dart_alias_becomes_a_class) {
    static const sb_src_t files[] = {
        {"bin/main.dart", "import 'package:app/all.dart';\n\nvoid run() {\n  Box();\n}\n"},
        {"lib/all.dart", "export 'src/box.dart';\n"},
        {"lib/far.dart", "class Box {}\n"},
        {"lib/src/box.dart", "class Impl {}\ntypedef Box = Impl;\n"}};
    char *tmp = th_mktempdir("sb_dart_alias");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_dart_write(dir, files, SB_NFILES(files), 0), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_EQ(sb_dart_answers(inc_db), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/src/box.dart"), "class Impl {}\nclass Box {}\n"), 0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "alias became a class",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_library_changed"),
              0);
    ASSERT_TRUE(sb_dart_proven(inc_db, "incremental", "bin.main.run", "lib.src.box.Box"));
    th_cleanup(tmp);
    PASS();
}

/* What a file exports and which parts a library has reach files with no edge
 * into it: such an edit is answered by a full index, a body edit is not, and
 * both leave what a fresh index draws. */
TEST(site_bind_dart_library_incremental_equals_full) {
    static const sb_src_t files[] = {
        {"bin/main.dart",
         "import 'package:app/all.dart';\n\nvoid run() {\n  Box();\n  make();\n}\n"},
        {"lib/all.dart", "export 'src/box.dart' show Box;\nexport 'src/make.dart';\n"},
        {"lib/far.dart", "class Box {}\nvoid make() {}\n"},
        {"lib/src/box.dart", "class Box {\n  void size() {\n    print(1);\n  }\n}\n"},
        {"lib/src/make.dart", "void make() {\n  print(1);\n}\n"},
        {"lib/whole.dart", "import 'all.dart';\npart 'piece.dart';\n"},
        {"lib/piece.dart", "part of 'whole.dart';\n\nvoid piece() {\n  Box();\n}\n"}};
    static const struct {
        const char *rel;
        const char *text;
        const char *label;
        cbm_incremental_route_t route;
        const char *decline;
        bool box;
        bool make;
        bool part;
    } steps[] = {
        {"lib/src/make.dart", "void make() {\n  print(2);\n  print(3);\n}\n", "body edited",
         CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL, true, true, true},
        {"bin/main.dart",
         "import 'package:app/all.dart';\n\nvoid run() {\n  print(0);\n  Box();\n  make();\n}\n",
         "importer edited", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL, true, true, true},
        {"lib/all.dart", "export 'src/box.dart' hide Box;\nexport 'src/make.dart';\n",
         "combinator edited, a part's library imports it", CBM_INCREMENTAL_ROUTE_FORCED_FULL,
         "scope_library_changed", false, true, false},
        {"lib/src/make.dart", "void remade() {\n  print(2);\n}\n", "exported name gone",
         CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_library_changed", false, false, false},
        {"lib/whole.dart", "import 'src/box.dart';\npart 'piece.dart';\n",
         "a part's library edited", CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_library_changed",
         false, false, true},
        {"lib/src/box.dart", "class Box {\n  static void size() {\n    print(1);\n  }\n}\n",
         "exported member edited", CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_library_changed",
         false, false, true},
        {"lib/whole.dart", "import 'src/box.dart';\n", "part dropped",
         CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_library_changed", false, false, false},
        {"lib/all.dart", "export 'src/box.dart' show Box;\nexport 'src/make.dart';\n",
         "combinator edited, importers have an edge", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL,
         true, false, false},
    };
    char *tmp = th_mktempdir("sb_dart_lib_incr");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_dart_write(dir, files, SB_NFILES(files), 0), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_dart_proven(inc_db, "full", "bin.main.run", "lib.src.box.Box"));
    for (int i = 0; i < SB_NFILES(steps); i++) {
        ASSERT_EQ(th_write_file(TH_PATH(dir, steps[i].rel), steps[i].text), 0);
        ASSERT_EQ(sb_step(dir, inc_db, full_db, steps[i].label, steps[i].route, steps[i].decline),
                  0);
        ASSERT_EQ(sb_dart_row_answers(inc_db, "bin.main.run", "lib.src.box.Box"), steps[i].box);
        ASSERT_EQ(sb_dart_row_answers(inc_db, "bin.main.run", "lib.src.make.make"), steps[i].make);
        ASSERT_EQ(sb_dart_row_answers(inc_db, "lib.piece.piece", "lib.src.box.Box"), steps[i].part);
    }
    th_cleanup(tmp);
    PASS();
}

/* What a package's graph holds: the CALLS edge `src` -> `tgt` with the strategy
 * ("*": any), or none (NULL), or none that the library proves (""). `alone`:
 * only without a namesake. */
typedef struct {
    const char *src;
    const char *tgt;
    const char *strategy;
    bool alone;
} sb_dart_want_t;

typedef struct {
    const char *rel;
    const char *text; /* NULL: the file is deleted */
    cbm_incremental_route_t route;
    const sb_dart_want_t *want;
    int nwant;
} sb_dart_edit_t;

static int sb_dart_wants(const char *db, const char *venue, const sb_dart_want_t *w, int n,
                         bool namesake) {
    int ok = 1;
    for (int i = 0; i < n; i++) {
        if (w[i].strategy && !w[i].strategy[0]) {
            int n_proven = sb_dart_row_answers(db, w[i].src, w[i].tgt);
            ok &= n_proven == 0;
            if (n_proven != 0) {
                printf("\n  [%s] %s -> %s is proven, want no proof\n", venue, w[i].src, w[i].tgt);
            }
        } else if (!w[i].alone || !namesake) {
            ok &= sb_expect(db, venue, "CALLS", w[i].src, w[i].tgt, w[i].strategy);
        }
    }
    return ok;
}

/* The package `files` with no namesake, and with lib/aa.dart or lib/zz.dart of
 * the text `namesake`, which nothing imports: `want` on both routes, then after
 * each edit what it wants and the graph of a full index. */
static int sb_dart_package(const char *name, const sb_src_t *files, int nfiles,
                           const char *namesake, const sb_dart_want_t *want, int nwant,
                           const sb_dart_edit_t *edits, int nedits) {
    static const char *const beside[] = {NULL, "lib/aa.dart", "lib/zz.dart"};
    int ok = 1;
    for (int v = 0; v < SB_NFILES(beside); v++) {
        char *tmp = th_mktempdir(name);
        if (!tmp) {
            return 0;
        }
        char dir[512];
        char seq[512];
        char par[512];
        char full_db[512];
        char venue[96];
        snprintf(dir, sizeof(dir), "%s/app", tmp);
        snprintf(seq, sizeof(seq), "%s/seq.db", tmp);
        snprintf(par, sizeof(par), "%s/par.db", tmp);
        snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
        ok &= (!beside[v] || th_write_file(TH_PATH(dir, beside[v]), namesake) == 0) &&
              sb_dart_write(dir, files, nfiles, 55) == 0 && sb_dart_both(dir, seq, par) == 0;
        for (int r = 0; r < 2; r++) {
            snprintf(venue, sizeof(venue), "%s %s", beside[v] ? beside[v] : "alone",
                     r ? "parallel" : "sequential");
            ok &= sb_dart_wants(r ? par : seq, venue, want, nwant, v > 0);
        }
        for (int i = 0; i < nedits; i++) {
            const sb_dart_edit_t *e = &edits[i];
            snprintf(venue, sizeof(venue), "%s edit %d", beside[v] ? beside[v] : "alone", i);
            ok &= (e->text ? th_write_file(TH_PATH(dir, e->rel), e->text)
                           : cbm_unlink(TH_PATH(dir, e->rel))) == 0;
            ok &= sb_step(dir, seq, full_db, venue, e->route, NULL) == 0;
            ok &= sb_dart_wants(seq, venue, e->want, e->nwant, v > 0);
        }
        th_cleanup(tmp);
    }
    return ok;
}

/* A method of an extension without a name is called by its bare name in the
 * extended class, in its subclasses and in a mixin on it, in the whole library.
 * No scope of the library has that name, and the name chain's edge stays; one
 * to a name that the library has nowhere (`gone`) does not. */
TEST(site_bind_dart_unnamed_extension_member_is_not_absent) {
    static const char home[] =
        "part 'sections.dart';\n\nclass Screen {\n  void build() {\n    header();\n    body();\n"
        "    gone();\n  }\n}\nmixin Tool on Screen {\n  void use() {\n    header();\n  }\n}\n"
        "extension on Screen {\n  void header() {}\n}\n";
    static const sb_src_t files[] = {
        {"lib/far.dart", "void gone() {}\n"},
        {"lib/home.dart", home},
        {"lib/sections.dart", "part of 'home.dart';\n\nextension on Screen {\n  void body() {}\n}\n"
                              "class Deep extends Screen {\n  void down() {\n    header();\n"
                              "    body();\n  }\n}\n"}};
    static const sb_dart_want_t want[] = {
        {"lib.home.Screen.build", "lib.home.header", "same_module", false},
        {"lib.home.Tool.use", "lib.home.header", "same_module", false},
        {"lib.sections.Deep.down", "lib.sections.body", "same_module", false},
        {"lib.home.Screen.build", "lib.sections.body", "unique_name", true},
        {"lib.sections.Deep.down", "lib.home.header", "unique_name", true},
        {"lib.home.Screen.build", "lib.far.gone", NULL, false},
    };
    static const sb_dart_want_t renamed[] = {
        {"lib.home.Screen.build", "lib.home.header", "same_module", false},
        {"lib.home.Screen.build", "lib.sections.content", NULL, false},
    };
    char edited[512];
    snprintf(edited, sizeof(edited), "%s// a second look\n", home);
    const sb_dart_edit_t edits[] = {
        {"lib/home.dart", edited, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, want, SB_NFILES(want)},
        {"lib/sections.dart",
         "part of 'home.dart';\n\nextension on Screen {\n  void content() {}\n}\n",
         CBM_INCREMENTAL_ROUTE_FORCED_FULL, renamed, SB_NFILES(renamed)}};
    ASSERT_TRUE(sb_dart_package("sb_dart_unnamed", files, SB_NFILES(files),
                                "class O {\n  void header() {}\n  void body() {}\n}\n", want,
                                SB_NFILES(want), edits, SB_NFILES(edits)));
    PASS();
}

/* An import or export of a file of the project that the run does not have (a
 * generated one that is not committed) may show any name: the name chain
 * decides in that library, and in one that imports such an export. A library
 * that imports the importer sees nothing of it, a package outside the
 * repository shows nothing of the project, and a missing part, which has no
 * directives, can only declare a name itself. */
TEST(site_bind_dart_missing_file_of_the_project) {
    static const sb_src_t files[] = {
        {"lib/barrel.dart", "export 'exports.g.dart';\n"},
        {"lib/main.dart", "import 'exports.g.dart';\n\nvoid go() {\n  Box();\n  helper();\n}\n"},
        {"lib/outside.dart", "import 'package:other/other.dart';\n\nvoid go() {\n  helper();\n}\n"},
        {"lib/over.dart", "import 'pack.dart';\n\nvoid go() {\n  helper();\n}\n"},
        {"lib/pack.dart", "import 'package:app/gen.g.dart';\n\nvoid go() {\n  helper();\n}\n"},
        {"lib/src/real.dart", "class Box {}\nvoid helper() {}\n"},
        {"lib/torn.dart", "part 'torn.g.dart';\n\nvoid go() {\n  helper();\n}\n"},
        {"lib/user.dart", "import 'barrel.dart';\n\nvoid go() {\n  helper();\n}\n"}};
    static const sb_dart_want_t want[] = {
        {"lib.main.go", "lib.src.real.Box", "unique_name", true},
        {"lib.main.go", "lib.src.real.helper", "unique_name", true},
        {"lib.pack.go", "lib.src.real.helper", "unique_name", true},
        {"lib.user.go", "lib.src.real.helper", "unique_name", true},
        {"lib.outside.go", "lib.src.real.helper", NULL, false},
        {"lib.over.go", "lib.src.real.helper", NULL, false},
        {"lib.torn.go", "lib.src.real.helper", NULL, false},
    };
    static const sb_dart_want_t there[] = {
        {"lib.main.go", "lib.src.real.Box", "import_scope", false},
        {"lib.user.go", "lib.src.real.helper", "import_scope", false},
        {"lib.over.go", "lib.src.real.helper", NULL, false},
    };
    const sb_dart_edit_t edits[] = {
        {"lib/main.dart",
         "import 'exports.g.dart';\n\nvoid go() {\n  print(1);\n  Box();\n  helper();\n}\n",
         CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, want, SB_NFILES(want)},
        {"lib/exports.g.dart", "export 'src/real.dart';\n", CBM_INCREMENTAL_ROUTE_FORCED_FULL,
         there, SB_NFILES(there)},
        {"lib/gen.g.dart", "export 'src/real.dart';\n", CBM_INCREMENTAL_ROUTE_FORCED_FULL, there,
         SB_NFILES(there)},
        {"lib/gen.g.dart", NULL, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, there, SB_NFILES(there)},
        {"lib/exports.g.dart", NULL, CBM_INCREMENTAL_ROUTE_FORCED_FULL, want, SB_NFILES(want)}};
    ASSERT_TRUE(sb_dart_package("sb_dart_missing", files, SB_NFILES(files),
                                "class Box {}\nvoid helper() {}\n", want, SB_NFILES(want), edits,
                                SB_NFILES(edits)));
    PASS();
}

/* The parameter of a top-level setter hides an imported name in its body, and
 * nowhere else: no proof there, and the name chain decides. */
TEST(site_bind_dart_setter_parameter_hides_an_import) {
    static const char text[] =
        "import 'tools.dart';\n\nset onTap(void Function() helper) {\n  helper();\n}\n"
        "set onHold(other) => other();\nvoid after() {\n  helper();\n}\n";
    static const sb_src_t files[] = {{"lib/late.dart", text},
                                     {"lib/tools.dart", "void helper() {}\nvoid other() {}\n"}};
    static const sb_dart_want_t want[] = {
        {"lib.late", "lib.tools.%", "", false},
        {"lib.late.dart.__file__", "lib.tools.%", "", false},
        {"lib.late", "lib.tools.helper", "unique_name", true},
        {"lib.late.after", "lib.tools.helper", "import_scope", false},
    };
    char edited[512];
    snprintf(edited, sizeof(edited), "%s// a second look\n", text);
    const sb_dart_edit_t edits[] = {
        {"lib/late.dart", edited, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, want, SB_NFILES(want)}};
    ASSERT_TRUE(sb_dart_package("sb_dart_setter", files, SB_NFILES(files),
                                "void helper() {}\nvoid other() {}\n", want, SB_NFILES(want), edits,
                                SB_NFILES(edits)));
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
        {"lib/far.dart", "class Far {\n  void helper() {}\n  void other() {}\n}\n"},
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

/* The row of a file nobody edits, without its scope facts (as a binary without
 * Dart's scope row writes it): the edited file's call into it is answered by a
 * full index, which writes the facts again. The same kind of edit repairs
 * before and after. */
TEST(site_bind_dart_stored_row_without_facts_declines) {
    static const sb_src_t files[] = {
        {"bin/main.dart", "import 'package:app/tools.dart';\n\nvoid run() {\n  helper();\n}\n"},
        {"lib/far.dart", "void helper() {}\n"},
        {"lib/tools.dart", SB_DART_TOOLS}};
    char *tmp = th_mktempdir("sb_dart_nofacts");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_dart_write(dir, files, SB_NFILES(files), 0), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    for (int i = 0; i < 3; i++) {
        bool stripped = i == 1;
        if (stripped) {
            ASSERT_EQ(sb_strip_facts(inc_db, "lib/tools.dart"), 0);
        }
        char body[128];
        snprintf(body, sizeof(body),
                 "import 'package:app/tools.dart';\n\nvoid run() {\n  print(%d);\n  helper();\n}\n",
                 i);
        ASSERT_EQ(th_write_file(TH_PATH(dir, "bin/main.dart"), body), 0);
        ASSERT_EQ(sb_step(dir, inc_db, full_db, stripped ? "row without facts" : "row with facts",
                          stripped ? CBM_INCREMENTAL_ROUTE_FORCED_FULL
                                   : CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
                          stripped ? "scope_facts_missing" : NULL),
                  0);
        ASSERT_TRUE(sb_dart_proven(inc_db, "incremental", "bin.main.run", "lib.tools.helper"));
    }
    th_cleanup(tmp);
    PASS();
}

/* Whether `old_db` in `old_db::attach_raw()` is a type is read from another file than
 * the caller's and the impl's. An update that parses only one of the three gives the
 * edges of a full index: the caller alone, and the file that gets or loses the types.
 * `raw_db` is the owner of the method, so a path through it stands without its type. */
TEST(site_bind_rust_call_form_incremental_equals_full) {
    static const char store[] = "pub struct Store;\n"
                                "impl Store { pub fn sweep_all(&self) -> u32 { 1 } }\n"
                                "impl crate::types::raw_db {\n"
                                "    pub fn attach_raw() -> u32 { 2 }\n"
                                "}\n";
    static const char with_type[] = "pub struct raw_db(pub u32);\npub type old_db = raw_db;\n";
    static const char no_type[] = "pub struct other(pub u32);\n";
    static const char a_function[] = "pub struct raw_db(pub u32);\npub fn old_db() {}\n";
    static const char calls[] = "use crate::types::*;\n"
                                "pub fn on_type() { old_db::attach_raw(); }\n"
                                "pub fn on_owner() { raw_db::attach_raw(); }\n"
                                "pub fn on_module() { codec::sweep_all(); }\n";
    /* Nothing in this file names the file of the type. */
    static const char distant[] = "pub fn from_afar() { old_db::attach_raw(); }\n";
    static const struct {
        const char *what;
        const char *types;
        int attach; /* edges to the method from each of the two callers through old_db */
    } steps[] = {
        {"type lost", no_type, 0},
        {"type gained", with_type, 1},
        {"type now a function", a_function, 0},
        {"function now a type", with_type, 1},
    };
    char *tmp = th_mktempdir("sb_rust_form");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    char text[1024];
    char how[64];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "Cargo.toml"),
                            "[package]\nname = \"app\"\nversion = \"0.1.0\"\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/lib.rs"),
                            "pub mod calls;\npub mod far;\npub mod store;\npub mod types;\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/store.rs"), store), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/types.rs"), with_type), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/calls.rs"), calls), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/far.rs"), distant), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_type", "attach_raw", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_owner", "attach_raw", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "far.from_afar", "attach_raw", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_module", "sweep_all", how, sizeof(how)), 0);

    snprintf(text, sizeof(text), "%s// a second look\n", calls);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/calls.rs"), text), 0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "caller edited", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
                      NULL),
              0);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_type", "attach_raw", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_owner", "attach_raw", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_module", "sweep_all", how, sizeof(how)), 0);

    for (size_t i = 0; i < sizeof(steps) / sizeof(steps[0]); i++) {
        ASSERT_EQ(th_write_file(TH_PATH(dir, "src/types.rs"), steps[i].types), 0);
        ASSERT_EQ(sb_step(dir, inc_db, full_db, steps[i].what, CBM_INCREMENTAL_ROUTE_FORCED_FULL,
                          NULL),
                  0);
        ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_type", "attach_raw", how, sizeof(how)),
                  steps[i].attach);
        ASSERT_EQ(sb_edge(inc_db, "CALLS", "far.from_afar", "attach_raw", how, sizeof(how)),
                  steps[i].attach);
        ASSERT_EQ(sb_edge(inc_db, "CALLS", "calls.on_owner", "attach_raw", how, sizeof(how)), 1);
    }
    th_cleanup(tmp);
    PASS();
}

/* The body of a trait's method takes its types from other files, as any body does: an
 * update of its own file, and one of the file that declares the type, give the edges of
 * a full index. */
TEST(site_bind_rust_trait_body_incremental_equals_full) {
    static const char first[] = "pub struct Config;\n"
                                "impl Config { pub fn describe(&self) -> u32 { 1 } }\n"
                                "pub struct Job;\n"
                                "impl Job { pub fn describe(&self) -> u32 { 2 } }\n"
                                "pub fn next_one() -> Config { Config }\n";
    static const char second[] = "pub struct Config;\n"
                                 "impl Config { pub fn describe(&self) -> u32 { 1 } }\n"
                                 "pub struct Job;\n"
                                 "impl Job { pub fn describe(&self) -> u32 { 2 } }\n"
                                 "pub fn next_one() -> Job { Job }\n";
    static const char draw[] = "use crate::store::next_one;\n"
                               "pub trait Draw { fn fill(&self) { next_one().describe(); } }\n";
    char *tmp = th_mktempdir("sb_rust_trait");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc_db[512];
    char full_db[512];
    char text[512];
    char how[64];
    snprintf(dir, sizeof(dir), "%s/app", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "Cargo.toml"),
                            "[package]\nname = \"app\"\nversion = \"0.1.0\"\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/lib.rs"), "pub mod draw;\npub mod store;\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/store.rs"), first), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/draw.rs"), draw), 0);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "Draw.fill", "Config.describe", how, sizeof(how)), 1);

    snprintf(text, sizeof(text), "%s// a second look\n", draw);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/draw.rs"), text), 0);
    ASSERT_EQ(
        sb_step(dir, inc_db, full_db, "trait edited", CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
        0);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "Draw.fill", "Config.describe", how, sizeof(how)), 1);

    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/store.rs"), second), 0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "the function returns another type",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "Draw.fill", "Job.describe", how, sizeof(how)), 1);
    ASSERT_EQ(sb_edge(inc_db, "CALLS", "Draw.fill", "Config.describe", how, sizeof(how)), 0);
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

/* An explicit import added to a Scala file repairs to what a full index
 * draws (the file re-resolves; the others' facts are read from the store). */
TEST(site_bind_scala_incremental_equals_full) {
    char *tmp = th_mktempdir("sb_scala_incr");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 0), 0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_check_scala(inc_db, "full"));
    /* Shadow imports Other.shared explicitly: K.go's shared is Other's now
     * (an explicit import over the wildcard) */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/c/Shadow.scala"),
                            "package c\n\nimport a.b.Util._\nimport x.y.Other.shared\n\n"
                            "object Shadow {\n  def helper(x: Int): Int = x - 1\n"
                            "  def run(): Int = helper(1) + twice(2)\n}\n\nclass K {\n"
                            "  def twice(x: Int): Int = x\n  def go(): Int = twice(3) + shared(1)\n}\n"
                            "\nobject Lone {\n  def make(n: Int): Int = n\n  def go(): Int = make(1)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala import added",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_TRUE(sb_expect(inc_db, "scala import added", "CALLS", "K.go", "Other.shared",
                          "import_scope"));
    ASSERT_TRUE(sb_expect(inc_db, "scala import added", "CALLS", "K.go", "Util.shared", NULL));
    /* a definition added: Util.scala gains a.b.AObj, which Chain's inner
     * package binds before a.AObj (scalac 2.11.12: Chain.go
     * calls a/b/AObj$.foo). Chain has no edge into Util.scala's new node, so
     * a repair of Util.scala alone would keep Chain's old edge: it declines. */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/a/b/Util.scala"),
                            "package a.b\n\nobject Util {\n  def helper(x: Int): Int = x + 1\n"
                            "  def twice(x: Int): Int = helper(helper(x))\n"
                            "  def shared(x: Int): Int = x\n}\n\n"
                            "class Thing(val n: Int) {\n  def show: String = n.toString\n}\n\n"
                            "object Thing {\n  def make(n: Int): Thing = new Thing(n)\n}\n\n"
                            "case class Box(w: Int)\n\nobject AObj {\n  def foo(): Int = 14\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala definition added",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_symbols_changed"),
              0);
    ASSERT_TRUE(sb_expect(inc_db, "scala definition added", "CALLS", "Chain.go", "Util.AObj.foo",
                          "import_scope"));
    ASSERT_TRUE(
        sb_expect(inc_db, "scala definition added", "CALLS", "Chain.go", "AObj.AObj.foo", NULL));
    /* Control: an edit inside a body (it adds and removes no definition name)
     * repairs while every stored row has its facts. */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/c/Shadow.scala"),
                            "package c\n\nimport a.b.Util._\nimport x.y.Other.shared\n\n"
                            "object Shadow {\n  def helper(x: Int): Int = x - 2\n"
                            "  def run(): Int = helper(1) + twice(2)\n}\n\nclass K {\n"
                            "  def twice(x: Int): Int = x\n  def go(): Int = twice(3) + shared(1)\n}\n"
                            "\nobject Lone {\n  def make(n: Int): Int = n\n  def go(): Int = make(1)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala body edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    /* The same kind of edit with one stored Scala row without its `is` facts,
     * the only difference from the control. A Scala row written by a binary
     * without the Scala scope row has no `is` and is otherwise the same row,
     * so the stripped row stands for it: the repair cannot read that file's
     * scope beside the edited file's facts, and declines to a full index,
     * which writes the facts again. */
    ASSERT_EQ(sb_strip_facts(inc_db, "src/x/y/Other.scala"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/c/Shadow.scala"),
                            "package c\n\nimport a.b.Util._\nimport x.y.Other.shared\n\n"
                            "object Shadow {\n  def helper(x: Int): Int = x - 3\n"
                            "  def run(): Int = helper(1) + twice(2)\n}\n\nclass K {\n"
                            "  def twice(x: Int): Int = x\n  def go(): Int = twice(3) + shared(1)\n}\n"
                            "\nobject Lone {\n  def make(n: Int): Int = n\n  def go(): Int = make(1)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "stored scala row without facts",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_facts_missing"),
              0);
    th_cleanup(tmp);
    PASS();
}

/* A deleted Scala file whose stored facts cannot be read: what it defined is
 * not known, so the repair declines as it does for a row without facts that
 * stays (its package mates and importers may have bound its names). */
TEST(site_bind_scala_deleted_file_without_facts_declines) {
    char *tmp = th_mktempdir("sb_scala_deleted_nofacts");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 0), 0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_EQ(sb_strip_facts(inc_db, "src/x/y/Other.scala"), 0);
    ASSERT_EQ(remove(TH_PATH(dir, "src/x/y/Other.scala")), 0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "deleted scala file without facts",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_facts_missing"),
              0);
    th_cleanup(tmp);
    PASS();
}

/* Counted lookup work of one Scala file with n objects, each with a member
 * call, an imported call and a lambda parameter named like a call. */
static uint64_t sb_scala_work(int n) {
    char *tmp = th_mktempdir("sb_scala_grow");
    if (!tmp) {
        return 0;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    if (th_write_file(TH_PATH(dir, "src/lib/Lib.scala"),
                      "package lib\n\nobject Lib {\n  def helper(x: Int): Int = x\n}\n") != 0) {
        th_cleanup(tmp);
        return 0;
    }
    size_t cap = (size_t)n * 200 + 64;
    char *body = malloc(cap);
    if (!body) {
        th_cleanup(tmp);
        return 0;
    }
    size_t len = (size_t)snprintf(body, cap, "package g\n\nimport lib.Lib._\n\n");
    for (int i = 0; i < n; i++) {
        len += (size_t)snprintf(body + len, cap - len,
                                "object O%d {\n  def m%d(x: Int): Int = x\n"
                                "  def c%d(f: Int): Int = List(1).map(f => f + 1).sum + m%d(1) + "
                                "helper(2) + f\n}\n\n",
                                i, i, i, i);
    }
    int rc = th_write_file(TH_PATH(dir, "src/g/Big.scala"), body);
    free(body);
    char db[512];
    snprintf(db, sizeof(db), "%s/g.db", tmp);
    uint64_t before = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    uint64_t work = cbm_pipeline_site_bind_test_lookup_steps() - before;
    th_cleanup(tmp);
    return rc == 0 ? work : 0;
}

TEST(site_bind_scala_lookup_work_grows_linearly) {
    uint64_t w1 = sb_scala_work(20);
    uint64_t w4 = sb_scala_work(80);
    uint64_t w16 = sb_scala_work(320);
    printf("\n  scala lookups: %llu / %llu / %llu at 1x / 4x / 16x\n", (unsigned long long)w1,
           (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_GT(w1, 0);
    ASSERT_TRUE(w4 * 2 <= w1 * 9);
    ASSERT_TRUE(w16 * 2 <= w4 * 9);
    PASS();
}

/* Eight Scala shapes where a lookup by name and the compilers disagree, each decided
 * by the bytecode of scalac 2.11.12 and Scala 3.3.4 (both agree):
 * 1 anyref: wait, hashCode, notifyAll, getClass are AnyRef's (inherited by
 * every template), never the imported Helpers'; 2 typealias: Foo(3) is X.Foo
 * (a type alias binds no term); 3 typeterm: Foo(3) is Other.Foo (a trait is
 * no term; `import Other._` is relative); 4 relimport: `import Helpers._` in
 * package ri is ri.Helpers (an import path resolves from the enclosing
 * package outward), never the root's; 5 anon: an anonymous `new Base {..}`
 * inherits Base.helper (only U.c calls Util.helper); 6 inhoverload: an own
 * helper(Int) beside an inherited helper(String) is no proof (C.go and R.go
 * call Base's); 7 shadow: a for generator binds f (only i() calls Lib.f);
 * 8 infix: `a max b`, `xs contains 3` are method calls on the left operand. */
static const char *const SB_SCALA_SHAPES[][2] = {
    {"anyref/Helpers.scala",
     "package inh\n"
     "object Helpers {\n"
     "  def wait(ms: Int): Int = ms\n"
     "  def hashCode(x: Int): Int = x\n"
     "  def notifyAll(x: Int): Int = x\n"
     "  def getClass(x: Int): Int = x\n"
     "}\n"},
    {"anyref/Main.scala",
     "package inh\n"
     "import inh.Helpers._\n"
     "object Main {\n"
     "  def run(): Unit = { wait(10) }\n"
     "}\n"
     "class K {\n"
     "  def h(): Int = hashCode()\n"
     "  def n(): Unit = notifyAll()\n"
     "  def c(): Any = getClass()\n"
     "}\n"},
    {"typealias/X.scala",
     "package ta\n"
     "object X { def Foo(x: Int): Int = x }\n"},
    {"typealias/H.scala",
     "package ta\n"
     "import ta.X._\n"
     "object Holder { type Foo = Int; def go(): Int = Foo(3) }\n"},
    {"typeterm/Other.scala",
     "package tt\n"
     "object Other { def Foo(x: Int): Int = x }\n"},
    {"typeterm/U.scala",
     "package tt\n"
     "import Other._\n"
     "trait Foo\n"
     "object U { def go(): Int = Foo(3) }\n"},
    {"relimport/Inh.scala",
     "package ri\n"
     "object Helpers { def ping(): Int = 2 }\n"},
    {"relimport/Root.scala",
     "object Helpers { def ping(): Int = 1 }\n"},
    {"relimport/U.scala",
     "package ri\n"
     "import Helpers._\n"
     "object U { def go(): Int = ping() }\n"},
    {"relimport/V.scala",
     "package ri\n"
     "import Helpers.ping\n"
     "object V { def go(): Int = ping() }\n"},
    {"anon/Base.scala",
     "package an\n"
     "trait Base { def helper(): Int = 1 }\n"
     "object Util { def helper(): Int = 2 }\n"},
    {"anon/U.scala",
     "package an\n"
     "import an.Util._\n"
     "object U {\n"
     "  def a(): Base = new Base { def go(): Int = helper() }\n"
     "  val b: Base = new Base { val x: Int = helper() }\n"
     "  def c(): Int = helper()\n"
     "}\n"},
    {"inhoverload/Base.scala",
     "package io\n"
     "trait Base { def helper(x: String): Int = 1 }\n"},
    {"inhoverload/C.scala",
     "package io\n"
     "class C extends Base {\n"
     "  def helper(x: Int): Int = 2\n"
     "  def go(): Int = helper(\"s\")\n"
     "}\n"},
    {"inhoverload/Q.scala",
     "package io\n"
     "object Q extends Base { def helper(x: Int): Int = 3 }\n"
     "object R { def go(): Int = Q.helper(\"s\") }\n"},
    {"shadow/Lib.scala",
     "package sh\n"
     "object Lib { def f(x: Int): Int = x }\n"},
    {"shadow/Use.scala",
     "package sh\n"
     "import sh.Lib._\n"
     "object Use {\n"
     "  def a(): Int = { def f(x: Int): Int = x + 1; f(1) }\n"
     "  def b(f: Int => Int): Int = f(2)\n"
     "  def c(): Int = { val f = (x: Int) => x; f(3) }\n"
     "  def d(o: Option[Int => Int]): Int = o match { case Some(f) => f(4); case None => 0 }\n"
     "  def e(): List[Int] = for (f <- List((x: Int) => x)) yield f(5)\n"
     "  def h(): List[Int] = List((x: Int) => x).map(f => f(6))\n"
     "  def i(): Int = f(7)\n"
     "}\n"},
    {"infix/Tools.scala",
     "package ix\n"
     "object Tools { def max(a: Int): Int = a; def contains(x: Int): Boolean = true }\n"},
    {"infix/U.scala",
     "package ix\n"
     "import ix.Tools._\n"
     "object U {\n"
     "  def go(a: Int, b: Int): Int = a max b\n"
     "  def has(xs: List[Int]): Boolean = xs contains 3\n"
     "}\n"},
};

/* CALLS edges the layer proved (strategy import_scope) into a node whose QN
 * ends in `.tgt`. */
static int sb_calls_proven_to(const char *db, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id "
                           "WHERE e.type = 'CALLS' AND t.qualified_name LIKE '%.' || ?1 "
                           "AND json_extract(e.properties, '$.strategy') = 'import_scope'",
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

static int sb_proven_expect(const char *db, const char *row, const char *tgt, int want) {
    int got = sb_calls_proven_to(db, tgt);
    if (got != want) {
        printf("\n  %s: %d proven call(s) into %s, want %d\n", row, got, tgt, want);
    }
    return got == want;
}

TEST(site_bind_scala_shapes_bind_as_the_compilers_do) {
    char *tmp = th_mktempdir("sb_scala_shapes");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_SHAPES) / sizeof(SB_SCALA_SHAPES[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_SHAPES[i][0]), SB_SCALA_SHAPES[i][1]);
    }
    char db[512];
    snprintf(db, sizeof(db), "%s/shapes.db", tmp);
    int indexed = rc == 0 ? sb_index(dir, db, 1, NULL) : -1;
    int ok = indexed == 0;
    if (ok) {
        ok &= sb_proven_expect(db, "1 anyref", "anyref.Helpers.Helpers.wait", 0);
        ok &= sb_proven_expect(db, "1 anyref", "anyref.Helpers.Helpers.hashCode", 0);
        ok &= sb_proven_expect(db, "1 anyref", "anyref.Helpers.Helpers.notifyAll", 0);
        ok &= sb_proven_expect(db, "1 anyref", "anyref.Helpers.Helpers.getClass", 0);
        ok &= sb_proven_expect(db, "2 typealias", "typealias.X.X.Foo", 1);
        ok &= sb_proven_expect(db, "2 typealias", "typealias.H.Holder.Foo", 0);
        ok &= sb_proven_expect(db, "3 typeterm", "typeterm.Other.Other.Foo", 1);
        ok &= sb_proven_expect(db, "3 typeterm", "typeterm.U.Foo", 0);
        ok &= sb_proven_expect(db, "4 relimport", "relimport.Inh.Helpers.ping", 2);
        ok &= sb_proven_expect(db, "4 relimport", "relimport.Root.Helpers.ping", 0);
        ok &= sb_proven_expect(db, "5 anon", "anon.Base.Util.helper", 1);
        ok &= sb_proven_expect(db, "6 inhoverload", "inhoverload.C.C.helper", 0);
        ok &= sb_proven_expect(db, "6 inhoverload", "inhoverload.Q.Q.helper", 0);
        ok &= sb_proven_expect(db, "7 shadow", "shadow.Lib.Lib.f", 1);
        ok &= sb_proven_expect(db, "8 infix", "infix.Tools.Tools.max", 0);
        ok &= sb_proven_expect(db, "8 infix", "infix.Tools.Tools.contains", 0);
    }
    th_cleanup(tmp);
    ASSERT_EQ(indexed, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* Counted lookup work of two import shapes at n: (0, wild) n files
 * `object O_i { def g_i }`, one file with n wildcard imports and n calls;
 * (1, bodyimp) one object with n methods `{ import sg.Lib._; f() }`;
 * (2, pkgwild) n objects `O_i` in package p, one file each, and n files
 * `package q; import p._; object U_i { def c(): Int = O_i.g() }`: every file
 * imports the same package of n members. Indexed with `workers`. */
static uint64_t sb_scala_import_work(int n, int shape, int workers) {
    char *tmp = th_mktempdir("sb_scala_imports");
    if (!tmp) {
        return 0;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    size_t cap = (size_t)n * 96 + 256;
    char *body = malloc(cap);
    int rc = body ? 0 : -1;
    size_t len = 0;
    if (rc == 0 && shape == 0) {
        len = (size_t)snprintf(body, cap, "package q\n\n");
        for (int i = 0; i < n && rc == 0; i++) {
            char rel[64];
            char obj[128];
            snprintf(rel, sizeof(rel), "src/p/O%d.scala", i);
            snprintf(obj, sizeof(obj), "package p\n\nobject O%d {\n  def g%d(): Int = %d\n}\n", i, i, i);
            rc = th_write_file(TH_PATH(dir, rel), obj);
            len += (size_t)snprintf(body + len, cap - len, "import p.O%d._\n", i);
        }
        len += (size_t)snprintf(body + len, cap - len, "\nobject U {\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len, "  def c%d(): Int = g%d()\n", i, i);
        }
        snprintf(body + len, cap - len, "}\n");
    } else if (rc == 0 && shape == 2) {
        for (int i = 0; i < n && rc == 0; i++) {
            char rel[64];
            char src[192];
            snprintf(rel, sizeof(rel), "src/p/O%d.scala", i);
            snprintf(src, sizeof(src), "package p\n\nobject O%d {\n  def g(): Int = %d\n}\n", i, i);
            rc = th_write_file(TH_PATH(dir, rel), src);
            snprintf(rel, sizeof(rel), "src/q/U%d.scala", i);
            snprintf(src, sizeof(src),
                     "package q\n\nimport p._\n\nobject U%d {\n  def c(): Int = O%d.g()\n}\n", i, i);
            rc = rc == 0 ? th_write_file(TH_PATH(dir, rel), src) : rc;
        }
        len = (size_t)snprintf(body, cap, "package q\n");
    } else if (rc == 0) {
        rc = th_write_file(TH_PATH(dir, "src/sg/Lib.scala"),
                           "package sg\n\nobject Lib {\n  def f(): Int = 1\n}\n");
        len = (size_t)snprintf(body, cap, "package q\n\nobject B {\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len,
                                    "  def m%d(): Int = { import sg.Lib._; f() }\n", i);
        }
        snprintf(body + len, cap - len, "}\n");
    }
    if (rc == 0) {
        rc = th_write_file(TH_PATH(dir, "src/q/Big.scala"), body);
    }
    free(body);
    char db[512];
    snprintf(db, sizeof(db), "%s/imports.db", tmp);
    uint64_t before = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index(dir, db, workers, NULL) : rc;
    uint64_t work = cbm_pipeline_site_bind_test_lookup_steps() - before;
    th_cleanup(tmp);
    return rc == 0 ? work : 0;
}

TEST(site_bind_scala_import_shapes_grow_linearly) {
    static const char *const names[] = {"wild", "bodyimp", "pkgwild"};
    for (int shape = 0; shape < 3; shape++) {
        uint64_t w1 = sb_scala_import_work(50, shape, 1);
        uint64_t w4 = sb_scala_import_work(200, shape, 1);
        uint64_t w16 = sb_scala_import_work(800, shape, 1);
        printf("\n  %s lookups: %llu / %llu / %llu at 50 / 200 / 800", names[shape],
               (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
        ASSERT_GT(w1, 0);
        ASSERT_TRUE(w4 * 2 <= w1 * 9);
        ASSERT_TRUE(w16 * 2 <= w4 * 9);
    }
    printf("\n");
    PASS();
}

/* Which wildcard target has a member of a name is read from the run's
 * closure, whose owners index is built when it is sealed, before any worker
 * starts, and only read after: the package shape counts the same lookups with
 * two workers (the parallel route) as with one. */
TEST(site_bind_scala_import_index_is_shared_by_workers) {
    uint64_t one = sb_scala_import_work(200, 2, 1);
    uint64_t two = sb_scala_import_work(200, 2, 2);
    printf("\n  pkgwild lookups at 200: %llu with one worker, %llu with two\n",
           (unsigned long long)one, (unsigned long long)two);
    ASSERT_GT(one, 0);
    ASSERT_EQ(two, one);
    PASS();
}

/* An own member of a template with parents is proven only when every
 * ancestor is known and none has the name. Each compiled case decided by
 * scalac 2.11.12 and Scala 3.3.4;
 * twotmpl is the layer's only (two templates of one name do not compile).
 * Proven: ownany (trait extends Any), ownser (extends Serializable), ownrepo
 * (a chain and a mixin of the run), nested (a parent the enclosing object
 * defines), relimp (a parent by a relative import), ownprod g (Product with
 * Serializable written out), selftype T2.k (a self type without k), overload
 * (two own g, one node). Condition 1: T's own g(String) beside the self
 * type's g(Int): g(1) is the self type's, never proven. Condition 2, unknown
 * stays possible: a parent outside the run, a parent behind a wildcard of a
 * package outside the run, through a type alias, a self type that is a type
 * parameter of the template or of the class around it, a refinement, a path
 * through a class parameter (pathpkg: a package of that name has a Base too),
 * the parent's class parameter g against an imported g, two templates of one
 * name. Condition 3: Product's canEqual and AnyRef's hashCode are never
 * proven. A case class has parents (Product, Serializable): caseclass's own
 * canEqual(Any, Any) beside the synthetic canEqual(Any) that canEqual(1)
 * calls is possible, its own g proven. synth, members the compiler writes
 * and no definition carries: Foo.apply(1) and the companion's bare apply(2)
 * call the synthetic apply(Int) beside the companion's own apply(String),
 * never proven to the own one; a bare copy(a = 2) inside a case class is
 * its own synthetic copy, never the imported Util.copy. Scala 3 only (export, extension: the
 * template's members are not read; Scala 3.3.4): C's own g stays
 * possible, the imported Util.k and Util.twice are never proven. */
static const char *const SB_SCALA_ANCESTRY[][2] = {
    {"ownany/Util.scala",
     "package oa\n"
     "object Util { def g(x: Int): Int = 0 }\n"},
    {"ownany/T.scala",
     "package oa\n"
     "import oa.Util._\n"
     "trait T extends Any { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"ownser/Util.scala",
     "package os\n"
     "object Util { def g(x: Int): Int = 0 }\n"},
    {"ownser/A.scala",
     "package os\n"
     "import os.Util._\n"
     "class A extends Serializable { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"ownrepo/B.scala",
     "package orp\n"
     "trait B0 { def h0(): Int = 0 }\n"
     "trait B1 extends B0 { def h1(): Int = 1 }\n"
     "trait M { def m(): Int = 2 }\n"
     "object Util { def g(x: Int): Int = 0 }\n"},
    {"ownrepo/C.scala",
     "package orp\n"
     "import orp.Util._\n"
     "class C extends B1 with M { def g(x: Int): Int = x; def go(): Int = g(1) + h0() + m() }\n"},
    {"nested/O.scala",
     "package ne\n"
     "object Outer {\n"
     "  trait Base { def h(): Int = 1 }\n"
     "  class C extends Base { def g(x: Int): Int = x; def go(): Int = g(1) }\n"
     "}\n"},
    {"relimp/sub/Base.scala",
     "package rq.sub\n"
     "trait Base { def h(): Int = 1 }\n"},
    {"relimp/C.scala",
     "package rq\n"
     "import sub.Base\n"
     "class C extends Base { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"ownprod/P.scala",
     "package op\n"
     "class P extends Product with Serializable {\n"
     "  def g(x: Int): Int = x\n"
     "  def canEqual(that: Any): Boolean = true\n"
     "  def productArity: Int = 0\n"
     "  def productElement(n: Int): Any = n\n"
     "  def hashCode(x: Int): Int = x\n"
     "  def go(): Int = g(1)\n"
     "  def ce(): Boolean = canEqual(1)\n"
     "  def hh(): Int = hashCode(2)\n"
     "}\n"},
    {"selftype/S.scala",
     "package st\n"
     "trait S { def g(x: Int): Int = 0 }\n"
     "trait S2 { def h(): Int = 0 }\n"},
    {"selftype/T.scala",
     "package st\n"
     "trait T { self: S => def g(s: String): Int = 1; def go(): Int = g(1) }\n"
     "trait T2 { self: S2 => def k(x: Int): Int = x; def go2(): Int = k(1) }\n"},
    {"outside/C.scala",
     "package ou\n"
     "class C extends java.util.ArrayList[Integer] {\n"
     "  def g(x: Int): Int = x\n"
     "  def go(): Int = g(1)\n"
     "}\n"},
    {"wildout/Base.scala",
     "package wo\n"
     "trait Base { def h(): Int = 1 }\n"},
    {"wildout/C.scala",
     "package wo\n"
     "import java.util._\n"
     "class C extends Base { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"alias/Base.scala",
     "package al\n"
     "trait Base { def h(): Int = 1 }\n"
     "object Al { type B = Base }\n"},
    {"alias/C.scala",
     "package al\n"
     "class C extends Al.B { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"typeparam/C.scala",
     "package tp\n"
     "trait C[T] { self: T => def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"refine/R.scala",
     "package rf\n"
     "trait Base { def h(): Int = 1 }\n"
     "trait R { self: Base { def k(): Int } => def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"pathdep/O.scala",
     "package pd\n"
     "class Ctx { trait Base { def h(): Int = 1 } }\n"
     "class Outer(val ctx: Ctx) {\n"
     "  class Inner extends ctx.Base { def g(x: Int): Int = x; def go(): Int = g(1) }\n"
     "}\n"},
    {"pathpkg/ctx/Base.scala",
     "package pp.ctx\n"
     "trait Base { def h(): Int = 2 }\n"},
    {"pathpkg/O.scala",
     "package pp\n"
     "class Ctx { trait Base { def h(): Int = 1 } }\n"
     "class Outer(val ctx: Ctx) {\n"
     "  class Inner extends ctx.Base { def g(x: Int): Int = x; def go(): Int = g(1) }\n"
     "}\n"},
    {"classparam/P.scala",
     "package cp\n"
     "object Util { def g(x: Int): Int = 0 }\n"
     "class P(val g: Int => Int)\n"},
    {"classparam/C.scala",
     "package cp\n"
     "import cp.Util._\n"
     "class C extends P(x => x) { def go(): Int = g(1) }\n"},
    {"outerparam/X.scala",
     "package otp\n"
     "trait X { def h(): Int = 1 }\n"
     "object Util { def g(x: Int): Int = 0 }\n"},
    {"outerparam/O.scala",
     "package otp\n"
     "import otp.Util._\n"
     "class Outer[X] {\n"
     "  trait C { self: X => def g(x: Int): Int = x; def go(): Int = g(1) }\n"
     "}\n"},
    {"twotmpl/a/B.scala",
     "package tw\n"
     "class B { def h(): Int = 1 }\n"},
    {"twotmpl/b/B.scala",
     "package tw\n"
     "class B { def h(): Int = 2 }\n"},
    {"twotmpl/C.scala",
     "package tw\n"
     "class C extends B { def g(x: Int): Int = x; def go(): Int = g(1) }\n"},
    {"caseclass/Util.scala",
     "package cc\n"
     "object Util { def g(x: Int): Int = 0 }\n"},
    {"caseclass/P.scala",
     "package cc\n"
     "import cc.Util._\n"
     "case class P(a: Int) {\n"
     "  def canEqual(x: Any, y: Any): Boolean = true\n"
     "  def g(x: Int): Int = x\n"
     "  def go(): Boolean = canEqual(1)\n"
     "  def go2(): Int = g(1)\n"
     "}\n"},
    {"synth/U.scala",
     "package sy\n"
     "object Util { def copy(a: Int): Int = a }\n"},
    {"synth/F.scala",
     "package sy\n"
     "import sy.Util._\n"
     "trait Inst { def h(): Int = 1 }\n"
     "case class Foo(a: Int)\n"
     "object Foo extends Inst {\n"
     "  def apply(s: String): Foo = new Foo(s.length)\n"
     "  def mk(): Foo = apply(2)\n"
     "}\n"
     "case class Bar(a: Int)\n"
     "object Bar extends Inst { def h2(): Int = 2 }\n"
     "case class Baz(a: Int) {\n"
     "  def again(): Baz = copy(a = 2)\n"
     "}\n"
     "object Use {\n"
     "  def go(): Foo = Foo.apply(1)\n"
     "  def go2(): Foo = Foo(3)\n"
     "  def go3(): Bar = Bar.apply(1)\n"
     "  def go4(): Bar = Bar(4)\n"
     "  def go5(b: Bar): Int = b match { case Bar(x) => x }\n"
     "}\n"},
    {"export/B.scala",
     "package ex\n"
     "trait Base { def h(): Int = 1 }\n"
     "object Impl { def k(x: Int): Int = 0 }\n"
     "object Util { def k(x: Int): Int = 1 }\n"},
    {"export/C.scala",
     "package ex\n"
     "import ex.Util._\n"
     "class C extends Base {\n"
     "  export Impl.k\n"
     "  def g(x: Int): Int = x\n"
     "  def go(): Int = g(1) + k(2)\n"
     "}\n"},
    {"extension/B.scala",
     "package xt\n"
     "trait Base { def h(): Int = 1 }\n"
     "object Util { def twice(x: Int): Int = 0 }\n"},
    {"extension/C.scala",
     "package xt\n"
     "import xt.Util._\n"
     "class C extends Base {\n"
     "  extension (x: Int) def twice: Int = x * 2\n"
     "  def g(x: Int): Int = x\n"
     "  def go(): Int = twice(3) + g(1)\n"
     "}\n"},
    {"overload/C.scala",
     "package ov\n"
     "trait Base { def h(): Int = 1 }\n"
     "class C extends Base {\n"
     "  def g(x: Int): Int = x\n"
     "  def g(s: String): Int = 1\n"
     "  def go(): Int = g(1)\n"
     "}\n"},
};

static const struct {
    const char *row;
    const char *tgt;
    int want;
} SB_SCALA_ANCESTRY_WANT[] = {
    {"ownany", "ownany.T.T.g", 1},
    {"ownser", "ownser.A.A.g", 1},
    {"ownrepo", "ownrepo.C.C.g", 1},
    {"nested", "nested.O.Outer.C.g", 1},
    {"relimp", "relimp.C.C.g", 1},
    {"ownprod g", "ownprod.P.P.g", 1},
    {"ownprod canEqual", "ownprod.P.P.canEqual", 0},
    {"ownprod hashCode", "ownprod.P.P.hashCode", 0},
    {"selftype T", "selftype.T.T.g", 0},
    {"selftype T2", "selftype.T.T2.k", 1},
    {"outside", "outside.C.C.g", 0},
    {"wildout", "wildout.C.C.g", 0},
    {"alias", "alias.C.C.g", 0},
    {"typeparam", "typeparam.C.C.g", 0},
    {"outerparam", "outerparam.O.Outer.C.g", 0},
    {"refine", "refine.R.R.g", 0},
    {"pathdep", "pathdep.O.Outer.Inner.g", 0},
    {"pathpkg", "pathpkg.O.Outer.Inner.g", 0},
    {"classparam", "classparam.P.Util.g", 0},
    {"twotmpl", "twotmpl.C.C.g", 0},
    {"overload", "overload.C.C.g", 1},
    {"caseclass canEqual", "caseclass.P.P.canEqual", 0},
    {"caseclass g", "caseclass.P.P.g", 1},
    {"synth Foo.apply", "synth.F.Foo.apply", 0},
    {"synth Util.copy", "synth.U.Util.copy", 0},
    {"export g", "export.C.C.g", 0},
    {"export k", "export.B.Util.k", 0},
    {"extension twice", "extension.B.Util.twice", 0},
    {"extension g", "extension.C.C.g", 0},
};

TEST(site_bind_scala_own_member_proven_when_every_ancestor_is_known) {
    char *tmp = th_mktempdir("sb_scala_ancestry");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_ANCESTRY) / sizeof(SB_SCALA_ANCESTRY[0]) && rc == 0;
         i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_ANCESTRY[i][0]), SB_SCALA_ANCESTRY[i][1]);
    }
    char db[512];
    snprintf(db, sizeof(db), "%s/ancestry.db", tmp);
    int indexed = rc == 0 ? sb_index(dir, db, 1, NULL) : -1;
    int ok = indexed == 0;
    size_t nwant = sizeof(SB_SCALA_ANCESTRY_WANT) / sizeof(SB_SCALA_ANCESTRY_WANT[0]);
    for (size_t i = 0; indexed == 0 && i < nwant; i++) {
        ok &= sb_proven_expect(db, SB_SCALA_ANCESTRY_WANT[i].row, SB_SCALA_ANCESTRY_WANT[i].tgt,
                               SB_SCALA_ANCESTRY_WANT[i].want);
    }
    th_cleanup(tmp);
    ASSERT_EQ(indexed, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* Counted lookup and ancestry work at n: (0, chain) one file of n traits, each
 * extending the one before, with an own m_i and an overriding o, calling m_i,
 * m_(i-1), o and the root's g; (1, wide) n traits P_i with p_i and one class
 * extending all of them, with own w_i, calling w_i and p_i. */
static int sb_scala_ancestry_work(int n, int shape, uint64_t *lookup, uint64_t *ancestry) {
    char *tmp = th_mktempdir("sb_scala_ancestry_growth");
    if (!tmp) {
        return -1;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    size_t cap = (size_t)n * 256 + 256;
    char *body = malloc(cap);
    int rc = body ? 0 : -1;
    size_t len = 0;
    if (rc == 0 && shape == 0) {
        len = (size_t)snprintf(body, cap,
                               "package dc\n\ntrait T0 { def g(x: Int): Int = x; "
                               "def o(x: Int): Int = x; def m0(x: Int): Int = x }\n");
        for (int i = 1; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len,
                                    "trait T%d extends T%d { override def o(x: Int): Int = x; "
                                    "def m%d(x: Int): Int = x; "
                                    "def c%d(): Int = m%d(1) + m%d(1) + o(1) + g(1) }\n",
                                    i, i - 1, i, i, i, i - 1);
        }
    } else if (rc == 0) {
        len = (size_t)snprintf(body, cap, "package wd\n\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len, "trait P%d { def p%d(x: Int): Int = x }\n",
                                    i, i);
        }
        len += (size_t)snprintf(body + len, cap - len, "\nclass W extends P0");
        for (int i = 1; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len, " with P%d", i);
        }
        len += (size_t)snprintf(body + len, cap - len, " {\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len,
                                    "  def w%d(x: Int): Int = x\n  def c%d(): Int = w%d(1) + p%d(1)\n",
                                    i, i, i, i);
        }
        snprintf(body + len, cap - len, "}\n");
    }
    if (rc == 0) {
        rc = th_write_file(TH_PATH(dir, "src/b/Big.scala"), body);
    }
    free(body);
    char db[512];
    snprintf(db, sizeof(db), "%s/bg.db", tmp);
    uint64_t l0 = cbm_pipeline_site_bind_test_lookup_steps();
    uint64_t a0 = cbm_pipeline_site_bind_test_ancestry_steps();
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    *lookup = cbm_pipeline_site_bind_test_lookup_steps() - l0;
    *ancestry = cbm_pipeline_site_bind_test_ancestry_steps() - a0;
    th_cleanup(tmp);
    return rc;
}

TEST(site_bind_scala_ancestry_grows_linearly) {
    static const char *const names[] = {"chain", "wide"};
    for (int shape = 0; shape < 2; shape++) {
        uint64_t l[3] = {0};
        uint64_t a[3] = {0};
        static const int ns[3] = {50, 200, 800};
        for (int k = 0; k < 3; k++) {
            ASSERT_EQ(sb_scala_ancestry_work(ns[k], shape, &l[k], &a[k]), 0);
        }
        printf("\n  %s: lookups %llu / %llu / %llu, ancestry %llu / %llu / %llu at 50 / 200 / 800",
               names[shape], (unsigned long long)l[0], (unsigned long long)l[1],
               (unsigned long long)l[2], (unsigned long long)a[0], (unsigned long long)a[1],
               (unsigned long long)a[2]);
        ASSERT_GT(l[0], 0);
        ASSERT_GT(a[0], 0);
        ASSERT_TRUE(l[1] * 2 <= l[0] * 9);
        ASSERT_TRUE(l[2] * 2 <= l[1] * 9);
        ASSERT_TRUE(a[1] * 2 <= a[0] * 9);
        ASSERT_TRUE(a[2] * 2 <= a[1] * 9);
    }
    printf("\n");
    PASS();
}

/* Condition 5. A repair whose ancestor comes from its stored row reads it as
 * the full route does (its given k, a member with no graph node whose full
 * name only the stored ASSIGN carries, counts: Util.k is not proven; Scala 3,
 * layer only); a parent that
 * gains a member of the name turns the child's proven edge back: the repair
 * declines (scope_symbols_changed), it does not bring the ancestor's rows. */
TEST(site_bind_scala_ancestor_change_reaches_the_child_on_both_routes) {
    char *tmp = th_mktempdir("sb_scala_ancestry_inc");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/ia/Base.scala"),
                            "package ia\n\ntrait Base {\n  def h(): Int = 1\n"
                            "  given k: (Int => Int) = x => x\n}\n\nobject Util {\n"
                            "  def k(x: Int): Int = 0\n}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/ia/C.scala"),
                            "package ia\n\nimport ia.Util._\n\nclass C extends Base {\n"
                            "  def g(x: Int): Int = x\n  def go(): Int = g(1) + k(1)\n}\n"),
              0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_expect(inc_db, "full", "CALLS", "C.go", "C.g", "import_scope"));
    ASSERT_TRUE(sb_not_scope(inc_db, "full", "C.go", "Util.k"));
    /* the child's body changes, its facts do not: a repair over Base's row */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/ia/C.scala"),
                            "package ia\n\nimport ia.Util._\n\nclass C extends Base {\n"
                            "  def g(x: Int): Int = x\n  def go(): Int = g(2) + k(3)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala child edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_TRUE(sb_expect(inc_db, "scala child edited", "CALLS", "C.go", "C.g", "import_scope"));
    ASSERT_TRUE(sb_not_scope(inc_db, "scala child edited", "C.go", "Util.k"));
    /* the parent gains g: C's g(2) may be an inherited overload now */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/ia/Base.scala"),
                            "package ia\n\ntrait Base {\n  def h(): Int = 1\n"
                            "  given k: (Int => Int) = x => x\n  def g(s: String): Int = 0\n}\n\n"
                            "object Util {\n  def k(x: Int): Int = 0\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala parent gains the name",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_symbols_changed"),
              0);
    ASSERT_TRUE(sb_not_scope(inc_db, "scala parent gains the name", "C.go", "C.g"));
    th_cleanup(tmp);
    PASS();
}

/* Access, each case decided by the bytecode of scalac 2.11.12 and Scala 3.3.4
 * (both agree but where noted): a member the importer cannot access is passed
 * over at the wildcard level, and the name binds lower or outside the run
 * (Predef's require: private, protected, private[this] in va..vc; private[vd]
 * outside vd; the outer package's member in vf.g), inside vd it binds; a
 * parent's private member is not inherited (wa, wb: the package object's or
 * the import's helper), a protected one is (wc: Base's, never proven); the
 * companion's private member through an import (xa) is Scala 3's and not
 * scalac 2.11.12's: no answer; its private[this] one (xb) is passed over by
 * both; an import through an inaccessible owner (ya, yb) and a qualifier no
 * enclosing scope names (yc) do not compile: never proven. A template's
 * private[O] is seen inside O and passed over outside it (ta: the package
 * object's helper), protected[tb] inside tb and not in tc; an inner class sees
 * its outer class's private member (td), an outer object not an inner one's
 * (te: the package object's); a Scala 3 top-level private def is seen from
 * another file of its package (tf.b, Scala 3.3.4 alone: scalac 2.11.12 has no
 * top-level defs); a private constructor leaves its class public (tg: `new
 * A(..)` is the class); a companion object's protected member is not seen from
 * a subclass of its class in another package (th, ti.r: the package object's
 * helper). */
static const char *const SB_SCALA_ACCESS[][2] = {
    {"src/va/Checks.scala",
     "package va\n\nobject Checks {\n  private def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/ua/Use.scala",
     "package ua\n\nimport va.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/vb/Checks.scala",
     "package vb\n\nobject Checks {\n  protected def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/ub/Use.scala",
     "package ub\n\nimport vb.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/vc/Checks.scala",
     "package vc\n\nobject Checks {\n  private[this] def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/uc/Use.scala",
     "package uc\n\nimport vc.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/vd/Checks.scala",
     "package vd\n\nobject Checks {\n  private[vd] def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/ud/Use.scala",
     "package ud\n\nimport vd.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/vd/UseIn.scala",
     "package vd\n\nimport vd.Checks._\n\nobject UseIn {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/ve/Checks.scala",
     "package ve\n\nobject Checks {\n  private def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/vf/package.scala",
     "package object vf {\n  def require(c: Boolean): Unit = ()\n}\n"},
    {"src/vf/g/Use.scala",
     "package vf\npackage g\n\nimport ve.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/vg/Checks.scala",
     "package vg\n\nobject Checks {\n  def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/ug/Use.scala",
     "package ug\n\nimport vg.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/wa/Base.scala",
     "package wa\n\nclass Base {\n  private def helper(): Int = 1\n  def b(): Int = helper()\n}\n"},
    {"src/wa/package.scala",
     "package object wa {\n  def helper(): Int = 2\n}\n"},
    {"src/wa/Sub.scala",
     "package wa\n\nclass Sub extends Base {\n  def go(): Int = helper()\n}\n"},
    {"src/wb/Base.scala",
     "package wb\n\nclass Base {\n  private def helper(): Int = 1\n  def b(): Int = helper()\n}\n"},
    {"src/wq/Util.scala",
     "package wq\n\nobject Util {\n  def helper(): Int = 3\n}\n"},
    {"src/wb/Sub.scala",
     "package wb\n\nimport wq.Util._\n\nclass Sub extends Base {\n  def go(): Int = helper()\n}\n"},
    {"src/wc/Base.scala",
     "package wc\n\nclass Base {\n  protected def helper(): Int = 1\n}\n"},
    {"src/wc/package.scala",
     "package object wc {\n  def helper(): Int = 2\n}\n"},
    {"src/wc/Sub.scala",
     "package wc\n\nclass Sub extends Base {\n  def go(): Int = helper()\n}\n"},
    {"src/xa/C.scala",
     "package xa\n\nimport xa.C._\n\nclass C {\n  def go(): Int = helper()\n}\n\nobject C {\n  private def helper(): Int = 1\n}\n"},
    {"src/xa/package.scala",
     "package object xa {\n  def helper(): Int = 2\n}\n"},
    {"src/xb/C.scala",
     "package xb\n\nimport xb.C._\n\nclass C {\n  def go(): Int = helper()\n}\n\nobject C {\n  private[this] def helper(): Int = 1\n  def c(): Int = helper()\n}\n"},
    {"src/xb/package.scala",
     "package object xb {\n  def helper(): Int = 2\n}\n"},
    {"src/ya/Hidden.scala",
     "package ya\n\nprivate object Hidden {\n  def helper(): Int = 1\n}\n"},
    {"src/za/Use.scala",
     "package za\n\nimport ya.Hidden._\n\nobject Use {\n  def run(): Int = helper()\n}\n"},
    {"src/yb/Hidden.scala",
     "package yb\n\nprivate[yb] object Hidden {\n  def helper(): Int = 1\n}\n"},
    {"src/zb/Use.scala",
     "package zb\n\nimport yb.Hidden._\n\nobject Use {\n  def run(): Int = helper()\n}\n"},
    {"src/yc/Checks.scala",
     "package yc\n\nobject Checks {\n  private[zz] def require(c: Boolean): Unit = ()\n  def ok(): Unit = require(true)\n}\n"},
    {"src/zc/Use.scala",
     "package zc\n\nimport yc.Checks._\n\nobject Use {\n  def run(x: Int): Unit = require(x > 0)\n}\n"},
    {"src/ta/O.scala",
     "package ta\n\nobject O {\n  object Inner {\n    private[O] def helper(): Int = 1\n  }\n"
     "  def use(): Int = Inner.helper()\n}\n"},
    {"src/ta/package.scala", "package object ta {\n  def helper(): Int = 2\n}\n"},
    {"src/ta/Q.scala", "package ta\n\nimport ta.O.Inner._\n\nobject Q {\n  def use(): Int = helper()\n}\n"},
    {"src/tb/C.scala", "package tb\n\nobject C {\n  protected[tb] def helper(): Int = 1\n}\n"},
    {"src/tb/In.scala", "package tb\n\nimport tb.C._\n\nobject In {\n  def use(): Int = helper()\n}\n"},
    {"src/tc/package.scala", "package object tc {\n  def helper(): Int = 2\n}\n"},
    {"src/tc/Out.scala", "package tc\n\nimport tb.C._\n\nobject Out {\n  def use(): Int = helper()\n}\n"},
    {"src/td/Outer.scala",
     "package td\n\nclass Outer {\n  private def helper(): Int = 1\n  class Inner {\n"
     "    def peek(): Int = helper()\n  }\n}\n"},
    {"src/te/Holder.scala",
     "package te\n\nimport te.Holder.In._\n\nobject Holder {\n  object In {\n"
     "    private def helper(): Int = 1\n  }\n  def look(): Int = helper()\n}\n"},
    {"src/te/package.scala", "package object te {\n  def helper(): Int = 2\n}\n"},
    {"src/tf/b/F.scala", "package tf\npackage b\n\nprivate def helper(): Int = 1\n"},
    {"src/tf/A.scala", "package tf\n\ndef helper(): Int = 2\n"},
    {"src/tf/b/U.scala", "package tf\npackage b\n\nobject U {\n  def go(): Int = helper()\n}\n"},
    {"src/tg/A.scala",
     "package tg\n\nclass A private[tg] (x: Int) {\n  def helper(): Int = x\n}\n\n"
     "object A {\n  def make(): A = new A(1)\n}\n"},
    {"src/tg/Use.scala", "package tg\n\nobject Use {\n  def go(): Int = new A(2).helper()\n}\n"},
    {"src/th/B.scala", "package th\n\nclass B\n\nobject B {\n  protected def helper(): Int = 1\n}\n"},
    {"src/ti/package.scala", "package object ti {\n  def helper(): Int = 2\n}\n"},
    {"src/ti/r/S.scala",
     "package ti\npackage r\n\nimport th.B._\n\nclass S extends th.B {\n  def g(): Int = helper()\n}\n"},
};

static int sb_check_access(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_not_scope(db, venue, "ua.Use.Use.run", "va.Checks.Checks.require");
    ok &= sb_not_scope(db, venue, "ub.Use.Use.run", "vb.Checks.Checks.require");
    ok &= sb_not_scope(db, venue, "uc.Use.Use.run", "vc.Checks.Checks.require");
    ok &= sb_not_scope(db, venue, "ud.Use.Use.run", "vd.Checks.Checks.require");
    ok &= sb_expect(db, venue, "CALLS", "vd.UseIn.UseIn.run", "vd.Checks.Checks.require",
                    "import_scope");
    ok &= sb_not_scope(db, venue, "g.Use.Use.run", "ve.Checks.Checks.require");
    ok &= sb_expect(db, venue, "CALLS", "g.Use.Use.run", "vf.package.require", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "ug.Use.Use.run", "vg.Checks.Checks.require",
                    "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "wa.Sub.Sub.go", "wa.package.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "wa.Base.Base.b", "wa.Base.Base.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "wb.Sub.Sub.go", "wq.Util.Util.helper", "import_scope");
    ok &= sb_not_scope(db, venue, "wc.Sub.Sub.go", "wc.package.helper");
    ok &= sb_not_scope(db, venue, "wc.Sub.Sub.go", "wc.Base.Base.helper");
    ok &= sb_no_layer(db, venue, "xa.C.C.go", "xa.C.C#object.helper");
    ok &= sb_no_layer(db, venue, "xa.C.C.go", "xa.package.helper");
    ok &= sb_expect(db, venue, "CALLS", "xb.C.C.go", "xb.package.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "xb.C.C#object.c", "xb.C.C#object.helper", "import_scope");
    ok &= sb_not_scope(db, venue, "za.Use.Use.run", "ya.Hidden.Hidden.helper");
    ok &= sb_not_scope(db, venue, "zb.Use.Use.run", "yb.Hidden.Hidden.helper");
    ok &= sb_not_scope(db, venue, "zc.Use.Use.run", "yc.Checks.Checks.require");
    ok &= sb_expect(db, venue, "CALLS", "ta.O.O.use", "ta.O.O.Inner.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "ta.Q.Q.use", "ta.package.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "tb.In.In.use", "tb.C.C.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "tc.Out.Out.use", "tc.package.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "td.Outer.Outer.Inner.peek", "td.Outer.Outer.helper",
                    "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "te.Holder.Holder.look", "te.package.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "tf.b.U.U.go", "tf.b.F.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "tg.Use.Use.go", "tg.A.A", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "tg.A.A#object.make", "tg.A.A", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "ti.r.S.S.g", "ti.package.helper", "import_scope");
    return ok;
}

TEST(site_bind_scala_access_binds_as_the_compilers_do) {
    char *tmp = th_mktempdir("sb_scala_access");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_ACCESS) / sizeof(SB_SCALA_ACCESS[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_ACCESS[i][0]), SB_SCALA_ACCESS[i][1]);
    }
    rc = rc == 0 ? sb_pad_scala(dir, 55) : rc;
    ASSERT_EQ(rc, 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_check_access(seq_db, "sequential") & sb_check_access(par_db, "parallel");
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* An edit that only makes a member private changes how another file binds its
 * name: the repair declines (scope_symbols_changed) and the graph is a fresh
 * index's; the control, an edit inside a body, repairs. */
TEST(site_bind_scala_access_change_declines) {
    char *tmp = th_mktempdir("sb_scala_access_inc");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/va/Checks.scala"),
                            "package va\n\nobject Checks {\n  def require(c: Boolean): Unit = ()\n"
                            "  def ok(): Unit = require(true)\n}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/ua/Use.scala"),
                            "package ua\n\nimport va.Checks._\n\nobject Use {\n"
                            "  def run(x: Int): Unit = require(x > 0)\n}\n"),
              0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_TRUE(sb_expect(inc_db, "full", "CALLS", "ua.Use.Use.run", "va.Checks.Checks.require",
                          "import_scope"));
    /* control: a body edit of the same file, no fact changed */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/va/Checks.scala"),
                            "package va\n\nobject Checks {\n  def require(c: Boolean): Unit = { () }\n"
                            "  def ok(): Unit = require(true)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala body edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_TRUE(sb_expect(inc_db, "scala body edited", "CALLS", "ua.Use.Use.run",
                          "va.Checks.Checks.require", "import_scope"));
    /* the member becomes private: Use's require is Predef's */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/va/Checks.scala"),
                            "package va\n\nobject Checks {\n"
                            "  private def require(c: Boolean): Unit = { () }\n"
                            "  def ok(): Unit = require(true)\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala member made private",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "scope_symbols_changed"),
              0);
    ASSERT_TRUE(sb_not_scope(inc_db, "scala member made private", "ua.Use.Use.run",
                             "va.Checks.Checks.require"));
    th_cleanup(tmp);
    PASS();
}

/* Import forms, each case decided by the bytecode of scalac 2.11.12 and Scala
 * 3.3.4 (the last two by Scala 3.3.4 alone: scalac 2.11.12 does not parse
 * them): a name a selector group hides is not brought by its wildcard (hp:
 * the package object's helper, both); `_root_.rp` is the top-level rp while
 * `rp` inside package ra is ra.rp (both); `*` is Scala 3's wildcard (sp); a
 * `given` import brings the givens only, and which members are givens or
 * implicits the facts do not read: Checks.helper is never proven (gp: the
 * compiler binds the package's top-level helper). */
static const char *const SB_SCALA_FORMS[][2] = {
    {"src/hq/Checks.scala",
     "package hq\n\nobject Checks {\n  def helper(): Int = 1\n  def other(): Int = 4\n}\n"},
    {"src/hp/package.scala", "package object hp {\n  def helper(): Int = 2\n}\n"},
    {"src/hp/Use.scala",
     "package hp\n\nimport hq.Checks.{helper => _, _}\n\nobject Use {\n"
     "  def go(): Int = helper() + other()\n}\n"},
    {"src/rp/Checks.scala", "package rp\n\nobject Checks {\n  def helper(): Int = 1\n}\n"},
    {"src/ra/rp/Checks.scala", "package ra.rp\n\nobject Checks {\n  def helper(): Int = 2\n}\n"},
    {"src/ra/Use.scala",
     "package ra\n\nimport _root_.rp.Checks._\n\nobject Use {\n  def go(): Int = helper()\n}\n"},
    {"src/ra/Use2.scala",
     "package ra\n\nimport rp.Checks._\n\nobject Use2 {\n  def go(): Int = helper()\n}\n"},
    {"src/sp/Checks.scala", "package sp\n\nobject Checks {\n  def helper(): Int = 1\n}\n"},
    {"src/sq/Other.scala", "package sq\n\nobject Other {\n  def helper(): Int = 3\n}\n"},
    {"src/su/Use.scala",
     "package su\n\nimport sp.Checks.*\n\nobject Use {\n  def go(): Int = helper()\n}\n"},
    {"src/gp/Checks.scala",
     "package gp\n\nobject Checks {\n  given Int = 1\n  def helper(): Int = 1\n}\n"},
    {"src/gu/Top.scala", "package gu\n\ndef helper(): Int = 2\n"},
    {"src/gu/Use.scala",
     "package gu\n\nimport gp.Checks.given\n\nobject Use {\n  def go(): Int = helper()\n}\n"},
};

static int sb_check_forms(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_expect(db, venue, "CALLS", "hp.Use.Use.go", "hp.package.helper", "import_scope");
    ok &= sb_not_scope(db, venue, "hp.Use.Use.go", "hq.Checks.Checks.helper");
    ok &= sb_expect(db, venue, "CALLS", "hp.Use.Use.go", "hq.Checks.Checks.other", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "ra.Use.Use.go", "rp.Checks.Checks.helper", "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "ra.Use2.Use2.go", "ra.rp.Checks.Checks.helper",
                    "import_scope");
    ok &= sb_expect(db, venue, "CALLS", "su.Use.Use.go", "sp.Checks.Checks.helper", "import_scope");
    ok &= sb_not_scope(db, venue, "gu.Use.Use.go", "gp.Checks.Checks.helper");
    return ok;
}

TEST(site_bind_scala_import_forms_bind_as_the_compilers_do) {
    char *tmp = th_mktempdir("sb_scala_forms");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_FORMS) / sizeof(SB_SCALA_FORMS[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_FORMS[i][0]), SB_SCALA_FORMS[i][1]);
    }
    rc = rc == 0 ? sb_pad_scala(dir, 55) : rc;
    ASSERT_EQ(rc, 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_check_forms(seq_db, "sequential") & sb_check_forms(par_db, "parallel");
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* A verdict never depends on what the thread bound before. The parent pass
 * judges a parent's access with no call site set. Base is private[p]; the heir
 * Sub inside object Outer imports p.Base and calls Outer's k, and the heir Sub2
 * calls the package object's mate: both names bind past a template with
 * parents, proven only when every ancestor of the heir is known, and Sub's
 * parent is checked against Base as a package mate of another file. Indexed with one worker on a fresh
 * thread, on a thread that first bound a file whose last site is in another
 * package, and on one whose last bound site is inside p, the edges out of the
 * heirs' calls and their INHERITS are the same; a full index and then an
 * incremental one on one thread equal a fresh index. */
static const char *const SB_PRIV_PARENT[][2] = {
    {"src/p/Base.scala", "package p\n\nprivate[p] abstract class Base {\n  def f(): Int = 1\n}\n"},
    {"src/p/Sub.scala", "package p\n\nimport p.Base\n\nobject Outer {\n  def k(): Int = 2\n"
                        "  class Sub extends Base {\n    def g(): Int = k()\n  }\n}\n"},
    {"src/p/package.scala", "package object p {\n  def mate(): Int = 3\n}\n"},
    {"src/p/Sub2.scala", "package p\n\nclass Sub2 extends Base {\n  def g2(): Int = mate()\n}\n"},
};

/* The edges out of the heirs' calls and their INHERITS as "type source ->
 * target [strategy confidence]" lines, sorted; the caller frees it. */
static char *sb_sub_edges(const char *db) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return NULL;
    }
    size_t cap = 4096;
    size_t len = 0;
    char *buf = malloc(cap);
    if (!buf) {
        sqlite3_close(h);
        return NULL;
    }
    buf[0] = '\0';
    sqlite3_stmt *st = NULL;
    const char *sql =
        "SELECT e.type || ' ' || s.qualified_name || ' -> ' || t.qualified_name || ' [' || "
        "coalesce(json_extract(e.properties, '$.strategy'), '') || ' ' || "
        "coalesce(json_extract(e.properties, '$.confidence'), '') || ']' FROM edges e "
        "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
        "WHERE s.qualified_name LIKE '%.Sub.g' OR s.qualified_name LIKE '%.Sub2.g2' OR "
        "(e.type = 'INHERITS' AND (s.qualified_name LIKE '%.Sub' OR "
        "s.qualified_name LIKE '%.Sub2')) ORDER BY 1";
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char *line = (const char *)sqlite3_column_text(st, 0);
            size_t l = strlen(line);
            if (len + l + 2 > cap) {
                size_t ncap = (len + l + 2) * 2;
                char *nb = realloc(buf, ncap);
                if (!nb) {
                    break;
                }
                buf = nb;
                cap = ncap;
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

typedef struct {
    const char *before; /* a repository the thread indexes first, or NULL */
    const char *before_db;
    const char *repo;
    const char *db;
    char *edges; /* out: sb_sub_edges of db */
} sb_thread_run_t;

static void *sb_thread_index(void *arg) {
    sb_thread_run_t *r = arg;
    if (r->before && sb_index(r->before, r->before_db, 1, NULL) != 0) {
        return NULL;
    }
    if (sb_index(r->repo, r->db, 1, NULL) == 0) {
        r->edges = sb_sub_edges(r->db);
    }
    return NULL;
}

static int sb_run_on_new_thread(sb_thread_run_t *r) {
    cbm_thread_t tid;
    if (cbm_thread_create(&tid, (size_t)64 * 1024 * 1024, sb_thread_index, r) != 0) {
        return -1;
    }
    return cbm_thread_join(&tid);
}

TEST(site_bind_scala_parent_access_does_not_depend_on_the_thread) {
    char *tmp = th_mktempdir("sb_scala_thread");
    ASSERT_NOT_NULL(tmp);
    char repo[512];
    char other[512];
    char inside[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(other, sizeof(other), "%s/other", tmp);
    snprintf(inside, sizeof(inside), "%s/inside", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_PRIV_PARENT) / sizeof(SB_PRIV_PARENT[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(repo, SB_PRIV_PARENT[i][0]), SB_PRIV_PARENT[i][1]);
    }
    /* last bound site in another package, and inside p */
    rc = rc == 0 ? th_write_file(TH_PATH(other, "src/zz/Z.scala"),
                                 "package zz\n\nobject Z {\n  def k(): Int = 1\n"
                                 "  def u(): Int = k()\n}\n")
                 : rc;
    rc = rc == 0 ? th_write_file(TH_PATH(inside, "src/p/Y.scala"),
                                 "package p\n\nobject Y {\n  def k(): Int = 1\n"
                                 "  def u(): Int = k()\n}\n")
                 : rc;
    ASSERT_EQ(rc, 0);
    char dbs[5][512];
    for (int i = 0; i < 5; i++) {
        snprintf(dbs[i], sizeof(dbs[i]), "%s/t%d.db", tmp, i);
    }
    sb_thread_run_t fresh = {.repo = repo, .db = dbs[0]};
    sb_thread_run_t after_other = {.before = other, .before_db = dbs[1], .repo = repo, .db = dbs[2]};
    sb_thread_run_t after_inside = {
        .before = inside, .before_db = dbs[3], .repo = repo, .db = dbs[4]};
    ASSERT_EQ(sb_run_on_new_thread(&fresh), 0);
    ASSERT_EQ(sb_run_on_new_thread(&after_other), 0);
    ASSERT_EQ(sb_run_on_new_thread(&after_inside), 0);
    ASSERT_NOT_NULL(fresh.edges);
    ASSERT_NOT_NULL(after_other.edges);
    ASSERT_NOT_NULL(after_inside.edges);
    printf("\n  fresh thread:\n%s  after a site in another package:\n%s  after a site inside p:\n%s",
           fresh.edges, after_other.edges, after_inside.edges);
    int same = strcmp(fresh.edges, after_other.edges) == 0 &&
               strcmp(fresh.edges, after_inside.edges) == 0;
    free(fresh.edges);
    free(after_other.edges);
    free(after_inside.edges);
    ASSERT_TRUE(same);
    /* a full index, then an incremental one on the same thread, against a
     * fresh index of the edited tree */
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(repo, inc_db, 1, NULL), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "src/p/Sub2.scala"),
                            "package p\n\nclass Sub2 extends Base {\n"
                            "  def g2(): Int = { mate() }\n}\n"),
              0);
    ASSERT_EQ(sb_step(repo, inc_db, full_db, "scala heir body edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    th_cleanup(tmp);
    PASS();
}

/* Counted lookup work of one file importing n objects with a wildcard each,
 * every object defining the same n names, and one call of each name: each
 * name has n owners in the run, all of them among the file's n targets; the
 * walk over them stops at the second distinct node (no answer from there). */
static uint64_t sb_scala_shared_names_work(int n) {
    char *tmp = th_mktempdir("sb_scala_names");
    if (!tmp) {
        return 0;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    size_t cap = (size_t)n * 48 + 256;
    char *body = malloc(cap);
    char *obj = malloc(cap);
    int rc = body && obj ? 0 : -1;
    for (int i = 0; i < n && rc == 0; i++) {
        size_t ol = (size_t)snprintf(obj, cap, "package p\n\nobject O%d {\n", i);
        for (int j = 0; j < n; j++) {
            ol += (size_t)snprintf(obj + ol, cap - ol, "  def m%d(): Int = %d\n", j, j);
        }
        snprintf(obj + ol, cap - ol, "}\n");
        char rel[64];
        snprintf(rel, sizeof(rel), "src/p/O%d.scala", i);
        rc = th_write_file(TH_PATH(dir, rel), obj);
    }
    if (rc == 0) {
        size_t len = (size_t)snprintf(body, cap, "package q\n\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len, "import p.O%d._\n", i);
        }
        len += (size_t)snprintf(body + len, cap - len, "\nobject U {\n");
        for (int j = 0; j < n; j++) {
            len += (size_t)snprintf(body + len, cap - len, "  def c%d(): Int = m%d()\n", j, j);
        }
        snprintf(body + len, cap - len, "}\n");
        rc = th_write_file(TH_PATH(dir, "src/q/U.scala"), body);
    }
    free(body);
    free(obj);
    char db[512];
    snprintf(db, sizeof(db), "%s/names.db", tmp);
    uint64_t before = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    uint64_t work = cbm_pipeline_site_bind_test_lookup_steps() - before;
    th_cleanup(tmp);
    return rc == 0 ? work : 0;
}

TEST(site_bind_scala_shared_names_grow_linearly) {
    uint64_t w1 = sb_scala_shared_names_work(10);
    uint64_t w4 = sb_scala_shared_names_work(40);
    uint64_t w16 = sb_scala_shared_names_work(160);
    printf("\n  shared names lookups: %llu / %llu / %llu at 10 / 40 / 160\n", (unsigned long long)w1,
           (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_GT(w1, 0);
    ASSERT_TRUE(w4 * 2 <= w1 * 9);
    ASSERT_TRUE(w16 * 2 <= w4 * 9);
    PASS();
}

/* Counted lookup work of one file importing n objects T_i with a wildcard
 * each, T_i defining m_i, and one call of each m_i, beside n objects of
 * another package that define every m_j: each name has n + 1 owners in the
 * run of which one is among the file's n targets, so no second node ends the
 * walk and knowing there is none costs n per name. */
static uint64_t sb_scala_foreign_owners_work(int n) {
    char *tmp = th_mktempdir("sb_scala_owners");
    if (!tmp) {
        return 0;
    }
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    size_t cap = (size_t)n * 48 + 256;
    char *body = malloc(cap);
    char *obj = malloc(cap);
    int rc = body && obj ? 0 : -1;
    for (int i = 0; i < n && rc == 0; i++) {
        char rel[64];
        snprintf(obj, cap, "package p\n\nobject T%d {\n  def m%d(): Int = %d\n}\n", i, i, i);
        snprintf(rel, sizeof(rel), "src/p/T%d.scala", i);
        rc = th_write_file(TH_PATH(dir, rel), obj);
        size_t ol = (size_t)snprintf(obj, cap, "package r\n\nobject R%d {\n", i);
        for (int j = 0; j < n; j++) {
            ol += (size_t)snprintf(obj + ol, cap - ol, "  def m%d(): Int = %d\n", j, j);
        }
        snprintf(obj + ol, cap - ol, "}\n");
        snprintf(rel, sizeof(rel), "src/r/R%d.scala", i);
        rc = rc == 0 ? th_write_file(TH_PATH(dir, rel), obj) : rc;
    }
    if (rc == 0) {
        size_t len = (size_t)snprintf(body, cap, "package q\n\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(body + len, cap - len, "import p.T%d._\n", i);
        }
        len += (size_t)snprintf(body + len, cap - len, "\nobject U {\n");
        for (int j = 0; j < n; j++) {
            len += (size_t)snprintf(body + len, cap - len, "  def c%d(): Int = m%d()\n", j, j);
        }
        snprintf(body + len, cap - len, "}\n");
        rc = th_write_file(TH_PATH(dir, "src/q/U.scala"), body);
    }
    free(body);
    free(obj);
    char db[512];
    snprintf(db, sizeof(db), "%s/owners.db", tmp);
    uint64_t before = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    uint64_t work = cbm_pipeline_site_bind_test_lookup_steps() - before;
    th_cleanup(tmp);
    return rc == 0 ? work : 0;
}

/* The stated limit: names times targets inside one file when the names have
 * many owners in the run and at most one among the file's targets; at most 18
 * times the work per 4 times the size (16 for the square, with a margin). */
TEST(site_bind_scala_foreign_owners_cost_names_times_targets) {
    uint64_t w1 = sb_scala_foreign_owners_work(10);
    uint64_t w4 = sb_scala_foreign_owners_work(40);
    uint64_t w16 = sb_scala_foreign_owners_work(160);
    printf("\n  foreign owners lookups: %llu / %llu / %llu at 10 / 40 / 160\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_GT(w1, 0);
    ASSERT_TRUE(w4 <= w1 * 18);
    ASSERT_TRUE(w16 <= w4 * 18);
    PASS();
}

/* A parent the parent pass cannot place gives no answer. Both compilers
 * (scalac 2.11.12, Scala 3.3.4) pass the inaccessible p.Base that `import p._`
 * brings into q.r over: Heir extends q.Base, and run calls the go Heir
 * inherits from it. The layer judges a parent from no call site, so p.Base is
 * unplaced: the heir's ancestry is unknown and run's call is never proven
 * to Tools.go; on both routes, and an incremental index equals a full one. */
static const char *const SB_SCALA_UNPLACED_PARENT[][2] = {
    {"src/p/Base.scala", "package p\n\nprivate[p] class Base\n"},
    {"src/q/Base.scala", "package q\n\nclass Base {\n  def go(): Int = 1\n}\n"},
    {"src/q/Tools.scala", "package q\n\nobject Tools {\n  def go(): Int = 2\n}\n"},
    {"src/q/r/Heir.scala", "package q\npackage r\n\nimport p._\nimport q.Tools._\n\nclass Heir extends Base {\n"
                           "  def run(): Int = go()\n}\n"},
};

TEST(site_bind_scala_unplaced_parent_gives_no_answer) {
    char *tmp = th_mktempdir("sb_scala_unplaced");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_UNPLACED_PARENT) / sizeof(SB_SCALA_UNPLACED_PARENT[0]) && rc == 0;
         i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_UNPLACED_PARENT[i][0]), SB_SCALA_UNPLACED_PARENT[i][1]);
    }
    rc = rc == 0 ? sb_pad_scala(dir, 55) : rc;
    ASSERT_EQ(rc, 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_not_scope(seq_db, "sequential", "q.r.Heir.Heir.run", "q.Tools.Tools.go") &
             sb_not_scope(par_db, "parallel", "q.r.Heir.Heir.run", "q.Tools.Tools.go");
    ASSERT_TRUE(ok);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "src/q/r/Heir.scala"),
                            "package q\npackage r\n\nimport p._\nimport q.Tools._\n\nclass Heir extends Base {\n"
                            "  def run(): Int = { go() }\n}\n"),
              0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "scala heir of an unplaced parent edited",
                      CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, NULL),
              0);
    ASSERT_TRUE(sb_not_scope(inc_db, "incremental", "q.r.Heir.Heir.run", "q.Tools.Tools.go"));
    th_cleanup(tmp);
    PASS();
}

/* The parent pass's other abstentions, each pinned by a shape that reaches
 * only it: a non-public parent found among the enclosing template's members
 * (ra), as the file's own definition (rb), or as the package mate an explicit
 * import names (rc, Base in another file). Each heir calls go, which only the
 * wildcard-imported rq.Tools defines: with the parent unplaced the heir's
 * ancestry is unknown and the call is not proven; with the abstention's line
 * reverted the parent counts as known and the call is proven. */
static const char *const SB_SCALA_PARENT_PINS[][2] = {
    {"src/rq/Tools.scala", "package rq\n\nobject Tools {\n  def go(): Int = 2\n}\n"},
    {"src/ra/H.scala",
     "package ra\n\nimport rq.Tools._\n\nobject Outer {\n  private class Base\n"
     "  class Heir extends Base {\n    def run(): Int = go()\n  }\n}\n"},
    {"src/rb/H.scala",
     "package rb\n\nimport rq.Tools._\n\nprivate class Base\n\nclass Heir extends Base {\n"
     "  def run(): Int = go()\n}\n"},
    {"src/rc/Base.scala", "package rc\n\nprivate[rc] class Base\n"},
    {"src/rc/H.scala",
     "package rc\n\nimport rc.Base\nimport rq.Tools._\n\nclass Heir extends Base {\n"
     "  def run(): Int = go()\n}\n"},
};

static int sb_check_parent_pins(const char *db, const char *venue) {
    int ok = 1;
    ok &= sb_not_scope(db, venue, "ra.H.Outer.Heir.run", "rq.Tools.Tools.go");
    ok &= sb_not_scope(db, venue, "rb.H.Heir.run", "rq.Tools.Tools.go");
    ok &= sb_not_scope(db, venue, "rc.H.Heir.run", "rq.Tools.Tools.go");
    return ok;
}

TEST(site_bind_scala_unplaced_parent_abstains_at_every_level) {
    char *tmp = th_mktempdir("sb_scala_pins");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_PARENT_PINS) / sizeof(SB_SCALA_PARENT_PINS[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_PARENT_PINS[i][0]), SB_SCALA_PARENT_PINS[i][1]);
    }
    rc = rc == 0 ? sb_pad_scala(dir, 55) : rc;
    ASSERT_EQ(rc, 0);
    char seq_db[512];
    char par_db[512];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", tmp);
    snprintf(par_db, sizeof(par_db), "%s/par.db", tmp);
    ASSERT_EQ(sb_index(dir, seq_db, 1, NULL), 0);
    ASSERT_EQ(sb_index_parallel(dir, par_db), 0);
    int ok = sb_check_parent_pins(seq_db, "sequential") & sb_check_parent_pins(par_db, "parallel");
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* CALLS edges of the row (proven or possible) into the node named `tgt`. */
static int sb_calls_answered_to(const char *db, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes t ON t.id = e.target_id "
                           "WHERE e.type = 'CALLS' AND t.qualified_name LIKE '%.' || ?1 "
                           "AND json_extract(e.properties, '$.strategy') IN "
                           "('import_scope', 'import_scope_may')",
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

static int sb_answered_expect(const char *db, const char *row, const char *tgt, int want) {
    int got = sb_calls_answered_to(db, tgt);
    if (got != want) {
        printf("\n  %s: %d answered call(s) into %s, want %d\n", row, got, tgt, want);
    }
    return got == want;
}

/* Calls that are no plain call by name, each beside a member of the name it
 * records: none gets a proven answer. A named infix call (`xs contains n`)
 * reaches the layer as `xs.contains`, on a parameter or on `this`: no answer.
 * On an object (`Plain helper 1`) it is `Plain.helper(1)` and proven. A
 * symbolic operator (`xs ++= ys`) fails the row's name check: that row binds
 * the check. The two rows in backticks cannot fail by it: a callee keeps its
 * backticks and a definition's event name does not, so the lookup never
 * matches; they stay as documentation. The postfix (`xs size`) and prefix
 * (`-x`) rows assert what the extraction does, not the row: no call is
 * recorded for them. An apply on a value (`f(1)`) calls the value's apply,
 * which has no node: no answer (site_bind_scala_value_applied_gets_no_answer). */
static const char SB_SCALA_OPERATOR_FORMS[] =
    "package of\n"
    "import scala.language.postfixOps\n"
    "object Own { def contains(x: Int): Boolean = x > 0\n"
    "  def run(xs: List[Int], n: Int): Boolean = xs contains n }\n"
    "object Self { def contains(x: Int): Boolean = x > 0\n"
    "  def run(n: Int): Boolean = this contains n }\n"
    "object Tick { def contains(x: Int): Boolean = x > 0\n"
    "  def run(xs: List[Int]): Boolean = xs `contains` 1 }\n"
    "object OpEq { def ++=(x: List[Int]): Unit = ()\n"
    "  def run(): Unit = { var xs = List(1); xs ++= List(2) } }\n"
    "object Post { def size: Int = 0\n  def run(xs: List[Int]): Int = xs size }\n"
    "object Pre { def unary_- : Int = 0\n  def run(x: Int): Int = -x }\n"
    "object Quoted { def `type`(x: Int): Int = x\n  def run(): Int = `type`(1) }\n"
    "object Value { val f: Int => Int = x => x\n  def run(): Int = f(1) }\n"
    "object Plain { def helper(x: Int): Int = x\n  def run(): Int = helper(1) }\n"
    "object OnObject { def run(): Int = Plain helper 1 }\n";

TEST(site_bind_scala_operator_forms_get_no_proven_answer) {
    char *tmp = th_mktempdir("sb_scala_operator_forms");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/forms.db", tmp);
    int rc = th_write_file(TH_PATH(dir, "of/Forms.scala"), SB_SCALA_OPERATOR_FORMS);
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    int ok = rc == 0;
    if (ok) {
        ok &= sb_proven_expect(db, "named infix", "of.Forms.Own.contains", 0);
        ok &= sb_proven_expect(db, "named infix on this", "of.Forms.Self.contains", 0);
        /* documentation: a callee keeps its backticks, an event name does
         * not, so this row cannot fail by the name check */
        ok &= sb_proven_expect(db, "infix in backticks", "of.Forms.Tick.contains", 0);
        ok &= sb_proven_expect(db, "symbolic op=", "of.Forms.OpEq.++=", 0);
        /* the extraction records no call for these two */
        ok &= sb_proven_expect(db, "postfix", "of.Forms.Post.size", 0);
        ok &= sb_proven_expect(db, "prefix", "of.Forms.Pre.unary_-", 0);
        /* documentation, as the infix row in backticks */
        ok &= sb_proven_expect(db, "bare call in backticks", "of.Forms.Quoted.`type`", 0);
        ok &= sb_answered_expect(db, "apply on a value", "of.Forms.f", 0);
        ok &= sb_proven_expect(db, "plain call and infix on the object", "of.Forms.Plain.helper", 2);
    }
    th_cleanup(tmp);
    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* The call dispatch keeps the two call rows apart: a Scala project takes no
 * step of the Dart answers and a Dart project no step of the Scala lookups,
 * while each row still works on its own language. */
TEST(site_bind_dart_and_scala_rows_stay_apart) {
    char *tmp = th_mktempdir("sb_rows_apart");
    ASSERT_NOT_NULL(tmp);
    char scala_dir[512];
    char scala_db[512];
    char dart_dir[512];
    char dart_db[512];
    snprintf(scala_dir, sizeof(scala_dir), "%s/scala", tmp);
    snprintf(scala_db, sizeof(scala_db), "%s/scala.db", tmp);
    snprintf(dart_dir, sizeof(dart_dir), "%s/app", tmp);
    snprintf(dart_db, sizeof(dart_db), "%s/dart.db", tmp);
    int rc = th_write_file(TH_PATH(scala_dir, "src/a/A.scala"),
                           "package a\n\nobject A {\n  def helper(x: Int): Int = x\n"
                           "  def run(): Int = helper(1)\n}\n");
    rc = rc == 0 ? sb_dart_write(dart_dir, SB_DART_METHOD, SB_NFILES(SB_DART_METHOD), 0) : rc;

    cbm_pipeline_site_bind_test_dart_steps_reset();
    uint64_t lookups = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index(scala_dir, scala_db, 1, NULL) : rc;
    uint64_t scala_dart_steps = cbm_pipeline_site_bind_test_dart_steps();
    uint64_t scala_lookups = cbm_pipeline_site_bind_test_lookup_steps() - lookups;

    cbm_pipeline_site_bind_test_dart_steps_reset();
    lookups = cbm_pipeline_site_bind_test_lookup_steps();
    rc = rc == 0 ? sb_index_route(dart_dir, dart_db, TEST_ROUTE_SEQUENTIAL) : rc;
    uint64_t dart_dart_steps = cbm_pipeline_site_bind_test_dart_steps();
    uint64_t dart_lookups = cbm_pipeline_site_bind_test_lookup_steps() - lookups;
    th_cleanup(tmp);

    ASSERT_EQ(rc, 0);
    ASSERT_EQ(scala_dart_steps, 0);
    ASSERT_GT(scala_lookups, 0);
    ASSERT_GT(dart_dart_steps, 0);
    ASSERT_EQ(dart_lookups, 0);
    PASS();
}

/* A value applied as a function (`add(2)`, `f(1)`) is a call of the value's
 * `apply`, which the graph has no node for: the row gives it no answer, proven
 * or possible. (1) A value of a class with its own `apply`: the compilers call
 * `Adder.apply`, not the value. (2) Two templates of one file, each with a
 * `val f`: a template's value has a file-level qualified name, so the two share
 * one node, which is neither of them. A call of a template still binds. */
static const char SB_SCALA_VALUE_APPLY[] =
    "package va\n"
    "class Adder(n: Int) { def apply(x: Int): Int = x + n }\n"
    "object Use {\n  val add = new Adder(1)\n  def run(): Int = add(2)\n}\n"
    "object P {\n  val f: Int => Int = x => x\n  def run(): Int = f(1)\n}\n"
    "object Q {\n  val f: Int => Int = x => x + 1\n  def run(): Int = f(2)\n}\n";

TEST(site_bind_scala_value_applied_gets_no_answer) {
    char *tmp = th_mktempdir("sb_scala_value_apply");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/values.db", tmp);
    int rc = th_write_file(TH_PATH(dir, "va/Values.scala"), SB_SCALA_VALUE_APPLY);
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    int ok = rc == 0;
    if (ok) {
        ok &= sb_answered_expect(db, "value of a class with apply", "va.Values.add", 0);
        ok &= sb_answered_expect(db, "val f of two templates", "va.Values.f", 0);
        ok &= sb_proven_expect(db, "new of a class", "va.Values.Adder", 1);
    }
    th_cleanup(tmp);
    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* Two definitions of one name that start on one line. A definition records
 * its line, its name and, for a member, its template; an event takes the one
 * definition these match, and where more than one still matches the name is
 * defined but linked to no node (it shadows, and gets no answer). (1) Two
 * objects on one line, each with a `go`: B's call is B's own `go`, never A's.
 * (2) Two overloads of one name on one line in one template: no proven
 * answer. */
static const char SB_SCALA_SAME_LINE[] =
    "package sl\n"
    "object A { def go(): Int = 1 }; object B { def go(): Int = 2; def run(): Int = go() }\n"
    "object O { def f(x: Int): Int = x; def f(s: String): Int = s.length; "
    "def run(): Int = f(1) }\n";

TEST(site_bind_scala_same_line_definitions_link_by_template) {
    char *tmp = th_mktempdir("sb_scala_same_line");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/lines.db", tmp);
    int rc = th_write_file(TH_PATH(dir, "sl/Lines.scala"), SB_SCALA_SAME_LINE);
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    int ok = rc == 0;
    if (ok) {
        ok &= sb_proven_expect(db, "two objects on one line, A's go", "sl.Lines.A.go", 0);
        ok &= sb_proven_expect(db, "two objects on one line, B's go", "sl.Lines.B.go", 1);
        ok &= sb_proven_expect(db, "two overloads on one line", "sl.Lines.O.f", 0);
    }
    th_cleanup(tmp);
    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* Proven CALLS edges from the node named `src` into the node named `tgt`. */
static int sb_proven_between(const char *db, const char *src, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(
            h,
            "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
            "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS' "
            "AND s.qualified_name LIKE '%.' || ?1 AND t.qualified_name LIKE '%.' || ?2 "
            "AND json_extract(e.properties, '$.strategy') = 'import_scope'",
            -1, &st, NULL) == SQLITE_OK) {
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

static int sb_between_expect(const char *db, const char *row, const char *src, const char *tgt,
                             int want) {
    int got = sb_proven_between(db, src, tgt);
    if (got != want) {
        printf("\n  %s: %d proven call(s) %s -> %s, want %d\n", row, got, src, tgt, want);
    }
    return got == want;
}

/* Names whose definition an event must not take, each beside a definition
 * an event could take wrongly. (1) A value named like a top-level class of its
 * file: the value's qualified name is the file's, the class's node; the call
 * runs the value's apply. (2) A class and a method of one name in one object
 * share one node. (3) A member of an anonymous class and (4) a `given`, on one
 * line with another template's single definition of their name: no
 * definition of their own. (5) A class beside a value of its name on one line:
 * the class is no value. (6) A class and its companion object on one line:
 * neither `new X`, `X.m` nor `X(..)` is proven; a bare call inside each to its
 * own member is. The label gate ahead of the only answer (sb_scala_callable)
 * covers the possible answers too; at those sites the name chain draws, so no
 * edge count here can show that half. */
static const char *const SB_SCALA_SHARED[][2] = {
    {"va2/Adder.scala",
     "package va2\nclass Adder(n: Int) { def apply(x: Int): Int = x + n }\n"
     "object Use {\n  val Adder = new Adder(1)\n  def run(): Int = Adder(2)\n}\n"},
    {"cm/O.scala", "package cm\nobject O {\n  class X(i: Int)\n  def X(s: String): Int = s.length\n"
                   "  def make(): X = new X(1)\n  def call(): Int = X(\"a\")\n}\n"},
    {"an/B.scala", "package an\ntrait T { def run(): Int }\n"
                   "object A { def go(): Int = 1 }; object B { new T { def go(): Int = 2; "
                   "def run(): Int = go() } }\n"},
    {"gv/A.scala",
     "package gv\nobject A { given go: (() => Int) = () => 1; def run(): Int = go() }; "
     "object B { def go(): Int = 2 }\n"},
    {"tv/O.scala",
     "package tv\nobject O { class X(i: Int); val X = 3; def make(): X = new X(1) }\n"},
    {"cc/Comp.scala",
     "package cc\nclass X(i: Int) { def m(): Int = i; def run(): Int = m() }; object X {\n"
     "  def m(): Int = 0\n  def make(): Int = m()\n}\n"
     "object U {\n  def a(): X = new X(1)\n  def b(): Int = X.m()\n  def c(): X = X(1)\n}\n"},
};

TEST(site_bind_scala_shared_and_anonymous_names_get_no_proven_answer) {
    char *tmp = th_mktempdir("sb_scala_shared");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/shared.db", tmp);
    int rc = 0;
    for (size_t i = 0; i < sizeof(SB_SCALA_SHARED) / sizeof(SB_SCALA_SHARED[0]) && rc == 0; i++) {
        rc = th_write_file(TH_PATH(dir, SB_SCALA_SHARED[i][0]), SB_SCALA_SHARED[i][1]);
    }
    rc = rc == 0 ? sb_index(dir, db, 1, NULL) : rc;
    int ok = rc == 0;
    if (ok) {
        ok &= sb_between_expect(db, "value named like a class", "Use.run", "va2.Adder.Adder", 0);
        ok &= sb_between_expect(db, "class and method of one name, new", "O.make", "cm.O.O.X", 0);
        ok &= sb_between_expect(db, "class and method of one name, call", "O.call", "cm.O.O.X", 0);
        ok &= sb_proven_expect(db, "anonymous member", "an.B.A.go", 0);
        ok &= sb_proven_expect(db, "given", "gv.A.B.go", 0);
        ok &= sb_between_expect(db, "class beside a value of its name, the value", "O.make",
                                "tv.O.X", 0);
        /* no answer is added: the class's event loses its wrong link only */
        ok &= sb_between_expect(db, "class beside a value of its name, the class", "O.make",
                                "tv.O.O.X", 0);
        ok &= sb_between_expect(db, "companion on one line, new", "U.a", "cc.Comp.X", 0);
        ok &= sb_between_expect(db, "companion on one line, X.m", "U.b", "cc.Comp.X#object.m", 0);
        ok &= sb_between_expect(db, "companion on one line, X(..)", "U.c", "cc.Comp.X", 0);
        ok &= sb_between_expect(db, "companion on one line, X(..) object", "U.c",
                                "cc.Comp.X#object", 0);
        ok &= sb_between_expect(db, "companion on one line, own member", "X.run", "cc.Comp.X.m", 1);
        ok &= sb_between_expect(db, "companion on one line, object's own member", "X#object.make",
                                "cc.Comp.X#object.m", 1);
    }
    th_cleanup(tmp);
    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(ok);
    PASS();
}

/* Whether the file `rel` has a stored surface row without scope facts (the
 * row a suffix test would take for a Scala row whose facts are missing). */
static bool sb_row_without_facts(const char *db, const char *rel) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return false;
    }
    sqlite3_stmt *st = NULL;
    bool found = false;
    if (sqlite3_prepare_v2(h, "SELECT defs_json FROM lsp_surface WHERE rel_path = ?1", -1, &st,
                           NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, rel, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(st) == SQLITE_ROW) {
            const char *json = (const char *)sqlite3_column_text(st, 0);
            found = json && !strstr(json, "\"is\"");
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return found;
}

/* A deleted file goes by the language its path is configured to: a `.sc`
 * file configured as PHP (a language with a stored surface row and no scope
 * row) has no scope facts to lose, so its delete is not declined for them.
 * The repair still declines for a PHP reason of its own (a delete changes
 * the documentation scope, doc_scope_changed), as it did before the scope
 * facts' decline was added; the row asserts that no scope-facts reason is
 * the one taken, and that the incremental graph equals a full index. */
TEST(site_bind_deleted_file_goes_by_its_configured_language) {
    char *tmp = th_mktempdir("sb_deleted_sc_other");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(sb_write_scala(dir, 0), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, ".codebase-memory.json"),
                            "{\"extra_extensions\":{\".sc\":\"php\"}}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "tools/build.sc"),
                            "<?php\nfunction build() {\n  return 1;\n}\n"),
              0);
    char inc_db[512];
    char full_db[512];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    ASSERT_EQ(sb_index(dir, inc_db, 0, NULL), 0);
    /* the row binds the rule: a suffix test would read it as a Scala row
     * without facts and decline */
    ASSERT_TRUE(sb_row_without_facts(inc_db, "tools/build.sc"));
    ASSERT_EQ(remove(TH_PATH(dir, "tools/build.sc")), 0);
    ASSERT_EQ(sb_step(dir, inc_db, full_db, "deleted .sc file of another language",
                      CBM_INCREMENTAL_ROUTE_FORCED_FULL, "doc_scope_changed"),
              0);
    th_cleanup(tmp);
    PASS();
}

SUITE(site_bind) {
    RUN_TEST(site_bind_protobuf_never_proven_where_protoc_rejects);
    RUN_TEST(site_bind_protobuf_enclosing_message_decides_first);
    RUN_TEST(site_bind_protobuf_rpc_type_a_method_hides_is_never_proven);
    RUN_TEST(site_bind_rust_call_form_incremental_equals_full);
    RUN_TEST(site_bind_rust_trait_body_incremental_equals_full);
    RUN_TEST(site_bind_language_without_row_answers_nothing);
    RUN_TEST(site_bind_protobuf_reference_binds_what_protoc_resolves);
    RUN_TEST(site_bind_protobuf_incremental_equals_full);
    RUN_TEST(site_bind_seam_answers_agree_on_both_routes);
    RUN_TEST(site_bind_scala_calls_bind_by_precedence);
    RUN_TEST(site_bind_scala_companion_is_its_own_node);
    RUN_TEST(site_bind_scala_version_dependent_binding_is_no_answer);
    RUN_TEST(site_bind_scala_incremental_equals_full);
    RUN_TEST(site_bind_scala_lookup_work_grows_linearly);
    RUN_TEST(site_bind_scala_shapes_bind_as_the_compilers_do);
    RUN_TEST(site_bind_scala_import_shapes_grow_linearly);
    RUN_TEST(site_bind_scala_import_index_is_shared_by_workers);
    RUN_TEST(site_bind_scala_own_member_proven_when_every_ancestor_is_known);
    RUN_TEST(site_bind_scala_ancestry_grows_linearly);
    RUN_TEST(site_bind_scala_ancestor_change_reaches_the_child_on_both_routes);
    RUN_TEST(site_bind_scala_access_binds_as_the_compilers_do);
    RUN_TEST(site_bind_scala_access_change_declines);
    RUN_TEST(site_bind_scala_import_forms_bind_as_the_compilers_do);
    RUN_TEST(site_bind_scala_parent_access_does_not_depend_on_the_thread);
    RUN_TEST(site_bind_scala_unplaced_parent_gives_no_answer);
    RUN_TEST(site_bind_scala_unplaced_parent_abstains_at_every_level);
    RUN_TEST(site_bind_scala_shared_names_grow_linearly);
    RUN_TEST(site_bind_scala_foreign_owners_cost_names_times_targets);
    RUN_TEST(site_bind_scala_operator_forms_get_no_proven_answer);
    RUN_TEST(site_bind_dart_and_scala_rows_stay_apart);
    RUN_TEST(site_bind_scala_value_applied_gets_no_answer);
    RUN_TEST(site_bind_scala_same_line_definitions_link_by_template);
    RUN_TEST(site_bind_scala_deleted_file_without_facts_declines);
    RUN_TEST(site_bind_scala_shared_and_anonymous_names_get_no_proven_answer);
    RUN_TEST(site_bind_deleted_file_goes_by_its_configured_language);
}

/* The Dart answers: a suite of their own, so that each language's tests
 * of the hook stay within one suite's time. */
SUITE(site_bind_dart) {
    RUN_TEST(site_bind_dart_proven_answer_shape);
    RUN_TEST(site_bind_dart_each_check_withholds);
    RUN_TEST(site_bind_dart_reserved_class_values_withhold);
    RUN_TEST(site_bind_dart_own_method_is_proven);
    RUN_TEST(site_bind_dart_imported_name_is_proven);
    RUN_TEST(site_bind_dart_other_shapes_stay);
    RUN_TEST(site_bind_dart_library_name_is_proven);
    RUN_TEST(site_bind_dart_name_out_of_sight_has_no_edge);
    RUN_TEST(site_bind_dart_member_of_another_class_has_no_edge);
    RUN_TEST(site_bind_dart_typed_receiver_is_no_written_name);
    RUN_TEST(site_bind_dart_name_that_is_read_is_no_call);
    RUN_TEST(site_bind_dart_unnamed_extension_member_is_not_absent);
    RUN_TEST(site_bind_dart_missing_file_of_the_project);
    RUN_TEST(site_bind_dart_setter_parameter_hides_an_import);
    RUN_TEST(site_bind_dart_alias_becomes_a_class);
    RUN_TEST(site_bind_dart_library_incremental_equals_full);
    RUN_TEST(site_bind_dart_locally_bound_has_no_answer);
    RUN_TEST(site_bind_dart_class_level_code_has_no_answer);
    RUN_TEST(site_bind_dart_failed_walk_keeps_what_main_keeps);
    RUN_TEST(site_bind_dart_receiver_named_has_no_answer);
    RUN_TEST(site_bind_dart_parse_error_has_no_answer);
    RUN_TEST(site_bind_dart_incremental_equals_full);
    RUN_TEST(site_bind_dart_stored_row_without_facts_declines);
    RUN_TEST(site_bind_dart_work_is_calls_plus_methods);
}
