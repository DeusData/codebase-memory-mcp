/*
 * test_include_path.c -- the path rule (src/pipeline/include_path.h): which
 * indexed file a CFML, Protobuf or Make import names.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "../src/pipeline/include_path.h"
#include "pipeline/pipeline.h"
#include "sqlite3.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* A universe of the given indexed paths (NULL-terminated). */
static cbm_include_universe_t *ip_universe(const char *const *paths) {
    cbm_file_info_t files[64];
    int n = 0;
    for (; paths[n] && n < 64; n++) {
        memset(&files[n], 0, sizeof(files[n]));
        files[n].rel_path = (char *)paths[n];
    }
    return cbm_include_universe_new(files, n);
}

/* The verdict for an import `path` of the file `rel`, the file in *out. */
static cbm_include_path_verdict_t ip_ask(cbm_include_universe_t *u, CBMLanguage lang,
                                         const char *rel, const char *path, char *out,
                                         size_t out_sz) {
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    imp.module_path = path;
    if (lang == CBM_LANG_CFML) {
        imp.kind = CBM_IMPORT_KIND_TEMPLATE;
    }
    out[0] = '\0';
    return cbm_include_path_resolve(u, NULL, NULL, rel, lang, &imp, out, out_sz);
}

TEST(include_path_proto_tail_guess_and_ambiguity) {
    static const char *const files[] = {"api/a.proto",      "x/common.proto",   "y/z/shared.proto",
                                        "w/shared.proto",   "api/shared.proto", "main.go",
                                        NULL};
    cbm_include_universe_t *u = ip_universe(files);
    ASSERT_NOT_NULL(u);
    char got[1024];

    /* the whole path, and a tail only one file ends with */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "x/common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "x/common.proto");
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "x/common.proto");
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "z/shared.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "y/z/shared.proto");

    /* three files end with the tail: the one beside the importer is a guess
     * (protoc -I . and -I api read different files), never FILE */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "shared.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_GUESS);
    ASSERT_STR_EQ(got, "api/shared.proto");
    /* ... and none from a directory without one */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "x/common.proto", "shared.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);

    /* no such file (proven); only a case variant exists (a case-insensitive
     * disk opens it, so not proven); absolute */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "nope/none.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NO_FILE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "X/Common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "/abs/common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    /* paths protoc refuses ("Backslashes, consecutive slashes, \".\", or \"..\"
     * are not allowed in the virtual path"): not read, never normalised */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "a.proto", "../common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "./x/common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "x//common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "x\\common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "x/./common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);

    /* a row that names no .proto file is not read as a path */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "x.common", got, sizeof(got)),
              CBM_INCLUDE_PATH_NOT_A_PATH);
    /* a language without a row */
    ASSERT_EQ(ip_ask(u, CBM_LANG_GO, "api/a.go", "x/common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NOT_A_PATH);
    cbm_include_universe_free(u);
    PASS();
}

/* GNU make reads a relative include from the directory it runs in (then -I
 * dirs): a root makefile decides, a makefile below the root only guesses
 * (GNU make 4.3: `include b.mk` in sub/a.mk, included from the root, does not
 * read sub/b.mk). */
TEST(include_path_make_root_decides_below_is_guess) {
    static const char *const files[] = {"Makefile",         "sub/Makefile",   "sub/local.mk",
                                        "rules.mk",         "both.mk",        "sub/both.mk",
                                        "other/elsewhere.mk", "sub/a.mk",     "sub/b.mk",
                                        NULL};
    cbm_include_universe_t *u = ip_universe(files);
    ASSERT_NOT_NULL(u);
    char got[1024];
    /* the root makefile: its own directory is the root */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "rules.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "rules.mk");
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "sub/local.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "sub/local.mk");
    /* below the root: beside it, or at the root, depends on where make runs */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/Makefile", "local.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_GUESS);
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/Makefile", "rules.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_GUESS);
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/a.mk", "b.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_GUESS);
    /* both: none */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/Makefile", "both.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    /* none (proven); climbing out of its directory, from any directory make
     * runs in it still names a file ending in the rest (none); a name with a
     * variable */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "missing.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_NO_FILE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/x/Makefile", "../../gone.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_NO_FILE);
    /* not at either base, but elsewhere (make may run there): not proven absent */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "sub/Makefile", "elsewhere.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "$(TOP)/rules.mk", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    cbm_include_universe_free(u);
    PASS();
}

/* The universe is the indexed list: a file the run did not index (an ignored
 * or skipped directory) is not seen, whatever is on the disk. */
TEST(include_path_universe_is_the_indexed_files) {
    static const char *const files[] = {"a.proto", "common/t.proto", "real/l.proto", NULL};
    cbm_include_universe_t *u = ip_universe(files);
    ASSERT_NOT_NULL(u);
    char got[1024];
    /* node_modules/pkg/common/t.proto exists on a disk, not in the index: the
     * indexed one is the only file the tail names */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "a.proto", "common/t.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "common/t.proto");
    /* only under an ignored directory: no indexed file, proven */
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "a.proto", "only.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_NO_FILE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "a.proto", "l.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "real/l.proto");
    cbm_include_universe_free(u);
    PASS();
}

/* The manifest key follows the set of indexed names a row keeps: not their
 * order, nor files no row names. */
TEST(include_path_inventory_digest_follows_indexed_names) {
    cbm_file_info_t f[4];
    memset(f, 0, sizeof(f));
    char d0[CBM_SHA256_HEX_LEN + 1];
    char d1[CBM_SHA256_HEX_LEN + 1];
    char d2[CBM_SHA256_HEX_LEN + 1];
    char d3[CBM_SHA256_HEX_LEN + 1];
    f[0].rel_path = "a.proto";
    f[1].rel_path = "main.go";
    ASSERT_EQ(cbm_include_path_inventory_digest(f, 1, d0), 0);
    ASSERT_EQ(cbm_include_path_inventory_digest(f, 2, d1), 0);
    f[2].rel_path = "b/rules.mk";
    ASSERT_EQ(cbm_include_path_inventory_digest(f, 3, d2), 0);
    f[0].rel_path = "b/rules.mk";
    f[2].rel_path = "a.proto";
    ASSERT_EQ(cbm_include_path_inventory_digest(f, 3, d3), 0);
    ASSERT_STR_EQ(d1, d0);
    ASSERT_STR_NEQ(d2, d1);
    ASSERT_STR_EQ(d3, d2);
    PASS();
}

/* Counted work of building the tail index: n files at 1x, 4x, 16x (a
 * question makes no work the universe keeps). */
static bool ip_work(int n, uint64_t *steps) {
    cbm_file_info_t *files = calloc((size_t)n * 2, sizeof(*files));
    char (*names)[64] = calloc((size_t)n * 2, sizeof(*names));
    if (!files || !names) {
        free(files);
        free(names);
        return false;
    }
    for (int i = 0; i < n; i++) {
        snprintf(names[2 * i], 64, "d%d/e%d/f%d.proto", i % 10, i % 7, i);
        snprintf(names[2 * i + 1], 64, "d%d/src%d.go", i % 10, i);
        files[2 * i].rel_path = names[2 * i];
        files[2 * i + 1].rel_path = names[2 * i + 1];
    }
    cbm_include_universe_t *u = cbm_include_universe_new(files, n * 2);
    char got[1024];
    bool ok = u != NULL;
    for (int i = 0; ok && i < n; i++) {
        char want[64];
        snprintf(want, sizeof(want), "f%d.proto", i);
        ok = ip_ask(u, CBM_LANG_PROTOBUF, "top.proto", want, got, sizeof(got)) ==
             CBM_INCLUDE_PATH_FILE;
    }
    *steps = cbm_include_universe_tail_steps(u);
    cbm_include_universe_free(u);
    free(files);
    free(names);
    return ok;
}

TEST(include_path_universe_grows_linearly) {
    uint64_t s1, s4, s16;
    ASSERT_TRUE(ip_work(50, &s1));
    ASSERT_TRUE(ip_work(200, &s4));
    ASSERT_TRUE(ip_work(800, &s16));
    /* index steps: at most 4.5 times per 4 times */
    ASSERT_TRUE(s4 * 2 <= s1 * 9 && s16 * 2 <= s4 * 9);
    ASSERT_GT(s16, s4);
    PASS();
}

/* The IMPORTS decision: a statement that names a file is decided by the path
 * rule when it names one indexed file (its node) or provably none (no edge: a
 * symbol of the name is never its target); with several candidate files, or
 * a guess, main's strategies decide. */
TEST(include_path_names_no_file_decides_no_target) {
    static const char *const files[] = {"a.proto", "x/common.proto", "y/dup.proto",
                                        "z/dup.proto", "Makefile", NULL};
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp/p");
    char *file_qn = cbm_pipeline_fqn_compute("p", "x/common.proto", "__file__");
    ASSERT_GT(
        cbm_gbuf_upsert_node(gb, "File", "common.proto", file_qn, "x/common.proto", 1, 1, "{}"), 0);
    cbm_pipeline_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.gbuf = gb;
    ctx.project_name = "p";
    ctx.include_universe = ip_universe(files);
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    const cbm_gbuf_node_t *out = NULL;

    imp.module_path = "google/protobuf/empty.proto"; /* no indexed file ends with it */
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "a.proto", CBM_LANG_PROTOBUF, &imp, &out));
    ASSERT_NULL(out);
    imp.module_path = "skipped/only.proto"; /* only in a directory the run did not index */
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "a.proto", CBM_LANG_PROTOBUF, &imp, &out));
    ASSERT_NULL(out);
    imp.module_path = "missing.mk";
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "Makefile", CBM_LANG_MAKEFILE, &imp, &out));
    ASSERT_NULL(out);

    /* partners: the named file's node; several files: main decides; a guess:
     * main decides */
    imp.module_path = "x/common.proto";
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "a.proto", CBM_LANG_PROTOBUF, &imp, &out));
    ASSERT_NOT_NULL(out);
    ASSERT_STR_EQ(out->qualified_name, file_qn);
    imp.module_path = "dup.proto";
    ASSERT_FALSE(cbm_include_path_decides(&ctx, "a.proto", CBM_LANG_PROTOBUF, &imp, &out));
    ASSERT_FALSE(cbm_include_path_decides(&ctx, "y/b.proto", CBM_LANG_PROTOBUF, &imp, &out));
    cbm_include_universe_free(ctx.include_universe);
    free(file_qn);
    cbm_gbuf_free(gb);
    PASS();
}

/* ── IMPORTS edges of a real index ───────────────────────────────────────── */

/* How many IMPORTS edges go from the node whose QN ends in `.src` to the node
 * whose QN ends in `.tgt`. */
static int ip_imports(const char *db, const char *src, const char *tgt) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                           "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'IMPORTS' "
                           "AND s.qualified_name LIKE '%.' || ?1 AND t.qualified_name LIKE '%.' || ?2",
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

/* Red on main: an import that names no repository file got main's edge to a
 * same-named symbol (here the Go module mvccpb/kv); it has none now, and the
 * import of a real file keeps its edge. A copy under node_modules (not
 * indexed) is not seen: alone it names no file, beside an indexed copy the
 * indexed one is the only file. Several files and a guess keep main's edge. */
TEST(include_path_edges_name_only_indexed_files) {
    char *tmp = th_mktempdir("cbm_ip_edges");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "api/rpc.proto"),
                            "syntax = \"proto3\";\npackage api;\nimport \"etcd/api/mvccpb/kv.proto\";\n"
                            "import \"kvs/real.proto\";\nimport \"only.proto\";\n"
                            "import \"common/t.proto\";\nmessage R { int32 a = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "kvs/real.proto"),
                            "syntax = \"proto3\";\npackage kvs;\nmessage Real { int32 a = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "common/t.proto"),
                            "syntax = \"proto3\";\npackage common;\nmessage T { int32 a = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "mvccpb/kv.go"),
                            "package mvccpb\n\ntype KeyValue struct{}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "node_modules/pkg/only.proto"),
                            "syntax = \"proto3\";\npackage only;\nmessage O { int32 a = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "node_modules/pkg/common/t.proto"),
                            "syntax = \"proto3\";\npackage common;\nmessage T { int32 b = 1; }\n"),
              0);
    /* B1: two files end with common.proto; protoc -I . reads the root one, -I
     * svc the other: main's edge (to the root file) stays, never svc/'s */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "status.proto"),
                            "syntax = \"proto3\";\nmessage Status { int32 root_field = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "svc/status.proto"),
                            "syntax = \"proto3\";\nmessage Status { int32 svc_field = 1; }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "svc/api.proto"),
                            "syntax = \"proto3\";\npackage api;\nimport \"status.proto\";\n"
                            "message Req { Status s = 1; }\n"),
              0);
    char db[512];
    snprintf(db, sizeof(db), "%s/ip.db", tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(dir, db, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);
    /* main drew api/rpc.proto -> mvccpb.kv for the etcd path */
    ASSERT_EQ(ip_imports(db, "api.rpc.proto.__file__", "mvccpb.kv"), 0);
    ASSERT_EQ(ip_imports(db, "api.rpc.proto.__file__", "kvs.real"), 1);
    ASSERT_EQ(ip_imports(db, "api.rpc.proto.__file__", "common.t"), 1);
    ASSERT_EQ(ip_imports(db, "api.rpc.proto.__file__", "pkg.only"), 0);
    ASSERT_EQ(ip_imports(db, "api.rpc.proto.__file__", "pkg.common.t"), 0);
    ASSERT_EQ(ip_imports(db, "svc.api.proto.__file__", "svc.status"), 0);
    th_cleanup(tmp);
    PASS();
}

TEST(include_path_cfml_long_paths_preserve_tail_counts) {
    char long_path[1200];
    size_t prefix = 0;
    for (int i = 0; i < 6; i++) {
        memset(long_path + prefix, 'a', 180);
        prefix += 180;
        long_path[prefix++] = '/';
    }
    strcpy(long_path + prefix, "views/shared.cfm");
    cbm_file_info_t files[] = {
        {.rel_path = "index.cfm", .language = CBM_LANG_CFML},
        {.rel_path = "site/views/local.cfm"},
        {.rel_path = "site/views/shared.cfm"},
        {.rel_path = long_path},
    };
    cbm_include_universe_t *u = cbm_include_universe_new(files, 4);
    ASSERT_NOT_NULL(u);
    char got[1024];
    ASSERT_EQ(ip_ask(u, CBM_LANG_CFML, "index.cfm", "/views/local.cfm", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "site/views/local.cfm");
    ASSERT_EQ(ip_ask(u, CBM_LANG_CFML, "index.cfm", "/views/shared.cfm", got, sizeof(got)),
              CBM_INCLUDE_PATH_NO_FILE);
    cbm_include_universe_free(u);
    PASS();
}

/* ── A path whose dots and slashes are swapped ───────────────────────────── */

/* A File node's name joins a path's segments with dots, so a.b.proto and
 * a/b.proto share one. protoc reads only the file the path names ("a.b.proto:
 * File not found." when only a/b.proto exists), GNU make the same ("a.b.mk: No
 * such file or directory"; `-include` skips it); the other spelling is no
 * answer, in both directions. Asked with the run's File nodes: the rule takes
 * existence from the listed path, never from a node found by name. */
TEST(include_path_swapped_spelling_names_no_file) {
    static const char *const files[] = {"top.proto", "a/b.proto", "x/y.proto", "r.s.proto",
                                        "Makefile",  "a/b.mk",    "x/y.mk",    "r.s.mk", NULL};
    cbm_include_universe_t *u = ip_universe(files);
    ASSERT_NOT_NULL(u);
    cbm_gbuf_t *g = cbm_gbuf_new("ipx", "/");
    ASSERT_NOT_NULL(g);
    for (int i = 0; files[i]; i++) {
        char *qn = cbm_pipeline_fqn_compute("ipx", files[i], "__file__");
        const char *slash = strrchr(files[i], '/');
        (void)cbm_gbuf_upsert_node(g, "File", slash ? slash + 1 : files[i], qn, files[i], 0, 0,
                                   "{}");
        free(qn);
    }
    char got[1024];
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    static const struct {
        CBMLanguage lang;
        const char *rel;
        const char *path;
        cbm_include_path_verdict_t want;
        const char *file;
    } cases[] = {
        {CBM_LANG_PROTOBUF, "top.proto", "a.b.proto", CBM_INCLUDE_PATH_NO_FILE, ""},
        {CBM_LANG_PROTOBUF, "top.proto", "r/s.proto", CBM_INCLUDE_PATH_NO_FILE, ""},
        {CBM_LANG_PROTOBUF, "top.proto", "x/y.proto", CBM_INCLUDE_PATH_FILE, "x/y.proto"},
        {CBM_LANG_MAKEFILE, "Makefile", "a.b.mk", CBM_INCLUDE_PATH_NO_FILE, ""},
        {CBM_LANG_MAKEFILE, "Makefile", "r/s.mk", CBM_INCLUDE_PATH_NO_FILE, ""},
        {CBM_LANG_MAKEFILE, "Makefile", "x/y.mk", CBM_INCLUDE_PATH_FILE, "x/y.mk"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        imp.module_path = cases[i].path;
        got[0] = '\0';
        ASSERT_EQ(cbm_include_path_resolve(u, g, "ipx", cases[i].rel, cases[i].lang, &imp, got,
                                           sizeof(got)),
                  cases[i].want);
        if (cases[i].want == CBM_INCLUDE_PATH_FILE) {
            ASSERT_STR_EQ(got, cases[i].file);
        }
    }
    cbm_gbuf_free(g);
    cbm_include_universe_free(u);
    PASS();
}

TEST(include_path_cfml_template_edges) {
    static const struct {
        const char *path;
        const char *text;
    } files[] = {
        {"app/index.cfm", "<cfinclude template='local.cfm'>\n"
                          "<cfif true>\n"
                          "    <CFMODULE TEMPLATE='/views/panel.cfm' />\n"
                          "<cfelse>\n"
                          "    <cfinclude template='../shared/branch.cfm' />\n"
                          "</cfif>\n"
                          "<cfinclude template='/views/footer.html' />\n"
                          "<cfinclude template='o''brien.cfm' />\n"
                          "<cfinclude template='#var#.cfm' />\n"
                          "<cfinclude template='missing.cfm' />\n"
                          "<cfinclude template='elsewhere.cfm' />\n"
                          "<cfinclude template='/duplicate.cfm' />\n"},
        {"app/Widget.cfc", "<cfcomponent><cfinclude template='local.cfm'></cfcomponent>\n"},
        {"app/local.cfm", "<p>Local</p>\n"},
        {"app/o'brien.cfm", "<p>Actual target</p>\n"},
        {"app/o''brien.cfm", "<p>Doubled-quote filename</p>\n"},
        {"site/views/panel.cfm", "<p>Panel</p>\n"},
        {"site/views/footer.html", "<p>Footer</p>\n"},
        {"shared/branch.cfm", "<p>Branch</p>\n"},
        {"app/#var#.cfm", "<p>Dynamic bait</p>\n"},
        {"other/elsewhere.cfm", "<p>Relative path bait</p>\n"},
        {"app/duplicate.cfm", "<p>First candidate</p>\n"},
        {"other/duplicate.cfm", "<p>Second candidate</p>\n"},
    };
    char *tmp = th_mktempdir("cbm_cfml_edges");
    ASSERT_NOT_NULL(tmp);
    char dir[512], db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/ip.db", tmp);
    for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
        ASSERT_EQ(th_write_file(TH_PATH(dir, files[i].path), files[i].text), 0);
    }
    cbm_pipeline_t *p = cbm_pipeline_new(dir, db, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "app.local"), 1);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "site.views.panel"), 1);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "site.views.footer"), 1);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "shared.branch"), 1);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "app.o'brien"), 1);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "app.o''brien"), 0);
    ASSERT_EQ(ip_imports(db, "app.index.cfm.__file__", "%"), 5);
    ASSERT_EQ(ip_imports(db, "app.Widget.cfc.__file__", "app.local"), 1);
    th_cleanup(tmp);
    PASS();
}

/* Both spellings indexed: they share one node name, so the graph holds one
 * node for the two, with the smaller path (a.b.mk: '.' sorts before '/').
 * `include a/b.mk` names a/b.mk: its target is a node of a/b.mk or none, never
 * the node of a.b.mk; `include a.b.mk` ends at a.b.mk's node. */
TEST(include_path_target_is_that_file) {
    static const char *const files[] = {"Makefile", "a.b.mk", "a/b.mk", NULL};
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp/p");
    ASSERT_NOT_NULL(gb);
    for (int i = 0; files[i]; i++) {
        char *qn = cbm_pipeline_fqn_compute("p", files[i], "__file__");
        const char *slash = strrchr(files[i], '/');
        (void)cbm_gbuf_upsert_node(gb, "File", slash ? slash + 1 : files[i], qn, files[i], 1, 1,
                                   "{}");
        free(qn);
    }
    cbm_pipeline_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.gbuf = gb;
    ctx.project_name = "p";
    ctx.include_universe = ip_universe(files);
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    const cbm_gbuf_node_t *out = NULL;
    imp.module_path = "a/b.mk";
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "Makefile", CBM_LANG_MAKEFILE, &imp, &out));
    ASSERT_TRUE(out == NULL || (out->file_path && strcmp(out->file_path, "a/b.mk") == 0));
    imp.module_path = "a.b.mk";
    ASSERT_TRUE(cbm_include_path_decides(&ctx, "Makefile", CBM_LANG_MAKEFILE, &imp, &out));
    ASSERT_NOT_NULL(out);
    ASSERT_STR_EQ(out->file_path, "a.b.mk");
    cbm_include_universe_free(ctx.include_universe);
    cbm_gbuf_free(gb);
    PASS();
}

/* How many IMPORTS edges go from a node of the file `src` to a node of the
 * file `tgt` with the label `label` (tgt or label NULL: any). */
static int ip_targets(const char *db, const char *src, const char *tgt, const char *label) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return -1;
    }
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(h,
                           "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                           "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'IMPORTS' "
                           "AND s.file_path = ?1 AND (?2 IS NULL OR t.file_path = ?2) "
                           "AND (?3 IS NULL OR t.label = ?3)",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, src, -1, SQLITE_TRANSIENT);
        if (tgt) {
            sqlite3_bind_text(st, 2, tgt, -1, SQLITE_TRANSIENT);
        }
        if (label) {
            sqlite3_bind_text(st, 3, label, -1, SQLITE_TRANSIENT);
        }
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* The IMPORTS edges of a stored index, one sorted line each. */
static char *ip_listing(const char *db_path) {
    sqlite3 *db = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(db);
        return NULL;
    }
    sqlite3_stmt *st = NULL;
    char *buf = calloc(1, 1);
    size_t len = 0;
    if (buf && sqlite3_prepare_v2(db,
                                  "SELECT s.file_path||'|'||coalesce(t.file_path,'')||'|'||t.label "
                                  "FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
                                  "t.id=e.target_id WHERE e.type='IMPORTS' ORDER BY 1",
                                  -1, &st, NULL) == SQLITE_OK) {
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char *row = (const char *)sqlite3_column_text(st, 0);
            size_t n = row ? strlen(row) : 0;
            char *grown = realloc(buf, len + n + 2);
            if (!grown) {
                break;
            }
            buf = grown;
            memcpy(buf + len, row ? row : "", n);
            buf[len + n] = '\n';
            len += n + 1;
            buf[len] = '\0';
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(db);
    return buf;
}

/* Index `repo` into `db` (incremental when `db` holds its index). */
static int ip_run(const char *repo, const char *db) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    (void)cbm_pipeline_set_project_name(p, "ipswap");
    cbm_pipeline_set_persistence(p, false);
    int rc = cbm_pipeline_run(p);
    cbm_pipeline_free(p);
    return rc;
}

/* The kept index, indexed again (incremental, *route: the route it took),
 * holds the IMPORTS edges a fresh index of the tree holds. */
static bool ip_kept_equals_fresh(const char *tmp, const char *repo, const char *kept, int step,
                                 cbm_incremental_route_t *route) {
    char fresh[512];
    snprintf(fresh, sizeof(fresh), "%s/fresh-%d.db", tmp, step);
    *route = CBM_INCREMENTAL_ROUTE_NONE;
    if (ip_run(repo, kept) != 0) {
        return false;
    }
    *route = cbm_pipeline_incremental_test_last_route();
    if (ip_run(repo, fresh) != 0) {
        return false;
    }
    char *a = ip_listing(kept);
    char *b = ip_listing(fresh);
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        fprintf(stderr, "  step %d\n--- incremental ---\n%s--- full ---\n%s", step, a ? a : "",
                b ? b : "");
    }
    free(a);
    free(b);
    (void)remove(fresh);
    return same;
}

/* The swapped spellings on a real index, on the sequential and the parallel
 * route (60 more files than the parallel route's floor), then incrementally,
 * the route each step takes asserted:
 * 1. another file edited: the delta route (a closure repair); the false edges
 *    stay gone;
 * 2. the really named files created and the other spelling moved away: the
 *    move of a file is indexed in full (the listing key changes); the edges
 *    move to them;
 * 3. back again: in full; no edge;
 * 4. the importers edited: the delta route re-reads them; still no false
 *    edge, the true ones kept.
 * Red on main, whose
 * name lookup drew Makefile -> a/b.mk (File) and, through its own strategies
 * after the rule's guess, top.proto -> pa/b.proto (Module). */
static const char *ip_swapped_repo(const char *tmp, bool parallel) {
    static char repo[512];
    snprintf(repo, sizeof(repo), "%s/%s", tmp, parallel ? "par" : "seq");
    char path[600];
    const char *files[][2] = {
        {"Makefile", "include a.b.mk\n-include c.d.mk\ninclude r/s.mk\ninclude x/y.mk\n\nall:\n"},
        {"a/b.mk", "B = 1\n"},
        {"c/d.mk", "D = 1\n"},
        {"r.s.mk", "S = 1\n"},
        {"x/y.mk", "Y = 1\n"},
        {"top.proto", "syntax = \"proto3\";\nimport \"pa.b.proto\";\nimport \"pr/s.proto\";\n"
                      "import \"px/y.proto\";\nmessage T { int32 t = 1; }\n"},
        {"pa/b.proto", "syntax = \"proto3\";\nmessage B { int32 b = 1; }\n"},
        {"pr.s.proto", "syntax = \"proto3\";\nmessage S { int32 s = 1; }\n"},
        {"px/y.proto", "syntax = \"proto3\";\nmessage Y { int32 y = 1; }\n"},
    };
    for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
        snprintf(path, sizeof(path), "%s/%s", repo, files[i][0]);
        if (th_write_file(path, files[i][1]) != 0) {
            return NULL;
        }
    }
    for (int i = 0; i < 60; i++) {
        snprintf(path, sizeof(path), "%s/fill/f%02d.go", repo, i);
        char body[64];
        snprintf(body, sizeof(body), "package fill\n\nfunc F%02d() {}\n", i);
        if (th_write_file(path, body) != 0) {
            return NULL;
        }
    }
    return repo;
}

/* Sets CBM_WORKERS / CBM_INDEX_SINGLE_THREAD for one route, or restores them. */
static void ip_route_env(bool parallel, bool restore) {
    static char *saved_workers;
    static char *saved_single;
    if (restore) {
        saved_workers ? cbm_setenv("CBM_WORKERS", saved_workers, 1) : cbm_unsetenv("CBM_WORKERS");
        saved_single ? cbm_setenv("CBM_INDEX_SINGLE_THREAD", saved_single, 1)
                     : cbm_unsetenv("CBM_INDEX_SINGLE_THREAD");
        free(saved_workers);
        free(saved_single);
        saved_workers = saved_single = NULL;
        return;
    }
    const char *w = getenv("CBM_WORKERS");
    const char *s = getenv("CBM_INDEX_SINGLE_THREAD");
    saved_workers = w ? strdup(w) : NULL;
    saved_single = s ? strdup(s) : NULL;
    if (parallel) {
        cbm_setenv("CBM_WORKERS", "4", 1);
        cbm_unsetenv("CBM_INDEX_SINGLE_THREAD");
    } else {
        cbm_setenv("CBM_INDEX_SINGLE_THREAD", "1", 1);
    }
}

#define IP_SWAPPED_ROUTE(parallel)                                                                 \
    do {                                                                                           \
        char *made = th_mktempdir("cbm_ip_swap");                                                  \
        ASSERT_NOT_NULL(made);                                                                     \
        char tmp[256];                                                                             \
        snprintf(tmp, sizeof(tmp), "%s", made);                                                    \
        const char *repo = ip_swapped_repo(tmp, (parallel));                                       \
        ASSERT_NOT_NULL(repo);                                                                     \
        char kept[512];                                                                            \
        snprintf(kept, sizeof(kept), "%s/kept.db", tmp);                                           \
        ip_route_env((parallel), false);                                                           \
        cbm_pipeline_worker_count_test_reset();                                                    \
        int rc = ip_run(repo, kept);                                                               \
        int workers = cbm_pipeline_worker_count_test_last();                                       \
        ip_route_env((parallel), true);                                                            \
        ASSERT_EQ(rc, 0);                                                                          \
        ASSERT_TRUE((parallel) ? workers > 1 : workers == 1);                                      \
        ASSERT_EQ(ip_targets(kept, "Makefile", "a/b.mk", NULL), 0);                                \
        ASSERT_EQ(ip_targets(kept, "Makefile", "c/d.mk", NULL), 0);                                \
        ASSERT_EQ(ip_targets(kept, "Makefile", "r.s.mk", NULL), 0);                                \
        ASSERT_EQ(ip_targets(kept, "Makefile", "x/y.mk", "Module"), 1);                            \
        ASSERT_EQ(ip_targets(kept, "Makefile", NULL, NULL), 1);                                    \
        ASSERT_EQ(ip_targets(kept, "top.proto", "pa/b.proto", NULL), 0);                           \
        ASSERT_EQ(ip_targets(kept, "top.proto", "pr.s.proto", NULL), 0);                           \
        ASSERT_EQ(ip_targets(kept, "top.proto", "px/y.proto", "Module"), 1);                       \
        ASSERT_EQ(ip_targets(kept, "top.proto", NULL, NULL), 1);                                   \
        ip_route_env((parallel), false);                                                           \
        /* 1: another file edited */                                                               \
        char path[600];                                                                            \
        snprintf(path, sizeof(path), "%s/fill/f00.go", repo);                                      \
        cbm_incremental_route_t r1, r2, r3, r4;                                                    \
        bool same1 = th_write_file(path, "package fill\n\nfunc F00() { F01() }\n") == 0 &&         \
                     ip_kept_equals_fresh(tmp, repo, kept, 1, &r1);                                \
        int s1 = ip_targets(kept, "Makefile", "a/b.mk", NULL) +                                    \
                 ip_targets(kept, "top.proto", "pa/b.proto", NULL);                                \
        /* 2: the really named files created, the other spelling moved away (the two     \
         * spellings share one node name, so the graph holds one node for both): the    \
         * edges move to them */                                                                   \
        snprintf(path, sizeof(path), "%s/a/b.mk", repo);                                           \
        bool w2 = remove(path) == 0;                                                               \
        snprintf(path, sizeof(path), "%s/pa/b.proto", repo);                                       \
        w2 = w2 && remove(path) == 0;                                                              \
        snprintf(path, sizeof(path), "%s/a.b.mk", repo);                                           \
        w2 = w2 && th_write_file(path, "AB = 1\n") == 0;                                           \
        snprintf(path, sizeof(path), "%s/pa.b.proto", repo);                                       \
        w2 = w2 && th_write_file(path, "syntax = \"proto3\";\nmessage AB { int32 a = 1; }\n") == 0; \
        bool same2 = w2 && ip_kept_equals_fresh(tmp, repo, kept, 2, &r2);                          \
        int s2_new = ip_targets(kept, "Makefile", "a.b.mk", NULL) +                                \
                     ip_targets(kept, "top.proto", "pa.b.proto", NULL);                            \
        int s2_old = ip_targets(kept, "Makefile", "a/b.mk", NULL) +                                \
                     ip_targets(kept, "top.proto", "pa/b.proto", NULL);                            \
        /* 3: deleted again, the other spelling back */                                            \
        snprintf(path, sizeof(path), "%s/a.b.mk", repo);                                           \
        bool d3 = remove(path) == 0;                                                               \
        snprintf(path, sizeof(path), "%s/pa.b.proto", repo);                                       \
        d3 = d3 && remove(path) == 0;                                                              \
        snprintf(path, sizeof(path), "%s/a/b.mk", repo);                                           \
        d3 = d3 && th_write_file(path, "B = 1\n") == 0;                                            \
        snprintf(path, sizeof(path), "%s/pa/b.proto", repo);                                       \
        d3 = d3 && th_write_file(path, "syntax = \"proto3\";\nmessage B { int32 b = 1; }\n") == 0; \
        bool same3 = d3 && ip_kept_equals_fresh(tmp, repo, kept, 3, &r3);                          \
        int s3 = ip_targets(kept, "Makefile", "a/b.mk", NULL) +                                    \
                 ip_targets(kept, "top.proto", "pa/b.proto", NULL) +                               \
                 ip_targets(kept, "Makefile", "a.b.mk", NULL) +                                    \
                 ip_targets(kept, "top.proto", "pa.b.proto", NULL);                                \
        /* 4: the importers edited: the delta route re-reads them */                              \
        snprintf(path, sizeof(path), "%s/Makefile", repo);                                         \
        bool e4 = th_write_file(path, "include a.b.mk\n-include c.d.mk\ninclude r/s.mk\n"          \
                                      "include x/y.mk\n\n# edited\nall:\n") == 0;                  \
        snprintf(path, sizeof(path), "%s/top.proto", repo);                                        \
        e4 = e4 && th_write_file(path, "syntax = \"proto3\";\nimport \"pa.b.proto\";\n"           \
                                       "import \"pr/s.proto\";\nimport \"px/y.proto\";\n"         \
                                       "message T { int32 t = 2; }\n") == 0;                       \
        bool same4 = e4 && ip_kept_equals_fresh(tmp, repo, kept, 4, &r4);                          \
        int s4_false = ip_targets(kept, "Makefile", "a/b.mk", NULL) +                              \
                       ip_targets(kept, "top.proto", "pa/b.proto", NULL);                          \
        int s4_true = ip_targets(kept, "Makefile", "x/y.mk", "Module") +                           \
                      ip_targets(kept, "top.proto", "px/y.proto", "Module");                       \
        ip_route_env((parallel), true);                                                            \
        ASSERT_TRUE(same1);                                                                        \
        ASSERT_EQ(s1, 0);                                                                          \
        ASSERT_TRUE(same2);                                                                        \
        ASSERT_EQ(s2_new, 2);                                                                      \
        ASSERT_EQ(s2_old, 0);                                                                      \
        ASSERT_TRUE(same3);                                                                        \
        ASSERT_EQ(s3, 0);                                                                          \
        ASSERT_EQ(r1, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);                                       \
        ASSERT_EQ(r2, CBM_INCREMENTAL_ROUTE_FORCED_FULL);                                          \
        ASSERT_EQ(r3, CBM_INCREMENTAL_ROUTE_FORCED_FULL);                                          \
        ASSERT_TRUE(same4);                                                                        \
        ASSERT_EQ(r4, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);                                       \
        ASSERT_EQ(s4_false, 0);                                                                    \
        ASSERT_EQ(s4_true, 2);                                                                     \
        th_cleanup(tmp);                                                                           \
    } while (0)

TEST(include_path_swapped_spelling_sequential) {
    IP_SWAPPED_ROUTE(false);
    PASS();
}

TEST(include_path_swapped_spelling_parallel) {
    IP_SWAPPED_ROUTE(true);
    PASS();
}

/* The rule does not decide, and main's strategies propose a target: only a node
 * of the named file is taken (cbm_include_path_accepts). Five shapes, each
 * drew the dotted name's file before:
 * - a name the listing does not keep: root Makefile `-include conf.app.env`,
 *   only conf/app.env (make reads nothing);
 * - a case variant blocks "no file": root Makefile `include a.b.mk` with
 *   A.B.mk and a/b.mk, in a second repository where nothing else ends with
 *   a.b.mk (make reads A.B.mk on a case-insensitive disk, nothing on a
 *   case-sensitive one: no edge either way);
 * - a guess below the root: sub/Makefile `include a.b.mk` with sub/a.b.mk and
 *   a/b.mk (make in sub/ reads sub/a.b.mk, from the root nothing);
 * - several files end with the path: x/imp.proto `import "p.q.proto"` with
 *   x/p.q.proto, y/p.q.proto and p/q.proto (protoc reads x/ or y/ by -I, never
 *   p/q.proto);
 * - the Protobuf case variant: imp.proto `import "c.d.proto"` with C.D.proto
 *   and c/d.proto.
 * On both routes, no edge to the dotted name's file. And a target the
 * strategies propose at the named path is kept: sub/Makefile `include
 * rules.mk` with only sub/rules.mk (a guess below the root too) draws one
 * edge, to sub/rules.mk's Module node. */
static const struct {
    int repo; /* 0: the main repository, 1: the case variant's own */
    const char *path;
    const char *body;
} ip_fallback_files[] = {
    {0, "Makefile", "-include conf.app.env\n\nall:\n"},
    {0, "conf/app.env", "BAZ = 1\n"},
    {0, "a/b.mk", "B = 1\n"},
    {0, "sub/Makefile", "include a.b.mk\ninclude rules.mk\n\nall:\n"},
    {0, "sub/a.b.mk", "SAB = 1\n"},
    {0, "sub/rules.mk", "R = 1\n"},
    {0, "x/imp.proto", "syntax = \"proto3\";\nimport \"p.q.proto\";\nmessage I { int32 i = 1; }\n"},
    {0, "x/p.q.proto", "syntax = \"proto3\";\nmessage XQ { int32 x = 1; }\n"},
    {0, "y/p.q.proto", "syntax = \"proto3\";\nmessage YQ { int32 y = 1; }\n"},
    {0, "p/q.proto", "syntax = \"proto3\";\nmessage Q { int32 q = 1; }\n"},
    {0, "imp.proto", "syntax = \"proto3\";\nimport \"c.d.proto\";\nmessage J { int32 j = 1; }\n"},
    {0, "C.D.proto", "syntax = \"proto3\";\nmessage CD { int32 c = 1; }\n"},
    {0, "c/d.proto", "syntax = \"proto3\";\nmessage D { int32 d = 1; }\n"},
    {1, "Makefile", "include a.b.mk\n\nall:\n"},
    {1, "A.B.mk", "AB = 1\n"},
    {1, "a/b.mk", "B = 1\n"},
};

/* Write repository `which` (60 more files than the parallel route's floor) and
 * index it into *db on the route asked; *workers: the worker count it took. */
static int ip_fallback_index(const char *tmp, bool parallel, int which, char *db, size_t db_sz,
                             int *workers) {
    char repo[512];
    snprintf(repo, sizeof(repo), "%s/%s%d", tmp, parallel ? "par" : "seq", which);
    char path[600];
    for (size_t i = 0; i < sizeof(ip_fallback_files) / sizeof(ip_fallback_files[0]); i++) {
        snprintf(path, sizeof(path), "%s/%s", repo, ip_fallback_files[i].path);
        if (ip_fallback_files[i].repo == which &&
            th_write_file(path, ip_fallback_files[i].body) != 0) {
            return -1;
        }
    }
    for (int i = 0; i < 60; i++) {
        snprintf(path, sizeof(path), "%s/fill/f%02d.go", repo, i);
        char body[64];
        snprintf(body, sizeof(body), "package fill\n\nfunc F%02d() {}\n", i);
        if (th_write_file(path, body) != 0) {
            return -1;
        }
    }
    snprintf(db, db_sz, "%s/fall-%s%d.db", tmp, parallel ? "par" : "seq", which);
    ip_route_env(parallel, false);
    cbm_pipeline_worker_count_test_reset();
    int rc = ip_run(repo, db);
    *workers = cbm_pipeline_worker_count_test_last();
    ip_route_env(parallel, true);
    return rc;
}

#define IP_FALLBACK_ROUTE(parallel)                                                                \
    do {                                                                                           \
        char *made = th_mktempdir("cbm_ip_fall");                                                  \
        ASSERT_NOT_NULL(made);                                                                     \
        char tmp[256];                                                                             \
        snprintf(tmp, sizeof(tmp), "%s", made);                                                    \
        char db0[512];                                                                             \
        char db1[512];                                                                             \
        int w0 = 0;                                                                                \
        int w1 = 0;                                                                                \
        ASSERT_EQ(ip_fallback_index(tmp, (parallel), 0, db0, sizeof(db0), &w0), 0);                \
        ASSERT_EQ(ip_fallback_index(tmp, (parallel), 1, db1, sizeof(db1), &w1), 0);                \
        ASSERT_TRUE((parallel) ? w0 > 1 && w1 > 1 : w0 == 1 && w1 == 1);                           \
        /* per shape, in the order above, its edges to the dotted name's file */                   \
        char got[64];                                                                              \
        snprintf(got, sizeof(got), "%d %d %d %d %d",                                               \
                 ip_targets(db0, "Makefile", "conf/app.env", NULL),                                \
                 ip_targets(db1, "Makefile", "a/b.mk", NULL),                                      \
                 ip_targets(db0, "sub/Makefile", "a/b.mk", NULL),                                  \
                 ip_targets(db0, "x/imp.proto", "p/q.proto", NULL),                                \
                 ip_targets(db0, "imp.proto", "c/d.proto", NULL));                                 \
        ASSERT_STR_EQ(got, "0 0 0 0 0");                                                           \
        /* the target at the named path: one edge, to its Module node */                           \
        ASSERT_EQ(ip_targets(db0, "sub/Makefile", "sub/rules.mk", NULL), 1);                       \
        ASSERT_EQ(ip_targets(db0, "sub/Makefile", "sub/rules.mk", "Module"), 1);                   \
        th_cleanup(tmp);                                                                           \
    } while (0)

TEST(include_path_fallback_takes_only_the_named_file_sequential) {
    IP_FALLBACK_ROUTE(false);
    PASS();
}

TEST(include_path_fallback_takes_only_the_named_file_parallel) {
    IP_FALLBACK_ROUTE(true);
    PASS();
}

/* A CFML template names a path too (the CFML row): `<cfinclude
 * template='a.b.cfm'>` with only app/a/b.cfm, and `template='c/d.cfm'` with
 * only app/c.d.cfm, name no file (a template is a path: its dots belong to
 * the file name), where a node found by name (one name for both spellings)
 * drew an edge to the other spelling; `template='e.cfm'` with app/e.cfm draws
 * its one edge. Both routes. */
TEST(include_path_cfml_swapped_spelling) {
    char *made = th_mktempdir("cbm_ip_cfx");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[][2] = {
        {"app/index.cfm", "<cfinclude template='a.b.cfm'>\n<cfinclude template='c/d.cfm'>\n"
                          "<cfinclude template='e.cfm'>\n"},
        {"app/a/b.cfm", "<p>b</p>\n"},
        {"app/c.d.cfm", "<p>cd</p>\n"},
        {"app/e.cfm", "<p>e</p>\n"},
    };
    char got[64];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        char repo[512];
        char db[600];
        char path[700];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, par ? "par" : "seq");
        snprintf(db, sizeof(db), "%s/%s.db", tmp, par ? "par" : "seq");
        for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
            snprintf(path, sizeof(path), "%s/%s", repo, files[i][0]);
            ASSERT_EQ(th_write_file(path, files[i][1]), 0);
        }
        for (int i = 0; i < 60; i++) {
            snprintf(path, sizeof(path), "%s/fill/f%02d.go", repo, i);
            char body[64];
            snprintf(body, sizeof(body), "package fill\n\nfunc F%02d() {}\n", i);
            ASSERT_EQ(th_write_file(path, body), 0);
        }
        ip_route_env(par != 0, false);
        cbm_pipeline_worker_count_test_reset();
        int rc = ip_run(repo, db);
        int workers = cbm_pipeline_worker_count_test_last();
        ip_route_env(par != 0, true);
        ASSERT_EQ(rc, 0);
        ASSERT_TRUE(par ? workers > 1 : workers == 1);
        used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d %d %d", used ? " | " : "",
                                 ip_targets(db, "app/index.cfm", "app/a/b.cfm", NULL),
                                 ip_targets(db, "app/index.cfm", "app/c.d.cfm", NULL),
                                 ip_targets(db, "app/index.cfm", "app/e.cfm", NULL));
    }
    /* a.b.cfm, c/d.cfm, e.cfm: sequential | parallel */
    ASSERT_STR_EQ(got, "0 0 1 | 0 0 1");
    th_cleanup(tmp);
    PASS();
}

/* The same from a component, in a repository with no .cfm: a tag-dialect
 * .cfc is tagged CFML by its content (`<cfcomponent>`), so the listing holds
 * every path there too. app/Widget.cfc's `<cfinclude
 * template='parts/body.inc'>` keeps its one edge; `template='a.b.inc'` with
 * only app/a/b.inc and `template='c/d.inc'` with only app/c.d.inc draw none.
 * Both routes. */
TEST(include_path_cfml_swapped_spelling_component) {
    char *made = th_mktempdir("cbm_ip_cfc");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[][2] = {
        {"app/Widget.cfc", "<cfcomponent>\n<cffunction name=\"render\">\n"
                           "<cfinclude template='parts/body.inc'>\n<cfinclude template='a.b.inc'>\n"
                           "<cfinclude template='c/d.inc'>\n</cffunction>\n</cfcomponent>\n"},
        {"app/parts/body.inc", "<p>body</p>\n"},
        {"app/a/b.inc", "<p>ab</p>\n"},
        {"app/c.d.inc", "<p>cd</p>\n"},
    };
    char got[64];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        char repo[512];
        char db[600];
        char path[700];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, par ? "par" : "seq");
        snprintf(db, sizeof(db), "%s/%s.db", tmp, par ? "par" : "seq");
        for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
            snprintf(path, sizeof(path), "%s/%s", repo, files[i][0]);
            ASSERT_EQ(th_write_file(path, files[i][1]), 0);
        }
        for (int i = 0; i < 60; i++) {
            snprintf(path, sizeof(path), "%s/fill/f%02d.go", repo, i);
            char body[64];
            snprintf(body, sizeof(body), "package fill\n\nfunc F%02d() {}\n", i);
            ASSERT_EQ(th_write_file(path, body), 0);
        }
        ip_route_env(par != 0, false);
        cbm_pipeline_worker_count_test_reset();
        int rc = ip_run(repo, db);
        int workers = cbm_pipeline_worker_count_test_last();
        ip_route_env(par != 0, true);
        ASSERT_EQ(rc, 0);
        ASSERT_TRUE(par ? workers > 1 : workers == 1);
        used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d %d %d", used ? " | " : "",
                                 ip_targets(db, "app/Widget.cfc", "app/parts/body.inc", NULL),
                                 ip_targets(db, "app/Widget.cfc", "app/a/b.inc", NULL),
                                 ip_targets(db, "app/Widget.cfc", "app/c.d.inc", NULL));
    }
    /* parts/body.inc, a.b.inc, c/d.inc: sequential | parallel */
    ASSERT_STR_EQ(got, "1 0 0 | 1 0 0");
    th_cleanup(tmp);
    PASS();
}

/* One letter per verdict. */
static char ip_verdict_letter(cbm_include_path_verdict_t v) {
    switch (v) {
    case CBM_INCLUDE_PATH_FILE:
        return 'f';
    case CBM_INCLUDE_PATH_GUESS:
        return 'g';
    case CBM_INCLUDE_PATH_NO_FILE:
        return 'x';
    case CBM_INCLUDE_PATH_NONE:
        return '-';
    default:
        return 'n';
    }
}

/* A CFML file makes the listing hold every indexed path (a template may name
 * any file). A Make include of a name the Make row does not keep (config.inc,
 * .env, local.cfg beside sub/Makefile and at the root) stays undecided by the
 * rule all the same, so main's strategies and the filter take it whether or
 * not the repository holds a CFML file: the verdicts on two listings that
 * differ by one .cfm, then the IMPORTS edges of the two repositories. */
TEST(include_path_make_route_ignores_cfml_listing) {
    cbm_file_info_t files[] = {
        {.rel_path = "Makefile"},      {.rel_path = "config.inc"},
        {.rel_path = ".env"},          {.rel_path = "sub/Makefile"},
        {.rel_path = "sub/local.cfg"}, {.rel_path = "local.cfg"},
        {.rel_path = "page.cfm", .language = CBM_LANG_CFML},
    };
    cbm_include_universe_t *plain = cbm_include_universe_new(files, 6);
    cbm_include_universe_t *cfml = cbm_include_universe_new(files, 7);
    ASSERT_NOT_NULL(plain);
    ASSERT_NOT_NULL(cfml);
    static const char *const asks[][2] = {
        {"Makefile", "config.inc"}, {"Makefile", ".env"}, {"sub/Makefile", "local.cfg"}};
    char got[1024];
    char line[64];
    size_t used = 0;
    for (size_t i = 0; i < sizeof(asks) / sizeof(asks[0]); i++) {
        char a = ip_verdict_letter(
            ip_ask(plain, CBM_LANG_MAKEFILE, asks[i][0], asks[i][1], got, sizeof(got)));
        char b = ip_verdict_letter(
            ip_ask(cfml, CBM_LANG_MAKEFILE, asks[i][0], asks[i][1], got, sizeof(got)));
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%c/%c", used ? " " : "", a, b);
    }
    cbm_include_universe_free(plain);
    cbm_include_universe_free(cfml);
    /* config.inc, .env, local.cfg: without / with the CFML file */
    ASSERT_STR_EQ(line, "-/- -/- -/-");

    char *made = th_mktempdir("cbm_ip_mkcf");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const tree[][2] = {
        {"Makefile", "include config.inc\n-include .env\n\nall:\n\t@echo $(X) $(Y)\n"},
        {"config.inc", "X := 1\n"},
        {".env", "Y=2\n"},
        {"sub/Makefile", "include local.cfg\n\nall:\n\t@echo $(Z)\n"},
        {"sub/local.cfg", "Z := 3\n"},
        {"local.cfg", "Z := 4\n"},
    };
    char *listing[2] = {NULL, NULL};
    for (int c = 0; c < 2; c++) {
        char repo[512];
        char db[600];
        char path[700];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, c ? "cfml" : "plain");
        snprintf(db, sizeof(db), "%s/%s.db", tmp, c ? "cfml" : "plain");
        for (size_t i = 0; i < sizeof(tree) / sizeof(tree[0]); i++) {
            snprintf(path, sizeof(path), "%s/%s", repo, tree[i][0]);
            ASSERT_EQ(th_write_file(path, tree[i][1]), 0);
        }
        if (c) {
            snprintf(path, sizeof(path), "%s/page.cfm", repo);
            ASSERT_EQ(th_write_file(path, "<p>page</p>\n"), 0);
        }
        ASSERT_EQ(ip_run(repo, db), 0);
        listing[c] = ip_listing(db);
        ASSERT_NOT_NULL(listing[c]);
    }
    /* the same IMPORTS rows (source, target file, target label), and some.
     * This holds before the fix as after it (the rule's answer and main's
     * strategies reach the same files here): it guards the edges, the
     * verdicts above guard the route. */
    ASSERT_STR_EQ(listing[1], listing[0]);
    ASSERT_TRUE(strstr(listing[0], "Makefile|config.inc|") != NULL);
    free(listing[0]);
    free(listing[1]);
    th_cleanup(tmp);
    PASS();
}

SUITE(include_path) {
    RUN_TEST(include_path_fallback_takes_only_the_named_file_sequential);
    RUN_TEST(include_path_fallback_takes_only_the_named_file_parallel);
    RUN_TEST(include_path_swapped_spelling_names_no_file);
    RUN_TEST(include_path_target_is_that_file);
    RUN_TEST(include_path_swapped_spelling_sequential);
    RUN_TEST(include_path_swapped_spelling_parallel);
    RUN_TEST(include_path_names_no_file_decides_no_target);
    RUN_TEST(include_path_proto_tail_guess_and_ambiguity);
    RUN_TEST(include_path_make_root_decides_below_is_guess);
    RUN_TEST(include_path_universe_is_the_indexed_files);
    RUN_TEST(include_path_inventory_digest_follows_indexed_names);
    RUN_TEST(include_path_universe_grows_linearly);
    RUN_TEST(include_path_edges_name_only_indexed_files);
    RUN_TEST(include_path_cfml_long_paths_preserve_tail_counts);
    RUN_TEST(include_path_cfml_template_edges);
    RUN_TEST(include_path_cfml_swapped_spelling);
    RUN_TEST(include_path_cfml_swapped_spelling_component);
    RUN_TEST(include_path_make_route_ignores_cfml_listing);
}
