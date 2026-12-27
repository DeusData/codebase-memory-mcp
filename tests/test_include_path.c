/*
 * test_include_path.c -- the path rule (src/pipeline/include_path.h): which
 * indexed file a CFML, Protobuf, Make or Perl import names.
 */
#include "../src/foundation/compat.h"
#include "../src/foundation/log.h"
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

/* ── Dart: package, relative and dart: URIs ──────────────────────────────── */

/* Writes the files (path, content pairs, NULL-terminated) under `root` and
 * makes the universe of them, every one indexed and read from its path; and
 * `extra` (NULL for none), indexed with no file to read. */
static cbm_include_universe_t *ip_dart_universe(const char *root, const char *const *files,
                                                const char *extra) {
    enum { IP_DART_MAX = 64 };
    cbm_file_info_t list[IP_DART_MAX + 1];
    static char paths[IP_DART_MAX][512];
    int n = 0;
    for (; files[2 * n] && n < IP_DART_MAX; n++) {
        snprintf(paths[n], sizeof(paths[n]), "%s/%s", root, files[2 * n]);
        if (th_write_file(paths[n], files[2 * n + 1]) != 0) {
            return NULL;
        }
        memset(&list[n], 0, sizeof(list[n]));
        list[n].rel_path = (char *)files[2 * n];
        list[n].path = paths[n];
    }
    if (extra) {
        memset(&list[n], 0, sizeof(list[n]));
        list[n++].rel_path = (char *)extra;
    }
    return cbm_include_universe_new(list, n);
}

/* The run's File nodes of the files (path, content pairs) in a graph of
 * project "ipd", as the pipeline makes them. */
static cbm_gbuf_t *ip_dart_graph(const char *const *files) {
    cbm_gbuf_t *g = cbm_gbuf_new("ipd", "/");
    for (int i = 0; g && files[2 * i]; i++) {
        char *qn = cbm_pipeline_fqn_compute("ipd", files[2 * i], "__file__");
        const char *slash = strrchr(files[2 * i], '/');
        (void)cbm_gbuf_upsert_node(g, "File", slash ? slash + 1 : files[2 * i], qn, files[2 * i],
                                   0, 0, "{}");
        free(qn);
    }
    return g;
}

/* The verdict for a Dart import `path` of the file `rel` with the graph's
 * File nodes, the file in *out. */
static cbm_include_path_verdict_t ip_dask(cbm_include_universe_t *u, cbm_gbuf_t *g,
                                          const char *rel, const char *path, char *out,
                                          size_t out_sz) {
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    imp.module_path = path;
    out[0] = '\0';
    return cbm_include_path_resolve(u, g, g ? "ipd" : NULL, rel, CBM_LANG_DART, &imp, out,
                                    out_sz);
}

#define IP_DFILE(rel, uri, want)                                                                   \
    do {                                                                                           \
        ASSERT_EQ(ip_dask(u, g, (rel), (uri), got, sizeof(got)), CBM_INCLUDE_PATH_FILE);           \
        ASSERT_STR_EQ(got, (want));                                                                \
    } while (0)
#define IP_DVERDICT(rel, uri, want)                                                                \
    ASSERT_EQ(ip_dask(u, g, (rel), (uri), got, sizeof(got)), (want))

#define IP_DCLASS(rel, uri, want)                                                                  \
    ASSERT_EQ(cbm_include_path_dart_class(u, (rel), (uri)), (want))

/* A repository path of more than 1024 bytes ending in `/name`. */
static const char *ip_long_path(char *buf, size_t sz, const char *name) {
    size_t n = 0;
    while (n + 5 + strlen(name) + 1 < sz && n < 1100) {
        memcpy(buf + n, "deep/", 5);
        n += 5;
    }
    snprintf(buf + n, sz - n, "%s", name);
    return buf;
}

/* The incremental key of a file list (rel paths, NULL-terminated). */
static void ip_digest_of(const char *const *rels, char out[CBM_SHA256_HEX_LEN + 1]) {
    cbm_file_info_t f[16];
    int n = 0;
    for (; rels[n] && n < 16; n++) {
        memset(&f[n], 0, sizeof(f[n]));
        f[n].rel_path = (char *)rels[n];
    }
    (void)cbm_include_path_inventory_digest(f, n, out);
}

/* The URI fixture: every question is asked with the run's File nodes (a
 * node found by name proves no file); each verdict is the one the Dart SDK
 * 3.14.1 gives (each case run through `dart analyze` and `dart run`). */
static const char *const IP_URI_FILES[] = {
    "pubspec.yaml", "name: app\n",
    "lib/app.dart", "",
    "lib/src/u.dart", "",
    "lib/a/b.dart", "",
    "lib/x.y.dart", "",
    "lib/deep/app2.dart", "",
    "lib/c.dart", "",
    "c.dart", "",
    "core/c.dart", "",
    "test/t.dart", "",
    "bin/main.dart", "",
    "bin/a.dart", "",
    "bin/sub/a.dart", "",
    "bin/u.dart", "",
    "lib/u.dart", "",
    "lib/sub/a.dart", "",
    "tool/Gen.dart", "",
    NULL};

#define IP_URI_SETUP(tag)                                                                          \
    char *made = th_mktempdir(tag);                                                                \
    ASSERT_NOT_NULL(made);                                                                         \
    char tmp[256];                                                                                 \
    snprintf(tmp, sizeof(tmp), "%s", made);                                                        \
    cbm_include_universe_t *u = ip_dart_universe(tmp, IP_URI_FILES, NULL);                         \
    ASSERT_NOT_NULL(u);                                                                            \
    cbm_gbuf_t *g = ip_dart_graph(IP_URI_FILES);                                                   \
    ASSERT_NOT_NULL(g);                                                                            \
    char got[1024];                                                                                \
    const char *app = "lib/app.dart";                                                              \
    const char *bin = "bin/main.dart";                                                             \
    (void)app;                                                                                     \
    (void)bin
#define IP_URI_DONE()                                                                              \
    do {                                                                                           \
        cbm_gbuf_free(g);                                                                          \
        cbm_include_universe_free(u);                                                              \
        th_cleanup(tmp);                                                                           \
    } while (0)

/* The URI rule: relative, package and dart: URIs, a file of another letter
 * case (not the file), the URIs left undecided; over-long paths; the listing
 * and its incremental key. */
TEST(include_path_dart_uri_rule) {
    IP_URI_SETUP("cbm_ip_dart");
    IP_DFILE(app, "src/u.dart", "lib/src/u.dart");
    IP_DFILE(app, "./src/u.dart", "lib/src/u.dart");
    IP_DFILE(app, "package:app/src/u.dart", "lib/src/u.dart");
    /* another letter case; the SDK */
    IP_DVERDICT(bin, "../tool/gen.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(app, "dart:async", CBM_INCLUDE_PATH_NO_FILE);
    /* undecided, never a guess: `..` in a package path (not decided by
     * dart), a URI with no path, no name, another scheme, an escape, a path
     * out of the repository */
    IP_DVERDICT(app, "package:app/../x.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:app", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:/x.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "https://example.com/x.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(bin, "%61.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(bin, "../../x.dart", CBM_INCLUDE_PATH_NONE);
    cbm_gbuf_free(g);
    cbm_include_universe_free(u);

    /* a path too long for the rule: a Dart file of it changes no answer, the
     * Protobuf tails' included; a pubspec of it changes none of a file whose
     * package it cannot be */
    static const char *const fits[] = {
        "pubspec.yaml", "name: app\n",
        "lib/app.dart", "",
        "lib/src/u.dart", "",
        "api/a.proto", "syntax = \"proto3\";\n",
        "x/common.proto", "syntax = \"proto3\";\n",
        NULL};
    char longp[1200];
    char tmp3[512];
    snprintf(tmp3, sizeof(tmp3), "%s/three", tmp);
    g = NULL;
    u = ip_dart_universe(tmp3, fits, ip_long_path(longp, sizeof(longp), "f.dart"));
    ASSERT_NOT_NULL(u);
    IP_DFILE(app, "package:app/src/u.dart", "lib/src/u.dart");
    IP_DVERDICT(app, "package:flutter/material.dart", CBM_INCLUDE_PATH_NO_FILE);
    ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/a.proto", "common.proto", got, sizeof(got)),
              CBM_INCLUDE_PATH_FILE);
    ASSERT_STR_EQ(got, "x/common.proto");
    cbm_include_universe_free(u);
    u = ip_dart_universe(tmp3, fits, ip_long_path(longp, sizeof(longp), "pubspec.yaml"));
    ASSERT_NOT_NULL(u);
    IP_DFILE(app, "package:app/src/u.dart", "lib/src/u.dart");
    IP_DFILE(app, "src/u.dart", "lib/src/u.dart");
    cbm_include_universe_free(u);

    /* the listing keeps Dart files and pubspecs; a pubspec is a root file */
    ASSERT_TRUE(cbm_include_path_listed_name("a.dart"));
    ASSERT_TRUE(cbm_include_path_listed_name("pubspec.yaml"));
    ASSERT_FALSE(cbm_include_path_listed_name("pubspec.lock"));
    ASSERT_TRUE(cbm_include_path_root_file("packages/core/pubspec.yaml"));
    ASSERT_TRUE(cbm_include_path_root_file("pubspec.yaml"));
    ASSERT_TRUE(cbm_include_path_root_file("examples/a/pubspec_overrides.yaml"));
    ASSERT_FALSE(cbm_include_path_root_file("lib/pubspec.yaml.dart"));
    ASSERT_FALSE(cbm_include_path_root_file("api/a.proto"));

    /* the incremental key holds the pubspecs and the Protobuf files, not the
     * Dart files: a Dart file added or deleted leaves it as it is */
    static const char *const k0[] = {"pubspec.yaml", "lib/a.dart", "api/a.proto", NULL};
    static const char *const k1[] = {"pubspec.yaml", "lib/a.dart", "lib/b.dart", "api/a.proto",
                                     NULL};
    static const char *const k2[] = {"pubspec.yaml", "lib/a.dart", "core/pubspec.yaml",
                                     "api/a.proto", NULL};
    static const char *const k3[] = {"pubspec.yaml", "lib/a.dart", NULL};
    static const char *const k4[] = {"pubspec.yaml", "pubspec_overrides.yaml", "lib/a.dart",
                                     "api/a.proto", NULL};
    char d4[CBM_SHA256_HEX_LEN + 1];
    ip_digest_of(k4, d4);
    char d0[CBM_SHA256_HEX_LEN + 1];
    char d1[CBM_SHA256_HEX_LEN + 1];
    char d2[CBM_SHA256_HEX_LEN + 1];
    char d3[CBM_SHA256_HEX_LEN + 1];
    ip_digest_of(k0, d0);
    ip_digest_of(k1, d1);
    ip_digest_of(k2, d2);
    ip_digest_of(k3, d3);
    ASSERT_STR_EQ(d1, d0);
    ASSERT_STR_NEQ(d2, d0);
    ASSERT_STR_NEQ(d3, d0);
    ASSERT_STR_NEQ(d4, d0);
    th_cleanup(tmp);
    PASS();
}

/* lib/a.b.dart and lib/a/b.dart share one File node name; 'a.b.dart'
 * names no file when only lib/a/b.dart exists, 'x/y.dart' none when only
 * lib/x.y.dart does, relative and package form (dart: uri_does_not_exist
 * both ways). */
TEST(include_path_dart_exact_path_not_node_name) {
    IP_URI_SETUP("cbm_ip_df1");
    /* both directions, both forms */
    IP_DFILE(app, "a/b.dart", "lib/a/b.dart");
    IP_DVERDICT(app, "a.b.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(bin, "package:app/a.b.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DFILE(app, "x.y.dart", "lib/x.y.dart");
    IP_DVERDICT(app, "x/y.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(bin, "package:app/x/y.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_URI_DONE();
    PASS();
}

/* A file under lib/ is a package library, its relative URIs stay in
 * lib/: '../test/t.dart' from lib/app.dart is lib/test/t.dart
 * (uri_does_not_exist), '../core/c.dart' lib/core/c.dart, '../../c.dart'
 * from lib/deep/ lib/c.dart (fixtures f2_*); a file outside lib/ resolves on
 * disk. */
TEST(include_path_dart_lib_is_package_space) {
    IP_URI_SETUP("cbm_ip_df2");
    /* out of lib/ stays in lib/ */
    IP_DVERDICT(app, "../test/t.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(app, "../core/c.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DFILE(app, "../c.dart", "lib/c.dart");
    IP_DFILE("lib/deep/app2.dart", "../../c.dart", "lib/c.dart");
    IP_DFILE("lib/deep/app2.dart", "../c.dart", "lib/c.dart");
    IP_DFILE(bin, "../lib/c.dart", "lib/c.dart");
    IP_DFILE("test/t.dart", "../c.dart", "c.dart");
    IP_DFILE("test/t.dart", "../core/c.dart", "core/c.dart");
    IP_URI_DONE();
    PASS();
}

/* `..` removes an empty segment (`sub//../a.dart` is bin/sub/a.dart); an
 * empty segment left names the file without it, in a relative and in a
 * package URI. */
TEST(include_path_dart_dot_segments_in_order) {
    IP_URI_SETUP("cbm_ip_df3");
    /* empty segments */
    IP_DFILE(bin, "sub//../a.dart", "bin/sub/a.dart");
    IP_DFILE(bin, "sub//a.dart", "bin/sub/a.dart");
    IP_DFILE(bin, "package:app/sub//a.dart", "lib/sub/a.dart");
    IP_DFILE(bin, "sub/../a.dart", "bin/a.dart");
    IP_URI_DONE();
    PASS();
}

/* A URI path ending in `/` names a directory: no file (dart fails to
 * read 'u.dart/' and 'package:app/u.dart/', fixtures f4_*). */
TEST(include_path_dart_directory_uri) {
    IP_URI_SETUP("cbm_ip_df4");
    /* a directory */
    IP_DVERDICT(bin, "u.dart/", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(bin, "package:app/u.dart/", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(bin, "sub/.", CBM_INCLUDE_PATH_NO_FILE);
    IP_URI_DONE();
    PASS();
}

/* A package URI is read by the importer's own pubspec, as the Dart SDK 3.14.1
 * resolves it (each case run through `dart pub get` and `dart run`):
 * (i) the package itself, listed nowhere: exact;
 * (ii) a path dependency, dev_dependency or override: the directory it
 *      states; a dependency of a path dependency too, its dev_dependency
 *      not (uri_does_not_exist);
 * (iii) a member of the importer's workspace, listed or not;
 * (iv) a version constraint: the one indexed pubspec of that name when
 *      exactly one carries it (the project's decision, the
 *      working setup; by the committed files pub reads the published copy),
 *      undecided when two do, no file when none does;
 * (v) git, a hosted URL, the SDK: no file, also with an indexed namesake;
 * (vi) a name the resolution does not hold: no file (uri_does_not_exist).
 * Two pubspecs of one name elsewhere do not touch the importer's own. */
TEST(include_path_dart_package_classes) {
    char *made = th_mktempdir("cbm_ip_dcls");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[] = {
        "pubspec.yaml",
        "name: app\n"
        "dependencies:\n"
        "  core:\n"
        "    path: packages/core\n"
        "  mid:\n"
        "    path: mid\n"
        "  plain: ^2.0.0\n"
        "  hosted_only: ^3.0.0\n"
        "  gitp:\n"
        "    git: https://example.com/gitp.git\n"
        "  hostp:\n"
        "    hosted: https://pub.example.com\n"
        "    version: ^1.0.0\n"
        "  flutter:\n"
        "    sdk: flutter\n"
        "  ov: ^1.0.0 # overridden below\n"
        "dev_dependencies:\n"
        "  devp:\n"
        "    path: ./devp/\n"
        "dependency_overrides:\n"
        "  ov:\n"
        "    path: 'ovdir'\n",
        "lib/app.dart", "",
        "lib/x.dart", "",
        "packages/core/pubspec.yaml", "name: core\n",
        "packages/core/lib/core.dart", "",
        "mid/pubspec.yaml",
        "name: mid\ndependencies:\n  trans:\n    path: ../trans\n"
        "dev_dependencies:\n  middev:\n    path: ../middev\n",
        "mid/lib/mid.dart", "",
        "trans/pubspec.yaml", "name: trans\n",
        "trans/lib/t.dart", "",
        "middev/pubspec.yaml", "name: middev\n",
        "middev/lib/m.dart", "",
        "devp/pubspec.yaml", "name: devp\n",
        "devp/lib/d.dart", "",
        "ovdir/pubspec.yaml", "name: ov\n",
        "ovdir/lib/o.dart", "",
        "plain/pubspec.yaml", "name: plain\n",
        "plain/lib/p.dart", "",
        "gitp/pubspec.yaml", "name: gitp\n",
        "gitp/lib/g.dart", "",
        "vendor/dep/pubspec.yaml", "name: dep\n",
        "vendor/dep/lib/a.dart", "",
        "ws/pubspec.yaml", "name: ws\nworkspace:\n  - a\n  - b\n  - c\n",
        "ws/a/pubspec.yaml", "name: a\nresolution: workspace\ndependencies:\n  b: any\n",
        "ws/a/lib/a.dart", "",
        "ws/b/pubspec.yaml", "name: b\nresolution: workspace\n",
        "ws/b/lib/b.dart", "",
        "ws/c/pubspec.yaml", "name: c\nresolution: workspace\n",
        "ws/c/lib/c.dart", "",
        "dup1/pubspec.yaml", "name: dup\n",
        "dup1/bin/main.dart", "",
        "dup1/bin/d.dart", "",
        "dup1/lib/d.dart", "",
        "dup2/pubspec.yaml", "name: dup\n",
        "dup2/lib/d.dart", "",
        NULL};
    cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
    ASSERT_NOT_NULL(u);
    cbm_gbuf_t *g = ip_dart_graph(files);
    ASSERT_NOT_NULL(g);
    char got[1024];
    const char *app = "lib/app.dart";
    IP_DFILE(app, "package:app/x.dart", "lib/x.dart");
    IP_DCLASS(app, "package:app/x.dart", CBM_INCLUDE_DART_SELF);
    IP_DFILE(app, "package:core/core.dart", "packages/core/lib/core.dart");
    IP_DCLASS(app, "package:core/core.dart", CBM_INCLUDE_DART_PATH);
    IP_DFILE(app, "package:trans/t.dart", "trans/lib/t.dart");
    IP_DCLASS(app, "package:trans/t.dart", CBM_INCLUDE_DART_TRANSITIVE);
    IP_DFILE(app, "package:devp/d.dart", "devp/lib/d.dart");
    IP_DFILE(app, "package:ov/o.dart", "ovdir/lib/o.dart");
    IP_DVERDICT(app, "package:middev/m.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DFILE(app, "package:plain/p.dart", "plain/lib/p.dart");
    IP_DCLASS(app, "package:plain/p.dart", CBM_INCLUDE_DART_PATH);
    /* a version constraint no indexed pubspec answers: no repository file */
    IP_DVERDICT(app, "package:hosted_only/h.dart", CBM_INCLUDE_PATH_NO_FILE);
    /* git with an indexed pubspec of that name: undecided (an override the
     * index cannot see may point at it); without one: no file */
    IP_DVERDICT(app, "package:gitp/g.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:hostp/h.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT(app, "package:flutter/material.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DCLASS(app, "package:flutter/material.dart", CBM_INCLUDE_DART_EXTERNAL);
    IP_DVERDICT(app, "package:dep/a.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DCLASS(app, "package:dep/a.dart", CBM_INCLUDE_DART_UNLISTED);
    IP_DVERDICT(app, "package:core/gone.dart", CBM_INCLUDE_PATH_NO_FILE);
    /* the workspace */
    const char *wa = "ws/a/lib/a.dart";
    IP_DFILE(wa, "package:b/b.dart", "ws/b/lib/b.dart");
    IP_DCLASS(wa, "package:b/b.dart", CBM_INCLUDE_DART_MEMBER);
    IP_DFILE(wa, "package:c/c.dart", "ws/c/lib/c.dart");
    IP_DFILE(wa, "package:a/a.dart", "ws/a/lib/a.dart");
    IP_DVERDICT(wa, "package:core/core.dart", CBM_INCLUDE_PATH_NO_FILE);
    /* the importer's own package among two of one name */
    IP_DFILE("dup1/bin/main.dart", "package:dup/d.dart", "dup1/lib/d.dart");
    cbm_gbuf_free(g);
    cbm_include_universe_free(u);
    th_cleanup(tmp);
    PASS();
}

/* A pubspec_overrides.yaml beside the importer's pubspec: its
 * dependency_overrides replace the pubspec's (alone, against the pubspec's
 * own overrides, and replacing them whole); one beside a dependency's
 * pubspec takes no part in the importer's resolution. */
TEST(include_path_dart_overrides_file) {
    char *made = th_mktempdir("cbm_ip_dovf");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[] = {
        "pubspec.yaml",
        "name: app\ndependencies:\n  core: ^1.0.0\n  x: ^1.0.0\n  mid:\n    path: mid\n"
        "dependency_overrides:\n  core:\n    path: a\n  x:\n    path: x\n",
        "pubspec_overrides.yaml", "dependency_overrides:\n  core:\n    path: b\n",
        "lib/app.dart", "",
        "a/pubspec.yaml", "name: core\n",
        "a/lib/core.dart", "",
        "b/pubspec.yaml", "name: core\n",
        "b/lib/core.dart", "",
        "x/pubspec.yaml", "name: x\n",
        "x/lib/x.dart", "",
        "mid/pubspec.yaml", "name: mid\ndependencies:\n  dep: ^1.0.0\n",
        "mid/pubspec_overrides.yaml", "dependency_overrides:\n  dep:\n    path: ../dep\n",
        "mid/lib/mid.dart", "",
        "dep/pubspec.yaml", "name: dep\n",
        "dep/lib/dep.dart", "",
        NULL};
    cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
    ASSERT_NOT_NULL(u);
    cbm_gbuf_t *g = NULL;
    char got[1024];
    const char *app = "lib/app.dart";
    IP_DFILE(app, "package:core/core.dart", "b/lib/core.dart");
    /* the pubspec's own override of x is replaced: x is a version constraint,
     * and x/ the one package of that name (the in-repo version rule; dart on
     * the committed files reads the published copy) */
    IP_DFILE(app, "package:x/x.dart", "x/lib/x.dart");
    IP_DFILE(app, "package:dep/dep.dart", "dep/lib/dep.dart");
    IP_DCLASS(app, "package:dep/dep.dart", CBM_INCLUDE_DART_TRANSITIVE);
    /* mid's own files resolve with mid's overrides */
    IP_DFILE("mid/lib/mid.dart", "package:dep/dep.dart", "dep/lib/dep.dart");
    cbm_include_universe_free(u);
    th_cleanup(tmp);
    PASS();
}

/* The rule's pubspec reader: a templated pubspec elsewhere (`name:
 * {{projectName}}`) touches no answer of another package, and its own files'
 * package URIs are undecided; a block scalar's indented `name:` line is no
 * name; a quoted name with a comment, CRLF lines; forms the reader does not
 * take leave a name undecided and the resolution not whole (no name is then
 * provably absent); a path dependency with no indexed pubspec, or another
 * name there, is undecided; a file with no pubspec above it has no package. */
TEST(include_path_dart_pubspec_reader) {
    char *made = th_mktempdir("cbm_ip_drd");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[] = {
        "pubspec.yaml",
        "description: |\n"
        "  name: evil\n"
        "name: app\n"
        "dependencies:\n"
        "  core:\n"
        "    path: core\n",
        "lib/app.dart", "",
        "lib/x.dart", "",
        "evil/lib/x.dart", "",
        "core/pubspec.yaml", "name: \"core\" # the core\r\nversion: 1.0.0\r\n",
        "core/lib/core.dart", "",
        "tpl/pubspec.yaml", "name: {{projectName}}\n",
        "tpl/lib/t.dart", "",
        NULL};
    cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
    ASSERT_NOT_NULL(u);
    cbm_gbuf_t *g = NULL;
    char got[1024];
    const char *app = "lib/app.dart";
    IP_DFILE(app, "package:app/x.dart", "lib/x.dart");
    IP_DVERDICT(app, "package:evil/x.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DFILE(app, "package:core/core.dart", "core/lib/core.dart");
    IP_DVERDICT("tpl/lib/t.dart", "package:core/core.dart", CBM_INCLUDE_PATH_NONE);
    cbm_include_universe_free(u);

    /* a form the reader does not take (a flow map) leaves the whole
     * resolution undecided, the package's own URIs included; a path
     * dependency with no indexed pubspec, or another name there, is
     * undecided; a file with no pubspec above it has no package */
    static const char *const odd[] = {
        "pubspec.yaml",
        "name: app\ndependencies:\n  flowp: {path: flowp}\n  ext:\n    path: ext\n"
        "  other:\n    path: named\n",
        "lib/app.dart", "",
        "flowp/pubspec.yaml", "name: flowp\n",
        "flowp/lib/f.dart", "",
        "ext/lib/e.dart", "",
        "named/pubspec.yaml", "name: named\n",
        "named/lib/n.dart", "",
        "vendor/dep/pubspec.yaml", "name: dep\n",
        "vendor/dep/lib/a.dart", "",
        NULL};
    char tmp2[512];
    snprintf(tmp2, sizeof(tmp2), "%s/two", tmp);
    u = ip_dart_universe(tmp2, odd, NULL);
    ASSERT_NOT_NULL(u);
    g = NULL;
    IP_DVERDICT(app, "package:flowp/f.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:other/n.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:dep/a.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:app/app.dart", CBM_INCLUDE_PATH_NONE);
    cbm_include_universe_free(u);
    static const char *const odd2[] = {
        "pubspec.yaml", "name: app\ndependencies:\n  ext:\n    path: ext\n  other:\n    path: named\n",
        "lib/app.dart", "",
        "ext/lib/e.dart", "",
        "named/pubspec.yaml", "name: named\n",
        "named/lib/n.dart", "",
        "vendor/dep/pubspec.yaml", "name: dep\n",
        "vendor/dep/lib/a.dart", "",
        NULL};
    char tmp3[512];
    snprintf(tmp3, sizeof(tmp3), "%s/three", tmp);
    u = ip_dart_universe(tmp3, odd2, NULL);
    ASSERT_NOT_NULL(u);
    IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:other/n.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT(app, "package:dep/a.dart", CBM_INCLUDE_PATH_NONE);
    /* a source the reader cannot place (a path with no pubspec, another name
     * there: pub refuses both) leaves the whole root undecided, its own
     * package's URIs included: a readable closure is the condition) */
    IP_DVERDICT(app, "package:app/app.dart", CBM_INCLUDE_PATH_NONE);
    cbm_include_universe_free(u);
    static const char *const nopub[] = {
        "src/a.dart", "",
        "src/b.dart", "",
        "pkg/pubspec.yaml", "name: pkg\n",
        "pkg/lib/p.dart", "",
        NULL};
    char tmp4[512];
    snprintf(tmp4, sizeof(tmp4), "%s/four", tmp);
    u = ip_dart_universe(tmp4, nopub, NULL);
    ASSERT_NOT_NULL(u);
    IP_DVERDICT("src/a.dart", "package:pkg/p.dart", CBM_INCLUDE_PATH_NONE);
    IP_DFILE("src/a.dart", "b.dart", "src/b.dart");
    cbm_include_universe_free(u);
    th_cleanup(tmp);
    PASS();
}

/* How many IMPORTS edges go from a node of the file `src` to a node of the
 * file `tgt` with the label `label` (repository paths; tgt NULL: any node). */
static int ip_file_imports_to(const char *db, const char *src, const char *tgt,
                              const char *label) {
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

static int ip_file_imports(const char *db, const char *src, const char *tgt) {
    return ip_file_imports_to(db, src, tgt, NULL);
}

/* The IMPORTS edges of Dart files: each URI that names a file reaches that
 * file's Module node (label and file asserted), and nothing else; a URI that
 * names no file draws no edge at all. The cases main's strategies get wrong:
 * '../../c.dart' from lib/deep/ (main: the root's c.dart), '../core/c.dart'
 * from lib/ (main: core/c.dart), 'a/b.dart' when only lib/a.b.dart exists
 * (one File node name), and a package of the importer's resolution whose
 * name another pubspec shares. */
TEST(include_path_dart_edges_name_the_package_file) {
    char *made = th_mktempdir("cbm_ip_dedges");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "pubspec.yaml"),
                            "name: app\ndependencies:\n  core:\n    path: packages/core\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/app.dart"),
                            "import 'package:app/src/util.dart';\n"
                            "import 'package:core/core.dart';\n"
                            "import 'package:flutter/material.dart';\n"
                            "import 'dart:async';\n"
                            "\nvoid run() { util(); Core(); }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/src/util.dart"), "void util() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/deep/up.dart"),
                            "import '../../c.dart';\n\nvoid up() { c(); }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/c.dart"), "void c() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "c.dart"), "void c() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/out.dart"),
                            "import '../core/c.dart';\n\nvoid out() { cc(); }\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "core/c.dart"), "void cc() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/m.dart"), "import 'a/b.dart';\n\nvoid m() {}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/a.b.dart"), "void ab() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "packages/core/pubspec.yaml"), "name: core\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "packages/core/lib/core.dart"), "class Core {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "fork/pubspec.yaml"), "name: core\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "fork/lib/core.dart"), "class Core {}\n"), 0);
    /* same-named files of the repository: no import above names them */
    ASSERT_EQ(th_write_file(TH_PATH(dir, "tool/material.dart"), "class Material {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "tool/async.dart"), "void waitFor() {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "tool/util.dart"), "void util() {}\n"), 0);
    char db[512];
    snprintf(db, sizeof(db), "%s/dart.db", tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(dir, db, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);
    const char *app = "lib/app.dart";
    ASSERT_EQ(ip_file_imports_to(db, app, "lib/src/util.dart", "Module"), 1);
    ASSERT_EQ(ip_file_imports_to(db, app, "packages/core/lib/core.dart", "Module"), 1);
    ASSERT_EQ(ip_file_imports_to(db, app, NULL, NULL), 2);
    ASSERT_EQ(ip_file_imports_to(db, "lib/deep/up.dart", "lib/c.dart", "Module"), 1);
    ASSERT_EQ(ip_file_imports_to(db, "lib/deep/up.dart", NULL, NULL), 1);
    ASSERT_EQ(ip_file_imports_to(db, "lib/out.dart", NULL, NULL), 0);
    ASSERT_EQ(ip_file_imports_to(db, "lib/m.dart", NULL, NULL), 0);
    th_cleanup(tmp);
    PASS();
}

/* The IMPORTS target of a file the rule names is a node of that file: a
 * File node found by name is another file's when the names collide (a root
 * Makefile's `include a.b.mk` with only a/b.mk indexed: the existence check of
 * the Make row takes the colliding node, the target must not). */
TEST(include_path_file_target_is_that_file) {
    char *made = th_mktempdir("cbm_ip_target");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "Makefile"), "include a.b.mk\ninclude x/y.mk\n\nall:\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "a/b.mk"), "B = 1\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "x/y.mk"), "Y = 1\n"), 0);
    char db[512];
    snprintf(db, sizeof(db), "%s/make.db", tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(dir, db, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);
    ASSERT_EQ(ip_file_imports(db, "Makefile", "x/y.mk"), 1);
    ASSERT_EQ(ip_file_imports(db, "Makefile", "a/b.mk"), 0);
    th_cleanup(tmp);
    PASS();
}

/* The IMPORTS edges of a stored index, one sorted line each. */
static char *ip_imports_listing(const char *db_path) {
    sqlite3 *db = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(db);
        return NULL;
    }
    sqlite3_stmt *st = NULL;
    char *buf = calloc(1, 1);
    size_t len = 0;
    if (buf && sqlite3_prepare_v2(db,
                                  "SELECT s.qualified_name||'|'||t.qualified_name||'|'||t.label||'|'||"
                                  "coalesce(e.properties,'') FROM edges e JOIN nodes s ON "
                                  "s.id=e.source_id JOIN nodes t ON t.id=e.target_id WHERE "
                                  "e.type='IMPORTS' ORDER BY 1",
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
static int ip_index(const char *repo, const char *db) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    (void)cbm_pipeline_set_project_name(p, "dartinc");
    cbm_pipeline_set_persistence(p, false);
    int rc = cbm_pipeline_run(p);
    cbm_pipeline_free(p);
    return rc;
}

/* The reason of the last `incremental.closure_decline` line the log wrote
 * while the sink was set ("" when none). */
static char g_ip_decline[128];

static void ip_decline_sink(const char *line) {
    const char *at = line ? strstr(line, "msg=incremental.closure_decline ") : NULL;
    const char *reason = at ? strstr(at, "reason=") : NULL;
    if (reason) {
        reason += strlen("reason=");
        size_t n = strcspn(reason, " \n");
        if (n >= sizeof(g_ip_decline)) {
            n = sizeof(g_ip_decline) - 1;
        }
        memcpy(g_ip_decline, reason, n);
        g_ip_decline[n] = '\0';
    }
}

/* After the edit, the kept index (incremental) holds the IMPORTS edges a
 * fresh index of the tree holds; *route: the route the incremental run took,
 * `decline`: the reason its log line `incremental.closure_decline` gave ("" when
 * the closure planned). */
static bool ip_incr_equals_full(const char *tmp, const char *repo, int step,
                                cbm_incremental_route_t *route, char *decline, size_t decline_sz) {
    char kept[512];
    char fresh[512];
    snprintf(kept, sizeof(kept), "%s/kept.db", tmp);
    snprintf(fresh, sizeof(fresh), "%s/fresh-%d.db", tmp, step);
    cbm_pipeline_incremental_test_reset_faults();
    CBMLogLevel saved_level = cbm_log_get_level();
    CBMLogFormat saved_format = cbm_log_get_format();
    cbm_log_set_level(CBM_LOG_INFO);
    cbm_log_set_format(CBM_LOG_FORMAT_TEXT);
    g_ip_decline[0] = '\0';
    cbm_log_set_sink_ex(ip_decline_sink, CBM_LOG_SINK_TEE);
    int rc = ip_index(repo, kept);
    cbm_log_set_sink(NULL);
    cbm_log_set_level(saved_level);
    cbm_log_set_format(saved_format);
    snprintf(decline, decline_sz, "%s", g_ip_decline);
    if (rc != 0) {
        return false;
    }
    *route = cbm_pipeline_incremental_test_last_route();
    if (ip_index(repo, fresh) != 0) {
        return false;
    }
    char *a = ip_imports_listing(kept);
    char *b = ip_imports_listing(fresh);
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

/* One step: the edit is made, then the kept index is indexed again (the
 * incremental route it takes is asserted, with the decline reason its log
 * gave, "" for a closure repair) and compared with a fresh index. */
#define IP_STEP(n, want_route, want_reason)                                                        \
    do {                                                                                           \
        ASSERT_TRUE(ip_incr_equals_full(tmp, repo, (n), &route, reason, sizeof(reason)));          \
        ASSERT_EQ(route, (want_route));                                                            \
        ASSERT_STR_EQ(reason, (want_reason));                                                      \
    } while (0)

/* Edits that change which file an import of an UNCHANGED Dart file names
 * leave the incremental index equal to a full one. The setup's edges need the
 * path rule; each step below binds one rule of the incremental key (the
 * variant without that rule fails it):
 * - 1, 2: a pubspec added below the importer becomes its package (package:app
 *   is then unlisted: no file), deleted it gives the package back: the
 *   listing key holds the pubspecs (semantic_input_changed);
 * - 3: the importer's pubspec edited to list ext: package:ext names
 *   ext/lib/e.dart (include_root_changed);
 * - 4: a Dart file deleted (before any is added) stays a closure repair: a
 *   Dart URI names one exact path and reads no other, so only the imports
 *   that named the file change, and their files had edges into it (the
 *   listing key leaves the Dart files out);
 * - 5 (new_file, main's rule) and the controls (a Protobuf file deleted
 *   declines through the listing key; the importer alone edited is a closure
 *   repair) bind no rule of this change. */
TEST(include_path_dart_incremental_equals_full) {
    char *made = th_mktempdir("cbm_ip_dincr");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char repo[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "pubspec.yaml"),
                            "name: app\ndependencies:\n  core:\n    path: packages/core\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "lib/app.dart"),
                            "import 'package:core/core.dart';\n"
                            "import 'package:core/later.dart';\n"
                            "import 'package:ext/e.dart';\n"
                            "\nvoid run() {}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "tool/gen/bin/g.dart"),
                            "import 'package:app/app.dart';\n\nvoid gen() {}\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "packages/core/pubspec.yaml"), "name: core\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "packages/core/lib/core.dart"), "class Core {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "packages/core/lib/later.dart"), "class L {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "ext/pubspec.yaml"), "name: ext\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "ext/lib/e.dart"), "class E {}\n"), 0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "proto/a.proto"),
                            "syntax = \"proto3\";\nimport \"proto/b.proto\";\n"),
              0);
    ASSERT_EQ(th_write_file(TH_PATH(repo, "proto/b.proto"), "syntax = \"proto3\";\n"), 0);
    char kept[512];
    snprintf(kept, sizeof(kept), "%s/kept.db", tmp);
    ASSERT_EQ(ip_index(repo, kept), 0);
    const char *app = "lib/app.dart";
    const char *gen = "tool/gen/bin/g.dart";
    ASSERT_EQ(ip_file_imports(kept, app, "packages/core/lib/core.dart"), 1);
    ASSERT_EQ(ip_file_imports(kept, app, "ext/lib/e.dart"), 0);
    ASSERT_EQ(ip_file_imports(kept, gen, "lib/app.dart"), 1);

    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    char reason[128];
    /* 1: a pubspec below the importer: package:app is unlisted there */
    ASSERT_EQ(th_write_file(TH_PATH(repo, "tool/gen/pubspec.yaml"), "name: gen\n"), 0);
    IP_STEP(1, CBM_INCREMENTAL_ROUTE_FORCED_FULL, "semantic_input_changed");
    ASSERT_EQ(ip_file_imports(kept, gen, "lib/app.dart"), 0);
    /* 2: it goes again */
    ASSERT_EQ(remove(TH_PATH(repo, "tool/gen/pubspec.yaml")), 0);
    IP_STEP(2, CBM_INCREMENTAL_ROUTE_FORCED_FULL, "semantic_input_changed");
    ASSERT_EQ(ip_file_imports(kept, gen, "lib/app.dart"), 1);
    /* 3: the importer's pubspec lists ext, the file set unchanged */
    ASSERT_EQ(th_write_file(TH_PATH(repo, "pubspec.yaml"),
                            "name: app\ndependencies:\n  core:\n    path: packages/core\n"
                            "  ext:\n    path: ext\n"),
              0);
    IP_STEP(3, CBM_INCREMENTAL_ROUTE_FORCED_FULL, "include_root_changed");
    ASSERT_EQ(ip_file_imports(kept, app, "ext/lib/e.dart"), 1);
    /* 4: the lib file package:core/later.dart names deleted, before any Dart
     * file is added: a closure repair */
    ASSERT_EQ(remove(TH_PATH(repo, "packages/core/lib/later.dart")), 0);
    IP_STEP(4, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, "");
    ASSERT_EQ(ip_file_imports(kept, app, "packages/core/lib/later.dart"), 0);
    ASSERT_EQ(ip_file_imports(kept, app, "packages/core/lib/core.dart"), 1);
    /* 5: and added again */
    ASSERT_EQ(th_write_file(TH_PATH(repo, "packages/core/lib/later.dart"), "class L {}\n"), 0);
    IP_STEP(5, CBM_INCREMENTAL_ROUTE_FORCED_FULL, "new_file");
    ASSERT_EQ(ip_file_imports(kept, app, "packages/core/lib/later.dart"), 1);
    /* 6: control: a Protobuf file deleted declines through the listing key */
    ASSERT_EQ(remove(TH_PATH(repo, "proto/b.proto")), 0);
    IP_STEP(6, CBM_INCREMENTAL_ROUTE_FORCED_FULL, "semantic_input_changed");
    /* 7: control: the importer alone edited */
    ASSERT_EQ(th_write_file(TH_PATH(repo, "lib/app.dart"),
                            "import 'package:core/core.dart';\n\nvoid run() {}\n"),
              0);
    IP_STEP(7, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR, "");
    ASSERT_EQ(ip_file_imports(kept, app, "packages/core/lib/core.dart"), 1);
    th_cleanup(tmp);
    PASS();
}
#undef IP_STEP

/* A table insert that fails while the universe is built (dropped, as a
 * failed allocation leaves it: cbm_ht_set reports none) leaves a universe
 * whose every answer is NONE, never a lost key read as an absent file or
 * package. Every insert of the build in turn. */
TEST(include_path_failed_insert_answers_none) {
    char *made = th_mktempdir("cbm_ip_dfail");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const files[] = {
        "pubspec.yaml", "name: app\ndependencies:\n  core:\n    path: packages/core\n",
        "lib/app.dart", "",
        "lib/src/u.dart", "",
        "packages/core/pubspec.yaml", "name: core\n",
        "packages/core/lib/core.dart", "",
        "api/a.proto", "syntax = \"proto3\";\n",
        "Makefile", "include rules.mk\n",
        "rules.mk", "",
        NULL};
    char got[1024];
    const char *app = "lib/app.dart";
    cbm_gbuf_t *g = NULL;
    int fired = 0;
    for (int k = 1; k < 1000; k++) {
        cbm_include_path_test_fail_insert(k);
        cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
        bool hit = cbm_include_path_test_reset_insert_failure();
        ASSERT_NOT_NULL(u);
        if (!hit) {
            /* past the last insert: the whole universe answers */
            IP_DFILE(app, "package:core/core.dart", "packages/core/lib/core.dart");
            IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NO_FILE);
            cbm_include_universe_free(u);
            break;
        }
        fired++;
        IP_DVERDICT(app, "package:core/core.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "package:app/src/u.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "src/none.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "dart:async", CBM_INCLUDE_PATH_NONE);
        ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/b.proto", "a.proto", got, sizeof(got)),
                  CBM_INCLUDE_PATH_NONE);
        cbm_include_universe_free(u);
    }
    ASSERT_GT(fired, 10);
    /* A Dart manifest that cannot be read (opened, or no memory) makes
     * every Dart answer NONE, each of the two in turn; the Protobuf and Make
     * answers read no manifest and stay decided (before, it failed the whole
     * universe) */
    int reads = 0;
    for (int k = 1; k < 10; k++) {
        cbm_include_path_test_fail_read(k);
        cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
        bool hit = cbm_include_path_test_reset_read_failure();
        ASSERT_NOT_NULL(u);
        if (!hit) {
            cbm_include_universe_free(u);
            break;
        }
        reads++;
        IP_DVERDICT(app, "package:core/core.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "src/none.dart", CBM_INCLUDE_PATH_NONE);
        ASSERT_EQ(ip_ask(u, CBM_LANG_PROTOBUF, "api/b.proto", "a.proto", got, sizeof(got)),
                  CBM_INCLUDE_PATH_FILE);
        ASSERT_STR_EQ(got, "api/a.proto");
        ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "rules.mk", got, sizeof(got)),
                  CBM_INCLUDE_PATH_FILE);
        ASSERT_STR_EQ(got, "rules.mk");
        cbm_include_universe_free(u);
    }
    ASSERT_EQ(reads, 2);
    /* the resolution is made on the first question: an insert of it that
     * fails leaves that answer and every later one NONE */
    int asked = 0;
    for (int k = 1; k < 100; k++) {
        cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_test_fail_insert(k);
        cbm_include_path_verdict_t first =
            ip_dask(u, g, app, "package:core/core.dart", got, sizeof(got));
        bool hit = cbm_include_path_test_reset_insert_failure();
        if (!hit) {
            ASSERT_EQ(first, CBM_INCLUDE_PATH_FILE);
            cbm_include_universe_free(u);
            break;
        }
        asked++;
        ASSERT_EQ(first, CBM_INCLUDE_PATH_NONE);
        IP_DVERDICT(app, "package:ext/e.dart", CBM_INCLUDE_PATH_NONE);
        cbm_include_universe_free(u);
    }
    ASSERT_GT(asked, 0);
    th_cleanup(tmp);
    PASS();
}

/* The answer-array slots the last counted run examined: a lookup is one step
 * however many slots it examines, so a clustering slot choice shows only here. */
static uint64_t ip_probes_last;
static uint64_t ip_probes_mark;

/* Starts a counted run on this thread: its steps (returned) and its probes. */
static uint64_t ip_count_start(void) {
    ip_probes_mark = cbm_include_path_test_probes();
    return cbm_include_path_test_steps();
}

/* Ends a counted run: its steps; its probes into ip_probes_last. */
static uint64_t ip_count_since(uint64_t before) {
    ip_probes_last = cbm_include_path_test_probes() - ip_probes_mark;
    return cbm_include_path_test_steps() - before;
}

/* Probes are bounded per operation, not by a growth ratio: at most 8 slots
 * examined per answer-array put or lookup, on average over a run. The bound
 * comes from the expected cost of linear probing with keys spread evenly over
 * the slots (Knuth), at the array's load a of at most three quarters: a
 * lookup that finds its name examines (1 + 1/(1 - a)) / 2 slots, 2.5 at most,
 * and so does a put on average over the fill; a lookup that does not find it
 * examines (1 + 1/(1 - a)^2) / 2, 8.5 at most with the empty slot that ends
 * it, which the counter does not count (7.5). Names that share one home slot
 * examine about as many slots as there are names. A ratio between sizes would
 * not hold: capacities are powers of two,
 * so the load, and with it the slots examined per operation, steps as the
 * names grow. The names are fixed, so the count is a function of the code. */
#define IP_PROBES_PER_OP 8

/* Counted work, building and answering, of n Dart files in n/10 packages,
 * each package listing the hub package core: every file asks for core, for
 * itself by its package URI and for a file by a relative URI. */
static bool ip_dart_work(const char *root, int n, uint64_t *steps) {
    int pubs = n / 10;
    int total = n + pubs + 2;
    cbm_file_info_t *files = calloc((size_t)total, sizeof(*files));
    char (*rels)[64] = calloc((size_t)total, sizeof(*rels));
    char (*disk)[512] = calloc((size_t)total, sizeof(*disk));
    bool ok = files && rels && disk;
    for (int k = 0; ok && k <= pubs; k++) {
        char body[128];
        if (k < pubs) {
            snprintf(rels[n + k], 64, "pk%d/pubspec.yaml", k);
            snprintf(body, sizeof(body), "name: pk%d\ndependencies:\n  core:\n    path: ../core\n",
                     k);
        } else {
            snprintf(rels[n + k], 64, "core/pubspec.yaml");
            snprintf(body, sizeof(body), "name: core\n");
        }
        snprintf(disk[n + k], 512, "%s/%d/%s", root, n, rels[n + k]);
        ok = th_write_file(disk[n + k], body) == 0;
        files[n + k].rel_path = rels[n + k];
        files[n + k].path = disk[n + k];
    }
    snprintf(rels[n + pubs + 1], 64, "core/lib/core.dart");
    files[n + pubs + 1].rel_path = rels[n + pubs + 1];
    for (int i = 0; ok && i < n; i++) {
        snprintf(rels[i], 64, "pk%d/lib/d%d/f%d.dart", i % pubs, i % 7, i);
        files[i].rel_path = rels[i];
    }
    uint64_t before = ip_count_start();
    cbm_include_universe_t *u = ok ? cbm_include_universe_new(files, total) : NULL;
    ok = u != NULL;
    char got[1024];
    for (int i = 0; ok && i < n; i++) {
        char uri[96];
        snprintf(uri, sizeof(uri), "package:pk%d/d%d/f%d.dart", i % pubs, i % 7, i);
        ok = ip_ask(u, CBM_LANG_DART, rels[i], uri, got, sizeof(got)) == CBM_INCLUDE_PATH_FILE &&
             strcmp(got, rels[i]) == 0;
        ok = ok &&
             ip_ask(u, CBM_LANG_DART, rels[i], "package:core/core.dart", got, sizeof(got)) ==
                 CBM_INCLUDE_PATH_FILE &&
             strcmp(got, "core/lib/core.dart") == 0;
        int j = i >= pubs ? i - pubs : i; /* a file of the same package */
        snprintf(uri, sizeof(uri), "../d%d/f%d.dart", j % 7, j);
        ok = ok && ip_ask(u, CBM_LANG_DART, rels[i], uri, got, sizeof(got)) ==
                       CBM_INCLUDE_PATH_FILE &&
             strcmp(got, rels[j]) == 0;
    }
    *steps = ip_count_since(before);
    cbm_include_universe_free(u);
    free(files);
    free(rels);
    free(disk);
    return ok;
}

/* The rule's counted work, building the universe and answering every
 * import, at 1x, 4x, 16x files and imports: at most 4.5 times per 4 times (a
 * scan of the pubspecs or files per import, or a resolution that grows with
 * the packages, grows 16 times). */
TEST(include_path_dart_universe_grows_linearly) {
    char *made = th_mktempdir("cbm_ip_dgrow");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    uint64_t s1, s4, s16;
    ASSERT_TRUE(ip_dart_work(tmp, 50, &s1));
    ASSERT_TRUE(ip_dart_work(tmp, 200, &s4));
    ASSERT_TRUE(ip_dart_work(tmp, 800, &s16));
    ASSERT_TRUE(s4 * 2 <= s1 * 9 && s16 * 2 <= s4 * 9);
    ASSERT_GT(s16, s4);
    th_cleanup(tmp);
    PASS();
}

/* The reader takes what dart takes, and nothing it cannot read whole: a
 * blank before a key's colon names the key (pub reads
 * `dependency_overrides :` as the section and `core :` as core); a flow map, a flow map on its own line, an alias, a merge
 * key or a tab in the indent make that pubspec's resolution undecided (pub
 * takes the first three; the rule does not read them), its own package's URIs included. */
TEST(include_path_dart_reader_takes_what_dart_takes) {
    char *made = th_mktempdir("cbm_ip_dn1");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const struct {
        const char *pubspec;
        cbm_include_path_verdict_t core; /* package:core/core.dart */
        const char *file;
        cbm_include_path_verdict_t self; /* package:app/x.dart */
    } cases[] = {
        {"name: app\ndependencies:\n  core:\n    path: packages/core\ndependency_overrides :\n"
         "  core:\n    path: forks/core\n",
         CBM_INCLUDE_PATH_FILE, "forks/core/lib/core.dart", CBM_INCLUDE_PATH_FILE},
        {"name: app\ndependencies:\n  core :\n    path: packages/core\n", CBM_INCLUDE_PATH_FILE,
         "packages/core/lib/core.dart", CBM_INCLUDE_PATH_FILE},
        {"name: app\ndependencies:\n  core: {path: packages/core}\n", CBM_INCLUDE_PATH_NONE, "",
         CBM_INCLUDE_PATH_NONE},
        {"name: app\ndependencies:\n  core:\n    {path: packages/core}\n", CBM_INCLUDE_PATH_NONE, "",
         CBM_INCLUDE_PATH_NONE},
        {"name: app\ndependencies:\n  core: &c\n    path: forks/core\ndependency_overrides:\n"
         "  core: *c\n",
         CBM_INCLUDE_PATH_NONE, "", CBM_INCLUDE_PATH_NONE},
        {"name: app\ndependencies:\n  <<: *base\n  core:\n    path: packages/core\n",
         CBM_INCLUDE_PATH_NONE, "", CBM_INCLUDE_PATH_NONE},
        {"name: app\ndependencies:\n  core:\n\t  path: packages/core\n", CBM_INCLUDE_PATH_NONE, "",
         CBM_INCLUDE_PATH_NONE},
        {"name: app\nworkspace:\n  - pkgs/*\n", CBM_INCLUDE_PATH_NONE, "", CBM_INCLUDE_PATH_NONE},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *files[] = {"pubspec.yaml", cases[i].pubspec,
                               "lib/app.dart", "",
                               "lib/x.dart", "",
                               "packages/core/pubspec.yaml", "name: core\n",
                               "packages/core/lib/core.dart", "",
                               "forks/core/pubspec.yaml", "name: core\n",
                               "forks/core/lib/core.dart", "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/c%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_gbuf_t *g = NULL;
        char got[1024];
        IP_DVERDICT("lib/app.dart", "package:core/core.dart", cases[i].core);
        if (cases[i].core == CBM_INCLUDE_PATH_FILE) {
            ASSERT_STR_EQ(got, cases[i].file);
        }
        IP_DVERDICT("lib/app.dart", "package:app/x.dart", cases[i].self);
        cbm_include_universe_free(u);
    }
    th_cleanup(tmp);
    PASS();
}

/* Overrides and sources, as dart decides them:
 * - a pubspec_overrides.yaml without a `dependency_overrides:` key (a comment,
 *   an empty file) keeps the pubspec's overrides; one with another key is
 *   refused by pub (undecided);
 * - an override enters the resolution when nothing depends on it;
 * - git, a hosted URL or the SDK with an indexed pubspec of that name is
 *   undecided, as a version constraint is; with none, no file. */
TEST(include_path_dart_overrides_and_sources) {
    char *made = th_mktempdir("cbm_ip_dn4");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const struct {
        const char *ovfile;
        cbm_include_path_verdict_t want;
    } ovs[] = {
        {"# nothing here\n", CBM_INCLUDE_PATH_FILE},
        {"", CBM_INCLUDE_PATH_FILE},
        {"foo: 1\n", CBM_INCLUDE_PATH_NONE},
    };
    for (size_t i = 0; i < sizeof(ovs) / sizeof(ovs[0]); i++) {
        const char *files[] = {"pubspec.yaml",
                               "name: app\ndependencies:\n  core: ^1.0.0\n"
                               "dependency_overrides:\n  core:\n    path: core\n",
                               "pubspec_overrides.yaml", ovs[i].ovfile,
                               "lib/app.dart", "",
                               "core/pubspec.yaml", "name: core\n",
                               "core/lib/core.dart", "",
                               /* a second package named core: the version entry
                                * alone is undecided (in-repo rule), so only the
                                * override the file leaves in place answers */
                               "core2/pubspec.yaml", "name: core\n",
                               "core2/lib/core.dart", "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/o%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_gbuf_t *g = NULL;
        char got[1024];
        IP_DVERDICT("lib/app.dart", "package:core/core.dart", ovs[i].want);
        cbm_include_universe_free(u);
    }
    static const char *const unused[] = {
        "pubspec.yaml", "name: app\ndependency_overrides:\n  core:\n    path: core\n",
        "lib/app.dart", "",
        "core/pubspec.yaml", "name: core\n",
        "core/lib/core.dart", "",
        NULL};
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/unused", tmp);
    cbm_include_universe_t *u = ip_dart_universe(dir, unused, NULL);
    ASSERT_NOT_NULL(u);
    cbm_gbuf_t *g = NULL;
    char got[1024];
    IP_DFILE("lib/app.dart", "package:core/core.dart", "core/lib/core.dart");
    cbm_include_universe_free(u);
    static const char *const sources[] = {
        "pubspec.yaml",
        "name: app\ndependencies:\n  gitp:\n    git: https://example.com/gitp.git\n"
        "  gitq:\n    git:\n      url: https://example.com/gitq.git\n      ref: main\n"
        "  hostp:\n    hosted: https://pub.example.com\n    version: ^1.0.0\n"
        "  flutter:\n    sdk: flutter\n",
        "lib/app.dart", "",
        "gitp/pubspec.yaml", "name: gitp\n",
        "gitp/lib/g.dart", "",
        "flutter/pubspec.yaml", "name: flutter\n",
        "flutter/lib/material.dart", "",
        NULL};
    snprintf(dir, sizeof(dir), "%s/sources", tmp);
    u = ip_dart_universe(dir, sources, NULL);
    ASSERT_NOT_NULL(u);
    IP_DVERDICT("lib/app.dart", "package:gitp/g.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT("lib/app.dart", "package:flutter/material.dart", CBM_INCLUDE_PATH_NONE);
    IP_DVERDICT("lib/app.dart", "package:gitq/q.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DVERDICT("lib/app.dart", "package:hostp/h.dart", CBM_INCLUDE_PATH_NO_FILE);
    IP_DCLASS("lib/app.dart", "package:gitp/g.dart", CBM_INCLUDE_DART_EXTERNAL);
    cbm_include_universe_free(u);
    th_cleanup(tmp);
    PASS();
}

/* Counted work, building and answering, of a chain of n packages: package k
 * lists package k+1 by path and its one file imports package k+1. */
static bool ip_chain_work(const char *root, int n, uint64_t *steps) {
    cbm_file_info_t *files = calloc((size_t)(2 * n), sizeof(*files));
    char (*rels)[64] = calloc((size_t)(2 * n), sizeof(*rels));
    char (*disk)[512] = calloc((size_t)n, sizeof(*disk));
    bool ok = files && rels && disk;
    for (int k = 0; ok && k < n; k++) {
        char body[160];
        snprintf(rels[k], 64, "pk%d/pubspec.yaml", k);
        if (k + 1 < n) {
            snprintf(body, sizeof(body), "name: pk%d\ndependencies:\n  pk%d:\n    path: ../pk%d\n", k,
                     k + 1, k + 1);
        } else {
            snprintf(body, sizeof(body), "name: pk%d\n", k);
        }
        snprintf(disk[k], 512, "%s/%d/%s", root, n, rels[k]);
        ok = th_write_file(disk[k], body) == 0;
        files[k].rel_path = rels[k];
        files[k].path = disk[k];
        snprintf(rels[n + k], 64, "pk%d/lib/f.dart", k);
        files[n + k].rel_path = rels[n + k];
    }
    uint64_t before = ip_count_start();
    cbm_include_universe_t *u = ok ? cbm_include_universe_new(files, 2 * n) : NULL;
    ok = u != NULL;
    char got[1024];
    for (int k = 0; ok && k + 1 < n; k++) {
        char uri[64];
        char want[64];
        snprintf(uri, sizeof(uri), "package:pk%d/f.dart", k + 1);
        snprintf(want, sizeof(want), "pk%d/lib/f.dart", k + 1);
        ok = ip_ask(u, CBM_LANG_DART, rels[n + k], uri, got, sizeof(got)) == CBM_INCLUDE_PATH_FILE &&
             strcmp(got, want) == 0;
    }
    *steps = ip_count_since(before);
    cbm_include_universe_free(u);
    free(files);
    free(rels);
    free(disk);
    return ok;
}

/* A stated limit, pinned: a chain of path dependencies where every package
 * is a root importing only its neighbour. Each root walks its closure once,
 * completely (pub takes one source per name for the whole closure: an answer
 * is right only when the walk found no second source deeper), so the chain
 * costs the sum of its roots' closures, n^2/2, 16 times the work per 4 times
 * the input (the many-roots shape,
 * include_path_dart_roots_cost_roots_times_subgraph). Not capped. The counts
 * are pinned from above at 1,668 / 25,443 / 401,793 steps for 25 / 100 / 400
 * packages: more work fails here (every root's closure walked when the
 * universe is built does); a rule that does less moves the pin and the
 * statement. */
TEST(include_path_dart_chain_square_limit_is_pinned) {
    char *made = th_mktempdir("cbm_ip_dchain");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    uint64_t s1, s4, s16;
    ASSERT_TRUE(ip_chain_work(tmp, 25, &s1));
    ASSERT_TRUE(ip_chain_work(tmp, 100, &s4));
    ASSERT_TRUE(ip_chain_work(tmp, 400, &s16));
    fprintf(stderr, "  chain steps: 25 -> %llu, 100 -> %llu, 400 -> %llu\n", (unsigned long long)s1,
            (unsigned long long)s4, (unsigned long long)s16);
    /* the square, as stated */
    ASSERT_TRUE(s4 >= s1 * 10 && s4 <= s1 * 18 && s16 >= s4 * 10 && s16 <= s4 * 18);
    /* and no more than that */
    ASSERT_TRUE(s1 <= 1668 && s4 <= 25443 && s16 <= 401793);
    th_cleanup(tmp);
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

/* Three pubspecs dart reads and the reader does not (a flow map, a flow
 * map on its own line, an alias): their resolution stays undecided, so
 * `import 'package:core/core.dart'` from bin/main.dart draws no edge. dart
 * 3.14.1 reads packages/core/lib/core.dart (the two flow maps) and
 * forks/core/lib/core.dart (the alias). Main's name
 * strategies drew an edge to that file's function `core`, by name;
 * cbm_include_path_accepts takes no target that is not at the named path. A
 * limit of the reader (these forms are not read), pinned on both routes. */
TEST(include_path_dart_unread_pubspec_draws_no_edge) {
    static const char *const cases[][2] = {
        {"packages/core", "name: app\ndependencies:\n  core: {path: packages/core}\n"},
        {"packages/core", "name: app\ndependencies:\n  core:\n    {path: packages/core}\n"},
        {"forks/core", "name: app\ndependencies:\n  core: &c\n    path: forks/core\n"
                       "dependency_overrides:\n  core: *c\n"},
    };
    char *made = th_mktempdir("cbm_ip_dn1e");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char got[128];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        for (int c = 0; c < 3; c++) {
            char repo[512];
            char path[700];
            snprintf(repo, sizeof(repo), "%s/%s%d", tmp, par ? "par" : "seq", c);
            const char *files[][2] = {
                {"pubspec.yaml", cases[c][1]},
                {"bin/main.dart", "import 'package:core/core.dart';\nvoid main() { print(core()); }\n"},
                {"pubspec.yaml", "name: core\n"},
                {"lib/core.dart", "String core() => 'core';\n"},
            };
            for (int i = 0; i < 4; i++) {
                if (i < 2) {
                    snprintf(path, sizeof(path), "%s/%s", repo, files[i][0]);
                } else {
                    snprintf(path, sizeof(path), "%s/%s/%s", repo, cases[c][0], files[i][0]);
                }
                ASSERT_EQ(th_write_file(path, files[i][1]), 0);
            }
            for (int i = 0; i < 60; i++) {
                snprintf(path, sizeof(path), "%s/fill/f%02d.go", repo, i);
                char body[64];
                snprintf(body, sizeof(body), "package fill\n\nfunc F%02d() {}\n", i);
                ASSERT_EQ(th_write_file(path, body), 0);
            }
            char db[600];
            snprintf(db, sizeof(db), "%s/%s%d.db", tmp, par ? "par" : "seq", c);
            ip_route_env(par != 0, false);
            cbm_pipeline_worker_count_test_reset();
            int rc = ip_run(repo, db);
            int workers = cbm_pipeline_worker_count_test_last();
            ip_route_env(par != 0, true);
            ASSERT_EQ(rc, 0);
            ASSERT_TRUE(par ? workers > 1 : workers == 1);
            used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d", used ? " " : "",
                                     ip_targets(db, "bin/main.dart", NULL, NULL));
        }
    }
    /* sequential flow map, flow map next line, alias; then parallel */
    ASSERT_STR_EQ(got, "0 0 0 0 0 0");
    th_cleanup(tmp);
    PASS();
}

/* ── Dart: the reader's whitelist, one source per closure ────────────────── */

#define IP_W_HEAD "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo:\n    path: foo_a\n"
#define IP_W_OVR "  foo:\n    path: foo_b\n"

/* Pubspec spellings, each run through `dart pub get` and `dart run` of the
 * Dart SDK 3.14.1 (the expectation is the SDK's answer for each): the root
 * package depends on foo by path foo_a and overrides it to foo_b with the
 * spelling under test. */
static const struct {
    const char *name;
    const char *pubspec;
    char want; /* 'b': foo_b/lib/x.dart (dart reads it, and the reader exactly); '-': undecided */
} ip_w_cases[] = {
    {"plain", IP_W_HEAD "dependency_overrides:\n" IP_W_OVR, 'b'},
    {"crlf",
     "name: app\r\nenvironment:\r\n  sdk: ^3.6.0\r\ndependencies:\r\n  foo:\r\n    path: foo_a\r\n"
     "dependency_overrides:\r\n  foo:\r\n    path: foo_b\r\n",
     'b'},
    {"dquoted", IP_W_HEAD "\"dependency_overrides\":\n" IP_W_OVR, 'b'},
    {"squoted", IP_W_HEAD "'dependency_overrides':\n" IP_W_OVR, 'b'},
    {"qentry", IP_W_HEAD "dependency_overrides:\n  \"foo\":\n    path: foo_b\n", 'b'},
    {"qsub", IP_W_HEAD "dependency_overrides:\n  foo:\n    \"path\": foo_b\n", 'b'},
    {"anchor", IP_W_HEAD "&o dependency_overrides:\n" IP_W_OVR, '-'},
    {"tag", IP_W_HEAD "!!str dependency_overrides:\n" IP_W_OVR, '-'},
    {"escape", IP_W_HEAD "\"dependency\\x5Foverrides\":\n" IP_W_OVR, '-'},
    {"uescape", IP_W_HEAD "\"dependency\\u005Foverrides\":\n" IP_W_OVR, '-'},
    {"question", IP_W_HEAD "? dependency_overrides\n:\n" IP_W_OVR, '-'},
    {"merge", IP_W_HEAD "extra: &ov\n  dependency_overrides:\n    foo:\n      path: foo_b\n<<: *ov\n",
     '-'},
    {"bom_first", "\xEF\xBB\xBF" "dependency_overrides:\n" IP_W_OVR IP_W_HEAD, '-'},
    {"bom_name", "\xEF\xBB\xBF" IP_W_HEAD "dependency_overrides:\n" IP_W_OVR, '-'},
    {"crlf_anchor",
     "name: app\r\nenvironment:\r\n  sdk: ^3.6.0\r\ndependencies:\r\n  foo:\r\n    path: foo_a\r\n"
     "&o dependency_overrides:\r\n  foo:\r\n    path: foo_b\r\n",
     '-'},
    {"cr_comment",
     "name: app # x\rdependency_overrides:\r  foo:\r    path: foo_b\nenvironment:\n  sdk: ^3.6.0\n"
     "dependencies:\n  foo:\n    path: foo_a\n",
     '-'},
    {"lone_cr",
     "name: app\renvironment:\r  sdk: ^3.6.0\rdependencies:\r  foo:\r    path: foo_a\r"
     "dependency_overrides:\r  foo:\r    path: foo_b\r",
     '-'},
    {"doc_end", IP_W_HEAD "dependency_overrides:\n" IP_W_OVR "...\n", '-'},
    {"hyphen", IP_W_HEAD "dependency_overrides:\n" IP_W_OVR "x-extra: 1\n", 'b'},
    {"rootdup", IP_W_HEAD "dependency_overrides:\n" IP_W_OVR "extra: 1\nextra: 2\n", '-'},
    {"dupentry", IP_W_HEAD "  foo:\n    path: foo_a\n", '-'},
    {"scalarpath", "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo: ^1.0.0\n    path: foo_a\n",
     '-'},
    {"subdup", "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo:\n    path: foo_a\n"
               "    version: ^1.0.0\n    version: ^1.0.0\n",
     '-'},
};

/* One letter per verdict of package:foo/x.dart from lib/main.dart: 'a' or 'b'
 * the file of foo_a or foo_b, '-' undecided, 'x' no file, '?' anything else. */
static char ip_w_letter(cbm_include_path_verdict_t v, const char *got) {
    if (v == CBM_INCLUDE_PATH_FILE) {
        return strcmp(got, "foo_a/lib/x.dart") == 0   ? 'a'
               : strcmp(got, "foo_b/lib/x.dart") == 0 ? 'b'
                                                      : '?';
    }
    return v == CBM_INCLUDE_PATH_NONE ? '-' : v == CBM_INCLUDE_PATH_NO_FILE ? 'x' : '?';
}

/* The reader is a whitelist (ip_yaml_read). What dart reads and
 * the reader reads exactly (plain keys, CRLF, a quoted key without an escape
 * at the root, as an entry, as an entry's key) places foo at foo_b. Every
 * other spelling dart reads as the override (an anchor, a tag, an escaped key,
 * an explicit key, a byte-order mark, a CR alone, a document end, an unknown
 * key with a hyphen) or refuses (an entry twice, a scalar entry with a deeper
 * line, a key twice: "Duplicate mapping key", "Mapping values are not allowed
 * here") leaves the resolution undecided: never foo_a, which the old reader named
 * for every skipped override (a wrong edge where main draws none). dart does
 * not apply a root merge key (it takes foo_a); undecided here too. */
TEST(include_path_dart_reader_whitelist) {
    char *made = th_mktempdir("cbm_ip_dwl");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char line[640];
    char want[640];
    size_t used = 0;
    size_t wused = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(ip_w_cases) / sizeof(ip_w_cases[0]); i++) {
        const char *files[] = {"pubspec.yaml",      ip_w_cases[i].pubspec,
                               "foo_a/pubspec.yaml", "name: foo\n",
                               "foo_a/lib/x.dart",   "",
                               "foo_b/pubspec.yaml", "name: foo\n",
                               "foo_b/lib/x.dart",   "",
                               "lib/main.dart",      "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/c%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        char c = ip_w_letter(ip_dask(u, g, "lib/main.dart", "package:foo/x.dart", got, sizeof(got)), got);
        cbm_include_universe_free(u);
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%c", used ? " " : "",
                                 ip_w_cases[i].name, c);
        wused += (size_t)snprintf(want + wused, sizeof(want) - wused, "%s%s:%c", wused ? " " : "",
                                  ip_w_cases[i].name, ip_w_cases[i].want);
    }
    ASSERT_STR_EQ(line, want);
    th_cleanup(tmp);
    PASS();
}

/* The resolution key of a workspace member written with a tag
 * (`!!str resolution: workspace`; dart: a member, foo from the root's
 * override foo_b) leaves the member undecided; the plain key places it. */
TEST(include_path_dart_reader_whitelist_workspace) {
    char *made = th_mktempdir("cbm_ip_dwlw");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const res[] = {"!!str resolution: workspace\n", "resolution: workspace\n"};
    static const cbm_include_path_verdict_t want[] = {CBM_INCLUDE_PATH_NONE, CBM_INCLUDE_PATH_FILE};
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (int i = 0; i < 2; i++) {
        char app[256];
        snprintf(app, sizeof(app), "name: app\nenvironment:\n  sdk: ^3.6.0\n%sdependencies:\n  foo:\n"
                 "    path: ../foo_a\n", res[i]);
        const char *files[] = {"pubspec.yaml",
                               "name: ws\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - app\n"
                               "dependency_overrides:\n" IP_W_OVR,
                               "app/pubspec.yaml",   app,
                               "foo_a/pubspec.yaml", "name: foo\n",
                               "foo_a/lib/x.dart",   "",
                               "foo_b/pubspec.yaml", "name: foo\n",
                               "foo_b/lib/x.dart",   "",
                               "app/lib/main.dart",  "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/w%d", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        IP_DVERDICT("app/lib/main.dart", "package:foo/x.dart", want[i]);
        if (want[i] == CBM_INCLUDE_PATH_FILE) {
            ASSERT_STR_EQ(got, "foo_b/lib/x.dart");
        }
        cbm_include_universe_free(u);
    }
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

/* The Dart row keeps `.dart` files and pubspecs in the listing. A Make or
 * Protobuf candidate is gated by the names those rows keep (main's set), not
 * by every row's: a Makefile's `include tool.dart` or `-include pubspec.yaml`
 * stays undecided by the rule, so main's strategies and the filter take it,
 * while an `include api.proto` (the Protobuf row's name) stays the rule's
 * answer. Then the IMPORTS edges of two repositories that differ by one Dart
 * file. */
TEST(include_path_make_route_ignores_dart_names) {
    char *made = th_mktempdir("cbm_ip_mkd");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const tree[] = {
        "Makefile",     "include tool.dart\n-include pubspec.yaml\ninclude api.proto\n\nall:\n\t@echo $(X)\n",
        "sub/Makefile", "include tool.dart\n\nall:\n\t@echo $(X)\n",
        "tool.dart",    "X := 1\n",
        "pubspec.yaml", "name: p1\n",
        "api.proto",    "syntax = \"proto3\";\n",
        NULL};
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/u", tmp);
    cbm_include_universe_t *u = ip_dart_universe(dir, tree, NULL);
    ASSERT_NOT_NULL(u);
    static const char *const asks[][2] = {{"Makefile", "tool.dart"},
                                          {"Makefile", "pubspec.yaml"},
                                          {"sub/Makefile", "tool.dart"},
                                          {"Makefile", "api.proto"}};
    char got[1024];
    char line[64];
    size_t used = 0;
    for (size_t i = 0; i < sizeof(asks) / sizeof(asks[0]); i++) {
        char a = ip_verdict_letter(
            ip_ask(u, CBM_LANG_MAKEFILE, asks[i][0], asks[i][1], got, sizeof(got)));
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%c", used ? " " : "", a);
    }
    cbm_include_universe_free(u);
    /* tool.dart, pubspec.yaml, sub/'s tool.dart: undecided; api.proto: its file */
    ASSERT_STR_EQ(line, "- - - f");

    char *listing[2] = {NULL, NULL};
    for (int c = 0; c < 2; c++) {
        char repo[512];
        char db[600];
        char path[700];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, c ? "dart" : "plain");
        snprintf(db, sizeof(db), "%s/%s.db", tmp, c ? "dart" : "plain");
        for (int i = 0; tree[2 * i]; i++) {
            snprintf(path, sizeof(path), "%s/%s", repo, tree[2 * i]);
            ASSERT_EQ(th_write_file(path, tree[2 * i + 1]), 0);
        }
        if (c) {
            snprintf(path, sizeof(path), "%s/bin/main.dart", repo);
            ASSERT_EQ(th_write_file(path, "void main() {}\n"), 0);
        }
        ASSERT_EQ(ip_run(repo, db), 0);
        listing[c] = ip_listing(db);
        ASSERT_NOT_NULL(listing[c]);
    }
    /* the same IMPORTS rows, and the Protobuf partner among them. This holds
     * before the fix as after it (main's strategies reach the same files): the
     * edges guard the run, the verdicts above decide the route */
    ASSERT_STR_EQ(listing[1], listing[0]);
    ASSERT_TRUE(strstr(listing[0], "Makefile|api.proto|") != NULL);
    free(listing[0]);
    free(listing[1]);
    th_cleanup(tmp);
    PASS();
}

/* Writes a repository: the files (path, content pairs) and 60 Go files (more
 * than the parallel route's floor) under `repo`, then indexes it into `db` on
 * the route asked. 0, or -1 when a file cannot be written; *workers: the
 * worker count the run took. */
static int ip_index_repo(const char *repo, const char *const *files, const char *db, bool parallel,
                         int *workers) {
    char path[700];
    for (int i = 0; files[2 * i]; i++) {
        snprintf(path, sizeof(path), "%s/%s", repo, files[2 * i]);
        if (th_write_file(path, files[2 * i + 1]) != 0) {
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
    ip_route_env(parallel, false);
    cbm_pipeline_worker_count_test_reset();
    int rc = ip_run(repo, db);
    *workers = cbm_pipeline_worker_count_test_last();
    ip_route_env(parallel, true);
    return rc;
}

/* These shapes on a real index, both routes: an anchor, an escaped
 * key, a tag, a byte-order mark, the workspace key with a tag, an entry
 * twice, a scalar entry with a deeper line. Each draws no edge (before: an
 * edge to foo_a on both routes, main none); the plain spelling draws the one
 * edge to foo_b's Module node. */
TEST(include_path_dart_whitelist_draws_nothing) {
    static const char *const shapes[] = {"anchor", "escape", "tag", "bom_first", "dupentry", "scalarpath"};
    char *made = th_mktempdir("cbm_ip_dwln");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char got[256];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        for (size_t s = 0; s < sizeof(shapes) / sizeof(shapes[0]) + 2; s++) {
            const char *pubspec = NULL;
            const char *importer = "lib/main.dart";
            for (size_t i = 0; s < sizeof(shapes) / sizeof(shapes[0]) &&
                               i < sizeof(ip_w_cases) / sizeof(ip_w_cases[0]);
                 i++) {
                pubspec = strcmp(ip_w_cases[i].name, shapes[s]) == 0 ? ip_w_cases[i].pubspec : pubspec;
            }
            bool restag = s == sizeof(shapes) / sizeof(shapes[0]);
            bool plain = s == sizeof(shapes) / sizeof(shapes[0]) + 1;
            if (plain) {
                pubspec = ip_w_cases[0].pubspec;
            }
            const char *files_root[] = {"pubspec.yaml",      pubspec,
                                        "foo_a/pubspec.yaml", "name: foo\n",
                                        "foo_a/lib/x.dart",   "String x() => 'a';\n",
                                        "foo_b/pubspec.yaml", "name: foo\n",
                                        "foo_b/lib/x.dart",   "String x() => 'b';\n",
                                        "lib/main.dart",
                                        "import 'package:foo/x.dart';\nvoid main() { print(x()); }\n",
                                        NULL};
            const char *files_ws[] = {
                "pubspec.yaml",
                "name: ws\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - app\ndependency_overrides:\n" IP_W_OVR,
                "app/pubspec.yaml",
                "name: app\nenvironment:\n  sdk: ^3.6.0\n!!str resolution: workspace\ndependencies:\n"
                "  foo:\n    path: ../foo_a\n",
                "foo_a/pubspec.yaml", "name: foo\n",
                "foo_a/lib/x.dart", "String x() => 'a';\n",
                "foo_b/pubspec.yaml", "name: foo\n",
                "foo_b/lib/x.dart", "String x() => 'b';\n",
                "app/lib/main.dart", "import 'package:foo/x.dart';\nvoid main() { print(x()); }\n",
                NULL};
            if (restag) {
                importer = "app/lib/main.dart";
            }
            char repo[512];
            char db[600];
            snprintf(repo, sizeof(repo), "%s/%s%zu", tmp, par ? "par" : "seq", s);
            snprintf(db, sizeof(db), "%s/%s%zu.db", tmp, par ? "par" : "seq", s);
            int workers = 0;
            ASSERT_EQ(ip_index_repo(repo, restag ? files_ws : files_root, db, par != 0, &workers), 0);
            ASSERT_TRUE(par ? workers > 1 : workers == 1);
            int n = plain ? ip_targets(db, importer, "foo_b/lib/x.dart", "Module")
                          : ip_targets(db, importer, NULL, NULL);
            used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d", used ? " " : "", n);
        }
    }
    /* anchor escape tag bom_first dupentry scalarpath restag, then plain (one
     * Module edge to foo_b): sequential, then parallel */
    ASSERT_STR_EQ(got, "0 0 0 0 0 0 0 1 0 0 0 0 0 0 0 1");
    th_cleanup(tmp);
    PASS();
}

/* Counted work of the "names" shape: one root package with p path
 * dependencies, f files under its lib/ each importing k distinct package
 * names no package lists. */
static bool ip_names_work(const char *root, int p, int f, int k, uint64_t *steps) {
    int n = 1 + p + f;
    cbm_file_info_t *files = calloc((size_t)n, sizeof(*files));
    char (*rels)[64] = calloc((size_t)n, sizeof(*rels));
    char (*disk)[512] = calloc((size_t)(1 + p), sizeof(*disk));
    size_t cap = (size_t)p * 48 + 64;
    char *app = malloc(cap);
    bool ok = files && rels && disk && app;
    size_t used = ok ? (size_t)snprintf(app, cap, "name: app\ndependencies:\n") : 0;
    for (int i = 0; ok && i < p; i++) {
        used += (size_t)snprintf(app + used, cap - used, "  pk%d:\n    path: pk%d\n", i, i);
    }
    snprintf(rels[0], 64, "pubspec.yaml");
    snprintf(disk[0], 512, "%s/names%d/pubspec.yaml", root, p);
    ok = ok && th_write_file(disk[0], app) == 0;
    files[0].rel_path = rels[0];
    files[0].path = disk[0];
    for (int i = 0; ok && i < p; i++) {
        char body[64];
        snprintf(body, sizeof(body), "name: pk%d\n", i);
        snprintf(rels[1 + i], 64, "pk%d/pubspec.yaml", i);
        snprintf(disk[1 + i], 512, "%s/names%d/%s", root, p, rels[1 + i]);
        ok = th_write_file(disk[1 + i], body) == 0;
        files[1 + i].rel_path = rels[1 + i];
        files[1 + i].path = disk[1 + i];
    }
    for (int i = 0; ok && i < f; i++) {
        snprintf(rels[1 + p + i], 64, "lib/f%d.dart", i);
        files[1 + p + i].rel_path = rels[1 + p + i];
    }
    uint64_t before = ip_count_start();
    cbm_include_universe_t *u = ok ? cbm_include_universe_new(files, n) : NULL;
    ok = u != NULL;
    char got[1024];
    for (int i = 0; ok && i < f; i++) {
        for (int j = 0; ok && j < k; j++) {
            char uri[64];
            snprintf(uri, sizeof(uri), "package:absent%d/x.dart", i * k + j);
            ok = ip_ask(u, CBM_LANG_DART, rels[1 + p + i], uri, got, sizeof(got)) ==
                 CBM_INCLUDE_PATH_NO_FILE;
        }
    }
    *steps = ip_count_since(before);
    cbm_include_universe_free(u);
    free(files);
    free(rels);
    free(disk);
    free(app);
    return ok;
}

/* Counted work of the "chain" shape: the root depends by path on
 * pk0, pk<i> on pk<i+1>, and the root's one file imports every package of the
 * chain. */
static bool ip_chain_all_work(const char *root, int n, uint64_t *steps) {
    cbm_file_info_t *files = calloc((size_t)(n + 2), sizeof(*files));
    char (*rels)[64] = calloc((size_t)(n + 2), sizeof(*rels));
    char (*disk)[512] = calloc((size_t)(n + 1), sizeof(*disk));
    bool ok = files && rels && disk;
    for (int i = 0; ok && i <= n; i++) {
        char body[160];
        if (i == 0) {
            snprintf(rels[0], 64, "pubspec.yaml");
            snprintf(body, sizeof(body), "name: app\ndependencies:\n  pk0:\n    path: pk0\n");
        } else if (i < n) {
            snprintf(rels[i], 64, "pk%d/pubspec.yaml", i - 1);
            snprintf(body, sizeof(body), "name: pk%d\ndependencies:\n  pk%d:\n    path: ../pk%d\n", i - 1,
                     i, i);
        } else {
            snprintf(rels[i], 64, "pk%d/pubspec.yaml", i - 1);
            snprintf(body, sizeof(body), "name: pk%d\n", i - 1);
        }
        snprintf(disk[i], 512, "%s/chain%d/%s", root, n, rels[i]);
        ok = th_write_file(disk[i], body) == 0;
        files[i].rel_path = rels[i];
        files[i].path = disk[i];
    }
    snprintf(rels[n + 1], 64, "lib/main.dart");
    files[n + 1].rel_path = rels[n + 1];
    uint64_t before = ip_count_start();
    cbm_include_universe_t *u = ok ? cbm_include_universe_new(files, n + 2) : NULL;
    ok = u != NULL;
    char got[1024];
    for (int i = 0; ok && i < n; i++) {
        char uri[64];
        snprintf(uri, sizeof(uri), "package:pk%d/f.dart", i);
        ok = ip_ask(u, CBM_LANG_DART, "lib/main.dart", uri, got, sizeof(got)) ==
             CBM_INCLUDE_PATH_NO_FILE;
    }
    *steps = ip_count_since(before);
    cbm_include_universe_free(u);
    free(files);
    free(rels);
    free(disk);
    return ok;
}

/* One walk per root builds its name table, and every question
 * of that root is one lookup. The "names" shape (one root, many
 * distinct absent names) and "chain" shape (a root importing every package
 * of a long chain), at 1x, 4x, 16x: at most 4.5 times the work per 4 times
 * (a walk per name walked the root's closure again: names x closure, and
 * the chain n^2/2). */
TEST(include_path_dart_names_and_chain_grow_linearly) {
    char *made = th_mktempdir("cbm_ip_dnames");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    uint64_t n1, n4, n16, c1, c4, c16;
    /* each run's probes: puts (the root's names) plus lookups (the questions) */
    uint64_t pr[6];
    ASSERT_TRUE(ip_names_work(tmp, 10, 10, 4, &n1));
    pr[0] = ip_probes_last;
    ASSERT_TRUE(ip_names_work(tmp, 40, 40, 4, &n4));
    pr[1] = ip_probes_last;
    ASSERT_TRUE(ip_names_work(tmp, 160, 160, 4, &n16));
    pr[2] = ip_probes_last;
    ASSERT_TRUE(ip_chain_all_work(tmp, 25, &c1));
    pr[3] = ip_probes_last;
    ASSERT_TRUE(ip_chain_all_work(tmp, 100, &c4));
    pr[4] = ip_probes_last;
    ASSERT_TRUE(ip_chain_all_work(tmp, 400, &c16));
    pr[5] = ip_probes_last;
    static const int ops[6] = {11 + 40, 41 + 160, 161 + 640, 26 + 25, 101 + 100, 401 + 400};
    fprintf(stderr, "  names probes: %llu, %llu, %llu; chain: %llu, %llu, %llu\n",
            (unsigned long long)pr[0], (unsigned long long)pr[1], (unsigned long long)pr[2],
            (unsigned long long)pr[3], (unsigned long long)pr[4], (unsigned long long)pr[5]);
    for (int i = 0; i < 6; i++) {
        ASSERT_TRUE(pr[i] <= (uint64_t)ops[i] * IP_PROBES_PER_OP);
    }
    fprintf(stderr, "  names steps: 10 -> %llu, 40 -> %llu, 160 -> %llu; chain: 25 -> %llu, 100 -> %llu, "
            "400 -> %llu\n", (unsigned long long)n1, (unsigned long long)n4, (unsigned long long)n16,
            (unsigned long long)c1, (unsigned long long)c4, (unsigned long long)c16);
    ASSERT_TRUE(n4 * 2 <= n1 * 9 && n16 * 2 <= n4 * 9);
    ASSERT_TRUE(c4 * 2 <= c1 * 9 && c16 * 2 <= c4 * 9);
    th_cleanup(tmp);
    PASS();
}

/* Counted work of the "roots" shape: r root packages, each
 * depending by path on one hub with h path dependencies; each root's one file
 * imports one name no package lists. */
static bool ip_roots_work(const char *root, int r, int h, uint64_t *steps) {
    int n = 2 * r + 1 + h;
    cbm_file_info_t *files = calloc((size_t)n, sizeof(*files));
    char (*rels)[64] = calloc((size_t)n, sizeof(*rels));
    char (*disk)[512] = calloc((size_t)n, sizeof(*disk));
    size_t cap = (size_t)h * 48 + 64;
    char *hub = malloc(cap);
    bool ok = files && rels && disk && hub;
    size_t used = ok ? (size_t)snprintf(hub, cap, "name: hub\ndependencies:\n") : 0;
    for (int i = 0; ok && i < h; i++) {
        used += (size_t)snprintf(hub + used, cap - used, "  h%d:\n    path: ../h%d\n", i, i);
    }
    int m = 0;
    for (int i = 0; ok && i < r; i++, m++) {
        char body[96];
        snprintf(body, sizeof(body), "name: r%d\ndependencies:\n  hub:\n    path: ../hub\n", i);
        snprintf(rels[m], 64, "r%d/pubspec.yaml", i);
        snprintf(disk[m], 512, "%s/roots%d_%d/%s", root, r, h, rels[m]);
        ok = th_write_file(disk[m], body) == 0;
        files[m].rel_path = rels[m];
        files[m].path = disk[m];
    }
    snprintf(rels[m], 64, "hub/pubspec.yaml");
    snprintf(disk[m], 512, "%s/roots%d_%d/%s", root, r, h, rels[m]);
    ok = ok && th_write_file(disk[m], hub) == 0;
    files[m].rel_path = rels[m];
    files[m].path = disk[m];
    m++;
    for (int i = 0; ok && i < h; i++, m++) {
        char body[64];
        snprintf(body, sizeof(body), "name: h%d\n", i);
        snprintf(rels[m], 64, "h%d/pubspec.yaml", i);
        snprintf(disk[m], 512, "%s/roots%d_%d/%s", root, r, h, rels[m]);
        ok = th_write_file(disk[m], body) == 0;
        files[m].rel_path = rels[m];
        files[m].path = disk[m];
    }
    for (int i = 0; ok && i < r; i++, m++) {
        snprintf(rels[m], 64, "r%d/lib/main.dart", i);
        files[m].rel_path = rels[m];
    }
    uint64_t before = ip_count_start();
    cbm_include_universe_t *u = ok ? cbm_include_universe_new(files, n) : NULL;
    ok = u != NULL;
    char got[1024];
    for (int i = 0; ok && i < r; i++) {
        char rel[64];
        snprintf(rel, sizeof(rel), "r%d/lib/main.dart", i);
        ok = ip_ask(u, CBM_LANG_DART, rel, "package:absent/x.dart", got, sizeof(got)) ==
             CBM_INCLUDE_PATH_NO_FILE;
    }
    *steps = ip_count_since(before);
    cbm_include_universe_free(u);
    free(files);
    free(rels);
    free(disk);
    free(hub);
    return ok;
}

/* Stated as it is: r roots over one shared subgraph of h
 * packages cost the sum of their closures, r times h (pub itself writes one
 * package list per root). Linear in r with h fixed and in h with r fixed;
 * 16 times the work when both grow 4 times. Not capped. */
TEST(include_path_dart_roots_cost_roots_times_subgraph) {
    char *made = th_mktempdir("cbm_ip_droots");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    uint64_t w11, w41, w14, w44;
    /* each run's probes: per root its closure's names put (its own, the hub, h)
     * and one lookup */
    uint64_t pr[4];
    ASSERT_TRUE(ip_roots_work(tmp, 8, 8, &w11));
    pr[0] = ip_probes_last;
    ASSERT_TRUE(ip_roots_work(tmp, 32, 8, &w41));
    pr[1] = ip_probes_last;
    ASSERT_TRUE(ip_roots_work(tmp, 8, 32, &w14));
    pr[2] = ip_probes_last;
    ASSERT_TRUE(ip_roots_work(tmp, 32, 32, &w44));
    pr[3] = ip_probes_last;
    static const int ops[4] = {8 * 11, 32 * 11, 8 * 35, 32 * 35};
    fprintf(stderr, "  roots probes: %llu, %llu, %llu, %llu\n", (unsigned long long)pr[0],
            (unsigned long long)pr[1], (unsigned long long)pr[2], (unsigned long long)pr[3]);
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(pr[i] <= (uint64_t)ops[i] * IP_PROBES_PER_OP);
    }
    fprintf(stderr, "  roots steps: 8x8 -> %llu, 32x8 -> %llu, 8x32 -> %llu, 32x32 -> %llu\n",
            (unsigned long long)w11, (unsigned long long)w41, (unsigned long long)w14,
            (unsigned long long)w44);
    /* linear in each of r and h; their product when both grow (the input 4
     * times, the work at least 10 times) */
    ASSERT_TRUE(w41 * 2 <= w11 * 9 && w14 * 2 <= w11 * 9);
    ASSERT_TRUE(w44 >= w11 * 10 && w44 <= w11 * 18);
    th_cleanup(tmp);
    PASS();
}

/* The fallback filter for a Dart URI the rule does not decide:
 * the pubspec is not read (`dependencies: &d`), so '../../x.dart' from
 * lib/a.dart (a `..` above lib/) is undecided. It means one file, lib/x.dart
 * (dart reads lib/ as the package's space, fixtures f2_*): only a File or
 * Module node of that file is taken, never a symbol in it, never tool/x.dart
 * (the tail of the rest), and nothing for a `package:` URI. */
TEST(include_path_dart_fallback_takes_the_one_file) {
    char *made = th_mktempdir("cbm_ip_dacc");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    const char *files[] = {"pubspec.yaml", "name: app\nenvironment:\n  sdk: ^3.0.0\ndependencies: &d\n",
                           "lib/a.dart",   "",
                           "lib/x.dart",   "",
                           "tool/x.dart",  "",
                           NULL};
    cbm_pipeline_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.include_universe = ip_dart_universe(tmp, files, NULL);
    ASSERT_NOT_NULL(ctx.include_universe);
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    imp.module_path = "../../x.dart";
    cbm_gbuf_node_t n;
    memset(&n, 0, sizeof(n));
    char got[64];
    char label[16];
    char path[32];
    static const char *const labels[] = {"Module", "File", "Function", "Module", "Module"};
    static const char *const paths[] = {"lib/x.dart", "lib/x.dart", "lib/x.dart", "tool/x.dart",
                                        "lib/x.dart"};
    size_t used = 0;
    n.label = label;
    n.file_path = path;
    for (int i = 0; i < 5; i++) {
        snprintf(label, sizeof(label), "%s", labels[i]);
        snprintf(path, sizeof(path), "%s", paths[i]);
        imp.module_path = i < 4 ? "../../x.dart" : "package:app/x.dart";
        used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d", used ? " " : "",
                                 cbm_include_path_accepts(&ctx, "lib/a.dart", CBM_LANG_DART, &imp, &n));
    }
    /* Module, File of lib/x.dart; a Function there; tool/x.dart; package: */
    ASSERT_STR_EQ(got, "1 1 0 0 0");
    cbm_include_universe_free(ctx.include_universe);
    th_cleanup(tmp);
    PASS();
}

/* The same on a real index, both routes: only tool/x.dart there, and
 * lib/x.dart too. The old filter and main drew lib/a.dart to the
 * function x of tool/x.dart and of lib/x.dart; now no edge. */
TEST(include_path_dart_fallback_draws_no_symbol) {
    char *made = th_mktempdir("cbm_ip_dacc2");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char got[64];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        for (int c = 0; c < 2; c++) {
            const char *files[] = {"pubspec.yaml", "name: app\nenvironment:\n  sdk: ^3.0.0\ndependencies: &d\n",
                                   "lib/a.dart",   "import '../../x.dart';\nvoid f() {}\n",
                                   "tool/x.dart",  "void x() {}\n",
                                   c ? "lib/x.dart" : NULL, "void x() {}\n",
                                   NULL};
            char repo[512];
            char db[600];
            snprintf(repo, sizeof(repo), "%s/%s%d", tmp, par ? "par" : "seq", c);
            snprintf(db, sizeof(db), "%s/%s%d.db", tmp, par ? "par" : "seq", c);
            int workers = 0;
            ASSERT_EQ(ip_index_repo(repo, files, db, par != 0, &workers), 0);
            ASSERT_TRUE(par ? workers > 1 : workers == 1);
            used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d", used ? " " : "",
                                     ip_targets(db, "lib/a.dart", NULL, NULL));
        }
    }
    /* only tool/x.dart, lib/x.dart too: sequential, then parallel */
    ASSERT_STR_EQ(got, "0 0 0 0");
    th_cleanup(tmp);
    PASS();
}

/* Two workspaces of one directory depth that both list one member (`- ../m`):
 * pub refuses both ("\"workspace\" members must be subdirectories"), and m
 * finds no workspace root among its parents, so dart
 * resolves nothing from m. The member's answers are undecided, whatever order
 * the files arrive in (before: the first listing in file order won). */
TEST(include_path_dart_two_workspaces_one_member) {
    char *made = th_mktempdir("cbm_ip_dws2");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    const char *a[] = {"a/pubspec.yaml",
                       "name: wa\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - ../m\n"
                       "dependency_overrides:\n  foo:\n    path: ../foo_b\n"};
    const char *b[] = {"b/pubspec.yaml", "name: wb\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - ../m\n"};
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (int order = 0; order < 2; order++) {
        const char *const *first = order ? b : a;
        const char *const *second = order ? a : b;
        const char *files[] = {first[0],             first[1],
                               second[0],            second[1],
                               "m/pubspec.yaml",
                               "name: m\nenvironment:\n  sdk: ^3.6.0\nresolution: workspace\n"
                               "dependencies:\n  foo:\n    path: ../foo_a\n",
                               "foo_a/pubspec.yaml", "name: foo\n",
                               "foo_a/lib/x.dart",   "",
                               "foo_b/pubspec.yaml", "name: foo\n",
                               "foo_b/lib/x.dart",   "",
                               "m/lib/main.dart",    "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/o%d", tmp, order);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        IP_DVERDICT("m/lib/main.dart", "package:foo/x.dart", CBM_INCLUDE_PATH_NONE);
        cbm_include_universe_free(u);
    }
    th_cleanup(tmp);
    PASS();
}

/* One source per name, as `dart pub get` of the Dart SDK 3.14.1 decides it: pub
 * takes one source per package name for a root's whole closure. The root
 * depends on foo by path a/ and on b; a second foo deeper makes pub refuse the
 * resolution, whichever level it is at ("version solving failed", one level
 * down or two), as does pub's host deeper. An override settles it (c/), the
 * same directory twice is one source, and a workspace member is that name
 * whatever an entry says (`foo: ^1.0.0` from the member a is the member c/).
 * A walk that stops at the first level listing the name drew foo to a/ in
 * the first three (a false edge: dart resolves nothing). */
TEST(include_path_dart_one_source_per_closure) {
    char *made = th_mktempdir("cbm_ip_dsrc");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const app =
        "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo:\n    path: a\n  b:\n    path: b\n";
    static const struct {
        const char *name;
        const char *root;
        const char *b;
        const char *d;
    } cases[] = {
        {"a", NULL, "name: b\ndependencies:\n  foo:\n    path: ../c\n", NULL},
        {"b", NULL, "name: b\ndependencies:\n  d:\n    path: ../d\n",
         "name: d\ndependencies:\n  foo:\n    path: ../c\n"},
        {"d",
         "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo:\n    path: a\n  b:\n    path: b\n"
         "dependency_overrides:\n  foo:\n    path: c\n",
         "name: b\ndependencies:\n  foo:\n    path: ../c\n", NULL},
        {"same", NULL, "name: b\ndependencies:\n  foo:\n    path: ../a\n", NULL},
        {"e", NULL, "name: b\ndependencies:\n  foo: ^1.0.0\n", NULL},
    };
    char line[128];
    size_t used = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *files[] = {"pubspec.yaml",   cases[i].root ? cases[i].root : app,
                               "b/pubspec.yaml", cases[i].b,
                               "a/pubspec.yaml", "name: foo\n",
                               "a/lib/x.dart",   "",
                               "c/pubspec.yaml", "name: foo\n",
                               "c/lib/x.dart",   "",
                               "b/lib/y.dart",   "",
                               "bin/main.dart",  "",
                               cases[i].d ? "d/pubspec.yaml" : NULL, cases[i].d,
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/q%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", "package:foo/x.dart", got, sizeof(got));
        const char *ans = v == CBM_INCLUDE_PATH_NONE                                  ? "-"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "a/lib/x.dart") == 0 ? "a"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "c/lib/x.dart") == 0 ? "c"
                                                                                        : "?";
        /* and b's own library: a refused resolution resolves no name */
        cbm_include_path_verdict_t vb =
            ip_dask(u, g, "bin/main.dart", "package:b/y.dart", got, sizeof(got));
        const char *ansb = vb == CBM_INCLUDE_PATH_NONE                                   ? "-"
                           : vb == CBM_INCLUDE_PATH_FILE && strcmp(got, "b/lib/y.dart") == 0 ? "y"
                                                                                          : "?";
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%s/%s", used ? " " : "",
                                 cases[i].name, ans, ansb);
        cbm_include_universe_free(u);
    }
    /* the workspace member listed by version */
    const char *ws[] = {"pubspec.yaml",   "name: ws\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - a\n  - c\n",
                        "a/pubspec.yaml", "name: app\nresolution: workspace\ndependencies:\n  foo: ^1.0.0\n",
                        "c/pubspec.yaml", "name: foo\nresolution: workspace\n",
                        "c/lib/x.dart",   "",
                        "a/bin/main.dart", "",
                        NULL};
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/ws", tmp);
    cbm_include_universe_t *u = ip_dart_universe(dir, ws, NULL);
    ASSERT_NOT_NULL(u);
    cbm_include_path_verdict_t v = ip_dask(u, g, "a/bin/main.dart", "package:foo/x.dart", got, sizeof(got));
    used += (size_t)snprintf(line + used, sizeof(line) - used, " ws:%s",
                             v == CBM_INCLUDE_PATH_FILE && strcmp(got, "c/lib/x.dart") == 0 ? "c" : "?");
    cbm_include_universe_free(u);
    /* the same with a second package named foo outside the workspace (d/): dart still takes
     * the member c/ */
    const char *ws2[] = {"pubspec.yaml",   "name: ws\nenvironment:\n  sdk: ^3.6.0\nworkspace:\n  - a\n  - c\n",
                         "a/pubspec.yaml", "name: app\nresolution: workspace\ndependencies:\n  foo: ^1.0.0\n",
                         "c/pubspec.yaml", "name: foo\nresolution: workspace\n",
                         "c/lib/x.dart",   "",
                         "d/pubspec.yaml", "name: foo\n",
                         "d/lib/x.dart",   "",
                         "a/bin/main.dart", "",
                         NULL};
    snprintf(dir, sizeof(dir), "%s/ws2", tmp);
    u = ip_dart_universe(dir, ws2, NULL);
    ASSERT_NOT_NULL(u);
    v = ip_dask(u, g, "a/bin/main.dart", "package:foo/x.dart", got, sizeof(got));
    used += (size_t)snprintf(line + used, sizeof(line) - used, " ws2:%s",
                             v == CBM_INCLUDE_PATH_FILE && strcmp(got, "c/lib/x.dart") == 0 ? "c" : "?");
    cbm_include_universe_free(u);
    ASSERT_STR_EQ(line, "a:-/- b:-/- d:c/y same:a/y e:-/- ws:c ws2:c");
    th_cleanup(tmp);
    PASS();
}

/* A readable closure: a FILE answer for a package: URI needs the root's
 * whole closure read. An unread pubspec anywhere in it, or a source the reader
 * cannot place, leaves the root's package: answers undecided: it may hold a
 * second source of the name (d, unread for `&x dependencies:`, lists foo by
 * path ../c, and pub refuses the resolution). The same with d depending on
 * e only (dart reads foo at a/) is given up with it; its readable twin (the
 * plain key) answers a/. */
TEST(include_path_dart_unread_closure_undecided) {
    char *made = th_mktempdir("cbm_ip_dcls");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const struct {
        const char *name;
        const char *d;
    } cases[] = {
        {"c", "name: d\n&x dependencies:\n  e:\n    path: ../e\n"},
        {"twin", "name: d\ndependencies:\n  e:\n    path: ../e\n"},
        {"cfoo", "name: d\n&x dependencies:\n  foo:\n    path: ../c\n"},
    };
    char line[96];
    size_t used = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *files[] = {"pubspec.yaml",
                               "name: app\nenvironment:\n  sdk: ^3.6.0\ndependencies:\n  foo:\n    path: a\n"
                               "  b:\n    path: b\n",
                               "b/pubspec.yaml", "name: b\ndependencies:\n  d:\n    path: ../d\n",
                               "d/pubspec.yaml", cases[i].d,
                               "e/pubspec.yaml", "name: e\n",
                               "a/pubspec.yaml", "name: foo\n",
                               "a/lib/x.dart",   "",
                               "c/pubspec.yaml", "name: foo\n",
                               "c/lib/x.dart",   "",
                               "bin/main.dart",  "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/c%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", "package:foo/x.dart", got, sizeof(got));
        const char *ans = v == CBM_INCLUDE_PATH_NONE                                       ? "-"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "a/lib/x.dart") == 0 ? "a"
                                                                                           : "?";
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%s", used ? " " : "",
                                 cases[i].name, ans);
        cbm_include_universe_free(u);
    }
    ASSERT_STR_EQ(line, "c:- twin:a cfoo:-");
    th_cleanup(tmp);
    PASS();
}

/* The in-repo version rule (a project decision): a version dependency (a constraint,
 * `any`, none) on a name exactly one package of the repository carries takes
 * that package, as the working setup does. By the committed files pub takes
 * the published copy: dart offline finds no copy ("could not find package
 * foo in cache"), online it reads pub.dev's. Two namesakes:
 * undecided; none: no file; git, the SDK, `hosted:` (with or without a URL)
 * with a namesake: undecided, as before. It goes through the whole-closure
 * rule like any source: the root's path entry to the unique foo and a version
 * entry on foo deeper are one source (dart on the committed files refuses
 * the resolution, "foo from hosted and app depends on foo from path";
 * the working setup reads a/), and the namesake's own dependencies join the
 * closure. A version entry beside a path entry to another directory of that
 * name means two namesakes: pub's host against the path, refused. */
TEST(include_path_dart_version_takes_the_unique_namesake) {
    char *made = th_mktempdir("cbm_ip_dver");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const struct {
        const char *name;
        const char *root;
        const char *b;   /* b/pubspec.yaml or NULL */
        const char *foo2; /* a second package named foo at c/, or NULL */
    } cases[] = {
        {"ver", "name: app\ndependencies:\n  foo: ^1.0.0\n", NULL, NULL},
        {"any", "name: app\ndependencies:\n  foo: any\n", NULL, NULL},
        {"empty", "name: app\ndependencies:\n  foo:\n", NULL, NULL},
        {"two", "name: app\ndependencies:\n  foo: ^1.0.0\n", NULL, "name: foo\n"},
        {"git", "name: app\ndependencies:\n  foo:\n    git: https://example.invalid/foo.git\n", NULL, NULL},
        {"hosted", "name: app\ndependencies:\n  foo:\n    hosted: https://pub.example.invalid\n", NULL, NULL},
        {"hostedmap", "name: app\ndependencies:\n  foo:\n    hosted:\n      name: foo\n    version: ^1.0.0\n",
         NULL, NULL},
        {"e2", "name: app\ndependencies:\n  foo:\n    path: a\n  b:\n    path: b\n",
         "name: b\ndependencies:\n  foo: ^1.0.0\n", NULL},
        {"pathother", "name: app\ndependencies:\n  foo: ^1.0.0\n  b:\n    path: b\n",
         "name: b\ndependencies:\n  foo:\n    path: ../c\n", "name: foo\n"},
        {"deep", "name: app\ndependencies:\n  foo: ^1.0.0\n", NULL, NULL},
    };
    char line[256];
    size_t used = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        bool deep = strcmp(cases[i].name, "deep") == 0;
        const char *files[] = {"pubspec.yaml",   cases[i].root,
                               "a/pubspec.yaml",
                               deep ? "name: foo\ndependencies:\n  bar:\n    path: ../bar\n" : "name: foo\n",
                               "a/lib/x.dart",   "",
                               "bar/pubspec.yaml", "name: bar\n",
                               "bar/lib/y.dart", "",
                               "bin/main.dart",  "",
                               cases[i].b ? "b/pubspec.yaml" : "b/lib/none.dart", cases[i].b ? cases[i].b : "",
                               cases[i].foo2 ? "c/pubspec.yaml" : "c/lib/none.dart",
                               cases[i].foo2 ? cases[i].foo2 : "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/v%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        const char *uri = deep ? "package:bar/y.dart" : "package:foo/x.dart";
        cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", uri, got, sizeof(got));
        const char *ans = v == CBM_INCLUDE_PATH_NONE      ? "-"
                          : v == CBM_INCLUDE_PATH_NO_FILE ? "x"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "a/lib/x.dart") == 0   ? "a"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "bar/lib/y.dart") == 0 ? "bar"
                                                                                             : "?";
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%s", used ? " " : "",
                                 cases[i].name, ans);
        cbm_include_universe_free(u);
    }
    /* and with no package named foo: no file, as before */
    const char *none[] = {"pubspec.yaml", "name: app\ndependencies:\n  foo: ^1.0.0\n", "bin/main.dart", "", NULL};
    char dir[512];
    snprintf(dir, sizeof(dir), "%s/none", tmp);
    cbm_include_universe_t *u = ip_dart_universe(dir, none, NULL);
    ASSERT_NOT_NULL(u);
    cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", "package:foo/x.dart", got, sizeof(got));
    used += (size_t)snprintf(line + used, sizeof(line) - used, " none:%s",
                             v == CBM_INCLUDE_PATH_NO_FILE ? "x" : "?");
    cbm_include_universe_free(u);
    ASSERT_STR_EQ(line, "ver:a any:a empty:a two:- git:- hosted:- hostedmap:- e2:a pathother:- deep:bar none:x");
    th_cleanup(tmp);
    PASS();
}

/* The same rule on a real index, both routes, and incrementally: the root
 * lists foo by version; with no package named foo there is no edge; when the
 * repository gains foo/ (a pubspec named foo and its lib/x.dart) the import
 * draws one edge to its Module node; when it loses it again, none. At every
 * step the kept index holds the IMPORTS edges of a fresh index. */
TEST(include_path_dart_version_namesake_comes_and_goes) {
    char *made = th_mktempdir("cbm_ip_dvi");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char got[64];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        const char *files[] = {"pubspec.yaml", "name: app\ndependencies:\n  foo: ^1.0.0\n",
                               "bin/main.dart", "import 'package:foo/x.dart';\nvoid main() { print(x()); }\n",
                               NULL};
        char repo[512];
        char kept[600];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, par ? "par" : "seq");
        snprintf(kept, sizeof(kept), "%s/%s.db", tmp, par ? "par" : "seq");
        int workers = 0;
        ASSERT_EQ(ip_index_repo(repo, files, kept, par != 0, &workers), 0);
        ASSERT_TRUE(par ? workers > 1 : workers == 1);
        int n0 = ip_targets(kept, "bin/main.dart", NULL, NULL);
        char path[700];
        snprintf(path, sizeof(path), "%s/foo/pubspec.yaml", repo);
        ASSERT_EQ(th_write_file(path, "name: foo\n"), 0);
        snprintf(path, sizeof(path), "%s/foo/lib/x.dart", repo);
        ASSERT_EQ(th_write_file(path, "String x() => 'foo';\n"), 0);
        cbm_incremental_route_t r1;
        ip_route_env(par != 0, false);
        bool same1 = ip_kept_equals_fresh(tmp, repo, kept, par * 10 + 1, &r1);
        ip_route_env(par != 0, true);
        int n1 = ip_targets(kept, "bin/main.dart", "foo/lib/x.dart", "Module");
        ASSERT_EQ(remove(path), 0);
        snprintf(path, sizeof(path), "%s/foo/pubspec.yaml", repo);
        ASSERT_EQ(remove(path), 0);
        cbm_incremental_route_t r2;
        ip_route_env(par != 0, false);
        bool same2 = ip_kept_equals_fresh(tmp, repo, kept, par * 10 + 2, &r2);
        ip_route_env(par != 0, true);
        int n2 = ip_targets(kept, "bin/main.dart", NULL, NULL);
        ASSERT_TRUE(same1 && same2);
        used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d %d %d", used ? " | " : "", n0, n1, n2);
    }
    /* none, then the one Module edge, then none: sequential | parallel */
    ASSERT_STR_EQ(got, "0 1 0 | 0 1 0");
    th_cleanup(tmp);
    PASS();
}

/* A pubspec whose name the reader did not take may carry any name, so while
 * one is indexed the version rule takes no package and names no file
 * (undecided): c/pubspec.yaml unread before its `name: foo` (an anchored
 * root key first: unread), larger than 1 MB with `name: foo` first, at a path
 * that does not fit, or with a name value the reader cannot decode (an escape,
 * a tag, the value on the next line). The control `after` names foo before
 * the unread line: two namesakes, undecided as before. A pubspec with no
 * `name:`, a template's `{{projectName}}` (a flow map to YAML) or `foo-bar`
 * (no identifier; unread after it) names nothing: the rule takes a/. `alone`:
 * no package named foo but an unread pubspec: undecided, where it was no
 * file. */
TEST(include_path_dart_version_counts_unnamed_pubspecs) {
    char *made = th_mktempdir("cbm_ip_dun");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    enum { IP_BIG = 1100 * 1024 };
    char *big = malloc(IP_BIG + 64);
    ASSERT_NOT_NULL(big);
    size_t bn = (size_t)snprintf(big, 64, "name: foo\n");
    while (bn + 8 < IP_BIG) {
        memcpy(big + bn, "# pad.\n", 7);
        bn += 7;
    }
    big[bn] = '\0';
    char longp[1200];
    static const struct {
        const char *name;
        const char *c; /* c/pubspec.yaml, NULL: none */
        bool has_a;    /* a/ is the package named foo */
        bool longer;   /* a pubspec.yaml at a path that does not fit */
    } cases[] = {
        {"unread", "&d description: copy\nname: foo\n", true, false},
        {"big", "", true, false},
        {"long", NULL, true, true},
        {"badname", "name: \"f\\x6fo\"\n", true, false},
        {"tagged", "name: !!str foo\n", true, false},
        {"nextline", "name:\n  foo\n", true, false},
        {"after", "name: foo\n&d description: copy\n", true, false},
        {"noname", "description: copy\n", true, false},
        {"template", "name: {{projectName}}\n", true, false},
        {"dashed", "name: foo-bar\n&d description: copy\n", true, false},
        {"alone", "&d description: copy\nname: foo\n", false, false},
    };
    char line[256];
    size_t used = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *c = strcmp(cases[i].name, "big") == 0 ? big : cases[i].c;
        const char *files[] = {"pubspec.yaml",   "name: app\ndependencies:\n  foo: ^1.0.0\n",
                               "bin/main.dart",  "",
                               cases[i].has_a ? "a/pubspec.yaml" : "a/none.txt",
                               cases[i].has_a ? "name: foo\n" : "",
                               "a/lib/x.dart",   "",
                               c ? "c/pubspec.yaml" : "c/lib/none.dart", c ? c : "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/u%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(
            dir, files, cases[i].longer ? ip_long_path(longp, sizeof(longp), "pubspec.yaml") : NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", "package:foo/x.dart", got, sizeof(got));
        const char *ans = v == CBM_INCLUDE_PATH_NONE                                       ? "-"
                          : v == CBM_INCLUDE_PATH_NO_FILE                                  ? "x"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "a/lib/x.dart") == 0 ? "a"
                                                                                           : "?";
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%s", used ? " " : "",
                                 cases[i].name, ans);
        cbm_include_universe_free(u);
    }
    free(big);
    ASSERT_STR_EQ(line, "unread:- big:- long:- badname:- tagged:- nextline:- after:- noname:a template:a "
                        "dashed:a alone:-");
    th_cleanup(tmp);
    PASS();
}

/* The same on a real index, both routes, and incrementally: the root lists
 * foo by version and a/ is the one package named foo (one Module edge); then
 * c/pubspec.yaml appears unread before its `name: foo` (no edge); then it is
 * renamed bar and read whole (the edge again). At every step the kept index
 * holds the IMPORTS edges of a fresh index. */
TEST(include_path_dart_version_unnamed_namesake_comes_and_goes) {
    char *made = th_mktempdir("cbm_ip_dui");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    char got[64];
    size_t used = 0;
    for (int par = 0; par < 2; par++) {
        const char *files[] = {"pubspec.yaml", "name: app\ndependencies:\n  foo: ^1.0.0\n",
                               "bin/main.dart", "import 'package:foo/x.dart';\nvoid main() { print(x()); }\n",
                               "a/pubspec.yaml", "name: foo\n",
                               "a/lib/x.dart", "String x() => 'a';\n",
                               NULL};
        char repo[512];
        char kept[600];
        snprintf(repo, sizeof(repo), "%s/%s", tmp, par ? "par" : "seq");
        snprintf(kept, sizeof(kept), "%s/%s.db", tmp, par ? "par" : "seq");
        int workers = 0;
        ASSERT_EQ(ip_index_repo(repo, files, kept, par != 0, &workers), 0);
        ASSERT_TRUE(par ? workers > 1 : workers == 1);
        int n0 = ip_targets(kept, "bin/main.dart", "a/lib/x.dart", "Module");
        char path[700];
        snprintf(path, sizeof(path), "%s/c/pubspec.yaml", repo);
        ASSERT_EQ(th_write_file(path, "&d description: copy\nname: foo\n"), 0);
        cbm_incremental_route_t r1;
        ip_route_env(par != 0, false);
        bool same1 = ip_kept_equals_fresh(tmp, repo, kept, par * 10 + 1, &r1);
        ip_route_env(par != 0, true);
        int n1 = ip_targets(kept, "bin/main.dart", NULL, NULL);
        ASSERT_EQ(th_write_file(path, "name: bar\n"), 0);
        cbm_incremental_route_t r2;
        ip_route_env(par != 0, false);
        bool same2 = ip_kept_equals_fresh(tmp, repo, kept, par * 10 + 2, &r2);
        ip_route_env(par != 0, true);
        int n2 = ip_targets(kept, "bin/main.dart", "a/lib/x.dart", "Module");
        ASSERT_TRUE(same1 && same2);
        used += (size_t)snprintf(got + used, sizeof(got) - used, "%s%d %d %d", used ? " | " : "", n0, n1, n2);
    }
    /* the Module edge, none, the Module edge again: sequential | parallel */
    ASSERT_STR_EQ(got, "1 0 1 | 1 0 1");
    th_cleanup(tmp);
    PASS();
}

/* A value that opens a quote, `[` or `{` and does not close it on its own
 * line makes the pubspec unread, at the root and inside any section: its next
 * lines are the value's, not keys (as `dart pub get` of the Dart SDK 3.14.1
 * reads them). A root value
 * continued at column 0 would otherwise read `dependency_overrides:` and its
 * foo_b as keys; inside `dependencies`, an entry's value continued so; the same
 * values continued on indented lines (YAML reads one long value) are unread
 * too. Values closed on their line, and a `#` inside quotes, are read. */
TEST(include_path_dart_reader_open_value_unread) {
    char *made = th_mktempdir("cbm_ip_dov");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
#define IP_OVR "dependency_overrides:\n  foo:\n    path: foo_b\n"
#define IP_DEPA "dependencies:\n  foo:\n    path: foo_a\n"
#define IP_HEAD "name: app\nenvironment:\n  sdk: ^3.6.0\n"
    static const struct {
        const char *name;
        const char *root;
    } cases[] = {
        {"dq", IP_HEAD "description: \"one\n" IP_OVR " # two\"\n" IP_DEPA},
        {"sq", IP_HEAD "description: 'one\n" IP_OVR " # two'\n" IP_DEPA},
        {"brack", IP_HEAD "x_note: [one,\n" IP_OVR " # two]\n" IP_DEPA},
        {"brace", IP_HEAD "x_note: {one: 1,\n" IP_OVR " # two: 2}\n" IP_DEPA},
        {"dq_ind", IP_HEAD "description: \"one\n dependency_overrides:\n   foo:\n     path: foo_b\n two\"\n" IP_DEPA},
        {"sec_dq", IP_HEAD "dependencies:\n  foo:\n    path: foo_a\n  bar: \"one\n" IP_OVR " # two\"\n"},
        {"sec_brace_ind", IP_HEAD "dependencies:\n  foo: {\n    path: foo_a}\n"},
        {"skipped", IP_HEAD "flutter:\n  assets: [one,\n" IP_OVR " # two]\n" IP_DEPA},
        {"closed", IP_HEAD "description: \"one two\"\nx_note: [one, {two: 2}]\n" IP_DEPA},
        {"hash", IP_HEAD "description: \"one # two\"\n" IP_DEPA},
    };
#undef IP_OVR
#undef IP_DEPA
#undef IP_HEAD
    char line[256];
    size_t used = 0;
    char got[1024];
    cbm_gbuf_t *g = NULL;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const char *files[] = {"pubspec.yaml",       cases[i].root,
                               "bin/main.dart",      "",
                               "foo_a/pubspec.yaml", "name: foo\n",
                               "foo_a/lib/x.dart",   "",
                               "foo_b/pubspec.yaml", "name: foo\n",
                               "foo_b/lib/x.dart",   "",
                               NULL};
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/o%zu", tmp, i);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_verdict_t v = ip_dask(u, g, "bin/main.dart", "package:foo/x.dart", got, sizeof(got));
        const char *ans = v == CBM_INCLUDE_PATH_NONE                                           ? "-"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "foo_a/lib/x.dart") == 0 ? "a"
                          : v == CBM_INCLUDE_PATH_FILE && strcmp(got, "foo_b/lib/x.dart") == 0 ? "b"
                                                                                               : "?";
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%s:%s", used ? " " : "",
                                 cases[i].name, ans);
        cbm_include_universe_free(u);
    }
    ASSERT_STR_EQ(line, "dq:- sq:- brack:- brace:- dq_ind:- sec_dq:- sec_brace_ind:- skipped:- closed:a hash:a");
    th_cleanup(tmp);
    PASS();
}

/* A CFML file in the run lists every indexed path (a template may name any
 * file); a Dart answer reads only the names the listing keeps without one:
 * `import 'data.txt'` from bin/main.dart, with bin/data.txt indexed, names no
 * file with and without a .cfm in the run, and `import 'util.dart'` names
 * bin/util.dart in both. */
TEST(include_path_dart_answer_ignores_cfml_listing) {
    char *made = th_mktempdir("cbm_ip_dcf");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    static const char *const rels[] = {"pubspec.yaml", "bin/main.dart", "bin/data.txt",
                                       "bin/util.dart", "page.cfm"};
    static const char *const texts[] = {"name: app\n", "", "x\n", "", "<p>x</p>\n"};
    char paths[5][512];
    cbm_file_info_t files[5];
    for (int i = 0; i < 5; i++) {
        snprintf(paths[i], sizeof(paths[i]), "%s/%s", tmp, rels[i]);
        ASSERT_EQ(th_write_file(paths[i], texts[i]), 0);
        memset(&files[i], 0, sizeof(files[i]));
        files[i].rel_path = (char *)rels[i];
        files[i].path = paths[i];
    }
    files[4].language = CBM_LANG_CFML;
    char line[64];
    size_t used = 0;
    char got[1024];
    for (int with = 0; with < 2; with++) {
        cbm_include_universe_t *u = cbm_include_universe_new(files, with ? 5 : 4);
        ASSERT_NOT_NULL(u);
        char a = ip_verdict_letter(ip_dask(u, NULL, "bin/main.dart", "data.txt", got, sizeof(got)));
        char b = ip_verdict_letter(ip_dask(u, NULL, "bin/main.dart", "util.dart", got, sizeof(got)));
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%c%c", used ? " " : "", a, b);
        cbm_include_universe_free(u);
    }
    /* data.txt, util.dart: without | with the CFML file */
    ASSERT_STR_EQ(line, "xf xf");
    th_cleanup(tmp);
    PASS();
}

/* The answer array a finished walk makes cannot be allocated: the universe
 * is failed, so every answer is NONE from then on (the package URI that asked,
 * a relative one, a Make include), and the walk's state is freed (the
 * sanitizers' leak check decides that part). The same questions without the
 * failure: foo's file, the relative file, the makefile's include. */
TEST(include_path_dart_answers_alloc_failure_answers_none) {
    char *made = th_mktempdir("cbm_ip_daf");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    const char *files[] = {"pubspec.yaml", "name: app\ndependencies:\n  foo:\n    path: foo\n",
                           "foo/pubspec.yaml", "name: foo\n",
                           "foo/lib/x.dart", "",
                           "bin/util.dart", "",
                           "bin/main.dart", "",
                           "Makefile", "include rules.mk\n",
                           "rules.mk", "X := 1\n",
                           NULL};
    char line[64];
    size_t used = 0;
    char got[1024];
    for (int fail = 0; fail < 2; fail++) {
        char dir[512];
        snprintf(dir, sizeof(dir), "%s/r%d", tmp, fail);
        cbm_include_universe_t *u = ip_dart_universe(dir, files, NULL);
        ASSERT_NOT_NULL(u);
        cbm_include_path_test_fail_answers(fail ? 1 : 0);
        char a = ip_verdict_letter(ip_dask(u, NULL, "bin/main.dart", "package:foo/x.dart", got, sizeof(got)));
        bool fired = cbm_include_path_test_reset_answers_failure();
        char b = ip_verdict_letter(ip_dask(u, NULL, "bin/main.dart", "util.dart", got, sizeof(got)));
        char c = ip_verdict_letter(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "rules.mk", got, sizeof(got)));
        used += (size_t)snprintf(line + used, sizeof(line) - used, "%s%d%c%c%c", used ? " " : "",
                                 fired ? 1 : 0, a, b, c);
        cbm_include_universe_free(u);
    }
    /* fired, package:foo, util.dart, rules.mk: without | with the failure */
    ASSERT_STR_EQ(line, "0fff 1---");
    th_cleanup(tmp);
    PASS();
}

/* A character a package name may hold. */
static bool ip_name_char(uint32_t c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
}

/* FNV-1a over `s`, from the state `h`. */
static uint32_t ip_fnv_from(uint32_t h, const char *s) {
    for (; *s; s++) {
        h = (h ^ (uint8_t)*s) * 16777619U;
    }
    return h;
}

/* Names that share the low 9 bits of their FNV-1a value, by construction:
 * a prefix "p<i>" and two closing characters solved from the prefix's value.
 * Each FNV-1a step XORs a byte into the state and multiplies by an odd prime,
 * and a product's low bits depend only on its factors' low bits: the low 9
 * bits of the value follow from the low 9 bits of the bytes alone, so the last
 * two characters can be chosen to bring them to zero, and everything that
 * tells the names apart is left in the high 23 bits. The slot of an answer is
 * the low bits of its key (the capacity is a power of two): with FNV-1a alone
 * all 300 names share one home slot, and putting and looking up n of them
 * examines about n * n slots; the finaliser mixes the high bits into the low
 * ones. One root with 300 such dependencies, each asked once: the slots
 * examined stay linear in the names. */
TEST(include_path_dart_answers_spread_colliding_names) {
    enum { IP_CN = 300, IP_CN_MASK = 511 };
    static char names[IP_CN][24];
    int found = 0;
    for (int i = 0; found < IP_CN; i++) {
        char pre[16];
        snprintf(pre, sizeof(pre), "p%d", i);
        uint32_t s = ip_fnv_from(2166136261U, pre);
        for (uint32_t c1 = 'a'; c1 <= 'z'; c1++) {
            /* the low 9 bits after c1; c2 equal to them XORs them to zero */
            uint32_t c2 = ((s ^ c1) * 16777619U) & IP_CN_MASK;
            if (ip_name_char(c2)) {
                snprintf(names[found++], sizeof(names[0]), "%s%c%c", pre, (char)c1, (char)c2);
                break;
            }
        }
    }
    for (int i = 0; i < IP_CN; i++) {
        ASSERT_EQ(ip_fnv_from(2166136261U, names[i]) & IP_CN_MASK, 0);
    }
    size_t cap = (size_t)IP_CN * 24 + 64;
    char *pub = malloc(cap);
    ASSERT_NOT_NULL(pub);
    size_t used = (size_t)snprintf(pub, cap, "name: app\ndependencies:\n");
    for (int i = 0; i < IP_CN; i++) {
        used += (size_t)snprintf(pub + used, cap - used, "  %s: ^1.0.0\n", names[i]);
    }
    char *made = th_mktempdir("cbm_ip_dcol");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s", made);
    const char *files[] = {"pubspec.yaml", pub, "lib/main.dart", "", NULL};
    cbm_include_universe_t *u = ip_dart_universe(tmp, files, NULL);
    ASSERT_NOT_NULL(u);
    char got[1024];
    uint64_t before = cbm_include_path_test_probes();
    cbm_include_path_verdict_t first = CBM_INCLUDE_PATH_NOT_A_PATH;
    bool same = true;
    for (int i = 0; i < IP_CN; i++) {
        char uri[64];
        snprintf(uri, sizeof(uri), "package:%s/a.dart", names[i]);
        cbm_include_path_verdict_t v = ip_dask(u, NULL, "lib/main.dart", uri, got, sizeof(got));
        first = i == 0 ? v : first;
        same = same && v == first;
    }
    uint64_t probes = cbm_include_path_test_probes() - before;
    cbm_include_universe_free(u);
    free(pub);
    th_cleanup(tmp);
    fprintf(stderr, "  answer-array probes, %d names sharing their low bits: %llu\n", IP_CN,
            (unsigned long long)probes);
    ASSERT_TRUE(same);
    /* 301 names put, 300 looked up: at most 4 slots each */
    ASSERT_TRUE(probes <= (uint64_t)(2 * IP_CN + 1) * 4);
    PASS();
}

/* A Perl module name is the path below a directory of @INC: the nearest `lib`
 * at or above the importer, the importer's directory, then the one indexed file
 * that ends with it. */
TEST(include_path_perl_module_rule) {
    static const char *const files[] = {"lib/My/Other.pm", "lib/My/Carp.pm",   "lib/Top.pm",
                                        "t/lib/Top.pm",    "MyApp/strict.pm",  "src/perl/A/B.pm",
                                        "scripts/run.pl",  "scripts/Util.pm",  "old/Util.pm",
                                        "one/lib/D/X.pm",  "two/lib/D/X.pm",   "p/E/Y.pm",
                                        "q/E/Y.pm",        "tools/common.pl",  "w/Self.pm",
                                        "a/My/Other.py",   NULL};
    static const struct {
        const char *rel, *name, *want; /* want NULL: no file */
    } cases[] = {
        {"lib/My/R.pm", "My::Other", "lib/My/Other.pm"},
        {"bin/tool", "My::Other", "lib/My/Other.pm"},
        {"lib/My/R.pm", "My/Other.pm", "lib/My/Other.pm"},
        /* the nearest lib, not the other file that ends with the name */
        {"scripts/run.pl", "Top", "lib/Top.pm"},
        {"t/lib/T.pm", "Top", "t/lib/Top.pm"},
        {"one/lib/D/Z.pm", "D::X", "one/lib/D/X.pm"},
        {"two/bin/x.pl", "D::X", "two/lib/D/X.pm"},
        {"scripts/run.pl", "D::X", NULL},
        /* beside the importer; elsewhere two files end with it */
        {"scripts/run.pl", "Util", "scripts/Util.pm"},
        {"lib/My/R.pm", "Util", NULL},
        /* any other root, when one file ends with the path */
        {"scripts/run.pl", "A::B", "src/perl/A/B.pm"},
        {"scripts/run.pl", "common.pl", "tools/common.pl"},
        {"scripts/run.pl", "E::Y", NULL},
        /* lib/My/Carp.pm is My::Carp and MyApp/strict.pm MyApp::strict */
        {"lib/My/R.pm", "Carp", NULL},
        {"scripts/run.pl", "strict", NULL},
        /* a wrapper beside its own name does not load itself */
        {"w/Self.pm", "Self", NULL},
        /* no such file, another case, a version, a path outside @INC */
        {"scripts/run.pl", "No::Such", NULL},
        {"scripts/run.pl", "my::other", NULL},
        {"scripts/run.pl", "5.010", NULL},
        {"scripts/run.pl", "/abs/My/Other.pm", NULL},
        {"scripts/run.pl", "./common.pl", NULL},
    };
    cbm_include_universe_t *u = ip_universe(files);
    ASSERT_NOT_NULL(u);
    char got[1024];
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_include_path_verdict_t v =
            ip_ask(u, CBM_LANG_PERL, cases[i].rel, cases[i].name, got, sizeof(got));
        if (v != (cases[i].want ? CBM_INCLUDE_PATH_FILE : CBM_INCLUDE_PATH_NO_FILE) ||
            strcmp(got, cases[i].want ? cases[i].want : "") != 0) {
            fprintf(stderr, "  %s in %s: verdict %d, '%s'\n", cases[i].name, cases[i].rel, (int)v,
                    got);
            cbm_include_universe_free(u);
            FAIL("a Perl module name goes to another file");
        }
    }
    /* the Perl row's names decide no Make answer */
    ASSERT_EQ(ip_ask(u, CBM_LANG_MAKEFILE, "Makefile", "lib/Top.pm", got, sizeof(got)),
              CBM_INCLUDE_PATH_NONE);
    cbm_include_universe_free(u);
    PASS();
}

/* `use` and `require` on a real index (issue #2949): no edge on main but the
 * one beside the importer. Then a second file of a name comes and goes. */
static int ip_perl_route(bool parallel) {
    char *made = th_mktempdir("cbm_ip_perl");
    ASSERT_NOT_NULL(made);
    char tmp[256];
    char repo[300];
    char kept[300];
    char path[600];
    snprintf(tmp, sizeof(tmp), "%s", made);
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(kept, sizeof(kept), "%s/kept.db", tmp);
    static const char *const files[][2] = {
        {"lib/My/Other.pm", "package My::Other;\nsub get { return 3; }\n1;\n"},
        {"lib/My/Lazy.pm", "package My::Lazy;\nsub lazy { return 4; }\n1;\n"},
        {"lib/My/Carp.pm", "package My::Carp;\nsub croak { return 5; }\n1;\n"},
        {"src/perl/Far/Away.pm", "package Far::Away;\nsub far { return 6; }\n1;\n"},
        {"lib/My/A.pm", "package My::A;\nuse strict;\nuse Carp;\nuse My::Other;\nuse Far::Away;\n"
                        "sub a { require My::Lazy; require 'My/Lazy.pm'; }\n1;\n"},
        {"bin/tool", "#!/usr/bin/perl\nuse My::Other;\nMy::Other::get();\n"},
    };
    for (size_t i = 0; i < sizeof(files) / sizeof(files[0]); i++) {
        snprintf(path, sizeof(path), "%s/%s", repo, files[i][0]);
        ASSERT_EQ(th_write_file(path, files[i][1]), 0);
    }
    for (int i = 0; i < 60; i++) {
        char body[64];
        snprintf(path, sizeof(path), "%s/fill/f%02d.pl", repo, i);
        snprintf(body, sizeof(body), "sub fill%02d { return %d; }\n", i, i);
        ASSERT_EQ(th_write_file(path, body), 0);
    }
    ip_route_env(parallel, false);
    cbm_pipeline_worker_count_test_reset();
    int rc = ip_run(repo, kept);
    int workers = cbm_pipeline_worker_count_test_last();
    int other = ip_targets(kept, "lib/My/A.pm", "lib/My/Other.pm", "Module");
    int lazy = ip_targets(kept, "lib/My/A.pm", "lib/My/Lazy.pm", "Module");
    int far_away = ip_targets(kept, "lib/My/A.pm", "src/perl/Far/Away.pm", "Module");
    int all = ip_targets(kept, "lib/My/A.pm", NULL, NULL);
    int tool = ip_targets(kept, "bin/tool", "lib/My/Other.pm", "Module");
    /* a second Far/Away.pm: which one is loaded is not known */
    cbm_incremental_route_t r1;
    cbm_incremental_route_t r2;
    snprintf(path, sizeof(path), "%s/old/Far/Away.pm", repo);
    bool same1 = th_write_file(path, "package Far::Away;\n1;\n") == 0 &&
                 ip_kept_equals_fresh(tmp, repo, kept, 1, &r1);
    int two = ip_targets(kept, "lib/My/A.pm", NULL, NULL);
    bool same2 = remove(path) == 0 && ip_kept_equals_fresh(tmp, repo, kept, 2, &r2);
    int back = ip_targets(kept, "lib/My/A.pm", "src/perl/Far/Away.pm", "Module");
    ip_route_env(parallel, true);
    th_cleanup(tmp);
    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(parallel ? workers > 1 : workers == 1);
    ASSERT_EQ(other, 1);
    ASSERT_EQ(lazy, 1);
    ASSERT_EQ(far_away, 1);
    ASSERT_EQ(all, 3); /* strict and Carp are no file of the repository */
    ASSERT_EQ(tool, 1);
    ASSERT_TRUE(same1);
    ASSERT_EQ(two, 2);
    ASSERT_TRUE(same2);
    ASSERT_EQ(back, 1);
    return 0;
}

TEST(include_path_perl_modules_sequential) {
    if (ip_perl_route(false) != 0) {
        return 1;
    }
    PASS();
}

TEST(include_path_perl_modules_parallel) {
    if (ip_perl_route(true) != 0) {
        return 1;
    }
    PASS();
}

SUITE(include_path) {
    RUN_TEST(include_path_perl_module_rule);
    RUN_TEST(include_path_perl_modules_sequential);
    RUN_TEST(include_path_perl_modules_parallel);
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
    RUN_TEST(include_path_make_route_ignores_dart_names);
    RUN_TEST(include_path_dart_uri_rule);
    RUN_TEST(include_path_dart_exact_path_not_node_name);
    RUN_TEST(include_path_dart_lib_is_package_space);
    RUN_TEST(include_path_dart_dot_segments_in_order);
    RUN_TEST(include_path_dart_directory_uri);
    RUN_TEST(include_path_dart_package_classes);
    RUN_TEST(include_path_dart_overrides_file);
    RUN_TEST(include_path_dart_pubspec_reader);
    RUN_TEST(include_path_dart_edges_name_the_package_file);
    RUN_TEST(include_path_file_target_is_that_file);
    RUN_TEST(include_path_dart_incremental_equals_full);
    RUN_TEST(include_path_failed_insert_answers_none);
    RUN_TEST(include_path_dart_universe_grows_linearly);
    RUN_TEST(include_path_dart_reader_takes_what_dart_takes);
    RUN_TEST(include_path_dart_unread_pubspec_draws_no_edge);
    RUN_TEST(include_path_dart_overrides_and_sources);
    RUN_TEST(include_path_dart_chain_square_limit_is_pinned);
    RUN_TEST(include_path_dart_reader_whitelist);
    RUN_TEST(include_path_dart_reader_whitelist_workspace);
    RUN_TEST(include_path_dart_whitelist_draws_nothing);
    RUN_TEST(include_path_dart_names_and_chain_grow_linearly);
    RUN_TEST(include_path_dart_roots_cost_roots_times_subgraph);
    RUN_TEST(include_path_dart_fallback_takes_the_one_file);
    RUN_TEST(include_path_dart_fallback_draws_no_symbol);
    RUN_TEST(include_path_dart_two_workspaces_one_member);
    RUN_TEST(include_path_dart_one_source_per_closure);
    RUN_TEST(include_path_dart_unread_closure_undecided);
    RUN_TEST(include_path_dart_version_takes_the_unique_namesake);
    RUN_TEST(include_path_dart_version_namesake_comes_and_goes);
    RUN_TEST(include_path_dart_version_counts_unnamed_pubspecs);
    RUN_TEST(include_path_dart_version_unnamed_namesake_comes_and_goes);
    RUN_TEST(include_path_dart_reader_open_value_unread);
    RUN_TEST(include_path_dart_answer_ignores_cfml_listing);
    RUN_TEST(include_path_dart_answers_alloc_failure_answers_none);
    RUN_TEST(include_path_dart_answers_spread_colliding_names);
}
