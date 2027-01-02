/*
 * test_update_repair.c — an update keeps every edge of the files it re-resolves.
 *
 * The closure repair re-parses a set of files on a graph in which the
 * unchanged ("kept") files are stand-in nodes without their edges. Two kinds
 * of edge got lost there, and a full index of the same tree has them:
 *   - edges a KEPT file makes onto a node the repair re-creates: the
 *     file-scope references of a header that shares its source's Module node
 *     (foo.h and foo.cc), DEFINES_METHOD from a type to a method in another
 *     file (C++ out-of-line definitions, Go methods), and IMPLEMENTS of a
 *     Rust `impl` away from its type's file;
 *   - edges a pass reads from kept files: OVERRIDE needs the DEFINES_METHOD
 *     edges of a kept base.
 * A third kind rests on functions of files nobody touched: SIMILAR_TO (see the
 * cases at the end).
 * Each case removes or re-types a definition that a file calls, which pulls
 * that file into the repair, compares the repaired graph with a fresh full
 * index edge by edge, and names the edge that used to vanish. Every case runs
 * on the sequential and on the parallel route.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include <foundation/compat_fs.h>
#include <pipeline/pipeline.h>
#include <pipeline/pipeline_internal.h>
#include <store/store.h>
#include <sqlite3.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    const char *name;
    const char *content;
} ur_file_t;

typedef struct {
    const ur_file_t *files;
    int count;
    const char *edit_name;
    const char *edit_content;
    const char *pad_name;    /* "%d" for the pad's number */
    const char *pad_content; /* "%d" twice: a name and a value */
    bool any_route;          /* the language may fall back to a full rebuild */
    const char *const *wanted;
    int seq_pads; /* pad files on the sequential route too: the closure budget */
} ur_case_t;

enum { UR_PADS = 52, UR_SIG_CAP = 1 << 18 };

static bool ur_write(const char *root, const char *name, const char *content) {
    char path[700];
    snprintf(path, sizeof(path), "%s/%s", root, name);
    char *slash = strrchr(path, '/');
    if (slash && slash > path + strlen(root)) {
        *slash = '\0';
        cbm_mkdir_p(path, 0755);
        *slash = '/';
    }
    FILE *f = cbm_fopen(path, "wb");
    if (!f) {
        return false;
    }
    bool ok = fputs(content, f) >= 0;
    return fclose(f) == 0 && ok;
}

static bool ur_run(const char *repo, const char *db, cbm_incremental_route_t *route) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return false;
    }
    bool ok = cbm_pipeline_set_project_name(p, "urinc");
    cbm_pipeline_set_persistence(p, false);
    ok = ok && cbm_pipeline_run(p) == 0;
    if (route) {
        *route = cbm_pipeline_incremental_test_last_route();
    }
    cbm_pipeline_free(p);
    return ok;
}

/* Every edge as "TYPE source>target", a SIMILAR_TO with its properties, sorted,
 * then their number. SEMANTICALLY_RELATED is left out: only a full index weighs
 * the words of the whole project (see update_repair_related_*). */
static bool ur_signature(const char *db_path, char *out, size_t n) {
    sqlite3 *db = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(db);
        return false;
    }
    const char *sql = "SELECT e.type || ' ' || s.qualified_name || '>' || t.qualified_name || "
                      "CASE e.type WHEN 'SIMILAR_TO' THEN ' ' || e.properties ELSE '' END "
                      "FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON "
                      "t.id=e.target_id WHERE e.type <> 'SEMANTICALLY_RELATED' ORDER BY 1";
    sqlite3_stmt *stmt = NULL;
    bool ok = sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK;
    out[0] = '\0';
    size_t used = 0;
    int rows = 0;
    while (ok && sqlite3_step(stmt) == SQLITE_ROW) {
        const char *line = (const char *)sqlite3_column_text(stmt, 0);
        int w = snprintf(out + used, n - used, "%s\n", line ? line : "?");
        ok = w > 0 && used + (size_t)w < n;
        used += ok ? (size_t)w : 0;
        rows++;
    }
    sqlite3_finalize(stmt);
    sqlite3_close(db);
    if (ok) {
        int w = snprintf(out + used, n - used, "edges %d\n", rows);
        ok = w > 0 && used + (size_t)w < n;
    }
    return ok;
}

/* `fail_standin`: the repair's stand-in load fails, so it must decline to a
 * full rebuild, which then matches the full index too. `then`: a second edit
 * and its own update after the first. */
static bool ur_case_run_ex(const ur_case_t *c, const ur_file_t *then, bool parallel,
                           bool fail_standin) {
    char repo[300];
    char dbdir[300];
    snprintf(repo, sizeof(repo), "%s", th_mktempdir("cbm-urinc"));
    snprintf(dbdir, sizeof(dbdir), "%s", th_mktempdir("cbm-urdb"));
    bool ok = repo[0] && dbdir[0];
    for (int i = 0; ok && i < c->count; i++) {
        ok = ur_write(repo, c->files[i].name, c->files[i].content);
    }
    int pads = parallel ? UR_PADS : c->seq_pads;
    for (int i = 0; ok && i < pads; i++) {
        char name[128];
        char body[256];
        snprintf(name, sizeof(name), c->pad_name, i);
        snprintf(body, sizeof(body), c->pad_content, i, i);
        ok = ur_write(repo, name, body);
    }
    char *saved = NULL;
    if (parallel) {
        const char *old = getenv("CBM_WORKERS");
        saved = old ? strdup(old) : NULL;
        cbm_setenv("CBM_WORKERS", "4", 1);
    }
    char inc_db[600];
    char full_db[600];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", dbdir);
    snprintf(full_db, sizeof(full_db), "%s/full.db", dbdir);
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && ur_run(repo, inc_db, NULL) && ur_write(repo, c->edit_name, c->edit_content);
    if (ok && fail_standin) {
        cbm_delta_test_fail_standin_load_once();
    }
    ok = ok && ur_run(repo, inc_db, &route);
    if (ok && then) {
        ok = ur_write(repo, then->name, then->content) && ur_run(repo, inc_db, &route);
    }
    ok = ok && ur_run(repo, full_db, NULL);
    if (parallel) {
        if (saved) {
            cbm_setenv("CBM_WORKERS", saved, 1);
            free(saved);
        } else {
            cbm_unsetenv("CBM_WORKERS");
        }
    }
    cbm_incremental_route_t want =
        fail_standin ? CBM_INCREMENTAL_ROUTE_FORCED_FULL : CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR;
    if (ok && !c->any_route && route != want) {
        fprintf(stderr, "  [update-repair %s] route %d, want %d\n", c->edit_name, (int)route,
                (int)want);
        ok = false;
    }
    static char inc_sig[UR_SIG_CAP];
    static char full_sig[UR_SIG_CAP];
    ok = ok && ur_signature(inc_db, inc_sig, sizeof(inc_sig)) &&
         ur_signature(full_db, full_sig, sizeof(full_sig));
    if (ok && strcmp(inc_sig, full_sig) != 0) {
        fprintf(stderr, "  [update-repair %s%s] repaired:\n%s  full:\n%s", c->edit_name,
                parallel ? " parallel" : "", inc_sig, full_sig);
        ok = false;
    }
    for (int i = 0; ok && c->wanted[i]; i++) {
        if (!strstr(full_sig, c->wanted[i])) {
            fprintf(stderr, "  [update-repair %s] full index lacks %s", c->edit_name, c->wanted[i]);
            ok = false;
        }
    }
    th_rmtree(repo);
    th_rmtree(dbdir);
    return ok;
}

static bool ur_case_run(const ur_case_t *c, bool parallel) {
    return ur_case_run_ex(c, NULL, parallel, false);
}

#define UR_COUNT(a) ((int)(sizeof(a) / sizeof((a)[0])))

/* A character JSON escapes, where a file name may hold it. */
#ifdef _WIN32
#define UR_QUOTE "'"
#else
#define UR_QUOTE "\""
#endif

/* ── C++: all three shapes ──────────────────────────────────────── */

static const ur_file_t cpp_files[] = {
    {"util/util.h", "#pragma once\nstruct StringUtil {\n  static int cropRight(int x);\n"
                    "  static int keep(int x);\n};\n"},
    {"util/util.cc", "#include \"util/util.h\"\nint StringUtil::cropRight(int x) {\n  return x - "
                     "1;\n}\nint StringUtil::keep(int x) {\n  return x + 1;\n}\n"},
    {"hm/header_map.h", "#pragma once\nnamespace Envoy {\nnamespace Http {\nclass HeaderMap {\n "
                        "public:\n  int size() const;\n};\nclass LowerCaseString {\n public:\n  "
                        "explicit LowerCaseString(const char* s);\n};\n}\n}\n"},
    {"base/base.h", "#pragma once\nclass Base {\n public:\n  virtual int run(int x);\n};\n"},
    {"base/base.cc", "#include \"base/base.h\"\nint Base::run(int x) { return x; }\n"},
    /* A class in a dependent header, its method defined in a kept source. */
    {"ser/ser.h", "#pragma once\n#include \"util/util.h\"\nclass Ser {\n public:\n"
                  "  int inlineCrop(int x) { return StringUtil::cropRight(x); }\n"
                  "  int outOfLine(int x);\n};\n"},
    {"ser/ser.cc", "#include \"ser/ser.h\"\nint Ser::outOfLine(int x) { return x + 2; }\n"},
    /* A kept header whose declarations reference types at file scope, and
     * its dependent source: the two share one Module node. */
    {"parser/parser.h",
     "#pragma once\n#include \"hm/header_map.h\"\nnamespace Envoy {\nnamespace Dyn {\n"
     "class RequestParser {\n public:\n  static const Http::LowerCaseString X_TARGET;\n"
     "  static int parseOperation(const Http::HeaderMap& header_map);\n};\n}\n}\n"},
    {"parser/parser.cc", "#include \"parser/parser.h\"\n#include \"util/util.h\"\n"
                         "namespace Envoy {\nnamespace Dyn {\n"
                         "int RequestParser::parseOperation(const Http::HeaderMap& header_map) {\n"
                         "  return StringUtil::keep(1) + StringUtil::cropRight(2);\n}\n}\n}\n"},
    /* A dependent subclass of a kept base. */
    {"dep/dep.cc", "#include \"util/util.h\"\n#include \"base/base.h\"\n"
                   "class Derived : public Base {\n public:\n"
                   "  int run(int x) override { return StringUtil::cropRight(x); }\n};\n"},
    /* A chain through a kept class into a re-created base: Leaf's nearest
     * ancestor declaring go() is Base2, behind the kept Mid. */
    {"base2/base2.h", "#pragma once\nclass Base2 {\n public:\n  virtual int go(int x);\n};\n"},
    {"base2/base2.cc", "#include \"base2/base2.h\"\n#include \"util/util.h\"\n"
                       "int Base2::go(int x) { return StringUtil::cropRight(x); }\n"},
    {"mid/mid.h", "#pragma once\n#include \"base2/base2.h\"\nclass Mid : public Base2 {};\n"},
    {"dep/dep2.cc", "#include \"util/util.h\"\n#include \"mid/mid.h\"\n"
                    "class Leaf : public Mid {\n public:\n"
                    "  int go(int x) override { return StringUtil::cropRight(x); }\n};\n"},
};
static const char *const cpp_wanted[] = {
    "DEFINES_METHOD urinc.ser.ser.Ser>urinc.ser.ser.Ser.outOfLine\n",
    "OVERRIDE urinc.dep.dep.Derived.run>urinc.base.base.Base.run\n",
    "USAGE urinc.parser.parser>urinc.hm.header_map.Envoy.Http.HeaderMap\n",
    "USAGE urinc.parser.parser>urinc.hm.header_map.Envoy.Http.LowerCaseString\n",
    "OVERRIDE urinc.dep.dep2.Leaf.go>urinc.base2.base2.Base2.go\n",
    NULL};
static const ur_case_t cpp_case = {cpp_files,
                                   UR_COUNT(cpp_files),
                                   "util/util.cc",
                                   "#include \"util/util.h\"\nint StringUtil::keep(int x) {\n"
                                   "  return x + 1;\n}\n",
                                   "pad/pad_%d.cc",
                                   "int pad%d(int x) { return x + %d; }\n",
                                   false,
                                   cpp_wanted,
                                   24};

TEST(update_repair_cpp) {
    ASSERT_TRUE(ur_case_run(&cpp_case, false));
    PASS();
}

TEST(update_repair_cpp_parallel) {
    ASSERT_TRUE(ur_case_run(&cpp_case, true));
    PASS();
}

/* ── Java: an override of a kept base, and a kept override of the
 *    re-created class ─────────────────────────────────────────── */

static const ur_file_t java_files[] = {
    {"src/demo/Util.java", "package demo;\npublic class Util {\n"
                           "    public static int crop(int x) { return x - 1; }\n"
                           "    public static int keep(int x) { return x + 1; }\n}\n"},
    {"src/demo/Base.java", "package demo;\npublic class Base {\n"
                           "    public int run(int x) { return x; }\n}\n"},
    {"src/demo/Dep.java", "package demo;\npublic class Dep extends Base {\n    @Override\n"
                          "    public int run(int x) { return Util.crop(x); }\n}\n"},
    {"src/demo/Kid.java", "package demo;\npublic class Kid extends Dep {\n    @Override\n"
                          "    public int run(int x) { return x * 2; }\n}\n"},
};
static const char *const java_wanted[] = {
    "OVERRIDE urinc.src.demo.Dep.run>urinc.src.demo.Base.run\n",
    "OVERRIDE urinc.src.demo.Kid.run>urinc.src.demo.Dep.run\n", NULL};
static const ur_case_t java_case = {java_files,
                                    UR_COUNT(java_files),
                                    "src/demo/Util.java",
                                    "package demo;\npublic class Util {\n"
                                    "    public static int keep(int x) { return x + 1; }\n}\n",
                                    "src/demo/Pad%d.java",
                                    "package demo;\nclass Pad%d { int p() { return %d; } }\n",
                                    false,
                                    java_wanted,
                                    0};

TEST(update_repair_java) {
    ASSERT_TRUE(ur_case_run(&java_case, false));
    PASS();
}

TEST(update_repair_java_parallel) {
    ASSERT_TRUE(ur_case_run(&java_case, true));
    PASS();
}

/* ── C# ─────────────────────────────────────────────────────────── */

static const ur_file_t cs_files[] = {
    {"Util.cs", "namespace Demo {\n    public static class Util {\n"
                "        public static int Crop(int x) { return x - 1; }\n"
                "        public static int Keep(int x) { return x + 1; }\n    }\n}\n"},
    {"Base.cs", "namespace Demo {\n    public class Base {\n"
                "        public virtual int Run(int x) { return x; }\n    }\n}\n"},
    {"Dep.cs", "namespace Demo {\n    public class Dep : Base {\n"
               "        public override int Run(int x) { return Util.Crop(x); }\n    }\n}\n"},
};
static const char *const cs_wanted[] = {"OVERRIDE urinc.Dep.Dep.Run>urinc.Base.Base.Run\n", NULL};
static const ur_case_t cs_case = {cs_files,
                                  UR_COUNT(cs_files),
                                  "Util.cs",
                                  "namespace Demo {\n    public static class Util {\n"
                                  "        public static int Keep(int x) { return x + 1; }\n"
                                  "    }\n}\n",
                                  "Pad%d.cs",
                                  "namespace Demo {\n class Pad%d { int P() { return %d; } }\n}\n",
                                  false,
                                  cs_wanted,
                                  0};

TEST(update_repair_csharp) {
    ASSERT_TRUE(ur_case_run(&cs_case, false));
    PASS();
}

TEST(update_repair_csharp_parallel) {
    ASSERT_TRUE(ur_case_run(&cs_case, true));
    PASS();
}

/* ── TypeScript ─────────────────────────────────────────────────── */

static const ur_file_t ts_files[] = {
    {"src/util.ts", "export function crop(x: number): number {\n  return x - 1;\n}\n"
                    "export function keep(x: number): number {\n  return x + 1;\n}\n"},
    {"src/base.ts", "export class Base {\n  run(x: number): number {\n    return x;\n  }\n}\n"},
    {"src/dep.ts", "import { crop } from './util';\nimport { Base } from './base';\n"
                   "export class Dep extends Base {\n  run(x: number): number {\n"
                   "    return crop(x);\n  }\n}\n"},
};
static const char *const ts_wanted[] = {"OVERRIDE urinc.src.dep.Dep.run>urinc.src.base.Base.run\n",
                                        NULL};
static const ur_case_t ts_case = {ts_files,
                                  UR_COUNT(ts_files),
                                  "src/util.ts",
                                  "export function keep(x: number): number {\n  return x + 1;\n}\n",
                                  "src/pad%d.ts",
                                  "export function pad%d(): number {\n  return %d;\n}\n",
                                  false,
                                  ts_wanted,
                                  0};

TEST(update_repair_typescript) {
    ASSERT_TRUE(ur_case_run(&ts_case, false));
    PASS();
}

TEST(update_repair_typescript_parallel) {
    ASSERT_TRUE(ur_case_run(&ts_case, true));
    PASS();
}

/* ── PHP ────────────────────────────────────────────────────────── */

static const ur_file_t php_files[] = {
    {"src/Util.php", "<?php\nnamespace Demo;\nclass Util {\n"
                     "    public static function crop($x) { return $x - 1; }\n"
                     "    public static function keep($x) { return $x + 1; }\n}\n"},
    {"src/Base.php", "<?php\nnamespace Demo;\nclass Base {\n"
                     "    public function run($x) { return $x; }\n}\n"},
    {"src/Dep.php", "<?php\nnamespace Demo;\nclass Dep extends Base {\n"
                    "    public function run($x) { return Util::crop($x); }\n}\n"},
};
static const char *const php_wanted[] = {"OVERRIDE urinc.src.Dep.Dep.run>urinc.src.Base.Base.run\n",
                                         NULL};
static const ur_case_t php_case = {php_files,
                                   UR_COUNT(php_files),
                                   "src/Util.php",
                                   "<?php\nnamespace Demo;\nclass Util {\n"
                                   "    public static function keep($x) { return $x + 1; }\n}\n",
                                   "src/Pad%d.php",
                                   "<?php\nnamespace Demo;\nclass Pad%d { function p() { return "
                                   "%d; } }\n",
                                   false,
                                   php_wanted,
                                   0};

TEST(update_repair_php) {
    ASSERT_TRUE(ur_case_run(&php_case, false));
    PASS();
}

TEST(update_repair_php_parallel) {
    ASSERT_TRUE(ur_case_run(&php_case, true));
    PASS();
}

/* ── Go: the implicit interfaces. A body edit of the file that defines
 * Server re-creates Server: it satisfies a kept interface (IMPLEMENTS,
 * OVERRIDE through the kept interface's method set), calls through a field
 * typed in a kept package and through an embedded kept type, and the edited
 * file declares an interface that a kept type satisfies. The next case
 * re-parses another method file of the re-created type. ── */

#define GO_SERVER(area)                                                \
    "package app\n\nimport (\n\t\"demo/base\"\n\t\"demo/read\"\n)\n\n" \
    "type Closer interface {\n\tClose() int\n}\n\n"                    \
    "type Server struct {\n\t*base.Base\n\tread *read.Read\n}\n\n"     \
    "func (s *Server) Area() int { return " area " }\n\n"              \
    "func (s *Server) Sync() int { return s.read.Notify() + s.Ping() }\n"

static const ur_file_t go_files[] = {
    {"go.mod", "module demo\n\ngo 1.21\n"},
    {"shape/shape.go", "package shape\n\ntype Shape interface {\n\tArea() int\n}\n"},
    {"read/read.go",
     "package read\n\ntype Read struct{}\n\nfunc (r *Read) Notify() int { return 1 }\n"},
    {"base/base.go",
     "package base\n\ntype Base struct{}\n\nfunc (b *Base) Ping() int { return 2 }\n"},
    {"impl/impl.go",
     "package impl\n\ntype File struct{}\n\nfunc (f *File) Close() int { return 0 }\n"},
    {"app/server.go", GO_SERVER("1")},
};
static const char *const go_wanted[] = {"IMPLEMENTS urinc.app.Server>urinc.shape.Shape\n",
                                        "OVERRIDE urinc.app.Server.Area>urinc.shape.Shape.Area\n",
                                        "CALLS urinc.app.Server.Sync>urinc.read.Read.Notify\n",
                                        "CALLS urinc.app.Server.Sync>urinc.base.Base.Ping\n",
                                        "IMPLEMENTS urinc.impl.File>urinc.app.Closer\n",
                                        "OVERRIDE urinc.impl.File.Close>urinc.app.Closer.Close\n",
                                        NULL};
static const ur_case_t go_case = {
    go_files,       UR_COUNT(go_files), "app/server.go",
    GO_SERVER("2"), "pad/pad%d.go",     "package pad\n\nfunc Pad%d() int { return %d }\n",
    false,          go_wanted,          0};

TEST(update_repair_go) {
    ASSERT_TRUE(ur_case_run(&go_case, false));
    PASS();
}

TEST(update_repair_go_parallel) {
    ASSERT_TRUE(ur_case_run(&go_case, true));
    PASS();
}

/* A method file that reaches a type only its sibling imports (etcd:
 * `s.read.LinearizableReadNotify` in v3_server.go, the field and its import
 * in server.go). A body edit of server.go re-parses both files; a closure of
 * up to 8 files resolved each against its own imports, and sync.go imports
 * util, not read. The field's package lies under the type's own package
 * (server/etcdserver/read), so the type's scope records no identity for it
 * (the module-local spelling already names it) and nothing pulls it in. */
#define GO_SIB_SERVER(area)                          \
    "package app\n\nimport \"demo/app/read\"\n\n"    \
    "type Server struct {\n\tread *read.Read\n}\n\n" \
    "func (s *Server) Area() int { return " area " }\n"

static const ur_file_t go_sib_files[] = {
    {"go.mod", "module demo\n\ngo 1.21\n"},
    {"app/read/read.go",
     "package read\n\ntype Read struct{}\n\nfunc (r *Read) Notify() int { return 1 }\n"},
    {"util/util.go", "package util\n\nfunc Crop(x int) int { return x - 1 }\n"},
    {"app/server.go", GO_SIB_SERVER("1")},
    {"app/sync.go", "package app\n\nimport \"demo/util\"\n\n"
                    "func (s *Server) Sync() int { return s.read.Notify() + util.Crop(1) }\n"},
};
static const char *const go_sib_wanted[] = {
    "DEFINES_METHOD urinc.app.Server>urinc.app.Server.Sync\n",
    "CALLS urinc.app.Server.Sync>urinc.app.read.Read.Notify\n",
    "CALLS urinc.app.Server.Sync>urinc.util.Crop\n", NULL};
static const ur_case_t go_sib_case = {go_sib_files,
                                      UR_COUNT(go_sib_files),
                                      "app/server.go",
                                      GO_SIB_SERVER("2"),
                                      "pad/pad%d.go",
                                      "package pad\n\nfunc Pad%d() int { return %d }\n",
                                      false,
                                      go_sib_wanted,
                                      0};

TEST(update_repair_go_sibling_import) {
    ASSERT_TRUE(ur_case_run(&go_sib_case, false));
    PASS();
}

TEST(update_repair_go_sibling_import_parallel) {
    ASSERT_TRUE(ur_case_run(&go_sib_case, true));
    PASS();
}

/* ── C++: a re-resolved file reads an array member and calls a function
 *    pointer of a kept header; only the declared types tell the two apart ── */

static const ur_file_t cpp_field_files[] = {
    {"grid.hpp", "#pragma once\ntemplate <class T> struct Grid { T& operator()(int i); };\n"
                 "struct Plan { Grid<double> cells; void (*notify)(int); };\n"},
    {"box.hpp", "#pragma once\n#include \"grid.hpp\"\nstruct Box { Plan plan; int rest; };\n"},
    {"use.cpp", "#include \"box.hpp\"\ndouble read(Plan* p) { return p->cells(3); }\n"
                "void tell(Plan& p) { p.notify(1); }\nint left(Box& b) { return b.rest; }\n"},
};
static const char *const cpp_field_wanted[] = {"USAGE urinc.use.read>urinc.grid.Plan.cells\n",
                                               "CALLS urinc.use.tell>urinc.grid.Plan.notify\n",
                                               NULL};
static const ur_case_t cpp_field_case = {
    cpp_field_files,
    UR_COUNT(cpp_field_files),
    "box.hpp",
    "#pragma once\n#include \"grid.hpp\"\nstruct Box { Plan plan; long rest; };\n",
    "pad%d.cpp",
    "int pad%d() { return %d; }\n",
    false,
    cpp_field_wanted,
    0};

TEST(update_repair_cpp_member_types) {
    ASSERT_TRUE(ur_case_run(&cpp_field_case, false));
    PASS();
}

TEST(update_repair_cpp_member_types_parallel) {
    ASSERT_TRUE(ur_case_run(&cpp_field_case, true));
    PASS();
}

/* A re-resolved file that names the member of a kept base without an object: the
 * first index of a small project and its update take different routes. */
static const ur_file_t cpp_bare_files[] = {
    {"base.hpp", "#pragma once\nstruct Base { int total; };\n"},
    {"area.hpp", "#pragma once\nstruct Area { int total; };\n"},
    {"sum.hpp", "#pragma once\n#include \"base.hpp\"\n"
                "struct Sum : Base { int rest; int get() const; void put(); };\n"},
    {"sum.cpp", "#include \"sum.hpp\"\nint Sum::get() const { return total; }\n"
                "void Sum::put() { total = 1; }\n"},
};
static const char *const cpp_bare_wanted[] = {"USAGE urinc.sum.Sum.get>urinc.base.Base.total\n",
                                              "WRITES urinc.sum.Sum.put>urinc.base.Base.total\n",
                                              NULL};
static const ur_case_t cpp_bare_case = {
    cpp_bare_files,
    UR_COUNT(cpp_bare_files),
    "sum.hpp",
    "#pragma once\n#include \"base.hpp\"\n"
    "struct Sum : Base { long rest; int get() const; void put(); };\n",
    "pad%d.cpp",
    "int pad%d() { return %d; }\n",
    false,
    cpp_bare_wanted,
    0};

TEST(update_repair_cpp_bare_member) {
    ASSERT_TRUE(ur_case_run(&cpp_bare_case, false));
    PASS();
}

TEST(update_repair_cpp_bare_member_parallel) {
    ASSERT_TRUE(ur_case_run(&cpp_bare_case, true));
    PASS();
}

/* A data member gets another type in its header alone: the calls through it in the
 * unchanged source file follow. */
static const ur_file_t cpp_retype_files[] = {
    {"node.hpp", "#pragma once\nstruct Node { void run() {} };\nstruct Knot { void run() {} };\n"},
    {"list.hpp", "#pragma once\n#include \"node.hpp\"\nclass List { Node head; public: void go(); };\n"},
    {"list.cpp", "#include \"list.hpp\"\nvoid List::go() { head.run(); }\n"},
};
static const char *const cpp_retype_wanted[] = {
    "CALLS urinc.list.List.go>urinc.node.Knot.run\n", NULL};
static const ur_case_t cpp_retype_case = {
    cpp_retype_files,
    UR_COUNT(cpp_retype_files),
    "list.hpp",
    "#pragma once\n#include \"node.hpp\"\nclass List { Knot head; public: void go(); };\n",
    "pad%d.cpp",
    "int pad%d() { return %d; }\n",
    false,
    cpp_retype_wanted,
    0};

TEST(update_repair_cpp_member_retyped) {
    ASSERT_TRUE(ur_case_run(&cpp_retype_case, false));
    PASS();
}

TEST(update_repair_cpp_member_retyped_parallel) {
    ASSERT_TRUE(ur_case_run(&cpp_retype_case, true));
    PASS();
}

/* ── Rust: a trait implementation over a kept default (a removal falls
 *    back to a full rebuild in Rust, a re-typed definition repairs) ── */

static const ur_file_t rust_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
    {"src/lib.rs", "pub mod base;\npub mod dep;\npub mod util;\n"},
    {"src/util.rs", "pub fn crop(x: i32) -> i32 {\n    x - 1\n}\n"},
    {"src/base.rs", "pub trait Base {\n    fn run(&self, x: i32) -> i32 {\n        x\n    }\n}\n"},
    {"src/dep.rs",
     "pub struct S;\nimpl crate::base::Base for S {\n"
     "    fn run(&self, x: i32) -> i32 {\n        crate::util::crop(x) as i32\n    }\n"
     "}\n"},
};
static const char *const rust_wanted[] = {"OVERRIDE urinc.src.dep.S.run>urinc.src.base.Base.run\n",
                                          NULL};
static const ur_case_t rust_case = {rust_files,
                                    UR_COUNT(rust_files),
                                    "src/util.rs",
                                    "pub fn crop(x: i32) -> i64 {\n    (x - 1) as i64\n}\n",
                                    "src/pad%d.rs",
                                    "pub fn pad%d() -> i32 {\n    %d\n}\n",
                                    false,
                                    rust_wanted,
                                    0};

TEST(update_repair_rust) {
    ASSERT_TRUE(ur_case_run(&rust_case, false));
    PASS();
}

TEST(update_repair_rust_parallel) {
    ASSERT_TRUE(ur_case_run(&rust_case, true));
    PASS();
}

/* ── Rust: the file that defines a type is edited; its trait implementations
 *    stand next to the trait and in a third file, whose name is not ASCII
 *    and needs an escape in JSON ───────────────────────────────────── */

static const ur_file_t rust_impl_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
    {"src/lib.rs", "pub mod ext;\npub mod mark;\npub mod sender;\n"},
    {"src/sender.rs", "pub struct Sender;\nimpl Sender {\n    pub fn close(&self) {}\n}\n"},
    {"src/ext.rs", "pub trait Ext {\n    fn extra(&self) {}\n}\n"},
    {"src/mark.rs", "use crate::sender::Sender;\n\npub trait Mark {\n    fn mark(&self) {}\n}\n"
                    "impl Mark for Sender {\n    fn mark(&self) {}\n}\n"},
    {"src/gl\xc3\xbc" UR_QUOTE "e.rs", "use crate::ext::Ext;\nuse crate::sender::Sender;\n\n"
                                       "impl Ext for Sender {\n    fn extra(&self) {}\n}\n"},
};
static const char *const rust_impl_wanted[] = {
    "IMPLEMENTS urinc.src.sender.Sender>urinc.src.ext.Ext\n",
    "IMPLEMENTS urinc.src.sender.Sender>urinc.src.mark.Mark\n", NULL};
static const ur_case_t rust_impl_case = {
    rust_impl_files,
    UR_COUNT(rust_impl_files),
    "src/sender.rs",
    "pub struct Sender;\nimpl Sender {\n    pub fn close(&self) {}\n}\n// edited\n",
    "src/pad%d.rs",
    "pub fn pad%d() -> i32 {\n    %d\n}\n",
    false,
    rust_impl_wanted,
    0};

TEST(update_repair_rust_impl_in_other_file) {
    ASSERT_TRUE(ur_case_run(&rust_impl_case, false));
    PASS();
}

TEST(update_repair_rust_impl_in_other_file_parallel) {
    ASSERT_TRUE(ur_case_run(&rust_impl_case, true));
    PASS();
}

/* ── The order of equal candidates: a full index takes the first by path, and
 *    so must an update, though it reads the edited file apart from the rest ── */

/* Rust: five types have the method, the receiver's type is unknown. The edited
 * file holds the first of them. */
#define UR_TARGET "pub struct Target;\nimpl Target {\n    pub fn kind(&self) {}\n}\n"
static const ur_file_t name_order_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
    {"src/lib.rs", "pub mod a;\npub mod b;\npub mod c;\npub mod d;\npub mod run;\n"},
    {"src/a.rs", UR_TARGET},
    {"src/b.rs", UR_TARGET},
    {"src/c.rs", UR_TARGET},
    {"src/d.rs", UR_TARGET},
    {"src/run.rs", "pub fn run(target: &Unknown) {\n    target.kind();\n}\n"},
};
static const char *const name_order_wanted[] = {
    "CALLS urinc.src.run.run>urinc.src.a.Target.kind\n", NULL};
static const ur_case_t name_order_case = {
    name_order_files,
    UR_COUNT(name_order_files),
    "src/a.rs",
    "pub struct Target;\nimpl Target {\n    pub fn kind(&self) -> u8 {\n        1\n    }\n}\n",
    "src/pad%d.rs",
    "pub fn pad%d() -> i32 {\n    %d\n}\n",
    false,
    name_order_wanted,
    0};
/* Then the caller alone is edited: what the first update wrote has the highest
 * ids of the stored graph, and is still first by path. */
static const ur_file_t caller_edit = {
    "src/run.rs", "pub fn run(target: &Unknown) {\n    target.kind();\n}\n// edited\n"};

TEST(update_repair_keeps_candidate_order) {
    ASSERT_TRUE(ur_case_run(&name_order_case, false));
    PASS();
}

TEST(update_repair_keeps_candidate_order_parallel) {
    ASSERT_TRUE(ur_case_run(&name_order_case, true));
    PASS();
}

TEST(update_repair_keeps_candidate_order_after_update) {
    ASSERT_TRUE(ur_case_run_ex(&name_order_case, &caller_edit, false, false));
    PASS();
}

TEST(update_repair_keeps_candidate_order_after_update_parallel) {
    ASSERT_TRUE(ur_case_run_ex(&name_order_case, &caller_edit, true, false));
    PASS();
}

/* Kotlin: an import of a whole package stands for its first file; the edited
 * file is a later one of the package. */
static const ur_file_t package_order_files[] = {
    {"kt/main.kt", "package com.demo.app\n\nimport com.demo.util.*\n\nfun main() {\n"
                   "    helper2()\n}\n"},
    {"kt/util0.kt", "package com.demo.util\n\nfun helper0(): Int = 0\n"},
    {"kt/util1.kt", "package com.demo.util\n\nfun helper1(): Int = 1\n"},
    {"kt/util2.kt", "package com.demo.util\n\nfun helper2(): Int = 2\n"},
};
static const char *const package_order_wanted[] = {
    "IMPORTS urinc.kt.main.kt.__file__>urinc.kt.util0.kt.__file__\n", NULL};
static const ur_case_t package_order_case = {
    package_order_files,
    UR_COUNT(package_order_files),
    "kt/util2.kt",
    "package com.demo.util\n\nfun helper2(): Long = 2L\n",
    "pad/pad%d.kt",
    "package com.demo.pad\n\nfun pad%d(): Int = %d\n",
    false,
    package_order_wanted,
    0};

TEST(update_repair_keeps_package_file_order) {
    ASSERT_TRUE(ur_case_run(&package_order_case, false));
    PASS();
}

TEST(update_repair_keeps_package_file_order_parallel) {
    ASSERT_TRUE(ur_case_run(&package_order_case, true));
    PASS();
}

/* ── An import names a declaration: an edit that adds, takes away or moves the
 *    declared name changes the importer's edge, though the importer is not
 *    edited. The route is the update's choice ─────────────────────── */

#define UR_TWO_CLASSES "package com.x.dto;\n\npublic class Beta {}\n\nclass Late {}\n"
#define UR_ONE_CLASS "package com.x.dto;\n\npublic class Beta {}\n"
#define UR_LATE_EDGE "IMPORTS urinc.app.Main.java.__file__>urinc.dto.Beta.java.__file__\n"
#define UR_IMPORT_FILES(beta)                                                                    \
    {{"dto/Alpha.java", "package com.x.dto;\n\npublic class Alpha {}\n"},                       \
     {"dto/Beta.java", beta},                                                                    \
     {"app/Main.java", "package com.x.app;\n\nimport com.x.dto.Late;\n\npublic class Main {\n"   \
                       "    Late late;\n}\n"}}
static const ur_file_t import_add_files[] = UR_IMPORT_FILES(UR_ONE_CLASS);
static const ur_file_t import_remove_files[] = UR_IMPORT_FILES(UR_TWO_CLASSES);
static const char *const import_edge_wanted[] = {UR_LATE_EDGE, NULL};
static const char *const import_none_wanted[] = {NULL};
#define UR_IMPORT_CASE(files, edited, wanted)                                                    \
    {files, UR_COUNT(files), "dto/Beta.java", edited, "pad/Pad%d.java",                          \
     "package com.x.pad;\n\nclass Pad%d {\n    int v = %d;\n}\n", true, wanted, 0}
static const ur_case_t import_add_case =
    UR_IMPORT_CASE(import_add_files, UR_TWO_CLASSES, import_edge_wanted);
static const ur_case_t import_remove_case =
    UR_IMPORT_CASE(import_remove_files, UR_ONE_CLASS, import_none_wanted);
static const ur_case_t import_move_case =
    UR_IMPORT_CASE(import_remove_files,
                   "package com.x.moved;\n\npublic class Beta {}\n\nclass Late {}\n",
                   import_none_wanted);

TEST(update_repair_import_follows_the_declaration) {
    ASSERT_TRUE(ur_case_run(&import_add_case, false));
    ASSERT_TRUE(ur_case_run(&import_remove_case, false));
    ASSERT_TRUE(ur_case_run(&import_move_case, false));
    PASS();
}

TEST(update_repair_import_follows_the_declaration_parallel) {
    ASSERT_TRUE(ur_case_run(&import_add_case, true));
    ASSERT_TRUE(ur_case_run(&import_remove_case, true));
    ASSERT_TRUE(ur_case_run(&import_move_case, true));
    PASS();
}

/* ── Java: a field a base gains in another file takes over the uses of its
 *    name in the class that extends it, from a class the file imports ── */

#define UR_BASE(fields) "package com.x.a;\n\nclass Base {\n" fields "}\n"
static const ur_file_t base_field_files[] = {
    {"a/Base.java", UR_BASE("  int other;\n")},
    {"b/Extra.java", "package com.x.b;\n\npublic class Extra {\n  public int total;\n}\n"},
    {"b/More.java", "package com.x.b;\n\npublic class More {\n  public int total;\n}\n"},
    {"a/Main.java", "package com.x.a;\n\nimport com.x.b.Extra;\n\npublic class Main extends Base {\n"
                    "  int go() { return total; }\n}\n"}};
static const char *const base_field_wanted[] = {"USAGE urinc.a.Main.go>urinc.a.Base.total\n", NULL};
static const ur_case_t base_field_case = {base_field_files,
                                          UR_COUNT(base_field_files),
                                          "a/Base.java",
                                          UR_BASE("  int other;\n  int total;\n"),
                                          "pad/Pad%d.java",
                                          "package com.x.pad;\n\nclass Pad%d {\n    int v = %d;\n}\n",
                                          true,
                                          base_field_wanted,
                                          0};

TEST(update_repair_java_base_field) {
    ASSERT_TRUE(ur_case_run(&base_field_case, false));
    PASS();
}

TEST(update_repair_java_base_field_parallel) {
    ASSERT_TRUE(ur_case_run(&base_field_case, true));
    PASS();
}

/* ── Java: a message a .proto gains is the target of the import of the class
 *    generated from it ─────────────────────────────────────────── */

#define UR_PROTO(more)                                                                             \
    "syntax = \"proto3\";\noption java_package = \"com.x.proto\";\nmessage Order {\n  int32 id = " \
    "1;\n}\n" more
static const ur_file_t proto_files[] = {
    {"p/a.proto", UR_PROTO("")},
    {"p/b.proto", "syntax = \"proto3\";\noption java_package = \"com.x.proto\";\nmessage Other {\n"
                  "  int32 id = 1;\n}\n"},
    {"app/Main.java", "package com.x.app;\n\nimport com.x.proto.Late;\n\npublic class Main {\n"
                      "    Object one;\n}\n"}};
static const char *const proto_wanted[] = {"IMPORTS urinc.app.Main.java.__file__>urinc.p.a.proto.",
                                           NULL};
static const ur_case_t proto_case = {proto_files,
                                     UR_COUNT(proto_files),
                                     "p/a.proto",
                                     UR_PROTO("message Late {\n  int32 id = 1;\n}\n"),
                                     "pad/Pad%d.java",
                                     "package com.x.pad;\n\nclass Pad%d {\n    int v = %d;\n}\n",
                                     true,
                                     proto_wanted,
                                     0};
/* The importer is edited, the .proto is not: its package comes from the store. */
static const ur_case_t proto_kept_case = {
    proto_files,
    UR_COUNT(proto_files),
    "app/Main.java",
    "package com.x.app;\n\nimport com.x.proto.Order;\n\npublic class Main {\n    Object one;\n}\n",
    "pad/Pad%d.java",
    "package com.x.pad;\n\nclass Pad%d {\n    int v = %d;\n}\n",
    false,
    proto_wanted,
    20};

/* The package of a .proto or a Groovy file changes: an import in a file without
 * an edge into it finds the class now. The option can be new, and the file can
 * be nearer to the importer than the one that had the package before. */
#define UR_ORDER(head) "syntax = \"proto3\";\n" head "message Order {\n  int32 id = 1;\n}\n"
#define UR_OPTION(package) "option java_package = \"" package "\";\n"
#define UR_IMPORTER(name) \
    {"app/U.java", "package com.x.app;\n\nimport " name ";\n\npublic class U {\n}\n"}
static const ur_file_t option_files[] = {UR_IMPORTER("com.pr.Order"),
                                         {"p/o.proto", UR_ORDER(UR_OPTION("com.old"))}};
static const ur_file_t no_option_files[] = {UR_IMPORTER("com.pr.Order"),
                                            {"p/o.proto", UR_ORDER("package x.y;\n")}};
static const ur_file_t nearer_files[] = {UR_IMPORTER("com.pr.Order"),
                                         {"app/o.proto", UR_ORDER(UR_OPTION("com.old"))},
                                         {"p/o.proto", UR_ORDER(UR_OPTION("com.pr"))}};
static const ur_file_t groovy_files[] = {UR_IMPORTER("com.pr.Gr"),
                                         {"g/Gr.groovy", "package com.old\n\nclass Gr {\n}\n"}};
#define UR_IMPORT(target) "IMPORTS urinc.app.U.java.__file__>urinc." target ".__file__\n"
static const char *const option_wanted[] = {UR_IMPORT("p.o.proto"), NULL};
static const char *const nearer_wanted[] = {UR_IMPORT("app.o.proto"), NULL};
static const char *const groovy_wanted[] = {UR_IMPORT("g.Gr.groovy"), NULL};
#define UR_PACKAGE_CASE(files, name, edited, wanted)                                        \
    {files,  UR_COUNT(files),  name,                                                        \
     edited, "pad/Pad%d.java", "package com.x.pad;\n\nclass Pad%d {\n    int v = %d;\n}\n", \
     true,   wanted,           20}
static const ur_case_t package_cases[] = {
    UR_PACKAGE_CASE(option_files, "p/o.proto", UR_ORDER(UR_OPTION("com.pr")), option_wanted),
    UR_PACKAGE_CASE(no_option_files, "p/o.proto", UR_ORDER("package x.y;\n" UR_OPTION("com.pr")),
                    option_wanted),
    UR_PACKAGE_CASE(nearer_files, "app/o.proto", UR_ORDER(UR_OPTION("com.pr")), nearer_wanted),
    UR_PACKAGE_CASE(groovy_files, "g/Gr.groovy", "package com.pr\n\nclass Gr {\n}\n",
                    groovy_wanted)};

static bool ur_package_cases(bool parallel) {
    bool ok = true;
    for (int i = 0; i < UR_COUNT(package_cases); i++) {
        ok = ur_case_run(&package_cases[i], parallel) && ok;
    }
    return ok;
}

TEST(update_repair_package_of_another_language) {
    ASSERT_TRUE(ur_package_cases(false));
    PASS();
}

TEST(update_repair_package_of_another_language_parallel) {
    ASSERT_TRUE(ur_package_cases(true));
    PASS();
}

TEST(update_repair_java_generated_class) {
    ASSERT_TRUE(ur_case_run(&proto_case, false));
    ASSERT_TRUE(ur_case_run(&proto_kept_case, false));
    PASS();
}

TEST(update_repair_java_generated_class_parallel) {
    ASSERT_TRUE(ur_case_run(&proto_case, true));
    ASSERT_TRUE(ur_case_run(&proto_kept_case, true));
    PASS();
}

/* ── C#: the type of a member changes in one file, and a call elsewhere goes
 *    through that member. `Via` names neither the class of Prop nor its type,
 *    and a class nearer to it has a member of that name. ────────── */
#define UR_CS_TOOL(ns) "namespace N." ns ";\n\npublic class Tool\n{\n    public void Go() { }\n}\n"
#define UR_CS_MAKER                               \
    "namespace N.Mid;\n\npublic class Maker\n{\n" \
    "    public static Shown Make() { return null; }\n}\n"
#define UR_CS_NEAR \
    "namespace N.Use;\n\npublic class Near\n{\n    public int Prop { get; set; }\n}\n"
#define UR_CS_VIA                                               \
    "using N.Mid;\n\nnamespace N.Use;\n\npublic class Via\n{\n" \
    "    public void Call() { Maker.Make().Prop.Go(); }\n}\n"
#define UR_CS_SHOWN(ns) \
    "namespace N.Mid;\n\npublic class Shown\n{\n    public N." ns ".Tool Prop { get; set; }\n}\n"
#define UR_CS_CASE(files, name, edited, wanted)                                              \
    {files,  UR_COUNT(files), name,                                                          \
     edited, "pad/Pad%d.cs",  "namespace P%d;\n\npublic class Pad\n{\n    int v = %d;\n}\n", \
     true,   wanted,          20}
static const ur_file_t cs_via_files[] = {
    {"a/Alpha.cs", UR_CS_TOOL("Alpha")}, {"a/Zeta.cs", UR_CS_TOOL("Zeta")},
    {"m/Maker.cs", UR_CS_MAKER},         {"m/Shown.cs", UR_CS_SHOWN("Zeta")},
    {"u/Near.cs", UR_CS_NEAR},           {"u/Via.cs", UR_CS_VIA}};
static const char *const cs_via_wanted[] = {"CALLS urinc.u.Via.Via.Call>urinc.a.Alpha.Tool.Go\n",
                                            NULL};
static const ur_case_t cs_via_case =
    UR_CS_CASE(cs_via_files, "m/Shown.cs", UR_CS_SHOWN("Alpha"), cs_via_wanted);

/* The same when only a using or an alias of the member's file changes. */
#define UR_CS_NAMED(head) \
    head "\nnamespace N.Mid;\n\npublic class Shown\n{\n    public Tool Prop { get; set; }\n}\n"
#define UR_CS_NAMED_FILES(head)                                                 \
    {                                                                           \
        {"a/Alpha.cs", UR_CS_TOOL("Alpha")}, {"a/Zeta.cs", UR_CS_TOOL("Zeta")}, \
            {"m/Maker.cs", UR_CS_MAKER}, {"m/Shown.cs", UR_CS_NAMED(head)},     \
            {"u/Near.cs", UR_CS_NEAR}, {                                        \
            "u/Via.cs", UR_CS_VIA                                               \
        }                                                                       \
    }
static const ur_file_t cs_using_files[] = UR_CS_NAMED_FILES("using N.Zeta;\n");
static const ur_file_t cs_alias_files[] = UR_CS_NAMED_FILES("using Tool = N.Zeta.Tool;\n");
static const ur_case_t cs_using_case =
    UR_CS_CASE(cs_using_files, "m/Shown.cs", UR_CS_NAMED("using N.Alpha;\n"), cs_via_wanted);
static const ur_case_t cs_alias_case = UR_CS_CASE(
    cs_alias_files, "m/Shown.cs", UR_CS_NAMED("using Tool = N.Alpha.Tool;\n"), cs_via_wanted);

static bool ur_csharp_member_cases(bool parallel) {
    bool type = ur_case_run(&cs_via_case, parallel);
    bool named = ur_case_run(&cs_using_case, parallel);
    return ur_case_run(&cs_alias_case, parallel) && type && named;
}

TEST(update_repair_csharp_member_type) {
    ASSERT_TRUE(ur_csharp_member_cases(false));
    PASS();
}

TEST(update_repair_csharp_member_type_parallel) {
    ASSERT_TRUE(ur_csharp_member_cases(true));
    PASS();
}

/* ── C#: a parameter gets a default, or becomes `params`: a call that names
 *    neither class goes to the derived one's method from now on. Maker is the
 *    first file of the namespace, which `using N.L` links to ──── */
#define UR_CS_LOW(two, many)                                                          \
    "namespace N.L;\n\npublic class Low : N.T.Top\n{\n    public void Go(int a, " two \
    ") { }\n    public void Many(int a, " many ") { }\n}\n"
static const ur_file_t cs_param_files[] = {
    {"a/Maker.cs", "namespace N.L;\n\npublic class Maker\n{\n"
                   "    public static Low Make() { return null; }\n}\n"},
    {"l/Low.cs", UR_CS_LOW("int b, int c = 3", "int[] b")},
    {"t/Top.cs", "namespace N.T;\n\npublic class Top\n{\n    public void Go(int a) { }\n"
                 "    public void Many(int a) { }\n}\n"},
    {"u/Via.cs", "using N.L;\n\nnamespace N.Use;\n\npublic class Via\n{\n"
                 "    public void Call() { Maker.Make().Go(1); Maker.Make().Many(1); }\n}\n"}};
#define UR_CS_PARAM_CALL(target) "CALLS urinc.u.Via.Via.Call>urinc." target "\n"
static const char *const cs_default_wanted[] = {UR_CS_PARAM_CALL("l.Low.Low.Go"),
                                                UR_CS_PARAM_CALL("t.Top.Top.Many"), NULL};
static const char *const cs_params_wanted[] = {UR_CS_PARAM_CALL("l.Low.Low.Many"),
                                               UR_CS_PARAM_CALL("t.Top.Top.Go"), NULL};
#define UR_CS_PARAM_CASE(edited, wanted)                            \
    {cs_param_files,                                                \
     UR_COUNT(cs_param_files),                                      \
     "l/Low.cs",                                                    \
     edited,                                                        \
     "pad/Pad%d.cs",                                                \
     "namespace P%d;\n\npublic class Pad\n{\n    int v = %d;\n}\n", \
     true,                                                          \
     wanted,                                                        \
     20}
static const ur_case_t cs_default_case =
    UR_CS_PARAM_CASE(UR_CS_LOW("int b = 2, int c = 3", "int[] b"), cs_default_wanted);
static const ur_case_t cs_params_case =
    UR_CS_PARAM_CASE(UR_CS_LOW("int b, int c = 3", "params int[] b"), cs_params_wanted);

TEST(update_repair_csharp_parameters) {
    ASSERT_TRUE(ur_case_run(&cs_default_case, false) && ur_case_run(&cs_params_case, false));
    PASS();
}

TEST(update_repair_csharp_parameters_parallel) {
    ASSERT_TRUE(ur_case_run(&cs_default_case, true) && ur_case_run(&cs_params_case, true));
    PASS();
}

/* ── PHP: a function and a global variable of its name in one file share a QN, and the
 *    update reads one of the two labels back where a full index keeps the first. An
 *    edit of the calling file alone keeps the call ──────────────────── */

static const ur_file_t php_menu_files[] = {
    {"src/menu.php", "<?php\nfunction menu() {\n    return [1];\n}\n$menu = menu();\n"},
    {"src/show.php", "<?php\nfunction show() {\n    return menu();\n}\n"},
};
static const char *const php_menu_wanted[] = {"CALLS urinc.src.show.show>urinc.src.menu.menu\n",
                                              NULL};
static const ur_case_t php_menu_case = {
    php_menu_files,
    UR_COUNT(php_menu_files),
    "src/show.php",
    "<?php\nfunction show() {\n    $x = menu();\n    return $x;\n}\n",
    "src/Pad%d.php",
    "<?php\nnamespace Demo;\nclass Pad%d { function p() { return %d; } }\n",
    false,
    php_menu_wanted,
    0};

TEST(update_repair_php_function_beside_variable) {
    ASSERT_TRUE(ur_case_run(&php_menu_case, false));
    PASS();
}

TEST(update_repair_php_function_beside_variable_parallel) {
    ASSERT_TRUE(ur_case_run(&php_menu_case, true));
    PASS();
}

/* ── PHP: a call follows properties and parents through files its own file has no edge
 *    to: Leaf -> Mid -> Root, where Root's parent and property decide where Leaf's
 *    calls go, and $b->solo->conn, where Solo's property does. An edit of a type's
 *    property types or bases rebuilds, whether or not something inherits from it; an
 *    edit that leaves both is repaired ──────────────────────────── */

#define UR_PHP(ns, body) "<?php\nnamespace " ns ";\n" body "\n"
#define UR_PHP_CHAIN(root)                                                                     \
    {"src/One.php", UR_PHP("Demo\\A", "class One { public function ask() { return 1; }\n"      \
                                      "    public function up() { return 1; } }")},            \
        {"src/Two.php", UR_PHP("Demo\\B", "class Two { public function ask() { return 2; }\n"  \
                                          "    public function up() { return 2; } }")},        \
        {"src/Root.php", root},                                                                \
        {"src/Mid.php", UR_PHP("Demo\\D", "use Demo\\C\\Root;\nclass Mid extends Root {}")}, { \
        "src/Leaf.php", UR_PHP("Demo\\E", "use Demo\\D\\Mid;\nclass Leaf extends Mid {\n"      \
                                          "    public function viaProp() { return "            \
                                          "$this->conn->ask(); }\n"                            \
                                          "    public function viaParent() { return "          \
                                          "$this->up(); }\n}")                                 \
    }
#define UR_PHP_ROOT(parent, type)                                                  \
    UR_PHP("Demo\\C", "use Demo\\A\\One;\nuse Demo\\B\\Two;\nabstract class Root " \
                      "extends " parent " {\n    protected " type " $conn;\n}")

static const ur_file_t php_chain_files[] = {UR_PHP_CHAIN(UR_PHP_ROOT("One", "One"))};
static const char *const php_prop_wanted[] = {
    "CALLS urinc.src.Leaf.Leaf.viaProp>urinc.src.Two.Two.ask\n",
    "CALLS urinc.src.Leaf.Leaf.viaParent>urinc.src.One.One.up\n", NULL};
static const char *const php_parent_wanted[] = {
    "CALLS urinc.src.Leaf.Leaf.viaProp>urinc.src.One.One.ask\n",
    "CALLS urinc.src.Leaf.Leaf.viaParent>urinc.src.Two.Two.up\n", NULL};
#define UR_PHP_SOLO(type, body)                                              \
    UR_PHP("Demo\\F", "use Demo\\A\\One;\nuse Demo\\B\\Two;\nclass Solo {\n" \
                      "    public " type " $conn;\n"                         \
                      "    public function go() { " body "return $this->conn->ask(); }\n}")
#define UR_PHP_UNDER(parent) \
    UR_PHP("Demo\\F", "use Demo\\A\\One;\nuse Demo\\B\\Two;\nclass Under extends " parent " {}")
/* Call reaches Solo and Under only through Box's properties; nothing inherits from
 * either of the two. */
static const ur_file_t php_solo_files[] = {
    UR_PHP_CHAIN(UR_PHP_ROOT("One", "One")),
    {"src/Solo.php", UR_PHP_SOLO("One", "")},
    {"src/Under.php", UR_PHP_UNDER("One")},
    {"src/Box.php", UR_PHP("Demo\\G", "use Demo\\F\\Solo;\nuse Demo\\F\\Under;\nclass Box {\n"
                                      "    public Solo $solo;\n    public Under $under;\n}")},
    {"src/Call.php",
     UR_PHP("Demo\\H", "use Demo\\G\\Box;\nclass Call {\n"
                       "    public function prop(Box $b) { return $b->solo->conn->ask(); }\n"
                       "    public function base(Box $b) { return $b->under->up(); }\n}")}};
static const char *const php_solo_wanted[] = {
    "CALLS urinc.src.Solo.Solo.go>urinc.src.Two.Two.ask\n",
    "CALLS urinc.src.Call.Call.prop>urinc.src.Two.Two.ask\n",
    "CALLS urinc.src.Call.Call.base>urinc.src.One.One.up\n", NULL};
static const char *const php_under_wanted[] = {
    "CALLS urinc.src.Call.Call.prop>urinc.src.One.One.ask\n",
    "CALLS urinc.src.Call.Call.base>urinc.src.Two.Two.up\n", NULL};
static const char *const php_kept_wanted[] = {
    "CALLS urinc.src.Call.Call.prop>urinc.src.One.One.ask\n",
    "CALLS urinc.src.Call.Call.base>urinc.src.One.One.up\n", NULL};

#define UR_PHP_CASE(files, name, text, any, wanted)                           \
    {files,                                                                   \
     UR_COUNT(files),                                                         \
     name,                                                                    \
     text,                                                                    \
     "src/Pad%d.php",                                                         \
     "<?php\nnamespace Demo;\nclass Pad%d { function p() { return %d; } }\n", \
     any,                                                                     \
     wanted,                                                                  \
     0}

static const ur_case_t php_chain_cases[] = {
    UR_PHP_CASE(php_chain_files, "src/Root.php", UR_PHP_ROOT("One", "Two"), true, php_prop_wanted),
    UR_PHP_CASE(php_chain_files, "src/Root.php", UR_PHP_ROOT("Two", "One"), true,
                php_parent_wanted),
    UR_PHP_CASE(php_solo_files, "src/Solo.php", UR_PHP_SOLO("Two", ""), true, php_solo_wanted),
    UR_PHP_CASE(php_solo_files, "src/Under.php", UR_PHP_UNDER("Two"), true, php_under_wanted),
    UR_PHP_CASE(php_solo_files, "src/Solo.php", UR_PHP_SOLO("One", "$n = 1; "), false,
                php_kept_wanted)};

static bool ur_php_chain_cases(bool parallel) {
    bool ok = true;
    for (int i = 0; i < UR_COUNT(php_chain_cases); i++) {
        ok = ur_case_run(&php_chain_cases[i], parallel) && ok;
    }
    return ok;
}

TEST(update_repair_php_chain_of_parents) {
    ASSERT_TRUE(ur_php_chain_cases(false));
    PASS();
}

TEST(update_repair_php_chain_of_parents_parallel) {
    ASSERT_TRUE(ur_php_chain_cases(true));
    PASS();
}

/* ── Python: a changed signature rebuilds in full, so the graph is compared
 *    whatever the route ─────────────────────────────────────────── */

static const ur_file_t py_files[] = {
    {"pkg/__init__.py", ""},
    {"pkg/util.py", "def crop(x):\n    return x - 1\n\n\ndef keep(x):\n    return x + 1\n"},
    {"pkg/base.py", "class Base:\n    def run(self, x):\n        return x\n"},
    {"pkg/dep.py", "from pkg.util import crop\nfrom pkg.base import Base\n\n\nclass Dep(Base):\n"
                   "    def run(self, x):\n        return crop(x)\n"},
};
static const char *const py_wanted[] = {"OVERRIDE urinc.pkg.dep.Dep.run>urinc.pkg.base.Base.run\n",
                                        NULL};
static const ur_case_t py_case = {py_files,
                                  UR_COUNT(py_files),
                                  "pkg/util.py",
                                  "def crop(x, y=1):\n    return x - y\n\n\n"
                                  "def keep(x):\n    return x + 1\n",
                                  "pkg/pad%d.py",
                                  "def pad%d():\n    return %d\n",
                                  true,
                                  py_wanted,
                                  0};

TEST(update_repair_python) {
    ASSERT_TRUE(ur_case_run(&py_case, false));
    PASS();
}

TEST(update_repair_python_parallel) {
    ASSERT_TRUE(ur_case_run(&py_case, true));
    PASS();
}

/* ── Python and Rust: a comment and a statement in a body read one file again,
 *    alone. Its bases, decorators and types come from other files or from the
 *    file itself, under their own name or another ─────────────────── */

#define UR_PY_OWN(tail)                                                                        \
    "from .base import Base, deco\n\n\nclass Base:\n    def go(self):\n        return 9\n\n\n" \
    "def deco(f):\n    return f\n\n\nclass Own(Base):\n    pass\n\n\n@deco\ndef by_own():\n"   \
    "    return 1\n" tail
#define UR_PY_RENAMED(body)                                                                       \
    "from .base import Base as BB, deco as dd\nfrom . import base as b\n\n\nclass Renamed(BB):\n" \
    "    part: b.Base\n\n    def run(self, other: b.Base):\n        " body                        \
    "return other.go()\n\n\n@dd\ndef by_renamed():\n    return 1\n"
static const ur_file_t py_body_files[] = {
    {"pkg/__init__.py", ""},
    {"pkg/base.py", "class Base:\n    def go(self):\n        return 1\n\n\ndef deco(f):\n"
                    "    return f\n"},
    {"pkg/own.py", UR_PY_OWN("")},
    {"pkg/renamed.py", UR_PY_RENAMED("")},
    {"pkg/app.py", "from .own import Own\nfrom .renamed import Renamed\n\n\n"
                   "def run(o: Own, r: Renamed):\n    o.go()\n    return r.part.go()\n"},
};
static const char *const py_body_wanted[] = {
    "CALLS urinc.pkg.app.run>urinc.pkg.base.Base.go\n",
    "CALLS urinc.pkg.app.run>urinc.pkg.own.Base.go\n",
    "DECORATES urinc.pkg.own.by_own>urinc.pkg.own.deco\n",
    "DECORATES urinc.pkg.renamed.by_renamed>urinc.pkg.base.deco\n",
    "INHERITS urinc.pkg.own.Own>urinc.pkg.own.Base\n",
    "INHERITS urinc.pkg.renamed.Renamed>urinc.pkg.base.Base\n",
    NULL};
static const ur_case_t py_body_case = {py_body_files,
                                       UR_COUNT(py_body_files),
                                       "pkg/own.py",
                                       UR_PY_OWN("# one more line\n"),
                                       "pkg/pad%d.py",
                                       "def pad%d():\n    return %d\n",
                                       false,
                                       py_body_wanted,
                                       0};
static const ur_file_t py_body_then = {"pkg/renamed.py", UR_PY_RENAMED("x = 1\n        ")};

TEST(update_repair_python_body) {
    ASSERT_TRUE(ur_case_run_ex(&py_body_case, &py_body_then, false, false));
    PASS();
}

TEST(update_repair_python_body_parallel) {
    ASSERT_TRUE(ur_case_run_ex(&py_body_case, &py_body_then, true, false));
    PASS();
}

#define UR_RS_DEP(body)                                                                       \
    "use crate::base::Shape as Sh;\nuse crate::base::Base;\n\npub struct Dep {\n"             \
    "    pub part: Base,\n}\n\nimpl Sh for Dep {\n    fn area(&self) -> i32 {\n        " body \
    "self.part.size()\n    }\n}\n"
static const ur_file_t rust_body_files[] = {
    {"Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n"},
    {"src/lib.rs", "pub mod app;\npub mod base;\npub mod dep;\n"},
    {"src/base.rs", "pub trait Shape {\n    fn area(&self) -> i32;\n}\n\npub struct Base;\n"
                    "impl Base {\n    pub fn size(&self) -> i32 {\n        1\n    }\n}\n"},
    {"src/dep.rs", UR_RS_DEP("")},
    {"src/app.rs", "use crate::dep::Dep;\n\npub fn run(d: &Dep) -> i32 {\n"
                   "    d.part.size()\n}\n"},
};
static const char *const rust_body_wanted[] = {
    "CALLS urinc.src.app.run>urinc.src.base.Base.size\n",
    "IMPLEMENTS urinc.src.dep.Dep>urinc.src.base.Shape\n", NULL};
static const ur_case_t rust_body_case = {rust_body_files,
                                         UR_COUNT(rust_body_files),
                                         "src/dep.rs",
                                         UR_RS_DEP("// one more line\n        "),
                                         "src/pad%d.rs",
                                         "pub fn pad%d() -> i32 {\n    %d\n}\n",
                                         false,
                                         rust_body_wanted,
                                         0};
static const ur_file_t rust_body_then = {"src/dep.rs", UR_RS_DEP("let _x = 1;\n        ")};

TEST(update_repair_rust_body) {
    ASSERT_TRUE(ur_case_run_ex(&rust_body_case, &rust_body_then, false, false));
    PASS();
}

TEST(update_repair_rust_body_parallel) {
    ASSERT_TRUE(ur_case_run_ex(&rust_body_case, &rust_body_then, true, false));
    PASS();
}

/* ── Stand-in edges are read, never written ─────────────────────── */

static int ur_edge_count(cbm_store_t *store, const char *type) {
    sqlite3_stmt *st = NULL;
    int n = -1;
    if (sqlite3_prepare_v2(cbm_store_get_db(store), "SELECT count(*) FROM edges WHERE type = ?1",
                           -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    return n;
}

/* A stand-in edge between two stand-ins, and one from a stand-in to a node
 * the repair made, are both left out of the patch; an ordinary edge between
 * the same ends is written. Revert the patch's stand-in check and the second
 * one reaches the database. */
TEST(update_repair_standin_edges_are_not_written) {
    char *td = th_mktempdir("cbm_ur_standin");
    ASSERT_NOT_NULL(td);
    char dbpath[512];
    snprintf(dbpath, sizeof(dbpath), "%s/delta.db", td);
    cbm_store_t *store = cbm_store_open_path(dbpath);
    ASSERT_NOT_NULL(store);
    const char *proj = "urstandin";
    ASSERT_EQ(cbm_store_upsert_project(store, proj, td), CBM_STORE_OK);
    cbm_node_t base = {.project = proj,
                       .label = "Class",
                       .name = "Base",
                       .qualified_name = "urstandin.base.Base",
                       .file_path = "base.cc"};
    cbm_node_t other = {.project = proj,
                        .label = "Class",
                        .name = "Other",
                        .qualified_name = "urstandin.other.Other",
                        .file_path = "other.cc"};
    int64_t base_id = cbm_store_upsert_node(store, &base);
    int64_t other_id = cbm_store_upsert_node(store, &other);
    ASSERT_TRUE(base_id > 0 && other_id > 0);

    cbm_gbuf_t *gb = cbm_gbuf_new(proj, td);
    ASSERT_NOT_NULL(gb);
    int64_t max_db_id = cbm_delta_preseed(store, proj, gb);
    ASSERT_TRUE(max_db_id >= other_id);
    int64_t fresh =
        cbm_gbuf_upsert_node(gb, "Class", "Derived", "urstandin.dep.Derived", "dep.cc", 1, 3, "{}");
    ASSERT_TRUE(fresh > max_db_id);
    ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, base_id, other_id, "INHERITS", "{}") > 0);
    ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, fresh, base_id, "DEFINES_METHOD", "{}") > 0);
    ASSERT_EQ(cbm_gbuf_standin_edge_count(gb), 2);
    ASSERT_TRUE(cbm_gbuf_insert_edge(gb, fresh, base_id, "INHERITS", "{}") > 0);
    ASSERT_EQ(cbm_delta_patch(store, proj, gb, max_db_id, NULL, 0), 0);
    cbm_gbuf_free(gb);

    ASSERT_EQ(ur_edge_count(store, "DEFINES_METHOD"), 0);
    ASSERT_EQ(ur_edge_count(store, "INHERITS"), 1);
    cbm_store_close(store);
    th_rmtree(td);
    PASS();
}

/* A stand-in load that fails would lose the overrides of kept bases: the
 * repair declines to a full rebuild instead. */
TEST(update_repair_failed_standin_load_rebuilds) {
    ASSERT_TRUE(ur_case_run_ex(&java_case, NULL, false, true));
    PASS();
}

TEST(update_repair_failed_standin_load_rebuilds_parallel) {
    ASSERT_TRUE(ur_case_run_ex(&java_case, NULL, true, true));
    PASS();
}

/* TypeScript: what an index that is not read again passes on comes from its stored
 * imports. Without them the call would be lost, or a guess by its name. */
static const ur_file_t ts_index_files[] = {
    {"src/util.ts", "export function crop(x: number): number {\n  return x - 1;\n}\n"},
    {"src/other.ts", "export function cut(x: number): number {\n  return x;\n}\n"},
    {"src/lib/index.ts", "export { crop as cut } from '../util';\n"},
    {"src/app.ts", "import { cut } from './lib';\nexport function app(): number {\n"
                   "  return cut(1);\n}\n"},
};
static const char *const ts_index_wanted[] = {"CALLS urinc.src.app.app>urinc.src.util.crop\n", NULL};
static const ur_case_t ts_index_case = {ts_index_files,
                                        UR_COUNT(ts_index_files),
                                        "src/app.ts",
                                        "import { cut } from './lib';\n"
                                        "export function app(): number {\n  return cut(2);\n}\n",
                                        "src/pad%d.ts",
                                        "export function pad%d(): number { return %d; }\n",
                                        false,
                                        ts_index_wanted,
                                        0};

TEST(update_repair_failed_import_load_rebuilds) {
    ASSERT_TRUE(ur_case_run(&ts_index_case, false));
    ASSERT_TRUE(ur_case_run_ex(&ts_index_case, NULL, false, true));
    PASS();
}

TEST(update_repair_failed_import_load_rebuilds_parallel) {
    ASSERT_TRUE(ur_case_run(&ts_index_case, true));
    ASSERT_TRUE(ur_case_run_ex(&ts_index_case, NULL, true, true));
    PASS();
}

/* TypeScript: a member without a body changes its type behind an index that imports the
 * interface under another name, or its default. The files behind the index are read again:
 * what they do with the result leads elsewhere. */
#define UR_PORT(t)                                                \
    "export class A {\n  go(): number {\n    return 1;\n  }\n}\n" \
    "export class B {\n  go(): number {\n    return 2;\n  }\n}\n" \
    "export interface Port {\n  make(): " t ";\n}\n"              \
    "export default interface Dock {\n  make(): " t ";\n}\n"
static const ur_file_t ts_signature_files[] = {
    {"src/port.ts", UR_PORT("A")},
    {"src/lib/index.ts", "export { Port as P, default as D } from '../port';\n"},
    {"src/app.ts", "import { P as Q } from './lib';\nexport function app(p: Q): number {\n"
                   "  return p.make().go();\n}\n"},
    {"src/dflt.ts", "import { D } from './lib';\nexport function dflt(d: D): number {\n"
                    "  return d.make().go();\n}\n"},
};
static const char *const ts_signature_wanted[] = {
    "CALLS urinc.src.app.app>urinc.src.port.B.go\n",
    "CALLS urinc.src.app.app>urinc.src.port.Port.make\n",
    "CALLS urinc.src.dflt.dflt>urinc.src.port.B.go\n",
    "CALLS urinc.src.dflt.dflt>urinc.src.port.Dock.make\n", NULL};
static const ur_case_t ts_signature_case = {ts_signature_files,
                                            UR_COUNT(ts_signature_files),
                                            "src/port.ts",
                                            UR_PORT("B"),
                                            "src/pad%d.ts",
                                            "export function pad%d(): number { return %d; }\n",
                                            false,
                                            ts_signature_wanted,
                                            12};
#undef UR_PORT

TEST(update_repair_ts_signature_behind_an_index) {
    ASSERT_TRUE(ur_case_run(&ts_signature_case, false));
    PASS();
}

TEST(update_repair_ts_signature_behind_an_index_parallel) {
    ASSERT_TRUE(ur_case_run(&ts_signature_case, true));
    PASS();
}

/* TypeScript: an interface drops its own declaration of a method, and typed object literals in
 * other files override the one of its base then, in a file that is not read again: one with the
 * edited interface as its type, one behind an index, and one whose type only extends it. Two
 * classes of the same file exchange their methods, so that a literal without an edge gets one.
 * (A new signature makes the update a full index.) */
#define UR_TYPES(own, real, fake)                                        \
    "import { Root } from './root';\n"                                   \
    "export interface Store extends Root {\n  load(): void;" own "\n}\n" \
    "export class Real {\n  " real "() {}\n}\nexport class Fake {\n  " fake "() {}\n}\n"
static const ur_file_t ts_literal_files[] = {
    {"src/root.ts", "export interface Root {\n  save(): void;\n}\n"},
    {"src/store.ts", UR_TYPES("\n  save(): void;", "run", "stop")},
    {"src/lib/index.ts", "export { Store as Shop } from '../store';\n"},
    {"src/sub.ts", "import { Store } from './store';\nexport interface Sub extends Store {\n"
                   "  more(): void;\n}\n"},
    {"src/lit.ts", "import { Store } from './store';\n"
                   "export const lit: Store = {\n  save() {},\n  load() {},\n};\n"},
    {"src/shop.ts", "import { Shop } from './lib';\n"
                    "export const shop: Shop = {\n  save: () => {},\n};\n"},
    {"src/far.ts", "import { Sub } from './sub';\n"
                   "export const far: Sub = {\n  save() {},\n};\n"},
    {"src/real.ts", "import { Real } from './store';\n"
                    "export const real: Partial<Real> = {\n  stop() {},\n};\n"},
};
static const char *const ts_literal_wanted[] = {
    "OVERRIDE urinc.src.lit.save>urinc.src.root.Root.save\n",
    "OVERRIDE urinc.src.lit.load>urinc.src.store.Store.load\n",
    "OVERRIDE urinc.src.shop.save>urinc.src.root.Root.save\n",
    "OVERRIDE urinc.src.far.save>urinc.src.root.Root.save\n",
    "OVERRIDE urinc.src.real.stop>urinc.src.store.Real.stop\n",
    NULL};
static const ur_case_t ts_literal_case = {ts_literal_files,
                                          UR_COUNT(ts_literal_files),
                                          "src/store.ts",
                                          UR_TYPES("", "stop", "run"),
                                          "src/pad%d.ts",
                                          "export function pad%d(): number { return %d; }\n",
                                          false,
                                          ts_literal_wanted,
                                          24};
#undef UR_TYPES

/* Only the file of the literal is read again: its type, and the interface that the type extends
 * and that declares the method, stay as they are. */
static const char *const ts_literal_kept_wanted[] = {
    "OVERRIDE urinc.src.far.save>urinc.src.store.Store.save\n", NULL};
static const ur_case_t ts_literal_kept_case = {
    ts_literal_files,
    UR_COUNT(ts_literal_files),
    "src/far.ts",
    "import { Sub } from './sub';\nexport const far: Sub = {\n  save() {\n    return;\n  },\n};\n",
    "src/pad%d.ts",
    "export function pad%d(): number { return %d; }\n",
    false,
    ts_literal_kept_wanted,
    24};

TEST(update_repair_ts_typed_literal_alone) {
    ASSERT_TRUE(ur_case_run(&ts_literal_kept_case, false));
    PASS();
}

TEST(update_repair_ts_typed_literal_alone_parallel) {
    ASSERT_TRUE(ur_case_run(&ts_literal_kept_case, true));
    PASS();
}

TEST(update_repair_ts_typed_literal) {
    ASSERT_TRUE(ur_case_run(&ts_literal_case, false));
    PASS();
}

TEST(update_repair_ts_typed_literal_parallel) {
    ASSERT_TRUE(ur_case_run(&ts_literal_case, true));
    PASS();
}

/* Of the saved edges out of a node only those of the types asked for stand in. */
TEST(update_repair_saved_edges_stand_in_by_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/tmp");
    ASSERT_NOT_NULL(gb);
    int64_t from = cbm_gbuf_upsert_node(gb, "File", "a.ts", "p.a", "a.ts", 1, 1, "{}");
    ASSERT_TRUE(from > 0 &&
                cbm_gbuf_upsert_node(gb, "File", "b.ts", "p.b", "b.ts", 1, 1, "{}") > 0);
    char a[] = "p.a";
    char b[] = "p.b";
    char imports[] = "IMPORTS";
    char usage[] = "USAGE";
    char props[] = "{}";
    const cbm_delta_saved_edge_t saved[] = {{a, b, usage, props}, {a, b, imports, props}};
    cbm_delta_standin_src_t src;
    ASSERT_TRUE(cbm_delta_standin_src_init(&src, NULL, "p", saved, 2));
    static const char *const types[] = {"IMPORTS", NULL};
    int loaded = cbm_delta_load_standin_edges(&src, gb, types, &from, 1);
    int edges = cbm_gbuf_edge_count(gb);
    cbm_delta_standin_src_free(&src);
    cbm_gbuf_free(gb);
    ASSERT_EQ(loaded, 1);
    ASSERT_EQ(edges, 1);
    PASS();
}

/* The same edge as a stand-in and as a real one, in either order: the real
 * insert wins, and the edge gets written. */
TEST(update_repair_real_edge_unmarks_standin) {
    cbm_gbuf_t *gb = cbm_gbuf_new("urmark", "/tmp");
    ASSERT_NOT_NULL(gb);
    int64_t a = cbm_gbuf_upsert_node(gb, "Class", "A", "urmark.a.A", "a.cc", 1, 2, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Class", "B", "urmark.b.B", "b.cc", 1, 2, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Class", "C", "urmark.c.C", "c.cc", 1, 2, "{}");
    const cbm_gbuf_edge_t **edges = NULL;
    int n = 0;
    /* stand-in first, then the real edge */
    ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, a, b, "INHERITS", "{}") > 0);
    ASSERT_TRUE(cbm_gbuf_insert_edge(gb, a, b, "INHERITS", "{}") > 0);
    cbm_gbuf_find_edges_by_source_type(gb, a, "INHERITS", &edges, &n);
    ASSERT_EQ(n, 1);
    ASSERT_FALSE(cbm_gbuf_edge_is_standin(gb, edges[0]));
    /* the real edge first, then a stand-in */
    ASSERT_TRUE(cbm_gbuf_insert_edge(gb, c, b, "INHERITS", "{}") > 0);
    ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, c, b, "INHERITS", "{}") > 0);
    cbm_gbuf_find_edges_by_source_type(gb, c, "INHERITS", &edges, &n);
    ASSERT_EQ(n, 1);
    ASSERT_FALSE(cbm_gbuf_edge_is_standin(gb, edges[0]));
    ASSERT_EQ(cbm_gbuf_standin_edge_count(gb), 0);
    cbm_gbuf_free(gb);
    PASS();
}

/* ── C++: two equally near classes, the edited file has one of them ── */

static const ur_file_t tie_files[] = {
    {"a/node.h", "#pragma once\nstruct Node { void run() {} int left; };\n"},
    {"b/node.h", "#pragma once\nstruct Node { void run() {} int left; };\n"},
    {"c/x.h", "#pragma once\n#include \"b/node.h\"\n"},
    {"c/y.cpp", "#include \"x.h\"\nvoid g(Node& n) { n.run(); }\n"},
};
static const char *const tie_wanted[] = {"CALLS urinc.c.y.g>urinc.b.node.Node.run\n", NULL};
static const ur_case_t tie_case = {tie_files,
                                   UR_COUNT(tie_files),
                                   "a/node.h",
                                   "#pragma once\nstruct Node { void run() {} };\n",
                                   "pad/pad_%d.cc",
                                   "int pad%d(int x) { return x + %d; }\n",
                                   false,
                                   tie_wanted,
                                   24};

TEST(update_repair_cpp_equally_near_classes) {
    ASSERT_TRUE(ur_case_run(&tie_case, false));
    PASS();
}

TEST(update_repair_cpp_equally_near_classes_parallel) {
    ASSERT_TRUE(ur_case_run(&tie_case, true));
    PASS();
}

/* ── C++: a class private to an unchanged source file ───────────── */

static const ur_file_t private_files[] = {
    {"aa/entry.h", "#pragma once\nclass Entry { public: void store() {} };\n"},
    {"all.h", "#pragma once\n#include \"aa/entry.h\"\n"},
    {"cache.h", "#pragma once\nclass Cache { public: void put(int k); };\n"},
    {"cache.cpp", "#include \"cache.h\"\nnamespace { struct Entry { void store() {} }; }\n"
                  "void Cache::put(int k) { Entry e; e.store(); }\n"},
    {"use.cpp", "#include \"all.h\"\n#include \"cache.h\"\n"
                "void UseEntry(Entry& e) { e.store(); }\n"},
};
static const char *const private_wanted[] = {"CALLS urinc.use.UseEntry>urinc.aa.entry.Entry.store\n",
                                             NULL};
static const ur_case_t private_case = {private_files,
                                       UR_COUNT(private_files),
                                       "use.cpp",
                                       "#include \"all.h\"\n#include \"cache.h\"\n"
                                       "void UseEntry(Entry& e) { e.store(); /* again */ }\n",
                                       "pad/pad_%d.cc",
                                       "int pad%d(int x) { return x + %d; }\n",
                                       false,
                                       private_wanted,
                                       24};

TEST(update_repair_cpp_private_class) {
    ASSERT_TRUE(ur_case_run(&private_case, false));
    PASS();
}

TEST(update_repair_cpp_private_class_parallel) {
    ASSERT_TRUE(ur_case_run(&private_case, true));
    PASS();
}

/* ── C: a nearer copy of an included header goes and comes back ─── */

/* The include, and the call through it, follow the nearer copy. After each step
 * the updated graph is the one of a full index. */
static bool ur_nearer_header(bool parallel) {
    char repo[300];
    char dbdir[300];
    char inc_db[600];
    char full_db[600];
    char near_path[700];
    snprintf(repo, sizeof(repo), "%s", th_mktempdir("cbm-urinc"));
    snprintf(dbdir, sizeof(dbdir), "%s", th_mktempdir("cbm-urdb"));
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", dbdir);
    snprintf(near_path, sizeof(near_path), "%s/src/app/include/cfg.h", repo);
    static const char header[] = "struct cfg { int (*load)(int); };\n";
    bool ok =
        repo[0] && dbdir[0] && ur_write(repo, "include/cfg.h", header) &&
        ur_write(repo, "src/app/include/cfg.h", header) &&
        ur_write(repo, "src/app/core/main.c",
                 "#include <cfg.h>\nint start(struct cfg *c) { return c->load(1); }\n") &&
        ur_write(repo, "src/other/use.c",
                 "#include <cfg.h>\nint other(struct cfg *c) { return c->load(2); }\n");
    for (int i = 0; ok && i < UR_PADS; i++) {
        char name[64];
        char body[64];
        snprintf(name, sizeof(name), "pad/pad_%d.c", i);
        snprintf(body, sizeof(body), "int pad%d(void) { return %d; }\n", i, i);
        ok = ur_write(repo, name, body);
    }
    const char *old = getenv("CBM_WORKERS");
    char *saved = old ? strdup(old) : NULL;
    cbm_setenv("CBM_WORKERS", parallel ? "4" : "1", 1);
    static char inc_sig[UR_SIG_CAP];
    static char full_sig[UR_SIG_CAP];
    for (int step = 0; ok && step < 3; step++) {
        ok = step == 0 || (step == 1 ? cbm_unlink(near_path) == 0
                                     : ur_write(repo, "src/app/include/cfg.h", header));
        snprintf(full_db, sizeof(full_db), "%s/full%d.db", dbdir, step);
        ok = ok && ur_run(repo, inc_db, NULL) && ur_run(repo, full_db, NULL) &&
             ur_signature(inc_db, inc_sig, sizeof(inc_sig)) &&
             ur_signature(full_db, full_sig, sizeof(full_sig));
        const char *import = step == 1
                                 ? "IMPORTS urinc.src.app.core.main.c.__file__>"
                                   "urinc.include.cfg.h.__file__\n"
                                 : "IMPORTS urinc.src.app.core.main.c.__file__>"
                                   "urinc.src.app.include.cfg.h.__file__\n";
        const char *call = step == 1 ? "CALLS urinc.src.app.core.main.start>"
                                       "urinc.include.cfg.cfg.load\n"
                                     : "CALLS urinc.src.app.core.main.start>"
                                       "urinc.src.app.include.cfg.cfg.load\n";
        if (ok && (strcmp(inc_sig, full_sig) != 0 || !strstr(full_sig, import) ||
                   !strstr(full_sig, call))) {
            fprintf(stderr, "  [nearer header, step %d%s] updated:\n%s  full:\n%s", step,
                    parallel ? " parallel" : "", inc_sig, full_sig);
            ok = false;
        }
    }
    if (saved) {
        cbm_setenv("CBM_WORKERS", saved, 1);
        free(saved);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    th_rmtree(repo);
    th_rmtree(dbdir);
    return ok;
}

TEST(update_repair_nearer_header) {
    ASSERT_TRUE(ur_nearer_header(false));
    PASS();
}

TEST(update_repair_nearer_header_parallel) {
    ASSERT_TRUE(ur_nearer_header(true));
    PASS();
}

/* The search behind the imports takes its stand-ins out when it is done: every one of
 * them and nothing else, and the same edge can stand in again, with its properties. */
TEST(update_repair_dropped_standins_leave_real_edges) {
    static const char named[] = "{\"local_name\":\"x\"}";
    cbm_gbuf_t *gb = cbm_gbuf_new("p", "/repo");
    ASSERT_NOT_NULL(gb);
    int64_t a = cbm_gbuf_upsert_node(gb, "File", "a", "p.a", "a.ts", 1, 1, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "File", "b", "p.b", "b.ts", 1, 1, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "File", "c", "p.c", "c.ts", 1, 1, "{}");
    int64_t real = cbm_gbuf_insert_edge(gb, a, b, "IMPORTS", named);
    ASSERT_TRUE(real > 0);
    for (int round = 0; round < 2; round++) {
        ASSERT_EQ(cbm_gbuf_insert_standin_edge(gb, a, b, "IMPORTS", named), real);
        ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, a, c, "IMPORTS", named) > 0);
        ASSERT_TRUE(cbm_gbuf_insert_standin_edge(gb, c, b, "IMPORTS", named) > 0);
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, c, "IMPORTS", &edges, &count), 0);
        ASSERT_EQ(count, 1);
        ASSERT_STR_EQ(edges[0]->properties_json, named);
        cbm_gbuf_drop_standin_edges(gb);
        ASSERT_EQ(cbm_gbuf_standin_edge_count(gb), 0);
        ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);
        ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, a, "IMPORTS", &edges, &count), 0);
        ASSERT_EQ(count, 1);
        ASSERT_EQ(edges[0]->id, real);
    }
    cbm_gbuf_free(gb);
    PASS();
}

/* ── Edges between functions alike, whatever file was touched ───────
 * Which pairs a full index writes depends on every fingerprint of the project:
 * ten per function, none out of a bucket of more than 200. Only bodies change: a
 * new name in a Python module makes the whole project anew. */

#define UR_CLONE_BODY(name, v, extra)                                                              \
    "def " name "(" v "):\n"                                                                       \
    "    if " v ".name == '':\n        raise ValueError('name')\n"                                 \
    "    if len(" v ".name) > 100:\n        raise ValueError('long')\n"                            \
    "    if " v ".age < 0:\n        raise ValueError('age')\n"                                     \
    "    if " v ".age > 200:\n        raise ValueError('old')\n"                                   \
    "    for tag in " v ".tags:\n        if tag == '':\n            raise ValueError('t')\n" extra \
    "    return None\n"

#define UR_MORE_CHECKS                                                               \
    "    while len(u.parts) > 3:\n        u.parts = [p * 2 for p in u.parts if p]\n" \
    "    with open(u.path) as h:\n        u.text = h.read() + str(u.size - 4)\n"     \
    "    u.total = {k: v + 1 for k, v in u.items()}\n"                               \
    "    u.call = lambda a, b: (a and b) or not a\n"

static const ur_file_t alike_files[] = {
    {"a/users.py", UR_CLONE_BODY("check_user", "u", "") "\n\ndef other():\n    return 1\n"},
    {"b/orders.py", UR_CLONE_BODY("check_order", "o", "")},
    {"c/items.py", "def check_item(i):\n    return i\n"},
};
#define UR_ALIKE_PAD "def pad_%d():\n    return %d\n"

/* The file of one function of the pair is re-parsed, the other is not. */
static const char *const alike_kept_wanted[] = {
    "SIMILAR_TO urinc.a.users.check_user>urinc.b.orders.check_order "
    "{\"jaccard\":1.000,\"same_file\":false}\n",
    NULL};
static const ur_case_t alike_kept_case = {
    alike_files,
    UR_COUNT(alike_files),
    "a/users.py",
    UR_CLONE_BODY("check_user", "u", "") "\n\ndef other():\n    return 2\n",
    "pads/p%d.py",
    UR_ALIKE_PAD,
    false,
    alike_kept_wanted,
    0};
TEST(update_repair_similar_kept) {
    ASSERT_TRUE(ur_case_run(&alike_kept_case, false));
    PASS();
}
TEST(update_repair_similar_kept_parallel) {
    ASSERT_TRUE(ur_case_run(&alike_kept_case, true));
    PASS();
}

/* A definition only typed rules reach has no pair, with a fingerprint or not. */
TEST(update_repair_similar_typed_only) {
    static const char *const marked[] = {"check_order", NULL};
    static const char *const none[] = {NULL};
    ur_case_t c = alike_kept_case;
    c.wanted = none;
    cbm_extract_test_mark_typed_only(marked);
    bool one = ur_case_run(&c, false);
    bool four = ur_case_run(&c, true);
    cbm_extract_test_mark_typed_only(NULL);
    ASSERT_TRUE(one);
    ASSERT_TRUE(four);
    PASS();
}

/* A third function becomes like the two: pairs with unchanged functions. */
static const char *const alike_new_wanted[] = {
    "SIMILAR_TO urinc.a.users.check_user>urinc.c.items.check_item ",
    "SIMILAR_TO urinc.b.orders.check_order>urinc.c.items.check_item ", NULL};
static const ur_case_t alike_new_case = {alike_files,
                                         UR_COUNT(alike_files),
                                         "c/items.py",
                                         UR_CLONE_BODY("check_item", "i", ""),
                                         "pads/p%d.py",
                                         UR_ALIKE_PAD,
                                         false,
                                         alike_new_wanted,
                                         0};
/* Then one of them becomes something else: its pairs go, the third stays. */
static const ur_file_t alike_changed = {
    "a/users.py",
    UR_CLONE_BODY("check_user", "u", UR_MORE_CHECKS) "\n\ndef other():\n    return 1\n"};
TEST(update_repair_similar_new) {
    ASSERT_TRUE(ur_case_run(&alike_new_case, false));
    PASS();
}
TEST(update_repair_similar_new_parallel) {
    ASSERT_TRUE(ur_case_run(&alike_new_case, true));
    PASS();
}
static const char *const alike_changed_wanted[] = {
    "SIMILAR_TO urinc.b.orders.check_order>urinc.c.items.check_item ", NULL};
static const ur_case_t alike_changed_case = {alike_files,
                                             UR_COUNT(alike_files),
                                             "c/items.py",
                                             UR_CLONE_BODY("check_item", "i", ""),
                                             "pads/p%d.py",
                                             UR_ALIKE_PAD,
                                             false,
                                             alike_changed_wanted,
                                             0};
TEST(update_repair_similar_changed) {
    ASSERT_TRUE(ur_case_run_ex(&alike_changed_case, &alike_changed, false, false));
    PASS();
}
TEST(update_repair_similar_changed_parallel) {
    ASSERT_TRUE(ur_case_run_ex(&alike_changed_case, &alike_changed, true, false));
    PASS();
}

/* `count` functions alike, numbered, as one file's text. */
static const char *ur_alike_text(int count) {
    enum { TEXTS = 2, TEXT_CAP = 1 << 17 };
    static char texts[TEXTS][TEXT_CAP];
    static int turn;
    char *text = texts[turn++ % TEXTS];
    size_t used = 0;
    text[0] = '\0';
    for (int i = 0; i < count; i++) {
        int w =
            snprintf(text + used, TEXT_CAP - used, UR_CLONE_BODY("check_%03d", "u", "") "\n", i);
        if (w <= 0 || used + (size_t)w >= TEXT_CAP) {
            return NULL;
        }
        used += (size_t)w;
    }
    return text;
}

/* `before` functions alike in one file and `after` in another, by name; the edit
 * makes one more between them. Neither file is re-parsed. */
static bool ur_alike_many(int before, int after, const char *const *wanted, bool parallel) {
    const ur_file_t files[] = {{"a/many.py", ur_alike_text(before)},
                               {"b/one.py", "def check_one(u):\n    return u\n"},
                               {"c/more.py", after ? ur_alike_text(after) : "MORE = 0\n"}};
    const ur_case_t c = {files,
                         UR_COUNT(files),
                         "b/one.py",
                         UR_CLONE_BODY("check_one", "u", ""),
                         "pads/p%d.py",
                         UR_ALIKE_PAD,
                         false,
                         wanted,
                         0};
    return files[0].content && files[2].content && ur_case_run(&c, parallel);
}
/* The new one takes the place of another among the ten of a function before it. */
static const char *const alike_ten_wanted[] = {
    "SIMILAR_TO urinc.a.many.check_025>urinc.b.one.check_one ",
    "SIMILAR_TO urinc.a.many.check_025>urinc.c.more.check_004 ", NULL};
TEST(update_repair_similar_ten_per_function) {
    ASSERT_TRUE(ur_alike_many(30, 30, alike_ten_wanted, false));
    PASS();
}
TEST(update_repair_similar_ten_per_function_parallel) {
    ASSERT_TRUE(ur_alike_many(30, 30, alike_ten_wanted, true));
    PASS();
}
/* The function 201 of a kind: none of them has a pair any more. */
static const char *const alike_none_wanted[] = {"edges ", NULL};
TEST(update_repair_similar_full_bucket) {
    ASSERT_TRUE(ur_alike_many(200, 0, alike_none_wanted, false));
    PASS();
}
TEST(update_repair_similar_full_bucket_parallel) {
    ASSERT_TRUE(ur_alike_many(200, 0, alike_none_wanted, true));
    PASS();
}

/* SEMANTICALLY_RELATED edges of unchanged functions outlive the repair of their
 * files; those of a changed function go until the next full index. */
#define UR_RECORD(kind, loop, leave)                                                              \
    "def normalize_" kind "_record(record: dict, table: dict) -> dict:\n"                         \
    "    \"\"\"Normalize a " kind " record by sanitizing fields and looking up defaults.\"\"\"\n" \
    "    result = {}\n    name = sanitize(record.get('name', ''))\n"                              \
    "    email = sanitize(record.get('email', ''))\n    role = lookup(table, name)\n"             \
    "    " loop ":\n        result['name'] = name\n        result['email'] = email\n"             \
    "        result['role'] = role\n        audit_log('normalized record')\n" leave               \
    "    return result\n\n\n"
#define UR_RECORD_TOOLS                                                              \
    "def sanitize(value: str) -> str:\n    return value.strip().lower()\n\n\n"       \
    "def lookup(table: dict, key: str) -> str:\n    return table.get(key, '')\n\n\n" \
    "def audit_log(message: str) -> None:\n    print(message)\n\n\n"
#define UR_RECORD_USES "from tools import sanitize, lookup, audit_log\n\n\n"
#define UR_RECORD_EXTRA(value) "def extra():\n" value "\n\n\n"
#define UR_RECORD_USER UR_RECORD("user", "if name and email", "")
#define UR_RECORD_ACCOUNT UR_RECORD("account", "while name and email", "        break\n")
#define UR_RECORD_MEMBER UR_RECORD("member", "for _ in range(1)", "        continue\n")

static bool ur_related(const char *db_path, char *out, size_t n) {
    sqlite3 *db = NULL;
    sqlite3_stmt *stmt = NULL;
    bool ok = sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
              sqlite3_prepare_v2(db,
                                 "SELECT coalesce(group_concat(line, '\n'), '') FROM (SELECT"
                                 " s.name || '>' || t.name || ' ' || e.properties AS line"
                                 " FROM edges e JOIN nodes s ON s.id=e.source_id JOIN nodes t ON"
                                 " t.id=e.target_id WHERE e.type = 'SEMANTICALLY_RELATED'"
                                 " ORDER BY 1)",
                                 -1, &stmt, NULL) == SQLITE_OK &&
              sqlite3_step(stmt) == SQLITE_ROW;
    if (ok) {
        int w = snprintf(out, n, "%s", (const char *)sqlite3_column_text(stmt, 0));
        ok = w >= 0 && (size_t)w < n;
    }
    sqlite3_finalize(stmt);
    sqlite3_close(db);
    return ok;
}

/* Index, write `name`, update: the related edges before and after. */
static bool ur_related_run(const char *name, const char *content, char *before, char *after,
                           size_t n) {
    char repo[300];
    char db[600];
    snprintf(repo, sizeof(repo), "%s", th_mktempdir("cbm-urrel"));
    snprintf(db, sizeof(db), "%s", th_mktempdir("cbm-urreldb"));
    char db_file[700];
    snprintf(db_file, sizeof(db_file), "%s/r.db", db);
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    bool ok =
        repo[0] && db[0] && ur_write(repo, "tools.py", UR_RECORD_TOOLS) &&
        ur_write(repo, "one.py",
                 UR_RECORD_USES UR_RECORD_EXTRA("    return 1") UR_RECORD_USER UR_RECORD_ACCOUNT) &&
        ur_write(repo, "two.py", UR_RECORD_USES UR_RECORD_MEMBER) && ur_run(repo, db_file, NULL) &&
        ur_related(db_file, before, n) && ur_write(repo, name, content) &&
        ur_run(repo, db_file, &route) && route == CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR &&
        ur_related(db_file, after, n);
    th_rmtree(repo);
    th_rmtree(db);
    return ok;
}

enum { UR_RELATED_CAP = 4096 };

TEST(update_repair_related_kept) {
    char before[UR_RELATED_CAP];
    char after[UR_RELATED_CAP];
    /* The function above them grows: both others move, neither changes. */
    ASSERT_TRUE(ur_related_run("one.py",
                               UR_RECORD_USES UR_RECORD_EXTRA("    a = 1\n    return a")
                                   UR_RECORD_USER UR_RECORD_ACCOUNT,
                               before, after, sizeof(before)));
    ASSERT_NOT_NULL(strstr(before, "normalize_account_record>normalize_user_record"));
    ASSERT_NOT_NULL(strstr(before, "normalize_member_record"));
    ASSERT_STR_EQ(before, after);
    PASS();
}

TEST(update_repair_related_changed) {
    char before[UR_RELATED_CAP];
    char after[UR_RELATED_CAP];
    ASSERT_TRUE(ur_related_run(
        "one.py",
        UR_RECORD_USES UR_RECORD_EXTRA(
            "    return 1") "def normalize_user_record(record: dict, table: dict) -> dict:\n"
                            "    return record\n\n\n" UR_RECORD_ACCOUNT,
        before, after, sizeof(before)));
    ASSERT_NOT_NULL(strstr(before, "normalize_user_record"));
    ASSERT_NULL(strstr(after, "normalize_user_record"));
    ASSERT_NOT_NULL(strstr(after, "normalize_account_record"));
    PASS();
}

SUITE(update_repair) {
    RUN_TEST(update_repair_cpp_equally_near_classes);
    RUN_TEST(update_repair_cpp_equally_near_classes_parallel);
    RUN_TEST(update_repair_cpp_private_class);
    RUN_TEST(update_repair_cpp_private_class_parallel);
    RUN_TEST(update_repair_nearer_header);
    RUN_TEST(update_repair_nearer_header_parallel);
    RUN_TEST(update_repair_standin_edges_are_not_written);
    RUN_TEST(update_repair_real_edge_unmarks_standin);
    RUN_TEST(update_repair_dropped_standins_leave_real_edges);
    RUN_TEST(update_repair_failed_standin_load_rebuilds);
    RUN_TEST(update_repair_failed_standin_load_rebuilds_parallel);
    RUN_TEST(update_repair_failed_import_load_rebuilds);
    RUN_TEST(update_repair_failed_import_load_rebuilds_parallel);
    RUN_TEST(update_repair_ts_signature_behind_an_index);
    RUN_TEST(update_repair_ts_signature_behind_an_index_parallel);
    RUN_TEST(update_repair_ts_typed_literal);
    RUN_TEST(update_repair_ts_typed_literal_parallel);
    RUN_TEST(update_repair_ts_typed_literal_alone);
    RUN_TEST(update_repair_ts_typed_literal_alone_parallel);
    RUN_TEST(update_repair_saved_edges_stand_in_by_type);
    RUN_TEST(update_repair_cpp);
    RUN_TEST(update_repair_cpp_parallel);
    RUN_TEST(update_repair_cpp_member_types);
    RUN_TEST(update_repair_cpp_member_types_parallel);
    RUN_TEST(update_repair_cpp_bare_member);
    RUN_TEST(update_repair_cpp_bare_member_parallel);
    RUN_TEST(update_repair_cpp_member_retyped);
    RUN_TEST(update_repair_cpp_member_retyped_parallel);
    RUN_TEST(update_repair_java);
    RUN_TEST(update_repair_java_parallel);
    RUN_TEST(update_repair_csharp);
    RUN_TEST(update_repair_csharp_parallel);
    RUN_TEST(update_repair_typescript);
    RUN_TEST(update_repair_typescript_parallel);
    RUN_TEST(update_repair_php);
    RUN_TEST(update_repair_php_parallel);
    RUN_TEST(update_repair_php_function_beside_variable);
    RUN_TEST(update_repair_php_function_beside_variable_parallel);
    RUN_TEST(update_repair_php_chain_of_parents);
    RUN_TEST(update_repair_php_chain_of_parents_parallel);
    RUN_TEST(update_repair_go);
    RUN_TEST(update_repair_go_parallel);
    RUN_TEST(update_repair_go_sibling_import);
    RUN_TEST(update_repair_go_sibling_import_parallel);
    RUN_TEST(update_repair_rust);
    RUN_TEST(update_repair_rust_parallel);
    RUN_TEST(update_repair_rust_impl_in_other_file);
    RUN_TEST(update_repair_rust_impl_in_other_file_parallel);
    RUN_TEST(update_repair_keeps_candidate_order);
    RUN_TEST(update_repair_keeps_candidate_order_parallel);
    RUN_TEST(update_repair_keeps_candidate_order_after_update);
    RUN_TEST(update_repair_keeps_candidate_order_after_update_parallel);
    RUN_TEST(update_repair_keeps_package_file_order);
    RUN_TEST(update_repair_keeps_package_file_order_parallel);
    RUN_TEST(update_repair_import_follows_the_declaration);
    RUN_TEST(update_repair_import_follows_the_declaration_parallel);
    RUN_TEST(update_repair_java_base_field);
    RUN_TEST(update_repair_java_base_field_parallel);
    RUN_TEST(update_repair_package_of_another_language);
    RUN_TEST(update_repair_package_of_another_language_parallel);
    RUN_TEST(update_repair_java_generated_class);
    RUN_TEST(update_repair_java_generated_class_parallel);
    RUN_TEST(update_repair_csharp_member_type);
    RUN_TEST(update_repair_csharp_member_type_parallel);
    RUN_TEST(update_repair_csharp_parameters);
    RUN_TEST(update_repair_csharp_parameters_parallel);
    RUN_TEST(update_repair_python);
    RUN_TEST(update_repair_python_parallel);
    RUN_TEST(update_repair_python_body);
    RUN_TEST(update_repair_python_body_parallel);
    RUN_TEST(update_repair_rust_body);
    RUN_TEST(update_repair_rust_body_parallel);
    RUN_TEST(update_repair_similar_kept);
    RUN_TEST(update_repair_similar_kept_parallel);
    RUN_TEST(update_repair_similar_typed_only);
    RUN_TEST(update_repair_similar_new);
    RUN_TEST(update_repair_similar_new_parallel);
    RUN_TEST(update_repair_similar_changed);
    RUN_TEST(update_repair_similar_changed_parallel);
    RUN_TEST(update_repair_similar_ten_per_function);
    RUN_TEST(update_repair_similar_ten_per_function_parallel);
    RUN_TEST(update_repair_similar_full_bucket);
    RUN_TEST(update_repair_similar_full_bucket_parallel);
    RUN_TEST(update_repair_related_kept);
    RUN_TEST(update_repair_related_changed);
}
