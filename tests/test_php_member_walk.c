/*
 * test_php_member_walk.c — PHP on the shared member lookup (lsp/member_walk.h),
 * and the PHP imports the engine reads (slice B4, at the end).
 *
 * Each fixture is indexed through the real pipeline twice: as it is (fewer than
 * 50 files: the sequential resolver) and padded past 50 files (the parallel
 * resolver); both must give the same CALLS edge. A comment that says "php:"
 * names the method PHP runs: that fixture was run with php 8.4 (docker
 * php:8.4-cli-bookworm, script on stdin). The others follow the language's rules.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include <mcp/mcp.h>
#include <store/store.h>
#include <pipeline/pipeline.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct {
    const char *name;
    const char *content;
} PmwFile;

typedef struct {
    char tmpdir[256];
    char dbpath[512];
    char *project;
    cbm_mcp_server_t *srv;
    cbm_store_t *store;
} PmwProj;

enum { PMW_PAD = 52, PMW_FILES_MAX = 80 };

static void pmw_close(PmwProj *p) {
    if (p->store) {
        cbm_store_close(p->store);
    }
    if (p->srv) {
        cbm_mcp_server_free(p->srv);
    }
    free(p->project);
    if (p->tmpdir[0]) {
        th_rmtree(p->tmpdir);
    }
    if (p->dbpath[0]) {
        unlink(p->dbpath);
        char side[600];
        snprintf(side, sizeof(side), "%s-wal", p->dbpath);
        unlink(side);
        snprintf(side, sizeof(side), "%s-shm", p->dbpath);
        unlink(side);
    }
    memset(p, 0, sizeof(*p));
}

/* Write the files (plus PMW_PAD Python files when padded) and index them. */
static bool pmw_index(PmwProj *p, const PmwFile *files, int n, bool padded) {
    memset(p, 0, sizeof(*p));
    snprintf(p->tmpdir, sizeof(p->tmpdir), "/tmp/cbm_pmw_XXXXXX");
    if (!cbm_mkdtemp(p->tmpdir)) {
        p->tmpdir[0] = '\0';
        return false;
    }
    int total = padded ? n + PMW_PAD : n;
    for (int i = 0; i < total; i++) {
        char path[700];
        char body[96];
        const char *name;
        const char *content;
        char pad_name[64];
        if (i < n) {
            name = files[i].name;
            content = files[i].content;
        } else {
            snprintf(pad_name, sizeof(pad_name), "pad/pad_%02d.py", i - n);
            snprintf(body, sizeof(body), "def pad_%02d():\n    return %d\n", i - n, i - n);
            name = pad_name;
            content = body;
        }
        snprintf(path, sizeof(path), "%s/%s", p->tmpdir, name);
        char *slash = strrchr(path, '/');
        if (slash && slash > path + strlen(p->tmpdir)) {
            *slash = '\0';
            cbm_mkdir_p(path, 0755);
            *slash = '/';
        }
        FILE *f = fopen(path, "wb");
        if (!f) {
            return false;
        }
        fputs(content, f);
        fclose(f);
    }
    p->project = cbm_project_name_from_path(p->tmpdir);
    if (!p->project) {
        return false;
    }
    const char *home = getenv("HOME");
    char cache_dir[512];
    snprintf(cache_dir, sizeof(cache_dir), "%s/.cache/codebase-memory-mcp", home ? home : "/tmp");
    cbm_mkdir(cache_dir);
    snprintf(p->dbpath, sizeof(p->dbpath), "%s/%s.db", cache_dir, p->project);
    unlink(p->dbpath);
    p->srv = cbm_mcp_server_new(NULL);
    if (!p->srv) {
        return false;
    }
    char args[700];
    snprintf(args, sizeof(args), "{\"repo_path\":\"%s\"}", p->tmpdir);
    char *resp = cbm_mcp_handle_tool(p->srv, "index_repository", args);
    free(resp);
    p->store = cbm_store_open_path(p->dbpath);
    return p->store != NULL;
}

static bool pmw_tail(const char *qn, const char *tail) {
    size_t q = qn ? strlen(qn) : 0;
    size_t t = strlen(tail);
    return q >= t && strcmp(qn + q - t, tail) == 0 && (q == t || qn[q - t - 1] == '.');
}

/* The strategy of the CALLS edge from a node whose QN ends in src_tail to one
 * whose QN ends in tgt_tail, into out; false when there is no such edge. */
static bool pmw_edge(PmwProj *p, const char *src_tail, const char *tgt_tail, char *out,
                     size_t out_len) {
    cbm_edge_t *edges = NULL;
    int n = 0;
    bool found = false;
    if (out_len) {
        out[0] = '\0';
    }
    if (cbm_store_find_edges_by_type(p->store, p->project, "CALLS", &edges, &n) != CBM_STORE_OK) {
        return false;
    }
    for (int i = 0; i < n && !found; i++) {
        cbm_node_t src;
        cbm_node_t tgt;
        if (cbm_store_find_node_by_id(p->store, edges[i].source_id, &src) != CBM_STORE_OK) {
            continue;
        }
        if (cbm_store_find_node_by_id(p->store, edges[i].target_id, &tgt) != CBM_STORE_OK) {
            cbm_node_free_fields(&src);
            continue;
        }
        if (pmw_tail(src.qualified_name, src_tail) && pmw_tail(tgt.qualified_name, tgt_tail)) {
            found = true;
            const char *props = edges[i].properties_json ? edges[i].properties_json : "";
            const char *s = strstr(props, "\"strategy\":\"");
            if (s && out_len) {
                s += strlen("\"strategy\":\"");
                size_t k = 0;
                while (s[k] && s[k] != '"' && k + 1 < out_len) {
                    out[k] = s[k];
                    k++;
                }
                out[k] = '\0';
            }
        }
        cbm_node_free_fields(&src);
        cbm_node_free_fields(&tgt);
    }
    cbm_store_free_edges(edges, n);
    return found;
}

static bool pmw_php_strategy(const char *s) {
    return strncmp(s, "php_", 4) == 0;
}

/* One expectation on a fixture: the edge src -> tgt, and whether the PHP
 * engine drew it (strategy php_*) or not; want_edge false = no edge at all.
 * want_edge false with want_php true: no edge the PHP engine drew, whatever a
 * name guess does (main's guesses differ by route on some shapes). */
typedef struct {
    const char *src;
    const char *tgt;
    bool want_edge;
    bool want_php; /* when want_edge: drawn by the PHP engine (true) or by a name guess */
} PmwExpect;

/* Index the fixture on both routes and check every expectation on each. */
static int pmw_check(const PmwFile *files, int n, const PmwExpect *want, int nwant) {
    int failures = 0;
    for (int route = 0; route < 2; route++) {
        PmwProj p;
        if (!pmw_index(&p, files, n, route == 1)) {
            printf("  [pmw] index failed (route %d)\n", route);
            pmw_close(&p);
            return failures + 1;
        }
        for (int i = 0; i < nwant; i++) {
            char strategy[64];
            bool edge = pmw_edge(&p, want[i].src, want[i].tgt, strategy, sizeof(strategy));
            bool no_typed = !want[i].want_edge && want[i].want_php;
            bool ok = no_typed ? !edge || !pmw_php_strategy(strategy)
                               : edge == want[i].want_edge &&
                                     (!edge || pmw_php_strategy(strategy) == want[i].want_php);
            if (!ok) {
                printf("  [pmw] %s route: %s -> %s: edge=%d strategy=%s (want edge=%d php=%d)\n",
                       route ? "parallel" : "sequential", want[i].src, want[i].tgt, edge,
                       strategy, want[i].want_edge, want[i].want_php);
                failures++;
            }
        }
        pmw_close(&p);
    }
    return failures;
}

/* The parent's concrete method, not the interface's declaration: today's
 * walk searched the interfaces first (a stack over the bases, last listed
 * first). php: `$l->both()` runs Base::both. Partner: a method only the
 * interface declares answers from the interface. */
TEST(phpmw_parent_method_beats_interface_declaration) {
    static const PmwFile f[] = {
        {"src/Shapes.php", "<?php\n"
                           "interface Ifc { public function both(): string;"
                           " public function idecl(): string; }\n"
                           "class Base { public function both(): string { return 'b'; } }\n"
                           "abstract class Leaf extends Base implements Ifc {}\n"
                           "class Caller {\n"
                           "    public function run(Leaf $l): void { $l->both(); }\n"
                           "    public function decl(Leaf $l): void { $l->idecl(); }\n"
                           "}\n"},
    };
    static const PmwExpect want[] = {
        {"Caller.run", "Base.both", true, true},
        {"Caller.run", "Ifc.both", false, false},
        {"Caller.decl", "Ifc.idecl", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 3), 0);
    PASS();
}

/* A chain deeper than today's walk could see (it stopped after 32 types). */
TEST(phpmw_chain_past_the_old_cap) {
    static char src[4096];
    size_t used = (size_t)snprintf(src, sizeof(src),
                                   "<?php\nclass C0 { public function rootm(): int { return 0; } }\n");
    for (int i = 1; i <= 40; i++) {
        used += (size_t)snprintf(src + used, sizeof(src) - used, "class C%d extends C%d {}\n", i,
                                 i - 1);
    }
    snprintf(src + used, sizeof(src) - used,
             "class Caller { public function run(C40 $c): void { $c->rootm(); } }\n");
    PmwFile f[] = {{"src/Chain.php", src}};
    static const PmwExpect want[] = {
        {"Caller.run", "C0.rootm", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 1), 0);
    PASS();
}

/* A parent outside the project: the lookup passes it as an unknown place, so
 * the interface's declaration behind it is a possible answer (prefix not
 * complete), drawn as today's engine drew it. php: Vendor's both() runs; the
 * edge names the declaration the call is checked against. Kept, not new:
 * the base draws the same. Partner: the class's own method. */
TEST(phpmw_vendor_parent_keeps_todays_answer) {
    static const PmwFile f[] = {
        {"src/Kid.php", "<?php\n"
                        "namespace App;\n"
                        "use Vendor\\Pkg\\Base;\n"
                        "interface Ifc { public function both(): string; }\n"
                        "class Kid extends Base implements Ifc {\n"
                        "    public function own(): int { return 1; }\n"
                        "}\n"
                        "class Caller {\n"
                        "    public function run(Kid $k): void { $k->both(); $k->own(); }\n"
                        "}\n"},
    };
    static const PmwExpect want[] = {
        {"Caller.run", "Ifc.both", true, true},
        {"Caller.run", "Kid.own", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* A trait from outside the project beside the parent's method: passed as an
 * unknown place, the parent's method a possible answer, drawn as today (the
 * vendor trait could shadow it; then PHP runs the trait's). Kept, not new.
 * Partner: the same name on an unrelated class gets no edge. */
TEST(phpmw_vendor_trait_keeps_todays_answer) {
    static const PmwFile f[] = {
        {"app/Models/Contact.php",
         "<?php\nnamespace App\\Models;\nuse Vendor\\Pkg\\HasFactory;\n"
         "class BaseModel { public function helper(): int { return 1; }"
         " public function getName(): string { return 'b'; } }\n"
         "class Contact extends BaseModel {\n    use HasFactory;\n"
         "    public function run(): void { $this->helper(); $this->getName(); }\n}\n"
         "class Other { public function getName(): string { return 'o'; } }\n"},
    };
    static const PmwExpect want[] = {
        {"Contact.run", "BaseModel.helper", true, true},
        {"Contact.run", "BaseModel.getName", true, true},
        {"Contact.run", "Other.getName", false, false},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 3), 0);
    PASS();
}

/* `B::m insteadof A`: the trait the clause names answers (today the clause was
 * never read and the first trait's copy won). php: B::m runs, its Y return
 * makes pick() Y::pick. */
TEST(phpmw_insteadof_picks_the_named_trait) {
    static const PmwFile f[] = {
        {"src/Pick.php", "<?php\n"
                         "class X { public function pick(): string { return 'x'; } }\n"
                         "class Y { public function pick(): string { return 'y'; } }\n"
                         "trait A { public function m(): X { return new X(); } }\n"
                         "trait B { public function m(): Y { return new Y(); } }\n"
                         "class C {\n"
                         "    use A, B { B::m insteadof A; }\n"
                         "    public function run(): void { $this->m()->pick(); }\n"
                         "}\n"},
    };
    static const PmwExpect want[] = {
        {"C.run", "Y.pick", true, true},
        {"C.run", "X.pick", false, false},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* `make as build`: the alias answers with the trait's method (today the
 * clause was never read). php: build() runs T::make; spin() is Z::spin.
 * Partner: the original name answers too. */
TEST(phpmw_trait_alias_answers) {
    static const PmwFile f[] = {
        {"src/Alias.php", "<?php\n"
                          "class Z { public function spin(): int { return 1; } }\n"
                          "class Q { public function spin(): int { return 2; } }\n"
                          "trait T { public function make(): Z { return new Z(); } }\n"
                          "class C {\n"
                          "    use T { make as build; }\n"
                          "    public function viaAlias(): void { $this->build()->spin(); }\n"
                          "    public function viaName(): void { $this->make()->spin(); }\n"
                          "}\n"},
    };
    static const PmwExpect want[] = {
        {"C.viaAlias", "Z.spin", true, true},
        {"C.viaName", "Z.spin", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* A trait used by a class declared in another file: today the cross-file pass
 * knew nothing of it (trait uses were not extracted). The caller's per-file
 * registry holds its own module and the modules it imports, so the trait
 * answers when it is declared there (a trait in a module the caller does not
 * import stays unknown, as a parent class there does). php: widget() runs
 * HasWidget::widget, spin() is Widget::spin. */
TEST(phpmw_cross_file_trait_member) {
    static const PmwFile f[] = {
        {"lib/User.php", "<?php\nnamespace Lib;\n"
                         "class Widget { public function spin(): int { return 1; } }\n"
                         "trait HasWidget { public function widget(): Widget"
                         " { return new Widget(); } }\n"
                         "class User { use HasWidget; }\n"},
        {"lib/Gadget.php", "<?php\nnamespace Lib;\n"
                           "class Gadget { public function spin(): int { return 2; } }\n"},
        {"app/Run.php", "<?php\nnamespace App;\n"
                        "use Lib\\User;\n"
                        "class Runner {\n"
                        "    public function run(User $u): void { $u->widget()->spin(); }\n"
                        "}\n"},
    };
    static const PmwExpect want[] = {
        {"Runner.run", "Widget.spin", true, true},
        {"Runner.run", "Gadget.spin", false, false},
    };
    ASSERT_EQ(pmw_check(f, 3, want, 2), 0);
    PASS();
}

/* A trait's abstract method is a requirement the parent satisfies. php:
 * `$this->need()` in a class using the trait runs Base::need. (With no
 * implementation anywhere the declaration answers: member_walk's
 * member_walk_mixin_requirement_defers.) */
TEST(phpmw_trait_abstract_method_is_a_requirement) {
    static const PmwFile f[] = {
        {"src/Req.php", "<?php\n"
                        "trait Needs { abstract public function need(): int;"
                        " public function useIt(): int { return $this->need(); } }\n"
                        "class Base { public function need(): int { return 1; } }\n"
                        "class Kid extends Base { use Needs;"
                        " public function run(): int { return $this->need(); } }\n"},
    };
    static const PmwExpect want[] = {
        {"Kid.run", "Base.need", true, true},
        {"Kid.run", "Needs.need", false, false},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* A trait spelled in another file names, there, a vendor trait; a project
 * trait with the same short name is not it (F2, fx/vtrait; php: the vendor
 * trait runs, `Right`, never Wrong::spin). Nothing is drawn from the wrong
 * trait. Partner: a class whose file imports the project trait gets its
 * member, typed. */
TEST(phpmw_trait_resolved_where_written) {
    static const PmwFile f[] = {
        {"src/Other/Stuff.php",
         "<?php\nnamespace App\\Other;\n"
         "trait HasThing { public function thing(): Wrong { return new Wrong(); } }\n"
         "class Wrong { public function spin() { return 'Wrong'; } }\n"
         "class Helper { public static function make() { return 1; } }\n"},
        {"src/Models/Model.php", "<?php\nnamespace App\\Models;\nuse Vendor\\Pkg\\HasThing;\n"
                                 "class Model { use HasThing; }\n"},
        {"src/Models/Good.php", "<?php\nnamespace App\\Models;\nuse App\\Other\\HasThing;\n"
                                "class Good { use HasThing; }\n"},
        {"src/Other2/Right.php", "<?php\nnamespace App\\Other2;\n"
                                 "class Right { public function spin() { return 'Right'; } }\n"},
        {"src/Http/Caller.php",
         "<?php\nnamespace App\\Http;\nuse App\\Models\\Model;\nuse App\\Models\\Good;\n"
         "use App\\Other\\Helper;\n"
         "class Caller {\n"
         "    public function run(Model $m) { Helper::make(); return $m->thing()->spin(); }\n"
         "    public function ok(Good $g) { return $g->thing()->spin(); }\n"
         "}\n"},
    };
    static const PmwExpect want[] = {
        {"Caller.run", "Wrong.spin", false, false},
        {"Caller.ok", "Wrong.spin", true, true},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 2), 0);
    PASS();
}

/* A file with several namespaces (phpunit's bundled tools): a trait declared
 * in a later one is known by its own namespace, not the file's first. php:
 * Zs::spin runs. Partner: the same-named method of another class gets no
 * edge. */
TEST(phpmw_trait_in_a_later_namespace) {
    static const PmwFile f[] = {
        {"src/Bundle.php", "<?php\nnamespace App;\nuse Lib\\HasZ;\n"
                           "class Zdecoy { public function spin(): int { return 2; } }\n"
                           "class UsesZ {\n    use HasZ;\n"
                           "    public function run(): void { $this->z()->spin(); }\n}\n"
                           "namespace Lib;\n"
                           "class Zs { public function spin(): int { return 1; } }\n"
                           "trait HasZ { public function z(): Zs { return new Zs; } }\n"},
    };
    static const PmwExpect want[] = {
        {"UsesZ.run", "Zs.spin", true, true},
        {"UsesZ.run", "Zdecoy.spin", false, false},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* A trait's abstract method beside a vendor trait: the vendor trait may
 * implement it (php: fx/req2, `Zv`, its m runs), so the requirement itself
 * answers, as today's flattened copy did, and the parent's m is not reached
 * (F3). Partner: the requirement's return type still types the chained call,
 * as on main. */
TEST(phpmw_requirement_beside_vendor_trait) {
    static const PmwFile f[] = {
        {"src/Req2.php",
         "<?php\nnamespace App\\Req2;\nuse Vendor\\Pkg\\VTrait;\n"
         "class Zi { public function spin() { return 'Zi'; } }\n"
         "class Zp extends Zi { public function spin() { return 'Zp'; } }\n"
         "class Zv extends Zp { public function spin() { return 'Zv'; } }\n"
         "trait NeedM { abstract public function m(): Zi; }\n"
         "class P { public function m(): Zp { return new Zp; } }\n"
         "class C extends P {\n    use NeedM, VTrait;\n"
         "    public function run() { return $this->m()->spin(); }\n}\n"
         "class QCaller { public function go(C $c) { return $c->m()->spin(); } }\n"},
    };
    static const PmwExpect want[] = {
        {"C.run", "P.m", false, false},
        {"C.run", "Zp.spin", false, false},
        {"C.run", "Zi.spin", true, true},
        {"QCaller.go", "P.m", false, false},
        {"QCaller.go", "Zi.spin", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 5), 0);
    PASS();
}

/* Behind a vendor parent both interfaces declare m (fx/twoifc): a possible
 * answer, drawn because today's engine drew one here; the walk's order (the
 * first interface, as php's member table) stands where the old stack took
 * the last (F5, an accepted change). Partner: the other declaration gets no
 * edge. */
TEST(phpmw_possible_answer_in_the_walks_order) {
    static const PmwFile f[] = {
        {"src/Two.php", "<?php\nnamespace App\\Two;\nuse Vendor\\Pkg\\VBase;\n"
                        "interface I1 { public function m(): int; }\n"
                        "interface I2 { public function m(): int; }\n"
                        "class C extends VBase implements I1, I2 {}\n"
                        "class TCaller { public function go(C $c) { return $c->m(); } }\n"},
    };
    static const PmwExpect want[] = {
        {"TCaller.go", "I1.m", true, true},
        {"TCaller.go", "I2.m", false, false},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 2), 0);
    PASS();
}

/* A possible trait member is drawn when every class or trait on its `use`
 * path, from the holder down to the trait that uses the owner, is declared in
 * the file walked; the owner may be anywhere (review 3; what main's
 * flattening reached). fx/tt: all in one file (php: Za for all four; main
 * types all four). fx/ttx: the owner Inner in another file, the path P, Outer
 * here, behind the vendor trait V (php: Za for every V php accepts, review
 * 3; main typed): kept. fx/d1x: depth 1, the owner T2 imported (php: Za; main
 * typed): kept. Negative partner fx/pathx: the path leaves the file (P here
 * uses Outer of another file; php: Za, but main draws nothing there and the
 * walk's answer is only possible): no edge; without V the hit is proven and
 * drawn. fx/ttown and fx/d1y below: a non-leaf trait's own member. */
TEST(phpmw_possible_trait_member_same_file) {
    static const PmwFile f[] = {
        {"src/TT.php", "<?php\nnamespace App\\TT;\nuse Vendor\\Pkg\\V;\n"
                       "class Za { public function spin() { return 'Za'; } }\n"
                       "class Zb { public function spin() { return 'Zb'; } }\n"
                       "trait Inner { public function deep(): Za { return new Za; } }\n"
                       "trait Outer { use Inner; }\n"
                       "class P { use Outer; }\n"
                       "class PB { public function deep(): Zb { return new Zb; } }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class Direct { use Outer; }\n"
                       "class DirectV { use Outer, V; }\n"
                       "class TCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Plain $p) { return $p->deep()->spin(); }\n"
                       "    public function c(Direct $d) { return $d->deep()->spin(); }\n"
                       "    public function d(DirectV $d) { return $d->deep()->spin(); }\n"
                       "}\n"},
    };
    static const PmwExpect want[] = {
        {"TCall.a", "Za.spin", true, true},
        {"TCall.b", "Za.spin", true, true},
        {"TCall.c", "Za.spin", true, true},
        {"TCall.d", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(f, 1, want, 4), 0);
    static const PmwFile g[] = {
        {"src/In/Inner.php", "<?php\nnamespace App\\In;\n"
                             "class Za { public function spin() { return 'Za'; } }\n"
                             "class Zb { public function spin() { return 'Zb'; } }\n"
                             "trait Inner { public function deep(): Za { return new Za; } }\n"},
        {"src/TT.php", "<?php\nnamespace App\\TT;\nuse Vendor\\Pkg\\V;\nuse App\\In\\Inner;\n"
                       "trait Outer { use Inner; }\n"
                       "class P { use Outer; }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class TCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Plain $p) { return $p->deep()->spin(); }\n"
                       "}\n"},
    };
    static const PmwExpect gwant[] = {
        {"TCall.a", "Za.spin", true, true},
        {"TCall.b", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(g, 2, gwant, 2), 0);
    static const PmwFile d[] = {
        {"src/Lib/T2.php", "<?php\nnamespace App\\Lib;\n"
                           "class Za { public function spin() { return 'Za'; } }\n"
                           "class Zb { public function spin() { return 'Zb'; } }\n"
                           "trait T2 { public function deep(): Za { return new Za; } }\n"},
        {"src/D1.php", "<?php\nnamespace App\\D1;\nuse Vendor\\Pkg\\V;\nuse App\\Lib\\T2;\n"
                       "class P { use T2; }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class DCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Plain $p) { return $p->deep()->spin(); }\n"
                       "}\n"},
    };
    static const PmwExpect dwant[] = {
        {"DCall.a", "Za.spin", true, true},
        {"DCall.b", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(d, 2, dwant, 2), 0);
    static const PmwFile x[] = {
        {"src/In/Inner.php", "<?php\nnamespace App\\In;\n"
                             "class Za { public function spin() { return 'Za'; } }\n"
                             "class Zb { public function spin() { return 'Zb'; } }\n"
                             "trait Inner { public function deep(): Za { return new Za; } }\n"},
        {"src/Lib/Outer.php",
         "<?php\nnamespace App\\Lib;\nuse App\\In\\Inner;\ntrait Outer { use Inner; }\n"},
        {"src/TT.php", "<?php\nnamespace App\\TT;\nuse Vendor\\Pkg\\V;\nuse App\\Lib\\Outer;\n"
                       "use App\\In\\Inner;\n"
                       "class P { use Outer; }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class TCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Plain $p) { return $p->deep()->spin(); }\n"
                       "}\n"},
    };
    /* No edge at all for TCall.a: TT.php imports neither Za nor Zb, so no
     * name guess stands in (one would differ by route, main's). */
    static const PmwExpect xwant[] = {
        {"TCall.a", "Za.spin", false, false},
        {"TCall.b", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(x, 3, xwant, 2), 0);
    /* A member a trait declares itself while it also uses a trait (review 4,
     * F-A): the path below its owner is empty. fx/ttown, all in one file (php:
     * O1 Hidden->shallow Za, O2 Za, O3 Hidden->deep Za; main types a and c);
     * fx/d1y, depth 1, the owner T2 { use U; deep } in another file (php: Y1,
     * Y2 Za; main types both). */
    static const PmwFile o[] = {
        {"src/TO.php",
         "<?php\nnamespace App\\TO;\nuse Vendor\\Pkg\\V;\n"
         "class Za { public function spin() { return 'Za'; } }\n"
         "class Zb { public function spin() { return 'Zb'; } }\n"
         "trait Inner { public function deep(): Za { return new Za; } }\n"
         "trait Outer { use Inner; public function shallow(): Za { return new Za; } }\n"
         "class P { use Outer; }\n"
         "class Hidden extends P { use V; }\n"
         "class Plain extends P {}\n"
         "class TCall {\n"
         "    public function a(Hidden $h) { return $h->shallow()->spin(); }\n"
         "    public function b(Plain $p) { return $p->shallow()->spin(); }\n"
         "    public function c(Hidden $h) { return $h->deep()->spin(); }\n"
         "}\n"},
    };
    static const PmwExpect owant[] = {
        {"TCall.a", "Za.spin", true, true},
        {"TCall.b", "Za.spin", true, true},
        {"TCall.c", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(o, 1, owant, 3), 0);
    static const PmwFile y[] = {
        {"src/Lib/T2.php", "<?php\nnamespace App\\Lib;\n"
                           "class Za { public function spin() { return 'Za'; } }\n"
                           "class Zb { public function spin() { return 'Zb'; } }\n"
                           "trait U { public function other() { return 1; } }\n"
                           "trait T2 { use U; public function deep(): Za { return new Za; } }\n"},
        {"src/D1.php", "<?php\nnamespace App\\D1;\nuse Vendor\\Pkg\\V;\nuse App\\Lib\\T2;\n"
                       "class P { use T2; }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class DCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Plain $p) { return $p->deep()->spin(); }\n"
                       "}\n"},
    };
    static const PmwExpect ywant[] = {
        {"DCall.a", "Za.spin", true, true},
        {"DCall.b", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(y, 2, ywant, 2), 0);
    /* fx/u2 (review 5): T (here) uses U (U { use W; deep }) and the leaf U2
     * (deep2), both in another file; P uses T; behind V at depth 2 (php: U1-U4
     * Za; main types all four). */
    static const PmwFile u[] = {
        {"src/Lib/U.php", "<?php\nnamespace App\\Lib;\n"
                          "class Za { public function spin() { return 'Za'; } }\n"
                          "class Zb { public function spin() { return 'Zb'; } }\n"
                          "trait W { public function other() { return 1; } }\n"
                          "trait U { use W; public function deep(): Za { return new Za; } }\n"
                          "trait U2 { public function deep2(): Za { return new Za; } }\n"},
        {"src/TT.php", "<?php\nnamespace App\\U2;\nuse Vendor\\Pkg\\V;\nuse App\\Lib\\U;\n"
                       "use App\\Lib\\U2;\n"
                       "trait T { use U, U2; }\n"
                       "class P { use T; }\n"
                       "class Hidden extends P { use V; }\n"
                       "class Plain extends P {}\n"
                       "class UCall {\n"
                       "    public function a(Hidden $h) { return $h->deep()->spin(); }\n"
                       "    public function b(Hidden $h) { return $h->deep2()->spin(); }\n"
                       "    public function c(Plain $p) { return $p->deep()->spin(); }\n"
                       "    public function d(Plain $p) { return $p->deep2()->spin(); }\n"
                       "}\n"},
    };
    static const PmwExpect uwant[] = {
        {"UCall.a", "Za.spin", true, true},
        {"UCall.b", "Za.spin", true, true},
        {"UCall.c", "Za.spin", true, true},
        {"UCall.d", "Za.spin", true, true},
    };
    ASSERT_EQ(pmw_check(u, 2, uwant, 4), 0);
    PASS();
}

/* A trait's requirement in another file, beside a vendor trait (review 3,
 * fx/rqx; php: the vendor trait's m runs, Zv): the per-file pass, which
 * cannot see NeedM, must not leave the parent's P.m standing; the
 * requirement's copy answers, as on main (Zi.spin typed by its declared
 * type, no edge the engine draws to P.m). Positive partner fx/rqxp: without
 * the vendor trait the parent implements it (php: P::m runs, Zp): P.m and
 * Zp.spin typed (main misses both). */
TEST(phpmw_requirement_in_another_file) {
    static const char *need = "<?php\nnamespace App\\Lib;\n"
                              "class Zi { public function spin() { return 'Zi'; } }\n"
                              "class Zp extends Zi { public function spin() { return 'Zp'; } }\n"
                              "class Zv extends Zp { public function spin() { return 'Zv'; } }\n"
                              "trait NeedM { abstract public function m(): Zi; }\n";
    const PmwFile f[] = {
        {"src/Lib/NeedM.php", need},
        {"src/RQ.php", "<?php\nnamespace App\\RQ;\nuse Vendor\\Pkg\\VTrait;\nuse App\\Lib\\NeedM;\n"
                       "use App\\Lib\\Zp;\n"
                       "class P { public function m(): Zp { return new Zp; } }\n"
                       "class C extends P {\n    use NeedM, VTrait;\n"
                       "    public function run() { return $this->m()->spin(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"C.run", "P.m", false, true}, /* no typed edge (main guesses it by name on one route) */
        {"C.run", "Zi.spin", true, true},
        {"C.run", "Zp.spin", false, true},
    };
    ASSERT_EQ(pmw_check(f, 2, want, 3), 0);
    const PmwFile g[] = {
        {"src/Lib/NeedM.php", need},
        {"src/RQ.php", "<?php\nnamespace App\\RQ;\nuse App\\Lib\\NeedM;\nuse App\\Lib\\Zp;\n"
                       "class P { public function m(): Zp { return new Zp; } }\n"
                       "class D extends P {\n    use NeedM;\n"
                       "    public function run() { return $this->m()->spin(); }\n}\n"},
    };
    static const PmwExpect gwant[] = {
        {"D.run", "P.m", true, true},
        {"D.run", "Zp.spin", true, true},
    };
    ASSERT_EQ(pmw_check(g, 2, gwant, 2), 0);
    PASS();
}

/* "Declared in this file" compares the module exactly (N1): the module of
 * src/Foo.php is a prefix of every class of src/Foo/Kid.php (fx/prefix). A
 * possible trait member of such a class is not drawn (php: the vendor trait's
 * m runs, Zv; main's guess stays); the control layout (fx/prefixctl) draws
 * nothing either. Positive partner: the same shape with the classes really
 * declared in the caller's file is drawn typed. */
TEST(phpmw_same_file_is_exact) {
    static const char *kid = "<?php\nnamespace App\\Foo;\nuse Vendor\\Pkg\\V;\n"
                             "class Zt { public function spin() { return 'Zt'; } }\n"
                             "class Zv extends Zt { public function spin() { return 'Zv'; } }\n"
                             "trait T { public function m(): Zt { return new Zt; } }\n"
                             "class P { use T; }\n"
                             "class Kid extends P { use V; }\n";
    const PmwFile f[] = {
        {"src/Foo/Kid.php", kid},
        {"src/Foo.php",
         "<?php\nnamespace App;\nuse App\\Foo\\Kid;\n"
         "class Caller { public function go(Kid $k) { return $k->m()->spin(); } }\n"},
    };
    static const PmwExpect want[] = {
        {"Caller.go", "Zt.spin", true, false}, /* main's guess, as on main */
    };
    ASSERT_EQ(pmw_check(f, 2, want, 1), 0);
    const PmwFile g[] = {
        {"src/Foo/Kid.php", kid},
        {"src/Bar.php",
         "<?php\nnamespace App;\nuse App\\Foo\\Kid;\n"
         "class Caller { public function go(Kid $k) { return $k->m()->spin(); } }\n"},
    };
    static const PmwExpect gwant[] = {
        {"Caller.go", "Zt.spin", false, false},
    };
    ASSERT_EQ(pmw_check(g, 2, gwant, 1), 0);
    static const PmwFile h[] = {
        {"src/Foo.php",
         "<?php\nnamespace App;\nuse Vendor\\Pkg\\V;\n"
         "class Zh { public function spin() { return 'Zh'; } }\n"
         "class Zw extends Zh { public function spin() { return 'Zw'; } }\n"
         "trait H { public function h(): Zh { return new Zh; } }\n"
         "class PH { use H; }\n"
         "class KidH extends PH { use V; }\n"
         "class Caller { public function here(KidH $k) { return $k->h()->spin(); } }\n"},
    };
    static const PmwExpect hwant[] = {
        {"Caller.here", "Zh.spin", true, true},
    };
    ASSERT_EQ(pmw_check(h, 1, hwant, 1), 0);
    PASS();
}

/* A 40,000-deep chain of traits using traits (F1, fx/deep40k): no worker
 * crashes, the file is indexed on both routes; the member at the bottom is the
 * using class's copy (main's guess draws the call, as on main) and its return
 * type types the chained call (php: Zd::spin runs; main guessed the pair). */
TEST(phpmw_trait_chain_40k) {
    enum { DEPTH = 40000 };
    size_t cap = (size_t)DEPTH * 40 + 1024;
    char *src = (char *)malloc(cap);
    ASSERT_NOT_NULL(src);
    size_t used = (size_t)snprintf(src, cap,
                                   "<?php\nnamespace App\\Deep;\n"
                                   "class Zd { public function spin() { return 'Zd'; } }\n"
                                   "trait T0 { public function m0(): Zd { return new Zd; } }\n");
    for (int i = 1; i <= DEPTH; i++) {
        used += (size_t)snprintf(src + used, cap - used, "trait T%d { use T%d; }\n", i, i - 1);
    }
    snprintf(src + used, cap - used,
             "class D { use T%d; public function run() { return $this->m0()->spin(); } }\n"
             "class DCaller { public function go(D $d) { return $d->m0()->spin(); } }\n",
             DEPTH);
    PmwFile f[] = {{"src/Deep.php", src}};
    static const PmwExpect want[] = {
        {"D.run", "T0.m0", true, false},
        {"D.run", "Zd.spin", true, true},
        {"DCaller.go", "Zd.spin", true, true},
    };
    int failures = pmw_check(f, 1, want, 3);
    free(src);
    ASSERT_EQ(failures, 0);
    PASS();
}

/* The extractor records what the lookup needs and INHERITS does not take:
 * the kind of each base, the traits, and their rules. */
TEST(phpmw_extractor_records_kinds_traits_rules) {
    const char *src = "<?php\n"
                      "interface I1 {} interface I2 {}\n"
                      "trait T1 { public function m() {} } trait T2 { public function m() {} }\n"
                      "class P {}\n"
                      "class C extends P implements I1, \\Ns\\I2 {\n"
                      "    use T1, T2 { T1::m insteadof T2; T2::m as m2; m as protected; }\n"
                      "    use \\Ns\\T3;\n"
                      "}\n"
                      "interface J extends I1, I2 {}\n";
    CBMFileResult *r =
        cbm_extract_file(src, (int)strlen(src), CBM_LANG_PHP, "test", "main.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    const CBMDefinition *c = NULL;
    const CBMDefinition *j = NULL;
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        if (d->name && strcmp(d->name, "C") == 0) {
            c = d;
        } else if (d->name && strcmp(d->name, "J") == 0) {
            j = d;
        }
    }
    ASSERT_NOT_NULL(c);
    ASSERT_NOT_NULL(j);
    ASSERT_NOT_NULL(c->type_facts);
    ASSERT_NOT_NULL(j->type_facts);
    const CBMDefTypeFacts *cf = c->type_facts;
    const CBMDefTypeFacts *jf = j->type_facts;
    ASSERT_STR_EQ(cf->base_kinds, "eii");
    ASSERT_NOT_NULL(cf->mixins);
    /* Traits as the file names them (global namespace here). */
    ASSERT_STR_EQ(cf->mixins[0], "\\T1");
    ASSERT_STR_EQ(cf->mixins[1], "\\T2");
    ASSERT_STR_EQ(cf->mixins[2], "\\Ns\\T3");
    ASSERT_NULL(cf->mixins[3]);
    ASSERT_STR_EQ(cf->mixin_kinds, "ttt");
    ASSERT_STR_EQ(cf->member_rules, "x \\T1 m \\T2;a \\T2 m m2");
    /* Traits stay out of base_classes (INHERITS). */
    ASSERT_STR_EQ(c->base_classes[0], "P");
    ASSERT_NULL(c->base_classes[3]);
    ASSERT_STR_EQ(jf->base_kinds, "ee");
    ASSERT_NULL(jf->mixins);
    cbm_free_result(r);
    PASS();
}

/* A trait's name is qualified where the class is written, by PHP's own rule:
 * a `use` alias (plain, `as`, grouped), else the namespace; a bracketed
 * namespace has its own uses; a function `use` aliases no class. */
TEST(phpmw_extractor_qualifies_trait_names) {
    const char *src = "<?php\n"
                      "namespace App\\Models;\n"
                      "use Vendor\\Pkg\\HasThing;\n"
                      "use App\\Traits\\{Greets, Waves as W};\n"
                      "use function App\\Helpers\\Local;\n"
                      "class M { use HasThing, Greets, W, Local, Sub\\Deep; }\n"
                      "class R { use namespace\\Sub\\Rel, NameSpace\\Rel2; }\n"
                      "namespace Other;\n"
                      "class N { use HasThing; }\n";
    CBMFileResult *r =
        cbm_extract_file(src, (int)strlen(src), CBM_LANG_PHP, "test", "m.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    const CBMDefTypeFacts *mf = NULL;
    const CBMDefTypeFacts *nf = NULL;
    const CBMDefTypeFacts *rf = NULL;
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        if (d->name && strcmp(d->name, "M") == 0) {
            mf = d->type_facts;
        } else if (d->name && strcmp(d->name, "N") == 0) {
            nf = d->type_facts;
        } else if (d->name && strcmp(d->name, "R") == 0) {
            rf = d->type_facts;
        }
    }
    ASSERT_NOT_NULL(mf);
    ASSERT_NOT_NULL(nf);
    ASSERT_NOT_NULL(rf);
    /* `namespace\X` is relative to the current namespace, the keyword in any
     * case (review 2, C8: php resolves it to App\Q\Sub\Rel there). */
    ASSERT_STR_EQ(rf->mixins[0], "\\App\\Models\\Sub\\Rel");
    ASSERT_STR_EQ(rf->mixins[1], "\\App\\Models\\Rel2");
    ASSERT_STR_EQ(mf->mixins[0], "\\Vendor\\Pkg\\HasThing");
    ASSERT_STR_EQ(mf->mixins[1], "\\App\\Traits\\Greets");
    ASSERT_STR_EQ(mf->mixins[2], "\\App\\Traits\\Waves");
    ASSERT_STR_EQ(mf->mixins[3], "\\App\\Models\\Local");
    ASSERT_STR_EQ(mf->mixins[4], "\\App\\Models\\Sub\\Deep");
    /* `namespace Other;` starts anew: no alias carries over. */
    ASSERT_STR_EQ(nf->mixins[0], "\\Other\\HasThing");
    /* Each type's own namespace (the file-level one keeps only the first). */
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        if (d->name && strcmp(d->name, "M") == 0) {
            ASSERT_STR_EQ(d->decl_namespace, "App\\Models");
        } else if (d->name && strcmp(d->name, "N") == 0) {
            ASSERT_STR_EQ(d->decl_namespace, "Other");
        }
    }
    cbm_free_result(r);
    const char *br = "<?php\n"
                     "namespace A { use X\\Y; }\n"
                     "namespace B { use Q\\Y; class K { use Y; } }\n";
    r = cbm_extract_file(br, (int)strlen(br), CBM_LANG_PHP, "test", "b.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    const CBMDefTypeFacts *kf = NULL;
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        if (d->name && strcmp(d->name, "K") == 0) {
            kf = d->type_facts;
        }
    }
    ASSERT_NOT_NULL(kf);
    ASSERT_STR_EQ(kf->mixins[0], "\\Q\\Y");
    cbm_free_result(r);
    PASS();
}

/* `use namespace\Sub\Rel` names App\Q\Sub\Rel, never the App\Q\Rel beside it
 * (review 2, C8; php: ZRel), from a caller in the class's own file (the
 * engine's own reader) and in another file (the extractor's names). Both
 * callers' files import the traits and ZRel, as fx/qual's XCall does: what
 * a file sees of other files' types comes through its imports. */
TEST(phpmw_relative_trait_name_through_the_pipeline) {
    static const PmwFile f[] = {
        {"src/Q.php", "<?php\nnamespace App\\Q;\nuse App\\Q\\Rel as QRel;\n"
                      "use App\\Q\\Sub\\Rel as SubRel;\nuse App\\Z\\ZRel;\n"
                      "class C8 { use namespace\\Sub\\Rel; }\n"
                      "class QCall { public function h8(C8 $x) { return $x->m()->spin(); } }\n"},
        {"src/QDecoy.php",
         "<?php\nnamespace App\\Q;\n"
         "trait Rel { public function m(): \\App\\Z\\ZDecoy { return new \\App\\Z\\ZDecoy; } }\n"},
        {"src/QSub.php",
         "<?php\nnamespace App\\Q\\Sub;\n"
         "trait Rel { public function m(): \\App\\Z\\ZRel { return new \\App\\Z\\ZRel; } }\n"},
        {"src/Z.php", "<?php\nnamespace App\\Z;\n"
                      "class ZRel { public function spin() { return 'ZRel'; } }\n"
                      "class ZDecoy { public function spin() { return 'ZDecoy'; } }\n"},
        {"src/Http/XCall.php",
         "<?php\nnamespace App\\Http;\nuse App\\Q\\C8;\nuse App\\Q\\Rel as QRel;\n"
         "use App\\Q\\Sub\\Rel as SubRel;\nuse App\\Z\\ZRel;\n"
         "class XCall { public function g8(C8 $x) { return $x->m()->spin(); } }\n"},
    };
    static const PmwExpect want[] = {
        {"XCall.g8", "ZRel.spin", true, true},
        {"QCall.h8", "ZRel.spin", true, true},
        {"XCall.g8", "ZDecoy.spin", false, false},
        {"QCall.h8", "ZDecoy.spin", false, false},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 4), 0);
    PASS();
}

/* ── The PHP imports the engine reads (slice B4) ────────────────────── */

/* The caller's file of the B4 fixtures: one class import, then the uses
 * `extra` adds (a global function or constant, which the project does not
 * declare), then a promoted property typed by the imported interface. */
#define PMW_USEFN_CALLER(extra)                                                         \
    "<?php\nnamespace App\\Controllers;\n\nuse App\\Dbal\\DatabaseInterface;\n\n" extra \
    "\nfinal class ViewController\n{\n"                                                 \
    "    public function __construct(private DatabaseInterface $dbi) {}\n"              \
    "    public function run(string $u): void { $this->dbi->getTable($u); }\n}\n"
#define PMW_USEFN_FILES(extra)                                                            \
    {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},          \
    {"src/Dbal/DatabaseInterface.php",                                                    \
     "<?php\nnamespace App\\Dbal;\n"                                                      \
     "interface DatabaseInterface { public function getTable(string $t): void; }\n"},     \
    {"src/Other/Wrong.php",                                                               \
     "<?php\nnamespace App\\Other;\n"                                                     \
     "class Wrong { public function getTable(string $t): void {} }\n"},                   \
    {"src/Controllers/ViewController.php", PMW_USEFN_CALLER(extra)}

/* `use function` beside a class import (phpmyadmin's controllers): the
 * function is PHP's own, so the file's imports are complete and the class
 * import reaches the engine as the class. Before, one unresolved global
 * function use made the whole file's imports unknown, the class import reached
 * the engine as a File QN, and the typed call was lost. Asserted: the call's
 * edge goes to the interface's declaration DatabaseInterface::getTable, drawn
 * by the engine (php, with an implementing class added to the program: the
 * property's type is App\Dbal\DatabaseInterface and the implementation's
 * getTable runs). Partner: no edge to the other class's same-named method. */
TEST(phpmw_use_function_keeps_class_imports) {
    static const PmwFile f[] = {PMW_USEFN_FILES("use function is_array;\nuse function sprintf;\n")};
    static const PmwExpect want[] = {
        {"ViewController.run", "DatabaseInterface.getTable", true, true},
        {"ViewController.run", "Wrong.getTable", false, false},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 2), 0);
    PASS();
}

/* The same with `use const` (PHP's own constant). php: as above. */
TEST(phpmw_use_const_keeps_class_imports) {
    static const PmwFile f[] = {PMW_USEFN_FILES("use const PHP_EOL;\n")};
    static const PmwExpect want[] = {
        {"ViewController.run", "DatabaseInterface.getTable", true, true},
        {"ViewController.run", "Wrong.getTable", false, false},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 2), 0);
    PASS();
}

/* An aliased global function use (`use function sprintf as fmt;`, php: valid,
 * fmt is the builtin) gets no absence proof, as an aliased class use gets
 * none: the file's imports stay unknown as a whole. The class import beside it
 * names its class all the same, and the engine draws the typed call. */
TEST(phpmw_aliased_global_use_function_keeps_class_imports) {
    static const PmwFile f[] = {PMW_USEFN_FILES("use function sprintf as fmt;\n")};
    static const PmwExpect want[] = {
        {"ViewController.run", "DatabaseInterface.getTable", true, true},
        {"ViewController.run", "Wrong.getTable", false, false},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 2), 0);
    PASS();
}

/* A `use const X;` beside the project's own `const X = 1;`: the graph has no
 * node for a PHP constant, so nothing it holds can be what the use names, and
 * the file's imports are complete: the call's edge goes to the interface's
 * declaration DatabaseInterface::getTable, drawn by the engine. Pins that
 * behaviour (it passes with the first commit alone); to revisit when constants
 * get nodes. php: X is the project's constant. */
TEST(phpmw_use_const_beside_project_constant) {
    static const PmwFile f[] = {
        PMW_USEFN_FILES("use const X;\n"),
        {"src/consts.php", "<?php\nconst X = 1;\n"},
    };
    static const PmwExpect want[] = {
        {"ViewController.run", "DatabaseInterface.getTable", true, true},
        {"ViewController.run", "Wrong.getTable", false, false},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 2), 0);
    PASS();
}

/* PHP's own rule on names: `f()` calls a function and `$x->m()` / `X::m()` a
 * method, so a namesake of the other kind is never the target. The project
 * holds one namesake of each kind; the calls that name a real function of the
 * project keep their edge. */
TEST(phpmw_function_call_never_names_a_method) {
    static const PmwFile f[] = {
        {"src/Bag.php", "<?php\nnamespace App;\n"
                        "class Bag { public function count(): int { return 0; }\n"
                        "    public static function trim(string $s): string { return $s; } }\n"},
        {"src/config.php", "<?php\n$header = ['x' => 1];\n"},
        {"src/helpers.php", "<?php\nfunction render(): string { return ''; }\n"
                            "function draw(): string { return ''; }\n"},
        {"src/Http/Page.php",
         "<?php\nnamespace App\\Http;\nuse function trim;\n"
         "class Page {\n"
         "    public function builtin(array $xs, string $s): int { return count($xs); }\n"
         "    public function imported(string $s): string { return trim($s); }\n"
         "    public function qualified(array $xs): int { return \\count($xs); }\n"
         "    public function variable(): void { header('X: 1'); }\n"
         "    public function member($view): string { return $view->render(); }\n"
         "    public function nullsafe($view): ?string { return $view?->render(); }\n"
         "    public function scoped($view): string { return $view::render(); }\n"
         "    public function helper(): string { return draw(); }\n"
         "    public function unknown($bag): int { return $bag->count(); }\n"
         "}\n"},
    };
    static const PmwExpect want[] = {
        {"Page.builtin", "Bag.count", false, false},
        {"Page.imported", "Bag.trim", false, false},
        {"Page.qualified", "Bag.count", false, false},
        /* A variable proves nothing: a function of its name may share its QN. */
        {"Page.variable", "config.header", true, false},
        {"Page.member", "helpers.render", false, false},
        {"Page.nullsafe", "helpers.render", false, false},
        {"Page.scoped", "helpers.render", false, false},
        {"Page.helper", "helpers.draw", true, false},
        /* An untyped receiver: the kinds agree, the guess stays. */
        {"Page.unknown", "Bag.count", true, false},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 9), 0);
    PASS();
}

/* PHP lets a function share its name with a class or a global variable, and the three
 * share one QN when one file declares them at its top level. Such a name is no proof
 * against the function: the call keeps its edge, whether the engine draws it (one
 * namespace) or a name guess does (no namespace). */
TEST(phpmw_function_beside_a_class_or_variable_of_its_name) {
    static const PmwFile f[] = {
        {"src/dump.php", "<?php\nnamespace App;\nclass dump { public $x; }\n"
                         "function dump($x) { return $x; }\n"},
        {"src/Use.php", "<?php\nnamespace App;\n"
                        "class User { public function go() { return dump(1); } }\n"},
        {"src/pick.php", "<?php\nclass pick { public $x; }\n"
                         "function pick($x) { return $x; }\n"},
        {"src/menu.php", "<?php\nfunction menu() { return [1]; }\n$menu = menu();\n"},
        {"src/show.php", "<?php\nfunction choose() { return pick(1); }\n"
                         "function show() { return menu(); }\n"},
    };
    static const PmwExpect want[] = {
        {"User.go", "dump.dump", true, true},
        {"show.choose", "pick.pick", true, false},
        {"show.show", "menu.menu", true, false},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 3), 0);
    PASS();
}

/* src/a.php and src/a/X.php: the method X::m of the one and the function m of the
 * other share the QN src.a.X.m, and the registry holds the method's label. The engine
 * reads the function from its namespace; its answer is no guess and stands on both
 * routes. */
TEST(phpmw_engine_answer_stands_on_a_shared_qn) {
    static const PmwFile f[] = {
        {"src/a.php", "<?php\nnamespace App\\Other;\n"
                      "class X { public static function m($x) { return $x; } }\n"},
        {"src/a/X.php", "<?php\nnamespace App;\nfunction m($x) { return $x; }\n"},
        {"src/Use.php", "<?php\nnamespace App;\n"
                        "class User { public function go() { return m(1); } }\n"},
    };
    static const PmwExpect want[] = {{"User.go", "a.X.m", true, true}};
    ASSERT_EQ(pmw_check(f, 3, want, 1), 0);
    PASS();
}

/* The form is read from the syntax: a name that is computed fixes nothing. */
TEST(phpmw_call_form_follows_the_syntax) {
    const char *src = "<?php\nfunction t($x, $f, $m) {\n"
                      "    plain(); \\A\\full(); $f();\n"
                      "    $x->member(); $x?->nullsafe(); $x->$m();\n"
                      "    X::scoped(); new Made();\n}\n";
    CBMFileResult *r =
        cbm_extract_file(src, (int)strlen(src), CBM_LANG_PHP, "test", "t.php", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    int functions = 0;
    int methods = 0;
    for (int i = 0; i < r->calls.count; i++) {
        const CBMCall *c = &r->calls.items[i];
        bool function = strstr(c->callee_name, "plain") || strstr(c->callee_name, "full");
        bool method = strstr(c->callee_name, "member") || strstr(c->callee_name, "nullsafe") ||
                      strstr(c->callee_name, "scoped");
        ASSERT_EQ((int)c->call_form, function ? CBM_CALL_FORM_FUNCTION
                                     : method ? CBM_CALL_FORM_METHOD
                                              : CBM_CALL_FORM_OTHER);
        functions += function;
        methods += method;
    }
    ASSERT_EQ(functions, 2);
    ASSERT_EQ(methods, 3);
    cbm_free_result(r);
    PASS();
}

/* One `use` nobody can place (App\Pcre\Preg lies under the project's own prefix
 * and is not in it) leaves the file's imports unknown as a whole. Its other
 * class imports still name their classes: the typed call, the call on an
 * aliased class and the property's type reach them, never a namesake. */
TEST(phpmw_undecided_use_keeps_the_other_class_imports) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Util/Svn.php", "<?php\nnamespace App\\Util;\n"
                             "class Svn { public static function clean(): void {}\n"
                             "    public function version(): string { return ''; } }\n"},
        {"src/Util/Git.php", "<?php\nnamespace App\\Util;\n"
                             "class Git { public static function clean(): void {}\n"
                             "    public function version(): string { return ''; } }\n"},
        {"src/Down/Loader.php",
         "<?php\nnamespace App\\Down;\nuse App\\Pcre\\Preg;\nuse App\\Util\\Svn as SvnUtil;\n"
         "class Loader {\n"
         "    public function __construct(private SvnUtil $svn) {}\n"
         "    public function alias(): void { SvnUtil::clean(); }\n"
         "    public function param(SvnUtil $s): string { return $s->version(); }\n"
         "    public function prop(): string { return $this->svn->version(); }\n"
         "}\n"},
    };
    static const PmwExpect want[] = {
        {"Loader.alias", "Svn.clean", true, true},   {"Loader.alias", "Git.clean", false, false},
        {"Loader.param", "Svn.version", true, true}, {"Loader.param", "Git.version", false, false},
        {"Loader.prop", "Svn.version", true, true},  {"Loader.prop", "Git.version", false, false},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 6), 0);
    PASS();
}

/* A parent is the class its own file names, wherever the caller stands: by its
 * namespace, by a `use` alias, and on through a grandparent in a third file.
 * Each has a namesake beside the caller that declares the same method. */
TEST(phpmw_parent_is_named_by_its_own_file) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Forms/BaseList.php",
         "<?php\nnamespace App\\Forms;\n"
         "class BaseList { public static function all(): array { return []; }\n"
         "    public function first(): int { return 1; } }\n"},
        {"src/Forms/UserList.php", "<?php\nnamespace App\\Forms;\n"
                                   "class UserList extends BaseList {}\n"},
        {"src/Forms/Admin/AdminList.php",
         "<?php\nnamespace App\\Forms\\Admin;\nuse App\\Forms\\UserList as Plain;\n"
         "class AdminList extends Plain {}\n"},
        {"src/Http/BaseList.php",
         "<?php\nnamespace App\\Http;\n"
         "class BaseList { public static function all(): array { return []; }\n"
         "    public function first(): int { return 2; } }\n"},
        {"src/Http/Plain.php", "<?php\nnamespace App\\Http;\n"
                               "class Plain { public static function all(): array { return []; }\n"
                               "    public function first(): int { return 3; } }\n"},
        {"src/Http/Show.php",
         "<?php\nnamespace App\\Http;\nuse App\\Forms\\UserList;\n"
         "use App\\Forms\\Admin\\AdminList;\n"
         "class Show {\n"
         "    public function parentStatic(): array { return UserList::all(); }\n"
         "    public function grandStatic(): array { return AdminList::all(); }\n"
         "    public function grandMember(AdminList $l): int { return $l->first(); }\n"
         "}\n"},
        {"src/Forms/Admin/Root.php",
         "<?php\nnamespace App\\Forms\\Admin;\n"
         "class Root extends AdminList {\n"
         "    public function first(): int { return parent::first(); }\n"
         "    public function own(): array { return $this->all(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Show.parentStatic", "Forms.BaseList.BaseList.all", true, true},
        {"Show.parentStatic", "Http.BaseList.BaseList.all", false, false},
        {"Show.grandStatic", "Forms.BaseList.BaseList.all", true, true},
        {"Show.grandStatic", "Http.Plain.Plain.all", false, false},
        {"Show.grandMember", "Forms.BaseList.BaseList.first", true, true},
        {"Show.grandMember", "Http.Plain.Plain.first", false, false},
        {"Root.first", "Forms.BaseList.BaseList.first", true, true},
        {"Root.own", "Forms.BaseList.BaseList.all", true, true},
    };
    ASSERT_EQ(pmw_check(f, 8, want, 8), 0);
    PASS();
}

/* A parent outside the project is no namesake of the project's: Vendor\Command
 * is not App\Command, so a member it may have is not drawn on App\Command. */
TEST(phpmw_vendor_parent_is_no_project_namesake) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Command.php", "<?php\nnamespace App;\n"
                            "class Command { public function name(): string { return ''; } }\n"},
        {"src/Other.php", "<?php\nnamespace App;\n"
                          "class Other { public function name(): string { return ''; } }\n"},
        {"src/Cli/Task.php", "<?php\nnamespace App\\Cli;\nuse Vendor\\Command;\n"
                             "class Task extends Command {}\n"},
        {"src/Cli/Sub.php", "<?php\nnamespace App\\Cli;\n"
                            "class Sub extends Task {\n"
                            "    public function run(): string { return $this->name(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Sub.run", "Command.name", false, true},
        {"Sub.run", "Other.name", false, true},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 2), 0);
    PASS();
}

/* A property has the type its declaration gives it, also where a parent or a
 * trait of another file declares it: `T $p`, `?T $p`, `T|null $p`, a promoted
 * constructor parameter, a trait's private property. Two classes declare the
 * method, so no name guess can answer. No type: a union of two classes, an
 * untyped property, a parent's private property, a class of a vendor whose
 * short name the project has too. */
TEST(phpmw_inherited_property_types) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Db/Conn.php", "<?php\nnamespace App\\Db;\n"
                            "class Conn { public function ask(): int { return 1; } }\n"},
        {"src/Db/Mock.php", "<?php\nnamespace App\\Db;\n"
                            "class Mock { public function ask(): int { return 2; } }\n"},
        {"src/Web/Conn.php", "<?php\nnamespace App\\Web;\n"
                             "class Conn { public function ask(): int { return 3; } }\n"},
        {"src/Base/Logs.php", "<?php\nnamespace App\\Base;\nuse App\\Db\\Conn;\n"
                              "trait Logs { private Conn $log; }\n"},
        {"src/Base/Ctl.php",
         "<?php\nnamespace App\\Base;\nuse App\\Db\\Conn as C;\nuse App\\Db\\Mock;\n"
         "use Vendor\\Net\\Mock as Remote;\n"
         "abstract class Ctl {\n"
         "    protected C $plain;\n    protected ?C $opt;\n    protected C|null $either;\n"
         "    protected C|Mock $two;\n    protected $bare;\n    private C $hidden;\n"
         "    protected Remote $far;\n"
         "    public function __construct(protected readonly C $made) {}\n}\n"},
        {"src/Web/Page.php",
         "<?php\nnamespace App\\Web;\nuse App\\Base\\Ctl;\nuse App\\Base\\Logs;\n"
         "class Page extends Ctl {\n    use Logs;\n"
         "    public function plain(): int { return $this->plain->ask(); }\n"
         "    public function opt(): int { return $this->opt?->ask(); }\n"
         "    public function either(): int { return $this->either->ask(); }\n"
         "    public function made(): int { return $this->made->ask(); }\n"
         "    public function log(): int { return $this->log->ask(); }\n"
         "    public function two(): int { return $this->two->ask(); }\n"
         "    public function bare(): int { return $this->bare->ask(); }\n"
         "    public function hidden(): int { return $this->hidden->ask(); }\n"
         "    public function far(): int { return $this->far->ask(); }\n"
         "}\n"},
    };
    static const PmwExpect want[] = {
        {"Page.plain", "Db.Conn.Conn.ask", true, true},
        {"Page.plain", "Web.Conn.Conn.ask", false, false},
        {"Page.opt", "Db.Conn.Conn.ask", true, true},
        {"Page.either", "Db.Conn.Conn.ask", true, true},
        {"Page.made", "Db.Conn.Conn.ask", true, true},
        {"Page.log", "Db.Conn.Conn.ask", true, true},
        {"Page.two", "Conn.ask", false, true},
        {"Page.two", "Mock.ask", false, true},
        {"Page.bare", "Conn.ask", false, true},
        {"Page.hidden", "Conn.ask", false, true},
        {"Page.far", "Mock.ask", false, true},
    };
    ASSERT_EQ(pmw_check(f, 7, want, 11), 0);
    PASS();
}

/* What a child gets from a property of its parent is the same whether the parent
 * stands in the child's file or in another one: nothing from a private property,
 * also where the child declares an untyped one of that name, and nothing from a union
 * or intersection of two classes. The class itself keeps its answers. Two classes
 * declare the method, so no name guess can answer. By the language's rules `$this->c`
 * in Kid is Kid's own untyped property, and `$this->two` may hold either class.
 *
 * A child's own untyped property has the class its constructor creates (`made`) or its
 * comment names (`noted`). Where neither holds, as a second method assigns it (`late`)
 * or a trait of the class may (`mixed`), it has no type: never the one of the parent's
 * private property of that name. */
#define PMW_PARENT_BODY                                                            \
    "class Base {\n    private Conn $c;\n    private Conn $mine;\n"                \
    "    protected Conn|Mock $two;\n    protected Conn&Mock $both;\n"              \
    "    protected Conn $ok;\n    protected Mock $up;\n"                           \
    "    private Conn $made;\n    private Conn $late;\n    private Conn $mixed;\n" \
    "    public function base(): int { return $this->made->ask(); }\n"             \
    "    public function own(): int { return $this->mine->ask(); }\n}\n"
#define PMW_CHILD_BODY                                                              \
    "class Kid extends Base {\n    private $c;\n"                                   \
    "    public function untyped(): int { return $this->c->ask(); }\n"              \
    "    public function hidden(): int { return $this->mine->ask(); }\n"            \
    "    public function either(): int { return $this->two->ask(); }\n"             \
    "    public function both(): int { return $this->both->ask(); }\n"              \
    "    public function plain(): int { return $this->ok->ask(); }\n"               \
    "    private $made;\n    private $late;\n"                                      \
    "    /** @var \\App\\Db\\Conn */\n    private $noted;\n"                        \
    "    public function __construct() {\n"                                         \
    "        $this->made = new \\App\\Db\\Mock();\n"                                \
    "        $this->late = new \\App\\Db\\Mock();\n    }\n"                         \
    "    public function reset(object $any): void { $this->late = $any; }\n"        \
    "    public function made(): int { return $this->made->ask(); }\n"              \
    "    public function late(): int { return $this->late->ask(); }\n"              \
    "    public function noted(): int { return $this->noted->ask(); }\n"            \
    "    public function up(): int { return $this->up->ask(); }\n}\n"               \
    "trait Quiet {}\n"                                                              \
    "class Mix extends Base {\n    use Quiet;\n    private $mixed;\n"               \
    "    public function __construct() { $this->mixed = new \\App\\Db\\Mock(); }\n" \
    "    public function mixed(): int { return $this->mixed->ask(); }\n}\n"
#define PMW_PARENT_USES "<?php\nnamespace App\\Web;\nuse App\\Db\\Conn;\nuse App\\Db\\Mock;\n"
#define PMW_CONNS                                                                     \
    {"src/Db/Conn.php", "<?php\nnamespace App\\Db;\n"                                 \
                        "class Conn { public function ask(): int { return 1; } }\n"}, \
        {"src/Db/Mock.php", "<?php\nnamespace App\\Db;\n"                             \
                            "class Mock { public function ask(): int { return 2; } }\n"}
TEST(phpmw_child_reads_a_parents_declarations_alike) {
    static const PmwFile one[] = {
        PMW_CONNS, {"src/Web/Base.php", PMW_PARENT_USES PMW_PARENT_BODY PMW_CHILD_BODY}};
    static const PmwFile two[] = {
        PMW_CONNS,
        {"src/Web/Base.php", PMW_PARENT_USES PMW_PARENT_BODY},
        {"src/Web/Kid.php", "<?php\nnamespace App\\Web;\n" PMW_CHILD_BODY}};
    static const PmwExpect want[] = {
        {"Base.own", "Conn.ask", true, true},     {"Kid.plain", "Conn.ask", true, true},
        {"Kid.untyped", "Conn.ask", false, true}, {"Kid.hidden", "Conn.ask", false, true},
        {"Kid.either", "Conn.ask", false, true},  {"Kid.either", "Mock.ask", false, true},
        {"Kid.both", "Conn.ask", false, true},    {"Kid.both", "Mock.ask", false, true},
        {"Base.base", "Conn.ask", true, true},    {"Base.base", "Mock.ask", false, true},
        {"Kid.made", "Mock.ask", true, true},     {"Kid.made", "Conn.ask", false, true},
        {"Kid.late", "Conn.ask", false, true},    {"Kid.late", "Mock.ask", false, true},
        {"Kid.noted", "Conn.ask", true, true},    {"Kid.up", "Mock.ask", true, true},
        {"Mix.mixed", "Conn.ask", false, true},   {"Mix.mixed", "Mock.ask", false, true},
    };
    ASSERT_EQ(pmw_check(one, 3, want, 18), 0);
    ASSERT_EQ(pmw_check(two, 4, want, 18), 0);
    PASS();
}

/* A trait's private property belongs to the class that uses the trait, not to that
 * class's children. */
TEST(phpmw_private_property_of_a_trait) {
    static const PmwFile f[] = {
        PMW_CONNS,
        {"src/Base/Logs.php", "<?php\nnamespace App\\Base;\nuse App\\Db\\Conn;\n"
                              "trait Logs { private Conn $log; protected Conn $open; }\n"},
        {"src/Web/Page.php", "<?php\nnamespace App\\Web;\nuse App\\Base\\Logs;\n"
                             "class Page {\n    use Logs;\n"
                             "    public function log(): int { return $this->log->ask(); }\n}\n"},
        {"src/Web/Sub.php", "<?php\nnamespace App\\Web;\n"
                            "class Sub extends Page {\n"
                            "    public function kid(): int { return $this->log->ask(); }\n"
                            "    public function open(): int { return $this->open->ask(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Page.log", "Conn.ask", true, true},
        {"Sub.open", "Conn.ask", true, true},
        {"Sub.kid", "Conn.ask", false, true},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 3), 0);
    PASS();
}

/* In an anonymous class `$this` is the anonymous object, not one of the class around
 * it: neither that class's own property nor its parent's types it. */
TEST(phpmw_this_in_an_anonymous_class) {
    static const PmwFile f[] = {
        PMW_CONNS,
        {"src/Web/Base.php", "<?php\nnamespace App\\Web;\nuse App\\Db\\Conn;\n"
                             "class Base { protected Conn $up; }\n"},
        {"src/Web/Outer.php",
         "<?php\nnamespace App\\Web;\nuse App\\Db\\Conn;\n"
         "class Outer extends Base {\n    private Conn $near;\n"
         "    public function make() {\n"
         "        return new class {\n"
         "            public function parent(): int { return $this->up->ask(); }\n"
         "            public function around(): int { return $this->near->ask(); }\n"
         "        };\n    }\n"
         "    public function outer(): int { return $this->up->ask(); }\n}\n"},
    };
    PmwProj p;
    for (int route = 0; route < 2; route++) {
        ASSERT_TRUE(pmw_index(&p, f, 4, route == 1));
        cbm_edge_t *edges = NULL;
        int n = 0;
        int asks = 0;
        ASSERT_EQ(cbm_store_find_edges_by_type(p.store, p.project, "CALLS", &edges, &n),
                  CBM_STORE_OK);
        for (int i = 0; i < n; i++) {
            cbm_node_t tgt;
            ASSERT_EQ(cbm_store_find_node_by_id(p.store, edges[i].target_id, &tgt), CBM_STORE_OK);
            /* engine edges only: a name guess may still take one of the two classes */
            asks += pmw_tail(tgt.qualified_name, "Conn.ask") && edges[i].properties_json &&
                    strstr(edges[i].properties_json, "\"strategy\":\"php_") != NULL;
            cbm_node_free_fields(&tgt);
        }
        cbm_store_free_edges(edges, n);
        char strategy[64];
        bool outer = pmw_edge(&p, "Outer.outer", "Conn.ask", strategy, sizeof(strategy));
        pmw_close(&p);
        ASSERT_TRUE(outer && pmw_php_strategy(strategy));
        ASSERT_EQ(asks, 1); /* Outer.outer alone */
    }
    PASS();
}

/* A facade of a library answers every static name through its parent's
 * __callStatic; a member of a library class is the library's too. No project method
 * of the name is the target, also where a class of the project extends the facade or
 * inherits the static method from a library's class. */
TEST(phpmw_vendor_magic_is_no_project_method) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Dav.php", "<?php\nnamespace App;\n"
                        "class Dav { public function fake(): void {} }\n"},
        {"src/Policy.php", "<?php\nnamespace App;\n"
                           "class Policy { public static function create($u) { return $u; } }\n"},
        {"src/Models/User.php", "<?php\nnamespace App\\Models;\n"
                                "use Illuminate\\Database\\Eloquent\\Model;\n"
                                "class User extends Model {\n"
                                "    public static function named($n) { return $n; }\n}\n"},
        {"src/Models/Line.php", "<?php\nnamespace App\\Models;\n"
                                "use Illuminate\\Support\\Facades\\Facade;\n"
                                "class Line extends Facade {}\n"},
        {"src/Jobs.php", "<?php\nnamespace App;\nuse Illuminate\\Support\\Facades\\Queue;\n"
                         "use Illuminate\\Database\\Eloquent\\Builder;\n"
                         "use App\\Models\\User;\nuse App\\Models\\Line;\n"
                         "class Jobs {\n"
                         "    public function model() { return User::create([]); }\n"
                         "    public function own() { return User::named('a'); }\n"
                         "    public function line() { return Line::fake(); }\n"
                         "    public function facade(): void { Queue::fake(); }\n"
                         "    public function member(Builder $b): void { $b->fake(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Jobs.facade", "Dav.fake", false, false},     {"Jobs.member", "Dav.fake", false, false},
        {"Jobs.model", "Policy.create", false, false}, {"Jobs.line", "Dav.fake", false, false},
        {"Jobs.own", "User.named", true, true},
    };
    ASSERT_EQ(pmw_check(f, 6, want, 5), 0);
    PASS();
}

/* A static call on a class of the project below a library's class: the library has the
 * method itself (`use`d or written in full), a library's trait may bring it, or only its
 * __callStatic answers. An unrelated class declares each name, and is never the target.
 * `parent::` in a grandchild asks the class between, which has it from the library too.
 * A class between that declares the method is the target, by X::, static::, self:: and
 * parent::. Member calls: the same class between is the target of `->`. `static::` in the
 * class itself may mean a class below it, so there the name still finds that one. */
TEST(phpmw_static_call_below_a_library_class) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"src/Names.php", "<?php\nnamespace App;\nclass Names {\n"
                          "    public static function create($a) {}\n"
                          "    public static function factory() {}\n"
                          "    public static function fake() {}\n}\n"},
        {"src/M/User.php", "<?php\nnamespace App\\M;\nuse Illuminate\\Database\\Eloquent\\Model;\n"
                           "class User extends Model {\n"
                           "    public static function late() { return static::all(); }\n}\n"},
        {"src/M/Guest.php", "<?php\nnamespace App\\M;\nclass Guest extends User {\n"
                            "    public static function all() { return []; }\n"
                            "    public static function spy() { return 1; }\n}\n"},
        {"src/M/Full.php", "<?php\nnamespace App\\M;\n"
                           "class Full extends \\Illuminate\\Database\\Eloquent\\Model {}\n"},
        {"src/M/Made.php", "<?php\nnamespace App\\M;\nuse Illuminate\\Database\\Eloquent\\Model;\n"
                           "use Vendor\\HasFactory;\n"
                           "class Made extends Model { use HasFactory; }\n"},
        {"src/M/Line.php", "<?php\nnamespace App\\M;\nuse Illuminate\\Support\\Facades\\Facade;\n"
                           "class Line extends Facade {\n"
                           "    public static function late() { return static::spy(); }\n}\n"},
        {"src/M/Admin.php", "<?php\nnamespace App\\M;\nclass Admin extends User {\n"
                            "    public static function up() { return parent::create([]); }\n}\n"},
        {"src/M/Mid.php", "<?php\nnamespace App\\M;\nuse Illuminate\\Database\\Eloquent\\Model;\n"
                          "class Mid extends Model {\n"
                          "    public static function find($id) { return $id; }\n"
                          "    public function save() { return 1; }\n}\n"},
        {"src/M/Kid.php", "<?php\nnamespace App\\M;\nclass Kid extends Mid {\n"
                          "    public function late() { return static::find(1); }\n"
                          "    public function same() { return self::find(1); }\n"
                          "    public function above() { return parent::find(1); }\n"
                          "    public function member() { return $this->save(); }\n}\n"},
        {"src/Use.php", "<?php\nnamespace App;\nuse App\\M\\User;\nuse App\\M\\Full;\n"
                        "use App\\M\\Made;\nuse App\\M\\Line;\nuse App\\M\\Kid;\n"
                        "class Calls {\n"
                        "    public function user() { return User::create([]); }\n"
                        "    public function full() { return Full::create([]); }\n"
                        "    public function made() { return Made::create([]); }\n"
                        "    public function brought() { return Made::factory(); }\n"
                        "    public function line() { return Line::fake(); }\n"
                        "    public function kid() { return Kid::find(1); }\n"
                        "    public function saved(Kid $k) { return $k->save(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Calls.user", "Names.create", false, false},
        {"Calls.full", "Names.create", false, false},
        {"Calls.made", "Names.create", false, false},
        {"Calls.brought", "Names.factory", false, false},
        {"Calls.line", "Names.fake", false, false},
        {"Admin.up", "Names.create", false, false},
        {"User.late", "Guest.all", true, false},
        {"Line.late", "Guest.spy", true, false},
        {"Calls.kid", "Mid.find", true, true},
        {"Kid.late", "Mid.find", true, true},
        {"Kid.same", "Mid.find", true, true},
        {"Kid.above", "Mid.find", true, true},
        {"Calls.saved", "Mid.save", true, true},
        {"Kid.member", "Mid.save", true, true},
    };
    ASSERT_EQ(pmw_check(f, 11, want, 14), 0);
    PASS();
}

/* `$this->m()` that the engine does not answer keeps the edge its name finds: the
 * method can stand where the engine does not look. A parent, a grandparent and a trait
 * without a namespace, a parent written in other case, a class the project declares
 * twice, a parent named `namespace\X`, a method of a class below, a class declared
 * under a condition. */
TEST(phpmw_unanswered_this_call_keeps_its_name_guess) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        {"lib/Root.php", "<?php\nclass Root { public function fromRoot() {} }\n"},
        {"lib/Base.php", "<?php\nclass Base extends Root { public function fromBase() {} }\n"},
        {"lib/Fonts.php", "<?php\ntrait Fonts { public function fromTrait() {} }\n"},
        {"lib/Nested.php", "<?php\ntrait Inner { public function fromInner() {} }\n"},
        {"lib/Outer.php", "<?php\ntrait Outer { use Inner; }\n"},
        {"lib/Plain.php", "<?php\nclass Plain extends Base {\n    use Fonts, Outer;\n"
                          "    public function parent() { $this->fromBase(); }\n"
                          "    public function grand() { $this->fromRoot(); }\n"
                          "    public function brought() { $this->fromTrait(); }\n"
                          "    public function deep() { $this->fromInner(); }\n}\n"},
        {"lib/Cased.php", "<?php\nclass Cased extends BASE {\n"
                          "    public function run() { $this->fromBase(); }\n}\n"},
        {"src/Twin.php", "<?php\nnamespace App;\n"
                         "class Twin { public function fromTwin() {} }\n"},
        {"compat/Twin.php", "<?php\nnamespace App;\nclass Twin {}\n"},
        {"src/Job.php", "<?php\nnamespace App;\nclass Job extends Twin {\n"
                        "    public function run() { $this->fromTwin(); }\n}\n"},
        {"src/Only.php", "<?php\nnamespace App;\n"
                         "class Only { public function fromOnly() {} }\n"},
        {"src/Near.php", "<?php\nnamespace App;\nclass Near extends namespace\\Only {\n"
                         "    public function run() { $this->fromOnly(); }\n}\n"},
        {"src/Host.php", "<?php\nnamespace App;\nuse Vendor\\Command;\n"
                         "class Host extends Command {\n"
                         "    public function run() { $this->fromBelow(); }\n}\n"},
        {"src/Below.php", "<?php\nnamespace App;\n"
                          "class Below extends Host { public function fromBelow() {} }\n"},
        {"src/Old.php", "<?php\nnamespace App;\n"
                        "class Old { public function fromOld() {} }\n"},
        {"src/Either.php", "<?php\nnamespace App;\nif (PHP_VERSION_ID > 80000) {\n"
                           "    class Either extends Old {}\n} else {\n"
                           "    class Either extends \\Vendor\\Shim {}\n}\n"},
        {"src/Last.php", "<?php\nnamespace App;\nclass Last extends Either {\n"
                         "    public function run() { $this->fromOld(); }\n}\n"},
    };
    static const PmwExpect want[] = {
        {"Plain.parent", "Base.fromBase", true, false},
        {"Plain.grand", "Root.fromRoot", true, false},
        {"Plain.brought", "Fonts.fromTrait", true, false},
        {"Plain.deep", "Inner.fromInner", true, false},
        {"Cased.run", "Base.fromBase", true, false},
        {"Job.run", "Twin.fromTwin", true, false},
        {"Near.run", "Only.fromOnly", true, false},
        {"Host.run", "Below.fromBelow", true, false},
        {"Last.run", "Old.fromOld", true, false},
    };
    ASSERT_EQ(pmw_check(f, 18, want, 9), 0);
    PASS();
}

#define PMW_NS(path, ns, body) {path, "<?php\nnamespace " ns ";\n" body "\n"}

/* A declared type is an upper bound: the object may be of a project class below it. So a
 * library's type that the file at hand knows only through another file rules no name out:
 * a library's method found through a project class, a project method's return type and an
 * inherited property leave the call to the name lookup. The library's type may have the
 * method itself, or be written by a short name that only the other file can place. What is
 * read through such a value is no better known: a method of an inherited property's class,
 * an element in foreach or by `[]`, a method on a type with arguments of a comment. The
 * class that has the method may get it from a trait or a parent, and its own ancestry may
 * be unknown or declared twice. */
TEST(phpmw_library_type_of_another_file_rules_nothing_out) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        PMW_NS("src/M/Nick.php", "App\\M", "trait Nick { public function nick() {} }"),
        PMW_NS("src/M/User.php", "App\\M",
               "class User extends \\Illuminate\\Database\\Eloquent\\Model {\n"
               "    use Nick;\n    public function full() {}\n"
               "    public function toArray() {}\n}"),
        PMW_NS("src/M/Admin.php", "App\\M",
               "class Admin extends User { public function ban() {} }"),
        PMW_NS("src/M/Row.php", "App\\M",
               "class Row extends \\Vendor\\Orm\\Entity { public function cell() {} }"),
        PMW_NS("src/M/Member.php", "App\\M",
               "class Member extends \\Illuminate\\Foundation\\Auth\\User {\n"
               "    public function badge() {}\n}"),
        PMW_NS("src/M/Twin.php", "App\\M", "class Twin {}"),
        PMW_NS("old/Twin.php", "App\\M",
               "class Twin extends \\Illuminate\\Database\\Eloquent\\Model {}"),
        PMW_NS("src/M/Half.php", "App\\M", "class Half extends Twin { public function side() {} }"),
        PMW_NS("src/M/Bag.php", "App\\M", "class Bag { public function total() {} }"),
        PMW_NS("src/M/Cart.php", "App\\M",
               "class Cart extends Bag implements \\Countable {\n"
               "    public function count(): int { return 0; }\n}"),
        PMW_NS("src/M/Fault.php", "App\\M",
               "class Fault extends \\RuntimeException { public function hint() {} }"),
        PMW_NS("src/R/Base.php", "App\\R",
               "use Vendor\\Orm\\Entity;\nuse Illuminate\\Database\\Eloquent\\Model;\n"
               "abstract class Base {\n"
               "    protected \\Throwable $err;\n    protected \\Countable $bag;\n"
               "    public function pick($id): ?Model { return null; }\n"
               "    public function load($id): ?Entity { return null; }\n}"),
        PMW_NS("src/R/Rows.php", "App\\R",
               "class Rows extends Base {\n"
               "    public function hinted() { $this->err->hint(); }\n"
               "    public function summed() { $this->bag->total(); }\n}"),
        PMW_NS("src/R/Repo.php", "App\\R",
               "use Vendor\\Orm\\Entity;\n"
               "class Repo { public function load($id): ?Entity { return null; } }"),
        PMW_NS("src/Near.php", "App", "class Near { use \\App\\R\\Finds; }"),
        PMW_NS("src/Ctl.php", "App",
               "use App\\R\\Repo;\nabstract class Ctl {\n    protected Repo $repo;\n"
               "    protected function repo(): Repo { return $this->repo; }\n}"),
        PMW_NS("src/Far.php", "App",
               "class Far extends Ctl {\n"
               "    public function prop() { $this->repo->load(1)->cell(); }\n}"),
        PMW_NS("src/R/Finds.php", "App\\R",
               "use Vendor\\Orm\\Entity;\n"
               "trait Finds { public function grab($id): ?Entity { return null; } }"),
        PMW_NS("src/R/Holds.php", "App\\R", "class Holds { use Finds; }"),
        PMW_NS("src/R/Gets.php", "App\\R", "class Gets extends Holds {}"),
        PMW_NS("src/R/Lines.php", "App\\R",
               "use Vendor\\Orm\\Entity;\nabstract class Lines implements \\Iterator, "
               "\\ArrayAccess {\n"
               "    public function current(): Entity { return $this->c; }\n"
               "    public function offsetGet($i): Entity { return $this->c; }\n}"),
        PMW_NS("src/R/Cells.php", "App\\R", "class Cells extends Lines {}"),
        PMW_NS("src/Deep.php", "App",
               "use App\\R\\Gets;\nuse App\\R\\Cells;\nclass Deep {\n"
               "    public function near(Near $n) { $n->grab(1)->cell(); }\n"
               "    public function got(Gets $g) { $g->grab(1)->cell(); }\n"
               "    public function each(Cells $c) { foreach ($c as $x) { $x->cell(); } }\n"
               "    public function at(Cells $c) { $c[0]->cell(); }\n"
               "    /** @param Menu<int, string> $m */\n"
               "    public function argued($m) { $m->filter()->sorted(); }\n}"),
        PMW_NS("src/Page.php", "App",
               "use App\\M\\User;\nuse App\\M\\Admin;\nuse App\\R\\Rows;\nclass Page {\n"
               "    public function own() { User::find(1)->full(); }\n"
               "    public function held() { $u = User::create([]); $u->full(); }\n"
               "    public function asked() { $u = User::where('a', 1)->first(); $u->full(); }\n"
               "    public function brought() { $u = User::find(1); $u->nick(); }\n"
               "    public function lower() { Admin::find(1)->ban(); }\n"
               "    public function fresh(Admin $a) { $a->fresh()->ban(); }\n"
               "    public function loaded(Rows $r) { $r->load(1)->cell(); }\n"
               "    public function picked(Rows $r) { $r->pick(1)->full(); }\n"
               "    public function badged(Rows $r) { $r->pick(1)->badge(); }\n"
               "    public function sided(Rows $r) { $r->pick(1)->side(); }\n}"),
        PMW_NS("src/Typed.php", "App",
               "use Illuminate\\Database\\Eloquent\\Model;\nuse App\\M\\User;\nclass Typed {\n"
               "    public function found() { User::find(1)->full(); }\n"
               "    public function cast() { User::find(1)->toArray(); }\n"
               "    public function of(Model $m) { return 1; }\n}"),
        PMW_NS("src/Items.php", "App", "class Items extends \\Illuminate\\Support\\Collection {}"),
        PMW_NS("src/Menu.php", "App",
               "use Illuminate\\Support\\Collection;\nclass Menu extends Items {\n"
               "    public function sorted() { return $this; }\n"
               "    public function shown() { return $this->filter()->sorted(); }\n"
               "    public function of(Collection $c) { return 1; }\n}"),
    };
    static const PmwExpect want[] = {
        {"Page.own", "User.full", true, false},       {"Page.held", "User.full", true, false},
        {"Page.asked", "User.full", true, false},     {"Page.brought", "Nick.nick", true, false},
        {"Page.lower", "Admin.ban", true, false},     {"Page.fresh", "Admin.ban", true, false},
        {"Page.loaded", "Row.cell", true, false},     {"Page.picked", "User.full", true, false},
        {"Page.badged", "Member.badge", true, false}, {"Page.sided", "Half.side", true, false},
        {"Rows.hinted", "Fault.hint", true, false},   {"Rows.summed", "Bag.total", true, false},
        {"Typed.found", "User.full", true, false},    {"Typed.cast", "User.toArray", true, false},
        {"Menu.shown", "Menu.sorted", true, false},   {"Far.prop", "Row.cell", true, false},
        {"Deep.near", "Row.cell", true, false},       {"Deep.got", "Row.cell", true, false},
        {"Deep.each", "Row.cell", true, false},       {"Deep.at", "Row.cell", true, false},
        {"Deep.argued", "Menu.sorted", true, false},
    };
    ASSERT_EQ(pmw_check(f, 28, want, 21), 0);
    PASS();
}

/* A library's type that the file knows by itself rules a project method of the name out:
 * the type of a parameter or property it imports, and what a method returns that the
 * receiver's class declares, a trait that an imported class uses, or a parent class or
 * interface that the file imports too, step by step, or that a class of this file names. So a class
 * that wraps an object of the type it implements does not call itself. The library's type may have
 * the method from a parent of its own, like an exception's getMessage(). */
TEST(phpmw_library_type_of_this_file_rules_names_out) {
    static const PmwFile f[] = {
        {"composer.json", "{\"autoload\": {\"psr-4\": {\"App\\\\\": \"src/\"}}}\n"},
        PMW_NS("src/Request.php", "App",
               "use Vendor\\Http\\RequestInterface;\n"
               "class Request implements RequestInterface {\n"
               "    public function __construct(private RequestInterface $inner) {}\n"
               "    public function line($n) { return $this->inner->line($n); }\n"
               "    public function ajax() { return $this->inner->line('x'); }\n}"),
        PMW_NS("src/Page.php", "App",
               "use Vendor\\Http\\RequestInterface;\nclass Page {\n"
               "    public function read(RequestInterface $r) { return $r->line('x'); }\n}"),
        PMW_NS("src/Probe.php", "App", "class Probe { public function click() {} }"),
        PMW_NS("src/Steps.php", "App",
               "use Vendor\\Web\\Element;\nabstract class Steps {\n"
               "    public function link($t): Element { return $this->e; }\n}"),
        PMW_NS("src/Browse.php", "App",
               "class Browse extends Steps {\n"
               "    public function go() { $this->link('x')->click(); }\n}"),
        PMW_NS("src/R/Pages.php", "App\\R",
               "use Vendor\\Web\\Element;\n"
               "class Pages { public function top(): Element { return $this->e; } }"),
        PMW_NS("src/R/Sheets.php", "App\\R", "class Sheets extends Pages {}"),
        PMW_NS("src/R/Finds.php", "App\\R",
               "use Vendor\\Web\\Element;\n"
               "trait Finds { public function seek(): Element { return $this->e; } }"),
        PMW_NS("src/R/Uses.php", "App\\R", "class Uses { use Finds; }"),
        PMW_NS("src/R/Ends.php", "App\\R",
               "use Vendor\\Web\\Element;\n"
               "interface Ends { public function last(): Element; }"),
        PMW_NS("src/R/Books.php", "App\\R",
               "abstract class Books extends Sheets implements Ends {}"),
        PMW_NS("src/Visit.php", "App",
               "use App\\R\\Pages;\nuse App\\R\\Sheets;\nuse App\\R\\Uses;\n"
               "use App\\R\\Ends;\nuse App\\R\\Books;\nclass Visit {\n"
               "    public function far(Books $b) { $b->top()->click(); }\n"
               "    public function end(Books $b) { $b->last()->click(); }\n"
               "    public function go(Pages $p) { $p->top()->click(); }\n"
               "    public function on(Sheets $s) { $s->top()->click(); }\n"
               "    public function by(Uses $u) { $u->seek()->click(); }\n}"),
        PMW_NS("src/Ini.php", "App", "class Ini { public static function getMessage() {} }"),
        PMW_NS("src/Fails.php", "App",
               "use App\\Gone\\Thing;\nclass Fails {\n"
               "    public function told(\\Exception $e) { return $e->getMessage(); }\n"
               "    public function caught() {\n"
               "        try { f(); } catch (\\LogicException $e) { return $e->getMessage(); }\n"
               "    }\n}"),
    };
    static const PmwExpect want[] = {
        {"Request.line", "Request.line", false, false},
        {"Request.ajax", "Request.line", false, false},
        {"Page.read", "Request.line", false, false},
        {"Browse.go", "Probe.click", false, false},
        {"Browse.go", "Steps.link", true, true},
        {"Visit.go", "Probe.click", false, false},
        {"Visit.go", "Pages.top", true, true},
        {"Visit.on", "Probe.click", false, false},
        {"Visit.on", "Pages.top", true, true},
        {"Visit.by", "Probe.click", false, false},
        {"Visit.far", "Probe.click", false, false},
        {"Visit.far", "Pages.top", true, true},
        {"Visit.end", "Probe.click", false, false},
        {"Fails.told", "Ini.getMessage", false, false},
        {"Fails.caught", "Ini.getMessage", false, false},
    };
    ASSERT_EQ(pmw_check(f, 15, want, 15), 0);
    PASS();
}

/* What the file's own view reaches through nested traits rules names out as well: the class
 * uses a trait that uses another one, each in its own file. In view are the traits of an
 * imported class, and what stands behind those that the file imports too. A nested trait
 * behind one that the file does not import is out of view (`behind`), and hides no member of
 * the trait listed after it (`second`). One class has the
 * method, so a name that is free to answer would answer. */
TEST(phpmw_library_type_behind_nested_traits) {
    static const PmwFile f[] = {
        PMW_NS("src/Dec.php", "App", "class Dec { public function zork() {} }"),
        PMW_NS("src/T/Inner.php", "App\\T",
               "use Vendor\\Orm\\Entity;\n"
               "trait Inner { public function grab(): Entity { return $this->e; } }"),
        PMW_NS("src/T/Outer.php", "App\\T", "trait Outer { use Inner; }"),
        PMW_NS("src/T/Third.php", "App\\T", "trait Third { use Outer; }"),
        PMW_NS("src/T/Uses.php", "App\\T", "class Uses { use Outer; }"),
        PMW_NS("src/T/Calm.php", "App\\T", "trait Calm { use Quiet; }"),
        PMW_NS("src/T/Quiet.php", "App\\T", "trait Quiet { public function hush() {} }"),
        PMW_NS("src/T/Pair.php", "App\\T", "class Pair { use Calm, Inner; }"),
        PMW_NS("src/Both.php", "App",
               "use App\\T\\Pair;\nclass Both {\n"
               "    public function second(Pair $p) { $p->grab()->zork(); }\n}"),
        PMW_NS("src/Own.php", "App",
               "use App\\T\\Outer;\nclass Own {\n    use Outer;\n"
               "    public function here() { $this->grab()->zork(); }\n}"),
        PMW_NS("src/Deep.php", "App",
               "use App\\T\\Third;\nuse App\\T\\Outer;\nclass Deep {\n    use Third;\n"
               "    public function three() { $this->grab()->zork(); }\n}"),
        PMW_NS("src/Page.php", "App",
               "use App\\T\\Uses;\nuse App\\T\\Outer;\nuse App\\T\\Inner;\nclass Page {\n"
               "    public function given(Uses $u) { $u->grab()->zork(); }\n}"),
        PMW_NS("src/Side.php", "App",
               "use App\\T\\Uses;\nclass Side {\n"
               "    public function behind(Uses $u) { $u->grab()->zork(); }\n}"),
    };
    static const PmwExpect want[] = {
        {"Own.here", "Inner.grab", true, false},  {"Own.here", "Dec.zork", false, false},
        {"Deep.three", "Dec.zork", false, false}, {"Page.given", "Dec.zork", false, false},
        {"Side.behind", "Dec.zork", true, false}, {"Both.second", "Dec.zork", false, false},
    };
    ASSERT_EQ(pmw_check(f, 13, want, 6), 0);
    PASS();
}

/* A type learned through another file takes no class away that this file gives a variable, in
 * a parameter or a comment: not for a type above it, a library's, one below it or an unrelated
 * one. The assignment may stand in one branch only (`unset`), or be one side of `?:` (`filled`).
 * A union gives its first class (`union`). Where the file gives no class, as with a comment
 * without a variable (`nameless`), the learned type stands. A loop puts other objects in its
 * variable: the learned type of its elements stands in a fresh one (`fresh`), and one that had a
 * class has none after
 * (`each`, `bare`). Of the arms of `?:` and match, one that this file knows goes first. Each
 * method stands in several classes, so no name lookup can answer for the engine. */
TEST(phpmw_type_of_another_file_widens_no_variable) {
    static const PmwFile f[] = {
        PMW_NS("src/M/User.php", "App\\M",
               "class User extends \\Illuminate\\Database\\Eloquent\\Model {\n"
               "    public function nick() {}\n}"),
        PMW_NS("src/Dog.php", "App", "class Dog { public function nick() {} }"),
        PMW_NS("src/P/Animal.php", "App\\P", "class Animal { public function speak() {} }"),
        PMW_NS("src/P/Cat.php", "App\\P",
               "class Cat extends Animal { public function speak() {} }"),
        PMW_NS("src/P/Foo.php", "App\\P", "class Foo { public function run() {} }"),
        PMW_NS("src/P/Bar.php", "App\\P", "class Bar { public function run() {} }"),
        PMW_NS("src/P/Odd.php", "App\\P",
               "class Odd extends \\Vendor\\Part { public function run() {} }"),
        PMW_NS("src/R/Repo.php", "App\\R",
               "use Illuminate\\Database\\Eloquent\\Model;\nuse App\\P\\Animal;\n"
               "use App\\P\\Cat;\nuse App\\P\\Bar;\nclass Repo {\n"
               "    public function find($id): Model { return $this->m; }\n"
               "    public function get($id): Animal { return $this->a; }\n"
               "    public function cat($id): Cat { return $this->c; }\n"
               "    public function bar($id): Bar { return $this->b; }\n}"),
        PMW_NS("src/R/Pets.php", "App\\R",
               "use App\\P\\Animal;\nabstract class Pets implements \\Iterator {\n"
               "    public function current(): Animal { return $this->a; }\n}"),
        PMW_NS("src/R/Ctl.php", "App\\R",
               "use App\\P\\Animal;\nabstract class Ctl {\n"
               "    protected Repo $repo;\n    protected Animal $pet;\n"
               "    protected Pets $pets;\n}"),
        PMW_NS("src/Page.php", "App",
               "use App\\M\\User;\nuse App\\P\\Cat;\nuse App\\P\\Foo;\nuse App\\P\\Odd;\n"
               "use App\\P\\Bar;\nuse App\\P\\Animal;\nuse App\\R\\Ctl;\nclass Page extends Ctl {\n"
               "    public function found() {\n"
               "        /** @var User $u */\n        $u = User::find(1);\n"
               "        $u->nick();\n    }\n"
               "    public function kept(User $u) { $u = $this->repo->find(1); $u->nick(); }\n"
               "    public function either(User $u) {\n"
               "        $u = $u ?: $this->repo->find(1); $u->nick();\n    }\n"
               "    public function other(User $u, $b) {\n"
               "        $v = $b ? $this->repo->find(1) : $u; $v->nick();\n    }\n"
               "    public function matched(User $u, $b) {\n"
               "        $v = match ($b) { 1 => $this->repo->find(1), default => $u };\n"
               "        $v->nick();\n    }\n"
               "    public function noted() {\n"
               "        /** @var Cat $c */\n        $c = $this->pet;\n"
               "        $c->speak();\n    }\n"
               "    public function upper(Cat $c) { $c = $this->repo->get(1); $c->speak(); }\n"
               "    public function lower(Animal $c) { $c = $this->repo->cat(1); $c->speak(); }\n"
               "    public function swapped(Foo $x) { $x = $this->repo->bar(1); $x->run(); }\n"
               "    public function odd(Odd $x) { $x = $this->repo->bar(1); $x->run(); }\n"
               "    public function said() {\n"
               "        /** @var Foo $x */\n        $x = $this->repo->bar(1);\n"
               "        $x->run();\n    }\n"
               "    public function nameless() {\n"
               "        /** @var Cat */\n        $c = $this->pet;\n"
               "        $c->speak();\n    }\n"
               "    public function union() {\n"
               "        /** @var Foo|Odd $x */\n        $x = $this->repo->bar(1);\n"
               "        $x->run();\n    }\n"
               "    public function older() {\n"
               "        /** @var Foo $x */\n        $x = $this->some;\n"
               "        $x = $this->repo->bar(1);\n        $x->run();\n    }\n"
               "    public function beside(Foo $x) {\n"
               "        /** @var Foo $x2 */\n        $x = $this->repo->bar(1);\n"
               "        $x->run();\n    }\n"
               "    public function each() {\n"
               "        /** @var Cat $c */\n"
               "        foreach ($this->pets as $c) { $c->speak(); }\n    }\n"
               "    public function unset(?Animal $c = null) {\n"
               "        if (!$c) { $c = $this->repo->cat(1); }\n"
               "        $c->speak();\n    }\n"
               "    public function filled(?Animal $c = null) {\n"
               "        $c = $c ?: $this->repo->cat(1); $c->speak();\n    }\n"
               "    public function fresh() {\n"
               "        foreach ($this->pets as $c) { $c->speak(); }\n    }\n"
               "    public function bare(Cat $c) {\n"
               "        foreach ($this->pets as $c) { $c->speak(); }\n    }\n}"),
    };
    static const PmwExpect want[] = {
        {"Page.found", "User.nick", true, true},       {"Page.kept", "User.nick", true, true},
        {"Page.either", "User.nick", true, true},      {"Page.other", "User.nick", true, true},
        {"Page.matched", "User.nick", true, true},     {"Page.noted", "Cat.speak", true, true},
        {"Page.noted", "Animal.speak", false, false},  {"Page.upper", "Cat.speak", true, true},
        {"Page.lower", "Animal.speak", true, true},    {"Page.lower", "Cat.speak", false, false},
        {"Page.unset", "Animal.speak", true, true},    {"Page.unset", "Cat.speak", false, false},
        {"Page.filled", "Animal.speak", true, true},   {"Page.filled", "Cat.speak", false, false},
        {"Page.swapped", "Foo.run", true, true},       {"Page.swapped", "Bar.run", false, false},
        {"Page.odd", "Odd.run", true, true},           {"Page.odd", "Bar.run", false, false},
        {"Page.said", "Foo.run", true, true},          {"Page.said", "Bar.run", false, false},
        {"Page.nameless", "Animal.speak", true, true}, {"Page.union", "Foo.run", true, true},
        {"Page.union", "Bar.run", false, false},       {"Page.older", "Foo.run", true, true},
        {"Page.older", "Bar.run", false, false},       {"Page.beside", "Foo.run", true, true},
        {"Page.beside", "Bar.run", false, false},      {"Page.fresh", "Animal.speak", true, true},
        {"Page.each", "Animal.speak", false, true},    {"Page.each", "Cat.speak", false, true},
        {"Page.bare", "Animal.speak", false, true},    {"Page.bare", "Cat.speak", false, true},
    };
    ASSERT_EQ(pmw_check(f, 11, want, 32), 0);
    PASS();
}

/* Two project classes have the method, one of them below the receiver's type: the name
 * lookup of the sequential route finds its candidate. */
TEST(phpmw_library_type_with_two_candidates) {
    static const PmwFile f[] = {
        PMW_NS("app/User.php", "App\\M",
               "class User extends \\Illuminate\\Database\\Eloquent\\Model {\n"
               "    public function nick() {}\n}"),
        PMW_NS("app/Dog.php", "App\\D", "class Dog { public function nick() {} }"),
        PMW_NS("app/Page.php", "App",
               "use App\\M\\User;\n"
               "class Page { public function run() { User::find(1)->nick(); } }"),
    };
    PmwProj p;
    char strategy[64];
    ASSERT_TRUE(pmw_index(&p, f, 3, false));
    bool found = pmw_edge(&p, "Page.run", "User.nick", strategy, sizeof(strategy));
    pmw_close(&p);
    ASSERT_TRUE(found);
    PASS();
}

/* `X::m()` runs X's m: a class below X that declares m is not the target, whether X is
 * the project's or a library's. */
TEST(phpmw_static_call_names_its_class) {
    static const PmwFile f[] = {
        PMW_NS("src/M/User.php", "App\\M",
               "class User extends \\Illuminate\\Database\\Eloquent\\Model {}"),
        PMW_NS("src/M/Admin.php", "App\\M",
               "class Admin extends User { public static function promote() {} }"),
        PMW_NS("src/M/Tool.php", "App\\M",
               "class Tool extends \\Vendor\\Kit { public static function forge() {} }"),
        PMW_NS("src/Page.php", "App",
               "use App\\M\\User;\nuse App\\M\\Admin;\nuse Vendor\\Kit;\nclass Page {\n"
               "    public function up() { User::promote(); }\n"
               "    public function kit() { Kit::forge(); }\n"
               "    public function own() { Admin::promote(); }\n}"),
    };
    static const PmwExpect want[] = {
        {"Page.up", "Admin.promote", false, false},
        {"Page.kit", "Tool.forge", false, false},
        {"Page.own", "Admin.promote", true, true},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 3), 0);
    PASS();
}

/* One class beside `null` or `false`, in any case and order, is the property's type. */
TEST(phpmw_one_class_beside_null_or_false) {
    static const PmwFile f[] = {
        PMW_CONNS,
        PMW_NS("src/Web/Base.php", "App\\Web",
               "use App\\Db\\Conn;\nclass Base {\n    protected NULL|Conn $first;\n"
               "    protected Conn|false $maybe;\n    protected Conn|int $mixed;\n}"),
        PMW_NS("src/Web/Kid.php", "App\\Web",
               "class Kid extends Base {\n"
               "    public function first() { $this->first->ask(); }\n"
               "    public function maybe() { $this->maybe->ask(); }\n"
               "    public function mixed() { $this->mixed->ask(); }\n}"),
    };
    static const PmwExpect want[] = {
        {"Kid.first", "Conn.ask", true, true},
        {"Kid.maybe", "Conn.ask", true, true},
        {"Kid.mixed", "Conn.ask", false, true},
    };
    ASSERT_EQ(pmw_check(f, 4, want, 3), 0);
    PASS();
}

/* A property of one of many traits has its declared type, like one of few. */
TEST(phpmw_property_of_one_of_many_traits) {
    static const PmwFile f[] = {
        PMW_CONNS,
        {"src/Web/Parts.php",
         "<?php\nnamespace App\\Web;\nuse App\\Db\\Conn;\nuse App\\Db\\Mock;\n"
         "trait P0 { public function m0() {} }\ntrait P1 { public function m1() {} }\n"
         "trait P2 { public function m2() {} }\ntrait P3 { protected Mock $mock; }\n"
         "trait P4 {}\ntrait P5 { use P0; }\ntrait P6 {}\n"
         "trait P7 { protected Conn $conn; private Conn $own; }\n"},
        {"src/Web/Page.php", "<?php\nnamespace App\\Web;\n"
                             "class Page {\n    use P1, P2, P3, P4, P5, P6, P7, \\App\\Web\\P8;\n"
                             "    public function conn(): int { return $this->conn->ask(); }\n"
                             "    public function own(): int { return $this->own->ask(); }\n"
                             "    public function mock(): int { return $this->mock->ask(); }\n"
                             "    public function none(): int { return $this->gone->ask(); }\n}\n"},
        {"src/Web/P8.php", "<?php\nnamespace App\\Web;\ntrait P8 {}\n"},
    };
    static const PmwExpect want[] = {
        {"Page.conn", "Conn.ask", true, true},  {"Page.own", "Conn.ask", true, true},
        {"Page.mock", "Mock.ask", true, true},  {"Page.mock", "Conn.ask", false, true},
        {"Page.none", "Conn.ask", false, true}, {"Page.none", "Mock.ask", false, true},
    };
    ASSERT_EQ(pmw_check(f, 5, want, 6), 0);
    PASS();
}

SUITE(php_member_walk) {
    RUN_TEST(phpmw_extractor_records_kinds_traits_rules);
    RUN_TEST(phpmw_extractor_qualifies_trait_names);
    RUN_TEST(phpmw_relative_trait_name_through_the_pipeline);
    RUN_TEST(phpmw_trait_resolved_where_written);
    RUN_TEST(phpmw_trait_in_a_later_namespace);
    RUN_TEST(phpmw_requirement_beside_vendor_trait);
    RUN_TEST(phpmw_possible_answer_in_the_walks_order);
    RUN_TEST(phpmw_possible_trait_member_same_file);
    RUN_TEST(phpmw_requirement_in_another_file);
    RUN_TEST(phpmw_same_file_is_exact);
    RUN_TEST(phpmw_trait_chain_40k);
    RUN_TEST(phpmw_parent_method_beats_interface_declaration);
    RUN_TEST(phpmw_chain_past_the_old_cap);
    RUN_TEST(phpmw_vendor_parent_keeps_todays_answer);
    RUN_TEST(phpmw_vendor_trait_keeps_todays_answer);
    RUN_TEST(phpmw_insteadof_picks_the_named_trait);
    RUN_TEST(phpmw_trait_alias_answers);
    RUN_TEST(phpmw_cross_file_trait_member);
    RUN_TEST(phpmw_trait_abstract_method_is_a_requirement);
    RUN_TEST(phpmw_use_function_keeps_class_imports);
    RUN_TEST(phpmw_use_const_keeps_class_imports);
    RUN_TEST(phpmw_aliased_global_use_function_keeps_class_imports);
    RUN_TEST(phpmw_use_const_beside_project_constant);
    RUN_TEST(phpmw_function_call_never_names_a_method);
    RUN_TEST(phpmw_function_beside_a_class_or_variable_of_its_name);
    RUN_TEST(phpmw_engine_answer_stands_on_a_shared_qn);
    RUN_TEST(phpmw_call_form_follows_the_syntax);
    RUN_TEST(phpmw_undecided_use_keeps_the_other_class_imports);
    RUN_TEST(phpmw_parent_is_named_by_its_own_file);
    RUN_TEST(phpmw_vendor_parent_is_no_project_namesake);
    RUN_TEST(phpmw_inherited_property_types);
    RUN_TEST(phpmw_child_reads_a_parents_declarations_alike);
    RUN_TEST(phpmw_private_property_of_a_trait);
    RUN_TEST(phpmw_this_in_an_anonymous_class);
    RUN_TEST(phpmw_vendor_magic_is_no_project_method);
    RUN_TEST(phpmw_static_call_below_a_library_class);
    RUN_TEST(phpmw_unanswered_this_call_keeps_its_name_guess);
    RUN_TEST(phpmw_property_of_one_of_many_traits);
    RUN_TEST(phpmw_library_type_of_another_file_rules_nothing_out);
    RUN_TEST(phpmw_library_type_of_this_file_rules_names_out);
    RUN_TEST(phpmw_library_type_behind_nested_traits);
    RUN_TEST(phpmw_type_of_another_file_widens_no_variable);
    RUN_TEST(phpmw_library_type_with_two_candidates);
    RUN_TEST(phpmw_static_call_names_its_class);
    RUN_TEST(phpmw_one_class_beside_null_or_false);
}
