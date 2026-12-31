/*
 * test_kotlin_type_scope.c -- Kotlin cross-file calls through declared types,
 * on both routes and through an incremental edit.
 *
 * A call on the result of a function of another file (`Maker().make().f()`)
 * is typed by that function's declared return type. The extractor records it
 * (`fun make(): Thing`); the cross registrar reads it, first as the
 * declared-type step's identity of the name in the declaring file's scope
 * (type_scope.c), else as before. Every expected answer was decided by
 * kotlinc 2.2.20: the fixture compiled and ran, each method returns its own
 * name, and the run printed the method each call bound.
 */
#include "../src/foundation/compat.h"
#include "../src/foundation/compat_fs.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "test_routes.h"
#include "cbm.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_surface.h"
#include "foundation/arena.h"
#include "foundation/mem_core.h"
#include "lsp/kotlin_lsp.h"
#include "lsp/lsp_work.h"
#include "sqlite3.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Fixture (decided by kotlinc 2.2.20: compiled and run, each method
 * returns its own name; the run printed the bound method of every call) ── */

typedef struct {
    const char *path;
    const char *text;
} KtsFile;

static const KtsFile KTS_FILES[] = {
    /* 1: `import k21.b.Foo` in package k21.a, which declares its own Foo:
     * the explicit import wins (go: k21.b.Foo.f). Both Foos declare f, and
     * the call join keys on the Class.method tail (Foo.f names both), so no
     * engine answer survives the join here: the engine must never bind the
     * own package's Foo. 1b (g8) is the same import rule with tails apart. */
    {"src/main/kotlin/k21/b/Foo.kt",
     "package k21.b\n\nclass Foo {\n    fun f(): String = \"k21.b.Foo.f\"\n}\n"},
    {"src/main/kotlin/k21/a/Foo.kt",
     "package k21.a\n\nclass Foo {\n    fun f(): String = \"k21.a.Foo.f\"\n}\n"},
    {"src/main/kotlin/k21/a/Maker.kt",
     "package k21.a\n\nimport k21.b.Foo\n\nclass Maker {\n    fun make(): Foo = Foo()\n}\n"},
    /* 1b: a return type imported from another package while the own package
     * declares another class with a method of the call's name (g8:
     * k21.n.Zed.f, never k21.m.Own.f). */
    {"src/main/kotlin/k21/m/Own.kt",
     "package k21.m\n\nclass Own {\n    fun f(): String = \"k21.m.Own.f\"\n}\n"},
    {"src/main/kotlin/k21/m/Maker5.kt",
     "package k21.m\n\nimport k21.n.Zed\n\nclass Maker5 {\n    fun make(): Zed = Zed()\n}\n"},
    {"src/main/kotlin/k21/n/Zed.kt",
     "package k21.n\n\nclass Zed {\n    fun f(): String = \"k21.n.Zed.f\"\n}\n"},
    /* 2: a return type imported from another package (g2: k21.d.Widget.name). */
    {"src/main/kotlin/k21/d/Widget.kt",
     "package k21.d\n\nclass Widget {\n    fun name(): String = \"k21.d.Widget.name\"\n}\n"},
    {"src/main/kotlin/k21/e/Box.kt",
     "package k21.e\n\nimport k21.d.Widget\n\nclass Box {\n    fun get(): Widget = Widget()\n}\n"},
    /* 3: a star import names Pair over the default import kotlin.Pair (g3:
     * k21.f.Pair.tag). */
    {"src/main/kotlin/k21/f/Pair.kt",
     "package k21.f\n\nclass Pair {\n    fun tag(): String = \"k21.f.Pair.tag\"\n}\n"},
    {"src/main/kotlin/k21/g/PairUse.kt",
     "package k21.g\n\nimport k21.f.*\n\nclass PairUse {\n    fun p(): Pair = Pair()\n}\n"},
    /* 4: a type parameter named like a class of its package is no project
     * type (g4: k21.d.Widget.name, never k21.h.Item.name). */
    {"src/main/kotlin/k21/h/Holder.kt",
     "package k21.h\n\nclass Item {\n    fun name(): String = \"k21.h.Item.name\"\n}\n\n"
     "class Holder<Item>(private val v: Item) {\n    fun get(): Item = v\n}\n"},
    /* 5: a supertype imported from another package (g5: k21.i.Base.hello). */
    {"src/main/kotlin/k21/i/Base.kt",
     "package k21.i\n\nopen class Base {\n    fun hello(): String = \"k21.i.Base.hello\"\n}\n"},
    {"src/main/kotlin/k21/j/Sub.kt", "package k21.j\n\nimport k21.i.Base\n\nclass Sub : Base()\n"},
    /* 6: a return type of the declaring file's own package (g6:
     * k21.s.Thing.t), and 7: a function with no declared return type (g7:
     * kotlinc infers Thing; the extractor does not infer, so no engine edge
     * until an edit declares it). */
    {"src/main/kotlin/k21/s/Thing.kt",
     "package k21.s\n\nclass Thing {\n    fun t(): String = \"k21.s.Thing.t\"\n}\n"},
    {"src/main/kotlin/k21/s/Maker2.kt",
     "package k21.s\n\nclass Maker2 {\n    fun make(): Thing = Thing()\n}\n"},
    {"src/main/kotlin/k21/s/Maker3.kt", "package k21.s\n\nclass Maker3 {\n    fun make() = Thing()\n}\n"},
    {"src/main/kotlin/k21/c/Caller6.kt",
     "package k21.c\n\nimport k21.s.Maker2\nimport k21.s.Maker3\n\nclass Caller6 {\n"
     "    fun g6(): String = Maker2().make().t()\n"
     "    fun g7(): String = Maker3().make().t()\n}\n"},
    {"src/main/kotlin/k21/c/Caller.kt",
     "package k21.c\n\nimport k21.a.Maker\nimport k21.e.Box\nimport k21.g.PairUse\n"
     "import k21.h.Holder\nimport k21.j.Sub\nimport k21.m.Maker5\n\nclass Caller {\n"
     "    fun go(): String = Maker().make().f()\n"
     "    fun g2(): String = Box().get().name()\n"
     "    fun g3(): String = PairUse().p().tag()\n"
     "    fun g4(): String = Holder<k21.d.Widget>(k21.d.Widget()).get().name()\n"
     "    fun g5(): String = Sub().hello()\n"
     "    fun g8(): String = Maker5().make().f()\n}\n"},
    /* 9: `super.m(1)` where the superclass's superclass declares m(Int, Int)
     * and its interface m(Int): kotlinc binds the interface's (g9:
     * k21.p.Iface9.m), the one declarer that takes one argument. 10: one
     * declarer along the walk (g10: k21.p.Base10.only). */
    {"src/main/kotlin/k21/p/Base9.kt",
     "package k21.p\n\nopen class Base9 {\n"
     "    open fun m(a: Int, b: Int): String = \"k21.p.Base9.m\"\n}\n"},
    {"src/main/kotlin/k21/p/Iface9.kt",
     "package k21.p\n\ninterface Iface9 {\n    fun m(a: Int): String = \"k21.p.Iface9.m\"\n}\n"},
    {"src/main/kotlin/k21/p/Base10.kt",
     "package k21.p\n\nopen class Base10 {\n    open fun only(): String = \"k21.p.Base10.only\"\n}\n"},
    {"src/main/kotlin/k21/q/Mid9.kt",
     "package k21.q\n\nimport k21.p.Base10\nimport k21.p.Base9\nimport k21.p.Iface9\n\n"
     "open class Mid9 : Base9(), Iface9\n\nopen class Mid10 : Base10()\n"},
    {"src/main/kotlin/k21/r/Leaf9.kt",
     "package k21.r\n\nimport k21.q.Mid10\nimport k21.q.Mid9\n\nclass Leaf9 : Mid9() {\n"
     "    fun g9(): String = super.m(1)\n}\n\nclass Leaf10 : Mid10() {\n"
     "    fun g10(): String = super.only()\n}\n"},
    {"src/main/kotlin/k21/Main.kt",
     "package k21\n\nfun main() {\n    val c = k21.c.Caller()\n    println(\"go \" + c.go())\n"
     "    println(\"g2 \" + c.g2())\n    println(\"g3 \" + c.g3())\n"
     "    println(\"g4 \" + c.g4())\n    println(\"g5 \" + c.g5())\n    println(\"g8 \" + c.g8())\n"
     "    val c6 = k21.c.Caller6()\n    println(\"g6 \" + c6.g6())\n    println(\"g7 \" + c6.g7())\n"
     "    println(\"g9 \" + k21.r.Leaf9().g9())\n    println(\"g10 \" + k21.r.Leaf10().g10())\n}\n"},
    /* 11: a class's own name written inside it, beside its secondary
     * constructor of that name (kotlinc 2.2.20: useCfg prints
     * sn.Cfg.cfgName). */
    {"src/main/kotlin/sn/Cfg.kt",
     "package sn\n\nclass Cfg(val n: Int) {\n    constructor(s: String) : this(s.length)\n\n"
     "    fun copyCfg(): Cfg = Cfg(n)\n\n    fun cfgName(): String = \"sn.Cfg.cfgName\"\n}\n"},
    {"src/main/kotlin/sn/u/Use.kt",
     "package sn.u\n\nimport sn.Cfg\n\nfun useCfg(c: Cfg): String = c.copyCfg().cfgName()\n"},
    /* 12: classes written fully qualified, no import: a supertype (package
     * q12.s), a constructor call and an object (package q12.u, where no
     * definition's type reaches q12.a). Each calling package declares twins
     * whose methods return another class, so a twin's pick shows on the next
     * call; partners: the same three imported, in a package without twins
     * (kotlinc 2.2.20: all six print q12.a.Lid12.lid12). The supertype has a
     * package of its own because in one package with the other two its
     * identity (q12.a.Base12) shows q12.a to every file of that package, and
     * the constructor call and the object passed with the fully qualified
     * names left out of the view. */
    {"src/main/kotlin/q12/a/Types12.kt",
     "package q12.a\n\nclass Lid12 {\n    fun lid12(): String = \"q12.a.Lid12.lid12\"\n}\n\n"
     "class Crate12 {\n    fun open12(): Lid12 = Lid12()\n}\n\n"
     "open class Base12 {\n    fun base12(): Lid12 = Lid12()\n}\n\n"
     "object Reg12 {\n    fun reg12(): Lid12 = Lid12()\n}\n"},
    {"src/main/kotlin/q12/s/Twins12s.kt",
     "package q12.s\n\nclass Cap12s {\n    fun cap12s(): String = \"q12.s.Cap12s.cap12s\"\n}\n\n"
     "open class Base12 {\n    fun base12(): Cap12s = Cap12s()\n}\n"},
    {"src/main/kotlin/q12/s/Sub12.kt", "package q12.s\n\nclass Sub12 : q12.a.Base12()\n"},
    {"src/main/kotlin/q12/s/Use12s.kt",
     "package q12.s\n\nfun superUse12(): String = Sub12().base12().lid12()\n"},
    {"src/main/kotlin/q12/u/Twins12.kt",
     "package q12.u\n\nclass Cap12 {\n    fun cap12(): String = \"q12.u.Cap12.cap12\"\n}\n\n"
     "class Crate12 {\n    fun open12(): Cap12 = Cap12()\n}\n\n"
     "object Reg12 {\n    fun reg12(): Cap12 = Cap12()\n}\n"},
    {"src/main/kotlin/q12/u/Use12.kt",
     "package q12.u\n\nfun ctorUse12(): String = q12.a.Crate12().open12().lid12()\n\n"
     "fun objUse12(): String = q12.a.Reg12.reg12().lid12()\n"},
    /* 13: an explicit import beside a class of that name in the own package
     * (kotlinc 2.2.20: useImp13 prints o13.a.Lid13.lid13, useLib13 0 from
     * java.util.zip.CRC32, useOwn13 -1 from the own CRC32, usePlain13
     * o13.a.Lid13.lid13): the import wins, a project type's and a library
     * type's alike; partners: the own class where nothing imports the name,
     * and the imported class in a package without a twin. */
    {"src/main/kotlin/o13/a/Types13.kt",
     "package o13.a\n\nclass Lid13 {\n    fun lid13(): String = \"o13.a.Lid13.lid13\"\n}\n\n"
     "class Box13 {\n    fun open13(): Lid13 = Lid13()\n}\n"},
    {"src/main/kotlin/o13/u/Twins13.kt",
     "package o13.u\n\nclass Cap13 {\n    fun cap13(): String = \"o13.u.Cap13.cap13\"\n}\n\n"
     "class Box13 {\n    fun open13(): Cap13 = Cap13()\n}\n\n"
     "class CRC32 {\n    fun getValue(): Long = -1\n}\n"},
    {"src/main/kotlin/o13/u/Use13.kt",
     "package o13.u\n\nimport java.util.zip.CRC32\nimport o13.a.Box13\n\n"
     "fun useImp13(): String = Box13().open13().lid13()\n\n"
     "fun useLib13(): Long = CRC32().getValue()\n"},
    {"src/main/kotlin/o13/u/Own13.kt", "package o13.u\n\nfun useOwn13(): Long = CRC32().getValue()\n"},
    {"src/main/kotlin/o13/p/Plain13.kt",
     "package o13.p\n\nimport o13.a.Box13\n\nfun usePlain13(): String = Box13().open13().lid13()\n"},
    /* The incremental fully qualified edit's file: before the edit it names
     * nothing of q12.a (kotlinc 2.2.20 on the edited text: fqUse12w prints
     * q12.a.Lid12.lid12). */
    {"src/main/kotlin/q12/w/Use12w.kt", "package q12.w\n\nfun fqUse12w(): String = \"none\"\n"},
    {"src/main/kotlin/q12/p/Plain12.kt",
     "package q12.p\n\nimport q12.a.Base12\nimport q12.a.Crate12\nimport q12.a.Reg12\n\n"
     "class SubP12 : Base12()\n\n"
     "fun superPlain12(): String = SubP12().base12().lid12()\n\n"
     "fun ctorPlain12(): String = Crate12().open12().lid12()\n\n"
     "fun objPlain12(): String = Reg12.reg12().lid12()\n"},
    /* 14: a comparison with the null literal is a null check (kotlinc 2.2.20
     * javap: againstNull14 `ifnull`, againstNullLeft14 `ifnonnull`, no equals
     * call); the partner between two values calls Intrinsics.areEqual, which
     * calls equals. */
    {"src/main/kotlin/n14/Types14.kt",
     "package n14\n\nclass N14 {\n    override fun equals(other: Any?): Boolean = true\n\n"
     "    override fun hashCode(): Int = 0\n}\n\nfun find14(): N14? = N14()\n"},
    {"src/main/kotlin/n14/u/Use14.kt",
     "package n14.u\n\nimport n14.N14\nimport n14.find14\n\n"
     "fun againstNull14(): Boolean = find14() != null\n\n"
     "fun againstNullLeft14(): Boolean = null == find14()\n\n"
     "fun againstValue14(a: N14, b: N14): Boolean = a != b\n"},
    /* Part 2: a top-level function or property of the own module named
     * like a type does not hide the type in a type position; each row's
     * program compiled with kotlinc 2.2.20, which binds what the rows assert.
     * Answered: the class of the own package (p2a), an explicitly imported
     * class (p2d), one beside a property (p2f), a package split whose head the
     * function names (p2q), and the same beside a star import of a package
     * that holds no type of the head's name (p2v). In the value position
     * `Thing(1)` the function binds. No identity: a star import beside the
     * own function (p2e, where kotlinc binds the star import's class; p2h,
     * where it binds the own package's class, which shares its QN with a
     * function of its file and is not seen); the own file's class written
     * after its function, heading a package split (p2g: kotlinc binds the
     * class's nested type, and the registry keeps the function's label); a
     * dotted name whose head is a class an open package holds, while a
     * project package of the head's name holds the rest: kotlinc binds the
     * class's nested type, so the package split does not answer, with the
     * class in a star import's package, in Java (p2s, beside an own
     * `fun p2sx`) or in Kotlin (p2k, beside an own `fun p2kx`, and its sibling
     * p2k.s without the function), or in another file of the own package
     * (p2o). The own file's class before its function (p2n) and an own
     * typealias (p2t)
     * beside a star import are the own module's answers; p2b is a star import
     * alone (the incremental row adds the own function). Each twin's methods
     * are named apart. */
    {"src/main/kotlin/p2a/Thing.kt",
     "package p2a\n\nclass Thing {\n    fun f2a(): String = \"p2a.Thing.f2a\"\n}\n"},
    {"src/main/kotlin/p2a/Make.kt",
     "package p2a\n\nfun Thing(n: Int): Thing = Thing()\n\nfun make2a(): Thing = Thing(1)\n\n"
     "fun same2a(): String = make2a().f2a()\n"},
    {"src/main/kotlin/p2a/c/Call.kt",
     "package p2a.c\n\nimport p2a.make2a\n\nfun cross2a(): String = make2a().f2a()\n"},
    {"src/main/kotlin/p2d/r/Thing.kt",
     "package p2d.r\n\nclass Thing {\n    fun f2d(): String = \"p2d.r.Thing.f2d\"\n}\n"},
    {"src/main/kotlin/p2d/u/Make.kt",
     "package p2d.u\n\nimport p2d.r.Thing\n\nfun Thing(n: Int): Thing = Thing()\n\n"
     "fun make2d(): Thing = Thing(1)\n\nfun same2d(): String = make2d().f2d()\n"},
    {"src/main/kotlin/p2d/c/Call.kt",
     "package p2d.c\n\nimport p2d.u.make2d\n\nfun cross2d(): String = make2d().f2d()\n"},
    {"src/main/kotlin/p2e/r/Thing.kt",
     "package p2e.r\n\nclass Thing {\n    fun f2e(): String = \"p2e.r.Thing.f2e\"\n}\n"},
    {"src/main/kotlin/p2e/u/Make.kt",
     "package p2e.u\n\nimport p2e.r.*\n\nfun Thing(n: Int): Thing = Thing()\n\n"
     "fun make2e(): Thing = Thing(1)\n\nfun same2e(): String = make2e().f2e()\n"},
    {"src/main/kotlin/p2e/c/Call.kt",
     "package p2e.c\n\nimport p2e.u.make2e\n\nfun cross2e(): String = make2e().f2e()\n"},
    {"src/main/kotlin/p2f/r/Thing.kt",
     "package p2f.r\n\nclass Thing {\n    fun f2f(): String = \"p2f.r.Thing.f2f\"\n}\n"},
    {"src/main/kotlin/p2f/u/Make.kt",
     "package p2f.u\n\nimport p2f.r.Thing\n\nval Thing: Int = 1\n\n"
     "fun make2f(): Thing = p2f.r.Thing()\n\nfun same2f(): String = make2f().f2f()\n"},
    {"src/main/kotlin/p2f/c/Call.kt",
     "package p2f.c\n\nimport p2f.u.make2f\n\nfun cross2f(): String = make2f().f2f()\n"},
    {"src/main/kotlin/p2q/r/Thing.kt",
     "package p2q.r\n\nclass Thing {\n    fun f2q(): String = \"p2q.r.Thing.f2q\"\n}\n"},
    {"src/main/kotlin/p2q/u/Make.kt",
     "package p2q.u\n\nfun p2q(): Int = 0\n\nfun make2q(): p2q.r.Thing = p2q.r.Thing()\n\n"
     "fun same2q(): String = make2q().f2q()\n"},
    {"src/main/kotlin/p2q/c/Call.kt",
     "package p2q.c\n\nimport p2q.u.make2q\n\nfun cross2q(): String = make2q().f2q()\n"},
    {"src/main/kotlin/p2v/r/Thing.kt",
     "package p2v.r\n\nclass Thing {\n    fun f2v(): String = \"p2v.r.Thing.f2v\"\n}\n"},
    {"src/main/kotlin/p2v/o/Other.kt",
     "package p2v.o\n\nclass Other {\n    fun g2v(): String = \"p2v.o.Other.g2v\"\n}\n"},
    {"src/main/kotlin/p2v/u/Make.kt",
     "package p2v.u\n\nimport p2v.o.*\n\nfun p2v(): Int = 0\n\nfun make2v(): p2v.r.Thing = p2v.r.Thing()\n\n"
     "fun other2v(): Other = Other()\n"},
    {"src/main/kotlin/p2v/c/Call.kt",
     "package p2v.c\n\nimport p2v.u.make2v\n\nfun cross2v(): String = make2v().f2v()\n"},
    {"src/main/kotlin/p2h/r/Thing.kt",
     "package p2h.r\n\nclass Thing {\n    fun g2h(): String = \"p2h.r.Thing.g2h\"\n}\n"},
    {"src/main/kotlin/p2h/u/Thing.kt",
     "package p2h.u\n\nclass Thing {\n    fun f2h(): String = \"p2h.u.Thing.f2h\"\n}\n\n"
     "fun Thing(s: String): Thing = Thing()\n"},
    {"src/main/kotlin/p2h/u/Make.kt",
     "package p2h.u\n\nimport p2h.r.*\n\nfun Thing(n: Int): Thing = Thing()\n\n"
     "fun make2h(): Thing = Thing(1)\n"},
    {"src/main/kotlin/p2h/c/Call.kt",
     "package p2h.c\n\nimport p2h.u.make2h\n\nfun cross2h(): String = make2h().f2h()\n"},
    {"src/main/kotlin/p2ga/b/Thing.kt",
     "package p2ga.b\n\nclass Thing {\n    fun g2g(): String = \"p2ga.b.Thing.g2g\"\n}\n"},
    {"src/main/kotlin/p2g/u/Make.kt",
     "package p2g.u\n\nfun p2ga(n: Int): p2ga = p2ga()\n\nclass p2ga {\n    class b {\n"
     "        class Thing {\n            fun f2g(): String = \"p2g.u.p2ga.b.Thing.f2g\"\n        }\n"
     "    }\n}\n\nfun make2g(): p2ga.b.Thing = p2ga.b.Thing()\n"},
    {"src/main/kotlin/p2g/c/Call.kt",
     "package p2g.c\n\nimport p2g.u.make2g\n\nfun cross2g(): String = make2g().f2g()\n"},
    {"src/main/kotlin/p2n/r/Thing.kt",
     "package p2n.r\n\nclass Thing {\n    fun g2n(): String = \"p2n.r.Thing.g2n\"\n}\n"},
    {"src/main/kotlin/p2n/u/Make.kt",
     "package p2n.u\n\nimport p2n.r.*\n\n"
     "class Thing {\n    fun f2n(): String = \"p2n.u.Thing.f2n\"\n}\n\n"
     "fun Thing(n: Int): Thing = Thing()\n\nfun make2n(): Thing = Thing(1)\n"},
    {"src/main/kotlin/p2n/c/Call.kt",
     "package p2n.c\n\nimport p2n.u.make2n\n\nfun cross2n(): String = make2n().f2n()\n"},
    {"src/main/kotlin/p2t/r/Thing.kt",
     "package p2t.r\n\nclass Thing {\n    fun g2t(): String = \"p2t.r.Thing.g2t\"\n}\n"},
    {"src/main/kotlin/p2t/u/Make.kt",
     "package p2t.u\n\nimport p2t.r.*\n\n"
     "class Other {\n    fun f2t(): String = \"p2t.u.Other.f2t\"\n}\n\n"
     "typealias Thing = Other\n\nfun make2t(): Thing = Other()\n"},
    {"src/main/kotlin/p2b/r/Thing.kt",
     "package p2b.r\n\nclass Thing {\n    fun f2b(): String = \"p2b.r.Thing.f2b\"\n}\n"},
    {"src/main/kotlin/p2b/u/Make.kt",
     "package p2b.u\n\nimport p2b.r.*\n\nfun make2b(): Thing = Thing()\n"},
    {"src/main/java/p2s/r/p2sx.java",
     "package p2s.r;\n\npublic class p2sx {\n    public static class Y {\n"
     "        public String f2s() { return \"p2s.r.p2sx.Y.f2s\"; }\n    }\n}\n"},
    {"src/main/kotlin/p2sx/Y.kt",
     "package p2sx\n\nclass Y {\n    fun g2s(): String = \"p2sx.Y.g2s\"\n}\n"},
    {"src/main/kotlin/p2s/u/Make.kt",
     "package p2s.u\n\nimport p2s.r.*\n\nfun p2sx(): Int = 0\n\nfun make2s(): p2sx.Y = p2sx.Y()\n"},
    {"src/main/kotlin/p2k/r/Holder.kt",
     "package p2k.r\n\nclass p2kx {\n    class Y {\n"
     "        fun f2k(): String = \"p2k.r.p2kx.Y.f2k\"\n    }\n}\n"},
    {"src/main/kotlin/p2kx/Y.kt",
     "package p2kx\n\nclass Y {\n    fun g2k(): String = \"p2kx.Y.g2k\"\n}\n"},
    {"src/main/kotlin/p2k/u/Make.kt",
     "package p2k.u\n\nimport p2k.r.*\n\nfun p2kx(): Int = 0\n\nfun make2k(): p2kx.Y = p2kx.Y()\n"},
    {"src/main/kotlin/p2k/s/Sib.kt",
     "package p2k.s\n\nimport p2k.r.*\n\nfun sib2k(): p2kx.Y = p2kx.Y()\n"},
    {"src/main/kotlin/p2o/u/Holder.kt",
     "package p2o.u\n\nclass p2ox {\n    class Y {\n"
     "        fun f2o(): String = \"p2o.u.p2ox.Y.f2o\"\n    }\n}\n"},
    {"src/main/kotlin/p2ox/Y.kt",
     "package p2ox\n\nclass Y {\n    fun g2o(): String = \"p2ox.Y.g2o\"\n}\n"},
    {"src/main/kotlin/p2o/u/Make.kt", "package p2o.u\n\nfun make2o(): p2ox.Y = p2ox.Y()\n"},
};

typedef struct {
    char tmp[256];
    char db_path[512];
    sqlite3 *db;
} KtsIndex;

/* Index the fixture plus `filler` small files (60: past the parallel driver's
 * threshold, the parallel route; 0: the sequential route). */
static int kts_index(KtsIndex *ix, int filler) {
    memset(ix, 0, sizeof(*ix));
    snprintf(ix->tmp, sizeof(ix->tmp), "%s/cbm_ktsf_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(ix->tmp)) {
        return -1;
    }
    for (size_t i = 0; i < sizeof(KTS_FILES) / sizeof(KTS_FILES[0]); i++) {
        th_write_file(TH_PATH(ix->tmp, KTS_FILES[i].path), KTS_FILES[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[256];
        snprintf(rel, sizeof(rel), "src/main/kotlin/fill/Fill%d.kt", i);
        snprintf(body, sizeof(body),
                 "package fill\n\nclass Fill%d {\n    fun value%d(): Int = %d\n}\n", i, i, i);
        th_write_file(TH_PATH(ix->tmp, rel), body);
    }
    snprintf(ix->db_path, sizeof(ix->db_path), "%s/kts.db", ix->tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(ix->tmp, ix->db_path, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    int rc = test_route_run(p, filler == 0 ? TEST_ROUTE_SEQUENTIAL : TEST_ROUTE_PARALLEL);
    cbm_pipeline_free(p);
    if (rc != 0 || sqlite3_open_v2(ix->db_path, &ix->db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        return -1;
    }
    return 0;
}

static void kts_close(KtsIndex *ix) {
    if (ix->db) {
        sqlite3_close(ix->db);
    }
    th_rmtree(ix->tmp);
}

/* The CALLS edges from `caller` whose callee text ends in `leaf`, as
 * "<qn below the source root>|<strategy>" lines; their count. */
static int kts_targets(KtsIndex *ix, const char *caller, const char *leaf, char *out,
                       size_t out_len) {
    out[0] = '\0';
    const char *sql = "SELECT t.qualified_name, json_extract(e.properties,'$.strategy'), "
                      "json_extract(e.properties,'$.callee') FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = 'CALLS' AND s.name = ?1";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return -1;
    }
    sqlite3_bind_text(st, 1, caller, -1, SQLITE_STATIC);
    int n = 0;
    size_t llen = strlen(leaf);
    while (sqlite3_step(st) == SQLITE_ROW) {
        const char *qn = (const char *)sqlite3_column_text(st, 0);
        const char *strategy = (const char *)sqlite3_column_text(st, 1);
        const char *callee = (const char *)sqlite3_column_text(st, 2);
        if (!qn || !callee) {
            continue;
        }
        size_t clen = strlen(callee);
        bool leaf_match = (clen == llen && strcmp(callee, leaf) == 0) ||
                          (clen > llen && callee[clen - llen - 1] == '.' &&
                           strcmp(callee + clen - llen, leaf) == 0);
        if (!leaf_match) {
            continue;
        }
        const char *root = strstr(qn, ".kotlin.");
        const char *shown = root ? root + strlen(".kotlin.") : qn;
        size_t used = strlen(out);
        snprintf(out + used, out_len - used, "%s|%s\n", shown, strategy ? strategy : "");
        n++;
    }
    sqlite3_finalize(st);
    return n;
}

/* Exactly one CALLS edge for (caller, leaf): to `want`, drawn by the engine. */
static int kts_expect_engine(KtsIndex *ix, const char *caller, const char *leaf, const char *want) {
    char got[4096];
    int n = kts_targets(ix, caller, leaf, got, sizeof(got));
    char line[1024];
    snprintf(line, sizeof(line), "%s|lsp_", want);
    if (n == 1 && strncmp(got, line, strlen(line)) == 0) {
        return 1;
    }
    printf("\n  %s -> %s: want one engine edge to %s, have %d:\n%s", caller, leaf, want, n, got);
    return 0;
}

/* No CALLS edge for (caller, leaf) reaches a node whose QN contains `bad`. */
static int kts_expect_none_to(KtsIndex *ix, const char *caller, const char *leaf,
                              const char *bad) {
    char got[4096];
    (void)kts_targets(ix, caller, leaf, got, sizeof(got));
    if (!strstr(got, bad)) {
        return 1;
    }
    printf("\n  %s -> %s: an edge reaches %s:\n%s", caller, leaf, bad, got);
    return 0;
}

typedef int (*KtsCheck)(KtsIndex *ix);

static int kts_run(int filler, KtsCheck check) {
    KtsIndex ix;
    if (kts_index(&ix, filler) != 0) {
        printf("\n  indexing the fixture failed\n");
        kts_close(&ix);
        return 0;
    }
    int ok = check(&ix);
    kts_close(&ix);
    return ok;
}

/* An engine (lsp_*) CALLS edge for (caller, leaf) reaching a node whose QN
 * contains `bad`: none allowed (a name-chain edge may: it is no engine
 * answer). */
static int kts_expect_no_engine_to(KtsIndex *ix, const char *caller, const char *leaf,
                                   const char *bad) {
    char got[4096];
    (void)kts_targets(ix, caller, leaf, got, sizeof(got));
    for (const char *line = got; *line;) {
        const char *nl = strchr(line, '\n');
        size_t len = nl ? (size_t)(nl - line) : strlen(line);
        char one[1024];
        snprintf(one, sizeof(one), "%.*s", (int)len, line);
        if (strstr(one, bad) && strstr(one, "|lsp_")) {
            printf("\n  %s -> %s: an engine edge reaches %s:\n%s", caller, leaf, bad, got);
            return 0;
        }
        line = nl ? nl + 1 : line + len;
    }
    return 1;
}

/* 1: no engine edge for go at all: both Foos' f have the tail Foo.f, so the
 * call join keeps no engine answer there, and which Foo the engine chose is
 * not seen here. 1b: the explicit import wins where the join can tell the
 * targets apart, which is where the import rule is tested. */
static int kts_check_explicit_import(KtsIndex *ix) {
    int ok = kts_expect_no_engine_to(ix, "go", "f", "");
    ok &= kts_expect_engine(ix, "g8", "f", "k21.n.Zed.Zed.f");
    ok &= kts_expect_none_to(ix, "g8", "f", "k21.m.Own");
    return ok;
}

/* 2: an imported return type. */
static int kts_check_imported_return(KtsIndex *ix) {
    return kts_expect_engine(ix, "g2", "name", "k21.d.Widget.Widget.name");
}

/* 3: a star import over the default import. */
static int kts_check_star_import(KtsIndex *ix) {
    return kts_expect_engine(ix, "g3", "tag", "k21.f.Pair.Pair.tag");
}

/* 4: a type parameter is no project type; partner: shape 2 binds the same
 * Item.name through its import. */
static int kts_check_type_param(KtsIndex *ix) {
    int ok = kts_expect_no_engine_to(ix, "g4", "name", "k21.h.Item");
    ok &= kts_expect_engine(ix, "g2", "name", "k21.d.Widget.Widget.name");
    return ok;
}

/* 5: an imported supertype's inherited method. */
static int kts_check_imported_supertype(KtsIndex *ix) {
    return kts_expect_engine(ix, "g5", "hello", "k21.i.Base.Base.hello");
}

/* 9: two declarers along the super walk: no engine edge to either; 10: one
 * declarer: the engine binds it. */
static int kts_check_super_overload(KtsIndex *ix) {
    /* g9: of the two declarers only Iface9's m(Int) can take one argument
     * (Base9's needs two), so the count binds it, as kotlinc does. */
    int ok = kts_expect_no_engine_to(ix, "g9", "m", "k21.p.Base9");
    ok &= kts_expect_engine(ix, "g9", "m", "k21.p.Iface9.Iface9.m");
    ok &= kts_expect_engine(ix, "g10", "only", "k21.p.Base10.Base10.only");
    return ok;
}

/* 11: types are a namespace of their own: Cfg written inside Cfg names the
 * class, not its secondary constructor, so copyCfg() returns Cfg and the next
 * call binds its method. */
static int kts_check_own_name(KtsIndex *ix) {
    return kts_expect_engine(ix, "useCfg", "cfgName", "sn.Cfg.Cfg.cfgName");
}

/* 13: an explicit import wins over the own package: Box13 is o13.a's, so the
 * next call binds o13.a.Lid13.lid13; CRC32 is java.util.zip's, so no engine
 * edge reaches the own CRC32. Partners: the own CRC32 where nothing imports
 * the name; the imported Box13 in a package without a twin. */
static int kts_check_import_first(KtsIndex *ix) {
    int ok = kts_expect_engine(ix, "useImp13", "lid13", "o13.a.Types13.Lid13.lid13");
    ok &= kts_expect_no_engine_to(ix, "useLib13", "getValue", "o13.u.Twins13.CRC32");
    ok &= kts_expect_engine(ix, "useOwn13", "getValue", "o13.u.Twins13.CRC32.getValue");
    ok &= kts_expect_engine(ix, "usePlain13", "lid13", "o13.a.Types13.Lid13.lid13");
    return ok;
}

/* 12: a fully qualified name needs no import: the supertype `q12.a.Base12`
 * (its text, and its identity, which shows q12.a to q12.s), the constructor
 * call `q12.a.Crate12()` and the object `q12.a.Reg12` (q12.a visible to the
 * calling file because it names it) reach q12.a's classes, never the calling
 * package's twins, so each next call binds q12.a.Lid12.lid12; the partners
 * bind the same through imports. */
static int kts_check_qualified(KtsIndex *ix) {
    static const char *const callers[] = {"superUse12",   "ctorUse12",   "objUse12",
                                           "superPlain12", "ctorPlain12", "objPlain12"};
    int ok = 1;
    for (size_t i = 0; i < sizeof(callers) / sizeof(callers[0]); i++) {
        ok &= kts_expect_engine(ix, callers[i], "lid12", "q12.a.Types12.Lid12.lid12");
    }
    return ok;
}

/* 14: no edge to N14.equals from a comparison with null, on either side;
 * the partner between two N14 values binds it. */
static int kts_check_null_compare(KtsIndex *ix) {
    int ok = kts_expect_none_to(ix, "againstNull14", "equals", "N14.equals");
    ok &= kts_expect_none_to(ix, "againstNullLeft14", "equals", "N14.equals");
    ok &= kts_expect_engine(ix, "againstValue14", "equals", "n14.Types14.N14.equals");
    return ok;
}

/* 6: a declared return type of the declaring file's own package. */
static int kts_check_own_package_return(KtsIndex *ix) {
    return kts_expect_engine(ix, "g6", "t", "k21.s.Thing.Thing.t");
}

/* 7: no declared return type: the extractor infers nothing, so the engine
 * types nothing (kotlinc binds Thing.t by inference); partner: shape 6. */
static int kts_check_undeclared_return(KtsIndex *ix) {
    char got[4096];
    (void)kts_targets(ix, "g7", "t", got, sizeof(got));
    int ok = strstr(got, "|lsp_") == NULL;
    if (!ok) {
        printf("\n  g7 -> t: want no engine edge:\n%s", got);
    }
    ok &= kts_check_own_package_return(ix);
    return ok;
}

/* ── Incremental: a declared return type added, changed or removed ───── */

static bool kts_pipeline(const char *repo, const char *db, cbm_incremental_route_t *route) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return false;
    }
    bool ok = cbm_pipeline_set_project_name(p, "ktsinc");
    cbm_pipeline_set_persistence(p, false);
    ok = ok && cbm_pipeline_run(p) == 0;
    if (route) {
        *route = cbm_pipeline_incremental_test_last_route();
    }
    cbm_pipeline_free(p);
    return ok;
}

/* The engine edges of the fixture's callers, one line each, sorted. */
static char *kts_engine_edges(sqlite3 *db) {
    const char *sql = "SELECT group_concat(x, char(10)) FROM (SELECT s.name || '|' || "
                      "coalesce(json_extract(e.properties,'$.callee'),'') || '|' || t.qualified_name "
                      "|| '|' || json_extract(e.properties,'$.strategy') AS x FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = 'CALLS' AND json_extract(e.properties,'$.strategy') LIKE "
                      "'lsp%' ORDER BY x)";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, sql, -1, &st, NULL) != SQLITE_OK) {
        return NULL;
    }
    char *out = NULL;
    if (sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
        out = strdup((const char *)sqlite3_column_text(st, 0));
    }
    sqlite3_finalize(st);
    return out ? out : strdup("");
}

/* The fixture indexed, `old` replaced by `new_text` in `rel`, the edited tree
 * indexed again on the same store and fresh into another: the incremental
 * graph's engine edges equal the fresh one's, and `check` holds on it. The
 * route of the incremental run goes to *route_out when one is given. */
static int kts_incremental_edit_route(const char *rel, const char *old, const char *new_text,
                                      KtsCheck check, cbm_incremental_route_t *route_out) {
    KtsIndex inc;
    memset(&inc, 0, sizeof(inc));
    snprintf(inc.tmp, sizeof(inc.tmp), "%s/cbm_ktsi_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(inc.tmp)) {
        return 0;
    }
    char repo[512];
    char inc_db[600];
    char full_db[600];
    snprintf(repo, sizeof(repo), "%s/repo", inc.tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", inc.tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", inc.tmp);
    for (size_t i = 0; i < sizeof(KTS_FILES) / sizeof(KTS_FILES[0]); i++) {
        th_write_file(TH_PATH(repo, KTS_FILES[i].path), KTS_FILES[i].text);
    }
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = kts_pipeline(repo, inc_db, NULL);
    const char *text = NULL;
    for (size_t i = 0; i < sizeof(KTS_FILES) / sizeof(KTS_FILES[0]); i++) {
        if (strcmp(KTS_FILES[i].path, rel) == 0) {
            text = KTS_FILES[i].text;
        }
    }
    const char *at = text ? strstr(text, old) : NULL;
    ok = ok && at;
    if (at) {
        char edited[4096];
        snprintf(edited, sizeof(edited), "%.*s%s%s", (int)(at - text), text, new_text,
                 at + strlen(old));
        th_write_file(TH_PATH(repo, rel), edited);
    }
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && kts_pipeline(repo, inc_db, &route) && kts_pipeline(repo, full_db, NULL);
    sqlite3 *full = NULL;
    ok = ok && sqlite3_open_v2(inc_db, &inc.db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
         sqlite3_open_v2(full_db, &full, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK;
    char *a = ok ? kts_engine_edges(inc.db) : NULL;
    char *b = ok ? kts_engine_edges(full) : NULL;
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  %s edited (route %d): incremental:\n%s\n  full:\n%s\n", rel, (int)route,
               a ? a : "(none)", b ? b : "(none)");
    }
    int good = ok && same && check(&inc);
    free(a);
    free(b);
    if (full) {
        sqlite3_close(full);
    }
    kts_close(&inc);
    if (route_out) {
        *route_out = route;
    }
    return good;
}

/* After `fun make(): Thing` became `fun make(): Other` (Other declared in the
 * same file): g6 binds Other.t (kotlinc: k21.s.Other.t). */
static int kts_check_changed_return(KtsIndex *ix) {
    return kts_expect_engine(ix, "g6", "t", "k21.s.Maker2.Other.t");
}

/* After the declared type was removed (`fun make() = Thing()`): no engine
 * edge for g6 any more. */
static int kts_check_removed_return(KtsIndex *ix) {
    char got[4096];
    (void)kts_targets(ix, "g6", "t", got, sizeof(got));
    if (strstr(got, "|lsp_")) {
        printf("\n  g6 -> t: want no engine edge after the removal:\n%s", got);
        return 0;
    }
    return 1;
}

/* After `fun make(): Thing` was declared on Maker3: g7 binds Thing.t. */
static int kts_check_added_return(KtsIndex *ix) {
    return kts_expect_engine(ix, "g7", "t", "k21.s.Thing.Thing.t");
}

TEST(kotlin_type_scope_incremental_return_added) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ASSERT_TRUE(kts_incremental_edit_route("src/main/kotlin/k21/s/Maker3.kt",
                                           "fun make() = Thing()", "fun make(): Thing = Thing()",
                                           kts_check_added_return, &route));
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    PASS();
}

/* The edit declares class Other, a new name: the closure repair declines it
 * (added definition names) and the run rebuilds the project, so this test
 * holds the full rebuild's answer, not the closure repair's. */
TEST(kotlin_type_scope_incremental_return_changed) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ASSERT_TRUE(kts_incremental_edit_route(
        "src/main/kotlin/k21/s/Maker2.kt", "    fun make(): Thing = Thing()\n}\n",
        "    fun make(): Other = Other()\n}\n\nclass Other {\n    fun t(): String = "
        "\"k21.s.Other.t\"\n}\n",
        kts_check_changed_return, &route));
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    PASS();
}

TEST(kotlin_type_scope_incremental_return_removed) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ASSERT_TRUE(kts_incremental_edit_route("src/main/kotlin/k21/s/Maker2.kt",
                                           "fun make(): Thing = Thing()", "fun make() = Thing()",
                                           kts_check_removed_return, &route));
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    PASS();
}

/* One statement on a writable connection; true when it changed exactly one row. */
static bool kts_exec_one(const char *db_path, const char *sql) {
    sqlite3 *db = NULL;
    bool ok = sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READWRITE, NULL) == SQLITE_OK &&
              sqlite3_exec(db, sql, NULL, NULL, NULL) == SQLITE_OK && sqlite3_changes(db) == 1;
    sqlite3_close(db);
    return ok;
}

/* The stored surface row of rel (malloc'd), or NULL. */
static char *kts_surface_row(const char *db_path, const char *rel) {
    sqlite3 *db = NULL;
    sqlite3_stmt *st = NULL;
    char *out = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(db,
                           "SELECT defs_json FROM lsp_surface WHERE project = 'ktsinc' AND "
                           "rel_path = ?1",
                           -1, &st, NULL) == SQLITE_OK &&
        sqlite3_bind_text(st, 1, rel, -1, SQLITE_STATIC) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
        out = strdup((const char *)sqlite3_column_text(st, 0));
    }
    sqlite3_finalize(st);
    sqlite3_close(db);
    return out;
}

/* The fixture indexed into a fresh store; with `rewrite`, Box.kt's stored
 * surface is rewritten as a version-8 binary wrote it, with the envelope's codec
 * version 8, no "ty" on its defs (that binary gave a Kotlin definition no
 * declared-type identity). Then Caller.kt's `import k21.e.Box` is written
 * `import k21.e.*`, an edit that declares no new name, and the edited tree is
 * indexed again on that store (its route in *route) and fresh into another.
 * True when Box.kt's row and the graph's engine edges equal the fresh index's
 * and g2, which needs the k21.d.Widget identity of Box.get()'s Widget, keeps
 * its engine edge to k21.d.Widget.name. `rewrite`: 0 leaves the row, 1 writes
 * it as described, 2 only removes "ty" and leaves the envelope's codec as this
 * binary wrote it. */
static bool kts_old_codec_run(int rewrite, cbm_incremental_route_t *route) {
    KtsIndex inc;
    memset(&inc, 0, sizeof(inc));
    snprintf(inc.tmp, sizeof(inc.tmp), "%s/cbm_ktsv_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(inc.tmp)) {
        return false;
    }
    char repo[512];
    char inc_db[600];
    char full_db[600];
    snprintf(repo, sizeof(repo), "%s/repo", inc.tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", inc.tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", inc.tmp);
    for (size_t i = 0; i < sizeof(KTS_FILES) / sizeof(KTS_FILES[0]); i++) {
        th_write_file(TH_PATH(repo, KTS_FILES[i].path), KTS_FILES[i].text);
    }
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = kts_pipeline(repo, inc_db, NULL);
    const char *box_rel = "src/main/kotlin/k21/e/Box.kt";
    bool rewritten = rewrite == 0;
    if (ok && rewrite == 1) {
        rewritten =
            kts_exec_one(inc_db, "UPDATE lsp_surface SET defs_json = json_set(defs_json, '$.v', 8, "
                                 "'$.lsp', json((SELECT json_group_array(json(json_remove(e.value, "
                                 "'$.ty'))) FROM json_each(lsp_surface.defs_json, '$.lsp') AS e))) "
                                 "WHERE project = 'ktsinc' AND "
                                 "rel_path = 'src/main/kotlin/k21/e/Box.kt' "
                                 "AND instr(defs_json, '\"ty\":') > 0");
    } else if (ok && rewrite == 2) {
        rewritten =
            kts_exec_one(inc_db, "UPDATE lsp_surface SET defs_json = json_set(defs_json, "
                                 "'$.lsp', json((SELECT json_group_array(json(json_remove(e.value, "
                                 "'$.ty'))) FROM json_each(lsp_surface.defs_json, '$.lsp') AS e))) "
                                 "WHERE project = 'ktsinc' AND "
                                 "rel_path = 'src/main/kotlin/k21/e/Box.kt' "
                                 "AND instr(defs_json, '\"ty\":') > 0");
    }
    if (!rewritten) {
        printf("\n  Box.kt's stored surface was not rewritten\n");
        ok = false;
    }
    const char *caller_rel = "src/main/kotlin/k21/c/Caller.kt";
    const char *text = NULL;
    for (size_t i = 0; i < sizeof(KTS_FILES) / sizeof(KTS_FILES[0]); i++) {
        if (strcmp(KTS_FILES[i].path, caller_rel) == 0) {
            text = KTS_FILES[i].text;
        }
    }
    const char *import_box = "import k21.e.Box\n";
    const char *at = text ? strstr(text, import_box) : NULL;
    ok = ok && at;
    if (at) {
        char edited[4096];
        snprintf(edited, sizeof(edited), "%.*simport k21.e.*\n%s", (int)(at - text), text,
                 at + strlen(import_box));
        th_write_file(TH_PATH(repo, caller_rel), edited);
    }
    *route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && kts_pipeline(repo, inc_db, route) && kts_pipeline(repo, full_db, NULL);
    char *inc_row = kts_surface_row(inc_db, box_rel);
    char *full_row = kts_surface_row(full_db, box_rel);
    bool row_same = inc_row && full_row && strcmp(inc_row, full_row) == 0;
    if (!row_same) {
        printf("\n  route %d; Box.kt's row:\n  incremental: %s\n  full: %s\n", (int)*route,
               inc_row ? inc_row : "(none)", full_row ? full_row : "(none)");
    }
    free(inc_row);
    free(full_row);
    sqlite3 *full = NULL;
    bool opened = sqlite3_open_v2(inc_db, &inc.db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
                  sqlite3_open_v2(full_db, &full, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK;
    char *a = opened ? kts_engine_edges(inc.db) : NULL;
    char *b = opened ? kts_engine_edges(full) : NULL;
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  incremental:\n%s\n  full:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    int g2 = opened ? kts_check_imported_return(&inc) : 0;
    free(a);
    free(b);
    if (full) {
        sqlite3_close(full);
    }
    kts_close(&inc);
    return ok && row_same && same && g2;
}

/* A version-8 surface is not reused. The control: the same edit on a store
 * nothing rewrote takes the closure repair, so the edit itself is no reason
 * for a full rebuild. With Box.kt's row rewritten, the version alone sends
 * the run to a full rebuild: the row afterwards is a full index's, the engine
 * edges are a full index's of the edited tree, and g2 keeps its engine answer.
 * Reused, the row would keep no identity and g2 would lose
 * k21.d.Widget.name. */
TEST(kotlin_type_scope_old_codec_surface_not_reused) {
    cbm_incremental_route_t control = CBM_INCREMENTAL_ROUTE_NONE;
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    /* The control: "ty" removed, the envelope at this binary's codec. The
     * closure repair reuses the surface, and g2 loses its engine edge. */
    bool control_same = kts_old_codec_run(2, &control);
    /* The tested run: the same row with the envelope at 8, as main wrote it. */
    bool same = kts_old_codec_run(1, &route);
    printf("  control (envelope as written): route %d, equal %d; envelope 8: route %d, "
           "equal %d\n",
           (int)control, (int)control_same, (int)route, (int)same);
    ASSERT_EQ(control, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_FALSE(control_same);
    ASSERT_TRUE(same);
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    PASS();
}

#define KTS_ROUTES(name, check)                                                                 \
    TEST(kotlin_type_scope_##name##_sequential) {                                               \
        ASSERT_TRUE(kts_run(0, check));                                                         \
        PASS();                                                                                 \
    }                                                                                           \
    TEST(kotlin_type_scope_##name##_parallel) {                                                 \
        ASSERT_TRUE(kts_run(60, check));                                                        \
        PASS();                                                                                 \
    }

KTS_ROUTES(null_compare, kts_check_null_compare)

/* The identity the stored surface holds for `spelling` in the definition whose
 * registry-form QN is `qn` (its "ty"), in `out`; "" when it holds none. */
static void kts_stored_ty(KtsIndex *ix, const char *qn, const char *spelling, char *out,
                          size_t out_len) {
    out[0] = '\0';
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, "SELECT defs_json FROM lsp_surface", -1, &st, NULL) !=
        SQLITE_OK) {
        return;
    }
    char key[512];
    snprintf(key, sizeof(key), "\"qn\":\"%s\"", qn);
    size_t slen = strlen(spelling);
    while (!out[0] && sqlite3_step(st) == SQLITE_ROW) {
        const char *js = (const char *)sqlite3_column_text(st, 0);
        const char *at = js ? strstr(js, key) : NULL;
        const char *next = at ? strstr(at + 1, "{\"qn\":") : NULL;
        const char *ty = at ? strstr(at, "\"ty\":\"") : NULL;
        if (!ty || (next && ty > next)) {
            continue;
        }
        ty += strlen("\"ty\":\"");
        const char *end = strchr(ty, '"');
        for (const char *p = ty; end && p < end;) {
            const char *bar = memchr(p, '|', (size_t)(end - p));
            const char *stop = bar ? bar : end;
            if ((size_t)(stop - p) > slen && strncmp(p, spelling, slen) == 0 && p[slen] == '=') {
                snprintf(out, out_len, "%.*s", (int)(stop - p - slen - 1), p + slen + 1);
                break;
            }
            p = bar ? bar + 1 : end;
        }
    }
    sqlite3_finalize(st);
}

/* The stored identity of `spelling` in `qn` is `want` ("" for none). */
static int kts_expect_ty(KtsIndex *ix, const char *qn, const char *spelling, const char *want) {
    char got[512];
    kts_stored_ty(ix, qn, spelling, got, sizeof(got));
    if (strcmp(got, want) == 0) {
        return 1;
    }
    printf("\n  %s: stored %s=%s, want %s\n", qn, spelling, got[0] ? got : "(none)",
           want[0] ? want : "(none)");
    return 0;
}

/* Part 2: the type position names the class; the value position Thing(1) is
 * the function, so no engine edge reaches a class there. */
static int kts_check_part2(KtsIndex *ix) {
    int ok = kts_expect_ty(ix, "p2a.make2a", "Thing", "p2a.Thing");
    ok &= kts_expect_engine(ix, "cross2a", "f2a", "p2a.Thing.Thing.f2a");
    ok &= kts_expect_engine(ix, "same2a", "f2a", "p2a.Thing.Thing.f2a");
    ok &= kts_expect_no_engine_to(ix, "make2a", "Thing", "p2a.Thing.Thing");
    ok &= kts_expect_ty(ix, "p2d.u.make2d", "Thing", "p2d.r.Thing");
    ok &= kts_expect_engine(ix, "cross2d", "f2d", "p2d.r.Thing.Thing.f2d");
    ok &= kts_expect_engine(ix, "same2d", "f2d", "p2d.r.Thing.Thing.f2d");
    ok &= kts_expect_no_engine_to(ix, "make2d", "Thing", "p2d.r.Thing");
    ok &= kts_expect_ty(ix, "p2f.u.make2f", "Thing", "p2f.r.Thing");
    ok &= kts_expect_engine(ix, "cross2f", "f2f", "p2f.r.Thing.Thing.f2f");
    ok &= kts_expect_engine(ix, "same2f", "f2f", "p2f.r.Thing.Thing.f2f");
    ok &= kts_expect_ty(ix, "p2q.u.make2q", "p2q.r.Thing", "p2q.r.Thing");
    ok &= kts_expect_engine(ix, "cross2q", "f2q", "p2q.r.Thing.Thing.f2q");
    ok &= kts_expect_engine(ix, "same2q", "f2q", "p2q.r.Thing.Thing.f2q");
    ok &= kts_expect_ty(ix, "p2v.u.make2v", "p2v.r.Thing", "p2v.r.Thing");
    ok &= kts_expect_engine(ix, "cross2v", "f2v", "p2v.r.Thing.Thing.f2v");
    return ok;
}

/* Part 2's rows without an identity: the own function beside a star import
 * (p2e, and p2h, whose own package's class shares its QN with a function);
 * the own file's class written after its function, heading a package split
 * (p2g); a dotted name whose head an open package holds as a class, so the
 * package split of a project package of that name does not answer (a star
 * import's: p2s, a Java class; p2k, a Kotlin class, and its sibling without
 * the own function; the own package's: p2o). Answered before part 2's
 * checks: the own module's class (p2n) and typealias (p2t). A star import
 * alone answers (p2b). */
static int kts_check_part2_negatives(KtsIndex *ix) {
    int ok = kts_expect_ty(ix, "p2e.u.make2e", "Thing", "");
    ok &= kts_expect_no_engine_to(ix, "cross2e", "f2e", "p2e.r.Thing");
    ok &= kts_expect_ty(ix, "p2h.u.make2h", "Thing", "");
    ok &= kts_expect_ty(ix, "p2g.u.make2g", "p2ga.b.Thing", "");
    ok &= kts_expect_ty(ix, "p2s.u.make2s", "p2sx.Y", "");
    ok &= kts_expect_ty(ix, "p2k.u.make2k", "p2kx.Y", "");
    ok &= kts_expect_ty(ix, "p2k.s.sib2k", "p2kx.Y", "");
    ok &= kts_expect_ty(ix, "p2o.u.make2o", "p2ox.Y", "");
    ok &= kts_expect_ty(ix, "p2n.u.make2n", "Thing", "p2n.u.Thing");
    ok &= kts_expect_engine(ix, "cross2n", "f2n", "p2n.u.Make.Thing.f2n");
    char got[512];
    kts_stored_ty(ix, "p2t.u.make2t", "Thing", got, sizeof(got));
    if (strcmp(got, "p2t.r.Thing") == 0) {
        printf("\n  p2t.u.make2t: stored Thing=p2t.r.Thing, a star import over the own alias\n");
        ok = 0;
    }
    ok &= kts_expect_ty(ix, "p2b.u.make2b", "Thing", "p2b.r.Thing");
    return ok;
}

KTS_ROUTES(part2, kts_check_part2)
KTS_ROUTES(part2_negatives, kts_check_part2_negatives)

/* The stored identity of `Thing` in `qn` after an edit is `want`, in the
 * incremental store and in the fresh index of the edited tree beside it
 * (kts_incremental_edit_route's full.db). */
static int kts_expect_ty_as_full(KtsIndex *ix, const char *qn, const char *want) {
    char path[600];
    snprintf(path, sizeof(path), "%s/full.db", ix->tmp);
    KtsIndex full;
    memset(&full, 0, sizeof(full));
    int ok = sqlite3_open_v2(path, &full.db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK;
    ok = ok && kts_expect_ty(&full, qn, "Thing", want);
    if (full.db) {
        sqlite3_close(full.db);
    }
    int inc = kts_expect_ty(ix, qn, "Thing", want);
    return inc && ok;
}

/* p2e's own function edited away: the star import answers. */
static int kts_check_own_function_removed(KtsIndex *ix) {
    return kts_expect_ty_as_full(ix, "p2e.u.make2e", "p2e.r.Thing");
}

/* An own function added beside p2b's star import: no identity. The edit adds
 * a definition name, so the closure repair declines it and the run rebuilds
 * the project: this row holds the full rebuild's answer. */
static int kts_check_own_function_added(KtsIndex *ix) {
    return kts_expect_ty_as_full(ix, "p2b.u.make2b", "");
}

TEST(kotlin_type_scope_incremental_own_function_removed) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ASSERT_TRUE(kts_incremental_edit_route(
        "src/main/kotlin/p2e/u/Make.kt",
        "fun Thing(n: Int): Thing = Thing()\n\nfun make2e(): Thing = Thing(1)\n",
        "fun make2e(): Thing = Thing()\n", kts_check_own_function_removed, &route));
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    PASS();
}

TEST(kotlin_type_scope_incremental_own_function_added) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ASSERT_TRUE(kts_incremental_edit_route(
        "src/main/kotlin/p2b/u/Make.kt", "fun make2b(): Thing = Thing()\n",
        "fun Thing(n: Int): Thing = Thing()\n\nfun make2b(): Thing = Thing(1)\n",
        kts_check_own_function_added, &route));
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    PASS();
}

KTS_ROUTES(own_package_return, kts_check_own_package_return)
KTS_ROUTES(undeclared_return, kts_check_undeclared_return)
KTS_ROUTES(explicit_import, kts_check_explicit_import)
KTS_ROUTES(imported_return, kts_check_imported_return)
KTS_ROUTES(star_import, kts_check_star_import)
KTS_ROUTES(type_param, kts_check_type_param)
KTS_ROUTES(imported_supertype, kts_check_imported_supertype)
KTS_ROUTES(super_overload, kts_check_super_overload)
KTS_ROUTES(own_name, kts_check_own_name)
KTS_ROUTES(qualified, kts_check_qualified)
KTS_ROUTES(import_first, kts_check_import_first)

/* ── The ordered-signature contract, end to end ──────────────────────── */

/* kotlinc 2.2.20 (javap): `public static final <T> int take(int, os.a.Thing,
 * java.lang.String, T)`. The nullable slot's type is the project class the
 * file imports; the pipeline, not the test, gives the definition its
 * identity. */
static const KtsFile KTS_SIG_FILES[] = {
    {"src/main/kotlin/os/a/Thing.kt", "package os.a\n\nclass Thing\n"},
    {"src/main/kotlin/os/b/Api.kt",
     "package os.b\n\nimport os.a.Thing\n\n"
     "fun <T> take(n: Int, t: Thing?, s: String, v: T): Int = n\n"},
};

static const char *kts_type_name(const CBMType *t) {
    if (!t) {
        return NULL;
    }
    switch (t->kind) {
    case CBM_TYPE_BUILTIN:
        return t->data.builtin.name;
    case CBM_TYPE_NAMED:
        return t->data.named.qualified_name;
    default:
        return NULL;
    }
}

static bool kts_ends_with(const char *s, const char *tail) {
    size_t n = s ? strlen(s) : 0;
    size_t m = strlen(tail);
    return s && n >= m && strcmp(s + n - m, tail) == 0;
}

/* Index the two files (and `filler` more: the route), read Api.kt's stored
 * surface back as the incremental route does, register it and check take's
 * slots in order: Int, the identity of Thing (not unknown), String, the type
 * parameter (unknown: a bare name without an identity has no type). */
static int kts_signature_through_pipeline(int filler) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s/cbm_ktso_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(tmp)) {
        return 0;
    }
    for (size_t i = 0; i < sizeof(KTS_SIG_FILES) / sizeof(KTS_SIG_FILES[0]); i++) {
        th_write_file(TH_PATH(tmp, KTS_SIG_FILES[i].path), KTS_SIG_FILES[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[160];
        snprintf(rel, sizeof(rel), "src/main/kotlin/fill/Fill%d.kt", i);
        snprintf(body, sizeof(body), "package fill\n\nclass Fill%d {\n    fun v%d(): Int = %d\n}\n",
                 i, i, i);
        th_write_file(TH_PATH(tmp, rel), body);
    }
    char db_path[512];
    snprintf(db_path, sizeof(db_path), "%s/ktso.db", tmp);
    int ok = 0;
    char *json = NULL;
    cbm_pipeline_t *p = cbm_pipeline_new(tmp, db_path, CBM_MODE_FULL);
    if (p && test_route_run(p, filler == 0 ? TEST_ROUTE_SEQUENTIAL : TEST_ROUTE_PARALLEL) == 0) {
        sqlite3 *db = NULL;
        sqlite3_stmt *st = NULL;
        if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
            sqlite3_prepare_v2(db, "SELECT defs_json FROM lsp_surface WHERE rel_path = ?1", -1, &st,
                               NULL) == SQLITE_OK &&
            sqlite3_bind_text(st, 1, "src/main/kotlin/os/b/Api.kt", -1, SQLITE_STATIC) == SQLITE_OK &&
            sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
            json = strdup((const char *)sqlite3_column_text(st, 0));
        }
        sqlite3_finalize(st);
        sqlite3_close(db);
    }
    cbm_pipeline_free(p);
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef *defs = NULL;
    int count = json ? cbm_lsp_surface_defs_from_json(&arena, json, &defs) : -1;
    const CBMLSPDef *take = NULL;
    for (int i = 0; i < count; i++) {
        if (defs[i].short_name && strcmp(defs[i].short_name, "take") == 0) {
            take = &defs[i];
        }
    }
    if (!take) {
        printf("\n  take: no stored definition (surface %s)\n", json ? "read" : "missing");
    } else if (!take->type_scope || !strstr(take->type_scope, "os.a.Thing")) {
        printf("\n  take: the stored identities name no os.a.Thing (%s)\n",
               take->type_scope ? take->type_scope : "none");
    } else {
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        cbm_kotlin_register_lsp_defs(&arena, &reg, defs, count, NULL);
        const CBMRegisteredFunc *f = cbm_registry_lookup_func(&reg, take->qualified_name);
        const CBMType *const *pt = f && f->signature && f->signature->kind == CBM_TYPE_FUNC
                                       ? f->signature->data.func.param_types
                                       : NULL;
        int n = 0;
        while (pt && pt[n]) {
            n++;
        }
        ok = n == 4 && kts_ends_with(kts_type_name(pt[0]), "Int") &&
             kts_ends_with(kts_type_name(pt[1]), "os.a.Thing") &&
             kts_ends_with(kts_type_name(pt[2]), "String") && cbm_type_is_unknown(pt[3]);
        if (!ok) {
            printf("\n  take: %d slots:", n);
            for (int i = 0; i < n; i++) {
                const char *name = kts_type_name(pt[i]);
                printf(" %s", name ? name : (cbm_type_is_unknown(pt[i]) ? "?" : "<other>"));
            }
            printf("\n");
        }
    }
    cbm_arena_destroy(&arena);
    free(json);
    th_rmtree(tmp);
    return ok;
}

/* A defaulted, a vararg and a plain method through the pipeline: the stored
 * row holds one entry per parameter with the marks ("spm"), and the cross
 * registrar takes min_params and the vararg flag from them. */
static const KtsFile KTS_MARK_FILES[] = {
    {"src/main/kotlin/om/Marks.kt",
     "package om\n"
     "\n"
     "open class Marks {\n"
     "    open fun defaulted(x: Int, y: Int = 0): Int = x + y\n"
     "\n"
     "    open fun spread(vararg xs: Int): Int = xs.size\n"
     "\n"
     "    open fun plain(x: Int, s: String): Int = x\n"
     "\n"
     "    open fun wide(p0: Int, p1: Int, p2: Int, p3: Int, p4: Int, p5: Int, p6: Int, p7: Int,\n"
     "        p8: Int, p9: Int, p10: Int, p11: Int, p12: Int, p13: Int, p14: Int, p15: Int,\n"
     "        p16: Int, p17: Int, p18: Int, p19: Int, p20: Int, p21: Int, p22: Int, p23: Int,\n"
     "        p24: Int, p25: Int, p26: Int, p27: Int, p28: Int, p29: Int, p30: Int,\n"
     "        p31: Int = 0): Int = p0\n"
     "}\n"},
};

static int kts_mark_one(const CBMLSPDef *defs, int count, CBMTypeRegistry *reg, const char *name,
                        int want_count, const char *want_marks, int want_min, bool want_vararg) {
    const CBMLSPDef *d = NULL;
    for (int i = 0; i < count; i++) {
        if (defs[i].short_name && strcmp(defs[i].short_name, name) == 0) {
            d = &defs[i];
        }
    }
    const CBMRegisteredFunc *f = d ? cbm_registry_lookup_func(reg, d->qualified_name) : NULL;
    bool marks_ok = want_marks ? d && d->signature_param_marks &&
                                     strcmp(d->signature_param_marks, want_marks) == 0
                               : d && !d->signature_param_marks;
    if (d && f && d->signature_param_count == want_count && marks_ok &&
        f->min_params == want_min && ((f->flags & CBM_FUNC_FLAG_VARARG) != 0) == want_vararg) {
        return 1;
    }
    printf("\n  %s: stored %d entries, marks %s; registered min %d, vararg %d\n", name,
           d ? d->signature_param_count : -1,
           d && d->signature_param_marks ? d->signature_param_marks : "(none)",
           f ? f->min_params : -2, f ? (f->flags & CBM_FUNC_FLAG_VARARG) != 0 : -1);
    return 0;
}

static int kts_marks_through_pipeline(int filler) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s/cbm_ktmk_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(tmp)) {
        return 0;
    }
    for (size_t i = 0; i < sizeof(KTS_MARK_FILES) / sizeof(KTS_MARK_FILES[0]); i++) {
        th_write_file(TH_PATH(tmp, KTS_MARK_FILES[i].path), KTS_MARK_FILES[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[160];
        snprintf(rel, sizeof(rel), "src/main/kotlin/fill/Fill%d.kt", i);
        snprintf(body, sizeof(body), "package fill\n\nclass Fill%d {\n    fun v%d(): Int = %d\n}\n",
                 i, i, i);
        th_write_file(TH_PATH(tmp, rel), body);
    }
    char db_path[512];
    snprintf(db_path, sizeof(db_path), "%s/ktmk.db", tmp);
    char *json = NULL;
    cbm_pipeline_t *p = cbm_pipeline_new(tmp, db_path, CBM_MODE_FULL);
    if (p && test_route_run(p, filler == 0 ? TEST_ROUTE_SEQUENTIAL : TEST_ROUTE_PARALLEL) == 0) {
        sqlite3 *db = NULL;
        sqlite3_stmt *st = NULL;
        if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
            sqlite3_prepare_v2(db, "SELECT defs_json FROM lsp_surface WHERE rel_path = ?1", -1, &st,
                               NULL) == SQLITE_OK &&
            sqlite3_bind_text(st, 1, "src/main/kotlin/om/Marks.kt", -1, SQLITE_STATIC) ==
                SQLITE_OK &&
            sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
            json = strdup((const char *)sqlite3_column_text(st, 0));
        }
        sqlite3_finalize(st);
        sqlite3_close(db);
    }
    cbm_pipeline_free(p);
    int ok = 0;
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef *defs = NULL;
    int count = json ? cbm_lsp_surface_defs_from_json(&arena, json, &defs) : -1;
    if (count <= 0) {
        printf("\n  marks: no stored surface row\n");
    } else {
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        cbm_kotlin_register_lsp_defs(&arena, &reg, defs, count, NULL);
        ok = kts_mark_one(defs, count, &reg, "defaulted", 2, "pd", 1, false);
        ok &= kts_mark_one(defs, count, &reg, "spread", 1, "v", 0, true);
        ok &= kts_mark_one(defs, count, &reg, "plain", 2, NULL, 2, false);
        /* 32 parameters, the last defaulted: the stored list stops at the
         * cap, so its shape is unknown (not "31, all required"). */
        ok &= kts_mark_one(defs, count, &reg, "wide", CBM_KOTLIN_PARAM_CAP, NULL, -1, false);
        /* The same row damaged, the defaulted method's marks cut to one for
         * its two entries: read as stored, its shape is unknown (not "both
         * required"). */
        static const char good[] = "\"spm\":\"pd\"";
        static const char cut[] = "\"spm\":\"p\"";
        const char *hit = strstr(json, good);
        char *bad = hit ? malloc(strlen(json) + 1) : NULL;
        if (bad) {
            size_t pre = (size_t)(hit - json);
            size_t rest = strlen(hit + sizeof(good) - 1);
            memcpy(bad, json, pre);
            memcpy(bad + pre, cut, sizeof(cut) - 1);
            memcpy(bad + pre + sizeof(cut) - 1, hit + sizeof(good) - 1, rest + 1);
            CBMLSPDef *bdefs = NULL;
            int bcount = cbm_lsp_surface_defs_from_json(&arena, bad, &bdefs);
            CBMTypeRegistry breg;
            cbm_registry_init(&breg, &arena);
            cbm_kotlin_register_lsp_defs(&arena, &breg, bdefs, bcount, NULL);
            ok &= kts_mark_one(bdefs, bcount, &breg, "defaulted", 2, "p", -1, false);
            free(bad);
        } else {
            printf("\n  marks: no \"pd\" in the stored row to damage\n");
            ok = 0;
        }
    }
    cbm_arena_destroy(&arena);
    free(json);
    th_rmtree(tmp);
    return ok;
}

/* `override` through the pipeline: the stored row of a definition declared
 * `override` holds "ov":true, every other row has no such key, and the
 * cross registrar sets CBM_FUNC_FLAG_OVERRIDE from it. */
static const KtsFile KTS_OVERRIDE_FILES[] = {
    {"src/main/kotlin/om2/Base2o.kt",
     "package om2\n"
     "\n"
     "open class Base2o {\n"
     "    open fun m(x: Int): Int = x\n"
     "}\n"},
    {"src/main/kotlin/om2/Sub2o.kt",
     "package om2\n"
     "\n"
     "class Sub2o : Base2o() {\n"
     "    override fun m(x: Int): Int = 1\n"
     "\n"
     "    fun own(): Int = 2\n"
     "}\n"},
};

/* The stored defs_json of `rel` in any project (malloc'd), NULL when the row
 * is missing. */
static char *kts_row_of(const char *db_path, const char *rel) {
    char *json = NULL;
    sqlite3 *db = NULL;
    sqlite3_stmt *st = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(db, "SELECT defs_json FROM lsp_surface WHERE rel_path = ?1", -1, &st,
                           NULL) == SQLITE_OK &&
        sqlite3_bind_text(st, 1, rel, -1, SQLITE_STATIC) == SQLITE_OK &&
        sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
        json = strdup((const char *)sqlite3_column_text(st, 0));
    }
    sqlite3_finalize(st);
    sqlite3_close(db);
    return json;
}

static int kts_count_text(const char *hay, const char *needle) {
    int n = 0;
    for (const char *p = hay ? strstr(hay, needle) : NULL; p; p = strstr(p + 1, needle)) {
        n++;
    }
    return n;
}

static int kts_override_one(const CBMLSPDef *defs, int count, CBMTypeRegistry *reg,
                            const char *qn_tail, bool want) {
    const CBMLSPDef *d = NULL;
    size_t tl = strlen(qn_tail);
    for (int i = 0; i < count; i++) {
        const char *qn = defs[i].qualified_name;
        size_t ql = qn ? strlen(qn) : 0;
        if (ql > tl && qn[ql - tl - 1] == '.' && strcmp(qn + ql - tl, qn_tail) == 0) {
            d = &defs[i];
        }
    }
    const CBMRegisteredFunc *f = d ? cbm_registry_lookup_func(reg, d->qualified_name) : NULL;
    if (d && f && d->is_override == want && ((f->flags & CBM_FUNC_FLAG_OVERRIDE) != 0) == want) {
        return 1;
    }
    printf("\n  %s: stored %d, registered %d (want %d)\n", qn_tail, d ? d->is_override : -1,
           f ? (f->flags & CBM_FUNC_FLAG_OVERRIDE) != 0 : -1, want);
    return 0;
}

static int kts_override_through_pipeline(int filler) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "%s/cbm_ktov_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(tmp)) {
        return 0;
    }
    for (size_t i = 0; i < sizeof(KTS_OVERRIDE_FILES) / sizeof(KTS_OVERRIDE_FILES[0]); i++) {
        th_write_file(TH_PATH(tmp, KTS_OVERRIDE_FILES[i].path), KTS_OVERRIDE_FILES[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[160];
        snprintf(rel, sizeof(rel), "src/main/kotlin/fill/Fill%d.kt", i);
        snprintf(body, sizeof(body), "package fill\n\nclass Fill%d {\n    fun v%d(): Int = %d\n}\n",
                 i, i, i);
        th_write_file(TH_PATH(tmp, rel), body);
    }
    char db_path[512];
    snprintf(db_path, sizeof(db_path), "%s/ktov.db", tmp);
    char *base = NULL;
    char *sub = NULL;
    cbm_pipeline_t *p = cbm_pipeline_new(tmp, db_path, CBM_MODE_FULL);
    if (p && test_route_run(p, filler == 0 ? TEST_ROUTE_SEQUENTIAL : TEST_ROUTE_PARALLEL) == 0) {
        base = kts_row_of(db_path, "src/main/kotlin/om2/Base2o.kt");
        sub = kts_row_of(db_path, "src/main/kotlin/om2/Sub2o.kt");
    }
    cbm_pipeline_free(p);
    int ok = 0;
    if (!base || !sub) {
        printf("\n  override: a stored surface row is missing\n");
    } else {
        /* The key only on the one definition declared `override`. */
        ok = kts_count_text(sub, "\"ov\"") == 1 && kts_count_text(base, "\"ov\"") == 0;
        if (!ok) {
            printf("\n  override: \"ov\" keys: Sub2o.kt %d, Base2o.kt %d\n",
                   kts_count_text(sub, "\"ov\""), kts_count_text(base, "\"ov\""));
        }
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMLSPDef *bdefs = NULL;
        CBMLSPDef *sdefs = NULL;
        int bcount = cbm_lsp_surface_defs_from_json(&arena, base, &bdefs);
        int scount = cbm_lsp_surface_defs_from_json(&arena, sub, &sdefs);
        CBMLSPDef *all = bcount > 0 && scount > 0
                             ? cbm_arena_alloc(&arena, (size_t)(bcount + scount) * sizeof(*all))
                             : NULL;
        if (all) {
            memcpy(all, bdefs, (size_t)bcount * sizeof(*all));
            memcpy(all + bcount, sdefs, (size_t)scount * sizeof(*all));
            CBMTypeRegistry reg;
            cbm_registry_init(&reg, &arena);
            cbm_kotlin_register_lsp_defs(&arena, &reg, all, bcount + scount, NULL);
            ok &= kts_override_one(all, bcount + scount, &reg, "Sub2o.m", true);
            ok &= kts_override_one(all, bcount + scount, &reg, "Base2o.m", false);
            ok &= kts_override_one(all, bcount + scount, &reg, "Sub2o.own", false);
        } else {
            printf("\n  override: the stored rows do not decode\n");
            ok = 0;
        }
        cbm_arena_destroy(&arena);
    }
    free(base);
    free(sub);
    th_rmtree(tmp);
    return ok;
}

/* ── Properties of one owner from several files ──────────────────────── */

/* Index `files` plus `filler` small files into *ix (as kts_index). */
static int kts_index_files(KtsIndex *ix, const KtsFile *files, size_t count, int filler) {
    memset(ix, 0, sizeof(*ix));
    snprintf(ix->tmp, sizeof(ix->tmp), "%s/cbm_ktsm_XXXXXX", cbm_tmpdir());
    if (!cbm_mkdtemp(ix->tmp)) {
        return -1;
    }
    for (size_t i = 0; i < count; i++) {
        th_write_file(TH_PATH(ix->tmp, files[i].path), files[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[160];
        snprintf(rel, sizeof(rel), "src/main/kotlin/fill/Fill%d.kt", i);
        snprintf(body, sizeof(body), "package fill\n\nclass Fill%d {\n    fun v%d(): Int = %d\n}\n",
                 i, i, i);
        th_write_file(TH_PATH(ix->tmp, rel), body);
    }
    snprintf(ix->db_path, sizeof(ix->db_path), "%s/ktsm.db", ix->tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(ix->tmp, ix->db_path, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    int rc = test_route_run(p, filler == 0 ? TEST_ROUTE_SEQUENTIAL : TEST_ROUTE_PARALLEL);
    cbm_pipeline_free(p);
    if (rc != 0 || sqlite3_open_v2(ix->db_path, &ix->db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        return -1;
    }
    return 0;
}

/* Two extension properties `x` on a.Foo, in packages b and d; the user file
 * imports d's. kotlinc 2.2.20 runs it and prints d.DT.m. The partner has only
 * b's, which the user file does not import: kotlinc rejects it ("unresolved
 * reference 'x'"). An extension property is a top-level property without a
 * receiver type, so no file's view lists it among Foo's properties: the
 * engine gives no answer through x (the name chain may draw, as on main), and
 * never b's. */
static const KtsFile KTS_EXT_FILES[] = {
    {"src/main/kotlin/a/Foo.kt", "package a\n\nclass Foo\n"},
    {"src/main/kotlin/b/BX.kt",
     "package b\n\nimport a.Foo\n\nclass BT {\n    fun m(): String = \"b.BT.m\"\n}\n\n"
     "val Foo.x: BT\n    get() = BT()\n"},
    {"src/main/kotlin/d/DX.kt",
     "package d\n\nimport a.Foo\n\nclass DT {\n    fun m(): String = \"d.DT.m\"\n}\n\n"
     "val Foo.x: DT\n    get() = DT()\n"},
    {"src/main/kotlin/u/User.kt",
     "package u\n\nimport a.Foo\nimport d.x\n\nfun use(foo: Foo): String = foo.x.m()\n"},
    {"src/main/kotlin/w/User2.kt",
     "package w\n\nimport a.Foo\n\nfun use2(foo: Foo): String = foo.x.m()\n"},
};

/* One class p.Foo in two modules (m1, m2), each with its own property. The
 * user file of m1 reads m1's: kotlinc 2.2.20 on m1 alone prints p.X1.m. Both
 * Foo files are of one package, so a file sees both or neither (its package,
 * an import and the reach of identities all admit a package whole), as its
 * per-file registry did: no engine edge reaches m2's type. (The engine gives
 * no answer through a property of a class declared in another file, on main
 * too: the name chain draws ux's call.) */
static const KtsFile KTS_TWO_MODULE_FILES[] = {
    {"m1/src/main/kotlin/p/Foo.kt",
     "package p\n\nclass X1 {\n    fun m(): String = \"p.X1.m\"\n}\n\nclass Foo {\n"
     "    val x: X1 = X1()\n}\n"},
    {"m2/src/main/kotlin/p/Foo.kt",
     "package p\n\nclass Y2 {\n    fun m(): String = \"p.Y2.m\"\n}\n\nclass Foo {\n"
     "    val y: Y2 = Y2()\n}\n"},
    {"m1/src/main/kotlin/q/User.kt",
     "package q\n\nimport p.Foo\n\nfun ux(f: Foo): String = f.x.m()\n"},
};

static int kts_owner_props(int filler) {
    KtsIndex ix;
    int ok = kts_index_files(&ix, KTS_EXT_FILES, sizeof(KTS_EXT_FILES) / sizeof(KTS_EXT_FILES[0]),
                             filler) == 0;
    if (ok) {
        ok &= kts_expect_no_engine_to(&ix, "use", "m", "BT.m");
        ok &= kts_expect_no_engine_to(&ix, "use2", "m", "BT.m");
    } else {
        printf("\n  indexing the extension-property fixture failed\n");
    }
    kts_close(&ix);
    KtsIndex two;
    int ok2 = kts_index_files(&two, KTS_TWO_MODULE_FILES,
                              sizeof(KTS_TWO_MODULE_FILES) / sizeof(KTS_TWO_MODULE_FILES[0]),
                              filler) == 0;
    if (ok2) {
        ok2 &= kts_expect_no_engine_to(&two, "ux", "m", "Y2");
    } else {
        printf("\n  indexing the two-module fixture failed\n");
    }
    kts_close(&two);
    return ok && ok2;
}

TEST(kotlin_type_scope_owner_properties_sequential) {
    ASSERT_TRUE(kts_owner_props(0));
    PASS();
}

TEST(kotlin_type_scope_owner_properties_parallel) {
    ASSERT_TRUE(kts_owner_props(60));
    PASS();
}

TEST(kotlin_type_scope_ordered_signature_sequential) {
    ASSERT_TRUE(kts_signature_through_pipeline(0));
    PASS();
}

TEST(kotlin_type_scope_ordered_signature_parallel) {
    ASSERT_TRUE(kts_signature_through_pipeline(60));
    PASS();
}

TEST(kotlin_type_scope_parameter_marks_sequential) {
    ASSERT_TRUE(kts_marks_through_pipeline(0));
    PASS();
}

TEST(kotlin_type_scope_parameter_marks_parallel) {
    ASSERT_TRUE(kts_marks_through_pipeline(60));
    PASS();
}

TEST(kotlin_type_scope_override_modifier_sequential) {
    ASSERT_TRUE(kts_override_through_pipeline(0));
    PASS();
}

TEST(kotlin_type_scope_override_modifier_parallel) {
    ASSERT_TRUE(kts_override_through_pipeline(60));
    PASS();
}


/* ── Shape 20, on a fixture of its own ───────────────────────────────────
 * kotlinc 2.2.20 decided it: the Kotlin files compiled with a main and ran,
 * every method returns its own name, and javap shows the bound method; the C#
 * and VB.NET files are no JVM sources. */

static const KtsFile KTS_SHAPE_FILES[] = {
    /* s20 */
    {"src/main/kotlin/l20/Widget20.kt",
     "package l20\n"
     "\n"
     "class Widget20 {\n"
     "    fun spin20(): String = \"l20.Widget20.spin20\"\n"
     "}\n"},
    {"src/main/kotlin/p20/Local20.kt",
     "package p20\n"
     "\n"
     "import l20.*\n"
     "\n"
     "fun same20(w: Widget20): String = w.spin20()\n"},
    {"src/main/kotlin/a20/Use20.kt",
     "package a20\n"
     "\n"
     "import l20.*\n"
     "import p20.*\n"
     "\n"
     "fun open20(w: Widget20): String = w.spin20()\n"},
    {"cs/Widget20.cs",
     "namespace p20\n"
     "{\n"
     "    public class Widget20\n"
     "    {\n"
     "        public string other20() { return \"cs\"; }\n"
     "    }\n"
     "}\n"},
    {"vb/Widget20.vb",
     "Namespace p20\n"
     "    Public Class Widget20\n"
     "        Public Function other20() As String\n"
     "            Return \"vb\"\n"
     "        End Function\n"
     "    End Class\n"
     "End Namespace\n"},
};

static int kts_shape_run(int filler, KtsCheck check) {
    KtsIndex ix;
    if (kts_index_files(&ix, KTS_SHAPE_FILES, sizeof(KTS_SHAPE_FILES) / sizeof(KTS_SHAPE_FILES[0]),
                        filler) != 0) {
        printf("\n  indexing the shape fixture failed\n");
        kts_close(&ix);
        return 0;
    }
    int ok = check(&ix);
    kts_close(&ix);
    return ok;
}

/* The declared-type identities the surface stores for definition `qn` (the
 * registry form) of `rel`, "" for none; false when no such definition. */
static bool kts_stored_identities(KtsIndex *ix, const char *rel, const char *qn, char *out,
                                  size_t out_len) {
    out[0] = '\0';
    const char *sql = "SELECT coalesce(json_extract(e.value, '$.ty'), '') FROM lsp_surface s, "
                      "json_each(s.defs_json, '$.lsp') AS e WHERE s.rel_path = ?1 AND "
                      "json_extract(e.value, '$.qn') = ?2";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(st, 1, rel, -1, SQLITE_STATIC);
    sqlite3_bind_text(st, 2, qn, -1, SQLITE_STATIC);
    bool found = false;
    if (sqlite3_step(st) == SQLITE_ROW) {
        const char *ty = (const char *)sqlite3_column_text(st, 0);
        snprintf(out, out_len, "%s", ty ? ty : "");
        found = true;
    }
    sqlite3_finalize(st);
    return found;
}

/* The definition `qn` of `rel` stores exactly the identities `want`. */
static int kts_expect_identities(KtsIndex *ix, const char *rel, const char *qn, const char *want) {
    char got[1024];
    if (kts_stored_identities(ix, rel, qn, got, sizeof(got)) && strcmp(got, want) == 0) {
        return 1;
    }
    printf("\n  %s: want stored identities \"%s\", have \"%s\"\n", qn, want, got);
    return 0;
}

/* 20: the package table takes Java and Kotlin files only. A C# or VB.NET
 * namespace p20 is no member of the Kotlin package p20: it neither shadows the
 * star import in the own package (same20) nor makes two star imports declare
 * the name (open20), so each stores kotlinc's type as its identity, and the
 * engine binds l20.Widget20.spin20 (javap: l20/Widget20.spin20). */
static int kts_check_jvm_packages_only(KtsIndex *ix) {
    int ok = kts_expect_identities(ix, "src/main/kotlin/p20/Local20.kt", "p20.same20",
                                   "Widget20=l20.Widget20");
    ok &= kts_expect_identities(ix, "src/main/kotlin/a20/Use20.kt", "a20.open20",
                                "Widget20=l20.Widget20");
    ok &= kts_expect_engine(ix, "same20", "spin20", "l20.Widget20.Widget20.spin20");
    ok &= kts_expect_engine(ix, "open20", "spin20", "l20.Widget20.Widget20.spin20");
    return ok;
}

TEST(kotlin_type_scope_jvm_packages_only_sequential) {
    ASSERT_TRUE(kts_shape_run(0, kts_check_jvm_packages_only));
    PASS();
}

TEST(kotlin_type_scope_jvm_packages_only_parallel) {
    ASSERT_TRUE(kts_shape_run(60, kts_check_jvm_packages_only));
    PASS();
}

/* ── Shape 22, the <package>.<leaf> form of JVM identities ───────────────
 * A top-level class X22 and a nested class Outer22.X22 in one package are
 * both keyed p22.X22 in the JVM registry. Both declare ping22 with different
 * bodies; only the top-level one declares only22, and the nested one inherits
 * Base22.only22. kotlinc 2.2.20 decided every call (the fixture compiled with a
 * main and ran, every method returns its own name). */

static const KtsFile KTS_FLAT_FILES[] = {
    /* s22 */
    {"src/main/kotlin/p22/X22.kt",
     "package p22\n"
     "\n"
     "class X22 {\n"
     "    fun ping22(): String = \"p22.X22.ping22\"\n"
     "\n"
     "    fun only22(): String = \"p22.X22.only22\"\n"
     "}\n"},
    {"src/main/kotlin/p22/Base22.kt",
     "package p22\n"
     "\n"
     "open class Base22 {\n"
     "    fun only22(): String = \"p22.Base22.only22\"\n"
     "}\n"},
    {"src/main/kotlin/p22/Outer22.kt",
     "package p22\n"
     "\n"
     "class Outer22 {\n"
     "    class X22 : Base22() {\n"
     "        fun ping22(): String = \"p22.Outer22.X22.ping22\"\n"
     "    }\n"
     "\n"
     "    fun inner22(x: X22): String = x.ping22()\n"
     "\n"
     "    fun nestedInCtor22(): String = X22().ping22()\n"
     "}\n"
     "\n"
     "fun topSameFileCtor22(): String = X22().ping22()\n"},
    {"src/main/kotlin/u22/Use22.kt",
     "package u22\n"
     "\n"
     "import p22.Outer22\n"
     "import p22.X22\n"
     "\n"
     "class Holder22 {\n"
     "    val nestedProp: Outer22.X22 = Outer22.X22()\n"
     "    val topProp: X22 = X22()\n"
     "}\n"
     "\n"
     "fun nestedParam22(x: Outer22.X22): String = x.ping22()\n"
     "\n"
     "fun topParam22(x: X22): String = x.ping22()\n"
     "\n"
     "fun nestedOnly22(x: Outer22.X22): String = x.only22()\n"
     "\n"
     "fun topOnly22(x: X22): String = x.only22()\n"
     "\n"
     "fun nestedProp22(h: Holder22): String = h.nestedProp.ping22()\n"
     "\n"
     "fun topProp22(h: Holder22): String = h.topProp.ping22()\n"
     "\n"
     "fun nestedLocal22(): String {\n"
     "    val x: Outer22.X22 = Outer22.X22()\n"
     "    return x.ping22()\n"
     "}\n"
     "\n"
     "fun topLocal22(): String {\n"
     "    val x: X22 = X22()\n"
     "    return x.ping22()\n"
     "}\n"
     "\n"
     "fun nestedCtor22(): String = Outer22.X22().ping22()\n"
     "\n"
     "fun topCtor22(): String = X22().ping22()\n"},
};

static int kts_flat_run(int filler, KtsCheck check) {
    KtsIndex ix;
    if (kts_index_files(&ix, KTS_FLAT_FILES, sizeof(KTS_FLAT_FILES) / sizeof(KTS_FLAT_FILES[0]),
                        filler) != 0) {
        printf("\n  indexing the twin fixture failed\n");
        kts_close(&ix);
        return 0;
    }
    int ok = check(&ix);
    kts_close(&ix);
    return ok;
}

/* No engine edge crosses from one X22 to the other: a receiver declared as the
 * nested class never reaches a method of the top-level class, nor the other
 * way round, and only22 on a nested receiver never reaches the top-level
 * class's only22. The engine answers topOnly22 and abstains at the others;
 * the name chain draws those as main does. Every edge is printed. No rule of
 * this change is reverted for a red check here: the test pins an abstention
 * that the shared key p22.X22 forces (the engine's answer cannot tell the
 * two classes apart, so none is drawn), not a rule this change adds. */
/* Every engine CALLS edge of the twin fixture, whatever its callee: a caller
 * on the nested side (its name begins with "nested", or inner22) reaches no
 * node of the top-level X22, a caller on the top-level side (its name begins
 * with "top") none of the nested one. */
static int kts_expect_no_twin_crossing(KtsIndex *ix) {
    const char *sql = "SELECT s.name, t.qualified_name, json_extract(e.properties,'$.strategy') "
                      "FROM edges e JOIN nodes s ON s.id = e.source_id "
                      "JOIN nodes t ON t.id = e.target_id WHERE e.type = 'CALLS'";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return 0;
    }
    int ok = 1;
    while (sqlite3_step(st) == SQLITE_ROW) {
        const char *caller = (const char *)sqlite3_column_text(st, 0);
        const char *target = (const char *)sqlite3_column_text(st, 1);
        const char *strategy = (const char *)sqlite3_column_text(st, 2);
        if (!caller || !target || !strategy || strncmp(strategy, "lsp_", 4) != 0) {
            continue;
        }
        bool nested_side = strncmp(caller, "nested", 6) == 0 || strcmp(caller, "inner22") == 0;
        bool top_side = strncmp(caller, "top", 3) == 0;
        if ((nested_side && strstr(target, "p22.X22.X22")) ||
            (top_side && strstr(target, "p22.Outer22.X22"))) {
            printf("\n  twins: engine edge %s -> %s [%s] crosses", caller, target, strategy);
            ok = 0;
        }
    }
    sqlite3_finalize(st);
    return ok;
}

static int kts_check_flattened_twins(KtsIndex *ix) {
    static const char *const nested[] = {"nestedParam22", "nestedProp22", "nestedLocal22",
                                         "nestedCtor22", "inner22"};
    static const char *const top[] = {"topParam22", "topProp22", "topLocal22", "topCtor22"};
    int ok = 1;
    for (size_t i = 0; i < sizeof(nested) / sizeof(nested[0]); i++) {
        ok &= kts_expect_no_engine_to(ix, nested[i], "ping22", "p22.X22.X22.");
    }
    for (size_t i = 0; i < sizeof(top) / sizeof(top[0]); i++) {
        ok &= kts_expect_no_engine_to(ix, top[i], "ping22", "p22.Outer22.X22.");
    }
    ok &= kts_expect_no_engine_to(ix, "nestedOnly22", "only22", "p22.X22.X22.");
    ok &= kts_expect_no_engine_to(ix, "topOnly22", "only22", "p22.Base22.");
    /* The partner: only the top-level X22 declares only22, so the engine
     * answers topOnly22 (kotlinc: p22.X22.only22); this fails when it answers
     * nothing. */
    ok &= kts_expect_engine(ix, "topOnly22", "only22", "p22.X22.X22.only22");
    /* The constructor calls: `X22()` is the top-level class, `Outer22.X22()`
     * the nested one. */
    ok &= kts_expect_no_engine_to(ix, "topCtor22", "X22", "p22.Outer22.X22");
    ok &= kts_expect_no_engine_to(ix, "topLocal22", "X22", "p22.Outer22.X22");
    ok &= kts_expect_no_engine_to(ix, "nestedCtor22", "X22", "p22.X22.X22");
    ok &= kts_expect_no_engine_to(ix, "nestedLocal22", "X22", "p22.X22.X22");
    /* A constructor call of each twin in the file that declares the nested
     * one (kotlinc 2.2.20): inside Outer22 `X22()` is the nested class, at
     * the file's top level the top-level one. */
    ok &= kts_expect_no_engine_to(ix, "nestedInCtor22", "X22", "p22.X22.X22");
    ok &= kts_expect_no_engine_to(ix, "nestedInCtor22", "ping22", "p22.X22.X22.");
    ok &= kts_expect_no_engine_to(ix, "topSameFileCtor22", "X22", "p22.Outer22.X22");
    ok &= kts_expect_no_engine_to(ix, "topSameFileCtor22", "ping22", "p22.Outer22.X22.");
    ok &= kts_expect_no_twin_crossing(ix);
    static const char *const all[][2] = {
        {"nestedParam22", "ping22"},     {"nestedProp22", "ping22"},
        {"nestedLocal22", "ping22"},     {"nestedCtor22", "ping22"},
        {"inner22", "ping22"},           {"topParam22", "ping22"},
        {"topProp22", "ping22"},         {"topLocal22", "ping22"},
        {"topCtor22", "ping22"},         {"nestedOnly22", "only22"},
        {"topOnly22", "only22"},         {"topCtor22", "X22"},
        {"topLocal22", "X22"},           {"nestedCtor22", "X22"},
        {"nestedLocal22", "X22"},        {"nestedInCtor22", "X22"},
        {"nestedInCtor22", "ping22"},    {"topSameFileCtor22", "X22"},
        {"topSameFileCtor22", "ping22"}};
    for (size_t i = 0; i < sizeof(all) / sizeof(all[0]); i++) {
        char got[4096];
        int n = kts_targets(ix, all[i][0], all[i][1], got, sizeof(got));
        printf("\n  twins %s -> %s (%d):\n%s", all[i][0], all[i][1], n, got);
    }
    return ok;
}

TEST(kotlin_type_scope_flattened_twins_sequential) {
    ASSERT_TRUE(kts_flat_run(0, kts_check_flattened_twins));
    PASS();
}

TEST(kotlin_type_scope_flattened_twins_parallel) {
    ASSERT_TRUE(kts_flat_run(60, kts_check_flattened_twins));
    PASS();
}

/* ── A classifier of the classes around a use beats an explicit import ──── */

static int kts_files_run(const KtsFile *files, size_t count, int filler, KtsCheck check) {
    KtsIndex ix;
    if (kts_index_files(&ix, files, count, filler) != 0) {
        printf("\n  indexing the fixture failed\n");
        kts_close(&ix);
        return 0;
    }
    int ok = check(&ix);
    kts_close(&ix);
    return ok;
}

/* Every CALLS edge of each (caller, leaf), printed. */
static void kts_print_edges(KtsIndex *ix, const char *tag, const char *const (*pairs)[2], size_t n) {
    for (size_t i = 0; i < n; i++) {
        char got[4096];
        int count = kts_targets(ix, pairs[i][0], pairs[i][1], got, sizeof(got));
        printf("\n  %s %s -> %s (%d):\n%s", tag, pairs[i][0], pairs[i][1], count, got);
    }
}

#define KTS_FILES_ROUTES(name, files, check)                                                    \
    TEST(kotlin_type_scope_##name##_sequential) {                                               \
        ASSERT_TRUE(kts_files_run(files, sizeof(files) / sizeof(files[0]), 0, check));          \
        PASS();                                                                                 \
    }                                                                                           \
    TEST(kotlin_type_scope_##name##_parallel) {                                                 \
        ASSERT_TRUE(kts_files_run(files, sizeof(files) / sizeof(files[0]), 60, check));         \
        PASS();                                                                                 \
    }

/* kotlinc 2.2.20 (compiled with a main and run; each method returns its QN):
 * inside Outer2b the nested X2b shadows `import r2b.X2b`, and inside Sub2b the
 * Y2b its base (declared in the same file) nests shadows `import r2b.Y2b`:
 * run2b, loc2b and sub2b print o2b.NA2b.tail2. top2b, with no class around
 * the call, prints r2b.RA2b.tail2. Each ping2b has a twin of the same
 * `Class.method` tail, which the join cannot place, so the next call's tail2
 * shows which class the engine picked. */
static const KtsFile KTS_NESTED_FILES[] = {
    {"src/main/kotlin/r2b/RA2b.kt",
     "package r2b\n"
     "\n"
     "class RA2b {\n"
     "    fun tail2(): String = \"r2b.RA2b.tail2\"\n"
     "}\n"},
    {"src/main/kotlin/r2b/X2b.kt",
     "package r2b\n"
     "\n"
     "class X2b {\n"
     "    fun ping2b(): RA2b = RA2b()\n"
     "}\n"},
    {"src/main/kotlin/o2b/NA2b.kt",
     "package o2b\n"
     "\n"
     "class NA2b {\n"
     "    fun tail2(): String = \"o2b.NA2b.tail2\"\n"
     "}\n"},
    {"src/main/kotlin/o2b/Outer2b.kt",
     "package o2b\n"
     "\n"
     "import r2b.X2b\n"
     "\n"
     "class Outer2b {\n"
     "    class X2b {\n"
     "        fun ping2b(): NA2b = NA2b()\n"
     "    }\n"
     "\n"
     "    fun run2b(): String = X2b().ping2b().tail2()\n"
     "\n"
     "    fun loc2b(): String {\n"
     "        val x: X2b = X2b()\n"
     "        return x.ping2b().tail2()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2b/Top2b.kt",
     "package o2b\n"
     "\n"
     "import r2b.X2b\n"
     "\n"
     "fun top2b(): String = X2b().ping2b().tail2()\n"},
    {"src/main/kotlin/r2b/Y2b.kt",
     "package r2b\n"
     "\n"
     "class Y2b {\n"
     "    fun ping2b(): RA2b = RA2b()\n"
     "}\n"},
    {"src/main/kotlin/o2b/Sub2b.kt",
     "package o2b\n"
     "\n"
     "import r2b.Y2b\n"
     "\n"
     "open class Base2b {\n"
     "    class Y2b {\n"
     "        fun ping2b(): NA2b = NA2b()\n"
     "    }\n"
     "}\n"
     "\n"
     "class Sub2b : Base2b() {\n"
     "    fun sub2b(): String = Y2b().ping2b().tail2()\n"
     "}\n"},
};

static int kts_check_nested_beats_import(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2b", "tail2"}, {"loc2b", "tail2"},
                                           {"sub2b", "tail2"}, {"top2b", "tail2"}};
    kts_print_edges(ix, "nested", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_engine(ix, "run2b", "tail2", "o2b.NA2b.NA2b.tail2");
    ok &= kts_expect_engine(ix, "loc2b", "tail2", "o2b.NA2b.NA2b.tail2");
    /* Inherited from a base declared in the same file. */
    ok &= kts_expect_engine(ix, "sub2b", "tail2", "o2b.NA2b.NA2b.tail2");
    /* The partner: no class around the call declares X2b, so the import binds
     * it. */
    ok &= kts_expect_engine(ix, "top2b", "tail2", "r2b.RA2b.RA2b.tail2");
    return ok;
}

KTS_FILES_ROUTES(nested_beats_import, KTS_NESTED_FILES, kts_check_nested_beats_import)

/* Nested classes used inside their outer class (kotlinc 2.2.20: each method
 * returns its own name, javap shows the member bound): a method through a
 * local beside another nested class's property of the method's name
 * (useA2q), a method of a unique name (useW2q), a private nested data class
 * built through its secondary constructor (useC2q). Main answers each by
 * the engine; the nested class's name must be the QN its members are
 * registered under, on the file's own run as on the cross run. */
static const KtsFile KTS_NESTED_LOCAL_FILES[] = {
    {"src/main/kotlin/q2q/Holder2q.kt",
     "package q2q\n"
     "\n"
     "class Holder2q {\n"
     "    fun useA2q(): String {\n"
     "        val p = P2q()\n"
     "        return p.a(3)\n"
     "    }\n"
     "\n"
     "    fun useW2q(): String {\n"
     "        val w = W2q()\n"
     "        return w.writeW2q(1)\n"
     "    }\n"
     "\n"
     "    fun useC2q(): String {\n"
     "        val c = C2q(\"x\")\n"
     "        return c.show2q()\n"
     "    }\n"
     "\n"
     "    class P2q {\n"
     "        fun a(x: Int): String = \"q2q.Holder2q.P2q.a\"\n"
     "    }\n"
     "\n"
     "    class R2q {\n"
     "        val a: String = \"q2q.Holder2q.R2q.a\"\n"
     "    }\n"
     "\n"
     "    class W2q {\n"
     "        fun writeW2q(x: Int): String = \"q2q.Holder2q.W2q.writeW2q\"\n"
     "    }\n"
     "\n"
     "    private data class C2q(val v: String, val w: Int) {\n"
     "        constructor(v: String) : this(v, 0)\n"
     "\n"
     "        fun show2q(): String = \"q2q.Holder2q.C2q.show2q\"\n"
     "    }\n"
     "}\n"},
};

static int kts_check_nested_local(KtsIndex *ix) {
    static const char *const pairs[][2] = {
        {"useA2q", "a"}, {"useW2q", "writeW2q"}, {"useC2q", "C2q"}, {"useC2q", "show2q"}};
    kts_print_edges(ix, "local", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_engine(ix, "useA2q", "a", "q2q.Holder2q.P2q.a");
    ok &= kts_expect_engine(ix, "useW2q", "writeW2q", "q2q.Holder2q.W2q.writeW2q");
    ok &= kts_expect_engine(ix, "useC2q", "C2q", "q2q.Holder2q.C2q.C2q");
    ok &= kts_expect_engine(ix, "useC2q", "show2q", "q2q.Holder2q.C2q.show2q");
    return ok;
}

KTS_FILES_ROUTES(nested_local_members, KTS_NESTED_LOCAL_FILES, kts_check_nested_local)

#define KTS_OUTER2R_SOURCE                    \
    "package o2r\n"                           \
    "\n"                                      \
    "import r2r.X2r\n"                        \
    "\n"                                      \
    "class Outer2r {\n"                       \
    "    fun in2r(): String {\n"              \
    "        val x = X2r()\n"                 \
    "        return x.ping2r().tail2r()\n"    \
    "    }\n"                                 \
    "\n"                                      \
    "    class X2r {\n"                       \
    "        fun ping2r(): NA2r = NA2r()\n"   \
    "    }\n"                                 \
    "}\n"                                     \
    "\n"                                      \
    "fun out2r(): String {\n"                 \
    "    val x = X2r()\n"                     \
    "    return x.ping2r().tail2r()\n"        \
    "}\n"

/* A nested class and an imported class of one name (kotlinc 2.2.20: in2r,
 * inside Outer2r, prints o2r.NA2r.tail2r through the nested X2r; out2r, a
 * top-level function of the same file, prints r2r.RA2r.tail2r through the
 * import). Main draws both by suffix_match, out2r to the nested class's. */
static const KtsFile KTS_NESTED_IMPORT_FILES[] = {
    {"src/main/kotlin/r2r/RA2r.kt",
     "package r2r\n"
     "\n"
     "class RA2r {\n"
     "    fun tail2r(): String = \"r2r.RA2r.tail2r\"\n"
     "}\n"},
    {"src/main/kotlin/r2r/X2r.kt",
     "package r2r\n"
     "\n"
     "class X2r {\n"
     "    fun ping2r(): RA2r = RA2r()\n"
     "}\n"},
    {"src/main/kotlin/o2r/NA2r.kt",
     "package o2r\n"
     "\n"
     "class NA2r {\n"
     "    fun tail2r(): String = \"o2r.NA2r.tail2r\"\n"
     "}\n"},
    {"src/main/kotlin/o2r/Outer2r.kt", KTS_OUTER2R_SOURCE},
};

/* ping2r has a twin of the same `Class.method` tail, which the join cannot
 * place (main and this change draw it by suffix_match); the next call's
 * tail2r shows which class the engine picked. */
static int kts_check_nested_import(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"in2r", "tail2r"}, {"out2r", "tail2r"}};
    kts_print_edges(ix, "nestimp", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_engine(ix, "in2r", "tail2r", "o2r.NA2r.NA2r.tail2r");
    ok &= kts_expect_engine(ix, "out2r", "tail2r", "r2r.RA2r.RA2r.tail2r");
    return ok;
}

KTS_FILES_ROUTES(nested_import_inside_outside, KTS_NESTED_IMPORT_FILES, kts_check_nested_import)

/* The same file on its own run (the extractor's, no cross registry), whose
 * rows the cross run's are joined with. Inside Outer2r the run answers the
 * nested X2r's ping2r and emits it under the graph's QN (the file module,
 * then X2r), the node exactly, so the join compares it with the cross run's
 * row as one target; outside it, never the nested class. */
TEST(kotlin_type_scope_nested_import_own_run) {
    CBMFileResult *r =
        cbm_extract_file(KTS_OUTER2R_SOURCE, (int)strlen(KTS_OUTER2R_SOURCE), CBM_LANG_KOTLIN,
                         "ktsown", "src/main/kotlin/o2r/Outer2r.kt", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    const char *in_callee = NULL;
    const char *out_callee = NULL;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        printf("\n  own run: %s -> %s [%s]", rc->caller_qn ? rc->caller_qn : "-",
               rc->callee_qn ? rc->callee_qn : "-", rc->strategy ? rc->strategy : "-");
        bool ping = rc->callee_qn && kts_ends_with(rc->callee_qn, ".ping2r");
        if (ping && rc->caller_qn && kts_ends_with(rc->caller_qn, ".in2r")) {
            in_callee = rc->callee_qn;
        }
        if (ping && rc->caller_qn && kts_ends_with(rc->caller_qn, ".out2r")) {
            out_callee = rc->callee_qn;
        }
    }
    printf("\n");
    bool in_ok = in_callee && strcmp(in_callee, "ktsown.src.main.kotlin.o2r.Outer2r.X2r.ping2r") == 0;
    bool out_ok = !out_callee || strncmp(out_callee, "r2r.", 4) == 0;
    cbm_free_result(r);
    ASSERT_TRUE(in_ok);
    ASSERT_TRUE(out_ok);
    PASS();
}

#define KTS_TREE2S_SOURCE                                                \
    "package s2s\n"                                                      \
    "\n"                                                                 \
    "class Tree2s<K, V> {\n"                                             \
    "    class Node2s<K, V> {\n"                                         \
    "        @JvmField\n"                                                \
    "        var left2s: Node2s<K, V>? = null\n"                         \
    "\n"                                                                 \
    "        @JvmField\n"                                                \
    "        var right2s: Node2s<K, V>? = null\n"                        \
    "\n"                                                                 \
    "        fun last2s(): String = \"s2s.Tree2s.Node2s.last2s\"\n"      \
    "\n"                                                                 \
    "        fun first2s(): String = \"s2s.Tree2s.Node2s.first2s\"\n"    \
    "    }\n"                                                            \
    "\n"                                                                 \
    "    fun direct2s(node: Node2s<K, V>): String = node.last2s()\n"     \
    "\n"                                                                 \
    "    fun field2s(node: Node2s<K, V>): String = node.left2s!!.last2s()\n" \
    "\n"                                                                 \
    "    fun pick2s(node: Node2s<K, V>): String {\n"                     \
    "        var left = node.left2s\n"                                   \
    "        var right = node.right2s\n"                                 \
    "        if (left != null && right != null) {\n"                     \
    "            return left.last2s() + \" \" + right.first2s()\n"       \
    "        }\n"                                                        \
    "        return \"\"\n"                                              \
    "    }\n"                                                            \
    "}\n"

/* The file's own run answers what its own overlay registers: a method of the
 * nested class it declares, called on a parameter typed by that class. The
 * run emits the answer under the graph's QN of the method (the file module,
 * then the class, then the method), the node exactly. */
static int kts_own_run_answers(const char *rel, const char *module) {
    CBMFileResult *r = cbm_extract_file(KTS_TREE2S_SOURCE, (int)strlen(KTS_TREE2S_SOURCE),
                                        CBM_LANG_KOTLIN, "ktsown", rel, 0, NULL, NULL);
    if (!r) {
        return 0;
    }
    static const char *const want[][2] = {{"direct2s", "last2s"}};
    int ok = 1;
    for (size_t w = 0; w < sizeof(want) / sizeof(want[0]); w++) {
        char exact[512];
        snprintf(exact, sizeof(exact), "%s.Node2s.%s", module, want[w][1]);
        int found = 0;
        for (int i = 0; i < r->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[i];
            if (rc->caller_qn && kts_ends_with(rc->caller_qn, want[w][0]) && rc->callee_qn &&
                strcmp(rc->callee_qn, exact) == 0) {
                found++;
            }
        }
        if (found == 0) {
            printf("\n  own run of %s: no answer %s -> %s", rel, want[w][0], exact);
            ok = 0;
        }
    }
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        printf("\n  own run: %s -> %s [%s] %u:%u", rc->caller_qn ? rc->caller_qn : "-",
               rc->callee_qn ? rc->callee_qn : "-", rc->strategy ? rc->strategy : "-",
               rc->site_start_byte, rc->site_end_byte);
    }
    printf("\n");
    cbm_free_result(r);
    return ok;
}

TEST(kotlin_type_scope_nested_self_field_own_run) {
    ASSERT_TRUE(kts_own_run_answers("src/main/kotlin/s2s/Tree2s.kt",
                                    "ktsown.src.main.kotlin.s2s.Tree2s"));
    /* A layout some projects use: Kotlin sources under src/main/java. */
    ASSERT_TRUE(kts_own_run_answers("src/main/java/s2s/Tree2s.kt",
                                    "ktsown.src.main.java.s2s.Tree2s"));
    PASS();
}

static const KtsFile KTS_NESTED_SELF_FILES[] = {
    {"src/main/kotlin/s2s/Tree2s.kt", KTS_TREE2S_SOURCE},
};

/* The same file with Kotlin sources under src/main/java. */
static const KtsFile KTS_NESTED_SELF_JAVA_DIR_FILES[] = {
    {"src/main/java/s2s/Tree2s.kt", KTS_TREE2S_SOURCE},
};

/* Exactly one CALLS edge for (caller, leaf), to a node whose QN ends with
 * `.<want>` (any source root); drawn by the engine when `engine`, else by any
 * strategy. */
static int kts_expect_one_to(KtsIndex *ix, const char *caller, const char *leaf, const char *want,
                             bool engine) {
    char got[4096];
    int n = kts_targets(ix, caller, leaf, got, sizeof(got));
    char line[1024];
    snprintf(line, sizeof(line), ".%s|%s", want, engine ? "lsp_" : "");
    if (n == 1 && (strstr(got, line) || strncmp(got, line + 1, strlen(line) - 1) == 0)) {
        return 1;
    }
    printf("\n  %s -> %s: want one %sedge to ...%s, have %d:\n%s", caller, leaf,
           engine ? "engine " : "", want, n, got);
    return 0;
}

/* kotlinc 2.2.20 binds all four calls to Tree2s.Node2s. The call on the
 * parameter (direct2s) is answered by both runs: the file's own run under its
 * overlay's nested QN, emitted as the graph's QN, the cross run under
 * s2s.Node2s; one target, one engine edge (two spellings that each reach the
 * node only through its Node2s.last2s tail dropped it). The three calls
 * through the fields get no engine answer on main, on this change or before
 * it: a cross run has no declared type for those properties, and the own run
 * types the fields before its overlay holds the class (Known limits); each
 * reaches the right method by name, and no engine edge reaches another. */
static int kts_check_nested_self(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"direct2s", "last2s"},
                                           {"field2s", "last2s"},
                                           {"pick2s", "last2s"},
                                           {"pick2s", "first2s"}};
    kts_print_edges(ix, "self", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_one_to(ix, "direct2s", "last2s", "s2s.Tree2s.Node2s.last2s", true);
    ok &= kts_expect_one_to(ix, "field2s", "last2s", "s2s.Tree2s.Node2s.last2s", false);
    ok &= kts_expect_one_to(ix, "pick2s", "last2s", "s2s.Tree2s.Node2s.last2s", false);
    ok &= kts_expect_one_to(ix, "pick2s", "first2s", "s2s.Tree2s.Node2s.first2s", false);
    return ok;
}

KTS_FILES_ROUTES(nested_self_field, KTS_NESTED_SELF_FILES, kts_check_nested_self)
KTS_FILES_ROUTES(nested_self_field_java_dir, KTS_NESTED_SELF_JAVA_DIR_FILES, kts_check_nested_self)

/* The same shape as a tree map class of a real project has it: the file
 * imports its own nested class by name, so the file's own run types the
 * fields through the import, as its overlay holds the class
 * (s2t.Tree2t.Node2t). kotlinc 2.2.20 binds all four calls to Tree2t.Node2t. */
#define KTS_TREE2T_SOURCE                                                \
    "package s2t\n"                                                      \
    "\n"                                                                 \
    "import s2t.Tree2t.Node2t\n"                                         \
    "\n"                                                                 \
    "class Tree2t<K, V> {\n"                                             \
    "    class Node2t<K, V> {\n"                                         \
    "        @JvmField\n"                                                \
    "        var left2t: Node2t<K, V>? = null\n"                         \
    "\n"                                                                 \
    "        @JvmField\n"                                                \
    "        var right2t: Node2t<K, V>? = null\n"                        \
    "\n"                                                                 \
    "        fun last2t(): String = \"s2t.Tree2t.Node2t.last2t\"\n"      \
    "\n"                                                                 \
    "        fun first2t(): String = \"s2t.Tree2t.Node2t.first2t\"\n"    \
    "    }\n"                                                            \
    "\n"                                                                 \
    "    fun direct2t(node: Node2t<K, V>): String = node.last2t()\n"     \
    "\n"                                                                 \
    "    fun field2t(node: Node2t<K, V>): String = node.left2t!!.last2t()\n" \
    "\n"                                                                 \
    "    fun pick2t(node: Node2t<K, V>): String {\n"                     \
    "        var left = node.left2t\n"                                   \
    "        var right = node.right2t\n"                                 \
    "        if (left != null && right != null) {\n"                     \
    "            return left.last2t() + \" \" + right.first2t()\n"       \
    "        }\n"                                                        \
    "        return \"\"\n"                                              \
    "    }\n"                                                            \
    "}\n"

/* The file's own run answers all four calls of the imported shape, each under
 * the graph's QN of the method; a run that names the nested class by a QN its
 * overlay does not hold answers none of them. */
TEST(kotlin_type_scope_nested_self_import_own_run) {
    CBMFileResult *r =
        cbm_extract_file(KTS_TREE2T_SOURCE, (int)strlen(KTS_TREE2T_SOURCE), CBM_LANG_KOTLIN,
                         "ktsown", "src/main/kotlin/s2t/Tree2t.kt", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    static const char *const want[][2] = {{"direct2t", "last2t"},
                                          {"field2t", "last2t"},
                                          {"pick2t", "last2t"},
                                          {"pick2t", "first2t"}};
    int ok = 1;
    for (size_t w = 0; w < sizeof(want) / sizeof(want[0]); w++) {
        char exact[256];
        snprintf(exact, sizeof(exact), "ktsown.src.main.kotlin.s2t.Tree2t.Node2t.%s", want[w][1]);
        int found = 0;
        for (int i = 0; i < r->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[i];
            found += rc->caller_qn && kts_ends_with(rc->caller_qn, want[w][0]) && rc->callee_qn &&
                     strcmp(rc->callee_qn, exact) == 0;
        }
        if (!found) {
            printf("\n  own run: no answer %s -> %s", want[w][0], exact);
            ok = 0;
        }
    }
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        printf("\n  own run: %s -> %s [%s]", rc->caller_qn ? rc->caller_qn : "-",
               rc->callee_qn ? rc->callee_qn : "-", rc->strategy ? rc->strategy : "-");
    }
    printf("\n");
    cbm_free_result(r);
    ASSERT_TRUE(ok);
    PASS();
}

static const KtsFile KTS_NESTED_SELF_IMPORT_FILES[] = {
    {"src/main/kotlin/s2t/Tree2t.kt", KTS_TREE2T_SOURCE},
};

/* All four calls by the engine: the file's own run answers each (it types the
 * fields through the import); the cross run answers the call on the
 * parameter, and its row and the own run's name one target. */
static int kts_check_nested_self_import(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"direct2t", "last2t"},
                                           {"field2t", "last2t"},
                                           {"pick2t", "last2t"},
                                           {"pick2t", "first2t"}};
    kts_print_edges(ix, "self-import", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_one_to(ix, "direct2t", "last2t", "s2t.Tree2t.Node2t.last2t", true);
    ok &= kts_expect_one_to(ix, "field2t", "last2t", "s2t.Tree2t.Node2t.last2t", true);
    ok &= kts_expect_one_to(ix, "pick2t", "last2t", "s2t.Tree2t.Node2t.last2t", true);
    ok &= kts_expect_one_to(ix, "pick2t", "first2t", "s2t.Tree2t.Node2t.first2t", true);
    return ok;
}

KTS_FILES_ROUTES(nested_self_import, KTS_NESTED_SELF_IMPORT_FILES, kts_check_nested_self_import)

/* Calls of companion members (kotlinc 2.2.20: nested2u prints
 * c2u.Holder2u.Made2u.Companion.build2u, top2u c2u.Top2u.Companion.create2u,
 * named2u and sib2u, a call inside the named companion,
 * c2u.Holder2u.Named2u.Factory.make2u). The extractor makes no node for the
 * members of an unnamed companion, so a call of one has no target in the
 * graph; another file's class declares methods of the same names, which no
 * engine edge may reach. A named companion's members are definitions. */
static const KtsFile KTS_COMPANION_FILES[] = {
    {"src/main/kotlin/c2u/Holder2u.kt",
     "package c2u\n"
     "\n"
     "class Holder2u {\n"
     "    fun nested2u(): String = Made2u.build2u(1)\n"
     "\n"
     "    fun named2u(): String = Named2u.make2u()\n"
     "\n"
     "    class Made2u {\n"
     "        companion object {\n"
     "            fun build2u(n: Int): String = \"c2u.Holder2u.Made2u.Companion.build2u\"\n"
     "        }\n"
     "    }\n"
     "\n"
     "    class Named2u {\n"
     "        companion object Factory {\n"
     "            fun make2u(): String = \"c2u.Holder2u.Named2u.Factory.make2u\"\n"
     "\n"
     "            fun sib2u(): String = make2u()\n"
     "        }\n"
     "    }\n"
     "}\n"
     "\n"
     "class Top2u {\n"
     "    companion object {\n"
     "        fun create2u(): String = \"c2u.Top2u.Companion.create2u\"\n"
     "    }\n"
     "}\n"
     "\n"
     "fun top2u(): String = Top2u.create2u()\n"},
    {"src/main/kotlin/d2u/Other2u.kt",
     "package d2u\n"
     "\n"
     "abstract class Other2u {\n"
     "    abstract fun build2u(n: Int): String\n"
     "\n"
     "    abstract fun create2u(): String\n"
     "\n"
     "    abstract fun make2u(): String\n"
     "}\n"},
};

static int kts_check_companion(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"nested2u", "build2u"},
                                           {"top2u", "create2u"},
                                           {"named2u", "make2u"},
                                           {"sib2u", "make2u"}};
    kts_print_edges(ix, "companion", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_no_engine_to(ix, "nested2u", "build2u", "d2u.Other2u.");
    ok &= kts_expect_no_engine_to(ix, "top2u", "create2u", "d2u.Other2u.");
    ok &= kts_expect_no_engine_to(ix, "named2u", "make2u", "d2u.Other2u.");
    ok &= kts_expect_no_engine_to(ix, "sib2u", "make2u", "d2u.Other2u.");
    return ok;
}

KTS_FILES_ROUTES(companion_member_without_node, KTS_COMPANION_FILES, kts_check_companion)

/* `super.m()` (kotlinc 2.2.20 binds each call as the assertions say; every
 * class in its own file except k1q's three). The walk from the class `super`
 * names (`super<T>`: T) meets each type declaring `m`. None or one: the
 * member lookup's answer. Two or more: one override chain (the same proven
 * types and vararg-ness; defaults not compared) answers its nearest
 * declaration; otherwise the call's arguments (a trailing lambda counts, a
 * spread only fills a vararg) pick the one declarer that takes them with
 * every parameter but a vararg passed (kotlinc rejects a super call that
 * leaves a default to fill), or, between declarers of equal types, the
 * nearest that takes them without a vararg. A declarer of unknown shape (a
 * Java declaration), a bare type name (a type parameter may hide behind it),
 * a chain the call does not fit and a walk deeper than the engine holds
 * leave no answer; no engine edge reaches a declaration kotlinc does not
 * bind. */
static const KtsFile KTS_SUPER_FILES[] = {
    {"src/main/kotlin/k1a/A1a.kt",
     "package k1a\n"
     "\n"
     "open class A1a {\n"
     "    open fun m1a(): String = \"k1a.A1a.m1a\"\n"
     "}\n"},
    {"src/main/kotlin/k1a/B1a.kt",
     "package k1a\n"
     "\n"
     "open class B1a : A1a() {\n"
     "    override fun m1a(): String = \"k1a.B1a.m1a\"\n"
     "\n"
     "    fun viaB1a(): String = super.m1a()\n"
     "}\n"},
    {"src/main/kotlin/k1a/C1a.kt",
     "package k1a\n"
     "\n"
     "class C1a : B1a() {\n"
     "    override fun m1a(): String = \"k1a.C1a.m1a\"\n"
     "\n"
     "    fun viaC1a(): String = super.m1a()\n"
     "}\n"},
    {"src/main/kotlin/k1b/A1b.kt",
     "package k1b\n"
     "\n"
     "open class A1b {\n"
     "    open fun m1b(x: Int): String = \"k1b.A1b.m1b\"\n"
     "}\n"},
    {"src/main/kotlin/k1b/B1b.kt",
     "package k1b\n"
     "\n"
     "open class B1b : A1b() {\n"
     "    open fun m1b(x: String): String = \"k1b.B1b.m1b\"\n"
     "}\n"},
    {"src/main/kotlin/k1b/C1b.kt",
     "package k1b\n"
     "\n"
     "class C1b : B1b() {\n"
     "    fun one1b(): String = super.m1b(1)\n"
     "\n"
     "    fun two1b(): String = super.m1b(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1c/A1c.kt",
     "package k1c\n"
     "\n"
     "open class A1c {\n"
     "    open fun m1c(x: Int): String = \"k1c.A1c.m1c\"\n"
     "}\n"},
    {"src/main/kotlin/k1c/B1c.kt",
     "package k1c\n"
     "\n"
     "open class B1c : A1c() {\n"
     "    open fun m1c(x: Int, y: Int): String = \"k1c.B1c.m1c\"\n"
     "}\n"},
    {"src/main/kotlin/k1c/C1c.kt",
     "package k1c\n"
     "\n"
     "class C1c : B1c() {\n"
     "    fun one1c(): String = super.m1c(1)\n"
     "\n"
     "    fun two1c(): String = super.m1c(1, 2)\n"
     "}\n"},
    {"src/main/kotlin/k1d/I1d.kt",
     "package k1d\n"
     "\n"
     "interface I1d {\n"
     "    fun m1d(): String = \"k1d.I1d.m1d\"\n"
     "}\n"},
    {"src/main/kotlin/k1d/A1d.kt",
     "package k1d\n"
     "\n"
     "open class A1d : I1d {\n"
     "    override fun m1d(): String = \"k1d.A1d.m1d\"\n"
     "}\n"},
    {"src/main/kotlin/k1d/C1d.kt",
     "package k1d\n"
     "\n"
     "class C1d : A1d() {\n"
     "    fun via1d(): String = super.m1d()\n"
     "}\n"},
    {"src/main/kotlin/k1e/A1e.kt",
     "package k1e\n"
     "\n"
     "open class A1e {\n"
     "    open fun m1e(s: String, flag: Boolean = false): String = \"k1e.A1e.m1e\"\n"
     "}\n"},
    {"src/main/kotlin/k1e/B1e.kt",
     "package k1e\n"
     "\n"
     "open class B1e : A1e() {\n"
     "    open fun m1e(x: Int): String = \"k1e.B1e.m1e\"\n"
     "}\n"},
    {"src/main/kotlin/k1e/C1e.kt",
     "package k1e\n"
     "\n"
     "class C1e : B1e() {\n"
     "    fun call1e(): String = super.m1e(\"s\", false)\n"
     "\n"
     "    fun int1e(): String = super.m1e(1)\n"
     "}\n"},
    {"src/main/kotlin/k1f/A1f.kt",
     "package k1f\n"
     "\n"
     "open class A1f {\n"
     "    open fun m1f(vararg xs: Int): String = \"k1f.A1f.m1f\"\n"
     "}\n"},
    {"src/main/kotlin/k1f/B1f.kt",
     "package k1f\n"
     "\n"
     "open class B1f : A1f() {\n"
     "    open fun m1f(x: String): String = \"k1f.B1f.m1f\"\n"
     "}\n"},
    {"src/main/kotlin/k1f/C1f.kt",
     "package k1f\n"
     "\n"
     "class C1f : B1f() {\n"
     "    fun many1f(): String = super.m1f(1, 2)\n"
     "\n"
     "    fun one1f(): String = super.m1f(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1g/A1g.kt",
     "package k1g\n"
     "\n"
     "open class A1g {\n"
     "    open fun m1g(x: Int, f: () -> String): String = \"k1g.A1g.m1g\"\n"
     "}\n"},
    {"src/main/kotlin/k1g/B1g.kt",
     "package k1g\n"
     "\n"
     "open class B1g : A1g() {\n"
     "    open fun m1g(x: Int): String = \"k1g.B1g.m1g\"\n"
     "}\n"},
    {"src/main/kotlin/k1g/C1g.kt",
     "package k1g\n"
     "\n"
     "class C1g : B1g() {\n"
     "    fun lam1g(): String = super.m1g(1) { \"x\" }\n"
     "\n"
     "    fun one1g(): String = super.m1g(1)\n"
     "}\n"},
    {"src/main/kotlin/k1h/I1h.kt",
     "package k1h\n"
     "\n"
     "interface I1h {\n"
     "    fun m1h(): String = \"k1h.I1h.m1h\"\n"
     "}\n"},
    {"src/main/kotlin/k1h/A1h.kt",
     "package k1h\n"
     "\n"
     "open class A1h {\n"
     "    open fun m1h(): String = \"k1h.A1h.m1h\"\n"
     "}\n"},
    {"src/main/kotlin/k1h/C1h.kt",
     "package k1h\n"
     "\n"
     "class C1h : A1h(), I1h {\n"
     "    override fun m1h(): String = \"k1h.C1h.m1h\"\n"
     "\n"
     "    fun viaI1h(): String = super<I1h>.m1h()\n"
     "\n"
     "    fun viaA1h(): String = super<A1h>.m1h()\n"
     "}\n"},
    {"src/main/kotlin/k1i/A1i.kt",
     "package k1i\n"
     "\n"
     "open class A1i {\n"
     "    open fun m1i(): String = \"k1i.A1i.m1i\"\n"
     "}\n"},
    {"src/main/kotlin/k1i/B1i.kt",
     "package k1i\n"
     "\n"
     "open class B1i : A1i() {\n"
     "    fun other1i(): String = \"k1i.B1i.other1i\"\n"
     "}\n"},
    {"src/main/kotlin/k1i/C1i.kt",
     "package k1i\n"
     "\n"
     "class C1i : B1i() {\n"
     "    override fun m1i(): String = \"k1i.C1i.m1i\"\n"
     "\n"
     "    fun via1i(): String = super.m1i()\n"
     "}\n"},
    {"src/main/kotlin/k1j/A1j.kt",
     "package k1j\n"
     "\n"
     "open class A1j {\n"
     "    open fun m1j(vararg xs: Int): String = \"k1j.A1j.m1j\"\n"
     "}\n"},
    {"src/main/kotlin/k1j/B1j.kt",
     "package k1j\n"
     "\n"
     "open class B1j : A1j() {\n"
     "    open fun m1j(x: Int): String = \"k1j.B1j.m1j\"\n"
     "}\n"},
    {"src/main/kotlin/k1j/C1j.kt",
     "package k1j\n"
     "\n"
     "class C1j : B1j() {\n"
     "    fun many1j(): String = super.m1j(1, 2)\n"
     "\n"
     "    fun one1j(): String = super.m1j(1)\n"
     "}\n"},
    {"src/main/kotlin/k1k/A1k.kt",
     "package k1k\n"
     "\n"
     "open class A1k {\n"
     "    open fun m1k(x: Int, y: Int = 0): String = \"k1k.A1k.m1k\"\n"
     "}\n"},
    {"src/main/kotlin/k1k/B1k.kt",
     "package k1k\n"
     "\n"
     "open class B1k : A1k() {\n"
     "    override fun m1k(x: Int, y: Int): String = \"k1k.B1k.m1k\"\n"
     "}\n"},
    {"src/main/kotlin/k1k/C1k.kt",
     "package k1k\n"
     "\n"
     "class C1k : B1k() {\n"
     "    override fun m1k(x: Int, y: Int): String = \"k1k.C1k.m1k\"\n"
     "\n"
     "    fun full1k(): String = super.m1k(1, 2)\n"
     "}\n"},
    {"src/main/kotlin/k1l/A1l.kt",
     "package k1l\n"
     "\n"
     "open class A1l {\n"
     "    open fun m1l(x: Int): String = \"k1l.A1l.m1l\"\n"
     "}\n"},
    {"src/main/kotlin/k1l/B1l.kt",
     "package k1l\n"
     "\n"
     "open class B1l : A1l() {\n"
     "    open fun m1l(vararg xs: Int): String = \"k1l.B1l.m1l\"\n"
     "}\n"},
    {"src/main/kotlin/k1l/C1l.kt",
     "package k1l\n"
     "\n"
     "class C1l : B1l() {\n"
     "    fun one1l(): String = super.m1l(1)\n"
     "}\n"},
    {"src/main/java/k1m/J1m.java",
     "package k1m;\n"
     "\n"
     "public class J1m {\n"
     "    public String m1m(String... xs) {\n"
     "        return \"k1m.J1m.m1m\";\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/k1m/K1m.kt",
     "package k1m\n"
     "\n"
     "open class K1m : J1m() {\n"
     "    open fun m1m(x: String): String = \"k1m.K1m.m1m\"\n"
     "}\n"},
    {"src/main/kotlin/k1m/C1m.kt",
     "package k1m\n"
     "\n"
     "class C1m : K1m() {\n"
     "    fun two1m(): String = super.m1m(\"a\", \"b\")\n"
     "\n"
     "    fun one1m(): String = super.m1m(\"a\")\n"
     "}\n"},
    {"src/main/kotlin/k1n/A1n.kt",
     "package k1n\n"
     "\n"
     "open class A1n {\n"
     "    open fun m1n(): String = \"k1n.A1n.m1n\"\n"
     "}\n"},
    {"src/main/kotlin/k1n/B1n.kt",
     "package k1n\n"
     "\n"
     "open class B1n : A1n() {\n"
     "    open fun m1n(a: Int, b: Int = 0, vararg xs: Int): String = \"k1n.B1n.m1n\"\n"
     "}\n"},
    {"src/main/kotlin/k1n/C1n.kt",
     "package k1n\n"
     "\n"
     "class C1n : B1n() {\n"
     "    fun many1n(): String = super.m1n(1, 2, 3)\n"
     "\n"
     "    fun none1n(): String = super.m1n()\n"
     "}\n"},
    {"src/main/kotlin/k1o/A1o.kt",
     "package k1o\n"
     "\n"
     "open class A1o {\n"
     "    open fun m1o(vararg xs: Int): String = \"k1o.A1o.m1o\"\n"
     "}\n"},
    {"src/main/kotlin/k1o/B1o.kt",
     "package k1o\n"
     "\n"
     "open class B1o : A1o() {\n"
     "    open fun m1o(x: Int): String = \"k1o.B1o.m1o\"\n"
     "}\n"},
    {"src/main/kotlin/k1o/C1o.kt",
     "package k1o\n"
     "\n"
     "class C1o : B1o() {\n"
     "    fun spread1o(arr: IntArray): String = super.m1o(*arr)\n"
     "\n"
     "    fun one1o(): String = super.m1o(5)\n"
     "}\n"},
    {"src/main/kotlin/k1q/Q1q.kt",
     "package k1q\n"
     "\n"
     "open class A1q<T : CharSequence> {\n"
     "    open fun m1q(x: T): String = \"k1q.A1q.m1q\"\n"
     "}\n"
     "\n"
     "open class B1q<T> : A1q<String>() {\n"
     "    fun m1q(x: T): String = \"k1q.B1q.m1q\"\n"
     "}\n"
     "\n"
     "class C1q : B1q<Int>() {\n"
     "    fun call1q(): String = super.m1q(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1r/A1r.kt",
     "package k1r\n"
     "\n"
     "open class A1r<T : CharSequence> {\n"
     "    open fun m1r(x: T): String = \"k1r.A1r.m1r\"\n"
     "}\n"},
    {"src/main/kotlin/k1r/B1r.kt",
     "package k1r\n"
     "\n"
     "open class B1r<T> : A1r<String>() {\n"
     "    fun m1r(x: T): String = \"k1r.B1r.m1r\"\n"
     "}\n"},
    {"src/main/kotlin/k1r/C1r.kt",
     "package k1r\n"
     "\n"
     "class C1r : B1r<Int>() {\n"
     "    fun call1r(): String = super.m1r(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1s/A1s.kt",
     "package k1s\n"
     "\n"
     "open class A1s<T> {\n"
     "    open fun m1s(x: T, y: Int = 0): String = \"k1s.A1s.m1s\"\n"
     "}\n"},
    {"src/main/kotlin/k1s/B1s.kt",
     "package k1s\n"
     "\n"
     "open class B1s : A1s<String>() {\n"
     "    override fun m1s(x: String, y: Int): String = \"k1s.B1s.m1s\"\n"
     "}\n"},
    {"src/main/kotlin/k1s/C1s.kt",
     "package k1s\n"
     "\n"
     "class C1s : B1s() {\n"
     "    fun call1s(): String = super.m1s(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1t/A1t.kt",
     "package k1t\n"
     "\n"
     "open class A1t {\n"
     "    open fun andThen(x: Int, y: Int): String = \"k1t.A1t.andThen\"\n"
     "}\n"},
    {"src/main/kotlin/k1t/B1t.kt",
     "package k1t\n"
     "\n"
     "open class B1t : A1t(), java.util.function.Function<Int, Int> {\n"
     "    override fun apply(t: Int): Int = t\n"
     "\n"
     "    override fun andThen(x: Int, y: Int): String = \"k1t.B1t.andThen\"\n"
     "}\n"},
    {"src/main/kotlin/k1t/C1t.kt",
     "package k1t\n"
     "\n"
     "class C1t : B1t() {\n"
     "    fun call1t(): String =\n"
     "        super.andThen(java.util.function.Function<Int, Int> { it }).apply(1).toString()\n"
     "}\n"},
    {"src/main/kotlin/k1v/X1v.kt",
     "package k1v\n"
     "\n"
     "interface X40 {\n"
     "    fun m1v(x: String): String = \"k1v.X40.m1v\"\n"
     "}\n"
     "\n"
     "open class X39 : X40\n"
     "open class X38 : X39()\n"
     "open class X37 : X38()\n"
     "open class X36 : X37()\n"
     "open class X35 : X36()\n"
     "open class X34 : X35()\n"
     "open class X33 : X34()\n"
     "open class X32 : X33()\n"
     "open class X31 : X32()\n"
     "open class X30 : X31()\n"
     "open class X29 : X30()\n"
     "open class X28 : X29()\n"
     "open class X27 : X28()\n"
     "open class X26 : X27()\n"
     "open class X25 : X26()\n"
     "open class X24 : X25()\n"
     "open class X23 : X24()\n"
     "open class X22 : X23()\n"
     "open class X21 : X22()\n"
     "open class X20 : X21()\n"
     "open class X19 : X20()\n"
     "open class X18 : X19()\n"
     "open class X17 : X18()\n"
     "open class X16 : X17()\n"
     "open class X15 : X16()\n"
     "open class X14 : X15()\n"
     "open class X13 : X14()\n"
     "open class X12 : X13()\n"
     "open class X11 : X12()\n"
     "open class X10 : X11()\n"
     "open class X09 : X10()\n"
     "open class X08 : X09()\n"
     "open class X07 : X08()\n"
     "open class X06 : X07()\n"
     "open class X05 : X06()\n"
     "open class X04 : X05()\n"
     "open class X03 : X04()\n"
     "open class X02 : X03()\n"
     "\n"
     "open class X01 : X02() {\n"
     "    open fun m1v(x: Int): String = \"k1v.X01.m1v\"\n"
     "}\n"},
    {"src/main/kotlin/k1v/B1v.kt",
     "package k1v\n"
     "\n"
     "open class B1v : X01() {\n"
     "    override fun m1v(x: Int): String = \"k1v.B1v.m1v\"\n"
     "}\n"},
    {"src/main/kotlin/k1v/C1v.kt",
     "package k1v\n"
     "\n"
     "class C1v : B1v() {\n"
     "    fun call1v(): String = super.m1v(\"s\")\n"
     "}\n"},
    {"src/main/kotlin/k1x/A1x.kt",
     "package k1x\n"
     "\n"
     "open class A1x {\n"
     "    open fun m1x(x: Int): String = \"k1x.A1x.m1x-Int\"\n"
     "\n"
     "    open fun m1x(x: String): String = \"k1x.A1x.m1x-String\"\n"
     "\n"
     "    open fun m1x(x: Long): String = \"k1x.A1x.m1x-Long\"\n"
     "\n"
     "    open fun m1x(x: Double): String = \"k1x.A1x.m1x-Double\"\n"
     "\n"
     "    open fun m1x(x: Boolean): String = \"k1x.A1x.m1x-Boolean\"\n"
     "}\n"},
    {"src/main/kotlin/k1x/B1x.kt",
     "package k1x\n"
     "\n"
     "fun m1x(x: Int): String = \"k1x.m1x\"\n"
     "\n"
     "class B1x : A1x() {\n"
     "    fun call1x(): String = super.m1x(1)\n"
     "}\n"},
    {"src/main/kotlin/k1y/A1y.kt",
     "package k1y\n"
     "\n"
     "open class A1y {\n"
     "    open fun m1y(): String = \"k1y.A1y.m1y\"\n"
     "}\n"},
    {"src/main/kotlin/k1y/P1y.kt",
     "package k1y\n"
     "\n"
     "open class P1y {\n"
     "    open fun m1y(): String = \"k1y.P1y.m1y\"\n"
     "}\n"},
    {"src/main/kotlin/k1y/Outer1y.kt",
     "package k1y\n"
     "\n"
     "class Outer1y : A1y() {\n"
     "    override fun m1y(): String = \"k1y.Outer1y.m1y\"\n"
     "\n"
     "    inner class Inner1y : P1y() {\n"
     "        override fun m1y(): String = \"k1y.Inner1y.m1y\"\n"
     "\n"
     "        fun outer1y(): String = super@Outer1y.m1y()\n"
     "\n"
     "        fun own1y(): String = super@Inner1y.m1y()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/k1y/Plain1y.kt",
     "package k1y\n"
     "\n"
     "class Plain1y : P1y() {\n"
     "    override fun m1y(): String = \"k1y.Plain1y.m1y\"\n"
     "\n"
     "    fun self1y(): String = super@Plain1y.m1y()\n"
     "\n"
     "    fun plain1y(): String = super.m1y()\n"
     "}\n"},
};

static int kts_check_super(KtsIndex *ix) {
    static const char *const pairs[][2] = {
        {"viaB1a", "m1a"},  {"viaC1a", "m1a"},  {"one1b", "m1b"},   {"two1b", "m1b"},
        {"one1c", "m1c"},   {"two1c", "m1c"},   {"via1d", "m1d"},   {"call1e", "m1e"},
        {"int1e", "m1e"},   {"many1f", "m1f"},  {"one1f", "m1f"},   {"lam1g", "m1g"},
        {"one1g", "m1g"},   {"viaI1h", "m1h"},  {"viaA1h", "m1h"},  {"via1i", "m1i"},
        {"many1j", "m1j"},  {"one1j", "m1j"},   {"full1k", "m1k"},  {"one1l", "m1l"},
        {"two1m", "m1m"},   {"one1m", "m1m"},   {"many1n", "m1n"},  {"none1n", "m1n"},
        {"spread1o", "m1o"}, {"one1o", "m1o"},  {"call1q", "m1q"},  {"call1r", "m1r"},
        {"call1s", "m1s"},   {"call1t", "andThen"}, {"call1v", "m1v"}, {"call1x", "m1x"},
        {"self1y", "m1y"},   {"plain1y", "m1y"}, {"outer1y", "m1y"}, {"own1y", "m1y"}};
    kts_print_edges(ix, "super", pairs, sizeof(pairs) / sizeof(pairs[0]));
    /* One override chain: the nearest declaration (from the middle and the
     * bottom of three levels, through an interface's default, two levels up,
     * and a base whose default the override does not restate). */
    int ok = kts_expect_one_to(ix, "viaB1a", "m1a", "k1a.A1a.A1a.m1a", true);
    ok &= kts_expect_one_to(ix, "viaC1a", "m1a", "k1a.B1a.B1a.m1a", true);
    ok &= kts_expect_one_to(ix, "via1d", "m1d", "k1d.A1d.A1d.m1d", true);
    ok &= kts_expect_one_to(ix, "via1i", "m1i", "k1i.A1i.A1i.m1i", true);
    ok &= kts_expect_one_to(ix, "full1k", "m1k", "k1k.B1k.B1k.m1k", true);
    /* super<T>: the walk starts at T. */
    ok &= kts_expect_one_to(ix, "viaI1h", "m1h", "k1h.I1h.I1h.m1h", true);
    ok &= kts_expect_one_to(ix, "viaA1h", "m1h", "k1h.A1h.A1h.m1h", true);
    /* One declaring type with more registrations of m than the walk keeps
     * (five overloads): the member lookup's answer, A1x's (kotlinc binds
     * A1x.m1x(Int)), not the caller file's top-level m1x the name chain
     * would draw. */
    ok &= kts_expect_one_to(ix, "call1x", "m1x", "k1x.A1x.A1x.m1x", true);
    /* A label naming the class itself is a plain super: kotlinc binds
     * `super@Plain1y.m1y()` (self1y) to P1y.m1y, as the plain call beside
     * it, not the caller's own override the name chain would draw. From an
     * inner class, kotlinc binds the outer label (outer1y) to the outer
     * class's supertype A1y.m1y and the inner one (own1y) to P1y.m1y: no
     * engine edge for either. */
    ok &= kts_expect_one_to(ix, "plain1y", "m1y", "k1y.P1y.P1y.m1y", true);
    ok &= kts_expect_one_to(ix, "self1y", "m1y", "k1y.P1y.P1y.m1y", true);
    ok &= kts_expect_no_engine_to(ix, "outer1y", "m1y", "k1y.");
    ok &= kts_expect_no_engine_to(ix, "own1y", "m1y", "k1y.");
    /* The count picks the one declarer that takes the arguments with every
     * parameter but a vararg passed: a separating count, every parameter of
     * the farther one passed (its default not used), the nearer one where
     * the farther would leave its default to fill, a vararg, a trailing
     * lambda (two arguments), a vararg after a default, a spread. */
    ok &= kts_expect_one_to(ix, "one1c", "m1c", "k1c.A1c.A1c.m1c", true);
    ok &= kts_expect_one_to(ix, "two1c", "m1c", "k1c.B1c.B1c.m1c", true);
    ok &= kts_expect_one_to(ix, "call1e", "m1e", "k1e.A1e.A1e.m1e", true);
    ok &= kts_expect_one_to(ix, "int1e", "m1e", "k1e.B1e.B1e.m1e", true);
    ok &= kts_expect_one_to(ix, "many1f", "m1f", "k1f.A1f.A1f.m1f", true);
    ok &= kts_expect_one_to(ix, "lam1g", "m1g", "k1g.A1g.A1g.m1g", true);
    ok &= kts_expect_one_to(ix, "one1g", "m1g", "k1g.B1g.B1g.m1g", true);
    ok &= kts_expect_one_to(ix, "many1j", "m1j", "k1j.A1j.A1j.m1j", true);
    ok &= kts_expect_one_to(ix, "many1n", "m1n", "k1n.B1n.B1n.m1n", true);
    ok &= kts_expect_one_to(ix, "none1n", "m1n", "k1n.A1n.A1n.m1n", true);
    ok &= kts_expect_one_to(ix, "spread1o", "m1o", "k1o.A1o.A1o.m1o", true);
    /* Equal types, the plain declarer taking the arguments exactly: it wins
     * over the vararg one, nearer or farther. */
    ok &= kts_expect_one_to(ix, "one1j", "m1j", "k1j.B1j.B1j.m1j", true);
    ok &= kts_expect_one_to(ix, "one1l", "m1l", "k1l.A1l.A1l.m1l", true);
    ok &= kts_expect_one_to(ix, "one1o", "m1o", "k1o.B1o.B1o.m1o", true);
    /* No answer: overloads of one count with different types, a Java
     * declarer (its varargs are not recorded), and lists written `T` alike
     * for different types (one file and across files). No engine edge
     * reaches the declaration kotlinc does not bind. */
    ok &= kts_expect_no_engine_to(ix, "one1b", "m1b", "k1b.B1b.");
    ok &= kts_expect_no_engine_to(ix, "two1b", "m1b", "k1b.A1b.");
    ok &= kts_expect_no_engine_to(ix, "one1f", "m1f", "k1f.A1f.");
    ok &= kts_expect_no_engine_to(ix, "two1m", "m1m", "k1m.K1m.");
    ok &= kts_expect_no_engine_to(ix, "one1m", "m1m", "k1m.J1m.");
    ok &= kts_expect_no_engine_to(ix, "call1q", "m1q", "k1q.Q1q.B1q.");
    ok &= kts_expect_no_engine_to(ix, "call1r", "m1r", "k1r.B1r.");
    /* An override that does not restate its base's default, the call
     * leaving it to fill: no declarer takes one argument with every
     * parameter passed, so no engine answer at all. kotlinc rejects the
     * call: "super-calls with default arguments are prohibited. Specify all
     * arguments of 'super.m1s' explicitly." */
    ok &= kts_expect_no_engine_to(ix, "call1s", "m1s", "k1s.");
    /* An override chain the call does not fit (two parameters, one
     * argument), beside a member the index does not see: kotlinc binds
     * java.util.function.Function's default andThen(after) (invokespecial
     * B1t.andThen:(Ljava/util/function/Function;)). No engine edge into the
     * chain. */
    ok &= kts_expect_no_engine_to(ix, "call1t", "andThen", "k1t.");
    /* A walk deeper than the engine holds (32 types) with a declarer beyond
     * it: kotlinc binds X40's m1v(String). Two declarers met and the walk
     * cut short: no engine answer. */
    ok &= kts_expect_no_engine_to(ix, "call1v", "m1v", "k1v.");
    return ok;
}

KTS_FILES_ROUTES(super_chain, KTS_SUPER_FILES, kts_check_super)

/* ── A chain whose head is a value is no package spelling ────────────────── */

/* Exactly one CALLS edge for (caller, leaf): to `want`, by `strategy`. */
static int kts_expect_edge_by(KtsIndex *ix, const char *caller, const char *leaf, const char *want,
                              const char *strategy) {
    char got[4096];
    int n = kts_targets(ix, caller, leaf, got, sizeof(got));
    char line[1024];
    snprintf(line, sizeof(line), "%s|%s\n", want, strategy);
    if (n == 1 && strcmp(got, line) == 0) {
        return 1;
    }
    printf("\n  %s -> %s: want one edge %s, have %d:\n%s", caller, leaf, line, n, got);
    return 0;
}

/* The project has a package a.b (class Q8) and a package it.b (class Q9); the
 * library lib8 (not indexed) has Q8 and Q9 as well. Each file star-imports
 * lib8 and writes a chain `a.b` or `it.b` whose head is a value: a parameter
 * (r8), a local (r8l), a property of the enclosing class (r8p), a top-level
 * property of the package declared in another file (r8t), an explicitly
 * imported property (r8i), a lambda's implicit `it` (r8it). kotlinc 2.2.20
 * (compiled with a main and run): every one binds the library's class
 * (lib8.Q8.go8, lib8.Q9.go9), as s8, which writes no chain, does; t8, whose
 * head `a` is no value, spells the package and prints a.b.Q8.go8. */
static const KtsFile KTS_VALUE_HEAD_FILES[] = {
    {"src/main/kotlin/a/b/Q8.kt",
     "package a.b\n"
     "\n"
     "class Q8 {\n"
     "    fun go8(): String = \"a.b.Q8.go8\"\n"
     "}\n"},
    {"src/main/kotlin/u8/U8.kt",
     "package u8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "class Box8 {\n"
     "    val b: Int = 1\n"
     "}\n"
     "\n"
     "fun r8(a: Box8): String {\n"
     "    val n = a.b\n"
     "    val q: Q8 = Q8()\n"
     "    return q.go8() + n\n"
     "}\n"},
    {"src/main/kotlin/v8/V8.kt",
     "package v8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "fun s8(): String {\n"
     "    val q: Q8 = Q8()\n"
     "    return q.go8()\n"
     "}\n"},
    {"src/main/kotlin/u8/U8l.kt",
     "package u8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "fun r8l(): String {\n"
     "    val a = Box8()\n"
     "    val n = a.b\n"
     "    val q: Q8 = Q8()\n"
     "    return q.go8() + n\n"
     "}\n"},
    {"src/main/kotlin/u8/U8p.kt",
     "package u8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "class Holder8 {\n"
     "    val a: Box8 = Box8()\n"
     "\n"
     "    fun r8p(): String {\n"
     "        val n = a.b\n"
     "        val q: Q8 = Q8()\n"
     "        return q.go8() + n\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/u8/U8v.kt",
     "package u8\n"
     "\n"
     "val a: Box8 = Box8()\n"},
    {"src/main/kotlin/u8/U8t.kt",
     "package u8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "fun r8t(): String {\n"
     "    val n = a.b\n"
     "    val q: Q8 = Q8()\n"
     "    return q.go8() + n\n"
     "}\n"},
    {"src/main/kotlin/u8i/U8i.kt",
     "package u8i\n"
     "\n"
     "import lib8.*\n"
     "import u8.a\n"
     "\n"
     "fun r8i(): String {\n"
     "    val n = a.b\n"
     "    val q: Q8 = Q8()\n"
     "    return q.go8() + n\n"
     "}\n"},
    {"src/main/kotlin/it/b/Q9.kt",
     "package it.b\n"
     "\n"
     "class Q9 {\n"
     "    fun go9(): String = \"it.b.Q9.go9\"\n"
     "}\n"},
    {"src/main/kotlin/u8/U8it.kt",
     "package u8\n"
     "\n"
     "import lib8.*\n"
     "\n"
     "fun r8it(): String {\n"
     "    var n = 0\n"
     "    listOf(Box8()).forEach { n += it.b }\n"
     "    val q: Q9 = Q9()\n"
     "    return q.go9() + n\n"
     "}\n"},
    {"src/main/kotlin/w8/W8.kt",
     "package w8\n"
     "\n"
     "fun t8(): String = a.b.Q8().go8()\n"},
};

/* A value-headed chain widens no view, so the engine abstains and the edge of
 * the name resolution stands alone, as on main (unique_name to the project's
 * class of that name: the library's class is not indexed). Where the chain
 * spells the package (t8), the engine answers. */
static int kts_check_value_head(KtsIndex *ix) {
    static const char *const callers[] = {"r8", "s8", "r8l", "r8p", "r8t", "r8i"};
    int ok = 1;
    for (size_t i = 0; i < sizeof(callers) / sizeof(callers[0]); i++) {
        ok &= kts_expect_edge_by(ix, callers[i], "go8", "a.b.Q8.Q8.go8", "unique_name");
    }
    ok &= kts_expect_edge_by(ix, "r8it", "go9", "it.b.Q9.Q9.go9", "unique_name");
    ok &= kts_expect_engine(ix, "t8", "go8", "a.b.Q8.Q8.go8");
    return ok;
}

KTS_FILES_ROUTES(value_head_chain, KTS_VALUE_HEAD_FILES, kts_check_value_head)

/* The set of top-level properties fails closed: when its key block cannot be
 * allocated (the memory core's realloc fault, the first allocation of its
 * class in the index build), every chain head counts as a value, so no chain
 * admits a package. */
TEST(kotlin_type_scope_value_head_set_fails_closed) {
    CBMLSPDef defs[2];
    memset(defs, 0, sizeof(defs));
    defs[0].qualified_name = "u8.a";
    defs[0].short_name = "a";
    defs[0].label = "Variable";
    defs[0].lang = CBM_LANG_KOTLIN;
    defs[0].namespace_name = "u8";
    defs[0].def_module_qn = "p.src.main.kotlin.u8.U8v";
    defs[1].qualified_name = "u8.Box8";
    defs[1].short_name = "Box8";
    defs[1].label = "Class";
    defs[1].lang = CBM_LANG_KOTLIN;
    defs[1].namespace_name = "u8";
    defs[1].def_module_qn = "p.src.main.kotlin.u8.U8";
    CBMModuleDefIndex *whole = cbm_pxc_build_module_def_index(defs, 2);
    ASSERT_NOT_NULL(whole);
    bool a_whole = cbm_pxc_test_kt_package_value(whole, "u8", "a");
    bool b_whole = cbm_pxc_test_kt_package_value(whole, "u8", "b");
    cbm_pxc_free_module_def_index(whole);
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_RESOLVE);
    CBMModuleDefIndex *partial = cbm_pxc_build_module_def_index(defs, 2);
    bool injected = cbm_mem_test_reset_realloc_failure();
    ASSERT_NOT_NULL(partial);
    bool b_partial = cbm_pxc_test_kt_package_value(partial, "u8", "b");
    cbm_pxc_free_module_def_index(partial);
    printf("  whole: a %d, b %d; key block failed %d: b %d\n", (int)a_whole, (int)b_whole,
           (int)injected, (int)b_partial);
    ASSERT_TRUE(a_whole);
    ASSERT_FALSE(b_whole);
    ASSERT_TRUE(injected);
    ASSERT_TRUE(b_partial);
    PASS();
}

/* ── Inherited across files: the JVM member walk Java uses ───────────────── */

/* kotlinc 2.2.20 (compiled with a main and run): Sub2c's base, declared in
 * another file and package, nests X2c, which beats `import r2c.X2c` inside
 * Sub2c (run2c and loc2c print p2c.NA2c.tail2c); top2c, with no class around
 * the call, prints r2c.RA2c.tail2c. */
static const KtsFile KTS_INHERIT_FILES[] = {
    {"src/main/kotlin/r2c/RA2c.kt",
     "package r2c\n"
     "\n"
     "class RA2c {\n"
     "    fun tail2c(): String = \"r2c.RA2c.tail2c\"\n"
     "}\n"},
    {"src/main/kotlin/r2c/X2c.kt",
     "package r2c\n"
     "\n"
     "class X2c {\n"
     "    fun ping2c(): RA2c = RA2c()\n"
     "}\n"},
    {"src/main/kotlin/p2c/NA2c.kt",
     "package p2c\n"
     "\n"
     "class NA2c {\n"
     "    fun tail2c(): String = \"p2c.NA2c.tail2c\"\n"
     "}\n"},
    {"src/main/kotlin/p2c/Base2c.kt",
     "package p2c\n"
     "\n"
     "open class Base2c {\n"
     "    class X2c {\n"
     "        fun ping2c(): NA2c = NA2c()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2c/Sub2c.kt",
     "package o2c\n"
     "\n"
     "import p2c.Base2c\n"
     "import r2c.X2c\n"
     "\n"
     "class Sub2c : Base2c() {\n"
     "    fun run2c(): String = X2c().ping2c().tail2c()\n"
     "\n"
     "    fun loc2c(): String {\n"
     "        val x: X2c = X2c()\n"
     "        return x.ping2c().tail2c()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2c/Top2c.kt",
     "package o2c\n"
     "\n"
     "import r2c.X2c\n"
     "\n"
     "fun top2c(): String = X2c().ping2c().tail2c()\n"},
};

/* A library base (lib2d, not indexed) nests X2d (kotlinc: run2d prints
 * lib2d.LibTail2d.tail2d). Rule (ii): the walk cannot read the library, and
 * the import's answer stands, possible. */
static const KtsFile KTS_INHERIT_LIB_FILES[] = {
    {"src/main/kotlin/r2d/RA2d.kt",
     "package r2d\n"
     "\n"
     "class RA2d {\n"
     "    fun tail2d(): String = \"r2d.RA2d.tail2d\"\n"
     "}\n"},
    {"src/main/kotlin/r2d/X2d.kt",
     "package r2d\n"
     "\n"
     "class X2d {\n"
     "    fun ping2d(): RA2d = RA2d()\n"
     "}\n"},
    {"src/main/kotlin/o2d/Sub2d.kt",
     "package o2d\n"
     "\n"
     "import lib2d.LibBase2d\n"
     "import r2d.X2d\n"
     "\n"
     "class Sub2d : LibBase2d() {\n"
     "    fun run2d(): String = X2d().ping2d().tail2d()\n"
     "}\n"},
};

/* A base whose backticked name is no Java type-name spelling (`Base-2e`;
 * kotlinc: run2e prints o2e.NA2e.tail2e): the index holds it, and the walk
 * reads its member X2e. */
static const KtsFile KTS_INHERIT_BACKTICK_FILES[] = {
    {"src/main/kotlin/r2e/RA2e.kt",
     "package r2e\n"
     "\n"
     "class RA2e {\n"
     "    fun tail2e(): String = \"r2e.RA2e.tail2e\"\n"
     "}\n"},
    {"src/main/kotlin/r2e/X2e.kt",
     "package r2e\n"
     "\n"
     "class X2e {\n"
     "    fun ping2e(): RA2e = RA2e()\n"
     "}\n"},
    {"src/main/kotlin/o2e/NA2e.kt",
     "package o2e\n"
     "\n"
     "class NA2e {\n"
     "    fun tail2e(): String = \"o2e.NA2e.tail2e\"\n"
     "}\n"},
    {"src/main/kotlin/o2e/Base2e.kt",
     "package o2e\n"
     "\n"
     "open class `Base-2e` {\n"
     "    class X2e {\n"
     "        fun ping2e(): NA2e = NA2e()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2e/Sub2e.kt",
     "package o2e\n"
     "\n"
     "import r2e.X2e\n"
     "\n"
     "class Sub2e : `Base-2e`() {\n"
     "    fun run2e(): String = X2e().ping2e().tail2e()\n"
     "}\n"},
};

/* A base in a vendor/ directory below the Kotlin source root, which is a
 * package there (#2661), so the index holds it (kotlinc: run2f prints
 * p2f.NA2f.tail2f): the walk reads its member X2f. */
static const KtsFile KTS_INHERIT_VENDOR_PACKAGE_FILES[] = {
    {"src/main/kotlin/r2f/RA2f.kt",
     "package r2f\n"
     "\n"
     "class RA2f {\n"
     "    fun tail2f(): String = \"r2f.RA2f.tail2f\"\n"
     "}\n"},
    {"src/main/kotlin/r2f/X2f.kt",
     "package r2f\n"
     "\n"
     "class X2f {\n"
     "    fun ping2f(): RA2f = RA2f()\n"
     "}\n"},
    {"src/main/kotlin/p2f/NA2f.kt",
     "package p2f\n"
     "\n"
     "class NA2f {\n"
     "    fun tail2f(): String = \"p2f.NA2f.tail2f\"\n"
     "}\n"},
    {"src/main/kotlin/vendor/p2f/Base2f.kt",
     "package p2f\n"
     "\n"
     "open class Base2f {\n"
     "    class X2f {\n"
     "        fun ping2f(): NA2f = NA2f()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2f/Sub2f.kt",
     "package o2f\n"
     "\n"
     "import p2f.Base2f\n"
     "import r2f.X2f\n"
     "\n"
     "class Sub2f : Base2f() {\n"
     "    fun run2f(): String = X2f().ping2f().tail2f()\n"
     "}\n"},
};

/* A base spelled as no type name (`Base-2k`) whose file the index skips
 * (src/vendor/ lies beside the Kotlin source root, no package; kotlinc:
 * run2k prints o2k.NA2k.tail2k). Rule (i): the walk cannot tell whether it
 * declares X2k, and the engine gives no answer. */
static const KtsFile KTS_INHERIT_UNREAD_FILES[] = {
    {"src/main/kotlin/r2k/RA2k.kt",
     "package r2k\n"
     "\n"
     "class RA2k {\n"
     "    fun tail2k(): String = \"r2k.RA2k.tail2k\"\n"
     "}\n"},
    {"src/main/kotlin/r2k/X2k.kt",
     "package r2k\n"
     "\n"
     "class X2k {\n"
     "    fun ping2k(): RA2k = RA2k()\n"
     "}\n"},
    {"src/main/kotlin/o2k/NA2k.kt",
     "package o2k\n"
     "\n"
     "class NA2k {\n"
     "    fun tail2k(): String = \"o2k.NA2k.tail2k\"\n"
     "}\n"},
    {"src/vendor/o2k/Base2k.kt",
     "package o2k\n"
     "\n"
     "open class `Base-2k` {\n"
     "    class X2k {\n"
     "        fun ping2k(): NA2k = NA2k()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2k/Sub2k.kt",
     "package o2k\n"
     "\n"
     "import r2k.X2k\n"
     "\n"
     "class Sub2k : `Base-2k`() {\n"
     "    fun run2k(): String = X2k().ping2k().tail2k()\n"
     "}\n"},
};

/* A base of a project package (p2l: the index holds NA2l) whose file the
 * index skips (src/vendor/; kotlinc: run2l prints p2l.NA2l.tail2l). Rule
 * (ii): the import's answer stands, possible. */
static const KtsFile KTS_INHERIT_SKIPPED_FILES[] = {
    {"src/main/kotlin/r2l/RA2l.kt",
     "package r2l\n"
     "\n"
     "class RA2l {\n"
     "    fun tail2l(): String = \"r2l.RA2l.tail2l\"\n"
     "}\n"},
    {"src/main/kotlin/r2l/X2l.kt",
     "package r2l\n"
     "\n"
     "class X2l {\n"
     "    fun ping2l(): RA2l = RA2l()\n"
     "}\n"},
    {"src/main/kotlin/p2l/NA2l.kt",
     "package p2l\n"
     "\n"
     "class NA2l {\n"
     "    fun tail2l(): String = \"p2l.NA2l.tail2l\"\n"
     "}\n"},
    {"src/vendor/p2l/Base2l.kt",
     "package p2l\n"
     "\n"
     "open class Base2l {\n"
     "    class X2l {\n"
     "        fun ping2l(): NA2l = NA2l()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2l/Sub2l.kt",
     "package o2l\n"
     "\n"
     "import p2l.Base2l\n"
     "import r2l.X2l\n"
     "\n"
     "class Sub2l : Base2l() {\n"
     "    fun run2l(): String = X2l().ping2l().tail2l()\n"
     "}\n"},
};

/* Two modules declare q9.Sub9 (kotlinc, one module at a time: run9a prints
 * q9.NA9.tail9, its base Base9 nesting X9; run9b prints r9.RA9.tail9, the
 * import binding X9). One run indexes both: the walk's memos are each file's,
 * so the second file walks its own class and does not take the first one's
 * answer for the same class QN and name. */
static const KtsFile KTS_INHERIT_MEMO_FILES[] = {
    {"c/src/main/kotlin/r9/RA9.kt",
     "package r9\n"
     "\n"
     "class RA9 {\n"
     "    fun tail9(): String = \"r9.RA9.tail9\"\n"
     "}\n"},
    {"c/src/main/kotlin/r9/X9.kt",
     "package r9\n"
     "\n"
     "class X9 {\n"
     "    fun ping9(): RA9 = RA9()\n"
     "}\n"},
    {"a/src/main/kotlin/q9/Sub9.kt",
     "package q9\n"
     "\n"
     "import r9.X9\n"
     "\n"
     "open class Base9 {\n"
     "    class X9 {\n"
     "        fun ping9(): NA9 = NA9()\n"
     "    }\n"
     "}\n"
     "\n"
     "class NA9 {\n"
     "    fun tail9(): String = \"q9.NA9.tail9\"\n"
     "}\n"
     "\n"
     "class Sub9 : Base9() {\n"
     "    fun run9a(): String = X9().ping9().tail9()\n"
     "}\n"},
    {"b/src/main/kotlin/q9/Sub9.kt",
     "package q9\n"
     "\n"
     "import r9.X9\n"
     "\n"
     "class Sub9 {\n"
     "    fun run9b(): String = X9().ping9().tail9()\n"
     "}\n"},
};

static int kts_check_inherit(KtsIndex *ix) {
    static const char *const pairs[][2] = {
        {"run2c", "tail2c"}, {"loc2c", "tail2c"}, {"top2c", "tail2c"}};
    kts_print_edges(ix, "inherit", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_engine(ix, "run2c", "tail2c", "p2c.NA2c.NA2c.tail2c");
    ok &= kts_expect_engine(ix, "loc2c", "tail2c", "p2c.NA2c.NA2c.tail2c");
    /* The mirror: no class around top2c declares or inherits X2c. */
    ok &= kts_expect_engine(ix, "top2c", "tail2c", "r2c.RA2c.RA2c.tail2c");
    return ok;
}

/* Rule (ii), a library base: the import's answer stands, possible. */
static int kts_check_inherit_library(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2d", "tail2d"}};
    kts_print_edges(ix, "library", pairs, sizeof(pairs) / sizeof(pairs[0]));
    return kts_expect_engine(ix, "run2d", "tail2d", "r2d.RA2d.RA2d.tail2d");
}

static int kts_check_inherit_backtick(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2e", "tail2e"}};
    kts_print_edges(ix, "backtick", pairs, sizeof(pairs) / sizeof(pairs[0]));
    return kts_expect_engine(ix, "run2e", "tail2e", "o2e.NA2e.NA2e.tail2e");
}

static int kts_check_inherit_vendor_package(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2f", "tail2f"}};
    kts_print_edges(ix, "vendorpkg", pairs, sizeof(pairs) / sizeof(pairs[0]));
    return kts_expect_engine(ix, "run2f", "tail2f", "p2f.NA2f.NA2f.tail2f");
}

/* Rule (i), a base spelled as no type name the index does not hold: no
 * engine answer. */
static int kts_check_inherit_unread(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2k", "tail2k"}};
    kts_print_edges(ix, "unread", pairs, sizeof(pairs) / sizeof(pairs[0]));
    return kts_expect_no_engine_to(ix, "run2k", "tail2k", ".");
}

/* Rule (ii), a base the index skips in a project package: the import's
 * answer stands, possible. */
static int kts_check_inherit_skipped(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run2l", "tail2l"}};
    kts_print_edges(ix, "skipped", pairs, sizeof(pairs) / sizeof(pairs[0]));
    return kts_expect_engine(ix, "run2l", "tail2l", "r2l.RA2l.RA2l.tail2l");
}

static int kts_check_inherit_memo(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run9a", "tail9"}, {"run9b", "tail9"}};
    kts_print_edges(ix, "memo", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_engine(ix, "run9a", "tail9", "q9.Sub9.NA9.tail9");
    ok &= kts_expect_engine(ix, "run9b", "tail9", "r9.RA9.RA9.tail9");
    return ok;
}

KTS_FILES_ROUTES(inherited_member_beats_import, KTS_INHERIT_FILES, kts_check_inherit)
KTS_FILES_ROUTES(inherited_library_base_possible, KTS_INHERIT_LIB_FILES, kts_check_inherit_library)
KTS_FILES_ROUTES(inherited_unread_base_withheld, KTS_INHERIT_UNREAD_FILES, kts_check_inherit_unread)
KTS_FILES_ROUTES(inherited_skipped_base_possible, KTS_INHERIT_SKIPPED_FILES,
                 kts_check_inherit_skipped)
KTS_FILES_ROUTES(inherited_memo_per_file, KTS_INHERIT_MEMO_FILES, kts_check_inherit_memo)
KTS_FILES_ROUTES(inherited_backticked_base, KTS_INHERIT_BACKTICK_FILES, kts_check_inherit_backtick)
KTS_FILES_ROUTES(inherited_vendor_package_base, KTS_INHERIT_VENDOR_PACKAGE_FILES,
                 kts_check_inherit_vendor_package)

/* Two modules declare q10.Sub10 (kotlinc, one module at a time: run10a and
 * run10b print r10.Help10.h10). Module a's extends a base spelled as no type
 * name (`Base-10`) whose file the index skips (src/vendor/), so on a cross
 * run the name Help10, which no type declares as a member, gets no engine
 * answer inside it (rule i); module b's extends nothing and its import
 * answers. The unseen memo is each file's: the second file does not take the
 * first one's verdict for the same class QN. */
static const KtsFile KTS_INHERIT_UNSEEN_MEMO_FILES[] = {
    {"c/src/main/kotlin/r10/Help10.kt",
     "package r10\n"
     "\n"
     "class Help10 {\n"
     "    fun h10(): String = \"r10.Help10.h10\"\n"
     "}\n"},
    {"a/src/vendor/q10/Base10.kt",
     "package q10\n"
     "\n"
     "open class `Base-10`\n"},
    {"a/src/main/kotlin/q10/Sub10.kt",
     "package q10\n"
     "\n"
     "import r10.Help10\n"
     "\n"
     "class Sub10 : `Base-10`() {\n"
     "    fun run10a(): String = Help10().h10()\n"
     "}\n"},
    {"b/src/main/kotlin/q10/Sub10.kt",
     "package q10\n"
     "\n"
     "import r10.Help10\n"
     "\n"
     "class Sub10 {\n"
     "    fun run10b(): String = Help10().h10()\n"
     "}\n"},
};

static int kts_check_inherit_unseen_memo(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"run10a", "h10"}, {"run10b", "h10"}};
    kts_print_edges(ix, "unseen", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_no_engine_to(ix, "run10a", "h10", ".");
    ok &= kts_expect_engine(ix, "run10b", "h10", "r10.Help10.Help10.h10");
    return ok;
}

KTS_FILES_ROUTES(inherited_unseen_memo_per_file, KTS_INHERIT_UNSEEN_MEMO_FILES,
                 kts_check_inherit_unseen_memo)

/* Which classifiers of a base its subclass in another file sees over an
 * import of the same name (kotlinc 2.2.20, compiled with a main and run): a
 * class local to a method (L2i), to an init block (I2i) or to a property
 * initializer's lambda (P2i), and one in the base's companion object (C2i),
 * are no members of the base: useL2i, useI2i, useP2i and useC2i print
 * r2i.RA2i.tail2i, the import's. The nested object (O2i), inner class (N2i),
 * nested interface (F2i) and nested enum (E2i) are, as is a nest written on
 * one line (Q2j): those print p2i.NA2i.tail2i. */
static const KtsFile KTS_INHERIT_KINDS_FILES[] = {
    {"src/main/kotlin/r2i/Imp2i.kt",
     "package r2i\n"
     "\n"
     "class RA2i {\n"
     "    fun tail2i(): String = \"r2i.RA2i.tail2i\"\n"
     "}\n"
     "\n"
     "class L2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "class I2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "class P2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "class C2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "object O2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "class N2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "interface F2i {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "enum class E2i {\n"
     "    A;\n"
     "\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"
     "\n"
     "class Q2j {\n"
     "    fun ping2i(): RA2i = RA2i()\n"
     "}\n"},
    {"src/main/kotlin/p2i/Base2i.kt",
     "package p2i\n"
     "\n"
     "class NA2i {\n"
     "    fun tail2i(): String = \"p2i.NA2i.tail2i\"\n"
     "}\n"
     "\n"
     "open class Base2i {\n"
     "    fun local2i(): String {\n"
     "        class L2i {\n"
     "            fun ping2i(): NA2i = NA2i()\n"
     "        }\n"
     "        return L2i().ping2i().tail2i()\n"
     "    }\n"
     "\n"
     "    init {\n"
     "        class I2i {\n"
     "            fun ping2i(): NA2i = NA2i()\n"
     "        }\n"
     "        I2i().ping2i()\n"
     "    }\n"
     "\n"
     "    val prop2i: () -> String = {\n"
     "        class P2i {\n"
     "            fun ping2i(): NA2i = NA2i()\n"
     "        }\n"
     "        P2i().ping2i().tail2i()\n"
     "    }\n"
     "\n"
     "    companion object {\n"
     "        class C2i {\n"
     "            fun ping2i(): NA2i = NA2i()\n"
     "        }\n"
     "    }\n"
     "\n"
     "    object O2i {\n"
     "        fun ping2i(): NA2i = NA2i()\n"
     "    }\n"
     "\n"
     "    inner class N2i {\n"
     "        fun ping2i(): NA2i = NA2i()\n"
     "    }\n"
     "\n"
     "    interface F2i {\n"
     "        fun ping2i(): NA2i = NA2i()\n"
     "    }\n"
     "\n"
     "    enum class E2i {\n"
     "        A;\n"
     "\n"
     "        fun ping2i(): NA2i = NA2i()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/p2j/Base2j.kt",
     "package p2j\n"
     "\n"
     "import p2i.NA2i\n"
     "\n"
     "open class Base2j { class Q2j { fun ping2i(): NA2i = NA2i() } }\n"},
    {"src/main/kotlin/o2i/Sub2i.kt",
     "package o2i\n"
     "\n"
     "import p2i.Base2i\n"
     "import r2i.C2i\n"
     "import r2i.E2i\n"
     "import r2i.F2i\n"
     "import r2i.I2i\n"
     "import r2i.L2i\n"
     "import r2i.N2i\n"
     "import r2i.O2i\n"
     "import r2i.P2i\n"
     "\n"
     "class Sub2i : Base2i() {\n"
     "    fun useL2i(): String = L2i().ping2i().tail2i()\n"
     "\n"
     "    fun useI2i(): String = I2i().ping2i().tail2i()\n"
     "\n"
     "    fun useP2i(): String = P2i().ping2i().tail2i()\n"
     "\n"
     "    fun useC2i(): String = C2i().ping2i().tail2i()\n"
     "\n"
     "    fun useO2i(o: O2i): String = o.ping2i().tail2i()\n"
     "\n"
     "    fun useN2i(): String = N2i().ping2i().tail2i()\n"
     "\n"
     "    fun useF2i(f: F2i): String = f.ping2i().tail2i()\n"
     "\n"
     "    fun useE2i(e: E2i): String = e.ping2i().tail2i()\n"
     "}\n"},
    {"src/main/kotlin/o2i/Sub2j.kt",
     "package o2i\n"
     "\n"
     "import p2j.Base2j\n"
     "import r2i.Q2j\n"
     "\n"
     "class Sub2j : Base2j() {\n"
     "    fun useQ2j(): String = Q2j().ping2i().tail2i()\n"
     "}\n"},
};

static int kts_check_inherit_kinds(KtsIndex *ix) {
    static const char *const imported[] = {"useL2i", "useI2i", "useP2i", "useC2i"};
    /* useE2i is printed, not checked: the extractor reads no Kotlin enum
     * body's functions as the enum's methods, so e.ping2i() has no engine
     * answer whichever E2i the name binds. */
    static const char *const members[] = {"useO2i", "useN2i", "useF2i"};
    static const char *const pairs[][2] = {
        {"useL2i", "tail2i"}, {"useI2i", "tail2i"}, {"useP2i", "tail2i"},
        {"useC2i", "tail2i"}, {"useO2i", "tail2i"}, {"useN2i", "tail2i"},
        {"useF2i", "tail2i"}, {"useE2i", "tail2i"}, {"useQ2j", "tail2i"}};
    kts_print_edges(ix, "kinds", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = 1;
    for (size_t i = 0; i < sizeof(imported) / sizeof(imported[0]); i++) {
        ok &= kts_expect_engine(ix, imported[i], "tail2i", "r2i.Imp2i.RA2i.tail2i");
    }
    for (size_t i = 0; i < sizeof(members) / sizeof(members[0]); i++) {
        ok &= kts_expect_engine(ix, members[i], "tail2i", "p2i.Base2i.NA2i.tail2i");
    }
    return ok;
}

KTS_FILES_ROUTES(inherited_member_kinds, KTS_INHERIT_KINDS_FILES, kts_check_inherit_kinds)

/* A base the parser breaks (kotlinc 2.2.20: useQ2p and useQ2q print
 * p2p.NA2p.tail2p, each base's member Q2 beating the import).
 * tree-sitter-kotlin parses Base2p, a nest written on one line, only
 * partially: the class comes back from the recovery with no owner, so its
 * member types are not all listed, and the walk meets Base2p as a type it
 * cannot see. No engine answer: main's edge (suffix_match) stands alone.
 * Base2q, the same base over several lines, is the control: the engine
 * answers. */
static const KtsFile KTS_INHERIT_PARSE_FILES[] = {
    {"src/main/kotlin/r2p/Imp2p.kt",
     "package r2p\n"
     "\n"
     "class RA2p {\n"
     "    fun tail2p(): String = \"r2p.RA2p.tail2p\"\n"
     "}\n"
     "\n"
     "class Q2p {\n"
     "    fun ping2p(): RA2p = RA2p()\n"
     "}\n"
     "\n"
     "class Q2q {\n"
     "    fun ping2p(): RA2p = RA2p()\n"
     "}\n"},
    {"src/main/kotlin/p2p/NA2p.kt",
     "package p2p\n"
     "\n"
     "class NA2p {\n"
     "    fun tail2p(): String = \"p2p.NA2p.tail2p\"\n"
     "}\n"},
    {"src/main/kotlin/p2p/Base2p.kt",
     "package p2p\n"
     "\n"
     "open class Base2p { class Q2p { fun ping2p(): NA2p = NA2p() } }\n"},
    {"src/main/kotlin/p2p/Base2q.kt",
     "package p2p\n"
     "\n"
     "open class Base2q {\n"
     "    class Q2q {\n"
     "        fun ping2p(): NA2p = NA2p()\n"
     "    }\n"
     "}\n"},
    {"src/main/kotlin/o2p/Sub2p.kt",
     "package o2p\n"
     "\n"
     "import p2p.Base2p\n"
     "import r2p.Q2p\n"
     "\n"
     "class Sub2p : Base2p() {\n"
     "    fun useQ2p(): String = Q2p().ping2p().tail2p()\n"
     "}\n"},
    {"src/main/kotlin/o2p/Sub2q.kt",
     "package o2p\n"
     "\n"
     "import p2p.Base2q\n"
     "import r2p.Q2q\n"
     "\n"
     "class Sub2q : Base2q() {\n"
     "    fun useQ2q(): String = Q2q().ping2p().tail2p()\n"
     "}\n"},
};

static int kts_check_inherit_parse(KtsIndex *ix) {
    static const char *const pairs[][2] = {{"useQ2p", "tail2p"}, {"useQ2q", "tail2p"}};
    kts_print_edges(ix, "parse", pairs, sizeof(pairs) / sizeof(pairs[0]));
    int ok = kts_expect_edge_by(ix, "useQ2p", "tail2p", "p2p.NA2p.NA2p.tail2p", "suffix_match");
    ok &= kts_expect_engine(ix, "useQ2q", "tail2p", "p2p.NA2p.NA2p.tail2p");
    return ok;
}

KTS_FILES_ROUTES(inherited_parse_broken_base_withheld, KTS_INHERIT_PARSE_FILES,
                 kts_check_inherit_parse)

/* One file: `class O : A0()` (an ancestry A0 .. A<d-1> of d classes) holds n
 * nested classes, each with a method declaring a `Help` local. Each local's
 * type name walks the classes around it; the member walk of O's ancestry is
 * kept per (class, name), once. The per-file engine's counted work. */
static uint64_t kts_ladder_work(int n, int d) {
    size_t cap = (size_t)(n + d) * 128 + 1024;
    char *src = malloc(cap);
    if (!src) {
        return 0;
    }
    size_t at = 0;
    at += (size_t)snprintf(src + at, cap - at, "package g\n\nclass Help\n\n");
    for (int i = 0; i < d; i++) {
        if (i + 1 < d) {
            at += (size_t)snprintf(src + at, cap - at, "open class A%d : A%d()\n", i, i + 1);
        } else {
            at += (size_t)snprintf(src + at, cap - at, "open class A%d\n", i);
        }
    }
    at += (size_t)snprintf(src + at, cap - at, "\nclass O : A0() {\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at,
                               "    class N%d {\n        fun m%d() {\n"
                               "            val h: Help = Help()\n        }\n    }\n",
                               i, i);
    }
    at += (size_t)snprintf(src + at, cap - at, "}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r =
        cbm_extract_file(src, (int)at, CBM_LANG_KOTLIN, "g", "src/g/Main.kt", 0, NULL, NULL);
    uint64_t work = cbm_lsp_work_take();
    if (r) {
        cbm_free_result(r);
    }
    free(src);
    return work;
}

/* n nested classes in a class with an ancestry of depth d, both at 1x, 4x,
 * 16x: the counted work grows linearly (one ancestry walk per class and name,
 * not one per resolution). The Kotlin twin of Java's nested-epochs count. */
TEST(kotlin_type_scope_growth_member_walk_ladder) {
    uint64_t w1 = kts_ladder_work(32, 4);
    uint64_t w4 = kts_ladder_work(128, 16);
    uint64_t w16 = kts_ladder_work(512, 64);
    printf("\n  member walk ladder, n/d 32/4, 128/16, 512/64: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* A nested type's owner (its receiver_type) makes it a member type of the
 * outer class, never a method of it: the registry built from the definitions
 * holds the type and the member link, and no method of that name. */
TEST(kotlin_type_scope_nested_owner_is_no_method) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[3];
    memset(defs, 0, sizeof(defs));
    defs[0].qualified_name = "p5.Outer5";
    defs[0].short_name = "Outer5";
    defs[0].label = "Class";
    defs[0].lang = CBM_LANG_KOTLIN;
    defs[0].namespace_name = "p5";
    defs[0].def_module_qn = "r.src.main.kotlin.p5.Outer5";
    defs[1].qualified_name = "p5.Inner5";
    defs[1].short_name = "Inner5";
    defs[1].label = "Class";
    defs[1].lang = CBM_LANG_KOTLIN;
    defs[1].namespace_name = "p5";
    defs[1].def_module_qn = "r.src.main.kotlin.p5.Outer5";
    defs[1].receiver_type = "p5.Outer5";
    defs[2].qualified_name = "p5.Inner5.go5";
    defs[2].short_name = "go5";
    defs[2].label = "Method";
    defs[2].lang = CBM_LANG_KOTLIN;
    defs[2].namespace_name = "p5";
    defs[2].def_module_qn = "r.src.main.kotlin.p5.Outer5";
    defs[2].receiver_type = "p5.Inner5";
    CBMTypeRegistry *reg = cbm_kotlin_build_cross_registry(&arena, defs, 3);
    ASSERT_NOT_NULL(reg);
    bool type = cbm_registry_lookup_type(reg, "p5.Inner5") != NULL;
    bool as_method = cbm_registry_lookup_method(reg, "p5.Outer5", "Inner5") != NULL;
    bool member = cbm_registry_lookup_method(reg, "p5.Inner5", "go5") != NULL;
    cbm_arena_destroy(&arena);
    ASSERT_TRUE(type);
    ASSERT_FALSE(as_method);
    ASSERT_TRUE(member);
    PASS();
}

/* The shared registry is not built when its definition array cannot be
 * allocated (the memory core's realloc fault: the array is the first
 * allocation of its class in the build); each Kotlin file then takes the
 * per-file run. */
TEST(kotlin_type_scope_shared_registry_not_built_without_memory) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[1];
    memset(defs, 0, sizeof(defs));
    defs[0].qualified_name = "p7.Box7";
    defs[0].short_name = "Box7";
    defs[0].label = "Class";
    defs[0].lang = CBM_LANG_KOTLIN;
    defs[0].namespace_name = "p7";
    defs[0].def_module_qn = "r.src.main.kotlin.p7.Box7";
    CBMTypeRegistry *built = cbm_kotlin_build_cross_registry(&arena, defs, 1);
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_RESOLVE);
    CBMTypeRegistry *failed = cbm_kotlin_build_cross_registry(&arena, defs, 1);
    bool injected = cbm_mem_test_reset_realloc_failure();
    cbm_arena_destroy(&arena);
    printf("  built %d; the array's allocation failed %d: built %d\n", built != NULL,
           (int)injected, failed != NULL);
    ASSERT_TRUE(built != NULL);
    ASSERT_TRUE(injected);
    ASSERT_TRUE(failed == NULL);
    PASS();
}

/* ── Incremental edits that declare no new name, on the closure repair ── */

/* An explicit import of java.util.zip.CRC32 added to Own13.kt beside the own
 * package's CRC32 (kotlinc 2.2.20 on the edited text: useOwn13 prints 0, javap
 * java/util/zip/CRC32.getValue): no engine edge reaches the own CRC32. */
static int kts_check_import_edit(KtsIndex *ix) {
    return kts_expect_no_engine_to(ix, "useOwn13", "getValue", "o13.u.Twins13.CRC32");
}

/* Use12w.kt's body names q12.a.Crate12 fully qualified, where it named
 * nothing of q12.a before: q12.a is visible to the file after the edit and
 * fqUse12w binds q12.a.Lid12.lid12 (kotlinc 2.2.20 on the edited text). */
static int kts_check_qualified_edit(KtsIndex *ix) {
    return kts_expect_engine(ix, "fqUse12w", "lid12", "q12.a.Types12.Lid12.lid12");
}

/* Each edit must take the closure repair: a full rebuild would make the
 * equality with a fresh index say nothing about the incremental route. */
TEST(kotlin_type_scope_incremental_explicit_import) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    int ok = kts_incremental_edit_route(
        "src/main/kotlin/o13/u/Own13.kt", "package o13.u\n\nfun useOwn13",
        "package o13.u\n\nimport java.util.zip.CRC32\n\nfun useOwn13", kts_check_import_edit, &route);
    printf("  explicit import added: route %d\n", (int)route);
    ASSERT_TRUE(ok);
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    PASS();
}

TEST(kotlin_type_scope_incremental_qualified_name) {
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    int ok = kts_incremental_edit_route("src/main/kotlin/q12/w/Use12w.kt", "= \"none\"",
                                        "= q12.a.Crate12().open12().lid12()",
                                        kts_check_qualified_edit, &route);
    printf("  fully qualified name written: route %d\n", (int)route);
    ASSERT_TRUE(ok);
    ASSERT_EQ(route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    PASS();
}

SUITE(kotlin_type_scope) {
    RUN_TEST(kotlin_type_scope_null_compare_sequential);
    RUN_TEST(kotlin_type_scope_null_compare_parallel);
    RUN_TEST(kotlin_type_scope_part2_sequential);
    RUN_TEST(kotlin_type_scope_part2_parallel);
    RUN_TEST(kotlin_type_scope_part2_negatives_sequential);
    RUN_TEST(kotlin_type_scope_part2_negatives_parallel);
    RUN_TEST(kotlin_type_scope_incremental_own_function_removed);
    RUN_TEST(kotlin_type_scope_incremental_own_function_added);
    RUN_TEST(kotlin_type_scope_own_package_return_sequential);
    RUN_TEST(kotlin_type_scope_own_package_return_parallel);
    RUN_TEST(kotlin_type_scope_undeclared_return_sequential);
    RUN_TEST(kotlin_type_scope_undeclared_return_parallel);
    RUN_TEST(kotlin_type_scope_incremental_return_added);
    RUN_TEST(kotlin_type_scope_incremental_return_changed);
    RUN_TEST(kotlin_type_scope_incremental_return_removed);
    RUN_TEST(kotlin_type_scope_old_codec_surface_not_reused);
    RUN_TEST(kotlin_type_scope_explicit_import_sequential);
    RUN_TEST(kotlin_type_scope_explicit_import_parallel);
    RUN_TEST(kotlin_type_scope_imported_return_sequential);
    RUN_TEST(kotlin_type_scope_imported_return_parallel);
    RUN_TEST(kotlin_type_scope_star_import_sequential);
    RUN_TEST(kotlin_type_scope_star_import_parallel);
    RUN_TEST(kotlin_type_scope_type_param_sequential);
    RUN_TEST(kotlin_type_scope_type_param_parallel);
    RUN_TEST(kotlin_type_scope_imported_supertype_sequential);
    RUN_TEST(kotlin_type_scope_imported_supertype_parallel);
    RUN_TEST(kotlin_type_scope_super_overload_sequential);
    RUN_TEST(kotlin_type_scope_super_overload_parallel);
    RUN_TEST(kotlin_type_scope_own_name_sequential);
    RUN_TEST(kotlin_type_scope_own_name_parallel);
    RUN_TEST(kotlin_type_scope_qualified_sequential);
    RUN_TEST(kotlin_type_scope_qualified_parallel);
    RUN_TEST(kotlin_type_scope_import_first_sequential);
    RUN_TEST(kotlin_type_scope_import_first_parallel);
    RUN_TEST(kotlin_type_scope_ordered_signature_sequential);
    RUN_TEST(kotlin_type_scope_ordered_signature_parallel);
    RUN_TEST(kotlin_type_scope_parameter_marks_sequential);
    RUN_TEST(kotlin_type_scope_parameter_marks_parallel);
    RUN_TEST(kotlin_type_scope_override_modifier_sequential);
    RUN_TEST(kotlin_type_scope_override_modifier_parallel);
    RUN_TEST(kotlin_type_scope_owner_properties_sequential);
    RUN_TEST(kotlin_type_scope_owner_properties_parallel);
    RUN_TEST(kotlin_type_scope_jvm_packages_only_sequential);
    RUN_TEST(kotlin_type_scope_jvm_packages_only_parallel);
    RUN_TEST(kotlin_type_scope_incremental_explicit_import);
    RUN_TEST(kotlin_type_scope_incremental_qualified_name);
    RUN_TEST(kotlin_type_scope_flattened_twins_sequential);
    RUN_TEST(kotlin_type_scope_flattened_twins_parallel);
    RUN_TEST(kotlin_type_scope_nested_beats_import_sequential);
    RUN_TEST(kotlin_type_scope_nested_beats_import_parallel);
    RUN_TEST(kotlin_type_scope_nested_local_members_sequential);
    RUN_TEST(kotlin_type_scope_nested_local_members_parallel);
    RUN_TEST(kotlin_type_scope_nested_import_inside_outside_sequential);
    RUN_TEST(kotlin_type_scope_nested_import_inside_outside_parallel);
    RUN_TEST(kotlin_type_scope_nested_import_own_run);
    RUN_TEST(kotlin_type_scope_nested_self_field_own_run);
    RUN_TEST(kotlin_type_scope_nested_self_field_sequential);
    RUN_TEST(kotlin_type_scope_nested_self_field_parallel);
    RUN_TEST(kotlin_type_scope_nested_self_field_java_dir_sequential);
    RUN_TEST(kotlin_type_scope_nested_self_field_java_dir_parallel);
    RUN_TEST(kotlin_type_scope_nested_self_import_own_run);
    RUN_TEST(kotlin_type_scope_nested_self_import_sequential);
    RUN_TEST(kotlin_type_scope_nested_self_import_parallel);
    RUN_TEST(kotlin_type_scope_companion_member_without_node_sequential);
    RUN_TEST(kotlin_type_scope_companion_member_without_node_parallel);
    RUN_TEST(kotlin_type_scope_super_chain_sequential);
    RUN_TEST(kotlin_type_scope_super_chain_parallel);
    RUN_TEST(kotlin_type_scope_value_head_chain_sequential);
    RUN_TEST(kotlin_type_scope_value_head_chain_parallel);
    RUN_TEST(kotlin_type_scope_value_head_set_fails_closed);
    RUN_TEST(kotlin_type_scope_inherited_member_beats_import_sequential);
    RUN_TEST(kotlin_type_scope_inherited_member_beats_import_parallel);
    RUN_TEST(kotlin_type_scope_inherited_library_base_possible_sequential);
    RUN_TEST(kotlin_type_scope_inherited_library_base_possible_parallel);
    RUN_TEST(kotlin_type_scope_inherited_unread_base_withheld_sequential);
    RUN_TEST(kotlin_type_scope_inherited_unread_base_withheld_parallel);
    RUN_TEST(kotlin_type_scope_inherited_skipped_base_possible_sequential);
    RUN_TEST(kotlin_type_scope_inherited_skipped_base_possible_parallel);
    RUN_TEST(kotlin_type_scope_inherited_memo_per_file_sequential);
    RUN_TEST(kotlin_type_scope_inherited_memo_per_file_parallel);
    RUN_TEST(kotlin_type_scope_inherited_backticked_base_sequential);
    RUN_TEST(kotlin_type_scope_inherited_backticked_base_parallel);
    RUN_TEST(kotlin_type_scope_inherited_vendor_package_base_sequential);
    RUN_TEST(kotlin_type_scope_inherited_vendor_package_base_parallel);
    RUN_TEST(kotlin_type_scope_inherited_unseen_memo_per_file_sequential);
    RUN_TEST(kotlin_type_scope_inherited_unseen_memo_per_file_parallel);
    RUN_TEST(kotlin_type_scope_inherited_member_kinds_sequential);
    RUN_TEST(kotlin_type_scope_inherited_member_kinds_parallel);
    RUN_TEST(kotlin_type_scope_inherited_parse_broken_base_withheld_sequential);
    RUN_TEST(kotlin_type_scope_inherited_parse_broken_base_withheld_parallel);
    RUN_TEST(kotlin_type_scope_nested_owner_is_no_method);
    RUN_TEST(kotlin_type_scope_growth_member_walk_ladder);
    RUN_TEST(kotlin_type_scope_shared_registry_not_built_without_memory);
}
