/*
 * test_java_type_scope.c — Java on the declared-type step.
 *
 * One project is indexed with cbm_pipeline_run and the CALLS edges are read
 * back from the store. Every expected target below is what javac and java
 * decide for the same sources (javac 21 compiled the program and java ran
 * it): each call prints the method it runs. Every callee has a
 * same-named method in decoy.Decoys, so a guess by name shows as an edge
 * there, and each "no edge" case has a positive partner in the fixture.
 *
 * Shapes: a single-type import of a project class; one of a library class
 * while the project has a class of that simple name elsewhere; two on-demand
 * imports of which one has the name, and two that both have it (javac
 * rejects the use); a java.lang name shadowed by a project class of the own
 * package (through another file's return type); a nested type written
 * unqualified inside its outer class and qualified outside; a static import
 * of a method and of a member type; the default package; a generic return
 * type whose argument the declaring file imports; a field inherited from
 * another file's superclass; a JDK collection receiver; a package over two
 * source trees (the class in one of them; the same class in both); member
 * types inherited from a project supertype of another file (also through an
 * enclosing class and another file's return type); type parameters named
 * like classes of the own package; a decorator whose interface method is a
 * library super-interface's. A "no pick" case gives each twin a method that
 * returns its own class, so a pick would show on the following call.
 *
 * The fixture runs on the sequential route and, padded past
 * MIN_FILES_FOR_PARALLEL, on the parallel one; an import edit through the
 * incremental closure repair gives a full index's engine edges, and a body
 * edit of a file with a library-receiver call gives a full index's edges.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "foundation/arena.h"
#include "lsp/java_lsp.h"
#include "lsp/lsp_work.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/type_scope.h"
#include "sqlite3.h"

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Fixture (the javac-checked program) ─────────────────────────────── */

typedef struct {
    const char *path;
    const char *text;
} jts_file_t;

static const jts_file_t JTS_FILES[] = {
    {"src/main/java/decoy/Decoys.java",
     "package decoy;\n\n"
     "public class Decoys {\n"
     "    public String getId() { return \"decoy.Decoys.getId\"; }\n"
     "    public String spin() { return \"decoy.Decoys.spin\"; }\n"
     "    public String begin() { return \"decoy.Decoys.begin\"; }\n"
     "    public String depth() { return \"decoy.Decoys.depth\"; }\n"
     "    public String helper() { return \"decoy.Decoys.helper\"; }\n"
     "    public String weigh() { return \"decoy.Decoys.weigh\"; }\n"
     "    public String boot() { return \"decoy.Decoys.boot\"; }\n"
     "    public String turn() { return \"decoy.Decoys.turn\"; }\n"
     "    public String run() { return \"decoy.Decoys.run\"; }\n"
     "    public String ping() { return \"decoy.Decoys.ping\"; }\n"
     "    public String probe() { return \"decoy.Decoys.probe\"; }\n"
     "    public boolean isEmpty() { return true; }\n"
     "    public String put(Object k, Object v) { return \"decoy.Decoys.put\"; }\n"
     "    public Object getKey() { return null; }\n"
     "    public String v2() { return \"decoy.Decoys.v2\"; }\n"
     "    public String area2() { return \"decoy.Decoys.area2\"; }\n"
     "    public String get() { return \"decoy.Decoys.get\"; }\n"
     "}\n"},
    {"src/main/java/other/Service.java",
     "package other;\n\n"
     "public class Service {\n"
     "    public String run() { return \"other.Service.run\"; }\n"
     "}\n"},
    {"src/main/java/lib/Foo.java",
     "package lib;\n\n"
     "public class Foo {\n"
     "    public String getId() { return \"lib.Foo.getId\"; }\n"
     "}\n"},
    {"src/main/java/lib/Outer.java",
     "package lib;\n\n"
     "public class Outer {\n"
     "    public static class Inner {\n"
     "        public String depth() { return \"lib.Outer.Inner.depth\"; }\n"
     "    }\n\n"
     "    public Inner make() { return new Inner(); }\n"
     "}\n"},
    {"src/main/java/lib/Util.java",
     "package lib;\n\n"
     "public class Util {\n"
     "    public static String helper() { return \"lib.Util.helper\"; }\n"
     "}\n"},
    {"src/main/java/lib2/Item.java",
     "package lib2;\n\n"
     "public class Item {\n"
     "    public String weigh() { return \"lib2.Item.weigh\"; }\n"
     "}\n"},
    {"src/main/java/lib/Repo.java",
     "package lib;\n\n"
     "import lib2.Item;\n\n"
     "public class Repo {\n"
     "    public java.util.List<Item> all() {\n"
     "        java.util.List<Item> out = new java.util.ArrayList<>();\n"
     "        out.add(new Item());\n"
     "        return out;\n"
     "    }\n"
     "}\n"},
    {"src/main/java/lib/Engine.java",
     "package lib;\n\n"
     "public class Engine {\n"
     "    public String boot() { return \"lib.Engine.boot\"; }\n"
     "}\n"},
    {"src/main/java/lib/Base.java",
     "package lib;\n\n"
     "public class Base {\n"
     "    public Engine engine = new Engine();\n"
     "}\n"},
    {"src/main/java/lib/Car.java",
     "package lib;\n\n"
     "public class Car extends Base {\n"
     "}\n"},
    {"src/main/java/p1/Widget.java",
     "package p1;\n\n"
     "public class Widget {\n"
     "    public String spin() { return \"p1.Widget.spin\"; }\n"
     "}\n"},
    {"src/main/java/p2/Gadget.java",
     "package p2;\n\n"
     "public class Gadget {\n"
     "    public String turn() { return \"p2.Gadget.turn\"; }\n"
     "}\n"},
    {"src/main/java/p1/Twin.java",
     "package p1;\n\n"
     "public class Twin {\n"
     "    public String turn() { return \"p1.Twin.turn\"; }\n\n"
     "    public Tag1 tag() { return new Tag1(); }\n"
     "}\n"},
    {"src/main/java/p2/Twin.java",
     "package p2;\n\n"
     "public class Twin {\n"
     "    public String turn() { return \"p2.Twin.turn\"; }\n\n"
     "    public Tag2 tag() { return new Tag2(); }\n"
     "}\n"},
    {"src/main/java/app/Process.java",
     "package app;\n\n"
     "public class Process {\n"
     "    public String begin() { return \"app.Process.begin\"; }\n"
     "}\n"},
    {"src/main/java/app/Factory.java",
     "package app;\n\n"
     "public class Factory {\n"
     "    public Process make() { return new Process(); }\n"
     "}\n"},
    /* One package over two source trees: Probe is in the test tree only;
     * Dup is in both (no identity). */
    {"src/main/java/split/Anchor.java",
     "package split;\n\n"
     "public class Anchor {\n"
     "}\n"},
    {"src/main/java/split/Dup.java",
     "package split;\n\n"
     "public class Dup {\n"
     "    public String probe() { return \"split.Dup.probe (main)\"; }\n\n"
     "    public DupTagM tagDup() { return new DupTagM(); }\n"
     "}\n"},
    {"src/test/java/split/Probe.java",
     "package split;\n\n"
     "public class Probe {\n"
     "    public String probe() { return \"split.Probe.probe\"; }\n\n"
     "    public ProbeTag tagProbe() { return new ProbeTag(); }\n"
     "}\n"},
    {"src/test/java/split/Dup.java",
     "package split;\n\n"
     "public class Dup {\n"
     "    public String probe() { return \"split.Dup.probe (test)\"; }\n\n"
     "    public DupTagT tagDup() { return new DupTagT(); }\n"
     "}\n"},
    {"src/test/java/user/SplitUse.java",
     "package user;\n\n"
     "import split.Dup;\n"
     "import split.Probe;\n\n"
     "public class SplitUse {\n"
     "    String splitTree(Probe p) { return p.probe(); }\n\n"
     "    String splitDup(Dup d) { return d.probe(); }\n\n"
     "    String splitDupTag(Dup d) { return d.tagDup().sealDup(); }\n\n"
     "    String splitTreeTag(Probe p) { return p.tagProbe().sealProbe(); }\n"
     "}\n"},
    {"src/main/java/user/Main.java",
     "package user;\n\n"
     "import app.Factory;\n"
     "import ext.Service;\n"
     "import java.util.Set;\n"
     "import lib.Car;\n"
     "import lib.Foo;\n"
     "import lib.Outer;\n"
     "import lib.Repo;\n"
     "import p1.*;\n"
     "import p2.*;\n\n"
     "import static lib.Util.helper;\n\n"
     "public class Main {\n"
     "    String singleImport(Foo f) { return f.getId(); }\n\n"
     "    String externalImport(Service s) { return s.run(); }\n\n"
     "    String onDemandOne(Widget w) { return w.spin(); }\n\n"
     "    String onDemandOther(Gadget g) { return g.turn(); }\n\n"
     "    String javaLangShadow(Factory f) { return f.make().begin(); }\n\n"
     "    String nestedFromOuter(Outer o) { return o.make().depth(); }\n\n"
     "    String nestedQualified(Outer.Inner i) { return i.depth(); }\n\n"
     "    String staticImport() { return helper(); }\n\n"
     "    String genericReturn(Repo r) { return r.all().get(0).weigh(); }\n\n"
     "    String inheritedField(Car c) { return c.engine.boot(); }\n\n"
     "    boolean jdkReceiver(Set<String> names) { return names.isEmpty(); }\n"
     "}\n"},
    /* A library receiver (a Guava Multimap) and a JDK one (java.util.Map) in one
     * method: both calls named put, neither a project method. */
    {"src/main/java/user/Mixed.java",
     "package user;\n\n"
     "import com.google.common.collect.HashMultimap;\n"
     "import com.google.common.collect.Maps;\n"
     "import com.google.common.collect.Multimap;\n"
     "import java.util.List;\n"
     "import java.util.Map;\n\n"
     "public class Mixed {\n"
     "    int mixedReceivers(List<String> keys) {\n"
     "        Multimap<Long, String> grouped = HashMultimap.create();\n"
     "        for (String k : keys) {\n"
     "            grouped.put(1L, k);\n"
     "        }\n"
     "        Map<String, String> plain = Maps.newHashMap();\n"
     "        for (String k : keys) {\n"
     "            plain.put(k, k);\n"
     "        }\n"
     "        return grouped.size() + plain.size();\n"
     "    }\n"
     "}\n"},
    {"src/main/java/user/StaticType.java",
     "package user;\n\n"
     "import static lib.Outer.Inner;\n\n"
     "public class StaticType {\n"
     "    String viaStatic(Inner i) { return i.depth(); }\n"
     "}\n"},
    {"src/main/java/user/Ambig.java",
     "package user;\n\n"
     "import p1.*;\n"
     "import p2.*;\n\n"
     "public class Ambig {\n"
     "    String twin(Twin t) { return t.turn(); }\n\n"
     "    String twinTag(Twin t) { return t.tag().seal(); }\n"
     "}\n"},
    /* A class with a declared constructor and an annotation type of the same
     * name in another package (apollo's audit entity/annotation pair); Make
     * imports the class. */
    {"src/main/java/audit/entity/Entry.java",
     "package audit.entity;\n\n"
     "public class Entry {\n"
     "    private final String who;\n\n"
     "    public Entry() { this.who = \"audit.entity.Entry.<init>\"; }\n\n"
     "    public String who() { return who; }\n"
     "}\n"},
    {"src/main/java/audit/annotation/Entry.java",
     "package audit.annotation;\n\n"
     "public @interface Entry {\n"
     "    String value() default \"\";\n"
     "}\n"},
    {"src/main/java/user/Make.java",
     "package user;\n\n"
     "import audit.entity.Entry;\n\n"
     "public class Make {\n"
     "    Entry constructorImport() { return new Entry(); }\n"
     "}\n"},
    /* A top-level class and a nested class of one simple name in one package
     * (one QN in the namespace form, so no answer for it), at the repository
     * root: the per-file run's row for `new Mark()` names the import's class
     * and joins. */
    {"coll/Mark.java",
     "package coll;\n\n"
     "public class Mark {\n"
     "    public String tag() { return \"coll.Mark.tag\"; }\n"
     "}\n"},
    {"coll/Holder3.java",
     "package coll;\n\n"
     "public class Holder3 {\n"
     "    public static class Mark {\n"
     "        public String tag() { return \"coll.Holder3.Mark.tag\"; }\n"
     "    }\n"
     "}\n"},
    {"rootuser/UsesMark.java",
     "package rootuser;\n\n"
     "import coll.Mark;\n\n"
     "public class UsesMark {\n"
     "    Mark makeMark() { return new Mark(); }\n"
     "}\n"},
    /* Member types inherited from a supertype: Entry in a HashMap
     * subclass (java.util.Map.Entry, a library type), and Part2 from a class of
     * the same file. */
    {"src/main/java/lib/LruCache.java",
     "package lib;\n\n"
     "import java.util.HashMap;\n\n"
     "public class LruCache<K, V> extends HashMap<K, V> {\n"
     "    boolean firstKeyNull(Entry<K, V> eldest) {\n"
     "        return eldest.getKey() == null;\n"
     "    }\n"
     "}\n"},
    {"src/main/java/lib/Nest2.java",
     "package lib;\n\n"
     "public class Nest2 {\n"
     "    public static class Part2 {\n"
     "        public String v2() { return \"lib.Nest2.Part2.v2\"; }\n"
     "    }\n"
     "}\n\n"
     "class Nest2Sub extends Nest2 {\n"
     "    String usePart(Part2 p) { return p.v2(); }\n"
     "}\n"},
    /* A decorator: Framed implements Shape2 and delegates to another Shape2;
     * Square2 implements it elsewhere. */
    {"src/main/java/iface2/Shape2.java",
     "package iface2;\n\n"
     "public interface Shape2 {\n"
     "    String area2();\n"
     "}\n"},
    {"src/main/java/iface2/Square2.java",
     "package iface2;\n\n"
     "public class Square2 implements Shape2 {\n"
     "    public String area2() { return \"iface2.Square2.area2\"; }\n"
     "}\n"},
    {"src/main/java/user/Framed.java",
     "package user;\n\n"
     "import iface2.Shape2;\n\n"
     "public class Framed implements Shape2 {\n"
     "    private final Shape2 inner;\n\n"
     "    public Framed(Shape2 inner) { this.inner = inner; }\n\n"
     "    public String area2() { return inner.area2(); }\n"
     "}\n"},
    /* 24: member types inherited from a project supertype of another file
     * and package: Base24 declares Key24 and Val25; mtwin.Key24 (imported)
     * and msub.Val25 (own package) are same-named twins. Each class's pick
     * returns another class, so a wrong receiver type shows on hit24/hit25. */
    {"src/main/java/hit/Right24.java",
     "package hit;\n\n"
     "public class Right24 {\n"
     "    public String hit24() { return \"hit.Right24.hit24\"; }\n"
     "}\n"},
    {"src/main/java/hit/Wrong24.java",
     "package hit;\n\n"
     "public class Wrong24 {\n"
     "    public String hit24() { return \"hit.Wrong24.hit24\"; }\n"
     "}\n"},
    {"src/main/java/hit/Right25.java",
     "package hit;\n\n"
     "public class Right25 {\n"
     "    public String hit25() { return \"hit.Right25.hit25\"; }\n"
     "}\n"},
    {"src/main/java/hit/Wrong25.java",
     "package hit;\n\n"
     "public class Wrong25 {\n"
     "    public String hit25() { return \"hit.Wrong25.hit25\"; }\n"
     "}\n"},
    {"src/main/java/mbase/Base24.java",
     "package mbase;\n\n"
     "import hit.*;\n\n"
     "public class Base24 {\n"
     "    public static class Key24 {\n"
     "        public Right24 pick24() { return new Right24(); }\n"
     "    }\n\n"
     "    public static class Val25 {\n"
     "        public Right25 pick25() { return new Right25(); }\n"
     "    }\n"
     "}\n"},
    {"src/main/java/mtwin/Key24.java",
     "package mtwin;\n\n"
     "import hit.*;\n\n"
     "public class Key24 {\n"
     "    public Wrong24 pick24() { return new Wrong24(); }\n"
     "}\n"},
    {"src/main/java/msub/Val25.java",
     "package msub;\n\n"
     "import hit.*;\n\n"
     "public class Val25 {\n"
     "    public Wrong25 pick25() { return new Wrong25(); }\n"
     "}\n"},
    {"src/main/java/msub/Sub24.java",
     "package msub;\n\n"
     "import mbase.Base24;\n"
     "import mtwin.Key24;\n\n"
     "public class Sub24 extends Base24 {\n"
     "    String inhImport(Key24 k) { return k.pick24().hit24(); }\n\n"
     "    String inhPackage(Val25 v) { return v.pick25().hit25(); }\n\n"
     "    public Val25 mk25() { return new Val25(); }\n\n"
     "    static class Inner24 {\n"
     "        String inhEnclosing(Key24 k) { return k.pick24().hit24(); }\n"
     "    }\n"
     "}\n"},
    {"src/main/java/muse/Ret24.java",
     "package muse;\n\n"
     "public class Ret24 {\n"
     "    String inhReturn() { return new msub.Sub24().mk25().pick25().hit25(); }\n"
     "}\n"},
    /* 26: type parameters named like classes of the declaring package. */
    {"src/main/java/tp/Item26.java",
     "package tp;\n\n"
     "public class Item26 {\n"
     "    public String weigh26() { return \"tp.Item26.weigh26\"; }\n"
     "}\n"},
    {"src/main/java/tp/Other26.java",
     "package tp;\n\n"
     "public class Other26 {\n"
     "    public String weigh26() { return \"tp.Other26.weigh26\"; }\n"
     "}\n"},
    {"src/main/java/tp/Box26.java",
     "package tp;\n\n"
     "public class Box26<Item26> {\n"
     "    private final Item26 v;\n\n"
     "    public Box26(Item26 v) { this.v = v; }\n\n"
     "    public Item26 get26() { return v; }\n\n"
     "    public Other26 other26() { return new Other26(); }\n\n"
     "    public static <Item26> Item26 pick26(Item26 x) { return x; }\n"
     "}\n"},
    {"src/main/java/tpu/Use26.java",
     "package tpu;\n\n"
     "import tp.Box26;\n"
     "import tp.Other26;\n\n"
     "public class Use26 {\n"
     "    String tpClass(Box26<Other26> b) { return b.get26().weigh26(); }\n\n"
     "    String tpMethod() { return Box26.pick26(new Other26()).weigh26(); }\n\n"
     "    String tpPartner(Box26<Other26> b) { return b.other26().weigh26(); }\n"
     "}\n"},
    /* 23b: a decorator over an interface whose method is a library
     * super-interface's (Supplier.get); decoy.Decoys has get() and area2(). */
    {"src/main/java/iface3/Shape3.java",
     "package iface3;\n\n"
     "public interface Shape3 extends java.util.function.Supplier<String> {\n"
     "}\n"},
    {"src/main/java/user/Framed3.java",
     "package user;\n\n"
     "import iface3.Shape3;\n\n"
     "public class Framed3 implements Shape3 {\n"
     "    private final Shape3 inner;\n\n"
     "    public Framed3(Shape3 inner) { this.inner = inner; }\n\n"
     "    public String get() { return inner == null ? \"user.Framed3.get\" : inner.get(); }\n"
     "}\n"},
    /* Reveal classes of the two "no pick" cases: each twin's tag method
     * returns its own class. */
    {"src/main/java/split/DupTagM.java",
     "package split;\n\n"
     "public class DupTagM {\n"
     "    public String sealDup() { return \"split.DupTagM.sealDup\"; }\n"
     "}\n"},
    {"src/test/java/split/DupTagT.java",
     "package split;\n\n"
     "public class DupTagT {\n"
     "    public String sealDup() { return \"split.DupTagT.sealDup\"; }\n"
     "}\n"},
    {"src/main/java/p1/Tag1.java",
     "package p1;\n\n"
     "public class Tag1 {\n"
     "    public String seal() { return \"p1.Tag1.seal\"; }\n"
     "}\n"},
    {"src/main/java/p2/Tag2.java",
     "package p2;\n\n"
     "public class Tag2 {\n"
     "    public String seal() { return \"p2.Tag2.seal\"; }\n"
     "}\n"},
    /* 27: a member type inherited through an interface whose extends list
     * names the supertype qualified (javac invokevirtual i1/I1$Z1.pickC,
     * then ec/RightC.hitC). */
    {"src/main/java/i1/I1.java",
     "package i1;\n\n"
     "import ec.*;\n\n"
     "public interface I1 {\n"
     "    class Z1 {\n"
     "        public RightC pickC() { return new RightC(); }\n"
     "    }\n"
     "}\n"},
    {"src/main/java/i2/I2.java",
     "package i2;\n\n"
     "public interface I2 extends i1.I1 {\n"
     "}\n"},
    {"src/main/java/i3/Z1.java",
     "package i3;\n\n"
     "import ec.*;\n\n"
     "public class Z1 {\n"
     "    public WrongC pickC() { return new WrongC(); }\n"
     "}\n"},
    {"src/main/java/i4/Impl.java",
     "package i4;\n\n"
     "import i2.I2;\n"
     "import i3.Z1;\n\n"
     "public class Impl implements I2 {\n"
     "    String ifaceDeep(Z1 z) { return z.pickC().hitC(); }\n"
     "    public static void main(String[] a) { System.out.println(new Impl().ifaceDeep(new Z1())); }\n"
     "}\n"},
    {"src/main/java/i7/I7.java",
     "package i7;\n\n"
     "public interface I7 extends i1.I1, java.lang.Comparable<String> {\n"
     "}\n"},
    {"src/main/java/i7/Impl7.java",
     "package i7;\n\n"
     "import i3.Z1;\n\n"
     "public abstract class Impl7 implements I7 {\n"
     "    String ifaceDotted2(Z1 z) { return z.pickC().hitC(); }\n"
     "}\n"},
    {"src/main/java/ec/RightC.java",
     "package ec;\n\n"
     "public class RightC {\n"
     "    public String hitC() { return \"RightC.hitC\"; }\n"
     "}\n"},
    {"src/main/java/ec/WrongC.java",
     "package ec;\n\n"
     "public class WrongC {\n"
     "    public String hitC() { return \"WrongC.hitC\"; }\n"
     "}\n"},
    /* 30: Svc30 extends Mid30 of another file, which implements the library
     * interface org.lib28.Life28 (compiled for javac, never indexed); the
     * shared registrar keeps `Life28` as written. javac: Help28 in Svc30 is
     * sv.Help28 (Life28 declares no member type of that name), for a local
     * and for a field: invokevirtual sv/Help28.ping28. */
    {"src/main/java/sv/Help28.java",
     "package sv;\n\n"
     "public class Help28 {\n"
     "    public String ping28() { return \"sv.Help28.ping28\"; }\n"
     "}\n"},
    {"src/main/java/sv/Mid30.java",
     "package sv;\n\n"
     "import org.lib28.Life28;\n\n"
     "public abstract class Mid30 implements Life28 {\n"
     "}\n"},
    {"src/main/java/sv/Svc30.java",
     "package sv;\n\n"
     "public class Svc30 extends Mid30 {\n"
     "    Help28 helper30 = new Help28();\n"
     "    String deep30() { Help28 h = new Help28(); return h.ping28(); }\n"
     "    String field30() { return helper30.ping28(); }\n"
     "    public static void main(String[] a) {\n"
     "        Svc30 s = new Svc30();\n"
     "        System.out.println(s.deep30() + \" \" + s.field30());\n"
     "    }\n"
     "}\n"},
    /* 28, 29: a class of the calling file whose supertype is a library type
     * (org.lib28.Life28 through a single-type import, org.lib29.Base29
     * through an on-demand import; compiled for javac, never indexed). javac:
     * Help28 is sv.Help28 in both (neither library type declares a member
     * type of that name); the call runs sv.Help28.ping28. */
    {"src/main/java/sv/Svc28.java",
     "package sv;\n\n"
     "import org.lib28.Life28;\n\n"
     "public class Svc28 implements Life28 {\n"
     "    String imported28() { Help28 h = new Help28(); return h.ping28(); }\n"
     "    public static void main(String[] a) {\n"
     "        System.out.println(new Svc28().imported28() + \" \" + new Svc29().onDemand29());\n"
     "    }\n"
     "}\n"},
    {"src/main/java/sv/Svc29.java",
     "package sv;\n\n"
     "import org.lib29.*;\n\n"
     "public class Svc29 extends Base29 {\n"
     "    String onDemand29() { Help28 h = new Help28(); return h.ping28(); }\n"
     "}\n"},
    /* 31: a supertype spelled through its owner, `extends p31.Outer31.Inner31`
     * (the registry keys the nested type as p31.Inner31). javac: Help31 in
     * Sub31 is q31.Help31; Key31 is Inner31's member type, which shadows the
     * own package's q31.Key31 (JLS 6.4.1): invokevirtual
     * p31/Outer31$Inner31$Key31.turn31. The twin's method has another name:
     * a pick of the twin then has no turn31 (the call join keys on the
     * `Class.method` tail, so a same-named method would hide the pick). */
    {"src/main/java/p31/Outer31.java",
     "package p31;\n\n"
     "public class Outer31 {\n"
     "    public static class Inner31 {\n"
     "        public static class Key31 {\n"
     "            public String turn31() { return \"p31.Outer31.Inner31.Key31.turn31\"; }\n"
     "        }\n"
     "    }\n"
     "}\n"},
    {"src/main/java/q31/Help31.java",
     "package q31;\n\n"
     "public class Help31 {\n"
     "    public String ping31() { return \"q31.Help31.ping31\"; }\n"
     "}\n"},
    {"src/main/java/q31/Key31.java",
     "package q31;\n\n"
     "public class Key31 {\n"
     "    public String spin31() { return \"q31.Key31.spin31\"; }\n"
     "}\n"},
    {"src/main/java/q31/Sub31.java",
     "package q31;\n\n"
     "public class Sub31 extends p31.Outer31.Inner31 {\n"
     "    String use31() { Help31 h = new Help31(); return h.ping31(); }\n"
     "    String key31() { Key31 k = new Key31(); return k.turn31(); }\n"
     "    public static void main(String[] a) {\n"
     "        System.out.println(new Sub31().use31() + \" \" + new Sub31().key31());\n"
     "    }\n"
     "}\n"},
    /* 32: a split package. The project declares sp32.shared (Own32); C32
     * extends sp32.shared.Base32, a library type of the same package
     * (compiled for javac, never indexed). javac: Help32 in C32 is
     * app32.Help32, invokevirtual app32/Help32.ping32. */
    {"src/main/java/sp32/shared/Own32.java",
     "package sp32.shared;\n\n"
     "public class Own32 {\n"
     "}\n"},
    {"src/main/java/app32/Help32.java",
     "package app32;\n\n"
     "public class Help32 {\n"
     "    public String ping32() { return \"app32.Help32.ping32\"; }\n"
     "}\n"},
    {"src/main/java/app32/C32.java",
     "package app32;\n\n"
     "public class C32 extends sp32.shared.Base32 {\n"
     "    String m32() { Help32 h = new Help32(); return h.ping32(); }\n"
     "    public static void main(String[] a) { System.out.println(new C32().m32()); }\n"
     "}\n"},
    /* 33: interface-typed calls (javac 21: invokeinterface names the
     * interface's method): Svc's one implementer is nested in the calling
     * file, ia/Svc.run; Supplier (a library interface) whose one implementer
     * is nested there too, java/util/function/Supplier.get (no node); Port
     * implemented in another file, ib/Port.open. */
    {"src/main/java/ia/Svc.java",
     "package ia;\n\n"
     "public interface Svc {\n"
     "    String run();\n"
     "}\n"},
    {"src/main/java/ia/Caller.java",
     "package ia;\n\n"
     "import java.util.function.Supplier;\n\n"
     "public class Caller {\n"
     "    static class OnlyImpl implements Svc {\n"
     "        public String run() { return \"ia.Caller.OnlyImpl.run\"; }\n"
     "    }\n"
     "    static class Sup implements Supplier<String> {\n"
     "        public String get() { return \"ia.Caller.Sup.get\"; }\n"
     "    }\n"
     "    String viaIface(Svc s) { return s.run(); }\n"
     "    String viaLibIface(Supplier<String> s) { return s.get(); }\n"
     "}\n"},
    {"src/main/java/ib/Port.java",
     "package ib;\n\n"
     "public interface Port {\n"
     "    String open();\n"
     "}\n"},
    {"src/main/java/ib/PortImpl.java",
     "package ib;\n\n"
     "public class PortImpl implements Port {\n"
     "    public String open() { return \"ib.PortImpl.open\"; }\n"
     "}\n"},
    {"src/main/java/ib/User.java",
     "package ib;\n\n"
     "public class User {\n"
     "    String viaPort(Port p) { return p.open(); }\n"
     "}\n"},
    /* Positive partners of external_import and jdk_receiver: the same calls
     * on project receivers bind the project methods (javac 21:
     * invokevirtual other/Service.run, decoy/Decoys.isEmpty, decoy/Decoys.put). */
    {"src/main/java/user/Partners.java",
     "package user;\n\n"
     "import decoy.Decoys;\n"
     "import other.Service;\n\n"
     "public class Partners {\n"
     "    String projectService(Service s) { return s.run(); }\n"
     "    boolean decoyReceiver(Decoys d) { return d.isEmpty(); }\n"
     "    String decoyPut(Decoys d) { return d.put(\"k\", \"v\"); }\n"
     "}\n"},
    /* 34: a supertype whose QN two source trees define (p34.Base34 in
     * src/main and src/test): it gets no identity, so a closure repair of
     * Sub34's file does not bring its rows, while the run's index holds it.
     * javac (the main tree): Help34 is q34.Help34, ping34 runs. */
    {"src/main/java/p34/Base34.java",
     "package p34;\n\n"
     "public class Base34 {\n"
     "}\n"},
    {"src/test/java/p34/Base34.java",
     "package p34;\n\n"
     "public class Base34 {\n"
     "}\n"},
    {"src/main/java/q34/Help34.java",
     "package q34;\n\n"
     "public class Help34 {\n"
     "    public String ping34() { return \"q34.Help34.ping34\"; }\n"
     "}\n"},
    {"src/main/java/q34/Sub34.java",
     "package q34;\n\n"
     "public class Sub34 extends p34.Base34 {\n"
     "    String m34() { Help34 h = new Help34(); return h.ping34(); }\n"
     "}\n"},
    /* 35: the inherited rule and overloads (javac 21, javap and run):
     * c.f35(o) with A35.f35(Object) and B35.f35(String) binds A35.f35 (the
     * most specific method applicable to an Object); c.m35(o) with
     * A35.m35(Object) and B35.m35(String, int) binds A35.m35; c.h35(1, 2)
     * binds B35.h35(int, int), the only method taking two arguments;
     * c.k35("x") binds B35.k35, which overrides A35.k35; i.g35("x") binds
     * H35.g35(String), which overrides G35<T>.g35(T) with T = String;
     * c.v35("x", 1, 2) binds the varargs B35.v35(String, Object...). */
    {"src/main/java/p35/A35.java",
     "package p35;\n\n"
     "public class A35 {\n"
     "    public String f35(Object o) { return \"p35.A35.f35\"; }\n"
     "    public String h35(Object o) { return \"p35.A35.h35\"; }\n"
     "    public String k35(String s) { return \"p35.A35.k35\"; }\n"
     "    public String m35(Object o) { return \"p35.A35.m35\"; }\n"
     "}\n"},
    {"src/main/java/p35/B35.java",
     "package p35;\n\n"
     "public class B35 extends A35 {\n"
     "    public String f35(String s) { return \"p35.B35.f35\"; }\n"
     "    public String h35(int a, int b) { return \"p35.B35.h35\"; }\n"
     "    @Override\n"
     "    public String k35(String s) { return \"p35.B35.k35\"; }\n"
     "    public String m35(String s, int i) { return \"p35.B35.m35\"; }\n"
     "    public String v35(String f, Object... a) { return \"p35.B35.v35\"; }\n"
     "}\n"},
    {"src/main/java/p35/C35.java",
     "package p35;\n\n"
     "public class C35 extends B35 {\n"
     "}\n"},
    {"src/main/java/p35/G35.java",
     "package p35;\n\n"
     "public class G35<T> {\n"
     "    public String g35(T t) { return \"p35.G35.g35\"; }\n"
     "}\n"},
    {"src/main/java/p35/H35.java",
     "package p35;\n\n"
     "public class H35 extends G35<String> {\n"
     "    @Override\n"
     "    public String g35(String s) { return \"p35.H35.g35\"; }\n"
     "}\n"},
    {"src/main/java/p35/I35.java",
     "package p35;\n\n"
     "public class I35 extends H35 {\n"
     "}\n"},
    {"src/main/java/p35/Use35.java",
     "package p35;\n\n"
     "public class Use35 {\n"
     "    String viaObject35(C35 c, Object o) { return c.f35(o); }\n"
     "    String viaArity35(C35 c, Object o) { return c.m35(o); }\n"
     "    String viaPair35(C35 c) { return c.h35(1, 2); }\n"
     "    String viaOverride35(C35 c) { return c.k35(\"x\"); }\n"
     "    String viaGeneric35(I35 i) { return i.g35(\"x\"); }\n"
     "    String viaVarargs35(C35 c) { return c.v35(\"x\", 1, 2); }\n"
     "}\n"},
    /* 36: a library class's constructor beside a project class of that name
     * (javac 21: new lib36/Factory36, invokespecial lib36/Factory36.<init>;
     * lib36 is compiled for javac, never indexed); the partner imports the
     * project class (invokespecial p36x/Factory36.<init>). */
    {"src/main/java/p36x/Factory36.java",
     "package p36x;\n\n"
     "public class Factory36 {\n"
     "    public Factory36(String n) { }\n"
     "}\n"},
    {"src/main/java/p36/Use36.java",
     "package p36;\n\n"
     "import lib36.Factory36;\n\n"
     "public class Use36 {\n"
     "    Object libMake36() { return new Factory36(\"n\"); }\n"
     "}\n"},
    {"src/main/java/p36/Own36.java",
     "package p36;\n\n"
     "import p36x.Factory36;\n\n"
     "public class Own36 {\n"
     "    Object ownMake36() { return new Factory36(\"n\"); }\n"
     "}\n"},
    /* The single-tree partner of the split-package reveal. */
    {"src/test/java/split/ProbeTag.java",
     "package split;\n\n"
     "public class ProbeTag {\n"
     "    public String sealProbe() { return \"split.ProbeTag.sealProbe\"; }\n"
     "}\n"},
    {"src/main/java/Def.java",
     "public class Def {\n"
     "    public String ping() { return \"Def.ping\"; }\n"
     "}\n"},
    {"src/main/java/DefUser.java",
     "public class DefUser {\n"
     "    String usePing(Def d) { return d.ping(); }\n"
     "}\n"},
    /* 37: a class's own name written inside it, beside its constructor of
     * that name (javac 21: n.self37().m37() is invokevirtual
     * p37/Node37.m37). */
    {"src/main/java/p37/Node37.java",
     "package p37;\n\n"
     "public class Node37 {\n"
     "    public Node37() { }\n\n"
     "    public Node37 self37() { return this; }\n\n"
     "    public String m37() { return \"p37.Node37.m37\"; }\n"
     "}\n"},
    {"src/main/java/p37/u/Use37.java",
     "package p37.u;\n\n"
     "import p37.Node37;\n\n"
     "public class Use37 {\n"
     "    String run37(Node37 n) { return n.self37().m37(); }\n"
     "}\n"},
    /* 38: inside a class nested in Outer38, the enclosing class's name beside
     * that class's constructor of that name (javac 21: back38() returns
     * Lp38/Outer38;, in.back38().tag38() is invokevirtual
     * p38/Outer38.tag38). */
    {"src/main/java/p38/Outer38.java",
     "package p38;\n\n"
     "public class Outer38 {\n"
     "    public Outer38() { }\n\n"
     "    public String tag38() { return \"p38.Outer38.tag38\"; }\n\n"
     "    public static class Inner38 {\n"
     "        public Outer38 back38() { return new Outer38(); }\n"
     "    }\n"
     "}\n"},
    {"src/main/java/p38/u/Use38.java",
     "package p38.u;\n\n"
     "import p38.Outer38;\n\n"
     "public class Use38 {\n"
     "    String chain38(Outer38.Inner38 in) { return in.back38().tag38(); }\n"
     "}\n"},
    /* 39: a C# and a VB.NET namespace p39 beside the Java package p39 (javac
     * 21 with kotlinc 2.2.20's k39.Knob39 on the classpath; the .cs and .vb
     * files are no JVM sources): same39 and open39 are invokevirtual
     * l39/Widget39.spin39, gad39 l39/Gadget39.turn39, knob39
     * k39/Knob39.spin39k. */
    {"src/main/java/p39/Local39.java",
     "package p39;\n\n"
     "import l39.*;\n\n"
     "public class Local39 {\n"
     "    public String same39(Widget39 w) { return w.spin39(); }\n"
     "}\n"},
    {"src/main/java/l39/Widget39.java",
     "package l39;\n\n"
     "public class Widget39 {\n"
     "    public String spin39() { return \"l39.Widget39.spin39\"; }\n"
     "}\n"},
    {"src/main/java/l39/Gadget39.java",
     "package l39;\n\n"
     "public class Gadget39 {\n"
     "    public String turn39() { return \"l39.Gadget39.turn39\"; }\n"
     "}\n"},
    {"src/main/java/a39/Use39.java",
     "package a39;\n\n"
     "import k39.Knob39;\n"
     "import l39.*;\n"
     "import p39.*;\n\n"
     "public class Use39 {\n"
     "    public String open39(Widget39 w) { return w.spin39(); }\n\n"
     "    public String gad39(Gadget39 g) { return g.turn39(); }\n\n"
     "    public String knob39(Knob39 k) { return k.spin39k(); }\n"
     "}\n"},
    {"src/main/kotlin/k39/Knob39.kt",
     "package k39\n\n"
     "class Knob39 {\n"
     "    fun spin39k(): String = \"k39.Knob39.spin39k\"\n"
     "}\n"},
    {"cs/Widget39.cs",
     "namespace p39\n"
     "{\n"
     "    public class Widget39\n"
     "    {\n"
     "        public string other39() { return \"cs\"; }\n"
     "    }\n"
     "}\n"},
    {"vb/Gadget39.vb",
     "Namespace p39\n"
     "    Public Class Gadget39\n"
     "        Public Function other39() As String\n"
     "            Return \"vb\"\n"
     "        End Function\n"
     "    End Class\n"
     "End Namespace\n"},
    /* 40: Java calls on a Scala and a Groovy class of the repository and on a
     * library class of a package no file declares (main: the name chain drew
     * runS40 and runG40, unique_name, and nothing at runL40). */
    {"src/main/java/a40/UseSG40.java",
     "package a40;\n\n"
     "import ext40.Lib40;\n"
     "import g40.Tool40;\n"
     "import s40.Thing40;\n\n"
     "public class UseSG40 {\n"
     "    String runS40(Thing40 t) { return t.spin40(); }\n\n"
     "    String runG40(Tool40 t) { return t.turn40(); }\n\n"
     "    String runL40(Lib40 l) { return l.spin40(); }\n"
     "}\n"},
    {"src/main/scala/s40/Thing40.scala",
     "package s40\n\n"
     "class Thing40 {\n"
     "  def spin40(): String = \"s40.Thing40.spin40\"\n"
     "}\n"},
    {"src/main/groovy/g40/Tool40.groovy",
     "package g40\n\n"
     "class Tool40 {\n"
     "    String turn40() { return \"g40.Tool40.turn40\" }\n"
     "}\n"},
    /* 41: a member type X41 beside a method X41() of its class, and a
     * single-type import of another package's X41 (javac 21: Y41 extends
     * q41/Outer41$X41, which extends q41/Z41; y.ping41() is invokevirtual
     * q41/Outer41$Y41.ping41 and o.X41().ping41() q41/Outer41$X41.ping41,
     * both run q41.Z41.ping41). */
    {"src/main/java/q41/Outer41.java",
     "package q41;\n\n"
     "import r41.X41;\n\n"
     "public class Outer41 {\n"
     "    public static class X41 extends Z41 {\n"
     "    }\n\n"
     "    public X41 X41() { return new X41(); }\n\n"
     "    public static class Y41 extends X41 {\n"
     "    }\n"
     "}\n"},
    {"src/main/java/q41/Z41.java",
     "package q41;\n\n"
     "public class Z41 {\n"
     "    public String ping41() { return \"q41.Z41.ping41\"; }\n"
     "}\n"},
    {"src/main/java/r41/X41.java",
     "package r41;\n\n"
     "public class X41 {\n"
     "    public String ping41() { return \"r41.X41.ping41\"; }\n"
     "}\n"},
    {"src/main/java/p41/Use41.java",
     "package p41;\n\n"
     "import q41.Outer41;\n\n"
     "public class Use41 {\n"
     "    public String run41(Outer41.Y41 y) { return y.ping41(); }\n\n"
     "    public String via41(Outer41 o) { return o.X41().ping41(); }\n"
     "}\n"},
    /* 42: the same with the twin in the own package (javac 21: Y42 extends
     * p42/Outer42$X42; y.ping42() runs p42.Outer42.X42.ping42). */
    {"src/main/java/p42/Outer42.java",
     "package p42;\n\n"
     "public class Outer42 {\n"
     "    static class X42 {\n"
     "        String ping42() { return \"p42.Outer42.X42.ping42\"; }\n"
     "    }\n\n"
     "    X42 X42() { return new X42(); }\n\n"
     "    static class Y42 extends X42 {\n"
     "    }\n\n"
     "    String use42(Y42 y) { return y.ping42(); }\n"
     "}\n"},
    {"src/main/java/p42/X42.java",
     "package p42;\n\n"
     "public class X42 {\n"
     "    public String ping42() { return \"p42.X42.ping42\"; }\n"
     "}\n"},
    /* 43 */
    {"src/main/java/hit43/Right43.java",
     "package hit43;\n\n"
     "public class Right43 {\n"
     "    public String hit43() { return \"hit43.Right43.hit43\"; }\n"
     "}\n"},
    {"src/main/java/hit43/Wrong43.java",
     "package hit43;\n\n"
     "public class Wrong43 {\n"
     "    public String hit43() { return \"hit43.Wrong43.hit43\"; }\n"
     "}\n"},
    {"src/main/java/base43/Base43.java",
     "package base43;\n\n"
     "import hit43.*;\n\n"
     "public class Base43 {\n"
     "    public static class Key43 {\n"
     "        public Right43 pick43() { return new Right43(); }\n"
     "    }\n\n"
     "    int bad43() { return 1 +; }\n"
     "}\n"},
    {"src/main/java/twin43/Key43.java",
     "package twin43;\n\n"
     "import hit43.*;\n\n"
     "public class Key43 {\n"
     "    public Wrong43 pick43() { return new Wrong43(); }\n"
     "}\n"},
    {"src/main/java/twin43/Imp43.java",
     "package twin43;\n\n"
     "import hit43.*;\n\n"
     "public class Imp43 {\n"
     "    public Right43 pick43() { return new Right43(); }\n"
     "}\n"},
    {"src/main/java/sub43/Sub43.java",
     "package sub43;\n\n"
     "import base43.Base43;\n"
     "import twin43.Imp43;\n"
     "import twin43.Key43;\n\n"
     "public class Sub43 extends Base43 {\n"
     "    String inh43() { return new Key43().pick43().hit43(); }\n\n"
     "    String imp43() { return new Imp43().pick43().hit43(); }\n"
     "}\n"},
};

static void jts_write_fixture(const char *tmp, int filler) {
    for (size_t i = 0; i < sizeof(JTS_FILES) / sizeof(JTS_FILES[0]); i++) {
        th_write_file(TH_PATH(tmp, JTS_FILES[i].path), JTS_FILES[i].text);
    }
    for (int i = 0; i < filler; i++) {
        char rel[128];
        char body[256];
        snprintf(rel, sizeof(rel), "src/main/java/fill/Fill%d.java", i);
        snprintf(body, sizeof(body),
                 "package fill;\n\npublic class Fill%d {\n"
                 "    public int value%d() { return %d; }\n}\n",
                 i, i, i);
        th_write_file(TH_PATH(tmp, rel), body);
    }
}

/* ── Store reads ─────────────────────────────────────────────────────── */

typedef struct {
    char tmp[256];
    char db_path[512];
    char project[512];
    sqlite3 *db;
} jts_index_t;

static int jts_index(jts_index_t *ix, int filler) {
    memset(ix, 0, sizeof(*ix));
    snprintf(ix->tmp, sizeof(ix->tmp), "/tmp/cbm_jts_XXXXXX");
    if (!cbm_mkdtemp(ix->tmp)) {
        return -1;
    }
    jts_write_fixture(ix->tmp, filler);
    snprintf(ix->db_path, sizeof(ix->db_path), "%s/jts.db", ix->tmp);
    cbm_pipeline_t *p = cbm_pipeline_new(ix->tmp, ix->db_path, CBM_MODE_FULL);
    if (!p) {
        return -1;
    }
    int rc = cbm_pipeline_run(p);
    snprintf(ix->project, sizeof(ix->project), "%s", cbm_pipeline_project_name(p));
    cbm_pipeline_free(p);
    if (rc != 0 || sqlite3_open_v2(ix->db_path, &ix->db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        return -1;
    }
    return 0;
}

static void jts_close(jts_index_t *ix) {
    if (ix->db) {
        sqlite3_close(ix->db);
    }
    th_cleanup(ix->tmp);
}

/* The CALLS edges from method `caller` whose callee text ends in `leaf`, as
 * "<qn without project and source root (java/, kotlin/, scala/ or
 * groovy/)>|<strategy>" lines; their count. */
static int jts_targets(jts_index_t *ix, const char *caller, const char *leaf, char *out,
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
        static const char *const roots[] = {".java.", ".kotlin.", ".scala.", ".groovy."};
        const char *shown = qn;
        for (size_t r = 0; r < sizeof(roots) / sizeof(roots[0]) && shown == qn; r++) {
            const char *root = strstr(qn, roots[r]);
            shown = root ? root + strlen(roots[r]) : qn;
        }
        size_t used = strlen(out);
        snprintf(out + used, out_len - used, "%s|%s\n", shown, strategy ? strategy : "");
        n++;
    }
    sqlite3_finalize(st);
    return n;
}

/* Exactly one CALLS edge for (caller, leaf): to `want` (QN below the source
 * root), drawn by the type engine (an lsp_* strategy). */
static int jts_expect_engine(jts_index_t *ix, const char *caller, const char *leaf,
                             const char *want) {
    char got[4096];
    int n = jts_targets(ix, caller, leaf, got, sizeof(got));
    char line[1024];
    snprintf(line, sizeof(line), "%s|lsp_", want);
    if (n == 1 && strncmp(got, line, strlen(line)) == 0) {
        return 1;
    }
    printf("\n  %s -> %s: want one engine edge to %s, have %d:\n%s", caller, leaf, want, n, got);
    return 0;
}

/* No CALLS edge for (caller, leaf) reaches a node whose QN contains `bad`. */
static int jts_expect_none_to(jts_index_t *ix, const char *caller, const char *leaf,
                              const char *bad) {
    char got[4096];
    (void)jts_targets(ix, caller, leaf, got, sizeof(got));
    if (!strstr(got, bad)) {
        return 1;
    }
    printf("\n  %s -> %s: an edge reaches %s:\n%s", caller, leaf, bad, got);
    return 0;
}

/* The one CALLS edge for (caller, leaf) reaches `want`, whatever drew it. */
static int jts_expect_edge_to(jts_index_t *ix, const char *caller, const char *leaf,
                              const char *want) {
    char got[4096];
    int n = jts_targets(ix, caller, leaf, got, sizeof(got));
    char line[1024];
    snprintf(line, sizeof(line), "%s|", want);
    if (n == 1 && strncmp(got, line, strlen(line)) == 0) {
        return 1;
    }
    printf("\n  %s -> %s: want one edge to %s, have %d:\n%s", caller, leaf, want, n, got);
    return 0;
}

/* No engine edge for (caller, leaf): the engine gives no answer there. */
static int jts_expect_no_engine(jts_index_t *ix, const char *caller, const char *leaf) {
    char got[4096];
    (void)jts_targets(ix, caller, leaf, got, sizeof(got));
    if (!strstr(got, "|lsp_")) {
        return 1;
    }
    printf("\n  %s -> %s: want no engine edge:\n%s", caller, leaf, got);
    return 0;
}

/* No engine edge for (caller, leaf) reaches a node whose QN contains `bad`
 * (a name-chain edge may: it is no engine answer). */
static int jts_expect_no_engine_to(jts_index_t *ix, const char *caller, const char *leaf,
                                   const char *bad) {
    char got[4096];
    (void)jts_targets(ix, caller, leaf, got, sizeof(got));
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

/* No CALLS edge at all for (caller, leaf). */
static int jts_expect_no_edge(jts_index_t *ix, const char *caller, const char *leaf) {
    char got[4096];
    int n = jts_targets(ix, caller, leaf, got, sizeof(got));
    if (n == 0) {
        return 1;
    }
    printf("\n  %s -> %s: want no edge, have %d:\n%s", caller, leaf, n, got);
    return 0;
}

/* The stored identities ("ty") of the definition `qn` (registry form) in the
 * LSP surface of `rel`, into out ("" when it has none); false when the
 * definition is not stored. */
static bool jts_stored_identities(jts_index_t *ix, const char *rel, const char *qn, char *out,
                                  size_t out_len) {
    out[0] = '\0';
    const char *sql = "SELECT coalesce(json_extract(e.value, '$.ty'), '') FROM lsp_surface s, "
                      "json_each(s.defs_json, '$.lsp') AS e WHERE s.project = ?1 AND "
                      "s.rel_path = ?2 AND json_extract(e.value, '$.qn') = ?3";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(st, 1, ix->project, -1, SQLITE_STATIC);
    sqlite3_bind_text(st, 2, rel, -1, SQLITE_STATIC);
    sqlite3_bind_text(st, 3, qn, -1, SQLITE_STATIC);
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
static int jts_expect_identities(jts_index_t *ix, const char *rel, const char *qn,
                                 const char *want) {
    char got[1024];
    if (jts_stored_identities(ix, rel, qn, got, sizeof(got)) && strcmp(got, want) == 0) {
        return 1;
    }
    printf("\n  %s: want stored identities \"%s\", have \"%s\"\n", qn, want, got);
    return 0;
}

/* ── Checks ──────────────────────────────────────────────────────────── */

typedef int (*jts_check_fn)(jts_index_t *ix);

static int jts_run(int filler, jts_check_fn check) {
    jts_index_t ix;
    if (jts_index(&ix, filler) != 0) {
        printf("\n  indexing the fixture failed\n");
        jts_close(&ix);
        return 0;
    }
    int ok = check(&ix);
    jts_close(&ix);
    return ok;
}

/* 1: `import lib.Foo;` binds the project class. */
static int jts_check_single_import(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "singleImport", "getId", "lib.Foo.getId");
    ok &= jts_expect_none_to(ix, "singleImport", "getId", "Decoys");
    return ok;
}

/* 2: `import ext.Service;` (a library) binds no project class, though the
 * project has other.Service; partner: shape 1. */
static int jts_check_external_import(jts_index_t *ix) {
    int ok = jts_expect_none_to(ix, "externalImport", "run", "other.Service");
    ok &= jts_expect_none_to(ix, "externalImport", "run", "Decoys");
    /* Partner: the project's other.Service imported binds its run. */
    ok &= jts_expect_engine(ix, "projectService", "run", "other.Service.run");
    return ok;
}

/* 3 and 4: one answer across the open packages, or none. */
static int jts_check_on_demand(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "onDemandOne", "spin", "p1.Widget.spin");
    ok &= jts_expect_engine(ix, "onDemandOther", "turn", "p2.Gadget.turn");
    ok &= jts_expect_no_engine(ix, "twin", "turn");
    /* The twins' tag() return different classes: a pick types seal(). */
    ok &= jts_expect_no_engine(ix, "twinTag", "seal");
    return ok;
}

/* 5: Factory.make()'s Process is app.Process (own package), not java.lang's. */
static int jts_check_java_lang_shadow(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "javaLangShadow", "begin", "app.Process.begin");
    ok &= jts_expect_engine(ix, "javaLangShadow", "make", "app.Factory.make");
    return ok;
}

/* 6: Inner written unqualified inside Outer, and Outer.Inner outside. */
static int jts_check_nested(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "nestedFromOuter", "depth", "lib.Outer.Inner.depth");
    ok &= jts_expect_engine(ix, "nestedQualified", "depth", "lib.Outer.Inner.depth");
    return ok;
}

/* 7: a static import of a method, and of a member type. */
static int jts_check_static(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "staticImport", "helper", "lib.Util.helper");
    ok &= jts_expect_engine(ix, "viaStatic", "depth", "lib.Outer.Inner.depth");
    return ok;
}

/* 8: the default package (same directory). */
static int jts_check_default_package(jts_index_t *ix) {
    return jts_expect_engine(ix, "usePing", "ping", "Def.ping");
}

/* 9: List<Item> written with java.util qualified; Item from the declaring
 * file's import. */
static int jts_check_generic_return(jts_index_t *ix) {
    return jts_expect_engine(ix, "genericReturn", "weigh", "lib2.Item.weigh");
}

/* 10: the field engine Car inherits from Base (another file). */
static int jts_check_inherited_field(jts_index_t *ix) {
    return jts_expect_engine(ix, "inheritedField", "boot", "lib.Engine.boot");
}

/* A JDK collection receiver never binds a project method by name, also
 * beside a library receiver of the same method name in one method. */
static int jts_check_jdk_receiver(jts_index_t *ix) {
    int ok = jts_expect_none_to(ix, "jdkReceiver", "isEmpty", "Decoys");
    ok &= jts_expect_none_to(ix, "mixedReceivers", "put", "Decoys");
    /* Partner: the project's Decoys receiver binds its isEmpty and put. */
    ok &= jts_expect_engine(ix, "decoyReceiver", "isEmpty", "decoy.Decoys.isEmpty");
    ok &= jts_expect_engine(ix, "decoyPut", "put", "decoy.Decoys.put");
    return ok;
}

/* 11: `new Entry()` under `import audit.entity.Entry;` runs the declared
 * constructor of audit.entity.Entry, never the annotation type of the same
 * name in audit.annotation. */
static int jts_check_constructor_import(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "constructorImport", "Entry", "audit.entity.Entry.Entry");
    ok &= jts_expect_none_to(ix, "constructorImport", "Entry", "audit.annotation");
    return ok;
}

/* 20: `new Mark()` under `import coll.Mark;` where coll.Holder3.Mark shares the
 * namespace-form QN: the cross run has no answer for the class, and the
 * per-file run's row (the import's class) draws the edge, as on the base;
 * never the name chain. */
static int jts_check_unresolved_ctor(jts_index_t *ix) {
    char got[4096];
    int n = jts_targets(ix, "makeMark", "Mark", got, sizeof(got));
    if (n == 1 && strstr(got, ".coll.Mark|lsp_constructor")) {
        return 1;
    }
    printf("\n  makeMark -> Mark: want one engine edge to coll.Mark, have %d:\n%s", n, got);
    return 0;
}

/* 22: a member type inherited from a supertype (JLS 8.5). Entry in a
 * HashMap subclass is java.util.Map.Entry: getKey() is a library call,
 * never a project method by name; Part2, inherited from a class of the same
 * file, binds its v2(). */
static int jts_check_inherited_member_type(jts_index_t *ix) {
    int ok = jts_expect_none_to(ix, "firstKeyNull", "getKey", "Decoys");
    ok &= jts_expect_engine(ix, "usePart", "v2", "lib.Nest2.Part2.v2");
    return ok;
}

/* 23: a decorator's call to its delegate, inner.area2() inside Framed.area2,
 * binds Shape2.area2 (javap: invokeinterface iface2/Shape2.area2): never the
 * calling method itself, the one implementer the calling file declares. */
static int jts_check_decorator(jts_index_t *ix) {
    /* One edge: never decoy.Decoys.area2, never Framed.area2 itself. */
    int ok = jts_expect_engine(ix, "area2", "area2", "iface2.Shape2.area2");
    /* 23b: inner.get() inside Framed3.get binds Supplier.get (javap:
     * invokeinterface iface3/Shape3.get, a library method): no project
     * method, neither the decoy nor the calling method. */
    ok &= jts_expect_none_to(ix, "get", "get", "Decoys");
    ok &= jts_expect_none_to(ix, "get", "get", "user.Framed3.get");
    return ok;
}

/* A package over two source trees: the class found in exactly one of them
 * answers; the class both define answers nothing. */
static int jts_check_split_package(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "splitTree", "probe", "split.Probe.probe");
    ok &= jts_expect_no_engine(ix, "splitDup", "probe");
    /* The two Dups' tagDup() return different classes: a pick types sealDup(). */
    ok &= jts_expect_no_engine(ix, "splitDupTag", "sealDup");
    /* Partner: the same chain through the class one tree has is typed. */
    ok &= jts_expect_engine(ix, "splitTreeTag", "sealProbe", "split.ProbeTag.sealProbe");
    return ok;
}

/* 24: a member type inherited from a project supertype of another file and
 * package shadows the single-type import, the own package and the
 * same-named classes (JLS 6.4.1, 8.5): Key24 and Val25 in Sub24 (extends
 * Base24) are Base24's, also inside Sub24's nested Inner24 and through
 * Sub24.mk25's return type in another file (javap: Base24$Key24.pick24,
 * then Right24.hit24). */
static int jts_check_inherited_project_member(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "inhImport", "hit24", "hit.Right24.hit24");
    ok &= jts_expect_engine(ix, "inhPackage", "hit25", "hit.Right25.hit25");
    ok &= jts_expect_engine(ix, "inhEnclosing", "hit24", "hit.Right24.hit24");
    ok &= jts_expect_engine(ix, "inhReturn", "hit25", "hit.Right25.hit25");
    return ok;
}

/* 26: a type parameter named like a class of the declaring package is the
 * parameter (class Box26<Item26>, method <Item26> pick26), never tp.Item26:
 * javac runs Other26.weigh26 for both. The step gives the spelling no
 * identity and its erasure no answer (the type argument is not the step's),
 * so no engine edge reaches Item26; partner: other26()'s Other26 types the
 * call. */
static int jts_check_type_param(jts_index_t *ix) {
    int ok = jts_expect_no_engine_to(ix, "tpClass", "weigh26", "tp.Item26");
    ok &= jts_expect_no_engine_to(ix, "tpMethod", "weigh26", "tp.Item26");
    ok &= jts_expect_engine(ix, "tpPartner", "weigh26", "tp.Other26.weigh26");
    return ok;
}

/* 27: Impl implements I2, `interface I2 extends i1.I1` (qualified), and I1
 * declares Z1: Z1 in Impl is I1.Z1, which shadows the imported i3.Z1; the
 * same through `interface I7 extends i1.I1, java.lang.Comparable<String>`. */
static int jts_check_qualified_interface(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "ifaceDeep", "hitC", "ec.RightC.hitC");
    ok &= jts_expect_engine(ix, "ifaceDotted2", "hitC", "ec.RightC.hitC");
    return ok;
}

/* 30: a library supertype another file's class spells bare (the shared
 * registrar keeps it as written) is of unknown package, no project type the
 * registry misses: the answers stand (rule ii), for a local's type in the
 * engine and for a field's type in the registrar. */
static int jts_check_bare_library_supertype(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "deep30", "ping28", "sv.Help28.ping28");
    ok &= jts_expect_engine(ix, "field30", "ping28", "sv.Help28.ping28");
    return ok;
}

/* 28, 29: a library supertype of the calling file's class (an import's
 * target, a spelling of an on-demand import's package) is no project type
 * the registry misses: the answer stands (rule ii). Main's same-package guess
 * for it (`<project>.<path>.Life28`) named no type and withheld the answer. */
static int jts_check_library_supertype(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "imported28", "ping28", "sv.Help28.ping28");
    ok &= jts_expect_engine(ix, "onDemand29", "ping28", "sv.Help28.ping28");
    return ok;
}

/* 31: a project supertype spelled through its owner is the nested type it
 * names, which the registry holds: no rule-(i) withholding, and its member
 * type answers (the reveal: q31.Key31 is the own package's twin). */
static int jts_check_owner_spelled_supertype(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "use31", "ping31", "q31.Help31.ping31");
    ok &= jts_expect_engine(ix, "key31", "turn31", "p31.Outer31.Inner31.Key31.turn31");
    return ok;
}

/* 32: a library type in a package the project also declares is outside
 * the index, not a project type the run cannot see: the answer stands (rule
 * ii, counted as "in a project package"). */
static int jts_check_library_split_package(jts_index_t *ix) {
    return jts_expect_engine(ix, "m32", "ping32", "app32.Help32.ping32");
}

/* 33: an interface-typed call binds the interface's method, never the one
 * implementer the calling file declares (main's rule drew OnlyImpl.run and
 * Sup.get); a library interface's method has no node, so no engine edge. */
static int jts_check_interface_call(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "viaIface", "run", "ia.Svc.run");
    ok &= jts_expect_no_engine_to(ix, "viaLibIface", "get", "ia.Caller.Sup.get");
    ok &= jts_expect_engine(ix, "viaPort", "open", "ib.Port.open");
    return ok;
}

/* 35: the engine chooses by name and argument count; where a farther
 * overload of that count exists, or the nearest class's method does not take
 * it, the argument types choose, and the inherited rule gives no answer. The
 * edge drawn at the site afterwards never reaches the nearer method. Where
 * the count leaves one method (h35), or the nearer one overrides (k35; g35,
 * whose farther parameter is a type variable and proves nothing), the rule
 * answers. A varargs method called with more arguments (v35): the shared
 * registrar's signature does not mark varargs, so the count does not fit and
 * the rule gives no answer; the edge drawn there reaches the method. */
static int jts_check_inherited_overload(jts_index_t *ix) {
    int ok = jts_expect_none_to(ix, "viaObject35", "f35", "p35.B35.f35");
    ok &= jts_expect_none_to(ix, "viaArity35", "m35", "p35.B35.m35");
    ok &= jts_expect_engine(ix, "viaPair35", "h35", "p35.B35.h35");
    ok &= jts_expect_engine(ix, "viaOverride35", "k35", "p35.B35.k35");
    ok &= jts_expect_engine(ix, "viaGeneric35", "g35", "p35.H35.g35");
    ok &= jts_expect_edge_to(ix, "viaVarargs35", "v35", "p35.B35.v35");
    return ok;
}

/* 36: a library class's constructor is a library call, its exact QN: no
 * edge reaches the project class of that name or its constructor; the
 * project class's own constructor binds. */
static int jts_check_library_constructor(jts_index_t *ix) {
    int ok = jts_expect_none_to(ix, "libMake36", "Factory36", "p36x.Factory36");
    ok &= jts_expect_engine(ix, "ownMake36", "Factory36", "p36x.Factory36.Factory36");
    return ok;
}

/* 37: types are a namespace of their own (JLS 6.5): Node37 written inside
 * Node37 names the class, not its constructor, so self37() returns Node37 and
 * the next call binds its method. */
static int jts_check_own_name(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "run37", "m37", "p37.Node37.m37");
    /* 38: inside Outer38.Inner38, Outer38 names the enclosing class past
     * its constructor, so back38() returns Outer38. */
    ok &= jts_expect_engine(ix, "chain38", "tag38", "p38.Outer38.tag38");
    return ok;
}

/* 39: the package table takes Java and Kotlin files only. A C# or VB.NET
 * namespace p39 is no member of the Java package p39: it neither shadows an
 * on-demand import in the own package (same39) nor makes two on-demand
 * imports declare the name (open39, gad39), so each stores javac's type as
 * its identity. A Kotlin class keeps its answer (knob39). The stored identity
 * binds this, not the edges: with the twins' methods named otherwise the
 * engine answers either way, and a twin's method of the call's name loses
 * the edge to the join's Class.method limit either way. */
static int jts_check_jvm_packages_only(jts_index_t *ix) {
    int ok = jts_expect_identities(ix, "src/main/java/p39/Local39.java", "p39.Local39.same39",
                                   "Widget39=l39.Widget39");
    ok &= jts_expect_identities(ix, "src/main/java/a39/Use39.java", "a39.Use39.open39",
                                "Widget39=l39.Widget39");
    ok &= jts_expect_identities(ix, "src/main/java/a39/Use39.java", "a39.Use39.gad39",
                                "Gadget39=l39.Gadget39");
    ok &= jts_expect_engine(ix, "same39", "spin39", "l39.Widget39.spin39");
    ok &= jts_expect_engine(ix, "open39", "spin39", "l39.Widget39.spin39");
    ok &= jts_expect_engine(ix, "gad39", "turn39", "l39.Gadget39.turn39");
    ok &= jts_expect_engine(ix, "knob39", "spin39k", "k39.Knob39.Knob39.spin39k");
    return ok;
}

/* 40: a Scala file's package is a project package, so a Java call on a Scala
 * class is no library call: the engine, whose registry holds no Scala type,
 * gives no answer and the name chain draws the call as on main (runS40). A
 * class of a package no file declares stays a library type: no edge, though
 * the project has a method of the call's name (runL40). */
static int jts_check_scala_receiver(jts_index_t *ix) {
    int ok = jts_expect_edge_to(ix, "runS40", "spin40", "s40.Thing40.Thing40.spin40");
    ok &= jts_expect_no_engine(ix, "runS40", "spin40");
    ok &= jts_expect_no_edge(ix, "runL40", "spin40");
    return ok;
}

/* 40, a stated limit: Groovy records no package, so the Java engine cannot
 * tell a Groovy class's package from a library's and takes the call as a
 * library call (no edge), where main's name chain drew one. */
static int jts_check_groovy_receiver_limit(jts_index_t *ix) {
    return jts_expect_no_edge(ix, "runG40", "turn40");
}

/* 41: inside Outer41, X41 is the member type, not the imported r41.X41: the
 * method X41() shares its QN, the registry keeps the method's label there,
 * and the file's own definitions name the member type. So X41() returns it
 * and Y41 extends it (both stored as q41.X41), and y.ping41() reaches
 * q41.Z41.ping41 through it, never r41.X41.ping41. 42: with the twin in the
 * own package the answer is the member type's as before. */
static int jts_check_member_beside_method(jts_index_t *ix) {
    int ok = jts_expect_identities(ix, "src/main/java/q41/Outer41.java", "q41.Y41", "X41=q41.X41");
    ok &= jts_expect_identities(ix, "src/main/java/q41/Outer41.java", "q41.Outer41.X41",
                                "X41=q41.X41");
    ok &= jts_expect_engine(ix, "run41", "ping41", "q41.Z41.ping41");
    ok &= jts_expect_engine(ix, "via41", "ping41", "q41.Z41.ping41");
    ok &= jts_expect_engine(ix, "use42", "ping42", "p42.Outer42.X42.ping42");
    return ok;
}

/* 43: Base43's file has a region the parser does not read (bad43). Java never
 * marks a type whose declaration meets one (CBM_MEMBERS_TYPES_UNREAD is
 * Kotlin's: its parser loses nested types there, Java's keeps them), so its
 * answers are as before: Base43's member Key43 over the single-type import
 * twin43.Key43, and the import twin43.Imp43, which no type declares as a
 * member (a Base43 marked as unread would withhold that one). Both calls
 * reach Right43. */
static int jts_check_parse_broken_base(jts_index_t *ix) {
    int ok = jts_expect_engine(ix, "inh43", "hit43", "hit43.Right43.hit43");
    ok &= jts_expect_engine(ix, "imp43", "hit43", "hit43.Right43.hit43");
    return ok;
}

/* Both routes draw the same engine edges for the fixture. Name-chain edges
 * are left out: their strategy and pick already differ between the routes on
 * main. */
static char *jts_engine_edges(jts_index_t *ix) {
    const char *sql = "SELECT group_concat(x, char(10)) FROM (SELECT s.name || '|' || "
                      "coalesce(json_extract(e.properties,'$.callee'),'') || '|' || "
                      "substr(t.qualified_name, length(?1) + 2) || '|' || "
                      "json_extract(e.properties,'$.strategy') AS x FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = 'CALLS' AND s.file_path NOT LIKE '%/fill/%' "
                      "AND json_extract(e.properties,'$.strategy') LIKE 'lsp%' ORDER BY x)";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return NULL;
    }
    sqlite3_bind_text(st, 1, ix->project, -1, SQLITE_STATIC);
    char *out = NULL;
    if (sqlite3_step(st) == SQLITE_ROW && sqlite3_column_text(st, 0)) {
        out = strdup((const char *)sqlite3_column_text(st, 0));
    }
    sqlite3_finalize(st);
    return out;
}

TEST(java_type_scope_routes_agree) {
    jts_index_t seq;
    jts_index_t par;
    int seq_rc = jts_index(&seq, 0);
    int par_rc = jts_index(&par, 60);
    char *a = seq_rc == 0 ? jts_engine_edges(&seq) : NULL;
    char *b = par_rc == 0 ? jts_engine_edges(&par) : NULL;
    int same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  sequential:\n%s\n  parallel:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    free(a);
    free(b);
    jts_close(&seq);
    jts_close(&par);
    ASSERT_TRUE(same);
    PASS();
}

/* ── Incremental: a one-file import edit ─────────────────────────────── */

static bool jts_pipeline(const char *repo, const char *db, cbm_incremental_route_t *route) {
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (!p) {
        return false;
    }
    bool ok = cbm_pipeline_set_project_name(p, "jtsinc");
    cbm_pipeline_set_persistence(p, false);
    ok = ok && cbm_pipeline_run(p) == 0;
    if (route) {
        *route = cbm_pipeline_incremental_test_last_route();
    }
    cbm_pipeline_free(p);
    return ok;
}

/* A file's whole text (malloc'd), or NULL. */
static char *jts_read_file(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    char *out = NULL;
    if (fseek(f, 0, SEEK_END) == 0) {
        long n = ftell(f);
        if (n >= 0 && fseek(f, 0, SEEK_SET) == 0) {
            out = (char *)malloc((size_t)n + 1);
            if (out && fread(out, 1, (size_t)n, f) != (size_t)n) {
                free(out);
                out = NULL;
            }
            if (out) {
                out[n] = '\0';
            }
        }
    }
    fclose(f);
    return out;
}

static bool jts_open(jts_index_t *ix, const char *db_path) {
    memset(ix, 0, sizeof(*ix));
    snprintf(ix->project, sizeof(ix->project), "%s", "jtsinc");
    if (sqlite3_open_v2(db_path, &ix->db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(ix->db);
        ix->db = NULL;
        return false;
    }
    return true;
}

/* `import lib.Foo;` in Main.java becomes `import lib.*;`. The closure repair
 * re-parses Main.java only; Main's genericReturn reads Repo.all()'s
 * List<Item>, whose Item identity (lib2.Item, from Repo.java's import) comes
 * from the stored surface of a file the repair does not re-parse, in a
 * package Main does not import. The repaired graph's engine edges are a full
 * index's of the edited tree. */
TEST(java_type_scope_incremental_import_edit) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "/tmp/cbm_jtsi_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(tmp));
    char repo[512];
    char inc_db[512];
    char full_db[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    jts_write_fixture(repo, 0);
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = jts_pipeline(repo, inc_db, NULL);
    char main_path[600];
    snprintf(main_path, sizeof(main_path), "%s/src/main/java/user/Main.java", repo);
    char *text = jts_read_file(main_path);
    const char *old = "import lib.Foo;\n";
    char *at = text ? strstr(text, old) : NULL;
    ok = ok && at;
    if (at) {
        char edited[8192];
        snprintf(edited, sizeof(edited), "%.*simport lib.*;\n%s", (int)(at - text), text,
                 at + strlen(old));
        th_write_file(main_path, edited);
    }
    free(text);
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && jts_pipeline(repo, inc_db, &route) && jts_pipeline(repo, full_db, NULL);
    if (route != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) {
        printf("\n  the edit did not take the closure repair (route %d)\n", (int)route);
        ok = false;
    }
    jts_index_t inc;
    jts_index_t full;
    bool inc_open = jts_open(&inc, inc_db);
    bool full_open = jts_open(&full, full_db);
    bool opened = inc_open && full_open;
    char *a = opened ? jts_engine_edges(&inc) : NULL;
    char *b = opened ? jts_engine_edges(&full) : NULL;
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  incremental:\n%s\n  full:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    ok = ok && same && opened &&
         jts_expect_engine(&inc, "genericReturn", "weigh", "lib2.Item.weigh") &&
         jts_expect_engine(&inc, "singleImport", "getId", "lib.Foo.getId");
    free(a);
    free(b);
    sqlite3_close(inc.db);
    sqlite3_close(full.db);
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* One statement on a writable connection; true when it changed exactly one row. */
static bool jts_exec_one(const char *db_path, const char *sql) {
    sqlite3 *db = NULL;
    bool ok = sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READWRITE, NULL) == SQLITE_OK &&
              sqlite3_exec(db, sql, NULL, NULL, NULL) == SQLITE_OK && sqlite3_changes(db) == 1;
    sqlite3_close(db);
    return ok;
}

/* The stored surface row of rel (malloc'd), or NULL. */
static char *jts_surface_row(const char *db_path, const char *rel) {
    sqlite3 *db = NULL;
    sqlite3_stmt *st = NULL;
    char *out = NULL;
    if (sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(db,
                           "SELECT defs_json FROM lsp_surface WHERE project = 'jtsinc' AND "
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

/* What one run of jts_old_codec_run left. */
typedef struct {
    cbm_incremental_route_t route; /* of the run on the rewritten store */
    bool row_same;                 /* Repo.java's row is a fresh index's */
    bool edges_same;               /* the engine edges are a fresh index's */
    bool engine_answer;            /* genericReturn's one edge to weigh: lib2.Item's, engine */
    bool engine_edge;              /* genericReturn has an engine edge to a weigh at all */
} jts_old_codec_t;

/* Repo.java's stored surface with "ty" removed from its defs, as a version-7
 * binary wrote them; with `old_envelope` the envelope's codec version is 7
 * as well, without it the envelope stays as this binary wrote it. Then the
 * edit of the import test, which declares no new name and re-parses Main.java
 * only: the edited tree indexed again on that store and fresh into another.
 * False when a step of that did not happen; what the run left is in *out. */
static bool jts_old_codec_run(bool old_envelope, jts_old_codec_t *out) {
    memset(out, 0, sizeof(*out));
    out->route = CBM_INCREMENTAL_ROUTE_NONE;
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "/tmp/cbm_jtsv_XXXXXX");
    if (!cbm_mkdtemp(tmp)) {
        return false;
    }
    char repo[512];
    char inc_db[512];
    char full_db[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    jts_write_fixture(repo, 0);
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = jts_pipeline(repo, inc_db, NULL);
    const char *repo_rel = "src/main/java/lib/Repo.java";
    char sql[1024];
    snprintf(sql, sizeof(sql),
             "UPDATE lsp_surface SET defs_json = json_set(defs_json, %s"
             "'$.lsp', json((SELECT json_group_array(json(json_remove(e.value, "
             "'$.ty'))) FROM json_each(lsp_surface.defs_json, '$.lsp') AS e))) "
             "WHERE project = 'jtsinc' AND rel_path = 'src/main/java/lib/Repo.java' "
             "AND instr(defs_json, '\"ty\":') > 0",
             old_envelope ? "'$.v', 7, " : "");
    bool rewritten = ok && jts_exec_one(inc_db, sql);
    if (!rewritten) {
        printf("\n  Repo.java's stored surface was not rewritten\n");
        ok = false;
    }
    char main_path[600];
    snprintf(main_path, sizeof(main_path), "%s/src/main/java/user/Main.java", repo);
    char *text = jts_read_file(main_path);
    const char *old = "import lib.Foo;\n";
    char *at = text ? strstr(text, old) : NULL;
    ok = ok && at;
    if (at) {
        char edited[8192];
        snprintf(edited, sizeof(edited), "%.*simport lib.*;\n%s", (int)(at - text), text,
                 at + strlen(old));
        th_write_file(main_path, edited);
    }
    free(text);
    ok = ok && jts_pipeline(repo, inc_db, &out->route) && jts_pipeline(repo, full_db, NULL);
    char *inc_row = jts_surface_row(inc_db, repo_rel);
    char *full_row = jts_surface_row(full_db, repo_rel);
    out->row_same = inc_row && full_row && strcmp(inc_row, full_row) == 0;
    /* The control is expected to differ from the fresh index: only the run
     * under test prints what differs. */
    if (!out->row_same && old_envelope) {
        printf("\n  route %d; Repo.java's row:\n  incremental: %s\n  full: %s\n", (int)out->route,
               inc_row ? inc_row : "(none)", full_row ? full_row : "(none)");
    }
    free(inc_row);
    free(full_row);
    jts_index_t inc;
    jts_index_t full;
    bool inc_open = jts_open(&inc, inc_db);
    bool full_open = jts_open(&full, full_db);
    bool opened = inc_open && full_open;
    char *a = opened ? jts_engine_edges(&inc) : NULL;
    char *b = opened ? jts_engine_edges(&full) : NULL;
    out->edges_same = a && b && strcmp(a, b) == 0;
    if (!out->edges_same && old_envelope) {
        printf("\n  incremental:\n%s\n  full:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    char got[4096] = "";
    int n = opened ? jts_targets(&inc, "genericReturn", "weigh", got, sizeof(got)) : -1;
    static const char want[] = "lib2.Item.weigh|lsp_";
    out->engine_answer = n == 1 && strncmp(got, want, sizeof(want) - 1) == 0;
    out->engine_edge = n > 0 && strstr(got, "|lsp_") != NULL;
    printf("  envelope %s: route %d, row equal %d, engine edges equal %d, genericReturn -> weigh "
           "%d edge(s), engine %d\n",
           old_envelope ? "7" : "as written", (int)out->route, (int)out->row_same,
           (int)out->edges_same, n, (int)out->engine_edge);
    ok = ok && opened && n >= 0;
    free(a);
    free(b);
    sqlite3_close(inc.db);
    sqlite3_close(full.db);
    th_cleanup(tmp);
    return ok;
}

/* A version-7 surface is not reused. The control: the same row without "ty"
 * under this binary's own envelope, and the same edit. That run takes the
 * closure repair and reuses the row, and Main's genericReturn, which needs the
 * lib2.Item identity of Repo.all()'s List<Item>, has no engine answer: so the
 * edit is no reason for a full rebuild, and a reused row shows. With the
 * envelope at 7 the version alone sends the run to a full rebuild: Repo.java's
 * row afterwards is a full index's, the graph's engine edges are a full
 * index's of the edited tree, and genericReturn keeps lib2.Item.weigh. */
TEST(java_type_scope_old_codec_surface_not_reused) {
    jts_old_codec_t control;
    jts_old_codec_t run;
    bool control_ran = jts_old_codec_run(false, &control);
    bool ran = jts_old_codec_run(true, &run);
    ASSERT_TRUE(control_ran);
    ASSERT_EQ(control.route, CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    ASSERT_FALSE(control.row_same);
    ASSERT_FALSE(control.engine_edge);
    ASSERT_TRUE(ran);
    ASSERT_EQ(run.route, CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    ASSERT_TRUE(run.row_same);
    ASSERT_TRUE(run.edges_same);
    ASSERT_TRUE(run.engine_answer);
    PASS();
}

/* A one-file edit (`append` added at the end of `rel`) through the
 * incremental route: the repaired graph's engine edges are a fresh full
 * index's of the edited tree, and the inherited project member types still
 * answer (javac: Right24 / Right25). */
/* The fixture indexed, `append` added at the end of `rel`, then the edited
 * tree indexed again on the same store (it must take the closure repair) and
 * fresh into another: both opened in *inc and *full; tmp is the work dir. */
static bool jts_incremental_pair(const char *rel, const char *append, char *tmp, size_t tmp_len,
                                 jts_index_t *inc, jts_index_t *full) {
    snprintf(tmp, tmp_len, "/tmp/cbm_jtsa_XXXXXX");
    if (!cbm_mkdtemp(tmp)) {
        return false;
    }
    char repo[512];
    char inc_db[512];
    char full_db[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    jts_write_fixture(repo, 0);
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = jts_pipeline(repo, inc_db, NULL);
    char path[600];
    snprintf(path, sizeof(path), "%s/%s", repo, rel);
    char *text = jts_read_file(path);
    ok = ok && text;
    if (text) {
        char edited[8192];
        snprintf(edited, sizeof(edited), "%s%s", text, append);
        th_write_file(path, edited);
    }
    free(text);
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && jts_pipeline(repo, inc_db, &route) && jts_pipeline(repo, full_db, NULL);
    if (route != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) {
        printf("\n  %s: the edit did not take the closure repair (route %d)\n", rel, (int)route);
        ok = false;
    }
    bool opened = jts_open(inc, inc_db) && jts_open(full, full_db);
    return ok && opened;
}

static void jts_incremental_close(char *tmp, jts_index_t *inc, jts_index_t *full) {
    if (inc->db) {
        sqlite3_close(inc->db);
    }
    if (full->db) {
        sqlite3_close(full->db);
    }
    th_cleanup(tmp);
}

/* A one-file edit through the closure repair: its engine edges are a fresh
 * full index's of the edited tree, and `check` holds on it. */
static bool jts_incremental_append(const char *rel, const char *append, jts_check_fn check) {
    char tmp[256];
    jts_index_t inc = {0};
    jts_index_t full = {0};
    bool ok = jts_incremental_pair(rel, append, tmp, sizeof(tmp), &inc, &full);
    char *a = ok ? jts_engine_edges(&inc) : NULL;
    char *b = ok ? jts_engine_edges(&full) : NULL;
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  incremental:\n%s\n  full:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    ok = ok && same && check(&inc);
    free(a);
    free(b);
    jts_incremental_close(tmp, &inc, &full);
    return ok;
}

/* 34: the closure repair lacks a supertype the run's index holds (its QN two
 * source trees define, so it has no identity): rule (i)'s closure arm gives
 * no engine answer there (counted: java.unseen closure) and the name chain
 * draws, where a full index walks the registered type and answers. A defect
 * of the closure, shown, not hidden. */
TEST(java_type_scope_incremental_closure_lacks_supertype) {
    char tmp[256];
    jts_index_t inc = {0};
    jts_index_t full = {0};
    bool ok = jts_incremental_pair("src/main/java/q34/Sub34.java", "\n", tmp, sizeof(tmp), &inc,
                                   &full);
    ok = ok && jts_expect_engine(&full, "m34", "ping34", "q34.Help34.ping34");
    ok = ok && jts_expect_no_engine(&inc, "m34", "ping34");
    jts_incremental_close(tmp, &inc, &full);
    ASSERT_TRUE(ok);
    PASS();
}

/* The edit: a newline appended to the subclass's file. */
TEST(java_type_scope_incremental_inherited_member) {
    ASSERT_TRUE(jts_incremental_append("src/main/java/msub/Sub24.java", "\n",
                                       jts_check_inherited_project_member));
    PASS();
}

/* The supertype's own file is the edited one. */
TEST(java_type_scope_incremental_supertype_edit) {
    ASSERT_TRUE(jts_incremental_append("src/main/java/mbase/Base24.java", "\n",
                                       jts_check_inherited_project_member));
    PASS();
}

/* The split package's calling file is the edited one: the closure repair
 * answers as a full index (its registry is partial, and the index does not
 * hold Base32 either). */
TEST(java_type_scope_incremental_library_split_package) {
    ASSERT_TRUE(
        jts_incremental_append("src/main/java/app32/C32.java", "\n", jts_check_library_split_package));
    PASS();
}

/* 39 through the closure repair: the edited file's run builds the package
 * table from the stored namespaces of the unchanged files, the C# and the
 * VB.NET one among them, and answers as a full index. */
TEST(java_type_scope_incremental_jvm_packages_only) {
    ASSERT_TRUE(
        jts_incremental_append("src/main/java/a39/Use39.java", "\n", jts_check_jvm_packages_only));
    PASS();
}

/* 41 through the closure repair: Outer41.java is the edited file, so its
 * identities are resolved again in the closure. */
TEST(java_type_scope_incremental_member_beside_method) {
    ASSERT_TRUE(jts_incremental_append("src/main/java/q41/Outer41.java", "\n",
                                       jts_check_member_beside_method));
    PASS();
}

/* 40 through the closure repair: the Scala file is unchanged, and its
 * package comes from its stored namespace. */
TEST(java_type_scope_incremental_scala_receiver) {
    ASSERT_TRUE(
        jts_incremental_append("src/main/java/a40/UseSG40.java", "\n", jts_check_scala_receiver));
    PASS();
}

/* Every CALLS edge out of user/Main.java, one sorted line each, the project
 * prefix dropped. */
static char *jts_main_edges(jts_index_t *ix) {
    const char *sql = "SELECT group_concat(x, char(10)) FROM (SELECT s.name || '|' || "
                      "coalesce(json_extract(e.properties,'$.callee'),'') || '|' || "
                      "substr(t.qualified_name, length(?1) + 2) || '|' || "
                      "json_extract(e.properties,'$.strategy') AS x FROM edges e "
                      "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
                      "WHERE e.type = 'CALLS' AND s.file_path LIKE '%user/Main.java' ORDER BY x)";
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(ix->db, sql, -1, &st, NULL) != SQLITE_OK) {
        return NULL;
    }
    sqlite3_bind_text(st, 1, ix->project, -1, SQLITE_STATIC);
    char *out = NULL;
    if (sqlite3_step(st) == SQLITE_ROW) {
        const unsigned char *text = sqlite3_column_text(st, 0);
        out = strdup(text ? (const char *)text : "");
    }
    sqlite3_finalize(st);
    return out;
}

/* A body edit (a newline) of Main.java, which calls run() on ext.Service (a
 * library type; the project has other.Service): the closure repair re-parses
 * Main.java alone and has no shared registry, and its CALLS edges must be a
 * full index's: no edge for that call (a library receiver), never the name
 * guess other.Service.run or Decoys.run. */
TEST(java_type_scope_incremental_library_receiver) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "/tmp/cbm_jtsl_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(tmp));
    char repo[512];
    char inc_db[512];
    char full_db[512];
    snprintf(repo, sizeof(repo), "%s/repo", tmp);
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", tmp);
    snprintf(full_db, sizeof(full_db), "%s/full.db", tmp);
    jts_write_fixture(repo, 0);
    cbm_pipeline_incremental_test_reset_faults();
    bool ok = jts_pipeline(repo, inc_db, NULL);
    char main_path[600];
    snprintf(main_path, sizeof(main_path), "%s/src/main/java/user/Main.java", repo);
    char *text = jts_read_file(main_path);
    ok = ok && text;
    if (text) {
        char edited[8192];
        snprintf(edited, sizeof(edited), "%s\n", text);
        th_write_file(main_path, edited);
    }
    free(text);
    cbm_incremental_route_t route = CBM_INCREMENTAL_ROUTE_NONE;
    ok = ok && jts_pipeline(repo, inc_db, &route) && jts_pipeline(repo, full_db, NULL);
    if (route != CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR) {
        printf("\n  the edit did not take the closure repair (route %d)\n", (int)route);
        ok = false;
    }
    jts_index_t inc;
    jts_index_t full;
    bool inc_open = jts_open(&inc, inc_db);
    bool full_open = jts_open(&full, full_db);
    bool opened = inc_open && full_open;
    char *a = opened ? jts_main_edges(&inc) : NULL;
    char *b = opened ? jts_main_edges(&full) : NULL;
    bool same = a && b && strcmp(a, b) == 0;
    if (!same) {
        printf("\n  incremental:\n%s\n  full:\n%s\n", a ? a : "(none)", b ? b : "(none)");
    }
    ok = ok && same && opened && jts_expect_none_to(&inc, "externalImport", "run", "Service") &&
         jts_expect_none_to(&inc, "externalImport", "run", "Decoys");
    free(a);
    free(b);
    sqlite3_close(inc.db);
    sqlite3_close(full.db);
    th_cleanup(tmp);
    ASSERT_TRUE(ok);
    PASS();
}

/* ── Growth (counted work, never time) ───────────────────────────────── */

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
/* The package table: `packages` packages over `dirs` directories each. Its
 * build sorts (n log n comparisons); a lookup is a binary search plus the
 * package's own modules. Returns the build's work; *lookup_work the work of
 * 100 lookups of present packages. */
static uint64_t jts_table_work(int packages, int dirs, uint64_t *lookup_work) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int n = packages * dirs;
    const char **pkg = calloc((size_t)n, sizeof(char *));
    const char **mod = calloc((size_t)n, sizeof(char *));
    for (int p = 0; p < packages; p++) {
        for (int d = 0; d < dirs; d++) {
            pkg[p * dirs + d] = cbm_arena_sprintf(&arena, "com.acme.p%d", (p * 7919) % packages);
            mod[p * dirs + d] =
                cbm_arena_sprintf(&arena, "proj.m%d.src.main.java.com.acme.p%d", d, p);
        }
    }
    uint64_t before = cbm_pxc_packages_test_work();
    const cbm_pxc_packages_t *t = cbm_pxc_packages_from_pairs(&arena, pkg, mod, n);
    uint64_t build = cbm_pxc_packages_test_work() - before;
    before = cbm_pxc_packages_test_work();
    for (int i = 0; i < 100; i++) {
        char key[64];
        snprintf(key, sizeof(key), "com.acme.p%d", (i * 31) % packages);
        const char *const *mods = NULL;
        (void)cbm_pxc_package_modules(t, key, strlen(key), &mods);
    }
    *lookup_work = cbm_pxc_packages_test_work() - before;
    free(pkg);
    free(mod);
    cbm_arena_destroy(&arena);
    return build;
}

/* Packages x directories at 1x, 4x, 16x: the build stays within n log n,
 * a lookup within log n (no lookup walks the table). */
TEST(java_type_scope_growth_package_table) {
    uint64_t look1 = 0;
    uint64_t look4 = 0;
    uint64_t look16 = 0;
    uint64_t b1 = jts_table_work(50, 3, &look1);
    uint64_t b4 = jts_table_work(200, 3, &look4);
    uint64_t b16 = jts_table_work(800, 3, &look16);
    double logs = log2(2400.0) / log2(150.0); /* the log factor between 1x and 16x */
    printf("\n  table build %llu / %llu / %llu, 100 lookups %llu / %llu / %llu\n",
           (unsigned long long)b1, (unsigned long long)b4, (unsigned long long)b16,
           (unsigned long long)look1, (unsigned long long)look4, (unsigned long long)look16);
    ASSERT_TRUE(b1 > 0 && look1 > 0);
    ASSERT_TRUE((double)b16 <= (double)b1 * 16.0 * logs * 1.25);
    ASSERT_TRUE((double)look16 <= (double)look1 * logs * 1.25);
    PASS();
}

/* One file's step over its import rows: `imports` single-type imports of
 * project classes of one package (in one directory) among `classes` classes,
 * the calling-file table built and read. Returns the counted work (the step's
 * and the table's). *identities: the identities found. */
static uint64_t jts_rows_work(int imports, int classes, int *identities) {
    cbm_registry_t *reg = cbm_registry_new();
    CBMArena arena;
    cbm_arena_init(&arena);
    const char **types = calloc((size_t)classes, sizeof(char *));
    for (int c = 0; c < classes; c++) {
        char name[32];
        snprintf(name, sizeof(name), "C%d", c);
        char *qn = cbm_arena_sprintf(&arena, "proj.src.main.java.q.C%d", c);
        cbm_registry_add(reg, name, qn, "Class", false);
        types[c] = qn;
    }
    const char *pkg[] = {"q"};
    const char *mod[] = {"proj.src.main.java.q"};
    const cbm_pxc_packages_t *t =
        cbm_pxc_packages_from_pairs_types(&arena, pkg, mod, 1, types, classes);
    free(types);
    CBMImport *rows = calloc((size_t)imports, sizeof(CBMImport));
    for (int i = 0; i < imports; i++) {
        int c = (int)(((long long)i * 7919) % classes);
        rows[i].local_name = cbm_arena_sprintf(&arena, "C%d", c);
        rows[i].module_path = cbm_arena_sprintf(&arena, "q.C%d", c);
    }
    CBMFileResult *fr = calloc(1, sizeof(*fr));
    fr->imports.items = rows;
    fr->imports.count = imports;
    fr->namespace_name = "app";
    cbm_pipeline_ctx_t *ctx = calloc(1, sizeof(*ctx));
    ctx->registry = reg;
    uint64_t before = cbm_type_scope_test_work() + cbm_pxc_packages_test_work();
    CBMArena scratch;
    cbm_arena_init(&scratch);
    cbm_type_scope_file_t *fs = cbm_pxc_file_scope(ctx, CBM_LANG_JAVA, fr, "proj.src.main.java.app",
                                                   NULL, NULL, 0, t, &scratch);
    const char *const *locals = NULL;
    const char *const *qns = NULL;
    *identities = cbm_type_scope_file_imports(fs, &locals, &qns);
    cbm_type_scope_file_end(fs);
    uint64_t work = cbm_type_scope_test_work() + cbm_pxc_packages_test_work() - before;
    cbm_arena_destroy(&scratch);
    free(ctx);
    free(fr);
    free(rows);
    cbm_registry_free(reg);
    cbm_arena_destroy(&arena);
    return work;
}

/* A file with very many imports: the work grows with the imports (1x, 4x,
 * 16x) and not faster; every import of a project class finds its one class. */
TEST(java_type_scope_growth_many_imports) {
    int id1 = 0;
    int id4 = 0;
    int id16 = 0;
    uint64_t w1 = jts_rows_work(100, 4000, &id1);
    uint64_t w4 = jts_rows_work(400, 4000, &id4);
    uint64_t w16 = jts_rows_work(1600, 4000, &id16);
    printf("\n  imports 100/400/1600: work %llu / %llu / %llu, identities %d / %d / %d\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16, id1, id4, id16);
    ASSERT_TRUE(id1 > 0 && id4 > id1 && id16 > id4);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* A package with very many classes: a file importing a few of them does the
 * same work whatever the package's size (1x, 4x, 16x): nothing scans the
 * package. */
TEST(java_type_scope_growth_large_package) {
    int ida = 0;
    int idb = 0;
    int idc = 0;
    uint64_t w1 = jts_rows_work(20, 1000, &ida);
    uint64_t w4 = jts_rows_work(20, 4000, &idb);
    uint64_t w16 = jts_rows_work(20, 16000, &idc);
    printf("\n  package 1000/4000/16000 classes, 20 imports: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(ida == 20 && idb == 20 && idc == 20);
    ASSERT_TRUE((double)w16 <= (double)w1 * 1.25);
    PASS();
}

/* One package `big` over `m` directories, one class C<i> each: every
 * directory's file of package big imports two classes of big by name and
 * writes a third of another directory, which its own package names. Over all
 * m files: the table's and the type index's build, each file's import map and
 * the third spelling. Returns the counted work; *identities the identities
 * found (3 per file). */
static uint64_t jts_spread_work(int m, int *identities) {
    cbm_registry_t *reg = cbm_registry_new();
    CBMArena arena;
    cbm_arena_init(&arena);
    const char **pkg = calloc((size_t)m, sizeof(char *));
    const char **mod = calloc((size_t)m, sizeof(char *));
    const char **types = calloc((size_t)m, sizeof(char *));
    for (int i = 0; i < m; i++) {
        char name[32];
        snprintf(name, sizeof(name), "C%d", i);
        pkg[i] = "big";
        mod[i] = cbm_arena_sprintf(&arena, "proj.m%d.src.main.java.big", i);
        types[i] = cbm_arena_sprintf(&arena, "%s.C%d", mod[i], i);
        cbm_registry_add(reg, name, types[i], "Class", false);
    }
    cbm_pipeline_ctx_t *ctx = calloc(1, sizeof(*ctx));
    ctx->registry = reg;
    uint64_t before = cbm_type_scope_test_work() + cbm_pxc_packages_test_work();
    const cbm_pxc_packages_t *t = cbm_pxc_packages_from_pairs_types(&arena, pkg, mod, m, types, m);
    *identities = 0;
    for (int i = 0; i < m; i++) {
        CBMImport rows[2];
        memset(rows, 0, sizeof(rows));
        for (int r = 0; r < 2; r++) {
            int c = (i + 1 + r) % m;
            rows[r].local_name = cbm_arena_sprintf(&arena, "C%d", c);
            rows[r].module_path = cbm_arena_sprintf(&arena, "big.C%d", c);
        }
        CBMFileResult fr;
        memset(&fr, 0, sizeof(fr));
        fr.imports.items = rows;
        fr.imports.count = 2;
        fr.namespace_name = "big";
        CBMArena scratch;
        cbm_arena_init(&scratch);
        cbm_type_scope_file_t *fs =
            cbm_pxc_file_scope(ctx, CBM_LANG_JAVA, &fr, mod[i], NULL, NULL, 0, t, &scratch);
        const char *const *locals = NULL;
        const char *const *qns = NULL;
        int n = cbm_type_scope_file_imports(fs, &locals, &qns);
        for (int k = 0; k < n; k++) {
            *identities += qns[k] && strncmp(qns[k], "proj.m", 6) == 0;
        }
        char third[32];
        snprintf(third, sizeof(third), "C%d", (i + m - 1) % m);
        *identities += cbm_type_scope_resolve(fs, third, strlen(third)) != NULL;
        cbm_type_scope_file_end(fs);
        cbm_arena_destroy(&scratch);
    }
    uint64_t work = cbm_type_scope_test_work() + cbm_pxc_packages_test_work() - before;
    free(ctx);
    free(pkg);
    free(mod);
    free(types);
    cbm_registry_free(reg);
    cbm_arena_destroy(&arena);
    return work;
}

/* Directories per package at 1x, 4x, 16x (100 / 400 / 1,600): the work over
 * all files grows with them and a log factor (the sorted index), never with
 * their square; every file finds its three classes. */
TEST(java_type_scope_growth_package_spread) {
    int id1 = 0;
    int id4 = 0;
    int id16 = 0;
    uint64_t w1 = jts_spread_work(100, &id1);
    uint64_t w4 = jts_spread_work(400, &id4);
    uint64_t w16 = jts_spread_work(1600, &id16);
    double logs = log2(1600.0) / log2(100.0);
    printf("\n  one package over 100/400/1600 directories: work %llu / %llu / %llu, "
           "identities %d / %d / %d\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16, id1, id4,
           id16);
    ASSERT_TRUE(id1 == 300 && id4 == 1200 && id16 == 4800);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * logs * 1.25);
    PASS();
}

/* The inherited-member walk over a supertype chain of n types: C<i> extends
 * C<i+1> and C<i+2> (a diamond at every step: each type is met twice), the
 * last declaring the member type M; and the same chain closed into a cycle
 * (the last extends C0) without M. Returns the counted work; *found whether
 * M was found. */
static uint64_t jts_chain_work(int n, bool cycle, bool *found) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &arena);
    for (int i = 0; i < n; i++) {
        CBMRegisteredType t;
        memset(&t, 0, sizeof(t));
        t.qualified_name = cbm_arena_sprintf(&arena, "ch.C%d", i);
        t.short_name = cbm_arena_sprintf(&arena, "C%d", i);
        const char **sup = (const char **)cbm_arena_alloc(&arena, 3 * sizeof(char *));
        int k = 0;
        if (i + 1 < n) {
            sup[k++] = cbm_arena_sprintf(&arena, "ch.C%d", i + 1);
        } else if (cycle) {
            sup[k++] = "ch.C0";
        }
        if (i + 2 < n) {
            sup[k++] = cbm_arena_sprintf(&arena, "ch.C%d", i + 2);
        }
        sup[k] = NULL;
        t.embedded_types = sup;
        cbm_registry_add_type(&reg, t);
    }
    if (!cycle) {
        CBMRegisteredType m;
        memset(&m, 0, sizeof(m));
        m.qualified_name = cbm_arena_sprintf(&arena, "ch.C%d.M", n - 1);
        m.short_name = "M";
        cbm_registry_add_type(&reg, m);
    }
    cbm_registry_finalize(&reg);
    (void)cbm_lsp_work_take();
    *found = cbm_java_test_inherited_member(&reg, &arena, "ch.C0", "M") != NULL;
    uint64_t work = cbm_lsp_work_take();
    cbm_arena_destroy(&arena);
    return work;
}

/* A supertype chain of 50 / 200 / 800 types: the member at its end is found
 * (no cap decides it), the cycle ends, and the counted work grows linearly
 * with the chain. */
/* One file: a class nested k deep whose innermost class has an ancestry of
 * depth d resolves one type name n times. The counted work of the per-file
 * engine (step 0 runs once per enclosing classes and name). */
static uint64_t jts_step0_work(int n, int k, int d) {
    size_t cap = (size_t)(n + k + d) * 96 + 1024;
    char *src = malloc(cap);
    if (!src) {
        return 0;
    }
    size_t at = 0;
    at += (size_t)snprintf(src + at, cap - at, "package g;\n\nclass Help {\n}\n");
    for (int i = 0; i < d; i++) {
        if (i + 1 < d) {
            at += (size_t)snprintf(src + at, cap - at, "class A%d extends A%d {\n}\n", i, i + 1);
        } else {
            at += (size_t)snprintf(src + at, cap - at, "class A%d {\n}\n", i);
        }
    }
    for (int i = 0; i + 1 < k; i++) {
        at += (size_t)snprintf(src + at, cap - at, "class O%d {\n", i);
    }
    at += (size_t)snprintf(src + at, cap - at, "class O%d extends A0 {\n void m() {\n", k - 1);
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at, "  Help h%d = new Help();\n", i);
    }
    at += (size_t)snprintf(src + at, cap - at, " }\n");
    for (int i = 0; i < k; i++) {
        at += (size_t)snprintf(src + at, cap - at, "}\n");
    }
    (void)cbm_lsp_work_take();
    CBMFileResult *r =
        cbm_extract_file(src, (int)at, CBM_LANG_JAVA, "g", "src/g/Main.java", 0, NULL, NULL);
    uint64_t work = cbm_lsp_work_take();
    if (r) {
        cbm_free_result(r);
    }
    free(src);
    return work;
}

/* n resolutions in a class nested k deep with an ancestry of depth d, all three
 * at 1x, 4x, 16x: the counted work grows linearly (step 0 walks the classes and
 * the ancestry once per name, not once per resolution). */
TEST(java_type_scope_growth_step0) {
    uint64_t w1 = jts_step0_work(32, 2, 4);
    uint64_t w4 = jts_step0_work(128, 8, 16);
    uint64_t w16 = jts_step0_work(512, 32, 64);
    printf("\n  step 0, n/k/d 32/2/4, 128/8/16, 512/32/64: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* One file: `class O extends A0` (an ancestry of d classes) holds n nested
 * classes, each followed by a method declaring a `Help` local. Every nested
 * class is a push and a pop of the enclosing classes, so step 0 runs again
 * after each; the walk of O's ancestry is kept per (class, name), once. The
 * per-file engine's counted work. The local has no initializer call: a
 * method lookup in the per-file registry scans its functions (main's), which
 * would add work growing with n times the file's methods. */
static uint64_t jts_epoch_work(int n, int d) {
    size_t cap = (size_t)(n + d) * 96 + 1024;
    char *src = malloc(cap);
    if (!src) {
        return 0;
    }
    size_t at = 0;
    at += (size_t)snprintf(src + at, cap - at, "package g;\n\nclass Help {\n}\n");
    for (int i = 0; i < d; i++) {
        if (i + 1 < d) {
            at += (size_t)snprintf(src + at, cap - at, "class A%d extends A%d {\n}\n", i, i + 1);
        } else {
            at += (size_t)snprintf(src + at, cap - at, "class A%d {\n}\n", i);
        }
    }
    at += (size_t)snprintf(src + at, cap - at, "class O extends A0 {\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at,
                               " class N%d {\n }\n void m%d() { Help h = null; }\n", i, i);
    }
    at += (size_t)snprintf(src + at, cap - at, "}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r =
        cbm_extract_file(src, (int)at, CBM_LANG_JAVA, "g", "src/g/Main.java", 0, NULL, NULL);
    uint64_t work = cbm_lsp_work_take();
    if (r) {
        cbm_free_result(r);
    }
    free(src);
    return work;
}

/* n nested classes in a class with an ancestry of depth d, both at 1x, 4x,
 * 16x: the counted work grows linearly (one ancestry walk per class and
 * name, not one per class body segment). */
TEST(java_type_scope_growth_nested_epochs) {
    uint64_t w1 = jts_epoch_work(50, 10);
    uint64_t w4 = jts_epoch_work(200, 40);
    uint64_t w16 = jts_epoch_work(800, 160);
    printf("\n  nested classes n/d 50/10, 200/40, 800/160: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* The shared registrar over n methods `Help mI(Help h)` of `g.O extends
 * g.A0` (an ancestry of d classes): every parameter and return type is a
 * member lookup on O's ancestry, kept per (owner, name), once. Its counted
 * work. */
static uint64_t jts_registrar_work(int n, int d) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int total = d + 2 + n;
    CBMLSPDef *defs = (CBMLSPDef *)cbm_arena_alloc(&arena, (size_t)total * sizeof(*defs));
    if (!defs) {
        cbm_arena_destroy(&arena);
        return 0;
    }
    memset(defs, 0, (size_t)total * sizeof(*defs));
    int k = 0;
    for (int i = 0; i < d; i++, k++) {
        defs[k].qualified_name = cbm_arena_sprintf(&arena, "g.A%d", i);
        defs[k].short_name = cbm_arena_sprintf(&arena, "A%d", i);
        defs[k].embedded_types = i + 1 < d ? cbm_arena_sprintf(&arena, "g.A%d", i + 1) : NULL;
    }
    defs[k].qualified_name = "g.O";
    defs[k].short_name = "O";
    defs[k++].embedded_types = "g.A0";
    defs[k].qualified_name = "g.Help";
    defs[k++].short_name = "Help";
    for (int i = 0; i < d + 2; i++) {
        defs[i].label = "Class";
        defs[i].lang = CBM_LANG_JAVA;
        defs[i].namespace_name = "g";
        defs[i].type_scope = "Help=g.Help";
    }
    static const char *const params[] = {"Help"};
    for (int i = 0; i < n; i++, k++) {
        defs[k].qualified_name = cbm_arena_sprintf(&arena, "g.O.m%d", i);
        defs[k].short_name = cbm_arena_sprintf(&arena, "m%d", i);
        defs[k].label = "Method";
        defs[k].lang = CBM_LANG_JAVA;
        defs[k].namespace_name = "g";
        defs[k].receiver_type = "g.O";
        defs[k].return_types = "Help";
        defs[k].signature_param_types = (const char **)params;
        defs[k].signature_param_count = 1;
        defs[k].type_scope = "Help=g.Help";
    }
    (void)cbm_lsp_work_take();
    CBMTypeRegistry *reg = cbm_java_build_cross_registry(&arena, defs, total);
    uint64_t work = cbm_lsp_work_take();
    cbm_arena_destroy(&arena);
    return reg ? work : 0;
}

/* n signatures of a class with an ancestry of depth d, both at 1x, 4x, 16x:
 * the registrar's counted work grows linearly. */
TEST(java_type_scope_growth_registrar_walks) {
    uint64_t w1 = jts_registrar_work(50, 10);
    uint64_t w4 = jts_registrar_work(200, 40);
    uint64_t w16 = jts_registrar_work(800, 160);
    printf("\n  registrar signatures n/d 50/10, 200/40, 800/160: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* A chain of d classes g.A0 extends g.A1 ... each declaring f(Object) (an
 * override at every level), g.C extends g.A0, and one method making n calls
 * c.f(o): the inherited rule's farther walk is kept per (declaring class,
 * name, argument count), so it runs once. The cross engine's counted work,
 * and how many calls it answers (each by A0.f). */
static uint64_t jts_inherit_work(int n, int d, int *answered) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int total = 2 * d + 1;
    CBMLSPDef *defs = (CBMLSPDef *)cbm_arena_alloc(&arena, (size_t)total * sizeof(*defs));
    size_t cap = (size_t)n * 16 + 256;
    char *src = malloc(cap);
    if (!defs || !src) {
        free(src);
        cbm_arena_destroy(&arena);
        return 0;
    }
    memset(defs, 0, (size_t)total * sizeof(*defs));
    static const char *const params[] = {"java.lang.Object"};
    int k = 0;
    for (int i = 0; i < d; i++) {
        defs[k].qualified_name = cbm_arena_sprintf(&arena, "g.A%d", i);
        defs[k].short_name = cbm_arena_sprintf(&arena, "A%d", i);
        defs[k].label = "Class";
        defs[k].lang = CBM_LANG_JAVA;
        defs[k].def_module_qn = "g";
        defs[k].embedded_types = i + 1 < d ? cbm_arena_sprintf(&arena, "g.A%d", i + 1) : NULL;
        k++;
        defs[k].qualified_name = cbm_arena_sprintf(&arena, "g.A%d.f", i);
        defs[k].short_name = "f";
        defs[k].label = "Method";
        defs[k].lang = CBM_LANG_JAVA;
        defs[k].def_module_qn = "g";
        defs[k].receiver_type = cbm_arena_sprintf(&arena, "g.A%d", i);
        defs[k].signature_param_types = (const char **)params;
        defs[k].signature_param_count = 1;
        k++;
    }
    defs[k].qualified_name = "g.C";
    defs[k].short_name = "C";
    defs[k].label = "Class";
    defs[k].lang = CBM_LANG_JAVA;
    defs[k].def_module_qn = "g";
    defs[k++].embedded_types = "g.A0";
    size_t at = (size_t)snprintf(src, cap, "package g;\npublic class Use {\n void use(g.C c, Object o) {\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at, "  c.f(o);\n");
    }
    at += (size_t)snprintf(src + at, cap - at, " }\n}\n");
    CBMResolvedCallArray out;
    memset(&out, 0, sizeof(out));
    (void)cbm_lsp_work_take();
    cbm_run_java_lsp_cross(&arena, src, (int)at, "g", defs, k, NULL, NULL, 0, NULL, &out);
    uint64_t work = cbm_lsp_work_take();
    *answered = 0;
    for (int i = 0; i < out.count; i++) {
        if (out.items[i].confidence >= 0.5f && out.items[i].callee_qn &&
            strcmp(out.items[i].callee_qn, "g.A0.f") == 0) {
            (*answered)++;
        }
    }
    free(src);
    cbm_arena_destroy(&arena);
    return work;
}

/* n calls through a chain of depth d whose every level redeclares the
 * method, both at 1x, 4x, 16x: every call is answered (an override is the
 * same method), and the counted work grows linearly. */
TEST(java_type_scope_growth_inherited_rule) {
    int a1 = 0;
    int a4 = 0;
    int a16 = 0;
    uint64_t w1 = jts_inherit_work(50, 10, &a1);
    uint64_t w4 = jts_inherit_work(200, 40, &a4);
    uint64_t w16 = jts_inherit_work(800, 160, &a16);
    printf("\n  inherited rule n/d 50/10, 200/40, 800/160: work %llu / %llu / %llu, answered %d / %d / %d\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16, a1, a4, a16);
    ASSERT_EQ(a1, 50);
    ASSERT_EQ(a4, 200);
    ASSERT_EQ(a16, 800);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* Distinct type names: n top-level classes g.T<i>, a chain of d
 * classes g.A0 extends g.A1 ..., and a class extending g.A0 with a method
 * declaring a local of each T<i> and a method p<i>(T<i> x) for each. Every
 * name is distinct, so no (class, name) memo repeats: a name no type declares
 * as a member type must not walk the ancestry. With k > 1 the methods sit in
 * a class nested k deep (O0 { O1 { ... } }, each extending g.A0). With
 * `nested_names` the T<i> are instead member types of an unrelated class
 * g.Z, so every name may be an inherited member and is walked (the residual).
 * The per-file engine's counted work (step 0). */
static uint64_t jts_names_step0_work(int n, int d, int k, bool nested_names) {
    size_t cap = (size_t)(2 * n + d + k) * 64 + 1024;
    char *src = malloc(cap);
    if (!src) {
        return 0;
    }
    size_t at = 0;
    at += (size_t)snprintf(src + at, cap - at, "package g;\n\n");
    if (nested_names) {
        at += (size_t)snprintf(src + at, cap - at, "class Z {\n");
    }
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at,
                               nested_names ? " static class T%d {\n }\n" : "class T%d {\n}\n", i);
    }
    if (nested_names) {
        at += (size_t)snprintf(src + at, cap - at, "}\n");
    }
    for (int i = 0; i < d; i++) {
        if (i + 1 < d) {
            at += (size_t)snprintf(src + at, cap - at, "class A%d extends A%d {\n}\n", i, i + 1);
        } else {
            at += (size_t)snprintf(src + at, cap - at, "class A%d {\n}\n", i);
        }
    }
    for (int j = 0; j < k; j++) {
        at += (size_t)snprintf(src + at, cap - at, "%sclass O%d extends A0 {\n", j ? " " : "", j);
    }
    at += (size_t)snprintf(src + at, cap - at, " void m() {\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at, "  T%d t%d = null;\n", i, i);
    }
    at += (size_t)snprintf(src + at, cap - at, " }\n");
    for (int i = 0; i < n; i++) {
        at += (size_t)snprintf(src + at, cap - at, " void p%d(T%d x) {\n }\n", i, i);
    }
    for (int j = 0; j < k; j++) {
        at += (size_t)snprintf(src + at, cap - at, "}\n");
    }
    (void)cbm_lsp_work_take();
    CBMFileResult *r =
        cbm_extract_file(src, (int)at, CBM_LANG_JAVA, "g", "src/g/Main.java", 0, NULL, NULL);
    uint64_t work = cbm_lsp_work_take();
    if (r) {
        cbm_free_result(r);
    }
    free(src);
    return work;
}

/* The same shape for the shared registrar: classes g.T<i>, the chain g.A<i>,
 * owners g.O0 .. g.O<k-1> (each nested in the one before, the collector's
 * member links, each extending g.A0) and n methods p<i>(T<i>) of the innermost
 * owner. With member_names the T<i> are member types of an unrelated class
 * g.Z (g.Z.T<i>). Its counted work. */
static uint64_t jts_names_registrar_work(int n, int d, int k, bool member_names) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int z = member_names ? 1 : 0; /* g.Z */
    int total = n + d + k + z + n;
    CBMLSPDef *defs = (CBMLSPDef *)cbm_arena_alloc(&arena, (size_t)total * sizeof(*defs));
    if (!defs) {
        cbm_arena_destroy(&arena);
        return 0;
    }
    memset(defs, 0, (size_t)total * sizeof(*defs));
    int at = 0;
    const char *tpre = member_names ? "g.Z." : "g.";
    for (int i = 0; i < n; i++, at++) {
        defs[at].qualified_name = cbm_arena_sprintf(&arena, "%sT%d", tpre, i);
        defs[at].short_name = cbm_arena_sprintf(&arena, "T%d", i);
        defs[at].label = "Class";
        defs[at].receiver_type = member_names ? "g.Z" : NULL;
    }
    for (int i = 0; i < d; i++, at++) {
        defs[at].qualified_name = cbm_arena_sprintf(&arena, "g.A%d", i);
        defs[at].short_name = cbm_arena_sprintf(&arena, "A%d", i);
        defs[at].label = "Class";
        defs[at].embedded_types = i + 1 < d ? cbm_arena_sprintf(&arena, "g.A%d", i + 1) : NULL;
    }
    for (int j = 0; j < k; j++, at++) {
        defs[at].qualified_name = cbm_arena_sprintf(&arena, "g.O%d", j);
        defs[at].short_name = cbm_arena_sprintf(&arena, "O%d", j);
        defs[at].label = "Class";
        defs[at].embedded_types = "g.A0";
        defs[at].receiver_type = j ? cbm_arena_sprintf(&arena, "g.O%d", j - 1) : NULL;
    }
    if (member_names) {
        defs[at].qualified_name = "g.Z";
        defs[at].short_name = "Z";
        defs[at].label = "Class";
        at++;
    }
    for (int i = 0; i < n + d + k + z; i++) {
        defs[i].lang = CBM_LANG_JAVA;
        defs[i].namespace_name = "g";
    }
    const char *owner = cbm_arena_sprintf(&arena, "g.O%d", k - 1);
    for (int i = 0; i < n; i++, at++) {
        const char **params = (const char **)cbm_arena_alloc(&arena, sizeof(*params));
        if (!params) {
            cbm_arena_destroy(&arena);
            return 0;
        }
        params[0] = cbm_arena_sprintf(&arena, "T%d", i);
        defs[at].qualified_name = cbm_arena_sprintf(&arena, "%s.p%d", owner, i);
        defs[at].short_name = cbm_arena_sprintf(&arena, "p%d", i);
        defs[at].label = "Method";
        defs[at].lang = CBM_LANG_JAVA;
        defs[at].namespace_name = "g";
        defs[at].receiver_type = owner;
        defs[at].signature_param_types = params;
        defs[at].signature_param_count = 1;
        defs[at].type_scope = cbm_arena_sprintf(&arena, "T%d=%sT%d", i, tpre, i);
    }
    (void)cbm_lsp_work_take();
    CBMTypeRegistry *reg = cbm_java_build_cross_registry(&arena, defs, total);
    uint64_t work = cbm_lsp_work_take();
    cbm_arena_destroy(&arena);
    return reg ? work : 0;
}

/* n distinct names in a class with an ancestry of depth d, both at 1x, 4x,
 * 16x: step 0's counted work grows linearly (a name no type declares as a
 * member type costs a probe, not an ancestry walk). */
TEST(java_type_scope_growth_distinct_names_step0) {
    uint64_t w1 = jts_names_step0_work(50, 10, 1, false);
    uint64_t w4 = jts_names_step0_work(200, 40, 1, false);
    uint64_t w16 = jts_names_step0_work(800, 160, 1, false);
    printf("\n  distinct names, step 0, n/d 50/10, 200/40, 800/160: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* The same with the names used in a class nested k deep, n/d/k all scaled. */
TEST(java_type_scope_growth_distinct_names_step0_nested) {
    uint64_t w1 = jts_names_step0_work(50, 10, 2, false);
    uint64_t w4 = jts_names_step0_work(200, 40, 8, false);
    uint64_t w16 = jts_names_step0_work(800, 160, 32, false);
    printf("\n  distinct names, step 0 nested, n/d/k 50/10/2, 200/40/8, 800/160/32: work %llu / %llu / "
           "%llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* n signatures with distinct type names of a class with an ancestry of
 * depth d: the registrar's counted work grows linearly. */
TEST(java_type_scope_growth_distinct_names_registrar) {
    uint64_t w1 = jts_names_registrar_work(50, 10, 1, false);
    uint64_t w4 = jts_names_registrar_work(200, 40, 1, false);
    uint64_t w16 = jts_names_registrar_work(800, 160, 1, false);
    printf("\n  distinct names, registrar, n/d 50/10, 200/40, 800/160: work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* The same for an owner nested k deep: the enclosing owners' verdicts are
 * shared, n/d/k all scaled. */
TEST(java_type_scope_growth_distinct_names_registrar_nested) {
    uint64_t w1 = jts_names_registrar_work(50, 10, 2, false);
    uint64_t w4 = jts_names_registrar_work(200, 40, 8, false);
    uint64_t w16 = jts_names_registrar_work(800, 160, 32, false);
    printf("\n  distinct names, registrar nested, n/d/k 50/10/2, 200/40/8, 800/160/32: work %llu / %llu "
           "/ %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w4 <= (double)w1 * 4.0 * 1.25);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    PASS();
}

/* The residual: names that some type declares as a member type (here member
 * types of an unrelated class g.Z) are walked once per (class, name), so the
 * work grows with names times ancestry. Measured, and held to that bound. */
TEST(java_type_scope_growth_member_names_residual) {
    uint64_t w1 = jts_names_step0_work(50, 10, 1, true);
    uint64_t w4 = jts_names_step0_work(200, 40, 1, true);
    uint64_t w16 = jts_names_step0_work(800, 160, 1, true);
    printf("\n  member-type names (residual), step 0, n/d 50/10, 200/40, 800/160: work %llu / %llu / "
           "%llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w16 <= (double)w1 * 256.0 * 1.25);
    PASS();
}

/* The residual inside a class nested k deep: each enclosing class walks its
 * ancestry once per member-type name, so names times nesting times ancestry
 * (n/d/k all scaled: 4,096 at 16x). Measured, and held to that bound. */
TEST(java_type_scope_growth_member_names_residual_nested) {
    uint64_t w1 = jts_names_step0_work(50, 10, 2, true);
    uint64_t w4 = jts_names_step0_work(200, 40, 8, true);
    uint64_t w16 = jts_names_step0_work(800, 160, 32, true);
    printf("\n  member-type names (residual), step 0 nested, n/d/k 50/10/2, 200/40/8, 800/160/32: work "
           "%llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w16 <= (double)w1 * 4096.0 * 1.25);
    PASS();
}

/* The registrar's residual: a member-type name walks the owner chain's
 * ancestries once per (owner, name), names times nesting times ancestry
 * (n/d/k all scaled). Measured, and held to that bound. */
TEST(java_type_scope_growth_member_names_residual_registrar) {
    uint64_t w1 = jts_names_registrar_work(50, 10, 2, true);
    uint64_t w4 = jts_names_registrar_work(200, 40, 8, true);
    uint64_t w16 = jts_names_registrar_work(800, 160, 32, true);
    printf("\n  member-type names (residual), registrar nested, n/d/k 50/10/2, 200/40/8, 800/160/32: "
           "work %llu / %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16);
    ASSERT_TRUE(w1 > 0);
    ASSERT_TRUE((double)w16 <= (double)w1 * 4096.0 * 1.25);
    PASS();
}

TEST(java_type_scope_growth_supertype_chain) {
    bool f1 = false;
    bool f4 = false;
    bool f16 = false;
    bool c1 = true;
    bool c16 = true;
    uint64_t w1 = jts_chain_work(50, false, &f1);
    uint64_t w4 = jts_chain_work(200, false, &f4);
    uint64_t w16 = jts_chain_work(800, false, &f16);
    uint64_t y1 = jts_chain_work(50, true, &c1);
    uint64_t y16 = jts_chain_work(800, true, &c16);
    printf("\n  chain 50/200/800: work %llu / %llu / %llu, found %d %d %d; "
           "cycle 50/800: work %llu / %llu\n",
           (unsigned long long)w1, (unsigned long long)w4, (unsigned long long)w16, f1, f4, f16,
           (unsigned long long)y1, (unsigned long long)y16);
    ASSERT_TRUE(f1 && f4 && f16);
    ASSERT_TRUE(!c1 && !c16);
    ASSERT_TRUE(w1 > 0 && y1 > 0);
    ASSERT_TRUE((double)w16 <= (double)w1 * 16.0 * 1.25);
    ASSERT_TRUE((double)y16 <= (double)y1 * 16.0 * 1.25);
    PASS();
}
#endif

#define JTS_ROUTES(name, check)                \
    TEST(java_type_scope_##name##_sequential) { \
        ASSERT_TRUE(jts_run(0, check));         \
        PASS();                                 \
    }                                           \
    TEST(java_type_scope_##name##_parallel) {   \
        ASSERT_TRUE(jts_run(60, check));        \
        PASS();                                 \
    }

JTS_ROUTES(single_import, jts_check_single_import)
JTS_ROUTES(external_import, jts_check_external_import)
JTS_ROUTES(on_demand, jts_check_on_demand)
JTS_ROUTES(java_lang_shadow, jts_check_java_lang_shadow)
JTS_ROUTES(nested, jts_check_nested)
JTS_ROUTES(static_import, jts_check_static)
JTS_ROUTES(default_package, jts_check_default_package)
JTS_ROUTES(generic_return, jts_check_generic_return)
JTS_ROUTES(inherited_field, jts_check_inherited_field)
JTS_ROUTES(jdk_receiver, jts_check_jdk_receiver)
JTS_ROUTES(split_package, jts_check_split_package)
JTS_ROUTES(constructor_import, jts_check_constructor_import)
JTS_ROUTES(unresolved_ctor, jts_check_unresolved_ctor)
JTS_ROUTES(inherited_member_type, jts_check_inherited_member_type)
JTS_ROUTES(decorator, jts_check_decorator)
JTS_ROUTES(inherited_project_member, jts_check_inherited_project_member)
JTS_ROUTES(type_param, jts_check_type_param)
JTS_ROUTES(qualified_interface, jts_check_qualified_interface)
JTS_ROUTES(bare_library_supertype, jts_check_bare_library_supertype)
JTS_ROUTES(library_supertype, jts_check_library_supertype)
JTS_ROUTES(owner_spelled_supertype, jts_check_owner_spelled_supertype)
JTS_ROUTES(library_split_package, jts_check_library_split_package)
JTS_ROUTES(interface_call, jts_check_interface_call)
JTS_ROUTES(inherited_overload, jts_check_inherited_overload)
JTS_ROUTES(library_constructor, jts_check_library_constructor)
JTS_ROUTES(own_name, jts_check_own_name)
JTS_ROUTES(jvm_packages_only, jts_check_jvm_packages_only)
JTS_ROUTES(scala_receiver, jts_check_scala_receiver)
JTS_ROUTES(groovy_receiver_is_a_stated_limit, jts_check_groovy_receiver_limit)
JTS_ROUTES(member_beside_method, jts_check_member_beside_method)
JTS_ROUTES(parse_broken_base_unchanged, jts_check_parse_broken_base)

SUITE(java_type_scope) {
    RUN_TEST(java_type_scope_single_import_sequential);
    RUN_TEST(java_type_scope_single_import_parallel);
    RUN_TEST(java_type_scope_external_import_sequential);
    RUN_TEST(java_type_scope_external_import_parallel);
    RUN_TEST(java_type_scope_on_demand_sequential);
    RUN_TEST(java_type_scope_on_demand_parallel);
    RUN_TEST(java_type_scope_java_lang_shadow_sequential);
    RUN_TEST(java_type_scope_java_lang_shadow_parallel);
    RUN_TEST(java_type_scope_nested_sequential);
    RUN_TEST(java_type_scope_nested_parallel);
    RUN_TEST(java_type_scope_static_import_sequential);
    RUN_TEST(java_type_scope_static_import_parallel);
    RUN_TEST(java_type_scope_default_package_sequential);
    RUN_TEST(java_type_scope_default_package_parallel);
    RUN_TEST(java_type_scope_generic_return_sequential);
    RUN_TEST(java_type_scope_generic_return_parallel);
    RUN_TEST(java_type_scope_inherited_field_sequential);
    RUN_TEST(java_type_scope_inherited_field_parallel);
    RUN_TEST(java_type_scope_jdk_receiver_sequential);
    RUN_TEST(java_type_scope_jdk_receiver_parallel);
    RUN_TEST(java_type_scope_split_package_sequential);
    RUN_TEST(java_type_scope_split_package_parallel);
    RUN_TEST(java_type_scope_constructor_import_sequential);
    RUN_TEST(java_type_scope_constructor_import_parallel);
    RUN_TEST(java_type_scope_unresolved_ctor_sequential);
    RUN_TEST(java_type_scope_unresolved_ctor_parallel);
    RUN_TEST(java_type_scope_inherited_member_type_sequential);
    RUN_TEST(java_type_scope_inherited_member_type_parallel);
    RUN_TEST(java_type_scope_decorator_sequential);
    RUN_TEST(java_type_scope_decorator_parallel);
    RUN_TEST(java_type_scope_inherited_project_member_sequential);
    RUN_TEST(java_type_scope_inherited_project_member_parallel);
    RUN_TEST(java_type_scope_type_param_sequential);
    RUN_TEST(java_type_scope_type_param_parallel);
    RUN_TEST(java_type_scope_qualified_interface_sequential);
    RUN_TEST(java_type_scope_qualified_interface_parallel);
    RUN_TEST(java_type_scope_bare_library_supertype_sequential);
    RUN_TEST(java_type_scope_bare_library_supertype_parallel);
    RUN_TEST(java_type_scope_library_supertype_sequential);
    RUN_TEST(java_type_scope_library_supertype_parallel);
    RUN_TEST(java_type_scope_owner_spelled_supertype_sequential);
    RUN_TEST(java_type_scope_owner_spelled_supertype_parallel);
    RUN_TEST(java_type_scope_library_split_package_sequential);
    RUN_TEST(java_type_scope_library_split_package_parallel);
}

/* Second half of java_type_scope, split so both halves run concurrently across
 * workers and shards (matches pipeline_b). */
SUITE(java_type_scope_b) {
    RUN_TEST(java_type_scope_interface_call_sequential);
    RUN_TEST(java_type_scope_interface_call_parallel);
    RUN_TEST(java_type_scope_inherited_overload_sequential);
    RUN_TEST(java_type_scope_inherited_overload_parallel);
    RUN_TEST(java_type_scope_library_constructor_sequential);
    RUN_TEST(java_type_scope_library_constructor_parallel);
    RUN_TEST(java_type_scope_own_name_sequential);
    RUN_TEST(java_type_scope_own_name_parallel);
    RUN_TEST(java_type_scope_jvm_packages_only_sequential);
    RUN_TEST(java_type_scope_jvm_packages_only_parallel);
    RUN_TEST(java_type_scope_scala_receiver_sequential);
    RUN_TEST(java_type_scope_scala_receiver_parallel);
    RUN_TEST(java_type_scope_groovy_receiver_is_a_stated_limit_sequential);
    RUN_TEST(java_type_scope_groovy_receiver_is_a_stated_limit_parallel);
    RUN_TEST(java_type_scope_member_beside_method_sequential);
    RUN_TEST(java_type_scope_member_beside_method_parallel);
    RUN_TEST(java_type_scope_parse_broken_base_unchanged_sequential);
    RUN_TEST(java_type_scope_parse_broken_base_unchanged_parallel);
    RUN_TEST(java_type_scope_routes_agree);
    RUN_TEST(java_type_scope_incremental_import_edit);
    RUN_TEST(java_type_scope_old_codec_surface_not_reused);
    RUN_TEST(java_type_scope_incremental_library_receiver);
    RUN_TEST(java_type_scope_incremental_inherited_member);
    RUN_TEST(java_type_scope_incremental_supertype_edit);
    RUN_TEST(java_type_scope_incremental_library_split_package);
    RUN_TEST(java_type_scope_incremental_jvm_packages_only);
    RUN_TEST(java_type_scope_incremental_scala_receiver);
    RUN_TEST(java_type_scope_incremental_member_beside_method);
    RUN_TEST(java_type_scope_incremental_closure_lacks_supertype);
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    RUN_TEST(java_type_scope_growth_package_table);
    RUN_TEST(java_type_scope_growth_many_imports);
    RUN_TEST(java_type_scope_growth_large_package);
    RUN_TEST(java_type_scope_growth_package_spread);
    RUN_TEST(java_type_scope_growth_supertype_chain);
    RUN_TEST(java_type_scope_growth_step0);
    RUN_TEST(java_type_scope_growth_nested_epochs);
    RUN_TEST(java_type_scope_growth_registrar_walks);
    RUN_TEST(java_type_scope_growth_inherited_rule);
    RUN_TEST(java_type_scope_growth_distinct_names_step0);
    RUN_TEST(java_type_scope_growth_distinct_names_step0_nested);
    RUN_TEST(java_type_scope_growth_distinct_names_registrar);
    RUN_TEST(java_type_scope_growth_distinct_names_registrar_nested);
    RUN_TEST(java_type_scope_growth_member_names_residual);
    RUN_TEST(java_type_scope_growth_member_names_residual_nested);
    RUN_TEST(java_type_scope_growth_member_names_residual_registrar);
#endif
}
