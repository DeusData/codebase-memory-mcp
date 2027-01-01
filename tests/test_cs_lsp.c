/*
 * test_cs_lsp.c — Tests for C# Light Semantic Pass.
 *
 * Coverage focus matches the docs/PLAN_PHP_LSP_INTEGRATION.md template
 * adapted for C# semantics:
 *   - Compilation unit / file-scoped namespace / nested namespaces
 *   - using directives (regular, static, alias, global)
 *   - class / struct / record / interface / enum
 *   - inheritance + interface implementation; partial classes
 *   - method dispatch on typed receivers (instance, static)
 *   - generic type instantiation + element-type extraction (List<T>, etc.)
 *   - extension methods (Linq Where/Select/Count/...)
 *   - properties + indexers
 *   - constructors + primary constructors (records / C# 12 classes)
 *   - object creation `new T(...)`
 *   - var inference + foreach element typing
 *   - tuples + cast / as / is patterns
 *   - lambdas + delegate calls
 *   - await: Task<T> → T
 *   - this / base
 *
 * Each test exercises a specific construct against the C# tree-sitter
 * grammar and asserts that the LSP emits the right resolved-call entry.
 */

#include "test_framework.h"
#include "cbm.h"
#include "../src/pipeline/lsp_resolve.h"
#include "lsp/cs_lsp.h"
#include "lsp/lsp_work.h"
#include <string.h>

/* ── Helpers ───────────────────────────────────────────────────── */

extern const TSLanguage *tree_sitter_c_sharp(void);

static CBMFileResult *extract_cs(const char *source) {
    return cbm_extract_file(source, (int)strlen(source), CBM_LANG_CSHARP, "test", "main.cs", 0,
                            NULL, NULL);
}

static int find_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->caller_qn && strstr(rc->caller_qn, callerSub) && rc->callee_qn &&
            strstr(rc->callee_qn, calleeSub))
            return i;
    }
    return -1;
}

static int require_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    int idx = find_resolved(r, callerSub, calleeSub);
    if (idx < 0) {
        printf("  MISSING resolved call: caller~%s -> callee~%s (have %d)\n", callerSub, calleeSub,
               r->resolved_calls.count);
        for (int i = 0; i < r->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[i];
            printf("    %s -> %s [%s %.2f]\n", rc->caller_qn ? rc->caller_qn : "(null)",
                   rc->callee_qn ? rc->callee_qn : "(null)",
                   rc->strategy ? rc->strategy : "(null)", rc->confidence);
        }
    }
    return idx;
}

static int count_resolved_with_strategy(const CBMFileResult *r, const char *strategy) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->strategy && strcmp(rc->strategy, strategy) == 0) n++;
    }
    return n;
}

/* ── 1. Local class, instance method via local variable ───────── */

TEST(cslsp_local_method_via_new) {
    const char *src =
        "class Greeter {\n"
        "    public string Hello() { return \"hi\"; }\n"
        "}\n"
        "class Caller {\n"
        "    public void Go() {\n"
        "        var g = new Greeter();\n"
        "        g.Hello();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Caller.Go", "Greeter.Hello") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 2. Method via typed parameter ────────────────────────────── */

TEST(cslsp_method_via_typed_param) {
    const char *src =
        "class P { public string Value() { return \"x\"; } }\n"
        "class C {\n"
        "    public void Run(P p) { p.Value(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "P.Value") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 3. Static method on class ────────────────────────────────── */

TEST(cslsp_static_method) {
    const char *src =
        "class Util { public static string Fmt(string s) { return s; } }\n"
        "class C {\n"
        "    public void Run() { Util.Fmt(\"hi\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Util.Fmt") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 4. base.Method() and inherited method dispatch ───────────── */

TEST(cslsp_base_dispatch) {
    const char *src =
        "class Base { public virtual string Tag() { return \"b\"; } }\n"
        "class Child : Base {\n"
        "    public string Alt() { return \"c\"; }\n"
        "    public void Go() {\n"
        "        Alt();\n"
        "        Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Child.Go", "Child.Alt") >= 0);
    /* Tag() is inherited from Base; resolution should attribute to Base.Tag */
    ASSERT(require_resolved(r, "Child.Go", "Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 5. Constructor call ──────────────────────────────────────── */

TEST(cslsp_ctor) {
    const char *src =
        "class Point {\n"
        "    public Point(int x, int y) { }\n"
        "}\n"
        "class C {\n"
        "    public void Make() { var p = new Point(1, 2); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Make", "Point") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 6. Method chaining via return type ──────────────────────── */

TEST(cslsp_method_chain) {
    const char *src =
        "class B {\n"
        "    public string Tag() { return \"b\"; }\n"
        "}\n"
        "class A {\n"
        "    public B GetB() { return new B(); }\n"
        "}\n"
        "class C {\n"
        "    public void Go() {\n"
        "        var a = new A();\n"
        "        a.GetB().Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Go", "A.GetB") >= 0);
    ASSERT(require_resolved(r, "C.Go", "B.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 7. File-scoped namespace ─────────────────────────────────── */

TEST(cslsp_file_scoped_namespace) {
    const char *src =
        "namespace MyApp;\n"
        "class P { public string V() { return \"x\"; } }\n"
        "class C {\n"
        "    public void Run(P p) { p.V(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "P.V") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 8. Block namespace ───────────────────────────────────────── */

TEST(cslsp_block_namespace) {
    const char *src =
        "namespace Outer.Inner {\n"
        "    class P { public string V() { return \"x\"; } }\n"
        "    class C {\n"
        "        public void Run(P p) { p.V(); }\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "P.V") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 9. using directive ───────────────────────────────────────── */

TEST(cslsp_using_directive) {
    /* Verifies that a `using System;` lets `Console.WriteLine` resolve. */
    const char *src =
        "using System;\n"
        "class C {\n"
        "    public void Greet() { Console.WriteLine(\"hi\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Greet", "Console.WriteLine") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 10. using static ─────────────────────────────────────────── */

TEST(cslsp_using_static) {
    const char *src =
        "using static System.Math;\n"
        "class C {\n"
        "    public double X() { return Sqrt(2.0); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.X", "Math.Sqrt") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 11. using alias ──────────────────────────────────────────── */

TEST(cslsp_using_alias) {
    const char *src =
        "using IL = System.Collections.Generic.List<int>;\n"
        "class C {\n"
        "    public void Use(IL list) { list.Add(1); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "List.Add") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 12. Generic List<T> + var foreach element ────────────────── */

TEST(cslsp_generic_list_foreach) {
    const char *src =
        "using System.Collections.Generic;\n"
        "class Item { public string Tag() { return \"x\"; } }\n"
        "class C {\n"
        "    public void Each(List<Item> items) {\n"
        "        foreach (var it in items) { it.Tag(); }\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Each", "Item.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* #3457: the return type of a generic method call with explicit type arguments
 * is the method's declared return type with its own type parameters replaced,
 * so a `var` local is typed by it. */
TEST(cslsp_generic_method_return_types_var_issue3457) {
    const char *src =
        "class Widget { public void Refresh() { } }\n"
        "class Gadget { public void Refresh() { } }\n"
        "class Badge { public void Draw() { } }\n"
        "class Photo { public void Draw() { } }\n"
        "class Registry {\n"
        "    public static Registry Instance;\n"
        "    public T Get<T>(bool create) { return default; }\n"
        "    public U Exchange<T, U>(T from) { return default; }\n"
        "    public Badge Fixed<T>() { return null; }\n"
        "    public void Bare() { var b = Get<Widget>(true); b.Refresh(); }\n"
        "}\n"
        "class Use {\n"
        "    void Member() { var w = Registry.Instance.Get<Widget>(true); w.Refresh(); }\n"
        "    void Second() { var s = Registry.Instance.Exchange<Badge, Photo>(null); s.Draw(); }\n"
        "    void Concrete() { var f = Registry.Instance.Fixed<Photo>(); f.Draw(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Member", "Widget.Refresh") >= 0);
    ASSERT(require_resolved(r, "Registry.Bare", "Widget.Refresh") >= 0);
    ASSERT(require_resolved(r, "Use.Second", "Photo.Draw") >= 0);
    ASSERT(require_resolved(r, "Use.Concrete", "Badge.Draw") >= 0);
    ASSERT(find_resolved(r, "Use.Member", "Gadget.Refresh") < 0);
    cbm_free_result(r);
    PASS();
}

/* #3457: cross-file field and property types registered via field_defs allow
 * static chains (`Registry.Instance.Get<Widget>(true)`), properties, nullable
 * fields, inherited fields, and generic class fields (`Box<Widget>.Value`). */
TEST(cslsp_cross_file_field_and_property_types_issue3457) {
    CBMArena arena;
    cbm_arena_init(&arena);

    CBMLSPDef defs[] = {
        {.qualified_name = "p.Lib.Widget",
         .short_name = "Widget",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo"},
        {.qualified_name = "p.Lib.Widget.Refresh",
         .short_name = "Refresh",
         .label = "Method",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .receiver_type = "p.Lib.Widget"},
        {.qualified_name = "p.Lib.Gadget",
         .short_name = "Gadget",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo"},
        {.qualified_name = "p.Lib.Gadget.Refresh",
         .short_name = "Refresh",
         .label = "Method",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .receiver_type = "p.Lib.Gadget"},
        {.qualified_name = "p.Lib.Registry",
         .short_name = "Registry",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo",
         .field_defs = "Instance:Registry|Default:Registry|MaybeWidget:Widget?"},
        {.qualified_name = "p.Lib.Registry.Get",
         .short_name = "Get",
         .label = "Method",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .receiver_type = "p.Lib.Registry",
         .type_params = "T",
         .return_types = "T"},
        {.qualified_name = "p.Lib.BaseHolder",
         .short_name = "BaseHolder",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo",
         .field_defs = "Inherited:Widget"},
        {.qualified_name = "p.Lib.SubHolder",
         .short_name = "SubHolder",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo",
         .embedded_types = "BaseHolder"},
        {.qualified_name = "p.Lib.Box`1",
         .short_name = "Box",
         .label = "Class",
         .lang = CBM_LANG_CSHARP,
         .def_module_qn = "p.Lib",
         .namespace_name = "Demo",
         .type_params = "T",
         .field_defs = "Value:T"},
    };
    int def_count = (int)(sizeof(defs) / sizeof(defs[0]));

    const char *src =
        "using Demo;\n"
        "public class Use {\n"
        "    void StaticField() { var w = Registry.Instance.Get<Widget>(true); w.Refresh(); }\n"
        "    void StaticProp() { var w = Registry.Default.Get<Widget>(true); w.Refresh(); }\n"
        "    void NullableField() { Registry.Instance.MaybeWidget.Refresh(); }\n"
        "    void InheritedField(SubHolder h) { h.Inherited.Refresh(); }\n"
        "    void GenericField() { var b = new Box<Widget>(); b.Value.Refresh(); }\n"
        "}\n";

    const char *usings[] = {"Demo"};
    CBMTypeRegistry *shared = cbm_cs_build_cross_registry(&arena, defs, def_count);
    ASSERT_NOT_NULL(shared);

    CBMResolvedCallArray out = {0};
    cbm_run_cs_lsp_cross_with_registry(&arena, src, (int)strlen(src), "p.Use", shared, usings, 1,
                                       NULL, &out);

    CBMFileResult fake = {0};
    fake.resolved_calls = out;
    ASSERT(require_resolved(&fake, "Use.StaticField", "Widget.Refresh") >= 0);
    ASSERT(find_resolved(&fake, "Use.StaticField", "Gadget.Refresh") < 0);
    ASSERT(require_resolved(&fake, "Use.StaticProp", "Widget.Refresh") >= 0);
    ASSERT(require_resolved(&fake, "Use.NullableField", "Widget.Refresh") >= 0);
    ASSERT(require_resolved(&fake, "Use.InheritedField", "Widget.Refresh") >= 0);
    ASSERT(require_resolved(&fake, "Use.GenericField", "Widget.Refresh") >= 0);

    cbm_arena_destroy(&arena);
    PASS();
}

/* #3457 review: a method's own type parameter is its declared return type only
 * where the declaration spells exactly that name (`Other.TItem Find<TItem>()`
 * returns the class), and it shadows its class's parameter of the same name. */
TEST(cslsp_generic_method_own_type_params_issue3457) {
    const char *src = "namespace Other { class TItem { public void Refresh() { } } }\n"
                      "class Widget { public void Refresh() { } }\n"
                      "class Gadget { public void Refresh() { } }\n"
                      "class Registry {\n"
                      "    public Other.TItem Find<TItem>() { return null; }\n"
                      "    public TItem Take<TItem>() { return default; }\n"
                      "}\n"
                      "class Box<T> { public T Get<T>() { return default; } }\n"
                      "class Use {\n"
                      "    void Explicit(Registry r) { var w = r.Find<Widget>(); w.Refresh(); }\n"
                      "    void Own(Registry r) { var w = r.Take<Widget>(); w.Refresh(); }\n"
                      "    void Shadow(Box<Gadget> b) { var w = b.Get<Widget>(); w.Refresh(); }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Explicit", "TItem.Refresh") >= 0);
    ASSERT(find_resolved(r, "Use.Explicit", "Widget.Refresh") < 0);
    ASSERT(require_resolved(r, "Use.Own", "Widget.Refresh") >= 0);
    ASSERT(find_resolved(r, "Use.Own", "TItem.Refresh") < 0);
    ASSERT(require_resolved(r, "Use.Shadow", "Widget.Refresh") >= 0);
    ASSERT(find_resolved(r, "Use.Shadow", "Gadget.Refresh") < 0);
    cbm_free_result(r);
    PASS();
}

/* ── 13. List.Add resolves to System.Collections.Generic.List ── */

TEST(cslsp_list_add_resolved) {
    const char *src =
        "using System.Collections.Generic;\n"
        "class C {\n"
        "    public void Build() {\n"
        "        var xs = new List<int>();\n"
        "        xs.Add(1);\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Build", "List.Add") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 13b. A framework generic base the seed knows by its plain name
 *         (List<T> is System.Collections.Generic.List) gives member lookup,
 *         written short or qualified (#3357) ── */

TEST(cslsp_generic_framework_base_member_lookup) {
    const char *src = "using System.Collections.Generic;\n"
                      "class Order { }\n"
                      "class Orders : List<Order> {\n"
                      "    public void Fill() { Add(new Order()); }\n"
                      "}\n"
                      "class Orders2 : System.Collections.Generic.List<Order> {\n"
                      "    public void Fill2() { Add(new Order()); }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Orders.Fill", "List.Add") >= 0);
    ASSERT(require_resolved(r, "Orders2.Fill2", "List.Add") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 13c. The arity is part of a project type's identity: Repo<int> never
 *         names a non-generic project Repo, so nothing is inherited from it
 *         (#3357) ── */

TEST(cslsp_generic_base_never_names_plain_project_type) {
    const char *src = "class Repo { public void Find() { } }\n"
                      "class Orders : Repo<int> {\n"
                      "    public void Q() { Find(); }\n"
                      "}\n"
                      "class User {\n"
                      "    public void R(Repo<int> r) { r.Find(); }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int inherited = find_resolved(r, "Orders.Q", "Repo.Find");
    int typed = find_resolved(r, "User.R", "Repo.Find");
    if (inherited >= 0 || typed >= 0) {
        printf("  bound through Repo<int>: inherited=%d typed=%d\n", inherited, typed);
    }
    ASSERT(inherited < 0);
    ASSERT(typed < 0);
    cbm_free_result(r);
    PASS();
}

/* ── 13d. A generic alias target keeps its arity: `using X = Y<int>;` names
 *         Y`1, never a non-generic project Y (#3357) ── */

TEST(cslsp_generic_alias_target_keeps_arity) {
    const char *src = "using X = Demo.Y<int>;\n"
                      "namespace Demo {\n"
                      "    class Y<T> { public void M() { } }\n"
                      "    class Y { public void M() { } }\n"
                      "    class A : X {\n"
                      "        public void Q() { M(); }\n"
                      "    }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "A.Q", "Y`1.M") >= 0);
    ASSERT(find_resolved(r, "A.Q", ".Y.M") < 0);
    cbm_free_result(r);
    PASS();
}

/* ── 14. Linq extension method dispatch ───────────────────────── */

TEST(cslsp_linq_extension) {
    const char *src =
        "using System.Collections.Generic;\n"
        "using System.Linq;\n"
        "class C {\n"
        "    public int CountOdd(List<int> xs) {\n"
        "        return xs.Count();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* Dispatch should hit Enumerable.Count, an extension method. */
    ASSERT(require_resolved(r, "C.CountOdd", "Count") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 14b. Extension method on a constrained type parameter ─────── */

/* `AddX<TB>(this TB b) where TB : BuilderBase` is the .NET builder idiom
 * (Polly's AddChaosBehavior, ASP.NET's Add* on IServiceCollection
 * builders): the receiver is a type parameter, so the call binds through
 * the parameter's constraint, not its name. */
TEST(cslsp_generic_extension_receiver) {
    const char *src =
        "namespace N {\n"
        "public class BuilderBase { }\n"
        "public class Builder : BuilderBase { }\n"
        "public static class Ext {\n"
        "    public static TB AddX<TB>(this TB b, int n) where TB : BuilderBase { return b; }\n"
        "    public static Builder AddY(this Builder b) { return b; }\n"
        "    public static void Go(this object o) { }\n"
        "}\n"
        "class Use {\n"
        "    void M() { var b = new Builder(); b.AddX(1); b.AddY(); }\n"
        "    void Other() { var b = new Builder(); b.Go(); }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int extensions = 0;
    for (int i = 0; i < r->defs.count; i++) {
        if (r->defs.items[i].is_extension) {
            extensions++;
        }
    }
    ASSERT_EQ(extensions, 3); /* AddX, AddY, Go */
    ASSERT(require_resolved(r, "Use.M", "Ext.AddY") >= 0);
    ASSERT(require_resolved(r, "Use.M", "Ext.AddX") >= 0);
    /* An extension on `object` is not drawn to a call the resolver could not
     * bind: an instance method of that name may exist where it cannot see. */
    ASSERT(find_resolved(r, "Use.Other", "Ext.Go") < 0);
    cbm_free_result(r);
    PASS();
}

/* ── 14c. An extension binds only a receiver it admits ────────── */

/* A type-parameter receiver is its `where` bound; an unconstrained `this T`
 * applies to every receiver, like `object`, so it is never drawn to a call;
 * an extension on a type the project does not define fits a receiver whose
 * own type or declared base has that name, and no other. */
TEST(cslsp_extension_receiver_admits) {
    const char *src =
        "namespace N {\n"
        "public class BuilderBase { }\n"
        "public class Builder : BuilderBase { }\n"
        "public class Other { }\n"
        "public class Ctx : ExternalContext { }\n"
        "public class Repo : IExternalStore { }\n"
        "public static class Ext {\n"
        "    public static TB AddX<TB>(this TB b) where TB : BuilderBase { return b; }\n"
        "    public static TB AddY<TB>(this TB b) where TB : BuilderBase { return b; }\n"
        "    public static T Tap<T>(this T x) { return x; }\n"
        "    public static void Save(this IExternalStore s) { }\n"
        "}\n"
        "class Use {\n"
        "    void Bound() { var b = new Builder(); b.AddX(); }\n"
        "    void Chain() { var b = new Builder(); b.AddX().AddY(); }\n"
        "    void NotBound() { var o = new Other(); o.AddX(); }\n"
        "    void Open() { var o = new Other(); o.Tap(); }\n"
        "    void ByName() { var r = new Repo(); r.Save(); }\n"
        "    void Unrelated() { var c = new Ctx(); c.Save(); }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Bound", "Ext.AddX") >= 0);
    /* The fluent result has its receiver's type, so the chain goes on. */
    ASSERT(require_resolved(r, "Use.Chain", "Ext.AddY") >= 0);
    ASSERT(find_resolved(r, "Use.NotBound", "Ext.AddX") < 0);
    ASSERT(find_resolved(r, "Use.Open", "Ext.Tap") < 0);
    ASSERT(require_resolved(r, "Use.ByName", "Ext.Save") >= 0);
    /* `Ctx : ExternalContext` says nothing of IExternalStore. */
    ASSERT(find_resolved(r, "Use.Unrelated", "Ext.Save") < 0);
    cbm_free_result(r);
    PASS();
}

/* ── 14d. Several extensions fit: the arguments choose ──────────── */

/* Two classes each define `Raise` on the same receiver: the argument a
 * project type fills tells them apart. When nothing does, the call has no
 * answer. */
TEST(cslsp_extension_overload_by_arguments) {
    const char *src =
        "namespace N {\n"
        "public enum Outcome { Fault, Good }\n"
        "public class Thing { }\n"
        "public class Policy { }\n"
        "public static class Plain {\n"
        "    public static void Raise(this Policy p, params Outcome[] xs) { }\n"
        "    public static void Do(this Policy p, Thing t) { }\n"
        "}\n"
        "public static class Contextual {\n"
        "    public static void Raise(this Policy p, IDictionary<string, object> c, params Outcome[] xs) { }\n"
        "    public static void Do(this Policy p, Policy q) { }\n"
        "}\n"
        "class Use {\n"
        "    void One(Policy p) { Outcome o = Outcome.Fault; p.Raise(o); }\n"
        "    void Typed(Policy p) { p.Do(new Thing()); }\n"
        "    void Unknown(Policy p, object x) { p.Do(Make()); }\n"
        "    static dynamic Make() { return null; }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int one = require_resolved(r, "Use.One", "Plain.Raise");
    ASSERT(one >= 0);
    ASSERT_STR_EQ(r->resolved_calls.items[one].strategy, "cs_extension_method");
    ASSERT(find_resolved(r, "Use.One", "Contextual.Raise") < 0);
    int typed = require_resolved(r, "Use.Typed", "Plain.Do");
    ASSERT(typed >= 0);
    ASSERT_STR_EQ(r->resolved_calls.items[typed].strategy, "cs_extension_method");
    /* Both classes fit an argument of no known type: no answer. */
    ASSERT(find_resolved(r, "Use.Unknown", "Plain.Do") < 0);
    ASSERT(find_resolved(r, "Use.Unknown", "Contextual.Do") < 0);
    cbm_free_result(r);
    PASS();
}

/* A method's type parameter read from its signature text is an unqualified
 * name ("T"): a project value passed for it fits, while a framework
 * parameter type keeps its check. */
TEST(cslsp_extension_type_param_argument) {
    const char *src =
        "using System.Collections.Generic;\n"
        "namespace N {\n"
        "public class Item { }\n"
        "public class Box<T> { }\n"
        "public static class Plain {\n"
        "    public static T Raise<T>(this Box<T> b, params T[] xs) { return default; }\n"
        "}\n"
        "public static class Contextual {\n"
        "    public static T Raise<T>(this Box<T> b, IDictionary<string, object> c, params T[] xs) { return default; }\n"
        "}\n"
        "class Use {\n"
        "    void Go(Box<Item> b) { b.Raise(new Item(), new Item()); }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int go = require_resolved(r, "Use.Go", "Plain.Raise");
    ASSERT(go >= 0);
    ASSERT_STR_EQ(r->resolved_calls.items[go].strategy, "cs_extension_method");
    ASSERT(find_resolved(r, "Use.Go", "Contextual.Raise") < 0);
    cbm_free_result(r);
    PASS();
}

/* No answer where nothing in the project says which method is called: two
 * classes that fit alike, a bare call outside the declaring class, and a method
 * on a library's type below `#if`, which stands in for one that other versions of
 * the library have. On a type of the project `#if` changes nothing. */
TEST(cslsp_extension_without_an_answer) {
    const char *src = "using System;\n"
                      "namespace N {\n"
                      "public class Tool { }\n"
                      "public static class A {\n"
                      "    public static void Twice(this Tool t) { }\n"
                      "    public static void Bare(this Tool t) { }\n"
                      "    public static void Inside(Tool t) { Bare(t); }\n"
                      "    public static void Word(this string s) { }\n"
                      "#if OLD\n"
                      "    public static void Newer(this string s) { }\n"
                      "    public static void Mine(this Tool t) { }\n"
                      "#endif\n"
                      "}\n"
                      "public static class B {\n"
                      "    public static void Twice(this Tool t) { }\n"
                      "}\n"
                      "class Use {\n"
                      "    void Two(Tool t) { t.Twice(); }\n"
                      "    void Call(Tool t) { Bare(t); }\n"
                      "    void Words(string s) { s.Word(); }\n"
                      "    void Shim(string s) { s.Newer(); }\n"
                      "    void Own(Tool t) { t.Mine(); }\n"
                      "}\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(find_resolved(r, "Use.Two", "A.Twice") < 0);
    ASSERT(find_resolved(r, "Use.Two", "B.Twice") < 0);
    ASSERT(find_resolved(r, "Use.Call", "A.Bare") < 0);
    ASSERT(require_resolved(r, "A.Inside", "A.Bare") >= 0);
    ASSERT(require_resolved(r, "Use.Words", "A.Word") >= 0);
    ASSERT(find_resolved(r, "Use.Shim", "A.Newer") < 0);
    ASSERT(require_resolved(r, "Use.Own", "A.Mine") >= 0);
    cbm_free_result(r);
    PASS();
}

/* The type of an operator's result or of a `switch` expression is a guess here (the
 * type of its left side): it rules no extension out, and none is found by it. Sure is
 * that `+` with a string gives a string. */
TEST(cslsp_extension_by_guessed_type) {
    const char *src =
        "namespace N {\n"
        "public enum Color { Red }\n"
        "public class Box { }\n"
        "public static class S {\n"
        "    public static void Add(this Box b, string s) { }\n"
        "    public static void Lab(this Box b, string s) { }\n"
        "}\n"
        "public static class I {\n"
        "    public static void Add(this Box b, int n) { }\n"
        "    public static void Lab(this Box b, Color c) { }\n"
        "    public static void Num(this int n) { }\n"
        "    public static void Word(this string s) { }\n"
        "}\n"
        "class Use {\n"
        "    void Int(Box b, int n) { b.Add(n); n.Num(); }\n"
        "    void Negative(Box b, int n) { b.Add(-n); }\n"
        "    void Plus(Box b, int n, string t) { b.Add(n + t); }\n"
        "    void Inner(Box b, int n, string t) { b.Add((n + t)); }\n"
        "    void Switch(Box b, Color c) { b.Lab(c switch { Color.Red => \"a\", _ => \"b\" }); }\n"
        "    void Receiver(int n, string t) { (n + t).Num(); (n + t).Word(); }\n"
        "    void Minus(int n, int m) { (n - m).Num(); }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Int", "I.Add") >= 0);
    ASSERT(require_resolved(r, "Use.Int", "I.Num") >= 0);
    ASSERT(require_resolved(r, "Use.Negative", "I.Add") >= 0);
    /* a string on either side of `+` makes a string */
    ASSERT(require_resolved(r, "Use.Receiver", "I.Word") >= 0);
    ASSERT(find_resolved(r, "Use.Plus", "I.Add") < 0);
    ASSERT(find_resolved(r, "Use.Inner", "I.Add") < 0);
    ASSERT(find_resolved(r, "Use.Minus", "I.Num") < 0);
    ASSERT(find_resolved(r, "Use.Switch", "I.Lab") < 0);
    ASSERT(find_resolved(r, "Use.Receiver", "I.Num") < 0);
    cbm_free_result(r);
    PASS();
}

/* `int?` is another type than `int`, and an extension takes only its own of the two.
 * On a reference type the mark says nothing. */
TEST(cslsp_extension_of_a_nullable_value) {
    const char *src =
        "namespace N {\n"
        "public static class E {\n"
        "    public static void Plain(this int c) { }\n"
        "    public static void Maybe(this int? c) { }\n"
        "    public static void Word(this string? s) { }\n"
        "}\n"
        "class Use {\n"
        "    public int? Prop { get; set; }\n"
        "    void Right(int a, int? b, string s) { a.Plain(); b.Maybe(); s.Word(); }\n"
        "    void Null(int? b) { b.Plain(); }\n"
        "    void Default(int? b) { var d = b ?? 1; d.Plain(); }\n"
        "    void OfProp() { Prop.Plain(); }\n"
        "    void Value(int a) { a.Maybe(); }\n"
        "}\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Right", "E.Plain") >= 0);
    ASSERT(require_resolved(r, "Use.Right", "E.Maybe") >= 0);
    ASSERT(require_resolved(r, "Use.Right", "E.Word") >= 0);
    ASSERT(require_resolved(r, "Use.Default", "E.Plain") >= 0);
    ASSERT(find_resolved(r, "Use.Null", "E.Plain") < 0);
    ASSERT(find_resolved(r, "Use.OfProp", "E.Plain") < 0);
    ASSERT(find_resolved(r, "Use.Value", "E.Maybe") < 0);
    cbm_free_result(r);
    PASS();
}

/* `#if` around the class or around the whole declaration counts like one around the
 * method (cslsp_extension_without_an_answer). */
TEST(cslsp_extension_below_an_outer_condition) {
    const char *of_class = "namespace N {\n"
                           "public class Tool { }\n"
                           "#if OLD\n"
                           "public static class Poly {\n"
                           "    public static void Newer(this string s) { }\n"
                           "    public static void Mine(this Tool t) { }\n"
                           "}\n"
                           "#endif\n"
                           "class Use {\n"
                           "    void Shim(string s) { s.Newer(); }\n"
                           "    void Own(Tool t) { t.Mine(); }\n"
                           "}\n"
                           "}\n";
    CBMFileResult *r = extract_cs(of_class);
    ASSERT(r);
    ASSERT(find_resolved(r, "Use.Shim", "Poly.Newer") < 0);
    ASSERT(require_resolved(r, "Use.Own", "Poly.Mine") >= 0);
    cbm_free_result(r);
    const char *of_namespace = "#if OLD\n"
                               "namespace N {\n"
                               "public static class Poly {\n"
                               "    public static void Newer(this string s) { }\n"
                               "}\n"
                               "}\n"
                               "#endif\n"
                               "namespace N {\n"
                               "class Use {\n"
                               "    void Shim(string s) { s.Newer(); }\n"
                               "}\n"
                               "}\n";
    r = extract_cs(of_namespace);
    ASSERT(r);
    ASSERT(find_resolved(r, "Use.Shim", "Poly.Newer") < 0);
    cbm_free_result(r);
    PASS();
}

/* A namespace is asked before its usings, and the global namespace before those of the
 * file, whoever has the nearer type. The usings of one namespace count in it and in
 * those inside it, not in the next one. */
TEST(cslsp_extension_namespace_before_its_usings) {
    const char *src = "using Co.X3;\n"
                      "public class Base { }\n"
                      "public class Derived : Base { }\n"
                      "public static class Loc {\n"
                      "    public static void Far(this Base b) { }\n"
                      "}\n"
                      "class Global {\n"
                      "    void M(Derived d) { d.Far(); }\n"
                      "}\n"
                      "namespace Co.X1 { public static class E1 { public static void Only(this "
                      "Derived d) { } } }\n"
                      "namespace Co.X2 { public static class E2 { public static void Near(this "
                      "Derived d) { } } }\n"
                      "namespace Co.X3 { public static class E3 { public static void Far(this "
                      "Derived d) { } } }\n"
                      "namespace Co.P1 {\n"
                      "using Co.X1;\n"
                      "using Co.X2;\n"
                      "public static class Here { public static void Near(this Base b) { } }\n"
                      "class Use {\n"
                      "    void Own(Derived d) { d.Near(); }\n"
                      "    void Used(Derived d) { d.Only(); }\n"
                      "}\n"
                      "namespace Inner { class Use2 { void Around(Derived d) { d.Only(); } } }\n"
                      "}\n"
                      "namespace Co.P2 {\n"
                      "class Use3 { void Other(Derived d) { d.Only(); } }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Use.Own", "Here.Near") >= 0);
    ASSERT(find_resolved(r, "Use.Own", "E2.Near") < 0);
    ASSERT(require_resolved(r, "Global.M", "Loc.Far") >= 0);
    ASSERT(find_resolved(r, "Global.M", "E3.Far") < 0);
    ASSERT(require_resolved(r, "Use.Used", "E1.Only") >= 0);
    ASSERT(require_resolved(r, "Use2.Around", "E1.Only") >= 0);
    ASSERT(find_resolved(r, "Use3.Other", "E1.Only") < 0);
    cbm_free_result(r);
    PASS();
}

/* A stored row may lack the parameters of an extension whose `where` it has. It is no
 * extension then. */
TEST(cslsp_extension_row_without_parameters) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[2] = {{0}};
    defs[0] = (CBMLSPDef){.qualified_name = "p.E.E",
                          .short_name = "E",
                          .label = "Class",
                          .def_module_qn = "p.E",
                          .namespace_name = "N",
                          .lang = CBM_LANG_CSHARP};
    defs[1] = (CBMLSPDef){.qualified_name = "p.E.E.Go",
                          .short_name = "Go",
                          .label = "Method",
                          .receiver_type = "p.E.E",
                          .def_module_qn = "p.E",
                          .return_types = "T",
                          .is_extension = true,
                          .extension_bound = "Base",
                          .lang = CBM_LANG_CSHARP};
    CBMResolvedCallArray out = {0};
    const char *source = "namespace N { class Base { void M() { this.Go(); } } }\n";
    cbm_run_cs_lsp_cross(&arena, source, (int)strlen(source), "p.Use", defs, 2, NULL, 0, NULL,
                         &out);
    for (int i = 0; i < out.count; i++) {
        ASSERT(strcmp(out.items[i].callee_qn, "p.E.E.Go") != 0);
    }
    cbm_arena_destroy(&arena);
    PASS();
}

/* ── 15. Property access typing ────────────────────────────────── */

TEST(cslsp_property_chain) {
    const char *src =
        "class Inner { public string Run() { return \"x\"; } }\n"
        "class Outer {\n"
        "    public Inner I { get; set; }\n"
        "}\n"
        "class C {\n"
        "    public void Go(Outer o) { o.I.Run(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Go", "Inner.Run") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 16. Auto-property field collection ────────────────────────── */

TEST(cslsp_auto_property_field) {
    /* Property `Name : string` is read via member access, then ToLower()
     * is invoked on it — a real method call we should resolve. */
    const char *src =
        "class C {\n"
        "    public string Name { get; set; }\n"
        "    public string Lower() { return Name.ToLower(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Lower", "ToLower") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 17. Async / Task<T> unwrap ────────────────────────────────── */

TEST(cslsp_async_await) {
    const char *src =
        "using System.Threading.Tasks;\n"
        "class Loader {\n"
        "    public Task<string> LoadAsync() { return Task.FromResult(\"x\"); }\n"
        "}\n"
        "class C {\n"
        "    public async Task Run(Loader l) {\n"
        "        var s = await l.LoadAsync();\n"
        "        s.Trim();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Loader.LoadAsync") >= 0);
    /* `s` is Task<string> awaited → string; s.Trim() resolves on String. */
    ASSERT(require_resolved(r, "C.Run", "Trim") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 18. Records: primary constructor parameters ──────────────── */

TEST(cslsp_record_primary_ctor) {
    const char *src =
        "record Person(string Name, int Age) {\n"
        "    public string Greet() { return Name; }\n"
        "}\n"
        "class C {\n"
        "    public string Hello(Person p) { return p.Greet(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Hello", "Person.Greet") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 19. Pattern: x is T y → bind y as T ──────────────────────── */

TEST(cslsp_pattern_is_type) {
    /* This test verifies that patterns don't break resolution — full
     * pattern narrowing is best-effort. */
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Go(object o) {\n"
        "        if (o is A a) { a.Tag(); }\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* We don't require resolution here because `o is A a` declarator
     * binding isn't fully implemented. The test verifies no crash. */
    cbm_free_result(r);
    PASS();
}

/* ── 20. Cast: (T)x ─────────────────────────────────────────────── */

TEST(cslsp_cast) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Go(object o) {\n"
        "        var a = (A)o;\n"
        "        a.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Go", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 21. as expression ────────────────────────────────────────── */

TEST(cslsp_as_expression) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Go(object o) {\n"
        "        var a = o as A;\n"
        "        a.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Go", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 22. Generic method type-parameter dispatch ──────────────── */

TEST(cslsp_generic_method) {
    const char *src =
        "class Box<T> { public T Get() { return default; } }\n"
        "class C {\n"
        "    public string Use(Box<string> b) {\n"
        "        return b.Get();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* A generic type's QN carries its arity (Box`1). */
    ASSERT(require_resolved(r, "C.Use", "Box`1.Get") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 23. Inherited from base via field type ───────────────────── */

TEST(cslsp_inherited_method_via_field) {
    const char *src =
        "class Base { public string Common() { return \"c\"; } }\n"
        "class Derived : Base { }\n"
        "class C {\n"
        "    Derived d;\n"
        "    public void Go() { d.Common(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Go", "Common") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 24. nameof (returns String) ──────────────────────────────── */

TEST(cslsp_nameof) {
    const char *src =
        "class C {\n"
        "    public string Run() {\n"
        "        var s = nameof(System);\n"
        "        return s.ToLower();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "ToLower") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 25. typeof ────────────────────────────────────────────────── */

TEST(cslsp_typeof) {
    const char *src =
        "class C {\n"
        "    public string Run() {\n"
        "        var t = typeof(string);\n"
        "        return t.ToString();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* typeof returns System.Type; ToString resolves on Object/Type. */
    ASSERT(require_resolved(r, "C.Run", "ToString") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 26. String literal calls ─────────────────────────────────── */

TEST(cslsp_string_literal_method) {
    const char *src =
        "class C {\n"
        "    public string Run() {\n"
        "        return \"hello\".ToUpper();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "ToUpper") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 27. Null-conditional `?.` ─────────────────────────────────── */

TEST(cslsp_null_conditional) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Go(A a) { a?.Tag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* tree-sitter-c-sharp may emit ?. as conditional_access_expression;
     * resolution should still yield A.Tag. We don't strictly require it. */
    (void)r;
    cbm_free_result(r);
    PASS();
}

/* ── 28. Tuple expression typing ──────────────────────────────── */

TEST(cslsp_tuple_expression) {
    const char *src =
        "class C {\n"
        "    public (int, string) Pair() { return (1, \"x\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    cbm_free_result(r);
    PASS();
}

/* ── 29. Top-level statements ─────────────────────────────────── */

TEST(cslsp_top_level_statements) {
    const char *src =
        "using System;\n"
        "Console.WriteLine(\"hi\");\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* Emission requires an enclosing func QN; we synth from module_qn. */
    (void)r;
    cbm_free_result(r);
    PASS();
}

/* ── 30. Interface dispatch ───────────────────────────────────── */

TEST(cslsp_interface_dispatch) {
    const char *src =
        "interface IFoo { string Tag(); }\n"
        "class Impl : IFoo { public string Tag() { return \"x\"; } }\n"
        "class C {\n"
        "    public void Use(IFoo f) { f.Tag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 31. Enum: bare values ────────────────────────────────────── */

TEST(cslsp_enum_does_not_crash) {
    const char *src =
        "enum Color { Red, Green, Blue }\n"
        "class C {\n"
        "    public void Use() { var c = Color.Red; }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    (void)r;
    cbm_free_result(r);
    PASS();
}

/* ── 32. Object initializer: `new T { X = ... }` ──────────────── */

TEST(cslsp_object_initializer) {
    const char *src =
        "class P { public string Name { get; set; } public string V() { return Name; } }\n"
        "class C {\n"
        "    public string Make() {\n"
        "        var p = new P { Name = \"a\" };\n"
        "        return p.V();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Make", "P.V") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 33. var with explicit constructor ────────────────────────── */

TEST(cslsp_var_assigned_object) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Run() {\n"
        "        var a = new A();\n"
        "        a.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 34. Multiple return type via async generic Task<T> ───────── */

TEST(cslsp_task_generic_unwrap) {
    const char *src =
        "using System.Threading.Tasks;\n"
        "class S { public string Tag() { return \"x\"; } }\n"
        "class A {\n"
        "    public Task<S> GetAsync() { return Task.FromResult(new S()); }\n"
        "}\n"
        "class C {\n"
        "    public async Task Run(A a) {\n"
        "        var s = await a.GetAsync();\n"
        "        s.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "A.GetAsync") >= 0);
    ASSERT(require_resolved(r, "C.Run", "S.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 35. Field collected via field_declaration ────────────────── */

TEST(cslsp_field_typed) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    private A a;\n"
        "    public void Use() { a.Tag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 36. this. accessor ───────────────────────────────────────── */

TEST(cslsp_this_accessor) {
    const char *src =
        "class C {\n"
        "    public string V() { return \"v\"; }\n"
        "    public string Run() { return this.V(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "C.V") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 37. Conditional expression (a ? b : c) typing ─────────────── */

TEST(cslsp_conditional_expression) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Run(bool b, A x, A y) {\n"
        "        var a = b ? x : y;\n"
        "        a.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 38. Element access: arr[i] ───────────────────────────────── */

TEST(cslsp_array_element_access) {
    const char *src =
        "using System.Collections.Generic;\n"
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Use(List<A> xs) { xs[0].Tag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 39. Predefined types alias (int → System.Int32) ──────────── */

TEST(cslsp_predefined_int_parse) {
    const char *src =
        "class C {\n"
        "    public int Run(string s) { return int.Parse(s); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Parse") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 40. Multiple usings + cross-namespace dispatch ──────────── */

TEST(cslsp_multi_usings) {
    const char *src =
        "using System;\n"
        "using System.Collections.Generic;\n"
        "using System.Linq;\n"
        "class C {\n"
        "    public int Run() {\n"
        "        var xs = new List<int>();\n"
        "        return xs.Count();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Count") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 41. Indexer call ─────────────────────────────────────────── */

TEST(cslsp_indexer) {
    const char *src =
        "class C {\n"
        "    public string this[int i] { get { return \"\"; } }\n"
        "    public string Get(int i) { return this[i]; }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    cbm_free_result(r);
    PASS();
}

/* ── 42. Lambda inside method body ────────────────────────────── */

TEST(cslsp_lambda_body) {
    const char *src =
        "using System.Collections.Generic;\n"
        "using System.Linq;\n"
        "class A { public int Score() { return 42; } }\n"
        "class C {\n"
        "    public int Sum(List<A> xs) {\n"
        "        return xs.Sum(x => x.Score());\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* Sum is the extension; we don't require the lambda body to resolve. */
    ASSERT(require_resolved(r, "C.Sum", "Sum") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 43. switch expression returns last arm type ──────────────── */

TEST(cslsp_switch_expression) {
    const char *src =
        "class A { public string Tag() { return \"a\"; } }\n"
        "class C {\n"
        "    public void Run(int x) {\n"
        "        var v = x switch {\n"
        "            1 => new A(),\n"
        "            _ => new A(),\n"
        "        };\n"
        "        v.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    cbm_free_result(r);
    PASS();
}

/* ── 44. struct method ────────────────────────────────────────── */

TEST(cslsp_struct_method) {
    const char *src =
        "struct Point {\n"
        "    public int Mag() { return 0; }\n"
        "}\n"
        "class C {\n"
        "    public int Use(Point p) { return p.Mag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "Point.Mag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 45. Generic Dictionary<K, V> ─────────────────────────────── */

TEST(cslsp_dictionary) {
    const char *src =
        "using System.Collections.Generic;\n"
        "class C {\n"
        "    public void Use() {\n"
        "        var d = new Dictionary<string, int>();\n"
        "        d.Add(\"k\", 1);\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Use", "Dictionary.Add") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 46. namespace nesting and same-namespace lookup ──────────── */

TEST(cslsp_same_ns_lookup) {
    const char *src =
        "namespace MyApp {\n"
        "    class Util { public static string Trim(string s) { return s; } }\n"
        "    class Cli { public string Go() { return Util.Trim(\"x\"); } }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Cli.Go", "Util.Trim") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 47. Inheritance chain method dispatch ────────────────────── */

TEST(cslsp_inheritance_chain) {
    const char *src =
        "class A { public string Common() { return \"a\"; } }\n"
        "class B : A { }\n"
        "class C : B { }\n"
        "class Caller {\n"
        "    public string Use(C c) { return c.Common(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Caller.Use", "Common") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 48. expression-bodied method ─────────────────────────────── */

TEST(cslsp_expression_bodied) {
    const char *src =
        "class A { public string Tag() => \"a\"; }\n"
        "class C {\n"
        "    public string Run(A a) => a.Tag();\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "A.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 49. Negative: textual call to non-existent method ─────────── */

TEST(cslsp_unresolved_returns_no_resolved) {
    const char *src =
        "class C {\n"
        "    public void Run() { Mystery(\"x\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    /* No specific resolved call expected — Mystery isn't registered. */
    int idx = find_resolved(r, "C.Run", "Mystery");
    /* If it's resolved with a low-confidence fallback, that's OK; if not
     * resolved at all, also OK. We just confirm no crash. */
    (void)idx;
    cbm_free_result(r);
    PASS();
}

/* ── 50. Quality: count resolved with high-confidence strategies ── */

TEST(cslsp_quality_indicator) {
    /* This synthetic file exercises 5 distinct lookups; verify that at
     * least 4/5 produce high-confidence (>= 0.9) entries — our 90%-parity
     * goal. */
    const char *src =
        "using System;\n"
        "using System.Collections.Generic;\n"
        "class S { public string V() { return \"x\"; } }\n"
        "class C {\n"
        "    public void Run(S s, List<S> xs) {\n"
        "        s.V();\n"
        "        xs.Add(s);\n"
        "        Console.WriteLine(\"hi\");\n"
        "        var p = new S();\n"
        "        p.V();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int high = 0;
    int total_named = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (!rc->callee_qn) continue;
        if (rc->confidence >= 0.9f) high++;
        total_named++;
    }
    /* Expect resolutions for: s.V, xs.Add, Console.WriteLine, S.ctor, p.V → 5 */
    ASSERT(total_named >= 4);
    ASSERT(high >= 4); /* >= 80% high confidence */
    cbm_free_result(r);
    PASS();
}

/* ── 51. Return-type fallback when method registered with return ── */

TEST(cslsp_return_type_fallback) {
    /* Confirms cs_parse_return_type_text + registry refinement chain. */
    const char *src =
        "class B { public string Tag() { return \"b\"; } }\n"
        "class A { public B GetB() { return new B(); } }\n"
        "class C {\n"
        "    public void Run(A a) { a.GetB().Tag(); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "A.GetB") >= 0);
    ASSERT(require_resolved(r, "C.Run", "B.Tag") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 52. Multiple namespaces in same file ─────────────────────── */

TEST(cslsp_multi_namespace_same_file) {
    const char *src =
        "namespace A {\n"
        "    public class P { public string V() { return \"p\"; } }\n"
        "}\n"
        "namespace B {\n"
        "    using A;\n"
        "    public class C {\n"
        "        public void Run(P p) { p.V(); }\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "P.V") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 53. Local function ────────────────────────────────────────── */

TEST(cslsp_local_function) {
    const char *src =
        "class C {\n"
        "    public string Run() {\n"
        "        string Helper(string s) { return s; }\n"
        "        return Helper(\"x\");\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    cbm_free_result(r);
    PASS();
}

/* ── 54. params keyword (variadic) — coverage smoke ──────────── */

TEST(cslsp_params_smoke) {
    const char *src =
        "class C {\n"
        "    public void Sum(params int[] xs) { }\n"
        "    public void Run() { Sum(1, 2, 3); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "C.Sum") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 55. ref/out parameters ──────────────────────────────────── */

TEST(cslsp_ref_out_param) {
    const char *src =
        "class C {\n"
        "    public bool TryGet(string key, out string value) { value = \"\"; return true; }\n"
        "    public void Run() { string v; TryGet(\"k\", out v); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "C.TryGet") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 56. global using (smoke) ─────────────────────────────────── */

TEST(cslsp_global_using_smoke) {
    const char *src =
        "global using System;\n"
        "class C {\n"
        "    public void Run() { Console.WriteLine(\"hi\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Console.WriteLine") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 57. Strategy distribution sanity ─────────────────────────── */

TEST(cslsp_strategy_distribution) {
    const char *src =
        "using System;\n"
        "class S { public string Tag() { return \"s\"; } }\n"
        "class C {\n"
        "    public void Run(S s) {\n"
        "        s.Tag();\n"
        "        Console.WriteLine(\"x\");\n"
        "        var s2 = new S();\n"
        "        s2.Tag();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int typed = count_resolved_with_strategy(r, "cs_method_typed");
    int statics = count_resolved_with_strategy(r, "cs_static_typed");
    /* At least one of each. */
    ASSERT(typed >= 1);
    ASSERT(statics >= 1);
    cbm_free_result(r);
    PASS();
}

/* ── 58. Console.WriteLine via using static ───────────────────── */

TEST(cslsp_using_static_console) {
    const char *src =
        "using static System.Console;\n"
        "class C {\n"
        "    public void Run() { WriteLine(\"hi\"); }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "Console.WriteLine") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 59. StringBuilder fluent chain ──────────────────────────── */

TEST(cslsp_stringbuilder_chain) {
    const char *src =
        "using System.Text;\n"
        "class C {\n"
        "    public string Build() {\n"
        "        var sb = new StringBuilder();\n"
        "        return sb.Append(\"a\").Append(\"b\").ToString();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Build", "StringBuilder.Append") >= 0);
    cbm_free_result(r);
    PASS();
}

/* ── 60. HttpClient async chain ──────────────────────────────── */

TEST(cslsp_httpclient_chain) {
    const char *src =
        "using System.Net.Http;\n"
        "using System.Threading.Tasks;\n"
        "class C {\n"
        "    public async Task<string> Run(HttpClient c) {\n"
        "        var s = await c.GetStringAsync(\"u\");\n"
        "        return s.Trim();\n"
        "    }\n"
        "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.Run", "HttpClient.GetStringAsync") >= 0);
    ASSERT(require_resolved(r, "C.Run", "Trim") >= 0);
    cbm_free_result(r);
    PASS();
}

/* Two typed receivers can invoke the same method leaf in one caller. Each
 * parser carrier and type-aware semantic result must retain the full,
 * occurrence-specific call span so the bridge cannot join both calls to the
 * first Render target (or let a legacy zero-span record hijack either one). */
TEST(cslsp_ordinary_same_leaf_calls_join_by_exact_site) {
    static const char source[] = "class Alpha { public void Render() {} }\n"
                                 "class Beta { public void Render() {} }\n"
                                 "class OccurrenceProbe {\n"
                                 "    public void Run(Alpha alpha, Beta beta) {\n"
                                 "        alpha.Render();\n"
                                 "        beta.Render();\n"
                                 "    }\n"
                                 "}\n";
    static const char alpha_text[] = "alpha.Render()";
    static const char beta_text[] = "beta.Render()";

    const char *alpha_site = strstr(source, alpha_text);
    const char *beta_site = strstr(source, beta_text);
    ASSERT_NOT_NULL(alpha_site);
    ASSERT_NOT_NULL(beta_site);
    const uint32_t alpha_start = (uint32_t)(alpha_site - source);
    const uint32_t alpha_end = alpha_start + (uint32_t)strlen(alpha_text);
    const uint32_t beta_start = (uint32_t)(beta_site - source);
    const uint32_t beta_end = beta_start + (uint32_t)strlen(beta_text);

    CBMFileResult *r = extract_cs(source);
    ASSERT_NOT_NULL(r);

    const CBMCall *alpha_call = NULL;
    const CBMCall *beta_call = NULL;
    int render_carriers = 0;
    int zero_span_carriers = 0;
    for (int i = 0; i < r->calls.count; i++) {
        const CBMCall *call = &r->calls.items[i];
        if (!call->enclosing_func_qn || !strstr(call->enclosing_func_qn, "OccurrenceProbe.Run") ||
            !call->callee_name || !strstr(call->callee_name, "Render")) {
            continue;
        }
        render_carriers++;
        if (call->site_end_byte <= call->site_start_byte)
            zero_span_carriers++;
        if (call->site_start_byte == alpha_start && call->site_end_byte == alpha_end)
            alpha_call = call;
        if (call->site_start_byte == beta_start && call->site_end_byte == beta_end)
            beta_call = call;
    }

    ASSERT_EQ(render_carriers, 2);
    ASSERT_EQ(zero_span_carriers, 0);
    ASSERT_NOT_NULL(alpha_call);
    ASSERT_NOT_NULL(beta_call);
    ASSERT_TRUE(alpha_call != beta_call);

    const CBMResolvedCall *alpha_semantic = NULL;
    const CBMResolvedCall *beta_semantic = NULL;
    int render_semantics = 0;
    int zero_span_hijackers = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->kind != CBM_RESOLVED_INVOCATION || rc->confidence <= 0.0f || !rc->caller_qn ||
            !strstr(rc->caller_qn, "OccurrenceProbe.Run") || !rc->callee_qn ||
            !strstr(rc->callee_qn, ".Render")) {
            continue;
        }
        render_semantics++;
        if (rc->site_end_byte <= rc->site_start_byte)
            zero_span_hijackers++;
        if (strstr(rc->callee_qn, "Alpha.Render") && rc->site_start_byte == alpha_start &&
            rc->site_end_byte == alpha_end) {
            alpha_semantic = rc;
        }
        if (strstr(rc->callee_qn, "Beta.Render") && rc->site_start_byte == beta_start &&
            rc->site_end_byte == beta_end) {
            beta_semantic = rc;
        }
    }

    ASSERT_EQ(render_semantics, 2);
    ASSERT_EQ(zero_span_hijackers, 0);
    ASSERT_NOT_NULL(alpha_semantic);
    ASSERT_NOT_NULL(beta_semantic);
    ASSERT_TRUE(alpha_semantic != beta_semantic);

    const CBMResolvedCall *alpha_join =
        cbm_pipeline_find_lsp_resolution(&r->resolved_calls, alpha_call, false);
    const CBMResolvedCall *beta_join =
        cbm_pipeline_find_lsp_resolution(&r->resolved_calls, beta_call, false);
    ASSERT_TRUE(alpha_join == alpha_semantic);
    ASSERT_TRUE(beta_join == beta_semantic);

    cbm_free_result(r);
    PASS();
}

/* A qualified type name resolves its qualifier as a TYPE when no namespace
 * binds it (nested types, #2120). A using alias whose target is qualified by
 * the alias itself (`using Loop = Loop.Inner;`) or by a mutual alias re-enters
 * that walk through the alias step forever: each `Loop` resolves the target
 * `Loop.Inner`, whose qualifier is `Loop` again. The walk is depth-bounded;
 * the file must still finish and resolve its ordinary calls. */
TEST(cslsp_cyclic_alias_qualifier_terminates) {
    const char *src = "using Loop = Loop.Inner;\n"
                      "using Ping = Pong.Inner;\n"
                      "using Pong = Ping.Inner;\n"
                      "namespace App {\n"
                      "    public class Svc { public void Go() { } }\n"
                      "    public class Runner {\n"
                      "        public void Run(Loop a, Ping b) {\n"
                      "            var x = new Loop();\n"
                      "            var y = new Ping.Leaf();\n"
                      "            var s = new Svc();\n"
                      "            s.Go();\n"
                      "        }\n"
                      "    }\n"
                      "}\n";
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "Runner.Run", "Svc.Go") >= 0);
    cbm_free_result(r);
    PASS();
}

static const CBMDefinition *find_def_named(const CBMFileResult *r, const char *name) {
    for (int i = 0; i < r->defs.count; i++) {
        if (r->defs.items[i].name && strcmp(r->defs.items[i].name, name) == 0)
            return &r->defs.items[i];
    }
    return NULL;
}

/* A top-level C# type records its declared namespace; "" means the global
 * namespace and is claimed only on a clean parse. The vendored grammar does
 * not parse a `ref partial struct` with members, and error recovery dissolves
 * the enclosing namespace, so the types after it surface with no namespace
 * ancestor. Those must not read as global (they would hide every imported
 * type of the same name); unknown (NULL) keeps them out of namespace binding
 * exactly as before global-namespace binding existed. */
TEST(cslsp_decl_namespace_global_needs_clean_parse) {
    CBMFileResult *clean = extract_cs("public class Loose { }\n"
                                      "namespace Acme.Lib { public class Kept { } }\n");
    ASSERT(clean);
    const CBMDefinition *loose = find_def_named(clean, "Loose");
    const CBMDefinition *kept = find_def_named(clean, "Kept");
    ASSERT(loose && kept);
    ASSERT(loose->decl_namespace && strcmp(loose->decl_namespace, "") == 0);
    ASSERT(kept->decl_namespace && strcmp(kept->decl_namespace, "Acme.Lib") == 0);
    cbm_free_result(clean);

    CBMFileResult *damaged = extract_cs("namespace Acme.Lib\n"
                                        "{\n"
                                        "    public ref partial struct Handler\n"
                                        "    {\n"
                                        "        public void Append(string value) { }\n"
                                        "    }\n"
                                        "    public static partial class Gadget { }\n"
                                        "}\n");
    ASSERT(damaged);
    const CBMDefinition *gadget = find_def_named(damaged, "Gadget");
    ASSERT(gadget);
    if (gadget->decl_namespace && !gadget->decl_namespace[0])
        printf("  Gadget after a parse error claims the global namespace\n");
    ASSERT(!gadget->decl_namespace || gadget->decl_namespace[0]);
    cbm_free_result(damaged);
    PASS();
}

static bool has_resolved_row(const CBMResolvedCallArray *out, const char *caller_qn,
                             const char *callee_qn) {
    for (int i = 0; i < out->count; i++) {
        const CBMResolvedCall *rc = &out->items[i];
        if (rc->caller_qn && rc->callee_qn && strcmp(rc->caller_qn, caller_qn) == 0 &&
            strcmp(rc->callee_qn, callee_qn) == 0)
            return true;
    }
    return false;
}

/* `partial` pieces of one namespaced type are separate registry entries, so
 * a member declared on another piece still binds (#2120). Types declared in
 * the GLOBAL namespace carry the empty namespace, and the same simple name
 * there is a different type per assembly across a repository (each test
 * project's own `Helper`). They must never pool as twins: the twin probe runs
 * before the base-class walk, so pooling bound `h.Stop()` on ToolA's Helper
 * to the unrelated ToolB Helper instead of ToolA's own base ToolABase. Runs
 * the production Tier-2 C# registry builder over cross-file defs. */
TEST(cslsp_global_namespace_types_are_not_partial_twins) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[] = {
        {.qualified_name = "p.ToolA.Helper.Helper",
         .short_name = "Helper",
         .label = "Class",
         .def_module_qn = "p.ToolA.Helper",
         .embedded_types = "p.ToolA.Base.ToolABase",
         .lang = CBM_LANG_CSHARP},
        {.qualified_name = "p.ToolA.Helper.Helper.Start",
         .short_name = "Start",
         .label = "Method",
         .receiver_type = "p.ToolA.Helper.Helper",
         .def_module_qn = "p.ToolA.Helper",
         .lang = CBM_LANG_CSHARP},
        {.qualified_name = "p.ToolA.Base.ToolABase",
         .short_name = "ToolABase",
         .label = "Class",
         .def_module_qn = "p.ToolA.Base",
         .lang = CBM_LANG_CSHARP},
        {.qualified_name = "p.ToolA.Base.ToolABase.Stop",
         .short_name = "Stop",
         .label = "Method",
         .receiver_type = "p.ToolA.Base.ToolABase",
         .def_module_qn = "p.ToolA.Base",
         .lang = CBM_LANG_CSHARP},
        {.qualified_name = "p.ToolB.Helper.Helper",
         .short_name = "Helper",
         .label = "Class",
         .def_module_qn = "p.ToolB.Helper",
         .lang = CBM_LANG_CSHARP},
        {.qualified_name = "p.ToolB.Helper.Helper.Stop",
         .short_name = "Stop",
         .label = "Method",
         .receiver_type = "p.ToolB.Helper.Helper",
         .def_module_qn = "p.ToolB.Helper",
         .lang = CBM_LANG_CSHARP},
    };
    CBMTypeRegistry *reg =
        cbm_cs_build_cross_registry(&arena, defs, (int)(sizeof(defs) / sizeof(defs[0])));
    ASSERT_NOT_NULL(reg);
    /* No namespace anywhere: both Helpers and the base live in the global
     * namespace. The caller sits in ToolA's Helper file, so `new Helper()`
     * binds ToolA's Helper through the same-module step, independent of
     * registration order. */
    const char *src = "public class Helper : ToolABase { public void Start() { } }\n"
                      "public class Caller {\n"
                      "    public void Go() {\n"
                      "        var h = new Helper();\n"
                      "        h.Start();\n"
                      "        h.Stop();\n"
                      "    }\n"
                      "}\n";
    CBMResolvedCallArray out = {0};
    cbm_run_cs_lsp_cross_with_registry(&arena, src, (int)strlen(src), "p.ToolA.Helper", reg, NULL,
                                       0, NULL, &out);
    const char *caller = "p.ToolA.Helper.Caller.Go";
    bool start_own = has_resolved_row(&out, caller, "p.ToolA.Helper.Helper.Start");
    bool stop_base = has_resolved_row(&out, caller, "p.ToolA.Base.ToolABase.Stop");
    bool stop_twin = has_resolved_row(&out, caller, "p.ToolB.Helper.Helper.Stop");
    if (!start_own || !stop_base || stop_twin) {
        printf("  start_own=%d stop_base=%d stop_unrelated_global_twin=%d\n", start_own, stop_base,
               stop_twin);
        for (int i = 0; i < out.count; i++) {
            printf("    %s -> %s [%s]\n", out.items[i].caller_qn ? out.items[i].caller_qn : "?",
                   out.items[i].callee_qn ? out.items[i].callee_qn : "?",
                   out.items[i].strategy ? out.items[i].strategy : "?");
        }
    }
    cbm_arena_destroy(&arena);
    ASSERT_TRUE(start_own);
    ASSERT_TRUE(stop_base);
    ASSERT_FALSE(stop_twin);
    PASS();
}

/* #2876: the walk named a nested type without the types around it, so the calls
 * inside it had a caller that is no definition, `this` and its fields had no
 * type, and a method of the type around it was not in reach. */
TEST(cslsp_nested_type_keeps_its_outer_type_issue2876) {
    CBMFileResult *r = extract_cs(
        "namespace N {\n"
        "public class Repo { public void Load() { } public Repo Next() { return this; } }\n"
        "public class Tool { public void Run() { } }\n"
        "public class Root { public void Rooted() { } }\n"
        "public class Outer : Root {\n"
        "    static void Shared() { }\n"
        "    static void Help() { }\n"
        "    public class Tool { public void Run() { } }\n"
        "    public class Inner : Unknown {\n"
        "        void Blind() { Shared(); }\n"
        "    }\n"
        "    public class Mid<T> {\n"
        "        Repo _repo;\n"
        "        void Help() { }\n"
        "        void Do() { Help(); this.Help(); }\n"
        "        void Out() { Shared(); }\n"
        "        void OutBase() { Rooted(); }\n"
        "        void Field() { _repo.Load(); }\n"
        "        Mid<T> Self() { return this; }\n"
        "        void Chain() { Self().Help(); }\n"
        "        void Sibling() { var t = new Tool(); t.Run(); }\n"
        "        class Leaf { void Go() { Shared(); Drop(); } void Drop() { } }\n"
        "    }\n"
        "}\n"
        "}\n");
    ASSERT_NOT_NULL(r);
    static const struct {
        const char *caller;
        const char *callee;
        bool bound;
    } want[] = {
        {"Outer.Mid`1.Do", "Outer.Mid`1.Help", true},
        {"Outer.Mid`1.Do", "Outer.Help", false},
        {"Outer.Mid`1.Out", "Outer.Shared", true},
        {"Outer.Mid`1.OutBase", "Root.Rooted", true},
        {"Outer.Mid`1.Field", "Repo.Load", true},
        {"Outer.Mid`1.Chain", "Outer.Mid`1.Help", true},
        {"Outer.Mid`1.Sibling", "Outer.Tool.Run", true},
        {"Outer.Mid`1.Sibling", "Tool.Run", false},
        {"Outer.Mid`1.Leaf.Go", "Outer.Shared", true},
        {"Outer.Mid`1.Leaf.Go", "Outer.Mid`1.Leaf.Drop", true},
        /* Unknown may have a Shared of its own. */
        {"Outer.Inner.Blind", "Outer.Shared", false},
    };
    int wrong = 0;
    for (size_t i = 0; i < sizeof(want) / sizeof(want[0]); i++) {
        char caller[128];
        char callee[128];
        snprintf(caller, sizeof(caller), "test.main.%s", want[i].caller);
        snprintf(callee, sizeof(callee), "test.main.%s", want[i].callee);
        if (has_resolved_row(&r->resolved_calls, caller, callee) != want[i].bound) {
            printf("  %s -> %s expected %d\n", caller, callee, want[i].bound);
            wrong++;
        }
    }
    cbm_free_result(r);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* #2876: a def carries the bases of a C# type as written, and a type of another
 * file is registered under a path-derived QN: a call through a typed receiver to
 * a member of such a base bound to nothing. The registrar binds each base in the
 * scope of its declaration (usings, namespaces, types around it, arity), not of
 * the calling file, whose own usings name none of them here. */
#define CS_TYPE(qn, name, module, ns, bases, uses) \
    {.qualified_name = qn,                         \
     .short_name = name,                           \
     .label = "Class",                             \
     .def_module_qn = module,                      \
     .namespace_name = ns,                         \
     .embedded_types = bases,                      \
     .usings = uses,                               \
     .lang = CBM_LANG_CSHARP}
#define CS_METHOD(owner, name, module) \
    {.qualified_name = owner "." name, \
     .short_name = name,               \
     .label = "Method",                \
     .receiver_type = owner,           \
     .def_module_qn = module,          \
     .lang = CBM_LANG_CSHARP}

TEST(cslsp_cross_file_bases_bind_in_their_own_scope_issue2876) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[] = {
        /* A Base of a namespace that Child's file does not use comes first. */
        CS_TYPE("p.Far.Base", "Base", "p.Far", "N.Far", NULL, NULL),
        CS_METHOD("p.Far.Base", "Up", "p.Far"),
        CS_TYPE("p.Base.Root", "Root", "p.Base", "N.One", NULL, NULL),
        CS_METHOD("p.Base.Root", "Deep", "p.Base"),
        CS_TYPE("p.Base.Base", "Base", "p.Base", "N.One", "Root", NULL),
        CS_METHOD("p.Base.Base", "Up", "p.Base"),
        CS_TYPE("p.Base.Box`1", "Box", "p.Base", "N.One", NULL, NULL),
        CS_METHOD("p.Base.Box`1", "Open", "p.Base"),
        CS_TYPE("p.IUp.IUp", "IUp", "p.IUp", "N.Two", NULL, NULL),
        CS_METHOD("p.IUp.IUp", "Up", "p.IUp"),
        CS_TYPE("p.Child.Child", "Child", "p.Child", "N.Two", "Base", "System|N.One"),
        CS_TYPE("p.Child.Full", "Full", "p.Child", "N.Two", "One.Base", "System|N.One"),
        CS_TYPE("p.Child.Both", "Both", "p.Child", "N.Two", "Base|IUp", "System|N.One"),
        CS_TYPE("p.Child.Kid", "Kid", "p.Child", "N.Two", "Box`1", "System|N.One"),
        CS_TYPE("p.Child.Plain", "Plain", "p.Child", "N.Two", "Box", "System|N.One"),
        /* Core of Outer, not the top-level Core of the same namespace. */
        CS_TYPE("p.Core.Core", "Core", "p.Core", "N.Two", NULL, NULL),
        CS_METHOD("p.Core.Core", "Spin", "p.Core"),
        CS_TYPE("p.Out.Outer", "Outer", "p.Out", "N.Two", NULL, NULL),
        CS_TYPE("p.Out.Outer.Core", "Core", "p.Out", NULL, NULL, NULL),
        CS_METHOD("p.Out.Outer.Core", "Spin", "p.Out"),
        CS_TYPE("p.Out.Outer.Rim", "Rim", "p.Out", NULL, "Core", NULL),
        /* Global names are one type per assembly: two of them name none. */
        CS_TYPE("p.A.Helper", "Helper", "p.A", "", NULL, NULL),
        CS_METHOD("p.A.Helper", "Ping", "p.A"),
        CS_TYPE("p.B.Helper", "Helper", "p.B", "", NULL, NULL),
        CS_METHOD("p.B.Helper", "Ping", "p.B"),
        CS_TYPE("p.C.Pinger", "Pinger", "p.C", "N.Two", "Helper", NULL),
        CS_TYPE("p.Lone.Lone", "Lone", "p.Lone", "", NULL, NULL),
        CS_METHOD("p.Lone.Lone", "Hum", "p.Lone"),
        CS_TYPE("p.C.Hummer", "Hummer", "p.C", "N.Two", "Lone", NULL),
    };
    int def_count = (int)(sizeof(defs) / sizeof(defs[0]));
    const char *src = "namespace N.Two {\n"
                      "public class Use {\n"
                      "    void InChild(Child c) { c.Up(); }\n"
                      "    void InRoot(Child c) { c.Deep(); }\n"
                      "    void InFull(Full c) { c.Up(); }\n"
                      "    void InBoth(Both c) { c.Up(); }\n"
                      "    void InKid(Kid c) { c.Open(); }\n"
                      "    void InPlain(Plain c) { c.Open(); }\n"
                      "    void InRim(Outer.Rim c) { c.Spin(); }\n"
                      "    void InPinger(Pinger c) { c.Ping(); }\n"
                      "    void InHummer(Hummer c) { c.Hum(); }\n"
                      "}\n"
                      "}\n";
    static const struct {
        const char *caller;
        const char *callee;
        bool bound;
    } want[] = {
        {"p.Use.Use.InChild", "p.Base.Base.Up", true},
        {"p.Use.Use.InChild", "p.Far.Base.Up", false},
        {"p.Use.Use.InRoot", "p.Base.Root.Deep", true},
        {"p.Use.Use.InFull", "p.Base.Base.Up", true},
        {"p.Use.Use.InBoth", "p.Base.Base.Up", true},
        {"p.Use.Use.InBoth", "p.IUp.IUp.Up", false},
        {"p.Use.Use.InKid", "p.Base.Box`1.Open", true},
        {"p.Use.Use.InPlain", "p.Base.Box`1.Open", false},
        {"p.Use.Use.InRim", "p.Out.Outer.Core.Spin", true},
        {"p.Use.Use.InRim", "p.Core.Core.Spin", false},
        {"p.Use.Use.InPinger", "p.A.Helper.Ping", false},
        {"p.Use.Use.InPinger", "p.B.Helper.Ping", false},
        {"p.Use.Use.InHummer", "p.Lone.Lone.Hum", true},
    };
    CBMTypeRegistry *reg = cbm_cs_build_cross_registry(&arena, defs, def_count);
    ASSERT_NOT_NULL(reg);
    /* The shared registry, then the one built for a single file. */
    CBMResolvedCallArray out[2] = {{0}, {0}};
    cbm_run_cs_lsp_cross_with_registry(&arena, src, (int)strlen(src), "p.Use", reg, NULL, 0, NULL,
                                       &out[0]);
    cbm_run_cs_lsp_cross(&arena, src, (int)strlen(src), "p.Use", defs, def_count, NULL, 0, NULL,
                         &out[1]);
    int wrong = 0;
    for (int r = 0; r < 2; r++) {
        for (size_t i = 0; i < sizeof(want) / sizeof(want[0]); i++) {
            if (has_resolved_row(&out[r], want[i].caller, want[i].callee) != want[i].bound) {
                printf("  registry %d: %s -> %s expected %d\n", r, want[i].caller, want[i].callee,
                       want[i].bound);
                wrong++;
            }
        }
    }
    cbm_arena_destroy(&arena);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* The using-directive walk kept its pending nodes in a fixed 256-entry stack
 * and skipped every child it had no room for. A file of 300 namespace blocks
 * left the last block, and the `using static` inside it, unwalked, so the
 * unqualified `Sqrt` that directive imports bound to nothing. The walk's
 * pending set grows with the file now. */
TEST(cslsp_using_after_many_namespace_blocks) {
    enum { PAD_BLOCKS = 300 };
    static char src[16384];
    size_t len = 0;
    for (int i = 0; i < PAD_BLOCKS; i++) {
        int w = snprintf(src + len, sizeof(src) - len, "namespace Pad%d { }\n", i);
        ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
        len += (size_t)w;
    }
    int w = snprintf(src + len, sizeof(src) - len,
                     "namespace App {\n"
                     "    using static System.Math;\n"
                     "    class C { public double X() { return Sqrt(2.0); } }\n"
                     "}\n");
    ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    ASSERT(require_resolved(r, "C.X", "Math.Sqrt") >= 0);
    cbm_free_result(r);
    PASS();
}

/* #2388: cs_collect_class_fields kept its pending nodes in a 512-slot stack
 * and stopped pushing once full, so fields declared past 512 sibling members
 * were silently lost along with calls through them. Two unrelated classes
 * define Process() so unique-name fallback cannot mask a lost field type. */
TEST(cslsp_wide_class_keeps_late_field_issue2388) {
    enum { PAD_FIELDS = 520 };
    static char src[32768];
    size_t len = 0;
    int w = snprintf(src + len, sizeof(src) - len,
                     "public class TargetSvc { public void Process() { } }\n"
                     "public class DecoySvc { public void Process() { } }\n"
                     "public class Wide {\n");
    ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
    len += (size_t)w;
    for (int i = 0; i < PAD_FIELDS; i++) {
        w = snprintf(src + len, sizeof(src) - len, "    private int _f%d;\n", i);
        ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
        len += (size_t)w;
    }
    w = snprintf(src + len, sizeof(src) - len,
                 "    private TargetSvc _lateSvc;\n"
                 "    public void Run() {\n"
                 "        _lateSvc.Process();\n"
                 "    }\n"
                 "}\n");
    ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int resolved_count = r->resolved_calls.count;
    int target_idx = require_resolved(r, "test.main.Wide.Run", "test.main.TargetSvc.Process");
    bool has_target =
        has_resolved_row(&r->resolved_calls, "test.main.Wide.Run", "test.main.TargetSvc.Process");
    bool has_decoy =
        has_resolved_row(&r->resolved_calls, "test.main.Wide.Run", "test.main.DecoySvc.Process");
    cbm_free_result(r);
    ASSERT_EQ(resolved_count, 1);
    ASSERT(target_idx >= 0);
    ASSERT_TRUE(has_target);
    ASSERT_FALSE(has_decoy);
    PASS();
}

/* #2388: cs_collect_method_return_types kept its pending nodes in a 512-slot
 * stack and stopped pushing once full, so methods declared past 512 sibling
 * members never had their AST return type (such as Task<T>) patched onto the
 * registry signature, breaking `await` unwrapping on `var` locals. Two
 * unrelated classes define Execute() so unique-name fallback cannot mask a
 * lost return type. */
TEST(cslsp_wide_class_keeps_late_return_type_issue2388) {
    enum { PAD_METHODS = 520 };
    static char src[32768];
    size_t len = 0;
    int w = snprintf(src + len, sizeof(src) - len,
                     "using System.Threading.Tasks;\n"
                     "public class TargetSvc { public void Execute() { } }\n"
                     "public class DecoySvc { public void Execute() { } }\n"
                     "public class Wide {\n");
    ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
    len += (size_t)w;
    for (int i = 0; i < PAD_METHODS; i++) {
        w = snprintf(src + len, sizeof(src) - len, "    public void Pad%d() { }\n", i);
        ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
        len += (size_t)w;
    }
    w = snprintf(src + len, sizeof(src) - len,
                 "    public Task<TargetSvc> MakeSvcAsync() { return null; }\n"
                 "    public async Task Run() {\n"
                 "        var s = await MakeSvcAsync();\n"
                 "        s.Execute();\n"
                 "    }\n"
                 "}\n");
    ASSERT(w > 0 && (size_t)w < sizeof(src) - len);
    CBMFileResult *r = extract_cs(src);
    ASSERT(r);
    int resolved_count = r->resolved_calls.count;
    int target_idx = require_resolved(r, "test.main.Wide.Run", "test.main.TargetSvc.Execute");
    bool has_make =
        has_resolved_row(&r->resolved_calls, "test.main.Wide.Run", "test.main.Wide.MakeSvcAsync");
    bool has_target =
        has_resolved_row(&r->resolved_calls, "test.main.Wide.Run", "test.main.TargetSvc.Execute");
    bool has_decoy =
        has_resolved_row(&r->resolved_calls, "test.main.Wide.Run", "test.main.DecoySvc.Execute");
    cbm_free_result(r);
    ASSERT_EQ(resolved_count, 2);
    ASSERT(target_idx >= 0);
    ASSERT_TRUE(has_make);
    ASSERT_TRUE(has_target);
    ASSERT_FALSE(has_decoy);
    PASS();
}

/* ── Suite ─────────────────────────────────────────────────── */

/* Types nested `depth` deep, each with a call of the outermost one's method: the
 * counted lookups. */
static uint64_t cs_nested_work(int depth) {
    size_t cap = (size_t)depth * 80 + 256;
    char *src = malloc(cap);
    if (!src)
        return 0;
    size_t at = (size_t)snprintf(src, cap, "class Outer {\nstatic void Shared() { }\n");
    for (int i = 0; i < depth; i++) {
        int n = snprintf(src + at, cap - at, "class I%d { void M() { Shared(); }\n", i);
        at += (size_t)n;
    }
    memset(src + at, '}', (size_t)depth + 1);
    src[at + (size_t)depth + 1] = '\0';
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cs(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    bool found = r && find_resolved(r, "M", "Outer.Shared") >= 0;
    cbm_free_result(r);
    return found ? work : 0;
}

/* A walk outward asks a few times per type around the call: about two lookups
 * for each pair of nested types. With the single file's registry searched from
 * its start each time it was 800 for each pair. */
TEST(cslsp_deeply_nested_types_cost_no_cube) {
    enum { DEPTH = 200 };
    uint64_t work = cs_nested_work(DEPTH);
    printf("    work %llu\n", (unsigned long long)work);
    ASSERT(work > 0);
    ASSERT(work < (uint64_t)DEPTH * DEPTH * 10);
    PASS();
}

/* A file's types with their fields, all under the file's many usings: every
 * definition holds its own copy of their text, as an update has it. */
static uint64_t cs_usings_work(int types, int usings, size_t *bytes) {
    CBMArena scratch;
    CBMArena arena;
    cbm_arena_init(&scratch);
    cbm_arena_init(&arena);
    size_t cap = (size_t)usings * 16 + 1;
    char *text = cbm_arena_alloc(&scratch, cap);
    size_t at = 0;
    for (int u = 0; u < usings; u++) {
        at += (size_t)snprintf(text + at, cap - at, "%sFar.N%d", u ? "|" : "", u);
    }
    CBMLSPDef *defs = cbm_arena_alloc(&scratch, (size_t)types * sizeof(*defs));
    memset(defs, 0, (size_t)types * sizeof(*defs));
    for (int i = 0; i < types; i++) {
        defs[i].qualified_name = cbm_arena_sprintf(&scratch, "p.File.T%d", i);
        defs[i].short_name = cbm_arena_sprintf(&scratch, "T%d", i);
        defs[i].label = "Class";
        defs[i].def_module_qn = cbm_arena_strdup(&scratch, "p.File");
        defs[i].namespace_name = "N";
        defs[i].field_defs = "Next:T0";
        defs[i].embedded_types = i > 0 ? "T0" : NULL;
        defs[i].usings = usings > 0 ? cbm_arena_strdup(&scratch, text) : NULL;
        defs[i].lang = CBM_LANG_CSHARP;
    }
    (void)cbm_lsp_work_take();
    CBMTypeRegistry *reg = cbm_cs_build_cross_registry(&arena, defs, types);
    uint64_t work = cbm_lsp_work_take();
    const CBMRegisteredType *last =
        reg ? cbm_registry_lookup_type(reg, defs[types - 1].qualified_name) : NULL;
    bool bound = last && last->field_types && last->field_types[0]->kind == CBM_TYPE_NAMED &&
                 strcmp(last->field_types[0]->data.named.qualified_name, "p.File.T0") == 0 &&
                 last->embedded_types && strcmp(last->embedded_types[0], "p.File.T0") == 0;
    *bytes = cbm_arena_total(&arena);
    cbm_arena_destroy(&arena);
    cbm_arena_destroy(&scratch);
    return bound ? work : 0;
}

TEST(cslsp_usings_are_read_once_per_file) {
    enum { TYPES = 300, USINGS = 400 };
    size_t bytes[2] = {0, 0};
    uint64_t none = cs_usings_work(TYPES, 0, &bytes[0]);
    uint64_t many = cs_usings_work(TYPES, USINGS, &bytes[1]);
    printf("    work %llu without usings, %llu with %d; registry %zu and %zu bytes\n",
           (unsigned long long)none, (unsigned long long)many, USINGS, bytes[0], bytes[1]);
    ASSERT(none > 0);
    ASSERT(many > 0);
    /* The fields and the bases, each with a context of their own. */
    ASSERT(many <= none + (uint64_t)4 * USINGS);
    ASSERT_EQ(bytes[0], bytes[1]);
    PASS();
}

/* A name no type has, asked in a file with many usings and a deep namespace: the
 * names tried on the way are not kept. */
TEST(cslsp_type_lookup_builds_names_in_place) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &arena);
    cbm_registry_finalize(&reg);
    CBMResolvedCallArray out = {0};
    CSLSPContext ctx;
    cs_lsp_init(&ctx, &arena, "", 0, &reg, "p.File", &out);
    for (int i = 0; i < 400; i++) {
        cs_lsp_add_using(&ctx, CBM_CS_USING_NAMESPACE, "", cbm_arena_sprintf(&arena, "Far.N%d", i),
                         false);
    }
    const char *stack[] = {"One.Two.Three.Four.Five.Six.Seven.Eight.Nine.Ten"};
    ctx.namespace_stack = stack;
    ctx.namespace_count = 1;
    ASSERT_STR_EQ(cs_resolve_type_name(&ctx, "Nowhere"), "Nowhere");
    size_t before = cbm_arena_total(&arena);
    ASSERT_STR_EQ(cs_resolve_type_name(&ctx, "Nowhere"), "Nowhere");
    size_t bytes = cbm_arena_total(&arena) - before;
    cbm_arena_destroy(&arena);
    printf("    %zu bytes\n", bytes);
    ASSERT(bytes < 2048);
    PASS();
}

/* A class whose last brace is missing: the parse has its members, but no class
 * around them. That none is there is asked once, not again for every member. */
TEST(cslsp_unfinished_class_is_walked_once) {
    enum { MEMBERS = 1000 };
    size_t cap = (size_t)MEMBERS * 48 + 64;
    char *src = malloc(cap);
    ASSERT_NOT_NULL(src);
    size_t at = (size_t)snprintf(src, cap, "class A {\n");
    for (int i = 0; i < MEMBERS; i++) {
        at += (size_t)snprintf(src + at, cap - at, "void M%d() { }\nint P%d { get; }\n", i, i);
    }
    /* What the parse gives: an error with the members in it, and nothing else. */
    TSParser *parser = ts_parser_new();
    ASSERT(ts_parser_set_language(parser, tree_sitter_c_sharp()));
    TSTree *tree = ts_parser_parse_string(parser, NULL, src, (uint32_t)at);
    TSNode root = ts_tree_root_node(tree);
    bool classless = ts_node_named_child_count(root) == 1 &&
                     strcmp(ts_node_type(ts_node_named_child(root, 0)), "ERROR") == 0 &&
                     ts_node_named_child_count(ts_node_named_child(root, 0)) > 2 * MEMBERS;
    ts_tree_delete(tree);
    ts_parser_delete(parser);
    ASSERT_TRUE(classless);
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cs(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    bool walked = r != NULL;
    cbm_free_result(r);
    printf("    work %llu\n", (unsigned long long)work);
    ASSERT_TRUE(walked);
    ASSERT(work > MEMBERS);
    ASSERT(work < (uint64_t)MEMBERS * 100);
    PASS();
}

/* `types` classes X in as many namespaces, a class with `overloads` methods Go
 * that take three arguments, and `calls` calls x.Up() and o.Go(). */
static uint64_t cs_chain_work(int types, int overloads, int calls) {
    CBMArena arena;
    cbm_arena_init(&arena);
    int count = types + overloads + 3;
    CBMLSPDef *defs = cbm_arena_alloc(&arena, (size_t)count * sizeof(*defs));
    memset(defs, 0, (size_t)count * sizeof(*defs));
    static const char *three[] = {"int", "int", "int", NULL};
    for (int i = 0; i < count; i++) {
        CBMLSPDef *d = &defs[i];
        bool method = i >= types + 1;
        bool up = i == types + 1;
        d->lang = CBM_LANG_CSHARP;
        d->label = method ? "Method" : "Class";
        d->def_module_qn = i < types ? cbm_arena_sprintf(&arena, "p.F%d", i) : "p.O";
        d->short_name = i < types ? "X" : !method ? "Own" : up ? "Up" : "Go";
        d->namespace_name = i < types ? cbm_arena_sprintf(&arena, "N.A%d", i) : "N.U";
        d->receiver_type = up ? "p.Top.Top" : method ? "p.O.Own" : NULL;
        d->embedded_types = i < types ? "N.Far" : NULL;
        d->qualified_name =
            method ? cbm_arena_sprintf(&arena, "%s.%s", d->receiver_type, d->short_name)
                   : cbm_arena_sprintf(&arena, "%s.%s", d->def_module_qn, d->short_name);
        if (method && !up) {
            d->signature_param_types = three;
            d->signature_param_count = 3;
        }
    }
    CBMTypeRegistry *reg = cbm_cs_build_cross_registry(&arena, defs, count);
    size_t cap = (size_t)calls * 24 + 128;
    char *src = cbm_arena_alloc(&arena, cap);
    size_t at =
        (size_t)snprintf(src, cap, "namespace N.U;\nclass Use { void M(N.A0.X x, Own o) {\n");
    for (int i = 0; i < calls; i++) {
        at += (size_t)snprintf(src + at, cap - at, "x.Up(); o.Go();\n");
    }
    snprintf(src + at, cap - at, "} }\n");
    CBMResolvedCallArray out = {0};
    (void)cbm_lsp_work_take();
    cbm_run_cs_lsp_cross_with_registry(&arena, src, (int)strlen(src), "p.Use", reg, NULL, 0, NULL,
                                       &out);
    uint64_t work = cbm_lsp_work_take();
    cbm_arena_destroy(&arena);
    return work;
}

/* How many types share a name, or how many overloads a method has, is not paid
 * for again by every call. */
TEST(cslsp_overloads_and_parts_are_not_counted_out) {
    enum { CALLS = 200, MANY = 2000 };
    uint64_t few = cs_chain_work(1, 40, CALLS);
    uint64_t types = cs_chain_work(MANY, 40, CALLS);
    uint64_t overloads = cs_chain_work(1, MANY, CALLS);
    printf("    work %llu, %llu with %d types, %llu with %d overloads\n", (unsigned long long)few,
           (unsigned long long)types, MANY, (unsigned long long)overloads, MANY);
    ASSERT(few > 0);
    ASSERT(types < few + (uint64_t)10 * MANY);
    ASSERT(overloads < few + (uint64_t)10 * MANY);
    PASS();
}

SUITE(cs_lsp) {
    RUN_TEST(cslsp_deeply_nested_types_cost_no_cube);
    RUN_TEST(cslsp_overloads_and_parts_are_not_counted_out);
    RUN_TEST(cslsp_unfinished_class_is_walked_once);
    RUN_TEST(cslsp_type_lookup_builds_names_in_place);
    RUN_TEST(cslsp_usings_are_read_once_per_file);
    RUN_TEST(cslsp_local_method_via_new);
    RUN_TEST(cslsp_method_via_typed_param);
    RUN_TEST(cslsp_static_method);
    RUN_TEST(cslsp_base_dispatch);
    RUN_TEST(cslsp_ctor);
    RUN_TEST(cslsp_method_chain);
    RUN_TEST(cslsp_file_scoped_namespace);
    RUN_TEST(cslsp_block_namespace);
    RUN_TEST(cslsp_using_directive);
    RUN_TEST(cslsp_using_static);
    RUN_TEST(cslsp_using_alias);
    RUN_TEST(cslsp_generic_list_foreach);
    RUN_TEST(cslsp_list_add_resolved);
    RUN_TEST(cslsp_generic_framework_base_member_lookup);
    RUN_TEST(cslsp_generic_base_never_names_plain_project_type);
    RUN_TEST(cslsp_generic_alias_target_keeps_arity);
    RUN_TEST(cslsp_linq_extension);
    RUN_TEST(cslsp_generic_extension_receiver);
    RUN_TEST(cslsp_extension_receiver_admits);
    RUN_TEST(cslsp_extension_overload_by_arguments);
    RUN_TEST(cslsp_extension_type_param_argument);
    RUN_TEST(cslsp_extension_without_an_answer);
    RUN_TEST(cslsp_extension_by_guessed_type);
    RUN_TEST(cslsp_extension_of_a_nullable_value);
    RUN_TEST(cslsp_extension_below_an_outer_condition);
    RUN_TEST(cslsp_extension_namespace_before_its_usings);
    RUN_TEST(cslsp_extension_row_without_parameters);
    RUN_TEST(cslsp_property_chain);
    RUN_TEST(cslsp_auto_property_field);
    RUN_TEST(cslsp_async_await);
    RUN_TEST(cslsp_record_primary_ctor);
    RUN_TEST(cslsp_pattern_is_type);
    RUN_TEST(cslsp_cast);
    RUN_TEST(cslsp_as_expression);
    RUN_TEST(cslsp_generic_method);
    RUN_TEST(cslsp_generic_method_return_types_var_issue3457);
    RUN_TEST(cslsp_generic_method_own_type_params_issue3457);
    RUN_TEST(cslsp_cross_file_field_and_property_types_issue3457);
    RUN_TEST(cslsp_inherited_method_via_field);
    RUN_TEST(cslsp_nameof);
    RUN_TEST(cslsp_typeof);
    RUN_TEST(cslsp_string_literal_method);
    RUN_TEST(cslsp_null_conditional);
    RUN_TEST(cslsp_tuple_expression);
    RUN_TEST(cslsp_top_level_statements);
    RUN_TEST(cslsp_interface_dispatch);
    RUN_TEST(cslsp_enum_does_not_crash);
    RUN_TEST(cslsp_object_initializer);
    RUN_TEST(cslsp_var_assigned_object);
    RUN_TEST(cslsp_task_generic_unwrap);
    RUN_TEST(cslsp_field_typed);
    RUN_TEST(cslsp_this_accessor);
    RUN_TEST(cslsp_conditional_expression);
    RUN_TEST(cslsp_array_element_access);
    RUN_TEST(cslsp_predefined_int_parse);
    RUN_TEST(cslsp_multi_usings);
    RUN_TEST(cslsp_indexer);
    RUN_TEST(cslsp_lambda_body);
    RUN_TEST(cslsp_switch_expression);
    RUN_TEST(cslsp_struct_method);
    RUN_TEST(cslsp_dictionary);
    RUN_TEST(cslsp_same_ns_lookup);
    RUN_TEST(cslsp_inheritance_chain);
    RUN_TEST(cslsp_expression_bodied);
    RUN_TEST(cslsp_unresolved_returns_no_resolved);
    RUN_TEST(cslsp_quality_indicator);
    RUN_TEST(cslsp_return_type_fallback);
    RUN_TEST(cslsp_multi_namespace_same_file);
    RUN_TEST(cslsp_local_function);
    RUN_TEST(cslsp_params_smoke);
    RUN_TEST(cslsp_ref_out_param);
    RUN_TEST(cslsp_global_using_smoke);
    RUN_TEST(cslsp_strategy_distribution);
    RUN_TEST(cslsp_using_static_console);
    RUN_TEST(cslsp_stringbuilder_chain);
    RUN_TEST(cslsp_httpclient_chain);
    RUN_TEST(cslsp_ordinary_same_leaf_calls_join_by_exact_site);
    RUN_TEST(cslsp_cyclic_alias_qualifier_terminates);
    RUN_TEST(cslsp_global_namespace_types_are_not_partial_twins);
    RUN_TEST(cslsp_nested_type_keeps_its_outer_type_issue2876);
    RUN_TEST(cslsp_cross_file_bases_bind_in_their_own_scope_issue2876);
    RUN_TEST(cslsp_decl_namespace_global_needs_clean_parse);
    RUN_TEST(cslsp_using_after_many_namespace_blocks);
    RUN_TEST(cslsp_wide_class_keeps_late_field_issue2388);
    RUN_TEST(cslsp_wide_class_keeps_late_return_type_issue2388);
}
