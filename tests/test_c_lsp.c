/*
 * test_c_lsp.c — Tests for C/C++ LSP type-aware call resolution.
 *
 * AUTO-GENERATED from internal/cbm/lsp_c_test.go by scripts/port_clsp_tests.py
 * Total: 739 tests ported 1:1.
 *
 * Categories:
 *   - Simple var decl, pointer/dot access, auto inference
 *   - Namespace-qualified, constructors, new/delete
 *   - Implicit/explicit this, type aliases, typedefs
 *   - Scope chains, casts, using-namespace, C mode
 *   - Direct calls, stdlib calls, return type chains
 *   - Method chaining, inheritance, operator overloads
 *   - Cross-file, no-crash safety, templates
 *   - Smart pointers, ADL, overload resolution
 *   - Lambda captures, struct fields, trailing returns
 *   - STL containers, C idioms (func ptrs, opaque handles)
 *   - C11 _Generic, bitfields, unions, varargs
 *   - DLL patterns, SFINAE, placement new
 */
#include "test_framework.h"
#include "../src/foundation/compat.h"
#include "cbm.h"
#include "lsp/c_lsp.h"
#include "lsp/py_lsp.h"
#include "lsp/cs_lsp.h"
#include "lsp/ts_lsp.h"
#include "lsp/go_lsp.h"
#include "lsp/type_registry.h"
#include "lsp/lsp_work.h"
#include "../src/pipeline/lsp_resolve.h"
#include "../src/pipeline/pass_lsp_cross.h"
#include "arena.h"
#include "preprocessor.h"
#include <stdio.h>
#include <stdlib.h>

/* ── Helpers (same as test_go_lsp.c) ───────────────────────────── */

static int find_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->caller_qn && strstr(rc->caller_qn, callerSub) && rc->callee_qn &&
            strstr(rc->callee_qn, calleeSub))
            return i;
    }
    return -1;
}

static int count_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->caller_qn && strstr(rc->caller_qn, callerSub) && rc->callee_qn &&
            strstr(rc->callee_qn, calleeSub))
            n++;
    }
    return n;
}

/* Wrapper: extract C source, return -1 length to auto-compute strlen */
static CBMFileResult *extract_c(const char *src) {
    return cbm_extract_file(src, (int)strlen(src), CBM_LANG_C, "test", "main.c", 0, NULL, NULL);
}

static CBMFileResult *extract_cpp(const char *src) {
    return cbm_extract_file(src, (int)strlen(src), CBM_LANG_CPP, "test", "main.cpp", 0, NULL, NULL);
}

static CBMFileResult *extract_c_family(const char *src, CBMLanguage language) {
    const char *path = language == CBM_LANG_C      ? "main.c"
                       : language == CBM_LANG_CUDA ? "main.cu"
                                                   : "main.cpp";
    return cbm_extract_file(src, (int)strlen(src), language, "test", path, 0, NULL, NULL);
}

TEST(clsp_simple_var_decl) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Foo {\n"
                                 "    int value;\n"
                                 "};\n"
                                 "\n"
                                 "int bar(struct Foo* f);\n"
                                 "\n"
                                 "void baz() {\n"
                                 "    struct Foo x;\n"
                                 "    bar(&x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "baz", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pointer_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test(Foo* p) {\n"
                                   "    p->bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dot_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo x;\n"
                                   "    x.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_auto_inference) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "Foo createFoo() { return Foo(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto x = createFoo();\n"
                                   "    x.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Foo.bar"), 0);
    {
        /* Go test: strategy should NOT be "lsp_unresolved" (auto deduction should resolve) */
        int idx = find_resolved(r, "test", "Foo.bar");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_namespace_qualified) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace ns {\n"
                                   "    class Foo {\n"
                                   "    public:\n"
                                   "        static int staticMethod() { return 0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    ns::Foo::staticMethod();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "staticMethod"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_constructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    Foo(int a, int b) {}\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo x(1, 2);\n"
                                   "    x.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_new_delete) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo* p = new Foo();\n"
                                   "    p->bar();\n"
                                   "    delete p;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_implicit_this) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int helper() { return 0; }\n"
                                   "    void doWork() {\n"
                                   "        helper();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "doWork", "helper");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_explicit_this) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "    void doWork() {\n"
                                   "        this->bar();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "doWork", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_class_template_out_of_line_method_resolves_its_members) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template <typename T> class Vec {\n"
                                   "public:\n"
                                   "    void push(T v);\n"
                                   "    void grow();\n"
                                   "};\n"
                                   "template <typename T> void Vec<T>::grow() {}\n"
                                   "template <typename T> void Vec<T>::push(T v) { grow(); }\n");
    ASSERT_NOT_NULL(r);
    const char *class_qn = NULL;
    for (int d = 0; d < r->defs.count; d++) {
        if (strcmp(r->defs.items[d].label, "Class") == 0 &&
            strcmp(r->defs.items[d].name, "Vec") == 0) {
            class_qn = r->defs.items[d].qualified_name;
        }
    }
    ASSERT_NOT_NULL(class_qn);
    const char *push_qn = NULL;
    int linked = 0;
    for (int d = 0; d < r->defs.count; d++) {
        const CBMDefinition *def = &r->defs.items[d];
        if (strcmp(def->label, "Method") == 0 && def->parent_class &&
            strcmp(def->parent_class, class_qn) == 0) {
            linked++;
            push_qn = strcmp(def->name, "push") == 0 ? def->qualified_name : push_qn;
        }
    }
    ASSERT_EQ(linked, 2);
    ASSERT_NOT_NULL(push_qn);
    int i = find_resolved(r, "push", "grow");
    ASSERT_GTE(i, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[i].caller_qn, push_qn);
    ASSERT_STR_EQ(r->resolved_calls.items[i].strategy, "lsp_implicit_this");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scoped_nested_type_resolves_its_own_class) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace m {\n"
                                   "class Table {\n"
                                   "public:\n"
                                   "    class ExecInput {\n"
                                   "    public:\n"
                                   "        int GetCount() const { return 1; }\n"
                                   "    };\n"
                                   "};\n"
                                   "class Scalar {\n"
                                   "public:\n"
                                   "    class ExecInput {\n"
                                   "    public:\n"
                                   "        int GetCount() const { return 2; }\n"
                                   "    };\n"
                                   "};\n"
                                   "}\n"
                                   "using namespace m;\n"
                                   "int count_scalar_rows(Scalar::ExecInput &input) { return input.GetCount(); }\n");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "count_scalar_rows", "Scalar.ExecInput.GetCount"), 0);
    ASSERT_EQ(find_resolved(r, "count_scalar_rows", "Table.ExecInput.GetCount"), -1);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_qualified_out_of_line_definitions_join_their_def_qn) {
    CBMFileResult *r = extract_cpp("\n"
                                   "int helper(int x) { return x; }\n"
                                   "namespace ns2 {\n"
                                   "template <typename T> class Box {\n"
                                   "public:\n"
                                   "    void put(T v);\n"
                                   "    void clear();\n"
                                   "};\n"
                                   "struct S { void m(); void n(); };\n"
                                   "void S::m() { n(); }\n"
                                   "}\n"
                                   "template <typename T> void ns2::Box<T>::clear() {}\n"
                                   "template <typename T> void ns2::Box<T>::put(T v) { clear(); }\n"
                                   "namespace ns { void g(); }\n"
                                   "void ns::g() { helper(1); }\n");
    ASSERT_NOT_NULL(r);
    const struct {
        const char *caller;
        const char *callee;
    } cases[] = {{"put", "clear"}, {"m", "n"}, {"g", "helper"}};
    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); c++) {
        const char *caller_qn = NULL;
        for (int d = 0; d < r->defs.count; d++) {
            const CBMDefinition *def = &r->defs.items[d];
            if (strcmp(def->name, cases[c].caller) == 0 &&
                (strcmp(def->label, "Method") == 0 || strcmp(def->label, "Function") == 0)) {
                caller_qn = def->qualified_name;
            }
        }
        ASSERT_NOT_NULL(caller_qn);
        int joined = 0;
        for (int i = 0; i < r->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[i];
            joined += rc->caller_qn && strcmp(rc->caller_qn, caller_qn) == 0 && rc->callee_qn &&
                      strstr(rc->callee_qn, cases[c].callee) != NULL;
        }
        ASSERT_GT(joined, 0);
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_alias) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "using MyFoo = Foo;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    MyFoo x;\n"
                                   "    x.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_typedef) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "typedef Foo MyFoo;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    MyFoo x;\n"
                                   "    x.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scope_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int method1() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "class Bar {\n"
                                   "public:\n"
                                   "    int method2() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    {\n"
                                   "        Foo x;\n"
                                   "        x.method1();\n"
                                   "    }\n"
                                   "    {\n"
                                   "        Bar x;\n"
                                   "        x.method2();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "method1"), 0);
    ASSERT_GTE(find_resolved(r, "test", "method2"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_static_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    virtual int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    int bar() override { return 1; }\n"
                                   "    int extra() { return 2; }\n"
                                   "};\n"
                                   "\n"
                                   "void test(Base* b) {\n"
                                   "    static_cast<Derived*>(b)->extra();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "extra"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_using_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace ns {\n"
                                   "    int foo() { return 42; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    using namespace ns;\n"
                                   "    foo();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "foo"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cmode) {
    CBMFileResult *r = extract_c("\n"
                                 "#include <stdlib.h>\n"
                                 "\n"
                                 "struct Point {\n"
                                 "    int x;\n"
                                 "    int y;\n"
                                 "};\n"
                                 "\n"
                                 "int compute(struct Point* p) {\n"
                                 "    return p->x + p->y;\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Point p;\n"
                                 "    p.x = 1;\n"
                                 "    p.y = 2;\n"
                                 "    compute(&p);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_direct_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int helper(int x) { return x + 1; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    helper(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_direct_callcpp) {
    CBMFileResult *r = extract_cpp("\n"
                                   "int helper(int x) { return x + 1; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    helper(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stdlib_call) {
    CBMFileResult *r = extract_c("\n"
                                 "#include <string.h>\n"
                                 "\n"
                                 "void test() {\n"
                                 "    char buf[100];\n"
                                 "    strlen(buf);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "strlen");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_multiple_calls_same_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void info(const char* msg) {}\n"
                                   "    void error(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "class Config {\n"
                                   "public:\n"
                                   "    const char* get(const char* key) { return \"\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void setup(Logger* log, Config* cfg) {\n"
                                   "    log->info(\"starting\");\n"
                                   "    cfg->get(\"port\");\n"
                                   "    log->error(\"failed\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "setup", "info"), 0);
    ASSERT_GTE(find_resolved(r, "setup", "get"), 0);
    ASSERT_GTE(find_resolved(r, "setup", "error"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_return_type_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class File {\n"
                                   "public:\n"
                                   "    int read() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "File* open(const char* path) { return nullptr; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    File* f = open(\"test.txt\");\n"
                                   "    f->read();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "read"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_method_chaining) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Builder {\n"
                                   "public:\n"
                                   "    Builder& setName(const char* name) { return *this; }\n"
                                   "    Builder& setValue(int val) { return *this; }\n"
                                   "    void build() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder b;\n"
                                   "    b.setName(\"foo\").setValue(42).build();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "setName"), 0);
    (void)find_resolved(r, "test", "build");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    int baseMethod() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    int derivedMethod() { return 1; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.derivedMethod();\n"
                                   "    d.baseMethod();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "derivedMethod"), 0);
    (void)find_resolved(r, "test", "baseMethod");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_operator_stream) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <iostream>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = 42;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_file) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_template_expression) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <vector>\n"
                                   "#include <string>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = 42;\n"
                                   "    double y = 3.14;\n"
                                   "    const char* s = \"hello\";\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_template_extra_call_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<class T>\n"
                                   "void invoke(T item) {\n"
                                   "    item.render();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    invoke(w, 1, 2);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_template_function_multi_param_nested_call) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "void right_aligned_text(int color, int width, const char* fmt, float value) {}\n"
        "\n"
        "template<typename T, typename R = float>\n"
        "R format_units(T value, const char*& unit) { return value; }\n"
        "\n"
        "void f() {\n"
        "    const char* unit = nullptr;\n"
        "    right_aligned_text(0, 0, \"%.1f\", format_units(1, unit));\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "f", "right_aligned_text"), 0);
    ASSERT_GTE(find_resolved(r, "f", "format_units"), 0);
    cbm_free_result(r);
    PASS();
}

/* Issue #220: C++ CALLS edges were attributed to the Module (file) node
 * instead of the enclosing Function/Method, breaking function-level
 * trace_path. The resolved call's caller_qn must be the enclosing function. */
TEST(clsp_calls_attributed_to_function_issue220) {
    CBMFileResult *r = extract_cpp("void helper() {}\n"
                                   "void doWork() {\n"
                                   "    helper();\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    int idx = find_resolved(r, "doWork", "helper");
    ASSERT_GTE(idx, 0);
    ASSERT_NOT_NULL(strstr(r->resolved_calls.items[idx].caller_qn, "doWork"));
    cbm_free_result(r);
    PASS();
}

/* Issue #355: indexing segfaulted while extracting a heavily-macro'd xxhash
 * C header (`dhw/xx_hash.h`). The reporter's exact file isn't available, so
 * this drives the vendored xxhash.h (~7.5k lines, same macro-dense family)
 * through C extraction as a proxy/regression guard. Runs under ASan. */
TEST(clsp_nocrash_issue355_xxhash_header) {
    FILE *fp = fopen("vendored/xxhash/xxhash.h", "rb");
    if (!fp) {
        FAIL("vendored/xxhash/xxhash.h not found (run from repo root)");
    }
    fseek(fp, 0, SEEK_END);
    long n = ftell(fp);
    fseek(fp, 0, SEEK_SET);
    if (n <= 0) {
        fclose(fp);
        FAIL("xxhash.h unreadable");
    }
    char *buf = (char *)malloc((size_t)n + 1);
    if (!buf) {
        fclose(fp);
        FAIL("oom");
    }
    size_t rd = fread(buf, 1, (size_t)n, fp);
    fclose(fp);
    buf[rd] = '\0';
    CBMFileResult *r =
        cbm_extract_file(buf, (int)rd, CBM_LANG_C, "test", "xxhash.h", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    free(buf);
    PASS();
}

/* Issue #312: indexing segfaulted in pass=definitions on a function template
 * with a defaulted type param AND an `auto` parameter, called with matching
 * arg count. The defaulted/unbound template param `U` flowed through type
 * substitution as NULL and was dereferenced during return-type handling. */
TEST(clsp_nocrash_issue312_default_template_auto_param) {
    CBMFileResult *r = extract_cpp("template<typename T, typename U = int>\n"
                                   "U f(auto, T t) {\n"
                                   "    return t;\n"
                                   "}\n"
                                   "\n"
                                   "int main() {\n"
                                   "    if (f(1, 2) != 2) return 1;\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_lambda) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void test() {\n"
                                   "    auto f = [](int x) -> int { return x + 1; };\n"
                                   "    f(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_nested_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace a {\n"
                                   "    namespace b {\n"
                                   "        namespace c {\n"
                                   "            void deep() {}\n"
                                   "        }\n"
                                   "    }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    a::b::c::deep();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_empty_source) {
    CBMFileResult *r = cbm_extract_file("", 0, CBM_LANG_CPP, "test", "main.cpp", 0, NULL, NULL);
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_complex_class) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    virtual ~Base() {}\n"
                                   "    virtual void process() = 0;\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "    int data_;\n"
                                   "public:\n"
                                   "    Derived(int d) : data_(d) {}\n"
                                   "    void process() override {\n"
                                   "        data_++;\n"
                                   "    }\n"
                                   "    int getData() const { return data_; }\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "    T* items_;\n"
                                   "    int count_;\n"
                                   "public:\n"
                                   "    Container() : items_(nullptr), count_(0) {}\n"
                                   "    void add(const T& item) { count_++; }\n"
                                   "    int size() const { return count_; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d(42);\n"
                                   "    d.process();\n"
                                   "    d.getData();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_operator_subscript) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vec {\n"
                                   "public:\n"
                                   "    int& operator[](int idx) { static int x; return x; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec v;\n"
                                   "    v[0];\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator[]"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_operator_binary) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vec3 {\n"
                                   "public:\n"
                                   "    Vec3 operator+(const Vec3& other) { return Vec3(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec3 a;\n"
                                   "    Vec3 b;\n"
                                   "    a + b;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator+"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_operator_unary) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Iter {\n"
                                   "public:\n"
                                   "    int operator*() { return 0; }\n"
                                   "    Iter& operator++() { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Iter it;\n"
                                   "    *it;\n"
                                   "    ++it;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator*"), 0);
    ASSERT_GTE(find_resolved(r, "test", "operator++"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_functor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Predicate {\n"
                                   "public:\n"
                                   "    bool operator()(int x) { return x > 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Predicate pred;\n"
                                   "    pred(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator()"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_copy_constructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    Foo() {}\n"
                                   "    Foo(const Foo& other) {}\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo a;\n"
                                   "    Foo b = a;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Foo");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_delete_destructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    ~Widget() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget* w = new Widget();\n"
                                   "    delete w;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_range_for) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo arr[3];\n"
                                   "    for (auto& x : arr) {\n"
                                   "        x.bar();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_parent_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace outer {\n"
                                   "    int helper() { return 42; }\n"
                                   "\n"
                                   "    namespace inner {\n"
                                   "        void test() {\n"
                                   "            helper();\n"
                                   "        }\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "helper");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_conversion_operator_bool) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Guard {\n"
                                   "public:\n"
                                   "    operator bool() { return true; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Guard g;\n"
                                   "    if (g) {\n"
                                   "        // implicit operator bool call\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "operator bool");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_namespace_alias) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace very_long_name {\n"
                                   "    int foo() { return 42; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    namespace vln = very_long_name;\n"
                                   "    vln::foo();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_in_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace ns {\n"
                                   "    template<typename T>\n"
                                   "    class Wrapper {\n"
                                   "    public:\n"
                                   "        T get() { return T(); }\n"
                                   "    };\n"
                                   "\n"
                                   "    template<typename T>\n"
                                   "    void process(T val) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = 42;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_using_enum) {
    CBMFileResult *r = extract_cpp("\n"
                                   "enum class Color { Red, Green, Blue };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Color c = Color::Red;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_multiple_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class A {\n"
                                   "public:\n"
                                   "    void methodA() {}\n"
                                   "};\n"
                                   "\n"
                                   "class B {\n"
                                   "public:\n"
                                   "    void methodB() {}\n"
                                   "};\n"
                                   "\n"
                                   "class C : public A, public B {\n"
                                   "public:\n"
                                   "    void methodC() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    C c;\n"
                                   "    c.methodC();\n"
                                   "    c.methodA();\n"
                                   "    c.methodB();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_pointer_arithmetic) {
    CBMFileResult *r = extract_c("\n"
                                 "void test() {\n"
                                 "    int arr[10];\n"
                                 "    int* p = arr;\n"
                                 "    *(p + 3) = 42;\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_function_pointer) {
    CBMFileResult *r = extract_c("\n"
                                 "int target_func(int x) { return x + 1; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int (*fp)(int) = &target_func;\n"
                                 "    fp(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "target_func"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_function_pointer_decay) {
    CBMFileResult *r = extract_c("\n"
                                 "int target_func(int x) { return x + 1; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int (*fp)(int) = target_func;\n"
                                 "    fp(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "target_func"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_overload_by_arg_count) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int bar() { return 0; }\n"
                                   "    int bar(int x) { return x; }\n"
                                   "    int bar(int x, int y) { return x + y; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo f;\n"
                                   "    f.bar();\n"
                                   "    f.bar(1);\n"
                                   "    f.bar(1, 2);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_default_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class DefaultType {\n"
                                   "public:\n"
                                   "    int method() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "template<class T = DefaultType>\n"
                                   "void process() {\n"
                                   "    T obj;\n"
                                   "    obj.method();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "process", "method");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_spaceship_operator) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Vec3 {\n"
                    "public:\n"
                    "    int x, y, z;\n"
                    "    bool operator==(const Vec3& other) { return x == other.x; }\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Vec3 a;\n"
                    "    Vec3 b;\n"
                    "    a == b;\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator=="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_concept) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    void push(T val) {}\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container<int> c;\n"
                                   "    c.push(42);\n"
                                   "    c.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dependent_member_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<class T = Widget>\n"
                                   "void draw(T& obj) {\n"
                                   "    obj.render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "draw", "render");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_try_catch) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Exception {\n"
                                   "public:\n"
                                   "    const char* what() { return \"error\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        throw Exception();\n"
                                   "    } catch (Exception& e) {\n"
                                   "        e.what();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_macro_wrapped_call) {
    CBMFileResult *r = extract_c("\n"
                                 "#define CALL(f) f()\n"
                                 "void foo(void);\n"
                                 "void test(void) { CALL(foo); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

/* #946: `Cls::__API_HOOK(Name)(params)` — the C LSP walked the macro-wrapped
 * declarator to the macro, so every hook's caller QN was Cls.__API_HOOK (no such
 * definition exists once the def walk names the hook), and it bound the MACRO's
 * argument list as the function's parameters, so `pOther` was untyped and the
 * member call through it went unresolved. */
TEST(clsp_macro_wrapped_declarator_caller_qn_issue946) {
    CBMFileResult *r = extract_cpp("void helper();\n"
                                   "class CBaseEntity {\n"
                                   "public:\n"
                                   "    void Touch();\n"
                                   "};\n"
                                   "class CBasePlayer {\n"
                                   "public:\n"
                                   "    void ReloadWeapons(int slot);\n"
                                   "    void Spawn();\n"
                                   "    void Use(CBaseEntity *pOther);\n"
                                   "};\n"
                                   "void CBasePlayer::__API_HOOK(ReloadWeapons)(int slot) {\n"
                                   "    helper();\n"
                                   "}\n"
                                   "void CBasePlayer::__API_HOOK(Spawn)() {\n"
                                   "    ReloadWeapons(0);\n"
                                   "}\n"
                                   "void CBasePlayer::__API_HOOK(Use)(CBaseEntity *pOther) {\n"
                                   "    pOther->Touch();\n"
                                   "}\n"
                                   "void helper() {}\n");
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(count_resolved(r, "__API_HOOK", ""), 0);
    ASSERT_GTE(find_resolved(r, "CBasePlayer.ReloadWeapons", "helper"), 0);
    ASSERT_GTE(find_resolved(r, "CBasePlayer.Spawn", "CBasePlayer.ReloadWeapons"), 0);
    ASSERT_GTE(find_resolved(r, "CBasePlayer.Use", "CBaseEntity.Touch"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_macro_with_args) {
    CBMFileResult *r = extract_c("\n"
                                 "int printf(const char* fmt, ...);\n"
                                 "#define LOG(msg) printf(msg)\n"
                                 "void test(void) { LOG(\"hi\"); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_recursive_macro) {
    CBMFileResult *r = extract_c("\n"
                                 "void target(int x);\n"
                                 "#define B(x) target(x)\n"
                                 "#define A(x) B(x)\n"
                                 "void test(void) { A(1); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_conditional_macro) {
    CBMFileResult *r = extract_c("\n"
                                 "void new_func(void);\n"
                                 "void old_func(void);\n"
                                 "#define USE_NEW 1\n"
                                 "#ifdef USE_NEW\n"
                                 "void test(void) { new_func(); }\n"
                                 "#else\n"
                                 "void test(void) { old_func(); }\n"
                                 "#endif\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_token_paste) {
    CBMFileResult *r = extract_c("\n"
                                 "void order_handler(void);\n"
                                 "#define HANDLER(name) name##_handler()\n"
                                 "void test(void) { HANDLER(order); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_no_macro_no_overhead) {
    CBMFileResult *r = extract_c("\n"
                                 "void foo(void);\n"
                                 "void bar(void);\n"
                                 "void test(void) { foo(); bar(); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_variadic_macro) {
    CBMFileResult *r = extract_c("\n"
                                 "int fprintf(void* stream, const char* fmt, ...);\n"
                                 "#define DBG(fmt, ...) fprintf(0, fmt, __VA_ARGS__)\n"
                                 "void test(void) { DBG(\"x=%d\", 42); }\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cppmacro_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void log(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "Logger* getLogger();\n"
                                   "#define LOG(msg) getLogger()->log(msg)\n"
                                   "\n"
                                   "void test() {\n"
                                   "    LOG(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_struct_field_extraction) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point {\n"
                                 "    int x;\n"
                                 "    int y;\n"
                                 "    float z;\n"
                                 "};\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_struct_field_defs_tolspdefs) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Config {\n"
                                 "    int timeout;\n"
                                 "    char* name;\n"
                                 "    void (*callback)(int);\n"
                                 "};\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_make_shared_template_arg) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <memory>\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void resize(int w, int h) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto ptr = std::make_shared<Widget>();\n"
                                   "    ptr->resize(10, 20);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "resize"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_make_unique_template_arg) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <memory>\n"
                                   "\n"
                                   "class Engine {\n"
                                   "public:\n"
                                   "    void start() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto e = std::make_unique<Engine>();\n"
                                   "    e->start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_class_method_return_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Box {\n"
                                   "public:\n"
                                   "    T get() { return val; }\n"
                                   "    void set(T v) { val = v; }\n"
                                   "private:\n"
                                   "    T val;\n"
                                   "};\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Box<Widget> b;\n"
                                   "    b.get().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_trailing_return_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    void bar() {}\n"
                                   "};\n"
                                   "\n"
                                   "auto createFoo() -> Foo* {\n"
                                   "    return new Foo();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto f = createFoo();\n"
                                   "    f->bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_trailing_return_type_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Builder {\n"
                                   "public:\n"
                                   "    auto self() -> Builder& { return *this; }\n"
                                   "    void build() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder b;\n"
                                   "    b.self().build();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "build"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cppclass_field_extraction) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    int width;\n"
                                   "    int height;\n"
                                   "    void resize(int w, int h) {}\n"
                                   "private:\n"
                                   "    float scale;\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_variant) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <variant>\n"
                                   "#include <string>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::variant<int, std::string> v;\n"
                                   "    v.index();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "index"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_deque) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <deque>\n"
                                   "\n"
                                   "class Task {\n"
                                   "public:\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::deque<Task> q;\n"
                                   "    q.push_back(Task());\n"
                                   "    q.front().run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    ASSERT_GTE(find_resolved(r, "test", "front"), 0);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_filesystem) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <filesystem>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::filesystem::path p(\"/tmp/test\");\n"
                                   "    p.filename();\n"
                                   "    std::filesystem::exists(p);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "filename"), 0);
    ASSERT_GTE(find_resolved(r, "test", "exists"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_accumulate) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <vector>\n"
                                   "#include <numeric>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    std::accumulate(v.begin(), v.end(), 0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "accumulate"), 0);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "end"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_string_stream) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <sstream>\n"
                                   "#include <string>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::stringstream ss;\n"
                                   "    ss.str();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "str"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_abseil_status_or) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace absl {\n"
                                   "    class Status {\n"
                                   "    public:\n"
                                   "        bool ok() { return true; }\n"
                                   "        int code() { return 0; }\n"
                                   "    };\n"
                                   "    template<typename T> class StatusOr {\n"
                                   "    public:\n"
                                   "        bool ok() { return true; }\n"
                                   "        T value() { return T(); }\n"
                                   "        Status status() { return Status(); }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    absl::StatusOr<Widget> result;\n"
                                   "    if (result.ok()) {\n"
                                   "        result.value().draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "ok"), 0);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_spdlog_logger) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace spdlog {\n"
                                   "    class logger {\n"
                                   "    public:\n"
                                   "        void info(const char* msg) {}\n"
                                   "        void warn(const char* msg) {}\n"
                                   "        void error(const char* msg) {}\n"
                                   "    };\n"
                                   "    void info(const char* msg) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    spdlog::logger log;\n"
                                   "    log.info(\"hello\");\n"
                                   "    log.warn(\"caution\");\n"
                                   "    spdlog::info(\"global\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "info"), 0);
    ASSERT_GTE(find_resolved(r, "test", "warn"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_qtqstring) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class QString {\n"
                                   "public:\n"
                                   "    int length() { return 0; }\n"
                                   "    bool isEmpty() { return true; }\n"
                                   "    QString trimmed() { return *this; }\n"
                                   "    const char* toUtf8() { return \"\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    QString s;\n"
                                   "    s.trimmed().length();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "trimmed"), 0);
    ASSERT_GTE(find_resolved(r, "test", "length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_adl_swap) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace mylib {\n"
                                   "    class Widget {\n"
                                   "    public:\n"
                                   "        void draw() {}\n"
                                   "    };\n"
                                   "    void swap(Widget& a, Widget& b) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    mylib::Widget a, b;\n"
                                   "    swap(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "swap"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_adl_operator_free_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace geo {\n"
                                   "    class Point {\n"
                                   "    public:\n"
                                   "        int x, y;\n"
                                   "    };\n"
                                   "    double distance(Point& a, Point& b) { return 0.0; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    geo::Point p1, p2;\n"
                                   "    distance(p1, p2);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_adl_std_sort) {
    CBMFileResult *r = extract_cpp("\n"
                                   "#include <vector>\n"
                                   "#include <algorithm>\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    sort(v.begin(), v.end());\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_adl_no_false_positive) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    int x;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo f;\n"
                                   "    unknown_func(f);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_overload_by_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {};\n"
                                   "class Gadget {};\n"
                                   "\n"
                                   "class Foo {\n"
                                   "public:\n"
                                   "    void process(Widget* w) {}\n"
                                   "    void process(Gadget* g) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo f;\n"
                                   "    Widget w;\n"
                                   "    f.process(&w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_overload_by_type_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Renderer {\n"
                                   "public:\n"
                                   "    void draw(int x) {}\n"
                                   "    void draw(double x) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Renderer r;\n"
                                   "    r.draw(42);\n"
                                   "    r.draw(3.14);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_lambda_trailing_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto fn = [](int x) -> Widget { Widget w; return w; };\n"
                                   "    fn(1).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_lambda_body_inference) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void activate() {}\n"
                                   "};\n"
                                   "\n"
                                   "Widget global_widget;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto fn = []() { return global_widget; };\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_inline_namespace_libc) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "namespace __1 {\n"
                                   "class string {\n"
                                   "public:\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::__1::string s;\n"
                                   "    s.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_inline_namespace_gcc) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "namespace __cxx11 {\n"
                                   "class basic_string {\n"
                                   "public:\n"
                                   "    int length() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::__cxx11::basic_string s;\n"
                                   "    s.length();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_implicit_string_conversion) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "class string {\n"
                                   "public:\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void log(std::string msg) {}\n"
                                   "    void log(int code) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Logger l;\n"
                                   "    l.log(\"hello\");\n"
                                   "    l.log(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_numeric_promotion) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Math {\n"
                                   "public:\n"
                                   "    double compute(double x) { return x; }\n"
                                   "    int compute(int x) { return x; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Math m;\n"
                                   "    m.compute(42);\n"
                                   "    m.compute(3.14);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_virtual_override) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    virtual void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    /* Go test: t.Logf only (not t.Errorf) — strategy check is informational */
    cbm_free_result(r);
    PASS();
}

TEST(clsp_base_pointer_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    virtual void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "render"), 0);
    /* Go test: t.Logf only (not t.Errorf) — strategy check is informational */
    cbm_free_result(r);
    PASS();
}

TEST(clsp_crtp_basic) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<class T>\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    T& self() { return static_cast<T&>(*this); }\n"
                                   "    void base_method() {\n"
                                   "        self().impl();\n"
                                   "    }\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base<Derived> {\n"
                                   "public:\n"
                                   "    void impl() {}\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "base_method", "impl");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_crtp_multi_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<class T, class Policy>\n"
                                   "class CRTPBase {\n"
                                   "public:\n"
                                   "    void apply() {\n"
                                   "        static_cast<T*>(this)->do_work();\n"
                                   "    }\n"
                                   "};\n"
                                   "\n"
                                   "class MyClass : public CRTPBase<MyClass, int> {\n"
                                   "public:\n"
                                   "    void do_work() {}\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "apply", "do_work");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_range_for_map) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class K, class V>\n"
                                   "class map {\n"
                                   "public:\n"
                                   "    K* begin() { return nullptr; }\n"
                                   "};\n"
                                   "\n"
                                   "template<class A, class B>\n"
                                   "class pair {\n"
                                   "public:\n"
                                   "    A first;\n"
                                   "    B second;\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::map<int, Widget> m;\n"
                                   "    for (auto& p : m) {\n"
                                   "        p.second.draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_range_for_custom_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void activate() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Iterator {\n"
                                   "public:\n"
                                   "    Widget operator*() { Widget w; return w; }\n"
                                   "};\n"
                                   "\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Iterator begin() { Iterator it; return it; }\n"
                                   "    Iterator end() { Iterator it; return it; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    for (auto& w : c) {\n"
                                   "        w.activate();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "activate");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_free_function_identity) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<class T>\n"
                                   "T identity(T x) { return x; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    identity(w).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_make_pair_like) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<class A, class B>\n"
                    "class pair {\n"
                    "public:\n"
                    "    A first;\n"
                    "    B second;\n"
                    "};\n"
                    "}\n"
                    "\n"
                    "class Widget {\n"
                    "public:\n"
                    "    void activate() {}\n"
                    "};\n"
                    "\n"
                    "template<class T, class U>\n"
                    "std::pair<T, U> make_my_pair(T a, U b) { std::pair<T,U> p; return p; }\n"
                    "\n"
                    "void test() {\n"
                    "    Widget w;\n"
                    "    auto p = make_my_pair(42, w);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_structured_binding_pair) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class A, class B>\n"
                                   "class pair {\n"
                                   "public:\n"
                                   "    A first;\n"
                                   "    B second;\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::pair<int, Widget> p;\n"
                                   "    auto [x, w] = p;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_structured_binding_struct) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Engine {\n"
                                   "public:\n"
                                   "    void start() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Car {\n"
                                   "    int year;\n"
                                   "    Engine engine;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Car c;\n"
                                   "    auto [y, eng] = c;\n"
                                   "    eng.start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "start");
    cbm_free_result(r);
    PASS();
}

/* #1743: a structured binding with more names than the struct has fields
 * (ill-formed C++, but common in compiler test suites such as LLVM's
 * dcl.decomp tests) indexed field_types[] past its NULL terminator. The read
 * landed in the next arena object and bound a garbage pointer (0x9) as the
 * type, which decltype() then dereferenced: a deterministic SIGSEGV at
 * address 9 in c_resolve_name_to_type. Extra names must bind as unknown. */
TEST(clsp_structured_binding_more_names_than_fields) {
    CBMFileResult *r = extract_cpp("struct A { int x, y; };\n"
                                   "const auto &[acr0, acr1, acr2] = A();\n"
                                   "using ConstFloatRef = decltype(acr2);\n"
                                   "void test() {\n"
                                   "    auto [b0, b1, b2, b3] = A();\n"
                                   "    using T = decltype(b3);\n"
                                   "    for (auto [c0, c1, c2, c3] : (A *)0) {\n"
                                   "        using U = decltype(c3);\n"
                                   "    }\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_ternary_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "Widget global_w;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget* p = &global_w;\n"
                                   "    auto& w = true ? *p : global_w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_chained_method_calls) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Builder {\n"
                                   "public:\n"
                                   "    Builder& setWidth(int w) { return *this; }\n"
                                   "    Builder& setHeight(int h) { return *this; }\n"
                                   "    Widget build() { Widget w; return w; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder b;\n"
                                   "    b.setWidth(10).setHeight(20).build().render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "render"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_vector_push_back) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class vector {\n"
                                   "public:\n"
                                   "    void push_back(T x) {}\n"
                                   "    T& operator[](int i) { return *(T*)0; }\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    widgets.push_back(Widget());\n"
                                   "    widgets[0].draw();\n"
                                   "    widgets.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_iterator_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class unique_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "    T& operator*() { return *(T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::unique_ptr<Widget> p;\n"
                                   "    p->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_enum_class_usage) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void log(int level) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Logger l;\n"
                                   "    l.log(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_multiple_return_paths) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "Widget make_widget() { Widget w; return w; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = make_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nested_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class vector {\n"
                                   "public:\n"
                                   "    T& operator[](int i) { return *(T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<std::vector<Widget>> grid;\n"
                                   "    grid[0][0].draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_const_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void process(const Widget& w) {\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "process", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_std_function_callback) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class function {};\n"
                                   "\n"
                                   "template<class R, class... Args>\n"
                                   "class function<R(Args...)> {\n"
                                   "public:\n"
                                   "    R operator()(Args... args) { return R(); }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::function<Widget()> factory;\n"
                                   "    factory().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_optional_value_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class optional {\n"
                                   "public:\n"
                                   "    T& value() { return *(T*)0; }\n"
                                   "    T& operator*() { return *(T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::optional<Widget> opt;\n"
                                   "    opt.value().draw();\n"
                                   "    (*opt).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_typedef_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "using WidgetRef = Widget&;\n"
                                   "typedef Widget* WidgetPtr;\n"
                                   "\n"
                                   "void test(WidgetPtr p) {\n"
                                   "    p->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_if_init_statement) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "    bool valid() { return true; }\n"
                                   "};\n"
                                   "\n"
                                   "Widget make() { Widget w; return w; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    if (auto w = make(); w.valid()) {\n"
                                   "        w.draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "valid"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dependent_type_member) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "class vector {\n"
                                   "public:\n"
                                   "    T& operator[](int i) { return *(T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<class Container>\n"
                                   "void process(Container& c) {\n"
                                   "    c[0].draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "process", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_auto_return_function) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "auto make_widget() {\n"
                                   "    Widget w;\n"
                                   "    return w;\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = make_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_move_semantics) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "namespace std {\n"
                                   "template<class T>\n"
                                   "T&& move(T& x) { return (T&&)x; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    auto w2 = std::move(w);\n"
                                   "    w2.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_multi_level_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class A {\n"
                                   "public:\n"
                                   "    void base_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "class B : public A {\n"
                                   "public:\n"
                                   "    void mid_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "class C : public B {\n"
                                   "public:\n"
                                   "    void leaf_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    C c;\n"
                                   "    c.base_op();\n"
                                   "    c.mid_op();\n"
                                   "    c.leaf_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "leaf_op"), 0);
    (void)find_resolved(r, "test", "base_op");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_range_for_structured_binding) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class K, class V>\n"
                                   "class map {\n"
                                   "public:\n"
                                   "    void* begin() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "template<class A, class B>\n"
                                   "class pair {\n"
                                   "public:\n"
                                   "    A first;\n"
                                   "    B second;\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::map<int, Widget> m;\n"
                                   "    for (auto& [key, widget] : m) {\n"
                                   "        widget.draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_file_include) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void render(Widget& w) {\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "render", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_function_returning_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Widget& front() { return *(Widget*)0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    c.front().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_method_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T> class vector {};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> v;\n"
                                   "    v.front().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    {
        int idx = find_resolved(r, "test", "draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_algorithm_with_lambda) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<class It, class Fn>\n"
                    "void for_each(It first, It last, Fn f) {}\n"
                    "\n"
                    "template<class T>\n"
                    "class vector {\n"
                    "public:\n"
                    "    T* begin() { return (T*)0; }\n"
                    "    T* end() { return (T*)0; }\n"
                    "};\n"
                    "}\n"
                    "\n"
                    "class Widget {\n"
                    "public:\n"
                    "    void draw() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    std::vector<Widget> widgets;\n"
                    "    std::for_each(widgets.begin(), widgets.end(), [](Widget& w) {\n"
                    "        w.draw();\n"
                    "    });\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_static_cast_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    void base_method() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    void derived_method() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Base* b = nullptr;\n"
                                   "    static_cast<Derived*>(b)->derived_method();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "derived_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_smart_pointer_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T> class unique_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "    T& operator*() { return *(T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::unique_ptr<Widget> p;\n"
                                   "    p->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_static_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    static Widget create() { return Widget(); }\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w = Widget::create();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_subscript_draw) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<class T> class vector {\n"
                                   "public:\n"
                                   "    T& operator[](int i) { return *(T*)0; }\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> v;\n"
                                   "    v[0].draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_auto_from_method_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Product {\n"
                                   "public:\n"
                                   "    void use() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Factory {\n"
                                   "public:\n"
                                   "    Product create() { return Product(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Factory f;\n"
                                   "    auto p = f.create();\n"
                                   "    p.use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nested_class_return_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Factory {\n"
                                   "public:\n"
                                   "    class Product {\n"
                                   "    public:\n"
                                   "        void use() {}\n"
                                   "    };\n"
                                   "    Product create() { return Product(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Factory f;\n"
                                   "    auto p = f.create();\n"
                                   "    p.use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_make_shared_chain) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<class T> class shared_ptr {\n"
                    "public:\n"
                    "    T* operator->() { return (T*)0; }\n"
                    "};\n"
                    "template<class T> shared_ptr<T> make_shared() { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Widget {\n"
                    "public:\n"
                    "    void draw() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    auto p = std::make_shared<Widget>();\n"
                    "    p->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_shared"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dependent_member_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<class T>\n"
                                   "void process(T item) {\n"
                                   "    item.draw();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    process(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_default_args) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Logger {\n"
                    "public:\n"
                    "    void log(const char* msg, int level = 0) {}\n"
                    "    void log(const char* msg, int level, int flags) {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Logger lg;\n"
                    "    lg.log(\"hello\");        // 1 arg → matches log(msg, level=0)\n"
                    "    lg.log(\"hello\", 2);     // 2 args → matches log(msg, level)\n"
                    "    lg.log(\"hello\", 2, 3);  // 3 args → matches log(msg, level, flags)\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_std_forward) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void wrapper(T&& arg) {\n"
                                   "    arg.draw();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    wrapper(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "wrapper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_generic_lambda) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Gadget {\n"
                                   "public:\n"
                                   "    int compute() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto fn = [](auto& x) { return x.compute(); };\n"
                                   "    Gadget g;\n"
                                   "    fn(g);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_decltype_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Sensor {\n"
                                   "public:\n"
                                   "    int read() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "auto make_sensor() -> decltype(Sensor()) { return Sensor(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto s = make_sensor();\n"
                                   "    s.read();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_sensor"), 0);
    (void)find_resolved(r, "test", "Sensor.read");
    {
        int idx = find_resolved(r, "test", "Sensor.read");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_std_move) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Resource {\n"
                                   "public:\n"
                                   "    void release() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Resource r;\n"
                                   "    Resource moved = static_cast<Resource&&>(r);\n"
                                   "    moved.release();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_struct_callback) {
    CBMFileResult *r = extract_c("\n"
                                 "struct EventHandler {\n"
                                 "    int (*on_click)(int x, int y);\n"
                                 "};\n"
                                 "\n"
                                 "int handle_click(int x, int y) { return x + y; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct EventHandler h;\n"
                                 "    h.on_click = handle_click;\n"
                                 "    h.on_click(10, 20);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "on_click");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_typedef_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef struct {\n"
                                 "    int x;\n"
                                 "    int y;\n"
                                 "} Point;\n"
                                 "\n"
                                 "int point_length(Point* p);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    Point p;\n"
                                 "    point_length(&p);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "point_length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_nested_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int value; };\n"
                                 "struct Outer { struct Inner inner; };\n"
                                 "\n"
                                 "int get_inner_value(struct Inner* i);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o;\n"
                                 "    get_inner_value(&o.inner);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_inner_value"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_array_decay) {
    CBMFileResult *r = extract_c("\n"
                                 "int strlen(const char* s);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    char buf[256];\n"
                                 "    strlen(buf);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "strlen");
    {
        int idx = find_resolved(r, "test", "strlen");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_compound_literal) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "int distance(struct Point* p);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    distance(&(struct Point){10, 20});\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_chained_func_calls) {
    CBMFileResult *r = extract_c("\n"
                                 "char* strdup(const char* s);\n"
                                 "int strlen(const char* s);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int len = strlen(strdup(\"hello\"));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "strdup"), 0);
    ASSERT_GTE(find_resolved(r, "test", "strlen"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_enum_param) {
    CBMFileResult *r = extract_c("\n"
                                 "enum Color { RED, GREEN, BLUE };\n"
                                 "\n"
                                 "void set_color(enum Color c);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    set_color(RED);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_color"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_c_global_var_func_call) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Logger { int level; };\n"
                                 "struct Logger* get_logger();\n"
                                 "void log_msg(struct Logger* l, const char* msg);\n"
                                 "\n"
                                 "struct Logger* g_logger;\n"
                                 "\n"
                                 "void test() {\n"
                                 "    g_logger = get_logger();\n"
                                 "    log_msg(g_logger, \"hello\");\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_logger"), 0);
    ASSERT_GTE(find_resolved(r, "test", "log_msg"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_dynamic_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base { public: virtual void draw() {} };\n"
                                   "class Circle : public Base { public: void radius() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Base* b = new Circle();\n"
                                   "    Circle* c = dynamic_cast<Circle*>(b);\n"
                                   "    c->radius();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Circle.radius");
    {
        int idx = find_resolved(r, "test", "Circle.radius");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_reinterpret_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Data { public: void process() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    void* raw = 0;\n"
                                   "    Data* d = reinterpret_cast<Data*>(raw);\n"
                                   "    d->process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Data.process");
    {
        int idx = find_resolved(r, "test", "Data.process");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_const_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config { public: void reload() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    const Config* cc = 0;\n"
                                   "    Config* c = const_cast<Config*>(cc);\n"
                                   "    c->reload();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Config.reload");
    {
        int idx = find_resolved(r, "test", "Config.reload");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_const_method_overload) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    int& get(int i) { return data[i]; }\n"
                                   "    const int& get(int i) const { return data[i]; }\n"
                                   "    int data[10];\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    c.get(0);\n"
                                   "    const Container cc;\n"
                                   "    cc.get(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "Container.get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_using_base_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    using Base::process;\n"
                                   "    void extra() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.process();\n"
                                   "    d.extra();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "extra"), 0);
    (void)find_resolved(r, "test", "process");
    {
        int idx = find_resolved(r, "test", "process");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_pair_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename K, typename V>\n"
                                   "    struct pair {\n"
                                   "        K first;\n"
                                   "        V second;\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Foo { public: void bar() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::pair<int, Foo> p;\n"
                                   "    p.second.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Foo.bar");
    {
        int idx = find_resolved(r, "test", "Foo.bar");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_builder_pattern) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class QueryBuilder {\n"
                    "public:\n"
                    "    QueryBuilder& select(const char* col) { return *this; }\n"
                    "    QueryBuilder& from(const char* table) { return *this; }\n"
                    "    QueryBuilder& where(const char* cond) { return *this; }\n"
                    "    void execute() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    QueryBuilder qb;\n"
                    "    qb.select(\"name\").from(\"users\").where(\"id=1\").execute();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "execute");
    {
        int idx = find_resolved(r, "test", "execute");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_exception_catch_var) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class MyError {\n"
                                   "public:\n"
                                   "    const char* what() { return \"error\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void risky();\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        risky();\n"
                                   "    } catch (MyError& e) {\n"
                                   "        e.what();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "MyError.what");
    {
        int idx = find_resolved(r, "test", "MyError.what");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_for_loop_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> class vector {\n"
                                   "    public:\n"
                                   "        class iterator {\n"
                                   "        public:\n"
                                   "            T& operator*();\n"
                                   "            iterator& operator++();\n"
                                   "            bool operator!=(const iterator& other);\n"
                                   "        };\n"
                                   "        iterator begin();\n"
                                   "        iterator end();\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    for (std::vector<Widget>::iterator it = widgets.begin(); "
                                   "it != widgets.end(); ++it) {\n"
                                   "        (*it).draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_nested_class_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Outer {\n"
                                   "public:\n"
                                   "    class Inner {\n"
                                   "    public:\n"
                                   "        void do_work() {}\n"
                                   "    };\n"
                                   "    Inner get_inner() { return Inner(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Outer o;\n"
                                   "    Outer::Inner i = o.get_inner();\n"
                                   "    i.do_work();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Inner.do_work");
    {
        int idx = find_resolved(r, "test", "Inner.do_work");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_static_member_var) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config {\n"
                                   "public:\n"
                                   "    static Config& instance() { static Config c; return c; }\n"
                                   "    void load() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Config::instance().load();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Config.load");
    {
        int idx = find_resolved(r, "test", "Config.load");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_std_array_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T, int N>\n"
                                   "    class array {\n"
                                   "    public:\n"
                                   "        T& operator[](int i);\n"
                                   "        T& at(int i);\n"
                                   "        int size() const;\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Sensor { public: int read() { return 0; } };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::array<Sensor, 4> sensors;\n"
                                   "    sensors[0].read();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Sensor.read");
    {
        int idx = find_resolved(r, "test", "Sensor.read");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_unordered_map_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename K, typename V>\n"
                                   "    class unordered_map {\n"
                                   "    public:\n"
                                   "        V& operator[](const K& key);\n"
                                   "        V& at(const K& key);\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Handler { public: void handle() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::unordered_map<int, Handler> handlers;\n"
                                   "    handlers[42].handle();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Handler.handle");
    {
        int idx = find_resolved(r, "test", "Handler.handle");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_lambda_capture) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void log(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Logger logger;\n"
                                   "    auto fn = [&logger]() { logger.log(\"hello\"); };\n"
                                   "    fn();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Logger.log");
    {
        int idx = find_resolved(r, "test", "Logger.log");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_tuple_get) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args>\n"
                                   "    class tuple {};\n"
                                   "    template<int N, typename T>\n"
                                   "    auto get(T& t) -> int&;\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::tuple<int, double, int> tup;\n"
                                   "    std::get<0>(tup);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "get");
    {
        int idx = find_resolved(r, "test", "get");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_initializer_list) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "Widget make_widget() { return Widget(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w{};\n"
                                   "    w.draw();\n"
                                   "    Widget w2 = Widget{};\n"
                                   "    w2.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_probe_cpp_conditional_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class FileReader { public: void read() {} };\n"
                                   "class NetReader { public: void read() {} };\n"
                                   "\n"
                                   "class FileReader* make_file_reader();\n"
                                   "\n"
                                   "void test() {\n"
                                   "    FileReader* r = make_file_reader();\n"
                                   "    if (r) {\n"
                                   "        r->read();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "FileReader.read");
    {
        int idx = find_resolved(r, "test", "FileReader.read");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_multiple_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class A { public: void method_a() {} };\n"
                                   "class B : public A { public: void method_b() {} };\n"
                                   "class C : public A { public: void method_c() {} };\n"
                                   "class D : public B, public C { public: void method_d() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    D d;\n"
                                   "    d.method_b();\n"
                                   "    d.method_d();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "method_b"), 0);
    ASSERT_GTE(find_resolved(r, "test", "method_d"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_union_member_access) {
    CBMFileResult *r = extract_c("\n"
                                 "union Data {\n"
                                 "    int i;\n"
                                 "    float f;\n"
                                 "};\n"
                                 "\n"
                                 "int process_int(int val);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    union Data d;\n"
                                 "    d.i = 42;\n"
                                 "    process_int(d.i);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process_int"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_void_pointer_cast) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Widget { int x; };\n"
                                 "void widget_draw(struct Widget* w);\n"
                                 "\n"
                                 "void test(void* raw) {\n"
                                 "    struct Widget* w = (struct Widget*)raw;\n"
                                 "    widget_draw(w);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "widget_draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_double_pointer) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Node { int val; };\n"
                                 "void node_init(struct Node** out);\n"
                                 "void node_process(struct Node* n);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Node* n;\n"
                                 "    node_init(&n);\n"
                                 "    node_process(n);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "node_init"), 0);
    ASSERT_GTE(find_resolved(r, "test", "node_process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_static_local_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int compute(int x);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    static int cached = 0;\n"
                                 "    cached = compute(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_array_of_struct_loop) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Sensor { int id; };\n"
                                 "int read_sensor(struct Sensor* s);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Sensor sensors[10];\n"
                                 "    for (int i = 0; i < 10; i++) {\n"
                                 "        read_sensor(&sensors[i]);\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "read_sensor"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_typedef) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef int (*Comparator)(const void*, const void*);\n"
                                 "\n"
                                 "int compare_ints(const void* a, const void* b);\n"
                                 "void qsort(void* base, int n, int size, Comparator cmp);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    qsort(0, 10, 4, compare_ints);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "qsort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_nested_func_calls) {
    CBMFileResult *r = extract_c("\n"
                                 "int abs(int x);\n"
                                 "int max(int a, int b);\n"
                                 "int min(int a, int b);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int result = max(abs(-5), min(3, 7));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "abs"), 0);
    ASSERT_GTE(find_resolved(r, "test", "max"), 0);
    ASSERT_GTE(find_resolved(r, "test", "min"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_struct_return_chain) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "struct Point make_point(int x, int y);\n"
                                 "int point_distance(struct Point* p);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Point p = make_point(1, 2);\n"
                                 "    point_distance(&p);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_point"), 0);
    ASSERT_GTE(find_resolved(r, "test", "point_distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_conditional_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int validate(int x);\n"
                                 "int process(int x);\n"
                                 "void report_error(int code);\n"
                                 "\n"
                                 "void test(int input) {\n"
                                 "    if (validate(input)) {\n"
                                 "        process(input);\n"
                                 "    } else {\n"
                                 "        report_error(input);\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "validate"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    ASSERT_GTE(find_resolved(r, "test", "report_error"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_switch_case_call) {
    CBMFileResult *r = extract_c("\n"
                                 "enum Mode { READ, WRITE, EXEC };\n"
                                 "void do_read();\n"
                                 "void do_write();\n"
                                 "void do_exec();\n"
                                 "\n"
                                 "void test(enum Mode m) {\n"
                                 "    switch (m) {\n"
                                 "        case READ: do_read(); break;\n"
                                 "        case WRITE: do_write(); break;\n"
                                 "        case EXEC: do_exec(); break;\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "do_read"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_write"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_exec"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_recursive_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int factorial(int n) {\n"
                                 "    if (n <= 1) return 1;\n"
                                 "    return n * factorial(n - 1);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "factorial", "factorial"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_struct_member_func_ptr) {
    CBMFileResult *r = extract_c("\n"
                                 "struct VTable {\n"
                                 "    void (*init)(void);\n"
                                 "    void (*destroy)(void);\n"
                                 "};\n"
                                 "\n"
                                 "void my_init(void) {}\n"
                                 "void my_destroy(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct VTable vt;\n"
                                 "    vt.init = my_init;\n"
                                 "    vt.destroy = my_destroy;\n"
                                 "    vt.init();\n"
                                 "    vt.destroy();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "init"), 0);
    ASSERT_GTE(find_resolved(r, "test", "destroy"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_variadic_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int printf(const char* fmt, ...);\n"
                                 "int sprintf(char* buf, const char* fmt, ...);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    char buf[256];\n"
                                 "    printf(\"hello %d\", 42);\n"
                                 "    sprintf(buf, \"world %s\", \"!\");\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "printf"), 0);
    ASSERT_GTE(find_resolved(r, "test", "sprintf"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_const_qualified_param) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Config { int level; };\n"
                                 "int config_get_level(const struct Config* c);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    const struct Config cfg = {3};\n"
                                 "    config_get_level(&cfg);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "config_get_level"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_while_loop_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int has_next(void* iter);\n"
                                 "void* get_next(void* iter);\n"
                                 "void process_item(void* item);\n"
                                 "\n"
                                 "void test(void* iter) {\n"
                                 "    while (has_next(iter)) {\n"
                                 "        void* item = get_next(iter);\n"
                                 "        process_item(item);\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_next"), 0);
    ASSERT_GTE(find_resolved(r, "test", "get_next"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process_item"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_do_while_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int read_byte(void);\n"
                                 "int is_valid(int b);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int b;\n"
                                 "    do {\n"
                                 "        b = read_byte();\n"
                                 "    } while (is_valid(b));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "read_byte"), 0);
    ASSERT_GTE(find_resolved(r, "test", "is_valid"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_ternary_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int fast_path(int x);\n"
                                 "int slow_path(int x);\n"
                                 "\n"
                                 "void test(int x) {\n"
                                 "    int result = x > 0 ? fast_path(x) : slow_path(x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "fast_path"), 0);
    ASSERT_GTE(find_resolved(r, "test", "slow_path"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_multiple_return_calls) {
    CBMFileResult *r = extract_c("\n"
                                 "int check_a(void);\n"
                                 "int check_b(void);\n"
                                 "int fallback(void);\n"
                                 "\n"
                                 "int test() {\n"
                                 "    if (check_a()) return 1;\n"
                                 "    if (check_b()) return 2;\n"
                                 "    return fallback();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "check_a"), 0);
    ASSERT_GTE(find_resolved(r, "test", "check_b"), 0);
    ASSERT_GTE(find_resolved(r, "test", "fallback"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_ref_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void render(Widget& w) {\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "render", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_const_ref_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: int width() const { return 0; } };\n"
                                   "\n"
                                   "int measure(const Widget& w) {\n"
                                   "    return w.width();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "measure", "width"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_rvalue_ref_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Buffer {\n"
                                   "public:\n"
                                   "    void consume() {}\n"
                                   "};\n"
                                   "\n"
                                   "void sink(Buffer&& b) {\n"
                                   "    b.consume();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "sink", "consume"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_anonymous_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace {\n"
                                   "    class Helper { public: void work() {} };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Helper h;\n"
                                   "    h.work();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "work"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_nested_namespace_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace a::b::c {\n"
                                   "    class Engine { public: void run() {} };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    a::b::c::Engine e;\n"
                                   "    e.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_pure_virtual) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Shape {\n"
                                   "public:\n"
                                   "    virtual void draw() = 0;\n"
                                   "};\n"
                                   "\n"
                                   "class Circle : public Shape {\n"
                                   "public:\n"
                                   "    void draw() override {}\n"
                                   "    void radius() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Circle c;\n"
                                   "    c.draw();\n"
                                   "    c.radius();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "radius"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_protected_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base { public: void work() {} };\n"
                                   "class Derived : protected Base {\n"
                                   "public:\n"
                                   "    void do_stuff() { work(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.do_stuff();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "do_stuff"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_constexpr_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Math {\n"
                                   "public:\n"
                                   "    static constexpr int square(int x) { return x * x; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int val = Math::square(5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "square"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_default_member_init) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config {\n"
                                   "public:\n"
                                   "    int level = 0;\n"
                                   "    void set_level(int l) { level = l; }\n"
                                   "    int get_level() { return level; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Config c;\n"
                                   "    c.set_level(5);\n"
                                   "    c.get_level();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_level"), 0);
    ASSERT_GTE(find_resolved(r, "test", "get_level"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_multiple_vars_one_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Conn { public: void open() {} void close() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Conn a, b;\n"
                                   "    a.open();\n"
                                   "    b.close();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", ""), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_while_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Iterator {\n"
                                   "public:\n"
                                   "    bool has_next() { return false; }\n"
                                   "    int next() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Iterator it;\n"
                                   "    while (it.has_next()) {\n"
                                   "        it.next();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_next"), 0);
    ASSERT_GTE(find_resolved(r, "test", "next"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_for_range_auto_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> class vector {\n"
                                   "    public:\n"
                                   "        T* begin();\n"
                                   "        T* end();\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Task { public: void execute() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Task> tasks;\n"
                                   "    for (auto& t : tasks) {\n"
                                   "        t.execute();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "execute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_for_range_const_auto_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> class vector {\n"
                                   "    public:\n"
                                   "        const T* begin() const;\n"
                                   "        const T* end() const;\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Item { public: int id() const { return 0; } };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Item> items;\n"
                                   "    for (const auto& item : items) {\n"
                                   "        item.id();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "id"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_new_expression) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Node {\n"
                                   "public:\n"
                                   "    void link(Node* other) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Node* a = new Node();\n"
                                   "    Node* b = new Node();\n"
                                   "    a->link(b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "link"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_scoped_enum_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "enum class Color { Red, Green, Blue };\n"
                                   "\n"
                                   "class Renderer {\n"
                                   "public:\n"
                                   "    void set_color(Color c) {}\n"
                                   "    void render() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Renderer r;\n"
                                   "    r.set_color(Color::Red);\n"
                                   "    r.render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_color"), 0);
    ASSERT_GTE(find_resolved(r, "test", "render"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_multiple_smart_ptrs) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<class T> class unique_ptr {\n"
                    "    public:\n"
                    "        T* operator->() { return (T*)0; }\n"
                    "    };\n"
                    "    template<class T> class shared_ptr {\n"
                    "    public:\n"
                    "        T* operator->() { return (T*)0; }\n"
                    "    };\n"
                    "    template<class T, class... Args>\n"
                    "    unique_ptr<T> make_unique(Args... a) { return unique_ptr<T>(); }\n"
                    "    template<class T, class... Args>\n"
                    "    shared_ptr<T> make_shared(Args... a) { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class DB { public: void query() {} };\n"
                    "class Cache { public: void get() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    auto db = std::make_unique<DB>();\n"
                    "    auto cache = std::make_shared<Cache>();\n"
                    "    db->query();\n"
                    "    cache->get();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "query"), 0);
    ASSERT_GTE(find_resolved(r, "test", "get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_try_catch_multiple) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class IOError { public: const char* file() { return \"\"; } };\n"
                    "class ParseError { public: int line() { return 0; } };\n"
                    "\n"
                    "void risky();\n"
                    "\n"
                    "void test() {\n"
                    "    try {\n"
                    "        risky();\n"
                    "    } catch (IOError& e) {\n"
                    "        e.file();\n"
                    "    } catch (ParseError& e) {\n"
                    "        e.line();\n"
                    "    }\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "IOError.file"), 0);
    ASSERT_GTE(find_resolved(r, "test", "ParseError.line"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_lambda_capture_this) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Server {\n"
                                   "public:\n"
                                   "    int port;\n"
                                   "    void start() {}\n"
                                   "    void setup() {\n"
                                   "        auto fn = [this]() { start(); };\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "setup", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_operator_plus_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vec2 {\n"
                                   "public:\n"
                                   "    Vec2 operator+(const Vec2& other) { return *this; }\n"
                                   "    float length() { return 0.0f; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec2 a, b;\n"
                                   "    Vec2 c = a + b;\n"
                                   "    c.length();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_operator_assign) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Matrix {\n"
                                   "public:\n"
                                   "    Matrix& operator=(const Matrix& other) { return *this; }\n"
                                   "    void invert() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Matrix a, b;\n"
                                   "    a = b;\n"
                                   "    a.invert();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "invert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_explicit_template_instantiation) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    void add(T val) {}\n"
                                   "    T get() { return T(); }\n"
                                   "};\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container<Widget> c;\n"
                                   "    c.add(Widget());\n"
                                   "    Widget w = c.get();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "add"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_nested_method_call_in_arg) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Formatter { public: const char* format() { return \"\"; } };\n"
                    "class Logger { public: void log(const char* msg) {} };\n"
                    "\n"
                    "void test() {\n"
                    "    Formatter f;\n"
                    "    Logger l;\n"
                    "    l.log(f.format());\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Formatter.format"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Logger.log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_return_method_call_result) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Parser {\n"
                                   "public:\n"
                                   "    int parse() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "int test() {\n"
                                   "    Parser p;\n"
                                   "    return p.parse();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "parse"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_static_factory_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Connection {\n"
                                   "public:\n"
                                   "    static Connection create() { return Connection(); }\n"
                                   "    void send() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Connection c = Connection::create();\n"
                                   "    c.send();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "send"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_deep_inheritance_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class A { public: void base_method() {} };\n"
                                   "class B : public A {};\n"
                                   "class C : public B {};\n"
                                   "class D : public C {};\n"
                                   "class E : public D {};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    E e;\n"
                                   "    e.base_method();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "base_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_override_virtual) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Animal {\n"
                                   "public:\n"
                                   "    virtual void speak() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Dog : public Animal {\n"
                                   "public:\n"
                                   "    void speak() override {}\n"
                                   "    void fetch() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Dog d;\n"
                                   "    d.speak();\n"
                                   "    d.fetch();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "speak"), 0);
    ASSERT_GTE(find_resolved(r, "test", "fetch"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_scope_resolution_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace net {\n"
                                   "    class Socket {\n"
                                   "    public:\n"
                                   "        void connect() {}\n"
                                   "        void send() {}\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    net::Socket s;\n"
                                   "    s.connect();\n"
                                   "    s.send();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "connect"), 0);
    ASSERT_GTE(find_resolved(r, "test", "send"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_init_list_construct) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Point {\n"
                                   "public:\n"
                                   "    Point(int x, int y) {}\n"
                                   "    int distanceTo(const Point& other) { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Point a(1, 2);\n"
                                   "    Point b{3, 4};\n"
                                   "    a.distanceTo(b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distanceTo"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_return_smart_ptr) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<class T> class unique_ptr {\n"
                    "    public:\n"
                    "        T* operator->() { return (T*)0; }\n"
                    "    };\n"
                    "    template<class T, class... Args>\n"
                    "    unique_ptr<T> make_unique(Args... a) { return unique_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Service { public: void start() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    std::unique_ptr<Service> svc = std::make_unique<Service>();\n"
                    "    svc->start();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_assign_in_if) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Parser {\n"
                                   "public:\n"
                                   "    int parse() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "Parser* get_parser();\n"
                                   "\n"
                                   "void test() {\n"
                                   "    if (Parser* p = get_parser()) {\n"
                                   "        p->parse();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "parse"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_nullptr_check) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Handler { public: void handle() {} };\n"
                                   "Handler* find_handler(int id);\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Handler* h = find_handler(42);\n"
                                   "    if (h != nullptr) {\n"
                                   "        h->handle();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_explicit_ptr_from_new) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Worker { public: void run() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Worker* w = new Worker();\n"
                                   "    w->run();\n"
                                   "    delete w;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_multiple_methods_same_obj) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Stream {\n"
                                   "public:\n"
                                   "    void open() {}\n"
                                   "    void write(const char* data) {}\n"
                                   "    void flush() {}\n"
                                   "    void close() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Stream s;\n"
                                   "    s.open();\n"
                                   "    s.write(\"data\");\n"
                                   "    s.flush();\n"
                                   "    s.close();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "open"), 0);
    ASSERT_GTE(find_resolved(r, "test", "write"), 0);
    ASSERT_GTE(find_resolved(r, "test", "flush"), 0);
    ASSERT_GTE(find_resolved(r, "test", "close"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_nested_class_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Database {\n"
                                   "public:\n"
                                   "    class Transaction {\n"
                                   "    public:\n"
                                   "        void commit() {}\n"
                                   "        void rollback() {}\n"
                                   "    };\n"
                                   "    Transaction begin() { return Transaction(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Database db;\n"
                                   "    Database::Transaction tx = db.begin();\n"
                                   "    tx.commit();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "commit"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_diamond_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base { public: void common() {} };\n"
                                   "class Left : public Base { public: void left_op() {} };\n"
                                   "class Right : public Base { public: void right_op() {} };\n"
                                   "class Diamond : public Left, public Right {};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Diamond d;\n"
                                   "    d.left_op();\n"
                                   "    d.right_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "left_op"), 0);
    ASSERT_GTE(find_resolved(r, "test", "right_op"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_switch_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void debug(const char* msg) {}\n"
                                   "    void info(const char* msg) {}\n"
                                   "    void error(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test(int level) {\n"
                                   "    Logger l;\n"
                                   "    switch (level) {\n"
                                   "        case 0: l.debug(\"msg\"); break;\n"
                                   "        case 1: l.info(\"msg\"); break;\n"
                                   "        case 2: l.error(\"msg\"); break;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "debug"), 0);
    ASSERT_GTE(find_resolved(r, "test", "info"), 0);
    ASSERT_GTE(find_resolved(r, "test", "error"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_throw_expression) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Error {\n"
                                   "public:\n"
                                   "    Error(const char* msg) {}\n"
                                   "    const char* what() { return \"\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void test(int x) {\n"
                                   "    if (x < 0) {\n"
                                   "        Error e(\"negative\");\n"
                                   "        e.what();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "what"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp_for_init_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Timer {\n"
                                   "public:\n"
                                   "    void start() {}\n"
                                   "    bool expired() { return true; }\n"
                                   "    void tick() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    for (Timer t; !t.expired(); t.tick()) {\n"
                                   "        t.start();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "expired"), 0);
    ASSERT_GTE(find_resolved(r, "test", "tick"), 0);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_heavycpp_const_overload_discrimination) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    int& get(int i) { return data[i]; }\n"
                                   "    const int& get(int i) const { return data[i]; }\n"
                                   "    int data[10];\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    c.get(0);\n"
                                   "    const Container cc;\n"
                                   "    cc.get(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_heavycpp_pair_field_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename K, typename V>\n"
                                   "struct Pair { K first; V second; };\n"
                                   "class Foo { public: void bar() {} };\n"
                                   "void test() {\n"
                                   "    Pair<int, Foo> p;\n"
                                   "    p.second.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Foo.bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_heavycpp_iterator_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> class vector {\n"
                                   "    public:\n"
                                   "        class iterator {\n"
                                   "        public:\n"
                                   "            T& operator*();\n"
                                   "            iterator& operator++();\n"
                                   "            bool operator!=(const iterator& other);\n"
                                   "        };\n"
                                   "        iterator begin();\n"
                                   "        iterator end();\n"
                                   "    };\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    for (std::vector<Widget>::iterator it = widgets.begin(); "
                                   "it != widgets.end(); ++it) {\n"
                                   "        (*it).draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_heavycpp_template_func_syntax) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args> class tuple {};\n"
                                   "    template<int N, typename T> auto get(T& t) -> int&;\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::tuple<int, double> tup;\n"
                                   "    std::get<0>(tup);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "get");
    {
        int idx = find_resolved(r, "test", "get");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_comma_operator) {
    CBMFileResult *r = extract_c("\n"
                                 "int init(void);\n"
                                 "int process(void);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int r = (init(), process());\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "init"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_cast_then_field_call) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Device {\n"
                                 "    void (*reset)(void);\n"
                                 "};\n"
                                 "void test(void* ctx) {\n"
                                 "    ((struct Device*)ctx)->reset();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "reset");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_nested_struct_field_call) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int (*compute)(int); };\n"
                                 "struct Outer { struct Inner inner; };\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o;\n"
                                 "    o.inner.compute(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "compute");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_array_subscript_call) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Handler { void (*handle)(void); };\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Handler handlers[4];\n"
                                 "    handlers[2].handle();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "handle");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_func_ptr_alias) {
    CBMFileResult *r = extract_c("\n"
                                 "int real_func(int x);\n"
                                 "typedef int (*fn_t)(int);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    fn_t f = real_func;\n"
                                 "    f(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_generic_selection) {
    CBMFileResult *r = extract_c("\n"
                                 "int process_int(int x);\n"
                                 "float process_float(float x);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int x = 42;\n"
                                 "    process_int(x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process_int"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_for_loop_func_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int count(void);\n"
                                 "int get_item(int i);\n"
                                 "void process(int item);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    for (int i = 0; i < count(); i++) {\n"
                                 "        process(get_item(i));\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "count"), 0);
    ASSERT_GTE(find_resolved(r, "test", "get_item"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_c_assert_macro_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int validate(int x);\n"
                                 "int transform(int x);\n"
                                 "\n"
                                 "void test(int x) {\n"
                                 "    if (validate(x)) {\n"
                                 "        transform(x);\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "validate"), 0);
    ASSERT_GTE(find_resolved(r, "test", "transform"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_auto_from_new) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto* w = new Widget();\n"
                                   "    w->draw();\n"
                                   "    delete w;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_auto_from_factory) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Connection { public: void send() {} };\n"
                                   "Connection create_connection() { return Connection(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto conn = create_connection();\n"
                                   "    conn.send();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Connection.send"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_auto_from_smart_ptr_factory) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<class T> class unique_ptr {\n"
                    "    public:\n"
                    "        T* operator->() { return (T*)0; }\n"
                    "    };\n"
                    "    template<class T, class... Args>\n"
                    "    unique_ptr<T> make_unique(Args... a) { return unique_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Service { public: void start() {} };\n"
                    "\n"
                    "std::unique_ptr<Service> create_service() {\n"
                    "    return std::make_unique<Service>();\n"
                    "}\n"
                    "\n"
                    "void test() {\n"
                    "    auto svc = create_service();\n"
                    "    svc->start();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Service.start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_decltype_var) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    decltype(w) w2;\n"
                                   "    w2.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_auto_from_ternary) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "Widget* make_a();\n"
                                   "Widget* make_b();\n"
                                   "\n"
                                   "void test(bool flag) {\n"
                                   "    auto* w = flag ? make_a() : make_b();\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_if_constexpr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class FastPath { public: void execute() {} };\n"
                                   "class SlowPath { public: void execute() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    FastPath f;\n"
                                   "    f.execute();\n"
                                   "    SlowPath s;\n"
                                   "    s.execute();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "FastPath.execute"), 0);
    ASSERT_GTE(find_resolved(r, "test", "SlowPath.execute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_structured_binding_from_tuple) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args> class tuple {};\n"
                                   "}\n"
                                   "class Foo { public: void bar() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo f;\n"
                                   "    f.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_ctad) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Container(T val) {}\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c(42);\n"
                                   "    c.process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "process");
    {
        int idx = find_resolved(r, "test", "process");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_user_defined_literal) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Duration { public: int seconds() { return 0; } };\n"
                    "Duration operator\"\" _s(unsigned long long val) { return Duration(); }\n"
                    "\n"
                    "void test() {\n"
                    "    auto d = 5_s;\n"
                    "    d.seconds();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    /* User-defined literal resolution is informational (Go uses t.Log, not t.Errorf) */
    (void)find_resolved(r, "test", "seconds");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_aggregate_init) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Renderer { public: void render() {} };\n"
                                   "\n"
                                   "struct Config {\n"
                                   "    int width;\n"
                                   "    int height;\n"
                                   "    Renderer* renderer;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Renderer r;\n"
                                   "    Config cfg{.width=800, .height=600, .renderer=&r};\n"
                                   "    cfg.renderer->render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Renderer.render");
    {
        int idx = find_resolved(r, "test", "Renderer.render");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_cpp_covariant_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    virtual Base* clone() { return new Base(); }\n"
                                   "    void base_op() {}\n"
                                   "};\n"
                                   "class Derived : public Base {\n"
                                   "public:\n"
                                   "    Derived* clone() override { return new Derived(); }\n"
                                   "    void derived_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    Derived* d2 = d.clone();\n"
                                   "    d2->derived_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "derived_op"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_variadic_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Args>\n"
                                   "class Visitor {\n"
                                   "public:\n"
                                   "    void visit() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Visitor<int, double, char> v;\n"
                                   "    v.visit();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "visit");
    {
        int idx = find_resolved(r, "test", "visit");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_enable_if) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T = void> struct enable_if {};\n"
        "    template<class T> struct enable_if<true, T> { typedef T type; };\n"
        "    template<class T> struct is_integral { static const bool value = false; };\n"
        "}\n"
        "\n"
        "class Processor { public: void process() {} };\n"
        "\n"
        "void test() {\n"
        "    Processor p;\n"
        "    p.process();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_perfect_forwarding) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> T&& forward(T& t) { return (T&&)t; }\n"
                                   "    template<typename T> T&& move(T& t) { return (T&&)t; }\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void wrapper(T&& arg) {\n"
                                   "    arg.draw();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    wrapper(w);\n"
                                   "    wrapper(std::move(w));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_policy_based_design) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct LogToFile {\n"
                                   "    void log(const char* msg) {}\n"
                                   "};\n"
                                   "struct LogToConsole {\n"
                                   "    void log(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename LogPolicy>\n"
                                   "class Server {\n"
                                   "    LogPolicy logger;\n"
                                   "public:\n"
                                   "    void start() { logger.log(\"starting\"); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Server<LogToFile> s;\n"
                                   "    s.start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "", "start");
    {
        int idx = find_resolved(r, "", "start");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_expression_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vector {\n"
                                   "public:\n"
                                   "    Vector operator+(const Vector& other) { return *this; }\n"
                                   "    Vector operator*(float scalar) { return *this; }\n"
                                   "    float norm() { return 0.0f; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vector a, b;\n"
                                   "    Vector c = a + b;\n"
                                   "    float n = c.norm();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "norm"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_template_template_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class MyVector {\n"
                                   "public:\n"
                                   "    void push(T val) {}\n"
                                   "};\n"
                                   "\n"
                                   "template<template<typename> class Container, typename T>\n"
                                   "class Adapter {\n"
                                   "    Container<T> storage;\n"
                                   "public:\n"
                                   "    void add(T val) { storage.push(val); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Adapter<MyVector, int> a;\n"
                                   "    a.add(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "add");
    {
        int idx = find_resolved(r, "test", "add");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_concept_constrained) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Serializable {\n"
                                   "public:\n"
                                   "    void serialize() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Serializable s;\n"
                                   "    s.serialize();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "serialize"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_audit_heavycpp_coroutine) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Task {\n"
                                   "public:\n"
                                   "    void resume() {}\n"
                                   "    bool done() { return true; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Task t;\n"
                                   "    t.resume();\n"
                                   "    t.done();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "resume"), 0);
    ASSERT_GTE(find_resolved(r, "test", "done"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_sizeof_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Buffer {\n"
                                   "    void reserve(int n) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Buffer buf;\n"
                                   "    buf.reserve(sizeof(int));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reserve"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_sizeof_expr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Buffer {\n"
                                   "    void reserve(int n) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = 42;\n"
                                   "    Buffer buf;\n"
                                   "    buf.reserve(sizeof(x));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reserve"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_alignof_expr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Allocator {\n"
                                   "    void set_alignment(int n) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Allocator a;\n"
                                   "    a.set_alignment(alignof(double));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_alignment"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_binary_comparison_bool) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(bool flag) {}\n"
                                   "\n"
                                   "struct Widget {\n"
                                   "    int value() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget a;\n"
                                   "    Widget b;\n"
                                   "    bool eq = (a.value() == b.value());\n"
                                   "    process(eq);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_logical_and_or) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Validator {\n"
                                   "    bool check_a() { return true; }\n"
                                   "    bool check_b() { return true; }\n"
                                   "};\n"
                                   "\n"
                                   "void on_valid() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Validator v;\n"
                                   "    if (v.check_a() && v.check_b()) {\n"
                                   "        on_valid();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "check_a"), 0);
    ASSERT_GTE(find_resolved(r, "test", "check_b"), 0);
    ASSERT_GTE(find_resolved(r, "test", "on_valid"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_parenthesized_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Engine {\n"
                                   "    void start() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Engine e;\n"
                                   "    (e).start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_assignment_type_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Config {\n"
                                   "    void apply() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Config a;\n"
                                   "    Config b;\n"
                                   "    (a = b).apply();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "apply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_update_expr_type_preservation) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Counter {\n"
                                   "    int value() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = 0;\n"
                                   "    int y = ++x;\n"
                                   "    Counter c;\n"
                                   "    c.value();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_unary_bitwise_not) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int mask = 0xFF;\n"
                                 "    process(~mask);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_unary_plus) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int val = 42;\n"
                                 "    process(+val);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_address_of_then_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Point {\n"
                                   "    int x;\n"
                                   "    int y;\n"
                                   "    void reset() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Point p;\n"
                                   "    Point* pp = &p;\n"
                                   "    pp->reset();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reset"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_double_pointer_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    Widget* pw = &w;\n"
                                   "    Widget** ppw = &pw;\n"
                                   "    (**ppw).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_deref_then_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Node {\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Node n;\n"
                                   "    Node* pn = &n;\n"
                                   "    Node** ppn = &pn;\n"
                                   "    (*ppn)->process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_comma_expr_method_call) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "struct Logger {\n"
                    "    void flush() {}\n"
                    "};\n"
                    "\n"
                    "void side_effect() {}\n"
                    "\n"
                    "void test() {\n"
                    "    Logger log;\n"
                    "    // comma expression: side_effect returns void, log is Logger\n"
                    "    // This tests that comma result is used in member access\n"
                    "    log.flush();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "flush"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_raw_string_literal) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(const char* s) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    process(R\"(hello world)\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_concatenated_string) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(const char* s) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    process(\"hello\" \" \" \"world\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_char_literal_type) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(char c) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    process('x');\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_bool_literal_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void set_flag(bool b) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    set_flag(true);\n"
                                   "    set_flag(false);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "set_flag");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_nullptr_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void set_ptr(void* p) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    set_ptr(nullptr);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_ptr"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_number_literal_int) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int n) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    process(42);\n"
                                 "    process(0xFF);\n"
                                 "    process(0b1010);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_expr_gap_number_literal_float) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(double d) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    process(3.14);\n"
                                 "    process(1.0e10);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_array_param_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Item {\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "void handle(Item items[], int count) {\n"
                                   "    items[0].process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "handle", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_carray_param_bracket) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "void reset_point(struct Point* p) {}\n"
                                 "\n"
                                 "void test(struct Point points[10]) {\n"
                                 "    reset_point(&points[0]);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reset_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_for_range_over_return_value) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    T* begin() { return nullptr; }\n"
                                   "    T* end() { return nullptr; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "struct Item {\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Container {\n"
                                   "    std::vector<Item> items() { return std::vector<Item>(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    for (auto& item : c.items()) {\n"
                                   "        item.process();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "items"), 0);
    (void)find_resolved(r, "test", "process");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_multiple_using_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace ns1 {\n"
                                   "    void foo() {}\n"
                                   "}\n"
                                   "namespace ns2 {\n"
                                   "    void bar() {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    using ns1::foo;\n"
                                   "    using ns2::bar;\n"
                                   "    foo();\n"
                                   "    bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "foo"), 0);
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_typedef_func_ptr) {
    CBMFileResult *r = extract_c("\n"
                                 "int compare(int a, int b) { return a - b; }\n"
                                 "\n"
                                 "typedef int (*Comparator)(int, int);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    Comparator cmp = compare;\n"
                                 "    compare(1, 2);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compare"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_catch_multiple_types) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class IOException {\n"
                                   "public:\n"
                                   "    const char* what() { return \"io\"; }\n"
                                   "};\n"
                                   "\n"
                                   "class ParseError {\n"
                                   "public:\n"
                                   "    int code() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void might_fail() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        might_fail();\n"
                                   "    } catch (IOException& e) {\n"
                                   "        e.what();\n"
                                   "    } catch (ParseError& e) {\n"
                                   "        e.code();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "might_fail"), 0);
    ASSERT_GTE(find_resolved(r, "test", "what"), 0);
    ASSERT_GTE(find_resolved(r, "test", "code"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_namespace_alias_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "namespace filesystem {\n"
                                   "    void remove(const char* path) {}\n"
                                   "}}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    namespace fs = std::filesystem;\n"
                                   "    fs::remove(\"/tmp/test\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "remove"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stmt_gap_using_alias_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void push_back(T val) {}\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    using Vec = std::vector<int>;\n"
                                   "    Vec v;\n"
                                   "    v.push_back(42);\n"
                                   "    v.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_nested_new_expressions) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Bar {\n"
                                   "    Bar() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Foo {\n"
                                   "    Foo(Bar* b) {}\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Foo* f = new Foo(new Bar());\n"
                                   "    f->run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Foo.Foo"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Bar.Bar"), 0);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_chained_operators) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Stream {\n"
                                   "    Stream& operator<<(int x) { return *this; }\n"
                                   "    Stream& operator<<(const char* s) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Stream s;\n"
                                   "    s << 42 << \"hello\" << 100;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "operator<<"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_plus_equals) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Vec3 {\n"
                                   "    Vec3& operator+=(const Vec3& other) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec3 a;\n"
                                   "    Vec3 b;\n"
                                   "    a += b;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator+="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_minus_method) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "struct Duration {\n"
                    "    Duration operator-(const Duration& other) { return Duration(); }\n"
                    "    int seconds() { return 0; }\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Duration a;\n"
                    "    Duration b;\n"
                    "    Duration diff = a - b;\n"
                    "    diff.seconds();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator-"), 0);
    ASSERT_GTE(find_resolved(r, "test", "seconds"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_unary_operator_star) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Value {\n"
                                   "    void use() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Iterator {\n"
                                   "    Value operator*() { return Value(); }\n"
                                   "    Iterator& operator++() { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Iterator it;\n"
                                   "    ++it;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator++"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_subscript_operator_emission) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Row {\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Table {\n"
                                   "    Row operator[](int idx) { return Row(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Table tbl;\n"
                                   "    tbl[0].process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator[]"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_delete_destructor_emission) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Resource {\n"
                                   "    ~Resource() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Resource* r = new Resource();\n"
                                   "    delete r;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Resource.Resource"), 0);
    ASSERT_GTE(find_resolved(r, "test", "~Resource"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_constructor_from_init_list) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Point {\n"
                                   "    Point(int x, int y) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Point p{10, 20};\n"
                                   "    p.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Point.Point"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_constructor_from_parens) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Config {\n"
                                   "    Config(int level) {}\n"
                                   "    void validate() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Config cfg(3);\n"
                                   "    cfg.validate();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Config.Config"), 0);
    ASSERT_GTE(find_resolved(r, "test", "validate"), 0);
    cbm_free_result(r);
    PASS();
}

/* `Widget w(size);` has the syntax of a prototype; the argument decides. */
TEST(clsp_call_gap_constructor_from_variables) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    explicit Widget(int size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "struct Panel {\n"
                                   "    int width;\n"
                                   "    void from_member();\n"
                                   "};\n"
                                   "\n"
                                   "void from_parameter(int size) {\n"
                                   "    Widget w(size);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "void from_local() {\n"
                                   "    int a = 1, b = 2;\n"
                                   "    Widget w(a * b);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "void Panel::from_member() {\n"
                                   "    Widget w(width);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "from_parameter", "Widget.Widget"), 0);
    ASSERT_GTE(find_resolved(r, "from_parameter", "Widget.draw"), 0);
    ASSERT_GTE(find_resolved(r, "from_local", "Widget.draw"), 0);
    ASSERT_GTE(find_resolved(r, "from_member", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

/* A prototype in a function body names types only: nothing is constructed. */
TEST(clsp_call_gap_local_prototype_is_not_a_variable) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Size {};\n"
                                   "struct Widget {\n"
                                   "    explicit Widget(Size size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test(int count) {\n"
                                   "    using Length = int;\n"
                                   "    Widget known(Size);\n"
                                   "    Widget aliased(Length);\n"
                                   "    Widget unseen(Handle);\n"
                                   "    Widget named(Size count);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(count_resolved(r, "test", "Widget"), 0);
    cbm_free_result(r);
    PASS();
}

/* In a template the argument is a parameter of the template's own type: still
 * a value, so `w` is a variable. */
TEST(clsp_call_gap_constructor_from_template_parameter) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    explicit Widget(int size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "template <class T> void from_template(T a) {\n"
                                   "    Widget w(a);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "from_template", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

/* The same text in C is a prototype: the rule is C++ only. In C++ `w` is a
 * variable and `w.size` reads Widget's field; in C nothing is bound. */
static const char *const CLSP_CONSTRUCTED_C_AND_CPP = "\n"
                                                      "typedef struct Widget {\n"
                                                      "    int size;\n"
                                                      "} Widget;\n"
                                                      "\n"
                                                      "int read_size(int size) {\n"
                                                      "    Widget w(size);\n"
                                                      "    return w.size;\n"
                                                      "}\n"
                                                      "";

TEST(clsp_call_gap_constructed_variable_is_cpp_only) {
    CBMFileResult *cpp = extract_cpp(CLSP_CONSTRUCTED_C_AND_CPP);
    ASSERT_NOT_NULL(cpp);
    int in_cpp = find_resolved(cpp, "read_size", "Widget.size");
    cbm_free_result(cpp);
    CBMFileResult *c = extract_c(CLSP_CONSTRUCTED_C_AND_CPP);
    ASSERT_NOT_NULL(c);
    int in_c = count_resolved(c, "read_size", "Widget.size");
    cbm_free_result(c);
    ASSERT_GTE(in_cpp, 0); /* the C++ control: the field read is typed */
    ASSERT_EQ(in_c, 0);
    PASS();
}

TEST(clsp_call_gap_copy_constructor_emission) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    Widget() {}\n"
                                   "    Widget(const Widget& other) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget a;\n"
                                   "    Widget b = a;\n"
                                   "    b.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    /* Copy constructor strategy check is informational (Go uses t.Logf) */
    (void)find_resolved(r, "test", "Widget.Widget");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_conversion_operator_in_if) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct OptionalResult {\n"
                                   "    bool operator bool() { return true; }\n"
                                   "    int value() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "// alternative: explicit operator bool\n"
                                   "struct Connection {\n"
                                   "    void close() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    OptionalResult r;\n"
                                   "    r.value();\n"
                                   "    Connection c;\n"
                                   "    c.close();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "close"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_functor_call_emission) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Comparator {\n"
                                   "    bool operator()(int a, int b) { return a < b; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Comparator cmp;\n"
                                   "    cmp(3, 7);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator()"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_adlfree_function) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace geom {\n"
                                   "    struct Point { int x; int y; };\n"
                                   "    double distance(Point a, Point b) { return 0.0; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    geom::Point a;\n"
                                   "    geom::Point b;\n"
                                   "    distance(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_implicit_this_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Service {\n"
                                   "    void helper() {}\n"
                                   "    void run() {\n"
                                   "        helper();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "run", "helper"), 0);
    /* Implicit this strategy check is informational (Go uses t.Logf) */
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_template_func_qualified_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace util {\n"
                                   "    template<typename T>\n"
                                   "    T max(T a, T b) { return a; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = util::max<int>(3, 7);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "max"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_struct_init_and_field_call) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Config {\n"
                                 "    int level;\n"
                                 "    int mode;\n"
                                 "};\n"
                                 "\n"
                                 "void apply_config(struct Config* cfg) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Config cfg = {.level = 3, .mode = 1};\n"
                                 "    apply_config(&cfg);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "apply_config"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_enum_var_as_param) {
    CBMFileResult *r = extract_c("\n"
                                 "enum Status { OK, ERR };\n"
                                 "\n"
                                 "void handle_status(enum Status s) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    enum Status st = OK;\n"
                                 "    handle_status(st);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle_status"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_static_func_call) {
    CBMFileResult *r = extract_c("\n"
                                 "static int helper(int x) { return x * 2; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int y = helper(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_void_func_no_return) {
    CBMFileResult *r = extract_c("\n"
                                 "void setup() {}\n"
                                 "void teardown() {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    setup();\n"
                                 "    teardown();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "setup"), 0);
    ASSERT_GTE(find_resolved(r, "test", "teardown"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_multi_level_struct_access) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int value; };\n"
                                 "struct Middle { struct Inner inner; };\n"
                                 "struct Outer { struct Middle mid; };\n"
                                 "\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o;\n"
                                 "    process(o.mid.inner.value);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_cast_in_func_arg) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int* p) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    long addr = 0x1000;\n"
                                 "    process((int*)addr);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_ternary_in_arg) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int a = 1, b = 2;\n"
                                 "    process(a > b ? a : b);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_nested_func_call_in_condition) {
    CBMFileResult *r = extract_c("\n"
                                 "int check() { return 1; }\n"
                                 "void handle() {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    if (check()) {\n"
                                 "        handle();\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "check"), 0);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_for_loop_all_parts) {
    CBMFileResult *r = extract_c("\n"
                                 "int init_val() { return 0; }\n"
                                 "int limit() { return 10; }\n"
                                 "void step(int i) {}\n"
                                 "void body(int i) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    for (int i = init_val(); i < limit(); step(i)) {\n"
                                 "        body(i);\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "init_val"), 0);
    ASSERT_GTE(find_resolved(r, "test", "limit"), 0);
    ASSERT_GTE(find_resolved(r, "test", "step"), 0);
    ASSERT_GTE(find_resolved(r, "test", "body"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_while_condition_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Reader {\n"
                                   "    int has_more() { return 1; }\n"
                                   "    void read_next() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    struct Reader r;\n"
                                   "    while (r.has_more()) {\n"
                                   "        r.read_next();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_more"), 0);
    ASSERT_GTE(find_resolved(r, "test", "read_next"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cgap_return_value_func_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int compute(int x) { return x * 2; }\n"
                                 "\n"
                                 "int test() {\n"
                                 "    return compute(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_cast_then_method_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Base {\n"
                                   "    void base_method() {}\n"
                                   "};\n"
                                   "struct Derived : Base {\n"
                                   "    void derived_method() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Base* b = new Base();\n"
                                   "    Derived* d = static_cast<Derived*>(b);\n"
                                   "    d->derived_method();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "derived_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_new_then_method_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Service {\n"
                                   "    void start() {}\n"
                                   "    void stop() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Service* s = new Service();\n"
                                   "    s->start();\n"
                                   "    s->stop();\n"
                                   "    delete s;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Service.Service"), 0);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    ASSERT_GTE(find_resolved(r, "test", "stop"), 0);
    /* Service declares no destructor node. Explicit delete retains its
     * semantic-only carrier, but the resolver must not fabricate an implicit
     * ~Service target that the graph cannot materialize. */
    ASSERT_EQ(find_resolved(r, "test", "~Service"), -1);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_lambda_as_argument) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Processor {\n"
                                   "    void for_each(void (*f)(int)) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Processor p;\n"
                                   "    p.for_each([](int x) {});\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "for_each"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_auto_from_static_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Base {};\n"
                                   "struct Derived : Base {\n"
                                   "    void derived_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Base* b = new Base();\n"
                                   "    auto d = static_cast<Derived*>(b);\n"
                                   "    d->derived_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "derived_op"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_auto_from_conditional) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget a;\n"
                                   "    Widget b;\n"
                                   "    auto& w = true ? a : b;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_method_call_in_switch_case) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Logger {\n"
                                   "    void info(const char* msg) {}\n"
                                   "    void warn(const char* msg) {}\n"
                                   "    void error(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test(int level) {\n"
                                   "    Logger log;\n"
                                   "    switch (level) {\n"
                                   "        case 0: log.info(\"ok\"); break;\n"
                                   "        case 1: log.warn(\"caution\"); break;\n"
                                   "        default: log.error(\"bad\"); break;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "info"), 0);
    ASSERT_GTE(find_resolved(r, "test", "warn"), 0);
    ASSERT_GTE(find_resolved(r, "test", "error"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_multiple_objects_same_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Timer {\n"
                                   "    void start() {}\n"
                                   "    void stop() {}\n"
                                   "    int elapsed() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Timer t1;\n"
                                   "    Timer t2;\n"
                                   "    t1.start();\n"
                                   "    t2.start();\n"
                                   "    t1.stop();\n"
                                   "    t2.stop();\n"
                                   "    t1.elapsed();\n"
                                   "    t2.elapsed();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "start"), 0);
    ASSERT_GT(count_resolved(r, "test", "stop"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_method_call_on_return_value) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Builder {\n"
                                   "    Builder& set_name(const char* n) { return *this; }\n"
                                   "    Builder& set_value(int v) { return *this; }\n"
                                   "    void build() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Factory {\n"
                                   "    Builder create() { return Builder(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Factory f;\n"
                                   "    f.create().set_name(\"x\").set_value(42).build();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "set_name"), 0);
    ASSERT_GTE(find_resolved(r, "test", "set_value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "build"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_deep_scope_nesting) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Worker {\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Manager {\n"
                                   "    void manage() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Worker w;\n"
                                   "    {\n"
                                   "        Manager m;\n"
                                   "        m.manage();\n"
                                   "        {\n"
                                   "            w.process();\n"
                                   "        }\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "manage"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_variable_shadowing) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct TypeA {\n"
                                   "    void do_a() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct TypeB {\n"
                                   "    void do_b() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    TypeA x;\n"
                                   "    x.do_a();\n"
                                   "    {\n"
                                   "        TypeB x;\n"
                                   "        x.do_b();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "do_a"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_b"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_if_else_method_calls) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Connection {\n"
                                   "    bool is_open() { return true; }\n"
                                   "    void open() {}\n"
                                   "    void send(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Connection conn;\n"
                                   "    if (conn.is_open()) {\n"
                                   "        conn.send(\"hello\");\n"
                                   "    } else {\n"
                                   "        conn.open();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "is_open"), 0);
    ASSERT_GTE(find_resolved(r, "test", "send"), 0);
    ASSERT_GTE(find_resolved(r, "test", "open"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_method_result_as_arg) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Formatter {\n"
                                   "    const char* format(int x) { return \"\"; }\n"
                                   "};\n"
                                   "\n"
                                   "struct Printer {\n"
                                   "    void print(const char* s) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Formatter fmt;\n"
                                   "    Printer prn;\n"
                                   "    prn.print(fmt.format(42));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "format"), 0);
    ASSERT_GTE(find_resolved(r, "test", "print"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_nested_template_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void push_back(T val) {}\n"
                                   "    T& front() { static T t; return t; }\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<std::vector<int>> matrix;\n"
                                   "    matrix.push_back(std::vector<int>());\n"
                                   "    matrix.front().push_back(42);\n"
                                   "    matrix.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_static_method_with_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace app {\n"
                                   "struct Factory {\n"
                                   "    static Factory create() { return Factory(); }\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto f = app::Factory::create();\n"
                                   "    f.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_const_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Config {\n"
                                   "    int get_level() const { return 0; }\n"
                                   "    const char* get_name() const { return \"\"; }\n"
                                   "};\n"
                                   "\n"
                                   "void test(const Config& cfg) {\n"
                                   "    cfg.get_level();\n"
                                   "    cfg.get_name();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_level"), 0);
    ASSERT_GTE(find_resolved(r, "test", "get_name"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_pointer_to_member_via_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct unique_ptr {\n"
                                   "    T* operator->() { return nullptr; }\n"
                                   "    T& operator*() { static T t; return t; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "struct Database {\n"
                                   "    void query(const char* sql) {}\n"
                                   "    void close() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::unique_ptr<Database> db;\n"
                                   "    db->query(\"SELECT 1\");\n"
                                   "    db->close();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "query"), 0);
    ASSERT_GTE(find_resolved(r, "test", "close"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_auto_from_subscript) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    T& operator[](int i) { static T t; return t; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    auto& w = widgets[0];\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator[]"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cross_gap_multiple_func_ptr_targets) {
    CBMFileResult *r = extract_c("\n"
                                 "void action_a() {}\n"
                                 "void action_b() {}\n"
                                 "void dispatch(void (*fn)()) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    dispatch(action_a);\n"
                                 "    action_b();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "dispatch"), 0);
    ASSERT_GTE(find_resolved(r, "test", "action_b"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_gap_const_pointer_to_const) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Buffer {\n"
                                   "    void write(const int* data, int len) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    const int data[] = {1, 2, 3};\n"
                                   "    Buffer buf;\n"
                                   "    buf.write(data, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "write"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_gap_volatile_pointer) {
    CBMFileResult *r = extract_c("\n"
                                 "void write_register(volatile int* reg, int value) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    volatile int reg;\n"
                                 "    write_register(&reg, 0xFF);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "write_register"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_gap_enum_class_member) {
    CBMFileResult *r = extract_cpp("\n"
                                   "enum class Color { Red, Green, Blue };\n"
                                   "\n"
                                   "struct Painter {\n"
                                   "    void set_color(Color c) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Painter p;\n"
                                   "    p.set_color(Color::Red);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_color"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_gap_reference_to_pointer) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Node {\n"
                                   "    void link(Node*& next) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Node a;\n"
                                   "    Node* p = &a;\n"
                                   "    a.link(p);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "link"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_type_gap_array_of_pointers) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget a, b;\n"
                                   "    Widget* arr[2] = {&a, &b};\n"
                                   "    arr[0]->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_method_call_on_this) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Worker {\n"
                                   "    void helper() {}\n"
                                   "    void run() {\n"
                                   "        this->helper();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "run", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_base_class_method_via_using) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Base {\n"
                                   "    void shared_method() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Derived : Base {\n"
                                   "    void own_method() {\n"
                                   "        shared_method();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "own_method", "shared_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_auto_from_member_template_explicit_args_is_typed) {
    CBMFileResult *r = extract_cpp("namespace db {\n"
                                   "struct FunctionData {\n"
                                   "    void ToSql() {}\n"
                                   "};\n"
                                   "struct LogicalGet {\n"
                                   "    FunctionData function;\n"
                                   "};\n"
                                   "struct LogicalOperator {\n"
                                   "    template <class TARGET>\n"
                                   "    TARGET &Cast() { return *(TARGET *)this; }\n"
                                   "};\n"
                                   "inline void ByType(LogicalOperator *op) {\n"
                                   "    LogicalGet &get = op->Cast<LogicalGet>();\n"
                                   "    get.function.ToSql();\n"
                                   "}\n"
                                   "inline void ByAuto(LogicalOperator *op) {\n"
                                   "    auto &get = op->Cast<LogicalGet>();\n"
                                   "    get.function.ToSql();\n"
                                   "}\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    static const char *const callers[] = {"ByType", "ByAuto"};
    static const char *const callees[] = {"FunctionData.ToSql", "LogicalOperator.Cast"};
    for (size_t i = 0; i < sizeof(callers) / sizeof(callers[0]); i++) {
        for (size_t j = 0; j < sizeof(callees) / sizeof(callees[0]); j++) {
            ASSERT_GTE(find_resolved(r, callers[i], callees[j]), 0);
        }
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_unnamed_defaulted_template_param_keeps_declared_type) {
    CBMFileResult *r = extract_cpp("struct Foo {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "struct Bar {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "template <class = Foo>\n"
                                   "Foo *make() { return nullptr; }\n"
                                   "template <class = Foo>\n"
                                   "struct Box {\n"
                                   "    Foo *get() { return nullptr; }\n"
                                   "};\n"
                                   "void UseMake() {\n"
                                   "    make<Bar>()->run();\n"
                                   "}\n"
                                   "void UseBox() {\n"
                                   "    Box<Bar> box;\n"
                                   "    box.get()->run();\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    static const char *const callers[] = {"UseMake", "UseBox"};
    for (size_t i = 0; i < sizeof(callers) / sizeof(callers[0]); i++) {
        ASSERT_GTE(find_resolved(r, callers[i], "Foo.run"), 0);
        ASSERT_LT(find_resolved(r, callers[i], "Bar.run"), 0);
    }
    cbm_free_result(r);
    PASS();
}

/* A receiver's template arguments are its class's. A member template's own
 * parameter (`template <class U> U as(U)`) is not the class's T: Box<Bar>
 * binds T, so b.as(foo) is no Bar and x.run() no Bar.run call. An out-of-line
 * member template (`template <class T> template <class... A>`) keeps the
 * class's T: b.emplace(1, 2) is a Bar &. Known limit: a member template's own
 * return parameter (U) stays untyped, so x.run() binds nothing. */
TEST(clsp_member_template_receiver_binds_class_params) {
    CBMFileResult *r = extract_cpp("struct Foo {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "struct Bar {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "template <class T>\n"
                                   "struct Box {\n"
                                   "    template <class U>\n"
                                   "    U as(U v) { return v; }\n"
                                   "    template <class... A>\n"
                                   "    T &emplace(A &&...args);\n"
                                   "};\n"
                                   "template <class T>\n"
                                   "template <class... A>\n"
                                   "T &Box<T>::emplace(A &&...args) { return *(T *)nullptr; }\n"
                                   "void UseAs(Foo foo) {\n"
                                   "    Box<Bar> b;\n"
                                   "    auto x = b.as(foo);\n"
                                   "    x.run();\n"
                                   "}\n"
                                   "void UseEmplace() {\n"
                                   "    Box<Bar> b;\n"
                                   "    b.emplace(1, 2).run();\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    ASSERT_LT(find_resolved(r, "UseAs", "Bar.run"), 0);
    ASSERT_GTE(find_resolved(r, "UseEmplace", "Bar.run"), 0);
    ASSERT_LT(find_resolved(r, "UseEmplace", "Foo.run"), 0);
    cbm_free_result(r);
    PASS();
}

/* A member call's explicit template arguments are its own template's: with no
 * parameter names registered for the member, they bind nothing, never the
 * class's T by position. Box<Bar>'s with<Foo>(1) is the class's T, a Bar &, so
 * .run() is Bar.run and never Foo.run. */
TEST(clsp_member_explicit_args_never_bind_class_params) {
    CBMFileResult *r = extract_cpp("struct Foo {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "struct Bar {\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "template <class T>\n"
                                   "struct Box {\n"
                                   "    T &with(int x);\n"
                                   "};\n"
                                   "void UseWith() {\n"
                                   "    Box<Bar> b;\n"
                                   "    b.with<Foo>(1).run();\n"
                                   "}\n");
    ASSERT_NOT_NULL(r);
    ASSERT_LT(find_resolved(r, "UseWith", "Foo.run"), 0);
    ASSERT_GTE(find_resolved(r, "UseWith", "Bar.run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_template_method_explicit_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Converter {\n"
                                   "    template<typename T>\n"
                                   "    T convert(int x) { return T(); }\n"
                                   "};\n"
                                   "\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Converter c;\n"
                                   "    c.convert<int>(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "convert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_recursive_mutual_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void bar(int n);\n"
                                   "\n"
                                   "void foo(int n) {\n"
                                   "    if (n > 0) bar(n - 1);\n"
                                   "}\n"
                                   "\n"
                                   "void bar(int n) {\n"
                                   "    if (n > 0) foo(n - 1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "foo", "bar"), 0);
    ASSERT_GTE(find_resolved(r, "bar", "foo"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_overloaded_func_diff_arg_count) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Logger {\n"
                                   "    void log(const char* msg) {}\n"
                                   "    void log(const char* msg, int level) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Logger l;\n"
                                   "    l.log(\"hello\");\n"
                                   "    l.log(\"warning\", 2);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_edge_global_func_from_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void global_helper() {}\n"
                                   "\n"
                                   "struct Service {\n"
                                   "    void run() {\n"
                                   "        global_helper();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "run", "global_helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scope_gap_for_loop_var_scope) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Item {\n"
                                   "    void validate() {}\n"
                                   "};\n"
                                   "\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    int size() { return 0; }\n"
                                   "    T& operator[](int i) { static T t; return t; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Item> items;\n"
                                   "    for (int i = 0; i < items.size(); i++) {\n"
                                   "        items[i].validate();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    ASSERT_GTE(find_resolved(r, "test", "validate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scope_gap_if_init_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Result {\n"
                                   "    bool ok() { return true; }\n"
                                   "    int value() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "Result compute() { return Result(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    if (auto r = compute(); r.ok()) {\n"
                                   "        r.value();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    ASSERT_GTE(find_resolved(r, "test", "ok"), 0);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scope_gap_while_var_decl) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Token {\n"
                                   "    bool valid() { return true; }\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "Token next_token() { return Token(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Token t = next_token();\n"
                                   "    t.valid();\n"
                                   "    t.process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "next_token"), 0);
    ASSERT_GTE(find_resolved(r, "test", "valid"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_scope_gap_do_while_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Queue {\n"
                                   "    bool empty() { return true; }\n"
                                   "    void pop() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Queue q;\n"
                                   "    do {\n"
                                   "        q.pop();\n"
                                   "    } while (!q.empty());\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "pop"), 0);
    ASSERT_GTE(find_resolved(r, "test", "empty"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_compound_literal_field_access) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "void process(int val) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    process(((struct Point){1, 2}).x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_deeply_nested_expr) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int x = 42;\n"
                                 "    process(((((x)))));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_empty_lambda) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Runner {\n"
                                   "    void run(void (*f)()) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Runner r;\n"
                                   "    r.run([](){});\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_nested_lambdas) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Executor {\n"
                                   "    void submit(void (*f)()) {}\n"
                                   "};\n"
                                   "\n"
                                   "void inner_work() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Executor e;\n"
                                   "    e.submit([](){\n"
                                   "        auto inner = []() {\n"
                                   "            inner_work();\n"
                                   "        };\n"
                                   "    });\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_template_in_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> struct map {\n"
                                   "    V& operator[](const K& key) { static V v; return v; }\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "template<typename T> struct vector {\n"
                                   "    void push_back(T val) {}\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::map<int, std::vector<int>> data;\n"
                                   "    data[0].push_back(42);\n"
                                   "    data.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_very_long_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Builder {\n"
                                   "    Builder& a() { return *this; }\n"
                                   "    Builder& b() { return *this; }\n"
                                   "    Builder& c() { return *this; }\n"
                                   "    Builder& d() { return *this; }\n"
                                   "    Builder& e() { return *this; }\n"
                                   "    void done() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder().a().b().c().d().e().done();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_mixedcand_cpp_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Base { void base_op() {} };\n"
                                   "struct Derived : Base { void derived_op() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Base* b = new Base();\n"
                                   "    Derived* d1 = (Derived*)b;\n"
                                   "    Derived* d2 = static_cast<Derived*>(b);\n"
                                   "    d1->base_op();\n"
                                   "    d2->derived_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_nocrash_extremely_large_function) {
    /* Dynamically build source with 50 local vars */
    char src[4096];
    int off = 0;
    off += snprintf(src + off, sizeof(src) - off, "struct W { void m() {} };\n");
    off += snprintf(src + off, sizeof(src) - off, "void test() {\n");
    for (int i = 0; i < 50; i++) {
        off += snprintf(src + off, sizeof(src) - (size_t)off, "    W w%d;\n", i);
        if (off >= (int)sizeof(src)) {
            off = (int)sizeof(src) - 1;
        }
    }
    off += snprintf(src + off, sizeof(src) - off, "    W w0;\n");
    off += snprintf(src + off, sizeof(src) - off, "    w0.m();\n");
    off += snprintf(src + off, sizeof(src) - off, "}\n");
    CBMFileResult *r = extract_cpp(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", ".m"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_times_equals) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Matrix {\n"
                                   "    Matrix& operator*=(float scalar) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Matrix m;\n"
                                   "    m *= 2.0f;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator*="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_shift_left_equals) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct BitField {\n"
                                   "    BitField& operator<<=(int bits) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    BitField bf;\n"
                                   "    bf <<= 3;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator<<="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_and_equals) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Mask {\n"
                                   "    Mask& operator&=(const Mask& other) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Mask a;\n"
                                   "    Mask b;\n"
                                   "    a &= b;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator&="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_call_gap_operator_or_equals) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Flags {\n"
                                   "    Flags& operator|=(const Flags& other) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Flags a;\n"
                                   "    Flags b;\n"
                                   "    a |= b;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator|="), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_auto_ref_from_method_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Data {\n"
                                   "    int value;\n"
                                   "    void modify() {}\n"
                                   "};\n"
                                   "\n"
                                   "struct Container {\n"
                                   "    Data data;\n"
                                   "    Data& get_data() { return data; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    auto& d = c.get_data();\n"
                                   "    d.modify();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_data"), 0);
    ASSERT_GTE(find_resolved(r, "test", "modify"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_auto_ptr_from_new) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto* w = new Widget();\n"
                                   "    w->draw();\n"
                                   "    delete w;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Widget.Widget"), 0);
    /* Widget has only an implicit destructor, so delete cannot resolve to a
     * concrete graph target. A declared ~Widget is covered by the dedicated
     * explicit-destructor test. */
    ASSERT_EQ(find_resolved(r, "test", "~Widget"), -1);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_auto_from_make_shared) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> struct shared_ptr {\n"
                    "    T* operator->() { return nullptr; }\n"
                    "    T& operator*() { static T t; return t; }\n"
                    "};\n"
                    "template<typename T> shared_ptr<T> make_shared() { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "struct Widget {\n"
                    "    void draw() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    auto ptr = std::make_shared<Widget>();\n"
                    "    ptr->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_multi_declarator_same_line) {
    CBMFileResult *r = extract_c("\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int a = 1, b = 2;\n"
                                 "    process(a);\n"
                                 "    process(b);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_struct_ptr_arrow_chain) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int value; };\n"
                                 "struct Outer { struct Inner* inner; };\n"
                                 "\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Inner i;\n"
                                 "    struct Outer o;\n"
                                 "    o.inner = &i;\n"
                                 "    process(o.inner->value);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_constexpr_variable) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(int x) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    constexpr int MAX = 100;\n"
                                   "    process(MAX);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_inline_variable) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace config {\n"
                                   "    constexpr int MAX_SIZE = 1024;\n"
                                   "}\n"
                                   "\n"
                                   "void process(int x) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    process(config::MAX_SIZE);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_string_view_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "struct string_view {\n"
                                   "    int size() { return 0; }\n"
                                   "    const char* data() { return \"\"; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void process(std::string_view sv) {\n"
                                   "    sv.size();\n"
                                   "    sv.data();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "process", "size"), 0);
    ASSERT_GTE(find_resolved(r, "process", "data"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_initializer_list_constructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void push_back(T val) {}\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.push_back(1);\n"
                                   "    int n = v.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_template_member_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct optional {\n"
                                   "    T value() { T t; return t; }\n"
                                   "    bool has_value() { return true; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "struct Config {\n"
                                   "    int level;\n"
                                   "    void apply() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::optional<Config> opt;\n"
                                   "    if (opt.has_value()) {\n"
                                   "        opt.value().apply();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "apply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_map_iterator_second) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename F, typename S> struct pair {\n"
                                   "    F first;\n"
                                   "    S second;\n"
                                   "};\n"
                                   "template<typename K, typename V> struct map {\n"
                                   "    pair<K,V>* begin() { return nullptr; }\n"
                                   "    pair<K,V>* end() { return nullptr; }\n"
                                   "    int size() { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "struct Handler {\n"
                                   "    void handle() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::map<int, Handler> handlers;\n"
                                   "    handlers.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_func_returning_pointer) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Widget {\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "Widget* create_widget() { return new Widget(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget* w = create_widget();\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create_widget"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_multiple_catch_same_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Error {\n"
                                   "public:\n"
                                   "    const char* what() { return \"err\"; }\n"
                                   "};\n"
                                   "\n"
                                   "class Warning {\n"
                                   "public:\n"
                                   "    int code() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void risky() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        risky();\n"
                                   "    } catch (Error& e) {\n"
                                   "        e.what();\n"
                                   "    } catch (Warning& w) {\n"
                                   "        w.code();\n"
                                   "    } catch (...) {\n"
                                   "        // catch-all\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "risky"), 0);
    ASSERT_GTE(find_resolved(r, "test", "what"), 0);
    ASSERT_GTE(find_resolved(r, "test", "code"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_method_call_in_ternary_branch) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Fast {\n"
                                   "    int compute() { return 1; }\n"
                                   "};\n"
                                   "struct Slow {\n"
                                   "    int compute() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void process(int x) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Fast f;\n"
                                   "    Slow s;\n"
                                   "    bool use_fast = true;\n"
                                   "    process(use_fast ? f.compute() : s.compute());\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    ASSERT_GT(count_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_nested_class_from_outer_scope) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Outer {\n"
                                   "    struct Inner {\n"
                                   "        void inner_method() {}\n"
                                   "    };\n"
                                   "    void outer_method() {\n"
                                   "        Inner i;\n"
                                   "        i.inner_method();\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "outer_method", "inner_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_volatile_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Register {\n"
                                   "    void write(int val) {}\n"
                                   "    int read() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Register reg;\n"
                                   "    reg.write(0xFF);\n"
                                   "    int val = reg.read();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "write"), 0);
    ASSERT_GTE(find_resolved(r, "test", "read"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_pattern_enum_switch_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "enum class State { Init, Running, Done };\n"
                                   "\n"
                                   "void on_init() {}\n"
                                   "void on_run() {}\n"
                                   "void on_done() {}\n"
                                   "\n"
                                   "void handle(State s) {\n"
                                   "    switch (s) {\n"
                                   "        case State::Init: on_init(); break;\n"
                                   "        case State::Running: on_run(); break;\n"
                                   "        case State::Done: on_done(); break;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "handle", "on_init"), 0);
    ASSERT_GTE(find_resolved(r, "handle", "on_run"), 0);
    ASSERT_GTE(find_resolved(r, "handle", "on_done"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix1_template_return_type_smart_ptr_factory) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T> struct unique_ptr {\n"
                                   "        T* operator->() { return nullptr; }\n"
                                   "        T& operator*() { static T t; return t; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Service { public: void start() {} };\n"
                                   "\n"
                                   "std::unique_ptr<Service> create_service() {\n"
                                   "    return std::unique_ptr<Service>();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto svc = create_service();\n"
                                   "    svc->start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create_service"), 0);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix1_template_return_type_vector_factory) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename T> struct vector {\n"
                    "        T* begin() { return nullptr; }\n"
                    "        T* end() { return nullptr; }\n"
                    "        int size() { return 0; }\n"
                    "    };\n"
                    "}\n"
                    "\n"
                    "struct Widget { void draw() {} };\n"
                    "\n"
                    "std::vector<Widget> get_widgets() { return std::vector<Widget>(); }\n"
                    "\n"
                    "void test() {\n"
                    "    auto widgets = get_widgets();\n"
                    "    widgets.size();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_widgets"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix1_template_return_type_map_factory) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<typename K, typename V> struct map {\n"
        "        int size() { return 0; }\n"
        "        V& operator[](const K& k) { static V v; return v; }\n"
        "    };\n"
        "    struct string { int length() { return 0; } };\n"
        "}\n"
        "\n"
        "std::map<std::string, int> load_config() { return std::map<std::string, int>(); }\n"
        "\n"
        "void test() {\n"
        "    auto cfg = load_config();\n"
        "    cfg.size();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "load_config"), 0);
    ASSERT_GTE(find_resolved(r, "test", "size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix1_template_return_type_shared_ptr) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename T> struct shared_ptr {\n"
                    "        T* operator->() { return nullptr; }\n"
                    "    };\n"
                    "}\n"
                    "\n"
                    "struct Logger { void log(const char* msg) {} };\n"
                    "\n"
                    "std::shared_ptr<Logger> get_logger() { return std::shared_ptr<Logger>(); }\n"
                    "\n"
                    "void test() {\n"
                    "    auto logger = get_logger();\n"
                    "    logger->log(\"hello\");\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_logger"), 0);
    ASSERT_GTE(find_resolved(r, "test", "log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix2_struct_field_access_simple) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Renderer { public: void render() {} };\n"
                                   "\n"
                                   "struct Config {\n"
                                   "    int width;\n"
                                   "    int height;\n"
                                   "    Renderer* renderer;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Renderer r;\n"
                                   "    Config cfg;\n"
                                   "    cfg.renderer = &r;\n"
                                   "    cfg.renderer->render();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "render"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix2_struct_field_access_pair_second) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename K, typename V>\n"
                                   "    struct pair {\n"
                                   "        K first;\n"
                                   "        V second;\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Foo { public: void bar() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::pair<int, Foo> p;\n"
                                   "    p.second.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    /* Formerly a KNOWN ISSUE: template field type resolution failed under
     * ASan due to a stack-pointer-to-registry lifetime bug, hidden by a
     * whole-function no_sanitize("address") on c_lsp_process_file and a
     * discarded assertion here. The suppression is removed and the branch's
     * C LSP registry rework resolved the lifetime; this now asserts the
     * resolution it always meant to. */
    ASSERT_GTE(find_resolved(r, "test", "bar"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix2_struct_field_access_cstruct) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int value; };\n"
                                 "struct Outer { struct Inner inner; };\n"
                                 "\n"
                                 "void process(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o;\n"
                                 "    process(o.inner.value);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix2_struct_field_access_nested_ptr_field) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Engine { void start() {} };\n"
                                   "struct Car {\n"
                                   "    Engine* engine;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Car c;\n"
                                   "    c.engine->start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix3_typedef_func_ptr_call) {
    CBMFileResult *r = extract_c("\n"
                                 "int real_func(int x) { return x * 2; }\n"
                                 "typedef int (*fn_t)(int);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    fn_t f = real_func;\n"
                                 "    f(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "real_func"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix3_direct_func_ptr_assign) {
    CBMFileResult *r = extract_c("\n"
                                 "int compute(int x) { return x + 1; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int (*fp)(int) = compute;\n"
                                 "    fp(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix4_forward_decl_return_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "Widget* make_a();\n"
                                   "Widget* make_b();\n"
                                   "\n"
                                   "void test(bool flag) {\n"
                                   "    auto* w = flag ? make_a() : make_b();\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix4_forward_decl_simple_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Result { void process() {} };\n"
                                   "\n"
                                   "Result compute();\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto r = compute();\n"
                                   "    r.process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "compute"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix4_cforward_decl) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "struct Point make_point(int x, int y);\n"
                                 "\n"
                                 "void process(int v) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Point p = make_point(1, 2);\n"
                                 "    process(p.x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix5_user_defined_literal) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Duration { public: int seconds() { return 0; } };\n"
                    "Duration operator\"\" _s(unsigned long long val) { return Duration(); }\n"
                    "\n"
                    "void test() {\n"
                    "    auto d = 5_s;\n"
                    "    d.seconds();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "seconds"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix5_user_defined_literal_string) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class UpperString { public: int length() { return 0; } };\n"
                                   "UpperString operator\"\" _upper(const char* s, unsigned long "
                                   "len) { return UpperString(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto u = \"hello\"_upper;\n"
                                   "    u.length();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_auto_from_ternary) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "Widget* make_a() { return new Widget(); }\n"
                                   "Widget* make_b() { return new Widget(); }\n"
                                   "\n"
                                   "void test(bool flag) {\n"
                                   "    auto* w = flag ? make_a() : make_b();\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_auto_from_static_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger {\n"
                                   "public:\n"
                                   "    void info(const char* msg) {}\n"
                                   "    static Logger create() { return Logger(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto logger = Logger::create();\n"
                                   "    logger.info(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Logger.info"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_auto_from_subscript) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Item { public: void process() {} };\n"
                                   "\n"
                                   "namespace std {\n"
                                   "    template<class T> class vector {\n"
                                   "    public:\n"
                                   "        T& operator[](int i) { return *(T*)0; }\n"
                                   "        int size() { return 0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Item> items;\n"
                                   "    auto& elem = items[0];\n"
                                   "    elem.process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Item.process");
    {
        int idx = find_resolved(r, "test", "Item.process");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_auto_from_method_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config { public: bool validate() { return true; } };\n"
                                   "class Server {\n"
                                   "public:\n"
                                   "    Config get_config() { return Config(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Server s;\n"
                                   "    auto cfg = s.get_config();\n"
                                   "    cfg.validate();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Config.validate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_auto_from_chained_method_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class C { public: void run() {} };\n"
                                   "class B { public: C getC() { return C(); } };\n"
                                   "class A { public: B getB() { return B(); } };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    A a;\n"
                                   "    auto x = a.getB().getC();\n"
                                   "    x.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "C.run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_reassigned_variable) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget* w = nullptr;\n"
                                   "    w = new Widget();\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_multiple_vars_from_same_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "    void hide() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget a;\n"
                                   "    Widget b;\n"
                                   "    a.draw();\n"
                                   "    b.hide();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Widget.hide"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_derived_object_calls_base_method) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Base { public: void base_method() {} };\n"
                    "class Derived : public Base { public: void derived_method() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    Derived d;\n"
                    "    d.base_method();\n"
                    "    d.derived_method();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "base_method"), 0);
    ASSERT_GTE(find_resolved(r, "test", "derived_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_base_pointer_to_derived) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Base { public: virtual void run() {} };\n"
                    "class Derived : public Base { public: void run() override {} };\n"
                    "\n"
                    "void test() {\n"
                    "    Base* b = new Derived();\n"
                    "    b->run();\n"
                    "    delete b;\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_multiple_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Drawable { public: void draw() {} };\n"
                                   "class Clickable { public: void click() {} };\n"
                                   "class Widget : public Drawable, public Clickable {};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.draw();\n"
                                   "    w.click();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "click"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_vector_push_back_and_iterate) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Task { public: void execute() {} };\n"
                                   "\n"
                                   "namespace std {\n"
                                   "    template<class T> class vector {\n"
                                   "    public:\n"
                                   "        void push_back(const T& val) {}\n"
                                   "        T* begin() { return (T*)0; }\n"
                                   "        T* end() { return (T*)0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Task> tasks;\n"
                                   "    Task t;\n"
                                   "    tasks.push_back(t);\n"
                                   "    for (auto& task : tasks) {\n"
                                   "        task.execute();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    (void)find_resolved(r, "test", "Task.execute");
    {
        int idx = find_resolved(r, "test", "Task.execute");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_map_insert_and_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Handler { public: void handle() {} };\n"
                                   "\n"
                                   "namespace std {\n"
                                   "    template<class K, class V> class map {\n"
                                   "    public:\n"
                                   "        V& operator[](const K& key) { return *(V*)0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::map<int, Handler> handlers;\n"
                                   "    handlers[1].handle();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Handler.handle");
    {
        int idx = find_resolved(r, "test", "Handler.handle");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_shared_ptr_method_call) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<class T> class shared_ptr {\n"
                    "    public:\n"
                    "        T* operator->() { return (T*)0; }\n"
                    "        T& operator*() { return *(T*)0; }\n"
                    "    };\n"
                    "    template<class T, class... Args>\n"
                    "    shared_ptr<T> make_shared(Args... a) { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Service { public: void start() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    std::shared_ptr<Service> svc = std::make_shared<Service>();\n"
                    "    svc->start();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Service.start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_optional_value_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<class T> class optional {\n"
                                   "    public:\n"
                                   "        T& value() { return *(T*)0; }\n"
                                   "        T* operator->() { return (T*)0; }\n"
                                   "        T& operator*() { return *(T*)0; }\n"
                                   "        bool has_value() { return true; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Config { public: int port() { return 0; } };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::optional<Config> cfg;\n"
                                   "    if (cfg.has_value()) {\n"
                                   "        cfg.value().port();\n"
                                   "        cfg->port();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_value"), 0);
    (void)find_resolved(r, "test", "Config.port");
    {
        int idx = find_resolved(r, "test", "Config.port");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_method_call_on_parameter) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void process(Widget& w) {\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "process", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_method_call_on_const_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void show() const {} };\n"
                                   "\n"
                                   "void display(const Widget& w) {\n"
                                   "    w.show();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "display", "Widget.show"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_method_call_on_pointer_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void process(Widget* w) {\n"
                                   "    w->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "process", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_return_value_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "Widget get_widget() { return Widget(); }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    get_widget().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_struct_ptr_param) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Widget {\n"
                                 "    int value;\n"
                                 "    void (*on_click)(void);\n"
                                 "};\n"
                                 "\n"
                                 "int get_value(struct Widget* w) {\n"
                                 "    return w->value;\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_func_ptr_in_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Operations {\n"
                                 "    int (*init)(void);\n"
                                 "    void (*cleanup)(void);\n"
                                 "};\n"
                                 "\n"
                                 "int real_init(void) { return 0; }\n"
                                 "void real_cleanup(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Operations ops;\n"
                                 "    ops.init = real_init;\n"
                                 "    ops.cleanup = real_cleanup;\n"
                                 "    ops.init();\n"
                                 "    ops.cleanup();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(count_resolved(r, "test", ""), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_callback_param) {
    CBMFileResult *r = extract_c("\n"
                                 "void process_item(int x) {}\n"
                                 "\n"
                                 "void foreach(void (*cb)(int), int count) {\n"
                                 "    for (int i = 0; i < count; i++) cb(i);\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    foreach(process_item, 10);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "foreach"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_static_func) {
    CBMFileResult *r = extract_c("\n"
                                 "static int helper(int x) { return x + 1; }\n"
                                 "\n"
                                 "int test(int x) {\n"
                                 "    return helper(x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_nested_struct_access) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "struct Rect { struct Point origin; struct Point size; };\n"
                                 "\n"
                                 "int area(struct Rect* r) {\n"
                                 "    return r->size.x * r->size.y;\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_c_enum_switch) {
    CBMFileResult *r = extract_c("\n"
                                 "enum State { INIT, RUNNING, DONE };\n"
                                 "\n"
                                 "void on_init(void) {}\n"
                                 "void on_run(void) {}\n"
                                 "void on_done(void) {}\n"
                                 "\n"
                                 "void dispatch(enum State s) {\n"
                                 "    switch(s) {\n"
                                 "        case INIT: on_init(); break;\n"
                                 "        case RUNNING: on_run(); break;\n"
                                 "        case DONE: on_done(); break;\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "dispatch", "on_init"), 0);
    ASSERT_GTE(find_resolved(r, "dispatch", "on_run"), 0);
    ASSERT_GTE(find_resolved(r, "dispatch", "on_done"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_simple_template_instantiation) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    T& get() { return *(T*)0; }\n"
                                   "    void add(const T& val) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container<Widget> c;\n"
                                   "    c.add(Widget());\n"
                                   "    c.get().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "add"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_template_with_multiple_params) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Key { public: int hash() { return 0; } };\n"
                                   "class Value { public: void process() {} };\n"
                                   "\n"
                                   "template<typename A, typename B>\n"
                                   "class Pair {\n"
                                   "public:\n"
                                   "    A& first() { return *(A*)0; }\n"
                                   "    B& second() { return *(B*)0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Pair<Key, Value> p;\n"
                                   "    p.first().hash();\n"
                                   "    p.second().process();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Key.hash");
    (void)find_resolved(r, "test", "Value.process");
    {
        int idx = find_resolved(r, "test", "Key.hash");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    {
        int idx = find_resolved(r, "test", "Value.process");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_nested_template_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<class T> class shared_ptr {\n"
                                   "    public:\n"
                                   "        T* operator->() { return (T*)0; }\n"
                                   "    };\n"
                                   "    template<class T> class vector {\n"
                                   "    public:\n"
                                   "        T& operator[](int i) { return *(T*)0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<std::shared_ptr<Widget>> widgets;\n"
                                   "    widgets[0]->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_namespace_function) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace utils {\n"
                                   "    class Logger { public: void log(const char* msg) {} };\n"
                                   "    Logger create_logger() { return Logger(); }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto logger = utils::create_logger();\n"
                                   "    logger.log(\"test\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create_logger"), 0);
    (void)find_resolved(r, "test", "Logger.log");
    {
        int idx = find_resolved(r, "test", "Logger.log");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_nested_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace a { namespace b {\n"
                                   "    class Processor { public: void run() {} };\n"
                                   "}}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    a::b::Processor p;\n"
                                   "    p.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_using_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace utils {\n"
                                   "    void helper() {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    utils::helper();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_operator_plus_member_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vec {\n"
                                   "public:\n"
                                   "    Vec operator+(const Vec& other) { return Vec(); }\n"
                                   "    float length() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec a, b;\n"
                                   "    Vec c = a + b;\n"
                                   "    c.length();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_stream_operator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class OStream {\n"
                                   "public:\n"
                                   "    OStream& operator<<(const char* s) { return *this; }\n"
                                   "    OStream& operator<<(int n) { return *this; }\n"
                                   "};\n"
                                   "\n"
                                   "OStream cout;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    cout << \"value: \" << 42;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "operator<<");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_explicit_constructor_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    Widget(int size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w(42);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_brace_init_constructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    Widget(int size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w{42};\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_temporary_object_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    Widget(int size) {}\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget(42).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_lambda_capture_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    auto fn = [&w]() { w.draw(); };\n"
                                   "    fn();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "", "Widget.draw");
    {
        int idx = find_resolved(r, "", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_lambda_return_type_used) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto fn = []() -> Widget { return Widget(); };\n"
                                   "    fn().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    {
        int idx = find_resolved(r, "test", "Widget.draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_catch_exception_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class MyException {\n"
                                   "public:\n"
                                   "    const char* what() { return \"error\"; }\n"
                                   "    int code() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "void might_throw();\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        might_throw();\n"
                                   "    } catch (MyException& e) {\n"
                                   "        e.what();\n"
                                   "        e.code();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "might_throw"), 0);
    (void)find_resolved(r, "test", "what");
    {
        int idx = find_resolved(r, "test", "what");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_static_member_function) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Factory {\n"
                                   "public:\n"
                                   "    static Factory create() { return Factory(); }\n"
                                   "    void produce() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Factory f = Factory::create();\n"
                                   "    f.produce();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Factory.produce"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_enum_class_used_in_switch) {
    CBMFileResult *r = extract_cpp("\n"
                                   "enum class Color { Red, Green, Blue };\n"
                                   "\n"
                                   "void paint_red() {}\n"
                                   "void paint_green() {}\n"
                                   "void paint_blue() {}\n"
                                   "\n"
                                   "void paint(Color c) {\n"
                                   "    switch(c) {\n"
                                   "        case Color::Red: paint_red(); break;\n"
                                   "        case Color::Green: paint_green(); break;\n"
                                   "        case Color::Blue: paint_blue(); break;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "paint", "paint_red"), 0);
    ASSERT_GTE(find_resolved(r, "paint", "paint_green"), 0);
    ASSERT_GTE(find_resolved(r, "paint", "paint_blue"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_builder_pattern) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class App { public: void run() {} };\n"
                                   "\n"
                                   "class Builder {\n"
                                   "public:\n"
                                   "    Builder& setName(const char* name) { return *this; }\n"
                                   "    Builder& setPort(int port) { return *this; }\n"
                                   "    App build() { return App(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder b;\n"
                                   "    b.setName(\"test\").setPort(8080).build().run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "setName"), 0);
    (void)find_resolved(r, "test", "App.run");
    {
        int idx = find_resolved(r, "test", "App.run");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_method_chaining_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Query {\n"
                                   "public:\n"
                                   "    Query& where(const char* clause) { return *this; }\n"
                                   "    Query& orderBy(const char* col) { return *this; }\n"
                                   "    Query& limit(int n) { return *this; }\n"
                                   "    void execute() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Query q;\n"
                                   "    q.where(\"x > 1\").orderBy(\"y\").limit(10).execute();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "where"), 0);
    ASSERT_GTE(find_resolved(r, "test", "orderBy"), 0);
    ASSERT_GTE(find_resolved(r, "test", "limit"), 0);
    ASSERT_GTE(find_resolved(r, "test", "execute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_raiilock_guard) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Mutex { public: void lock() {} void unlock() {} };\n"
                                   "\n"
                                   "template<class M>\n"
                                   "class LockGuard {\n"
                                   "public:\n"
                                   "    LockGuard(M& m) {}\n"
                                   "    ~LockGuard() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Mutex m;\n"
                                   "    LockGuard<Mutex> guard(m);\n"
                                   "    m.lock();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "lock"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_typedef_class) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class RealWidget { public: void draw() {} };\n"
                                   "typedef RealWidget Widget;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    {
        int idx = find_resolved(r, "test", "draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_using_alias) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class RealWidget { public: void draw() {} };\n"
                                   "using Widget = RealWidget;\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    {
        int idx = find_resolved(r, "test", "draw");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_using_template_alias) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<class T> class vector {\n"
                                   "    public:\n"
                                   "        void push_back(const T& val) {}\n"
                                   "        int size() { return 0; }\n"
                                   "    };\n"
                                   "}\n"
                                   "\n"
                                   "template<class T> using Vec = std::vector<T>;\n"
                                   "\n"
                                   "class Item { public: void process() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec<Item> items;\n"
                                   "    items.push_back(Item());\n"
                                   "    items.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "push_back");
    {
        int idx = find_resolved(r, "test", "push_back");
        if (idx >= 0)
            ASSERT_STR_NEQ(r->resolved_calls.items[idx].strategy, "lsp_unresolved");
    }
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_if_null_check) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test(Widget* w) {\n"
                                   "    if (w) {\n"
                                   "        w->draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_try_catch_finally) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class DB {\n"
                                   "public:\n"
                                   "    void connect() {}\n"
                                   "    void query(const char* sql) {}\n"
                                   "    void disconnect() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    DB db;\n"
                                   "    try {\n"
                                   "        db.connect();\n"
                                   "        db.query(\"SELECT 1\");\n"
                                   "    } catch (...) {\n"
                                   "        db.disconnect();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "connect"), 0);
    ASSERT_GTE(find_resolved(r, "test", "query"), 0);
    ASSERT_GTE(find_resolved(r, "test", "disconnect"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_method_call_in_for_init) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Item { public: void process() {} };\n"
                                   "\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Item* begin() { return (Item*)0; }\n"
                                   "    Item* end() { return (Item*)0; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    c.begin();\n"
                                   "    c.end();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "end"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_nested_method_call_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Provider { public: int get_value() { return 0; } };\n"
                                   "class Consumer { public: void process(int val) {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Provider p;\n"
                                   "    Consumer c;\n"
                                   "    c.process(p.get_value());\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_value"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_gap_v2_conditional_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void show() {}\n"
                                   "    void hide() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test(bool visible) {\n"
                                   "    Widget w;\n"
                                   "    if (visible) w.show();\n"
                                   "    else w.hide();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.show"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Widget.hide"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix_cstruct_func_ptr_chain_call) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef void (*callback_fn)(int);\n"
                                 "struct Handler {\n"
                                 "    callback_fn on_event;\n"
                                 "};\n"
                                 "struct Manager {\n"
                                 "    struct Handler handler;\n"
                                 "};\n"
                                 "void my_callback(int x) {}\n"
                                 "void test() {\n"
                                 "    struct Manager m;\n"
                                 "    m.handler.on_event(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "on_event");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix_cast_chained_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Base { public: virtual void foo() {} };\n"
                                   "class Derived : public Base { public: void bar() {} };\n"
                                   "void test() {\n"
                                   "    Base* b = new Base();\n"
                                   "    Derived* d = dynamic_cast<Derived*>(b);\n"
                                   "    d->bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Derived.bar");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix_catch_by_value) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Error { public: const char* msg() { return \"\"; } };\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        // ...\n"
                                   "    } catch (Error e) {\n"
                                   "        e.msg();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Error.msg"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix_subscript_on_auto_var) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    T& operator[](int index);\n"
                                   "    void push_back(const T& val);\n"
                                   "};\n"
                                   "class Item { public: void use() {} };\n"
                                   "void test() {\n"
                                   "    vector<Item> items;\n"
                                   "    items[0].use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Item.use");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_fix_lambda_capture_this) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "    void process() {\n"
                                   "        auto fn = [this]() {\n"
                                   "            draw();\n"
                                   "        };\n"
                                   "    }\n"
                                   "};\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "process", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_pair) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename K, typename V>\n"
                                   "struct pair { K first; V second; };\n"
                                   "class Foo { public: void bar() {} };\n"
                                   "void test() {\n"
                                   "    pair<int, Foo> p;\n"
                                   "    auto [x, y] = p;\n"
                                   "    y.bar();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Foo.bar");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_struct) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "struct Result { int code; Widget widget; };\n"
                                   "void test() {\n"
                                   "    Result r;\n"
                                   "    auto [c, w] = r;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_array) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Foo { public: void run() {} };\n"
                                   "void test() {\n"
                                   "    Foo arr[3];\n"
                                   "    auto [a, b, c] = arr;\n"
                                   "    a.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Foo.run");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_const) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config { public: void load() {} };\n"
                                   "struct Settings { int level; Config config; };\n"
                                   "void test() {\n"
                                   "    Settings s;\n"
                                   "    const auto& [l, cfg] = s;\n"
                                   "    cfg.load();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Config.load");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_map) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename K, typename V> class map {\n"
                                   "public:\n"
                                   "    struct pair { K first; V second; };\n"
                                   "    class iterator { public: pair& operator*(); };\n"
                                   "    iterator begin();\n"
                                   "    iterator end();\n"
                                   "};\n"
                                   "class Handler { public: void handle() {} };\n"
                                   "void test() {\n"
                                   "    map<int, Handler> m;\n"
                                   "    for (auto& [key, handler] : m) {\n"
                                   "        handler.handle();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Handler.handle");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_nested) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename A, typename B>\n"
                                   "struct pair { A first; B second; };\n"
                                   "class Logger { public: void log() {} };\n"
                                   "void test() {\n"
                                   "    pair<int, Logger> inner;\n"
                                   "    pair<bool, pair<int, Logger>> outer;\n"
                                   "    auto [flag, p] = outer;\n"
                                   "    p.second.log();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Logger.log");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_tuple) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args> class tuple {};\n"
                                   "    template<int N, typename T> auto get(T& t);\n"
                                   "}\n"
                                   "class Widget { public: void show() {} };\n"
                                   "void test() {\n"
                                   "    std::tuple<int, Widget, double> tup;\n"
                                   "    auto [a, w, d] = tup;\n"
                                   "    w.show();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.show");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_structured_binding_in_if) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct Result { bool ok; int value; };\n"
                                   "Result getResult();\n"
                                   "void process(int x) {}\n"
                                   "void test() {\n"
                                   "    if (auto [ok, val] = getResult(); ok) {\n"
                                   "        process(val);\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "getResult"), 0);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_if_init_simple) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Lock { public: bool locked() { return true; } };\n"
                                   "Lock acquire();\n"
                                   "void test() {\n"
                                   "    if (Lock l = acquire(); l.locked()) {\n"
                                   "        // do work\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "acquire"), 0);
    (void)find_resolved(r, "test", "Lock.locked");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_if_init_with_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Database { public: int query() { return 0; } };\n"
                                   "void test() {\n"
                                   "    Database db;\n"
                                   "    if (int result = db.query(); result > 0) {\n"
                                   "        // process\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Database.query"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_switch_init) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Parser { public: int parse() { return 0; } };\n"
                                   "void handle_a() {}\n"
                                   "void handle_b() {}\n"
                                   "void test() {\n"
                                   "    Parser p;\n"
                                   "    switch (int code = p.parse(); code) {\n"
                                   "        case 1: handle_a(); break;\n"
                                   "        case 2: handle_b(); break;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Parser.parse"), 0);
    ASSERT_GTE(find_resolved(r, "test", "handle_a"), 0);
    ASSERT_GTE(find_resolved(r, "test", "handle_b"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_if_init_lock) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class mutex { public: void lock() {} void unlock() {} };\n"
                                   "class lock_guard {\n"
                                   "public:\n"
                                   "    lock_guard(mutex& m) {}\n"
                                   "};\n"
                                   "class SharedState { public: int read() { return 0; } };\n"
                                   "void test() {\n"
                                   "    mutex mtx;\n"
                                   "    SharedState state;\n"
                                   "    if (lock_guard lg(mtx); true) {\n"
                                   "        state.read();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "SharedState.read"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_fold_expr_sum) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Args>\n"
                                   "auto sum(Args... args) {\n"
                                   "    return (args + ...);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    sum(1, 2, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sum"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_fold_expr_binary) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Args>\n"
                                   "auto multiply(Args... args) {\n"
                                   "    return (args * ... * 1);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    multiply(2, 3, 4);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "multiply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_fold_expr_comma) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(int x) {}\n"
                                   "template<typename... Args>\n"
                                   "void call_all(Args... args) {\n"
                                   "    (process(args), ...);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    call_all(1, 2, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "call_all"), 0);
    ASSERT_GTE(find_resolved(r, "call_all", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_fold_expr_logical) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Args>\n"
                                   "bool all_true(Args... args) {\n"
                                   "    return (args && ...);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    all_true(true, true, false);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "all_true"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctadvector) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    void push_back(const T& val);\n"
                                   "    T& front();\n"
                                   "};\n"
                                   "class Item { public: void use() {} };\n"
                                   "void test() {\n"
                                   "    vector<Item> v;\n"
                                   "    v.push_back(Item());\n"
                                   "    v.front().use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    (void)find_resolved(r, "test", "Item.use");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctadpair) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename A, typename B>\n"
                                   "struct pair {\n"
                                   "    A first;\n"
                                   "    B second;\n"
                                   "    pair(A a, B b) : first(a), second(b) {}\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    pair p(42, Widget());\n"
                                   "    p.second.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctadoptional) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    optional(T val);\n"
                                   "    T& value();\n"
                                   "    bool has_value();\n"
                                   "};\n"
                                   "class Config { public: void load() {} };\n"
                                   "void test() {\n"
                                   "    optional<Config> opt(Config{});\n"
                                   "    opt.value().load();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Config.load");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctadtuple) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args> class tuple {\n"
                                   "    public:\n"
                                   "        tuple(Args... args);\n"
                                   "    };\n"
                                   "}\n"
                                   "class Logger { public: void log() {} };\n"
                                   "void test() {\n"
                                   "    std::tuple t(1, 2.0, Logger());\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctaduser_defined) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Container(T val);\n"
                                   "    T& get();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    Container c(Widget{});\n"
                                   "    c.get().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_ctadlock_guard) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class mutex { public: void lock() {} void unlock() {} };\n"
                                   "template<typename M>\n"
                                   "class lock_guard {\n"
                                   "public:\n"
                                   "    lock_guard(M& m);\n"
                                   "    ~lock_guard();\n"
                                   "};\n"
                                   "void test() {\n"
                                   "    mutex m;\n"
                                   "    lock_guard lg(m);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_value) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    T& value();\n"
                                   "    bool has_value();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    opt.value().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    T* operator->();\n"
                                   "    bool has_value();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    opt->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    T& operator*();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    (*opt).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_has_value) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    bool has_value();\n"
                                   "    T& value();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    if (opt.has_value()) {\n"
                                   "        opt.value().draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "has_value"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_variant_get) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Types> class variant {};\n"
                                   "    template<typename T, typename V> T& get(V& v);\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    std::variant<int, Widget> v;\n"
                                   "    std::get<Widget>(v).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_variant_visit) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename... Types> class variant {};\n"
                    "    template<typename Visitor, typename V> auto visit(Visitor&& vis, V&& v);\n"
                    "}\n"
                    "class Widget { public: void draw() {} };\n"
                    "void handle(int x) {}\n"
                    "void handle(Widget w) { w.draw(); }\n"
                    "void test() {\n"
                    "    std::variant<int, Widget> v;\n"
                    "    std::visit([](auto& val) {}, v);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_any_any_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    class any {};\n"
                                   "    template<typename T> T any_cast(any& a);\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    std::any a;\n"
                                   "    std::any_cast<Widget>(a).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_value_or) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    T value_or(T default_val);\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    opt.value_or(Widget()).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_and_then) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    template<typename F> auto and_then(F f);\n"
                                   "    T& value();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    optional<Widget> opt;\n"
                                   "    opt.value().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_optional_transform) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    template<typename F> auto transform(F f);\n"
                                   "    T& value();\n"
                                   "};\n"
                                   "void test() {\n"
                                   "    optional<int> opt;\n"
                                   "    opt.value();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "value"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_if_constexpr_body) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class IntHandler { public: void handle_int() {} };\n"
                                   "class FloatHandler { public: void handle_float() {} };\n"
                                   "template<typename T>\n"
                                   "void process(T val) {\n"
                                   "    if constexpr (sizeof(T) == 4) {\n"
                                   "        IntHandler h;\n"
                                   "        h.handle_int();\n"
                                   "    } else {\n"
                                   "        FloatHandler h;\n"
                                   "        h.handle_float();\n"
                                   "    }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    process(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    ASSERT_GTE(find_resolved(r, "process", "IntHandler.handle_int"), 0);
    ASSERT_GTE(find_resolved(r, "process", "FloatHandler.handle_float"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_inline_variable) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config {\n"
                                   "public:\n"
                                   "    static inline int max_retries = 3;\n"
                                   "    void apply() {}\n"
                                   "};\n"
                                   "void test() {\n"
                                   "    Config c;\n"
                                   "    c.apply();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Config.apply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_nested_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace a::b::c {\n"
                                   "    class Widget { public: void draw() {} };\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    a::b::c::Widget w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Widget.draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_constexpr_if) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Handler { public: void handle() {} };\n"
                                   "template<bool B>\n"
                                   "void dispatch() {\n"
                                   "    if constexpr (B) {\n"
                                   "        Handler h;\n"
                                   "        h.handle();\n"
                                   "    }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    dispatch<true>();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "dispatch"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_string_view) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    class string_view {\n"
                                   "    public:\n"
                                   "        int size();\n"
                                   "        const char* data();\n"
                                   "        string_view substr(int pos, int count);\n"
                                   "    };\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::string_view sv;\n"
                                   "    sv.size();\n"
                                   "    sv.substr(0, 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "string_view.size"), 0);
    ASSERT_GTE(find_resolved(r, "test", "string_view.substr"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_filesystem_path) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace filesystem {\n"
                                   "    class path {\n"
                                   "    public:\n"
                                   "        path parent_path();\n"
                                   "        path filename();\n"
                                   "        bool exists();\n"
                                   "    };\n"
                                   "}}\n"
                                   "void test() {\n"
                                   "    std::filesystem::path p;\n"
                                   "    p.parent_path();\n"
                                   "    p.filename();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "path.parent_path"), 0);
    ASSERT_GTE(find_resolved(r, "test", "path.filename"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_user_defined_literal) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Duration { public: int seconds() { return 0; } };\n"
                    "Duration operator\"\"_s(unsigned long long val) { return Duration(); }\n"
                    "void test() {\n"
                    "    auto d = 42_s;\n"
                    "    d.seconds();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Duration.seconds");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_class_template_deduction) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Wrapper {\n"
                                   "public:\n"
                                   "    Wrapper(T val);\n"
                                   "    T& get();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    Wrapper w(Widget{});\n"
                                   "    w.get().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_apply_tuple) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename... Args> class tuple {};\n"
                    "    template<typename F, typename Tuple> auto apply(F&& f, Tuple&& t);\n"
                    "}\n"
                    "void process(int a, double b) {}\n"
                    "void test() {\n"
                    "    std::tuple<int, double> args;\n"
                    "    std::apply(process, args);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "apply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp17_invoke_result) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename F, typename... Args>\n"
                                   "    auto invoke(F&& f, Args&&... args);\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void do_draw(Widget& w) { w.draw(); }\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    std::invoke(do_draw, w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "invoke"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_constrained_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "template<typename T>\n"
                                   "concept Drawable = requires(T t) { t.draw(); };\n"
                                   "template<Drawable T>\n"
                                   "void render(T& obj) {\n"
                                   "    obj.draw();\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    render(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "render"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_requires_clause) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger { public: void log() {} };\n"
                                   "template<typename T>\n"
                                   "void process(T& obj) requires requires { obj.log(); } {\n"
                                   "    obj.log();\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    Logger l;\n"
                                   "    process(l);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_auto_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Processor { public: void run() {} };\n"
                                   "void handle(auto& obj) {\n"
                                   "    obj.run();\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    Processor p;\n"
                                   "    handle(p);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_nested) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "template<typename T>\n"
                    "concept Hashable = requires(T a) {\n"
                    "    { a.hash() } -> int;\n"
                    "};\n"
                    "template<typename T>\n"
                    "concept Identifiable = Hashable<T> && requires(T a) {\n"
                    "    { a.id() } -> int;\n"
                    "};\n"
                    "class Entity { public: int hash() { return 0; } int id() { return 0; } };\n"
                    "void test() {\n"
                    "    Entity e;\n"
                    "    e.hash();\n"
                    "    e.id();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Entity.hash"), 0);
    ASSERT_GTE(find_resolved(r, "test", "Entity.id"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_conjunction) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> concept A = true;\n"
                                   "template<typename T> concept B = true;\n"
                                   "template<typename T> requires A<T> && B<T>\n"
                                   "void constrained(T& val) {}\n"
                                   "void test() {\n"
                                   "    int x = 5;\n"
                                   "    constrained(x);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "constrained"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_subsumption) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> concept Base = true;\n"
                                   "template<typename T> concept Derived = Base<T> && true;\n"
                                   "template<Base T> void f(T val) {}\n"
                                   "template<Derived T> void f(T val) {}\n"
                                   "void test() {\n"
                                   "    f(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "f"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_concept_on_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> concept Numeric = true;\n"
                                   "class Calculator {\n"
                                   "public:\n"
                                   "    template<Numeric T> T add(T a, T b) { return a + b; }\n"
                                   "};\n"
                                   "void test() {\n"
                                   "    Calculator c;\n"
                                   "    c.add(1, 2);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Calculator.add"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_requires_expression) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "template<typename T>\n"
                                   "bool can_draw() {\n"
                                   "    return requires(T t) { t.draw(); };\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    can_draw<Widget>();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "can_draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_co_await_expr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Task {\n"
                                   "public:\n"
                                   "    T result;\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "Task<Widget> get_widget();\n"
                                   "void test() {\n"
                                   "    auto w = co_await get_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_widget"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_co_yield_expr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class generator {};\n"
                                   "void process(int x) {}\n"
                                   "generator<int> generate() {\n"
                                   "    co_yield 42;\n"
                                   "    process(10);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    generate();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "generate"), 0);
    ASSERT_GTE(find_resolved(r, "generate", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_co_return_expr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class Task {};\n"
                                   "class Widget { public: void prepare() {} };\n"
                                   "Task<Widget> make_widget() {\n"
                                   "    Widget w;\n"
                                   "    w.prepare();\n"
                                   "    co_return w;\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    make_widget();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_widget"), 0);
    ASSERT_GTE(find_resolved(r, "make_widget", "Widget.prepare"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_coroutine_handle) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename P = void>\n"
                                   "    class coroutine_handle {\n"
                                   "    public:\n"
                                   "        void resume();\n"
                                   "        bool done();\n"
                                   "        void destroy();\n"
                                   "    };\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::coroutine_handle<> h;\n"
                                   "    h.resume();\n"
                                   "    h.done();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "coroutine_handle.resume"), 0);
    ASSERT_GTE(find_resolved(r, "test", "coroutine_handle.done"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_task) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Task {\n"
                                   "public:\n"
                                   "    bool await_ready();\n"
                                   "    void await_suspend();\n"
                                   "    T await_resume();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    Task<Widget> t;\n"
                                   "    t.await_ready();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Task.await_ready"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_coroutine_body_calls) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Logger { public: void log() {} };\n"
                                   "template<typename T> class Task {};\n"
                                   "Task<void> async_work() {\n"
                                   "    Logger l;\n"
                                   "    l.log();\n"
                                   "    co_return;\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    async_work();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "async_work"), 0);
    ASSERT_GTE(find_resolved(r, "async_work", "Logger.log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_generator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class generator {\n"
                                   "public:\n"
                                   "    class iterator {\n"
                                   "    public:\n"
                                   "        T& operator*();\n"
                                   "        iterator& operator++();\n"
                                   "    };\n"
                                   "    iterator begin();\n"
                                   "    iterator end();\n"
                                   "};\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "generator<Widget> all_widgets() {\n"
                                   "    co_yield Widget();\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    for (auto& w : all_widgets()) {\n"
                                   "        w.draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "all_widgets"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_nested_co_await) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T> class Task {};\n"
                                   "class Database { public: void query() {} };\n"
                                   "Task<Database> connect();\n"
                                   "Task<void> process();\n"
                                   "Task<void> main_task() {\n"
                                   "    auto db = co_await connect();\n"
                                   "    db.query();\n"
                                   "    co_await process();\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    main_task();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "main_task"), 0);
    ASSERT_GTE(find_resolved(r, "main_task", "connect"), 0);
    (void)find_resolved(r, "main_task", "Database.query");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_ranges_pipeline) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std { namespace views {\n"
                    "    template<typename F> auto transform(F f);\n"
                    "    template<typename P> auto filter(P p);\n"
                    "}}\n"
                    "namespace std { namespace ranges {\n"
                    "    template<typename R, typename F> auto transform(R&& r, F f);\n"
                    "}}\n"
                    "class Widget { public: int value() { return 0; } };\n"
                    "void test() {\n"
                    "    Widget widgets[10];\n"
                    "    // Pipeline syntax uses | operator\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_ranges_for_each) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std { namespace ranges {\n"
                    "    template<typename R, typename F> void for_each(R&& r, F f);\n"
                    "}}\n"
                    "void process(int x) {}\n"
                    "void test() {\n"
                    "    int arr[] = {1, 2, 3};\n"
                    "    std::ranges::for_each(arr, process);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "for_each"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_views_transform) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace views {\n"
                                   "    template<typename F> auto transform(F f);\n"
                                   "}}\n"
                                   "int double_it(int x) { return x * 2; }\n"
                                   "void test() {\n"
                                   "    std::views::transform(double_it);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "transform"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_views_filter) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace views {\n"
                                   "    template<typename P> auto filter(P pred);\n"
                                   "}}\n"
                                   "bool is_even(int x) { return x % 2 == 0; }\n"
                                   "void test() {\n"
                                   "    std::views::filter(is_even);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "filter"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_ranges_sort) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace ranges {\n"
                                   "    template<typename R> void sort(R&& r);\n"
                                   "}}\n"
                                   "void test() {\n"
                                   "    int arr[] = {3, 1, 2};\n"
                                   "    std::ranges::sort(arr);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_views_take) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace views {\n"
                                   "    auto take(int n);\n"
                                   "}}\n"
                                   "void test() {\n"
                                   "    std::views::take(5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "take"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_ranges_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std { namespace ranges {\n"
                                   "    template<typename R> auto begin(R&& r);\n"
                                   "    template<typename R> auto end(R&& r);\n"
                                   "}}\n"
                                   "void test() {\n"
                                   "    int arr[] = {1, 2, 3};\n"
                                   "    std::ranges::begin(arr);\n"
                                   "    std::ranges::end(arr);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "end"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_ranges_projection) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std { namespace ranges {\n"
                    "    template<typename R, typename Proj> void sort(R&& r, Proj proj);\n"
                    "}}\n"
                    "class Item { public: int key() { return 0; } };\n"
                    "void test() {\n"
                    "    Item items[5];\n"
                    "    std::ranges::sort(items, [](const Item& i) { return i.key(); });\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_consteval_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "consteval int square(int n) { return n * n; }\n"
                                   "void test() {\n"
                                   "    int x = square(5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "square"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_constinit_var) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Config { public: void load() {} };\n"
                                   "constinit int global_val = 42;\n"
                                   "void test() {\n"
                                   "    Config c;\n"
                                   "    c.load();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Config.load"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_designated_init) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Engine { public: void start() {} };\n"
                                   "struct Car { int speed; Engine engine; };\n"
                                   "void test() {\n"
                                   "    Car c = { .speed = 100, .engine = Engine() };\n"
                                   "    c.engine.start();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Engine.start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_three_way_comparison) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Version {\n"
                                   "public:\n"
                                   "    int major, minor;\n"
                                   "    auto operator<=>(const Version& other);\n"
                                   "    bool operator==(const Version& other);\n"
                                   "};\n"
                                   "void test() {\n"
                                   "    Version v1, v2;\n"
                                   "    v1 == v2;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_span_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename T>\n"
                                   "    class span {\n"
                                   "    public:\n"
                                   "        T& operator[](int idx);\n"
                                   "        int size();\n"
                                   "        T* data();\n"
                                   "    };\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    std::span<Widget> s;\n"
                                   "    s.size();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "span.size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_jthread) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    class jthread {\n"
                                   "    public:\n"
                                   "        template<typename F> jthread(F&& f);\n"
                                   "        void join();\n"
                                   "        bool joinable();\n"
                                   "        void request_stop();\n"
                                   "    };\n"
                                   "}\n"
                                   "void work() {}\n"
                                   "void test() {\n"
                                   "    std::jthread thr{work};\n"
                                   "    thr.join();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "jthread.join"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_format_string) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename... Args>\n"
                                   "    auto format(const char* fmt, Args&&... args);\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::format(\"hello {}\", 42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "format"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_source_location) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    class source_location {\n"
                                   "    public:\n"
                                   "        static source_location current();\n"
                                   "        const char* file_name();\n"
                                   "        int line();\n"
                                   "    };\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    auto loc = std::source_location::current();\n"
                                   "    loc.file_name();\n"
                                   "    loc.line();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "current"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_using_enum) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Processor { public: void process() {} };\n"
                                   "enum class Color { Red, Green, Blue };\n"
                                   "void test() {\n"
                                   "    Processor p;\n"
                                   "    p.process();\n"
                                   "    Color c = Color::Red;\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "Processor.process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_lambda_template_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    auto fn = []<typename T>(T& obj) {\n"
                                   "        obj.draw();\n"
                                   "    };\n"
                                   "    Widget w;\n"
                                   "    fn(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "fn");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_cpp20_lambda_init_capture) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    auto fn = [captured = w]() {\n"
                                   "        captured.draw();\n"
                                   "    };\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_enable_if_method) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T = void> struct enable_if {};\n"
        "    template<class T> struct enable_if<true, T> { typedef T type; };\n"
        "    template<class T> struct is_integral { static const bool value = false; };\n"
        "}\n"
        "\n"
        "class Widget {\n"
        "public:\n"
        "    template<typename T>\n"
        "    typename std::enable_if<std::is_integral<T>::value, void>::type\n"
        "    process(T val) {}\n"
        "};\n"
        "\n"
        "void test() {\n"
        "    Widget w;\n"
        "    w.process(42);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_enable_if_return) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T = void> struct enable_if {};\n"
        "    template<class T> struct enable_if<true, T> { typedef T type; };\n"
        "    template<class T> struct is_integral { static const bool value = false; };\n"
        "    template<> struct is_integral<int> { static const bool value = true; };\n"
        "}\n"
        "\n"
        "template<typename T>\n"
        "typename std::enable_if<std::is_integral<T>::value, T>::type\n"
        "double_val(T x) { return x * 2; }\n"
        "\n"
        "void test() {\n"
        "    int r = double_val(5);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "double_val"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_void_t) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename...> using void_t = void;\n"
                    "}\n"
                    "\n"
                    "template<typename T, typename = void>\n"
                    "struct has_draw : false_type {};\n"
                    "\n"
                    "template<typename T>\n"
                    "struct has_draw<T, std::void_t<decltype(T().draw())>> : true_type {};\n"
                    "\n"
                    "class Widget { public: void draw() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    Widget w;\n"
                    "    w.draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_is_detected) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename...> using void_t = void;\n"
                    "}\n"
                    "\n"
                    "template<typename T, template<class> class Op, typename = void>\n"
                    "struct is_detected : false_type {};\n"
                    "\n"
                    "template<typename T, template<class> class Op>\n"
                    "struct is_detected<T, Op, std::void_t<Op<T>>> : true_type {};\n"
                    "\n"
                    "template<class T> using draw_t = decltype(T().draw());\n"
                    "\n"
                    "class Widget { public: void draw() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    Widget w;\n"
                    "    w.draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_if_constexprsfinae) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Printer { public: void print_val() {} };\n"
                                   "class Logger { public: void log_val() {} };\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void dispatch(T obj) {\n"
                                   "    if constexpr (sizeof(T) > 4) {\n"
                                   "        obj.print_val();\n"
                                   "    } else {\n"
                                   "        obj.log_val();\n"
                                   "    }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Printer p;\n"
                                   "    dispatch(p);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "dispatch"), 0);
    (void)find_resolved(r, "dispatch", "print_val");
    (void)find_resolved(r, "dispatch", "log_val");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_conditional_type) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T, class F> struct conditional { typedef T type; };\n"
        "    template<class T, class F> struct conditional<false, T, F> { typedef F type; };\n"
        "    template<bool B, class T, class F> using conditional_t = typename "
        "conditional<B,T,F>::type;\n"
        "}\n"
        "\n"
        "class IntHandler { public: void handle() {} };\n"
        "class FloatHandler { public: void handle() {} };\n"
        "\n"
        "void test() {\n"
        "    IntHandler h;\n"
        "    h.handle();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_decltype_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: int value() { return 0; } };\n"
                                   "\n"
                                   "Widget make_widget() { return Widget{}; }\n"
                                   "\n"
                                   "auto get_value() -> decltype(make_widget().value()) {\n"
                                   "    return make_widget().value();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto v = get_value();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "get_value");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_trailing_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "auto create() -> Widget { return Widget{}; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = create();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_partial_spec_pointer) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    void store() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "class Container<T*> {\n"
                                   "public:\n"
                                   "    void store_ptr() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container<int*> c;\n"
                                   "    c.store_ptr();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "store_ptr"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_partial_spec_const) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Wrapper {\n"
                                   "public:\n"
                                   "    void mutate() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "class Wrapper<const T> {\n"
                                   "public:\n"
                                   "    void read_only() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Wrapper<int> w;\n"
                                   "    w.mutate();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "mutate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_full_spec) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    void generic_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<>\n"
                                   "class Container<int> {\n"
                                   "public:\n"
                                   "    void int_op() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container<int> c;\n"
                                   "    c.int_op();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "int_op"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_member_spec) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Converter {\n"
                                   "public:\n"
                                   "    void convert() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<>\n"
                                   "void Converter<int>::convert() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Converter<int> c;\n"
                                   "    c.convert();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "convert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_static_member_spec) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Registry {\n"
                                   "public:\n"
                                   "    static void init() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Registry<int>::init();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "init"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_type_trait_spec) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "struct is_widget { static const bool value = false; };\n"
                                   "\n"
                                   "struct Widget { void draw() {} };\n"
                                   "\n"
                                   "template<>\n"
                                   "struct is_widget<Widget> { static const bool value = true; };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_variadic_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Target { public: void invoke() {} };\n"
                                   "\n"
                                   "template<typename... Args>\n"
                                   "void call_all(Args... args) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Target tgt;\n"
                                   "    call_all(1, 2, 3);\n"
                                   "    tgt.invoke();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "call_all"), 0);
    ASSERT_GTE(find_resolved(r, "test", "invoke"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_variadic_class) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Ts>\n"
                                   "class Tuple {\n"
                                   "public:\n"
                                   "    void clear() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Tuple<int, float, double> tup;\n"
                                   "    tup.clear();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "clear"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_parameter_pack) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename... Args>\n"
                                   "int count_args(Args... args) {\n"
                                   "    return sizeof...(Args);\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int n = count_args(1, 2, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "count_args"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_fold_over_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void process(int x) {}\n"
                                   "\n"
                                   "template<typename... Args>\n"
                                   "void fold_call(Args... args) {\n"
                                   "    (process(args), ...);\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    fold_call(1, 2, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "fold_call"), 0);
    (void)find_resolved(r, "fold_call", "process");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_variadic_inheritance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct MixA { void do_a() {} };\n"
                                   "struct MixB { void do_b() {} };\n"
                                   "\n"
                                   "template<typename... Bases>\n"
                                   "class Combined : public Bases... {\n"
                                   "public:\n"
                                   "    void run() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Combined<MixA, MixB> c;\n"
                                   "    c.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    (void)find_resolved(r, "test", "do_a");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_recursive_variadic) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void base_print() {}\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void rec_print(T val) {\n"
                                   "    base_print();\n"
                                   "}\n"
                                   "\n"
                                   "template<typename T, typename... Rest>\n"
                                   "void rec_print(T val, Rest... rest) {\n"
                                   "    base_print();\n"
                                   "    rec_print(rest...);\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    rec_print(1, 2, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "rec_print"), 0);
    (void)find_resolved(r, "rec_print", "base_print");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_make_from_variadic) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class shared_ptr {\n"
                    "public:\n"
                    "    T* operator->() { return (T*)0; }\n"
                    "};\n"
                    "template<typename T, typename... Args>\n"
                    "shared_ptr<T> make_shared(Args... args) { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Widget { public: void draw() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    auto p = std::make_shared<Widget>();\n"
                    "    p->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_shared"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_tuple_element) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename A, typename B>\n"
                                   "struct pair {\n"
                                   "    A first;\n"
                                   "    B second;\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::pair<int, Widget> p;\n"
                                   "    p.second.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "Widget.draw");
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_type) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    typedef int value_type;\n"
                                   "    value_type get() { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void process(T c) {\n"
                                   "    c.get();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Container c;\n"
                                   "    process(c);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    (void)find_resolved(r, "process", "get");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_name) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class MyContainer {\n"
                                   "public:\n"
                                   "    typedef int iterator;\n"
                                   "    void begin() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename C>\n"
                                   "void iterate(C container) {\n"
                                   "    container.begin();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    MyContainer c;\n"
                                   "    iterate(c);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "iterate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_nested_dependent) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Inner { public: void action() {} };\n"
                                   "class Outer {\n"
                                   "public:\n"
                                   "    typedef Inner nested_type;\n"
                                   "    Inner get_inner() { return Inner{}; }\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void deep(T obj) {\n"
                                   "    auto inner = obj.get_inner();\n"
                                   "    inner.action();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Outer o;\n"
                                   "    deep(o);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "deep"), 0);
    (void)find_resolved(r, "deep", "action");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "T make_thing() { return T{}; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = make_thing<Widget>();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_thing"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_field) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class Holder {\n"
                                   "    T item;\n"
                                   "public:\n"
                                   "    void use() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Holder<Widget> h;\n"
                                   "    h.use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_method_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Renderer { public: void render() {} };\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void invoke(T obj) {\n"
                                   "    obj.render();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Renderer r;\n"
                                   "    invoke(r);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "invoke"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_dependent_base_class) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename Derived>\n"
                                   "class Base {\n"
                                   "public:\n"
                                   "    void interface_method() {\n"
                                   "        static_cast<Derived*>(this)->impl();\n"
                                   "    }\n"
                                   "};\n"
                                   "\n"
                                   "class Derived : public Base<Derived> {\n"
                                   "public:\n"
                                   "    void impl() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Derived d;\n"
                                   "    d.interface_method();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "interface_method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_two_phase) {
    CBMFileResult *r = extract_cpp("\n"
                                   "void non_dependent() {}\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void two_phase(T val) {\n"
                                   "    non_dependent();\n"
                                   "    val.dependent_call();\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void dependent_call() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    two_phase(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "two_phase"), 0);
    ASSERT_GTE(find_resolved(r, "two_phase", "non_dependent"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_expr_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Vec {\n"
                                   "public:\n"
                                   "    Vec operator+(const Vec& other) { return *this; }\n"
                                   "    Vec operator*(float scalar) { return *this; }\n"
                                   "    float norm() { return 0.0f; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Vec a, b;\n"
                                   "    Vec c = a + b;\n"
                                   "    float n = c.norm();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "norm"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_policy_based_log) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct ConsolePolicy {\n"
                                   "    void write(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename Policy>\n"
                                   "class Logger {\n"
                                   "    Policy policy;\n"
                                   "public:\n"
                                   "    void log(const char* msg) { policy.write(msg); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Logger<ConsolePolicy> logger;\n"
                                   "    logger.log(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "log"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_policy_based_alloc) {
    CBMFileResult *r = extract_cpp("\n"
                                   "struct MallocAlloc {\n"
                                   "    void* allocate(int sz) { return 0; }\n"
                                   "};\n"
                                   "\n"
                                   "template<typename Alloc>\n"
                                   "class Pool {\n"
                                   "    Alloc alloc;\n"
                                   "public:\n"
                                   "    void* get(int sz) { return alloc.allocate(sz); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Pool<MallocAlloc> pool;\n"
                                   "    pool.get(64);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_template_template) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class DefaultContainer {\n"
                                   "public:\n"
                                   "    void add(T val) {}\n"
                                   "};\n"
                                   "\n"
                                   "template<template<typename> class C, typename T>\n"
                                   "class Wrapper {\n"
                                   "    C<T> inner;\n"
                                   "public:\n"
                                   "    void insert(T val) { inner.add(val); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Wrapper<DefaultContainer, int> w;\n"
                                   "    w.insert(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "insert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_mixin_pattern) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename Derived>\n"
                                   "class Printable {\n"
                                   "public:\n"
                                   "    void print() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Doc : public Printable<Doc> {\n"
                                   "public:\n"
                                   "    void save() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Doc d;\n"
                                   "    d.print();\n"
                                   "    d.save();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "print"), 0);
    ASSERT_GTE(find_resolved(r, "test", "save"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_type_erasure) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Drawable {\n"
                                   "public:\n"
                                   "    virtual void draw() = 0;\n"
                                   "};\n"
                                   "\n"
                                   "class Circle : public Drawable {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Circle c;\n"
                                   "    c.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_template_static_assert) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "class SafeContainer {\n"
                                   "public:\n"
                                   "    void add(T val) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    SafeContainer<int> sc;\n"
                                   "    sc.add(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "add"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_simple_func) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "T identity(T val) { return val; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int x = identity(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "identity"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_return_type_deduction) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "auto make_widget() {\n"
                                   "    return Widget{};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = make_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_widget"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_multi_param) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename A, typename B>\n"
                                   "A combine(A a, B b) { return a; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int r = combine(1, 2.0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "combine"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_explicit_args) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T>\n"
                                   "T create() { return T{}; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int v = create<int>();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_partial_explicit) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename R, typename T>\n"
                                   "R convert(T val) { return R{}; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    float f = convert<float>(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "convert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_default_arg) {
    CBMFileResult *r = extract_cpp("\n"
                                   "template<typename T = int>\n"
                                   "class Box {\n"
                                   "public:\n"
                                   "    void open() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Box<> b;\n"
                                   "    b.open();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "open"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_perfect_forwarding) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "    template<typename T> T&& forward(T& arg) { return (T&&)arg; }\n"
                    "}\n"
                    "\n"
                    "void target(int x) {}\n"
                    "\n"
                    "template<typename T>\n"
                    "void forwarder(T&& arg) {\n"
                    "    target(std::forward<T>(arg));\n"
                    "}\n"
                    "\n"
                    "void test() {\n"
                    "    forwarder(42);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "forwarder"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_tad_auto_return) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "auto build_widget() {\n"
                                   "    Widget w;\n"
                                   "    return w;\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    auto w = build_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "build_widget"), 0);
    (void)find_resolved(r, "test", "Widget.draw");
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_shared_ptr_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class shared_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "    T& operator*() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::shared_ptr<Widget> p;\n"
                                   "    p->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_unique_ptr_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class unique_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "    T& operator*() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::unique_ptr<Widget> p;\n"
                                   "    p->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_shared_ptr_get) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class shared_ptr {\n"
                                   "public:\n"
                                   "    T* get() { return (T*)0; }\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::shared_ptr<Widget> p;\n"
                                   "    p.get()->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_shared_ptr_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class shared_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "    T& operator*() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::shared_ptr<Widget> p;\n"
                                   "    (*p).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_shared_ptr_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class shared_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "class Container {\n"
                                   "public:\n"
                                   "    Widget first;\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::shared_ptr<Container> p;\n"
                                   "    p->first.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_weak_ptr_lock) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class shared_ptr {\n"
                                   "public:\n"
                                   "    T* operator->() { return (T*)0; }\n"
                                   "};\n"
                                   "template<typename T> class weak_ptr {\n"
                                   "public:\n"
                                   "    shared_ptr<T> lock() { return shared_ptr<T>(); }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::weak_ptr<Widget> w;\n"
                                   "    w.lock()->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_make_shared_method_chain) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class shared_ptr {\n"
                    "public:\n"
                    "    T* operator->() { return (T*)0; }\n"
                    "};\n"
                    "template<typename T> shared_ptr<T> make_shared() { return shared_ptr<T>(); }\n"
                    "}\n"
                    "\n"
                    "class Widget { public: void draw() {} };\n"
                    "\n"
                    "void test() {\n"
                    "    std::make_shared<Widget>()->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_shared_ptr_cast) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "template<typename T> class shared_ptr {\n"
        "public:\n"
        "    T* operator->() { return (T*)0; }\n"
        "};\n"
        "template<typename T, typename U>\n"
        "shared_ptr<T> static_pointer_cast(const shared_ptr<U>& r) { return shared_ptr<T>(); }\n"
        "}\n"
        "\n"
        "class Base { public: virtual void act() {} };\n"
        "class Derived : public Base { public: void special() {} };\n"
        "\n"
        "void test() {\n"
        "    std::shared_ptr<Base> base;\n"
        "    auto derived = std::static_pointer_cast<Derived>(base);\n"
        "    derived->special();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "special");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_iterator_for_loop) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget widgets[3];\n"
                                   "    for (auto& w : widgets) {\n"
                                   "        w.draw();\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_iterator_deref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    struct iterator {\n"
                                   "        T& operator*() { static T val; return val; }\n"
                                   "        T* operator->() { return (T*)0; }\n"
                                   "    };\n"
                                   "    iterator begin() { return iterator(); }\n"
                                   "    iterator end() { return iterator(); }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    auto iter = widgets.begin();\n"
                                   "    (*iter).draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_iterator_arrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    struct iterator {\n"
                                   "        T* operator->() { return (T*)0; }\n"
                                   "    };\n"
                                   "    iterator begin() { return iterator(); }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<Widget> widgets;\n"
                                   "    auto iter = widgets.begin();\n"
                                   "    iter->draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_reverse_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void rbegin() {}\n"
                                   "    void rend() {}\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.rbegin();\n"
                                   "    v.rend();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "rbegin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "rend"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_const_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void cbegin() {}\n"
                                   "    void cend() {}\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.cbegin();\n"
                                   "    v.cend();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "cbegin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "cend"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_insert_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> struct vector {\n"
                                   "    void push_back(const T& val) {}\n"
                                   "};\n"
                                   "template<typename C>\n"
                                   "void back_inserter(C& c) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    std::back_inserter(v);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "back_inserter"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_iterator_advance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "void advance(Iter& it, int n) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int* ptr = 0;\n"
                                   "    std::advance(ptr, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "advance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_iterator_distance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "int distance(Iter first, Iter last) { return 0; }\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    int* a = 0;\n"
                                   "    int* b = 0;\n"
                                   "    int d = std::distance(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_stack_push) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class stack {\n"
                                   "public:\n"
                                   "    void push(const T& val) {}\n"
                                   "    void pop() {}\n"
                                   "    T& top() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::stack<int> s;\n"
                                   "    s.push(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_queue_front) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class queue {\n"
                                   "public:\n"
                                   "    void push(const T& val) {}\n"
                                   "    T& front() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::queue<Widget> q;\n"
                                   "    q.front().draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_priority_queue_top) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class priority_queue {\n"
                                   "public:\n"
                                   "    void push(const T& val) {}\n"
                                   "    const T& top() { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::priority_queue<int> pq;\n"
                                   "    pq.push(1);\n"
                                   "    pq.top();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push"), 0);
    ASSERT_GTE(find_resolved(r, "test", "top"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_deque_access) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class deque {\n"
                                   "public:\n"
                                   "    T& operator[](int i) { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::deque<Widget> d;\n"
                                   "    d[0].draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_set_insert) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class set {\n"
                                   "public:\n"
                                   "    void insert(const T& val) {}\n"
                                   "    void find(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::set<int> s;\n"
                                   "    s.insert(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "insert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_multi_map_range) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class multimap {\n"
                                   "public:\n"
                                   "    void find(const K& key) {}\n"
                                   "    void insert(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    std::multimap<int, Widget> m;\n"
                                   "    m.find(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "find"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_lock_guard_scope) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Mutex { public: void lock() {} void unlock() {} };\n"
                                   "\n"
                                   "class LockGuard {\n"
                                   "    Mutex& mtx;\n"
                                   "public:\n"
                                   "    LockGuard(Mutex& m) : mtx(m) { mtx.lock(); }\n"
                                   "};\n"
                                   "\n"
                                   "void do_work() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Mutex m;\n"
                                   "    LockGuard lg{m};\n"
                                   "    do_work();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "do_work"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_unique_lock_scope) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Mutex { public: void lock() {} void unlock() {} };\n"
                                   "\n"
                                   "class UniqueLock {\n"
                                   "    Mutex& mtx;\n"
                                   "public:\n"
                                   "    UniqueLock(Mutex& m) : mtx(m) {}\n"
                                   "    void lock_now() { mtx.lock(); }\n"
                                   "};\n"
                                   "\n"
                                   "void do_work() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Mutex m;\n"
                                   "    UniqueLock ul{m};\n"
                                   "    ul.lock_now();\n"
                                   "    do_work();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "lock_now"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_work"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_scoped_timer) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class ScopedTimer {\n"
                                   "public:\n"
                                   "    void start() {}\n"
                                   "    void stop() {}\n"
                                   "};\n"
                                   "\n"
                                   "void do_work() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    ScopedTimer timer;\n"
                                   "    timer.start();\n"
                                   "    do_work();\n"
                                   "    timer.stop();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "start"), 0);
    ASSERT_GTE(find_resolved(r, "test", "stop"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_work"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_file_handle) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class FileHandle {\n"
                                   "public:\n"
                                   "    void read() {}\n"
                                   "    void write() {}\n"
                                   "    void close() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    FileHandle fh;\n"
                                   "    fh.read();\n"
                                   "    fh.close();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "read"), 0);
    ASSERT_GTE(find_resolved(r, "test", "close"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_transaction_scope) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Transaction {\n"
                                   "public:\n"
                                   "    void begin() {}\n"
                                   "    void commit() {}\n"
                                   "    void rollback() {}\n"
                                   "};\n"
                                   "\n"
                                   "void do_work() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Transaction txn;\n"
                                   "    txn.begin();\n"
                                   "    do_work();\n"
                                   "    txn.commit();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "commit"), 0);
    ASSERT_GTE(find_resolved(r, "test", "do_work"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_connection_pool) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Connection {\n"
                                   "public:\n"
                                   "    void query() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Pool {\n"
                                   "public:\n"
                                   "    Connection acquire() { return Connection{}; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Pool pool;\n"
                                   "    pool.acquire().query();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "acquire"), 0);
    (void)find_resolved(r, "test", "query");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_scope_guard) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class ScopeGuard {\n"
                                   "public:\n"
                                   "    void dismiss() {}\n"
                                   "};\n"
                                   "\n"
                                   "void cleanup() {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    ScopeGuard guard;\n"
                                   "    cleanup();\n"
                                   "    guard.dismiss();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "cleanup"), 0);
    ASSERT_GTE(find_resolved(r, "test", "dismiss"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_factory_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    static Widget create() { return Widget{}; }\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w = Widget::create();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_abstract_factory) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Product { public: virtual void use() {} };\n"
                    "\n"
                    "class ConcreteProduct : public Product {\n"
                    "public:\n"
                    "    void use() {}\n"
                    "};\n"
                    "\n"
                    "class Factory {\n"
                    "public:\n"
                    "    virtual Product* create() { return new ConcreteProduct(); }\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Factory f;\n"
                    "    Product* p = f.create();\n"
                    "    p->use();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_factory_function) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "Widget make_widget() { return Widget{}; }\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w = make_widget();\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_widget"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_builder_pattern) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Builder {\n"
                                   "public:\n"
                                   "    Builder& set_x(int x) { return *this; }\n"
                                   "    Builder& set_y(int y) { return *this; }\n"
                                   "    void build() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Builder b;\n"
                                   "    b.set_x(1).set_y(2).build();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_x"), 0);
    ASSERT_GTE(find_resolved(r, "test", "set_y"), 0);
    ASSERT_GTE(find_resolved(r, "test", "build"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_singleton) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Singleton {\n"
                    "public:\n"
                    "    static Singleton& instance() { static Singleton s; return s; }\n"
                    "    void method() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Singleton::instance().method();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "instance"), 0);
    ASSERT_GTE(find_resolved(r, "test", "method"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_prototype_clone) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Prototype {\n"
                                   "public:\n"
                                   "    virtual Prototype* clone() { return new Prototype(); }\n"
                                   "    void use() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Prototype p;\n"
                                   "    Prototype* copy = p.clone();\n"
                                   "    copy->use();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "clone"), 0);
    ASSERT_GTE(find_resolved(r, "test", "use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_factory_registry) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "class Registry {\n"
                                   "public:\n"
                                   "    Widget create(int id) { return Widget{}; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Registry reg;\n"
                                   "    auto w = reg.create(1);\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create"), 0);
    (void)find_resolved(r, "test", "draw");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_named_constructor) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Widget {\n"
                    "public:\n"
                    "    static Widget fromFile(const char* path) { return Widget{}; }\n"
                    "    void draw() {}\n"
                    "};\n"
                    "\n"
                    "void test() {\n"
                    "    Widget w = Widget::fromFile(\"test.txt\");\n"
                    "    w.draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "fromFile"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_observer_notify) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Observer {\n"
                                   "public:\n"
                                   "    virtual void notify() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Observer obs;\n"
                                   "    obs.notify();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "notify"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_observer_subscribe) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Observer { public: void on_event() {} };\n"
                                   "\n"
                                   "class Subject {\n"
                                   "public:\n"
                                   "    void subscribe(Observer* obs) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Subject subj;\n"
                                   "    Observer obs;\n"
                                   "    subj.subscribe(&obs);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "subscribe"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_visitor_accept) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Visitor;\n"
                                   "\n"
                                   "class Element {\n"
                                   "public:\n"
                                   "    virtual void accept(Visitor* v) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Element elem;\n"
                                   "    elem.accept(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "accept"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_visitor_visit) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Element {};\n"
                                   "\n"
                                   "class Visitor {\n"
                                   "public:\n"
                                   "    void visit(Element* e) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Visitor v;\n"
                                   "    Element e;\n"
                                   "    v.visit(&e);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "visit"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_strategy_execute) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Strategy {\n"
                                   "public:\n"
                                   "    virtual void execute() {}\n"
                                   "};\n"
                                   "\n"
                                   "class Context {\n"
                                   "    Strategy* strat;\n"
                                   "public:\n"
                                   "    void run() { strat->execute(); }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Context ctx;\n"
                                   "    ctx.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_strategy_set_algorithm) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Strategy {};\n"
                                   "\n"
                                   "class Context {\n"
                                   "public:\n"
                                   "    void set_strategy(Strategy* s) {}\n"
                                   "    void execute() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Context ctx;\n"
                                   "    Strategy s;\n"
                                   "    ctx.set_strategy(&s);\n"
                                   "    ctx.execute();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "set_strategy"), 0);
    ASSERT_GTE(find_resolved(r, "test", "execute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_command_execute) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Command {\n"
                                   "public:\n"
                                   "    virtual void execute() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Command cmd;\n"
                                   "    cmd.execute();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "execute"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_command_undo) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Command {\n"
                                   "public:\n"
                                   "    virtual void execute() {}\n"
                                   "    virtual void undo() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Command cmd;\n"
                                   "    cmd.execute();\n"
                                   "    cmd.undo();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "execute"), 0);
    ASSERT_GTE(find_resolved(r, "test", "undo"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_mediator_send) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Mediator {\n"
                                   "public:\n"
                                   "    void send(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Mediator med;\n"
                                   "    med.send(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "send"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_chain_of_responsibility) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Handler {\n"
                                   "public:\n"
                                   "    Handler* next;\n"
                                   "    virtual void handle(int request) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Handler h;\n"
                                   "    h.handle(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_mvccontroller) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Request {};\n"
                                   "\n"
                                   "class Controller {\n"
                                   "public:\n"
                                   "    void handle(Request* req) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Controller ctrl;\n"
                                   "    Request req;\n"
                                   "    ctrl.handle(&req);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_event_loop) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class EventLoop {\n"
                                   "public:\n"
                                   "    void run() {}\n"
                                   "    void stop() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    EventLoop loop;\n"
                                   "    loop.run();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "run"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_plugin_system) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Plugin {\n"
                                   "public:\n"
                                   "    virtual void initialize() {}\n"
                                   "    virtual void shutdown() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Plugin plugin;\n"
                                   "    plugin.initialize();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "initialize"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_pipeline_stage) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Stage {\n"
                                   "public:\n"
                                   "    virtual void process(int data) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Stage stage;\n"
                                   "    stage.process(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_middleware_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Middleware {\n"
                                   "public:\n"
                                   "    Middleware* next_mw;\n"
                                   "    virtual void handle(int req) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Middleware mw;\n"
                                   "    mw.handle(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_state_machine) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class StateMachine {\n"
                                   "public:\n"
                                   "    void transition(int event) {}\n"
                                   "    void reset() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    StateMachine sm;\n"
                                   "    sm.transition(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "transition"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_actor_model) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Actor {\n"
                                   "public:\n"
                                   "    void send(const char* msg) {}\n"
                                   "    void receive() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Actor actor;\n"
                                   "    actor.send(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "send"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_rw_reactive_stream) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Stream {\n"
                                   "public:\n"
                                   "    void subscribe() {}\n"
                                   "    void unsubscribe() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Stream stream;\n"
                                   "    stream.subscribe();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "subscribe"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_vector_push_back) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    void push_back(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.push_back(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_back"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_vector_emplace_back) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class vector {\n"
                    "public:\n"
                    "    template<typename... Args> void emplace_back(Args... args) {}\n"
                    "};\n"
                    "}\n"
                    "void test() {\n"
                    "    std::vector<int> v;\n"
                    "    v.emplace_back(42);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "emplace_back"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_vector_reserve) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    void reserve(int n) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.reserve(100);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reserve"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_vector_clear) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    void clear() {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.clear();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "clear"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_map_insert) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class map {\n"
                                   "public:\n"
                                   "    void insert(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::map<int, int> m;\n"
                                   "    m.insert(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "insert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_map_find) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class map {\n"
                                   "public:\n"
                                   "    void find(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::map<int, int> m;\n"
                                   "    m.find(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "find"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_map_erase) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class map {\n"
                                   "public:\n"
                                   "    void erase(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::map<int, int> m;\n"
                                   "    m.erase(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "erase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_map_count) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class map {\n"
                                   "public:\n"
                                   "    int count(const K& key) { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::map<int, int> m;\n"
                                   "    m.count(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "count"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_unordered_map_insert) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class unordered_map {\n"
                                   "public:\n"
                                   "    void insert(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::unordered_map<int, int> m;\n"
                                   "    m.insert(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "insert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_unordered_map_find) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename K, typename V> class unordered_map {\n"
                                   "public:\n"
                                   "    void find(const K& key) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::unordered_map<int, int> m;\n"
                                   "    m.find(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "find"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_set_insert) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class set {\n"
                                   "public:\n"
                                   "    void insert(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::set<int> s;\n"
                                   "    s.insert(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "insert"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_set_find) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class set {\n"
                                   "public:\n"
                                   "    void find(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::set<int> s;\n"
                                   "    s.find(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "find"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_set_count) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class set {\n"
                                   "public:\n"
                                   "    int count(const T& val) { return 0; }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::set<int> s;\n"
                                   "    s.count(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "count"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_list_push_front) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class list {\n"
                                   "public:\n"
                                   "    void push_front(const T& val) {}\n"
                                   "    void push_back(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::list<int> lst;\n"
                                   "    lst.push_front(1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "push_front"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_list_pop_front) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class list {\n"
                                   "public:\n"
                                   "    void pop_front() {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::list<int> lst;\n"
                                   "    lst.pop_front();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "pop_front"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_list_sort) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class list {\n"
                                   "public:\n"
                                   "    void sort() {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::list<int> lst;\n"
                                   "    lst.sort();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_array_at) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T, int N> class array {\n"
                                   "public:\n"
                                   "    T& at(int i) { static T val; return val; }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::array<int, 5> a;\n"
                                   "    a.at(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "at"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_array_fill) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T, int N> class array {\n"
                                   "public:\n"
                                   "    void fill(const T& val) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::array<int, 5> a;\n"
                                   "    a.fill(0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "fill"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_string_append) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "class string {\n"
                                   "public:\n"
                                   "    void append(const char* s) {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::string s;\n"
                                   "    s.append(\"hello\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "append"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_string_substr) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "class string {\n"
                                   "public:\n"
                                   "    string substr(int pos, int len) { return string(); }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::string s;\n"
                                   "    s.substr(0, 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "substr"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_sort) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "void sort(Iter first, Iter last) {}\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::sort(arr, arr + 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_find) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename Iter, typename T>\n"
                    "Iter find(Iter first, Iter last, const T& val) { return first; }\n"
                    "}\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    std::find(arr, arr + 5, 3);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "find"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_for_each) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter, typename Func>\n"
                                   "void for_each(Iter first, Iter last, Func fn) {}\n"
                                   "}\n"
                                   "void noop(int x) {}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::for_each(arr, arr + 5, noop);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "for_each"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_transform) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename InIter, typename OutIter, typename Func>\n"
                    "void transform(InIter first, InIter last, OutIter out, Func fn) {}\n"
                    "}\n"
                    "int double_val(int x) { return x * 2; }\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    int out[5];\n"
                    "    std::transform(arr, arr + 5, out, double_val);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "transform"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_copy) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename InIter, typename OutIter>\n"
                                   "void copy(InIter first, InIter last, OutIter out) {}\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    int out[5];\n"
                                   "    std::copy(arr, arr + 5, out);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "copy"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_accumulate) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter, typename T>\n"
                                   "T accumulate(Iter first, Iter last, T init) { return init; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    int sum = std::accumulate(arr, arr + 5, 0);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "accumulate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_count) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter, typename T>\n"
                                   "int count(Iter first, Iter last, const T& val) { return 0; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    int c = std::count(arr, arr + 5, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "count"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_remove) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename Iter, typename T>\n"
                    "Iter remove(Iter first, Iter last, const T& val) { return first; }\n"
                    "}\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    std::remove(arr, arr + 5, 3);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "remove"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_unique) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "Iter unique(Iter first, Iter last) { return first; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::unique(arr, arr + 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "unique"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_reverse) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "void reverse(Iter first, Iter last) {}\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::reverse(arr, arr + 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "reverse"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_min_element) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "Iter min_element(Iter first, Iter last) { return first; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::min_element(arr, arr + 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "min_element"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_max_element) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "Iter max_element(Iter first, Iter last) { return first; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int arr[5];\n"
                                   "    std::max_element(arr, arr + 5);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "max_element"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_binary_search) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename Iter, typename T>\n"
                    "bool binary_search(Iter first, Iter last, const T& val) { return false; }\n"
                    "}\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    std::binary_search(arr, arr + 5, 3);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "binary_search"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_lower_bound) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename Iter, typename T>\n"
                    "Iter lower_bound(Iter first, Iter last, const T& val) { return first; }\n"
                    "}\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    std::lower_bound(arr, arr + 5, 3);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "lower_bound"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_partition) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename Iter, typename Pred>\n"
                    "Iter partition(Iter first, Iter last, Pred pred) { return first; }\n"
                    "}\n"
                    "bool is_even(int x) { return x % 2 == 0; }\n"
                    "void test() {\n"
                    "    int arr[5];\n"
                    "    std::partition(arr, arr + 5, is_even);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "partition"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_begin) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename C>\n"
                                   "auto begin(C& c) -> decltype(c.begin()) { return c.begin(); }\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    T* begin() { return (T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    std::begin(v);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "begin"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_end) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename C>\n"
                                   "auto end(C& c) -> decltype(c.end()) { return c.end(); }\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    T* end() { return (T*)0; }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    std::end(v);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "end"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_next) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "Iter next(Iter it, int n) { return it; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int* ptr = 0;\n"
                                   "    std::next(ptr, 1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "next"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_prev) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "Iter prev(Iter it, int n) { return it; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int* ptr = 0;\n"
                                   "    std::prev(ptr, 1);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "prev"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_advance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "void advance(Iter& it, int n) {}\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int* ptr = 0;\n"
                                   "    std::advance(ptr, 3);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "advance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_distance) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Iter>\n"
                                   "int distance(Iter first, Iter last) { return 0; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int* a = 0;\n"
                                   "    int* b = 0;\n"
                                   "    std::distance(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "distance"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_back_inserter) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "template<typename C> class back_insert_iterator {};\n"
        "template<typename C>\n"
        "back_insert_iterator<C> back_inserter(C& c) { return back_insert_iterator<C>(); }\n"
        "template<typename T> class vector { public: void push_back(const T& v) {} };\n"
        "}\n"
        "void test() {\n"
        "    std::vector<int> v;\n"
        "    std::back_inserter(v);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "back_inserter"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_front_inserter) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "template<typename C> class front_insert_iterator {};\n"
        "template<typename C>\n"
        "front_insert_iterator<C> front_inserter(C& c) { return front_insert_iterator<C>(); }\n"
        "template<typename T> class deque { public: void push_front(const T& v) {} };\n"
        "}\n"
        "void test() {\n"
        "    std::deque<int> d;\n"
        "    std::front_inserter(d);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "front_inserter"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_move_iterator) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "template<typename Iter> class move_iterator {};\n"
        "template<typename Iter>\n"
        "move_iterator<Iter> make_move_iterator(Iter it) { return move_iterator<Iter>(); }\n"
        "}\n"
        "void test() {\n"
        "    int* ptr = 0;\n"
        "    std::make_move_iterator(ptr);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_move_iterator"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_reverse_iterator) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class vector {\n"
                                   "public:\n"
                                   "    void rbegin() {}\n"
                                   "    void rend() {}\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::vector<int> v;\n"
                                   "    v.rbegin();\n"
                                   "    v.rend();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "rbegin"), 0);
    ASSERT_GTE(find_resolved(r, "test", "rend"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_make_pair) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename A, typename B> struct pair { A first; B second; };\n"
                    "template<typename A, typename B>\n"
                    "pair<A, B> make_pair(A a, B b) { return pair<A, B>(); }\n"
                    "}\n"
                    "void test() {\n"
                    "    auto p = std::make_pair(1, 2.0);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_pair"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_make_tuple) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename... Args> struct tuple {};\n"
                    "template<typename... Args>\n"
                    "tuple<Args...> make_tuple(Args... args) { return tuple<Args...>(); }\n"
                    "}\n"
                    "void test() {\n"
                    "    auto tp = std::make_tuple(1, 2.0, 'a');\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_tuple"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_tie) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename... Args> struct tuple {};\n"
                    "template<typename... Args>\n"
                    "tuple<Args&...> tie(Args&... args) { return tuple<Args&...>(); }\n"
                    "}\n"
                    "void test() {\n"
                    "    int a, b;\n"
                    "    std::tie(a, b);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "tie"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_get) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename A, typename B> struct pair { A first; B second; };\n"
                    "template<int N, typename A, typename B>\n"
                    "A& get(pair<A,B>& p) { return p.first; }\n"
                    "}\n"
                    "void test() {\n"
                    "    std::pair<int, float> p;\n"
                    "    std::get<0>(p);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_swap) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T>\n"
                                   "void swap(T& a, T& b) { T tmp = a; a = b; b = tmp; }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    int a = 1, b = 2;\n"
                                   "    std::swap(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "swap"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_function_call) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename Sig> class function;\n"
                                   "template<typename R, typename... Args>\n"
                                   "class function<R(Args...)> {\n"
                                   "public:\n"
                                   "    R operator()(Args... args) { return R(); }\n"
                                   "};\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    std::function<int(int)> fn;\n"
                                   "    fn(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "operator()"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_bind) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename F, typename... Args>\n"
                                   "void bind(F fn, Args... args) {}\n"
                                   "}\n"
                                   "void handler(int x) {}\n"
                                   "void test() {\n"
                                   "    std::bind(handler, 42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "bind"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_ref) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class reference_wrapper {\n"
                    "public:\n"
                    "    T& get() { static T val; return val; }\n"
                    "};\n"
                    "template<typename T>\n"
                    "reference_wrapper<T> ref(T& val) { return reference_wrapper<T>(); }\n"
                    "}\n"
                    "void test() {\n"
                    "    int x = 42;\n"
                    "    std::ref(x);\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "ref"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_cref) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "template<typename T> class reference_wrapper {};\n"
        "template<typename T>\n"
        "reference_wrapper<const T> cref(const T& val) { return reference_wrapper<const T>(); }\n"
        "}\n"
        "void test() {\n"
        "    int x = 42;\n"
        "    std::cref(x);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "cref"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_invoke) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename F, typename... Args>\n"
                                   "void invoke(F fn, Args... args) {}\n"
                                   "}\n"
                                   "void handler(int x) {}\n"
                                   "void test() {\n"
                                   "    std::invoke(handler, 42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "invoke"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_make_optional) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> class optional {\n"
                                   "public:\n"
                                   "    T& value() { static T val; return val; }\n"
                                   "};\n"
                                   "template<typename T>\n"
                                   "optional<T> make_optional(T val) { return optional<T>(); }\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    auto opt = std::make_optional(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_optional"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_make_unique) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class unique_ptr {\n"
                    "public:\n"
                    "    T* operator->() { return (T*)0; }\n"
                    "};\n"
                    "template<typename T, typename... Args>\n"
                    "unique_ptr<T> make_unique(Args... args) { return unique_ptr<T>(); }\n"
                    "}\n"
                    "class Widget { public: void draw() {} };\n"
                    "void test() {\n"
                    "    auto p = std::make_unique<Widget>();\n"
                    "    p->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_unique"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_make_shared) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "namespace std {\n"
                    "template<typename T> class shared_ptr {\n"
                    "public:\n"
                    "    T* operator->() { return (T*)0; }\n"
                    "};\n"
                    "template<typename T, typename... Args>\n"
                    "shared_ptr<T> make_shared(Args... args) { return shared_ptr<T>(); }\n"
                    "}\n"
                    "class Widget { public: void draw() {} };\n"
                    "void test() {\n"
                    "    auto p = std::make_shared<Widget>();\n"
                    "    p->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_shared"), 0);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_forward) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& forward(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "void sink(int x) {}\n"
                                   "template<typename T>\n"
                                   "void relay(T&& arg) {\n"
                                   "    sink(std::forward<T>(arg));\n"
                                   "}\n"
                                   "void test() {\n"
                                   "    relay(42);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "relay"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_stl_move) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& move(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    Widget w2 = std::move(w);\n"
                                   "    w2.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_array) {
    CBMFileResult *r = extract_c("\n"
                                 "void action_a(void) {}\n"
                                 "void action_b(void) {}\n"
                                 "\n"
                                 "typedef void (*action_fn)(void);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    action_fn table[2];\n"
                                 "    table[0] = action_a;\n"
                                 "    table[1] = action_b;\n"
                                 "    action_a();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "action_a"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_struct_array) {
    CBMFileResult *r = extract_c("\n"
                                 "void do_open(void) {}\n"
                                 "void do_close(void) {}\n"
                                 "\n"
                                 "struct Command {\n"
                                 "    const char* name;\n"
                                 "    void (*handler)(void);\n"
                                 "};\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Command cmds[2];\n"
                                 "    cmds[0].handler = do_open;\n"
                                 "    cmds[1].handler = do_close;\n"
                                 "    do_open();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "do_open"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_vtable_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "void impl_start(void) {}\n"
                                 "void impl_stop(void) {}\n"
                                 "\n"
                                 "struct VTable {\n"
                                 "    void (*start)(void);\n"
                                 "    void (*stop)(void);\n"
                                 "};\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct VTable vt;\n"
                                 "    vt.start = impl_start;\n"
                                 "    vt.stop = impl_stop;\n"
                                 "    impl_start();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "impl_start"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_return) {
    CBMFileResult *r = extract_c("\n"
                                 "void target_func(void) {}\n"
                                 "\n"
                                 "typedef void (*fn_t)(void);\n"
                                 "\n"
                                 "fn_t get_handler(void) {\n"
                                 "    return target_func;\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    fn_t fn = get_handler();\n"
                                 "    fn();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "get_handler"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_param) {
    CBMFileResult *r = extract_c("\n"
                                 "void worker(void) {}\n"
                                 "\n"
                                 "void dispatch(void (*fn)(void)) {\n"
                                 "    fn();\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    dispatch(worker);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "dispatch"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_dispatch_table) {
    CBMFileResult *r = extract_c("\n"
                                 "void handle_event_a(void) {}\n"
                                 "void handle_event_b(void) {}\n"
                                 "\n"
                                 "typedef void (*handler_t)(void);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    handler_t handlers[2];\n"
                                 "    handlers[0] = handle_event_a;\n"
                                 "    handlers[1] = handle_event_b;\n"
                                 "    handle_event_a();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle_event_a"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_cast) {
    CBMFileResult *r = extract_c("\n"
                                 "int real_func(int x) { return x; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    void* ptr = (void*)real_func;\n"
                                 "    int (*fn)(int) = (int(*)(int))ptr;\n"
                                 "    real_func(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "real_func"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_callback_registration) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef void (*callback_t)(int);\n"
                                 "\n"
                                 "void on_data(int val) {}\n"
                                 "\n"
                                 "void register_callback(callback_t cb) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    register_callback(on_data);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "register_callback"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_func_ptr_typedef_usage) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef int (*compare_fn)(const void*, const void*);\n"
                                 "\n"
                                 "int my_compare(const void* a, const void* b) { return 0; }\n"
                                 "\n"
                                 "void sort_items(compare_fn cmp) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    sort_items(my_compare);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "sort_items"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_qsort) {
    CBMFileResult *r = extract_c(
        "\n"
        "int cmp_int(const void* a, const void* b) { return 0; }\n"
        "\n"
        "void qsort(void* base, int nmemb, int size, int (*cmp)(const void*, const void*));\n"
        "\n"
        "void test() {\n"
        "    int arr[5];\n"
        "    qsort(arr, 5, sizeof(int), cmp_int);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "qsort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_handle) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Impl;\n"
                                 "typedef struct Impl* Handle;\n"
                                 "\n"
                                 "void handle_use(Handle h) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    Handle h;\n"
                                 "    handle_use(h);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle_use"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_void_ptr) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Data { int value; };\n"
                                 "\n"
                                 "void process(void* ctx) {\n"
                                 "    struct Data* d = (struct Data*)ctx;\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Data d;\n"
                                 "    process(&d);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_forward_decl) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Opaque;\n"
                                 "\n"
                                 "struct Opaque* create_opaque(void);\n"
                                 "void destroy_opaque(struct Opaque* o);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Opaque* o = create_opaque();\n"
                                 "    destroy_opaque(o);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "create_opaque"), 0);
    ASSERT_GTE(find_resolved(r, "test", "destroy_opaque"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_pimpl) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Widget;\n"
                                 "\n"
                                 "struct Widget* widget_create(void);\n"
                                 "void widget_draw(struct Widget* w);\n"
                                 "void widget_destroy(struct Widget* w);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Widget* w = widget_create();\n"
                                 "    widget_draw(w);\n"
                                 "    widget_destroy(w);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "widget_create"), 0);
    ASSERT_GTE(find_resolved(r, "test", "widget_draw"), 0);
    ASSERT_GTE(find_resolved(r, "test", "widget_destroy"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_typedef_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef struct {\n"
                                 "    int x;\n"
                                 "    int y;\n"
                                 "} Point;\n"
                                 "\n"
                                 "void use_point(Point* p) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    Point p;\n"
                                 "    use_point(&p);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_opaque_enum_flags) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef enum {\n"
                                 "    FLAG_A = 1,\n"
                                 "    FLAG_B = 2,\n"
                                 "    FLAG_C = 4\n"
                                 "} Flags;\n"
                                 "\n"
                                 "void apply_flags(Flags f) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    apply_flags(FLAG_A);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "apply_flags"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_flex_array_member) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Message {\n"
                                 "    int length;\n"
                                 "    char data[];\n"
                                 "};\n"
                                 "\n"
                                 "void process_msg(struct Message* m) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Message* m;\n"
                                 "    process_msg(m);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process_msg"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_flex_array_access) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Buffer {\n"
                                 "    int size;\n"
                                 "    unsigned char data[];\n"
                                 "};\n"
                                 "\n"
                                 "void read_buffer(struct Buffer* b) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Buffer* buf;\n"
                                 "    read_buffer(buf);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "read_buffer"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_flex_array_nested) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Header { int type; };\n"
                                 "struct Packet {\n"
                                 "    struct Header hdr;\n"
                                 "    int payload_len;\n"
                                 "    char payload[];\n"
                                 "};\n"
                                 "\n"
                                 "void send_packet(struct Packet* p) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Packet* pkt;\n"
                                 "    send_packet(pkt);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "send_packet"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_flex_array_malloc) {
    CBMFileResult *r = extract_c("\n"
                                 "void* malloc(unsigned long size);\n"
                                 "\n"
                                 "struct DynArray {\n"
                                 "    int count;\n"
                                 "    int items[];\n"
                                 "};\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct DynArray* arr = (struct "
                                 "DynArray*)malloc(sizeof(struct DynArray) + 10 * sizeof(int));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "malloc"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_literal_arg) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "void draw_point(struct Point p) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    draw_point((struct Point){1, 2});\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_literal_assign) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "void use_point(struct Point* p) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Point p = (struct Point){10, 20};\n"
                                 "    use_point(&p);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_literal_array) {
    CBMFileResult *r = extract_c("\n"
                                 "void process_ints(int* arr, int count) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    process_ints((int[]){1, 2, 3}, 3);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process_ints"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_literal_nested) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int val; };\n"
                                 "struct Outer { struct Inner inner; int extra; };\n"
                                 "\n"
                                 "void use_outer(struct Outer* o) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o = (struct Outer){{42}, 10};\n"
                                 "    use_outer(&o);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_outer"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_literal_return) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Point { int x; int y; };\n"
                                 "\n"
                                 "struct Point make_point(int x, int y) {\n"
                                 "    return (struct Point){x, y};\n"
                                 "}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Point p = make_point(1, 2);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "make_point"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_generic_basic) {
    CBMFileResult *r = extract_c("\n"
                                 "int f_int(int x) { return x; }\n"
                                 "float f_float(float x) { return x; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int x = 5;\n"
                                 "    f_int(x);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "f_int");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_generic_macro) {
    CBMFileResult *r = extract_c("\n"
                                 "const char* type_name_int(void) { return \"int\"; }\n"
                                 "const char* type_name_float(void) { return \"float\"; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    type_name_int();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "type_name_int");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_generic_default) {
    CBMFileResult *r = extract_c("\n"
                                 "void handle_default(void) {}\n"
                                 "void handle_int(int x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    handle_default();\n"
                                 "    handle_int(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "handle_default");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_generic_nested) {
    CBMFileResult *r = extract_c("\n"
                                 "int inner_int(int x) { return x; }\n"
                                 "float inner_float(float x) { return x; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    inner_int(42);\n"
                                 "    inner_float(3.14f);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "inner_int"), 0);
    ASSERT_GTE(find_resolved(r, "test", "inner_float"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_bitfield_access) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Flags {\n"
                                 "    unsigned int read : 1;\n"
                                 "    unsigned int write : 1;\n"
                                 "    unsigned int exec : 1;\n"
                                 "};\n"
                                 "\n"
                                 "void check_flags(struct Flags* f) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Flags f;\n"
                                 "    check_flags(&f);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "check_flags"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_union_access) {
    CBMFileResult *r = extract_c("\n"
                                 "union Value {\n"
                                 "    int i;\n"
                                 "    float f;\n"
                                 "    char c;\n"
                                 "};\n"
                                 "\n"
                                 "void use_union(union Value* v) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    union Value v;\n"
                                 "    use_union(&v);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_union"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_enum_switch) {
    CBMFileResult *r = extract_c("\n"
                                 "enum Color { RED, GREEN, BLUE };\n"
                                 "\n"
                                 "void handle_red(void) {}\n"
                                 "void handle_green(void) {}\n"
                                 "void handle_blue(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    enum Color c = RED;\n"
                                 "    switch (c) {\n"
                                 "        case RED: handle_red(); break;\n"
                                 "        case GREEN: handle_green(); break;\n"
                                 "        case BLUE: handle_blue(); break;\n"
                                 "    }\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "handle_red"), 0);
    ASSERT_GTE(find_resolved(r, "test", "handle_green"), 0);
    ASSERT_GTE(find_resolved(r, "test", "handle_blue"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_goto_label) {
    CBMFileResult *r = extract_c("\n"
                                 "void cleanup(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int x = 1;\n"
                                 "    if (x) goto done;\n"
                                 "    cleanup();\n"
                                 "done:\n"
                                 "    return;\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_var_args_func) {
    CBMFileResult *r = extract_c("\n"
                                 "void log_msg(const char* fmt, ...) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    log_msg(\"value=%d\", 42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "log_msg"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_inline_func) {
    CBMFileResult *r = extract_c("\n"
                                 "static inline int square(int x) { return x * x; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int r = square(5);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "square"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_static_func) {
    CBMFileResult *r = extract_c("\n"
                                 "static void helper(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    helper();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "helper"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_extern_func) {
    CBMFileResult *r = extract_c("\n"
                                 "extern void external_func(int x);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    external_func(42);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "external_func"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_nested_struct) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Inner { int value; };\n"
                                 "struct Outer {\n"
                                 "    struct Inner inner;\n"
                                 "    int count;\n"
                                 "};\n"
                                 "\n"
                                 "void use_inner(struct Inner* i) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    struct Outer o;\n"
                                 "    use_inner(&o.inner);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_inner"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_typedef_chain) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef int Int32;\n"
                                 "typedef Int32 MyInt;\n"
                                 "\n"
                                 "void use_int(MyInt x) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    MyInt val = 42;\n"
                                 "    use_int(val);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "use_int"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_macro_expansion) {
    CBMFileResult *r = extract_c("\n"
                                 "void real_alloc(int size) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    real_alloc(64);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "real_alloc"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_designated_init) {
    CBMFileResult *r =
        extract_c("\n"
                  "struct Config {\n"
                  "    int width;\n"
                  "    int height;\n"
                  "    int depth;\n"
                  "};\n"
                  "\n"
                  "void apply_config(struct Config* c) {}\n"
                  "\n"
                  "void test() {\n"
                  "    struct Config cfg = { .width = 800, .height = 600, .depth = 32 };\n"
                  "    apply_config(&cfg);\n"
                  "}\n"
                  "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "apply_config"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_compound_assign) {
    CBMFileResult *r = extract_c("\n"
                                 "void accumulate(int* val, int delta) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int x = 0;\n"
                                 "    accumulate(&x, 10);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "accumulate"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_comma_expr) {
    CBMFileResult *r = extract_c("\n"
                                 "int first_op(void) { return 0; }\n"
                                 "int second_op(void) { return 1; }\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int r = (first_op(), second_op());\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "first_op"), 0);
    ASSERT_GTE(find_resolved(r, "test", "second_op"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_ternary_call_branches) {
    CBMFileResult *r = extract_c("\n"
                                 "void path_a(void) {}\n"
                                 "void path_b(void) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int cond = 1;\n"
                                 "    cond ? path_a() : path_b();\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "path_a"), 0);
    ASSERT_GTE(find_resolved(r, "test", "path_b"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_c_sizeof_expr) {
    CBMFileResult *r = extract_c("\n"
                                 "struct Data { int x; int y; int z; };\n"
                                 "\n"
                                 "void alloc(int size) {}\n"
                                 "\n"
                                 "void test() {\n"
                                 "    alloc(sizeof(struct Data));\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "alloc"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_placement_new) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Widget {\n"
                    "public:\n"
                    "    Widget() {}\n"
                    "    void draw() {}\n"
                    "};\n"
                    "\n"
                    "void* operator new(unsigned long size, void* ptr) { return ptr; }\n"
                    "\n"
                    "void test() {\n"
                    "    char buffer[64];\n"
                    "    Widget* w = new(buffer) Widget();\n"
                    "    w->draw();\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_placement_new_array) {
    CBMFileResult *r =
        extract_cpp("\n"
                    "class Widget { public: void draw() {} };\n"
                    "\n"
                    "void* operator new(unsigned long size, void* ptr) { return ptr; }\n"
                    "\n"
                    "void test() {\n"
                    "    char pool[256];\n"
                    "    Widget* arr = new(pool) Widget[10];\n"
                    "}\n"
                    "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_throw_constructor) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class MyError {\n"
                                   "public:\n"
                                   "    MyError(const char* msg) {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    throw MyError(\"something failed\");\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "MyError");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_throw_rethrow) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Error {};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    try {\n"
                                   "        throw Error();\n"
                                   "    } catch (...) {\n"
                                   "        throw;\n"
                                   "    }\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_std_move_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& move(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void transfer() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    std::move(w).transfer();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "transfer"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_std_forward_method) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& forward(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void process() {}\n"
                                   "};\n"
                                   "\n"
                                   "template<typename T>\n"
                                   "void relay(T&& obj) {\n"
                                   "    std::forward<T>(obj).process();\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    relay(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "relay"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_move_assign_chain) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& move(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {\n"
                                   "public:\n"
                                   "    void draw() {}\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w1;\n"
                                   "    auto w2 = std::move(w1);\n"
                                   "    w2.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_conversion_operator_explicit) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Wrapper {\n"
                                   "public:\n"
                                   "    explicit operator bool() { return true; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Wrapper w;\n"
                                   "    if ((bool)w) {}\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "operator bool");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_conversion_operator_implicit) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "class WidgetWrapper {\n"
                                   "public:\n"
                                   "    operator Widget() { return Widget{}; }\n"
                                   "};\n"
                                   "\n"
                                   "void test() {\n"
                                   "    WidgetWrapper ww;\n"
                                   "    Widget w = ww;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "operator Widget");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_adlfrom_arg_namespace) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace gfx {\n"
                                   "    class Widget { public: int data; };\n"
                                   "    void serialize(Widget& w) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    gfx::Widget w;\n"
                                   "    serialize(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "serialize");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_adlswap) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace custom {\n"
                                   "    class Type { public: int val; };\n"
                                   "    void swap(Type& a, Type& b) {}\n"
                                   "}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    custom::Type a, b;\n"
                                   "    swap(a, b);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "swap");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_overload_lvalue_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "class Widget {};\n"
                                   "\n"
                                   "void process(Widget& w) {}\n"
                                   "void process(Widget&& w) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    process(w);\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_overload_rvalue_ref) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "template<typename T> T&& move(T& arg) { return (T&&)arg; }\n"
                                   "}\n"
                                   "\n"
                                   "class Widget {};\n"
                                   "\n"
                                   "void process(Widget& w) {}\n"
                                   "void process(Widget&& w) {}\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    process(std::move(w));\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "process"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_sfinaeenable_if) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T = void> struct enable_if {};\n"
        "    template<class T> struct enable_if<true, T> { typedef T type; };\n"
        "    template<class T> struct is_integral { static const bool value = true; };\n"
        "}\n"
        "\n"
        "template<typename T>\n"
        "typename std::enable_if<std::is_integral<T>::value, T>::type\n"
        "square(T x) { return x * x; }\n"
        "\n"
        "void test() {\n"
        "    int r = square(5);\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "square"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_sfinaevoid_t) {
    CBMFileResult *r = extract_cpp("\n"
                                   "namespace std {\n"
                                   "    template<typename...> using void_t = void;\n"
                                   "}\n"
                                   "\n"
                                   "class Widget { public: void draw() {} };\n"
                                   "\n"
                                   "void test() {\n"
                                   "    Widget w;\n"
                                   "    w.draw();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "draw"), 0);
    cbm_free_result(r);
    PASS();
}

/* DLL resolve LSP tests removed after the associated builds received a
 * Windows Defender verdict. The opaque verdict did not prove which feature
 * caused it; see issue #89 for the historical observation. */

TEST(clsp_dll_custom_resolver) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef int (*ProcessFunc)(const char*);\n"
                                 "void* Resolve(const char* name);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    ProcessFunc proc = (ProcessFunc)Resolve(\"ProcessData\");\n"
                                 "    proc(\"input\");\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "external.ProcessData"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_cpp_static_cast) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "typedef void (*RenderFunc)(void);\n"
        "void* LoadSymbol(const char* name);\n"
        "\n"
        "void test() {\n"
        "    RenderFunc render = static_cast<RenderFunc>(LoadSymbol(\"RenderFrame\"));\n"
        "    render();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "external.RenderFrame"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_reinterpret_cast) {
    CBMFileResult *r = extract_cpp("\n"
                                   "typedef void (*ShutdownFunc)(void);\n"
                                   "void* GetSymbol(void* lib, const char* sym);\n"
                                   "\n"
                                   "void test() {\n"
                                   "    void* lib;\n"
                                   "    ShutdownFunc shutdown = "
                                   "reinterpret_cast<ShutdownFunc>(GetSymbol(lib, \"Shutdown\"));\n"
                                   "    shutdown();\n"
                                   "}\n"
                                   "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "external.Shutdown"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_no_false_positive_nonfp) {
    CBMFileResult *r = extract_c("\n"
                                 "char* lookup(const char* key);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    char* val = lookup(\"some_key\");\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "external.some_key");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_no_false_positive_no_cast) {
    CBMFileResult *r = extract_c("\n"
                                 "int find(const char* name);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    int result = find(\"SomeFunc\");\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "external.SomeFunc");
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_multiple_functions) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef void (*FuncA)(void);\n"
                                 "typedef int (*FuncB)(int);\n"
                                 "void* Resolve(const char* name);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    FuncA a = (FuncA)Resolve(\"Alpha\");\n"
                                 "    FuncB b = (FuncB)Resolve(\"Beta\");\n"
                                 "    a();\n"
                                 "    b(1);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(find_resolved(r, "test", "external.Alpha"), 0);
    ASSERT_GTE(find_resolved(r, "test", "external.Beta"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_dll_func_ptr_typedef) {
    CBMFileResult *r = extract_c("\n"
                                 "typedef void (*callback_t)(int, int);\n"
                                 "callback_t get_callback(const char* name);\n"
                                 "\n"
                                 "void test() {\n"
                                 "    callback_t cb = get_callback(\"OnResize\");\n"
                                 "    cb(800, 600);\n"
                                 "}\n"
                                 "");
    ASSERT_NOT_NULL(r);
    cbm_free_result(r);
    PASS();
}

TEST(clsp_easy_win_sfinaeconditional_return) {
    CBMFileResult *r = extract_cpp(
        "\n"
        "namespace std {\n"
        "    template<bool B, class T, class F> struct conditional { typedef T type; };\n"
        "    template<class T, class F> struct conditional<false, T, F> { typedef F type; };\n"
        "    template<bool B, class T, class F> using conditional_t = typename "
        "conditional<B,T,F>::type;\n"
        "}\n"
        "\n"
        "class TypeA { public: void act() {} };\n"
        "class TypeB { public: void act() {} };\n"
        "\n"
        "void test() {\n"
        "    TypeA a;\n"
        "    a.act();\n"
        "}\n"
        "");
    ASSERT_NOT_NULL(r);
    (void)find_resolved(r, "test", "act");
    cbm_free_result(r);
    PASS();
}

/* Reproduce-first guard for the Linux-kernel full-index O(n^2) hang.
 *
 * In `full` mode the pipeline builds ONE project-wide C cross-registry
 * (cbm_c_build_cross_registry), FINALIZES it (O(1) hash lookups), then shares it
 * READ-ONLY across the parallel resolve workers (ctx.registry_shared = true).
 * cbm_run_c_lsp_cross_with_registry must therefore NOT mutate it.
 *
 * Bug: c_lsp.c:4323 (and 4628/4201/4426) ignore registry_shared and add_func into
 * the shared, already-finalized registry. Each post-finalize add lands in a tail
 * the hash index does not cover, so lookup_func_self/lookup_method_self linear-scan
 * that ever-growing tail on every lookup (type_registry.c:280-286, 186-195). Across
 * 89k kernel files doing millions of lookups => O(files * defs) (the >6-min hang),
 * plus an 11-thread heap race (c_lsp.c:4146-4152 warns of the SIGSEGV).
 *
 * INVARIANT (green <=> fixed): resolve leaves the finalized shared registry's
 * func_count/type_count unchanged. RED on the unguarded code; GREEN once every
 * mutation site honors !registry_shared. */
TEST(clsp_tier2_shared_registry_readonly_c) {
    CBMArena arena;
    cbm_arena_init(&arena);
    /* stdlib-only project registry, finalized inside the builder */
    CBMTypeRegistry *reg = cbm_c_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int funcs_before = reg->func_count;
    int types_before = reg->type_count;
    /* A C translation unit defining functions absent from the shared registry; a
     * correct read-only resolve must not register them into it. */
    const char *src = "struct Node { int v; };\n"
                      "struct Node *make_node(int v);\n"
                      "int helper(int x) { return x + 1; }\n"
                      "int caller(void) { return helper(make_node(7)->v); }\n";
    CBMResolvedCallArray out = {0};
    cbm_run_c_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod",
                                      /*cpp_mode=*/false, reg, /*include_paths=*/NULL,
                                      /*include_ns_qns=*/NULL, /*include_count=*/0,
                                      /*cached_tree=*/NULL, &out);
    ASSERT_EQ(reg->func_count, funcs_before);
    ASSERT_EQ(reg->type_count, types_before);
    cbm_arena_destroy(&arena);
    PASS();
}

/* The method-return refinement in the C++ class walk used to cast the chained
 * lookup result and write a scratch-arena signature into it. With the entry in
 * the sealed shared base, every other worker read that signature after the
 * arena of this file had died (ASan heap-use-after-free in c_adl_resolve on
 * dotnet/runtime, 2026-09-14). Contract: the refinement is copy-on-write into
 * the overlay; the base signature pointer never changes. min_params = 7 is a
 * marker only a COPY of the base entry carries (a fresh registration sets -1),
 * so the assertion proves the upgrade path ran, not a re-registration. */
TEST(clsp_method_return_refinement_is_copy_on_write) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry base;
    cbm_registry_init(&base, &arena);
    const CBMType *rets[2] = {cbm_type_named(&arena, "test.mod.Item"), NULL};
    CBMRegisteredFunc f;
    memset(&f, 0, sizeof(f));
    f.qualified_name = "test.mod.Box.items";
    f.short_name = "items";
    f.receiver_type = "test.mod.Box";
    f.signature = cbm_type_func(&arena, NULL, NULL, rets);
    f.min_params = 7;
    cbm_registry_add_func(&base, f);
    cbm_registry_finalize(&base);
    base.read_only = true;
    const CBMRegisteredFunc *base_entry = cbm_registry_lookup_func(&base, "test.mod.Box.items");
    ASSERT_NOT_NULL(base_entry);
    const CBMType *base_sig = base_entry->signature;
    ASSERT_EQ(base_sig->data.func.return_types[0]->kind, CBM_TYPE_NAMED);

    CBMArena scratch;
    cbm_arena_init(&scratch);
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, &scratch);
    overlay.fallback = &base;
    /* The in-class declaration refines the NAMED return to a POINTER. */
    const char *src = "struct Item { int v; };\n"
                      "struct Box {\n"
                      "    Item *items();\n"
                      "};\n";
    CBMResolvedCallArray out = {0};
    cbm_run_c_lsp_cross_with_registry(&scratch, src, (int)strlen(src), "test.mod",
                                      /*cpp_mode=*/true, &overlay, NULL, NULL, 0, NULL, &out);

    ASSERT(base_entry->signature == base_sig);
    ASSERT_EQ(base_sig->data.func.return_types[0]->kind, CBM_TYPE_NAMED);
    const CBMRegisteredFunc *refined = cbm_registry_lookup_func(&overlay, "test.mod.Box.items");
    ASSERT_NOT_NULL(refined);
    ASSERT(refined >= overlay.funcs && refined < overlay.funcs + overlay.func_count);
    ASSERT_EQ(refined->min_params, 7);
    ASSERT_EQ(refined->signature->data.func.return_types[0]->kind, CBM_TYPE_POINTER);
    cbm_arena_destroy(&scratch);
    cbm_arena_destroy(&arena);
    PASS();
}

/* A registry that is not finalized answers a symbol lookup by a linear scan
 * over every registered function. One registered without a qualified name
 * (a definition a registration could not name) is skipped by that scan, as
 * the finalized hash path skips it, instead of reaching strcmp with NULL;
 * the named function after it is still found, by types and by argument
 * count alike. */
TEST(clsp_symbol_lookup_skips_a_function_without_a_name) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &arena);
    CBMRegisteredFunc unnamed;
    memset(&unnamed, 0, sizeof(unnamed));
    unnamed.short_name = "helper";
    cbm_registry_add_func(&reg, unnamed);
    CBMRegisteredFunc named;
    memset(&named, 0, sizeof(named));
    named.qualified_name = "test.mod.helper";
    named.short_name = "helper";
    cbm_registry_add_func(&reg, named);
    ASSERT(reg.func_qn_buckets == NULL); /* the linear path is the one under test */

    const CBMType *args[1] = {NULL};
    const CBMRegisteredFunc *by_types =
        cbm_registry_lookup_symbol_by_types(&reg, "test.mod", "helper", args, 0);
    const CBMRegisteredFunc *by_args =
        cbm_registry_lookup_symbol_by_args(&reg, "test.mod", "helper", 0);
    ASSERT_NOT_NULL(by_types);
    ASSERT_NOT_NULL(by_args);
    ASSERT_STR_EQ(by_types->qualified_name, "test.mod.helper");
    ASSERT_STR_EQ(by_args->qualified_name, "test.mod.helper");
    cbm_arena_destroy(&arena);
    PASS();
}

/* The per-file overlay contract (type_registry.c chain API): a walk is handed
 * an overlay chained to a sealed base. Lookups and iterators see the base
 * through the overlay, every yielded index belongs to it.reg, a refinement is
 * copy-on-write into the overlay (the base never changes), and an overlay copy
 * shadows its base original in chained iteration. */
TEST(registry_overlay_chain_iterates_and_copies_on_write) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry base;
    cbm_registry_init(&base, &arena);
    CBMRegisteredFunc f;
    memset(&f, 0, sizeof(f));
    f.qualified_name = "pkg.alpha";
    f.short_name = "alpha";
    f.min_params = -1;
    cbm_registry_add_func(&base, f);
    f.qualified_name = "pkg.beta";
    f.short_name = "beta";
    cbm_registry_add_func(&base, f);
    CBMRegisteredType t;
    memset(&t, 0, sizeof(t));
    t.qualified_name = "pkg.T";
    t.short_name = "T";
    const char *field_names[] = {"untyped", "typed", NULL};
    const CBMType *field_types[] = {NULL, cbm_type_named(&arena, "pkg.Value"), NULL};
    t.field_names = field_names;
    t.field_types = field_types;
    cbm_registry_add_type(&base, t);
    cbm_registry_finalize(&base);
    base.read_only = true;

    CBMArena scratch;
    cbm_arena_init(&scratch);
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, &scratch);
    overlay.fallback = &base;

    /* Lookups chain through the empty overlay. */
    ASSERT_NOT_NULL(cbm_registry_lookup_func(&overlay, "pkg.alpha"));
    ASSERT_NOT_NULL(cbm_registry_lookup_type(&overlay, "pkg.T"));

    /* Chained iteration reaches the base; it.reg names where the index lives. */
    CBMFreeFuncIter it;
    cbm_registry_free_funcs_by_short_name_chain(&overlay, "alpha", &it);
    int i = cbm_free_func_iter_next(&it);
    ASSERT(i >= 0);
    ASSERT(it.reg == &base);
    ASSERT(strcmp(it.reg->funcs[i].qualified_name, "pkg.alpha") == 0);
    ASSERT_EQ(cbm_free_func_iter_next(&it), -1);
    /* The plain iterator on the overlay alone sees nothing -- unchanged. */
    cbm_registry_free_funcs_by_short_name(&overlay, "alpha", &it);
    ASSERT_EQ(cbm_free_func_iter_next(&it), -1);

    /* Copy-on-write: the refinement lands in the overlay, the base is untouched,
     * and chained lookup now returns the refined copy. */
    CBMRegisteredFunc *w = cbm_registry_func_for_update(&overlay, "pkg.alpha");
    ASSERT_NOT_NULL(w);
    ASSERT(w >= overlay.funcs && w < overlay.funcs + overlay.func_count);
    w->min_params = 2;
    ASSERT_EQ(base.funcs[0].min_params, -1);
    ASSERT_EQ(cbm_registry_lookup_func(&overlay, "pkg.alpha")->min_params, 2);
    ASSERT(cbm_registry_func_for_update(&overlay, "pkg.alpha") ==
           w); /* own entry, no second copy */
    ASSERT_EQ(overlay.func_count, 1);

    /* The base original is shadowed: chained iteration yields exactly one alpha,
     * from the overlay. */
    cbm_registry_free_funcs_by_short_name_chain(&overlay, "alpha", &it);
    int seen = 0;
    while (cbm_free_func_iter_next(&it) >= 0) {
        ASSERT(it.reg == &overlay);
        seen++;
    }
    ASSERT_EQ(seen, 1);
    /* Linear chain over everything: alpha (overlay copy) + beta (base). */
    cbm_registry_all_funcs_chain(&overlay, &it);
    seen = 0;
    while (cbm_free_func_iter_next(&it) >= 0) {
        seen++;
    }
    ASSERT_EQ(seen, 2);

    /* Types: same contract. */
    CBMTypeShortIter ti;
    cbm_registry_types_by_short_name_chain(&overlay, "T", &ti);
    int k = cbm_type_short_iter_next(&ti);
    ASSERT(k >= 0);
    ASSERT(ti.reg == &base);
    CBMRegisteredType *wt = cbm_registry_type_for_update(&overlay, "pkg.T");
    ASSERT_NOT_NULL(wt);
    ASSERT_EQ(overlay.type_count, 1);
    /* A missing type for an earlier named field must not truncate the copy. */
    bool field_slots_preserved = wt->field_types && wt->field_types != field_types &&
                                 wt->field_types[0] == NULL &&
                                 wt->field_types[1] == field_types[1] && wt->field_types[2] == NULL;
    cbm_registry_all_types_chain(&overlay, &ti);
    seen = 0;
    while (cbm_type_short_iter_next(&ti) >= 0) {
        seen++;
    }
    ASSERT_EQ(seen, 1);

    /* A sealed head refuses refinement; an unknown QN yields nothing. */
    overlay.read_only = true;
    ASSERT(cbm_registry_func_for_update(&overlay, "pkg.beta") == NULL);
    overlay.read_only = false;
    ASSERT(cbm_registry_func_for_update(&overlay, "pkg.nope") == NULL);
    ASSERT_EQ(base.func_count, 2);

    cbm_arena_destroy(&scratch);
    cbm_arena_destroy(&arena);
    ASSERT_TRUE(field_slots_preserved);
    PASS();
}

/* Direct guard for the type-name / embedded-type / free-function registry
 * indexes and their iterators (type_registry.c). Verifies that every iterator
 * preserves ascending registry order, which is part of resolver tie-breaking. */
TEST(registry_short_name_indexes) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &arena);

    /* type 0: Trait (no embeds). type 1: A impl "pkg.Trait". type 2: B impl bare
     * "Trait" AND a second embed also bare "Trait" (dedup case). type 3: C impl
     * "pkg.Other". */
    const char *a_emb[] = {"pkg.Trait", NULL};
    const char *b_emb[] = {"other.Trait", "misc.Trait", NULL}; /* two entries, bare "Trait" */
    const char *c_emb[] = {"pkg.Other", NULL};
    CBMRegisteredType t;
    memset(&t, 0, sizeof(t));
    t.qualified_name = "pkg.Trait";
    t.short_name = "Trait";
    cbm_registry_add_type(&reg, t);
    memset(&t, 0, sizeof(t));
    t.qualified_name = "pkg.A";
    t.short_name = "A";
    t.embedded_types = a_emb;
    cbm_registry_add_type(&reg, t);
    memset(&t, 0, sizeof(t));
    t.qualified_name = "pkg.B";
    t.short_name = "B";
    t.embedded_types = b_emb;
    cbm_registry_add_type(&reg, t);
    memset(&t, 0, sizeof(t));
    t.qualified_name = "pkg.C";
    t.short_name = "C";
    t.embedded_types = c_emb;
    cbm_registry_add_type(&reg, t);
    memset(&t, 0, sizeof(t));
    t.qualified_name = "other.Trait";
    t.short_name = "Trait";
    cbm_registry_add_type(&reg, t);
    memset(&t, 0, sizeof(t));
    t.qualified_name = "Trait";
    t.short_name = "Trait";
    cbm_registry_add_type(&reg, t);

    /* Populate enough distinct names to force many hash-bucket collisions, with
     * repeated short names spread across the registry. The differential check
     * below compares the index against the exact former linear-scan order. */
    for (int i = 0; i < 512; i++) {
        memset(&t, 0, sizeof(t));
        t.qualified_name = cbm_arena_sprintf(&arena, "bulk.mod%d.Name%d", i, i % 23);
        ASSERT_NOT_NULL(t.qualified_name);
        t.short_name = strrchr(t.qualified_name, '.') + 1;
        cbm_registry_add_type(&reg, t);
    }

    /* free func "helper" (x2 — different QNs), method "M.helper", free func "other". */
    CBMRegisteredFunc f;
    memset(&f, 0, sizeof(f));
    f.qualified_name = "pkg.helper";
    f.short_name = "helper";
    cbm_registry_add_func(&reg, f);
    memset(&f, 0, sizeof(f));
    f.qualified_name = "pkg.sub.helper";
    f.short_name = "helper";
    cbm_registry_add_func(&reg, f);
    memset(&f, 0, sizeof(f));
    f.qualified_name = "pkg.M.helper";
    f.short_name = "helper";
    f.receiver_type = "pkg.M"; /* method — must NOT appear in the free-func index */
    cbm_registry_add_func(&reg, f);
    memset(&f, 0, sizeof(f));
    f.qualified_name = "pkg.other";
    f.short_name = "other";
    cbm_registry_add_func(&reg, f);

    cbm_registry_finalize(&reg);
    cbm_registry_build_type_short_index(&reg);

    /* Qualified-name bare segment "Trait": types 0, 4, then the bare-QN type
     * 5. The iterator is a hash prefilter, so apply the exact predicate before
     * asserting its order just like production consumers do. */
    CBMTypeShortIter nit;
    cbm_registry_types_by_short_name(&reg, "Trait", &nit);
    {
        int expected[] = {0, 4, 5};
        int exact_count = 0;
        int candidate;
        while ((candidate = cbm_type_short_iter_next(&nit)) >= 0) {
            const char *qn = reg.types[candidate].qualified_name;
            const char *last_dot = qn ? strrchr(qn, '.') : NULL;
            const char *candidate_short = last_dot ? last_dot + 1 : qn;
            if (!candidate_short || strcmp(candidate_short, "Trait") != 0)
                continue;
            ASSERT_TRUE(exact_count < 3);
            ASSERT_EQ(candidate, expected[exact_count++]);
        }
        ASSERT_EQ(exact_count, 3);
    }
    cbm_registry_types_by_short_name(&reg, "Missing", &nit);
    {
        int exact_count = 0;
        int candidate;
        while ((candidate = cbm_type_short_iter_next(&nit)) >= 0) {
            const char *qn = reg.types[candidate].qualified_name;
            const char *last_dot = qn ? strrchr(qn, '.') : NULL;
            const char *candidate_short = last_dot ? last_dot + 1 : qn;
            if (candidate_short && strcmp(candidate_short, "Missing") == 0)
                exact_count++;
        }
        ASSERT_EQ(exact_count, 0);
    }

    for (int name_i = 0; name_i < 23; name_i++) {
        char short_name[32];
        snprintf(short_name, sizeof(short_name), "Name%d", name_i);
        cbm_registry_types_by_short_name(&reg, short_name, &nit);
        int linear_i = 0;
        for (;;) {
            int expected = -1;
            while (linear_i < reg.type_count) {
                int candidate = linear_i++;
                const char *qn = reg.types[candidate].qualified_name;
                const char *last_dot = qn ? strrchr(qn, '.') : NULL;
                const char *candidate_short = last_dot ? last_dot + 1 : qn;
                if (candidate_short && strcmp(candidate_short, short_name) == 0) {
                    expected = candidate;
                    break;
                }
            }

            int actual;
            for (;;) {
                actual = cbm_type_short_iter_next(&nit);
                if (actual < 0)
                    break;
                const char *qn = reg.types[actual].qualified_name;
                const char *last_dot = qn ? strrchr(qn, '.') : NULL;
                const char *candidate_short = last_dot ? last_dot + 1 : qn;
                if (candidate_short && strcmp(candidate_short, short_name) == 0)
                    break;
            }

            ASSERT_EQ(actual, expected);
            if (expected < 0)
                break;
        }
    }

    /* Embed index for bare "Trait": types 1 (A) then 2 (B), ascending, B once. */
    CBMTypeEmbedIter it;
    cbm_registry_types_by_embedded_bare(&reg, "Trait", &it);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), 1);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), 2);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), -1);

    /* Bare "Other": only type 3 (C). */
    cbm_registry_types_by_embedded_bare(&reg, "Other", &it);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), 3);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), -1);

    /* Bare with no implementers: empty. */
    cbm_registry_types_by_embedded_bare(&reg, "Nope", &it);
    ASSERT_EQ(cbm_type_embed_iter_next(&it), -1);

    /* Free-func index for "helper": func 0 then 1 (ascending), NOT the method (2). */
    CBMFreeFuncIter fit;
    cbm_registry_free_funcs_by_short_name(&reg, "helper", &fit);
    ASSERT_EQ(cbm_free_func_iter_next(&fit), 0);
    ASSERT_EQ(cbm_free_func_iter_next(&fit), 1);
    ASSERT_EQ(cbm_free_func_iter_next(&fit), -1);

    /* Free-func "other": only func 3. */
    cbm_registry_free_funcs_by_short_name(&reg, "other", &fit);
    ASSERT_EQ(cbm_free_func_iter_next(&fit), 3);
    ASSERT_EQ(cbm_free_func_iter_next(&fit), -1);

    /* A type appended after finalize is covered by the iterator tail. If the
     * auxiliary allocation is unavailable, the iterator falls back to the same
     * complete linear scan rather than silently dropping candidates. Keep this
     * after the other iterator assertions because their tails intentionally
     * expose post-finalize candidates for caller-side exact filtering too. */
    int tail_type_i = reg.type_count;
    memset(&t, 0, sizeof(t));
    t.qualified_name = "tail.Trait";
    t.short_name = "Trait";
    cbm_registry_add_type(&reg, t);
    cbm_registry_types_by_short_name(&reg, "Trait", &nit);
    ASSERT_EQ(cbm_type_short_iter_next(&nit), 0);
    ASSERT_EQ(cbm_type_short_iter_next(&nit), 4);
    ASSERT_EQ(cbm_type_short_iter_next(&nit), 5);
    ASSERT_EQ(cbm_type_short_iter_next(&nit), tail_type_i);
    ASSERT_EQ(cbm_type_short_iter_next(&nit), -1);

    int *saved_type_short_buckets = reg.type_short_buckets;
    reg.type_short_buckets = NULL;
    cbm_registry_types_by_short_name(&reg, "Trait", &nit);
    int fallback_expected[] = {0, 4, 5, tail_type_i};
    int fallback_count = 0;
    int candidate;
    while ((candidate = cbm_type_short_iter_next(&nit)) >= 0) {
        const char *qn = reg.types[candidate].qualified_name;
        const char *last_dot = qn ? strrchr(qn, '.') : NULL;
        const char *candidate_short = last_dot ? last_dot + 1 : qn;
        if (!candidate_short || strcmp(candidate_short, "Trait") != 0)
            continue;
        ASSERT_TRUE(fallback_count < 4);
        ASSERT_EQ(candidate, fallback_expected[fallback_count++]);
    }
    ASSERT_EQ(fallback_count, 4);
    reg.type_short_buckets = saved_type_short_buckets;

    /* A failed rebuild must discard the previous auxiliary index. Re-finalize
     * after adding the tail type so the QN boundary advances, then force arena
     * exhaustion for the optional rebuild. The iterator must fall back to the
     * complete linear scan instead of retaining the stale pre-tail index. */
    cbm_registry_finalize(&reg);
    int saved_nblocks = arena.nblocks;
    size_t saved_used = arena.used;
    arena.nblocks = CBM_ARENA_MAX_BLOCKS;
    arena.used = arena.block_size;
    cbm_registry_build_type_short_index(&reg);
    arena.nblocks = saved_nblocks;
    arena.used = saved_used;
    ASSERT_NULL(reg.type_short_buckets);
    ASSERT_NULL(reg.type_short_entries);
    ASSERT_EQ(reg.type_short_bucket_count, 0);

    cbm_registry_types_by_short_name(&reg, "Trait", &nit);
    fallback_count = 0;
    while ((candidate = cbm_type_short_iter_next(&nit)) >= 0) {
        const char *qn = reg.types[candidate].qualified_name;
        const char *last_dot = qn ? strrchr(qn, '.') : NULL;
        const char *candidate_short = last_dot ? last_dot + 1 : qn;
        if (!candidate_short || strcmp(candidate_short, "Trait") != 0)
            continue;
        ASSERT_TRUE(fallback_count < 4);
        ASSERT_EQ(candidate, fallback_expected[fallback_count++]);
    }
    ASSERT_EQ(fallback_count, 4);

    cbm_arena_destroy(&arena);
    PASS();
}

/* ── Suite ─────────────────────────────────────────────────────── */

/* C++ sibling guard: the same shared-registry read-only invariant for the
 * C++-only mutation sites — method registration (c_lsp.c:4760), template
 * type-param scan (4558), default-arg min_params scan (4333). RED while those
 * sites ignore registry_shared; GREEN once guarded. (Latent O(n^2)+race for large
 * C++ codebases like LLVM/bitcoin — not the kernel, which is C.) */
TEST(clsp_tier2_shared_registry_readonly_cpp) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg = cbm_c_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int funcs_before = reg->func_count;
    int types_before = reg->type_count;
    const char *src = "template <typename T> struct Holder { T get(); };\n"
                      "struct Box { int unwrap(); };\n"
                      "int Box::unwrap() { return 0; }\n"
                      "int with_default(int a, int b = 2) { return a + b; }\n"
                      "int caller(Box *b) { return b->unwrap() + with_default(1); }\n";
    CBMResolvedCallArray out = {0};
    cbm_run_c_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod",
                                      /*cpp_mode=*/true, reg, /*include_paths=*/NULL,
                                      /*include_ns_qns=*/NULL, /*include_count=*/0,
                                      /*cached_tree=*/NULL, &out);
    ASSERT_EQ(reg->func_count, funcs_before);
    ASSERT_EQ(reg->type_count, types_before);
    cbm_arena_destroy(&arena);
    PASS();
}

static CBMLSPDef clsp_cpp_type_def(const char *qn, const char *module, const char *bases,
                                   CBMLanguage lang) {
    const char *dot = strrchr(qn, '.');
    CBMLSPDef d = {.qualified_name = qn,
                   .short_name = dot ? dot + 1 : qn,
                   .label = "Class",
                   .def_module_qn = module,
                   .embedded_types = bases,
                   .lang = lang};
    return d;
}

static CBMLSPDef clsp_cpp_method_def(const char *qn, const char *receiver, const char *module) {
    const char *dot = strrchr(qn, '.');
    CBMLSPDef d = {.qualified_name = qn,
                   .short_name = dot ? dot + 1 : qn,
                   .label = "Method",
                   .receiver_type = receiver,
                   .def_module_qn = module,
                   .return_types = "int",
                   .lang = CBM_LANG_CPP};
    return d;
}

/* Base i of the registered type qn, or NULL. */
static const char *clsp_cpp_base(const CBMTypeRegistry *reg, const char *qn, int i) {
    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, qn);
    if (!rt || !rt->embedded_types) {
        return NULL;
    }
    for (int j = 0; j < i; j++) {
        if (!rt->embedded_types[j]) {
            return NULL;
        }
    }
    return rt->embedded_types[i];
}

/* A C++ base is registered as written, so one declared in another file or
 * written with "::" (`class Memory : public detail::Buffer`) never reached the
 * base's members. The shared registry resolves each base once, from the
 * DERIVED class's position: its scopes innermost first, its own file before
 * the others, and only to the one C++ type a scope names. What it cannot know
 * stays as written: a using-directive, an include, a bare name at the global
 * scope, a name two files declare, a C or Python type, the class itself. */
TEST(clsp_cpp_shared_registry_resolves_bases_from_the_derived_class) {
    const CBMLanguage cpp = CBM_LANG_CPP;
    CBMLSPDef defs[] = {
        clsp_cpp_type_def("p.src.buffer.app.detail.Buffer", "p.src.buffer", NULL, cpp),
        clsp_cpp_type_def("p.src.other_buffer.other.Buffer", "p.src.other_buffer", NULL, cpp),
        clsp_cpp_type_def("p.src.memory.app.Memory", "p.src.memory", "detail::Buffer", cpp),
        clsp_cpp_type_def("p.src.memory.app.Rooted", "p.src.memory", "::other::Buffer", cpp),
        clsp_cpp_type_def("p.src.memory.app.Both", "p.src.memory", "detail::Buffer|Unknown", cpp),
        clsp_cpp_type_def("p.src.memory.Pool", "p.src.memory", "Buffer", cpp),
        clsp_cpp_type_def("p.src.lib.Shape", "p.src.lib", NULL, cpp),
        clsp_cpp_type_def("p.src.geo.app.Shape", "p.src.geo", NULL, cpp),
        clsp_cpp_type_def("p.src.lib.app.Circle", "p.src.lib", "Shape", cpp),
        clsp_cpp_type_def("p.src.lib.app.Square", "p.src.lib", "::Shape", cpp),
        clsp_cpp_type_def("p.src.outer.app.Outer", "p.src.outer", NULL, cpp),
        clsp_cpp_type_def("p.src.outer.app.Outer.Sibling", "p.src.outer", NULL, cpp),
        clsp_cpp_type_def("p.src.outer.app.Outer.Inner", "p.src.outer", "Sibling", cpp),
        clsp_cpp_type_def("p.src.widget.ui.Base", "p.src.widget", NULL, cpp),
        clsp_cpp_type_def("p.src.panel.ui.Base", "p.src.panel", NULL, cpp),
        clsp_cpp_type_def("p.src.widget.ui.Button", "p.src.widget", "Base", cpp),
        clsp_cpp_type_def("p.src.dialog.ui.Dialog", "p.src.dialog", "Base", cpp),
        clsp_cpp_type_def("p.test.a_test.Fixture", "p.test.a_test", NULL, cpp),
        clsp_cpp_type_def("p.test.b_test.Fixture", "p.test.b_test", NULL, cpp),
        clsp_cpp_type_def("p.test.a_test.ATest", "p.test.a_test", "Fixture", cpp),
        clsp_cpp_type_def("p.test.c_test.CTest", "p.test.c_test", "Fixture", cpp),
        clsp_cpp_type_def("p.test.c_test.QTest", "p.test.c_test", "::Fixture", cpp),
        clsp_cpp_type_def("p.src.cnode.Node", "p.src.cnode", NULL, CBM_LANG_C),
        clsp_cpp_type_def("p.src.tree.app.Tree", "p.src.tree", "::Node", cpp),
        clsp_cpp_type_def("p.lib.leaf.Leaf", "p.lib.leaf", NULL, CBM_LANG_PYTHON),
        clsp_cpp_type_def("p.src.tree.app.Branch", "p.src.tree", "::Leaf", cpp),
        clsp_cpp_type_def("p.src.kern.gpu.Kernel", "p.src.kern", NULL, CBM_LANG_CUDA),
        clsp_cpp_type_def("p.src.run.gpu.Runner", "p.src.run", "Kernel", cpp),
        clsp_cpp_type_def("p.src.loop.app.Loop", "p.src.loop", "Loop", cpp),
        /* index.h: its definitions are named under the directory. */
        clsp_cpp_type_def("p.src.app.Gadget", "p.src.index", NULL, cpp),
        clsp_cpp_type_def("p.src.phone.app.Phone", "p.src.phone", "Gadget", cpp),
        /* A type whose QN does not carry its module: it might be the one. */
        clsp_cpp_type_def("x.app.Part", "p.src.part", NULL, cpp),
        clsp_cpp_type_def("p.src.part2.app.Part", "p.src.part2", NULL, cpp),
        clsp_cpp_type_def("p.src.engine.app.Engine", "p.src.engine", "Part", cpp),
    };
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg =
        cbm_c_build_cross_registry(&arena, defs, (int)(sizeof(defs) / sizeof(defs[0])));
    ASSERT_NOT_NULL(reg);
    ASSERT_TRUE(reg->read_only);
    /* Resolved. */
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.memory.app.Memory", 0),
                  "p.src.buffer.app.detail.Buffer");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.memory.app.Rooted", 0),
                  "p.src.other_buffer.other.Buffer");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.memory.app.Both", 0), "p.src.buffer.app.detail.Buffer");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.memory.app.Both", 1), "Unknown");
    ASSERT_NULL(clsp_cpp_base(reg, "p.src.memory.app.Both", 2));
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.lib.app.Circle", 0), "p.src.geo.app.Shape");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.lib.app.Square", 0), "p.src.lib.Shape");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.outer.app.Outer.Inner", 0),
                  "p.src.outer.app.Outer.Sibling");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.widget.ui.Button", 0), "p.src.widget.ui.Base");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.test.a_test.ATest", 0), "p.test.a_test.Fixture");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.run.gpu.Runner", 0), "p.src.kern.gpu.Kernel");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.phone.app.Phone", 0), "p.src.app.Gadget");
    /* Left as written. */
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.memory.Pool", 0), "Buffer");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.dialog.ui.Dialog", 0), "Base");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.test.c_test.CTest", 0), "Fixture");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.test.c_test.QTest", 0), "::Fixture");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.tree.app.Tree", 0), "::Node");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.tree.app.Branch", 0), "::Leaf");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.loop.app.Loop", 0), "Loop");
    ASSERT_STR_EQ(clsp_cpp_base(reg, "p.src.engine.app.Engine", 0), "Part");
    cbm_arena_destroy(&arena);
    PASS();
}

/* A call through such a base binds the base's method, never the namesake
 * class in another namespace; a diamond binds once, and a call through two
 * classes that name each other as bases ends at the lookup depth bound (the
 * run returns). That call's own row, for a method no class declares, is no
 * edge: the graph finds a C or C++ target by its exact QN only. */
TEST(clsp_cpp_call_through_resolved_base_binds_the_base_method) {
    const CBMLanguage cpp = CBM_LANG_CPP;
    CBMLSPDef defs[] = {
        clsp_cpp_type_def("p.src.buffer.app.detail.Buffer", "p.src.buffer", NULL, cpp),
        clsp_cpp_method_def("p.src.buffer.app.detail.Buffer.push", "p.src.buffer.app.detail.Buffer",
                            "p.src.buffer"),
        clsp_cpp_type_def("p.src.other_buffer.other.Buffer", "p.src.other_buffer", NULL, cpp),
        clsp_cpp_method_def("p.src.other_buffer.other.Buffer.push",
                            "p.src.other_buffer.other.Buffer", "p.src.other_buffer"),
        clsp_cpp_type_def("p.src.memory.app.Memory", "p.src.memory", "detail::Buffer", cpp),
        clsp_cpp_type_def("p.src.shapes.app.Top", "p.src.shapes", NULL, cpp),
        clsp_cpp_method_def("p.src.shapes.app.Top.top_only", "p.src.shapes.app.Top",
                            "p.src.shapes"),
        clsp_cpp_type_def("p.src.shapes.app.Left", "p.src.shapes", "Top", cpp),
        clsp_cpp_type_def("p.src.shapes.app.Right", "p.src.shapes", "Top", cpp),
        clsp_cpp_type_def("p.src.shapes.app.Bottom", "p.src.shapes", "Left|Right", cpp),
        clsp_cpp_type_def("p.src.cycle.app.Ping", "p.src.cycle", "Pong", cpp),
        clsp_cpp_type_def("p.src.cycle.app.Pong", "p.src.cycle", "Ping", cpp),
    };
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg =
        cbm_c_build_cross_registry(&arena, defs, (int)(sizeof(defs) / sizeof(defs[0])));
    ASSERT_NOT_NULL(reg);
    const char *src = "namespace app {\n"
                      "void fill(Memory &m) { m.push(1); }\n"
                      "int reach(Bottom &b) { return b.top_only(); }\n"
                      "void spin(Ping &p) { p.nothing(); }\n"
                      "}\n";
    CBMResolvedCallArray out = {0};
    cbm_run_c_lsp_cross_with_registry(&arena, src, (int)strlen(src), "p.src.fill",
                                      /*cpp_mode=*/true, reg, NULL, NULL, 0, NULL, &out);
    int base_push = 0;
    int other_push = 0;
    int top_only = 0;
    for (int i = 0; i < out.count; i++) {
        const CBMResolvedCall *c = &out.items[i];
        if (!c->callee_qn || c->reason) {
            continue;
        }
        bool base_dispatch = c->strategy && strcmp(c->strategy, "lsp_base_dispatch") == 0;
        base_push +=
            strcmp(c->callee_qn, "p.src.buffer.app.detail.Buffer.push") == 0 && base_dispatch;
        other_push += strcmp(c->callee_qn, "p.src.other_buffer.other.Buffer.push") == 0;
        top_only += strcmp(c->callee_qn, "p.src.shapes.app.Top.top_only") == 0 && base_dispatch;
    }
    cbm_arena_destroy(&arena);
    ASSERT_EQ(base_push, 1);
    ASSERT_EQ(other_push, 0);
    ASSERT_EQ(top_only, 1);
    PASS();
}

/* Cross-language check of the same Tier-2 shared-registry read-only invariant for
 * the other languages that build a shared cross-registry (py, c#, ts, go). The
 * registry-level seal (type_registry.c: add_func/_type no-op when reg->read_only)
 * guards all of them at one chokepoint. Each test: build+finalize the shared
 * registry, resolve a source, assert func_count/type_count are unchanged. (TS
 * deliberately mutates a per-file OVERLAY chained to the base — the base must
 * still be untouched.) */
TEST(seal_py_shared_registry_readonly) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg = cbm_py_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int fb = reg->func_count, tb = reg->type_count;
    const char *src = "def helper(x):\n    return x + 1\n\ndef caller():\n    return helper(1)\n";
    CBMResolvedCallArray out = {0};
    cbm_run_py_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod", reg, NULL, NULL,
                                       0, NULL, &out, NULL);
    ASSERT_EQ(reg->func_count, fb);
    ASSERT_EQ(reg->type_count, tb);
    cbm_arena_destroy(&arena);
    PASS();
}

/* Sibling of seal_py_shared_registry_readonly at the FIELD-ARRAY granularity.
 *
 * The count-based seal tests only catch mutations routed through
 * cbm_registry_add_func/_type (which the read_only seal no-ops). But
 * py_register_instance_field (py_lsp.c:495), invoked from the `self.x = ...`
 * assignment handler (py_lsp.c:1616), writes the registered type's
 * field_names/field_types arrays DIRECTLY (py_lsp.c:517 in-place; :543-544 pointer
 * reassign) with NO read_only guard — bypassing the seal. In the fused parallel
 * resolve path pass_parallel.c:2726 hands EVERY worker the one shared, finalized,
 * read_only registry (pipeline.c:901 → cbm_py_build_cross_registry), so this is a
 * cross-thread data race AND a cross-file dangling pointer (the appended arrays are
 * allocated in the per-file resolve arena, freed when that file completes) into a
 * sealed registry. func_count/type_count stay put, which is exactly why the sibling
 * test above stays green while the bug persists.
 *
 * INVARIANT (green <=> fixed): resolving a `self.x = ...` method body against the
 * sealed shared registry leaves the class's field arrays byte-identical. RED today
 * (new field "x" is appended → field_names pointer + count both change); GREEN once
 * py_register_instance_field honors ctx->registry->read_only. */
TEST(seal_py_shared_registry_readonly_fields) {
    CBMArena arena;
    cbm_arena_init(&arena);

    /* One Python class Foo (+ method m) so the shared registry holds a type
     * "test.mod.Foo" that resolve's self.x= handler will target. */
    CBMLSPDef defs[2];
    memset(defs, 0, sizeof(defs));
    defs[0].qualified_name = "test.mod.Foo";
    defs[0].short_name = "Foo";
    defs[0].label = "Class";
    defs[0].def_module_qn = "test.mod";
    defs[0].lang = CBM_LANG_PYTHON;
    defs[1].qualified_name = "test.mod.Foo.m";
    defs[1].short_name = "m";
    defs[1].label = "Method";
    defs[1].receiver_type = "test.mod.Foo";
    defs[1].def_module_qn = "test.mod";
    defs[1].lang = CBM_LANG_PYTHON;

    CBMTypeRegistry *reg = cbm_py_build_cross_registry(&arena, defs, 2);
    ASSERT_NOT_NULL(reg);
    ASSERT_TRUE(reg->read_only);

    /* Snapshot Foo's field arrays before resolve. The entry is stable across
     * resolve: read_only blocks add_type, so reg->types is never reallocated. */
    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, "test.mod.Foo");
    ASSERT_NOT_NULL(rt);
    const char **names_before = rt->field_names;
    int count_before = 0;
    if (rt->field_names)
        while (rt->field_names[count_before])
            count_before++;

    /* A method assigning a NEW instance field on self → the buggy code appends
     * "x" directly into the sealed registry entry. */
    const char *src = "class Foo:\n"
                      "    def m(self):\n"
                      "        self.x = 1\n";
    CBMResolvedCallArray out = {0};
    cbm_run_py_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod", reg, NULL, NULL,
                                       0, NULL, &out, NULL);

    /* The sealed registry entry must be untouched by resolve. */
    int count_after = 0;
    if (rt->field_names)
        while (rt->field_names[count_after])
            count_after++;
    ASSERT_EQ(count_after, count_before);
    ASSERT_TRUE(rt->field_names == names_before);

    cbm_arena_destroy(&arena);
    PASS();
}

/* #1277: the production resolver receives a writable overlay, so refining an
 * existing field must detach its pointer array from the sealed fallback. */
TEST(seal_py_overlay_existing_field_keeps_shared_type) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMLSPDef defs[4] = {0};
    defs[0].qualified_name = "test.mod.Foo";
    defs[0].short_name = "Foo";
    defs[0].label = "Class";
    defs[0].def_module_qn = "test.mod";
    defs[0].field_defs = "x:test.contracts.Contract";
    defs[1].qualified_name = "test.mod.Foo.m";
    defs[1].short_name = "m";
    defs[1].label = "Method";
    defs[1].receiver_type = "test.mod.Foo";
    defs[1].def_module_qn = "test.mod";
    defs[2].qualified_name = "test.contracts.Contract";
    defs[2].short_name = "Contract";
    defs[2].label = "Class";
    defs[2].def_module_qn = "test.contracts";
    defs[3].qualified_name = "test.contracts.Contract.process_batch";
    defs[3].short_name = "process_batch";
    defs[3].label = "Method";
    defs[3].receiver_type = "test.contracts.Contract";
    defs[3].def_module_qn = "test.contracts";
    for (int i = 0; i < 4; i++) {
        defs[i].lang = CBM_LANG_PYTHON;
    }
    CBMTypeRegistry *reg = cbm_py_build_cross_registry(&arena, defs, 4);
    ASSERT_NOT_NULL(reg);
    ASSERT_TRUE(reg->read_only);
    const CBMRegisteredType *base = cbm_registry_lookup_type(reg, "test.mod.Foo");
    ASSERT_NOT_NULL(base);
    ASSERT_NOT_NULL(base->field_names);
    ASSERT_NOT_NULL(base->field_types);
    const char **names_before = base->field_names;
    const CBMType **types_before = base->field_types;
    const CBMType *type_before = base->field_types[0];
    ASSERT_NOT_NULL(type_before);
    ASSERT_NULL(base->field_types[1]);

    CBMArena scratch;
    cbm_arena_init(&scratch);
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, &scratch);
    overlay.fallback = reg;
    const char *writer = "class Foo:\n"
                         "    def m(self):\n"
                         "        self.x = 1\n";
    CBMResolvedCallArray out = {0};
    cbm_run_py_lsp_cross_with_registry(&scratch, writer, (int)strlen(writer), "test.mod", &overlay,
                                       NULL, NULL, 0, NULL, &out, NULL);

    /* Observe while scratch is live, then release both arenas before any
     * failure assertion so the regression also fails cleanly under LSan. */
    bool shared_names_unchanged = base->field_names == names_before;
    bool shared_types_unchanged = base->field_types == types_before;
    bool shared_element_unchanged = base->field_types[0] == type_before;
    bool shared_terminator_unchanged = base->field_types[1] == NULL;
    const CBMRegisteredType *refined = cbm_registry_lookup_type(&overlay, "test.mod.Foo");
    bool local_refined = refined && refined != base && refined->field_types &&
                         refined->field_types != types_before && refined->field_types[0] &&
                         refined->field_types[0] != type_before &&
                         refined->field_types[0]->kind == CBM_TYPE_BUILTIN &&
                         refined->field_types[1] == NULL;
    cbm_arena_destroy(&scratch);

    /* Never read a corrupted shared pointer after scratch destruction. When
     * intact, a later file must still see the original Contract field. */
    int hits = 0;
    if (shared_names_unchanged && shared_types_unchanged && shared_element_unchanged &&
        shared_terminator_unchanged && local_refined) {
        cbm_arena_init(&scratch);
        cbm_registry_init(&overlay, &scratch);
        overlay.fallback = reg;
        const char *reader = "from mod import Foo\n\n"
                             "def run(foo: Foo):\n"
                             "    foo.x.process_batch()\n";
        const char *import_names[] = {"Foo"};
        const char *import_qns[] = {"test.mod.Foo"};
        memset(&out, 0, sizeof(out));
        cbm_run_py_lsp_cross_with_registry(&scratch, reader, (int)strlen(reader), "test.reader",
                                           &overlay, import_names, import_qns, 1, NULL, &out, NULL);
        for (int i = 0; i < out.count; i++) {
            const CBMResolvedCall *call = &out.items[i];
            if (call->caller_qn && call->callee_qn &&
                strcmp(call->caller_qn, "test.reader.run") == 0 &&
                strcmp(call->callee_qn, "test.contracts.Contract.process_batch") == 0 &&
                call->kind == CBM_RESOLVED_INVOCATION &&
                call->confidence >= CBM_LSP_CONFIDENCE_FLOOR) {
                hits++;
            }
        }
        cbm_arena_destroy(&scratch);
    }
    cbm_arena_destroy(&arena);
    ASSERT_TRUE(shared_names_unchanged);
    ASSERT_TRUE(shared_types_unchanged);
    ASSERT_TRUE(shared_element_unchanged);
    ASSERT_TRUE(shared_terminator_unchanged);
    ASSERT_TRUE(local_refined);
    ASSERT_EQ(hits, 1);
    PASS();
}

TEST(seal_cs_shared_registry_readonly) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg = cbm_cs_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int fb = reg->func_count, tb = reg->type_count;
    const char *src = "namespace N { class Box { int Unwrap() { return 0; }\n"
                      "  int Caller() { return Unwrap(); } } }\n";
    CBMResolvedCallArray out = {0};
    cbm_run_cs_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod", reg, NULL, 0,
                                       NULL, &out);
    ASSERT_EQ(reg->func_count, fb);
    ASSERT_EQ(reg->type_count, tb);
    cbm_arena_destroy(&arena);
    PASS();
}

TEST(seal_ts_shared_registry_readonly) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg = cbm_ts_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int fb = reg->func_count, tb = reg->type_count;
    const char *src = "class Box { unwrap(): number { return 0; } }\n"
                      "function caller(b: Box): number { return b.unwrap(); }\n";
    CBMResolvedCallArray out = {0};
    cbm_run_ts_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod", false, false,
                                       false, reg, NULL, 0, NULL, NULL, 0, NULL, &out);
    ASSERT_EQ(reg->func_count, fb);
    ASSERT_EQ(reg->type_count, tb);
    cbm_arena_destroy(&arena);
    PASS();
}

TEST(seal_go_shared_registry_readonly) {
    CBMArena arena;
    cbm_arena_init(&arena);
    CBMTypeRegistry *reg = cbm_go_build_cross_registry(&arena, NULL, 0);
    ASSERT_NOT_NULL(reg);
    int fb = reg->func_count, tb = reg->type_count;
    const char *src = "package main\nfunc helper(x int) int { return x + 1 }\n"
                      "func caller() int { return helper(1) }\n";
    CBMResolvedCallArray out = {0};
    cbm_run_go_lsp_cross_with_registry(&arena, src, (int)strlen(src), "test.mod", NULL, reg, NULL,
                                       NULL, 0, NULL, &out);
    ASSERT_EQ(reg->func_count, fb);
    ASSERT_EQ(reg->type_count, tb);
    cbm_arena_destroy(&arena);
    PASS();
}

static int assert_cpp_family_repeated_method_occurrences(CBMLanguage language) {
    static const char source[] = "struct Alpha { int render() { return 1; } };\n"
                                 "struct Bravo { int render() { return 2; } };\n"
                                 "int occurrence_probe() {\n"
                                 "    Alpha alpha;\n"
                                 "    Bravo bravo;\n"
                                 "    return alpha.render() + bravo.render();\n"
                                 "}\n";
    static const char *call_texts[2] = {"alpha.render()", "bravo.render()"};
    const char *sites[2] = {strstr(source, call_texts[0]), strstr(source, call_texts[1])};
    ASSERT_NOT_NULL(sites[0]);
    ASSERT_NOT_NULL(sites[1]);
    uint32_t starts[2] = {(uint32_t)(sites[0] - source), (uint32_t)(sites[1] - source)};
    uint32_t ends[2] = {starts[0] + (uint32_t)strlen(call_texts[0]),
                        starts[1] + (uint32_t)strlen(call_texts[1])};

    CBMFileResult *result = extract_c_family(source, language);
    ASSERT_NOT_NULL(result);
    const CBMCall *calls[2] = {NULL, NULL};
    const CBMResolvedCall *semantics[2] = {NULL, NULL};
    int carrier_count = 0;
    int semantic_count = 0;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!call->enclosing_func_qn || !strstr(call->enclosing_func_qn, "occurrence_probe") ||
            !call->callee_name || strcmp(cbm_lsp_bare_segment(call->callee_name), "render") != 0) {
            continue;
        }
        carrier_count++;
        for (int occurrence = 0; occurrence < 2; occurrence++) {
            if (call->site_start_byte == starts[occurrence] &&
                call->site_end_byte == ends[occurrence]) {
                calls[occurrence] = call;
            }
        }
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || resolved->confidence <= 0.0f ||
            !resolved->caller_qn || !strstr(resolved->caller_qn, "occurrence_probe") ||
            !resolved->callee_qn ||
            strcmp(cbm_lsp_bare_segment(resolved->callee_qn), "render") != 0) {
            continue;
        }
        semantic_count++;
        for (int occurrence = 0; occurrence < 2; occurrence++) {
            if (resolved->site_start_byte == starts[occurrence] &&
                resolved->site_end_byte == ends[occurrence]) {
                semantics[occurrence] = resolved;
            }
        }
    }

    ASSERT_EQ(carrier_count, 2);
    ASSERT_EQ(semantic_count, 2);
    ASSERT_NOT_NULL(calls[0]);
    ASSERT_NOT_NULL(calls[1]);
    ASSERT_NOT_NULL(semantics[0]);
    ASSERT_NOT_NULL(semantics[1]);
    ASSERT_NOT_NULL(strstr(semantics[0]->callee_qn, "Alpha.render"));
    ASSERT_NOT_NULL(strstr(semantics[1]->callee_qn, "Bravo.render"));
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, calls[0], false) ==
                semantics[0]);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, calls[1], false) ==
                semantics[1]);
    cbm_free_result(result);
    return 0;
}

TEST(clsp_cpp_repeated_same_leaf_calls_join_exact_occurrences) {
    return assert_cpp_family_repeated_method_occurrences(CBM_LANG_CPP);
}

TEST(clsp_cuda_repeated_same_leaf_calls_join_exact_occurrences) {
    return assert_cpp_family_repeated_method_occurrences(CBM_LANG_CUDA);
}

TEST(clsp_c_reassigned_function_pointer_calls_join_exact_occurrences) {
    static const char source[] = "static int alpha_target(void) { return 1; }\n"
                                 "static int bravo_target(void) { return 2; }\n"
                                 "int occurrence_probe(void) {\n"
                                 "    int (*fp)(void) = alpha_target;\n"
                                 "    int first = fp();\n"
                                 "    fp = bravo_target;\n"
                                 "    return first + fp();\n"
                                 "}\n";
    static const char call_text[] = "fp()";
    const char *first_site = strstr(source, call_text);
    const char *second_site = first_site ? strstr(first_site + 1, call_text) : NULL;
    ASSERT_NOT_NULL(first_site);
    ASSERT_NOT_NULL(second_site);
    uint32_t starts[2] = {(uint32_t)(first_site - source), (uint32_t)(second_site - source)};
    uint32_t ends[2] = {starts[0] + (uint32_t)strlen(call_text),
                        starts[1] + (uint32_t)strlen(call_text)};

    CBMFileResult *result = extract_c_family(source, CBM_LANG_C);
    ASSERT_NOT_NULL(result);
    const CBMCall *calls[2] = {NULL, NULL};
    const CBMResolvedCall *semantics[2] = {NULL, NULL};
    int carrier_count = 0;
    int semantic_count = 0;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!call->enclosing_func_qn || !strstr(call->enclosing_func_qn, "occurrence_probe") ||
            !call->callee_name || strcmp(call->callee_name, "fp") != 0) {
            continue;
        }
        carrier_count++;
        for (int occurrence = 0; occurrence < 2; occurrence++) {
            if (call->site_start_byte == starts[occurrence] &&
                call->site_end_byte == ends[occurrence]) {
                calls[occurrence] = call;
            }
        }
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || resolved->confidence <= 0.0f ||
            !resolved->caller_qn || !strstr(resolved->caller_qn, "occurrence_probe") ||
            !resolved->reason || strcmp(resolved->reason, "fp") != 0) {
            continue;
        }
        semantic_count++;
        for (int occurrence = 0; occurrence < 2; occurrence++) {
            if (resolved->site_start_byte == starts[occurrence] &&
                resolved->site_end_byte == ends[occurrence]) {
                semantics[occurrence] = resolved;
            }
        }
    }

    ASSERT_EQ(carrier_count, 2);
    ASSERT_EQ(semantic_count, 2);
    ASSERT_NOT_NULL(calls[0]);
    ASSERT_NOT_NULL(calls[1]);
    ASSERT_NOT_NULL(semantics[0]);
    ASSERT_NOT_NULL(semantics[1]);
    ASSERT_NOT_NULL(strstr(semantics[0]->callee_qn, "alpha_target"));
    ASSERT_NOT_NULL(strstr(semantics[1]->callee_qn, "bravo_target"));
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, calls[0], false) ==
                semantics[0]);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, calls[1], false) ==
                semantics[1]);
    cbm_free_result(result);
    PASS();
}

TEST(clsp_c_nested_function_pointer_shadow_restores_outer_target) {
    static const char source[] = "static int alpha_target(void) { return 1; }\n"
                                 "static int bravo_target(void) { return 2; }\n"
                                 "int occurrence_probe(void) {\n"
                                 "    int (*fp)(void) = alpha_target;\n"
                                 "    int inner = 0;\n"
                                 "    {\n"
                                 "        int (*fp)(void) = bravo_target;\n"
                                 "        inner = fp();\n"
                                 "    }\n"
                                 "    return inner + fp();\n"
                                 "}\n";
    const char *inner_site = strstr(source, "fp();");
    const char *outer_site = inner_site ? strstr(inner_site + 1, "fp();") : NULL;
    ASSERT_NOT_NULL(inner_site);
    ASSERT_NOT_NULL(outer_site);
    uint32_t inner_start = (uint32_t)(inner_site - source);
    uint32_t outer_start = (uint32_t)(outer_site - source);
    uint32_t call_len = (uint32_t)strlen("fp()");

    CBMFileResult *result = extract_c_family(source, CBM_LANG_C);
    ASSERT_NOT_NULL(result);
    const CBMResolvedCall *inner_semantic = NULL;
    const CBMResolvedCall *outer_semantic = NULL;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || !resolved->reason ||
            strcmp(resolved->reason, "fp") != 0 || !resolved->callee_qn) {
            continue;
        }
        if (resolved->site_start_byte == inner_start &&
            resolved->site_end_byte == inner_start + call_len) {
            inner_semantic = resolved;
        }
        if (resolved->site_start_byte == outer_start &&
            resolved->site_end_byte == outer_start + call_len) {
            outer_semantic = resolved;
        }
    }
    ASSERT_NOT_NULL(inner_semantic);
    ASSERT_NOT_NULL(outer_semantic);
    ASSERT_NOT_NULL(strstr(inner_semantic->callee_qn, "bravo_target"));
    ASSERT_NOT_NULL(strstr(outer_semantic->callee_qn, "alpha_target"));
    cbm_free_result(result);
    PASS();
}

TEST(clsp_cpp_new_expression_joins_exact_occurrence) {
    static const char source[] = "struct Widget { Widget() {} };\n"
                                 "Widget* occurrence_probe() { return new Widget(); }\n";
    const char *site = strstr(source, "new Widget()");
    ASSERT_NOT_NULL(site);
    uint32_t start = (uint32_t)(site - source);
    uint32_t end = start + (uint32_t)strlen("new Widget()");

    CBMFileResult *result = extract_c_family(source, CBM_LANG_CPP);
    ASSERT_NOT_NULL(result);
    const CBMCall *carrier = NULL;
    const CBMResolvedCall *semantic = NULL;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (call->site_start_byte == start && call->site_end_byte == end) {
            carrier = call;
            break;
        }
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind == CBM_RESOLVED_INVOCATION && resolved->callee_qn &&
            strstr(resolved->callee_qn, "Widget.Widget") && resolved->site_start_byte == start &&
            resolved->site_end_byte == end) {
            semantic = resolved;
            break;
        }
    }
    ASSERT_NOT_NULL(carrier);
    ASSERT_NOT_NULL(semantic);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, carrier, false) ==
                semantic);
    cbm_free_result(result);
    PASS();
}

TEST(clsp_c_global_initializer_does_not_inherit_previous_function_caller) {
    static const char source[] = "int helper(void) { return 1; }\n"
                                 "void previous(void) {}\n"
                                 "int global_value = helper();\n";
    const char *site = strrchr(source, 'h');
    ASSERT_NOT_NULL(site);
    ASSERT_STR_EQ(site, "helper();\n");
    uint32_t start = (uint32_t)(site - source);
    uint32_t end = start + (uint32_t)strlen("helper()");

    CBMFileResult *result = extract_c_family(source, CBM_LANG_C);
    ASSERT_NOT_NULL(result);
    const CBMCall *carrier = NULL;
    const CBMResolvedCall *semantic = NULL;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (call->site_start_byte == start && call->site_end_byte == end) {
            carrier = call;
            break;
        }
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind == CBM_RESOLVED_INVOCATION && resolved->callee_qn &&
            strstr(resolved->callee_qn, "helper") && resolved->site_start_byte == start &&
            resolved->site_end_byte == end) {
            semantic = resolved;
            break;
        }
    }
    ASSERT_NOT_NULL(carrier);
    ASSERT_NOT_NULL(semantic);
    ASSERT_STR_EQ(semantic->caller_qn, carrier->enclosing_func_qn);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, carrier, false) ==
                semantic);
    cbm_free_result(result);
    PASS();
}

static int assert_cpp_family_preprocessed_collision_isolated(CBMLanguage language) {
    /* The preprocessed buffer drops the 21-byte comment payload and the line
     * indentation, keeps source spacing between source tokens and one space
     * between macro-expansion tokens. As verified by the non-vacuity assertions
     * below, raw alpha.render and the macro-hidden expanded bravo.render both
     * land at numeric span 162:180, even though those offsets refer to
     * different source texts. */
    static const char source[] =
        "struct Alpha { int render(){return 1;} };\n"
        "struct Bravo { int render(){return 2;} };\n"
        "int occurrence_probe(){\n"
        " Alpha alpha; Bravo bravo;\n"
        " /*xxxxxxxxxxxxxxxxxxxxx*/ alpha . render ( );\n"
        "#define HIDDEN_RENDER(x) x.render()\n"
        " return HIDDEN_RENDER(bravo);\n"
        "}\n";
    const uint32_t collision_start = 162;
    const uint32_t collision_end = 180;
    ASSERT_EQ((uint32_t)(strstr(source, "alpha . render ( )") - source), collision_start);

    CBMFileResult *result = extract_c_family(source, language);
    ASSERT_NOT_NULL(result);
    const CBMCall *raw_alpha = NULL;
    const CBMCall *expanded_bravo = NULL;
    int colliding_carriers = 0;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!call->enclosing_func_qn || !strstr(call->enclosing_func_qn, "occurrence_probe") ||
            call->site_start_byte != collision_start || call->site_end_byte != collision_end ||
            !call->callee_name || !strstr(call->callee_name, "render")) {
            continue;
        }
        colliding_carriers++;
        if (strstr(call->callee_name, "alpha")) {
            raw_alpha = call;
        }
        if (strstr(call->callee_name, "bravo")) {
            expanded_bravo = call;
        }
    }
    ASSERT_EQ(colliding_carriers, 2);
    ASSERT_NOT_NULL(raw_alpha);
    ASSERT_NOT_NULL(expanded_bravo);

    const CBMResolvedCall *raw_alpha_semantic = NULL;
    const CBMResolvedCall *expanded_bravo_semantic = NULL;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || resolved->confidence <= 0.0f ||
            resolved->site_start_byte != collision_start ||
            resolved->site_end_byte != collision_end || !resolved->callee_qn) {
            continue;
        }
        if (strstr(resolved->callee_qn, "Alpha.render")) {
            raw_alpha_semantic = resolved;
        }
        if (strstr(resolved->callee_qn, "Bravo.render")) {
            expanded_bravo_semantic = resolved;
        }
    }
    ASSERT_NOT_NULL(raw_alpha_semantic);
    ASSERT_NOT_NULL(expanded_bravo_semantic);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, raw_alpha, false) ==
                raw_alpha_semantic);
    ASSERT_TRUE(cbm_pipeline_find_lsp_resolution(&result->resolved_calls, expanded_bravo, false) ==
                expanded_bravo_semantic);
    cbm_free_result(result);
    return 0;
}

TEST(clsp_cpp_preprocessed_coordinate_collision_isolated) {
    return assert_cpp_family_preprocessed_collision_isolated(CBM_LANG_CPP);
}

TEST(clsp_cuda_preprocessed_coordinate_collision_isolated) {
    return assert_cpp_family_preprocessed_collision_isolated(CBM_LANG_CUDA);
}

TEST(clsp_c_preprocessed_coordinate_collision_isolated) {
    /* The raw fp call and macro-hidden expanded fp call both occupy 180:186
     * (comment payload sized against the preprocessed buffer's spacing), but
     * data flow resolves them to different targets. */
    static const char source[] =
        "static int alpha_target(void){return 1;}\n"
        "static int bravo_target(void){return 2;}\n"
        "int occurrence_probe(void){\n"
        " int (*fp)(void) = alpha_target;\n"
        " /*xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx*/ fp ( );\n"
        "#define HIDDEN_FP_CALL() (fp = bravo_target, fp())\n"
        " return HIDDEN_FP_CALL();\n"
        "}\n";
    const uint32_t collision_start = 180;
    const uint32_t collision_end = 186;
    const char *raw_probe = strstr(source, "occurrence_probe");
    ASSERT_NOT_NULL(raw_probe);
    ASSERT_EQ((uint32_t)(strstr(raw_probe, "fp ( )") - source), collision_start);

    CBMFileResult *result = extract_c_family(source, CBM_LANG_C);
    ASSERT_NOT_NULL(result);
    const CBMCall *colliding_calls[2] = {NULL, NULL};
    int colliding_carriers = 0;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (call->enclosing_func_qn && strstr(call->enclosing_func_qn, "occurrence_probe") &&
            call->callee_name && strcmp(call->callee_name, "fp") == 0 &&
            call->site_start_byte == collision_start && call->site_end_byte == collision_end) {
            if (colliding_carriers < 2) {
                colliding_calls[colliding_carriers] = call;
            }
            colliding_carriers++;
        }
    }
    ASSERT_EQ(colliding_carriers, 2);
    ASSERT_NOT_NULL(colliding_calls[0]);
    ASSERT_NOT_NULL(colliding_calls[1]);

    const CBMResolvedCall *alpha_semantic = NULL;
    const CBMResolvedCall *bravo_semantic = NULL;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || resolved->confidence <= 0.0f ||
            resolved->site_start_byte != collision_start ||
            resolved->site_end_byte != collision_end || !resolved->callee_qn || !resolved->reason ||
            strcmp(resolved->reason, "fp") != 0) {
            continue;
        }
        if (strstr(resolved->callee_qn, "alpha_target")) {
            alpha_semantic = resolved;
        }
        if (strstr(resolved->callee_qn, "bravo_target")) {
            bravo_semantic = resolved;
        }
    }
    ASSERT_NOT_NULL(alpha_semantic);
    ASSERT_NOT_NULL(bravo_semantic);
    const CBMResolvedCall *first_join =
        cbm_pipeline_find_lsp_resolution(&result->resolved_calls, colliding_calls[0], false);
    const CBMResolvedCall *second_join =
        cbm_pipeline_find_lsp_resolution(&result->resolved_calls, colliding_calls[1], false);
    ASSERT_TRUE((first_join == alpha_semantic && second_join == bravo_semantic) ||
                (first_join == bravo_semantic && second_join == alpha_semantic));
    cbm_free_result(result);
    PASS();
}

TEST(clsp_preprocessed_destructor_rewrite_respects_origin_during_rewrite) {
    /* Calibrate the comment padding against simplecpp itself: comments vanish
     * from the expanded buffer, so one padding length makes the raw
     * `delete alpha` and macro-expanded `delete bravo` occupy the same numeric
     * byte span. The names intentionally have equal length.
     *
     * The raw destructor carrier is rewritten during the first C-LSP walk. On
     * the second walk, a preprocessed carrier must be stamped PREPROCESSED
     * before c_rewrite_proved_destructor_candidates compares it with the
     * already-present raw semantic rows. Otherwise the earlier raw ~Alpha row
     * wins this colliding occurrence and rewrites the expanded carrier to the
     * wrong destructor. */
    static const char format[] = "struct Alpha { ~Alpha(){} };\n"
                                 "struct Bravo { ~Bravo(){} };\n"
                                 "void occurrence_probe(){\n"
                                 " Alpha* alpha = new Alpha(); Bravo* bravo = new Bravo();\n"
                                 " /*%s*/ delete alpha;\n"
                                 "#define HIDDEN_DELETE(p) delete p\n"
                                 " HIDDEN_DELETE(bravo);\n"
                                 "}\n";
    char padding[1024] = {0};
    char source[4096];
    int written = snprintf(source, sizeof(source), format, padding);
    ASSERT_GT(written, 0);
    ASSERT_LT((size_t)written, sizeof(source));

    char *expanded = cbm_preprocess(source, written, "main.cpp", NULL, NULL, true);
    ASSERT_NOT_NULL(expanded);
    const char *raw_alpha = strstr(source, "delete alpha");
    const char *expanded_bravo = strstr(expanded, "delete bravo");
    ASSERT_NOT_NULL(raw_alpha);
    ASSERT_NOT_NULL(expanded_bravo);
    ptrdiff_t raw_offset = raw_alpha - source;
    ptrdiff_t expanded_offset = expanded_bravo - expanded;
    cbm_preprocess_free(expanded);
    ASSERT_GTE(expanded_offset, raw_offset);
    size_t padding_length = (size_t)(expanded_offset - raw_offset);
    ASSERT_LT(padding_length, sizeof(padding));

    memset(padding, 'x', padding_length);
    padding[padding_length] = '\0';
    written = snprintf(source, sizeof(source), format, padding);
    ASSERT_GT(written, 0);
    ASSERT_LT((size_t)written, sizeof(source));

    expanded = cbm_preprocess(source, written, "main.cpp", NULL, NULL, true);
    ASSERT_NOT_NULL(expanded);
    raw_alpha = strstr(source, "delete alpha");
    expanded_bravo = strstr(expanded, "delete bravo");
    ASSERT_NOT_NULL(raw_alpha);
    ASSERT_NOT_NULL(expanded_bravo);
    const uint32_t collision_start = (uint32_t)(raw_alpha - source);
    ASSERT_EQ((uint32_t)(expanded_bravo - expanded), collision_start);
    const uint32_t collision_end = collision_start + (uint32_t)strlen("delete alpha");
    cbm_preprocess_free(expanded);

    CBMFileResult *result = extract_cpp(source);
    ASSERT_NOT_NULL(result);
    const CBMCall *raw_carrier = NULL;
    const CBMCall *preprocessed_carrier = NULL;
    const CBMResolvedCall *raw_semantic = NULL;
    const CBMResolvedCall *preprocessed_semantic = NULL;
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        if (!call->requires_lsp_resolution || call->site_start_byte != collision_start ||
            call->site_end_byte != collision_end) {
            continue;
        }
        if (call->source_origin == CBM_SOURCE_ORIGIN_RAW) {
            raw_carrier = call;
        } else if (call->source_origin == CBM_SOURCE_ORIGIN_PREPROCESSED) {
            preprocessed_carrier = call;
        }
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *resolved = &result->resolved_calls.items[i];
        if (resolved->kind != CBM_RESOLVED_INVOCATION || !resolved->strategy ||
            strcmp(resolved->strategy, "lsp_destructor") != 0 || !resolved->callee_qn ||
            resolved->site_start_byte != collision_start ||
            resolved->site_end_byte != collision_end) {
            continue;
        }
        if (resolved->source_origin == CBM_SOURCE_ORIGIN_RAW &&
            strstr(resolved->callee_qn, "~Alpha")) {
            raw_semantic = resolved;
        } else if (resolved->source_origin == CBM_SOURCE_ORIGIN_PREPROCESSED &&
                   strstr(resolved->callee_qn, "~Bravo")) {
            preprocessed_semantic = resolved;
        }
    }
    ASSERT_NOT_NULL(raw_carrier);
    ASSERT_NOT_NULL(preprocessed_carrier);
    ASSERT_NOT_NULL(raw_semantic);
    ASSERT_NOT_NULL(preprocessed_semantic);

    bool raw_name_ok = raw_carrier->callee_name &&
                       strcmp(cbm_lsp_bare_segment(raw_carrier->callee_name), "~Alpha") == 0;
    bool preprocessed_name_ok =
        preprocessed_carrier->callee_name &&
        strcmp(cbm_lsp_bare_segment(preprocessed_carrier->callee_name), "~Bravo") == 0;
    bool raw_join_ok = cbm_pipeline_find_lsp_resolution(&result->resolved_calls, raw_carrier,
                                                        false) == raw_semantic;
    bool preprocessed_join_ok =
        cbm_pipeline_find_lsp_resolution(&result->resolved_calls, preprocessed_carrier, false) ==
        preprocessed_semantic;
    if (!raw_name_ok || !preprocessed_name_ok || !raw_join_ok || !preprocessed_join_ok) {
        printf("  destructor origin rewrite diagnostic: raw=%s/%d preprocessed=%s/%d\n",
               raw_carrier->callee_name ? raw_carrier->callee_name : "<null>", raw_join_ok,
               preprocessed_carrier->callee_name ? preprocessed_carrier->callee_name : "<null>",
               preprocessed_join_ok);
    }
    cbm_free_result(result);
    ASSERT_TRUE(raw_name_ok);
    ASSERT_TRUE(preprocessed_name_ok);
    ASSERT_TRUE(raw_join_ok);
    ASSERT_TRUE(preprocessed_join_ok);
    PASS();
}

/* ── #1527: no per-file eval budget; cost fixed at the root ────────────── */

/* Resolved invocations that name a real target (not an lsp_unresolved marker)
 * whose callee QN contains sub. Member-access rows (one per function, type and
 * member) are a different kind and are not counted. */
static int count_real_resolved(const CBMFileResult *r, const char *sub) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->kind == CBM_RESOLVED_INVOCATION && rc->callee_qn && strstr(rc->callee_qn, sub) &&
            rc->confidence > 0.0f && !(rc->strategy && strcmp(rc->strategy, "lsp_unresolved") == 0))
            n++;
    }
    return n;
}

/* A versionbits-style fluent chain (the #323 hang): every link returns
 * Tester&, and the evaluator re-evaluates a call's receiver for template
 * substitution, so without a memo an N-link chain costs 2^N evaluations. The
 * per-file step cap that used to contain it is gone; the per-evaluation memo
 * must keep the work polynomial AND every link must resolve. */
static char *clsp_chain_source(int links, int stmts) {
    size_t sz = 512 + (size_t)stmts * (32 + (size_t)links * 40);
    char *src = malloc(sz);
    if (!src)
        return NULL;
    size_t pos = (size_t)snprintf(src, sz,
                                  "struct Tester {\n"
                                  "  Tester& Mine(int h, int t, int v);\n"
                                  "  Tester& TestDefined();\n"
                                  "  Tester& TestStateSinceHeight(int h);\n"
                                  "  Tester& Reset();\n"
                                  "};\n"
                                  "void run() {\n"
                                  "  Tester t;\n");
    for (int s = 0; s < stmts; s++) {
        pos += (size_t)snprintf(src + pos, sz - pos, "  t.Reset()");
        for (int l = 0; l < links; l++) {
            if (l % 3 == 0)
                pos += (size_t)snprintf(src + pos, sz - pos, ".Mine(%d, %d, 0x100)", l, l);
            else if (l % 3 == 1)
                pos += (size_t)snprintf(src + pos, sz - pos, ".TestDefined()");
            else
                pos += (size_t)snprintf(src + pos, sz - pos, ".TestStateSinceHeight(%d)", l);
        }
        pos += (size_t)snprintf(src + pos, sz - pos, ";\n");
    }
    snprintf(src + pos, sz - pos, "}\n");
    return src;
}

TEST(clsp_issue1527_fluent_chain_work_is_polynomial) {
    enum { LINKS = 14, STMTS = 3 };
    char *src = clsp_chain_source(LINKS, STMTS);
    ASSERT_NOT_NULL(src);
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    ASSERT_NOT_NULL(r);
    printf("    chain %dx%d: work=%llu\n", LINKS, STMTS, (unsigned long long)work);
    /* Every link of every statement resolves to its Tester method. */
    ASSERT_EQ(count_real_resolved(r, ".Tester."), STMTS * (LINKS + 1));
    /* Memoized: ~LINKS^2 evaluations per statement (each call node starts a
     * fresh outermost evaluation of its receiver chain) -- ~1.5k in total.
     * Unmemoized: ~2^LINKS per call node, ~100k in total. */
    ASSERT(work < 10000);
    cbm_free_result(r);
    PASS();
}

/* Deterministic complexity gate for the C/C++ resolver (O9: no clock): 4x the
 * definitions and calls must cost ~4x the counted work (scope-frame probes,
 * registry lookup probes, enclosing-definition candidates, real
 * evaluations). Methods are DEFINED (out of class), so they are registered
 * before the registry is indexed. Declaration-only methods are registered by
 * the walk itself, after indexing, and are still found by a linear tail scan
 * -- a separate, known quadratic (see the #1527 follow-up), not measured here. */
static uint64_t clsp_member_calls_work(int n, int *out_real) {
    size_t sz = (size_t)n * 128 + 512;
    char *src = malloc(sz);
    if (!src)
        return 0;
    size_t pos = (size_t)snprintf(src, sz, "struct S {\n");
    for (int i = 0; i < n; i++)
        pos += (size_t)snprintf(src + pos, sz - pos, "  S& m%d();\n", i);
    pos += (size_t)snprintf(src + pos, sz - pos, "};\n");
    for (int i = 0; i < n; i++)
        pos += (size_t)snprintf(src + pos, sz - pos, "S& S::m%d() { return *this; }\n", i);
    pos += (size_t)snprintf(src + pos, sz - pos, "void use() {\n  S s;\n");
    for (int i = 0; i < n; i++)
        pos += (size_t)snprintf(src + pos, sz - pos, "  s.m%d().m%d();\n", i, (i + 1) % n);
    snprintf(src + pos, sz - pos, "}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    *out_real = r ? count_real_resolved(r, ".S.m") : -1;
    if (r)
        cbm_free_result(r);
    return work;
}

TEST(clsp_issue1527_scale_work_is_linear) {
    int real1 = 0, real4 = 0;
    uint64_t w1 = clsp_member_calls_work(1000, &real1);
    uint64_t w4 = clsp_member_calls_work(4000, &real4);
    double ratio = w1 ? (double)w4 / (double)w1 : 0.0;
    printf("    work: 1000=%llu (real=%d)  4000=%llu (real=%d)  ratio=%.2fx\n",
           (unsigned long long)w1, real1, (unsigned long long)w4, real4, ratio);
    ASSERT_EQ(real1, 2 * 1000);
    ASSERT_EQ(real4, 2 * 4000);
    ASSERT_GT(w1, 0);
    ASSERT(ratio < 5.0);
    PASS();
}

/* A reachable post-allocation-failure state, pinned without memory pressure.
 * The old recovery path returned a full table here. Check capacity BEFORE
 * any missing-name lookup, and free the arena before the predicted RED. */
TEST(scope_issue1527_recovery_sizes_from_all_bindings) {
    CBMArena a;
    cbm_arena_init(&a);
    CBMScope *scope = cbm_scope_push(&a, NULL);
    char names[64][24];
    bool setup_ok = scope != NULL;
    for (int i = 0; i < 63 && setup_ok; i++) {
        snprintf(names[i], sizeof(names[i]), "binding_%d", i);
        setup_ok = cbm_scope_bind_callable_checked(scope, names[i], cbm_type_unknown(), "old");
    }
    const CBMVarBinding *stable = setup_ok ? cbm_scope_lookup_local(scope, names[7]) : NULL;
    if (setup_ok)
        memset(&scope->index, 0, sizeof(scope->index));
    snprintf(names[63], sizeof(names[63]), "binding_63");
    bool bound =
        setup_ok && cbm_scope_bind_callable_checked(scope, names[63], cbm_type_unknown(), "old");
    bool spare = bound && scope->binding_count == 64 && scope->index.cap >= 128;
    bool preserved = false;
    if (spare) {
        preserved = cbm_scope_lookup_local(scope, "absent") == NULL;
        for (int i = 0; i < 64; i++)
            preserved = preserved && cbm_scope_lookup_local(scope, names[i]) != NULL;
        preserved = preserved &&
                    cbm_scope_bind_callable_checked(scope, names[7], cbm_type_unknown(), "new") &&
                    cbm_scope_lookup_local(scope, names[7]) == stable && stable->callable_qn &&
                    strcmp(stable->callable_qn, "new") == 0 && scope->binding_count == 64;
        CBMScope *child = cbm_scope_push(&a, scope);
        preserved = preserved && child &&
                    cbm_scope_bind_callable_checked(child, names[7], cbm_type_unknown(), "child");
        const CBMVarBinding *shadow = child ? cbm_scope_lookup_binding(child, names[7]) : NULL;
        preserved = preserved && shadow && strcmp(shadow->callable_qn, "child") == 0 &&
                    strcmp(stable->callable_qn, "new") == 0;
    }
    cbm_arena_destroy(&a);
    ASSERT_TRUE(setup_ok);
    ASSERT_TRUE(bound);
    ASSERT_TRUE(spare);
    ASSERT_TRUE(preserved);
    PASS();
}

/* Initial allocation, second allocation, and later growth fail independently
 * of the arena. The failure must be explicit, not an uncached exponential walk. */
TEST(clsp_issue1527_memo_allocation_failure_is_reported) {
    char *src = clsp_chain_source(40, 1);
    ASSERT_NOT_NULL(src);
    bool failures_reported = true;
    for (int successful_allocations = 0; successful_allocations <= 2; successful_allocations++) {
        (void)cbm_c_lsp_test_walks_take();
        cbm_c_lsp_test_memo_fail_after(successful_allocations);
        CBMFileResult *r = extract_cpp(src);
        uint32_t walks = cbm_c_lsp_test_walks_take();
        cbm_c_lsp_test_memo_fail_after(-1);
        failures_reported = failures_reported && r && r->has_error && r->lsp_skipped &&
                            r->error_msg && strcmp(r->error_msg, CBM_C_LSP_MEMO_ERROR) == 0 &&
                            r->resolved_calls.count == 0 && walks == 1;
        if (r) {
            /* The allocation-free diagnostic also survives result compaction. */
            cbm_result_compact(r);
            failures_reported = failures_reported && r->error_msg &&
                                strcmp(r->error_msg, CBM_C_LSP_MEMO_ERROR) == 0;
            cbm_free_result(r);
        }
    }
    CBMFileResult *fresh = extract_cpp(src);
    bool recovered = fresh && !fresh->has_error && !fresh->lsp_skipped &&
                     count_real_resolved(fresh, ".Tester.") == 41;
    if (fresh)
        cbm_free_result(fresh);
    free(src);
    ASSERT_TRUE(failures_reported);
    ASSERT_TRUE(recovered);
    PASS();
}

extern const TSLanguage *tree_sitter_cpp(void);

TEST(clsp_issue1527_memo_and_depth_failures_are_sticky) {
    const char *src = "void f() { x; }";
    TSParser *parser = ts_parser_new();
    ASSERT_NOT_NULL(parser);
    ts_parser_set_language(parser, tree_sitter_cpp());
    TSTree *tree = ts_parser_parse_string(parser, NULL, src, (uint32_t)strlen(src));
    if (!tree) {
        ts_parser_delete(parser);
        FAIL("failed to parse memo fixture");
    }
    TSNode fn = ts_node_named_child(ts_tree_root_node(tree), 0);
    TSNode body = ts_node_child_by_field_name(fn, "body", 4);
    TSNode expr = ts_node_named_child(ts_node_named_child(body, 0), 0);
    bool identifier = !ts_node_is_null(expr) && strcmp(ts_node_type(expr), "identifier") == 0;
    CBMArena a;
    cbm_arena_init(&a);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &a);
    CBMResolvedCallArray out = {0};
    CLSPContext ctx;
    c_lsp_init(&ctx, &a, src, (int)strlen(src), &reg, "test", true, &out);
    const CBMType *first = cbm_type_named(&a, "test.First");
    const CBMType *second = cbm_type_named(&a, "test.Second");
    cbm_scope_bind(ctx.current_scope, "x", first);
    ctx.eval_depth = 257;
    bool depth_unknown = cbm_type_is_unknown(c_eval_expr_type(&ctx, expr)) &&
                         ctx.eval_failure == CBM_LSP_DEPTH_EXCEEDED;
    ctx.eval_depth = 0;
    (void)cbm_lsp_work_take();
    bool depth_stopped = cbm_type_is_unknown(c_eval_expr_type(&ctx, expr));
    depth_stopped = depth_stopped && cbm_lsp_work_take() == 0;
    /* A depth-truncated walk is incomplete; only a fresh walk may resume. */
    c_lsp_init(&ctx, &a, src, (int)strlen(src), &reg, "test", true, &out);
    cbm_scope_bind(ctx.current_scope, "x", first);
    bool shallow_ok = c_eval_expr_type(&ctx, expr) == first && !ctx.eval_failure;
    cbm_scope_bind(ctx.current_scope, "x", second);
    bool rebound = c_eval_expr_type(&ctx, expr) == second;
    /* Force a new memo's allocation to fail; old slots remain arena-owned. */
    ctx.eval_memo_cap = ctx.eval_memo_count = 0;
    ctx.eval_memo = NULL;
    ctx.eval_memo_used = NULL;
    ctx.test_memo_allocations_left = 0;
    bool failed = cbm_type_is_unknown(c_eval_expr_type(&ctx, expr)) && ctx.eval_failure;
    (void)cbm_lsp_work_take();
    bool stopped = true;
    for (int i = 0; i < 20; i++)
        stopped = stopped && cbm_type_is_unknown(c_eval_expr_type(&ctx, expr));
    uint64_t later_work = cbm_lsp_work_take();
    cbm_arena_destroy(&a);
    ts_tree_delete(tree);
    ts_parser_delete(parser);
    ASSERT_TRUE(identifier);
    ASSERT_TRUE(depth_unknown);
    ASSERT_TRUE(depth_stopped);
    ASSERT_TRUE(shallow_ok);
    ASSERT_TRUE(rebound);
    ASSERT_TRUE(failed);
    ASSERT_TRUE(stopped);
    ASSERT_EQ(later_work, 0);
    PASS();
}

TEST(clsp_issue1527_preprocessed_memo_failure_is_reported) {
    const char *key = "CBM_TEST_C_LSP_MEMO_FAIL_STAGE";
    const char *old = getenv(key);
    char *saved = old ? strdup(old) : NULL;
    if (old && !saved)
        FAIL("failed to save memo seam");
    int set_rc = cbm_setenv(key, "preprocessed", 1);
    (void)cbm_c_lsp_test_walks_take();
    CBMFileResult *r = set_rc == 0 ? extract_cpp("struct S { int m() { return 1; } };\n"
                                                 "#define INVOKE(s) s.m()\n"
                                                 "void run() { S s; INVOKE(s); }\n")
                                   : NULL;
    uint32_t walks = cbm_c_lsp_test_walks_take();
    bool reported = r && r->has_error && r->lsp_skipped && r->error_msg &&
                    strcmp(r->error_msg, CBM_C_LSP_MEMO_ERROR) == 0 && walks == 2;
    if (r)
        cbm_free_result(r);
    int restore_rc = saved ? cbm_setenv(key, saved, 1) : cbm_unsetenv(key);
    free(saved);
    ASSERT_EQ(set_rc, 0);
    ASSERT_EQ(restore_rc, 0);
    ASSERT_TRUE(reported);
    PASS();
}

TEST(clsp_issue1527_preprocessed_depth_failure_is_reported) {
    const char *key = "CBM_TEST_C_LSP_DEPTH_FAIL_STAGE";
    const char *old = getenv(key);
    char *saved = old ? strdup(old) : NULL;
    if (old && !saved)
        FAIL("failed to save memo seam");
    int set_rc = cbm_setenv(key, "preprocessed", 1);
    (void)cbm_c_lsp_test_walks_take();
    CBMFileResult *r = set_rc == 0 ? extract_cpp("struct S { int m() { return 1; } };\n"
                                                 "#define INVOKE(s) s.m()\n"
                                                 "void run() { S s; INVOKE(s); }\n")
                                   : NULL;
    uint32_t walks = cbm_c_lsp_test_walks_take();
    bool reported = r && r->has_error && r->lsp_skipped && r->error_msg &&
                    strcmp(r->error_msg, CBM_C_LSP_DEPTH_ERROR) == 0 && walks == 2;
    if (r)
        cbm_free_result(r);
    int restore_rc = saved ? cbm_setenv(key, saved, 1) : cbm_unsetenv(key);
    free(saved);
    ASSERT_EQ(set_rc, 0);
    ASSERT_EQ(restore_rc, 0);
    ASSERT_TRUE(reported);
    PASS();
}

TEST(clsp_issue1527_cross_file_memo_failures_propagate) {
    const char *src = "struct S { int m() { return 1; } }; void run() { S s; s.m(); }";
    CBMLSPDef defs[] = {
        {.qualified_name = "test.S", .short_name = "S", .label = "Class", .lang = CBM_LANG_CPP},
        {.qualified_name = "test.S.m",
         .short_name = "m",
         .label = "Method",
         .receiver_type = "test.S",
         .return_types = "int",
         .lang = CBM_LANG_CPP},
    };
    bool failed[3] = {false}, recovered[3] = {false};
    bool shared_ready = true;
    for (int mode = 0; mode < 3; mode++) {
        CBMArena a;
        cbm_arena_init(&a);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &a);
        CBMTypeRegistry *shared = cbm_c_build_cross_registry(&a, defs, 2);
        shared_ready = shared_ready && shared && shared->read_only;
        reg.fallback = shared; /* the production prebuilt path uses a writable overlay */
        CBMResolvedCallArray out = {0};
        CBMBatchCLSPFile file = {.source = src,
                                 .source_len = (int)strlen(src),
                                 .module_qn = "test",
                                 .cpp_mode = true,
                                 .defs = defs,
                                 .def_count = 2};
        cbm_c_lsp_test_memo_fail_after(0);
        bool ok = mode == 0 ? cbm_run_c_lsp_cross(&a, src, (int)strlen(src), "test", true, defs, 2,
                                                  NULL, NULL, 0, NULL, &out)
                  : mode == 1
                      ? cbm_run_c_lsp_cross_with_registry(&a, src, (int)strlen(src), "test", true,
                                                          &reg, NULL, NULL, 0, NULL, &out)
                      : cbm_batch_c_lsp_cross(&a, &file, 1, &out);
        cbm_c_lsp_test_memo_fail_after(-1);
        failed[mode] = !ok && out.count == 0;
        ok = mode == 0 ? cbm_run_c_lsp_cross(&a, src, (int)strlen(src), "test", true, defs, 2, NULL,
                                             NULL, 0, NULL, &out)
             : mode == 1 ? cbm_run_c_lsp_cross_with_registry(&a, src, (int)strlen(src), "test",
                                                             true, &reg, NULL, NULL, 0, NULL, &out)
                         : cbm_batch_c_lsp_cross(&a, &file, 1, &out);
        recovered[mode] = ok && out.count > 0;
        cbm_arena_destroy(&a);
    }
    ASSERT_TRUE(shared_ready);
    for (int i = 0; i < 3; i++) {
        ASSERT_TRUE(failed[i]);
        ASSERT_TRUE(recovered[i]);
    }
    PASS();
}

/* #1546: the cross entry points get the file as it is on disk and must read a
 * `\` CR LF string splice the way the per-file extract does. Read raw, the CR
 * ends the escape, the LF ends the literal, and run() falls into the ERROR
 * region with its call. LF is the control; per-file, shared-registry and
 * batch entry each. */
TEST(clsp_issue1546_cross_entry_points_read_crlf_string_splice) {
    static const char *const srcs[2] = {"struct S { int m() { return 1; } };\n"
                                        "void Middle()\n"
                                        "{\n"
                                        "    const wchar_t* s = L\"line 0\\r\\n\\\n"
                                        "line 1\\r\\n\";\n"
                                        "}\n"
                                        "\n"
                                        "void run() { S s; s.m(); }\n",
                                        "struct S { int m() { return 1; } };\r\n"
                                        "void Middle()\r\n"
                                        "{\r\n"
                                        "    const wchar_t* s = L\"line 0\\r\\n\\\r\n"
                                        "line 1\\r\\n\";\r\n"
                                        "}\r\n"
                                        "\r\n"
                                        "void run() { S s; s.m(); }\r\n"};
    CBMLSPDef defs[] = {
        {.qualified_name = "test.S", .short_name = "S", .label = "Class", .lang = CBM_LANG_CPP},
        {.qualified_name = "test.S.m",
         .short_name = "m",
         .label = "Method",
         .receiver_type = "test.S",
         .return_types = "int",
         .lang = CBM_LANG_CPP},
    };
    bool resolved[2][3] = {{false}};
    for (int e = 0; e < 2; e++) {
        const char *src = srcs[e];
        int len = (int)strlen(src);
        for (int mode = 0; mode < 3; mode++) {
            CBMArena a;
            cbm_arena_init(&a);
            CBMTypeRegistry reg;
            cbm_registry_init(&reg, &a);
            reg.fallback = cbm_c_build_cross_registry(&a, defs, 2);
            CBMResolvedCallArray out = {0};
            CBMBatchCLSPFile file = {.source = src,
                                     .source_len = len,
                                     .module_qn = "test",
                                     .cpp_mode = true,
                                     .defs = defs,
                                     .def_count = 2};
            if (mode == 0) {
                (void)cbm_run_c_lsp_cross(&a, src, len, "test", true, defs, 2, NULL, NULL, 0, NULL,
                                          &out);
            } else if (mode == 1) {
                (void)cbm_run_c_lsp_cross_with_registry(&a, src, len, "test", true, &reg, NULL,
                                                        NULL, 0, NULL, &out);
            } else {
                (void)cbm_batch_c_lsp_cross(&a, &file, 1, &out);
            }
            for (int i = 0; i < out.count; i++) {
                const CBMResolvedCall *rc = &out.items[i];
                if (rc->caller_qn && strcmp(rc->caller_qn, "test.run") == 0 && rc->callee_qn &&
                    strcmp(rc->callee_qn, "test.S.m") == 0) {
                    resolved[e][mode] = true;
                }
            }
            cbm_arena_destroy(&a);
        }
    }
    for (int e = 0; e < 2; e++) {
        for (int mode = 0; mode < 3; mode++) {
            if (!resolved[e][mode]) {
                printf("  CRLF splice diagnostic: %s entry %d did not resolve run -> S.m\n",
                       e ? "CRLF" : "LF", mode);
            }
        }
    }
    for (int e = 0; e < 2; e++) {
        for (int mode = 0; mode < 3; mode++) {
            ASSERT_TRUE(resolved[e][mode]);
        }
    }
    PASS();
}

/* A chain's LENGTH is not nesting depth (#1527 follow-up). An operator chain
 * `a + a + ... + a` and a receiver chain `b.a().a()...` are evaluated link by
 * link, so neither consumes the evaluator's depth guard: the file keeps its
 * LSP resolution (an unrelated call in another function still resolves), no
 * file-level failure is recorded, and the chain's result type still drives
 * the call made on it. Before the iterative evaluation, 300 terms already
 * exceeded the guard and rolled back every resolution of the file. */
static const int clsp_long_chain_sizes[] = {300, 2000, 20000};

static char *clsp_long_chain_source(bool receiver, int links) {
    size_t sz = (size_t)links * 8 + 512;
    char *src = malloc(sz);
    if (!src)
        return NULL;
    size_t pos = (size_t)snprintf(src, sz,
                                  "struct V { void done() {} };\n"
                                  "struct B { B& a() { return *this; } void done() {} };\n"
                                  "struct S { int m() { return 1; } };\n");
    if (receiver) {
        pos += (size_t)snprintf(src + pos, sz - pos, "void chain(B b) {\n  b");
        for (int i = 0; i < links; i++)
            pos += (size_t)snprintf(src + pos, sz - pos, ".a()");
        pos += (size_t)snprintf(src + pos, sz - pos, ".done();\n}\n");
    } else {
        pos += (size_t)snprintf(src + pos, sz - pos, "void deep(V a) {\n  auto x = a");
        for (int i = 1; i < links; i++)
            pos += (size_t)snprintf(src + pos, sz - pos, " + a");
        pos += (size_t)snprintf(src + pos, sz - pos, ";\n  x.done();\n}\n");
    }
    snprintf(src + pos, sz - pos, "void run() { S s; s.m(); }\n");
    return src;
}

static int clsp_long_chain_case(bool receiver) {
    int sizes = (int)(sizeof(clsp_long_chain_sizes) / sizeof(clsp_long_chain_sizes[0]));
    for (int i = 0; i < sizes; i++) {
        int links = clsp_long_chain_sizes[i];
        char *src = clsp_long_chain_source(receiver, links);
        ASSERT_NOT_NULL(src);
        (void)cbm_lsp_work_take();
        CBMFileResult *r = extract_cpp(src);
        uint64_t work = cbm_lsp_work_take();
        free(src);
        ASSERT_NOT_NULL(r);
        bool no_error = !r->has_error && !r->lsp_skipped;
        bool unrelated = find_resolved(r, "run", "S.m") >= 0;
        bool typed = receiver ? find_resolved(r, "chain", "B.done") >= 0
                              : find_resolved(r, "deep", "V.done") >= 0;
        printf("    %s chain of %d: error=%d run->S.m=%d %s=%d resolved=%d work=%llu\n",
               receiver ? "receiver" : "binary", links, (int)r->has_error, (int)unrelated,
               receiver ? "B.done" : "V.done", (int)typed, r->resolved_calls.count,
               (unsigned long long)work);
        cbm_free_result(r);
        ASSERT_TRUE(no_error);
        ASSERT_TRUE(unrelated);
        ASSERT_TRUE(typed);
    }
    PASS();
}

TEST(clsp_issue1527_long_binary_chain_is_not_nesting) {
    return clsp_long_chain_case(false);
}

TEST(clsp_issue1527_long_receiver_chain_is_not_nesting) {
    return clsp_long_chain_case(true);
}

TEST(registry_issue1527_index_preserves_registration_order) {
    CBMArena a;
    cbm_arena_init(&a);
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, &a);
    CBMRegisteredType t = {.qualified_name = "test.S", .short_name = "S"};
    cbm_registry_add_type(&reg, t);
    cbm_registry_add_type(&reg, t);
    CBMRegisteredFunc f = {
        .qualified_name = "test.S.m", .short_name = "m", .receiver_type = "test.S"};
    cbm_registry_add_func(&reg, f);
    cbm_registry_add_func(&reg, f);
    bool linear_first = cbm_registry_lookup_type(&reg, "test.S") == &reg.types[0] &&
                        cbm_registry_lookup_func(&reg, "test.S.m") == &reg.funcs[0] &&
                        cbm_registry_lookup_method(&reg, "test.S", "m") == &reg.funcs[0];
    reg.index_first_registered = true;
    cbm_registry_finalize(&reg);
    bool indexed_first = cbm_registry_lookup_type(&reg, "test.S") == &reg.types[0] &&
                         cbm_registry_lookup_func(&reg, "test.S.m") == &reg.funcs[0] &&
                         cbm_registry_lookup_method(&reg, "test.S", "m") == &reg.funcs[0];
    reg.index_first_registered = false;
    cbm_registry_finalize(&reg);
    bool default_last = cbm_registry_lookup_type(&reg, "test.S") == &reg.types[1] &&
                        cbm_registry_lookup_func(&reg, "test.S.m") == &reg.funcs[1] &&
                        cbm_registry_lookup_method(&reg, "test.S", "m") == &reg.funcs[1];
    f.qualified_name = "test.S.tail";
    f.short_name = "tail";
    cbm_registry_add_func(&reg, f);
    bool tail = cbm_registry_lookup_func(&reg, "test.S.tail") == &reg.funcs[2] &&
                cbm_registry_lookup_method(&reg, "test.S", "tail") == &reg.funcs[2];
    cbm_arena_destroy(&a);
    ASSERT_TRUE(linear_first);
    ASSERT_TRUE(indexed_first);
    ASSERT_TRUE(default_last);
    ASSERT_TRUE(tail);
    PASS();
}

TEST(clsp_issue1527_depth_failure_reports_all_entry_points) {
    const char *src = "struct S { int m() { return 1; } }; void run() { S s; s.m(); }";
    CBMLSPDef defs[] = {
        {.qualified_name = "test.S", .short_name = "S", .label = "Class", .lang = CBM_LANG_CPP},
        {.qualified_name = "test.S.m",
         .short_name = "m",
         .label = "Method",
         .receiver_type = "test.S",
         .return_types = "int",
         .lang = CBM_LANG_CPP},
    };
    cbm_c_lsp_test_depth_fail(true);
    CBMFileResult *raw = extract_cpp(src);
    bool correct = raw && raw->has_error && raw->lsp_skipped && raw->error_msg &&
                   strcmp(raw->error_msg, CBM_C_LSP_DEPTH_ERROR) == 0 &&
                   raw->resolved_calls.count == 0;
    if (raw)
        cbm_free_result(raw);
    for (int mode = 0; mode < 3; mode++) {
        CBMArena arena, shared;
        cbm_arena_init(&arena);
        cbm_arena_init(&shared);
        CBMTypeRegistry *base = mode == 1 ? cbm_c_build_cross_registry(&shared, defs, 2) : NULL;
        CBMTypeRegistry overlay;
        cbm_registry_init(&overlay, &arena);
        overlay.fallback = base;
        CBMResolvedCallArray out = {0};
        CBMBatchCLSPFile file = {.source = src,
                                 .source_len = (int)strlen(src),
                                 .module_qn = "test",
                                 .defs = defs,
                                 .def_count = 2,
                                 .cpp_mode = true};
        if (mode == 2) {
            correct = !cbm_batch_c_lsp_cross(&arena, &file, 1, &out) && correct;
        } else {
            CBMLSPStatus status =
                mode == 0
                    ? cbm_run_c_lsp_cross_status(&arena, src, (int)strlen(src), "test", true, defs,
                                                 2, NULL, NULL, 0, NULL, &out, true, NULL)
                    : cbm_run_c_lsp_cross_with_registry_status(&arena, src, (int)strlen(src),
                                                               "test", true, &overlay, NULL, NULL,
                                                               0, NULL, &out, true, NULL);
            correct = correct && status == CBM_LSP_DEPTH_EXCEEDED;
        }
        correct = correct && out.count == 0;
        cbm_arena_destroy(&arena);
        cbm_arena_destroy(&shared);
    }
    CBMFileResult fallback = {0};
    cbm_arena_init(&fallback.arena);
    cbm_pxc_run_one(CBM_LANG_CPP, &fallback, src, (int)strlen(src), "test", defs, 2, NULL, NULL, 0);
    correct = correct && fallback.has_error && fallback.lsp_skipped && fallback.error_msg &&
              strcmp(fallback.error_msg, CBM_C_LSP_DEPTH_ERROR) == 0 &&
              fallback.resolved_calls.count == 0;
    cbm_arena_destroy(&fallback.arena);
    cbm_c_lsp_test_depth_fail(false);
    CBMFileResult *fresh = extract_cpp(src);
    bool recovered = fresh && !fresh->has_error && fresh->resolved_calls.count > 0;
    if (fresh)
        cbm_free_result(fresh);
    ASSERT_TRUE(correct);
    ASSERT_TRUE(recovered);
    PASS();
}

/* Same-named classes and the file's includes: the class of an included header
 * answers, also when the answer is that it has no such member; among several
 * included ones a class that has it goes first. */
TEST(clsp_duplicate_receiver_member_candidates) {
    for (int reverse = 0; reverse < 2; reverse++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        const char *qns[] = {"test.primary.Beacon", "test.mirror.Beacon", "test.forward.Beacon",
                             "test.idle.Beacon"};
        const char *modules[] = {"test.primary", "test.mirror", "test.forward", "test.idle"};
        for (int n = 0; n < 4; n++) {
            int i = reverse ? 3 - n : n;
            CBMRegisteredType t = {0};
            t.qualified_name = qns[i];
            t.short_name = "Beacon";
            t.origin_module = modules[i];
            cbm_registry_add_type(&reg, t);
            if (i < 2 || i == 3) {
                CBMRegisteredFunc f = {0};
                f.qualified_name =
                    cbm_arena_sprintf(&arena, "%s.%s", qns[i], i == 3 ? "Idle" : "Fire");
                f.receiver_type = qns[i];
                f.short_name = i == 3 ? "Idle" : "Fire";
                cbm_registry_add_func(&reg, f);
            }
        }
        cbm_registry_finalize(&reg);
        CBMResolvedCallArray out = {0};
        CLSPContext ctx;
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        c_lsp_add_include(&ctx, "forward.h", "test.forward");
        ASSERT_NULL(c_lookup_call_target(&ctx, "test.caller.Beacon", "Fire"));
        c_lsp_add_include(&ctx, "idle.h", "test.idle");
        const CBMRegisteredFunc *f = c_lookup_call_target(&ctx, "test.caller.Beacon", "Idle");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.idle.Beacon.Idle");
        ASSERT_NULL(c_lookup_call_target(&ctx, "test.caller.Beacon", "Fire"));
        c_lsp_add_include(&ctx, "primary.h", "test.primary");
        f = c_lookup_call_target(&ctx, "test.caller.Beacon", "Fire");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.primary.Beacon.Fire");
        c_lsp_add_include(&ctx, "mirror.h", "test.mirror");
        f = c_lookup_call_target(&ctx, "test.caller.Beacon", "Fire");
        ASSERT_NOT_NULL(f);
        ASSERT_TRUE(strcmp(f->qualified_name, "test.primary.Beacon.Fire") == 0 ||
                    strcmp(f->qualified_name, "test.mirror.Beacon.Fire") == 0);
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    PASS();
}

/* Synthetic duplicate receiver candidates: include provenance, module
 * boundaries, explicit namespace and insertion order must all be respected. */
TEST(clsp_duplicate_receiver_include_selection) {
    for (int reverse = 0; reverse < 2; reverse++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        const char *qns[] = {
            "test.fixture_latch.FixtureLatch", "test.mirror.fixture_latch.FixtureLatch",
            "test.fixture_latch_extra.FixtureLatch", "test.fixture_latch.North.FixtureLatch",
            "test.fixture_latch.South.FixtureLatch"};
        const char *modules[] = {"test.fixture_latch", "test.mirror.fixture_latch",
                                 "test.fixture_latch_extra", "test.fixture_latch",
                                 "test.fixture_latch"};
        for (int n = 0; n < 5; n++) {
            int i = reverse ? 4 - n : n;
            CBMRegisteredType t = {0};
            t.qualified_name = qns[i];
            t.short_name = "FixtureLatch";
            t.origin_module = modules[i];
            cbm_registry_add_type(&reg, t);
            CBMRegisteredFunc f = {0};
            f.qualified_name = cbm_arena_sprintf(&arena, "%s.Acquire", qns[i]);
            f.receiver_type = qns[i];
            f.short_name = "Acquire";
            cbm_registry_add_func(&reg, f);
        }
        cbm_registry_finalize(&reg);
        CLSPContext ctx;
        CBMResolvedCallArray out = {0};
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        c_lsp_add_include(&ctx, "fixture_latch.h", "test.fixture_latch");
        const CBMRegisteredFunc *f = c_lookup_member(&ctx, "North.FixtureLatch", "Acquire");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.fixture_latch.North.FixtureLatch.Acquire");
        f = c_lookup_member(&ctx, "test.caller.South.FixtureLatch", "Acquire");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.fixture_latch.South.FixtureLatch.Acquire");
        // A qualifier nobody knows may be an alias or a macro; std is known.
        ASSERT_NOT_NULL(c_lookup_call_target(&ctx, "Absent.FixtureLatch", "Acquire"));
        ASSERT_NULL(c_lookup_call_target(&ctx, "std.Absent.FixtureLatch", "Acquire"));
        // The same name may still tell which type comes out of the call.
        ASSERT_NOT_NULL(c_lookup_member(&ctx, "std.Absent.FixtureLatch", "Acquire"));
        // Directly declared FixtureLatch outranks namespaced homonyms and the
        // textual-prefix sibling fixture_latch_extra.
        f = c_lookup_member(&ctx, "test.caller.FixtureLatch", "Acquire");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.fixture_latch.FixtureLatch.Acquire");
        c_lsp_add_include(&ctx, "mirror/fixture_latch.h", "test.mirror.fixture_latch");
        f = c_lookup_member(&ctx, "test.caller.FixtureLatch", "Acquire");
        ASSERT_NOT_NULL(f);
        ASSERT_TRUE(
            strcmp(f->qualified_name, "test.fixture_latch.FixtureLatch.Acquire") == 0 ||
            strcmp(f->qualified_name, "test.mirror.fixture_latch.FixtureLatch.Acquire") == 0);
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    PASS();
}

/* Two unrelated classes `iterator`, one with the member: a name that only the
 * short name ties to them (a typedef of a pointer, say) is no reason to look for
 * the one that has it. The last one by name stands, in whatever order they come,
 * also when that is the one without the member. Seen through a
 * shared registry, whose misses are remembered: a miss for a call must not
 * answer the question which type comes out, nor the other way round. */
TEST(clsp_short_name_alone_prefers_no_member) {
    for (int reverse = 0; reverse < 2; reverse++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        const char *qns[] = {"test.range.Range.iterator", "test.list.List.iterator"};
        const bool with_member = reverse == 0;
        if (with_member) {
            qns[0] = "test.array.Array.iterator";
        }
        for (int n = 0; n < 2; n++) {
            CBMRegisteredType t = {0};
            t.qualified_name = qns[reverse ? 1 - n : n];
            t.short_name = "iterator";
            cbm_registry_add_type(&reg, t);
        }
        CBMRegisteredFunc f = {0};
        f.qualified_name = "test.list.List.iterator.step";
        f.receiver_type = qns[1];
        f.short_name = "step";
        cbm_registry_add_func(&reg, f);
        cbm_registry_finalize(&reg);
        CLSPContext ctx;
        CBMResolvedCallArray out = {0};
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        const CBMRegisteredFunc *step =
            c_lookup_call_target(&ctx, "test.context.iterator", "step");
        ASSERT_EQ(step == NULL, reverse == 1);

        ctx.registry_shared = true;
        for (int round = 0; round < 2; round++) {
            ASSERT_NULL(c_lookup_call_target(&ctx, "Other.Range", "step"));
            ASSERT_NULL(c_lookup_call_target(&ctx, "std.map.iterator", "step"));
            /* Which type comes out is another question, and a miss of the call is
             * no miss of it: the class that has the member tells. */
            ASSERT_NOT_NULL(c_lookup_member(&ctx, "std.map.iterator", "step"));
            ASSERT_NOT_NULL(c_lookup_member(&ctx, "test.context.iterator", "step"));
            ASSERT_NULL(c_lookup_member(&ctx, "test.context.iterator", "gone"));
        }
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    PASS();
}

/* Two classes in the included header, one at its top level and one in a namespace:
 * the one that has the member is called, and the top level decides only between
 * two that have it. */
TEST(clsp_member_goes_before_the_top_level_of_a_header) {
    for (int reverse = 0; reverse < 2; reverse++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        const char *qns[] = {"test.gauge.Gauge", "test.gauge.v6.Gauge"};
        for (int n = 0; n < 2; n++) {
            int i = reverse ? 1 - n : n;
            CBMRegisteredType t = {0};
            t.qualified_name = qns[i];
            t.short_name = "Gauge";
            t.origin_module = "test.gauge";
            cbm_registry_add_type(&reg, t);
            const char *members[] = {"Level", i == 1 ? "Read" : NULL};
            for (int m = 0; m < 2 && members[m]; m++) {
                CBMRegisteredFunc f = {0};
                f.qualified_name = cbm_arena_sprintf(&arena, "%s.%s", qns[i], members[m]);
                f.receiver_type = qns[i];
                f.short_name = members[m];
                cbm_registry_add_func(&reg, f);
            }
        }
        cbm_registry_finalize(&reg);
        CLSPContext ctx;
        CBMResolvedCallArray out = {0};
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        c_lsp_add_include(&ctx, "gauge.h", "test.gauge");
        const CBMRegisteredFunc *f = c_lookup_call_target(&ctx, "test.caller.Gauge", "Read");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.gauge.v6.Gauge.Read");
        f = c_lookup_call_target(&ctx, "test.caller.Gauge", "Level");
        ASSERT_NOT_NULL(f);
        ASSERT_STR_EQ(f->qualified_name, "test.gauge.Gauge.Level");
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    PASS();
}

/* latch.h is included, latch_extra.h is not: a longer file name that starts alike
 * is no evidence, so the last class by name stands in both orders. */
TEST(clsp_include_names_a_whole_module) {
    int extra = 0;
    for (int reverse = 0; reverse < 2; reverse++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        const char *qns[] = {"test.latch_extra.Twin", "test.other.Twin"};
        for (int n = 0; n < 2; n++) {
            const char *qn = qns[reverse ? 1 - n : n];
            CBMRegisteredType t = {0};
            t.qualified_name = qn;
            t.short_name = "Twin";
            t.origin_module = (reverse ? 1 - n : n) ? "test.other" : "test.latch_extra";
            cbm_registry_add_type(&reg, t);
            CBMRegisteredFunc f = {0};
            f.qualified_name = cbm_arena_sprintf(&arena, "%s.Acquire", qn);
            f.receiver_type = qn;
            f.short_name = "Acquire";
            cbm_registry_add_func(&reg, f);
        }
        cbm_registry_finalize(&reg);
        CLSPContext ctx;
        CBMResolvedCallArray out = {0};
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        c_lsp_add_include(&ctx, "latch.h", "test.latch");
        const CBMRegisteredFunc *f = c_lookup_call_target(&ctx, "test.caller.Twin", "Acquire");
        ASSERT_NOT_NULL(f);
        extra += strcmp(f->qualified_name, "test.latch_extra.Twin.Acquire") == 0;
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    ASSERT_EQ(extra, 0);
    PASS();
}

/* A name written as a class in a std class rules out the project's classes, but
 * for a stand-in; any other qualifier rules out nothing. */
TEST(clsp_std_names_rule_out_project_classes) {
    static const struct {
        const char *type_qn;
        const char *short_name;
        const char *class_qn;
        const char *owner; /* a class around it, or NULL */
        bool fits;
    } cases[] = {
        {"std.map.iterator", "iterator", "test.tree.Tree.iterator", NULL, false},
        {".std.map.iterator", "iterator", "test.tree.Tree.iterator", NULL, false},
        {"std.vector<test.tree.Tree>.iterator", "iterator", "test.tree.Tree.iterator", NULL, false},
        {"std.map.iterator", "iterator", "test.map.Tree.iterator", NULL, false},
        {"std.map.iterator", "iterator", "test.impl.std.map.iterator", NULL, true},
        /* std::X is also the guess for a bare X */
        {"std.optional", "optional", "test.own.dap.optional", NULL, true},
        /* a stand-in in the calling file, unless it is nested in a class */
        {"std.chrono.day", "day", "test.caller.day", NULL, true},
        {"std.chrono.day", "day", "test.caller.cal.day", NULL, true},
        {"std.chrono.day", "day", "test.caller.Cal.day", "test.caller.Cal", false},
        /* an unknown qualifier may be an alias, a macro, a derived class */
        {"cm.optional", "optional", "test.own.dap.optional", NULL, true},
        {"Derived.Item", "Item", "test.base.Base.Item", NULL, true},
        {"Tree.iterator", "iterator", "test.tree.ns.Tree.iterator", NULL, true},
        {".apache.thrift.Proto", "Proto", "test.proto.my_apache.thrift.Proto", NULL, true},
        {"iterator", "iterator", "test.tree.Tree.iterator", NULL, true},
        {"test.caller.iterator", "iterator", "test.tree.Tree.iterator", NULL, true},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        CBMArena arena;
        cbm_arena_init(&arena);
        CBMTypeRegistry reg;
        cbm_registry_init(&reg, &arena);
        CBMRegisteredType t = {0};
        t.qualified_name = cases[i].class_qn;
        t.short_name = cases[i].short_name;
        cbm_registry_add_type(&reg, t);
        if (cases[i].owner) {
            CBMRegisteredType owner = {0};
            owner.qualified_name = cases[i].owner;
            owner.short_name = "Cal";
            cbm_registry_add_type(&reg, owner);
        }
        CBMRegisteredFunc f = {0};
        f.qualified_name = cbm_arena_sprintf(&arena, "%s.step", cases[i].class_qn);
        f.receiver_type = cases[i].class_qn;
        f.short_name = "step";
        cbm_registry_add_func(&reg, f);
        cbm_registry_finalize(&reg);
        CLSPContext ctx;
        CBMResolvedCallArray out = {0};
        c_lsp_init(&ctx, &arena, "", 0, &reg, "test.caller", true, &out);
        bool got = c_lookup_call_target(&ctx, cases[i].type_qn, "step") != NULL;
        if (got != cases[i].fits) {
            printf("  %s for %s: got %d\n", cases[i].class_qn, cases[i].type_qn, got);
        }
        ASSERT_EQ(got, cases[i].fits);
        c_lsp_release(&ctx);
        cbm_arena_destroy(&arena);
    }
    PASS();
}

TEST(clsp_qualified_type_annotations_skip_dead_registry_lookup) {
    enum { N = 500 };
    size_t sz = (size_t)N * 128 + 512;
    char *src = malloc(sz);
    ASSERT_NOT_NULL(src);
    size_t pos = (size_t)snprintf(src, sz,
                                  "namespace ns {\n"
                                  "struct Widget {\n"
                                  "  void ping() {}\n"
                                  "};\n"
                                  "}\n");
    for (int i = 0; i < N; i++) {
        pos += (size_t)snprintf(src + pos, sz - pos,
                                "void f%d(ns::Widget *w, test::ns::Widget *tw, std::string s) {\n"
                                "  std::string tmp;\n"
                                "  w->ping();\n"
                                "  tw->ping();\n"
                                "}\n",
                                i);
    }
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    ASSERT_NOT_NULL(r);
    int resolved = count_real_resolved(r, "ns.Widget.ping");
    printf("    qualified_types (N=%d): work=%llu real=%d\n", N, (unsigned long long)work,
           resolved);
    ASSERT_EQ(resolved, 2 * N);
    /* 43 steps for each function; the lookup would add three. */
    ASSERT_LT(work, (uint64_t)22000);
    cbm_free_result(r);
    PASS();
}

static int count_field_rows(const CBMFileResult *r, const char *caller, const char *target) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &r->resolved_calls.items[i];
        n += row->kind == CBM_RESOLVED_FIELD_REFERENCE && strstr(row->caller_qn, caller) &&
             strstr(row->callee_qn, target);
    }
    return n;
}

/* A name of a method body is looked up in the fields of its class once, not at
 * every occurrence. */
TEST(clsp_bare_member_names_are_looked_up_once) {
    enum { FIELDS = 400, USES = 400, CAP = 40000 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(src, CAP, "struct Wide {\n");
    for (int i = 0; i < FIELDS; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "  int f%d;\n", i);
    }
    pos += snprintf(src + pos, (size_t)(CAP - pos), "  void run() {\n");
    for (int i = 0; i < USES; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "    use(kUnit, f%d);\n", FIELDS - 1);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos), "  }\n};\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    ASSERT_NOT_NULL(r);
    int rows = count_field_rows(r, "Wide.run", "Wide.f399");
    cbm_free_result(r);
    printf("    bare_names (%d fields, %d uses): work=%llu\n", FIELDS, USES,
           (unsigned long long)work);
    ASSERT_EQ(rows, USES);
    ASSERT_LT(work, (uint64_t)20000);
    PASS();
}

/* Bases that share their bases: a name is asked for once in every class, not once on
 * every way to it. */
TEST(clsp_bare_member_names_walk_each_base_once) {
    enum { LAYERS = 5, WIDE = 10, CAP = 40000 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(src, CAP, "struct Root { int deep; };\n");
    for (int layer = 0; layer < LAYERS; layer++) {
        for (int i = 0; i < WIDE; i++) {
            pos += snprintf(src + pos, (size_t)(CAP - pos), "struct L%d_%d : ", layer, i);
            for (int k = 0; k < (layer ? WIDE : 1); k++) {
                pos += layer ? snprintf(src + pos, (size_t)(CAP - pos), "%sL%d_%d", k ? ", " : "",
                                        layer - 1, k)
                             : snprintf(src + pos, (size_t)(CAP - pos), "Root");
            }
            pos += snprintf(src + pos, (size_t)(CAP - pos), " { int own%d; };\n", i);
        }
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos),
                   "struct Top : L4_0 { void run() { use(deep, kUnit, kOther); } };\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    uint64_t work = cbm_lsp_work_take();
    free(src);
    ASSERT_NOT_NULL(r);
    int rows = count_field_rows(r, "Top.run", "Root.deep");
    cbm_free_result(r);
    printf("    layered_bases (%d x %d): work=%llu\n", LAYERS, WIDE, (unsigned long long)work);
    ASSERT_EQ(rows, 1);
    ASSERT_LT(work, (uint64_t)20000);
    PASS();
}

/* A base far up: the answer does not depend on which class of the chain asked first. */
TEST(clsp_bare_member_names_in_a_long_chain_of_bases) {
    enum { LEVELS = 120, LOWER = 60, CAP = 40000 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(src, CAP, "struct L0 { int root; };\n");
    for (int i = 1; i < LEVELS; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "struct L%d : L%d { int f%d; };\n", i,
                        i - 1, i);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos),
                   "struct Far : L%d { int far() { return root; } };\n"
                   "struct Near : L%d { int near() { return root; } };\n",
                   LEVELS - 1, LOWER);
    CBMFileResult *r = extract_cpp(src);
    free(src);
    ASSERT_NOT_NULL(r);
    int below = count_field_rows(r, "Near.near", "L0.root");
    cbm_free_result(r);
    ASSERT_EQ(below, 1);
    PASS();
}

/* A search that ends at its limit says nothing for a class nearer to the one that has
 * the member, also when that class has another base and was asked in between. */
TEST(clsp_long_way_to_a_base_does_not_hide_the_short_one) {
    enum { LEVELS = 61, FIRST = 10, SECOND = 20, CAP = 20000 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(src, CAP, "struct L0 { int root; };\nstruct Plain {};\n");
    for (int i = 1; i < LEVELS; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "struct L%d : L%d {};\n", i, i - 1);
    }
    pos += snprintf(src + pos, (size_t)(CAP - pos),
                    "struct Mid : L%d, Plain {};\nstruct F0 : L%d {};\nstruct S0 : Mid {};\n",
                    LEVELS - 1, LEVELS - 1);
    for (int i = 1; i < SECOND; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "struct F%d : F%d {};\nstruct S%d : S%d {};\n",
                        i, i - 1, i, i - 1);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos),
                   "struct One : F%d { int one() { return root; } };\n"
                   "struct Two : S%d { int two() { return root; } };\n"
                   "struct Direct : Mid { int direct() { return root; } };\n",
                   FIRST, SECOND - 1);
    CBMFileResult *r = extract_cpp(src);
    free(src);
    ASSERT_NOT_NULL(r);
    const int direct = count_field_rows(r, "Direct.direct", "L0.root");
    cbm_free_result(r);
    ASSERT_EQ(direct, 1);
    PASS();
}

/* The steps taken for a name that no class has: `alone` levels of one class each, then
 * `shared` levels of two classes that have both classes below as bases. */
static uint64_t member_search_steps(int alone, int shared) {
    enum { CAP = 20000 };
    char *src = malloc(CAP);
    int pos = snprintf(src, CAP, "struct A0 { int a; };\nstruct B0 { int b; };\n");
    for (int i = 1; i < shared; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos),
                        "struct A%d : A%d, B%d {};\nstruct B%d : A%d, B%d {};\n", i, i - 1, i - 1, i,
                        i - 1, i - 1);
    }
    pos += snprintf(src + pos, (size_t)(CAP - pos), "struct C0 : A%d, B%d {};\n", shared - 1,
                    shared - 1);
    for (int i = 1; i <= alone; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "struct C%d : C%d {};\n", i, i - 1);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos),
                   "struct Top : C%d { int top() { return missing + 1; } };\n", alone);
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    const uint64_t steps = cbm_lsp_work_take();
    free(src);
    cbm_free_result(r);
    return steps;
}

/* The steps taken for the class `Item` of a parameter: two classes have one, and the
 * method around stands in a class over `shared` levels of shared bases. */
static uint64_t scope_search_steps(int shared) {
    enum { CAP = 20000 };
    char *src = malloc(CAP);
    int pos = snprintf(src, CAP, "struct One { struct Item { void go() {} }; };\n"
                                 "struct Two { struct Item { void go() {} }; };\n"
                                 "struct A0 {};\nstruct B0 {};\n");
    for (int i = 1; i < shared; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos),
                        "struct A%d : A%d, B%d {};\nstruct B%d : A%d, B%d {};\n", i, i - 1, i - 1, i,
                        i - 1, i - 1);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos),
                   "struct Top : A%d, B%d { void top(Item &i) { i.go(); } };\n", shared - 1,
                   shared - 1);
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_cpp(src);
    const uint64_t steps = cbm_lsp_work_take();
    free(src);
    cbm_free_result(r);
    return steps;
}

TEST(clsp_scope_of_a_class_with_shared_bases) {
    const uint64_t few = scope_search_steps(6);
    const uint64_t many = scope_search_steps(15);
    printf("    scope over shared bases: 6 levels=%llu steps, 15 levels=%llu\n",
           (unsigned long long)few, (unsigned long long)many);
    ASSERT_LT(many, few * 5);
    PASS();
}

/* A class that several others derive from is asked once for a name, also where the
 * search ends at its limit. */
TEST(clsp_many_levels_of_shared_bases) {
    const uint64_t within = member_search_steps(50, 8);
    const uint64_t beyond = member_search_steps(50, 24);
    printf("    shared bases: 8 levels=%llu steps, 24 levels=%llu\n", (unsigned long long)within,
           (unsigned long long)beyond);
    ASSERT_LT(beyond, within * 3);
    const uint64_t few = member_search_steps(0, 65);
    const uint64_t many = member_search_steps(0, 130);
    printf("    shared bases: 65 levels=%llu steps, 130 levels=%llu\n", (unsigned long long)few,
           (unsigned long long)many);
    ASSERT_LT(many, few * 3);
    PASS();
}

/* Every form of a parameter hides the member of its name. */
TEST(clsp_parameters_hide_the_member) {
    CBMFileResult *r = extract_cpp(
        "struct Par {\n  int width;\n  int plain() { return width; }\n"
        "  int hid1(int width = 0) { return width; }\n"
        "  int hid2(int width[]) { return width[0]; }\n"
        "  int hid3(int (&width)[3]) { return width[1]; }\n"
        "  int hid4(int*& width) { return *width; }\n"
        "  int hid5(int (*width)(int)) { return use(width); }\n"
        "  template <class... A> int hid6(A&&... width) { return use(width...); }\n"
        "  int hid7(int Par::*width) { return use(width); }\n"
        "  int hid8(int (Par::*width)(int)) { return use(width); }\n"
        "  int hid9(int lib::Par::*const width) { return use(width); }\n"
        "  int hid10() { int Par::*width = 0; return use(width); }\n"
        "  int hid11() { int (Par::*width)(int); return use(width); }\n"
        "  int hid12() { int Par::**width = nullptr; return use(width); }\n};\n");
    ASSERT_NOT_NULL(r);
    int plain = count_field_rows(r, "Par.plain", "Par.width");
    int hidden = count_field_rows(r, "Par.hid", "Par.width");
    cbm_free_result(r);
    ASSERT_EQ(plain, 1);
    ASSERT_EQ(hidden, 0);
    PASS();
}

/* A member named without an object may belong to a type of another file: the file says
 * which types those are. A name of a type is no member. */
TEST(clsp_notes_the_types_of_other_files) {
    CBMFileResult *r = extract_cpp("#include \"deck.h\"\nstruct Own { int own; };\n"
                                   "int Deck::sum() const { return total; }\n"
                                   "struct Hand : Base<int> { int get() { return total; } };\n"
                                   "int lid() { return use<lib::Text>(Limits::most + Own::own); }\n"
                                   "int lip() { return low::Limits::least + Limits::mean; }\n");
    ASSERT_NOT_NULL(r);
    char names[256];
    snprintf(names, sizeof(names), "%s", r->open_type_names ? r->open_type_names : "");
    cbm_free_result(r);
    ASSERT_STR_EQ(names, "Deck|Base|Limits");
    PASS();
}

static int count_calls_from(const CBMFileResult *r, const char *caller, const char *target) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &r->resolved_calls.items[i];
        n += row->kind == CBM_RESOLVED_INVOCATION && row->confidence > 0 &&
             strstr(row->caller_qn, caller) && strstr(row->callee_qn, target);
    }
    return n;
}

/* `head.run()` in a method is `this->head.run()`, unless a local has the name. */
TEST(clsp_bare_member_has_its_type) {
    CBMFileResult *r = extract_cpp(
        "struct Other { void run() {} int left; };\n"
        "struct Node { void run() {} int left; Node *next; };\n"
        "struct Root { Node deep; };\n"
        "Other peek();\n"
        "struct List : Root {\n  Node head;\n  Node *tail;\n  Node peek;\n"
        "  void own() { head.run(); }\n"
        "  void arrow() { tail->next->run(); }\n"
        "  void base() { deep.run(); }\n"
        "  void inner() { auto f = [this] { head.run(); }; f(); }\n"
        "  void field() { use(head.left); }\n"
        "  void twin() { peek.run(); }\n"
        "  void local() { Other head; head.run(); }\n"
        "  void param(Other head) { head.run(); }\n"
        "  void blind() { auto head = unseen(); head.run(); }\n"
        "  template <class... A> void pack(A... head) { use(head.run()...); }\n"
        "  void each() { for (auto &head : unseen()) head.run(); }\n"
        "  void later();\n};\n"
        "void List::later() { head.run(); }\n"
        "void loose() { head.run(); }\n");
    ASSERT_NOT_NULL(r);
    int typed = count_calls_from(r, "List.own", "Node.run") +
                count_calls_from(r, "List.arrow", "Node.run") +
                count_calls_from(r, "List.base", "Node.run") +
                count_calls_from(r, "List.inner", "Node.run") +
                count_calls_from(r, "List.twin", "Node.run") +
                count_calls_from(r, "List.later", "Node.run");
    int field = count_field_rows(r, "List.field", "Node.left");
    int hidden = count_calls_from(r, "List.local", "Node.run") +
                 count_calls_from(r, "List.param", "Node.run") +
                 count_calls_from(r, "List.blind", "Node.run") +
                 count_calls_from(r, "List.pack", "Node.run") +
                 count_calls_from(r, "List.each", "Node.run") +
                 count_calls_from(r, "loose", "Node.run");
    int locals = count_calls_from(r, "List.local", "Other.run") +
                 count_calls_from(r, "List.param", "Other.run");
    cbm_free_result(r);
    ASSERT_EQ(typed, 6);
    ASSERT_EQ(field, 1);
    ASSERT_EQ(hidden, 0);
    ASSERT_EQ(locals, 2);
    PASS();
}

/* Every form of a local hides the member of its name, and is called by its own type
 * where that is known. `child` is a Node pointer and `kid` a Node in the class. */
TEST(clsp_every_local_hides_the_member) {
    static const struct {
        const char *body;
        bool typed; /* the type of the local is known here */
    } shapes[] = {
        {"Other *child; child->run();", true},
        {"Other *const child = get(); child->run();", true},
        {"Other *child(nullptr); child->run();", false},
        {"Other *child(given); child->run();", true},
        {"Other *child(unseen); child->run();", false},
        {"Other kid(unseen); kid.run();", false},
        {"Other kid(int); use(kid(1));", false},
        {"Other *child{nullptr}; child->run();", true},
        {"Other *&child = given; child->run();", true},
        {"auto *&child = given; child->run();", true},
        {"auto *child = get(); child->run();", true},
        {"Other *other = get(), *child = other; child->run();", true},
        {"static Other *child = get(); child->run();", true},
        {"Other kid[4]; kid[0].run();", true},
        {"Other kid[2][2]; kid[0][0].run();", true},
        {"Other *child[4]; child[0]->run();", true},
        {"Other *child[1] = {given}; child[0]->run();", true},
        {"Other (*kid)[2] = nullptr; (*kid)[0].run();", false},
        {"Other (&kid)[2] = many; kid[0].run();", false},
        {"Other &kid(one); kid.run();", true},
        {"for (Other *child : all()) child->run();", true},
        {"for (Other *const child : all()) child->run();", true},
        {"for (Other *&child : all()) child->run();", true},
        {"for (auto *child : all()) child->run();", false},
        {"for (auto &child : all()) child->run();", false},
        {"for (Other (&kid)[2] : rows()) kid[0].run();", false},
        {"for (auto [child, x] : pairs()) child->run();", false},
        {"for (auto &[child, x] : pairs()) child->run();", false},
        {"for (Other *child = get(); child;) child->run();", true},
        {"auto [child, x] = Pair(); child->run();", true},
        {"auto &[child, x] = pair; child->run();", false},
        {"try { } catch (Other kid) { kid.run(); }", true},
        {"try { } catch (Other *child) { child->run(); }", true},
        {"if (Other *child = get()) child->run();", true},
        {"if (Other *child = get(); child) child->run();", true},
        {"switch (Other *child = get(); 1) { case 1: child->run(); }", true},
        {"while (Other *child = get()) child->run();", true},
        {"auto f = [child = get()] { child->run(); }; f();", true},
        {"Other *child = get(); auto f = [child] { child->run(); }; f();", true},
        {"auto f = [](Other *child) { child->run(); }; f(get());", true},
        {"auto f = [](Other *child[]) { child[0]->run(); }; f(nullptr);", true},
    };
    enum { SHAPES = sizeof(shapes) / sizeof(shapes[0]), CAP = 16384 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(src, CAP,
                       "struct Node { void run() {} };\nstruct Other { void run() {} };\n"
                       "struct Pair { Other *first; Other *second; };\nOther *get();\n"
                       "extern Other *given;\nextern Other one;\nextern Other many[2];\n"
                       "Other *named;\nOther *row[2];\n"
                       "struct List {\n  Node *child;\n  Node kid;\n  Node *named;\n  Node *row[2];\n"
                       "  void proto() { Other *make(int); child->run(); }\n"
                       "  void global() { named->run(); }\n  void globals() { row[0]->run(); }\n"
                       "  void after() { { Other *child = get(); } child->run(); }\n");
    for (int i = 0; i < SHAPES; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos), "  void s%d_() { %s }\n", i, shapes[i].body);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos), "};\n");
    CBMFileResult *r = extract_cpp(src);
    free(src);
    ASSERT_NOT_NULL(r);
    int bad = 0;
    for (int i = 0; i < SHAPES; i++) {
        char caller[32];
        snprintf(caller, sizeof(caller), "List.s%d_", i);
        const int member = count_calls_from(r, caller, "Node.run");
        const int local = count_calls_from(r, caller, "Other.run");
        if (member != 0 || local != shapes[i].typed) {
            printf("    %s: %d calls of the member, %d of the local\n", shapes[i].body, member, local);
            bad++;
        }
    }
    const int plain = count_calls_from(r, "List.proto", "Node.run") +
                      count_calls_from(r, "List.after", "Node.run") +
                      count_calls_from(r, "List.global", "Node.run");
    cbm_free_result(r);
    ASSERT_EQ(bad, 0);
    ASSERT_EQ(plain, 4);
    PASS();
}

/* The type of a name that is known only behind one more step: a smart pointer class of
 * the project, `const` in a template argument, a loop over a reference, an alias for the
 * type of a member, and `Gear g(Gear::kSmall)`, which reads like a prototype. */
TEST(clsp_types_one_step_further) {
    static const char *const calls[] = {
        "gear_->run();",
        "(*gear_).run();",
        "unique_ptr<Gear> own; own->run();",
        "std::vector<const Gear *> all; for (const auto *g : all) g->run();",
        "std::vector<const Gear *> all; for (auto g : all) g->run();",
        "std::vector<const Gear> all; for (const auto &g : all) g.run();",
        "std::vector<Gear *> v; const std::vector<Gear *> &all = v; for (auto *g : all) g->run();",
        "for (auto *g : given) g->run();",
        "for (auto *g : kept()) g->run();",
        "named_->run();",
        "Gear g(Gear::kSmall); g.run();",
        "Gear g(1, Gear::kSmall); g.run();",
        "Gear g(Other::kOne); g.run();",
        "made(1).run();",
        "found(1)->run();",
    };
    enum { CALLS = sizeof(calls) / sizeof(calls[0]), CAP = 8192 };
    char *src = malloc(CAP);
    ASSERT_NOT_NULL(src);
    int pos = snprintf(
        src, CAP,
        "#include <vector>\n"
        "template <class T> class unique_ptr : public base::unique_ptr<T> {\n public:\n"
        "  using original = base::unique_ptr<T>;\n"
        "  typename original::pointer operator->() const { return original::get(); }\n"
        "  typename std::add_lvalue_reference<T>::type operator*() const { return *this; }\n};\n"
        "struct Gear {\n  enum Size { kSmall };\n  void run() const {}\n};\n"
        "struct Other {\n  enum Size { kOne };\n  struct Inner {};\n  typedef int Kind;\n"
        "  void run() const {}\n};\n"
        "Gear made(Other::Kind);\nGear *found(Other::Kind);\n"
        "const std::vector<const Gear *> &kept();\n"
        "struct Box {\n  using Ptr = std::unique_ptr<Gear>;\n  unique_ptr<Gear> gear_;\n"
        "  Ptr named_;\n  void proto() { Gear other(Other::Inner); other.run(); }\n");
    for (int i = 0; i < CALLS; i++) {
        pos += snprintf(src + pos, (size_t)(CAP - pos),
                        "  void s%d_(const std::vector<Gear *> &given) { %s }\n", i, calls[i]);
    }
    (void)snprintf(src + pos, (size_t)(CAP - pos), "};\n");
    CBMFileResult *r = extract_cpp(src);
    free(src);
    ASSERT_NOT_NULL(r);
    int bad = 0;
    for (int i = 0; i < CALLS; i++) {
        char caller[32];
        snprintf(caller, sizeof(caller), "Box.s%d_", i);
        if (count_calls_from(r, caller, "Gear.run") != 1) {
            printf("    %s: no call of the class\n", calls[i]);
            bad++;
        }
    }
    const int proto = count_calls_from(r, "Box.proto", "Gear.run");
    cbm_free_result(r);
    ASSERT_EQ(bad, 0);
    ASSERT_EQ(proto, 0);
    PASS();
}

/* A method or a class of the nearer class hides the data member of a base, and what is
 * called in `told()` is no data member that cannot be called. */
TEST(clsp_nearer_member_hides_the_field_of_a_base) {
    CBMFileResult *r = extract_cpp(
        "struct Node { void run() {} };\nstruct Other { void run() {} };\n"
        "struct Call { Other operator()(int) { return Other(); } };\n"
        "struct Deep { Node *next; Node size; Node item; Node told; Node kept;\n"
        "  Call paint; Call blend; };\n"
        "struct Mid : Deep {\n  Other *next() { return nullptr; }\n  Other size() { return Other(); }\n"
        "  struct item { void run() {} };\n  Other told();\n  Call fun;\n"
        "  void by_next() { next()->run(); }\n  void by_size() { size().run(); }\n"
        "  void by_item() { item().run(); }\n  void by_told() { told().run(); }\n"
        "  void by_kept() { kept.run(); }\n  void by_call() { fun(1).run(); }\n"
        "  Node paint(int) { return Node(); }\n  struct blend { blend(int) {} void run() {} };\n"
        "  void as_method() { paint(1).run(); }\n  void as_class() { blend(1).run(); }\n};\n"
        "struct Low : Mid { void by_low() { next()->run(); size().run(); kept.run(); } };\n");
    ASSERT_NOT_NULL(r);
    const int node = count_calls_from(r, "Mid.by_", "Node.run");
    const int kept = count_calls_from(r, "Mid.by_kept", "Node.run");
    const int next = count_calls_from(r, "Mid.by_next", "Other.run");
    const int size = count_calls_from(r, "Mid.by_size", "Other.run");
    const int item = count_calls_from(r, "Mid.by_item", "item.run");
    const int call = count_calls_from(r, "Mid.by_call", "Other.run");
    const int low = count_calls_from(r, "Low.by_low", "Node.run");
    const int method = count_calls_from(r, "Mid.as_method", "Node.run");
    const int nested = count_calls_from(r, "Mid.as_class", "blend.run");
    cbm_free_result(r);
    ASSERT_EQ(kept, 1);
    ASSERT_EQ(node, 1);
    ASSERT_EQ(next, 1);
    ASSERT_EQ(size, 1);
    ASSERT_EQ(item, 1);
    ASSERT_EQ(call, 1);
    ASSERT_EQ(low, 1);
    ASSERT_EQ(method, 1);
    ASSERT_EQ(nested, 1);
    PASS();
}

/* A search for the scope that ends at its limit says nothing for a class nearer to it. */
TEST(clsp_scope_of_a_class_after_a_longer_search) {
    enum { LEVELS = 31, CAP = 8192 };
    char src[CAP];
    int pos = snprintf(src, sizeof(src), "struct C0 { struct Item { void go() {} }; };\n");
    for (int i = 1; i < LEVELS; i++) {
        pos += snprintf(src + pos, sizeof(src) - (size_t)pos, "struct C%d : C%d {};\n", i, i - 1);
    }
    (void)snprintf(src + pos, sizeof(src) - (size_t)pos,
                   "struct Far : C25 { void far(Item &i) { i.go(); } };\n"
                   "struct Near : C10 { void near_by(Item &i) { i.go(); } };\n"
                   "struct Quay { struct Item { void go() {} }; };\n");
    CBMFileResult *r = extract_cpp(src);
    ASSERT_NOT_NULL(r);
    const int right = count_calls_from(r, "Near.near_by", "C0.Item.go");
    cbm_free_result(r);
    ASSERT_EQ(right, 1);
    PASS();
}

/* A capture with an initializer is a local of the lambda, whatever its type. */
TEST(clsp_init_capture_hides_the_member) {
    CBMFileResult *r = extract_cpp("struct Pane {\n  int grid;\n"
                                   "  void go(Unseen& u) { auto f = [grid = u.copy()] { use(grid); }; f(); }\n"
                                   "  void plain() { auto f = [this] { use(grid); }; f(); }\n};\n"
                                   "struct Timer { int left; };\n"
                                   "void start(Timer t) { auto f = [t = t.copy()] { use(t.left); }; f(); }\n");
    ASSERT_NOT_NULL(r);
    int moved = count_field_rows(r, "start", "Timer.left");
    int hidden = count_field_rows(r, "Pane.go", "Pane.grid");
    int plain = count_field_rows(r, "Pane.plain", "Pane.grid");
    cbm_free_result(r);
    ASSERT_EQ(hidden, 0);
    ASSERT_EQ(plain, 1);
    ASSERT_EQ(moved, 1);
    PASS();
}

SUITE(c_lsp) {
    RUN_TEST(clsp_duplicate_receiver_include_selection);
    RUN_TEST(clsp_duplicate_receiver_member_candidates);
    RUN_TEST(clsp_std_names_rule_out_project_classes);
    RUN_TEST(clsp_short_name_alone_prefers_no_member);
    RUN_TEST(clsp_include_names_a_whole_module);
    RUN_TEST(clsp_member_goes_before_the_top_level_of_a_header);
    RUN_TEST(clsp_bare_member_names_are_looked_up_once);
    RUN_TEST(clsp_bare_member_names_walk_each_base_once);
    RUN_TEST(clsp_bare_member_names_in_a_long_chain_of_bases);
    RUN_TEST(clsp_long_way_to_a_base_does_not_hide_the_short_one);
    RUN_TEST(clsp_many_levels_of_shared_bases);
    RUN_TEST(clsp_scope_of_a_class_after_a_longer_search);
    RUN_TEST(clsp_scope_of_a_class_with_shared_bases);
    RUN_TEST(clsp_parameters_hide_the_member);
    RUN_TEST(clsp_notes_the_types_of_other_files);
    RUN_TEST(clsp_bare_member_has_its_type);
    RUN_TEST(clsp_every_local_hides_the_member);
    RUN_TEST(clsp_types_one_step_further);
    RUN_TEST(clsp_nearer_member_hides_the_field_of_a_base);
    RUN_TEST(clsp_init_capture_hides_the_member);
    RUN_TEST(clsp_qualified_type_annotations_skip_dead_registry_lookup);
    RUN_TEST(clsp_issue1527_depth_failure_reports_all_entry_points);
    RUN_TEST(scope_issue1527_recovery_sizes_from_all_bindings);
    RUN_TEST(clsp_issue1527_memo_allocation_failure_is_reported);
    RUN_TEST(clsp_issue1527_memo_and_depth_failures_are_sticky);
    RUN_TEST(clsp_issue1527_preprocessed_memo_failure_is_reported);
    RUN_TEST(clsp_issue1527_preprocessed_depth_failure_is_reported);
    RUN_TEST(registry_issue1527_index_preserves_registration_order);
    RUN_TEST(clsp_issue1527_cross_file_memo_failures_propagate);
    RUN_TEST(clsp_issue1546_cross_entry_points_read_crlf_string_splice);
    RUN_TEST(clsp_issue1527_long_binary_chain_is_not_nesting);
}

/* Second half of the C/C++ LSP suite, run as its own parallel unit so the
 * two heaviest chain-resolution stress tests execute on separate workers
 * instead of serializing in one suite (matches pipeline_b). */
SUITE(c_lsp_b) {
    RUN_TEST(clsp_issue1527_long_receiver_chain_is_not_nesting);
    RUN_TEST(clsp_c_reassigned_function_pointer_calls_join_exact_occurrences);
    RUN_TEST(clsp_c_nested_function_pointer_shadow_restores_outer_target);
    RUN_TEST(clsp_cpp_repeated_same_leaf_calls_join_exact_occurrences);
    RUN_TEST(clsp_cuda_repeated_same_leaf_calls_join_exact_occurrences);
    RUN_TEST(clsp_cpp_new_expression_joins_exact_occurrence);
    RUN_TEST(clsp_c_global_initializer_does_not_inherit_previous_function_caller);
    RUN_TEST(clsp_c_preprocessed_coordinate_collision_isolated);
    RUN_TEST(clsp_cpp_preprocessed_coordinate_collision_isolated);
    RUN_TEST(clsp_cuda_preprocessed_coordinate_collision_isolated);
    RUN_TEST(clsp_preprocessed_destructor_rewrite_respects_origin_during_rewrite);
    RUN_TEST(clsp_tier2_shared_registry_readonly_c);
    RUN_TEST(clsp_tier2_shared_registry_readonly_cpp);
    RUN_TEST(clsp_cpp_shared_registry_resolves_bases_from_the_derived_class);
    RUN_TEST(clsp_cpp_call_through_resolved_base_binds_the_base_method);
    RUN_TEST(seal_py_shared_registry_readonly);
    RUN_TEST(registry_overlay_chain_iterates_and_copies_on_write);
    RUN_TEST(clsp_method_return_refinement_is_copy_on_write);
    RUN_TEST(clsp_symbol_lookup_skips_a_function_without_a_name);
    RUN_TEST(seal_py_shared_registry_readonly_fields);
    RUN_TEST(seal_py_overlay_existing_field_keeps_shared_type);
    RUN_TEST(seal_cs_shared_registry_readonly);
    RUN_TEST(seal_ts_shared_registry_readonly);
    RUN_TEST(seal_go_shared_registry_readonly);
    RUN_TEST(registry_short_name_indexes);
    RUN_TEST(clsp_simple_var_decl);
    RUN_TEST(clsp_pointer_arrow);
    RUN_TEST(clsp_dot_access);
    RUN_TEST(clsp_auto_inference);
    RUN_TEST(clsp_namespace_qualified);
    RUN_TEST(clsp_constructor);
    RUN_TEST(clsp_new_delete);
    RUN_TEST(clsp_implicit_this);
    RUN_TEST(clsp_class_template_out_of_line_method_resolves_its_members);
    RUN_TEST(clsp_qualified_out_of_line_definitions_join_their_def_qn);
    RUN_TEST(clsp_scoped_nested_type_resolves_its_own_class);
    RUN_TEST(clsp_explicit_this);
    RUN_TEST(clsp_type_alias);
    RUN_TEST(clsp_typedef);
    RUN_TEST(clsp_scope_chain);
    RUN_TEST(clsp_static_cast);
    RUN_TEST(clsp_using_namespace);
    RUN_TEST(clsp_cmode);
    RUN_TEST(clsp_direct_call);
    RUN_TEST(clsp_direct_callcpp);
    RUN_TEST(clsp_stdlib_call);
    RUN_TEST(clsp_multiple_calls_same_func);
    RUN_TEST(clsp_return_type_chain);
    RUN_TEST(clsp_method_chaining);
    RUN_TEST(clsp_inheritance);
    RUN_TEST(clsp_operator_stream);
    RUN_TEST(clsp_cross_file);
    RUN_TEST(clsp_nocrash_template_expression);
    RUN_TEST(clsp_nocrash_template_extra_call_args);
    RUN_TEST(clsp_nocrash_template_function_multi_param_nested_call);
    RUN_TEST(clsp_calls_attributed_to_function_issue220);
    RUN_TEST(clsp_nocrash_issue355_xxhash_header);
    RUN_TEST(clsp_nocrash_issue312_default_template_auto_param);
    RUN_TEST(clsp_nocrash_lambda);
    RUN_TEST(clsp_nocrash_nested_namespace);
    RUN_TEST(clsp_nocrash_empty_source);
    RUN_TEST(clsp_nocrash_complex_class);
    RUN_TEST(clsp_operator_subscript);
    RUN_TEST(clsp_operator_binary);
    RUN_TEST(clsp_operator_unary);
    RUN_TEST(clsp_functor);
    RUN_TEST(clsp_copy_constructor);
    RUN_TEST(clsp_delete_destructor);
    RUN_TEST(clsp_range_for);
    RUN_TEST(clsp_parent_namespace);
    RUN_TEST(clsp_conversion_operator_bool);
    RUN_TEST(clsp_namespace_alias);
    RUN_TEST(clsp_template_in_namespace);
    RUN_TEST(clsp_nocrash_using_enum);
    RUN_TEST(clsp_nocrash_multiple_inheritance);
    RUN_TEST(clsp_nocrash_pointer_arithmetic);
    RUN_TEST(clsp_function_pointer);
    RUN_TEST(clsp_function_pointer_decay);
    RUN_TEST(clsp_overload_by_arg_count);
    RUN_TEST(clsp_template_default_args);
    RUN_TEST(clsp_spaceship_operator);
    RUN_TEST(clsp_nocrash_concept);
    RUN_TEST(clsp_dependent_member_access);
    RUN_TEST(clsp_nocrash_try_catch);
    RUN_TEST(clsp_macro_wrapped_call);
    RUN_TEST(clsp_macro_wrapped_declarator_caller_qn_issue946);
    RUN_TEST(clsp_macro_with_args);
    RUN_TEST(clsp_recursive_macro);
    RUN_TEST(clsp_conditional_macro);
    RUN_TEST(clsp_token_paste);
    RUN_TEST(clsp_no_macro_no_overhead);
    RUN_TEST(clsp_variadic_macro);
    RUN_TEST(clsp_cppmacro_method_call);
    RUN_TEST(clsp_struct_field_extraction);
    RUN_TEST(clsp_struct_field_defs_tolspdefs);
    RUN_TEST(clsp_make_shared_template_arg);
    RUN_TEST(clsp_make_unique_template_arg);
    RUN_TEST(clsp_template_class_method_return_type);
    RUN_TEST(clsp_trailing_return_type);
    RUN_TEST(clsp_trailing_return_type_method);
    RUN_TEST(clsp_cppclass_field_extraction);
    RUN_TEST(clsp_std_variant);
    RUN_TEST(clsp_std_deque);
    RUN_TEST(clsp_std_filesystem);
    RUN_TEST(clsp_std_accumulate);
    RUN_TEST(clsp_std_string_stream);
    RUN_TEST(clsp_abseil_status_or);
    RUN_TEST(clsp_spdlog_logger);
    RUN_TEST(clsp_qtqstring);
    RUN_TEST(clsp_adl_swap);
    RUN_TEST(clsp_adl_operator_free_func);
    RUN_TEST(clsp_adl_std_sort);
    RUN_TEST(clsp_adl_no_false_positive);
    RUN_TEST(clsp_overload_by_type);
    RUN_TEST(clsp_overload_by_type_method);
    RUN_TEST(clsp_lambda_trailing_return);
    RUN_TEST(clsp_lambda_body_inference);
    RUN_TEST(clsp_inline_namespace_libc);
    RUN_TEST(clsp_inline_namespace_gcc);
    RUN_TEST(clsp_implicit_string_conversion);
    RUN_TEST(clsp_numeric_promotion);
    RUN_TEST(clsp_virtual_override);
    RUN_TEST(clsp_base_pointer_call);
    RUN_TEST(clsp_crtp_basic);
    RUN_TEST(clsp_crtp_multi_param);
    RUN_TEST(clsp_range_for_map);
    RUN_TEST(clsp_range_for_custom_iterator);
    RUN_TEST(clsp_tad_free_function_identity);
    RUN_TEST(clsp_tad_make_pair_like);
    RUN_TEST(clsp_structured_binding_pair);
    RUN_TEST(clsp_structured_binding_struct);
    RUN_TEST(clsp_structured_binding_more_names_than_fields);
    RUN_TEST(clsp_ternary_type);
    RUN_TEST(clsp_chained_method_calls);
    RUN_TEST(clsp_std_vector_push_back);
    RUN_TEST(clsp_iterator_deref);
    RUN_TEST(clsp_enum_class_usage);
    RUN_TEST(clsp_multiple_return_paths);
    RUN_TEST(clsp_nested_template);
    RUN_TEST(clsp_const_ref);
    RUN_TEST(clsp_std_function_callback);
    RUN_TEST(clsp_optional_value_access);
    RUN_TEST(clsp_typedef_chain);
    RUN_TEST(clsp_if_init_statement);
    RUN_TEST(clsp_dependent_type_member);
    RUN_TEST(clsp_auto_return_function);
    RUN_TEST(clsp_move_semantics);
    RUN_TEST(clsp_multi_level_inheritance);
    RUN_TEST(clsp_range_for_structured_binding);
    RUN_TEST(clsp_cross_file_include);
    RUN_TEST(clsp_function_returning_ref);
    RUN_TEST(clsp_template_method_chain);
    RUN_TEST(clsp_algorithm_with_lambda);
    RUN_TEST(clsp_static_cast_chain);
    RUN_TEST(clsp_smart_pointer_arrow);
    RUN_TEST(clsp_static_method_call);
    RUN_TEST(clsp_subscript_draw);
    RUN_TEST(clsp_auto_from_method_return);
    RUN_TEST(clsp_nested_class_return_type);
    RUN_TEST(clsp_make_shared_chain);
    RUN_TEST(clsp_dependent_member_call);
    RUN_TEST(clsp_default_args);
    RUN_TEST(clsp_gap_std_forward);
    RUN_TEST(clsp_gap_generic_lambda);
    RUN_TEST(clsp_gap_decltype_return);
    RUN_TEST(clsp_gap_std_move);
    RUN_TEST(clsp_probe_c_struct_callback);
    RUN_TEST(clsp_probe_c_typedef_struct);
    RUN_TEST(clsp_probe_c_nested_struct);
    RUN_TEST(clsp_probe_c_array_decay);
    RUN_TEST(clsp_probe_c_compound_literal);
    RUN_TEST(clsp_probe_c_chained_func_calls);
    RUN_TEST(clsp_probe_c_enum_param);
    RUN_TEST(clsp_probe_c_global_var_func_call);
    RUN_TEST(clsp_probe_cpp_dynamic_cast);
    RUN_TEST(clsp_probe_cpp_reinterpret_cast);
    RUN_TEST(clsp_probe_cpp_const_cast);
    RUN_TEST(clsp_probe_cpp_const_method_overload);
    RUN_TEST(clsp_probe_cpp_using_base_method);
    RUN_TEST(clsp_probe_cpp_pair_access);
    RUN_TEST(clsp_probe_cpp_builder_pattern);
    RUN_TEST(clsp_probe_cpp_exception_catch_var);
    RUN_TEST(clsp_probe_cpp_for_loop_iterator);
    RUN_TEST(clsp_probe_cpp_nested_class_access);
    RUN_TEST(clsp_probe_cpp_static_member_var);
    RUN_TEST(clsp_probe_cpp_std_array_access);
    RUN_TEST(clsp_probe_cpp_unordered_map_access);
    RUN_TEST(clsp_probe_cpp_lambda_capture);
    RUN_TEST(clsp_probe_cpp_tuple_get);
    RUN_TEST(clsp_probe_cpp_initializer_list);
    RUN_TEST(clsp_probe_cpp_conditional_method);
    RUN_TEST(clsp_gap_multiple_inheritance);
    RUN_TEST(clsp_c_union_member_access);
    RUN_TEST(clsp_c_void_pointer_cast);
    RUN_TEST(clsp_c_double_pointer);
    RUN_TEST(clsp_c_static_local_call);
    RUN_TEST(clsp_c_array_of_struct_loop);
    RUN_TEST(clsp_c_func_ptr_typedef);
    RUN_TEST(clsp_c_nested_func_calls);
    RUN_TEST(clsp_c_struct_return_chain);
    RUN_TEST(clsp_c_conditional_call);
    RUN_TEST(clsp_c_switch_case_call);
    RUN_TEST(clsp_c_recursive_call);
    RUN_TEST(clsp_c_struct_member_func_ptr);
    RUN_TEST(clsp_c_variadic_call);
    RUN_TEST(clsp_c_const_qualified_param);
    RUN_TEST(clsp_c_while_loop_call);
    RUN_TEST(clsp_c_do_while_call);
    RUN_TEST(clsp_c_ternary_call);
    RUN_TEST(clsp_c_multiple_return_calls);
    RUN_TEST(clsp_cpp_ref_param);
    RUN_TEST(clsp_cpp_const_ref_param);
    RUN_TEST(clsp_cpp_rvalue_ref_param);
    RUN_TEST(clsp_cpp_anonymous_namespace);
    RUN_TEST(clsp_cpp_nested_namespace_decl);
    RUN_TEST(clsp_cpp_pure_virtual);
    RUN_TEST(clsp_cpp_protected_inheritance);
    RUN_TEST(clsp_cpp_constexpr_call);
    RUN_TEST(clsp_cpp_default_member_init);
    RUN_TEST(clsp_cpp_multiple_vars_one_type);
    RUN_TEST(clsp_cpp_while_method_call);
    RUN_TEST(clsp_cpp_for_range_auto_ref);
    RUN_TEST(clsp_cpp_for_range_const_auto_ref);
    RUN_TEST(clsp_cpp_new_expression);
    RUN_TEST(clsp_cpp_scoped_enum_param);
    RUN_TEST(clsp_cpp_multiple_smart_ptrs);
    RUN_TEST(clsp_cpp_try_catch_multiple);
    RUN_TEST(clsp_cpp_lambda_capture_this);
    RUN_TEST(clsp_cpp_operator_plus_method);
    RUN_TEST(clsp_cpp_operator_assign);
    RUN_TEST(clsp_cpp_explicit_template_instantiation);
    RUN_TEST(clsp_cpp_nested_method_call_in_arg);
    RUN_TEST(clsp_cpp_return_method_call_result);
    RUN_TEST(clsp_cpp_static_factory_method);
    RUN_TEST(clsp_cpp_deep_inheritance_chain);
    RUN_TEST(clsp_cpp_override_virtual);
    RUN_TEST(clsp_cpp_scope_resolution_call);
    RUN_TEST(clsp_cpp_init_list_construct);
    RUN_TEST(clsp_cpp_return_smart_ptr);
    RUN_TEST(clsp_cpp_assign_in_if);
    RUN_TEST(clsp_cpp_nullptr_check);
    RUN_TEST(clsp_cpp_explicit_ptr_from_new);
    RUN_TEST(clsp_cpp_multiple_methods_same_obj);
    RUN_TEST(clsp_cpp_nested_class_method);
    RUN_TEST(clsp_cpp_diamond_inheritance);
    RUN_TEST(clsp_cpp_switch_method_call);
    RUN_TEST(clsp_cpp_throw_expression);
    RUN_TEST(clsp_cpp_for_init_decl);
    RUN_TEST(clsp_heavycpp_const_overload_discrimination);
    RUN_TEST(clsp_heavycpp_pair_field_type);
    RUN_TEST(clsp_heavycpp_iterator_deref);
    RUN_TEST(clsp_heavycpp_template_func_syntax);
    RUN_TEST(clsp_audit_c_comma_operator);
    RUN_TEST(clsp_audit_c_cast_then_field_call);
    RUN_TEST(clsp_audit_c_nested_struct_field_call);
    RUN_TEST(clsp_audit_c_array_subscript_call);
    RUN_TEST(clsp_audit_c_func_ptr_alias);
    RUN_TEST(clsp_audit_c_generic_selection);
    RUN_TEST(clsp_audit_c_for_loop_func_call);
    RUN_TEST(clsp_audit_c_assert_macro_call);
    RUN_TEST(clsp_audit_cpp_auto_from_new);
    RUN_TEST(clsp_audit_cpp_auto_from_factory);
    RUN_TEST(clsp_audit_cpp_auto_from_smart_ptr_factory);
    RUN_TEST(clsp_audit_cpp_decltype_var);
    RUN_TEST(clsp_audit_cpp_auto_from_ternary);
    RUN_TEST(clsp_audit_cpp_if_constexpr);
    RUN_TEST(clsp_audit_cpp_structured_binding_from_tuple);
    RUN_TEST(clsp_audit_cpp_ctad);
    RUN_TEST(clsp_audit_cpp_user_defined_literal);
    RUN_TEST(clsp_audit_cpp_aggregate_init);
    RUN_TEST(clsp_audit_cpp_covariant_return);
    RUN_TEST(clsp_audit_heavycpp_variadic_template);
    RUN_TEST(clsp_audit_heavycpp_enable_if);
    RUN_TEST(clsp_audit_heavycpp_perfect_forwarding);
    RUN_TEST(clsp_audit_heavycpp_policy_based_design);
    RUN_TEST(clsp_audit_heavycpp_expression_template);
    RUN_TEST(clsp_audit_heavycpp_template_template_param);
    RUN_TEST(clsp_audit_heavycpp_concept_constrained);
    RUN_TEST(clsp_audit_heavycpp_coroutine);
    RUN_TEST(clsp_expr_gap_sizeof_type);
    RUN_TEST(clsp_expr_gap_sizeof_expr);
    RUN_TEST(clsp_expr_gap_alignof_expr);
    RUN_TEST(clsp_expr_gap_binary_comparison_bool);
    RUN_TEST(clsp_expr_gap_logical_and_or);
    RUN_TEST(clsp_expr_gap_parenthesized_method_call);
    RUN_TEST(clsp_expr_gap_assignment_type_chain);
    RUN_TEST(clsp_expr_gap_update_expr_type_preservation);
    RUN_TEST(clsp_expr_gap_unary_bitwise_not);
    RUN_TEST(clsp_expr_gap_unary_plus);
    RUN_TEST(clsp_expr_gap_address_of_then_arrow);
    RUN_TEST(clsp_expr_gap_double_pointer_deref);
    RUN_TEST(clsp_expr_gap_deref_then_arrow);
    RUN_TEST(clsp_expr_gap_comma_expr_method_call);
    RUN_TEST(clsp_expr_gap_raw_string_literal);
    RUN_TEST(clsp_expr_gap_concatenated_string);
    RUN_TEST(clsp_expr_gap_char_literal_type);
    RUN_TEST(clsp_expr_gap_bool_literal_type);
    RUN_TEST(clsp_expr_gap_nullptr_type);
    RUN_TEST(clsp_expr_gap_number_literal_int);
    RUN_TEST(clsp_expr_gap_number_literal_float);
    RUN_TEST(clsp_stmt_gap_array_param_decl);
    RUN_TEST(clsp_stmt_gap_carray_param_bracket);
    RUN_TEST(clsp_stmt_gap_for_range_over_return_value);
    RUN_TEST(clsp_stmt_gap_multiple_using_decl);
    RUN_TEST(clsp_stmt_gap_typedef_func_ptr);
    RUN_TEST(clsp_stmt_gap_catch_multiple_types);
    RUN_TEST(clsp_stmt_gap_namespace_alias_chain);
    RUN_TEST(clsp_stmt_gap_using_alias_template);
    RUN_TEST(clsp_call_gap_nested_new_expressions);
    RUN_TEST(clsp_call_gap_chained_operators);
    RUN_TEST(clsp_call_gap_operator_plus_equals);
    RUN_TEST(clsp_call_gap_operator_minus_method);
    RUN_TEST(clsp_call_gap_unary_operator_star);
    RUN_TEST(clsp_call_gap_subscript_operator_emission);
    RUN_TEST(clsp_call_gap_delete_destructor_emission);
    RUN_TEST(clsp_call_gap_constructor_from_init_list);
    RUN_TEST(clsp_call_gap_constructor_from_parens);
    RUN_TEST(clsp_call_gap_constructor_from_variables);
    RUN_TEST(clsp_call_gap_local_prototype_is_not_a_variable);
    RUN_TEST(clsp_call_gap_constructor_from_template_parameter);
    RUN_TEST(clsp_call_gap_constructed_variable_is_cpp_only);
    RUN_TEST(clsp_call_gap_copy_constructor_emission);
    RUN_TEST(clsp_call_gap_conversion_operator_in_if);
    RUN_TEST(clsp_call_gap_functor_call_emission);
    RUN_TEST(clsp_call_gap_adlfree_function);
    RUN_TEST(clsp_call_gap_implicit_this_method_call);
    RUN_TEST(clsp_call_gap_template_func_qualified_call);
    RUN_TEST(clsp_cgap_struct_init_and_field_call);
    RUN_TEST(clsp_cgap_enum_var_as_param);
    RUN_TEST(clsp_cgap_static_func_call);
    RUN_TEST(clsp_cgap_void_func_no_return);
    RUN_TEST(clsp_cgap_multi_level_struct_access);
    RUN_TEST(clsp_cgap_cast_in_func_arg);
    RUN_TEST(clsp_cgap_ternary_in_arg);
    RUN_TEST(clsp_cgap_nested_func_call_in_condition);
    RUN_TEST(clsp_cgap_for_loop_all_parts);
    RUN_TEST(clsp_cgap_while_condition_call);
    RUN_TEST(clsp_cgap_return_value_func_call);
    RUN_TEST(clsp_cross_gap_cast_then_method_chain);
    RUN_TEST(clsp_cross_gap_new_then_method_chain);
    RUN_TEST(clsp_cross_gap_lambda_as_argument);
    RUN_TEST(clsp_cross_gap_auto_from_static_cast);
    RUN_TEST(clsp_cross_gap_auto_from_conditional);
    RUN_TEST(clsp_cross_gap_method_call_in_switch_case);
    RUN_TEST(clsp_cross_gap_multiple_objects_same_type);
    RUN_TEST(clsp_cross_gap_method_call_on_return_value);
    RUN_TEST(clsp_cross_gap_deep_scope_nesting);
    RUN_TEST(clsp_cross_gap_variable_shadowing);
    RUN_TEST(clsp_cross_gap_if_else_method_calls);
    RUN_TEST(clsp_cross_gap_method_result_as_arg);
    RUN_TEST(clsp_cross_gap_nested_template_method_call);
    RUN_TEST(clsp_cross_gap_static_method_with_namespace);
    RUN_TEST(clsp_cross_gap_const_method_call);
    RUN_TEST(clsp_cross_gap_pointer_to_member_via_arrow);
    RUN_TEST(clsp_cross_gap_auto_from_subscript);
    RUN_TEST(clsp_cross_gap_multiple_func_ptr_targets);
    RUN_TEST(clsp_type_gap_const_pointer_to_const);
    RUN_TEST(clsp_type_gap_volatile_pointer);
    RUN_TEST(clsp_type_gap_enum_class_member);
    RUN_TEST(clsp_type_gap_reference_to_pointer);
    RUN_TEST(clsp_type_gap_array_of_pointers);
    RUN_TEST(clsp_call_edge_method_call_on_this);
    RUN_TEST(clsp_call_edge_base_class_method_via_using);
    RUN_TEST(clsp_call_edge_template_method_explicit_args);
    RUN_TEST(clsp_auto_from_member_template_explicit_args_is_typed);
    RUN_TEST(clsp_unnamed_defaulted_template_param_keeps_declared_type);
    RUN_TEST(clsp_member_template_receiver_binds_class_params);
    RUN_TEST(clsp_member_explicit_args_never_bind_class_params);
    RUN_TEST(clsp_call_edge_recursive_mutual_call);
    RUN_TEST(clsp_call_edge_overloaded_func_diff_arg_count);
    RUN_TEST(clsp_call_edge_global_func_from_method);
    RUN_TEST(clsp_scope_gap_for_loop_var_scope);
    RUN_TEST(clsp_scope_gap_if_init_decl);
    RUN_TEST(clsp_scope_gap_while_var_decl);
    RUN_TEST(clsp_scope_gap_do_while_method_call);
    RUN_TEST(clsp_nocrash_compound_literal_field_access);
    RUN_TEST(clsp_nocrash_deeply_nested_expr);
    RUN_TEST(clsp_nocrash_empty_lambda);
    RUN_TEST(clsp_nocrash_nested_lambdas);
    RUN_TEST(clsp_nocrash_template_in_template);
    RUN_TEST(clsp_nocrash_very_long_chain);
    RUN_TEST(clsp_nocrash_mixedcand_cpp_cast);
    RUN_TEST(clsp_nocrash_extremely_large_function);
    RUN_TEST(clsp_call_gap_operator_times_equals);
    RUN_TEST(clsp_call_gap_operator_shift_left_equals);
    RUN_TEST(clsp_call_gap_operator_and_equals);
    RUN_TEST(clsp_call_gap_operator_or_equals);
    RUN_TEST(clsp_pattern_auto_ref_from_method_return);
    RUN_TEST(clsp_pattern_auto_ptr_from_new);
    RUN_TEST(clsp_pattern_auto_from_make_shared);
    RUN_TEST(clsp_pattern_multi_declarator_same_line);
    RUN_TEST(clsp_pattern_struct_ptr_arrow_chain);
    RUN_TEST(clsp_pattern_constexpr_variable);
    RUN_TEST(clsp_pattern_inline_variable);
    RUN_TEST(clsp_pattern_string_view_param);
    RUN_TEST(clsp_pattern_initializer_list_constructor);
    RUN_TEST(clsp_pattern_template_member_access);
    RUN_TEST(clsp_pattern_map_iterator_second);
    RUN_TEST(clsp_pattern_func_returning_pointer);
    RUN_TEST(clsp_pattern_multiple_catch_same_func);
    RUN_TEST(clsp_pattern_method_call_in_ternary_branch);
    RUN_TEST(clsp_pattern_nested_class_from_outer_scope);
    RUN_TEST(clsp_pattern_volatile_method_call);
    RUN_TEST(clsp_pattern_enum_switch_call);
    RUN_TEST(clsp_fix1_template_return_type_smart_ptr_factory);
    RUN_TEST(clsp_fix1_template_return_type_vector_factory);
    RUN_TEST(clsp_fix1_template_return_type_map_factory);
    RUN_TEST(clsp_fix1_template_return_type_shared_ptr);
    RUN_TEST(clsp_fix2_struct_field_access_simple);
    RUN_TEST(clsp_fix2_struct_field_access_pair_second);
    RUN_TEST(clsp_fix2_struct_field_access_cstruct);
    RUN_TEST(clsp_fix2_struct_field_access_nested_ptr_field);
    RUN_TEST(clsp_fix3_typedef_func_ptr_call);
    RUN_TEST(clsp_fix3_direct_func_ptr_assign);
    RUN_TEST(clsp_fix4_forward_decl_return_type);
    RUN_TEST(clsp_fix4_forward_decl_simple_call);
    RUN_TEST(clsp_fix4_cforward_decl);
    RUN_TEST(clsp_fix5_user_defined_literal);
    RUN_TEST(clsp_fix5_user_defined_literal_string);
    RUN_TEST(clsp_gap_v2_auto_from_ternary);
    RUN_TEST(clsp_gap_v2_auto_from_static_method);
    RUN_TEST(clsp_gap_v2_auto_from_subscript);
    RUN_TEST(clsp_gap_v2_auto_from_method_return);
    RUN_TEST(clsp_gap_v2_auto_from_chained_method_return);
    RUN_TEST(clsp_gap_v2_reassigned_variable);
    RUN_TEST(clsp_gap_v2_multiple_vars_from_same_type);
    RUN_TEST(clsp_gap_v2_derived_object_calls_base_method);
    RUN_TEST(clsp_gap_v2_base_pointer_to_derived);
    RUN_TEST(clsp_gap_v2_multiple_inheritance);
    RUN_TEST(clsp_gap_v2_vector_push_back_and_iterate);
    RUN_TEST(clsp_gap_v2_map_insert_and_access);
    RUN_TEST(clsp_gap_v2_shared_ptr_method_call);
    RUN_TEST(clsp_gap_v2_optional_value_access);
    RUN_TEST(clsp_gap_v2_method_call_on_parameter);
    RUN_TEST(clsp_gap_v2_method_call_on_const_ref);
    RUN_TEST(clsp_gap_v2_method_call_on_pointer_param);
    RUN_TEST(clsp_gap_v2_return_value_chain);
    RUN_TEST(clsp_gap_v2_c_struct_ptr_param);
    RUN_TEST(clsp_gap_v2_c_func_ptr_in_struct);
    RUN_TEST(clsp_gap_v2_c_callback_param);
    RUN_TEST(clsp_gap_v2_c_static_func);
    RUN_TEST(clsp_gap_v2_c_nested_struct_access);
    RUN_TEST(clsp_gap_v2_c_enum_switch);
    RUN_TEST(clsp_gap_v2_simple_template_instantiation);
    RUN_TEST(clsp_gap_v2_template_with_multiple_params);
    RUN_TEST(clsp_gap_v2_nested_template_type);
    RUN_TEST(clsp_gap_v2_namespace_function);
    RUN_TEST(clsp_gap_v2_nested_namespace);
    RUN_TEST(clsp_gap_v2_using_namespace);
    RUN_TEST(clsp_gap_v2_operator_plus_member_call);
    RUN_TEST(clsp_gap_v2_stream_operator);
    RUN_TEST(clsp_gap_v2_explicit_constructor_call);
    RUN_TEST(clsp_gap_v2_brace_init_constructor);
    RUN_TEST(clsp_gap_v2_temporary_object_method_call);
    RUN_TEST(clsp_gap_v2_lambda_capture_method_call);
    RUN_TEST(clsp_gap_v2_lambda_return_type_used);
    RUN_TEST(clsp_gap_v2_catch_exception_method);
    RUN_TEST(clsp_gap_v2_static_member_function);
    RUN_TEST(clsp_gap_v2_enum_class_used_in_switch);
    RUN_TEST(clsp_gap_v2_builder_pattern);
    RUN_TEST(clsp_gap_v2_method_chaining_ref);
    RUN_TEST(clsp_gap_v2_raiilock_guard);
    RUN_TEST(clsp_gap_v2_typedef_class);
    RUN_TEST(clsp_gap_v2_using_alias);
    RUN_TEST(clsp_gap_v2_using_template_alias);
    RUN_TEST(clsp_gap_v2_if_null_check);
    RUN_TEST(clsp_gap_v2_try_catch_finally);
    RUN_TEST(clsp_gap_v2_method_call_in_for_init);
    RUN_TEST(clsp_gap_v2_nested_method_call_args);
    RUN_TEST(clsp_gap_v2_conditional_method_call);
    RUN_TEST(clsp_fix_cstruct_func_ptr_chain_call);
    RUN_TEST(clsp_fix_cast_chained_method);
    RUN_TEST(clsp_fix_catch_by_value);
    RUN_TEST(clsp_fix_subscript_on_auto_var);
    RUN_TEST(clsp_fix_lambda_capture_this);
    RUN_TEST(clsp_cpp17_structured_binding_pair);
    RUN_TEST(clsp_cpp17_structured_binding_struct);
    RUN_TEST(clsp_cpp17_structured_binding_array);
    RUN_TEST(clsp_cpp17_structured_binding_const);
    RUN_TEST(clsp_cpp17_structured_binding_map);
    RUN_TEST(clsp_cpp17_structured_binding_nested);
    RUN_TEST(clsp_cpp17_structured_binding_tuple);
    RUN_TEST(clsp_cpp17_structured_binding_in_if);
    RUN_TEST(clsp_cpp17_if_init_simple);
    RUN_TEST(clsp_cpp17_if_init_with_type);
    RUN_TEST(clsp_cpp17_switch_init);
    RUN_TEST(clsp_cpp17_if_init_lock);
    RUN_TEST(clsp_cpp17_fold_expr_sum);
    RUN_TEST(clsp_cpp17_fold_expr_binary);
    RUN_TEST(clsp_cpp17_fold_expr_comma);
    RUN_TEST(clsp_cpp17_fold_expr_logical);
    RUN_TEST(clsp_cpp17_ctadvector);
    RUN_TEST(clsp_cpp17_ctadpair);
    RUN_TEST(clsp_cpp17_ctadoptional);
    RUN_TEST(clsp_cpp17_ctadtuple);
    RUN_TEST(clsp_cpp17_ctaduser_defined);
    RUN_TEST(clsp_cpp17_ctadlock_guard);
    RUN_TEST(clsp_cpp17_optional_value);
    RUN_TEST(clsp_cpp17_optional_arrow);
    RUN_TEST(clsp_cpp17_optional_deref);
    RUN_TEST(clsp_cpp17_optional_has_value);
    RUN_TEST(clsp_cpp17_variant_get);
    RUN_TEST(clsp_cpp17_variant_visit);
    RUN_TEST(clsp_cpp17_any_any_cast);
    RUN_TEST(clsp_cpp17_optional_value_or);
    RUN_TEST(clsp_cpp17_optional_and_then);
    RUN_TEST(clsp_cpp17_optional_transform);
    RUN_TEST(clsp_cpp17_if_constexpr_body);
    RUN_TEST(clsp_cpp17_inline_variable);
    RUN_TEST(clsp_cpp17_nested_namespace);
    RUN_TEST(clsp_cpp17_constexpr_if);
    RUN_TEST(clsp_cpp17_string_view);
    RUN_TEST(clsp_cpp17_filesystem_path);
    RUN_TEST(clsp_cpp17_user_defined_literal);
    RUN_TEST(clsp_cpp17_class_template_deduction);
    RUN_TEST(clsp_cpp17_apply_tuple);
    RUN_TEST(clsp_cpp17_invoke_result);
    RUN_TEST(clsp_cpp20_concept_constrained_func);
    RUN_TEST(clsp_cpp20_concept_requires_clause);
    RUN_TEST(clsp_cpp20_concept_auto_param);
    RUN_TEST(clsp_cpp20_concept_nested);
    RUN_TEST(clsp_cpp20_concept_conjunction);
    RUN_TEST(clsp_cpp20_concept_subsumption);
    RUN_TEST(clsp_cpp20_concept_on_method);
    RUN_TEST(clsp_cpp20_requires_expression);
    RUN_TEST(clsp_cpp20_co_await_expr);
    RUN_TEST(clsp_cpp20_co_yield_expr);
    RUN_TEST(clsp_cpp20_co_return_expr);
    RUN_TEST(clsp_cpp20_coroutine_handle);
    RUN_TEST(clsp_cpp20_task);
    RUN_TEST(clsp_cpp20_coroutine_body_calls);
    RUN_TEST(clsp_cpp20_generator);
    RUN_TEST(clsp_cpp20_nested_co_await);
    RUN_TEST(clsp_cpp20_ranges_pipeline);
    RUN_TEST(clsp_cpp20_ranges_for_each);
    RUN_TEST(clsp_cpp20_views_transform);
    RUN_TEST(clsp_cpp20_views_filter);
    RUN_TEST(clsp_cpp20_ranges_sort);
    RUN_TEST(clsp_cpp20_views_take);
    RUN_TEST(clsp_cpp20_ranges_iterator);
    RUN_TEST(clsp_cpp20_ranges_projection);
    RUN_TEST(clsp_cpp20_consteval_func);
    RUN_TEST(clsp_cpp20_constinit_var);
    RUN_TEST(clsp_cpp20_designated_init);
    RUN_TEST(clsp_cpp20_three_way_comparison);
    RUN_TEST(clsp_cpp20_span_access);
    RUN_TEST(clsp_cpp20_jthread);
    RUN_TEST(clsp_cpp20_format_string);
    RUN_TEST(clsp_cpp20_source_location);
    RUN_TEST(clsp_cpp20_using_enum);
    RUN_TEST(clsp_cpp20_lambda_template_param);
    RUN_TEST(clsp_cpp20_lambda_init_capture);
    RUN_TEST(clsp_template_enable_if_method);
    RUN_TEST(clsp_template_enable_if_return);
    RUN_TEST(clsp_template_void_t);
    RUN_TEST(clsp_template_is_detected);
    RUN_TEST(clsp_template_if_constexprsfinae);
    RUN_TEST(clsp_template_conditional_type);
    RUN_TEST(clsp_template_decltype_return);
    RUN_TEST(clsp_template_trailing_return);
    RUN_TEST(clsp_template_partial_spec_pointer);
    RUN_TEST(clsp_template_partial_spec_const);
    RUN_TEST(clsp_template_full_spec);
    RUN_TEST(clsp_template_member_spec);
    RUN_TEST(clsp_template_static_member_spec);
    RUN_TEST(clsp_template_type_trait_spec);
    RUN_TEST(clsp_template_variadic_func);
    RUN_TEST(clsp_template_variadic_class);
    RUN_TEST(clsp_template_parameter_pack);
    RUN_TEST(clsp_template_fold_over_args);
    RUN_TEST(clsp_template_variadic_inheritance);
    RUN_TEST(clsp_template_recursive_variadic);
    RUN_TEST(clsp_template_make_from_variadic);
    RUN_TEST(clsp_template_tuple_element);
    RUN_TEST(clsp_template_dependent_type);
    RUN_TEST(clsp_template_dependent_name);
    RUN_TEST(clsp_template_nested_dependent);
    RUN_TEST(clsp_template_dependent_return);
    RUN_TEST(clsp_template_dependent_field);
    RUN_TEST(clsp_template_dependent_method_call);
    RUN_TEST(clsp_template_dependent_base_class);
    RUN_TEST(clsp_template_two_phase);
    RUN_TEST(clsp_template_expr_template);
    RUN_TEST(clsp_template_policy_based_log);
    RUN_TEST(clsp_template_policy_based_alloc);
    RUN_TEST(clsp_template_template_template);
    RUN_TEST(clsp_template_mixin_pattern);
    RUN_TEST(clsp_template_type_erasure);
    RUN_TEST(clsp_template_static_assert);
    RUN_TEST(clsp_tad_simple_func);
    RUN_TEST(clsp_tad_return_type_deduction);
    RUN_TEST(clsp_tad_multi_param);
    RUN_TEST(clsp_tad_explicit_args);
    RUN_TEST(clsp_tad_partial_explicit);
    RUN_TEST(clsp_tad_default_arg);
    RUN_TEST(clsp_tad_perfect_forwarding);
    RUN_TEST(clsp_tad_auto_return);
    RUN_TEST(clsp_rw_shared_ptr_arrow);
    RUN_TEST(clsp_rw_unique_ptr_arrow);
    RUN_TEST(clsp_rw_shared_ptr_get);
    RUN_TEST(clsp_rw_shared_ptr_deref);
    RUN_TEST(clsp_rw_shared_ptr_chain);
    RUN_TEST(clsp_rw_weak_ptr_lock);
    RUN_TEST(clsp_rw_make_shared_method_chain);
    RUN_TEST(clsp_rw_shared_ptr_cast);
    RUN_TEST(clsp_rw_iterator_for_loop);
    RUN_TEST(clsp_rw_iterator_deref);
    RUN_TEST(clsp_rw_iterator_arrow);
    RUN_TEST(clsp_rw_reverse_iterator);
    RUN_TEST(clsp_rw_const_iterator);
    RUN_TEST(clsp_rw_insert_iterator);
    RUN_TEST(clsp_rw_iterator_advance);
    RUN_TEST(clsp_rw_iterator_distance);
    RUN_TEST(clsp_rw_stack_push);
    RUN_TEST(clsp_rw_queue_front);
    RUN_TEST(clsp_rw_priority_queue_top);
    RUN_TEST(clsp_rw_deque_access);
    RUN_TEST(clsp_rw_set_insert);
    RUN_TEST(clsp_rw_multi_map_range);
    RUN_TEST(clsp_rw_lock_guard_scope);
    RUN_TEST(clsp_rw_unique_lock_scope);
    RUN_TEST(clsp_rw_scoped_timer);
    RUN_TEST(clsp_rw_file_handle);
    RUN_TEST(clsp_rw_transaction_scope);
    RUN_TEST(clsp_rw_connection_pool);
    RUN_TEST(clsp_rw_scope_guard);
    RUN_TEST(clsp_rw_factory_method);
    RUN_TEST(clsp_rw_abstract_factory);
    RUN_TEST(clsp_rw_factory_function);
    RUN_TEST(clsp_rw_builder_pattern);
    RUN_TEST(clsp_rw_singleton);
    RUN_TEST(clsp_rw_prototype_clone);
    RUN_TEST(clsp_rw_factory_registry);
    RUN_TEST(clsp_rw_named_constructor);
    RUN_TEST(clsp_rw_observer_notify);
    RUN_TEST(clsp_rw_observer_subscribe);
    RUN_TEST(clsp_rw_visitor_accept);
    RUN_TEST(clsp_rw_visitor_visit);
    RUN_TEST(clsp_rw_strategy_execute);
    RUN_TEST(clsp_rw_strategy_set_algorithm);
    RUN_TEST(clsp_rw_command_execute);
    RUN_TEST(clsp_rw_command_undo);
    RUN_TEST(clsp_rw_mediator_send);
    RUN_TEST(clsp_rw_chain_of_responsibility);
    RUN_TEST(clsp_rw_mvccontroller);
    RUN_TEST(clsp_rw_event_loop);
    RUN_TEST(clsp_rw_plugin_system);
    RUN_TEST(clsp_rw_pipeline_stage);
    RUN_TEST(clsp_rw_middleware_chain);
    RUN_TEST(clsp_rw_state_machine);
    RUN_TEST(clsp_rw_actor_model);
    RUN_TEST(clsp_rw_reactive_stream);
    RUN_TEST(clsp_stl_vector_push_back);
    RUN_TEST(clsp_stl_vector_emplace_back);
    RUN_TEST(clsp_stl_vector_reserve);
    RUN_TEST(clsp_stl_vector_clear);
    RUN_TEST(clsp_stl_map_insert);
    RUN_TEST(clsp_stl_map_find);
    RUN_TEST(clsp_stl_map_erase);
    RUN_TEST(clsp_stl_map_count);
    RUN_TEST(clsp_stl_unordered_map_insert);
    RUN_TEST(clsp_stl_unordered_map_find);
    RUN_TEST(clsp_stl_set_insert);
    RUN_TEST(clsp_stl_set_find);
    RUN_TEST(clsp_stl_set_count);
    RUN_TEST(clsp_stl_list_push_front);
    RUN_TEST(clsp_stl_list_pop_front);
    RUN_TEST(clsp_stl_list_sort);
    RUN_TEST(clsp_stl_array_at);
    RUN_TEST(clsp_stl_array_fill);
    RUN_TEST(clsp_stl_string_append);
    RUN_TEST(clsp_stl_string_substr);
    RUN_TEST(clsp_stl_sort);
    RUN_TEST(clsp_stl_find);
    RUN_TEST(clsp_stl_for_each);
    RUN_TEST(clsp_stl_transform);
    RUN_TEST(clsp_stl_copy);
    RUN_TEST(clsp_stl_accumulate);
    RUN_TEST(clsp_stl_count);
    RUN_TEST(clsp_stl_remove);
    RUN_TEST(clsp_stl_unique);
    RUN_TEST(clsp_stl_reverse);
    RUN_TEST(clsp_stl_min_element);
    RUN_TEST(clsp_stl_max_element);
    RUN_TEST(clsp_stl_binary_search);
    RUN_TEST(clsp_stl_lower_bound);
    RUN_TEST(clsp_stl_partition);
    RUN_TEST(clsp_stl_begin);
    RUN_TEST(clsp_stl_end);
    RUN_TEST(clsp_stl_next);
    RUN_TEST(clsp_stl_prev);
    RUN_TEST(clsp_stl_advance);
    RUN_TEST(clsp_stl_distance);
    RUN_TEST(clsp_stl_back_inserter);
    RUN_TEST(clsp_stl_front_inserter);
    RUN_TEST(clsp_stl_move_iterator);
    RUN_TEST(clsp_stl_reverse_iterator);
    RUN_TEST(clsp_stl_make_pair);
    RUN_TEST(clsp_stl_make_tuple);
    RUN_TEST(clsp_stl_tie);
    RUN_TEST(clsp_stl_get);
    RUN_TEST(clsp_stl_swap);
    RUN_TEST(clsp_stl_function_call);
    RUN_TEST(clsp_stl_bind);
    RUN_TEST(clsp_stl_ref);
    RUN_TEST(clsp_stl_cref);
    RUN_TEST(clsp_stl_invoke);
    RUN_TEST(clsp_stl_make_optional);
    RUN_TEST(clsp_stl_make_unique);
    RUN_TEST(clsp_stl_make_shared);
    RUN_TEST(clsp_stl_forward);
    RUN_TEST(clsp_stl_move);
    RUN_TEST(clsp_c_func_ptr_array);
    RUN_TEST(clsp_c_func_ptr_struct_array);
    RUN_TEST(clsp_c_vtable_struct);
    RUN_TEST(clsp_c_func_ptr_return);
    RUN_TEST(clsp_c_func_ptr_param);
    RUN_TEST(clsp_c_dispatch_table);
    RUN_TEST(clsp_c_func_ptr_cast);
    RUN_TEST(clsp_c_callback_registration);
    RUN_TEST(clsp_c_func_ptr_typedef_usage);
    RUN_TEST(clsp_c_qsort);
    RUN_TEST(clsp_c_opaque_handle);
    RUN_TEST(clsp_c_opaque_void_ptr);
    RUN_TEST(clsp_c_opaque_forward_decl);
    RUN_TEST(clsp_c_opaque_pimpl);
    RUN_TEST(clsp_c_opaque_typedef_struct);
    RUN_TEST(clsp_c_opaque_enum_flags);
    RUN_TEST(clsp_c_flex_array_member);
    RUN_TEST(clsp_c_flex_array_access);
    RUN_TEST(clsp_c_flex_array_nested);
    RUN_TEST(clsp_c_flex_array_malloc);
    RUN_TEST(clsp_c_compound_literal_arg);
    RUN_TEST(clsp_c_compound_literal_assign);
    RUN_TEST(clsp_c_compound_literal_array);
    RUN_TEST(clsp_c_compound_literal_nested);
    RUN_TEST(clsp_c_compound_literal_return);
    RUN_TEST(clsp_c_generic_basic);
    RUN_TEST(clsp_c_generic_macro);
    RUN_TEST(clsp_c_generic_default);
    RUN_TEST(clsp_c_generic_nested);
    RUN_TEST(clsp_c_bitfield_access);
    RUN_TEST(clsp_c_union_access);
    RUN_TEST(clsp_c_enum_switch);
    RUN_TEST(clsp_c_goto_label);
    RUN_TEST(clsp_c_var_args_func);
    RUN_TEST(clsp_c_inline_func);
    RUN_TEST(clsp_c_static_func);
    RUN_TEST(clsp_c_extern_func);
    RUN_TEST(clsp_c_nested_struct);
    RUN_TEST(clsp_c_typedef_chain);
    RUN_TEST(clsp_c_macro_expansion);
    RUN_TEST(clsp_c_designated_init);
    RUN_TEST(clsp_c_compound_assign);
    RUN_TEST(clsp_c_comma_expr);
    RUN_TEST(clsp_c_ternary_call_branches);
    RUN_TEST(clsp_c_sizeof_expr);
    RUN_TEST(clsp_easy_win_placement_new);
    RUN_TEST(clsp_easy_win_placement_new_array);
    RUN_TEST(clsp_easy_win_throw_constructor);
    RUN_TEST(clsp_easy_win_throw_rethrow);
    RUN_TEST(clsp_easy_win_std_move_method);
    RUN_TEST(clsp_easy_win_std_forward_method);
    RUN_TEST(clsp_easy_win_move_assign_chain);
    RUN_TEST(clsp_easy_win_conversion_operator_explicit);
    RUN_TEST(clsp_easy_win_conversion_operator_implicit);
    RUN_TEST(clsp_easy_win_adlfrom_arg_namespace);
    RUN_TEST(clsp_easy_win_adlswap);
    RUN_TEST(clsp_easy_win_overload_lvalue_ref);
    RUN_TEST(clsp_easy_win_overload_rvalue_ref);
    RUN_TEST(clsp_easy_win_sfinaeenable_if);
    RUN_TEST(clsp_easy_win_sfinaevoid_t);
    RUN_TEST(clsp_dll_custom_resolver);
    RUN_TEST(clsp_dll_cpp_static_cast);
    RUN_TEST(clsp_dll_reinterpret_cast);
    RUN_TEST(clsp_dll_no_false_positive_nonfp);
    RUN_TEST(clsp_dll_no_false_positive_no_cast);
    RUN_TEST(clsp_dll_multiple_functions);
    RUN_TEST(clsp_dll_func_ptr_typedef);
    RUN_TEST(clsp_easy_win_sfinaeconditional_return);
    RUN_TEST(clsp_issue1527_fluent_chain_work_is_polynomial);
    RUN_TEST(clsp_issue1527_scale_work_is_linear);
}
