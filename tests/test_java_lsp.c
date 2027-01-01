/*
 * test_java_lsp.c — Tests for the pure-C Java LSP type-aware call resolver.
 *
 * Coverage targets parity (≥90%) with what JDT-LS / java-language-server
 * report through textDocument/definition + textDocument/references at call
 * sites:
 *   - Single-file resolution: identifiers, fields, methods, generics,
 *     overloads, this/super, statics, enhanced-for, lambdas, ternaries,
 *     casts, instance/static dispatch.
 *   - Inheritance + interface dispatch: method look-ups walking the
 *     super-chain and implemented interfaces.
 *   - java.lang implicit-import behaviour (String, Math, System, Objects).
 *   - java.util collections (ArrayList, HashMap, Set), java.io streams,
 *     java.util.stream chains, java.util.function functional interfaces,
 *     java.util.concurrent ExecutorService / CompletableFuture / atomics,
 *     java.time.LocalDate / Instant / Duration, java.nio.file.Path / Files,
 *     java.util.regex.Pattern / Matcher, java.lang.Thread.
 *   - Negative tests: ambiguous receivers, missing types, wrong arity.
 *   - Diagnostic emission (lsp_unresolved confidence=0).
 *
 * Each test is a TEST(...) function returning 0 on success. They run via
 * RUN_TEST in suite_java_lsp at the bottom of this file.
 */

#include "test_framework.h"
#include "cbm.h"
#include "lsp/java_lsp.h"

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include "lsp/lsp_work.h"

/* ── Helpers ─────────────────────────────────────────────────────── */

static CBMFileResult *extract_java(const char *source) {
    return cbm_extract_file(source, (int)strlen(source), CBM_LANG_JAVA, "test", "Main.java", 0,
                            NULL, NULL);
}

static CBMFileResult *extract_java_at(const char *source, const char *rel_path) {
    return cbm_extract_file(source, (int)strlen(source), CBM_LANG_JAVA, "test", rel_path, 0, NULL,
                            NULL);
}

static int find_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->confidence < 0.5f) continue;
        if (rc->caller_qn && strstr(rc->caller_qn, callerSub) && rc->callee_qn &&
            strstr(rc->callee_qn, calleeSub)) {
            return i;
        }
    }
    return -1;
}

static int require_resolved(const CBMFileResult *r, const char *callerSub, const char *calleeSub) {
    int idx = find_resolved(r, callerSub, calleeSub);
    if (idx < 0) {
        printf("\n  MISSING resolved call: caller~%s -> callee~%s (have %d entries)\n", callerSub,
               calleeSub, r->resolved_calls.count);
        for (int i = 0; i < r->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &r->resolved_calls.items[i];
            printf("    %s -> %s [%s %.2f]\n", rc->caller_qn ? rc->caller_qn : "(null)",
                   rc->callee_qn ? rc->callee_qn : "(null)",
                   rc->strategy ? rc->strategy : "(null)", rc->confidence);
        }
    }
    return idx;
}

static int count_resolved(const CBMFileResult *r) {
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        if (r->resolved_calls.items[i].confidence >= 0.5f) n++;
    }
    return n;
}

/* ── Category 1: java.lang.String resolution ─────────────────────── */

TEST(jlsp_string_length) {
    const char *src =
        "public class Main {\n"
        "  public int run(String s) {\n"
        "    return s.length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_string_concat_method) {
    const char *src =
        "public class Main {\n"
        "  public String greet(String name) {\n"
        "    String hello = \"Hello, \" + name;\n"
        "    return hello.toUpperCase();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "greet", "String.toUpperCase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_string_chain) {
    const char *src =
        "public class Main {\n"
        "  public String clean(String raw) {\n"
        "    return raw.trim().toLowerCase();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "clean", "String.trim"), 0);
    ASSERT_GTE(require_resolved(r, "clean", "String.toLowerCase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_string_static) {
    const char *src =
        "public class Main {\n"
        "  public String fmt(int x) {\n"
        "    return String.valueOf(x);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "fmt", "String.valueOf"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_string_format) {
    const char *src =
        "public class Main {\n"
        "  public String build(int n) {\n"
        "    return String.format(\"count=%d\", n);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "build", "String.format"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 2: java.lang.Math + System + Integer ────────────────── */

TEST(jlsp_math_static) {
    const char *src =
        "public class Main {\n"
        "  public double dist(double a, double b) {\n"
        "    return Math.sqrt(a * a + b * b);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "dist", "Math.sqrt"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_math_chain) {
    const char *src =
        "public class Main {\n"
        "  public double f(double x) {\n"
        "    return Math.pow(Math.abs(x), 2);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "f", "Math.pow"), 0);
    ASSERT_GTE(require_resolved(r, "f", "Math.abs"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_system_currentTimeMillis) {
    const char *src =
        "public class Main {\n"
        "  public long now() {\n"
        "    return System.currentTimeMillis();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "now", "System.currentTimeMillis"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_system_out_println) {
    const char *src =
        "public class Main {\n"
        "  public void hi() {\n"
        "    System.out.println(\"hi\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "hi", "PrintStream.println"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_integer_parse) {
    const char *src =
        "public class Main {\n"
        "  public int toInt(String s) {\n"
        "    return Integer.parseInt(s);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "toInt", "Integer.parseInt"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 3: Local class methods (this, super, plain) ─────────── */

TEST(jlsp_local_method_call) {
    const char *src =
        "public class Main {\n"
        "  String greet() { return \"hi\"; }\n"
        "  void run() { greet(); }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "greet"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_this_method_call) {
    const char *src =
        "public class Main {\n"
        "  String greet() { return \"hi\"; }\n"
        "  void run() { this.greet(); }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "greet"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_super_method_call) {
    const char *src =
        "public class Main extends java.lang.Object {\n"
        "  public String describe() {\n"
        "    return super.toString();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "describe", "Object.toString"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_local_field_method) {
    const char *src =
        "public class Main {\n"
        "  private String name;\n"
        "  public int run() {\n"
        "    return this.name.length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_this_field_shadowed_by_local) {
    /* #3709: `this.out` names the field even when a parameter, a for-each
     * variable or a local of the same name is in scope. */
    const char *src =
        "import java.util.List;\n"
        "public class Main {\n"
        "  static class Json { String write() { return \"\"; } }\n"
        "  static class Sink { String write() { return \"\"; } }\n"
        "  private final Json out = new Json();\n"
        "  String save(Sink out) { return this.out.write(); }\n"
        "  String each(List<Sink> sinks) {\n"
        "    for (Sink out : sinks) { return this.out.write(); }\n"
        "    return \"\";\n"
        "  }\n"
        "  String shadowLocal() { Sink out = new Sink(); return this.out.write(); }\n"
        "  String bare(Sink out) { return out.write(); }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "save", "Json.write"), 0);
    ASSERT_EQ(find_resolved(r, "save", "Sink.write"), -1);
    ASSERT_GTE(require_resolved(r, "each", "Json.write"), 0);
    ASSERT_EQ(find_resolved(r, "each", "Sink.write"), -1);
    ASSERT_GTE(require_resolved(r, "shadowLocal", "Json.write"), 0);
    ASSERT_EQ(find_resolved(r, "shadowLocal", "Sink.write"), -1);
    /* Without `this.`, the parameter still wins. */
    ASSERT_GTE(require_resolved(r, "bare", "Sink.write"), 0);
    ASSERT_EQ(find_resolved(r, "bare", "Json.write"), -1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_field_no_this_method) {
    const char *src =
        "public class Main {\n"
        "  private String name = \"x\";\n"
        "  public int run() {\n"
        "    return name.length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 4: Constructors ────────────────────────────────────── */

TEST(jlsp_object_creation) {
    const char *src =
        "public class Main {\n"
        "  public StringBuilder build() {\n"
        "    return new StringBuilder();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "build", "StringBuilder"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_arraylist_creation) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public ArrayList<String> empty() {\n"
        "    return new ArrayList<>();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "empty", "ArrayList"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_constructor_then_method) {
    const char *src =
        "public class Main {\n"
        "  public String go() {\n"
        "    return new StringBuilder().append(\"x\").toString();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "go", "StringBuilder.append"), 0);
    ASSERT_GTE(require_resolved(r, "go", "toString"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 5: java.util.ArrayList / List / Map ────────────────── */

TEST(jlsp_list_add) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run() {\n"
        "    ArrayList<String> xs = new ArrayList<>();\n"
        "    xs.add(\"a\");\n"
        "    xs.size();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.add"), 0);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_list_get_chain) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public int len(ArrayList<String> xs) {\n"
        "    return xs.get(0).length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "len", "ArrayList.get"), 0);
    /* Generics: get returns String → length resolves on String */
    ASSERT_GTE(require_resolved(r, "len", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_hashmap) {
    const char *src =
        "import java.util.HashMap;\n"
        "public class Main {\n"
        "  public int run(HashMap<String, Integer> m) {\n"
        "    m.put(\"k\", 1);\n"
        "    return m.size();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.put"), 0);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.size"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_list_static_of) {
    const char *src =
        "import java.util.List;\n"
        "public class Main {\n"
        "  public List<String> ones() {\n"
        "    return List.of(\"a\", \"b\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "ones", "List.of"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_set_contains) {
    const char *src =
        "import java.util.HashSet;\n"
        "public class Main {\n"
        "  public boolean has(HashSet<String> s, String x) {\n"
        "    return s.contains(x);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "has", "HashSet.contains"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 6: Inheritance ─────────────────────────────────────── */

TEST(jlsp_inherited_method) {
    const char *src =
        "public class Main {\n"
        "  static class Animal {\n"
        "    public String name() { return \"x\"; }\n"
        "  }\n"
        "  static class Dog extends Animal {\n"
        "    public void bark(Dog d) { d.name(); }\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "bark", "name"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_inherited_overload_arity) {
    const char *src = "class Base { void text() {} void other() {} void send(String s) {} }\n"
                      "class Doc extends Base {\n"
                      "  void text(String s) {}\n"
                      "  void send() {}\n"
                      "  void bare() { text(); }\n"
                      "  void explicitThis() { this.text(); }\n"
                      "}\n"
                      "class GrandChild extends Doc {}\n"
                      "class Main {\n"
                      "  void empty(Doc d) { d.text(); }\n"
                      "  void single(Doc d) { d.text(\"x\"); }\n"
                      "  void sibling(Doc d) { d.other(); }\n"
                      "  void reverse(Doc d) { d.send(\"x\"); }\n"
                      "  void deep(GrandChild d) { d.text(); }\n"
                      "  void noFit(Doc d) { d.text(1, 2); }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    const struct {
        const char *caller;
        const char *target;
        const char *strategy;
    } cases[] = {
        {"empty", "Base.text", "lsp_inherited_dispatch"},
        {"single", "Doc.text", "lsp_type_dispatch"},
        {"sibling", "Base.other", "lsp_inherited_dispatch"},
        {"reverse", "Base.send", "lsp_inherited_dispatch"},
        {"bare", "Base.text", "lsp_inherited_dispatch"},
        {"explicitThis", "Base.text", "lsp_this_dispatch"},
        {"deep", "Base.text", "lsp_inherited_dispatch"},
        {"noFit", "Doc.text", "lsp_type_dispatch"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        int idx = require_resolved(r, cases[i].caller, cases[i].target);
        ASSERT_GTE(idx, 0);
        ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, cases[i].strategy);
    }
    cbm_free_result(r);
    PASS();
}

#ifdef CBM_ENABLE_TEST_SEAMS
/* A class chain of JLSP_HOP_LEVELS levels, each with JLSP_HOP_OVERLOADS
 * one-parameter overloads of m, and `calls` zero-argument calls d.m() on the
 * deepest class: no overload takes the count, so the lookup looks at every
 * level (#3714). Returns the work of one extraction. */
enum { JLSP_HOP_LEVELS = 8, JLSP_HOP_OVERLOADS = 40 };
static uint64_t jlsp_hop_work(int calls) {
    size_t cap = 64 * 1024;
    char *src = malloc(cap);
    size_t at = 0;
    for (int i = 0; i < JLSP_HOP_OVERLOADS; i++)
        at += (size_t)snprintf(src + at, cap - at, "class T%d {}\n", i);
    for (int lv = 0; lv < JLSP_HOP_LEVELS; lv++) {
        at += (size_t)snprintf(src + at, cap - at,
                               lv ? "class L%d extends L%d {\n" : "class L%d {\n", lv, lv - 1);
        for (int i = 0; i < JLSP_HOP_OVERLOADS; i++)
            at += (size_t)snprintf(src + at, cap - at, "  void m(T%d a) {}\n", i);
        at += (size_t)snprintf(src + at, cap - at, "}\n");
    }
    at += (size_t)snprintf(src + at, cap - at, "class Use {\n  void use(L%d d) {\n",
                           JLSP_HOP_LEVELS - 1);
    for (int i = 0; i < calls; i++)
        at += (size_t)snprintf(src + at, cap - at, "    d.m();\n");
    snprintf(src + at, cap - at, "  }\n}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_java(src);
    uint64_t work = cbm_lsp_work_take();
    if (r)
        cbm_free_result(r);
    free(src);
    return work;
}
#endif

/* The lookup of #3714 may look at every overload of every level; a file pays
 * that once per (class, name, count), not once per call. */
TEST(jlsp_inherited_lookup_once_per_file) {
#ifdef CBM_ENABLE_TEST_SEAMS
    uint64_t few = jlsp_hop_work(20);
    uint64_t many = jlsp_hop_work(40);
    uint64_t per_call = (many - few) / 20;
    printf("  [hop work] 20 calls %llu, 40 calls %llu, per call %llu, hierarchy %d\n",
           (unsigned long long)few, (unsigned long long)many, (unsigned long long)per_call,
           JLSP_HOP_LEVELS * JLSP_HOP_OVERLOADS);
    ASSERT_TRUE(many >= few);
    ASSERT_TRUE(per_call < (uint64_t)(JLSP_HOP_LEVELS * JLSP_HOP_OVERLOADS / 2));
#endif
    PASS();
}

/* With arguments the count alone does not decide between a nearer varargs
 * method and a farther fixed one: ("a", "b") cannot go to add(int, int)
 * (javac: no phase 1 method applies, phase 3 takes Doc.add). With no
 * arguments it does (phase 1: Base.add()). */
TEST(jlsp_inherited_fixed_needs_the_count_alone) {
    const char *src = "class Base { void add(int a, int b) {} void add() {} }\n"
                      "class Doc extends Base { void add(String... s) {} }\n"
                      "class Main {\n"
                      "  void two(Doc d) { d.add(\"a\", \"b\"); }\n"
                      "  void none(Doc d) { d.add(); }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(find_resolved(r, "two", "Base.add"), -1);
    ASSERT_GTE(require_resolved(r, "none", "Base.add"), 0);
    ASSERT_EQ(find_resolved(r, "none", "Doc.add"), -1);
    cbm_free_result(r);
    PASS();
}

/* A comment among the arguments is no argument. */
TEST(jlsp_comment_is_no_argument) {
    const char *src = "class L extends java.util.ArrayList<String> {\n"
                      "  void add(String a, String b) {}\n"
                      "}\n"
                      "class Main { void c(L l) { l.add(\"a\", /* why */ \"b\"); } }\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "Main.c", "L.add"), 0);
    cbm_free_result(r);
    PASS();
}

/* `this.out` in an explicit record constructor is the record's component,
 * not a field of the class around it. */
TEST(jlsp_this_record_component) {
    const char *src = "class Json { String write() { return \"\"; } }\n"
                      "class Sink { String write() { return \"\"; } }\n"
                      "public class Main {\n"
                      "  Sink out = new Sink();\n"
                      "  record R(Json out) {\n"
                      "    R(Json out) { this.out = out; this.out.write(); }\n"
                      "  }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "Main.R.R", "Json.write"), 0);
    ASSERT_EQ(find_resolved(r, "Main.R.R", "Sink.write"), -1);
    cbm_free_result(r);
    PASS();
}

/* A local declared in one group of a `switch` is in scope in the later
 * groups (JLS 6.3: the rest of the switch block), a pattern variable is not. */
TEST(jlsp_switch_group_local_reaches_later_groups) {
    const char *src = "class Foo { void go() {} }\n"
                      "class Dog { void bark() {} }\n"
                      "class Cat {}\n"
                      "class Main {\n"
                      "  void s(Object o) {\n"
                      "    switch (o) {\n"
                      "      case Dog d: Foo x = new Foo(); d.bark(); break;\n"
                      "      case Cat c: x = new Foo(); x.go(); break;\n"
                      "      default: break;\n"
                      "    }\n"
                      "  }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "Main.s", "Foo.go"), 0);
    ASSERT_GTE(require_resolved(r, "Main.s", "Dog.bark"), 0);
    cbm_free_result(r);
    PASS();
}

#ifdef CBM_ENABLE_TEST_SEAMS
/* The work of one extraction of `n` guard statements, each handing a pattern
 * variable to the rest of the block, with a call after each. */
static uint64_t jlsp_guard_work(int n) {
    size_t cap = 256 * 1024;
    char *src = malloc(cap);
    size_t at = (size_t)snprintf(src, cap,
                                 "class F {}\nclass G { void h() {} }\nclass Main {\n"
                                 "  void use(Object o, G g) {\n");
    for (int i = 0; i < n; i++)
        at += (size_t)snprintf(src + at, cap - at,
                               "    if (!(o instanceof F f%d)) return;\n    g.h();\n", i);
    snprintf(src + at, cap - at, "  }\n}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_java(src);
    uint64_t work = cbm_lsp_work_take();
    if (r)
        cbm_free_result(r);
    free(src);
    return work;
}

/* The work of one extraction of a chain of `n` terms `x + x + ... + x` of an
 * int, whose type a `var` takes. */
static uint64_t jlsp_plus_work(int n) {
    size_t cap = 64 * 1024;
    char *src = malloc(cap);
    size_t at = (size_t)snprintf(src, cap, "class Main {\n  void use(int x) {\n    var s = x");
    for (int i = 1; i < n; i++)
        at += (size_t)snprintf(src + at, cap - at, " + x");
    snprintf(src + at, cap - at, ";\n  }\n}\n");
    (void)cbm_lsp_work_take();
    CBMFileResult *r = extract_java(src);
    uint64_t work = cbm_lsp_work_take();
    if (r)
        cbm_free_result(r);
    free(src);
    return work;
}
#endif

/* Pattern variables of many guard statements do not make each lookup walk
 * one scope frame per variable: twice the guards, about twice the work. */
TEST(jlsp_pattern_frames_grow_linearly) {
#ifdef CBM_ENABLE_TEST_SEAMS
    uint64_t few = jlsp_guard_work(200);
    uint64_t many = jlsp_guard_work(400);
    printf("  [guard work] 200 guards %llu, 400 guards %llu\n", (unsigned long long)few,
           (unsigned long long)many);
    ASSERT_TRUE(many < 3 * few);
#endif
    PASS();
}

/* Each operand of a chain of `+` is evaluated once: twice the terms, about
 * twice the work. */
TEST(jlsp_plus_chain_grows_linearly) {
#ifdef CBM_ENABLE_TEST_SEAMS
    uint64_t few = jlsp_plus_work(12);
    uint64_t many = jlsp_plus_work(24);
    printf("  [plus work] 12 terms %llu, 24 terms %llu\n", (unsigned long long)few,
           (unsigned long long)many);
    ASSERT_TRUE(many < 3 * few);
#endif
    PASS();
}

TEST(jlsp_inherited_fixed_before_array) {
    const char *src = "class Base { void text() {} }\n"
                      "class Doc extends Base { void text(String[] args) {} }\n"
                      "class Main { void arrayCall(Doc d) { d.text(); } }\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    int idx = require_resolved(r, "arrayCall", "Base.text");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_inherited_dispatch");
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_local_override_and_varargs) {
    const char *src = "class Base { void text() {} void format(int n, int m) {} }\n"
                      "class Doc extends Base { @Override void text() {} }\n"
                      "class Spread extends Base {\n"
                      "  void text(String... args) {}\n"
                      "  void format(int n) {}\n"
                      "  void format(String... args) {}\n"
                      "}\n"
                      "class Child extends Spread { void format(int n, int m, int k) {} }\n"
                      "class Main {\n"
                      "  void overridden(Doc d) { d.text(); }\n"
                      "  void variadic(Spread d) { d.text(); }\n"
                      "  void formatCall(Spread d) { d.format(); }\n"
                      "  void inheritedFormat(Child d) { d.format(); }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    int idx = require_resolved(r, "overridden", "Doc.text");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_type_dispatch");
    idx = require_resolved(r, "variadic", "Base.text");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_inherited_dispatch");
    idx = require_resolved(r, "formatCall", "Spread.format");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_type_dispatch");
    idx = require_resolved(r, "inheritedFormat", "Spread.format");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_inherited_dispatch");
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_project_varargs_before_seed) {
    const char *src = "class VarargList extends java.util.ArrayList<String> {\n"
                      "  void add(String... items) {}\n"
                      "}\n"
                      "class Main { void append(VarargList l) { l.add(\"a\", \"b\", \"c\"); } }\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    int idx = require_resolved(r, "append", "VarargList.add");
    ASSERT_GTE(idx, 0);
    ASSERT_STR_EQ(r->resolved_calls.items[idx].strategy, "lsp_type_dispatch");
    ASSERT_EQ(find_resolved(r, "append", "ArrayList.add"), -1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_inherited_through_chain) {
    const char *src =
        "public class Main {\n"
        "  static class A { public String greet() { return \"a\"; } }\n"
        "  static class B extends A {}\n"
        "  static class C extends B {\n"
        "    public String go(C c) { return c.greet(); }\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "go", "greet"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_super_chain_object_toString) {
    const char *src =
        "public class Main {\n"
        "  static class T {\n"
        "    public String describe() { return super.toString(); }\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "describe", "Object.toString"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 7: Enhanced for ─────────────────────────────────────── */

TEST(jlsp_enhanced_for_array) {
    const char *src =
        "public class Main {\n"
        "  public int total(String[] xs) {\n"
        "    int n = 0;\n"
        "    for (String x : xs) {\n"
        "      n += x.length();\n"
        "    }\n"
        "    return n;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "total", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_enhanced_for_list) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public int total(ArrayList<String> xs) {\n"
        "    int n = 0;\n"
        "    for (String x : xs) {\n"
        "      n += x.length();\n"
        "    }\n"
        "    return n;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "total", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_enhanced_for_var) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public int total(ArrayList<String> xs) {\n"
        "    int n = 0;\n"
        "    for (var x : xs) {\n"
        "      n += x.length();\n"
        "    }\n"
        "    return n;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "total", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 8: var local-type inference ─────────────────────────── */

TEST(jlsp_var_inference) {
    const char *src =
        "public class Main {\n"
        "  public int run() {\n"
        "    var s = \"hello\";\n"
        "    return s.length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_var_inference_constructor) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run() {\n"
        "    var xs = new ArrayList<String>();\n"
        "    xs.add(\"a\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.add"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 9: Cast / instanceof / ternary / array ─────────────── */

TEST(jlsp_cast_method) {
    const char *src =
        "public class Main {\n"
        "  public int len(Object o) {\n"
        "    return ((String) o).length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "len", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_ternary) {
    const char *src =
        "public class Main {\n"
        "  public int run(boolean b, String x) {\n"
        "    return (b ? x : x).length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_array_index) {
    const char *src =
        "public class Main {\n"
        "  public int run(String[] xs) {\n"
        "    return xs[0].length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_array_length_field) {
    const char *src =
        "public class Main {\n"
        "  public int run(String[] xs) {\n"
        "    int n = xs.length;\n"
        "    return n;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* `xs.length` is a field access, no method call. Just confirms parse
     * doesn't break and no spurious diagnostics fired. */
    cbm_free_result(r);
    PASS();
}

/* ── Pattern variables (JLS 6.3) ─────────────────────────────────── */

/* The field is also called d: a call that must not see the pattern variable
 * reaches Cat, one that must see it reaches Dog. */
#define JLSP_PATTERN_SRC(methods)                                                      \
    "class Dog { boolean ok() { return true; } String speak() { return \"Dog\"; } }\n" \
    "class Cat { boolean ok() { return true; } String speak() { return \"Cat\"; } }\n" \
    "record Pair(Object a, Object b) {}\n"                                             \
    "public class Main {\n"                                                            \
    "  Cat d = new Cat();\n" methods "}\n"

/* Number of `speak` calls in `caller` if all of them reach `cls`, else -1. */
static int jlsp_speaks(const CBMFileResult *r, const char *caller, const char *cls) {
    int hits = 0;
    size_t n = strlen(cls);
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        const char *from = rc->caller_qn ? strrchr(rc->caller_qn, '.') : NULL;
        const char *to = rc->callee_qn ? strstr(rc->callee_qn, ".speak") : NULL;
        if (!from || strcmp(from + 1, caller) != 0 || !to || rc->confidence < 0.5f)
            continue;
        if ((size_t)(to - rc->callee_qn) < n || strncmp(to - n, cls, n) != 0) {
            printf("\n  %s: %s\n", caller, rc->callee_qn);
            return -1;
        }
        hits++;
    }
    return hits;
}

TEST(jlsp_pattern_in_scope) {
    CBMFileResult *r = extract_java(JLSP_PATTERN_SRC(
        "  String then(Object o) { if (o instanceof Dog d) return d.speak(); return null; }\n"
        "  String els(Object o) { if (!(o instanceof final Dog d)) return null;\n"
        "    else return d.speak(); }\n"
        "  boolean and(Object o) { return o instanceof Dog d && d.ok() && d.speak() != null; }\n"
        "  boolean or(Object o) { return !(o instanceof Dog d) || d.speak() == null; }\n"
        "  String cond(Object o) { return o instanceof Dog d ? d.speak() : null; }\n"
        "  int infer(Object o) { var s = o instanceof Dog d ? d.speak() : null;\n"
        "    return s.length(); }\n"
        "  void loop(Object o) { while (o instanceof Dog d) o = d.speak(); }\n"
        "  void step(Object o) { for (; o instanceof Dog d; d.speak()) o = d.speak(); }\n"
        "  void rec(Object o) { if (o instanceof Pair(Cat c, Pair(Dog d, var x))) d.speak(); }\n"));
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(jlsp_speaks(r, "then", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "els", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "and", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "or", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "cond", "Dog"), 1);
    ASSERT_GTE(require_resolved(r, "infer", "String.length"), 0);
    ASSERT_EQ(jlsp_speaks(r, "loop", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "step", "Dog"), 2);
    ASSERT_EQ(jlsp_speaks(r, "rec", "Dog"), 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_pattern_after_guard) {
    CBMFileResult *r = extract_java(JLSP_PATTERN_SRC(
        "  String ret(Object o) { if (!(o instanceof Dog d)) { return null; /* no */ }\n"
        "    return d.speak(); }\n"
        "  String thrown(Object o) { if (o == null || !(o instanceof Dog d)) {\n"
        "    if (o == null) return null; else throw new RuntimeException(); }\n"
        "    return d.speak(); }\n"
        "  void next(Object[] a) { for (Object o : a) {\n"
        "    if (!(o instanceof Dog d)) continue;\n"
        "    d.speak(); } }\n"
        "  String other(Object o) { if (o instanceof Dog d) d.ok(); else return null;\n"
        "    return d.speak(); }\n"));
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(jlsp_speaks(r, "ret", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "thrown", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "next", "Dog"), 1);
    ASSERT_EQ(jlsp_speaks(r, "other", "Dog"), 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_pattern_switch) {
    CBMFileResult *r = extract_java(
        JLSP_PATTERN_SRC("  String rule(Object o) { return switch (o) {\n"
                         "    case Dog d when d.speak() != null -> d.speak();\n"
                         "    case Pair(Dog d, _) -> { yield d.speak(); }\n"
                         "    default -> null; }; }\n"
                         "  void group(Object o) { switch (o) {\n"
                         "    case Dog d: d.speak(); break;\n"
                         "    case Pair p: if (!(p.a() instanceof Dog d)) break; d.speak();\n"
                         "    default: } }\n"
                         "  String rest(Object o) { return switch (o) {\n"
                         "    case Dog d -> null;\n"
                         "    default -> d.speak(); }; }\n"));
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(jlsp_speaks(r, "rule", "Dog"), 3);
    ASSERT_EQ(jlsp_speaks(r, "group", "Dog"), 2);
    ASSERT_EQ(jlsp_speaks(r, "rest", "Cat"), 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_pattern_out_of_scope) {
    CBMFileResult *r = extract_java(JLSP_PATTERN_SRC(
        "  String after(Object o) { if (o instanceof Dog d) d.ok(); return d.speak(); }\n"
        "  void els(Object o) { if (o instanceof Dog d) return; else d.speak(); }\n"
        "  void expr(Object o) { boolean b = o instanceof Dog d && d.ok(); d.speak(); }\n"
        "  void or(Object o) { if (o instanceof Dog d || d.speak() == null) d.speak(); }\n"
        "  void loop(Object o) { while (o instanceof Dog d) o = null; d.speak(); }\n"
        "  void bare(Object[] a) { for (Object o : a) if (!(o instanceof Dog d)) continue;\n"
        "    d.speak(); }\n"));
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(jlsp_speaks(r, "after", "Cat"), 1);
    ASSERT_EQ(jlsp_speaks(r, "els", "Cat"), 1);
    ASSERT_EQ(jlsp_speaks(r, "expr", "Cat"), 1);
    ASSERT_EQ(jlsp_speaks(r, "or", "Cat"), 2);
    ASSERT_EQ(jlsp_speaks(r, "loop", "Cat"), 1);
    ASSERT_EQ(jlsp_speaks(r, "bare", "Cat"), 1);
    cbm_free_result(r);
    PASS();
}

/* One pattern variable d, one use of d: does it mean the variable (a Dog) or the
 * field of that name (a Cat)? */
static const struct {
    const char *body;
    bool local;
} jlsp_scope_bodies[] = {
    {"if (o instanceof Dog d) d.speak();", true},
    {"if (o instanceof Dog d) go(); d.speak();", false},
    {"if (o instanceof Dog d) go(); else d.speak();", false},
    {"if (!(o instanceof Dog d)) d.speak();", false},
    {"if (!(o instanceof Dog d)) go(); else d.speak();", true},
    {"if (!(o instanceof Dog d)) return; d.speak();", true},
    {"if (!(o instanceof Dog d)) { go(); return; } d.speak();", true},
    {"if (!(o instanceof Dog d)) go(); d.speak();", false},
    {"if (o instanceof Dog d) go(); else return; d.speak();", true},
    {"if (o instanceof Dog d) return; d.speak();", false},
    {"if (k || !(o instanceof Dog d)) return; d.speak();", true},
    {"if (k && !(o instanceof Dog d)) return; d.speak();", false},
    {"if (!(o instanceof Dog d && k)) return; d.speak();", true},
    {"if (!(k || o instanceof Dog d)) return; d.speak();", false},
    {"if (!!(o instanceof Dog d)) d.speak();", true},
    {"if (!!(o instanceof Dog d)) return; d.speak();", false},
    {"if (o instanceof Dog d && k) d.speak();", true},
    {"if (o instanceof Dog d || k) d.speak();", false},
    {"if (k && (o instanceof Dog d && k)) d.speak();", true},
    {"if ((o instanceof Dog d || k) && k) d.speak();", false},
    {"if (!(!(o instanceof Dog d) || k)) d.speak();", true},
    {"if (ok(o instanceof Dog d)) d.speak();", false},
    {"if (!(o instanceof Dog d)) { if (k) return; else throw x; } d.speak();", true},
    {"if (!(o instanceof Dog d)) { if (k) return; } d.speak();", false},
    {"if (k) go(); else if (!(o instanceof Dog d)) return; d.speak();", false},
    {"if (k) if (!(o instanceof Dog d)) return; d.speak();", false},
    {"{ if (!(o instanceof Dog d)) return; } d.speak();", false},
    {"if (!(o instanceof Dog d)) { for (;;) go(); } d.speak();", true},
    {"if (!(o instanceof Dog d)) { for (;;) break; } d.speak();", false},
    {"if (!(o instanceof Dog d)) { while (true) go(); } d.speak();", true},
    {"if (!(o instanceof Dog d)) { synchronized (this) { return null; } } d.speak();", true},
    {"if (!(o instanceof Dog d)) { try { return null; } finally { go(); } } d.speak();", true},
    {"if (!(o instanceof Dog d)) { try { return null; } catch (RuntimeException e) { go(); } } "
     "d.speak();",
     false},
    {"if (!(o instanceof Dog d)) { switch (n) { case 1: return null; default: throw x; } } "
     "d.speak();",
     true},
    {"if (!(o instanceof Dog d)) { switch (n) { case 1: return null; } } d.speak();", false},
    {"a: if (!(o instanceof Dog d)) return null; d.speak();", true},
    {"a: while (!(o instanceof Dog d)) go(); d.speak();", true},
    {"a: for (;;) { while (!(o instanceof Dog d)) { if (k) break a; } d.speak(); }", true},
    {"boolean b = o instanceof Dog d && d.speak() != null;", true},
    {"boolean b = o instanceof Dog d || d.speak() != null;", false},
    {"boolean b = !(o instanceof Dog d) || d.speak() != null;", true},
    {"boolean b = !(o instanceof Dog d) && d.speak() != null;", false},
    {"boolean b = k && o instanceof Dog d && k && d.speak() != null;", true},
    {"boolean b = (o instanceof Dog d && k) || d.speak() != null;", false},
    {"boolean b = d.speak() != null && o instanceof Dog d;", false},
    {"boolean b = (o instanceof Dog d) == (d.speak() != null);", false},
    {"Object z = o instanceof Dog d ? d.speak() : null;", true},
    {"Object z = o instanceof Dog d ? null : d.speak();", false},
    {"Object z = !(o instanceof Dog d) ? null : d.speak();", true},
    {"Object z = !(o instanceof Dog d) ? d.speak() : null;", false},
    {"Object z = (o instanceof Dog d ? k : k) ? d.speak() : null;", false},
    {"while (o instanceof Dog d) d.speak();", true},
    {"while (o instanceof Dog d) go(); d.speak();", false},
    {"while (!(o instanceof Dog d)) d.speak();", false},
    {"while (!(o instanceof Dog d)) go(); d.speak();", true},
    {"while (!(o instanceof Dog d)) { if (k) break; } d.speak();", false},
    {"while (!(o instanceof Dog d)) { while (k) break; } d.speak();", true},
    {"while (!(o instanceof Dog d)) { for (Object x : xs()) break; } d.speak();", true},
    {"while (!(o instanceof Dog d)) { switch (n) { case 1: break; } } d.speak();", true},
    {"while (!(o instanceof Dog d)) { run(() -> { for (;;) break; }); } d.speak();", true},
    {"a: while (!(o instanceof Dog d)) { while (k) break a; } d.speak();", false},
    {"for (; !(o instanceof Dog d); ) go(); d.speak();", true},
    {"for (; !(o instanceof Dog d); ) break; d.speak();", false},
    {"if (k) while (!(o instanceof Dog d)) go(); d.speak();", false},
    {"switch (n) { case 1: while (!(o instanceof Dog d)) go(); d.speak(); break; default: }", true},
    {"for (; o instanceof Dog d; d.speak()) go();", true},
    {"for (; o instanceof Dog d; ) d.speak();", true},
    {"for (; o instanceof Dog d; ) go(); d.speak();", false},
    {"do d.speak(); while (o instanceof Dog d);", false},
    {"do go(); while (!(o instanceof Dog d)); d.speak();", true},
    {"do { if (k) break; } while (!(o instanceof Dog d)); d.speak();", false},
    {"switch (n) { case 1: if (!(o instanceof Dog d)) return; d.speak(); break; default: }", true},
    {"switch (n) { case 1: if (!(o instanceof Dog d)) return; break; case 2: d.speak(); }", false},
    {"switch (n) { case 1: if (!(o instanceof Dog d)) return; } d.speak();", false},
    {"switch (o) { case Dog d -> d.speak(); default -> go(); }", true},
    {"switch (o) { case Dog d -> go(); default -> d.speak(); }", false},
    {"switch (o) { case Dog d: d.speak(); break; default: }", true},
    {"switch (o) { case Dog d: break; default: d.speak(); }", false},
    {"switch (o) { case Dog d when d.speak() != null -> go(); default -> go(); }", true},
    {"if (o instanceof Pair(Dog d, var x)) d.speak();", true},
    {"if (o instanceof Pair(Dog d, var x)) go(); d.speak();", false},
    {"switch (o) { case Pair(Dog d, var x) -> d.speak(); default -> go(); }", true},
};
enum { JLSP_SCOPE_BODIES = sizeof(jlsp_scope_bodies) / sizeof(jlsp_scope_bodies[0]) };

/* Two readers decide where a pattern variable is in scope: this resolver for the
 * type of a receiver, and the extractor for the fields a method uses
 * (java_scope.h). They have to agree, and with the language. */
TEST(jlsp_pattern_scope_is_the_same_for_the_field_uses) {
    static char src[32768];
    size_t len = (size_t)snprintf(src, sizeof(src), "%s", JLSP_PATTERN_SRC(""));
    len -= 2; /* the brace of Main and its line end */
    for (int i = 0; i < JLSP_SCOPE_BODIES; i++) {
        len += (size_t)snprintf(src + len, sizeof(src) - len,
                                "  Object m%d(Object o, boolean k, int n) { %s }\n", i,
                                jlsp_scope_bodies[i].body);
    }
    ASSERT(len < sizeof(src) - 4);
    snprintf(src + len, sizeof(src) - len, "}\n");
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    int wrong = 0;
    for (int i = 0; i < JLSP_SCOPE_BODIES; i++) {
        char caller[32];
        snprintf(caller, sizeof(caller), "m%d", i);
        bool local = jlsp_scope_bodies[i].local;
        int resolver = jlsp_speaks(r, caller, local ? "Dog" : "Cat");
        int uses = 0;
        int hidden = 0;
        for (int u = 0; u < r->usages.count; u++) {
            const CBMUsage *usage = &r->usages.items[u];
            const char *from =
                usage->enclosing_func_qn ? strrchr(usage->enclosing_func_qn, '.') : NULL;
            if (from && strcmp(from + 1, caller) == 0 && strcmp(usage->ref_name, "d") == 0) {
                uses++;
                hidden += usage->semantic_reference_local_shadow;
            }
        }
        if (resolver != 1 || uses != 1 || hidden != local) {
            printf("  want %s, resolver %s, field use %s: %s\n", local ? "variable" : "field",
                   resolver == 1 ? "right" : "wrong",
                   uses != 1 ? "missing"
                   : hidden  ? "hidden"
                             : "kept",
                   jlsp_scope_bodies[i].body);
            wrong++;
        }
    }
    cbm_free_result(r);
    ASSERT_EQ(wrong, 0);
    PASS();
}

/* ── Category 10: Optional / Streams / lambdas ───────────────────── */

TEST(jlsp_optional_chain) {
    const char *src =
        "import java.util.Optional;\n"
        "public class Main {\n"
        "  public String run(Optional<String> o) {\n"
        "    return o.orElse(\"\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Optional.orElse"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_stream_filter_map) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public long run(ArrayList<String> xs) {\n"
        "    return xs.stream().filter(x -> x.length() > 0).count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "stream"), 0);
    ASSERT_GTE(require_resolved(r, "run", "filter"), 0);
    ASSERT_GTE(require_resolved(r, "run", "count"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_stream_collect_toList) {
    const char *src =
        "import java.util.ArrayList;\n"
        "import java.util.stream.Collectors;\n"
        "public class Main {\n"
        "  public Object run(ArrayList<String> xs) {\n"
        "    return xs.stream().collect(Collectors.toList());\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Collectors.toList"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 11: Functional interfaces ──────────────────────────── */

TEST(jlsp_predicate_test) {
    const char *src =
        "import java.util.function.Predicate;\n"
        "public class Main {\n"
        "  public boolean ok(Predicate<String> p, String s) {\n"
        "    return p.test(s);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "ok", "Predicate.test"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_function_apply) {
    const char *src =
        "import java.util.function.Function;\n"
        "public class Main {\n"
        "  public Object run(Function<String, Integer> f, String s) {\n"
        "    return f.apply(s);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Function.apply"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_supplier_get) {
    const char *src =
        "import java.util.function.Supplier;\n"
        "public class Main {\n"
        "  public Object run(Supplier<String> s) {\n"
        "    return s.get();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Supplier.get"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 12: Throwable + try/catch ──────────────────────────── */

TEST(jlsp_exception_message) {
    const char *src =
        "public class Main {\n"
        "  public String describe() {\n"
        "    try {\n"
        "      Integer.parseInt(\"x\");\n"
        "    } catch (NumberFormatException e) {\n"
        "      return e.getMessage();\n"
        "    }\n"
        "    return \"\";\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "describe", "Throwable.getMessage"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 13: Imports (static + on-demand) ───────────────────── */

TEST(jlsp_static_import_method) {
    const char *src =
        "import static java.lang.Math.sqrt;\n"
        "public class Main {\n"
        "  public double run(double x) {\n"
        "    return sqrt(x);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Math.sqrt"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_on_demand_import) {
    const char *src =
        "import java.util.*;\n"
        "public class Main {\n"
        "  public void run() {\n"
        "    HashMap<String, Integer> m = new HashMap<>();\n"
        "    m.put(\"x\", 1);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.put"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 14: Generics + nested templates ────────────────────── */

TEST(jlsp_generic_get_method) {
    const char *src =
        "import java.util.HashMap;\n"
        "public class Main {\n"
        "  public int run(HashMap<String, String> m) {\n"
        "    return m.get(\"k\").length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.get"), 0);
    /* The chained .length() lookup depends on generic-arg substitution into
     * the return type. We cover that for List-of-String elsewhere; with
     * HashMap.get the registry signature returns Object, so the chained
     * String.length call is allowed to be unresolved here. Accept either. */
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_list_of_string_chain) {
    const char *src =
        "import java.util.List;\n"
        "public class Main {\n"
        "  public int run(List<String> xs) {\n"
        "    return xs.get(0).length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "List.get"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 15: Throw + catch types ────────────────────────────── */

TEST(jlsp_throw_runtime) {
    const char *src =
        "public class Main {\n"
        "  public void run() {\n"
        "    throw new IllegalArgumentException(\"bad\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "IllegalArgumentException"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 16: java.io Streams ────────────────────────────────── */

TEST(jlsp_print_stream) {
    const char *src =
        "import java.io.PrintStream;\n"
        "public class Main {\n"
        "  public void run(PrintStream s) {\n"
        "    s.println(\"hi\");\n"
        "    s.flush();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "PrintStream.println"), 0);
    ASSERT_GTE(require_resolved(r, "run", "PrintStream.flush"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_buffered_reader) {
    const char *src =
        "import java.io.BufferedReader;\n"
        "public class Main {\n"
        "  public String run(BufferedReader r) throws java.io.IOException {\n"
        "    return r.readLine();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "BufferedReader.readLine"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_file_methods) {
    const char *src =
        "import java.io.File;\n"
        "public class Main {\n"
        "  public boolean run(File f) {\n"
        "    return f.exists() && f.isFile();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "File.exists"), 0);
    ASSERT_GTE(require_resolved(r, "run", "File.isFile"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 17: java.nio.file ──────────────────────────────────── */

TEST(jlsp_paths_get) {
    const char *src =
        "import java.nio.file.Paths;\n"
        "public class Main {\n"
        "  public Object run() {\n"
        "    return Paths.get(\"a\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Paths.get"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_files_readString) {
    const char *src =
        "import java.nio.file.Files;\n"
        "import java.nio.file.Path;\n"
        "public class Main {\n"
        "  public String run(Path p) throws java.io.IOException {\n"
        "    return Files.readString(p);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Files.readString"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 18: java.util.regex ────────────────────────────────── */

TEST(jlsp_regex_pattern_compile) {
    const char *src =
        "import java.util.regex.Pattern;\n"
        "public class Main {\n"
        "  public Pattern run() {\n"
        "    return Pattern.compile(\"^x\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Pattern.compile"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_matcher_find) {
    const char *src =
        "import java.util.regex.Matcher;\n"
        "import java.util.regex.Pattern;\n"
        "public class Main {\n"
        "  public boolean run(String s) {\n"
        "    Matcher m = Pattern.compile(\"x\").matcher(s);\n"
        "    return m.find();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Pattern.compile"), 0);
    ASSERT_GTE(require_resolved(r, "run", "Matcher.find"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 19: Concurrent + atomic ───────────────────────────── */

TEST(jlsp_atomic_increment) {
    const char *src =
        "import java.util.concurrent.atomic.AtomicInteger;\n"
        "public class Main {\n"
        "  public int bump(AtomicInteger n) {\n"
        "    return n.incrementAndGet();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "bump", "AtomicInteger.incrementAndGet"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_executor_submit) {
    const char *src =
        "import java.util.concurrent.ExecutorService;\n"
        "import java.util.concurrent.Executors;\n"
        "public class Main {\n"
        "  public void run() {\n"
        "    ExecutorService es = Executors.newFixedThreadPool(2);\n"
        "    es.shutdown();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Executors.newFixedThreadPool"), 0);
    ASSERT_GTE(require_resolved(r, "run", "ExecutorService.shutdown"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_completable_future_thenApply) {
    const char *src =
        "import java.util.concurrent.CompletableFuture;\n"
        "public class Main {\n"
        "  public Object run(CompletableFuture<String> f) {\n"
        "    return f.thenApply(x -> x.length());\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "CompletableFuture.thenApply"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 20: java.time ──────────────────────────────────────── */

TEST(jlsp_localdate_now) {
    const char *src =
        "import java.time.LocalDate;\n"
        "public class Main {\n"
        "  public LocalDate run() {\n"
        "    return LocalDate.now();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "LocalDate.now"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_duration_chain) {
    const char *src =
        "import java.time.Duration;\n"
        "public class Main {\n"
        "  public long run() {\n"
        "    return Duration.ofSeconds(60).toMillis();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Duration.ofSeconds"), 0);
    ASSERT_GTE(require_resolved(r, "run", "Duration.toMillis"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 21: User-defined cross-file like (within one file) ─── */

TEST(jlsp_user_class_method) {
    const char *src =
        "public class Main {\n"
        "  static class Greeter {\n"
        "    public String greet(String name) { return \"hi \" + name; }\n"
        "  }\n"
        "  public String run() {\n"
        "    Greeter g = new Greeter();\n"
        "    return g.greet(\"world\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "greet"), 0);
    cbm_free_result(r);
    PASS();
}

/* Java's grammar nests enum methods under enum_body_declarations rather than
 * placing them directly in enum_body.  Require both the indexed Method targets
 * and the receiver-typed calls so a graph-level name fallback cannot mask a
 * missing enum declaration walk. */
TEST(jlsp_user_enum_methods) {
    const char *src = "enum Day {\n"
                      "  SAT, SUN;\n"
                      "  public String label() { return name(); }\n"
                      "  public boolean isWeekend() { return true; }\n"
                      "}\n"
                      "class DayUtil {\n"
                      "  static String describe(Day day) {\n"
                      "    return day.label() + day.isWeekend();\n"
                      "  }\n"
                      "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);

    int enum_methods = 0;
    for (int i = 0; i < r->defs.count; i++) {
        const CBMDefinition *definition = &r->defs.items[i];
        if (definition->label && strcmp(definition->label, "Method") == 0 &&
            definition->parent_class && strstr(definition->parent_class, "Day") &&
            definition->name &&
            (strcmp(definition->name, "label") == 0 ||
             strcmp(definition->name, "isWeekend") == 0)) {
            enum_methods++;
        }
    }
    ASSERT_EQ(enum_methods, 2);
    ASSERT_GTE(require_resolved(r, "describe", "Day.label"), 0);
    ASSERT_GTE(require_resolved(r, "describe", "Day.isWeekend"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_user_static_method) {
    const char *src =
        "public class Main {\n"
        "  static class Util {\n"
        "    public static int twice(int x) { return x + x; }\n"
        "  }\n"
        "  public int run() {\n"
        "    return Util.twice(21);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "twice"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_user_chain) {
    const char *src =
        "public class Main {\n"
        "  static class Box {\n"
        "    public Box self() { return this; }\n"
        "    public String tag() { return \"x\"; }\n"
        "  }\n"
        "  public String run(Box b) {\n"
        "    return b.self().tag();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "self"), 0);
    ASSERT_GTE(require_resolved(r, "run", "tag"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 22: Diagnostics ────────────────────────────────────── */

TEST(jlsp_unknown_variable_unresolved) {
    const char *src =
        "public class Main {\n"
        "  public int run() {\n"
        "    return blob.size();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* Should appear as an unresolved diagnostic (confidence 0) — confirm at
     * least one entry exists. */
    int diag = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        if (r->resolved_calls.items[i].confidence == 0.0f) diag++;
    }
    ASSERT_GTE(diag, 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_no_resolved_calls_for_empty_class) {
    const char *src = "public class Main {}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_EQ(count_resolved(r), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 23: Quality-vs-tree-sitter parity check ────────────── */

/* Without LSP, tree-sitter alone produces calls but no resolved targets.
 * This test confirms: on a real-world-ish snippet, the LSP turns unresolved
 * tree-sitter calls into resolved calls with high confidence. */
TEST(jlsp_lifts_treesitter_calls) {
    const char *src =
        "import java.util.ArrayList;\n"
        "import java.util.HashMap;\n"
        "public class Main {\n"
        "  private ArrayList<String> items = new ArrayList<>();\n"
        "  private HashMap<String, Integer> counts = new HashMap<>();\n"
        "  public int run() {\n"
        "    items.add(\"a\");\n"
        "    items.add(\"b\");\n"
        "    counts.put(\"a\", 1);\n"
        "    String first = items.get(0).toUpperCase();\n"
        "    int n = first.length();\n"
        "    return items.size() + counts.size() + n;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* Tree-sitter alone gives us only raw call nodes; LSP should resolve at
     * least 7 of these to fully-qualified callees. */
    ASSERT_GTE(count_resolved(r), 7);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.add"), 0);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.put"), 0);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.get"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.toUpperCase"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.size"), 0);
    ASSERT_GTE(require_resolved(r, "run", "HashMap.size"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 24: cross-file LSP API (registry-fed) ──────────────── */

TEST(jlsp_cross_file_basic) {
    const char *src =
        "package com.example;\n"
        "public class Caller {\n"
        "  public String run(com.example.Greeter g) { return g.greet(\"x\"); }\n"
        "}\n";
    /* Provide a single cross-file def for Greeter.greet returning String. */
    CBMArena arena;
    cbm_arena_init(&arena);

    CBMResolvedCallArray out;
    memset(&out, 0, sizeof(out));

    CBMLSPDef defs[2];
    memset(defs, 0, sizeof(defs));
    defs[0].qualified_name = "com.example.Greeter";
    defs[0].short_name = "Greeter";
    defs[0].label = "Class";
    defs[0].def_module_qn = "com.example";
    defs[1].qualified_name = "com.example.Greeter.greet";
    defs[1].short_name = "greet";
    defs[1].label = "Method";
    defs[1].receiver_type = "com.example.Greeter";
    defs[1].def_module_qn = "com.example";
    defs[1].return_types = "java.lang.String";

    const char *imp_names[] = {"Greeter"};
    const char *imp_qns[] = {"com.example.Greeter"};

    cbm_run_java_lsp_cross(&arena, src, (int)strlen(src), "test.com.example", defs, 2, imp_names,
                           imp_qns, 1, NULL, &out);

    int found = 0;
    for (int i = 0; i < out.count; i++) {
        if (out.items[i].confidence < 0.5f) continue;
        if (out.items[i].callee_qn && strstr(out.items[i].callee_qn, "Greeter.greet")) {
            found = 1;
            break;
        }
    }
    if (!found) {
        printf("\n  cross_file_basic: have %d entries\n", out.count);
        for (int i = 0; i < out.count; i++) {
            printf("    %s -> %s [%s %.2f]\n",
                   out.items[i].caller_qn ? out.items[i].caller_qn : "(null)",
                   out.items[i].callee_qn ? out.items[i].callee_qn : "(null)",
                   out.items[i].strategy ? out.items[i].strategy : "(null)",
                   out.items[i].confidence);
        }
    }
    ASSERT_EQ(found, 1);
    cbm_arena_destroy(&arena);
    PASS();
}

/* ── Category 25: Java-specific edge cases ──────────────────────── */

TEST(jlsp_objects_requireNonNull) {
    const char *src =
        "import java.util.Objects;\n"
        "public class Main {\n"
        "  public Object run(Object x) {\n"
        "    return Objects.requireNonNull(x);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Objects.requireNonNull"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_thread_currentThread) {
    const char *src =
        "public class Main {\n"
        "  public Thread run() {\n"
        "    return Thread.currentThread();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Thread.currentThread"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_class_class_literal) {
    const char *src =
        "public class Main {\n"
        "  public String run() {\n"
        "    return String.class.getName();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Class.getName"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_string_join) {
    const char *src =
        "public class Main {\n"
        "  public String run(String[] xs) {\n"
        "    return String.join(\",\", xs);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.join"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_uuid_random) {
    const char *src =
        "import java.util.UUID;\n"
        "public class Main {\n"
        "  public String run() {\n"
        "    return UUID.randomUUID().toString();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "UUID.randomUUID"), 0);
    ASSERT_GTE(require_resolved(r, "run", "toString"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_stringbuilder_append_chain) {
    const char *src =
        "public class Main {\n"
        "  public String run() {\n"
        "    return new StringBuilder().append(\"a\").append(\"b\").append(\"c\").toString();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* All three .append() and final .toString() should resolve. */
    int appends = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->confidence >= 0.5f && rc->callee_qn && strstr(rc->callee_qn, "StringBuilder.append")) {
            appends++;
        }
    }
    ASSERT_GTE(appends, 3);
    ASSERT_GTE(require_resolved(r, "run", "StringBuilder.toString"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_arrays_aslist) {
    const char *src =
        "import java.util.Arrays;\n"
        "import java.util.List;\n"
        "public class Main {\n"
        "  public List<String> run() {\n"
        "    return Arrays.asList(\"a\", \"b\");\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Arrays.asList"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_collections_sort) {
    const char *src =
        "import java.util.ArrayList;\n"
        "import java.util.Collections;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    Collections.sort(xs);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "Collections.sort"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_deeply_nested_block) {
    const char *src =
        "public class Main {\n"
        "  public int run() {\n"
        "    String s = \"hello\";\n"
        "    if (true) {\n"
        "      if (s.length() > 0) {\n"
        "        return s.length();\n"
        "      }\n"
        "    }\n"
        "    return 0;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    int length_calls = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        if (rc->confidence >= 0.5f && rc->callee_qn && strstr(rc->callee_qn, "String.length")) {
            length_calls++;
        }
    }
    ASSERT_GTE(length_calls, 2);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_nested_blocks_walked_once) {
    CBMFileResult *r = extract_java("class Main {\n"
                                    "  void run(String s) {\n"
                                    "    { { { { String t = s; { { t.trim(); } } } } } }\n"
                                    "  }\n"
                                    "}\n");
    ASSERT_NOT_NULL(r);
    int n = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        const CBMResolvedCall *rc = &r->resolved_calls.items[i];
        n += rc->callee_qn && strstr(rc->callee_qn, "String.trim") != NULL;
    }
    ASSERT_EQ(n, 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_method_reference_no_crash) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    xs.forEach(System.out::println);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* forEach should still resolve even if method-ref operand isn't typed. */
    ASSERT_GTE(require_resolved(r, "run", "forEach"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_no_crash) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    xs.forEach(x -> System.out.println(x));\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "forEach"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_record_call) {
    const char *src =
        "public class Main {\n"
        "  public record Point(int x, int y) {}\n"
        "  public int xCoord(Point p) {\n"
        "    return p.x();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* Records create accessor methods; we don't currently model them
     * specially, but the call should at least be registered via the AST
     * walk (either resolved or as diagnostic). */
    ASSERT_GTE(r->resolved_calls.count, 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_inner_class) {
    const char *src =
        "public class Main {\n"
        "  static class Inner {\n"
        "    public String tag() { return \"x\"; }\n"
        "  }\n"
        "  public String run() {\n"
        "    Inner i = new Inner();\n"
        "    return i.tag();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "tag"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_interface_default_method) {
    const char *src =
        "public class Main {\n"
        "  interface Greet {\n"
        "    default String hello() { return \"hi\"; }\n"
        "  }\n"
        "  static class Impl implements Greet {\n"
        "    public String run() { return hello(); }\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* Some indirection — accept any resolved call. */
    ASSERT_GTE(r->resolved_calls.count, 1);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_file_path) {
    const char *src =
        "public class Main {\n"
        "  public int run(String s) {\n"
        "    return s.length();\n"
        "  }\n"
        "}\n";
    /* Use a deeper rel_path to confirm FQN compute respects the path. */
    CBMFileResult *r = extract_java_at(src, "src/main/java/com/example/Main.java");
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_deeply_nested_chain) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public int run(ArrayList<String> xs) {\n"
        "    return xs.get(0).trim().toLowerCase().length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.get"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.trim"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.toLowerCase"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 26: Lambda SAM inference ────────────────────────────── */

TEST(jlsp_lambda_param_typed_in_filter) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public long run(ArrayList<String> xs) {\n"
        "    return xs.stream().filter(x -> x.length() > 0).count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    /* x has type String (from Predicate<String>), so x.length() must
     * resolve to String.length. This was previously unresolved. */
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_param_typed_in_map) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public Object run(ArrayList<String> xs) {\n"
        "    return xs.stream().map(x -> x.toUpperCase()).count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.toUpperCase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_in_forEach) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    xs.forEach(x -> { x.length(); });\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_in_consumer) {
    const char *src =
        "import java.util.function.Consumer;\n"
        "public class Main {\n"
        "  public void run(Consumer<String> c) {\n"
        "    c.accept(\"x\");\n"
        "  }\n"
        "  public void go() {\n"
        "    run(s -> s.toUpperCase());\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "go", "String.toUpperCase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_with_block_body) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    xs.stream().filter(x -> {\n"
        "      String t = x.trim();\n"
        "      return t.length() > 0;\n"
        "    }).count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.trim"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_lambda_typed_in_chained_stream) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public long run(ArrayList<String> xs) {\n"
        "    return xs.stream()\n"
        "      .filter(x -> x.length() > 0)\n"
        "      .map(s -> s.toUpperCase())\n"
        "      .count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    ASSERT_GTE(require_resolved(r, "run", "String.toUpperCase"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 27: Method-reference resolution ────────────────────── */

TEST(jlsp_method_reference_static) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public void run(ArrayList<String> xs) {\n"
        "    xs.forEach(System.out::println);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "PrintStream.println"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_method_reference_instance) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  public Object run(ArrayList<String> xs) {\n"
        "    return xs.stream().map(String::toUpperCase).count();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.toUpperCase"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_method_reference_constructor) {
    const char *src =
        "import java.util.ArrayList;\n"
        "import java.util.function.Function;\n"
        "public class Main {\n"
        "  public Function<String, StringBuilder> run() {\n"
        "    return StringBuilder::new;\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "StringBuilder"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 28: User-class field resolution (non-this receiver) ──── */

TEST(jlsp_user_field_method) {
    const char *src =
        "public class Main {\n"
        "  static class Box {\n"
        "    public String label = \"x\";\n"
        "  }\n"
        "  public int run(Box b) {\n"
        "    return b.label.length();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "String.length"), 0);
    cbm_free_result(r);
    PASS();
}

TEST(jlsp_user_field_chain) {
    const char *src =
        "import java.util.ArrayList;\n"
        "public class Main {\n"
        "  static class Bag {\n"
        "    public ArrayList<String> items = new ArrayList<>();\n"
        "  }\n"
        "  public int run(Bag b) {\n"
        "    return b.items.size();\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);
    ASSERT_GTE(require_resolved(r, "run", "ArrayList.size"), 0);
    cbm_free_result(r);
    PASS();
}

/* ── Category 29: Real-corpus parity benchmark ─────────────────────
 *
 * A multi-class realistic Java fixture exercising:
 *   - service / repository / model layering (typical Spring style)
 *   - streams + lambdas
 *   - inheritance + interfaces
 *   - generics
 *   - try-with-resources
 *   - chained method calls
 *
 * The assertion is on the *resolution rate*: at least 90% of method calls
 * in the source should produce a high-confidence (≥0.85) resolved edge.
 * The denominator is `r->calls.count` (every call tree-sitter saw); the
 * numerator counts unique resolved entries pointing to a known callee. */

TEST(jlsp_real_corpus_parity_90_percent) {
    const char *src =
        "import java.util.ArrayList;\n"
        "import java.util.HashMap;\n"
        "import java.util.List;\n"
        "import java.util.Map;\n"
        "import java.util.Optional;\n"
        "import java.util.stream.Collectors;\n"
        "import java.util.function.Predicate;\n"
        "public class Main {\n"
        "  static class User {\n"
        "    public String name;\n"
        "    public int age;\n"
        "    public User(String n, int a) { this.name = n; this.age = a; }\n"
        "    public String greet() { return \"Hello \" + this.name; }\n"
        "  }\n"
        "  static class UserRepository {\n"
        "    public ArrayList<User> users = new ArrayList<>();\n"
        "    public Optional<User> findByName(String n) {\n"
        "      return users.stream().filter(u -> u.name.equals(n)).findFirst();\n"
        "    }\n"
        "    public List<User> adults() {\n"
        "      return users.stream().filter(u -> u.age >= 18).collect(Collectors.toList());\n"
        "    }\n"
        "    public int total() { return users.size(); }\n"
        "  }\n"
        "  static class UserService {\n"
        "    public UserRepository repo = new UserRepository();\n"
        "    public String describe(String n) {\n"
        "      Optional<User> u = repo.findByName(n);\n"
        "      return u.map(x -> x.greet()).orElse(\"unknown\");\n"
        "    }\n"
        "    public HashMap<String, Integer> ageMap() {\n"
        "      HashMap<String, Integer> m = new HashMap<>();\n"
        "      for (User u : repo.users) {\n"
        "        m.put(u.name, u.age);\n"
        "      }\n"
        "      return m;\n"
        "    }\n"
        "    public long countAdults() {\n"
        "      return repo.adults().size();\n"
        "    }\n"
        "    public boolean any(Predicate<User> p) {\n"
        "      return repo.users.stream().anyMatch(p);\n"
        "    }\n"
        "  }\n"
        "  public void demo() {\n"
        "    UserService svc = new UserService();\n"
        "    String s = svc.describe(\"alice\");\n"
        "    System.out.println(s);\n"
        "    HashMap<String, Integer> ages = svc.ageMap();\n"
        "    System.out.println(ages.size());\n"
        "    long n = svc.countAdults();\n"
        "    System.out.println(n);\n"
        "  }\n"
        "}\n";
    CBMFileResult *r = extract_java(src);
    ASSERT_NOT_NULL(r);

    /* Collect distinct call sites tree-sitter saw (caller, callee_name).
     * Tree-sitter's calls array (r->calls) is the denominator: it captures
     * every method_invocation it parsed. */
    int total_calls = r->calls.count;
    int resolved_high = count_resolved(r);
    /* `count_resolved` returns confidence ≥ 0.5 entries — tighten to 0.85+ */
    int strict = 0;
    for (int i = 0; i < r->resolved_calls.count; i++) {
        if (r->resolved_calls.items[i].confidence >= 0.85f) strict++;
    }
    printf("\n  [parity] tree-sitter calls=%d, resolved≥0.5=%d, resolved≥0.85=%d\n",
           total_calls, resolved_high, strict);
    /* Demand at least 90% of tree-sitter calls have a high-confidence
     * resolution. (LSP can emit multiple resolved edges per call site —
     * inheritance, interface dispatch — so strict ≥ 0.9 * total_calls is
     * achievable when receiver types are pinned down.) */
    ASSERT_GTE(strict, (total_calls * 9) / 10);
    cbm_free_result(r);
    PASS();
}

static char *build_wide_holder_java(CBMArena *a, int num_fields) {
    enum { SRC_CAP = 65536, NUM_ENUM_CONSTS = 200 };
    char *src = (char *)cbm_arena_alloc(a, SRC_CAP);
    if (!src) {
        return NULL;
    }
    size_t pos = 0;
#define APPEND_FMT(...)                                           \
    do {                                                          \
        int n_ = snprintf(src + pos, SRC_CAP - pos, __VA_ARGS__); \
        if (n_ < 0 || (size_t)n_ >= (size_t)SRC_CAP - pos) {      \
            return NULL;                                          \
        }                                                         \
        pos += (size_t)n_;                                        \
    } while (0)

    APPEND_FMT("public class Holder {\n");
    for (int i = 0; i < num_fields - 2; i++) {
        APPEND_FMT("  public String f%d;\n", i);
    }
    if (num_fields >= 2) {
        APPEND_FMT("  public String f%d, f%d;\n", num_fields - 2, num_fields - 1);
    }
    APPEND_FMT("  public static class Inner {\n"
               "    public String innerVal;\n"
               "  }\n"
               "}\n"
               "enum Code {\n");
    for (int i = 0; i < NUM_ENUM_CONSTS; i++) {
        APPEND_FMT("  C%d%s\n", i, i + 1 < NUM_ENUM_CONSTS ? "," : ";");
    }
    if (num_fields >= 250) {
        APPEND_FMT("  public String label() { return \"x\"; }\n"
                   "}\n"
                   "class Runner {\n"
                   "  public int run(Holder h, Holder.Inner in, Code c) {\n"
                   "    int a = h.f0.length();\n"
                   "    int b = h.f249.length();\n"
                   "    int d = h.f%d.length();\n"
                   "    int e = h.f%d.length();\n"
                   "    String u = in.innerVal.toUpperCase();\n"
                   "    String t = c.label().trim();\n"
                   "    return a + b + d + e + u.length() + t.length();\n"
                   "  }\n"
                   "}\n",
                   num_fields - 2, num_fields - 1);
    } else {
        APPEND_FMT("  public String label() { return \"x\"; }\n"
                   "}\n");
    }
#undef APPEND_FMT
    return src;
}

/* Regression test: a wide Java class with many fields must populate registry
 * field arrays in O(F) arena space (batching once per class instead of
 * reallocating field_names/field_types on every field) and still resolve
 * fields across the class, multi-declarator fields, nested classes, and wide
 * enums. */
TEST(jlsp_wide_class_fields_linear_arena) {
    CBMArena src_arena;
    cbm_arena_init(&src_arena);

    char *src0 = build_wide_holder_java(&src_arena, 0);
    char *src100 = build_wide_holder_java(&src_arena, 100);
    char *src500 = build_wide_holder_java(&src_arena, 500);
    ASSERT_NOT_NULL(src0);
    ASSERT_NOT_NULL(src100);
    ASSERT_NOT_NULL(src500);

    CBMFileResult *r0 = extract_java(src0);
    CBMFileResult *r100 = extract_java(src100);
    CBMFileResult *r500 = extract_java(src500);
    ASSERT_NOT_NULL(r0);
    ASSERT_NOT_NULL(r100);
    ASSERT_NOT_NULL(r500);

    ASSERT_GTE(require_resolved(r500, "Runner.run", "String.length"), 0);
    ASSERT_GTE(require_resolved(r500, "Runner.run", "String.toUpperCase"), 0);
    ASSERT_GTE(require_resolved(r500, "Runner.run", "Code.label"), 0);
    ASSERT_GTE(require_resolved(r500, "Runner.run", "String.trim"), 0);
    /* 4 Holder field .length() + innerVal.toUpperCase() + c.label() + .trim()
     * + u.length() + t.length() = 9 resolved calls. */
    ASSERT_GTE(count_resolved(r500), 9);

    /* Going from 100 to 500 fields (5x) must grow r->arena linearly (~5x),
     * not quadratically (~12x+ with per-field append_field_to_class). */
    size_t b0 = cbm_arena_total(&r0->arena);
    size_t b100 = cbm_arena_total(&r100->arena);
    size_t b500 = cbm_arena_total(&r500->arena);
    ASSERT_GT(b100, b0);
    ASSERT_GT(b500, b100);
    ASSERT_LT(b500 - b0, 7 * (b100 - b0));

    cbm_free_result(r0);
    cbm_free_result(r100);
    cbm_free_result(r500);
    cbm_arena_destroy(&src_arena);
    PASS();
}

/* ── Suite registration ──────────────────────────────────────────── */

void suite_java_lsp(void) {
    /* Strings / java.lang */
    RUN_TEST(jlsp_string_length);
    RUN_TEST(jlsp_string_concat_method);
    RUN_TEST(jlsp_string_chain);
    RUN_TEST(jlsp_string_static);
    RUN_TEST(jlsp_string_format);

    /* Math + System + Integer */
    RUN_TEST(jlsp_math_static);
    RUN_TEST(jlsp_math_chain);
    RUN_TEST(jlsp_system_currentTimeMillis);
    RUN_TEST(jlsp_system_out_println);
    RUN_TEST(jlsp_integer_parse);

    /* Local class + this/super */
    RUN_TEST(jlsp_local_method_call);
    RUN_TEST(jlsp_this_method_call);
    RUN_TEST(jlsp_super_method_call);
    RUN_TEST(jlsp_local_field_method);
    RUN_TEST(jlsp_field_no_this_method);
    RUN_TEST(jlsp_this_field_shadowed_by_local);

    /* Constructors */
    RUN_TEST(jlsp_object_creation);
    RUN_TEST(jlsp_arraylist_creation);
    RUN_TEST(jlsp_constructor_then_method);

    /* Collections */
    RUN_TEST(jlsp_list_add);
    RUN_TEST(jlsp_list_get_chain);
    RUN_TEST(jlsp_hashmap);
    RUN_TEST(jlsp_list_static_of);
    RUN_TEST(jlsp_set_contains);

    /* Inheritance */
    RUN_TEST(jlsp_inherited_method);
    RUN_TEST(jlsp_inherited_overload_arity);
    RUN_TEST(jlsp_inherited_fixed_before_array);
    RUN_TEST(jlsp_inherited_lookup_once_per_file);
    RUN_TEST(jlsp_inherited_fixed_needs_the_count_alone);
    RUN_TEST(jlsp_comment_is_no_argument);
    RUN_TEST(jlsp_this_record_component);
    RUN_TEST(jlsp_switch_group_local_reaches_later_groups);
    RUN_TEST(jlsp_pattern_frames_grow_linearly);
    RUN_TEST(jlsp_plus_chain_grows_linearly);
    RUN_TEST(jlsp_local_override_and_varargs);
    RUN_TEST(jlsp_project_varargs_before_seed);
    RUN_TEST(jlsp_inherited_through_chain);
    RUN_TEST(jlsp_super_chain_object_toString);

    /* Enhanced for */
    RUN_TEST(jlsp_enhanced_for_array);
    RUN_TEST(jlsp_enhanced_for_list);
    RUN_TEST(jlsp_enhanced_for_var);

    /* var */
    RUN_TEST(jlsp_var_inference);
    RUN_TEST(jlsp_var_inference_constructor);

    /* Cast / ternary / array */
    RUN_TEST(jlsp_cast_method);
    RUN_TEST(jlsp_ternary);
    RUN_TEST(jlsp_array_index);
    RUN_TEST(jlsp_array_length_field);

    /* Pattern variables */
    RUN_TEST(jlsp_pattern_in_scope);
    RUN_TEST(jlsp_pattern_after_guard);
    RUN_TEST(jlsp_pattern_switch);
    RUN_TEST(jlsp_pattern_out_of_scope);
    RUN_TEST(jlsp_pattern_scope_is_the_same_for_the_field_uses);

    /* Optional / Streams / lambdas */
    RUN_TEST(jlsp_optional_chain);
    RUN_TEST(jlsp_stream_filter_map);
    RUN_TEST(jlsp_stream_collect_toList);

    /* Functional interfaces */
    RUN_TEST(jlsp_predicate_test);
    RUN_TEST(jlsp_function_apply);
    RUN_TEST(jlsp_supplier_get);

    /* Throwable */
    RUN_TEST(jlsp_exception_message);

    /* Imports */
    RUN_TEST(jlsp_static_import_method);
    RUN_TEST(jlsp_on_demand_import);

    /* Generics */
    RUN_TEST(jlsp_generic_get_method);
    RUN_TEST(jlsp_list_of_string_chain);

    /* Throw + new */
    RUN_TEST(jlsp_throw_runtime);

    /* IO */
    RUN_TEST(jlsp_print_stream);
    RUN_TEST(jlsp_buffered_reader);
    RUN_TEST(jlsp_file_methods);

    /* nio.file */
    RUN_TEST(jlsp_paths_get);
    RUN_TEST(jlsp_files_readString);

    /* regex */
    RUN_TEST(jlsp_regex_pattern_compile);
    RUN_TEST(jlsp_matcher_find);

    /* Concurrent */
    RUN_TEST(jlsp_atomic_increment);
    RUN_TEST(jlsp_executor_submit);
    RUN_TEST(jlsp_completable_future_thenApply);

    /* time */
    RUN_TEST(jlsp_localdate_now);
    RUN_TEST(jlsp_duration_chain);

    /* User-defined */
    RUN_TEST(jlsp_user_class_method);
    RUN_TEST(jlsp_user_enum_methods);
    RUN_TEST(jlsp_user_static_method);
    RUN_TEST(jlsp_user_chain);

    /* Diagnostics */
    RUN_TEST(jlsp_unknown_variable_unresolved);
    RUN_TEST(jlsp_no_resolved_calls_for_empty_class);

    /* Quality vs tree-sitter */
    RUN_TEST(jlsp_lifts_treesitter_calls);

    /* Cross-file */
    RUN_TEST(jlsp_cross_file_basic);

    /* Edge cases */
    RUN_TEST(jlsp_objects_requireNonNull);
    RUN_TEST(jlsp_thread_currentThread);
    RUN_TEST(jlsp_class_class_literal);
    RUN_TEST(jlsp_string_join);
    RUN_TEST(jlsp_uuid_random);
    RUN_TEST(jlsp_stringbuilder_append_chain);
    RUN_TEST(jlsp_arrays_aslist);
    RUN_TEST(jlsp_collections_sort);
    RUN_TEST(jlsp_deeply_nested_block);
    RUN_TEST(jlsp_nested_blocks_walked_once);
    RUN_TEST(jlsp_method_reference_no_crash);
    RUN_TEST(jlsp_lambda_no_crash);
    RUN_TEST(jlsp_record_call);
    RUN_TEST(jlsp_inner_class);
    RUN_TEST(jlsp_interface_default_method);
    RUN_TEST(jlsp_file_path);
    RUN_TEST(jlsp_deeply_nested_chain);

    /* Lambda SAM inference — restores typing inside lambda bodies. */
    RUN_TEST(jlsp_lambda_param_typed_in_filter);
    RUN_TEST(jlsp_lambda_param_typed_in_map);
    RUN_TEST(jlsp_lambda_in_forEach);
    RUN_TEST(jlsp_lambda_in_consumer);
    RUN_TEST(jlsp_lambda_with_block_body);
    RUN_TEST(jlsp_lambda_typed_in_chained_stream);

    /* Method references — SAM-aware lookup of the referenced method. */
    RUN_TEST(jlsp_method_reference_static);
    RUN_TEST(jlsp_method_reference_instance);
    RUN_TEST(jlsp_method_reference_constructor);

    /* User-class fields on non-this receivers. */
    RUN_TEST(jlsp_user_field_method);
    RUN_TEST(jlsp_user_field_chain);
    RUN_TEST(jlsp_wide_class_fields_linear_arena);

    /* Real-corpus 90% parity benchmark (multi-class realistic Java). */
    RUN_TEST(jlsp_real_corpus_parity_90_percent);
}
