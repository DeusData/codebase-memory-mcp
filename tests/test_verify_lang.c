/* Each profile lowers a complete, isolated scalar function. Negative cases
 * exercise the boundary where a seemingly similar program changes semantics. */
#include "test_framework.h"
#include <verify/vir.h>
#include <verify/loop.h>

typedef struct {
    const char *language;
    const char *source;
} lang_case;

static bool lower_fixture(lang_case c, hv_program *out, char reason[128]) {
    return hv_lower(c.language, c.source, strlen(c.source), "limit_depth", out, reason, 128);
}

TEST(verify_lang_same_ir) {
    const lang_case cases[] = {
        {"c", "static int limit_depth(int d, int cap) {\n if (d > cap) return cap;\n return d;\n}"},
        {"python", "def limit_depth(d: int, cap: int) -> int:\n if d > cap: return cap\n return d"},
        {"rust",
         "pub fn limit_depth(d: i32, cap: i32) -> i32 {\n if d > cap { return cap; }\n d\n}"},
        {"typescript", "export function limit_depth(d: number, cap: number): number {\n"
                       " if (d > cap) return cap;\n return d;\n}"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        char reason[128];
        ASSERT(lower_fixture(cases[i], &p, reason));
        ASSERT_EQ(p.params, 2);
        ASSERT_STR_EQ(p.names[0], "d");
        ASSERT_STR_EQ(p.names[1], "cap");
        ASSERT_EQ(p.entry, 0);
        ASSERT_EQ(p.count, 3);
        ASSERT_EQ(p.blocks[0].line, 2);
        ASSERT(!p.blocks[0].is_return);
        ASSERT_EQ(p.blocks[0].test.left.var, 0);
        ASSERT_EQ(p.blocks[0].test.op, HV_GT);
        ASSERT_EQ(p.blocks[0].test.right.var, 1);
        ASSERT_EQ(p.blocks[0].yes, 1);
        ASSERT_EQ(p.blocks[0].no, 2);
        ASSERT(p.blocks[1].is_return);
        ASSERT_EQ(p.blocks[1].result.var, 1);
        ASSERT_EQ(p.blocks[1].line, 2);
        ASSERT(p.blocks[2].is_return);
        ASSERT_EQ(p.blocks[2].result.var, 0);
        ASSERT_EQ(p.blocks[2].line, 3);
    }
    PASS();
}

TEST(verify_go_line_location) {
    hv_program p;
    char reason[128];
    ASSERT(!lower_fixture((lang_case){"go", "func limit_depth(d int32) int32 {\nreturn\nd\n}"}, &p,
                          reason));
    ASSERT(strstr(reason, "line 2, column 7:"));
    ASSERT(lower_fixture(
        (lang_case){"go", "func limit_depth(d int32) int32 {if d < -1{return 0};return d}"}, &p,
        reason));
    ASSERT_EQ(p.blocks[0].test.right.value, -1);
    PASS();
}

TEST(verify_lang_go_i32) {
    const lang_case valid[] = {
        {"go", "func limit_depth(d, cap int32) int32 {if d>cap{return cap};return d}"},
        {"go",
         "func limit_depth(d int32, cap int32) int32 {\n if d > cap { return cap }\n return d\n}"},
        {"go", "func limit_depth(d int32, cap int32) int32 {if d>cap{return cap};return d}"},
        {"go", "func limit_depth(d int32, cap int32) int32 {if d>cap{return cap} else {return d}}"},
    };
    hv_program p;
    char reason[128];
    for (size_t i = 0; i < sizeof(valid) / sizeof(*valid); i++) {
        ASSERT(lower_fixture(valid[i], &p, reason));
        ASSERT_EQ(p.params, 2);
        ASSERT_EQ(p.count, 3);
        ASSERT_EQ(p.blocks[0].test.op, HV_GT);
        ASSERT_EQ(p.blocks[1].result.var, 1);
        ASSERT_EQ(p.blocks[2].result.var, 0);
    }
    const char *invalid[] = {
        "func limit_depth(d int32) int32 {return d+1}",
        "func limit_depth(d, cap) int32 {return d}",
        "func limit_depth(d, cap uint32) int32 {return d}",
        "func limit_depth(d, cap int32, n) int32 {return d}",
        "func limit_depth(d, d int32) int32 {return d}",
        "func limit_depth(d, int32) int32 {return d}",
        "func limit_depth(d, cap\nint32) int32 {return d}",
        "func limit_depth(d uint32) int32 {return d}",
        "func limit_depth(d int32) int32 {return\nd}",
        "func limit_depth(d int32) int32 {if d<0{return 0}\nelse{return d}}",
        "func limit_depth(d int32) int32 {if d<0{return 0}return d}",
        "func limit_depth(d int32) int32 {if d<-1{return 0};return d}",
        "func limit_depth(d int32) int32 {if d>0 return 1;return 0}",
        "func limit_depth(d int32) int32 {defer g();return d}",
        "func limit_depth(d int32) int32 {go g();return d}",
        "func limit_depth(d int32) int32 {panic(d)}",
        "func limit_depth(d interface{}) int32 {return 1}",
        "func limit_depth(d *int32) int32 {if d==nil{return 0};return *d}",
        "func limit_depth(range int32) int32 {return range}",
        "func limit_depth(d int32) int32\n{return d}",
    };
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); ++i)
        ASSERT(!lower_fixture((lang_case){"go", invalid[i]}, &p, reason));
    PASS();
}

TEST(verify_python_conditional) {
    hv_program p;
    char reason[128];
    const char *src = "def limit_depth(d, cap):\n"
                      "    return 0 if d < 0 else cap if d > cap else d";
    ASSERT(lower_fixture((lang_case){"python", src}, &p, reason));
    ASSERT_EQ(p.count, 5);
    ASSERT_EQ(p.blocks[0].test.op, HV_LT);
    ASSERT_EQ(p.blocks[0].yes, 1);
    ASSERT_EQ(p.blocks[0].no, 2);
    ASSERT_EQ(p.blocks[1].result.var, HV_CONST);
    ASSERT_EQ(p.blocks[1].result.value, 0);
    ASSERT_EQ(p.blocks[2].test.op, HV_GT);
    ASSERT_EQ(p.blocks[2].yes, 3);
    ASSERT_EQ(p.blocks[2].no, 4);
    ASSERT_EQ(p.blocks[3].result.var, 1);
    ASSERT_EQ(p.blocks[4].result.var, 0);
    const char *bad[] = {
        "def limit_depth(d): return d if d > 0",
        "def limit_depth(d): return d if d else 0",
        "def limit_depth(d): return 1 if 0 < d < 5 else 0",
        "def limit_depth(d): return 0 if d < 1 else f(d)",
        "def limit_depth(d): return d if d == 0 else\n 1",
        "def limit_depth(d): return 0 if d < 0 else d if d > 1",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(!lower_fixture((lang_case){"python", bad[i]}, &p, reason));
    PASS();
}

TEST(verify_lang_nested_branches) {
    const lang_case cases[] = {
        {"c", "int limit_depth(int d) { if (d < 0) { return -2147483648; }"
              " else if (d == 0) return 0; else return 2147483647; }"},
        {"python",
         "def limit_depth(d):\r\n    if d < 0:\r\n        return -2147483648\r\n"
         "    elif d == 0:\r\n        return 0\r\n    else:\r\n        return 2147483647"},
        {"rust", "fn limit_depth(d: i32) -> i32 { if d < 0 { -2147483648 }"
                 " else if d == 0 { 0 } else { 2147483647 } }"},
        {"typescript", "function limit_depth(d: number) { if (d < 0) return -2147483648;"
                       " else if (d === 0) return 0; else return 2147483647; }"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        char reason[128];
        ASSERT(lower_fixture(cases[i], &p, reason));
        ASSERT_EQ(p.count, 5);
        ASSERT_EQ(p.blocks[0].test.op, HV_LT);
        ASSERT_EQ(p.blocks[0].yes, 1);
        ASSERT_EQ(p.blocks[0].no, 2);
        ASSERT_EQ(p.blocks[1].result.var, HV_CONST);
        ASSERT_EQ(p.blocks[1].result.value, INT32_MIN);
        ASSERT_EQ(p.blocks[2].test.op, HV_EQ);
        ASSERT_EQ(p.blocks[2].yes, 3);
        ASSERT_EQ(p.blocks[2].no, 4);
        ASSERT_EQ(p.blocks[3].result.value, 0);
        ASSERT_EQ(p.blocks[4].result.value, INT32_MAX);
    }
    PASS();
}

TEST(verify_lang_strict_and_implicit_boundaries) {
    const lang_case cases[] = {
        {"typescript", "function limit_depth(d: number) { if (d !== 0) return d\n return 0 }"},
        {"c", "int limit_depth(int d) { if (d != 0) return (d); return 0; }"},
        {"rust", "fn limit_depth(d: i32) -> i32 { if d != 0 { d } else { 0 } }"},
        {"python", "def limit_depth(d):\n if d != 0: return d\n return 0"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        char reason[128];
        ASSERT(lower_fixture(cases[i], &p, reason));
        ASSERT_EQ(p.count, 3);
        ASSERT_EQ(p.blocks[0].test.op, HV_NE);
        ASSERT_EQ(p.blocks[0].test.right.var, HV_CONST);
        ASSERT_EQ(p.blocks[0].test.right.value, 0);
        ASSERT_EQ(p.blocks[1].result.var, 0);
        ASSERT_EQ(p.blocks[2].result.var, HV_CONST);
    }
    PASS();
}

TEST(verify_lang_return_offsets) {
    const lang_case cases[] = {
        {"c", "int limit_depth(int d, int cap) { if (d < cap) return d+1; return (cap - 1); }"},
        {"python", "def limit_depth(d, cap):\n if d < cap: return d + 1\n return cap-1\n"},
        {"rust", "fn limit_depth(d: i32, cap: i32) -> i32 { if d < cap { return d+1; } cap - 1 }"},
        {"typescript", "function limit_depth(d: number, cap: number) { if (d < cap) return d + 1; "
                       "return cap-1 }"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        char reason[128];
        ASSERT(lower_fixture(cases[i], &p, reason));
        ASSERT_EQ(p.count, 3);
        ASSERT_EQ(p.blocks[0].test.left.value, 0);
        ASSERT_EQ(p.blocks[0].test.right.value, 0);
        ASSERT_EQ(p.blocks[1].result.var, 0);
        ASSERT_EQ(p.blocks[1].result.value, 1);
        ASSERT_EQ(p.blocks[2].result.var, 1);
        ASSERT_EQ(p.blocks[2].result.value, -1);
    }
    PASS();
}

TEST(verify_lang_offset_grammar) {
    const lang_case formats[] = {
        {"c", "int limit_depth(int d, int cap) { return %s; }"},
        {"python", "def limit_depth(d, cap): return %s"},
        {"rust", "fn limit_depth(d: i32, cap: i32) -> i32 { %s }"},
        {"typescript", "function limit_depth(d: number, cap: number) { return %s; }"},
    };
    const char *const valid[] = {"d + 0", "d - 0", "d+2147483647", "(d - 2147483647)"};
    const int32_t offsets[] = {0, 0, INT32_MAX, -INT32_MAX};
    const char *const rejected[] = {
        "d+cap",  "2+1",     "-1 - 2",  "d++1",           "d--1",           "d+-1",
        "d-+1",   "d + -1",  "d + +1",  "d + 1 - 1",      "d + 01",         "d + 0x10",
        "d + 1u", "d + 1.0", "d + 1e2", "d + 2147483648", "d - 2147483648", "d - 10000000000",
        "d += 1", "d +",     "d + (1)"};
    for (size_t i = 0; i < sizeof(formats) / sizeof(*formats); i++) {
        hv_program p;
        char reason[128], source[128];
        lang_case c = {formats[i].language, source};
        for (size_t j = 0; j < sizeof(valid) / sizeof(*valid); j++) {
            snprintf(source, sizeof(source), formats[i].source, valid[j]);
            ASSERT(lower_fixture(c, &p, reason));
            ASSERT_EQ(p.blocks[0].result.var, 0);
            ASSERT_EQ(p.blocks[0].result.value, offsets[j]);
        }
        for (size_t j = 0; j < sizeof(rejected) / sizeof(*rejected); j++) {
            snprintf(source, sizeof(source), formats[i].source, rejected[j]);
            if (lower_fixture(c, &p, reason))
                FAIL(source);
            ASSERT(reason[0]);
        }
    }
    PASS();
}

TEST(verify_lang_declines_unsound_models) {
    const lang_case cases[] = {
        {"c", "int other(int d) { return d; }"},
        {"c", "int limit_depth(int d) { if (d < 0) return d; }"},
        {"c", "int limit_depth(int d, int d) { return d; }"},
        {"c", "int limit_depth(int result) { return result; }"},
        {"c", "int limit_depth(unsigned d) { return d; }"},
        {"c", "int limit_depth(int d) { return 012; }"},
        {"c", "int limit_depth(int d) { return 2147483648; }"},
        {"c", "int limit_depth(int d) { return -2147483649; }"},
        {"c", "int limit_depth(int d) { if (d+1 > 0) return 1; return 0; }"},
        {"c", "int limit_depth(int d) { return unknown; }"},
        {"c", "int limit_depth(int d) { return side_effect(d); }"},
        {"c", "#define d 0\nint limit_depth(int d) { return d; }"},
        {"c", "int limit_depth(int d) { if (d > 0) { int d=1; return d; } return d; }"},
        {"c", "int limit_depth(int d) { return d; } int limit_depth(int d) { return 0; }"},
        {"python", "def limit_depth(d):\n if d < 0:\n   return 0\n  return d"},
        {"python", "def limit_depth(d):\n return\n d"},
        {"python", "def limit_depth(d):\n elif d < 0: return 0\n return d"},
        {"python",
         "def limit_depth(d):\n if d < 0:\n    elif d < -10: return -10\n    return d\n return d"},
        {"python", "def limit_depth(__debug__): return __debug__"},
        {"python", "@decorator\ndef limit_depth(d):\n return d"},
        {"python", "def limit_depth(d):\n if d < 0 < 1: return 0\n return d"},
        {"python", "def limit_depth(d: float): return d"},
        {"rust", "fn limit_depth(d: u32) -> i32 { d }"},
        {"rust", "fn limit_depth(d: i32) -> i32 { if d > 0 { 0 } d }"},
        {"rust", "fn limit_depth(d: i32) -> i32 { d; }"},
        {"rust", "fn limit_depth(d: i32) -> i32 { if d < 0 { -1 } else if d > 0 { return 1; } 0 }"},
        {"typescript", "function limit_depth(d: number) { return\nd; }"},
        {"typescript", "function limit_depth(d: number) { return 1.5; }"},
        {"typescript", "function limit_depth(d: any) { return d; }"},
        {"go", "func limit_depth(d int) int { return d }"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        char reason[128] = {0};
        if (lower_fixture(cases[i], &p, reason)) {
            FAIL(cases[i].source);
        }
        ASSERT(reason[0]);
    }
    PASS();
}

TEST(verify_lang_bounded_input) {
    hv_program p;
    char reason[128] = {0};
    const char nul[] = "int limit_depth(int d) { return d; }\0x";
    ASSERT(!hv_lower("c", nul, sizeof(nul) - 1, "limit_depth", &p, reason, sizeof(reason)));
    const char truncated[] = "int limit_depth(int d) { return d; }";
    ASSERT(!hv_lower("c", truncated, sizeof(truncated) - 2, "limit_depth", &p, NULL, 0));
    ASSERT(!hv_lower(NULL, "", 0, "limit_depth", &p, reason, sizeof(reason)));
    char many[8192] = "int limit_depth(int d) {";
    for (int i = 0; i < HV_BLOCKS; i++) {
        strcat(many, "if (d > 0) return 0;");
    }
    strcat(many, "return d;}");
    ASSERT(!hv_lower("c", many, strlen(many), "limit_depth", &p, reason, sizeof(reason)));
    ASSERT(reason[0]);
    PASS();
}

TEST(verify_lang_loop_profiles) {
    const lang_case cases[] = {
        {"c", "static int count(int n, int i) {\n while (i < n) {\n  i = i + 2; }\n return i; }"},
        {"python",
         "def count(n: int, i: int) -> int:\r\n    while i < n:\r\n        i += 2\r\n    return i"},
        {"rust", "pub fn count(n: i32, mut i: i32) -> i32 {\n while i < n {\n i += 2; }\n i }"},
        {"typescript", "export function count(n: number, i: number): number {\n while (i < n) {\n "
                       "i=i+2; }\n return i; }"},
    };
    for (size_t j = 0; j < sizeof(cases) / sizeof(*cases); j++) {
        hv_program p;
        hv_loop loop;
        char reason[128];
        const char *s = cases[j].source;
        ASSERT(!hv_lower(cases[j].language, s, strlen(s), "count", &p, reason, sizeof(reason)));
        ASSERT(hv_lower_loop(cases[j].language, s, strlen(s), "count", &p, &loop, reason,
                             sizeof(reason)));
        ASSERT_EQ(p.params, 2);
        ASSERT_STR_EQ(p.names[0], "n");
        ASSERT_STR_EQ(p.names[1], "i");
        ASSERT_EQ(p.count, 0);
        ASSERT_EQ(loop.guard.left.var, 1);
        ASSERT_EQ(loop.guard.right.var, 0);
        ASSERT_EQ(loop.guard.op, HV_LT);
        ASSERT_EQ(loop.delta, 2);
        ASSERT_EQ(loop.guard_line, 2);
        ASSERT_EQ(loop.update_line, 3);
        ASSERT_EQ(loop.return_line, 4);
    }
    PASS();
}

TEST(verify_lang_loop_disequality) {
    const lang_case cases[] = {
        {"c", "int count(int i){while (i!=0) {i-=1;} return i;}"},
        {"python", "def count(i):\n while i != 0: i += 1\n return i"},
        {"rust", "fn count(mut i:i32)->i32 {while i != 0 {i-=1;} i}"},
        {"typescript", "function count(i:number){while(i!==0){i+=1;}return i;}"},
    };
    for (size_t j = 0; j < sizeof(cases) / sizeof(*cases); j++) {
        hv_program p;
        hv_loop loop;
        const char *s = cases[j].source;
        ASSERT(hv_lower_loop(cases[j].language, s, strlen(s), "count", &p, &loop, NULL, 0));
        ASSERT_EQ(loop.guard.op, HV_NE);
        ASSERT_EQ(loop.delta, j % 2 ? 1 : -1);
    }
    PASS();
}

TEST(verify_lang_loop_literals) {
    const lang_case cases[] = {
        {"c", "int count(int i){while(i>=-2147483648){i-=2147483647;}return i;}"},
        {"python", "def count(i):\n while i > -2147483648: i = i - 2147483647\n return i"},
        {"rust", "fn count(mut i:i32)->i32 {while i <= -2147483648 { i=i-2147483647; } return i;}"},
        {"typescript", "function count(i:number){while(i>=-2147483648){i-=2147483647}return i}"},
    };
    const hv_op ops[] = {HV_GE, HV_GT, HV_LE, HV_GE};
    for (size_t j = 0; j < sizeof(cases) / sizeof(*cases); j++) {
        hv_program p;
        hv_loop loop;
        char reason[128];
        ASSERT(hv_lower_loop(cases[j].language, cases[j].source, strlen(cases[j].source), "count",
                             &p, &loop, reason, sizeof(reason)));
        ASSERT_EQ(p.params, 1);
        ASSERT_EQ(loop.guard.left.var, 0);
        ASSERT_EQ(loop.guard.right.var, HV_CONST);
        ASSERT_EQ(loop.guard.right.value, INT32_MIN);
        ASSERT_EQ(loop.guard.op, ops[j]);
        ASSERT_EQ(loop.delta, -INT32_MAX);
    }
    PASS();
}

TEST(verify_lang_loop_limits) {
    const char seven[] = "int count(int a,int b,int c,int d,int e,int f,int g){"
                         "while (g<a) {g+=1;} return g;}";
    const char embedded[] = "int count(int i){while(i>0){i-=1;}return i;}\0extra";
    hv_program p;
    hv_loop loop;
    ASSERT(hv_lower_loop("c", seven, sizeof(seven) - 1, "count", &p, &loop, NULL, 0));
    ASSERT_EQ(p.params, 7);
    ASSERT_EQ(p.count, 0);
    ASSERT_EQ(loop.guard.left.var, 6);
    ASSERT_EQ(loop.guard.right.var, 0);
    ASSERT(!hv_lower_loop("c", seven, sizeof(seven) - 1, "wrong", &p, &loop, NULL, 0));
    ASSERT(!hv_lower_loop("c", seven, sizeof(seven) - 1, "count", &p, NULL, NULL, 0));
    ASSERT(!hv_lower_loop("c", embedded, sizeof(embedded) - 1, "count", &p, &loop, NULL, 0));
    PASS();
}

TEST(verify_lang_loop_rejects_unmodeled_flow) {
    const lang_case cases[] = {
        {"c", "int count(int i){return i;}"},
        {"c", "int count(int i){while (i<i) {i+=1;} return i;}"},
        {"c", "int count(int i){while (0<i) {i+=1;} return i;}"},
        {"c", "int count(int i){while (i!=0) {i-=2;} return i;}"},
        {"c", "int count(int i){while (i<9) i+=1; return i;}"},
        {"c", "int count(int i){while (i<9) {i+=1} return i;}"},
        {"c", "int count(int i){while (i<9) {i+=1; break;} return i;}"},
        {"c", "int count(int i,int n){while (i<n) {n+=1;} return i;}"},
        {"c", "int count(int i,int n){while (i<n) {i=n+1;} return i;}"},
        {"c", "int count(int i,int n){while (i<n) {i+=1;} return n;}"},
        {"c", "int count(int i){while (i<9) {int i=0;i+=1;} return i;}"},
        {"c", "int count(int i){while (i<9) {i+=1;} return i+0;}"},
        {"c", "int count(int i){while (i<9) {i+=1;} return i;} int x;"},
        {"c", "int count(int a,int b,int c,int d,int e,int f,int g,int h){while (a<b) {a+=1;} "
              "return a;}"},
        {"python", "def count(i):\n while i<10:\n i+=1\n return i"},
        {"python", "def count(i):\n while i<10:\n  i+=1\n  return i"},
        {"python", "def count(i):\n while i<10:\n  i +=\n   1\n return i"},
        {"python", "def count(i):\n while i<10:\n  i+=1\n return\n i"},
        {"rust", "fn count(i:i32)->i32{while i<9 {i+=1;} i}"},
        {"rust", "fn count(i:i32,mut n:i32)->i32{while i<n {i+=1;} i}"},
        {"rust", "fn count(mut i:i32,mut n:i32)->i32{while i<n {i+=1;} i}"},
        {"rust", "fn count(mut i:i32)->i32{while i<9 {i+=1;} i;}"},
        {"typescript", "function count(i:number){while (i<9) {i+=1;} return\ni;}"},
        {"typescript", "function count(i:number){while (i<9) {i+=1;} return i; i+=1;}"},
    };
    hv_program p;
    hv_loop loop;
    char reason[128];
    for (size_t j = 0; j < sizeof(cases) / sizeof(*cases); j++) {
        if (hv_lower_loop(cases[j].language, cases[j].source, strlen(cases[j].source), "count", &p,
                          &loop, reason, sizeof(reason)))
            FAIL(cases[j].source);
        ASSERT(reason[0]);
    }
    PASS();
}

TEST(verify_lang_loop_exact_updates) {
    const lang_case forms[] = {
        {"c", "int count(int i,int n){while(i<n){%s;}return i;}"},
        {"python", "def count(i,n):\n while i<n:\n  %s\n return i"},
        {"rust", "fn count(mut i:i32,n:i32)->i32{while i<n {%s;} i}"},
        {"typescript", "function count(i:number,n:number){while(i<n){%s;}return i;}"},
    };
    const char *bad[] = {"i++",   "i+=0",  "i += -1", "i+ =1",  "i -= 2147483648", "i+=1.0",
                         "i+=01", "i+=1u", "i += n",  "i=i--1", "i=i+1+1",         "i+=1; i+=2"};
    for (size_t k = 0; k < sizeof(forms) / sizeof(*forms); k++) {
        hv_program p;
        hv_loop loop;
        char source[128], reason[128];
        snprintf(source, sizeof(source), forms[k].source, "i+=1");
        ASSERT(hv_lower_loop(forms[k].language, source, strlen(source), "count", &p, &loop, reason,
                             sizeof(reason)));
        for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); i++) {
            snprintf(source, sizeof(source), forms[k].source, bad[i]);
            if (hv_lower_loop(forms[k].language, source, strlen(source), "count", &p, &loop, reason,
                              sizeof(reason)))
                FAIL(source);
            ASSERT(reason[0]);
        }
    }
    PASS();
}

SUITE(verify_lang) {
    RUN_TEST(verify_go_line_location);
    RUN_TEST(verify_lang_go_i32);
    RUN_TEST(verify_lang_same_ir);
    RUN_TEST(verify_python_conditional);
    RUN_TEST(verify_lang_nested_branches);
    RUN_TEST(verify_lang_strict_and_implicit_boundaries);
    RUN_TEST(verify_lang_return_offsets);
    RUN_TEST(verify_lang_offset_grammar);
    RUN_TEST(verify_lang_declines_unsound_models);
    RUN_TEST(verify_lang_bounded_input);
    RUN_TEST(verify_lang_loop_profiles);
    RUN_TEST(verify_lang_loop_disequality);
    RUN_TEST(verify_lang_loop_literals);
    RUN_TEST(verify_lang_loop_limits);
    RUN_TEST(verify_lang_loop_rejects_unmodeled_flow);
    RUN_TEST(verify_lang_loop_exact_updates);
}
