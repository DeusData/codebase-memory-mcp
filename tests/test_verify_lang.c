/* Each profile lowers a complete, isolated scalar function. Negative cases
 * exercise the boundary where a seemingly similar program changes semantics. */
#include "test_framework.h"
#include <verify/vir.h>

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

SUITE(verify_lang) {
    RUN_TEST(verify_lang_same_ir);
    RUN_TEST(verify_lang_nested_branches);
    RUN_TEST(verify_lang_strict_and_implicit_boundaries);
    RUN_TEST(verify_lang_return_offsets);
    RUN_TEST(verify_lang_offset_grammar);
    RUN_TEST(verify_lang_declines_unsound_models);
    RUN_TEST(verify_lang_bounded_input);
}
