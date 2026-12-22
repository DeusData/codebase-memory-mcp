#include "test_framework.h"
#include <verify/word.h>

TEST(verify_word_lang_modes) {
    const struct {
        const char *language, *source;
        hv_word expected;
    } cases[] = {
        {"c",
         "static unsigned char f(unsigned char x) {\r\n return x + 256;\r\n}",
         {8, false, HV_ADD, 256, 2, HV_WORD_C}},
        {"c", "signed char f(signed char x){return x / -1;}", {8, true, HV_DIV, -1, 1, HV_WORD_C}},
        {"c",
         "unsigned short f(unsigned short x){return x * 65535;}",
         {16, false, HV_MUL, 65535, 1, HV_WORD_C}},
        {"c",
         "signed short f(signed short x){return x >> 31;}",
         {16, true, HV_SHR, 31, 1, HV_WORD_C}},
        {"c",
         "unsigned short f(unsigned short x){return x & -2147483647;}",
         {16, false, HV_AND, -2147483647, 1, HV_WORD_C}},
        {"rust",
         "pub fn f(x: u8) -> u8 {\n return\n x + 255;\n}",
         {8, false, HV_ADD, 255, 2, HV_WORD_RUST}},
        {"rust", "fn f(x:i8)->i8{x - -128}", {8, true, HV_SUB, -128, 1, HV_WORD_RUST}},
        {"rust", "\nfn f(x:u16)->u16{\n x << 15}", {16, false, HV_SHL, 15, 3, HV_WORD_RUST}},
        {"rust", "fn f(x:i16)->i16{x % -32768}", {16, true, HV_REM, -32768, 1, HV_WORD_RUST}},
        {"rust", "fn f(x:u8)->u8{x.wrapping_add(1)}", {8, false, HV_ADD, 1, 1, HV_WORD_WRAP}},
        {"rust",
         "fn f(x:i8)->i8{return x.wrapping_sub(-1);}",
         {8, true, HV_SUB, -1, 1, HV_WORD_WRAP}},
        {"rust",
         "fn f(x:u16)->u16{x.wrapping_mul(65535)}",
         {16, false, HV_MUL, 65535, 1, HV_WORD_WRAP}},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        hv_word w;
        char reason[128];
        const char *s = cases[i].source;
        if (!hv_lower_word(cases[i].language, s, strlen(s), "f", &p, &w, reason, sizeof(reason))) {
            FAIL(s);
        }
        ASSERT_EQ(p.params, 1);
        ASSERT_EQ(p.count, 0);
        ASSERT_STR_EQ(p.names[0], "x");
        ASSERT_EQ(w.width, cases[i].expected.width);
        ASSERT_EQ(w.is_signed, cases[i].expected.is_signed);
        ASSERT_EQ(w.mode, cases[i].expected.mode);
        ASSERT_EQ(w.op, cases[i].expected.op);
        ASSERT_EQ(w.operand, cases[i].expected.operand);
        ASSERT_EQ(w.line, cases[i].expected.line);
    }
    PASS();
}

TEST(verify_word_lang_operators) {
    const struct {
        const char *token;
        hv_word_op op;
    } ops[] = {
        {"+", HV_ADD}, {"-", HV_SUB}, {"*", HV_MUL}, {"/", HV_DIV},  {"%", HV_REM},
        {"&", HV_AND}, {"|", HV_OR},  {"^", HV_XOR}, {"<<", HV_SHL}, {">>", HV_SHR},
    };
    for (size_t i = 0; i < sizeof(ops) / sizeof(*ops); i++) {
        for (int rust = 0; rust <= 1; rust++) {
            char source[128], reason[128];
            hv_program p;
            hv_word w;
            snprintf(source, sizeof(source),
                     rust ? "fn f(v2:u8)->u8{v2%s1}"
                          : "unsigned char f(unsigned char v2){return v2%s1;}",
                     ops[i].token);
            ASSERT(hv_lower_word(rust ? "rust" : "c", source, strlen(source), "f", &p, &w, reason,
                                 sizeof(reason)));
            ASSERT_STR_EQ(p.names[0], "v2");
            ASSERT_EQ(w.op, ops[i].op);
            ASSERT_EQ(w.operand, 1);
            ASSERT_EQ(w.mode, rust ? HV_WORD_RUST : HV_WORD_C);
        }
    }
    PASS();
}

TEST(verify_word_lang_unsupported) {
    const struct {
        const char *language, *source;
    } cases[] = {
        {"c", "unsigned char g(unsigned char x){return x + 1;}"},
        {"c", "unsigned char f(signed char x){return x + 1;}"},
        {"c", "unsigned char f(unsigned short x){return x + 1;}"},
        {"c", "unsigned char f(unsigned char x, int y){return x + 1;}"},
        {"c", "unsigned char f(unsigned char x){return y + 1;}"},
        {"c", "unsigned char f(unsigned char x){return x + 1}"},
        {"c", "unsigned char f(unsigned char x){return x + 1;} int g;"},
        {"c", "unsigned char f(unsigned char x){return x--1;}"},
        {"c", "unsigned char f(unsigned char x){return x1+1;}"},
        {"c", "unsigned char f(unsigned char x){returnx+1;}"},
        {"c", "unsigned char f(unsigned char x){return x || 1;}"},
        {"c", "unsigned char f(unsigned char x){return x >> -1;}"},
        {"c", "unsigned char f(unsigned char f){return f + 1;}"},
        {"c", "unsigned char f(unsigned char x){return x << 32;}"},
        {"c", "unsigned char f(unsigned char x){return x < < 1;}"},
        {"c", "unsigned char f(unsigned char x){return x + 010;}"},
        {"c", "unsigned char f(unsigned char x){return x * 2147483648;}"},
        {"c", "unsigned char f(unsigned char x){return x / -2147483648;}"},
        {"c", "unsigned char f(unsigned char x){return x + 1u;}"},
        {"c", "unsigned char f(unsigned char x){return x.wrapping_add(1);}"},
        {"c", "unsigned char f(unsigned char x){return x /*+*/ + 1;}"},
        {"c", "unsigned char f(unsigned char _x){return _x + 1;}"},
        {"c", "unsigned char f(unsigned char int){return int + 1;}"},
        {"c", "uint8_t f(uint8_t x){return x + 1;}"},
        {"c", "char f(char x){return x + 1;}"},
        {"c", "#define x 5\nunsigned char f(unsigned char x){return x + 1;}"},
        {"rust", "fn f(x:u8)->i8{x + 1}"},
        {"rust", "fn f(x:u32)->u32{x + 1}"},
        {"rust", "fn f(mut x:u8)->u8{x + 1}"},
        {"rust", "fn f(x:u8)->u8{x + 1;}"},
        {"rust", "fn f(x:u8)->u8{x + 1 + 2}"},
        {"rust", "fn f(x:u8)->u8{x + x}"},
        {"rust", "fn f(x:u8)->u8{x + -1}"},
        {"rust", "fn f(x:u8)->u8{x.wrapping_add(256)}"},
        {"rust", "fn f(x:i8)->i8{x + 128}"},
        {"rust", "fn f(x:i8)->i8{x + -129}"},
        {"rust", "fn f(x:i16)->i16{x << 16}"},
        {"rust", "fn f(x:i16)->i16{x >> -1}"},
        {"rust", "fn f(x:u8)->u8{x + 0xff}"},
        {"rust", "fn f(x:u8)->u8{x + 1u8}"},
        {"rust", "fn f(x:u8)->u8{x + 999999999999999999999999999999999}"},
        {"rust", "fn f(x:u8)->u8{x.saturating_add(1)}"},
        {"rust", "fn f(x:u8)->u8{x.wrapping_addition(1)}"},
        {"rust", "fn f(x:u8)->u8{x.wrapping_shl(8)}"},
        {"rust", "pubfn f(x:u8)->u8{x+1}"},
        {"rust", "fn f(x:u8)->u8{x.wrapping_add(1).wrapping_add(2)}"},
        {"rust", "fn f(x:u8)->u8{let x = 0; x + 1}"},
        {"rust", "fn f(result:u8)->u8{result + 1}"},
        {"rust", "fn f(x:u8)->u8{x + 1}\nfn g(x:u8)->u8{x + 1}"},
        {"python", "fn f(x:u8)->u8{x + 1}"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        hv_program p;
        hv_word w;
        char reason[128] = {0};
        const char *s = cases[i].source;
        if (hv_lower_word(cases[i].language, s, strlen(s), "f", &p, &w, reason, sizeof(reason))) {
            FAIL(s);
        }
        ASSERT(reason[0]);
    }
    PASS();
}

TEST(verify_word_lang_rust_parameter_patterns) {
    const char *names[] = {"None", "Some", "Ok", "Err"};
    hv_program p;
    hv_word w;
    char source[128], reason[128];
    for (size_t i = 0; i < sizeof(names) / sizeof(*names); ++i) {
        const char *name = names[i];
        snprintf(source, sizeof(source), "fn f(%s:u8)->u8{%s | 1}", name, name);
        ASSERT(!hv_lower_word("rust", source, strlen(source), "f", &p, &w, reason, sizeof(reason)));
        ASSERT(reason[0]);

        snprintf(source, sizeof(source), "fn f(%s2:u8)->u8{%s2 | 1}", name, name);
        ASSERT(hv_lower_word("rust", source, strlen(source), "f", &p, &w, reason, sizeof(reason)));
        snprintf(source, sizeof(source), "unsigned char f(unsigned char %s){return %s | 1;}", name,
                 name);
        ASSERT(hv_lower_word("c", source, strlen(source), "f", &p, &w, reason, sizeof(reason)));
        ASSERT_STR_EQ(p.names[0], name);
    }
    PASS();
}

TEST(verify_word_lang_length) {
    hv_program p;
    hv_word w;
    const char s[] = "fn f(x:u8)->u8{x + 1}\0extra";
    const size_t n = strlen(s);
    for (size_t i = 0; i < sizeof(s); i++) {
        ASSERT_EQ(hv_lower_word("rust", s, i, "f", &p, &w, NULL, 0), i == n);
    }
    ASSERT(!hv_lower_word("rust", NULL, 0, "f", &p, &w, NULL, 0));

    char source[65537];
    memset(source, ' ', sizeof(source));
    memcpy(source, s, n);
    ASSERT(hv_lower_word("rust", source, sizeof(source) - 1, "f", &p, &w, NULL, 0));
    ASSERT(!hv_lower_word("rust", source, sizeof(source), "f", &p, &w, NULL, 0));

    char name[HV_NAME + 1];
    memset(name, 'a', HV_NAME);
    name[HV_NAME] = 0;
    for (int len = HV_NAME - 1; len <= HV_NAME; len++) {
        snprintf(source, sizeof(source), "fn f(%.*s:u8)->u8{%.*s+1}", len, name, len, name);
        ASSERT_EQ(hv_lower_word("rust", source, strlen(source), "f", &p, &w, NULL, 0),
                  len < HV_NAME);
    }
    PASS();
}

SUITE(verify_word_lang) {
    RUN_TEST(verify_word_lang_modes);
    RUN_TEST(verify_word_lang_operators);
    RUN_TEST(verify_word_lang_unsupported);
    RUN_TEST(verify_word_lang_rust_parameter_patterns);
    RUN_TEST(verify_word_lang_length);
}
