#include "test_framework.h"
#include "verify/formula.h"
#include "verify/kernel_internal.h"

static const hv_program signature = {.params = 2, .names = {"x", "y"}};

static bool parse(const char *pre, const char *post, hv_formula *out) {
    return hv_parse_formula(&signature, pre, post, out, NULL, 0);
}

static bool holds(const hv_dnf *dnf, const hv_answer *row) {
    for (int i = 0; i < dnf->count; i++) {
        const hv_clause *clause = &dnf->clauses[i];
        bool ok = true;
        for (int j = 0; j < clause->count; j++)
            ok = ok && hv_eval_pred(clause->atoms[j], row);
        if (ok)
            return true;
    }
    return false;
}

TEST(verify_formula_lang_shape) {
    hv_formula f;
    ASSERT(parse(NULL, "result < old(x) => result >= y", &f));
    ASSERT_EQ(f.pre.count, 1);
    ASSERT_EQ(f.pre.clauses[0].count, 0);
    ASSERT_EQ(f.bad.count, 1);
    ASSERT_EQ(f.bad.clauses[0].count, 2);
    ASSERT_EQ(f.bad.clauses[0].atoms[0].left.var, HV_RESULT);
    ASSERT_EQ(f.bad.clauses[0].atoms[0].op, HV_LT);
    ASSERT_EQ(f.bad.clauses[0].atoms[0].right.var, 0);
    ASSERT_EQ(f.bad.clauses[0].atoms[1].op, HV_LT);
    ASSERT_EQ(f.bad.clauses[0].atoms[1].right.var, 1);
    ASSERT(parse("false", "true || result == 0", &f));
    ASSERT_EQ(f.pre.count, 0);
    ASSERT_EQ(f.bad.count, 0);
    ASSERT(parse("!!true", "false && result == 0", &f));
    ASSERT_EQ(f.bad.count, 1);
    ASSERT_EQ(f.bad.clauses[0].count, 0);
    ASSERT(parse("!(-2147483648 > x) && x <= 2147483647", "old(y) != result", &f));
    ASSERT_EQ(f.pre.clauses[0].atoms[0].left.value, INT32_MIN);
    ASSERT_EQ(f.pre.clauses[0].atoms[0].op, HV_LE);
    ASSERT_EQ(f.pre.clauses[0].atoms[1].right.value, INT32_MAX);
    ASSERT_EQ(f.bad.clauses[0].atoms[0].op, HV_EQ);
    PASS();
}

TEST(verify_formula_lang_truth_table) {
    hv_formula f, grouped;
    ASSERT(parse("x<0 || y>=1 && !(x==y) => x!=0 => y<0",
                 "(result==old(x) || result==old(y)) && (x<=y => result<=y)", &f));
    ASSERT(parse("(x<0 || y>=1 && !(x==y) => x!=0) => y<0",
                 "!(result < x && (x == y || y >= 0)) => (result == y => x > 0)", &grouped));
    bool different = false;
    for (int x = -2; x <= 2; ++x) {
        for (int y = -2; y <= 2; ++y) {
            for (int z = -2; z <= 2; ++z) {
                hv_answer row = {.inputs = {x, y}, .result = z};
                bool left = x < 0 || (y >= 1 && x != y);
                bool pre = !left || x == 0 || y < 0;
                bool post = (z == x || z == y) && (x > y || z <= y);
                bool other_pre = !(!left || x != 0) || y < 0;
                bool other_post = (z < x && (x == y || y >= 0)) || z != y || x > 0;
                different |= pre != other_pre;
                ASSERT_EQ(holds(&f.pre, &row), pre);
                ASSERT_EQ(holds(&f.bad, &row), !post);
                ASSERT_EQ(holds(&grouped.pre, &row), other_pre);
                ASSERT_EQ(holds(&grouped.bad, &row), !other_post);
            }
        }
    }
    ASSERT(different);
    PASS();
}

TEST(verify_formula_lang_closed_grammar) {
    const char *invalid_pre[] = {"",
                                 " ",
                                 "(",
                                 "x<0)",
                                 "(x<0",
                                 "()",
                                 "x < 0 ||",
                                 "&& true",
                                 "x<0 => => true",
                                 "x<0 & y<0",
                                 "false | true",
                                 "x == y < 0",
                                 "!=",
                                 "x===0",
                                 "x = 0",
                                 "x==01",
                                 "x==-2147483649",
                                 "x==2147483648",
                                 "x==+1",
                                 "x==1_0",
                                 "truex",
                                 "true false",
                                 "false || result == 0",
                                 "old(x)==0",
                                 "false && missing == 0",
                                 "x==0 /* ignored */"};
    const char *invalid_post[] = {"",
                                  "true",
                                  "false",
                                  "old(x) < y",
                                  "old(result)==result",
                                  "result==old(1)",
                                  "result==old(old(x))",
                                  "result",
                                  "result && true",
                                  "result==x =>",
                                  "result==x;y==0",
                                  "result == x || truex",
                                  "result==x || result1==0",
                                  "result==x + 1"};
    hv_formula f;
    for (size_t i = 0; i < sizeof(invalid_pre) / sizeof(*invalid_pre); i++)
        ASSERT(!parse(invalid_pre[i], "result == 0", &f));
    for (size_t i = 0; i < sizeof(invalid_post) / sizeof(*invalid_post); i++)
        ASSERT(!parse("true", invalid_post[i], &f));
    ASSERT(!parse("true", NULL, &f));
    hv_program p = {.params = 2, .names = {"truex", "old_name"}};
    ASSERT(hv_parse_formula(&p, "truex != 0", "result == old(old_name)", &f, NULL, 0));
    strcpy(p.names[0], "result");
    ASSERT(!hv_parse_formula(&p, "true", "result == 0", &f, NULL, 0));
    strcpy(p.names[0], "old_name");
    ASSERT(!hv_parse_formula(&p, "true", "result == 0", &f, NULL, 0));
    memset(p.names[0], 'a', HV_NAME);
    ASSERT(!hv_parse_formula(&p, "true", "result == 0", &f, NULL, 0));
    ASSERT(!hv_parse_formula(NULL, "true", "result == 0", &f, NULL, 0));
    ASSERT(!parse("true", "result == 0", NULL));

    /* Boolean operators require an explicit formula request. */
    hv_contract c;
    char reason[128];
    ASSERT(hv_parse_contract(&signature, "x > 0 && y > 0", "result == old(x)", &c, reason,
                             sizeof(reason)));
    ASSERT(!hv_parse_contract(&signature, "x > 0 || y > 0", "result == x", &c, reason,
                              sizeof(reason)));
    ASSERT(
        !hv_parse_contract(&signature, "true", "x > 0 => result == x", &c, reason, sizeof(reason)));
    PASS();
}

TEST(verify_formula_lang_budgets) {
    char text[4098] = {0}, reason[128];
    hv_formula f;
    for (int i = 0; i < 5; i++)
        strcat(text, i ? " && (x<0 || y>0)" : "(x<0 || y>0)");
    ASSERT(parse(text, "result == 0", &f));
    ASSERT_EQ(f.pre.count, HV_CLAUSES);
    for (int i = 0; i < f.pre.count; i++)
        ASSERT_EQ(f.pre.clauses[i].count, 5);
    strcat(text, " && (x<0 || y>0)");
    ASSERT(!hv_parse_formula(&signature, text, "result == 0", &f, reason, sizeof(reason)));
    ASSERT_NOT_NULL(strstr(reason, "budget exceeded"));
    text[0] = 0;
    for (int i = 0; i < HV_REQUIRES; i++)
        strcat(text, i ? " && x!=1" : "x!=1");
    ASSERT(parse(text, "result==0", &f));
    strcat(text, " && y!=2");
    ASSERT(!parse(text, "result==0", &f));
    text[0] = 0;
    for (int i = 0; i <= HV_CLAUSES; i++)
        strcat(text, i ? " && result!=1" : "result!=1");
    ASSERT(!parse("true", text, &f));
    for (int depth = HV_NESTING; depth <= HV_NESTING + 1; depth++) {
        memset(text, '(', (size_t)depth);
        memcpy(text + depth, "true", 4);
        memset(text + depth + 4, ')', (size_t)depth);
        text[2 * depth + 4] = 0;
        ASSERT_EQ(parse(text, "result==0", &f), depth == HV_NESTING);
        memset(text, '!', (size_t)depth);
        strcpy(text + depth, "false");
        ASSERT_EQ(parse(text, "result==0", &f), depth == HV_NESTING);
        text[0] = 0;
        for (int i = 0; i < depth; ++i)
            strcat(text, "true=>");
        strcat(text, "true");
        ASSERT_EQ(parse(text, "result==0", &f), depth == HV_NESTING);
    }
    /* Exponentially many branches reach false without emitting a clause. */
    text[0] = 0;
    for (int i = 0; i < 20; ++i)
        strcat(text, "(true||true)&&");
    strcat(text, "false");
    ASSERT(!hv_parse_formula(&signature, text, "result==0", &f, reason, sizeof(reason)));
    ASSERT_NOT_NULL(strstr(reason, "expansion budget exceeded"));
    text[0] = 0;
    for (int i = 0; i < 513; ++i)
        strcat(text, i ? "||x<1" : "x<1");
    ASSERT(!hv_parse_formula(&signature, text, "result==0", &f, reason, sizeof(reason)));
    ASSERT_NOT_NULL(strstr(reason, "node budget exceeded"));
    memset(text, ' ', sizeof(text));
    memcpy(text, "true", 4);
    text[4097] = 0;
    ASSERT(!parse(text, "result==0", &f));
    text[4096] = 0;
    ASSERT(parse(text, "result==0", &f));
    PASS();
}

SUITE(verify_formula_lang) {
    RUN_TEST(verify_formula_lang_shape);
    RUN_TEST(verify_formula_lang_truth_table);
    RUN_TEST(verify_formula_lang_closed_grammar);
    RUN_TEST(verify_formula_lang_budgets);
}
