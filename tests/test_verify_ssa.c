#include "test_framework.h"
#include "verify/ssa.h"
#include "verify/kernel_internal.h"
#include "foundation/mem_core.h"

static bool read_ir(const char *language, const char *src, hv_program *p, hv_ssa *ir) {
    char message[192] = {0};
    return hv_read_ssa(language, src, strlen(src), "f", p, ir, message, sizeof(message));
}

TEST(ssa_join_both_arms_with_early_return) {
    hv_ssa ir;
    hv_program p;
    ASSERT(read_ir(
        "c", "int f(int x,int y){int v=x; if(x<y){if(x<0){return 0;} v=x;}else{v=y;} return v;}",
        &p, &ir));
    ASSERT_EQ(ir.count, 7);
    ASSERT_EQ(ir.idom[6], 1);
    ASSERT_EQ(ir.predecessors[6], 2);
    ASSERT(ir.incoming[6][2] != ir.incoming[1][2]);
    ASSERT_EQ(p.count, 5);
    ASSERT_EQ(p.blocks[2].result.var, HV_CONST);
    ASSERT_EQ(p.blocks[3].result.var, 0);
    ASSERT_EQ(p.blocks[4].result.var, 1);
    ASSERT(read_ir("python",
                   "def f(x, y):\n    a = x\n    if x < y:\n        a = y\n    else:\n        a = "
                   "0\n    return a\n",
                   &p, &ir));
    ASSERT_EQ(ir.predecessors[4], 2);
    ASSERT_EQ(p.blocks[1].result.var, 1);
    ASSERT_EQ(p.blocks[2].result.var, HV_CONST);
    PASS();
}

TEST(ssa_rejects_bad_edges_and_uses) {
    hv_ssa ir;
    hv_program p;
    ASSERT(read_ir("c", "int f(int x,int y){int v=x; if(x>y){v=y;} return v;}", &p, &ir));
    hv_ssa altered = ir;
    /* Remove the only dominating assignment on the false predecessor. */
    altered.steps[0].target = 0;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[1].no = 1;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[1].no = altered.count;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[1].yes = altered.steps[1].no;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[2].value.var = HV_RESULT;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[1].guard.op = (hv_op)99;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    altered = ir;
    altered.steps[3].kind = (hv_instruction)99;
    ASSERT(!hv_validate_ssa(&altered, &p, NULL, 0));
    PASS();
}

TEST(ssa_rejects_side_effects_and_bad_bindings) {
    const char *cases[][2] = {
        {"c", "int f(int x){int a=a;return a;}"},
        {"c", "int f(int x){int a=x+1;return 0;}"},
        {"c", "int f(int x){int a=x; if(x<0){int a=0;} return a;}"},
        {"c", "int f(int x){int a=x; if(x<0){a=0; return a;}}"},
        {"c", "int f(int x){int a=x; return a; a=0;}"},
        {"c", "int f(int x){int a=x; if(x<0){a=call();}return a;}"},
        {"c", "int f(int x){int a=x; a++;return a;}"},
        {"python", "def f(x):\n    if x > 0:\n        a = x\n    return a\n"},
        {"python", "def f(x):\n    a = x\n    if x > 0:\n        a = 3\n      return a\n"},
        {"rust", "fn f(x:i32)->i32{let v=x; v=1; v}"},
        {"rust", "fn f(x:i32)->i32{let v=x; x=1; v}"},
        {"rust", "fn f(x:i32)->i32{let mut v=x; if v>0 { v } v}"},
        {"typescript", "function f(x:number){const v=x; v=0; return v;}"},
        {"typescript", "function f(x:number){let v=x; return\n v;}"}};
    hv_program p;
    hv_ssa ir;
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++)
        ASSERT(!read_ir(cases[i][0], cases[i][1], &p, &ir));
    PASS();
}

TEST(ssa_difference_is_checked_on_entry_versions) {
    const char *src = "int f(int x,int y){if(x-y>0) return y;return x;}";
    hv_program p;
    hv_ssa ir;
    ASSERT(read_ir("c", src, &p, &ir));
    const char *requirements[] = {"x == -2147483648 && y == 0",
                                  "x == 2147483647 && y == 0",
                                  "x == y",
                                  "x <= 0 && y <= 0 && y >= -2147483647",
                                  "x >= y && y >= 0",
                                  "x == -2147483648 && y == 1",
                                  "x == 2147483647 && y == -1",
                                  "x >= 0",
                                  "x <= y",
                                  "x >= 0 && x < 0"};
    hv_contract c = {0};
    char reason[192];
    for (size_t i = 0; i < sizeof(requirements) / sizeof(*requirements); i++) {
        ASSERT(hv_parse_contract(&p, requirements[i], "result <= y", &c, reason, sizeof(reason)));
        ASSERT_EQ(hv_defined_guards(&ir, &p, &c), i < 5);
    }
    ASSERT(read_ir("c", "int f(int x,int y){x=-2;if(x-y>0)return y;return x;}", &p, &ir));
    ASSERT(hv_parse_contract(&p, "x >= 0 && y >= 0", "result <= y", &c, reason, sizeof(reason)));
    ASSERT(!hv_defined_guards(&ir, &p, &c));
    ASSERT(read_ir("c", "int f(int x,int y){if(x>0){x=-2;}if(x-y>0)return y;return x;}", &p, &ir));
    ASSERT(!hv_defined_guards(&ir, &p, &c));
    PASS();
}

TEST(ssa_path_limit_never_drops_successors) {
    hv_program p;
    hv_ssa ir;
    char source[1024] = "int f(int x){int v=x;";
    for (int i = 0; i < 7; i++)
        strcat(source, "if(x>0){v=1;}");
    strcat(source, "return v;}");
    ASSERT(!read_ir("c", source, &p, &ir));
    ASSERT_EQ(p.count, 0);
    PASS();
}

SUITE(verify_ssa) {
    RUN_TEST(ssa_join_both_arms_with_early_return);
    RUN_TEST(ssa_rejects_bad_edges_and_uses);
    RUN_TEST(ssa_rejects_side_effects_and_bad_bindings);
    RUN_TEST(ssa_difference_is_checked_on_entry_versions);
    RUN_TEST(ssa_path_limit_never_drops_successors);
}
