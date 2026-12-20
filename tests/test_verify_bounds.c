#include "test_framework.h"
#include "verify/bounds.h"

static hv_program ordered_pair(void) {
    hv_program p = {.params = 2, .count = 3, .names = {"x", "y"}};
    p.blocks[0] = (hv_block){.line = 1, .test = {{0, 0}, {1, 0}, HV_LT}, .yes = 1, .no = 2};
    p.blocks[1] = (hv_block){.line = 2, .is_return = true, .result = {0, 0}};
    p.blocks[2] = (hv_block){.line = 3, .is_return = true, .result = {1, 0}};
    return p;
}

static hv_contract postcondition(void) {
    return (hv_contract){.ensures = {{HV_RESULT, 0}, {1, 0}, HV_LE}};
}

static yyjson_mut_val *flow_block(yyjson_mut_val *analysis, size_t index) {
    return yyjson_mut_arr_get(yyjson_mut_obj_get(analysis, "blocks"), index);
}

static bool range_is(yyjson_mut_val *v, int64_t lo, int64_t hi) {
    yyjson_mut_val *a = yyjson_mut_obj_get(v, "min");
    yyjson_mut_val *b = yyjson_mut_obj_get(v, "max");
    return yyjson_mut_is_int(a) && yyjson_mut_is_int(b) && yyjson_mut_get_sint(a) == lo &&
           yyjson_mut_get_sint(b) == hi;
}

static bool parameter_is(yyjson_mut_val *block, const char *name, int64_t lo, int64_t hi) {
    yyjson_mut_val *inputs = yyjson_mut_obj_get(block, "inputs");
    return range_is(yyjson_mut_obj_get(inputs, name), lo, hi);
}

TEST(verify_bounds_propagates_order) {
    hv_program p = ordered_pair();
    hv_contract c = postcondition();
    c.count = 2;
    c.requires_list[0] = (hv_pred){{0, 0}, {HV_CONST, 0}, HV_GE};
    c.requires_list[1] = (hv_pred){{1, 0}, {HV_CONST, 12}, HV_LE};
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    ASSERT(hv_describe_flow(&p, &c, doc, root));
    yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
    ASSERT_STR_EQ(yyjson_mut_get_str(yyjson_mut_obj_get(a, "evidence")), "inferred");
    ASSERT_NULL(yyjson_mut_obj_get(a, "verdict"));
    ASSERT(yyjson_mut_is_null(yyjson_mut_obj_get(flow_block(a, 0), "immediate_dominator")));
    ASSERT(parameter_is(flow_block(a, 1), "x", 0, 11));
    ASSERT(parameter_is(flow_block(a, 1), "y", 1, 12));
    ASSERT(parameter_is(flow_block(a, 2), "x", 0, INT32_MAX));
    ASSERT(range_is(yyjson_mut_obj_get(flow_block(a, 1), "return_range"), 0, 11));
    ASSERT(range_is(yyjson_mut_obj_get(a, "return_range"), INT32_MIN, 12));
    ASSERT_EQ(yyjson_mut_get_int(yyjson_mut_obj_get(flow_block(a, 2), "line")), 3);
    yyjson_mut_doc_free(doc);
    PASS();
}

TEST(verify_bounds_strict_endpoints) {
    hv_contract c = postcondition();
    const hv_pred impossible[] = {{{0, 0}, {HV_CONST, INT32_MIN}, HV_LT},
                                  {{0, 0}, {HV_CONST, INT32_MAX}, HV_GT},
                                  {{0, 0}, {0, 0}, HV_NE},
                                  {{0, 0}, {0, 0}, HV_LT}};
    for (size_t i = 0; i < sizeof(impossible) / sizeof(impossible[0]); i++) {
        hv_program p = ordered_pair();
        p.blocks[0].test = impossible[i];
        p.blocks[2].result = (hv_term){HV_CONST, 4};
        yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
        yyjson_mut_val *root = yyjson_mut_obj(d);
        ASSERT(hv_describe_flow(&p, &c, d, root));
        yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
        yyjson_mut_val *b = flow_block(a, 1);
        ASSERT_STR_EQ(yyjson_mut_get_str(yyjson_mut_obj_get(b, "reachability")), "infeasible");
        ASSERT(yyjson_mut_is_null(yyjson_mut_obj_get(b, "inputs")));
        ASSERT(range_is(yyjson_mut_obj_get(a, "return_range"), 4, 4));
        yyjson_mut_doc_free(d);
    }
    PASS();
}

TEST(verify_bounds_merge_out_of_order) {
    /* 3 branches to 0 and 4. Both can reach 1, but 2 only through 4.
     * Structural dominance includes infeasible edges. */
    hv_program p = ordered_pair();
    p.entry = 3;
    p.count = 5;
    p.blocks[3] = (hv_block){.test = {{0, 0}, {HV_CONST, 0}, HV_LT}, .yes = 0, .no = 4};
    p.blocks[0] = (hv_block){.test = {{0, 0}, {HV_CONST, 0}, HV_EQ}, .yes = 1, .no = 1};
    p.blocks[4] = (hv_block){.test = {{0, 0}, {HV_CONST, 12}, HV_LE}, .yes = 1, .no = 2};
    hv_contract c = postcondition();
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(d);
    ASSERT(hv_describe_flow(&p, &c, d, root));
    yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
    ASSERT_EQ(yyjson_mut_get_int(yyjson_mut_obj_get(flow_block(a, 1), "immediate_dominator")), 3);
    ASSERT_EQ(yyjson_mut_get_int(yyjson_mut_obj_get(flow_block(a, 2), "immediate_dominator")), 4);
    ASSERT(parameter_is(flow_block(a, 1), "x", INT32_MIN, 12));
    ASSERT(parameter_is(flow_block(a, 2), "x", 13, INT32_MAX));
    yyjson_mut_doc_free(d);
    PASS();
}

TEST(verify_bounds_infeasible_predecessor) {
    hv_program p = ordered_pair();
    p.count = 4;
    p.blocks[0].test = (hv_pred){{0, 0}, {HV_CONST, 0}, HV_LT};
    p.blocks[1] = (hv_block){.test = {{1, 0}, {HV_CONST, -10}, HV_LT}, .yes = 3, .no = 2};
    p.blocks[2] = (hv_block){.test = {{0, 0}, {HV_CONST, 2}, HV_EQ}, .yes = 3, .no = 3};
    p.blocks[3] = (hv_block){.is_return = true, .result = {1, 0}};
    hv_contract c = postcondition();
    c.count = 4;
    c.requires_list[0] = (hv_pred){{0, 0}, {1, 0}, HV_EQ};
    c.requires_list[1] = (hv_pred){{0, 0}, {HV_CONST, 0}, HV_GE};
    c.requires_list[2] = (hv_pred){{0, 0}, {HV_CONST, 0}, HV_NE};
    c.requires_list[3] = (hv_pred){{0, 0}, {HV_CONST, 3}, HV_LE};
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(d);
    ASSERT(hv_describe_flow(&p, &c, d, root));
    yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
    ASSERT_STR_EQ(yyjson_mut_get_str(yyjson_mut_obj_get(flow_block(a, 1), "reachability")),
                  "infeasible");
    /* The structural bypass via 1 still counts for dominance, but contributes
     * no values to the return interval. */
    yyjson_mut_val *idom = yyjson_mut_obj_get(flow_block(a, 3), "immediate_dominator");
    ASSERT(yyjson_mut_is_int(idom));
    ASSERT_EQ(yyjson_mut_get_int(idom), 0);
    ASSERT(range_is(yyjson_mut_obj_get(a, "return_range"), 1, 3));
    ASSERT(!hv_describe_flow(&p, &c, d, root));
    yyjson_mut_doc_free(d);
    PASS();
}

TEST(verify_bounds_rejects_bad_ir) {
    hv_program p = ordered_pair();
    hv_contract c = postcondition();
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(d);
    p.blocks[0].yes = 0;
    ASSERT(!hv_describe_flow(&p, &c, d, root));
    p.blocks[0].yes = 1;
    p.blocks[1].result.var = HV_RESULT;
    ASSERT(!hv_describe_flow(&p, &c, d, root));
    ASSERT_NULL(yyjson_mut_obj_get(root, "analysis"));
    yyjson_mut_doc_free(d);
    PASS();
}

TEST(verify_bounds_offsets_use_wide_mathematical_endpoints) {
    hv_program p = ordered_pair();
    p.blocks[0].test = (hv_pred){{0, 0}, {HV_CONST, 0}, HV_LT};
    p.blocks[1].result = (hv_term){0, INT32_MIN};
    p.blocks[2].result = (hv_term){0, INT32_MAX};
    hv_contract c = postcondition();
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(d);
    ASSERT(hv_describe_flow(&p, &c, d, root));
    yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
    yyjson_mut_val *negative = flow_block(a, 1);
    yyjson_mut_val *positive = flow_block(a, 2);
    ASSERT(range_is(yyjson_mut_obj_get(negative, "return_range"), 2LL * INT32_MIN,
                    (int64_t)INT32_MIN - 1));
    ASSERT(range_is(yyjson_mut_obj_get(positive, "return_range"), INT32_MAX, 2LL * INT32_MAX));
    ASSERT(range_is(yyjson_mut_obj_get(a, "return_range"), 2LL * INT32_MIN, 2LL * INT32_MAX));
    ASSERT(yyjson_mut_is_true(yyjson_mut_obj_get(negative, "possible_i32_overflow")));
    ASSERT(yyjson_mut_is_true(yyjson_mut_obj_get(positive, "possible_i32_overflow")));
    ASSERT_STR_EQ(yyjson_mut_get_str(yyjson_mut_obj_get(a, "evidence")), "inferred");
    ASSERT_NULL(yyjson_mut_obj_get(a, "verdict"));
    yyjson_mut_doc_free(d);
    PASS();
}

TEST(verify_bounds_offsets_respect_guard_and_constants) {
    hv_program p = ordered_pair();
    p.blocks[0].test = (hv_pred){{0, 0}, {HV_CONST, INT32_MAX}, HV_LT};
    p.blocks[1].result = (hv_term){0, 1};
    p.blocks[2].result = (hv_term){HV_CONST, INT32_MAX};
    hv_contract c = postcondition();
    c.count = 1;
    c.requires_list[0] = (hv_pred){{0, 0}, {HV_CONST, 4}, HV_GE};
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(d);
    ASSERT(hv_describe_flow(&p, &c, d, root));
    yyjson_mut_val *a = yyjson_mut_obj_get(root, "analysis");
    yyjson_mut_val *offset = flow_block(a, 1);
    yyjson_mut_val *constant = flow_block(a, 2);
    ASSERT(parameter_is(offset, "x", 4, INT32_MAX - 1));
    ASSERT(range_is(yyjson_mut_obj_get(offset, "return_range"), 5, INT32_MAX));
    ASSERT(yyjson_mut_is_false(yyjson_mut_obj_get(offset, "possible_i32_overflow")));
    ASSERT(range_is(yyjson_mut_obj_get(constant, "return_range"), INT32_MAX, INT32_MAX));
    ASSERT_NULL(yyjson_mut_obj_get(constant, "possible_i32_overflow"));
    ASSERT(range_is(yyjson_mut_obj_get(a, "return_range"), 5, INT32_MAX));
    yyjson_mut_doc_free(d);
    PASS();
}

SUITE(verify_bounds) {
    RUN_TEST(verify_bounds_offsets_use_wide_mathematical_endpoints);
    RUN_TEST(verify_bounds_offsets_respect_guard_and_constants);
    RUN_TEST(verify_bounds_propagates_order);
    RUN_TEST(verify_bounds_strict_endpoints);
    RUN_TEST(verify_bounds_merge_out_of_order);
    RUN_TEST(verify_bounds_infeasible_predecessor);
    RUN_TEST(verify_bounds_rejects_bad_ir);
}
