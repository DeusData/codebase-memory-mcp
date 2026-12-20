/* Native scalar proofs run without a database, parser, or proof tool. */
#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/vir.h"

static hv_term param(int index) {
    return (hv_term){.var = index};
}

static hv_term number(int32_t value) {
    return (hv_term){.var = HV_CONST, .value = value};
}

static hv_pred claim(hv_term a, hv_op op, hv_term b) {
    return (hv_pred){.left = a, .right = b, .op = op};
}

static hv_program limit_function(void) {
    hv_program p = {.params = 2, .count = 3, .names = {"depth", "cap"}};
    p.blocks[0] = (hv_block){.test = claim(param(0), HV_GT, param(1)), .yes = 1, .no = 2};
    p.blocks[1] = (hv_block){.is_return = true, .result = param(1), .line = 2};
    p.blocks[2] = (hv_block){.is_return = true, .result = param(0), .line = 3};
    return p;
}

static hv_contract limit_contract(void) {
    return (hv_contract){.ensures = claim(param(HV_RESULT), HV_LE, param(1))};
}

static bool replay_as(const hv_program *p, const hv_contract *c, const char *cert, hv_verdict v) {
    hv_answer a = hv_solve(p, c, cert);
    bool ok = a.verdict == v;
    if (v == HV_UNKNOWN) {
        ok = ok && !a.certificate && a.reason[0];
    } else {
        ok = ok && a.certificate && (!cert || strcmp(a.certificate, cert) == 0);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

TEST(kernel_proves_and_refutes_clamp) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    hv_answer a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT_NOT_NULL(a.certificate);
    ASSERT(replay_as(&p, &c, a.certificate, HV_PROVEN));
    p.blocks[1].result = param(0);
    ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT(a.inputs[0] > a.inputs[1]);
    ASSERT_EQ(a.result, a.inputs[0]);
    ASSERT_EQ(a.line, 2);
    ASSERT(replay_as(&p, &c, a.certificate, HV_DISPROVEN));
    /* The concrete arguments are part of the proof. A pair of zeroes no
     * longer refutes the upper bound even though the body is unchanged. */
    char *payload = strchr(a.certificate, ':');
    ASSERT_NOT_NULL(payload);
    ASSERT_EQ(strlen(payload), 18);
    memset(payload + 2, '0', 16);
    ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

TEST(kernel_no_vacuous_proof) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    c.ensures = claim(param(HV_RESULT), HV_GE, number(0));
    ASSERT(replay_as(&p, &c, NULL, HV_DISPROVEN));
    c.count = 2;
    c.requires_list[0] = claim(param(0), HV_GE, number(0));
    c.requires_list[1] = claim(param(1), HV_GE, number(0));
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    c.requires_list[c.count++] = claim(param(1), HV_LT, number(0));
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    PASS();
}

TEST(kernel_integer_extremes) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    c.ensures = claim(param(HV_RESULT), HV_LE, number(INT32_MAX));
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    c.ensures.op = HV_LT;
    hv_answer a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT_EQ(a.result, INT32_MAX);
    ASSERT_EQ(a.inputs[0], INT32_MAX);
    ASSERT_EQ(a.inputs[1], INT32_MAX);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    c.ensures = claim(param(HV_RESULT), HV_GE, number(INT32_MIN));
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    c.requires_list[c.count++] = claim(param(0), HV_LT, number(INT32_MIN));
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    PASS();
}

TEST(kernel_disequality_split) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    c.requires_list[c.count++] = claim(param(0), HV_NE, number(0));
    c.requires_list[c.count++] = claim(param(1), HV_NE, number(0));
    c.ensures = claim(param(HV_RESULT), HV_NE, number(0));
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    c.requires_list[c.count++] = claim(param(1), HV_LE, number(0));
    c.requires_list[c.count++] = claim(param(1), HV_GE, number(0));
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    PASS();
}

TEST(kernel_malformed_model) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    p.blocks[0].yes = 0;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    p.blocks[0].yes = p.count;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    p = limit_function();
    p.blocks[0].test.left = param(HV_RESULT);
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    p = limit_function();
    c.ensures.op = (hv_op)47;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    c = limit_contract();
    c.requires_list[c.count++] = c.ensures;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    p.params = HV_PARAMS + 1;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    PASS();
}

TEST(kernel_rejects_bad_evidence) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    hv_answer a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT_NOT_NULL(a.certificate);
    size_t n = strlen(a.certificate);
    for (size_t i = 0; i < n; ++i) {
        char saved = a.certificate[i];
        a.certificate[i] = '\0';
        ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
        a.certificate[i] = '!';
        ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
        a.certificate[i] = saved;
    }
    char *extra = cbm_alloc(CBM_MEM_CLASS_OTHER, n + 2);
    ASSERT_NOT_NULL(extra);
    memcpy(extra, a.certificate, n);
    extra[n] = '0';
    extra[n + 1] = '\0';
    ASSERT(replay_as(&p, &c, extra, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, extra);
    c.ensures.op = HV_GT;
    ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

/* No producer input is used here. Return 42, ensure result == 42.
 * Split 42 != 42 into strict inequalities. Either would imply 1 <= 0. */
TEST(kernel_replays_external_derivation) {
    hv_program p = {.count = 1};
    p.blocks[0] = (hv_block){.is_return = true, .line = 1, .result = number(42)};
    hv_contract c = {.ensures = claim(param(HV_RESULT), HV_EQ, number(42))};
    const char prefix[] = "HV1"
                          "0"
                          "0100"
                          "00000001"
                          "RK0000002a"
                          "00"
                          "0RK0000002a"
                          ":P";
    char proof[100];
    snprintf(proof, sizeof(proof), "%sS00C1000C1001", prefix);
    ASSERT(replay_as(&p, &c, proof, HV_PROVEN));
    /* Valid serialization, invalid deductions. */
    const char *invalid[] = {
        "S00C1000C1000",    /* reusing a sibling premise */
        "S00C1000",         /* missing strict alternative */
        "C1000",            /* using an unsplit != as an inequality */
        "S00C1002C1001",    /* undeclared premise */
        "S00S00C1000C1001", /* repeated split */
    };
    for (size_t i = 0; i < sizeof(invalid) / sizeof(invalid[0]); i++) {
        snprintf(proof, sizeof(proof), "%s%s", prefix, invalid[i]);
        ASSERT(replay_as(&p, &c, proof, HV_UNKNOWN));
    }
    PASS();
}

static bool holds(hv_op op, int x, int y) {
    const bool truth[] = {[HV_EQ] = x == y,
                          [HV_NE] = x != y,
                          [HV_LT] = x<y, [HV_LE] = x <= y, [HV_GT] = x> y,
                          [HV_GE] = x >= y};
    return truth[op];
}

/* Exhaust all pairs of signed four-bit inputs. Compare the independent
 * finite semantics with the i32 solver restricted to the same domain. */
static hv_verdict exhaustive_verdict(hv_op cond, hv_op req, hv_op post) {
    for (int x = -8; x <= 7; x++) {
        for (int y = -8; y <= 7; y++) {
            if (!holds(req, x, y))
                continue;
            int result = holds(cond, x, y) ? y : x;
            if (!holds(post, result, y))
                return HV_DISPROVEN;
        }
    }
    return HV_PROVEN;
}

TEST(kernel_exhaustive_four_bit_domain) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    for (int i = 0; i < 2; i++) {
        c.requires_list[c.count++] = claim(param(i), HV_GE, number(-8));
        c.requires_list[c.count++] = claim(param(i), HV_LE, number(7));
    }
    c.requires_list[c.count++] = claim(param(0), HV_EQ, param(1));
    for (int branch = HV_EQ; branch <= HV_GE; branch++) {
        for (int req = HV_EQ; req <= HV_GE; req++) {
            for (int post = HV_EQ; post <= HV_GE; post++) {
                p.blocks[0].test.op = (hv_op)branch;
                c.requires_list[4].op = (hv_op)req;
                c.ensures.op = (hv_op)post;
                hv_verdict expected = exhaustive_verdict((hv_op)branch, (hv_op)req, (hv_op)post);
                ASSERT(replay_as(&p, &c, NULL, expected));
            }
        }
    }
    PASS();
}

TEST(kernel_budget_stops_exponential_cfg) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    p.count = HV_BLOCKS;
    for (int i = 0; i < p.count - 1; i++) {
        p.blocks[i] =
            (hv_block){.test = claim(param(0), HV_LE, param(1)), .yes = i + 1, .no = i + 1};
    }
    p.blocks[p.count - 1] = (hv_block){.is_return = true, .result = param(1)};
    hv_answer a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_UNKNOWN);
    ASSERT_NOT_NULL(strstr(a.reason, "budget"));
    ASSERT_NULL(a.certificate);
    PASS();
}

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
TEST(kernel_allocation_failure_stays_unknown) {
    hv_program p = limit_function();
    hv_contract c = limit_contract();
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_OTHER);
    hv_answer a = hv_solve(&p, &c, NULL);
    bool injected = cbm_mem_test_reset_realloc_failure();
    ASSERT(injected);
    ASSERT_EQ(a.verdict, HV_UNKNOWN);
    ASSERT_NULL(a.certificate);
    ASSERT_NOT_NULL(strstr(a.reason, "allocation"));
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    PASS();
}
#endif

TEST(kernel_checked_offset) {
    hv_program p = {.params = 1, .count = 1, .names = {"n"}};
    hv_block *ret = &p.blocks[0];
    ret->is_return = true;
    ret->result = (hv_term){0, 1};
    hv_contract c = {.ensures = claim(param(HV_RESULT), HV_GT, param(0))};
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    c.count = 1;
    c.requires_list[0] = claim(param(0), HV_LT, number(INT32_MAX));
    hv_answer a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT(replay_as(&p, &c, a.certificate, HV_PROVEN));
    ret->result.value = 2;
    ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    ret->result.value = 1;
    /* Remove just the first (definedness) derivation. */
    char *start = strchr(a.certificate, ':');
    ASSERT_NOT_NULL(start);
    start += 10;
    ASSERT_EQ(*start, 'C');
    char *second = strchr(start + 1, 'C');
    ASSERT_NOT_NULL(second);
    memmove(start, second, strlen(second) + 1);
    ASSERT(replay_as(&p, &c, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);

    ret->result.value = -1;
    ASSERT(replay_as(&p, &c, NULL, HV_UNKNOWN));
    c.requires_list[0] = claim(param(0), HV_GT, number(INT32_MIN));
    a = hv_solve(&p, &c, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT_EQ((int64_t)a.inputs[0] - 1, a.result);
    ASSERT(replay_as(&p, &c, a.certificate, HV_DISPROVEN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    c.ensures.op = HV_LT;
    ASSERT(replay_as(&p, &c, NULL, HV_PROVEN));
    PASS();
}

TEST(kernel_exhaustive_offsets) {
    hv_program p = {.params = 1, .count = 1, .names = {"n"}};
    p.blocks[0].is_return = true;
    hv_contract c = {.count = 2};
    c.requires_list[0] = claim(param(0), HV_GE, number(-8));
    c.requires_list[1] = claim(param(0), HV_LE, number(7));
    for (int delta = -8; delta <= 7; delta++) {
        p.blocks[0].result = (hv_term){0, delta};
        for (int k = -16; k <= 16; k++) {
            for (int eq = 0; eq <= 1; eq++) {
                c.ensures = claim(param(HV_RESULT), eq ? HV_NE : HV_LE, number(k));
                bool valid = true;
                for (int n = -8; n <= 7; n++)
                    valid &= eq ? n + delta != k : n + delta <= k;
                ASSERT(replay_as(&p, &c, NULL, valid ? HV_PROVEN : HV_DISPROVEN));
            }
        }
    }
    PASS();
}

SUITE(verify_kernel) {
    RUN_TEST(kernel_checked_offset);
    RUN_TEST(kernel_exhaustive_offsets);
    RUN_TEST(kernel_proves_and_refutes_clamp);
    RUN_TEST(kernel_no_vacuous_proof);
    RUN_TEST(kernel_integer_extremes);
    RUN_TEST(kernel_disequality_split);
    RUN_TEST(kernel_malformed_model);
    RUN_TEST(kernel_rejects_bad_evidence);
    RUN_TEST(kernel_replays_external_derivation);
    RUN_TEST(kernel_exhaustive_four_bit_domain);
    RUN_TEST(kernel_budget_stops_exponential_cfg);
#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
    RUN_TEST(kernel_allocation_failure_stays_unknown);
#endif
}
