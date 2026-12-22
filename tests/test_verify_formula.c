/* K2 Boolean contracts. Test the typed request directly, independently of
 * parser rewrites and the public source envelope. */
#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/formula.h"

static const hv_term x = {.var = 0}, y = {.var = 1}, result = {.var = HV_RESULT};

static hv_term number(int32_t value) {
    return (hv_term){HV_CONST, value};
}

static hv_clause atom(hv_term a, hv_op op, hv_term b) {
    return (hv_clause){.count = 1, .atoms = {{a, b, op}}};
}

static hv_program identity(void) {
    hv_program p = {.params = 1, .names = {"x"}, .count = 1};
    p.blocks[0] = (hv_block){.is_return = true, .line = 5, .result = x};
    return p;
}

static hv_program minimum(void) {
    hv_program p = {.params = 2, .names = {"x", "y"}, .count = 3};
    p.blocks[0] = (hv_block){.test = {x, y, HV_GT}, .line = 1, .yes = 1, .no = 2};
    p.blocks[1] = (hv_block){.is_return = true, .result = y, .line = 2};
    p.blocks[2] = (hv_block){.is_return = true, .result = x, .line = 4};
    return p;
}

static bool replay_as(const hv_program *p, const hv_formula *f, const char *cert, hv_verdict v) {
    hv_answer a = hv_check_formula(p, f, cert);
    bool ok = a.verdict == v &&
              (v == HV_UNKNOWN ? !a.certificate && a.reason[0]
                               : cert && a.certificate && strcmp(a.certificate, cert) == 0);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

static bool solves(const hv_program *p, const hv_formula *f, hv_verdict v) {
    hv_answer a = hv_solve_formula(p, f, NULL);
    bool ok = a.verdict == v &&
              (v == HV_UNKNOWN ? !a.certificate && a.reason[0] : replay_as(p, f, a.certificate, v));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

TEST(formula_both_paths_every_clause) {
    hv_program p = minimum();
    hv_formula f = {0};
    f.pre.clauses[f.pre.count++] = atom(x, HV_LT, y);
    f.pre.clauses[f.pre.count++] = atom(y, HV_LT, x);
    /* result <= x && result <= y && (result == x || result == y) */
    f.bad.clauses[f.bad.count++] = atom(result, HV_GT, x);
    f.bad.clauses[f.bad.count++] = atom(y, HV_LT, result);
    f.bad.clauses[f.bad.count++] =
        (hv_clause){.count = 2, .atoms = {{result, x, HV_NE}, {y, result, HV_NE}}};
    hv_answer a = hv_solve_formula(&p, &f, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT_NOT_NULL(a.certificate);
    ASSERT(strncmp(a.certificate, "HF1", 3) == 0);
    ASSERT(replay_as(&p, &f, a.certificate, HV_PROVEN));
    /* Only the last bad clause can now hold, only on the second pre clause. */
    f.bad.clauses[2].atoms[1].op = HV_EQ;
    ASSERT(replay_as(&p, &f, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    a = hv_solve_formula(&p, &f, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT(a.inputs[0] > a.inputs[1]);
    ASSERT_EQ(a.result, a.inputs[1]);
    ASSERT_EQ(a.line, 2);
    ASSERT(replay_as(&p, &f, a.certificate, HV_DISPROVEN));
    char *payload = strchr(a.certificate, ':');
    ASSERT_NOT_NULL(payload);
    ASSERT_EQ(strlen(payload), 18);
    /* A legal but satisfying input y=1, x=0 cannot establish refutation. */
    memcpy(payload + 2, "0000000000000001", 16);
    ASSERT(replay_as(&p, &f, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

TEST(formula_constants_and_nonvacuity) {
    hv_program p = identity();
    hv_formula f = {0};
    ASSERT(solves(&p, &f, HV_UNKNOWN)); /* false pre, true post */
    f.pre.clauses[f.pre.count++] = atom(x, HV_NE, x);
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.pre.clauses[f.pre.count++] = atom(x, HV_EQ, number(7));
    ASSERT(solves(&p, &f, HV_PROVEN));
    f.bad.count = 1; /* empty bad conjunction means false post */
    ASSERT(solves(&p, &f, HV_DISPROVEN));
    f.bad.clauses[0] = atom(result, HV_NE, number(7));
    ASSERT(solves(&p, &f, HV_PROVEN));
    f.pre.clauses[f.pre.count++] = (hv_clause){0}; /* true pre */
    ASSERT(solves(&p, &f, HV_DISPROVEN));
    p.params = 0;
    p.blocks[0].result = number(-1);
    f = (hv_formula){.pre.count = 1, .bad.count = 1};
    f.bad.clauses[0] = atom(number(-1), HV_NE, result);
    ASSERT(solves(&p, &f, HV_PROVEN));
    f.bad.clauses[0].atoms[0].op = HV_EQ;
    ASSERT(solves(&p, &f, HV_DISPROVEN));
    PASS();
}

TEST(formula_totality_for_proofs_and_refutations) {
    hv_program p = identity();
    p.blocks[0].result.value = 1;
    hv_formula f = {0};
    f.pre.clauses[f.pre.count++] = atom(x, HV_EQ, number(0));
    f.pre.clauses[f.pre.count++] = atom(x, HV_EQ, number(INT32_MAX - 1));
    ASSERT(solves(&p, &f, HV_PROVEN)); /* true post still needs safety */
    f.bad.clauses[f.bad.count++] = atom(result, HV_GT, x);
    hv_answer a = hv_solve_formula(&p, &f, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT(replay_as(&p, &f, a.certificate, HV_DISPROVEN));
    char *payload = strchr(a.certificate, ':');
    ASSERT_NOT_NULL(payload);
    ASSERT(strlen(payload) > 10);
    payload[10] = 0; /* keep concrete witness but omit all universal safety checks */
    ASSERT(replay_as(&p, &f, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    f.pre.clauses[1].atoms[0].right = number(INT32_MAX);
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.bad.count = 0;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    p.blocks[0].result.value = -1;
    f.pre.clauses[1].atoms[0].right = number(INT32_MIN);
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.pre.clauses[1].atoms[0].right = number(INT32_MIN + 1);
    f.bad.clauses[f.bad.count++] =
        (hv_clause){.count = 2, .atoms = {{x, result, HV_LE}, {result, result, HV_EQ}}};
    ASSERT(solves(&p, &f, HV_PROVEN));
    PASS();
}

TEST(formula_exact_binding_and_complete_derivation) {
    hv_program p = identity();
    hv_formula f = {0};
    f.pre.clauses[f.pre.count++] = atom(x, HV_EQ, number(0));
    f.pre.clauses[f.pre.count++] = atom(x, HV_EQ, number(1));
    f.bad.clauses[f.bad.count++] = atom(result, HV_GT, number(1));
    f.bad.clauses[f.bad.count++] = atom(result, HV_LT, number(0));
    hv_answer a = hv_solve_formula(&p, &f, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT_NOT_NULL(a.certificate);
    char *proof = a.certificate;
    ASSERT(replay_as(&p, &f, proof, HV_PROVEN));
    hv_answer via_solver = hv_solve_formula(&p, &f, proof);
    ASSERT_EQ(via_solver.verdict, HV_PROVEN);
    ASSERT_EQ(via_solver.steps, a.steps);
    cbm_free(CBM_MEM_CLASS_OTHER, via_solver.certificate);
    p.names[0][0] = 'n';
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    p = identity();
    p.blocks[0].line++;
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    p = identity();
    p.blocks[0].result = number(0);
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    p = identity();
    f.pre.clauses[1].atoms[0].right = number(2);
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    f.pre.clauses[1].atoms[0].right = number(1);
    f.bad.count--;
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    f.bad.count++;
    char *body = strchr(proof, ':');
    ASSERT_NOT_NULL(body);
    ASSERT_EQ(body[1], 'P');
    /* Four independent, unsplit contradictions required, not just the first
     * post clause of the first pre case. */
    int count = 0;
    for (char *s = body + 10; *s; s++)
        if (*s == 'C')
            count++;
    ASSERT_EQ(count, 4);
    memset(body + 2, 'f', 8); /* -1 satisfies neither pre clause */
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    memset(body + 2, '0', 8);
    ASSERT(replay_as(&p, &f, proof, HV_PROVEN));
    char *last = strrchr(body, 'C');
    ASSERT_NOT_NULL(last);
    *last = '\0';
    ASSERT(replay_as(&p, &f, proof, HV_UNKNOWN));
    via_solver = hv_solve_formula(&p, &f, proof);
    ASSERT_EQ(via_solver.verdict, HV_UNKNOWN);
    ASSERT_NULL(via_solver.certificate);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

TEST(formula_invalid_model_and_dnf) {
    hv_program p = minimum();
    hv_formula f = {.pre.count = 1, .bad.count = 1};
    f.bad.clauses[0] = atom(result, HV_GT, x);
    ASSERT(solves(&p, &f, HV_PROVEN));
    ASSERT(solves(NULL, &f, HV_UNKNOWN));
    ASSERT(solves(&p, NULL, HV_UNKNOWN));
    ASSERT(replay_as(&p, &f, NULL, HV_UNKNOWN));
    p.blocks[0].no = 0;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    p = minimum();
    p.names[1][0] = 'x';
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    p = minimum();
    memset(p.names[1], 'x', HV_NAME);
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    p = minimum();
    f.pre.count = -1;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.pre.count = HV_CLAUSES + 1;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.pre.count = 1;
    f.pre.clauses[0] = atom(result, HV_GE, number(0));
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.pre.clauses[0] = (hv_clause){0};
    f.bad.clauses[0].count = HV_REQUIRES + 1;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.bad.clauses[0].count = 1;
    f.bad.clauses[0].atoms[0].left.value = 1;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.bad.clauses[0].atoms[0].left = (hv_term){.var = HV_PARAMS};
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    f.bad.clauses[0].atoms[0].left = result;
    f.bad.clauses[0].atoms[0].op = (hv_op)99;
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    PASS();
}

TEST(formula_capacity_and_budget) {
    hv_program p = identity();
    hv_formula f = {.pre.count = HV_CLAUSES, .bad.count = HV_CLAUSES};
    for (int i = 0; i < HV_CLAUSES; i++) {
        hv_clause *pre = &f.pre.clauses[i], *bad = &f.bad.clauses[i];
        for (int j = 0; j < HV_REQUIRES; j++) {
            pre->atoms[pre->count++] = (hv_pred){x, number(i + j), HV_LE};
            bad->atoms[bad->count++] = (hv_pred){result, x, HV_GT};
        }
    }
    ASSERT(solves(&p, &f, HV_PROVEN));
    p.count = HV_BLOCKS;
    for (int i = 0; i < HV_BLOCKS - 1; i++)
        p.blocks[i] = (hv_block){.test = {x, x, HV_EQ}, .yes = i + 1, .no = i + 1};
    p.blocks[HV_BLOCKS - 1] = (hv_block){.is_return = true, .result = x};
    ASSERT(solves(&p, &f, HV_UNKNOWN));
    PASS();
}

/* Compare all x,y in [-2,2] against min(x,y)+delta. Both entry cases,
 * holes and both atoms of each bad conjunction are significant. */
TEST(formula_small_domain_oracle) {
    hv_program p = minimum();
    hv_formula f = {.pre.count = 2, .bad.count = 2};
    for (int i = 0; i < 2; i++) {
        hv_clause *q = &f.pre.clauses[i];
        q->atoms[q->count++] = (hv_pred){x, number(-2), HV_GE};
        q->atoms[q->count++] = (hv_pred){x, number(2), HV_LE};
        q->atoms[q->count++] = (hv_pred){y, number(-2), HV_GE};
        q->atoms[q->count++] = (hv_pred){y, number(2), HV_LE};
        q->atoms[q->count++] = (hv_pred){x, y, i ? HV_GT : HV_LE};
        q->atoms[q->count++] = (hv_pred){i ? x : y, number(0), HV_NE};
    }
    for (int delta = -2; delta <= 2; delta++) {
        p.blocks[1].result.value = delta;
        p.blocks[2].result.value = delta;
        for (int lo = -4; lo <= 4; lo++)
            for (int hi = -4; hi <= 4; hi++) {
                f.bad.clauses[0] =
                    (hv_clause){.count = 2, .atoms = {{result, number(lo), HV_LT}, {x, y, HV_LE}}};
                f.bad.clauses[1] =
                    (hv_clause){.count = 2, .atoms = {{number(hi), result, HV_LT}, {x, y, HV_GT}}};
                bool valid = true;
                for (int i = -2; i <= 2; i++)
                    for (int j = -2; j <= 2; j++) {
                        if ((i <= j && j == 0) || (i > j && i == 0))
                            continue;
                        int out = (i < j ? i : j) + delta;
                        if ((i <= j && out < lo) || (i > j && out > hi))
                            valid = false;
                    }
                ASSERT(solves(&p, &f, valid ? HV_PROVEN : HV_DISPROVEN));
            }
    }
    PASS();
}

/* Independent HF1 artifact. The bad condition result < x becomes x < x
 * at the sole return. Premise two, forward (004), contradicts itself. */
TEST(formula_external_derivation) {
    hv_program p = identity();
    hv_formula f = {.pre.count = 1, .bad.count = 1};
    f.bad.clauses[0] = atom(result, HV_LT, x);
    const char cert[] = "HF11"
                        "0178"
                        "0100"
                        "00000005R0"
                        "0100"
                        "01012R0"
                        ":P00000000C1004";
    ASSERT(replay_as(&p, &f, cert, HV_PROVEN));
    char edited[sizeof(cert) + 1];
    memcpy(edited, cert, sizeof(cert));
    edited[sizeof(cert) - 2] = '5'; /* wrong direction */
    ASSERT(replay_as(&p, &f, edited, HV_UNKNOWN));
    memcpy(edited, cert, sizeof(cert));
    edited[sizeof(cert) - 1] = '0';
    edited[sizeof(cert)] = 0;
    ASSERT(replay_as(&p, &f, edited, HV_UNKNOWN));
    f.bad.clauses[0] = atom(x, HV_LT, result);
    ASSERT(replay_as(&p, &f, cert, HV_UNKNOWN));
    PASS();
}

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
TEST(formula_allocation_failure_stays_unknown) {
    hv_program p = identity();
    hv_formula f = {.pre.count = 1};
    ASSERT(solves(&p, &f, HV_PROVEN));
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_OTHER);
    hv_answer a = hv_solve_formula(&p, &f, NULL);
    bool injected = cbm_mem_test_reset_realloc_failure();
    ASSERT(injected);
    ASSERT_EQ(a.verdict, HV_UNKNOWN);
    ASSERT_NULL(a.certificate);
    ASSERT_NOT_NULL(strstr(a.reason, "allocation"));
    ASSERT(solves(&p, &f, HV_PROVEN));
    PASS();
}
#endif

SUITE(verify_formula) {
    RUN_TEST(formula_external_derivation);
#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
    RUN_TEST(formula_allocation_failure_stays_unknown);
#endif
    RUN_TEST(formula_both_paths_every_clause);
    RUN_TEST(formula_constants_and_nonvacuity);
    RUN_TEST(formula_totality_for_proofs_and_refutations);
    RUN_TEST(formula_exact_binding_and_complete_derivation);
    RUN_TEST(formula_invalid_model_and_dnf);
    RUN_TEST(formula_capacity_and_budget);
    RUN_TEST(formula_small_domain_oracle);
}
