/* Independent checks for explicit counter loops. No lowering, source
 * interpreter, or production trip-count calculation supplies the oracle. */
#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/loop.h"
#include "verify/loop_internal.h"

static hv_program counter_signature(void) {
    return (hv_program){.params = 2, .names = {"i", "bound"}};
}

static hv_induction counter_loop(hv_op guard, int32_t delta) {
    return (hv_induction){.loop = {.guard = {{0, 0}, {1, 0}, guard},
                                   .delta = delta,
                                   .guard_line = 2,
                                   .update_line = 3,
                                   .return_line = 5}};
}

static hv_contract reaches_bound(hv_op entry) {
    return (hv_contract){.count = 1,
                         .requires_list = {{{0, 0}, {1, 0}, entry}},
                         .ensures = {{HV_RESULT, 0}, {1, 0}, HV_EQ}};
}

static bool replay_matches(const hv_program *p, const hv_contract *c, const hv_induction *spec,
                           const hv_answer *solved, const hv_loop_detail *first) {
    if (!solved->certificate || !solved->certificate[0] || solved->verdict == HV_UNKNOWN)
        return false;
    hv_loop_detail fresh = {0};
    hv_answer a = hv_check_loop(p, c, spec, solved->certificate, &fresh);
    bool ok = a.verdict == solved->verdict;
    if (solved->verdict == HV_DISPROVEN) {
        ok = ok && fresh.iterations == first->iterations && a.result == solved->result;
        for (int i = 0; i < p->params; i++)
            ok = ok && a.inputs[i] == solved->inputs[i];
    }
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

static bool open_loop(const hv_program *p, const hv_contract *c, const hv_induction *spec,
                      const char *replay) {
    hv_loop_detail detail = {0};
    hv_answer a = replay ? hv_check_loop(p, c, spec, replay, &detail)
                         : hv_solve_loop(p, c, spec, NULL, &detail);
    bool ok = a.verdict == HV_UNKNOWN && !a.certificate;
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

TEST(induction_strict_signed_order) {
    hv_program p = counter_signature();
    for (int dir = -1; dir <= 1; dir += 2) {
        hv_induction spec = counter_loop(dir > 0 ? HV_LT : HV_GT, dir);
        hv_contract c = reaches_bound(dir > 0 ? HV_LE : HV_GE);
        hv_loop_detail detail = {0};
        hv_answer proof = hv_solve_loop(&p, &c, &spec, NULL, &detail);
        ASSERT_EQ(proof.verdict, HV_PROVEN);
        ASSERT(replay_matches(&p, &c, &spec, &proof, &detail));
        cbm_free(CBM_MEM_CLASS_OTHER, proof.certificate);

        /* Without the initial ordering the loop can be skipped entirely.
         * A refutation must give exactly such an input. */
        c.count = 0;
        hv_answer witness = hv_solve_loop(&p, &c, &spec, NULL, &detail);
        ASSERT_EQ(witness.verdict, HV_DISPROVEN);
        ASSERT(dir > 0 ? witness.inputs[0] > witness.inputs[1]
                       : witness.inputs[0] < witness.inputs[1]);
        ASSERT_EQ(detail.iterations, 0);
        ASSERT_EQ(witness.result, witness.inputs[0]);
        ASSERT(replay_matches(&p, &c, &spec, &witness, &detail));
        cbm_free(CBM_MEM_CLASS_OTHER, witness.certificate);
    }
    PASS();
}

TEST(induction_full_i32_distance_and_original_value) {
    hv_program p = counter_signature();
    p.params = 1;
    for (int disequal = 0; disequal <= 1; ++disequal) {
        for (int dir = -1; dir <= 1; dir += 2) {
            int32_t start = dir > 0 ? INT32_MIN : INT32_MAX;
            int32_t finish = dir > 0 ? INT32_MAX : INT32_MIN;
            hv_induction spec = counter_loop(disequal ? HV_NE : (dir > 0 ? HV_LT : HV_GT), dir);
            spec.loop.guard.right = (hv_term){HV_CONST, finish};
            hv_contract c = {.count = 1,
                             .requires_list = {{{0, 0}, {HV_CONST, start}, HV_EQ}},
                             .ensures = {{HV_RESULT, 0}, {HV_CONST, finish}, HV_EQ}};
            hv_loop_detail detail = {0};
            hv_answer a = hv_solve_loop(&p, &c, &spec, NULL, &detail);
            ASSERT_EQ(a.verdict, HV_PROVEN);
            ASSERT(replay_matches(&p, &c, &spec, &a, &detail));
            cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);

            /* In a postcondition i denotes the original argument, even though
             * it is also the counter in the guard. */
            c.ensures.right = (hv_term){0, 0};
            a = hv_solve_loop(&p, &c, &spec, NULL, &detail);
            ASSERT_EQ(a.verdict, HV_DISPROVEN);
            ASSERT_EQ(a.inputs[0], start);
            ASSERT_EQ(a.result, finish);
            ASSERT_EQ(detail.iterations, UINT64_C(4294967295));
            ASSERT(replay_matches(&p, &c, &spec, &a, &detail));
            cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
        }
    }
    PASS();
}

TEST(induction_overflow_is_open) {
    hv_program p = counter_signature();
    p.params = 1;
    for (int dir = -1; dir <= 1; dir += 2) {
        int32_t end = dir > 0 ? INT32_MAX : INT32_MIN;
        hv_induction spec = counter_loop(dir > 0 ? HV_LE : HV_GE, dir);
        spec.loop.guard.right = (hv_term){HV_CONST, end};
        hv_contract c = {.count = 1,
                         .requires_list = {{{0, 0}, {HV_CONST, end}, HV_EQ}},
                         .ensures = {{HV_RESULT, 0}, {HV_CONST, end}, HV_EQ}};
        ASSERT(open_loop(&p, &c, &spec, NULL));
        /* A strict guard alone cannot prevent an overshoot by two. */
        spec.loop.guard.op = dir > 0 ? HV_LT : HV_GT;
        spec.loop.delta = 2 * dir;
        c.requires_list[0].right.value = end - dir;
        ASSERT(open_loop(&p, &c, &spec, NULL));
    }
    PASS();
}

TEST(induction_hints_are_obligations) {
    hv_program p = counter_signature();
    hv_induction spec = counter_loop(HV_LT, 1);
    hv_contract c = reaches_bound(HV_LT);
    spec.count = 1;
    spec.hints[0] = (hv_pred){{p.params, 0}, {1, 0}, HV_LE};
    hv_loop_detail detail = {0};
    hv_answer a = hv_solve_loop(&p, &c, &spec, NULL, &detail);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT(replay_matches(&p, &c, &spec, &a, &detail));

    /* current > initial is false on entry. current == initial holds on
     * entry but does not survive even one update. Neither is an axiom. */
    spec.hints[0] = (hv_pred){{p.params, 0}, {0, 0}, HV_GT};
    ASSERT(open_loop(&p, &c, &spec, NULL));
    ASSERT(open_loop(&p, &c, &spec, a.certificate));
    spec.hints[0].op = HV_EQ;
    ASSERT(open_loop(&p, &c, &spec, NULL));
    ASSERT(open_loop(&p, &c, &spec, a.certificate));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

TEST(induction_rejects_bad_models) {
    hv_program p = counter_signature();
    hv_contract c = reaches_bound(HV_LT);
    hv_induction spec = counter_loop(HV_LT, 0);
    ASSERT(open_loop(&p, &c, &spec, NULL));
    spec.loop.delta = -1;
    ASSERT(open_loop(&p, &c, &spec, NULL));
    spec.loop.delta = 1;
    c.requires_list[c.count++] = (hv_pred){{0, 0}, {1, 0}, HV_GE};
    ASSERT(open_loop(&p, &c, &spec, NULL));
    c.count = 1;
    spec.loop.guard.right = (hv_term){0, 0};
    ASSERT(open_loop(&p, &c, &spec, NULL));
    spec = counter_loop(HV_LT, 1);
    spec.count = HV_LOOP_HINTS + 1;
    ASSERT(open_loop(&p, &c, &spec, NULL));
    spec.count = 0;
    p.count = 1;
    ASSERT(open_loop(&p, &c, &spec, NULL));
    PASS();
}

TEST(induction_rejects_edited_evidence) {
    hv_program p = counter_signature();
    hv_induction spec = counter_loop(HV_LT, 1);
    hv_contract c = reaches_bound(HV_LE);
    hv_loop_detail detail = {0};
    hv_answer a = hv_solve_loop(&p, &c, &spec, NULL, &detail);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    ASSERT_NOT_NULL(a.certificate);
    size_t len = strlen(a.certificate);
    ASSERT_GT(len, 1);
    char *copy = cbm_alloc(CBM_MEM_CLASS_OTHER, len + 2);
    ASSERT_NOT_NULL(copy);
    memcpy(copy, a.certificate, len + 1);
    copy[len - 1] = '\0';
    ASSERT(open_loop(&p, &c, &spec, copy));
    copy[len - 1] = '!';
    ASSERT(open_loop(&p, &c, &spec, copy));
    copy[len - 1] = a.certificate[len - 1];
    copy[len] = '0';
    copy[len + 1] = '\0';
    ASSERT(open_loop(&p, &c, &spec, copy));
    cbm_free(CBM_MEM_CLASS_OTHER, copy);
    spec.loop.delta = 2;
    ASSERT(open_loop(&p, &c, &spec, a.certificate));
    spec.loop.delta = 1;
    c.ensures.op = HV_NE;
    ASSERT(open_loop(&p, &c, &spec, a.certificate));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

/* Direct execution over [-2,2] reaches an exit in at most five iterations
 * for each case below. No use of floor, ceiling, distance or a solver. */
static bool guard_holds(hv_op op, int i, int bound) {
    switch (op) {
    case HV_NE:
        return i != bound;
    case HV_LT:
        return i < bound;
    case HV_LE:
        return i <= bound;
    case HV_GT:
        return i > bound;
    case HV_GE:
        return i >= bound;
    default:
        return false;
    }
}

static bool agrees_with_execution(const hv_program *p, hv_op op, int step, int start, int bound) {
    hv_induction spec = counter_loop(op, step);
    hv_contract c = {
        .count = 2,
        .requires_list = {{{0, 0}, {HV_CONST, start}, HV_EQ}, {{1, 0}, {HV_CONST, bound}, HV_EQ}},
        .ensures = {{HV_RESULT, 0}, {1, 0}, HV_EQ}};
    int value = start;
    uint64_t trips = 0;
    while (guard_holds(op, value, bound)) {
        if (++trips > 5)
            return false;
        value += step;
    }
    hv_loop_detail detail = {0};
    hv_answer a = hv_solve_loop(p, &c, &spec, NULL, &detail);
    bool unit = step == 1 || step == -1;
    bool ok;
    if (a.verdict == HV_UNKNOWN) {
        ok = !unit && !a.certificate;
    } else {
        ok = a.verdict == (value == bound ? HV_PROVEN : HV_DISPROVEN) &&
             replay_matches(p, &c, &spec, &a, &detail);
        if (a.verdict == HV_DISPROVEN)
            ok = ok && a.inputs[0] == start && a.inputs[1] == bound && a.result == value &&
                 detail.iterations == trips;
    }
    if (!ok)
        printf("guard=%d step=%d initial=%d bound=%d expected=%d trips=%llu verdict=%d reason=%s\n",
               (int)op, step, start, bound, value, (unsigned long long)trips, (int)a.verdict,
               a.reason);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

TEST(induction_rejects_wrong_side_witness) {
    hv_program p = counter_signature();
    hv_contract c = reaches_bound(HV_LE);
    c.count = 0;
    hv_induction spec = counter_loop(HV_NE, 1);
    hv_buffer header = {0};
    ASSERT_NULL(hv_bind_induction(&header, &p, &c, &spec));
    /* A zero-trip refutation would return 1, but 1 != 0 still holds. */
    char proof[512];
    snprintf(proof, sizeof(proof), "%sD0000000100000000", header.data);
    cbm_free(CBM_MEM_CLASS_OTHER, header.data);
    ASSERT(open_loop(&p, &c, &spec, proof));
    PASS();
}

TEST(induction_disequality) {
    hv_program p = counter_signature();
    for (int dir = -1; dir <= 1; dir += 2) {
        hv_induction spec = counter_loop(HV_NE, dir);
        hv_contract c = reaches_bound(dir > 0 ? HV_LE : HV_GE);
        hv_loop_detail detail = {0};
        hv_answer proof = hv_solve_loop(&p, &c, &spec, NULL, &detail);
        ASSERT_EQ(proof.verdict, HV_PROVEN);
        ASSERT(replay_matches(&p, &c, &spec, &proof, &detail));
        spec.loop.guard.op = dir > 0 ? HV_LT : HV_GT;
        ASSERT(open_loop(&p, &c, &spec, proof.certificate));
        spec.loop.guard.op = HV_NE;
        c.count = 0;
        ASSERT(open_loop(&p, &c, &spec, proof.certificate));
        cbm_free(CBM_MEM_CLASS_OTHER, proof.certificate);
        ASSERT(open_loop(&p, &c, &spec, NULL));
        c = reaches_bound(dir > 0 ? HV_GT : HV_LT);
        ASSERT(open_loop(&p, &c, &spec, NULL));
        c = reaches_bound(dir > 0 ? HV_LT : HV_GT);
        spec.loop.delta = 2 * dir;
        ASSERT(open_loop(&p, &c, &spec, NULL));
        for (int start = -2; start <= 2; ++start)
            for (int bound = -2; bound <= 2; ++bound)
                if ((bound - start) * dir >= 0)
                    ASSERT(agrees_with_execution(&p, HV_NE, dir, start, bound));
    }
    PASS();
}

TEST(induction_small_domain_oracle) {
    hv_program p = counter_signature();
    const hv_op guards[] = {HV_LT, HV_LE, HV_GT, HV_GE};
    for (size_t k = 0; k < sizeof(guards) / sizeof(guards[0]); k++) {
        for (int magnitude = 1; magnitude <= 3; magnitude++) {
            int step = k < 2 ? magnitude : -magnitude;
            for (int start = -2; start <= 2; start++)
                for (int bound = -2; bound <= 2; bound++)
                    ASSERT(agrees_with_execution(&p, guards[k], step, start, bound));
        }
    }
    PASS();
}

SUITE(verify_induction) {
    RUN_TEST(induction_rejects_wrong_side_witness);
    RUN_TEST(induction_disequality);
    RUN_TEST(induction_strict_signed_order);
    RUN_TEST(induction_full_i32_distance_and_original_value);
    RUN_TEST(induction_overflow_is_open);
    RUN_TEST(induction_hints_are_obligations);
    RUN_TEST(induction_rejects_bad_models);
    RUN_TEST(induction_rejects_edited_evidence);
    RUN_TEST(induction_small_domain_oracle);
}
