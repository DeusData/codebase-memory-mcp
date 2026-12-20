/* K4 arithmetic and standalone replay. No parser or host-language compiler
 * participates in the oracle. */
#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/word.h"

static const hv_program signature = {.params = 1, .names = {"x"}};
static const hv_term input = {.var = 0};
static const hv_term result = {.var = HV_RESULT};

static hv_term literal(int32_t n) {
    return (hv_term){HV_CONST, n};
}

static hv_contract specified(int32_t x, int32_t y) {
    return (hv_contract){.count = 1,
                         .requires_list = {{input, literal(x), HV_EQ}},
                         .ensures = {result, literal(y), HV_EQ}};
}

static bool replay_as(const hv_program *p, const hv_contract *c, const hv_word *w, const char *cert,
                      hv_verdict v) {
    hv_answer a = hv_check_word(p, c, w, cert);
    bool ok = a.verdict == v &&
              (v == HV_UNKNOWN ? !a.certificate && a.reason[0]
                               : cert && a.certificate && strcmp(a.certificate, cert) == 0);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

static bool solves(const hv_program *p, const hv_contract *c, const hv_word *w, hv_verdict v) {
    hv_answer a = hv_solve_word(p, c, w, NULL);
    bool ok = a.verdict == v && (v == HV_UNKNOWN ? !a.certificate && a.reason[0]
                                                 : replay_as(p, c, w, a.certificate, v));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return ok;
}

static bool exact(hv_word w, int32_t x, int32_t y, hv_verdict v) {
    hv_contract c = specified(x, y);
    return solves(&signature, &c, &w, v);
}

/* Independent complete four-bit oracle. Compute the mathematical value using
 * small ints, explicitly normalize unsigned remainders and decode signed bits. */
static bool oracle(hv_word w, int x, int y, int *out) {
    hv_word_op op = w.op;
    bool sign = w.is_signed;
    bool promote = w.mode == HV_WORD_C;
    bool rust = w.mode == HV_WORD_RUST;
    bool modular = w.mode == HV_WORD_WRAP || (!sign && !rust);
    int z;
    switch (op) {
    case HV_ADD:
        z = x + y;
        break;
    case HV_SUB:
        z = x - y;
        break;
    case HV_MUL:
        z = x * y;
        break;
    case HV_DIV:
    case HV_REM:
        if (!y || (x == -8 && y == -1 && !promote))
            return false;
        z = op == HV_DIV ? x / y : x % y;
        break;
    case HV_AND:
        z = (x + 16) & (y + 16);
        break;
    case HV_OR:
        z = (x + 16) | (y + 16);
        break;
    case HV_XOR:
        z = (x + 16) ^ (y + 16);
        break;
    case HV_SHL:
    case HV_SHR: {
        if (y < 0 || (!promote && y >= 4) || (x < 0 && !rust))
            return false;
        if (op == HV_SHL && rust)
            modular = true;
        z = x;
        for (int i = 0; i < y; i++) {
            if (op == HV_SHL)
                z *= 2;
            else
                z = z < 0 ? (z - 1) / 2 : z / 2;
        }
        break;
    }
    default:
        return false;
    }
    if (modular || (op >= HV_AND && op <= HV_XOR)) {
        z = (z % 16 + 16) % 16;
        if (sign && z >= 8)
            z -= 16;
    }
    *out = z;
    return sign ? z >= -8 && z <= 7 : z >= 0 && z <= 15;
}

TEST(word_all_four_bit_inputs_and_operands) {
    for (int mode = HV_WORD_CHECKED; mode <= HV_WORD_WRAP; mode++) {
        for (int s = 0; s < 2; s++) {
            int lo = s ? -8 : 0;
            for (int op = HV_ADD; op <= (mode == HV_WORD_WRAP ? HV_MUL : HV_SHR); op++) {
                for (int y = lo; y < lo + 16; y++) {
                    hv_word w = {.width = 4,
                                 .mode = (hv_word_mode)mode,
                                 .is_signed = s != 0,
                                 .op = (hv_word_op)op,
                                 .operand = y,
                                 .line = 2};
                    for (int x = lo; x < lo + 16; x++) {
                        int z = 0;
                        bool defined = oracle(w, x, y, &z);
                        ASSERT(exact(w, x, z, defined ? HV_PROVEN : HV_UNKNOWN));
                        if (defined)
                            ASSERT(exact(w, x, z + 1, HV_DISPROVEN));
                    }
                }
            }
        }
    }
    PASS();
}

TEST(word_complete_domain_and_witness) {
    hv_word w = {.width = 16, .op = HV_ADD, .operand = 1, .line = 3};
    hv_contract c = {.ensures = {result, input, HV_GT}};
    hv_answer a = hv_solve_word(&signature, &c, &w, NULL);
    ASSERT_EQ(a.verdict, HV_DISPROVEN);
    ASSERT_EQ(a.inputs[0], 65535);
    ASSERT_EQ(a.line, 3);
    ASSERT_EQ(a.result, 0);
    ASSERT_EQ(a.steps, 65536);
    ASSERT_NOT_NULL(a.certificate);
    hv_answer b = hv_check_word(&signature, &c, &w, a.certificate);
    ASSERT_EQ(b.verdict, HV_DISPROVEN);
    ASSERT_EQ(b.inputs[0], 65535);
    ASSERT_EQ(b.result, 0);
    ASSERT_EQ(b.steps, a.steps);
    ASSERT_NOT_NULL(b.certificate);
    ASSERT(strcmp(a.certificate, b.certificate) == 0);
    cbm_free(CBM_MEM_CLASS_OTHER, b.certificate);
    /* Changing just the explicit counterexample is rejected. */
    size_t n = strlen(a.certificate);
    ASSERT(n > 16);
    a.certificate[n - 1] = '1';
    ASSERT(replay_as(&signature, &c, &w, a.certificate, HV_UNKNOWN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    c.requires_list[c.count++] = (hv_pred){input, literal(65535), HV_NE};
    ASSERT(solves(&signature, &c, &w, HV_PROVEN));
    PASS();
}

TEST(word_evidence_bound_to_each_field) {
    hv_word w = {.width = 8, .op = HV_XOR, .operand = 3, .line = 4};
    hv_contract c = specified(1, 2);
    hv_answer a = hv_solve_word(&signature, &c, &w, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    char *proof = a.certificate;
    ASSERT_NOT_NULL(proof);
    ASSERT(strncmp(proof, "HW1", 3) == 0);
    hv_program p = signature;
    p.names[0][0] = 'y';
    ASSERT(replay_as(&p, &c, &w, proof, HV_UNKNOWN));
    hv_contract other = c;
    other.requires_list[0].op = HV_NE;
    ASSERT(replay_as(&signature, &other, &w, proof, HV_UNKNOWN));
    other = c;
    other.ensures.op = HV_GE;
    ASSERT(replay_as(&signature, &other, &w, proof, HV_UNKNOWN));
    hv_word variants[] = {w, w, w, w, w, w};
    variants[0].op = HV_OR;
    variants[1].width = 16;
    variants[2].operand = 1;
    variants[3].line++;
    variants[4].is_signed = true;
    variants[5].mode = HV_WORD_RUST;
    for (size_t i = 0; i < sizeof(variants) / sizeof(*variants); i++)
        ASSERT(replay_as(&signature, &c, &variants[i], proof, HV_UNKNOWN));
    /* Mutate every byte, truncate at every position and append extra data. */
    size_t n = strlen(proof);
    char extended[512];
    ASSERT(n + 2 <= sizeof(extended));
    for (size_t i = 0; i < n; i++) {
        char ch = proof[i];
        proof[i] = ch == '0' ? '1' : '0';
        ASSERT(replay_as(&signature, &c, &w, proof, HV_UNKNOWN));
        proof[i] = '\0';
        ASSERT(replay_as(&signature, &c, &w, proof, HV_UNKNOWN));
        proof[i] = ch;
    }
    snprintf(extended, sizeof(extended), "%sP", proof);
    ASSERT(replay_as(&signature, &c, &w, extended, HV_UNKNOWN));
    ASSERT(replay_as(&signature, &c, &w, NULL, HV_UNKNOWN));
    ASSERT(replay_as(&signature, &c, &w, proof, HV_PROVEN));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    PASS();
}

TEST(word_partiality_and_narrowing) {
    hv_word w = {.width = 8, .op = HV_ADD, .operand = 1, .is_signed = true, .line = 1};
    hv_contract c = {.ensures = {result, input, HV_LT}};
    /* Forge all rows by reducing the final overflowing result modulo 256.
     * Earlier valid violating rows do not entitle the checker to stop. */
    hv_buffer b = {0};
    hv_word_range limits;
    ASSERT(!hv_bind_word(&b, &signature, &c, &w, &limits));
    for (int x = -128; x <= 127; x++)
        ASSERT(hv_emit_hex(&b, (uint32_t)(x + 1), 2));
    ASSERT(hv_emit(&b, 'D') && hv_emit_hex(&b, (uint32_t)-128, 8) &&
           hv_emit_hex(&b, (uint32_t)-127, 8));
    hv_answer forged = hv_check_word(&signature, &c, &w, b.data);
    ASSERT_EQ(forged.verdict, HV_UNKNOWN);
    ASSERT(strstr(forged.reason, "undefined word certificate row"));
    cbm_free(CBM_MEM_CLASS_OTHER, b.data);
    /* Even an immediate counterexample cannot mask overflow at the last input. */
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.requires_list[c.count++] = (hv_pred){input, literal(127), HV_LT};
    ASSERT(solves(&signature, &c, &w, HV_DISPROVEN));
    c.requires_list[c.count++] = (hv_pred){input, literal(127), HV_GE};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c = specified(10, 11);
    c.requires_list[c.count++] = (hv_pred){input, literal(10), HV_NE};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.requires_list[1] = (hv_pred){input, input, HV_NE};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    ASSERT(exact(w, 128, 129, HV_UNKNOWN));
    ASSERT(exact(w, -129, -128, HV_UNKNOWN));
    PASS();
}

TEST(word_i32_extremes_and_budget) {
    hv_word w = {.width = 32, .op = HV_ADD, .operand = 1, .is_signed = true, .line = 9};
    hv_contract c = {.ensures = {result, input, HV_GT}};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.requires_list[c.count++] = (hv_pred){literal(INT32_MAX), input, HV_GT};
    c.requires_list[c.count++] = (hv_pred){literal(INT32_MAX - 65537), input, HV_LE};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.requires_list[1].op = HV_LT;
    ASSERT(solves(&signature, &c, &w, HV_PROVEN));
    c.requires_list[0] = (hv_pred){input, literal(INT32_MAX), HV_GT};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.requires_list[0] = (hv_pred){input, literal(INT32_MIN), HV_LT};
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    ASSERT(exact(w, INT32_MAX, 0, HV_UNKNOWN));
    ASSERT(exact(w, INT32_MIN, INT32_MIN + 1, HV_PROVEN));
    w.operand = -1;
    w.op = HV_DIV;
    ASSERT(exact(w, INT32_MIN, INT32_MIN, HV_UNKNOWN));
    w.op = HV_REM;
    ASSERT(exact(w, INT32_MIN, 0, HV_UNKNOWN));
    w.op = HV_MUL;
    w.operand = INT32_MIN;
    ASSERT(exact(w, INT32_MIN, 0, HV_UNKNOWN));
    w.mode = HV_WORD_WRAP;
    ASSERT(exact(w, INT32_MIN, 0, HV_PROVEN));
    PASS();
}

TEST(word_c_promotions_and_rust_checked_arithmetic) {
    hv_word w = {.width = 16, .op = HV_MUL, .operand = 65535, .line = 1, .mode = HV_WORD_C};
    ASSERT(exact(w, 65535, 1, HV_UNKNOWN)); /* exceeds promoted INT_MAX */
    ASSERT(exact(w, 2, 65534, HV_PROVEN));
    w.mode = HV_WORD_RUST;
    ASSERT(exact(w, 2, 65534, HV_UNKNOWN));
    w.mode = HV_WORD_WRAP;
    ASSERT(exact(w, 65535, 1, HV_PROVEN));
    w = (hv_word){
        .width = 8, .op = HV_REM, .is_signed = true, .operand = -1, .line = 1, .mode = HV_WORD_C};
    ASSERT(exact(w, -128, 0, HV_PROVEN)); /* int promotion */
    w.mode = HV_WORD_RUST;
    ASSERT(exact(w, -128, 0, HV_UNKNOWN));
    w.operand = 0;
    ASSERT(exact(w, 8, 0, HV_UNKNOWN));
    w.op = HV_DIV;
    ASSERT(exact(w, 8, 0, HV_UNKNOWN));
    w.operand = 3;
    ASSERT(exact(w, -8, -2, HV_PROVEN));
    w.op = HV_REM;
    ASSERT(exact(w, -8, -2, HV_PROVEN));
    w.mode = HV_WORD_C;
    w.op = HV_ADD;
    w.operand = 128;
    ASSERT(exact(w, -128, 0, HV_PROVEN));
    ASSERT(exact(w, 0, 0, HV_UNKNOWN));
    PASS();
}

TEST(word_shift_modes) {
    hv_word w = {.width = 8, .op = HV_SHL, .operand = 8, .line = 1, .mode = HV_WORD_C};
    ASSERT(exact(w, 255, 0, HV_PROVEN));
    w.operand = 31;
    ASSERT(exact(w, 1, 0, HV_UNKNOWN));
    w.operand = 32;
    ASSERT(exact(w, 0, 0, HV_UNKNOWN));
    w.is_signed = true;
    w.operand = 0;
    ASSERT(exact(w, -1, -1, HV_UNKNOWN));
    w.mode = HV_WORD_RUST;
    w.operand = 1;
    ASSERT(exact(w, -128, 0, HV_PROVEN));
    ASSERT(exact(w, 64, -128, HV_PROVEN));
    w.op = HV_SHR;
    ASSERT(exact(w, -3, -2, HV_PROVEN));
    w.operand = 8;
    ASSERT(exact(w, 0, 0, HV_UNKNOWN));
    w.operand = -1;
    ASSERT(exact(w, 0, 0, HV_UNKNOWN));
    w.mode = HV_WORD_C;
    w.operand = 1;
    ASSERT(exact(w, -2, -1, HV_UNKNOWN));
    w.mode = HV_WORD_RUST;
    w.width = 32;
    w.operand = 31;
    ASSERT(exact(w, INT32_MIN, -1, HV_PROVEN));
    w.op = HV_SHL;
    ASSERT(exact(w, -1, INT32_MIN, HV_PROVEN));
    PASS();
}

TEST(word_rejects_malformed_requests) {
    hv_word w = {.width = 8, .op = HV_ADD, .operand = 1, .line = 2};
    hv_contract c = specified(0, 1);
    hv_program p = signature;
    ASSERT(solves(&p, &c, &w, HV_PROVEN));
    ASSERT(solves(NULL, &c, &w, HV_UNKNOWN));
    ASSERT(solves(&p, NULL, &w, HV_UNKNOWN));
    ASSERT(solves(&p, &c, NULL, HV_UNKNOWN));
    p.params = 2;
    ASSERT(solves(&p, &c, &w, HV_UNKNOWN));
    p = signature;
    p.count = 1;
    ASSERT(solves(&p, &c, &w, HV_UNKNOWN));
    p = signature;
    memset(p.names[0], 'a', HV_NAME);
    ASSERT(solves(&p, &c, &w, HV_UNKNOWN));
    hv_word invalid[] = {w, w, w, w, w, w, w, w};
    invalid[0].width = 0;
    invalid[1].width = 32; /* unsigned outside i32 */
    invalid[2].op = (hv_word_op)100;
    invalid[3].mode = (hv_word_mode)100;
    invalid[4].operand = INT64_MIN;
    invalid[5].operand = INT64_MAX;
    invalid[6].mode = HV_WORD_WRAP;
    invalid[6].op = HV_DIV;
    invalid[7].operand = -1;
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); i++)
        ASSERT(solves(&signature, &c, &invalid[i], HV_UNKNOWN));
    c.requires_list[0].left = result;
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c = specified(0, 1);
    c.ensures.left.var = 1;
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    c.count = HV_REQUIRES + 1;
    ASSERT(solves(&signature, &c, &w, HV_UNKNOWN));
    PASS();
}

TEST(word_replay_external_derivation) {
    /* x == 1 implies x XOR 3 == 2. Single unsigned row 02, conclusion P. */
    const char cert[] = "HW1"
                        "08u07"
                        "00000003"
                        "HV11"
                        "01"
                        "78"
                        "0100"
                        "00000004"
                        "R0"
                        "01"
                        "00K00000001"
                        "0RK00000002:"
                        "02P";
    hv_word w = {.width = 8, .op = HV_XOR, .operand = 3, .line = 4};
    hv_contract c = specified(1, 2);
    ASSERT(replay_as(&signature, &c, &w, cert, HV_PROVEN));
    hv_answer a = hv_solve_word(&signature, &c, &w, "");
    ASSERT_EQ(a.verdict, HV_UNKNOWN);
    ASSERT_NULL(a.certificate);
    PASS();
}

/* Supply well-formed rows that incorrectly assume wrapping on undefined or
 * checked operations. This exercises the checker independently of search. */
static bool rejects_fake_wrap(hv_word w, int32_t x, int32_t y) {
    hv_contract c = specified(x, y);
    hv_word_range r;
    hv_buffer b = {0};
    bool ok = !hv_bind_word(&b, &signature, &c, &w, &r) &&
              hv_emit_hex(&b, (uint32_t)y, w.width / 4) && hv_emit(&b, 'P') &&
              replay_as(&signature, &c, &w, b.data, HV_UNKNOWN);
    cbm_free(CBM_MEM_CLASS_OTHER, b.data);
    return ok;
}

TEST(word_replay_rejects_undefined_rows) {
    hv_word w = {.width = 8, .op = HV_ADD, .operand = 1, .line = 1, .mode = HV_WORD_RUST};
    ASSERT(rejects_fake_wrap(w, 255, 0));
    w.is_signed = true;
    ASSERT(rejects_fake_wrap(w, 127, -128));
    w.op = HV_REM;
    w.operand = -1;
    ASSERT(rejects_fake_wrap(w, -128, 0));
    w = (hv_word){.width = 16, .op = HV_MUL, .operand = 65535, .line = 1, .mode = HV_WORD_C};
    ASSERT(rejects_fake_wrap(w, 65535, 1));
    w = (hv_word){
        .width = 32, .op = HV_SHL, .operand = 31, .line = 1, .mode = HV_WORD_C, .is_signed = true};
    ASSERT(rejects_fake_wrap(w, 1, INT32_MIN));
    w.op = HV_SHR;
    ASSERT(rejects_fake_wrap(w, -1, -1));
    PASS();
}

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
TEST(word_allocation_failure_stays_unknown) {
    hv_word w = {.width = 8, .op = HV_ADD, .operand = 1, .line = 1};
    hv_contract c = specified(1, 2);
    hv_answer a = hv_solve_word(&signature, &c, &w, NULL);
    ASSERT_EQ(a.verdict, HV_PROVEN);
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_OTHER);
    hv_answer b = hv_check_word(&signature, &c, &w, a.certificate);
    bool injected = cbm_mem_test_reset_realloc_failure();
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    ASSERT(injected);
    ASSERT_EQ(b.verdict, HV_UNKNOWN);
    ASSERT_NULL(b.certificate);
    ASSERT_NOT_NULL(strstr(b.reason, "allocation"));
    ASSERT(solves(&signature, &c, &w, HV_PROVEN));
    PASS();
}
#endif

SUITE(verify_word) {
    RUN_TEST(word_replay_external_derivation);
    RUN_TEST(word_replay_rejects_undefined_rows);
#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
    RUN_TEST(word_allocation_failure_stays_unknown);
#endif
    RUN_TEST(word_all_four_bit_inputs_and_operands);
    RUN_TEST(word_complete_domain_and_witness);
    RUN_TEST(word_evidence_bound_to_each_field);
    RUN_TEST(word_partiality_and_narrowing);
    RUN_TEST(word_i32_extremes_and_budget);
    RUN_TEST(word_c_promotions_and_rust_checked_arithmetic);
    RUN_TEST(word_shift_modes);
    RUN_TEST(word_rejects_malformed_requests);
}
