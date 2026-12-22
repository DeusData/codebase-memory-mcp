/*
 * Finite fixed-width proof producer. Replay-only builds omit this file.
 * The producer evaluates each row, then the standalone checker verifies the
 * supplied words and conclusion against the original statement.
 */
#include "word.h"
#include "foundation/mem_core.h"

static int64_t signed_bits(uint32_t bits) {
    return bits <= INT32_MAX ? (int64_t)bits : (int64_t)bits - INT64_C(4294967296);
}

static bool evaluate(const hv_word *w, const hv_word_range *r, int64_t x, int32_t *out) {
    int64_t k = w->operand;
    bool promote = w->mode == HV_WORD_C;
    bool wrap = w->mode == HV_WORD_WRAP || (!w->is_signed && w->mode != HV_WORD_RUST);
    int64_t value;
    switch (w->op) {
    case HV_ADD:
        value = x + k;
        break;
    case HV_SUB:
        value = x - k;
        break;
    case HV_MUL:
        value = x * k;
        break;
    case HV_DIV:
    case HV_REM:
        if (k == -1 && x == (promote ? INT32_MIN : r->min) && w->is_signed)
            return false;
        value = w->op == HV_DIV ? x / k : x % k;
        break;
    case HV_AND:
        value = signed_bits((uint32_t)x & (uint32_t)k);
        break;
    case HV_OR:
        value = signed_bits((uint32_t)x | (uint32_t)k);
        break;
    case HV_XOR:
        value = signed_bits((uint32_t)x ^ (uint32_t)k);
        break;
    case HV_SHL:
        if (w->mode == HV_WORD_RUST) {
            /* Widen before shifting. Even UINT32_MAX * 2^31 fits, and the
             * common mask below discards the high bits. */
            value = (int64_t)(uint32_t)x << k;
            wrap = true;
        } else {
            if (x < 0)
                return false;
            value = x << k;
        }
        break;
    case HV_SHR:
        if (x < 0 && w->mode != HV_WORD_RUST)
            return false;
        value = x < 0 ? -1 - ((-1 - x) >> k) : x >> k;
        break;
    default:
        return false;
    }
    if (promote && (value < INT32_MIN || value > INT32_MAX))
        return false;
    if (wrap) {
        uint64_t mask = (UINT64_C(1) << w->width) - 1;
        value = (int64_t)((uint64_t)value & mask);
        if (w->is_signed && value > r->max)
            value -= INT64_C(1) << w->width;
    }
    if (value < r->min || value > r->max)
        return false;
    *out = (int32_t)value;
    return true;
}

static const char *build_table(hv_buffer *b, const hv_contract *c, const hv_word *w,
                               const hv_word_range *r) {
    hv_answer row = {0}, first = {0};
    bool inhabited = false;
    for (int64_t x = r->lo; x <= r->hi; x++) {
        row.inputs[0] = (int32_t)x;
        if (!hv_word_admits(c, &row))
            continue;
        inhabited = true;
        if (!evaluate(w, r, x, &row.result))
            return "possible overflow, panic or undefined word operation";
        if (!hv_emit_hex(b, (uint32_t)row.result, w->width / 4))
            return "word certificate allocation failed";
        if (!first.verdict && !hv_eval_pred(c->ensures, &row)) {
            first = row;
            first.verdict = HV_DISPROVEN;
        }
    }
    if (!inhabited)
        return "inconsistent word preconditions";
    bool complete = first.verdict
                        ? hv_emit(b, 'D') && hv_emit_hex(b, (uint32_t)first.inputs[0], 8) &&
                              hv_emit_hex(b, (uint32_t)first.result, 8)
                        : hv_emit(b, 'P');
    return complete ? NULL : "word certificate allocation failed";
}

hv_answer hv_solve_word(const hv_program *p, const hv_contract *c, const hv_word *w,
                        const char *replay) {
    if (replay)
        return hv_check_word(p, c, w, replay);
    hv_buffer b = {0};
    hv_word_range r;
    const char *error = hv_bind_word(&b, p, c, w, &r);
    if (!error)
        error = build_table(&b, c, w, &r);
    if (error)
        return hv_unknown(&b, error);
    hv_answer answer = hv_check_word(p, c, w, b.data);
    cbm_free(CBM_MEM_CLASS_OTHER, b.data);
    return answer;
}
