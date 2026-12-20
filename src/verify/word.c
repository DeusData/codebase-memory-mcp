/*
 * HW1 is a finite proof table. A row is the result word in lowercase hex
 * for the next legal input, in increasing order. The checker reads exactly
 * one row per legal input and verifies the arithmetic relation. Even for a
 * refutation we require totality on the entire contract domain.
 */
#include "word.h"

#include <string.h>
#include <stdio.h>

enum { WORD_DOMAIN_LIMIT = 65536 };

const char *hv_word_assumption(const hv_word *w) {
    if (!w)
        return "Invalid fixed-width operation";
    switch (w->mode) {
    case HV_WORD_C:
        return "C with 8-bit char, 16-bit short, no external defines or preprocessing effects, "
               "two's complement types, 32-bit int promotions and division toward zero. "
               "Shifts require a nonnegative input and count 0..31. Signed overflow, "
               "invalid division and out-of-range signed narrowing are excluded. "
               "Unsigned narrowing is modular.";
    case HV_WORD_RUST:
        return "Rust built-in fixed-width integers with no arithmetic overflow or invalid "
               "division. "
               "Division truncates toward zero. Shift counts are within the word width, "
               "left shifts discard high bits and signed right shifts extend the sign.";
    case HV_WORD_WRAP:
        return "Rust built-in integers with wrapping_add, wrapping_sub or wrapping_mul modulo "
               "2^width "
               "with two's complement signed results.";
    case HV_WORD_CHECKED:
        return "Fixed-width two's complement with checked signed and modular unsigned "
               "arithmetic. Division truncates toward zero. Invalid division, negative "
               "shift inputs and counts outside the word width are excluded.";
    }
    return "Invalid fixed-width operation";
}

/* No range pruning depends on the certificate. Only x op constant can cut
 * away an interval. Keep holes (x != k) and all other tests for row checks.
 * Endpoint adjustment uses mathematical integers even for INT_MIN and MAX. */
static void intersect(hv_word_range *r, hv_pred pred) {
    static const hv_op reverse[] = {[HV_EQ] = HV_EQ, [HV_NE] = HV_NE, [HV_LT] = HV_GT,
                                    [HV_LE] = HV_GE, [HV_GT] = HV_LT, [HV_GE] = HV_LE};
    if (pred.left.var == pred.right.var)
        return;
    bool swap = pred.left.var == HV_CONST;
    hv_op op = swap ? reverse[pred.op] : pred.op;
    int64_t k = swap ? pred.left.value : pred.right.value;
    if (op == HV_GE || op == HV_GT || op == HV_EQ) {
        int64_t lo = k + (op == HV_GT);
        if (lo > r->lo)
            r->lo = lo;
    }
    if (op == HV_LE || op == HV_LT || op == HV_EQ) {
        int64_t hi = k - (op == HV_LT);
        if (hi < r->hi)
            r->hi = hi;
    }
}

static const char *validate_operation(const hv_word *w, hv_word_range *r) {
    if (!w ||
        (w->width != 4 && w->width != 8 && w->width != 16 && !(w->width == 32 && w->is_signed)) ||
        (unsigned)w->mode > HV_WORD_WRAP || (unsigned)w->op > HV_SHR ||
        (w->mode == HV_WORD_WRAP && w->op > HV_MUL) || w->line < 0)
        return "invalid fixed-width operation";
    int64_t unit = INT64_C(1) << w->width;
    r->min = w->is_signed ? -(unit / 2) : 0;
    r->max = w->is_signed ? unit / 2 - 1 : unit - 1;
    r->lo = r->min;
    r->hi = r->max;
    bool promoted = w->mode == HV_WORD_C;
    if (w->operand < (promoted ? INT32_MIN : r->min) ||
        w->operand > (promoted ? INT32_MAX : r->max))
        return "operand outside operation range";
    if ((w->op == HV_SHL || w->op == HV_SHR) &&
        (w->operand < 0 || w->operand >= (promoted ? 32 : w->width)))
        return "invalid shift count";
    if ((w->op == HV_DIV || w->op == HV_REM) && !w->operand)
        return "division or remainder by zero";
    return NULL;
}

const char *hv_bind_word(hv_buffer *b, const hv_program *p, const hv_contract *c, const hv_word *w,
                         hv_word_range *r) {
    if (!p || p->params != 1 || p->count || p->entry || !p->names[0][0])
        return "invalid word signature";
    const char *error = validate_operation(w, r);
    if (error)
        return error;
    if (!hv_emit(b, 'H') || !hv_emit(b, 'W') || !hv_emit(b, '1') ||
        !hv_emit_hex(b, (uint32_t)w->width, 2) || !hv_emit(b, w->is_signed ? 's' : 'u') ||
        !hv_emit_hex(b, (uint32_t)w->mode, 1) || !hv_emit_hex(b, (uint32_t)w->op, 1) ||
        !hv_emit_hex(b, (uint32_t)w->operand, 8))
        return "word certificate allocation failed";
    /* The scalar binding below validates and encodes the one input with its
     * source line and complete mathematical contract. HW1 above specifies the
     * operation on that input. No raw padding or machine-dependent fields. */
    hv_program scalar = {.params = 1, .count = 1};
    memcpy(scalar.names[0], p->names[0], HV_NAME);
    scalar.blocks[0] = (hv_block){.is_return = true, .line = w->line, .result = {.var = 0}};
    error = hv_bind_statement(b, &scalar, c);
    if (error)
        return error;
    for (int i = 0; i < c->count; i++)
        intersect(r, c->requires_list[i]);
    if (r->lo > r->hi)
        return "inconsistent word preconditions";
    if (r->hi - r->lo >= WORD_DOMAIN_LIMIT)
        return "word enumeration budget exceeded";
    return NULL;
}

bool hv_word_admits(const hv_contract *c, const hv_answer *row) {
    for (int i = 0; i < c->count; i++)
        if (!hv_eval_pred(c->requires_list[i], row))
            return false;
    return true;
}

static int32_t decode(uint32_t bits, int width, bool sign) {
    int64_t modulus = INT64_C(1) << width;
    int64_t value = bits;
    if (sign && value >= modulus / 2)
        value -= modulus;
    return (int32_t)value;
}

/* At most 32 bits per operand. Every mathematical sum, product, shift
 * product and residual fits in int64_t. A decoded row is already in range,
 * so equality checks both value and definedness for checked operations. */
static bool matches(const hv_word *w, int64_t expected, int64_t y) {
    if (w->mode == HV_WORD_C && (expected < INT32_MIN || expected > INT32_MAX))
        return false;
    bool wrap = w->mode == HV_WORD_WRAP || (w->mode == HV_WORD_RUST && w->op == HV_SHL) ||
                (!w->is_signed && w->mode != HV_WORD_RUST);
    if (wrap)
        return (expected - y) % (INT64_C(1) << w->width) == 0;
    return expected == y;
}

static bool check_row(const hv_word *w, int64_t x, int64_t y) {
    int64_t k = w->operand;
    switch (w->op) {
    case HV_ADD:
        return matches(w, x + k, y);
    case HV_SUB:
        return matches(w, x - k, y);
    case HV_MUL:
        return matches(w, x * k, y);
    case HV_DIV:
    case HV_REM: {
        int width = w->mode == HV_WORD_C ? 32 : w->width;
        if (k == -1 && x == -(INT64_C(1) << (width - 1)))
            return false;
        return matches(w, w->op == HV_DIV ? x / k : x % k, y);
    }
    case HV_AND:
        return matches(w, decode((uint32_t)x & (uint32_t)k, 32, true), y);
    case HV_OR:
        return matches(w, decode((uint32_t)x | (uint32_t)k, 32, true), y);
    case HV_XOR:
        return matches(w, decode((uint32_t)x ^ (uint32_t)k, 32, true), y);
    case HV_SHL:
    case HV_SHR: {
        if (x < 0 && w->mode != HV_WORD_RUST)
            return false;
        int64_t scale = INT64_C(1) << k;
        if (w->op == HV_SHL)
            return matches(w, x * scale, y);
        /* Arithmetic right shift rounds toward minus infinity. */
        return y * scale <= x && x < (y + 1) * scale;
    }
    }
    return false;
}

static bool read_row(const char **cursor, const hv_word *w, int32_t *y) {
    uint32_t bits = 0;
    for (int n = 0; n < w->width / 4; n++) {
        char digit = **cursor;
        if (digit >= '0' && digit <= '9')
            bits = (bits << 4) + (uint32_t)(digit - '0');
        else if (digit >= 'a' && digit <= 'f')
            bits = (bits << 4) + (uint32_t)(digit - 'a' + 10);
        else
            return false;
        (*cursor)++;
    }
    *y = decode(bits, w->width, w->is_signed);
    return true;
}

static const char *check_table(hv_buffer *b, const hv_contract *c, const hv_word *w,
                               const hv_word_range *r, const char *cursor, hv_answer *answer) {
    hv_answer row = {.line = w->line};
    int steps = 0;
    for (int64_t x = r->lo; x <= r->hi; x++) {
        row.inputs[0] = (int32_t)x;
        if (!hv_word_admits(c, &row))
            continue;
        steps++;
        if (!read_row(&cursor, w, &row.result) || !check_row(w, x, row.result))
            return "invalid or undefined word certificate row";
        if (!hv_emit_hex(b, (uint32_t)row.result, w->width / 4))
            return "word certificate allocation failed";
        if (answer->verdict != HV_DISPROVEN && !hv_eval_pred(c->ensures, &row)) {
            *answer = row;
            answer->verdict = HV_DISPROVEN;
        }
    }
    if (!steps)
        return "inconsistent word preconditions";
    answer->steps = steps;
    size_t tail = b->size;
    if (answer->verdict == HV_DISPROVEN) {
        if (!hv_emit(b, 'D') || !hv_emit_hex(b, (uint32_t)answer->inputs[0], 8) ||
            !hv_emit_hex(b, (uint32_t)answer->result, 8))
            return "word certificate allocation failed";
    } else {
        answer->verdict = HV_PROVEN;
        if (!hv_emit(b, 'P'))
            return "word certificate allocation failed";
    }
    if (strcmp(cursor, b->data + tail) != 0)
        return "invalid word certificate conclusion";
    return NULL;
}

hv_answer hv_check_word(const hv_program *p, const hv_contract *c, const hv_word *w,
                        const char *cert) {
    hv_buffer b = {0};
    hv_word_range r;
    const char *error = hv_bind_word(&b, p, c, w, &r);
    if (error)
        return hv_unknown(&b, error);
    if (!cert || strncmp(cert, b.data, b.size) != 0)
        return hv_unknown(&b, "word certificate binding mismatch");
    hv_answer a = {0};
    error = check_table(&b, c, w, &r, cert + b.size, &a);
    if (error)
        return hv_unknown(&b, error);
    snprintf(a.reason, sizeof(a.reason), "%s",
             a.verdict == HV_PROVEN ? "every admitted input satisfies the contract"
                                    : "first violating input in the checked domain");
    a.certificate = b.data;
    return a;
}
