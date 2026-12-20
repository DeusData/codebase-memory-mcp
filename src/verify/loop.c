/* Trusted induction rules for a single monotone signed counter.
 * The loop guard and update form a closed transition relation. Each query
 * below is an implication checked by contradiction in mathematical integers.
 * The current counter has a fresh index. Original arguments never change. */
#include "loop_internal.h"
#include <limits.h>
#include <string.h>

enum { BUILT_IN = 2 };
_Static_assert(2 * HV_PARAMS + HV_REQUIRES + BUILT_IN + HV_LOOP_HINTS + 3 <= HV_FACTS,
               "every loop premise must fit the scalar proof context");

static bool strict_guard(hv_op op) {
    return op == HV_LT || op == HV_GT || op == HV_NE;
}

static bool valid_hint(hv_term t, int fresh) {
    return t.var == HV_CONST || (t.var >= 0 && t.var <= fresh && !t.value);
}

const char *hv_bind_induction(hv_buffer *out, const hv_program *p, const hv_contract *c,
                              const hv_induction *spec) {
    if (!p || !spec || !c || p->params < 1 || p->params >= HV_PARAMS || p->count || p->entry ||
        spec->count < 0 || spec->count > HV_LOOP_HINTS ||
        (c->ensures.left.var != HV_RESULT && c->ensures.right.var != HV_RESULT))
        return "invalid induction signature";
    const hv_loop *l = &spec->loop;
    hv_pred test = l->guard;
    /* For != a unit step cannot cross the bound. Initiation must prove
     * the starting side and preservation must keep the counter on it.
     * The guard itself says nothing about which direction is safe. */
    bool ascending = test.op == HV_LT || test.op == HV_LE || (test.op == HV_NE && l->delta == 1);
    bool descending = test.op == HV_GT || test.op == HV_GE || (test.op == HV_NE && l->delta == -1);
    if (test.left.var < 0 || test.left.var == test.right.var ||
        !((ascending && l->delta > 0) || (descending && l->delta < 0 && l->delta != INT32_MIN)))
        return "loop requires a nonzero step toward a stable bound";
    for (int i = 0; i < p->params; ++i) {
        if (!p->names[i][0] || !memchr(p->names[i], 0, HV_NAME))
            return "invalid induction parameter";
        for (int j = 0; j < i; ++j)
            if (!strcmp(p->names[j], p->names[i]))
                return "duplicate induction parameter";
    }
    /* Bind the typed hints and a canonical one-step branch. Its true edge
     * denotes the update, its false edge the unique exit. The leading tag
     * separates this statement from ordinary acyclic branches. */
    if (!hv_emit(out, 'L') || !hv_emit_hex(out, (uint32_t)spec->count, 1))
        return "certificate allocation failed";
    for (int i = 0; i < spec->count; i++) {
        hv_pred h = spec->hints[i];
        if ((unsigned)h.op > HV_GE || !valid_hint(h.left, p->params) ||
            !valid_hint(h.right, p->params))
            return "invalid invariant term";
        if (!hv_bind_pred(out, h))
            return "certificate allocation failed";
    }
    hv_program step = {.params = p->params, .count = 3};
    memcpy(step.names, p->names, sizeof(step.names));
    step.blocks[0] = (hv_block){.test = test, .yes = 1, .no = 2, .line = l->guard_line};
    step.blocks[1] =
        (hv_block){.is_return = true, .result = {test.left.var, l->delta}, .line = l->update_line};
    step.blocks[2] = (hv_block){.is_return = true, .result = test.left, .line = l->return_line};
    return hv_bind_statement(out, &step, c);
}

int hv_obligation_count(const hv_induction *spec) {
    return 2 * (BUILT_IN + spec->count) + 4;
}

/* Once the initial guard holds, an ascending counter stays above its
 * initial value and cannot overshoot the bound by more than step - 1
 * for a strict guard (step for an inclusive guard). Mirror for descent.
 * Move the distance to the left so the bound may be an extreme literal. */
static hv_pred invariant(const hv_induction *spec, int fresh, hv_term now, int i) {
    const hv_loop *l = &spec->loop;
    bool up = l->delta > 0;
    if (!i)
        return (hv_pred){now, l->guard.left, up ? HV_GE : HV_LE};
    if (i == 1) {
        int32_t adjustment = strict_guard(l->guard.op) ? (up ? 1 : -1) : 0;
        now.value = (int32_t)((int64_t)now.value - l->delta + adjustment);
        return (hv_pred){now, l->guard.right, up ? HV_LE : HV_GE};
    }
    hv_pred h = spec->hints[i - BUILT_IN];
    if (h.left.var == fresh)
        h.left = now;
    if (h.right.var == fresh)
        h.right = now;
    return h;
}

static hv_obligation step_goal(hv_context *ctx, const hv_induction *spec, int fresh, int i) {
    const hv_loop *l = &spec->loop;
    hv_term now = {fresh, 0}, next = {fresh, l->delta};
    bool up = l->delta > 0;
    hv_pred guard = l->guard;
    guard.left = now;
    ctx->facts[ctx->count++] = guard;
    if (!i) {
        hv_term limit = {HV_CONST, up ? INT32_MAX : INT32_MIN};
        ctx->facts[ctx->count++] = (hv_pred){next, limit, up ? HV_GT : HV_LT};
        return HV_DEFINEDNESS;
    }
    if (i == 1) {
        /* The nonnegative rank is the distance to the first value that
         * falsifies the guard, clipped at zero. It is positive at the head
         * under this guard, and strict progress makes it smaller. */
        ctx->facts[ctx->count++] = (hv_pred){next, now, up ? HV_LE : HV_GE};
        return HV_PROGRESS;
    }
    ctx->facts[ctx->count++] = hv_negate(invariant(spec, fresh, next, i - 2));
    return HV_PRESERVATION;
}

hv_obligation hv_induction_goal(hv_context *ctx, int params, const hv_contract *c,
                                const hv_induction *spec, int index) {
    int n = BUILT_IN + spec->count;
    hv_pred guard = spec->loop.guard;
    hv_term initial = guard.left, now = {params, 0};
    hv_init_context(ctx, params + 1, c);
    /* There is no induction hypothesis on the path bypassing the loop. */
    if (index == 2 * n + 2) {
        ctx->facts[ctx->count++] = hv_negate(guard);
        ctx->facts[ctx->count++] = hv_bad_return(c, initial);
        return HV_ZERO_EXIT;
    }
    ctx->facts[ctx->count++] = guard;
    if (index < n) {
        ctx->facts[ctx->count++] = hv_negate(invariant(spec, params, initial, index));
        return HV_INITIATION;
    }
    for (int i = 0; i < n; i++)
        ctx->facts[ctx->count++] = invariant(spec, params, now, i);
    if (index == 2 * n + 3) {
        guard.left = now;
        ctx->facts[ctx->count++] = hv_negate(guard);
        ctx->facts[ctx->count++] = hv_bad_return(c, now);
        return HV_INDUCTIVE_EXIT;
    }
    return step_goal(ctx, spec, params, index - n);
}

/* Independently replay a concrete input in constant time. Monotonicity
 * places every intermediate value between start and end. The predecessor
 * must satisfy the guard and the final value must fail it. A model of an
 * abstract exit by itself can never refute a claim. */
bool hv_loop_trace(const hv_loop *l, const hv_contract *c, hv_answer *a, uint64_t *iterations,
                   bool *holds) {
    for (int i = 0; i < c->count; i++)
        if (!hv_eval_pred(c->requires_list[i], a))
            return false;
    int x = l->guard.left.var;
    int64_t start = a->inputs[x];
    int64_t bound =
        l->guard.right.var == HV_CONST ? l->guard.right.value : a->inputs[l->guard.right.var];
    int64_t delta = l->delta;
    int64_t distance = (delta > 0 ? bound - start : start - bound) + !strict_guard(l->guard.op);
    int64_t stride = delta > 0 ? delta : -delta;
    int64_t trips = distance <= 0 ? 0 : 1 + (distance - 1) / stride;
    /* trips * stride <= distance + stride - 1 <= 2^32 + 2^31 - 2. */
    int64_t end = start + trips * delta;
    if (end < INT32_MIN || end > INT32_MAX)
        return false;
    hv_answer state = *a;
    state.inputs[x] = (int32_t)end;
    if (hv_eval_pred(l->guard, &state))
        return false;
    if (trips) {
        state.inputs[x] = (int32_t)(end - delta);
        if (!hv_eval_pred(l->guard, &state))
            return false;
    }
    a->result = (int32_t)end;
    a->line = l->return_line;
    *iterations = (uint64_t)trips;
    *holds = hv_eval_pred(c->ensures, a);
    return true;
}
