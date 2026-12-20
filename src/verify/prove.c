/*
 * Native proof search for pure scalar contracts. Bellman-Ford finds a
 * feasible assignment or a negative cycle in integer difference constraints.
 * The kernel checks the resulting addition proof without running this solver.
 */
#include "loop_internal.h"
#include "foundation/mem_core.h"

enum { HV_RELAX_LIMIT = 24000000 };

typedef struct {
    int from, to, reference;
    int64_t weight;
} hv_difference;

typedef struct {
    hv_difference edges[2 * HV_FACTS];
    int count, params;
    int visits, relaxations;
    hv_split_plan plan;
    int slot[2 * HV_FACTS];
    int cycle[HV_NODES], length;
    bool compact, reused;
    unsigned definitions;
    int32_t model[HV_PARAMS];
} hv_search;

typedef enum { LIMIT, WITNESS, CONTRADICTION, OUT_OF_RANGE } hv_status;

/* Encode x <= y + d as an edge y -> x of length d. Constants use the
 * extra vertex Z. After solving, subtract dist[Z] from every distance. */
static void add_edge(hv_search *s, int index, hv_pred p, bool reverse) {
    hv_term x = reverse ? p.right : p.left;
    hv_term y = reverse ? p.left : p.right;
    hv_difference e = {.from = y.var, .to = x.var, .reference = 2 * index + (int)reverse};
    e.weight = (int64_t)y.value - x.value;
    if (x.var == HV_CONST)
        e.to = s->params;
    if (y.var == HV_CONST)
        e.from = s->params;
    if (p.op == HV_GT || p.op == HV_LT)
        e.weight--;
    s->slot[e.reference] = s->count;
    s->edges[s->count++] = e;
}

static void build_edges(hv_search *s, const hv_context *ctx) {
    s->count = 0;
    for (int i = 0; i < ctx->count; i++) {
        s->slot[2 * i] = s->slot[2 * i + 1] = -1;
        hv_pred p = ctx->facts[i];
        if (p.op == HV_EQ || p.op == HV_LE || p.op == HV_LT)
            add_edge(s, i, p, false);
        if (p.op == HV_EQ || p.op == HV_GE || p.op == HV_GT)
            add_edge(s, i, p, true);
    }
}

/* A learned order lemma is a sequence of directed premises, never an assumption
 * carried between branches. Instantiate every reference in the current context.
 * Only a closed walk of strictly negative total weight proves contradiction.
 * The emitted proof contains current premise references for independent
 * kernel replay. At most HV_NODES signed differences fit easily in int64_t. */
static bool applicable_cycle(const hv_search *s, int facts) {
    if (!s->length)
        return false;
    int64_t weight = 0;
    int last = -1, first = -1;
    for (int i = 0; i < s->length; ++i) {
        int ref = s->cycle[i];
        if (ref / 2 >= facts || s->slot[ref] < 0)
            return false;
        int slot = s->slot[ref];
        if (!i)
            first = slot;
        else if (s->edges[last].from != s->edges[slot].to)
            return false;
        weight += s->edges[slot].weight;
        last = slot;
    }
    return weight < 0 && s->edges[last].from == s->edges[first].to;
}

static hv_status emit_cycle(const hv_search *s, hv_buffer *out) {
    if (!out)
        return CONTRADICTION;
    if (!hv_emit(out, 'C') || !hv_emit_hex(out, (uint32_t)s->length, 1))
        return LIMIT;
    for (int i = 0; i < s->length; i++) {
        int ref = s->cycle[i];
        if (!hv_emit_hex(out, (uint32_t)ref, 3))
            return LIMIT;
    }
    return CONTRADICTION;
}

static hv_status learn_cycle(hv_search *s, hv_buffer *out, const hv_difference **pred, int last,
                             int nodes) {
    if (!out)
        return CONTRADICTION;
    for (int i = 0; i < nodes; i++) {
        if (!pred[last])
            return LIMIT;
        last = pred[last]->from;
    }
    int start = last;
    s->length = 0;
    do {
        if (!pred[last] || s->length >= nodes)
            return LIMIT;
        s->cycle[s->length++] = pred[last]->reference;
        last = pred[last]->from;
    } while (last != start);
    s->definitions++;
    return emit_cycle(s, out);
}

static hv_status read_assignment(hv_search *s, const int64_t *dist) {
    for (int i = 0; i < s->params; i++) {
        int64_t value = dist[i] - dist[s->params];
        if (value < INT32_MIN || value > INT32_MAX)
            return LIMIT;
        s->model[i] = (int32_t)value;
    }
    return WITNESS;
}

static hv_status solve_orders(hv_search *s, const hv_context *ctx, hv_buffer *out) {
    build_edges(s, ctx);
    if (applicable_cycle(s, ctx->count)) {
        if (out && s->compact && s->definitions) {
            s->reused = true;
            return hv_emit(out, 'L') && hv_emit_hex(out, (s->definitions - 1) % 16, 1)
                       ? CONTRADICTION
                       : LIMIT;
        }
        return emit_cycle(s, out);
    }
    int nodes = s->params + 1;
    const hv_difference *pred[HV_NODES] = {0};
    int64_t dist[HV_NODES] = {0};
    int last = -1;
    /* At most 9 rounds times 2*HV_FACTS edges of magnitude <= 2^32 per call.
     * Even an inconsistent system cannot underflow a signed 64-bit distance. */
    for (int i = 0; i < nodes; i++) {
        last = -1;
        s->relaxations += s->count;
        if (s->relaxations > HV_RELAX_LIMIT)
            return LIMIT;
        for (int j = 0; j < s->count; j++) {
            const hv_difference *e = &s->edges[j];
            int64_t d = dist[e->from] + e->weight;
            if (d < dist[e->to]) {
                dist[e->to] = d;
                pred[e->to] = e;
                last = e->to;
            }
        }
        if (last < 0)
            return read_assignment(s, dist);
    }
    return learn_cycle(s, out, pred, last, nodes);
}

static int64_t instantiate(const hv_search *s, hv_term t) {
    return t.var == HV_CONST ? t.value : (int64_t)s->model[t.var] + t.value;
}

/* Inequality x != y is disjunctive. Split only if the current assignment
 * violates it, then prove both strict alternatives in deterministic order. */
static int choose_split(const hv_search *s, const hv_context *ctx) {
    for (int i = 0; i < ctx->count; i++) {
        hv_pred p = ctx->facts[i];
        if (p.op == HV_NE && instantiate(s, p.left) == instantiate(s, p.right))
            return i;
    }
    return -1;
}

static hv_status solve_conjunction(hv_search *s, hv_context *ctx, hv_buffer *out) {
    int stack[HV_FACTS];
    int depth = 0;
    /* Specialize only the universal proof. The nonvacuity search must
     * consider the entire domain, even if the first arm is impossible. */
    while (++s->visits <= HV_VISITS) {
        /* Re-enter the remaining guided splits after switching the parent
         * to its second arm. Automatic choices can follow this prefix. */
        while (out && depth < s->plan.count) {
            int idx = 2 * s->params + s->plan.premises[depth] - 1;
            if (idx >= ctx->count || ctx->facts[idx].op != HV_NE || !hv_emit(out, 'S') ||
                !hv_emit_hex(out, (uint32_t)idx, 2))
                return LIMIT;
            stack[depth++] = idx;
            ctx->facts[idx].op = HV_LT;
        }
        hv_status status = solve_orders(s, ctx, out);
        if (status == LIMIT)
            return LIMIT;
        if (status == WITNESS) {
            int idx = choose_split(s, ctx);
            if (idx < 0)
                return WITNESS;
            if (out && (!hv_emit(out, 'S') || !hv_emit_hex(out, (uint32_t)idx, 2)))
                return LIMIT;
            stack[depth++] = idx;
            ctx->facts[idx].op = HV_LT;
            continue;
        }
        while (depth > 0 && ctx->facts[stack[depth - 1]].op == HV_GT)
            ctx->facts[stack[--depth]].op = HV_NE;
        if (!depth)
            return CONTRADICTION;
        ctx->facts[stack[depth - 1]].op = HV_GT;
    }
    return LIMIT;
}

static bool emit_input(hv_buffer *out, const hv_search *s, char tag) {
    if (!hv_emit(out, tag))
        return false;
    for (int i = 0; i < s->params; i++)
        if (!hv_emit_hex(out, (uint32_t)s->model[i], 8))
            return false;
    return true;
}

typedef struct {
    int id, next;
} hv_frame;

static hv_status prove_return(hv_search *s, hv_context *ctx, hv_buffer *out, hv_term result,
                              const hv_clause *bad, int count) {
    int base = ctx->count;
    if (result.var >= 0 && result.value) {
        bool positive = result.value > 0;
        ctx->facts[ctx->count++] = (hv_pred){
            result, {HV_CONST, positive ? INT32_MAX : INT32_MIN}, positive ? HV_GT : HV_LT};
        hv_status safety = solve_conjunction(s, ctx, out);
        if (safety != CONTRADICTION)
            return safety == WITNESS ? OUT_OF_RANGE : LIMIT;
        ctx->count = base;
    }
    for (int j = 0; j < count; j++) {
        hv_append_bad(ctx, &bad[j], result);
        hv_status status = solve_conjunction(s, ctx, out);
        if (status != CONTRADICTION)
            return status;
        ctx->count = base;
    }
    return CONTRADICTION;
}

static hv_status prove_paths(hv_search *s, const hv_program *p, hv_context *ctx, hv_buffer *out,
                             const hv_clause *bad, int count) {
    int base = ctx->count;
    hv_frame path[HV_BLOCKS] = {{.id = p->entry}};
    int depth = 0;
    while (depth >= 0) {
        if (++s->visits > HV_VISITS)
            return LIMIT;
        hv_frame *frame = &path[depth];
        const hv_block *b = &p->blocks[frame->id];
        int i = base + depth;
        if (b->is_return) {
            ctx->count = i;
            hv_status status = prove_return(s, ctx, out, b->result, bad, count);
            if (status != CONTRADICTION)
                return status;
            depth--;
        } else if (frame->next < 2) {
            bool yes = frame->next++ == 0;
            ctx->facts[i] = yes ? b->test : hv_negate(b->test);
            path[++depth] = (hv_frame){.id = yes ? b->yes : b->no};
        } else {
            depth--;
        }
    }
    return CONTRADICTION;
}

static const char *produce_body(hv_search *s, const hv_program *p, const hv_contract *c,
                                hv_buffer *output) {
    const char *limit = "scalar proof budget exceeded";
    size_t binding = output->size;
    hv_context ctx;
    hv_init_context(&ctx, p->params, c);
    hv_status feasible = solve_conjunction(s, &ctx, NULL);
    if (feasible == CONTRADICTION)
        return "inconsistent preconditions";
    if (feasible != WITNESS || !emit_input(output, s, 'P'))
        return limit;
    /* A satisfiable search may have specialized an NE premise. Begin again
     * from the original full domain for the universal proof. */
    hv_init_context(&ctx, p->params, c);
    hv_clause bad = {.count = 1, .atoms = {hv_negate(c->ensures)}};
    hv_status status = prove_paths(s, p, &ctx, output, &bad, 1);
    if (status == OUT_OF_RANGE)
        return "reachable return outside signed i32 range";
    if (status == LIMIT)
        return limit;
    if (status == WITNESS) {
        output->size = binding;
        if (!emit_input(output, s, 'D'))
            return limit;
    }
    return NULL;
}

hv_answer hv_solve(const hv_program *p, const hv_contract *c, const char *replay) {
    if (replay)
        return hv_check_certificate(p, c, replay);
    return hv_solve_split(p, c, NULL);
}

hv_answer hv_solve_split(const hv_program *p, const hv_contract *c, const hv_split_plan *plan) {
    hv_buffer candidate = {0};
    const char *err = hv_bind_statement(&candidate, p, c);
    if (err)
        return hv_unknown(&candidate, err);
    hv_search *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s)
        return hv_unknown(&candidate, "proof search allocation failed");
    s->params = p->params;
    if (plan)
        s->plan = *plan;
    if (s->plan.count < 0 || s->plan.count > HV_HINT_SPLITS) {
        cbm_free(CBM_MEM_CLASS_OTHER, s);
        return hv_unknown(&candidate, "invalid split count");
    }
    for (int i = 0; i < s->plan.count; i++) {
        int n = s->plan.premises[i];
        if (n < 1 || n > c->count || c->requires_list[n - 1].op != HV_NE) {
            cbm_free(CBM_MEM_CLASS_OTHER, s);
            return hv_unknown(&candidate, "invalid split premise");
        }
    }
    size_t header = candidate.size;
    s->compact = true;
    err = produce_body(s, p, c, &candidate);
    /* Counterexamples replace any proof prefix accumulated during search. */
    if (!err && s->reused && candidate.data[header] == 'P')
        candidate.data[2] = '2';
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    if (err)
        return hv_unknown(&candidate, err);
    hv_answer checked = hv_check_certificate(p, c, candidate.data);
    cbm_free(CBM_MEM_CLASS_OTHER, candidate.data);
    return checked;
}

/* A satisfiable conjunction supplies the nonvacuity witness for the whole
 * disjunction. Proof search below starts again with pristine premises. */
static hv_status formula_input(hv_search *s, const hv_formula *f) {
    hv_context ctx;
    for (int i = 0; i < f->pre.count; i++) {
        hv_init_clause(&ctx, s->params, &f->pre.clauses[i]);
        hv_status status = solve_conjunction(s, &ctx, NULL);
        if (status != CONTRADICTION)
            return status;
    }
    return CONTRADICTION;
}

static hv_status prove_formula_cases(hv_search *s, const hv_program *p, const hv_formula *f,
                                     hv_buffer *out, int count) {
    hv_context ctx;
    for (int i = 0; i < f->pre.count; i++) {
        hv_init_clause(&ctx, s->params, &f->pre.clauses[i]);
        hv_status status = prove_paths(s, p, &ctx, out, f->bad.clauses, count);
        if (status != CONTRADICTION)
            return status;
    }
    return CONTRADICTION;
}

static const char *produce_formula(hv_search *s, const hv_program *p, const hv_formula *f,
                                   hv_buffer *out) {
    const char *limit = "formula proof budget exceeded";
    size_t binding = out->size;
    hv_status status = formula_input(s, f);
    if (status == CONTRADICTION)
        return "inconsistent preconditions";
    if (status != WITNESS || !emit_input(out, s, 'P'))
        return limit;
    status = prove_formula_cases(s, p, f, out, f->bad.count);
    if (status == WITNESS) {
        /* Discard the partial derivation, retain the first counterexample,
         * and prove range safety on ALL precondition cases and paths. */
        out->size = binding;
        if (!emit_input(out, s, 'D'))
            return limit;
        status = prove_formula_cases(s, p, f, out, 0);
    }
    if (status == OUT_OF_RANGE)
        return "reachable return outside signed i32 range";
    return status == CONTRADICTION ? NULL : limit;
}

hv_answer hv_solve_formula(const hv_program *p, const hv_formula *f, const char *replay) {
    if (replay)
        return hv_check_formula(p, f, replay);
    hv_buffer candidate = {0};
    const char *error = hv_bind_formula(&candidate, p, f);
    if (error)
        return hv_unknown(&candidate, error);
    hv_search *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s)
        return hv_unknown(&candidate, "proof search allocation failed");
    s->params = p->params;
    error = produce_formula(s, p, f, &candidate);
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    if (error)
        return hv_unknown(&candidate, error);
    hv_answer answer = hv_check_formula(p, f, candidate.data);
    cbm_free(CBM_MEM_CLASS_OTHER, candidate.data);
    return answer;
}

static const char *check_open_goal(hv_search *s, const hv_contract *c, const hv_induction *spec,
                                   hv_obligation kind) {
    switch (kind) {
    case HV_INITIATION:
        return "invariant not established on entry";
    case HV_DEFINEDNESS:
        return "possible update outside signed i32 range";
    case HV_PRESERVATION:
        return "invariant not preserved";
    case HV_PROGRESS:
        return "termination not established";
    case HV_ZERO_EXIT:
    case HV_INDUCTIVE_EXIT: {
        /* A model at an abstract loop head may be unreachable. Only a
         * complete execution from the original arguments can refute. */
        hv_answer input = {0};
        for (int i = 0; i < s->params - 1; ++i)
            input.inputs[i] = s->model[i];
        uint64_t trips;
        bool holds;
        if (!hv_loop_trace(&spec->loop, c, &input, &trips, &holds) || holds)
            return "inductive invariant too weak to prove postcondition";
        return NULL;
    }
    default:
        return "unrecognized induction obligation";
    }
}

static const char *produce_loop(hv_search *s, int params, const hv_contract *c,
                                const hv_induction *spec, hv_buffer *output) {
    const char *limit = "induction proof budget exceeded";
    size_t binding = output->size;
    hv_context ctx;
    s->params = params;
    hv_init_context(&ctx, params, c);
    hv_status feasible = solve_conjunction(s, &ctx, NULL);
    if (feasible == CONTRADICTION)
        return "inconsistent preconditions";
    if (feasible != WITNESS || !emit_input(output, s, 'P'))
        return limit;
    s->params = params + 1;
    for (int i = 0; i < hv_obligation_count(spec); ++i) {
        hv_obligation kind = hv_induction_goal(&ctx, params, c, spec, i);
        hv_status status = solve_conjunction(s, &ctx, output);
        if (status == CONTRADICTION)
            continue;
        if (status != WITNESS)
            return limit;
        const char *error = check_open_goal(s, c, spec, kind);
        if (error)
            return error;
        output->size = binding;
        s->params = params;
        return emit_input(output, s, 'D') ? NULL : limit;
    }
    return NULL;
}

hv_answer hv_solve_loop(const hv_program *p, const hv_contract *c, const hv_induction *spec,
                        const char *replay, hv_loop_detail *detail) {
    if (replay)
        return hv_check_loop(p, c, spec, replay, detail);
    if (detail)
        *detail = (hv_loop_detail){0};
    hv_buffer candidate = {0};
    const char *err = hv_bind_induction(&candidate, p, c, spec);
    if (err)
        return hv_unknown(&candidate, err);
    hv_search *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s)
        return hv_unknown(&candidate, "proof search allocation failed");
    err = produce_loop(s, p->params, c, spec, &candidate);
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    if (err)
        return hv_unknown(&candidate, err);
    hv_answer checked = hv_check_loop(p, c, spec, candidate.data, detail);
    cbm_free(CBM_MEM_CLASS_OTHER, candidate.data);
    return checked;
}
