/*
 * Native checker for the pure signed-i32 scalar profile. Each leaf checks a
 * contradiction from path premises and the negated postcondition. Proof terms
 * split a disequality into strict orders or add a list of inequalities whose
 * variables cancel, leaving a positive constant <= 0. No search in replay.
 */
#include "loop_internal.h"
#include "foundation/mem_core.h"

#include <stdio.h>
#include <string.h>

/* The HV1 field widths must change together with the profile. */
_Static_assert(HV_PARAMS < 16 && HV_NODES < 16 && HV_GE < 16, "one-digit fields");
_Static_assert(HV_BLOCKS < 256 && HV_REQUIRES < 256 && HV_NAME <= 256 && HV_FACTS <= 256 &&
                   HV_CLAUSES < 256,
               "two-digit fields");

static bool valid_term(hv_term term, int params, bool post) {
    return term.var == HV_CONST || (post && term.var == HV_RESULT) ||
           (term.var >= 0 && term.var < params);
}

static bool valid_pred(hv_pred p, int params, bool post) {
    return (p.left.var == HV_CONST || !p.left.value) &&
           (p.right.var == HV_CONST || !p.right.value) && (unsigned)p.op <= HV_GE &&
           valid_term(p.left, params, post) && valid_term(p.right, params, post);
}

/* Check both successors of every block, then rule out cycles using indegrees.
 * This bounds the number of path premises irrespective of proof contents. */
static bool valid_cfg(const hv_program *p) {
    int indegree[HV_BLOCKS] = {0};
    int ready[HV_BLOCKS];
    int count = 0;
    for (int i = 0; i < p->count; i++) {
        const hv_block *b = &p->blocks[i];
        if (b->is_return) {
            if (!valid_term(b->result, p->params, false))
                return false;
        } else {
            if (!valid_pred(b->test, p->params, false) || b->yes < 0 || b->yes >= p->count ||
                b->no < 0 || b->no >= p->count)
                return false;
            indegree[b->yes]++;
            indegree[b->no]++;
        }
    }
    for (int i = 0; i < p->count; i++) {
        if (!indegree[i])
            ready[count++] = i;
    }
    for (int i = 0; i < count; i++) {
        const hv_block *b = &p->blocks[ready[i]];
        if (b->is_return)
            continue;
        if (--indegree[b->yes] == 0)
            ready[count++] = b->yes;
        if (--indegree[b->no] == 0)
            ready[count++] = b->no;
    }
    return count == p->count;
}

static bool valid_program(const hv_program *p) {
    if (!p || p->params < 0 || p->params > HV_PARAMS || p->count <= 0 || p->count > HV_BLOCKS ||
        p->entry < 0 || p->entry >= p->count)
        return false;
    for (int i = 0; i < p->params; i++) {
        if (!memchr(p->names[i], 0, HV_NAME))
            return false;
    }
    return valid_cfg(p);
}

bool hv_valid_request(const hv_program *p, const hv_contract *c) {
    if (!c || c->count < 0 || c->count > HV_REQUIRES || !valid_program(p))
        return false;
    for (int i = 0; i < c->count; i++) {
        if (!valid_pred(c->requires_list[i], p->params, false))
            return false;
    }
    return valid_pred(c->ensures, p->params, true);
}

hv_pred hv_negate(hv_pred p) {
    static const hv_op inverse[] = {[HV_EQ] = HV_NE, [HV_NE] = HV_EQ, [HV_LT] = HV_GE,
                                    [HV_LE] = HV_GT, [HV_GT] = HV_LE, [HV_GE] = HV_LT};
    p.op = inverse[p.op];
    return p;
}

static hv_pred substitute(hv_pred bad, hv_term result) {
    if (bad.left.var == HV_RESULT)
        bad.left = result;
    if (bad.right.var == HV_RESULT)
        bad.right = result;
    return bad;
}

hv_pred hv_bad_return(const hv_contract *c, hv_term result) {
    return substitute(hv_negate(c->ensures), result);
}

/* A bad clause is already negated. Substitute on both sides, including
 * occurrences of the result in several atoms of the same conjunction. */
void hv_append_bad(hv_context *ctx, const hv_clause *bad, hv_term result) {
    for (int i = 0; i < bad->count; i++)
        ctx->facts[ctx->count++] = substitute(bad->atoms[i], result);
}

static void init_ranges(hv_context *ctx, int params) {
    ctx->count = 0;
    for (int i = 0; i < params; i++) {
        hv_term var = {.var = i};
        ctx->facts[ctx->count++] = (hv_pred){var, {HV_CONST, INT32_MIN}, HV_GE};
        ctx->facts[ctx->count++] = (hv_pred){var, {HV_CONST, INT32_MAX}, HV_LE};
    }
}

void hv_init_context(hv_context *ctx, int params, const hv_contract *c) {
    init_ranges(ctx, params);
    for (int i = 0; i < c->count; i++)
        ctx->facts[ctx->count++] = c->requires_list[i];
}

void hv_init_clause(hv_context *ctx, int params, const hv_clause *clause) {
    init_ranges(ctx, params);
    for (int i = 0; i < clause->count; i++)
        ctx->facts[ctx->count++] = clause->atoms[i];
}

/* Text wire format, canonical lowercase hex with fixed field widths. Header
 * is reconstructed from the caller's validated request, never used to define
 * the theorem. No native struct padding, pointer values or host endianness. */
bool hv_emit(hv_buffer *b, char tag) {
    if (b->size + 1 >= b->capacity) {
        if (b->capacity >= HV_CERT_BYTES)
            return false;
        size_t next = b->capacity ? 2 * b->capacity : 256;
        char *data = cbm_realloc(CBM_MEM_CLASS_OTHER, b->data, next);
        if (!data)
            return false;
        b->capacity = next;
        b->data = data;
    }
    b->data[b->size++] = tag;
    b->data[b->size] = '\0';
    return true;
}

bool hv_emit_hex(hv_buffer *b, uint32_t value, int width) {
    static const char digits[] = "0123456789abcdef";
    for (int i = width - 1; i >= 0; i--) {
        if (!hv_emit(b, digits[(value >> (4 * i)) & 15u]))
            return false;
    }
    return true;
}

static bool bind_term(hv_buffer *b, hv_term term) {
    if (term.var == HV_CONST)
        return hv_emit(b, 'K') && hv_emit_hex(b, (uint32_t)term.value, 8);
    if (term.value)
        return hv_emit(b, 'A') && hv_emit_hex(b, (uint32_t)term.var, 1) &&
               hv_emit_hex(b, (uint32_t)term.value, 8);
    return term.var == HV_RESULT ? hv_emit(b, 'R') : hv_emit_hex(b, (uint32_t)term.var, 1);
}

bool hv_bind_pred(hv_buffer *b, hv_pred p) {
    return hv_emit_hex(b, (uint32_t)p.op, 1) && bind_term(b, p.left) && bind_term(b, p.right);
}

static bool bind_block(hv_buffer *b, const hv_block *block) {
    if (!hv_emit_hex(b, (uint32_t)block->line, 8))
        return false;
    if (block->is_return)
        return hv_emit(b, 'R') && bind_term(b, block->result);
    return hv_emit(b, 'B') && hv_bind_pred(b, block->test) &&
           hv_emit_hex(b, (uint32_t)block->yes, 2) && hv_emit_hex(b, (uint32_t)block->no, 2);
}

static bool bind_program(hv_buffer *b, const hv_program *p, char kind) {
    if (!hv_emit(b, 'H') || !hv_emit(b, kind) || !hv_emit(b, '1') ||
        !hv_emit_hex(b, (uint32_t)p->params, 1))
        return false;
    for (int i = 0; i < p->params; i++) {
        size_t n = strlen(p->names[i]);
        if (!hv_emit_hex(b, (uint32_t)n, 2))
            return false;
        for (size_t j = 0; j < n; j++)
            if (!hv_emit_hex(b, (unsigned char)p->names[i][j], 2))
                return false;
    }
    if (!hv_emit_hex(b, (uint32_t)p->count, 2) || !hv_emit_hex(b, (uint32_t)p->entry, 2))
        return false;
    for (int i = 0; i < p->count; i++)
        if (!bind_block(b, &p->blocks[i]))
            return false;
    return true;
}

static bool bind_request(hv_buffer *b, const hv_program *p, const hv_contract *c) {
    if (!bind_program(b, p, 'V') || !hv_emit_hex(b, (uint32_t)c->count, 2))
        return false;
    for (int i = 0; i < c->count; i++)
        if (!hv_bind_pred(b, c->requires_list[i]))
            return false;
    return hv_bind_pred(b, c->ensures) && hv_emit(b, ':');
}

static bool valid_dnf(const hv_dnf *dnf, int params, bool post) {
    if (dnf->count < 0 || dnf->count > HV_CLAUSES)
        return false;
    for (int i = 0; i < dnf->count; i++) {
        const hv_clause *q = &dnf->clauses[i];
        if (q->count < 0 || q->count > HV_REQUIRES)
            return false;
        for (int j = 0; j < q->count; j++)
            if (!valid_pred(q->atoms[j], params, post))
                return false;
    }
    return true;
}

static bool bind_dnf(hv_buffer *b, const hv_dnf *dnf) {
    if (!hv_emit_hex(b, (uint32_t)dnf->count, 2))
        return false;
    for (int i = 0; i < dnf->count; i++) {
        const hv_clause *q = &dnf->clauses[i];
        if (!hv_emit_hex(b, (uint32_t)q->count, 2))
            return false;
        for (int j = 0; j < q->count; j++)
            if (!hv_bind_pred(b, q->atoms[j]))
                return false;
    }
    return true;
}

/* HF1 uses the HV1 program fields followed by two counted lists of counted
 * clauses. Their order fixes the obligation order in the derivation. */
const char *hv_bind_formula(hv_buffer *b, const hv_program *p, const hv_formula *f) {
    if (!f || !valid_program(p) || !valid_dnf(&f->pre, p->params, false) ||
        !valid_dnf(&f->bad, p->params, true))
        return "invalid or cyclic formula model";
    for (int i = 0; i < p->params; i++) {
        if (!p->names[i][0])
            return "empty formula parameter name";
        for (int j = 0; j < i; j++)
            if (!strcmp(p->names[i], p->names[j]))
                return "duplicate formula parameter name";
    }
    if (!bind_program(b, p, 'F') || !bind_dnf(b, &f->pre) || !bind_dnf(b, &f->bad) ||
        !hv_emit(b, ':'))
        return "formula certificate allocation failed";
    return NULL;
}

typedef struct {
    const char *cursor, *end;
    int steps, returns;
    bool compact, used;
    unsigned next;
    const char *lemmas[16];
} hv_reader;

static bool read_hex(hv_reader *r, int width, uint32_t *value) {
    if (r->end - r->cursor < width)
        return false;
    uint32_t bits = 0;
    for (int i = 0; i < width; i++) {
        unsigned char ch = (unsigned char)*r->cursor++;
        if (ch >= '0' && ch <= '9')
            bits = (bits << 4) + (ch - '0');
        else if (ch >= 'a' && ch <= 'f')
            bits = (bits << 4) + (ch - 'a' + 10u);
        else
            return false;
    }
    *value = bits;
    return true;
}

static int32_t eval_term(hv_term t, const hv_answer *a) {
    if (t.var == HV_CONST)
        return t.value;
    return t.var == HV_RESULT ? a->result : a->inputs[t.var];
}

bool hv_eval_pred(hv_pred pred, const hv_answer *a) {
    int32_t l = eval_term(pred.left, a);
    int32_t r = eval_term(pred.right, a);
    switch (pred.op) {
    case HV_EQ:
        return l == r;
    case HV_NE:
        return l != r;
    case HV_LT:
        return l < r;
    case HV_LE:
        return l <= r;
    case HV_GT:
        return l > r;
    case HV_GE:
        return l >= r;
    }
    return false;
}

/* Every certificate contains a concrete legal input. For a proof this guards
 * against vacuity. For a refutation we compute the trace instead of trusting
 * an asserted failing line. */
static bool read_input(hv_reader *r, int params, hv_answer *a) {
    for (int i = 0; i < params; i++) {
        uint32_t n = 0;
        if (!read_hex(r, 8, &n))
            return false;
        a->inputs[i] = n <= INT32_MAX ? (int32_t)n : -1 - (int32_t)(UINT32_MAX - n);
    }
    return true;
}

static bool trace_input(hv_reader *r, const hv_program *p, hv_answer *a) {
    int id = p->entry;
    for (int i = 0; i < p->count; i++) {
        const hv_block *block = &p->blocks[id];
        r->steps++;
        if (block->is_return) {
            a->line = block->line;
            int64_t value = eval_term(block->result, a);
            if (block->result.var >= 0)
                value += block->result.value;
            if (value < INT32_MIN || value > INT32_MAX)
                return false;
            a->result = (int32_t)value;
            return true;
        }
        id = hv_eval_pred(block->test, a) ? block->yes : block->no;
    }
    return false;
}

static bool check_input(hv_reader *r, const hv_program *p, const hv_contract *c, hv_answer *a) {
    if (!read_input(r, p->params, a))
        return false;
    for (int i = 0; i < c->count; i++)
        if (!hv_eval_pred(c->requires_list[i], a))
            return false;
    return trace_input(r, p, a);
}

/* A reference 2*i selects left<=right, 2*i+1 selects right<=left.
 * For strict integer order use x<y iff x-y+1<=0. At most nine premises
 * contribute a difference of two i32 values, so int64_t suffices. */
static bool check_sum(hv_reader *r, const hv_context *ctx) {
    uint32_t count = 0;
    if (!read_hex(r, 1, &count) || count == 0 || count > HV_NODES)
        return false;
    int balance[HV_PARAMS] = {0};
    int64_t constant = 0;
    for (uint32_t i = 0; i < count; i++) {
        uint32_t ref = 0;
        if (!read_hex(r, 3, &ref) || ref / 2 >= (uint32_t)ctx->count)
            return false;
        hv_pred fact = ctx->facts[ref / 2];
        bool reverse = (ref & 1u) != 0;
        if (fact.op != HV_EQ && (reverse ? (fact.op != HV_GT && fact.op != HV_GE)
                                         : (fact.op != HV_LT && fact.op != HV_LE)))
            return false;
        hv_term x = reverse ? fact.right : fact.left;
        hv_term y = reverse ? fact.left : fact.right;
        constant += (int64_t)x.value - y.value;
        if (x.var != HV_CONST)
            balance[x.var]++;
        if (y.var != HV_CONST)
            balance[y.var]--;
        if (fact.op == HV_GT || fact.op == HV_LT)
            constant++;
    }
    for (int i = 0; i < HV_PARAMS; i++)
        if (balance[i] != 0)
            return false;
    return constant > 0;
}

/* An HV2 slot stores only the bytes of a previously checked literal sum.
 * Read the directed premise indices against the CURRENT local context.
 * No reference can name another reference, an unchecked sum or a future
 * node. The certificate buffer is immutable for the duration of replay. */
static bool check_order_term(hv_reader *r, const hv_context *ctx, char tag) {
    if (tag == 'C') {
        const char *start = r->cursor;
        if (!check_sum(r, ctx))
            return false;
        if (r->compact)
            r->lemmas[r->next++ % 16] = start;
        return true;
    }
    uint32_t slot;
    if (!r->compact || tag != 'L' || !read_hex(r, 1, &slot) || !r->lemmas[slot])
        return false;
    hv_reader local = {.cursor = r->lemmas[slot], .end = r->cursor};
    r->used = true;
    return check_sum(&local, ctx);
}

/* Check the tree S(index, x<y proof, x>y proof) | C(sum proof) | L(slot). Changing
 * an NE premise is local to the split. Every exit restores the outer scope
 * on success, and any error abandons the entire request. */
static bool check_leaf(hv_reader *r, hv_context *ctx) {
    int split[HV_FACTS];
    int depth = 0;
    while (r->cursor < r->end && ++r->steps <= HV_VISITS) {
        char tag = *r->cursor++;
        if (tag == 'S') {
            uint32_t i = 0;
            if (!read_hex(r, 2, &i) || i >= (uint32_t)ctx->count || ctx->facts[i].op != HV_NE)
                return false;
            split[depth++] = (int)i;
            ctx->facts[i].op = HV_LT;
            continue;
        }
        if (!check_order_term(r, ctx, tag))
            return false;
        while (depth && ctx->facts[split[depth - 1]].op == HV_GT)
            ctx->facts[split[--depth]].op = HV_NE;
        if (!depth)
            return true;
        ctx->facts[split[depth - 1]].op = HV_GT;
    }
    return false;
}

typedef struct {
    int block, depth;
    hv_pred premise;
} hv_pending;

static bool check_return(hv_reader *r, hv_context *ctx, hv_term t, const hv_clause *bad,
                         int count) {
    int base = ctx->count;
    /* Input bounds imply one side. Independently refute crossing the
     * other, then discard that premise before checking the postcondition. */
    if (t.var >= 0 && t.value) {
        hv_term bound = {HV_CONST, t.value > 0 ? INT32_MAX : INT32_MIN};
        ctx->facts[ctx->count++] = (hv_pred){t, bound, t.value > 0 ? HV_GT : HV_LT};
        if (!check_leaf(r, ctx))
            return false;
        ctx->count = base;
    }
    for (int i = 0; i < count; i++) {
        hv_append_bad(ctx, &bad[i], t);
        if (!check_leaf(r, ctx))
            return false;
        ctx->count = base;
    }
    r->returns++;
    return true;
}

/* Check every return in lexical successor order. The proof stream cannot
 * choose which blocks, successors or clauses the checker visits. */
static bool check_paths(hv_reader *r, const hv_program *p, hv_context *ctx, const hv_clause *bad,
                        int count) {
    hv_pending pending[HV_BLOCKS];
    int size = 0;
    int id = p->entry;
    while (++r->steps <= HV_VISITS) {
        const hv_block *block = &p->blocks[id];
        if (!block->is_return) {
            pending[size++] = (hv_pending){block->no, ctx->count, hv_negate(block->test)};
            ctx->facts[ctx->count++] = block->test;
            id = block->yes;
            continue;
        }
        if (!check_return(r, ctx, block->result, bad, count))
            return false;
        if (!size)
            return true;
        hv_pending next = pending[--size];
        ctx->count = next.depth;
        ctx->facts[ctx->count++] = next.premise;
        id = next.block;
    }
    return false;
}

static bool verify_body(hv_reader *r, const hv_program *p, const hv_contract *c, hv_answer *a) {
    if (r->cursor == r->end)
        return false;
    char tag = *r->cursor++;
    if ((tag != 'P' && tag != 'D') || !check_input(r, p, c, a))
        return false;
    bool proof = tag == 'P';
    if (proof != hv_eval_pred(c->ensures, a))
        return false;
    if (proof) {
        hv_context ctx;
        hv_init_context(&ctx, p->params, c);
        hv_clause bad = {.count = 1, .atoms = {hv_negate(c->ensures)}};
        if (!check_paths(r, p, &ctx, &bad, 1))
            return false;
    }
    if (r->cursor != r->end)
        return false;
    a->verdict = proof ? HV_PROVEN : HV_DISPROVEN;
    a->steps = r->steps;
    if (proof)
        snprintf(a->reason, sizeof(a->reason),
                 "Checked signed i32 order proof for %d return path%s", r->returns,
                 r->returns == 1 ? "" : "s");
    else
        snprintf(a->reason, sizeof(a->reason),
                 "Concrete input violates the postcondition at line %d", a->line);
    return true;
}

hv_answer hv_unknown(hv_buffer *output, const char *reason) {
    cbm_free(CBM_MEM_CLASS_OTHER, output->data);
    hv_answer answer = {0};
    snprintf(answer.reason, sizeof(answer.reason), "%s", reason);
    return answer;
}

const char *hv_bind_statement(hv_buffer *binding, const hv_program *p, const hv_contract *c) {
    if (!hv_valid_request(p, c))
        return "invalid or cyclic scalar model";
    if (!bind_request(binding, p, c))
        return "certificate allocation failed";
    return NULL;
}

static const char *read_certificate(hv_buffer *output, const char *replay, hv_reader *reader) {
    size_t header = output->size;
    if (!replay || strncmp(replay, output->data, header) != 0)
        return "certificate binding mismatch";
    for (const char *s = replay + header; *s; s++) {
        if (!hv_emit(output, *s))
            return "certificate budget exceeded";
    }
    *reader = (hv_reader){.cursor = output->data + header, .end = output->data + output->size};
    return NULL;
}

hv_answer hv_check_certificate(const hv_program *p, const hv_contract *c, const char *replay) {
    hv_buffer output = {0};
    const char *error = hv_bind_statement(&output, p, c);
    bool compact = replay && !strncmp(replay, "HV2", 3);
    if (!error && compact)
        output.data[2] = '2';
    hv_reader r;
    if (!error)
        error = read_certificate(&output, replay, &r);
    if (error)
        return hv_unknown(&output, error);
    hv_answer answer = {0};
    r.compact = compact;
    if (!verify_body(&r, p, c, &answer) || (compact && !r.used))
        return hv_unknown(&output,
                          r.steps > HV_VISITS ? "replay budget exceeded" : "invalid certificate");
    answer.certificate = output.data;
    return answer;
}

static bool eval_dnf(const hv_dnf *dnf, const hv_answer *a) {
    for (int i = 0; i < dnf->count; i++) {
        const hv_clause *q = &dnf->clauses[i];
        int j = 0;
        while (j < q->count && hv_eval_pred(q->atoms[j], a))
            j++;
        if (j == q->count)
            return true;
    }
    return false;
}

static bool verify_formula_body(hv_reader *r, const hv_program *p, const hv_formula *f,
                                hv_answer *a) {
    if (r->cursor == r->end)
        return false;
    char tag = *r->cursor++;
    if ((tag != 'P' && tag != 'D') || !read_input(r, p->params, a) || !eval_dnf(&f->pre, a) ||
        !trace_input(r, p, a) || eval_dnf(&f->bad, a) != (tag == 'D'))
        return false;
    /* A refutation supplies a concrete bad execution. HF1 also requires
     * universal range coverage even for D, so no other path can overflow. */
    int count = tag == 'P' ? f->bad.count : 0;
    for (int i = 0; i < f->pre.count; i++) {
        hv_context ctx;
        hv_init_clause(&ctx, p->params, &f->pre.clauses[i]);
        if (!check_paths(r, p, &ctx, f->bad.clauses, count))
            return false;
    }
    if (r->cursor != r->end)
        return false;
    a->verdict = tag == 'P' ? HV_PROVEN : HV_DISPROVEN;
    a->steps = r->steps;
    if (tag == 'P')
        snprintf(a->reason, sizeof(a->reason),
                 "Checked %d precondition clauses and %d negated postcondition clauses over %d "
                 "return cases",
                 f->pre.count, f->bad.count, r->returns);
    else
        snprintf(a->reason, sizeof(a->reason),
                 "Concrete input violates the Boolean postcondition at line %d", a->line);
    return true;
}

hv_answer hv_check_formula(const hv_program *p, const hv_formula *f, const char *replay) {
    hv_buffer output = {0};
    const char *error = hv_bind_formula(&output, p, f);
    hv_reader r;
    if (!error)
        error = read_certificate(&output, replay, &r);
    if (error)
        return hv_unknown(&output, error);
    hv_answer answer = {0};
    if (!verify_formula_body(&r, p, f, &answer))
        return hv_unknown(&output, r.steps > HV_VISITS ? "replay budget exceeded"
                                                       : "invalid formula certificate");
    answer.certificate = output.data;
    return answer;
}

static bool verify_loop_body(hv_reader *r, int params, const hv_contract *c,
                             const hv_induction *spec, hv_answer *a, hv_loop_detail *detail) {
    if (r->cursor == r->end)
        return false;
    char tag = *r->cursor++;
    bool holds = false;
    uint64_t trips = 0;
    if ((tag != 'P' && tag != 'D') || !read_input(r, params, a) ||
        !hv_loop_trace(&spec->loop, c, a, &trips, &holds) || holds != (tag == 'P'))
        return false;
    int goals = holds ? hv_obligation_count(spec) : 0;
    for (int i = 0; i < goals; i++) {
        hv_context ctx;
        (void)hv_induction_goal(&ctx, params, c, spec, i);
        if (!check_leaf(r, &ctx))
            return false;
    }
    if (r->cursor != r->end)
        return false;
    a->steps = r->steps + 1;
    a->verdict = holds ? HV_PROVEN : HV_DISPROVEN;
    if (holds)
        snprintf(a->reason, sizeof(a->reason),
                 "Checked %d induction obligations including termination", goals);
    else
        snprintf(a->reason, sizeof(a->reason),
                 "Concrete loop execution violates the postcondition at line %d", a->line);
    if (detail)
        *detail = (hv_loop_detail){.obligations = goals, .iterations = holds ? 0 : trips};
    return true;
}

hv_answer hv_check_loop(const hv_program *p, const hv_contract *c, const hv_induction *spec,
                        const char *replay, hv_loop_detail *detail) {
    if (detail)
        *detail = (hv_loop_detail){0};
    hv_buffer output = {0};
    const char *error = hv_bind_induction(&output, p, c, spec);
    hv_reader r;
    if (!error)
        error = read_certificate(&output, replay, &r);
    if (error)
        return hv_unknown(&output, error);
    hv_answer answer = {0};
    if (!verify_loop_body(&r, p->params, c, spec, &answer, detail))
        return hv_unknown(&output, r.steps > HV_VISITS ? "replay budget exceeded"
                                                       : "invalid loop certificate");
    answer.certificate = output.data;
    return answer;
}
