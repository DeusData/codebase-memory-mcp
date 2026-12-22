/*
 * Advisory interval propagation on the scalar DAG. Syntactic dominance is
 * independent of path feasibility. The analysis never supplies premises to
 * the proof kernel, and may retain impossible paths after a convex join.
 */
#include "bounds.h"
#include "kernel_internal.h"
#include "foundation/mem_core.h"

#include <string.h>

/* Wide endpoints make an empty range such as [INT32_MAX+1, INT32_MAX]
 * representable while refining a strict order. */
typedef struct {
    int64_t lo, hi;
} interval;

typedef struct {
    interval values[HV_PARAMS];
    bool possible;
} inputs;

typedef struct {
    inputs in;
    int predecessors;
    int idom, depth;
} block_info;

typedef struct {
    block_info blocks[HV_BLOCKS];
    int ready[HV_BLOCKS], count;
} flow;

static int64_t smaller(int64_t a, int64_t b) {
    return a < b ? a : b;
}

static int64_t larger(int64_t a, int64_t b) {
    return a > b ? a : b;
}

static interval lookup(const inputs *s, hv_term t) {
    return t.var == HV_CONST ? (interval){t.value, t.value} : s->values[t.var];
}

static interval hull(interval a, interval b) {
    return (interval){smaller(a.lo, b.lo), larger(a.hi, b.hi)};
}

static void exclude_singleton(interval *x, interval y) {
    if (y.lo != y.hi)
        return;
    if (x->lo == y.lo)
        x->lo++;
    else if (x->hi == y.hi)
        x->hi--;
}

static bool narrow(inputs *s, hv_pred p) {
    if (!s->possible)
        return false;
    if (p.left.var != HV_CONST && p.left.var == p.right.var) {
        s->possible = p.op == HV_EQ || p.op == HV_LE || p.op == HV_GE;
        return false;
    }
    interval x = lookup(s, p.left), y = lookup(s, p.right);
    interval a = x, b = y;
    switch (p.op) {
    case HV_EQ:
        a = b = (interval){larger(x.lo, y.lo), smaller(x.hi, y.hi)};
        break;
    case HV_NE:
        exclude_singleton(&a, y);
        exclude_singleton(&b, x);
        break;
    case HV_LT:
    case HV_LE:
        a.hi = smaller(x.hi, y.hi - (p.op == HV_LT));
        b.lo = larger(y.lo, x.lo + (p.op == HV_LT));
        break;
    case HV_GT:
    case HV_GE:
        a.lo = larger(x.lo, y.lo + (p.op == HV_GT));
        b.hi = smaller(y.hi, x.hi - (p.op == HV_GT));
        break;
    }
    if (a.lo > a.hi || b.lo > b.hi) {
        s->possible = false;
        return false;
    }
    if (p.left.var != HV_CONST)
        s->values[p.left.var] = a;
    if (p.right.var != HV_CONST)
        s->values[p.right.var] = b;
    return a.lo != x.lo || a.hi != x.hi || b.lo != y.lo || b.hi != y.hi;
}

/* Revisit the declared constraints after a branch narrows a parameter.
 * Capping rounds only reduces precision, as each step preserves every
 * concrete input satisfying the branch and the contract. */
static void refine(inputs *s, const hv_contract *c, const hv_pred *branch) {
    for (int round = 0; round <= HV_PARAMS && s->possible; round++) {
        bool changed = branch && narrow(s, *branch);
        for (int i = 0; i < c->count && s->possible; i++)
            changed |= narrow(s, c->requires_list[i]);
        if (!changed)
            break;
    }
}

static void join(inputs *dst, const inputs *src, int params) {
    if (!src->possible)
        return;
    if (!dst->possible) {
        *dst = *src;
        return;
    }
    for (int i = 0; i < params; i++)
        dst->values[i] = hull(dst->values[i], src->values[i]);
}

/* The predecessors of a block have final dominators by the time the block
 * is dequeued. Its parent is their lowest common ancestor in that tree. */
static int shared_dominator(const flow *f, int a, int b) {
    if (a < 0)
        return b;
    while (a != b) {
        if (f->blocks[a].depth > f->blocks[b].depth)
            a = f->blocks[a].idom;
        else
            b = f->blocks[b].idom;
    }
    return a;
}

static void propagate(flow *f, const hv_program *p, const hv_contract *c, int src, int dst,
                      hv_pred condition) {
    const block_info *parent = &f->blocks[src];
    block_info *child = &f->blocks[dst];
    if (parent->idom >= 0) {
        child->idom = shared_dominator(f, child->idom, src);
        inputs branch = parent->in;
        refine(&branch, c, &condition);
        join(&child->in, &branch, p->params);
    }
    if (--child->predecessors == 0)
        f->ready[f->count++] = dst;
}

static bool infer(flow *f, const hv_program *p, const hv_contract *c) {
    for (int i = 0; i < p->count; i++) {
        f->blocks[i].idom = -1;
        const hv_block *b = &p->blocks[i];
        if (!b->is_return) {
            f->blocks[b->yes].predecessors++;
            f->blocks[b->no].predecessors++;
        }
    }
    for (int i = 0; i < p->count; i++)
        if (!f->blocks[i].predecessors)
            f->ready[f->count++] = i;
    block_info *start = &f->blocks[p->entry];
    start->idom = p->entry;
    start->in.possible = true;
    for (int i = 0; i < p->params; i++)
        start->in.values[i] = (interval){INT32_MIN, INT32_MAX};
    refine(&start->in, c, NULL);
    for (int i = 0; i < f->count; i++) {
        int id = f->ready[i];
        block_info *info = &f->blocks[id];
        if (info->idom >= 0 && id != p->entry)
            info->depth = f->blocks[info->idom].depth + 1;
        const hv_block *b = &p->blocks[id];
        if (!b->is_return) {
            propagate(f, p, c, id, b->yes, b->test);
            propagate(f, p, c, id, b->no, hv_negate(b->test));
        }
    }
    return f->count == p->count;
}

static yyjson_mut_val *describe_range(yyjson_mut_doc *d, interval r) {
    yyjson_mut_val *v = yyjson_mut_obj(d);
    if (!v || !yyjson_mut_obj_add_int(d, v, "min", r.lo) ||
        !yyjson_mut_obj_add_int(d, v, "max", r.hi))
        return NULL;
    return v;
}

static bool describe_inputs(yyjson_mut_doc *d, yyjson_mut_val *row, const hv_program *p,
                            const inputs *s) {
    if (!s->possible)
        return yyjson_mut_obj_add_null(d, row, "inputs");
    yyjson_mut_val *items = yyjson_mut_obj_add_obj(d, row, "inputs");
    if (!items)
        return false;
    for (int i = 0; i < p->params; i++) {
        yyjson_mut_val *name = yyjson_mut_strcpy(d, p->names[i]);
        yyjson_mut_val *range = describe_range(d, s->values[i]);
        if (!name || !range || !yyjson_mut_obj_add(items, name, range))
            return false;
    }
    return true;
}

static bool describe_blocks(const flow *f, const hv_program *p, yyjson_mut_doc *d,
                            yyjson_mut_val *analysis) {
    yyjson_mut_val *rows = yyjson_mut_obj_add_arr(d, analysis, "blocks");
    if (!rows)
        return false;
    interval returns = {0};
    bool any = false;
    for (int i = 0; i < p->count; i++) {
        const block_info *info = &f->blocks[i];
        const hv_block *b = &p->blocks[i];
        const inputs *s = &info->in;
        yyjson_mut_val *row = yyjson_mut_arr_add_obj(d, rows);
        yyjson_mut_val *idom =
            i == p->entry || info->idom < 0 ? yyjson_mut_null(d) : yyjson_mut_int(d, info->idom);
        if (!row || !idom || !yyjson_mut_obj_add_int(d, row, "id", i) ||
            !yyjson_mut_obj_add_int(d, row, "line", b->line) ||
            !yyjson_mut_obj_add_val(d, row, "immediate_dominator", idom) ||
            !yyjson_mut_obj_add_str(d, row, "reachability",
                                    s->possible ? "possible" : "infeasible") ||
            !describe_inputs(d, row, p, s))
            return false;
        if (s->possible && b->is_return) {
            interval value = lookup(s, b->result);
            /* Only parameter returns encode an additive offset. Preserve the
             * mathematical interval even outside i32. A convex approximation
             * can flag a possible overflow but cannot establish a violation. */
            if (b->result.var != HV_CONST && b->result.value != 0) {
                value.lo += (int64_t)b->result.value;
                value.hi += (int64_t)b->result.value;
                bool outside = value.lo < INT32_MIN || value.hi > INT32_MAX;
                if (!yyjson_mut_obj_add_bool(d, row, "possible_i32_overflow", outside))
                    return false;
            }
            returns = any ? hull(returns, value) : value;
            any = true;
            if (!yyjson_mut_obj_add_val(d, row, "return_range", describe_range(d, value)))
                return false;
        } else if (!yyjson_mut_obj_add_null(d, row, "return_range"))
            return false;
    }
    return yyjson_mut_obj_add_val(d, analysis, "return_range",
                                  any ? describe_range(d, returns) : yyjson_mut_null(d));
}

bool hv_describe_flow(const hv_program *p, const hv_contract *c, yyjson_mut_doc *d,
                      yyjson_mut_val *o) {
    if (!d || !yyjson_mut_is_obj(o) || yyjson_mut_obj_get(o, "analysis") || !hv_valid_request(p, c))
        return false;
    for (int i = 0; i < p->params; i++) {
        if (!p->names[i][0])
            return false;
        for (int j = 0; j < i; j++)
            if (!strcmp(p->names[i], p->names[j]))
                return false;
    }
    flow *f = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*f));
    if (!f)
        return false;
    yyjson_mut_val *analysis = yyjson_mut_obj(d);
    bool ok = analysis && infer(f, p, c) &&
              yyjson_mut_obj_add_str(d, analysis, "method", "signed_i32_intervals") &&
              yyjson_mut_obj_add_str(d, analysis, "evidence", "inferred") &&
              yyjson_mut_obj_add_str(d, analysis, "dominance", "structural") &&
              describe_blocks(f, p, d, analysis) &&
              yyjson_mut_obj_add_val(d, o, "analysis", analysis);
    cbm_free(CBM_MEM_CLASS_OTHER, f);
    return ok;
}
