/* Convert the acyclic copy/branch subset to SSA and specialize joins by
 * predecessor. Both production and clean replay start from source again.
 * A local definition is exactly a constant or a previous version. The
 * substitution is total and effect free. Arithmetic stays on returns where
 * the ordinary kernel checks definedness, including unused proof branches. */
#include "ssa.h"
#include "kernel_internal.h"
#include <stdio.h>
#include <string.h>

static int join_id(int block, int slot) {
    return (block + 1) * (HV_SLOTS + 1) + slot;
}

static int version(const hv_ssa *ir, int block, int slot) {
    const hv_step *s = &ir->steps[block];
    return s->kind == HV_COPY && s->target == slot ? join_id(block, HV_SLOTS)
                                                   : ir->incoming[block][slot];
}

static bool readable(const hv_ssa *ir, int block, hv_term t, bool offset) {
    return t.var == HV_CONST ||
           (t.var >= 0 && t.var < ir->slots && ir->incoming[block][t.var] && (offset || !t.value));
}

static int common(const hv_ssa *ir, int a, int b) {
    /* Immediate dominators have smaller ids in topological order. */
    while (a != b) {
        if (a > b)
            a = ir->idom[a];
        else
            b = ir->idom[b];
    }
    return a;
}

static bool edge(hv_ssa *ir, int from, int to) {
    if (to <= from || to >= ir->count)
        return false;
    bool first = ir->predecessors[to]++ == 0;
    ir->idom[to] = first ? from : common(ir, ir->idom[to], from);
    for (int j = 0; j < ir->slots; j++) {
        int v = version(ir, from, j);
        int *current = &ir->incoming[to][j];
        if (first || !v)
            *current = v;
        else if (*current && *current != v)
            *current = join_id(to, j);
    }
    return true;
}

static bool validate_step(hv_ssa *ir, int i) {
    const hv_step *s = &ir->steps[i];
    if (s->line <= 0 || (i && !ir->predecessors[i]) ||
        (s->difference && (s->kind != HV_BRANCH || s->guard.op != HV_GT)))
        return false;
    switch (s->kind) {
    case HV_RETURN:
        return readable(ir, i, s->value, true);
    case HV_BRANCH:
        return (unsigned)s->guard.op <= HV_GE && s->yes != s->no &&
               readable(ir, i, s->guard.left, false) && readable(ir, i, s->guard.right, false) &&
               edge(ir, i, s->yes) && edge(ir, i, s->no);
    case HV_COPY:
        return s->target >= 0 && s->target < ir->slots &&
               (ir->writable[s->target] || !ir->incoming[i][s->target]) &&
               readable(ir, i, s->value, false) && edge(ir, i, s->yes);
    }
    return false;
}

typedef struct {
    hv_term values[HV_SLOTS];
} substitutions;

static hv_term lookup(const substitutions *env, hv_term t) {
    return t.var == HV_CONST ? t : env->values[t.var];
}

/* A branch adds an output node before either successor. Each linear scan
 * visits at most HV_BLOCKS original instructions. Never truncate a path. */
static bool specialize(const hv_ssa *ir, int i, substitutions env, hv_program *p) {
    while (ir->steps[i].kind == HV_COPY) {
        const hv_step *s = &ir->steps[i];
        env.values[s->target] = lookup(&env, s->value);
        i = s->yes;
    }
    if (p->count >= HV_BLOCKS)
        return false;
    const hv_step *s = &ir->steps[i];
    hv_block *b = &p->blocks[p->count++];
    *b = (hv_block){.line = s->line, .is_return = s->kind == HV_RETURN};
    if (b->is_return) {
        b->result = lookup(&env, s->value);
        if (s->value.var != HV_CONST) {
            int64_t value = (int64_t)b->result.value + s->value.value;
            if (value < INT32_MIN || value > INT32_MAX)
                return false;
            b->result.value = (int32_t)value;
        }
        return true;
    }
    b->test = (hv_pred){lookup(&env, s->guard.left), lookup(&env, s->guard.right), s->guard.op};
    b->yes = p->count;
    if (!specialize(ir, s->yes, env, p))
        return false;
    b->no = p->count;
    return specialize(ir, s->no, env, p);
}

bool hv_validate_ssa(hv_ssa *ir, hv_program *p, char *reason, size_t size) {
    if (!ir || !p || p->params < 0 || p->params > HV_PARAMS || ir->count < 1 ||
        ir->count > HV_BLOCKS || ir->slots < p->params || ir->slots > HV_SLOTS)
        return false;
    p->entry = p->count = 0;
    memset(ir->predecessors, 0, sizeof(ir->predecessors));
    memset(ir->incoming, 0, sizeof(ir->incoming));
    ir->idom[0] = -1;
    substitutions env = {0};
    for (int i = 0; i < ir->slots; i++) {
        if (!ir->names[i][0] || !memchr(ir->names[i], 0, HV_NAME) ||
            (i < p->params && strncmp(ir->names[i], p->names[i], HV_NAME)))
            return false;
        for (int j = 0; j < i; j++)
            if (!strcmp(ir->names[i], ir->names[j]))
                return false;
        if (i < p->params) {
            ir->incoming[0][i] = i + 1;
            env.values[i].var = i;
        }
    }
    for (int i = 0; i < ir->count; i++) {
        if (!validate_step(ir, i)) {
            if (reason && size)
                snprintf(reason, size, "line %d: invalid control flow or undefined local",
                         ir->steps[i].line);
            return false;
        }
    }
    /* Budget the longest branch path including fallthrough guards, even
     * when all of the source statements have the same indentation. */
    int depth[HV_BLOCKS] = {0};
    for (int i = 0; i < ir->count; i++) {
        const hv_step *s = &ir->steps[i];
        if (s->kind == HV_RETURN)
            continue;
        int n = depth[i] + (s->kind == HV_BRANCH);
        if (n > HV_NESTING) {
            if (reason && size)
                snprintf(reason, size, "branch budget exceeded");
            return false;
        }
        if (depth[s->yes] < n)
            depth[s->yes] = n;
        if (s->kind == HV_BRANCH && depth[s->no] < n)
            depth[s->no] = n;
    }
    if (!specialize(ir, 0, env, p)) {
        if (reason && size)
            snprintf(reason, size,
                     p->count >= HV_BLOCKS ? "specialization budget exceeded"
                                           : "local result outside signed i32");
        p->count = 0;
        return false;
    }
    return true;
}

static bool operand(yyjson_mut_doc *d, yyjson_mut_val *o, const char *label, const hv_ssa *ir,
                    int block, hv_term t) {
    yyjson_mut_val *v = yyjson_mut_obj_add_obj(d, o, label);
    if (!v)
        return false;
    if (t.var == HV_CONST)
        return yyjson_mut_obj_add_int(d, v, "constant", t.value);
    return yyjson_mut_obj_add_str(d, v, "slot", ir->names[t.var]) &&
           yyjson_mut_obj_add_int(d, v, "version", ir->incoming[block][t.var]) &&
           (!t.value || yyjson_mut_obj_add_int(d, v, "offset", t.value));
}

static bool describe_join(const hv_ssa *ir, int block, int slot, yyjson_mut_doc *d,
                          yyjson_mut_val *joins) {
    yyjson_mut_val *phi = yyjson_mut_obj(d);
    if (!phi || !yyjson_mut_arr_add_val(joins, phi) ||
        !yyjson_mut_obj_add_str(d, phi, "slot", ir->names[slot]) ||
        !yyjson_mut_obj_add_int(d, phi, "version", join_id(block, slot)))
        return false;
    yyjson_mut_val *args = yyjson_mut_obj_add_arr(d, phi, "incoming");
    if (!args)
        return false;
    for (int i = 0; i < block; i++) {
        const hv_step *s = &ir->steps[i];
        if (s->kind == HV_RETURN || (s->yes != block && (s->kind != HV_BRANCH || s->no != block)))
            continue;
        yyjson_mut_val *arg = yyjson_mut_obj(d);
        if (!arg || !yyjson_mut_arr_add_val(args, arg) ||
            !yyjson_mut_obj_add_int(d, arg, "predecessor", i) ||
            !yyjson_mut_obj_add_int(d, arg, "version", version(ir, i, slot)))
            return false;
    }
    return true;
}

static bool describe_step(const hv_ssa *ir, int i, yyjson_mut_doc *d, yyjson_mut_val *v) {
    const hv_step *s = &ir->steps[i];
    static const char *const cmp[] = {"==", "!=", "<", "<=", ">", ">="};
    switch (s->kind) {
    case HV_BRANCH:
        return yyjson_mut_obj_add_str(d, v, "kind", "branch") &&
               (!s->difference ||
                yyjson_mut_obj_add_str(d, v, "definedness", "i32 subtraction checked")) &&
               yyjson_mut_obj_add_str(d, v, "operator", cmp[s->guard.op]) &&
               operand(d, v, "left", ir, i, s->guard.left) &&
               operand(d, v, "right", ir, i, s->guard.right) &&
               yyjson_mut_obj_add_int(d, v, "true", s->yes) &&
               yyjson_mut_obj_add_int(d, v, "false", s->no);
    case HV_COPY:
        return yyjson_mut_obj_add_str(d, v, "kind", "copy") &&
               yyjson_mut_obj_add_str(d, v, "slot", ir->names[s->target]) &&
               yyjson_mut_obj_add_int(d, v, "version", version(ir, i, s->target)) &&
               operand(d, v, "value", ir, i, s->value) &&
               yyjson_mut_obj_add_int(d, v, "next", s->yes);
    case HV_RETURN:
        return yyjson_mut_obj_add_str(d, v, "kind", "return") &&
               operand(d, v, "value", ir, i, s->value);
    }
    return false;
}

bool hv_describe_ssa(const hv_ssa *ir, yyjson_mut_doc *d, yyjson_mut_val *o) {
    yyjson_mut_val *blocks = yyjson_mut_obj_add_arr(d, o, "ssa");
    if (!blocks)
        return false;
    for (int i = 0; i < ir->count; i++) {
        yyjson_mut_val *v = yyjson_mut_obj(d);
        if (!v || !yyjson_mut_arr_add_val(blocks, v) ||
            !yyjson_mut_obj_add_int(d, v, "line", ir->steps[i].line) ||
            !yyjson_mut_obj_add_int(d, v, "idom", ir->idom[i]) || !describe_step(ir, i, d, v))
            return false;
        if (ir->predecessors[i] < 2)
            continue;
        yyjson_mut_val *joins = yyjson_mut_obj_add_arr(d, v, "joins");
        if (!joins)
            return false;
        for (int j = 0; j < ir->slots; j++) {
            if (ir->incoming[i][j] == join_id(i, j) && !describe_join(ir, i, j, d, joins))
                return false;
        }
    }
    return true;
}

/* d[i][j] bounds input[i]-input[j]. Index HV_PARAMS is the constant zero.
 * All entries start finite from the type ranges. A path sum is an upper
 * bound by transitivity. Even on inconsistent inputs the nine relaxation
 * rounds (three sums per entry per round at most with in-place updates)
 * stay within int64. A negative diagonal never authorizes a proof. */
enum { ZERO = HV_PARAMS };
typedef int64_t differences[HV_PARAMS + 1][HV_PARAMS + 1];

static void constrain(differences d, hv_term a, hv_term b, bool strict) {
    int i = a.var == HV_CONST ? ZERO : a.var;
    int j = b.var == HV_CONST ? ZERO : b.var;
    int64_t bound = (int64_t)b.value - a.value - strict;
    if (d[i][j] > bound)
        d[i][j] = bound;
}

static void add_bounds(differences d, const hv_pred *facts, int count) {
    for (int i = 0; i < count; ++i) {
        hv_pred a = facts[i];
        if (a.op == HV_EQ || a.op == HV_LT || a.op == HV_LE)
            constrain(d, a.left, a.right, a.op == HV_LT);
        if (a.op == HV_EQ || a.op == HV_GT || a.op == HV_GE)
            constrain(d, a.right, a.left, a.op == HV_GT);
    }
}

static bool close_bounds(differences d, const hv_contract *c, const hv_pred *path, int depth) {
    for (int i = 0; i <= ZERO; i++)
        for (int j = 0; j <= ZERO; j++)
            d[i][j] = i == j      ? 0
                      : i == ZERO ? -(int64_t)INT32_MIN
                      : j == ZERO ? INT32_MAX
                                  : UINT32_MAX;
    add_bounds(d, c->requires_list, c->count);
    if (depth)
        add_bounds(d, path, depth);
    for (int k = 0; k <= ZERO; k++) {
        if (d[k][k] < 0)
            return false;
        for (int i = 0; i <= ZERO; i++) {
            for (int j = 0; j <= ZERO; j++) {
                int64_t bound = d[i][k] + d[k][j];
                if (d[i][j] > bound)
                    d[i][j] = bound;
            }
        }
        for (int i = 0; i <= ZERO; i++)
            if (d[i][i] < 0)
                return false;
    }
    return true;
}

/* Walk the specialized tree and the original CFG together. The former
 * resolves each predicate to entry values. The latter records which
 * comparisons actually evaluate a subtraction. Do not import any fact
 * from a skipped operand or from the comparison being justified. */
typedef struct {
    const hv_ssa *ir;
    const hv_program *p;
    const hv_contract *c;
    hv_pred path[HV_NESTING];
} guard_path;

static bool check_paths(guard_path *g, int index, int block, int depth) {
    const hv_step *s = &g->ir->steps[index];
    while (s->kind == HV_COPY) {
        index = s->yes;
        s = &g->ir->steps[index];
    }
    const hv_block *b = &g->p->blocks[block];
    if (s->kind == HV_RETURN)
        return b->is_return;
    if (b->is_return || depth >= HV_NESTING)
        return false;
    if (s->difference) {
        int x = s->guard.left.var, y = s->guard.right.var;
        if (s->guard.op != HV_GT || x < 0 || y < 0 || x >= g->p->params || y >= g->p->params ||
            g->ir->incoming[index][x] != x + 1 || g->ir->incoming[index][y] != y + 1)
            return false;
        differences d;
        /* A negative cycle discharges just this unreachable path. Every
         * accepted proof must separately witness a feasible initial input. */
        if (!close_bounds(d, g->c, g->path, depth))
            return true;
        if (d[x][y] > INT32_MAX || d[y][x] > -(int64_t)INT32_MIN)
            return false;
    }
    g->path[depth] = b->test;
    if (!check_paths(g, s->yes, b->yes, depth + 1))
        return false;
    g->path[depth] = hv_negate(b->test);
    return check_paths(g, s->no, b->no, depth + 1);
}

/* Requires a validated SSA program and scalar contract. */
bool hv_defined_guards(const hv_ssa *ir, const hv_program *p, const hv_contract *c) {
    for (int i = 0; i < ir->count; i++) {
        if (ir->steps[i].difference) {
            guard_path g = {.ir = ir, .p = p, .c = c};
            return !hv_conflicting_bounds(c) && check_paths(&g, 0, p->entry, 0);
        }
    }
    return true;
}
bool hv_conflicting_bounds(const hv_contract *c) {
    differences d;
    return !close_bounds(d, c, NULL, 0);
}
