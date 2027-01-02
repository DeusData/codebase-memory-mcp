/* java_scope.c: the scope of Java's pattern variables (java_scope.h). */
#include "java_scope.h"

#ifdef CBM_ENABLE_TEST_SEAMS
#include <stdatomic.h>
#endif
#include <string.h>

enum { FIRST_VARS = 32, FIRST_FRAMES = 32, FIRST_FLOWS = 64 };

/* A joining node whose operands are being read, one after the other. */
struct cbm_java_scope_frame {
    TSNode node;
    char op; /* cbm_java_logic_op, '?' for `? :`, '(' for the others */
    uint8_t step;
    cbm_java_pattern_list_t when_true;
    cbm_java_pattern_list_t when_false;
};

static const cbm_java_pattern_list_t NO_VARS = {-1, -1};

static bool is_kind(TSNode node, const char *kind) {
    return !ts_node_is_null(node) && strcmp(ts_node_type(node), kind) == 0;
}

/* The first or the last child that is neither a token nor a comment. */
static TSNode inner_child(TSNode node, bool first) {
    TSNode found = {0};
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    while (more && !(first && !ts_node_is_null(found))) {
        TSNode child = ts_tree_cursor_current_node(&cursor);
        if (ts_node_is_named(child) && !ts_node_is_extra(child)) {
            found = child;
        }
        more = ts_tree_cursor_goto_next_sibling(&cursor);
    }
    ts_tree_cursor_delete(&cursor);
    return found;
}

static TSNode field_of(TSNode node, const char *field) {
    return ts_node_child_by_field_name(node, field, (uint32_t)strlen(field));
}

char cbm_java_logic_op(TSNode node) {
    TSNode op = field_of(node, "operator");
    const char *text = ts_node_is_null(op) ? "" : ts_node_type(op);
    return strcmp(text, "&&") == 0 || strcmp(text, "||") == 0 || strcmp(text, "!") == 0 ? text[0]
                                                                                        : 0;
}

static char join_of(TSNode node) {
    if (is_kind(node, "parenthesized_expression") || is_kind(node, "guard")) {
        return '(';
    }
    if (is_kind(node, "ternary_expression")) {
        return '?';
    }
    return is_kind(node, "binary_expression") || is_kind(node, "unary_expression")
               ? cbm_java_logic_op(node)
               : 0;
}

bool cbm_java_joins_conditions(TSNode node) {
    return !ts_node_is_null(node) && join_of(node) != 0;
}

/* What a statement can do (JLS 14.22). */
enum {
    FLOW_COMPLETES = 1, /* control can run off its end */
    FLOW_BREAK = 2,     /* a plain `break` in it leaves something around it */
    FLOW_CONTINUE = 4,  /* ... a plain `continue` */
    FLOW_LABELLED = 8,  /* a `break` or `continue` with a label stands in it */
    FLOW_DEFAULT = 16,  /* an arm of a `switch` that has the `default` label */
    FLOW_LEFT = 32,     /* a loop that a plain `break` leaves */
    FLOW_JUMPS = FLOW_BREAK | FLOW_CONTINUE | FLOW_LABELLED
};

enum {
    STMT_LEAF,
    STMT_LIST, /* a block, or an arm of an old-style switch */
    STMT_IF,
    STMT_LABEL,
    STMT_LOOP,
    STMT_EACH,
    STMT_TRY,
    STMT_PART, /* completes when its one statement does */
    STMT_SWITCH,
    STMT_ARMS
};

/* A statement whose parts are being read. */
struct cbm_java_flow_frame {
    TSNode node;
    uint8_t kind;
    uint8_t jumps;
    bool first;  /* a body, a branch, the last statement read so far completes */
    bool second; /* ... the other branch, a catch, an arm of the arrow form */
    bool has_second;
    bool ends; /* ... the `finally` does */
};

/* A statement and what it can do. */
struct cbm_java_flow {
    const void *id;
    uint8_t flow;
};

static uint8_t statement_kind(const char *kind) {
    static const struct {
        const char *name;
        uint8_t kind;
    } kinds[] = {{"block", STMT_LIST},
                 {"switch_block_statement_group", STMT_LIST},
                 {"if_statement", STMT_IF},
                 {"labeled_statement", STMT_LABEL},
                 {"while_statement", STMT_LOOP},
                 {"do_statement", STMT_LOOP},
                 {"for_statement", STMT_LOOP},
                 {"enhanced_for_statement", STMT_EACH},
                 {"try_statement", STMT_TRY},
                 {"try_with_resources_statement", STMT_TRY},
                 {"synchronized_statement", STMT_PART},
                 {"catch_clause", STMT_PART},
                 {"finally_clause", STMT_PART},
                 {"switch_rule", STMT_PART},
                 {"switch_expression", STMT_SWITCH},
                 {"switch_block", STMT_ARMS}};
    for (size_t i = 0; i < sizeof(kinds) / sizeof(kinds[0]); i++) {
        if (strcmp(kind, kinds[i].name) == 0) {
            return kinds[i].kind;
        }
    }
    return STMT_LEAF;
}

static uint8_t leaf_flow(TSNode node) {
    bool leaves = is_kind(node, "break_statement");
    if (leaves || is_kind(node, "continue_statement")) {
        return ts_node_named_child_count(node) > 0 ? FLOW_LABELLED
               : leaves                            ? FLOW_BREAK
                                                   : FLOW_CONTINUE;
    }
    return is_kind(node, "return_statement") || is_kind(node, "throw_statement") ||
                   is_kind(node, "yield_statement")
               ? 0
               : FLOW_COMPLETES;
}

/* The room of `id` in the table, the empty one for a new id. Its size is a power of two. */
static struct cbm_java_flow *flow_slot(struct cbm_java_flow *flows, uint32_t cap, const void *id) {
    uint32_t at = (uint32_t)(((uint64_t)(uintptr_t)id * 0x9E3779B97F4A7C15ULL) >> 32);
    while (flows[at & (cap - 1)].id && flows[at & (cap - 1)].id != id) {
        at++;
    }
    return &flows[at & (cap - 1)];
}

static void keep_flow(cbm_java_scope_t *scope, TSNode node, uint8_t flow) {
    if (scope->flow_count * 2 >= scope->flow_cap) {
        uint32_t cap = scope->flow_cap ? scope->flow_cap * 2 : FIRST_FLOWS;
        struct cbm_java_flow *grown =
            (struct cbm_java_flow *)cbm_arena_alloc(scope->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return;
        }
        memset(grown, 0, (size_t)cap * sizeof(*grown));
        for (uint32_t i = 0; i < scope->flow_cap; i++) {
            if (scope->flows[i].id) {
                *flow_slot(grown, cap, scope->flows[i].id) = scope->flows[i];
            }
        }
        scope->flows = grown;
        scope->flow_cap = cap;
    }
    struct cbm_java_flow *slot = flow_slot(scope->flows, scope->flow_cap, node.id);
    scope->flow_count += slot->id == NULL;
    *slot = (struct cbm_java_flow){.id = node.id, .flow = flow};
}

static bool push_flow_frame(cbm_java_scope_t *scope, int *count, TSNode node, uint8_t kind) {
    if (*count == scope->flow_frame_cap) {
        int cap = scope->flow_frame_cap ? scope->flow_frame_cap * 2 : FIRST_FRAMES;
        struct cbm_java_flow_frame *grown = (struct cbm_java_flow_frame *)cbm_arena_alloc(
            scope->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        if (*count > 0) {
            memcpy(grown, scope->flow_frames, (size_t)*count * sizeof(*grown));
        }
        scope->flow_frames = grown;
        scope->flow_frame_cap = cap;
    }
    /* An empty block completes, and so does a try without a finally, as far as that goes. */
    scope->flow_frames[(*count)++] = (struct cbm_java_flow_frame){
        .node = node, .kind = kind, .first = kind == STMT_LIST || kind == STMT_ARMS, .ends = true};
    return true;
}

/* `default:` names nothing, `case 1:` does. */
static bool is_default_label(TSNode node) {
    return is_kind(node, "switch_label") && ts_node_named_child_count(node) == 0;
}

/* Take in the part `node` of a statement, which stands there as `field`. */
static void take_part(struct cbm_java_flow_frame *frame, TSNode node, const char *field,
                      uint8_t flow) {
    bool completes = (flow & FLOW_COMPLETES) != 0;
    bool body = field && strcmp(field, "body") == 0;
    if (!ts_node_is_named(node) || ts_node_is_extra(node)) {
        return;
    }
    if (is_kind(node, "switch_label")) {
        frame->jumps |= is_default_label(node) ? FLOW_DEFAULT : 0;
        return;
    }
    switch (frame->kind) {
    case STMT_LIST:
    case STMT_PART:
        frame->first = completes; /* the last one decides, the others are run through */
        break;
    case STMT_IF:
        if (field && strcmp(field, "alternative") == 0) {
            frame->has_second = true;
            frame->second = completes;
        } else if (field && strcmp(field, "consequence") == 0) {
            frame->first = completes;
        }
        break;
    case STMT_TRY:
        if (is_kind(node, "finally_clause")) {
            frame->ends = completes;
        } else if (is_kind(node, "catch_clause")) {
            frame->second = frame->second || completes;
        } else if (body) {
            frame->first = completes;
        }
        break;
    case STMT_ARMS: /* the last arm runs off the end, an arrow's arm leaves at once */
        if (is_kind(node, "switch_rule")) {
            frame->second = frame->second || completes;
            frame->first = false;
        } else {
            frame->first = completes;
        }
        frame->jumps |= flow & FLOW_DEFAULT;
        break;
    case STMT_LABEL:
        frame->first = completes;
        break;
    default:
        if (body) {
            frame->first = completes;
        }
        break;
    }
    frame->jumps |= flow & FLOW_JUMPS;
}

static bool is_true(TSNode node) {
    while (is_kind(node, "parenthesized_expression")) {
        node = inner_child(node, true);
    }
    return is_kind(node, "true");
}

/* All parts of the statement are read. A `break` or `continue` counts as one that
 * is reached, and a label as the one that it names: where that is not so, the
 * statement counts as one that completes. */
static uint8_t finish_statement(const struct cbm_java_flow_frame *frame) {
    bool left = (frame->jumps & FLOW_BREAK) != 0;
    bool labelled = (frame->jumps & FLOW_LABELLED) != 0;
    bool completes = frame->first;
    uint8_t jumps = frame->jumps & FLOW_JUMPS;
    switch (frame->kind) {
    case STMT_IF:
        completes = !frame->has_second || frame->first || frame->second;
        break;
    case STMT_LABEL:
        completes = frame->first || labelled;
        break;
    case STMT_LOOP: {
        TSNode condition = field_of(frame->node, "condition");
        bool endless = is_true(condition) ||
                       (ts_node_is_null(condition) && is_kind(frame->node, "for_statement"));
        bool tested = !is_kind(frame->node, "do_statement") || frame->first || labelled ||
                      (frame->jumps & FLOW_CONTINUE) != 0;
        completes = left || (!endless && tested);
        jumps = (frame->jumps & FLOW_LABELLED) | (left ? FLOW_LEFT : 0);
        break;
    }
    case STMT_EACH:
        completes = true;
        jumps = frame->jumps & FLOW_LABELLED;
        break;
    case STMT_TRY:
        completes = (frame->first || frame->second) && frame->ends;
        break;
    case STMT_ARMS: /* without `default` no arm may be taken */
        completes = frame->first || frame->second || (frame->jumps & FLOW_DEFAULT) == 0;
        break;
    case STMT_SWITCH:
        completes = frame->first || left;
        jumps = frame->jumps & (FLOW_CONTINUE | FLOW_LABELLED);
        break;
    default: /* an arm hands its `default` on */
        jumps = frame->jumps;
        break;
    }
    return jumps | (completes ? FLOW_COMPLETES : 0);
}

#ifdef CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_flow_steps;
void cbm_java_flow_test_reset(void) {
    atomic_store(&g_flow_steps, 0);
}
uint64_t cbm_java_flow_test_steps(void) {
    return atomic_load(&g_flow_steps);
}
#endif

/* What `statement` can do. Every statement in it is read once and its answer
 * kept, so asking for each level of a deep nest costs no more than asking once. */
static uint8_t flow_of(cbm_java_scope_t *scope, TSNode statement) {
    if (ts_node_is_null(statement)) {
        return FLOW_COMPLETES;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(statement);
    int count = 0;
    uint8_t flow = FLOW_COMPLETES;
    for (bool done = false; !done;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
#ifdef CBM_ENABLE_TEST_SEAMS
        atomic_fetch_add_explicit(&g_flow_steps, 1, memory_order_relaxed);
#endif
        uint8_t kind = ts_node_is_named(node) ? statement_kind(ts_node_type(node)) : STMT_LEAF;
        const struct cbm_java_flow *kept = kind != STMT_LEAF && scope->flow_cap
                                               ? flow_slot(scope->flows, scope->flow_cap, node.id)
                                               : NULL;
        if (kept && kept->id) {
            flow = kept->flow;
        } else if (kind != STMT_LEAF) {
            if (!push_flow_frame(scope, &count, node, kind)) {
                flow = FLOW_COMPLETES | FLOW_LEFT; /* no memory: nothing is handed on */
                break;
            }
            if (ts_tree_cursor_goto_first_child(&cursor)) {
                continue;
            }
            flow = finish_statement(&scope->flow_frames[--count]);
            keep_flow(scope, node, flow);
        } else {
            flow = leaf_flow(node);
        }
        /* `node` is read: hand it to the statement around it, as far up as one is done. */
        done = count == 0;
        while (count > 0) {
            struct cbm_java_flow_frame *frame = &scope->flow_frames[count - 1];
            take_part(frame, ts_tree_cursor_current_node(&cursor),
                      ts_tree_cursor_current_field_name(&cursor), flow);
            if (ts_tree_cursor_goto_next_sibling(&cursor)) {
                break;
            }
            (void)ts_tree_cursor_goto_parent(&cursor);
            flow = finish_statement(frame);
            keep_flow(scope, frame->node, flow);
            done = --count == 0;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return flow;
}

bool cbm_java_completes(cbm_java_scope_t *scope, TSNode statement) {
    return (flow_of(scope, statement) & FLOW_COMPLETES) != 0;
}

bool cbm_java_is_loop(TSNode node) {
    return is_kind(node, "while_statement") || is_kind(node, "do_statement") ||
           is_kind(node, "for_statement");
}

bool cbm_java_ends_by_condition(cbm_java_scope_t *scope, TSNode loop) {
    return cbm_java_is_loop(loop) && (flow_of(scope, loop) & FLOW_LEFT) == 0;
}

TSNode cbm_java_without_labels(cbm_java_scope_t *scope, TSNode statement) {
    if (is_kind(statement, "labeled_statement") && (flow_of(scope, statement) & FLOW_LABELLED)) {
        return (TSNode){0};
    }
    while (is_kind(statement, "labeled_statement")) {
        statement = inner_child(statement, false);
    }
    return statement;
}

static void join_lists(cbm_java_scope_t *scope, cbm_java_pattern_list_t *to,
                       cbm_java_pattern_list_t more) {
    if (more.first < 0) {
        return;
    }
    if (to->first < 0) {
        *to = more;
        return;
    }
    scope->vars[to->last].next = more.first;
    to->last = more.last;
}

static void add_var(cbm_java_scope_t *scope, cbm_java_pattern_list_t *list, TSNode type,
                    TSNode name) {
    if (ts_node_is_null(name)) {
        return;
    }
    if (scope->var_count == scope->var_cap) {
        int cap = scope->var_cap ? scope->var_cap * 2 : FIRST_VARS;
        cbm_java_pattern_var_t *grown =
            (cbm_java_pattern_var_t *)cbm_arena_alloc(scope->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return;
        }
        if (scope->var_count > 0) {
            memcpy(grown, scope->vars, (size_t)scope->var_count * sizeof(*grown));
        }
        scope->vars = grown;
        scope->var_cap = cap;
    }
    int at = scope->var_count++;
    scope->vars[at] = (cbm_java_pattern_var_t){
        .type = type, .name = name, .start = ts_node_end_byte(name), .next = -1};
    join_lists(scope, list, (cbm_java_pattern_list_t){at, at});
}

/* `Dog d` or `Pair(Dog a, Pair(Cat b, _))`: every variable in it. */
static void add_pattern(cbm_java_scope_t *scope, cbm_java_pattern_list_t *list, TSNode pattern) {
    if (ts_node_is_null(pattern)) {
        return;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(pattern);
    bool more = true;
    while (more) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        bool variable = is_kind(node, "type_pattern") || is_kind(node, "record_pattern_component");
        uint32_t n = variable ? ts_node_named_child_count(node) : 0;
        if (n > 1) { /* the type stands in front of the name */
            TSNode name = ts_node_named_child(node, n - 1);
            if (is_kind(name, "identifier")) {
                add_var(scope, list, ts_node_named_child(node, n - 2), name);
            }
        }
        if (!variable && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (more && !ts_tree_cursor_goto_next_sibling(&cursor)) {
            more = ts_tree_cursor_goto_parent(&cursor);
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* The names of `list` are in scope from where they stand to `end`. */
static void ends_at(const cbm_java_scope_t *scope, cbm_java_pattern_list_t list, uint32_t end,
                    cbm_java_range_fn range, void *context) {
    for (int at = range ? list.first : -1; at >= 0; at = scope->vars[at].next) {
        if (scope->vars[at].start < end) {
            range(context, &scope->vars[at], scope->vars[at].start, end);
        }
    }
}

/* ... and in this stretch, too. */
static void also_in(const cbm_java_scope_t *scope, cbm_java_pattern_list_t list, uint32_t from,
                    uint32_t to, cbm_java_range_fn range, void *context) {
    for (int at = range && from < to ? list.first : -1; at >= 0; at = scope->vars[at].next) {
        range(context, &scope->vars[at], from, to);
    }
}

static bool push_frame(cbm_java_scope_t *scope, int *count, TSNode node, char op) {
    if (*count == scope->frame_cap) {
        int cap = scope->frame_cap ? scope->frame_cap * 2 : FIRST_FRAMES;
        cbm_java_scope_frame_t *grown =
            (cbm_java_scope_frame_t *)cbm_arena_alloc(scope->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        if (*count > 0) {
            memcpy(grown, scope->frames, (size_t)*count * sizeof(*grown));
        }
        scope->frames = grown;
        scope->frame_cap = cap;
    }
    scope->frames[(*count)++] = (cbm_java_scope_frame_t){
        .node = node, .op = op, .when_true = NO_VARS, .when_false = NO_VARS};
    return true;
}

/* The operand of a joining node that comes after `step` others, null behind the last. */
static TSNode operand(const cbm_java_scope_frame_t *frame) {
    static const char *const pair[] = {"left", "right"};
    static const char *const choice[] = {"condition", "consequence", "alternative"};
    switch (frame->op) {
    case '&':
    case '|':
        return frame->step < 2 ? field_of(frame->node, pair[frame->step]) : (TSNode){0};
    case '?':
        return frame->step < 3 ? field_of(frame->node, choice[frame->step]) : (TSNode){0};
    case '!':
        return frame->step < 1 ? field_of(frame->node, "operand") : (TSNode){0};
    default:
        return frame->step < 1 ? inner_child(frame->node, true) : (TSNode){0};
    }
}

/* Take in what the operand read last introduces. A name that an operator does
 * not hand on ends with its operand; one that it does holds in the operand to
 * the right, which is what follows. */
static void take_operand(cbm_java_scope_t *scope, cbm_java_scope_frame_t *frame, TSNode read,
                         cbm_java_pattern_list_t when_true, cbm_java_pattern_list_t when_false,
                         cbm_java_range_fn range, void *context) {
    uint32_t end = ts_node_is_null(read) ? 0 : ts_node_end_byte(read);
    switch (frame->op) {
    case '&': /* `a && b` is true when both are: b runs when a is true */
        join_lists(scope, &frame->when_true, when_true);
        ends_at(scope, when_false, end, range, context);
        break;
    case '|': /* `a || b` is false when both are: b runs when a is false */
        join_lists(scope, &frame->when_false, when_false);
        ends_at(scope, when_true, end, range, context);
        break;
    case '!':
        frame->when_true = when_false;
        frame->when_false = when_true;
        break;
    case '?':
        if (frame->step == 0) {
            TSNode yes = field_of(frame->node, "consequence");
            TSNode no = field_of(frame->node, "alternative");
            ends_at(scope, when_true, ts_node_is_null(yes) ? end : ts_node_end_byte(yes), range,
                    context);
            ends_at(scope, when_false, end, range, context);
            if (!ts_node_is_null(no)) {
                also_in(scope, when_false, ts_node_start_byte(no), ts_node_end_byte(no), range,
                        context);
            }
        } else {
            ends_at(scope, when_true, end, range, context);
            ends_at(scope, when_false, end, range, context);
        }
        break;
    default:
        frame->when_true = when_true;
        frame->when_false = when_false;
        break;
    }
    frame->step++;
}

void cbm_java_condition(cbm_java_scope_t *scope, TSNode condition, cbm_java_range_fn range,
                        void *context, cbm_java_pattern_list_t *when_true,
                        cbm_java_pattern_list_t *when_false) {
    scope->var_count = 0;
    *when_true = NO_VARS;
    *when_false = NO_VARS;
    int count = 0;
    TSNode next = condition;
    while (!ts_node_is_null(next)) {
        char op = join_of(next);
        if (op) {
            if (!push_frame(scope, &count, next, op)) {
                return; /* no memory: no name is known to hold anywhere */
            }
            next = operand(&scope->frames[count - 1]);
            if (!ts_node_is_null(next)) {
                continue;
            }
        }
        *when_true = NO_VARS;
        *when_false = NO_VARS;
        if (!op) {
            if (is_kind(next, "instanceof_expression")) {
                add_var(scope, when_true, field_of(next, "right"), field_of(next, "name"));
                add_pattern(scope, when_true, field_of(next, "pattern"));
            } else if (is_kind(next, "pattern")) {
                add_pattern(scope, when_true, next);
            }
        }
        /* `next` is read: hand it to the node around it, as far up as one is done. */
        TSNode read = next;
        next = (TSNode){0};
        while (count > 0) {
            cbm_java_scope_frame_t *frame = &scope->frames[count - 1];
            take_operand(scope, frame, read, *when_true, *when_false, range, context);
            next = operand(frame);
            if (!ts_node_is_null(next)) {
                break;
            }
            *when_true = frame->when_true;
            *when_false = frame->when_false;
            read = frame->node;
            count--;
        }
    }
}

static bool is_switch_arm(TSNode node) {
    return is_kind(node, "switch_rule") || is_kind(node, "switch_block_statement_group");
}

bool cbm_java_is_pattern_place(TSNode node) {
    return is_kind(node, "if_statement") || cbm_java_is_loop(node) || is_switch_arm(node) ||
           cbm_java_joins_conditions(node);
}

/* `case Dog d when d.old() ->`: a label's patterns and guards, all in scope to
 * the end of the arm. What a guard introduces when it is false holds only in it:
 * it is a condition of its own (cbm_java_is_pattern_place). */
static void switch_arm_ranges(cbm_java_scope_t *scope, TSNode arm, cbm_java_range_fn range,
                              void *context) {
    uint32_t end = ts_node_end_byte(arm);
    cbm_java_pattern_list_t yes;
    cbm_java_pattern_list_t no;
    TSTreeCursor cursor = ts_tree_cursor_new(arm);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode label = ts_tree_cursor_current_node(&cursor);
        if (!is_kind(label, "switch_label")) {
            continue;
        }
        TSTreeCursor part = ts_tree_cursor_new(label);
        for (bool has = ts_tree_cursor_goto_first_child(&part); has;
             has = ts_tree_cursor_goto_next_sibling(&part)) {
            TSNode node = ts_tree_cursor_current_node(&part);
            if (is_kind(node, "pattern") || is_kind(node, "guard")) {
                cbm_java_condition(scope, node, range, context, &yes, &no);
                ends_at(scope, yes, end, range, context);
            }
        }
        ts_tree_cursor_delete(&part);
    }
    ts_tree_cursor_delete(&cursor);
}

void cbm_java_pattern_ranges(cbm_java_scope_t *scope, TSNode place, uint32_t block_end,
                             cbm_java_range_fn range, void *context) {
    if (is_switch_arm(place)) {
        switch_arm_ranges(scope, place, range, context);
        return;
    }
    bool joined = cbm_java_joins_conditions(place);
    bool branches = is_kind(place, "if_statement");
    TSNode condition = joined ? place : field_of(place, "condition");
    if (ts_node_is_null(condition)) {
        return;
    }
    cbm_java_pattern_list_t yes;
    cbm_java_pattern_list_t no;
    cbm_java_condition(scope, condition, range, context, &yes, &no);
    uint32_t end = ts_node_end_byte(condition);
    TSNode body = joined || is_kind(place, "do_statement")
                      ? (TSNode){0}
                      : field_of(place, branches ? "consequence" : "body");
    ends_at(scope, yes, ts_node_is_null(body) ? end : ts_node_end_byte(body), range, context);
    ends_at(scope, no, end, range, context);
    uint32_t behind = ts_node_end_byte(place);
    if (!branches) {
        if (behind < block_end && no.first >= 0 && cbm_java_ends_by_condition(scope, place)) {
            also_in(scope, no, behind, block_end, range, context);
        }
        return;
    }
    TSNode other = field_of(place, "alternative");
    if (!ts_node_is_null(other)) {
        also_in(scope, no, ts_node_start_byte(other), ts_node_end_byte(other), range, context);
    }
    /* Behind the `if`: what holds when the branch that leaves was not taken. */
    if (behind < block_end && no.first >= 0 && !cbm_java_completes(scope, body)) {
        also_in(scope, no, behind, block_end, range, context);
    }
    if (behind < block_end && yes.first >= 0 && !ts_node_is_null(other) &&
        !cbm_java_completes(scope, other)) {
        also_in(scope, yes, behind, block_end, range, context);
    }
}
