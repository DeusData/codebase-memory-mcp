/* java_scope.c: the scope of Java's pattern variables (java_scope.h). */
#include "java_scope.h"

#include <string.h>

enum { FIRST_VARS = 32, FIRST_FRAMES = 32, COMPLETES_DEPTH_MAX = 512 };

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

static bool completes(TSNode s, int depth) {
    while (!ts_node_is_null(s) && depth < COMPLETES_DEPTH_MAX) {
        if (is_kind(s, "block")) {
            s = inner_child(s, false);
        } else if (is_kind(s, "if_statement")) {
            TSNode other = field_of(s, "alternative");
            if (ts_node_is_null(other) || completes(field_of(s, "consequence"), depth + 1)) {
                return true;
            }
            s = other;
        } else {
            return !is_kind(s, "return_statement") && !is_kind(s, "throw_statement") &&
                   !is_kind(s, "break_statement") && !is_kind(s, "continue_statement") &&
                   !is_kind(s, "yield_statement");
        }
    }
    return true;
}

bool cbm_java_completes(TSNode statement) {
    return completes(statement, 0);
}

bool cbm_java_is_loop(TSNode node) {
    return is_kind(node, "while_statement") || is_kind(node, "do_statement") ||
           is_kind(node, "for_statement");
}

/* A `break` in such a node ends the node, or something in it. */
static bool keeps_its_breaks(TSNode node) {
    return cbm_java_is_loop(node) || is_kind(node, "enhanced_for_statement") ||
           is_kind(node, "switch_expression");
}

bool cbm_java_ends_by_condition(TSNode loop) {
    TSNode body = cbm_java_is_loop(loop) ? field_of(loop, "body") : (TSNode){0};
    if (ts_node_is_null(body)) {
        return false;
    }
    bool left = false;
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    bool more = true;
    while (more && !left) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        left = is_kind(node, "break_statement");
        if (!keeps_its_breaks(node) && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (more && !ts_tree_cursor_goto_next_sibling(&cursor)) {
            more = ts_tree_cursor_goto_parent(&cursor);
        }
    }
    ts_tree_cursor_delete(&cursor);
    return !left;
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
        if (behind < block_end && no.first >= 0 && cbm_java_ends_by_condition(place)) {
            also_in(scope, no, behind, block_end, range, context);
        }
        return;
    }
    TSNode other = field_of(place, "alternative");
    if (!ts_node_is_null(other)) {
        also_in(scope, no, ts_node_start_byte(other), ts_node_end_byte(other), range, context);
    }
    /* Behind the `if`: what holds when the branch that leaves was not taken. */
    if (behind < block_end && no.first >= 0 && !cbm_java_completes(body)) {
        also_in(scope, no, behind, block_end, range, context);
    }
    if (behind < block_end && yes.first >= 0 && !ts_node_is_null(other) &&
        !cbm_java_completes(other)) {
        also_in(scope, yes, behind, block_end, range, context);
    }
}
