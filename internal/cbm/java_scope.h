/* java_scope.h: where the variable of a Java pattern (`o instanceof Dog d`,
 * `case Dog d`, `Pair(Dog a, var b)`) is in scope (JLS 6.3.1, 6.3.2).
 *
 * The extractor asks for the ranges of source that such a name holds in, the
 * Java resolver (lsp/java_lsp.c) for the names that a condition introduces and
 * for the branch that cannot run off its end. One set of rules for both. */
#ifndef CBM_JAVA_SCOPE_H
#define CBM_JAVA_SCOPE_H

#include "arena.h"
#include "tree_sitter/api.h"

#include <stdbool.h>
#include <stdint.h>

/* One pattern variable: the node of its type (may be null) and of its name. */
typedef struct {
    TSNode type;
    TSNode name;
    uint32_t start; /* the byte behind it: here its scope begins */
    int next;       /* the next one of a list, -1 for none */
} cbm_java_pattern_var_t;

/* The names a condition introduces when it is true or when it is false. */
typedef struct {
    int first;
    int last;
} cbm_java_pattern_list_t;

typedef struct cbm_java_scope_frame cbm_java_scope_frame_t;

/* Room that one file's conditions share. Zero it and set the arena. */
typedef struct {
    CBMArena *arena;
    cbm_java_pattern_var_t *vars;
    int var_count;
    int var_cap;
    cbm_java_scope_frame_t *frames;
    int frame_cap;
    struct cbm_java_flow *flows; /* what the statements read so far can do */
    uint32_t flow_count;
    uint32_t flow_cap;
    struct cbm_java_flow_frame *flow_frames;
    int flow_frame_cap;
} cbm_java_scope_t;

/* The name `var` holds in the bytes [from, to). */
typedef void (*cbm_java_range_fn)(void *context, const cbm_java_pattern_var_t *var, uint32_t from,
                                  uint32_t to);

/* '&' for `&&`, '|' for `||`, '!' for `!`, else 0. */
char cbm_java_logic_op(TSNode node);

/* Whether the node only joins conditions: parentheses, a guard, `!`, `&&`, `||`
 * or `? :`. What stands below another kind is a condition of its own. */
bool cbm_java_joins_conditions(TSNode node);

/* Can control run off the end of the statement (JLS 14.22)? Of constant
 * conditions only the literal `true` is known. A `switch` without `default`
 * counts as yes, and so does a statement with a label as soon as a `break` or a
 * `continue` with any label stands in it. The answers are kept in `scope`. */
bool cbm_java_completes(cbm_java_scope_t *scope, TSNode statement);

/* `while`, `do` or the `for` with a condition. */
bool cbm_java_is_loop(TSNode node);

/* Whether the statement is a loop that ends only when its condition turns false:
 * no plain `break` leaves it. One with a label leaves what the label names
 * (cbm_java_without_labels). */
bool cbm_java_ends_by_condition(cbm_java_scope_t *scope, TSNode loop);

/* The statement behind its labels, which hands on what that statement does (JLS
 * 6.3.2.7). Null when a `break` or `continue` with a label stands in it: that may
 * leave it. */
TSNode cbm_java_without_labels(cbm_java_scope_t *scope, TSNode statement);

#ifdef CBM_ENABLE_TEST_SEAMS
/* Nodes looked at to say what statements can do, since reset. */
void cbm_java_flow_test_reset(void);
uint64_t cbm_java_flow_test_steps(void);
#endif

/* What `condition` introduces when it is true and when it is false, in the order
 * of the source, as lists in `scope->vars` (valid until the next call). The
 * ranges that end inside the condition go to `range` (may be NULL). */
void cbm_java_condition(cbm_java_scope_t *scope, TSNode condition, cbm_java_range_fn range,
                        void *context, cbm_java_pattern_list_t *when_true,
                        cbm_java_pattern_list_t *when_false);

/* Whether the node gives names a scope of its own: an `if`, a loop with a
 * condition, an arm of a `switch`, or the outermost node of a joined condition. */
bool cbm_java_is_pattern_place(TSNode node);

/* Every range that the patterns in the condition of `place` have. `block_end` is
 * the end of the block `place` stands in as a statement, 0 when it does not:
 * there `if (!(o instanceof Dog d)) return;` and
 * `while (!(o instanceof Dog d)) { }` hand `d` to what follows. */
void cbm_java_pattern_ranges(cbm_java_scope_t *scope, TSNode place, uint32_t block_end,
                             cbm_java_range_fn range, void *context);

#endif /* CBM_JAVA_SCOPE_H */
