#ifndef CBM_EXTRACT_UNIFIED_H
#define CBM_EXTRACT_UNIFIED_H

#include "cbm.h"
#include "java_scope.h"
#include "lang_specs.h"

// Scope kinds for the walk state stack.
#define SCOPE_FUNC 1
#define SCOPE_CLASS 2
#define SCOPE_CALL 3
#define SCOPE_IMPORT 4
#define SCOPE_LOOP 5
#define SCOPE_BRANCH 6
#define SCOPE_LEXICAL 7
#define SCOPE_NAMESPACE 8
#define SCOPE_VB6_WITH 9
#define SCOPE_JAVA_PLACE 10

#define MAX_SCOPES 64
#define INLINE_LEXICAL_SCOPES 64
#define INLINE_LEXICAL_BINDINGS 64
#define INLINE_PYTHON_DIRECTIVES 16
#define CBM_NS_ALIAS_INLINE 16
#define CBM_NS_ALIAS_SLOT_INLINE 32
#define INLINE_PY_PARAM_SLOTS 64
#define INLINE_PY_PARAM_STACK 64
#define FLAT_LOOKBACK_LEVELS 4

/* Under parent, the search from sibling `asked` found this label, or none. */
typedef struct {
    const void *parent;
    const void *asked;
    TSNode found;
} CBMFlatLookback;

// ObjectScript type map: variable name → class name (for instance_method_call
// resolution). Stack-allocated, per-method scope. Overflow is silent (no crash).
#define OS_TYPE_MAP_CAP 64
typedef struct {
    const char *var_name;
    const char *class_name;
} os_type_entry_t;

typedef struct {
    os_type_entry_t entries[OS_TYPE_MAP_CAP];
    int count;
    int class_base_count; // entries [0,class_base_count) survive method-scope resets
} os_type_map_t;

// A call consumes only the exact AST occurrence that denotes its callee.  The
// rest of the call subtree (receiver, computed key, arguments, callback body)
// remains ordinary expression input and is eligible for USAGE extraction.
typedef enum {
    CBM_INVOCATION_NONE = 0,
    CBM_INVOCATION_PRIMARY,
    CBM_INVOCATION_CALLABLE_REFERENCE,
    CBM_INVOCATION_ELEMENT,      /* `<Ns.Part />`: Part is what it names, by proof only */
    CBM_INVOCATION_ELEMENT_NAME, /* `<App />`: a use by its name, unless the resolver calls it */
} CBMInvocationKind;

typedef struct {
    CBMInvocationKind kind;
    TSNode site;
    TSNode callee_expr;
    TSNode callee_leaf;
    const char *callee_name;
    bool raw_call_emitted;
} CBMInvocationDescriptor;

/* One name bound as a function/lambda parameter by a scope currently OPEN on
 * the walk stack. A count, not a flag: `def outer(run): def inner(run):` binds
 * the same name twice and the inner pop must not unbind the outer. */
typedef struct {
    const char *name;
    uint32_t hash;
    int count;
} CBMParamSlot;

typedef struct {
    const char *qn;
    uint32_t depth;
    uint32_t lexical_scope_id;
    uint8_t kind;
    CBMInvocationKind invocation_kind;
    TSNode callee_expr;
    TSNode callee_leaf;
    /* The complete walk-state tuple this frame displaced, restored verbatim on
     * pop. Saving the full tuple makes push and pop O(1) and kind-agnostic;
     * the previous design recomputed the state by iterating the WHOLE scope
     * stack on every code-bearing node, which is O(depth) per node and turned
     * the deep-nesting torture tests quadratic (0-1s on main, 39-119s here,
     * suite-budget kills on every non-M4 venue). */
    const char *prev_enclosing_func_qn;
    const char *prev_enclosing_class_qn;
    TSNode prev_enclosing_class_node;
    CBMInvocationKind prev_invocation_kind;
    TSNode prev_callee_expr;
    TSNode prev_callee_leaf;
    bool prev_inside_import;
    bool prev_dart_in_member_body;
    int prev_loop_depth;
    int prev_branch_depth;
    uint32_t prev_loop_body_start;
    uint32_t prev_loop_body_end;
    bool prev_vb6_with_other;
    bool prev_vb6_with_outer;
    uint32_t prev_vb6_with_value_end;
    uint32_t prev_java_block_end;
    bool prev_java_condition_read;
    uint32_t prev_java_class;
    /* #1912: py_param_stack height on entry. Pop unwinds back to it, so a
     * frame unbinds exactly the parameters it bound and nothing else. */
    int prev_py_param_stack_count;
} CBMWalkScope;

typedef enum {
    CBM_LEXICAL_SCOPE_MODULE = 0,
    CBM_LEXICAL_SCOPE_CLASS,
    CBM_LEXICAL_SCOPE_FUNCTION,
    CBM_LEXICAL_SCOPE_BLOCK,
    CBM_LEXICAL_SCOPE_COMPREHENSION,
} CBMLexicalScopeKind;

/* Concrete AST scope identity. QNs remain graph-attribution metadata only;
 * overloads, lambdas and sibling blocks therefore never share binding facts. */
typedef struct {
    uint32_t id;
    uint32_t parent_id;
    uint32_t lookup_parent_id;
    uint32_t start_byte;
    uint32_t end_byte;
    uint8_t kind;
} CBMLexicalScope;

/* Java: a class around the walk's node. */
typedef struct {
    uint32_t name_start; /* its name in the source, empty for an anonymous class */
    uint32_t name_end;
    uint32_t outer; /* the class around it, as WalkState.java_class */
    bool in_graph;  /* neither anonymous nor local, nor in such a class */
} CBMJavaClass;

/* Deferred binding event. Applying these after the walk represents hoisted
 * and whole-scope rules without depending on traversal order. */
typedef struct {
    uint32_t scope_id;
    uint32_t active_start;
    uint32_t active_end;
    /* JS family only: a parameter, a local whose initializer clearly makes a
     * value (`const save = useCallback(...)`), or an array-pattern element
     * (`const [open, setOpen] = useState()`). No project definition carries
     * the name through this binding, so a bare call of it cannot be placed by
     * short name. Before `name`, it sits in the padding after active_end. */
    bool names_local_value; // languages that index with `name(i)`: a variable or a parameter
    bool names_definition;  // a function, a class or an import of that name
    bool names_no_definition;
    bool js_local_target : 1;
    bool js_loader : 1;
    /* JSX files: under this binding `<Row />` is no element of a definition named Row
     * (js_note_component), and `<Row.Cell />` none of an import or object named Row. */
    bool js_no_component : 1;
    bool js_no_namespace : 1;
    bool js_no_value : 1;      /* a type, a member's key, a mention in a parameter's type */
    bool js_elements_only : 1; /* says nothing about a plain call (js_note_loop_variable) */
    /* What the binding hides: a plain read of its name, and the name of a
     * member access. Both for every language but Dart, whose member accesses
     * are hidden only by the bindings that hid them before its local names
     * were bound (record_lexical_binding). */
    bool hides_reads;
    bool hides_members;
    uint32_t js_name_byte; /* one-based source position, zero for non-JS */
    /* The furthest end of the bindings of this scope and name up to this one, in
     * the sorted order (note_binding_ends): of those that hide reads, and of
     * those that hide member accesses. */
    uint32_t reads_hidden_to;
    uint32_t members_hidden_to;
    const char *name;
} CBMLexicalBinding;

/* Dart: a bare call as the walk met it, for the end of the walk to set its
 * locally-bound flag once every binding is known: the call's index in the
 * file's calls, the lexical scope and byte position of its name. */
typedef struct {
    int call_index;
    uint32_t scope_id;
    uint32_t position;
    const char *name;
} CBMDartCallSite;

/* Dart: a class-like definition of the file by QN (the definition pass ran
 * before the walk), for the enclosing-class fact of each call. */
typedef struct {
    const char *qn;
    int index;
} CBMDartClassDef;

/* A split signature whose body has not come yet: its scope and its bytes. */
typedef struct {
    uint32_t scope_id;
    uint32_t start_byte;
    uint32_t end_byte;
    const char *qn;
} CBMPendingSplit;

/* How many pending split signatures nested ones may set aside. For Dart the
 * compiler accepts it is one at most: only a constructor's initialiser list
 * holds code inside a signature, and each local function there has taken its
 * body before the next one starts. More are set aside only in source the
 * compiler rejects and the indexer still reads: a parameter's default value
 * holding a closure with a local function, whose own default holds the next.
 * A deeper nesting fails closed (lexical_binding_tracking_failed). */
#define CBM_SPLIT_STACK_MAX 16

typedef enum {
    CBM_PYTHON_DIRECTIVE_GLOBAL = 1,
    CBM_PYTHON_DIRECTIVE_NONLOCAL,
} CBMPythonDirectiveKind;

typedef struct {
    uint32_t function_scope_id;
    const char *name;
    uint8_t kind;
} CBMPythonDirective;

/* Active C++/CUDA namespace alias (`namespace a = target;`), held in a growable
 * stack indexed by name so alias count never caps graph content (#2388) and
 * lookups stay O(1) even in files with many aliases. */
typedef struct {
    const char *name;
    const char *target;
    uint32_t name_len;
    uint32_t scope_end;
    uint32_t hash;
    int prev_for_name;
} CBMNsAlias;

typedef struct {
    const char *name;
    uint32_t name_len;
    uint32_t hash;
    int head; /* index into ns_aliases, or -1 once every entry for name expired */
} CBMNsAliasSlot;

// The lowest node a usage classifier has climbed from to the root undecided.
typedef struct {
    TSNode node;
    uint32_t depth;
} CBMOccurrenceClimb;

// WalkState tracks scope context during the unified cursor walk.
// Replaces parent-chain walks for enclosing_func_qn, import context, etc.
typedef struct {
    const char *enclosing_func_qn;      // current function QN (module_qn at top level)
    const char *enclosing_class_qn;     // current class QN; NULL outside class (VB6: file class)
    TSNode enclosing_class_node;        // that class scope's node (null when not known)
    const TSTreeCursor *current_cursor; // unified walk cursor at the current node
    TSTreeCursor *occurrence_cursor;    // reusable parent-preserving classifier cursor
    uint32_t walk_depth;                // depth of the current node in the unified walk
    CBMOccurrenceClimb binding_climb;   // settled by is_binding_occurrence
    CBMOccurrenceClimb label_climb;     // settled by is_call_argument_label_walk
    CBMOccurrenceClimb write_climb;     // settled by is_write_occurrence
    CBMInvocationKind invocation_kind;  // exact active invocation/reference role
    TSNode callee_expr;                 // exact active callee expression, if any
    TSNode callee_leaf;                 // exact active terminal callee, if any
    bool inside_import;                 // within an import_node_types subtree
    int loop_depth;                     // count of enclosing loop scopes (for bottleneck metrics)
    int branch_depth;                   // count of enclosing branch scopes
    /* Byte span of the enclosing loop body: the outermost one around the walk,
     * or, before any body is entered, that of the loop whose header it is in.
     * Empty outside loops. Saved per frame. */
    uint32_t loop_body_start;
    uint32_t loop_body_end;
    /* Dart: the walk is inside a member's body (the body after a
     * method_signature), where the parameters and locals around a call are
     * modelled; class-level code (a field initialiser, a constructor's
     * initialiser list, a parameter's default) is not. Saved per frame. */
    bool dart_in_member_body;
    /* VB6: the innermost `With obj` around the walk names an object other than
     * Me (a `.Member` call there is obj's, never the module's own), and the
     * same for the With around that one, which a `.x` inside this With's own
     * object expression (before vb6_with_value_end) belongs to. Saved per
     * frame (SCOPE_VB6_WITH), so a call reads it in constant time. */
    bool vb6_with_other;
    bool vb6_with_outer;
    uint32_t vb6_with_value_end;
    /* Java: the end of the block that the walk's node is a statement of, 0 when it
     * is none; and whether the condition it stands in has been read for its
     * patterns (java_enter_place). Saved per frame (SCOPE_JAVA_PLACE). */
    uint32_t java_block_end;
    bool java_condition_read;
    cbm_java_scope_t java_scope;
    /* Java: the class around the walk's node, a number into java_classes, 0 for
     * none. Saved per frame, too. */
    uint32_t java_class;
    CBMJavaClass *java_classes;
    uint32_t java_class_count;
    uint32_t java_class_cap;
    bool java_inner_members; /* a ".x" is bound (java_bind_inner_member) */

    CBMArena *arena;
    CBMWalkScope *scopes;
    CBMWalkScope inline_scopes[MAX_SCOPES];
    int scope_capacity;
    int scope_top;

    CBMLexicalScope *lexical_scopes;
    CBMLexicalScope inline_lexical_scopes[INLINE_LEXICAL_SCOPES];
    int lexical_scope_capacity;
    int lexical_scope_count;
    uint32_t root_lexical_scope_id;
    uint32_t split_function_scope_id;
    uint32_t split_signature_start_byte;
    uint32_t split_signature_end_byte;
    const char *split_function_qn;
    /* Pending split signatures that a nested one started inside of, each
     * pending again once the nested function's body has taken its own. */
    CBMPendingSplit split_stack[CBM_SPLIT_STACK_MAX];
    int split_stack_count;
    uint32_t flat_function_scope_id;
    uint32_t flat_anchor_start_byte;
    uint32_t flat_anchor_end_byte;
    const char *flat_function_qn;
    /* What the last flat label search found, one per ancestor level it looked at. */
    CBMFlatLookback flat_lookback[FLAT_LOOKBACK_LEVELS];

    CBMLexicalBinding *lexical_bindings;
    CBMLexicalBinding inline_lexical_bindings[INLINE_LEXICAL_BINDINGS];
    int lexical_binding_capacity;
    int lexical_binding_count;
    int usage_start_index;
    int call_start_index;
    bool lexical_binding_tracking_failed;
    /* Dart: the bare calls of this walk (CBMDartCallSite), and the file's
     * class-like definitions sorted by QN with the last QN looked up and its
     * fact (CBMCall.enclosing_class), built at the first call in a class. */
    CBMDartCallSite *dart_call_sites;
    int dart_call_site_count;
    int dart_call_site_capacity;
    CBMDartClassDef *dart_class_defs;
    int dart_class_def_count;
    bool dart_class_defs_built;
    const char *dart_last_class_qn;
    uint16_t dart_last_class_fact;
    CBMPythonDirective *python_directives;
    CBMPythonDirective inline_python_directives[INLINE_PYTHON_DIRECTIVES];
    int python_directive_capacity;
    int python_directive_count;
    CBMNsAlias *ns_aliases;
    CBMNsAlias inline_ns_aliases[CBM_NS_ALIAS_INLINE];
    int ns_alias_capacity;
    int ns_alias_count;
    CBMNsAliasSlot *ns_alias_slots;
    CBMNsAliasSlot inline_ns_alias_slots[CBM_NS_ALIAS_SLOT_INLINE];
    int ns_alias_slot_capacity;
    int ns_alias_slot_used;
    /* #1912 -- Python bare-call shadowing. A name bound as a parameter by ANY
     * enclosing function or lambda shadows every project function, so a bare
     * `run()` under `def outer(run)` cannot honestly resolve by short name.
     *
     * Maintained as a live name->count map pushed and popped BY THE WALK, not
     * recomputed per call. Walking ancestors (either ts_node_parent or a
     * cursor) and scanning the frame stack are both O(depth) per call, and
     * since every level of f(f(f(...))) is itself a bare call that is
     * quadratic across the file -- the same trap CBMWalkScope records above.
     * Lookup here is O(1), so no hop cap and no fail-open cap are needed.
     *
     * The other binding table (CBMLexicalBinding) cannot serve this: it is
     * qsort-ed in cbm_finalize_lexical_usages AFTER the walk and its
     * active_end stays 0 until then, so its binary search is invalid from
     * handle_calls, which runs mid-walk and before handle_usages. */
    CBMParamSlot *py_param_slots;
    CBMParamSlot inline_py_param_slots[INLINE_PY_PARAM_SLOTS];
    int py_param_slot_capacity;
    int py_param_slot_used;
    const char **py_param_stack;
    const char *inline_py_param_stack[INLINE_PY_PARAM_STACK];
    int py_param_stack_capacity;
    int py_param_stack_count;
    /* Allocation failure: stop tracking and answer "not bound" forever after,
     * which can only cost a suppression, never a true edge. */
    bool py_param_tracking_failed;
    /* #1128: the factory the AMD define/require call visited last passes (its
     * exact span; end 0 = none) and that call's dependency array. The walk
     * reaches the factory right after the array, and when it opens the
     * factory's frame the dependency parameters are bound into the parameter
     * map above, which a JS/TS walk uses for nothing else. */
    uint32_t amd_factory_start_byte;
    uint32_t amd_factory_end_byte;
    TSNode amd_dependencies;

    CBMLanguage language;

    os_type_map_t os_type_map; // ObjectScript variable → type mapping

    // C#: the last chain of member calls with a `?.` in it (csharp_find_marks)
    uint32_t *cs_marks; /* where its `?` stand, last one first */
    int cs_mark_count;
    int cs_mark_cap;
    uint32_t cs_chain_start;
    uint32_t cs_chain_end;
    uint32_t cs_chain_receiver; /* where its first receiver begins: `a` in `x ?? a?.B()` */
} WalkState;

const char *cbm_ns_alias_expand(const WalkState *state, CBMArena *arena, const char *name,
                                uint32_t at);
void cbm_ns_alias_release(WalkState *state);

/* #1912: is `name` bound as a parameter by a Python function or lambda scope
 * currently open on the walk stack? O(1). Answers false on any failure, so a
 * caller can only ever lose a suppression, never a true edge. */
bool cbm_walk_python_param_is_bound(const WalkState *state, const char *name);

/* #1128: is identifier `ident` a parameter that the factory of an enclosing AMD
 * define([...], fn) / require([...], fn) binds to a dependency module? JS/TS
 * walks only. O(1); false on any failure, so a caller can only lose a
 * suppression, never a true edge. */
bool cbm_walk_amd_dependency_binds(CBMExtractCtx *ctx, const WalkState *state, TSNode ident);

// Per-node handler prototypes. Each is called once per node during the
// unified cursor walk, replacing the old recursive walk_* functions.
CBMInvocationDescriptor handle_calls(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                                     WalkState *state);
/* Java: bind the pattern variables of the condition of `place` (java_scope.h);
 * `block_end` as in cbm_java_pattern_ranges. */
void cbm_walk_java_patterns(CBMExtractCtx *ctx, WalkState *state, TSNode place, uint32_t block_end);
/* Java: the class around what stands in `node`: a new one when `node` declares a
 * class or is the body of an anonymous one, else WalkState.java_class. */
uint32_t cbm_walk_java_class(CBMExtractCtx *ctx, WalkState *state, TSNode node);
/* Java: whose field the field access `access` names (CBMJavaOwner). */
uint8_t cbm_walk_java_owner(CBMExtractCtx *ctx, const WalkState *state, TSNode access);
void handle_usages(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec, WalkState *state);
void cbm_finalize_lexical_usages(CBMExtractCtx *ctx, WalkState *state);
void handle_throws(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec, WalkState *state);
void handle_readwrites(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec, WalkState *state);
void handle_type_refs(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec, WalkState *state);
void handle_env_accesses(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                         WalkState *state);
void handle_type_assigns(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                         WalkState *state);

// Single-pass extraction using TSTreeCursor. Visits every node once,
// dispatching to all handlers per node. Replaces the 7 separate walk_*
// functions for calls/usages/throws/readwrites/type_refs/env_accesses/type_assigns.
// Definitions and imports stay as separate passes (different recursion patterns).
void cbm_extract_unified(CBMExtractCtx *ctx);

/* VB6: whether a `.Member` call at `position` sits in a `With obj` whose obj
 * is not Me (the obj's member, never the module's own; CBMCall.vb6_with_member).
 * Constant time: the walk keeps the answer per With frame. */
bool cbm_walk_vb6_with_member(const WalkState *state, uint32_t position);

#endif // CBM_EXTRACT_UNIFIED_H
