#include "type_rep.h"
#include "lsp_work.h"
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>

/* No real allocation lives in the first page; values below this are garbage
 * (e.g. small integers or truncated string bytes misread as pointers). */
enum { TR_MIN_PLAUSIBLE_PTR = 4096 };

// Singleton UNKNOWN type (no allocation needed).
static const CBMType unknown_singleton = {.kind = CBM_TYPE_UNKNOWN};

const CBMType *cbm_type_unknown(void) {
    return &unknown_singleton;
}

const CBMType *cbm_type_named(CBMArena *a, const char *qualified_name) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_NAMED;
    t->data.named.qualified_name = cbm_arena_strdup(a, qualified_name);
    return t;
}

const CBMType *cbm_type_named_of(CBMArena *a, const char *qualified_name,
                                 const CBMType *const *args) {
    CBMType *t = (CBMType *)cbm_type_named(a, qualified_name);
    if (t->kind == CBM_TYPE_NAMED)
        t->data.named.args = args && args[0] ? args : NULL;
    return t;
}

const CBMType *cbm_type_pointer(CBMArena *a, const CBMType *elem) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_POINTER;
    t->data.pointer.elem = elem;
    return t;
}

const CBMType *cbm_type_slice(CBMArena *a, const CBMType *elem) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_SLICE;
    t->data.slice.elem = elem;
    return t;
}

const CBMType *cbm_type_map(CBMArena *a, const CBMType *key, const CBMType *value) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_MAP;
    t->data.map.key = key;
    t->data.map.value = value;
    return t;
}

const CBMType *cbm_type_channel(CBMArena *a, const CBMType *elem, int direction) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_CHANNEL;
    t->data.channel.elem = elem;
    t->data.channel.direction = direction;
    return t;
}

const CBMType *cbm_type_func(CBMArena *a, const char **param_names, const CBMType **param_types,
                             const CBMType **return_types) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_FUNC;

    // Copy all arrays into arena memory to avoid dangling stack pointers.
    if (return_types) {
        int count = 0;
        while (return_types[count])
            count++;
        const CBMType **arr =
            (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
        if (arr) {
            for (int i = 0; i < count; i++)
                arr[i] = return_types[i];
            arr[count] = NULL;
            t->data.func.return_types = arr;
        }
    }
    if (param_types) {
        int count = 0;
        while (param_types[count])
            count++;
        const CBMType **arr =
            (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
        if (arr) {
            for (int i = 0; i < count; i++)
                arr[i] = param_types[i];
            arr[count] = NULL;
            t->data.func.param_types = arr;
        }
    }
    if (param_names) {
        int count = 0;
        while (param_names[count])
            count++;
        const char **arr = (const char **)cbm_arena_alloc(a, (count + 1) * sizeof(const char *));
        if (arr) {
            for (int i = 0; i < count; i++)
                arr[i] = param_names[i];
            arr[count] = NULL;
            t->data.func.param_names = arr;
        }
    }
    return t;
}

const CBMType **cbm_type_materialize_signature_params(CBMArena *a, const char *const *type_texts,
                                                      int count, CBMTypeTextParser parser,
                                                      void *parser_ctx) {
    if (count <= 0)
        return NULL;

    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(a, ((size_t)count + 1) * sizeof(const CBMType *));
    if (!types)
        return NULL;

    for (int i = 0; i < count; i++) {
        const char *text = type_texts ? type_texts[i] : NULL;
        if (!text || text[0] == '\0' || strcmp(text, "?") == 0) {
            types[i] = cbm_type_unknown();
            continue;
        }

        const CBMType *parsed = parser ? parser(a, text, parser_ctx) : NULL;
        types[i] = parsed ? parsed : cbm_type_unknown();
    }
    types[count] = NULL;
    return types;
}

const CBMType *cbm_type_func_replace_returns(CBMArena *a, const CBMType *old_signature,
                                             const CBMType *const *new_return_types) {
    if (!old_signature || old_signature->kind != CBM_TYPE_FUNC)
        return cbm_type_unknown();

    /* cbm_type_func only reads and then copies this vector into arena memory. */
    return cbm_type_func(a, old_signature->data.func.param_names,
                         old_signature->data.func.param_types, (const CBMType **)new_return_types);
}

const CBMType *cbm_type_builtin(CBMArena *a, const char *name) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_BUILTIN;
    t->data.builtin.name = cbm_arena_strdup(a, name);
    return t;
}

const CBMType *cbm_type_tuple(CBMArena *a, const CBMType **elems, int count) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_TUPLE;
    // Copy elems array
    const CBMType **arr =
        (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
    if (!arr)
        return &unknown_singleton;
    for (int i = 0; i < count; i++)
        arr[i] = elems[i];
    arr[count] = NULL;
    t->data.tuple.elems = arr;
    t->data.tuple.count = count;
    return t;
}

const CBMType *cbm_type_type_param(CBMArena *a, const char *name) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_TYPE_PARAM;
    t->data.type_param.name = cbm_arena_strdup(a, name);
    return t;
}

const CBMType *cbm_type_class_param(CBMArena *a, const char *name, const char *owner, int index) {
    CBMType *t = (CBMType *)cbm_type_type_param(a, name);
    if (t->kind == CBM_TYPE_TYPE_PARAM) {
        t->data.type_param.owner = owner;
        t->data.type_param.index = index;
    }
    return t;
}

const CBMType *cbm_type_reference(CBMArena *a, const CBMType *elem) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_REFERENCE;
    t->data.reference.elem = elem;
    return t;
}

const CBMType *cbm_type_rvalue_ref(CBMArena *a, const CBMType *elem) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_RVALUE_REF;
    t->data.reference.elem = elem;
    return t;
}

const CBMType *cbm_type_template(CBMArena *a, const char *name, const CBMType **args,
                                 int arg_count) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_TEMPLATE;
    t->data.template_type.template_name = cbm_arena_strdup(a, name);
    if (args && arg_count > 0) {
        const CBMType **arr =
            (const CBMType **)cbm_arena_alloc(a, (arg_count + 1) * sizeof(const CBMType *));
        if (arr) {
            for (int i = 0; i < arg_count; i++)
                arr[i] = args[i];
            arr[arg_count] = NULL;
            t->data.template_type.template_args = arr;
        }
    }
    t->data.template_type.arg_count = arg_count;
    return t;
}

const CBMType *cbm_type_alias(CBMArena *a, const char *alias_qn, const CBMType *underlying) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_ALIAS;
    t->data.alias.alias_qn = cbm_arena_strdup(a, alias_qn);
    t->data.alias.underlying = underlying;
    return t;
}

// --- Python-flavored constructors -------------------------------------------

/* Alternatives a union keeps, the first ones. Each step of `x = A() if c else x`
 * copies all alternatives before it, so without a limit a file of n such lines
 * needs memory for n * n of them. No variable in real code has this many. */
enum { CBM_TYPE_UNION_MAX = 256 };

// True when one of the first `count` members equals `t` structurally.
static bool union_has_member(const CBMType **members, int count, const CBMType *t) {
    for (int i = 0; i < count; i++) {
        CBM_LSP_WORK(1);
        if (cbm_type_equal(members[i], t))
            return true;
    }
    return false;
}

// Shared by Python (cbm_type_union) and TS (`A | B`). Flattens nested UNIONs and
// dedupes members by structural equality, in first-seen order, so the output is
// deterministic.
const CBMType *cbm_type_union(CBMArena *a, const CBMType **members, int count) {
    if (!members || count <= 0)
        return &unknown_singleton;

    // Flatten: nested UNIONs unfold their members into the parent.
    int flat_cap = 0;
    for (int i = 0; i < count && flat_cap < CBM_TYPE_UNION_MAX; i++)
        flat_cap += cbm_type_is_union(members[i]) ? members[i]->data.union_type.count : 1;
    if (flat_cap > CBM_TYPE_UNION_MAX)
        flat_cap = CBM_TYPE_UNION_MAX;
    const CBMType **flat =
        (const CBMType **)cbm_arena_alloc(a, ((size_t)flat_cap + 1) * sizeof(const CBMType *));
    if (!flat)
        return &unknown_singleton;
    /* A union's own members are distinct already, so each is compared only with
     * what came before that union: comparing them with each other again made a
     * chain of n alternatives cost n^3. */
    int unique_count = 0;
    for (int i = 0; i < count; i++) {
        const CBMType *m = members[i];
        if (!m || cbm_type_is_unknown(m))
            continue;
        const int before = unique_count;
        const bool nested = m->kind == CBM_TYPE_UNION;
        const CBMType **part = nested ? m->data.union_type.members : &m;
        const int part_count = nested ? m->data.union_type.count : 1;
        for (int j = 0; j < part_count && unique_count < flat_cap; j++) {
            if (!union_has_member(flat, before, part[j]))
                flat[unique_count++] = part[j];
        }
    }
    if (unique_count == 0)
        return &unknown_singleton;
    if (unique_count == 1)
        return flat[0];

    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_UNION;
    flat[unique_count] = NULL;
    t->data.union_type.members = flat;
    t->data.union_type.count = unique_count;
    return t;
}

const CBMType *cbm_type_optional(CBMArena *a, const CBMType *inner) {
    if (!inner)
        return &unknown_singleton;
    const CBMType *none_t = cbm_type_builtin(a, "None");
    const CBMType *members[2] = {inner, none_t};
    return cbm_type_union(a, members, 2);
}

const CBMType *cbm_type_literal(CBMArena *a, const CBMType *base, const char *literal_text) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_LITERAL;
    t->data.literal.base = base ? base : &unknown_singleton;
    t->data.literal.literal_text = literal_text ? cbm_arena_strdup(a, literal_text) : NULL;
    return t;
}

const CBMType *cbm_type_protocol(CBMArena *a, const char *qualified_name, const char **method_names,
                                 const CBMType **method_sigs) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_PROTOCOL;
    t->data.protocol.qualified_name = qualified_name ? cbm_arena_strdup(a, qualified_name) : NULL;

    int n = 0;
    if (method_names) {
        while (method_names[n])
            n++;
    }
    if (n > 0) {
        const char **names = (const char **)cbm_arena_alloc(a, (n + 1) * sizeof(const char *));
        const CBMType **sigs =
            (const CBMType **)cbm_arena_alloc(a, (n + 1) * sizeof(const CBMType *));
        if (names && sigs) {
            for (int i = 0; i < n; i++) {
                names[i] = cbm_arena_strdup(a, method_names[i]);
                sigs[i] = method_sigs ? method_sigs[i] : NULL;
            }
            names[n] = NULL;
            sigs[n] = NULL;
            t->data.protocol.method_names = names;
            t->data.protocol.method_sigs = sigs;
        }
    }
    return t;
}

const CBMType *cbm_type_module(CBMArena *a, const char *module_qn) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_MODULE;
    t->data.module.module_qn = module_qn ? cbm_arena_strdup(a, module_qn) : NULL;
    return t;
}

const CBMType *cbm_type_callable(CBMArena *a, const CBMType **param_types, int param_count,
                                 const CBMType *return_type) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_CALLABLE;
    t->data.callable.param_count = param_count;
    t->data.callable.return_type = return_type ? return_type : &unknown_singleton;
    if (param_count > 0 && param_types) {
        const CBMType **arr =
            (const CBMType **)cbm_arena_alloc(a, (param_count + 1) * sizeof(const CBMType *));
        if (arr) {
            for (int i = 0; i < param_count; i++)
                arr[i] = param_types[i];
            arr[param_count] = NULL;
            t->data.callable.param_types = arr;
        }
    }
    return t;
}

// --- TS-specific constructors -----------------------------------------------

const CBMType *cbm_type_intersection(CBMArena *a, const CBMType **members, int count) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_INTERSECTION;
    if (members && count > 0) {
        const CBMType **arr =
            (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
        if (arr) {
            for (int i = 0; i < count; i++)
                arr[i] = members[i];
            arr[count] = NULL;
            t->data.union_type.members = arr;
        }
    }
    t->data.union_type.count = count;
    return t;
}

const CBMType *cbm_type_ts_literal(CBMArena *a, const char *tag, const char *value) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_TS_LITERAL;
    t->data.literal_ts.tag = tag ? cbm_arena_strdup(a, tag) : NULL;
    t->data.literal_ts.value = value ? cbm_arena_strdup(a, value) : NULL;
    return t;
}

const CBMType *cbm_type_indexed(CBMArena *a, const CBMType *object, const CBMType *index) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_INDEXED;
    t->data.indexed.object = object;
    t->data.indexed.index = index;
    return t;
}

const CBMType *cbm_type_keyof(CBMArena *a, const CBMType *operand) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_KEYOF;
    t->data.keyof.operand = operand;
    return t;
}

const CBMType *cbm_type_typeof_query(CBMArena *a, const char *expr) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_TYPEOF_QUERY;
    t->data.typeof_query.expr = expr ? cbm_arena_strdup(a, expr) : NULL;
    return t;
}

const CBMType *cbm_type_conditional(CBMArena *a, const CBMType *check, const CBMType *extends,
                                    const CBMType *true_branch, const CBMType *false_branch) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_CONDITIONAL;
    t->data.conditional.check = check;
    t->data.conditional.extends = extends;
    t->data.conditional.true_branch = true_branch;
    t->data.conditional.false_branch = false_branch;
    return t;
}

const CBMType *cbm_type_object_lit(CBMArena *a, const char **prop_names, const CBMType **prop_types,
                                   const CBMType *call_signature, const CBMType *index_value) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_OBJECT_LIT;
    if (prop_names && prop_types) {
        int count = 0;
        while (prop_names[count] && prop_types[count])
            count++;
        if (count > 0) {
            const char **name_arr =
                (const char **)cbm_arena_alloc(a, (count + 1) * sizeof(const char *));
            const CBMType **type_arr =
                (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
            if (name_arr && type_arr) {
                for (int i = 0; i < count; i++) {
                    name_arr[i] = prop_names[i];
                    type_arr[i] = prop_types[i];
                }
                name_arr[count] = NULL;
                type_arr[count] = NULL;
                t->data.object_lit.prop_names = name_arr;
                t->data.object_lit.prop_types = type_arr;
            }
        }
    }
    t->data.object_lit.call_signature = call_signature;
    t->data.object_lit.index_value = index_value;
    return t;
}

const CBMType *cbm_type_infer(CBMArena *a, const char *name) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_INFER;
    t->data.infer.name = name ? cbm_arena_strdup(a, name) : NULL;
    return t;
}

const CBMType *cbm_type_mapped(CBMArena *a, const char *key_name, const CBMType *key_constraint,
                               const CBMType *value) {
    CBMType *t = (CBMType *)cbm_arena_alloc(a, sizeof(CBMType));
    if (!t)
        return &unknown_singleton;
    memset(t, 0, sizeof(CBMType));
    t->kind = CBM_TYPE_MAPPED;
    t->data.mapped.key_name = key_name ? cbm_arena_strdup(a, key_name) : NULL;
    t->data.mapped.key_constraint = key_constraint;
    t->data.mapped.value = value;
    return t;
}

// Operations

const CBMType *cbm_type_deref(const CBMType *t) {
    if (!t)
        return t;
    // Unwrap references transparently (C++ member access through refs)
    if (t->kind == CBM_TYPE_REFERENCE || t->kind == CBM_TYPE_RVALUE_REF)
        return t->data.reference.elem;
    if (t->kind != CBM_TYPE_POINTER)
        return t;
    return t->data.pointer.elem;
}

const CBMType *cbm_type_elem(const CBMType *t) {
    if (!t)
        return cbm_type_unknown();
    switch (t->kind) {
    case CBM_TYPE_POINTER:
        return t->data.pointer.elem;
    case CBM_TYPE_SLICE:
        return t->data.slice.elem;
    case CBM_TYPE_CHANNEL:
        return t->data.channel.elem;
    case CBM_TYPE_REFERENCE:
        return t->data.reference.elem;
    case CBM_TYPE_RVALUE_REF:
        return t->data.reference.elem;
    default:
        return cbm_type_unknown();
    }
}

bool cbm_type_is_unknown(const CBMType *t) {
    if (!t)
        return true;
    /* Guard against dangling pointers from stale field_types entries.
     * Check alignment before dereferencing — misaligned pointer means garbage. */
    if (((uintptr_t)t & (_Alignof(CBMType) - 1)) != 0)
        return true;
    return t->kind == CBM_TYPE_UNKNOWN;
}

bool cbm_type_is_interface(const CBMType *t) {
    return t && t->kind == CBM_TYPE_INTERFACE;
}

bool cbm_type_is_pointer(const CBMType *t) {
    return t && t->kind == CBM_TYPE_POINTER;
}

bool cbm_type_is_reference(const CBMType *t) {
    return t && (t->kind == CBM_TYPE_REFERENCE || t->kind == CBM_TYPE_RVALUE_REF);
}

bool cbm_type_is_union(const CBMType *t) {
    return t && t->kind == CBM_TYPE_UNION;
}

bool cbm_type_is_protocol(const CBMType *t) {
    return t && t->kind == CBM_TYPE_PROTOCOL;
}

bool cbm_type_is_module(const CBMType *t) {
    return t && t->kind == CBM_TYPE_MODULE;
}

static bool str_eq_or_both_null(const char *a, const char *b) {
    if (a == b)
        return true;
    if (!a || !b)
        return false;
    return strcmp(a, b) == 0;
}

static bool type_args_equal(const CBMType *const *a, const CBMType *const *b) {
    int i = 0;
    while (a && b && a != b && a[i] && b[i]) {
        if (!cbm_type_equal(a[i], b[i]))
            return false;
        i++;
    }
    return a == b || (a && b && a[i] == b[i]);
}

bool cbm_type_equal(const CBMType *a, const CBMType *b) {
    if (a == b)
        return true;
    if (!a || !b)
        return false;
    if (a->kind != b->kind)
        return false;

    switch (a->kind) {
    case CBM_TYPE_UNKNOWN:
        return true;
    case CBM_TYPE_NAMED:
        return str_eq_or_both_null(a->data.named.qualified_name, b->data.named.qualified_name) &&
               type_args_equal(a->data.named.args, b->data.named.args);
    case CBM_TYPE_BUILTIN:
        return str_eq_or_both_null(a->data.builtin.name, b->data.builtin.name);
    case CBM_TYPE_TYPE_PARAM:
        return str_eq_or_both_null(a->data.type_param.name, b->data.type_param.name) &&
               str_eq_or_both_null(a->data.type_param.owner, b->data.type_param.owner);
    case CBM_TYPE_POINTER:
        return cbm_type_equal(a->data.pointer.elem, b->data.pointer.elem);
    case CBM_TYPE_SLICE:
        return cbm_type_equal(a->data.slice.elem, b->data.slice.elem);
    case CBM_TYPE_REFERENCE:
    case CBM_TYPE_RVALUE_REF:
        return cbm_type_equal(a->data.reference.elem, b->data.reference.elem);
    case CBM_TYPE_MAP:
        return cbm_type_equal(a->data.map.key, b->data.map.key) &&
               cbm_type_equal(a->data.map.value, b->data.map.value);
    case CBM_TYPE_CHANNEL:
        return a->data.channel.direction == b->data.channel.direction &&
               cbm_type_equal(a->data.channel.elem, b->data.channel.elem);
    case CBM_TYPE_TUPLE: {
        if (a->data.tuple.count != b->data.tuple.count)
            return false;
        for (int i = 0; i < a->data.tuple.count; i++) {
            if (!cbm_type_equal(a->data.tuple.elems[i], b->data.tuple.elems[i]))
                return false;
        }
        return true;
    }
    case CBM_TYPE_TEMPLATE: {
        if (!str_eq_or_both_null(a->data.template_type.template_name,
                                 b->data.template_type.template_name))
            return false;
        if (a->data.template_type.arg_count != b->data.template_type.arg_count)
            return false;
        for (int i = 0; i < a->data.template_type.arg_count; i++) {
            if (!cbm_type_equal(a->data.template_type.template_args[i],
                                b->data.template_type.template_args[i]))
                return false;
        }
        return true;
    }
    case CBM_TYPE_ALIAS:
        return str_eq_or_both_null(a->data.alias.alias_qn, b->data.alias.alias_qn);
    case CBM_TYPE_UNION: {
        if (a->data.union_type.count != b->data.union_type.count)
            return false;
        // Order-independent: every a-member must appear in b's set.
        for (int i = 0; i < a->data.union_type.count; i++) {
            bool found = false;
            for (int j = 0; j < b->data.union_type.count; j++) {
                if (cbm_type_equal(a->data.union_type.members[i], b->data.union_type.members[j])) {
                    found = true;
                    break;
                }
            }
            if (!found)
                return false;
        }
        return true;
    }
    case CBM_TYPE_LITERAL:
        return cbm_type_equal(a->data.literal.base, b->data.literal.base) &&
               str_eq_or_both_null(a->data.literal.literal_text, b->data.literal.literal_text);
    case CBM_TYPE_PROTOCOL:
        return str_eq_or_both_null(a->data.protocol.qualified_name,
                                   b->data.protocol.qualified_name);
    case CBM_TYPE_MODULE:
        return str_eq_or_both_null(a->data.module.module_qn, b->data.module.module_qn);
    case CBM_TYPE_CALLABLE: {
        if (a->data.callable.param_count != b->data.callable.param_count)
            return false;
        if (!cbm_type_equal(a->data.callable.return_type, b->data.callable.return_type))
            return false;
        if (a->data.callable.param_count > 0) {
            for (int i = 0; i < a->data.callable.param_count; i++) {
                if (!cbm_type_equal(a->data.callable.param_types[i],
                                    b->data.callable.param_types[i]))
                    return false;
            }
        }
        return true;
    }
    case CBM_TYPE_INTERSECTION: {
        // Same shape as UNION; compare order-independently.
        if (a->data.union_type.count != b->data.union_type.count)
            return false;
        for (int i = 0; i < a->data.union_type.count; i++) {
            bool found = false;
            for (int j = 0; j < b->data.union_type.count; j++) {
                if (cbm_type_equal(a->data.union_type.members[i], b->data.union_type.members[j])) {
                    found = true;
                    break;
                }
            }
            if (!found)
                return false;
        }
        return true;
    }
    case CBM_TYPE_TS_LITERAL:
        return str_eq_or_both_null(a->data.literal_ts.tag, b->data.literal_ts.tag) &&
               str_eq_or_both_null(a->data.literal_ts.value, b->data.literal_ts.value);
    case CBM_TYPE_INDEXED:
        return cbm_type_equal(a->data.indexed.object, b->data.indexed.object) &&
               cbm_type_equal(a->data.indexed.index, b->data.indexed.index);
    case CBM_TYPE_KEYOF:
        return cbm_type_equal(a->data.keyof.operand, b->data.keyof.operand);
    case CBM_TYPE_TYPEOF_QUERY:
        return str_eq_or_both_null(a->data.typeof_query.expr, b->data.typeof_query.expr);
    case CBM_TYPE_CONDITIONAL:
        return cbm_type_equal(a->data.conditional.check, b->data.conditional.check) &&
               cbm_type_equal(a->data.conditional.extends, b->data.conditional.extends) &&
               cbm_type_equal(a->data.conditional.true_branch, b->data.conditional.true_branch) &&
               cbm_type_equal(a->data.conditional.false_branch, b->data.conditional.false_branch);
    case CBM_TYPE_INFER:
        return str_eq_or_both_null(a->data.infer.name, b->data.infer.name);
    case CBM_TYPE_OBJECT_LIT:
    case CBM_TYPE_MAPPED:
    case CBM_TYPE_FUNC:
    case CBM_TYPE_INTERFACE:
    case CBM_TYPE_STRUCT:
        // Structural equality on these is expensive and rarely needed by callers
        // beyond pointer identity (already checked above). Treat as not-equal.
        return false;
    }
    return false;
}

bool cbm_type_protocol_satisfied_by(const CBMType *proto, const CBMType *candidate) {
    if (!proto || proto->kind != CBM_TYPE_PROTOCOL)
        return false;
    if (!candidate)
        return false;
    // candidate must be a NAMED or PROTOCOL type with a method-name set we
    // can inspect. For PROTOCOL candidates, trivially satisfied if every
    // proto method appears in candidate's method list.
    if (candidate->kind == CBM_TYPE_PROTOCOL) {
        if (!proto->data.protocol.method_names)
            return true;
        for (int i = 0; proto->data.protocol.method_names[i]; i++) {
            const char *needed = proto->data.protocol.method_names[i];
            bool found = false;
            if (candidate->data.protocol.method_names) {
                for (int j = 0; candidate->data.protocol.method_names[j]; j++) {
                    if (str_eq_or_both_null(needed, candidate->data.protocol.method_names[j])) {
                        found = true;
                        break;
                    }
                }
            }
            if (!found)
                return false;
        }
        return true;
    }
    // Nominal candidates require the registry — caller's responsibility.
    return false;
}

const CBMType *cbm_type_resolve_alias(const CBMType *t) {
    for (int i = 0; i < 16 && t; i++) {
        if (t->kind != CBM_TYPE_ALIAS)
            return t;
        if (!t->data.alias.underlying)
            return t;
        t = t->data.alias.underlying;
    }
    return t;
}

// Generic substitution: recursively replace TYPE_PARAM with concrete types.
const CBMType *cbm_type_substitute(CBMArena *a, const CBMType *t, const char **type_params,
                                   const CBMType **type_args) {
    if (!t)
        return cbm_type_unknown();
    if (!type_params || !type_args)
        return t;

    /* type_args may be SHORTER than type_params — a class template instantiated
     * with fewer args than declared params, or trailing default template args
     * (e.g. `Box<Widget>` for `template<class T, class U, class V>`). Indexing
     * type_args[i] by the type_params loop index would then read past the args
     * array, yielding a bogus CBMType* that is later dereferenced -> SEGV (#427).
     * type_params is always NULL-terminated; type_args is either parallel-length
     * (some callers pass a fixed positional array that is NOT NULL-terminated) or
     * shorter-and-NULL-terminated. Bound the length walk by the param count so it
     * can never run off a non-terminated args array, then bound every type_args[i]
     * access by the result. */
    int nparams = 0;
    while (type_params[nparams]) {
        nparams++;
    }
    /* Contract: type_args must be NULL-terminated (it may be shorter than
     * type_params). A misaligned or null-page value can never be a real
     * CBMType* — it means a caller passed an unterminated array and the walk
     * is reading uninitialized memory (seen on bitcoin's serialize.h: an
     * explicit-template-arg call bound T to stack garbage that was woven into
     * the registered type graph and dereferenced later -> SIGSEGV). Treat such
     * values as the terminator so garbage can never enter a type graph. */
    int args_len = 0;
    while (args_len < nparams && type_args[args_len] &&
           ((uintptr_t)type_args[args_len] & (sizeof(void *) - 1)) == 0 &&
           (uintptr_t)type_args[args_len] >= TR_MIN_PLAUSIBLE_PTR) {
        args_len++;
    }

    switch (t->kind) {
    case CBM_TYPE_TYPE_PARAM: {
        for (int i = 0; type_params[i]; i++) {
            if (strcmp(t->data.type_param.name, type_params[i]) == 0) {
                return (i < args_len && type_args[i]) ? type_args[i] : t;
            }
        }
        return t; // unmatched param stays as-is
    }
    case CBM_TYPE_NAMED: {
        // Also substitute NAMED types matching template param names.
        // c_parse_return_type_text may parse "A" as NAMED("test.main.A")
        // instead of TYPE_PARAM("A") — check both full QN and short name.
        const char *qn = t->data.named.qualified_name;
        if (qn) {
            const char *short_name = strrchr(qn, '.');
            short_name = short_name ? short_name + 1 : qn;
            for (int i = 0; type_params[i]; i++) {
                if (strcmp(qn, type_params[i]) == 0 || strcmp(short_name, type_params[i]) == 0) {
                    return (i < args_len && type_args[i]) ? type_args[i] : t;
                }
            }
        }
        return t;
    }
    case CBM_TYPE_POINTER:
        return cbm_type_pointer(
            a, cbm_type_substitute(a, t->data.pointer.elem, type_params, type_args));
    case CBM_TYPE_REFERENCE:
        return cbm_type_reference(
            a, cbm_type_substitute(a, t->data.reference.elem, type_params, type_args));
    case CBM_TYPE_RVALUE_REF:
        return cbm_type_rvalue_ref(
            a, cbm_type_substitute(a, t->data.reference.elem, type_params, type_args));
    case CBM_TYPE_SLICE:
        return cbm_type_slice(a,
                              cbm_type_substitute(a, t->data.slice.elem, type_params, type_args));
    case CBM_TYPE_MAP:
        return cbm_type_map(a, cbm_type_substitute(a, t->data.map.key, type_params, type_args),
                            cbm_type_substitute(a, t->data.map.value, type_params, type_args));
    case CBM_TYPE_CHANNEL:
        return cbm_type_channel(
            a, cbm_type_substitute(a, t->data.channel.elem, type_params, type_args),
            t->data.channel.direction);
    case CBM_TYPE_TUPLE: {
        int count = t->data.tuple.count;
        const CBMType **elems =
            (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
        if (!elems)
            return t;
        for (int i = 0; i < count; i++) {
            elems[i] = cbm_type_substitute(a, t->data.tuple.elems[i], type_params, type_args);
        }
        elems[count] = NULL;
        return cbm_type_tuple(a, elems, count);
    }
    case CBM_TYPE_UNION:
    case CBM_TYPE_INTERSECTION: {
        int count = t->data.union_type.count;
        if (count <= 0 || !t->data.union_type.members)
            return t;
        const CBMType **elems =
            (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
        if (!elems)
            return t;
        for (int i = 0; i < count; i++) {
            elems[i] =
                cbm_type_substitute(a, t->data.union_type.members[i], type_params, type_args);
        }
        elems[count] = NULL;
        return t->kind == CBM_TYPE_UNION ? cbm_type_union(a, elems, count)
                                         : cbm_type_intersection(a, elems, count);
    }
    case CBM_TYPE_INDEXED:
        return cbm_type_indexed(
            a, cbm_type_substitute(a, t->data.indexed.object, type_params, type_args),
            cbm_type_substitute(a, t->data.indexed.index, type_params, type_args));
    case CBM_TYPE_KEYOF:
        return cbm_type_keyof(
            a, cbm_type_substitute(a, t->data.keyof.operand, type_params, type_args));
    case CBM_TYPE_CONDITIONAL:
        return cbm_type_conditional(
            a, cbm_type_substitute(a, t->data.conditional.check, type_params, type_args),
            cbm_type_substitute(a, t->data.conditional.extends, type_params, type_args),
            cbm_type_substitute(a, t->data.conditional.true_branch, type_params, type_args),
            cbm_type_substitute(a, t->data.conditional.false_branch, type_params, type_args));
    case CBM_TYPE_FUNC: {
        // Recurse into param_types and return_types. Param/return arrays may be NULL.
        const CBMType **new_params = NULL;
        const CBMType **new_returns = NULL;
        if (t->data.func.param_types) {
            int pc = 0;
            while (t->data.func.param_types[pc])
                pc++;
            new_params =
                (const CBMType **)cbm_arena_alloc(a, (size_t)(pc + 1) * sizeof(const CBMType *));
            if (!new_params)
                return t;
            for (int i = 0; i < pc; i++) {
                new_params[i] =
                    cbm_type_substitute(a, t->data.func.param_types[i], type_params, type_args);
            }
            new_params[pc] = NULL;
        }
        if (t->data.func.return_types) {
            int rc = 0;
            while (t->data.func.return_types[rc])
                rc++;
            new_returns =
                (const CBMType **)cbm_arena_alloc(a, (size_t)(rc + 1) * sizeof(const CBMType *));
            if (!new_returns)
                return t;
            for (int i = 0; i < rc; i++) {
                new_returns[i] =
                    cbm_type_substitute(a, t->data.func.return_types[i], type_params, type_args);
            }
            new_returns[rc] = NULL;
        }
        return cbm_type_func(a, t->data.func.param_names, new_params, new_returns);
    }
    case CBM_TYPE_TEMPLATE: {
        if (!t->data.template_type.template_args || t->data.template_type.arg_count == 0)
            return t;
        int ac = t->data.template_type.arg_count;
        const CBMType **new_args =
            (const CBMType **)cbm_arena_alloc(a, (size_t)(ac + 1) * sizeof(const CBMType *));
        if (!new_args)
            return t;
        for (int i = 0; i < ac; i++) {
            new_args[i] = cbm_type_substitute(a, t->data.template_type.template_args[i],
                                              type_params, type_args);
        }
        new_args[ac] = NULL;
        return cbm_type_template(a, t->data.template_type.template_name, new_args, ac);
    }
    default:
        // BUILTIN, INTERFACE, STRUCT, LITERAL, TYPEOF_QUERY, OBJECT_LIT, INFER, MAPPED,
        // ALIAS — no in-place substitution needed at v1 (or stub-only).
        return t;
    }
}

/* ── Declared-type identities of one definition ─────────────────── */

/* One identity: offsets into the index's copy of the scope, where '=' and '|'
 * are cut to NULs (12 bytes; len 0 = an empty slot). */
typedef struct {
    uint32_t name;
    uint32_t len;
    uint32_t qn;
} cbm_type_scope_entry_t;

/* Up to TYPE_SCOPE_LIST_MAX identities (most definitions have one to three)
 * are a plain list a lookup scans, a bounded cost; more are an open-addressing
 * table of a power-of-two size. Same answers either way. */
enum { TYPE_SCOPE_LIST_MAX = 4 };

struct cbm_type_scope_index {
    const char *text;              /* the copy the entries point into */
    cbm_type_scope_entry_t *slots; /* the list (mask 0) or the table */
    uint32_t mask;                 /* table size - 1, or 0 for a list */
    uint32_t count;                /* list entries */
};

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_type_scope_index_work;
uint64_t cbm_type_scope_index_test_work(void) {
    return atomic_load_explicit(&g_type_scope_index_work, memory_order_relaxed);
}
#define TYPE_SCOPE_INDEX_WORK(n) \
    atomic_fetch_add_explicit(&g_type_scope_index_work, (uint64_t)(n), memory_order_relaxed)
#else
#define TYPE_SCOPE_INDEX_WORK(n) ((void)0)
#endif

static uint32_t type_scope_hash(const char *s, size_t len) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; i++) {
        h = (h ^ (unsigned char)s[i]) * 16777619u;
    }
    return h;
}

const cbm_type_scope_index_t *cbm_type_scope_index(CBMArena *a, const char *scope) {
    if (!a || !scope || !scope[0]) {
        return NULL;
    }
    size_t n = strlen(scope);
    TYPE_SCOPE_INDEX_WORK(n);
    if (n >= UINT32_MAX) {
        return NULL;
    }
    uint32_t entries = 1;
    for (size_t i = 0; i < n; i++) {
        entries += scope[i] == '|';
    }
    bool list = entries <= TYPE_SCOPE_LIST_MAX;
    uint32_t size = list ? entries : 4;
    while (!list && size < entries * 2) {
        size *= 2;
    }
    char *copy = cbm_arena_strndup(a, scope, n);
    cbm_type_scope_index_t *ix = (cbm_type_scope_index_t *)cbm_arena_alloc(a, sizeof(*ix));
    cbm_type_scope_entry_t *slots =
        (cbm_type_scope_entry_t *)cbm_arena_alloc(a, (size_t)size * sizeof(*slots));
    if (!copy || !ix || !slots) {
        return NULL;
    }
    memset(slots, 0, (size_t)size * sizeof(*slots));
    *ix = (cbm_type_scope_index_t){.text = copy, .slots = slots, .mask = list ? 0 : size - 1};
    for (char *p = copy; p && *p;) {
        char *bar = strchr(p, '|');
        if (bar) {
            *bar = '\0';
        }
        char *eq = strchr(p, '=');
        if (eq && eq > p && eq[1]) {
            *eq = '\0';
            uint32_t len = (uint32_t)(eq - p);
            cbm_type_scope_entry_t e = {
                .name = (uint32_t)(p - copy), .len = len, .qn = (uint32_t)(eq + 1 - copy)};
            uint32_t at = list ? 0 : type_scope_hash(p, len) & ix->mask;
            uint32_t end = list ? ix->count : UINT32_MAX;
            /* the first entry of a spelling stands */
            while (at < end && slots[at].len &&
                   !(slots[at].len == len && memcmp(copy + slots[at].name, p, len) == 0)) {
                TYPE_SCOPE_INDEX_WORK(1);
                at = list ? at + 1 : (at + 1) & ix->mask;
            }
            if (list && at == ix->count) {
                slots[ix->count++] = e;
            } else if (!list && !slots[at].len) {
                slots[at] = e;
            }
        }
        p = bar ? bar + 1 : NULL;
    }
    return ix;
}

const char *cbm_type_scope_find(const cbm_type_scope_index_t *ix, const char *name,
                                size_t name_len) {
    if (!ix || !name || name_len == 0) {
        return NULL;
    }
    TYPE_SCOPE_INDEX_WORK(name_len);
    const cbm_type_scope_entry_t *slots = ix->slots;
    if (ix->mask == 0) {
        for (uint32_t i = 0; i < ix->count; i++) {
            TYPE_SCOPE_INDEX_WORK(1);
            if (slots[i].len == name_len && memcmp(ix->text + slots[i].name, name, name_len) == 0) {
                return ix->text + slots[i].qn;
            }
        }
        return NULL;
    }
    uint32_t at = type_scope_hash(name, name_len) & ix->mask;
    while (slots[at].len) {
        TYPE_SCOPE_INDEX_WORK(1);
        if (slots[at].len == name_len && memcmp(ix->text + slots[at].name, name, name_len) == 0) {
            return ix->text + slots[at].qn;
        }
        at = (at + 1) & ix->mask;
    }
    return NULL;
}
