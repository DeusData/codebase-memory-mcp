/* Contracts share the scalar IR across all languages. The original contract
 * and Boolean formula grammars share comparison parsing. Neither evaluates
 * source fragments with a project's own toolchain. */
#include "verify/loop.h"
#include "verify/formula.h"
#include "verify/kernel_internal.h"
#include "foundation/mem_core.h"
#include <stdio.h>
#include <string.h>

static void skip_space(const char **at) {
    *at += strspn(*at, " \t\r\n");
}

static bool consume(const char **at, const char *token) {
    skip_space(at);
    size_t n = strlen(token);
    if (strncmp(*at, token, n) != 0)
        return false;
    *at += n;
    return true;
}

static bool number(const char **at, hv_term *term) {
    bool negative = **at == '-';
    if (negative)
        (*at)++;
    size_t digits = strspn(*at, "0123456789");
    if (digits == 0 || digits > 10 || (digits > 1 && **at == '0'))
        return false;
    int64_t n = 0;
    for (size_t i = 0; i < digits; ++i)
        n = n * 10 + ((*at)[i] - '0');
    if (negative)
        n = -n;
    if (n < INT32_MIN || n > INT32_MAX)
        return false;
    *term = (hv_term){HV_CONST, (int32_t)n};
    *at += digits;
    return true;
}

static bool term_read(const hv_program *p, const char **at, bool post, hv_term *term) {
    skip_space(at);
    if (**at == '-' || (**at >= '0' && **at <= '9'))
        return number(at, term);
    bool old = post && consume(at, "old(");
    skip_space(at);
    const char *start = *at;
    size_t n = strspn(start, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789");
    if (!n || n >= HV_NAME)
        return false;
    *at += n;
    if (old && !consume(at, ")"))
        return false;
    if (post && !old && n == 6 && !memcmp(start, "result", n)) {
        *term = (hv_term){HV_RESULT, 0};
        return true;
    }
    for (int i = 0; i < p->params; ++i) {
        if (strlen(p->names[i]) == n && !memcmp(start, p->names[i], n)) {
            *term = (hv_term){i, 0};
            return true;
        }
    }
    return false;
}

static bool comparison(const hv_program *p, const char **at, bool post, hv_pred *pred) {
    static const struct {
        const char *token;
        hv_op op;
    } ops[] = {{"==", HV_EQ}, {"!=", HV_NE}, {"<=", HV_LE},
               {">=", HV_GE}, {"<", HV_LT},  {">", HV_GT}};
    if (!term_read(p, at, post, &pred->left))
        return false;
    for (size_t i = 0; i < sizeof(ops) / sizeof(ops[0]); ++i) {
        if (consume(at, ops[i].token)) {
            pred->op = ops[i].op;
            return term_read(p, at, post, &pred->right);
        }
    }
    return false;
}

static bool parse_requires(const hv_program *p, const char *s, hv_contract *c) {
    if (!s)
        return true;
    const char *begin = s;
    if (consume(&s, "true")) {
        skip_space(&s);
        if (!*s)
            return true;
        s = begin;
    }
    do {
        if (c->count == HV_REQUIRES || !comparison(p, &s, false, &c->requires_list[c->count]))
            return false;
        ++c->count;
    } while (consume(&s, "&&"));
    return !*s;
}

/* Keep the Boolean contract grammar separate from ordinary integer terms.
 * The proof kernel sees only the two canonical values of a predicate. */
bool hv_parse_boolean(const hv_program *p, const char *pre, const char *post, hv_contract *c) {
    *c = (hv_contract){0};
    if (!post || !parse_requires(p, pre, c) || !consume(&post, "result"))
        return false;
    hv_op op = HV_EQ;
    if (consume(&post, "!="))
        op = HV_NE;
    else if (!consume(&post, "=="))
        return false;
    bool value = consume(&post, "true");
    if (!value && !consume(&post, "false"))
        return false;
    skip_space(&post);
    c->ensures = (hv_pred){{HV_RESULT, 0}, {HV_CONST, value}, op};
    return !*post;
}

bool hv_parse_contract(const hv_program *p, const char *pre, const char *post, hv_contract *c,
                       char *reason, size_t size) {
    *c = (hv_contract){0};
    for (int i = 0; i < p->params; ++i) {
        if (strcmp(p->names[i], "result") == 0) {
            snprintf(reason, size, "parameter name 'result' conflicts with postcondition");
            return false;
        }
    }
    if (!parse_requires(p, pre, c)) {
        snprintf(reason, size,
                 "requires must be true or up to %d parameter comparisons joined by &&",
                 HV_REQUIRES);
        return false;
    }
    if (post && comparison(p, &post, true, &c->ensures)) {
        skip_space(&post);
        if (!*post && (c->ensures.left.var == HV_RESULT || c->ensures.right.var == HV_RESULT))
            return true;
    }
    snprintf(reason, size,
             "ensures requires a single comparison involving result and known i32 terms");
    return false;
}

/* Original parameters denote entry values. Give the changing counter a
 * distinct name only while parsing the invariant. */
bool hv_parse_invariant(hv_program *p, const char *text, hv_induction *spec) {
    if (!p || !spec || !text || p->params < 1 || p->params >= HV_PARAMS)
        return false;
    for (int i = 0; i < p->params; ++i)
        if (!strcmp(p->names[i], "current"))
            return false;
    hv_contract hints = {0};
    memcpy(p->names[p->params++], "current", sizeof("current"));
    bool ok = parse_requires(p, text, &hints);
    memset(p->names[--p->params], 0, HV_NAME);
    if (!ok || hints.count > HV_LOOP_HINTS)
        return false;
    spec->count = hints.count;
    memcpy(spec->hints, hints.requires_list, sizeof(hv_pred) * hints.count);
    return true;
}

/* Formula mode. Build a postorder tree using explicit operator and value
 * stacks. Mark negation on each subtree root so runs of ! need no AST nodes.
 * The order of the first five tags gives their precedence. */
enum { FORMULA_BYTES = 4096, FORMULA_NODES = 1024, FORMULA_STEPS = 65536 };
typedef enum { F_GROUP, F_IMPLIES, F_OR, F_AND, F_NOT, F_ATOM, F_TRUE, F_FALSE } formula_op;

typedef struct {
    formula_op op;
    bool negated;
    int left, right, next;
    hv_pred atom;
} formula_node;

typedef struct {
    formula_node tree[FORMULA_NODES];
    int nodes, depth;
    int values[FORMULA_NODES], value_count;
    formula_op ops[FORMULA_NODES];
    int op_count;
    int prefixes[FORMULA_NODES];
    bool result;
} formula_parser;

static bool formula_names(const hv_program *p) {
    if (!p || p->params < 0 || p->params > HV_PARAMS)
        return false;
    for (int i = 0; i < p->params; ++i) {
        const char *s = p->names[i];
        if (!memchr(s, 0, HV_NAME) || !*s || (*s >= '0' && *s <= '9') ||
            s[strspn(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789")] ||
            !strcmp(s, "true") || !strcmp(s, "false") || !strcmp(s, "result") || !strcmp(s, "old"))
            return false;
        for (int j = 0; j < i; ++j)
            if (!strcmp(s, p->names[j]))
                return false;
    }
    return true;
}

static bool boolean_literal(const char **at, const char *word) {
    size_t n = strlen(word);
    if (strncmp(*at, word, n) ||
        strspn(*at + n, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789"))
        return false;
    *at += n;
    return true;
}

static const char *push_operator(formula_parser *r, formula_op op) {
    if ((op == F_GROUP || op == F_NOT || op == F_IMPLIES) && ++r->depth > HV_NESTING)
        return "formula nesting budget exceeded";
    if (r->op_count == FORMULA_NODES)
        return "formula operator budget exceeded";
    r->ops[r->op_count++] = op;
    return NULL;
}

static const char *reduce_operators(formula_parser *r, formula_op incoming) {
    while (r->op_count) {
        formula_op top = r->ops[r->op_count - 1];
        /* Implication associates to the right. Other binary operators reduce
         * a preceding operator at the same precedence before continuing. */
        if (top == F_GROUP || top < incoming || (top == F_IMPLIES && incoming == F_IMPLIES))
            break;
        --r->op_count;
        if (r->value_count < (top == F_NOT ? 1 : 2))
            return "missing formula operand";
        if (top == F_NOT) {
            --r->depth;
            formula_node *n = &r->tree[r->values[r->value_count - 1]];
            n->negated = !n->negated;
            continue;
        }
        if (top == F_IMPLIES)
            --r->depth;
        if (r->nodes == FORMULA_NODES)
            return "formula node budget exceeded";
        int right = r->values[--r->value_count];
        int left = r->values[--r->value_count];
        r->tree[r->nodes] = (formula_node){.op = top, .left = left, .right = right};
        r->values[r->value_count++] = r->nodes++;
    }
    return NULL;
}

static const char *read_formula(const hv_program *p, const char *s, bool post, formula_parser *r) {
    r->nodes = r->depth = r->op_count = r->value_count = 0;
    r->result = false;
    for (size_t i = 0; s[i]; ++i)
        if (i == FORMULA_BYTES)
            return "formula byte budget exceeded";

    bool operand = true;
    while (true) {
        skip_space(&s);
        if (operand) {
            if (*s == '(' || *s == '!') {
                const char *error = push_operator(r, *s++ == '(' ? F_GROUP : F_NOT);
                if (error)
                    return error;
                continue;
            }
            if (r->nodes == FORMULA_NODES)
                return "formula node budget exceeded";
            formula_node n = {.op = F_ATOM};
            if (boolean_literal(&s, "true"))
                n.op = F_TRUE;
            else if (boolean_literal(&s, "false"))
                n.op = F_FALSE;
            else if (!comparison(p, &s, post, &n.atom))
                return "expected true, false or a comparison of known i32 terms";
            else if (n.atom.left.var == HV_RESULT || n.atom.right.var == HV_RESULT)
                r->result = true;
            r->tree[r->nodes] = n;
            r->values[r->value_count++] = r->nodes++;
            operand = false;
            continue;
        }

        formula_op op;
        if (!*s || *s == ')')
            op = F_GROUP;
        else if (consume(&s, "&&"))
            op = F_AND;
        else if (consume(&s, "||"))
            op = F_OR;
        else if (consume(&s, "=>"))
            op = F_IMPLIES;
        else
            return "expected &&, ||, => or end of formula";
        const char *error = reduce_operators(r, op);
        if (error)
            return error;
        if (op == F_GROUP) {
            if (!*s)
                break;
            if (!r->op_count)
                return "unexpected closing parenthesis";
            --r->op_count;
            --r->depth;
            ++s;
        } else {
            error = push_operator(r, op);
            if (error)
                return error;
            operand = true;
        }
    }
    if (r->op_count || r->value_count != 1)
        return "unclosed parenthesis";
    if (post && !r->result)
        return "postcondition requires a comparison involving result";
    return NULL;
}

/* Visit parents before children. Rewrite A => B as !A || B, push negations
 * down via De Morgan, and thread a continuation through each child. Both
 * alternatives of OR reach the same continuation. AND visits both in order. */
static void normalize(formula_parser *r, bool negate) {
    formula_node *root = &r->tree[r->nodes - 1];
    root->next = -1;
    root->negated ^= negate;
    for (int i = r->nodes - 1; i >= 0; --i) {
        formula_node *n = &r->tree[i];
        if (n->op == F_ATOM) {
            if (n->negated)
                n->atom = hv_negate(n->atom);
        } else if (n->op == F_FALSE || n->op == F_TRUE) {
            if (n->negated)
                n->op = n->op == F_TRUE ? F_FALSE : F_TRUE;
        } else {
            formula_node *left = &r->tree[n->left], *right = &r->tree[n->right];
            left->negated ^= n->negated != (n->op == F_IMPLIES);
            right->negated ^= n->negated;
            bool both = (n->op == F_AND) != n->negated;
            n->op = both ? F_AND : F_OR;
            left->next = both ? n->right : n->next;
            right->next = n->next;
        }
    }
}

/* Enumerate one conjunction at a time. Backtracking restores its prefix,
 * which has not changed because atoms are appended. Even paths ending in
 * false consume work, so a product of discarded clauses is bounded too. */
static const char *expand_formula(formula_parser *r, hv_dnf *out) {
    hv_clause clause = {0};
    int pending = 0, id = r->nodes - 1;
    for (int steps = 0; steps < FORMULA_STEPS; ++steps) {
        if (id < 0 || r->tree[id].op == F_FALSE) {
            if (id < 0) {
                /* An empty conjunction makes the whole disjunction true. */
                if (!clause.count) {
                    memset(out, 0, sizeof(*out));
                    out->count = 1;
                    return NULL;
                }
                if (out->count == HV_CLAUSES)
                    return "formula clause budget exceeded";
                hv_clause *dest = &out->clauses[out->count++];
                dest->count = clause.count;
                memcpy(dest->atoms, clause.atoms, (size_t)clause.count * sizeof(hv_pred));
            }
            if (!pending)
                return NULL;
            id = r->values[--pending];
            clause.count = r->prefixes[pending];
            continue;
        }
        const formula_node *n = &r->tree[id];
        if (n->op == F_OR) {
            r->values[pending] = n->right;
            r->prefixes[pending++] = clause.count;
        }
        if (n->op == F_ATOM) {
            if (clause.count == HV_REQUIRES)
                return "formula atom budget exceeded";
            clause.atoms[clause.count++] = n->atom;
        }
        id = n->op == F_AND || n->op == F_OR ? n->left : n->next;
    }
    return "formula expansion budget exceeded";
}

static bool parse_sides(const hv_program *p, const char *pre, const char *post, hv_formula *f,
                        bool reverse, char *reason, size_t size) {
    const char *error = NULL;
    formula_parser *r = NULL;
    if (!f || !post || !formula_names(p))
        error = "expected a valid formula signature and postcondition";
    else if (!(r = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*r))))
        error = "formula allocation failed";
    if (f)
        memset(f, 0, sizeof(*f));
    const char *input[] = {pre ? pre : "true", post};
    for (int i = 0; !error && i < 2; ++i) {
        error = read_formula(p, input[i], i != 0, r);
        if (!error) {
            normalize(r, (i != 0) != reverse);
            error = expand_formula(r, i ? &f->bad : &f->pre);
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, r);
    if (error && f)
        memset(f, 0, sizeof(*f));
    if (reason && size)
        snprintf(reason, size, "%s", error ? error : "");
    return !error;
}

bool hv_parse_formula(const hv_program *p, const char *pre, const char *post, hv_formula *f,
                      char *reason, size_t size) {
    return parse_sides(p, pre, post, f, false, reason, size);
}

/* Compatibility needs NOT the new precondition and the positive new
 * postcondition. Normalize these polarities from the original expressions. */
bool hv_complement_formula(const hv_program *p, const char *pre, const char *post, hv_formula *f,
                           char *reason, size_t size) {
    return parse_sides(p, pre, post, f, true, reason, size);
}
