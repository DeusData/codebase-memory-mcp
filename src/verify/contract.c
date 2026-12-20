/* Contracts share the scalar IR across all languages. This is a closed grammar:
 * a conjunction of parameter comparisons and one result comparison. Never
 * evaluate a fragment with the project's own toolchain. */
#include "verify/loop.h"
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
