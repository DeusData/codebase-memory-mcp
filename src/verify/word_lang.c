/* Whole-function word profiles. The spelling selects the arithmetic mode.
 * Keep even apparently redundant conversions out of this grammar. In C a
 * suffix or wider literal can change the type of the whole expression. */
#include "word.h"

#include <stdio.h>
#include <string.h>

typedef struct {
    const char *pos, *end;
    int line;
} word_reader;

static bool digit(char c) {
    return c >= '0' && c <= '9';
}

static bool letter(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
}

static void spaces(word_reader *r) {
    while (r->pos < r->end) {
        char c = *r->pos;
        if (c == '\r' && r->end - r->pos >= 2 && r->pos[1] == '\n') {
            r->pos++;
            c = '\n';
        }
        if (c == '\n') {
            r->line++;
        } else if (c != ' ' && c != '\t') {
            break;
        }
        r->pos++;
    }
}

/* Match one complete keyword, identifier or punctuation token. */
static bool take(word_reader *r, const char *token) {
    size_t n = strlen(token);
    size_t left = (size_t)(r->end - r->pos);
    if (!n || n > left || memcmp(r->pos, token, n) != 0) {
        return false;
    }
    if (letter(*token) && n < left && (letter(r->pos[n]) || digit(r->pos[n]))) {
        return false;
    }
    r->pos += n;
    spaces(r);
    return true;
}

static bool identifier(word_reader *r, char name[HV_NAME]) {
    /* Conservative common subset. Leading underscores include reserved C
     * names, and result and old are contract vocabulary. */
    static const char *const reserved[] = {"Self",
                                           "abstract",
                                           "alignas",
                                           "alignof",
                                           "as",
                                           "asm",
                                           "async",
                                           "auto",
                                           "await",
                                           "become",
                                           "bool",
                                           "box",
                                           "break",
                                           "case",
                                           "char",
                                           "const",
                                           "constexpr",
                                           "continue",
                                           "crate",
                                           "default",
                                           "do",
                                           "double",
                                           "dyn",
                                           "else",
                                           "enum",
                                           "extern",
                                           "false",
                                           "final",
                                           "float",
                                           "fn",
                                           "for",
                                           "gen",
                                           "goto",
                                           "i8",
                                           "i16",
                                           "if",
                                           "impl",
                                           "in",
                                           "inline",
                                           "int",
                                           "let",
                                           "long",
                                           "loop",
                                           "macro",
                                           "main",
                                           "match",
                                           "mod",
                                           "move",
                                           "mut",
                                           "nullptr",
                                           "old",
                                           "override",
                                           "priv",
                                           "pub",
                                           "ref",
                                           "register",
                                           "restrict",
                                           "result",
                                           "return",
                                           "self",
                                           "short",
                                           "signed",
                                           "sizeof",
                                           "static",
                                           "static_assert",
                                           "struct",
                                           "super",
                                           "switch",
                                           "thread_local",
                                           "trait",
                                           "true",
                                           "try",
                                           "type",
                                           "typedef",
                                           "typeof",
                                           "typeof_unqual",
                                           "u8",
                                           "u16",
                                           "union",
                                           "unsafe",
                                           "unsigned",
                                           "unsized",
                                           "use",
                                           "virtual",
                                           "void",
                                           "volatile",
                                           "where",
                                           "while",
                                           "yield"};
    const char *start = r->pos;
    if (start == r->end || !letter(*start) || *start == '_') {
        return false;
    }
    while (r->pos < r->end && (letter(*r->pos) || digit(*r->pos))) {
        r->pos++;
    }
    size_t n = (size_t)(r->pos - start);
    if (n >= HV_NAME) {
        return false;
    }
    memcpy(name, start, n);
    name[n] = '\0';
    for (size_t i = 0; i < sizeof(reserved) / sizeof(*reserved); i++) {
        if (strcmp(name, reserved[i]) == 0) {
            return false;
        }
    }
    spaces(r);
    return true;
}

static bool word_type(word_reader *r, bool rust, hv_word *w) {
    if (rust) {
        w->is_signed = take(r, "i8");
        if (w->is_signed || take(r, "u8")) {
            w->width = 8;
            return true;
        }
        w->is_signed = take(r, "i16");
        w->width = 16;
        return w->is_signed || take(r, "u16");
    }
    w->is_signed = take(r, "signed");
    if (!w->is_signed && !take(r, "unsigned")) {
        return false;
    }
    if (take(r, "char")) {
        w->width = 8;
        return true;
    }
    w->width = 16;
    return take(r, "short");
}

/* A Rust parameter is a pattern. None resolves to a unit variant, and a
 * pattern binding may not shadow a prelude tuple variant. */
static bool rust_parameter(word_reader *r, char param[HV_NAME]) {
    return identifier(r, param) && strcmp(param, "None") != 0 && strcmp(param, "Some") != 0 &&
           strcmp(param, "Ok") != 0 && strcmp(param, "Err") != 0;
}

static bool signature(word_reader *r, const char *symbol, hv_word *w, char param[HV_NAME]) {
    bool rust = w->mode == HV_WORD_RUST;
    char name[HV_NAME];
    hv_word result = {0};
    take(r, rust ? "pub" : "static");
    if (!(rust ? take(r, "fn") : word_type(r, false, &result)) || !identifier(r, name) ||
        strcmp(name, symbol) != 0 || !take(r, "(")) {
        return false;
    }
    if (rust) {
        if (!rust_parameter(r, param) || !take(r, ":") || !word_type(r, true, w) || !take(r, ")") ||
            !take(r, "->") || !word_type(r, true, &result)) {
            return false;
        }
    } else if (!word_type(r, false, w) || !identifier(r, param) || !take(r, ")")) {
        return false;
    }
    return result.width == w->width && result.is_signed == w->is_signed &&
           strcmp(param, name) != 0 && take(r, "{");
}

static bool operation(word_reader *r, hv_word *w) {
    static const struct {
        const char *token;
        hv_word_op op;
        bool wrapping;
    } ops[] = {
        {"+", HV_ADD, false},
        {"-", HV_SUB, false},
        {"*", HV_MUL, false},
        {"/", HV_DIV, false},
        {"%", HV_REM, false},
        {"&", HV_AND, false},
        {"|", HV_OR, false},
        {"^", HV_XOR, false},
        {"<<", HV_SHL, false},
        {">>", HV_SHR, false},
        {"wrapping_add", HV_ADD, true},
        {"wrapping_sub", HV_SUB, true},
        {"wrapping_mul", HV_MUL, true},
    };
    /* C tokenizes x--1 as a decrement, never as x - -1. */
    if (r->end - r->pos >= 2 && r->pos[0] == '-' && r->pos[1] == '-') {
        return false;
    }
    bool wrapping = w->mode == HV_WORD_RUST && take(r, ".");
    for (size_t i = 0; i < sizeof(ops) / sizeof(*ops); i++) {
        if (wrapping == ops[i].wrapping && take(r, ops[i].token)) {
            w->op = ops[i].op;
            if (wrapping) {
                w->mode = HV_WORD_WRAP;
                return take(r, "(");
            }
            return true;
        }
    }
    return false;
}

static bool operand(word_reader *r, hv_word *w) {
    bool negative = take(r, "-");
    if (r->pos == r->end || !digit(*r->pos) ||
        (*r->pos == '0' && r->end - r->pos >= 2 && digit(r->pos[1]))) {
        return false;
    }
    /* Even in -2147483648, the C literal itself must fit signed int before
     * the unary minus. Reject larger magnitudes before any type inference. */
    int64_t n = 0;
    while (r->pos < r->end && digit(*r->pos)) {
        n = n * 10 + (*r->pos++ - '0');
        if (n > INT32_MAX) {
            return false;
        }
    }
    spaces(r);
    w->operand = negative ? -n : n;
    if (w->op == HV_SHL || w->op == HV_SHR) {
        return !negative && n < (w->mode == HV_WORD_C ? 32 : w->width);
    }
    if (w->mode == HV_WORD_C) {
        return true;
    }
    /* Rust infers the argument type from the parameter or method. */
    int64_t bound = INT64_C(1) << (w->width - (w->is_signed ? 1 : 0));
    return negative ? w->is_signed && n <= bound : n < bound;
}

static bool body(word_reader *r, const char *param, hv_word *w) {
    w->line = r->line;
    bool explicit_return = take(r, "return");
    if ((!explicit_return && w->mode == HV_WORD_C) || !take(r, param) || !operation(r, w) ||
        !operand(r, w)) {
        return false;
    }
    if (w->mode == HV_WORD_WRAP && !take(r, ")")) {
        return false;
    }
    if (explicit_return && !take(r, ";") && w->mode == HV_WORD_C) {
        return false;
    }
    return take(r, "}") && r->pos == r->end;
}

bool hv_lower_word(const char *language, const char *source, size_t length, const char *symbol,
                   hv_program *p, hv_word *word, char *reason, size_t size) {
    const char *error = "expected an isolated C or Rust word function";
    if (language && source && length && length <= 65536 && symbol && p && word &&
        (strcmp(language, "c") == 0 || strcmp(language, "rust") == 0)) {
        word_reader r = {source, source + length, 1};
        hv_word w = {.mode = strcmp(language, "c") == 0 ? HV_WORD_C : HV_WORD_RUST};
        char param[HV_NAME];
        spaces(&r);
        if (signature(&r, symbol, &w, param)) {
            if (body(&r, param, &w)) {
                *p = (hv_program){.params = 1};
                memcpy(p->names[0], param, strlen(param) + 1);
                *word = w;
                if (reason && size) {
                    reason[0] = '\0';
                }
                return true;
            }
            error = "expected one word operation on the parameter and a decimal literal";
        }
    }
    if (reason && size) {
        snprintf(reason, size, "%s", error);
    }
    return false;
}
