/*
 * Isolated scalar source profiles. Recognize the entire input, without error
 * recovery or searching for a matching substring. This deliberately accepts
 * less than the indexing grammars. Every accepted token must participate in
 * the model (e.g. no preprocessor directives, decorators or type aliases).
 *
 * The profile binds C int and Rust i32 to signed 32-bit integers. Python
 * arguments must be exact builtin ints and TypeScript arguments must be
 * integral finite numbers, both restricted to i32 (equal signed zeros).
 */
#include "vir.h"
#include "loop.h"
#include "ssa.h"

#include <stdio.h>
#include <string.h>

enum { SOURCE_LIMIT = 65536 };
typedef enum { C_LANG, PY_LANG, RS_LANG, TS_LANG, GO_LANG } profile;

typedef struct {
    profile lang;
    bool nullness;
    bool allow_const_fn;
    hv_scalar_types types;
    hv_program *program;
    hv_ssa *ir;
    const char *end;
    const char *token;
    size_t width;
    int line;
    int column;
    int last_line;
    const char *error;
} reader;

static bool digit(char c) {
    return c >= '0' && c <= '9';
}

static bool letter(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
}

static bool fail(reader *r, const char *message) {
    if (!r->error) {
        r->error = message;
    }
    return false;
}

static size_t token_width(const reader *r) {
    const char *s = r->token;
    if (s == r->end) {
        return 0;
    }
    size_t n = 1;
    if (letter(*s)) {
        while (s + n < r->end && (letter(s[n]) || digit(s[n]))) {
            n++;
        }
    } else if (digit(*s)) {
        /* Python 0or starts an octal literal. Keep adjacent suffixes
         * with the number so decimal() can reject the entire token. */
        while (s + n < r->end && (digit(s[n]) || (r->lang == PY_LANG && letter(s[n])))) {
            n++;
        }
    } else if (s + 1 < r->end) {
        if ((*s == '&' || *s == '|') && s[1] == *s) {
            n = 2;
        } else if (s[1] == '=' && strchr("<>=!+-", *s)) {
            n = 2;
            if (r->lang == TS_LANG && (*s == '=' || *s == '!') && s + 2 < r->end && s[2] == '=') {
                n++;
            }
        } else if ((*s == '-' && s[1] == '>') ||
                   ((r->lang == RS_LANG || r->lang == GO_LANG) && *s == '<' && s[1] == '-')) {
            n = 2;
        }
    }
    return n;
}

/* Leave the terminator for advance() so return-line checks and witness
 * lines survive. Python comments may follow code, but never skip a
 * leading encoding declaration. TypeScript accepts whole lines only. */
static bool line_comment(reader *r) {
    const char *s = r->token;
    if (r->lang == PY_LANG && r->width && *s == '#')
        ++s;
    else if (r->lang == TS_LANG && r->line != r->last_line && r->end - s >= 2 && s[0] == '/' &&
             s[1] == '/')
        s += 2;
    else
        return false;
    while (s < r->end && *s != '\n' && *s != '\r') {
        if (*s != '\t' && ((unsigned char)*s < ' ' || (unsigned char)*s > '~'))
            return false;
        ++s;
    }
    if (s < r->end && *s == '\r' && (s + 1 == r->end || s[1] != '\n'))
        return false;
    r->column += (int)(s - r->token);
    r->token = s;
    return true;
}

static void advance(reader *r) {
    r->last_line = r->line;
    r->token += r->width;
    r->column += (int)r->width;
    while (r->token < r->end) {
        char c = r->token[0];
        if (c == ' ' || (c == '\t' && r->lang != PY_LANG)) {
            r->column++;
        } else if (c == '\n' || (c == '\r' && r->token + 1 < r->end && r->token[1] == '\n')) {
            if (c == '\r') {
                r->token++;
            }
            r->line++;
            r->column = 0;
        } else if ((c == '/' || c == '#') && line_comment(r)) {
            continue;
        } else {
            break;
        }
        r->token++;
    }
    r->width = token_width(r);
}

static bool at(const reader *r, const char *text) {
    return r->width && r->width == strlen(text) && memcmp(r->token, text, r->width) == 0;
}

static bool take(reader *r, const char *text) {
    if (!at(r, text)) {
        return false;
    }
    advance(r);
    return true;
}

/* At most one plain triple-quoted statement, first in a Python function.
 * No prefixes, escape processing or concatenation. Keep the original bytes
 * for binding and require the next statement at exactly the same indent. */
static bool python_docstring(reader *r, int header) {
    if (!at(r, "'") && !at(r, "\""))
        return true;
    const char *start = r->token;
    if (r->line <= header || !r->column || r->end - start < 6 || start[1] != start[0] ||
        start[2] != start[0])
        return false;
    int indent = r->column;
    for (const char *s = start + 3; r->end - s >= 3; ++s) {
        if (memcmp(s, start, 3) == 0) {
            r->token = s;
            r->width = 3;
            advance(r);
            return r->width && r->line > r->last_line && r->column == indent;
        }
        if (*s == '\r' && s[1] == '\n')
            continue;
        if (*s == '\n')
            ++r->line;
        else if (*s == '\\' || (*s != '\t' && ((unsigned char)*s < ' ' || (unsigned char)*s > '~')))
            return false;
    }
    return false;
}

/* The common identifier subset excludes the contract language's names too.
 * Restrict C names to the first 63 significant characters without truncation. */
static bool identifier(const reader *r) {
    static const char *const reserved[] = {
        "False",     "Infinity",  "NaN",        "None",      "Self",    "True",      "_",
        "__debug__", "abstract",  "alignas",    "alignof",   "and",     "arguments", "as",
        "assert",    "async",     "auto",       "await",     "become",  "bool",      "box",
        "break",     "case",      "catch",      "char",      "class",   "const",     "continue",
        "crate",     "debugger",  "def",        "default",   "del",     "do",        "double",
        "dyn",       "elif",      "else",       "enum",      "eval",    "except",    "export",
        "extends",   "extern",    "false",      "final",     "finally", "float",     "fn",
        "for",       "from",      "function",   "gen",       "global",  "goto",      "i32",
        "if",        "impl",      "implements", "import",    "in",      "inline",    "instanceof",
        "int",       "interface", "is",         "lambda",    "let",     "long",      "loop",
        "macro",     "match",     "mod",        "move",      "mut",     "new",       "nonlocal",
        "not",       "null",      "number",     "old",       "or",      "override",  "package",
        "pass",      "priv",      "private",    "protected", "pub",     "public",    "raise",
        "ref",       "register",  "restrict",   "result",    "return",  "self",      "short",
        "signed",    "sizeof",    "static",     "struct",    "super",   "switch",    "this",
        "throw",     "trait",     "true",       "try",       "type",    "typedef",   "typeof",
        "undefined", "union",     "unsafe",     "unsigned",  "unsized", "use",       "var",
        "virtual",   "void",      "volatile",   "where",     "while",   "with",      "yield"};
    if (!r->width || r->width >= HV_NAME || !letter(r->token[0]) ||
        (r->lang == C_LANG && r->token[0] == '_')) {
        return false;
    }
    if (r->lang == GO_LANG &&
        (at(r, "chan") || at(r, "defer") || at(r, "fallthrough") || at(r, "func") || at(r, "go") ||
         at(r, "map") || at(r, "range") || at(r, "select") || at(r, "int32") || at(r, "init")))
        return false;
    if (r->lang == RS_LANG && (at(r, "Some") || at(r, "Ok") || at(r, "Err")))
        return false;
    for (size_t i = 0; i < sizeof(reserved) / sizeof(*reserved); i++) {
        if (at(r, reserved[i])) {
            return false;
        }
    }
    return true;
}

static bool parameter(reader *r) {
    hv_program *p = r->program;
    if (p->params >= HV_PARAMS || (r->lang == C_LANG && !take(r, "int")) ||
        (r->nullness && !p->params && !take(r, "*")) || !identifier(r)) {
        return fail(r, "expected a supported scalar parameter");
    }
    for (int i = 0; i < p->params; i++) {
        if (at(r, p->names[i])) {
            return fail(r, "duplicate parameter");
        }
    }
    memcpy(p->names[p->params++], r->token, r->width);
    advance(r);
    switch (r->lang) {
    case GO_LANG:
        /* A comma extends an identifier list. The final name in every
         * group must consume the same selected type before closing. */
        if (at(r, ",")) {
            reader next = *r;
            advance(&next);
            return identifier(&next);
        }
        return take(r, r->types.go_int ? "int" : "int32");
    case C_LANG:
        return true;
    case PY_LANG:
        return !take(r, ":") || take(r, "int");
    case TS_LANG:
        return take(r, ":") && take(r, "number");
    case RS_LANG:
        return take(r, ":") && take(r, "i32");
    }
    return false;
}

static bool declaration(reader *r) {
    switch (r->lang) {
    case GO_LANG:
        return take(r, "func");
    case C_LANG:
        if (take(r, "static"))
            take(r, "inline");
        return r->types.boolean ? take(r, "bool") || take(r, "_Bool") : take(r, "int");
    case PY_LANG:
        return r->column == 0 && take(r, "def");
    case TS_LANG:
        take(r, "export");
        return take(r, "function");
    case RS_LANG:
        if (take(r, "pub") && take(r, "(") && (!take(r, "crate") || !take(r, ")")))
            return false;
        /* Calls in a const body need separate const-evaluation support.
         * Only the standalone, call-free reader opts into this spelling. */
        if (r->allow_const_fn)
            take(r, "const");
        return take(r, "fn");
    }
    return false;
}

static bool signature(reader *r, const char *symbol, int *mutable_param) {
    if (!declaration(r) || !identifier(r) || !take(r, symbol) || !take(r, "(")) {
        return fail(r, "expected one standalone function with the requested name");
    }
    if (!at(r, ")") && !(r->lang == C_LANG && take(r, "void"))) {
        do {
            if (mutable_param && r->lang == RS_LANG && take(r, "mut")) {
                if (*mutable_param >= 0)
                    return fail(r, "only the counter may be mutable");
                *mutable_param = r->program->params;
            }
            if (!parameter(r)) {
                return fail(r, "unsupported parameter type");
            }
        } while (take(r, ",") && (r->lang == C_LANG || !at(r, ")")));
    }
    if (!take(r, ")")) {
        return fail(r, "expected end of parameter list");
    }
    switch (r->lang) {
    case GO_LANG:
        return take(r, r->types.boolean ? "bool" : r->types.go_int ? "int" : "int32");
    case C_LANG:
        return true;
    case PY_LANG:
        return !take(r, "->") || take(r, r->types.boolean ? "bool" : "int");
    case TS_LANG:
        return !take(r, ":") || take(r, r->types.boolean ? "boolean" : "number");
    case RS_LANG:
        return take(r, "->") && take(r, r->types.boolean ? "bool" : "i32");
    }
    return false;
}

static bool decimal(reader *r, bool negative, int32_t *out) {
    if (!r->width || !digit(r->token[0]) || r->width > 10 || (r->width > 1 && r->token[0] == '0')) {
        return fail(r, "expected parameter or decimal i32 constant");
    }
    int64_t value = 0;
    for (size_t i = 0; i < r->width; i++) {
        if (!digit(r->token[i]))
            return fail(r, "expected a decimal integer without a suffix");
        value = value * 10 + (r->token[i] - '0');
    }
    if (negative) {
        value = -value;
    }
    if (value < INT32_MIN || value > INT32_MAX) {
        return fail(r, "constant outside i32 domain");
    }
    *out = (int32_t)value;
    advance(r);
    return true;
}

/* Read all three bytes together. Token whitespace rules must not turn
 * multi-character constants, escapes or a space into an ordinary letter. */
static bool ascii_constant(reader *r, int32_t *value) {
    if (!r->ir || r->types.boolean || r->lang != C_LANG || !at(r, "'") || r->end - r->token < 3 ||
        r->token[2] != '\'')
        return false;
    char c = r->token[1];
    if (!digit(c) && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z'))
        return false;
    *value = c;
    r->width = 3;
    advance(r);
    return true;
}

static bool term(reader *r, hv_term *out) {
    int slots = r->ir ? r->ir->slots : r->program->params;
    for (int i = 0; i < slots; i++) {
        if (take(r, r->ir ? r->ir->names[i] : r->program->names[i])) {
            *out = (hv_term){.var = i};
            return true;
        }
    }
    out->var = HV_CONST;
    return ascii_constant(r, &out->value) || decimal(r, take(r, "-"), &out->value);
}

/* Only returns may add an offset. Consume one operator and one unsigned
 * decimal token, so a decrement or a second sign cannot become subtraction.
 * Check the magnitude before negating it. The kernel checks the sum. */
static bool return_offset(reader *r, hv_term *out) {
    if (r->lang == GO_LANG)
        return true;
    bool subtract = at(r, "-");
    if (out->var == HV_CONST || (!subtract && !at(r, "+")))
        return true;
    advance(r);
    int32_t magnitude;
    if (r->ir && r->lang == C_LANG && take(r, "(")) {
        int32_t left, right;
        if (!ascii_constant(r, &left) || !take(r, "-") || !ascii_constant(r, &right) ||
            !take(r, ")"))
            return false;
        magnitude = left - right;
    } else if (!decimal(r, false, &magnitude))
        return false;
    out->value = subtract ? -magnitude : magnitude;
    return true;
}

static bool return_term(reader *r, hv_term *out) {
    return term(r, out) && !(r->nullness && out->var == 0) && return_offset(r, out);
}

static bool comparison_op(reader *r, hv_op *op) {
    static const struct {
        const char *text;
        hv_op op;
    } ops[] = {{"==", HV_EQ}, {"!=", HV_NE}, {"<", HV_LT},   {"<=", HV_LE},
               {">", HV_GT},  {">=", HV_GE}, {"===", HV_EQ}, {"!==", HV_NE}};
    for (size_t i = 0; i < sizeof(ops) / sizeof(*ops); i++) {
        if (take(r, ops[i].text)) {
            *op = ops[i].op;
            return true;
        }
    }
    return false;
}

static bool comparison(reader *r, hv_pred *pred, bool statement) {
    bool paren = take(r, "(");
    if (statement && !paren && (r->lang == C_LANG || r->lang == TS_LANG))
        return false;
    bool negate = r->nullness && take(r, "!");
    if (!term(r, &pred->left))
        return false;
    if (r->nullness && pred->left.var == 0 && at(r, paren ? ")" : "?")) {
        pred->right = (hv_term){HV_CONST, 0};
        pred->op = negate ? HV_EQ : HV_NE;
        return !paren || take(r, ")");
    }
    if (negate)
        return false;
    if (!comparison_op(r, &pred->op))
        return fail(r, "expected scalar comparison");
    return term(r, &pred->right) && (!paren || take(r, ")"));
}

/* A suite consumes a terminating sequence. The tail flag distinguishes a Rust
 * block used as an expression from a block containing an explicit return. */
static bool sequence(reader *r, int depth, bool needs_else, bool *tail);

/* Conditional expressions share the branch representation and proof rules.
 * Speculatively parse just the comparison before committing to a branch.
 * Its lookahead uses a private cursor and never writes to the program. */
static bool returned_expression(reader *r, hv_block *b, int depth) {
    if (depth > HV_NESTING)
        return fail(r, "conditional nesting limit");
    if (r->lang == C_LANG || r->lang == TS_LANG) {
        reader look = *r;
        hv_pred test = {0};
        if (comparison(&look, &test, false) && take(&look, "?")) {
            *r = look;
            b->test = test;
            hv_program *p = r->program;
            if (p->count >= HV_BLOCKS)
                return fail(r, "conditional block limit");
            b->yes = p->count++;
            p->blocks[b->yes].line = r->line;
            if (!returned_expression(r, &p->blocks[b->yes], depth + 1) || !take(r, ":"))
                return fail(r, "expected conditional alternative");
            if (p->count >= HV_BLOCKS)
                return fail(r, "conditional block limit");
            b->no = p->count++;
            p->blocks[b->no].line = r->line;
            return returned_expression(r, &p->blocks[b->no], depth + 1);
        }
    }
    hv_term value = {0};
    if (take(r, "(")) {
        /* Preserve the existing depth cost of a parenthesized term, including
         * a Python true arm. Only a grouped expression adds nesting. */
        reader look = *r;
        if (!return_term(&look, &value) || !take(&look, ")"))
            return returned_expression(r, b, depth + 1) && take(r, ")");
        *r = look;
    } else if (!return_term(r, &value))
        return false;
    if (r->lang == PY_LANG && r->line == b->line && take(r, "if")) {
        /* Python spells the true value first, but evaluates it only on
         * the true edge. Nesting associates to the right in the else arm. */
        if (!comparison(r, &b->test, false) || !take(r, "else"))
            return fail(r, "expected conditional comparison and else");
        hv_program *p = r->program;
        if (p->count > HV_BLOCKS - 2)
            return fail(r, "conditional block limit");
        b->yes = p->count++;
        p->blocks[b->yes] = (hv_block){.is_return = true, .result = value, .line = b->line};
        b->no = p->count++;
        p->blocks[b->no].line = r->line;
        return returned_expression(r, &p->blocks[b->no], depth + 1);
    }
    b->is_return = true;
    b->result = value;
    return true;
}

static bool boolean_return(reader *r, hv_block *b, int depth);

static bool return_value(reader *r, hv_block *b, bool *tail, int depth) {
    *tail = !take(r, "return");
    if (*tail && r->lang != RS_LANG) {
        return fail(r, "expected return or if");
    }
    /* A Boolean expression rewrites the line of its first block. Compare
     * against the line of the return keyword itself. */
    int line = b->line;
    if ((r->lang == TS_LANG || r->lang == PY_LANG) && r->line != line) {
        return fail(r, "line break after return");
    }
    if (!(r->types.boolean ? boolean_return(r, b, depth) : returned_expression(r, b, depth))) {
        return false;
    }
    if (r->lang == PY_LANG) {
        return r->last_line == line && (!r->width || r->line > line);
    }
    if (r->lang == GO_LANG)
        return take(r, ";") || at(r, "}");
    if (*tail) {
        return at(r, "}");
    }
    if (r->lang == TS_LANG && r->last_line < r->line &&
        (at(r, "return") || at(r, "if") || at(r, "else"))) {
        /* These tokens cannot continue the expression, so ASI terminates it. */
        return true;
    }
    return take(r, ";") || ((r->lang == RS_LANG || r->lang == TS_LANG) && at(r, "}"));
}

static bool suite(reader *r, int line, int column, int depth, bool *tail) {
    if (r->lang == PY_LANG) {
        if (!take(r, ":") || r->last_line != line || !r->width) {
            return fail(r, "expected a single-line header followed by a suite");
        }
        if (r->line != line) {
            if (r->column <= column || (!depth && !python_docstring(r, line)) || at(r, "elif")) {
                return fail(r, "expected an indented suite");
            }
            return sequence(r, depth, false, tail);
        }
    } else if (take(r, "{")) {
        return sequence(r, depth, false, tail) && take(r, "}");
    } else if (r->lang == RS_LANG || r->lang == GO_LANG || depth == 0) {
        return fail(r, "expected braced body");
    }
    /* A single unbraced statement must return. This avoids ambiguity about
     * dangling else clauses and Python's inline simple-statement rule. */
    return at(r, "return") && sequence(r, depth, false, tail);
}

static bool alternative(reader *r, int column, int depth, bool needs_else, bool *tail) {
    if (r->lang == PY_LANG) {
        if (r->column != column) {
            return fail(r, "expected a matching else or a following return");
        }
        if (at(r, "elif")) {
            return sequence(r, depth, false, tail);
        }
    }
    int line = r->line;
    if (!take(r, "else")) {
        if (r->lang == GO_LANG && r->last_line == r->line && !take(r, ";"))
            return fail(r, "expected a separator after Go block");
        if (*tail || needs_else) {
            return fail(r, "Rust value-producing if requires an else");
        }
        return sequence(r, depth, false, tail);
    }
    /* Once one arm produces a Rust expression, each else-if in the chain
     * needs its own alternative. An expression after the chain cannot fill it. */
    bool other_tail = false;
    bool ok = r->lang != PY_LANG && at(r, "if")
                  ? sequence(r, depth, needs_else || *tail, &other_tail)
                  : suite(r, line, column, depth, &other_tail);
    *tail = *tail || other_tail;
    return ok;
}

static bool predicate_blocks(reader *r, int depth, bool statement);
static void predicate_exits(hv_program *p, int begin, int end, int yes, int no);

static bool sequence(reader *r, int depth, bool needs_else, bool *tail) {
    hv_program *p = r->program;
    if (depth > HV_NESTING || p->count >= HV_BLOCKS) {
        return fail(r, "scalar control-flow budget exhausted");
    }
    hv_block *b = &p->blocks[p->count++];
    b->line = r->line;
    int column = r->column;
    if (!take(r, "if") && !(r->lang == PY_LANG && take(r, "elif"))) {
        return return_value(r, b, tail, depth);
    }
    int first = p->count - 1;
    if (r->types.boolean) {
        if (!predicate_blocks(r, depth, true))
            return fail(r, "expected a predicate condition");
    } else if (!comparison(r, &b->test, true)) {
        return fail(r, "expected a single scalar comparison");
    }
    int yes = p->count;
    int nested = depth + (yes - first);
    if (!suite(r, b->line, column, nested, tail))
        return fail(r, "unsupported true branch");
    if (r->types.boolean)
        predicate_exits(p, first, yes, yes, p->count);
    else {
        b->yes = yes;
        b->no = p->count;
    }
    return alternative(r, column, nested, needs_else, tail);
}

static bool select_profile(reader *r, const char *language) {
    if (!strcmp(language, "c")) {
        r->lang = C_LANG;
    } else if (!strcmp(language, "python")) {
        r->lang = PY_LANG;
    } else if (!strcmp(language, "rust")) {
        r->lang = RS_LANG;
    } else if (!strcmp(language, "typescript")) {
        r->lang = TS_LANG;
    } else {
        return fail(r, "unsupported language");
    }
    return true;
}

/* Check the wiring before exposing the local to the continuation. There
 * must be exactly one direct call with every entry value used exactly once.
 * The composition checker separately binds the provider's signature and
 * proves the preconditions of the continuation. */
static bool bind_result(reader *r, const char *callee, const char *bind, int *actuals) {
    hv_program *p = r->program;
    if (p->params >= HV_PARAMS || !strcmp(callee, bind))
        return false;
    for (int i = 0; i < p->params; i++) {
        if (!strcmp(p->names[i], bind) || !strcmp(p->names[i], callee))
            return false;
    }
    if ((r->lang == C_LANG && !take(r, "int")) || (r->lang == RS_LANG && !take(r, "let")) ||
        (r->lang == TS_LANG && !take(r, "const")) || !identifier(r) || !take(r, bind) ||
        !take(r, "=") || !take(r, callee) || !take(r, "("))
        return false;
    bool used[HV_PARAMS] = {false};
    for (int i = 0; i < p->params; i++) {
        if (i && !take(r, ","))
            return false;
        int j = 0;
        while (j < p->params && !at(r, p->names[j]))
            ++j;
        if (j == p->params || used[j] || (!actuals && i != j))
            return false;
        used[j] = true;
        if (actuals)
            actuals[i] = j;
        advance(r);
    }
    if (!take(r, ")"))
        return false;
    memcpy(p->names[p->params++], bind, strlen(bind) + 1);
    return true;
}

bool hv_lower_call(const char *language, const char *source, const char *symbol, const char *callee,
                   const char *bind, hv_program *p, int *actuals) {
    if (!language || !source || !symbol || !callee || !bind || !p ||
        strlen(source) > SOURCE_LIMIT || strlen(bind) >= HV_NAME || !strcmp(symbol, callee))
        return false;
    *p = (hv_program){0};
    reader r = {.token = source, .end = source + strlen(source), .line = 1, .program = p};
    if (!select_profile(&r, language))
        return false;
    advance(&r);
    int line = r.line;
    bool py = r.lang == PY_LANG;
    if (!signature(&r, symbol, NULL) || !take(&r, py ? ":" : "{"))
        return false;
    if (py && (r.last_line != line || r.line <= line || !r.column || !python_docstring(&r, line)))
        return false;
    int indent = r.column, first = r.line;
    if (!bind_result(&r, callee, bind, actuals))
        return false;
    if (py ? r.last_line != first || r.line <= first || r.column != indent : !take(&r, ";"))
        return false;
    if (py && at(&r, "elif"))
        return false;
    bool tail = false;
    return sequence(&r, 0, false, &tail) && (py || take(&r, "}")) && !r.width;
}

/* Two pure binary selections at most. The inner operation executes first.
 * The outer call can have the inner call on either side because the only
 * other argument is a side-effect-free scalar and signed zeros coincide. */
static bool selection_start(const reader *r) {
    return r->lang == TS_LANG ? at(r, "Math") : at(r, "min") || at(r, "max");
}

static bool selection_open(reader *r, hv_op *op) {
    if (r->lang == TS_LANG && (!take(r, "Math") || !take(r, ".")))
        return false;
    if (take(r, "min"))
        *op = HV_LE;
    else if (take(r, "max"))
        *op = HV_GE;
    else
        return false;
    return take(r, "(");
}

static bool selection_pair(reader *r, hv_pred *test) {
    return selection_open(r, &test->op) && term(r, &test->left) && take(r, ",") &&
           term(r, &test->right) && take(r, ")");
}

static bool read_selection(reader *r, hv_pred *first, hv_pred *outer, bool *nested) {
    if (r->lang == RS_LANG) {
        /* Only a named i32 receiver. In particular -1.clamp(a,b) applies
         * negation to the result of the method, not to its receiver. */
        first->op = HV_GE;
        outer->op = HV_LE;
        *nested = true;
        return term(r, &first->left) && first->left.var >= 0 && take(r, ".") && take(r, "clamp") &&
               take(r, "(") && term(r, &first->right) && take(r, ",") && term(r, &outer->right) &&
               take(r, ")");
    }
    if (!selection_open(r, &outer->op))
        return false;
    *nested = true;
    if (selection_start(r)) {
        if (!selection_pair(r, first) || !take(r, ",") || !term(r, &outer->right))
            return false;
    } else {
        if (!term(r, &outer->right))
            return false;
        bool plain = at(r, ",");
        if (!return_offset(r, &outer->right) || !take(r, ","))
            return false;
        if (selection_start(r)) {
            if (!plain || !selection_pair(r, first))
                return false;
        } else {
            first->op = outer->op;
            first->left = outer->right;
            *nested = false;
            if (!return_term(r, &first->right))
                return false;
        }
    }
    return take(r, ")");
}

static bool shadows_selection(profile lang, const char *name) {
    if (lang == PY_LANG)
        return !strcmp(name, "min") || !strcmp(name, "max");
    return lang == TS_LANG && !strcmp(name, "Math");
}

/* The proof language permits offsets only on returns. For a single
 * Python or TypeScript selection compare x + d with k by comparing x
 * with k - d. These sums are exact for both languages even when the
 * discarded value falls outside i32. Keep the actual return terms so
 * the kernel still checks the full range of every selected result. */
static bool selection_threshold(hv_pred *test) {
    hv_term *input = &test->left, *limit = &test->right;
    if (input->var == HV_CONST) {
        input = &test->right;
        limit = &test->left;
    }
    if (limit->var != HV_CONST)
        return !input->value && !limit->value;
    if (input->var == HV_CONST || !input->value)
        return true;
    int64_t threshold = (int64_t)limit->value - input->value;
    if (threshold < INT32_MIN || threshold > INT32_MAX)
        return false;
    limit->value = (int32_t)threshold;
    input->value = 0;
    return true;
}

static void selection_leaves(hv_program *p, int index, hv_pred test, int line) {
    int yes = p->count++;
    int no = p->count++;
    p->blocks[index] = (hv_block){.line = line, .test = test, .yes = yes, .no = no};
    p->blocks[yes] = (hv_block){.line = line, .is_return = true, .result = test.left};
    p->blocks[no] = (hv_block){.line = line, .is_return = true, .result = test.right};
}

/* This separate entry point is used only for the explicit stdlib assumption.
 * The ordinary scalar, composition and document readers cannot enable it. */
bool hv_lower_stdlib(const char *language, const char *source, const char *symbol, hv_program *p,
                     hv_pred *bounds) {
    _Static_assert(HV_BLOCKS >= 7, "two nested binary selections");
    if (!language || !source || !symbol || !p || !bounds || strlen(source) > SOURCE_LIMIT)
        return false;
    *p = (hv_program){0};
    reader r = {.program = p, .token = source, .end = source + strlen(source), .line = 1};
    if (!select_profile(&r, language) || r.lang == C_LANG || shadows_selection(r.lang, symbol))
        return false;
    advance(&r);
    int header = r.line;
    if (!signature(&r, symbol, NULL))
        return false;
    for (int i = 0; i < p->params; ++i)
        if (shadows_selection(r.lang, p->names[i]))
            return false;
    if (r.lang == PY_LANG) {
        if (r.line != header || !take(&r, ":") || (r.line != header && !r.column) ||
            !python_docstring(&r, header))
            return false;
    } else if (!take(&r, "{"))
        return false;
    int line = r.line;
    bool tail = !take(&r, "return");
    hv_pred first = {0}, outer = {0};
    bool nested = false;
    if ((tail && r.lang != RS_LANG) || r.line != line ||
        !read_selection(&r, &first, &outer, &nested) || r.last_line != line)
        return false;
    if (r.lang != PY_LANG) {
        if (!tail)
            take(&r, ";");
        if (!take(&r, "}"))
            return false;
    }
    if (r.width)
        return false;

    p->count = 1;
    selection_leaves(p, 0, first, line);
    if (!nested && !selection_threshold(&p->blocks[0].test))
        return false;
    if (nested) {
        outer.left = first.left;
        selection_leaves(p, 1, outer, line);
        outer.left = first.right;
        selection_leaves(p, 2, outer, line);
    }
    *bounds = (hv_pred){.left = first.right, .right = outer.right, .op = HV_LE};
    return true;
}

static bool read_function(reader *r, const char *symbol) {
    advance(r);
    int line = r->line;
    bool tail = false;
    if (!signature(r, symbol, NULL)) {
        return fail(r, "unsupported scalar signature");
    }
    if (r->types.boolean) {
        r->ir->slots = r->program->params;
        for (int i = 0; i < r->ir->slots; ++i)
            memcpy(r->ir->names[i], r->program->names[i], HV_NAME);
    }
    if (!suite(r, line, 0, 0, &tail)) {
        return fail(r, "unsupported function body");
    }
    if (r->width)
        return fail(r, "unexpected trailing input");
    return true;
}

/* Only slot zero is a pointer. Its representation is observable solely
 * through equality to zero. Every nonzero code denotes the same non-null
 * class. Neither addresses nor pointed-to values enter scalar reasoning. */
bool hv_nullness_predicate(hv_pred pred) {
    if (pred.left.var != 0 && pred.right.var != 0)
        return true;
    hv_term other = pred.left.var == 0 ? pred.right : pred.left;
    return (pred.op == HV_EQ || pred.op == HV_NE) && other.var == HV_CONST && !other.value;
}

bool hv_lower_nullness(const char *source, const char *symbol, hv_program *p) {
    if (!source || !symbol || !p || strlen(source) > SOURCE_LIMIT)
        return false;
    *p = (hv_program){0};
    reader r = {.lang = C_LANG,
                .nullness = true,
                .program = p,
                .token = source,
                .end = source + strlen(source),
                .line = 1};
    if (!read_function(&r, symbol) || !p->params)
        return false;
    for (int i = 0; i < p->count; ++i) {
        const hv_block *b = &p->blocks[i];
        if (b->is_return ? b->result.var == 0 : !hv_nullness_predicate(b->test))
            return false;
    }
    return true;
}

/* A loop has its own model. No scalar blocks are emitted, so an ordinary
 * check cannot accidentally reason about just one pass through the body. */
static bool loop_header(reader *r, const char *symbol, hv_loop *loop, int *indent) {
    advance(r);
    int line = r->line;
    int mutable_param = -1;
    if (!signature(r, symbol, &mutable_param) || r->program->params < 1 ||
        r->program->params >= HV_PARAMS)
        return fail(r, "expected one to seven scalar parameters");
    if (r->lang == PY_LANG) {
        if (!take(r, ":") || r->last_line != line || r->line == line || !r->column ||
            !python_docstring(r, line))
            return fail(r, "expected indented loop");
    } else if (!take(r, "{")) {
        return fail(r, "expected braced function");
    }
    loop->guard_line = r->line;
    *indent = r->column;
    hv_pred *g = &loop->guard;
    if (!take(r, "while") || !comparison(r, g, true) || g->left.var == HV_CONST ||
        g->left.var == g->right.var || g->op == HV_EQ)
        return fail(r, "expected while comparing the counter to a distinct bound");
    if (r->lang == RS_LANG && mutable_param != g->left.var)
        return fail(r, "expected mut on the Rust counter");
    return true;
}

/* The compound operators are single tokens. A spaced '+ =' must never
 * become an increment, and neither operand can rebind the counter. */
static bool loop_update(reader *r, const char *counter, hv_loop *loop) {
    loop->update_line = r->line;
    if (!take(r, counter))
        return false;
    bool expanded = take(r, "=");
    if (expanded && !take(r, counter))
        return false;
    bool subtract = take(r, expanded ? "-" : "-=");
    if (!subtract && !take(r, expanded ? "+" : "+="))
        return false;
    int32_t magnitude;
    if (!decimal(r, false, &magnitude) || !magnitude)
        return false;
    loop->delta = subtract ? -magnitude : magnitude;
    return true;
}

static bool loop_body(reader *r, const char *counter, hv_loop *loop, int indent) {
    if (r->lang == PY_LANG) {
        if (!take(r, ":") || r->last_line != loop->guard_line ||
            (r->line != loop->guard_line && r->column <= indent))
            return false;
        return loop_update(r, counter, loop) && r->last_line == loop->update_line &&
               r->line > loop->update_line && r->column == indent;
    }
    if (!take(r, "{") || !loop_update(r, counter, loop))
        return false;
    if (!take(r, ";") && r->lang == C_LANG)
        return false;
    return take(r, "}");
}

static bool loop_return(reader *r, const char *counter, hv_loop *loop) {
    loop->return_line = r->line;
    bool tail = !take(r, "return");
    if ((tail && r->lang != RS_LANG) || (r->lang == TS_LANG && r->line != loop->return_line))
        return false;
    bool paren = take(r, "(");
    if (!take(r, counter) || (paren && !take(r, ")")))
        return false;
    if (r->lang == PY_LANG)
        return r->last_line == loop->return_line && !r->width;
    if (!tail && !take(r, ";") && r->lang == C_LANG)
        return false;
    return take(r, "}") && !r->width;
}

static bool read_loop(reader *r, const char *symbol, hv_loop *loop) {
    int indent = 0;
    if (!loop_header(r, symbol, loop, &indent))
        return false;
    const char *counter = r->program->names[loop->guard.left.var];
    if (!loop_body(r, counter, loop, indent))
        return fail(r, "expected one positive decimal increment or decrement of the counter");
    if (loop->guard.op == HV_NE && loop->delta != 1 && loop->delta != -1)
        return fail(r, "a disequality guard requires a unit counter step");
    if (!loop_return(r, counter, loop))
        return fail(r, "expected final return of the counter");
    return true;
}

/* Only isolated Go scalar functions use this profile. A newline may
 * separate statements after a block or close a return before a brace.
 * Decline other split lines rather than silently deleting a semicolon. */
static bool go_scalar(reader *r, const char *symbol) {
    r->lang = GO_LANG;
    reader look = *r;
    advance(&look);
    while (look.width) {
        bool open = at(&look, "{") || at(&look, ";") || at(&look, "(") || at(&look, ",");
        bool close = at(&look, "}");
        int line = look.line;
        int column = look.column + (int)look.width;
        advance(&look);
        if (!look.width || look.line == line || open)
            continue;
        if (close ? at(&look, "else") : !at(&look, "}")) {
            r->line = line;
            r->column = column;
            return fail(r, "unsupported Go line break");
        }
    }
    return read_function(r, symbol);
}

/* Isolated fallback only. Numeric consumers such as composition, schema 1
 * and induction cannot silently treat a Boolean as an integer, or take an
 * unrestricted Go int as a signed 32-bit value. */
bool hv_lower_typed(const char *language, const char *source, const char *symbol, hv_program *p,
                    hv_ssa *scratch, hv_scalar_types *types, char *reason, size_t size) {
    if (!language || !source || !symbol || !p || !scratch || !types ||
        strlen(source) > SOURCE_LIMIT)
        return false;
    const hv_scalar_types candidates[] = {
        {.boolean = true}, {.go_int = true}, {.go_int = true, .boolean = true}};
    bool go = !strcmp(language, "go");
    const char *end = source + strlen(source);
    for (size_t i = 0; i < (go ? 3U : 1U); ++i) {
        *p = (hv_program){0};
        reader r = {.program = p,
                    .token = source,
                    .end = end,
                    .line = 1,
                    .types = candidates[i],
                    .allow_const_fn = true,
                    .ir = candidates[i].boolean ? scratch : NULL};
        if (go ? go_scalar(&r, symbol)
               : select_profile(&r, language) && read_function(&r, symbol)) {
            *types = r.types;
            return true;
        }
        if (r.error && strstr(r.error, "budget")) {
            if (reason && size)
                snprintf(reason, size, "line %d, column %d: %s", r.line, r.column + 1, r.error);
            break;
        }
    }
    *p = (hv_program){0};
    return false;
}

static bool lower_source(const char *language, const char *source, size_t length,
                         const char *symbol, hv_program *program, hv_loop *loop, char *reason,
                         size_t reason_size) {
    if (reason && reason_size) {
        reason[0] = 0;
    }
    if (!language || !source || !symbol || !program || length == 0 || length > SOURCE_LIMIT ||
        memchr(source, 0, length)) {
        if (reason && reason_size) {
            snprintf(reason, reason_size, "invalid or oversized scalar input");
        }
        return false;
    }
    *program = (hv_program){0};
    reader r = {.program = program, .token = source, .end = source + length, .line = 1};
    r.allow_const_fn = loop == NULL;
    if (!loop && !strcmp(language, "go")) {
        if (go_scalar(&r, symbol))
            return true;
    } else if (select_profile(&r, language) &&
               (loop ? read_loop(&r, symbol, loop) : read_function(&r, symbol))) {
        return true;
    }
    *program = (hv_program){0};
    if (reason && reason_size) {
        snprintf(reason, reason_size, "line %d, column %d: %s", r.line, r.column + 1, r.error);
    }
    return false;
}

bool hv_lower(const char *language, const char *source, size_t length, const char *symbol,
              hv_program *program, char *reason, size_t reason_size) {
    return lower_source(language, source, length, symbol, program, NULL, reason, reason_size);
}

bool hv_lower_loop(const char *language, const char *source, size_t length, const char *symbol,
                   hv_program *program, hv_loop *loop, char *reason, size_t reason_size) {
    if (!loop) {
        if (reason && reason_size)
            snprintf(reason, reason_size, "missing loop output");
        return false;
    }
    hv_loop candidate = {0};
    bool ok =
        lower_source(language, source, length, symbol, program, &candidate, reason, reason_size);
    *loop = ok ? candidate : (hv_loop){0};
    return ok;
}

/* Copy assignments have no implicit conversion or fallible side effects.
 * Bind the RHS before introducing a local. Restrict declarations to the
 * outermost body so a slot always denotes exactly one lexical binding. */
static int slot_of(const reader *r) {
    for (int i = 0; i < r->ir->slots; i++)
        if (at(r, r->ir->names[i]))
            return i;
    return -1;
}

static bool local_write(reader *r, hv_step *s, int depth) {
    hv_ssa *ir = r->ir;
    bool writable = true, declare = false;
    switch (r->lang) {
    case GO_LANG:
        return false;
    case C_LANG:
        declare = take(r, "int");
        break;
    case PY_LANG:
        declare = slot_of(r) < 0;
        break;
    case TS_LANG:
        writable = !take(r, "const");
        declare = !writable || take(r, "let");
        break;
    case RS_LANG:
        declare = take(r, "let");
        writable = declare && take(r, "mut");
        break;
    }
    int id = slot_of(r);
    if (!identifier(r) ||
        (declare ? depth || id >= 0 || ir->slots >= HV_SLOTS || ir->slots >= r->program->params + 16
                 : id < 0 || !ir->writable[id]))
        return fail(r, "unknown, immutable or shadowed local");
    if (declare) {
        id = ir->slots;
        memcpy(ir->names[id], r->token, r->width);
        ir->writable[id] = writable;
    }
    advance(r);
    if (declare && r->lang != C_LANG && take(r, ":") &&
        !take(r, r->lang == RS_LANG   ? "i32"
                 : r->lang == PY_LANG ? "int"
                                      : "number"))
        return false;
    s->kind = HV_COPY;
    s->target = id;
    if (!take(r, "=") || !term(r, &s->value))
        return false;
    if (declare)
        ir->slots++;
    if (r->lang == PY_LANG)
        return r->last_line == s->line && (!r->width || r->line > s->line);
    return take(r, ";");
}

static bool local_body(reader *r, int depth, int line, int column);

/* Redirect the exits of the first arm around its alternative. A return has
 * no normal successor. Nested joins can have several incoming fallthroughs. */
static void redirect(hv_ssa *ir, int begin, int end) {
    for (int i = begin; i < end; i++) {
        hv_step *s = &ir->steps[i];
        if (s->kind != HV_RETURN && s->yes == end)
            s->yes = ir->count;
        if (s->kind == HV_BRANCH && s->no == end)
            s->no = ir->count;
    }
}

/* Pending destinations stand for the two exits of a Boolean expression.
 * Every atom has an instruction. On a conjunction only a true exit enters
 * the next operand. On a disjunction only a false exit does. */
enum { ON_TRUE = -1, ON_FALSE = -2 };

static int destination(int id, int yes, int no) {
    return id == ON_TRUE ? yes : id == ON_FALSE ? no : id;
}

static void connect_guard(hv_ssa *ir, int begin, int end, int yes, int no) {
    for (int i = begin; i < end; i++) {
        hv_step *s = &ir->steps[i];
        s->yes = destination(s->yes, yes, no);
        s->no = destination(s->no, yes, no);
    }
}

static bool guard_expression(reader *r, int depth);

/* Python a < b <= c evaluates b once and evaluates c only on success.
 * Reuse the already parsed right operand, never re-read an expression.
 * Only side-effect-free names and decimal constants are terms here. */
static bool python_chain(reader *r, hv_step *previous) {
    hv_ssa *ir = r->ir;
    hv_op op;
    while (comparison_op(r, &op)) {
        if (ir->count >= HV_BLOCKS)
            return fail(r, "guard budget exceeded");
        previous->yes = ir->count;
        hv_step *next = &ir->steps[ir->count++];
        *next = (hv_step){.line = r->line,
                          .kind = HV_BRANCH,
                          .yes = ON_TRUE,
                          .no = ON_FALSE,
                          .guard = {.left = previous->guard.right, .op = op}};
        if (!term(r, &next->guard.right))
            return fail(r, "expected a signed integer or name in comparison chain");
        previous = next;
    }
    return true;
}

static bool guard_atom(reader *r, int depth) {
    hv_ssa *ir = r->ir;
    int start = ir->count;
    if (depth > HV_NESTING || start >= HV_BLOCKS)
        return fail(r, "guard budget exceeded");
    bool negated = take(r, r->lang == PY_LANG ? "not" : "!");
    if (take(r, "(")) {
        if (!guard_expression(r, depth + 1) || !take(r, ")"))
            return fail(r, "expected grouped condition");
        if (negated)
            connect_guard(ir, start, ir->count, ON_FALSE, ON_TRUE);
        return true;
    }
    if (negated && !(r->lang == PY_LANG && r->types.boolean))
        return fail(r, "negation requires a grouped condition");
    hv_step *s = &ir->steps[ir->count++];
    *s = (hv_step){.line = r->line, .kind = HV_BRANCH, .yes = ON_TRUE, .no = ON_FALSE};
    reader look = *r;
    if (comparison(&look, &s->guard, false)) {
        *r = look;
        if (r->lang == PY_LANG && !python_chain(r, s))
            return false;
        /* In Python, not binds below comparison chains and above and/or. */
        if (negated)
            connect_guard(ir, start, ir->count, ON_FALSE, ON_TRUE);
        return true;
    }
    if (negated) {
        /* Only an exact integer parameter has this zero test. A bare
         * operand of and/or can instead return an integer, even zero. */
        hv_term input;
        if (!term(r, &input) || input.var == HV_CONST)
            return fail(r, "expected integer parameter or comparison after not");
        s->guard = (hv_pred){.left = input, .op = HV_EQ, .right = {HV_CONST, 0}};
        return true;
    }
    if (r->types.boolean)
        return fail(r, "expected a comparison of signed inputs or literals");
    /* x - y > 0 is equivalent to x > y only after range checking on
     * each path that evaluates this particular atom. */
    if (!term(r, &s->guard.left) || !take(r, "-") || !term(r, &s->guard.right) ||
        s->guard.left.var < 0 || s->guard.right.var < 0 || !take(r, ">") || !take(r, "0"))
        return fail(r, "expected a comparison or a checked difference against zero");
    s->guard.op = HV_GT;
    s->difference = true;
    return true;
}

static bool guard_expression(reader *r, int depth) {
    hv_ssa *ir = r->ir;
    int first = ir->count;
    do {
        int begin = ir->count;
        if (begin != first)
            connect_guard(ir, first, begin, ON_TRUE, begin);
        if (!guard_atom(r, depth))
            return false;
        while (take(r, r->lang == PY_LANG ? "and" : "&&")) {
            int next = ir->count;
            connect_guard(ir, begin, next, next, ON_FALSE);
            begin = next;
            if (!guard_atom(r, depth))
                return false;
        }
    } while (take(r, r->lang == PY_LANG ? "or" : "||"));
    return true;
}

/* The true suite may itself parse conditions or Boolean returns and reuse
 * the scratch IR. Copy the guard first, rebasing only internal targets.
 * Resolve both exits once the start of the false suite is known. */
static bool predicate_blocks(reader *r, int depth, bool statement) {
    hv_ssa *ir = r->ir;
    ir->count = 0;
    bool outer = statement && (r->lang == C_LANG || r->lang == TS_LANG);
    if ((outer && !take(r, "(")) || !guard_expression(r, depth) || (outer && !take(r, ")")))
        return false;
    hv_program *p = r->program;
    int first = p->count - 1;
    if (ir->count + depth > HV_NESTING || first + ir->count + 2 > HV_BLOCKS)
        return fail(r, "predicate budget exceeded");
    int line = p->blocks[first].line;
    for (int i = 0; i < ir->count; i++) {
        const hv_step *s = &ir->steps[i];
        p->blocks[first + i] = (hv_block){.line = statement && !i ? line : s->line,
                                          .test = s->guard,
                                          .yes = s->yes < 0 ? s->yes : first + s->yes,
                                          .no = s->no < 0 ? s->no : first + s->no};
    }
    p->count = first + ir->count;
    return true;
}

static void predicate_exits(hv_program *p, int begin, int end, int yes, int no) {
    for (int i = begin; i < end; i++) {
        hv_block *b = &p->blocks[i];
        b->yes = destination(b->yes, yes, no);
        b->no = destination(b->no, yes, no);
    }
}

static bool boolean_return(reader *r, hv_block *b, int depth) {
    bool py = r->lang == PY_LANG;
    bool value = take(r, py ? "True" : "true");
    if (value || take(r, py ? "False" : "false")) {
        b->is_return = true;
        b->result = (hv_term){HV_CONST, value};
        return true;
    }
    hv_program *p = r->program;
    int start = p->count - 1;
    int line = b->line;
    if (!predicate_blocks(r, depth, false))
        return false;
    predicate_exits(p, start, p->count, p->count, p->count + 1);
    p->blocks[p->count++] = (hv_block){.line = line, .is_return = true, .result = {HV_CONST, 1}};
    p->blocks[p->count++] = (hv_block){.line = line, .is_return = true, .result = {HV_CONST, 0}};
    return true;
}

static bool local_if(reader *r, int depth, int line, int column) {
    hv_ssa *ir = r->ir;
    int first = ir->count;
    bool outer = r->lang == C_LANG || r->lang == TS_LANG;
    if ((outer && !take(r, "(")) || !guard_expression(r, 0) || (outer && !take(r, ")")))
        return fail(r, "expected condition");
    int yes = ir->count;
    ir->steps[first].line = line;
    if (!local_body(r, depth + 1, line, column))
        return false;
    int no = ir->count;
    connect_guard(ir, first, yes, yes, no);
    if ((r->lang != PY_LANG || r->column == column) && take(r, "else")) {
        if (!local_body(r, depth + 1, r->last_line, column))
            return false;
        redirect(ir, yes, no);
    }
    return true;
}

static bool local_statement(reader *r, int depth) {
    hv_ssa *ir = r->ir;
    if (ir->count >= HV_BLOCKS)
        return fail(r, "control flow budget exceeded");
    int line = r->line, column = r->column;
    if (take(r, "if"))
        return local_if(r, depth, line, column);
    hv_step *s = &ir->steps[ir->count++];
    s->line = line;
    s->yes = ir->count;
    bool tail = r->lang == RS_LANG && !depth && !at(r, "let") && !at(r, "return");
    if (tail) {
        reader look = *r;
        advance(&look);
        tail = !at(&look, "=");
    }
    if (!tail && !take(r, "return"))
        return local_write(r, s, depth);
    s->kind = HV_RETURN;
    if ((r->lang == TS_LANG && r->line != line) || !return_term(r, &s->value))
        return false;
    if (r->lang == PY_LANG)
        return r->last_line == line && (!r->width || r->line > line);
    return tail ? at(r, "}") : take(r, ";") || (r->lang == RS_LANG && at(r, "}"));
}

static bool local_body(reader *r, int depth, int line, int column) {
    if (depth > HV_NESTING)
        return fail(r, "local nesting budget exceeded");
    int first = r->ir->count;
    if (r->lang == PY_LANG) {
        if (!take(r, ":") || r->last_line != line || r->line <= line || r->column <= column ||
            (!depth && !python_docstring(r, line)))
            return false;
        int indent = r->column;
        while (r->width && r->column == indent)
            if (!local_statement(r, depth))
                return false;
        return first < r->ir->count && (!r->width || r->column < indent);
    }
    if (depth && (r->lang == C_LANG || r->lang == TS_LANG) && at(r, "return"))
        return local_statement(r, depth);
    if (!take(r, "{"))
        return false;
    while (r->width && !at(r, "}"))
        if (!local_statement(r, depth))
            return false;
    return first < r->ir->count && take(r, "}");
}

bool hv_read_ssa(const char *language, const char *source, size_t length, const char *symbol,
                 hv_program *p, hv_ssa *ir, char *reason, size_t size) {
    if (!language || !source || !symbol || !p || !ir || !length || length > SOURCE_LIMIT ||
        memchr(source, 0, length))
        return false;
    memset(ir, 0, sizeof(*ir));
    memset(p, 0, sizeof(*p));
    reader r = {.token = source, .end = source + length, .line = 1, .program = p, .ir = ir};
    if (!select_profile(&r, language))
        return false;
    advance(&r);
    int line = r.line, mut = -1;
    if (!signature(&r, symbol, &mut))
        return false;
    ir->slots = p->params;
    for (int i = 0; i < p->params; i++) {
        memcpy(ir->names[i], p->names[i], HV_NAME);
        ir->writable[i] = r.lang != RS_LANG || mut == i;
    }
    if (!local_body(&r, 0, line, 0) || r.width) {
        if (reason && size)
            snprintf(reason, size, "line %d, column %d: %s", r.line, r.column + 1,
                     r.error ? r.error : "unsupported local control flow");
        return false;
    }
    return hv_validate_ssa(ir, p, reason, size);
}
