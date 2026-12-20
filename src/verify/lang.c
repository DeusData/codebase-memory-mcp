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
typedef enum { C_LANG, PY_LANG, RS_LANG, TS_LANG } profile;

typedef struct {
    profile lang;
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
        while (s + n < r->end && digit(s[n])) {
            n++;
        }
    } else if (s + 1 < r->end) {
        if (s[1] == '=' && strchr("<>=!+-", *s)) {
            n = 2;
            if (r->lang == TS_LANG && (*s == '=' || *s == '!') && s + 2 < r->end && s[2] == '=') {
                n++;
            }
        } else if ((*s == '-' && s[1] == '>') || (r->lang == RS_LANG && *s == '<' && s[1] == '-')) {
            n = 2;
        }
    }
    return n;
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
    if (p->params >= HV_PARAMS || (r->lang == C_LANG && !take(r, "int")) || !identifier(r)) {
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
    case C_LANG:
        take(r, "static");
        return take(r, "int");
    case PY_LANG:
        return r->column == 0 && take(r, "def");
    case TS_LANG:
        take(r, "export");
        return take(r, "function");
    case RS_LANG:
        take(r, "pub");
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
        } while (take(r, ","));
    }
    if (!take(r, ")")) {
        return fail(r, "expected end of parameter list");
    }
    switch (r->lang) {
    case C_LANG:
        return true;
    case PY_LANG:
        return !take(r, "->") || take(r, "int");
    case TS_LANG:
        return !take(r, ":") || take(r, "number");
    case RS_LANG:
        return take(r, "->") && take(r, "i32");
    }
    return false;
}

static bool decimal(reader *r, bool negative, int32_t *out) {
    if (!r->width || !digit(r->token[0]) || r->width > 10 || (r->width > 1 && r->token[0] == '0')) {
        return fail(r, "expected parameter or decimal i32 constant");
    }
    int64_t value = 0;
    for (size_t i = 0; i < r->width; i++) {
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

static bool term(reader *r, hv_term *out) {
    int slots = r->ir ? r->ir->slots : r->program->params;
    for (int i = 0; i < slots; i++) {
        if (take(r, r->ir ? r->ir->names[i] : r->program->names[i])) {
            *out = (hv_term){.var = i};
            return true;
        }
    }
    out->var = HV_CONST;
    return decimal(r, take(r, "-"), &out->value);
}

/* Only returns may add an offset. Consume one operator and one unsigned
 * decimal token, so a decrement or a second sign cannot become subtraction.
 * Check the magnitude before negating it. The kernel checks the sum. */
static bool return_term(reader *r, hv_term *out) {
    if (!term(r, out))
        return false;
    bool subtract = at(r, "-");
    if (out->var == HV_CONST || (!subtract && !at(r, "+")))
        return true;
    advance(r);
    int32_t magnitude;
    if (!decimal(r, false, &magnitude))
        return false;
    out->value = subtract ? -magnitude : magnitude;
    return true;
}

static bool comparison(reader *r, hv_pred *pred, bool statement) {
    static const struct {
        const char *text;
        hv_op op;
    } ops[] = {{"==", HV_EQ}, {"!=", HV_NE}, {"<", HV_LT},   {"<=", HV_LE},
               {">", HV_GT},  {">=", HV_GE}, {"===", HV_EQ}, {"!==", HV_NE}};
    bool paren = take(r, "(");
    if ((statement && !paren && (r->lang == C_LANG || r->lang == TS_LANG)) ||
        !term(r, &pred->left)) {
        return false;
    }
    for (size_t i = 0; i < sizeof(ops) / sizeof(*ops); i++) {
        if (take(r, ops[i].text)) {
            pred->op = ops[i].op;
            return term(r, &pred->right) && (!paren || take(r, ")"));
        }
    }
    return fail(r, "expected scalar comparison");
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
    b->is_return = true;
    bool paren = take(r, "(");
    return return_term(r, &b->result) && (!paren || take(r, ")"));
}

static bool return_value(reader *r, hv_block *b, bool *tail, int depth) {
    *tail = !take(r, "return");
    if (*tail && r->lang != RS_LANG) {
        return fail(r, "expected return or if");
    }
    if (r->lang == TS_LANG && r->line != b->line) {
        return fail(r, "line break after return");
    }
    if (!returned_expression(r, b, depth)) {
        return false;
    }
    if (r->lang == PY_LANG) {
        return r->last_line == b->line && (!r->width || r->line > b->line);
    }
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
            if (r->column <= column || at(r, "elif")) {
                return fail(r, "expected an indented suite");
            }
            return sequence(r, depth, false, tail);
        }
    } else if (take(r, "{")) {
        return sequence(r, depth, false, tail) && take(r, "}");
    } else if (r->lang == RS_LANG || depth == 0) {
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
    if (!comparison(r, &b->test, true)) {
        return fail(r, "expected a single scalar comparison");
    }
    b->yes = p->count;
    if (!suite(r, b->line, column, depth + 1, tail)) {
        return fail(r, "unsupported true branch");
    }
    b->no = p->count;
    return alternative(r, column, depth + 1, needs_else, tail);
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

static bool read_function(reader *r, const char *symbol) {
    advance(r);
    int line = r->line;
    bool tail = false;
    if (!signature(r, symbol, NULL)) {
        return fail(r, "unsupported scalar signature");
    }
    if (!suite(r, line, 0, 0, &tail)) {
        return fail(r, "unsupported function body");
    }
    if (r->width)
        return fail(r, "unexpected trailing input");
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
        if (!take(r, ":") || r->last_line != line || r->line == line || !r->column)
            return fail(r, "expected indented loop");
    } else if (!take(r, "{")) {
        return fail(r, "expected braced function");
    }
    loop->guard_line = r->line;
    *indent = r->column;
    hv_pred *g = &loop->guard;
    if (!take(r, "while") || !comparison(r, g, true) || g->left.var == HV_CONST ||
        g->left.var == g->right.var || g->op == HV_EQ || g->op == HV_NE)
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
    if (!loop_return(r, counter, loop))
        return fail(r, "expected final return of the counter");
    return true;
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
    if (select_profile(&r, language) &&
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

/* (x - y) > 0 has the same truth value as x > y only after
 * definedness. Keep this obligation on the original input versions. */
static bool local_guard(reader *r, hv_step *s) {
    reader look = *r;
    if (comparison(&look, &s->guard, true)) {
        *r = look;
        return true;
    }
    bool paren = take(r, "(");
    if (!paren && (r->lang == C_LANG || r->lang == TS_LANG))
        return false;
    if (!term(r, &s->guard.left) || !take(r, "-") || !term(r, &s->guard.right) ||
        s->guard.left.var < 0 || s->guard.right.var < 0 || !take(r, ">") || !take(r, "0") ||
        (paren && !take(r, ")")))
        return fail(r, "expected a comparison or a checked difference against zero");
    s->guard.op = HV_GT;
    s->difference = true;
    return true;
}

static bool local_statement(reader *r, int depth) {
    hv_ssa *ir = r->ir;
    if (ir->count >= HV_BLOCKS)
        return fail(r, "control flow budget exceeded");
    int line = r->line, column = r->column;
    hv_step *s = &ir->steps[ir->count++];
    s->line = line;
    s->yes = ir->count;
    if (take(r, "if")) {
        s->kind = HV_BRANCH;
        if (!local_guard(r, s) || !local_body(r, depth + 1, line, column))
            return false;
        s->no = ir->count;
        int other = r->line;
        if ((r->lang != PY_LANG || r->column == column) && take(r, "else")) {
            if (!local_body(r, depth + 1, other, column))
                return false;
            redirect(ir, s->yes, s->no);
        }
        return true;
    }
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
        if (!take(r, ":") || r->last_line != line || r->line <= line || r->column <= column)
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
