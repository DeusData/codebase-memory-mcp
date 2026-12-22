/* Each proof checks one claim. The checker sees a typed program and statement only.
 * Bind replay to the caller's exact input bytes as well as that logical claim. */
#include "foundation/compat.h"
#include "foundation/json_writer.h"
#include "foundation/platform.h"
#include "foundation/sha256.h"
#include "verify/api.h"
#include "verify/ledger.h"
#include "verify/compose.h"
#include "verify/bounds.h"
#include "verify/protocol.h"
#include "verify/graph.h"
#include "verify/source.h"
#include "verify/kernel_internal.h"
#include "verify/loop.h"
#include "verify/word.h"
#include "verify/ssa.h"
#include "verify/document.h"
#include "verify/refine.h"
#include "verify/formula.h"
#include <stdlib.h>
#include <string.h>
#include <yyjson/yyjson.h>

static const char capabilities[] =
    "{\"version\":1,\"languages\":[\"c\",\"python\",\"rust\",\"typescript\",\"go\"],"
    "\"go\":{\"type\":\"int32\",\"operations\":[\"if\",\"comparison\",\"return\"],"
    "\"grouped_parameters\":true,\"arithmetic\":false,\"locals\":false,\"loops\":false},"
#ifndef CBM_VERIFY_REPLAY_ONLY
    "\"manifest\":{\"max_claims\":64,\"claim_id\":true,\"compare\":true,\"overlay\":true,"
    "\"persistent\":false},"
#endif
    "\"proof_hints\":[\"split N\",\"split N,M,...\"],\"max_hint_splits\":4,"
    "\"scalar_proof\":{\"formats\":[\"HV1\",\"HV2\"],\"order_lemma_slots\":16},"
    "\"stdlib\":{\"profile\":\"stdlib.i32.v1\",\"assume_stdlib\":\"minmax.v1\","
    "\"python\":\"min, max\",\"typescript\":\"Math.min, Math.max\","
    "\"rust\":\"i32.clamp with direct ordered bounds\",\"max_calls\":2},"
    "\"predicate\":{\"profile\":\"predicate.i32.v1\",\"result\":\"boolean\","
    "\"ensures\":[\"result == true\",\"result != false\",\"result == false\",\"result != true\"]},"
    "\"go_int\":{\"profile\":\"go.int.i32.v1\",\"type\":\"int\",\"domain\":\"signed i32\","
    "\"arithmetic\":false,\"boolean_result_profile\":\"predicate.i32.v1\"},"
    "\"profile\":\"scalar.i32.v1\",\"subject\":\"one standalone pure function\","
    "\"operations\":[\"if\",\"return\",\"signed comparisons\",\"return parameter +/- decimal "
    "offset\"],"
    "\"nullness\":{\"profile\":\"c.nullness.i32.v1\",\"first_parameter\":\"int "
    "*\",\"dereference\":false},"
    "\"word\":{\"c\":[\"signed char\",\"unsigned char\",\"signed short\",\"unsigned short\"],"
    "\"rust\":[\"i8\",\"u8\",\"i16\",\"u16\"],"
    "\"operators\":[\"+\",\"-\",\"*\",\"/\",\"%\",\"&\",\"|\",\"^\",\"<<\",\">>\"],"
    "\"rust_wrapping\":[\"wrapping_add\",\"wrapping_sub\",\"wrapping_mul\"],"
    "\"max_candidates\":65536},"
    "\"locals\":{\"profile\":\"ssa.i32.v1\",\"max_locals\":16,"
    "\"values\":[\"initialized input\",\"local copy\",\"i32 constant\"],"
    "\"branches\":\"structured with predecessor-specific joins\"},"
    "\"loop_profile\":\"loop.i32.v1\",\"loop\":\"one monotone while, 1..7 parameters, constant "
    "step\","
    "\"loop_disequality\":{\"steps\":[-1,1],\"requires_direction_proof\":true},"
    "\"invariant\":\"up to 8 comparisons on current and input values, checked by induction\","
    "\"conditional_return\":[\"c\",\"typescript\",\"python\"],"
    "\"requires\":\"parameter comparisons joined by &&\","
    "\"ensures\":\"one result comparison\","
    "\"protocol\":\"protocol.v1 explicit JSON finite-state model\","
    "\"composition\":\"composition.v1 explicit provider and consumer scalar model\","
    "\"direct_call_arguments\":\"optional permutation of caller parameter names in call order\","
    "\"graph_rules\":[\"no_path\",\"via\",\"direct\",\"acyclic\"],"
    "\"scope\":{\"encoding\":\"JSON object "
    "string\",\"roles\":[\"from\",\"to\",\"via\",\"exclude\"],"
    "\"selectors\":[\"qualified name\",\"prefix.*\"],\"max_selectors\":32,\"max_bytes\":8192},"
    "\"contract\":{\"schema\":1,\"encoding\":\"JSON object string\","
    "\"profiles\":[\"c.i32.pure.v1\",\"python.i32.pure.v1\",\"rust.i32.pure.v1\",\"typescript.i32."
    "pure.v1\"],"
    "\"operators\":[\"!\",\"&&\",\"||\",\"=>\"],\"writes\":[],\"termination\":[\"partial\","
    "\"total\"],"
    "\"bytes\":16384,\"expression_bytes\":4096,\"clauses\":32,\"atoms_per_clause\":16},"
    "\"compatibility\":{\"max_parameters\":7,\"requires_ordered_names\":true,\"version\":\"HR1\"},"
    "\"actions\":" CBM_VERIFY_ACTIONS_JSON ","
#ifdef CBM_VERIFY_REPLAY_ONLY
    "\"replay_only\":true,"
#endif
    "\"limits\":{\"source_bytes\":65536,\"parameters\":8,\"blocks\":128,\"preconditions\":16},"
    "\"trust\":\"source parser and lowering, input domain, graph projection, native checker\"}";

static const char *field(yyjson_val *obj, const char *key) {
    return yyjson_get_str(yyjson_obj_get(obj, key));
}

static bool eq(const char *a, const char *b) {
    return a && b && !strcmp(a, b);
}

static bool same_field_set(yyjson_val *obj, bool graph) {
    static const char *const common[] = {"project", "action", "certificate", "format"};
    static const char *const scalar[] = {"language",
                                         "symbol",
                                         "source",
                                         "file",
                                         "requires",
                                         "ensures",
                                         "base_source",
                                         "qualified_name",
                                         "invariant",
                                         "contract",
                                         "base_contract",
                                         "hint",
                                         "expected_generation",
                                         "assume_stdlib"};
    static const char *const structural[] = {"rule",  "edge_type",          "from", "to", "via",
                                             "scope", "expected_generation"};
    const char *const *keys = graph ? structural : scalar;
    size_t count = (graph ? sizeof(structural) : sizeof(scalar)) / sizeof(*keys);
    if (field(obj, "manifest")) {
        static const char *const live[] = {"manifest", "base_manifest", "claim_id"};
        keys = live;
        count = 3;
    } else if (field(obj, "protocol")) {
        static const char *const model[] = {"protocol"};
        keys = model;
        count = 1;
    } else if (field(obj, "composition")) {
        static const char *const pair[] = {"composition"};
        keys = pair;
        count = 1;
    }
    size_t index, max;
    yyjson_val *key, *value;
    if (!yyjson_is_obj(obj) || yyjson_obj_size(obj) > 16)
        return false;
    yyjson_obj_foreach(obj, index, max, key, value) {
        const char *name = yyjson_get_str(key);
        if (!name || strlen(name) != yyjson_get_len(key) || !yyjson_is_str(value) ||
            strlen(yyjson_get_str(value)) != yyjson_get_len(value) ||
            yyjson_obj_get(obj, name) != value)
            return false;
        bool found = false;
        for (size_t i = 0; i < sizeof(common) / sizeof(*common); ++i)
            found |= eq(name, common[i]);
        for (size_t i = 0; i < count; ++i)
            found |= eq(name, keys[i]);
        if (!found)
            return false;
    }
    return true;
}

static char *unknown(const char *status, const char *reason) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(doc);
    char *result = NULL;
    if (o && yyjson_mut_obj_add_str(doc, o, "verdict", "UNKNOWN") &&
        yyjson_mut_obj_add_str(doc, o, "evidence", "none") &&
        yyjson_mut_obj_add_str(doc, o, "status", status) &&
        yyjson_mut_obj_add_str(doc, o, "reason", reason)) {
        yyjson_mut_doc_set_root(doc, o);
        result = yyjson_mut_write_opts(doc, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(doc);
    return result;
}

static const char *assumption(const char *language) {
    if (eq(language, "c"))
        return "C11 with two's-complement 32-bit int, no external defines or preprocessing effects";
    if (eq(language, "go"))
        return "Go with built-in int32 parameters and result, explicit returns and no arithmetic";
    if (eq(language, "python"))
        return "Python with exact built-in integer inputs in signed i32 range";
    if (eq(language, "typescript"))
        return "TypeScript with finite integral number inputs in signed i32 range, signed zeros "
               "identified";
    if (eq(language, "rust"))
        return "Rust built-in i32 parameters and results";
    return NULL;
}

typedef struct {
    const char *language, *symbol, *pre, *post, *source, *file, *generation, *project;
    const char *qn, *file_digest, *store_generation;
    const char *invariant, *hint, *stdlib;
    const hv_induction *induction;
    const hv_document *document;
    hv_formula *formula;
    const hv_word *word;
    hv_ssa *ir;
    bool nullness, ascii_constants;
    hv_scalar_types types;
    char word_profile[48];
    hv_loop_detail loop_detail;
    int start_line;
    char digest[CBM_SHA256_HEX_LEN + 1], binding[CBM_SHA256_HEX_LEN + 1];
} source_claim;

static const char *profile(const source_claim *q) {
    if (q->types.boolean)
        return "predicate.i32.v1";
    if (q->types.go_int)
        return "go.int.i32.v1";
    if (q->stdlib)
        return "stdlib.i32.v1";
    if (q->nullness)
        return "c.nullness.i32.v1";
    if (q->document)
        return q->document->profile;
    if (q->word)
        return q->word_profile;
    if (q->ir)
        return "ssa.i32.v1";
    return q->induction ? "loop.i32.v1" : "scalar.i32.v1";
}

static const char *envelope(const source_claim *q) {
    if (q->nullness)
        return "HN1.";
    if (q->document)
        return "HF1.";
    if (q->word)
        return "HW1.";
    if (q->ir)
        return "HS1.";
    return q->induction ? "HL1." : "HV1.";
}

static const char *word_mode(const hv_word *w) {
    return w->mode == HV_WORD_C ? "promoted" : w->mode == HV_WORD_WRAP ? "wrapping" : "checked";
}

static bool describe_word(yyjson_mut_doc *d, yyjson_mut_val *o, const hv_word *w) {
    static const char *const operators[] = {"+", "-", "*", "/", "%", "&", "|", "^", "<<", ">>"};
    yyjson_mut_val *v = yyjson_mut_obj_add_obj(d, o, "word");
    return v && yyjson_mut_obj_add_int(d, v, "width", w->width) &&
           yyjson_mut_obj_add_bool(d, v, "signed", w->is_signed) &&
           yyjson_mut_obj_add_str(d, v, "mode", word_mode(w)) &&
           yyjson_mut_obj_add_str(d, v, "operator", operators[w->op]) &&
           yyjson_mut_obj_add_int(d, v, "operand", w->operand) &&
           yyjson_mut_obj_add_int(d, v, "line", w->line);
}

static void bind_claim(source_claim *q) {
    cbm_sha256_hex(q->source, strlen(q->source), q->digest);
    const char *parts[] = {profile(q),
                           q->language,
                           q->symbol,
                           q->pre,
                           q->post,
                           q->digest,
                           q->file ? q->file : "",
                           q->file ? q->project : "",
                           q->qn ? q->qn : "",
                           q->file_digest ? q->file_digest : ""};
    cbm_sha256_ctx ctx;
    cbm_sha256_init(&ctx);
    for (size_t i = 0; i < sizeof(parts) / sizeof(*parts); i++)
        cbm_sha256_update(&ctx, parts[i], strlen(parts[i]) + 1);
    if (q->types.go_int)
        cbm_sha256_update(&ctx, "go.int.i32.v1", sizeof("go.int.i32.v1"));
    if (q->ascii_constants)
        cbm_sha256_update(&ctx, "ascii", sizeof("ascii"));
    if (q->stdlib)
        cbm_sha256_update(&ctx, q->stdlib, strlen(q->stdlib) + 1);
    if (q->document) {
        const char *text = q->document->encoded;
        cbm_sha256_update(&ctx, text, strlen(text) + 1);
    }
    if (q->induction) {
        const char *hint = q->invariant ? q->invariant : "";
        cbm_sha256_update(&ctx, hint, strlen(hint) + 1);
    }
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&ctx, digest);
    cbm_sha256_hex(digest, sizeof(digest), q->binding);
}

static const char *verdict_name(hv_verdict v) {
    return v == HV_PROVEN ? "PROVEN" : v == HV_DISPROVEN ? "DISPROVEN" : "UNKNOWN";
}

static bool witness(yyjson_mut_doc *d, yyjson_mut_val *o, const hv_program *p, const hv_answer *a,
                    const source_claim *q) {
    yyjson_mut_val *w = yyjson_mut_obj(d), *inputs = yyjson_mut_obj(d);
    if (q->nullness &&
        !yyjson_mut_obj_add_str(d, inputs, p->names[0], a->inputs[0] ? "non-null" : "null"))
        return false;
    for (int i = q->nullness ? 1 : 0; i < p->params; i++)
        if (!yyjson_mut_obj_add_int(d, inputs, p->names[i], a->inputs[i]))
            return false;
    return yyjson_mut_obj_add_val(d, w, "inputs", inputs) &&
           (q->types.boolean ? yyjson_mut_obj_add_bool(d, w, "result", a->result != 0)
                             : yyjson_mut_obj_add_int(d, w, "result", a->result)) &&
           yyjson_mut_obj_add_int(d, w, "line", a->line) &&
           (!q->induction ||
            yyjson_mut_obj_add_uint(d, w, "iterations", q->loop_detail.iterations)) &&
           yyjson_mut_obj_add_val(d, o, "witness", w);
}

static bool describe_term(yyjson_mut_doc *d, yyjson_mut_val *row, const hv_program *p,
                          const char *key, hv_term t) {
    if (t.var == HV_CONST)
        return yyjson_mut_obj_add_int(d, row, key, t.value);
    if (t.var == HV_RESULT)
        return yyjson_mut_obj_add_str(d, row, key, "result");
    return yyjson_mut_obj_add_str(d, row, key, p->names[t.var]) &&
           (!t.value || yyjson_mut_obj_add_int(d, row, "offset", t.value));
}

static const char *const ops[] = {"==", "!=", "<", "<=", ">", ">="};

static bool describe_dnf(yyjson_mut_doc *d, yyjson_mut_val *o, const char *name,
                         const hv_program *p, const hv_dnf *f) {
    yyjson_mut_val *cases = yyjson_mut_obj_add_arr(d, o, name);
    if (!cases)
        return false;
    for (int i = 0; i < f->count; i++) {
        const hv_clause *clause = &f->clauses[i];
        yyjson_mut_val *facts = yyjson_mut_arr(d);
        if (!facts || !yyjson_mut_arr_add_val(cases, facts))
            return false;
        for (int j = 0; j < clause->count; j++) {
            const hv_pred *a = &clause->atoms[j];
            yyjson_mut_val *fact = yyjson_mut_obj(d);
            if (!fact || !yyjson_mut_arr_add_val(facts, fact) ||
                !describe_term(d, fact, p, "left", a->left) ||
                !yyjson_mut_obj_add_str(d, fact, "operator", ops[a->op]) ||
                !describe_term(d, fact, p, "right", a->right))
                return false;
        }
    }
    return true;
}

static bool describe_contract(yyjson_mut_doc *d, yyjson_mut_val *o, const source_claim *q,
                              const hv_program *p, bool detail) {
    const hv_document *spec = q->document;
    return yyjson_mut_obj_add_str(d, o, "claim_id", spec->id) &&
           yyjson_mut_obj_add_str(d, o, "signature", spec->signature) &&
           yyjson_mut_obj_add_str(d, o, "termination", spec->total ? "proven" : "partial") &&
           yyjson_mut_obj_add_arr(d, o, "writes") &&
           yyjson_mut_obj_add_int(d, o, "input_cases", q->formula->pre.count) &&
           yyjson_mut_obj_add_int(d, o, "violation_cases", q->formula->bad.count) &&
           (!detail || (describe_dnf(d, o, "input_clauses", p, &q->formula->pre) &&
                        describe_dnf(d, o, "violation_clauses", p, &q->formula->bad)));
}

static bool describe_induction(yyjson_mut_doc *d, yyjson_mut_val *o, const hv_program *p,
                               const source_claim *q) {
    const hv_loop *l = &q->induction->loop;
    yyjson_mut_val *row = yyjson_mut_obj_add_obj(d, o, "induction");
    bool inclusive = l->guard.op == HV_GE || l->guard.op == HV_LE;
    const char *rank =
        l->delta > 0 ? (inclusive ? "max(0, bound - current + 1)" : "max(0, bound - current)")
                     : (inclusive ? "max(0, current - bound + 1)" : "max(0, current - bound)");
    return row && describe_term(d, row, p, "counter", l->guard.left) &&
           yyjson_mut_obj_add_str(d, row, "operator", ops[l->guard.op]) &&
           describe_term(d, row, p, "bound", l->guard.right) &&
           yyjson_mut_obj_add_int(d, row, "delta", l->delta) &&
           yyjson_mut_obj_add_int(d, row, "guard_line", l->guard_line) &&
           yyjson_mut_obj_add_int(d, row, "update_line", l->update_line) &&
           yyjson_mut_obj_add_int(d, row, "return_line", l->return_line) &&
           yyjson_mut_obj_add_int(d, row, "obligations_checked", q->loop_detail.obligations) &&
           (!q->invariant || yyjson_mut_obj_add_str(d, row, "invariant", q->invariant)) &&
           (!q->loop_detail.obligations || (yyjson_mut_obj_add_str(d, row, "rank", rank) &&
                                            yyjson_mut_obj_add_str(d, o, "termination", "proven")));
}

static bool explain(yyjson_mut_doc *d, yyjson_mut_val *o, const hv_program *p, bool boolean) {
    yyjson_mut_val *blocks = yyjson_mut_arr(d);
    if (!blocks || !yyjson_mut_obj_add_int(d, o, "entry", p->entry))
        return false;
    for (int i = 0; i < p->count; i++) {
        const hv_block *b = &p->blocks[i];
        yyjson_mut_val *row = yyjson_mut_obj(d);
        if (!row || !yyjson_mut_obj_add_int(d, row, "line", b->line) ||
            !yyjson_mut_obj_add_str(d, row, "kind", b->is_return ? "return" : "branch"))
            return false;
        if (b->is_return) {
            if (!(boolean ? yyjson_mut_obj_add_bool(d, row, "value", b->result.value != 0)
                          : describe_term(d, row, p, "value", b->result)))
                return false;
        } else if (!yyjson_mut_obj_add_str(d, row, "operator", ops[b->test.op]) ||
                   !yyjson_mut_obj_add_int(d, row, "true", b->yes) ||
                   !yyjson_mut_obj_add_int(d, row, "false", b->no) ||
                   !describe_term(d, row, p, "left", b->test.left) ||
                   !describe_term(d, row, p, "right", b->test.right))
            return false;
        if (!yyjson_mut_arr_add_val(blocks, row))
            return false;
    }
    return yyjson_mut_obj_add_val(d, o, "blocks", blocks);
}

static bool same_input(hv_term a, hv_term b) {
    return a.var == b.var && a.value == b.value;
}

/* Rust Ord::clamp panics on reversed bounds. Require a direct order
 * premise or a trivial comparison before either search or witness replay. */
static bool clamp_ordered(hv_pred bounds, const hv_contract *c) {
    hv_term lo = bounds.left, hi = bounds.right;
    if (same_input(lo, hi))
        return true;
    if (lo.var == HV_CONST && hi.var == HV_CONST)
        return lo.value <= hi.value;
    for (int i = 0; i < c->count; ++i) {
        hv_pred a = c->requires_list[i];
        if (same_input(a.left, lo) && same_input(a.right, hi) &&
            (a.op == HV_LT || a.op == HV_LE || a.op == HV_EQ))
            return true;
        if (same_input(a.left, hi) && same_input(a.right, lo) &&
            (a.op == HV_GT || a.op == HV_GE || a.op == HV_EQ))
            return true;
    }
    return false;
}

static const char *stdlib_assumption(const char *lang) {
    if (eq(lang, "python"))
        return "Exact built-in int inputs in i32 range. Each min or max call resolves at runtime "
               "to the corresponding original Python built-in.";
    if (eq(lang, "typescript"))
        return "Finite integral number inputs in i32 range, signed zeros identified, "
               "each Math.min or Math.max call resolves at runtime to the corresponding original "
               "standard function with no lookup effects.";
    return "Built-in Rust i32. Each call resolves to standard Ord::clamp with checked ordered "
           "bounds.";
}

static const char *typed_assumption(const source_claim *q) {
    if (q->types.go_int)
        return q->types.boolean
                   ? "Go built-in int inputs restricted to signed i32 range, built-in bool result "
                     "and unshadowed Boolean constants. No claim for wider inputs."
                   : "Go built-in int inputs restricted to signed i32 range. Built-in int result "
                     "in that range, no arithmetic. No claim for wider inputs.";
    if (eq(q->language, "go"))
        return "Go built-in int32 inputs, built-in bool result and unshadowed Boolean constants.";
    if (eq(q->language, "c"))
        return "C11 two's-complement 32-bit int inputs, _Bool result, standard bool, true and "
               "false when used. No other preprocessing effects.";
    if (eq(q->language, "python"))
        return "Python exact built-in integer inputs in signed i32 range, built-in bool result.";
    if (eq(q->language, "typescript"))
        return "TypeScript finite integral number inputs in signed i32 range, signed zeros "
               "identified, primitive boolean result.";
    return "Rust built-in i32 inputs and bool result.";
}

static bool describe_source(yyjson_mut_doc *d, yyjson_mut_val *o, const source_claim *q,
                            const hv_program *p) {
    yyjson_mut_val *params = yyjson_mut_obj_add_arr(d, o, "parameters");
    if (!params)
        return false;
    for (int i = 0; i < p->params; i++)
        if (!yyjson_mut_arr_add_str(d, params, p->names[i]))
            return false;
    if (q->qn && !(yyjson_mut_obj_add_str(d, o, "qualified_name", q->qn) &&
                   yyjson_mut_obj_add_str(d, o, "file_digest", q->file_digest) &&
                   yyjson_mut_obj_add_int(d, o, "start_line", q->start_line)))
        return false;
    if (q->file && !(yyjson_mut_obj_add_str(d, o, "project", q->project) &&
                     yyjson_mut_obj_add_str(d, o, "file", q->file) &&
                     yyjson_mut_obj_add_str(d, o, "generation", q->generation) &&
                     yyjson_mut_obj_add_str(d, o, "store_generation", q->store_generation)))
        return false;
    const char *scope = q->qn ? "isolated function model only, surrounding declarations excluded"
                              : "standalone function, all defined normal returns";
    if ((q->types.boolean || q->types.go_int) &&
        (!yyjson_mut_obj_add_str(d, o, "result_type", q->types.boolean ? "boolean" : "int") ||
         !yyjson_mut_obj_add_str(d, o, "input_domain", "signed i32")))
        return false;
    if (q->stdlib && !yyjson_mut_obj_add_str(d, o, "assume_stdlib", q->stdlib))
        return false;
    if (q->nullness && !yyjson_mut_obj_add_str(d, o, "pointer", p->names[0]))
        return false;
    return yyjson_mut_obj_add_str(d, o, "subject", q->qn ? "model" : "source") &&
           yyjson_mut_obj_add_str(d, o, "language", q->language) &&
           yyjson_mut_obj_add_str(d, o, "symbol", q->symbol) &&
           yyjson_mut_obj_add_str(d, o, "profile", profile(q)) &&
           yyjson_mut_obj_add_str(
               d, o, "assumption",
               (q->types.boolean || q->types.go_int) ? typed_assumption(q)
               : q->ascii_constants ? "C11 with two's-complement 32-bit int, ASCII character "
                                      "constants and no external defines or preprocessing effects"
               : q->stdlib          ? stdlib_assumption(q->language)
               : q->nullness        ? "C11 with two's-complement 32-bit int, "
                                      "no external defines or preprocessing effects, "
                                      "determinate int pointer, nullness only, no memory access"
               : q->word            ? hv_word_assumption(q->word)
                                    : assumption(q->language)) &&
           yyjson_mut_obj_add_str(d, o, "scope", scope) &&
           yyjson_mut_obj_add_str(d, o, "requires", q->pre) &&
           yyjson_mut_obj_add_str(d, o, "ensures", q->post) &&
           yyjson_mut_obj_add_str(d, o, "source_digest", q->digest) &&
           yyjson_mut_obj_add_str(d, o, "binding", q->binding);
}

static char *report(const source_claim *q, const hv_program *p, const hv_contract *contract,
                    const hv_answer *a, bool detail, bool replay) {
    size_t len = strlen(a->certificate) + CBM_SHA256_HEX_LEN + 6;
    if (len > HV_PUBLIC_CERT_BYTES)
        return unknown("budget_exhausted", "certificate too large");
    char *cert = cbm_alloc(CBM_MEM_CLASS_OTHER, len);
    if (!cert)
        return NULL;
    snprintf(cert, len, "%s%s.%s", envelope(q), q->binding, a->certificate);
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    char *response = NULL;
    if (o && describe_source(d, o, q, p) &&
        yyjson_mut_obj_add_str(d, o, "verdict", verdict_name(a->verdict)) &&
        yyjson_mut_obj_add_str(d, o, "status", "current") &&
        yyjson_mut_obj_add_str(d, o, "reason", a->reason) &&
        yyjson_mut_obj_add_int(d, o, "steps", a->steps) &&
        yyjson_mut_obj_add_bool(d, o, "replay", replay) &&
        (a->verdict != HV_DISPROVEN || witness(d, o, p, a, q)) &&
        (!q->document || describe_contract(d, o, q, p, detail)) &&
        (!detail || !q->ir || hv_describe_ssa(q->ir, d, o)) &&
        (q->word ? describe_word(d, o, q->word)
         : q->induction
             ? describe_induction(d, o, p, q)
             : !detail || (explain(d, o, p, q->types.boolean) &&
                           (q->document || q->nullness || q->types.boolean ||
                            hv_describe_flow(p, contract, d, o) ||
                            yyjson_mut_obj_add_str(d, o, "analysis_status", "unavailable")))) &&
        yyjson_mut_obj_add_str(d, o, "evidence", a->verdict == HV_PROVEN ? "proof" : "witness") &&
        yyjson_mut_obj_add_str(d, o, "certificate", cert)) {
        yyjson_mut_doc_set_root(d, o);
        response = yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(d);
    cbm_free(CBM_MEM_CLASS_OTHER, cert);
    return response;
}

static const char *failure_status(const char *reason, bool replay) {
    if (strstr(reason, "budget exceeded"))
        return "budget_exhausted";
    if (strstr(reason, "allocation failed"))
        return "checker_error";
    if (strstr(reason, "outside signed i32") ||
        (!replay && (strstr(reason, "undefined") || strstr(reason, "overflow") ||
                     strstr(reason, "by zero") || strstr(reason, "invalid shift count"))))
        return "definedness_unknown";
    return replay ? "invalid_evidence" : "open";
}

static bool defined_guards(const source_claim *q, const hv_program *p, const hv_contract *c) {
    if (!q->ir)
        return true;
    if (!q->document)
        return hv_defined_guards(q->ir, p, c);
    const hv_dnf *pre = &q->formula->pre;
    for (int i = 0; i < pre->count; i++) {
        hv_contract part = {.count = pre->clauses[i].count};
        memcpy(part.requires_list, pre->clauses[i].atoms, sizeof(part.requires_list));
        if (!hv_defined_guards(q->ir, p, &part) && !hv_conflicting_bounds(&part))
            return false;
    }
    return true;
}

/* One-based references to existing disequalities. Hints never enter the
 * statement binding. Replay independently checks every emitted split. */
static bool split_hint(const char *hint, const hv_contract *c, hv_split_plan *plan) {
    if (!hint)
        return true;
    if (strncmp(hint, "split ", 6))
        return false;
    const char *p = hint + 6;
    while (plan->count < HV_HINT_SPLITS) {
        if (*p < '1' || *p > '9')
            return false;
        int n = *p++ - '0';
        if (*p >= '0' && *p <= '9')
            n = n * 10 + (*p++ - '0');
        if (n > c->count || c->requires_list[n - 1].op != HV_NE)
            return false;
        for (int i = 0; i < plan->count; i++)
            if (plan->premises[i] == n)
                return false;
        plan->premises[plan->count++] = n;
        if (!*p)
            return true;
        if (*p++ != ',')
            return false;
    }
    return false;
}

static char *check_source(source_claim q, hv_program *p, const char *cert, bool detail) {
    char reason[192] = {0};
    hv_induction spec = {0};
    size_t length = strlen(q.source);
    /* The opt-in selects a single profile before parsing. Check its
     * envelope before lowering and never fall back to another profile. */
    bool scalar = q.stdlib != NULL ||
                  hv_lower(q.language, q.source, length, q.symbol, p, reason, sizeof(reason));
    if (!scalar && strstr(reason, "budget"))
        return unknown("budget_exhausted", reason);
    hv_ssa ir;
    if (!scalar && !q.document && !q.invariant)
        scalar = hv_lower_typed(q.language, q.source, q.symbol, p, &ir, &q.types, reason,
                                sizeof(reason));
    if (!scalar && strstr(reason, "budget"))
        return unknown("budget_exhausted", reason);
    if (!scalar && !q.document && eq(q.language, "c") && strchr(q.source, '*') &&
        hv_lower_nullness(q.source, q.symbol, p))
        scalar = q.nullness = true;
    if (!scalar && strstr(q.source, "while") &&
        hv_lower_loop(q.language, q.source, length, q.symbol, p, &spec.loop, reason,
                      sizeof(reason)))
        q.induction = &spec;
    hv_word word = {0};
    char word_reason[192] = {0};
    if (!scalar && !q.induction && (eq(q.language, "c") || eq(q.language, "rust")) &&
        hv_lower_word(q.language, q.source, length, q.symbol, p, &word, word_reason,
                      sizeof(word_reason))) {
        q.word = &word;
        snprintf(q.word_profile, sizeof(q.word_profile), "word.%c%d.%s.v1",
                 word.is_signed ? 'i' : 'u', word.width, word_mode(&word));
    }
    if (!scalar && !q.induction && !q.word &&
        hv_read_ssa(q.language, q.source, length, q.symbol, p, &ir, reason, sizeof(reason)))
        q.ir = &ir;
    q.ascii_constants = q.ir && eq(q.language, "c") && strchr(q.source, '\'');
    if (q.ascii_constants && q.document)
        return unknown("unsupported", "character constants require a scalar request");
    bind_claim(&q);
    if (cert) {
        if (strncmp(cert, envelope(&q), 4) || strncmp(cert + 4, q.binding, CBM_SHA256_HEX_LEN) ||
            cert[4 + CBM_SHA256_HEX_LEN] != '.')
            return unknown("stale", "source or statement binding does not match");
        cert += 5 + CBM_SHA256_HEX_LEN;
        if (!*cert)
            return unknown("input_error", "missing proof payload");
    }
    hv_pred bounds = {0};
    if (q.stdlib && !hv_lower_stdlib(q.language, q.source, q.symbol, p, &bounds))
        return unknown("unsupported", "expected a single unshadowed min, max or i32 clamp return");
    if (!scalar && !q.induction && !q.word && !q.ir) {
        if (!q.document && !q.invariant &&
            hv_lower_stdlib(q.language, q.source, q.symbol, p, &bounds))
            return unknown("unsupported", "standard calls require explicit assume_stdlib=minmax.v1 "
                                          "after reviewing runtime bindings");
        if (strstr(word_reason, "one word operation"))
            return unknown("unsupported", word_reason);
        const char *status = failure_status(reason, false);
        return unknown(eq(status, "open") ? "unsupported" : status, reason);
    }
    hv_contract c = {0};
    if (q.document) {
        if (q.induction || q.word)
            return unknown("unsupported", "schema 1 requires an acyclic pure i32 function");
        if (!hv_document_matches(q.document, p))
            return unknown("input_error", "contract signature or ordered parameters do not match");
        if (!hv_parse_formula(p, q.pre, q.post, q.formula, reason, sizeof(reason))) {
            const char *status = failure_status(reason, false);
            return unknown(eq(status, "open") ? "input_error" : status, reason);
        }
    } else if (q.types.boolean) {
        if (!hv_parse_boolean(p, q.pre, q.post, &c))
            return unknown("input_error",
                           "expected i32 premises and result == or != true or false");
    } else if (!hv_parse_contract(p, q.pre, q.post, &c, reason, sizeof(reason)))
        return unknown("input_error", reason);
    if (q.stdlib && eq(q.language, "rust") && !clamp_ordered(bounds, &c))
        return unknown("definedness_unknown", "Rust clamp requires ordered bounds (lo <= hi)");
    if (q.nullness) {
        if (!hv_nullness_predicate(c.ensures))
            return unknown("input_error", "cannot use a pointer as an integer result");
        for (int i = 0; i < c.count; ++i)
            if (!hv_nullness_predicate(c.requires_list[i]))
                return unknown("input_error",
                               "pointer premises must compare to zero for equality or disequality");
    }
    hv_split_plan plan = {0};
    if (!split_hint(q.hint, &c, &plan) || (plan.count && (q.induction || q.word || q.document)))
        return unknown("input_error",
                       "split expects one to four distinct scalar != premise numbers");
    if (!defined_guards(&q, p, &c))
        return unknown("definedness_unknown",
                       "cannot establish signed i32 subtraction without overflow");
    if (q.invariant && (!q.induction || !hv_parse_invariant(p, q.invariant, &spec)))
        return unknown("input_error", "invariant requires a counter loop and up to 8 comparisons "
                                      "using current and input names");
    if (q.start_line > 1) {
        int offset = q.start_line - 1;
        for (int i = 0; i < p->count; i++)
            p->blocks[i].line += offset;
        if (q.word)
            word.line += offset;
        if (q.ir)
            for (int i = 0; i < ir.count; i++)
                ir.steps[i].line += offset;
        if (q.induction) {
            spec.loop.guard_line += offset;
            spec.loop.update_line += offset;
            spec.loop.return_line += offset;
        }
    }
    hv_answer a;
    if (cert)
        a = q.document    ? hv_check_formula(p, q.formula, cert)
            : q.word      ? hv_check_word(p, &c, q.word, cert)
            : q.induction ? hv_check_loop(p, &c, q.induction, cert, &q.loop_detail)
                          : hv_check_certificate(p, &c, cert);
#ifdef CBM_VERIFY_REPLAY_ONLY
    else
        return unknown("input_error", "replay build requires a certificate");
#else
    else
        a = q.document    ? hv_solve_formula(p, q.formula, NULL)
            : q.word      ? hv_solve_word(p, &c, q.word, NULL)
            : q.induction ? hv_solve_loop(p, &c, q.induction, NULL, &q.loop_detail)
                          : hv_solve_split(p, &c, &plan);
#endif
    char *answer;
    if (a.verdict == HV_UNKNOWN)
        answer = unknown(failure_status(a.reason, cert != NULL), a.reason);
    else if (!a.certificate)
        answer = unknown("checker_error", "missing checked evidence");
    else
        answer = report(&q, p, &c, &a, detail, cert != NULL);
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    return answer;
}

static char *evaluate(source_claim q, const char *cert, bool detail) {
    if (strlen(q.source) > HV_SOURCE_BYTES)
        return unknown("budget_exhausted", "source exceeds 64 KiB");
    hv_program *p = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*p));
    if (!p)
        return NULL;
    char *answer = check_source(q, p, cert, detail);
    cbm_free(CBM_MEM_CLASS_OTHER, p);
    return answer;
}

/* Comparison checks both bodies against the same requirement. No caller-supplied
 * baseline verdict or inferred summary is accepted as evidence. */
static char *compare(source_claim q, const char *base, const hv_document *previous) {
    source_claim before = q;
    before.source = base;
    before.file = NULL;
    before.generation = NULL;
    before.store_generation = NULL;
    before.file_digest = NULL;
    before.start_line = 0;
    if (previous) {
        before.document = previous;
        before.language = previous->language;
        before.symbol = previous->symbol;
        before.pre = previous->pre;
        before.post = previous->post;
    }
    char *a = evaluate(before, NULL, false);
    char *b = evaluate(q, NULL, false);
    yyjson_doc *old = a ? yyjson_read(a, strlen(a), 0) : NULL;
    yyjson_doc *current = b ? yyjson_read(b, strlen(b), 0) : NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, a);
    cbm_free(CBM_MEM_CLASS_OTHER, b);
    yyjson_val *left = yyjson_doc_get_root(old), *right = yyjson_doc_get_root(current);
    const char *from = field(left, "verdict"), *to = field(right, "verdict");
    const char *change = "baseline_open";
    yyjson_val *lhs = yyjson_obj_get(left, "parameters"),
               *rhs = yyjson_obj_get(right, "parameters");
    if ((eq(from, "PROVEN") || eq(from, "DISPROVEN")) && !yyjson_is_arr(lhs))
        from = NULL;
    if ((eq(to, "PROVEN") || eq(to, "DISPROVEN")) && !yyjson_is_arr(rhs))
        to = NULL;
    if (lhs && rhs && !yyjson_equals(lhs, rhs))
        change = "signature_changed";
    else if (lhs && rhs &&
             (!eq(field(left, "profile"), field(right, "profile")) ||
              !eq(field(left, "assumption"), field(right, "assumption"))))
        change = "profile_changed";
    else if (eq(from, "PROVEN"))
        change = eq(to, "PROVEN") ? "preserved" : eq(to, "DISPROVEN") ? "regressed" : "lost_proof";
    else if (eq(from, "DISPROVEN"))
        change = eq(to, "PROVEN") ? "repaired" : eq(to, "DISPROVEN") ? "still_refuted" : "open";
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    yyjson_mut_doc_set_root(d, o);
    char *json = NULL;
    if (previous) {
        yyjson_mut_val *compatibility = yyjson_mut_obj_add_obj(d, o, "compatibility");
        const char *relation =
            compatibility ? hv_refine(previous, q.document, NULL, d, compatibility) : NULL;
        if (!relation)
            from = NULL;
        else if (!eq(relation, "compatible"))
            change = relation;
        else if (eq(to, "DISPROVEN") && !eq(previous->encoded, q.document->encoded))
            change = "candidate_refuted";
    }
    if (from && to && yyjson_mut_obj_add_str(d, o, "change", change) &&
        yyjson_mut_obj_add_val(d, o, "base", yyjson_val_mut_copy(d, left)) &&
        yyjson_mut_obj_add_val(d, o, "candidate", yyjson_val_mut_copy(d, right)))
        json = yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL);
    yyjson_mut_doc_free(d);
    yyjson_doc_free(old);
    yyjson_doc_free(current);
    return json;
}

typedef struct {
    hv_document definition, previous;
    hv_formula formula;
} contract_input;

static char *replay_relation(const contract_input *input, const char *cert) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    char *result = NULL;
    if (o && hv_refine(&input->previous, &input->definition, cert, d, o)) {
        yyjson_mut_doc_set_root(d, o);
        result = yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(d);
    return result;
}

static char *source_body(cbm_store_t *store, const char *project, yyjson_val *obj,
                         contract_input *input) {
    const char *action = field(obj, "action"), *cert = field(obj, "certificate");
    source_claim q = {.language = field(obj, "language"),
                      .symbol = field(obj, "symbol"),
                      .source = field(obj, "source"),
                      .file = field(obj, "file"),
                      .qn = field(obj, "qualified_name"),
                      .project = project,
                      .invariant = field(obj, "invariant"),
                      .hint = field(obj, "hint"),
                      .stdlib = field(obj, "assume_stdlib"),
                      .pre = field(obj, "requires"),
                      .post = field(obj, "ensures")};
    const char *expected = field(obj, "expected_generation");
    if (q.stdlib &&
        (!eq(q.stdlib, "minmax.v1") || input || q.invariant ||
         !(eq(q.language, "python") || eq(q.language, "typescript") || eq(q.language, "rust"))))
        return unknown(
            "input_error",
            "assume_stdlib minmax.v1 requires a Python, TypeScript or Rust scalar claim");
    if (expected && (!*expected || !q.file))
        return unknown("input_error", "expected_generation requires an indexed file");
    if (input) {
        hv_document *definition = &input->definition;
        if (q.pre || q.post || q.invariant || q.hint ||
            !hv_read_document(definition, field(obj, "contract"), q.file) ||
            (q.language && !eq(q.language, definition->language)) ||
            (q.symbol && !eq(q.symbol, definition->symbol)))
            return unknown("input_error",
                           "expected one schema 1 pure contract matching the subject");
        q.language = definition->language;
        q.symbol = definition->symbol;
        q.pre = definition->pre;
        q.post = definition->post;
        q.document = definition;
        q.formula = &input->formula;
    }
    const char *base = field(obj, "base_source");
    const char *prior = field(obj, "base_contract");
    if (prior) {
        if (!input || !hv_read_document(&input->previous, prior, NULL))
            return unknown("input_error", "base_contract requires a matching inline document");
        if (eq(action, "replay") && !q.source && !q.qn && !base)
            return replay_relation(input, cert);
        if (!eq(action, "compare"))
            return unknown("input_error",
                           "base_contract is only for comparisons or contract replay");
    }
    if (q.file && q.document && base && !prior)
        return unknown("input_error", "indexed comparisons require an inline base_contract");
    if (q.qn && (!q.file || base || !*q.qn))
        return unknown("input_error",
                       "qualified_name requires one indexed model, use a ledger for comparisons");
    if (!assumption(q.language) || !q.symbol || !*q.symbol || !q.post || !*q.post ||
        (q.file != NULL) == (q.source != NULL) || (q.file && (!project || !store)) ||
        (base != NULL) != eq(action, "compare"))
        return unknown("input_error", "select one source or indexed file, language, symbol and "
                                      "ensures; compare requires base_source");
    if (q.invariant && (!*q.invariant || strlen(q.invariant) > 4096))
        return unknown("input_error", "invariant must contain 1..4096 bytes");
    if (!q.pre)
        q.pre = "true";
    if (strlen(q.symbol) >= HV_NAME || strlen(q.pre) > 4096 ||
        strlen(q.post) > (q.document ? 4096U : 512U))
        return unknown("input_error", "symbol or contract too long");
    hv_snapshot capture = {0};
    if (q.file) {
        capture = hv_capture(store, project, q.file, q.symbol, q.qn);
        if (!capture.source)
            return unknown(capture.status, capture.reason);
        q.source = capture.source;
        q.generation = capture.generation;
        q.store_generation = capture.store_generation;
        q.start_line = capture.start_line;
        q.file_digest = capture.file_digest;
    }
    char *out = expected && !eq(expected, q.store_generation)
                    ? unknown("stale", "Store generation changed since discovery")
                : base ? compare(q, base, prior ? &input->previous : NULL)
                       : evaluate(q, cert, eq(action, "explain"));
    cbm_free(CBM_MEM_CLASS_OTHER, capture.source);
    cbm_free(CBM_MEM_CLASS_OTHER, capture.generation);
    return out;
}

static char *source_request(cbm_store_t *store, const char *project, yyjson_val *obj) {
    if (!field(obj, "contract"))
        return source_body(store, project, obj, NULL);
    contract_input *input = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*input));
    if (!input)
        return unknown("checker_error", "contract allocation failed");
    char *result = source_body(store, project, obj, input);
    cbm_free(CBM_MEM_CLASS_OTHER, input);
    return result;
}

static char *request(cbm_store_t *store, const char *project, yyjson_val *obj, const char *args,
                     hv_graph_batch *batch) {
    const char *action = field(obj, "action"), *cert = field(obj, "certificate");
    bool graph = field(obj, "rule") != NULL;
    if (!graph && !hv_graph_release(batch))
        return unknown("checker_error", "Failed to release graph snapshot");
    if (!same_field_set(obj, graph) || (field(obj, "format") && !eq(field(obj, "format"), "json")))
        return unknown("input_error", "expected unique string fields for one verification mode");
    if (eq(action, "capabilities")) {
        size_t expected = 1U + !!field(obj, "format") + !!field(obj, "project");
        if (yyjson_obj_size(obj) != expected)
            return unknown("input_error", "capabilities does not accept a claim");
        return cbm_mem_strdup(CBM_MEM_CLASS_OTHER, capabilities);
    }
#ifdef CBM_VERIFY_REPLAY_ONLY
    if (!eq(action, "replay") && !eq(action, "explain"))
        return unknown("input_error", "proof search unavailable in replay build");
#endif
    if (!eq(action, "check") && !eq(action, "replay") && !eq(action, "explain") &&
        !eq(action, "compare"))
        return unknown("input_error", "unknown verification action");
    if ((cert != NULL) != (eq(action, "replay") || eq(action, "explain")) ||
        (cert && (!*cert || strlen(cert) > HV_PUBLIC_CERT_BYTES)))
        return unknown("input_error",
                       "only replay and explain require a bounded nonempty certificate");
#ifndef CBM_VERIFY_REPLAY_ONLY
    if (field(obj, "manifest")) {
        const char *base = field(obj, "base_manifest");
        if (!eq(action, base ? "compare" : "check"))
            return unknown("input_error", "check needs one manifest and compare needs two");
        const char *error = NULL;
        char *out = hv_live_batch(store, project, field(obj, "manifest"), base,
                                  field(obj, "claim_id"), &error);
        return out ? out : unknown("input_error", error);
    }
#endif
    if (field(obj, "protocol")) {
        if (!eq(action, "check") && !eq(action, "replay"))
            return unknown("input_error", "protocol requires check or replay");
        return hv_protocol_check(field(obj, "protocol"), cert);
    }
    if (field(obj, "composition")) {
        if (!eq(action, "check") && !eq(action, "replay"))
            return unknown("input_error", "composition requires check or replay");
        return hv_compose(field(obj, "composition"), cert);
    }
    if (!graph)
        return source_request(store, project, obj);
    if (!project || !store || eq(action, "compare") || eq(action, "explain"))
        return unknown("input_error", "graph rules require a project and check or replay");
    return hv_graph_evaluate(store, project, args, batch);
}

char *cbm_verify(cbm_store_t *store, const char *project, const char *args) {
    return hv_verify_member(store, project, args, NULL);
}

char *hv_verify_member(cbm_store_t *store, const char *project, const char *args,
                       hv_graph_batch *batch) {
    if (!args || strlen(args) > 2 * HV_PUBLIC_CERT_BYTES)
        return unknown("input_error", "request size");
    yyjson_doc *doc = yyjson_read(args, strlen(args), 0);
    char *out = request(store, project, yyjson_doc_get_root(doc), args, batch);
    yyjson_doc_free(doc);
    return out;
}

static bool verification_error(yyjson_val *item) {
    const char *status = field(item, "status");
    return eq(status, "input_error") || eq(status, "checker_error") ||
           eq(status, "invalid_evidence");
}

int cbm_verify_exit_status(const char *result) {
    yyjson_doc *d = result ? yyjson_read(result, strlen(result), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(d);
    yyjson_val *out = yyjson_obj_get(root, "structuredContent");
    const char *change = field(out, "change");
    const char *verdict = field(change ? yyjson_obj_get(out, "candidate") : out, "verdict");
    bool error = verification_error(out) ||
                 verification_error(yyjson_obj_get(out, "compatibility")) ||
                 (change && (verification_error(yyjson_obj_get(out, "candidate")) ||
                             verification_error(yyjson_obj_get(out, "base"))));
    int rc = 3;
    if (!error && !yyjson_is_true(yyjson_obj_get(root, "isError"))) {
        if (yyjson_obj_get(out, "languages"))
            rc = 0;
        else if (yyjson_is_true(yyjson_obj_get(out, "ephemeral"))) {
            yyjson_val *code = yyjson_obj_get(out, "exit_code");
            if (yyjson_is_uint(code) && yyjson_get_uint(code) <= 2)
                rc = (int)yyjson_get_uint(code);
        } else if (eq(verdict, "DISPROVEN"))
            rc = 1;
        else if (change && !eq(change, "preserved") && !eq(change, "repaired"))
            rc = 2;
        else if (eq(verdict, "PROVEN"))
            rc = 0;
        else if (eq(verdict, "UNKNOWN"))
            rc = 2;
    }
    yyjson_doc_free(d);
    return rc;
}
