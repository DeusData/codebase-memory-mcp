/* HR1. A pure acyclic contract B can replace A if every legal A input is
 * legal for B, and every allowed B result on those inputs satisfies A.
 * Quantify over an independent i32 result. No body facts enter this rule. */
#include "refine.h"
#include "formula.h"
#include "kernel_internal.h"
#include "api.h"
#include "foundation/mem_core.h"
#include "foundation/sha256.h"
#include <stdio.h>
#include <string.h>

typedef struct {
    hv_program inputs;
    hv_formula original, opposite, goal;
    hv_answer pre, post;
    char binding[65];
    char *parts;
} refinement;

static bool product(hv_dnf *out, const hv_dnf *a, const hv_dnf *b) {
    out->count = 0;
    for (int i = 0; i < a->count; i++) {
        const hv_clause *x = &a->clauses[i];
        for (int j = 0; j < b->count; j++) {
            const hv_clause *y = &b->clauses[j];
            if (out->count == HV_CLAUSES || x->count + y->count > HV_REQUIRES)
                return false;
            hv_clause *target = &out->clauses[out->count++];
            target->count = x->count + y->count;
            memcpy(target->atoms, x->atoms, (size_t)x->count * sizeof(hv_pred));
            memcpy(target->atoms + x->count, y->atoms, (size_t)y->count * sizeof(hv_pred));
        }
    }
    return true;
}

static void bind_pair(refinement *m, const hv_document *a, const hv_document *b) {
    cbm_sha256_ctx ctx;
    cbm_sha256_init(&ctx);
    cbm_sha256_update(&ctx, "HR1", 4);
    cbm_sha256_update(&ctx, a->encoded, strlen(a->encoded) + 1);
    cbm_sha256_update(&ctx, b->encoded, strlen(b->encoded) + 1);
    uint8_t bytes[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&ctx, bytes);
    cbm_sha256_hex(bytes, sizeof(bytes), m->binding);
}

static hv_answer check(const hv_program *p, const hv_formula *f, const char *cert) {
    if (cert)
        return hv_check_formula(p, f, cert);
#ifdef CBM_VERIFY_REPLAY_ONLY
    hv_buffer empty = {0};
    return hv_unknown(&empty, "replay requires evidence");
#else
    return hv_solve_formula(p, f, NULL);
#endif
}

static const char *prepare(refinement *m, const hv_document *a, const hv_document *b) {
    if (strcmp(a->id, b->id) || strcmp(a->symbol, b->symbol) || strcmp(a->profile, b->profile) ||
        strcmp(a->signature, b->signature) || a->params < 0 || a->params > HV_PARAMS ||
        a->params != b->params)
        return "subject_mismatch";
    if (a->total && !b->total)
        return "termination_weakened";
    hv_program *p = &m->inputs;
    p->params = a->params;
    for (int i = 0; i < p->params; i++)
        memcpy(p->names[i], a->names[i], HV_NAME);
    if (!hv_document_matches(a, p) || !hv_document_matches(b, p))
        return "subject_mismatch";
    if (p->params == HV_PARAMS)
        return "result_slot_unavailable";
    char reason[128] = {0};
    if (!hv_parse_formula(p, a->pre, a->post, &m->original, reason, sizeof(reason)) ||
        !hv_complement_formula(p, b->pre, b->post, &m->opposite, reason, sizeof(reason)))
        return strstr(reason, "allocation") ? "checker_error" : "normalization_open";
    /* The synthetic function returns an arbitrary fresh argument. No user
     * expression can mention this name, bound after both parses. */
    memcpy(p->names[p->params], "$return", sizeof("$return"));
    p->count = 1;
    p->blocks[0] = (hv_block){.is_return = true, .line = 1, .result = {.var = p->params}};
    ++p->params;
    m->goal.pre = m->original.pre;
    return NULL;
}

/* Use the positive new guarantee as a premise, renaming result to
 * the independent input. HF1 requires a feasible assignment to this whole
 * context, so an impossible new guarantee cannot pass vacuously. */
static bool post_goal(refinement *m) {
    if (!product(&m->goal.pre, &m->original.pre, &m->opposite.bad))
        return false;
    for (int i = 0; i < m->goal.pre.count; i++) {
        hv_clause *clause = &m->goal.pre.clauses[i];
        for (int j = 0; j < clause->count; j++) {
            hv_pred *a = &clause->atoms[j];
            if (a->left.var == HV_RESULT)
                a->left.var = m->inputs.params - 1;
            if (a->right.var == HV_RESULT)
                a->right.var = m->inputs.params - 1;
        }
    }
    m->goal.bad = m->original.bad;
    return true;
}

static const char *unresolved(const hv_answer *a, const char *cert, const char *status) {
    if (strstr(a->reason, "allocation"))
        return "checker_error";
    return cert ? "invalid_evidence" : status;
}

static const char *decide(refinement *m, const hv_document *a, const hv_document *b,
                          const char *cert) {
    bind_pair(m, a, b);
    const char *first = NULL, *second = NULL;
    if (cert) {
        if (strncmp(cert, "HR1.", 4) || strncmp(cert + 4, m->binding, 64) || cert[68] != '.')
            return "stale";
        m->parts = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, cert + 69);
        if (!m->parts)
            return "checker_error";
        char *dot = strchr(m->parts, '.');
        if (!dot || dot == m->parts || !dot[1] || strchr(dot + 1, '.'))
            return "invalid_evidence";
        *dot = 0;
        first = m->parts;
        second = dot + 1;
    }
    const char *err = prepare(m, a, b);
    if (err)
        return cert && strcmp(err, "checker_error") ? "invalid_evidence" : err;
    m->goal.bad = m->opposite.pre;
    m->pre = check(&m->inputs, &m->goal, first);
    if (m->pre.verdict == HV_UNKNOWN)
        return unresolved(&m->pre, cert, "precondition_open");
    if (m->pre.verdict == HV_DISPROVEN) {
        if (cert && strcmp(second, "-"))
            return "invalid_evidence";
        return "stronger_precondition";
    }
    if (!post_goal(m))
        return cert ? "invalid_evidence" : "normalization_open";
    m->post = check(&m->inputs, &m->goal, second);
    if (m->post.verdict == HV_UNKNOWN)
        return unresolved(&m->post, cert, "postcondition_open");
    return m->post.verdict == HV_PROVEN ? "compatible" : "weaker_postcondition";
}

static bool witness(yyjson_mut_doc *d, yyjson_mut_val *o, const refinement *m) {
    bool pre = m->pre.verdict == HV_DISPROVEN;
    const hv_answer *a = pre ? &m->pre : &m->post;
    yyjson_mut_val *example = yyjson_mut_obj_add_obj(d, o, "countermodel");
    if (!example)
        return false;
    yyjson_mut_val *values = yyjson_mut_obj_add_obj(d, example, "inputs");
    if (!values)
        return false;
    for (int i = 0; i < m->inputs.params - 1; i++)
        if (!yyjson_mut_obj_add(values, yyjson_mut_strcpy(d, m->inputs.names[i]),
                                yyjson_mut_sint(d, a->inputs[i])))
            return false;
    return pre || yyjson_mut_obj_add_int(d, example, "allowed_result", a->result);
}

static bool emit(yyjson_mut_doc *d, yyjson_mut_val *o, const refinement *m, const char *change,
                 bool replay) {
    bool proved = !strcmp(change, "compatible");
    bool refuted =
        !strcmp(change, "stronger_precondition") || !strcmp(change, "weaker_postcondition");
    bool current = proved || refuted;
    const char *status = current                            ? "current"
                         : replay                           ? change
                         : !strcmp(change, "checker_error") ? change
                                                            : "open";
    if (!yyjson_mut_obj_add_str(d, o, "subject", "contract") ||
        !yyjson_mut_obj_add_str(d, o, "verdict",
                                proved    ? "PROVEN"
                                : refuted ? "DISPROVEN"
                                          : "UNKNOWN") ||
        !yyjson_mut_obj_add_str(d, o, "status", status) ||
        !yyjson_mut_obj_add_str(d, o, "reason", change) ||
        !yyjson_mut_obj_add_str(d, o, "evidence",
                                proved    ? "proof"
                                : refuted ? "witness"
                                          : "none") ||
        !yyjson_mut_obj_add_bool(d, o, "replay", replay))
        return false;
    if (!current)
        return true;
    const char *pre = m->pre.certificate, *post = m->post.certificate ? m->post.certificate : "-";
    size_t size = 71 + strlen(pre) + strlen(post);
    char *value = cbm_alloc(CBM_MEM_CLASS_OTHER, size);
    if (!value)
        return false;
    int n = snprintf(value, size, "HR1.%s.%s.%s", m->binding, pre, post);
    bool ok = n > 0 && (size_t)n + 1 == size &&
              yyjson_mut_obj_add_strcpy(d, o, "certificate", value) &&
              yyjson_mut_obj_add_int(d, o, "steps", m->pre.steps + m->post.steps) &&
              (!refuted || witness(d, o, m));
    cbm_free(CBM_MEM_CLASS_OTHER, value);
    return ok;
}

const char *hv_refine(const hv_document *base, const hv_document *candidate, const char *cert,
                      yyjson_mut_doc *d, yyjson_mut_val *o) {
    if (!base || !candidate || !base->encoded || !candidate->encoded || !d || !o)
        return NULL;
    refinement *m = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*m));
    if (!m)
        return NULL;
    const char *change = decide(m, base, candidate, cert);
    if (m->pre.certificate &&
        71 + strlen(m->pre.certificate) + (m->post.certificate ? strlen(m->post.certificate) : 1) >
            HV_PUBLIC_CERT_BYTES)
        change = cert ? "invalid_evidence" : "certificate_budget_exceeded";
    if (!emit(d, o, m, change, cert != NULL))
        change = NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, m->pre.certificate);
    cbm_free(CBM_MEM_CLASS_OTHER, m->post.certificate);
    cbm_free(CBM_MEM_CLASS_OTHER, m->parts);
    cbm_free(CBM_MEM_CLASS_OTHER, m);
    return change;
}
