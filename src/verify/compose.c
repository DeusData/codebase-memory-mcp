/*
 * Explicit call model over immutable mathematical i32 values.
 *
 *     {P(x)} f(x) {Q(x,result)}       {R(x,y)} g(x,y) {S(x,y,result)}
 *                    P(x) and Q(x,y) imply each R_i(x,y)
 *     ----------------------------------------------------------------
 *            {P(x)} y = f(x); g(x,y) {S(x,y,result)}
 *
 * g is an explicit continuation or the code following an exact call to f.
 * In both cases the caller supplies the provider. No ABI or runtime dispatch
 * is inferred.
 */
#include "verify/compose.h"

#include "foundation/json_writer.h"
#include "foundation/sha256.h"
#include "verify/api.h"
#include "verify/kernel_internal.h"
#include <stdio.h>
#include <string.h>

enum {
    MODEL_BYTES = 4 * HV_SOURCE_BYTES,
    HEADER_BYTES = 4 + CBM_SHA256_HEX_LEN + 1,
    STAGES = 2,
    MAX_PROOFS = STAGES + HV_REQUIRES
};

typedef struct {
    hv_program program;
    hv_contract contract;
    const char *symbol, *pre, *post, *language;
} stage;

typedef struct {
    stage provider, consumer, bridge;
    const char *bind;
    char digest[CBM_SHA256_HEX_LEN + 1];
    const char *status;
    char reason[192];
    int total, checked, steps;
    bool direct;
    yyjson_val *arguments;
    int actuals[HV_PARAMS];
    char domain[4097];
    const char *failed;
    const char *replay;
    char *payload;
    const char *parts[MAX_PROOFS];
    hv_buffer generated;
} composition;

static bool reject(composition *m, const char *status, const char *reason) {
    m->status = status;
    snprintf(m->reason, sizeof(m->reason), "%s", reason);
    return false;
}

static const char *text_field(yyjson_val *obj, const char *key, size_t max) {
    yyjson_val *v = yyjson_obj_get(obj, key);
    const char *s = yyjson_get_str(v);
    size_t n = yyjson_get_len(v);
    return s && n && n <= max && strlen(s) == n ? s : NULL;
}

/* Cardinality and the presence of every required, uniquely named field
 * together exclude both duplicate keys and unrecognized extensions. */
static bool load_stage(composition *m, stage *s, yyjson_val *obj) {
    const char *language = text_field(obj, "language", 16);
    const char *source = text_field(obj, "source", HV_SOURCE_BYTES);
    bool has_pre = yyjson_obj_get(obj, "requires") != NULL;
    s->symbol = text_field(obj, "symbol", HV_NAME - 1);
    s->pre = has_pre ? text_field(obj, "requires", 4096) : "true";
    s->post = text_field(obj, "ensures", 512);
    if (!language || !source || !s->symbol || !s->pre || !s->post ||
        yyjson_obj_size(obj) != (has_pre ? 5u : 4u))
        return reject(m, "input_error",
                      "Expected language, source, symbol, ensures and optional requires");
    char reason[160] = {0};
    s->language = language;
    if (!hv_lower(language, source, strlen(source), s->symbol, &s->program, reason,
                  sizeof(reason))) {
        if (s != &m->consumer || strcmp(language, m->provider.language) ||
            !hv_lower_call(language, source, s->symbol, m->provider.symbol, m->bind, &s->program,
                           m->arguments ? m->actuals : NULL))
            return reject(m, "unsupported", reason);
        m->direct = true;
    }
    if (!hv_parse_contract(&s->program, s->pre, s->post, &s->contract, reason, sizeof(reason)))
        return reject(m, "input_error", reason);
    return true;
}

static bool load_model(composition *m, yyjson_val *root) {
    m->bind = text_field(root, "bind", HV_NAME - 1);
    m->arguments = yyjson_obj_get(root, "arguments");
    if (!m->bind || yyjson_obj_size(root) != (m->arguments ? 4u : 3u))
        return reject(m, "input_error", "Expected a provider, a consumer and a fresh bind name");
    if (!load_stage(m, &m->provider, yyjson_obj_get(root, "provider")) ||
        !load_stage(m, &m->consumer, yyjson_obj_get(root, "consumer")))
        return false;
    const hv_program *a = &m->provider.program, *b = &m->consumer.program;
    if (!strcmp(m->provider.symbol, m->consumer.symbol))
        return reject(m, "input_error", "Provider and consumer symbols must be distinct");
    if (b->params != a->params + 1 || strcmp(b->names[a->params], m->bind))
        return reject(m, "input_error", "Consumer must append exactly one parameter named by bind");
    if (m->arguments && (!m->direct || !yyjson_is_arr(m->arguments) ||
                         yyjson_arr_size(m->arguments) != (size_t)a->params))
        return reject(m, "input_error", "Expected one argument per direct-call parameter");
    for (int i = 0; i < a->params; i++) {
        if (m->arguments) {
            yyjson_val *arg = yyjson_arr_get(m->arguments, (size_t)i);
            if (!yyjson_equals_str(arg, b->names[m->actuals[i]]))
                return reject(m, "input_error", "Arguments must match the source call");
        } else {
            if (strcmp(a->names[i], b->names[i]) || !strcmp(a->names[i], m->bind))
                return reject(m, "input_error", "Shared parameter names and order must match");
            m->actuals[i] = i;
        }
    }
    if (m->provider.contract.count >= HV_REQUIRES)
        return reject(m, "unsupported", "Leave one provider premise slot for its postcondition");
    m->total = STAGES + m->consumer.contract.count;
    return true;
}

/* HC1.<sha256 of exact model bytes>.<provider>.<consumer>.<premise 0>...
 * A scalar HV1 term contains no dot. Split the exact required count before
 * checking any subgoal, so missing evidence can never select fresh search. */
static bool unpack(composition *m) {
    const char *s = m->replay;
    size_t n = strlen(s);
    if (n <= HEADER_BYTES || n > HV_PUBLIC_CERT_BYTES || strncmp(s, "HC1.", 4) ||
        s[HEADER_BYTES - 1] != '.')
        return reject(m, "invalid_evidence", "Malformed composition certificate");
    if (memcmp(s + 4, m->digest, CBM_SHA256_HEX_LEN))
        return reject(m, "stale", "Composition input bytes changed");
    m->payload = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, s + HEADER_BYTES);
    if (!m->payload)
        return reject(m, "unavailable", "Cannot allocate certificate payload");
    char *part = m->payload;
    for (int i = 0; i < m->total; i++) {
        char *end = strchr(part, '.');
        if (!*part || part == end || (end != NULL) != (i + 1 < m->total))
            return reject(m, "invalid_evidence", "Expected one proof per call obligation");
        m->parts[i] = part;
        if (end) {
            *end = '\0';
            part = end + 1;
        }
    }
    return true;
}

static bool append(hv_buffer *out, const char *s) {
    while (*s) {
        if (!hv_emit(out, *s++))
            return false;
    }
    return true;
}

/* Simultaneous substitution: provider variables are always resolved in
 * their original namespace. Only the result denotes the new local. */
static hv_term instantiate_term(const composition *m, hv_term t) {
    if (t.var == HV_RESULT)
        t.var = m->provider.program.params;
    else if (t.var >= 0)
        t.var = m->actuals[t.var];
    return t;
}

static const char *domain_term(const hv_program *p, hv_term term, char *literal) {
    if (term.var != HV_CONST)
        return p->names[term.var];
    snprintf(literal, 16, "%d", (int)term.value);
    return literal;
}

static bool prepare_bridge(composition *m) {
    static const char *const ops[] = {"==", "!=", "<", "<=", ">", ">="};
    hv_program *p = &m->bridge.program;
    p->params = m->consumer.program.params;
    memcpy(p->names, m->consumer.program.names, sizeof(p->names));
    p->count = 1;
    p->blocks[0].is_return = true;
    hv_contract *c = &m->bridge.contract;
    *c = m->provider.contract;
    c->requires_list[c->count++] = c->ensures;
    size_t used = 0;
    for (int i = 0; i < c->count; ++i) {
        hv_pred *fact = &c->requires_list[i];
        fact->left = instantiate_term(m, fact->left);
        fact->right = instantiate_term(m, fact->right);
        if (!m->arguments || i == c->count - 1)
            continue;
        char left[16], right[16];
        size_t available = sizeof(m->domain) - used;
        int n = snprintf(m->domain + used, available, "%s%s%s%s", i ? " && " : "",
                         domain_term(p, fact->left, left), ops[fact->op],
                         domain_term(p, fact->right, right));
        if (n < 0 || (size_t)n >= available)
            return reject(m, "unsupported", "Mapped input domain exceeds the contract limit");
        used += (size_t)n;
    }
    return true;
}

static const stage *obligation(composition *m, int i) {
    if (i == 0)
        return &m->provider;
    if (i == 1)
        return &m->consumer;
    /* To check L op R under P and Q, synthesize return L with post result op R. */
    hv_pred need = m->consumer.contract.requires_list[i - STAGES];
    m->bridge.program.blocks[0].result = need.left;
    need.left = (hv_term){.var = HV_RESULT};
    m->bridge.contract.ensures = need;
    return &m->bridge;
}

static bool check_one(composition *m, int i) {
    const stage *s = obligation(m, i);
    hv_answer a;
    if (m->replay)
        a = hv_check_certificate(&s->program, &s->contract, m->parts[i]);
#ifdef CBM_VERIFY_REPLAY_ONLY
    else
        return reject(m, "input_error", "replay build requires a certificate");
#else
    else
        a = hv_solve(&s->program, &s->contract, NULL);
#endif
    m->steps += a.steps;
    if (a.verdict != HV_PROVEN || !a.certificate) {
        cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
        m->failed = i == 0 ? "provider" : i == 1 ? "consumer" : "requires";
        if (m->replay)
            return reject(m, "invalid_evidence", "Invalid or incomplete subproof");
        /* A violated stage contract, or a countermodel to a summary
         * implication, need not describe any actual composed execution. */
        if (a.verdict == HV_DISPROVEN)
            return reject(m, "open",
                          i < STAGES ? "Stage contract failed"
                                     : "Provider summary does not establish consumer premise");
        return reject(m, "open", a.reason[0] ? a.reason : "Missing checked proof");
    }
    bool ok = m->replay || (hv_emit(&m->generated, '.') && append(&m->generated, a.certificate));
    cbm_free(CBM_MEM_CLASS_OTHER, a.certificate);
    if (!ok)
        return reject(m, "budget_exhausted", "Composition certificate unavailable within budget");
    m->checked++;
    return true;
}

static bool check_model(composition *m) {
    if (m->replay) {
        if (!unpack(m))
            return false;
    } else if (!append(&m->generated, "HC1.") || !append(&m->generated, m->digest))
        return reject(m, "unavailable", "Cannot allocate composition certificate");
    if (!prepare_bridge(m))
        return false;
    for (int i = 0; i < m->total; i++)
        if (!check_one(m, i))
            return false;
    return true;
}

static bool describe_success(yyjson_mut_doc *d, yyjson_mut_val *o, const composition *m) {
    return yyjson_mut_obj_add_str(d, o, "provider", m->provider.symbol) &&
           yyjson_mut_obj_add_str(d, o, "consumer", m->consumer.symbol) &&
           yyjson_mut_obj_add_str(d, o, "bind", m->bind) &&
           yyjson_mut_obj_add_str(d, o, "requires", m->domain[0] ? m->domain : m->provider.pre) &&
           yyjson_mut_obj_add_str(d, o, "ensures", m->consumer.post) &&
           yyjson_mut_obj_add_str(d, o, "binding", m->digest) &&
           yyjson_mut_obj_add_str(d, o, "certificate", m->replay ? m->replay : m->generated.data);
}

static char *report(const composition *m, bool proven) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    if (!d)
        return NULL;
    yyjson_mut_val *o = yyjson_mut_obj(d);
    const char *scope = "Explicit pure i32 call model. Shared arguments retain their values. "
                        "No source linking or ABI claim.";
    if (m->direct)
        scope =
            "Pure i32 direct call. The name resolves to the supplied provider. Its precondition "
            "is the input domain. Consumer premises apply after the call. No ABI or runtime "
            "linkage claim.";
    char *result = NULL;
    if (o && yyjson_mut_obj_add_str(d, o, "subject", "model") &&
        yyjson_mut_obj_add_str(d, o, "profile", "composition.v1") &&
        yyjson_mut_obj_add_str(d, o, "scope", scope) &&
        yyjson_mut_obj_add_str(d, o, "verdict", proven ? "PROVEN" : "UNKNOWN") &&
        yyjson_mut_obj_add_str(d, o, "status", proven ? "current" : m->status) &&
        yyjson_mut_obj_add_str(d, o, "evidence", proven ? "proof" : "none") &&
        yyjson_mut_obj_add_str(
            d, o, "reason", proven ? "Checked both contracts and every call premise" : m->reason) &&
        yyjson_mut_obj_add_int(d, o, "obligations", m->total) &&
        yyjson_mut_obj_add_int(d, o, "checked", m->checked) &&
        yyjson_mut_obj_add_int(d, o, "steps", m->steps) &&
        yyjson_mut_obj_add_bool(d, o, "replay", m->replay != NULL) &&
        (!m->failed || yyjson_mut_obj_add_str(d, o, "failed_obligation", m->failed)) &&
        (!m->failed || m->checked < STAGES ||
         yyjson_mut_obj_add_int(d, o, "requires_index", m->checked - STAGES)) &&
        (!proven || describe_success(d, o, m))) {
        yyjson_mut_doc_set_root(d, o);
        result = yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(d);
    return result;
}

char *hv_compose(const char *model_json, const char *replay) {
    composition *m = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*m));
    if (!m)
        return NULL;
    m->replay = replay;
    size_t n = model_json ? strlen(model_json) : 0;
    yyjson_doc *doc = n && n <= MODEL_BYTES ? yyjson_read(model_json, n, 0) : NULL;
    bool proven = false;
    if (!doc)
        reject(m, n > MODEL_BYTES ? "budget_exhausted" : "input_error",
               "Expected a JSON model of at most 256 KiB");
    else if (load_model(m, yyjson_doc_get_root(doc))) {
        cbm_sha256_hex(model_json, n, m->digest);
        proven = check_model(m);
    }
    char *response = report(m, proven);
    cbm_free(CBM_MEM_CLASS_OTHER, m->payload);
    cbm_free(CBM_MEM_CLASS_OTHER, m->generated.data);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, m);
    return response;
}
