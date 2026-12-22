#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/api.h"
#include "mcp/mcp.h"
#include "verify/ledger.h"
#include "verify/refine.h"
#include "test_helpers.h"
#include <yyjson/yyjson.h>

#define SUBJECT                                                                        \
    "\"subject\":{\"language\":\"c\",\"symbol\":\"f\",\"signature\":\"int(int,int)\"," \
    "\"parameters\":[\"x\",\"cap\"]}"
#define HEADER                                      \
    "{\"schema\":1,\"id\":\"clamp.bound\"," SUBJECT \
    ",\"profile\":\"c.i32.pure.v1\",\"termination\":\"total\",\"writes\":[],"
#define LIMIT "int f(int x,int cap){if(x>cap)return cap;return x;}"
#define GOOD                                                                                      \
    HEADER "\"requires\":[\"true\"],\"ensures\":[\"result <= old(cap)\",\"result == x || result " \
           "== cap\",\"!(x > cap) => result == x\"]}"
#define REGRESSION HEADER "\"requires\":[\"x != cap || x == 0\"],\"ensures\":[\"result == x\"]}"

static char *request(const char *contract, const char *source, const char *key, const char *extra) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    yyjson_mut_doc_set_root(d, o);
    bool ok = yyjson_mut_obj_add_str(d, o, "action", "check") &&
              yyjson_mut_obj_add_str(d, o, "contract", contract) &&
              yyjson_mut_obj_add_str(d, o, "source", source) &&
              (!key || yyjson_mut_obj_add_str(d, o, key, extra));
    char *args = ok ? yyjson_mut_write(d, 0, NULL) : NULL;
    yyjson_mut_doc_free(d);
    return args;
}

static bool check(const char *doc, const char *source, const char *key, const char *extra,
                  const char *field, const char *value) {
    char *args = request(doc, source, key, extra);
    char *raw = args ? cbm_verify(NULL, NULL, args) : NULL;
    yyjson_doc *result = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    bool ok = yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(result), field), value);
    if (!ok)
        printf("wanted %s = %s, got %.320s\n", field, value, raw ? raw : "none");
    yyjson_doc_free(result);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    free(args);
    return ok;
}

TEST(document_boolean_contract) {
    ASSERT(check(GOOD, LIMIT, NULL, NULL, "verdict", "PROVEN"));
    ASSERT(check(GOOD, "int f(int x,int cap){int v=x;if(x>cap){v=cap;}return v;}", NULL, NULL,
                 "claim_id", "clamp.bound"));
    ASSERT(check(REGRESSION, LIMIT, NULL, NULL, "verdict", "DISPROVEN"));
    ASSERT(check(HEADER "\"requires\":[\"x == cap\",\"x != cap\"],\"ensures\":[\"result == x\"]}",
                 LIMIT, NULL, NULL, "status", "open"));
    ASSERT(check(
        HEADER
        "\"requires\":[\"(x >= 0 && cap >= 0) || x == cap\"],\"ensures\":[\"result <= cap\"]}",
        "int f(int x,int cap){if(x-cap>0)return cap;return x;}", NULL, NULL, "verdict", "PROVEN"));
    ASSERT(check(
        HEADER "\"requires\":[\"(x >= 0 && cap >= 0) || x < 0\"],\"ensures\":[\"result <= cap\"]}",
        "int f(int x,int cap){if(x-cap>0)return cap;return x;}", NULL, NULL, "status",
        "definedness_unknown"));
    PASS();
}

TEST(document_rejects_mixing_and_drift) {
    ASSERT(check(GOOD, LIMIT, "ensures", "result == x", "status", "input_error"));
    ASSERT(check(GOOD, LIMIT, "requires", "true", "status", "input_error"));
    ASSERT(check(GOOD, LIMIT, "symbol", "g", "status", "input_error"));
    ASSERT(check(GOOD, LIMIT, "language", "rust", "status", "input_error"));
    ASSERT(check(GOOD, "int f(int cap,int x){return x;}", NULL, NULL, "status", "input_error"));
    ASSERT(
        check(GOOD, "int f(int x,int cap,int y){return x;}", NULL, NULL, "status", "input_error"));
    const char *bad[] = {
        HEADER "\"requires\":[],\"ensures\":[\"result == x\"]}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x) || (false\",\"true\"]}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x\"],\"extra\":true}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x\"],\"writes\":[\"heap\"]}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x\"],\"id\":\"b\"}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x\\u0000 && false\"]}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == x\"],\"schema\":2}",
        HEADER "\"requires\":[\"true\"],\"ensures\":[\"x == x\"]}"};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); i++)
        ASSERT(check(bad[i], LIMIT, NULL, NULL, "status", "input_error"));
    PASS();
}

static bool run_contract(const char *path, const char *run, const char *spec, int expected,
                         const char *text) {
    char *args = request(spec, LIMIT, NULL, NULL);
    if (!args)
        return false;
    char manifest[4096];
    snprintf(manifest, sizeof(manifest), "{%s,\"claims\":[{\"id\":\"bound\",\"request\":%s}]}", run,
             args);
    free(args);
    int status;
    char *result = hv_ledger_run(path, manifest, NULL, NULL, &status);
    bool ok = result && status == expected && strstr(result, text);
    if (!ok)
        printf("status %d: %.300s\n", status, result ? result : "none");
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

TEST(document_ledger_drift) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *path = TH_PATH(dir, "contract.db");
    const char *weaker = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result <= cap\"]}";
    ASSERT(run_contract(path, "\"run\":\"base\"", GOOD, 0, "\"eligible\":1"));
    ASSERT(run_contract(path, "\"run\":\"warm\",\"base\":\"base\"", GOOD, 0,
                        "\"replay_successes\":1"));
    ASSERT(run_contract(path, "\"run\":\"weaker\",\"base\":\"base\"", weaker, 2,
                        "\"policy_drift\":1"));
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(document_language_profiles) {
    const char *cases[][3] = {
        {"c", "int(int,int)", LIMIT},
        {"python", "int(int,int)",
         "def f(x, cap):\n    if x > cap:\n        return cap\n    return x\n"},
        {"typescript", "number(number,number)",
         "function f(x:number,cap:number){if(x>cap)return cap;return x;}"},
        {"rust", "i32(i32,i32)", "fn f(x:i32,cap:i32)->i32{if x>cap {return cap;} x}"}};
    for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); i++) {
        char doc[1024];
        snprintf(
            doc, sizeof(doc),
            "{\"schema\":1,\"id\":\"clamp.bound\",\"subject\":{\"language\":\"%s\",\"symbol\":"
            "\"f\",\"signature\":\"%s\"},\"profile\":\"%s.i32.pure.v1\",\"termination\":"
            "\"partial\",\"writes\":[],\"requires\":[\"x < cap || x >= cap\"],\"ensures\":[\"x < "
            "cap => result == x\",\"x >= cap => result == old(cap)\"]}",
            cases[i][0], cases[i][1], cases[i][0]);
        ASSERT(check(doc, cases[i][2], NULL, NULL, "verdict", "PROVEN"));
    }
    PASS();
}

static bool compare_specs(const char *old, const char *candidate, const char *change, int code) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    yyjson_mut_doc_set_root(d, o);
    bool ok = yyjson_mut_obj_add_str(d, o, "action", "compare") &&
              yyjson_mut_obj_add_str(d, o, "source", LIMIT) &&
              yyjson_mut_obj_add_str(d, o, "base_source", LIMIT) &&
              yyjson_mut_obj_add_str(d, o, "contract", candidate) &&
              yyjson_mut_obj_add_str(d, o, "base_contract", old);
    char *args = ok ? yyjson_mut_write(d, 0, NULL) : NULL;
    yyjson_mut_doc_free(d);
    cbm_mcp_server_t *srv = cbm_mcp_server_new(NULL);
    char *response = srv && args ? cbm_mcp_handle_tool(srv, "verify", args) : NULL;
    yyjson_doc *result = response ? yyjson_read(response, strlen(response), 0) : NULL;
    yyjson_val *out = yyjson_obj_get(yyjson_doc_get_root(result), "structuredContent");
    ok = out && yyjson_equals_str(yyjson_obj_get(out, "change"), change) &&
         cbm_verify_exit_status(response) == code &&
         yyjson_is_obj(yyjson_obj_get(out, "compatibility"));
    if (!ok)
        printf("wanted %s with exit %d, got %.300s\n", change, code, response ? response : "none");
    yyjson_doc_free(result);
    free(response);
    free(args);
    cbm_mcp_server_free(srv);
    return ok;
}

TEST(document_compares_stronger_and_weaker_contracts) {
    const char *less = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result <= cap\"]}";
    const char *narrow = HEADER "\"requires\":[\"x < 0\"],\"ensures\":[\"result <= cap\"]}";
    const char *same = HEADER "\"requires\":[\"true\"],\"ensures\":[\"!(result > old(cap))\"]}";
    ASSERT(compare_specs(GOOD, less, "weaker_postcondition", 2));
    ASSERT(compare_specs(less, narrow, "stronger_precondition", 2));
    ASSERT(compare_specs(narrow, less, "preserved", 0));
    ASSERT(compare_specs(less, GOOD, "preserved", 0));
    ASSERT(compare_specs(less, same, "preserved", 0));
    PASS();
}

TEST(document_stronger_claim_is_not_a_body_regression) {
    const char *less = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result <= cap\"]}";
    const char *strict = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result < cap\"]}";
    ASSERT(compare_specs(less, strict, "candidate_refuted", 1));
    PASS();
}

TEST(document_rejects_empty_post_model) {
    const char *never = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result < result\"]}";
    ASSERT(compare_specs(GOOD, never, "postcondition_open", 1));
    PASS();
}

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
TEST(document_replay_allocation_error) {
    hv_document spec;
    ASSERT(hv_read_document(&spec, GOOD, NULL));
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    ASSERT_NOT_NULL(o);
    const char *change = hv_refine(&spec, &spec, NULL, d, o);
    ASSERT(change && !strcmp(change, "compatible"));
    const char *cert = yyjson_mut_get_str(yyjson_mut_obj_get(o, "certificate"));
    ASSERT_NOT_NULL(cert);
    yyjson_mut_val *out = yyjson_mut_obj(d);
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_OTHER);
    change = hv_refine(&spec, &spec, cert, d, out);
    bool injected = cbm_mem_test_reset_realloc_failure();
    bool ok = change && !strcmp(change, "checker_error") && !yyjson_mut_obj_get(out, "certificate");
    yyjson_mut_doc_free(d);
    ASSERT(injected);
    ASSERT(ok);
    PASS();
}
#endif

TEST(document_totality_even_for_witnesses) {
    const char *src = "int f(int x,int cap){if(x==0)return 1;return x+1;}";
    const char *full = HEADER "\"requires\":[\"true\"],\"ensures\":[\"result == 0\"]}";
    const char *safe = HEADER "\"requires\":[\"x < 2147483647\"],\"ensures\":[\"result == 0\"]}";
    ASSERT(check(full, src, NULL, NULL, "status", "definedness_unknown"));
    ASSERT(check(safe, src, NULL, NULL, "verdict", "DISPROVEN"));
    PASS();
}

TEST(document_branch_safety) {
    const char *input = "int f(int x,int cap){if(x-cap>0)return cap;return x;}";
    ASSERT(check(HEADER "\"requires\":[\"(x>=0 && cap>=0) || (x<0 && x>=0)\"],"
                        "\"ensures\":[\"result<=cap\"]}",
                 input, NULL, NULL, "verdict", "PROVEN"));
    ASSERT(check(HEADER "\"requires\":[\"x<0 && x>=0\"],\"ensures\":[\"result<=cap\"]}", input,
                 NULL, NULL, "status", "open"));
    ASSERT(check(GOOD,
                 "int f(int x,int cap){if(x>=0&&cap>=0&&x-cap>0)return cap;"
                 "if(x>cap)return cap;return x;}",
                 NULL, NULL, "verdict", "PROVEN"));
    ASSERT(check(GOOD,
                 "int f(int x,int cap){if(x-cap>0&&x>=0&&cap>=0)return cap;"
                 "if(x>cap)return cap;return x;}",
                 NULL, NULL, "status", "definedness_unknown"));
    PASS();
}

SUITE(verify_document) {
    RUN_TEST(document_branch_safety);
    RUN_TEST(document_totality_even_for_witnesses);

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
    RUN_TEST(document_replay_allocation_error);
#endif
    RUN_TEST(document_rejects_empty_post_model);
    RUN_TEST(document_stronger_claim_is_not_a_body_regression);

    RUN_TEST(document_compares_stronger_and_weaker_contracts);

    RUN_TEST(document_ledger_drift);
    RUN_TEST(document_language_profiles);

    RUN_TEST(document_boolean_contract);
    RUN_TEST(document_rejects_mixing_and_drift);
}
