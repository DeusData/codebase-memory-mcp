#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/compose.h"
#include <yyjson/yyjson.h>

/* Same statement in two different pairs of languages. Provider and consumer
 * agree on x. The consumer's y is the fresh return slot of the provider. */
#define C_STAGE                                                                          \
    "{\"language\":\"c\",\"symbol\":\"lift\",\"source\":\"int lift(int x){return x;}\"," \
    "\"requires\":\"x >= 0\",\"ensures\":\"result >= x\"}"
#define PY_STAGE                                                                            \
    "{\"language\":\"python\",\"symbol\":\"pick\",\"source\":\"def pick(x, y): return y\"," \
    "\"requires\":\"y >= x && y >= 0 && x >= 0\",\"ensures\":\"result >= x\"}"
#define PAIR "{\"provider\":" C_STAGE ",\"consumer\":" PY_STAGE ",\"bind\":\"y\"}"

static const char other_pair[] =
    "{\"provider\":{\"language\":\"rust\",\"symbol\":\"lift\","
    "\"source\":\"fn lift(x:i32) -> i32 {x}\",\"requires\":\"x >= 0\",\"ensures\":\"result >= x\"},"
    "\"consumer\":{\"language\":\"typescript\",\"symbol\":\"pick\","
    "\"source\":\"function pick(x:number, y:number){return y}\","
    "\"requires\":\"y >= x && y >= 0 && x >= 0\",\"ensures\":\"result >= x\"},\"bind\":\"y\"}";

static yyjson_doc *composition(const char *model, const char *replay) {
    char *result = hv_compose(model, replay);
    yyjson_doc *doc = result ? yyjson_read(result, strlen(result), 0) : NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return doc;
}

static bool unanswered(const char *model, const char *cert, const char *key, const char *reason) {
    yyjson_doc *doc = composition(model, cert);
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool ok = yyjson_equals_str(yyjson_obj_get(root, "verdict"), "UNKNOWN") &&
              yyjson_equals_str(yyjson_obj_get(root, key), reason) &&
              !yyjson_obj_get(root, "witness") && !yyjson_obj_get(root, "certificate");
    yyjson_doc_free(doc);
    return ok;
}

TEST(compose_replay_four_languages) {
    const char *fixtures[] = {PAIR, other_pair};
    for (size_t i = 0; i < 2; ++i) {
        yyjson_doc *doc = composition(fixtures[i], NULL);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN"));
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "subject"), "model"));
        ASSERT_EQ(yyjson_get_int(yyjson_obj_get(root, "checked")), 5);
        const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        ASSERT(cert && !strncmp(cert, "HC1.", 4));
        yyjson_doc *again = composition(fixtures[i], cert);
        yyjson_val *checked = yyjson_doc_get_root(again);
        ASSERT(yyjson_is_true(yyjson_obj_get(checked, "replay")));
        ASSERT(yyjson_equals_str(yyjson_obj_get(checked, "verdict"), "PROVEN"));
        ASSERT(yyjson_equals_str(yyjson_obj_get(checked, "certificate"), cert));
        ASSERT(unanswered(fixtures[1 - i], cert, "status", "stale"));
        yyjson_doc_free(again);
        yyjson_doc_free(doc);
    }
    PASS();
}

TEST(compose_rejects_proof_edits) {
    yyjson_doc *doc = composition(PAIR, NULL);
    const char *cert = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "certificate"));
    ASSERT_NOT_NULL(cert);
    size_t n = strlen(cert);
    char *copy = cbm_alloc(CBM_MEM_CLASS_OTHER, n + 3);
    ASSERT_NOT_NULL(copy);
    memcpy(copy, cert, n + 1);
    /* Corrupt each individual proof, with a matching model digest. */
    int count = 0;
    for (char *part = strstr(copy, ".HV1"); part; part = strstr(part + 1, ".HV1")) {
        part[1] = '!';
        ASSERT(unanswered(PAIR, copy, "status", "invalid_evidence"));
        part[1] = 'H';
        count++;
    }
    ASSERT_EQ(count, 5);
    char *last = strrchr(copy, '.');
    ASSERT_NOT_NULL(last);
    *last = '\0';
    ASSERT(unanswered(PAIR, copy, "status", "invalid_evidence"));
    *last = '.';
    memcpy(copy + n, ".x", 3);
    ASSERT(unanswered(PAIR, copy, "status", "invalid_evidence"));
    ASSERT(unanswered(PAIR " ", cert, "status", "stale"));
    cbm_free(CBM_MEM_CLASS_OTHER, copy);
    yyjson_doc_free(doc);
    PASS();
}

TEST(compose_missing_implication_is_not_refutation) {
    /* Actual identity calls satisfy y == x, but the provider promises only
     * y >= x. A model with y > x cannot refute the actual composition. */
    const char model[] =
        "{\"provider\":" C_STAGE ",\"consumer\":{"
        "\"language\":\"python\",\"symbol\":\"pick\",\"source\":\"def pick(x,y): return y\","
        "\"requires\":\"y >= x && y == x\",\"ensures\":\"result == x\"},\"bind\":\"y\"}";
    ASSERT(unanswered(model, NULL, "failed_obligation", "requires"));
    yyjson_doc *doc = composition(model, NULL);
    yyjson_val *root = yyjson_doc_get_root(doc);
    ASSERT_EQ(yyjson_get_int(yyjson_obj_get(root, "requires_index")), 1);
    yyjson_doc_free(doc);
    PASS();
}

TEST(compose_right_operand_and_no_premise) {
    const char *models[] = {
        "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\","
        "\"source\":\"int lift(int x){if(x<0)return 0;return x;}\",\"ensures\":\"x <= result\"},"
        "\"consumer\":{\"language\":\"rust\",\"symbol\":\"pick\","
        "\"source\":\"fn pick(x:i32, y:i32)->i32{y}\",\"requires\":\"x <= y\","
        "\"ensures\":\"result >= x\"},\"bind\":\"y\"}",
        "{\"provider\":{\"language\":\"python\",\"symbol\":\"zero\","
        "\"source\":\"def zero(): return 0\",\"ensures\":\"result == 0\"},"
        "\"consumer\":{\"language\":\"c\",\"symbol\":\"pick\","
        "\"source\":\"int pick(int y){return y;}\",\"ensures\":\"result == y\"},\"bind\":\"y\"}"};
    for (int i = 0; i < 2; i++) {
        yyjson_doc *doc = composition(models[i], NULL);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN"));
        ASSERT_EQ(yyjson_get_int(yyjson_obj_get(root, "checked")), 3 - i);
        const char *proof = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        ASSERT_NOT_NULL(proof);
        yyjson_doc *again = composition(models[i], proof);
        ASSERT(yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(again), "verdict"), "PROVEN"));
        yyjson_doc_free(again);
        yyjson_doc_free(doc);
    }
    PASS();
}

TEST(compose_checks_both_contracts) {
    const char changed[] =
        "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\","
        "\"source\":\"int lift(int x){return -1;}\",\"ensures\":\"result >= x\"},"
        "\"consumer\":" PY_STAGE ",\"bind\":\"y\"}";
    const char impossible[] =
        "{\"provider\":" C_STAGE ",\"consumer\":{"
        "\"language\":\"python\",\"symbol\":\"pick\",\"source\":\"def pick(x,y): return y\","
        "\"requires\":\"x < 0 && x >= 0\",\"ensures\":\"result >= x\"},\"bind\":\"y\"}";
    ASSERT(unanswered(changed, NULL, "failed_obligation", "provider"));
    ASSERT(unanswered(impossible, NULL, "failed_obligation", "consumer"));
    PASS();
}

TEST(compose_rejects_invalid_wiring) {
    const char *invalid[] = {
        "{\"provider\":" C_STAGE ",\"consumer\":" PY_STAGE ",\"bind\":\"x\"}",
        "{\"provider\":" C_STAGE ",\"consumer\":" PY_STAGE ",\"bind\":\"y\",\"bind\":\"y\"}",
        "{\"provider\":" C_STAGE ",\"consumer\":" C_STAGE ",\"bind\":\"y\"}",
        "{\"provider\":" C_STAGE ",\"consumer\":{\"language\":\"python\",\"symbol\":\"pick\","
        "\"source\":\"def pick(z,y): return y\",\"ensures\":\"result == y\"},\"bind\":\"y\"}",
        "{\"provider\":" C_STAGE ",\"consumer\":{\"language\":\"python\",\"symbol\":\"pick\","
        "\"source\":\"def pick(x,y): return y\",\"ensures\":\"result == "
        "y\",\"axiom\":\"true\"},\"bind\":\"y\"}",
        "{\"provider\":" C_STAGE ",\"consumer\":" PY_STAGE ",\"bind\":\"y\\u0000x\"}"};
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); i++)
        ASSERT(unanswered(invalid[i], NULL, "status", "input_error"));
    PASS();
}

#define CALL_MODEL(lang, definition, call)                                                  \
    "{\"provider\":{\"language\":\"" lang "\",\"symbol\":\"lift\",\"source\":\"" definition \
    "\",\"requires\":\"x>=0\",\"ensures\":\"result>=x\"},"                                  \
    "\"consumer\":{\"language\":\"" lang "\",\"symbol\":\"pick\",\"source\":\"" call        \
    "\",\"requires\":\"y>=x && y>=0\",\"ensures\":\"result>=x\"},\"bind\":\"y\"}"
#define DIRECT_C(body) CALL_MODEL("c", "int lift(int x){return x;}", body)
TEST(compose_direct_invocations) {
    const char *models[] = {
        DIRECT_C("int pick(int x){int y=lift(x);return y;}"),
        CALL_MODEL("python", "def lift(x): return x",
                   "def pick(x):\\n    y=lift(x)\\n    return y\\n"),
        CALL_MODEL("python", "def lift(x): return x",
                   "def pick(x):\\n    y=lift(x)\\n    if y>0: return y\\n"
                   "    elif y==0: return x\\n    else: return y\\n"),
        CALL_MODEL("rust", "fn lift(x:i32)->i32{x}", "fn pick(x:i32)->i32{let y=lift(x);y}"),
        CALL_MODEL("typescript", "function lift(x:number){return x;}",
                   "function pick(x:number){const y=lift(x);return y;}")};
    for (size_t i = 0; i < sizeof(models) / sizeof(*models); i++) {
        yyjson_doc *doc = composition(models[i], NULL);
        yyjson_val *root = yyjson_doc_get_root(doc);
        const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        bool proven = cert && yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN") &&
                      yyjson_get_int(yyjson_obj_get(root, "checked")) == 4;
        yyjson_doc *checked = proven ? composition(models[i], cert) : NULL;
        bool replay =
            checked &&
            yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(checked), "verdict"), "PROVEN");
        bool stale = proven && unanswered(models[(i + 1) % 4], cert, "status", "stale");
        yyjson_doc_free(checked);
        yyjson_doc_free(doc);
        ASSERT(proven);
        ASSERT(replay);
        ASSERT(stale);
    }
    PASS();
}

TEST(compose_direct_invocation_limits) {
    const char *bad[] = {
        CALL_MODEL("python", "def lift(x): return x",
                   "def pick(x):\\n    y=lift(x)\\n    elif y==0: return x\\n    return y\\n"),
        DIRECT_C("int pick(int lift){int y=lift(lift);return y;}"),
        DIRECT_C("int pick(int x,int y){int y=lift(x,y);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(x);return x;} int lift(int x){return 0;}"),
        CALL_MODEL("c", "int lift(int x,int n){return x;}",
                   "int pick(int x,int n){int y=lift(n,x);return y;}"),
        CALL_MODEL("c", "int lift(int x,int n){return x;}",
                   "int pick(int x,int n){int y=lift(x,x);return y;}"),
        "{\"provider\":" C_STAGE
        ",\"consumer\":{\"language\":\"python\",\"symbol\":\"pick\",\"source\":\"def pick(x):\\n   "
        " y=lift(x)\\n    return y\\n\",\"ensures\":\"result>=x\"},\"bind\":\"y\"}",
        DIRECT_C("int pick(int x){int y=unknown(x);return y;}"),
        DIRECT_C("int pick(int x){int y=pick(x);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(x+1);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(0);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(y);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(x);return lift(y);}"),
        DIRECT_C("int pick(int x){int y=lift(x);y=0;return y;}"),
        DIRECT_C("int pick(int x){int q=lift(x);return q;}"),
        DIRECT_C("int pick(int x){int y=lift(x,x);return y;}"),
        DIRECT_C("int pick(int x){int y=lift(x);return y;} int z;"),
        CALL_MODEL("python", "def lift(x): return x",
                   "def pick(x):\\n    y=lift(x)\\n  return y\\n"),
        CALL_MODEL("typescript", "function lift(x:number){return x;}",
                   "function pick(x:number){const y=lift(x);return\\n y;}"),
        CALL_MODEL("rust", "fn lift(x:i32)->i32{x}", "fn pick(x:i32)->i32{let y=lift(x) y}")};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); i++)
        ASSERT(unanswered(bad[i], NULL, "status", "unsupported"));
    PASS();
}

#define MAPPED(args, call, pre, post)                                                       \
    "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\","                                \
    "\"source\":\"int lift(int x,int n){return x;}\",\"requires\":\"x>=n && n>=0\","        \
    "\"ensures\":\"result==old(x)\"},\"consumer\":{\"language\":\"c\",\"symbol\":\"pick\"," \
    "\"source\":\"int pick(int a,int b){int y=lift(" call ");return y;}\","                 \
    "\"requires\":\"" pre "\",\"ensures\":\"" post "\"},\"bind\":\"y\",\"arguments\":" args "}"
#define REVERSED "[\"b\",\"a\"]"

TEST(compose_direct_mapping) {
    const char *model = MAPPED(REVERSED, "b,a", "y==b && b>=a && a>=0", "result==b");
    yyjson_doc *doc = composition(model, NULL);
    yyjson_val *root = yyjson_doc_get_root(doc);
    const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
    ASSERT_NOT_NULL(cert);
    ASSERT(yyjson_equals_str(yyjson_obj_get(root, "requires"), "b>=a && a>=0"));
    yyjson_doc *again = composition(model, cert);
    ASSERT(yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(again), "verdict"), "PROVEN"));
    yyjson_doc_free(again);
    ASSERT(
        unanswered(MAPPED("[\"a\",\"b\"]", "a,b", "y==a", "result==a"), cert, "status", "stale"));
    yyjson_doc_free(doc);
    ASSERT(unanswered(MAPPED(REVERSED, "b,a", "y==a", "result==a"), NULL, "failed_obligation",
                      "requires"));
    ASSERT(unanswered(MAPPED(REVERSED, "b,a", "a>=b", "result==y"), NULL, "failed_obligation",
                      "requires"));
    PASS();
}

TEST(compose_mapping_direction) {
    char model[] =
        "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\","
        "\"source\":\"int lift(int x,int n,int z){return x;}\",\"requires\":\"x>=n && n>=z\","
        "\"ensures\":\"old(x)==result\"},\"consumer\":{\"language\":\"c\",\"symbol\":\"pick\","
        "\"source\":\"int pick(int a,int b,int c){int y=lift(b,c,a);return y;}\","
        "\"requires\":\"y==b && b>=c && c>=a\",\"ensures\":\"result==b\"},"
        "\"bind\":\"y\",\"arguments\":[\"b\",\"c\",\"a\"]}";
    yyjson_doc *doc = composition(model, NULL);
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool ok = yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN") &&
              yyjson_equals_str(yyjson_obj_get(root, "requires"), "b>=c && c>=a");
    yyjson_doc_free(doc);
    ASSERT(ok);
    char *pre = strstr(model, "y==b");
    char *post = strstr(model, "result==b");
    ASSERT(pre && post);
    pre[3] = 'c';
    post[8] = 'c';
    ASSERT(unanswered(model, NULL, "failed_obligation", "requires"));
    PASS();
}

TEST(compose_rejects_bad_mapping) {
    const char *bad[] = {MAPPED(REVERSED, "a,b", "y==a", "result==y"),
                         MAPPED("[\"b\",\"b\"]", "b,b", "y==b", "result==y"),
                         MAPPED("[\"b\",\"y\"]", "b,a", "y==b", "result==y"),
                         MAPPED("[\"b\"]", "b,a", "y==b", "result==y"),
                         MAPPED("[\"b\\u0000\",\"a\"]", "b,a", "y==b", "result==y"),
                         MAPPED("null", "b,a", "y==b", "result==y")};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(unanswered(bad[i], NULL, "verdict", "UNKNOWN"));
    PASS();
}

TEST(compose_direct_premises) {
    ASSERT(unanswered(DIRECT_C("int pick(int x){int y=lift(x);return 0;}"), NULL,
                      "failed_obligation", "consumer"));
    ASSERT(unanswered(
        CALL_MODEL("c", "int lift(int x){return 0;}", "int pick(int x){int y=lift(x);return y;}"),
        NULL, "failed_obligation", "provider"));
    const char *weak =
        "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\",\"source\":\"int lift(int x){return "
        "x;}\",\"requires\":\"x>=0\",\"ensures\":\"result>=0\"},\"consumer\":{\"language\":\"c\","
        "\"symbol\":\"pick\",\"source\":\"int pick(int x){int y=lift(x);return "
        "y;}\",\"requires\":\"y>=x\",\"ensures\":\"result>=x\"},\"bind\":\"y\"}";
    ASSERT(unanswered(weak, NULL, "failed_obligation", "requires"));
    PASS();
}

SUITE(verify_compose) {
    RUN_TEST(compose_direct_invocations);
    RUN_TEST(compose_direct_invocation_limits);
    RUN_TEST(compose_direct_mapping);
    RUN_TEST(compose_mapping_direction);
    RUN_TEST(compose_rejects_bad_mapping);
    RUN_TEST(compose_direct_premises);
    RUN_TEST(compose_replay_four_languages);
    RUN_TEST(compose_rejects_proof_edits);
    RUN_TEST(compose_missing_implication_is_not_refutation);
    RUN_TEST(compose_right_operand_and_no_premise);
    RUN_TEST(compose_checks_both_contracts);
    RUN_TEST(compose_rejects_invalid_wiring);
}
