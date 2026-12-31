#include "foundation/compat.h"
#include "foundation/mem_core.h"
#include "foundation/sha256.h"
#include "test_helpers.h"
#include "verify/api.h"
#include <yyjson/yyjson.h>
#include "test_framework.h"
#include "mcp/mcp.h"
#include <stdlib.h>
#include <string.h>

TEST(verify_order_lemma_capabilities) {
    char *raw = cbm_verify(NULL, NULL, "{\"action\":\"capabilities\"}");
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    yyjson_val *proof = yyjson_obj_get(yyjson_doc_get_root(doc), "scalar_proof");
    yyjson_val *formats = yyjson_obj_get(proof, "formats");
    bool valid = yyjson_arr_size(formats) == 2 &&
                 yyjson_equals_str(yyjson_arr_get(formats, 0), "HV1") &&
                 yyjson_equals_str(yyjson_arr_get(formats, 1), "HV2") &&
                 yyjson_get_int(yyjson_obj_get(proof, "order_lemma_slots")) == 16;
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(valid);
    PASS();
}

TEST(verify_profiles_and_source) {
    cbm_mcp_server_t *srv = cbm_mcp_server_new(NULL);
    ASSERT_NOT_NULL(srv);
    char *r = cbm_mcp_handle_tool(srv, "verify", "{\"action\":\"capabilities\"}");
    ASSERT_NOT_NULL(r);
    ASSERT(strstr(r, "python") && strstr(r, "rust") && strstr(r, "typescript"));
    free(r);
    r = cbm_mcp_handle_tool(
        srv, "verify",
        "{\"action\":\"check\",\"language\":\"c\","
        "\"source\":\"int limit(int d, int cap) { if (d > cap) return cap; return d; }\","
        "\"symbol\":\"limit\",\"ensures\":\"result <= cap\"}");
    ASSERT_NOT_NULL(r);
    ASSERT(strstr(r, "PROVEN") && strstr(r, "certificate"));
    free(r);
    cbm_mcp_server_free(srv);
    PASS();
}

static bool verdict_is(cbm_store_t *s, const char *args, const char *key, const char *expected) {
    char *raw = cbm_verify(s, s ? "p" : NULL, args);
    yyjson_doc *d = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    bool ok = yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(d), key), expected);
    if (!ok)
        printf("expected %s=%s, got %s\n", key, expected, raw ? raw : "none");
    yyjson_doc_free(d);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    return ok;
}

/* The fallback is independent of the ceiling. This is the shape of the
 * production architecture projection's ap_bound and an equivalent TS model. */
TEST(verify_conditional_fallback) {
    const char *profiles[] = {
        "\"language\":\"c\",\"source\":\"static int ap_bound(int requested, int fallback, int "
        "ceiling) { return requested <= 0 ? fallback : requested > ceiling ? ceiling : requested; "
        "}\"",
        "\"language\":\"typescript\",\"source\":\"function ap_bound(requested:number, "
        "fallback:number, ceiling:number):number { return (requested <= 0) ? fallback : requested "
        "> ceiling ? ceiling : requested; }\""};
    for (size_t i = 0; i < sizeof(profiles) / sizeof(profiles[0]); i++) {
        char args[1024];
        snprintf(
            args, sizeof(args),
            "{\"action\":\"check\",%s,\"symbol\":\"ap_bound\",\"ensures\":\"result <= ceiling\"}",
            profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"ap_bound\",\"requires\":\"fallback <= "
                 "ceiling\",\"ensures\":\"result <= ceiling\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
    }
    PASS();
}

TEST(verify_inductive_source) {
    const char *profiles[] = {
        "\"language\":\"c\",\"source\":\"int f(int i,int n){while(i<n){i+=1;}return i;}\"",
        "\"language\":\"python\",\"source\":\"def f(i,n):\\n    while i<n:\\n        i=i+1\\n    "
        "return i\"",
        "\"language\":\"rust\",\"source\":\"fn f(mut i:i32,n:i32)->i32 {while i<n { i+=1; } i}\"",
        "\"language\":\"typescript\",\"source\":\"function f(i:number,n:number):number "
        "{while(i<n){i+=1;}return i;}\""};
    for (size_t i = 0; i < sizeof(profiles) / sizeof(profiles[0]); i++) {
        char args[4096];
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result == n\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
        const char *spec = "\"symbol\":\"f\",\"requires\":\"i <= n\",\"ensures\":\"result == "
                           "n\",\"invariant\":\"current <= n && current >= i\"";
        snprintf(args, sizeof(args), "{\"action\":\"check\",%s,%s}", profiles[i], spec);
        char *out = cbm_verify(NULL, NULL, args);
        ASSERT_NOT_NULL(out);
        yyjson_doc *doc = yyjson_read(out, strlen(out), 0);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN"));
        const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        ASSERT(cert && !strncmp(cert, "HL1.", 4));
        snprintf(args, sizeof(args), "{\"action\":\"explain\",%s,%s,\"certificate\":\"%s\"}",
                 profiles[i], spec, cert);
        ASSERT(verdict_is(NULL, args, "termination", "proven"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"replay\",%s,\"symbol\":\"f\",\"requires\":\"i <= "
                 "n\",\"ensures\":\"result == n\",\"certificate\":\"%s\"}",
                 profiles[i], cert);
        ASSERT(verdict_is(NULL, args, "status", "stale"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result > "
                 "n\",\"invariant\":\"current > n\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "UNKNOWN"));
        yyjson_doc_free(doc);
        cbm_free(CBM_MEM_CLASS_OTHER, out);
    }
    PASS();
}

TEST(verify_loop_open_obligations) {
    const char *prefix =
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"ensures\":\"result >= n\",";
    const char *body = "\"source\":\"int f(int i,int n){while(i<n){i+=1;}return i;}\"";
    const char *invalid[] = {
        "", "result == current", "missing > i", "current == i &&",
        "i==i && i==i && i==i && i==i && i==i && i==i && i==i && i==i && i==i"};
    char args[2048];
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); ++i) {
        snprintf(args, sizeof(args), "%s%s,\"invariant\":\"%s\"}", prefix, body, invalid[i]);
        ASSERT(verdict_is(NULL, args, "status", "input_error"));
    }
    snprintf(args, sizeof(args),
             "%s\"source\":\"int f(int current,int n){while(current<n){current+=1;}return "
             "current;}\",\"invariant\":\"current <= n\"}",
             prefix);
    ASSERT(verdict_is(NULL, args, "status", "input_error"));
    snprintf(args, sizeof(args),
             "%s\"source\":\"int f(int i,int n){return i;}\",\"invariant\":\"i == i\"}", prefix);
    ASSERT(verdict_is(NULL, args, "status", "input_error"));
    snprintf(args, sizeof(args),
             "%s\"source\":\"int f(int i,int n){while(i<=n){i+=1;}return i;}\"}", prefix);
    ASSERT(verdict_is(NULL, args, "status", "definedness_unknown"));
    snprintf(args, sizeof(args), "%s%s,\"invariant\":\"current == i\"}", prefix, body);
    ASSERT(verdict_is(NULL, args, "status", "open"));
    snprintf(args, sizeof(args), "%s%s,\"requires\":\"i < n && i >= n\"}", prefix, body);
    ASSERT(verdict_is(NULL, args, "status", "open"));
    PASS();
}

TEST(verify_profile_drift) {
    cbm_mcp_server_t *srv = cbm_mcp_server_new(NULL);
    ASSERT_NOT_NULL(srv);
    const char *args = "{\"action\":\"compare\",\"language\":\"rust\",\"symbol\":\"f\","
                       "\"base_source\":\"fn f(x:u8)->u8{x & 1}\","
                       "\"source\":\"fn f(x:u16)->u16{x & 1}\",\"ensures\":\"result <= 1\"}";
    char *result = cbm_mcp_handle_tool(srv, "verify", args);
    ASSERT_NOT_NULL(result);
    int status = cbm_verify_exit_status(result);
    free(result);
    cbm_mcp_server_free(srv);
    ASSERT(verdict_is(NULL, args, "change", "profile_changed"));
    ASSERT_EQ(status, 2);
    PASS();
}

TEST(verify_parameter_drift) {
    const char *args = "{\"action\":\"compare\",\"language\":\"c\",\"symbol\":\"f\","
                       "\"base_source\":\"int f(int x,int y){return x;}\","
                       "\"source\":\"int f(int y,int x){return x;}\",\"ensures\":\"result == x\"}";
    ASSERT(verdict_is(NULL, args, "change", "signature_changed"));
    PASS();
}

TEST(verify_compare_invalid_contract) {
    cbm_mcp_server_t *srv = cbm_mcp_server_new(NULL);
    ASSERT_NOT_NULL(srv);
    const char *args = "{\"action\":\"compare\",\"language\":\"c\",\"symbol\":\"f\","
                       "\"base_source\":\"int f(int x){return x;}\","
                       "\"source\":\"int f(int z){return z;}\",\"ensures\":\"result == x\"}";
    char *result = cbm_mcp_handle_tool(srv, "verify", args);
    ASSERT_NOT_NULL(result);
    int status = cbm_verify_exit_status(result);
    free(result);
    cbm_mcp_server_free(srv);
    ASSERT_EQ(status, 3);
    PASS();
}

TEST(verify_ordered_splits) {
    const char request[] =
        "\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int x,int y){return x;}\","
        "\"requires\":\"x!=0 && y!=0 && x!=1 && y!=1 && x!=2\",\"ensures\":\"result<=x\"";
    char args[4096];
    snprintf(args, sizeof(args), "{\"action\":\"check\",%s,\"hint\":\"split 2,1\"}", request);
    char *raw = cbm_verify(NULL, NULL, args);
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    const char *proof = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "certificate"));
    const char *prefix = proof ? strstr(proof, "S05S04") : NULL;
    bool ok = prefix && strstr(prefix + 6, "S04");
    if (ok)
        snprintf(args, sizeof(args), "{\"action\":\"replay\",%s,\"certificate\":\"%s\"}", request,
                 proof);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(ok);
    ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
    snprintf(args, sizeof(args), "{\"action\":\"check\",%s,\"hint\":\"split 4,3,2,1\"}", request);
    ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
    const char *bad[] = {"split 1,1", "split 1,",        "split 1, 2",  "split 2,01",
                         "split 1,6", "split 1,2,3,4,5", "split 1,2,1", "split 1,,2"};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i) {
        snprintf(args, sizeof(args), "{\"action\":\"check\",%s,\"hint\":\"%s\"}", request, bad[i]);
        ASSERT(verdict_is(NULL, args, "status", "input_error"));
    }
    PASS();
}

TEST(verify_split_last_arm) {
    ASSERT(verdict_is(
        NULL,
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\","
        "\"source\":\"int f(int x,int y){if(x>0){if(y>0)return 1;}return 0;}\","
        "\"requires\":\"x!=0 && y!=0\",\"hint\":\"split 2,1\",\"ensures\":\"result==0\"}",
        "verdict", "DISPROVEN"));
    PASS();
}

TEST(verify_split_hint) {
    const char request[] =
        "\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int x){return x;}\","
        "\"requires\":\"x!=0 && x>=-10\",\"ensures\":\"result<=x\"";
    char args[2048];
    snprintf(args, sizeof(args), "{\"action\":\"check\",%s,\"hint\":\"split 1\"}", request);
    char *raw = cbm_verify(NULL, NULL, args);
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    const char *proof = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "certificate"));
    bool split = proof && strstr(proof, "S02");
    if (split)
        snprintf(args, sizeof(args), "{\"action\":\"replay\",%s,\"certificate\":\"%s\"}", request,
                 proof);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(split);
    ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
    const char *bad[] = {"split 0",  "split 2",  "split 3",       "split 01",
                         "split -1", "split 1 ", "split 1; skip", "split 10000"};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i) {
        snprintf(args, sizeof(args), "{\"action\":\"check\",%s,\"hint\":\"%s\"}", request, bad[i]);
        ASSERT(verdict_is(NULL, args, "status", "input_error"));
    }
    ASSERT(verdict_is(NULL,
                      "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\","
                      "\"source\":\"int f(int x){return x;}\",\"requires\":\"x!=0\","
                      "\"hint\":\"split 1\",\"ensures\":\"result<0\"}",
                      "verdict", "DISPROVEN"));
    PASS();
}

#define NULL_CLAIM(body, pre, post)                                                             \
    "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\","                                \
    "\"source\":\"int f(int *p,int n){" body "}\",\"requires\":\"" pre "\",\"ensures\":\"" post \
    "\"}"
TEST(verify_c_nullness) {
    ASSERT(verdict_is(NULL, NULL_CLAIM("if(!p)return 0;return n;", "n>=0", "result>=0"), "verdict",
                      "PROVEN"));
    ASSERT(verdict_is(NULL, NULL_CLAIM("if(p)return n;return 0;", "p!=0", "result==n"), "profile",
                      "c.nullness.i32.v1"));
    ASSERT(verdict_is(NULL, NULL_CLAIM("return 0==p ? n : 1;", "p==0", "result==n"), "verdict",
                      "PROVEN"));
    char *raw =
        cbm_verify(NULL, NULL, NULL_CLAIM("if(p!=0)return 1;return 0;", "true", "result==1"));
    yyjson_doc *doc = raw ? yyjson_read(raw, strlen(raw), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *inputs = yyjson_obj_get(yyjson_obj_get(root, "witness"), "inputs");
    bool ok = yyjson_equals_str(yyjson_obj_get(root, "verdict"), "DISPROVEN") &&
              yyjson_equals_str(yyjson_obj_get(inputs, "p"), "null");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, raw);
    ASSERT(ok);
    PASS();
}

TEST(verify_c_nullness_limits) {
    const char *unsupported[] = {NULL_CLAIM("if(p)return *p;return 0;", "p!=0", "result==0"),
                                 NULL_CLAIM("return p[0];", "true", "result==0"),
                                 NULL_CLAIM("return p;", "true", "result==0"),
                                 NULL_CLAIM("if(p==n)return 1;return 0;", "true", "result<=1"),
                                 NULL_CLAIM("if(p>0)return 1;return 0;", "true", "result<=1"),
                                 NULL_CLAIM("if(p==1)return 1;return 0;", "true", "result<=1"),
                                 NULL_CLAIM("if(p+1)return 1;return 0;", "true", "result<=1"),
                                 NULL_CLAIM("if(p==NULL)return 0;return n;", "true", "result==n")};
    for (size_t i = 0; i < sizeof(unsupported) / sizeof(*unsupported); ++i)
        ASSERT(verdict_is(NULL, unsupported[i], "status", "unsupported"));
    ASSERT(verdict_is(NULL, NULL_CLAIM("return n;", "p>0", "result==n"), "status", "input_error"));
    ASSERT(verdict_is(NULL, NULL_CLAIM("return n;", "true", "result==old(p)"), "status",
                      "input_error"));
    PASS();
}

TEST(verify_python_conditional_definedness) {
    const char *safe = "{\"action\":\"check\",\"language\":\"python\",\"symbol\":\"f\","
                       "\"source\":\"def f(x): return x + 1 if x < 2147483647 else x\","
                       "\"ensures\":\"result >= x\"}";
    ASSERT(verdict_is(NULL, safe, "verdict", "PROVEN"));
    const char *outside = "{\"action\":\"check\",\"language\":\"python\",\"symbol\":\"f\","
                          "\"source\":\"def f(x): return x + 1 if x <= 2147483647 else x\","
                          "\"ensures\":\"result >= x\"}";
    ASSERT(verdict_is(NULL, outside, "status", "definedness_unknown"));
    PASS();
}

static bool stdlib_result(const char *language, const char *source, const char *pre,
                          const char *post, const char *key, const char *want) {
    char args[2048];
    snprintf(args, sizeof(args),
             "{\"action\":\"check\",\"language\":\"%s\",\"symbol\":\"f\","
             "\"assume_stdlib\":\"minmax.v1\",\"source\":\"%s\","
             "\"requires\":\"%s\",\"ensures\":\"%s\"}",
             language, source, pre, post);
    return verdict_is(NULL, args, key, want);
}

TEST(verify_stdlib_minmax) {
    const char *py = "def f(x,lo,hi): return max(lo,min(x,hi))";
    const char *ts =
        "function f(x:number,lo:number,hi:number){return Math.min(Math.max(x,lo),hi);}";
    ASSERT(stdlib_result("python", py, "lo<=hi", "result<=hi", "verdict", "PROVEN"));
    ASSERT(stdlib_result("python", py, "true", "result<=hi", "verdict", "DISPROVEN"));
    ASSERT(stdlib_result("typescript", ts, "lo<=hi", "result>=lo", "verdict", "PROVEN"));
    ASSERT(stdlib_result("typescript", ts, "true", "result>=lo", "verdict", "DISPROVEN"));
    ASSERT(stdlib_result("python", "def f(x): return min(x,-2)", "true", "result<=-2", "profile",
                         "stdlib.i32.v1"));
    PASS();
}

TEST(verify_stdlib_shifted_selection) {
    const char *line = "export function f(x:number):number {return Math.max(0, x - 1);}";
    ASSERT(stdlib_result("typescript", line, "true", "result>=0", "verdict", "PROVEN"));
    ASSERT(stdlib_result("typescript", line, "x==1", "result==0", "verdict", "PROVEN"));
    ASSERT(stdlib_result("typescript", line, "x>1", "result<x", "verdict", "PROVEN"));
    ASSERT(stdlib_result("typescript", line, "x==2", "result==0", "verdict", "DISPROVEN"));
    ASSERT(stdlib_result("typescript", line, "x==-2147483648", "result==0", "verdict", "PROVEN"));
    const char *cap = "def f(x): return min(x + 2, 5)";
    ASSERT(stdlib_result("python", cap, "x<=2", "result>x", "verdict", "PROVEN"));
    ASSERT(stdlib_result("python", cap, "x>=3", "result==5", "verdict", "PROVEN"));
    ASSERT(stdlib_result("python", cap, "x==2147483647", "result==5", "verdict", "PROVEN"));
    ASSERT(stdlib_result("python", "def f(x): return max(x+1, 0)", "true", "result>=0", "status",
                         "definedness_unknown"));
    const char *bad[] = {
        "def f(x,y): return max(x-1,y)",        "def f(x,y): return min(x,y+1)",
        "def f(x): return min(x-1,2147483647)", "def f(x): return max(-2147483648,x+1)",
        "def f(x): return max(x+1,min(x,2))",   "def f(x): return min(max(x,2),x-1)",
        "def f(x): return max(x+0,min(x,2))",   "def f(x): return min(max(x,2),x-0)",
        "def f(x): return max(x-1-2,0)",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(stdlib_result("python", bad[i], "true", "result>=0", "status", "unsupported"));
    PASS();
}

TEST(verify_stdlib_clamp) {
    const char *rs = "fn f(x:i32,lo:i32,hi:i32)->i32 { x.clamp(lo,hi) }";
    ASSERT(stdlib_result("rust", rs, "lo<=hi", "result<=hi", "verdict", "PROVEN"));
    ASSERT(stdlib_result("rust", rs, "hi>lo", "result==x", "verdict", "DISPROVEN"));
    ASSERT(stdlib_result("rust", rs, "lo==hi", "result==lo", "verdict", "PROVEN"));
    ASSERT(stdlib_result("rust", rs, "true", "result<=hi", "status", "definedness_unknown"));
    ASSERT(stdlib_result("rust", rs, "x<=hi", "result<=hi", "status", "definedness_unknown"));
    ASSERT(stdlib_result("rust", rs, "lo>=hi", "result==x", "status", "definedness_unknown"));
    ASSERT(stdlib_result("rust", rs, "hi<lo", "result==x", "status", "definedness_unknown"));
    ASSERT(stdlib_result("rust", "fn f(x:i32)->i32 { return x.clamp(-2,2); }", "true", "result<=2",
                         "verdict", "PROVEN"));
    PASS();
}

TEST(verify_stdlib_rejections) {
    const char *bad_py[] = {"def f(x,min): return min(x,0)",
                            "def f(x): return max(0,min(x,0),x)",
                            "def f(x): return min(x,other())",
                            "def f(x): return min(x,max(x,min(x,1)))",
                            "def f(x): return max(x)",
                            "def f(x): return max(0,x) + 1",
                            "def f(x): return min(x,0)\\nside_effect()",
                            "def f(x): return\\n min(x,1)"};
    for (size_t i = 0; i < sizeof(bad_py) / sizeof(*bad_py); ++i)
        ASSERT(stdlib_result("python", bad_py[i], "true", "result<=0", "verdict", "UNKNOWN"));
    const char *bad_ts[] = {"function f(Math:number){return Math.min(Math,0);}",
                            "function f(x:number){return\\n Math.max(x,0);}",
                            "function f(x:number){return Other.min(x,0);}",
                            "function f(x:number){return Math.max(x,NaN);}",
                            "function f(x:number){return Math.max(x,0); side_effect();}"};
    for (size_t i = 0; i < sizeof(bad_ts) / sizeof(*bad_ts); ++i)
        ASSERT(stdlib_result("typescript", bad_ts[i], "true", "result>=0", "verdict", "UNKNOWN"));
    ASSERT(stdlib_result("rust", "fn f(x:i32)->i32 { -1.clamp(0,1) }", "true", "result>=0",
                         "verdict", "UNKNOWN"));
    ASSERT(stdlib_result("rust", "fn f(x:i32)->i32 { x.clamp(2,1) }", "true", "result>=0",
                         "verdict", "UNKNOWN"));
    PASS();
}

static bool scalar_case(const char *lang, const char *source, const char *pre, const char *post,
                        const char *want) {
    char args[2048];
    snprintf(args, sizeof(args),
             "{\"action\":\"check\",\"language\":\"%s\",\"symbol\":\"f\",\"source\":\"%s\","
             "\"requires\":\"%s\",\"ensures\":\"%s\"}",
             lang, source, pre, post);
    return verdict_is(NULL, args, "verdict", want);
}

TEST(verify_c_character_range) {
    const char *body = "int f(int x){if(x >= 'a' && x <= 'z')return x-('a'-'A');return x;}";
    ASSERT(scalar_case("c", body, "x>=97 && x<=122", "result<x", "PROVEN"));
    ASSERT(scalar_case("c", body, "x<97", "result==x", "PROVEN"));
    ASSERT(scalar_case("c", body, "true", "result==x", "DISPROVEN"));
    ASSERT(scalar_case("c", "int f(int x){return '0';}", "true", "result==48", "PROVEN"));
    const char *bad[] = {"int f(int x){return 'ab';}",        "int f(int x){return ' a';}",
                         "int f(int x){return 'a;}",          "int f(int x){return L'a';}",
                         "int f(int x){return '\\\\n';}",     "int f(int x){return x+('b'-x);}",
                         "int f(int x){return x+('b'-'a');}", "int f(int x){return x-('a'-'b');}"};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("c", bad[i], "true", "result==x", "UNKNOWN"));
    PASS();
}

TEST(verify_scalar_declarations) {
    const char *models[][2] = {
        {"c", "static inline int f(int x,int y){return (x<y?x:y);}"},
        {"python", "def f(x,y,): return (x if x<y else y)"},
        {"rust", "pub(crate) const fn f(x:i32, y:i32,) -> i32 {if x<y{x}else{y}}"},
        {"typescript", "export function f(x:number,y:number,){return (x<y?x:y);}"},
        {"go", "func f(\\n x,\\n y int32,\\n) int32 {if x<y{return x};return y}"},
    };
    for (size_t i = 0; i < sizeof(models) / sizeof(*models); ++i) {
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result<=x", "PROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result==x", "DISPROVEN"));
    }
    PASS();
}

TEST(verify_invalid_scalar_declarations) {
    const char *models[][2] = {
        {"c", "static inline int f(int x,){return x;}"},
        {"c", "int f(int x){return (x<0?0:x;}"},
        {"python", "def f(x,,): return x"},
        {"python", "def f(x): return\\n (x if x<0 else 0)"},
        {"rust", "pub(other) const fn f(x:i32)->i32{x}"},
        {"typescript", "function f(x:number,){return\\n (x<0?0:x);}"},
        {"go", "func f(x,\\n) int32 {return x}"},
        {"go", "func f(x int32,y,\\n) int32 {return y}"},
        {"go", "func f(x int32\\n) int32 {return x}"},
        {"go", "func f(x int32,) int32 {return\\n x}"},
    };
    for (size_t i = 0; i < sizeof(models) / sizeof(*models); ++i)
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result==x", "UNKNOWN"));
    PASS();
}

TEST(verify_c_character_assumption_change) {
    ASSERT(verdict_is(NULL,
                      "{\"action\":\"compare\",\"language\":\"c\",\"symbol\":\"f\","
                      "\"base_source\":\"int f(int x){int n=65;return n;}\","
                      "\"source\":\"int f(int x){int n='A';return n;}\","
                      "\"ensures\":\"result==65\"}",
                      "change", "profile_changed"));
    PASS();
}

TEST(verify_rust_const_call_rejected) {
    ASSERT(stdlib_result("rust", "pub(crate) const fn f(x:i32)->i32 { x.clamp(0,4) }", "true",
                         "result<=4", "verdict", "UNKNOWN"));
    PASS();
}

TEST(verify_typescript_comment_lines) {
    const char *body = "export function f(x:number):boolean {\\r\\n"
                       "    // x is a position\\r\\n"
                       "    // return true;\\r\\n"
                       "    return !(x >= 0);\\r\\n}";
    ASSERT(scalar_case("typescript", body, "x<0", "result==true", "PROVEN"));
    ASSERT(scalar_case("typescript", body, "x>=0", "result==false", "PROVEN"));
    ASSERT(scalar_case("typescript", body, "true", "result==true", "DISPROVEN"));
    ASSERT(scalar_case("typescript", "function f(x:number){const y=x;\\n// alias\\nreturn y;}",
                       "true", "result==x", "PROVEN"));
    ASSERT(scalar_case("typescript", "function f(x:number){const y=x;return\\n// alias\\ny;}",
                       "true", "result==x", "UNKNOWN"));
    ASSERT(stdlib_result("typescript", "function f(x:number){\\n// max\\nreturn Math.max(x,0);}",
                         "true", "result>=0", "verdict", "PROVEN"));
    ASSERT(stdlib_result("typescript", "function f(x:number){return\\n// max\\nMath.max(x,0);}",
                         "true", "result>=0", "verdict", "UNKNOWN"));
    const char *bad[] = {
        "function f(x:number){return\\n// preserve ASI\\nx>0;}",
        "function f(x:number){\\n// text\\rreturn false;\\nreturn true;}",
        "function f(x:number){\\n// text\\u2028return false;\\nreturn true;}",
        "function f(x:number){\\n// text\\u2029return false;\\nreturn true;}",
        "function f(x:number){\\n// return false;}",
        "function f(x:number){\\n// ignored\\nrun();return true;}",
        "function f(x:number){\\n/* block */return true;}",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("typescript", bad[i], "true", "result==true", "UNKNOWN"));
    PASS();
}

TEST(verify_python_documented_body) {
    const char *body = "def f(x: int) -> bool: # only exact integers\\r\\n"
                       "    '''First line.\\r\\n"
                       "    return False # documentation\\r\\n"
                       "    '''\\r\\n"
                       "    # Preserve the source line.\\r\\n"
                       "    return x > 0 # predicate";
    ASSERT(scalar_case("python", body, "x>0", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", body, "true", "result==true", "DISPROVEN"));
    ASSERT(scalar_case("python", "def f(x):\\n    '''Identity.'''\\n    n=x\\n    return n", "true",
                       "result==x", "PROVEN"));
    ASSERT(scalar_case("python", "def f(x):\\n    # clamp\\n    return 0 if x<0 else x", "true",
                       "result>=0", "PROVEN"));
    ASSERT(stdlib_result("python", "def f(x):\\n    '''Floor.'''\\n    return max(0,x)", "true",
                         "result>=0", "verdict", "PROVEN"));
    const char *bad[] = {
        "def f(x):\\n    f'''{side_effect()}'''\\n    return True",
        "def f(x):\\n    '''doc'''; side_effect()\\n    return True",
        "def f(x):\\n    '''doc''' f'''{side_effect()}'''\\n    return True",
        "def f(x):\\n    '''doc'''\\n  return True",
        "def f(x):\\n    '''doc'''\\n        return True",
        "def f(x):\\n    '''doc'''\\n    side_effect()\\n    return True",
        "def f(x):\\n    '''doc\\n    return True",
        "def f(x):\\n    '''doc\\\\'''\\n    return True",
        "def f(x):\\n    return # split\\n    True",
        "def f(x):\\n    # comment\\r    return False\\n    return True",
        "def f(x):\\n    # comment\\nreturn True",
        "def f(x):\\n    if x>0: return True\\n    '''extra'''\\n    return False",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("python", bad[i], "true", "result==true", "UNKNOWN"));
    PASS();
}

TEST(verify_predicate_conditions) {
    const char *models[][2] = {
        {"c", "_Bool f(int x,int y){if(x>0 && x<y)return y>0;return x==y;}"},
        {"python", "def f(x,y):\\n    if x>0 and x<y: return y>0\\n    return x==y"},
        {"typescript",
         "function f(x:number,y:number):boolean{if(x>0 && x<y)return y>0;return x===y;}"},
        {"rust", "fn f(x:i32,y:i32)->bool {if x>0 && x<y { y>0 } else { x==y }}"},
        {"go", "func f(x,y int32) bool {if x>0 && x<y{return y>0};return x==y}"},
        {"go", "func f(x,y int) bool {if x>0 && x<y{return y>0};return x==y}"},
    };
    for (size_t i = 0; i < sizeof(models) / sizeof(*models); ++i) {
        ASSERT(scalar_case(models[i][0], models[i][1], "x>0 && x<y", "result==true", "PROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "x==y", "result==true", "PROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "x>y", "result==false", "PROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result==true", "DISPROVEN"));
    }
    const char *bad[][2] = {
        {"c", "_Bool f(int x){if(x<1 || g())return true;return false;}"},
        {"python", "def f(x):\\n    if x>0 and x: return True\\n    return False"},
        {"typescript", "function f(x:number){if(x<1 || x>0) return\\n true;return false;}"},
        {"rust", "fn f(x:i32)->bool{if x>0 || x<1 { true } false}"},
        {"go", "func f(x,y int) bool {if x>0 && x-y>0{return true};return false}"},
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case(bad[i][0], bad[i][1], "true", "result==true", "UNKNOWN"));
    PASS();
}

TEST(verify_boolean_returns) {
    const char *models[][2] = {
        {"c", "_Bool f(int x,int y){return x>=0 && x<y;}"},
        {"python", "def f(x,y): return x>=0 and x<y"},
        {"typescript", "function f(x:number,y:number):boolean{return x>=0 && x<y;}"},
        {"rust", "pub fn f(x:i32,y:i32)->bool { x>=0 && x<y }"},
        {"go", "func f(x,y int32) bool {return x>=0 && x<y}"},
    };
    for (size_t i = 0; i < sizeof(models) / sizeof(*models); ++i) {
        ASSERT(scalar_case(models[i][0], models[i][1], "x>=0 && x<y", "result == true", "PROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result != false", "DISPROVEN"));
        ASSERT(scalar_case(models[i][0], models[i][1], "true", "result == 1", "UNKNOWN"));
    }
    ASSERT(scalar_case("python", "def f(x):\\n    return True", "true", "result==true", "PROVEN"));
    ASSERT(scalar_case("c", "bool f(int x){if(x<1)return false;return true;}", "x==0",
                       "result == false", "PROVEN"));
    ASSERT(scalar_case("rust", "const fn f(x:i32)->bool{ !(x==0) }", "x!=0", "result != false",
                       "PROVEN"));
    PASS();
}

TEST(verify_go_int_domain) {
    const char *maximum = "func f(a, b int) int {\\n if a > b { return a }\\n return b\\n}";
    ASSERT(scalar_case("go", maximum, "true", "result>=a", "PROVEN"));
    ASSERT(scalar_case("go", maximum, "true", "result>=b", "PROVEN"));
    ASSERT(scalar_case("go", maximum, "true", "result==a", "DISPROVEN"));
    ASSERT(scalar_case("go", maximum, "a==2147483648", "result>=b", "UNKNOWN"));
    ASSERT(scalar_case("go", "func f(a int) bool {return a < 0}", "a==-2147483648",
                       "result == true", "PROVEN"));
    const char *bad[] = {
        "func f(x int) int32 {return x}",        "func f(x int32) int {return x}",
        "func f(x int,y int32) int {return x}",  "func f(x int64) int {return 1}",
        "func f(x int) int {return 2147483648}", "func f(x int) int {return x+1}",
        "func f(x int) int {return\\n x}",       "func f(x,) int {return x}",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("go", bad[i], "true", "result==1", "UNKNOWN"));
    PASS();
}

TEST(verify_python_integer_negation) {
    const char *either = "def f(x,y): return not x or x > y";
    ASSERT(scalar_case("python", either, "x==0 && y>0", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", either, "x>y", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", either, "x!=0 && x<=y", "result==false", "PROVEN"));
    ASSERT(scalar_case("python", either, "true", "result==true", "DISPROVEN"));
    const char *guard = "def f(x):\\n    if not x: return True\\n    return False";
    ASSERT(scalar_case("python", guard, "x==0", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", guard, "x!=0", "result==false", "PROVEN"));
    /* Comparisons bind tighter than not. Negate the whole chain before or. */
    const char *chain = "def f(x,y): return not 0 < x <= y or x == 2";
    ASSERT(scalar_case("python", chain, "x==1 && y==1", "result==false", "PROVEN"));
    ASSERT(scalar_case("python", chain, "x==2 && y==2", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", chain, "x>y", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", chain, "x<=0", "result==true", "PROVEN"));
    const char *bad[] = {
        "def f(x,y): return x and x<=y",
        "def f(x): return not x or x",
        "def f(x): return not other",
        "def f(x): return not x()",
        "def f(x): return not x+1",
        "def f(x): return not x is None",
        "def f(x): return not x\\n    or x>0",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("python", bad[i], "true", "result==true", "UNKNOWN"));
    ASSERT(scalar_case("rust", "fn f(x:i32)->bool{!x}", "true", "result==true", "UNKNOWN"));
    PASS();
}

TEST(verify_python_comparison_chains) {
    const char *between = "def f(x): return 0 < x < 5";
    ASSERT(scalar_case("python", between, "true", "result==true", "DISPROVEN"));
    ASSERT(scalar_case("python", between, "x>0 && x<5", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", between, "x==0", "result==false", "PROVEN"));
    ASSERT(scalar_case("python", between, "x==5", "result==false", "PROVEN"));
    const char *either = "def f(x): return 0 < x < 5 or -5 < x < 0";
    ASSERT(scalar_case("python", either, "x==-3", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", either, "x==7", "result==false", "PROVEN"));
    const char *mixed = "def f(x,y): return not (0 <= x != y == 1) or x < y < 0";
    ASSERT(scalar_case("python", mixed, "x==2 && y==1", "result==false", "PROVEN"));
    ASSERT(scalar_case("python", mixed, "x==1 && y==1", "result==true", "PROVEN"));
    ASSERT(scalar_case("python", mixed, "x==2 && y==2", "result==true", "PROVEN"));
    const char *numeric = "def f(x):\\n    y=0\\n    if 0<x<=10:\\n        y=x\\n    return y";
    ASSERT(scalar_case("python", numeric, "true", "result<=10", "PROVEN"));
    ASSERT(scalar_case("python", numeric, "x>0 && x<=10", "result==x", "PROVEN"));
    const char *bad[] = {
        "def f(x): return (0 < x) < 5",
        "def f(x): return 0 < (x < 5)",
        "def f(x): return 0 < next_value() < 5",
        "def f(x): return 0 < x < 5 < side_effect()",
        "def f(x): return 0 < x <",
        "def f(x): return 0 < x\\n    < 5",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case("python", bad[i], "true", "result==true", "UNKNOWN"));
    ASSERT(scalar_case("c", "_Bool f(int x){return 0<x<5;}", "true", "result==true", "UNKNOWN"));
    ASSERT(scalar_case("typescript", "function f(x:number){return 0<x<5;}", "true", "result==true",
                       "UNKNOWN"));
    PASS();
}

TEST(verify_boolean_rejections) {
    const char *bad[][2] = {
        {"python", "def f(x): return x"},
        {"python", "def f(x): return x and True"},
        {"python", "def f(x): return\\n True"},
        /* Valid Python that returns None before it reaches the comparison. */
        {"python", "def f(x):\\n    return\\n    x > 3"},
        {"python", "def f(x):\\n    if x > 9:\\n        return\\n        x > 3\\n    return True"},
        {"python", "def f(x):\\n    return not\\nx"},
        {"python", "def f(x)->int: return False"},
        {"python", "def f(x): return x < 5 or other()"},
        {"c", "bool f(int x){return x;}"},
        {"c", "int f(int x){return x>0;}"},
        {"typescript", "function f(x:number){return\\n x===0;}"},
        {"typescript", "function f(x:number):number{return x>0;}"},
        {"typescript", "function f(x:any){return x!==0;}"},
        {"go", "func f(x int,y int32) bool {return x<y}"},
        {"go", "func f(x int) bool {return x>2147483648}"},
        {"go", "func f(x int) bool {return x<-1}"},
        {"rust", "fn f(x:i32,y:i32)->bool{x-y>0}"},
        {"rust", "fn f(x:i32)->bool{x>0;}"},
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(scalar_case(bad[i][0], bad[i][1], "true", "result==true", "UNKNOWN"));
    PASS();
}

TEST(verify_go_scalar) {
    const char *valid =
        "{\"action\":\"check\",\"language\":\"go\",\"symbol\":\"f\","
        "\"source\":\"func f(x int32) int32 {return x}\",\"ensures\":\"result > 0\"}";
    ASSERT(verdict_is(NULL, valid, "verdict", "DISPROVEN"));
    const char *unsupported =
        "{\"action\":\"check\",\"language\":\"go\",\"symbol\":\"f\","
        "\"source\":\"func f(x int32) int32 {return x+1}\",\"ensures\":\"result > x\"}";
    ASSERT(verdict_is(NULL, unsupported, "status", "unsupported"));
    PASS();
}

TEST(verify_four_profiles_replay) {
    const char *fixtures[] = {
        "\"language\":\"c\",\"source\":\"static int f(int x, int y){if(x>y)return y; return x;}\"",
        "\"language\":\"python\",\"source\":\"def f(x, y):\\n    if x > y: return y\\n    return "
        "x\\n\"",
        "\"language\":\"rust\",\"source\":\"fn f(x:i32,y:i32)->i32 { if x > y { return y; } x }\"",
        "\"language\":\"typescript\",\"source\":\"function f(x:number,y:number):number { "
        "if(x>y)return y;return x;}\""};
    for (size_t i = 0; i < sizeof(fixtures) / sizeof(*fixtures); i++) {
        char args[4096];
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",\"symbol\":\"f\",%s,\"ensures\":\"result <= old(y)\"}",
                 fixtures[i]);
        char *out = cbm_verify(NULL, NULL, args);
        ASSERT_NOT_NULL(out);
        yyjson_doc *doc = yyjson_read(out, strlen(out), 0);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN"));
        const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        ASSERT_NOT_NULL(cert);
        snprintf(args, sizeof(args),
                 "{\"action\":\"explain\",\"symbol\":\"f\",%s,\"ensures\":\"result <= "
                 "old(y)\",\"certificate\":\"%s\"}",
                 fixtures[i], cert);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"replay\",\"symbol\":\"f\",%s,\"ensures\":\"result > "
                 "y\",\"certificate\":\"%s\"}",
                 fixtures[i], cert);
        ASSERT(verdict_is(NULL, args, "status", "stale"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",\"symbol\":\"f\",%s,\"ensures\":\"result >= 0\"}",
                 fixtures[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",\"symbol\":\"f\",%s,\"requires\":\"x >= 0 && y >= "
                 "0\",\"ensures\":\"result >= 0\"}",
                 fixtures[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
        yyjson_doc_free(doc);
        cbm_free(CBM_MEM_CLASS_OTHER, out);
    }
    PASS();
}

TEST(verify_declines_ambiguous_request) {
    const char *invalid[] = {
        "{\"action\":\"check\",\"action\":\"capabilities\"}",
        "{\"action\":\"check\\u0000x\"}",
        "{\"action\":\"replay\",\"symbol\":\"f\"}",
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int "
        "x){return x;}\",\"ensures\":\"result == 0\",\"ensures\":\"result == x\"}",
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int "
        "x){return x;}\",\"ensures\":\"result == x && false\"}",
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int "
        "x){return x;}\",\"ensures\":\"result < 2147483648\"}",
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int "
        "x){return x;}\",\"requires\":\"x > 0 && x < 0\",\"ensures\":\"result >= 0\"}",
        "{\"action\":\"check\",\"language\":\"c\",\"symbol\":\"f\",\"source\":\"int f(int "
        "x){return x;}\",\"ensures\":\"result == x\",\"require\":\"x != 0\"}"};
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); i++)
        ASSERT(verdict_is(NULL, invalid[i], "verdict", "UNKNOWN"));
    PASS();
}

TEST(verify_indexed_snapshot) {
    char *dir = th_mktempdir("cbm_hv");
    ASSERT_NOT_NULL(dir);
    const char *source = "int f(int x){return x;}\n";
    ASSERT_EQ(th_write_file(TH_PATH(dir, "f.c"), source), 0);
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", dir), CBM_STORE_OK);
    cbm_project_t project = {0};
    ASSERT_EQ(cbm_store_get_project(s, "p", &project), CBM_STORE_OK);
    char digest[65];
    cbm_sha256_hex(source, strlen(source), digest);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, "p", "f.c", digest, 0, (int64_t)strlen(source)),
              CBM_STORE_OK);
    cbm_coverage_meta_t meta = {.project = "p",
                                .generation = project.indexed_at,
                                .index_mode = "full",
                                .recorded_at = project.indexed_at,
                                .recording_status = "complete",
                                .hash_records_complete = true,
                                .coverage_version = 5};
    ASSERT_EQ(cbm_store_coverage_replace_ex(s, "p", NULL, 0, &meta), CBM_STORE_OK);
    const char *request = "{\"action\":\"check\",\"language\":\"c\",\"file\":\"f.c\",\"symbol\":"
                          "\"f\",\"ensures\":\"result == x\"}";
    ASSERT(verdict_is(s, request, "verdict", "PROVEN"));
    char generation[64], pinned[512];
    ASSERT_EQ(cbm_store_generation(s, generation, sizeof(generation)), CBM_STORE_OK);
    snprintf(pinned, sizeof(pinned), "{\"expected_generation\":\"%s\",%s", generation, request + 1);
    ASSERT(verdict_is(s, pinned, "verdict", "PROVEN"));
    snprintf(pinned, sizeof(pinned), "{\"expected_generation\":\"old\",%s", request + 1);
    ASSERT(verdict_is(s, pinned, "status", "stale"));
    const char *mixed =
        "{\"action\":\"compare\",\"file\":\"f.c\",\"base_source\":\"int f(int x){return x;}\","
        "\"contract\":\"{\\\"schema\\\":1,\\\"id\\\":\\\"identity\\\","
        "\\\"subject\\\":{\\\"language\\\":\\\"c\\\",\\\"symbol\\\":\\\"f\\\","
        "\\\"signature\\\":\\\"int(int)\\\",\\\"file\\\":\\\"f.c\\\"},"
        "\\\"profile\\\":\\\"c.i32.pure.v1\\\",\\\"writes\\\":[],\\\"termination\\\":"
        "\\\"partial\\\","
        "\\\"requires\\\":[\\\"true\\\"],\\\"ensures\\\":[\\\"result == x\\\"]}\"}";
    ASSERT(verdict_is(s, mixed, "status", "input_error"));
    ASSERT_EQ(th_write_file(TH_PATH(dir, "f.c"), "int f(int x){return 0;}\n"), 0);
    ASSERT(verdict_is(s, request, "status", "stale"));
    safe_str_free(&project.root_path);
    safe_str_free(&project.name);
    safe_str_free(&project.indexed_at);
    cbm_store_close(s);
    ASSERT_EQ(th_rmtree(dir), 0);
    PASS();
}

TEST(verify_word_source) {
    const char *profiles[] = {
        "\"language\":\"c\",\"source\":\"unsigned char f(unsigned char x){return x + 1;}\"",
        "\"language\":\"rust\",\"source\":\"fn f(x:u8)->u8{x.wrapping_add(1)}\""};
    char args[1024];
    for (size_t i = 0; i < sizeof(profiles) / sizeof(profiles[0]); ++i) {
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result >= 0\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result > x\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
    }
    const char *checked = "\"language\":\"rust\",\"source\":\"fn f(x:u8)->u8{x + 1}\"";
    snprintf(args, sizeof(args),
             "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result > x\"}", checked);
    ASSERT(verdict_is(NULL, args, "status", "definedness_unknown"));
    snprintf(args, sizeof(args),
             "{\"action\":\"check\",%s,\"symbol\":\"f\",\"requires\":\"x < "
             "255\",\"ensures\":\"result > x\"}",
             checked);
    ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
    PASS();
}

TEST(verify_local_merge) {
    const char *profiles[] = {
        "\"language\":\"c\",\"source\":\"int f(int x,int cap){int v=x; if(x>cap){v=cap;} return "
        "v;}\"",
        "\"language\":\"rust\",\"source\":\"fn f(x:i32,cap:i32)->i32{let mut v=x; if x>cap "
        "{v=cap;} v}\"",
        "\"language\":\"python\",\"source\":\"def f(x, cap):\\n    v = x\\n    if x > cap:\\n      "
        "  v = cap\\n    return v\\n\"",
        "\"language\":\"typescript\",\"source\":\"function f(x:number,cap:number):number{let "
        "v:number=x; if(x>cap){v=cap;} return v;}\""};
    char args[1024];
    for (size_t i = 0; i < sizeof(profiles) / sizeof(profiles[0]); ++i) {
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result <= cap\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result == x\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
    }
    PASS();
}

TEST(verify_difference_guard) {
    const char *profiles[] = {
        "\"language\":\"python\",\"source\":\"def f(x, cap):\\n    if x - cap > 0:\\n        "
        "return cap\\n    return x\\n\"",
        "\"language\":\"typescript\",\"source\":\"function f(x:number,cap:number):number{if(x - "
        "cap > 0) return cap; return x;}\"",
        "\"language\":\"c\",\"source\":\"int f(int x,int cap){if(x - cap > "
        "0) return cap; return x;}\"",
        "\"language\":\"rust\",\"source\":\"fn f(x:i32,cap:i32)->i32{if x - "
        "cap > 0 {return cap;} x}\""};
    char args[1024];
    for (size_t i = 0; i < sizeof(profiles) / sizeof(profiles[0]); ++i) {
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"ensures\":\"result <= cap\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "status", "definedness_unknown"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"requires\":\"x >= 0 && cap >= "
                 "0\",\"ensures\":\"result <= cap\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "PROVEN"));
        snprintf(args, sizeof(args),
                 "{\"action\":\"check\",%s,\"symbol\":\"f\",\"requires\":\"x >= 0 && cap >= "
                 "0\",\"ensures\":\"result == x\"}",
                 profiles[i]);
        ASSERT(verdict_is(NULL, args, "verdict", "DISPROVEN"));
    }
    PASS();
}

TEST(verify_rust_pattern) {
    ASSERT(verdict_is(NULL,
                      "{\"action\":\"check\",\"language\":\"rust\",\"symbol\":\"f\",\"source\":"
                      "\"fn f(Some:i32)->i32{Some}\",\"ensures\":\"result == Some\"}",
                      "status", "unsupported"));
    ASSERT(verdict_is(NULL,
                      "{\"action\":\"check\",\"language\":\"rust\",\"symbol\":\"f\",\"source\":"
                      "\"fn f(None:u8)->u8{None + 0}\",\"ensures\":\"result == None\"}",
                      "status", "unsupported"));
    PASS();
}

SUITE(verify) {
    RUN_TEST(verify_rust_pattern);
    RUN_TEST(verify_difference_guard);
    RUN_TEST(verify_word_source);
    RUN_TEST(verify_local_merge);
    RUN_TEST(verify_order_lemma_capabilities);
    RUN_TEST(verify_profiles_and_source);
    RUN_TEST(verify_conditional_fallback);
    RUN_TEST(verify_inductive_source);
    RUN_TEST(verify_loop_open_obligations);
    RUN_TEST(verify_parameter_drift);
    RUN_TEST(verify_profile_drift);
    RUN_TEST(verify_compare_invalid_contract);
    RUN_TEST(verify_ordered_splits);
    RUN_TEST(verify_split_last_arm);
    RUN_TEST(verify_split_hint);
    RUN_TEST(verify_c_nullness);
    RUN_TEST(verify_c_nullness_limits);
    RUN_TEST(verify_python_conditional_definedness);
    RUN_TEST(verify_stdlib_minmax);
    RUN_TEST(verify_stdlib_shifted_selection);
    RUN_TEST(verify_stdlib_clamp);
    RUN_TEST(verify_stdlib_rejections);
    RUN_TEST(verify_c_character_range);
    RUN_TEST(verify_scalar_declarations);
    RUN_TEST(verify_invalid_scalar_declarations);
    RUN_TEST(verify_c_character_assumption_change);
    RUN_TEST(verify_rust_const_call_rejected);
    RUN_TEST(verify_typescript_comment_lines);
    RUN_TEST(verify_python_documented_body);
    RUN_TEST(verify_predicate_conditions);
    RUN_TEST(verify_boolean_returns);
    RUN_TEST(verify_go_int_domain);
    RUN_TEST(verify_python_integer_negation);
    RUN_TEST(verify_python_comparison_chains);
    RUN_TEST(verify_boolean_rejections);
    RUN_TEST(verify_go_scalar);
    RUN_TEST(verify_four_profiles_replay);
    RUN_TEST(verify_declines_ambiguous_request);
    RUN_TEST(verify_indexed_snapshot);
}
