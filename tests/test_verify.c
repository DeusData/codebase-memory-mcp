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
    RUN_TEST(verify_profiles_and_source);
    RUN_TEST(verify_conditional_fallback);
    RUN_TEST(verify_inductive_source);
    RUN_TEST(verify_loop_open_obligations);
    RUN_TEST(verify_parameter_drift);
    RUN_TEST(verify_profile_drift);
    RUN_TEST(verify_compare_invalid_contract);
    RUN_TEST(verify_four_profiles_replay);
    RUN_TEST(verify_declines_ambiguous_request);
    RUN_TEST(verify_indexed_snapshot);
}
