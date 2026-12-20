/*
 * Independent implementations of bucket(x) = clamp(x, 0, N). Each comparison
 * adds one return path and one constant-sized contradiction. Check replay work
 * for this family only. Search work on arbitrary constraints can be nonlinear.
 */
#include "test_framework.h"
#include "foundation/json_writer.h"
#include "verify/api.h"

typedef struct {
    const char *language, *header, *test, *tail;
} scale_case;

static const scale_case profiles[] = {
    {"c", "int bucket(int x){\n", "if(x < %d) return %d;\n", "return %d; }"},
    {"python", "def bucket(x: int):\n", "    if x < %d: return %d\n", "    return %d\n"},
    {"rust", "fn bucket(x: i32) -> i32 {\n", "if x < %d { return %d; }\n", "%d }"},
    {"typescript", "export function bucket(x:number):number {\n", "if (x < %d) { return %d; }\n",
     "return %d; }"}};

enum { PROFILE_COUNT = sizeof(profiles) / sizeof(profiles[0]), SMALL = 16, LARGE = 32 };

static bool build_bucket(const scale_case *profile, int n, char *source, size_t cap) {
    size_t used = strlen(profile->header);
    if (used >= cap)
        return false;
    memcpy(source, profile->header, used);
    for (int i = 0; i < n; ++i) {
        int wrote = snprintf(source + used, cap - used, profile->test, i + 1, i);
        if (wrote <= 0 || (size_t)wrote >= cap - used)
            return false;
        used += (size_t)wrote;
    }
    int wrote = snprintf(source + used, cap - used, profile->tail, n);
    return wrote > 0 && (size_t)wrote < cap - used;
}

/* Every request goes through the production JSON service. A replay uses
 * only the certificate and the original source claim, with no ledger. */
static yyjson_doc *run_bucket(int profile, int n, const char *op, const char *certificate) {
    char source[2048], post[64];
    if (!build_bucket(&profiles[profile], n, source, sizeof(source)))
        return NULL;
    snprintf(post, sizeof(post), "result %s %d", op, n);
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(d);
    yyjson_mut_doc_set_root(d, o);
    bool ok = yyjson_mut_obj_add_str(d, o, "action", certificate ? "replay" : "check") &&
              yyjson_mut_obj_add_str(d, o, "language", profiles[profile].language) &&
              yyjson_mut_obj_add_str(d, o, "source", source) &&
              yyjson_mut_obj_add_str(d, o, "symbol", "bucket") &&
              yyjson_mut_obj_add_str(d, o, "ensures", post) &&
              (!certificate || yyjson_mut_obj_add_str(d, o, "certificate", certificate));
    char *args = ok ? yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL) : NULL;
    yyjson_mut_doc_free(d);
    char *answer = args ? cbm_verify(NULL, NULL, args) : NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, args);
    yyjson_doc *doc = answer ? yyjson_read(answer, strlen(answer), 0) : NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, answer);
    return doc;
}

static int checked_steps(int profile, int n) {
    yyjson_doc *doc = run_bucket(profile, n, "<=", NULL);
    yyjson_val *root = yyjson_doc_get_root(doc);
    const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
    int steps = yyjson_get_int(yyjson_obj_get(root, "steps"));
    bool ok = cert && yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN") &&
              yyjson_equals_str(yyjson_obj_get(root, "evidence"), "proof");
    if (ok) {
        yyjson_doc *replayed = run_bucket(profile, n, "<=", cert);
        yyjson_val *check = yyjson_doc_get_root(replayed);
        ok = yyjson_is_true(yyjson_obj_get(check, "replay")) &&
             yyjson_equals_str(yyjson_obj_get(check, "verdict"), "PROVEN") &&
             yyjson_equals_str(yyjson_obj_get(check, "certificate"), cert) &&
             yyjson_get_int(yyjson_obj_get(check, "steps")) == steps;
        yyjson_doc_free(replayed);
    }
    yyjson_doc_free(doc);
    return ok ? steps : -1;
}

TEST(verify_scale_linear_replay) {
    int expected_small = 0, expected_large = 0;
    for (int i = 0; i < PROFILE_COUNT; i++) {
        int small = checked_steps(i, SMALL);
        int large = checked_steps(i, LARGE);
        /* Require nontrivial work and the same growth across language
         * adapters. Keep fixed setup overhead separate from the slope. */
        ASSERT_GTE(small, 2 * SMALL + 1);
        ASSERT_GTE(large * 100, small * 145);
        ASSERT(large * 100 <= small * 275);
        if (i == 0) {
            expected_small = small;
            expected_large = large;
        }
        ASSERT_EQ(small, expected_small);
        ASSERT_EQ(large, expected_large);
    }
    PASS();
}

TEST(verify_scale_cross_profile_counterexample) {
    for (int i = 0; i < PROFILE_COUNT; i++) {
        yyjson_doc *doc = run_bucket(i, LARGE, "<", NULL);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "DISPROVEN"));
        yyjson_val *witness = yyjson_obj_get(root, "witness");
        yyjson_val *inputs = yyjson_obj_get(witness, "inputs");
        ASSERT_GTE(yyjson_get_sint(yyjson_obj_get(inputs, "x")), LARGE);
        ASSERT_EQ(yyjson_get_sint(yyjson_obj_get(witness, "result")), LARGE);
        const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
        ASSERT_NOT_NULL(cert);
        yyjson_doc *verified = run_bucket(i, LARGE, "<", cert);
        ASSERT(yyjson_equals_str(yyjson_obj_get(yyjson_doc_get_root(verified), "verdict"),
                                 "DISPROVEN"));
        yyjson_doc_free(verified);
        /* Even identical line maps and normalized control flow in another
         * profile cannot justify reusing an artifact bound to different bytes. */
        yyjson_doc *foreign = run_bucket((i + 1) % PROFILE_COUNT, LARGE, "<", cert);
        yyjson_val *other = yyjson_doc_get_root(foreign);
        ASSERT(yyjson_equals_str(yyjson_obj_get(other, "verdict"), "UNKNOWN"));
        ASSERT(yyjson_equals_str(yyjson_obj_get(other, "status"), "stale"));
        ASSERT_NULL(yyjson_obj_get(other, "certificate"));
        yyjson_doc_free(foreign);
        yyjson_doc_free(doc);
    }
    PASS();
}

TEST(verify_scale_nesting_limit) {
    for (int i = 0; i < PROFILE_COUNT; i++) {
        yyjson_doc *doc = run_bucket(i, LARGE + 1, "<=", NULL);
        yyjson_val *root = yyjson_doc_get_root(doc);
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "UNKNOWN"));
        ASSERT(yyjson_equals_str(yyjson_obj_get(root, "evidence"), "none"));
        ASSERT_NULL(yyjson_obj_get(root, "certificate"));
        const char *reason = yyjson_get_str(yyjson_obj_get(root, "reason"));
        ASSERT(reason && strstr(reason, "budget"));
        yyjson_doc_free(doc);
    }
    PASS();
}

SUITE(verify_scale) {
    RUN_TEST(verify_scale_linear_replay);
    RUN_TEST(verify_scale_cross_profile_counterexample);
    RUN_TEST(verify_scale_nesting_limit);
}
