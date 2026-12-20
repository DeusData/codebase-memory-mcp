#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/protocol.h"
#include <yyjson/yyjson.h>

#define REGISTRY                                                                           \
    "{\"states\":[\"new\",\"registering\",\"ready\"],\"initial\":\"new\","                 \
    "\"accept\":[\"ready\"],\"objects\":[\"registry\"],"                                   \
    "\"transitions\":[[\"new\",\"insert\",\"registering\"],"                               \
    "[\"registering\",\"insert\",\"registering\"],[\"registering\",\"freeze\",\"ready\"]," \
    "[\"ready\",\"lookup\",\"ready\"]],\"blocks\":["                                       \
    "{\"object\":\"registry\",\"event\":\"insert\",\"next\":[0,1]},"
#define FREEZE "{\"object\":\"registry\",\"event\":\"freeze\",\"next\":[2]},"
#define LOOKUP "{\"object\":\"registry\",\"event\":\"lookup\",\"next\":[]}]}"

static const char registry[] = REGISTRY FREEZE LOOKUP;
static const char unready[] = REGISTRY LOOKUP;

#define RESOURCES                                                                     \
    "{\"objects\":[\"a\",\"b\"],\"states\":[\"idle\",\"live\",\"closed\"],"           \
    "\"initial\":\"idle\",\"accept\":[\"idle\",\"closed\"],"                          \
    "\"transitions\":[[\"idle\",\"open\",\"live\"],[\"live\",\"close\",\"closed\"]]," \
    "\"blocks\":[{\"object\":\"a\",\"event\":\"open\",\"next\":[1,3]},"               \
    "{\"object\":\"b\",\"event\":\"open\",\"next\":[2]},"
#define CLEANUP "{\"object\":\"a\",\"event\":\"close\",\"next\":[]}]}"

static const char cleaned[] =
    RESOURCES "{\"object\":\"b\",\"event\":\"close\",\"next\":[3]}," CLEANUP;
static const char leak[] = RESOURCES "{\"next\":[3]}," CLEANUP;

static bool protocol_verdict(const char *model, const char *cert, const char *verdict,
                             const char *object, char **save) {
    char *result = hv_protocol_check(model, cert);
    yyjson_doc *doc = result ? yyjson_read(result, strlen(result), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool ok = yyjson_equals_str(yyjson_obj_get(root, "verdict"), verdict) &&
              yyjson_equals_str(yyjson_obj_get(root, "subject"), "model");
    if (object) {
        yyjson_val *witness = yyjson_obj_get(root, "witness");
        ok = ok && yyjson_equals_str(yyjson_obj_get(witness, "object"), object) &&
             yyjson_arr_size(yyjson_obj_get(witness, "path")) > 0;
    }
    const char *proof = yyjson_get_str(yyjson_obj_get(root, "certificate"));
    if (!strcmp(verdict, "UNKNOWN"))
        ok = ok && !proof;
    else
        ok = ok && proof && *proof && (!cert || !strcmp(proof, cert));
    if (ok && save && proof) {
        *save = strdup(proof);
        ok = *save != NULL;
    }
    if (!ok)
        printf("expected %s, got %s\n", verdict, result ? result : "(null)");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

TEST(protocol_registry_lifecycle) {
    char *proof = NULL;
    ASSERT(protocol_verdict(registry, NULL, "PROVEN", NULL, &proof));
    ASSERT(protocol_verdict(registry, proof, "PROVEN", NULL, NULL));
    ASSERT(protocol_verdict(unready, proof, "UNKNOWN", NULL, NULL));
    memset(proof + strlen(proof) - 8, '0', 8);
    ASSERT(protocol_verdict(registry, proof, "UNKNOWN", NULL, NULL));
    free(proof);
    char *witness = NULL;
    ASSERT(protocol_verdict(unready, NULL, "DISPROVEN", "registry", &witness));
    ASSERT(protocol_verdict(unready, witness, "DISPROVEN", "registry", NULL));
    witness[strlen(witness) - 1] = '0';
    ASSERT(protocol_verdict(unready, witness, "UNKNOWN", NULL, NULL));
    free(witness);
    PASS();
}

TEST(protocol_cleanup_is_per_object_and_per_path) {
    ASSERT(protocol_verdict(cleaned, NULL, "PROVEN", NULL, NULL));
    char *witness = NULL;
    ASSERT(protocol_verdict(leak, NULL, "DISPROVEN", "b", &witness));
    ASSERT(protocol_verdict(leak, witness, "DISPROVEN", "b", NULL));
    ASSERT(protocol_verdict(cleaned, witness, "UNKNOWN", NULL, NULL));
    free(witness);
    PASS();
}

TEST(protocol_refuses_incomplete_or_ambiguous_models) {
    const char *bad[] = {
        "{}",
        REGISTRY "{\"next\":[8]}]}",
        REGISTRY "{\"next\":[]},{\"next\":[]}]}",
        REGISTRY "{\"object\":\"other\",\"event\":\"lookup\",\"next\":[]}]}",
        REGISTRY "{\"next\":[0]}]}",
        REGISTRY "{\"event\":\"freeze\",\"next\":[]}]}",
        REGISTRY "{\"next\":[],\"next\":[]}]}",
        REGISTRY "{\"next\":[],\"condition\":false}]}",
        "{\"objects\":[\"a\"],\"states\":[\"idle\"],\"initial\":\"idle\",\"accept\":[\"idle\"],"
        "\"transitions\":[[\"idle\",\"use\",\"idle\"],[\"idle\",\"use\",\"idle\"]],"
        "\"blocks\":[{\"object\":\"a\",\"event\":\"use\",\"next\":[]}]}"};
    for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
        ASSERT(protocol_verdict(bad[i], NULL, "UNKNOWN", NULL, NULL));
    ASSERT(protocol_verdict(registry, "", "UNKNOWN", NULL, NULL));
    PASS();
}

/* Reference checker keeps the whole pair of objects as a joint two-bit
 * state, unlike the independent product searches. Edges allow skipping
 * the inner resource or acquiring and releasing it repeatedly. */
static bool joint_accepts(const unsigned event[4]) {
    const unsigned outgoing[4] = {10, 4, 10, 0}; /* 0 -> {1,3}, 1 -> 2, 2 -> {1,3} */
    bool seen[4][4] = {{true}};
    bool changed;
    do {
        changed = false;
        for (unsigned pc = 0; pc < 4; pc++) {
            for (unsigned live = 0; live < 4; live++) {
                if (!seen[pc][live])
                    continue;
                unsigned bit = 1u << (event[pc] / 2);
                bool closing = (event[pc] & 1u) != 0;
                if (((live & bit) != 0) != closing)
                    return false;
                unsigned post = live ^ bit;
                if (!outgoing[pc] && post)
                    return false;
                for (unsigned next = 0; next < 4; next++) {
                    if (!(outgoing[pc] & (1u << next)) || seen[next][post])
                        continue;
                    seen[next][post] = true;
                    changed = true;
                }
            }
        }
    } while (changed);
    return true;
}

TEST(protocol_agrees_with_joint_state_oracle) {
    unsigned good = 0, bad = 0;
    for (unsigned code = 0; code < 256; code++) {
        unsigned event[4], used = 0;
        const char *names[4], *actions[4];
        for (unsigned i = 0; i < 4; i++) {
            event[i] = (code >> (2 * i)) & 3u;
            used |= 1u << (event[i] / 2);
            names[i] = event[i] < 2 ? "a" : "b";
            actions[i] = (event[i] & 1) ? "close" : "open";
        }
        if (used != 3)
            continue; /* enumerate exactly the two-object domain */
        char model[640];
        int n = snprintf(
            model, sizeof(model),
            "{\"states\":[\"idle\",\"live\"],\"initial\":\"idle\",\"accept\":[\"idle\"],"
            "\"objects\":[\"a\",\"b\"],\"transitions\":[[\"idle\",\"open\",\"live\"],[\"live\","
            "\"close\",\"idle\"]],"
            "\"blocks\":[{\"object\":\"%s\",\"event\":\"%s\",\"next\":[1,3]},"
            "{\"object\":\"%s\",\"event\":\"%s\",\"next\":[2]},"
            "{\"object\":\"%s\",\"event\":\"%s\",\"next\":[1,3]},"
            "{\"object\":\"%s\",\"event\":\"%s\",\"next\":[]}]}",
            names[0], actions[0], names[1], actions[1], names[2], actions[2], names[3], actions[3]);
        ASSERT(n > 0 && (size_t)n < sizeof(model));
        bool accepted = joint_accepts(event);
        ASSERT(protocol_verdict(model, NULL, accepted ? "PROVEN" : "DISPROVEN", NULL, NULL));
        if (accepted)
            good++;
        else
            bad++;
    }
    ASSERT_EQ(good, 2);
    ASSERT_EQ(bad, 222);
    PASS();
}

SUITE(verify_protocol) {
    RUN_TEST(protocol_agrees_with_joint_state_oracle);
    RUN_TEST(protocol_registry_lifecycle);
    RUN_TEST(protocol_cleanup_is_per_object_and_per_path);
    RUN_TEST(protocol_refuses_incomplete_or_ambiguous_models);
}
