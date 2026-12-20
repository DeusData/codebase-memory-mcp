#include "test_framework.h"
#include "verify/graph.h"
#include "verify/graph_internal.h"
#include "foundation/mem_core.h"

#include <yyjson/yyjson.h>

static int64_t add_node(cbm_store_t *s, const char *qn) {
    cbm_node_t n = {.project = "p", .name = qn, .qualified_name = qn, .label = "Function"};
    return cbm_store_upsert_node(s, &n);
}

static bool link_calls(cbm_store_t *s, int64_t a, int64_t b) {
    cbm_edge_t edge = {.project = "p", .source_id = a, .target_id = b, .type = "CALLS"};
    return cbm_store_insert_edge(s, &edge) > 0;
}

/* Evidence is deliberately printable, with no escaping needed in JSON. */
static bool run_rule(cbm_store_t *s, const char *fields, const char *replay, const char *verdict,
                     char **save) {
    char request[2048];
    int n =
        snprintf(request, sizeof(request), "{\"edge_type\":\"CALLS\",%s,\"action\":\"%s\"%s%s%s}",
                 fields, replay ? "replay" : "check", replay ? ",\"certificate\":\"" : "",
                 replay ? replay : "", replay ? "\"" : "");
    if (n < 0 || (size_t)n >= sizeof(request))
        return false;
    char *result = hv_graph_check(s, "p", request);
    yyjson_doc *doc = result ? yyjson_read(result, strlen(result), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool ok = yyjson_equals_str(yyjson_obj_get(root, "verdict"), verdict);
    const char *cert = yyjson_get_str(yyjson_obj_get(root, "certificate"));
    if (strcmp(verdict, "UNKNOWN") == 0)
        ok = ok && !cert;
    else
        ok = ok && cert && *cert;
    if (ok && save && cert) {
        *save = strdup(cert);
        ok = *save != NULL;
    }
    if (!ok)
        printf("expected %s, received %s\n", verdict, result ? result : "(null)");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    return ok;
}

static const char blocked[] = "\"rule\":\"no_path\",\"from\":\"C\",\"to\":\"A\"";
static const char guarded[] = "\"rule\":\"via\",\"from\":\"A\",\"to\":\"C\",\"via\":\"B\"";
static const char caller[] = "\"rule\":\"direct\",\"to\":\"C\",\"via\":\"B\"";
static const char dag[] = "\"rule\":\"acyclic\"";

TEST(graph_closed_set_and_replay) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "A"), b = add_node(s, "B"), c = add_node(s, "C");
    ASSERT(a > 0 && b > 0 && c > 0);
    ASSERT(link_calls(s, a, b) && link_calls(s, b, c));
    const char *rules[] = {blocked, guarded, caller, dag};
    for (size_t i = 0; i < sizeof(rules) / sizeof(*rules); i++) {
        char *proof = NULL;
        ASSERT(run_rule(s, rules[i], NULL, "PROVEN", &proof));
        ASSERT(run_rule(s, rules[i], proof, "PROVEN", NULL));
        ASSERT(run_rule(s, rules[(i + 1) % 4], proof, "UNKNOWN", NULL));
        proof[strlen(proof) - 1] = '!';
        ASSERT(run_rule(s, rules[i], proof, "UNKNOWN", NULL));
        free(proof);
    }
    char *old = NULL;
    ASSERT(run_rule(s, guarded, NULL, "PROVEN", &old));
    ASSERT(link_calls(s, a, c));
    ASSERT(run_rule(s, guarded, old, "UNKNOWN", NULL));
    free(old);
    ASSERT(link_calls(s, c, a));
    for (size_t i = 0; i < sizeof(rules) / sizeof(*rules); i++) {
        char *refutation = NULL;
        ASSERT(run_rule(s, rules[i], NULL, "DISPROVEN", &refutation));
        ASSERT(run_rule(s, rules[i], refutation, "DISPROVEN", NULL));
        refutation[strlen(refutation) - 1] = '!';
        ASSERT(run_rule(s, rules[i], refutation, "UNKNOWN", NULL));
        free(refutation);
    }
    cbm_store_close(s);
    PASS();
}

TEST(graph_unresolved_empty_and_nonempty_self_path) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "A"), b = add_node(s, "B");
    ASSERT(a > 0 && b > 0);
    ASSERT(run_rule(s, dag, NULL, "UNKNOWN", NULL));
    ASSERT(link_calls(s, a, b));
    ASSERT(run_rule(s, guarded, NULL, "UNKNOWN", NULL));
    ASSERT(run_rule(s, "\"rule\":\"direct\",\"to\":\"A\",\"via\":\"B\"", NULL, "UNKNOWN", NULL));
    ASSERT(run_rule(s, "\"rule\":\"acyclic\",\"rule\":\"via\"", NULL, "UNKNOWN", NULL));
    const char *self = "\"rule\":\"no_path\",\"from\":\"A\",\"to\":\"A\"";
    ASSERT(run_rule(s, self, NULL, "PROVEN", NULL));
    ASSERT(link_calls(s, a, a));
    ASSERT(run_rule(s, self, NULL, "DISPROVEN", NULL));
    ASSERT(run_rule(s, dag, NULL, "DISPROVEN", NULL));
    cbm_store_close(s);
    PASS();
}

/* Independent reference for positive-length reachability on all 511 nonempty
 * directed graphs of three nodes, including loops and disconnected vertices. */
static bool oracle_path(unsigned mask, unsigned from, unsigned to, unsigned omitted) {
    bool reachable[3][3] = {0};
    for (unsigned i = 0; i < 9; i++) {
        unsigned src = i / 3, dst = i % 3;
        reachable[src][dst] = src != omitted && dst != omitted && (mask & (1u << i));
    }
    for (unsigned k = 0; k < 3; k++)
        for (unsigned i = 0; i < 3; i++)
            for (unsigned j = 0; j < 3; j++)
                reachable[i][j] |= reachable[i][k] && reachable[k][j];
    return reachable[from][to];
}

static bool agrees(hv_projection *g, bool violation) {
    char *proof = hv_graph_derive(g);
    hv_graph_evidence ev = {0};
    bool ok = proof && hv_graph_recheck(g, proof, &ev) && (ev.path_len != 0) == violation;
    cbm_free(CBM_MEM_CLASS_OTHER, proof);
    cbm_free(CBM_MEM_CLASS_OTHER, ev.path);
    return ok;
}

TEST(graph_three_vertex_oracle) {
    for (unsigned mask = 1; mask < 512; mask++) {
        hv_arc edges[9] = {0};
        hv_projection g = {.n = 3, .arcs = edges};
        for (unsigned i = 0; i < 9; i++)
            if (mask & (1u << i))
                edges[g.m++] = (hv_arc){i / 3, i % 3};
        bool cycle = false;
        for (g.from = 0; g.from < 3; g.from++) {
            cycle |= oracle_path(mask, g.from, g.from, 3);
            for (g.to = 0; g.to < 3; g.to++) {
                g.rule = HV_NO_PATH;
                ASSERT(agrees(&g, oracle_path(mask, g.from, g.to, 3)));
                g.rule = HV_VIA;
                for (g.via = 0; g.via < 3; g.via++)
                    if (g.via != g.from && g.via != g.to)
                        ASSERT(agrees(&g, oracle_path(mask, g.from, g.to, g.via)));
            }
        }
        g.rule = HV_ACYCLIC;
        ASSERT(agrees(&g, cycle));
        g.rule = HV_DIRECT;
        for (g.to = 0; g.to < 3; g.to++) {
            unsigned incoming = mask & (0x49u << g.to);
            if (!incoming)
                continue;
            for (g.via = 0; g.via < 3; g.via++)
                ASSERT(agrees(&g, (incoming & ~(1u << (3 * g.via + g.to))) != 0));
        }
    }
    PASS();
}

TEST(graph_rejects_unsound_derivations) {
    hv_arc arcs[] = {{0, 1}, {1, 2}};
    hv_projection g = {.n = 3, .m = 2, .arcs = arcs, .rule = HV_NO_PATH, .from = 0, .to = 2};
    hv_graph_evidence ev = {0};
    ASSERT_FALSE(hv_graph_recheck(&g, "c000", &ev));                /* no successor of the source */
    ASSERT_FALSE(hv_graph_recheck(&g, "c010", &ev));                /* missing transitive edge */
    ASSERT_FALSE(hv_graph_recheck(&g, "w000001", &ev));             /* wrong start */
    ASSERT_FALSE(hv_graph_recheck(&g, "w000000000000000001", &ev)); /* discontinuity */
    ASSERT_FALSE(hv_graph_recheck(&g, "wffffff", &ev));
    ASSERT_FALSE(hv_graph_recheck(&g, "w", &ev));
    g.rule = HV_VIA;
    g.via = 1;
    ASSERT_FALSE(hv_graph_recheck(&g, "w000000000001", &ev)); /* uses wrapper */
    g.rule = HV_ACYCLIC;
    ASSERT_FALSE(hv_graph_recheck(&g, "r000000000001000001", &ev)); /* equal ranks */
    ASSERT_FALSE(hv_graph_recheck(&g, "w000000000001", &ev));       /* open path */
    g.rule = HV_DIRECT;
    g.via = 0;
    ASSERT_FALSE(hv_graph_recheck(&g, "d", &ev)); /* wrong approved caller */
    PASS();
}

SUITE(verify_graph) {
    RUN_TEST(graph_three_vertex_oracle);
    RUN_TEST(graph_rejects_unsound_derivations);
    RUN_TEST(graph_closed_set_and_replay);
    RUN_TEST(graph_unresolved_empty_and_nonempty_self_path);
}
