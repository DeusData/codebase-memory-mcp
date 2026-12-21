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
    char generation[64], pinned[512];
    ASSERT_EQ(cbm_store_generation(s, generation, sizeof(generation)), CBM_STORE_OK);
    snprintf(pinned, sizeof(pinned), "%s,\"expected_generation\":\"%s\"", blocked, generation);
    ASSERT(run_rule(s, pinned, NULL, "PROVEN", NULL));
    ASSERT(run_rule(
        s, "\"rule\":\"no_path\",\"from\":\"C\",\"to\":\"A\",\"expected_generation\":\"old\"", NULL,
        "UNKNOWN", NULL));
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

static char *scoped_request(cbm_store_t *s, const char *rule, const char *scope, const char *cert) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *o = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, o);
    yyjson_mut_obj_add_str(doc, o, "action", cert ? "replay" : "check");
    yyjson_mut_obj_add_str(doc, o, "rule", rule);
    yyjson_mut_obj_add_str(doc, o, "edge_type", "CALLS");
    yyjson_mut_obj_add_str(doc, o, "scope", scope);
    if (cert)
        yyjson_mut_obj_add_str(doc, o, "certificate", cert);
    char *args = yyjson_mut_write(doc, 0, NULL);
    char *response = hv_graph_check(s, "p", args);
    free(args);
    yyjson_mut_doc_free(doc);
    return response;
}

static bool scoped(cbm_store_t *s, const char *rule, const char *scope, const char *cert,
                   const char *verdict, char **save) {
    char *response = scoped_request(s, rule, scope, cert);
    yyjson_doc *doc = response ? yyjson_read(response, strlen(response), 0) : NULL;
    yyjson_val *o = yyjson_doc_get_root(doc);
    const char *proof = yyjson_get_str(yyjson_obj_get(o, "certificate"));
    bool ok = yyjson_equals_str(yyjson_obj_get(o, "verdict"), verdict);
    if (!strcmp(verdict, "UNKNOWN"))
        ok = ok && !proof;
    else
        ok = ok && proof && !strncmp(proof, "HG2.", 4);
    if (ok && save && proof) {
        *save = strdup(proof);
        ok = *save != NULL;
    }
    if (!ok)
        printf("expected %s, got %s\n", verdict, response ? response : "(null)");
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, response);
    return ok;
}

TEST(graph_sets_require_every_source_and_only_dot_descendants) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "ui.a"), b = add_node(s, "ui.deep.b");
    int64_t other = add_node(s, "ui2.c"), root = add_node(s, "ui");
    int64_t x = add_node(s, "db.x"), y = add_node(s, "db.y");
    ASSERT(a > 0 && b > 0 && other > 0 && root > 0 && x > 0 && y > 0);
    ASSERT(link_calls(s, other, x) && link_calls(s, root, y) && link_calls(s, a, b));
    const char *boundary = "{\"from\":[\"ui.*\"],\"to\":[\"db.x\",\"db.y\"]}";
    char *proof = NULL;
    ASSERT(scoped(s, "no_path", boundary, NULL, "PROVEN", &proof));
    ASSERT(scoped(s, "no_path", boundary, proof, "PROVEN", NULL));
    ASSERT(scoped(s, "no_path", "{\"from\":[\"ui.*\"],\"to\":[\"db.*\"]}", proof, "UNKNOWN", NULL));
    ASSERT(link_calls(s, b, y));
    ASSERT(scoped(s, "no_path", boundary, proof, "UNKNOWN", NULL));
    free(proof);
    char *witness = NULL;
    ASSERT(scoped(s, "no_path", boundary, NULL, "DISPROVEN", &witness));
    ASSERT(scoped(s, "no_path", boundary, witness, "DISPROVEN", NULL));
    free(witness);
    ASSERT(
        scoped(s, "no_path", "{\"from\":[\"ui.*\"],\"to\":[\"ui.*\"]}", NULL, "DISPROVEN", NULL));
    cbm_store_close(s);
    PASS();
}

TEST(graph_sets_wrapper_and_direct_exceptions) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "A"), b = add_node(s, "B"), w = add_node(s, "wrap.w");
    int64_t u = add_node(s, "wrap.u"), x = add_node(s, "db.x"), y = add_node(s, "db.y");
    ASSERT(a > 0 && b > 0 && w > 0 && u > 0 && x > 0 && y > 0);
    ASSERT(link_calls(s, a, w) && link_calls(s, b, u));
    const char *via = "{\"from\":[\"A\",\"B\"],\"to\":[\"db.*\"],\"via\":[\"wrap.*\"]}";
    const char *direct = "{\"to\":[\"db.*\"],\"via\":[\"wrap.*\"]}";
    ASSERT(scoped(s, "via", via, NULL, "UNKNOWN", NULL)); /* no path to protect */
    ASSERT(link_calls(s, w, x));
    /* Only A reaches db.x through wrap.w. B and db.y need not be connected. */
    char *one_pair = NULL;
    ASSERT(scoped(s, "via", via, NULL, "PROVEN", &one_pair));
    ASSERT(scoped(s, "via", via, one_pair, "PROVEN", NULL));
    free(one_pair);
    ASSERT(scoped(s, "direct", direct, NULL, "UNKNOWN", NULL)); /* db.y has no incoming edge */
    ASSERT(link_calls(s, u, y));
    char *proof = NULL;
    ASSERT(scoped(s, "via", via, NULL, "PROVEN", &proof));
    ASSERT(scoped(s, "via", via, proof, "PROVEN", NULL));
    proof[strlen(proof) - 1] = '!';
    ASSERT(scoped(s, "via", via, proof, "UNKNOWN", NULL));
    free(proof);
    ASSERT(scoped(s, "direct", direct, NULL, "PROVEN", NULL));
    ASSERT(link_calls(s, b, x));
    ASSERT(scoped(s, "via", via, NULL, "DISPROVEN", NULL));
    ASSERT(scoped(s, "direct", direct, NULL, "DISPROVEN", NULL));
    cbm_store_close(s);
    PASS();
}

TEST(graph_sets_exclusions_and_rejected_scopes) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "ui.a"), b = add_node(s, "ui.b"), x = add_node(s, "db.x");
    int64_t t = add_node(s, "test.t");
    ASSERT(a > 0 && b > 0 && x > 0 && t > 0);
    ASSERT(link_calls(s, a, t) && link_calls(s, t, x) && link_calls(s, x, t) &&
           link_calls(s, a, b));
    const char *safe = "{\"from\":[\"ui.*\"],\"to\":[\"db.*\"],\"exclude\":[\"test.*\"]}";
    ASSERT(scoped(s, "no_path", safe, NULL, "PROVEN", NULL));
    ASSERT(scoped(s, "acyclic", "{\"exclude\":[\"test.t\"]}", NULL, "PROVEN", NULL));
    ASSERT(scoped(s, "acyclic", "{\"exclude\":[\"ui.*\"]}", NULL, "DISPROVEN", NULL));
    const char *invalid[] = {"{}",
                             "[]",
                             "{\"to\":[\"ui.a\"]}",
                             "{\"from\":[],\"to\":[\"ui.b\"]}",
                             "{\"from\":[\"ui.a\",\"missing\"],\"to\":[\"db.x\"]}",
                             "{\"from\":[\"ui.*\",\"ui.a\"],\"to\":[\"db.x\"]}",
                             "{\"from\":[\"ui.a\"],\"to\":[\"db.x\"],\"to\":[\"db.x\"]}",
                             "{\"from\":[\"ui.a\"],\"to\":[\"db.x\"],\"extra\":[]}",
                             "{\"from\":[\"ui*\"],\"to\":[\"db.x\"]}",
                             "{\"from\":[\"ui.*\"],\"to\":[\"db.*\"],\"exclude\":[\"ui.*\"]}",
                             "{\"from\":[\"ui.a\"],\"to\":[\"ui.b\"],\"exclude\":[\"missing\"]}"};
    for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); ++i)
        ASSERT(scoped(s, "no_path", invalid[i], NULL, "UNKNOWN", NULL));
    ASSERT(scoped(s, "via", "{\"from\":[\"ui.*\"],\"to\":[\"db.*\"],\"via\":[\"ui.a\"]}", NULL,
                  "UNKNOWN", NULL));
    ASSERT(scoped(s, "acyclic", "{\"exclude\":[\"ui.*\",\"test.*\"]}", NULL, "UNKNOWN", NULL));
    cbm_store_close(s);
    PASS();
}

/* Compare every nonempty pair of endpoint sets, including overlapping sets,
 * with the union of single-pair results from the independent matrix oracle. */
static bool oracle_sets(unsigned mask, unsigned from, unsigned to, unsigned omitted) {
    for (unsigned i = 0; i < 3; i++)
        for (unsigned j = 0; j < 3; j++)
            if ((from & (1u << i)) && (to & (1u << j)) && oracle_path(mask, i, j, omitted))
                return true;
    return false;
}

TEST(graph_sets_three_vertex_oracle) {
    for (unsigned mask = 1; mask < 512; mask++) {
        hv_arc edges[9] = {0};
        uint8_t roles[3] = {0};
        hv_graph_work work = {0};
        hv_projection g = {.n = 3, .arcs = edges, .roles = roles, .work = &work};
        for (unsigned i = 0; i < 9; i++)
            if (mask & (1u << i))
                edges[g.m++] = (hv_arc){i / 3, i % 3};
        for (unsigned from = 1; from < 8; from++) {
            for (unsigned to = 1; to < 8; to++) {
                for (unsigned i = 0; i < 3; i++)
                    roles[i] = ((from >> i) & 1 ? HV_FROM : 0) | ((to >> i) & 1 ? HV_TO : 0);
                bool path = oracle_sets(mask, from, to, 3);
                g.rule = HV_NO_PATH;
                ASSERT(agrees(&g, path));
                if (roles[2])
                    continue;
                g.rule = HV_VIA;
                roles[2] = HV_THROUGH;
                work.no_connection = false;
                if (path)
                    ASSERT(agrees(&g, oracle_sets(mask, from, to, 2)));
                else {
                    ASSERT(hv_graph_derive(&g) == NULL);
                    ASSERT(work.no_connection);
                }
            }
        }
        g.rule = HV_DIRECT;
        const uint8_t approved[] = {HV_THROUGH, HV_THROUGH, HV_TO};
        g.roles = approved;
        if (mask & (0x49u << 2))
            ASSERT(agrees(&g, (mask & (1u << 8)) != 0));
    }
    PASS();
}

/* A shared tail must be visited once even if it is reachable from all k
 * sources. Doubling fan-in and tail length should double edge visits. */
TEST(graph_sets_linear_visits_and_replay) {
    for (uint32_t k = 64; k <= 128; k *= 2) {
        hv_arc edges[256] = {0};
        uint8_t roles[257] = {0};
        hv_graph_work work = {0};
        hv_projection g = {.rule = HV_NO_PATH,
                           .n = 2 * k + 1,
                           .m = 2 * k,
                           .arcs = edges,
                           .roles = roles,
                           .work = &work};
        for (uint32_t i = 0; i < k; ++i) {
            roles[i] = HV_FROM;
            edges[i] = (hv_arc){i, k};
            edges[k + i] = (hv_arc){k + i, k + ((i + 1) % k)};
        }
        roles[2 * k] = HV_TO;
        char *proof = hv_graph_derive(&g);
        ASSERT_NOT_NULL(proof);
        ASSERT_EQ(work.search_edges, 2 * g.m);
        work = (hv_graph_work){0};
        hv_graph_evidence ev = {0};
        ASSERT(hv_graph_recheck(&g, proof, &ev));
        ASSERT_EQ(work.search_edges, 0);
        ASSERT_EQ(work.checker_edges, g.m);
        ASSERT_EQ(ev.path_len, 0);
        cbm_free(CBM_MEM_CLASS_OTHER, proof);
    }
    PASS();
}

TEST(graph_sets_direct_rechecks_each_target) {
    /* Bypass the selector resolver. Repeated incoming edges to the same
     * target cannot stand in for an incoming edge to a different target. */
    hv_arc arcs[] = {{0, 2}, {1, 2}, {1, 3}};
    const uint8_t roles[] = {HV_THROUGH, HV_THROUGH, HV_TO, HV_TO};
    hv_projection g = {.rule = HV_DIRECT, .n = 4, .m = 1, .arcs = arcs, .roles = roles};
    hv_graph_evidence ev = {0};
    ASSERT_FALSE(hv_graph_recheck(&g, "d", &ev));
    g.m = 2;
    ASSERT_FALSE(hv_graph_recheck(&g, "d", &ev));
    g.m = 3;
    ASSERT(hv_graph_recheck(&g, "d", &ev));
    ASSERT_EQ(ev.path_len, 0);
    PASS();
}

TEST(graph_sets_reject_partial_evidence) {
    hv_arc arcs[] = {{0, 2}, {1, 3}, {2, 4}, {3, 4}};
    const uint8_t roles[] = {HV_FROM, HV_FROM, HV_THROUGH, HV_THROUGH, HV_TO};
    hv_projection g = {.rule = HV_VIA, .n = 5, .m = 4, .arcs = arcs, .roles = roles};
    hv_graph_evidence ev = {0};
    ASSERT(hv_graph_recheck(&g, "c00000w000001000003", &ev));
    ASSERT_EQ(ev.path_len, 0);
    ASSERT_FALSE(hv_graph_recheck(&g, "c00000", &ev));              /* no connection proof */
    ASSERT_FALSE(hv_graph_recheck(&g, "c00000w000001", &ev));       /* ends at wrapper */
    ASSERT_FALSE(hv_graph_recheck(&g, "c00000w000000000003", &ev)); /* discontinuous */
    ASSERT_FALSE(hv_graph_recheck(&g, "w000001000003", &ev));       /* crosses a wrapper */
    const uint8_t bypass[] = {HV_FROM, HV_FROM, HV_THROUGH, 0, HV_TO};
    g.roles = bypass;
    ASSERT_FALSE(hv_graph_recheck(&g, "c00000w000000000002", &ev)); /* ignores second source */
    ASSERT_FALSE(hv_graph_recheck(&g, "c00011w000000000002", &ev)); /* marks a target */
    g.rule = HV_DIRECT;
    ASSERT_FALSE(hv_graph_recheck(&g, "d", &ev));       /* one caller is disallowed */
    ASSERT_FALSE(hv_graph_recheck(&g, "w000002", &ev)); /* approved caller */
    PASS();
}

TEST(graph_sets_disclose_exclusions_and_bind_all_edges) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t a = add_node(s, "ui.a"), b = add_node(s, "ui.b"), x = add_node(s, "db.x");
    ASSERT(a > 0 && b > 0 && x > 0);
    ASSERT(link_calls(s, a, x) && link_calls(s, x, b));
    const char *scope = "{\"from\":[\"ui.*\"],\"to\":[\"db.*\"],\"exclude\":[\"ui.a\"]}";
    char *proof = NULL;
    ASSERT(scoped(s, "no_path", scope, NULL, "PROVEN", &proof));
    char *response = scoped_request(s, "no_path", scope, proof);
    ASSERT_NOT_NULL(response);
    yyjson_doc *doc = yyjson_read(response, strlen(response), 0);
    yyjson_val *root = yyjson_doc_get_root(doc);
    ASSERT(yyjson_equals_str(yyjson_obj_get(root, "verdict"), "PROVEN"));
    yyjson_val *counts = yyjson_obj_get(root, "scope_counts");
    yyjson_val *work = yyjson_obj_get(root, "work");
    yyjson_val *selectors = yyjson_obj_get(root, "selectors");
    ASSERT(yyjson_equals_str(yyjson_arr_get(yyjson_obj_get(selectors, "exclude"), 0), "ui.a"));
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(counts, "from")), 1);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(counts, "to")), 1);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(counts, "excluded_nodes")), 1);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(counts, "excluded_edges")), 1);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(work, "selector_checks")), 9);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(work, "projection_edges")), 2);
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(work, "checker_edge_visits")), 1);
    ASSERT(yyjson_is_uint(yyjson_obj_get(work, "search_edge_visits")));
    ASSERT_EQ(yyjson_get_uint(yyjson_obj_get(work, "search_edge_visits")), 0);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, response);
    ASSERT(link_calls(s, a, b)); /* excluded, but stale against the unfiltered projection */
    ASSERT(scoped(s, "no_path", scope, proof, "UNKNOWN", NULL));
    ASSERT(scoped(s, "no_path", scope, NULL, "PROVEN", NULL));
    free(proof);
    cbm_store_close(s);
    PASS();
}

TEST(graph_sets_bounded_selectors_and_legacy_separation) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    int64_t dst = add_node(s, "T");
    ASSERT(dst > 0);
    char selectors[256] = "";
    for (unsigned i = 0; i < 32; ++i) {
        char name[16], suffix[20];
        snprintf(name, sizeof(name), "n%u", i);
        int64_t src = add_node(s, name);
        ASSERT(src > 0 && link_calls(s, dst, src));
        snprintf(suffix, sizeof(suffix), "%s\"%s\"", i ? "," : "", name);
        strcat(selectors, suffix);
        if (i >= 30) {
            char request[320];
            snprintf(request, sizeof(request), "{\"from\":[%s],\"to\":[\"T\"]}", selectors);
            ASSERT(scoped(s, "no_path", request, NULL, i == 30 ? "PROVEN" : "UNKNOWN", NULL));
        }
    }
    const char *legacy = "\"rule\":\"no_path\",\"from\":\"n0\",\"to\":\"T\"";
    const char *scope = "{\"from\":[\"n0\"],\"to\":[\"T\"]}";
    char *proof = NULL;
    ASSERT(run_rule(s, legacy, NULL, "PROVEN", &proof));
    ASSERT(!strncmp(proof, "HG1.", 4));
    ASSERT(scoped(s, "no_path", scope, proof, "UNKNOWN", NULL));
    free(proof);
    ASSERT(scoped(s, "no_path", scope, NULL, "PROVEN", &proof));
    ASSERT(run_rule(s, legacy, proof, "UNKNOWN", NULL));
    free(proof);
    const char *mixed = "\"rule\":\"no_path\",\"from\":\"n0\",\"to\":\"T\","
                        "\"scope\":\"{\\\"from\\\":[\\\"n0\\\"],\\\"to\\\":[\\\"T\\\"]}\"";
    ASSERT(run_rule(s, mixed, NULL, "UNKNOWN", NULL));
    ASSERT(run_rule(s, "\"rule\":\"acyclic\",\"exclude\":\"T\"", NULL, "UNKNOWN", NULL));
    ASSERT(
        scoped(s, "no_path", "{\"from\":[\"n0\\u0000x\"],\"to\":[\"T\"]}", NULL, "UNKNOWN", NULL));
    ASSERT(scoped(s, "no_path", "{\"from\":[\"n0\"],\"to\":[false]}", NULL, "UNKNOWN", NULL));
    ASSERT(scoped(s, "no_path", "{\"from\":[\"n0\"],\"to\":[\"T\"],\"via\":[\"n1\"]}", NULL,
                  "UNKNOWN", NULL));
    cbm_store_close(s);
    PASS();
}

SUITE(verify_graph) {
    RUN_TEST(graph_sets_three_vertex_oracle);
    RUN_TEST(graph_sets_linear_visits_and_replay);
    RUN_TEST(graph_sets_direct_rechecks_each_target);
    RUN_TEST(graph_sets_reject_partial_evidence);
    RUN_TEST(graph_sets_disclose_exclusions_and_bind_all_edges);
    RUN_TEST(graph_sets_bounded_selectors_and_legacy_separation);
    RUN_TEST(graph_sets_require_every_source_and_only_dot_descendants);
    RUN_TEST(graph_sets_wrapper_and_direct_exceptions);
    RUN_TEST(graph_sets_exclusions_and_rejected_scopes);
    RUN_TEST(graph_three_vertex_oracle);
    RUN_TEST(graph_rejects_unsound_derivations);
    RUN_TEST(graph_closed_set_and_replay);
    RUN_TEST(graph_unresolved_empty_and_nonempty_self_path);
}
