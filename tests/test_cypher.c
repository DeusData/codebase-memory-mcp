/*
 * test_cypher.c — Tests for the Cypher query engine.
 *
 * Ported from internal/cypher/cypher_test.go (1016 LOC).
 * Covers lexer, parser, and end-to-end execution.
 */
#include "test_framework.h"
#include "../src/foundation/compat.h"
#include "../src/foundation/compat_thread.h"
#include <cypher/cypher.h>
#include <store/store.h>
#include <limits.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#ifndef _WIN32
#include <sys/wait.h> /* fork/waitpid crash-isolation for the projection-width guard */
#include <unistd.h>
#endif

/* ══════════════════════════════════════════════════════════════════
 *  LEXER TESTS
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_lex_simple_match) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("MATCH (n:Function)", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);

    /* MATCH ( n : Function ) EOF */
    ASSERT_GTE(r.count, 6);
    ASSERT_EQ(r.tokens[0].type, TOK_MATCH);
    ASSERT_EQ(r.tokens[1].type, TOK_LPAREN);
    ASSERT_EQ(r.tokens[2].type, TOK_IDENT);
    ASSERT_STR_EQ(r.tokens[2].text, "n");
    ASSERT_EQ(r.tokens[3].type, TOK_COLON);
    ASSERT_EQ(r.tokens[4].type, TOK_IDENT);
    ASSERT_STR_EQ(r.tokens[4].text, "Function");
    ASSERT_EQ(r.tokens[5].type, TOK_RPAREN);

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_relationship) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("-[:CALLS]->", &r);
    ASSERT_EQ(rc, 0);

    /* - [ : CALLS ] - > EOF */
    ASSERT_GTE(r.count, 7);
    ASSERT_EQ(r.tokens[0].type, TOK_DASH);
    ASSERT_EQ(r.tokens[1].type, TOK_LBRACKET);
    ASSERT_EQ(r.tokens[2].type, TOK_COLON);
    ASSERT_EQ(r.tokens[3].type, TOK_IDENT);
    ASSERT_STR_EQ(r.tokens[3].text, "CALLS");
    ASSERT_EQ(r.tokens[4].type, TOK_RBRACKET);
    ASSERT_EQ(r.tokens[5].type, TOK_DASH);
    ASSERT_EQ(r.tokens[6].type, TOK_GT);

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_string_literal) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("\"hello world\"", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 1);
    ASSERT_EQ(r.tokens[0].type, TOK_STRING);
    ASSERT_STR_EQ(r.tokens[0].text, "hello world");

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_single_quote_string) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("'hello'", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.tokens[0].type, TOK_STRING);
    ASSERT_STR_EQ(r.tokens[0].text, "hello");

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_string_overflow) {
    /* Build a string literal longer than 4096 bytes to verify we don't
     * overflow the stack buffer in lex_string_literal. */
    const int big = 5000;
    /* query: "AAAA...A"  (quotes included) */
    char *query = malloc(big + 3); /* quote + big chars + quote + NUL */
    ASSERT_NOT_NULL(query);
    query[0] = '"';
    memset(query + 1, 'A', big);
    query[big + 1] = '"';
    query[big + 2] = '\0';

    cbm_lex_result_t r = {0};
    int rc = cbm_lex(query, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_GTE(r.count, 1);
    ASSERT_EQ(r.tokens[0].type, TOK_STRING);
    /* The string should be truncated to CBM_SZ_4K - 1 (4095) characters. */
    ASSERT_EQ((int)strlen(r.tokens[0].text), 4095);

    cbm_lex_free(&r);
    free(query);
    PASS();
}

TEST(cypher_lex_number) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("42 3.14", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 2);
    ASSERT_EQ(r.tokens[0].type, TOK_NUMBER);
    ASSERT_STR_EQ(r.tokens[0].text, "42");
    ASSERT_EQ(r.tokens[1].type, TOK_NUMBER);
    ASSERT_STR_EQ(r.tokens[1].text, "3.14");

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_operators) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("= =~ >= <= ..", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 5);
    ASSERT_EQ(r.tokens[0].type, TOK_EQ);
    ASSERT_EQ(r.tokens[1].type, TOK_EQTILDE);
    ASSERT_EQ(r.tokens[2].type, TOK_GTE);
    ASSERT_EQ(r.tokens[3].type, TOK_LTE);
    ASSERT_EQ(r.tokens[4].type, TOK_DOTDOT);

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_keywords_case_insensitive) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("match WHERE Return limit", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.tokens[0].type, TOK_MATCH);
    ASSERT_EQ(r.tokens[1].type, TOK_WHERE);
    ASSERT_EQ(r.tokens[2].type, TOK_RETURN);
    ASSERT_EQ(r.tokens[3].type, TOK_LIMIT);

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_pipe_and_star) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("[:TYPE1|TYPE2*1..3]", &r);
    ASSERT_EQ(rc, 0);

    /* [ : TYPE1 | TYPE2 * 1 .. 3 ] */
    ASSERT_GTE(r.count, 9);
    ASSERT_EQ(r.tokens[3].type, TOK_PIPE);
    ASSERT_EQ(r.tokens[5].type, TOK_STAR);
    ASSERT_EQ(r.tokens[6].type, TOK_NUMBER);
    ASSERT_STR_EQ(r.tokens[6].text, "1");
    ASSERT_EQ(r.tokens[7].type, TOK_DOTDOT);
    ASSERT_EQ(r.tokens[8].type, TOK_NUMBER);
    ASSERT_STR_EQ(r.tokens[8].text, "3");

    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_full_query) {
    const char *q = "MATCH (f:Function)-[:CALLS]->(g:Function) "
                    "WHERE f.name =~ \".*Order.*\" "
                    "RETURN f.name, g.name LIMIT 10";
    cbm_lex_result_t r = {0};
    int rc = cbm_lex(q, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    /* Should have many tokens; just check it doesn't crash */
    ASSERT_GT(r.count, 20);

    cbm_lex_free(&r);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PARSER TESTS
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_parse_simple_node) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(err);
    ASSERT_NOT_NULL(q);

    ASSERT_EQ(cbm_query_pattern(q).node_count, 1);
    ASSERT_EQ(cbm_query_pattern(q).rel_count, 0);
    ASSERT_STR_EQ(cbm_query_pattern(q).nodes[0].variable, "f");
    ASSERT_STR_EQ(cbm_query_pattern(q).nodes[0].label, "Function");

    cbm_query_free(q);
    PASS();
}

/* Trailing input must be an error, never a silent drop. The parser used to
 * stop at the first thing it did not understand and report success, so the
 * engine answered from the fragment it had parsed. */
TEST(cypher_parse_rejects_trailing_tokens) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name AS n BANANA SPLIT 99", &q, &err);
    ASSERT_NEQ(rc, 0);
    ASSERT_NOT_NULL(err);
    ASSERT_NULL(q);

    /* The message must name what actually stopped the parse, and must not
     * mention WITH: this query has no WITH in it anywhere. */
    ASSERT(strstr(err, "BANANA") != NULL);
    ASSERT(strstr(err, "WITH") == NULL);

    free(err);
    PASS();
}

TEST(cypher_parse_rejects_match_after_with) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) "
                              "OPTIONAL MATCH (a)-[:CALLS]->(f) "
                              "WITH f, count(a) AS calls "
                              "OPTIONAL MATCH (b)-[:USAGE]->(f) "
                              "WITH f, calls, count(b) AS usages "
                              "WHERE calls = 0 AND usages = 0 "
                              "RETURN f.name AS n",
                              &q, &err);
    ASSERT_NEQ(rc, 0);
    ASSERT_NOT_NULL(err);
    ASSERT_NULL(q);
    /* The refusal names the reason: the unread tail starts with a MATCH after
     * a WITH stage. */
    ASSERT(strstr(err, "a MATCH after WITH is not supported") != NULL);

    free(err);
    PASS();
}

/* The guard must not reject a query that is simply finished. One WITH, a
 * WHERE after it and a RETURN is the shape the grammar does support. */
TEST(cypher_parse_accepts_single_with_clause) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) "
                              "WITH f, f.name AS n "
                              "WHERE n = 'buildTree' "
                              "RETURN n",
                              &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(err);
    ASSERT_NOT_NULL(q);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_relationship_outbound) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function)-[:CALLS]->(g:Function)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_EQ(cbm_query_pattern(q).node_count, 2);
    ASSERT_EQ(cbm_query_pattern(q).rel_count, 1);
    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].types[0], "CALLS");
    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].direction, "outbound");
    ASSERT_EQ(cbm_query_pattern(q).rels[0].min_hops, 1);
    ASSERT_EQ(cbm_query_pattern(q).rels[0].max_hops, 1);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_relationship_inbound) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function)<-[:CALLS]-(g:Function)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].direction, "inbound");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_relationship_any) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function)-[:CALLS]-(g:Function)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].direction, "any");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_variable_length) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function)-[:CALLS*1..3]->(g:Function)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_EQ(cbm_query_pattern(q).rels[0].min_hops, 1);
    ASSERT_EQ(cbm_query_pattern(q).rels[0].max_hops, 3);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_variable_length_unbounded) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f)-[:CALLS*]->(g)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_EQ(cbm_query_pattern(q).rels[0].min_hops, 1);
    ASSERT_EQ(cbm_query_pattern(q).rels[0].max_hops, 0); /* 0 = unbounded */

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_multiple_edge_types) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f)-[:CALLS|HTTP_CALLS]->(g)", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);

    ASSERT_EQ(cbm_query_pattern(q).rels[0].type_count, 2);
    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].types[0], "CALLS");
    ASSERT_STR_EQ(cbm_query_pattern(q).rels[0].types[1], "HTTP_CALLS");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_where_clause) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) WHERE f.name = \"Foo\"", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.variable, "f");
    ASSERT_STR_EQ(q->where->root->cond.property, "name");
    ASSERT_STR_EQ(q->where->root->cond.op, "=");
    ASSERT_STR_EQ(q->where->root->cond.value, "Foo");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_where_regex) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) WHERE f.name =~ \".*Order.*\"", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, "=~");
    ASSERT_STR_EQ(q->where->root->cond.value, ".*Order.*");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_where_and) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) WHERE f.name = \"A\" AND f.label = \"Function\"",
                              &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_AND);
    ASSERT_NOT_NULL(q->where->root->left);
    ASSERT_NOT_NULL(q->where->root->right);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_return_simple) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name, f.qualified_name", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->ret);
    ASSERT_EQ(q->ret->count, 2);
    ASSERT_STR_EQ(q->ret->items[0].variable, "f");
    ASSERT_STR_EQ(q->ret->items[0].property, "name");
    ASSERT_STR_EQ(q->ret->items[1].property, "qualified_name");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_return_count) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f)-[:CALLS]->(g) RETURN f.name, COUNT(g) AS cnt", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->count, 2);
    ASSERT_NOT_NULL(q->ret->items[1].func);
    ASSERT_STR_EQ(q->ret->items[1].func, "COUNT");
    ASSERT_STR_EQ(q->ret->items[1].alias, "cnt");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_return_order_limit) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f:Function) RETURN f.name ORDER BY f.name DESC LIMIT 5", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->order_key_count, 1);
    ASSERT_STR_EQ(q->ret->order_keys[0], "f.name");
    ASSERT(q->ret->order_descs[0]);
    ASSERT_EQ(q->ret->limit, 5);

    cbm_query_free(q);
    PASS();
}

/* #1334: every ORDER BY key is parsed (per-key direction) and the LIMIT that
 * follows the key list is consumed instead of silently dropped. */
TEST(cypher_parse_multikey_order_by_issue1334) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(
        "MATCH (f:Function) RETURN f.name ORDER BY f.complexity DESC, f.name ASC LIMIT 5", &q,
        &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->order_key_count, 2);
    ASSERT_STR_EQ(q->ret->order_keys[0], "f.complexity");
    ASSERT(q->ret->order_descs[0]);
    ASSERT_STR_EQ(q->ret->order_keys[1], "f.name");
    ASSERT_FALSE(q->ret->order_descs[1]);
    ASSERT_EQ(q->ret->limit, 5);

    cbm_query_free(q);
    PASS();
}

/* #1334: more keys than the modeled maximum is a loud parse error - the old
 * failure mode (ignore the remainder, drop the LIMIT) must never come back. */
TEST(cypher_parse_order_by_over_cap_rejected_issue1334) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name ORDER BY "
                              "f.a, f.b, f.c, f.d, f.e, f.f, f.g, f.h, f.i LIMIT 5",
                              &q, &err);
    ASSERT(rc != 0);
    free(err);
    PASS();
}

/* #1994: a non-numeric SKIP/LIMIT operand must be a loud parse error too. The old
 * failure mode was the same one #1334 banned by a different route: expect()
 * returned NULL, the clause was dropped, and the query still reported success
 * with limit left at its -1 "no LIMIT" sentinel - so query_graph answered a
 * bounded query with the entire result set. Cypher parameters ($limit) are the
 * everyday trigger: they are what a Neo4j-shaped client writes by default. */
TEST(cypher_parse_nonnumeric_limit_rejected_issue1994) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name LIMIT $limit", &q, &err);
    ASSERT(rc != 0);
    free(err);
    PASS();
}

TEST(cypher_parse_nonnumeric_skip_rejected_issue1994) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    /* The orphaned operand also swallowed the LIMIT that followed it. */
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name SKIP $offset LIMIT 10", &q, &err);
    ASSERT(rc != 0);
    free(err);
    PASS();
}

TEST(cypher_parse_word_limit_operand_rejected_issue1994) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name LIMIT abc", &q, &err);
    ASSERT(rc != 0);
    free(err);
    PASS();
}

/* Control: a well-formed SKIP/LIMIT still parses and still carries its values. */
TEST(cypher_parse_numeric_skip_limit_still_accepted) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN f.name SKIP 2 LIMIT 10", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->skip, 2);
    ASSERT_EQ(q->ret->limit, 10);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_return_distinct) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) RETURN DISTINCT f.label", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT(q->ret->distinct);

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_inline_props) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function {name: \"Foo\"})", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(cbm_query_pattern(q).nodes[0].prop_count, 1);
    ASSERT_STR_EQ(cbm_query_pattern(q).nodes[0].props[0].key, "name");
    ASSERT_STR_EQ(cbm_query_pattern(q).nodes[0].props[0].value, "Foo");

    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_error) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("INVALID QUERY", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    free(err);
    PASS();
}

/* A pattern that fails partway frees what it already parsed. Each query
 * fails at a different point; under LeakSanitizer the first four leaked
 * before the fix (the first is the fuzz seed that found it), and the fifth
 * reaches the same property-list failure through a second MATCH. */
TEST(cypher_parse_error_frees_partial_pattern) {
    static const char *const queries[] = {
        /* named path: unsupported, fails at the first node */
        "MATCH p = (a:Class)-[:INHERITS*1..3]->(b:Class) RETURN a.name, length(p)",
        /* property list fails after one parsed entry */
        "MATCH (a:Function {name: \"x\", 7}) RETURN a",
        /* relationship cut off after its variable */
        "MATCH (a:Function)-[r:CALLS",
        /* second node's label missing, after a parsed relationship */
        "MATCH (a:Function)-[:CALLS]->(b:",
        /* a second MATCH clause's pattern fails inside its properties */
        "MATCH (a:Function) MATCH (b:Function {name: \"y\" 5}) RETURN a",
    };
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_query_t *q = NULL;
        char *err = NULL;
        int rc = cbm_cypher_parse(queries[i], &q, &err);
        ASSERT_EQ(rc, -1);
        ASSERT_NOT_NULL(err);
        free(err);
        cbm_query_free(q);
    }
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  EXECUTION TESTS (end-to-end against store)
 * ══════════════════════════════════════════════════════════════════ */

/* Helper: set up the standard test graph.
 * Nodes: HandleOrder, ValidateOrder, SubmitOrder (Function), main (Module), LogError (Function)
 * Edges: HandleOrder→ValidateOrder (CALLS), ValidateOrder→SubmitOrder (CALLS),
 *        HandleOrder→LogError (CALLS), main→HandleOrder (DEFINES)
 */
static cbm_store_t *setup_cypher_store(void) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    cbm_node_t n1 = {.project = "test",
                     .label = "Function",
                     .name = "HandleOrder",
                     .qualified_name = "test.HandleOrder",
                     .file_path = "handler.go",
                     .start_line = 10,
                     .end_line = 30};
    cbm_node_t n2 = {.project = "test",
                     .label = "Function",
                     .name = "ValidateOrder",
                     .qualified_name = "test.ValidateOrder",
                     .file_path = "validate.go",
                     .start_line = 5,
                     .end_line = 15,
                     .properties_json = "{\"loop_count\":0,\"recursive\":false}"};
    cbm_node_t n3 = {.project = "test",
                     .label = "Function",
                     .name = "SubmitOrder",
                     .qualified_name = "test.SubmitOrder",
                     .file_path = "submit.go"};
    cbm_node_t n4 = {
        .project = "test", .label = "Module", .name = "main", .qualified_name = "test.main"};
    cbm_node_t n5 = {.project = "test",
                     .label = "Function",
                     .name = "LogError",
                     .qualified_name = "test.LogError",
                     .file_path = "log.go"};

    int64_t id1 = cbm_store_upsert_node(s, &n1);
    int64_t id2 = cbm_store_upsert_node(s, &n2);
    int64_t id3 = cbm_store_upsert_node(s, &n3);
    int64_t id4 = cbm_store_upsert_node(s, &n4);
    int64_t id5 = cbm_store_upsert_node(s, &n5);

    cbm_edge_t e1 = {.project = "test", .source_id = id1, .target_id = id2, .type = "CALLS"};
    cbm_edge_t e2 = {.project = "test",
                     .source_id = id2,
                     .target_id = id3,
                     .type = "CALLS",
                     .properties_json = "{\"note\":\"\"}"};
    cbm_edge_t e3 = {.project = "test", .source_id = id1, .target_id = id5, .type = "CALLS"};
    cbm_edge_t e4 = {.project = "test", .source_id = id4, .target_id = id1, .type = "DEFINES"};
    cbm_store_insert_edge(s, &e1);
    cbm_store_insert_edge(s, &e2);
    cbm_store_insert_edge(s, &e3);
    cbm_store_insert_edge(s, &e4);

    return s;
}

/* The query string is caller-supplied and the WHERE grammar recurses once per
 * nested '(' and once per NOT, with no depth counter between the MCP entry point
 * and the recursive descent. A few tens of KB of '(' therefore exhausted the
 * stack at parse time. Parse in a forked child so the crash surfaces as a
 * killing signal rather than taking the test runner with it; a bounded parser
 * must reject the query cleanly instead. */
TEST(cypher_deep_nesting_rejected_not_crash) {
#ifdef _WIN32
    SKIP_PLATFORM("fork crash-isolation is POSIX-only; the depth cap is platform-agnostic");
#else
    enum { NEST = 30000 };
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        char *q = malloc(NEST * 2 + 64);
        if (!q) {
            _exit(2);
        }
        int n = snprintf(q, 64, "MATCH (f:Function) WHERE ");
        for (int i = 0; i < NEST; i++) {
            q[n++] = '(';
        }
        n += snprintf(q + n, 32, "f.name = \"x\"");
        for (int i = 0; i < NEST; i++) {
            q[n++] = ')';
        }
        q[n] = '\0';
        cbm_store_t *s = setup_cypher_store();
        cbm_cypher_result_t r = {0};
        /* Any clean outcome is acceptable — success or a parse error. Only a
         * crash is a failure, and that is what the signal check below catches. */
        (void)cbm_cypher_execute(s, q, "test", 0, &r);
        cbm_cypher_result_free(&r);
        cbm_store_close(s);
        free(q);
        _exit(0);
    }
    ASSERT_TRUE(pid > 0);
    int status = 0;
    (void)waitpid(pid, &status, 0);
    if (WIFSIGNALED(status)) {
        char m[96];
        snprintf(m, sizeof(m), "parser killed by signal %d — unbounded recursion depth",
                 WTERMSIG(status));
        FAIL(m);
    }
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    PASS();
#endif
}

TEST(cypher_exec_match_all_functions) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function)", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4); /* HandleOrder, ValidateOrder, SubmitOrder, LogError */
    ASSERT_GT(r.col_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression: an OPTIONAL MATCH whose label matches zero nodes drove
 * cross_join_nodes with extra_count == 0. The old allocation
 * (bind_count * 0 + 1) reserved a single binding slot, but the OPTIONAL
 * fallback then wrote one binding per existing row — a heap buffer overflow
 * once the first MATCH bound more than one node (ASan: heap-buffer-overflow).
 * (The same function also used a plain-int bind_count*extra_count product,
 * which wraps to a tiny malloc on large graphs; the count is now computed and
 * bounds-checked in size_t by cbm_cypher_cross_join_alloc — exercised at its
 * arithmetic boundary by cypher_cross_join_alloc_rejects_overflow below.)
 * The query text is agent-controlled via the MCP query tool. */
TEST(cypher_exec_optional_empty_label_no_overflow) {
    cbm_store_t *s = setup_cypher_store(); /* 4 Function nodes */
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(
        s, "MATCH (a:Function) OPTIONAL MATCH (b:NoSuchLabel) RETURN a.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* One row per Function, each with b left unbound (dead-code semantics). */
    ASSERT_EQ(r.row_count, 4);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression: the relationship variant of the test above. An OPTIONAL MATCH
 * with a relationship whose start AND terminal are both unbound, and whose
 * start matches zero nodes, drove cross_join_with_rels with extra_count == 0.
 * That sized its output for a single binding, and the OPTIONAL fallback then
 * wrote one row per existing binding without growing the buffer: a heap
 * buffer overflow once the first MATCH bound more than one node (ASan:
 * heap-buffer-overflow). The query text reaches this from the MCP query tool. */
TEST(cypher_exec_optional_empty_label_rel_no_overflow) {
    cbm_store_t *s = setup_cypher_store(); /* 4 Function nodes */
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function) OPTIONAL MATCH (x:NoSuchLabel)-[:CALLS]->(y) "
                                "RETURN a.name, x.name, y.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 3);
    /* One row per Function, each with x and y left unbound (""). */
    ASSERT_EQ(r.row_count, 4);
    const char *want[] = {"HandleOrder", "ValidateOrder", "SubmitOrder", "LogError"};
    for (int w = 0; w < 4; w++) {
        int seen = 0;
        for (int i = 0; i < r.row_count; i++) {
            if (strcmp(r.rows[i][0], want[w]) == 0) {
                seen++;
            }
        }
        ASSERT_EQ(seen, 1);
    }
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_STR_EQ(r.rows[i][1], "");
        ASSERT_STR_EQ(r.rows[i][2], "");
    }

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression: expand_pattern_rels sized its OPTIONAL-expansion output buffer as
 * bind_cap*10 + 1 — room for the bounded expansion (max_new = bind_cap*10) plus
 * a SINGLE OPTIONAL fallback row. When one source saturated the expansion to
 * max_new and two or more later sources took the OPTIONAL (no-match) path, the
 * second fallback write ran past the allocation (ASan: heap-buffer-overflow).
 *
 * The fix sizes the buffer for both writers losslessly (max_new + *bind_count),
 * so every OPTIONAL no-match row keeps its slot — no overflow AND no dropped
 * rows. Here the hub saturates the expansion to max_new while all 20 leaves take
 * the fallback; the buffer holds them all, and the max_rows LIMIT bounds only the
 * OUTPUT. Query text is agent-controlled via the MCP query tool. */
TEST(cypher_exec_optional_rel_saturated_no_overflow) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* 1 hub + 20 leaf Function nodes → bind_cap = 21, max_new = 210, so the hop
     * buffer holds max_new + *bind_count = 231 rows. The hub is inserted first so
     * it is expanded before the leaves; it saturates the expansion to max_new,
     * then each of the 20 leaves adds one OPTIONAL fallback row — under the old
     * alloc (211 slots) the 2nd such write overflowed; now all 230 fit. */
    cbm_node_t hub = {
        .project = "test", .label = "Function", .name = "hub", .qualified_name = "test.hub"};
    int64_t hub_id = cbm_store_upsert_node(s, &hub);
    for (int i = 0; i < 20; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "leaf%02d", i);
        snprintf(qn, sizeof(qn), "test.leaf%02d", i);
        cbm_node_t leaf = {
            .project = "test", .label = "Function", .name = nm, .qualified_name = qn};
        cbm_store_upsert_node(s, &leaf);
    }

    /* Give the hub 300 CALLS edges (> max_new = 210) so its expansion saturates
     * max_new; targets are non-Function so they don't inflate bind_cap. */
    for (int i = 0; i < 300; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "callee%d", i);
        snprintf(qn, sizeof(qn), "test.callee%d", i);
        cbm_node_t callee = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t cid = cbm_store_upsert_node(s, &callee);
        cbm_edge_t e = {.project = "test", .source_id = hub_id, .target_id = cid, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    /* max_rows below the Function count (21) so bind_cap tracks scan_count (21)
     * rather than the 100000 result ceiling — the same regime a large repo
     * (> ceiling functions) or an agent-supplied small limit hits. */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (a:Function) OPTIONAL MATCH (a)-[:CALLS]->(b) RETURN a.name", "test", 5, &r);
    /* Bounded success, no overflow (ASan proves the buffer holds every row); the
     * LIMIT caps the output rows rather than the query crashing. */
    ASSERT_EQ(rc, 0);
    ASSERT_GT(r.row_count, 0);
    ASSERT_TRUE(r.row_count <= 5);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Reproduce-first: after the expansion budget is exhausted, OPTIONAL MATCH must
 * not FABRICATE a "no match" row for a source that genuinely has matches.
 *
 * process_edges / expand_var_length used to carry the budget in the LOOP
 * condition (`ei < edge_count && *new_count < max_new`), so once new_count hit
 * max_new they stopped iterating entirely and never incremented match_count —
 * even though neighbours existed. expand_pattern_rels' ungated fallback then saw
 * match_count == 0 and emitted an unbound row. `WHERE b IS NULL` reads that as
 * "nothing points here", so a dead-code query reported LIVE code as dead.
 *
 * Shape: A saturates the budget, B genuinely has no callees, C has 5. Only B may
 * appear with an unbound b. Asserting on C specifically is what discriminates —
 * the pre-fix code emits C with an empty b, and a `row_count` check would not
 * notice. Deterministic: insertion order fixes the scan order (rowid), and every
 * count is exact. */
TEST(cypher_exec_optional_saturated_does_not_fabricate_no_match) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* 3 Function nodes → scan_count = 3; max_rows = 3 → bind_cap = 3 and
     * max_new = 30. A alone exceeds that, so B and C are reached with the
     * budget already spent — the regime that produced the fabrication. */
    cbm_node_t a = {
        .project = "test", .label = "Function", .name = "A", .qualified_name = "test.A"};
    cbm_node_t b = {
        .project = "test", .label = "Function", .name = "B", .qualified_name = "test.B"};
    cbm_node_t c = {
        .project = "test", .label = "Function", .name = "C", .qualified_name = "test.C"};
    int64_t a_id = cbm_store_upsert_node(s, &a);
    (void)cbm_store_upsert_node(s, &b); /* B: no outgoing CALLS at all */
    int64_t c_id = cbm_store_upsert_node(s, &c);
    ASSERT_GT(a_id, 0);
    ASSERT_GT(c_id, 0);

    /* Callees are label Var so they do not inflate scan_count/bind_cap. */
    for (int i = 0; i < 40; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "acallee%d", i);
        snprintf(qn, sizeof(qn), "test.acallee%d", i);
        cbm_node_t t = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t tid = cbm_store_upsert_node(s, &t);
        cbm_edge_t e = {.project = "test", .source_id = a_id, .target_id = tid, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }
    for (int i = 0; i < 5; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "ccallee%d", i);
        snprintf(qn, sizeof(qn), "test.ccallee%d", i);
        cbm_node_t t = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t tid = cbm_store_upsert_node(s, &t);
        cbm_edge_t e = {.project = "test", .source_id = c_id, .target_id = tid, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) OPTIONAL MATCH (f)-[:CALLS]->(g) WHERE g IS NULL RETURN f.name",
        "test", 3, &r);
    ASSERT_EQ(rc, 0);

    /* Positive control: B genuinely has no callees, so the query must still find
     * it. Without this a "C is absent" assertion could pass on an empty result. */
    bool saw_b = false;
    bool saw_c = false;
    for (int i = 0; i < r.row_count; i++) {
        const char *name = r.rows[i][0];
        if (name && strcmp(name, "B") == 0) {
            saw_b = true;
        }
        if (name && strcmp(name, "C") == 0) {
            saw_c = true;
        }
    }
    ASSERT_TRUE(saw_b);
    /* The discriminator: C has 5 callees, so claiming it has none is a
     * fabrication. Pre-fix this is exactly what the saturated path emitted. */
    ASSERT_FALSE(saw_c);
    /* Relationship expansion materializes every matched row (a cap here once
     * falsified aggregates), so nothing was left unevaluated. */
    ASSERT_FALSE(r.truncated);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Arithmetic-boundary companion to the zero-label overflow above: the node
 * cross-join sizes its buffer from bind_count * extra_count. As a plain int that
 * product wraps past INT_MAX to a negative/garbage malloc size (the large-graph
 * #627 failure mode). cbm_cypher_cross_join_alloc now computes it in size_t and
 * rejects a count that would not fit the int binding counter or overflow the
 * byte size. Tested directly so the boundary is exercised without allocating
 * billions of bindings. */
TEST(cypher_cross_join_alloc_rejects_overflow) {
    size_t n = 0;

    /* 46341 * 46341 = 2147488281 > INT_MAX (2147483647): pre-fix the int product
     * wrapped negative -> tiny malloc -> heap OOB. Now rejected. */
    ASSERT_TRUE(cbm_cypher_cross_join_alloc(46341, 46341, false, &n) != 0);

    /* A normal join still succeeds: bind_count * extra_count + 1 slots. */
    ASSERT_EQ(cbm_cypher_cross_join_alloc(4, 3, false, &n), 0);
    ASSERT_EQ(n, (size_t)13);

    /* OPTIONAL with no extra nodes reserves one fallback row per binding + 1. */
    ASSERT_EQ(cbm_cypher_cross_join_alloc(4, 0, true, &n), 0);
    ASSERT_EQ(n, (size_t)5);

    /* Non-OPTIONAL with no extra nodes: just the sentinel slot. */
    ASSERT_EQ(cbm_cypher_cross_join_alloc(4, 0, false, &n), 0);
    ASSERT_EQ(n, (size_t)1);

    PASS();
}

/* Companion to the truncation regression: when the expansion does NOT saturate
 * the ceiling, every leaf's OPTIONAL fallback row must survive with its target
 * unbound. A `row_count > 0` check is too weak — it can pass on hub rows alone —
 * so this asserts a specific leaf appears with an empty b.name, and that a real
 * expanded hub row is present too. */
TEST(cypher_exec_optional_rel_leaf_fallback_survives) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* 1 hub (2 CALLS edges) + 3 leaves (no edges). max_rows 0 is defaulted to
     * CYPHER_RESULT_CEILING (100000) in cbm_cypher_execute before bind_cap is
     * computed, so bind_cap = max(scan_count, 100000) = 100000 and the buffer is
     * far larger than needed here — this exercises the fallback rows, not the
     * saturation edge. */
    cbm_node_t hub = {
        .project = "test", .label = "Function", .name = "hub", .qualified_name = "test.hub"};
    int64_t hub_id = cbm_store_upsert_node(s, &hub);
    for (int i = 0; i < 3; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "leaf%d", i);
        snprintf(qn, sizeof(qn), "test.leaf%d", i);
        cbm_node_t leaf = {
            .project = "test", .label = "Function", .name = nm, .qualified_name = qn};
        cbm_store_upsert_node(s, &leaf);
    }
    for (int i = 0; i < 2; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "callee%d", i);
        snprintf(qn, sizeof(qn), "test.callee%d", i);
        cbm_node_t callee = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t cid = cbm_store_upsert_node(s, &callee);
        cbm_edge_t e = {.project = "test", .source_id = hub_id, .target_id = cid, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (a:Function) OPTIONAL MATCH (a)-[:CALLS]->(b) RETURN a.name, b.name", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 2);

    /* Scan for a leaf fallback row (a.name = "leaf0", b.name unbound = "") and a
     * real expanded hub row (a.name = "hub", b.name non-empty). */
    bool leaf_fallback = false;
    bool hub_expanded = false;
    for (int i = 0; i < r.row_count; i++) {
        const char *a = r.rows[i][0];
        const char *b = r.rows[i][1];
        if (strcmp(a, "leaf0") == 0 && b[0] == '\0') {
            leaf_fallback = true;
        }
        if (strcmp(a, "hub") == 0 && b[0] != '\0') {
            hub_expanded = true;
        }
    }
    ASSERT_TRUE(leaf_fallback); /* the OPTIONAL no-match row survived */
    ASSERT_TRUE(hub_expanded);  /* the expansion still produced bound rows */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Sibling of the leaf-fallback test, but for the BOUND-TERMINAL expansion path
 * (expand_from_bound_terminal): the OPTIONAL start var is unbound and the
 * terminal is bound, e.g. `MATCH (f) OPTIONAL MATCH (c)-[:CALLS]->(f)`. That
 * function sized its hop buffer bind_count*10 + 1 and gated the OPTIONAL
 * fallback on `new_count < max_new`, so once one terminal's expansion saturated
 * the buffer, every LATER terminal's no-match row was silently dropped — the
 * rows `WHERE c IS NULL` is meant to surface. Not an overflow (the guard kept
 * the write in bounds) but real data loss. Lossless sizing (bind_count*10 +
 * bind_count, fallback ungated) preserves them. */
TEST(cypher_exec_bound_terminal_optional_fallback_survives) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* 2 Function nodes (hub + leaf) → bind_count = 2, max_new = 20. The hub has
     * 21 incoming CALLS edges (> max_new), so its expansion saturates the write
     * buffer; the leaf has none, so it must still yield its OPTIONAL no-match
     * row. Under the original "+ SKIP_ONE" sizing that row was dropped once the
     * buffer filled; the lossless sizing preserves it regardless of the order in
     * which the (unordered) label scan visits the two terminals. */
    cbm_node_t hub = {
        .project = "test", .label = "Function", .name = "hub", .qualified_name = "test.hub"};
    int64_t hub_id = cbm_store_upsert_node(s, &hub);
    cbm_node_t leaf = {
        .project = "test", .label = "Function", .name = "leaf", .qualified_name = "test.leaf"};
    cbm_store_upsert_node(s, &leaf);

    /* Callers are non-Function so they do not inflate bind_count. Each CALLS the
     * hub (source = caller, target = hub), so from the bound terminal `hub` the
     * expansion binds the unbound start `c` to each caller. */
    for (int i = 0; i < 21; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "caller%02d", i);
        snprintf(qn, sizeof(qn), "test.caller%02d", i);
        cbm_node_t caller = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t cid = cbm_store_upsert_node(s, &caller);
        cbm_edge_t e = {.project = "test", .source_id = cid, .target_id = hub_id, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    /* max_rows 0 → the 100000 result ceiling, so the output LIMIT does not hide
     * the leaf row; we are testing the hop buffer, not the output cap. */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) OPTIONAL MATCH (c)-[:CALLS]->(f) RETURN f.name, c.name", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 2);

    /* The leaf terminal has no incoming CALLS edge, so it must yield one row with
     * the start var `c` unbound (""). Before the fix this row was dropped once the
     * hub saturated the buffer. Also confirm the hub still expanded to bound rows. */
    bool leaf_fallback = false;
    bool hub_expanded = false;
    for (int i = 0; i < r.row_count; i++) {
        const char *f = r.rows[i][0];
        const char *c = r.rows[i][1];
        if (strcmp(f, "leaf") == 0 && c[0] == '\0') {
            leaf_fallback = true;
        }
        if (strcmp(f, "hub") == 0 && c[0] != '\0') {
            hub_expanded = true;
        }
    }
    ASSERT_TRUE(leaf_fallback); /* the bound-terminal OPTIONAL no-match row survived */
    ASSERT_TRUE(hub_expanded);  /* the expansion still produced bound rows */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Discriminating companion to the test above: preserving OPTIONAL no-match rows
 * under saturation must NOT be bought by fabricating them. If match detection is
 * gated on the same ceiling as the write, then once one terminal fills the
 * buffer, another terminal that genuinely HAS callers is never scanned, its
 * match_count stays 0, and the fallback invents an unbound "dead code" row for it
 * — reporting live code as dead, which is worse than dropping a row.
 *
 * The construction is deliberately order-independent: BOTH hubs have enough
 * callers to saturate the buffer on their own, so whichever the scan visits
 * second is guaranteed to be processed after saturation. Under the gated variant
 * that second hub is fabricated as dead; the assertion "no hub with callers is
 * dead" then fails no matter which order `find_nodes_by_label` returns (its query
 * has no ORDER BY, so the test must not depend on one). The fix makes it pass. */
TEST(cypher_exec_bound_terminal_saturation_no_false_deadcode) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* 3 Function terminals → bind_count = 3, max_new = 30. */
    cbm_node_t hubA = {
        .project = "test", .label = "Function", .name = "hubA", .qualified_name = "test.hubA"};
    int64_t hubA_id = cbm_store_upsert_node(s, &hubA);
    cbm_node_t hubB = {
        .project = "test", .label = "Function", .name = "hubB", .qualified_name = "test.hubB"};
    int64_t hubB_id = cbm_store_upsert_node(s, &hubB);
    cbm_node_t leaf = {
        .project = "test", .label = "Function", .name = "leaf", .qualified_name = "test.leaf"};
    cbm_store_upsert_node(s, &leaf);

    /* BOTH hubs get 35 callers (> max_new = 30), so either one saturates the write
     * buffer by itself; leaf gets none. Callers are non-Function so they don't
     * inflate bind_count. */
    for (int i = 0; i < 70; i++) {
        char nm[32];
        char qn[48];
        snprintf(nm, sizeof(nm), "caller%02d", i);
        snprintf(qn, sizeof(qn), "test.caller%02d", i);
        cbm_node_t caller = {.project = "test", .label = "Var", .name = nm, .qualified_name = qn};
        int64_t cid = cbm_store_upsert_node(s, &caller);
        int64_t tgt = i < 35 ? hubA_id : hubB_id; /* 35 -> hubA, 35 -> hubB */
        cbm_edge_t e = {.project = "test", .source_id = cid, .target_id = tgt, .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) OPTIONAL MATCH (c)-[:CALLS]->(f) RETURN f.name, c.name", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 2);

    bool hub_expanded = false;       /* sanity: the buffer really did fill from a hub */
    bool hub_false_deadcode = false; /* the bug: a hub with callers invented as dead */
    bool leaf_deadcode = false;      /* the lossless property: genuine dead code kept */
    for (int i = 0; i < r.row_count; i++) {
        const char *f = r.rows[i][0];
        const char *c = r.rows[i][1];
        bool is_hub = strcmp(f, "hubA") == 0 || strcmp(f, "hubB") == 0;
        if (is_hub && c[0] != '\0') {
            hub_expanded = true;
        }
        if (is_hub && c[0] == '\0') {
            hub_false_deadcode = true;
        }
        if (strcmp(f, "leaf") == 0 && c[0] == '\0') {
            leaf_deadcode = true;
        }
    }
    ASSERT_TRUE(hub_expanded);
    ASSERT_FALSE(hub_false_deadcode); /* live code with callers must never appear as dead */
    ASSERT_TRUE(leaf_deadcode);       /* genuine no-match row still survives saturation */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_eq) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\"", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1196: max_rows limits projected results, not the source-node candidates
 * considered before WHERE. The old unlabeled scan searched only
 * 10 * max_rows nodes, so a valid match later in search order disappeared. */
TEST(cypher_exec_unlabeled_where_beyond_result_limit_issue1196) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "test", "/tmp/test"), CBM_STORE_OK);

    for (int i = 0; i < 11; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "early_%02d", i);
        snprintf(qn, sizeof(qn), "test.%s", name);
        cbm_node_t distractor = {.project = "test",
                                 .label = "Function",
                                 .name = name,
                                 .qualified_name = qn,
                                 .file_path = "early.py"};
        ASSERT_GT(cbm_store_upsert_node(s, &distractor), 0);
    }

    cbm_node_t late = {.project = "test",
                       .label = "Function",
                       .name = "zz_late_match",
                       .qualified_name = "test.zz_late_match",
                       .file_path = "late.py"};
    ASSERT_GT(cbm_store_upsert_node(s, &late), 0);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (n) WHERE n.name = \"zz_late_match\" RETURN n.name",
                                "test", 1, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "zz_late_match");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1196 (second mechanism): relationship expansion capped this hop's TOTAL
 * output at bind_cap*10, so edges past the cap were silently dropped BEFORE
 * WHERE and aggregation — a count() then reported the scanned prefix as if
 * it were a fact (field-measured: 9,360 of 13,691 DEFINES with a labeled
 * source and --max-rows 1000). max_rows is an OUTPUT-row limit (projection
 * already enforces it); expansion must see every matched edge. Fixture: 2
 * labeled sources with 30 edges each; max_rows=2 makes the old cap 20. */
TEST(cypher_exec_aggregate_sees_all_edges_beyond_expansion_cap_issue1196) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "test", "/tmp/test"), CBM_STORE_OK);

    int64_t src_ids[2];
    for (int i = 0; i < 2; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "file_%d", i);
        snprintf(qn, sizeof(qn), "test.%s", name);
        cbm_node_t src = {.project = "test",
                          .label = "File",
                          .name = name,
                          .qualified_name = qn,
                          .file_path = name};
        src_ids[i] = cbm_store_upsert_node(s, &src);
        ASSERT_GT(src_ids[i], 0);
    }
    for (int i = 0; i < 2; i++) {
        for (int j = 0; j < 30; j++) {
            char name[32];
            char qn[64];
            snprintf(name, sizeof(name), "def_%d_%02d", i, j);
            snprintf(qn, sizeof(qn), "test.%s", name);
            cbm_node_t target = {.project = "test",
                                 .label = "Function",
                                 .name = name,
                                 .qualified_name = qn,
                                 .file_path = "defs.py"};
            int64_t tid = cbm_store_upsert_node(s, &target);
            ASSERT_GT(tid, 0);
            cbm_edge_t e = {
                .project = "test", .source_id = src_ids[i], .target_id = tid, .type = "DEFINES"};
            cbm_store_insert_edge(s, &e);
        }
    }

    /* Aggregate: one output row, so max_rows=2 never limits the OUTPUT —
     * only the (buggy) expansion. Ground truth: 60 edges. */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (a:File)-[rel]->(b) RETURN count(rel)", "test", 2, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "60");
    cbm_cypher_result_free(&r);

    /* The list form must saturate at the output limit, not at the scan:
     * max_rows=25 returns exactly 25 rows (old cap: bind_cap=25 -> 250,
     * fine here — but max_rows=2 must return 2 rows, not 2-of-20-scanned). */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (a:File)-[rel]->(b) RETURN b.name", "test", 2, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 2);
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* #1364: RETURN DISTINCT de-duplicated only AFTER the engine row cap, so a
 * value that first appears past the cap was never seen: on a 150k-edge index
 * `RETURN DISTINCT type(r)` returned 21 of 22 types (HAS_BRANCH, one edge,
 * missing). The cap must count DISTINCT rows. Fixture: 20 CALLS edges, then
 * one HAS_BRANCH edge from the last-inserted node; max_rows=5 puts the rare
 * type far past the raw-row cap. */
TEST(cypher_return_distinct_counts_distinct_rows_against_cap_issue1364) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "test", "/tmp/test"), CBM_STORE_OK);

    int64_t ids[22];
    for (int i = 0; i < 22; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "fn_%02d", i);
        snprintf(qn, sizeof(qn), "test.%s", name);
        cbm_node_t n = {.project = "test",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "a.py"};
        ids[i] = cbm_store_upsert_node(s, &n);
        ASSERT_GT(ids[i], 0);
    }
    for (int i = 0; i < 20; i++) {
        cbm_edge_t e = {
            .project = "test", .source_id = ids[i], .target_id = ids[i + 1], .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }
    cbm_edge_t rare = {
        .project = "test", .source_id = ids[21], .target_id = ids[0], .type = "HAS_BRANCH"};
    cbm_store_insert_edge(s, &rare);

    /* Plain DISTINCT: both types, complete (2 distinct rows << cap of 5). */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH ()-[r]->() RETURN DISTINCT type(r) AS t", "test", 5, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    bool saw_calls = false;
    bool saw_branch = false;
    for (int i = 0; i < r.row_count; i++) {
        saw_calls = saw_calls || strcmp(r.rows[i][0], "CALLS") == 0;
        saw_branch = saw_branch || strcmp(r.rows[i][0], "HAS_BRANCH") == 0;
    }
    ASSERT_TRUE(saw_calls);
    ASSERT_TRUE(saw_branch);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* DISTINCT + ORDER BY shares the cap. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH ()-[r]->() RETURN DISTINCT type(r) AS t ORDER BY t DESC",
                            "test", 5, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "HAS_BRANCH");
    ASSERT_STR_EQ(r.rows[1][0], "CALLS");
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* DISTINCT + ORDER BY + SKIP/LIMIT: SKIP counts distinct rows. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(
        s, "MATCH ()-[r]->() RETURN DISTINCT type(r) AS t ORDER BY t SKIP 1 LIMIT 1", "test", 5,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HAS_BRANCH");
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* An explicit LIMIT on DISTINCT counts distinct rows too. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH ()-[r]->() RETURN DISTINCT type(r) AS t LIMIT 2", "test", 5,
                            &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* More distinct rows than the cap: still bounded and reported truncated. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (a)-[r]->(b) RETURN DISTINCT b.name", "test", 5, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 5);
    ASSERT_TRUE(r.truncated);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* #874: coalesce(var.prop, literal) in WHERE — null-safe numeric filters
 * for audit queries over OPTIONAL graph properties. The parser rejected the
 * call outright ("unexpected operator"); RETURN-side coalesce already
 * worked, so only the WHERE leaf needs it. Semantics: when the property is
 * missing/empty, the literal default is compared instead. */
/* #797: variable-length / repeated-variable path semantics. Fixture:
 * loopy has a SELF-LOOP as one of its outbound CALLS edges plus a real
 * 2-chain loopy->mid->leaf. Correct openCypher semantics:
 *  - a repeated node variable must unify: (a)-[:CALLS]->(a) matches ONLY
 *    the self-loop, not every edge;
 *  - relationship uniqueness within a path: the self-loop cannot be
 *    traversed repeatedly, so no *k..k path exists beyond the real chain;
 *  - the engine hop cap must not fabricate or silently truncate results. */
TEST(cypher_exec_varlength_path_semantics_issue797) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t loopy = {.project = "test",
                        .label = "Function",
                        .name = "loopy",
                        .qualified_name = "test.mod.loopy",
                        .file_path = "mod.go",
                        .start_line = 1,
                        .end_line = 2};
    cbm_node_t mid = {.project = "test",
                      .label = "Function",
                      .name = "mid",
                      .qualified_name = "test.mod.mid",
                      .file_path = "mod.go",
                      .start_line = 3,
                      .end_line = 4};
    cbm_node_t leaf = {.project = "test",
                       .label = "Function",
                       .name = "leaf",
                       .qualified_name = "test.mod.leaf",
                       .file_path = "mod.go",
                       .start_line = 5,
                       .end_line = 6};
    int64_t id_loopy = cbm_store_upsert_node(s, &loopy);
    int64_t id_mid = cbm_store_upsert_node(s, &mid);
    int64_t id_leaf = cbm_store_upsert_node(s, &leaf);
    ASSERT_GT(id_loopy, 0);
    cbm_edge_t self_loop = {
        .project = "test", .source_id = id_loopy, .target_id = id_loopy, .type = "CALLS"};
    cbm_edge_t e1 = {
        .project = "test", .source_id = id_loopy, .target_id = id_mid, .type = "CALLS"};
    cbm_edge_t e2 = {.project = "test", .source_id = id_mid, .target_id = id_leaf, .type = "CALLS"};
    cbm_store_insert_edge(s, &self_loop);
    cbm_store_insert_edge(s, &e1);
    cbm_store_insert_edge(s, &e2);

    /* Bug 1: repeated variable must unify — only the self-loop matches. */
    cbm_cypher_result_t r1 = {0};
    ASSERT_EQ(cbm_cypher_execute(s, "MATCH (a)-[:CALLS]->(a) RETURN a.name", "test", 0, &r1), 0);
    ASSERT_EQ(r1.row_count, 1);
    cbm_cypher_result_free(&r1);

    /* Bug 2: *2..2 from loopy has two relationship-unique trails: the
     * self-loop followed by e1 reaches mid, and e1 followed by e2 reaches leaf.
     * Reusing the self-loop within one trail remains forbidden. */
    cbm_cypher_result_t r2 = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (a {name: \"loopy\"})-[:CALLS*2..2]->(b) "
                                 "RETURN DISTINCT b.name",
                                 "test", 0, &r2),
              0);
    ASSERT_EQ(r2.row_count, 2);
    bool saw_mid = false;
    bool saw_leaf = false;
    for (int i = 0; i < r2.row_count; i++) {
        saw_mid |= strcmp(r2.rows[i][0], "mid") == 0;
        saw_leaf |= strcmp(r2.rows[i][0], "leaf") == 0;
    }
    ASSERT_TRUE(saw_mid);
    ASSERT_TRUE(saw_leaf);
    cbm_cypher_result_free(&r2);

    /* Bug 2 amplifier: no directed path of length 5 exists at all. */
    cbm_cypher_result_t r3 = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (a {name: \"loopy\"})-[:CALLS*5..5]->(b) "
                                 "RETURN b.name",
                                 "test", 0, &r3),
              0);
    ASSERT_EQ(r3.row_count, 0);
    cbm_cypher_result_free(&r3);

    /* Bug 3: a hop range beyond the engine ceiling must be an ADVERTISED
     * clamp, not silently indistinguishable from "no such path". */
    cbm_cypher_result_t r4 = {0};
    ASSERT_EQ(
        cbm_cypher_execute(s, "MATCH (a)-[:CALLS*150..150]->(b) RETURN b.name", "test", 0, &r4), 0);
    ASSERT_EQ(r4.row_count, 0);
    ASSERT_NOT_NULL(r4.warning);
    ASSERT_NOT_NULL(strstr(r4.warning, "clamped"));
    /* The warning reports the policy clamp, but this shallow fixture has no
     * candidate beyond the ceiling, so evaluation was still exhaustive. */
    ASSERT_FALSE(r4.truncated);
    cbm_cypher_result_free(&r4);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_coalesce_issue874) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t a = {.project = "test",
                    .label = "Function",
                    .name = "deep_a",
                    .qualified_name = "test.mod.deep_a",
                    .file_path = "mod.py",
                    .start_line = 1,
                    .end_line = 2,
                    .properties_json = "{\"transitive_loop_depth\":3}"};
    cbm_node_t b = {.project = "test",
                    .label = "Function",
                    .name = "deep_b",
                    .qualified_name = "test.mod.deep_b",
                    .file_path = "mod.py",
                    .start_line = 3,
                    .end_line = 4,
                    .properties_json = "{\"transitive_loop_depth\":1}"};
    cbm_node_t c = {.project = "test",
                    .label = "Function",
                    .name = "plain_c",
                    .qualified_name = "test.mod.plain_c",
                    .file_path = "mod.py",
                    .start_line = 5,
                    .end_line = 6};
    ASSERT_GT(cbm_store_upsert_node(s, &a), 0);
    ASSERT_GT(cbm_store_upsert_node(s, &b), 0);
    ASSERT_GT(cbm_store_upsert_node(s, &c), 0);

    /* Default FAILS the predicate: only the node with depth 3 matches. */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE "
                                "coalesce(f.transitive_loop_depth, 0) >= 2 "
                                "RETURN f.qualified_name LIMIT 10",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);

    /* Default PASSES: the property-less node is included via the default. */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE "
                            "coalesce(f.transitive_loop_depth, 9) >= 2 "
                            "RETURN f.qualified_name LIMIT 10",
                            "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 2); /* deep_a (3) + plain_c (default 9) */
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_regex) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name =~ \".*Order.*\"", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3); /* HandleOrder, ValidateOrder, SubmitOrder */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* An `=~` pattern over the regex wrapper's compile-size budget is refused
 * before the platform compiler expands it; the comparison then matches nothing,
 * as for any pattern that cannot be compiled, the result carries a warning
 * naming the reason, and the engine keeps answering. The pattern is a 509-way
 * alternation whose first branch is `.`: once compiled it matches every name,
 * and it costs 509 + 509*509/8 = 32,894 units, just over the budget. */
TEST(cypher_exec_where_regex_oversized_pattern_matches_nothing) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    char query[1200];
    char *w = query;
    w += snprintf(w, sizeof(query), "MATCH (f:Function) WHERE f.name =~ \"(.");
    for (int i = 0; i < 508; i++) {
        *w++ = '|';
        *w++ = (char)('a' + i % 26);
    }
    snprintf(w, (size_t)(query + sizeof(query) - w), ")\"");

    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);
    ASSERT_NOT_NULL(r.warning);
    ASSERT_NOT_NULL(strstr(r.warning, "too large to compile"));
    cbm_cypher_result_free(&r);

    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name =~ \".*Order.*\"", "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 3);
    ASSERT_NULL(r2.warning);
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* issue #3022: an `=~` pattern the regex compiler rejects must not read as "no
 * such name". An unbalanced group is invalid in every regex dialect; before the
 * fix the compile failure became "row does not match" on every row with no
 * sign of it: rc 0, no rows, no warning, and under NOT every row. The engine
 * keeps answering, as it does for an oversized pattern, and the result's
 * warning names the pattern that never ran. */
TEST(cypher_exec_where_regex_invalid_pattern_is_reported_issue3022) {
    cbm_store_t *s = setup_cypher_store();

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name =~ \".*Order(\" RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);
    ASSERT_NOT_NULL(r.warning);
    ASSERT_NOT_NULL(strstr(r.warning, "=~ pattern '.*Order('"));
    ASSERT_NOT_NULL(strstr(r.warning, "not a valid POSIX extended regular expression"));
    cbm_cypher_result_free(&r);

    /* Under NOT the swallowed failure turns into "every row matches": the rows
     * are whatever the negation makes of a comparison that was never run, so
     * only the warning is pinned here. */
    cbm_cypher_result_t rn = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE NOT f.name =~ \".*Order(\" RETURN f.name",
                            "test", 0, &rn);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(rn.warning);
    ASSERT_NOT_NULL(strstr(rn.warning, "=~ pattern '.*Order('"));
    cbm_cypher_result_free(&rn);

    /* The reporter's case: the Neo4j-style inline flag. POSIX ERE has no
     * `(?i)` group, so regcomp refuses it and the warning names it. A regex
     * backend that does accept the flag (the TRE build used on Windows parses
     * `(?...)`) must then match case-insensitively. No rows and no warning is
     * the one wrong answer. */
    cbm_cypher_result_t ri = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name =~ \"(?i).*order.*\" RETURN f.name",
                            "test", 0, &ri);
    ASSERT_EQ(rc, 0);
    if (ri.warning) {
        ASSERT_EQ(ri.row_count, 0);
        ASSERT_NOT_NULL(strstr(ri.warning, "=~ pattern '(?i).*order.*'"));
    } else {
        ASSERT_EQ(ri.row_count, 3);
    }
    cbm_cypher_result_free(&ri);

    /* The warning echoes at most 127 bytes of the pattern: a longer one is cut
     * on a code point boundary (here inside a run of two-byte "é") and marked. */
    char longq[400];
    char *w = longq;
    w += snprintf(w, sizeof(longq), "MATCH (f:Function) WHERE f.name =~ \"(");
    for (int i = 0; i < 100; i++) {
        w += snprintf(w, (size_t)(longq + sizeof(longq) - w), "\xc3\xa9");
    }
    snprintf(w, (size_t)(longq + sizeof(longq) - w), "\" RETURN f.name");
    cbm_cypher_result_t rl = {0};
    rc = cbm_cypher_execute(s, longq, "test", 0, &rl);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(rl.warning);
    ASSERT_NOT_NULL(strstr(rl.warning, "\xc3\xa9...' is not a valid"));
    ASSERT_NULL(strstr(rl.warning, "\xc3...")); /* no half code point before the mark */
    cbm_cypher_result_free(&rl);

    /* `a.name =~ b.name` (#2591) reads its pattern from the row. Graph data is
     * not echoed into the warning, and only the rows whose value does not
     * compile compare false: Caller calls one function whose name is a pattern
     * that matches "Caller" and one whose name is an unbalanced group. */
    cbm_store_t *ps = cbm_store_open_memory();
    cbm_store_upsert_project(ps, "test", "/tmp/test");
    cbm_node_t caller = {
        .project = "test", .label = "Function", .name = "Caller", .qualified_name = "test.caller"};
    cbm_node_t good = {
        .project = "test", .label = "Function", .name = "Call.*", .qualified_name = "test.good"};
    cbm_node_t bad = {.project = "test",
                      .label = "Function",
                      .name = "Unbalanced(Name",
                      .qualified_name = "test.bad"};
    int64_t id_caller = cbm_store_upsert_node(ps, &caller);
    int64_t id_good = cbm_store_upsert_node(ps, &good);
    int64_t id_bad = cbm_store_upsert_node(ps, &bad);
    cbm_edge_t to_good = {
        .project = "test", .source_id = id_caller, .target_id = id_good, .type = "CALLS"};
    cbm_edge_t to_bad = {
        .project = "test", .source_id = id_caller, .target_id = id_bad, .type = "CALLS"};
    cbm_store_insert_edge(ps, &to_good);
    cbm_store_insert_edge(ps, &to_bad);
    cbm_cypher_result_t rp = {0};
    rc = cbm_cypher_execute(ps, "MATCH (a)-[:CALLS]->(b) WHERE a.name =~ b.name RETURN b.name",
                            "test", 0, &rp);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(rp.row_count, 1);
    ASSERT_STR_EQ(rp.rows[0][0], "Call.*");
    ASSERT_NOT_NULL(rp.warning);
    ASSERT_NULL(strstr(rp.warning, "Unbalanced"));
    ASSERT_NULL(strstr(rp.warning, "every row"));
    ASSERT_NOT_NULL(strstr(rp.warning, "=~ pattern read from a property or alias"));
    cbm_cypher_result_free(&rp);
    cbm_store_close(ps);

    /* A pattern that compiles is unaffected, and the previous queries' warning
     * does not leak into this one. */
    cbm_cypher_result_t ok = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name =~ \".*Order.*\"", "test", 0, &ok);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(ok.row_count, 3);
    ASSERT_NULL(ok.warning);
    cbm_cypher_result_free(&ok);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_contains) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name CONTAINS \"Order\"", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_starts_with) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name STARTS WITH \"Handle\"", "test",
                                0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_return_properties) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "RETURN f.name, f.qualified_name, f.file_path",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_EQ(r.col_count, 3);
    /* Columns should be f.name, f.qualified_name, f.file_path */
    ASSERT_STR_EQ(r.columns[0], "f.name");
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[0][1], "test.HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* ── Scalar / introspection functions (full-suite Tier 1) ──────── */

TEST(cypher_func_labels) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN labels(f)", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "[\"Function\"]");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_type) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function)-[r:CALLS]->(g:Function) RETURN type(r) LIMIT 1", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "CALLS");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_id) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN id(f)",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    /* id is a non-empty numeric string */
    ASSERT_TRUE(r.rows[0][0][0] >= '0' && r.rows[0][0][0] <= '9');
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_keys) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN keys(f)", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_TRUE(strstr(r.rows[0][0], "\"name\"") != NULL);
    ASSERT_TRUE(strstr(r.rows[0][0], "\"qualified_name\"") != NULL);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_properties) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN properties(f)", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_EQ(r.rows[0][0][0], '{'); /* a JSON object */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_tointeger_tofloat) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "RETURN toInteger(f.start_line), toFloat(f.start_line)",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "10"); /* start_line = 10 */
    ASSERT_STR_EQ(r.rows[0][1], "10");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_size_reverse) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"LogError\" "
                                "RETURN size(f.name), length(f.name), reverse(f.name)",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "8"); /* "LogError" has 8 chars */
    ASSERT_STR_EQ(r.rows[0][1], "8");
    ASSERT_STR_EQ(r.rows[0][2], "rorrEgoL");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_utf8_strings) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t node = {.project = "test",
                       .label = "Function",
                       .name = "café",
                       .qualified_name = "test.café",
                       .file_path = "test.py"};
    cbm_store_upsert_node(s, &node);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s,
        "MATCH (f:Function) RETURN size(f.name), "
        "substring(f.name, 3, 1), right(f.name, 1), reverse(f.name), left(f.name, 4)",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "4");
    ASSERT_STR_EQ(r.rows[0][1], "é");
    ASSERT_STR_EQ(r.rows[0][2], "é");
    ASSERT_STR_EQ(r.rows[0][3], "éfac");
    ASSERT_STR_EQ(r.rows[0][4], "café");
    cbm_cypher_result_free(&r);
    node.name = "中😀";
    cbm_store_upsert_node(s, &node);
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = \"中😀\" "
                            "RETURN size(f.name), substring(f.name, 0, 1), reverse(f.name)",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "2");
    ASSERT_STR_EQ(r.rows[0][1], "中");
    ASSERT_STR_EQ(r.rows[0][2], "😀中");
    cbm_cypher_result_free(&r);

    char name[515];
    memset(name, 'a', 510);
    memcpy(name + 510, "😀", 5);
    node.name = name;
    cbm_store_upsert_node(s, &node);
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) RETURN size(f.name), substring(f.name, 0), "
                            "left(f.name, 511), right(f.name, 511), reverse(f.name)",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "511");
    ASSERT_EQ(strlen(r.rows[0][1]), 510);
    ASSERT_EQ(strlen(r.rows[0][2]), 510);
    ASSERT_EQ(strlen(r.rows[0][3]), 511);
    ASSERT_STR_EQ(r.rows[0][3] + 507, "😀");
    ASSERT_EQ(strlen(r.rows[0][4]), 510);
    cbm_cypher_result_free(&r);

    node.name = "é\xC3X";
    cbm_store_upsert_node(s, &node);
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) RETURN size(f.name), substring(f.name, 1, 1), "
                            "left(f.name, 2), right(f.name, 2), reverse(f.name)",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "4");
    ASSERT_STR_EQ(r.rows[0][1], "\xA9");
    ASSERT_STR_EQ(r.rows[0][2], "é");
    ASSERT_STR_EQ(r.rows[0][3], "\xC3X");
    ASSERT_STR_EQ(r.rows[0][4], "X\xC3\xA9\xC3");
    cbm_cypher_result_free(&r);

    const struct {
        const char *input;
        const char *size;
        const char *reversed;
    } cases[] = {
        {"\xE2\x82", "2", "\x82\xE2"},
        {"\xC0\xAF", "2", "\xAF\xC0"},
        {"\xED\xA0\x80", "3", "\x80\xA0\xED"},
        {"\xF4\x90\x80\x80", "4", "\x80\x80\x90\xF4"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        node.name = cases[i].input;
        cbm_store_upsert_node(s, &node);
        memset(&r, 0, sizeof(r));
        rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN size(f.name), reverse(f.name)",
                                "test", 0, &r);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(r.row_count, 1);
        ASSERT_STR_EQ(r.rows[0][0], cases[i].size);
        ASSERT_STR_EQ(r.rows[0][1], cases[i].reversed);
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_func_multiarg) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "RETURN substring(f.name, 0, 6), left(f.name, 6), "
                                "right(f.name, 5), replace(f.name, \"Order\", \"Req\"), "
                                "coalesce(f.missing, \"fallback\")",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "Handle");    /* substring("HandleOrder",0,6) */
    ASSERT_STR_EQ(r.rows[0][1], "Handle");    /* left(...,6) */
    ASSERT_STR_EQ(r.rows[0][2], "Order");     /* right("HandleOrder",5) */
    ASSERT_STR_EQ(r.rows[0][3], "HandleReq"); /* replace Order->Req */
    ASSERT_STR_EQ(r.rows[0][4], "fallback");  /* coalesce: f.missing empty -> literal */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* issue #874: coalesce() in WHERE — null-safe numeric filter over an optional
 * JSON property. Exact repro shape from the issue: nodes lacking the property
 * fall back to the literal default instead of failing to parse. */
TEST(cypher_issue874_where_coalesce_numeric) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n1 = {.project = "test",
                     .label = "Function",
                     .name = "DeepLoop",
                     .qualified_name = "test.DeepLoop",
                     .file_path = "deep.go",
                     .properties_json = "{\"transitive_loop_depth\":5}"};
    cbm_node_t n2 = {.project = "test",
                     .label = "Function",
                     .name = "NoMetrics",
                     .qualified_name = "test.NoMetrics",
                     .file_path = "flat.go"};
    cbm_store_upsert_node(s, &n1);
    cbm_store_upsert_node(s, &n2);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) "
                                "WHERE coalesce(f.transitive_loop_depth, 0) >= 2 "
                                "RETURN f.qualified_name LIMIT 10",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1); /* only DeepLoop; NoMetrics coalesces to 0 */
    ASSERT_STR_EQ(r.rows[0][0], "test.DeepLoop");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_where_scalar_functions_filter_rows) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (a)-[r]->(b) WHERE type(r) = \"CALLS\" RETURN a.name, b.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    cbm_cypher_result_free(&r);

    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (a)-[r]->(b) WHERE type(r) = \"DEFINES\" RETURN a.name",
                            "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 1);
    ASSERT_STR_EQ(r2.rows[0][0], "main");
    cbm_cypher_result_free(&r2);

    cbm_cypher_result_t r3 = {0};
    rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE toLower(f.name) = \"handleorder\" RETURN f.name", "test", 0,
        &r3);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r3.row_count, 1);
    ASSERT_STR_EQ(r3.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r3);

    cbm_store_close(s);
    PASS();
}

/* issue #874: coalesce() in WHERE with a string fallback and first-arg-wins. */
TEST(cypher_issue874_where_coalesce_string) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    /* Missing property on every node → fallback literal matches all 4 Functions */
    int rc = cbm_cypher_execute(
        s,
        "MATCH (f:Function) WHERE coalesce(f.missing, \"fallback\") = \"fallback\" "
        "RETURN f.name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4);
    cbm_cypher_result_free(&r);

    /* Present first arg wins over the fallback */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE coalesce(f.name, \"zz\") = \"HandleOrder\" RETURN f.name",
        "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 1);
    ASSERT_STR_EQ(r2.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* issue #874: function LHS composes with NOT and AND like any other condition. */
TEST(cypher_issue874_where_coalesce_not_and) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE NOT coalesce(f.missing, \"x\") = \"x\" RETURN f.name", "test",
        0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0); /* every node coalesces to "x" — NOT filters all */
    cbm_cypher_result_free(&r);

    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE coalesce(f.missing, \"1\") = \"1\" "
                            "AND f.name CONTAINS \"Order\" RETURN f.name",
                            "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 3); /* HandleOrder, ValidateOrder, SubmitOrder */
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* issue #874: the other multi-arg scalar functions work in WHERE too. */
TEST(cypher_issue874_where_substring) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE substring(f.name, 0, 6) = \"Handle\" RETURN f.name", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* issue #874: an unrecognised function in WHERE must fail loudly with the
 * supported set, not the misleading "unexpected operator". */
TEST(cypher_issue874_where_unsupported_func_error) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f:Function) WHERE foo(f.name) = \"x\" RETURN f.name", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT_TRUE(strstr(err, "unsupported function 'foo'") != NULL);
    free(err);
    PASS();
}

TEST(cypher_exists_no_callers) {
    /* NOT EXISTS { (f)<-[:CALLS]-() } → functions with no CALLS caller.
     * HandleOrder has only an incoming DEFINES edge (not CALLS), so it is the
     * sole match — proving EXISTS is edge-type-specific (in_degree=1 here). */
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE NOT EXISTS { (f)<-[:CALLS]-() } RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_skill_dead_code_recipe_excludes_referenced_callbacks) {
    /* The installed skill's dead-code recipe: no inbound CALLS and no inbound
     * CALL_REFERENCE, one edge type per EXISTS. OnEvent is a callback that
     * Register passes by reference, so it is not a candidate; HandleOrder and
     * Register have neither kind of caller. NOT EXISTS on CALLS alone would
     * also list OnEvent. */
    cbm_store_t *s = setup_cypher_store();
    cbm_node_t reg = {.project = "test",
                      .label = "Function",
                      .name = "Register",
                      .qualified_name = "test.Register",
                      .file_path = "event.go"};
    cbm_node_t cb = {.project = "test",
                     .label = "Function",
                     .name = "OnEvent",
                     .qualified_name = "test.OnEvent",
                     .file_path = "event.go"};
    int64_t reg_id = cbm_store_upsert_node(s, &reg);
    int64_t cb_id = cbm_store_upsert_node(s, &cb);
    cbm_edge_t ref = {
        .project = "test", .source_id = reg_id, .target_id = cb_id, .type = "CALL_REFERENCE"};
    cbm_store_insert_edge(s, &ref);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE NOT EXISTS { (f)<-[:CALLS]-() } AND NOT "
                                "EXISTS { (f)<-[:CALL_REFERENCE]-() } RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    bool handle = false;
    bool regd = false;
    for (int i = 0; i < r.row_count; i++) {
        ASSERT(strcmp(r.rows[i][0], "OnEvent") != 0);
        handle = handle || strcmp(r.rows[i][0], "HandleOrder") == 0;
        regd = regd || strcmp(r.rows[i][0], "Register") == 0;
    }
    ASSERT(handle && regd);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exists_match_form_and_bare_pattern_read_as_the_braced_form) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        int rows;
    } cases[] = {
        {"MATCH (f:Function) WHERE NOT EXISTS { MATCH (f)<-[:CALLS]-() } RETURN f.name", 1},
        {"MATCH (f:Function) WHERE NOT (f)<-[:CALLS]-() RETURN f.name", 1},
        {"MATCH (f:Function) WHERE EXISTS { MATCH (f)-[:CALLS]->() } RETURN f.name", 2},
        {"MATCH (f:Function) WHERE (f)-[:CALLS]->() RETURN f.name", 2},
        {"MATCH (f:Function) WITH f WHERE (f)-[:CALLS]->() RETURN f.name", 2},
        {"MATCH (f:Function) WHERE (f)<-[:USAGE|DEFINES]-() RETURN f.name", 1},
        {"MATCH (f:Function) WHERE EXISTS { (f)<-[:USAGE|DEFINES]-() } RETURN f.name", 1},
        {"MATCH (f:Function) WHERE (f.name = \"HandleOrder\") RETURN f.name", 1},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(r.row_count, cases[i].rows);
        if (cases[i].rows == 1) {
            ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exists_bare_and_match_forms_refuse_what_a_single_hop_check_drops) {
    cbm_store_t *s = setup_cypher_store();
    const char *queries[] = {
        "MATCH (a:Function) MATCH (b:Function) WHERE (a)-[:CALLS]->(b) RETURN a.name, b.name",
        "MATCH (a:Function) WHERE (a)-[:CALLS]->(b) RETURN a.name",
        "MATCH (f:Function) WHERE NOT (f)<-[:CALLS]-(g) RETURN f.name",
        "MATCH (f:Function) WHERE (f)<-[:DEFINES]-(:Module) RETURN f.name",
        "MATCH (f:Function) WHERE (f)-[:CALLS]->({name: \"LogError\"}) RETURN f.name",
        "MATCH (f:Function) WHERE (f)-[:CALLS*1..3]->() RETURN f.name",
        "MATCH (f:Function) WHERE (f)-[r:CALLS]->() RETURN f.name",
        "MATCH (f:Function) WHERE NOT (f:Module)<-[:CALLS]-() RETURN f.name",
        "MATCH (f:Function) WHERE (:Function)<-[:CALLS]-() RETURN f.name",
        "MATCH (f:Function) WHERE (f)-[:CALLS]->()-[:CALLS]->() RETURN f.name",
        "MATCH (f:Function) WHERE EXISTS { MATCH (f)-[:CALLS*2]->() } RETURN f.name",
        "MATCH (f:Function) WHERE NOT EXISTS { (f)<-[:CALLS]-(:Module) } RETURN f.name",
        "MATCH (f:Function) WHERE EXISTS { (f)-[:CALLS*1..2]->() } RETURN f.name",
        "MATCH (f:Function) WHERE EXISTS { (f)-[:CALLS]->(g:Function) } RETURN f.name",
        "MATCH (f:Function) WHERE EXISTS { (f {name: \"HandleOrder\"})-[:CALLS]->() } "
        "RETURN f.name",
        "MATCH (a:Function) MATCH (b:Function) WHERE EXISTS { (a)-[:CALLS]->(b) } "
        "RETURN a.name, b.name",
        "MATCH (a:Function)-[r:CALLS]->(b:Function) WHERE EXISTS { (a)-[r:CALLS]->() } "
        "RETURN a.name",
        "MATCH (f:Function) WITH f, f.name AS g WHERE EXISTS { (f)-[:CALLS]->(g) } RETURN f.name",
        "MATCH (f:Function) WHERE EXISTS { (f)-[g:CALLS]->(g) } RETURN f.name",
        "MATCH (f:Function) WHERE NOT (fn)<-[:CALLS]-() RETURN f.name",
        "MATCH (f:Function) WITH f.name AS n WHERE (f)-[:CALLS]->() RETURN n",
        "MATCH (f:Function) WITH f, count(*) AS c WHERE NOT (c)<-[:CALLS]-() RETURN f.name",
        "MATCH (f:Function) WITH CASE WHEN f.name = \"x\" THEN 1 ELSE 0 END AS k WHERE "
        "(k)-[:CALLS]->() "
        "RETURN k",
        "MATCH (f:Function) WHERE EXISTS { MATCH (fn)-[:CALLS]->() } RETURN f.name",
    };
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, queries[i], "test", 0, &r);
        ASSERT_NEQ(rc, 0);
        ASSERT_EQ(r.row_count, 0);
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exists_braced_form_allows_unbound_pattern_variables_and_tests_the_anchor_label) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        int rows;
        const char *only;
    } cases[] = {
        {"MATCH (f:Function) WHERE EXISTS { (f)-[:CALLS]->(g) } RETURN f.name", 2, NULL},
        {"MATCH (f:Function) WHERE EXISTS { MATCH (f)-[:CALLS]->(g) } RETURN f.name", 2, NULL},
        {"MATCH (f:Function) WHERE EXISTS { (f)-[r:CALLS]->() } RETURN f.name", 2, NULL},
        {"MATCH (f:Function) WHERE EXISTS { (f)-[r:CALLS]->(g) } RETURN f.name", 2, NULL},
        {"MATCH (f:Function) WHERE NOT EXISTS { (f)<-[:CALLS]-(caller) } RETURN f.name", 1,
         "HandleOrder"},
        {"MATCH (n) WHERE EXISTS { (n)-[:CALLS|DEFINES]->() } RETURN n.name", 3, NULL},
        {"MATCH (n) WHERE EXISTS { (n:Function)-[:CALLS|DEFINES]->() } RETURN n.name", 2, NULL},
        {"MATCH (n) WHERE EXISTS { (n:Module)-[:CALLS|DEFINES]->() } RETURN n.name", 1, "main"},
        {"MATCH (n) WHERE NOT EXISTS { (n:Function)-[:CALLS|DEFINES]->() } RETURN n.name", 3, NULL},
        {"MATCH (f:Function) WHERE EXISTS { (f:Module)-[:CALLS]->() } RETURN f.name", 0, NULL},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(r.row_count, cases[i].rows);
        if (cases[i].only) {
            ASSERT_STR_EQ(r.rows[0][0], cases[i].only);
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_where_refuses_a_variable_no_match_or_with_binds) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        bool refused;
        int rows;
    } cases[] = {
        {"MATCH (f:Function) WHERE zz.name = \"x\" RETURN f.name", true, 0},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a WHERE b.name = \"SubmitOrder\" RETURN a.name",
         true, 0},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a WHERE a.name = b.name RETURN a.name", true, 0},
        {"MATCH (f:Function) WHERE toLower(zz.name) = \"x\" RETURN f.name", true, 0},
        {"MATCH (f:Function) WHERE coalesce(zz.start_line, 0) > 1 RETURN f.name", true, 0},
        {"MATCH (f:Function) WHERE zz:Function RETURN f.name", true, 0},
        {"MATCH (a:Function)-[r:CALLS]->(b) WHERE type(r) = \"CALLS\" AND b.name = \"SubmitOrder\" "
         "RETURN a.name",
         false, 1},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WHERE calls > 1 RETURN a.name",
         false, 1},
        {"MATCH (a:Function)-[:CALLS]->(b) WHERE a.name = b.name RETURN a.name", false, 0},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc != 0, cases[i].refused);
        ASSERT_EQ(r.row_count, cases[i].rows);
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_aggregate_over_no_rows_reports_the_empty_group) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        int rows;
        const char *value;
    } cases[] = {
        {"MATCH (f:Function) WHERE f.name = \"zzz\" WITH count(f) AS n RETURN n", 1, "0"},
        {"MATCH (f:Function) WHERE f.name = \"zzz\" WITH sum(f.start_line) AS n RETURN n", 1, "0"},
        {"MATCH (f:Function) WHERE f.name = \"zzz\" WITH count(f) AS n WHERE n > 0 RETURN n", 0,
         NULL},
        {"MATCH (f:Function) WHERE f.name = \"zzz\" WITH f.name AS k, count(f) AS n RETURN k, n", 0,
         NULL},
        {"MATCH (f:Function) WHERE f.name = \"zzz\" RETURN count(f)", 1, "0"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(r.row_count, cases[i].rows);
        if (cases[i].value) {
            ASSERT_STR_EQ(r.rows[0][0], cases[i].value);
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_order_by_an_unreturned_expression_sorts_or_is_refused) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        bool refused;
        int rows;
        const char *first;
        int cols;
    } cases[] = {
        {"MATCH (f:Function) WITH f.qualified_name AS q ORDER BY f.name DESC LIMIT 1 RETURN q",
         false, 1, "test.ValidateOrder", 1},
        {"MATCH (f:Function) WITH f.qualified_name AS q ORDER BY f.name RETURN q", false, 4,
         "test.HandleOrder", 1},
        {"MATCH (f:Function) RETURN f.qualified_name ORDER BY f.name DESC LIMIT 1", false, 1,
         "test.ValidateOrder", 1},
        {"MATCH (f:Function) RETURN f.name AS n ORDER BY f.name DESC LIMIT 1", false, 1,
         "ValidateOrder", 1},
        {"MATCH (f:Function) RETURN * ORDER BY f.name DESC LIMIT 1", false, 1, "ValidateOrder", 4},
        {"MATCH (f:Function) RETURN * ORDER BY f.end_line DESC LIMIT 1", false, 1, "HandleOrder",
         4},
        {"MATCH (f:Function) WITH f RETURN f.qualified_name ORDER BY f.name DESC LIMIT 1", false, 1,
         "test.ValidateOrder", 1},
        {"MATCH (f:Function) WITH DISTINCT f.qualified_name AS q ORDER BY f.name RETURN q", true, 0,
         NULL, 1},
        {"MATCH (f:Function) WITH count(f) AS n ORDER BY f.name RETURN n", true, 0, NULL, 1},
        {"MATCH (f:Function) WITH f.name AS n ORDER BY zz.name RETURN n", true, 0, NULL, 1},
        {"MATCH (f:Function) RETURN DISTINCT f.qualified_name ORDER BY f.name", true, 0, NULL, 1},
        {"MATCH (f:Function) RETURN count(f) ORDER BY f.name", true, 0, NULL, 1},
        {"MATCH (f:Function) RETURN f.name ORDER BY count(f)", true, 0, NULL, 1},
        {"MATCH (f:Function) WITH f, count(f) AS c ORDER BY count(f) RETURN c", true, 0, NULL, 1},
        {"MATCH (f:Function) RETURN count(f) ORDER BY count(f)", false, 1, "4", 1},
        {"MATCH (f:Function) RETURN f.name ORDER BY zz.name", true, 0, NULL, 1},
        {"MATCH (f:Function) WITH f.name AS n RETURN n ORDER BY f.name", true, 0, NULL, 1},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc != 0, cases[i].refused);
        ASSERT_EQ(r.row_count, cases[i].rows);
        if (cases[i].first) {
            ASSERT_EQ(r.col_count, cases[i].cols);
            ASSERT_STR_EQ(r.rows[0][0], cases[i].first);
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exists_has_outgoing_calls) {
    /* EXISTS { (f)-[:CALLS]->() } → functions that call something.
     * HandleOrder (→ValidateOrder, →LogError) and ValidateOrder (→SubmitOrder). */
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE EXISTS { (f)-[:CALLS]->() } RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);

    rc = cbm_cypher_execute(s,
                            "MATCH (a)-[:CALLS]->(b) WHERE b.name <> \"SubmitOrder\" "
                            "RETURN a.name, b.name",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);

    rc = cbm_cypher_execute(s,
                            "MATCH (a)-[:CALLS]->(b) WHERE b.name = \"SubmitOrder\" OR "
                            "NOT b.name = \"SubmitOrder\" RETURN count(*)",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "3");
    cbm_cypher_result_free(&r);

    rc = cbm_cypher_execute(s,
                            "MATCH (a)-[:CALLS]->(b) WITH a, b WHERE NOT b.name = "
                            "\"SubmitOrder\" RETURN a.name, b.name",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_calls_relationship) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "RETURN f.name, g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* HandleOrder→ValidateOrder, HandleOrder→LogError, ValidateOrder→SubmitOrder */
    ASSERT_EQ(r.row_count, 3);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_calls_with_where) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WHERE f.name = \"HandleOrder\" "
                                "RETURN f.name, g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2); /* →ValidateOrder, →LogError */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_inbound) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)<-[:CALLS]-(g:Function) "
                                "WHERE f.name = \"ValidateOrder\" "
                                "RETURN g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1); /* HandleOrder calls ValidateOrder */
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_count) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "RETURN f.name, COUNT(g) AS cnt",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* HandleOrder→2, ValidateOrder→1 */
    ASSERT_EQ(r.row_count, 2);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_optional_bound_terminal_count_ignores_unbound) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) OPTIONAL MATCH (t)-[:CALLS]->(f) "
                                "RETURN f.name, COUNT(t) AS cnt",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4);

    for (int i = 0; i < r.row_count; i++) {
        const char *name = r.rows[i][0];
        const char *count = r.rows[i][1];
        if (strcmp(name, "HandleOrder") == 0) {
            ASSERT_STR_EQ(count, "0");
        } else if (strcmp(name, "ValidateOrder") == 0 || strcmp(name, "SubmitOrder") == 0 ||
                   strcmp(name, "LogError") == 0) {
            ASSERT_STR_EQ(count, "1");
        } else {
            ASSERT_TRUE(false);
        }
    }

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name LIMIT 2", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_order_by) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name ORDER BY f.name ASC", "test",
                                0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4);
    /* Alphabetical: HandleOrder, LogError, SubmitOrder, ValidateOrder */
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[1][0], "LogError");
    ASSERT_STR_EQ(r.rows[2][0], "SubmitOrder");
    ASSERT_STR_EQ(r.rows[3][0], "ValidateOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_variable_length) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    /* HandleOrder →CALLS→ ValidateOrder →CALLS→ SubmitOrder (2 hops) */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS*1..3]->(g:Function) "
                                "WHERE f.name = \"HandleOrder\" "
                                "RETURN g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* Should find: ValidateOrder (1 hop), SubmitOrder (2 hops), LogError (1 hop) */
    ASSERT_GTE(r.row_count, 3);
    ASSERT_FALSE(r.truncated);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_variable_length_repeated_node_var_unifies) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS*1..2]->(f:Function) "
                                "RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Reproduce-first (#887): an EXPLICIT variable-length upper bound must still be
 * capped at the engine ceiling (cbm_cypher_max_depth(), default 10). On
 * origin/main, expand_var_length honoured an explicit `*1..N` verbatim (only the
 * unbounded `*` / `*..m` forms were capped), so `[:CALLS*1..N]` passed N straight
 * to cbm_store_bfs — an unbounded traversal (a DoS on cyclic graphs). RED before
 * the clamp: a *1..12 walk over a 13-node chain
 * returns all 12 hops (N01..N12). GREEN after: it stops at the depth-10 ceiling
 * (N01..N10); N11/N12 are never emitted. max_rows=64 keeps the binding-expansion
 * cap (bind_cap*10) well above the hop count, so DEPTH — not the binding cap — is
 * the bound under test. */
TEST(cypher_exec_var_length_explicit_bound_capped) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    /* Linear chain N00 -CALLS-> N01 -> ... -> N12 (13 nodes, one node per hop). */
    int64_t ids[13];
    for (int i = 0; i < 13; i++) {
        char name[8];
        char qn[24];
        snprintf(name, sizeof(name), "N%02d", i);
        snprintf(qn, sizeof(qn), "test.N%02d", i);
        cbm_node_t n = {.project = "test",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "chain.go"};
        ids[i] = cbm_store_upsert_node(s, &n);
    }
    for (int i = 0; i < 12; i++) {
        cbm_edge_t e = {
            .project = "test", .source_id = ids[i], .target_id = ids[i + 1], .type = "CALLS"};
        cbm_store_insert_edge(s, &e);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function {name: \"N00\"})-[:CALLS*1..12]->"
                                "(x:Function) RETURN x.name",
                                "test", 64, &r);
    ASSERT_EQ(rc, 0);

    /* Capped at 10 hops → exactly N01..N10; N11/N12 are beyond the ceiling. */
    ASSERT_EQ(r.row_count, 10);
    bool saw_n10 = false;
    bool saw_n11 = false;
    bool saw_n12 = false;
    for (int i = 0; i < r.row_count; i++) {
        const char *v = r.rows[i][0];
        if (v && strcmp(v, "N10") == 0) {
            saw_n10 = true;
        }
        if (v && strcmp(v, "N11") == 0) {
            saw_n11 = true;
        }
        if (v && strcmp(v, "N12") == 0) {
            saw_n12 = true;
        }
    }
    ASSERT_TRUE(saw_n10);  /* within the ceiling — proves the traversal really ran */
    ASSERT_FALSE(saw_n11); /* clamped away */
    ASSERT_FALSE(saw_n12);
    ASSERT_TRUE(r.truncated);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Pin the relationship-trail contract: a self-loop edge cannot be reused
 * within one variable-length trail, so *2..2 yields no fabricated match. */
TEST(cypher_exec_var_length_no_reuse_self_loop) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    cbm_node_t n = {.project = "test",
                    .label = "Function",
                    .name = "Recursive",
                    .qualified_name = "test.Recursive",
                    .file_path = "recursive.go"};
    int64_t id = cbm_store_upsert_node(s, &n);
    cbm_edge_t e = {.project = "test", .source_id = id, .target_id = id, .type = "CALLS"};
    cbm_store_insert_edge(s, &e);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function {name: \"Recursive\"})-[:CALLS*2..2]"
                                "->(g:Function) RETURN g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_var_length_truncation_surfaces_warning) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    int64_t ids[18];
    for (int i = 0; i < 18; i++) {
        char name[16];
        snprintf(name, sizeof(name), "node-%d", i);
        cbm_node_t node = {.project = "test",
                           .label = "Function",
                           .name = name,
                           .qualified_name = name,
                           .file_path = "graph.c"};
        ids[i] = cbm_store_upsert_node(s, &node);
    }
    for (int source = 0; source < 17; source++) {
        for (int target = source + 1; target < 18; target++) {
            cbm_edge_t edge = {.project = "test",
                               .source_id = ids[source],
                               .target_id = ids[target],
                               .type = "CALLS"};
            cbm_store_insert_edge(s, &edge);
        }
    }

    cbm_cypher_result_t result = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function {name: \"node-0\"})-[:CALLS*10..10]->"
                                "(b:Function) RETURN b.name",
                                "test", 0, &result);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(result.warning);
    ASSERT_TRUE(strstr(result.warning, "traversal budget") != NULL);
    ASSERT_TRUE(result.row_count > 0);

    cbm_cypher_result_free(&result);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_defines_edge) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (m:Module)-[:DEFINES]->(f:Function) "
                                "RETURN m.name, f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "main");
    ASSERT_STR_EQ(r.rows[0][1], "HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_no_results) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.name = \"NonExistent\"", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_numeric) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.start_line > \"8\" "
                                "RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* HandleOrder starts at 10 */
    ASSERT_GTE(r.row_count, 1);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* --- Ported from cypher_test.go: TestExecuteDistinct --- */
TEST(cypher_exec_distinct) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN DISTINCT f.label", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* All 4 Function nodes share label "Function" → 1 distinct row */
    ASSERT_EQ(r.row_count, 1);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* issue #238: WITH DISTINCT must deduplicate projected rows (previously the
 * DISTINCT keyword on WITH was parsed but silently ignored). */
TEST(cypher_exec_with_distinct_issue238) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    /* 4 Function nodes all share label "Function" → WITH DISTINCT collapses to
     * one row; without dedup this returned 4. */
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WITH DISTINCT f.label AS lbl RETURN lbl",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);

    /* Control: without DISTINCT, all 4 rows flow through. */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WITH f.label AS lbl RETURN lbl", "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 4);
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* issue #241: label tests in WHERE clauses (openCypher `WHERE n:Label`) —
 * previously a parse error. */
TEST(cypher_exec_where_label_test_issue241) {
    cbm_store_t *s = setup_cypher_store();

    /* f:Function is true for all 4 Function nodes. */
    cbm_cypher_result_t r = {0};
    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE f:Function RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4);
    cbm_cypher_result_free(&r);

    /* f:Class matches none of the functions. */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f:Class RETURN f.name", "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 0);
    cbm_cypher_result_free(&r2);

    /* Negated label test: NOT f:Class is always true. */
    cbm_cypher_result_t r3 = {0};
    rc =
        cbm_cypher_execute(s, "MATCH (f:Function) WHERE NOT f:Class RETURN f.name", "test", 0, &r3);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r3.row_count, 4);
    cbm_cypher_result_free(&r3);

    cbm_store_close(s);
    PASS();
}

/* issue #239: COUNT(DISTINCT x) — previously a parse error. */
TEST(cypher_exec_count_distinct_issue239) {
    cbm_store_t *s = setup_cypher_store();

    /* 4 functions all share label "Function" → COUNT(DISTINCT f.label) = 1. */
    cbm_cypher_result_t r = {0};
    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) RETURN count(DISTINCT f.label)", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "1");
    cbm_cypher_result_free(&r);

    /* Non-distinct COUNT counts all 4 occurrences. */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN count(f.label)", "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_STR_EQ(r2.rows[0][0], "4");
    cbm_cypher_result_free(&r2);

    /* DISTINCT over the 4 unique function names = 4. */
    cbm_cypher_result_t r3 = {0};
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN count(DISTINCT f.name)", "test", 0, &r3);
    ASSERT_EQ(rc, 0);
    ASSERT_STR_EQ(r3.rows[0][0], "4");
    cbm_cypher_result_free(&r3);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_stages_run_in_order_and_carry_only_what_they_project) {
    cbm_store_t *s = setup_cypher_store();
    const struct {
        const char *query;
        bool refused;
        int rows;
        const char *first;
        const char *second;
    } cases[] = {
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WITH a, calls WHERE calls > 1 "
         "RETURN a.name, calls",
         false, 1, "HandleOrder", "2"},
        {"MATCH (f:Function) WITH f WHERE f.name STARTS WITH \"Handle\" WITH f.name AS n RETURN n",
         false, 1, "HandleOrder", NULL},
        {"MATCH (f:Function) WITH f ORDER BY f.name LIMIT 2 WITH count(f) AS n RETURN n", false, 1,
         "2", NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WITH a, calls WHERE calls > 0 "
         "WITH a.name AS name, calls WHERE calls = 2 RETURN *",
         false, 1, "HandleOrder", "2"},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, b WITH DISTINCT a RETURN a.name", false, 2, NULL,
         NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WITH a.name AS name, calls "
         "ORDER BY calls DESC LIMIT 1 RETURN name, calls",
         false, 1, "HandleOrder", "2"},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WITH a, calls WHERE calls > 1 "
         "RETURN a.name AS n UNION MATCH (f:Function) WITH f WHERE f.name = \"LogError\" "
         "WITH f.name AS n RETURN n",
         false, 2, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a WITH b RETURN b.name", true, 0, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, b WITH a RETURN b.name", true, 0, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, count(b) AS calls WITH a WHERE calls > 1 "
         "RETURN a.name",
         true, 0, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, b WITH a WHERE b.name = \"SubmitOrder\" "
         "RETURN a.name",
         true, 0, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a, b WITH a WHERE a.name = b.name RETURN a.name",
         true, 0, NULL, NULL},
        {"MATCH (a:Function)-[:CALLS]->(b) WITH a WHERE b.name = \"SubmitOrder\" WITH a "
         "RETURN a.name",
         true, 0, NULL, NULL},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, cases[i].query, "test", 0, &r);
        ASSERT_EQ(rc != 0, cases[i].refused);
        ASSERT_EQ(r.row_count, cases[i].rows);
        if (cases[i].first) {
            ASSERT_STR_EQ(r.rows[0][0], cases[i].first);
        }
        if (cases[i].second) {
            ASSERT_STR_EQ(r.rows[0][1], cases[i].second);
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

/* issue #373: an unsupported computed expression in WITH/RETURN (an unknown
 * function like split(...) or list indexing [..]) must FAIL LOUDLY with a clear
 * "unsupported function" error rather than silently projecting an empty column
 * (which looks like a valid-but-blank result and hides the real problem). */
/* issue #1919: a variable the WITH clause dropped must be REFUSED, not projected
 * as an empty column. `g` does not survive `WITH f.name AS caller`, so naming it
 * afterwards is a query fault. The old code answered NULL for the unbound name,
 * rendered it "", and exited clean — a column of nothing that reads as "the graph
 * holds no such data" rather than "your query named something out of scope".
 * Same principle as #373: fail loudly instead of projecting a blank column. */
TEST(cypher_rejects_projection_of_dropped_with_var_issue1919) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function)-[:CALLS]->(g) WITH f.name AS caller RETURN caller, g.name", "test",
        0, &r);
    ASSERT_TRUE(rc != 0);
    ASSERT_NOT_NULL(r.error);
    /* The message has to name the offending variable — an error that does not
     * say which name is wrong sends the reader back to guessing. */
    ASSERT_TRUE(strstr(r.error, "g") != NULL);
    ASSERT_TRUE(strstr(r.error, "scope") != NULL);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* The guard must NOT reject an OPTIONAL MATCH target that simply did not match.
 * `g` is a declared pattern variable there, so it stays in scope; it is merely
 * unbound at run time, and projecting "" for it is the documented convention.
 * This is the line between the two cases, and the reason the check reads the
 * query's declared variables rather than the run-time bindings. */
TEST(cypher_optional_match_target_still_allowed_issue1919) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) OPTIONAL MATCH (f)-[:CALLS]->(g) RETURN f.name, g.name", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_TRUE(r.row_count > 0);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* An alias the WITH created is in scope afterwards, and a name carried through
 * unchanged is too. Both must keep working. */
TEST(cypher_with_alias_stays_in_scope_issue1919) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g) WITH f.name AS caller, g AS "
                                "callee RETURN caller, callee.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_TRUE(r.row_count > 0);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_unsupported_func_errors_issue373) {
    cbm_store_t *s = setup_cypher_store();

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WITH split(f.name)[0] AS top, count(*) AS c RETURN top, c", "test",
        0, &r);
    ASSERT_TRUE(rc != 0); /* unsupported function now fails loudly */
    ASSERT_NOT_NULL(r.error);
    ASSERT_TRUE(strstr(r.error, "unsupported") != NULL);
    ASSERT_TRUE(strstr(r.error, "split") != NULL);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* A recognised function still works, and an unknown one in plain RETURN errors. */
TEST(cypher_exec_unknown_func_return_errors) {
    cbm_store_t *s = setup_cypher_store();

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN nosuchfunc(f.name)", "test", 0, &r);
    ASSERT_TRUE(rc != 0);
    ASSERT_NOT_NULL(r.error);
    ASSERT_TRUE(strstr(r.error, "unsupported function") != NULL);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* issue #242: openCypher label alternation in MATCH — (n:A|B). */
TEST(cypher_exec_label_alternation_issue242) {
    cbm_store_t *s = setup_cypher_store();

    /* Store has 4 Function + 1 Module node → alternation seeds all 5. */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (n:Function|Module) RETURN n.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 5);
    cbm_cypher_result_free(&r);

    /* Alternation with a non-existent label still returns the existing one. */
    cbm_cypher_result_t r2 = {0};
    rc = cbm_cypher_execute(s, "MATCH (n:Function|Class) RETURN n.name", "test", 0, &r2);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r2.row_count, 4);
    cbm_cypher_result_free(&r2);

    cbm_store_close(s);
    PASS();
}

/* --- Ported from cypher_test.go: TestExecuteInlinePropertyFilter --- */
TEST(cypher_exec_inline_props) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function {name: \"SubmitOrder\"}) "
                                "RETURN f.name, f.qualified_name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* --- Ported from cypher_test.go: TestParseWhereStartsWith --- */
TEST(cypher_parse_where_starts_with) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f:Function) WHERE f.name STARTS WITH \"Send\" RETURN f", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, "STARTS WITH");
    ASSERT_STR_EQ(q->where->root->cond.value, "Send");
    cbm_query_free(q);
    PASS();
}

/* --- Ported from cypher_test.go: TestParseWhereContains --- */
TEST(cypher_parse_where_contains) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f:Function) WHERE f.name CONTAINS \"Handler\" RETURN f", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, "CONTAINS");
    ASSERT_STR_EQ(q->where->root->cond.value, "Handler");
    cbm_query_free(q);
    PASS();
}

/* --- Ported from cypher_test.go: TestParseWhereNumericComparison --- */
TEST(cypher_parse_where_numeric) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) WHERE f.start_line > 10 RETURN f", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, ">");
    ASSERT_STR_EQ(q->where->root->cond.value, "10");
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  EDGE PROPERTY TESTS (ported from cypher_test.go Feature 2)
 * ══════════════════════════════════════════════════════════════════ */

/* Helper: set up store with HTTP_CALLS edge having properties.
 * Creates same graph as setup_cypher_store + one HTTP_CALLS edge. */
static cbm_store_t *setup_cypher_http_store(void) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");

    cbm_node_t n1 = {.project = "test",
                     .label = "Function",
                     .name = "HandleOrder",
                     .qualified_name = "test.main.HandleOrder",
                     .file_path = "main.go",
                     .start_line = 10,
                     .end_line = 30};
    cbm_node_t n2 = {.project = "test",
                     .label = "Function",
                     .name = "ValidateOrder",
                     .qualified_name = "test.service.ValidateOrder",
                     .file_path = "service.go",
                     .start_line = 5,
                     .end_line = 20};
    cbm_node_t n3 = {.project = "test",
                     .label = "Function",
                     .name = "SubmitOrder",
                     .qualified_name = "test.service.SubmitOrder",
                     .file_path = "service.go",
                     .start_line = 25,
                     .end_line = 50};

    int64_t id1 = cbm_store_upsert_node(s, &n1);
    cbm_store_upsert_node(s, &n2);
    int64_t id3 = cbm_store_upsert_node(s, &n3);

    cbm_edge_t http = {
        .project = "test",
        .source_id = id1,
        .target_id = id3,
        .type = "HTTP_CALLS",
        .properties_json =
            "{\"url_path\":\"/api/orders\",\"confidence\":0.85,\"method\":\"POST\"}"};
    cbm_store_insert_edge(s, &http);

    return s;
}

/* Helper: set up store with TWO HTTP_CALLS edges for filtering tests. */
static cbm_store_t *setup_cypher_multi_edge_store(void) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "testproj", "/tmp/test");

    cbm_node_t n1 = {.project = "testproj",
                     .label = "Function",
                     .name = "SendOrder",
                     .qualified_name = "testproj.caller.SendOrder",
                     .file_path = "caller/client.go"};
    cbm_node_t n2 = {.project = "testproj",
                     .label = "Function",
                     .name = "HandleOrder",
                     .qualified_name = "testproj.handler.HandleOrder",
                     .file_path = "handler/routes.go"};
    cbm_node_t n3 = {.project = "testproj",
                     .label = "Function",
                     .name = "HandleHealth",
                     .qualified_name = "testproj.handler.HandleHealth",
                     .file_path = "handler/health.go"};

    int64_t id1 = cbm_store_upsert_node(s, &n1);
    int64_t id2 = cbm_store_upsert_node(s, &n2);
    int64_t id3 = cbm_store_upsert_node(s, &n3);

    cbm_edge_t e1 = {.project = "testproj",
                     .source_id = id1,
                     .target_id = id2,
                     .type = "HTTP_CALLS",
                     .properties_json =
                         "{\"url_path\":\"/api/orders\",\"confidence\":0.85,\"method\":\"POST\"}"};
    cbm_edge_t e2 = {.project = "testproj",
                     .source_id = id1,
                     .target_id = id3,
                     .type = "HTTP_CALLS",
                     .properties_json = "{\"url_path\":\"/health\",\"confidence\":0.45}"};
    cbm_store_insert_edge(s, &e1);
    cbm_store_insert_edge(s, &e2);

    return s;
}

/* Helper: find a column value in a cypher result row */
static const char *cypher_get_col(const cbm_cypher_result_t *r, int row, const char *col) {
    for (int c = 0; c < r->col_count; c++) {
        if (strcmp(r->columns[c], col) == 0)
            return r->rows[row][c];
    }
    return NULL;
}

/* Helper: check if any row has a column matching a value */
static bool cypher_has_row_with(const cbm_cypher_result_t *r, const char *col, const char *val) {
    int ci = -1;
    for (int c = 0; c < r->col_count; c++) {
        if (strcmp(r->columns[c], col) == 0) {
            ci = c;
            break;
        }
    }
    if (ci < 0)
        return false;
    for (int row = 0; row < r->row_count; row++) {
        if (strcmp(r->rows[row][ci], val) == 0)
            return true;
    }
    return false;
}

TEST(cypher_edge_prop_access) {
    cbm_store_t *s = setup_cypher_http_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function)-[r:HTTP_CALLS]->(b:Function) "
                                "RETURN a.name, b.name, r.url_path, r.confidence",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "a.name"), "HandleOrder");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "SubmitOrder");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.url_path"), "/api/orders");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.confidence"), "0.85");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

typedef struct {
    atomic_int *ready;
    atomic_int *start;
    bool succeeded;
} cypher_edge_thread_ctx_t;

static void *cypher_edge_props_concurrently(void *opaque) {
    cypher_edge_thread_ctx_t *ctx = opaque;
    cbm_store_t *store = setup_cypher_http_store();
    if (!store) {
        return NULL;
    }

    /* Keep projection busy after the store scan has completed.  A single-edge
     * query can be incidentally ordered by SQLite's internal mutexes, masking
     * the independent Cypher scratch-buffer race from TSan. */
    cbm_node_t source = {.project = "test",
                         .label = "Function",
                         .name = "HandleOrder",
                         .qualified_name = "test.main.HandleOrder",
                         .file_path = "main.go",
                         .start_line = 10,
                         .end_line = 30};
    int64_t source_id = cbm_store_upsert_node(store, &source);
    for (int i = 0; i < 256; i++) {
        char name[64];
        char qualified_name[96];
        snprintf(name, sizeof(name), "ConcurrentTarget%d", i);
        snprintf(qualified_name, sizeof(qualified_name), "test.concurrent.%s", name);
        cbm_node_t target = {.project = "test",
                             .label = "Function",
                             .name = name,
                             .qualified_name = qualified_name,
                             .file_path = "concurrent.go"};
        int64_t target_id = cbm_store_upsert_node(store, &target);
        cbm_edge_t edge = {
            .project = "test",
            .source_id = source_id,
            .target_id = target_id,
            .type = "HTTP_CALLS",
            .properties_json =
                "{\"url_path\":\"/api/orders\",\"confidence\":0.85,\"method\":\"POST\"}"};
        if (source_id < 0 || target_id < 0 || cbm_store_insert_edge(store, &edge) < 0) {
            cbm_store_close(store);
            return NULL;
        }
    }

    atomic_fetch_add_explicit(ctx->ready, 1, memory_order_release);
    while (atomic_load_explicit(ctx->start, memory_order_acquire) == 0) {
        cbm_usleep(1000);
    }
    ctx->succeeded = true;
    for (int i = 0; i < 128; i++) {
        cbm_cypher_result_t result = {0};
        int rc = cbm_cypher_execute(store,
                                    "MATCH (a:Function)-[r:HTTP_CALLS]->(b:Function) "
                                    "RETURN r.url_path, r.confidence, r.method",
                                    "test", 0, &result);
        if (rc != 0 || result.row_count != 257 ||
            strcmp(cypher_get_col(&result, 0, "r.url_path"), "/api/orders") != 0 ||
            strcmp(cypher_get_col(&result, 0, "r.confidence"), "0.85") != 0 ||
            strcmp(cypher_get_col(&result, 0, "r.method"), "POST") != 0) {
            ctx->succeeded = false;
        }
        cbm_cypher_result_free(&result);
        if (!ctx->succeeded) {
            break;
        }
    }
    cbm_store_close(store);
    return NULL;
}

/* Daemon sessions execute independent graph queries concurrently. TSan must
 * see no shared rotating edge-property scratch buffer between those threads. */
TEST(cypher_edge_prop_storage_is_per_thread) {
    atomic_int ready;
    atomic_int start;
    atomic_init(&ready, 0);
    atomic_init(&start, 0);
    cypher_edge_thread_ctx_t ctx[2] = {
        {.ready = &ready, .start = &start},
        {.ready = &ready, .start = &start},
    };
    cbm_thread_t threads[2];
    bool started0 = cbm_thread_create(&threads[0], 0, cypher_edge_props_concurrently, &ctx[0]) == 0;
    bool started1 = cbm_thread_create(&threads[1], 0, cypher_edge_props_concurrently, &ctx[1]) == 0;
    for (int spins = 0; started0 && started1 && spins < 5000 &&
                        atomic_load_explicit(&ready, memory_order_acquire) < 2;
         spins++) {
        cbm_usleep(1000);
    }
    bool both_ready = atomic_load_explicit(&ready, memory_order_acquire) == 2;
    atomic_store_explicit(&start, 1, memory_order_release);
    if (started0) {
        (void)cbm_thread_join(&threads[0]);
    }
    if (started1) {
        (void)cbm_thread_join(&threads[1]);
    }

    ASSERT_TRUE(started0);
    ASSERT_TRUE(started1);
    ASSERT_TRUE(both_ready);
    ASSERT_TRUE(ctx[0].succeeded);
    ASSERT_TRUE(ctx[1].succeeded);
    PASS();
}

TEST(cypher_edge_prop_in_where) {
    cbm_store_t *s = setup_cypher_http_store();
    cbm_cypher_result_t r = {0};

    /* confidence > 0.8 → should match */
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.confidence > 0.8 "
                                "RETURN a.name, b.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);

    /* confidence > 0.9 → should NOT match */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.confidence > 0.9 "
                            "RETURN a.name",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_type_prop) {
    cbm_store_t *s = setup_cypher_http_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (a)-[r:HTTP_CALLS]->(b) RETURN r.type", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.type"), "HTTP_CALLS");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_contains) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.url_path CONTAINS 'orders' "
                                "RETURN a.name, b.name, r.url_path",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "a.name"), "SendOrder");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleOrder");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.url_path"), "/api/orders");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_numeric_gte) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.confidence >= 0.6 "
                                "RETURN a.name, b.name, r.confidence LIMIT 20",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_bare_edge_return_exposes_properties_json) {
    /* `RETURN r` on an edge variable, with no property accessor, should
     * surface the edge's full properties JSON (or "{}"). Before the fix,
     * binding_get_virtual returned an empty string, which made bare edge
     * returns useless for callers that wanted to inspect timestamps,
     * weights, etc. without naming each property up front. */
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.method = 'POST' RETURN r",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    const char *r_val = cypher_get_col(&r, 0, "r");
    ASSERT_NOT_NULL(r_val);
    /* Expect JSON object content rather than the previous empty string. */
    ASSERT_NOT_NULL(strstr(r_val, "url_path"));
    ASSERT_NOT_NULL(strstr(r_val, "/api/orders"));

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_return_without_filter) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) "
                                "RETURN a.name, b.name, r.url_path, r.confidence LIMIT 20",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.row_count, 2);
    ASSERT(cypher_has_row_with(&r, "r.url_path", "/api/orders"));
    ASSERT(cypher_has_row_with(&r, "r.url_path", "/health"));

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_equals) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.method = 'POST' "
                                "RETURN a.name, b.name",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_starts_with) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.url_path STARTS WITH '/api' "
                                "RETURN a.name, b.name, r.url_path",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.url_path"), "/api/orders");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_combined_node_and_edge_filter) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function)-[r:HTTP_CALLS]->(b:Function) "
                                "WHERE a.name = 'SendOrder' AND r.confidence >= 0.6 "
                                "RETURN b.name, r.url_path",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleOrder");
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "r.url_path"), "/api/orders");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_no_match) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    /* No edge has method = 'DELETE' */
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.method = 'DELETE' "
                                "RETURN a.name",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_numeric_lt) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    /* Only health edge (0.45) should match confidence < 0.5 */
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.confidence < 0.5 "
                                "RETURN b.name, r.confidence",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleHealth");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_filter_regex) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE r.url_path =~ \"/api/.*\" "
                                "RETURN b.name",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(cypher_get_col(&r, 0, "b.name"), "HandleOrder");

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_edge_builtin_type_filter) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};

    /* Untyped rel [r] — filter on r.type in WHERE */
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r]->(b) WHERE r.type = 'HTTP_CALLS' "
                                "RETURN a.name, b.name LIMIT 20",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2); /* Both HTTP_CALLS edges */

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Ported from cypher_test.go: TestApplyLimitRespectsExplicit */
TEST(cypher_apply_limit) {
    /* Create store with many nodes */
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "lim", "/tmp/lim");

    for (int i = 0; i < 50; i++) {
        char name[32], qn[64];
        snprintf(name, sizeof(name), "func%d", i);
        snprintf(qn, sizeof(qn), "lim.func%d", i);
        cbm_node_t n = {.project = "lim",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "test.go"};
        cbm_store_upsert_node(s, &n);
    }

    /* LIMIT 5 → 5 rows */
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name LIMIT 5", "lim", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 5);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* No LIMIT, max_rows=10 → capped at 10 */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name", "lim", 10, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 10);
    ASSERT_TRUE(r.truncated);
    cbm_cypher_result_free(&r);

    /* LIMIT above max_rows → explicit limit wins */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name LIMIT 30", "lim", 10, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 30);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* max_rows is an engine output budget, not Cypher query semantics. Callers
 * need to distinguish a complete short result from one cut off by that budget.
 * An explicit LIMIT remains complete because it is part of the query itself. */
TEST(cypher_result_reports_max_rows_saturation) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "sat", "/tmp/sat");

    for (int i = 0; i < 7; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "func%d", i);
        snprintf(qn, sizeof(qn), "sat.func%d", i);
        cbm_node_t n = {.project = "sat",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "test.c"};
        cbm_store_upsert_node(s, &n);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name", "sat", 3, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    ASSERT_TRUE(r.truncated);
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name", "sat", 10, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 7);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name LIMIT 3", "sat", 10, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    /* RETURN * historically keeps max_rows as its output cap even when a
     * larger Cypher LIMIT is present; preserve that behavior and report it. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN * LIMIT 5", "sat", 3, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    ASSERT_TRUE(r.truncated);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* An unlabeled MATCH scans every candidate before aggregation: the count is
 * exact for any max_rows, and no internal ceiling is reported (a bounded scan
 * here once made count(*) depend on the requested row budget). */
TEST(cypher_result_unlabeled_scan_is_exhaustive_before_aggregation) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "scan_sat", "/tmp/scan_sat");

    for (int i = 0; i < 11; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "node%d", i);
        snprintf(qn, sizeof(qn), "scan_sat.node%d", i);
        cbm_node_t n = {
            .project = "scan_sat", .label = "Function", .name = name, .qualified_name = qn};
        cbm_store_upsert_node(s, &n);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (n) RETURN count(*) AS n", "scan_sat", 1, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "11");
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (n) RETURN count(*) AS n", "scan_sat", 2, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "11");
    ASSERT_FALSE(r.truncated);
    cbm_cypher_result_free(&r);

    cbm_store_close(s);
    PASS();
}

/* Variable-length traversal historically materializes at most 100 visited
 * nodes. Probe one extra candidate so an exact 100 is distinguishable from a
 * graph with additional reachable nodes, while preserving the 100-row output. */
TEST(cypher_result_reports_variable_length_candidate_saturation) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "bfs_sat", "/tmp/bfs_sat");

    cbm_node_t root = {.project = "bfs_sat",
                       .label = "Function",
                       .name = "root",
                       .qualified_name = "bfs_sat.root"};
    int64_t root_id = cbm_store_upsert_node(s, &root);
    for (int i = 0; i < 101; i++) {
        char name[32];
        char qn[64];
        snprintf(name, sizeof(name), "target%03d", i);
        snprintf(qn, sizeof(qn), "bfs_sat.target%03d", i);
        cbm_node_t target = {
            .project = "bfs_sat", .label = "Var", .name = name, .qualified_name = qn};
        int64_t target_id = cbm_store_upsert_node(s, &target);
        cbm_edge_t edge = {
            .project = "bfs_sat", .source_id = root_id, .target_id = target_id, .type = "CALLS"};
        cbm_store_insert_edge(s, &edge);
    }

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function {name: \"root\"})-[:CALLS*1..2]->(b:Var) "
                                "RETURN b.name",
                                "bfs_sat", 1000, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 100);
    ASSERT_TRUE(r.truncated);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 1: SIMPLE OPERATORS
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_lex_neq_operators) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("<> !=", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 2);
    ASSERT_EQ(r.tokens[0].type, TOK_NEQ);
    ASSERT_EQ(r.tokens[1].type, TOK_NEQ);
    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_ends_keyword) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("ENDS WITH", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 2);
    ASSERT_EQ(r.tokens[0].type, TOK_ENDS);
    ASSERT_EQ(r.tokens[1].type, TOK_WITH);
    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_lex_in_is_null) {
    cbm_lex_result_t r = {0};
    int rc = cbm_lex("IN IS NULL", &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.count, 3);
    ASSERT_EQ(r.tokens[0].type, TOK_IN);
    ASSERT_EQ(r.tokens[1].type, TOK_IS);
    ASSERT_EQ(r.tokens[2].type, TOK_NULL_KW);
    cbm_lex_free(&r);
    PASS();
}

TEST(cypher_exec_where_neq) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name <> \"HandleOrder\" RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3); /* ValidateOrder, SubmitOrder, LogError */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_neq_bang) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name != \"HandleOrder\" RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_ends_with) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name ENDS WITH \"Order\" RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* HandleOrder, ValidateOrder, SubmitOrder */
    ASSERT_EQ(r.row_count, 3);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE NOT f.name = \"HandleOrder\" RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression (distilled from PR #1245, Andrew Hundt): the early WHERE pass in
 * execute_single runs on seed rows with only the first alias bound. A
 * comparison on an unbound alias used to evaluate to true, which NOT / XOR
 * then inverted -- so every seed was pruned before CALLS expansion and the
 * query returned zero rows. Unbound leaves must stay UNKNOWN there. */
TEST(cypher_exec_where_not_on_relationship_target) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a:Function)-[:CALLS]->(b:Function) "
                                "WHERE NOT b.name CONTAINS \"Order\" RETURN b.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "LogError");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_mixed_alias_and) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s,
        "MATCH (a:Function)-[:CALLS]->(b:Function) "
        "WHERE a.name = \"HandleOrder\" AND NOT b.name CONTAINS \"Order\" RETURN b.name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "LogError");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_mixed_alias_or) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s,
        "MATCH (a:Function)-[:CALLS]->(b:Function) "
        "WHERE a.name = \"NoSuchFunction\" OR NOT b.name CONTAINS \"Order\" RETURN b.name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "LogError");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_mixed_alias_xor) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc =
        cbm_cypher_execute(s,
                           "MATCH (a:Function)-[:CALLS]->(b:Function) "
                           "WHERE a.name = \"HandleOrder\" XOR b.name = \"LogError\" RETURN b.name",
                           "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_target_node) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[:CALLS]->(b) WHERE NOT b.name = \"SubmitOrder\" "
                                "RETURN a.name, b.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_target_relationship) {
    cbm_store_t *s = setup_cypher_multi_edge_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[r:HTTP_CALLS]->(b) WHERE NOT r.url_path = "
                                "\"/health\" RETURN r.url_path",
                                "testproj", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "/api/orders");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_source_node) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[:CALLS]->(b) WHERE NOT a.name = "
                                "\"HandleOrder\" RETURN a.name, b.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_target_node_count) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[:CALLS]->(b) WHERE NOT b.name = "
                                "\"SubmitOrder\" RETURN count(*)",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "2");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* The early WHERE pass must wait for every alias a condition reads. A function
 * condition is filed under its first argument's alias, so in
 * coalesce(a.no_such_prop, b.name) the target b hid behind the bound a: the
 * seed row read coalesce(NULL, <unbound b>) as a definite mismatch and pruned
 * every row before CALLS expansion, while the same predicate after WITH was
 * right. */
TEST(cypher_exec_where_func_arg_on_unbound_target) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (a)-[:CALLS]->(b) WHERE coalesce(a.no_such_prop, b.name) = "
                                "\"SubmitOrder\" RETURN a.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #2591: a WHERE comparison whose RHS is another property (a.file_path =
 * b.file_path) failed to parse with "expected value at pos N". Fixture: Caller
 * calls Helper in the same file and Remote in another one. */
static cbm_store_t *setup_issue2591_store(void) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t caller = {.project = "test",
                         .label = "Function",
                         .name = "Caller",
                         .qualified_name = "test.Caller",
                         .file_path = "a.go",
                         .start_line = 1,
                         .end_line = 3};
    cbm_node_t helper = {.project = "test",
                         .label = "Function",
                         .name = "Helper",
                         .qualified_name = "test.Helper",
                         .file_path = "a.go",
                         .start_line = 5,
                         .end_line = 7};
    cbm_node_t remote = {.project = "test",
                         .label = "Function",
                         .name = "Remote",
                         .qualified_name = "test.Remote",
                         .file_path = "b.go",
                         .start_line = 1,
                         .end_line = 2};
    int64_t id_caller = cbm_store_upsert_node(s, &caller);
    int64_t id_helper = cbm_store_upsert_node(s, &helper);
    int64_t id_remote = cbm_store_upsert_node(s, &remote);
    cbm_edge_t e1 = {
        .project = "test", .source_id = id_caller, .target_id = id_helper, .type = "CALLS"};
    cbm_edge_t e2 = {
        .project = "test", .source_id = id_caller, .target_id = id_remote, .type = "CALLS"};
    cbm_store_insert_edge(s, &e1);
    cbm_store_insert_edge(s, &e2);
    return s;
}

/* Run `query` on the #2591 fixture and expect exactly one row whose last
 * column is `want`. */
static int issue2591_expect_one(const char *query, const char *want) {
    cbm_store_t *s = setup_issue2591_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    int ok = rc == 0 && r.row_count == 1 && r.col_count > 0 &&
             strcmp(r.rows[0][r.col_count - 1], want) == 0;
    if (!ok) {
        printf("  query: %s\n  rc=%d rows=%d err=%s\n", query, rc, r.row_count,
               r.error ? r.error : "(none)");
    }
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    return ok;
}

TEST(cypher_issue2591_parse_where_property_rhs) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (a)-[:CALLS]->(b) WHERE a.file_path <> b.file_path RETURN a",
                              &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.variable, "a");
    ASSERT_STR_EQ(q->where->root->cond.property, "file_path");
    ASSERT_STR_EQ(q->where->root->cond.op, "<>");
    ASSERT_STR_EQ(q->where->root->cond.rhs_variable, "b");
    ASSERT_STR_EQ(q->where->root->cond.rhs_property, "file_path");
    ASSERT_NULL(q->where->root->cond.value);
    cbm_query_free(q);
    PASS();
}

TEST(cypher_issue2591_where_property_eq_and_neq) {
    ASSERT_TRUE(issue2591_expect_one("MATCH (a)-[:CALLS]->(b) WHERE a.file_path = b.file_path "
                                     "RETURN a.name, b.name",
                                     "Helper"));
    ASSERT_TRUE(issue2591_expect_one("MATCH (a)-[:CALLS]->(b) WHERE a.file_path <> b.file_path "
                                     "RETURN a.name, b.name",
                                     "Remote"));
    /* Operand order does not matter, and the RHS can sit inside an AND chain
     * next to a literal comparison. */
    ASSERT_TRUE(issue2591_expect_one("MATCH (a)-[:CALLS]->(b) WHERE b.file_path = a.file_path "
                                     "AND a.name = \"Caller\" RETURN b.name",
                                     "Helper"));
    PASS();
}

TEST(cypher_issue2591_where_property_after_with) {
    ASSERT_TRUE(issue2591_expect_one("MATCH (a)-[:CALLS]->(b) WITH a, b "
                                     "WHERE a.file_path = b.file_path RETURN b.name",
                                     "Helper"));
    /* Bare projected aliases on both sides. */
    ASSERT_TRUE(issue2591_expect_one("MATCH (a)-[:CALLS]->(b) WITH a.file_path AS af, "
                                     "b.file_path AS bf, b.name AS callee "
                                     "WHERE af <> bf RETURN callee",
                                     "Remote"));
    PASS();
}

/* The early WHERE pass binds only the seed alias a. The RHS b is not bound
 * there, so the leaf must be UNKNOWN; reading it as a match would let the
 * outer NOT prune every seed before CALLS expansion. */
TEST(cypher_issue2591_where_property_rhs_unbound_in_early_pass) {
    ASSERT_TRUE(issue2591_expect_one(
        "MATCH (a)-[:CALLS]->(b) WHERE NOT (a.file_path = b.file_path) RETURN b.name", "Remote"));
    ASSERT_TRUE(issue2591_expect_one(
        "MATCH (a)-[:CALLS]->(b) WHERE NOT a.file_path = b.file_path RETURN b.name", "Remote"));
    PASS();
}

TEST(cypher_issue2591_where_property_numeric) {
    /* Caller starts on line 1, Helper on 5, Remote on 1. */
    ASSERT_TRUE(issue2591_expect_one(
        "MATCH (a)-[:CALLS]->(b) WHERE a.start_line < b.start_line RETURN b.name", "Helper"));
    ASSERT_TRUE(issue2591_expect_one(
        "MATCH (a)-[:CALLS]->(b) WHERE a.start_line >= b.start_line RETURN b.name", "Remote"));
    PASS();
}

/* A missing property is NULL, and a comparison with NULL never matches: two
 * absent properties must not compare equal. */
TEST(cypher_issue2591_where_property_missing_is_null) {
    const char *queries[] = {
        "MATCH (a)-[:CALLS]->(b) WHERE a.no_such_prop = b.no_such_prop RETURN b.name",
        "MATCH (a)-[:CALLS]->(b) WHERE a.no_such_prop <> b.file_path RETURN b.name",
    };
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_store_t *s = setup_issue2591_store();
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, queries[i], "test", 0, &r);
        ASSERT_EQ(rc, 0);
        ASSERT_EQ(r.row_count, 0);
        cbm_cypher_result_free(&r);
        cbm_store_close(s);
    }
    PASS();
}

TEST(cypher_issue2591_where_function_rhs_unsupported) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    const char *query = "MATCH (a)-[:CALLS]->(b) WHERE a.name = toLower(b.name) RETURN a";
    int rc = cbm_cypher_parse(query, &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT_TRUE(strstr(err, "unsupported function 'toLower' on the right side of a WHERE "
                            "comparison") != NULL);
    free(err);
    PASS();
}

TEST(cypher_exec_where_in) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f) WHERE f.label IN [\"Function\", \"Module\"] RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 5); /* 4 Functions + 1 Module */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_in) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f) WHERE NOT f.label IN [\"Module\"] RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4); /* 4 Functions only */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_is_null) {
    /* SubmitOrder has no start_line (defaults to 0, so start_line prop = "0") */
    /* But file_path is set for all. Use a node with missing data. */
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n1 = {.project = "test",
                     .label = "Function",
                     .name = "WithFile",
                     .qualified_name = "test.WithFile",
                     .file_path = "a.go"};
    cbm_node_t n2 = {.project = "test",
                     .label = "Function",
                     .name = "NoFile",
                     .qualified_name = "test.NoFile",
                     .file_path = NULL};
    cbm_store_upsert_node(s, &n1);
    cbm_store_upsert_node(s, &n2);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.file_path IS NULL RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1); /* NoFile has NULL file_path */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_is_not_null) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n1 = {.project = "test",
                     .label = "Function",
                     .name = "WithFile",
                     .qualified_name = "test.WithFile",
                     .file_path = "a.go"};
    cbm_node_t n2 = {.project = "test",
                     .label = "Function",
                     .name = "NoFile",
                     .qualified_name = "test.NoFile",
                     .file_path = NULL};
    cbm_store_upsert_node(s, &n1);
    cbm_store_upsert_node(s, &n2);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) WHERE f.file_path IS NOT NULL RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1); /* WithFile */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_return_star) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN * LIMIT 3", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    /* Should have columns: f.name, f.qualified_name, f.label, f.file_path */
    ASSERT_EQ(r.col_count, 4);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_return_star_dedups_repeated_pattern_var) {
    /* RETURN * collected its column variables from every pattern in turn and
     * never deduped, so a variable named in two patterns got its four columns
     * twice. Here f is named in the MATCH and again in the OPTIONAL MATCH, so
     * eight columns is right and twelve is the fault. */
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) OPTIONAL MATCH (f)-[:CALLS]->(g) RETURN *",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 8);
    ASSERT_STR_EQ(r.columns[0], "f.name");
    ASSERT_STR_EQ(r.columns[4], "g.name");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_return_star_after_with_names_aliases) {
    /* RETURN * built its columns from the query pattern, never from the
     * bindings it was about to project. After a WITH the live scope is the
     * aliases the WITH made, so the old code asked for f and g, found neither,
     * and answered every value empty with no error. */
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g) "
                                "WITH f.name AS caller, g.name AS callee RETURN *",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.col_count, 2);
    ASSERT_STR_EQ(r.columns[0], "caller");
    ASSERT_STR_EQ(r.columns[1], "callee");
    /* Three CALLS edges in the fixture. */
    ASSERT_EQ(r.row_count, 3);
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_TRUE(r.rows[i][0][0] != '\0');
        ASSERT_TRUE(r.rows[i][1][0] != '\0');
    }
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_wide_with_refused_not_truncated) {
    /* Every item a WITH projects becomes one variable of the binding that
     * carries the rest of the query, and a binding holds CYP_MAX_VARS (16) of
     * them. A 20-alias WITH used to parse, drop aliases 17 to 20 inside
     * with_add_vbinding_var, and answer RETURN * with 16 columns and no error —
     * a short result the caller could not tell from a complete one. It has to
     * be refused at parse time instead. */
    char query[1024];
    int off = snprintf(query, sizeof(query), "MATCH (f:Function) WITH ");
    for (int i = 0; i < 20; i++) { /* 20 > CYP_MAX_VARS (16) */
        off +=
            snprintf(query + off, sizeof(query) - (size_t)off, "%sf.name AS c%d", i ? ", " : "", i);
    }
    snprintf(query + off, sizeof(query) - (size_t)off, " RETURN *");

    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    ASSERT_TRUE(rc != 0); /* refused, not silently narrowed to 16 columns */
    cbm_cypher_result_free(&r);

    /* The width just under the bound still works, so the guard rejects only
     * what the binding genuinely cannot carry. */
    char ok_query[1024];
    off = snprintf(ok_query, sizeof(ok_query), "MATCH (f:Function) WITH ");
    for (int i = 0; i < 16; i++) {
        off += snprintf(ok_query + off, sizeof(ok_query) - (size_t)off, "%sf.name AS c%d",
                        i ? ", " : "", i);
    }
    snprintf(ok_query + off, sizeof(ok_query) - (size_t)off, " RETURN *");
    cbm_cypher_result_t r16 = {0};
    ASSERT_EQ(cbm_cypher_execute(s, ok_query, "test", 0, &r16), 0);
    ASSERT_EQ(r16.col_count, 16);
    cbm_cypher_result_free(&r16);
    cbm_store_close(s);
    PASS();
}

/* Build "MATCH (a0:NoSuchLabelXYZ)-[:CALLS]->(a1)-…->(aN-1)" into buf. The label
 * matches nothing, so any query built on it is instant and needs no fixture. */
static void build_node_chain(char *buf, size_t buf_sz, int nodes) {
    int off = snprintf(buf, buf_sz, "MATCH (a0:NoSuchLabelXYZ)");
    for (int i = 1; i < nodes; i++) {
        off += snprintf(buf + off, buf_sz - (size_t)off, "-[:CALLS]->(a%d)", i);
    }
}

TEST(cypher_wide_pattern_refused) {
    /* A binding holds CYP_MAX_VARS (16) node variables, and binding_set drops
     * the 17th without a word. The query then answers a column of empty strings
     * for every name it could not bind, which reads as "the graph holds no such
     * data". Refuse the query instead of answering it wrong. */
    cbm_store_t *s = setup_cypher_store();
    char query[2048];

    build_node_chain(query, sizeof(query), 20); /* 20 > CYP_MAX_VARS */
    strncat(query, " RETURN a0.name", sizeof(query) - strlen(query) - 1);
    cbm_cypher_result_t wide = {0};
    ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &wide) != 0);
    ASSERT_NOT_NULL(wide.error);
    ASSERT_TRUE(strstr(wide.error, "node") != NULL); /* says which limit was passed */
    cbm_cypher_result_free(&wide);

    /* The width right at the bound still runs, so the guard refuses only what a
     * binding genuinely cannot hold. */
    build_node_chain(query, sizeof(query), 16);
    strncat(query, " RETURN a0.name", sizeof(query) - strlen(query) - 1);
    cbm_cypher_result_t ok = {0};
    ASSERT_EQ(cbm_cypher_execute(s, query, "test", 0, &ok), 0);
    cbm_cypher_result_free(&ok);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_wide_edge_pattern_refused) {
    /* Same shape on the edge table, where binding_set_edge stops at
     * CYP_MAX_EDGE_VARS (8). Only NAMED relationships take a slot. */
    cbm_store_t *s = setup_cypher_store();
    char query[2048];
    int off = snprintf(query, sizeof(query), "MATCH (a0:NoSuchLabelXYZ)");
    for (int i = 1; i <= 9; i++) { /* 9 > CYP_MAX_EDGE_VARS */
        off += snprintf(query + off, sizeof(query) - (size_t)off, "-[r%d:CALLS]->(a%d)", i, i);
    }
    snprintf(query + off, sizeof(query) - (size_t)off, " RETURN a0.name");
    cbm_cypher_result_t wide = {0};
    ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &wide) != 0);
    ASSERT_NOT_NULL(wide.error);
    ASSERT_TRUE(strstr(wide.error, "edge") != NULL);
    cbm_cypher_result_free(&wide);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_unnamed_node_takes_a_slot) {
    /* The head of the first pattern is bound whether the query names it or not:
     * execute_single falls back to the synthetic name "_n0". So an unnamed head
     * plus CYP_MAX_VARS (16) named nodes needs 17 slots and only 16 exist. Before
     * the fix, the capacity check counted names alone, let this query through,
     * and binding_set dropped the 16th name without a word — a0..a14 answered and
     * a15 came back empty. Refuse it instead. */
    cbm_store_t *s = setup_cypher_store();
    char query[2048];
    int off = snprintf(query, sizeof(query), "MATCH (:NoSuchLabelXYZ)");
    for (int i = 0; i < 16; i++) { /* 16 named + the unnamed head = 17 */
        off += snprintf(query + off, sizeof(query) - (size_t)off, "-[:CALLS]->(a%d)", i);
    }
    snprintf(query + off, sizeof(query) - (size_t)off, " RETURN a0.name");
    cbm_cypher_result_t wide = {0};
    ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &wide) != 0);
    ASSERT_NOT_NULL(wide.error);
    ASSERT_TRUE(strstr(wide.error, "node") != NULL);
    cbm_cypher_result_free(&wide);

    /* The same for an unnamed node in the middle, and for one that starts a later
     * pattern: 16 named nodes and one more. */
    static const char *const unnamed[] = {"MATCH (a0:NoSuchLabelXYZ)-[:CALLS]->()",
                                          "MATCH (a0:NoSuchLabelXYZ) MATCH ()"};
    for (size_t u = 0; u < sizeof(unnamed) / sizeof(unnamed[0]); u++) {
        off = snprintf(query, sizeof(query), "%s", unnamed[u]);
        for (int i = 1; i < 16; i++) {
            off += snprintf(query + off, sizeof(query) - (size_t)off, "-[:CALLS]->(a%d)", i);
        }
        snprintf(query + off, sizeof(query) - (size_t)off, " RETURN a0.name");
        memset(&wide, 0, sizeof(wide));
        ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &wide) != 0);
        ASSERT_NOT_NULL(wide.error);
        cbm_cypher_result_free(&wide);
    }

    /* One name fewer fits exactly, so the guard still refuses only what a
     * binding genuinely cannot hold. */
    off = snprintf(query, sizeof(query), "MATCH (:NoSuchLabelXYZ)");
    for (int i = 0; i < 15; i++) {
        off += snprintf(query + off, sizeof(query) - (size_t)off, "-[:CALLS]->(a%d)", i);
    }
    snprintf(query + off, sizeof(query) - (size_t)off, " RETURN a0.name");
    cbm_cypher_result_t ok = {0};
    ASSERT_EQ(cbm_cypher_execute(s, query, "test", 0, &ok), 0);
    cbm_cypher_result_free(&ok);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_scope_check_survives_wide_pattern) {
    /* Regression test for #1995. check_projection_scope models declared names in
     * a fixed array and used to skip the check entirely when a query declared
     * more than it held. So the same out-of-scope name was refused on a narrow
     * query and quietly accepted on a wide one. Both must now be refused. */
    cbm_store_t *s = setup_cypher_store();
    char query[4096];

    build_node_chain(query, sizeof(query), 10);
    strncat(query, " RETURN zzz.name", sizeof(query) - strlen(query) - 1);
    cbm_cypher_result_t narrow = {0};
    ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &narrow) != 0);
    ASSERT_NOT_NULL(narrow.error);
    ASSERT_TRUE(strstr(narrow.error, "zzz") != NULL);
    cbm_cypher_result_free(&narrow);

    /* 35 declared names — this one used to answer a zzz.name column of nothing. */
    build_node_chain(query, sizeof(query), 35);
    strncat(query, " RETURN zzz.name", sizeof(query) - strlen(query) - 1);
    cbm_cypher_result_t wide = {0};
    ASSERT_TRUE(cbm_cypher_execute(s, query, "test", 0, &wide) != 0);
    ASSERT_NOT_NULL(wide.error);
    cbm_cypher_result_free(&wide);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_neq) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f:Function) WHERE f.name <> \"X\"", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, "<>");
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_in) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f) WHERE f.label IN [\"Function\", \"Module\"]", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_CONDITION);
    ASSERT_STR_EQ(q->where->root->cond.op, "IN");
    ASSERT_EQ(q->where->root->cond.in_value_count, 2);
    ASSERT_STR_EQ(q->where->root->cond.in_values[0], "Function");
    ASSERT_STR_EQ(q->where->root->cond.in_values[1], "Module");
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_is_null) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f) WHERE f.file_path IS NULL", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_STR_EQ(q->where->root->cond.op, "IS NULL");
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 2: EXPRESSION TREE
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_where_or) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s,
        "MATCH (f:Function) WHERE f.name = \"HandleOrder\" OR f.name = \"LogError\" RETURN f.name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_complex_bool) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* (name CONTAINS "Order" OR name = "LogError") AND label = "Function" */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f) WHERE (f.name CONTAINS \"Order\" OR f.name = "
                                "\"LogError\") AND f.label = \"Function\" "
                                "RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4); /* HandleOrder, ValidateOrder, SubmitOrder, LogError */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_xor) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* name CONTAINS "Handle" XOR name CONTAINS "Order" → XOR = true when exactly one is true
     * HandleOrder: both true → false
     * ValidateOrder: false, true → true
     * SubmitOrder: false, true → true
     * LogError: false, false → false */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name CONTAINS \"Handle\" XOR f.name "
                                "CONTAINS \"Order\" RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2); /* ValidateOrder, SubmitOrder */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_where_not_prefix) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE NOT (f.name CONTAINS \"Order\") RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1); /* LogError */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_expr_tree_and_or) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f) WHERE f.a = \"1\" AND f.b = \"2\" OR f.c = \"3\"", &q, &err);
    ASSERT_EQ(rc, 0);
    /* Precedence: AND binds tighter than OR → root is OR */
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_OR);
    ASSERT_EQ(q->where->root->left->type, EXPR_AND);
    ASSERT_EQ(q->where->root->right->type, EXPR_CONDITION);
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_expr_tree_nested) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f) WHERE (f.a = \"1\" OR f.b = \"2\") AND f.c = \"3\"", &q, &err);
    ASSERT_EQ(rc, 0);
    /* Parens override precedence: root is AND, left is OR */
    ASSERT_NOT_NULL(q->where->root);
    ASSERT_EQ(q->where->root->type, EXPR_AND);
    ASSERT_EQ(q->where->root->left->type, EXPR_OR);
    ASSERT_EQ(q->where->root->right->type, EXPR_CONDITION);
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 3: UNSUPPORTED KEYWORD ERRORS
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_error_create) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("CREATE (n:Node {name: \"X\"})", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT(strstr(err, "CREATE") != NULL);
    free(err);
    PASS();
}

TEST(cypher_error_delete) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("DELETE n", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT(strstr(err, "DELETE") != NULL);
    free(err);
    PASS();
}

TEST(cypher_error_set) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("SET n.name = \"X\"", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT(strstr(err, "SET") != NULL);
    free(err);
    PASS();
}

TEST(cypher_error_merge) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MERGE (n:Node)", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT(strstr(err, "MERGE") != NULL);
    free(err);
    PASS();
}

TEST(cypher_error_call) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("CALL db.labels()", &q, &err);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(err);
    ASSERT(strstr(err, "CALL") != NULL);
    free(err);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 4: SKIP + GENERALIZED AGGREGATION
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_skip) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name ORDER BY f.name ASC SKIP 2",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* 4 functions ordered: HandleOrder, LogError, SubmitOrder, ValidateOrder → skip 2 = 2 */
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "SubmitOrder");
    ASSERT_STR_EQ(r.rows[1][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_skip_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) RETURN f.name ORDER BY f.name ASC SKIP 1 LIMIT 2", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "LogError");
    ASSERT_STR_EQ(r.rows[1][0], "SubmitOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression for #1334: a LIMIT must survive a multi-key ORDER BY. The parser
 * used to stop at the first sort key, leaving ", key2 ... LIMIT n" unconsumed —
 * the whole result set came back (6326 rows instead of 5 on the reporter's
 * graph: a token-flood into agent context). */
TEST(cypher_exec_multikey_order_by_keeps_limit_issue1334) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* start_lines: HandleOrder=10, ValidateOrder=5, SubmitOrder=0, LogError=0 */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) RETURN f.name, f.start_line "
                                "ORDER BY f.start_line DESC, f.name ASC LIMIT 2",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[1][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1334: the secondary key must actually break ties, per-key direction. */
TEST(cypher_exec_multikey_order_by_tiebreak_issue1334) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* start_line ASC puts the two 0-line functions first; name DESC breaks the
     * tie: SubmitOrder before LogError. */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) RETURN f.name, f.start_line "
                                "ORDER BY f.start_line ASC, f.name DESC LIMIT 2",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "SubmitOrder");
    ASSERT_STR_EQ(r.rows[1][0], "LogError");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1334: the WITH-clause pipeline has the same multi-key ORDER BY contract. */
TEST(cypher_exec_with_multikey_order_by_keeps_limit_issue1334) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WITH f.name AS n, f.start_line AS sl "
                                "ORDER BY sl DESC, n ASC LIMIT 2 RETURN n",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[1][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_sum) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* start_lines: HandleOrder=10, ValidateOrder=5, SubmitOrder=0, LogError=0 → sum=15 */
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN SUM(f.start_line) AS total", "test",
                                0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "15");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_avg) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* start_lines: 10, 5, 0, 0 → avg = 3.75 */
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN AVG(f.start_line) AS avg_line",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "3.75");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_min) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* Among functions with nonzero: HandleOrder=10, ValidateOrder=5 → but MIN is 0 from others */
    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) RETURN MIN(f.start_line) AS mn", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "0");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_max) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc =
        cbm_cypher_execute(s, "MATCH (f:Function) RETURN MAX(f.start_line) AS mx", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "10");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_collect) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WHERE f.name = \"HandleOrder\" "
                                "RETURN f.name, COLLECT(g.name) AS callees",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    /* Should be a JSON array like ["ValidateOrder","LogError"] */
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT(strstr(r.rows[0][1], "ValidateOrder") != NULL);
    ASSERT(strstr(r.rows[0][1], "LogError") != NULL);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_count_star) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN COUNT(*) AS n", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "4");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1111: type(r) grouped with count(*) must return the actual relationship type,
 * not the row count. ret_agg_build_key/ret_agg_emit_row classified aggregate vs.
 * scalar columns with a bare `item->func` truthy check, so type(r) (a non-aggregate
 * function, func != NULL) was misrouted into the aggregate-value branch and
 * formatted via format_agg_value's default case, silently substituting the row
 * count for the relationship type. */
TEST(cypher_issue1111_return_type_count_group) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (a)-[r]->(b) RETURN type(r) AS t, count(*) AS n ORDER BY n DESC", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "CALLS");
    ASSERT_STR_EQ(r.rows[0][1], "3");
    ASSERT_STR_EQ(r.rows[1][0], "DEFINES");
    ASSERT_STR_EQ(r.rows[1][1], "1");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_skip) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f) RETURN f.name SKIP 5 LIMIT 10", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->ret);
    ASSERT_EQ(q->ret->skip, 5);
    ASSERT_EQ(q->ret->limit, 10);
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_sum_avg) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f) RETURN SUM(f.x) AS s, AVG(f.y) AS a", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->count, 2);
    ASSERT_STR_EQ(q->ret->items[0].func, "SUM");
    ASSERT_STR_EQ(q->ret->items[0].alias, "s");
    ASSERT_STR_EQ(q->ret->items[1].func, "AVG");
    ASSERT_STR_EQ(q->ret->items[1].alias, "a");
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_collect) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f)-[:CALLS]->(g) RETURN f.name, COLLECT(g.name) AS names", &q,
                              &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->ret->count, 2);
    ASSERT_STR_EQ(q->ret->items[1].func, "COLLECT");
    ASSERT_STR_EQ(q->ret->items[1].alias, "names");
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 5: STRING FUNCTIONS + CASE
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_tolower) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN toLower(f.name) AS lower_name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "handleorder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_toupper) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN toUpper(f.name) AS upper_name",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HANDLEORDER");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_tostring) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN toString(f.start_line) AS sl",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "10");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_case) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s,
        "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
        "RETURN CASE WHEN f.start_line > \"5\" THEN \"high\" ELSE \"low\" END AS pos",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "high");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_tolower) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f) RETURN toLower(f.name) AS n", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_STR_EQ(q->ret->items[0].func, "toLower");
    ASSERT_STR_EQ(q->ret->items[0].alias, "n");
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_case) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(
        "MATCH (f) RETURN CASE WHEN f.x = \"1\" THEN \"a\" ELSE \"b\" END AS val", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->ret->items[0].kase);
    ASSERT_EQ(q->ret->items[0].kase->branch_count, 1);
    ASSERT_STR_EQ(q->ret->items[0].kase->branches[0].then_val, "a");
    ASSERT_STR_EQ(q->ret->items[0].kase->else_val, "b");
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 6: WITH CLAUSE
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_with_rename) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "WITH f.name AS fname RETURN fname",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #2208: a node carried IN SCOPE through WITH must project every property
 * exactly as the same node does without the WITH. The carried var used to be a
 * name-only stub whose qualified_name slot held the variable name and whose
 * start_line was 0, so f.qualified_name returned "f" and f.start_line "0". */
static int64_t issue2208_id_of(cbm_store_t *s, const char *qn) {
    cbm_node_t n = {0};
    int64_t id = 0;
    if (cbm_store_find_node_by_qn(s, "test", qn, &n) == CBM_STORE_OK) {
        id = n.id;
        cbm_node_free_fields(&n);
    }
    return id;
}

static cbm_store_t *setup_issue2208_store(void) {
    cbm_store_t *s = setup_cypher_store();
    cbm_node_t twins[] = {
        {.project = "test",
         .label = "Function",
         .name = "ProjectionTwin",
         .qualified_name = "test.ProjectionA",
         .file_path = "projection_a.go",
         .start_line = 30,
         .end_line = 40,
         .properties_json = "{\"marker\":\"alpha\"}"},
        {.project = "test",
         .label = "Function",
         .name = "ProjectionTwin",
         .qualified_name = "test.ProjectionB",
         .file_path = "projection_b.go",
         .start_line = 10,
         .end_line = 20,
         .properties_json = "{\"marker\":\"beta\"}"},
        {.project = "test",
         .label = "Function",
         .name = "ProjectionTwin",
         .qualified_name = "test.ProjectionC",
         .file_path = "projection_c.go",
         .start_line = 20,
         .end_line = 30,
         .properties_json = "{\"marker\":\"gamma\"}"},
    };
    int64_t ids[3];
    for (int i = 0; i < 3; i++) {
        ids[i] = cbm_store_upsert_node(s, &twins[i]);
    }
    /* Callers: A has 2 (HandleOrder, ValidateOrder), B has 1 (HandleOrder), C none. */
    int64_t handle = issue2208_id_of(s, "test.HandleOrder");
    int64_t validate = issue2208_id_of(s, "test.ValidateOrder");
    cbm_edge_t e1 = {.project = "test", .source_id = handle, .target_id = ids[0], .type = "CALLS"};
    cbm_edge_t e2 = {
        .project = "test", .source_id = validate, .target_id = ids[0], .type = "CALLS"};
    cbm_edge_t e3 = {.project = "test", .source_id = handle, .target_id = ids[1], .type = "CALLS"};
    cbm_store_insert_edge(s, &e1);
    cbm_store_insert_edge(s, &e2);
    cbm_store_insert_edge(s, &e3);
    return s;
}

/* The reporter's exact shape: aggregate WITH carrying the node beside count(). */
TEST(cypher_issue2208_with_agg_carried_node_props) {
    cbm_store_t *s = setup_issue2208_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function {qualified_name: 'test.ProjectionA'}) "
                                "OPTIONAL MATCH (caller)-[r:CALLS]->(f) "
                                "WITH f, count(r) AS refs "
                                "RETURN f.qualified_name, f.file_path, f.start_line, "
                                "f.end_line, f.label, f.marker, f.name, refs",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionA");
    ASSERT_STR_EQ(r.rows[0][1], "projection_a.go");
    ASSERT_STR_EQ(r.rows[0][2], "30");
    ASSERT_STR_EQ(r.rows[0][3], "40");
    ASSERT_STR_EQ(r.rows[0][4], "Function");
    ASSERT_STR_EQ(r.rows[0][5], "alpha");
    ASSERT_STR_EQ(r.rows[0][6], "ProjectionTwin");
    ASSERT_STR_EQ(r.rows[0][7], "2");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Aggregate WITH groups by node IDENTITY, not display name: three same-named
 * functions stay three rows, each with its own properties and caller count
 * (they used to collapse into one row with one node's props and summed refs). */
TEST(cypher_issue2208_with_agg_groups_by_node_identity) {
    cbm_store_t *s = setup_issue2208_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function {name: 'ProjectionTwin'}) "
                                "OPTIONAL MATCH (caller)-[r:CALLS]->(f) "
                                "WITH f, count(r) AS refs "
                                "RETURN f.qualified_name, f.start_line, refs "
                                "ORDER BY f.qualified_name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 3);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionA");
    ASSERT_STR_EQ(r.rows[0][1], "30");
    ASSERT_STR_EQ(r.rows[0][2], "2");
    ASSERT_STR_EQ(r.rows[1][0], "test.ProjectionB");
    ASSERT_STR_EQ(r.rows[1][1], "10");
    ASSERT_STR_EQ(r.rows[1][2], "1");
    ASSERT_STR_EQ(r.rows[2][0], "test.ProjectionC");
    ASSERT_STR_EQ(r.rows[2][1], "20");
    /* rows[2][2] (count(r) for the caller-less C) is not asserted here: count()
     * of an unbound OPTIONAL var is a separate, pre-existing defect. */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Simple (non-aggregate) WITH: a bare node stays a node (renamed or not);
 * scalar items stay scalars; OPTIONAL null stays null; post-WITH WHERE and
 * WITH ... ORDER BY see the real node properties. */
TEST(cypher_issue2208_with_simple_carried_node_props) {
    cbm_store_t *s = setup_issue2208_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.qualified_name = 'test.ProjectionA' "
                                "WITH f "
                                "RETURN f.name, f.qualified_name, f.file_path, f.label, "
                                "f.start_line, f.marker",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "ProjectionTwin");
    ASSERT_STR_EQ(r.rows[0][1], "test.ProjectionA");
    ASSERT_STR_EQ(r.rows[0][2], "projection_a.go");
    ASSERT_STR_EQ(r.rows[0][3], "Function");
    ASSERT_STR_EQ(r.rows[0][4], "30");
    ASSERT_STR_EQ(r.rows[0][5], "alpha");
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.qualified_name = 'test.ProjectionA' "
                            "WITH f AS g, f.name AS n, labels(f) AS ls "
                            "RETURN g.qualified_name, g.file_path, n, ls, n.file_path, "
                            "ls.file_path",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionA");
    ASSERT_STR_EQ(r.rows[0][1], "projection_a.go");
    ASSERT_STR_EQ(r.rows[0][2], "ProjectionTwin");
    ASSERT_STR_EQ(r.rows[0][3], "[\"Function\"]");
    ASSERT_STR_EQ(r.rows[0][4], "");
    ASSERT_STR_EQ(r.rows[0][5], "");
    cbm_cypher_result_free(&r);

    /* OPTIONAL null carried through WITH stays null (no fabricated node). */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = 'LogError' "
                            "OPTIONAL MATCH (f)-[:CALLS]->(g:Function) "
                            "WITH g AS projected "
                            "RETURN projected, projected.file_path, projected.qualified_name",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "");
    ASSERT_STR_EQ(r.rows[0][1], "");
    ASSERT_STR_EQ(r.rows[0][2], "");
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WITH f AS g "
                            "WHERE g.file_path = 'projection_b.go' "
                            "RETURN g.qualified_name",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionB");
    cbm_cypher_result_free(&r);

    /* A(30), B(10), C(20): ascending then SKIP 1 LIMIT 1 selects C. */
    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = 'ProjectionTwin' "
                            "WITH f AS g ORDER BY g.start_line ASC SKIP 1 LIMIT 1 "
                            "RETURN g.qualified_name, g.start_line",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionC");
    ASSERT_STR_EQ(r.rows[0][1], "20");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* WITH DISTINCT keeps projected nodes distinct by identity, not display name:
 * two CALLS to ProjectionA and one to ProjectionB all project as a node named
 * ProjectionTwin, and must deduplicate to the two real definitions. */
TEST(cypher_with_distinct_nodes_keep_identity) {
    cbm_store_t *s = setup_issue2208_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (caller)-[:CALLS]->(f:Function {name: 'ProjectionTwin'}) "
                                "WITH DISTINCT f AS target "
                                "RETURN target.qualified_name ORDER BY target.qualified_name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "test.ProjectionA");
    ASSERT_STR_EQ(r.rows[1][0], "test.ProjectionB");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* A target that an OPTIONAL MATCH did not find is one value of its own, however many rows
 * have it: ProjectionC has no caller, and none of the three calls anything. */
TEST(cypher_with_distinct_counts_a_missing_target_once) {
    cbm_store_t *s = setup_issue2208_store();
    cbm_cypher_result_t r = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (t:Function {name: 'ProjectionTwin'}) "
                                 "OPTIONAL MATCH (c)-[:CALLS]->(t) "
                                 "WITH DISTINCT c RETURN c.name ORDER BY c.name",
                                 "test", 0, &r),
              0);
    ASSERT_EQ(r.row_count, 3);
    ASSERT_STR_EQ(r.rows[0][0], "");
    ASSERT_STR_EQ(r.rows[1][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[2][0], "ValidateOrder");
    cbm_cypher_result_free(&r);
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (t:Function {name: 'ProjectionTwin'}) "
                                 "OPTIONAL MATCH (t)-[:CALLS]->(g) "
                                 "WITH DISTINCT g RETURN g.name",
                                 "test", 0, &r),
              0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_distinct_scalar_boundaries) {
    cbm_store_t *s = setup_cypher_store();
    cbm_node_t n = {.project = "test", .label = "Tuple", .name = "a", .qualified_name = "x|Sy"};
    ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);
    n.name = "a|Sx";
    n.qualified_name = "y";
    ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);

    cbm_cypher_result_t r = {0};
    ASSERT_EQ(cbm_cypher_execute(s, "MATCH (n:Tuple) WITH DISTINCT n.name AS a, "
                                    "n.qualified_name AS b RETURN a, b ORDER BY a",
                                 "test", 0, &r), 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "a");
    ASSERT_STR_EQ(r.rows[0][1], "x|Sy");
    ASSERT_STR_EQ(r.rows[1][0], "a|Sx");
    ASSERT_STR_EQ(r.rows[1][1], "y");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_distinct_long_scalars) {
    cbm_store_t *s = setup_cypher_store();
    char name[1024];
    memset(name, 'a', sizeof(name) - 1);
    name[sizeof(name) - 1] = '\0';
    cbm_node_t n = {.project = "test", .label = "LongScalar", .name = name, .qualified_name = "x"};
    ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);
    name[sizeof(name) - 2] = 'b';
    n.qualified_name = "y";
    ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);
    n.qualified_name = "z";
    ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);

    cbm_cypher_result_t r = {0};
    ASSERT_EQ(cbm_cypher_execute(s, "MATCH (n:LongScalar) WITH DISTINCT n.name AS v "
                                    "RETURN v ORDER BY v", "test", 0, &r), 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[1][0], name);
    name[sizeof(name) - 2] = 'a';
    ASSERT_STR_EQ(r.rows[0][0], name);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_with_count) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WITH f.name AS caller, COUNT(g) AS cnt "
                                "RETURN caller, cnt ORDER BY cnt DESC",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_GTE(r.row_count, 1);
    /* HandleOrder calls 2 (ValidateOrder, LogError), ValidateOrder calls 1 (SubmitOrder) */
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[0][1], "2");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Regression: a bare node group-var carried through WITH aggregation must project
 * its real properties (not blank). Pre-fix, the carried var held only the node
 * name, so RETURN g.file_path returned "". */
TEST(cypher_exec_with_node_groupvar_prop) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WHERE g.name = \"ValidateOrder\" "
                                "WITH g, COUNT(*) AS c "
                                "RETURN g.file_path, g.name, c",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "validate.go"); /* was "" before the fix */
    ASSERT_STR_EQ(r.rows[0][1], "ValidateOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1111, WITH variant: the same misrouting in with_agg_build_key/with_agg_accumulate/
 * execute_with_aggregate's per-column func check. */
TEST(cypher_issue1111_with_type_count_group) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (a)-[r]->(b) WITH type(r) AS t, count(*) AS n RETURN t, n ORDER BY n DESC",
        "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "CALLS");
    ASSERT_STR_EQ(r.rows[0][1], "3");
    ASSERT_STR_EQ(r.rows[1][0], "DEFINES");
    ASSERT_STR_EQ(r.rows[1][1], "1");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #1111 follow-up (review from DeusData on #1221): with_agg_find_or_create's
 * bare-node-carry check only tested `!property && variable`, so an entity-
 * introspection alias like `labels(f) AS l` (variable set, property NULL, func
 * set) was ALSO tagged with the source node's id. A later `l.file_path` then
 * hit node_prop's stub re-fetch heuristic (id set, file_path/label both NULL on
 * the virtual stub) and silently returned HandleOrder's real file_path instead
 * of "" for the non-node alias `l`. */
TEST(cypher_issue1111_with_scalar_func_alias_no_node_leak) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "WITH labels(f) AS l, COUNT(*) AS c "
                                "RETURN l, l.file_path, c",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "[\"Function\"]");
    ASSERT_STR_EQ(r.rows[0][1], ""); /* was "handler.go" before the fix */
    ASSERT_STR_EQ(r.rows[0][2], "1");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_with_where) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WITH f.name AS caller, COUNT(g) AS cnt "
                                "WHERE cnt > \"1\" "
                                "RETURN caller, cnt",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* Only HandleOrder has cnt > 1 (cnt=2) */
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_with_orderby_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function)-[:CALLS]->(g:Function) "
                                "WITH f.name AS caller, COUNT(g) AS cnt "
                                "ORDER BY cnt DESC LIMIT 1 "
                                "RETURN caller, cnt",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_with) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(
        "MATCH (f)-[:CALLS]->(g) WITH f.name AS caller, COUNT(g) AS cnt RETURN caller, cnt", &q,
        &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->with_clause);
    ASSERT_EQ(q->with_clause->count, 2);
    ASSERT_STR_EQ(q->with_clause->items[0].alias, "caller");
    ASSERT_STR_EQ(q->with_clause->items[1].func, "COUNT");
    ASSERT_NOT_NULL(q->ret);
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_with_where) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse("MATCH (f)-[:CALLS]->(g) WITH f.name AS caller, COUNT(g) AS cnt "
                              "WHERE cnt > \"1\" RETURN caller",
                              &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(q->with_clause);
    ASSERT_NOT_NULL(q->post_with_where);
    ASSERT_NOT_NULL(q->post_with_where->root);
    ASSERT_NOT_NULL(q->ret);
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 7: OPTIONAL MATCH + MULTIPLE MATCH
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_optional_match_no_result) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* LogError has no CALLS outbound edges → OPTIONAL MATCH keeps binding with empty target */
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"LogError\" "
                                "OPTIONAL MATCH (f)-[:CALLS]->(g:Function) "
                                "RETURN f.name, g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "LogError");
    /* g.name should be empty since OPTIONAL MATCH found nothing */
    ASSERT_STR_EQ(r.rows[0][1], "");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_optional_match_has_result) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" "
                                "OPTIONAL MATCH (f)-[:CALLS]->(g:Function) "
                                "RETURN f.name, g.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2); /* ValidateOrder, LogError */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_multi_match) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* Two MATCH clauses: first finds a module, second finds functions */
    int rc =
        cbm_cypher_execute(s,
                           "MATCH (m:Module) MATCH (f:Function) WHERE f.name CONTAINS \"Order\" "
                           "RETURN m.name, f.name",
                           "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* 1 module × 3 *Order functions = 3 */
    ASSERT_EQ(r.row_count, 3);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_optional_match) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(
        "MATCH (f:Function) OPTIONAL MATCH (f)-[:CALLS]->(g) RETURN f.name, g.name", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->pattern_count, 2);
    ASSERT(!q->pattern_optional[0]);
    ASSERT(q->pattern_optional[1]);
    cbm_query_free(q);
    PASS();
}

TEST(cypher_parse_multi_match) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (a:Module) MATCH (b:Function) RETURN a.name, b.name", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(q->pattern_count, 2);
    ASSERT(!q->pattern_optional[0]);
    ASSERT(!q->pattern_optional[1]);
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 8: UNION / UNION ALL
 * ══════════════════════════════════════════════════════════════════ */

TEST(cypher_exec_union) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN f.name "
                                "UNION "
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* UNION deduplicates → 1 row */
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_union_all) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN f.name "
                                "UNION ALL "
                                "MATCH (f:Function) WHERE f.name = \"HandleOrder\" RETURN f.name",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    /* UNION ALL keeps duplicates → 2 rows */
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_parse_union) {
    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc =
        cbm_cypher_parse("MATCH (f) RETURN f.name UNION ALL MATCH (g) RETURN g.name", &q, &err);
    ASSERT_EQ(rc, 0);
    ASSERT(q->union_all);
    ASSERT_NOT_NULL(q->union_next);
    cbm_query_free(q);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  PHASE 9: UNWIND
 * ══════════════════════════════════════════════════════════════════ */

/* #1192: even a later UNION branch must fail the whole query before any rows escape. */
TEST(cypher_exec_rejects_unwind) {
    const char *queries[] = {
        "UNWIND ['a', 'b'] AS x MATCH (f) RETURN f.name",
        "/* comment */ uNwInD items AS item MATCH (f) RETURN item",
        "MATCH (f) UNWIND [1] AS x RETURN x",
        "MATCH (f) WITH collect(f.name) AS names UNWIND names AS name RETURN name",
        "MATCH (f) RETURN f.name UNION UNWIND [1] AS x MATCH (f) RETURN f.name",
        "MATCH (f) RETURN f.name UNION ALL unwind [] AS x MATCH (f) RETURN f.name",
    };
    cbm_store_t *s = setup_cypher_store();
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, queries[i], "test", 0, &r);
        ASSERT_LT(rc, 0);
        ASSERT_STR_EQ(r.error, "unsupported Cypher feature: UNWIND clause");
        ASSERT_EQ(r.row_count, 0);
        ASSERT_NULL(r.rows);
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

/* A single long literal or many short ones used to overflow the 2KB list buffer. */
TEST(cypher_parse_unwind_oversized_literal_no_overflow) {
    char query[4096];
    char big[3000];
    memset(big, 'a', sizeof(big) - 1);
    big[sizeof(big) - 1] = '\0';
    snprintf(query, sizeof(query), "UNWIND [\"%s\"] AS x MATCH (f) RETURN f.name", big);

    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(query, &q, &err);
    ASSERT_LT(rc, 0);
    ASSERT_NULL(q);
    ASSERT_STR_EQ(err, "unsupported Cypher feature: UNWIND clause");
    free(err);
    PASS();
}

TEST(cypher_parse_unwind_many_elements_no_overflow) {
    char query[8192];
    int off = snprintf(query, sizeof(query), "UNWIND [");
    for (int i = 0; i < 200; i++) {
        off += snprintf(query + off, sizeof(query) - (size_t)off, "%s\"element_value_%d\"",
                        i ? "," : "", i);
    }
    snprintf(query + off, sizeof(query) - (size_t)off, "] AS x MATCH (f) RETURN f.name");

    cbm_query_t *q = NULL;
    char *err = NULL;
    int rc = cbm_cypher_parse(query, &q, &err);
    ASSERT_LT(rc, 0);
    ASSERT_NULL(q);
    ASSERT_STR_EQ(err, "unsupported Cypher feature: UNWIND clause");
    free(err);
    PASS();
}

/* ── Issue #389 group: Cypher feature reproductions ─────────────────
 * Each asserts the CORRECT behavior; a failure reproduces the bug. */

/* #240: labels() function */
TEST(cypher_issue240_labels_function) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (n:Module) RETURN labels(n) AS lbl", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #237: DISTINCT applied before ORDER BY + LIMIT */
TEST(cypher_issue237_distinct_order_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (f:Function) RETURN DISTINCT f.label AS l ORDER BY l LIMIT 10", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #873: duplicate projected rows must be deduped before ORDER BY + LIMIT */
TEST(cypher_issue873_distinct_order_limit_dedupes_before_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (n) RETURN DISTINCT n.label AS label ORDER BY label LIMIT 2", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 2);
    ASSERT_STR_EQ(r.rows[0][0], "Function");
    ASSERT_STR_EQ(r.rows[1][0], "Module");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #873: early LIMIT must not truncate rows before DISTINCT for simple RETURN */
TEST(cypher_issue873_distinct_limit_dedupes_before_limit) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc =
        cbm_cypher_execute(s, "MATCH (n) RETURN DISTINCT n.label AS label LIMIT 2", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #873: SKIP is applied after DISTINCT and ORDER BY, not before dedupe */
TEST(cypher_issue873_distinct_order_skip_limit_dedupes_before_skip) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(
        s, "MATCH (n) RETURN DISTINCT n.label AS label ORDER BY label SKIP 1 LIMIT 1", "test", 0,
        &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "Module");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #252: toInteger() */
TEST(cypher_issue252_tointeger) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN toInteger(f.start_line) AS ln",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #305: count(*) + AS alias */
TEST(cypher_issue305_count_star_alias) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (n) RETURN count(*) AS total", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Runs one query and asserts it answers exactly one row with `want` in the
 * first column. */
static int expect_one_row(cbm_store_t *s, const char *project, const char *query,
                          const char *want) {
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, project, 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], want);
    cbm_cypher_result_free(&r);
    return 0;
}

/* #2742: an ungrouped aggregation is one row even when MATCH/WHERE produced no
 * input rows. count(*) over nothing is 0, not an empty result: a caller asking
 * "how many?" must not have to read "no rows" as "zero". */
TEST(cypher_count_star_empty_input_returns_zero) {
    /* Empty graph: the project exists but holds no nodes. */
    cbm_store_t *empty = cbm_store_open_memory();
    cbm_store_upsert_project(empty, "empty", "/tmp/empty");
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(empty, "MATCH (n) RETURN count(*) AS total", "empty", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.col_count, 1);
    ASSERT_STR_EQ(r.columns[0], "total");
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "0");
    cbm_cypher_result_free(&r);
    cbm_store_close(empty);

    /* Nonempty graph, every row filtered out. */
    cbm_store_t *s = setup_cypher_store();
    ASSERT_EQ(expect_one_row(s, "test",
                             "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                             "RETURN count(*) AS total",
                             "0"),
              0);
    ASSERT_EQ(expect_one_row(s, "test",
                             "MATCH (a)-[:CALLS]->(b) WHERE b.name = \"NoSuchFunction\" "
                             "RETURN count(*)",
                             "0"),
              0);
    ASSERT_EQ(expect_one_row(s, "test", "MATCH (n:NoSuchLabel) RETURN count(*)", "0"), 0);
    ASSERT_EQ(expect_one_row(s, "test",
                             "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                             "RETURN count(f) AS n",
                             "0"),
              0);
    ASSERT_EQ(expect_one_row(s, "test",
                             "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                             "RETURN count(DISTINCT f.name) AS n",
                             "0"),
              0);

    /* The other aggregates in the same row take their empty-input values:
     * sum 0, collect [], and avg/min/max null (rendered as ""). */
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                            "RETURN count(*) AS c, sum(f.start_line) AS s, "
                            "avg(f.start_line) AS a, min(f.start_line) AS lo, "
                            "max(f.start_line) AS hi, collect(f.name) AS names",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "0");
    ASSERT_STR_EQ(r.rows[0][1], "0");
    ASSERT_STR_EQ(r.rows[0][2], "");
    ASSERT_STR_EQ(r.rows[0][3], "");
    ASSERT_STR_EQ(r.rows[0][4], "");
    ASSERT_STR_EQ(r.rows[0][5], "[]");
    cbm_cypher_result_free(&r);

    /* A grouped aggregation has no group to report: still no rows. */
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                            "RETURN f.label, count(*)",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 0);
    cbm_cypher_result_free(&r);

    /* SKIP still applies to the single aggregate row. */
    rc = cbm_cypher_execute(s,
                            "MATCH (f:Function) WHERE f.name = \"NoSuchFunction\" "
                            "RETURN count(*) SKIP 1",
                            "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_NULL(r.error);
    ASSERT_EQ(r.row_count, 0);
    cbm_cypher_result_free(&r);

    /* Nonempty input is unchanged. */
    ASSERT_EQ(expect_one_row(s, "test", "MATCH (f:Function) RETURN count(*) AS total", "4"), 0);
    cbm_store_close(s);
    PASS();
}

/* Regression: projecting several computed/JSON properties in one row must yield
 * DISTINCT values. node_prop previously returned a single shared static buffer,
 * so every such column aliased the last property read — and because the search
 * key is matched in the JSON, `loop_depth` must not be confused with its suffix
 * `transitive_loop_depth`. Exercises the bottleneck metrics end-to-end. */
TEST(cypher_multi_prop_projection_no_alias) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n = {.project = "test",
                    .label = "Function",
                    .name = "Hot",
                    .qualified_name = "test.Hot",
                    .file_path = "hot.go",
                    .start_line = 10,
                    .end_line = 42,
                    .properties_json = "{\"complexity\":3,\"cognitive\":7,\"loop_count\":2,"
                                       "\"loop_depth\":1,\"self_recursive\":false,"
                                       "\"transitive_loop_depth\":5,\"recursive\":true}"};
    cbm_store_upsert_node(s, &n);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) RETURN f.loop_depth, f.transitive_loop_depth, "
                                "f.cognitive, f.complexity, f.start_line, f.end_line",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_EQ(r.col_count, 6);
    ASSERT_STR_EQ(r.rows[0][0], "1");  /* loop_depth — NOT the suffix transitive_loop_depth */
    ASSERT_STR_EQ(r.rows[0][1], "5");  /* transitive_loop_depth */
    ASSERT_STR_EQ(r.rows[0][2], "7");  /* cognitive */
    ASSERT_STR_EQ(r.rows[0][3], "3");  /* complexity */
    ASSERT_STR_EQ(r.rows[0][4], "10"); /* start_line (computed) */
    ASSERT_STR_EQ(r.rows[0][5], "42"); /* end_line (computed) — distinct from start_line */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* Result projection writes into fixed-width per-row stack arrays
 * (vals[CBM_SZ_32] / func_bufs[CBM_SZ_32][…] in execute_return_simple and its
 * siblings), indexed by the parsed RETURN item count. The parser must bound
 * that count to the array width; an over-wide RETURN has to be rejected, not
 * allowed to run and write past the arrays. Drive a >32-column RETURN in a
 * forked child so a stack overwrite (ASan abort, or a raw segfault) shows up
 * as a killing signal instead of taking down the whole runner; the bounded
 * path returns an ordinary error and the child exits cleanly. */
/* Property projection must return the WHOLE value of composite properties.
 * json_extract_prop() scanned a non-string value up to the first ',' — so an
 * array/object property was truncated at its first INTERNAL comma. Real-world
 * hit: a NestJS handler's decorators
 *   ["@Roles('OWNER', 'ADMIN')","@Get()"]
 * projected as ["@Roles('OWNER'   — unusable for route/authz queries. */
TEST(cypher_exec_prop_array_with_internal_commas) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n = {.project = "test",
                    .label = "Method",
                    .name = "findAll",
                    .qualified_name = "test.PacienteController.findAll",
                    .file_path = "paciente.controller.ts",
                    .properties_json =
                        "{\"decorators\":[\"@Roles('OWNER', 'ADMIN')\",\"@Get()\"],\"lines\":3}"};
    cbm_store_upsert_node(s, &n);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (m:Method) RETURN m.decorators, m.lines", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    /* whole array, commas and all — was ["@Roles('OWNER' before the fix */
    ASSERT_STR_EQ(r.rows[0][0], "[\"@Roles('OWNER', 'ADMIN')\",\"@Get()\"]");
    ASSERT_STR_EQ(r.rows[0][1], "3"); /* scalar sibling still parses */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* A string property must not end at an ESCAPED quote: the scan stopped at the
 * first '"' regardless of a preceding backslash, cutting the value short. */
/* Planner (2026-09-16): a single-hop pattern whose FAR node carries the
 * selective filter is walked from that end. `MATCH (a)-[:CALLS]->(b) WHERE
 * b.name = 'X'` used to scan every node before the filter on b could act — on
 * the 8.5 M node kernel graph it hit the execution-time limit while the
 * anchored spelling answered in seconds. The rows must be the same in every
 * spelling, including the inline-property and inbound-direction forms, and
 * the caller-side variable must still bind the right nodes after the swap. */
TEST(cypher_single_hop_seeds_from_selective_far_node) {
    cbm_store_t *s = setup_cypher_store();

    cbm_cypher_result_t where_form = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (a)-[:CALLS]->(b) WHERE b.name = 'ValidateOrder' "
                                 "RETURN a.name ORDER BY a.name",
                                 "test", 0, &where_form),
              0);
    ASSERT_EQ(where_form.row_count, 1);
    ASSERT_STR_EQ(where_form.rows[0][0], "HandleOrder");
    cbm_cypher_result_free(&where_form);

    cbm_cypher_result_t inline_form = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (a)-[:CALLS]->(b {name: 'SubmitOrder'}) "
                                 "RETURN a.name",
                                 "test", 0, &inline_form),
              0);
    ASSERT_EQ(inline_form.row_count, 1);
    ASSERT_STR_EQ(inline_form.rows[0][0], "ValidateOrder");
    cbm_cypher_result_free(&inline_form);

    /* Inbound spelling: the far node is now the CALLER; direction inverts back. */
    cbm_cypher_result_t inbound_form = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (callee)<-[:CALLS]-(caller) WHERE caller.name = "
                                 "'HandleOrder' RETURN callee.name ORDER BY callee.name",
                                 "test", 0, &inbound_form),
              0);
    ASSERT_EQ(inbound_form.row_count, 2);
    ASSERT_STR_EQ(inbound_form.rows[0][0], "LogError");
    ASSERT_STR_EQ(inbound_form.rows[1][0], "ValidateOrder");
    cbm_cypher_result_free(&inbound_form);

    /* Count aggregation through the swapped seed. */
    cbm_cypher_result_t count_form = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (a)-[:CALLS]->(b) WHERE b.name = 'LogError' "
                                 "RETURN count(a) AS callers",
                                 "test", 0, &count_form),
              0);
    ASSERT_EQ(count_form.row_count, 1);
    ASSERT_STR_EQ(count_form.rows[0][0], "1");
    cbm_cypher_result_free(&count_form);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_prop_string_with_escaped_quote) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t n = {.project = "test",
                    .label = "Function",
                    .name = "parse",
                    .qualified_name = "test.parse",
                    .file_path = "p.ts",
                    .properties_json = "{\"signature\":\"(sep: \\\"a,b\\\") => void\"}"};
    cbm_store_upsert_node(s, &n);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.signature", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "(sep: \\\"a,b\\\") => void"); /* was: (sep: \ */
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_wide_return_projection_bounded) {
    /* In-process on every platform. This test used a forked child as crash
     * isolation, but a fork of the sanitized runner that then does real
     * store setup is byte-fragile on macOS: any growth of the store-open
     * path (a 1.5KB schema addition crossed it) gets the child killed
     * before the query ever runs — the guard was failing on harness
     * fragility, not on the bound. The parse-time bound is the contract;
     * assert it directly. If it ever regresses, the overflow aborts the
     * runner loudly — a less graceful report, an equally gating one. And
     * in-process runs on Windows too, which the fork never did. */
    char query[4096];
    int off = snprintf(query, sizeof(query), "MATCH (f:Function) RETURN ");
    for (int i = 0; i < 48; i++) { /* 48 > CBM_SZ_32 (32) fixed columns */
        off += snprintf(query + off, sizeof(query) - (size_t)off, "%sf.p%d", i ? ", " : "", i);
    }
    cbm_store_t *s = setup_cypher_store();
    ASSERT_NOT_NULL(s);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    ASSERT_TRUE(rc != 0); /* rejected at parse time, never executed */
    ASSERT_EQ(r.row_count, 0);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #601: an unbounded whole-graph OPTIONAL MATCH / GROUP BY does
 * O(bindings x groups) work and can run for minutes with no wall-clock guard —
 * the 100k row ceiling never fires because no rows are produced, so query_graph
 * just hangs. With the execution deadline armed to trip immediately (budget 0),
 * the runaway query must abort with a clear error instead of returning a
 * (misleading, possibly partial) result.
 *
 * RED on unfixed code: no deadline exists, so the query completes and returns
 * rc==0 with rows and no error — the assertions below fail. */
TEST(cypher_exec_deadline_aborts_runaway_query_issue601) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    cbm_cypher_test_set_deadline_ms(0); /* trip on the first hot-loop check */
    int rc = cbm_cypher_execute(
        s, "MATCH (a) OPTIONAL MATCH (a)-[:CALLS]->(b) RETURN a.qualified_name, count(b)", "test",
        0, &r);
    cbm_cypher_test_set_deadline_ms(-1); /* restore default before asserting (thread-local) */

    ASSERT_TRUE(rc != 0); /* CBM_NOT_FOUND (-1) — query aborted, not success */
    ASSERT_NOT_NULL(r.error);
    ASSERT_TRUE(strstr(r.error, "time limit") != NULL);
    ASSERT_EQ(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

static uint64_t cypher_frozen_deadline_clock(void) {
    return 1000;
}

static _Thread_local unsigned cypher_deadline_clock_reads = 0;

static uint64_t cypher_expiring_deadline_clock(void) {
    /* Default budget is 30 seconds; expire exactly at the first checkpoint. */
    return cypher_deadline_clock_reads++ == 0 ? 1000 : 31000;
}

TEST(cypher_exec_deadline_expires_at_positive_budget_boundary) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    cypher_deadline_clock_reads = 0;
    cbm_cypher_test_set_deadline_clock(cypher_expiring_deadline_clock);
    int rc = cbm_cypher_execute(s, "MATCH (n) RETURN n.name", "test", 0, &r);
    cbm_cypher_test_set_deadline_clock(NULL);

    ASSERT_TRUE(cypher_deadline_clock_reads >= 2);
    ASSERT_TRUE(rc != 0);
    ASSERT_NOT_NULL(r.error);
    ASSERT_NOT_NULL(strstr(r.error, "time limit"));
    ASSERT_EQ(r.row_count, 0);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* #601 companion: the default (ample) budget must NOT false-positive on a
 * normal small query — it still returns its rows. */
TEST(cypher_exec_deadline_allows_normal_query_issue601) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(
        s, "MATCH (a) OPTIONAL MATCH (a)-[:CALLS]->(b) RETURN a.qualified_name, count(b)", "test",
        0, &r);

    ASSERT_EQ(rc, 0);
    ASSERT_TRUE(r.error == NULL);
    ASSERT_GT(r.row_count, 0);

    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* The caller-supplied output-row limit sizes the initial binding array; a
 * value above the engine ceiling is clamped to it before that happens, and a
 * value inside the ceiling still bounds the row count. */
TEST(cypher_exec_max_rows_above_ceiling_is_clamped) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};

    int rc = cbm_cypher_execute(s, "MATCH (f:Function)", "test", INT_MAX, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 4);
    cbm_cypher_result_free(&r);

    memset(&r, 0, sizeof(r));
    rc = cbm_cypher_execute(s, "MATCH (f:Function)", "test", 2, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 2);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════
 *  LONG OPERATOR CHAINS AND MANY UNION BRANCHES
 *
 * A WHERE chain `a OR b OR c ...` and a UNION chain are bounded only by the
 * message size, and an agent that lists a few thousand names in one query is
 * ordinary input. The parser used to fold a chain into a tree as deep as the
 * chain is long and to parse every UNION branch through a nested call, so each
 * walker (evaluation, seed selectivity, parsing) recursed once per operand or
 * branch. The daemon runs a query on a worker thread with a 256 KiB stack
 * (daemon/runtime.c RUNTIME_WORKER_STACK_SIZE), where a few thousand frames
 * already overflow. These tests run their query on a thread of that size,
 * inside a forked child on POSIX, so an overflow is reported as the signal
 * that killed the child instead of ending the test runner.
 * ══════════════════════════════════════════════════════════════════ */

enum { CYPHER_WORKER_STACK_BYTES = 256 * 1024 }; /* = RUNTIME_WORKER_STACK_SIZE */

typedef struct {
    int (*check)(void *);
    void *arg;
    int result;
} worker_stack_run_t;

static void *worker_stack_thread(void *opaque) {
    worker_stack_run_t *run = opaque;
    run->result = run->check(run->arg);
    return NULL;
}

/* Runs check(arg) on a thread with the worker stack size; returns its result. */
static int run_on_worker_stack_thread(worker_stack_run_t *run) {
    cbm_thread_t t;
    if (cbm_thread_create(&t, CYPHER_WORKER_STACK_BYTES, worker_stack_thread, run) != 0) {
        FAIL("could not create the worker-stack thread");
    }
    (void)cbm_thread_join(&t);
    return run->result;
}

/* Runs check(arg) the way the daemon runs a query. POSIX: on the worker-sized
 * thread of a forked child, whose exit status is the check's result; a killing
 * signal is reported as such. Windows has no fork, and CreateThread's size
 * argument sets the committed stack while the reserve stays the image default,
 * so the thread runs in-process there. */
static int run_on_worker_stack(int (*check)(void *), void *arg) {
    worker_stack_run_t run = {.check = check, .arg = arg, .result = 1};
#ifdef _WIN32
    return run_on_worker_stack_thread(&run);
#else
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        int code = run_on_worker_stack_thread(&run);
        fflush(NULL);
        _exit(code == 0 ? 0 : 1);
    }
    ASSERT_TRUE(pid > 0);
    int status = 0;
    (void)waitpid(pid, &status, 0);
    if (WIFSIGNALED(status)) {
        char m[96];
        snprintf(m, sizeof(m), "query thread killed by signal %d on a %d KiB stack",
                 WTERMSIG(status), CYPHER_WORKER_STACK_BYTES / 1024);
        FAIL(m);
    }
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    return 0;
#endif
}

/* The fixture graph of setup_cypher_store, restated here so the expected rows
 * are computed by the test and not read back from the engine. */
static const char *const cypher_fixture_functions[] = {"HandleOrder", "ValidateOrder",
                                                       "SubmitOrder", "LogError"};
enum { CYPHER_FIXTURE_FUNCTION_COUNT = 4 };
static const char *const cypher_fixture_calls[][2] = {{"HandleOrder", "ValidateOrder"},
                                                      {"ValidateOrder", "SubmitOrder"},
                                                      {"HandleOrder", "LogError"}};
enum { CYPHER_FIXTURE_CALL_COUNT = 3 };
static const char *const cypher_fixture_nodes[] = {"HandleOrder", "ValidateOrder", "SubmitOrder",
                                                   "main", "LogError"};
enum { CYPHER_FIXTURE_NODE_COUNT = 5 };

enum { CYPHER_CHAIN_OPERANDS = 50000 };

/* Operand i of a generated chain compares f.name with this value. Two fixture
 * names sit deep in the chain (the middle and the very last operand); every
 * other operand names a function that does not exist. */
static const char *chain_operand_value(int i, char *buf, size_t n) {
    if (i == CYPHER_CHAIN_OPERANDS / 2) {
        return "ValidateOrder";
    }
    if (i == CYPHER_CHAIN_OPERANDS - 1) {
        return "LogError";
    }
    snprintf(buf, n, "no_such_function_%d", i);
    return buf;
}

/* The test's own reading of the chain: does any operand name `name`? */
static bool chain_names(const char *name) {
    for (int i = 0; i < CYPHER_CHAIN_OPERANDS; i++) {
        char buf[48];
        if (strcmp(chain_operand_value(i, buf, sizeof(buf)), name) == 0) {
            return true;
        }
    }
    return false;
}

/* head + "f.name <op> \"v0\"" + join + "f.name <op> \"v1\"" + ... + tail */
static char *chain_query(const char *head, const char *op, const char *join, const char *tail) {
    size_t cap = 256 + (size_t)CYPHER_CHAIN_OPERANDS * 64;
    char *q = malloc(cap);
    if (!q) {
        return NULL;
    }
    size_t len = (size_t)snprintf(q, cap, "%s", head);
    for (int i = 0; i < CYPHER_CHAIN_OPERANDS && len < cap; i++) {
        char buf[48];
        const char *v = chain_operand_value(i, buf, sizeof(buf));
        len += (size_t)snprintf(q + len, cap - len, "%sf.name %s \"%s\"", i ? join : "", op, v);
    }
    if (len >= cap) {
        free(q);
        return NULL;
    }
    snprintf(q + len, cap - len, "%s", tail);
    return q;
}

typedef struct {
    const char *head;
    const char *op;
    const char *join;
    const char *tail;
    bool admits_named; /* true: a row passes when the chain names f; false: when it does not */
    int expected_rows;
} chain_case_t;

/* Runs the chain query and checks every row against the test's own reading of
 * the chain, then checks that the engine still answers afterwards. */
static int chain_check(void *arg) {
    const chain_case_t *c = arg;
    char *query = chain_query(c->head, c->op, c->join, c->tail);
    ASSERT_NOT_NULL(query);

    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    free(query);
    if (rc != 0) {
        printf("  query error: %s\n", r.error ? r.error : "(none)");
    }
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, c->expected_rows);
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_EQ(chain_names(r.rows[i][0]), c->admits_named);
    }
    cbm_cypher_result_free(&r);

    rc = cbm_cypher_execute(s, "MATCH (f:Function) RETURN f.name", "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, CYPHER_FIXTURE_FUNCTION_COUNT);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    return 0;
}

/* 50,000 operands joined by OR over a single node pattern: the rows are the
 * Functions the chain names. The expected count comes from the fixture list
 * and chain_names, not from the engine. */
TEST(cypher_long_or_chain_evaluates) {
    chain_case_t c = {.head = "MATCH (f:Function) WHERE ",
                      .op = "=",
                      .join = " OR ",
                      .tail = " RETURN f.name",
                      .admits_named = true,
                      .expected_rows = 0};
    for (int i = 0; i < CYPHER_FIXTURE_FUNCTION_COUNT; i++) {
        c.expected_rows += chain_names(cypher_fixture_functions[i]) ? 1 : 0;
    }
    ASSERT_EQ(c.expected_rows, 2); /* the generator plants ValidateOrder and LogError */
    int rc = run_on_worker_stack(chain_check, &c);
    if (rc != 0) {
        return rc;
    }
    PASS();
}

/* 50,000 operands joined by AND over a single-hop pattern, so the planner's
 * seed-selectivity walk sees the chain as well as the evaluator: the rows are
 * the CALLS edges whose caller the chain does not name. */
TEST(cypher_long_and_chain_evaluates) {
    chain_case_t c = {.head = "MATCH (f:Function)-[:CALLS]->(g:Function) WHERE ",
                      .op = "<>",
                      .join = " AND ",
                      .tail = " RETURN f.name, g.name",
                      .admits_named = false,
                      .expected_rows = 0};
    for (int i = 0; i < CYPHER_FIXTURE_CALL_COUNT; i++) {
        c.expected_rows += chain_names(cypher_fixture_calls[i][0]) ? 0 : 1;
    }
    ASSERT_EQ(c.expected_rows, 2); /* HandleOrder's two calls; ValidateOrder's is named */
    int rc = run_on_worker_stack(chain_check, &c);
    if (rc != 0) {
        return rc;
    }
    PASS();
}

static int cmp_cstr(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

/* Runs `query` and checks that its first column holds exactly the names in
 * `expected`, given in strcmp order; the rows are sorted the same way so the
 * engine's row order does not matter. */
static int assert_name_set(cbm_store_t *s, const char *query, const char *const *expected, int n) {
    enum { NAME_SET_MAX = 8 };
    ASSERT_TRUE(n <= NAME_SET_MAX);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    if (rc != 0) {
        printf("  query error: %s\n", r.error ? r.error : "(none)");
    }
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, n);
    const char *names[NAME_SET_MAX];
    for (int i = 0; i < n; i++) {
        names[i] = r.rows[i][0];
    }
    qsort(names, (size_t)n, sizeof(names[0]), cmp_cstr);
    for (int i = 0; i < n; i++) {
        ASSERT_STR_EQ(names[i], expected[i]);
    }
    cbm_cypher_result_free(&r);
    return 0;
}

/* Every spelling in `forms` is one WHERE expression; all must yield `expected`. */
static int where_forms_agree(cbm_store_t *s, const char *const *forms, int form_count,
                             const char *const *expected, int n) {
    for (int f = 0; f < form_count; f++) {
        char query[512];
        snprintf(query, sizeof(query), "MATCH (n) WHERE %s RETURN n.name", forms[f]);
        int rc = assert_name_set(s, query, expected, n);
        if (rc != 0) {
            printf("  form: %s\n", forms[f]);
            return rc;
        }
    }
    return 0;
}

/* The early WHERE pass (execute_single) binds only the first MATCH alias, so
 * an operand on the second alias is UNKNOWN there and must neither decide nor
 * be dropped from a chain: three and more operands put it on a chain link and
 * not only on the chain's head. The rows are the full evaluation's; an early
 * pass that read UNKNOWN as false, or let a later operand overwrite it, would
 * prune the HandleOrder seed and lose them. */
TEST(cypher_chain_with_unbound_alias_keeps_seed) {
    cbm_store_t *s = setup_cypher_store();

    /* OR, UNKNOWN first: only HandleOrder -> LogError has a target without "Order". */
    static const char *const log_error[] = {"LogError"};
    ASSERT_EQ(assert_name_set(s,
                              "MATCH (a:Function)-[:CALLS]->(b:Function) WHERE NOT b.name CONTAINS "
                              "\"Order\" OR a.name = \"NoSuchA\" OR a.name = \"NoSuchB\" "
                              "RETURN b.name",
                              log_error, 1),
              0);

    /* XOR, UNKNOWN in the middle: F ^ T ^ F holds for HandleOrder -> LogError only. */
    ASSERT_EQ(assert_name_set(s,
                              "MATCH (a:Function)-[:CALLS]->(b:Function) WHERE a.name = "
                              "\"NoSuchA\" XOR b.name = \"LogError\" XOR a.name = \"NoSuchB\" "
                              "RETURN b.name",
                              log_error, 1),
              0);

    /* AND, UNKNOWN first and a definite operand last: HandleOrder's two calls. */
    static const char *const handle_order_calls[] = {"LogError", "ValidateOrder"};
    ASSERT_EQ(assert_name_set(s,
                              "MATCH (a:Function)-[:CALLS]->(b:Function) WHERE b.name <> "
                              "\"SubmitOrder\" AND a.name <> \"NoSuchA\" AND a.name = "
                              "\"HandleOrder\" RETURN b.name",
                              handle_order_calls, 2),
              0);

    cbm_store_close(s);
    PASS();
}

TEST(cypher_exec_optional_where_unbound_target) {
    cbm_store_t *s = setup_cypher_store();

    static const char *const is_not_null_expected[] = {"HandleOrder", "HandleOrder",
                                                       "ValidateOrder"};
    ASSERT_EQ(assert_name_set(s,
                              "OPTIONAL MATCH (f)-[:CALLS]->(g) WHERE g IS NOT NULL RETURN f.name",
                              is_not_null_expected, 3),
              0);

    static const char *const eq_expected[] = {"HandleOrder"};
    ASSERT_EQ(assert_name_set(
                  s,
                  "OPTIONAL MATCH (f)-[:CALLS]->(g) WHERE g.name = 'ValidateOrder' RETURN f.name",
                  eq_expected, 1),
              0);

    static const char *const is_null_expected[] = {"LogError", "SubmitOrder", "main"};
    ASSERT_EQ(assert_name_set(s, "OPTIONAL MATCH (f)-[:CALLS]->(g) WHERE g IS NULL RETURN f.name",
                              is_null_expected, 3),
              0);

    ASSERT_EQ(
        assert_name_set(
            s, "OPTIONAL MATCH (f)-[:CALLS]->(g) WHERE g.name IN ['ValidateOrder'] RETURN f.name",
            eq_expected, 1),
        0);

    cbm_cypher_result_t cr = {0};
    ASSERT_EQ(cbm_cypher_execute(
                  s,
                  "MATCH (f:Function) WHERE f.name = 'LogError' "
                  "OPTIONAL MATCH (f)-[:CALLS]->(g) "
                  "RETURN CASE WHEN g IS NOT NULL THEN 'bound' ELSE 'unbound' END AS state",
                  "test", 0, &cr),
              0);
    ASSERT_EQ(cr.row_count, 1);
    ASSERT_STR_EQ(cr.rows[0][0], "unbound");
    cbm_cypher_result_free(&cr);

    cbm_store_close(s);
    PASS();
}

/* Without a match the optional variable is null, and a condition on null is
 * neither true nor false: negating it, or combining it with XOR, does not keep
 * the row. IS NULL, IS NOT NULL, coalesce with a default and EXISTS do have an
 * answer. Six rows: three calls and the three nodes that call nothing. */
TEST(cypher_exec_optional_where_null_is_not_negated_to_true) {
    static const char *const calls[] = {"HandleOrder", "HandleOrder", "ValidateOrder"};
    static const char *const other_calls[] = {"HandleOrder", "ValidateOrder"};
    static const char *const no_calls[] = {"LogError", "SubmitOrder", "main"};
    static const char *const one_or_none[] = {"HandleOrder", "LogError", "SubmitOrder", "main"};
    static const char *const callee_calls_nothing[] = {"HandleOrder", "LogError", "SubmitOrder",
                                                       "ValidateOrder", "main"};
    static const struct {
        const char *where;
        const char *const *expected;
        int count;
    } cases[] = {
        {"g.name <> 'ValidateOrder'", other_calls, 2},
        {"NOT g.name = 'ValidateOrder'", other_calls, 2},
        {"NOT (g.name = 'ValidateOrder')", other_calls, 2},
        {"NOT (g.name = 'ValidateOrder' OR g.name = 'Nobody')", other_calls, 2},
        {"NOT (NOT (g.name = 'ValidateOrder'))", calls, 1},
        {"NOT (g.name IN ['ValidateOrder'])", other_calls, 2},
        {"g.name = 'ValidateOrder' XOR f.name = 'main'", calls, 1},
        {"g:Function", calls, 3},
        {"NOT g:Function", NULL, 0},
        {"NOT (g:Function)", NULL, 0},
        {"f.name <> g.name", calls, 3},
        {"NOT (f.name = g.name)", calls, 3},
        {"NOT (g.name = f.name)", calls, 3},
        {"NOT (type(r) = 'USES')", calls, 3},
        {"toLower(g.name) <> 'nobody'", calls, 3},
        {"g IS NULL", no_calls, 3},
        {"NOT (g IS NULL)", calls, 3},
        {"NOT (g IS NOT NULL)", no_calls, 3},
        {"toLower(g.name) IS NULL", no_calls, 3},
        {"g IS NULL OR g.name = 'ValidateOrder'", one_or_none, 4},
        {"coalesce(g.name, 'none') = 'none'", no_calls, 3},
        {"NOT (coalesce(g.name, 'none') = 'none')", calls, 3},
        {"NOT EXISTS { (g)-[:CALLS]->() }", callee_calls_nothing, 5}};
    cbm_store_t *s = setup_cypher_store();
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        char query[256];
        snprintf(query, sizeof(query), "OPTIONAL MATCH (f)-[r:CALLS]->(g) WHERE %s RETURN f.name",
                 cases[i].where);
        int rc = assert_name_set(s, query, cases[i].expected, cases[i].count);
        if (rc != 0) {
            printf("  where: %s\n", cases[i].where);
        }
        ASSERT_EQ(rc, 0);
        /* and a WITH carries the null on */
        snprintf(query, sizeof(query),
                 "OPTIONAL MATCH (f)-[r:CALLS]->(g) WITH f, r, g WHERE %s RETURN f.name",
                 cases[i].where);
        rc = assert_name_set(s, query, cases[i].expected, cases[i].count);
        if (rc != 0) {
            printf("  after WITH, where: %s\n", cases[i].where);
        }
        ASSERT_EQ(rc, 0);
    }

    cbm_cypher_result_t cr = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (f:Function) WHERE f.name = 'LogError' "
                                 "OPTIONAL MATCH (f)-[:CALLS]->(g) RETURN CASE "
                                 "WHEN NOT (g.name = 'X') THEN 'other' ELSE 'none' END AS callee",
                                 "test", 0, &cr),
              0);
    ASSERT_EQ(cr.row_count, 1);
    ASSERT_STR_EQ(cr.rows[0][0], "none");
    cbm_cypher_result_free(&cr);
    cbm_store_close(s);
    PASS();
}

/* The rows of `query` in `got`: the columns joined with '|', the rows in strcmp order
 * joined with ';'. False when the query fails or gives more rows than fit. */
enum { ROWS_MAX = 64, ROW_LEN = 128, ALL_LEN = 2048 };
static bool rows_text(cbm_store_t *s, const char *query, char got[ALL_LEN]) {
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, query, "test", 0, &r);
    char rows[ROWS_MAX][ROW_LEN];
    const char *sorted[ROWS_MAX];
    got[0] = '\0';
    bool fits = rc == 0 && r.row_count <= ROWS_MAX;
    for (int i = 0; fits && i < r.row_count; i++) {
        rows[i][0] = '\0';
        for (int c = 0; c < r.col_count; c++) {
            size_t at = strlen(rows[i]);
            snprintf(rows[i] + at, ROW_LEN - at, "%s%s", c ? "|" : "", r.rows[i][c]);
        }
        sorted[i] = rows[i];
    }
    if (fits && r.row_count > 0) {
        qsort(sorted, (size_t)r.row_count, sizeof(sorted[0]), cmp_cstr);
    }
    for (int i = 0; fits && i < r.row_count; i++) {
        size_t at = strlen(got);
        snprintf(got + at, ALL_LEN - at, "%s%s", i ? ";" : "", sorted[i]);
    }
    if (!fits) {
        printf("  %s\n  rc %d, %d rows: %s\n", query, rc, r.row_count, r.error ? r.error : "");
    }
    cbm_cypher_result_free(&r);
    return fits;
}

/* Checks the rows of `query` (rows_text). */
static int assert_rows(cbm_store_t *s, const char *query, const char *expected) {
    char got[ALL_LEN];
    if (!rows_text(s, query, got)) {
        return -1;
    }
    if (strcmp(got, expected) != 0) {
        printf("  %s\n  rows: %s\n", query, got);
        return -1;
    }
    return 0;
}

typedef struct {
    const char *query;
    const char *rows;
} cypher_rows_case_t;

static int assert_all_rows(const cypher_rows_case_t *cases, size_t count) {
    cbm_store_t *s = setup_cypher_store();
    int failed = 0;
    for (size_t i = 0; i < count; i++) {
        failed += assert_rows(s, cases[i].query, cases[i].rows) != 0;
    }
    cbm_store_close(s);
    return failed;
}

/* What a WITH makes of a missing node is missing as well: the node under a new name,
 * its properties, a function of them, and the group of an aggregation. count() skips
 * it, coalesce replaces it, and it may pass through several WITH. */
TEST(cypher_with_keeps_a_missing_target_missing) {
#define MISSING "MATCH (f) OPTIONAL MATCH (f)-[:CALLS]->(g) "
    static const cypher_rows_case_t cases[] = {
        {MISSING "WITH f, g AS callee WHERE callee.name <> 'ValidateOrder' RETURN f.name, "
                 "callee.name",
         "HandleOrder|LogError;ValidateOrder|SubmitOrder"},
        {MISSING "WITH f, g.name AS n WHERE n <> 'ValidateOrder' RETURN f.name, n",
         "HandleOrder|LogError;ValidateOrder|SubmitOrder"},
        {MISSING "WITH f, toLower(g.name) AS n WHERE NOT (n = 'nobody') RETURN f.name, n",
         "HandleOrder|logerror;HandleOrder|validateorder;ValidateOrder|submitorder"},
        {MISSING "WITH f, coalesce(g.name, 'none') AS n WHERE n = 'none' RETURN f.name, n",
         "LogError|none;SubmitOrder|none;main|none"},
        {MISSING "WITH f, g WITH f, g.name AS n WITH f, n WHERE n <> 'ValidateOrder' "
                 "RETURN f.name, n",
         "HandleOrder|LogError;ValidateOrder|SubmitOrder"},
        {MISSING "WITH f, g WHERE g IS NULL RETURN f.name, g.name", "LogError|;SubmitOrder|;main|"},
        {MISSING "WITH f, g RETURN f.name, CASE WHEN NOT (g.name = 'X') THEN 'calls' ELSE 'none' "
                 "END AS c",
         "HandleOrder|calls;HandleOrder|calls;LogError|none;SubmitOrder|none;"
         "ValidateOrder|calls;main|none"},
        {MISSING "WITH f, g RETURN count(g)", "3"},
        {MISSING "WITH f, g RETURN count(*)", "6"},
        {MISSING "WITH f, g WITH f, count(g) AS n RETURN f.name, n",
         "HandleOrder|2;LogError|0;SubmitOrder|0;ValidateOrder|1;main|0"},
        {MISSING "WITH g, count(f) AS n RETURN g.name, n",
         "LogError|1;SubmitOrder|1;ValidateOrder|1;|3"},
        {MISSING "WITH g, count(f) AS n WHERE g.name <> 'X' RETURN g.name, n",
         "LogError|1;SubmitOrder|1;ValidateOrder|1"},
        {MISSING "WITH g.name AS callee, count(f) AS n WHERE NOT (callee = 'X') RETURN callee, n",
         "LogError|1;SubmitOrder|1;ValidateOrder|1"},
        {MISSING "WITH DISTINCT g WHERE g.name <> 'X' RETURN g.name",
         "LogError;SubmitOrder;ValidateOrder"},
        {MISSING "WITH f, g ORDER BY f.name LIMIT 3 WHERE g.name <> 'X' RETURN f.name",
         "HandleOrder;HandleOrder"},
        /* a property that the node does not have is no missing node */
        {"MATCH (f) WITH f.file_path AS path, count(f) AS n WHERE path <> 'X' RETURN path, n",
         "handler.go|1;log.go|1;submit.go|1;validate.go|1;|1"},
        {MISSING "WITH g.file_path AS path, count(*) AS n RETURN path, n",
         "log.go|1;submit.go|1;validate.go|1;|3"},
        /* the callers of HandleOrder and main are missing, two callers lack the property:
         * one group, and it is not null */
        {"MATCH (f) OPTIONAL MATCH (f)<-[:CALLS]-(g) WITH g.loop_count AS loops, count(*) AS n "
         "WHERE loops <> 'X' RETURN loops, n",
         "0|1;|4"}};
#undef MISSING
    ASSERT_EQ(assert_all_rows(cases, sizeof(cases) / sizeof(cases[0])), 0);
    PASS();
}

/* A missing node has no relationships. An OPTIONAL MATCH that starts or ends at it
 * keeps the row and finds nothing, a MATCH drops the row, and neither looks for the
 * name in the whole graph, whether or not the first row has the node. */
TEST(cypher_match_from_a_missing_node) {
#define FROM(name) "MATCH (f) WHERE f.name = '" name "' OPTIONAL MATCH (f)-[:CALLS]->(g) "
    static const char all[] = "HandleOrder|LogError|;HandleOrder|ValidateOrder|SubmitOrder;"
                              "LogError||;SubmitOrder||;ValidateOrder|SubmitOrder|;main||";
    static const cypher_rows_case_t cases[] = {
        {FROM("LogError") "OPTIONAL MATCH (g)-[:CALLS]->(h) RETURN f.name, g.name, h.name",
         "LogError||"},
        {FROM("LogError") "OPTIONAL MATCH (g)-[:CALLS*1..3]->(h) RETURN f.name, g.name, h.name",
         "LogError||"},
        {FROM("LogError") "OPTIONAL MATCH (h)-[:CALLS]->(g) RETURN f.name, g.name, h.name",
         "LogError||"},
        {FROM("LogError") "OPTIONAL MATCH (h)<-[:CALLS]-(g) RETURN f.name, g.name, h.name",
         "LogError||"},
        {FROM("LogError") "OPTIONAL MATCH (f)-[:CALLS]->(g) RETURN f.name, g.name", "LogError|"},
        {FROM("LogError") "OPTIONAL MATCH (f)-[:CALLS*1..3]->(g) RETURN f.name, g.name",
         "LogError|"},
        /* main calls nothing and defines HandleOrder, which is not the missing g */
        {FROM("main") "OPTIONAL MATCH (f)-[:DEFINES]->(g) RETURN f.name, g.name", "main|"},
        {FROM("main") "OPTIONAL MATCH (f)-[:DEFINES*1..2]->(g) RETURN f.name, g.name", "main|"},
        {FROM("main") "MATCH (f)-[:DEFINES]->(g) RETURN f.name, g.name", ""},
        /* nobody calls main, and then from there */
        {"MATCH (f) WHERE f.name = 'main' OPTIONAL MATCH (h)-[:CALLS]->(f) "
         "OPTIONAL MATCH (h)-[:CALLS]->(i) RETURN f.name, h.name, i.name",
         "main||"},
        {FROM("LogError") "MATCH (g)-[:CALLS]->(h) RETURN f.name, g.name, h.name", ""},
        {FROM("LogError") "MATCH (h)-[:CALLS]->(g) RETURN f.name, g.name, h.name", ""},
        {FROM("LogError") "OPTIONAL MATCH (g)-[:CALLS]->(h) OPTIONAL MATCH (h)-[:CALLS]->(i) "
                          "RETURN f.name, g.name, h.name, i.name",
         "LogError|||"},
        {"MATCH (f) WHERE f.name = 'LogError' OPTIONAL MATCH (f)-[:CALLS]->(g)-[:CALLS]->(h) "
         "RETURN f.name, g.name, h.name",
         "LogError||"},
        {"MATCH (f) OPTIONAL MATCH (f)-[:CALLS]->(g) OPTIONAL MATCH (g)-[:CALLS]->(h) "
         "RETURN f.name, g.name, h.name",
         all},
        {"MATCH (f) OPTIONAL MATCH (g)<-[:CALLS]-(f) OPTIONAL MATCH (h)<-[:CALLS]-(g) "
         "RETURN f.name, g.name, h.name",
         all},
        /* callers of the callee; the first row has a callee */
        {"MATCH (f:Function) OPTIONAL MATCH (f)-[:CALLS]->(g) OPTIONAL MATCH (h)-[:CALLS]->(g) "
         "RETURN f.name, g.name, h.name",
         "HandleOrder|LogError|HandleOrder;HandleOrder|ValidateOrder|HandleOrder;LogError||;"
         "SubmitOrder||;ValidateOrder|SubmitOrder|ValidateOrder"},
        {"MATCH (f) OPTIONAL MATCH (f)-[:CALLS]->(g) MATCH (g)-[:CALLS]->(h) "
         "RETURN f.name, g.name, h.name",
         "HandleOrder|ValidateOrder|SubmitOrder"},
        /* the far end is known and there is no such call: the row stays as it is */
        {FROM("HandleOrder") "OPTIONAL MATCH (g)-[:CALLS]->(f) RETURN f.name, g.name",
         "HandleOrder|LogError;HandleOrder|ValidateOrder"},
        /* no node of the label, and then from there */
        {"MATCH (f) WHERE f.name = 'LogError' OPTIONAL MATCH (x:Nothing)-[:CALLS]->(y) "
         "OPTIONAL MATCH (y)-[:CALLS]->(z) RETURN f.name, x.name, y.name, z.name",
         "LogError|||"},
        {"MATCH (f) WHERE f.name = 'LogError' OPTIONAL MATCH (x:Nothing) "
         "OPTIONAL MATCH (x)-[:CALLS]->(y) RETURN f.name, x.name, y.name",
         "LogError||"}};
#undef FROM
    ASSERT_EQ(assert_all_rows(cases, sizeof(cases) / sizeof(cases[0])), 0);
    PASS();
}

/* `()` is any node, each time another one: a query gives the rows that it gives with a
 * name of its own for every node. */
TEST(cypher_nodes_without_a_name_are_their_own) {
    static const struct {
        const char *unnamed;
        const char *named;
    } pairs[] = {
        {"MATCH (f)-[:CALLS]->()-[:CALLS]->() RETURN f.name",
         "MATCH (f)-[:CALLS]->(a)-[:CALLS]->(b) RETURN f.name"},
        {"MATCH (f)<-[:CALLS]-()<-[:CALLS]-() RETURN f.name",
         "MATCH (f)<-[:CALLS]-(a)<-[:CALLS]-(b) RETURN f.name"},
        {"MATCH (f)-[:CALLS]->()-[:CALLS]->(h) RETURN f.name, h.name",
         "MATCH (f)-[:CALLS]->(a)-[:CALLS]->(h) RETURN f.name, h.name"},
        {"MATCH ()-[:CALLS]->()-[:CALLS]->() RETURN count(*)",
         "MATCH (a)-[:CALLS]->(b)-[:CALLS]->(c) RETURN count(*)"},
        {"MATCH (f)-[:CALLS*1..2]->()-[:CALLS]->() RETURN f.name",
         "MATCH (f)-[:CALLS*1..2]->(a)-[:CALLS]->(b) RETURN f.name"},
        {"MATCH (f)-[:CALLS]->()-[:CALLS*1..2]->() RETURN f.name",
         "MATCH (f)-[:CALLS]->(a)-[:CALLS*1..2]->(b) RETURN f.name"},
        {"MATCH (f)-[:CALLS]->(:Function)-[:CALLS]->(:Function) RETURN f.name",
         "MATCH (f)-[:CALLS]->(a:Function)-[:CALLS]->(b:Function) RETURN f.name"},
        /* in two patterns */
        {"MATCH (f)-[:CALLS]->() MATCH (k)-[:CALLS]->() RETURN f.name, k.name",
         "MATCH (f)-[:CALLS]->(a) MATCH (k)-[:CALLS]->(b) RETURN f.name, k.name"},
        {"MATCH (f)-[:CALLS]->() MATCH (f)-[:CALLS]->() RETURN f.name",
         "MATCH (f)-[:CALLS]->(a) MATCH (f)-[:CALLS]->(b) RETURN f.name"},
        {"MATCH (f:Function) MATCH ()-[:CALLS]->(f) MATCH ()-[:CALLS]->(g) RETURN f.name, g.name",
         "MATCH (f:Function) MATCH (a)-[:CALLS]->(f) MATCH (b)-[:CALLS]->(g) "
         "RETURN f.name, g.name"},
        {"MATCH (f:Function) MATCH ()-[:CALLS]->(f) OPTIONAL MATCH ()-[:DEFINES]->(f) "
         "RETURN f.name",
         "MATCH (f:Function) MATCH (a)-[:CALLS]->(f) OPTIONAL MATCH (b)-[:DEFINES]->(f) "
         "RETURN f.name"},
        /* the unnamed node of the first pattern is not the one the second starts from */
        {"MATCH (m)-[:DEFINES]->() OPTIONAL MATCH (m)-[:CALLS]->()-[:CALLS]->(h) "
         "RETURN m.name, h.name",
         "MATCH (m)-[:DEFINES]->(a) OPTIONAL MATCH (m)-[:CALLS]->(b)-[:CALLS]->(h) "
         "RETURN m.name, h.name"},
        {"MATCH (m)-[:DEFINES]->() OPTIONAL MATCH (m)-[:CALLS]->()-[:CALLS]->() RETURN m.name",
         "MATCH (m)-[:DEFINES]->(a) OPTIONAL MATCH (m)-[:CALLS]->(b)-[:CALLS]->(c) "
         "RETURN m.name"},
        {"MATCH (f) OPTIONAL MATCH (f)-[:CALLS]->() OPTIONAL MATCH (f)-[:DEFINES]->() "
         "RETURN f.name",
         "MATCH (f) OPTIONAL MATCH (f)-[:CALLS]->(a) OPTIONAL MATCH (f)-[:DEFINES]->(b) "
         "RETURN f.name"}};
    cbm_store_t *s = setup_cypher_store();
    /* so that the two cannot be wrong alike */
    int failed = assert_rows(s, pairs[0].unnamed, "HandleOrder") != 0;
    failed +=
        assert_rows(s, "MATCH (f)-[:CALLS]->() MATCH (k)-[:CALLS]->() RETURN count(*)", "9") != 0;
    for (size_t i = 0; i < sizeof(pairs) / sizeof(pairs[0]); i++) {
        char expected[ALL_LEN];
        ASSERT_TRUE(rows_text(s, pairs[i].named, expected));
        ASSERT_TRUE(expected[0] != '\0');
        failed += assert_rows(s, pairs[i].unnamed, expected) != 0;
    }
    cbm_store_close(s);
    ASSERT_EQ(failed, 0);
    PASS();
}

/* A computed value holds 511 bytes. One that is longer ends on a whole character:
 * here the 511th byte is the first of four. */
TEST(cypher_long_values_end_on_a_whole_character) {
    enum { LETTERS = 510 };
    char name[LETTERS + 8];
    memset(name, 'a', LETTERS);
    memcpy(name + LETTERS, "\xF0\x9F\x98\x80", 5);
    char props[LETTERS + 64];
    snprintf(props, sizeof(props), "{\"text\":\"%s\",\"list\":[\"%s\"]}", name, "b");
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    cbm_node_t node = {.project = "test",
                       .label = "Function",
                       .name = name,
                       .qualified_name = "test.long",
                       .file_path = "test.py",
                       .properties_json = props};
    cbm_store_upsert_node(s, &node);
    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s,
                                "MATCH (f:Function) RETURN toLower(f.name), toUpper(f.name), "
                                "trim(f.name), replace(f.name, 'x', 'y'), "
                                "replace(f.name, '', 'y'), replace(f.name, 'aa', 'a'), f.text",
                                "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, 1);
    for (int c = 0; c < r.col_count; c++) {
        size_t len = strlen(r.rows[0][c]);
        if (c == 5) { /* half as long, and nothing is cut */
            ASSERT_STR_EQ(r.rows[0][c] + LETTERS / 2, "\xF0\x9F\x98\x80");
        } else {
            ASSERT_EQ(len, LETTERS);
            ASSERT_NOT_NULL(strchr("aA", r.rows[0][c][len - 1]));
        }
    }
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* The relationship of a variable-length path is no single one and bound to
 * nothing: every read of it is refused, wherever it stands. A name that nobody
 * reads, a name a WITH gives anew, and the single hop `*1..1` stay legal. */
TEST(cypher_exec_rejects_reading_the_relationship_of_a_path) {
    static const char *const refused[] = {
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE r.confidence > 0.5 RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE r IS NOT NULL RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE type(r) = 'CALLS' RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE NOT (r.confidence > 0.5) RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE g.name = 'x' OR r.line > 1 RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE g.x = 'x' XOR f.x = 'y' XOR r.line > 1 RETURN f.x",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE f.name = r.name RETURN f.name",
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE coalesce(f.x, r.y) = 'z' RETURN f.name",
        "MATCH (f)-[r:CALLS*]->(g) WHERE r.confidence > 0.5 RETURN f.name",
        "MATCH (f)-[r:CALLS*2]->(g) RETURN type(r)",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN r",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN f.name, r.confidence",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN count(r)",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN coalesce(f.x, r.y)",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN *",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN CASE WHEN r.line > 1 THEN 'a' ELSE 'b' END AS c",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN f.name ORDER BY r.confidence",
        "MATCH (f)-[r:CALLS*1..3]->(g) WITH f, count(r) AS n RETURN f.name, n",
        "MATCH (f)-[r:CALLS*1..3]->(g) WITH f, r WITH f RETURN f.name",
        "MATCH (f) OPTIONAL MATCH (f)-[r:CALLS*1..3]->(g) WHERE r IS NULL RETURN f.name",
        "MATCH (f) RETURN f.name UNION MATCH (f)-[r:CALLS*1..3]->(g) RETURN type(r)"};
    static const char *const allowed[] = {
        "MATCH (f)-[r:CALLS*1..3]->(g) WHERE g.name = 'LogError' RETURN f.name, g.name",
        "MATCH (f)-[:CALLS*1..3]->(g) RETURN *",
        "MATCH (f)-[r:CALLS*1..1]->(g) WHERE type(r) = 'CALLS' RETURN f.name, type(r)",
        "MATCH (f)-[r:CALLS]->(g) WHERE type(r) = 'CALLS' RETURN f.name, r.note",
        "MATCH (f)-[r:CALLS*1..3]->(g) WITH f, count(g) AS r WHERE r > 0 RETURN f.name, r",
        "MATCH (f)-[r:CALLS*1..3]->(g) RETURN f.name AS r ORDER BY r",
        "MATCH (f)-[r:CALLS]->(g) MATCH (g)-[r:CALLS*1..3]->(h) RETURN type(r)"};
    cbm_store_t *s = setup_cypher_store();
    for (size_t i = 0; i < sizeof(refused) / sizeof(refused[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, refused[i], "test", 0, &r);
        if (rc >= 0 || !r.error || !strstr(r.error, "reading relationship 'r'")) {
            printf("  not refused: %s\n", refused[i]);
        }
        ASSERT_LT(rc, 0);
        ASSERT_NOT_NULL(r.error);
        ASSERT_NOT_NULL(strstr(r.error, "unsupported Cypher feature: reading relationship 'r'"));
        ASSERT_EQ(r.row_count, 0);
        cbm_cypher_result_free(&r);
    }
    for (size_t i = 0; i < sizeof(allowed) / sizeof(allowed[0]); i++) {
        cbm_cypher_result_t r = {0};
        int rc = cbm_cypher_execute(s, allowed[i], "test", 0, &r);
        if (rc != 0) {
            printf("  refused: %s: %s\n", allowed[i], r.error ? r.error : "(none)");
        }
        ASSERT_EQ(rc, 0);
        ASSERT_GT(r.row_count, 0);
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

/* A chain and the same expression written out with parentheses, in both
 * associations, must agree row for row. The operands include a property the
 * `main` node does not have: file_path reads as the empty string there, so
 * `IS NULL` holds and `<>` holds, and a missing value takes part in AND, OR and
 * XOR like any other operand instead of voiding the chain. */
TEST(cypher_mixed_chain_matches_nested_form) {
    cbm_store_t *s = setup_cypher_store();

    static const char *const or_forms[] = {
        "n.file_path = \"handler.go\" OR n.file_path IS NULL OR n.name = \"LogError\"",
        "(n.file_path = \"handler.go\" OR n.file_path IS NULL) OR n.name = \"LogError\"",
        "n.file_path = \"handler.go\" OR (n.file_path IS NULL OR n.name = \"LogError\")"};
    static const char *const or_rows[] = {"HandleOrder", "LogError", "main"};
    ASSERT_EQ(where_forms_agree(s, or_forms, 3, or_rows, 3), 0);

    static const char *const and_forms[] = {
        "n.file_path <> \"handler.go\" AND n.file_path <> \"log.go\" AND n.name <> \"SubmitOrder\"",
        "(n.file_path <> \"handler.go\" AND n.file_path <> \"log.go\") AND n.name <> "
        "\"SubmitOrder\"",
        "n.file_path <> \"handler.go\" AND (n.file_path <> \"log.go\" AND n.name <> "
        "\"SubmitOrder\")"};
    static const char *const and_rows[] = {"ValidateOrder", "main"};
    ASSERT_EQ(where_forms_agree(s, and_forms, 3, and_rows, 2), 0);

    /* Parity: main is T^T^F^F, LogError F^F^T^F, HandleOrder F^F^F^T. */
    static const char *const xor_forms[] = {
        "n.name = \"main\" XOR n.file_path IS NULL XOR n.name = \"LogError\" XOR "
        "n.file_path = \"handler.go\"",
        "((n.name = \"main\" XOR n.file_path IS NULL) XOR n.name = \"LogError\") XOR "
        "n.file_path = \"handler.go\"",
        "n.name = \"main\" XOR (n.file_path IS NULL XOR (n.name = \"LogError\" XOR "
        "n.file_path = \"handler.go\"))"};
    static const char *const xor_rows[] = {"HandleOrder", "LogError"};
    ASSERT_EQ(where_forms_agree(s, xor_forms, 3, xor_rows, 2), 0);

    /* Mixed precedence (NOT > AND > XOR > OR) with a NOT over a missing value:
     * main by name, LogError by (F AND T) XOR T, SubmitOrder by NOT (F). */
    static const char *const mixed_forms[] = {
        "n.name = \"main\" OR n.file_path IS NULL AND n.name = \"LogError\" XOR "
        "n.file_path = \"log.go\" OR NOT n.file_path <> \"submit.go\"",
        "n.name = \"main\" OR ((n.file_path IS NULL AND n.name = \"LogError\") XOR "
        "n.file_path = \"log.go\") OR (NOT (n.file_path <> \"submit.go\"))",
        "(n.name = \"main\" OR ((n.file_path IS NULL AND n.name = \"LogError\") XOR "
        "n.file_path = \"log.go\")) OR (NOT (n.file_path <> \"submit.go\"))"};
    static const char *const mixed_rows[] = {"LogError", "SubmitOrder", "main"};
    ASSERT_EQ(where_forms_agree(s, mixed_forms, 3, mixed_rows, 3), 0);

    cbm_store_close(s);
    PASS();
}

/* Branch i selects fixture node i % 5 by name; `join` is " UNION " or
 * " UNION ALL ". */
static char *union_query(int branches, const char *join) {
    size_t cap = 64 + (size_t)branches * 80;
    char *q = malloc(cap);
    if (!q) {
        return NULL;
    }
    size_t len = 0;
    for (int i = 0; i < branches && len < cap; i++) {
        len +=
            (size_t)snprintf(q + len, cap - len, "%sMATCH (n) WHERE n.name = \"%s\" RETURN n.name",
                             i ? join : "", cypher_fixture_nodes[i % CYPHER_FIXTURE_NODE_COUNT]);
    }
    if (len >= cap) {
        free(q);
        return NULL;
    }
    return q;
}

enum { CYPHER_UNION_MANY_BRANCHES = 20000 };

/* UNION ALL keeps every branch's row in branch order. */
static int union_many_check(void *arg) {
    (void)arg;
    char *query = union_query(CYPHER_UNION_MANY_BRANCHES, " UNION ALL ");
    ASSERT_NOT_NULL(query);

    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    /* This exercises stack depth and every result, independently of how
     * slowly instrumentation runs. Dedicated deadline tests retain expiry. */
    cbm_cypher_test_set_deadline_clock(cypher_frozen_deadline_clock);
    /* Request exactly the output this fixture needs: the default 100k ceiling
     * also reserves 100k binding slots separately for every UNION branch. */
    int rc = cbm_cypher_execute(s, query, "test", CYPHER_UNION_MANY_BRANCHES, &r);
    cbm_cypher_test_set_deadline_clock(NULL);
    free(query);
    if (rc != 0) {
        printf("  query error: %s\n", r.error ? r.error : "(none)");
    }
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, CYPHER_UNION_MANY_BRANCHES);
    ASSERT_TRUE(!r.truncated);
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_STR_EQ(r.rows[i][0], cypher_fixture_nodes[i % CYPHER_FIXTURE_NODE_COUNT]);
    }
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    return 0;
}

/* 20,000 UNION ALL branches parse, run and free on the worker stack, and
 * every branch contributes its row. */
TEST(cypher_many_union_branches) {
    int rc = run_on_worker_stack(union_many_check, NULL);
    if (rc != 0) {
        return rc;
    }
    PASS();
}

/* 50 branches: UNION ALL yields one row per branch in branch order, UNION
 * keeps the first row of each name, and a UNION with nothing after it is still
 * a clean parse error. */
TEST(cypher_fifty_union_branches) {
    enum { BRANCHES = 50 };
    cbm_store_t *s = setup_cypher_store();
    char *all = union_query(BRANCHES, " UNION ALL ");
    char *distinct = union_query(BRANCHES, " UNION ");
    ASSERT_NOT_NULL(all);
    ASSERT_NOT_NULL(distinct);

    cbm_cypher_result_t r = {0};
    int rc = cbm_cypher_execute(s, all, "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, BRANCHES);
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_STR_EQ(r.rows[i][0], cypher_fixture_nodes[i % CYPHER_FIXTURE_NODE_COUNT]);
    }
    cbm_cypher_result_free(&r);

    rc = cbm_cypher_execute(s, distinct, "test", 0, &r);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(r.row_count, CYPHER_FIXTURE_NODE_COUNT);
    for (int i = 0; i < r.row_count; i++) {
        ASSERT_STR_EQ(r.rows[i][0], cypher_fixture_nodes[i]);
    }
    cbm_cypher_result_free(&r);
    free(all);
    free(distinct);

    rc = cbm_cypher_execute(s, "MATCH (n) RETURN n.name UNION", "test", 0, &r);
    ASSERT_EQ(rc, -1);
    ASSERT_NOT_NULL(r.error);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* ── ORDER BY, DISTINCT and grouping against a reference ───────────
 * These were bubble sorts and linear duplicate/group scans — seconds to
 * minutes on a 30k-row result. The results must stay exactly the old ones: a
 * stable sort of the unsorted rows, first-occurrence DISTINCT, first-seen
 * group order. Each case derives that reference from the engine's own
 * unsorted rows, on a graph built for ties, duplicates and large groups. */

enum { REF_NODES = 400, REF_NAMES = 97 };

static cbm_store_t *setup_reference_store(void) {
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    int64_t ids[REF_NODES];
    for (int i = 0; i < REF_NODES; i++) {
        char name[32];
        char qn[32];
        char file[32];
        snprintf(name, sizeof(name), "fn_%02d", (i * 7) % REF_NAMES); /* repeated names */
        snprintf(qn, sizeof(qn), "test.n%d", i);
        snprintf(file, sizeof(file), "f%02d.c", i % 13);
        cbm_node_t n = {.project = "test",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = file,
                        .start_line = (i * 31) % 50, /* tied lines */
                        .end_line = 60};
        ids[i] = cbm_store_upsert_node(s, &n);
    }
    /* Every node calls both hubs (n0, n1: ~400 callers, 97 distinct names,
     * past the hashed COUNT(DISTINCT) threshold) and one more node. */
    for (int i = 0; i < REF_NODES; i++) {
        int targets[3] = {0, 1, (i * i + 3) % REF_NODES};
        for (int t = 0; t < 3; t++) {
            if (targets[t] != i) {
                cbm_edge_t e = {.project = "test",
                                .source_id = ids[i],
                                .target_id = ids[targets[t]],
                                .type = "CALLS"};
                cbm_store_insert_edge(s, &e);
            }
        }
    }
    return s;
}

typedef int (*ref_cmp_fn)(const cbm_cypher_result_t *r, int a, int b);

/* The reference order: an insertion sort that moves a row before an earlier
 * one only when the earlier one compares greater — stable, like the old
 * bubble sorts. */
static void ref_stable_order(const cbm_cypher_result_t *r, int *order, ref_cmp_fn cmp) {
    for (int i = 0; i < r->row_count; i++) {
        order[i] = i;
    }
    for (int i = 1; i < r->row_count; i++) {
        for (int j = i; j > 0 && cmp(r, order[j - 1], order[j]) > 0; j--) {
            int swap = order[j];
            order[j] = order[j - 1];
            order[j - 1] = swap;
        }
    }
}

/* Columns 0 (name) and 1 (line): line descending, then name ascending. */
static int ref_line_desc_name(const cbm_cypher_result_t *r, int a, int b) {
    long la = strtol(r->rows[a][1], NULL, 10);
    long lb = strtol(r->rows[b][1], NULL, 10);
    int cmp = (lb > la) - (lb < la);
    return cmp != 0 ? cmp : strcmp(r->rows[a][0], r->rows[b][0]);
}

static int ref_all_equal(const cbm_cypher_result_t *r, int a, int b) {
    (void)r;
    (void)a;
    (void)b;
    return 0;
}

/* `sorted` must hold the rows of `unsorted` in the reference order. */
static bool ref_rows_in_order(const cbm_cypher_result_t *sorted,
                              const cbm_cypher_result_t *unsorted, ref_cmp_fn cmp) {
    if (sorted->row_count != unsorted->row_count || sorted->col_count != unsorted->col_count ||
        unsorted->row_count < REF_NODES) {
        return false;
    }
    int order[REF_NODES * 4];
    ref_stable_order(unsorted, order, cmp);
    for (int i = 0; i < sorted->row_count; i++) {
        for (int c = 0; c < sorted->col_count; c++) {
            if (strcmp(sorted->rows[i][c], unsorted->rows[order[i]][c]) != 0) {
                return false;
            }
        }
    }
    return true;
}

static bool ref_query(cbm_store_t *s, const char *query, cbm_cypher_result_t *out) {
    memset(out, 0, sizeof(*out));
    return cbm_cypher_execute(s, query, "test", 0, out) == 0 && !out->truncated;
}

TEST(cypher_order_by_is_the_stable_reference_order) {
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t plain;
    cbm_cypher_result_t sorted;
    ASSERT_TRUE(ref_query(s, "MATCH (f:Function) RETURN f.name, f.start_line", &plain));

    /* RETURN: numeric key descending, ties broken by the next key. */
    ASSERT_TRUE(ref_query(
        s, "MATCH (f:Function) RETURN f.name, f.start_line ORDER BY f.start_line DESC, f.name",
        &sorted));
    ASSERT_TRUE(ref_rows_in_order(&sorted, &plain, ref_line_desc_name));
    cbm_cypher_result_free(&sorted);

    /* WITH: the same keys through a projection. */
    ASSERT_TRUE(ref_query(s,
                          "MATCH (f:Function) WITH f.name AS n, f.start_line AS l "
                          "ORDER BY l DESC, n RETURN n, l",
                          &sorted));
    ASSERT_TRUE(ref_rows_in_order(&sorted, &plain, ref_line_desc_name));
    cbm_cypher_result_free(&sorted);
    cbm_cypher_result_free(&plain);

    /* All keys tied: both sorts keep the unsorted order. */
    ASSERT_TRUE(ref_query(s, "MATCH (f:Function) RETURN f.name, f.label", &plain));
    ASSERT_TRUE(
        ref_query(s, "MATCH (f:Function) RETURN f.name, f.label ORDER BY f.label", &sorted));
    ASSERT_TRUE(ref_rows_in_order(&sorted, &plain, ref_all_equal));
    cbm_cypher_result_free(&sorted);
    ASSERT_TRUE(ref_query(
        s, "MATCH (f:Function) WITH f.name AS n, f.label AS l ORDER BY l RETURN n, l", &sorted));
    ASSERT_TRUE(ref_rows_in_order(&sorted, &plain, ref_all_equal));
    cbm_cypher_result_free(&sorted);
    cbm_cypher_result_free(&plain);
    cbm_store_close(s);
    PASS();
}

/* `got` must be the first occurrence of every value in column 0 of `all`. */
static bool ref_first_occurrences(const cbm_cypher_result_t *got, const cbm_cypher_result_t *all) {
    int kept = 0;
    for (int i = 0; i < all->row_count; i++) {
        bool seen = false;
        for (int j = 0; j < i && !seen; j++) {
            seen = strcmp(all->rows[i][0], all->rows[j][0]) == 0;
        }
        if (seen) {
            continue;
        }
        if (kept >= got->row_count || strcmp(got->rows[kept][0], all->rows[i][0]) != 0) {
            return false;
        }
        kept++;
    }
    return kept == got->row_count;
}

TEST(cypher_distinct_keeps_first_occurrences) {
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t all;
    cbm_cypher_result_t got;
    ASSERT_TRUE(ref_query(s, "MATCH (f:Function) RETURN f.name", &all));
    ASSERT_TRUE(ref_query(s, "MATCH (f:Function) RETURN DISTINCT f.name", &got));
    ASSERT_EQ(got.row_count, REF_NAMES);
    ASSERT_TRUE(ref_first_occurrences(&got, &all));
    cbm_cypher_result_free(&got);
    ASSERT_TRUE(ref_query(s, "MATCH (f:Function) WITH DISTINCT f.name AS n RETURN n", &got));
    ASSERT_EQ(got.row_count, REF_NAMES);
    ASSERT_TRUE(ref_first_occurrences(&got, &all));
    cbm_cypher_result_free(&got);
    cbm_cypher_result_free(&all);
    cbm_store_close(s);
    PASS();
}

/* `got` (column 0 = callee, column 1 = count) must list the callees of
 * `pairs` (column 0 = callee, column 1 = caller name) in first-seen order,
 * each with its caller count — of distinct names when `distinct`. */
static bool ref_groups_match(const cbm_cypher_result_t *got, const cbm_cypher_result_t *pairs,
                             bool distinct) {
    enum { REF_PAIRS_MAX = REF_NODES * 4 };
    if (pairs->row_count > REF_PAIRS_MAX) {
        return false;
    }
    bool first_callee[REF_PAIRS_MAX];
    bool first_pair[REF_PAIRS_MAX];
    for (int k = 0; k < pairs->row_count; k++) {
        first_callee[k] = true;
        first_pair[k] = true;
        for (int m = 0; m < k; m++) {
            if (strcmp(pairs->rows[m][0], pairs->rows[k][0]) == 0) {
                first_callee[k] = false;
                first_pair[k] = first_pair[k] && strcmp(pairs->rows[m][1], pairs->rows[k][1]) != 0;
            }
        }
    }
    int groups = 0;
    for (int i = 0; i < pairs->row_count; i++) {
        if (!first_callee[i]) {
            continue;
        }
        int count = 0;
        for (int k = 0; k < pairs->row_count; k++) {
            if (strcmp(pairs->rows[k][0], pairs->rows[i][0]) == 0) {
                count += !distinct || first_pair[k] ? 1 : 0;
            }
        }
        char want[16];
        snprintf(want, sizeof(want), "%d", count);
        if (groups >= got->row_count || strcmp(got->rows[groups][0], pairs->rows[i][0]) != 0 ||
            strcmp(got->rows[groups][1], want) != 0) {
            return false;
        }
        groups++;
    }
    return groups == got->row_count;
}

TEST(cypher_grouping_keeps_first_seen_groups) {
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t pairs;
    cbm_cypher_result_t got;
    ASSERT_TRUE(ref_query(
        s, "MATCH (a)-[:CALLS]->(b:Function) RETURN b.qualified_name, a.name", &pairs));
    ASSERT_GT(pairs.row_count, REF_NODES * 2);

    ASSERT_TRUE(ref_query(
        s, "MATCH (a)-[:CALLS]->(b:Function) RETURN b.qualified_name, count(a) AS c", &got));
    ASSERT_TRUE(ref_groups_match(&got, &pairs, false));
    cbm_cypher_result_free(&got);

    ASSERT_TRUE(ref_query(s,
                          "MATCH (a)-[:CALLS]->(b:Function) "
                          "RETURN b.qualified_name, count(DISTINCT a.name) AS c",
                          &got));
    ASSERT_TRUE(ref_groups_match(&got, &pairs, true));
    cbm_cypher_result_free(&got);

    ASSERT_TRUE(ref_query(s,
                          "MATCH (a)-[:CALLS]->(b:Function) WITH b.qualified_name AS q, "
                          "count(DISTINCT a.name) AS c RETURN q, c",
                          &got));
    ASSERT_TRUE(ref_groups_match(&got, &pairs, true));
    cbm_cypher_result_free(&got);
    cbm_cypher_result_free(&pairs);
    cbm_store_close(s);
    PASS();
}

/* ── Streamed execution: chunks of start nodes give the single pass ──
 *
 * execute_single runs the start nodes through the pipeline in chunks rather
 * than materialising every binding first (kernel count(*): 18 GB RSS). The
 * chunked run must be indistinguishable from one pass over the whole start
 * set: same rows in the same order, first-seen group order, ORDER BY ties,
 * DISTINCT, LIMIT / max_rows truncation and OPTIONAL fallback rows. Each query
 * runs as one chunk (the reference) and in chunks of 1, 7, 64 and the
 * production default, so chunk boundaries fall inside groups and inside
 * every start node's expansion order. */

static int stream_run(cbm_store_t *s, const char *query, int max_rows, int chunk,
                      cbm_cypher_result_t *out) {
    memset(out, 0, sizeof(*out));
    cbm_cypher_test_set_stream_chunk(chunk);
    int rc = cbm_cypher_execute(s, query, "test", max_rows, out);
    cbm_cypher_test_set_stream_chunk(0);
    return rc;
}

static bool stream_same_str(const char *a, const char *b) {
    return (!a && !b) || (a && b && strcmp(a, b) == 0);
}

static bool stream_results_equal(const cbm_cypher_result_t *a, const cbm_cypher_result_t *b) {
    if (a->col_count != b->col_count || a->row_count != b->row_count ||
        a->truncated != b->truncated || !stream_same_str(a->warning, b->warning) ||
        !stream_same_str(a->error, b->error)) {
        return false;
    }
    for (int c = 0; c < a->col_count; c++) {
        if (strcmp(a->columns[c], b->columns[c]) != 0) {
            return false;
        }
    }
    for (int r = 0; r < a->row_count; r++) {
        for (int c = 0; c < a->col_count; c++) {
            if (strcmp(a->rows[r][c], b->rows[r][c]) != 0) {
                return false;
            }
        }
    }
    return true;
}

/* True when every chunk size reproduces the single-pass result, which is
 * left in *ref for the caller's own checks (caller frees). */
static bool stream_matches_single_pass(cbm_store_t *s, const char *query, int max_rows,
                                       cbm_cypher_result_t *ref) {
    static const int chunks[] = {1, 7, 64, 0 /* production default */};
    int ref_rc = stream_run(s, query, max_rows, INT_MAX, ref);
    bool same = ref_rc == 0;
    for (size_t i = 0; same && i < sizeof(chunks) / sizeof(chunks[0]); i++) {
        cbm_cypher_result_t got;
        int rc = stream_run(s, query, max_rows, chunks[i], &got);
        same = rc == ref_rc && stream_results_equal(ref, &got);
        if (!same) {
            printf("  chunk %d differs from the single pass: %s\n", chunks[i], query);
        }
        cbm_cypher_result_free(&got);
    }
    return same;
}

/* Every pipeline consumer across chunk boundaries: unsorted rows, global and
 * grouped aggregates (groups fed from many chunks), DISTINCT, late WHERE,
 * collect, WITH aggregation and WITH sorting, RETURN * with and without a
 * WITH, the default projection, edge variables and variable-length hops. */
TEST(cypher_stream_chunks_match_single_pass) {
    static const char *const queries[] = {
        "MATCH (a)-[:CALLS]->(b) RETURN a.name, b.qualified_name",
        "MATCH (a)-[:CALLS]->(b) RETURN count(*)",
        "MATCH (a)-[:CALLS]->(b:Function) RETURN b.qualified_name, count(a) AS c ORDER BY c DESC",
        "MATCH (a:Function)-[:CALLS]->(b) RETURN b.name, count(DISTINCT a.name) AS c",
        "MATCH (a)-[:CALLS]->(b) RETURN DISTINCT b.name",
        "MATCH (a)-[:CALLS]->(b) WHERE b.start_line > 20 RETURN a.name, b.name, b.start_line",
        "MATCH (a)-[:CALLS]->(b) RETURN b.name, collect(a.name) AS cs",
        ("MATCH (a:Function)-[:CALLS]->(b) WITH b, count(a) AS c WHERE c > 1 "
         "RETURN b.name, c ORDER BY c DESC LIMIT 20"),
        "MATCH (a)-[:CALLS]->(b) WITH a.name AS n, b.start_line AS l ORDER BY l DESC RETURN n, l",
        "MATCH (a)-[:CALLS]->(b) WITH DISTINCT b.name AS n RETURN n",
        "MATCH (a)-[:CALLS]->(b) RETURN *",
        "MATCH (a)-[:CALLS]->(b) WITH a.name AS n RETURN *",
        "MATCH (a)-[:CALLS]->(b)",
        "MATCH (a)-[r:CALLS]->(b) RETURN type(r), a.name ORDER BY a.name",
        "MATCH (a)-[:CALLS*1..2]->(b) RETURN a.name, b.name",
    };
    cbm_store_t *s = setup_reference_store();
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_cypher_result_t ref;
        ASSERT_TRUE(stream_matches_single_pass(s, queries[i], 0, &ref));
        ASSERT_GT(ref.row_count, 0);
        ASSERT_FALSE(ref.truncated);
        cbm_cypher_result_free(&ref);
    }
    cbm_store_close(s);
    PASS();
}

/* WITH and RETURN must agree on nullable node, edge and property counts,
 * while COUNT(*) still counts the OPTIONAL MATCH fallback row. */
TEST(cypher_with_count_optional_nulls) {
    cbm_store_t *s = setup_cypher_store();
    const char *queries[] = {
        "MATCH (f:Function) OPTIONAL MATCH (x)-[r:CALLS]->(f) "
        "RETURN f.name, count(x), count(r), count(x.name), count(DISTINCT x.name), count(*), "
        "count(x.loop_count), count(x.recursive), count(DISTINCT r.note) ORDER BY f.name",
        "MATCH (f:Function) OPTIONAL MATCH (x)-[r:CALLS]->(f) "
        "WITH f, count(x) AS c, count(r) AS edges, count(x.name) AS names, "
        "count(DISTINCT x.name) AS unique_names, count(*) AS rows, "
        "count(x.loop_count) AS loops, count(x.recursive) AS flags, count(DISTINCT r.note) AS notes "
        "RETURN f.name, c, edges, names, unique_names, rows, loops, flags, notes ORDER BY f.name",
    };
    for (size_t qi = 0; qi < sizeof(queries) / sizeof(queries[0]); qi++) {
        cbm_cypher_result_t r = {0};
        ASSERT_EQ(cbm_cypher_execute(s, queries[qi], "test", 0, &r), 0);
        ASSERT_EQ(r.row_count, 4);
        ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
        for (int row = 0; row < r.row_count; row++) {
            for (int col = 1; col <= 4; col++) {
                ASSERT_STR_EQ(r.rows[row][col], row == 0 ? "0" : "1");
            }
            ASSERT_STR_EQ(r.rows[row][5], "1");
            const char *present = strcmp(r.rows[row][0], "SubmitOrder") == 0 ? "1" : "0";
            ASSERT_STR_EQ(r.rows[row][6], present);
            ASSERT_STR_EQ(r.rows[row][7], present);
            ASSERT_STR_EQ(r.rows[row][8], present);
        }
        cbm_cypher_result_free(&r);
    }
    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_count_zero_callers) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    ASSERT_EQ(cbm_cypher_execute(s,
                                 "MATCH (f:Function) OPTIONAL MATCH (x)-[:CALLS]->(f) "
                                 "WITH f, count(x) AS c WHERE c = 0 RETURN f.name, c",
                                 "test", 0, &r),
              0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "HandleOrder");
    ASSERT_STR_EQ(r.rows[0][1], "0");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

TEST(cypher_with_count_global_optional_null) {
    cbm_store_t *s = setup_cypher_store();
    cbm_cypher_result_t r = {0};
    ASSERT_EQ(
        cbm_cypher_execute(s,
                           "MATCH (f:Function) WHERE f.name = 'HandleOrder' "
                           "OPTIONAL MATCH (x)-[:CALLS]->(f) WITH count(x) AS c, count(*) AS rows "
                           "RETURN c, rows",
                           "test", 0, &r),
        0);
    ASSERT_EQ(r.row_count, 1);
    ASSERT_STR_EQ(r.rows[0][0], "0");
    ASSERT_STR_EQ(r.rows[0][1], "1");
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* OPTIONAL fallback rows (a start node with no match keeps its row, target
 * unbound) sit between the expanded rows of their neighbours in every chunk
 * layout; the multi-pattern form keeps its single pass. */
TEST(cypher_stream_optional_across_chunks) {
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t ref;
    ASSERT_TRUE(stream_matches_single_pass(
        s, "OPTIONAL MATCH (a)<-[:CALLS]-(b) RETURN a.name, b.name", 0, &ref));
    int fallback = 0;
    for (int r = 0; r < ref.row_count; r++) {
        fallback += ref.rows[r][1][0] == '\0' ? 1 : 0;
    }
    ASSERT_GT(fallback, 0);             /* uncalled nodes keep a row */
    ASSERT_GT(ref.row_count, fallback); /* and called nodes expand */
    cbm_cypher_result_free(&ref);

    ASSERT_TRUE(stream_matches_single_pass(
        s, "OPTIONAL MATCH (a)<-[:CALLS]-(b) RETURN a.qualified_name, count(b) AS c", 0, &ref));
    ASSERT_EQ(ref.row_count, REF_NODES);
    cbm_cypher_result_free(&ref);

    ASSERT_TRUE(stream_matches_single_pass(
        s, "MATCH (a:Function) OPTIONAL MATCH (a)<-[:CALLS]-(b) RETURN a.name, count(b)", 0, &ref));
    ASSERT_GT(ref.row_count, 0);
    cbm_cypher_result_free(&ref);
    cbm_store_close(s);
    PASS();
}

/* A LIMIT or the max_rows budget fills up in one chunk while later chunks
 * still arrive: they must add nothing, and truncation is reported exactly
 * when the single pass reports it (engine budget yes, explicit LIMIT no). */
TEST(cypher_stream_limit_and_max_rows_across_chunks) {
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t ref;
    ASSERT_TRUE(stream_matches_single_pass(
        s, "MATCH (a)-[:CALLS]->(b) RETURN a.name, b.name LIMIT 25", 0, &ref));
    ASSERT_EQ(ref.row_count, 25);
    ASSERT_FALSE(ref.truncated);
    cbm_cypher_result_free(&ref);

    ASSERT_TRUE(stream_matches_single_pass(
        s, "MATCH (a)-[:CALLS]->(b) RETURN DISTINCT b.name LIMIT 30", 0, &ref));
    ASSERT_EQ(ref.row_count, 30);
    cbm_cypher_result_free(&ref);

    ASSERT_TRUE(stream_matches_single_pass(
        s, "MATCH (a)-[:CALLS]->(b) RETURN a.name, b.name SKIP 5 LIMIT 10", 0, &ref));
    ASSERT_EQ(ref.row_count, 10);
    cbm_cypher_result_free(&ref);

    static const char *const budgeted[] = {
        "MATCH (a)-[:CALLS]->(b) RETURN a.name, b.name",
        "MATCH (a)-[:CALLS]->(b) RETURN a.name, b.name ORDER BY b.name",
        "MATCH (a)-[:CALLS]->(b) RETURN *",
        "MATCH (a)-[:CALLS]->(b)",
    };
    for (size_t i = 0; i < sizeof(budgeted) / sizeof(budgeted[0]); i++) {
        ASSERT_TRUE(stream_matches_single_pass(s, budgeted[i], 30, &ref));
        ASSERT_EQ(ref.row_count, 30);
        ASSERT_TRUE(ref.truncated);
        cbm_cypher_result_free(&ref);
    }
    cbm_store_close(s);
    PASS();
}

/* A start-node scan that fails part-way fails the whole query: the rows read
 * before the failure must not answer it as if they were all of them. Pages
 * hold 7 rows at chunk 7; the store seam fails a page after earlier pages
 * delivered rows (the all-nodes scan's first page is its empty NULL
 * file_path pass, hence one more page before the fault). */
TEST(cypher_stream_scan_failure_fails_query) {
    static const struct {
        const char *query;
        int pages_before_fault;
    } cases[] = {
        {"MATCH (a:Function)-[:CALLS]->(b) RETURN a.name, b.name", 1},
        {"MATCH (a:Function)-[:CALLS]->(b) RETURN count(*)", 1},
        {"MATCH (n) RETURN n.name", 2},
    };
    cbm_store_t *s = setup_reference_store();
    cbm_cypher_result_t r;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        ASSERT_EQ(stream_run(s, cases[i].query, 0, 7, &r), 0);
        ASSERT_GT(r.row_count, 0);
        cbm_cypher_result_free(&r);

        cbm_store_node_scan_test_fail_page_after(cases[i].pages_before_fault);
        int rc = stream_run(s, cases[i].query, 0, 7, &r);
        cbm_store_node_scan_test_fail_page_after(-1);
        ASSERT_TRUE(rc != 0);
        ASSERT_NOT_NULL(r.error);
        ASSERT_TRUE(strstr(r.error, "reading the graph failed") != NULL);
        ASSERT_TRUE(strstr(r.error, "injected page failure") != NULL);
        ASSERT_EQ(r.row_count, 0);
        cbm_cypher_result_free(&r);
    }
    /* The failure does not outlive its query. */
    ASSERT_EQ(stream_run(s, cases[0].query, 0, 7, &r), 0);
    ASSERT_GT(r.row_count, 0);
    ASSERT_NULL(r.error);
    cbm_cypher_result_free(&r);
    cbm_store_close(s);
    PASS();
}

/* The production chunk boundary itself: a start set of 2.5 chunks, a ring of
 * calls plus five hubs whose caller groups straddle both boundaries. */
TEST(cypher_stream_default_chunk_boundary) {
    enum { STREAM_NODES = 2600, STREAM_HUBS = 5 };
    cbm_store_t *s = cbm_store_open_memory();
    cbm_store_upsert_project(s, "test", "/tmp/test");
    static int64_t ids[STREAM_NODES];
    for (int i = 0; i < STREAM_NODES; i++) {
        char name[32];
        char qn[32];
        snprintf(name, sizeof(name), "fn_%d", i % 211);
        snprintf(qn, sizeof(qn), "test.s%d", i);
        cbm_node_t n = {.project = "test",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "ring.c",
                        .start_line = i % 37};
        ids[i] = cbm_store_upsert_node(s, &n);
    }
    for (int i = 0; i < STREAM_NODES; i++) {
        cbm_edge_t ring = {.project = "test",
                           .source_id = ids[i],
                           .target_id = ids[(i + 1) % STREAM_NODES],
                           .type = "CALLS"};
        cbm_edge_t hub = {.project = "test",
                          .source_id = ids[i],
                          .target_id = ids[i % STREAM_HUBS],
                          .type = "CALLS"};
        cbm_store_insert_edge(s, &ring);
        if (i >= STREAM_HUBS) { /* no hub self-loops */
            cbm_store_insert_edge(s, &hub);
        }
    }
    static const char *const queries[] = {
        "MATCH (a)-[:CALLS]->(b) RETURN count(*)",
        "MATCH (a)-[:CALLS]->(b) RETURN a.qualified_name, b.qualified_name",
        "MATCH (a:Function)-[:CALLS]->(b) RETURN b.qualified_name, count(a) AS c ORDER BY c DESC",
        "MATCH (a)-[:CALLS]->(b) WITH b.name AS n, count(DISTINCT a.name) AS c RETURN n, c",
        "MATCH (a)-[:CALLS]->(b) RETURN DISTINCT b.name LIMIT 300",
    };
    for (size_t i = 0; i < sizeof(queries) / sizeof(queries[0]); i++) {
        cbm_cypher_result_t ref;
        ASSERT_TRUE(stream_matches_single_pass(s, queries[i], 0, &ref));
        ASSERT_GT(ref.row_count, 0);
        cbm_cypher_result_free(&ref);
    }
    cbm_cypher_result_t ref;
    ASSERT_TRUE(stream_matches_single_pass(s, queries[0], 0, &ref));
    ASSERT_STR_EQ(ref.rows[0][0], "5195"); /* 2600 ring + 2595 hub edges */
    cbm_cypher_result_free(&ref);
    cbm_store_close(s);
    PASS();
}

/* ══════════════════════════════════════════════════════════════════ */

SUITE(cypher) {
    /* Lexer */
    RUN_TEST(cypher_lex_simple_match);
    RUN_TEST(cypher_lex_relationship);
    RUN_TEST(cypher_lex_string_literal);
    RUN_TEST(cypher_lex_single_quote_string);
    RUN_TEST(cypher_lex_string_overflow);
    RUN_TEST(cypher_lex_number);
    RUN_TEST(cypher_lex_operators);
    RUN_TEST(cypher_lex_keywords_case_insensitive);
    RUN_TEST(cypher_lex_pipe_and_star);
    RUN_TEST(cypher_lex_full_query);
    /* Parser */
    RUN_TEST(cypher_parse_simple_node);
    RUN_TEST(cypher_parse_rejects_trailing_tokens);
    RUN_TEST(cypher_parse_rejects_match_after_with);
    RUN_TEST(cypher_parse_accepts_single_with_clause);
    RUN_TEST(cypher_parse_relationship_outbound);
    RUN_TEST(cypher_parse_relationship_inbound);
    RUN_TEST(cypher_parse_relationship_any);
    RUN_TEST(cypher_parse_variable_length);
    RUN_TEST(cypher_parse_variable_length_unbounded);
    RUN_TEST(cypher_parse_multiple_edge_types);
    RUN_TEST(cypher_parse_where_clause);
    RUN_TEST(cypher_parse_where_regex);
    RUN_TEST(cypher_parse_where_and);
    RUN_TEST(cypher_parse_return_simple);
    RUN_TEST(cypher_parse_return_count);
    RUN_TEST(cypher_parse_return_order_limit);
    RUN_TEST(cypher_parse_multikey_order_by_issue1334);
    RUN_TEST(cypher_parse_order_by_over_cap_rejected_issue1334);
    RUN_TEST(cypher_parse_nonnumeric_limit_rejected_issue1994);
    RUN_TEST(cypher_parse_nonnumeric_skip_rejected_issue1994);
    RUN_TEST(cypher_parse_word_limit_operand_rejected_issue1994);
    RUN_TEST(cypher_parse_numeric_skip_limit_still_accepted);
    RUN_TEST(cypher_parse_return_distinct);
    RUN_TEST(cypher_parse_inline_props);
    RUN_TEST(cypher_parse_error);
    RUN_TEST(cypher_parse_error_frees_partial_pattern);
    /* Execution */
    RUN_TEST(cypher_exec_deadline_aborts_runaway_query_issue601);
    RUN_TEST(cypher_exec_deadline_expires_at_positive_budget_boundary);
    RUN_TEST(cypher_exec_deadline_allows_normal_query_issue601);
    RUN_TEST(cypher_deep_nesting_rejected_not_crash);
    RUN_TEST(cypher_exec_match_all_functions);
    RUN_TEST(cypher_exec_optional_empty_label_no_overflow);
    RUN_TEST(cypher_exec_optional_empty_label_rel_no_overflow);
    RUN_TEST(cypher_cross_join_alloc_rejects_overflow);
    RUN_TEST(cypher_exec_optional_rel_saturated_no_overflow);
    RUN_TEST(cypher_exec_optional_saturated_does_not_fabricate_no_match);
    RUN_TEST(cypher_exec_optional_rel_leaf_fallback_survives);
    RUN_TEST(cypher_exec_bound_terminal_optional_fallback_survives);
    RUN_TEST(cypher_exec_bound_terminal_saturation_no_false_deadcode);
    RUN_TEST(cypher_issue240_labels_function);
    RUN_TEST(cypher_issue237_distinct_order_limit);
    RUN_TEST(cypher_issue873_distinct_order_limit_dedupes_before_limit);
    RUN_TEST(cypher_issue873_distinct_limit_dedupes_before_limit);
    RUN_TEST(cypher_issue873_distinct_order_skip_limit_dedupes_before_skip);
    RUN_TEST(cypher_issue252_tointeger);
    RUN_TEST(cypher_issue305_count_star_alias);
    RUN_TEST(cypher_count_star_empty_input_returns_zero);
    RUN_TEST(cypher_exec_where_eq);
    RUN_TEST(cypher_exec_unlabeled_where_beyond_result_limit_issue1196);
    RUN_TEST(cypher_exec_aggregate_sees_all_edges_beyond_expansion_cap_issue1196);
    RUN_TEST(cypher_return_distinct_counts_distinct_rows_against_cap_issue1364);
    RUN_TEST(cypher_exec_varlength_path_semantics_issue797);
    RUN_TEST(cypher_exec_where_coalesce_issue874);
    RUN_TEST(cypher_exec_where_regex);
    RUN_TEST(cypher_exec_where_regex_oversized_pattern_matches_nothing);
    RUN_TEST(cypher_exec_where_regex_invalid_pattern_is_reported_issue3022);
    RUN_TEST(cypher_exec_where_contains);
    RUN_TEST(cypher_exec_where_starts_with);
    RUN_TEST(cypher_exec_return_properties);
    RUN_TEST(cypher_func_labels);
    RUN_TEST(cypher_func_type);
    RUN_TEST(cypher_func_id);
    RUN_TEST(cypher_func_keys);
    RUN_TEST(cypher_func_properties);
    RUN_TEST(cypher_func_tointeger_tofloat);
    RUN_TEST(cypher_func_size_reverse);
    RUN_TEST(cypher_func_utf8_strings);
    RUN_TEST(cypher_func_multiarg);
    RUN_TEST(cypher_issue874_where_coalesce_numeric);
    RUN_TEST(cypher_issue874_where_coalesce_string);
    RUN_TEST(cypher_where_scalar_functions_filter_rows);
    RUN_TEST(cypher_issue874_where_coalesce_not_and);
    RUN_TEST(cypher_issue874_where_substring);
    RUN_TEST(cypher_issue874_where_unsupported_func_error);
    RUN_TEST(cypher_multi_prop_projection_no_alias);
    RUN_TEST(cypher_exists_no_callers);
    RUN_TEST(cypher_skill_dead_code_recipe_excludes_referenced_callbacks);
    RUN_TEST(cypher_where_refuses_a_variable_no_match_or_with_binds);
    RUN_TEST(cypher_with_aggregate_over_no_rows_reports_the_empty_group);
    RUN_TEST(cypher_order_by_an_unreturned_expression_sorts_or_is_refused);
    RUN_TEST(cypher_exists_has_outgoing_calls);
    RUN_TEST(cypher_exists_match_form_and_bare_pattern_read_as_the_braced_form);
    RUN_TEST(cypher_exists_bare_and_match_forms_refuse_what_a_single_hop_check_drops);
    RUN_TEST(cypher_exists_braced_form_allows_unbound_pattern_variables_and_tests_the_anchor_label);
    RUN_TEST(cypher_exec_calls_relationship);
    RUN_TEST(cypher_exec_calls_with_where);
    RUN_TEST(cypher_exec_inbound);
    RUN_TEST(cypher_exec_count);
    RUN_TEST(cypher_exec_optional_bound_terminal_count_ignores_unbound);
    RUN_TEST(cypher_exec_limit);
    RUN_TEST(cypher_exec_order_by);
    RUN_TEST(cypher_exec_variable_length);
    RUN_TEST(cypher_exec_variable_length_repeated_node_var_unifies);
    RUN_TEST(cypher_exec_var_length_explicit_bound_capped);
    RUN_TEST(cypher_exec_var_length_no_reuse_self_loop);
    RUN_TEST(cypher_exec_var_length_truncation_surfaces_warning);
    RUN_TEST(cypher_exec_defines_edge);
    RUN_TEST(cypher_exec_no_results);
    RUN_TEST(cypher_exec_where_numeric);
    /* Go test ports */
    RUN_TEST(cypher_exec_distinct);
    RUN_TEST(cypher_exec_with_distinct_issue238);
    RUN_TEST(cypher_exec_where_label_test_issue241);
    RUN_TEST(cypher_exec_label_alternation_issue242);
    RUN_TEST(cypher_exec_count_distinct_issue239);
    RUN_TEST(cypher_exec_unsupported_func_errors_issue373);
    RUN_TEST(cypher_rejects_projection_of_dropped_with_var_issue1919);
    RUN_TEST(cypher_with_stages_run_in_order_and_carry_only_what_they_project);
    RUN_TEST(cypher_optional_match_target_still_allowed_issue1919);
    RUN_TEST(cypher_with_alias_stays_in_scope_issue1919);
    RUN_TEST(cypher_exec_unknown_func_return_errors);
    RUN_TEST(cypher_exec_inline_props);
    RUN_TEST(cypher_parse_where_starts_with);
    RUN_TEST(cypher_parse_where_contains);
    RUN_TEST(cypher_parse_where_numeric);
    /* Edge property tests (ported from cypher_test.go Feature 2) */
    RUN_TEST(cypher_edge_prop_access);
    RUN_TEST(cypher_edge_prop_storage_is_per_thread);
    RUN_TEST(cypher_edge_prop_in_where);
    RUN_TEST(cypher_edge_type_prop);
    RUN_TEST(cypher_edge_filter_contains);
    RUN_TEST(cypher_edge_filter_numeric_gte);
    RUN_TEST(cypher_bare_edge_return_exposes_properties_json);
    RUN_TEST(cypher_edge_return_without_filter);
    RUN_TEST(cypher_edge_filter_equals);
    RUN_TEST(cypher_edge_filter_starts_with);
    RUN_TEST(cypher_edge_combined_node_and_edge_filter);
    RUN_TEST(cypher_edge_filter_no_match);
    RUN_TEST(cypher_edge_filter_numeric_lt);
    RUN_TEST(cypher_edge_filter_regex);
    RUN_TEST(cypher_edge_builtin_type_filter);
    RUN_TEST(cypher_apply_limit);
    RUN_TEST(cypher_result_reports_max_rows_saturation);
    RUN_TEST(cypher_result_unlabeled_scan_is_exhaustive_before_aggregation);
    RUN_TEST(cypher_result_reports_variable_length_candidate_saturation);
    /* Phase 1: Simple operators */
    RUN_TEST(cypher_lex_neq_operators);
    RUN_TEST(cypher_lex_ends_keyword);
    RUN_TEST(cypher_lex_in_is_null);
    RUN_TEST(cypher_exec_where_neq);
    RUN_TEST(cypher_exec_where_neq_bang);
    RUN_TEST(cypher_exec_where_ends_with);
    RUN_TEST(cypher_exec_where_not);
    RUN_TEST(cypher_exec_where_not_on_relationship_target);
    RUN_TEST(cypher_exec_where_mixed_alias_and);
    RUN_TEST(cypher_exec_where_mixed_alias_or);
    RUN_TEST(cypher_exec_where_mixed_alias_xor);
    RUN_TEST(cypher_exec_where_not_target_node);
    RUN_TEST(cypher_exec_where_not_target_relationship);
    RUN_TEST(cypher_exec_where_not_source_node);
    RUN_TEST(cypher_exec_where_not_target_node_count);
    RUN_TEST(cypher_exec_where_func_arg_on_unbound_target);
    RUN_TEST(cypher_issue2591_parse_where_property_rhs);
    RUN_TEST(cypher_issue2591_where_property_eq_and_neq);
    RUN_TEST(cypher_issue2591_where_property_after_with);
    RUN_TEST(cypher_issue2591_where_property_rhs_unbound_in_early_pass);
    RUN_TEST(cypher_issue2591_where_property_numeric);
    RUN_TEST(cypher_issue2591_where_property_missing_is_null);
    RUN_TEST(cypher_issue2591_where_function_rhs_unsupported);
    RUN_TEST(cypher_exec_where_in);
    RUN_TEST(cypher_exec_where_not_in);
    RUN_TEST(cypher_exec_where_is_null);
    RUN_TEST(cypher_exec_where_is_not_null);
    RUN_TEST(cypher_exec_optional_where_unbound_target);
    RUN_TEST(cypher_exec_optional_where_null_is_not_negated_to_true);
    RUN_TEST(cypher_with_keeps_a_missing_target_missing);
    RUN_TEST(cypher_match_from_a_missing_node);
    RUN_TEST(cypher_nodes_without_a_name_are_their_own);
    RUN_TEST(cypher_long_values_end_on_a_whole_character);
    RUN_TEST(cypher_exec_rejects_reading_the_relationship_of_a_path);
    RUN_TEST(cypher_exec_return_star);
    RUN_TEST(cypher_return_star_dedups_repeated_pattern_var);
    RUN_TEST(cypher_return_star_after_with_names_aliases);
    RUN_TEST(cypher_wide_with_refused_not_truncated);
    RUN_TEST(cypher_wide_pattern_refused);
    RUN_TEST(cypher_wide_edge_pattern_refused);
    RUN_TEST(cypher_unnamed_node_takes_a_slot);
    RUN_TEST(cypher_scope_check_survives_wide_pattern);
    RUN_TEST(cypher_parse_neq);
    RUN_TEST(cypher_parse_in);
    RUN_TEST(cypher_parse_is_null);
    /* Phase 2: Expression tree */
    RUN_TEST(cypher_exec_where_or);
    RUN_TEST(cypher_exec_where_complex_bool);
    RUN_TEST(cypher_exec_where_xor);
    RUN_TEST(cypher_exec_where_not_prefix);
    RUN_TEST(cypher_parse_expr_tree_and_or);
    RUN_TEST(cypher_parse_expr_tree_nested);
    /* Phase 3: Unsupported keyword errors */
    RUN_TEST(cypher_error_create);
    RUN_TEST(cypher_error_delete);
    RUN_TEST(cypher_error_set);
    RUN_TEST(cypher_error_merge);
    RUN_TEST(cypher_error_call);
    /* Phase 4: SKIP + aggregation */
    RUN_TEST(cypher_exec_skip);
    RUN_TEST(cypher_exec_skip_limit);
    RUN_TEST(cypher_exec_multikey_order_by_keeps_limit_issue1334);
    RUN_TEST(cypher_exec_multikey_order_by_tiebreak_issue1334);
    RUN_TEST(cypher_exec_with_multikey_order_by_keeps_limit_issue1334);
    RUN_TEST(cypher_exec_sum);
    RUN_TEST(cypher_exec_avg);
    RUN_TEST(cypher_exec_min);
    RUN_TEST(cypher_exec_max);
    RUN_TEST(cypher_exec_collect);
    RUN_TEST(cypher_exec_count_star);
    RUN_TEST(cypher_issue1111_return_type_count_group);
    RUN_TEST(cypher_parse_skip);
    RUN_TEST(cypher_parse_sum_avg);
    RUN_TEST(cypher_parse_collect);
    /* Phase 5: String functions + CASE */
    RUN_TEST(cypher_exec_tolower);
    RUN_TEST(cypher_exec_toupper);
    RUN_TEST(cypher_exec_tostring);
    RUN_TEST(cypher_exec_case);
    RUN_TEST(cypher_parse_tolower);
    RUN_TEST(cypher_parse_case);
    /* Phase 6: WITH clause */
    RUN_TEST(cypher_exec_with_rename);
    RUN_TEST(cypher_issue2208_with_agg_carried_node_props);
    RUN_TEST(cypher_issue2208_with_agg_groups_by_node_identity);
    RUN_TEST(cypher_issue2208_with_simple_carried_node_props);
    RUN_TEST(cypher_with_distinct_nodes_keep_identity);
    RUN_TEST(cypher_with_distinct_counts_a_missing_target_once);
    RUN_TEST(cypher_with_distinct_scalar_boundaries);
    RUN_TEST(cypher_with_distinct_long_scalars);
    RUN_TEST(cypher_exec_with_count);
    RUN_TEST(cypher_issue1111_with_type_count_group);
    RUN_TEST(cypher_issue1111_with_scalar_func_alias_no_node_leak);
    RUN_TEST(cypher_exec_with_node_groupvar_prop);
    RUN_TEST(cypher_exec_with_where);
    RUN_TEST(cypher_exec_with_orderby_limit);
    RUN_TEST(cypher_parse_with);
    RUN_TEST(cypher_parse_with_where);
    /* Phase 7: OPTIONAL MATCH + multiple MATCH */
    RUN_TEST(cypher_exec_optional_match_no_result);
    RUN_TEST(cypher_exec_optional_match_has_result);
    RUN_TEST(cypher_exec_multi_match);
    RUN_TEST(cypher_parse_optional_match);
    RUN_TEST(cypher_parse_multi_match);
    /* Phase 8: UNION */
    RUN_TEST(cypher_exec_union);
    RUN_TEST(cypher_exec_union_all);
    RUN_TEST(cypher_parse_union);
    /* Phase 9: UNWIND */
    RUN_TEST(cypher_exec_rejects_unwind);
    RUN_TEST(cypher_parse_unwind_oversized_literal_no_overflow);
    RUN_TEST(cypher_parse_unwind_many_elements_no_overflow);
    RUN_TEST(cypher_wide_return_projection_bounded);
    /* Composite property projection (arrays/objects, escaped quotes) */
    RUN_TEST(cypher_exec_prop_array_with_internal_commas);
    RUN_TEST(cypher_exec_prop_string_with_escaped_quote);
    RUN_TEST(cypher_single_hop_seeds_from_selective_far_node);
    RUN_TEST(cypher_exec_max_rows_above_ceiling_is_clamped);
    /* Long operator chains and many UNION branches */
    RUN_TEST(cypher_long_or_chain_evaluates);
    RUN_TEST(cypher_long_and_chain_evaluates);
    RUN_TEST(cypher_mixed_chain_matches_nested_form);
    RUN_TEST(cypher_chain_with_unbound_alias_keeps_seed);
    RUN_TEST(cypher_many_union_branches);
    RUN_TEST(cypher_fifty_union_branches);
    RUN_TEST(cypher_order_by_is_the_stable_reference_order);
    RUN_TEST(cypher_distinct_keeps_first_occurrences);
    RUN_TEST(cypher_grouping_keeps_first_seen_groups);
    /* Streamed execution: chunked start set == single pass */
    RUN_TEST(cypher_stream_chunks_match_single_pass);
    RUN_TEST(cypher_with_count_optional_nulls);
    RUN_TEST(cypher_with_count_zero_callers);
    RUN_TEST(cypher_with_count_global_optional_null);
    RUN_TEST(cypher_stream_optional_across_chunks);
    RUN_TEST(cypher_stream_limit_and_max_rows_across_chunks);
    RUN_TEST(cypher_stream_default_chunk_boundary);
    RUN_TEST(cypher_stream_scan_failure_fails_query);
}
