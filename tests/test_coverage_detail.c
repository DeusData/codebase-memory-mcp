/*
 * test_coverage_detail.c: the compact stored form of `unresolved_calls`
 * coverage rows (store/coverage_detail.h).
 *
 * Every test compares against the documented text written the way the
 * producer wrote it before the compact form existed: one object per site,
 * keys in the same order, through cbm_json_write_text. Readers must see that
 * text byte for byte, whichever form a row is stored in.
 */
#include "test_framework.h"

#include <foundation/json_writer.h>
#include <store/coverage_detail.h>
#include <store/store.h>
#include <yyjson/yyjson.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    const char *caller;
    const char *leaf;
    uint32_t start;
    uint32_t end;
    uint32_t origin;
    const char *reason;
    int line;
    const char *candidate;
    bool marker;
} cd_site_t;

/* The documented text, built exactly as the producer built it before. */
static char *cd_documented(const cd_site_t *sites, int count) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *array = yyjson_mut_arr(doc);
    yyjson_mut_doc_set_root(doc, array);
    for (int i = 0; i < count; i++) {
        const cd_site_t *s = &sites[i];
        yyjson_mut_val *obj = yyjson_mut_obj(doc);
        if (s->marker) {
            yyjson_mut_obj_add_bool(doc, obj, "truncated", true);
        } else {
            yyjson_mut_obj_add_strcpy(doc, obj, "caller", s->caller);
            yyjson_mut_obj_add_strcpy(doc, obj, "leaf", s->leaf);
            yyjson_mut_obj_add_uint(doc, obj, "start_byte", s->start);
            yyjson_mut_obj_add_uint(doc, obj, "end_byte", s->end);
            yyjson_mut_obj_add_uint(doc, obj, "source_origin", s->origin);
            yyjson_mut_obj_add_strcpy(doc, obj, "reason", s->reason);
            if (s->line > 0) {
                yyjson_mut_obj_add_int(doc, obj, "line", s->line);
            }
            if (s->candidate) {
                yyjson_mut_obj_add_strcpy(doc, obj, "candidate", s->candidate);
            }
        }
        yyjson_mut_arr_add_val(array, obj);
    }
    char *text = cbm_json_write_text(doc, NULL, NULL);
    yyjson_mut_doc_free(doc);
    return text;
}

/* The compact form the producer writes now. */
static char *cd_compact(const cd_site_t *sites, int count, bool *escaped) {
    cbm_unresolved_detail_t *d = cbm_unresolved_detail_new(CBM_MEM_CLASS_OTHER);
    if (!d) {
        return NULL;
    }
    bool ok = true;
    for (int i = 0; ok && i < count; i++) {
        const cd_site_t *s = &sites[i];
        ok = s->marker
                 ? cbm_unresolved_detail_add_truncated(d)
                 : cbm_unresolved_detail_add_site(d, s->caller, s->leaf, s->start, s->end,
                                                  s->origin, s->reason, s->line, s->candidate);
    }
    char *text = ok ? cbm_unresolved_detail_write(d, NULL, escaped) : NULL;
    cbm_unresolved_detail_free(d);
    return text;
}

/* Compact -> documented equals the reference; returns 0 on success. */
static int cd_round_trip(const cd_site_t *sites, int count, bool want_escaped) {
    char *reference = cd_documented(sites, count);
    bool escaped = !want_escaped;
    char *compact = cd_compact(sites, count, &escaped);
    char *text = compact ? cbm_unresolved_detail_text(compact, CBM_MEM_CLASS_OTHER, NULL) : NULL;
    int rc = 0;
    if (!reference || !compact || !text || escaped != want_escaped ||
        strcmp(text, reference) != 0) {
        printf("\n  reference: %s\n  compact:   %s\n  rebuilt:   %s\n  escaped=%d\n",
               reference ? reference : "(null)", compact ? compact : "(null)",
               text ? text : "(null)", (int)escaped);
        rc = 1;
    }
    free(reference);
    cbm_free(CBM_MEM_CLASS_OTHER, compact);
    cbm_free(CBM_MEM_CLASS_OTHER, text);
    return rc;
}

TEST(coverage_detail_rebuilds_documented_text) {
    const char *module = "proj.packages.core.test.adapter.spec";
    const cd_site_t sites[] = {
        {module, "describe", 10, 400, 0, "func_not_in_registry", 3, NULL, false},
        {module, "beforeEach", 40, 90, 0, "func_not_in_registry", 4, NULL, false},
        {"proj.packages.core.Adapter.run", "send", 120, 140, 0, "method_not_in_registry", 0,
         "proj.port.Port.send", false},
        {module, "expect", 200, 230, 1, "func_not_in_registry", 12, "", false},
        {"proj.packages.core.Adapter.run", "close", 300, 310, 0, "unresolved", 0, NULL, false},
        {.marker = true},
    };
    ASSERT_EQ(cd_round_trip(sites, (int)(sizeof(sites) / sizeof(sites[0])), false), 0);
    /* One site, and a row that is only the marker. */
    ASSERT_EQ(cd_round_trip(sites, 1, false), 0);
    ASSERT_EQ(cd_round_trip(&sites[5], 1, false), 0);
    PASS();
}

TEST(coverage_detail_keeps_escapes_and_unicode) {
    const cd_site_t sites[] = {
        {"m.\"quoted\"\\path", "a\nb\tc\x01", 1, 2, 0, "why \"so\" / here", 1, "k\\v", false},
        {"m.caf\xc3\xa9", "\xe6\xbc\xa2\xf0\x9f\x98\x80", 3, 4, 0, "sep\xe2\x80\xa8line", 2, NULL,
         false},
    };
    ASSERT_EQ(cd_round_trip(sites, 2, false), 0);
    PASS();
}

/* A string that is not UTF-8 makes the writer escape every non-ASCII
 * character of the whole row; the rebuilt text must do the same. */
TEST(coverage_detail_invalid_utf8_rebuilds_escaped_text) {
    const cd_site_t sites[] = {
        {"m.caf\xc3\xa9", "ok", 1, 2, 0, "func_not_in_registry", 1, NULL, false},
        {"m.run", "caf\xe9", 3, 4, 0, "method_not_in_registry", 0, "\xff\xfe", false},
        {.marker = true},
    };
    ASSERT_EQ(cd_round_trip(sites, 3, true), 0);
    PASS();
}

/* The point of the form: a file's sites share its callers. */
TEST(coverage_detail_shares_callers_and_reasons) {
    enum { SITES = 200 };
    cd_site_t sites[SITES];
    const char *module = "Users-someone-workspace-checkouts-monorepo-app.packages.platform-server."
                         "test.adapters.server-adapter.spec";
    for (int i = 0; i < SITES; i++) {
        sites[i] = (cd_site_t){module,
                               i % 2 ? "expect" : "it",
                               (uint32_t)(i * 40),
                               (uint32_t)(i * 40 + 30),
                               0,
                               "func_not_in_registry",
                               i + 1,
                               NULL,
                               false};
    }
    ASSERT_EQ(cd_round_trip(sites, SITES, false), 0);
    char *reference = cd_documented(sites, SITES);
    char *compact = cd_compact(sites, SITES, NULL);
    ASSERT_NOT_NULL(reference);
    ASSERT_NOT_NULL(compact);
    ASSERT_TRUE(strlen(compact) * 5 < strlen(reference));
    free(reference);
    cbm_free(CBM_MEM_CLASS_OTHER, compact);
    PASS();
}

/* A row an older build wrote is the documented text already; anything that
 * is not a well-formed compact row is left to the caller as stored. The first
 * compact row is well formed; each one after it breaks one rule. */
#define CD_HEAD \
    "[{\"v\":2,\"callers\":[\"m\"],\"reasons\":[\"r\"],\"leaves\":[\"g\"],\"candidates\":[\"k\"]}"
TEST(coverage_detail_other_rows_are_not_rebuilt) {
    char *well_formed = cbm_unresolved_detail_text(CD_HEAD ",[0,0,1,2,0,0,0],[0,0,3,4,0,0,5,0]]",
                                                   CBM_MEM_CLASS_OTHER, NULL);
    ASSERT_NOT_NULL(well_formed);
    ASSERT_STR_EQ(well_formed,
                  "[{\"caller\":\"m\",\"leaf\":\"g\",\"start_byte\":1,\"end_byte\":2,"
                  "\"source_origin\":0,\"reason\":\"r\"},"
                  "{\"caller\":\"m\",\"leaf\":\"g\",\"start_byte\":3,\"end_byte\":4,"
                  "\"source_origin\":0,\"reason\":\"r\",\"line\":5,\"candidate\":\"k\"}]");
    cbm_free(CBM_MEM_CLASS_OTHER, well_formed);
    const char *rows[] = {
        ("[{\"caller\":\"m.f\",\"leaf\":\"g\",\"start_byte\":1,\"end_byte\":2,"
         "\"source_origin\":0,\"reason\":\"unresolved\"}]"),
        "[{\"truncated\":true}]",
        ("[{\"v\":3,\"callers\":[\"m\"],\"reasons\":[\"r\"],\"leaves\":[\"g\"],"
         "\"candidates\":[]},[0,0,1,2,0,0,0]]"),
        CD_HEAD ",[1,0,1,2,0,0,0]]",       /* caller out of range */
        CD_HEAD ",[0,1,1,2,0,0,0]]",       /* leaf out of range */
        CD_HEAD ",[0,0,1,2,0,1,0]]",       /* reason out of range */
        CD_HEAD ",[0,0,1,2,0,0,0,1]]",     /* candidate out of range */
        CD_HEAD ",[0,\"g\",1,2,0,0,0]]",   /* leaf given as text */
        CD_HEAD ",[0,0,1,2,0,0,0,\"k\"]]", /* candidate given as text */
        CD_HEAD ",[0,0,1,2,0,0]]",         /* a field missing */
        CD_HEAD ",{\"truncated\":false}]",
        ("[{\"v\":2,\"callers\":[\"m\"],\"reasons\":[\"r\"],\"candidates\":[]},"
         "[0,0,1,2,0,0,0]]"), /* no leaves */
        ("[{\"v\":2,\"callers\":[\"m\"],\"reasons\":[\"r\"],\"leaves\":[\"g\"]},"
         "[0,0,1,2,0,0,0]]"), /* no candidates */
        CD_HEAD ",[0,0,1,2",
        "invalid-json",
        "",
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
        char *text = cbm_unresolved_detail_text(rows[i], CBM_MEM_CLASS_OTHER, NULL);
        if (text) {
            printf("\n  rebuilt row %zu: %s\n", i, text);
        }
        ASSERT_NULL(text);
    }
    ASSERT_NULL(cbm_unresolved_detail_text(NULL, CBM_MEM_CLASS_OTHER, NULL));
    PASS();
}

/* Readers through the store: the targeted reads return the documented text
 * for both forms, the candidate side table sees the candidates of both, and
 * the bulk read hands back what is stored. */
TEST(coverage_detail_store_reads_both_forms) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    const char *project = "compact-rows";
    ASSERT_EQ(cbm_store_upsert_project(s, project, "/tmp/compact-rows"), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, project, "src/new.ts", "h1", 0, 0), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, project, "src/old.ts", "h2", 0, 0), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, project, "src/cut.ts", "h3", 0, 0), CBM_STORE_OK);
    const cd_site_t new_sites[] = {
        {"compact-rows.src.new", "describe", 0, 40, 0, "func_not_in_registry", 1, NULL, false},
        {"compact-rows.src.new.run", "send", 50, 60, 0, "method_not_in_registry", 3,
         "compact-rows.src.port.Port.send", false},
        {"compact-rows.src.new", "expect", 70, 80, 0, "func_not_in_registry", 4, "", false},
    };
    const cd_site_t old_sites[] = {
        {"compact-rows.src.old.go", "other", 5, 9, 0, "method_not_in_registry", 2,
         "compact-rows.src.lib.other", false},
    };
    const cd_site_t cut_sites[] = {
        {"compact-rows.src.cut", "x", 1, 2, 0, "func_not_in_registry", 1, NULL, false},
        {.marker = true},
    };
    char *new_documented = cd_documented(new_sites, 3);
    char *new_compact = cd_compact(new_sites, 3, NULL);
    char *old_documented = cd_documented(old_sites, 1);
    char *cut_documented = cd_documented(cut_sites, 2);
    char *cut_compact = cd_compact(cut_sites, 2, NULL);
    ASSERT_NOT_NULL(new_documented);
    ASSERT_NOT_NULL(new_compact);
    ASSERT_NOT_NULL(old_documented);
    ASSERT_NOT_NULL(cut_documented);
    ASSERT_NOT_NULL(cut_compact);
    cbm_coverage_row_t rows[] = {
        {.rel_path = "src/new.ts", .kind = "unresolved_calls", .detail = new_compact},
        {.rel_path = "src/old.ts", .kind = "unresolved_calls", .detail = old_documented},
        {.rel_path = "src/old.ts", .kind = "parse_partial", .detail = "3-4"},
    };
    ASSERT_EQ(cbm_store_coverage_replace(s, project, rows, 3), CBM_STORE_OK);

    cbm_coverage_row_t *got = NULL;
    int count = 0;
    ASSERT_EQ(cbm_store_coverage_get_path(s, project, "src/new.ts", &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(got[0].detail, new_documented);
    cbm_store_free_coverage(got, count);
    ASSERT_EQ(cbm_store_coverage_get_unresolved_path(s, project, "src/new.ts", &got, &count),
              CBM_STORE_OK);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(got[0].detail, new_documented);
    cbm_store_free_coverage(got, count);
    ASSERT_EQ(cbm_store_coverage_get_scope(s, project, "src", &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 3);
    ASSERT_STR_EQ(got[0].rel_path, "src/new.ts");
    ASSERT_STR_EQ(got[0].detail, new_documented);
    ASSERT_STR_EQ(got[1].detail, "3-4");
    ASSERT_STR_EQ(got[2].detail, old_documented);
    cbm_store_free_coverage(got, count);
    ASSERT_EQ(cbm_store_coverage_get(s, project, &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 3);
    ASSERT_STR_EQ(got[0].detail, new_compact);
    cbm_store_free_coverage(got, count);

    bool found = false;
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(
                  s, project, "compact-rows.src.port.Port.send", &found),
              CBM_STORE_OK);
    ASSERT_TRUE(found);
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "compact-rows.src.lib.other",
                                                          &found),
              CBM_STORE_OK);
    ASSERT_TRUE(found);
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "absent.fn", &found),
              CBM_STORE_OK);
    ASSERT_FALSE(found);

    /* A compact row that kept only part of its sites says so: any candidate
     * may be among the missing ones, exactly as for the documented marker. */
    cbm_coverage_row_t cut = {
        .rel_path = "src/cut.ts", .kind = "unresolved_calls", .detail = cut_compact};
    ASSERT_EQ(cbm_store_coverage_replace(s, project, &cut, 1), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "absent.fn", &found),
              CBM_STORE_OK);
    ASSERT_TRUE(found);
    ASSERT_EQ(cbm_store_coverage_get_path(s, project, "src/cut.ts", &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(got[0].detail, cut_documented);
    cbm_store_free_coverage(got, count);

    free(new_documented);
    free(old_documented);
    free(cut_documented);
    cbm_free(CBM_MEM_CLASS_OTHER, new_compact);
    cbm_free(CBM_MEM_CLASS_OTHER, cut_compact);
    cbm_store_close(s);
    PASS();
}

/* A row that cannot hold every site of its file still names the leaves and
 * candidates of the sites it drops, and says its lists are complete: the
 * documented text is that of the listed sites and the marker, as before, and
 * the candidate side table holds every candidate and no "may be any" entry,
 * so an inbound trace stays exact for every function no site may call. */
TEST(coverage_detail_complete_row_names_every_candidate) {
    const cd_site_t listed[] = {
        {"m.spec", "it", 1, 2, 0, "func_not_in_registry", 1, "m.lib.listed", false},
        {.marker = true},
    };
    cbm_unresolved_detail_t *d = cbm_unresolved_detail_new(CBM_MEM_CLASS_OTHER);
    ASSERT_NOT_NULL(d);
    ASSERT_TRUE(cbm_unresolved_detail_add_site(d, listed[0].caller, listed[0].leaf, 1, 2, 0,
                                               listed[0].reason, 1, listed[0].candidate));
    ASSERT_TRUE(cbm_unresolved_detail_add_truncated(d));
    ASSERT_TRUE(cbm_unresolved_detail_add_unlisted(d, "expect", NULL));
    ASSERT_TRUE(cbm_unresolved_detail_add_unlisted(d, "user", "m.lib.hidden"));
    ASSERT_TRUE(cbm_unresolved_detail_add_unlisted(d, "it", "m.lib.listed"));
    ASSERT_TRUE(cbm_unresolved_detail_mark_complete(d));
    char *compact = cbm_unresolved_detail_write(d, NULL, NULL);
    cbm_unresolved_detail_free(d);
    ASSERT_NOT_NULL(compact);
    ASSERT_NOT_NULL(strstr(compact, "\"all\":1"));
    ASSERT_NOT_NULL(strstr(compact, "\"m.lib.hidden\""));
    char *reference = cd_documented(listed, 2);
    char *text = cbm_unresolved_detail_text(compact, CBM_MEM_CLASS_OTHER, NULL);
    ASSERT_NOT_NULL(reference);
    ASSERT_NOT_NULL(text);
    ASSERT_STR_EQ(text, reference);

    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    const char *project = "complete-rows";
    ASSERT_EQ(cbm_store_upsert_project(s, project, "/tmp/complete-rows"), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, project, "src/a.spec.ts", "h1", 0, 0), CBM_STORE_OK);
    cbm_coverage_row_t row = {
        .rel_path = "src/a.spec.ts", .kind = "unresolved_calls", .detail = compact};
    ASSERT_EQ(cbm_store_coverage_replace(s, project, &row, 1), CBM_STORE_OK);
    bool found = true;
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "m.lib.absent", &found),
              CBM_STORE_OK);
    ASSERT_FALSE(found);
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "m.lib.hidden", &found),
              CBM_STORE_OK);
    ASSERT_TRUE(found);
    ASSERT_EQ(cbm_store_coverage_has_unresolved_candidate(s, project, "m.lib.listed", &found),
              CBM_STORE_OK);
    ASSERT_TRUE(found);
    cbm_coverage_row_t *got = NULL;
    int count = 0;
    ASSERT_EQ(cbm_store_coverage_get_path(s, project, "src/a.spec.ts", &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(got[0].detail, reference);
    cbm_store_free_coverage(got, count);
    cbm_store_close(s);
    free(reference);
    cbm_free(CBM_MEM_CLASS_OTHER, text);
    cbm_free(CBM_MEM_CLASS_OTHER, compact);
    PASS();
}

/* A row whose sites repeat a long name is rebuilt up to the limit of the
 * documented text and not past it. */
static char *cd_repeating_row(size_t caller_len, int sites) {
    enum { SITE_ROOM = 24 };
    size_t cap = caller_len + (size_t)sites * SITE_ROOM + 128;
    char *row = malloc(cap);
    if (!row) {
        return NULL;
    }
    size_t n = (size_t)snprintf(row, cap, "[{\"v\":2,\"callers\":[\"");
    memset(row + n, 'c', caller_len);
    n += caller_len;
    n += (size_t)snprintf(row + n, cap - n,
                          "\"],\"reasons\":[\"r\"],\"leaves\":[\"g\"],\"candidates\":[]}");
    for (int i = 0; i < sites; i++) {
        n += (size_t)snprintf(row + n, cap - n, ",[0,0,1,2,0,0,0]");
    }
    (void)snprintf(row + n, cap - n, "]");
    return row;
}

TEST(coverage_detail_rebuilt_text_is_limited) {
    enum { CALLER = 10000 };
    char *fits = cd_repeating_row(CALLER, 100);
    char *over = cd_repeating_row(CALLER, 110);
    ASSERT_NOT_NULL(fits);
    ASSERT_NOT_NULL(over);
    size_t len = 0;
    char *text = cbm_unresolved_detail_text(fits, CBM_MEM_CLASS_OTHER, &len);
    ASSERT_NOT_NULL(text);
    ASSERT_TRUE(len > (size_t)CALLER * 100);
    cbm_free(CBM_MEM_CLASS_OTHER, text);
    text = cbm_unresolved_detail_text(over, CBM_MEM_CLASS_OTHER, NULL);
    ASSERT_NULL(text);
    free(fits);
    free(over);
    /* A list with a nested value has no constant-time positions. */
    ASSERT_NULL(cbm_unresolved_detail_text("[{\"v\":2,\"callers\":[\"m\",[]],\"reasons\":[\"r\"],"
                                           "\"leaves\":[\"g\"],\"candidates\":[]},[0,0,1,2,0,0,0]]",
                                           CBM_MEM_CLASS_OTHER, NULL));
    PASS();
}

/* A compact row that cannot be read answers "unknown", never "no sites". */
TEST(coverage_detail_unreadable_row_is_not_empty) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    const char *project = "unreadable-rows";
    ASSERT_EQ(cbm_store_upsert_project(s, project, "/tmp/unreadable-rows"), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_upsert_file_hash(s, project, "a.ts", "h1", 0, 0), CBM_STORE_OK);
    cbm_coverage_row_t row = {
        .rel_path = "a.ts", .kind = "unresolved_calls", .detail = CD_HEAD ",[9,0,1,2,0,0,0]]"};
    ASSERT_EQ(cbm_store_coverage_replace(s, project, &row, 1), CBM_STORE_OK);
    cbm_coverage_row_t *got = NULL;
    int count = 0;
    ASSERT_EQ(cbm_store_coverage_get_path(s, project, "a.ts", &got, &count), CBM_STORE_OK);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(got[0].detail, "[{\"truncated\":true}]");
    cbm_store_free_coverage(got, count);
    cbm_unresolved_call_t *sites = NULL;
    int total = 0;
    int rc =
        cbm_store_unresolved_calls_by_leaf(s, project, "g", true, 0, 10, &sites, &count, &total);
    cbm_store_unresolved_calls_free(sites, count);
    ASSERT_TRUE(rc != CBM_STORE_OK);
    cbm_store_close(s);
    PASS();
}

/* What the header's lists can stand for: a leaf or a candidate, both UTF-8. */
TEST(coverage_detail_can_name_needs_utf8_text) {
    ASSERT_TRUE(cbm_unresolved_detail_can_name("save", NULL));
    ASSERT_TRUE(cbm_unresolved_detail_can_name("", "m.save"));
    ASSERT_TRUE(cbm_unresolved_detail_can_name("caf\xc3\xa9", "\xe4\xb8\xad.\xf0\x9f\x98\x80"));
    ASSERT_FALSE(cbm_unresolved_detail_can_name("", NULL));
    ASSERT_FALSE(cbm_unresolved_detail_can_name(NULL, ""));
    static const char *const broken[] = {"\xe9",         "a\x80",        "\xc0\xaf",
                                         "\xe4\xb8",     "\xed\xa0\x80", "\xf4\x90\x80\x80",
                                         "\xf8\x88\x80", "\xe0\x80\x80", "\xff\xfe"};
    for (size_t i = 0; i < sizeof(broken) / sizeof(broken[0]); i++) {
        ASSERT_FALSE(cbm_unresolved_detail_can_name(broken[i], NULL));
        ASSERT_FALSE(cbm_unresolved_detail_can_name("save", broken[i]));
    }
    PASS();
}

SUITE(coverage_detail) {
    RUN_TEST(coverage_detail_rebuilt_text_is_limited);
    RUN_TEST(coverage_detail_unreadable_row_is_not_empty);
    RUN_TEST(coverage_detail_can_name_needs_utf8_text);
    RUN_TEST(coverage_detail_complete_row_names_every_candidate);
    RUN_TEST(coverage_detail_rebuilds_documented_text);
    RUN_TEST(coverage_detail_keeps_escapes_and_unicode);
    RUN_TEST(coverage_detail_invalid_utf8_rebuilds_escaped_text);
    RUN_TEST(coverage_detail_shares_callers_and_reasons);
    RUN_TEST(coverage_detail_other_rows_are_not_rebuilt);
    RUN_TEST(coverage_detail_store_reads_both_forms);
}
