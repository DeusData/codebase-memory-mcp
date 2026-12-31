#include "test_framework.h"
#include "foundation/mem_core.h"
#include "verify/slice.h"
#include "verify/vir.h"

static bool insert_span(cbm_store_t *s, const char *label, const char *qn, int first, int last) {
    cbm_node_t n = {.project = "p",
                    .name = "limit",
                    .qualified_name = qn,
                    .label = label,
                    .file_path = "src/demo.c",
                    .start_line = first,
                    .end_line = last};
    return cbm_store_upsert_node(s, &n) > 0;
}

static bool extract(cbm_store_t *s, const char *qn, const char *bytes, char **slice, int *line) {
    char reason[128];
    return hv_extract_model(s, "p", "src/demo.c", "limit", qn, bytes, slice, line, reason,
                            sizeof(reason));
}

TEST(model_preserves_whole_lines) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    ASSERT(insert_span(s, "Function", "p.demo.limit", 2, 4));
    ASSERT_EQ(cbm_store_exec(s, "BEGIN DEFERRED"), CBM_STORE_OK);
    const char *bytes = "int x;\r\nint limit(int a) {\r\n    return a;\r\n}\r\nint y;";
    char *slice = NULL;
    int line = 0;
    ASSERT(extract(s, "p.demo.limit", bytes, &slice, &line));
    ASSERT_EQ(line, 2);
    ASSERT_STR_EQ(slice, "int limit(int a) {\r\n    return a;\r\n}\r\n");
    cbm_free(CBM_MEM_CLASS_OTHER, slice);
    ASSERT(extract(s, "p.demo.limit", "int x;\nint limit(int a) {\nreturn a;\n}", &slice, &line));
    ASSERT_STR_EQ(slice, "int limit(int a) {\nreturn a;\n}");
    cbm_free(CBM_MEM_CLASS_OTHER, slice);
    char reason[128];
    ASSERT_FALSE(hv_extract_model(s, "p", "other.c", "limit", "p.demo.limit", bytes, &slice, &line,
                                  reason, sizeof(reason)));
    ASSERT_FALSE(hv_extract_model(s, "p", "src/demo.c", "other", "p.demo.limit", bytes, &slice,
                                  &line, reason, sizeof(reason)));
    ASSERT_FALSE(extract(s, "limit", bytes, &slice, &line));
    ASSERT_FALSE(extract(s, "p.demo.limit", "a\nb\nc\n", &slice, &line));
    ASSERT_FALSE(extract(s, "p.demo.limit", "a\rb\nc\nd\ne\n", &slice, &line));
    ASSERT(!slice && !line);
    ASSERT_EQ(cbm_store_rollback(s), CBM_STORE_OK);
    cbm_store_close(s);
    PASS();
}

/* The span starts below a decorator, so the text alone looks undecorated. */
TEST(model_rejects_decorated_functions) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    const char *properties[] = {"{\"decorators\":[\"@twice\"]}",
                                "{\"decorators\":[\"#[cfg(any())]\"]}", "{\"lines\":2}"};
    const char *names[] = {"p.python", "p.rust", "p.plain"};
    for (int i = 0; i < 3; i++) {
        cbm_node_t n = {.project = "p",
                        .name = "limit",
                        .qualified_name = names[i],
                        .label = "Function",
                        .file_path = "src/demo.c",
                        .start_line = 2 * i + 2,
                        .end_line = 2 * i + 2,
                        .properties_json = properties[i]};
        ASSERT(cbm_store_upsert_node(s, &n) > 0);
    }
    ASSERT_EQ(cbm_store_exec(s, "BEGIN DEFERRED"), CBM_STORE_OK);
    const char *bytes = "@twice\ndef limit(x): return x\n#[cfg(any())]\n"
                        "fn limit(x: i32) -> i32 { x }\n\ndef limit(x): return x\n";
    char *slice = NULL;
    int line = 0;
    ASSERT_FALSE(extract(s, "p.python", bytes, &slice, &line));
    ASSERT_FALSE(extract(s, "p.rust", bytes, &slice, &line));
    ASSERT(!slice && !line);
    ASSERT(extract(s, "p.plain", bytes, &slice, &line));
    ASSERT_EQ(line, 6);
    cbm_free(CBM_MEM_CLASS_OTHER, slice);
    ASSERT_EQ(cbm_store_rollback(s), CBM_STORE_OK);
    cbm_store_close(s);
    PASS();
}

TEST(model_rejects_ambiguous_spans_and_extra_declarations) {
    cbm_store_t *s = cbm_store_open_memory();
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_upsert_project(s, "p", "."), CBM_STORE_OK);
    ASSERT(insert_span(s, "Function", "p.limit", 1, 1));
    ASSERT(insert_span(s, "Class", "p.other", 2, 2));
    ASSERT(insert_span(s, "Method", "p.method", 3, 3));
    ASSERT(insert_span(s, "Function", "p.alias", 3, 3));
    ASSERT(insert_span(s, "Function", "p.invalid", 5, 4));
    ASSERT_EQ(cbm_store_exec(s, "BEGIN DEFERRED"), CBM_STORE_OK);
    const char *bytes = "int limit(int x) {return x;} int extra;\nabc\ndef\n";
    char *slice = NULL;
    int line = 0;
    ASSERT(extract(s, "p.limit", bytes, &slice, &line));
    ASSERT_STR_EQ(slice, "int limit(int x) {return x;} int extra;\n");
    char reason[128];
    hv_program program = {0};
    ASSERT_FALSE(hv_lower("c", slice, strlen(slice), "limit", &program, reason, sizeof(reason)));
    cbm_free(CBM_MEM_CLASS_OTHER, slice);
    ASSERT_FALSE(extract(s, "p.other", bytes, &slice, &line));
    ASSERT_FALSE(extract(s, "p.method", bytes, &slice, &line));
    ASSERT_FALSE(extract(s, "p.alias", bytes, &slice, &line));
    ASSERT_FALSE(extract(s, "p.invalid", bytes, &slice, &line));
    ASSERT_EQ(cbm_store_rollback(s), CBM_STORE_OK);
    cbm_store_close(s);
    PASS();
}

SUITE(verify_slice) {
    RUN_TEST(model_preserves_whole_lines);
    RUN_TEST(model_rejects_decorated_functions);
    RUN_TEST(model_rejects_ambiguous_spans_and_extra_declarations);
}
