/*
 * go_field_funcs.c — Go functions held in struct fields.
 *
 * `Endpoints{Create: makeCreate(s)}` in one file and `e.Create(ctx, req)` in
 * another meet only over the whole project. The resolver writes a row for each
 * value a field is given and for each use (CBM_RESOLVED_FIELD_FUNC_*); the
 * workers collect them here, and the post-resolve step joins them: a field
 * whose every value outside the tests is one project function leads its uses to
 * that function. Two functions, or a value that names none, lead nowhere. The
 * value may be another field, the endpoint of a go-kit gRPC server
 * (`NewServer(e.Create, ...)`): what that one holds answers for both.
 *
 * The values stay in the graph as WRITES edges onto the Field, with the
 * function in "value" ("" for a value that names none). A repair of some files
 * compares theirs with the stored ones: unchanged, the stored ones answer for
 * the uses it re-reads; changed, it gives way to a full build.
 */
#include "pipeline/pipeline_internal.h"

#include "foundation/compat_thread.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/str_util.h"
#include "helpers.h"
#include "pipeline/lsp_resolve.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char GO_FIELD_STRATEGY[] = "go_field_func";

typedef struct {
    const char *field;
    const char *func;   /* a set: the function, NULL when it names none */
    const char *caller; /* a set or a call: the function it stands in */
    const char *route;  /* a route's handler: the Route */
    const char *rel;
    uint32_t site;
    bool is_set;
} go_field_row_t;

struct cbm_go_field_funcs {
    cbm_mutex_t mu;
    CBMArena arena;
    go_field_row_t *rows;
    int count;
    int cap;
    bool failed;
};

cbm_go_field_funcs_t *cbm_go_field_funcs_new(void) {
    cbm_go_field_funcs_t *f = cbm_calloc(CBM_MEM_CLASS_RESOLVE, sizeof(*f));
    if (f) {
        cbm_mutex_init(&f->mu);
        cbm_arena_init_lazy(&f->arena, CBM_SZ_4K);
    }
    return f;
}

void cbm_go_field_funcs_free(cbm_go_field_funcs_t *f) {
    if (f) {
        cbm_mutex_destroy(&f->mu);
        cbm_arena_destroy(&f->arena);
        cbm_free(CBM_MEM_CLASS_RESOLVE, f->rows);
        cbm_free(CBM_MEM_CLASS_RESOLVE, f);
    }
}

/* Append a copy of `row`; the caller holds the lock. */
static void go_field_push(cbm_go_field_funcs_t *f, go_field_row_t row) {
    if (f->count == f->cap) {
        int cap = f->cap ? f->cap * PAIR_LEN : CBM_SZ_64;
        go_field_row_t *grown =
            cbm_realloc(CBM_MEM_CLASS_RESOLVE, f->rows, (size_t)cap * sizeof(*grown));
        if (!grown) {
            f->failed = true;
            return;
        }
        f->rows = grown;
        f->cap = cap;
    }
    const char **texts[] = {&row.field, &row.func, &row.caller, &row.route, &row.rel};
    for (size_t i = 0; i < sizeof(texts) / sizeof(texts[0]); i++) {
        if (*texts[i]) {
            *texts[i] = cbm_arena_strdup(&f->arena, *texts[i]);
            f->failed = f->failed || !*texts[i];
        }
    }
    f->rows[f->count++] = row;
}

/* The field that gives the route's handler, or NULL. */
static const char *go_route_field(const CBMFileResult *result, const CBMCall *call) {
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &result->resolved_calls.items[i];
        if (row->kind == CBM_RESOLVED_FIELD_FUNC_USE &&
            row->site_start_byte == call->go_handler_field_byte &&
            strcmp(row->strategy, "lsp_field_argument") == 0) {
            return row->callee_qn;
        }
    }
    return NULL;
}

void cbm_go_field_funcs_collect(cbm_go_field_funcs_t *f, const char *rel,
                                const CBMFileResult *result) {
    /* what a test puts into a field says nothing about the program */
    if (!f || cbm_is_test_file(rel, CBM_LANG_GO)) {
        return;
    }
    cbm_mutex_lock(&f->mu);
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &result->resolved_calls.items[i];
        bool is_set = row->kind == CBM_RESOLVED_FIELD_FUNC_SET;
        if (is_set || (row->kind == CBM_RESOLVED_FIELD_FUNC_USE &&
                       strcmp(row->strategy, "lsp_field_call") == 0)) {
            go_field_push(f, (go_field_row_t){.field = row->callee_qn,
                                              .func = row->reason,
                                              .caller = row->caller_qn,
                                              .rel = rel,
                                              .site = row->site_start_byte,
                                              .is_set = is_set});
        }
    }
    for (int i = 0; i < result->calls.count; i++) {
        const CBMCall *call = &result->calls.items[i];
        const char *field =
            call->mux_route && call->go_handler_field_byte ? go_route_field(result, call) : NULL;
        if (!field) {
            continue;
        }
        CBMCall one = *call;
        const char *rest = call->http_method;
        char method[CBM_SZ_16];
        do {
            cbm_pipeline_mux_route_next(&one, &rest, method, sizeof(method));
            char path[CBM_SZ_256];
            char qn[CBM_ROUTE_QN_SIZE];
            snprintf(qn, sizeof(qn), "__route__%s__%s", one.http_method ? one.http_method : "ANY",
                     cbm_route_canon_path(call->first_string_arg, path, sizeof(path)));
            go_field_push(
                f, (go_field_row_t){
                       .field = field, .route = qn, .rel = rel, .site = call->site_start_byte});
        } while (rest);
    }
    cbm_mutex_unlock(&f->mu);
}

static int go_text_cmp(const char *a, const char *b) {
    return strcmp(a ? a : "", b ? b : "");
}

/* Sets first, by field, file and place; of the rows for one place the one that
 * names a function first: the cross-file run reads what the per-file run
 * could not. */
static int go_field_row_cmp(const void *left, const void *right) {
    const go_field_row_t *a = left;
    const go_field_row_t *b = right;
    if (a->is_set != b->is_set) {
        return a->is_set ? -1 : 1;
    }
    int c = strcmp(a->field, b->field);
    c = c ? c : strcmp(a->rel, b->rel);
    if (!c && a->site != b->site) {
        c = a->site < b->site ? -1 : 1;
    }
    c = c ? c : go_text_cmp(b->func, a->func);
    c = c ? c : go_text_cmp(a->caller, b->caller);
    return c ? c : go_text_cmp(a->route, b->route);
}

static const cbm_gbuf_node_t *go_project_func(const cbm_pipeline_ctx_t *ctx, const char *qn) {
    const cbm_gbuf_node_t *n =
        qn ? cbm_pipeline_lsp_target_node(ctx->gbuf, ctx->project_name, qn, false) : NULL;
    return n && n->label && (strcmp(n->label, "Function") == 0 || strcmp(n->label, "Method") == 0)
               ? n
               : NULL;
}

/* The function or the field a value names, or NULL. */
static const cbm_gbuf_node_t *go_project_value(const cbm_pipeline_ctx_t *ctx, const char *qn) {
    const cbm_gbuf_node_t *n = go_project_func(ctx, qn);
    if (!n && qn) {
        n = cbm_gbuf_find_by_qn(ctx->gbuf, qn);
        n = n && n->label && strcmp(n->label, "Field") == 0 ? n : NULL;
    }
    return n;
}

/* What the graph holds of one field given values by one function: the function
 * (or field) every value names, "" when they do not agree on one. */
typedef struct {
    const char *field;
    const char *func;
    const char *caller; /* the function, or the File for a package variable */
} go_field_value_t;

static int go_field_value_cmp(const void *left, const void *right) {
    const go_field_value_t *a = left;
    const go_field_value_t *b = right;
    int c = strcmp(a->field, b->field);
    c = c ? c : strcmp(a->caller, b->caller);
    return c ? c : strcmp(a->func, b->func);
}

/* The values among the sorted rows, one per field and caller, of the fields
 * that hold a project function or field somewhere (`stored`: or did). */
static int go_field_values(const cbm_pipeline_ctx_t *ctx, cbm_go_field_funcs_t *f,
                           const CBMHashTable *stored, go_field_value_t *out) {
    int n = 0;
    for (int i = 0; i < f->count && f->rows[i].is_set;) {
        int end = i;
        bool holds = stored && cbm_ht_get(stored, f->rows[i].field);
        while (end < f->count && f->rows[end].is_set &&
               strcmp(f->rows[end].field, f->rows[i].field) == 0) {
            holds = holds || go_project_value(ctx, f->rows[end].func);
            end++;
        }
        int first = n;
        for (int r = i; r < end && holds; r++) {
            const go_field_row_t *row = &f->rows[r];
            if (r > i && row->site == f->rows[r - 1].site &&
                strcmp(row->rel, f->rows[r - 1].rel) == 0) {
                continue; /* the same place, read again */
            }
            const cbm_gbuf_node_t *func = go_project_value(ctx, row->func);
            const cbm_gbuf_node_t *caller = go_project_func(ctx, row->caller);
            if (!caller) {
                caller = cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, row->rel);
            }
            if (!caller) {
                f->failed = true;
                continue;
            }
            const char *caller_qn = caller->qualified_name;
            const char *func_qn = func ? func->qualified_name : "";
            int at = first;
            while (at < n && strcmp(out[at].caller, caller_qn) != 0) {
                at++;
            }
            if (at == n) {
                out[n++] = (go_field_value_t){row->field, func_qn, caller_qn};
            } else if (strcmp(out[at].func, func_qn) != 0) {
                out[at].func = "";
            }
        }
        i = end;
    }
    qsort(out, (size_t)n, sizeof(*out), go_field_value_cmp);
    return n;
}

/* field -> its one function; a field with two, or with a value that names
 * none, maps to "". */
static void go_field_answers(CBMHashTable *answers, const go_field_value_t *values, int count) {
    for (int i = 0; i < count; i++) {
        const char *known = cbm_ht_get(answers, values[i].field);
        const char *func = !known || strcmp(known, values[i].func) == 0 ? values[i].func : "";
        cbm_ht_set(answers, values[i].field, (void *)func);
    }
}

/* The function `field` leads to, through the fields it takes its value from;
 * NULL when there is none. */
static const char *go_field_answer(const CBMHashTable *answers, const char *field) {
    enum { MAX_FIELDS = 8 };
    const char *at = cbm_ht_get(answers, field);
    for (int i = 0; at && at[0] && i < MAX_FIELDS; i++) {
        const char *next = cbm_ht_get(answers, at);
        if (!next) {
            return at;
        }
        at = next;
    }
    return NULL;
}

static void go_field_write_values(cbm_pipeline_ctx_t *ctx, const go_field_value_t *values,
                                  int count) {
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *field = cbm_gbuf_find_by_qn(ctx->gbuf, values[i].field);
        const cbm_gbuf_node_t *caller = cbm_gbuf_find_by_qn(ctx->gbuf, values[i].caller);
        if (!field || !caller) {
            continue;
        }
        char esc[CBM_SZ_512];
        char props[CBM_SZ_1K];
        cbm_json_escape(esc, sizeof(esc), values[i].func);
        snprintf(props, sizeof(props), "{\"strategy\":\"%s\",\"value\":\"%s\"}", GO_FIELD_STRATEGY,
                 esc);
        cbm_gbuf_insert_edge(ctx->gbuf, caller->id, field->id, "WRITES", props);
    }
}

static int go_field_link_use(cbm_pipeline_ctx_t *ctx, const go_field_row_t *use,
                             const char *func_qn) {
    const cbm_gbuf_node_t *func = go_project_func(ctx, func_qn); /* no field without a value */
    if (!func) {
        return 0;
    }
    char esc[CBM_SZ_512];
    char props[CBM_SZ_1K];
    if (use->route) {
        const cbm_gbuf_node_t *route = cbm_gbuf_find_by_qn(ctx->gbuf, use->route);
        const cbm_gbuf_edge_t **known = NULL;
        int known_count = 0;
        if (!route || (cbm_gbuf_find_edges_by_target_type(ctx->gbuf, route->id, "HANDLES", &known,
                                                          &known_count) == 0 &&
                       known_count > 0 && known[0]->source_id != func->id)) {
            return 0; /* the registration names its handler itself */
        }
        char esc_rel[CBM_SZ_512];
        cbm_json_escape(esc, sizeof(esc), func_qn);
        cbm_json_escape(esc_rel, sizeof(esc_rel), use->rel);
        snprintf(props, sizeof(props),
                 "{\"handler\":\"%s\",\"strategy\":\"%s\",\"registered_in\":\"%s\"}", esc,
                 GO_FIELD_STRATEGY, esc_rel);
        return cbm_gbuf_insert_edge(ctx->gbuf, func->id, route->id, "HANDLES", props) > 0;
    }
    const cbm_gbuf_node_t *caller = go_project_func(ctx, use->caller);
    if (!caller || caller->id == func->id) {
        return 0;
    }
    cbm_json_escape(esc, sizeof(esc), strrchr(use->field, '.') + SKIP_ONE);
    snprintf(props, sizeof(props),
             "{\"callee\":\"%s\",\"confidence\":0.90,\"strategy\":\"%s\",\"candidates\":1}", esc,
             GO_FIELD_STRATEGY);
    return cbm_gbuf_insert_edge(ctx->gbuf, caller->id, func->id, "CALLS", props) > 0;
}

/* A repair: the stored values of the files it leaves alone join `fresh`, those
 * of the files it re-read must equal it. The joined values, or NULL when they
 * changed (or memory ran out). */
static go_field_value_t *go_field_repair_values(const cbm_go_field_base_t *base,
                                                const go_field_value_t *fresh, int fresh_count,
                                                int *count) {
    size_t cap = (size_t)base->value_count + SKIP_ONE;
    go_field_value_t *all = cbm_calloc(CBM_MEM_CLASS_RESOLVE, cap * sizeof(*all));
    go_field_value_t *old = cbm_calloc(CBM_MEM_CLASS_RESOLVE, cap * sizeof(*old));
    int old_count = 0;
    for (int i = 0; all && old && i < base->value_count; i++) {
        const cbm_go_field_value_row_t *row = &base->values[i];
        all[i] = (go_field_value_t){row->field, row->func, row->caller};
        if (row->reread) {
            old[old_count++] = all[i];
        }
    }
    bool same = all && old && old_count == fresh_count;
    if (same) {
        qsort(old, (size_t)old_count, sizeof(*old), go_field_value_cmp);
        for (int i = 0; same && i < old_count; i++) {
            same = go_field_value_cmp(&old[i], &fresh[i]) == 0;
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, old);
    if (!same) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, all);
        return NULL;
    }
    *count = base->value_count;
    return all;
}

/* The HANDLES of routes registered in files the repair leaves alone: it dropped
 * them with the function they come from. */
static void go_field_restore_handles(cbm_pipeline_ctx_t *ctx, const cbm_go_field_base_t *base) {
    for (int i = 0; i < base->handler_count; i++) {
        const cbm_go_field_handler_row_t *row = &base->handlers[i];
        const cbm_gbuf_node_t *func = cbm_gbuf_find_by_qn(ctx->gbuf, row->func);
        const cbm_gbuf_node_t *route = cbm_gbuf_find_by_qn(ctx->gbuf, row->route);
        if (func && route) {
            cbm_gbuf_insert_edge(ctx->gbuf, func->id, route->id, "HANDLES", row->properties);
        }
    }
}

void cbm_pipeline_go_field_funcs_link(cbm_pipeline_ctx_t *ctx) {
    cbm_go_field_funcs_t *f = ctx->go_field_funcs;
    ctx->go_field_funcs = NULL;
    const cbm_go_field_base_t *base = ctx->go_field_base;
    if (!f || (f->count == 0 && (!base || base->value_count == 0))) {
        cbm_go_field_funcs_free(f);
        return;
    }
    if (f->count > 0) {
        qsort(f->rows, (size_t)f->count, sizeof(*f->rows), go_field_row_cmp);
    }
    CBMHashTable *stored = base ? cbm_ht_create(CBM_SZ_64) : NULL;
    for (int i = 0; stored && i < base->value_count; i++) {
        cbm_ht_set(stored, base->values[i].field, (void *)base->values[i].field);
    }
    go_field_value_t *fresh =
        cbm_calloc(CBM_MEM_CLASS_RESOLVE, ((size_t)f->count + SKIP_ONE) * sizeof(*fresh));
    int fresh_count = fresh ? go_field_values(ctx, f, stored, fresh) : 0;
    go_field_value_t *joined = NULL;
    int count = fresh_count;
    bool ok = fresh && !f->failed;
    if (ok && base) {
        joined = go_field_repair_values(base, fresh, fresh_count, &count);
        ok = joined != NULL;
    }
    CBMHashTable *answers = ok ? cbm_ht_create(CBM_SZ_64) : NULL;
    int linked = 0;
    if (answers) {
        go_field_answers(answers, joined ? joined : fresh, count);
        go_field_write_values(ctx, fresh, fresh_count);
        for (int i = 0; i < f->count; i++) {
            const char *func =
                f->rows[i].is_set ? NULL : go_field_answer(answers, f->rows[i].field);
            linked += func ? go_field_link_use(ctx, &f->rows[i], func) : 0;
        }
        if (base) {
            go_field_restore_handles(ctx, base);
        }
    }
    ctx->go_field_values_changed = base && !answers;
    char num[CBM_SZ_32];
    snprintf(num, sizeof(num), "%d", linked);
    cbm_log_info("pass.done", "pass", "go_field_funcs", "linked", num);
    cbm_ht_free(answers);
    cbm_ht_free(stored);
    cbm_free(CBM_MEM_CLASS_RESOLVE, joined);
    cbm_free(CBM_MEM_CLASS_RESOLVE, fresh);
    cbm_go_field_funcs_free(f);
}
