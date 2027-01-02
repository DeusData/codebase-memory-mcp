/*
 * go_field_funcs.c — Go functions held in struct fields.
 *
 * `Endpoints{Create: makeCreate(s)}` in one file and `e.Create(ctx, req)` in
 * another meet only over the whole project. The resolver writes a row for each
 * value a field is given and for each use (CBM_RESOLVED_FIELD_FUNC_*); the
 * workers collect them here, and the post-resolve step joins them: a field
 * whose every value outside the tests is one project function leads its uses to
 * that function. Two functions, or a value that names none, lead nowhere. A
 * server made from a function (GO_SERVER_MAKERS, go_lsp.c) stands for it, also
 * for `x.f.ServeGRPC(...)`, the "method" of the value; and as the function may
 * be taken from another field, what that one holds answers for both.
 *
 * The values stay in the graph as WRITES edges onto the Field, with the
 * function in "value" ("" for a value that names none).
 *
 * `x.Create = f` where nothing tells what x is may set any field of that name:
 * none of them leads anywhere then. The File keeps these names in
 * "go_unowned_sets", as far as they are names of fields that hold a function.
 * `T{f}` where nothing tells what T's fields are gives each of them a value that
 * names none.
 *
 * A repair of some files puts the values it reads in the place of the stored
 * ones. While every field leads where it led, that answers for the uses it
 * re-reads; else uses in other files change too, and it gives way to a full
 * build.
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

typedef enum {
    GO_FIELD_SET,
    GO_FIELD_UNOWNED,
    GO_FIELD_USE,
    GO_FIELD_STRUCT, /* every field of a struct is set; the join makes sets of it */
} go_field_row_kind_t;

typedef struct {
    const char *field;  /* unowned: its name alone; of a struct row the struct */
    const char *func;   /* a set: the function, NULL when it names none */
    const char *method; /* a set: what calls func, when a server holds it; a use of that */
    const char *caller; /* the function it stands in */
    const char *route;  /* a route's handler: the Route */
    const char *rel;
    uint32_t site;
    go_field_row_kind_t kind;
} go_field_row_t;

/* The rows of one file with their texts, in one block. */
typedef struct go_field_batch {
    struct go_field_batch *next;
    int count;
    go_field_row_t rows[];
} go_field_batch_t;

struct cbm_go_field_funcs {
    cbm_mutex_t mu; /* guards the three below */
    go_field_batch_t *batches;
    int count;
    bool failed;
    go_field_row_t *rows; /* the join's: all of them, sorted */
};

cbm_go_field_funcs_t *cbm_go_field_funcs_new(void) {
    cbm_go_field_funcs_t *f = cbm_calloc(CBM_MEM_CLASS_RESOLVE, sizeof(*f));
    if (f) {
        cbm_mutex_init(&f->mu);
    }
    return f;
}

void cbm_go_field_funcs_free(cbm_go_field_funcs_t *f) {
    if (!f) {
        return;
    }
    cbm_mutex_destroy(&f->mu);
    for (go_field_batch_t *b = f->batches; b;) {
        go_field_batch_t *next = b->next;
        cbm_free(CBM_MEM_CLASS_RESOLVE, b);
        b = next;
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, f->rows);
    cbm_free(CBM_MEM_CLASS_RESOLVE, f);
}

/* One file's rows while they are gathered; texts borrowed or in the arena. */
typedef struct {
    CBMArena arena;
    go_field_row_t *rows;
    int count;
    int cap;
    const CBMResolvedCall **handed; /* the fields handed on, by place */
    int handed_count;
    const CBMResolvedCall **sets; /* the sets of known fields, by place */
    int set_count;
    bool failed;
} go_field_file_t;

static void go_field_push(go_field_file_t *file, go_field_row_t row) {
    if (file->count == file->cap) {
        int cap = file->cap ? file->cap * PAIR_LEN : CBM_SZ_64;
        go_field_row_t *grown =
            cbm_realloc(CBM_MEM_CLASS_RESOLVE, file->rows, (size_t)cap * sizeof(*grown));
        if (!grown) {
            file->failed = true;
            return;
        }
        file->rows = grown;
        file->cap = cap;
    }
    file->rows[file->count++] = row;
}

/* The file's import map: local name -> package. */
typedef struct {
    const char **keys;
    const char **vals;
    int count;
} go_field_imports_t;

/* By place; for one place in the order the resolver wrote them. */
static int go_field_site_cmp(const void *left, const void *right) {
    const CBMResolvedCall *a = *(const CBMResolvedCall *const *)left;
    const CBMResolvedCall *b = *(const CBMResolvedCall *const *)right;
    if (a->site_start_byte != b->site_start_byte) {
        return a->site_start_byte < b->site_start_byte ? -1 : 1;
    }
    return (a > b) - (a < b);
}

/* The first of the sorted `rows` at the place, or NULL. */
static const CBMResolvedCall *go_field_at(const CBMResolvedCall **rows, int count, uint32_t site) {
    int low = 0;
    int high = count;
    while (low < high) {
        int mid = low + (high - low) / PAIR_LEN;
        if (rows[mid]->site_start_byte < site) {
            low = mid + SKIP_ONE;
        } else {
            high = mid;
        }
    }
    return low < count && rows[low]->site_start_byte == site ? rows[low] : NULL;
}

/* A set whose struct is not known names the field alone. */
static bool go_field_unowned(const CBMResolvedCall *row) {
    return row->kind == CBM_RESOLVED_FIELD_FUNC_SET && !strchr(row->callee_qn, '.');
}

static bool go_field_of_struct(const CBMResolvedCall *row) {
    return row->kind == CBM_RESOLVED_FIELD_FUNC_SET &&
           strcmp(row->strategy, CBM_GO_UNREAD_STRUCT) == 0;
}

/* Fill file->handed and file->sets; the number of rows the join takes. */
static int go_field_index(go_field_file_t *file, const CBMFileResult *result) {
    int rows = 0;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        CBMResolvedKind kind = result->resolved_calls.items[i].kind;
        rows += kind == CBM_RESOLVED_FIELD_FUNC_SET || kind == CBM_RESOLVED_FIELD_FUNC_USE;
    }
    if (rows == 0) {
        return 0;
    }
    file->handed = cbm_arena_alloc(&file->arena, (size_t)rows * sizeof(*file->handed));
    file->sets = cbm_arena_alloc(&file->arena, (size_t)rows * sizeof(*file->sets));
    if (!file->handed || !file->sets) {
        file->failed = true;
        return 0;
    }
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &result->resolved_calls.items[i];
        if (row->kind == CBM_RESOLVED_FIELD_FUNC_USE &&
            strcmp(row->strategy, "lsp_field_argument") == 0) {
            file->handed[file->handed_count++] = row;
        } else if (row->kind == CBM_RESOLVED_FIELD_FUNC_SET && !go_field_unowned(row) &&
                   !go_field_of_struct(row)) {
            file->sets[file->set_count++] = row;
        }
    }
    if (file->handed_count > SKIP_ONE) {
        qsort(file->handed, (size_t)file->handed_count, sizeof(*file->handed), go_field_site_cmp);
    }
    if (file->set_count > SKIP_ONE) {
        qsort(file->sets, (size_t)file->set_count, sizeof(*file->sets), go_field_site_cmp);
    }
    return rows;
}

/* The struct `qn` ("<import path>.<name>") under the package the import map has
 * for the path; `qn` itself when it has none. */
static const char *go_field_struct_qn(go_field_file_t *file, const CBMFileResult *result,
                                      const char *qn, const go_field_imports_t *imports) {
    const char *dot = strrchr(qn, '.');
    const size_t len = dot ? (size_t)(dot - qn) : 0;
    for (int i = 0; len && i < result->imports.count; i++) {
        const CBMImport *import = &result->imports.items[i];
        if (!import->module_path || !import->local_name ||
            strncmp(import->module_path, qn, len) != 0 || import->module_path[len]) {
            continue;
        }
        for (int k = 0; k < imports->count; k++) {
            if (strcmp(imports->keys[k], import->local_name) == 0) {
                const char *full = cbm_arena_sprintf(&file->arena, "%s%s", imports->vals[k], dot);
                file->failed = file->failed || !full;
                return full ? full : qn;
            }
        }
    }
    return qn;
}

static void go_field_gather(go_field_file_t *file, const char *rel, const CBMFileResult *result,
                            const go_field_imports_t *imports) {
    if (go_field_index(file, result) == 0) {
        return;
    }
    CBMHashTable *unowned = NULL;
    for (int i = 0; i < result->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &result->resolved_calls.items[i];
        go_field_row_t out = {.field = row->callee_qn, .rel = rel, .site = row->site_start_byte};
        if (go_field_unowned(row)) {
            /* the per-file run may miss a struct the cross-file run knows */
            if (go_field_at(file->sets, file->set_count, row->site_start_byte) ||
                cbm_ht_get(unowned, row->callee_qn)) {
                continue;
            }
            unowned = unowned ? unowned : cbm_ht_create(CBM_SZ_64);
            file->failed = file->failed || !unowned;
            cbm_ht_set(unowned, row->callee_qn, (void *)row->callee_qn);
            out.kind = GO_FIELD_UNOWNED;
            out.site = 0;
        } else if (go_field_of_struct(row)) {
            out.kind = GO_FIELD_STRUCT;
            out.field = go_field_struct_qn(file, result, row->callee_qn, imports);
            out.caller = row->caller_qn;
        } else if (row->kind == CBM_RESOLVED_FIELD_FUNC_SET ||
                   (row->kind == CBM_RESOLVED_FIELD_FUNC_USE &&
                    strcmp(row->strategy, "lsp_field_argument") != 0)) {
            bool is_set = row->kind == CBM_RESOLVED_FIELD_FUNC_SET;
            bool served = is_set && strcmp(row->strategy, "lsp_field_value") != 0 &&
                          strcmp(row->strategy, CBM_GO_UNREAD_FIELD) != 0;
            out.kind = is_set ? GO_FIELD_SET : GO_FIELD_USE;
            out.func = is_set ? row->reason : NULL;
            out.method = served ? row->strategy : is_set ? NULL : row->reason;
            out.caller = row->caller_qn;
        } else {
            continue;
        }
        go_field_push(file, out);
    }
    cbm_ht_free(unowned);
    for (int i = 0; i < result->calls.count && file->handed_count > 0; i++) {
        const CBMCall *call = &result->calls.items[i];
        const CBMResolvedCall *field =
            call->mux_route && call->go_handler_field_byte
                ? go_field_at(file->handed, file->handed_count, call->go_handler_field_byte)
                : NULL;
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
            const char *route = cbm_arena_strdup(&file->arena, qn);
            file->failed = file->failed || !route;
            go_field_push(file, (go_field_row_t){.field = field->callee_qn,
                                                 .caller = call->enclosing_func_qn,
                                                 .route = route,
                                                 .rel = rel,
                                                 .site = call->site_start_byte,
                                                 .kind = GO_FIELD_USE});
        } while (rest);
    }
}

/* The gathered rows with copies of their texts, or NULL. */
static go_field_batch_t *go_field_pack(const go_field_file_t *file) {
    enum { GO_ROW_TEXTS = 6 };
    size_t size = sizeof(go_field_batch_t) + ((size_t)file->count * sizeof(go_field_row_t));
    size_t at = size;
    for (int i = 0; i < file->count; i++) {
        const go_field_row_t *r = &file->rows[i];
        const char *const texts[GO_ROW_TEXTS] = {r->field,  r->func,  r->method,
                                                 r->caller, r->route, r->rel};
        for (int t = 0; t < GO_ROW_TEXTS; t++) {
            size += texts[t] ? strlen(texts[t]) + SKIP_ONE : 0;
        }
    }
    go_field_batch_t *batch = cbm_calloc(CBM_MEM_CLASS_RESOLVE, size);
    if (!batch) {
        return NULL;
    }
    batch->count = file->count;
    for (int i = 0; i < file->count; i++) {
        go_field_row_t *r = &batch->rows[i];
        *r = file->rows[i];
        const char **const texts[GO_ROW_TEXTS] = {&r->field,  &r->func,  &r->method,
                                                  &r->caller, &r->route, &r->rel};
        for (int t = 0; t < GO_ROW_TEXTS; t++) {
            if (*texts[t]) {
                size_t len = strlen(*texts[t]) + SKIP_ONE;
                *texts[t] = memcpy((char *)batch + at, *texts[t], len);
                at += len;
            }
        }
    }
    return batch;
}

void cbm_go_field_funcs_collect(cbm_go_field_funcs_t *f, const char *rel,
                                const CBMFileResult *result, const char **imp_keys,
                                const char **imp_vals, int imp_count) {
    /* what a test puts into a field says nothing about the program */
    if (!f || cbm_is_test_file(rel, CBM_LANG_GO)) {
        return;
    }
    go_field_file_t file = {0};
    cbm_arena_init_lazy(&file.arena, CBM_SZ_4K);
    go_field_gather(
        &file, rel, result,
        &(go_field_imports_t){imp_keys, imp_vals, imp_keys && imp_vals ? imp_count : 0});
    go_field_batch_t *batch = file.count > 0 ? go_field_pack(&file) : NULL;
    if (batch || file.failed || file.count > 0) {
        cbm_mutex_lock(&f->mu);
        f->failed = f->failed || file.failed || !batch;
        if (batch) {
            batch->next = f->batches;
            f->batches = batch;
            f->count += batch->count;
        }
        cbm_mutex_unlock(&f->mu);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, file.rows);
    cbm_arena_destroy(&file.arena);
}

static int go_text_cmp(const char *a, const char *b) {
    return strcmp(a ? a : "", b ? b : "");
}

/* Sets first, then the unowned ones; by field, file and place; of the rows for
 * one place the one that names a function first: the cross-file run reads what
 * the per-file run could not. */
static int go_field_row_cmp(const void *left, const void *right) {
    const go_field_row_t *a = left;
    const go_field_row_t *b = right;
    if (a->kind != b->kind) {
        return a->kind < b->kind ? -1 : 1;
    }
    int c = a->kind == GO_FIELD_UNOWNED ? strcmp(a->rel, b->rel) : 0;
    c = c ? c : strcmp(a->field, b->field);
    c = c ? c : strcmp(a->rel, b->rel);
    if (!c && a->site != b->site) {
        c = a->site < b->site ? -1 : 1;
    }
    c = c ? c : go_text_cmp(b->func, a->func);
    c = c ? c : go_text_cmp(a->caller, b->caller);
    return c ? c : go_text_cmp(a->route, b->route);
}

/* Bring the batches together in f->rows, sorted. */
static void go_field_sort_rows(cbm_go_field_funcs_t *f) {
    f->rows = f->count > 0 ? cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)f->count * sizeof(*f->rows))
                           : NULL;
    if (!f->rows) {
        f->failed = f->failed || f->count > 0;
        f->count = 0;
        return;
    }
    int n = 0;
    for (const go_field_batch_t *b = f->batches; b; b = b->next) {
        memcpy(&f->rows[n], b->rows, (size_t)b->count * sizeof(*f->rows));
        n += b->count;
    }
    qsort(f->rows, (size_t)n, sizeof(*f->rows), go_field_row_cmp);
}

/* The struct of the field `qn`: its first struct row, or NULL. */
static const go_field_row_t *go_field_struct_row(CBMArena *arena, const CBMHashTable *structs,
                                                 const char *qn) {
    const char *dot = strrchr(qn, '.');
    const char *name = dot ? cbm_arena_strndup(arena, qn, (size_t)(dot - qn)) : NULL;
    return name ? cbm_ht_get(structs, name) : NULL;
}

/* Every struct row becomes a set, without a function, of each field of the
 * struct that holds one: in a row, or in `base`. Keeps f->rows sorted. */
static void go_field_open_structs(cbm_go_field_funcs_t *f, const cbm_go_field_base_t *base) {
    int first = f->count;
    while (first > 0 && f->rows[first - SKIP_ONE].kind == GO_FIELD_STRUCT) {
        first--;
    }
    const int structs_end = f->count;
    const int stored = base ? base->value_count : 0;
    if (first == structs_end) {
        return;
    }
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    CBMHashTable *structs = cbm_ht_create(CBM_SZ_64);
    for (int i = structs_end - SKIP_ONE; structs && i >= first; i--) {
        cbm_ht_set(structs, f->rows[i].field, &f->rows[i]);
    }
    go_field_file_t sets = {.failed = !structs};
    const char *last = NULL;
    for (int i = 0; !sets.failed && i < first + stored; i++) {
        const go_field_row_t *row = i < first ? &f->rows[i] : NULL;
        const char *field = row ? row->field : base->values[i - first].field;
        if (!field || (row && (row->kind != GO_FIELD_SET || !row->func)) ||
            (last && strcmp(last, field) == 0)) {
            continue;
        }
        last = field;
        const go_field_row_t *of = go_field_struct_row(&arena, structs, field);
        for (const char *name = of ? of->field : NULL;
             name && of < f->rows + structs_end && strcmp(of->field, name) == 0; of++) {
            if (of->field == name || strcmp(of->rel, of[-1].rel) != 0 ||
                go_text_cmp(of->caller, of[-1].caller) != 0) { /* once for a function */
                go_field_row_t set = *of;
                set.field = field;
                set.kind = GO_FIELD_SET;
                go_field_push(&sets, set);
            }
        }
    }
    cbm_ht_free(structs);
    cbm_arena_destroy(&arena);
    f->count = first; /* the struct rows are spent */
    go_field_row_t *grown = sets.count > 0 && !sets.failed
                                ? cbm_realloc(CBM_MEM_CLASS_RESOLVE, f->rows,
                                              (size_t)(first + sets.count) * sizeof(*f->rows))
                                : NULL;
    f->failed = f->failed || sets.failed || (sets.count > 0 && !grown);
    if (grown) {
        memcpy(&grown[first], sets.rows, (size_t)sets.count * sizeof(*grown));
        f->rows = grown;
        f->count = first + sets.count;
        qsort(f->rows, (size_t)f->count, sizeof(*f->rows), go_field_row_cmp);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, sets.rows);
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

/* The function a row stands in, or its File. */
static const cbm_gbuf_node_t *go_field_source(const cbm_pipeline_ctx_t *ctx,
                                              const go_field_row_t *row) {
    const cbm_gbuf_node_t *func = go_project_func(ctx, row->caller);
    return func ? func : cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, row->rel);
}

/* What the graph holds of one field given values by one function: the function
 * (or field) every value names and the method of a server that calls it, both ""
 * when they do not agree on one. */
typedef struct {
    const char *field;
    const char *func;
    const char *method;
    const char *caller; /* the function, or the File for a package variable */
} go_field_value_t;

static int go_field_value_cmp(const void *left, const void *right) {
    const go_field_value_t *a = left;
    const go_field_value_t *b = right;
    int c = strcmp(a->field, b->field);
    c = c ? c : strcmp(a->caller, b->caller);
    c = c ? c : strcmp(a->func, b->func);
    return c ? c : strcmp(a->method, b->method);
}

static bool go_field_same_value(const go_field_value_t *a, const go_field_value_t *b) {
    return strcmp(a->func, b->func) == 0 && strcmp(a->method, b->method) == 0;
}

/* Sort the values and leave one per field and caller. */
static int go_field_merge_values(go_field_value_t *values, int count) {
    if (count > SKIP_ONE) {
        qsort(values, (size_t)count, sizeof(*values), go_field_value_cmp);
    }
    int n = 0;
    for (int i = 0; i < count; i++) {
        go_field_value_t *last = n > 0 ? &values[n - SKIP_ONE] : NULL;
        if (!last || strcmp(last->field, values[i].field) != 0 ||
            strcmp(last->caller, values[i].caller) != 0) {
            values[n++] = values[i];
        } else if (!go_field_same_value(last, &values[i])) {
            last->func = "";
            last->method = "";
        }
    }
    return n;
}

/* The values among the sorted rows, one per field and caller, of the fields
 * that hold a project function or field somewhere (`stored`: or did). */
static int go_field_values(const cbm_pipeline_ctx_t *ctx, cbm_go_field_funcs_t *f,
                           const CBMHashTable *stored, go_field_value_t *out) {
    int n = 0;
    for (int i = 0; i < f->count && f->rows[i].kind == GO_FIELD_SET;) {
        int end = i;
        bool holds = stored && cbm_ht_get(stored, f->rows[i].field);
        while (end < f->count && f->rows[end].kind == GO_FIELD_SET &&
               strcmp(f->rows[end].field, f->rows[i].field) == 0) {
            holds = holds || go_project_value(ctx, f->rows[end].func);
            end++;
        }
        for (int r = i; r < end && holds; r++) {
            const go_field_row_t *row = &f->rows[r];
            if (r > i && row->site == f->rows[r - 1].site &&
                strcmp(row->rel, f->rows[r - 1].rel) == 0) {
                continue; /* the same place, read again */
            }
            const cbm_gbuf_node_t *func = go_project_value(ctx, row->func);
            const cbm_gbuf_node_t *caller = go_field_source(ctx, row);
            if (!caller) {
                f->failed = true;
                continue;
            }
            out[n++] =
                (go_field_value_t){row->field, func ? func->qualified_name : "",
                                   func && row->method ? row->method : "", caller->qualified_name};
        }
        i = end;
    }
    return go_field_merge_values(out, n);
}

static const char *go_field_name(const char *field_qn) {
    const char *dot = strrchr(field_qn, '.');
    return dot ? dot + SKIP_ONE : field_qn;
}

/* The values of one field, from *at on in the sorted `values`: the one value all
 * of them are, one without a function when they do not agree or the field's name
 * is `unowned`. False when none names a function. *at moves behind them. */
static bool go_field_answer(const go_field_value_t *values, int count, const CBMHashTable *unowned,
                            int *at, go_field_value_t *answer) {
    bool holds = false;
    *answer = values[*at];
    for (; *at < count && strcmp(values[*at].field, answer->field) == 0; (*at)++) {
        holds = holds || values[*at].func[0];
        if (!go_field_same_value(answer, &values[*at])) {
            answer->func = "";
            answer->method = "";
        }
    }
    if (cbm_ht_get(unowned, go_field_name(answer->field))) {
        answer->func = "";
        answer->method = "";
    }
    return holds;
}

/* field -> its one value, for the fields that have one; kept in `out`. */
static void go_field_answers(CBMHashTable *answers, const go_field_value_t *values, int count,
                             const CBMHashTable *unowned, go_field_value_t *out) {
    for (int at = 0; at < count; out++) {
        if (go_field_answer(values, count, unowned, &at, out) && out->func[0]) {
            cbm_ht_set(answers, out->field, out);
        }
    }
}

/* The function a use of `field` runs, through the fields its value is taken
 * from, or NULL. A `method` of the value counts for a server that calls the
 * function from it. */
static const char *go_field_func(const cbm_pipeline_ctx_t *ctx, const CBMHashTable *answers,
                                 const char *field, const char *method) {
    enum { MAX_FIELDS = 8 };
    const go_field_value_t *at = cbm_ht_get(answers, field);
    if (!at || (method && strcmp(at->method, method) != 0)) {
        return NULL;
    }
    for (int i = 0; at && i < MAX_FIELDS; i++) {
        if (go_project_func(ctx, at->func)) {
            return at->func;
        }
        at = cbm_ht_get(answers, at->func);
        at = at && !at->method[0] ? at : NULL; /* a server is no function to serve */
    }
    return NULL;
}

/* Whether both have the same fields, each of which holds a function and leads
 * where it led. */
static bool go_field_same_answers(const go_field_value_t *before, int before_count,
                                  const CBMHashTable *unowned_before, const go_field_value_t *after,
                                  int after_count, const CBMHashTable *unowned_after) {
    int b = 0;
    int a = 0;
    while (b < before_count && a < after_count) {
        if (strcmp(before[b].field, after[a].field) != 0) {
            return false;
        }
        go_field_value_t was;
        go_field_value_t is;
        if (!go_field_answer(before, before_count, unowned_before, &b, &was) ||
            !go_field_answer(after, after_count, unowned_after, &a, &is) ||
            !go_field_same_value(&was, &is)) {
            return false;
        }
    }
    return b == before_count && a == after_count;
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
        const char *method = values[i].method;
        snprintf(props, sizeof(props), "{\"strategy\":\"%s\",\"value\":\"%s\"%s%s%s}",
                 GO_FIELD_STRATEGY, esc, method[0] ? ",\"method\":\"" : "", method,
                 method[0] ? "\"" : "");
        cbm_gbuf_insert_edge(ctx->gbuf, caller->id, field->id, "WRITES", props);
    }
}

/* Add `names` (`"Create","List"`) to the File's properties. */
static bool go_field_mark_file(cbm_pipeline_ctx_t *ctx, CBMArena *arena, const char *rel,
                               const char *names) {
    cbm_gbuf_node_t *file =
        (cbm_gbuf_node_t *)cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, rel);
    size_t len = file && file->properties_json ? strlen(file->properties_json) : 0;
    if (len < PAIR_LEN || file->properties_json[len - SKIP_ONE] != '}') {
        return false;
    }
    const char *json = cbm_arena_sprintf(arena, "%.*s%s\"" CBM_PROP_GO_UNOWNED_SETS "\":[%s]}",
                                         (int)(len - SKIP_ONE), file->properties_json,
                                         len > PAIR_LEN ? "," : "", names);
    return json && cbm_gbuf_node_set_properties_json_mark_unchanged(file, json) == 0;
}

/* The names of the unowned rows from..to, those in `held` alone, as
 * `"Create","List"`; "" for none, NULL when memory ran out. */
static const char *go_field_unowned_names(CBMArena *arena, const cbm_go_field_funcs_t *f, int from,
                                          int to, const CBMHashTable *held) {
    size_t size = SKIP_ONE;
    for (int i = from; i < to; i++) {
        size += strlen(f->rows[i].field) + sizeof("\"\",");
    }
    char *names = cbm_arena_alloc(arena, size);
    char *at = names;
    for (int i = from; names && i < to; i++) {
        const char *name = f->rows[i].field;
        const size_t len = strlen(name);
        if (!cbm_ht_get(held, name)) {
            continue;
        }
        if (at > names) {
            *at++ = ',';
        }
        *at++ = '"';
        memcpy(at, name, len);
        at += len;
        *at++ = '"';
    }
    if (names) {
        *at = '\0';
    }
    return names;
}

/* Keep the unowned names of each file that are names of fields in `values`. */
static bool go_field_write_unowned(cbm_pipeline_ctx_t *ctx, const cbm_go_field_funcs_t *f,
                                   const go_field_value_t *values, int count) {
    int i = 0;
    while (i < f->count && f->rows[i].kind == GO_FIELD_SET) {
        i++;
    }
    if (i == f->count || f->rows[i].kind != GO_FIELD_UNOWNED) {
        return true;
    }
    CBMHashTable *held = cbm_ht_create(CBM_SZ_64);
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    for (int v = 0; held && v < count; v++) {
        const char *name = go_field_name(values[v].field);
        cbm_ht_set(held, name, (void *)name);
    }
    bool ok = held != NULL;
    while (ok && i < f->count && f->rows[i].kind == GO_FIELD_UNOWNED) {
        const char *rel = f->rows[i].rel;
        const int first = i;
        while (i < f->count && f->rows[i].kind == GO_FIELD_UNOWNED &&
               strcmp(f->rows[i].rel, rel) == 0) {
            i++;
        }
        const char *names = go_field_unowned_names(&arena, f, first, i, held);
        ok = names && (!names[0] || go_field_mark_file(ctx, &arena, rel, names));
    }
    cbm_arena_destroy(&arena);
    cbm_ht_free(held);
    return ok;
}

/* The edges by which a route has the very field of a use as its handler
 * (go_handler_field): the function in the field takes its place. */
static void go_field_drop_handlers(cbm_pipeline_ctx_t *ctx, const cbm_go_field_funcs_t *f,
                                   const CBMHashTable *answers) {
    const cbm_gbuf_edge_t **drop = NULL;
    int count = 0;
    int cap = 0;
    for (int i = 0; i < f->count; i++) {
        const go_field_row_t *use = &f->rows[i];
        const cbm_gbuf_node_t *route = use->route && go_field_func(ctx, answers, use->field, NULL)
                                           ? cbm_gbuf_find_by_qn(ctx->gbuf, use->route)
                                           : NULL;
        const cbm_gbuf_node_t *field = route ? cbm_gbuf_find_by_qn(ctx->gbuf, use->field) : NULL;
        const cbm_gbuf_edge_t **known = NULL;
        int known_count = 0;
        if (!field || cbm_gbuf_find_edges_by_target_type(ctx->gbuf, route->id, "HANDLES", &known,
                                                         &known_count) != 0) {
            continue;
        }
        for (int k = 0; k < known_count; k++) {
            if (known[k]->source_id != field->id) {
                continue;
            }
            if (count == cap) {
                cap = cap ? cap * PAIR_LEN : CBM_SZ_64;
                const cbm_gbuf_edge_t **grown =
                    cbm_realloc(CBM_MEM_CLASS_RESOLVE, (void *)drop, (size_t)cap * sizeof(*grown));
                if (!grown) {
                    cap = count;
                    break;
                }
                drop = grown;
            }
            drop[count++] = known[k];
        }
    }
    (void)cbm_gbuf_delete_edges(ctx->gbuf, drop, count);
    cbm_free(CBM_MEM_CLASS_RESOLVE, (void *)drop);
}

/* The registrations that name a handler of their own, as "<source> <route> <site>". */
typedef struct {
    CBMArena arena;
    CBMHashTable *set;
    const cbm_pipeline_ctx_t *ctx;
    const CBMHashTable *answers;
    bool failed;
} go_field_named_t;

static void go_field_note_named(int64_t source_id, int64_t route_id, uint32_t site,
                                const char *handler, void *ud) {
    go_field_named_t *named = ud;
    if (go_field_func(named->ctx, named->answers, handler, NULL)) {
        return; /* a field whose function takes its place */
    }
    const char *key = cbm_arena_sprintf(&named->arena, "%lld %lld %u", (long long)source_id,
                                        (long long)route_id, (unsigned)site);
    named->failed = named->failed || !key;
    if (key) {
        cbm_ht_set(named->set, key, (void *)key);
    }
}

static int go_field_link_route(cbm_pipeline_ctx_t *ctx, const go_field_row_t *use,
                               const cbm_gbuf_node_t *func, const go_field_named_t *named) {
    const cbm_gbuf_node_t *route = cbm_gbuf_find_by_qn(ctx->gbuf, use->route);
    const cbm_gbuf_node_t *source = go_field_source(ctx, use);
    if (!route || !source) {
        return 0;
    }
    char key[CBM_SZ_64];
    snprintf(key, sizeof(key), "%lld %lld %u", (long long)source->id, (long long)route->id,
             (unsigned)use->site);
    if (cbm_ht_get(named->set, key)) {
        return 0;
    }
    char esc[CBM_SZ_512];
    char props[CBM_SZ_1K];
    cbm_json_escape(esc, sizeof(esc), func->qualified_name);
    snprintf(props, sizeof(props), "{\"handler\":\"%s\"}", esc);
    cbm_gbuf_note_handler(ctx->gbuf, source->id, route->id, use->site, func->qualified_name);
    return cbm_gbuf_insert_edge(ctx->gbuf, func->id, route->id, "HANDLES", props) > 0;
}

static int go_field_link_use(cbm_pipeline_ctx_t *ctx, const go_field_row_t *use,
                             const char *func_qn, const go_field_named_t *named) {
    const cbm_gbuf_node_t *func = cbm_gbuf_find_by_qn(ctx->gbuf, func_qn);
    if (!func) {
        return 0;
    }
    if (use->route) {
        return go_field_link_route(ctx, use, func, named);
    }
    const cbm_gbuf_node_t *caller = go_project_func(ctx, use->caller);
    if (!caller || caller->id == func->id) {
        return 0;
    }
    char esc[CBM_SZ_512];
    char props[CBM_SZ_1K];
    cbm_json_escape(esc, sizeof(esc), go_field_name(use->field));
    snprintf(props, sizeof(props),
             "{\"callee\":\"%s\",\"confidence\":0.90,\"strategy\":\"%s\",\"candidates\":1}", esc,
             GO_FIELD_STRATEGY);
    return cbm_gbuf_insert_edge(ctx->gbuf, caller->id, func->id, "CALLS", props) > 0;
}

/* Lead every use of a field in `answers` to its function; the number of links. */
static int go_field_link_uses(cbm_pipeline_ctx_t *ctx, const cbm_go_field_funcs_t *f,
                              const CBMHashTable *answers) {
    go_field_named_t named = {.set = cbm_ht_create(CBM_SZ_64), .ctx = ctx, .answers = answers};
    cbm_arena_init_lazy(&named.arena, CBM_SZ_4K);
    if (named.set) {
        cbm_gbuf_foreach_handler(ctx->gbuf, go_field_note_named, &named);
    }
    int linked = 0;
    for (int i = 0; named.set && !named.failed && i < f->count; i++) {
        const go_field_row_t *use = &f->rows[i];
        const char *func =
            use->kind == GO_FIELD_USE ? go_field_func(ctx, answers, use->field, use->method) : NULL;
        linked += func ? go_field_link_use(ctx, use, func, &named) : 0;
    }
    cbm_ht_free(named.set);
    cbm_arena_destroy(&named.arena);
    return linked;
}

/* The values a repair leaves the project with, and the unowned names. */
typedef struct {
    go_field_value_t *values;
    int count;
    CBMHashTable *unowned;
} go_field_state_t;

static bool go_field_state_new(go_field_state_t *st, size_t values) {
    st->values = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (values + SKIP_ONE) * sizeof(*st->values));
    st->unowned = cbm_ht_create(CBM_SZ_64);
    return st->values && st->unowned;
}

static void go_field_state_free(go_field_state_t *st) {
    cbm_free(CBM_MEM_CLASS_RESOLVE, st->values);
    cbm_ht_free(st->unowned);
}

/* What the store holds: all of it, or what stays when the re-read files go. */
static void go_field_add_stored(go_field_state_t *st, const cbm_go_field_base_t *base, bool all) {
    for (int i = 0; i < base->value_count; i++) {
        const cbm_go_field_value_row_t *row = &base->values[i];
        if (all || !row->reread) {
            st->values[st->count++] =
                (go_field_value_t){row->field, row->func, row->method, row->caller};
        }
    }
    for (int i = 0; i < base->unowned_count; i++) {
        if (all || !base->unowned[i].reread) {
            cbm_ht_set(st->unowned, base->unowned[i].name, (void *)base->unowned[i].name);
        }
    }
    st->count = go_field_merge_values(st->values, st->count);
}

/* Read the rows into `now`, on top of what a repair keeps. False when memory
 * ran out or, in a repair, when a field no longer leads where it led. */
static bool go_field_join(cbm_pipeline_ctx_t *ctx, cbm_go_field_funcs_t *f, go_field_state_t *fresh,
                          go_field_state_t *now) {
    const cbm_go_field_base_t *base = ctx->go_field_base;
    size_t stored_count = base ? (size_t)base->value_count : 0;
    go_field_state_t before = {0};
    CBMHashTable *stored = base ? cbm_ht_create(CBM_SZ_64) : NULL;
    bool ok = go_field_state_new(fresh, (size_t)f->count) &&
              go_field_state_new(now, (size_t)f->count + stored_count) &&
              (!base || (stored && go_field_state_new(&before, stored_count)));
    if (ok) {
        for (size_t i = 0; i < stored_count; i++) {
            cbm_ht_set(stored, base->values[i].field, (void *)base->values[i].field);
        }
        if (base) {
            go_field_add_stored(&before, base, true);
            go_field_add_stored(now, base, false);
        }
        fresh->count = go_field_values(ctx, f, stored, fresh->values);
        memcpy(&now->values[now->count], fresh->values,
               (size_t)fresh->count * sizeof(*fresh->values));
        now->count = go_field_merge_values(now->values, now->count + fresh->count);
        for (int i = 0; i < f->count; i++) {
            if (f->rows[i].kind == GO_FIELD_UNOWNED) {
                cbm_ht_set(now->unowned, f->rows[i].field, (void *)f->rows[i].field);
            }
        }
        ok = !f->failed &&
             (!base || go_field_same_answers(before.values, before.count, before.unowned,
                                             now->values, now->count, now->unowned));
    }
    cbm_ht_free(stored);
    go_field_state_free(&before);
    return ok;
}

void cbm_pipeline_go_field_funcs_link(cbm_pipeline_ctx_t *ctx) {
    cbm_go_field_funcs_t *f = ctx->go_field_funcs;
    ctx->go_field_funcs = NULL;
    const cbm_go_field_base_t *base = ctx->go_field_base;
    if (!f || (f->count == 0 && !f->failed && (!base || base->value_count == 0))) {
        cbm_go_field_funcs_free(f);
        return;
    }
    go_field_sort_rows(f);
    go_field_open_structs(f, base);
    go_field_state_t fresh = {0};
    go_field_state_t now = {0};
    CBMHashTable *answers = go_field_join(ctx, f, &fresh, &now) ? cbm_ht_create(CBM_SZ_64) : NULL;
    int linked = 0;
    go_field_value_t *held =
        cbm_calloc(CBM_MEM_CLASS_RESOLVE, ((size_t)now.count + SKIP_ONE) * sizeof(*held));
    if (answers && held && go_field_write_unowned(ctx, f, now.values, now.count)) {
        go_field_answers(answers, now.values, now.count, now.unowned, held);
        go_field_write_values(ctx, fresh.values, fresh.count);
        go_field_drop_handlers(ctx, f, answers);
        linked = go_field_link_uses(ctx, f, answers);
    } else {
        cbm_ht_free(answers);
        answers = NULL;
    }
    ctx->go_field_values_changed = base && !answers;
    char num[CBM_SZ_32];
    snprintf(num, sizeof(num), "%d", linked);
    cbm_log_info("pass.done", "pass", "go_field_funcs", "linked", num);
    cbm_ht_free(answers);
    cbm_free(CBM_MEM_CLASS_RESOLVE, held);
    go_field_state_free(&now);
    go_field_state_free(&fresh);
    cbm_go_field_funcs_free(f);
}
