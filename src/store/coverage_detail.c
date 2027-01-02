/*
 * coverage_detail.c: compact stored form of `unresolved_calls` rows and the
 * reconstruction of their documented text. See coverage_detail.h.
 */
#include "store/coverage_detail.h"

#include "foundation/hash_table.h"

#include <yyjson/yyjson.h>

#include <string.h>

enum {
    DETAIL_VERSION = 2,
    SITE_CALLER = 0,
    SITE_LEAF = 1,
    SITE_START = 2,
    SITE_END = 3,
    SITE_ORIGIN = 4,
    SITE_REASON = 5,
    SITE_LINE = 6,
    SITE_CANDIDATE = 7,
    SITE_FIELDS = 7,
    SITE_FIELDS_WITH_CANDIDATE = 8,
    LIST_ENTRY_FRAME_BYTES = 3, /* two quotes and a separator */
    JSON_CONTROL_BOUNDARY = 0x20,
    JSON_CONTROL_ESCAPE_BYTES = 6,
    JSON_ESCAPE_BYTES = 2,
    JSON_RAW_CHAR_BYTES = 1,
    SITE_TEXT_BYTES = 80, /* a documented site's keys and punctuation */
    UTF8_CONTINUATION_BITS = 6
};

/* The writer's fallback for a string that is not valid UTF-8: each such byte
 * becomes an escaped U+FFFD and every other non-ASCII character is escaped
 * too (cbm_json_write_text). The documented text was written the same way. */
static const yyjson_write_flag ESCAPED_WRITE =
    YYJSON_WRITE_ALLOW_INVALID_UNICODE | YYJSON_WRITE_ESCAPE_UNICODE;

/* yyjson allocates through the memory core, charged to the class the row's
 * owner gives: the capture (RESOLVE), the store's reads (STORE), anything else
 * OTHER. One callback set per class, so no class travels through ctx. */
#define DETAIL_ALLOCATOR(tag, cls)                                                          \
    static void *detail_malloc_##tag(void *ctx, size_t size) {                              \
        (void)ctx;                                                                          \
        return cbm_alloc(cls, size);                                                        \
    }                                                                                       \
    static void *detail_realloc_##tag(void *ctx, void *ptr, size_t old_size, size_t size) { \
        (void)ctx;                                                                          \
        (void)old_size;                                                                     \
        return cbm_realloc(cls, ptr, size);                                                 \
    }                                                                                       \
    static void detail_free_##tag(void *ctx, void *ptr) {                                   \
        (void)ctx;                                                                          \
        cbm_free(cls, ptr);                                                                 \
    }

DETAIL_ALLOCATOR(resolve, CBM_MEM_CLASS_RESOLVE)
DETAIL_ALLOCATOR(store, CBM_MEM_CLASS_STORE)
DETAIL_ALLOCATOR(other, CBM_MEM_CLASS_OTHER)

static cbm_mem_class_t detail_class(cbm_mem_class_t cls) {
    return cls == CBM_MEM_CLASS_RESOLVE || cls == CBM_MEM_CLASS_STORE ? cls : CBM_MEM_CLASS_OTHER;
}

static yyjson_alc detail_allocator(cbm_mem_class_t cls) {
    switch (detail_class(cls)) {
    case CBM_MEM_CLASS_RESOLVE:
        return (yyjson_alc){detail_malloc_resolve, detail_realloc_resolve, detail_free_resolve,
                            NULL};
    case CBM_MEM_CLASS_STORE:
        return (yyjson_alc){detail_malloc_store, detail_realloc_store, detail_free_store, NULL};
    default:
        return (yyjson_alc){detail_malloc_other, detail_realloc_other, detail_free_other, NULL};
    }
}

struct cbm_unresolved_detail {
    cbm_mem_class_t cls;
    yyjson_alc alc;
    yyjson_mut_doc *doc;
    yyjson_mut_val *root;
    yyjson_mut_val *header;
    yyjson_mut_val *callers;
    yyjson_mut_val *reasons;
    yyjson_mut_val *leaves;
    yyjson_mut_val *candidates;
    /* String -> position + 1. Keys are the copies the document owns. */
    CBMHashTable *caller_index;
    CBMHashTable *reason_index;
    CBMHashTable *leaf_index;
    CBMHashTable *candidate_index;
    size_t caller_count;
    size_t reason_count;
    size_t leaf_count;
    size_t candidate_count;
    size_t entries;
    size_t unlisted_bytes; /* JSON bytes of the names only unlisted sites brought */
};

cbm_unresolved_detail_t *cbm_unresolved_detail_new(cbm_mem_class_t cls) {
    cls = detail_class(cls);
    cbm_unresolved_detail_t *d = cbm_calloc(cls, sizeof(*d));
    if (!d) {
        return NULL;
    }
    d->cls = cls;
    d->alc = detail_allocator(cls);
    d->doc = yyjson_mut_doc_new(&d->alc);
    d->caller_index = cbm_ht_create_in(cls, 0);
    d->reason_index = cbm_ht_create_in(cls, 0);
    d->leaf_index = cbm_ht_create_in(cls, 0);
    d->candidate_index = cbm_ht_create_in(cls, 0);
    if (d->doc) {
        d->root = yyjson_mut_arr(d->doc);
        d->header = yyjson_mut_obj(d->doc);
        d->callers = yyjson_mut_arr(d->doc);
        d->reasons = yyjson_mut_arr(d->doc);
        d->leaves = yyjson_mut_arr(d->doc);
        d->candidates = yyjson_mut_arr(d->doc);
    }
    bool ok = d->doc && d->caller_index && d->reason_index && d->leaf_index && d->candidate_index &&
              d->root && d->header && d->callers && d->reasons && d->leaves && d->candidates;
    if (ok) {
        yyjson_mut_doc_set_root(d->doc, d->root);
        ok = yyjson_mut_obj_add_uint(d->doc, d->header, "v", DETAIL_VERSION) &&
             yyjson_mut_obj_add_val(d->doc, d->header, "callers", d->callers) &&
             yyjson_mut_obj_add_val(d->doc, d->header, "reasons", d->reasons) &&
             yyjson_mut_obj_add_val(d->doc, d->header, "leaves", d->leaves) &&
             yyjson_mut_obj_add_val(d->doc, d->header, "candidates", d->candidates) &&
             yyjson_mut_arr_add_val(d->root, d->header);
    }
    if (!ok) {
        cbm_unresolved_detail_free(d);
        return NULL;
    }
    return d;
}

void cbm_unresolved_detail_free(cbm_unresolved_detail_t *d) {
    if (!d) {
        return;
    }
    if (d->caller_index) {
        cbm_ht_free(d->caller_index);
    }
    if (d->reason_index) {
        cbm_ht_free(d->reason_index);
    }
    if (d->leaf_index) {
        cbm_ht_free(d->leaf_index);
    }
    if (d->candidate_index) {
        cbm_ht_free(d->candidate_index);
    }
    if (d->doc) {
        yyjson_mut_doc_free(d->doc);
    }
    cbm_free(d->cls, d);
}

/* Position of `text` in `list`, appending it on first use. */
static bool detail_intern(cbm_unresolved_detail_t *d, CBMHashTable *index, yyjson_mut_val *list,
                          size_t *count, const char *text, uint64_t *position) {
    void *found = cbm_ht_get(index, text);
    if (found) {
        *position = (uint64_t)(uintptr_t)found - 1;
        return true;
    }
    yyjson_mut_val *copy = yyjson_mut_strcpy(d->doc, text);
    if (!copy || !yyjson_mut_arr_append(list, copy)) {
        return false;
    }
    *position = *count;
    (*count)++;
    cbm_ht_set(index, yyjson_mut_get_str(copy), (void *)(uintptr_t)(*position + 1));
    return cbm_ht_has(index, yyjson_mut_get_str(copy));
}

bool cbm_unresolved_detail_add_site(cbm_unresolved_detail_t *d, const char *caller,
                                    const char *leaf, uint32_t start_byte, uint32_t end_byte,
                                    uint32_t source_origin, const char *reason, int line,
                                    const char *candidate) {
    if (!d || !caller || !leaf || !reason) {
        return false;
    }
    uint64_t caller_at = 0;
    uint64_t reason_at = 0;
    uint64_t leaf_at = 0;
    if (!detail_intern(d, d->caller_index, d->callers, &d->caller_count, caller, &caller_at) ||
        !detail_intern(d, d->reason_index, d->reasons, &d->reason_count, reason, &reason_at) ||
        !detail_intern(d, d->leaf_index, d->leaves, &d->leaf_count, leaf, &leaf_at)) {
        return false;
    }
    yyjson_mut_val *site = yyjson_mut_arr(d->doc);
    bool ok = site && yyjson_mut_arr_add_uint(d->doc, site, caller_at) &&
              yyjson_mut_arr_add_uint(d->doc, site, leaf_at) &&
              yyjson_mut_arr_add_uint(d->doc, site, start_byte) &&
              yyjson_mut_arr_add_uint(d->doc, site, end_byte) &&
              yyjson_mut_arr_add_uint(d->doc, site, source_origin) &&
              yyjson_mut_arr_add_uint(d->doc, site, reason_at) &&
              yyjson_mut_arr_add_int(d->doc, site, line > 0 ? line : 0);
    if (ok && candidate) {
        uint64_t candidate_at = 0;
        ok = detail_intern(d, d->candidate_index, d->candidates, &d->candidate_count, candidate,
                           &candidate_at) &&
             yyjson_mut_arr_add_uint(d->doc, site, candidate_at);
    }
    ok = ok && yyjson_mut_arr_append(d->root, site);
    if (ok) {
        d->entries++;
    }
    return ok;
}

/* A name's bytes in a header list: the string with its escapes, its quotes and
 * the separator before it. */
static size_t detail_list_entry_bytes(const char *text) {
    size_t bytes = LIST_ENTRY_FRAME_BYTES;
    for (const unsigned char *c = (const unsigned char *)text; *c; c++) {
        if (*c < JSON_CONTROL_BOUNDARY) {
            bytes += JSON_CONTROL_ESCAPE_BYTES;
        } else if (*c == '"' || *c == '\\') {
            bytes += JSON_ESCAPE_BYTES;
        } else {
            bytes += JSON_RAW_CHAR_BYTES;
        }
    }
    return bytes;
}

/* Intern `text` for an unlisted site, counting its bytes when it is new. */
static bool detail_intern_unlisted(cbm_unresolved_detail_t *d, CBMHashTable *index,
                                   yyjson_mut_val *list, size_t *count, const char *text) {
    size_t before = *count;
    uint64_t at = 0;
    if (!detail_intern(d, index, list, count, text, &at)) {
        return false;
    }
    if (*count != before) {
        d->unlisted_bytes += detail_list_entry_bytes(text);
    }
    return true;
}

bool cbm_unresolved_detail_add_unlisted(cbm_unresolved_detail_t *d, const char *leaf,
                                        const char *candidate) {
    if (!d || !leaf) {
        return false;
    }
    return detail_intern_unlisted(d, d->leaf_index, d->leaves, &d->leaf_count, leaf) &&
           (!candidate || detail_intern_unlisted(d, d->candidate_index, d->candidates,
                                                 &d->candidate_count, candidate));
}

/* Continuation bytes after a UTF-8 lead byte, and the bits the lead carries;
 * -1 for a byte that starts no sequence. */
static int utf8_more(unsigned char lead, uint32_t *bits) {
    if (lead < 0x80) {
        *bits = lead;
        return 0;
    }
    if ((lead & 0xE0) == 0xC0) {
        *bits = lead & 0x1FU;
        return 1;
    }
    if ((lead & 0xF0) == 0xE0) {
        *bits = lead & 0x0FU;
        return 2;
    }
    if ((lead & 0xF8) == 0xF0) {
        *bits = lead & 0x07U;
        return 3;
    }
    return -1;
}

/* Move *at past one valid UTF-8 sequence: no overlong form, no surrogate,
 * nothing past the last code point. False when there is none. */
static bool utf8_skip(const unsigned char **at) {
    static const uint32_t least[] = {0x0, 0x80, 0x800, 0x10000};
    static const uint32_t last_point = 0x10FFFF;
    uint32_t point = 0;
    int more = utf8_more(**at, &point);
    if (more < 0) {
        return false;
    }
    (*at)++;
    for (int n = 0; n < more; n++, (*at)++) {
        if ((**at & 0xC0) != 0x80) {
            return false;
        }
        point = (point << UTF8_CONTINUATION_BITS) | (**at & 0x3FU);
    }
    bool surrogate = point >= 0xD800 && point <= 0xDFFF;
    return point >= least[more] && point <= last_point && !surrogate;
}

static bool is_utf8(const char *text) {
    const unsigned char *at = (const unsigned char *)text;
    while (*at) {
        if (!utf8_skip(&at)) {
            return false;
        }
    }
    return true;
}

bool cbm_unresolved_detail_can_name(const char *leaf, const char *candidate) {
    bool named = (leaf && leaf[0]) || (candidate && candidate[0]);
    return named && (!leaf || is_utf8(leaf)) && (!candidate || is_utf8(candidate));
}

size_t cbm_unresolved_detail_unlisted_bytes(const cbm_unresolved_detail_t *d) {
    return d ? d->unlisted_bytes : 0;
}

bool cbm_unresolved_detail_mark_complete(cbm_unresolved_detail_t *d) {
    return d && yyjson_mut_obj_add_uint(d->doc, d->header, "all", 1);
}

bool cbm_unresolved_detail_add_truncated(cbm_unresolved_detail_t *d) {
    if (!d) {
        return false;
    }
    yyjson_mut_val *marker = yyjson_mut_obj(d->doc);
    bool ok = marker && yyjson_mut_obj_add_bool(d->doc, marker, "truncated", true) &&
              yyjson_mut_arr_append(d->root, marker);
    if (ok) {
        d->entries++;
    }
    return ok;
}

size_t cbm_unresolved_detail_count(const cbm_unresolved_detail_t *d) {
    return d ? d->entries : 0;
}

/* The writer hands back its working buffer, sized by its estimates and grown
 * in steps of half its size; a row is kept until it is persisted, so it keeps
 * only the bytes it holds. */
static char *detail_exact_copy(cbm_mem_class_t cls, char *json, size_t json_len, size_t *len) {
    if (!json) {
        return NULL;
    }
    char *exact = cbm_alloc(cls, json_len + 1);
    if (exact) {
        memcpy(exact, json, json_len + 1);
        if (len) {
            *len = json_len;
        }
    }
    cbm_free(cls, json);
    return exact;
}

char *cbm_unresolved_detail_write(cbm_unresolved_detail_t *d, size_t *len, bool *escaped) {
    if (escaped) {
        *escaped = false;
    }
    if (!d) {
        return NULL;
    }
    yyjson_write_err err = {0};
    size_t json_len = 0;
    char *json = yyjson_mut_write_opts(d->doc, 0, &d->alc, &json_len, &err);
    if (json || err.code != YYJSON_WRITE_ERROR_INVALID_STRING) {
        return detail_exact_copy(d->cls, json, json_len, len);
    }
    /* Record the fallback, so the documented text is rebuilt with it. */
    if (!yyjson_mut_obj_add_uint(d->doc, d->header, "u", 1)) {
        return NULL;
    }
    if (escaped) {
        *escaped = true;
    }
    json = yyjson_mut_write_opts(d->doc, ESCAPED_WRITE, &d->alc, &json_len, NULL);
    return detail_exact_copy(d->cls, json, json_len, len);
}

/* --- Reconstruction --------------------------------------------- */

static const char COMPACT_PREFIX[] = "[{\"v\":";

bool cbm_unresolved_detail_is_compact(const char *detail) {
    return detail && strncmp(detail, COMPACT_PREFIX, sizeof(COMPACT_PREFIX) - 1) == 0;
}

static bool text_copy(yyjson_mut_doc *doc, yyjson_mut_val *obj, const char *key,
                      yyjson_val *value) {
    return yyjson_is_str(value) &&
           yyjson_mut_obj_add_strncpy(doc, obj, key, yyjson_get_str(value), yyjson_get_len(value));
}

/* A header list: strings only, so a position is read in constant time. */
static bool is_string_list(yyjson_val *list) {
    size_t idx;
    size_t max;
    yyjson_val *entry;
    if (!yyjson_is_arr(list)) {
        return false;
    }
    yyjson_arr_foreach(list, idx, max, entry) {
        if (!yyjson_is_str(entry)) {
            return false;
        }
    }
    return true;
}

/* Take `bytes` from what the rebuilt text may still hold. */
static bool take_text(size_t *left, size_t bytes) {
    if (bytes > *left) {
        return false;
    }
    *left -= bytes;
    return true;
}

/* One compact site back to its documented object, keys in the writer's order.
 * The names a site repeats count against `left` before they are copied. */
static yyjson_mut_val *site_object(yyjson_mut_doc *doc, yyjson_val *site, yyjson_val *callers,
                                   yyjson_val *reasons, yyjson_val *leaves, yyjson_val *candidates,
                                   size_t *left) {
    size_t fields = yyjson_arr_size(site);
    if (fields != SITE_FIELDS && fields != SITE_FIELDS_WITH_CANDIDATE) {
        return NULL;
    }
    yyjson_val *caller_at = yyjson_arr_get(site, SITE_CALLER);
    yyjson_val *leaf_at = yyjson_arr_get(site, SITE_LEAF);
    yyjson_val *reason_at = yyjson_arr_get(site, SITE_REASON);
    yyjson_val *start = yyjson_arr_get(site, SITE_START);
    yyjson_val *end = yyjson_arr_get(site, SITE_END);
    yyjson_val *origin = yyjson_arr_get(site, SITE_ORIGIN);
    yyjson_val *line = yyjson_arr_get(site, SITE_LINE);
    if (!yyjson_is_uint(caller_at) || !yyjson_is_uint(leaf_at) || !yyjson_is_uint(reason_at) ||
        !yyjson_is_uint(start) || !yyjson_is_uint(end) || !yyjson_is_uint(origin) ||
        !yyjson_is_int(line) || yyjson_get_uint(caller_at) >= yyjson_arr_size(callers) ||
        yyjson_get_uint(leaf_at) >= yyjson_arr_size(leaves) ||
        yyjson_get_uint(reason_at) >= yyjson_arr_size(reasons)) {
        return NULL;
    }
    yyjson_val *caller = yyjson_arr_get(callers, yyjson_get_uint(caller_at));
    yyjson_val *leaf = yyjson_arr_get(leaves, yyjson_get_uint(leaf_at));
    yyjson_val *reason = yyjson_arr_get(reasons, yyjson_get_uint(reason_at));
    if (!take_text(left, SITE_TEXT_BYTES) || !take_text(left, yyjson_get_len(caller)) ||
        !take_text(left, yyjson_get_len(leaf)) || !take_text(left, yyjson_get_len(reason))) {
        return NULL;
    }
    yyjson_mut_val *obj = yyjson_mut_obj(doc);
    bool ok = obj && text_copy(doc, obj, "caller", caller) && text_copy(doc, obj, "leaf", leaf) &&
              yyjson_mut_obj_add_uint(doc, obj, "start_byte", yyjson_get_uint(start)) &&
              yyjson_mut_obj_add_uint(doc, obj, "end_byte", yyjson_get_uint(end)) &&
              yyjson_mut_obj_add_uint(doc, obj, "source_origin", yyjson_get_uint(origin)) &&
              text_copy(doc, obj, "reason", reason);
    int64_t line_number = yyjson_get_sint(line);
    if (ok && line_number > 0) {
        ok = yyjson_mut_obj_add_int(doc, obj, "line", line_number);
    }
    if (ok && fields == SITE_FIELDS_WITH_CANDIDATE) {
        yyjson_val *candidate_at = yyjson_arr_get(site, SITE_CANDIDATE);
        yyjson_val *candidate = yyjson_is_uint(candidate_at)
                                    ? yyjson_arr_get(candidates, yyjson_get_uint(candidate_at))
                                    : NULL;
        ok = candidate && take_text(left, yyjson_get_len(candidate)) &&
             text_copy(doc, obj, "candidate", candidate);
    }
    return ok ? obj : NULL;
}

static bool is_truncated_marker(yyjson_val *value) {
    return yyjson_is_obj(value) && yyjson_obj_size(value) == 1 &&
           yyjson_get_bool(yyjson_obj_get(value, "truncated")) &&
           yyjson_is_true(yyjson_obj_get(value, "truncated"));
}

/* Rebuild the documented array from a parsed compact row; false if malformed. */
static bool documented_rows(yyjson_mut_doc *out, yyjson_val *root, bool *escaped) {
    yyjson_val *header = yyjson_arr_get_first(root);
    yyjson_val *version = yyjson_obj_get(header, "v");
    yyjson_val *callers = yyjson_obj_get(header, "callers");
    yyjson_val *reasons = yyjson_obj_get(header, "reasons");
    yyjson_val *leaves = yyjson_obj_get(header, "leaves");
    yyjson_val *candidates = yyjson_obj_get(header, "candidates");
    yyjson_val *flag = yyjson_obj_get(header, "u");
    if (!yyjson_is_obj(header) || !yyjson_is_uint(version) ||
        yyjson_get_uint(version) != DETAIL_VERSION || !is_string_list(callers) ||
        !is_string_list(reasons) || !is_string_list(leaves) || !is_string_list(candidates) ||
        (flag && !yyjson_is_uint(flag))) {
        return false;
    }
    *escaped = flag && yyjson_get_uint(flag) == 1;
    yyjson_mut_val *sites = yyjson_mut_arr(out);
    if (!sites) {
        return false;
    }
    yyjson_mut_doc_set_root(out, sites);
    size_t left = CBM_UNRESOLVED_DETAIL_TEXT_MAX;
    size_t idx;
    size_t max;
    yyjson_val *entry;
    yyjson_arr_foreach(root, idx, max, entry) {
        if (idx == 0) {
            continue;
        }
        yyjson_mut_val *documented = NULL;
        if (yyjson_is_arr(entry)) {
            documented = site_object(out, entry, callers, reasons, leaves, candidates, &left);
        } else if (is_truncated_marker(entry)) {
            documented = yyjson_mut_obj(out);
            if (documented && !yyjson_mut_obj_add_bool(out, documented, "truncated", true)) {
                documented = NULL;
            }
        }
        if (!documented || !yyjson_mut_arr_append(sites, documented)) {
            return false;
        }
    }
    return true;
}

char *cbm_unresolved_detail_text(const char *detail, cbm_mem_class_t cls, size_t *len) {
    if (!cbm_unresolved_detail_is_compact(detail)) {
        return NULL;
    }
    yyjson_alc alc = detail_allocator(detail_class(cls));
    yyjson_doc *stored = yyjson_read_opts((char *)(void *)(size_t)(const void *)detail,
                                          strlen(detail), 0, &alc, NULL);
    yyjson_val *root = stored ? yyjson_doc_get_root(stored) : NULL;
    yyjson_mut_doc *out = yyjson_is_arr(root) ? yyjson_mut_doc_new(&alc) : NULL;
    bool escaped = false;
    char *text = NULL;
    if (out && documented_rows(out, root, &escaped)) {
        text = yyjson_mut_write_opts(out, escaped ? ESCAPED_WRITE : 0, &alc, len, NULL);
    }
    if (out) {
        yyjson_mut_doc_free(out);
    }
    if (stored) {
        yyjson_doc_free(stored);
    }
    return text;
}
