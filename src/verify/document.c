/* Schema 1 describes the external effects and the parameter types of a
 * whole restricted function. Never discard unknown fields, reinterpret a
 * declared profile, fetch paths from an embedded claim, or evaluate text. */
#include "document.h"
#include <stdio.h>
#include <string.h>
#include <yyjson/yyjson.h>

static const char *string(yyjson_val *v) {
    const char *s = yyjson_get_str(v);
    return s && *s && strlen(s) == yyjson_get_len(v) ? s : NULL;
}

static bool copy_field(yyjson_val *v, char *dest, size_t cap) {
    const char *s = string(v);
    if (!s || strlen(s) >= cap)
        return false;
    memcpy(dest, s, strlen(s) + 1);
    return true;
}

static bool fields(yyjson_val *o, const char *const *keys, size_t count) {
    if (!yyjson_is_obj(o) || yyjson_obj_size(o) > count)
        return false;
    size_t i, n;
    yyjson_val *k, *v;
    yyjson_obj_foreach(o, i, n, k, v) {
        const char *key = string(k);
        if (!key || yyjson_obj_get(o, key) != v)
            return false;
        size_t j = 0;
        while (j < count && strcmp(key, keys[j]))
            j++;
        if (j == count)
            return false;
    }
    return true;
}

/* Prevent a parenthesis opened in one assertion from capturing an adjacent
 * assertion. Each element must be an independent grammatical unit. */
static bool balanced(const char *text) {
    int depth = 0;
    for (const char *p = text; *p; p++) {
        if (*p == '(')
            depth++;
        else if (*p == ')' && --depth < 0)
            return false;
    }
    return depth == 0;
}

static bool expressions(yyjson_val *v, char *dest, size_t cap) {
    size_t count = yyjson_arr_size(v);
    if (!count || count > HV_REQUIRES)
        return false;
    size_t used = 0;
    for (size_t i = 0; i < count; i++) {
        const char *s = string(yyjson_arr_get(v, i));
        if (!s || !balanced(s))
            return false;
        int n =
            snprintf(dest + used, cap - used, count == 1 ? "%s%s" : "%s(%s)", i ? " && " : "", s);
        if (n < 0 || (size_t)n >= cap - used)
            return false;
        used += (size_t)n;
    }
    return true;
}

static const char *type_name(const char *lang) {
    if (!strcmp(lang, "c") || !strcmp(lang, "python"))
        return "int";
    if (!strcmp(lang, "rust"))
        return "i32";
    if (!strcmp(lang, "typescript"))
        return "number";
    return NULL;
}

static bool subject(hv_document *d, yyjson_val *s, const char *file) {
    static const char *const keys[] = {"language", "symbol", "signature", "parameters", "file"};
    if (!fields(s, keys, sizeof(keys) / sizeof(*keys)) ||
        !copy_field(yyjson_obj_get(s, "language"), d->language, sizeof(d->language)) ||
        !copy_field(yyjson_obj_get(s, "symbol"), d->symbol, sizeof(d->symbol)) ||
        !copy_field(yyjson_obj_get(s, "signature"), d->signature, sizeof(d->signature)) ||
        !type_name(d->language))
        return false;
    yyjson_val *path = yyjson_obj_get(s, "file");
    if (file ? !yyjson_equals_str(path, file) : path != NULL)
        return false;
    yyjson_val *names = yyjson_obj_get(s, "parameters");
    d->params = -1;
    if (names) {
        if (!yyjson_is_arr(names) || yyjson_arr_size(names) > HV_PARAMS)
            return false;
        d->params = (int)yyjson_arr_size(names);
        for (int i = 0; i < d->params; i++) {
            if (!copy_field(yyjson_arr_get(names, (size_t)i), d->names[i], HV_NAME))
                return false;
        }
    }
    return true;
}

static bool decode(hv_document *out, yyjson_val *o, const char *file) {
    static const char *const keys[] = {"schema", "id",          "subject",  "profile",
                                       "writes", "termination", "requires", "ensures"};
    if (!fields(o, keys, sizeof(keys) / sizeof(*keys)) || yyjson_obj_size(o) != 8)
        return false;
    yyjson_val *schema = yyjson_obj_get(o, "schema");
    yyjson_val *writes = yyjson_obj_get(o, "writes");
    yyjson_val *term = yyjson_obj_get(o, "termination");
    if (!yyjson_is_uint(schema) || yyjson_get_uint(schema) != 1 || !yyjson_is_arr(writes) ||
        yyjson_arr_size(writes) || !copy_field(yyjson_obj_get(o, "id"), out->id, sizeof(out->id)) ||
        out->id[strspn(out->id,
                       "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")] ||
        !subject(out, yyjson_obj_get(o, "subject"), file))
        return false;
    snprintf(out->profile, sizeof(out->profile), "%s.i32.pure.v1", out->language);
    out->total = yyjson_equals_str(term, "total");
    return (out->total || yyjson_equals_str(term, "partial")) &&
           yyjson_equals_str(yyjson_obj_get(o, "profile"), out->profile) &&
           expressions(yyjson_obj_get(o, "requires"), out->pre, sizeof(out->pre)) &&
           expressions(yyjson_obj_get(o, "ensures"), out->post, sizeof(out->post));
}

bool hv_read_document(hv_document *out, const char *text, const char *file) {
    if (!out || !text || !*text || strlen(text) > 16384)
        return false;
    memset(out, 0, sizeof(*out));
    yyjson_doc *input = yyjson_read(text, strlen(text), 0);
    bool ok = input && decode(out, yyjson_doc_get_root(input), file);
    yyjson_doc_free(input);
    if (ok)
        out->encoded = text;
    return ok;
}

bool hv_document_matches(const hv_document *doc, const hv_program *p) {
    if (!doc || !p || p->params < 0 || p->params > HV_PARAMS ||
        (doc->params >= 0 && doc->params != p->params))
        return false;
    const char *type = type_name(doc->language);
    if (!type)
        return false;
    char signature[96];
    int used = snprintf(signature, sizeof(signature), "%s(", type);
    for (int i = 0; i < p->params; i++) {
        if (doc->params >= 0 && strcmp(doc->names[i], p->names[i]))
            return false;
        used += snprintf(signature + used, sizeof(signature) - (size_t)used, "%s%s", i ? "," : "",
                         type);
    }
    /* The longest supported type is number. Eight types fit in 64 bytes. */
    signature[used++] = ')';
    signature[used] = 0;
    return !strcmp(doc->signature, signature);
}
