/*
 * lsp_surface.c — per-file LSP-surface codec (closure-repair incremental).
 *
 * See lsp_surface.h for the contract. Two invariants carry the feature:
 *
 *  1. ROUND-TRIP FIDELITY: defs_from_json(build_json(defs)) must hand the
 *     per-language registrars the same values collect_all_defs would have
 *     built from a real parse — a lossy field here silently degrades
 *     cross-file resolution only on the incremental path, the exact class
 *     of divergence this feature exists to eliminate.
 *
 *  2. CANONICAL BYTES: every field is written, in fixed order, with an
 *     explicit JSON null for absent strings (NULL and "" are different
 *     values in the CBMLSPDef contract — receiver_type NULL means "not a
 *     method", and several registrars branch on that). Byte equality of the
 *     serialization therefore IS surface equality, and the sha over the
 *     bytes is the early-cutoff key: a body edit reserializes identically.
 */
#include "pipeline/lsp_surface.h"
#include "foundation/constants.h"
#include "pipeline/pipeline_internal.h"

#include <limits.h>
#include <stdio.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

#include "cbm.h"     /* cbm_label_is_relation — reg-only surface membership */
#include "doclink.h" /* cbm_doclink_portable_scope — the "dl" key */
#include "foundation/json_writer.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/sha256.h"
#include "pipeline/doc_links.h" /* cbm_doclinks_storable_scope */
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/type_scope.h" /* the type labels identities may name */
#include "pipeline/worker_pool.h"
#define XXH_INLINE_ALL
#include "xxhash/xxhash.h"
#include "yyjson/yyjson.h"

/* 3: Go defs carry their parsed result list `|`-joined in "ret" (F-G8 D1);
 * a version-2 surface holds the raw result text and must be re-extracted.
 * 4: Go identity aliases carry their target in "al" (#2033); a version-3
 * surface has no alias targets and must be re-extracted.
 * 5: defs carry their declared types' identities in "ty" (type_scope.h); a
 * version-4 surface has none, and a dependent re-resolved against it would
 * lose the calls a full index makes through them. The surface hash and the
 * Python namespace comparison leave "ty" out: they judge the identities'
 * inputs (the def's type texts, the file's imports in "dl" / "py"), which
 * the planner's probe computes exactly as a full index does; the outputs
 * also depend on other files' type definitions, which the planner gates
 * itself (closure_identity_decline, pipeline_incremental.c).
 * 6: defs carry their supertypes' kinds in "sk" and their mixin rules in "mr"
 * (the shared member lookup, PHP); a version-5 surface has neither and must be
 * re-extracted. Both are inputs of the def itself, compared like its other
 * fields. In version 6, "ns" of a PHP type is the type's own namespace (a file
 * may hold several), not the file's first one.
 * 7: "emb" of a Python class holds its bases as
 * the base-binding rule reads them (cbm_py_base_binding): a base bound to
 * typing's Generic or Protocol is "typing.Generic" / "typing.Protocol", and a
 * bare base is the binding in force at the class statement (the import, the
 * module's own class, or no identity: the raw name). An older surface holds
 * the previous spellings (the bare "Generic", the module's later class): a
 * dependent re-resolved against it would read an order a full index does not
 * give, and lose engine answers; it must be re-extracted.
 * 8: Java defs carry their declared types' identities in "ty" (the Java row of
 * type_scope.c), and "emb" of a Java type whose `extends` or `implements` list
 * names a type qualified (`extends a.I1`) holds that name (`a.I1`), not the raw
 * text ("extends a.I1"), which a list of several names lost. A version-7
 * surface has neither: a dependent re-resolved against it would lose the
 * engine answers a full index gives through the identities of that file's
 * Java declarations, and read such a supertype as the raw text or not at all;
 * it must be re-extracted.
 * 9: Kotlin defs carry their declared types' identities in "ty" (the Kotlin
 * row of type_scope.c); "ret" holds a Kotlin function's declared return type,
 * "spt" a nullable parameter's user type (`t: Foo?`: Foo, not "?"), and "emb"
 * every segment of a supertype (`: a.b.Base()`: a.b.Base, not "a"); "rt" of a
 * Kotlin member type is the type whose body declares it, and "mu" marks a
 * Kotlin type whose declaration meets a region its file did not parse (its
 * member types are not all listed). A
 * version-8 surface holds a Kotlin file's defs without them: a dependent
 * re-resolved against it would lose the engine answers a full index gives
 * through that file's declared types; it must be re-extracted.
 * 10: every def carries "gt" and "st", true for a JavaScript or TypeScript
 * `get` or `set` accessor. A version-9 surface has neither: a dependent
 * re-resolved against it would take that file's getters for ordinary methods
 * and register its setters, and lose the calls a full index resolves through
 * a typed getter (`this.a.b()`); it must be re-extracted.
 * 11: a C or C++ def carries "tp", its template header's parameter names
 * ('|'-joined, "?" for an unnamed or non-type one). A version-10 surface has
 * none: a dependent re-resolved against it would lose the type a full index
 * gives a call with explicit template arguments (`op->Cast<LogicalGet>()`);
 * it must be re-extracted.
 * 12: a VB.NET row carries "vb" — the Field/Property declared types and the
 * <Extension()> receiver types the cross-file receiver resolution reads
 * (review #3402). A version-11 surface has none: a change to either was
 * invisible to the early-cutoff hash and left stale edges in the files that
 * bound through the member's declared type; it must be re-extracted. A
 * Field/Property entry also carries "m" when the member is a PUBLIC module
 * global: a visibility edit (Public -> Private) changes which files may type
 * a bare receiver through it, so it must change the surface like a type
 * change. A v12 row written before "m" existed simply mismatches on the
 * first comparison and declines the repair — the safe direction.
 * 13: a Rust struct def carries its fields in "fd", each type resolved through
 * the declaring file's imports (pxc_rust_field_type). A version-12 surface
 * has none for Rust: a field receiver re-resolved against it in an unchanged
 * file loses the method dispatch a full index gives (`a.field.method()`
 * through a field typed by another crate); it must be re-extracted.
 * 14: a generic Rust free function carries its type parameters in "tp" and
 * its signature texts ("ret", "spt") resolved through the declaring file's
 * imports (pxc_rust_resolve_signature). A version-13 row has neither: a call
 * in an edited file inferring the payload of `map_value(&records, key)` from
 * an unchanged file's definition would lose the dispatch a full index gives;
 * it must be re-extracted.
 * 15: a Rust field typed through a wrapper (`Arc<Session>`, `&'a Config`,
 * `Option<Box<Node>>`) carries in "fd" the paths inside it resolved through
 * the declaring file's imports (pxc_rust_field_type). A version-14 row
 * holds them as written: a call through such a field in an edited file
 * would miss the dispatch a full index gives; it must be re-extracted.
 * 16: a C# method carries its own type parameters in "tp" (`T Get<T>()`,
 * #3457). A version-15 row has none: a call with written type arguments in an
 * edited file (`var w = reg.Get<Widget>()`) would lose the return type a full
 * index gives through an unchanged file's method; it must be re-extracted.
 * 17: a C++ row carries in "cns" the namespaces its file opens and in "inc" a
 * digest of its #include lines (#3474), both outside the surface hash: they
 * matter only to the files that include it (closure_add_cpp_includers), not to
 * every file with an edge into it. A version-16 row has no "cns": an
 * edited file defining `ns::f()` would not see that an unchanged header opens
 * `ns`, and keep the function a Method; it must be re-extracted.
 * 18: every Rust function and method carries its signature texts resolved
 * through the declaring file's imports, not only a generic one (14), and a
 * project type in them is its QN, as in "fd" (15). A version-17 row holds them
 * as written: a call in an edited file on what `table()` of an unchanged file
 * returns would miss the dispatch a full index gives; it must be
 * re-extracted.
 * 19: the "py" facts mark the imports that keep their name (facts version 3,
 * CBM_PY_NS_SETTLED). A version-18 row has no mark: a package of an unchanged
 * file would forget names a full index keeps; it must be re-extracted.
 * 20: C# type definitions carry their fields and properties in "fd" (#3457). A
 * version-19 C# row has no "fd", so cross-file member chains like
 * `Registry.Instance.Get<Widget>(true)` would stay untyped after an update;
 * it must be re-extracted.
 * 21: a C# row whose types have bases or fields carries in "us" the namespaces
 * its file's using directives name (#2876), and a C# method in "spm" which of
 * its parameters a call may leave out. A version-20 row has neither: a call in
 * an edited file to a member that an unchanged file's type inherits through a
 * using would lose the target a full index gives, and one that a default value
 * completes would too; it must be re-extracted.
 * 22: a JS/TS row names in "shared" the object members of CBM_PROP_SHARED_MEMBER
 * (cbm.h), and their definitions carry "sm". A version-21 row has neither: a call
 * in an edited file would find such a member of an unchanged file by its name; it
 * must be re-extracted.
 * 23: "emb" of a PHP type holds the full names of its bases (`\App\Base`), and "fd"
 * the types of the properties other types can read. A version-22 row holds the
 * bases as their file spells them and no properties: a call in an edited file on
 * an inherited property, or through a parent that an import of that file names,
 * would miss the target a full index gives; it must be re-extracted.
 * 24: a C# extension method carries "ex", "ec" (true below `#if`), "eb" when its
 * receiver is a type parameter (the bound its `where` clause names, "" for none),
 * and "us" like a type with bases: its receiver is read in the scope of its file.
 * A version-23 row has none: a call `x.M()` in an edited file would not reach the
 * extension M of an unchanged file; it must be re-extracted. */
enum { SURFACE_CODEC_VERSION = 24 };

/* Labels the incremental name registry serves that pxc_map_label does NOT
 * carry into the CBMLSPDef set. Their (name, qn, label) triple must still
 * participate in the surface hash, or renaming one would slip past the
 * early cutoff while stale references to it survive in dependent files —
 * for Table/View that means a renamed table keeping stale FROM/JOIN lineage
 * edges from dependent SQL files. KEEP IN SYNC with pxc_map_label
 * (pass_lsp_cross.c) and incr_label_is_registry_symbol
 * (pipeline_incremental.c); the codec unit test cross-checks the three. */
static bool surface_reg_only_label(const char *label) {
    return label && (strcmp(label, "Field") == 0 || cbm_label_is_relation(label));
}

static void add_str_or_null(yyjson_mut_doc *doc, yyjson_mut_val *obj, const char *key,
                            const char *val) {
    if (val) {
        yyjson_mut_obj_add_str(doc, obj, key, val);
    } else {
        yyjson_mut_obj_add_null(doc, obj, key);
    }
}

static void add_str_array_or_null(yyjson_mut_doc *doc, yyjson_mut_val *obj, const char *key,
                                  const char **items, int count_or_neg1_terminated) {
    if (!items) {
        yyjson_mut_obj_add_null(doc, obj, key);
        return;
    }
    yyjson_mut_val *arr = yyjson_mut_arr(doc);
    if (count_or_neg1_terminated >= 0) {
        for (int i = 0; i < count_or_neg1_terminated; i++) {
            yyjson_mut_arr_add_str(doc, arr, items[i] ? items[i] : "?");
        }
    } else {
        for (int i = 0; items[i]; i++) {
            yyjson_mut_arr_add_str(doc, arr, items[i]);
        }
    }
    yyjson_mut_obj_add_val(doc, obj, key, arr);
}

/* The namespace payload is content-only. Its ordered records never depend on
 * the registry used to build ordinary LSP definitions. */
static bool surface_py_add_nullable(yyjson_mut_doc *doc, yyjson_mut_val *obj, const char *key,
                                    const char *value) {
    return value ? yyjson_mut_obj_add_str(doc, obj, key, value)
                 : yyjson_mut_obj_add_null(doc, obj, key);
}

static bool surface_add_python_namespace(yyjson_mut_doc *doc, yyjson_mut_val *root,
                                         const CBMFileResult *result, CBMLanguage language,
                                         const char *rel_path) {
    if (language != CBM_LANG_PYTHON) {
        return yyjson_mut_obj_add_null(doc, root, "py");
    }
    if (!result || !result->module_qn || !result->module_qn[0] || !rel_path || !rel_path[0] ||
        result->py_namespace.status != CBM_PY_NS_COMPLETE ||
        result->py_namespace.language != CBM_LANG_PYTHON ||
        !cbm_py_namespace_facts_valid(&result->py_namespace)) {
        return false;
    }
    const CBMPyNamespaceFacts *facts = &result->py_namespace;
    yyjson_mut_val *py = yyjson_mut_obj(doc);
    yyjson_mut_val *events = yyjson_mut_arr(doc);
    if (!py || !events || !yyjson_mut_obj_add_uint(doc, py, "v", facts->version) ||
        !yyjson_mut_obj_add_int(doc, py, "lang", (int)facts->language) ||
        !yyjson_mut_obj_add_str(doc, py, "module", result->module_qn) ||
        !yyjson_mut_obj_add_str(doc, py, "path", rel_path) ||
        !yyjson_mut_obj_add_int(doc, py, "status", (int)facts->status) ||
        !yyjson_mut_obj_add_int(doc, py, "failure", (int)facts->failure)) {
        return false;
    }
    for (int i = 0; i < facts->count; i++) {
        const CBMPyNamespaceFact *f = &facts->items[i];
        yyjson_mut_val *event = yyjson_mut_obj(doc);
        yyjson_mut_val *names = yyjson_mut_arr(doc);
        if (!event || !names || !yyjson_mut_obj_add_int(doc, event, "k", (int)f->kind) ||
            !yyjson_mut_obj_add_int(doc, event, "d", (int)f->def_kind) ||
            !yyjson_mut_obj_add_int(doc, event, "s", (int)f->sequence_kind) ||
            !yyjson_mut_obj_add_int(doc, event, "r", (int)f->reason) ||
            !yyjson_mut_obj_add_uint(doc, event, "f", f->flags) ||
            !yyjson_mut_obj_add_uint(doc, event, "l", f->relative_level) ||
            !surface_py_add_nullable(doc, event, "n", f->local_name) ||
            !surface_py_add_nullable(doc, event, "m", f->module_name) ||
            !surface_py_add_nullable(doc, event, "i", f->member_name)) {
            return false;
        }
        for (int j = 0; j < f->name_count; j++) {
            if (!yyjson_mut_arr_add_str(doc, names, f->names[j])) {
                return false;
            }
        }
        if (!yyjson_mut_obj_add_val(doc, event, "a", names) ||
            !yyjson_mut_arr_add_val(events, event)) {
            return false;
        }
    }
    return yyjson_mut_obj_add_val(doc, py, "events", events) &&
           yyjson_mut_obj_add_val(doc, root, "py", py);
}

/* Reject duplicate fields rather than letting object lookup choose one. */
static yyjson_val *surface_unique_field(yyjson_val *obj, const char *name) {
    if (!yyjson_is_obj(obj)) {
        return NULL;
    }
    yyjson_val *found = NULL;
    yyjson_obj_iter it = yyjson_obj_iter_with(obj);
    yyjson_val *key;
    while ((key = yyjson_obj_iter_next(&it))) {
        const char *text = yyjson_get_str(key);
        if (text && yyjson_get_len(key) == strlen(name) && strcmp(text, name) == 0) {
            if (found) {
                return NULL;
            }
            found = yyjson_obj_iter_get_val(key);
        }
    }
    return found;
}

static bool surface_py_uint(yyjson_val *value, uint32_t maximum, uint32_t *out) {
    if (!yyjson_is_int(value)) {
        return false;
    }
    int64_t n = yyjson_get_sint(value);
    if (n < 0 || (uint64_t)n > maximum) {
        return false;
    }
    *out = (uint32_t)n;
    return true;
}

static bool surface_py_string(yyjson_val *value, bool nullable, const char **out) {
    *out = NULL;
    if (!value) {
        return false;
    }
    if (yyjson_is_null(value)) {
        return nullable;
    }
    const char *text = yyjson_get_str(value);
    if (!text || strlen(text) != yyjson_get_len(value)) {
        return false;
    }
    *out = text;
    return true;
}

/* Arrays belong to scratch; strings borrow the immutable JSON document.
 * The caller keeps both alive until validation/copy/comparison is finished. */
static int surface_python_namespace_parse(CBMArena *scratch, yyjson_val *root,
                                          cbm_lsp_python_namespace_t *out) {
    memset(out, 0, sizeof(*out));
    uint32_t version = 0, file_language = 0;
    yyjson_val *py = surface_unique_field(root, "py");
    if (!surface_py_uint(surface_unique_field(root, "v"), UINT32_MAX, &version) ||
        version != SURFACE_CODEC_VERSION || !py ||
        !surface_py_uint(surface_unique_field(root, "lang"), CBM_LANG_COUNT - 1, &file_language) ||
        !yyjson_is_arr(surface_unique_field(root, "lsp"))) {
        return -1;
    }
    if (yyjson_is_null(py)) {
        return file_language == CBM_LANG_PYTHON ? -1 : 0;
    }
    if (file_language != CBM_LANG_PYTHON || !yyjson_is_obj(py) || yyjson_obj_size(py) != 7) {
        return -1;
    }
    CBMPyNamespaceFacts *facts = &out->facts;
    uint32_t language, status, failure;
    if (!surface_py_uint(surface_unique_field(py, "v"), UINT32_MAX, &facts->version) ||
        !surface_py_uint(surface_unique_field(py, "lang"), INT_MAX, &language) ||
        !surface_py_uint(surface_unique_field(py, "status"), INT_MAX, &status) ||
        !surface_py_uint(surface_unique_field(py, "failure"), INT_MAX, &failure) ||
        !surface_py_string(surface_unique_field(py, "module"), false, &out->module_qn) ||
        !surface_py_string(surface_unique_field(py, "path"), false, &out->rel_path) ||
        !out->module_qn[0] || !out->rel_path[0] || language != CBM_LANG_PYTHON ||
        status != CBM_PY_NS_COMPLETE || failure != CBM_PY_NS_FAILURE_NONE) {
        return -1;
    }
    facts->language = (CBMLanguage)language;
    facts->status = (CBMPyNamespaceStatus)status;
    facts->failure = (CBMPyNamespaceFailure)failure;
    yyjson_val *events = surface_unique_field(py, "events");
    if (!yyjson_is_arr(events)) {
        return -1;
    }
    size_t count = yyjson_arr_size(events);
    if (count > INT_MAX || count > SIZE_MAX / sizeof(*facts->items)) {
        return -1;
    }
    facts->count = (int)count;
    facts->cap = (int)count;
    if (count) {
        facts->items = cbm_arena_alloc(scratch, count * sizeof(*facts->items));
        if (!facts->items) {
            return -1;
        }
        memset(facts->items, 0, count * sizeof(*facts->items));
    }
    yyjson_arr_iter it = yyjson_arr_iter_with(events);
    yyjson_val *event;
    int i = 0;
    while ((event = yyjson_arr_iter_next(&it))) {
        if (!yyjson_is_obj(event) || yyjson_obj_size(event) != 10) {
            return -1;
        }
        CBMPyNamespaceFact *f = &facts->items[i++];
        uint32_t kind, def_kind, sequence_kind, reason;
        if (!surface_py_uint(surface_unique_field(event, "k"), INT_MAX, &kind) ||
            !surface_py_uint(surface_unique_field(event, "d"), INT_MAX, &def_kind) ||
            !surface_py_uint(surface_unique_field(event, "s"), INT_MAX, &sequence_kind) ||
            !surface_py_uint(surface_unique_field(event, "r"), INT_MAX, &reason) ||
            !surface_py_uint(surface_unique_field(event, "f"), UINT32_MAX, &f->flags) ||
            !surface_py_uint(surface_unique_field(event, "l"), UINT32_MAX, &f->relative_level) ||
            !surface_py_string(surface_unique_field(event, "n"), true, &f->local_name) ||
            !surface_py_string(surface_unique_field(event, "m"), true, &f->module_name) ||
            !surface_py_string(surface_unique_field(event, "i"), true, &f->member_name)) {
            return -1;
        }
        f->kind = (CBMPyNamespaceFactKind)kind;
        f->def_kind = (CBMPyNamespaceDefKind)def_kind;
        f->sequence_kind = (CBMPyNamespaceSequenceKind)sequence_kind;
        f->reason = (CBMPyNamespaceUnknownReason)reason;
        yyjson_val *names = surface_unique_field(event, "a");
        if (!yyjson_is_arr(names)) {
            return -1;
        }
        size_t n = yyjson_arr_size(names);
        if (n > INT_MAX || n > SIZE_MAX / sizeof(*f->names)) {
            return -1;
        }
        f->name_count = (int)n;
        if (n) {
            f->names = cbm_arena_alloc(scratch, n * sizeof(*f->names));
            if (!f->names) {
                return -1;
            }
        }
        yyjson_arr_iter ni = yyjson_arr_iter_with(names);
        yyjson_val *name;
        int j = 0;
        while ((name = yyjson_arr_iter_next(&ni))) {
            if (!surface_py_string(name, false, &f->names[j++])) {
                return -1;
            }
        }
    }
    return cbm_py_namespace_facts_valid(facts) ? 1 : -1;
}

int cbm_lsp_surface_python_namespace_from_json(CBMArena *arena, const char *json,
                                               cbm_lsp_python_namespace_t *out) {
    if (!out) {
        return -1;
    }
    memset(out, 0, sizeof(*out));
    if (!arena || !json) {
        return -1;
    }
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
    if (!doc) {
        return -1;
    }
    CBMArena scratch;
    cbm_arena_init(&scratch);
    cbm_lsp_python_namespace_t parsed = {0}, result = {0};
    int status = surface_python_namespace_parse(&scratch, yyjson_doc_get_root(doc), &parsed);
    if (status == 1) {
        if (!cbm_py_namespace_facts_copy(arena, &parsed.facts, &result.facts)) {
            status = -1;
        } else {
            result.module_qn = cbm_arena_strdup(arena, parsed.module_qn);
            result.rel_path = cbm_arena_strdup(arena, parsed.rel_path);
            if (!result.module_qn || !result.rel_path) {
                status = -1;
            }
        }
    }
    cbm_arena_destroy(&scratch);
    yyjson_doc_free(doc);
    if (status == 1) {
        *out = result;
    }
    return status;
}

/* Two objects equal member by member, in order, leaving out the members named
 * `skip` (NULL skips none). */
static bool surface_obj_equal_except(yyjson_val *a, yyjson_val *b, const char *skip) {
    if (!yyjson_is_obj(a) || !yyjson_is_obj(b)) {
        return yyjson_equals(a, b);
    }
    yyjson_obj_iter ia = yyjson_obj_iter_with(a);
    yyjson_obj_iter ib = yyjson_obj_iter_with(b);
    for (;;) {
        yyjson_val *ka = yyjson_obj_iter_next(&ia);
        while (ka && skip && yyjson_equals_str(ka, skip)) {
            ka = yyjson_obj_iter_next(&ia);
        }
        yyjson_val *kb = yyjson_obj_iter_next(&ib);
        while (kb && skip && yyjson_equals_str(kb, skip)) {
            kb = yyjson_obj_iter_next(&ib);
        }
        if (!ka || !kb) {
            return !ka && !kb;
        }
        if (!yyjson_equals(ka, kb) ||
            !yyjson_equals(yyjson_obj_iter_get_val(ka), yyjson_obj_iter_get_val(kb))) {
            return false;
        }
    }
}

/* Two surface rows equal but for their declared-type identities ("ty" in
 * each "lsp" def), which the comparisons leave out (SURFACE_CODEC_VERSION). */
static bool surface_rows_equal_without_identities(yyjson_val *a, yyjson_val *b) {
    if (!yyjson_is_obj(a) || !yyjson_is_obj(b)) {
        return yyjson_equals(a, b);
    }
    yyjson_obj_iter ia = yyjson_obj_iter_with(a);
    yyjson_obj_iter ib = yyjson_obj_iter_with(b);
    for (;;) {
        yyjson_val *ka = yyjson_obj_iter_next(&ia);
        yyjson_val *kb = yyjson_obj_iter_next(&ib);
        if (!ka || !kb) {
            return !ka && !kb;
        }
        if (!yyjson_equals(ka, kb)) {
            return false;
        }
        yyjson_val *va = yyjson_obj_iter_get_val(ka);
        yyjson_val *vb = yyjson_obj_iter_get_val(kb);
        if (!yyjson_equals_str(ka, "lsp") || !yyjson_is_arr(va) || !yyjson_is_arr(vb)) {
            if (!yyjson_equals(va, vb)) {
                return false;
            }
            continue;
        }
        if (yyjson_arr_size(va) != yyjson_arr_size(vb)) {
            return false;
        }
        yyjson_arr_iter da = yyjson_arr_iter_with(va);
        yyjson_arr_iter db = yyjson_arr_iter_with(vb);
        for (yyjson_val *x = yyjson_arr_iter_next(&da), *y = yyjson_arr_iter_next(&db); x && y;
             x = yyjson_arr_iter_next(&da), y = yyjson_arr_iter_next(&db)) {
            if (!surface_obj_equal_except(x, y, "ty")) {
                return false;
            }
        }
    }
}

int cbm_lsp_surface_key_changed(const char *old_json, const char *new_json, const char *key) {
    yyjson_doc *old_doc = old_json ? yyjson_read(old_json, strlen(old_json), 0) : NULL;
    yyjson_doc *new_doc = new_json ? yyjson_read(new_json, strlen(new_json), 0) : NULL;
    if (!old_doc || !new_doc) {
        yyjson_doc_free(old_doc);
        yyjson_doc_free(new_doc);
        return -1;
    }
    yyjson_val *ov = yyjson_obj_get(yyjson_doc_get_root(old_doc), key);
    yyjson_val *nv = yyjson_obj_get(yyjson_doc_get_root(new_doc), key);
    int changed = (ov == NULL || nv == NULL) ? (ov != nv) : !yyjson_equals(ov, nv);
    yyjson_doc_free(old_doc);
    yyjson_doc_free(new_doc);
    return changed;
}

/* The defs of a row by qualified name, or NULL; both borrowed from `doc`. */
static CBMHashTable *surface_defs_by_qn(yyjson_doc *doc) {
    yyjson_val *lsp = yyjson_obj_get(yyjson_doc_get_root(doc), "lsp");
    CBMHashTable *defs = cbm_ht_create((uint32_t)yyjson_arr_size(lsp) * PAIR_LEN + CBM_SZ_16);
    yyjson_arr_iter it = yyjson_arr_iter_with(lsp);
    for (yyjson_val *d = defs ? yyjson_arr_iter_next(&it) : NULL; d;
         d = yyjson_arr_iter_next(&it)) {
        const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
        if (qn) {
            cbm_ht_set(defs, qn, d);
        }
    }
    return defs;
}

static bool surface_go_interface(const CBMHashTable *defs, const char *qn) {
    yyjson_val *d = qn ? (yyjson_val *)cbm_ht_get(defs, qn) : NULL;
    yyjson_val *lang = yyjson_obj_get(d, "lg");
    return yyjson_is_int(lang) && yyjson_get_int(lang) == (int)CBM_LANG_GO &&
           yyjson_get_bool(yyjson_obj_get(d, "ii"));
}

/* The QN a def's stored identities ("spelling=QN|...") give the spelling. */
static const char *surface_identity(CBMArena *a, const char *ty, const char *spelling, size_t len) {
    for (const char *p = ty; p && *p;) {
        size_t entry = strcspn(p, "|");
        if (entry > len && p[len] == '=' && memcmp(p, spelling, len) == 0) {
            return cbm_arena_strndup(a, p + len + SKIP_ONE, entry - len - SKIP_ONE);
        }
        p += entry + (p[entry] == '|' ? SKIP_ONE : 0);
    }
    return NULL;
}

/* An interface and a type it embeds, or an interface and a method of its own. */
typedef struct {
    const char *owner;
    const char *name;
} go_pair_t;

typedef struct {
    CBMArena arena;
    go_pair_t *items;
    int count;
    int cap;
} go_pairs_t;

static bool go_pairs_add(go_pairs_t *p, const char *owner, const char *name) {
    if (p->count == p->cap) {
        int cap = p->cap ? p->cap * PAIR_LEN : CBM_SZ_16;
        go_pair_t *grown = cbm_arena_alloc(&p->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        if (p->count) {
            memcpy(grown, p->items, (size_t)p->count * sizeof(*grown));
        }
        p->items = grown;
        p->cap = cap;
    }
    owner = cbm_arena_strdup(&p->arena, owner);
    name = cbm_arena_strdup(&p->arena, name);
    p->items[p->count] = (go_pair_t){owner, name};
    p->count += owner && name;
    return owner && name;
}

/* Add the types the interface `def` embeds: a bare name is one of its own
 * package, and what is outside the project has no QN. */
static bool surface_go_embeds(go_pairs_t *embeds, yyjson_val *def) {
    CBMArena *a = &embeds->arena;
    const char *package = yyjson_get_str(yyjson_obj_get(def, "dm"));
    const char *ty = yyjson_get_str(yyjson_obj_get(def, "ty"));
    for (const char *p = yyjson_get_str(yyjson_obj_get(def, "emb")); p && *p;) {
        size_t len = strcspn(p, "|["); /* without type arguments */
        const char *qn = NULL;
        if (memchr(p, '.', len)) {
            qn = surface_identity(a, ty, p, len);
        } else if (package) {
            qn = cbm_arena_sprintf(a, "%s.%.*s", package, (int)len, p);
        }
        if (qn && !go_pairs_add(embeds, yyjson_get_str(yyjson_obj_get(def, "qn")), qn)) {
            return false;
        }
        p += strcspn(p, "|");
        p += *p == '|' ? SKIP_ONE : 0;
    }
    return true;
}

/* The interfaces that have the methods of `qn` by embedding, at any depth. */
static CBMHashTable *go_outer_interfaces(const go_pairs_t *embeds, const char *qn) {
    CBMHashTable *outer = cbm_ht_create(CBM_SZ_16);
    for (bool more = outer != NULL; more;) {
        more = false;
        for (int i = 0; i < embeds->count; i++) {
            const go_pair_t *e = &embeds->items[i];
            if ((strcmp(e->name, qn) == 0 || cbm_ht_get(outer, e->name)) &&
                !cbm_ht_get(outer, e->owner)) {
                cbm_ht_set(outer, e->owner, (void *)e->owner);
                more = true;
            }
        }
    }
    return outer;
}

/* Whether some interface has the `lost` method from another one as well. */
static const char *go_lost_twin(const go_pair_t *lost, const go_pairs_t *embeds,
                                const go_pairs_t *methods) {
    CBMHashTable *outer = go_outer_interfaces(embeds, lost->owner);
    const char *why = outer ? NULL : "alloc";
    int twins = why || cbm_ht_count(outer) == 0 ? 0 : methods->count;
    for (int m = 0; m < twins && !why; m++) {
        const go_pair_t *twin = &methods->items[m];
        if (strcmp(twin->name, lost->name) != 0 || strcmp(twin->owner, lost->owner) == 0) {
            continue;
        }
        CBMHashTable *others = go_outer_interfaces(embeds, twin->owner);
        why = others ? NULL : "alloc";
        for (int i = 0; i < embeds->count && !why; i++) {
            const char *owner = embeds->items[i].owner;
            if (cbm_ht_get(outer, owner) && cbm_ht_get(others, owner)) {
                why = "go_embedded_method_lost";
            }
        }
        cbm_ht_free(others);
    }
    cbm_ht_free(outer);
    return why;
}

/* Read what the interfaces of the stored rows embed, and which of them declare a
 * method of a `lost` name; then ask for each lost one. */
static const char *surface_go_lost_twin(const go_pair_t *lost, int lost_count,
                                        const cbm_lsp_surface_row_t *stored, int stored_count) {
    go_pairs_t embeds = {0};
    go_pairs_t methods = {0};
    cbm_arena_init(&embeds.arena);
    cbm_arena_init(&methods.arena);
    CBMHashTable *names = cbm_ht_create(CBM_SZ_64);
    const char *why = names ? NULL : "alloc";
    for (int i = 0; i < lost_count && !why; i++) {
        cbm_ht_set(names, lost[i].name, (void *)lost[i].name);
    }
    for (int r = 0; r < stored_count && !why; r++) {
        const char *json = stored[r].defs_json;
        if (!json || !strstr(json, "\"ii\":true")) {
            continue;
        }
        yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
        CBMHashTable *defs = doc ? surface_defs_by_qn(doc) : NULL;
        why = !doc ? "surface_row_unreadable" : !defs ? "alloc" : NULL;
        yyjson_arr_iter it =
            yyjson_arr_iter_with(doc ? yyjson_obj_get(yyjson_doc_get_root(doc), "lsp") : NULL);
        for (yyjson_val *d = why ? NULL : yyjson_arr_iter_next(&it); d && !why;
             d = yyjson_arr_iter_next(&it)) {
            const char *owner = yyjson_get_str(yyjson_obj_get(d, "rt"));
            const char *name = yyjson_get_str(yyjson_obj_get(d, "sn"));
            bool ok = true;
            if (surface_go_interface(defs, yyjson_get_str(yyjson_obj_get(d, "qn")))) {
                ok = surface_go_embeds(&embeds, d);
            } else if (name && cbm_ht_get(names, name) && surface_go_interface(defs, owner)) {
                ok = go_pairs_add(&methods, owner, name);
            }
            why = ok ? NULL : "alloc";
        }
        cbm_ht_free(defs);
        yyjson_doc_free(doc);
    }
    for (int i = 0; i < lost_count && !why; i++) {
        why = go_lost_twin(&lost[i], &embeds, &methods);
    }
    cbm_ht_free(names);
    cbm_arena_destroy(&embeds.arena);
    cbm_arena_destroy(&methods.arena);
    return why;
}

const char *cbm_lsp_surface_go_interface_decline(const char *old_json, const char *new_json,
                                                 const cbm_lsp_surface_row_t *stored,
                                                 int stored_count) {
    yyjson_doc *old_doc = old_json ? yyjson_read(old_json, strlen(old_json), 0) : NULL;
    yyjson_doc *new_doc = new_json ? yyjson_read(new_json, strlen(new_json), 0) : NULL;
    CBMHashTable *before = old_doc ? surface_defs_by_qn(old_doc) : NULL;
    CBMHashTable *after = new_doc ? surface_defs_by_qn(new_doc) : NULL;
    const char *why = !old_doc || !new_doc ? "surface_row_unreadable"
                      : !before || !after  ? "alloc"
                                           : NULL;
    yyjson_val *lsp = why ? NULL : yyjson_obj_get(yyjson_doc_get_root(old_doc), "lsp");
    go_pair_t *lost =
        why ? NULL
            : cbm_alloc(CBM_MEM_CLASS_OTHER, (yyjson_arr_size(lsp) + SKIP_ONE) * sizeof(*lost));
    why = why || lost ? why : "alloc";
    int lost_count = 0;
    yyjson_arr_iter it = yyjson_arr_iter_with(lsp);
    for (yyjson_val *d = why ? NULL : yyjson_arr_iter_next(&it); d && !why;
         d = yyjson_arr_iter_next(&it)) {
        const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
        const char *name = yyjson_get_str(yyjson_obj_get(d, "sn"));
        const char *owner = yyjson_get_str(yyjson_obj_get(d, "rt")); /* a method's interface */
        yyjson_val *now = qn ? (yyjson_val *)cbm_ht_get(after, qn) : NULL;
        if (surface_go_interface(before, owner)) {
            if (name && !now && surface_go_interface(after, owner)) {
                lost[lost_count++] = (go_pair_t){owner, name};
            }
        } else if (surface_go_interface(before, qn) && surface_go_interface(after, qn) &&
                   !yyjson_equals(yyjson_obj_get(d, "emb"), yyjson_obj_get(now, "emb"))) {
            why = "go_interface_embeds_changed";
        }
    }
    if (!why && lost_count > 0) {
        why = surface_go_lost_twin(lost, lost_count, stored, stored_count);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, lost);
    cbm_ht_free(before);
    cbm_ht_free(after);
    yyjson_doc_free(old_doc);
    yyjson_doc_free(new_doc);
    return why;
}

/* Whether a PHP type of the old row has property types ("fd") that the new row (`after`;
 * NULL: the file is gone) has otherwise or not at all. */
static bool surface_php_properties_changed(yyjson_doc *old_doc, const CBMHashTable *after) {
    yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(old_doc), "lsp"));
    for (yyjson_val *d = yyjson_arr_iter_next(&it); d; d = yyjson_arr_iter_next(&it)) {
        const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
        yyjson_val *was = yyjson_obj_get(d, "fd");
        yyjson_val *now = after && qn ? (yyjson_val *)cbm_ht_get(after, qn) : NULL;
        if (now ? !yyjson_equals(was, yyjson_obj_get(now, "fd")) : yyjson_is_str(was)) {
            return true;
        }
    }
    return false;
}

const char *cbm_lsp_surface_php_property_decline(const char *const *old_json,
                                                 const char *const *new_json, int count) {
    char lang[CBM_SZ_32];
    int written = snprintf(lang, sizeof(lang), "\"lang\":%d,", (int)CBM_LANG_PHP);
    const char *why = written > 0 && (size_t)written < sizeof(lang) ? NULL : "php_language_key";
    for (int i = 0; i < count && !why; i++) {
        if (!old_json[i] || !strstr(old_json[i], lang)) {
            continue;
        }
        yyjson_doc *was = yyjson_read(old_json[i], strlen(old_json[i]), 0);
        yyjson_doc *now = new_json[i] ? yyjson_read(new_json[i], strlen(new_json[i]), 0) : NULL;
        CBMHashTable *after = now ? surface_defs_by_qn(now) : NULL;
        if (!was || (new_json[i] && !now)) {
            why = "surface_row_unreadable";
        } else if (now && !after) {
            why = "alloc";
        } else if (surface_php_properties_changed(was, after)) {
            why = "php_property_type_changed";
        }
        cbm_ht_free(after);
        yyjson_doc_free(was);
        yyjson_doc_free(now);
    }
    return why;
}

/* The next `name:type` of a struct's "fd" that holds a handler, from *at on; the
 * length of its name in *len, or NULL at the end. */
static const char *surface_next_handler_field(const char **at, size_t *len) {
    while (*at && **at) {
        const char *field = *at;
        size_t entry = strcspn(field, "|");
        *at = field + entry + (field[entry] == '|' ? SKIP_ONE : 0);
        const char *type = memchr(field, ':', entry);
        char text[CBM_SZ_512];
        size_t n = type ? entry - (size_t)(type + SKIP_ONE - field) : sizeof(text);
        if (n >= sizeof(text)) {
            continue;
        }
        memcpy(text, type + SKIP_ONE, n);
        text[n] = '\0';
        if (cbm_go_type_holds_handler(text)) {
            *len = (size_t)(type - field);
            return field;
        }
    }
    return NULL;
}

/* Whether the fields `fd` have a handler of the name. */
static bool surface_has_handler_field(const char *fd, const char *name, size_t len) {
    size_t n = 0;
    for (const char *f; (f = surface_next_handler_field(&fd, &n)) != NULL;) {
        if (n == len && memcmp(f, name, len) == 0) {
            return true;
        }
    }
    return false;
}

/* How the handler fields of the structs of an old row changed: SURFACE_FIELD_CAME
 * when a new one has a name some field had, SURFACE_FIELD_WENT when one is gone;
 * with `other`, one that the struct `other_qn` has in its fields `other` too. */
enum { SURFACE_FIELD_SAME, SURFACE_FIELD_CAME, SURFACE_FIELD_WENT };
static int surface_go_handler_change(yyjson_doc *old_doc, const CBMHashTable *after,
                                     const char *other_qn, const char *other) {
    int change = SURFACE_FIELD_SAME;
    yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(old_doc), "lsp"));
    for (yyjson_val *d = yyjson_arr_iter_next(&it); d && change != SURFACE_FIELD_CAME;
         d = yyjson_arr_iter_next(&it)) {
        yyjson_val *lang = yyjson_obj_get(d, "lg");
        const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
        const char *was = yyjson_get_str(yyjson_obj_get(d, "fd"));
        const char *is = qn ? yyjson_get_str(yyjson_obj_get(cbm_ht_get(after, qn), "fd")) : NULL;
        if (!qn || !yyjson_is_int(lang) || yyjson_get_int(lang) != (int)CBM_LANG_GO) {
            continue;
        }
        size_t len = 0;
        const char *f;
        for (const char *at = is; (f = surface_next_handler_field(&at, &len)) != NULL && !other;) {
            if (!surface_has_handler_field(was, f, len)) {
                change = SURFACE_FIELD_CAME;
            }
        }
        for (const char *at = was; (f = surface_next_handler_field(&at, &len)) != NULL;) {
            if (change == SURFACE_FIELD_SAME && !surface_has_handler_field(is, f, len) &&
                (!other ||
                 (strcmp(other_qn, qn) != 0 && surface_has_handler_field(other, f, len)))) {
                change = SURFACE_FIELD_WENT;
            }
        }
    }
    return change;
}

static bool surface_imports_mux(const cbm_lsp_surface_row_t *stored, int stored_count) {
    for (int r = 0; r < stored_count; r++) {
        const char *json = stored[r].defs_json;
        if (json &&
            (strstr(json, "github.com/gorilla/mux") || strstr(json, "github.com/minio/mux"))) {
            return true;
        }
    }
    return false;
}

const char *cbm_lsp_surface_go_handler_field_decline(const char *old_json, const char *new_json,
                                                     const cbm_lsp_surface_row_t *stored,
                                                     int stored_count) {
    yyjson_doc *old_doc = old_json ? yyjson_read(old_json, strlen(old_json), 0) : NULL;
    yyjson_doc *new_doc = new_json ? yyjson_read(new_json, strlen(new_json), 0) : NULL;
    CBMHashTable *after = new_doc ? surface_defs_by_qn(new_doc) : NULL;
    const char *why = !old_doc || !new_doc ? "surface_row_unreadable" : !after ? "alloc" : NULL;
    int change = why ? SURFACE_FIELD_SAME : surface_go_handler_change(old_doc, after, NULL, NULL);
    if (change != SURFACE_FIELD_SAME && !surface_imports_mux(stored, stored_count)) {
        change = SURFACE_FIELD_SAME;
    }
    if (change == SURFACE_FIELD_CAME) {
        why = "go_handler_field_came";
    }
    for (int r = 0; r < stored_count && change == SURFACE_FIELD_WENT && !why; r++) {
        const char *json = stored[r].defs_json;
        if (!json || !(strstr(json, ":http.Handler") || strstr(json, "http.ResponseWriter"))) {
            continue;
        }
        yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
        yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(doc), "lsp"));
        for (yyjson_val *d = yyjson_arr_iter_next(&it); d && !why; d = yyjson_arr_iter_next(&it)) {
            const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
            const char *fd = yyjson_get_str(yyjson_obj_get(d, "fd"));
            if (qn && fd &&
                surface_go_handler_change(old_doc, after, qn, fd) == SURFACE_FIELD_WENT) {
                why = "go_handler_field_went";
            }
        }
        yyjson_doc_free(doc);
    }
    cbm_ht_free(after);
    yyjson_doc_free(old_doc);
    yyjson_doc_free(new_doc);
    return why;
}

/* A JS/TS, Python or Rust row's key for the type names its file writes
 * (surface_declared). */
#define SURFACE_DECLARED "see"

/* Whether `key` of a definition in language `lang` is a value that other files
 * decide: the bases ("emb") and the types of the fields ("fd"), and where the
 * language has them the declared-type identities ("ty"); for Rust also the types
 * of a signature ("spt", "ret"), whose paths resolve through the project
 * (pxc_rust_resolve_signature). A file read alone has them as written, or a
 * field's type not at all; SURFACE_DECLARED stands for them. */
static bool surface_other_files_decide(int lang, const char *key) {
    if (strcmp(key, "emb") == 0 || strcmp(key, "fd") == 0) {
        return true;
    }
    if (lang == CBM_LANG_PYTHON) {
        return strcmp(key, "ty") == 0;
    }
    return lang == CBM_LANG_RUST && (strcmp(key, "spt") == 0 || strcmp(key, "ret") == 0);
}

/* Every key of `a`'s definition is in `b`'s with an equal value, but the values
 * that other files decide. */
static bool surface_def_within(yyjson_val *a, yyjson_val *b) {
    int lang = (int)yyjson_get_int(yyjson_obj_get(a, "lg"));
    yyjson_obj_iter it = yyjson_obj_iter_with(a);
    yyjson_val *key;
    while ((key = yyjson_obj_iter_next(&it))) {
        const char *name = yyjson_get_str(key);
        if (!surface_other_files_decide(lang, name) &&
            !yyjson_equals(yyjson_obj_iter_get_val(key), yyjson_obj_get(b, name))) {
            return false;
        }
    }
    return true;
}

/* Whether the definitions of two rows are equal in everything but the values
 * that other files decide (surface_other_files_decide). */
static bool surface_same_defs(yyjson_val *old_defs, yyjson_val *new_defs) {
    bool same = yyjson_arr_size(old_defs) == yyjson_arr_size(new_defs);
    yyjson_arr_iter was = yyjson_arr_iter_with(old_defs);
    yyjson_arr_iter now = yyjson_arr_iter_with(new_defs);
    yyjson_val *old_def;
    while (same && (old_def = yyjson_arr_iter_next(&was))) {
        yyjson_val *new_def = yyjson_arr_iter_next(&now);
        same = surface_def_within(old_def, new_def) && surface_def_within(new_def, old_def);
    }
    return same;
}

bool cbm_lsp_surface_same_declarations(const char *old_json, const char *new_json) {
    yyjson_doc *old_doc = old_json ? yyjson_read(old_json, strlen(old_json), 0) : NULL;
    yyjson_doc *new_doc = new_json ? yyjson_read(new_json, strlen(new_json), 0) : NULL;
    yyjson_val *old_root = yyjson_doc_get_root(old_doc);
    yyjson_val *new_root = yyjson_doc_get_root(new_doc);
    /* Every key counts, one that the writer gets later as well: a change that
     * this hides leaves the edges of other files as they were. */
    bool same = yyjson_obj_get(old_root, SURFACE_DECLARED) &&
                yyjson_obj_size(old_root) == yyjson_obj_size(new_root);
    yyjson_obj_iter it = yyjson_obj_iter_with(old_root);
    yyjson_val *key;
    while (same && (key = yyjson_obj_iter_next(&it))) {
        const char *name = yyjson_get_str(key);
        yyjson_val *was = yyjson_obj_iter_get_val(key);
        yyjson_val *now = yyjson_obj_get(new_root, name);
        same = strcmp(name, "lsp") == 0 ? surface_same_defs(was, now) : yyjson_equals(was, now);
    }
    yyjson_doc_free(old_doc);
    yyjson_doc_free(new_doc);
    return same;
}

int cbm_lsp_surface_python_change(const char *old_json, const char *new_json) {
    if (!old_json) {
        return -1;
    }
    yyjson_doc *old_doc = yyjson_read(old_json, strlen(old_json), 0);
    yyjson_doc *new_doc = new_json ? yyjson_read(new_json, strlen(new_json), 0) : NULL;
    if (!old_doc || (new_json && !new_doc)) {
        yyjson_doc_free(old_doc);
        yyjson_doc_free(new_doc);
        return -1;
    }
    CBMArena scratch;
    cbm_arena_init(&scratch);
    cbm_lsp_python_namespace_t old_facts, new_facts;
    int old_state =
        surface_python_namespace_parse(&scratch, yyjson_doc_get_root(old_doc), &old_facts);
    int new_state =
        new_doc ? surface_python_namespace_parse(&scratch, yyjson_doc_get_root(new_doc), &new_facts)
                : 0;
    int result = -1;
    if (old_state >= 0 && new_state >= 0) {
        result = (old_state == 0 && new_state == 0) ? 0
                 : (old_state != new_state || !new_doc ||
                    !surface_rows_equal_without_identities(yyjson_doc_get_root(old_doc),
                                                           yyjson_doc_get_root(new_doc)))
                     ? 1
                     : 0;
    }
    cbm_arena_destroy(&scratch);
    yyjson_doc_free(old_doc);
    yyjson_doc_free(new_doc);
    return result;
}

/* ── Declared-type identities across a repair ─────────────────────── */

static bool surface_type_label(int lang, const char *label) {
    const cbm_type_scope_lang_t *row =
        lang >= 0 && lang < (int)CBM_LANG_COUNT ? cbm_type_scope_lang((CBMLanguage)lang) : NULL;
    for (const char *const *l = row && label ? row->labels : NULL; l && *l; l++) {
        if (strcmp(*l, label) == 0) {
            return true;
        }
    }
    return false;
}

/* Hash one row's type definitions: QN -> its def object (both borrowed from
 * the returned doc, which the caller frees). A row that does not parse
 * returns NULL; the planner has validated every row it passes. */
static yyjson_doc *surface_row_types(const char *json, CBMHashTable *types, uint64_t *work) {
    yyjson_doc *doc = json ? yyjson_read(json, strlen(json), 0) : NULL;
    yyjson_val *lsp = doc ? yyjson_obj_get(yyjson_doc_get_root(doc), "lsp") : NULL;
    if (!yyjson_is_arr(lsp)) {
        return doc;
    }
    yyjson_arr_iter it = yyjson_arr_iter_with(lsp);
    for (yyjson_val *d = yyjson_arr_iter_next(&it); d; d = yyjson_arr_iter_next(&it)) {
        if (work) {
            (*work)++;
        }
        const char *qn = yyjson_get_str(yyjson_obj_get(d, "qn"));
        if (qn &&
            surface_type_label(yyjson_get_int(yyjson_obj_get(d, "lg")),
                               yyjson_get_str(yyjson_obj_get(d, "lb"))) &&
            !cbm_ht_get(types, qn)) {
            cbm_ht_set(types, qn, d);
        }
    }
    return doc;
}

typedef struct {
    const CBMHashTable *other; /* the row's types on the other side */
    CBMHashTable *gone;        /* QNs whose type definition changed or left (owned keys) */
    bool appeared;
} surface_type_cmp_t;

static void surface_type_appeared(const char *qn, void *val, void *ud) {
    (void)val;
    surface_type_cmp_t *c = (surface_type_cmp_t *)ud;
    if (!cbm_ht_get(c->other, qn)) {
        c->appeared = true;
    }
}

static void surface_type_changed(const char *qn, void *val, void *ud) {
    surface_type_cmp_t *c = (surface_type_cmp_t *)ud;
    yyjson_val *now = (yyjson_val *)cbm_ht_get(c->other, qn);
    if ((now && surface_obj_equal_except((yyjson_val *)val, now, "ty")) ||
        cbm_ht_get(c->gone, qn)) {
        return;
    }
    char *key = cbm_alloc(CBM_MEM_CLASS_OTHER, strlen(qn) + 1);
    if (key) {
        memcpy(key, qn, strlen(qn) + 1);
        cbm_ht_set(c->gone, key, key);
    }
}

static void surface_free_key(const char *key, void *val, void *ud) {
    (void)val;
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

/* True when one of the identities stored in `ty` ("spelling=QN|...") names a
 * QN of `gone`. */
static bool surface_names_gone(const char *ty, const CBMHashTable *gone, char **buf, size_t *cap,
                               uint64_t *work) {
    for (const char *p = ty; p && *p;) {
        const char *eq = strchr(p, '=');
        if (!eq) {
            return false;
        }
        const char *bar = strchr(eq, '|');
        size_t len = bar ? (size_t)(bar - eq - 1) : strlen(eq + 1);
        if (work) {
            *work += (uint64_t)(len + (size_t)(eq - p) + 1);
        }
        if (len + 1 > *cap) {
            size_t grown_cap = (len + 1) * 2;
            char *grown = cbm_realloc(CBM_MEM_CLASS_OTHER, *buf, grown_cap);
            if (!grown) {
                return true; /* cannot tell: decline */
            }
            *buf = grown;
            *cap = grown_cap;
        }
        memcpy(*buf, eq + 1, len);
        (*buf)[len] = '\0';
        if (cbm_ht_get(gone, *buf)) {
            return true;
        }
        p = bar ? bar + 1 : eq + 1 + len;
    }
    return false;
}

const char *cbm_lsp_surface_identity_decline(const char *const *old_rows,
                                             const char *const *new_rows, int changed_count,
                                             const cbm_lsp_surface_row_t *stored, int stored_count,
                                             uint64_t *work) {
    const char *decline = NULL;
    CBMHashTable *gone = cbm_ht_create(CBM_SZ_64);
    if (!gone) {
        return "alloc";
    }
    for (int i = 0; i < changed_count && !decline; i++) {
        CBMHashTable *before = cbm_ht_create(CBM_SZ_64);
        CBMHashTable *after = cbm_ht_create(CBM_SZ_64);
        yyjson_doc *old_doc = before ? surface_row_types(old_rows[i], before, work) : NULL;
        yyjson_doc *new_doc =
            after && new_rows[i] ? surface_row_types(new_rows[i], after, work) : NULL;
        if (!before || !after) {
            decline = "alloc";
        } else if (!old_doc || (new_rows[i] && !new_doc)) {
            decline = "surface_row_unreadable";
        } else {
            surface_type_cmp_t appear = {.other = before};
            cbm_ht_foreach(after, surface_type_appeared, &appear);
            surface_type_cmp_t change = {.other = after, .gone = gone};
            cbm_ht_foreach(before, surface_type_changed, &change);
            if (appear.appeared) {
                decline = "declared_types_changed";
            }
        }
        yyjson_doc_free(old_doc);
        yyjson_doc_free(new_doc);
        cbm_ht_free(before);
        cbm_ht_free(after);
    }
    /* A changed or departed type matters only when an identity names it:
     * read the stored identities (only rows that hold one are parsed). */
    char *buf = NULL;
    size_t cap = 0;
    for (int r = 0; r < stored_count && !decline && cbm_ht_count(gone) > 0; r++) {
        const char *json = stored[r].defs_json;
        if (work && json) {
            *work += (uint64_t)strlen(json);
        }
        if (!json || !strstr(json, "\"ty\":")) {
            continue;
        }
        yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
        yyjson_val *lsp = doc ? yyjson_obj_get(yyjson_doc_get_root(doc), "lsp") : NULL;
        if (!doc) {
            decline = "surface_row_unreadable";
        }
        yyjson_arr_iter it = yyjson_arr_iter_with(lsp);
        for (yyjson_val *d = lsp ? yyjson_arr_iter_next(&it) : NULL; d && !decline;
             d = yyjson_arr_iter_next(&it)) {
            const char *ty = yyjson_get_str(yyjson_obj_get(d, "ty"));
            if (ty && surface_names_gone(ty, gone, &buf, &cap, work)) {
                decline = "identity_target_changed";
            }
        }
        yyjson_doc_free(doc);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, buf);
    cbm_ht_foreach(gone, surface_free_key, NULL);
    cbm_ht_free(gone);
    return decline;
}

/* ── Scope facts: the "is" key ──────────────────────────────────────────
 *
 * A file's scope facts (cbm.h, CBMScopeEvent), stored as
 *   "is": {"v": SURFACE_SCOPE_V, "ev": [[kind, flags, rank, ...], ...], "im": [module path, ...]}
 * where rank orders the stored events by position (equal positions share a
 * rank): an edit that moves bytes but keeps the facts keeps the stored bytes,
 * and so the surface hash. Per kind: DEF [.., name, qualified name, qual],
 * INCLUDE [.., index into "im", local name when it has one], ASSIGN [.., name,
 * qual when it has one], PACKAGE [.., name], PARENT, MEMBER and ACCESS [.., name
 * or null, qual], OPAQUE [..]. QREF, BODY and SHADOW events are not stored: they are read
 * where their own file is re-extracted (an older reader takes a row with
 * PACKAGE as malformed, so its repair declines to a full index).
 * Written only for a language with a scope row, so every other file's bytes
 * stay as they were. A row of such a language written by an older binary has
 * no "is": a reader must take its facts as unknown, never as empty. */
enum { SURFACE_SCOPE_V = 1 };

static bool surface_scope_stored(const CBMFileResult *r, const CBMScopeEvent *e) {
    switch (e->kind) {
    case CBM_SCOPE_INCLUDE:
        return e->index >= 0 && e->index < r->imports.count &&
               r->imports.items[e->index].module_path;
    case CBM_SCOPE_DEF:
        return e->index >= 0 && e->index < r->defs.count && e->name &&
               r->defs.items[e->index].qualified_name;
    case CBM_SCOPE_ASSIGN:
    case CBM_SCOPE_PACKAGE:
        return e->name != NULL;
    case CBM_SCOPE_PARENT:
    case CBM_SCOPE_MEMBER:
    case CBM_SCOPE_ACCESS:
        return e->qual != NULL;
    case CBM_SCOPE_OPAQUE:
        return true;
    default:
        return false;
    }
}

static bool surface_arr_add_str_or_null(yyjson_mut_doc *doc, yyjson_mut_val *arr, const char *s) {
    return s ? yyjson_mut_arr_add_strcpy(doc, arr, s) : yyjson_mut_arr_add_null(doc, arr);
}

/* One stored event into `ev` (its module path into `im`). */
static bool surface_scope_event(yyjson_mut_doc *doc, yyjson_mut_val *ev, yyjson_mut_val *im,
                                int *nim, const CBMFileResult *r, const CBMScopeEvent *e,
                                int rank) {
    yyjson_mut_val *a = yyjson_mut_arr(doc);
    bool ok = a && yyjson_mut_arr_add_int(doc, a, e->kind) &&
              yyjson_mut_arr_add_int(doc, a, e->flags) && yyjson_mut_arr_add_int(doc, a, rank);
    switch (e->kind) {
    case CBM_SCOPE_INCLUDE:
        ok = ok && yyjson_mut_arr_add_strcpy(doc, im, r->imports.items[e->index].module_path) &&
             yyjson_mut_arr_add_int(doc, a, (*nim)++);
        if (e->name) { /* a named import's local name (symbol-import rows only) */
            ok = ok && yyjson_mut_arr_add_strcpy(doc, a, e->name);
        }
        break;
    case CBM_SCOPE_PARENT:
    case CBM_SCOPE_MEMBER:
    case CBM_SCOPE_ACCESS:
        ok = ok && surface_arr_add_str_or_null(doc, a, e->name) &&
             yyjson_mut_arr_add_strcpy(doc, a, e->qual);
        break;
    case CBM_SCOPE_DEF:
        ok = ok && yyjson_mut_arr_add_strcpy(doc, a, e->name) &&
             yyjson_mut_arr_add_strcpy(doc, a, r->defs.items[e->index].qualified_name) &&
             surface_arr_add_str_or_null(doc, a, e->qual);
        break;
    case CBM_SCOPE_ASSIGN:
    case CBM_SCOPE_PACKAGE:
        ok = ok && yyjson_mut_arr_add_strcpy(doc, a, e->name);
        if (e->kind == CBM_SCOPE_ASSIGN && e->qual) { /* a full name (Scala) */
            ok = ok && yyjson_mut_arr_add_strcpy(doc, a, e->qual);
        }
        break;
    default:
        break;
    }
    return ok && yyjson_mut_arr_add_val(ev, a);
}

static bool surface_add_scope(yyjson_mut_doc *doc, yyjson_mut_val *root, const CBMFileResult *r,
                              CBMLanguage language) {
    if (!cbm_extract_scope_has_row(language)) {
        return true; /* no row: nothing to write */
    }
    yyjson_mut_val *is = yyjson_mut_obj(doc);
    yyjson_mut_val *ev = yyjson_mut_arr(doc);
    yyjson_mut_val *im = yyjson_mut_arr(doc);
    if (!is || !ev || !im) {
        return false;
    }
    int rank = -1;
    int64_t last = -1;
    int nim = 0;
    for (int i = 0; r && i < r->scope.count; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        if (!surface_scope_stored(r, e)) {
            continue;
        }
        if ((int64_t)e->pos != last) {
            rank++;
            last = e->pos;
        }
        if (!surface_scope_event(doc, ev, im, &nim, r, e, rank)) {
            return false;
        }
    }
    return yyjson_mut_obj_add_int(doc, is, "v", SURFACE_SCOPE_V) &&
           yyjson_mut_obj_add_val(doc, is, "ev", ev) && yyjson_mut_obj_add_val(doc, is, "im", im) &&
           yyjson_mut_obj_add_val(doc, root, "is", is);
}

static const char *surface_json_strdup(CBMArena *a, yyjson_val *v) {
    const char *s = v ? yyjson_get_str(v) : NULL;
    return s ? cbm_arena_strdup(a, s) : NULL;
}

/* One stored event into e (its definition into defs[*ndefs] for a DEF);
 * false: malformed. */
static bool surface_scope_event_parse(CBMArena *a, yyjson_val *item, size_t nim, CBMScopeEvent *e,
                                      CBMDefinition *defs, int *ndefs) {
    if (!yyjson_is_arr(item) || yyjson_arr_size(item) < 3) {
        return false;
    }
    yyjson_val *kind = yyjson_arr_get(item, 0);
    yyjson_val *flags = yyjson_arr_get(item, 1);
    yyjson_val *rank = yyjson_arr_get(item, 2);
    if (!yyjson_is_int(kind) || !yyjson_is_int(flags) || !yyjson_is_int(rank) ||
        yyjson_get_int(rank) < 0) {
        return false;
    }
    memset(e, 0, sizeof(*e));
    e->kind = (uint8_t)yyjson_get_int(kind);
    e->flags = (uint8_t)yyjson_get_int(flags);
    e->pos = (uint32_t)yyjson_get_int(rank);
    e->index = -1;
    yyjson_val *x = yyjson_arr_get(item, 3);
    switch (e->kind) {
    case CBM_SCOPE_INCLUDE:
        e->index = (int32_t)yyjson_get_int(x);
        if (yyjson_is_str(yyjson_arr_get(item, 4))) { /* a named import's local name */
            e->name = surface_json_strdup(a, yyjson_arr_get(item, 4));
        }
        return yyjson_is_int(x) && e->index >= 0 && (size_t)e->index < nim;
    case CBM_SCOPE_PARENT:
    case CBM_SCOPE_MEMBER:
    case CBM_SCOPE_ACCESS:
        e->name = yyjson_is_str(x) ? surface_json_strdup(a, x) : NULL;
        e->qual = surface_json_strdup(a, yyjson_arr_get(item, 4));
        return e->qual != NULL;
    case CBM_SCOPE_DEF: {
        CBMDefinition *d = &defs[*ndefs];
        memset(d, 0, sizeof(*d));
        e->name = surface_json_strdup(a, x);
        e->qual = surface_json_strdup(a, yyjson_arr_get(item, 5));
        d->name = e->name;
        d->qualified_name = surface_json_strdup(a, yyjson_arr_get(item, 4));
        e->index = (*ndefs)++;
        return e->name && d->qualified_name;
    }
    case CBM_SCOPE_ASSIGN:
    case CBM_SCOPE_PACKAGE:
        e->name = surface_json_strdup(a, x);
        if (e->kind == CBM_SCOPE_ASSIGN && yyjson_is_str(yyjson_arr_get(item, 4))) {
            e->qual = surface_json_strdup(a, yyjson_arr_get(item, 4)); /* its full name */
        }
        return e->name != NULL;
    case CBM_SCOPE_OPAQUE:
        return true;
    default:
        return false;
    }
}

int cbm_lsp_surface_scope_from_json(CBMArena *arena, const char *json, cbm_lsp_scope_facts_t *out) {
    if (!out) {
        return CBM_NOT_FOUND;
    }
    memset(out, 0, sizeof(*out));
    if (!arena || !json) {
        return CBM_NOT_FOUND;
    }
    yyjson_doc *jd = yyjson_read(json, strlen(json), 0);
    yyjson_val *root = jd ? yyjson_doc_get_root(jd) : NULL;
    yyjson_val *is = root ? yyjson_obj_get(root, "is") : NULL;
    if (!is) {
        yyjson_doc_free(jd);
        return jd ? 0 : CBM_NOT_FOUND;
    }
    yyjson_val *ver = yyjson_obj_get(is, "v");
    yyjson_val *ev = yyjson_obj_get(is, "ev");
    yyjson_val *im = yyjson_obj_get(is, "im");
    bool ok = yyjson_is_int(ver) && yyjson_get_int(ver) == SURFACE_SCOPE_V && yyjson_is_arr(ev) &&
              yyjson_is_arr(im);
    size_t nev = ok ? yyjson_arr_size(ev) : 0;
    size_t nim = ok ? yyjson_arr_size(im) : 0;
    CBMScopeEvent *events = nev ? cbm_arena_alloc(arena, nev * sizeof(*events)) : NULL;
    CBMDefinition *defs = nev ? cbm_arena_alloc(arena, nev * sizeof(*defs)) : NULL;
    const char **modules = nim ? cbm_arena_alloc(arena, nim * sizeof(*modules)) : NULL;
    ok = ok && (!nev || (events && defs)) && (!nim || modules);
    size_t idx;
    size_t max;
    yyjson_val *item;
    if (ok) {
        yyjson_arr_foreach(im, idx, max, item) {
            modules[idx] = surface_json_strdup(arena, item);
            ok = ok && modules[idx];
        }
    }
    int ndefs = 0;
    if (ok) {
        yyjson_arr_foreach(ev, idx, max, item) {
            ok = ok && surface_scope_event_parse(arena, item, nim, &events[idx], defs, &ndefs);
        }
    }
    yyjson_doc_free(jd);
    if (!ok) {
        return CBM_NOT_FOUND;
    }
    *out = (cbm_lsp_scope_facts_t){.events = events,
                                   .event_count = (int)nev,
                                   .defs = defs,
                                   .def_count = ndefs,
                                   .modules = modules,
                                   .module_count = (int)nim};
    return SKIP_ONE;
}

static uint64_t surface_declared_text(uint64_t hash, const char *text) {
    text = text ? text : "";
    return XXH3_64bits_withSeed(text, strlen(text) + SKIP_ONE, hash);
}

/* Rust: the types a definition writes in its signature, or a field's type,
 * as written. A Rust row holds every one of them, resolved where the project
 * knows the path (surface_other_files_decide). */
static uint64_t surface_declared_rust(uint64_t hash, const CBMDefinition *d) {
    if (d->label && strcmp(d->label, "Field") == 0) {
        hash = surface_declared_text(hash, d->parent_class);
        hash = surface_declared_text(hash, d->name);
        return surface_declared_text(hash, d->return_type);
    }
    if (!d->return_type && !d->signature_param_types) {
        return hash;
    }
    hash = surface_declared_text(hash, d->qualified_name);
    hash = surface_declared_text(hash, d->return_type);
    for (int p = 0; d->signature_param_types && p < d->signature_param_count; p++) {
        hash = surface_declared_text(hash, d->signature_param_types[p]);
    }
    return surface_declared_text(hash, NULL);
}

/* Whether the file writes a name that another file decides: a base, a field's, a
 * parameter's, a result's or a variable's type. Without one, an import inside a
 * function is part of that function's body. */
static bool surface_names_types(const CBMFileResult *result) {
    bool named = result->field_types.count > 0;
    for (int i = 0; i < result->defs.count && !named; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        named = (d->base_classes && d->base_classes[0]) || (d->return_type && d->return_type[0]) ||
                (d->param_types && d->param_types[0]) ||
                (d->type_facts && d->type_facts->value_type);
        for (int p = 0; !named && d->signature_param_types && p < d->signature_param_count; p++) {
            named = d->signature_param_types[p] && strcmp(d->signature_param_types[p], "?") != 0;
        }
    }
    return named;
}

/* Python and Rust: the other inputs of the values a row leaves to other files.
 * Identities ("ty") read the names a class body or a function binds and the
 * type parameters (CBMDefTypeFacts); bases, field types and Rust signature
 * types resolve through the imports, all of them, also the ones only an
 * annotation uses. Imports without their place in the file; one inside a function
 * only where the file names a type; no parameter names, no default values. */
static uint64_t surface_declared_inputs(uint64_t hash, const CBMFileResult *result) {
    bool names_types = surface_names_types(result);
    for (int i = 0; i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        const CBMDefTypeFacts *f = d->type_facts;
        if (f && (f->class_bindings || f->global_names || f->type_params)) {
            hash = surface_declared_text(hash, d->qualified_name);
            hash = surface_declared_text(hash, f->class_bindings);
            hash = surface_declared_text(hash, f->global_names);
            hash = surface_declared_text(hash, f->type_params);
        }
    }
    for (int i = 0; i < result->imports.count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        if (imp->function_scope && !names_types) {
            continue;
        }
        hash = surface_declared_text(hash, imp->local_name);
        hash = surface_declared_text(hash, imp->module_path);
        hash = surface_declared_text(hash, imp->member);
        const char flags[] = {
            (char)('0' + imp->is_default),     (char)('0' + imp->type_checking_only),
            (char)('0' + imp->function_scope), (char)('0' + imp->local_name_synthesized),
            (char)('a' + imp->kind),           '\0'};
        hash = surface_declared_text(hash, flags);
    }
    return hash;
}

/* What stands behind the values of a row that other files decide
 * (surface_same_defs), as the source text has it: the bases of the definitions,
 * and for each field the name that the fold of the fields looks up
 * (pxc_field_items), JS/TS and Python each with its own annotation reader.
 * Whether the name can be found is not asked here: a full index finds
 * `models.User` in ways that this file does not show. A JS/TS field for which
 * there is no name to look up (`string`, a union) is in no row and counts for
 * nothing; a Python row holds it without a type, so it counts by its name. Rust:
 * every field type and every type of a signature. Python and Rust also the other
 * inputs of those values (surface_declared_inputs). The number is hashed with the
 * row: a field that gets a class of another file for its type is missing from the
 * row of the file read alone, just as it was from the stored one. Parameter names
 * and default values are not in it. */
static uint64_t surface_declared(const CBMFileResult *result, CBMLanguage language) {
    uint64_t hash = 0;
    for (int i = 0; i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        for (int b = 0; d->base_classes && d->base_classes[b]; b++) {
            hash = surface_declared_text(hash, d->qualified_name);
            hash = surface_declared_text(hash, d->base_classes[b]);
        }
        if (language == CBM_LANG_RUST) {
            hash = surface_declared_rust(hash, d);
        }
    }
    if (language == CBM_LANG_PYTHON || language == CBM_LANG_RUST) {
        hash = surface_declared_inputs(hash, result);
    }
    if (result->field_types.count == 0 || language == CBM_LANG_RUST) {
        return hash;
    }
    CBMArena names;
    cbm_arena_init(&names);
    for (int i = 0; i < result->field_types.count; i++) {
        const CBMFieldType *field = &result->field_types.items[i];
        const char *type = language == CBM_LANG_PYTHON
                               ? cbm_pxc_py_annotation_type_name(&names, field->type_text)
                               : cbm_pxc_ts_annotation_type_name(&names, field->type_text);
        if (type || language == CBM_LANG_PYTHON) {
            hash = surface_declared_text(hash, field->class_qn);
            hash = surface_declared_text(hash, field->field_name);
            hash = surface_declared_text(hash, type);
        }
    }
    cbm_arena_destroy(&names);
    return hash;
}

/* Serialize one file's surface: its slice of all_defs plus the registry-only
 * symbols from its raw extraction defs. Returns the JSON string (malloc'd, or
 * from `alc` when given) and its length. With `stored`, each def's
 * declared-type identities ("ty") and the C++ namespaces ("cns") are written as
 * well: the stored row carries them, the hashed bytes do not. */
static char *surface_file_to_json(const CBMFileResult *result, CBMLanguage language,
                                  const char *rel_path, const CBMLSPDef *defs, int def_count,
                                  bool stored, const yyjson_alc *alc, size_t *out_len) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    if (!doc) {
        return NULL;
    }
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, root);
    if ((unsigned)language >= CBM_LANG_COUNT ||
        !yyjson_mut_obj_add_int(doc, root, "v", SURFACE_CODEC_VERSION) ||
        !yyjson_mut_obj_add_int(doc, root, "lang", (int)language)) {
        yyjson_mut_doc_free(doc);
        return NULL;
    }
    /* The C++ namespaces the file opens decide the label of `ns::f` in the
     * files that include it (#3474). Right after "lang", where the reader looks
     * for it; written only when there are some, so every other row stays as
     * before. Never hashed (see SURFACE_CODEC_VERSION). */
    if (stored && result && result->cpp_namespaces) {
        yyjson_mut_obj_add_str(doc, root, "cns", result->cpp_namespaces);
    }

    yyjson_mut_val *lsp = yyjson_mut_arr(doc);
    const char *usings = NULL;
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        yyjson_mut_val *o = yyjson_mut_obj(doc);
        add_str_or_null(doc, o, "qn", d->qualified_name);
        add_str_or_null(doc, o, "sn", d->short_name);
        add_str_or_null(doc, o, "lb", d->label);
        add_str_or_null(doc, o, "rt", d->receiver_type);
        add_str_or_null(doc, o, "dm", d->def_module_qn);
        add_str_or_null(doc, o, "ret", d->return_types);
        add_str_or_null(doc, o, "emb", d->embedded_types);
        add_str_or_null(doc, o, "fd", d->field_defs);
        add_str_or_null(doc, o, "mn", d->method_names_str);
        add_str_array_or_null(doc, o, "spt", d->signature_param_types, d->signature_param_count);
        /* Kotlin's and C#'s parameter marks, only where a definition has one: every
         * other row stays as before. */
        if (d->signature_param_marks) {
            yyjson_mut_obj_add_str(doc, o, "spm", d->signature_param_marks);
        }
        yyjson_mut_obj_add_bool(doc, o, "ii", d->is_interface);
        yyjson_mut_obj_add_int(doc, o, "lg", (int)d->lang);
        add_str_or_null(doc, o, "ns", d->namespace_name);
        add_str_or_null(doc, o, "tq", d->trait_qn);
        yyjson_mut_obj_add_bool(doc, o, "ir", d->is_rust_impl_relation);
        yyjson_mut_obj_add_bool(doc, o, "ab", d->is_abstract);
        add_str_array_or_null(doc, o, "dec", d->decorators, -1);
        add_str_or_null(doc, o, "al", d->alias_target);
        add_str_or_null(doc, o, "sk", d->supertype_kinds);
        add_str_or_null(doc, o, "mr", d->member_rules);
        yyjson_mut_obj_add_bool(doc, o, "sg", d->is_singleton);
        if (d->members_unread) {
            yyjson_mut_obj_add_bool(doc, o, "mu", true);
        }
        /* Kotlin's `override`, only where a definition carries it: every
         * other row stays as before. */
        if (d->is_override) {
            yyjson_mut_obj_add_bool(doc, o, "ov", true);
        }
        /* A C# extension method's, the same way. */
        if (d->is_extension) {
            yyjson_mut_obj_add_bool(doc, o, "ex", true);
            yyjson_mut_obj_add_bool(doc, o, "ec", d->is_conditional);
            add_str_or_null(doc, o, "eb", d->extension_bound);
        }
        add_str_or_null(doc, o, "mx", d->mixin_refs);
        yyjson_mut_obj_add_bool(doc, o, "gt", d->is_getter);
        yyjson_mut_obj_add_bool(doc, o, "st", d->is_setter);
        if (d->shared_member) {
            yyjson_mut_obj_add_bool(doc, o, "sm", true);
        }
        if (d->type_params) {
            yyjson_mut_obj_add_str(doc, o, "tp", d->type_params);
        }
        if (d->usings && d->usings != usings) { /* one text for the whole file */
            usings = d->usings;
            yyjson_mut_obj_add_str(doc, root, "us", usings);
        }
        /* Stored for the routes that resolve against this row without
         * re-extracting it; never hashed (see SURFACE_CODEC_VERSION). */
        if (stored && d->type_scope) {
            yyjson_mut_obj_add_str(doc, o, "ty", d->type_scope);
        }
        yyjson_mut_arr_add_val(lsp, o);
    }
    yyjson_mut_obj_add_val(doc, root, "lsp", lsp);

    yyjson_mut_val *reg = yyjson_mut_arr(doc);
    if (result) {
        for (int i = 0; i < result->defs.count; i++) {
            const CBMDefinition *d = &result->defs.items[i];
            if (!surface_reg_only_label(d->label) || !d->name || !d->qualified_name) {
                continue;
            }
            yyjson_mut_val *o = yyjson_mut_obj(doc);
            yyjson_mut_obj_add_str(doc, o, "n", d->name);
            yyjson_mut_obj_add_str(doc, o, "q", d->qualified_name);
            yyjson_mut_obj_add_str(doc, o, "k", d->label);
            yyjson_mut_arr_add_val(reg, o);
        }
    }
    yyjson_mut_obj_add_val(doc, root, "reg", reg);

    if (result &&
        (language == CBM_LANG_JAVASCRIPT || language == CBM_LANG_TYPESCRIPT ||
         language == CBM_LANG_TSX || language == CBM_LANG_PYTHON || language == CBM_LANG_RUST)) {
        yyjson_mut_obj_add_uint(doc, root, SURFACE_DECLARED, surface_declared(result, language));
    }

    /* VB.NET declared types the cross-file receiver resolution reads
     * (review #3402): Field/Property return types and <Extension()>
     * receiver types. A change in either must change the surface, or
     * callers that bound through the member's declared type keep stale
     * edges — the closure planner declines the repair when these differ
     * (cbm_lsp_surface_key_changed). Written only for .vb files with
     * such defs: every other file's surface bytes — and so its sha — stay
     * exactly what they were. The decoder ignores this key; it feeds the
     * early-cutoff hash and the comparison only. */
    if (language == CBM_LANG_VISUALBASIC) {
        yyjson_mut_val *vb = NULL;
        for (int i = 0; result && i < result->defs.count; i++) {
            const CBMDefinition *d = &result->defs.items[i];
            if (!d->label || !d->qualified_name) {
                continue;
            }
            bool member = (strcmp(d->label, "Field") == 0 || strcmp(d->label, "Property") == 0) &&
                          d->return_type && d->return_type[0];
            bool ext = false;
            const char *recv = NULL;
            if (!member && (strcmp(d->label, "Method") == 0 || strcmp(d->label, "Function") == 0)) {
                for (const char **kv = d->extra_props; kv && kv[0] && kv[1]; kv += 2) {
                    if (strcmp(kv[0], "extension") == 0 && strcmp(kv[1], "true") == 0) {
                        ext = true;
                    } else if (strcmp(kv[0], "extension_recv") == 0) {
                        recv = kv[1];
                    }
                }
            }
            if (!member && !ext) {
                continue;
            }
            if (!vb) {
                vb = yyjson_mut_arr(doc);
            }
            yyjson_mut_val *o = yyjson_mut_obj(doc);
            yyjson_mut_obj_add_str(doc, o, "q", d->qualified_name);
            if (member) {
                yyjson_mut_obj_add_str(doc, o, "t", d->return_type);
                /* A module global's visibility decides whether other files
                 * may type a bare receiver through it; a Public -> Private
                 * edit must change the surface like a type change does. */
                for (const char **kv = d->extra_props; kv && kv[0] && kv[1]; kv += 2) {
                    if (strcmp(kv[0], "vb_module") == 0 && strcmp(kv[1], "true") == 0) {
                        yyjson_mut_obj_add_int(doc, o, "m", 1);
                        break;
                    }
                }
            } else {
                yyjson_mut_obj_add_str(doc, o, "e", recv ? recv : "");
            }
            yyjson_mut_arr_add_val(vb, o);
        }
        if (vb) {
            yyjson_mut_obj_add_val(doc, root, "vb", vb);
        }
    }

    yyjson_mut_val *swift = NULL;
    for (int i = 0; result && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        if (!d->qn_sig_off || !d->qualified_name) {
            continue;
        }
        if (!swift) {
            swift = yyjson_mut_arr(doc);
        }
        yyjson_mut_val *o = yyjson_mut_obj(doc);
        yyjson_mut_obj_add_str(doc, o, "q", d->qualified_name);
        char defaults[CBM_SZ_16 + SKIP_ONE];
        (void)snprintf(defaults, sizeof(defaults), "%016llx",
                       (unsigned long long)d->param_default_mask);
        yyjson_mut_obj_add_strcpy(doc, o, "d", defaults);
        yyjson_mut_obj_add_int(doc, o, "p", d->selector_param_count);
        yyjson_mut_obj_add_str(doc, o, "s", d->call_selector ? d->call_selector : "");
        yyjson_mut_arr_add_val(swift, o);
    }
    if (swift) {
        yyjson_mut_obj_add_val(doc, root, "callables", swift);
    }

    /* #1916: an axios instance binding's baseURL is consumed by the files
     * that import it (their HTTP_CALLS compose base + path), so a changed
     * base must change the surface or those importers keep stale edges.
     * Written only when the file has such a binding: every other file's
     * surface bytes — and so its sha — stay exactly what they were. The
     * decoder ignores this key; it feeds the early-cutoff hash only. */
    yyjson_mut_val *http = NULL;
    for (int i = 0; result && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        if (!d->http_client || !d->qualified_name) {
            continue;
        }
        if (!http) {
            http = yyjson_mut_arr(doc);
        }
        yyjson_mut_val *o = yyjson_mut_obj(doc);
        yyjson_mut_obj_add_str(doc, o, "q", d->qualified_name);
        yyjson_mut_obj_add_str(doc, o, "c", d->http_client);
        add_str_or_null(doc, o, "b", d->http_base_url);
        yyjson_mut_arr_add_val(http, o);
    }
    if (http) {
        yyjson_mut_obj_add_val(doc, root, "http", http);
    }

    /* #1147: likewise the URLs of a JS/TS constant (CBM_PROP_URL_CONSTANTS),
     * which the client calls of its importers are made of. */
    yyjson_mut_val *urls = NULL;
    for (int i = 0; result && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        for (const char **kv = d->extra_props; kv && kv[0] && kv[SKIP_ONE]; kv += PAIR_LEN) {
            if (strcmp(kv[0], CBM_PROP_URL_CONSTANTS) == 0 && d->qualified_name) {
                urls = urls ? urls : yyjson_mut_arr(doc);
                yyjson_mut_arr_add_str(doc, urls, d->qualified_name);
                yyjson_mut_arr_add_str(doc, urls, kv[SKIP_ONE]);
            }
        }
    }
    if (urls) {
        yyjson_mut_obj_add_val(doc, root, "urls", urls);
    }

    /* A generated Go or Python client's proto service keys the Route of every
     * call made through it (emit_grpc_edge, cbm_pipeline_emit_grpc_stub), so a
     * changed proto package changes edges of other files
     * (cbm_lsp_surface_key_changed). So do the services a type serves and the
     * methods of a generated server base: they decide the HANDLES of methods that
     * may be in any file of the package (create_grpc_handles). And a constant
     * with such a name, which goes with its own: two may swap theirs. Written
     * only when a file has one of these. */
    bool python = language == CBM_LANG_PYTHON;
    bool grpc_language = language == CBM_LANG_GO || python;
    yyjson_mut_val *grpc = NULL;
    for (int i = 0; result && grpc_language && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        const char *owner = d->parent_class ? strrchr(d->parent_class, '.') : NULL;
        if (owner && d->name &&
            (python ? cbm_py_grpc_server_base(d->parent_class)
                    : cbm_go_grpc_server_base(owner + 1))) {
            grpc = grpc ? grpc : yyjson_mut_arr(doc);
            yyjson_mut_arr_add_str(doc, grpc, d->name);
        }
        for (const char **kv = d->extra_props; kv && kv[0] && kv[1]; kv += 2) {
            if (strcmp(kv[0], CBM_PROP_GRPC_SERVICE) != 0 &&
                strcmp(kv[0], CBM_PROP_GRPC_SERVES) != 0) {
                continue;
            }
            grpc = grpc ? grpc : yyjson_mut_arr(doc);
            if (d->label && d->name && strcmp(d->label, "Variable") == 0) {
                yyjson_mut_arr_add_str(doc, grpc, d->name);
            }
            yyjson_mut_arr_add_str(doc, grpc, kv[1]);
        }
    }
    if (grpc) {
        yyjson_mut_obj_add_val(doc, root, "grpc", grpc);
    }

    /* The members that no lookup by name finds: when they change, so does what files
     * with no edge into this one find (cbm_lsp_surface_key_changed). */
    yyjson_mut_val *shared = NULL;
    for (int i = 0; result && i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        if (d->extra_props && cbm_props_have(d->extra_props, CBM_PROP_SHARED_MEMBER)) {
            shared = shared ? shared : yyjson_mut_arr(doc);
            yyjson_mut_arr_add_str(doc, shared, d->qualified_name);
        }
    }
    if (shared) {
        yyjson_mut_obj_add_val(doc, root, "shared", shared);
    }

    /* The doc-link scope (doclink.h): what other files' doc-comment
     * references resolve against -- namespaces, usings, type and member
     * declarations -- without line numbers, so a body edit keeps it. A
     * changed scope changes the hash, and the closure planner reads it to
     * decide whether a repair can stay local. Written only for files that
     * have one: every other file's surface bytes stay exactly as they were.
     * The defs decoder ignores this key; cbm_doclinks_scopes_from_surfaces
     * reads it back for the files an incremental run does not re-extract. */
    if (result && result->doc_scope) {
        /* a scope this run's reader refuses is stored as its language's
         * rejected marker: a later run then treats the file as this one does
         * (doc_links.h, scope_accepted) */
        char *marker = NULL;
        const char *kept = cbm_doclinks_storable_scope(result->doc_scope, &marker);
        char *portable = kept ? cbm_doclink_portable_scope(kept) : NULL;
        cbm_free(CBM_MEM_CLASS_OTHER, marker);
        if (!portable) {
            yyjson_mut_doc_free(doc);
            return NULL; /* a missing scope would diverge silently: fail the row */
        }
        yyjson_mut_obj_add_strcpy(doc, root, "dl", portable);
        cbm_free(CBM_MEM_CLASS_OTHER, portable);
    }

    /* The package of a file that has no doc-link scope to hold it: an import in
     * another file finds the file by it, or no longer does, without an edge. */
    if (result && result->namespace_name && cbm_package_for_jvm_only(language)) {
        yyjson_mut_obj_add_str(doc, root, "pkg", result->namespace_name);
    }

    if (!surface_add_python_namespace(doc, root, result, language, rel_path)) {
        yyjson_mut_doc_free(doc);
        return NULL;
    }
    if (!surface_add_scope(doc, root, result, language)) {
        yyjson_mut_doc_free(doc);
        return NULL; /* missing facts would diverge silently: fail the row */
    }
    /* Names, types and strings come from source text, which need not be UTF-8:
     * one such byte must not cost the repository every surface row. */
    char *json = cbm_json_write_text(doc, alc, out_len);
    yyjson_mut_doc_free(doc);
    return json;
}

/* One file's row, written in place: files are independent (their own result,
 * their own def slice), so the pass runs them in parallel. Sequentially it was
 * 1.15 s of the Go corpus's cross-LSP prepare (profile, 2026-09-17). */
typedef struct {
    const cbm_pipeline_ctx_t *ctx;
    const char *project;
    CBMFileResult **cache;
    const cbm_file_info_t *files;
    const CBMLSPDef *all_defs;
    const int *def_starts;
    cbm_lsp_surface_row_t *rows;
    int file_count;
    _Atomic int next_file;
    _Atomic bool failed;
} surface_job_t;

/* Row strings are released with cbm_store_free_lsp_surfaces (free), so they
 * come from the C heap: one place allocates them. */
static char *surface_row_alloc(size_t n) {
    return malloc(n);
}

static char *surface_row_strdup(const char *s) {
    size_t n = strlen(s);
    char *copy = surface_row_alloc(n + 1);
    if (copy) {
        memcpy(copy, s, n + 1);
    }
    return copy;
}

/* CBMFileResult.included_files, one file per line ("" when none). */
static char *surface_row_included_files(const CBMFileResult *fr) {
    size_t len = 0;
    for (const char *const *f = fr->included_files; f && *f; f++) {
        len += strlen(*f) + 1;
    }
    char *out = surface_row_alloc(len + 1);
    if (!out) {
        return NULL;
    }
    size_t at = 0;
    for (const char *const *f = fr->included_files; f && *f; f++) {
        size_t n = strlen(*f);
        memcpy(out + at, *f, n);
        at += n;
        out[at++] = '\n';
    }
    out[at] = '\0';
    return out;
}

/* A C++ file's row `json` with the digest of the file's #include lines ("inc")
 * added: a header that gains or loses one changes what its includers see
 * (closure_add_cpp_includers). Made after the hash is taken, which leaves it
 * out: the includes of a file are no part of its surface. */
static char *surface_row_with_includes(const char *json, size_t len, const CBMFileResult *fr) {
    cbm_sha256_ctx sha;
    cbm_sha256_init(&sha);
    for (int i = 0; i < fr->imports.count; i++) {
        const char *path = fr->imports.items[i].module_path;
        if (path) {
            cbm_sha256_update(&sha, path, strlen(path) + 1);
        }
    }
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&sha, digest);
    unsigned long long head = 0;
    memcpy(&head, digest, sizeof(head));
    char *out = surface_row_alloc(len + CBM_SZ_64);
    if (out) {
        memcpy(out, json, len);
        /* over the closing brace */
        (void)snprintf(out + len - 1, CBM_SZ_64, ",\"inc\":\"%016llx\"}", head);
    }
    return out;
}

static void surface_row_build(int i, void *arg) {
    surface_job_t *job = (surface_job_t *)arg;
    if (atomic_load_explicit(&job->failed, memory_order_relaxed)) {
        return;
    }
    bool loaded = false;
    CBMFileResult *fr = cbm_pipeline_result_acquire(job->ctx, job->cache, i, NULL, &loaded);
    if (!fr) {
        /* Never parsed this run (read/extract skip): no surface claim.
         * The routing layer treats a missing row as "must full-rebuild
         * before this file can be reasoned about", which is the correct
         * fail-closed default for an unreadable file. */
        return;
    }
    int start = job->def_starts ? job->def_starts[i] : 0;
    int end = job->def_starts ? job->def_starts[i + 1] : 0;
    const CBMLSPDef *slice = job->all_defs ? job->all_defs + start : NULL;
    bool unhashed = fr->cpp_namespaces != NULL;
    for (int d = 0; slice && d < end - start && !unhashed; d++) {
        unhashed = slice[d].type_scope != NULL;
    }
    CBMLanguage lang = job->files[i].language;
    bool includes = (lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA) && fr->imports.count > 0;
    size_t json_len = 0;
    /* The hash covers the row without identities and C++ namespaces; a row that
     * has some is written a second time with them, for storage, and one with
     * includes is copied (the text before is then a memory-core buffer, released here). */
    char *json = surface_file_to_json(
        fr, job->files[i].language, job->files[i].rel_path, slice, end - start, false,
        unhashed || includes ? cbm_json_writer_allocator() : NULL, &json_len);
    char sha[CBM_SHA256_HEX_LEN + 1];
    if (json) {
        cbm_sha256_hex(json, json_len, sha);
    }
    if (json && unhashed) {
        size_t stored_len = 0;
        char *stored = surface_file_to_json(
            fr, job->files[i].language, job->files[i].rel_path, slice, end - start, true,
            includes ? cbm_json_writer_allocator() : NULL, &stored_len);
        cbm_free(CBM_MEM_CLASS_OTHER, json);
        json = stored;
        json_len = stored_len;
    }
    if (json && includes) {
        char *stored = surface_row_with_includes(json, json_len, fr);
        cbm_free(CBM_MEM_CLASS_OTHER, json);
        json = stored;
    }
    char *included = surface_row_included_files(fr);
    cbm_pipeline_result_release(fr, loaded);
    if (!json || !included) {
        free(json);
        free(included);
        atomic_store_explicit(&job->failed, true, memory_order_relaxed);
        return;
    }
    cbm_lsp_surface_row_t *r = &job->rows[i];
    r->defs_json = json; /* set first: it marks the row present for the compaction */
    r->project = surface_row_strdup(job->project);
    r->rel_path = surface_row_strdup(job->files[i].rel_path);
    r->surface_sha = surface_row_strdup(sha);
    r->ref_bloom = NULL;
    r->ref_bloom_len = 0;
    r->config_ctx = surface_row_strdup("");
    r->included_files = included;
    if (!r->project || !r->rel_path || !r->surface_sha || !r->config_ctx) {
        atomic_store_explicit(&job->failed, true, memory_order_relaxed);
    }
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static cbm_lsp_surface_row_observer_fn g_row_observer;
static void *g_row_observer_ctx;

void cbm_lsp_surface_test_set_row_observer(cbm_lsp_surface_row_observer_fn observer, void *ctx) {
    g_row_observer = observer;
    g_row_observer_ctx = ctx;
}
#endif

static void surface_row_one(int i, void *arg) {
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    if (g_row_observer) {
        g_row_observer(i, true, g_row_observer_ctx);
    }
#endif
    surface_row_build(i, arg);
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    if (g_row_observer) {
        g_row_observer(i, false, g_row_observer_ctx);
    }
#endif
}

/* The pool also runs work on its caller. Dispatch at most one coarse job per
 * allowed participant, each stealing files, so the total active row builders
 * cannot exceed the pipeline budget even when the caller takes a job. */
static void surface_rows_worker(int worker, void *arg) {
    (void)worker;
    surface_job_t *job = arg;
    for (;;) {
        int i = atomic_fetch_add_explicit(&job->next_file, 1, memory_order_relaxed);
        if (i >= job->file_count) {
            break;
        }
        surface_row_one(i, job);
    }
}

int cbm_lsp_surface_build_rows(const cbm_pipeline_ctx_t *ctx, const char *project,
                               CBMFileResult **cache, const cbm_file_info_t *files, int file_count,
                               const CBMLSPDef *all_defs, const int *def_starts,
                               cbm_lsp_surface_row_t **out_rows, int *out_count) {
    *out_rows = NULL;
    *out_count = 0;
    if (file_count <= 0) {
        return 0;
    }
    cbm_lsp_surface_row_t *rows = calloc((size_t)file_count, sizeof(*rows));
    if (!rows) {
        return -1;
    }
    surface_job_t job = {
        .ctx = ctx,
        .project = project,
        .cache = cache,
        .files = files,
        .all_defs = all_defs,
        .def_starts = def_starts,
        .rows = rows,
        .file_count = file_count,
    };
    atomic_init(&job.next_file, 0);
    atomic_init(&job.failed, false);
    int workers = cbm_pipeline_worker_count(ctx ? ctx->pipeline : NULL);
    if (workers > file_count) {
        workers = file_count;
    }
    cbm_parallel_for(workers, surface_rows_worker, &job,
                     (cbm_parallel_for_opts_t){.max_workers = workers, .force_pthreads = false});
    if (atomic_load_explicit(&job.failed, memory_order_relaxed)) {
        cbm_store_free_lsp_surfaces(rows, file_count); /* untouched rows are all NULL */
        return -1;
    }
    /* Present rows to the front, in file order: the same rows, in the same
     * order, as the sequential loop produced. */
    int n = 0;
    for (int i = 0; i < file_count; i++) {
        if (!rows[i].defs_json) {
            continue;
        }
        if (n != i) {
            rows[n] = rows[i];
            memset(&rows[i], 0, sizeof(rows[i]));
        }
        n++;
    }
    *out_rows = rows;
    *out_count = n;
    return 0;
}

const char *cbm_lsp_surface_cpp_namespaces(const char *defs_json) {
    static const char lang[] = "\"lang\":";
    static const char key[] = ",\"cns\":\"";
    const char *at = defs_json ? strstr(defs_json, lang) : NULL;
    if (!at) {
        return NULL;
    }
    at += sizeof(lang) - 1;
    at += strspn(at, "0123456789");
    /* C++ identifiers need no JSON escape. */
    return strncmp(at, key, sizeof(key) - 1) == 0 ? at + sizeof(key) - 1 : NULL;
}

static const char *arena_str_or_null(CBMArena *arena, yyjson_val *v) {
    if (!v || yyjson_is_null(v)) {
        return NULL;
    }
    const char *s = yyjson_get_str(v);
    return s ? cbm_arena_strdup(arena, s) : NULL;
}

static const char **arena_str_array(CBMArena *arena, yyjson_val *arr, bool null_terminated,
                                    int *out_count) {
    *out_count = 0;
    if (!arr || yyjson_is_null(arr) || !yyjson_is_arr(arr)) {
        return NULL;
    }
    int count = (int)yyjson_arr_size(arr);
    const char **items =
        cbm_arena_alloc(arena, (size_t)(count + (null_terminated ? 1 : 0)) * sizeof(char *));
    if (!items) {
        return NULL;
    }
    /* Iterate instead of yyjson_arr_get(i): that call is a linear scan for
     * non-flat arrays (arrays of objects are not flat), which turns this loop
     * into O(n^2) in the element count. */
    yyjson_arr_iter iter = yyjson_arr_iter_with(arr);
    int i = 0;
    yyjson_val *item;
    while ((item = yyjson_arr_iter_next(&iter))) {
        const char *s = yyjson_get_str(item);
        items[i++] = s ? cbm_arena_strdup(arena, s) : "?";
    }
    if (null_terminated) {
        items[count] = NULL;
    }
    *out_count = count;
    return items;
}

int cbm_lsp_surface_defs_from_json(CBMArena *arena, const char *defs_json, CBMLSPDef **out_defs) {
    *out_defs = NULL;
    if (!defs_json) {
        return -1;
    }
    yyjson_doc *doc = yyjson_read(defs_json, strlen(defs_json), 0);
    if (!doc) {
        return -1;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    CBMArena namespace_scratch;
    cbm_arena_init(&namespace_scratch);
    cbm_lsp_python_namespace_t namespace_payload = {0};
    int namespace_status =
        surface_python_namespace_parse(&namespace_scratch, root, &namespace_payload);
    cbm_arena_destroy(&namespace_scratch);
    yyjson_val *lsp = surface_unique_field(root, "lsp");
    if (namespace_status < 0) {
        yyjson_doc_free(doc);
        return -1;
    }
    int count = (int)yyjson_arr_size(lsp);
    if (count == 0) {
        yyjson_doc_free(doc);
        return 0;
    }
    CBMLSPDef *defs = cbm_arena_alloc(arena, (size_t)count * sizeof(CBMLSPDef));
    if (!defs) {
        yyjson_doc_free(doc);
        return -1;
    }
    memset(defs, 0, (size_t)count * sizeof(CBMLSPDef));
    /* Iterate instead of yyjson_arr_get(i). `lsp` is an array of objects, which
     * is not flat, so indexing rescans the preceding elements and the whole
     * decode becomes O(n^2). One generated data file with ~300k defs made this
     * step take minutes. */
    yyjson_arr_iter iter = yyjson_arr_iter_with(lsp);
    int i = 0;
    yyjson_val *o;
    const char *usings = arena_str_or_null(arena, yyjson_obj_get(root, "us"));
    while ((o = yyjson_arr_iter_next(&iter))) {
        CBMLSPDef *d = &defs[i++];
        d->qualified_name = arena_str_or_null(arena, yyjson_obj_get(o, "qn"));
        d->short_name = arena_str_or_null(arena, yyjson_obj_get(o, "sn"));
        d->label = arena_str_or_null(arena, yyjson_obj_get(o, "lb"));
        d->receiver_type = arena_str_or_null(arena, yyjson_obj_get(o, "rt"));
        d->def_module_qn = arena_str_or_null(arena, yyjson_obj_get(o, "dm"));
        d->return_types = arena_str_or_null(arena, yyjson_obj_get(o, "ret"));
        d->embedded_types = arena_str_or_null(arena, yyjson_obj_get(o, "emb"));
        d->field_defs = arena_str_or_null(arena, yyjson_obj_get(o, "fd"));
        d->method_names_str = arena_str_or_null(arena, yyjson_obj_get(o, "mn"));
        d->signature_param_types =
            arena_str_array(arena, yyjson_obj_get(o, "spt"), false, &d->signature_param_count);
        /* Read as stored: marks that are not one per entry leave the shape
         * unknown to the registrar (kotlin_lsp.c kt_apply_param_marks). */
        d->signature_param_marks = arena_str_or_null(arena, yyjson_obj_get(o, "spm"));
        d->is_interface = yyjson_get_bool(yyjson_obj_get(o, "ii"));
        d->lang = (CBMLanguage)yyjson_get_int(yyjson_obj_get(o, "lg"));
        d->namespace_name = arena_str_or_null(arena, yyjson_obj_get(o, "ns"));
        d->trait_qn = arena_str_or_null(arena, yyjson_obj_get(o, "tq"));
        d->is_rust_impl_relation = yyjson_get_bool(yyjson_obj_get(o, "ir"));
        d->is_abstract = yyjson_get_bool(yyjson_obj_get(o, "ab"));
        int dec_count = 0;
        d->decorators = arena_str_array(arena, yyjson_obj_get(o, "dec"), true, &dec_count);
        d->alias_target = arena_str_or_null(arena, yyjson_obj_get(o, "al"));
        d->is_singleton = yyjson_get_bool(yyjson_obj_get(o, "sg"));
        d->members_unread = yyjson_get_bool(yyjson_obj_get(o, "mu"));
        d->is_override = yyjson_get_bool(yyjson_obj_get(o, "ov"));
        d->is_extension = yyjson_get_bool(yyjson_obj_get(o, "ex"));
        d->is_conditional = yyjson_get_bool(yyjson_obj_get(o, "ec"));
        d->extension_bound = arena_str_or_null(arena, yyjson_obj_get(o, "eb"));
        d->mixin_refs = arena_str_or_null(arena, yyjson_obj_get(o, "mx"));
        d->type_params = arena_str_or_null(arena, yyjson_obj_get(o, "tp"));
        d->usings = d->embedded_types || d->field_defs || d->is_extension ? usings : NULL;
        d->type_scope = arena_str_or_null(arena, yyjson_obj_get(o, "ty"));
        d->supertype_kinds = arena_str_or_null(arena, yyjson_obj_get(o, "sk"));
        d->member_rules = arena_str_or_null(arena, yyjson_obj_get(o, "mr"));
        d->is_getter = yyjson_get_bool(yyjson_obj_get(o, "gt"));
        d->is_setter = yyjson_get_bool(yyjson_obj_get(o, "st"));
        d->shared_member = yyjson_get_bool(yyjson_obj_get(o, "sm"));
        if (!d->qualified_name || !d->short_name || !d->label) {
            /* A def the writer could not have produced: qn/sn/label are
             * unconditionally present in build_lsp_def output. Corrupt row. */
            yyjson_doc_free(doc);
            return -1;
        }
    }
    yyjson_doc_free(doc);
    *out_defs = defs;
    return count;
}
