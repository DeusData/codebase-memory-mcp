/*
 * pass_pkgmap.c — Generic package/module manifest resolution.
 *
 * Scans discovered files for manifest files (package.json, go.mod, Cargo.toml,
 * pyproject.toml, composer.json, pubspec.yaml, pom.xml, build.gradle, mix.exs,
 * *.gemspec, Package.swift) and builds a hash table mapping bare package specifiers to resolved
 * module QNs. This enables IMPORTS edges for non-relative imports like
 * "@myorg/pkg", "github.com/foo/bar", "use my_crate::foo".
 *
 * Integration: called from parallel extract workers (per-worker local arrays)
 * and merged sequentially before registry build.
 */
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/include_path.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/rust_scope.h"
#include "discover/discover.h"
#include "cbm.h"
#include "helpers.h" /* cbm_fqn_module_source_lang */
#include "foundation/arena.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/constants.h"
#include "foundation/dyn_array.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/str_util.h"
#include "foundation/win_utf8.h"
#include "foundation/yaml.h"

#include <yyjson/yyjson.h>

#include <ctype.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

/* Read an entire file into a core-owned buffer (class extract; release with
 * cbm_free(CBM_MEM_CLASS_EXTRACT, ...)). Returns NULL on failure. */
static char *pkgmap_read_file(const char *path, int *out_len) {
    FILE *f = cbm_fopen(path, "rb");
    if (!f) {
        return NULL;
    }
    (void)fseek(f, 0, SEEK_END);
    long size = ftell(f);
    (void)fseek(f, 0, SEEK_SET);
    if (size <= 0 || size > (long)CBM_SZ_1K * CBM_SZ_1K) { /* 1MB cap for manifests */
        (void)fclose(f);
        return NULL;
    }
    char *buf = (char *)cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)size + SKIP_ONE);
    if (!buf) {
        (void)fclose(f);
        return NULL;
    }
    size_t nread = fread(buf, SKIP_ONE, (size_t)size, f);
    (void)fclose(f);
    buf[nread] = '\0';
    *out_len = (int)nread;
    return buf;
}

/* ── Constants ─────────────────────────────────────────────────── */

enum {
    PKGMAP_INIT_CAP = 16,
    PKGMAP_PATH_BUF = 1024,
    PKGMAP_LINE_BUF = 512,
    PKGMAP_HT_INIT = 64,
    PKGMAP_ITOA_BUF = 16,
    /* Hard ceiling on recursive directory descent. This is the
     * non-negotiable termination guarantee for the manifest walk: even
     * if the filesystem contains directory junctions / symlink cycles
     * (the documented reason the walk was once disabled on Windows),
     * descent stops at this depth so the walk can never hang. 64 is far
     * deeper than any real source tree. */
    PKGMAP_WALK_MAX_DEPTH = 64,
    /* String lengths for manifest parsing (avoid magic numbers in memcmp) */
    TOML_NAME_LEN = 4,      /* strlen("name") */
    TOML_NAME_SP = 5,       /* strlen("name ") */
    TOML_NAME_EQ = 5,       /* strlen("name=") */
    XML_PARENT_OPEN = 8,    /* strlen("<parent>") */
    XML_PARENT_CLOSE = 9,   /* strlen("</parent>") */
    XML_GROUP_OPEN = 9,     /* strlen("<groupId>") */
    XML_ARTIFACT_OPEN = 12, /* strlen("<artifactId>") */
};

/* Thread-local int→string for log key-value pairs */
static const char *pkgmap_itoa(int val) {
    static _Thread_local char buf[PKGMAP_ITOA_BUF];
    snprintf(buf, sizeof(buf), "%d", val);
    return buf;
}

/* Check if src at position p starts with literal str of known length. */
static bool at_prefix(const char *p, const char *end, const char *prefix, int prefix_len) {
    return p + prefix_len <= end && memcmp(p, prefix, (size_t)prefix_len) == 0;
}

/* ── Per-worker collection ─────────────────────────────────────── */

void cbm_pkg_entries_init(cbm_pkg_entries_t *e) {
    e->items = NULL;
    e->count = 0;
    e->cap = 0;
}

static void pkg_entries_push(cbm_pkg_entries_t *e, char *pkg_name, char *entry_rel) {
    if (e->count >= e->cap) {
        int new_cap = e->cap == 0 ? PKGMAP_INIT_CAP : e->cap * SKIP_ONE * PAIR_LEN;
        cbm_pkg_entry_t *tmp = realloc(e->items, new_cap * sizeof(cbm_pkg_entry_t));
        if (!tmp) {
            free(pkg_name);
            free(entry_rel);
            return;
        }
        e->items = tmp;
        e->cap = new_cap;
    }
    e->items[e->count].pkg_name = pkg_name;
    e->items[e->count].entry_rel = entry_rel;
    e->items[e->count].manifest_rel = NULL;
    e->items[e->count].source_rel = NULL;
    e->items[e->count].source_seq = 0;
    e->items[e->count].npm_dependency = false;
    e->count++;
}

/* A registry dependency a package.json declares, recorded by name only:
 * entry_rel stays NULL, so it never becomes an import target. Its name is
 * owned by the memory core (cbm_pkg_entries_free knows by npm_dependency). */
static void pkg_entries_push_npm_dependency(cbm_pkg_entries_t *e, const char *name) {
    int before = e->count;
    pkg_entries_push(e, NULL, NULL);
    if (e->count > before) {
        e->items[before].pkg_name = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, name);
        e->items[before].npm_dependency = true;
    }
}

void cbm_pkg_entries_free(cbm_pkg_entries_t *e) {
    for (int i = 0; i < e->count; i++) {
        if (e->items[i].npm_dependency) {
            cbm_free(CBM_MEM_CLASS_OTHER, e->items[i].pkg_name);
        } else {
            free(e->items[i].pkg_name);
        }
        free(e->items[i].entry_rel);
        cbm_free(CBM_MEM_CLASS_OTHER, e->items[i].manifest_rel);
        cbm_free(CBM_MEM_CLASS_OTHER, e->items[i].source_rel);
    }
    free(e->items);
    e->items = NULL;
    e->count = 0;
    e->cap = 0;
}

/* ── Helpers ───────────────────────────────────────────────────── */

/* Get the basename from a relative path. Returns pointer into rel_path. */
static const char *path_basename(const char *rel_path) {
    const char *last = strrchr(rel_path, '/');
    return last ? last + SKIP_ONE : rel_path;
}

/* Get the directory part of a relative path (without trailing slash).
 * Returns heap-allocated string. For "foo.json" returns "". */
static char *path_dirname(const char *rel_path) {
    const char *last = strrchr(rel_path, '/');
    if (!last) {
        return strdup("");
    }
    return cbm_strndup(rel_path, (size_t)(last - rel_path));
}

/* Strip file extension from a path. Returns heap-allocated string.
 * "src/index.ts" → "src/index", "lib/main" → "lib/main" */
static char *strip_extension(const char *path) {
    size_t len = strlen(path);
    for (size_t i = len; i > 0; i--) {
        if (path[i - SKIP_ONE] == '.') {
            return cbm_strndup(path, i - SKIP_ONE);
        }
        if (path[i - SKIP_ONE] == '/') {
            break;
        }
    }
    return strdup(path);
}

/* Join directory + relative entry path, normalize.
 * "packages/foo" + "src/index.ts" → "packages/foo/src/index" (stripped ext) */
static char *join_and_strip(const char *dir, const char *entry) {
    if (!entry || entry[0] == '\0') {
        return NULL;
    }
    /* Skip leading ./ from entry */
    if (entry[0] == '.' && entry[SKIP_ONE] == '/') {
        entry += PAIR_LEN;
    }
    char buf[PKGMAP_PATH_BUF];
    if (dir[0] == '\0') {
        snprintf(buf, sizeof(buf), "%s", entry);
    } else {
        snprintf(buf, sizeof(buf), "%s/%s", dir, entry);
    }
    return strip_extension(buf);
}

/* Check if a string ends with a suffix. */
static bool ends_with(const char *s, const char *suffix) {
    size_t slen = strlen(s);
    size_t suflen = strlen(suffix);
    if (suflen > slen) {
        return false;
    }
    return strcmp(s + slen - suflen, suffix) == 0;
}

/* Find a line starting with a prefix in source. Returns pointer to first char
 * after prefix, or NULL. Handles leading whitespace. */
static const char *find_line_value(const char *src, int src_len, const char *prefix) {
    size_t plen = strlen(prefix);
    const char *p = src;
    const char *end = src + src_len;
    while (p < end) {
        /* Skip leading whitespace */
        while (p < end && (*p == ' ' || *p == '\t')) {
            p++;
        }
        if (p + plen <= end && memcmp(p, prefix, plen) == 0) {
            return p + plen;
        }
        /* Skip to next line */
        while (p < end && *p != '\n') {
            p++;
        }
        if (p < end) {
            p++; /* skip \n */
        }
    }
    return NULL;
}

/* Extract a quoted string value from position. Handles both "..." and '...'
 * Returns heap-allocated string, or NULL. */
static char *extract_quoted(const char *p, const char *end) {
    /* Skip whitespace and = sign */
    while (p < end && (*p == ' ' || *p == '\t' || *p == '=')) {
        p++;
    }
    if (p >= end) {
        return NULL;
    }
    char quote = *p;
    if (quote != '"' && quote != '\'') {
        return NULL;
    }
    p++;
    const char *start = p;
    while (p < end && *p != quote && *p != '\n') {
        p++;
    }
    if (p >= end || *p != quote) {
        return NULL;
    }
    return cbm_strndup(start, (size_t)(p - start));
}

/* ── Language-specific manifest parsers ────────────────────────── */

/* Resolve JS/TS entry point from exports["."] object. */
static const char *resolve_exports_dot(yyjson_val *dot) {
    if (yyjson_is_str(dot)) {
        return yyjson_get_str(dot);
    }
    if (!yyjson_is_obj(dot)) {
        return NULL;
    }
    static const char *keys[] = {"import", "default", "require"};
    for (int i = 0; i < (int)(sizeof(keys) / sizeof(keys[0])); i++) {
        yyjson_val *v = yyjson_obj_get(dot, keys[i]);
        if (yyjson_is_str(v)) {
            return yyjson_get_str(v);
        }
    }
    return NULL;
}

/* Resolve JS/TS entry point from package.json root. */
static const char *resolve_pkg_entry(yyjson_val *root) {
    yyjson_val *exports = yyjson_obj_get(root, "exports");
    if (yyjson_is_obj(exports)) {
        const char *e = resolve_exports_dot(yyjson_obj_get(exports, "."));
        if (e) {
            return e;
        }
    }
    static const char *fallback_keys[] = {"main", "module"};
    for (int i = 0; i < (int)(sizeof(fallback_keys) / sizeof(fallback_keys[0])); i++) {
        yyjson_val *v = yyjson_obj_get(root, fallback_keys[i]);
        if (yyjson_is_str(v)) {
            return yyjson_get_str(v);
        }
    }
    return "src/index.ts"; /* last resort default */
}

/* A dependency version that points into the tree (`workspace:*`,
 * `file:../x`, `link:`, `portal:`) names a local package, not a registry one. */
static bool npm_version_is_local(const char *version) {
    static const char *const local[] = {"workspace:", "file:", "link:", "portal:"};
    for (size_t i = 0; i < sizeof(local) / sizeof(local[0]); i++) {
        if (strncmp(version, local[i], strlen(local[i])) == 0) {
            return true;
        }
    }
    return false;
}

/* The registry dependencies of one package.json: every section a module
 * import can resolve from. */
static void push_npm_dependencies(yyjson_val *root, cbm_pkg_entries_t *entries) {
    static const char *const sections[] = {"dependencies", "devDependencies", "peerDependencies",
                                           "optionalDependencies"};
    for (size_t s = 0; s < sizeof(sections) / sizeof(sections[0]); s++) {
        yyjson_val *deps = yyjson_obj_get(root, sections[s]);
        if (!yyjson_is_obj(deps)) {
            continue;
        }
        size_t idx;
        size_t max;
        yyjson_val *key;
        yyjson_val *val;
        yyjson_obj_foreach(deps, idx, max, key, val) {
            const char *name = yyjson_get_str(key);
            const char *version = yyjson_get_str(val);
            if (name && name[0] && version && !npm_version_is_local(version)) {
                pkg_entries_push_npm_dependency(entries, name);
            }
        }
    }
}

/* JS/TS: package.json — name + entry point resolution, and the names of its
 * registry dependencies (a manifest without a name still declares those). */
static void parse_package_json(const char *source, int source_len, const char *rel_path,
                               cbm_pkg_entries_t *entries) {
    yyjson_doc *doc = yyjson_read(source, (size_t)source_len, 0);
    if (!doc) {
        return;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    if (!yyjson_is_obj(root)) {
        yyjson_doc_free(doc);
        return;
    }

    yyjson_val *name_val = yyjson_obj_get(root, "name");
    const char *name = yyjson_is_str(name_val) ? yyjson_get_str(name_val) : NULL;
    const char *entry = name && name[0] ? resolve_pkg_entry(root) : NULL;
    if (entry) {
        char *dir = path_dirname(rel_path);
        char *resolved = join_and_strip(dir, entry);
        if (resolved) {
            pkg_entries_push(entries, strdup(name), resolved);
        }
        free(dir);
    }
    push_npm_dependencies(root, entries);

    yyjson_doc_free(doc);
}

/* Go: go.mod — module directive */
static void parse_go_mod(const char *source, int source_len, const char *rel_path,
                         cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    const char *val = find_line_value(source, source_len, "module ");
    if (!val) {
        return;
    }
    /* Extract module path (rest of line, trimmed) */
    while (val < end && (*val == ' ' || *val == '\t')) {
        val++;
    }
    const char *start = val;
    while (val < end && *val != '\n' && *val != '\r' && *val != ' ') {
        val++;
    }
    if (val <= start) {
        return;
    }
    char *module_path = cbm_strndup(start, (size_t)(val - start));
    char *dir = path_dirname(rel_path);

    /* The module path maps to the directory containing go.mod.
     * For "." dir, use empty string. */
    pkg_entries_push(entries, module_path, strdup(dir));
    free(dir);
}

/* Extract "name" value from a TOML section. Scans from section_start until
 * the next [...] header or EOF. Returns heap string or NULL. */
static char *toml_extract_name(const char *section_start, const char *end) {
    const char *p = section_start;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t')) {
            p++;
        }
        if (p < end && *p == '[') {
            break;
        }
        if (at_prefix(p, end, "name ", TOML_NAME_SP)) {
            return extract_quoted(p + TOML_NAME_SP, end);
        }
        if (at_prefix(p, end, "name=", TOML_NAME_EQ)) {
            return extract_quoted(p + TOML_NAME_EQ, end);
        }
        while (p < end && *p != '\n') {
            p++;
        }
        if (p < end) {
            p++;
        }
    }
    return NULL;
}

/* Build entry path: dir/suffix or just suffix if dir is empty. */
static char *build_entry_path(const char *rel_path, const char *suffix) {
    char *dir = path_dirname(rel_path);
    char buf[PKGMAP_PATH_BUF];
    snprintf(buf, sizeof(buf), "%s%s%s", dir[0] ? dir : "", dir[0] ? "/" : "", suffix);
    free(dir);
    return strdup(buf);
}

/* Rust: Cargo.toml — [package] name */
static void parse_cargo_toml(const char *source, int source_len, const char *rel_path,
                             cbm_pkg_entries_t *entries) {
    const char *section = find_line_value(source, source_len, "[package]");
    if (!section) {
        return;
    }
    char *name = toml_extract_name(section, source + source_len);
    if (!name) {
        return;
    }
    char *entry = build_entry_path(rel_path, "src/lib");
    pkg_entries_push(entries, name, entry);
}

/* Python: pyproject.toml — [project] name */
/* Normalize Python package name: hyphens → underscores (PEP 503). */
static void py_normalize_name(char *name) {
    for (char *c = name; *c; c++) {
        if (*c == '-') {
            *c = '_';
        }
    }
}

static void parse_pyproject_toml(const char *source, int source_len, const char *rel_path,
                                 cbm_pkg_entries_t *entries) {
    const char *section = find_line_value(source, source_len, "[project]");
    if (!section) {
        return;
    }
    char *name = toml_extract_name(section, source + source_len);
    if (!name) {
        return;
    }
    py_normalize_name(name);

    /* Register src/<name>/__init__ as primary entry */
    char suffix[PKGMAP_PATH_BUF];
    snprintf(suffix, sizeof(suffix), "src/%s/__init__", name);
    char *entry = build_entry_path(rel_path, suffix);
    char *name_copy = strdup(name);
    pkg_entries_push(entries, name, entry);

    /* Also register <name>/__init__ as alternative (no src/ prefix) */
    char *alt_entry = NULL;
    if (name_copy) {
        snprintf(suffix, sizeof(suffix), "%s/__init__", name_copy);
        alt_entry = build_entry_path(rel_path, suffix);
    }

    if (name_copy && alt_entry) {
        pkg_entries_push(entries, name_copy, alt_entry);
    } else {
        free(name_copy);
        free(alt_entry);
    }
}

/* Extract PSR-4 entries from one composer.json autoload section ("autoload"
 * or "autoload-dev": composer registers both, so test namespaces such as
 * Tests\ map to their directory as well). */
static void extract_psr4(yyjson_val *root, const char *section, const char *dir,
                         cbm_pkg_entries_t *entries) {
    yyjson_val *autoload = yyjson_obj_get(root, section);
    if (!yyjson_is_obj(autoload)) {
        return;
    }
    yyjson_val *psr4 = yyjson_obj_get(autoload, "psr-4");
    if (!yyjson_is_obj(psr4)) {
        return;
    }
    yyjson_val *key = NULL;
    yyjson_obj_iter iter = yyjson_obj_iter_with(psr4);
    while ((key = yyjson_obj_iter_next(&iter)) != NULL) {
        yyjson_val *val = yyjson_obj_iter_get_val(key);
        if (!yyjson_is_str(key) || !yyjson_is_str(val)) {
            continue;
        }
        const char *ns_prefix = yyjson_get_str(key);
        const char *ns_dir = yyjson_get_str(val);
        while (ns_dir[0] == '.' && ns_dir[SKIP_ONE] == '/') {
            ns_dir += PAIR_LEN; /* "./src/" names src/ */
        }
        if (strcmp(ns_dir, ".") == 0) {
            ns_dir = ""; /* "." names the manifest's own directory */
        }
        char ns_entry[PKGMAP_PATH_BUF];
        if (dir[0]) {
            snprintf(ns_entry, sizeof(ns_entry), "%s/%s", dir, ns_dir);
        } else {
            snprintf(ns_entry, sizeof(ns_entry), "%s", ns_dir);
        }
        size_t nelen = strlen(ns_entry);
        if (nelen > 0 && ns_entry[nelen - SKIP_ONE] == '/') {
            ns_entry[nelen - SKIP_ONE] = '\0';
        }
        pkg_entries_push(entries, strdup(ns_prefix), strdup(ns_entry));
    }
}

/* PHP: composer.json — name + PSR-4 autoload */
static void parse_composer_json(const char *source, int source_len, const char *rel_path,
                                cbm_pkg_entries_t *entries) {
    yyjson_doc *doc = yyjson_read(source, (size_t)source_len, 0);
    if (!doc) {
        return;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    if (!yyjson_is_obj(root)) {
        yyjson_doc_free(doc);
        return;
    }

    char *dir = path_dirname(rel_path);

    /* Register package name → directory */
    yyjson_val *name_val = yyjson_obj_get(root, "name");
    if (yyjson_is_str(name_val)) {
        const char *name = yyjson_get_str(name_val);
        if (name && name[0] != '\0') {
            pkg_entries_push(entries, strdup(name), strdup(dir));
        }
    }

    extract_psr4(root, "autoload", dir, entries);
    extract_psr4(root, "autoload-dev", dir, entries);

    free(dir);
    yyjson_doc_free(doc);
}

/* Dart: pubspec.yaml — name */
static void parse_pubspec_yaml(const char *source, int source_len, const char *rel_path,
                               cbm_pkg_entries_t *entries) {
    cbm_yaml_node_t *root = cbm_yaml_parse(source, source_len);
    if (!root) {
        return;
    }
    const char *name = cbm_yaml_get_str(root, "name");
    if (name && name[0] != '\0') {
        char *dir = path_dirname(rel_path);
        char entry[PKGMAP_PATH_BUF];
        snprintf(entry, sizeof(entry), "%s%slib", dir[0] ? dir : "", dir[0] ? "/" : "");
        pkg_entries_push(entries, strdup(name), strdup(entry));
        free(dir);
    }
    cbm_yaml_free(root);
}

/* Extract text content of an XML tag at position p. Returns heap string or NULL.
 * p must point to the char after the opening tag's '>'. */
static char *xml_tag_content(const char *p, const char *end) {
    const char *s = p;
    while (p < end && *p != '<') {
        p++;
    }
    if (p <= s) {
        return NULL;
    }
    return cbm_strndup(s, (size_t)(p - s));
}

/* Java: pom.xml — <groupId> + <artifactId> */
/* Scan pom.xml for a top-level XML tag (outside <parent>). Returns heap string or NULL. */
static char *pom_find_tag(const char *source, const char *end, const char *tag, int tag_len) {
    const char *p = source;
    bool in_parent = false;
    while (p < end) {
        if (at_prefix(p, end, "<parent>", XML_PARENT_OPEN)) {
            in_parent = true;
        }
        if (at_prefix(p, end, "</parent>", XML_PARENT_CLOSE)) {
            in_parent = false;
        }
        if (!in_parent && at_prefix(p, end, tag, tag_len)) {
            return xml_tag_content(p + tag_len, end);
        }
        p++;
    }
    return NULL;
}

static void parse_pom_xml(const char *source, int source_len, const char *rel_path,
                          cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    char *group_id = pom_find_tag(source, end, "<groupId>", XML_GROUP_OPEN);
    char *artifact_id = pom_find_tag(source, end, "<artifactId>", XML_ARTIFACT_OPEN);

    if (group_id && artifact_id) {
        /* Map: "com.myorg.myapp" → src/main/java directory */
        char pkg_name[PKGMAP_PATH_BUF];
        snprintf(pkg_name, sizeof(pkg_name), "%s.%s", group_id, artifact_id);
        char *dir = path_dirname(rel_path);
        char entry[PKGMAP_PATH_BUF];
        snprintf(entry, sizeof(entry), "%s%ssrc/main/java", dir[0] ? dir : "", dir[0] ? "/" : "");
        pkg_entries_push(entries, strdup(pkg_name), strdup(entry));

        /* Also register just the groupId for package-level imports */
        char grp_entry[PKGMAP_PATH_BUF];
        snprintf(grp_entry, sizeof(grp_entry), "%s%ssrc/main/java", dir[0] ? dir : "",
                 dir[0] ? "/" : "");
        pkg_entries_push(entries, strdup(group_id), strdup(grp_entry));
        free(dir);
    }

    free(group_id);
    free(artifact_id);
}

/* Gradle: build.gradle / build.gradle.kts — group = '...' */
static void parse_build_gradle(const char *source, int source_len, const char *rel_path,
                               cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    /* Look for group = '...' or group '...' or group = "..." */
    const char *val = find_line_value(source, source_len, "group");
    if (!val) {
        return;
    }
    char *group = extract_quoted(val, end);
    if (!group) {
        return;
    }
    char *dir = path_dirname(rel_path);
    /* Check for src/main/java or src/main/kotlin */
    char entry[PKGMAP_PATH_BUF];
    snprintf(entry, sizeof(entry), "%s%ssrc/main/java", dir[0] ? dir : "", dir[0] ? "/" : "");
    pkg_entries_push(entries, group, strdup(entry));
    free(dir);
}

/* Elixir: mix.exs — app: :name */
static void parse_mix_exs(const char *source, int source_len, const char *rel_path,
                          cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    /* Look for app: :app_name */
    const char *val = find_line_value(source, source_len, "app:");
    if (!val) {
        return;
    }
    while (val < end && (*val == ' ' || *val == '\t')) {
        val++;
    }
    if (val >= end || *val != ':') {
        return;
    }
    val++; /* skip : */
    const char *start = val;
    while (val < end && *val != ',' && *val != '\n' && *val != ' ' && *val != ')') {
        val++;
    }
    if (val <= start) {
        return;
    }
    char *app_name = cbm_strndup(start, (size_t)(val - start));
    char *dir = path_dirname(rel_path);
    char entry[PKGMAP_PATH_BUF];
    snprintf(entry, sizeof(entry), "%s%slib/%s", dir[0] ? dir : "", dir[0] ? "/" : "", app_name);
    /* Register with colon prefix as Elixir uses :atom syntax */
    char atom_name[PKGMAP_PATH_BUF];
    snprintf(atom_name, sizeof(atom_name), "%s", app_name);
    pkg_entries_push(entries, strdup(atom_name), strdup(entry));
    free(app_name);
    free(dir);
}

/* Ruby: *.gemspec — spec.name = '...' */
static void parse_gemspec(const char *source, int source_len, const char *rel_path,
                          cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    /* Try spec.name, s.name, gem.name patterns */
    static const char *patterns[] = {".name", NULL};
    for (int i = 0; patterns[i]; i++) {
        const char *p = source;
        while (p < end) {
            const char *found = strstr(p, patterns[i]);
            if (!found || found >= end) {
                break;
            }
            char *name = extract_quoted(found + strlen(patterns[i]), end);
            if (name) {
                char *dir = path_dirname(rel_path);
                char entry[PKGMAP_PATH_BUF];
                snprintf(entry, sizeof(entry), "%s%slib/%s", dir[0] ? dir : "", dir[0] ? "/" : "",
                         name);
                pkg_entries_push(entries, name, strdup(entry));
                free(dir);
                return;
            }
            p = found + SKIP_ONE;
        }
    }
}

/* Swift: Package.swift — SwiftPM manifest.
 *
 * Package.swift is executable Swift, not declarative, so this is a
 * hand-rolled literal pattern-extractor (same spirit as parse_cargo_toml),
 * not a Swift evaluator: it locates `.target(...)` call expressions via a
 * comment/string-aware token scan and pulls only their quoted-string-literal
 * `name:` / `path:` arguments. Anything computed or concatenated is
 * skipped, not guessed — fail-closed, like every other parser here.
 *
 * Only a manifest's OWN `.target(...)` declarations self-register — never
 * `.library(...)` products (a product name is not generally an importable
 * module: SwiftPM lets it alias multiple targets, or none sharing its
 * name), and never `.package(url:)` / `.package(path:)` dependencies or
 * target-to-target dependency references. A dependency resolves because
 * the DEPENDENCY's own Package.swift registers itself when the repo-wide
 * manifest walk (cbm_pkgmap_scan_repo) reaches it, exactly like a JS
 * workspace sibling's package.json (see repro_issue408.c).
 *
 * Deliberately out of scope (matches the item-1 authorization): evaluating
 * `#if`/`#endif` conditional-compilation blocks. A `.target(...)` inside
 * one is scanned like any other — teaching the extractor which platform
 * conditions are "active" would need a Swift semantic tier, which this PR
 * was explicitly asked not to add. */

/* One step of comment/string-aware scanning, shared by swift_find_code_token
 * and swift_match_paren below. If `*pp` sits inside, or is entering, a `//`
 * line comment, a nesting-aware slash-star block comment (continued across
 * calls via `*block_depth`), or a "..." string literal (escape aware,
 * tracked via `*in_str`), advances `*pp` past that one step and returns
 * true. Otherwise leaves `*pp` untouched and returns false, so the caller
 * handles the "real code" character itself (paren tracking, needle
 * matching, ...). */
static bool swift_skip_comment_or_string(const char **pp, const char *end, int *block_depth,
                                         bool *in_str) {
    const char *p = *pp;
    if (*block_depth > 0) {
        if (p + SKIP_ONE < end && p[0] == '/' && p[SKIP_ONE] == '*') {
            (*block_depth)++;
            *pp = p + PAIR_LEN;
        } else if (p + SKIP_ONE < end && p[0] == '*' && p[SKIP_ONE] == '/') {
            (*block_depth)--;
            *pp = p + PAIR_LEN;
        } else {
            *pp = p + SKIP_ONE;
        }
        return true;
    }
    if (*in_str) {
        if (*p == '\\' && p + SKIP_ONE < end) {
            *pp = p + PAIR_LEN;
        } else {
            if (*p == '"') {
                *in_str = false;
            }
            *pp = p + SKIP_ONE;
        }
        return true;
    }
    if (p + SKIP_ONE < end && p[0] == '/' && p[SKIP_ONE] == '/') {
        while (p < end && *p != '\n') {
            p++;
        }
        *pp = p;
        return true;
    }
    if (p + SKIP_ONE < end && p[0] == '/' && p[SKIP_ONE] == '*') {
        *block_depth = SKIP_ONE;
        *pp = p + PAIR_LEN;
        return true;
    }
    if (*p == '"') {
        *in_str = true;
        *pp = p + SKIP_ONE;
        return true;
    }
    return false;
}

/* Scans [start, end) for the next occurrence of `needle` that is not inside
 * a `//` line comment, a nesting-aware slash-star block comment, or a "..."
 * string literal (backslash-escapes honored). This is the single source of
 * truth for "real code" scanning below — a `.target(`, `name:`, or `path:`
 * spelled inside a comment or a string constant must never be mistaken for
 * a live declaration. Returns a pointer to the match, or NULL. */
static const char *swift_find_code_token(const char *start, const char *end, const char *needle) {
    size_t nlen = strlen(needle);
    int block_depth = 0;
    bool in_str = false;
    const char *p = start;
    while (p < end) {
        if (swift_skip_comment_or_string(&p, end, &block_depth, &in_str)) {
            continue;
        }
        if ((size_t)(end - p) >= nlen && memcmp(p, needle, nlen) == 0) {
            return p;
        }
        p++;
    }
    return NULL;
}

/* Find the matching ')' for the '(' at `open`, scanning forward to `end`.
 * Delegates comment/string spans to swift_skip_comment_or_string — matching
 * swift_find_code_token — so a ')', '(', or comment delimiter inside a
 * quoted argument value or a comment never perturbs the depth count.
 * Returns NULL for an unbalanced/unterminated call — the caller treats
 * that span as unparseable and skips it (fail-closed). */
static const char *swift_match_paren(const char *open, const char *end) {
    int depth = 0;
    int block_depth = 0;
    bool in_str = false;
    const char *p = open;
    while (p < end) {
        if (swift_skip_comment_or_string(&p, end, &block_depth, &in_str)) {
            continue;
        }
        if (*p == '(') {
            depth++;
        } else if (*p == ')') {
            depth--;
            if (depth == 0) {
                return p;
            }
        }
        p++;
    }
    return NULL;
}

/* Extract a bare double-quoted string-literal value at `p` (after skipping
 * leading whitespace and honoring backslash-escapes inside the literal),
 * requiring the closing quote be immediately followed by a comma, or by
 * `end` — rejects `name: "Foo" + suffix`-style concatenation, which a plain
 * quote-scan alone cannot tell apart from a true literal. Every caller here
 * passes the enclosing call's own closing ')' position as `end`, so landing
 * exactly on it after the closing quote correctly means "immediately
 * followed by the close-paren", not just "ran off the end of the buffer".
 * Returns heap string, or NULL (fail-closed). */
static char *swift_quoted_literal(const char *p, const char *end) {
    while (p < end && (*p == ' ' || *p == '\t')) {
        p++;
    }
    if (p >= end || *p != '"') {
        return NULL;
    }
    p++;
    const char *start = p;
    while (p < end && *p != '"' && *p != '\n') {
        if (*p == '\\' && p + SKIP_ONE < end) {
            p += PAIR_LEN;
            continue;
        }
        p++;
    }
    if (p >= end || *p != '"') {
        return NULL;
    }
    char *value = cbm_strndup(start, (size_t)(p - start));
    p++; /* past closing quote */
    while (p < end && (*p == ' ' || *p == '\t')) {
        p++;
    }
    if (p >= end || *p == ',') {
        return value;
    }
    free(value);
    return NULL;
}

/* Search [start, end) for `needle` via swift_find_code_token (skipping
 * comments/strings), then extract the bare quoted-literal argument
 * immediately following it via swift_quoted_literal. Bounded to `end` so a
 * match can never leak past the enclosing call's own argument list into a
 * later, unrelated declaration. When `out_found` is non-NULL, it is set to
 * whether `needle` was located at all — independent of whether its value
 * parsed as a bare literal — so callers can tell "argument absent" (fine,
 * apply a default) apart from "argument present but not a literal"
 * (unknowable, fail closed). Returns heap string or NULL. */
static char *swift_extract_after(const char *start, const char *end, const char *needle,
                                 bool *out_found) {
    if (out_found) {
        *out_found = false;
    }
    const char *hit = swift_find_code_token(start, end, needle);
    if (!hit) {
        return NULL;
    }
    if (out_found) {
        *out_found = true;
    }
    return swift_quoted_literal(hit + strlen(needle), end);
}

static bool swift_normalize_target_path(const char *suffix, char normalized[PKGMAP_PATH_BUF]) {
    /* Target paths are directories; normalize dot segments without allowing
     * a target to escape the package that declares it. */
    size_t used = 0;
    size_t parents[PKGMAP_PATH_BUF / PAIR_LEN];
    size_t depth = 0;
    if (suffix[0] == '/' || strpbrk(suffix, "\\:")) {
        return false;
    }
    for (const char *part = suffix; *part;) {
        const char *slash = strchr(part, '/');
        size_t len = slash ? (size_t)(slash - part) : strlen(part);
        const char *component = part;
        part = slash ? slash + SKIP_ONE : part + len;
        if (!len || (len == SKIP_ONE && component[0] == '.')) {
            continue;
        }
        if (len == PAIR_LEN && memcmp(component, "..", PAIR_LEN) == 0) {
            if (!depth) {
                return false;
            }
            used = parents[--depth];
            continue;
        }
        if (used + len + PAIR_LEN > PKGMAP_PATH_BUF ||
            depth == sizeof(parents) / sizeof(parents[0])) {
            return false;
        }
        parents[depth++] = used;
        if (used) {
            normalized[used++] = '/';
        }
        memcpy(normalized + used, component, len);
        used += len;
    }
    normalized[used] = '\0';
    return true;
}

/* Register `target_name` → its resolved source directory: the literal
 * `path:` argument the target declared, if any, else the conventional
 * `Sources/<target_name>` (fixed-convention, same approach parse_cargo_toml
 * takes for `src/lib`). `literal_path` is borrowed; caller retains
 * ownership. */
static void swift_register_target(const char *rel_path, const char *target_name,
                                  const char *literal_path, const char *source_root,
                                  cbm_pkg_entries_t *entries) {
    if (!target_name || !target_name[0]) {
        return;
    }
    char suffix_buf[PKGMAP_PATH_BUF];
    const char *suffix;
    if (literal_path) {
        suffix = literal_path;
    } else {
        int len = snprintf(suffix_buf, sizeof(suffix_buf), "%s/%s", source_root, target_name);
        if (len < 0 || (size_t)len >= sizeof(suffix_buf)) {
            return;
        }
        suffix = suffix_buf;
    }
    char normalized[PKGMAP_PATH_BUF];
    if (!swift_normalize_target_path(suffix, normalized)) {
        return;
    }
    char *entry = normalized[0] ? build_entry_path(rel_path, normalized) : path_dirname(rel_path);
    if (entry) {
        int before = entries->count;
        pkg_entries_push(entries, strdup(target_name), entry);
        if (entries->count > before) {
            entries->items[before].manifest_rel = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rel_path);
        }
    }
}

/* Scan for `.target(name: "Foo", ...)` declarations, skipping any
 * `.target(` spelling that falls inside a comment or string literal.
 * Non-overlapping: the scan resumes AFTER each matched close paren, so a
 * `dependencies: [.target(name: "Bar")]` reference nested inside Foo's own
 * argument list is never re-visited as a second top-level target.
 *
 * A target with a `path:` argument that isn't a bare literal (computed,
 * concatenated, ...) is skipped entirely, even though its `name:` may be a
 * valid literal: SwiftPM would use the computed path, not the
 * `Sources/<name>` convention, and guessing that convention anyway would
 * mint a location that is not just unconfirmed but actively likely wrong. */
static void swift_scan_targets(const char *source, const char *end, const char *rel_path,
                               cbm_pkg_entries_t *entries) {
    static const struct {
        const char *prefix;
        const char *root;
    } targets[] = {
        {".target(", "Sources"}, {".executableTarget(", "Sources"}, {".testTarget(", "Tests"},
        {".macro(", "Sources"},  {".plugin(", "Plugins"},
    };
    const char *cursor = source;
    while (cursor < end) {
        const char *hit = NULL;
        size_t selected = 0;
        for (size_t i = 0; i < sizeof(targets) / sizeof(targets[0]); i++) {
            const char *candidate = swift_find_code_token(cursor, end, targets[i].prefix);
            if (candidate && (!hit || candidate < hit)) {
                hit = candidate;
                selected = i;
            }
        }
        if (!hit) {
            return;
        }
        const char *open = hit + strlen(targets[selected].prefix) - SKIP_ONE;
        const char *close = swift_match_paren(open, end);
        if (!close) {
            return; /* unbalanced — nothing further here is trustworthy */
        }
        char *name = swift_extract_after(open, close, "name:", NULL);
        if (name) {
            bool path_present = false;
            char *literal_path = swift_extract_after(open, close, "path:", &path_present);
            if (literal_path || !path_present) {
                swift_register_target(rel_path, name, literal_path, targets[selected].root,
                                      entries);
            }
            free(literal_path);
            free(name);
        }
        cursor = close + SKIP_ONE;
    }
}

/* SwiftPM: Package.swift — targets → Sources/<name> (or their literal
 * `path:`). Products deliberately do not self-register: see the file
 * comment above swift_find_code_token. */
static void parse_package_swift(const char *source, int source_len, const char *rel_path,
                                cbm_pkg_entries_t *entries) {
    const char *end = source + source_len;
    swift_scan_targets(source, end, rel_path, entries);
}

/* ── Public: manifest detection + parsing ──────────────────────── */

static bool pkgmap_parse_by_basename(const char *basename, const char *rel_path, const char *source,
                                     int source_len, cbm_pkg_entries_t *entries) {
    if (!basename || !source || source_len <= 0) {
        return false;
    }

    if (strcmp(basename, "package.json") == 0) {
        parse_package_json(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "go.mod") == 0) {
        parse_go_mod(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "Cargo.toml") == 0) {
        parse_cargo_toml(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "pyproject.toml") == 0) {
        parse_pyproject_toml(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "composer.json") == 0) {
        parse_composer_json(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "pubspec.yaml") == 0) {
        parse_pubspec_yaml(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "pom.xml") == 0) {
        parse_pom_xml(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "build.gradle") == 0 || strcmp(basename, "build.gradle.kts") == 0) {
        parse_build_gradle(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "mix.exs") == 0) {
        parse_mix_exs(source, source_len, rel_path, entries);
        return true;
    }
    if (ends_with(basename, ".gemspec")) {
        parse_gemspec(source, source_len, rel_path, entries);
        return true;
    }
    if (strcmp(basename, "Package.swift") == 0) {
        parse_package_swift(source, source_len, rel_path, entries);
        return true;
    }
    return false;
}

/* Parse one manifest and stamp what it yielded with where it came from. The
 * merge orders manifests by that, and keeps one manifest's entries in the order
 * its parser pushed them (a pyproject.toml pushes src/<name> before <name>). */
bool cbm_pkgmap_try_parse(const char *basename, const char *rel_path, const char *source,
                          int source_len, cbm_pkg_entries_t *entries) {
    int before = entries ? entries->count : 0;
    if (!pkgmap_parse_by_basename(basename, rel_path, source, source_len, entries)) {
        return false;
    }
    for (int i = before; rel_path && i < entries->count; i++) {
        entries->items[i].source_rel = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rel_path);
        entries->items[i].source_seq = i - before;
    }
    return true;
}

/* ── Merge: per-worker entries → hash table ────────────────────── */

/* A composer.json `autoload.psr-4` key: a namespace prefix ending in '\\'. */
static bool pkgmap_is_psr4_prefix(const char *pkg_name) {
    size_t n = pkg_name ? strlen(pkg_name) : 0;
    return n > 0 && pkg_name[n - SKIP_ONE] == '\\';
}

/* How far below the repository root an entry sits: 0 for the root itself. */
static int pkgmap_entry_depth(const char *entry_rel) {
    if (!entry_rel[0] || strcmp(entry_rel, ".") == 0) {
        return 0;
    }
    int depth = SKIP_ONE;
    for (const char *p = entry_rel; *p; p++) {
        if (*p == '/') {
            depth++;
        }
    }
    return depth;
}

/* Merge order: by package name, then the manifest nearest the repository root,
 * then by manifest path, then the order in which that manifest's parser pushed
 * its entries. Two manifests can declare one package name (a repository's
 * go.mod and a test fixture's copy of it), and which worker parsed which is
 * thread scheduling. Ordering the manifests here makes the winner a property of
 * the repository, not of the run. One manifest's own entries keep their order:
 * its parser puts the preferred candidate first. An entry no manifest stamped
 * is ordered by its own path. */
static int pkgmap_candidate_cmp(const void *lhs, const void *rhs) {
    const cbm_pkg_entry_t *a = *(const cbm_pkg_entry_t *const *)lhs;
    const cbm_pkg_entry_t *b = *(const cbm_pkg_entry_t *const *)rhs;
    int by_name = strcmp(a->pkg_name, b->pkg_name);
    if (by_name != 0) {
        return by_name;
    }
    const char *from_a = a->source_rel ? a->source_rel : a->entry_rel;
    const char *from_b = b->source_rel ? b->source_rel : b->entry_rel;
    int depth_a = pkgmap_entry_depth(from_a);
    int depth_b = pkgmap_entry_depth(from_b);
    if (depth_a != depth_b) {
        return depth_a < depth_b ? -SKIP_ONE : SKIP_ONE;
    }
    int by_source = strcmp(from_a, from_b);
    if (by_source != 0) {
        return by_source;
    }
    if (a->source_seq != b->source_seq) {
        return a->source_seq < b->source_seq ? -SKIP_ONE : SKIP_ONE;
    }
    return strcmp(a->entry_rel, b->entry_rel);
}

/* The package map also records the names of the registry dependencies that
 * package.json files declare, each under this prefix. No module specifier or
 * package name starts with a control byte, so such a key never answers a
 * module lookup; only pkgmap_declares_npm_dependency reads them. The key is
 * owned by the memory core and every such entry shares one static value
 * (pkgmap_free_entry tells them apart by the prefix). */
static const char PKGMAP_NPM_DEPENDENCY_KEY[] = "\x01npm-dependency:";
static char pkgmap_npm_dependency_value[] = "";

static bool pkgmap_is_npm_dependency_key(const char *key) {
    return strncmp(key, PKGMAP_NPM_DEPENDENCY_KEY, sizeof(PKGMAP_NPM_DEPENDENCY_KEY) - SKIP_ONE) ==
           0;
}

/* Record every declared registry dependency once. Returns how many. */
static int pkgmap_add_npm_dependencies(CBMHashTable *map, const cbm_pkg_entries_t *worker_entries,
                                       int worker_count) {
    int added = 0;
    for (int w = 0; w < worker_count; w++) {
        const cbm_pkg_entries_t *we = &worker_entries[w];
        for (int i = 0; i < we->count; i++) {
            const cbm_pkg_entry_t *entry = &we->items[i];
            if (!entry->npm_dependency || !entry->pkg_name) {
                continue;
            }
            size_t len = sizeof(PKGMAP_NPM_DEPENDENCY_KEY) + strlen(entry->pkg_name);
            char *key = cbm_alloc(CBM_MEM_CLASS_OTHER, len);
            if (!key) {
                continue;
            }
            snprintf(key, len, "%s%s", PKGMAP_NPM_DEPENDENCY_KEY, entry->pkg_name);
            if (cbm_ht_has(map, key)) {
                cbm_free(CBM_MEM_CLASS_OTHER, key);
                continue;
            }
            cbm_ht_set(map, key, pkgmap_npm_dependency_value);
            added++;
        }
    }
    return added;
}

/* True when some package.json of the tree declares `package` as a registry
 * dependency. */
static bool pkgmap_declares_npm_dependency(const CBMHashTable *pkgmap, const char *package) {
    char key[PKGMAP_PATH_BUF];
    int n = snprintf(key, sizeof(key), "%s%s", PKGMAP_NPM_DEPENDENCY_KEY, package);
    return pkgmap && n > 0 && (size_t)n < sizeof(key) && cbm_ht_has(pkgmap, key);
}

CBMHashTable *cbm_pkgmap_build(cbm_pkg_entries_t *worker_entries, int worker_count,
                               const char *project_name) {
    /* Count total entries */
    int total = 0;
    for (int w = 0; w < worker_count; w++) {
        total += worker_entries[w].count;
    }
    if (total == 0) {
        return NULL;
    }

    const cbm_pkg_entry_t **candidates =
        cbm_calloc(CBM_MEM_CLASS_OTHER, (size_t)total * sizeof(*candidates));
    if (!candidates) {
        return NULL;
    }
    int candidate_count = 0;
    for (int w = 0; w < worker_count; w++) {
        const cbm_pkg_entries_t *we = &worker_entries[w];
        for (int i = 0; i < we->count; i++) {
            if (!we->items[i].pkg_name || !we->items[i].entry_rel) {
                continue; /* package-boundary metadata has no import specifier */
            }
            candidates[candidate_count++] = &we->items[i];
        }
    }
    qsort(candidates, (size_t)candidate_count, sizeof(*candidates), pkgmap_candidate_cmp);

    CBMHashTable *map = cbm_ht_create(PKGMAP_HT_INIT);
    int merged = 0;

    for (int i = 0; i < candidate_count; i++) {
        const cbm_pkg_entry_t *entry = candidates[i];
        /* Duplicate name: the first in merge order wins. */
        if (cbm_ht_has(map, entry->pkg_name)) {
            continue;
        }
        /* Convert entry_rel to QN: project.dir.parts. A PSR-4 namespace
         * prefix (key ends in '\\') keeps its repo-relative DIRECTORY
         * instead: its readers map `Prefix\Sub\Class` onto a file path
         * (<dir>/Sub/Class.php), which a dotted QN cannot express (#1186). */
        const char *entry_rel = entry->entry_rel;
        char *qn = pkgmap_is_psr4_prefix(entry->pkg_name)
                       ? cbm_strndup(entry_rel, strlen(entry_rel))
                       : cbm_pipeline_fqn_module(project_name, entry_rel);
        if (!qn) {
            continue;
        }

        /* Transfer ownership: key = strdup'd pkg_name, value = qn */
        char *key = strdup(entry->pkg_name);
        cbm_ht_set(map, key, qn);
        merged++;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, candidates);
    int declared = pkgmap_add_npm_dependencies(map, worker_entries, worker_count);

    if (merged == 0 && declared == 0) {
        cbm_ht_free(map);
        return NULL;
    }
    cbm_log_info("pkgmap.build", "entries", pkgmap_itoa(merged));
    if (declared > 0) {
        cbm_log_info("pkgmap.build", "npm_dependencies", pkgmap_itoa(declared));
    }
    return map;
}

/* Returns true if basename is a package manifest we know how to parse.
 * Used by the filesystem walker; cbm_pkgmap_try_parse is the source of
 * truth for which basenames produce entries. */
static bool is_pkgmap_manifest_basename(const char *basename) {
    return cbm_discover_is_package_manifest(basename); /* one list, shared with discovery */
}

/* Stat a path, skipping symlinks. Returns 0 on success, -1 to skip.
 * On POSIX, lstat + S_ISLNK avoids following symlink cycles. On Windows
 * we use the UTF-8-safe wide stat (mirroring discover.c's wide_stat);
 * reparse points (junctions/symlinks) are detected separately by
 * pkgmap_is_reparse_point below before we descend. Mirrors discover.c's
 * safe_stat. */
static int pkgmap_safe_stat(const char *abs_path, struct stat *st) {
#ifdef _WIN32
    wchar_t *wpath = cbm_path_to_wide(abs_path);
    if (!wpath) {
        return CBM_NOT_FOUND;
    }
    struct _stat64 wst;
    int ret = _wstat64(wpath, &wst);
    free(wpath);
    if (ret != 0) {
        return CBM_NOT_FOUND;
    }
    st->st_mode = wst.st_mode;
    st->st_size = wst.st_size;
    st->st_mtime = wst.st_mtime;
    return 0;
#else
    if (lstat(abs_path, st) != 0) {
        return CBM_NOT_FOUND;
    }
    if (S_ISLNK(st->st_mode)) {
        return CBM_NOT_FOUND;
    }
    return 0;
#endif
}

/* True if abs_path is a Windows reparse point (directory junction or
 * symlink). Following these is the documented cause of the historic CI
 * hang, so we skip them before recursing. On POSIX this is a no-op
 * (symlinks are already filtered by pkgmap_safe_stat's S_ISLNK check).
 * Note: the PKGMAP_WALK_MAX_DEPTH bound below is the hard termination
 * guarantee; this check is a best-effort early skip on top of it. */
#ifdef _WIN32
static bool pkgmap_is_reparse_point(const char *abs_path) {
    wchar_t *wpath = cbm_path_to_wide(abs_path);
    if (!wpath) {
        return false;
    }
    DWORD attrs = GetFileAttributesW(wpath);
    free(wpath);
    if (attrs == INVALID_FILE_ATTRIBUTES) {
        return false;
    }
    return (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
}
#endif

static bool pkgmap_wants_manifest(const char *name, bool swift_only) {
    return swift_only ? strcmp(name, "Package.swift") == 0 : is_pkgmap_manifest_basename(name);
}

static bool pkgmap_parse_walk_manifest(const char *name, const char *rel_path, const char *source,
                                       int source_len, cbm_pkg_entries_t *entries,
                                       bool swift_only) {
    if (!cbm_pkgmap_try_parse(name, rel_path, source, source_len, entries)) {
        return false;
    }
    if (swift_only) {
        int before = entries->count;
        pkg_entries_push(entries, NULL, path_dirname(rel_path));
        if (entries->count > before) {
            entries->items[before].manifest_rel = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rel_path);
        }
    }
    return true;
}

typedef struct {
    char *const *excluded_dirs; /* discovery's exclusions; NULL: no discovery ran */
    int excluded_count;
    const cbm_gitignore_t *cbmignore; /* NULL: the repository has none */
    bool swift_only;
} pkgmap_walk_opts_t;

/* Recursive filesystem walker that finds and parses package manifest
 * files independently of the main discovery filter. The main discovery
 * filter intentionally hides package.json / composer.json etc. from
 * code indexing (they're config, not source), but pass_pkgmap still
 * needs to read them to resolve workspace imports. Skips the
 * directories discovery left out (cbm_pipeline_walk_skips_dir), so we
 * don't walk node_modules, .git, dist, etc. Returns the number of
 * manifests parsed, accumulated across the whole walk.
 *
 * Cross-platform: uses the portable cbm_opendir/cbm_readdir/cbm_closedir
 * API (same as src/discover/discover.c) and the symlink-skipping
 * pkgmap_safe_stat. Termination is guaranteed by the PKGMAP_WALK_MAX_DEPTH
 * recursion bound — even directory junctions / symlink cycles cannot make
 * it hang. On Windows we additionally skip reparse points before
 * descending as a best-effort early-out. */
static bool pkgmap_dot_entry(const char *name) {
    return strcmp(name, ".") == 0 || strcmp(name, "..") == 0;
}

static bool pkgmap_walk_paths(const char *abs_dir, const char *rel_dir, const char *name,
                              char abs_path[PKGMAP_PATH_BUF], char rel_path[PKGMAP_PATH_BUF]) {
    int abs_len = snprintf(abs_path, PKGMAP_PATH_BUF, "%s/%s", abs_dir, name);
    int rel_len = rel_dir && rel_dir[0]
                      ? snprintf(rel_path, PKGMAP_PATH_BUF, "%s/%s", rel_dir, name)
                      : snprintf(rel_path, PKGMAP_PATH_BUF, "%s", name);
    return abs_len >= 0 && abs_len < PKGMAP_PATH_BUF && rel_len >= 0 && rel_len < PKGMAP_PATH_BUF;
}

static int pkgmap_walk_dir(const char *abs_dir, const char *rel_dir, cbm_pkg_entries_t *entries,
                           int depth, const pkgmap_walk_opts_t *opts) {
    if (depth >= PKGMAP_WALK_MAX_DEPTH) {
        cbm_log_info("pkgmap.walk", "depth_cap", rel_dir[0] ? rel_dir : ".");
        return 0;
    }
    cbm_dir_t *dir = cbm_opendir(abs_dir);
    if (!dir) {
        return 0;
    }
    int parsed = 0;
    cbm_dirent_t *entry;
    while ((entry = cbm_readdir(dir)) != NULL) {
        const char *name = entry->name;
        if (pkgmap_dot_entry(name)) {
            continue;
        }
        char abs_path[PKGMAP_PATH_BUF];
        char rel_path[PKGMAP_PATH_BUF];
        if (!pkgmap_walk_paths(abs_dir, rel_dir, name, abs_path, rel_path)) {
            continue;
        }
        struct stat st;
        if (pkgmap_safe_stat(abs_path, &st) != 0) {
            continue;
        }
        if (S_ISDIR(st.st_mode)) {
            /* deploy/ and deployed/ hold no indexed program source (their
             * configuration files only), so a package manifest there names
             * no package of the graph: skipped, as discovery skips it. */
            if (cbm_discover_config_only_path(rel_path, opts->cbmignore) ||
                cbm_pipeline_walk_skips_dir(name, rel_path, opts->excluded_dirs,
                                            opts->excluded_count)) {
                continue;
            }
#ifdef _WIN32
            /* Don't follow Windows directory junctions — they can form
             * cycles. The depth bound is the hard guarantee; this just
             * avoids wasted descent. (POSIX symlinks are already skipped by
             * pkgmap_safe_stat's S_ISLNK check.) */
            if (pkgmap_is_reparse_point(abs_path)) {
                continue;
            }
#endif
            parsed += pkgmap_walk_dir(abs_path, rel_path, entries, depth + 1, opts);
            continue;
        }
        if (!S_ISREG(st.st_mode)) {
            continue;
        }
        if (!pkgmap_wants_manifest(name, opts->swift_only)) {
            continue;
        }
        int source_len = 0;
        char *source = pkgmap_read_file(abs_path, &source_len);
        if (!source) {
            continue;
        }
        if (pkgmap_parse_walk_manifest(name, rel_path, source, source_len, entries,
                                       opts->swift_only)) {
            parsed++;
        }
        cbm_free(CBM_MEM_CLASS_EXTRACT, source);
    }
    cbm_closedir(dir);
    return parsed;
}

static int pkgmap_walk_repo(const char *repo_path, cbm_pkg_entries_t *entries, char **excluded_dirs,
                            int excluded_count, bool swift_only) {
    char ignore_path[PKGMAP_PATH_BUF];
    int n = snprintf(ignore_path, sizeof(ignore_path), "%s/.cbmignore", repo_path);
    cbm_gitignore_t *cbmignore =
        n > 0 && (size_t)n < sizeof(ignore_path) ? cbm_gitignore_load(ignore_path) : NULL;
    const pkgmap_walk_opts_t opts = {.excluded_dirs = excluded_dirs,
                                     .excluded_count = excluded_count,
                                     .cbmignore = cbmignore,
                                     .swift_only = swift_only};
    int parsed = pkgmap_walk_dir(repo_path, "", entries, 0, &opts);
    cbm_gitignore_free(cbmignore);
    return parsed;
}

/* Scan a repository for package manifest files via the filesystem
 * walker above. Always-available companion to the parallel path's
 * per-worker manifest parsing, which is bound to whatever `files[]`
 * the discoverer produces and therefore misses ignored manifests like
 * package.json. NULL-safe; returns 0 entries when repo_path is unset.
 *
 * Cross-platform: the walk runs on every platform via pkgmap_walk_dir,
 * which is depth-bounded (PKGMAP_WALK_MAX_DEPTH) and skips symlinks /
 * Windows reparse points, so it cannot hang on directory junctions.
 * This is what lets bare workspace imports (e.g. "@org/pkg" declared in
 * an ignored package.json) resolve on Windows as well as POSIX. */
int cbm_pkgmap_scan_repo(const char *repo_path, cbm_pkg_entries_t *entries, char **excluded_dirs,
                         int excluded_count) {
    if (!repo_path || !entries) {
        return 0;
    }
    int parsed = pkgmap_walk_repo(repo_path, entries, excluded_dirs, excluded_count, false);
    cbm_log_info("pkgmap.scan_repo", "manifests", pkgmap_itoa(parsed));
    return parsed;
}

int cbm_pkgmap_scan_swift_targets(const char *repo_path, cbm_pkg_entries_t *entries,
                                  char **excluded_dirs, int excluded_count) {
    return repo_path && entries
               ? pkgmap_walk_repo(repo_path, entries, excluded_dirs, excluded_count, true)
               : 0;
}

/* Build pkgmap for sequential path (reads manifest files directly) */
CBMHashTable *cbm_pkgmap_build_from_files(const cbm_file_info_t *files, int file_count,
                                          const char *project_name) {
    cbm_pkg_entries_t entries;
    cbm_pkg_entries_init(&entries);

    for (int i = 0; i < file_count; i++) {
        const char *basename = path_basename(files[i].rel_path);
        if (!is_pkgmap_manifest_basename(basename)) {
            continue;
        }

        /* Read file */
        int source_len = 0;
        char *source = pkgmap_read_file(files[i].path, &source_len);
        if (!source) {
            continue;
        }
        cbm_pkgmap_try_parse(basename, files[i].rel_path, source, source_len, &entries);
        cbm_free(CBM_MEM_CLASS_EXTRACT, source);
    }

    CBMHashTable *map = cbm_pkgmap_build(&entries, SKIP_ONE, project_name);
    cbm_pkg_entries_free(&entries);
    return map;
}

/* Variant of cbm_pkgmap_build_from_files that ALSO walks the repo
 * filesystem to pick up manifests filtered out by the main discoverer
 * (the canonical case: package.json, which is in IGNORED_JSON_FILES).
 * Falls back to the files[]-only behaviour if repo_path is NULL. */
CBMHashTable *cbm_pkgmap_build_from_repo(const char *repo_path, const cbm_file_info_t *files,
                                         int file_count, const char *project_name,
                                         char **excluded_dirs, int excluded_count) {
    cbm_pkg_entries_t entries;
    cbm_pkg_entries_init(&entries);

    /* Manifests already visible through discovery (Cargo.toml, go.mod,
     * pyproject.toml, ...). package.json typically isn't, but we still
     * harvest whatever the discovery filter exposed in case downstream
     * filters change. */
    int from_files = 0;
    for (int i = 0; i < file_count; i++) {
        const char *basename = path_basename(files[i].rel_path);
        if (!is_pkgmap_manifest_basename(basename)) {
            continue;
        }
        from_files++;
        int source_len = 0;
        char *source = pkgmap_read_file(files[i].path, &source_len);
        if (!source) {
            continue;
        }
        cbm_pkgmap_try_parse(basename, files[i].rel_path, source, source_len, &entries);
        cbm_free(CBM_MEM_CLASS_EXTRACT, source);
    }

    int from_walk = cbm_pkgmap_scan_repo(repo_path, &entries, excluded_dirs, excluded_count);
    cbm_log_info("pkgmap.scan", "manifests_from_files", pkgmap_itoa(from_files),
                 "manifests_from_walk", pkgmap_itoa(from_walk), "entries",
                 pkgmap_itoa(entries.count));
    CBMHashTable *map = cbm_pkgmap_build(&entries, SKIP_ONE, project_name);
    cbm_pkg_entries_free(&entries);
    return map;
}

static void pkgmap_free_entry(const char *key, void *value, void *userdata) {
    (void)userdata;
    if (pkgmap_is_npm_dependency_key(key)) {
        cbm_free(CBM_MEM_CLASS_OTHER, (void *)key); /* the value is the shared static one */
        return;
    }
    free((void *)key);
    free(value);
}

void cbm_pkgmap_free(CBMHashTable *pkgmap) {
    if (!pkgmap) {
        return;
    }
    cbm_ht_foreach(pkgmap, pkgmap_free_entry, NULL);
    cbm_ht_free(pkgmap);
}

/* ── Resolver ──────────────────────────────────────────────────── */

/* Try slash-based prefix matching (Go: github.com/foo/bar/pkg/utils).
 * Returns heap QN or NULL. */
static char *resolve_slash_prefix(CBMHashTable *map, const char *module_path) {
    char *buf = strdup(module_path);
    if (!buf) {
        return NULL;
    }
    for (char *slash = buf + strlen(buf) - SKIP_ONE; slash > buf; slash--) {
        if (*slash != '/') {
            continue;
        }
        *slash = '\0';
        const char *base_qn = (const char *)cbm_ht_get(map, buf);
        if (!base_qn) {
            continue;
        }
        const char *subpath = module_path + (size_t)(slash - buf) + SKIP_ONE;
        char result[PKGMAP_PATH_BUF];
        snprintf(result, sizeof(result), "%s.%s", base_qn, subpath);
        /* Replace / with . in the appended part */
        for (char *c = result + strlen(base_qn) + SKIP_ONE; *c; c++) {
            if (*c == '/') {
                *c = '.';
            }
        }
        free(buf);
        return strdup(result);
    }
    free(buf);
    return NULL;
}

/* Try dot-based prefix matching (Java: com.myorg.pkg.Foo).
 * Returns heap QN or NULL. */
static char *resolve_dot_prefix(CBMHashTable *map, const char *module_path,
                                const char *project_name) {
    char *buf = strdup(module_path);
    if (!buf) {
        return NULL;
    }
    for (char *dot = buf + strlen(buf) - SKIP_ONE; dot > buf; dot--) {
        if (*dot != '.') {
            continue;
        }
        *dot = '\0';
        const char *base_qn = (const char *)cbm_ht_get(map, buf);
        if (!base_qn) {
            continue;
        }
        const char *subpath = module_path + (size_t)(dot - buf) + SKIP_ONE;
        char subpath_slashed[PKGMAP_PATH_BUF];
        snprintf(subpath_slashed, sizeof(subpath_slashed), "%s", subpath);
        for (char *c = subpath_slashed; *c; c++) {
            if (*c == '.') {
                *c = '/';
            }
        }
        char result[PKGMAP_PATH_BUF];
        snprintf(result, sizeof(result), "%s/%s", base_qn, subpath_slashed);
        free(buf);
        return cbm_pipeline_fqn_module(project_name, result);
    }
    free(buf);
    return NULL;
}

/* Try backslash-based prefix matching (PHP PSR-4: App\\Controllers\\Foo).
 * The map value of a PSR-4 prefix is its repo-relative directory (see
 * cbm_pkgmap_build). Returns heap QN or NULL. */
static char *resolve_backslash_prefix(CBMHashTable *map, const char *module_path,
                                      const char *project_name) {
    char *buf = strdup(module_path);
    if (!buf) {
        return NULL;
    }
    for (char *bs = buf + strlen(buf) - SKIP_ONE; bs > buf; bs--) {
        if (*bs != '\\') {
            continue;
        }
        *bs = '\0';
        char prefix[PKGMAP_PATH_BUF];
        snprintf(prefix, sizeof(prefix), "%s\\", buf);
        const char *base_dir = (const char *)cbm_ht_get(map, prefix);
        if (!base_dir) {
            continue;
        }
        const char *subpath = module_path + (size_t)(bs - buf) + SKIP_ONE;
        char path_result[PKGMAP_PATH_BUF];
        snprintf(path_result, sizeof(path_result), "%s%s%s", base_dir, base_dir[0] ? "/" : "",
                 subpath);
        for (char *c = path_result; *c; c++) {
            if (*c == '\\') {
                *c = '/';
            }
        }
        free(buf);
        return cbm_pipeline_fqn_module(project_name, path_result);
    }
    free(buf);
    return NULL;
}

/* End of the file path, before any basename query or fragment. A leading '#'
 * is part of the name; only look for a fragment after the first dot. */
static char *undecorated_path_end(char *path) {
    const char *base = path_basename(path);
    const char *dot = strchr(base, '.');
    const char *query = strchr(base, '?');
    const char *fragment = dot ? strchr(dot, '#') : NULL;
    if (fragment && (!query || fragment < query)) {
        return path + (fragment - path);
    }
    return query ? path + (query - path) : path + strlen(path);
}

static const char *file_module_path(const cbm_gbuf_node_t *node) {
    return node && node->label && strcmp(node->label, "Module") == 0 ? node->file_path : NULL;
}

/* An explicit stylesheet names its file Module, which can carry #ext.
 * The name index is keyed by the file path and excludes typed-only nodes. */
static const cbm_gbuf_node_t *style_module_at(const cbm_pipeline_ctx_t *ctx, const char *path) {
    const cbm_gbuf_node_t **hits = NULL;
    int count = 0;
    cbm_gbuf_find_by_name(ctx->gbuf, path, &hits, &count);
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *n = hits[i];
        if (strcmp(n->label, "Module") == 0 && n->file_path && strcmp(n->file_path, path) == 0) {
            return n;
        }
    }
    return NULL;
}

static bool alias_module_extension(const char *ext) {
    static const char *const module_exts[] = {".ts",  ".tsx", ".js",  ".jsx", ".mjs",
                                              ".cjs", ".mts", ".cts", ".json"};
    if (!ext) {
        return false;
    }
    for (size_t i = 0; i < sizeof(module_exts) / sizeof(module_exts[0]); i++) {
        if (strcmp(ext, module_exts[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* Map an alias-resolved path to a Module QN. For an indexed non-script
 * extension, prefer the exact file, then a dotted script at path + extension.
 * Unknown suffixes such as cat.service stay intact. */
static char *alias_module_qn(const cbm_pipeline_ctx_t *ctx, const char *module_path,
                             char *aliased) {
    const char *base = path_basename(aliased);
    char *end = undecorated_path_end(aliased);
    bool decorated = *end != '\0';
    *end = '\0';
    const char *ext = strrchr(base, '.');
    /* Keep the whole stem if the alias resolver removed the spelled script
     * extension: ~/tokens.css.ts names tokens.css.ts, never tokens.css. */
    if (!decorated) {
        const char *spelled = strrchr(module_path, '.');
        if (spelled != module_path && alias_module_extension(spelled) &&
            (!ext || ext == aliased || strcmp(ext, spelled) != 0)) {
            return cbm_pipeline_fqn_folder(ctx->project_name, aliased);
        }
    }
    if (alias_module_extension(ext)) {
        return cbm_pipeline_fqn_module(ctx->project_name, aliased);
    }
    bool stylesheet = cbm_stem_is_style(cbm_language_for_filename(base));
    if (stylesheet) {
        const cbm_gbuf_node_t *style = style_module_at(ctx, aliased);
        if (style) {
            return cbm_strdup(style->qualified_name);
        }
    }
    char *kept = cbm_pipeline_fqn_folder(ctx->project_name, aliased);
    if (!kept || (!stylesheet &&
                  (!ext || ext == base || cbm_language_for_extension(ext) == CBM_LANG_COUNT))) {
        return kept;
    }
    /* A missing stylesheet may have a dotted script beside it (theme.css.ts),
     * but stripping .css would let the other script (theme.ts) steal it. */
    char *stripped = stylesheet ? NULL : cbm_pipeline_fqn_module(ctx->project_name, aliased);
    const char *exact_path = file_module_path(cbm_gbuf_find_by_qn(ctx->gbuf, stripped));
    if (exact_path && strcmp(exact_path, aliased) == 0) {
        safe_free(kept);
        return stripped;
    }
    const char *dotted_path = file_module_path(cbm_gbuf_find_by_qn(ctx->gbuf, kept));
    size_t len = (size_t)(end - aliased);
    if (dotted_path && strncmp(dotted_path, aliased, len) == 0 &&
        alias_module_extension(dotted_path + len)) {
        safe_free(stripped);
        return kept;
    }
    safe_free(kept);
    return stripped;
}

/* The relative resolver removes explicit JS/TS extensions. Only an unchanged
 * basename can name a style: tokens.css from tokens.css.ts is a script stem. */
static char *relative_module_qn(const cbm_pipeline_ctx_t *ctx, const char *module_path,
                                char *resolved) {
    const char *base = path_basename(resolved);
    const char *original = path_basename(module_path);
    char *end = undecorated_path_end(resolved);
    char saved = *end;
    *end = '\0';
    size_t len = (size_t)(end - base);
    const cbm_gbuf_node_t *style = NULL;
    if (strncmp(base, original, len) == 0 && original[len] == saved &&
        cbm_stem_is_style(cbm_language_for_filename(base))) {
        style = style_module_at(ctx, resolved);
    }
    *end = saved;
    /* Keep dots in the resolved stem, and leave non-style decorations as-is. */
    return style ? cbm_strdup(style->qualified_name)
                 : cbm_pipeline_fqn_folder(ctx->project_name, resolved);
}

static size_t python_package_path(const cbm_python_packages_t *packages, const char *source_rel,
                                  const char *module_path, char *path, size_t cap);

/* An absolute Python import of a package of the run: the package's directory
 * takes the place of its name, so `app.db` is read below src/ or a service's
 * directory as it is at the repository root. The name a pyproject.toml gives
 * the project says nothing about it. NULL when no package has the name, and
 * for a module at the root (utils.py before tests/utils/). */
static char *python_package_module_qn(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                      const char *module_path) {
    const char *slash = source_rel ? strrchr(source_rel, '/') : NULL;
    const char *base = slash ? slash + SKIP_ONE : source_rel;
    char path[PKGMAP_PATH_BUF];
    if (!base || cbm_language_for_filename(base) != CBM_LANG_PYTHON ||
        python_package_path(ctx->python_packages, source_rel, module_path, path, sizeof(path)) ==
            0) {
        return NULL;
    }
    char root[PKGMAP_PATH_BUF];
    snprintf(root, sizeof(root), "%.*s", (int)strcspn(module_path, "./ "), module_path);
    char *root_qn = cbm_pipeline_fqn_folder(ctx->project_name, root);
    const cbm_gbuf_node_t *at_root =
        ctx->gbuf && root_qn ? cbm_gbuf_find_named_by_qn(ctx->gbuf, root_qn) : NULL;
    safe_free(root_qn);
    if (at_root && at_root->label && strcmp(at_root->label, "Module") == 0) {
        return NULL;
    }
    return cbm_pipeline_fqn_module(ctx->project_name, path);
}

char *cbm_pipeline_resolve_module(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                  const char *module_path) {
    if (!ctx || !module_path) {
        return cbm_pipeline_fqn_module(ctx ? ctx->project_name : NULL, module_path);
    }

    /* 1. Try relative import resolution (existing logic) */
    char *resolved = cbm_pipeline_resolve_relative_import(source_rel, module_path);
    if (resolved) {
        char *qn = relative_module_qn(ctx, module_path, resolved);
        free(resolved);
        return qn;
    }

    /* 1b. Try build-tool path aliases (tsconfig/jsconfig paths today;
     *     other loaders can register here later). Independent of pkgmap. */
    if (ctx->path_aliases && source_rel) {
        const cbm_path_alias_map_t *amap =
            cbm_path_alias_find_for_file(ctx->path_aliases, source_rel);
        if (amap) {
            char *aliased = cbm_path_alias_resolve(amap, module_path);
            if (aliased) {
                char *qn = alias_module_qn(ctx, module_path, aliased);
                free(aliased);
                return qn;
            }
        }
    }

    char *python_qn = python_package_module_qn(ctx, source_rel, module_path);
    if (python_qn) {
        return python_qn;
    }

    /* 2. No pkgmap → fall through immediately */
    CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (!pkgmap) {
        return cbm_pipeline_fqn_module(ctx->project_name, module_path);
    }

    /* 3. Exact lookup */
    const char *mapped_qn = (const char *)cbm_ht_get(pkgmap, module_path);
    if (mapped_qn) {
        return strdup(mapped_qn);
    }

    /* 4. Prefix matching by separator type */
    char *result = resolve_slash_prefix(pkgmap, module_path);
    if (!result) {
        result = resolve_dot_prefix(pkgmap, module_path, ctx->project_name);
    }
    if (!result) {
        result = resolve_backslash_prefix(pkgmap, module_path, ctx->project_name);
    }
    if (result) {
        return result;
    }

    /* 5. Fallthrough to default resolution */
    return cbm_pipeline_fqn_module(ctx->project_name, module_path);
}

/* ── Import-target node resolver ─────────────────────────────────── */

/* Return the last path segment of an import string, recognizing the separators
 * used across languages: '.', '/', '\\', and "::".  Returns a pointer into
 * `path` (no allocation). */
static const char *import_last_segment(const char *path) {
    const char *seg = path;
    for (const char *p = path; *p; p++) {
        if (*p == '.' || *p == '/' || *p == '\\' || *p == ':') {
            seg = p + 1;
        }
    }
    return seg;
}

/* Derive a representative imported symbol name from a raw module/use path,
 * stripping language decorations so it can be matched against an in-graph node:
 *   - trailing alias " as X"      (Rust/Kotlin)
 *   - trailing glob "::*" / ".*"  (Rust/Kotlin/Java wildcard)
 *   - brace groups "{a, b, ...}"  (Rust grouped use) → first member
 * Writes the result into `out` (size `outsz`) and returns it, or NULL if none.
 * For grouped/braced forms the first listed symbol is used as the representative
 * (the tests only require at least one resolved IMPORTS edge per statement). */
static const char *import_candidate_symbol(const char *module_path, char *out, size_t outsz) {
    if (!module_path || !module_path[0]) {
        return NULL;
    }
    char buf[1024];
    snprintf(buf, sizeof(buf), "%s", module_path);

    /* Brace group: `prefix::{a, b}` → take first member `a`. */
    char *brace = strchr(buf, '{');
    if (brace) {
        char *first = brace + 1;
        char *end = first;
        while (*end && *end != ',' && *end != '}') {
            end++;
        }
        *end = '\0';
        /* Trim whitespace. */
        while (*first == ' ' || *first == '\t') {
            first++;
        }
        char *t = first + strlen(first);
        while (t > first && (t[-1] == ' ' || t[-1] == '\t')) {
            *--t = '\0';
        }
        if (first[0] && strcmp(first, "self") != 0) {
            snprintf(out, outsz, "%s", first);
            return out;
        }
        /* `{self, ...}` → fall back to the path before the brace group. */
        *brace = '\0';
    }

    /* Strip trailing " as <alias>". */
    char *as = strstr(buf, " as ");
    if (as) {
        *as = '\0';
    }

    /* Strip trailing glob and separator noise. */
    size_t len = strlen(buf);
    while (len > 0 && (buf[len - 1] == '*' || buf[len - 1] == ':' || buf[len - 1] == '.' ||
                       buf[len - 1] == '/' || buf[len - 1] == '\\' || buf[len - 1] == ' ')) {
        buf[--len] = '\0';
    }
    if (!buf[0]) {
        return NULL;
    }
    const char *seg = import_last_segment(buf);
    if (!seg || !seg[0] || strcmp(seg, "*") == 0) {
        return NULL;
    }
    snprintf(out, outsz, "%s", seg);
    return out;
}

/* True for node labels that represent an importable definition (so a symbol-name
 * fallback does not link to, e.g., a Variable or Field). */
static bool import_targetable_label(const char *label) {
    if (!label) {
        return false;
    }
    static const char *ok[] = {"Class", "Interface", "Function", "Method", "Module", "Struct",
                               "Enum",  "Trait",     "Type",     "File",   NULL};
    for (const char **l = ok; *l; l++) {
        if (strcmp(*l, label) == 0) {
            return true;
        }
    }
    return false;
}

/* Leading directories the repository paths `a` and `b` share. */
static int import_shared_dirs(const char *a, const char *b) {
    int dirs = 0;
    for (size_t i = 0; a && b && a[i] && a[i] == b[i]; i++) {
        dirs += a[i] == '/';
    }
    return dirs;
}

/* The symbol-name fallback's order between two same-named hits: the smaller
 * qualified name first (stable and route-independent). A VB6 `Implements
 * IFoo` names a class by its bare name, and a project may hold two copies of
 * it (one per build tree): there the hit nearest the importing file (most
 * leading directories shared) comes first, then the smaller name (#2564). So
 * it is for Python: two services of one repository may hold the same package. */
static bool import_hit_before(CBMLanguage language, const char *source_rel,
                              const cbm_gbuf_node_t *cand, const cbm_gbuf_node_t *best) {
    if (language == CBM_LANG_VB6 || language == CBM_LANG_PYTHON) {
        int near_cand = import_shared_dirs(source_rel, cand->file_path);
        int near_best = import_shared_dirs(source_rel, best->file_path);
        if (near_cand != near_best) {
            return near_cand > near_best;
        }
    }
    return cand->qualified_name && best->qualified_name &&
           strcmp(cand->qualified_name, best->qualified_name) < 0;
}

/* #2127: a Python import path spells the module chain that owns the imported
 * name (`from unittest.mock import patch` -> unittest, mock). Strategy 3 matches
 * the leaf name alone, so an EXTERNAL import (stdlib / third party: no project
 * module, Strategy 1 misses) bound to any same-named project definition -- a
 * REST view's `patch` handler became the target of every mock.patch call at
 * import_map confidence. For such an external import, accept a symbol hit only
 * when the module segments preceding `name` in the import path occur, in
 * order, among the hit's enclosing QN segments -- a src/ layout or sys.path
 * root the module resolver missed (`from template_tests.utils import setup` ->
 * proj.tests.template_tests.utils.setup) still qualifies. Relative prefixes
 * (leading dots) carry no segment and are skipped. Imports of project modules
 * are never judged by it (they may re-export from anywhere). Python only. */
enum { PY_IMPORT_MAX_SEGS = 64 };
bool cbm_python_import_path_matches_qn(const char *module_path, const char *name,
                                       const char *hit_qn) {
    if (!module_path || !name || !hit_qn) {
        return true;
    }
    char path[1024];
    snprintf(path, sizeof(path), "%s", module_path);
    char *as = strstr(path, " as ");
    if (as) {
        *as = '\0';
    }
    const char *p = path;
    while (*p == '.') {
        p++;
    }
    /* Segments of the import path; name_at = index of the LAST `name`. */
    const char *segs[PY_IMPORT_MAX_SEGS];
    size_t lens[PY_IMPORT_MAX_SEGS];
    int nseg = 0;
    int name_at = -1;
    size_t name_len = strlen(name);
    while (*p && nseg < PY_IMPORT_MAX_SEGS) {
        const char *dot = strchr(p, '.');
        size_t len = dot ? (size_t)(dot - p) : strlen(p);
        if (len == name_len && strncmp(p, name, len) == 0) {
            name_at = nseg;
        }
        segs[nseg] = p;
        lens[nseg] = len;
        nseg++;
        if (!dot) {
            break;
        }
        p = dot + SKIP_ONE;
    }
    if (name_at <= 0) {
        return true; /* no module chain before the name: nothing to check */
    }
    /* Ordered-subsequence match against the hit's enclosing segments (every
     * segment before the hit's own leaf). */
    const char *leaf = strrchr(hit_qn, '.');
    const char *q = hit_qn;
    int want = 0;
    while (want < name_at && leaf && q < leaf) {
        const char *dot = strchr(q, '.');
        size_t len = (size_t)(dot - q);
        if (len == lens[want] && strncmp(q, segs[want], len) == 0) {
            want++;
        }
        q = dot + SKIP_ONE;
    }
    return want == name_at;
}

/* #2127, call side: an imported name binds the file's identifier to that
 * import for the whole module, exactly like a parameter binds it for a body.
 * When the import could not be materialized (external module) the resolver
 * falls through to project-wide short-name strategies and binds `patch(...)`
 * (or `mock.patch(...)`) to whatever project definition shares the leaf. True
 * when the callee's root identifier is bound by this file's Python imports and
 * EVERY such binding's module chain (`unittest.mock` for `from unittest.mock
 * import patch`; the callee's own dotted path for a root `import a.b`) is
 * absent from `resolved_qn`'s enclosing segments AND the binding is external
 * (no IMPORTS edge materialized it: the module is not in the project). An
 * internal binding is never judged here -- a project module can re-export a
 * name from anywhere -- and a chain consistent with the target (src/ layout)
 * keeps the edge. `gbuf` NULL means "no IMPORTS edges" (all external). */
static bool python_import_local_materialized(const cbm_gbuf_t *gbuf, const char *project_name,
                                             const char *rel_path, const char *local_name) {
    if (!gbuf || !rel_path) {
        return false;
    }
    char *file_qn = cbm_pipeline_fqn_compute(project_name, rel_path, "__file__");
    const cbm_gbuf_node_t *file_node = file_qn ? cbm_gbuf_find_by_qn(gbuf, file_qn) : NULL;
    safe_free(file_qn);
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    if (!file_node || cbm_gbuf_find_edges_by_source_type(gbuf, file_node->id, "IMPORTS", &edges,
                                                         &edge_count) != 0) {
        return false;
    }
    char needle[CBM_SZ_256];
    snprintf(needle, sizeof(needle), "\"local_name\":\"%s\"", local_name);
    for (int i = 0; i < edge_count; i++) {
        if (edges[i]->properties_json && strstr(edges[i]->properties_json, needle)) {
            return true;
        }
    }
    return false;
}

bool cbm_python_import_binding_contradicts(const CBMImportArray *imports, const char *callee_name,
                                           const char *resolved_qn, const cbm_gbuf_t *gbuf,
                                           const char *project_name, const char *rel_path) {
    if (!imports || imports->count <= 0 || !callee_name || !callee_name[0] || !resolved_qn ||
        !resolved_qn[0]) {
        return false;
    }
    const char *root_end = strchr(callee_name, '.');
    size_t root_len = root_end ? (size_t)(root_end - callee_name) : strlen(callee_name);
    bool bound = false;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (!imp->local_name || !imp->module_path || strlen(imp->local_name) != root_len ||
            strncmp(imp->local_name, callee_name, root_len) != 0) {
            continue;
        }
        char full[1024];
        snprintf(full, sizeof(full), "%s", imp->module_path);
        char *as = strstr(full, " as ");
        if (as) {
            *as = '\0';
        }
        const char *path_leaf_seg = strrchr(full, '.');
        bool from_import = path_leaf_seg && strcmp(path_leaf_seg + SKIP_ONE, imp->local_name) == 0;
        if (!as && !from_import && strncmp(full, callee_name, root_len) == 0 &&
            (full[root_len] == '.' || full[root_len] == '\0')) {
            /* `import a.b` binds the ROOT package `a`: the callee already
             * spells its own full dotted path (`a.b.f()`). */
            snprintf(full, sizeof(full), "%s", callee_name);
        } else if (!as && !path_leaf_seg && full[0] != '.' && strcmp(full, imp->local_name) != 0) {
            /* `import m as y` (the extractor stores module_path `m`, local
             * `y`; a from-import always spells a dotted path): `y` IS module
             * `m`, so `y.T` spells `m.T`. */
            snprintf(full, sizeof(full), "%s%s", imp->module_path, callee_name + root_len);
        }
        /* Otherwise (`from m import x [as y]`) only the import's own module
         * chain is evidence: members reached THROUGH x (`x.objects.create`)
         * may live on any type, so they are not compared. */
        const char *leaf = strrchr(full, '.');
        leaf = leaf ? leaf + SKIP_ONE : full;
        if (cbm_python_import_path_matches_qn(full, leaf, resolved_qn) ||
            python_import_local_materialized(gbuf, project_name, rel_path, imp->local_name)) {
            return false; /* consistent with the target, or a project import */
        }
        bound = true;
    }
    return bound;
}

/* Where a call through an import of the project can lead. The import gives a
 * node; from a module the next name of the call is what the module defines or
 * imports under it. Each step that the graph cannot answer leaves the target
 * possible. */
typedef struct {
    const cbm_gbuf_t *gbuf;
    const char *project;
    const cbm_python_imports_t *answers;
    const cbm_gbuf_node_t *target;
} py_import_walk_t;

enum { PY_IMPORT_WALK_MAX = 8 }; /* modules that hand a name on in a row */

static bool python_node_is_module(const cbm_gbuf_node_t *node) {
    return strcmp(node->label, "Module") == 0 || strcmp(node->label, "Folder") == 0;
}

static int python_file_imports(const py_import_walk_t *w, const char *rel_path,
                               const cbm_gbuf_edge_t ***edges) {
    char *qn = cbm_pipeline_fqn_compute(w->project, rel_path, "__file__");
    const cbm_gbuf_node_t *file = qn ? cbm_gbuf_find_by_qn(w->gbuf, qn) : NULL;
    safe_free(qn);
    int count = 0;
    return file && cbm_gbuf_find_edges_by_source_type(w->gbuf, file->id, "IMPORTS", edges,
                                                      &count) == 0
               ? count
               : 0;
}

static int64_t python_import_answer(const cbm_python_imports_t *t, int64_t edge_id);

/* Where an IMPORTS edge leads once the calls are resolved: an update reads the
 * edges of the unchanged files like that. */
static const cbm_gbuf_node_t *python_import_end(const py_import_walk_t *w,
                                                const cbm_gbuf_edge_t *edge) {
    int64_t def_id = python_import_answer(w->answers, edge->id);
    return cbm_gbuf_find_by_id(w->gbuf, def_id ? def_id : edge->target_id);
}

/* The node under which an import is stored in the file, when it is of `name`. */
static const cbm_gbuf_node_t *python_import_of(const py_import_walk_t *w,
                                               const cbm_gbuf_edge_t *edge, const char *name,
                                               size_t len) {
    static const char key[] = "\"local_name\":\"";
    const char *at = edge->properties_json ? strstr(edge->properties_json, key) : NULL;
    at = at ? at + sizeof(key) - SKIP_ONE : NULL;
    return at && strncmp(at, name, len) == 0 && at[len] == '"' ? python_import_end(w, edge) : NULL;
}

/* The last name of a node's QN is `name` (a package: its directory). */
static bool python_node_named(const cbm_gbuf_node_t *node, const char *name, size_t len) {
    size_t end = cbm_fqn_symbol_scope_len(node->qualified_name);
    return end > len && node->qualified_name[end - len - SKIP_ONE] == '.' &&
           strncmp(node->qualified_name + end - len, name, len) == 0;
}

/* `rest` are the names called on the definition `node`, NULL for none. What a
 * value has is its type's: a method may be anywhere. A function of a module is
 * there only if the value's file put it there. */
static bool python_definition_may_lead(const py_import_walk_t *w, const cbm_gbuf_node_t *node,
                                       const char *rest) {
    size_t len = strlen(node->qualified_name);
    const char *target_qn = w->target->qualified_name;
    if (strcmp(node->file_path, w->target->file_path) == 0 ||
        (strncmp(target_qn, node->qualified_name, len) == 0 && target_qn[len] == '.')) {
        return true;
    }
    if (!rest) {
        return strcmp(node->label, "Function") != 0 && !cbm_label_is_type_like(node->label);
    }
    if (strcmp(w->target->label, "Function") != 0 && !cbm_label_is_type_like(w->target->label)) {
        return true;
    }
    const cbm_gbuf_edge_t **edges = NULL;
    int count = python_file_imports(w, node->file_path, &edges);
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *to = python_import_end(w, edges[i]);
        if (to && to->file_path && strcmp(to->file_path, w->target->file_path) == 0) {
            return true;
        }
    }
    return false;
}

static bool python_import_may_lead(const py_import_walk_t *w, const cbm_gbuf_node_t *node,
                                   const char *rest, int depth);

/* A relative import of `module`, `path` with the names read through it: the same
 * walk from the package that the dots name. `from` is the node whose `names` are
 * looked up: a package asked for its own submodule again answers nothing new. */
static bool python_relative_may_lead(const py_import_walk_t *w, const cbm_gbuf_node_t *module,
                                     const cbm_gbuf_node_t *from, const char *names,
                                     const char *path, int depth) {
    char qn[CBM_SZ_1K];
    snprintf(qn, sizeof(qn), "%s", module->qualified_name);
    for (; *path == '.'; path++) {
        char *cut = strrchr(qn, '.');
        if (!cut) {
            return true;
        }
        *cut = '\0';
    }
    const cbm_gbuf_node_t *package = cbm_gbuf_find_by_qn(w->gbuf, qn);
    if (!package) {
        return true;
    }
    if (package == from && strcmp(path, names) == 0) {
        return false;
    }
    /* no such module, and no __init__.py that could bind the name: not here */
    snprintf(qn, sizeof(qn), "%s.%.*s", package->qualified_name, (int)strcspn(path, "."), path);
    bool held = cbm_gbuf_find_by_qn(w->gbuf, qn) != NULL;
    snprintf(qn, sizeof(qn), "%s.__init__", package->qualified_name);
    return (held || cbm_gbuf_find_by_qn(w->gbuf, qn)) &&
           python_import_may_lead(w, package, path, depth + SKIP_ONE);
}

/* The module's imports that it holds as paths (CBM_PROP_IMPORT_PATHS): true when
 * one binds the first name of `names`, `*may` when the target can be what the
 * names read through it. */
static bool python_path_import(const py_import_walk_t *w, const cbm_gbuf_node_t *module,
                               const cbm_gbuf_node_t *from, const char *names, int depth,
                               bool *may) {
    static const char key[] = "\"" CBM_PROP_IMPORT_PATHS "\":\"";
    const char *at = module->properties_json ? strstr(module->properties_json, key) : NULL;
    at = at ? at + sizeof(key) - SKIP_ONE : "";
    *may = strncmp(at, "*|", 2) == 0;
    size_t len = strcspn(names, ".");
    bool method = strcmp(w->target->label, "Method") == 0;
    bool found = false;
    while (!*may && *at && *at != '"') {
        size_t item = strcspn(at, "|\"");
        if (item > len && strncmp(at, names, len) == 0 && at[len] == '=') {
            const char *source = at + len + SKIP_ONE;
            int source_len = (int)(item - len - SKIP_ONE);
            char path[CBM_SZ_1K];
            snprintf(path, sizeof(path), "%.*s%s", source_len, source, names + len);
            if (path[0] == '.') {
                *may = python_relative_may_lead(w, module, from, names, path, depth);
            } else {
                const char *leaf = strrchr(path, '.');
                /* a value from elsewhere can have any method, a library module none */
                bool value = names[len] && method && memchr(source, '.', (size_t)source_len);
                *may = value || cbm_python_import_path_matches_qn(
                                    path, leaf ? leaf + SKIP_ONE : path, w->target->qualified_name);
            }
            found = true;
        }
        at += item + (at[item] == '|');
    }
    return found;
}

/* An import of `name` can lead to the module that hands it on. One of the same name
 * (`from django.apps import apps`) is a package, or defines the name itself. */
static bool python_may_hand_on(const py_import_walk_t *w, const cbm_gbuf_node_t *module,
                               const char *name, size_t len) {
    if (!python_node_is_module(module) || !python_node_named(module, name, len) ||
        strcmp(module->label, "Folder") == 0) {
        return python_node_is_module(module);
    }
    char qn[CBM_SZ_1K];
    snprintf(qn, sizeof(qn), "%.*s.%.*s", (int)cbm_fqn_symbol_scope_len(module->qualified_name),
             module->qualified_name, (int)len, name);
    return cbm_gbuf_find_by_qn(w->gbuf, qn) != NULL;
}

static bool python_import_may_lead(const py_import_walk_t *w, const cbm_gbuf_node_t *node,
                                   const char *rest, int depth) {
    if (!node->label || !node->qualified_name || !node->file_path || depth > PY_IMPORT_WALK_MAX) {
        return true;
    }
    if (!python_node_is_module(node)) {
        return !ends_with(node->file_path, ".py") || python_definition_may_lead(w, node, rest);
    }
    if (!rest) {
        return true;
    }
    char qn[CBM_SZ_1K];
    int scope = (int)cbm_fqn_symbol_scope_len(node->qualified_name);
    size_t len = strcspn(rest, ".");
    const char *next = rest[len] ? rest + len + SKIP_ONE : NULL;
    snprintf(qn, sizeof(qn), "%.*s.%.*s", scope, node->qualified_name, (int)len, rest);
    const cbm_gbuf_node_t *own = cbm_gbuf_find_by_qn(w->gbuf, qn);
    if (own && python_import_may_lead(w, own, next, depth + SKIP_ONE)) {
        return true;
    }
    const cbm_gbuf_node_t *module = node;
    if (strcmp(node->label, "Folder") == 0) {
        snprintf(qn, sizeof(qn), "%s.__init__", node->qualified_name);
        module = cbm_gbuf_find_by_qn(w->gbuf, qn);
        if (!module) {
            return !own; /* no __init__.py, or an empty one: it has its modules only */
        }
    }
    if (!module->file_path || !ends_with(module->file_path, ".py") ||
        strcmp(module->file_path, w->target->file_path) == 0) {
        return true;
    }
    bool found = own != NULL;
    const cbm_gbuf_edge_t **edges = NULL;
    int count = python_file_imports(w, module->file_path, &edges);
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *to = python_import_of(w, edges[i], rest, len);
        if (!to) {
            continue;
        }
        /* a module is the name itself, or the one that hands it on */
        if (!to->label ||
            (python_may_hand_on(w, to, rest, len) &&
             python_import_may_lead(w, to, rest, depth + SKIP_ONE)) ||
            python_import_may_lead(w, to, next, depth + SKIP_ONE)) {
            return true;
        }
        found = true;
    }
    bool may = false;
    found = python_path_import(w, module, node, rest, depth, &may) || found;
    if (may || found) {
        return may;
    }
    /* The module takes the name from outside the project, or in a way the graph
     * does not know: a module `__getattr__`, a value it has no node for. */
    snprintf(qn, sizeof(qn), "%.*s.__getattr__", scope, node->qualified_name);
    return cbm_gbuf_find_by_qn(w->gbuf, qn) || (next && strcmp(w->target->label, "Method") == 0);
}

bool cbm_python_import_leads_elsewhere(const cbm_pipeline_ctx_t *ctx, const CBMImportArray *imports,
                                       const char *callee_name, const cbm_resolution_t *res,
                                       const char *rel_path) {
    bool guess = cbm_suppress_weak_import_bound_call(true, true, res->strategy) ||
                 (res->strategy && strcmp(res->strategy, "import_map_suffix") == 0);
    if (!guess) {
        return false;
    }
    py_import_walk_t w = {
        .gbuf = ctx->gbuf, .project = ctx->project_name, .answers = ctx->python_imports};
    w.target = res->qualified_name ? cbm_gbuf_find_by_qn(w.gbuf, res->qualified_name) : NULL;
    if (!imports || !callee_name || !rel_path || !w.target || !w.target->label ||
        !w.target->file_path) {
        return false;
    }
    size_t root_len = strcspn(callee_name, ".");
    const char *rest = callee_name[root_len] ? callee_name + root_len + SKIP_ONE : NULL;
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = -1;
    bool judged = false;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (!imp->local_name || !imp->module_path || strlen(imp->local_name) != root_len ||
            strncmp(imp->local_name, callee_name, root_len) != 0) {
            continue;
        }
        if (strncmp(imp->module_path, callee_name, root_len) == 0 &&
            imp->module_path[root_len] == '.') {
            return false; /* `import a.b` binds a, and the edge leads to a.b */
        }
        /* `m.x`: x is the imported name, m the module that hands it on */
        const char *name = strrchr(imp->module_path, '.');
        name = name ? name + SKIP_ONE : imp->module_path;
        const char *from_end = name > imp->module_path ? name - SKIP_ONE : name;
        const char *from = from_end;
        while (from > imp->module_path && from[-1] != '.') {
            from--;
        }
        size_t name_len = strlen(name);
        if (edge_count < 0) {
            edge_count = python_file_imports(&w, rel_path, &edges);
        }
        for (int e = 0; e < edge_count; e++) {
            const cbm_gbuf_node_t *to = python_import_of(&w, edges[e], callee_name, root_len);
            if (!to || !to->label || !to->qualified_name) {
                continue;
            }
            char names[CBM_SZ_1K];
            const char *called = rest;
            /* `from django.apps import apps`: django.apps is m, not x */
            bool twice = (size_t)(from_end - from) == name_len &&
                         strncmp(from, name, name_len) == 0 &&
                         !python_node_named(to, from, strlen(from));
            if (python_node_is_module(to) && (twice || !python_node_named(to, name, name_len))) {
                /* the edge leads to m, and x is a name in it */
                if (from == from_end || !python_node_named(to, from, (size_t)(from_end - from))) {
                    return false;
                }
                snprintf(names, sizeof(names), "%s%s%s", name, rest ? "." : "", rest ? rest : "");
                called = names;
            }
            if (python_import_may_lead(&w, to, called, 0)) {
                return false;
            }
            judged = true;
        }
    }
    return judged;
}

/* Base-class twin of the #2127 call gate. `class SimpleTestCase(
 * unittest.TestCase)` under `import unittest` names the STDLIB base; the
 * registry's same-module suffix fallback (`unittest.TestCase` -> module's
 * `TestCase`) or a short-name strategy bound it to a same-named PROJECT class
 * (django: an inheritance cycle SimpleTestCase -> TestCase ->
 * TransactionTestCase -> SimpleTestCase, plus fabricated OVERRIDEs). An
 * external import binding (never materialized as an IMPORTS edge) whose
 * module chain the target does not spell can never be that target, whatever
 * the registry strategy. Exact metadata import maps remain valid when the
 * target spells the imported module chain. Every base resolver (sequential
 * + parallel semantic, cross-LSP pxc) calls this ONE
 * gate so the venues cannot diverge. Python only. */
bool cbm_python_external_base_contradicts(CBMLanguage lang, const CBMImportArray *imports,
                                          const char *base_spelling, const char *base_qn,
                                          const cbm_gbuf_t *gbuf, const char *project_name,
                                          const char *rel_path) {
    return lang == CBM_LANG_PYTHON &&
           cbm_python_import_binding_contradicts(imports, base_spelling, base_qn, gbuf,
                                                 project_name, rel_path);
}

/* #2127: whether a Python import's module lives in this project. Relative
 * imports always do; otherwise the module part (the path minus the imported
 * name) must resolve to a graph node. Strategy 1 has already failed on the
 * full path when this is asked. */
static bool python_import_module_in_project(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                            const char *module_path) {
    if (!module_path || module_path[0] == '.') {
        return true;
    }
    char part[1024];
    snprintf(part, sizeof(part), "%s", module_path);
    char *as = strstr(part, " as ");
    if (as) {
        *as = '\0';
    }
    char *dot = strrchr(part, '.');
    if (!dot) {
        return false; /* `import x`: Strategy 1 already missed x itself */
    }
    *dot = '\0';
    char *qn = cbm_pipeline_resolve_module(ctx, source_rel, part);
    bool found = qn && cbm_gbuf_find_named_by_qn(ctx->gbuf, qn) != NULL;
    safe_free(qn);
    return found;
}

/* `import a.b` / `import a` (as opposed to `from a import b`): every segment
 * names a module. The extractor binds the ROOT (`a`) for a dotted plain
 * import and the leaf for a from-import; a dot-less path is always a plain
 * import. An aliased form is ambiguous and reads as a from-import. */
static bool python_is_plain_module_import(const CBMImport *imp) {
    const char *p = imp->module_path;
    if (!p || p[0] == '.' || strstr(p, " as ")) {
        return false;
    }
    const char *first_dot = strchr(p, '.');
    if (!first_dot) {
        return true;
    }
    const char *leaf = strrchr(p, '.') + SKIP_ONE;
    size_t root_len = (size_t)(first_dot - p);
    return imp->local_name && strlen(imp->local_name) == root_len &&
           strncmp(imp->local_name, p, root_len) == 0 && strcmp(leaf, imp->local_name) != 0;
}

/* #2127: Strategy 3 hit filter for an EXTERNAL Python import. The hit must
 * spell the import's module chain (a src/ layout the module resolver missed
 * still does), and whatever names a module -- an enclosing path segment, or
 * any segment of a plain `import x` -- can only be a Module/File node (`import
 * copy` must not fall back to a project method called `copy`). */
static bool python_external_hit_rejected(const CBMImport *imp, const char *name,
                                         bool enclosing_segment, const cbm_gbuf_node_t *hit) {
    if (!cbm_python_import_path_matches_qn(imp->module_path, name, hit->qualified_name)) {
        return true;
    }
    bool names_module = enclosing_segment || python_is_plain_module_import(imp);
    return names_module && strcmp(hit->label, "Module") != 0 && strcmp(hit->label, "File") != 0;
}

/* #1934: whether the name-guess import fallbacks — Strategy 1b (sibling file,
 * whose label filter admits symbols) and Strategy 3 (symbol name) — may run
 * for imports from this language. A Go import path names a package — never a
 * function, method
 * or field — and every correct Go import resolves in Strategy 1 (module path
 * → the package's Folder node); when that misses the import is external and
 * the correct result is NO edge. The fallback instead bound the last path
 * segment to an arbitrary same-named project symbol (`import "os/exec"` → a
 * test harness's exec() method, two imports → a Makefile target). Languages
 * whose import genuinely can name a member (Python `from m import f`, Java
 * `import com.example.Foo`, Rust `use crate::ops::helper`) keep it. */
bool cbm_import_symbol_fallback_allowed(CBMLanguage lang) {
    return lang != CBM_LANG_GO;
}

/* A Python package's directory and its last part. */
typedef struct {
    const char *name;
    const char *dir;
} py_package_t;

struct cbm_python_packages {
    /* Top-level packages, by name, then by directory; also by their longer names
     * (python_add_namespace_names). */
    py_package_t *items;
    int count;
    CBMArena strings;
};

static int py_package_cmp_dir(const void *a, const void *b) {
    return strcmp(((const py_package_t *)a)->dir, ((const py_package_t *)b)->dir);
}

static int py_package_cmp(const void *a, const void *b) {
    int r = strcmp(((const py_package_t *)a)->name, ((const py_package_t *)b)->name);
    return r ? r : py_package_cmp_dir(a, b);
}

/* The directory of a package's __init__.py ("" at the repository root), or -1
 * when `rel_path` is another file. */
static int py_package_dir_len(const char *rel_path) {
    static const char init[] = "__init__.py";
    size_t len = rel_path ? strlen(rel_path) : 0;
    size_t init_len = sizeof(init) - 1;
    if (len < init_len || strcmp(rel_path + len - init_len, init) != 0) {
        return CBM_NOT_FOUND;
    }
    size_t dir_len = len - init_len;
    if (dir_len == 0) {
        return 0;
    }
    return rel_path[dir_len - 1] == '/' ? (int)dir_len - 1 : CBM_NOT_FOUND;
}

/* A directory without an __init__.py may still be a package (a namespace
 * package): src/poetry/puzzle/__init__.py is `poetry.puzzle`. Each top-level
 * package gets its longer names too, "poetry/puzzle" and "src/poetry/puzzle":
 * an import that spells one of them means this package. */
static void python_add_namespace_names(cbm_python_packages_t *t) {
    int names = 0;
    for (int i = 0; i < t->count; i++) {
        for (const char *c = t->items[i].dir; *c; c++) {
            names += *c == '/';
        }
    }
    py_package_t *items =
        names > 0 ? cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)(t->count + names) * sizeof(*items))
                  : NULL;
    if (!items) {
        return;
    }
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const char *dir = t->items[i].dir;
        for (const char *name = t->items[i].name;; name--) {
            if (name == dir || name[-1] == '/') {
                items[n++] = (py_package_t){.name = name, .dir = dir};
            }
            if (name == dir) {
                break;
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, t->items);
    t->items = items;
    t->count = n;
}

cbm_python_packages_t *cbm_python_packages_new(const cbm_file_info_t *files, int count) {
    int packages = 0;
    for (int i = 0; i < count; i++) {
        packages += py_package_dir_len(files[i].rel_path) >= 0;
    }
    if (packages == 0) {
        return NULL;
    }
    cbm_python_packages_t *t = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*t));
    py_package_t *all = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)packages * sizeof(*all));
    if (!t || !all) {
        cbm_free(CBM_MEM_CLASS_OTHER, t);
        cbm_free(CBM_MEM_CLASS_OTHER, all);
        return NULL;
    }
    *t = (cbm_python_packages_t){.items = all};
    cbm_arena_init(&t->strings);
    int n = 0;
    for (int i = 0; i < count; i++) {
        int len = py_package_dir_len(files[i].rel_path);
        const char *dir =
            len >= 0 ? cbm_arena_strndup(&t->strings, files[i].rel_path, (size_t)len) : NULL;
        if (dir) {
            const char *slash = strrchr(dir, '/');
            all[n++] = (py_package_t){.name = slash ? slash + 1 : dir, .dir = dir};
        }
    }
    qsort(all, (size_t)n, sizeof(*all), py_package_cmp_dir);
    /* Top level: the parent directory is no package. The root itself has no
     * name an import could spell. */
    py_package_t *top = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)packages * sizeof(*top));
    for (int i = 0; top && i < n; i++) {
        size_t parent_len = all[i].name == all[i].dir ? 0 : (size_t)(all[i].name - all[i].dir) - 1;
        py_package_t parent = {.dir = cbm_arena_strndup(&t->strings, all[i].dir, parent_len)};
        if (all[i].dir[0] && parent.dir &&
            !bsearch(&parent, all, (size_t)n, sizeof(*all), py_package_cmp_dir)) {
            top[t->count++] = all[i];
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, all);
    t->items = top;
    python_add_namespace_names(t);
    if (t->count > 1) {
        qsort(t->items, (size_t)t->count, sizeof(*t->items), py_package_cmp);
    }
    return t;
}

void cbm_python_packages_free(cbm_python_packages_t *t) {
    if (t) {
        cbm_free(CBM_MEM_CLASS_OTHER, t->items);
        cbm_arena_destroy(&t->strings);
        cbm_free(CBM_MEM_CLASS_OTHER, t);
    }
}

/* The first package at or after (`name`, the first `len` bytes of `dir`). */
static int py_package_lower_bound(const cbm_python_packages_t *t, const char *name, const char *dir,
                                  size_t len) {
    int lo = 0;
    int hi = t->count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        int r = strcmp(t->items[mid].name, name);
        r = r ? r : strncmp(t->items[mid].dir, dir, len);
        if (r < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* The directory of the top-level package `name` an absolute import of
 * `source_rel` means: a package whose parent directory is no package itself, so
 * that the parent is a source root (the repository root, src/, lib/, a
 * service's own directory). Of several the one the importing file lies in, then
 * the one nearest to it, which shares the most leading directories with it; NULL
 * when two are equally near. */
static const char *python_top_package(const cbm_python_packages_t *t, const char *source_rel,
                                      const char *name) {
    const char *slash = strrchr(source_rel, '/');
    size_t len = slash ? (size_t)(slash - source_rel) + 1 : 0;
    /* tests/test_a.py means its own tests/, not a tests/fixtures/app/tests/ */
    for (size_t at = len; at > 0; at--) {
        if (source_rel[at - 1] != '/') {
            continue;
        }
        int own = py_package_lower_bound(t, name, source_rel, at - 1);
        if (own < t->count && strcmp(t->items[own].name, name) == 0 &&
            strlen(t->items[own].dir) == at - 1 &&
            strncmp(t->items[own].dir, source_rel, at - 1) == 0) {
            return t->items[own].dir;
        }
    }
    for (;;) {
        /* the packages of the name below the first `len` bytes of the path */
        int at = py_package_lower_bound(t, name, source_rel, len);
        bool found[PAIR_LEN];
        for (int k = 0; k < PAIR_LEN; k++) {
            found[k] = at + k < t->count && strcmp(t->items[at + k].name, name) == 0 &&
                       strncmp(t->items[at + k].dir, source_rel, len) == 0;
        }
        if (found[0]) {
            return found[1] ? NULL : t->items[at].dir;
        }
        if (len == 0) {
            return NULL;
        }
        len--; /* the slash */
        while (len > 0 && source_rel[len - 1] != '/') {
            len--;
        }
    }
}

/* Whether `name` is a module of the standard library (sys.stdlib_module_names of
 * CPython 3.14 and the ones dropped since 3.8; not `test`, a usual name of a
 * project's own package). */
static bool python_is_stdlib_module(const char *name) {
    static const char names[] =
        " abc aifc annotationlib argparse array ast asynchat asyncio asyncore atexit audioop "
        "base64 bdb binascii binhex bisect builtins bz2 cProfile calendar cgi cgitb chunk "
        "cmath cmd code codecs codeop collections colorsys compileall compression concurrent "
        "configparser contextlib contextvars copy copyreg crypt csv ctypes curses dataclasses "
        "datetime dbm decimal difflib dis distutils doctest email encodings ensurepip enum "
        "errno faulthandler fcntl filecmp fileinput fnmatch formatter fractions ftplib "
        "functools gc genericpath getopt getpass gettext glob graphlib grp gzip hashlib heapq "
        "hmac html http imaplib imghdr imp importlib inspect io ipaddress itertools json "
        "keyword lib2to3 linecache locale logging lzma mailbox mailcap marshal math mimetypes "
        "mmap modulefinder msilib msvcrt multiprocessing netrc nis nntplib nt ntpath "
        "nturl2path numbers opcode operator optparse os ossaudiodev parser pathlib pdb pickle "
        "pickletools pipes pkgutil platform plistlib poplib posix posixpath pprint profile "
        "pstats pty pwd py_compile pyclbr pydoc pydoc_data pyexpat queue quopri random re "
        "readline reprlib resource rlcompleter runpy sched secrets select selectors shelve "
        "shlex shutil signal site smtpd smtplib sndhdr socket socketserver spwd sqlite3 "
        "sre_compile sre_constants sre_parse ssl stat statistics string stringprep struct "
        "subprocess sunau symbol symtable sys sysconfig syslog tabnanny tarfile telnetlib "
        "tempfile termios textwrap threading time timeit tkinter token tokenize tomllib trace "
        "traceback tracemalloc tty turtle types typing unicodedata unittest urllib uu uuid "
        "venv warnings wave weakref webbrowser winreg winsound wsgiref xdrlib xml xmlrpc "
        "zipapp zipfile zipimport zlib zoneinfo ";
    size_t len = strlen(name);
    for (const char *at = strstr(names, name); len > 0 && at; at = strstr(at + 1, name)) {
        if (at > names && at[-1] == ' ' && at[len] == ' ') {
            return true;
        }
    }
    return false;
}

/* `module_path` with the directory of its top-level package in place of the
 * package's name (python_top_package), into `path`. The shortest name that is a
 * package's counts: `app`, else `app.db`, whose app/ has no __init__.py. Returns
 * the length of the directory, 0 when there is no such package. */
static size_t python_package_path(const cbm_python_packages_t *packages, const char *source_rel,
                                  const char *module_path, char *path, size_t cap) {
    char name[PKGMAP_PATH_BUF];
    if (!packages || !source_rel || !module_path || module_path[0] == '.') {
        return 0;
    }
    for (size_t len = 0; len < sizeof(name); len++) {
        char c = module_path[len];
        if (c != '\0' && c != '.' && c != '/' && c != ' ') {
            name[len] = c;
            continue;
        }
        name[len] = '\0';
        const char *dir = len > 0 ? python_top_package(packages, source_rel, name) : NULL;
        /* `import json` is the standard library's, though src/app/json is a
         * package and src/app has no __init__.py. */
        if (dir && strchr(dir, '/') && python_is_stdlib_module(name)) {
            return 0;
        }
        if (dir) {
            int n = snprintf(path, cap, "%s%s", dir, module_path + len);
            return n >= 0 && (size_t)n < cap ? strlen(dir) : 0;
        }
        if (c == '\0' || c == ' ') {
            return 0;
        }
        name[len] = '/';
    }
    return 0;
}

char *cbm_pipeline_python_import_qn(const cbm_python_packages_t *packages, const char *project,
                                    const char *source_rel, const char *module_path) {
    char path[PKGMAP_PATH_BUF];
    size_t dir_len =
        project ? python_package_path(packages, source_rel, module_path, path, sizeof(path)) : 0;
    if (dir_len == 0) {
        return NULL;
    }
    char *as = strstr(path + dir_len, " as ");
    if (as) {
        *as = '\0';
    }
    for (char *c = path + dir_len; *c; c++) {
        *c = *c == '.' ? '/' : *c;
    }
    return cbm_pipeline_fqn_folder(project, path);
}

/* A Python def or class declared inside a function body -- a closure, a
 * decorator's `wrapper`, a test's local class -- is a local of that function:
 * no import can name it. Its QN extends a Function/Method node's
 * (proj.tests.mock_inputs.inner.wrapper.mock_getpass.getpass), which is how it
 * is recognised; the symbol-name fallback bound `import getpass` to exactly
 * that def. Only an enclosing def of the SAME file counts: a package
 * __init__.py function can share a submodule's QN (poetry: layouts/__init__.py
 * `def layout` vs layouts/layout.py `class Layout`). Mirrors
 * cbm_registry_add_lang_in_module, which keeps the same symbols out of the call
 * resolver's short-name index.
 * A member of a class body (a method, a nested class) is no module attribute
 * either, so no import names it: under a src/ layout the module resolver
 * misses `from pkg import add_resource`, and the fallback bound it to a
 * same-named method of a class in another module of pkg (#3549). */
static bool import_candidate_is_python_local(const cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *cand) {
    const char *qn = cand->qualified_name;
    const char *slash = cand->file_path ? strrchr(cand->file_path, '/') : NULL;
    char scope[CBM_SZ_512];
    size_t len = qn ? strlen(qn) : 0;
    if (!cand->file_path || len == 0 || len >= sizeof(scope) ||
        cbm_language_for_filename(slash ? slash + SKIP_ONE : cand->file_path) != CBM_LANG_PYTHON) {
        return false;
    }
    memcpy(scope, qn, len + SKIP_ONE);
    for (char *dot = strrchr(scope, '.'); dot; dot = strrchr(scope, '.')) {
        *dot = '\0';
        const cbm_gbuf_node_t *outer = cbm_gbuf_find_by_qn(gbuf, scope);
        if (outer && outer->label && outer->file_path &&
            strcmp(outer->file_path, cand->file_path) == 0 &&
            (strcmp(outer->label, "Function") == 0 || strcmp(outer->label, "Method") == 0 ||
             strcmp(outer->label, "Class") == 0)) {
            return true;
        }
    }
    return false;
}

static const char *path_leaf(const char *path) {
    const char *leaf = path;
    for (const char *p = path; p && *p; p++) {
        if (*p == '/' || *p == '\\') {
            leaf = p + 1;
        }
    }
    return leaf;
}

static bool node_in_php_file(const cbm_gbuf_node_t *n) {
    return n && n->file_path && cbm_language_for_filename(path_leaf(n->file_path)) == CBM_LANG_PHP;
}

static bool is_c_family_source(const char *source_rel) {
    if (!source_rel || !source_rel[0]) {
        return false;
    }
    static const char *exts[] = {".c", ".cc", ".cpp", ".cxx", ".c++",
                                 ".h", ".hh", ".hpp", ".hxx", NULL};
    for (const char **ext = exts; *ext; ext++) {
        size_t path_len = strlen(source_rel);
        size_t ext_len = strlen(*ext);
        if (path_len > ext_len && strcmp(source_rel + path_len - ext_len, *ext) == 0) {
            return true;
        }
    }
    return false;
}

/* Directory depth of a repo-relative path: how many directories sit above it. */
static int include_path_depth(const char *path) {
    int depth = 0;
    for (const char *p = path; *p; p++) {
        if (*p == '/' || *p == '\\') {
            depth++;
        }
    }
    return depth;
}

/* Total order among nodes whose file path ends with the include path. The
 * by-name hits arrive in node-registration order, which under parallel
 * extraction is the workers' merge order and differs run to run; taking the
 * first hit made `#include <linux/device.h>` target include/linux/device.h in
 * one index of the kernel and tools/virtio/linux/device.h in the next (5,821
 * IMPORTS edges moved, and every CALLS edge resolved through those files'
 * import maps moved with them). The include names a file, so a File node
 * outranks a symbol declared in it; among files the least nested path wins
 * (include/ over tools/virtio/), then the smaller path, then the smaller QN
 * — a function of the candidate set alone (O9). */
static bool include_target_outranks(const cbm_gbuf_node_t *cand, const cbm_gbuf_node_t *best) {
    if (!best) {
        return true;
    }
    bool cand_file = strcmp(cand->label, "File") == 0;
    bool best_file = strcmp(best->label, "File") == 0;
    if (cand_file != best_file) {
        return cand_file;
    }
    int cd = include_path_depth(cand->file_path);
    int bd = include_path_depth(best->file_path);
    if (cd != bd) {
        return cd < bd;
    }
    int by_path = strcmp(cand->file_path, best->file_path);
    if (by_path != 0) {
        return by_path < 0;
    }
    return cand->qualified_name && best->qualified_name &&
           strcmp(cand->qualified_name, best->qualified_name) < 0;
}

static const cbm_gbuf_node_t *resolve_exact_file_node(const cbm_pipeline_ctx_t *ctx,
                                                      const char *file_path,
                                                      const char *source_file_qn) {
    if (!ctx || !file_path || !file_path[0]) {
        return NULL;
    }

    const char *leaf = path_leaf(file_path);
    if (!leaf || !leaf[0]) {
        return NULL;
    }

    char stem[PKGMAP_PATH_BUF];
    snprintf(stem, sizeof(stem), "%s", leaf);
    char *last_dot = strrchr(stem, '.');
    if (last_dot && last_dot != stem) {
        *last_dot = '\0';
    }

    const char *names[2] = {stem[0] ? stem : NULL, leaf};
    const cbm_gbuf_node_t *best = NULL;
    for (int ni = 0; ni < 2; ni++) {
        const char *name = names[ni];
        if (!name || !name[0]) {
            continue;
        }

        const cbm_gbuf_node_t **hits = NULL;
        int hit_count = 0;
        if (cbm_gbuf_find_by_name(ctx->gbuf, name, &hits, &hit_count) != 0 || !hits) {
            continue;
        }

        for (int i = 0; i < hit_count; i++) {
            const cbm_gbuf_node_t *cand = hits[i];
            if (!cand || !cand->file_path) {
                continue;
            }

            /* Tie-breaker: Ensure the candidate's actual file_path ends with the
             * specific include path requested (e.g., 'a/util.h' instead of just 'util.h'). */
            if (!ends_with(cand->file_path, file_path)) {
                continue;
            }

            if (!cand->label || !import_targetable_label(cand->label)) {
                continue;
            }
            if (source_file_qn && cand->qualified_name &&
                strcmp(cand->qualified_name, source_file_qn) == 0) {
                continue;
            }
            if (include_target_outranks(cand, best)) {
                best = cand;
            }
        }
    }
    return best;
}

static const cbm_gbuf_node_t *resolve_header_include(const cbm_pipeline_ctx_t *ctx,
                                                     const char *source_rel,
                                                     const char *source_file_qn,
                                                     const char *module_path) {
    if (!is_c_family_source(source_rel)) {
        return NULL;
    }

    const char *base = module_path;
    if (base[0] == '.' && base[1] == '/') {
        base += 2;
    }

    const cbm_gbuf_node_t *exact = resolve_exact_file_node(ctx, base, source_file_qn);
    if (exact) {
        return exact;
    }

    if (source_rel && source_rel[0]) {
        char *dir = path_dirname(source_rel);
        if (dir) {
            char candidate[PKGMAP_PATH_BUF];
            if (dir[0]) {
                snprintf(candidate, sizeof(candidate), "%s/%s", dir, base);
            } else {
                snprintf(candidate, sizeof(candidate), "%s", base);
            }
            free(dir);
            exact = resolve_exact_file_node(ctx, candidate, source_file_qn);
            if (exact) {
                return exact;
            }
        }
    }

    return NULL;
}

static bool explicit_relative_path(const char *p) {
    return strncmp(p, "./", PAIR_LEN) == 0 || strncmp(p, "../", PAIR_LEN + SKIP_ONE) == 0;
}

enum { SIBLING_MAX_CANDS = 4 };

/* The paths resolve_sibling_file tries for module_path, relative to the
 * importer's directory `dir`, in priority order. Returns how many it wrote. */
static int sibling_file_candidates(const char *dir, const char *module_path,
                                   char cands[SIBLING_MAX_CANDS][PKGMAP_PATH_BUF]) {
    int ncand = 0;
    const char *sep = dir[0] ? "/" : "";
    const char *base = module_path;
    /* Skip a leading "./". */
    if (strncmp(base, "./", PAIR_LEN) == 0) {
        base += PAIR_LEN;
    }
    const char *slash = strrchr(base, '/');
    /* 1. Direct sibling: dir/<module_path>. */
    snprintf(cands[ncand++], PKGMAP_PATH_BUF, "%s%s%s", dir, sep, base);
    /* 2. SCSS partial: dir/[subdir/]_<basename>.scss (underscore-prefixed). */
    {
        const char *bn = slash ? slash + SKIP_ONE : base;
        char *dpart = slash ? cbm_strndup(base, (size_t)(slash - base)) : strdup("");
        if (dpart && bn[0] != '_') {
            snprintf(cands[ncand++], PKGMAP_PATH_BUF, "%s%s%s%s_%s.scss", dir, sep, dpart,
                     dpart[0] ? "/" : "", bn);
        }
        free(dpart);
    }
    /* 3. Meson subdir: dir/<module_path>/meson.build. */
    snprintf(cands[ncand++], PKGMAP_PATH_BUF, "%s%s%s/meson.build", dir, sep, base);
    /* 4. Basename sibling: dir/<basename(module_path)>.  Covers include paths
     *    that carry a non-relative prefix (Hyprlang `source = ~/.config/.../x.conf`,
     *    absolute include paths) but reference a file sitting beside the importer.
     *    An explicit `./` or `../` path names one location, which Strategy 1c
     *    resolves exactly; its basename beside the importer is another file (#2797). */
    if (slash && slash[SKIP_ONE] && !explicit_relative_path(module_path)) {
        snprintf(cands[ncand++], PKGMAP_PATH_BUF, "%s%s%s", dir, sep, slash + SKIP_ONE);
    }
    return ncand;
}

/* Resolve a sibling-file import: a bare path/name (no leading "./") that names
 * a file relative to the importer's directory.  This covers build/markup
 * grammars whose import string is a sibling filename or directory rather than a
 * dotted module path:
 *   - SCSS  `@use 'vars'`              → sibling `_vars.scss` (partial underscore)
 *   - Just  `import 'common.just'`     → sibling `common.just`
 *   - BitBake `require mypackage.inc`  → sibling `mypackage.inc`
 *   - Meson `subdir('lib')`            → `lib/meson.build`
 *   - func  `#include "utils.fc"`      → sibling `utils.fc`
 *   - Pony  `use "util"`               → sibling `util.pony`
 * Builds a path relative to source_rel's directory, then looks up the resulting
 * File/Module-node QN (extension is stripped by fqn_module).  Returns a borrowed
 * node or NULL.  Several filename conventions are tried in turn. */
static const cbm_gbuf_node_t *resolve_sibling_file(const cbm_pipeline_ctx_t *ctx,
                                                   const char *source_rel,
                                                   const char *source_file_qn,
                                                   const char *module_path, bool php_only) {
    if (!module_path || !module_path[0]) {
        return NULL;
    }
    /* Directory of the importing file (empty for repo-root files). */
    char *dir = path_dirname(source_rel ? source_rel : "");
    if (!dir) {
        return NULL;
    }

    char cands[SIBLING_MAX_CANDS][PKGMAP_PATH_BUF];
    int ncand = sibling_file_candidates(dir, module_path, cands);

    const cbm_gbuf_node_t *found = NULL;
    for (int i = 0; i < ncand; i++) {
        char *qn = cbm_pipeline_fqn_module(ctx->project_name, cands[i]);
        if (!qn) {
            continue;
        }
        const cbm_gbuf_node_t *n = cbm_gbuf_find_named_by_qn(ctx->gbuf, qn);
        free(qn);
        if (n && (!php_only || node_in_php_file(n)) && import_targetable_label(n->label) &&
            (!source_file_qn || !n->qualified_name ||
             strcmp(n->qualified_name, source_file_qn) != 0)) {
            found = n;
            break;
        }
    }
    free(dir);
    return found;
}

/* Join a path from the source file's directory without allocating it. */
static bool join_source_dir(const char *source_rel, const char *path, char *out, size_t cap) {
    char dir[CBM_SZ_4K];
    const char *slash = strrchr(source_rel, '/');
    size_t len = slash ? (size_t)(slash - source_rel) : 0;
    if (len >= sizeof(dir)) {
        return false;
    }
    memcpy(dir, source_rel, len);
    dir[len] = '\0';
    return cbm_repo_rel_join(dir, path, out, cap);
}

/* Explicit relative imports (`./x`, `../x`) require the source path to fit. */
static bool relative_import_path(const char *source_rel, const char *module_path, char *out,
                                 size_t cap) {
    return source_rel && module_path && explicit_relative_path(module_path) &&
           strlen(source_rel) < PKGMAP_PATH_BUF &&
           join_source_dir(source_rel, module_path, out, cap);
}

/* The File an explicit relative import (`./x`, `../x`) names exactly, for
 * files whose File QN differs from the module QN Strategy 1 tries
 * (`../styles/global.css`, `../layouts/Layout.astro`, #2558). */
static const cbm_gbuf_node_t *resolve_relative_file(const cbm_pipeline_ctx_t *ctx,
                                                    const char *source_rel, const char *module_path,
                                                    bool php_only) {
    char path[PKGMAP_PATH_BUF];
    if (!relative_import_path(source_rel, module_path, path, sizeof(path))) {
        return NULL;
    }
    const cbm_gbuf_node_t *file = cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, path);
    return file && (!php_only || node_in_php_file(file)) ? file : NULL;
}

/* Whether `node` is a Python function or class. Found at a module's QN, it is one
 * that shares the QN: `def layout` in pkg/__init__.py beside pkg/layout.py. */
static bool python_def_at_module_qn(const cbm_gbuf_node_t *node) {
    return (strcmp(node->label, "Function") == 0 || strcmp(node->label, "Class") == 0) &&
           node->file_path &&
           cbm_language_for_filename(path_basename(node->file_path)) == CBM_LANG_PYTHON;
}

/* Python/TS from-import of a member: module_path is often "pkg.mod.symbol"
 * while module resolution lands on the Module node "pkg.mod". Prefer the
 * member Function/Class when it exists — required for `from M import f as g`
 * so CALLS can import_map to f (local_name g ≠ f). */
static const cbm_gbuf_node_t *prefer_import_member(const cbm_pipeline_ctx_t *ctx,
                                                   const CBMImport *imp,
                                                   const cbm_gbuf_node_t *target, bool php_only) {
    if (!target->label ||
        (strcmp(target->label, "Module") != 0 && strcmp(target->label, "File") != 0 &&
         !python_def_at_module_qn(target))) {
        return target;
    }
    char symbuf[256];
    const char *sym = import_candidate_symbol(imp->module_path, symbuf, sizeof(symbuf));
    if (!sym || !sym[0] || strcmp(sym, "*") == 0) {
        return target;
    }
    const char *mod_tail =
        import_last_segment(target->qualified_name ? target->qualified_name : "");
    if (mod_tail && strcmp(mod_tail, sym) == 0) {
        return target;
    }
    char member_qn[CBM_SZ_512];
    snprintf(member_qn, sizeof(member_qn), "%s.%s", target->qualified_name, sym);
    const cbm_gbuf_node_t *member = cbm_gbuf_find_named_by_qn(ctx->gbuf, member_qn);
    if (member && (!php_only || node_in_php_file(member)) &&
        import_targetable_label(member->label) && strcmp(member->label, "Module") != 0 &&
        strcmp(member->label, "File") != 0) {
        return member;
    }
    return target;
}

/* ── ECMAScript import specifiers ─────────────────────────────────── */

/* Importing-file languages whose imports are ECMAScript module specifiers:
 * the script languages and the markup hosts that embed their scripts. */
static bool es_module_importer(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
    case CBM_LANG_HTML:
    case CBM_LANG_VUE:
    case CBM_LANG_SVELTE:
    case CBM_LANG_ASTRO:
        return true;
    default:
        return false;
    }
}

/* Node's built-in modules and their documented sub-paths, which a bare
 * specifier names without the `node:` scheme. */
static bool node_builtin_module(const char *spec) {
    static const char builtins[] =
        "|assert|assert/strict|async_hooks|buffer|child_process|cluster|console|constants|crypto"
        "|dgram|diagnostics_channel|dns|dns/promises|domain|events|fs|fs/promises|http|http2"
        "|https|inspector|inspector/promises|module|net|os|path|path/posix|path/win32|perf_hooks"
        "|process|punycode|querystring|readline|readline/promises|repl|stream|stream/consumers"
        "|stream/promises|stream/web|string_decoder|sys|timers|timers/promises|tls|trace_events"
        "|tty|url|util|util/types|v8|vm|wasi|worker_threads|zlib|";
    char key[CBM_SZ_64];
    int n = snprintf(key, sizeof(key), "|%s|", spec);
    return n > 0 && (size_t)n < sizeof(key) && strstr(builtins, key) != NULL;
}

/* `node:fs`, `npm:x`, `jsr:@std/path`, `https://...`: a URL scheme names no
 * file of the tree. Two characters at least, so a drive letter never counts. */
static bool es_specifier_has_scheme(const char *spec) {
    if (!isalpha((unsigned char)spec[0])) {
        return false;
    }
    size_t i = SKIP_ONE;
    while (isalnum((unsigned char)spec[i]) || spec[i] == '+' || spec[i] == '-' || spec[i] == '.') {
        i++;
    }
    return spec[i] == ':' && i >= PAIR_LEN;
}

/* The package a bare specifier names, `@scope/name` or `name`, without its
 * sub-path. False when the specifier has no package shape. */
static bool es_specifier_package(const char *spec, char *out, size_t cap) {
    if (spec[0] == '\0' || spec[0] == '/' || spec[0] == '.' || spec[0] == '#') {
        return false;
    }
    const char *end = strchr(spec, '/');
    if (spec[0] == '@') {
        if (!end || end[SKIP_ONE] == '\0') {
            return false;
        }
        end = strchr(end + SKIP_ONE, '/');
    }
    size_t len = end ? (size_t)(end - spec) : strlen(spec);
    if (len == 0 || len >= cap) {
        return false;
    }
    memcpy(out, spec, len);
    out[len] = '\0';
    return true;
}

typedef enum {
    ES_SPECIFIER_OTHER = 0, /* a bare specifier without evidence either way */
    ES_SPECIFIER_TREE_PATH, /* one file of the tree */
    ES_SPECIFIER_EXTERNAL,  /* a module outside the tree */
} es_specifier_t;

/* A bundler query on the basename (`./worker.ts?worker`, `~/a.svg?raw`) is
 * no part of the path; a `?` in a folder name is. */
static void cut_basename_query(char *path) {
    char *slash = strrchr(path, '/');
    char *query = strchr(slash ? slash + SKIP_ONE : path, '?');
    if (query) {
        *query = '\0';
    }
}

/* What an ES import specifier names. TREE_PATH: one file of the tree, by an
 * explicit relative path or a tsconfig/jsconfig alias (paths or baseUrl),
 * read as cbm_pipeline_resolve_module reads them; `path` receives that
 * repository path (empty when it has none). EXTERNAL: a module outside the
 * tree, by a URL scheme (checked before the aliases, whose baseUrl rule would
 * read `node:fs/promises` as a path), a Node builtin or a registry dependency
 * some package.json declares, unless a package of the tree has that name.
 * OTHER: a bare specifier without such evidence (a bundler's module
 * directories can still make it a project path). */
static es_specifier_t es_specifier_kind(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                        const char *spec, char *path, size_t cap) {
    path[0] = '\0';
    if (explicit_relative_path(spec) || strcmp(spec, ".") == 0 || strcmp(spec, "..") == 0) {
        if (!relative_import_path(source_rel, spec, path, cap)) {
            path[0] = '\0';
        }
        cut_basename_query(path);
        return ES_SPECIFIER_TREE_PATH;
    }
    if (es_specifier_has_scheme(spec)) {
        return ES_SPECIFIER_EXTERNAL;
    }
    if (ctx->path_aliases && source_rel) {
        const cbm_path_alias_map_t *amap =
            cbm_path_alias_find_for_file(ctx->path_aliases, source_rel);
        if (amap && cbm_path_alias_resolve_into(amap, spec, path, cap)) {
            cut_basename_query(path);
            return ES_SPECIFIER_TREE_PATH;
        }
        path[0] = '\0';
    }
    char package[PKGMAP_PATH_BUF];
    if (!es_specifier_package(spec, package, sizeof(package))) {
        return ES_SPECIFIER_OTHER;
    }
    const CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (pkgmap && cbm_ht_has(pkgmap, package)) {
        return ES_SPECIFIER_OTHER; /* a package of the tree */
    }
    if (node_builtin_module(spec) || pkgmap_declares_npm_dependency(pkgmap, package)) {
        return ES_SPECIFIER_EXTERNAL;
    }
    return ES_SPECIFIER_OTHER;
}

/* The Module a module loader finds for `path`: path plus a script
 * extension, then path/index plus one. Looked up by the Module node's name,
 * which is its file path, so a directory whose QN segment is not its name
 * (`.vitepress` keeps its dot in the path, not in the Module QN) resolves
 * too. */
static const cbm_gbuf_node_t *es_module_for_path(const cbm_pipeline_ctx_t *ctx, const char *path) {
    static const char suffixes[] = ".ts|.tsx|.mts|.cts|.js|.jsx|.mjs|.cjs|/index.ts|/index.tsx|/"
                                   "index.js|/index.jsx|/index.mjs";
    char candidate[PKGMAP_PATH_BUF];
    for (const char *s = suffixes; *s;) {
        const char *bar = strchr(s, '|');
        int slen = bar ? (int)(bar - s) : (int)strlen(s);
        int w = snprintf(candidate, sizeof(candidate), "%s%.*s", path, slen, s);
        s = bar ? bar + SKIP_ONE : s + slen;
        if (w <= 0 || (size_t)w >= sizeof(candidate)) {
            continue;
        }
        const cbm_gbuf_node_t **hits = NULL;
        int count = 0;
        if (cbm_gbuf_find_by_name(ctx->gbuf, candidate, &hits, &count) != 0 || !hits) {
            continue;
        }
        for (int h = 0; h < count; h++) {
            const cbm_gbuf_node_t *n = hits[h];
            if (n && n->label && strcmp(n->label, "Module") == 0 && n->file_path &&
                strcmp(n->file_path, candidate) == 0) {
                return n;
            }
        }
    }
    return NULL;
}

/* The node of the one file an ES tree-path specifier names at `path`, once
 * Strategy 1 found none: for an explicit relative path, the module of the
 * file at exactly that path (`./App.vue`, whose Module QN drops the
 * extension Strategy 1 keeps) or that file's File node (Strategy 1c); then,
 * for any tree path, the module a loader finds for it by extension or index
 * file. Nothing else. */
static const cbm_gbuf_node_t *resolve_es_tree_file(const cbm_pipeline_ctx_t *ctx,
                                                   const char *source_rel,
                                                   const char *source_file_qn, const CBMImport *imp,
                                                   const char *path) {
    if (!path[0]) {
        return NULL;
    }
    if (explicit_relative_path(imp->module_path)) {
        const cbm_gbuf_node_t *sibling =
            resolve_sibling_file(ctx, source_rel, source_file_qn, imp->module_path, false);
        if (sibling && sibling->file_path && strcmp(sibling->file_path, path) == 0) {
            return sibling;
        }
        const cbm_gbuf_node_t *file =
            resolve_relative_file(ctx, source_rel, imp->module_path, false);
        if (file) {
            return file;
        }
    }
    const cbm_gbuf_node_t *module = es_module_for_path(ctx, path);
    return module ? prefer_import_member(ctx, imp, module, false) : NULL;
}

/* ── PHP PSR-4 class imports (#1186) ──────────────────────────────── */

typedef enum {
    PSR4_NOT_APPLICABLE = 0, /* no composer psr-4 prefix covers the import */
    PSR4_RESOLVED,           /* the class file exists: *out is its File node */
    PSR4_UNRESOLVED,         /* a prefix covers it but no class file exists */
} psr4_outcome_t;

/* The File node at exactly `rel_path`, or NULL. Looked up through the name
 * index (File nodes are named by basename) and matched on the full path, so
 * a same-named file in another directory never qualifies. */
static const cbm_gbuf_node_t *psr4_file_node(const cbm_gbuf_t *gbuf, const char *rel_path) {
    const cbm_gbuf_node_t **hits = NULL;
    int hit_count = 0;
    if (cbm_gbuf_find_by_name(gbuf, path_leaf(rel_path), &hits, &hit_count) != 0 || !hits) {
        return NULL;
    }
    for (int i = 0; i < hit_count; i++) {
        const cbm_gbuf_node_t *n = hits[i];
        if (n && n->label && strcmp(n->label, "File") == 0 && n->file_path &&
            strcmp(n->file_path, rel_path) == 0) {
            return n;
        }
    }
    return NULL;
}

/* Resolve a PHP class import `use A\B\C;` the way composer's PSR-4 autoloader
 * does: for every autoload.psr-4 prefix covering the name, longest first, the
 * class lives in exactly <prefix-dir>/<rest>.php with sub-namespaces as
 * subdirectories; the first existing file wins. When a prefix covers the name
 * but no such file exists the import is UNRESOLVED: it must never fall through
 * to the namespace bucket, which binds it to whichever file of the namespace
 * came first. `use function` / `use const` name namespace members, not class
 * files, so they are not applicable. */
static psr4_outcome_t resolve_php_psr4_class(const cbm_gbuf_t *gbuf, const char *source_file_qn,
                                             const CBMImport *imp, const cbm_gbuf_node_t **out) {
    *out = NULL;
    CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (!pkgmap || imp->kind != CBM_IMPORT_KIND_DEFAULT) {
        return PSR4_NOT_APPLICABLE;
    }
    const char *name = imp->module_path;
    if (name[0] == '\\') {
        name++; /* fully qualified `use \App\X;` */
    }
    char key[PKGMAP_PATH_BUF];
    size_t name_len = strlen(name);
    if (name_len == 0 || name_len >= sizeof(key) || !strchr(name, '\\')) {
        return PSR4_NOT_APPLICABLE;
    }
    bool covered = false;
    /* Right to left: each '\' ends a candidate prefix, longest first. */
    for (size_t cut = name_len - SKIP_ONE; cut > 0; cut--) {
        if (name[cut - SKIP_ONE] != '\\') {
            continue;
        }
        memcpy(key, name, cut);
        key[cut] = '\0';
        const char *dir = (const char *)cbm_ht_get(pkgmap, key);
        if (!dir) {
            continue;
        }
        covered = true;
        char rel[PKGMAP_PATH_BUF];
        int w = snprintf(rel, sizeof(rel), "%s%s%s.php", dir, dir[0] ? "/" : "", name + cut);
        if (w <= 0 || (size_t)w >= sizeof(rel)) {
            continue;
        }
        for (char *c = rel; *c; c++) {
            if (*c == '\\') {
                *c = '/';
            }
        }
        const cbm_gbuf_node_t *file = psr4_file_node(gbuf, rel);
        if (file && (!source_file_qn || !file->qualified_name ||
                     strcmp(file->qualified_name, source_file_qn) != 0)) {
            *out = file;
            return PSR4_RESOLVED;
        }
    }
    return covered ? PSR4_UNRESOLVED : PSR4_NOT_APPLICABLE;
}

/* ── Scala top-level index ───────────────────────────────────────── */

/* The two File nodes with the lexicographically smallest QNs declaring a
 * package, borrowed from the graph buffer. The smallest is the `import pkg._`
 * target on every platform regardless of directory-walk order; the runner-up
 * serves when the smallest is the importing file itself. */
typedef struct {
    const cbm_gbuf_node_t *first;
    const cbm_gbuf_node_t *second; /* NULL for a single-file package */
} scala_package_files_t;

/* One file that declares a top-level name; a name can have several (a Kotlin
 * `expect` and its `actual`s, two modules of a build). */
typedef struct declaring_file {
    const cbm_gbuf_node_t *file;
    struct declaring_file *next;
} declaring_file_t;

struct cbm_scala_index {
    CBMHashTable *symbols;  /* "pkg.Name" → node, or &scala_toplevel_ambiguous */
    CBMHashTable *packages; /* "pkg" → scala_package_files_t */
    /* "pkg.Name" → declaring_file_t, for Java and Kotlin importers; and
     * ":pkg" → the .proto files whose classes are generated into pkg. Its keys
     * and entries live in `arena` */
    CBMHashTable *declaring;
    CBMArena arena;
};

/* Marker value in the Scala top-level index: two files of a split package
 * declare different top-level symbols under the same name, so an import of
 * that name is ambiguous and must not bind. */
static const cbm_gbuf_node_t scala_toplevel_ambiguous;

static const cbm_gbuf_node_t *scala_toplevel_lookup(const cbm_scala_index_t *scala_index,
                                                    const char *package, const char *name) {
    if (!scala_index || !scala_index->symbols || !package || !name || !name[0]) {
        return NULL;
    }
    char key[PKGMAP_PATH_BUF];
    if (snprintf(key, sizeof(key), "%s.%s", package, name) >= (int)sizeof(key)) {
        return NULL;
    }
    const cbm_gbuf_node_t *node = (const cbm_gbuf_node_t *)cbm_ht_get(scala_index->symbols, key);
    return node == &scala_toplevel_ambiguous ? NULL : node;
}

/* `import pkg._` binds the package itself: its smallest declaring file, or
 * the runner-up when that is the importer. */
static const cbm_gbuf_node_t *scala_package_file(const cbm_scala_index_t *scala_index,
                                                 const char *package, const char *source_file_qn) {
    if (!scala_index || !scala_index->packages) {
        return NULL;
    }
    const scala_package_files_t *pf = cbm_ht_get(scala_index->packages, package);
    if (!pf) {
        return NULL;
    }
    const cbm_gbuf_node_t *pick = pf->first;
    if (source_file_qn && pick && strcmp(pick->qualified_name, source_file_qn) == 0) {
        pick = pf->second;
    }
    return pick;
}

/* Scala source packages are independent of the repository layout. Resolve the
 * longest declared package prefix first, then the imported top-level symbol
 * through the (package, name) index, then an optional member under that
 * owner's QN. Every step fails closed: generic suffix fallback is unsafe for
 * JVM FQNs because common names such as api/get/app occur throughout a
 * monorepo, and a member import that binds the owner instead would turn
 * `member()` into a CALLS edge to the owner class via resolve_import_map. */
static const cbm_gbuf_node_t *resolve_scala_namespace_import(const cbm_pipeline_ctx_t *ctx,
                                                             const char *source_file_qn,
                                                             const CBMImport *imp,
                                                             const CBMHashTable *namespace_map,
                                                             const cbm_scala_index_t *scala_index) {
    if (!namespace_map || !imp || !imp->module_path || !imp->module_path[0]) {
        return NULL;
    }
    char full[PKGMAP_PATH_BUF];
    snprintf(full, sizeof(full), "%s", imp->module_path);
    for (char *p = full; *p; p++) {
        if (*p == '\\' || *p == ':' || *p == '/') {
            *p = '.';
        }
    }
    size_t full_len = strlen(full);
    while (full_len > 0 && (full[full_len - 1] == '*' || full[full_len - 1] == '.')) {
        full[--full_len] = '\0';
    }

    bool wildcard = imp->local_name && strcmp(imp->local_name, "*") == 0;
    if (wildcard && cbm_ht_has(namespace_map, full)) {
        return scala_package_file(scala_index, full, source_file_qn);
    }

    char package[PKGMAP_PATH_BUF];
    snprintf(package, sizeof(package), "%s", full);
    for (;;) {
        char *dot = strrchr(package, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
        if (!cbm_ht_has(namespace_map, package)) {
            continue;
        }
        const char *remainder = full + strlen(package) + 1;
        char top_level[CBM_SZ_256];
        size_t top_len = strcspn(remainder, ".");
        if (top_len == 0 || top_len >= sizeof(top_level)) {
            return NULL;
        }
        memcpy(top_level, remainder, top_len);
        top_level[top_len] = '\0';
        /* Only a top-level symbol of a file declaring this package qualifies;
         * a nested class or method of the same name is not importable by
         * `pkg.Name` and an ambiguous split-package name yields no edge. */
        const cbm_gbuf_node_t *owner = scala_toplevel_lookup(scala_index, package, top_level);
        if (!owner || !owner->qualified_name) {
            return NULL;
        }
        if (wildcard || !strchr(remainder, '.')) {
            return owner;
        }
        /* `import pkg.Owner.member`: the member must exist under the owner's
         * QN. Binding the owner instead would mislabel the edge. Only object
         * members are importable, so when Owner has a companion object its
         * scope (Owner#object, CBM_SCALA_OBJECT_QN_SUFFIX) is tried before the
         * class's. A name too long for the fenced probe still gets the plain one. */
        static const char *const scopes[] = {CBM_SCALA_OBJECT_QN_SUFFIX, ""};
        for (size_t si = 0; si < sizeof(scopes) / sizeof(scopes[0]); si++) {
            char member_qn[CBM_SZ_512];
            int n = snprintf(member_qn, sizeof(member_qn), "%s%s.%s", owner->qualified_name,
                             scopes[si], remainder + top_len + 1);
            if (n < 0 || n >= (int)sizeof(member_qn)) {
                if (scopes[si][0]) {
                    continue;
                }
                return NULL;
            }
            const cbm_gbuf_node_t *scoped = cbm_gbuf_find_named_by_qn(ctx->gbuf, member_qn);
            if (scoped && scoped->label && import_targetable_label(scoped->label)) {
                return scoped;
            }
        }
        return NULL;
    }
    return NULL;
}

/* Scala `package` clauses are resolved only by the fail-closed resolver above.
 * Letting them feed the generic first-declaring-file walk would bind Java or
 * Kotlin imports of a shared package prefix to an arbitrary Scala file. */
static bool path_is_scala(const char *path) {
    const char *base = path;
    for (const char *p = base; *p; p++) {
        if (*p == '/' || *p == '\\') {
            base = p + SKIP_ONE;
        }
    }
    return cbm_language_for_filename(base) == CBM_LANG_SCALA;
}

static bool declaring_file_is_scala(const cbm_gbuf_node_t *node) {
    return node && node->file_path && path_is_scala(node->file_path);
}

static bool psr4_class_label(const char *label) {
    return label && (strcmp(label, "Class") == 0 || strcmp(label, "Interface") == 0 ||
                     strcmp(label, "Trait") == 0 || strcmp(label, "Enum") == 0);
}

/* The QN of `member` on the class `cls` defined in `file_path`, or NULL when
 * that file defines no such class or the class has no such member. */
static const char *psr4_member_in_file(const cbm_gbuf_t *gbuf, const char *file_path,
                                       const char *cls, const char *member) {
    const cbm_gbuf_node_t **hits = NULL;
    int hit_count = 0;
    if (cbm_gbuf_find_by_name(gbuf, cls, &hits, &hit_count) != 0 || !hits) {
        return NULL;
    }
    for (int i = 0; i < hit_count; i++) {
        const cbm_gbuf_node_t *c = hits[i];
        if (!c || !psr4_class_label(c->label) || !c->qualified_name || !c->file_path ||
            strcmp(c->file_path, file_path) != 0) {
            continue;
        }
        char qn[CBM_SZ_1K];
        int w = snprintf(qn, sizeof(qn), "%s.%s", c->qualified_name, member);
        if (w <= 0 || (size_t)w >= sizeof(qn)) {
            return NULL;
        }
        const cbm_gbuf_node_t *m = cbm_gbuf_find_named_by_qn(gbuf, qn);
        return m ? m->qualified_name : NULL;
    }
    return NULL;
}

cbm_psr4_member_t cbm_pipeline_psr4_member_qn(const cbm_gbuf_t *gbuf, const char *class_fqn,
                                              const char *member, const char **out_qn) {
    *out_qn = NULL;
    if (!gbuf || !class_fqn || !member || !member[0]) {
        return CBM_PSR4_MEMBER_NOT_COVERED;
    }
    const CBMImport imp = {.module_path = class_fqn, .kind = CBM_IMPORT_KIND_DEFAULT};
    const cbm_gbuf_node_t *file = NULL;
    psr4_outcome_t placed = resolve_php_psr4_class(gbuf, NULL, &imp, &file);
    if (placed == PSR4_NOT_APPLICABLE) {
        return CBM_PSR4_MEMBER_NOT_COVERED;
    }
    /* Covered from here on: composer would load this file or none, so a
     * missing file, class or member leaves the member unresolved. */
    if (placed != PSR4_RESOLVED || !file->file_path) {
        return CBM_PSR4_MEMBER_UNRESOLVED;
    }
    const char *cls = strrchr(class_fqn, '\\');
    cls = cls ? cls + SKIP_ONE : class_fqn;
    *out_qn = psr4_member_in_file(gbuf, file->file_path, cls, member);
    return *out_qn ? CBM_PSR4_MEMBER_RESOLVED : CBM_PSR4_MEMBER_UNRESOLVED;
}

/* A kustomization entry naming a remote base -- a URL, a go-getter host path,
 * an ssh remote or a `?ref=` pin -- lies outside the repository. */
static bool kustomize_remote_entry(const char *entry) {
    static const char *const hosts[] = {"github.com/", "gitlab.com/", "bitbucket.org/", "git@",
                                        NULL};
    if (strstr(entry, "://") || strstr(entry, "?ref=") || strstr(entry, ".git/")) {
        return true;
    }
    for (int i = 0; hosts[i]; i++) {
        if (strncmp(entry, hosts[i], strlen(hosts[i])) == 0) {
            return true;
        }
    }
    return false;
}

static bool kustomize_file_label(const char *label) {
    return label && (strcmp(label, "Module") == 0 || strcmp(label, "File") == 0);
}

/* The Folder of a directory entry: plain, or `proj.pkg.base/` when a file
 * beside it shares the stem (cbm_stem_marks_t). */
static const cbm_gbuf_node_t *kustomize_folder(const cbm_pipeline_ctx_t *ctx, const char *path) {
    char *fqn = cbm_pipeline_fqn_folder(ctx->project_name, path);
    if (!fqn) {
        return NULL;
    }
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(ctx->gbuf, fqn);
    if (!n || !n->label || strcmp(n->label, "Folder") != 0) {
        char marked[PKGMAP_PATH_BUF];
        int len = snprintf(marked, sizeof(marked), "%s/", fqn);
        n = len > 0 && (size_t)len < sizeof(marked) ? cbm_gbuf_find_by_qn(ctx->gbuf, marked) : NULL;
    }
    free(fqn);
    return n && n->label && strcmp(n->label, "Folder") == 0 ? n : NULL;
}

/* A kustomization entry is a path relative to the kustomization's own
 * directory -- a manifest file or a directory -- or a remote base; it never
 * names a symbol. Resolve it exactly or not at all: the name-guess strategies
 * bound a remote base's URL segment `deploy` to a shell function, component
 * paths to Go structs, and an entry's basename to a same-named file beside
 * the importer. */
static const cbm_gbuf_node_t *resolve_kustomize_entry(const cbm_pipeline_ctx_t *ctx,
                                                      const char *source_rel, const char *entry) {
    if (!entry[0] || kustomize_remote_entry(entry)) {
        return NULL;
    }
    /* "x.yaml" and "./x.yaml" name the same file; make every entry relative. */
    bool dotted = entry[0] == '.' && (entry[1] == '/' || (entry[1] == '.' && entry[2] == '/'));
    char rel[PKGMAP_PATH_BUF];
    snprintf(rel, sizeof(rel), "%s%s", dotted ? "" : "./", entry);
    char *path = cbm_pipeline_resolve_relative_import(source_rel, rel);
    if (!path) {
        return NULL;
    }
    const cbm_gbuf_node_t *found = NULL;
    char *qn = cbm_pipeline_fqn_module(ctx->project_name, path);
    const cbm_gbuf_node_t *n = qn ? cbm_gbuf_find_by_qn(ctx->gbuf, qn) : NULL;
    free(qn);
    /* The Module must be the entry's own file: a directory entry `base`
     * beside `base.yaml` shares its module QN but names the directory. */
    if (n && kustomize_file_label(n->label) && n->file_path && strcmp(n->file_path, path) == 0) {
        found = n;
    } else {
        found = kustomize_folder(ctx, path);
    }
    free(path);
    return found;
}

/* The first import-targetable node the module path in `work` names, trying
 * successively shorter parent paths while a cut keeps at least `keep` bytes
 * (Strategy 4 below, and the Rust crate tree). rust_tree: `work` is a
 * repository path inside a Rust crate, naming work.rs or work/mod.rs
 * directly, so no module resolver is involved. */
static const cbm_gbuf_node_t *resolve_module_prefixes(const cbm_pipeline_ctx_t *ctx,
                                                      const char *source_rel,
                                                      const char *source_file_qn, char *work,
                                                      size_t keep, bool rust_tree, bool php_only) {
    for (;;) {
        for (int form = 0; form < (rust_tree ? PAIR_LEN : SKIP_ONE); form++) {
            char mod_rs[PKGMAP_PATH_BUF];
            int len = form ? snprintf(mod_rs, sizeof(mod_rs), "%s/mod", work) : 0;
            if (len < 0 || (size_t)len >= sizeof(mod_rs)) {
                continue;
            }
            const char *path = form ? mod_rs : work;
            char *rqn = rust_tree ? cbm_pipeline_fqn_module(ctx->project_name, path)
                                  : cbm_pipeline_resolve_module(ctx, source_rel, path);
            const cbm_gbuf_node_t *n = rqn ? cbm_gbuf_find_named_by_qn(ctx->gbuf, rqn) : NULL;
            free(rqn);
            if (n && (!php_only || node_in_php_file(n)) && import_targetable_label(n->label) &&
                (!source_file_qn || !n->qualified_name ||
                 strcmp(n->qualified_name, source_file_qn) != 0)) {
                return n;
            }
        }
        char *sl = strrchr(work, '/');
        if (!sl || (size_t)(sl - work) < keep) {
            return NULL;
        }
        *sl = '\0';
    }
}

/* ── Rust `use` paths resolve inside one crate ─────────────────────── */

/* A Rust `use` path names an item of exactly one crate: `crate::` is the
 * importing crate's root module, `self::`/`super::` are relative to the
 * importing file's module, a workspace member's crate name is that member, a
 * child module of the importing module is that module, and anything else
 * (std, core, a dependency) is outside the repository. The generic strategies
 * below instead matched the last segment against every same-named definition
 * in the project and took the smallest QN: in a Cargo workspace,
 * `crate::util::helper` bound a SIBLING crate's util::helper, and
 * `serde_json::json` bound the project's own `json` function. The crate of a
 * file is its nearest Cargo.toml; without one the generic strategies stay. */

enum {
    RUST_USE_MAX_SEGS = 64,
    RUST_USE_CANDS = 8,
    RUST_RS_EXT_LEN = 3,       /* strlen(".rs") */
    RUST_MOD_TAIL_LEN = 4,     /* strlen("/mod") */
    RUST_KEYWORD_LEN = 3,      /* strlen("pub") == strlen("use") */
    RUST_SELF_LEN = 4,         /* strlen("self") */
    RUST_NON_ASCII_MIN = 0x80, /* identifiers admit any byte >= 0x80 */
};

typedef enum {
    RUST_USE_UNSCOPED = 0, /* no crate known for the importer: generic strategies */
    RUST_USE_NO_TARGET,    /* an external crate, or a path above the crate root */
    RUST_USE_SCOPED,       /* resolved inside one crate's module tree */
} rust_use_kind_t;

typedef struct {
    char buf[PKGMAP_PATH_BUF]; /* the segments, NUL-separated */
    const char *seg[RUST_USE_MAX_SEGS];
    int n;
    bool glob;   /* trailing `::*` */
    bool global; /* leading `::`: an extern crate */
} rust_path_t;

typedef struct {
    const char *name; /* a written segment of the path */
    size_t mod_len;   /* bytes of the path naming the modules above it */
    int nmod;         /* segments in those bytes */
} rust_cand_t;

typedef struct {
    rust_path_t p;
    char root[PKGMAP_PATH_BUF]; /* module root of the crate target ("crates/x/src") */
    char path[PKGMAP_PATH_BUF]; /* module path inside root, '/'-joined, written segments last */
    bool has_leaf;              /* cands[0] is the named item (no glob) */
    rust_cand_t cands[RUST_USE_CANDS]; /* the written segments, innermost first */
    int ncands;
} rust_use_t;

static bool rust_ident_byte(unsigned char c) {
    return isalnum(c) || c == '_' || c >= RUST_NON_ASCII_MIN;
}

static const char *rust_skip_ws(const char *p) {
    while (*p && isspace((unsigned char)*p)) {
        p++;
    }
    return p;
}

/* Skip a `pub`, `pub(crate)`, `pub(in path)` visibility and a `use` keyword
 * that an import's text may still carry. */
static const char *rust_skip_use_prefix(const char *p) {
    p = rust_skip_ws(p);
    if (strncmp(p, "pub", RUST_KEYWORD_LEN) == 0 &&
        !rust_ident_byte((unsigned char)p[RUST_KEYWORD_LEN])) {
        p = rust_skip_ws(p + RUST_KEYWORD_LEN);
        if (*p == '(') {
            const char *close = strchr(p, ')');
            p = close ? rust_skip_ws(close + SKIP_ONE) : p;
        }
    }
    if (strncmp(p, "use", RUST_KEYWORD_LEN) == 0 && isspace((unsigned char)p[RUST_KEYWORD_LEN])) {
        p = rust_skip_ws(p + RUST_KEYWORD_LEN);
    }
    return p;
}

/* The written path of an import as text: a group `a::{B, C}` stands for its
 * first member (as import_candidate_symbol does), ` as alias` is dropped. */
static bool rust_path_text(const char *module_path, char *out, size_t outsz) {
    const char *p = rust_skip_use_prefix(module_path);
    const char *brace = strchr(p, '{');
    int n;
    if (!brace) {
        n = snprintf(out, outsz, "%s", p);
    } else {
        const char *m = rust_skip_ws(brace + SKIP_ONE);
        size_t mlen = strcspn(m, ",}{");
        while (mlen > 0 &&
               (isspace((unsigned char)m[mlen - SKIP_ONE]) || m[mlen - SKIP_ONE] == ':')) {
            mlen--;
        }
        bool self_member = mlen == RUST_SELF_LEN && strncmp(m, "self", RUST_SELF_LEN) == 0;
        if (mlen == 0 || self_member) {
            n = snprintf(out, outsz, "%.*s", (int)(brace - p), p);
        } else {
            n = snprintf(out, outsz, "%.*s%.*s", (int)(brace - p), p, (int)mlen, m);
        }
    }
    if (n < 0 || (size_t)n >= outsz) {
        return false;
    }
    char *as = strstr(out, " as ");
    if (as) {
        *as = '\0';
    }
    return true;
}

/* Split a Rust use path into its segments. False when the text is no plain
 * path (an unparsed form keeps the generic strategies). */
static bool rust_path_split(const char *module_path, rust_path_t *out) {
    memset(out, 0, sizeof(*out));
    if (!module_path || !rust_path_text(module_path, out->buf, sizeof(out->buf))) {
        return false;
    }
    char *p = (char *)rust_skip_ws(out->buf);
    size_t len = strlen(p);
    while (len > 0 && (isspace((unsigned char)p[len - SKIP_ONE]) || p[len - SKIP_ONE] == ':')) {
        p[--len] = '\0';
    }
    if (len > 0 && p[len - SKIP_ONE] == '*') {
        out->glob = true;
        p[--len] = '\0';
        while (len > 0 && (isspace((unsigned char)p[len - SKIP_ONE]) || p[len - SKIP_ONE] == ':')) {
            p[--len] = '\0';
        }
    }
    if (p[0] == ':' && p[SKIP_ONE] == ':') {
        out->global = true;
        p += PAIR_LEN;
    }
    while (*p) {
        p = (char *)rust_skip_ws(p);
        if (strncmp(p, "r#", PAIR_LEN) == 0) {
            p += PAIR_LEN;
        }
        char *start = p;
        while (rust_ident_byte((unsigned char)*p)) {
            p++;
        }
        char *end = p;
        p = (char *)rust_skip_ws(p);
        if (end == start || out->n >= RUST_USE_MAX_SEGS) {
            return false;
        }
        if (*p == ':' && p[SKIP_ONE] == ':') {
            p += PAIR_LEN;
        } else if (*p) {
            return false;
        }
        *end = '\0';
        out->seg[out->n++] = start;
    }
    return out->n > 0;
}

/* The directory of the nearest Cargo.toml above source_rel ("" = the
 * repository root). False when no manifest is indexed above the file. */
static bool rust_crate_dir(const cbm_pipeline_ctx_t *ctx, const char *source_rel, char *out,
                           size_t outsz) {
    int n = snprintf(out, outsz, "%s", source_rel);
    if (n < 0 || (size_t)n >= outsz) {
        return false;
    }
    for (;;) {
        char *slash = strrchr(out, '/');
        if (slash) {
            *slash = '\0';
        } else {
            out[0] = '\0';
        }
        char manifest[PKGMAP_PATH_BUF];
        n = snprintf(manifest, sizeof(manifest), "%s%sCargo.toml", out, out[0] ? "/" : "");
        if (n > 0 && (size_t)n < sizeof(manifest) &&
            cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, manifest)) {
            return true;
        }
        if (!slash) {
            return false;
        }
    }
}

/* The module root of the crate target holding source_rel in the package at
 * crate_dir: the package's first directory on the way down (src/ for the
 * library and binaries, tests/, benches/, examples/), or crate_dir itself
 * for a file directly in it (build.rs, a crate root: *is_root = true). */
static bool rust_module_root(const char *source_rel, const char *crate_dir, char *out, size_t outsz,
                             bool *is_root) {
    size_t dl = strlen(crate_dir);
    const char *slash = strchr(source_rel + (dl ? dl + SKIP_ONE : 0), '/');
    size_t n = slash ? (size_t)(slash - source_rel) : dl;
    if (n >= outsz) {
        return false;
    }
    memcpy(out, source_rel, n);
    out[n] = '\0';
    *is_root = !slash;
    return true;
}

/* root/rel, or rel when root is the repository root (""). */
static bool rust_join(char *out, size_t outsz, const char *root, const char *rel) {
    int n = snprintf(out, outsz, "%s%s%s", root, root[0] ? "/" : "", rel);
    return n > 0 && (size_t)n < outsz;
}

/* The module path of the Rust file at path inside root, '/'-joined:
 * root/a/b.rs and root/a/b/mod.rs are "a/b", root/lib.rs and root/main.rs
 * are "". False when path is no .rs file under root. */
static bool rust_file_module(const char *path, const char *root, char *out, size_t outsz) {
    size_t rl = strlen(root);
    if (!path || (rl && (strncmp(path, root, rl) != 0 || path[rl] != '/'))) {
        return false;
    }
    const char *rel = path + (rl ? rl + SKIP_ONE : 0);
    size_t n = strlen(rel);
    if (n <= RUST_RS_EXT_LEN || strcmp(rel + n - RUST_RS_EXT_LEN, ".rs") != 0 ||
        n - RUST_RS_EXT_LEN >= outsz) {
        return false;
    }
    n -= RUST_RS_EXT_LEN;
    memcpy(out, rel, n);
    out[n] = '\0';
    if (strcmp(out, "lib") == 0 || strcmp(out, "main") == 0 || strcmp(out, "mod") == 0) {
        out[0] = '\0';
    } else if (n > RUST_MOD_TAIL_LEN && strcmp(out + n - RUST_MOD_TAIL_LEN, "/mod") == 0) {
        out[n - RUST_MOD_TAIL_LEN] = '\0';
    }
    return true;
}

/* The module root of the workspace member whose crate name is `name` (a
 * Cargo package name spells '_' as '-' too). False when no member of that
 * name has a Rust library root in the graph. */
static bool rust_member_root(const cbm_pipeline_ctx_t *ctx, const char *name, char *out,
                             size_t outsz) {
    CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (!pkgmap) {
        return false;
    }
    const char *qn = (const char *)cbm_ht_get(pkgmap, name);
    char dashed[CBM_SZ_256];
    int dn = qn || !strchr(name, '_') ? -1 : snprintf(dashed, sizeof(dashed), "%s", name);
    if (dn > 0 && (size_t)dn < sizeof(dashed)) {
        for (char *c = dashed; *c; c++) {
            *c = *c == '_' ? '-' : *c;
        }
        qn = (const char *)cbm_ht_get(pkgmap, dashed);
    }
    const cbm_gbuf_node_t *lib = qn ? cbm_gbuf_find_by_qn(ctx->gbuf, qn) : NULL;
    const char *fp = lib ? lib->file_path : NULL;
    const char *slash = fp ? strrchr(fp, '/') : NULL;
    if (!slash || !ends_with(fp, ".rs") || (size_t)(slash - fp) >= outsz) {
        return false;
    }
    memcpy(out, fp, (size_t)(slash - fp));
    out[slash - fp] = '\0';
    return true;
}

/* Whether `name` is a child module of the module at root/own: a file
 * root/own/name.rs or root/own/name/mod.rs is indexed. */
static bool rust_child_module(const cbm_pipeline_ctx_t *ctx, const char *root, const char *own,
                              const char *name) {
    static const char *const tails[] = {".rs", "/mod.rs"};
    char dir[PKGMAP_PATH_BUF];
    if (!rust_join(dir, sizeof(dir), root, own)) {
        return false;
    }
    for (size_t i = 0; i < sizeof(tails) / sizeof(tails[0]); i++) {
        char rel[PKGMAP_PATH_BUF];
        int n = snprintf(rel, sizeof(rel), "%s%s%s%s", dir, dir[0] ? "/" : "", name, tails[i]);
        if (n > 0 && (size_t)n < sizeof(rel) &&
            cbm_pipeline_file_node(ctx->gbuf, ctx->project_name, rel)) {
            return true;
        }
    }
    return false;
}

/* Append the segments seg[from..n) to u->path and record each one with the
 * module path above it. False when nothing is named. */
static bool rust_use_finish(rust_use_t *u, int from) {
    if (!u->p.glob && from >= u->p.n) {
        return false; /* `use super;`, `use crate::{self}`: no item */
    }
    size_t len = strlen(u->path);
    int nseg = len ? SKIP_ONE : 0;
    for (size_t i = 0; i < len; i++) {
        nseg += u->path[i] == '/';
    }
    rust_cand_t seen[RUST_USE_MAX_SEGS];
    int nseen = 0;
    for (int i = from; i < u->p.n; i++) {
        seen[nseen++] = (rust_cand_t){u->p.seg[i], len, nseg++};
        int n = snprintf(u->path + len, sizeof(u->path) - len, "%s%s", len ? "/" : "", u->p.seg[i]);
        if (n < 0 || (size_t)n >= sizeof(u->path) - len) {
            return false;
        }
        len += (size_t)n;
    }
    u->has_leaf = !u->p.glob;
    u->ncands = 0;
    for (int i = nseen - SKIP_ONE; i >= 0 && u->ncands < RUST_USE_CANDS; i--) {
        u->cands[u->ncands++] = seen[i];
    }
    return true;
}

/* Classify one Rust import of source_rel and, for SCOPED, fill *u. */
static rust_use_kind_t rust_use_scope(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                      const char *module_path, rust_use_t *u) {
    char crate_dir[PKGMAP_PATH_BUF];
    char own[PKGMAP_PATH_BUF] = "";
    bool is_root = false;
    if (!source_rel || !rust_path_split(module_path, &u->p) ||
        !rust_crate_dir(ctx, source_rel, crate_dir, sizeof(crate_dir)) ||
        !rust_module_root(source_rel, crate_dir, u->root, sizeof(u->root), &is_root) ||
        (!is_root && !rust_file_module(source_rel, u->root, own, sizeof(own)))) {
        return RUST_USE_UNSCOPED;
    }
    u->path[0] = '\0';
    u->ncands = 0;
    const char *head = u->p.seg[0];
    int from = SKIP_ONE;
    if (!u->p.global && strcmp(head, "crate") == 0) {
        /* the crate root: path starts empty */
    } else if (!u->p.global && strcmp(head, "self") == 0) {
        snprintf(u->path, sizeof(u->path), "%s", own);
    } else if (!u->p.global && strcmp(head, "super") == 0) {
        snprintf(u->path, sizeof(u->path), "%s", own);
        for (from = 0; from < u->p.n && strcmp(u->p.seg[from], "super") == 0; from++) {
            if (!u->path[0]) {
                return RUST_USE_NO_TARGET; /* above the crate root */
            }
            char *up = strrchr(u->path, '/');
            *(up ? up : u->path) = '\0';
        }
    } else if (!u->p.global && rust_child_module(ctx, u->root, own, head)) {
        snprintf(u->path, sizeof(u->path), "%s", own);
        from = 0;
    } else if (!rust_member_root(ctx, head, u->root, sizeof(u->root))) {
        return RUST_USE_NO_TARGET; /* std, core, a dependency */
    }
    return rust_use_finish(u, from) ? RUST_USE_SCOPED : RUST_USE_NO_TARGET;
}

int cbm_pipeline_rust_project_import_names(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                           const CBMImportArray *imports, const char **out,
                                           int cap) {
    int n = 0;
    for (int i = 0; imports && i < imports->count && n < cap; i++) {
        const CBMImport *imp = &imports->items[i];
        rust_use_t use;
        if (imp->local_name && imp->module_path && strcmp(imp->local_name, "*") != 0 &&
            rust_use_scope(ctx, source_rel, imp->module_path, &use) == RUST_USE_SCOPED) {
            out[n++] = imp->local_name;
        }
    }
    return n;
}

/* How well a definition in the module cand_mod fits the module path
 * want[0..want_len): leading segments in common, and segments it adds. */
static void rust_module_fit(const char *cand_mod, const char *want, size_t want_len, int *common,
                            int *extra) {
    *common = 0;
    *extra = 0;
    const char *a = cand_mod;
    size_t bi = 0;
    bool diverged = false;
    while (*a) {
        size_t al = strcspn(a, "/");
        size_t bl = 0;
        while (bi + bl < want_len && want[bi + bl] != '/') {
            bl++;
        }
        if (!diverged && bi < want_len && al == bl && strncmp(a, want + bi, al) == 0) {
            (*common)++;
            bi += bl + (bi + bl < want_len ? SKIP_ONE : 0);
        } else {
            diverged = true;
            (*extra)++;
        }
        a += al + (a[al] ? SKIP_ONE : 0);
    }
}

typedef struct {
    const cbm_gbuf_node_t *node;
    int extra; /* module segments below the named module */
    bool tied; /* another definition of the name fits with the same extra */
} rust_pick_t;

/* The definition named c->name inside the module subtree the path names above
 * it (the module itself or a submodule that re-exports through it): fewest
 * extra segments, then smallest QN; `tied` reports a second definition at
 * the same depth. type_only: a segment before the last names a module or a
 * type, never a function. */
static rust_pick_t rust_use_pick(const cbm_pipeline_ctx_t *ctx, const char *source_file_qn,
                                 const rust_use_t *u, const rust_cand_t *c, bool type_only) {
    rust_pick_t best = {NULL, 0, false};
    const cbm_gbuf_node_t **hits = NULL;
    int n = 0;
    if (cbm_gbuf_find_by_name(ctx->gbuf, c->name, &hits, &n) != 0 || !hits) {
        return best;
    }
    for (int i = 0; i < n; i++) {
        const cbm_gbuf_node_t *cand = hits[i];
        char cand_mod[PKGMAP_PATH_BUF];
        /* A `use` names an item of a module; a method is reached through its
         * type and is never a candidate. Without this a method of the name
         * in the module's own file beat the function: `Project::process`
         * sorts before `process`, and a `Budget::unconstrained` in `mod.rs`
         * sits one level above the submodule's `fn unconstrained`. */
        if (!cand || !cand->qualified_name || !import_targetable_label(cand->label) ||
            strcmp(cand->label, "Method") == 0 ||
            (type_only && !cbm_label_is_type_like(cand->label)) ||
            cbm_node_props_generated(cand->properties_json) ||
            (source_file_qn && strcmp(cand->qualified_name, source_file_qn) == 0) ||
            !rust_file_module(cand->file_path, u->root, cand_mod, sizeof(cand_mod))) {
            continue;
        }
        int common = 0;
        int extra = 0;
        rust_module_fit(cand_mod, u->path, c->mod_len, &common, &extra);
        if (common != c->nmod) {
            continue;
        }
        if (!best.node || extra < best.extra) {
            best = (rust_pick_t){cand, extra, false};
        } else if (extra == best.extra) {
            best.tied = true;
            if (strcmp(cand->qualified_name, best.node->qualified_name) < 0) {
                best.node = cand;
            }
        }
    }
    return best;
}

/* Resolve a SCOPED Rust import inside u->root, never outside it: the item at
 * its module, else the module the full path names (`use crate::a::b;`, a
 * glob), else the item re-exported from a submodule of its module, else the
 * type an associated item or enum variant belongs to. Nothing else: an item
 * the crate re-exports from another crate is no item of this crate.
 *
 * A submodule item is taken only when it is the one definition of the name at
 * its depth. Which of two the module re-exports is written in its `pub use`
 * lines. For a function they were read before this is asked (rust_reexport);
 * for any other item they are not: `sync::Semaphore` can be
 * `sync/semaphore.rs`'s while the smallest QN names a private type of that
 * name in `sync/batch_semaphore.rs`. Two candidates are no target. */
static const cbm_gbuf_node_t *rust_use_resolve(const cbm_pipeline_ctx_t *ctx,
                                               const char *source_rel, const char *source_file_qn,
                                               const rust_use_t *u) {
    rust_pick_t leaf = {NULL, 0, false};
    if (u->has_leaf) {
        leaf = rust_use_pick(ctx, source_file_qn, u, &u->cands[0], false);
        if (leaf.node && leaf.extra == 0) {
            return leaf.node;
        }
        if (leaf.tied) {
            leaf.node = NULL;
        }
    }
    char work[PKGMAP_PATH_BUF];
    if (u->path[0] && rust_join(work, sizeof(work), u->root, u->path)) {
        const cbm_gbuf_node_t *mod = resolve_module_prefixes(ctx, source_rel, source_file_qn, work,
                                                             strlen(work), true, false);
        if (mod) {
            return mod;
        }
    }
    if (leaf.node) {
        return leaf.node;
    }
    for (int i = u->has_leaf ? SKIP_ONE : 0; i < u->ncands; i++) {
        rust_pick_t owner = rust_use_pick(ctx, source_file_qn, u, &u->cands[i], true);
        if (owner.node) {
            return owner.node;
        }
    }
    return NULL;
}

const cbm_gbuf_node_t *cbm_pipeline_resolve_rust_type_import(const cbm_pipeline_ctx_t *ctx,
                                                             const char *source_rel,
                                                             const char *path) {
    rust_use_t use;
    if (rust_use_scope(ctx, source_rel, path, &use) != RUST_USE_SCOPED || !use.has_leaf ||
        use.ncands == 0) {
        return NULL;
    }
    /* Field types require the named item in its exact module. */
    rust_pick_t pick = rust_use_pick(ctx, NULL, &use, &use.cands[0], true);
    return pick.extra == 0 && !pick.tied ? pick.node : NULL;
}

/* Match a local HTML stylesheet URL by its full path relative to the page.
 * A URL starting with one slash can also name a file at the repository root. */
static bool html_stylesheet_decides(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                    const char *spec, const cbm_gbuf_node_t **out) {
    bool root_relative = spec[0] == '/';
    if ((root_relative && spec[SKIP_ONE] == '/') || spec[strcspn(spec, "/:?#")] == ':') {
        return false;
    }
    const char *relative = root_relative ? spec + SKIP_ONE : spec;
    char path[PKGMAP_PATH_BUF];
    size_t len = strcspn(relative, "?#");
    if (len >= sizeof(path)) {
        return false;
    }
    memcpy(path, relative, len);
    path[len] = '\0';
    if (!cbm_stem_is_style(cbm_language_for_filename(path_basename(path)))) {
        return false;
    }

    char root_path[PKGMAP_PATH_BUF];
    *out = NULL;
    if (root_relative && !cbm_repo_rel_join("", path, root_path, sizeof(root_path))) {
        return true;
    }
    char candidate[PKGMAP_PATH_BUF];
    const char *local = root_relative ? root_path : path;
    if (join_source_dir(source_rel, local, candidate, sizeof(candidate))) {
        *out = style_module_at(ctx, candidate);
    }
    if (!*out && root_relative) {
        *out = style_module_at(ctx, root_path);
    }
    return true;
}

/* Strategy 1: an existing named node at the module QN decides the import.
 * Go/Java packages can resolve directly to a Folder; only Strategy 4 filters
 * Folders when retrying with a truncated path (#767). */
static bool direct_module_path_decides(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                       const char *source_file_qn, const CBMImport *imp,
                                       CBMLanguage src_lang, bool php_only,
                                       const cbm_gbuf_node_t **out) {
    if (imp->kind == CBM_IMPORT_KIND_HTML_URL &&
        html_stylesheet_decides(ctx, source_rel, imp->module_path, out)) {
        return true;
    }

    char *target_qn = cbm_pipeline_resolve_module(ctx, source_rel, imp->module_path);
    /* An import names its target: never a node only typed rules reach. */
    const cbm_gbuf_node_t *target = cbm_gbuf_find_named_by_qn(ctx->gbuf, target_qn);
    free(target_qn);
    if (!target || (php_only && !node_in_php_file(target))) {
        return false;
    }

    /* A plain QN can name a stylesheet after its sibling script was removed.
     * ES tree paths must name that stylesheet explicitly to bind to it. */
    const char *file = file_module_path(target);
    if (!php_only && es_module_importer(src_lang) && file &&
        cbm_stem_is_style(cbm_language_for_filename(path_leaf(file)))) {
        char path[CBM_PATH_ALIAS_RESULT_MAX];
        if (es_specifier_kind(ctx, source_rel, imp->module_path, path, sizeof(path)) ==
            ES_SPECIFIER_TREE_PATH) {
            size_t len = (size_t)(undecorated_path_end(path) - path);
            *out = strncmp(path, file, len) == 0 && file[len] == '\0'
                       ? target
                       : resolve_es_tree_file(ctx, source_rel, source_file_qn, imp, path);
            return true;
        }
    }
    *out = prefer_import_member(ctx, imp, target, php_only);
    return true;
}

/* A Rust `use` of a function through another module's `use` item: true when
 * those items decide it, with the function in *out, or NULL when they close
 * the path (rust_scope.h). */
static bool rust_reexport_decides(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                  const CBMImport *imp, const cbm_gbuf_node_t **out) {
    char path[PKGMAP_PATH_BUF];
    if (!ctx->rust_scope || !rust_path_text(imp->module_path, path, sizeof(path))) {
        return false;
    }
    return cbm_rust_scope_import(ctx->rust_scope, ctx->gbuf, source_rel, imp->local_name, path,
                                 out) != CBM_RUST_USE_NONE;
}

/* Language-generic strategies retain their ordering. PHP name imports with
 * no namespace information (and global uses) restrict candidates before any
 * winner is selected, so a non-PHP collision cannot hide a later PHP hit.
 * src_lang is the importing file's language; it gates the name-guess
 * fallbacks (#1934). */
static const cbm_gbuf_node_t *resolve_import_after_path(
    const cbm_pipeline_ctx_t *ctx, const char *source_rel, const char *source_file_qn,
    const CBMImport *imp, CBMHashTable *namespace_map, CBMLanguage src_lang, bool php_only,
    CBMLanguage language, const cbm_scala_index_t *scala_index);

static const cbm_gbuf_node_t *resolve_import_strategies(
    const cbm_pipeline_ctx_t *ctx, const char *source_rel, const char *source_file_qn,
    const CBMImport *imp, CBMHashTable *namespace_map, CBMLanguage src_lang, bool php_only,
    CBMLanguage language, const cbm_scala_index_t *scala_index) {
    /* Strategy 0: a language whose imports name files by path (include_path.h):
     * the path rule decides the target. When it does not, the strategies below
     * propose one, and only a node of the named file is taken (they join a
     * path's segments with dots: `a.b.mk` would reach a/b.mk). */
    const cbm_gbuf_node_t *by_path = NULL;
    if (cbm_include_path_decides(ctx, source_rel, src_lang, imp, &by_path)) {
        return by_path;
    }
    if (src_lang == CBM_LANG_RUST && rust_reexport_decides(ctx, source_rel, imp, &by_path)) {
        return by_path;
    }
    const cbm_gbuf_node_t *t = NULL;
    if (!direct_module_path_decides(ctx, source_rel, source_file_qn, imp, src_lang, php_only, &t)) {
        t = resolve_import_after_path(ctx, source_rel, source_file_qn, imp, namespace_map, src_lang,
                                      php_only, language, scala_index);
    }
    return cbm_include_path_accepts(ctx, source_rel, src_lang, imp, t) ? t : NULL;
}

/* The first file of a namespace, by path, that is not the importing one: what
 * an import of the whole package stands for. `list` is the namespace map's
 * value, a '\n'-delimited list of __file__ QNs. */
static const cbm_gbuf_node_t *first_namespace_file(const cbm_gbuf_t *gbuf, const char *list,
                                                   const char *source_file_qn, bool php_only) {
    for (const char *seg = list; seg && *seg;) {
        const char *eol = strchr(seg, '\n');
        size_t len = eol ? (size_t)(eol - seg) : strlen(seg);
        char qbuf[1024];
        if (len > 0 && len < sizeof(qbuf)) {
            memcpy(qbuf, seg, len);
            qbuf[len] = '\0';
            const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gbuf, qbuf);
            if (n && (!php_only || node_in_php_file(n)) &&
                (!source_file_qn || strcmp(n->qualified_name, source_file_qn) != 0) &&
                !declaring_file_is_scala(n)) {
                return n;
            }
        }
        seg = eol ? eol + 1 : NULL;
    }
    return NULL;
}

bool cbm_import_names_declaration(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN;
}

/* The file that declares the top-level name `key` ("pkg.Name"): of several the
 * one nearest the importer (most leading directories shared), then the first
 * by path. */
static const cbm_gbuf_node_t *declaring_file(const cbm_scala_index_t *index, const char *source_rel,
                                             const char *key) {
    const cbm_gbuf_node_t *best = NULL;
    int best_shared = 0;
    const declaring_file_t *d =
        index && index->declaring ? cbm_ht_get(index->declaring, key) : NULL;
    for (; d; d = d->next) {
        int shared = import_shared_dirs(source_rel, d->file->file_path);
        if (!best || shared > best_shared ||
            (shared == best_shared && strcmp(d->file->file_path, best->file_path) < 0)) {
            best = d->file;
            best_shared = shared;
        }
    }
    return best;
}

/* An import into a package that no JVM file declares but a .proto generates
 * into (capture_java_package): `rest` is what follows the package. The file
 * with the message of a name in it (`Order`, `OuterProto.Order`); for any other
 * generated name the one .proto of the package; for `package.*` the nearest. */
static const cbm_gbuf_node_t *generated_import(const cbm_scala_index_t *index,
                                               const char *source_rel, const char *package,
                                               const char *rest) {
    char key[PKGMAP_PATH_BUF];
    int n = snprintf(key, sizeof(key), ":%s", package);
    const declaring_file_t *protos = index && index->declaring && n < (int)sizeof(key)
                                         ? cbm_ht_get(index->declaring, key)
                                         : NULL;
    const cbm_gbuf_node_t *nearest = protos ? declaring_file(index, source_rel, key) : NULL;
    for (const char *name = protos ? rest : NULL; name && *name; name = strchr(name, '.')) {
        name += *name == '.';
        n = snprintf(key, sizeof(key), "%s.%.*s", package, (int)strcspn(name, "."), name);
        const cbm_gbuf_node_t *file =
            n < (int)sizeof(key) ? declaring_file(index, source_rel, key) : NULL;
        if (file) {
            return file;
        }
    }
    return nearest && protos->next && *rest ? NULL : nearest;
}

/* A Java or Kotlin import names a declaration by its package, not by a path:
 * the target is the file that declares it, whatever the file is called. A
 * nested type or a member (`pkg.Type.member`) stands in the file of its type,
 * and `pkg.*` for the package. A name its package does not declare (generated
 * by a build) and a package no file of the project declares (a library's) have
 * no target: the project's same-named definitions are others. */
static const cbm_gbuf_node_t *resolve_declared_import(
    const cbm_pipeline_ctx_t *ctx, const char *source_rel, const char *source_file_qn,
    const CBMImport *imp, const CBMHashTable *namespace_map, const cbm_scala_index_t *index) {
    char path[PKGMAP_PATH_BUF];
    const char *alias = strstr(imp->module_path, " as "); /* Kotlin's `pkg.Name as Other` */
    size_t len = alias ? (size_t)(alias - imp->module_path) : strlen(imp->module_path);
    if (len >= sizeof(path)) {
        return NULL;
    }
    memcpy(path, imp->module_path, len);
    path[len] = '\0';
    bool whole = imp->local_name && strcmp(imp->local_name, "*") == 0;
    if (len > PAIR_LEN && strcmp(path + len - PAIR_LEN, ".*") == 0) {
        path[len - PAIR_LEN] = '\0';
        whole = true;
    }
    const char *files = cbm_ht_get(namespace_map, path);
    if (whole && files) {
        return first_namespace_file(ctx->gbuf, files, source_file_qn, false);
    }
    const cbm_gbuf_node_t *generated = whole ? generated_import(index, source_rel, path, "") : NULL;
    const size_t end = strlen(path);
    char full[PKGMAP_PATH_BUF];
    memcpy(full, path, end + SKIP_ONE);
    while (!generated && !cbm_ht_has(namespace_map, path)) {
        const cbm_gbuf_node_t *file = declaring_file(index, source_rel, path);
        if (file) {
            bool self = source_file_qn && strcmp(file->qualified_name, source_file_qn) == 0;
            return self ? NULL : file;
        }
        char *dot = strrchr(path, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
        if (!cbm_ht_has(namespace_map, path)) {
            generated = generated_import(index, source_rel, path, full + strlen(path) + SKIP_ONE);
        }
    }
    return generated;
}

static const cbm_gbuf_node_t *resolve_import_after_path(
    const cbm_pipeline_ctx_t *ctx, const char *source_rel, const char *source_file_qn,
    const CBMImport *imp, CBMHashTable *namespace_map, CBMLanguage src_lang, bool php_only,
    CBMLanguage language, const cbm_scala_index_t *scala_index) {
    if (namespace_map && cbm_import_names_declaration(src_lang)) {
        return resolve_declared_import(ctx, source_rel, source_file_qn, imp, namespace_map,
                                       scala_index);
    }

    /* Rust: a `use` path names an item of one crate, never a same-named
     * definition of another crate (see rust_use_scope). */
    if (src_lang == CBM_LANG_RUST && !php_only) {
        rust_use_t ru;
        switch (rust_use_scope(ctx, source_rel, imp->module_path, &ru)) {
        case RUST_USE_NO_TARGET:
            return NULL;
        case RUST_USE_SCOPED:
            return rust_use_resolve(ctx, source_rel, source_file_qn, &ru);
        case RUST_USE_UNSCOPED:
            break;
        }
    }

    /* ECMAScript: a specifier that names one file of the tree, or a module
     * outside it, has one right target, which Strategy 1 has just missed. The
     * name-guess fallbacks below would bind it to an unrelated definition
     * (`./App.vue` absent -> a test's App, `ws` -> the ws.ts beside the
     * importer, `node:assert/strict` -> a spec's assert), so such an import
     * stays unbound, as a Go import does (#1934). */
    if (!php_only && es_module_importer(src_lang)) {
        char path[CBM_PATH_ALIAS_RESULT_MAX];
        switch (es_specifier_kind(ctx, source_rel, imp->module_path, path, sizeof(path))) {
        case ES_SPECIFIER_EXTERNAL:
            return NULL;
        case ES_SPECIFIER_TREE_PATH:
            return resolve_es_tree_file(ctx, source_rel, source_file_qn, imp, path);
        case ES_SPECIFIER_OTHER:
            break;
        }
    }

    /* Name-guess fallbacks below (Strategy 1b sibling-file, Strategy 3
     * symbol-name) are gated per importing-file language — see
     * cbm_import_symbol_fallback_allowed (#1934). */
    const bool symbol_fallback_allowed = cbm_import_symbol_fallback_allowed(src_lang);

    /* Strategy 1b: sibling-file resolution for build/markup grammars whose
     * import string is a sibling filename or directory (SCSS partials, Just/
     * BitBake/func includes, Meson subdir, Pony use). Its label filter admits
     * symbols too, so for Go it re-creates the Strategy-3 bug one directory
     * closer (`os/exec` → a same-package exec() method) — gated the same. */
    if (symbol_fallback_allowed) {
        const cbm_gbuf_node_t *sib =
            resolve_sibling_file(ctx, source_rel, source_file_qn, imp->module_path, php_only);
        if (sib) {
            return sib;
        }
    }

    /* Strategy 1c: relative non-module files can have a File QN that does not
     * match the module QN above. Resolve the exact file after module and
     * sibling lookup. */
    const cbm_gbuf_node_t *rel_file =
        resolve_relative_file(ctx, source_rel, imp->module_path, php_only);
    if (rel_file) {
        return rel_file;
    }

    if (language == CBM_LANG_SCALA) {
        return resolve_scala_namespace_import(ctx, source_file_qn, imp, namespace_map, scala_index);
    }

    /* Strategy 2: namespace map.  `using App.Utils`, `import com.example.Foo`,
     * `use App\Utils\Helper` name a NAMESPACE (or a member of it) that the
     * path-based QN cannot express.  Try the full module path and progressively
     * shorter prefixes (dropping the trailing member segment) so both a bare
     * namespace import and a member import resolve to the declaring file. */
    if (namespace_map) {
        /* Normalize separators to '.' for namespace keys (PHP uses '\\').
         * Strip decorations first so `com.example.Util as U`, `crate::ops::*`
         * and `App\Utils\{A, B}` reduce to a clean dotted path. */
        char norm[1024];
        snprintf(norm, sizeof(norm), "%s", imp->module_path);
        char *brace = strchr(norm, '{');
        if (brace) {
            *brace = '\0'; /* drop the group; the prefix is the namespace */
        }
        char *as = strstr(norm, " as ");
        if (as) {
            *as = '\0';
        }
        for (char *p = norm; *p; p++) {
            if (*p == '\\' || *p == ':' || *p == '/') {
                *p = '.';
            }
        }
        /* Strip trailing glob/separator noise. */
        size_t nl = strlen(norm);
        while (nl > 0 && (norm[nl - 1] == '*' || norm[nl - 1] == '.' || norm[nl - 1] == ' ')) {
            norm[--nl] = '\0';
        }
        /* Collapse any "::"-induced empty segments ("a..b" → "a.b"). */
        for (;;) {
            char *dd = strstr(norm, "..");
            if (!dd) {
                break;
            }
            memmove(dd, dd + 1, strlen(dd + 1) + 1);
        }
        for (;;) {
            const cbm_gbuf_node_t *n = first_namespace_file(
                ctx->gbuf, cbm_ht_get(namespace_map, norm), source_file_qn, php_only);
            if (n) {
                return n;
            }
            char *dot = strrchr(norm, '.');
            if (!dot) {
                break;
            }
            *dot = '\0';
        }
    }

    /* Strategy 3: symbol-name fallback.  Derive a representative imported
     * symbol (handling alias / glob / grouped forms) and match it against an
     * in-graph definition of the same simple name in another file
     * (Rust `helper`, Java `Util`, Kotlin grouped, ...).
     * Gated per importing-file language, like Strategy 1b above (#1934). */
    char symbuf[256];
    /* Prefer the clean candidate from the module path; the local_name may be an
     * alias (Rust `as h`, Kotlin `as U`) that names no real symbol. */
    const char *seg = import_candidate_symbol(imp->module_path, symbuf, sizeof(symbuf));
    if (!seg && imp->local_name && imp->local_name[0] && strcmp(imp->local_name, "*") != 0) {
        seg = imp->local_name;
    }
    /* Build the candidate symbol list: the derived symbol plus, when the import
     * is a dotted member path like `com.example.Config.DEFAULT`, the enclosing
     * type segments (`Config`).  This resolves object/class-member imports to
     * the declaring type when the leaf member isn't an importable node. */
    const char *cands[8];
    int ncands = 0;
    if (seg && seg[0] && strcmp(seg, "*") != 0) {
        cands[ncands++] = seg;
    }
    {
        /* Strip decorations, normalize separators to '.', and collect the
         * trailing path segments (last first) as fallback candidates. */
        char mp[1024];
        snprintf(mp, sizeof(mp), "%s", imp->module_path);
        char *br = strchr(mp, '{');
        if (br) {
            *br = '\0';
        }
        char *as3 = strstr(mp, " as ");
        if (as3) {
            *as3 = '\0';
        }
        for (char *p = mp; *p; p++) {
            if (*p == '\\' || *p == ':' || *p == '/') {
                *p = '.';
            }
        }
        /* Walk segments from the end. */
        char *end = mp + strlen(mp);
        while (end > mp && ncands < 8) {
            char *dot = NULL;
            for (char *p = end - 1; p >= mp; p--) {
                if (*p == '.') {
                    dot = p;
                    break;
                }
            }
            const char *s = dot ? dot + 1 : mp;
            if (s[0] && strcmp(s, "*") != 0) {
                bool dup = false;
                for (int k = 0; k < ncands; k++) {
                    if (strcmp(cands[k], s) == 0) {
                        dup = true;
                        break;
                    }
                }
                if (!dup) {
                    cands[ncands++] = s;
                }
            }
            if (!dot) {
                break;
            }
            *dot = '\0';
            end = dot;
        }
        /* #2127: a Python import whose module is not in the project (stdlib /
         * third party) may only fall back to a hit that spells its chain. */
        const bool py_external =
            symbol_fallback_allowed && src_lang == CBM_LANG_PYTHON &&
            !python_import_module_in_project(ctx, source_rel, imp->module_path);
        for (int ci = 0; symbol_fallback_allowed && ci < ncands; ci++) {
            const cbm_gbuf_node_t **hits = NULL;
            int n = 0;
            if (cbm_gbuf_find_by_name(ctx->gbuf, cands[ci], &hits, &n) == 0 && hits) {
                /* Deterministic winner: hits[] is in node-registration order,
                 * which under parallel extraction varies run to run — taking
                 * the FIRST targetable hit made the same import resolve to
                 * different same-named nodes across runs (xfs: 360 flickering
                 * IMPORTS diff lines between two MT runs). Pick the candidate
                 * with the lexicographically smallest qualified name instead:
                 * stable, content-derived, identical for ST and MT. */
                const cbm_gbuf_node_t *best = NULL;
                for (int i = 0; i < n; i++) {
                    const cbm_gbuf_node_t *cand = hits[i];
                    if (!cand || (php_only && !node_in_php_file(cand)) ||
                        !import_targetable_label(cand->label)) {
                        continue;
                    }
                    /* A VB6 import is `Implements IFoo`: it names a class,
                     * never a same-named property or procedure (an
                     * `Implements EncoderFallback` took a same-named Method,
                     * and the parallel route's INHERITS, which follows the
                     * import, was lost; #2564). */
                    if (language == CBM_LANG_VB6 && !cbm_label_is_type_like(cand->label)) {
                        continue;
                    }
                    /* Julia: `using MLUtils: mapobs` names a module's member. A
                     * function that spells the module (`function
                     * MLUtils.getobs(...)`, which adds to a package) holds none. */
                    if (language == CBM_LANG_JULIA && ci > 0 && cand->label &&
                        strcmp(cand->label, "Function") == 0) {
                        continue;
                    }
                    /* A file does not import its own names: `from alembic.command
                     * import upgrade` beside a `def upgrade`. */
                    if (language == CBM_LANG_PYTHON && source_rel && cand->file_path &&
                        strcmp(cand->file_path, source_rel) == 0) {
                        continue;
                    }
                    /* A Python def-local (#1548) is no importable name. */
                    if (import_candidate_is_python_local(ctx->gbuf, cand)) {
                        continue;
                    }
                    /* Nor is a generated member (a Java record's implicit
                     * accessor, an instance method no import can name). It is
                     * registered by qualified name only, and a package segment
                     * that merely spells it (`javax.crypto.spec` -> spec())
                     * must not bind the import -- or every use of the
                     * imported name -- to it. */
                    if (cbm_node_props_generated(cand->properties_json)) {
                        continue;
                    }
                    if (source_file_qn && cand->qualified_name &&
                        strcmp(cand->qualified_name, source_file_qn) == 0) {
                        continue; /* self */
                    }
                    if (py_external && python_external_hit_rejected(imp, cands[ci], ci > 0, cand)) {
                        continue; /* #2127: not the external module's symbol */
                    }
                    if (!best || import_hit_before(language, source_rel, cand, best)) {
                        best = cand;
                    }
                }
                if (best) {
                    return best;
                }
            }
        }
    }

    /* Strategy 4: crate-relative module path → File/Module node.  Rust glob
     * `use crate::ops::*` names a module, not a symbol; strip the glob and the
     * `crate::`/`self::`/`super::` prefix, convert `::`→`/`, then resolve the
     * remaining path (and successive prefixes) to a Module/File node. */
    {
        char mp[1024];
        snprintf(mp, sizeof(mp), "%s", imp->module_path);
        char *brace = strchr(mp, '{');
        if (brace) {
            *brace = '\0';
        }
        char *as2 = strstr(mp, " as ");
        if (as2) {
            *as2 = '\0';
        }
        /* Convert "::" → "/" (drop the doubled colon cleanly). */
        char clean[1024] = ""; /* first byte defined even on the zero-write path */
        size_t ci = 0;
        for (const char *p = mp; *p && ci + 1 < sizeof(clean); p++) {
            if (*p == ':') {
                if (ci > 0 && clean[ci - 1] == '/') {
                    continue; /* collapse "::" → single "/" */
                }
                clean[ci++] = '/';
            } else if (*p == '*' || *p == ' ') {
                continue;
            } else {
                clean[ci++] = *p;
            }
        }
        clean[ci] = '\0';
        /* Drop trailing slashes. */
        while (ci > 0 && clean[ci - 1] == '/') {
            clean[--ci] = '\0';
        }
        /* Strip a leading crate-relative prefix. */
        const char *body = clean;
        static const char *prefixes[] = {"crate/", "self/", "super/", NULL};
        for (const char **pf = prefixes; *pf; pf++) {
            size_t pl = strlen(*pf);
            if (strncmp(body, *pf, pl) == 0) {
                body += pl;
                break;
            }
        }
        if (body[0]) {
            char work[1024];
            snprintf(work, sizeof(work), "%s", body);
            return resolve_module_prefixes(ctx, source_rel, source_file_qn, work, 0, false,
                                           php_only);
        }
    }

    return NULL;
}

/* ── PHP `use` of a namespaced name (#1186 follow-up) ─────────────── */

/* The shape of a PHP `use` import. The importing file is PHP and the path is
 * a name: identifier segments, joined by '\' when qualified. require/include
 * paths ("lib/x.php", 'a\b.php') contain '/', '.' or quotes: PHP_USE_NONE. */
typedef enum {
    PHP_USE_NONE = 0,   /* not a PHP `use` (other language, require/include) */
    PHP_USE_GLOBAL,     /* `use Closure;` names the global namespace */
    PHP_USE_NAMESPACED, /* `use A\B\C;` */
} php_use_shape_t;

enum { PHP_NON_ASCII_MIN = 0x80 }; /* PHP identifiers admit any byte >= 0x80 */

static bool php_ident_byte(unsigned char c) {
    return c == '_' || isalnum(c) || c >= PHP_NON_ASCII_MIN;
}

static php_use_shape_t php_use_shape(const char *source_rel, const CBMImport *imp) {
    if (!source_rel || cbm_language_for_filename(path_leaf(source_rel)) != CBM_LANG_PHP) {
        return PHP_USE_NONE;
    }
    const char *p = imp->module_path;
    if (p[0] == '\\') {
        p++;
    }
    if (!p[0]) {
        return PHP_USE_NONE;
    }
    bool qualified = false;
    for (; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if (c == '\\') {
            qualified = true;
        } else if (!php_ident_byte(c)) {
            return PHP_USE_NONE;
        }
    }
    return qualified ? PHP_USE_NAMESPACED : PHP_USE_GLOBAL;
}

/* The next usable file of a namespace-map bucket (a '\n'-delimited list of
 * __file__ QNs): a PHP File node that is not the importing file. Advances
 * *cursor past the entry. */
static const cbm_gbuf_node_t *php_bucket_next(const cbm_gbuf_t *gbuf, const char **cursor,
                                              const char *source_file_qn) {
    while (*cursor && **cursor) {
        const char *seg = *cursor;
        const char *eol = strchr(seg, '\n');
        size_t len = eol ? (size_t)(eol - seg) : strlen(seg);
        *cursor = eol ? eol + SKIP_ONE : NULL;
        char qbuf[CBM_SZ_1K];
        if (len == 0 || len >= sizeof(qbuf)) {
            continue;
        }
        memcpy(qbuf, seg, len);
        qbuf[len] = '\0';
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gbuf, qbuf);
        if (n && n->label && strcmp(n->label, "File") == 0 && node_in_php_file(n) &&
            (!source_file_qn || strcmp(n->qualified_name, source_file_qn) != 0)) {
            return n;
        }
    }
    return NULL;
}

/* The file of `bucket` that defines a symbol named `leaf`, or NULL. Exact:
 * the definition must live in that very file (same file_path). */
static const cbm_gbuf_node_t *php_bucket_declaring(const cbm_gbuf_t *gbuf, const char *bucket,
                                                   const char *source_file_qn, const char *leaf) {
    const cbm_gbuf_node_t **hits = NULL;
    int hit_count = 0;
    if (!bucket || cbm_gbuf_find_by_name(gbuf, leaf, &hits, &hit_count) != 0 || !hits) {
        return NULL;
    }
    const char *cursor = bucket;
    for (const cbm_gbuf_node_t *f = php_bucket_next(gbuf, &cursor, source_file_qn); f;
         f = php_bucket_next(gbuf, &cursor, source_file_qn)) {
        for (int i = 0; i < hit_count; i++) {
            const cbm_gbuf_node_t *h = hits[i];
            if (h && h->label && strcmp(h->label, "File") != 0 && h->file_path && f->file_path &&
                strcmp(h->file_path, f->file_path) == 0) {
                return f;
            }
        }
    }
    return NULL;
}

/* Resolve a PHP namespaced `use` that no psr-4 prefix covers, through the
 * namespaces project files DECLARE. `use A\B\C` names C in namespace A\B (or
 * the namespace A\B\C itself, as an alias): the target is the A\B file that
 * defines C, else a file declaring namespace A\B\C, else the first A\B file.
 * A namespace no project PHP file declares (Illuminate\, Spatie\, ...) is
 * outside the project: the import stays unresolved instead of binding by name
 * to a same-named project symbol, possibly in another language. */
static const cbm_gbuf_node_t *resolve_php_declared_use(const cbm_pipeline_ctx_t *ctx,
                                                       const char *source_file_qn,
                                                       const CBMImport *imp,
                                                       CBMHashTable *namespace_map) {
    const char *name = imp->module_path[0] == '\\' ? imp->module_path + SKIP_ONE : imp->module_path;
    char key[CBM_SZ_1K];
    if (strlen(name) >= sizeof(key)) {
        return NULL;
    }
    snprintf(key, sizeof(key), "%s", name);
    for (char *p = key; *p; p++) {
        if (*p == '\\') {
            *p = '.';
        }
    }
    const char *full_bucket = (const char *)cbm_ht_get(namespace_map, key);
    char *dot = strrchr(key, '.');
    *dot = '\0'; /* PHP_USE_NAMESPACED guarantees a separator */
    const char *parent_bucket = (const char *)cbm_ht_get(namespace_map, key);
    const char *leaf = dot + SKIP_ONE;

    const cbm_gbuf_node_t *hit =
        php_bucket_declaring(ctx->gbuf, parent_bucket, source_file_qn, leaf);
    if (!hit) {
        const char *cursor = full_bucket;
        hit = php_bucket_next(ctx->gbuf, &cursor, source_file_qn);
    }
    if (!hit) {
        const char *cursor = parent_bucket;
        hit = php_bucket_next(ctx->gbuf, &cursor, source_file_qn);
    }
    return hit;
}

const cbm_gbuf_node_t *cbm_pipeline_resolve_import_node(const cbm_pipeline_ctx_t *ctx,
                                                        const char *source_rel,
                                                        const char *source_file_qn,
                                                        CBMLanguage language, const CBMImport *imp,
                                                        CBMHashTable *namespace_map,
                                                        const cbm_scala_index_t *scala_index) {
    if (!ctx || !imp || !imp->module_path) {
        return NULL;
    }

    /* A tag-dialect .cfc looks like CFScript by filename. The import kind
     * identifies template paths before the header and symbol strategies. */
    if (imp->kind == CBM_IMPORT_KIND_TEMPLATE) {
        const cbm_gbuf_node_t *target = NULL;
        cbm_include_path_decides(ctx, source_rel, CBM_LANG_CFML, imp, &target);
        return target;
    }

    /* The importing file's language gates the strategies below. */
    const char *src_base = source_rel ? source_rel : "";
    for (const char *pb = src_base; *pb; pb++) {
        if (*pb == '/' || *pb == '\\') {
            src_base = pb + SKIP_ONE;
        }
    }
    CBMLanguage src_lang = cbm_language_for_filename(src_base);
    if (language == CBM_LANG_PERL) {
        src_lang = language; /* a script without a suffix is Perl by its first line */
    }
    if (src_lang == CBM_LANG_KUSTOMIZE) {
        return resolve_kustomize_entry(ctx, source_rel, imp->module_path);
    }

    /* Prefer exact header-file nodes for C/C++ includes so same-stem source or
     * module nodes do not steal the edge target. */
    const cbm_gbuf_node_t *header_target =
        resolve_header_include(ctx, source_rel, source_file_qn, imp->module_path);
    if (header_target) {
        return header_target;
    }
    if (is_c_family_source(source_rel)) {
        const cbm_gbuf_node_t *t =
            resolve_import_strategies(ctx, source_rel, source_file_qn, imp, namespace_map, src_lang,
                                      false, language, scala_index);
        return t && t->label && strcmp(t->label, "File") == 0 ? t : NULL;
    }

    /* PHP class imports covered by a composer psr-4 prefix name exactly one
     * file; when it is absent the import stays unresolved (#1186). */
    const cbm_gbuf_node_t *psr4_target = NULL;
    switch (resolve_php_psr4_class(ctx->gbuf, source_file_qn, imp, &psr4_target)) {
    case PSR4_RESOLVED:
        return psr4_target;
    case PSR4_UNRESOLVED:
        return NULL;
    case PSR4_NOT_APPLICABLE:
        break;
    }

    const php_use_shape_t php_use = php_use_shape(source_rel, imp);
    if (php_use == PHP_USE_NONE) {
        return resolve_import_strategies(ctx, source_rel, source_file_qn, imp, namespace_map,
                                         src_lang, false, language, scala_index);
    }
    /* Any other PHP namespaced `use` resolves only through declared namespaces.
     * A global-namespace `use Closure;` and the CALLS import map (which passes
     * no namespace map) keep the generic strategies, but a PHP `use` never
     * binds to a non-PHP file. */
    if (php_use == PHP_USE_NAMESPACED && namespace_map) {
        return resolve_php_declared_use(ctx, source_file_qn, imp, namespace_map);
    }
    return resolve_import_strategies(ctx, source_rel, source_file_qn, imp, namespace_map, src_lang,
                                     true, language, scala_index);
}

/* The properties of an IMPORTS edge into buf, which holds import_props_size
 * bytes, so that no name is cut: a cut name is another name, and a cut text is
 * no JSON. Escaping makes six characters of a control byte, at most two of any
 * other. */
enum { IMPORT_PROPS_KEYS = CBM_SZ_64, JSON_ESCAPE_GROWTH = 6 };

static size_t import_props_size(const char *local, const char *member) {
    return IMPORT_PROPS_KEYS + (JSON_ESCAPE_GROWTH * (strlen(local) + strlen(member)));
}

/* Append `text` to the n bytes in buf; returns the bytes there are then. */
static int import_props_put(char *buf, int cap, int n, const char *text) {
    int len = (int)strlen(text);
    if (len >= cap - n) {
        return n;
    }
    memcpy(buf + n, text, (size_t)len + SKIP_ONE);
    return n + len;
}

static void import_props_write(char *buf, size_t size, const CBMImport *imp, const char *local,
                               const char *member) {
    int cap = (int)size;
    int n = import_props_put(buf, cap, 0, "{\"local_name\":\"");
    n += cbm_json_escape(buf + n, cap - n, local);
    if (member[0]) {
        n = import_props_put(buf, cap, n, "\",\"reexport\":\"named\",\"imported\":\"");
        n += cbm_json_escape(buf + n, cap - n, member);
    } else if (imp->reexport == CBM_REEXPORT_STAR) {
        n = import_props_put(buf, cap, n, "\",\"reexport\":\"star");
    } else if (imp->reexport == CBM_REEXPORT_NAMESPACE) {
        n = import_props_put(buf, cap, n, "\",\"reexport\":\"namespace");
    }
    bool stand_in = imp->local_name_synthesized && imp->reexport == CBM_REEXPORT_NONE;
    (void)import_props_put(buf, cap, n, stand_in ? "\"," CBM_IMPORT_PROP_STAND_IN "}" : "\"}");
}

typedef struct {
    int64_t source_id;
    int64_t target_id; /* the package or module */
    int64_t def_id;    /* what it hands on, 0: unknown */
    int64_t edge_id;
    const char *member;
    const char *props; /* the edge's */
} python_import_t;

typedef struct {
    int64_t edge_id;
    int64_t def_id;
} python_answer_t;

struct cbm_python_imports {
    CBMArena arena;
    CBM_DYN_ARRAY(python_import_t) items;
    CBM_DYN_ARRAY(python_answer_t) answers;       /* by edge_id */
    CBM_DYN_ARRAY(const cbm_gbuf_edge_t *) moved; /* the edges to take out */
};

cbm_python_imports_t *cbm_python_imports_new(void) {
    cbm_python_imports_t *t = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*t));
    if (t) {
        cbm_arena_init_lazy(&t->arena, CBM_SZ_4K);
    }
    return t;
}

void cbm_python_imports_free(cbm_python_imports_t *t) {
    if (t) {
        cbm_da_free(&t->items);
        cbm_da_free(&t->answers);
        cbm_da_free(&t->moved);
        cbm_arena_destroy(&t->arena);
        cbm_free(CBM_MEM_CLASS_OTHER, t);
    }
}

/* Whether `path` ends in its last segment twice: `from a.b import b` is a.b.b. */
static bool last_segment_twice(const char *path) {
    const char *last = import_last_segment(path);
    size_t len = strlen(last);
    return (size_t)(last - path) > len && strncmp(last - len - SKIP_ONE, last, len) == 0 &&
           (last - len - SKIP_ONE == path || last[-(ptrdiff_t)len - PAIR_LEN] == '.');
}

/* Note an import of a name from a package or a module. `import a.b` leads to a.b
 * itself: its last segment is no name in there. */
static void python_import_note(cbm_python_imports_t *t, const char *rel, const CBMImport *imp,
                               const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                               const char *props, int64_t edge_id) {
    if (!t || !target->label || !target->qualified_name ||
        (strcmp(target->label, "Folder") != 0 && strcmp(target->label, "Module") != 0) ||
        cbm_language_for_filename(path_basename(rel)) != CBM_LANG_PYTHON) {
        return;
    }
    const char *member = import_last_segment(imp->module_path);
    if (!member || !member[0] || strcmp(member, "*") == 0 ||
        (strcmp(member, import_last_segment(target->qualified_name)) == 0 &&
         (!last_segment_twice(imp->module_path) || last_segment_twice(target->qualified_name)))) {
        return;
    }
    python_import_t one = {.source_id = source->id,
                           .target_id = target->id,
                           .edge_id = edge_id,
                           .member = cbm_arena_strdup(&t->arena, member),
                           .props = cbm_arena_strdup(&t->arena, props)};
    if (one.member && one.props) {
        cbm_da_push(&t->items, one);
    }
}

static int python_answer_cmp(const void *a, const void *b) {
    const python_answer_t *x = a;
    const python_answer_t *y = b;
    int order = (x->edge_id > y->edge_id) - (x->edge_id < y->edge_id);
    return order ? order : (x->def_id > y->def_id) - (x->def_id < y->def_id);
}

void cbm_python_imports_answer(const cbm_pipeline_ctx_t *ctx, const CBMTypeRegistry *reg) {
    cbm_python_imports_t *t = ctx ? ctx->python_imports : NULL;
    for (int i = 0; t && reg && i < t->items.count; i++) {
        python_import_t *one = &t->items.items[i];
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(ctx->gbuf, one->target_id);
        if (!target) {
            continue;
        }
        const char *qn = cbm_registry_lookup_export(reg, target->qualified_name, one->member);
        if (!qn) { /* the package or module may define it itself */
            qn = cbm_arena_sprintf(&t->arena, "%s.%s", target->qualified_name, one->member);
        }
        const cbm_gbuf_node_t *def = qn ? cbm_gbuf_find_named_by_qn(ctx->gbuf, qn) : NULL;
        if (def && import_targetable_label(def->label) && strcmp(def->label, "Module") != 0 &&
            strcmp(def->label, "File") != 0) {
            one->def_id = def->id;
            python_answer_t answer = {one->edge_id, def->id};
            cbm_da_push(&t->answers, answer);
        }
    }
    if (t && t->answers.count > 0) {
        qsort(t->answers.items, (size_t)t->answers.count, sizeof(*t->answers.items),
              python_answer_cmp);
    }
}

/* The definition that the import of an edge leads to by _answer, 0: unknown. */
static int64_t python_import_answer(const cbm_python_imports_t *t, int64_t edge_id) {
    int lo = 0;
    int hi = t ? t->answers.count : 0;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (t->answers.items[mid].edge_id < edge_id) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return t && lo < t->answers.count && t->answers.items[lo].edge_id == edge_id
               ? t->answers.items[lo].def_id
               : 0;
}

void cbm_python_imports_apply(const cbm_pipeline_ctx_t *ctx) {
    cbm_python_imports_t *t = ctx->python_imports;
    /* The notes have the order of a file's edges: each search goes on from the
     * edge before. */
    int at = 0;
    for (int i = 0; t && i < t->items.count; i++) {
        const python_import_t *one = &t->items.items[i];
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        if (one->def_id == 0 || cbm_gbuf_find_edges_by_source_type(
                                    ctx->gbuf, one->source_id, "IMPORTS", &edges, &count) != 0) {
            continue;
        }
        const cbm_gbuf_edge_t *old = NULL;
        for (int k = 0; k < count && !old; k++, at++) {
            at = at < count ? at : 0;
            const cbm_gbuf_edge_t *e = edges[at];
            old = e->target_id == one->target_id && e->properties_json &&
                          strcmp(e->properties_json, one->props) == 0
                      ? e
                      : NULL;
        }
        if (old && cbm_gbuf_insert_edge(ctx->gbuf, one->source_id, one->def_id, "IMPORTS",
                                        one->props) > 0) {
            cbm_da_push(&t->moved, old);
        }
    }
    if (t) {
        (void)cbm_gbuf_delete_edges(ctx->gbuf, t->moved.items, t->moved.count);
    }
}

void cbm_pipeline_insert_import_edge(const cbm_pipeline_ctx_t *ctx, const char *rel,
                                     const CBMImport *imp, const cbm_gbuf_node_t *source,
                                     const cbm_gbuf_node_t *target, struct CBMTsBarrels *barrels) {
    const char *local = imp->local_name ? imp->local_name : "";
    const char *member = imp->reexport == CBM_REEXPORT_NAMED && imp->member ? imp->member : "";
    size_t size = import_props_size(local, member);
    char small[CBM_SZ_1K];
    char *props = size <= sizeof(small) ? small : (char *)cbm_alloc(CBM_MEM_CLASS_OTHER, size);
    if (props) {
        import_props_write(props, size, imp, local, member);
    }
    /* Out of memory: the dependency alone, without its names. */
    int64_t edge_id =
        cbm_gbuf_insert_edge(ctx->gbuf, source->id, target->id, "IMPORTS", props ? props : "{}");
    python_import_note(ctx->python_imports, rel, imp, source, target, props ? props : "{}",
                       edge_id);
    if (props != small) {
        cbm_free(CBM_MEM_CLASS_OTHER, props);
    }
    cbm_pxc_ts_barrels_request(barrels, rel, imp, target);
}

/* PHP (#3124): the project type base `b` of `def` names, read from its fully
 * qualified name (`\A\B\C`, CBMDefTypeFacts.base_fqns: the `use` aliases and
 * the namespace already applied), not its short name. The file is the one
 * the composer psr-4 map assigns, else the file declaring namespace A\B that
 * defines C; the type is the type-like node named C in that file. Returns
 * true when the name is decided: *out is that node, or NULL when no project
 * file declares it (a vendor base, `\Illuminate\...`), which must never
 * bind by short name to a same-named project class. Returns false for a
 * global-namespace name or without a namespace map: the caller keeps its
 * short-name lookup. */
bool cbm_pipeline_php_base_type(const cbm_gbuf_t *gbuf, const CBMDefinition *def, int b,
                                const cbm_gbuf_node_t **out) {
    *out = NULL;
    CBMHashTable *nsmap = cbm_pipeline_get_nsmap();
    const CBMDefTypeFacts *facts = def ? def->type_facts : NULL;
    const char *fqn = facts && facts->base_fqns ? facts->base_fqns[b] : NULL;
    if (!gbuf || !fqn || !nsmap) {
        return false;
    }
    const char *name = fqn[0] == '\\' ? fqn + SKIP_ONE : fqn;
    const char *last = strrchr(name, '\\');
    if (!last || !last[SKIP_ONE]) {
        return false;
    }
    const char *leaf = last + SKIP_ONE;
    CBMImport imp;
    memset(&imp, 0, sizeof(imp));
    imp.module_path = name;
    imp.kind = CBM_IMPORT_KIND_DEFAULT;
    const cbm_gbuf_node_t *file = NULL;
    if (resolve_php_psr4_class(gbuf, NULL, &imp, &file) != PSR4_RESOLVED) {
        char key[CBM_SZ_1K];
        size_t ns_len = (size_t)(last - name);
        if (ns_len >= sizeof(key)) {
            return false;
        }
        memcpy(key, name, ns_len);
        key[ns_len] = '\0';
        for (char *p = key; *p; p++) {
            if (*p == '\\') {
                *p = '.';
            }
        }
        file = php_bucket_declaring(gbuf, (const char *)cbm_ht_get(nsmap, key), NULL, leaf);
    }
    if (!file || !file->file_path) {
        return true;
    }
    const cbm_gbuf_node_t **hits = NULL;
    int hit_count = 0;
    if (cbm_gbuf_find_by_name(gbuf, leaf, &hits, &hit_count) != 0 || !hits) {
        return true;
    }
    for (int i = 0; i < hit_count; i++) {
        const cbm_gbuf_node_t *h = hits[i];
        if (h && h->file_path && strcmp(h->file_path, file->file_path) == 0 &&
            cbm_label_is_type_like(h->label)) {
            *out = h;
            break;
        }
    }
    return true;
}

/* Java graph QNs start with the source directory. A single-type import
 * starts with the declared package and keeps every enclosing type (#1233). */
static bool java_import_matches(const cbm_gbuf_t *gbuf, const char *project,
                                const cbm_gbuf_node_t *type, CBMLanguage lang, const char *path) {
    const cbm_gbuf_node_t *file = cbm_pipeline_file_node(gbuf, project, type->file_path);
    if (!file || !file->properties_json) {
        return false;
    }
    yyjson_doc *doc = yyjson_read(file->properties_json, strlen(file->properties_json), 0);
    const char *pkg = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "package"));
    size_t len = pkg ? strlen(pkg) : 0;
    bool matches = false;
    if (len && strncmp(path, pkg, len) == 0 && path[len] == '.') {
        CBMArena arena;
        cbm_arena_init(&arena);
        const char *module = cbm_fqn_module_source_lang(&arena, project, type->file_path, lang);
        const char *qn = module ? cbm_arena_sprintf(&arena, "%s%s", module, path + len) : NULL;
        matches = qn && strcmp(qn, type->qualified_name) == 0;
        cbm_arena_destroy(&arena);
    }
    yyjson_doc_free(doc);
    return matches;
}

bool cbm_pipeline_java_imported_base(const cbm_gbuf_t *gbuf, const char *project,
                                     const CBMImportArray *imports, const char *name,
                                     const cbm_gbuf_node_t **out) {
    *out = NULL;
    const char *path = NULL;
    for (int i = 0; imports && i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->local_name && imp->module_path && strcmp(imp->local_name, name) == 0) {
            if (path && strcmp(path, imp->module_path) != 0) {
                return true;
            }
            path = imp->module_path;
        }
    }
    if (!path) {
        return false;
    }
    const cbm_gbuf_node_t **hits = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(gbuf, name, &hits, &count) != 0) {
        return true;
    }
    bool jvm_candidate = false;
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *type = hits[i];
        if (!type || !type->file_path || !type->qualified_name ||
            !cbm_label_is_type_like(type->label)) {
            continue;
        }
        CBMLanguage lang = cbm_language_for_filename(path_leaf(type->file_path));
        if (lang != CBM_LANG_JAVA && lang != CBM_LANG_KOTLIN) {
            continue;
        }
        jvm_candidate = true;
        if (java_import_matches(gbuf, project, type, lang, path)) {
            if (*out) {
                *out = NULL;
                return true;
            }
            *out = type;
        }
    }
    return jvm_candidate;
}

/* PHP binding evidence is per File. The first field is canonical so its
 * completion bit can be invalidated without allocating, before a rebuild.
 * Node properties are exclusively owned heap strings; both writers run on
 * the coordinator before resolve workers borrow the graph read-only. */
static const char php_import_complete[] = "{\"php_imports_complete\":1,";

/* A resolver NULL can also mean unsupported input or a failed lookup. Only
 * the bounded namespace-only path and an unaliased global `use` (a class, a
 * function or a constant; php_global_use_known_absent) of a name no PHP node
 * of a label that use could bind carries admit an absence proof. A
 * covered-but-missing PSR-4 file, an aliased global use, a global use of a
 * name such a node carries, or an unavailable namespace map leaves the whole
 * file unknown; already resolved IMPORTS are still written. */
/* Whether a node of this label could be what a global `use` of this kind
 * names: a class-like type for a class use, a function for `use function`; a
 * File or Module of the name for any of them. A `use const` can name nothing
 * else the graph holds: the graph has no node for a PHP constant (a top-level
 * or namespaced `const`, a class constant and `define()` give none; PHP's
 * variable kinds are assignments only), so the proof says only that the
 * graph holds nothing a `use const` names. To revisit when constants get
 * nodes. */
static bool php_global_use_could_bind(const char *label, CBMImportKind kind) {
    if (strcmp(label, "File") == 0 || strcmp(label, "Module") == 0) {
        return true;
    }
    if (kind == CBM_IMPORT_KIND_FUNCTION) {
        return strcmp(label, "Function") == 0;
    }
    if (kind == CBM_IMPORT_KIND_CONST) {
        return false;
    }
    return strcmp(label, "Class") == 0 || strcmp(label, "Interface") == 0 ||
           strcmp(label, "Trait") == 0 || strcmp(label, "Enum") == 0;
}

/* A global-namespace `use Exception;`, `use function sprintf;` or `use const
 * PHP_EOL;` names a project symbol only when a PHP file declares one of that
 * name that such a use can bind (php_global_use_could_bind). With no such node
 * at all (namespaced ones included, so the proof stays conservative), the
 * import is absent from the project: a PHP builtin or a vendor symbol. Without
 * this a single such use left the whole file's evidence unknown, and its
 * project imports reached the PHP LSP as File QNs again.
 * Stated limits: names are compared as written (cbm_gbuf_find_by_name is an
 * exact probe) while PHP compares class and function names in any ASCII case,
 * so a project `function Foo()` does not withhold the proof for `use function
 * foo;` (no version draws that call's edge: measured on main, #3053 and this
 * change); and a function declared inside another function's body has no
 * node, so there is no edge to draw to it either. */
static bool php_global_use_known_absent(const cbm_gbuf_t *gbuf, const CBMImport *imp) {
    if (!gbuf || (imp->kind != CBM_IMPORT_KIND_DEFAULT && imp->kind != CBM_IMPORT_KIND_FUNCTION &&
                  imp->kind != CBM_IMPORT_KIND_CONST)) {
        return false;
    }
    const char *name = imp->module_path[0] == '\\' ? imp->module_path + 1 : imp->module_path;
    if (!name[0] || strcmp(name, imp->local_name) != 0) {
        return false; /* `use X as Y;` keeps the old, unknown verdict */
    }
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(gbuf, name, &nodes, &count) != 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *n = nodes[i];
        if (!n || !n->label || !node_in_php_file(n)) {
            continue;
        }
        if (php_global_use_could_bind(n->label, imp->kind)) {
            return false;
        }
    }
    return true;
}

static bool php_import_known_absent(const cbm_gbuf_t *gbuf, const char *rel, const CBMImport *imp,
                                    CBMHashTable *namespace_map) {
    if (!namespace_map || !imp->module_path || !imp->local_name || !imp->local_name[0] ||
        (imp->kind != CBM_IMPORT_KIND_DEFAULT && imp->kind != CBM_IMPORT_KIND_FUNCTION &&
         imp->kind != CBM_IMPORT_KIND_CONST))
        return false;
    php_use_shape_t shape = php_use_shape(rel, imp);
    if (shape == PHP_USE_GLOBAL)
        return php_global_use_known_absent(gbuf, imp);
    if (shape != PHP_USE_NAMESPACED)
        return false;
    const char *name = imp->module_path[0] == '\\' ? imp->module_path + 1 : imp->module_path;
    char key[CBM_SZ_1K];
    size_t length = strlen(name);
    if (length >= sizeof(key) || name[0] == '\\' || name[length - 1] == '\\' ||
        strstr(name, "\\\\"))
        return false;
    CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (pkgmap && imp->kind == CBM_IMPORT_KIND_DEFAULT) {
        /* The resolver does not handle Composer's fallback empty prefix.
         * Its presence therefore cannot support a negative proof either. */
        if (cbm_ht_get(pkgmap, ""))
            return false;
        for (size_t cut = length - 1; cut > 0; cut--) {
            if (name[cut - 1] != '\\')
                continue;
            memcpy(key, name, cut);
            key[cut] = '\0';
            if (cbm_ht_get(pkgmap, key))
                return false;
        }
    }
    memcpy(key, name, length + 1);
    for (char *p = key; *p; p++)
        if (*p == '\\')
            *p = '.';
    if (cbm_ht_get(namespace_map, key))
        return false;
    *strrchr(key, '.') = '\0';
    return cbm_ht_get(namespace_map, key) == NULL;
}

static bool php_json_string_eq(yyjson_val *value, const char *text) {
    return text ? yyjson_is_str(value) && yyjson_get_len(value) == strlen(text) &&
                      strcmp(yyjson_get_str(value), text) == 0
                : yyjson_is_null(value);
}

static size_t php_json_key_count(yyjson_val *obj, const char *name) {
    size_t idx, max, count = 0;
    yyjson_val *key, *value;
    yyjson_obj_foreach(obj, idx, max, key, value) {
        (void)value;
        if (php_json_string_eq(key, name))
            count++;
    }
    return count;
}

static bool php_binding_identity(yyjson_val *value, const CBMImport *imp) {
    yyjson_val *kind = yyjson_obj_get(value, "kind");
    yyjson_val *def = yyjson_obj_get(value, "is_default");
    return yyjson_is_obj(value) && yyjson_obj_size(value) == 5 && yyjson_is_int(kind) &&
           yyjson_get_int(kind) == (int)imp->kind && yyjson_is_bool(def) &&
           yyjson_get_bool(def) == imp->is_default &&
           php_json_string_eq(yyjson_obj_get(value, "local_name"), imp->local_name) &&
           php_json_string_eq(yyjson_obj_get(value, "module_path"), imp->module_path);
}

static bool php_json_add_string(yyjson_mut_doc *doc, yyjson_mut_val *obj, const char *key,
                                const char *text) {
    return text ? yyjson_mut_obj_add_strcpy(doc, obj, key, text)
                : yyjson_mut_obj_add_null(doc, obj, key);
}

static yyjson_mut_val *php_binding_json(yyjson_mut_doc *doc, const CBMImport *imp,
                                        const char *target) {
    yyjson_mut_val *obj = yyjson_mut_obj(doc);
    if (!obj || !php_json_add_string(doc, obj, "local_name", imp->local_name) ||
        !php_json_add_string(doc, obj, "module_path", imp->module_path) ||
        !yyjson_mut_obj_add_int(doc, obj, "kind", imp->kind) ||
        !yyjson_mut_obj_add_bool(doc, obj, "is_default", imp->is_default) ||
        !php_json_add_string(doc, obj, "target", target)) {
        return NULL;
    }
    return obj;
}

/* Validate the entire snapshot, including bindings that coalesced into one
 * (source, target, local_name) edge. A positive insertion ID alone is not
 * evidence that all properties and secondary indexes were stored. */
static bool php_read_binding_snapshot(const cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *file,
                                      const CBMFileResult *result, const char *json,
                                      cbm_php_vendor_names_t *out) {
    if (!json || strncmp(json, php_import_complete, sizeof(php_import_complete) - 1) != 0)
        return false;
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
    if (!doc)
        return false;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *manifest = yyjson_obj_get(root, "php_import_bindings");
    int count = result->imports.count;
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    const char **targets = NULL;
    int *seen = NULL;
    bool ok =
        count >= 0 && (count == 0 || result->imports.items) &&
        php_json_key_count(root, "php_imports_complete") == 1 &&
        php_json_key_count(root, "php_import_bindings") == 1 && yyjson_is_arr(manifest) &&
        yyjson_arr_size(manifest) == (size_t)count &&
        cbm_gbuf_find_edges_by_source_type(gbuf, file->id, "IMPORTS", &edges, &edge_count) == 0 &&
        edge_count >= 0 && (edge_count == 0 || edges);
    if (!ok)
        goto done;
    size_t slots = count > 0 ? (size_t)count : 1;
    if (slots > SIZE_MAX / sizeof(*targets) || slots > SIZE_MAX / sizeof(*seen)) {
        ok = false;
        goto done;
    }
    targets = cbm_calloc(CBM_MEM_CLASS_OTHER, slots * sizeof(*targets));
    seen = cbm_calloc(CBM_MEM_CLASS_OTHER, slots * sizeof(*seen));
    if (!targets || !seen) {
        ok = false;
        goto done;
    }
    for (int i = 0; ok && i < count; i++) {
        yyjson_val *entry = yyjson_arr_get(manifest, (size_t)i);
        yyjson_val *target = yyjson_obj_get(entry, "target");
        ok = php_binding_identity(entry, &result->imports.items[i]);
        if (yyjson_is_str(target)) {
            const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gbuf, yyjson_get_str(target));
            ok = ok && node && node->id != file->id && node->qualified_name &&
                 php_json_string_eq(target, node->qualified_name);
            if (ok)
                targets[i] = node->qualified_name;
        } else if (!yyjson_is_null(target)) {
            ok = false;
        }
    }
    for (int e = 0; ok && e < edge_count; e++) {
        const cbm_gbuf_edge_t *edge = edges[e];
        if (!edge) {
            ok = false;
            break;
        }
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(gbuf, edge->target_id);
        yyjson_doc *edoc = edge->properties_json ? yyjson_read(edge->properties_json,
                                                               strlen(edge->properties_json), 0)
                                                 : NULL;
        yyjson_val *obj = edoc ? yyjson_doc_get_root(edoc) : NULL;
        yyjson_val *local = yyjson_obj_get(obj, "local_name");
        yyjson_val *bindings = yyjson_obj_get(obj, "php_import_bindings");
        ok = target && target->qualified_name && yyjson_is_obj(obj) && yyjson_obj_size(obj) == 2 &&
             yyjson_is_str(local) && yyjson_is_arr(bindings) && yyjson_arr_size(bindings) > 0;
        for (size_t b = 0; ok && b < yyjson_arr_size(bindings); b++) {
            yyjson_val *binding = yyjson_arr_get(bindings, b);
            int match = -1;
            for (int i = 0; i < count; i++) {
                if (targets[i] && strcmp(targets[i], target->qualified_name) == 0 &&
                    php_binding_identity(binding, &result->imports.items[i]) &&
                    php_json_string_eq(local, result->imports.items[i].local_name) &&
                    php_json_string_eq(yyjson_obj_get(binding, "target"), targets[i])) {
                    if (match != -1) {
                        ok = false;
                        break;
                    }
                    match = i;
                }
            }
            if (match < 0 || ++seen[match] != 1)
                ok = false;
        }
        yyjson_doc_free(edoc);
    }
    for (int i = 0; ok && i < count; i++)
        ok = seen[i] == (targets[i] ? 1 : 0);
done:
    if (ok) {
        out->imports = &result->imports;
        out->targets = targets;
        targets = NULL;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, targets);
    cbm_free(CBM_MEM_CLASS_OTHER, seen);
    yyjson_doc_free(doc);
    return ok;
}

/* Shared by the sequential and parallel PHP IMPORTS writers. Other languages
 * retain their original writer and property layout. */
int cbm_pipeline_php_create_import_edges(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                                         const char *rel, const char *file_qn,
                                         const cbm_gbuf_node_t *file, CBMHashTable *namespace_map) {
    char *old_json = file->properties_json;
    if (old_json && strncmp(old_json, php_import_complete, sizeof(php_import_complete) - 1) == 0)
        old_json[sizeof(php_import_complete) - 3] = '0';

    int count = result->imports.count;
    if (count < 0 || (count > 0 && !result->imports.items))
        return 0;
    size_t slots = count > 0 ? (size_t)count : 1;
    if (slots > SIZE_MAX / sizeof(const cbm_gbuf_node_t *))
        return 0;
    const cbm_gbuf_node_t **targets = cbm_calloc(CBM_MEM_CLASS_OTHER, slots * sizeof(*targets));
    yyjson_doc *old = old_json ? yyjson_read(old_json, strlen(old_json), 0) : NULL;
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    yyjson_mut_val *manifest = doc ? yyjson_mut_arr(doc) : NULL;
    bool ok = targets && root && manifest &&
              (!old_json || (old && yyjson_is_obj(yyjson_doc_get_root(old)))) &&
              yyjson_mut_obj_add_int(doc, root, "php_imports_complete", 1) &&
              yyjson_mut_obj_add_val(doc, root, "php_import_bindings", manifest);
    int written = 0;
    bool complete = true;
    if (!ok)
        goto done;
    yyjson_mut_doc_set_root(doc, root);
    if (old) {
        size_t idx, max;
        yyjson_val *key, *value;
        yyjson_obj_foreach(yyjson_doc_get_root(old), idx, max, key, value) {
            const char *name = yyjson_get_str(key);
            if (strcmp(name, "php_imports_complete") == 0 ||
                strcmp(name, "php_import_bindings") == 0)
                continue;
            yyjson_mut_val *copy = yyjson_val_mut_copy(doc, value);
            if (!copy || !yyjson_mut_obj_add_val(doc, root, name, copy)) {
                ok = false;
                goto done;
            }
        }
    }
    for (int i = 0; i < count; i++) {
        const CBMImport *imp = &result->imports.items[i];
        targets[i] = imp->module_path
                         ? cbm_pipeline_resolve_import_node(ctx, rel, file_qn, CBM_LANG_PHP, imp,
                                                            namespace_map, NULL)
                         : NULL;
        if (targets[i] && targets[i]->id == file->id)
            targets[i] = NULL;
        if (!targets[i] && !php_import_known_absent(ctx->gbuf, rel, imp, namespace_map))
            complete = false;
        yyjson_mut_val *entry =
            php_binding_json(doc, imp, targets[i] ? targets[i]->qualified_name : NULL);
        if (!entry || !yyjson_mut_arr_add_val(manifest, entry)) {
            ok = false;
            goto done;
        }
    }
    for (int i = 0; ok && i < count; i++) {
        if (!targets[i])
            continue;
        const char *local = result->imports.items[i].local_name;
        if (!local || !local[0]) {
            ok = false;
            break;
        }
        bool prior = false;
        for (int j = 0; j < i; j++)
            if (targets[j] && targets[j]->id == targets[i]->id &&
                result->imports.items[j].local_name &&
                strcmp(local, result->imports.items[j].local_name) == 0)
                prior = true;
        if (prior)
            continue;
        yyjson_mut_val *edge = yyjson_mut_obj(doc);
        yyjson_mut_val *bindings = yyjson_mut_arr(doc);
        ok = edge && bindings && yyjson_mut_obj_add_strcpy(doc, edge, "local_name", local) &&
             yyjson_mut_obj_add_val(doc, edge, "php_import_bindings", bindings);
        for (int j = i; ok && j < count; j++) {
            if (!targets[j] || targets[j]->id != targets[i]->id ||
                !result->imports.items[j].local_name ||
                strcmp(local, result->imports.items[j].local_name) != 0)
                continue;
            yyjson_mut_val *entry =
                php_binding_json(doc, &result->imports.items[j], targets[j]->qualified_name);
            ok = entry && yyjson_mut_arr_add_val(bindings, entry);
        }
        char *props = ok ? yyjson_mut_val_write(edge, 0, NULL) : NULL;
        ok = props &&
             cbm_gbuf_insert_edge(ctx->gbuf, file->id, targets[i]->id, "IMPORTS", props) > 0;
        free(props);
        if (ok)
            written++;
    }
    if (ok && complete) {
        char *props = yyjson_mut_write(doc, 0, NULL);
        cbm_php_vendor_names_t check = {0};
        if (props && php_read_binding_snapshot(ctx->gbuf, file, result, props, &check)) {
            /* Failure leaves the earlier completion bit disabled. */
            (void)cbm_gbuf_node_set_properties_json(ctx->gbuf, (cbm_gbuf_node_t *)file, props);
        }
        cbm_pipeline_php_vendor_names_free(&check);
        free(props);
    }
done:
    yyjson_doc_free(old);
    yyjson_mut_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, targets);
    return written;
}

/* The File node of the path `rel`, or NULL. */
static const cbm_gbuf_node_t *file_node_of(const cbm_gbuf_t *gbuf, const char *project_name,
                                           const char *rel) {
    char *qn = cbm_pipeline_fqn_compute(project_name, rel, "__file__");
    const cbm_gbuf_node_t *file = qn ? cbm_gbuf_find_by_qn(gbuf, qn) : NULL;
    free(qn);
    return file;
}

void cbm_pipeline_php_vendor_names_build(const cbm_gbuf_t *gbuf, const char *project_name,
                                         const char *rel, const CBMFileResult *result,
                                         cbm_php_vendor_names_t *out) {
    memset(out, 0, sizeof(*out));
    if (!gbuf || !result || !rel || cbm_language_for_filename(path_leaf(rel)) != CBM_LANG_PHP)
        return;
    const cbm_gbuf_node_t *file = file_node_of(gbuf, project_name, rel);
    if (file)
        (void)php_read_binding_snapshot(gbuf, file, result, file->properties_json, out);
}

void cbm_pipeline_php_vendor_names_free(cbm_php_vendor_names_t *value) {
    if (value) {
        cbm_free(CBM_MEM_CLASS_OTHER, value->targets);
        memset(value, 0, sizeof(*value));
    }
}

static bool php_vendor_kind(const cbm_php_vendor_names_t *value, const char *name, int kind) {
    if (!value || !value->targets || !value->imports || !name || name[0] == '\\')
        return false;
    size_t length = 0;
    while (php_ident_byte((unsigned char)name[length]))
        length++;
    if (length == 0)
        return false;
    for (int i = 0; i < value->imports->count; i++) {
        const CBMImport *imp = &value->imports->items[i];
        if (!imp->local_name || !imp->module_path || value->targets[i] ||
            (kind >= 0 && (int)imp->kind != kind))
            continue;
        if (strlen(imp->local_name) == length && strncmp(imp->local_name, name, length) == 0)
            return true;
    }
    return false;
}

bool cbm_pipeline_php_vendor_bound(const cbm_php_vendor_names_t *value, const char *name) {
    return php_vendor_kind(value, name, CBM_IMPORT_KIND_DEFAULT);
}

/* Existing occurrence metadata can identify a constructor or a type without
 * adding serialized fields. If its tree/source was not retained, -1 preserves
 * uncertainty: only an unresolved matching import can veto a guessed edge. */
static int php_import_kind_at_site(const CBMFileResult *result, uint32_t start, uint32_t end,
                                   CBMSourceOrigin origin, bool call) {
    if (!result || origin != CBM_SOURCE_ORIGIN_RAW || end <= start)
        return -1;
    if (result->cached_tree) {
        TSNode node = ts_node_descendant_for_byte_range(ts_tree_root_node(result->cached_tree),
                                                        start, end - 1);
        for (int depth = 0; !ts_node_is_null(node) && depth < 16; depth++) {
            const char *type = ts_node_type(node);
            if (strcmp(type, "named_type") == 0 || strcmp(type, "base_clause") == 0 ||
                strcmp(type, "class_interface_clause") == 0)
                return CBM_IMPORT_KIND_DEFAULT;
            if (strcmp(type, "object_creation_expression") == 0 ||
                strcmp(type, "scoped_call_expression") == 0 ||
                strcmp(type, "class_constant_access_expression") == 0) {
                TSNode scope = ts_node_named_child(node, 0);
                if (call || (!ts_node_is_null(scope) && ts_node_start_byte(scope) <= start &&
                             ts_node_end_byte(scope) >= end))
                    return CBM_IMPORT_KIND_DEFAULT;
                break;
            }
            if (strcmp(type, "function_call_expression") == 0) {
                TSNode function = ts_node_child_by_field_name(node, "function", 8);
                if (call || (!ts_node_is_null(function) && ts_node_start_byte(function) <= start &&
                             ts_node_end_byte(function) >= end))
                    return CBM_IMPORT_KIND_FUNCTION;
                break;
            }
            if (strcmp(type, "namespace_use_declaration") == 0 ||
                strcmp(type, "method_declaration") == 0 || strcmp(type, "function_definition") == 0)
                break;
            node = ts_node_parent(node);
        }
    }
    if (call && result->source && end <= (uint32_t)result->source_len && end - start > 3 &&
        memcmp(result->source + start, "new", 3) == 0 &&
        isspace((unsigned char)result->source[start + 3]))
        return CBM_IMPORT_KIND_DEFAULT;
    return -1;
}

bool cbm_pipeline_php_vendor_call(const cbm_php_vendor_names_t *value, const CBMFileResult *result,
                                  const CBMCall *call) {
    if (!call || !call->callee_name)
        return false;
    int kind = strstr(call->callee_name, "::")
                   ? CBM_IMPORT_KIND_DEFAULT
                   : php_import_kind_at_site(result, call->site_start_byte, call->site_end_byte,
                                             call->source_origin, true);
    return php_vendor_kind(value, call->callee_name, kind);
}

bool cbm_pipeline_php_vendor_usage(const cbm_php_vendor_names_t *value, const CBMFileResult *result,
                                   const CBMUsage *usage) {
    if (!usage)
        return false;
    int kind = php_import_kind_at_site(result, usage->site_start_byte, usage->site_end_byte,
                                       usage->source_origin, false);
    return php_vendor_kind(value, usage->ref_name, kind);
}

/* ── File node package property ──────────────────────────────────── */

/* Persist a file's package clause on its File node so an incremental run
 * can rebuild the namespace map and the Scala index for the files it does
 * not re-extract (see incr_load_stored_namespaces). */
static void file_node_set_package(const cbm_pipeline_ctx_t *ctx, const char *file_qn,
                                  const char *namespace_name) {
    cbm_gbuf_node_t *node = (cbm_gbuf_node_t *)cbm_gbuf_find_by_qn(ctx->gbuf, file_qn);
    if (!node || !node->label || strcmp(node->label, "File") != 0) {
        return;
    }
    /* Append to the existing object ({"extension":".scala"}); the previous
     * generation's value is gone with the purge of a changed file, so a
     * `package` key already present means this pass set it, or the file is
     * one the pass does not re-extract. */
    const char *props = node->properties_json ? node->properties_json : "{}";
    if (strstr(props, "\"package\"")) {
        return;
    }
    size_t props_len = strlen(props);
    if (props_len < 2 || props[props_len - 1] != '}') {
        return;
    }
    char escaped[PKGMAP_PATH_BUF];
    cbm_json_escape(escaped, sizeof(escaped), namespace_name);
    char json[PKGMAP_PATH_BUF * 2];
    int n = snprintf(json, sizeof(json), "%.*s%s\"package\":\"%s\"}", (int)props_len - 1, props,
                     props_len > 2 ? "," : "", escaped);
    if (n < 0 || n >= (int)sizeof(json)) {
        return;
    }
    cbm_gbuf_node_set_properties_json(ctx->gbuf, node, json);
}

/* ── Namespace map ───────────────────────────────────────────────── */

/* The namespace names themselves, so a caller that has parked some results on
 * disk can still contribute their namespaces (see
 * cbm_result_spill_namespace). A file missing from this map does not fail to
 * resolve -- it resolves DIFFERENTLY, through the looser fallback, which is why
 * an incomplete map changed edge counts in both directions rather than only
 * losing edges. */
static CBMHashTable *namespace_map_build(const cbm_pipeline_ctx_t *ctx, const char *project_name,
                                         const char *const *namespaces, const char *const *rels,
                                         int count) {
    /* NULL means no namespace information (e.g. the CALLS import map), while
     * an empty map means no project file declares a namespace. A partial map
     * cannot prove a PHP import absent, so every construction failure returns
     * NULL after releasing the accumulated entries. */
    if (count < 0 || (count > 0 && (!namespaces || !rels)))
        return NULL;
    CBMHashTable *map = cbm_ht_create(CBM_SZ_64);
    if (!map) {
        return NULL;
    }
    for (int i = 0; i < count; i++) {
        const char *namespace_name = namespaces[i];
        if (!namespace_name || !namespace_name[0]) {
            continue;
        }
        char *file_qn = NULL;
        char *key = NULL;
        bool ok = false;
        if (!rels[i])
            goto item_done;
        file_qn = cbm_pipeline_fqn_compute(project_name, rels[i], "__file__");
        if (!file_qn) {
            goto item_done;
        }
        if (ctx) {
            file_node_set_package(ctx, file_qn, namespace_name);
        }
        /* Normalize the namespace key to dot-separated form so it matches the
         * dot-normalized lookups in cbm_pipeline_resolve_import_node (PHP uses
         * '\\', some grammars '::' or '/'). */
        key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, namespace_name);
        if (!key) {
            goto item_done;
        }
        for (char *p = key; *p; p++) {
            if (*p == '\\' || *p == ':' || *p == '/') {
                *p = '.';
            }
        }
        /* Store ALL files declaring a namespace as a '\n'-delimited list so the
         * resolver can pick a non-importer sibling (see resolve loop). The hash
         * table does not copy keys. The map owns memory-core keys and libc
         * values from fqn_compute or the combined allocation below. */
        if (!cbm_ht_has(map, key)) {
            cbm_ht_set(map, key, file_qn); /* map owns key + file_qn */
            /* set returns NULL for both insertion and allocation failure.
             * These lookups allocate nothing and verify ownership transfer. */
            const char *stored_key = cbm_ht_get_key(map, key);
            void *stored_value = cbm_ht_get(map, key);
            ok = stored_key == key && stored_value == file_qn;
            if (stored_key == key)
                key = NULL;
            if (stored_value == file_qn)
                file_qn = NULL;
        } else {
            /* Append to the existing list. Re-key with the STORED key pointer
             * (not our fresh copy) so the map's key pointer never changes —
             * otherwise Verstable would adopt the new key and our cleanup
             * below would free the live key (use-after-free). */
            const char *stored_key = cbm_ht_get_key(map, key);
            const char *cur = (const char *)cbm_ht_get(map, key);
            char *combined = NULL;
            if (stored_key && cur) {
                size_t cur_len = strlen(cur), file_len = strlen(file_qn);
                if (file_len > SIZE_MAX - 2 || cur_len > SIZE_MAX - file_len - 2) {
                    goto item_done;
                }
                size_t need = cur_len + 1 + file_len + 1;
                combined = malloc(need);
                if (combined) {
                    snprintf(combined, need, "%s\n%s", cur, file_qn);
                    (void)cbm_ht_set(map, stored_key, combined);
                    if (cbm_ht_get(map, stored_key) != combined) {
                        free(combined);
                        combined = NULL;
                    } else {
                        free((void *)cur); /* replaced value string */
                    }
                }
            }
            ok = combined != NULL;
        }
    item_done:
        cbm_free(CBM_MEM_CLASS_OTHER, key);
        free(file_qn);
        if (!ok) {
            cbm_pipeline_namespace_map_free(map);
            return NULL;
        }
    }
    return map;
}

CBMHashTable *cbm_pipeline_namespace_map_build_names(const char *project_name,
                                                     const char *const *namespaces,
                                                     const char *const *rels, int count) {
    return namespace_map_build(NULL, project_name, namespaces, rels, count);
}

/* Convenience for callers whose results are all in memory (the sequential
 * definitions pass). A caller that can SPILL must use the _names variant and
 * fill the parked slots from cbm_result_spill_namespace, or its map silently
 * loses those files. */
CBMHashTable *cbm_pipeline_namespace_map_build(const char *project_name,
                                               CBMFileResult *const *results,
                                               const char *const *rels, int count) {
    if (count < 0 || (count > 0 && (!results || !rels)) ||
        (size_t)count > SIZE_MAX / sizeof(char *))
        return NULL;
    if (count == 0)
        return cbm_pipeline_namespace_map_build_names(project_name, NULL, rels, 0);
    const char **names = cbm_calloc(CBM_MEM_CLASS_OTHER, (size_t)count * sizeof(char *));
    if (!names) {
        return NULL;
    }
    for (int i = 0; i < count; i++) {
        names[i] = results[i] ? results[i]->namespace_name : NULL;
    }
    CBMHashTable *map = cbm_pipeline_namespace_map_build_names(project_name, names, rels, count);
    cbm_free(CBM_MEM_CLASS_OTHER, names);
    return map;
}

static void ns_map_free_entry(const char *key, void *value, void *ud) {
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
    free(value);
}

void cbm_pipeline_namespace_map_free(CBMHashTable *map) {
    if (!map) {
        return;
    }
    cbm_ht_foreach(map, ns_map_free_entry, NULL);
    cbm_ht_free(map);
}

/* ── Scala top-level index ───────────────────────────────────────── */

typedef struct {
    char *namespace_name; /* dot-normalized package clause */
    char *module_qn;      /* language-aware module QN of the declaring file (qn_arena) */
    bool declares_only;   /* a .proto or Groovy file: only `declaring` knows its names */
} scala_file_entry_t;

/* A .proto, for the classes generated from it, and Groovy. The namespace map
 * and the Scala index leave them out: there an import of another language would
 * take the first file of the package for the class it names. */
bool cbm_package_for_jvm_only(CBMLanguage lang) {
    return lang == CBM_LANG_PROTOBUF || lang == CBM_LANG_GROOVY;
}

typedef struct {
    CBMHashTable *files; /* rel path -> scala_file_entry_t (build-time only) */
    cbm_scala_index_t *index;
    const cbm_pipeline_ctx_t *ctx;
    bool symbols; /* a Scala importer reads `symbols` and `packages` */
} scala_index_build_t;

/* The language whose module QN a file's top-level symbols hang off.
 * Directory-module languages (Java, Go) put `class Outer` in Outer.java at
 * <dir>.Outer, so <dir> is the module and Outer's methods and nested types
 * sit two segments below it; stem-module languages (Scala `object Foo` in
 * Foo.scala is Foo.Foo) use the file stem. The module QN itself comes from
 * cbm_fqn_module_source_lang, the helper the extractor's definition QNs are
 * built with, so both sides apply the same rule. */
static CBMLanguage pkgmap_file_language(const char *rel) {
    const char *base = rel;
    for (const char *p = rel; *p; p++) {
        if (*p == '/' || *p == '\\') {
            base = p + SKIP_ONE;
        }
    }
    return cbm_language_for_filename(base);
}

/* Keep the two smallest File nodes of a package (see scala_package_files_t). */
static void scala_index_note_package_file(cbm_scala_index_t *index, const char *package,
                                          const cbm_gbuf_node_t *file_node) {
    if (!index->packages) {
        index->packages = cbm_ht_create(CBM_SZ_64);
        if (!index->packages) {
            return;
        }
    }
    scala_package_files_t *pf = cbm_ht_get(index->packages, package);
    if (!pf) {
        pf = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*pf));
        char *key = pf ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, package) : NULL;
        if (!key) {
            cbm_free(CBM_MEM_CLASS_OTHER, pf);
            return;
        }
        pf->first = file_node;
        cbm_ht_set(index->packages, key, pf); /* index owns key + pf */
        return;
    }
    int c = strcmp(file_node->qualified_name, pf->first->qualified_name);
    if (c < 0) {
        pf->second = pf->first;
        pf->first = file_node;
    } else if (c > 0 &&
               (!pf->second || strcmp(file_node->qualified_name, pf->second->qualified_name) < 0)) {
        pf->second = file_node;
    }
}

/* Note the file `rel` as declaring `key`. */
static void note_declaring_file(scala_index_build_t *b, const char *key, const char *rel) {
    const cbm_gbuf_node_t *file = file_node_of(b->ctx->gbuf, b->ctx->project_name, rel);
    cbm_scala_index_t *index = b->index;
    if (!file || !index->declaring) {
        return;
    }
    declaring_file_t *first = cbm_ht_get(index->declaring, key);
    if (first && first->file == file) {
        return; /* overloads of one file; a second entry of a file is harmless */
    }
    const char *stored =
        first ? cbm_ht_get_key(index->declaring, key) : cbm_arena_strdup(&index->arena, key);
    declaring_file_t *entry = cbm_arena_alloc(&index->arena, sizeof(*entry));
    if (stored && entry) {
        *entry = (declaring_file_t){.file = file, .next = first};
        cbm_ht_set(index->declaring, stored, entry);
    }
}

/* The names a file declares without a node: the class a Kotlin file's
 * top-level functions stand in for Java (`Names.kt` is NamesKt), and the
 * package a .proto generates its classes into. */
static void note_file_names(scala_index_build_t *b, const char *rel, const scala_file_entry_t *fe,
                            CBMLanguage lang) {
    const char *base = strrchr(rel, '/');
    base = base ? base + SKIP_ONE : rel;
    char key[PKGMAP_PATH_BUF];
    int n = 0;
    if (lang == CBM_LANG_PROTOBUF) {
        n = snprintf(key, sizeof(key), ":%s", fe->namespace_name);
    } else if (lang == CBM_LANG_KOTLIN) {
        n = snprintf(key, sizeof(key), "%s.%c%.*sKt", fe->namespace_name,
                     toupper((unsigned char)base[0]), (int)strcspn(base + SKIP_ONE, "."),
                     base + SKIP_ONE);
    }
    if (n > 0 && n < (int)sizeof(key)) {
        note_declaring_file(b, key, rel);
    }
}

/* Note `node`'s file as declaring it when the node is top-level in it: its QN is
 * <module QN>.<Name>. A Kotlin `val` counts too. */
static void scala_index_note_declaration(scala_index_build_t *b, const cbm_gbuf_node_t *node,
                                         const scala_file_entry_t *fe) {
    if (!import_targetable_label(node->label) && strcmp(node->label, "Variable") != 0) {
        return;
    }
    size_t mod_len = strlen(fe->module_qn);
    const char *qn = node->qualified_name;
    if (strncmp(qn, fe->module_qn, mod_len) != 0 || qn[mod_len] != '.') {
        return;
    }
    const char *tail = qn + mod_len + SKIP_ONE;
    char key[PKGMAP_PATH_BUF];
    int n = snprintf(key, sizeof(key), "%s.%s", fe->namespace_name, node->name);
    if (strchr(tail, '.') || n < 0 || (size_t)n >= sizeof(key)) {
        return;
    }
    note_declaring_file(b, key, node->file_path);
}

/* A node is top-level when its QN is exactly <module QN>.<Name>, one segment
 * below the declaring file's module. Nested classes and methods carry deeper
 * QNs. Module and File nodes share those QN shapes but declare nothing
 * importable; a File node of a declaring file is instead a candidate for the
 * package's `import pkg._` target. */
static void scala_index_visit_node(const cbm_gbuf_node_t *node, void *ud) {
    scala_index_build_t *b = ud;
    if (!node || !node->label || !node->qualified_name || !node->file_path || !node->name ||
        strcmp(node->label, "Module") == 0 ||
        !cbm_gbuf_node_name_lookup(node)) { /* imports name it: never a typed-only node */
        return;
    }
    const scala_file_entry_t *fe =
        (const scala_file_entry_t *)cbm_ht_get(b->files, node->file_path);
    if (!fe) {
        return;
    }
    if (b->index->declaring && strcmp(node->label, "File") != 0) {
        scala_index_note_declaration(b, node, fe);
    }
    if (!b->symbols || fe->declares_only || !import_targetable_label(node->label)) {
        return;
    }
    if (strcmp(node->label, "File") == 0) {
        scala_index_note_package_file(b->index, fe->namespace_name, node);
        return;
    }
    size_t mod_len = strlen(fe->module_qn);
    const char *qn = node->qualified_name;
    if (strncmp(qn, fe->module_qn, mod_len) != 0 || qn[mod_len] != '.' || !qn[mod_len + 1] ||
        strchr(qn + mod_len + 1, '.')) {
        return;
    }
    const char *tail = qn + mod_len + 1;
    char key[PKGMAP_PATH_BUF];
    if (snprintf(key, sizeof(key), "%s.%s", fe->namespace_name, tail) >= (int)sizeof(key)) {
        return;
    }
    if (!b->index->symbols) {
        b->index->symbols = cbm_ht_create(CBM_SZ_256);
        if (!b->index->symbols) {
            return;
        }
    }
    const char *stored_key = cbm_ht_get_key(b->index->symbols, key);
    if (!stored_key) {
        char *owned = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, key);
        if (owned) {
            cbm_ht_set(b->index->symbols, owned, (void *)node); /* index owns key */
        }
        return;
    }
    if (cbm_ht_get(b->index->symbols, stored_key) != node) {
        cbm_ht_set(b->index->symbols, stored_key, (void *)&scala_toplevel_ambiguous);
    }
}

static void scala_index_free_file_entry(const char *key, void *value, void *ud) {
    (void)key; /* borrowed from the caller's rels array */
    (void)ud;
    scala_file_entry_t *fe = value;
    cbm_free(CBM_MEM_CLASS_OTHER, fe->namespace_name); /* module_qn lives in qn_arena */
    cbm_free(CBM_MEM_CLASS_OTHER, fe);
}

static void scala_index_free_symbol(const char *key, void *value, void *ud) {
    (void)value; /* borrowed gbuf node or the ambiguity marker */
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key); /* cbm_mem_strdup'd in scala_index_visit_node */
}

static void scala_index_free_package(const char *key, void *value, void *ud) {
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, value); /* File nodes are borrowed */
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

static void scala_index_free(cbm_scala_index_t *index) {
    if (!index) {
        return;
    }
    if (index->declaring) {
        cbm_ht_free(index->declaring);
        cbm_arena_destroy(&index->arena);
    }
    if (index->symbols) {
        cbm_ht_foreach(index->symbols, scala_index_free_symbol, NULL);
        cbm_ht_free(index->symbols);
    }
    if (index->packages) {
        cbm_ht_foreach(index->packages, scala_index_free_package, NULL);
        cbm_ht_free(index->packages);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, index);
}

/* Every file declaring a namespace contributes, not only Scala ones: a Scala
 * import routinely names a Java class of the same (mixed) package. */
static cbm_scala_index_t *scala_index_build(const cbm_pipeline_ctx_t *ctx,
                                            const char *const *namespaces, const char *const *rels,
                                            int count, bool for_scala, bool for_declarations) {
    scala_index_build_t b = {.ctx = ctx, .symbols = for_scala};
    b.index = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*b.index));
    if (!b.index) {
        return NULL;
    }
    if (for_declarations) {
        b.index->declaring = cbm_ht_create(CBM_SZ_1K);
        if (b.index->declaring) {
            cbm_arena_init(&b.index->arena);
        }
    }
    CBMArena qn_arena; /* the declaring files' module QNs, build-time only */
    cbm_arena_init(&qn_arena);
    for (int i = 0; i < count; i++) {
        if (!namespaces[i] || !namespaces[i][0] || !rels[i]) {
            continue;
        }
        if (!b.files) {
            b.files = cbm_ht_create(CBM_SZ_64);
            if (!b.files) {
                break;
            }
        }
        scala_file_entry_t *fe = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*fe));
        if (!fe) {
            continue;
        }
        fe->namespace_name = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, namespaces[i]);
        CBMLanguage lang = pkgmap_file_language(rels[i]);
        fe->declares_only = cbm_package_for_jvm_only(lang);
        fe->module_qn = cbm_fqn_module_source_lang(&qn_arena, ctx->project_name, rels[i], lang);
        if (!fe->namespace_name || !fe->module_qn) {
            scala_index_free_file_entry(rels[i], fe, NULL);
            continue;
        }
        for (char *p = fe->namespace_name; *p; p++) {
            if (*p == '\\' || *p == ':' || *p == '/') {
                *p = '.';
            }
        }
        void *prev = cbm_ht_set(b.files, rels[i], fe);
        if (prev) {
            scala_index_free_file_entry(rels[i], prev, NULL);
        }
        if (for_declarations) {
            note_file_names(&b, rels[i], fe, lang);
        }
    }
    if (!b.files) {
        cbm_arena_destroy(&qn_arena);
        scala_index_free(b.index);
        return NULL;
    }
    cbm_gbuf_foreach_node(ctx->gbuf, scala_index_visit_node, &b);
    cbm_ht_foreach(b.files, scala_index_free_file_entry, NULL);
    cbm_ht_free(b.files);
    cbm_arena_destroy(&qn_arena);
    return b.index;
}

/* ── Import maps ─────────────────────────────────────────────────── */

static int file_namespace_cmp(const void *left, const void *right) {
    const cbm_file_namespace_t *a = left;
    const cbm_file_namespace_t *b = right;
    return strcmp(a->rel_path, b->rel_path);
}

void cbm_pipeline_import_maps_build(const cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                    int file_count, const char *const *namespaces,
                                    CBMHashTable **namespace_map, cbm_scala_index_t **scala_index) {
    *namespace_map = NULL;
    *scala_index = NULL;
    if (!ctx || !ctx->gbuf || !files || !namespaces) {
        return;
    }
    /* The fresh files and the previous generation's clauses for the files this
     * pass does not re-extract (incremental routes only; the caller guarantees
     * the two sets are disjoint), by path as a full index lists them: an
     * import of a package takes the first of its files. */
    int stored = ctx->stored_namespaces ? ctx->stored_namespace_count : 0;
    size_t total = (size_t)file_count + (size_t)stored;
    cbm_file_namespace_t *all =
        cbm_calloc(CBM_MEM_CLASS_OTHER, (total ? total : SKIP_ONE) * sizeof(*all));
    const char **all_ns = cbm_calloc(CBM_MEM_CLASS_OTHER, (total ? total : 1) * sizeof(char *));
    const char **all_rels = cbm_calloc(CBM_MEM_CLASS_OTHER, (total ? total : 1) * sizeof(char *));
    if (!all || !all_ns || !all_rels) {
        cbm_free(CBM_MEM_CLASS_OTHER, all);
        cbm_free(CBM_MEM_CLASS_OTHER, all_ns);
        cbm_free(CBM_MEM_CLASS_OTHER, all_rels);
        return;
    }
    bool scala_importer = false;
    bool declaration_importer = false;
    for (int i = 0; i < file_count; i++) {
        all[i].namespace_name = (char *)namespaces[i];
        all[i].rel_path = files[i].rel_path;
        scala_importer = scala_importer || files[i].language == CBM_LANG_SCALA;
        declaration_importer =
            declaration_importer || cbm_import_names_declaration(files[i].language);
    }
    if (stored > 0) {
        memcpy(all + file_count, ctx->stored_namespaces, (size_t)stored * sizeof(*all));
        qsort(all, total, sizeof(*all), file_namespace_cmp);
    }
    for (size_t i = 0; i < total; i++) {
        all_ns[i] = all[i].namespace_name;
        all_rels[i] = all[i].rel_path;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, all);
    /* Only Scala, Java and Kotlin imports read the index; a corpus without
     * such an importer pays nothing for it. */
    if (scala_importer || declaration_importer) {
        *scala_index = scala_index_build(ctx, all_ns, all_rels, (int)total, scala_importer,
                                         declaration_importer);
    }
    /* Not for the namespace map, but their File nodes keep the package for the
     * next update. */
    for (size_t i = 0; i < total; i++) {
        if (all_ns[i] && all_rels[i] &&
            cbm_package_for_jvm_only(pkgmap_file_language(all_rels[i]))) {
            const cbm_gbuf_node_t *file = file_node_of(ctx->gbuf, ctx->project_name, all_rels[i]);
            if (file) {
                file_node_set_package(ctx, file->qualified_name, all_ns[i]);
            }
            all_ns[i] = NULL;
        }
    }
    *namespace_map = namespace_map_build(ctx, ctx->project_name, all_ns, all_rels, (int)total);
    cbm_free(CBM_MEM_CLASS_OTHER, all_ns);
    cbm_free(CBM_MEM_CLASS_OTHER, all_rels);
}

void cbm_pipeline_import_maps_free(CBMHashTable *namespace_map, cbm_scala_index_t *scala_index) {
    scala_index_free(scala_index);
    cbm_pipeline_namespace_map_free(namespace_map);
}
