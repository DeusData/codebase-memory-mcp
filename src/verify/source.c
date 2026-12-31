/* Bind a source theorem to the bytes from one read of a tracked project file.
 * No source text is returned to the caller of the public verification tool. */
#include "foundation/compat.h"
#include "foundation/json_writer.h"
#include "foundation/platform.h"
#include "foundation/compat_fs.h"
#include "foundation/sha256.h"
#include "foundation/workspace.h"
#include "verify/source.h"
#include "verify/slice.h"
#include <stdlib.h>
#include <string.h>

static bool relative_path(const char *path) {
    if (!path || !*path || strchr(path, '\\') || strchr(path, ':'))
        return false;
    while (*path) {
        size_t n = strcspn(path, "/");
        if (n == 0 || (n == 1 && path[0] == '.') || (n == 2 && !memcmp(path, "..", 2)))
            return false;
        if (!path[n])
            return true;
        path += n + 1;
    }
    return false;
}

static hv_snapshot capture_error(const char *status, const char *reason) {
    return (hv_snapshot){.status = status, .reason = reason};
}

static hv_snapshot read_tracked(const char *root, const char *file, const cbm_file_hash_t *hash,
                                int64_t limit) {
    char path[4096];
    int written = snprintf(path, sizeof(path), "%s/%s", root, file);
    if (written <= 0 || (size_t)written >= sizeof(path) || !cbm_path_within_root(root, path))
        return capture_error("unavailable", "file outside project or unavailable");
    if (hash->size <= 0 || hash->size > limit)
        return capture_error("unsupported", "empty file or file exceeds profile budget");
    size_t n = (size_t)hash->size;
    char *bytes = cbm_alloc(CBM_MEM_CLASS_OTHER, n + 1);
    FILE *f = bytes ? cbm_fopen(path, "rb") : NULL;
    if (!f) {
        cbm_free(CBM_MEM_CLASS_OTHER, bytes);
        return capture_error("unavailable", "cannot read tracked file");
    }
    size_t got = fread(bytes, 1, n + 1, f);
    bool exact = got == n && !ferror(f);
    if (fclose(f) != 0)
        exact = false;
    char digest[CBM_SHA256_HEX_LEN + 1];
    if (exact)
        cbm_sha256_hex(bytes, n, digest);
    if (!exact || !hash->sha256 || strcmp(digest, hash->sha256) || memchr(bytes, 0, n)) {
        cbm_free(CBM_MEM_CLASS_OTHER, bytes);
        return capture_error("stale", "indexed bytes unavailable or changed");
    }
    bytes[n] = 0;
    return (hv_snapshot){.source = bytes};
}

hv_snapshot hv_capture(cbm_store_t *store, const char *project, const char *file,
                       const char *symbol, const char *qn) {
    if (!relative_path(file))
        return capture_error("input_error", "expected a relative file path");
    cbm_project_t proj = {0};
    cbm_coverage_meta_t meta = {0};
    cbm_coverage_row_t *rows = NULL;
    int count = 0;
    cbm_file_hash_t hash = {0};
    hv_snapshot result =
        capture_error("unavailable", "missing, incomplete or inconsistent index coverage");
    if (!store || !project || cbm_store_exec(store, "BEGIN DEFERRED") != CBM_STORE_OK)
        return capture_error("unavailable", "cannot pin project snapshot");
    if (cbm_store_get_project(store, project, &proj) == CBM_STORE_OK && proj.root_path &&
        proj.indexed_at && cbm_store_coverage_meta_get(store, project, &meta) == CBM_STORE_OK &&
        meta.generation && !strcmp(proj.indexed_at, meta.generation) &&
        meta.hash_records_complete && meta.recording_status &&
        !strcmp(meta.recording_status, "complete") &&
        cbm_store_coverage_get_path(store, project, file, &rows, &count) == CBM_STORE_OK &&
        count == 0 && cbm_store_get_file_hash(store, project, file, &hash) == CBM_STORE_OK) {
        result = read_tracked(proj.root_path, file, &hash, qn ? 4 * 1024 * 1024 : HV_SOURCE_BYTES);
        if (result.source && qn) {
            char *slice = NULL;
            int first = 0;
            bool ok = hv_extract_model(store, project, file, symbol, qn, result.source, &slice,
                                       &first, NULL, 0);
            cbm_free(CBM_MEM_CLASS_OTHER, result.source);
            if (ok) {
                result.source = slice;
                result.start_line = first;
                memcpy(result.file_digest, hash.sha256, sizeof(result.file_digest));
            } else
                result = capture_error("unsupported",
                                       "cannot isolate one undecorated indexed function span");
        }
        if (result.source && cbm_store_generation(store, result.store_generation,
                                                  sizeof(result.store_generation)) == CBM_STORE_OK)
            result.generation = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, meta.generation);
    }
    if (cbm_store_rollback(store) != CBM_STORE_OK || (result.source && !result.generation)) {
        cbm_free(CBM_MEM_CLASS_OTHER, result.source);
        cbm_free(CBM_MEM_CLASS_OTHER, result.generation);
        result = capture_error("unavailable", "incomplete snapshot");
    }
    cbm_store_clear_file_hash(&hash);
    cbm_store_free_coverage(rows, count);
    cbm_store_coverage_meta_clear(&meta);
    safe_str_free(&proj.name);
    safe_str_free(&proj.indexed_at);
    safe_str_free(&proj.root_path);
    return result;
}
