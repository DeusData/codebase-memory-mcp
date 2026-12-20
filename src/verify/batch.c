/* Local CLI only. Neither paths nor persistence can be enabled by an MCP request. */
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/str_util.h"
#include "verify/api.h"
#include "verify/ledger.h"
#include <stdio.h>
#include <string.h>

static char *read_manifest(const char *path) {
    enum { MAX_MANIFEST = 2 * 1024 * 1024 };
    FILE *f = cbm_fopen(path, "rb");
    if (!f)
        return NULL;
    char *bytes = cbm_alloc(CBM_MEM_CLASS_OTHER, MAX_MANIFEST + 1U);
    size_t read = bytes ? fread(bytes, 1, MAX_MANIFEST + 1U, f) : 0;
    bool complete = read && read <= MAX_MANIFEST && !ferror(f) && !memchr(bytes, 0, read);
    if (fclose(f) != 0 || !complete) {
        cbm_free(CBM_MEM_CLASS_OTHER, bytes);
        return NULL;
    }
    bytes[read] = 0;
    return bytes;
}

static cbm_store_t *open_index(const char *project) {
    char path[4096];
    const char *root = cbm_resolve_cache_dir();
    if (!root || !cbm_validate_project_name(project))
        return NULL;
    int n = snprintf(path, sizeof(path), "%s/%s.db", root, project);
    return n > 0 && (size_t)n < sizeof(path) ? cbm_store_open_path_query(path) : NULL;
}

int cbm_verify_batch_cli(int argc, char **argv) {
    if ((argc != 4 && argc != 6) || !*argv[1] || strcmp(argv[2], "--args-file") ||
        (argc == 6 && strcmp(argv[4], "--project"))) {
        fprintf(stderr, "usage: cli verify --ledger PATH --args-file MANIFEST [--project NAME]\n");
        return 3;
    }
    const char *project = argc == 6 ? argv[5] : NULL;
    cbm_store_t *store = project ? open_index(project) : NULL;
    if (project && !store) {
        fprintf(stderr, "verification requires an existing project index\n");
        return 3;
    }
    int code = 3;
    char *manifest = read_manifest(argv[3]);
    char *output = manifest ? hv_ledger_run(argv[1], manifest, store, project, &code) : NULL;
    if (store)
        cbm_store_close(store);
    if (!output)
        fprintf(stderr, "verification could not load manifest or produce a report\n");
    else if (puts(output) == EOF)
        code = 3;
    cbm_free(CBM_MEM_CLASS_OTHER, output);
    cbm_free(CBM_MEM_CLASS_OTHER, manifest);
    return code;
}
