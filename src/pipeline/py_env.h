/*
 * py_env.h — types of the libraries a Python project uses, read from the
 * virtual environment inside the project.
 *
 * A call on an object a library made (`Session().scalars(q)`) has no type in
 * the project's own files, so the call resolver guesses its target by name.
 * This step reads the declarations of the library modules the project imports
 * (and what those need: re-exports, base classes, return and field types) and
 * adds them to the definitions the Python engine builds its registry from.
 *
 * The declarations serve as types only: no library symbol becomes a graph
 * node, and none reaches the name-based registry. A file of the environment is
 * parsed, never run. Without an environment nothing changes.
 */
#ifndef CBM_PIPELINE_PY_ENV_H
#define CBM_PIPELINE_PY_ENV_H

#include "cbm.h"
#include "foundation/arena.h"
#include "foundation/sha256.h"
#include "lsp/go_lsp.h" /* CBMLSPDef */
#include "pipeline/pipeline_internal.h"

/* What an update knows of the project besides the files it reads again. */
typedef struct {
    const cbm_file_info_t *files; /* every file of the project */
    int file_count;
    const CBMLSPDef *defs; /* the definitions of the files it does not read */
    int def_count;
} cbm_py_env_rest_t;

/* Append the library definitions to *defs (malloc'd, as cbm_pxc_collect_all_defs
 * returns it) and give the project's own definitions the library types they
 * name. def_starts: the first definition of each file, file_count + 1 entries.
 * rest: NULL when `files` is the whole project; else only the modules that the
 * types `files` can meet lead to are read. Strings go to `arena`. On any failure
 * *defs stays as it was. */
void cbm_py_env_add_defs(const cbm_pipeline_ctx_t *ctx, CBMArena *arena, CBMFileResult **cache,
                         const cbm_file_info_t *files, int file_count, int worker_count,
                         const int *def_starts, const cbm_py_env_rest_t *rest, CBMLSPDef **defs,
                         int *def_count);

/* A digest of what the environments of the project hold: their places, the names
 * in their site-packages (a distribution's has its version), and the file list of
 * a distribution installed from a directory or a repository, whose version may
 * stay. No times and no absolute paths: equal environments of two machines have
 * one digest. `text` (nullable) gets a line for a reader, ".venv, Python 3.13, 24
 * packages". False: the project has no environment. */
bool cbm_py_env_digest(const char *repo_path, const cbm_file_info_t *files, int file_count,
                       char out[CBM_SHA256_HEX_LEN + 1], char *text, size_t text_size);

#endif
