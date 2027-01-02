#ifndef CBM_MCP_INTERNAL_H
#define CBM_MCP_INTERNAL_H

#include "foundation/index_policy.h"
#include "mcp/mcp.h"
#include "pipeline/pipeline.h" /* cbm_changed_hunk_t */
#include "store/store.h"       /* cbm_node_t */

#include <yyjson/yyjson.h>

/* Helpers of mcp.c that search_projects.c shares. */

/* A tool payload as text, NULL when out of memory; yyjson's block, free() it. */
char *cbm_mcp_payload_to_str(yyjson_mut_doc *doc);
/* What a word of the body counts in BM25; one of the other columns counts 1. */
#define CBM_MCP_BM25_BODY_WEIGHT 0.3

typedef struct {
    int64_t id;
    char *qualified_name;
    char *label;
    char *file_path;
    int start_line;
    int end_line;
    double rank;
    int exact; /* its name is the query: 2, in another case: 1, or not: 0 */
} cbm_mcp_bm25_row_t;

enum {
    CBM_MCP_BM25_TOKENS_MAX = 1024,
    /* Longest label spliced into the MATCH pre-filter; real labels are short
     * identifiers, so anything longer simply skips the pre-filter. */
    CBM_MCP_BM25_LABEL_MAX = 64,
    /* Room for "(<tokens>) AND label : \"<label>\"" around the token list. */
    CBM_MCP_BM25_MATCH_MAX = CBM_MCP_BM25_TOKENS_MAX + CBM_MCP_BM25_LABEL_MAX + 32,
};

/* The MATCH expression and the filters of a BM25 search, which its ranked and
 * its count query share. The strings are the caller's, except file_like. */
typedef struct {
    char tokens[CBM_MCP_BM25_TOKENS_MAX]; /* "a OR b OR c" */
    char match[CBM_MCP_BM25_MATCH_MAX];   /* ... scoped to the label */
    const char *project;
    const char *exact; /* a symbol of this name comes first */
    char *file_like;   /* free() it */
    const char *label;
    const char *kind;
    const char *ns;
    double label_weight;
    bool cut; /* `tokens` had no room for every word */
} cbm_mcp_bm25_t;

/* False when `query` holds no word to search for. Leaves `project` unset. */
bool cbm_mcp_bm25_prepare(cbm_mcp_bm25_t *q, const char *query, const char *file_pattern,
                          const char *label, const char *kind, const char *ns);
/* The rows of one page, best first, and how many there are on all of them
 * (`*saturated`: at least). Returns the row count, -1 when the store has no
 * full-text index; *rows is NULL when out of memory. */
int cbm_mcp_bm25_rank(struct sqlite3 *db, const cbm_mcp_bm25_t *q, int limit, int offset,
                      cbm_mcp_bm25_row_t **rows, int *total, bool *saturated);
void cbm_mcp_bm25_rows_free(cbm_mcp_bm25_row_t *rows, int count);

/* search_graph over every project of `cache_dir` (search_projects.c); NULL with
 * `*error` set when there is no answer. Several threads ask `cancel`. */
char *cbm_mcp_search_projects(cbm_store_cancel_fn cancel, void *cancel_context,
                              const char *cache_dir, const cbm_mcp_bm25_t *query, int limit,
                              int offset, bool tree, size_t max_bytes, const char **error);

/* White-box fault injection for deterministic cross-platform quarantine
 * safety tests. This header is internal and is not part of the MCP API. */
typedef bool (*cbm_mcp_quarantine_test_hook_fn)(void *context, const char *step);
typedef bool (*cbm_mcp_command_test_hook_fn)(void *context, const char *command);
#ifdef CBM_ENABLE_TEST_SEAMS
/* One-shot sample JSON string-copy allocation failure, not a backing-pool
 * growth event: 0 is next, 4 is fifth, -1 disables. Setting clears consumption. */
void cbm_mcp_doc_links_test_fail_sample_alloc_after(int successful_copies);
bool cbm_mcp_doc_links_test_sample_alloc_failed(void);

typedef void (*cbm_mcp_auto_index_count_test_hook_fn)(void *context);
#endif

void cbm_mcp_server_set_quarantine_test_hook(cbm_mcp_server_t *srv,
                                             cbm_mcp_quarantine_test_hook_fn hook, void *context);
void cbm_mcp_server_set_command_test_hook(cbm_mcp_server_t *srv, cbm_mcp_command_test_hook_fn hook,
                                          void *context);
void cbm_mcp_server_set_search_output_limit_for_test(cbm_mcp_server_t *srv, size_t limit);
#ifdef CBM_ENABLE_TEST_SEAMS
void cbm_mcp_server_set_auto_index_count_test_hook(cbm_mcp_server_t *srv,
                                                   cbm_mcp_auto_index_count_test_hook_fn hook,
                                                   void *context);
#endif
void cbm_mcp_server_set_search_scan_command_for_test(cbm_mcp_server_t *srv, const char *command);
void cbm_mcp_server_set_search_scan_timeout_for_test(cbm_mcp_server_t *srv, uint64_t timeout_ms,
                                                     bool override_set);
/* Parent directory for search_code's private cbm-search-XXXXXX scratch
 * (NULL restores cbm_tmpdir()). Tests point it at a private directory so a
 * scratch count cannot see other processes' entries in the shared temp dir.
 * The server borrows dir until it is reset or the server is freed. */
void cbm_mcp_server_set_search_scratch_dir_for_test(cbm_mcp_server_t *srv, const char *dir);
/* Remove, from the private cache's logs folder `logs_dir`, command outputs of
 * earlier processes: regular files named `.mcp-command-` plus the six
 * characters cbm_mkstemp fills in, older than a day relative to `now_s`
 * (seconds since the epoch). Nothing is followed, an unknown time (<= 0) keeps
 * the file, at most `max_removed` go per call, and only names of that shape
 * count toward the bound on how many are looked at. Returns how many went.
 * Production runs it once per process, never on TEMP. */
int cbm_mcp_sweep_stale_command_outputs(const char *logs_dir, int64_t now_s, int max_removed);
#ifdef CBM_ENABLE_TEST_SEAMS
/* search_scratch_close on a scratch built from these paths (NULL or empty =
 * absent; scan_path is the in-process scan output). */
void cbm_mcp_server_scratch_close_for_test(cbm_mcp_server_t *srv, const char *dir,
                                           const char *pattern_path, const char *filelist_path,
                                           const char *scan_path);
/* The next `count` owned deletes of an in-process scan output (scan-XXXXXX)
 * fail with EACCES, as a reader holding that file makes them fail on Windows. */
void cbm_mcp_set_scan_delete_failures_for_test(int count);
/* Nonzero: every search scratch file fails to open with this errno (0 = off). */
void cbm_mcp_set_scratch_file_errno_for_test(int error);
/* Scratch folders the server keeps for a retry, and that retry. */
int cbm_mcp_server_scratch_pending_for_test(cbm_mcp_server_t *srv);
void cbm_mcp_server_scratch_retry_for_test(cbm_mcp_server_t *srv);
/* The folder the once-per-process command-output sweep looks at in a test
 * build (empty = none; test builds never sweep the real cache), and a reset of
 * its once flag so the next server sweeps again. */
void cbm_mcp_set_command_sweep_dir_for_test(const char *logs_dir);
#endif
/* search_code's in-process scan of `filelist_path` (records separated as the
 * scoped list is written: NUL on POSIX, newline on Windows) into `out_path`.
 * Returns the scan cause in mcp_scan_cause_t order: 0 success, 1 command
 * failure, 3 output limit, 4 deadline, 5 cancelled. */
int cbm_mcp_search_scan_for_test(cbm_mcp_server_t *srv, const char *filelist_path,
                                 const char *pattern, bool use_regex, const char *out_path,
                                 size_t output_limit, uint64_t deadline_ms);

/* Release only the constructor-created pristine in-memory store. Public
 * cbm_mcp_server_new(NULL) semantics remain unchanged; daemon sessions use
 * this immediately before publication so idle sessions retain no SQLite DB. */
bool cbm_mcp_server_release_pristine_memory_store(cbm_mcp_server_t *srv);

/* Prepend one daemon-owned notice to a successful JSON-RPC tool response.
 * On success replaces and frees *response_io; on failure it is unchanged. */
bool cbm_mcp_jsonrpc_response_prepend_notice(char **response_io, const char *notice);

/* Encode the complete trusted policy on an internal worker request. Callers
 * must remove any untrusted field with the same name before invoking this. */
bool cbm_mcp_index_policy_add_to_args(yyjson_mut_doc *doc, yyjson_mut_val *root,
                                      const cbm_index_resource_policy_t *policy);
bool cbm_mcp_index_policy_from_internal_args(const char *args, cbm_index_resource_policy_t *policy,
                                             char *error, size_t error_size);
bool cbm_mcp_index_task_db_path(const char *args, char *path_out, size_t path_size);

/* Request-scoped facts a worker resource failure is reported against. One
 * supervised request can run several worker attempts (crash/hang recovery), and
 * serving_index_preserved describes the request, not only its last attempt:
 * it is true only when a servable index served the project when the request
 * began AND no attempt of the request committed to replacing it (the
 * publication fence, index_supervisor.h) AND that index is still servable. */
typedef struct {
    bool serving_index_existed;
    bool publication_committed;
} cbm_mcp_index_request_facts_t;

/* Capture the facts at the start of a request, before its first worker. */
void cbm_mcp_index_request_facts_begin(const char *args, cbm_mcp_index_request_facts_t *facts);
/* Fold one finished attempt into the request facts. */
void cbm_mcp_index_request_facts_record(cbm_mcp_index_request_facts_t *facts,
                                        const cbm_index_worker_result_t *worker_result);
/* NULL facts claim nothing: serving_index_preserved is then false. */
char *cbm_mcp_index_worker_resource_response(const char *args,
                                             const cbm_index_worker_result_t *worker_result,
                                             const cbm_mcp_index_request_facts_t *facts);

/* Encode a doc_candidates setting the user set to a boolean on an internal
 * worker request (the worker reads no config). Unset or unparseable adds no
 * key, so the worker's index mode decides. False only when encoding fails. */
bool cbm_mcp_index_doc_candidates_add_to_args(yyjson_mut_doc *doc, yyjson_mut_val *root,
                                              struct cbm_config *config);

typedef enum {
    CBM_INDEX_ATTEMPT_NONE = 0,
    CBM_INDEX_ATTEMPT_AVAILABLE,
    CBM_INDEX_ATTEMPT_CORRUPT,
} cbm_index_attempt_read_status_t;

bool cbm_mcp_index_attempt_begin(const char *project, const char *repo_path, const char *origin,
                                 const cbm_index_resource_policy_t *policy,
                                 bool watcher_observed_change, char attempt_id[33]);
bool cbm_mcp_index_attempt_transition(const char *project, const char *repo_path,
                                      const char *attempt_id, const char *state,
                                      const char *failure_code,
                                      const cbm_index_resource_violation_t *violation,
                                      bool generation_completed);
bool cbm_mcp_index_attempt_mark_watcher_change(const char *project, const char *attempt_id);
cbm_index_attempt_read_status_t cbm_mcp_index_attempt_add_status(yyjson_mut_doc *document,
                                                                 yyjson_mut_val *root,
                                                                 const char *project);
bool cbm_mcp_index_attempt_remove(const char *project);
void cbm_mcp_index_attempt_recover_abandoned(void);

#ifdef CBM_ENABLE_TEST_SEAMS
/* Called when a caller finds a project's record lock held and is about to
 * wait for it. */
typedef void (*cbm_index_attempt_lock_wait_hook_fn)(const char *project, void *context);
void cbm_mcp_index_attempt_set_lock_wait_hook_for_testing(cbm_index_attempt_lock_wait_hook_fn hook,
                                                          void *context);
/* Hold a project's record lock as a writer would; NULL on failure. */
void *cbm_mcp_index_attempt_lock_hold_for_testing(const char *project);
void cbm_mcp_index_attempt_lock_release_for_testing(void *held);
#endif

enum { CBM_MCP_DEFAULT_AUTO_INDEX_LIMIT = 50000 };

/* Count indexable files with the pipeline's native full-mode discovery policy,
 * without retaining per-file results. A false result means the count exceeded
 * file_limit or could not be established before the bounded deadline; every
 * such failure is fail-closed because this is the memory-admission guard. */
/* Map an internal resolver strategy (as recorded on a CALLS edge by
 * pass_calls.c) to the CLOSED public class published by trace_path's
 * include_evidence output: "lsp" | "language_rule" | "heuristic" |
 * "unresolved". "language_rule" is an engine that resolves by its own
 * language's rules (PHP, Perl, Ruby, C#) or a proven answer of the shared scope
 * layer. NULL only for a NULL/empty strategy.
 *
 * Exposed so tests/test_mcp.c can pin every strategy production can emit to a
 * known class — a new resolver KIND must fail there rather than leaking an
 * unmapped internal name into a user-visible field. */
const char *cbm_mcp_edge_strategy_class(const char *strategy);

bool cbm_mcp_auto_index_within_file_limit(const char *root_path, int file_limit,
                                          int *file_count_out);

/* True when the `ignore_worktrees` config key is on for this server (default
 * off). Callers pair it with cbm_git_is_linked_worktree() to decide whether an
 * automatic index of a linked worktree should be skipped. */
bool cbm_mcp_ignore_worktrees_enabled(const cbm_mcp_server_t *srv);

/* The same key when srv may have no store (the lifecycle hook). Never attaches
 * a store to srv and never creates the runtime store; reads it only when it
 * already exists. */
bool cbm_mcp_ignore_worktrees_runtime_enabled(const cbm_mcp_server_t *srv);

/* detect_changes seed scoping (#1363): does `node`'s line range overlap any
 * recorded hunk for `file`? Exposed for direct unit testing of the overlap
 * logic, independent of the git/subprocess/index plumbing around it. */
bool cbm_detect_node_in_hunks(const cbm_node_t *node, const cbm_changed_hunk_t *hunks,
                              int hunk_count, const char *file);

/* search_code Windows pre-scan optimization: only simple suffix globs can be
 * moved ahead of
 * Select-String without changing the existing full-path
 * PowerShell -like contract. Exposed for
 * direct boundary tests only. */
bool cbm_search_code_file_pattern_can_prefilter(const char *file_pattern);
bool cbm_search_code_windows_path_matches_prefilter(const char *path, const char *file_pattern);

/* Internal command builder exposed so tests can pin the PowerShell pipeline
 * ordering without
 * starting an external shell. */
void cbm_search_code_build_grep_cmd(char *cmd, size_t cmd_sz, bool use_regex, bool scoped,
                                    const char *file_pattern, const char *tmpfile,
                                    const char *filelist, const char *root_path);
#ifdef CBM_ENABLE_TEST_SEAMS
/* Reject opening one changed file while detect_changes fingerprints its live
 * snapshot. This makes otherwise platform-specific permission/read races
 * deterministic without changing production filesystem behavior. */
typedef bool (*cbm_mcp_snapshot_read_test_hook_fn)(void *context, const char *absolute_path);
void cbm_mcp_server_set_snapshot_read_test_hook(cbm_mcp_server_t *srv,
                                                cbm_mcp_snapshot_read_test_hook_fn hook,
                                                void *context);

/* Runs after get_code_snippet has read and verified a file's bytes and before
 * it slices them, so a test can write the file at exactly that point (#2585). */
typedef void (*cbm_mcp_snippet_capture_test_hook_fn)(void *context, const char *rel_path);
void cbm_mcp_server_set_snippet_capture_test_hook(cbm_mcp_server_t *srv,
                                                  cbm_mcp_snippet_capture_test_hook_fn hook,
                                                  void *context);

/* Runs before a cache-directory scan opens each project database, so a test
 * can cancel the request at an exact point of the scan (#2796). */
typedef void (*cbm_mcp_project_scan_test_hook_fn)(void *context, const char *db_file);
void cbm_mcp_server_set_project_scan_test_hook(cbm_mcp_server_t *srv,
                                               cbm_mcp_project_scan_test_hook_fn hook,
                                               void *context);

/* Filesystem PATH_MAX prevents a portable end-to-end fixture for multi-KiB
 * stored paths. This seam drives the normal search result ownership,
 * directory aggregation, and renderer pipeline with synthetic identities. */
char *cbm_mcp_render_search_rows_for_testing(const char *const *qualified_names,
                                             const char *const *file_paths, int row_count,
                                             bool json_format);

/* Drive the production raw-source slicer and renderer without relying on an
 * external grep/PowerShell text decoder. This keeps malformed-byte paging
 * deterministic on every test platform. */
char *cbm_mcp_render_raw_preview_for_testing(const char *content, bool content_offset_set,
                                             size_t content_offset, bool json_format);

/* Exercise search_graph's semantic continuation metadata without allocating
 * a 100k-row vector fixture. The production emitters remain the code under
 * test; this seam only supplies their already-ranked page descriptor. */
char *cbm_mcp_render_semantic_paging_for_testing(int total, int offset, int returned, int limit,
                                                 bool total_exact, bool json_format);
#endif

/* Lists the ADR nodes of the project, the ADR files the repository already
 * has, on `root`: "records" by file path (name, title, status, file,
 * supersedes, superseded_by) and their counts. Adds nothing when there are
 * none. Returns their total, or CBM_NOT_FOUND with "records_status" set when
 * the store could not be read. */
int cbm_mcp_adr_records_add(yyjson_mut_doc *doc, yyjson_mut_val *root, cbm_store_t *store,
                            const char *project, int offset, int limit);

#endif
