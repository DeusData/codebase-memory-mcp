/*
 * http_server.c — Routing + endpoint handlers for the graph UI.
 *
 * Transport (sockets, parsing, limits) lives in httpd.c; this file owns
 * the routes and their handlers:
 *   GET /             → embedded index.html
 *   GET /assets/...   → embedded JS/CSS
 *   POST /rpc         → JSON-RPC dispatch via own cbm_mcp_server_t
 *   OPTIONS /rpc      → CORS preflight (for vite dev on :5173)
 *   GET/POST /api/... → UI support endpoints (layout, index, browse, …)
 *   *                 → 404
 *
 * Runs in a background pthread. Binds to 127.0.0.1 only (see httpd.c).
 * Has its own cbm_mcp_server_t with a separate SQLite connection (WAL reader).
 */
#include "ui/http_server.h"
#include "ui/httpd.h"
#include "ui/activity.h"
#include "pipeline/pipeline.h" /* canonical project identity for job logs */
#include "ui/embedded_assets.h"
#include "ui/layout3d.h"
#include "ui/atlas.h"
#include "mcp/mcp.h"
#include "mcp/mcp_internal.h" /* cbm_mcp_adr_records_add */
#include "store/store.h"
#include "pipeline/pass_cross_repo.h"
#include "watcher/watcher.h"
#include "cli/cli.h"
#include "cli/runtime_settings.h"
#include "git/git_context.h"

#if defined(HAVE_LIBGIT2)
#include <git2.h> /* git_repository_open, git_remote_lookup, git_remote_url */
#endif
/* pipeline.h no longer needed — indexing runs as subprocess */
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/json_writer.h"
#include "foundation/platform.h"
#include "foundation/secure_random.h"
#include "foundation/sha256.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/str_util.h"
#include "foundation/compat_thread.h"
#include "foundation/subprocess.h" /* cbm_build_win_cmdline — shared MS-CRT arg quoting */
#include "foundation/win_utf8.h"   /* cbm_utf8_to_wide — CreateProcessW wide cmdline (#423/#20) */
#include "foundation/workspace.h"

#include <sqlite3/sqlite3.h>
#include <yyjson/yyjson.h>

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdatomic.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include <windows.h>
#include <process.h>
#include <psapi.h>    /* GetProcessMemoryInfo */
#include <tlhelp32.h> /* CreateToolhelp32Snapshot, Process32First/Next */
#else
#include <sys/stat.h>
#include <unistd.h>
#include <sys/wait.h>
#endif
#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif
#ifdef __FreeBSD__
#include <sys/types.h>
#include <sys/sysctl.h>
#endif

/* ── Constants ────────────────────────────────────────────────── */

#ifndef CBM_VERSION
#define CBM_VERSION "dev"
#endif

/* Max JSON-RPC request body size (1 MB) — transport enforces the same cap. */
#define MAX_BODY_SIZE CBM_HTTP_MAX_BODY

/* ── CORS: only allow localhost origins (blocks remote website attacks) ────── */

/* Per-request CORS header buffers. Updated at the start of each dispatch.
 * The server handles requests sequentially on one thread (see httpd.h),
 * which makes these statics safe. */
static char g_cors[256];      /* CORS headers only */
static char g_cors_json[512]; /* CORS + Content-Type: application/json */
static char g_cors_html[512]; /* CORS + Content-Type: text/html */

static bool origin_is_same_server(const char *origin, int port) {
    char expected[128];
    int length = snprintf(expected, sizeof(expected), "http://127.0.0.1:%d", port);
    if (length > 0 && (size_t)length < sizeof(expected) && strcmp(origin, expected) == 0)
        return true;
    length = snprintf(expected, sizeof(expected), "http://localhost:%d", port);
    return length > 0 && (size_t)length < sizeof(expected) && strcmp(origin, expected) == 0;
}

static bool origin_matches_host(const char *origin, const char *host, int port) {
    /* Two literal loopback forms only — spelled out so the static URL audit
     * sees the complete URL each branch can produce. */
    char expected[128];
    int length = strncmp(host, "localhost", 9) == 0
                     ? snprintf(expected, sizeof(expected), "http://localhost:%d", port)
                     : snprintf(expected, sizeof(expected), "http://127.0.0.1:%d", port);
    return length > 0 && (size_t)length < sizeof(expected) && strcmp(origin, expected) == 0;
}

/* Foreign origins are rejected before this runs. Reflect only the exact
 * same-server origin; a different localhost port is a different principal. */
static void update_cors(const cbm_http_req_t *req, int port) {
    if (req->origin[0] != '\0' && origin_is_same_server(req->origin, port)) {
        snprintf(g_cors, sizeof(g_cors),
                 "Access-Control-Allow-Origin: %s\r\n"
                 "Access-Control-Allow-Methods: POST, GET, DELETE, OPTIONS\r\n"
                 "Access-Control-Allow-Headers: Content-Type\r\n",
                 req->origin);
    } else {
        /* No Access-Control-Allow-Origin → browser blocks cross-origin access */
        snprintf(g_cors, sizeof(g_cors),
                 "Access-Control-Allow-Methods: POST, GET, DELETE, OPTIONS\r\n"
                 "Access-Control-Allow-Headers: Content-Type\r\n");
    }
    snprintf(g_cors_json, sizeof(g_cors_json), "%sContent-Type: application/json\r\n", g_cors);
    snprintf(g_cors_html, sizeof(g_cors_html), "%sContent-Type: text/html; charset=utf-8\r\n",
             g_cors);
}

enum {
    HTTP_LANG_PRIMARY_LEN = 2,
    HTTP_QVALUE_MIN = 0,
    HTTP_QVALUE_MAX = 1000,
    HTTP_QVALUE_FIRST_FRAC_SCALE = 100,
    HTTP_QVALUE_RADIX = 10,
    HTTP_QVALUE_DECIMAL_POS = 1,
    HTTP_QVALUE_FRAC_START = 2,
    HTTP_QVALUE_MAX_LEN = 5,
};

static bool is_http_ows(char ch) {
    return ch == ' ' || ch == '\t';
}

static char ascii_lower(char ch) {
    return (ch >= 'A' && ch <= 'Z') ? (char)(ch + ('a' - 'A')) : ch;
}

static bool is_ascii_alnum(char ch) {
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9');
}

static void trim_http_ows(const char **start, const char **end) {
    while (*start < *end && is_http_ows(**start)) {
        (*start)++;
    }
    while (*end > *start && is_http_ows((*end)[-1])) {
        (*end)--;
    }
}

/* Match primary subtag "en" or "zh" on a BCP 47 tag boundary (len == 2 or
 * '-' followed by non-empty ASCII alphanumeric subtags). Case-insensitive. */
static const char *match_supported_ui_lang(const char *tag, const char *end) {
    if (end <= tag || (size_t)(end - tag) < HTTP_LANG_PRIMARY_LEN) {
        return NULL;
    }

    char c0 = ascii_lower(tag[0]);
    char c1 = ascii_lower(tag[1]);
    const char *lang = NULL;
    if (c0 == 'z' && c1 == 'h') {
        lang = "zh";
    } else if (c0 == 'e' && c1 == 'n') {
        lang = "en";
    } else {
        return NULL;
    }

    const char *cursor = tag + HTTP_LANG_PRIMARY_LEN;
    while (cursor < end) {
        if (*cursor != '-') {
            return NULL;
        }
        cursor++;
        const char *sub_start = cursor;
        while (cursor < end && is_ascii_alnum(*cursor)) {
            cursor++;
        }
        if (cursor == sub_start) {
            return NULL;
        }
    }
    return lang;
}

/* Parse an RFC 9110 section 12.4.2 qvalue into integer milli-weights [0, 1000]:
 *   qvalue = ( "0" [ "." 0*3DIGIT ] ) / ( "1" [ "." 0*3("0") ] ) */
static bool parse_http_qvalue(const char *val, const char *end, int *out_q) {
    if (end <= val) {
        return false;
    }
    size_t len = (size_t)(end - val);

    if (val[0] == '1') {
        if (len == 1) {
            *out_q = HTTP_QVALUE_MAX;
            return true;
        }
        if (val[HTTP_QVALUE_DECIMAL_POS] != '.' || len > HTTP_QVALUE_MAX_LEN) {
            return false;
        }
        for (size_t i = HTTP_QVALUE_FRAC_START; i < len; i++) {
            if (val[i] != '0') {
                return false;
            }
        }
        *out_q = HTTP_QVALUE_MAX;
        return true;
    }

    if (val[0] == '0') {
        if (len == 1) {
            *out_q = HTTP_QVALUE_MIN;
            return true;
        }
        if (val[HTTP_QVALUE_DECIMAL_POS] != '.' || len > HTTP_QVALUE_MAX_LEN) {
            return false;
        }
        int q = HTTP_QVALUE_MIN;
        int scale = HTTP_QVALUE_FIRST_FRAC_SCALE;
        for (size_t i = HTTP_QVALUE_FRAC_START; i < len; i++) {
            if (val[i] < '0' || val[i] > '9') {
                return false;
            }
            q += (val[i] - '0') * scale;
            scale /= HTTP_QVALUE_RADIX;
        }
        *out_q = q;
        return true;
    }

    return false;
}

/* Parse ';'-separated parameters on a single Accept-Language entry.
 * Non-q parameters are ignored; a missing q defaults to HTTP_QVALUE_MAX.
 * Returns false if a q parameter is malformed or duplicated. */
static bool parse_accept_lang_q(const char *params, const char *end, int *out_q) {
    int q = HTTP_QVALUE_MAX;
    bool seen_q = false;
    const char *cursor = params;

    while (cursor < end) {
        const char *semi = memchr(cursor, ';', (size_t)(end - cursor));
        const char *param_end = semi ? semi : end;
        const char *param_start = cursor;
        trim_http_ows(&param_start, &param_end);

        if (param_start < param_end) {
            const char *eq = memchr(param_start, '=', (size_t)(param_end - param_start));
            const char *name_start = param_start;
            const char *name_end = eq ? eq : param_end;
            trim_http_ows(&name_start, &name_end);

            if ((name_end - name_start) == 1 && ascii_lower(*name_start) == 'q') {
                if (seen_q || !eq) {
                    return false;
                }
                const char *val_start = eq + 1;
                const char *val_end = param_end;
                trim_http_ows(&val_start, &val_end);
                if (!parse_http_qvalue(val_start, val_end, &q)) {
                    return false;
                }
                seen_q = true;
            }
        }

        cursor = semi ? semi + 1 : end;
    }

    *out_q = q;
    return true;
}

const char *cbm_ui_detect_lang(const char *accept_language) {
    if (!accept_language || accept_language[0] == '\0') {
        return "en";
    }

    const char *best_lang = "en";
    int best_q = HTTP_QVALUE_MIN;
    const char *cursor = accept_language;

    while (*cursor != '\0') {
        const char *comma = strchr(cursor, ',');
        const char *item_end = comma ? comma : cursor + strlen(cursor);
        const char *semi = memchr(cursor, ';', (size_t)(item_end - cursor));
        const char *tag_start = cursor;
        const char *tag_end = semi ? semi : item_end;
        trim_http_ows(&tag_start, &tag_end);

        const char *lang = match_supported_ui_lang(tag_start, tag_end);
        if (lang) {
            int q = HTTP_QVALUE_MAX;
            bool ok = semi ? parse_accept_lang_q(semi + 1, item_end, &q) : true;
            if (ok && q > best_q) {
                best_q = q;
                best_lang = lang;
            }
        }

        if (!comma) {
            break;
        }
        cursor = comma + 1;
    }

    return best_lang;
}

static void handle_ui_config(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    const char *lang = NULL;
    char cache_dir[1024];
    snprintf(cache_dir, sizeof(cache_dir), "%s", cbm_resolve_cache_dir());
    cbm_config_t *cfg = cbm_config_open(cache_dir);
    if (cfg) {
        const char *pinned = cbm_config_get(cfg, CBM_CONFIG_UI_LANG, "auto");
        if (strcmp(pinned, "zh") == 0 || strcmp(pinned, "en") == 0) {
            lang = pinned;
        }
    }

    char lang_buf[8];
    snprintf(lang_buf, sizeof(lang_buf), "%s",
             lang ? lang : cbm_ui_detect_lang(req->accept_language));
    if (cfg) {
        cbm_config_close(cfg);
    }
    /* upstream_issues_url: where the missed-coverage callout (#963) sends
     * edge-case reports. Served from the backend on purpose — the UI security
     * audit forbids hardcoded external URLs in graph-ui source (external
     * targets must come from an auditable backend response, same pattern as
     * the /api/repo-info deep-links). */
    cbm_http_replyf(c, 200, g_cors_json,
                    "{\"lang\":\"%s\",\"version\":\"%s\",\"upstream_issues_url\":\"%s\"}", lang_buf,
                    CBM_VERSION, "https://github.com/DeusData/codebase-memory-mcp/issues/new");
}

/* ── Server state ─────────────────────────────────────────────── */

#define MAX_INDEX_JOBS 4
/* Capacity of the buffer POST /api/index resolves the root into, and of the
 * job field that buffer is copied to: the job carries the resolved string
 * whole, so the path handed to the daemon is the one the route checked. */
#define INDEX_JOB_ROOT_CAP 4096
#define INDEX_JOB_ERROR_CAP 256
/* GET /api/index-status sizes its body from the table: per entry the framing
 * below ({"slot":N,"status":"indexing","path":"","error":""} and a separator,
 * well under 64 bytes) plus both strings at cbm_json_escape's widest expansion,
 * six bytes for a control character (\u00XX). */
#define INDEX_STATUS_ENTRY_FRAMING 64
#define JSON_ESCAPE_MAX_EXPANSION 6

enum {
    HTTP_RUN_IDLE = 0,
    HTTP_RUN_SCHEDULED = 1,
    HTTP_RUN_RUNNING = 2,
    HTTP_RUN_COMPLETED = 3,
};

typedef struct {
    cbm_http_server_t *server;
    char root_path[INDEX_JOB_ROOT_CAP]; /* resolved form, see handle_index_start */
    char project_name[256];
    atomic_int status; /* 0=idle, 1=running, 2=done, 3=error */
    char error_msg[INDEX_JOB_ERROR_CAP];
    cbm_thread_t thread;
    bool thread_started;
    atomic_int completed;
} index_job_t;

struct cbm_http_server {
    cbm_httpd_t *listener;
    cbm_mcp_server_t *mcp;       /* own MCP server instance (read-only) */
    struct cbm_watcher *watcher; /* external watcher ref (not owned) */
    cbm_http_index_executor_fn index_executor;
    void *index_executor_context;
    cbm_http_project_mutation_begin_fn mutation_begin;
    cbm_http_project_mutation_end_fn mutation_end;
    void *mutation_context;
    index_job_t index_jobs[MAX_INDEX_JOBS];
    atomic_int stop_flag;
    atomic_int run_state;
    int port;
    bool listener_ok;
    uint8_t readiness_secret[CBM_SHA256_DIGEST_LEN];
    bool readiness_secret_set;
};

/* ── Serve embedded asset ─────────────────────────────────────── */

/* Content-Security-Policy for the served UI. The directives live in
 * http_server.h (CBM_UI_CSP_VALUE) so the loopback-only contract is testable. */
#define CBM_UI_CSP "Content-Security-Policy: " CBM_UI_CSP_VALUE "\r\n"

static bool serve_embedded(cbm_http_conn_t *c, const char *path) {
    const cbm_embedded_file_t *f = cbm_embedded_lookup(path);
    if (!f)
        return false;

    /* Build headers with correct Content-Type for this asset */
    char hdrs[1024];
    snprintf(hdrs, sizeof(hdrs),
             "%sContent-Type: %s\r\n"
             "Cache-Control: public, max-age=31536000, immutable\r\n"
             "X-Content-Type-Options: nosniff\r\n" CBM_UI_CSP,
             g_cors, f->content_type);

    cbm_http_reply_buf(c, 200, hdrs, f->data, (size_t)f->size);
    return true;
}

/* Build DB path for a project: <cache_dir>/<project>.db */
static void db_path_for_project(const char *project, char *buf, size_t bufsz) {
    if (!cbm_validate_project_name(project)) {
        buf[0] = '\0';
        return;
    }
    const char *dir = cbm_resolve_cache_dir();
    if (!dir) {
        dir = cbm_shared_tmpdir();
    }
    snprintf(buf, bufsz, "%s/%s.db", dir, project);
}

/* ── Git remote → GitHub deep-link base (/api/repo-info) ───────── */

/* Return a copy of `url` with any "user[:password]@" userinfo removed from the
 * scheme://authority form, so credentials are never echoed back to the client.
 * scp-style (git@host:path) is returned unchanged: "git" there is a login name,
 * not a secret. malloc'd copy, or NULL when url is NULL. Caller frees. */
char *cbm_ui_git_strip_credentials(const char *url) {
    if (!url)
        return NULL;
    const char *sep = strstr(url, "://");
    if (!sep)
        return strdup(url); /* scp-style / opaque — no scheme userinfo to strip */
    const char *authority = sep + 3;
    const char *slash = strchr(authority, '/');
    const char *at = strchr(authority, '@');
    if (!at || (slash && at > slash))
        return strdup(url); /* '@' is in the path, not the authority → no creds */
    size_t prefix = (size_t)(authority - url); /* "scheme://" */
    const char *rest = at + 1;
    size_t out_len = prefix + strlen(rest) + 1;
    char *out = malloc(out_len);
    if (!out)
        return NULL;
    memcpy(out, url, prefix);
    memcpy(out + prefix, rest, strlen(rest) + 1);
    return out;
}

/* Normalize a git remote URL (scp-style, ssh://, https://) to a canonical
 * "https://host/org/repo" web base with any trailing ".git" and any embedded
 * credentials removed. Returns an OTHER-owned string or NULL if the shape isn't
 * recognized. Release with cbm_free(CBM_MEM_CLASS_OTHER, result). */
char *cbm_ui_git_web_base(const char *url) {
    if (!url || !url[0])
        return NULL;
    char host_path[1024] = {0}; /* "host/org/repo" */
    if (strncmp(url, "git@", 4) == 0) {
        const char *at = url + 4;
        const char *colon = strchr(at, ':');
        if (!colon)
            return NULL;
        snprintf(host_path, sizeof(host_path), "%.*s/%s", (int)(colon - at), at, colon + 1);
    } else {
        const char *p = strstr(url, "://");
        if (!p)
            return NULL;
        p += 3;
        const char *at = strchr(p, '@'); /* strip any embedded credentials */
        if (at)
            p = at + 1;
        snprintf(host_path, sizeof(host_path), "%s", p);
    }
    size_t l = strlen(host_path);
    if (l > 4 && strcmp(host_path + l - 4, ".git") == 0)
        host_path[l - 4] = '\0';
    l = strlen(host_path);
    if (l > 0 && host_path[l - 1] == '/')
        host_path[l - 1] = '\0';
    size_t out_sz = strlen(host_path) + 9; /* "https://" (8) + NUL */
    char *out = cbm_alloc(CBM_MEM_CLASS_OTHER, out_sz);
    if (!out)
        return NULL;
    /* Legitimate GitHub blob-URL construction, not a network call — the scheme
     * is https-forced here so the frontend deep-link can never be downgraded.
     * Allow-listed in scripts/security-allowlist.txt (URL:https://%s). */
    snprintf(out, out_sz, "https://%s", host_path);
    return out;
}

/* Read the "origin" remote URL for the repo at root_path. malloc'd or NULL.
 * libgit2 is initialized once at process start by cbm_alloc_init() (which also
 * binds its allocator to mimalloc) — do NOT git_libgit2_init()/shutdown() here:
 * a per-request shutdown could drop the global refcount and tear down that
 * allocator binding mid-process. */
static char *git_origin_remote_url(const char *root_path) {
#if defined(HAVE_LIBGIT2)
    git_repository *repo = NULL;
    char *out = NULL;
    if (git_repository_open(&repo, root_path) == 0) {
        git_remote *rem = NULL;
        if (git_remote_lookup(&rem, repo, "origin") == 0) {
            const char *u = git_remote_url(rem);
            if (u)
                out = strdup(u);
            git_remote_free(rem);
        }
        git_repository_free(repo);
    }
    return out;
#else
    (void)root_path;
    return NULL;
#endif
}

/* GET /api/repo-info?project=NAME → { root_path, branch, remote_url, web_base,
 * blob_base }. blob_base is "<web_base>/blob/<branch>" ready for the frontend to
 * append "/<file_path>#L<start>-L<end>". remote_url is credential-stripped;
 * fields are empty strings when unknown (e.g. no git remote). */
static void handle_repo_info(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    if (!cbm_http_query_param(req->query, "project", project, (int)sizeof(project)) ||
        project[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing project parameter\"}");
        return;
    }

    char db_path[1024];
    db_path_for_project(project, db_path, sizeof(db_path));
    if (db_path[0] == '\0' || !cbm_file_exists(db_path)) {
        cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"project not found\"}");
        return;
    }
    cbm_store_t *store = cbm_store_open_path_query(db_path);
    if (!store) {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"cannot open store\"}");
        return;
    }

    char root_path[1024] = {0};
    cbm_project_t proj;
    memset(&proj, 0, sizeof(proj));
    if (cbm_store_get_project(store, project, &proj) == CBM_STORE_OK && proj.root_path) {
        snprintf(root_path, sizeof(root_path), "%s", proj.root_path);
    }
    cbm_project_free_fields(&proj);
    cbm_store_close(store);

    char branch[256] = {0};
    if (root_path[0]) {
        cbm_git_context_t gctx;
        memset(&gctx, 0, sizeof(gctx));
        if (cbm_git_context_resolve(root_path, &gctx) == 0 && gctx.branch) {
            snprintf(branch, sizeof(branch), "%s", gctx.branch);
        }
        cbm_git_context_free(&gctx);
    }

    char *remote = root_path[0] ? git_origin_remote_url(root_path) : NULL;
    char *remote_safe = cbm_ui_git_strip_credentials(remote); /* never echo secrets */
    char *web_base = cbm_ui_git_web_base(remote);

    char blob_base[1152] = {0};
    if (web_base && web_base[0] && branch[0]) {
        snprintf(blob_base, sizeof(blob_base), "%s/blob/%s", web_base, branch);
    }

    /* JSON-escape the free-form fields. */
    char esc_root[2048], esc_branch[512], esc_remote[2048], esc_web[2048], esc_blob[2304];
    cbm_json_escape(esc_root, (int)sizeof(esc_root), root_path);
    cbm_json_escape(esc_branch, (int)sizeof(esc_branch), branch);
    cbm_json_escape(esc_remote, (int)sizeof(esc_remote), remote_safe ? remote_safe : "");
    cbm_json_escape(esc_web, (int)sizeof(esc_web), web_base ? web_base : "");
    cbm_json_escape(esc_blob, (int)sizeof(esc_blob), blob_base);

    cbm_http_replyf(c, 200, g_cors_json,
                    "{\"root_path\":\"%s\",\"branch\":\"%s\",\"remote_url\":\"%s\","
                    "\"web_base\":\"%s\",\"blob_base\":\"%s\"}",
                    esc_root, esc_branch, esc_remote, esc_web, esc_blob);

    free(remote);
    free(remote_safe);
    cbm_free(CBM_MEM_CLASS_OTHER, web_base);
}

/* ── Log ring buffer ──────────────────────────────────────────── */

#define LOG_RING_SIZE 500
#define LOG_LINE_MAX 512

static char g_log_ring[LOG_RING_SIZE][LOG_LINE_MAX];
static int g_log_head = 0;
static int g_log_count = 0;
static cbm_mutex_t g_log_mutex;
static sqlite3 *g_activity_db;
static char g_activity_path[CBM_SZ_2K];
static cbm_mutex_t g_ui_log_mutex; /* the frontend log file, further down */

enum { CBM_LOG_MUTEX_UNINIT = 0, CBM_LOG_MUTEX_INITING = 1, CBM_LOG_MUTEX_INITED = 2 };
static atomic_int g_log_mutex_init = CBM_LOG_MUTEX_UNINIT;

/* Safe for concurrent callers: only publishes INITED after cbm_mutex_init()
 * has completed. Callers that lose the CAS race spin until init finishes. */
void cbm_ui_log_init(void) {
    int state = atomic_load(&g_log_mutex_init);
    if (state == CBM_LOG_MUTEX_INITED)
        return;

    state = CBM_LOG_MUTEX_UNINIT;
    if (atomic_compare_exchange_strong(&g_log_mutex_init, &state, CBM_LOG_MUTEX_INITING)) {
        cbm_mutex_init(&g_log_mutex);
        cbm_mutex_init(&g_ui_log_mutex);
        atomic_store(&g_log_mutex_init, CBM_LOG_MUTEX_INITED);
        return;
    }

    /* Another thread is initializing — spin until done */
    while (atomic_load(&g_log_mutex_init) != CBM_LOG_MUTEX_INITED) {
        cbm_usleep(1000); /* 1ms */
    }
}

/* Called only under g_log_mutex. Cache-directory changes are used by isolated
 * tests; production has one daemon-owned path for its lifetime. */
static bool ui_log_import_legacy(sqlite3 *db, const char *cache);

static sqlite3 *activity_db_locked(void) {
    char path[CBM_SZ_2K];
    const char *cache = cbm_resolve_cache_dir();
    int n = snprintf(path, sizeof(path), "%s/" CBM_ACTIVITY_DB_FILENAME, cache ? cache : "");
    if (!cache || !*cache || n < 0 || (size_t)n >= sizeof(path))
        return NULL;
    if (strcmp(path, g_activity_path)) {
        sqlite3_close(g_activity_db);
        g_activity_db = NULL;
        snprintf(g_activity_path, sizeof(g_activity_path), "%s", path);
    }
    if (!g_activity_db) {
        cbm_mkdir_p(cache, 0700);
        g_activity_db = cbm_activity_open(path);
        if (g_activity_db && !ui_log_import_legacy(g_activity_db, cache)) {
            sqlite3_close(g_activity_db);
            g_activity_db = NULL;
        }
    }
    return g_activity_db;
}

/* Called from a log hook — appends a line to the ring buffer (thread-safe) */
static void ui_log_append_record(const char *line, const char *record) {
    if (!line)
        return;
    /* Ensure mutex is initialized (safe for early single-threaded logging
     * and concurrent calls via atomic_exchange once-init pattern). */
    cbm_ui_log_init();
    cbm_mutex_lock(&g_log_mutex);
    (void)cbm_activity_log(activity_db_locked(), record);
    snprintf(g_log_ring[g_log_head], LOG_LINE_MAX, "%s", line);
    g_log_head = (g_log_head + 1) % LOG_RING_SIZE;
    if (g_log_count < LOG_RING_SIZE)
        g_log_count++;
    cbm_mutex_unlock(&g_log_mutex);
}

void cbm_ui_log_append(const char *line) {
    ui_log_append_record(line, line);
}

void cbm_ui_log_close(void) {
    cbm_ui_log_init();
    cbm_mutex_lock(&g_log_mutex);
    if (sqlite3_close(g_activity_db) == SQLITE_OK) {
        g_activity_db = NULL;
        g_activity_path[0] = '\0';
    }
    cbm_mutex_unlock(&g_log_mutex);
}

/* Append a printf-formatted fragment at *pos within a bufsz buffer, never
 * advancing *pos past bufsz. snprintf returns the length it WOULD have written,
 * so `pos += snprintf(...)` runs pos past the end on truncation and the next
 * call computes a wrapped (huge) remaining size and writes out of bounds. This
 * clamps: on truncation *pos is pinned at bufsz and further appends are no-ops. */
static void http_appendf(char *buf, size_t bufsz, int *pos, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
static void http_appendf(char *buf, size_t bufsz, int *pos, const char *fmt, ...) {
    if (*pos < 0) {
        return;
    }
    if ((size_t)*pos >= bufsz) {
        *pos = (int)bufsz;
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + *pos, bufsz - (size_t)*pos, fmt, ap);
    va_end(ap);
    if (n < 0) {
        return;
    }
    if ((size_t)n >= bufsz - (size_t)*pos) {
        *pos = (int)bufsz;
    } else {
        *pos += n;
    }
}

/* GET /api/logs?lines=N — returns last N log lines */
static bool log_query_has_key(const char *query, const char *key) {
    for (const char *part = query; part && *part;) {
        size_t size = strcspn(part, "&");
        size_t key_size = strcspn(part, "=&");
        if (key_size == strlen(key) && !strncmp(part, key, key_size))
            return true;
        part += size;
        if (*part == '&')
            part++;
    }
    return false;
}

static void handle_logs(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char lines_str[16] = {0};
    int max_lines = 100;
    if (cbm_http_query_param(req->query, "lines", lines_str, (int)sizeof(lines_str))) {
        int v = atoi(lines_str);
        if (v > 0 && v <= LOG_RING_SIZE)
            max_lines = v;
    }

    char after_str[32] = {0}, severity[16] = {0};
    int64_t after = -1;
    if (cbm_http_query_param(req->query, "after", after_str, sizeof(after_str)))
        after = strtoll(after_str, NULL, 10);
    int min_level = 0;
    if (cbm_http_query_param(req->query, "min_level", severity, sizeof(severity)) ||
        cbm_http_query_param(req->query, "level", severity, sizeof(severity))) {
        if (!strcmp(severity, "error"))
            min_level = 3;
        else if (!strcmp(severity, "warn"))
            min_level = 2;
        else if (!strcmp(severity, "info"))
            min_level = 1;
    }
    char project[256] = {0}, scope[32] = {0}, query[257] = {0};
    bool has_query = cbm_http_query_param(req->query, "q", query, sizeof(query));
    bool has_project = cbm_http_query_param(req->query, "project", project, sizeof(project));
    bool has_scope = cbm_http_query_param(req->query, "scope", scope, sizeof(scope));
    bool unattributed = has_scope && !strcmp(scope, "unattributed");
    if ((log_query_has_key(req->query, "q") && !has_query) ||
        (log_query_has_key(req->query, "project") && !has_project) ||
        (log_query_has_key(req->query, "scope") && !has_scope) ||
        (has_scope && strcmp(scope, "daemon") && !unattributed) || (has_project && has_scope)) {
        cbm_http_replyf(c, 400, g_cors_json,
                        "{\"error\":\"choose an exact project or unattributed scope\"}");
        return;
    }
    cbm_ui_log_init();
    cbm_mutex_lock(&g_log_mutex);
    char *persistent =
        cbm_activity_logs_filtered(activity_db_locked(), after, max_lines, min_level,
                                   has_project ? project : NULL, unattributed, query);
    cbm_mutex_unlock(&g_log_mutex);
    if (persistent) {
        cbm_http_replyf(c, 200, g_cors_json, "%s", persistent);
        cbm_free(CBM_MEM_CLASS_OTHER, persistent);
        return;
    }
    /* The legacy memory ring has no trustworthy project provenance. Never
     * substitute daemon-wide rows for a failed project-scoped SQLite read. */
    if (has_project || unattributed || has_query || min_level > 0) {
        cbm_http_replyf(c, 503, g_cors_json,
                        "{\"error\":\"scoped log storage unavailable\",\"persistent\":false}");
        return;
    }
    /* Keep the established endpoint usable if local storage is unavailable.
     * The frontend sees persistent=false and must report the limitation. */
    cbm_mutex_lock(&g_log_mutex);
    int count = g_log_count < max_lines ? g_log_count : max_lines;
    int start = (g_log_head - count + LOG_RING_SIZE) % LOG_RING_SIZE;
    int total = g_log_count;

    /* Copy lines under lock.
     *
     * JSON escaping expands '"', '\\' and '\n' to two bytes each, so an
     * line made mostly of those serialises to roughly twice its stored length.
     * The previous budget of LOG_LINE_MAX + 10 per line under-counted that by
     * half. Ring contents come from indexer stderr, which is not escaped on
     * ingest and can legitimately contain both doubling characters — a POSIX
     * filename may.
     *
     * Budget the escaped worst case, and clamp the framing writes below anyway
     * so the size calculation is not the only thing keeping pos in range. */
    size_t buf_size = (size_t)count * (2 * LOG_LINE_MAX + 8) + 64;
    char *buf = malloc(buf_size);
    if (!buf) {
        cbm_mutex_unlock(&g_log_mutex);
        cbm_http_replyf(c, 500, g_cors, "oom");
        return;
    }

    int pos = 0;
    http_appendf(buf, buf_size, &pos, "{\"lines\":[");
    for (int i = 0; i < count; i++) {
        int idx = (start + i) % LOG_RING_SIZE;
        if (i > 0)
            http_appendf(buf, buf_size, &pos, ",");
        /* Escape quotes in log lines */
        http_appendf(buf, buf_size, &pos, "\"");
        for (int j = 0; g_log_ring[idx][j] && (size_t)pos < buf_size - 10; j++) {
            char ch = g_log_ring[idx][j];
            if (ch == '"') {
                buf[pos++] = '\\';
                buf[pos++] = '"';
            } else if (ch == '\\') {
                buf[pos++] = '\\';
                buf[pos++] = '\\';
            } else if (ch == '\n') {
                buf[pos++] = '\\';
                buf[pos++] = 'n';
            } else {
                buf[pos++] = ch;
            }
        }
        http_appendf(buf, buf_size, &pos, "\"");
    }
    cbm_mutex_unlock(&g_log_mutex);
    http_appendf(buf, buf_size, &pos, "],\"persistent\":false,\"total\":%d}", total);

    /* http_appendf pins pos to buf_size on truncation and then writes nothing,
     * so a saturated buffer would reach the "%s" reply with no terminator in
     * range. Terminate explicitly. */
    if ((size_t)pos >= buf_size) {
        pos = (int)buf_size - 1;
    }
    buf[pos] = '\0';

    cbm_http_replyf(c, 200, g_cors_json, "%s", buf);
    free(buf);
}

/* Short polling requests keep the sequential HTTP transport available for
 * graph/MCP requests. SQLite is persistence, never a streaming connection. */
static void handle_agent_events(cbm_http_conn_t *c, const cbm_http_req_t *req, bool post) {
    cbm_ui_log_init();
    char *json = NULL;
    int status = 200;
    cbm_mutex_lock(&g_log_mutex);
    sqlite3 *db = activity_db_locked();
    if (post) {
        status = cbm_activity_ingest(db, req->body, &json);
    } else {
        char project[256] = {0}, cursor[32] = {0}, limit[16] = {0};
        cbm_http_query_param(req->query, "project", project, sizeof(project));
        cbm_http_query_param(req->query, "after", cursor, sizeof(cursor));
        cbm_http_query_param(req->query, "limit", limit, sizeof(limit));
        json = cbm_activity_agents(db, project, strtoll(cursor, NULL, 10), atoi(limit));
        if (!json)
            status = 503;
    }
    cbm_mutex_unlock(&g_log_mutex);
    cbm_http_replyf(c, status, g_cors_json, "%s",
                    json            ? json
                    : status == 400 ? "{\"error\":\"invalid event batch\"}"
                                    : "{\"error\":\"activity storage unavailable\"}");
    cbm_free(CBM_MEM_CLASS_OTHER, json);
}

/* ── Frontend log file ────────────────────────────────────────── */

/* POST /api/ui-log persists every accepted frontend level in activity.db.
 * JSONL is a bounded compatibility export for existing local tail workflows;
 * both HTTP log readers use SQLite. A failed journal write is retryable (503),
 * and session/seq deduplication also prevents duplicate export lines on retry.
 * The browser's existing per-field and per-batch bounds remain unchanged. */
#define UI_LOG_BODY_MAX (64 * 1024)
#define UI_LOG_ENTRIES_MAX 100
#define UI_LOG_FIELD_MAX 4096
#define UI_LOG_ROTATE_DEFAULT (5 * 1024 * 1024)
#define UI_LOG_TAIL_DEFAULT_LINES 200
#define UI_LOG_TAIL_MAX_LINES 1000
#define UI_LOG_TAIL_READ_BYTES (256 * 1024)
/* One JSON line: three long fields escaped at up to 6x, plus the short ones. */
#define UI_LOG_LINE_CAP (3 * 6 * UI_LOG_FIELD_MAX + 4096)

bool cbm_ui_log_file_path(char *out, size_t outsz) {
    const char *dir = cbm_resolve_cache_dir();
    if (!dir || dir[0] == '\0')
        dir = cbm_shared_tmpdir();
    int n = snprintf(out, outsz, "%s/logs/ui.log", dir);
    return n > 0 && (size_t)n < outsz;
}

static int64_t ui_log_rotate_bytes(void) {
    const char *env = cbm_runtime_getenv("CBM_UI_LOG_ROTATE_BYTES");
    if (env && env[0] != '\0') {
        long long v = atoll(env);
        if (v > 0)
            return (int64_t)v;
    }
    return UI_LOG_ROTATE_DEFAULT;
}

/* One-time, bounded migration of old file-only info records. Preserve original
 * timestamps and leave project provenance unknown; no current project is inferred.
 * Read oldest archive before current file. The checkpoint and inserts commit
 * together, so restart/retry cannot import an unkeyed legacy row twice. */
static bool ui_log_import_legacy(sqlite3 *db, const char *cache) {
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, "SELECT 1 FROM activity_meta WHERE key='ui_legacy_import'", -1, &st,
                           NULL) != SQLITE_OK)
        return false;
    int rc = sqlite3_step(st);
    sqlite3_finalize(st);
    if (rc == SQLITE_ROW)
        return true;
    if (rc != SQLITE_DONE || sqlite3_exec(db, "BEGIN IMMEDIATE", NULL, NULL, NULL) != SQLITE_OK)
        return false;
    bool ok = true, partial = false;
    for (int archive = 1; archive >= 0 && ok; archive--) {
        char path[CBM_SZ_2K];
        int n = snprintf(path, sizeof(path), "%s/logs/ui.log%s", cache, archive ? ".1" : "");
        if (n < 0 || (size_t)n >= sizeof(path)) {
            ok = false;
            break;
        }
        int64_t size = cbm_file_size(path);
        if (size <= 0)
            continue;
        FILE *file = cbm_fopen(path, "rb");
        if (!file) {
            ok = false;
            break;
        }
        size_t length = size > UI_LOG_TAIL_READ_BYTES ? UI_LOG_TAIL_READ_BYTES : (size_t)size;
        char *data = cbm_alloc(CBM_MEM_CLASS_OTHER, length + 1);
        if (!data || (size > (int64_t)length &&
                      fseek(file, (long)(size - (int64_t)length), SEEK_SET) != 0)) {
            cbm_free(CBM_MEM_CLASS_OTHER, data);
            fclose(file);
            ok = false;
            break;
        }
        size_t got = fread(data, 1, length, file);
        ok = !ferror(file);
        fclose(file);
        data[got] = '\0';
        char *line = data;
        if (size > (int64_t)length) {
            partial = true;
            char *end = strchr(line, '\n');
            line = end ? end + 1 : data + got;
        }
        while (ok && *line) {
            char *end = strchr(line, '\n');
            if (!end) {
                partial = true; /* Incomplete final write, never import torn JSON. */
                break;
            }
            *end = '\0';
            yyjson_doc *record = yyjson_read(line, strlen(line), 0);
            yyjson_val *root = record ? yyjson_doc_get_root(record) : NULL;
            if (yyjson_is_obj(root) && yyjson_is_str(yyjson_obj_get(root, "received")) &&
                yyjson_is_str(yyjson_obj_get(root, "page")) &&
                yyjson_is_str(yyjson_obj_get(root, "session")))
                ok = cbm_activity_ui_log(db, line, true) >= 0;
            else
                partial = true;
            yyjson_doc_free(record);
            line = end + 1;
        }
        cbm_free(CBM_MEM_CLASS_OTHER, data);
    }
    if (ok)
        ok = sqlite3_exec(db,
                          partial
                              ? "INSERT INTO activity_meta VALUES('ui_legacy_import','bounded')"
                              : "INSERT INTO activity_meta VALUES('ui_legacy_import','complete')",
                          NULL, NULL, NULL) == SQLITE_OK;
    if (ok)
        ok = sqlite3_exec(db, "COMMIT", NULL, NULL, NULL) == SQLITE_OK;
    if (!ok)
        sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
    return ok;
}

typedef struct {
    char field[UI_LOG_FIELD_MAX + 32];
    char esc[6 * UI_LOG_FIELD_MAX + 64];
    char page[6 * 256 + 64];
    char session[6 * 128 + 64];
    char line[UI_LOG_LINE_CAP];
} ui_log_scratch_t;

/* Copy a text field under a cap, cutting on a UTF-8 boundary and saying so. */
static void ui_log_copy_field(char *out, size_t outsz, const char *in, size_t cap) {
    size_t n = strlen(in);
    bool cut = false;
    if (n > cap) {
        n = cap;
        cut = true;
        while (n > 0 && ((unsigned char)in[n] & 0xC0) == 0x80)
            n--;
    }
    if (n >= outsz)
        n = outsz - 1;
    memcpy(out, in, n);
    out[n] = '\0';
    if (cut)
        snprintf(out + n, outsz - n, " [cut at %d]", (int)cap);
}

static const char *ui_log_level_name(yyjson_val *v) {
    static const char *const known[] = {"debug", "log", "info", "warn", "error"};
    const char *s = (v && yyjson_is_str(v)) ? yyjson_get_str(v) : "";
    for (size_t i = 0; i < sizeof(known) / sizeof(known[0]); i++) {
        if (strcmp(s, known[i]) == 0)
            return known[i];
    }
    return "log";
}

/* Append `,"key":"<escaped value>"` for a string member, or nothing when the
 * member is absent or not a string (required ones are written empty). */
static void ui_log_add_str(ui_log_scratch_t *s, int *pos, const char *key, yyjson_val *v,
                           bool required) {
    if (!v || !yyjson_is_str(v)) {
        if (required)
            http_appendf(s->line, sizeof(s->line), pos, ",\"%s\":\"\"", key);
        return;
    }
    ui_log_copy_field(s->field, sizeof(s->field), yyjson_get_str(v), UI_LOG_FIELD_MAX);
    cbm_json_escape(s->esc, (int)sizeof(s->esc), s->field);
    http_appendf(s->line, sizeof(s->line), pos, ",\"%s\":\"%s\"", key, s->esc);
}

static void ui_log_add_int(ui_log_scratch_t *s, int *pos, const char *key, yyjson_val *v) {
    if (!v || !yyjson_is_num(v))
        return;
    http_appendf(s->line, sizeof(s->line), pos, ",\"%s\":%lld", key, (long long)yyjson_get_sint(v));
}

static void ui_log_utc_now(char *out, size_t outsz) {
    time_t now = time(NULL);
    struct tm tm_utc;
    if (cbm_gmtime_r(&now, &tm_utc) && strftime(out, outsz, "%Y-%m-%dT%H:%M:%SZ", &tm_utc) > 0)
        return;
    snprintf(out, outsz, "%lld", (long long)now);
}

static void handle_ui_log_post(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    if (req->body_len > UI_LOG_BODY_MAX) {
        cbm_http_replyf(c, 413, g_cors_json, "{\"error\":\"body exceeds %d bytes\"}",
                        UI_LOG_BODY_MAX);
        return;
    }
    if (req->body_len == 0) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid body\"}");
        return;
    }
    yyjson_doc *doc = yyjson_read(req->body, req->body_len, 0);
    if (!doc) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid json\"}");
        return;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *entries = root ? yyjson_obj_get(root, "entries") : NULL;
    if (!root || !yyjson_is_obj(root) || !entries || !yyjson_is_arr(entries)) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"entries[] required\"}");
        return;
    }

    ui_log_scratch_t *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    char path[CBM_SZ_1K];
    if (!s || !cbm_ui_log_file_path(path, sizeof(path))) {
        cbm_free(CBM_MEM_CLASS_OTHER, s);
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"no log path\"}");
        return;
    }

    /* Page and session are the same for every entry of a post. */
    yyjson_val *v_page = yyjson_obj_get(root, "page");
    yyjson_val *v_session = yyjson_obj_get(root, "session");
    ui_log_copy_field(s->field, sizeof(s->field),
                      (v_page && yyjson_is_str(v_page)) ? yyjson_get_str(v_page) : "", 256);
    cbm_json_escape(s->page, (int)sizeof(s->page), s->field);
    ui_log_copy_field(s->field, sizeof(s->field),
                      (v_session && yyjson_is_str(v_session)) ? yyjson_get_str(v_session) : "",
                      128);
    cbm_json_escape(s->session, (int)sizeof(s->session), s->field);

    char received[40];
    ui_log_utc_now(received, sizeof(received));

    int accepted = 0;
    int duplicates = 0;
    int dropped = 0;
    bool file_error = false, storage_error = false;

    cbm_ui_log_init();
    cbm_mutex_lock(&g_log_mutex);
    sqlite3 *db = activity_db_locked();
    if (!db) {
        cbm_mutex_unlock(&g_log_mutex);
        cbm_free(CBM_MEM_CLASS_OTHER, s);
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 503, g_cors_json, "{\"error\":\"activity storage unavailable\"}");
        return;
    }
    cbm_mutex_lock(&g_ui_log_mutex);
    int64_t size = cbm_file_size(path);
    if (size >= ui_log_rotate_bytes()) {
        char previous[CBM_SZ_1K + 8];
        snprintf(previous, sizeof(previous), "%s.1", path);
        (void)cbm_rename_replace(path, previous);
    }
    FILE *f = cbm_fopen(path, "ab");
    if (!f) {
        char logdir[CBM_SZ_1K];
        snprintf(logdir, sizeof(logdir), "%s", path);
        char *slash = strrchr(logdir, '/');
        if (slash) {
            *slash = '\0';
            cbm_mkdir_p(logdir, 0755);
        }
        f = cbm_fopen(path, "ab");
    }
    file_error = f == NULL;

    size_t idx, max;
    yyjson_val *entry;
    yyjson_arr_foreach(entries, idx, max, entry) {
        if (!yyjson_is_obj(entry) || accepted + duplicates >= UI_LOG_ENTRIES_MAX) {
            dropped++;
            continue;
        }
        const char *level = ui_log_level_name(yyjson_obj_get(entry, "level"));
        yyjson_val *v_source = yyjson_obj_get(entry, "source");
        yyjson_val *v_message = yyjson_obj_get(entry, "message");

        int pos = 0;
        http_appendf(s->line, sizeof(s->line), &pos,
                     "{\"received\":\"%s\",\"page\":\"%s\",\"session\":\"%s\"", received, s->page,
                     s->session);
        ui_log_add_int(s, &pos, "seq", yyjson_obj_get(entry, "seq"));
        ui_log_add_str(s, &pos, "ts", yyjson_obj_get(entry, "ts"), false);
        http_appendf(s->line, sizeof(s->line), &pos, ",\"level\":\"%s\"", level);
        ui_log_add_str(s, &pos, "source", v_source, true);
        ui_log_add_str(s, &pos, "message", v_message, true);
        ui_log_add_str(s, &pos, "detail", yyjson_obj_get(entry, "detail"), false);
        ui_log_add_str(s, &pos, "stack", yyjson_obj_get(entry, "stack"), false);
        ui_log_add_str(s, &pos, "url", yyjson_obj_get(entry, "url"), false);
        ui_log_add_int(s, &pos, "line", yyjson_obj_get(entry, "line"));
        ui_log_add_int(s, &pos, "col", yyjson_obj_get(entry, "col"));
        /* Entry ownership is captured when the event occurs, before a later
         * batch flush can cross a project switch. Explicit null means unknown. */
        yyjson_val *v_project = yyjson_obj_get(entry, "project");
        if (!v_project)
            v_project = yyjson_obj_get(root, "project");
        if (yyjson_is_str(v_project) && yyjson_get_len(v_project) > 0 &&
            yyjson_get_len(v_project) < 256)
            ui_log_add_str(s, &pos, "project", v_project, false);
        http_appendf(s->line, sizeof(s->line), &pos, "}\n");
        if ((size_t)pos >= sizeof(s->line)) {
            /* Cannot happen with the field caps above; never write a torn line. */
            dropped++;
            continue;
        }
        int inserted = cbm_activity_ui_log(db, s->line, false);
        if (inserted < 0) {
            storage_error = true;
            break;
        }
        if (!inserted) {
            duplicates++;
            continue;
        }
        if (f && fputs(s->line, f) == EOF)
            file_error = true;
        accepted++;
        /* The old ring remains a best-effort emergency fallback only. */
        snprintf(g_log_ring[g_log_head], LOG_LINE_MAX, "ui.%s %.48s: %.400s", level,
                 (v_source && yyjson_is_str(v_source)) ? yyjson_get_str(v_source) : "",
                 (v_message && yyjson_is_str(v_message)) ? yyjson_get_str(v_message) : "");
        g_log_head = (g_log_head + 1) % LOG_RING_SIZE;
        if (g_log_count < LOG_RING_SIZE)
            g_log_count++;
    }
    if (f) {
        if (fflush(f) != 0)
            file_error = true;
        fclose(f);
    }
    cbm_mutex_unlock(&g_ui_log_mutex);
    cbm_mutex_unlock(&g_log_mutex);

    cbm_json_escape(s->esc, (int)sizeof(s->esc), path);
    cbm_http_replyf(c, storage_error ? 503 : 200, g_cors_json,
                    "{\"accepted\":%d,\"dropped\":%d,\"duplicates\":%d,\"path\":\"%s\","
                    "\"persistent\":true,\"storage_error\":%s,\"file_error\":%s}",
                    accepted, dropped, duplicates, s->esc, storage_error ? "true" : "false",
                    file_error ? "true" : "false");
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    yyjson_doc_free(doc);
}

/* GET /api/ui-log preserves the original lines[] contract, read from SQLite.
 * The JSONL paths are compatibility exports, never an independent status source. */
static void handle_ui_log_get(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char lines_str[16] = {0};
    int max_lines = UI_LOG_TAIL_DEFAULT_LINES;
    if (cbm_http_query_param(req->query, "lines", lines_str, (int)sizeof(lines_str))) {
        int v = atoi(lines_str);
        if (v > 0 && v <= UI_LOG_TAIL_MAX_LINES)
            max_lines = v;
    }
    char path[CBM_SZ_1K], previous[CBM_SZ_1K + 8];
    if (!cbm_ui_log_file_path(path, sizeof(path))) {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"no log path\"}");
        return;
    }
    snprintf(previous, sizeof(previous), "%s.1", path);
    cbm_ui_log_init();
    cbm_mutex_lock(&g_log_mutex);
    sqlite3 *db = activity_db_locked();
    char *json = cbm_activity_ui_logs(db, max_lines, g_activity_path, path,
                                      cbm_file_exists(previous) ? previous : NULL);
    cbm_mutex_unlock(&g_log_mutex);
    cbm_http_replyf(c, json ? 200 : 503, g_cors_json, "%s",
                    json ? json : "{\"error\":\"activity storage unavailable\"}");
    cbm_free(CBM_MEM_CLASS_OTHER, json);
}

/* ── Process monitoring ───────────────────────────────────────── */

#ifndef _WIN32
#include <sys/resource.h>
#endif
#include <signal.h>

/* GET /api/processes — list codebase-memory-mcp processes via ps */
static void handle_processes(cbm_http_conn_t *c) {
    char buf[8192];
    int pos = 0;

#ifdef _WIN32
    /* Windows: GetProcessMemoryInfo + GetProcessTimes for the current process */
    PROCESS_MEMORY_COUNTERS pmc;
    FILETIME ft_create, ft_exit, ft_kernel, ft_user;
    double user_s = 0, sys_s = 0;
    size_t rss_bytes = 0;
    BOOL self_memory_available = GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc));
    if (self_memory_available)
        rss_bytes = pmc.WorkingSetSize;
    if (GetProcessTimes(GetCurrentProcess(), &ft_create, &ft_exit, &ft_kernel, &ft_user)) {
        ULARGE_INTEGER u, k;
        u.LowPart = ft_user.dwLowDateTime;
        u.HighPart = ft_user.dwHighDateTime;
        k.LowPart = ft_kernel.dwLowDateTime;
        k.HighPart = ft_kernel.dwHighDateTime;
        user_s = (double)u.QuadPart / 1e7;
        sys_s = (double)k.QuadPart / 1e7;
    }
    http_appendf(
        buf, sizeof(buf), &pos,
        "{\"self_pid\":%d,\"self_rss_mb\":%.1f,"
        "\"self_user_cpu_s\":%.1f,\"self_sys_cpu_s\":%.1f,"
        "\"cpu_unit\":\"seconds\",\"memory_kind\":\"working_set\","
        "\"self_memory_kind\":\"working_set\",\"self_memory_available\":%s,\"processes\":[",
        (int)_getpid(), (double)rss_bytes / (1024.0 * 1024.0), user_s, sys_s,
        self_memory_available ? "true" : "false");

    /* Enumerate all codebase-memory-mcp.exe processes via toolhelp snapshot */
    int proc_count = 0;
    HANDLE hSnap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
    if (hSnap != INVALID_HANDLE_VALUE) {
        PROCESSENTRY32 pe;
        pe.dwSize = sizeof(pe);
        for (BOOL ok = Process32First(hSnap, &pe); ok; ok = Process32Next(hSnap, &pe)) {
            if (_stricmp(pe.szExeFile, "codebase-memory-mcp.exe") == 0) {
                HANDLE hProc = OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, FALSE,
                                           pe.th32ProcessID);
                if (hProc) {
                    PROCESS_MEMORY_COUNTERS ppmc;
                    FILETIME ftc, fte, ftk, ftu;
                    double cpu_user = 0, cpu_sys = 0;
                    size_t proc_rss = 0;
                    DWORD elapsed_sec = 0;

                    BOOL memory_available = GetProcessMemoryInfo(hProc, &ppmc, sizeof(ppmc));
                    BOOL cpu_available = GetProcessTimes(hProc, &ftc, &fte, &ftk, &ftu);
                    if (memory_available)
                        proc_rss = ppmc.WorkingSetSize;

                    if (cpu_available) {
                        ULARGE_INTEGER pu, pk;
                        pu.LowPart = ftu.dwLowDateTime;
                        pu.HighPart = ftu.dwHighDateTime;
                        pk.LowPart = ftk.dwLowDateTime;
                        pk.HighPart = ftk.dwHighDateTime;
                        cpu_user = (double)pu.QuadPart / 1e7;
                        cpu_sys = (double)pk.QuadPart / 1e7;

                        /* 进程创建以来的运行时间 */
                        FILETIME now_ft;
                        GetSystemTimeAsFileTime(&now_ft);
                        ULARGE_INTEGER now_uli, start_uli;
                        now_uli.LowPart = now_ft.dwLowDateTime;
                        now_uli.HighPart = now_ft.dwHighDateTime;
                        start_uli.LowPart = ftc.dwLowDateTime;
                        start_uli.HighPart = ftc.dwHighDateTime;
                        /* 时钟偏移保护：防止创建时间微偏未来导致 unsigned 下溢 */
                        if (now_uli.QuadPart > start_uli.QuadPart) {
                            ULONGLONG elapsed_100ns = now_uli.QuadPart - start_uli.QuadPart;
                            elapsed_sec = (DWORD)(elapsed_100ns / 10000000ULL);
                        }
                    }

                    if (proc_count > 0)
                        buf[pos++] = ',';
                    http_appendf(
                        buf, sizeof(buf), &pos,
                        "{\"pid\":%lu,\"cpu\":%.1f,\"rss_mb\":%.1f,"
                        "\"elapsed\":\"%lu-%02lu:%02lu:%02lu\","
                        "\"command\":\"codebase-memory-mcp\","
                        "\"is_self\":%s,\"cpu_available\":%s,\"memory_available\":%s}",
                        pe.th32ProcessID, cpu_user + cpu_sys, (double)proc_rss / (1024.0 * 1024.0),
                        elapsed_sec / 86400, (elapsed_sec % 86400) / 3600,
                        (elapsed_sec % 3600) / 60, elapsed_sec % 60,
                        pe.th32ProcessID == (DWORD)_getpid() ? "true" : "false",
                        cpu_available ? "true" : "false", memory_available ? "true" : "false");
                    if (pos >= (int)sizeof(buf)) {
                        pos = (int)sizeof(buf) - 1;
                    }
                    proc_count++;
                    CloseHandle(hProc);
                }
            }
        }
        CloseHandle(hSnap);
    }

    http_appendf(buf, sizeof(buf), &pos, "]}");
#else
    struct rusage ru = {0};
    bool self_memory_available = getrusage(RUSAGE_SELF, &ru) == 0;
    long rss_kb = ru.ru_maxrss;
#ifdef __APPLE__
    rss_kb /= 1024;
#endif
    http_appendf(
        buf, sizeof(buf), &pos,
        "{\"self_pid\":%d,\"self_rss_mb\":%.1f,"
        "\"self_user_cpu_s\":%.1f,\"self_sys_cpu_s\":%.1f,"
        "\"cpu_unit\":\"percent\",\"memory_kind\":\"resident\","
        "\"self_memory_kind\":\"peak_resident\",\"self_memory_available\":%s,\"processes\":[",
        (int)getpid(), (double)rss_kb / 1024.0,
        (double)ru.ru_utime.tv_sec + (double)ru.ru_utime.tv_usec / 1e6,
        (double)ru.ru_stime.tv_sec + (double)ru.ru_stime.tv_usec / 1e6,
        self_memory_available ? "true" : "false");

    FILE *fp = popen("LC_ALL=C ps -eo pid,pcpu,rss,etime,comm 2>/dev/null"
                     " | grep '[c]odebase-memory-mcp'",
                     "r");
    int proc_count = 0;
    if (fp) {
        char line[1024];
        while (fgets(line, sizeof(line), fp)) {
            int pid = 0;
            float cpu = 0;
            long rss = 0;
            char elapsed[64] = {0};
            char comm[256] = {0};

            if (sscanf(line, "%d %f %ld %63s %255s", &pid, &cpu, &rss, elapsed, comm) >= 4) {
                if (proc_count > 0)
                    buf[pos++] = ',';
                http_appendf(buf, sizeof(buf), &pos,
                             "{\"pid\":%d,\"cpu\":%.1f,\"rss_mb\":%.1f,"
                             "\"elapsed\":\"%s\",\"command\":\"%s\",\"is_self\":%s}",
                             pid, (double)cpu, (double)rss / 1024.0, elapsed, comm,
                             pid == (int)getpid() ? "true" : "false");
                if (pos >= (int)sizeof(buf)) {
                    pos = (int)sizeof(buf) - 1;
                }
                proc_count++;
            }
        }
        pclose(fp);
    }
    http_appendf(buf, sizeof(buf), &pos, "]}");
#endif

    cbm_http_replyf(c, 200, g_cors_json, "%s", buf);
}

/* ── Directory browser ────────────────────────────────────────── */

static void append_roots_json(char *buf, size_t bufsz, int *pos) {
    http_appendf(buf, bufsz, pos, ",\"roots\":[");
#ifdef _WIN32
    DWORD drives = GetLogicalDrives();
    int count = 0;
    for (int i = 0; i < 26; i++) {
        if (!(drives & (1u << i))) {
            continue;
        }
        /* Advertise exactly what /api/browse will accept: a mounted letter
         * without a readable medium (empty optical drive, unformatted or
         * offline volume) fails the same cbm_is_dir gate browse applies, and
         * a root the picker cannot open must not be offered. */
        char root[4] = {(char)('A' + i), ':', '/', '\0'};
        if (!cbm_is_dir(root)) {
            continue;
        }
        if (count++ > 0) {
            /* Once a wide listing saturates buf, http_appendf has already
             * pinned *pos to bufsz, so this separator goes through it too. */
            http_appendf(buf, bufsz, pos, ",");
        }
        http_appendf(buf, bufsz, pos, "\"%c:/\"", 'A' + i);
    }
#else
    http_appendf(buf, bufsz, pos, "\"/\"");
#endif
    http_appendf(buf, bufsz, pos, "]");
}

/* GET /api/browse?path=/some/dir — list subdirectories for file picker */
static void handle_browse(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char path[1024] = {0};
    const char *home = cbm_get_home_dir();
    if (!cbm_http_query_param(req->query, "path", path, (int)sizeof(path)) || path[0] == '\0') {
        /* Default to home directory */
        if (home)
            snprintf(path, sizeof(path), "%s", home);
        else
            snprintf(path, sizeof(path), "/");
    }

    /* The browser UI may send Windows backslash separators (e.g.
     * "D:\projects\demo"). Normalize to forward slashes before the cbm_is_dir
     * gate, exactly as the MCP repo_path handler and cbm_project_name_from_path
     * already do — otherwise a real D:/ directory is rejected (#548). */
    cbm_normalize_path_sep(path);

    if (!cbm_is_dir(path)) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"not a directory\"}");
        return;
    }

    cbm_dir_t *dir = cbm_opendir(path);
    if (!dir) {
        cbm_http_replyf(c, 403, g_cors_json, "{\"error\":\"cannot open directory\"}");
        return;
    }

    /* Build JSON response */
    char buf[32768];
    int pos = 0;
    http_appendf(buf, sizeof(buf), &pos, "{\"path\":\"%s\",\"dirs\":[", path);

    cbm_dirent_t *ent;
    int count = 0;
    while ((ent = cbm_readdir(dir)) != NULL) {
        /* Skip hidden dirs and . / .. */
        if (ent->name[0] == '.')
            continue;

        /* Check if it's actually a directory */
        char full[2048];
        snprintf(full, sizeof(full), "%s/%s", path, ent->name);
        if (!cbm_is_dir(full))
            continue;

        if (count > 0)
            buf[pos++] = ',';
        /* Escape directory name to prevent XSS (e.g., names with quotes/angle brackets) */
        {
            char esc[512];
            cbm_json_escape(esc, (int)sizeof(esc), ent->name);
            http_appendf(buf, sizeof(buf), &pos, "\"%s\"", esc);
        }
        if (pos >= (int)sizeof(buf)) {
            pos = (int)sizeof(buf) - 1;
        }
        count++;

        if (count >= 200)
            break; /* safety limit */
    }
    cbm_closedir(dir);

    /* Parent path — escape to prevent injection */
    char parent[1024];
    snprintf(parent, sizeof(parent), "%s", path);
    char *last_slash = strrchr(parent, '/');
    /* A Windows drive root "X:/" is its own parent (like POSIX "/"): truncating
     * at the slash would yield the bare drive spec "X:", which the next browse
     * resolves to the wrong directory and strands the user at the root (#548). */
    size_t parent_len = strlen(parent);
    bool is_drive_root = parent_len == 3 && parent[1] == ':' && parent[2] == '/';
    if (is_drive_root) {
        /* leave "X:/" unchanged */
    } else if (last_slash && last_slash != parent) {
        *last_slash = '\0';
    } else {
        snprintf(parent, sizeof(parent), "/");
    }

    {
        char esc_parent[2048];
        cbm_json_escape(esc_parent, (int)sizeof(esc_parent), parent);
        http_appendf(buf, sizeof(buf), &pos, "],\"parent\":\"%s\"", esc_parent);
        append_roots_json(buf, sizeof(buf), &pos);
        http_appendf(buf, sizeof(buf), &pos, "}");
    }
    cbm_http_replyf(c, 200, g_cors_json, "%s", buf);
}

/* ── ADR endpoints ────────────────────────────────────────────── */

/* The end of the GET /api/adr object: the indexed ADR files, if any, and its
 * closing brace. The caller releases it with cbm_free(CBM_MEM_CLASS_OTHER, ...);
 * NULL when memory ran out. */
static char *adr_records_tail(cbm_store_t *store, const char *project) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(cbm_json_writer_allocator());
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    if (!root) {
        yyjson_mut_doc_free(doc);
        return NULL;
    }
    yyjson_mut_doc_set_root(doc, root);
    (void)cbm_mcp_adr_records_add(doc, root, store, project, 0, INT_MAX);
    bool empty = yyjson_mut_obj_size(root) == 0;
    char *json = cbm_json_write_text(doc, cbm_json_writer_allocator(), NULL);
    yyjson_mut_doc_free(doc);
    if (json) {
        if (empty) {
            memcpy(json, "}", sizeof("}"));
        } else {
            json[0] = ','; /* its own opening brace */
        }
    }
    return json;
}

/* GET /api/adr?project=X — get ADR content for a project */
static void handle_adr_get(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char name[256] = {0};
    if (!cbm_http_query_param(req->query, "project", name, (int)sizeof(name)) || name[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing project\"}");
        return;
    }

    char db_path[1024];
    db_path_for_project(name, db_path, sizeof(db_path));

    cbm_store_t *store = cbm_store_open_path_query(db_path);
    if (!store) {
        cbm_http_replyf(c, 200, g_cors_json, "{\"has_adr\":false}");
        return;
    }

    char *tail = adr_records_tail(store, name);
    if (!tail) {
        cbm_store_close(store);
        cbm_http_replyf(c, 500, g_cors, "oom");
        return;
    }

    cbm_adr_t adr;
    memset(&adr, 0, sizeof(adr));
    if (cbm_store_adr_get(store, name, &adr) == CBM_STORE_OK && adr.content) {
        /* Escape content for JSON — simple: replace quotes and newlines */
        size_t clen = strlen(adr.content);
        size_t buf_size = clen * 2 + 256;
        char *buf = malloc(buf_size);
        if (buf) {
            int pos = snprintf(buf, buf_size, "{\"has_adr\":true,\"content\":\"");
            for (size_t i = 0; i < clen && (size_t)pos < buf_size - 10; i++) {
                char ch = adr.content[i];
                if (ch == '"') {
                    buf[pos++] = '\\';
                    buf[pos++] = '"';
                } else if (ch == '\\') {
                    buf[pos++] = '\\';
                    buf[pos++] = '\\';
                } else if (ch == '\n') {
                    buf[pos++] = '\\';
                    buf[pos++] = 'n';
                } else if (ch == '\r') { /* skip */
                } else if (ch == '\t') {
                    buf[pos++] = '\\';
                    buf[pos++] = 't';
                } else {
                    buf[pos++] = ch;
                }
            }
            http_appendf(buf, buf_size, &pos, "\",\"updated_at\":\"%s\"",
                         adr.updated_at ? adr.updated_at : "");
            cbm_http_replyf(c, 200, g_cors_json, "%s%s", buf, tail);
            free(buf);
        } else {
            cbm_http_replyf(c, 500, g_cors, "oom");
        }
        cbm_store_adr_free(&adr);
    } else {
        cbm_http_replyf(c, 200, g_cors_json, "{\"has_adr\":false%s", tail);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, tail);
    cbm_store_close(store);
}

/* POST /api/adr — save ADR content. Body: {"project":"...","content":"..."} */
static void handle_adr_save(cbm_http_server_t *srv, cbm_http_conn_t *c, const cbm_http_req_t *req) {
    if (req->body_len == 0 || req->body_len > 16384) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid body\"}");
        return;
    }

    yyjson_doc *doc = yyjson_read(req->body, req->body_len, 0);
    if (!doc) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid json\"}");
        return;
    }

    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *v_proj = yyjson_obj_get(root, "project");
    yyjson_val *v_content = yyjson_obj_get(root, "content");
    if (!v_proj || !yyjson_is_str(v_proj) || !v_content || !yyjson_is_str(v_content)) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing project or content\"}");
        return;
    }

    const char *proj = yyjson_get_str(v_proj);
    const char *content = yyjson_get_str(v_content);

    if (srv->mutation_begin && !srv->mutation_begin(srv->mutation_context, proj)) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 423, g_cors_json,
                        "{\"error\":\"project is busy; retry after indexing\"}");
        return;
    }
    bool mutation_held = srv->mutation_begin != NULL;

    char db_path[1024];
    db_path_for_project(proj, db_path, sizeof(db_path));

    cbm_store_t *store = cbm_store_open_path(db_path);
    if (!store) {
        if (mutation_held) {
            srv->mutation_end(srv->mutation_context, proj);
        }
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"cannot open store\"}");
        return;
    }

    int rc = cbm_store_adr_store(store, proj, content);
    cbm_store_close(store);
    if (mutation_held) {
        srv->mutation_end(srv->mutation_context, proj);
    }
    /* proj/content are owned by doc; keep it alive through both SQLite and
     * the mutation-end callback. */
    yyjson_doc_free(doc);

    if (rc == CBM_STORE_OK) {
        cbm_http_replyf(c, 200, g_cors_json, "{\"saved\":true}");
    } else {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"save failed\"}");
    }
}

/* ── Background indexing ──────────────────────────────────────── */

static char g_binary_path[1024] = {0};

static bool copy_path(char *out, size_t outsz, const char *path) {
    if (!out || outsz == 0 || !path || !path[0]) {
        return false;
    }
    int n = snprintf(out, outsz, "%s", path);
    return n > 0 && (size_t)n < outsz;
}

#ifndef _WIN32
static bool is_executable_file(const char *path) {
    struct stat st;
    return path && stat(path, &st) == 0 && S_ISREG(st.st_mode) && access(path, X_OK) == 0;
}

static bool resolve_from_path(const char *name, char *out, size_t outsz) {
    const char *path = getenv("PATH");
    if (!name || !name[0] || strchr(name, '/') || !path || !path[0]) {
        return false;
    }

    const char *cur = path;
    while (*cur) {
        const char *colon = strchr(cur, ':');
        size_t dir_len = colon ? (size_t)(colon - cur) : strlen(cur);
        if (dir_len > 0 && dir_len < 900) {
            char candidate[1024];
            int n = snprintf(candidate, sizeof(candidate), "%.*s/%s", (int)dir_len, cur, name);
            if (n > 0 && (size_t)n < sizeof(candidate) && is_executable_file(candidate)) {
                return copy_path(out, outsz, candidate);
            }
        }
        if (!colon) {
            break;
        }
        cur = colon + 1;
    }
    return false;
}

static bool resolve_self_executable(char *out, size_t outsz) {
#if defined(__APPLE__)
    char buf[1024];
    uint32_t sz = sizeof(buf);
    if (_NSGetExecutablePath(buf, &sz) == 0 && buf[0]) {
        return copy_path(out, outsz, buf);
    }
    return false;
#elif defined(__FreeBSD__)
    /* No /proc by default on FreeBSD; ask the kernel for our own path. */
    char buf[1024];
    int mib[4] = {CTL_KERN, KERN_PROC, KERN_PROC_PATHNAME, -1};
    size_t cb = sizeof(buf);
    if (sysctl(mib, 4, buf, &cb, NULL, 0) == 0 && cb > 0) {
        return copy_path(out, outsz, buf);
    }
    return false;
#else
    char buf[1024];
    ssize_t len = readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (len > 0) {
        buf[len] = '\0';
        return copy_path(out, outsz, buf);
    }
    return false;
#endif
}
#else
static bool resolve_self_executable(char *out, size_t outsz) {
    char *utf8 = cbm_module_path_utf8();
    if (!utf8) {
        return false;
    }
    bool ok = copy_path(out, outsz, utf8);
    free(utf8);
    return ok;
}
#endif

bool cbm_http_server_resolve_binary_path(const char *argv0, char *out, size_t outsz) {
    if (!out || outsz == 0) {
        return false;
    }
    out[0] = '\0';

#ifndef _WIN32
    if (argv0 && strchr(argv0, '/') && is_executable_file(argv0)) {
        return copy_path(out, outsz, argv0);
    }
    if (resolve_from_path(argv0, out, outsz)) {
        return true;
    }
#else
    if (argv0 && argv0[0]) {
        /* GetFileAttributesA reads argv0 through the ANSI code page and fails on
         * non-ASCII install paths, forcing a fallback that can mangle the path;
         * check wide so a valid non-ASCII argv0 is used verbatim. */
        wchar_t *wargv0 = cbm_utf8_to_wide(argv0);
        DWORD attrs = wargv0 ? GetFileAttributesW(wargv0) : INVALID_FILE_ATTRIBUTES;
        free(wargv0);
        if (attrs != INVALID_FILE_ATTRIBUTES && !(attrs & FILE_ATTRIBUTE_DIRECTORY)) {
            return copy_path(out, outsz, argv0);
        }
    }
#endif

#ifndef _WIN32
    /* #1204: never hand back a self-resolved path we have not confirmed is
     * executable. After an installer's atomic rename-over, the resolved image
     * path no longer exists (Linux readlink reads "<path> (deleted)"), and an
     * unvalidated return turns into a doomed worker spawn (ENOENT). */
    if (resolve_self_executable(out, outsz)) {
        if (is_executable_file(out)) {
            return true;
        }
#if defined(__linux__)
        /* Deleted image: the /proc/self/exe magic link still executes the
         * in-memory OLD build — the only spawn that satisfies the worker's
         * build-fingerprint gate (a rename-over leaves the on-disk path
         * holding a DIFFERENT build). Hand back the link, not the stale
         * path. Deliberately NOT the saved launch path: preferring it swaps
         * an ENOENT for a fingerprint refusal. */
        return copy_path(out, outsz, "/proc/self/exe");
#else
        /* macOS has no magic link. Fail closed: the supervisor logs
         * index.supervisor.no_self_path and indexing resumes after a daemon
         * restart, instead of spawning a missing or mismatched binary. */
        out[0] = '\0';
        return false;
#endif
    }
#else
    if (resolve_self_executable(out, outsz)) {
        return true;
    }
#endif
    return copy_path(out, outsz, argv0);
}

void cbm_http_server_set_binary_path(const char *path) {
    if (path) {
        /* Resolve into a local buffer first: `path` may alias g_binary_path
         * on a repeated call. Resolving in place first hits resolve's leading
         * out[0]='\0', which zeroes the shared buffer and silently discards
         * the very path we were asked to re-resolve — and the in-place write
         * is one reset-reorder away from an overlapping snprintf. */
        char resolved[sizeof(g_binary_path)];
        if (cbm_http_server_resolve_binary_path(path, resolved, sizeof(resolved))) {
            snprintf(g_binary_path, sizeof(g_binary_path), "%s", resolved);
        } else {
            g_binary_path[0] = '\0';
        }
    }
}

/* Execute through the daemon's shared job registry. The thread is retained in
 * its slot and joined before reuse/free; no detached operation can outlive the
 * daemon application that owns its callback context. */
static void *index_thread_fn(void *arg) {
    index_job_t *job = arg;
    char *project =
        cbm_project_name_from_path(job->project_name[0] ? job->project_name : job->root_path);
    cbm_log_info("ui.index.start", "project", project ? project : "", "path", job->root_path);
    cbm_http_server_t *server = job->server;
    int result = server && server->index_executor
                     ? server->index_executor(server->index_executor_context, job->root_path,
                                              job->project_name)
                     : -1;
    if (result != 0) {
        snprintf(job->error_msg, sizeof(job->error_msg), "daemon index operation failed");
        atomic_store(&job->status, 3);
    } else {
        atomic_store(&job->status, 2);
    }
    cbm_log(result == 0 ? CBM_LOG_INFO : CBM_LOG_ERROR, "ui.index.done", "project",
            project ? project : "", "path", job->root_path, "rc", result == 0 ? "ok" : "err", NULL);
    free(project);
    atomic_store_explicit(&job->completed, 1, memory_order_release);
    return NULL;
}

/* POST /api/index — body: {"root_path": "/abs/path", "project_name": "..."} */
static void handle_index_start(cbm_http_server_t *server, cbm_http_conn_t *c,
                               const cbm_http_req_t *req) {
    if (!server || !server->index_executor) {
        cbm_http_replyf(c, 503, g_cors_json,
                        "{\"error\":\"daemon index coordinator unavailable\"}");
        return;
    }
    if (req->body_len == 0 || req->body_len > 4096) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid body\"}");
        return;
    }

    yyjson_doc *doc = yyjson_read(req->body, req->body_len, 0);
    if (!doc) {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid json\"}");
        return;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *v_path = yyjson_obj_get(root, "root_path");
    if (!v_path || !yyjson_is_str(v_path)) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing root_path\"}");
        return;
    }
    const char *rpath = yyjson_get_str(v_path);
    yyjson_val *v_project_name = yyjson_obj_get(root, "project_name");
    const char *project_name = yyjson_is_str(v_project_name) ? yyjson_get_str(v_project_name) : "";

    /* Check path exists */
    if (!cbm_is_dir(rpath)) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"directory not found\"}");
        return;
    }

    /* Same workspace boundary the MCP indexing tool applies, through the same
     * function. This route used to check only that the path was a directory, so
     * it accepted roots the MCP path refused — an operator's boundary held on one
     * entry point and not the other. Canonicalize first: the policy is defined
     * over resolved paths, and a symlink would otherwise launder the verdict. */
    char canonical_root[INDEX_JOB_ROOT_CAP];
    char boundary_err[1024];
    if (!cbm_canonical_path(rpath, canonical_root, sizeof(canonical_root))) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"cannot resolve root_path\"}");
        return;
    }
    char allowed_root_buf[INDEX_JOB_ROOT_CAP];
    const char *allowed_root =
        cbm_safe_getenv("CBM_ALLOWED_ROOT", allowed_root_buf, sizeof(allowed_root_buf), NULL);
    if (!cbm_workspace_root_allowed(canonical_root, cbm_workspace_home_dir(),
                                    cbm_workspace_cache_dir(), allowed_root, boundary_err,
                                    sizeof(boundary_err))) {
        yyjson_doc_free(doc);
        char escaped[1024];
        cbm_json_escape(escaped, (int)sizeof(escaped), boundary_err);
        cbm_http_replyf(c, 403, g_cors_json, "{\"error\":\"%s\"}", escaped);
        return;
    }
    /* The job carries exactly the string the checks above ran on. The field
     * has the resolved buffer's capacity, so a resolved path always fits; the
     * check keeps a resized field from ever handing the worker a cut-off path
     * instead of the one that was checked. */
    if (strlen(canonical_root) >= INDEX_JOB_ROOT_CAP) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"root_path too long\"}");
        return;
    }

    /* Find free job slot */
    int slot = -1;
    for (int i = 0; i < MAX_INDEX_JOBS; i++) {
        int st = atomic_load(&server->index_jobs[i].status);
        bool reusable =
            !server->index_jobs[i].thread_started ||
            atomic_load_explicit(&server->index_jobs[i].completed, memory_order_acquire);
        if ((st == 0 || st == 2 || st == 3) && reusable) {
            slot = i;
            break;
        }
    }
    if (slot < 0) {
        yyjson_doc_free(doc);
        cbm_http_replyf(c, 429, g_cors_json, "{\"error\":\"all index slots busy\"}");
        return;
    }

    index_job_t *job = &server->index_jobs[slot];
    if (job->thread_started) {
        if (cbm_thread_join(&job->thread) != 0) {
            cbm_http_replyf(c, 503, g_cors_json, "{\"error\":\"index worker unavailable\"}");
            return;
        }
        job->thread_started = false;
    }
    job->server = server;
    snprintf(job->root_path, sizeof(job->root_path), "%s", canonical_root);
    snprintf(job->project_name, sizeof(job->project_name), "%s", project_name);
    job->error_msg[0] = '\0';
    atomic_store(&job->status, 1);
    atomic_store_explicit(&job->completed, 0, memory_order_release);
    yyjson_doc_free(doc);

    /* Spawn background thread */
    if (cbm_thread_create(&job->thread, 0, index_thread_fn, job) != 0) {
        atomic_store(&job->status, 3);
        atomic_store_explicit(&job->completed, 1, memory_order_release);
        snprintf(job->error_msg, sizeof(job->error_msg), "thread creation failed");
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"thread creation failed\"}");
        return;
    }
    job->thread_started = true;

    /* The reply names the stored root; escape it as the status listing does,
     * or a quote or backslash in the path ends the JSON string early. */
    char esc_path[JSON_ESCAPE_MAX_EXPANSION * INDEX_JOB_ROOT_CAP];
    cbm_json_escape(esc_path, (int)sizeof(esc_path), job->root_path);
    cbm_http_replyf(c, 202, g_cors_json, "{\"status\":\"indexing\",\"slot\":%d,\"path\":\"%s\"}",
                    slot, esc_path);
}

/* Append src JSON-escaped, under http_appendf's clamp contract: once *pos has
 * reached bufsz nothing more is written. */
static void http_append_json_escaped(char *buf, size_t bufsz, int *pos, const char *src) {
    if (*pos < 0) {
        return;
    }
    if ((size_t)*pos >= bufsz) {
        *pos = (int)bufsz;
        return;
    }
    *pos += cbm_json_escape(buf + *pos, (int)(bufsz - (size_t)*pos), src);
}

/* GET /api/index-status — returns status of all index jobs */
static void handle_index_status(cbm_http_server_t *server, cbm_http_conn_t *c) {
    /* Size the body for a full table: every slot's framing plus its root and
     * error message at the widest escape. A fixed 2 KB stack buffer used to
     * clamp here, so one long resolved root (the field holds 4 KB) came back
     * as a cut JSON body with status 200. The append helpers keep clamping,
     * so this calculation is not the only thing keeping pos in range. */
    size_t buf_size = 2 + (size_t)MAX_INDEX_JOBS * (INDEX_STATUS_ENTRY_FRAMING +
                                                    JSON_ESCAPE_MAX_EXPANSION *
                                                        (INDEX_JOB_ROOT_CAP + INDEX_JOB_ERROR_CAP));
    char *buf = cbm_alloc(CBM_MEM_CLASS_OTHER, buf_size);
    if (!buf) {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"oom\"}");
        return;
    }
    int pos = 0;
    http_appendf(buf, buf_size, &pos, "[");
    for (int i = 0; i < MAX_INDEX_JOBS; i++) {
        int st = atomic_load(&server->index_jobs[i].status);
        if (st == 0)
            continue;
        if (pos > 1)
            http_appendf(buf, buf_size, &pos, ",");
        const char *ss = st == 1 ? "indexing" : st == 2 ? "done" : "error";
        /* Both fields are free-form, so escape them — a quote in a path would
         * otherwise end its JSON string early. */
        http_appendf(buf, buf_size, &pos, "{\"slot\":%d,\"status\":\"%s\",\"path\":\"", i, ss);
        http_append_json_escaped(buf, buf_size, &pos, server->index_jobs[i].root_path);
        http_appendf(buf, buf_size, &pos, "\",\"error\":\"");
        http_append_json_escaped(buf, buf_size, &pos,
                                 st == 3 ? server->index_jobs[i].error_msg : "");
        http_appendf(buf, buf_size, &pos, "\"}");
    }
    http_appendf(buf, buf_size, &pos, "]");
    if ((size_t)pos >= buf_size) {
        pos = (int)buf_size - 1;
    }
    buf[pos] = '\0';
    cbm_http_reply_buf(c, 200, g_cors_json, buf, (size_t)pos);
    cbm_free(CBM_MEM_CLASS_OTHER, buf);
}

static void unwatch_project(cbm_http_server_t *srv, const char *name) {
    if (srv && srv->watcher) {
        cbm_watcher_unwatch(srv->watcher, name);
    }
}

/* DELETE /api/project?name=X — deletes the .db file */
static void handle_delete_project(cbm_http_server_t *srv, cbm_http_conn_t *c,
                                  const cbm_http_req_t *req) {
    char name[256] = {0};
    if (!cbm_http_query_param(req->query, "name", name, (int)sizeof(name)) || name[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing name\"}");
        return;
    }

    char db_path[1024];
    db_path_for_project(name, db_path, sizeof(db_path));
    if (db_path[0] == '\0') {
        cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"project not found\"}");
        return;
    }

    if (srv->mutation_begin && !srv->mutation_begin(srv->mutation_context, name)) {
        cbm_http_replyf(c, 423, g_cors_json,
                        "{\"error\":\"project is busy; retry after indexing\"}");
        return;
    }
    bool mutation_held = srv->mutation_begin != NULL;

    if (unlink(db_path) != 0) {
        if (errno == ENOENT) {
            unwatch_project(srv, name);
            if (mutation_held) {
                srv->mutation_end(srv->mutation_context, name);
            }
            cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"project not found\"}");
            return;
        }
        if (mutation_held) {
            srv->mutation_end(srv->mutation_context, name);
        }
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"failed to delete\"}");
        return;
    }

    /* Also remove WAL and SHM files if they exist */
    char wal_path[1040], shm_path[1040];
    snprintf(wal_path, sizeof(wal_path), "%s-wal", db_path);
    snprintf(shm_path, sizeof(shm_path), "%s-shm", db_path);
    (void)unlink(wal_path);
    (void)unlink(shm_path);

    unwatch_project(srv, name);
    cbm_log_info("ui.project.deleted", "name", name);
    if (mutation_held) {
        srv->mutation_end(srv->mutation_context, name);
    }
    cbm_http_replyf(c, 200, g_cors_json, "{\"deleted\":true}");
}

/* GET /api/project-health?name=X — database and live watcher state */
static void handle_project_health(cbm_http_conn_t *c, const cbm_http_req_t *req,
                                  cbm_http_server_t *srv) {
    char name[256] = {0};
    if (!cbm_http_query_param(req->query, "name", name, (int)sizeof(name)) || name[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing name\"}");
        return;
    }

    char db_path[1024];
    db_path_for_project(name, db_path, sizeof(db_path));

    yyjson_mut_doc *doc = yyjson_mut_doc_new(cbm_json_writer_allocator());
    yyjson_mut_val *root = doc ? yyjson_mut_obj(doc) : NULL;
    if (!doc || !root) {
        yyjson_mut_doc_free(doc);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"out of memory\"}");
        return;
    }
    yyjson_mut_doc_set_root(doc, root);

    cbm_watcher_project_status_t watch = cbm_watcher_project_status(srv->watcher, name);
    yyjson_mut_obj_add_bool(doc, root, "watch_registered", watch.registered);
    yyjson_mut_obj_add_bool(doc, root, "watcher_running", watch.running);

    cbm_project_t project = {0};
    if (!cbm_file_exists(db_path)) {
        yyjson_mut_obj_add_str(doc, root, "status", "missing");
    } else {
        cbm_store_t *store = cbm_store_open_path_query(db_path);
        if (!store) {
            yyjson_mut_obj_add_str(doc, root, "status", "corrupt");
            yyjson_mut_obj_add_str(doc, root, "reason", "cannot open");
        } else {
            int nodes = cbm_store_count_nodes(store, name);
            int edges = cbm_store_count_edges(store, name);
            if (nodes < 0 || edges < 0) {
                yyjson_mut_obj_add_str(doc, root, "status", "corrupt");
                yyjson_mut_obj_add_str(doc, root, "reason", "cannot read node/edge counts");
            } else {
                yyjson_mut_obj_add_str(doc, root, "status", "healthy");
                yyjson_mut_obj_add_int(doc, root, "nodes", nodes);
                yyjson_mut_obj_add_int(doc, root, "edges", edges);
                yyjson_mut_obj_add_int(doc, root, "size_bytes", cbm_file_size(db_path));
            }
            (void)cbm_store_get_project(store, name, &project);
            cbm_store_close(store);
        }
    }
    if (project.indexed_at && project.indexed_at[0]) {
        yyjson_mut_obj_add_strcpy(doc, root, "indexed_at", project.indexed_at);
    } else {
        yyjson_mut_obj_add_null(doc, root, "indexed_at");
    }
    cbm_project_free_fields(&project);

    char *json = yyjson_mut_write_opts(doc, 0, cbm_json_writer_allocator(), NULL, NULL);
    yyjson_mut_doc_free(doc);
    if (json) {
        cbm_http_replyf(c, 200, g_cors_json, "%s", json);
        cbm_free(CBM_MEM_CLASS_OTHER, json);
    } else {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"out of memory\"}");
    }
}

/* ── Handle GET /api/layout ───────────────────────────────────── */

/* Find distinct target_project values from CROSS_* edges in a store; an edge
 * with several far ends names them all in `targets`.
 * Writes up to max_out project names (heap-allocated). Returns count. */
static int find_cross_repo_targets(cbm_store_t *store, const char *project, char **out,
                                   int max_out) {
    struct sqlite3 *db = cbm_store_get_db(store);
    if (!db) {
        return 0;
    }
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(
            db,
            "SELECT json_extract(properties, '$.target_project') AS target FROM edges "
            "WHERE project = ?1 AND type LIKE 'CROSS_%' AND target IS NOT NULL "
            "UNION SELECT json_extract(t.value, '$.target_project') "
            "FROM edges e, json_each(e.properties, '$.targets') t "
            "WHERE e.project = ?1 AND e.type LIKE 'CROSS_%'",
            -1, &s, NULL) != SQLITE_OK) {
        return 0;
    }
    sqlite3_bind_text(s, 1, project, -1, SQLITE_STATIC);
    int count = 0;
    while (sqlite3_step(s) == SQLITE_ROW && count < max_out) {
        const char *tp = (const char *)sqlite3_column_text(s, 0);
        if (tp && tp[0]) {
            size_t len = strlen(tp);
            out[count] = malloc(len + 1);
            memcpy(out[count], tp, len + 1);
            count++;
        }
    }
    sqlite3_finalize(s);
    return count;
}

enum { LAYOUT_MAX_LINKED = 16 };
#define LAYOUT_GALAXY_SPACING 600.0
#define LAYOUT_GALAXY_PAD 400.0

/* Bounding-radius of a layout result: max distance from origin across all
 * nodes. Used to size galaxy spacing so satellites don't overlap the primary
 * cluster. Layouts with a 1000-node cluster have radius ~1500; the previous
 * fixed 600 spacing buried satellites inside the primary mass. */
static double layout_radius(const cbm_layout_result_t *r) {
    if (!r || r->node_count == 0)
        return 0.0;
    double max_r2 = 0.0;
    for (int i = 0; i < r->node_count; i++) {
        double x = (double)r->nodes[i].x;
        double y = (double)r->nodes[i].y;
        double z = (double)r->nodes[i].z;
        if (!isfinite(x) || !isfinite(y) || !isfinite(z))
            continue;
        double r2 = x * x + y * y + z * z;
        if (r2 > max_r2)
            max_r2 = r2;
    }
    return sqrt(max_r2);
}

/* Attach the missed-graph skeleton (#963) to the primary layout doc as
 *   "missed_graph": {"nodes":[...], "edges":[...], "offset":{x,y,z}}
 * — the file structure of files the indexer could not fully cover, laid out
 * as a satellite cluster beside the code galaxy (the UI renders it as a white
 * skeleton; clicking it re-centers the camera there). The offset sits on the
 * -Y side: linked-project satellites spread counter-clockwise from +X, so
 * this slot collides last. Returns true when a non-empty skeleton was
 * attached; no-op when the project has no missed files. */
static bool attach_missed_graph(yyjson_mut_doc *mdoc, yyjson_mut_val *mroot, cbm_store_t *store,
                                const char *project, double primary_radius) {
    char covproj[512];
    cbm_store_coverage_shadow_project(covproj, sizeof(covproj), project);
    cbm_layout_result_t *ml = cbm_layout_compute(store, covproj, CBM_LAYOUT_OVERVIEW, NULL, 0, 0);
    if (!ml) {
        return false;
    }
    if (ml->node_count == 0) {
        cbm_layout_free(ml);
        return false;
    }
    double miss_radius = layout_radius(ml);
    char *mjson = cbm_layout_to_json(ml);
    cbm_layout_free(ml);
    if (!mjson) {
        return false;
    }
    yyjson_doc *mldoc = yyjson_read(mjson, strlen(mjson), 0);
    cbm_layout_free_json(mjson);
    if (!mldoc) {
        return false;
    }
    yyjson_mut_val *entry = yyjson_mut_obj(mdoc);
    yyjson_val *mlroot = yyjson_doc_get_root(mldoc);
    yyjson_val *mn = yyjson_obj_get(mlroot, "nodes");
    yyjson_val *me = yyjson_obj_get(mlroot, "edges");
    if (mn) {
        yyjson_mut_obj_add_val(mdoc, entry, "nodes", yyjson_val_mut_copy(mdoc, mn));
    }
    if (me) {
        yyjson_mut_obj_add_val(mdoc, entry, "edges", yyjson_val_mut_copy(mdoc, me));
    }
    yyjson_doc_free(mldoc);

    double dist = primary_radius + miss_radius + LAYOUT_GALAXY_PAD;
    if (dist < LAYOUT_GALAXY_SPACING) {
        dist = LAYOUT_GALAXY_SPACING;
    }
    yyjson_mut_val *offset = yyjson_mut_obj(mdoc);
    yyjson_mut_obj_add_real(mdoc, offset, "x", 0.0);
    yyjson_mut_obj_add_real(mdoc, offset, "y", -dist);
    yyjson_mut_obj_add_real(mdoc, offset, "z", 0.0);
    yyjson_mut_obj_add_val(mdoc, entry, "offset", offset);

    yyjson_mut_obj_add_val(mdoc, mroot, "missed_graph", entry);
    return true;
}

static void handle_layout(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    char max_str[32] = {0};
    char graph_str[32] = {0};

    if (!cbm_http_query_param(req->query, "project", project, (int)sizeof(project)) ||
        project[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing project parameter\"}");
        return;
    }

    int max_nodes = 0; /* 0 → layout default budget */
    if (cbm_http_query_param(req->query, "max_nodes", max_str, (int)sizeof(max_str))) {
        int v = atoi(max_str);
        if (v > 0)
            max_nodes = v;
    }

    /* graph=missed (#963): lay out the derived miss graph (shadow project
     * "<name>::missed" inside the SAME db file) instead of the code graph —
     * only files the indexer could not fully cover, as their file structure.
     * The db file still resolves from the validated base project name. */
    bool missed_graph = false;
    if (cbm_http_query_param(req->query, "graph", graph_str, (int)sizeof(graph_str))) {
        missed_graph = strcmp(graph_str, "missed") == 0;
    }
    char scoped_project[320];
    if (missed_graph) {
        cbm_store_coverage_shadow_project(scoped_project, sizeof(scoped_project), project);
    } else {
        snprintf(scoped_project, sizeof(scoped_project), "%s", project);
    }

    char db_path[1024];
    db_path_for_project(project, db_path, sizeof(db_path));

    if (!cbm_file_exists(db_path)) {
        cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"project not found\"}");
        return;
    }

    cbm_store_t *store = cbm_store_open_path_query(db_path);
    if (!store) {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"cannot open store\"}");
        return;
    }

    /* level=regions (CBM Atlas): the coarsest level of detail — one body per
     * region instead of one per node. Regions do not mix with the missed
     * skeleton or cross-repo satellites; the client asks for those at finer
     * levels. */
    char level_str[32] = {0};
    if (cbm_http_query_param(req->query, "level", level_str, (int)sizeof(level_str)) &&
        strcmp(level_str, "regions") == 0 && !missed_graph) {
        char *regions_json = cbm_layout_regions_json(store, scoped_project);
        cbm_store_close(store);
        if (!regions_json) {
            cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"region computation failed\"}");
            return;
        }
        cbm_http_reply_buf(c, 200, g_cors_json, regions_json, strlen(regions_json));
        cbm_free(CBM_MEM_CLASS_OTHER, regions_json);
        return;
    }

    /* scope=region:<id> — full-detail layout of one region's files only. */
    char scope_str[64] = {0};
    int scope_region = -1;
    if (cbm_http_query_param(req->query, "scope", scope_str, (int)sizeof(scope_str)) &&
        strncmp(scope_str, "region:", 7) == 0) {
        scope_region = atoi(scope_str + 7);
        if (scope_region < 0) {
            cbm_store_close(store);
            cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"invalid scope\"}");
            return;
        }
    }
    if (scope_region >= 0 && !missed_graph) {
        cbm_layout_result_t *scoped =
            cbm_layout_compute_region(store, scoped_project, scope_region, max_nodes);
        cbm_store_close(store);
        if (!scoped) {
            cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"unknown region\"}");
            return;
        }
        char *scoped_json = cbm_layout_to_json(scoped);
        cbm_layout_free(scoped);
        if (!scoped_json) {
            cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"JSON serialization failed\"}");
            return;
        }
        cbm_http_reply_buf(c, 200, g_cors_json, scoped_json, strlen(scoped_json));
        cbm_layout_free_json(scoped_json);
        return;
    }

    cbm_layout_result_t *layout =
        cbm_layout_compute(store, scoped_project, CBM_LAYOUT_OVERVIEW, NULL, 0, max_nodes);

    /* Find linked projects from CROSS_* edges. Keep `store` open through the
     * linked-projects loop below so we can resolve target Route QNs against
     * the linked stores when populating cross_edges. */
    char *linked[LAYOUT_MAX_LINKED];
    int linked_count = find_cross_repo_targets(store, project, linked, LAYOUT_MAX_LINKED);

    if (!layout) {
        cbm_store_close(store);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"layout computation failed\"}");
        return;
    }

    /* Capture primary cluster radius before freeing the layout. */
    double primary_radius = layout_radius(layout);

    /* Build JSON: primary layout + linked_projects */
    char *primary_json = cbm_layout_to_json(layout);
    cbm_layout_free(layout);
    if (!primary_json) {
        cbm_store_close(store);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"JSON serialization failed\"}");
        return;
    }

    /* Fast path: no satellites to attach. The missed skeleton only decorates
     * the CODE graph — a graph=missed request already IS the miss graph. */
    if (linked_count == 0 && missed_graph) {
        cbm_store_close(store);
        cbm_http_reply_buf(c, 200, g_cors_json, primary_json, strlen(primary_json));
        cbm_layout_free_json(primary_json);
        return;
    }

    /* Parse primary JSON and append missed_graph + linked_projects */
    yyjson_doc *pdoc = yyjson_read(primary_json, strlen(primary_json), 0);
    cbm_layout_free_json(primary_json);
    if (!pdoc) {
        cbm_store_close(store);
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"JSON parse failed\"}");
        return;
    }

    yyjson_mut_doc *mdoc = yyjson_doc_mut_copy(pdoc, NULL);
    yyjson_doc_free(pdoc);
    yyjson_mut_val *mroot = yyjson_mut_doc_get_root(mdoc);

    if (!missed_graph) {
        (void)attach_missed_graph(mdoc, mroot, store, project, primary_radius);
    }

    yyjson_mut_val *lp_arr = yyjson_mut_arr(mdoc);

    for (int li = 0; li < linked_count; li++) {
        char lp_path[1024];
        db_path_for_project(linked[li], lp_path, sizeof(lp_path));
        if (!cbm_file_exists(lp_path)) {
            free(linked[li]);
            continue;
        }

        cbm_store_t *lp_store = cbm_store_open_path_query(lp_path);
        if (!lp_store) {
            free(linked[li]);
            continue;
        }

        /* Keep lp_store open through cross_edges resolution below. */
        cbm_layout_result_t *lp_layout =
            cbm_layout_compute(lp_store, linked[li], CBM_LAYOUT_OVERVIEW, NULL, 0, max_nodes);

        if (!lp_layout) {
            cbm_store_close(lp_store);
            free(linked[li]);
            continue;
        }

        double sat_radius = layout_radius(lp_layout);
        char *lp_json = cbm_layout_to_json(lp_layout);
        cbm_layout_free(lp_layout);
        if (!lp_json) {
            cbm_store_close(lp_store);
            free(linked[li]);
            continue;
        }

        /* Parse linked project layout */
        yyjson_doc *lpdoc = yyjson_read(lp_json, strlen(lp_json), 0);
        cbm_layout_free_json(lp_json);
        if (!lpdoc) {
            cbm_store_close(lp_store);
            free(linked[li]);
            continue;
        }

        yyjson_mut_doc *lm = yyjson_doc_mut_copy(lpdoc, NULL);
        yyjson_doc_free(lpdoc);
        yyjson_mut_val *lmroot = yyjson_mut_doc_get_root(lm);

        /* Build linked project entry */
        yyjson_mut_val *entry = yyjson_mut_obj(mdoc);
        yyjson_mut_obj_add_strcpy(mdoc, entry, "project", linked[li]);

        /* Copy nodes and edges from linked layout */
        yyjson_mut_val *ln = yyjson_mut_obj_get(lmroot, "nodes");
        yyjson_mut_val *le = yyjson_mut_obj_get(lmroot, "edges");
        if (ln) {
            yyjson_mut_obj_add_val(mdoc, entry, "nodes", yyjson_mut_val_mut_copy(mdoc, ln));
        }
        if (le) {
            yyjson_mut_obj_add_val(mdoc, entry, "edges", yyjson_mut_val_mut_copy(mdoc, le));
        }

        /* Compute galaxy offset: evenly spaced around primary, far enough out
         * that the primary cluster (radius primary_radius) and the satellite
         * cluster (radius sat_radius) don't overlap. Bounded below by
         * LAYOUT_GALAXY_SPACING for trivially small projects. */
        double angle = (2.0 * 3.14159265358979) * (double)li / (double)linked_count;
        double dist = primary_radius + sat_radius + LAYOUT_GALAXY_PAD;
        if (dist < LAYOUT_GALAXY_SPACING) {
            dist = LAYOUT_GALAXY_SPACING;
        }
        yyjson_mut_val *offset = yyjson_mut_obj(mdoc);
        yyjson_mut_obj_add_real(mdoc, offset, "x", cos(angle) * dist);
        yyjson_mut_obj_add_real(mdoc, offset, "y", sin(angle) * dist);
        yyjson_mut_obj_add_real(mdoc, offset, "z", 0.0);
        yyjson_mut_obj_add_val(mdoc, entry, "offset", offset);

        /* Populate cross_edges connecting primary→this linked galaxy. Each
         * entry: {source: <primary node id>, target: <linked node id>, type}.
         *
         * A CROSS_* edge in the source store points caller_id → local_route_id
         * (a Route node in the source store). The Route's qualified_name is
         * canonical and the same Route exists in the linked store too — that's
         * the cross-repo matching contract. Join edges → nodes in source to
         * pull the QN, then look it up in the linked store. */
        yyjson_mut_val *cross_arr = yyjson_mut_arr(mdoc);
        struct sqlite3 *src_db = cbm_store_get_db(store);
        struct sqlite3 *lp_db = cbm_store_get_db(lp_store);
        if (src_db && lp_db) {
            sqlite3_stmt *eq = NULL;
            if (sqlite3_prepare_v2(src_db,
                                   "SELECT e.source_id, e.type, n.qualified_name "
                                   "FROM edges e JOIN nodes n "
                                   "  ON n.id = e.target_id AND n.project = e.project "
                                   "WHERE e.project = ?1 AND e.type LIKE 'CROSS_%' "
                                   "  AND (json_extract(e.properties, '$.target_project') = ?2 "
                                   "    OR EXISTS (SELECT 1 FROM json_each(e.properties, "
                                   "      '$.targets') t WHERE json_extract(t.value, "
                                   "      '$.target_project') = ?2)) "
                                   "  AND n.qualified_name IS NOT NULL",
                                   -1, &eq, NULL) == SQLITE_OK) {
                sqlite3_bind_text(eq, 1, project, -1, SQLITE_STATIC);
                sqlite3_bind_text(eq, 2, linked[li], -1, SQLITE_STATIC);

                sqlite3_stmt *lookup = NULL;
                sqlite3_prepare_v2(lp_db,
                                   "SELECT id FROM nodes WHERE project = ?2 "
                                   "AND qualified_name = ?1 LIMIT 1",
                                   -1, &lookup, NULL);

                while (sqlite3_step(eq) == SQLITE_ROW) {
                    int64_t src_id = sqlite3_column_int64(eq, 0);
                    const char *etype = (const char *)sqlite3_column_text(eq, 1);
                    const char *qn = (const char *)sqlite3_column_text(eq, 2);
                    if (!qn || !etype || !lookup) {
                        continue;
                    }
                    sqlite3_reset(lookup);
                    sqlite3_clear_bindings(lookup);
                    sqlite3_bind_text(lookup, 1, qn, -1, SQLITE_STATIC);
                    sqlite3_bind_text(lookup, 2, linked[li], -1, SQLITE_STATIC);
                    if (sqlite3_step(lookup) != SQLITE_ROW) {
                        continue;
                    }
                    int64_t tgt_id = sqlite3_column_int64(lookup, 0);
                    yyjson_mut_val *ce = yyjson_mut_obj(mdoc);
                    yyjson_mut_obj_add_int(mdoc, ce, "source", src_id);
                    yyjson_mut_obj_add_int(mdoc, ce, "target", tgt_id);
                    yyjson_mut_obj_add_strcpy(mdoc, ce, "type", etype);
                    yyjson_mut_arr_append(cross_arr, ce);
                }
                if (lookup)
                    sqlite3_finalize(lookup);
                sqlite3_finalize(eq);
            }
        }
        yyjson_mut_obj_add_val(mdoc, entry, "cross_edges", cross_arr);

        cbm_store_close(lp_store);
        yyjson_mut_arr_append(lp_arr, entry);
        yyjson_mut_doc_free(lm);
        free(linked[li]);
    }

    /* Next to linked_projects: an empty list alone cannot tell "never linked"
     * from "linked, nothing matched". */
    (void)cbm_cross_repo_add_status_json(mdoc, mroot, store, project);
    cbm_store_close(store);
    yyjson_mut_obj_add_val(mdoc, mroot, "linked_projects", lp_arr);

    size_t len = 0;
    char *final_json = yyjson_mut_write(mdoc, 0, &len);
    yyjson_mut_doc_free(mdoc);

    if (final_json) {
        cbm_http_reply_buf(c, 200, g_cors_json, final_json, len);
        free(final_json);
    } else {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"JSON write failed\"}");
    }
}

/* ── CBM Atlas data services (tree, symbol, flows) ────────────── */

/* Open the query store for ?project=... or reply with the right error.
 * Returns NULL after replying. */
static cbm_store_t *atlas_open_project(cbm_http_conn_t *c, const cbm_http_req_t *req, char *project,
                                       size_t project_cap) {
    if (!cbm_http_query_param(req->query, "project", project, (int)project_cap) ||
        project[0] == '\0') {
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing project parameter\"}");
        return NULL;
    }
    char db_path[1024];
    db_path_for_project(project, db_path, sizeof(db_path));
    if (!cbm_file_exists(db_path)) {
        cbm_http_replyf(c, 404, g_cors_json, "{\"error\":\"project not found\"}");
        return NULL;
    }
    cbm_store_t *store = cbm_store_open_path_query(db_path);
    if (!store)
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"cannot open store\"}");
    return store;
}

static void atlas_reply_json(cbm_http_conn_t *c, char *json, int missing_status,
                             const char *missing_body) {
    if (!json) {
        cbm_http_replyf(c, missing_status, g_cors_json, "%s", missing_body);
        return;
    }
    cbm_http_replyf(c, 200, g_cors_json, "%s", json);
    cbm_free(CBM_MEM_CLASS_OTHER, json);
}

/* GET /api/tree?project=X&path=src/foo — Modules aggregates. */
static void handle_atlas_tree(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char path[512] = {0};
    cbm_http_query_param(req->query, "path", path, (int)sizeof(path));
    char *json = cbm_atlas_tree_json(store, project, path);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"tree computation failed\"}");
}

/* GET /api/symbol?project=X&id=N (or &qn=...) — the symbol bundle. */
static void handle_atlas_symbol(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char id_str[32] = {0};
    char qn[1024] = {0};
    char limit_str[16] = {0};
    char offset_str[16] = {0};
    int64_t id = -1;
    if (cbm_http_query_param(req->query, "id", id_str, (int)sizeof(id_str)) && id_str[0])
        id = strtoll(id_str, NULL, 10);
    cbm_http_query_param(req->query, "qn", qn, (int)sizeof(qn));
    int limit = 0, offset = 0;
    if (cbm_http_query_param(req->query, "limit", limit_str, (int)sizeof(limit_str)))
        limit = atoi(limit_str);
    if (cbm_http_query_param(req->query, "offset", offset_str, (int)sizeof(offset_str)))
        offset = atoi(offset_str);
    if (id < 0 && qn[0] == '\0') {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing id or qn parameter\"}");
        return;
    }
    char *json = cbm_atlas_symbol_json(store, project, id, qn[0] ? qn : NULL, limit, offset);
    cbm_store_close(store);
    atlas_reply_json(c, json, 404, "{\"error\":\"symbol not found\"}");
}

static void handle_atlas_repository(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char *json = cbm_atlas_repository_json(store, project);
    cbm_store_close(store);
    if (!json) {
        atlas_reply_json(c, NULL, 500, "{\"error\":\"repository map unavailable\"}");
        return;
    }
    size_t length = strlen(json);
    /* A full 20k-node map can exceed 10 MiB. Busy browsers need more than the
     * ordinary one-second budget to consume it; retain a strict five-second
     * bound and the transport's immediate daemon-shutdown interrupt. */
    if (length > 1024 * 1024)
        cbm_http_conn_set_send_deadline_ms(c, 5000);
    cbm_http_reply_buf(c, 200, g_cors_json, json, length);
    cbm_free(CBM_MEM_CLASS_OTHER, json);
}

static void handle_atlas_impact_analysis(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0}, file[CBM_SZ_2K] = {0}, node[CBM_SZ_2K] = {0}, refresh[8] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    cbm_http_query_param(req->query, "file", file, sizeof(file));
    cbm_http_query_param(req->query, "node", node, sizeof(node));
    cbm_http_query_param(req->query, "refresh", refresh, sizeof(refresh));
    int64_t id = node[0] == '#' ? strtoll(node + 1, NULL, 10) : -1;
    char *json = cbm_atlas_impact_analysis_request(
        store, project, file, id, node[0] && node[0] != '#' ? node : NULL, !strcmp(refresh, "1"));
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"impact analysis unavailable\"}");
}

/* GET /api/metrics?project=X — the Dashboard payload. */
static void handle_atlas_metrics(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char *json = cbm_atlas_metrics_json(store, project);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"metrics computation failed\"}");
}

/* Attach per-hop guard chains to a trace JSON (guards=1): for each
 * consecutive path pair, find the CALLS edge's call-site line and run the
 * on-demand guard extraction in the caller's file. Best-effort — hops
 * without a resolvable site simply get no guards array. */
static char *atlas_trace_attach_guards(cbm_store_t *store, const char *project, char *json) {
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
    if (!doc)
        return json;
    yyjson_val *path = yyjson_obj_get(yyjson_doc_get_root(doc), "path");
    size_t hops = path ? yyjson_arr_size(path) : 0;
    if (hops < 2) {
        yyjson_doc_free(doc);
        return json;
    }
    yyjson_mut_doc *mut = yyjson_doc_mut_copy(doc, cbm_json_writer_allocator());
    yyjson_doc_free(doc);
    if (!mut)
        return json;
    yyjson_mut_val *mpath = yyjson_mut_obj_get(yyjson_mut_doc_get_root(mut), "path");
    struct sqlite3 *db = cbm_store_get_db(store);
    for (size_t i = 0; i + 1 < hops && db; i++) {
        yyjson_mut_val *from = yyjson_mut_arr_get(mpath, i);
        yyjson_mut_val *to = yyjson_mut_arr_get(mpath, i + 1);
        int64_t from_id = yyjson_mut_get_int(yyjson_mut_obj_get(from, "id"));
        int64_t to_id = yyjson_mut_get_int(yyjson_mut_obj_get(to, "id"));
        const char *from_file = yyjson_mut_get_str(yyjson_mut_obj_get(from, "file_path"));
        if (!from_file)
            continue;
        sqlite3_stmt *st = NULL;
        int line = -1;
        if (sqlite3_prepare_v2(db,
                               "SELECT properties FROM edges WHERE project=?1 AND "
                               "source_id=?2 AND target_id=?3 AND type='CALLS' LIMIT 1",
                               -1, &st, NULL) == SQLITE_OK) {
            sqlite3_bind_text(st, 1, project, -1, SQLITE_STATIC);
            sqlite3_bind_int64(st, 2, from_id);
            sqlite3_bind_int64(st, 3, to_id);
            if (sqlite3_step(st) == SQLITE_ROW) {
                const char *props = (const char *)sqlite3_column_text(st, 0);
                if (props) {
                    yyjson_doc *pd = yyjson_read(props, strlen(props), 0);
                    if (pd) {
                        line = (int)yyjson_get_int(yyjson_obj_get(yyjson_doc_get_root(pd), "line"));
                        yyjson_doc_free(pd);
                    }
                }
            }
            sqlite3_finalize(st);
        }
        if (line <= 0)
            continue;
        char *gj = cbm_atlas_callsite_guards_json(store, project, from_file, line);
        if (!gj)
            continue;
        yyjson_doc *gd = yyjson_read(gj, strlen(gj), 0);
        cbm_free(CBM_MEM_CLASS_OTHER, gj);
        if (!gd)
            continue;
        yyjson_val *garr = yyjson_obj_get(yyjson_doc_get_root(gd), "guards");
        if (garr) {
            yyjson_mut_val *copy = yyjson_val_mut_copy(mut, garr);
            if (copy)
                yyjson_mut_obj_add_val(mut, to, "guards", copy);
        }
        yyjson_doc_free(gd);
    }
    char *out = yyjson_mut_write_opts(mut, 0, cbm_json_writer_allocator(), NULL, NULL);
    yyjson_mut_doc_free(mut);
    if (!out)
        return json;
    cbm_free(CBM_MEM_CLASS_OTHER, json);
    return out;
}

/* GET /api/trace?project=X&from=QN|#id&to=QN|#id&mode=calls|data — A→B. */
static void handle_atlas_trace(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char from_str[1024] = {0};
    char to_str[1024] = {0};
    char mode[16] = {0};
    cbm_http_query_param(req->query, "from", from_str, (int)sizeof(from_str));
    cbm_http_query_param(req->query, "to", to_str, (int)sizeof(to_str));
    cbm_http_query_param(req->query, "mode", mode, (int)sizeof(mode));
    if (!from_str[0] || !to_str[0]) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing from/to parameter\"}");
        return;
    }
    int64_t from_id = from_str[0] == '#' ? strtoll(from_str + 1, NULL, 10) : -1;
    int64_t to_id = to_str[0] == '#' ? strtoll(to_str + 1, NULL, 10) : -1;
    char *json = cbm_atlas_trace_json(store, project, from_id, from_id < 0 ? from_str : NULL, to_id,
                                      to_id < 0 ? to_str : NULL, mode[0] ? mode : "calls");
    char wantg[8] = {0};
    cbm_http_query_param(req->query, "guards", wantg, (int)sizeof(wantg));
    if (json && wantg[0] == '1')
        json = atlas_trace_attach_guards(store, project, json);
    json = cbm_atlas_attach_observed(store, project, json);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"trace failed\"}");
}

/* Attach runtime observation to a trace ("path") or flow-detail ("steps")
 * JSON: every hop whose (caller, callee) pair appears in observed_calls
 * gains "observed": {count, label, last_seen}. Observation is qn-keyed
 * (reindex-proof), so hop ids resolve to qualified names first. Absence
 * adds nothing — an unobserved hop stays merely possible, never "dead". */
char *cbm_atlas_attach_observed(cbm_store_t *store, const char *project, char *json) {
    if (!json)
        return json;
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
    if (!doc)
        return json;
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool is_trace = yyjson_obj_get(root, "path") != NULL;
    bool is_flow = yyjson_obj_get(root, "steps") != NULL;
    if (!is_trace && !is_flow) {
        yyjson_doc_free(doc);
        return json;
    }
    yyjson_mut_doc *mut = yyjson_doc_mut_copy(doc, cbm_json_writer_allocator());
    yyjson_doc_free(doc);
    if (!mut)
        return json;
    yyjson_mut_val *mroot = yyjson_mut_doc_get_root(mut);
    yyjson_mut_val *arr = yyjson_mut_obj_get(mroot, is_trace ? "path" : "steps");
    size_t count = arr ? yyjson_mut_arr_size(arr) : 0;
    struct sqlite3 *db = cbm_store_get_db(store);
    sqlite3_stmt *qn_stmt = NULL;
    if (count >= 2 && db)
        (void)sqlite3_prepare_v2(db, "SELECT qualified_name FROM nodes WHERE id=?1 LIMIT 1", -1,
                                 &qn_stmt, NULL);
    if (qn_stmt) {
        /* Per-request id→qn memo: flows revisit parents for every child. */
        enum { OBS_MEMO_MAX = 64 };
        int64_t memo_id[OBS_MEMO_MAX];
        char memo_qn[OBS_MEMO_MAX][512];
        int memo_count = 0;
        for (size_t i = is_trace ? 1 : 0; i < count; i++) {
            yyjson_mut_val *step = yyjson_mut_arr_get(arr, i);
            yyjson_mut_val *parent = NULL;
            if (is_trace) {
                parent = yyjson_mut_arr_get(arr, i - 1);
            } else {
                int64_t pidx = yyjson_mut_get_int(yyjson_mut_obj_get(step, "parent"));
                if (pidx < 0 || (size_t)pidx >= count)
                    continue;
                parent = yyjson_mut_arr_get(arr, (size_t)pidx);
            }
            const int64_t ids[2] = {yyjson_mut_get_int(yyjson_mut_obj_get(parent, "id")),
                                    yyjson_mut_get_int(yyjson_mut_obj_get(step, "id"))};
            const char *qns[2] = {NULL, NULL};
            for (int side = 0; side < 2; side++) {
                for (int m = 0; m < memo_count; m++)
                    if (memo_id[m] == ids[side]) {
                        qns[side] = memo_qn[m];
                        break;
                    }
                if (qns[side])
                    continue;
                sqlite3_reset(qn_stmt);
                sqlite3_bind_int64(qn_stmt, 1, ids[side]);
                if (sqlite3_step(qn_stmt) == SQLITE_ROW && memo_count < OBS_MEMO_MAX) {
                    const char *qn = (const char *)sqlite3_column_text(qn_stmt, 0);
                    if (qn) {
                        memo_id[memo_count] = ids[side];
                        snprintf(memo_qn[memo_count], sizeof(memo_qn[0]), "%s", qn);
                        qns[side] = memo_qn[memo_count];
                        memo_count++;
                    }
                }
            }
            if (!qns[0] || !qns[1])
                continue;
            long long observed_count = 0;
            char label[256], last_seen[64];
            if (cbm_store_observed_lookup(store, project, qns[0], qns[1], &observed_count, label,
                                          sizeof(label), last_seen,
                                          sizeof(last_seen)) != CBM_STORE_OK ||
                observed_count <= 0)
                continue;
            yyjson_mut_val *obs = yyjson_mut_obj(mut);
            yyjson_mut_obj_add_int(mut, obs, "count", observed_count);
            yyjson_mut_obj_add_strcpy(mut, obs, "label", label);
            yyjson_mut_obj_add_strcpy(mut, obs, "last_seen", last_seen);
            yyjson_mut_obj_add_val(mut, step, "observed", obs);
        }
        sqlite3_finalize(qn_stmt);
    }
    char *out = yyjson_mut_write_opts(mut, 0, cbm_json_writer_allocator(), NULL, NULL);
    yyjson_mut_doc_free(mut);
    if (!out)
        return json;
    cbm_free(CBM_MEM_CLASS_OTHER, json);
    return out;
}

/* GET /api/who?project=X&file=PATH — who can help with this file:
 * authorship as evidence from the cached churn scan. */
static void handle_atlas_who(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char file[1024] = {0};
    cbm_http_query_param(req->query, "file", file, (int)sizeof(file));
    if (!file[0]) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing file parameter\"}");
        return;
    }
    char *json = cbm_atlas_who_json(store, project, file);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"who failed\"}");
}

/* GET /api/symbol-history?project=X&file=PATH&start=N&end=N — per-symbol
 * git history (log -L over the symbol's line range), on demand. */
static void handle_atlas_symbol_history(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char file[1024] = {0};
    char start_str[32] = {0};
    char end_str[32] = {0};
    cbm_http_query_param(req->query, "file", file, (int)sizeof(file));
    cbm_http_query_param(req->query, "start", start_str, (int)sizeof(start_str));
    cbm_http_query_param(req->query, "end", end_str, (int)sizeof(end_str));
    long long start_line = strtoll(start_str, NULL, 10);
    long long end_line = strtoll(end_str, NULL, 10);
    if (!file[0] || start_line < 1 || end_line < start_line) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing or invalid file/start/end\"}");
        return;
    }
    char *json = cbm_atlas_symbol_history_json(store, project, file, start_line, end_line);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"symbol history failed\"}");
}

/* GET /api/impact?project=X&node=QN|#id — reverse reachability: who could
 * notice a change to this symbol, at what distance, in which regions, and
 * which test functions reach it. */
static void handle_atlas_impact(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char node_str[1024] = {0};
    cbm_http_query_param(req->query, "node", node_str, (int)sizeof(node_str));
    if (!node_str[0]) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing node parameter\"}");
        return;
    }
    int64_t node_id = node_str[0] == '#' ? strtoll(node_str + 1, NULL, 10) : -1;
    char *json = cbm_atlas_impact_json(store, project, node_id, node_id < 0 ? node_str : NULL);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"impact failed\"}");
}

/* Attach guard chains to a flow-detail JSON (guards=1): each step's call
 * site is (steps[step.parent] → step); the guard chain is extracted in the
 * parent's file. Best-effort, same contract as the trace variant. */
static char *atlas_flow_attach_guards(cbm_store_t *store, const char *project, char *json) {
    yyjson_doc *doc = yyjson_read(json, strlen(json), 0);
    if (!doc)
        return json;
    yyjson_val *steps = yyjson_obj_get(yyjson_doc_get_root(doc), "steps");
    size_t count = steps ? yyjson_arr_size(steps) : 0;
    if (count < 2) {
        yyjson_doc_free(doc);
        return json;
    }
    yyjson_mut_doc *mut = yyjson_doc_mut_copy(doc, cbm_json_writer_allocator());
    yyjson_doc_free(doc);
    if (!mut)
        return json;
    yyjson_mut_val *msteps = yyjson_mut_obj_get(yyjson_mut_doc_get_root(mut), "steps");
    struct sqlite3 *db = cbm_store_get_db(store);
    for (size_t i = 1; i < count && db; i++) {
        yyjson_mut_val *step = yyjson_mut_arr_get(msteps, i);
        int64_t parent_index = yyjson_mut_get_int(yyjson_mut_obj_get(step, "parent"));
        if (parent_index < 0 || (size_t)parent_index >= count)
            continue;
        yyjson_mut_val *parent = yyjson_mut_arr_get(msteps, (size_t)parent_index);
        int64_t from_id = yyjson_mut_get_int(yyjson_mut_obj_get(parent, "id"));
        int64_t to_id = yyjson_mut_get_int(yyjson_mut_obj_get(step, "id"));
        const char *from_file = yyjson_mut_get_str(yyjson_mut_obj_get(parent, "file_path"));
        if (!from_file)
            continue;
        sqlite3_stmt *st = NULL;
        int line = -1;
        if (sqlite3_prepare_v2(db,
                               "SELECT properties FROM edges WHERE project=?1 AND "
                               "source_id=?2 AND target_id=?3 AND type='CALLS' LIMIT 1",
                               -1, &st, NULL) == SQLITE_OK) {
            sqlite3_bind_text(st, 1, project, -1, SQLITE_STATIC);
            sqlite3_bind_int64(st, 2, from_id);
            sqlite3_bind_int64(st, 3, to_id);
            if (sqlite3_step(st) == SQLITE_ROW) {
                const char *props = (const char *)sqlite3_column_text(st, 0);
                if (props) {
                    yyjson_doc *pd = yyjson_read(props, strlen(props), 0);
                    if (pd) {
                        line = (int)yyjson_get_int(yyjson_obj_get(yyjson_doc_get_root(pd), "line"));
                        yyjson_doc_free(pd);
                    }
                }
            }
            sqlite3_finalize(st);
        }
        if (line <= 0)
            continue;
        char *gj = cbm_atlas_callsite_guards_json(store, project, from_file, line);
        if (!gj)
            continue;
        yyjson_doc *gd = yyjson_read(gj, strlen(gj), 0);
        cbm_free(CBM_MEM_CLASS_OTHER, gj);
        if (!gd)
            continue;
        yyjson_val *garr = yyjson_obj_get(yyjson_doc_get_root(gd), "guards");
        if (garr && yyjson_arr_size(garr) > 0) {
            yyjson_mut_val *copy = yyjson_val_mut_copy(mut, garr);
            if (copy)
                yyjson_mut_obj_add_val(mut, step, "guards", copy);
        }
        yyjson_doc_free(gd);
    }
    char *out = yyjson_mut_write_opts(mut, 0, cbm_json_writer_allocator(), NULL, NULL);
    yyjson_mut_doc_free(mut);
    if (!out)
        return json;
    cbm_free(CBM_MEM_CLASS_OTHER, json);
    return out;
}

/* GET /api/why?project=X&id=N|qn=Q&dir=up|down — the trigger tree. */
static void handle_atlas_why(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char idbuf[32] = {0};
    char qn[1024] = {0};
    char dir[8] = {0};
    cbm_http_query_param(req->query, "id", idbuf, (int)sizeof(idbuf));
    cbm_http_query_param(req->query, "qn", qn, (int)sizeof(qn));
    cbm_http_query_param(req->query, "dir", dir, (int)sizeof(dir));
    if (!idbuf[0] && !qn[0]) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing id or qn parameter\"}");
        return;
    }
    int64_t id = idbuf[0] ? strtoll(idbuf, NULL, 10) : -1;
    bool upward = strcmp(dir, "down") != 0;
    char *json = cbm_atlas_why_json(store, project, id, qn[0] ? qn : NULL, upward);
    cbm_store_close(store);
    atlas_reply_json(c, json, 404, "{\"error\":\"symbol not found\"}");
}

/* GET /api/handout?project=X — the self-contained newcomer document. */
static void handle_atlas_handout(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char *html = cbm_atlas_handout_html(store, project);
    cbm_store_close(store);
    if (!html) {
        cbm_http_replyf(c, 500, g_cors_json, "{\"error\":\"handout generation failed\"}");
        return;
    }
    cbm_http_replyf(c, 200, g_cors_html, "%s", html);
    cbm_free(CBM_MEM_CLASS_OTHER, html);
}

/* GET /api/blast?project=X&files=a,b,c — bucket a file list by region. */
static void handle_atlas_blast(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char files[8192] = {0};
    cbm_http_query_param(req->query, "files", files, (int)sizeof(files));
    if (!files[0]) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"missing files parameter\"}");
        return;
    }
    char *json = cbm_atlas_blast_json(store, project, files);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"blast failed\"}");
}

/* GET /api/bridges?project=X — boundary spanners by distinct-region reach. */
static void handle_atlas_bridges(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char *json = cbm_atlas_bridges_json(store, project);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"bridges failed\"}");
}

/* GET /api/scent?project=X&q=pattern — per-region search hit counts. */
static void handle_atlas_scent(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char q[256] = {0};
    cbm_http_query_param(req->query, "q", q, (int)sizeof(q));
    if (strlen(q) < 2) {
        cbm_store_close(store);
        cbm_http_replyf(c, 400, g_cors_json, "{\"error\":\"q must be at least 2 characters\"}");
        return;
    }
    char *json = cbm_atlas_scent_json(store, project, q);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"scent failed\"}");
}

/* GET /api/flows?project=X — ranked entry→terminal flows. */
static void handle_atlas_flows(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char *json = cbm_atlas_flows_json(store, project);
    cbm_store_close(store);
    atlas_reply_json(c, json, 500, "{\"error\":\"flow computation failed\"}");
}

/* GET /api/flow?project=X&id=N — one flow's steps. */
static void handle_atlas_flow(cbm_http_conn_t *c, const cbm_http_req_t *req) {
    char project[256] = {0};
    cbm_store_t *store = atlas_open_project(c, req, project, sizeof(project));
    if (!store)
        return;
    char id_str[16] = {0};
    int id = -1;
    if (cbm_http_query_param(req->query, "id", id_str, (int)sizeof(id_str)))
        id = atoi(id_str);
    char *json = cbm_atlas_flow_json(store, project, id);
    char wantg[8] = {0};
    cbm_http_query_param(req->query, "guards", wantg, (int)sizeof(wantg));
    if (json && wantg[0] == '1')
        json = atlas_flow_attach_guards(store, project, json);
    json = cbm_atlas_attach_observed(store, project, json);
    cbm_store_close(store);
    atlas_reply_json(c, json, 404, "{\"error\":\"unknown flow\"}");
}

/* ── Handle JSON-RPC request ──────────────────────────────────── */

static yyjson_val *json_unique_member(yyjson_val *object, const char *name) {
    if (!yyjson_is_obj(object))
        return NULL;
    yyjson_val *found = NULL;
    size_t index, maximum;
    yyjson_val *key, *value;
    yyjson_obj_foreach(object, index, maximum, key, value) {
        if (strcmp(yyjson_get_str(key), name) == 0) {
            if (found)
                return NULL;
            found = value;
        }
    }
    return found;
}

/* Tools the browser may call through /rpc: the read-only query surface and
 * nothing that mutates the index. Writes (index_repository, delete_project,
 * ingest_traces, manage_adr updates) stay on the dedicated /api routes or the
 * MCP transport, where the daemon's mutation guard applies. CBM Atlas is the
 * human's window on the graph; this list is what that window may see. */
static const char *const UI_RPC_READ_TOOLS[] = {
    "list_projects", "get_code_snippet", "get_graph_schema",     "search_graph",
    "search_code",   "trace_path",       "trace_call_path",      "get_architecture",
    "query_graph",   "detect_changes",   "check_index_coverage", "index_status",
};

static bool rpc_tool_is_read_only(const char *name) {
    for (size_t i = 0; i < sizeof(UI_RPC_READ_TOOLS) / sizeof(UI_RPC_READ_TOOLS[0]); i++) {
        if (strcmp(name, UI_RPC_READ_TOOLS[i]) == 0)
            return true;
    }
    return false;
}

/* manage_adr is read-only only in its "get" (the default) and "sections"
 * modes; anything else writes the document and is refused here. A duplicated
 * or non-string "mode" is ambiguous and refused the same way. */
static bool rpc_manage_adr_is_read(yyjson_val *params) {
    yyjson_val *arguments = json_unique_member(params, "arguments");
    if (!arguments)
        /* Only an absent arguments member defaults to "get". A duplicate is ambiguous. */
        return yyjson_obj_get(params, "arguments") == NULL;
    if (!yyjson_is_obj(arguments))
        return false;
    bool mode_seen = false;
    size_t index, maximum;
    yyjson_val *key, *value;
    yyjson_obj_foreach(arguments, index, maximum, key, value) {
        if (strcmp(yyjson_get_str(key), "mode") != 0)
            continue;
        if (mode_seen || !yyjson_is_str(value))
            return false;
        mode_seen = true;
        const char *mode_text = yyjson_get_str(value);
        if (strcmp(mode_text, "get") != 0 && strcmp(mode_text, "sections") != 0)
            return false;
    }
    return true;
}

static bool rpc_is_allowed_for_ui(const char *body, size_t body_len) {
    yyjson_doc *document = yyjson_read(body, body_len, 0);
    if (!document)
        return false;
    yyjson_val *root = yyjson_doc_get_root(document);
    yyjson_val *method = json_unique_member(root, "method");
    yyjson_val *params = json_unique_member(root, "params");
    yyjson_val *name = json_unique_member(params, "name");
    const char *method_text = yyjson_is_str(method) ? yyjson_get_str(method) : NULL;
    const char *name_text = yyjson_is_str(name) ? yyjson_get_str(name) : NULL;
    bool allowed = false;
    if (method_text && strcmp(method_text, "tools/call") == 0 && name_text) {
        if (rpc_tool_is_read_only(name_text))
            allowed = true;
        else if (strcmp(name_text, "manage_adr") == 0)
            allowed = rpc_manage_adr_is_read(params);
    }
    yyjson_doc_free(document);
    return allowed;
}

static void handle_rpc(cbm_http_conn_t *c, const cbm_http_req_t *req, cbm_mcp_server_t *mcp) {
    if (req->body_len == 0 || req->body_len > MAX_BODY_SIZE || !req->body) {
        cbm_http_replyf(c, 400, g_cors_json,
                        "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32600,"
                        "\"message\":\"invalid request size\"},\"id\":null}");
        return;
    }

    if (!rpc_is_allowed_for_ui(req->body, req->body_len)) {
        cbm_http_replyf(c, 403, g_cors_json,
                        "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32601,"
                        "\"message\":\"UI RPC method is not allowed\"},\"id\":null}");
        return;
    }

    /* req->body is NUL-terminated by the transport */
    char *response = cbm_mcp_server_handle(mcp, req->body);

    if (response) {
        cbm_http_replyf(c, 200, g_cors_json, "%s", response);
        free(response);
    } else {
        cbm_http_replyf(c, 204, g_cors, "%s", "");
    }
}

/* ── Request dispatch ─────────────────────────────────────────── */

/* True when the Host header names the loopback interface and exact port the
 * server binds to. Anything else means the request reached us under a
 * name that is not loopback — a rebinding DNS host or a proxy pointed at the
 * local port — which is the DNS-rebinding / cross-site vector against a
 * localhost-only service. */
static bool host_is_this_server(const char *host, int port) {
    char expected[128];
    int length = snprintf(expected, sizeof(expected), "127.0.0.1:%d", port);
    if (length > 0 && (size_t)length < sizeof(expected) && strcmp(host, expected) == 0)
        return true;
    length = snprintf(expected, sizeof(expected), "localhost:%d", port);
    return length > 0 && (size_t)length < sizeof(expected) && strcmp(host, expected) == 0;
}

static bool route_is_protected(const char *path) {
    return strcmp(path, "/api") == 0 || strncmp(path, "/api/", 5) == 0 || strcmp(path, "/rpc") == 0;
}

static bool content_type_is_json(const char *content_type) {
    static const char json_type[] = "application/json";
    size_t type_length = sizeof(json_type) - 1;
    if (strlen(content_type) < type_length)
        return false;
    for (size_t i = 0; i < type_length; i++) {
        if (tolower((unsigned char)content_type[i]) != json_type[i])
            return false;
    }
    const char *suffix = content_type + type_length;
    while (*suffix == ' ' || *suffix == '\t')
        suffix++;
    return *suffix == '\0' || *suffix == ';';
}

static int readiness_hex_nibble(char value) {
    if (value >= '0' && value <= '9') {
        return value - '0';
    }
    if (value >= 'a' && value <= 'f') {
        return value - 'a' + 10;
    }
    return -1;
}

static bool readiness_hex_decode(const char *hex, uint8_t out[CBM_SHA256_DIGEST_LEN]) {
    if (!hex || strlen(hex) != CBM_SHA256_HEX_LEN) {
        return false;
    }
    for (size_t i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        int high = readiness_hex_nibble(hex[i * 2U]);
        int low = readiness_hex_nibble(hex[i * 2U + 1U]);
        if (high < 0 || low < 0) {
            return false;
        }
        out[i] = (uint8_t)((high << 4) | low);
    }
    return true;
}

static void readiness_hex_encode(const uint8_t bytes[CBM_SHA256_DIGEST_LEN],
                                 char out[CBM_SHA256_HEX_LEN + 1U]) {
    static const char hex[] = "0123456789abcdef";
    for (size_t i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        out[i * 2U] = hex[bytes[i] >> 4];
        out[i * 2U + 1U] = hex[bytes[i] & 0x0fU];
    }
    out[CBM_SHA256_HEX_LEN] = '\0';
}

static void handle_ui_readiness(cbm_http_server_t *srv, cbm_http_conn_t *c,
                                const cbm_http_req_t *req) {
    if (!srv->readiness_secret_set) {
        cbm_http_replyf(c, 503, "Cache-Control: no-store\r\n", "%s", "readiness proof unavailable");
        return;
    }
    char challenge_hex[CBM_SHA256_HEX_LEN + 1U];
    uint8_t challenge[CBM_SHA256_DIGEST_LEN];
    static const char prefix[] = "challenge=";
    if (strncmp(req->query, prefix, sizeof(prefix) - 1U) != 0 ||
        strlen(req->query) != sizeof(prefix) - 1U + CBM_SHA256_HEX_LEN) {
        cbm_http_replyf(c, 400, "Cache-Control: no-store\r\n", "%s", "invalid challenge");
        return;
    }
    memcpy(challenge_hex, req->query + sizeof(prefix) - 1U, CBM_SHA256_HEX_LEN);
    challenge_hex[CBM_SHA256_HEX_LEN] = '\0';
    if (!readiness_hex_decode(challenge_hex, challenge)) {
        cbm_secure_zero(challenge, sizeof(challenge));
        cbm_http_replyf(c, 400, "Cache-Control: no-store\r\n", "%s", "invalid challenge");
        return;
    }
    uint8_t proof[CBM_SHA256_DIGEST_LEN];
    char proof_hex[CBM_SHA256_HEX_LEN + 1U];
    cbm_hmac_sha256(srv->readiness_secret, sizeof(srv->readiness_secret), challenge,
                    sizeof(challenge), proof);
    readiness_hex_encode(proof, proof_hex);
    cbm_http_replyf(c, 200,
                    "Content-Type: text/plain; charset=utf-8\r\n"
                    "Cache-Control: no-store\r\n"
                    "X-Content-Type-Options: nosniff\r\n",
                    "%s", proof_hex);
    cbm_secure_zero(challenge, sizeof(challenge));
    cbm_secure_zero(proof, sizeof(proof));
    cbm_secure_zero(proof_hex, sizeof(proof_hex));
}

static bool request_passes_http_security(cbm_http_server_t *srv, cbm_http_conn_t *c,
                                         const cbm_http_req_t *req) {
    if (req->http_minor == 1 && req->host[0] == '\0') {
        cbm_http_replyf(c, 400, "", "%s", "{\"error\":\"Host header required\"}");
        return false;
    }
    if (req->host[0] != '\0' && !host_is_this_server(req->host, srv->port)) {
        cbm_http_replyf(c, 403, "", "%s", "{\"error\":\"forbidden host\"}");
        return false;
    }
    if (req->origin[0] != '\0' &&
        (req->host[0] == '\0' || !origin_is_same_server(req->origin, srv->port) ||
         !origin_matches_host(req->origin, req->host, srv->port))) {
        cbm_http_replyf(c, 403, "", "%s", "{\"error\":\"forbidden origin\"}");
        return false;
    }
    update_cors(req, srv->port);
    bool is_post = strcmp(req->method, "POST") == 0;
    if (route_is_protected(req->path) && is_post && !content_type_is_json(req->content_type)) {
        cbm_http_replyf(c, 415, g_cors_json, "%s", "{\"error\":\"application/json required\"}");
        return false;
    }
    return true;
}

static void dispatch_request(cbm_http_server_t *srv, cbm_http_conn_t *c,
                             const cbm_http_req_t *req) {
    if (!request_passes_http_security(srv, c, req))
        return;

    bool is_get = strcmp(req->method, "GET") == 0;
    bool is_post = strcmp(req->method, "POST") == 0;
    bool is_delete = strcmp(req->method, "DELETE") == 0;

    if (strcmp(req->path, "/api/config") == 0 && (is_get || is_post)) {
        cbm_runtime_settings_note_http_port(srv->port);
        const char *cache = cbm_resolve_cache_dir();
        int status = 200;
        char *json = is_post
                         ? cbm_runtime_settings_apply_json(cache, req->body, req->body_len, &status)
                         : cbm_runtime_settings_get_json(cache);
        if (!json) {
            status = 500;
        }
        cbm_http_replyf(c, status, "Content-Type: application/json\r\nCache-Control: no-store\r\n",
                        "%s", json ? json : "{\"error\":\"Configuration storage unavailable.\"}");
        cbm_free(CBM_MEM_CLASS_OTHER, json);
        return;
    }

    /* OPTIONS preflight for CORS */
    if (strcmp(req->method, "OPTIONS") == 0) {
        cbm_http_replyf(c, 204, g_cors, "%s", "");
        return;
    }

    /* Private-generation proof used only by `daemon start --open`. The
     * challenge is public; the HMAC key exists only in this daemon's
     * authenticated application and HTTP server instances. */
    if (is_get && strcmp(req->path, "/__cbm/ui-readiness") == 0) {
        handle_ui_readiness(srv, c, req);
        return;
    }

    /* POST /rpc → JSON-RPC dispatch (reuses existing MCP tools) */
    if (is_post && cbm_http_path_match(req->path, "/rpc")) {
        handle_rpc(c, req, srv->mcp);
        return;
    }

    /* GET /api/layout → 3D graph layout */
    if (is_get && cbm_http_path_match(req->path, "/api/layout*")) {
        handle_layout(c, req);
        return;
    }

    /* GET /api/tree → CBM Atlas folder aggregates */
    if (is_get && cbm_http_path_match(req->path, "/api/tree*")) {
        handle_atlas_tree(c, req);
        return;
    }

    /* GET /api/symbol-history → per-symbol git log -L evidence.
     * MUST precede /api/symbol*, whose wildcard would swallow it. */
    if (is_get && cbm_http_path_match(req->path, "/api/symbol-history*")) {
        handle_atlas_symbol_history(c, req);
        return;
    }

    /* GET /api/who → who can help with one file (authorship evidence) */
    if (is_get && cbm_http_path_match(req->path, "/api/who*")) {
        handle_atlas_who(c, req);
        return;
    }

    /* GET /api/symbol → CBM Atlas symbol bundle */
    if (is_get && cbm_http_path_match(req->path, "/api/symbol*")) {
        handle_atlas_symbol(c, req);
        return;
    }

    /* GET /api/metrics → CBM Atlas dashboard payload */
    if (is_get && cbm_http_path_match(req->path, "/api/metrics*")) {
        handle_atlas_metrics(c, req);
        return;
    }

    /* GET /api/why → CBM Atlas trigger tree */
    if (is_get && cbm_http_path_match(req->path, "/api/why*")) {
        handle_atlas_why(c, req);
        return;
    }

    /* GET /api/handout → CBM Atlas newcomer document */
    if (is_get && cbm_http_path_match(req->path, "/api/handout*")) {
        handle_atlas_handout(c, req);
        return;
    }

    /* GET /api/blast → CBM Atlas region bucket for a file list */
    if (is_get && cbm_http_path_match(req->path, "/api/blast*")) {
        handle_atlas_blast(c, req);
        return;
    }

    /* GET /api/bridges → CBM Atlas boundary spanners */
    if (is_get && cbm_http_path_match(req->path, "/api/bridges*")) {
        handle_atlas_bridges(c, req);
        return;
    }

    /* GET /api/scent → CBM Atlas per-region search counts */
    if (is_get && cbm_http_path_match(req->path, "/api/scent*")) {
        handle_atlas_scent(c, req);
        return;
    }

    /* GET /api/trace → CBM Atlas A→B reachability */
    if (is_get && cbm_http_path_match(req->path, "/api/trace*")) {
        handle_atlas_trace(c, req);
        return;
    }

    /* GET /api/impact → CBM Atlas reverse reachability from one symbol */
    if (is_get && cbm_http_path_match(req->path, "/api/repository-map")) {
        handle_atlas_repository(c, req);
        return;
    }
    if (is_get && cbm_http_path_match(req->path, "/api/impact-analysis")) {
        handle_atlas_impact_analysis(c, req);
        return;
    }
    if (is_get && cbm_http_path_match(req->path, "/api/impact*")) {
        handle_atlas_impact(c, req);
        return;
    }

    /* GET /api/flows → CBM Atlas flow list */
    if (is_get && cbm_http_path_match(req->path, "/api/flows*")) {
        handle_atlas_flows(c, req);
        return;
    }

    /* GET /api/flow → one CBM Atlas flow */
    if (is_get && cbm_http_path_match(req->path, "/api/flow")) {
        handle_atlas_flow(c, req);
        return;
    }

    /* GET /api/repo-info → git remote / branch for GitHub deep-links */
    if (is_get && cbm_http_path_match(req->path, "/api/repo-info*")) {
        handle_repo_info(c, req);
        return;
    }

    /* POST /api/index → start background indexing */
    if (is_post && cbm_http_path_match(req->path, "/api/index")) {
        handle_index_start(srv, c, req);
        return;
    }

    /* GET /api/index-status → check indexing progress */
    if (is_get && cbm_http_path_match(req->path, "/api/index-status")) {
        handle_index_status(srv, c);
        return;
    }

    /* GET /api/ui-config → language and local UI preferences */
    if (is_get && cbm_http_path_match(req->path, "/api/ui-config")) {
        handle_ui_config(c, req);
        return;
    }

    /* DELETE /api/project → delete a project's .db file */
    if (is_delete && cbm_http_path_match(req->path, "/api/project*")) {
        handle_delete_project(srv, c, req);
        return;
    }

    /* GET /api/browse → directory browser for file picker */
    if (is_get && cbm_http_path_match(req->path, "/api/browse*")) {
        handle_browse(c, req);
        return;
    }

    /* GET /api/adr → get ADR for project */
    if (is_get && cbm_http_path_match(req->path, "/api/adr*")) {
        handle_adr_get(c, req);
        return;
    }

    /* POST /api/adr → save ADR for project */
    if (is_post && cbm_http_path_match(req->path, "/api/adr")) {
        handle_adr_save(srv, c, req);
        return;
    }

    /* GET /api/project-health → check db integrity */
    if (is_get && cbm_http_path_match(req->path, "/api/project-health*")) {
        handle_project_health(c, req, srv);
        return;
    }

    /* GET /api/processes → list running codebase-memory-mcp processes */
    if (is_get && cbm_http_path_match(req->path, "/api/processes")) {
        handle_processes(c);
        return;
    }

    if ((is_get || is_post) && cbm_http_path_match(req->path, "/api/agent-events")) {
        handle_agent_events(c, req, is_post);
        return;
    }

    /* GET /api/logs → recent log lines */
    if (is_get && cbm_http_path_match(req->path, "/api/logs*")) {
        handle_logs(c, req);
        return;
    }

    /* POST /api/ui-log → the frontend's console and errors, to a file */
    if (is_post && cbm_http_path_match(req->path, "/api/ui-log")) {
        handle_ui_log_post(c, req);
        return;
    }

    /* GET /api/ui-log → the tail of that file */
    if (is_get && cbm_http_path_match(req->path, "/api/ui-log*")) {
        handle_ui_log_get(c, req);
        return;
    }

    /* GET / → index.html (no-cache so browser always gets latest) */
    if (cbm_http_path_match(req->path, "/")) {
        const cbm_embedded_file_t *f = cbm_embedded_lookup("/index.html");
        if (f) {
            char html_hdrs[1024];
            snprintf(html_hdrs, sizeof(html_hdrs),
                     "%sContent-Type: text/html; charset=utf-8\r\nCache-Control: no-cache\r\n"
                     "X-Content-Type-Options: nosniff\r\n" CBM_UI_CSP,
                     g_cors);
            cbm_http_reply_buf(c, 200, html_hdrs, f->data, (size_t)f->size);
            return;
        }
        cbm_http_replyf(c, 404, g_cors, "no frontend embedded");
        return;
    }

    /* GET /assets/... → exact lookup in the embedded asset table. */
    if (serve_embedded(c, req->path))
        return;

    cbm_http_replyf(c, 404, g_cors, "not found");
}

/* ── Public API ───────────────────────────────────────────────── */

static char *http_read_only_index_rejected(void *context, const char *repo_path,
                                           const char *args_json, bool async) {
    (void)context;
    (void)repo_path;
    (void)args_json;
    (void)async;
    return cbm_mcp_text_result("UI RPC indexing is disabled; use the coordinated /api/index route",
                               true);
}

cbm_http_server_t *cbm_http_server_new(int port) {
    cbm_http_server_t *srv = calloc(1, sizeof(*srv));
    if (!srv)
        return NULL;

    srv->port = port;
    atomic_init(&srv->stop_flag, 0);
    atomic_init(&srv->run_state, HTTP_RUN_IDLE);

    /* Create a dedicated MCP server for HTTP (own SQLite connection) */
    srv->mcp = cbm_mcp_server_new(NULL);
    if (!srv->mcp) {
        cbm_log_error("ui.http.mcp_fail", "reason", "cannot create MCP instance");
        free(srv);
        return NULL;
    }
    cbm_mcp_server_set_background_tasks(srv->mcp, false);
    cbm_mcp_server_set_index_executor(srv->mcp, http_read_only_index_rejected, srv);

    /* Bind to localhost only (httpd refuses anything else by construction) */
    srv->listener = cbm_httpd_listen(port);
    if (!srv->listener) {
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", port);
        cbm_log_warn("ui.unavailable", "port", port_str, "reason", "in_use", "hint",
                     "use --port=N to override");
        cbm_mcp_server_free(srv->mcp);
        free(srv);
        return NULL;
    }

    srv->port = cbm_httpd_port(srv->listener);
    srv->listener_ok = true;

    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", srv->port);
    char url[64];
    snprintf(url, sizeof(url), "http://127.0.0.1:%d", srv->port);
    cbm_log_info("ui.serving", "url", url, "port", port_str);

    return srv;
}

bool cbm_http_server_free(cbm_http_server_t *srv) {
    if (!srv)
        return true;
    int run_state = atomic_load_explicit(&srv->run_state, memory_order_acquire);
    if (run_state == HTTP_RUN_SCHEDULED || run_state == HTTP_RUN_RUNNING)
        return false;
    for (int i = 0; i < MAX_INDEX_JOBS; i++) {
        if (srv->index_jobs[i].thread_started) {
            if (!atomic_load_explicit(&srv->index_jobs[i].completed, memory_order_acquire))
                return false;
            if (cbm_thread_join(&srv->index_jobs[i].thread) != 0)
                return false;
            srv->index_jobs[i].thread_started = false;
        }
    }
    if (!cbm_httpd_close(srv->listener))
        return false;
    cbm_atlas_impact_analysis_shutdown();
    cbm_mcp_server_free(srv->mcp);
    cbm_ui_log_close();
    cbm_secure_zero(srv->readiness_secret, sizeof(srv->readiness_secret));
    free(srv);
    return true;
}

void cbm_http_server_stop(cbm_http_server_t *srv) {
    if (srv) {
        atomic_store(&srv->stop_flag, 1);
        cbm_httpd_interrupt(srv->listener);
    }
}

bool cbm_http_server_schedule_run(cbm_http_server_t *srv) {
    if (!srv || !srv->listener_ok)
        return false;
    int expected = HTTP_RUN_IDLE;
    return atomic_compare_exchange_strong_explicit(&srv->run_state, &expected, HTTP_RUN_SCHEDULED,
                                                   memory_order_acq_rel, memory_order_acquire);
}

bool cbm_http_server_cancel_scheduled_run(cbm_http_server_t *srv) {
    if (!srv)
        return false;
    int expected = HTTP_RUN_SCHEDULED;
    return atomic_compare_exchange_strong_explicit(&srv->run_state, &expected, HTTP_RUN_IDLE,
                                                   memory_order_acq_rel, memory_order_acquire);
}

void cbm_http_server_run(cbm_http_server_t *srv) {
    if (!srv)
        return;
    int expected = HTTP_RUN_SCHEDULED;
    if (!atomic_compare_exchange_strong_explicit(&srv->run_state, &expected, HTTP_RUN_RUNNING,
                                                 memory_order_acq_rel, memory_order_acquire))
        return;
    if (!srv->listener_ok) {
        cbm_mem_class_flush_thread();
        atomic_store_explicit(&srv->run_state, HTTP_RUN_COMPLETED, memory_order_release);
        return;
    }

    while (!atomic_load(&srv->stop_flag)) {
        cbm_http_conn_t *conn = cbm_httpd_accept(srv->listener, 200);
        if (!conn)
            continue; /* timeout — re-check stop flag */

        uint64_t request_start_ms = cbm_now_ms();
        cbm_http_req_t req;
        int rc = cbm_httpd_read_request(conn, &req);
        if (rc == 0) {
            if (atomic_load(&srv->stop_flag)) {
                cbm_http_req_free(&req);
                cbm_httpd_conn_close(conn);
                break;
            }
            dispatch_request(srv, conn, &req);
            cbm_log_http_request("graph_ui", req.method, req.path, cbm_http_conn_status(conn),
                                 (int64_t)(cbm_now_ms() - request_start_ms), req.body_len,
                                 cbm_http_conn_response_bytes(conn));
            cbm_http_req_free(&req);
        } else if (rc > 0) {
            /* Parse/transport error with a known HTTP status (400/408/411/413/431).
             * No CORS reflection here — the request was never parsed. */
            cbm_http_replyf(conn, rc, "", "bad request");
            cbm_log_http_request("graph_ui", "", "", cbm_http_conn_status(conn),
                                 (int64_t)(cbm_now_ms() - request_start_ms), 0,
                                 cbm_http_conn_response_bytes(conn));
        }
        cbm_httpd_conn_close(conn);
        /* Retained response caches can be released by a different thread. */
        cbm_mem_class_flush_thread();
    }
    cbm_mem_class_flush_thread();
    atomic_store_explicit(&srv->run_state, HTTP_RUN_COMPLETED, memory_order_release);
}

cbm_httpd_activity_t cbm_http_server_activity_for_test(cbm_http_server_t *srv) {
    return srv ? cbm_httpd_activity_for_test(srv->listener) : CBM_HTTPD_ACTIVITY_IDLE;
}

bool cbm_http_server_is_running(const cbm_http_server_t *srv) {
    return srv && srv->listener_ok;
}

int cbm_http_server_port(const cbm_http_server_t *srv) {
    return (srv && srv->listener_ok) ? srv->port : -1;
}

void cbm_http_server_set_recv_deadline_ms(cbm_http_server_t *srv, int ms) {
    if (srv && srv->listener_ok) {
        cbm_httpd_set_recv_deadline_ms(srv->listener, ms);
    }
}

void cbm_http_server_set_watcher(cbm_http_server_t *srv, struct cbm_watcher *watcher) {
    if (srv) {
        srv->watcher = watcher;
    }
}

void cbm_http_server_set_index_executor(cbm_http_server_t *srv, cbm_http_index_executor_fn executor,
                                        void *context) {
    if (srv) {
        srv->index_executor = executor;
        srv->index_executor_context = context;
    }
}

void cbm_http_server_set_project_mutation_guard(cbm_http_server_t *srv,
                                                cbm_http_project_mutation_begin_fn begin,
                                                cbm_http_project_mutation_end_fn end,
                                                void *context) {
    if (!srv || ((begin == NULL) != (end == NULL))) {
        return;
    }
    srv->mutation_begin = begin;
    srv->mutation_end = end;
    srv->mutation_context = begin ? context : NULL;
    cbm_mcp_server_set_project_mutation_guard(srv->mcp, begin, end, begin ? context : NULL);
    cbm_mcp_server_set_project_mutation_try_guard(srv->mcp, begin);
}

void cbm_http_server_set_readiness_secret(cbm_http_server_t *srv,
                                          const uint8_t secret[CBM_SHA256_DIGEST_LEN]) {
    if (!srv || !secret ||
        atomic_load_explicit(&srv->run_state, memory_order_acquire) != HTTP_RUN_IDLE) {
        return;
    }
    memcpy(srv->readiness_secret, secret, sizeof(srv->readiness_secret));
    srv->readiness_secret_set = true;
}
