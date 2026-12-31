/*
 * log.c — Structured key-value logging to stderr.
 */
#include "log.h"
#include "foundation/constants.h"
#include "foundation/platform.h"
#include "foundation/compat.h"
#include <ctype.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* These four are written by whatever thread configures logging and read by
 * every thread that logs — daemon connection workers, pipeline workers, the
 * watcher. They were plain globals, which is a data race on the SINK in the
 * strict sense that matters: emit_line reads the pointer and CALLS it, so a
 * torn or stale read is a jump through a partially-written pointer, not just
 * a stale value. Found by running the daemon_runtime suite under TSan (that
 * suite had been excluded from the TSan set, which is why it went unseen).
 *
 * Relaxed ordering is the right level: each is an independent scalar with no
 * happens-before relationship to publish alongside it, and the log path must
 * stay cheap enough that nobody is tempted to route around it. */
static _Atomic CBMLogLevel g_log_level = CBM_LOG_INFO;
static _Atomic CBMLogFormat g_log_format = CBM_LOG_FORMAT_TEXT;
/* Cast, not bare NULL: NULL is ((void*)0) and the implicit void*-to-
 * function-pointer conversion is not a compile-time constant, which
 * older Apple clang (Xcode 15.4, the macOS CI image) rejects outright
 * in a static initializer. The cast makes it an address constant. */
static _Atomic cbm_log_sink_fn g_log_sink = (cbm_log_sink_fn)NULL;
static _Atomic CBMLogSinkMode g_log_sink_mode = CBM_LOG_SINK_REPLACE;

/* See cbm_log_set_crash_durable in log.h. Read on every emitted line, so it
 * follows the same relaxed-atomic discipline as the four above. */
static _Atomic bool g_log_crash_durable = false;

void cbm_log_set_crash_durable(bool enabled) {
    if (enabled) {
        /* Best effort by contract: setvbuf is only guaranteed before a stream's
         * first operation, so a process that has already written to stderr
         * keeps its buffering. The per-line flush in emit_line is what makes
         * the durability guarantee hold either way. */
        (void)setvbuf(stderr, NULL, _IONBF, 0);
    }
    atomic_store_explicit(&g_log_crash_durable, enabled, memory_order_relaxed);
}

bool cbm_log_crash_durable(void) {
    return atomic_load_explicit(&g_log_crash_durable, memory_order_relaxed);
}

/* CBM_LOG_LEVEL support — distilled from #414 (closes #413, thanks @santanusinha). */
void cbm_log_init_from_env(void) {
    /* Resolve the immutable startup override before the inherited environment. */
    const char *raw = cbm_runtime_getenv("CBM_LOG_LEVEL");
    if (raw && raw[0] != '\0') {
        /* Textual form, case-insensitive. Index of each name == its enum value. */
        static const char *const names[] = {"debug", "info", "warn", "error", "none"};
        char lower[8];
        size_t i = 0;
        for (; i < sizeof(lower) - 1 && raw[i] != '\0'; i++) {
            lower[i] = (char)tolower((unsigned char)raw[i]);
        }
        lower[i] = '\0';
        if (raw[i] == '\0') { /* fully consumed — candidate textual match */
            for (size_t lvl = 0; lvl < sizeof(names) / sizeof(names[0]); lvl++) {
                if (strcmp(lower, names[lvl]) == 0) {
                    cbm_log_set_level((CBMLogLevel)lvl);
                    goto parse_format;
                }
            }
        }

        /* Numeric form: 0=debug .. 4=none, matching CBMLogLevel. */
        char *end = NULL;
        long n = strtol(raw, &end, CBM_DECIMAL_BASE);
        if (end != raw && *end == '\0' && n >= CBM_LOG_DEBUG && n <= CBM_LOG_NONE) {
            cbm_log_set_level((CBMLogLevel)n);
        }
    }

    /* Unrecognised value: leave the level unchanged (fail-open). */

parse_format:;
    const char *fmt = cbm_runtime_getenv("CBM_LOG_FORMAT");
    if (fmt && fmt[0] != '\0') {
        char lower_fmt[8];
        size_t i = 0;
        for (; i < sizeof(lower_fmt) - 1 && fmt[i] != '\0'; i++) {
            lower_fmt[i] = (char)tolower((unsigned char)fmt[i]);
        }
        lower_fmt[i] = '\0';
        if (fmt[i] == '\0' && strcmp(lower_fmt, "json") == 0) {
            cbm_log_set_format(CBM_LOG_FORMAT_JSON);
        } else if (fmt[i] == '\0' && strcmp(lower_fmt, "text") == 0) {
            cbm_log_set_format(CBM_LOG_FORMAT_TEXT);
        }
        return;
    }

    /* Format is intentionally explicit-only. Logs stay local to stderr and the
     * optional in-process sink; deployment environment variables must not
     * silently change the operator-selected output shape. */
}

void cbm_log_init_for_process(bool quiet_by_default, bool require_info_liveness) {
    cbm_log_set_level(quiet_by_default ? CBM_LOG_WARN : CBM_LOG_INFO);
    cbm_log_init_from_env();
    if (require_info_liveness && cbm_log_get_level() > CBM_LOG_INFO) {
        cbm_log_set_level(CBM_LOG_INFO);
    }
}

void cbm_log_set_sink(cbm_log_sink_fn fn) {
    cbm_log_set_sink_ex(fn, CBM_LOG_SINK_REPLACE);
}

void cbm_log_set_sink_ex(cbm_log_sink_fn fn, CBMLogSinkMode mode) {
    /* Mode first: a reader that observes the new sink then reads the mode can
     * never see the mode belonging to the PREVIOUS sink. */
    atomic_store_explicit(&g_log_sink_mode, mode, memory_order_relaxed);
    atomic_store_explicit(&g_log_sink, fn, memory_order_relaxed);
}

void cbm_log_set_level(CBMLogLevel level) {
    atomic_store_explicit(&g_log_level, level, memory_order_relaxed);
}

CBMLogLevel cbm_log_get_level(void) {
    return atomic_load_explicit(&g_log_level, memory_order_relaxed);
}

void cbm_log_set_format(CBMLogFormat format) {
    atomic_store_explicit(&g_log_format, format, memory_order_relaxed);
}

CBMLogFormat cbm_log_get_format(void) {
    return atomic_load_explicit(&g_log_format, memory_order_relaxed);
}

static const char *level_str(CBMLogLevel level) {
    switch (level) {
    case CBM_LOG_DEBUG:
        return "debug";
    case CBM_LOG_INFO:
        return "info";
    case CBM_LOG_WARN:
        return "warn";
    case CBM_LOG_ERROR:
        return "error";
    default:
        return "unknown";
    }
}

static void append_char(char *buf, size_t bufsz, size_t *pos, char ch) {
    if (*pos < bufsz - 1) {
        buf[*pos] = ch;
    }
    (*pos)++;
}

static void append_raw(char *buf, size_t bufsz, size_t *pos, const char *s) {
    if (!s) {
        return;
    }
    while (*s) {
        append_char(buf, bufsz, pos, *s++);
    }
}

static void append_text_atom(char *buf, size_t bufsz, size_t *pos, const char *s) {
    if (!s) {
        return;
    }
    while (*s) {
        unsigned char ch = (unsigned char)*s++;
        if (ch <= ' ' || ch == 0x7f) {
            append_char(buf, bufsz, pos, '_');
        } else {
            append_char(buf, bufsz, pos, (char)ch);
        }
    }
}

static void append_json_string(char *buf, size_t bufsz, size_t *pos, const char *s) {
    append_char(buf, bufsz, pos, '"');
    if (s) {
        while (*s) {
            unsigned char ch = (unsigned char)*s++;
            switch (ch) {
            case '"':
                append_raw(buf, bufsz, pos, "\\\"");
                break;
            case '\\':
                append_raw(buf, bufsz, pos, "\\\\");
                break;
            case '\b':
                append_raw(buf, bufsz, pos, "\\b");
                break;
            case '\f':
                append_raw(buf, bufsz, pos, "\\f");
                break;
            case '\n':
                append_raw(buf, bufsz, pos, "\\n");
                break;
            case '\r':
                append_raw(buf, bufsz, pos, "\\r");
                break;
            case '\t':
                append_raw(buf, bufsz, pos, "\\t");
                break;
            default:
                if (ch < 0x20) {
                    static const char hex[] = "0123456789abcdef";
                    append_raw(buf, bufsz, pos, "\\u00");
                    append_char(buf, bufsz, pos, hex[ch >> 4]);
                    append_char(buf, bufsz, pos, hex[ch & 0xf]);
                } else {
                    append_char(buf, bufsz, pos, (char)ch);
                }
                break;
            }
        }
    }
    append_char(buf, bufsz, pos, '"');
}

static void finish_line(char *buf, size_t bufsz, size_t pos) {
    if (bufsz == 0) {
        return;
    }
    if (pos >= bufsz) {
        buf[bufsz - 1] = '\0';
    } else {
        buf[pos] = '\0';
    }
}

static void emit_line(const char *line) {
    /* Load ONCE: re-reading the global between the test and the call would
     * let a concurrent cbm_log_set_sink turn a checked pointer into a NULL
     * call. */
    cbm_log_sink_fn sink = atomic_load_explicit(&g_log_sink, memory_order_relaxed);
    if (sink) {
        sink(line);
        if (atomic_load_explicit(&g_log_sink_mode, memory_order_relaxed) == CBM_LOG_SINK_REPLACE) {
            return;
        }
    }
    (void)fprintf(stderr, "%s\n", line);
    if (atomic_load_explicit(&g_log_crash_durable, memory_order_relaxed)) {
        /* The line is complete here and the stream lock is released, so a
         * process that dies on the very next instruction still leaves this
         * line on disk. Free when stderr is unbuffered; one write() per line
         * when setvbuf was refused. */
        (void)fflush(stderr);
    }
}

void cbm_log(CBMLogLevel level, const char *msg, ...) {
    if (level < atomic_load_explicit(&g_log_level, memory_order_relaxed)) {
        return;
    }

    char line_buf[CBM_SZ_4K];
    size_t pos = 0;
    struct timespec now_ts = {0};
    struct tm now_parts;
    char ts_buf[CBM_SZ_32] = "";
    if (timespec_get(&now_ts, TIME_UTC) == TIME_UTC && cbm_gmtime_r(&now_ts.tv_sec, &now_parts)) {
        size_t ts_len = strftime(ts_buf, sizeof(ts_buf), "%Y-%m-%dT%H:%M:%S", &now_parts);
        snprintf(ts_buf + ts_len, sizeof(ts_buf) - ts_len, ".%03ldZ", now_ts.tv_nsec / 1000000L);
    }
    va_list args;
    va_start(args, msg);

    if (atomic_load_explicit(&g_log_format, memory_order_relaxed) == CBM_LOG_FORMAT_JSON) {
        append_raw(line_buf, sizeof(line_buf), &pos, "{\"level\":");
        append_json_string(line_buf, sizeof(line_buf), &pos, level_str(level));
        append_raw(line_buf, sizeof(line_buf), &pos, ",\"event\":");
        append_json_string(line_buf, sizeof(line_buf), &pos, msg ? msg : "");
        for (;;) {
            const char *key = va_arg(args, const char *);
            if (!key) {
                break;
            }
            const char *val = va_arg(args, const char *);
            append_char(line_buf, sizeof(line_buf), &pos, ',');
            append_json_string(line_buf, sizeof(line_buf), &pos, key);
            append_char(line_buf, sizeof(line_buf), &pos, ':');
            append_json_string(line_buf, sizeof(line_buf), &pos, val ? val : "");
        }
        if (ts_buf[0]) {
            append_raw(line_buf, sizeof(line_buf), &pos, ",\"ts\":");
            append_json_string(line_buf, sizeof(line_buf), &pos, ts_buf);
        }
        append_char(line_buf, sizeof(line_buf), &pos, '}');
    } else {
        append_raw(line_buf, sizeof(line_buf), &pos, "level=");
        append_text_atom(line_buf, sizeof(line_buf), &pos, level_str(level));
        append_raw(line_buf, sizeof(line_buf), &pos, " msg=");
        append_text_atom(line_buf, sizeof(line_buf), &pos, msg ? msg : "");
        for (;;) {
            const char *key = va_arg(args, const char *);
            if (!key) {
                break;
            }
            const char *val = va_arg(args, const char *);
            append_char(line_buf, sizeof(line_buf), &pos, ' ');
            append_text_atom(line_buf, sizeof(line_buf), &pos, key);
            append_char(line_buf, sizeof(line_buf), &pos, '=');
            append_text_atom(line_buf, sizeof(line_buf), &pos, val ? val : "");
        }
        if (ts_buf[0]) {
            append_raw(line_buf, sizeof(line_buf), &pos, " ts=");
            append_text_atom(line_buf, sizeof(line_buf), &pos, ts_buf);
        }
    }
    va_end(args);

    finish_line(line_buf, sizeof(line_buf), pos);
    emit_line(line_buf);
}

void cbm_log_control_record(const char *msg, ...) {
    /* No threshold check: a control record's whole purpose is surviving
     * CBM_LOG_LEVEL suppression. Always JSON, independent of CBM_LOG_FORMAT,
     * so consumers get one stable, fully escaped representation. */
    char line_buf[CBM_SZ_4K];
    size_t pos = 0;
    va_list args;
    va_start(args, msg);
    append_raw(line_buf, sizeof(line_buf), &pos, "{\"level\":");
    append_json_string(line_buf, sizeof(line_buf), &pos, "control");
    append_raw(line_buf, sizeof(line_buf), &pos, ",\"event\":");
    append_json_string(line_buf, sizeof(line_buf), &pos, msg ? msg : "");
    for (;;) {
        const char *key = va_arg(args, const char *);
        if (!key) {
            break;
        }
        const char *val = va_arg(args, const char *);
        append_char(line_buf, sizeof(line_buf), &pos, ',');
        append_json_string(line_buf, sizeof(line_buf), &pos, key);
        append_char(line_buf, sizeof(line_buf), &pos, ':');
        append_json_string(line_buf, sizeof(line_buf), &pos, val ? val : "");
    }
    append_char(line_buf, sizeof(line_buf), &pos, '}');
    va_end(args);
    finish_line(line_buf, sizeof(line_buf), pos);
    emit_line(line_buf);
}

void cbm_log_int(CBMLogLevel level, const char *msg, const char *key, int64_t value) {
    char value_buf[CBM_SZ_32];
    snprintf(value_buf, sizeof(value_buf), "%" PRId64, value);
    cbm_log(level, msg, key ? key : "?", value_buf, NULL);
}

static void copy_path_without_query(const char *path, char *out, size_t outsz) {
    if (!out || outsz == 0) {
        return;
    }
    out[0] = '\0';
    if (!path) {
        return;
    }
    size_t n = 0;
    while (path[n] && path[n] != '?' && path[n] != '#' && n < outsz - 1) {
        out[n] = path[n];
        n++;
    }
    out[n] = '\0';
}

void cbm_log_mcp_request(const char *method, const char *tool_name, bool is_error,
                         int64_t duration_us, int64_t handler_duration_us,
                         int64_t response_serialization_us, bool cancelled, bool timed_out,
                         const char *error_code, const char *error_message) {
    char duration_ms[CBM_SZ_32];
    char handler_duration_ms[CBM_SZ_32];
    char response_serialization_ms[CBM_SZ_32];
    snprintf(duration_ms, sizeof(duration_ms), "%" PRId64, duration_us / 1000);
    snprintf(handler_duration_ms, sizeof(handler_duration_ms), "%" PRId64,
             handler_duration_us / 1000);
    snprintf(response_serialization_ms, sizeof(response_serialization_ms), "%" PRId64,
             response_serialization_us / 1000);
    const char *status = timed_out ? "timeout" : (is_error ? "error" : "ok");
    const char *error_key = is_error && error_message && error_message[0] ? "error" : NULL;
    const char *code_key = error_key && error_code && error_code[0] ? "error_code" : NULL;
    if (tool_name && tool_name[0] != '\0') {
        cbm_log(is_error ? CBM_LOG_WARN : CBM_LOG_INFO, "mcp.request", "protocol", "jsonrpc",
                "method", method ? method : "", "tool", tool_name, "status", status, "duration_ms",
                duration_ms, "handler_duration_ms", handler_duration_ms,
                "response_serialization_ms", response_serialization_ms, "cancelled",
                cancelled ? "true" : "false", "timed_out", timed_out ? "true" : "false", error_key,
                error_message, code_key, error_code, NULL);
    } else {
        cbm_log(is_error ? CBM_LOG_WARN : CBM_LOG_INFO, "mcp.request", "protocol", "jsonrpc",
                "method", method ? method : "", "status", status, "duration_ms", duration_ms,
                "handler_duration_ms", handler_duration_ms, "response_serialization_ms",
                response_serialization_ms, "cancelled", cancelled ? "true" : "false", "timed_out",
                timed_out ? "true" : "false", error_key, error_message, code_key, error_code, NULL);
    }
}

void cbm_log_http_request(const char *component, const char *method, const char *path, int status,
                          int64_t duration_ms, size_t request_bytes, size_t response_bytes) {
    char safe_path[CBM_SZ_1K];
    char status_buf[CBM_SZ_16];
    char duration_buf[CBM_SZ_32];
    char request_buf[CBM_SZ_32];
    char response_buf[CBM_SZ_32];
    copy_path_without_query(path, safe_path, sizeof(safe_path));
    snprintf(status_buf, sizeof(status_buf), "%d", status);
    snprintf(duration_buf, sizeof(duration_buf), "%" PRId64, duration_ms);
    snprintf(request_buf, sizeof(request_buf), "%zu", request_bytes);
    snprintf(response_buf, sizeof(response_buf), "%zu", response_bytes);

    CBMLogLevel level = CBM_LOG_INFO;
    if (status >= 500) {
        level = CBM_LOG_ERROR;
    } else if (status >= 400) {
        level = CBM_LOG_WARN;
    }

    cbm_log(level, "http.request", "component", component ? component : "", "method",
            method ? method : "", "path", safe_path, "status", status_buf, "duration_ms",
            duration_buf, "request_bytes", request_buf, "response_bytes", response_buf, NULL);
}
