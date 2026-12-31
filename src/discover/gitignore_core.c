#include "discover/gitignore_internal.h"

#include <ctype.h>
#include <string.h>

/* These recursive functions and annotations move unchanged in identity from
 * gitignore.c. A NULL guard preserves the legacy budget/fallback behavior. */
static bool glob_match(const char *pat, const char *str, int *budget,
                       gi_guard_t *guard); // NOLINT(misc-no-recursion)

static bool glob_match_doublestar_slash(const char *pat, const char *str, int *budget,
                                        gi_guard_t *guard) { // NOLINT(misc-no-recursion)
    if (glob_match(pat, str, budget, guard)) {
        return true;
    }
    for (const char *s = str;; s++) {
        if (!gi_work(guard, 1) || !*s) {
            return false;
        }
        if (*s == '/' && glob_match(pat, s + 1, budget, guard)) {
            return true;
        }
    }
}

static bool glob_match_doublestar_any(const char *pat, const char *str, int *budget,
                                      gi_guard_t *guard) { // NOLINT(misc-no-recursion)
    for (const char *s = str;; s++) {
        if (glob_match(pat, s, budget, guard)) {
            return true;
        }
        if (!gi_work(guard, 1) || !*s) {
            return false;
        }
    }
}

static bool glob_match_star(const char *pat, const char *str, int *budget,
                            gi_guard_t *guard) { // NOLINT(misc-no-recursion)
    for (const char *s = str;; s++) {
        if (glob_match(pat, s, budget, guard)) {
            return true;
        }
        if (!gi_work(guard, 1) || !*s || *s == '/') {
            return false;
        }
    }
}

/* True when ch belongs to the named POSIX class, for ASCII only as in git.
 * *known reports whether the name exists. */
static bool posix_class_has(const char *name, size_t length, char ch, bool *known) {
    static const struct {
        const char *name;
        int (*has)(int);
    } classes[] = {
        {"alnum", isalnum}, {"alpha", isalpha}, {"blank", isblank}, {"cntrl", iscntrl},
        {"digit", isdigit}, {"graph", isgraph}, {"lower", islower}, {"print", isprint},
        {"punct", ispunct}, {"space", isspace}, {"upper", isupper}, {"xdigit", isxdigit},
    };
    for (size_t i = 0; i < sizeof(classes) / sizeof(classes[0]); i++) {
        if (strlen(classes[i].name) == length && memcmp(classes[i].name, name, length) == 0) {
            *known = true;
            unsigned char byte = (unsigned char)ch;
            return byte < 0x80 && classes[i].has(byte) != 0;
        }
    }
    *known = false;
    return false;
}

/* pat is after "[:". Returns the ':' of the closing ":]", or NULL when the
 * next ']' does not close a class name, so the '[' is an ordinary member.
 * *next_close keeps where that ']' (or the end of the pattern) is, so many "[:"
 * before the same one look for it once. */
static const char *posix_class_end(const char *pat, const char **next_close, gi_guard_t *guard) {
    const char *end = *next_close && *next_close >= pat ? *next_close : pat;
    while (*end && *end != ']') {
        if (!gi_work(guard, 1)) {
            return NULL;
        }
        end++;
    }
    *next_close = end;
    return *end && end > pat && end[-1] == ':' ? end - 1 : NULL;
}

static bool glob_match_charclass(const char *pat, char ch, const char **pat_out,
                                 gi_guard_t *guard) {
    bool negate_class = false;
    if (*pat == '!' || *pat == '^') {
        negate_class = true;
        pat++;
    }
    bool matched = false;
    char prev = 0;
    const char *next_close = NULL;
    /* A ']' in first position is a member, not the end of the class. */
    for (bool first = true; *pat && (first || *pat != ']'); first = false) {
        if (!gi_work(guard, 1)) {
            return false;
        }
        const char *name_end =
            *pat == '[' && pat[1] == ':' ? posix_class_end(pat + 2, &next_close, guard) : NULL;
        if (name_end) {
            bool known = false;
            if (posix_class_has(pat + 2, (size_t)(name_end - pat) - 2, ch, &known)) {
                matched = true;
            }
            if (!known) {
                return false;
            }
            prev = 0;
            pat = name_end + 2;
            continue;
        }
        bool range = *pat == '-' && prev && pat[1] && pat[1] != ']';
        if (range) {
            pat++;
            if (!gi_work(guard, 1)) {
                return false;
            }
        }
        if (*pat == '\\') {
            pat++;
            if (!*pat) {
                return false;
            }
        }
        if (range ? ch >= prev && ch <= *pat : ch == *pat) {
            matched = true;
        }
        /* The end of a range does not start another one. */
        prev = range ? 0 : *pat;
        pat++;
    }
    if (*pat != ']') {
        return false;
    }
    pat++;
    *pat_out = pat;
    return negate_class ? !matched : matched;
}

/* pat is at a '*'. As in git, a run of two or more stars crosses '/' only when
 * it is a whole path component; any other run is an ordinary '*'. Like git, an
 * escaped '/' also ends the component, but the run then matches at least up to
 * a '/' and never zero directories. */
static bool glob_match_doublestar(const char *pat, const char *str, bool component_start,
                                  int *budget,
                                  gi_guard_t *guard) { // NOLINT(misc-no-recursion)
    const char *end = pat;
    while (*end == '*') {
        if (!gi_work(guard, 1)) {
            return false;
        }
        end++;
    }
    if (component_start && end - pat > 1) {
        if (*end == '\0') {
            return true;
        }
        if (*end == '/') {
            return glob_match_doublestar_slash(end + 1, str, budget, guard);
        }
        if (*end == '\\' && end[1] == '/') {
            return glob_match_doublestar_any(end, str, budget, guard);
        }
    }
    return glob_match_star(end, str, budget, guard);
}

static bool glob_match(const char *pat, const char *str, int *budget,
                       gi_guard_t *guard) { // NOLINT(misc-no-recursion)
    if (!gi_work(guard, 1)) {
        return false;
    }
    if (--*budget <= 0) {
        return gi_fail(guard, CBM_IGNORE_CHECKED_LIMIT, CBM_IGNORE_CAP_ATTEMPT);
    }
    if (guard) {
        if (guard->depth == guard->owner->limits.max_depth) {
            return gi_fail(guard, CBM_IGNORE_CHECKED_LIMIT, CBM_IGNORE_CAP_DEPTH);
        }
        guard->depth++;
    }
    const char *start = pat;
    bool matched = false;
    while (*pat && *str) {
        if (!gi_work(guard, 1)) {
            goto done;
        }
        if (*pat == '*') {
            /* A recursive call never starts inside a run of stars, so a run at
             * `start` follows a '/' or begins the pattern. */
            matched =
                glob_match_doublestar(pat, str, pat == start || pat[-1] == '/', budget, guard);
            goto done;
        }
        if (*pat == '?') {
            if (*str == '/') {
                goto done;
            }
            pat++;
            str++;
            continue;
        }
        if (*pat == '[') {
            const char *next = NULL;
            if (*str == '/' || !glob_match_charclass(pat + 1, *str, &next, guard)) {
                goto done;
            }
            pat = next;
            str++;
            continue;
        }
        /* A backslash makes the next character literal; a trailing one leaves
         * the NUL here, which matches nothing. */
        if (*pat == '\\') {
            pat++;
        }
        if (*pat != *str) {
            goto done;
        }
        pat++;
        str++;
    }
    while (*pat == '*') {
        if (!gi_work(guard, 1)) {
            goto done;
        }
        pat++;
    }
    matched = *pat == '\0' && *str == '\0';
done:
    if (guard) {
        guard->depth--;
    }
    return matched;
}

static bool glob_match_bounded(const char *pat, const char *str, gi_guard_t *guard) {
    int budget = GI_MATCH_MAX_STEPS;
    return gi_work(guard, 1) && glob_match(pat, str, &budget, guard);
}

static const char *gi_slash(const char *path, gi_guard_t *guard) {
    for (;;) {
        if (!gi_work(guard, 1)) {
            return NULL;
        }
        if (*path == '/') {
            return path;
        }
        if (!*path) {
            return NULL;
        }
        path++;
    }
}

static const char *gi_basename(const char *path, gi_guard_t *guard) {
    const char *basename = path;
    for (;;) {
        if (!gi_work(guard, 1)) {
            return NULL;
        }
        if (!*path) {
            return basename;
        }
        if (*path == '/') {
            basename = path + 1;
        }
        path++;
    }
}

static bool match_unrooted(const char *pattern, const char *path, const char *basename,
                           gi_guard_t *guard) {
    if (glob_match_bounded(pattern, basename, guard)) {
        return true;
    }
    if (!gi_slash(path, guard)) {
        return false;
    }
    const char *suffix = path;
    while (*suffix) {
        if (glob_match_bounded(pattern, suffix, guard)) {
            return true;
        }
        const char *next = gi_slash(suffix, guard);
        if (!next) {
            break;
        }
        suffix = next + 1;
    }
    return false;
}

int gi_core_match(const gi_pattern_t *rows, size_t count, const char *path, bool is_directory,
                  gi_guard_t *guard) {
    const char *basename = gi_basename(path, guard);
    if (!basename) {
        return 0;
    }
    int matched = 0;
    for (size_t i = 0; i < count; i++) {
        if (!gi_work(guard, 1)) {
            return 0;
        }
        const gi_pattern_t *pattern = &rows[i];
        if (pattern->dir_only && !is_directory) {
            continue;
        }
        bool this_match = pattern->rooted ? glob_match_bounded(pattern->pattern, path, guard)
                                          : match_unrooted(pattern->pattern, path, basename, guard);
        if (!gi_active(guard)) {
            return 0;
        }
        if (this_match) {
            matched = pattern->negated ? -1 : 1;
        }
    }
    return matched;
}
