/*
 * git_env.c — child environment for cbm's git spawns. See git_env.h.
 */
#include "foundation/git_env.h"
#include "foundation/mem_core.h"

#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
extern char **environ;
#endif

const char *const cbm_git_repo_env_vars[CBM_GIT_REPO_ENV_VAR_COUNT] = {
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_CONFIG",
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_COUNT",
    "GIT_OBJECT_DIRECTORY",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_GRAFT_FILE",
    "GIT_INDEX_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_REPLACE_REF_BASE",
    "GIT_PREFIX",
    "GIT_SHALLOW_FILE",
    "GIT_COMMON_DIR",
};

static char git_env_fold(char c) {
#ifdef _WIN32
    return (c >= 'a' && c <= 'z') ? (char)(c - 'a' + 'A') : c;
#else
    return c;
#endif
}

/* Does the name part of `entry` (up to '=' or `name_len` chars) equal `var`? */
static bool git_env_name_equals(const char *entry, size_t name_len, const char *var) {
    size_t var_len = strlen(var);
    if (name_len != var_len) {
        return false;
    }
    for (size_t i = 0; i < var_len; i++) {
        if (git_env_fold(entry[i]) != var[i]) {
            return false;
        }
    }
    return true;
}

static bool git_env_name_is_repo_local(const char *name, size_t name_len) {
    for (size_t i = 0; i < CBM_GIT_REPO_ENV_VAR_COUNT; i++) {
        if (git_env_name_equals(name, name_len, cbm_git_repo_env_vars[i])) {
            return true;
        }
    }
    return false;
}

bool cbm_git_env_entry_is_repo_local(const char *entry) {
    if (!entry) {
        return false;
    }
    const char *eq = strchr(entry, '=');
    size_t name_len = eq ? (size_t)(eq - entry) : strlen(entry);
    return git_env_name_is_repo_local(entry, name_len);
}

/* Settings every git child runs with, passed the way `git -c` settings win over
 * the repository's and the user's configuration. cbm reads what git prints, so
 * the answer has to come from git itself and look the same everywhere:
 *   core.fsmonitor=false         no file-system monitor is asked or started
 *   diff.autoRefreshIndex=false  a read does not write the index back
 *   log.showSignature=false      no signature lines between the commits
 *   safe.bareRepository=explicit a checkout is found through its `.git`; a
 *                                folder that holds the inside of a git folder
 *                                as ordinary files is project content
 * Sorted by name: a Windows environment block has to be. Git before 2.31 does
 * not read these variables and keeps the configured values. */
#define GIT_ENV_SETTING_COUNT 9
static const char *const git_env_settings[GIT_ENV_SETTING_COUNT] = {
    "GIT_CONFIG_COUNT=4",
    "GIT_CONFIG_KEY_0=core.fsmonitor",
    "GIT_CONFIG_KEY_1=diff.autoRefreshIndex",
    "GIT_CONFIG_KEY_2=log.showSignature",
    "GIT_CONFIG_KEY_3=safe.bareRepository",
    "GIT_CONFIG_VALUE_0=false",
    "GIT_CONFIG_VALUE_1=false",
    "GIT_CONFIG_VALUE_2=false",
    "GIT_CONFIG_VALUE_3=explicit",
};

static bool git_env_name_has_prefix(const char *name, size_t name_len, const char *prefix) {
    size_t prefix_len = strlen(prefix);
    return name_len >= prefix_len && git_env_name_equals(name, prefix_len, prefix);
}

/* Explicit diff flags and the settings above must not be overridden by the
 * caller's environment. Keep the public repository-local classification and its
 * Git-derived list unchanged; these extra removals belong only to child
 * construction. */
static bool git_env_name_should_strip(const char *name, size_t name_len) {
    return git_env_name_is_repo_local(name, name_len) ||
           git_env_name_equals(name, name_len, "GIT_DIFF_OPTS") ||
           git_env_name_has_prefix(name, name_len, "GIT_CONFIG_KEY_") ||
           git_env_name_has_prefix(name, name_len, "GIT_CONFIG_VALUE_");
}

bool cbm_git_env_entry_should_strip(const char *entry) {
    if (!entry) {
        return false;
    }
    const char *eq = strchr(entry, '=');
    size_t name_len = eq ? (size_t)(eq - entry) : strlen(entry);
    return git_env_name_should_strip(entry, name_len);
}

#ifdef _WIN32

/* Wide entry name → should the child omit it? Names we match are ASCII, so any
 * non-ASCII code unit is an immediate mismatch. Windows keeps per-drive cwd
 * entries ("=C:=C:\\dir") whose name starts with '='; the search for the
 * separator starts at index 1 so they are kept untouched. */
static bool git_env_wide_entry_should_strip(const wchar_t *entry) {
    char name[64] = {0};
    size_t n = 0;
    for (size_t i = 0; entry[i] && (i == 0 || entry[i] != L'='); i++) {
        if (entry[i] > 0x7F || n + 1 >= sizeof(name)) {
            return false;
        }
        name[n++] = (char)entry[i];
    }
    return git_env_name_should_strip(name, n);
}

/* Append git_env_settings[*next] and the ones after it that sort before
 * `before` (all remaining ones when it is NULL). Returns the new position. */
static size_t git_env_append_settings(wchar_t *block, size_t pos, size_t *next,
                                      const wchar_t *before) {
    while (*next < GIT_ENV_SETTING_COUNT) {
        const char *setting = git_env_settings[*next];
        size_t len = strlen(setting) + 1;
        for (size_t i = 0; i < len; i++) {
            block[pos + i] = (wchar_t)setting[i]; /* ASCII literals */
        }
        if (before && CompareStringOrdinal(block + pos, -1, before, -1, TRUE) != CSTR_LESS_THAN) {
            break;
        }
        pos += len;
        (*next)++;
    }
    return pos;
}

wchar_t *cbm_git_child_env_block(void) {
    wchar_t *current = GetEnvironmentStringsW();
    if (!current) {
        return NULL;
    }
    size_t kept = 0;
    for (const wchar_t *e = current; *e; e += wcslen(e) + 1) {
        if (!git_env_wide_entry_should_strip(e)) {
            kept += wcslen(e) + 1;
        }
    }
    for (size_t i = 0; i < GIT_ENV_SETTING_COUNT; i++) {
        kept += strlen(git_env_settings[i]) + 1;
    }
    /* +1: the block ends with an empty entry. */
    wchar_t *block = (wchar_t *)cbm_alloc(CBM_MEM_CLASS_OTHER, (kept + 1) * sizeof(wchar_t));
    if (!block) {
        FreeEnvironmentStringsW(current);
        return NULL;
    }
    size_t pos = 0;
    size_t next = 0;
    for (const wchar_t *e = current; *e; e += wcslen(e) + 1) {
        if (!git_env_wide_entry_should_strip(e)) {
            pos = git_env_append_settings(block, pos, &next, e);
            size_t len = wcslen(e) + 1;
            memcpy(block + pos, e, len * sizeof(wchar_t));
            pos += len;
        }
    }
    pos = git_env_append_settings(block, pos, &next, NULL);
    block[pos] = L'\0';
    FreeEnvironmentStringsW(current);
    return block;
}

#else

char **cbm_git_child_envp(void) {
    size_t count = 0;
    size_t bytes = 0;
    for (char **e = environ; e && *e; e++) {
        if (!cbm_git_env_entry_should_strip(*e)) {
            count++;
            bytes += strlen(*e) + 1;
        }
    }
    /* The settings are string literals, so only their pointers need room. */
    size_t table = (count + GIT_ENV_SETTING_COUNT + 1) * sizeof(char *);
    char **envp = (char **)cbm_alloc(CBM_MEM_CLASS_OTHER, table + bytes);
    if (!envp) {
        return NULL;
    }
    char *strings = (char *)envp + table;
    size_t slot = 0;
    for (char **e = environ; e && *e && slot < count; e++) {
        if (!cbm_git_env_entry_should_strip(*e)) {
            size_t len = strlen(*e) + 1;
            memcpy(strings, *e, len);
            envp[slot++] = strings;
            strings += len;
        }
    }
    for (size_t i = 0; i < GIT_ENV_SETTING_COUNT; i++) {
        envp[slot++] = (char *)git_env_settings[i]; /* execve never writes to them */
    }
    envp[slot] = NULL;
    return envp;
}

#endif

void cbm_git_child_env_free(void *env) {
    cbm_free(CBM_MEM_CLASS_OTHER, env);
}
