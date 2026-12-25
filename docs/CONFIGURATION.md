# Configuration Reference

This page documents the configuration files that `codebase-memory-mcp` reads or writes today.

## At a Glance

| Purpose | Path | Format | Notes |
|---|---|---|---|
| Global custom extension mapping | `$XDG_CONFIG_HOME/codebase-memory-mcp/config.json` | JSON | Falls back to `~/.config/codebase-memory-mcp/config.json` when `XDG_CONFIG_HOME` is unset. |
| Per-project custom extension mapping | `{repo_root}/.codebase-memory.json` | JSON | Overrides conflicting global `extra_extensions` entries. |
| Per-project public URL paths | `{repo_root}/.codebase-memory.json` | JSON | `public_paths`: path prefixes that a proxy replaces. Used by cross-repo runs. |
| CLI-managed runtime settings | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/_config.db` | SQLite | Written by `codebase-memory-mcp config set/reset`. |
| UI settings | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/config.json` | JSON | Stores `ui_enabled` and `ui_port`. |
| Latest indexing attempt | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/status/<project>.json` | JSON | Owner-private, atomically replaced status used by `index_status`. |
| Daemon operation log | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/logs/cbm-daemon.log` | Structured log | Durable daemon lifecycle, watcher/indexing, UI, resource, and error events. |
| Admission conflict log | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/logs/daemon-conflicts.ndjson` | NDJSON | Exact-build, ABI, and canonical-cache conflicts. |
| Activation log | `${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/logs/activation-events.ndjson` | NDJSON | Install/update/uninstall activation progress and outcomes. |

CBM resolves `CBM_CACHE_DIR` to a canonical per-account path before using any of these locations. The log directory and files are private to the account.

## 1. Custom File Extension Mapping

Two optional JSON files let you map additional file extensions to built-in languages.

### Global config

Default path:

```text
$XDG_CONFIG_HOME/codebase-memory-mcp/config.json
```

Fallback when `XDG_CONFIG_HOME` is unset:

```text
~/.config/codebase-memory-mcp/config.json
```

### Per-project config

Place this file in the repository root:

```text
.codebase-memory.json
```

### Format

```json
{
  "extra_extensions": {
    ".blade.php": "php",
    ".mjs": "javascript",
    ".twig": "html"
  }
}
```

Notes:

- Extension keys must include the leading dot.
- Language names are case-insensitive.
- Unknown language names are skipped.
- Missing files are ignored.
- If the same extension appears in both files, the per-project file wins.

### Public paths behind a proxy

A service often sits behind a proxy that removes a part of the path: callers use `/api/cart/v1/items`, and the service has the route `/v1/items`. The service can say so in its own `.codebase-memory.json`:

```json
{
  "public_paths": {
    "/api/cart/": "/"
  }
}
```

A cross-repo run (`index_repository` with `mode="cross-repo-intelligence"`) then also links calls of `/api/cart/v1/items` to that route. The `CROSS_HTTP_CALLS` edge has the prefix that was used in its `public_path` property.

Notes:

- Both sides start with `/` and have no control characters; other entries are skipped. When a key is there twice, the first one counts. A prefix ends where a path segment does: `/api/cart/` does not cover `/api/cartoon/1`.
- The setting is used only when no project of the run has a route with the called path as it is. When one has, such as a gateway with its own route for `POST /api/cart/v1/items`, the call links to that project only.
- When several prefixes fit a call, the longest one decides. If two projects of the run have the same prefix, neither gets a link by it.
- The file is read when the cross-repo run starts, so a change needs a new run, not a new index.
- The global config has no such key.

The response of the run lists what is wrong with the settings in `warnings`, the first 20 of them (`warnings_total` has the number when there are more). The log has the same ones. Each has a `code`, the `project`, the `path`, and, when two are involved, `other_project` and `other_path`:

| Code | Meaning |
|------|---------|
| `public_paths_not_an_object` | The setting is not a JSON object. |
| `public_path_invalid` | An entry is skipped: not two paths that start with `/`, or a control character in them. |
| `public_path_repeated` | A project has the same prefix twice; the first one counts. |
| `public_path_claimed_twice` | Two projects have the same prefix; neither gets a link by it. |
| `public_path_goes_first` | A call fits prefixes of two projects; `path` is the longer one and decides, `other_path` is left out. |

## 2. CLI-Managed Runtime Settings

The `config` subcommand stores runtime settings in a small SQLite database:

```text
${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/_config.db
```

Inspect or change values with the CLI:

```bash
codebase-memory-mcp config list
codebase-memory-mcp config get auto_index
codebase-memory-mcp config set auto_index true
codebase-memory-mcp config set auto_index_limit 50000
codebase-memory-mcp config set watcher_enabled false
codebase-memory-mcp config reset auto_index
codebase-memory-mcp config get install_hooks
```

Current keys:

| Key | Default | Meaning |
|---|---|---|
| `auto_index` | `false` | Automatically index new projects when an MCP session starts. |
| `auto_index_limit` | `50000` | Maximum file count allowed for automatic indexing of a new project. |
| `ignore_worktrees` | `false` | Skip linked git worktrees (`git worktree add`) when indexing automatically. |
| `auto_watch` | `true` | Global switch for MCP session watch registration. On the next refresh or registration request, `true` allows session roots and successful `index_repository` targets to be watched; `false` removes all watches. The background watcher can still run with no registered projects. |
| `doc_candidates` | `auto` | Score documentation sections against code to store doc↔code candidates (the possible targets of a section, and the sections that may describe a function or file, each with a judged probability). Unset (`auto`), the index mode decides: on for `full` indexes (the default mode), off for `moderate` and `fast`. Set `true` or `false` to choose for every mode; `config reset doc_candidates` returns to `auto`. The scoring grows with sections × functions: under a second up to ~100k functions, ~15 s at ~400k, ~3 minutes on the Linux kernel. Off stores no candidates and leaves the rest of the graph unchanged; on in `fast` mode stores candidates without adding `fast`'s skipped `SIMILAR_TO` / `SEMANTICALLY_RELATED` edges. `index_repository` also takes `doc_candidates` for a single index, which wins over this setting. Applies from the next index. |
| `watcher_enabled` | `true` | Master switch for the background watcher subsystem. Set `false` to stop the watcher from starting at all — no poll thread and no project registration. Reindex manually with `index_repository` when disabled. Active MCP sessions can register their root project and successful explicit index targets; under `daemon start` those watches outlive the session until the daemon stops, the project is deleted, its directory disappears, or `auto_watch` is set to `false`. `index_status` reports the current state in its `watch` object. |
| `watch_non_git` | `false` | Also poll project roots that are **not git repositories**. By default the watcher only follows git projects, so a project indexed from a plain directory is never refreshed after its first index — reindex it manually with `index_repository`. Set `true` to poll such roots on the same adaptive cadence with a file-tree scan: the indexer's own discovery walk (same skip lists, `.gitignore` and `.cbmignore` rules) hashed over each file's path, size and mtime. Any change reindexes once; paths the indexer skips (including cbm's own `.codebase-memory/` output) never trigger. The first poll after the daemon starts reindexes each such project once, since nothing records which tree state the index holds. The scan walks the whole tree every poll, so it costs more than git polling on very large trees. Read once when the daemon starts, like `watcher_enabled`. |
| `index_resource_profile` | `off` | Composed index resource baseline: `off`, `balanced`, or `strict`. 80% of detected host memory is a hard ceiling on `index_max_rss_mb`. |
| `index_max_files` | `off` | Optional maximum number of accepted source files in one discovery run. |
| `index_max_source_mb` | `off` | Optional maximum accepted source size in MiB in one discovery run. |
| `index_max_rss_mb` | `off` | Optional maximum charged memory in MiB for the complete contained index-worker process tree (`64..1048576`). On macOS this is phys_footprint, not resident size. |
| `index_max_duration_seconds` | `off` | Optional maximum wall-clock duration in seconds for the whole index request, including crash/hang recovery (`1..86400`). Like `index_max_rss_mb`, it stops a worker only before it starts to publish the new index; see [INDEX_RESOURCE_LIMITS.md](INDEX_RESOURCE_LIMITS.md). |
| `index_cache_max_mb` | `off` | Optional maximum projected cache size in MiB after publication. |
| `index_min_free_disk_mb` | `off` | Optional minimum free MiB reserved on the cache filesystem while indexing. |
| `install_hooks` | `true` | Install CBM-managed client hooks. `install --no-hooks` persists `false`; `install --hooks` restores `true`. |
| `ui-lang` | `auto` | Pin the graph UI language (`en`, `zh`, or `auto`). Applied on subsequent HTTP requests. |
| `ui_enabled` | `false` | Serve the graph UI on a loopback HTTP port (`true` or `false`). Persisted in `_config.db` (with legacy `config.json` as fallback); restart the daemon for changes to take effect. See [UI Settings](#3-ui-settings). |
| `ui_port` | `9749` | Loopback HTTP port for the graph UI listener (`1..65535`). Persisted in `_config.db` (with legacy `config.json` as fallback); restart the daemon for changes to take effect. See [UI Settings](#3-ui-settings). |

Bare installs and updates respect the stored hook preference. MCP registration, skills, instructions, and profiles remain installed when hooks are disabled.

For a watched project, `index_status` names the polling method in `watch.strategy`:
`git` (HEAD and dirty-state polling), `tree` (a non-git root polled by the
`watch_non_git` file-tree scan), `none` (a non-git root that is registered but never
polled, the default for a plain directory) or `pending` (registered; the first poll
has not run yet).

> **`watcher_enabled` vs `auto_watch`.** `watcher_enabled` controls whether the
> watcher *subsystem* starts at all (the background poll thread). `auto_watch` is
> narrower: it globally controls MCP session watch registration. On the next
> refresh or registration request, `false` removes all watches; `true` allows
> session roots and successful explicit `index_repository` targets to register.
> Watcher refreshes retain `mode`, `persistence`, and the resolved
> `doc_candidates` boolean from the latest successful explicit index registered
> for that target. This boolean can come from the request or its global setting.
> When neither supplied a boolean, refresh uses the current setting or mode default.
> A watcher callback also observes `auto_watch=false`: it removes all watches
> before admitting any new refresh work.
> When `watcher_enabled=false`,
> `auto_watch` has no effect — there is no watcher to register with.
>
> They also differ in **when they are read**, which matters because the watcher
> lives in the background daemon, not in your MCP client:
>
> - `auto_watch` takes effect on the next refresh or registration request and
>   applies globally to session roots and successful `index_repository` targets.
> - `watcher_enabled` is read **once, when the daemon starts**, because it decides
>   whether the watcher is built at all. The daemon is long-lived and outlives
>   individual MCP sessions, so **reconnecting your client is not enough** — retire
>   the daemon so the next one picks the new value up:
>
> ```bash
> codebase-memory-mcp config set watcher_enabled false
> codebase-memory-mcp daemon stop     # next session starts a daemon without the watcher
> codebase-memory-mcp daemon status   # confirm
> ```
>
> Disabling the watcher does not disable anything else: the daemon still starts,
> `auto_index` still runs, and `index_repository` stays available for manual
> reindexing.

The profile and all six individual resource settings are disabled by default.
An individual stored value replaces its profile dimension; storing `off`
disables only that dimension. Profile-only limits also bound traversed
directories, directory entries, depth, discovery time, final database size,
staging size, and task temporary size. Effective limits apply to explicit
indexing, automatic indexing, and watcher re-indexing,
but not to `cross-repo-intelligence`, which does not scan or publish repository
source indexes. Equality is allowed; exceeding a setting fails the complete
index request and preserves any previously serving database. Worker RSS covers
descendants and is not the same as the internal `CBM_MEM_BUDGET_MB` allocation
budget. Total duration is independent of the existing 15-minute no-log-progress
timeout. See
[Index resource limits](INDEX_RESOURCE_LIMITS.md) for counting, validation, and
error-response details.

After the first physical indexing attempt for a project, `index_status` adds
`last_index_attempt`. It does not add a `freshness` string. A dirty tree is
never treated as evidence of freshness or staleness, and checkout freshness is
left to its own object. `delete_project` also removes a matching attempt
record when no database was published.

While the recorded attempt is `failed` or `cancelled`, the graph-answering
tools also attach a `last_index_attempt_failed` notice. It says the last
rebuild failed and that the published graph may be missing later changes; it
does not claim the graph is stale. A completed rebuild clears it.

### `ignore_worktrees`

Every indexed project is registered under its own absolute root path, so each
linked worktree becomes a separate permanent index. On machines that create many
short-lived worktrees, the automatic paths (`auto_index`, and the session hook's
"index this project first" guidance) turn every throwaway checkout into another
stored index of what is largely the same repository.

Enable the key to keep those checkouts out of the index:

```bash
codebase-memory-mcp config set ignore_worktrees true
```

With it enabled:

- automatic indexing skips a session whose root is a linked worktree;
- the `hook-augment` context says the worktree is unindexed on purpose instead
  of telling the agent to run `index_repository`;
- an explicit `index_repository` call on a linked worktree is refused, and names
  both ways forward — pass `index_worktree=true` for that one call, or turn the
  key back off.

The main checkout of the same repository is unaffected, as are ordinary clones
and submodules. Detection is git plumbing only: a linked worktree's `.git` is a
file pointing at a gitdir that contains a `commondir` entry.

A subdirectory counts as the worktree it sits in. Detection walks up from the
given path to the nearest `.git` entry, so `index_repository` on any
subdirectory of a linked worktree is refused the same way, and a session root or
hook working directory inside one is treated as that worktree. The walk stops at
the first `.git` it finds; a main checkout or a submodule ends it as "not a
worktree". A path outside any git checkout is checked one directory at a time up
to the filesystem root and is never treated as a worktree. None of this runs
while the key is off.

The default is `false`, so indexing behavior is unchanged unless you opt in.

## 3. UI Settings

The optional built-in graph UI stores its settings in:

```text
${CBM_CACHE_DIR:-~/.cache/codebase-memory-mcp}/config.json
```

Current format:

```json
{
  "ui_enabled": false,
  "ui_port": 9749
}
```

Notes:

- If a UI-enabled binary finds its verified external asset pack and no UI config file exists yet, the UI auto-enables on first run. Missing or invalid assets leave the MCP/daemon service available and keep the UI disabled.
- A bare `daemon start` honors the saved `ui_enabled` value, including `false`. Enable the UI with `codebase-memory-mcp config set ui_enabled true`.
- On a cold start, `daemon start --open` or `daemon start --port=N` explicitly enables the UI and persists that choice. An already-active daemon keeps its current settings; stop it first to change ports with `--port=N`.
- `CBM_CACHE_DIR` changes both the UI config location and the runtime settings database location.
- CBM resolves `CBM_CACHE_DIR` to one canonical per-account cache root. A process configured with a different root fails while any CBM session or command is active; close them before switching roots.

## 4. Environment Variables

These environment variables affect runtime behavior:

| Variable | Default | Description |
|---|---|---|
| `CBM_ALLOWED_ROOT` | *(unset)* | Confine `index_repository` to paths within this directory. When set, a `repo_path` that resolves (after symlink / `..` resolution) outside this root is refused, and the same check now applies to the graph UI's `POST /api/index` route rather than only to the MCP tool. Unset imposes no *containment* restriction — but see the always-on limits below, which apply whether or not this is set. Useful when the server may be driven by an untrusted caller, e.g. agentic or multi-tenant deployments. |
| `CBM_CACHE_DIR` | `~/.cache/codebase-memory-mcp` | Override the cache directory used for indexes, `_config.db`, and UI `config.json`. |
| `CBM_DIAGNOSTICS` | `false` | Enable periodic `snapshot.json` and retained `trajectory.ndjson` below a fresh owner-private directory in the system temp directory. The daemon records the randomized paths in the `diagnostics.start` discovery record (a single JSON line) in `${CBM_CACHE_DIR}/logs/cbm-daemon.log`; that one record is emitted even when `CBM_LOG_LEVEL` suppresses ordinary logging, so the paths always remain discoverable. |
| `CBM_DOWNLOAD_URL` | GitHub releases | Override the update download URL. |
| `CBM_IN_PROCESS` | *(unset)* | Set to `1` (or `true`) to serve MCP sessions read-only from their own process, without the coordination daemon. Only for hosts that cannot reach the daemon — see below. |
| `CBM_LOG_LEVEL` | role-aware | Set the log level to `debug`, `info`, `warn`, `error`, or `none` (or `0`-`4`). Thin MCP/CLI/hook frontends default to `warn`; the detached daemon and supervised index workers default to `info`. Physical workers retain INFO liveness records because their private logs drive the supervisor's no-progress timeout. Frontend messages use that session's stderr; detached daemon events use `${CBM_CACHE_DIR}/logs/cbm-daemon.log`. |
| `CBM_RUNTIME_DIR` | `%LOCALAPPDATA%` (Windows), `/private/tmp` (macOS), `/tmp` (other) | Parent directory for the daemon/CLI rendezvous directory, which CBM creates inside it as `cbm-daemon-<uid>` (`cbm-daemon-<key>` on Windows). Set it when the default ancestry cannot pass the private-directory check — see below. `CBM_CACHE_DIR` does **not** move the rendezvous. |
| `CBM_WORKERS` | auto-detected | Override the indexing worker count. |

### Relocating the daemon rendezvous directory

Before it is used, the rendezvous directory and every ancestor of it are checked:
each ancestor must be owned by you or by root, must not be world-writable (unless
it is the standard root-owned sticky directory such as `/tmp`), and must carry no
allow-ACL — on Windows, no ACE granting mutation rights to another identity. The
rendezvous directory itself is then forced to owner-only (`0700`, no extended ACL
/ an owner-only DACL).

That ancestry is not always acceptable in the default location. A Windows profile
that has acquired a capability-SID ACE with `WRITE_DAC` / `WRITE_OWNER` / `DELETE`
on `%LOCALAPPDATA%` — something an installed packaged app can add — fails the walk,
and so can an unusual `/tmp` or home directory on POSIX. When that happens *every*
command fails, `config list` included, so the settings surface cannot be reached
either:

```text
codebase-memory-mcp: secure daemon endpoint could not be created
```

`CBM_RUNTIME_DIR` points the rendezvous at an ancestry you choose:

```bash
export CBM_RUNTIME_DIR="$HOME/cbm-runtime"   # any directory you own
```

```powershell
$env:CBM_RUNTIME_DIR = "D:\cbm-runtime"
```

The check is not relaxed for the directory you name: it goes through exactly the
same validation as the default, and a value that fails it is refused rather than
silently ignored. Because the rendezvous is how sessions find each other, every
process that should share one daemon must see the same value — set it in the
environment of your MCP client and your shell alike, or a CLI invocation without
it will coordinate through the default location instead.

**WSL2 and Windows drives (`/mnt/c`, `/mnt/e`, ...).** `CBM_CACHE_DIR` goes through
the same private-directory check. With WSL's default automount options, DrvFs
reports every directory as `0777` and ignores `chmod`, so a cache under
`/mnt/<drive>` is refused, and the refusal names this remedy. Either turn on
permission metadata in `/etc/wsl.conf`, then run `wsl --shutdown` and reopen WSL:

```ini
[automount]
options = "metadata,umask=22,fmask=11"
```

or keep the cache on the Linux filesystem (the default `~/.cache/codebase-memory-mcp`),
which is also much faster than a 9p-mounted Windows drive.

Environment used by daemon-owned components—such as diagnostics, daemon logging, and process-wide indexing resource limits—is captured from the first daemon-backed session that starts the daemon. Later sessions join the existing process and cannot replace those values. To change them, close every daemon-backed session, update the relevant agent configurations consistently, and restart a session. `CBM_ALLOWED_ROOT` remains session-specific, a conflicting `CBM_CACHE_DIR` is rejected, and a one-shot CLI command is not exempt from the rule above: it connects to the coordination daemon like any other session, starting one if none is running, so its own environment becomes the captured daemon-owned environment only when its invocation is the one that starts the daemon — joining an already-running daemon, it inherits that daemon's already-captured values instead.

### Running without the daemon

`CBM_IN_PROCESS=1` is for MCP hosts whose sandbox denies socket system calls, so
the daemon can never be reached — for example a macOS seatbelt profile with
`(deny network*)`, under which even `AF_UNIX` `bind()` and `connect()` fail with
`EPERM`. Only `1` or `true` turn it on. It affects MCP server sessions only;
`cli`, hooks and `daemon` commands ignore it. Set it in the MCP server entry's
`env` rather than exporting it globally: some clients forward only selected
variables to MCP servers, and a global export would make every MCP session
read-only.

Such a session opts out of the shared daemon entirely:

- **Nothing is shared between clients.** Each client that sets it runs its own
  standalone server process, which opens the indexes under `CBM_CACHE_DIR`
  itself. There are no shared indexing jobs, no watcher or auto-indexing, no
  UI, and no cross-session lease. It is also outside exact-build admission:
  nothing checks that it runs the same build or uses the same `CBM_CACHE_DIR`
  as the daemon, and `update` does not drain it — point it at the cache the
  indexing sessions use, and restart it after updating.
- **Each session has its own memory budget.** It sizes the budget for itself,
  as the daemon does once for all its clients, so several such sessions
  together can use more memory than one daemon would. `CBM_MEM_BUDGET_MB` in
  the server entry's `env` caps each session.
- **Read-only.** It serves the `analysis` tool set (or `scout`, if that profile
  was requested), so `index_repository`, `delete_project`, `manage_adr` and
  `ingest_traces` are not offered. It never builds or refreshes an index: do
  that from a daemon-backed session, or with
  `codebase-memory-mcp cli index_repository` outside the sandbox.
- **No shared state is written.** It creates no rendezvous, takes no cohort,
  lifetime or project lock, and writes neither `_config.db` nor any index page,
  so it cannot disturb a daemon running alongside it. The one exception is
  SQLite's own reader protocol: reading a database in WAL mode, like any reader
  it creates `<db>-shm` and an empty `<db>-wal` if they are absent.
- **The cache may be read-only.** Every daemon-backed CBM process (MCP
  sessions, `cli`, hooks, the daemon) creates `CBM_CACHE_DIR` and makes it
  owner-only at startup — `0700` with no ACL, or an owner-only DACL on Windows.
  This mode never creates, chmods or otherwise changes it. It checks that the
  directory already exists, belongs to you and is owner-only — no group or
  other permission bits (`0500` is fine), no extended ACL on macOS, an
  owner-only DACL on Windows — and that every directory containing it passes
  the same ownership checks as for any CBM cache; otherwise it refuses to
  start, saying why. So the cache can be a read-only mount or a read-only
  snapshot of the indexing sessions' cache. Scratch files that `search_code`
  and `detect_changes` stage go to `/tmp` (`%TEMP%` on Windows), not into the
  cache.

Leave it unset whenever the daemon is reachable, when a session must index,
re-index, read or edit ADRs, or delete projects, or when you need the UI or
indexes that refresh themselves. It is not a fix for a rendezvous directory that
fails its checks — that is what `CBM_RUNTIME_DIR` is for.

### Roots that are always refused

Independently of `CBM_ALLOWED_ROOT`, some directories are refused as an indexing
root because they are too broad or too sensitive to index as a unit:

- a filesystem root, a Windows drive root, or a UNC share root;
- a top-level system tree — `/etc`, `/var`, `/usr`, `/home`, `/Users`, and on
  Windows `C:\Windows`, `C:\Users`, `C:\ProgramData`, `C:\Program Files`;
- your home directory itself (directories *below* it are fine);
- a credential directory at any depth — `.ssh`, `.aws`, `.gnupg`, `.kube`,
  `.docker`, `.netrc`, `.git-credentials`, `.password-store`, macOS `Keychains`.

A single top-level directory can still be indexed as one root on purpose, for
example a container or build machine that keeps its project in `/work`, `/app` or
`/src`, by approving that exact path in a terminal:
`codebase-memory-mcp allow-root --approve-broad /work`. The approval is recorded
like any other allowed root, listed as `(approved broad)` by `allow-root --list`,
and covers no other top-level directory; as with any recorded root, indexing is
then confined to the recorded roots. Filesystem, drive and share roots cannot be
approved.

Two limits are worth stating plainly. This constrains *scope*, not
*sensitivity*: inside a root that is allowed, every file the process can read may
be indexed and later returned. And the credential list is a denylist, so it
raises the cost of a mistake rather than closing the class — a directory it does
not name is permitted.

### Shared / HPC filesystems

On clusters and other shared machines, home directories often live on a network
filesystem (NFS, Lustre, GPFS, SMB/CIFS), and `~/.cache` is sometimes a symlink
into a shared tree. Three rules keep CBM working there:

- **Put the cache and the rendezvous on local storage.** Set `CBM_CACHE_DIR` (indexes,
  `_config.db`) and, if needed, `CBM_RUNTIME_DIR` (the daemon rendezvous) to a
  local disk you own, for example `/local/scratch/$USER/cbm` or `/tmp/$USER-cbm`.
  Set the same values in your MCP client's environment and your shell.
- **Do not route the cache into another account's tree.** A symlinked `~/.cache` is
  resolved and allowed, but every directory on the *resolved* path must be owned
  by you or by root. If a parent such as `/shared/fs` belongs to another account,
  that account can rename or replace anything below it, so CBM refuses the path
  and names the directory and its owner:

  ```text
  ... (cache-private) - '/shared/fs' is owned by uid 1234 (alice), not by you (uid 1000) or root; ...
  ```

  This check has no override. Choose a location with a safe ancestry instead.
- **Avoid network filesystems for the cache.** The indexes are SQLite databases in
  WAL mode, which needs shared-memory locking that network filesystems do not
  provide reliably. On Linux, CBM logs one `daemon.cache_root_network_fs` warning
  at startup when the cache root is on NFS, Lustre, GPFS, CIFS or SMB2. The cache
  still works there, but it can be slow, and a database can be corrupted.

## 5. Agent and Editor Integration Files

The `install` command can also write MCP entries and instruction blocks into agent/editor config files such as Claude Code, Codex, Gemini, VS Code, Cursor, Zed, and others.

Those target paths vary by tool and platform, so the easiest way to inspect the exact files for your machine is:

```bash
codebase-memory-mcp install --dry-run
```

That prints the specific config files the installer would modify without writing anything.
