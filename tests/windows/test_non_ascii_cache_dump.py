"""Regression guards for issues #996 and #1165: non-ASCII environment paths on
Windows (CBM_CACHE_DIR, CBM_ALLOWED_ROOT, and zero-config USERPROFILE / HOME).

Guards covered:
  1. #996: dump phase writes and reopens the graph DB under a non-ASCII
     CBM_CACHE_DIR with no U+FFFD twin directory created.
  2. #1165: non-ASCII CBM_ALLOWED_ROOT accepts a repo inside the root (with
     non-vacuous query_graph readback) and refuses a sibling repo outside it.
  3. #1165: `config set` and `config list` round-trip under a non-ASCII
     CBM_CACHE_DIR, writing `_config.db` to the exact UTF-8 directory with no
     U+FFFD twin directory created.
  4. #1165: zero-config non-ASCII profile (USERPROFILE on Windows, HOME on
     POSIX) with both CBM_CACHE_DIR and CBM_ALLOWED_ROOT unset round-trips
     `config set` / `config list` and indexes + reads back a repo under
     `<profile>/.cache/codebase-memory-mcp` with no U+FFFD twin directory.

Passes on Linux/macOS as well (byte-transparent UTF-8 filesystems).

Exit code: 0 == invariant holds, 1 == regression, 2 == setup error.

Usage:
    python test_non_ascii_cache_dump.py <path-to-codebase-memory-mcp[.exe]>
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mcp_stdio import McpServer  # noqa: E402

MATH_TS = (
    "export function add(a: number, b: number): number { return a + b; }\n"
    "export function mul(a: number, b: number): number { return add(a, a); }\n"
    "export class Calc {\n"
    "  total: number = 0;\n"
    "  push(x: number): void { this.total = add(this.total, x); }\n"
    "}\n"
)

# Mixed scripts in ONE segment so one run exercises Latin-1, Greek, and CJK.
NON_ASCII_CACHE_SEGMENT = "cache_caf\u00e9_\u03a9\u03bc\u03ad\u03b3\u03b1_\u65e5\u672c\u8a9e"
NON_ASCII_ROOT_SEGMENT = "root_caf\u00e9_\u03a9\u03bc\u03ad\u03b3\u03b1_\u65e5\u672c\u8a9e"
NON_ASCII_HOME_SEGMENT = "home_caf\u00e9_\u03a9\u03bc\u03ad\u03b3\u03b1_\u65e5\u672c\u8a9e"


def write_fixture(repo_dir):
    os.makedirs(repo_dir, exist_ok=True)
    with open(os.path.join(repo_dir, "math.ts"), "w", encoding="utf-8") as f:
        f.write(MATH_TS)


def make_runtime_dir(runtime_base, name):
    path = os.path.join(runtime_base, name)
    os.makedirs(path, mode=0o700, exist_ok=True)
    return path


def stop_daemon_best_effort(binary, env):
    try:
        subprocess.run(
            [binary, "daemon", "stop"],
            env=env,
            capture_output=True,
            timeout=30,
        )
    except Exception:
        pass


def graph_function_count(server, project):
    resp = server.call_tool(
        "query_graph",
        {
            "project": project,
            "format": "json",
            "query": "MATCH (n:Function) RETURN count(n) AS c",
        },
    )
    text, err = McpServer.tool_text(resp)
    if err or not text:
        return 0
    data = json.loads(text)
    rows = data.get("rows") or []
    if not rows or not rows[0]:
        return 0
    return int(rows[0][0])


def resolve_project_name(server, index_text, repo_leaf):
    try:
        project = json.loads(index_text).get("project")
        if project:
            return project
    except (ValueError, AttributeError):
        pass
    lp = server.call_tool("list_projects", {})
    lp_text, _ = McpServer.tool_text(lp)
    lp_text = lp_text or ""
    for line in lp_text.splitlines():
        if repo_leaf in line:
            return line.split(",")[0].strip().strip('"')
    return None


def check_no_mangled_twin(parent_dir, expected_names, label):
    entries = sorted(os.listdir(parent_dir))
    expected = sorted(expected_names)
    for name in entries:
        if "\ufffd" in name or "?" in name:
            print(
                f"FAIL ({label}): lossy twin directory created in {parent_dir!r}: {entries!r}"
            )
            return False
    if entries != expected:
        print(
            f"FAIL ({label}): unexpected directories in {parent_dir!r}: "
            f"got {entries!r}, expected {expected!r}"
        )
        return False
    return True


def check_config_roundtrip(binary, env, expected_db_path, watched_parent, expected_entries, label):
    set_proc = subprocess.run(
        [binary, "config", "set", "auto_watch", "false"],
        env=env,
        capture_output=True,
        timeout=60,
    )
    set_out = (set_proc.stdout or b"").decode("utf-8", "replace")
    set_err = (set_proc.stderr or b"").decode("utf-8", "replace")
    if set_proc.returncode != 0 or "auto_watch = false" not in set_out:
        print(
            f"FAIL ({label}): config set failed (rc={set_proc.returncode}): "
            f"stdout={set_out[:300]!r} stderr={set_err[:300]!r}"
        )
        return False

    list_proc = subprocess.run(
        [binary, "config", "list"],
        env=env,
        capture_output=True,
        timeout=60,
    )
    list_out = (list_proc.stdout or b"").decode("utf-8", "replace")
    list_err = (list_proc.stderr or b"").decode("utf-8", "replace")
    if list_proc.returncode != 0 or not re.search(r"auto_watch\s*=\s*false", list_out):
        print(
            f"FAIL ({label}): config list did not return auto_watch = false "
            f"(rc={list_proc.returncode}): stdout={list_out[:300]!r} stderr={list_err[:300]!r}"
        )
        return False

    if not os.path.isfile(expected_db_path):
        print(f"FAIL ({label}): expected config DB missing at {expected_db_path!r}")
        return False

    if not check_no_mangled_twin(watched_parent, expected_entries, label):
        return False

    return True


def check_non_ascii_cache_dump(binary, work, runtime_base):
    repo = os.path.join(work, "ascii_repo")
    write_fixture(repo)

    dump_parent = os.path.join(work, "dump_parent")
    cache = os.path.join(dump_parent, NON_ASCII_CACHE_SEGMENT)
    os.makedirs(cache)
    runtime = make_runtime_dir(runtime_base, "r1")

    server = McpServer(binary, cache_dir=cache, extra_env={"CBM_RUNTIME_DIR": runtime})
    server.env.pop("CBM_ALLOWED_ROOT", None)
    try:
        with server as s:
            resp = s.call_tool("index_repository", {"repo_path": repo})
            text, err = McpServer.tool_text(resp)
            if err:
                print(f"FAIL (cache_dump): index_repository rpc error: {err}")
                return False
            text = text or ""
            if '"error"' in text:
                print(f"FAIL (cache_dump): index_repository errored: {text[:300]}")
                return False
            if "phase" in text and "dump" in text and "error" in text.lower():
                print(f"FAIL (cache_dump): dump phase error: {text[:300]}")
                return False

            project = resolve_project_name(s, text, "ascii_repo")
            if not project:
                print("FAIL (cache_dump): could not determine project name after index")
                return False

            count = graph_function_count(s, project)
            if count < 1:
                print(f"FAIL (cache_dump): readback found {count} Function nodes")
                return False
    finally:
        stop_daemon_best_effort(binary, server.env)

    if not check_no_mangled_twin(dump_parent, [NON_ASCII_CACHE_SEGMENT], "cache_dump"):
        return False

    print(f"OK (cache_dump): wrote and reopened graph DB under non-ASCII cache ({count} functions)")
    return True


def check_non_ascii_allowed_root(binary, work, runtime_base):
    allowed_root = os.path.join(work, NON_ASCII_ROOT_SEGMENT)
    in_root_repo = os.path.join(allowed_root, "in_root_repo")
    out_root_repo = os.path.join(work, "outside_repo")
    write_fixture(in_root_repo)
    write_fixture(out_root_repo)

    cache = os.path.join(work, "cache_allowed_root")
    os.makedirs(cache)
    runtime = make_runtime_dir(runtime_base, "r2")

    server = McpServer(
        binary,
        cache_dir=cache,
        extra_env={"CBM_ALLOWED_ROOT": allowed_root, "CBM_RUNTIME_DIR": runtime},
    )
    try:
        with server as s:
            in_resp = s.call_tool("index_repository", {"repo_path": in_root_repo})
            in_text, in_err = McpServer.tool_text(in_resp)
            if in_err:
                print(f"FAIL (allowed_root): in-root index rpc error: {in_err}")
                return False
            in_text = in_text or ""
            if '"error"' in in_text or "outside the allowed root" in in_text:
                print(f"FAIL (allowed_root): valid in-root repo refused: {in_text[:300]}")
                return False

            project = resolve_project_name(s, in_text, "in_root_repo")
            if not project:
                print("FAIL (allowed_root): could not determine project name for in-root repo")
                return False

            count = graph_function_count(s, project)
            if count < 1:
                print(f"FAIL (allowed_root): in-root readback found {count} Function nodes")
                return False

            out_resp = s.call_tool("index_repository", {"repo_path": out_root_repo})
            out_text, out_err = McpServer.tool_text(out_resp)
            if out_err:
                print(f"FAIL (allowed_root): out-of-root index rpc error: {out_err}")
                return False
            out_text = out_text or ""
            if "outside the allowed root" not in out_text:
                print(
                    "FAIL (allowed_root): out-of-root sibling repo was not refused: "
                    f"{out_text[:300]}"
                )
                return False
    finally:
        stop_daemon_best_effort(binary, server.env)

    print(
        f"OK (allowed_root): accepted in-root repo ({count} functions) and refused outside repo"
    )
    return True


def check_non_ascii_config_cache(binary, work, _runtime_base):
    cfg_parent = os.path.join(work, "cfg_parent")
    os.makedirs(cfg_parent)
    cache = os.path.join(cfg_parent, NON_ASCII_CACHE_SEGMENT)

    env = dict(os.environ)
    env["CBM_CACHE_DIR"] = cache
    env.pop("CBM_ALLOWED_ROOT", None)

    expected_db = os.path.join(cache, "_config.db")
    if not check_config_roundtrip(
        binary,
        env,
        expected_db,
        cfg_parent,
        [NON_ASCII_CACHE_SEGMENT],
        "config_non_ascii_cache",
    ):
        return False

    print("OK (config_non_ascii_cache): config set/list persisted under exact non-ASCII cache")
    return True


def check_non_ascii_zero_config_profile(binary, work, runtime_base):
    home_parent = os.path.join(work, "home_parent")
    profile = os.path.join(home_parent, NON_ASCII_HOME_SEGMENT)
    os.makedirs(profile)

    env = dict(os.environ)
    env.pop("CBM_CACHE_DIR", None)
    env.pop("CBM_ALLOWED_ROOT", None)
    if os.name == "nt":
        env.pop("HOME", None)
        env["USERPROFILE"] = profile
    else:
        env.pop("USERPROFILE", None)
        env["HOME"] = profile

    default_cache = os.path.join(profile, ".cache", "codebase-memory-mcp")
    expected_db = os.path.join(default_cache, "_config.db")
    if not check_config_roundtrip(
        binary,
        env,
        expected_db,
        home_parent,
        [NON_ASCII_HOME_SEGMENT],
        "zero_config_profile",
    ):
        return False

    repo = os.path.join(work, "zero_config_repo")
    write_fixture(repo)
    runtime = make_runtime_dir(runtime_base, "r3")

    server = McpServer(binary, cache_dir=None)
    server.env = dict(env)
    server.env["CBM_RUNTIME_DIR"] = runtime
    try:
        with server as s:
            resp = s.call_tool("index_repository", {"repo_path": repo})
            text, err = McpServer.tool_text(resp)
            if err:
                print(f"FAIL (zero_config_profile): index_repository rpc error: {err}")
                return False
            text = text or ""
            if '"error"' in text:
                print(f"FAIL (zero_config_profile): index_repository errored: {text[:300]}")
                return False

            project = resolve_project_name(s, text, "zero_config_repo")
            if not project:
                print("FAIL (zero_config_profile): could not determine project name after index")
                return False

            count = graph_function_count(s, project)
            if count < 1:
                print(f"FAIL (zero_config_profile): readback found {count} Function nodes")
                return False
    finally:
        stop_daemon_best_effort(binary, server.env)

    graph_dbs = [
        name
        for name in os.listdir(default_cache)
        if name.endswith(".db") and name != "_config.db"
    ]
    if not graph_dbs:
        print(
            f"FAIL (zero_config_profile): no graph DB landed under default cache {default_cache!r}"
        )
        return False

    if not check_no_mangled_twin(home_parent, [NON_ASCII_HOME_SEGMENT], "zero_config_profile"):
        return False

    print(
        f"OK (zero_config_profile): config + index landed under non-ASCII profile "
        f"({count} functions)"
    )
    return True


def main():
    if len(sys.argv) != 2:
        print("usage: test_non_ascii_cache_dump.py <binary>")
        return 2
    binary = os.path.abspath(sys.argv[1])
    if not os.path.exists(binary):
        print(f"SETUP: binary not found: {binary}")
        return 2

    work = tempfile.mkdtemp(prefix="cbm_996_")
    # On POSIX, macOS $TMPDIR (/var/folders/...) is too long for Unix socket
    # sun_path (104 bytes), so keep CBM_RUNTIME_DIR under /tmp. On Windows,
    # scripts/test-windows.ps1 points TEMP at a hardened owner-private root, so
    # keep CBM_RUNTIME_DIR inside work to inherit that ACL.
    runtime_base = (
        work
        if os.name == "nt"
        else tempfile.mkdtemp(prefix="cbm996_", dir="/tmp")
    )
    try:
        checks = [
            check_non_ascii_cache_dump,
            check_non_ascii_allowed_root,
            check_non_ascii_config_cache,
            check_non_ascii_zero_config_profile,
        ]
        for check in checks:
            if not check(binary, work, runtime_base):
                return 1
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)
        if runtime_base != work:
            shutil.rmtree(runtime_base, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
