"""Measure public MCP discovery offline. Run with a producer binary and its replay peer."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile


def size(value):
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def measure(binary, profile, replay):
    messages = [
        dict(id=1, method="initialize", params=dict(
            protocolVersion="2025-06-18", capabilities={},
            clientInfo=dict(name="verification-discovery", version="1"))),
        dict(method="notifications/initialized"),
        dict(id=2, method="tools/list", params={}),
    ]
    stream = "".join(json.dumps(dict(item, jsonrpc="2.0")) + "\n" for item in messages)
    command = [str(binary)] + ([] if profile == "default" else ["--tool-profile", profile])
    with tempfile.TemporaryDirectory(dir="/tmp" if os.name == "posix" else None) as temp:
        work = str(Path(temp).resolve())
        cache = Path(work) / "cache"
        cache.mkdir()
        env = dict(os.environ, CBM_RUNTIME_DIR=work, CBM_CACHE_DIR=str(cache),
                   CBM_TEST_DAEMON_RUNTIME_PARENT=work)
        result = subprocess.run(command, cwd=work, env=env, input=stream, text=True,
                                capture_output=True, timeout=60, check=False)
        if result.returncode:
            raise RuntimeError(f'{profile} discovery failed ({result.returncode}): {result.stderr[:300]}')
    replies = {item["id"]: item["result"] for item in map(json.loads, result.stdout.splitlines())
               if "id" in item and "result" in item}
    if replies[2].get("nextCursor"):
        raise ValueError("Incomplete inventory")
    tools = replies[2]["tools"]
    inventory = {tool["name"]: size(tool) for tool in tools}
    if len(inventory) != len(tools):
        raise ValueError("Duplicate tool name")
    upfront = [tool for tool in tools if tool.get("_meta", {}).get("anthropic/alwaysLoad")]
    if {t["name"] for t in upfront} != {"trace_path", "search_graph", "get_code_snippet"}:
        raise ValueError("Unexpected default tool loading")
    hints = {t["name"] for t in tools if "suggest_verify" in t["inputSchema"]["properties"]}
    wanted = {"get_code_snippet", "trace_path", "detect_changes", "search_graph", "get_file_outline",
              "index_status", "get_graph_schema", "compare_graphs", "get_architecture", "check_index_coverage",
              "query_graph", "search_code", "manage_adr", "ingest_traces"}.intersection(inventory)
    if (profile == "scout") == ("verify" in inventory):
        raise ValueError("Unexpected checker visibility")
    if hints != (set() if replay or profile == "scout" else wanted):
        raise ValueError("Unexpected suggestion surface")
    if profile == "core" and (len(tools) != 11 or
                              any(not t["annotations"]["readOnlyHint"] for t in tools)):
        raise ValueError("Core permissions changed")
    expanded = list(upfront)
    for tool in tools:
        if tool["name"] == "verify":
            expanded.append(dict(tool, _meta={"anthropic/alwaysLoad": True}))
    return dict(initialize_bytes=size(replies[1]), list_bytes=size(replies[2]),
                upfront_array_bytes=size(upfront),
                hypothetical_upfront_with_verify_bytes=size(expanded) if "verify" in inventory else None,
                tool_bytes=inventory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("producer", type=Path)
    parser.add_argument("replay", type=Path)
    args = parser.parse_args()
    report = dict(timestamp=datetime.now(timezone.utc).isoformat(), system=platform.system(),
                  arch=platform.machine(), encoding="compact UTF-8 JSON results without RPC envelope")
    for role, binary in vars(args).items():
        report[role] = dict(sha256=digest(binary), profiles={
            profile: measure(binary.resolve(), profile, role == "replay")
            for profile in ("default", "analysis", "scout", "core")})
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
