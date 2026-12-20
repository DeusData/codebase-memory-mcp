"""Cross-process verification test for the optional make test-verify-replay target."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def invoke(binary, runtime, cache, request, expected=0, command="verify"):
    runtime.mkdir(exist_ok=True)
    cache.mkdir(exist_ok=True)
    env = dict(os.environ, CBM_RUNTIME_DIR=str(runtime), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(runtime))
    result = subprocess.run(
        [str(binary), "cli", "--quiet", command], env=env, input=json.dumps(request),
        text=True, capture_output=True, timeout=60, check=False,
    )
    if result.returncode != expected:
        raise AssertionError(
            f"{binary.name} {command} exited {result.returncode}, expected {expected}\n"
            f"{result.stdout[:300]}\n{result.stderr[:300]}"
        )
    return json.loads(result.stdout) if command == "verify" else None


def claims():
    scalar = dict(language="c", symbol="limit",
                  source="int limit(int i,int n){if(i>n)return n;return i;}",
                  ensures="result <= n")
    yield "HV1", scalar, 0
    yield "HV1", dict(scalar, ensures="result > n"), 1
    loop = dict(language="rust", symbol="advance",
                source="fn advance(mut i:i32,n:i32)->i32{while i<n{i+=1;}i}",
                invariant="current >= i", ensures="result == n")
    yield "HL1", dict(loop, requires="i <= n"), 0
    yield "HL1", loop, 1
    consumer = dict(language="python", symbol="take", source="def take(i,n,y): return y",
                    requires="y <= n", ensures="result <= n")
    yield "HC1", dict(composition=json.dumps(
        dict(provider=scalar, consumer=consumer, bind="y"))), 0
    model = dict(objects=["handle"], states=["open", "closed"], initial="open",
                 accept=["closed"], transitions=[["open", "close", "closed"]],
                 blocks=[dict(object="handle", event="close", next=[])])
    yield "HP1", dict(protocol=json.dumps(model)), 0
    yield "HP1", dict(protocol=json.dumps(dict(model, accept=["open"]))), 1
    yield "HG1", dict(rule="acyclic", edge_type="CALLS", project="fixture"), 0


def check_discovery(binary, root, expected):
    """Compare the public stdio schema to the actions accepted by this build."""
    root.mkdir()
    cache = root / "cache"
    cache.mkdir()
    env = dict(os.environ, CBM_RUNTIME_DIR=str(root), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(root))
    messages = [
        dict(id=1, method="initialize", params=dict(
            protocolVersion="2025-06-18", capabilities={},
            clientInfo=dict(name="verify-replay-test", version="1"))),
        dict(method="notifications/initialized"),
        dict(id=2, method="tools/list", params={}),
        dict(id=3, method="tools/call", params=dict(
            name="verify", arguments=dict(action="capabilities"))),
    ]
    stream = "".join(json.dumps(dict(item, jsonrpc="2.0")) + "\n" for item in messages)
    result = subprocess.run([str(binary)], cwd=root, env=env, input=stream, text=True,
                            capture_output=True, timeout=60, check=True)
    replies = {}
    for line in result.stdout.splitlines():
        item = json.loads(line)
        if "id" in item and "result" in item:
            replies[item["id"]] = item["result"]
    verify, = [t for t in replies[2]["tools"] if t["name"] == "verify"]
    fields = verify["inputSchema"]["properties"]
    advertised = fields["action"]["enum"]
    supported = replies[3]["structuredContent"]["actions"]
    if advertised != supported or set(advertised) != expected:
        raise AssertionError(f"{binary.name} advertises {advertised} but supports {supported}")
    if ("base_source" in fields) != ("compare" in expected):
        raise AssertionError("comparison inputs disagree with the available actions")
    print(binary.name, "MCP discovery matches capabilities", flush=True)


def exercise(root, producer, verifier):
    actions = {"capabilities", "replay", "explain"}
    check_discovery(verifier, root / "checker", actions)
    check_discovery(producer, root / "producer", actions | {"check", "compare"})
    cache = root / "index"
    output = root / "generate"
    replay = root / "replay"
    # The replay binary must be incapable of producing a replacement proof.
    first = next(claims())[1]
    denied = invoke(verifier, replay, root / "empty", dict(first, action="check"), 3)
    if denied.get("status") != "input_error" or "certificate" in denied:
        raise AssertionError("checker permitted proof search")
    repo = root / "project"
    repo.mkdir()
    (repo / "calls.c").write_text(
        "int identity(int i){return i;}\nint f(int x){return identity(x);}\n", encoding="utf-8")
    invoke(producer, output, cache, dict(repo_path=str(repo), name="fixture", mode="full"),
           command="index_repository")
    for number, (prefix, claim, status) in enumerate(claims()):
        result = invoke(producer, output, cache, dict(claim, action="check"), status)
        cert = result["certificate"]
        want = "PROVEN" if status == 0 else "DISPROVEN"
        if not cert.startswith(prefix + ".") or result["verdict"] != want:
            raise AssertionError(f"unexpected {prefix} producer result")
        request = dict(claim, action="replay", certificate=cert)
        # A graph theorem needs the pinned graph. Every other replay begins
        # with an empty cache and has only the statement and certificate.
        target = cache if prefix == "HG1" else root / f"fresh{number}"
        checked = invoke(verifier, replay, target, request, status)
        if (checked.get("replay") is not True or checked.get("certificate") != cert
                or checked.get("verdict") != want or checked.get("witness") != result.get("witness")):
            raise AssertionError(f"mismatched {prefix} evidence")
        damaged = dict(request, certificate=cert[:-1] + "!")
        rejected = invoke(verifier, replay, target, damaged, 3)
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError(f"accepted edited {prefix} payload")
        print(prefix, want, "replayed and rejected edited payload", flush=True)


if __name__ == "__main__":
    # Keep local socket paths short even on macOS with a long per-user TMPDIR.
    with tempfile.TemporaryDirectory(prefix="cbm-v-", dir="/tmp" if os.name == "posix" else None) as d:
        exercise(Path(d).resolve(), Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
