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
    definition = dict(schema=1, id="limit.bound", profile="c.i32.pure.v1", writes=[],
                      subject=dict(language="c", symbol="limit", signature="int(int,int)",
                                   parameters=["i", "n"]),
                      termination="total", requires=["i >= 0 || i < 0"],
                      ensures=["i > n => result == n", "!(i > n) => result == old(i)"])
    yield "HF1", dict(source=scalar["source"], contract=json.dumps(definition)), 0
    yield "HF1", dict(source="int limit(int i,int n){return i;}",
                      contract=json.dumps(definition)), 1
    yield "HV1", dict(scalar, ensures="result > n"), 1
    local = dict(language="c", symbol="f",
                 source="int f(int x,int cap){int v=x; if(x>cap){v=cap;} return v;}")
    yield "HS1", dict(local, ensures="result <= cap"), 0
    yield "HS1", dict(local, ensures="result == x"), 1
    difference = dict(local, requires="x >= 0 && cap >= 0",
                      source="int f(int x,int cap){if(x - cap > 0)return cap;return x;}")
    yield "HS1", dict(difference, ensures="result <= cap"), 0
    rust = dict(language="rust", symbol="next", requires="x < 255",
                source="fn next(x:u8)->u8{x.wrapping_add(1)}")
    yield "HW1", dict(rust, ensures="result > x"), 0
    word = dict(language="c", symbol="next",
                source="unsigned char next(unsigned char x){return x+1;}")
    yield "HW1", dict(word, ensures="result >= 0"), 0
    yield "HW1", dict(word, ensures="result > x"), 1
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
    scope = json.dumps({"from": ["fixture.*"], "to": ["fixture.*"]})
    yield "HG2", dict(rule="no_path", edge_type="CALLS", project="fixture", scope=scope), 1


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


def check_substitution(producer, verifier, output, replay, cache):
    source = "int limit(int i,int n){if(i>n)return n;return i;}"
    subject = dict(language="c", symbol="limit", signature="int(int,int)", parameters=["i", "n"])
    bound = dict(schema=1, id="limit.bound", profile="c.i32.pure.v1", writes=[],
                 subject=subject, termination="total", requires=["true"], ensures=["result <= n"])
    minimum = dict(bound, ensures=["result <= n", "result <= i"])
    narrow = dict(bound, requires=["i >= 0"])
    for before, after, reason in [(minimum, bound, "weaker_postcondition"),
                                  (bound, narrow, "stronger_precondition"),
                                  (bound, minimum, "compatible")]:
        pair = dict(base_contract=json.dumps(before), contract=json.dumps(after))
        compare = dict(pair, action="compare", base_source=source, source=source)
        approved = reason == "compatible"
        report = invoke(producer, output, cache, compare, 0 if approved else 2)
        relation = report["compatibility"]
        if relation["reason"] != reason or not relation["certificate"].startswith("HR1."):
            raise AssertionError("wrong contract substitution result")
        request = dict(pair, action="replay", certificate=relation["certificate"])
        checked = invoke(verifier, replay, cache, request, 0 if approved else 1)
        if (checked.get("replay") is not True or checked["certificate"] != request["certificate"]
                or checked.get("countermodel") != relation.get("countermodel")):
            raise AssertionError("substitution replay differs")
        if not approved:
            model = relation["countermodel"]
            i, n = model["inputs"]["i"], model["inputs"]["n"]
            if reason == "stronger_precondition" and i >= 0:
                raise AssertionError("countermodel accepted by the replacement domain")
            if reason == "weaker_postcondition" and not i < model["allowed_result"] <= n:
                raise AssertionError("countermodel does not distinguish the guarantees")
        if approved:
            renaming = dict(after, subject=dict(subject, parameters=["n", "i"]))
            for altered in [dict(request, base_contract=pair["contract"], contract=pair["base_contract"]),
                            dict(request, contract=json.dumps(dict(after, termination="partial"))),
                            dict(request, contract=json.dumps(renaming))]:
                stale = invoke(verifier, replay, cache, altered, 2)
                if stale.get("status") != "stale" or "certificate" in stale:
                    raise AssertionError("accepted changed substitution inputs")
        damaged = dict(request, certificate=request["certificate"][:-1] + "!")
        rejected = invoke(verifier, replay, cache, damaged, 3)
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError("accepted damaged substitution")
        print("HR1", reason, "replayed and rejected edited payload", flush=True)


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
    check_substitution(producer, verifier, output, replay, root / "relations")
    for number, (prefix, claim, status) in enumerate(claims()):
        result = invoke(producer, output, cache, dict(claim, action="check"), status)
        cert = result["certificate"]
        want = "PROVEN" if status == 0 else "DISPROVEN"
        if not cert.startswith(prefix + ".") or result["verdict"] != want:
            raise AssertionError(f"unexpected {prefix} producer result")
        request = dict(claim, action="replay", certificate=cert)
        # A graph theorem needs the pinned graph. Every other replay begins
        # with an empty cache and has only the statement and certificate.
        target = cache if prefix in {"HG1", "HG2"} else root / f"fresh{number}"
        checked = invoke(verifier, replay, target, request, status)
        if (checked.get("replay") is not True or checked.get("certificate") != cert
                or checked.get("verdict") != want or checked.get("witness") != result.get("witness")):
            raise AssertionError(f"mismatched {prefix} evidence")
        if prefix == "HF1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            if (explained["claim_id"] != "limit.bound" or len(explained["input_clauses"]) != 2
                    or len(explained["violation_clauses"]) != 2):
                raise AssertionError("incorrect formula explanation")
            changed = dict(request, contract=request["contract"].replace("limit.bound", "other"))
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("formula evidence accepted after identity edit")
        if prefix == "HS1" and "x - cap" in claim["source"]:
            changed = dict(request, source=claim["source"].replace("x - cap > 0", "x > cap"))
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("subtraction evidence accepted after guard edit")
        elif prefix == "HS1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            blocks = explained["ssa"]
            merged = blocks[3]["joins"][0]
            if (blocks[3]["idom"] != 1 or merged["version"] != blocks[3]["value"]["version"]
                    or merged["incoming"] != [
                        dict(predecessor=1, version=blocks[0]["version"]),
                        dict(predecessor=2, version=blocks[2]["version"])]):
                raise AssertionError("incorrect SSA join or dominance")
        if prefix == "HW1" and claim["language"] == "rust":
            changed = dict(request, source="fn next(x:u8)->u8{x + 1}")
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("word evidence accepted after arithmetic mode edit")
        elif prefix == "HW1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            if explained.get("word") != dict(width=8, signed=False, mode="promoted",
                                             operator="+", operand=1, line=1):
                raise AssertionError("incorrect C conversion model")
        damaged = dict(request, certificate=cert[:-1] + "!")
        rejected = invoke(verifier, replay, target, damaged, 3)
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError(f"accepted edited {prefix} payload")
        print(prefix, want, "replayed and rejected edited payload", flush=True)


if __name__ == "__main__":
    # Keep local socket paths short even on macOS with a long per-user TMPDIR.
    with tempfile.TemporaryDirectory(prefix="cbm-v-", dir="/tmp" if os.name == "posix" else None) as d:
        exercise(Path(d).resolve(), Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
