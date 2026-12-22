"""Independent order oracle for five front ends. Requires producer and replay binaries."""

import argparse
from collections import Counter
import itertools
import json
import operator
import os
from pathlib import Path
import subprocess
import tempfile

from test_verify_replay import invoke


MODELS = {
    "c": "int f(int x,int y){if(x>y)return y;return x;}",
    "python": "def f(x,y):\n    if x > y: return y\n    return x\n",
    "go": "func f(x int32,y int32) int32 {if x>y{return y};return x}",
    "rust": "fn f(x:i32,y:i32)->i32 {if x>y {return y;} x}",
    "typescript": "function f(x:number,y:number):number {if(x>y)return y;return x;}",
}
OPS = {"<": operator.lt, "<=": operator.le, "==": operator.eq, ">=": operator.ge,
       ">": operator.gt, "!=": operator.ne}


def rows():
    # These functions only compare and return inputs. Strict order and equality
    # are the entire partition of the domain. Three values cover every cell.
    for language, source in MODELS.items():
        for symbol, op in OPS.items():
            for variable in ("x", "y"):
                truth = all(op(min(x, y), x if variable == "x" else y)
                            for x, y in itertools.product((-1, 0, 1), repeat=2))
                yield dict(action="check", language=language, source=source,
                           symbol="f", ensures=f"result {symbol} {variable}"), (
                    "PROVEN" if truth else "DISPROVEN")
        yield dict(action="check", language=language, source=source + "\nunsupported()",
                   symbol="f", ensures="result <= x"), "UNKNOWN"


def call(binary, requests, profile=None):
    return tools(binary, [("verify", req) for req in requests], profile)


def tools(binary, requests, profile=None, cache=None):
    messages = [dict(id=0, method="initialize", params=dict(
        protocolVersion="2025-06-18", capabilities={}, clientInfo=dict(name="matrix", version="1"))),
        dict(method="notifications/initialized")]
    messages.extend(dict(id=i, method="tools/call", params={"name": name, "arguments": req})
                    for i, (name, req) in enumerate(requests, 1))
    with tempfile.TemporaryDirectory(dir="/tmp" if os.name == "posix" else None) as temp:
        work = Path(temp).resolve()
        cache = cache or work / "cache"
        cache.mkdir(exist_ok=True)
        env = dict(os.environ, CBM_RUNTIME_DIR=str(work), CBM_CACHE_DIR=str(cache),
                   CBM_TEST_DAEMON_RUNTIME_PARENT=str(work))
        command = [str(binary)] + (["--tool-profile", profile] if profile else [])
        stream = "".join(json.dumps(dict(item, jsonrpc="2.0")) + "\n" for item in messages)
        run = subprocess.run(command, cwd=work, env=env, input=stream, text=True,
                             capture_output=True, timeout=120, check=True)
    results = {}
    for message in map(json.loads, run.stdout.splitlines()):
        number = message.get("id")
        if number:
            result = message["result"]
            if requests[number - 1][0] == "verify" or "structuredContent" in result:
                results[number] = result["structuredContent"]
            else:
                results[number] = json.loads(result["content"][0]["text"])
    return [results[i] for i in range(1, len(requests) + 1)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("producer", type=Path)
    parser.add_argument("replay", type=Path)
    args = parser.parse_args()
    requests, expected = zip(*rows())
    outcomes = call(args.producer.resolve(), requests)
    repeated = call(args.producer.resolve(), requests[::-1], "core")
    if outcomes != repeated[::-1]:
        raise AssertionError("Reordered Core results differ from default results")
    codes = {"PROVEN": 0, "DISPROVEN": 1, "UNKNOWN": 2}
    with tempfile.TemporaryDirectory(prefix="cbmm-", dir="/tmp" if os.name == "posix" else None) as d:
        root = Path(d).resolve()
        for request, want, result in zip(requests, expected, outcomes):
            cli = invoke(args.producer.resolve(), root / "cli", root / "db", request, codes[want])
            if cli != result:
                raise AssertionError(("CLI/MCP disagreement", request["language"], request["ensures"],
                                      sorted(k for k in cli.keys() | result.keys()
                                             if cli.get(k) != result.get(k))))
    checks, evidence = [], []
    counts = {lang: Counter() for lang in MODELS}
    for req, result, want in zip(requests, outcomes, expected):
        if result["verdict"] != want:
            raise AssertionError((req["language"], req["ensures"], want, result))
        counts[req["language"]][want] += 1
        if want == "UNKNOWN":
            if not result.get("reason") or "certificate" in result:
                raise AssertionError("Unsupported input lacks a reason or carries evidence")
            counts[req["language"]]["unknown/" + result["status"]] += 1
            continue
        if want == "DISPROVEN":
            witness = result["witness"]
            env = witness["inputs"]
            _, op, var = req["ensures"].split()
            if witness["result"] != min(env["x"], env["y"]) or OPS[op](witness["result"], env[var]):
                raise AssertionError("Invalid counterexample")
        req = dict(req, action="replay", certificate=result["certificate"])
        checks.extend([req, dict(req, certificate=req["certificate"][:-1] + "!")])
        evidence.append(result)
    results = call(args.replay.resolve(), checks, "analysis")
    for original, replayed, altered in zip(evidence, results[::2], results[1::2]):
        if (replayed.get("replay") is not True or replayed["verdict"] != original["verdict"]
                or replayed["binding"] != original["binding"]):
            raise AssertionError("Independent replay mismatch")
        if altered.get("status") != "invalid_evidence" or "certificate" in altered:
            raise AssertionError("Edited evidence accepted")
    print(json.dumps(dict(counts=counts, requests=len(requests), cli_equal=len(outcomes),
                          replayed=len(evidence),
                          rejected_edits=len(evidence)), sort_keys=True))


if __name__ == "__main__":
    main()
