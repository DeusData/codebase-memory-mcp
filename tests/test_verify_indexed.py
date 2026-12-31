"""Follow actual MCP suggestions through revision comparison and fresh-process replay."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from test_verify_matrix import tools
from test_verify_replay import invoke


CASES = {
    "case_c.c": ("c", "int clamp(int x, int lo, int hi) { "
                 "return x < lo ? lo : x > hi ? hi : x; }", "? hi"),
    "case_py.py": ("python", "def clamp(x, lo, hi):\n"
                   "    return lo if x < lo else hi if x > hi else x", "else hi"),
    "case_go.go": ("go", "package sample\nfunc clamp(x, lo, hi int32) int32 { "
                   "if x < lo { return lo }; if x > hi { return hi }; return x }", "return hi"),
    "case_rs.rs": ("rust", "fn clamp(x: i32, lo: i32, hi: i32) -> i32 { "
                   "if x < lo { lo } else if x > hi { hi } else { x } }", "{ hi"),
    "case_ts.ts": ("typescript", "function clamp(x: number, lo: number, hi: number): number { "
                   "if (x < lo) return lo; if (x > hi) return hi; return x; }", "return hi"),
}


# Alternative spellings of the same contracts. Exercise discovery as well as
# parsing because the indexed span must preserve the whole declaration.
DECLARATIONS = {
    "case_c.c": ("c", "static inline int clamp(int x, int lo, int hi) { "
                 "return (x < lo ? lo : x > hi ? hi : x); }", "? hi"),
    "case_py.py": ("python", "def clamp(x, lo, hi,):\n"
                   "    return (lo if x < lo else hi if x > hi else x)", "else hi"),
    "case_go.go": ("go", "package sample\nfunc clamp(\n    x,\n    lo, hi int32,\n) int32 {\n"
                   "    if x < lo { return lo }\n    if x > hi { return hi }\n    return x\n}", "return hi"),
    "case_rs.rs": ("rust", "pub(crate) const fn clamp(x: i32, lo: i32, hi: i32,) -> i32 { "
                   "if x < lo { lo } else if x > hi { hi } else { x } }", "{ hi"),
    "case_ts.ts": ("typescript", "export function clamp(x: number, lo: number, hi: number,): number { "
                   "return (x < lo ? lo : x > hi ? hi : x); }", "? hi"),
}


def discover(producer, repo, cache, cases):
    invoke(producer, repo.parent / "run", cache, dict(repo_path=str(repo), name=repo.name,
                                                     mode="full"), command="index_repository")
    query = dict(project=repo.name, format="json", suggest_verify=True)
    page, status = tools(producer, [("search_graph", dict(query, name_pattern="^clamp$")),
                                    ("index_status", query)], cache=cache)
    symbols = [(group["file"], group["qn_prefix"] + "." + row[0])
               for group in page["groups"] for row in group["rows"] if row[0] == "clamp"]
    if sorted(file for file, _ in symbols) != sorted(cases):
        raise AssertionError(("missing or duplicate function", symbols))
    snippets = tools(producer, [("get_code_snippet", dict(query, qualified_name=qn))
                                for _, qn in symbols], cache=cache)
    claims = []
    for (file, qn), snippet in zip(symbols, snippets):
        request = snippet["verification"]["request"]
        lang = cases[file][0]
        if (request["language"] != lang or request["file"] != file or request["qualified_name"] != qn
                or request["expected_generation"] != status["store_generation"]):
            raise AssertionError(("wrong suggested binding", file, request))
        for side, bound in [("upper", "result <= hi"), ("lower", "result >= lo")]:
            claim = dict(id=lang + "-" + side, request=dict(request, requires="lo <= hi", ensures=bound))
            if side == "lower":
                claim["depends_on"] = [lang + "-upper"]
            claims.append(claim)
    manifest = repo.with_suffix(".json")
    manifest.write_text(json.dumps(dict(run=repo.name, overlay=True, claims=claims)), encoding="utf-8")
    return claims[0]["request"]["project"], manifest, claims


def check(producer, verifier, cache, claims, broken):
    outputs = tools(producer, [("verify", c["request"]) for c in claims], cache=cache)
    replay = []
    for claim, out in zip(claims, outputs):
        bad = broken and claim["id"].endswith("-upper")
        if (out["verdict"] != ("DISPROVEN" if bad else "PROVEN") or out["subject"] != "model"
                or out["store_generation"] != claim["request"]["expected_generation"]):
            raise AssertionError((claim["id"], out["verdict"], out["reason"]))
        if bad:
            w = out["witness"]
            i = w["inputs"]
            if not (i["lo"] <= i["hi"] < i["x"] == w["result"]):
                raise AssertionError(("infeasible witness", claim, w))
        replay.append(("verify", dict(claim["request"], action="replay", certificate=out["certificate"])))
    checked = tools(verifier, replay, cache=cache)
    for out, result in zip(outputs, checked):
        if not result.get("replay") or any(result.get(k) != out.get(k)
                                           for k in ("binding", "verdict", "witness")):
            raise AssertionError(("independent replay disagreement", out["language"]))
    return replay


def compare(producer, cache, base, candidate, broken):
    runtime = cache.parent / "run"
    env = dict(os.environ, CBM_RUNTIME_DIR=str(runtime), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(runtime))
    run = subprocess.run([producer, "cli", "--quiet", "verify", "--base-project", base[0],
                          "--base-args-file", base[1], "--project", candidate[0],
                          "--args-file", candidate[1]], env=env, text=True, capture_output=True,
                         timeout=60, check=False)
    if run.returncode != int(broken):
        raise AssertionError((run.returncode, run.stdout[:200], run.stderr[:200]))
    report = json.loads(run.stdout)
    if sorted(c["id"] for c in report["claims"]) != sorted(c["id"] for c in base[2]):
        raise AssertionError("comparison dropped or duplicated claims")
    for item in report["claims"]:
        lang, side = item["id"].split("-")
        expected = ("preserved", "PROVEN", True, None)
        if broken:
            expected = (("regressed", "DISPROVEN", False, None) if side == "upper" else
                        ("dependency_blocked", "PROVEN", False, lang + "-upper"))
        if (item["change"], item["verdict"], item["eligible"], item.get("root_blocker")) != expected:
            raise AssertionError(("wrong change or eligibility", item))


def require_stale(results):
    for result in results:
        if result["verdict"] != "UNKNOWN" or result["status"] != "stale" or "certificate" in result:
            raise AssertionError(("stale evidence accepted", result))


def exercise(root, producer, verifier, cases):
    cache = root / "db"
    before, after = root / "before", root / "after"
    before.mkdir()
    after.mkdir()
    for file, (_, source, _) in cases.items():
        (before / file).write_text(source + "\n", encoding="utf-8")
        (after / file).write_text(source.replace("x > hi", "x >= hi") + "\n", encoding="utf-8")
    base = discover(producer, before, cache, cases)
    check(producer, verifier, cache, base[2], False)
    same = discover(producer, after, cache, cases)
    replay = check(producer, verifier, cache, same[2], False)
    compare(producer, cache, base, same, False)
    for file, (_, source, branch) in cases.items():
        if source.count(branch) != 1:
            raise AssertionError(("ambiguous mutation", file))
        mutated = source.replace(branch, branch.replace("hi", "x"))
        (after / file).write_text(mutated + "\n", encoding="utf-8")
    require_stale(tools(verifier, replay, cache=cache))
    broken = discover(producer, after, cache, cases)
    require_stale(tools(producer, [("verify", c["request"]) for c in same[2]], cache=cache))
    check(producer, verifier, cache, broken[2], True)
    compare(producer, cache, base, broken, True)
    print("Five indexed languages, 30 replays, 20 stale checks, 10 preserved, 5 regressed, 5 blocked")


DECORATED = {
    "deco.py": ("python", "def twice(fn):\n    return lambda x: fn(x) + 1\n\n\n"
                "@twice\ndef wrapped(x):\n    return x\n\n\n"
                "@twice  # comment\n\n# another\ndef spaced(x):\n    return x\n\n\n"
                "def plain(x):\n    return x\n", ["wrapped", "spaced"]),
    "attr.rs": ("rust", "#[cfg(any())]\npub fn gone(x: i32) -> i32 { x }\n\n"
                "pub fn plain(x: i32) -> i32 { x }\n", ["gone"]),
}


def refuse_decorated(root, producer):
    """The indexed span starts below a decorator. Its model must stay open."""
    cache, repo = root / "db", root / "decorated"
    repo.mkdir()
    for file, (_, source, _) in DECORATED.items():
        (repo / file).write_text(source, encoding="utf-8")
    invoke(producer, root / "run", cache, dict(repo_path=str(repo), name=repo.name, mode="full"),
           command="index_repository")
    requests, expected = [], []
    for file, (language, _, decorated) in DECORATED.items():
        for symbol in decorated + ["plain"]:
            requests.append(("verify", dict(
                action="check", project=repo.name, file=file, language=language, symbol=symbol,
                qualified_name=f"{repo.name}.{Path(file).stem}.{symbol}", ensures="result == x")))
            expected.append("PROVEN" if symbol == "plain" else "UNKNOWN")
    outcomes = [r["verdict"] for r in tools(producer, requests, cache=cache)]
    if outcomes != expected:
        raise AssertionError(("decorated model accepted", list(zip(requests, outcomes))))
    print("Refused", expected.count("UNKNOWN"), "decorated functions, kept", expected.count("PROVEN"))


if __name__ == "__main__":
    p, v = (Path(arg).resolve() for arg in sys.argv[1:])
    for fixtures in (CASES, DECLARATIONS):
        with tempfile.TemporaryDirectory(prefix="idx-", dir="/tmp" if os.name == "posix" else None) as d:
            exercise(Path(d).resolve(), p, v, fixtures)
    with tempfile.TemporaryDirectory(prefix="idx-", dir="/tmp" if os.name == "posix" else None) as d:
        refuse_decorated(Path(d).resolve(), p)
